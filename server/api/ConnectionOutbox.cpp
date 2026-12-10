// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "ConnectionOutbox.h"
#include "DiagnosticsLog.h"

#include <algorithm>
#include <cstdio>
#include "GroupStore.h"
#include "ServerOs.h"

#include "sqlite3.h"

namespace {

bool exec(sqlite3* db, const char* sql) { return sqlite3_exec(db, sql, nullptr, nullptr, nullptr) == SQLITE_OK; }

// A statement, finalized however the function ends.
struct Statement {
    sqlite3_stmt* s = nullptr;
    Statement(sqlite3* db, const char* sql) { sqlite3_prepare_v2(db, sql, -1, &s, nullptr); }
    ~Statement() { sqlite3_finalize(s); }
    void text(int at, const std::string& value) { sqlite3_bind_blob(s, at, value.data(), (int)value.size(), SQLITE_TRANSIENT); }
    void number(int at, int64_t value) { sqlite3_bind_int64(s, at, value); }
};

std::string column(sqlite3_stmt* s, int at) {
    const void* data = sqlite3_column_blob(s, at);
    return data ? std::string((const char*)data, (size_t)sqlite3_column_bytes(s, at)) : std::string();
}

} // namespace

ConnectionOutbox::~ConnectionOutbox() { close(); }

bool ConnectionOutbox::open(const std::string& directory, bool syncFull, std::string& error) {
    close();
    std::string file = ":memory:";
    if (!directory.empty()) {
        server_os::makeDirectory(directory, 0700);
        file = directory + "/outbox.db";
    }
    if (sqlite3_open_v2(file.c_str(), &_db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) != SQLITE_OK) {
        error = file + ": " + (_db ? sqlite3_errmsg(_db) : "cannot open");
        close();
        return false;
    }
    sqlite3_busy_timeout(_db, 5000);
    if (!exec(_db, "PRAGMA journal_mode=WAL") ||
        !exec(_db, syncFull ? "PRAGMA synchronous=FULL" : "PRAGMA synchronous=NORMAL") ||
        !exec(_db, "CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY, connection BLOB, bytes INTEGER, "
                   "taken INTEGER, message BLOB);"
                   "CREATE INDEX IF NOT EXISTS outbox_by_connection ON outbox(connection, id);"
                   "CREATE TABLE IF NOT EXISTS replay(node BLOB, serial INTEGER, device BLOB, name BLOB, "
                   "type INTEGER, nullvalue INTEGER, bits INTEGER, at INTEGER, quality INTEGER, "
                   "PRIMARY KEY(node, serial)) WITHOUT ROWID;")) {
        error = file + ": " + sqlite3_errmsg(_db);
        close();
        return false;
    }
    // Ids are given here, before a message reaches the file: on from the file's.
    {
        Statement s(_db, "SELECT COALESCE(MAX(id),0) FROM outbox");
        if (sqlite3_step(s.s) == SQLITE_ROW) _nextId = (uint64_t)sqlite3_column_int64(s.s, 0) + 1;
    }
    _syncFullOpen = syncFull;
    if (syncFull) _writeAfterMs = 0;
    return true;
}

void ConnectionOutbox::close() {
    writeAll();                              // a clean stop keeps what memory held
    while (_batches > 0) endBatch();
    if (_insert) sqlite3_finalize(_insert);
    _insert = nullptr;
    if (_db) sqlite3_close(_db);
    _db = nullptr;
}

bool ConnectionOutbox::insert(const std::string& connection, uint64_t id, const AppMessage& message) {
    // Prepared once: an edge node keeping 3,000 values a second prepared it 3,000 times.
    if (_insert == nullptr &&
        sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO outbox(id, connection, bytes, taken, message) VALUES(?,?,?,?,?)",
                           -1, &_insert, nullptr) != SQLITE_OK) {
        return false;
    }
    sqlite3_reset(_insert);
    sqlite3_bind_int64(_insert, 1, (int64_t)id);
    sqlite3_bind_blob(_insert, 2, connection.data(), (int)connection.size(), SQLITE_TRANSIENT);
    sqlite3_bind_int64(_insert, 3, (int64_t)(message.topic.size() + message.payload.size()));
    sqlite3_bind_int64(_insert, 4, message.brokerTimeMs);
    const std::string blob = encodeAppMessage(message);
    sqlite3_bind_blob(_insert, 5, blob.data(), (int)blob.size(), SQLITE_STATIC);
    const bool ok = sqlite3_step(_insert) == SQLITE_DONE;
    sqlite3_reset(_insert);
    sqlite3_clear_bindings(_insert);
    return ok;
}

// IN ONE TRANSACTION: savepoints nest, so a batch (Batch) holds the writes
// inside it - writeHeld's, the replay journal's - until it ends.
bool ConnectionOutbox::beginBatch() {
    if (!_db) return false;
    if (_batches == 0 && !exec(_db, "SAVEPOINT batch")) return false;
    _batches++;
    return true;
}

void ConnectionOutbox::endBatch() {
    if (_batches == 0) return;
    if (--_batches == 0 && _db && !exec(_db, "RELEASE batch")) {
        exec(_db, "ROLLBACK TO batch");
        exec(_db, "RELEASE batch");
        diagnostics::error("connections", "outbox.db: a batch of writes could not be committed\n");
    }
}

// WHAT ONE HELD IN MEMORY COSTS: the message as it is held, its strings, its
// place in the queue and in the index by id. Counted as its topic and payload
// alone, an edge node's value - some 70 bytes of those - was held at 800, and
// the 64 MB the outbox might hold was some 700 MB.
size_t ConnectionOutbox::costOf(const AppMessage& m) {
    const auto heap = [](const std::string& x) -> size_t { return x.size() > 15 ? x.capacity() + 1 : 0; };
    return sizeof(Held) + 3 * sizeof(void*) + sizeof(std::pair<const uint64_t, std::string>) + 2 * sizeof(void*) +
           heap(m.topic) + heap(m.payload) + heap(m.clientId) + heap(m.login) + heap(m.tag) + heap(m.origin) +
           2 * heap(m.connection) + m.properties.user.size() * 64;
}

bool ConnectionOutbox::push(const std::string& connection, const AppMessage& message, uint64_t& id) {
    if (!_db) return false;
    const size_t bytes = message.topic.size() + message.payload.size();
    // Down, or every one at once (sync full): to the file now. Anything held
    // for it goes first, so the file keeps their order.
    if (_writeAfterMs == 0 || _down.count(connection)) {
        auto held = _held.find(connection);
        if (held != _held.end() && !held->second.empty()) writeHeld(connection, held->second.size());
        id = _nextId;
        if (!insert(connection, id, message)) return false;
        _nextId++;
        return true;
    }
    id = _nextId++;
    Held h;
    h.id = id;
    h.message = message;
    h.bytes = bytes;
    h.cost = costOf(message);
    h.at = std::chrono::steady_clock::now();
    _memoryBytes += h.cost;
    _held[connection].push_back(std::move(h));
    _heldBy[id] = connection;
    // More than memory may hold: the oldest of the largest to the file.
    while (_memoryBytes > _maxMemoryBytes) {
        auto largest = _held.end();
        size_t most = 0;
        for (auto it = _held.begin(); it != _held.end(); ++it) {
            if (it->second.size() > most) {
                most = it->second.size();
                largest = it;
            }
        }
        if (largest == _held.end()) break;
        writeHeld(largest->first, std::max<size_t>(1, largest->second.size() / 2));
    }
    return true;
}

void ConnectionOutbox::writeHeld(const std::string& connection, size_t count) {
    auto held = _held.find(connection);
    if (held == _held.end() || !_db) return;
    std::deque<Held>& q = held->second;
    count = std::min(count, q.size());
    if (count == 0) return;
    exec(_db, "SAVEPOINT held");
    bool ok = true;
    for (size_t i = 0; i < count && ok; i++) ok = insert(connection, q[i].id, q[i].message);
    if (!ok || !exec(_db, "RELEASE held")) {
        exec(_db, "ROLLBACK TO held");
        exec(_db, "RELEASE held");
        diagnostics::error("connections", "outbox.db: %zu message(s) of %s could not be written - kept in memory\n",
                           count, connection.c_str());
        return;
    }
    for (size_t i = 0; i < count; i++) {
        _memoryBytes -= std::min(_memoryBytes, q.front().cost);
        _heldBy.erase(q.front().id);
        q.pop_front();
    }
    if (q.empty()) _held.erase(held);
}

void ConnectionOutbox::down(const std::string& connection, bool isDown) {
    if (!isDown) {
        _down.erase(connection);
        return;
    }
    if (!_down.insert(connection).second) return;
    auto held = _held.find(connection);
    if (held != _held.end()) writeHeld(connection, held->second.size());
}

void ConnectionOutbox::writeDue() {
    if (_held.empty()) return;
    const auto due = std::chrono::steady_clock::now() - std::chrono::milliseconds(_writeAfterMs);
    std::vector<std::pair<std::string, size_t>> writes;
    for (const auto& one : _held) {
        size_t n = 0;
        while (n < one.second.size() && one.second[n].at <= due) n++;
        if (n) writes.push_back(std::make_pair(one.first, n));
    }
    for (const auto& w : writes) writeHeld(w.first, w.second);
}

void ConnectionOutbox::writeAll() {
    std::vector<std::pair<std::string, size_t>> writes;
    for (const auto& one : _held) writes.push_back(std::make_pair(one.first, one.second.size()));
    for (const auto& w : writes) writeHeld(w.first, w.second);
}

std::vector<ConnectionOutbox::Kept> ConnectionOutbox::next(const std::string& connection, uint64_t afterId,
                                                           size_t limit, std::vector<Kept>* lost) {
    std::vector<Kept> out = nextOnDisk(connection, afterId, limit, lost);
    // Then what memory holds: every id there is above the file's.
    auto held = _held.find(connection);
    if (held == _held.end()) return out;
    for (const Held& h : held->second) {
        if (out.size() >= limit) break;
        if (h.id <= afterId) continue;
        Kept k;
        k.id = h.id;
        k.message = h.message;
        k.bytes = h.bytes;
        out.push_back(std::move(k));
    }
    return out;
}

std::vector<ConnectionOutbox::Kept> ConnectionOutbox::nextOnDisk(const std::string& connection, uint64_t afterId,
                                                                 size_t limit, std::vector<Kept>* lost) {
    std::vector<Kept> out;
    if (!_db) return out;
    Statement s(_db, "SELECT id, bytes, message FROM outbox WHERE connection=? AND id>? ORDER BY id LIMIT ?");
    s.text(1, connection);
    s.number(2, (int64_t)afterId);
    s.number(3, (int64_t)limit);
    std::vector<Kept> unreadable;
    while (sqlite3_step(s.s) == SQLITE_ROW) {
        Kept k;
        k.id = (uint64_t)sqlite3_column_int64(s.s, 0);
        k.bytes = (size_t)sqlite3_column_int64(s.s, 1);
        const std::string blob = column(s.s, 2);
        if (decodeAppMessage(blob.data(), (int)blob.size(), k.message)) {
            out.push_back(std::move(k));
        } else {
            k.message = AppMessage();
            unreadable.push_back(std::move(k));
        }
    }
    // A row that will never read (a damaged file) is let go: kept, it held its
    // place at the head for ever, and enough of them stopped everything behind.
    // And SAID: dropped without a word, the caller went on counting it -
    // against the store's limit, until every new message was refused.
    for (const Kept& k : unreadable) {
        diagnostics::error("connections", "outbox.db: message %llu of %s could not be read - dropped\n",
                     (unsigned long long)k.id, connection.c_str());
        drop(k.id);
        if (lost) lost->push_back(k);
    }
    return out;
}

void ConnectionOutbox::drop(uint64_t id) {
    // Held in memory: gone without the file ever knowing.
    auto by = _heldBy.find(id);
    if (by != _heldBy.end()) {
        auto held = _held.find(by->second);
        _heldBy.erase(by);
        if (held != _held.end()) {
            std::deque<Held>& q = held->second;
            for (auto it = q.begin(); it != q.end(); ++it) {
                if (it->id != id) continue;
                _memoryBytes -= std::min(_memoryBytes, it->cost);
                q.erase(it);
                break;
            }
            if (q.empty()) _held.erase(held);
        }
        return;
    }
    if (!_db) return;
    Statement s(_db, "DELETE FROM outbox WHERE id=?");
    s.number(1, (int64_t)id);
    sqlite3_step(s.s);
}

bool ConnectionOutbox::dropOldest(const std::string& connection, Kept* dropped, std::vector<Kept>* lost) {
    if (dropped) *dropped = Kept();
    std::vector<Kept> unreadable;
    std::vector<Kept> oldest = next(connection, 0, 1, &unreadable);
    if (lost) lost->insert(lost->end(), unreadable.begin(), unreadable.end());
    if (oldest.empty()) return !unreadable.empty();     // what would not read made the room
    drop(oldest[0].id);
    if (dropped) *dropped = std::move(oldest[0]);
    return true;
}

uint64_t ConnectionOutbox::dropAll(const std::string& connection) {
    uint64_t inMemory = 0;
    auto held = _held.find(connection);
    if (held != _held.end()) {
        for (const Held& h : held->second) {
            _memoryBytes -= std::min(_memoryBytes, h.cost);
            _heldBy.erase(h.id);
        }
        inMemory = held->second.size();
        _held.erase(held);
    }
    _down.erase(connection);
    if (!_db) return inMemory;
    Statement s(_db, "DELETE FROM outbox WHERE connection=?");
    s.text(1, connection);
    sqlite3_step(s.s);
    return inMemory + (uint64_t)sqlite3_changes(_db);
}

bool ConnectionOutbox::replayApply(const std::string& node, const std::vector<ReplayChange>& changes) {
    if (!_db) return false;
    if (changes.empty()) return true;
    if (!exec(_db, "SAVEPOINT replay")) return false;
    bool ok = true;
    {
        Statement held(_db, "INSERT OR REPLACE INTO replay(node, serial, device, name, type, nullvalue, bits, at, quality) "
                            "VALUES(?,?,?,?,?,?,?,?,?)");
        Statement released(_db, "DELETE FROM replay WHERE node=? AND serial=?");
        Statement cleared(_db, "DELETE FROM replay WHERE node=?");
        for (const ReplayChange& c : changes) {
            Statement& s = c.kind == ReplayChange::Held ? held : c.kind == ReplayChange::Released ? released : cleared;
            sqlite3_reset(s.s);
            s.text(1, node);
            if (c.kind != ReplayChange::Cleared) s.number(2, (int64_t)c.value.serial);
            if (c.kind == ReplayChange::Held) {
                s.text(3, c.value.device);
                s.text(4, c.value.name);
                s.number(5, (int64_t)c.value.type);
                s.number(6, c.value.isNull ? 1 : 0);
                s.number(7, (int64_t)c.value.bits);
                s.number(8, (int64_t)c.value.timestamp);
                s.number(9, c.value.quality);
            }
            if (sqlite3_step(s.s) != SQLITE_DONE) {
                ok = false;
                break;
            }
        }
    }
    if (!ok || !exec(_db, "RELEASE replay")) {
        exec(_db, "ROLLBACK TO replay");
        exec(_db, "RELEASE replay");
        return false;
    }
    return true;
}

std::vector<ConnectionOutbox::Replay> ConnectionOutbox::replayHeld(const std::string& node) {
    std::vector<Replay> out;
    if (!_db) return out;
    Statement s(_db, "SELECT serial, device, name, type, nullvalue, bits, at, quality FROM replay WHERE node=? "
                     "ORDER BY serial");
    s.text(1, node);
    while (sqlite3_step(s.s) == SQLITE_ROW) {
        Replay r;
        r.serial = (uint64_t)sqlite3_column_int64(s.s, 0);
        r.device = column(s.s, 1);
        r.name = column(s.s, 2);
        r.type = (uint32_t)sqlite3_column_int64(s.s, 3);
        r.isNull = sqlite3_column_int64(s.s, 4) != 0;
        r.bits = (uint64_t)sqlite3_column_int64(s.s, 5);
        r.timestamp = (uint64_t)sqlite3_column_int64(s.s, 6);
        r.quality = (int32_t)sqlite3_column_int64(s.s, 7);
        out.push_back(std::move(r));
    }
    return out;
}

void ConnectionOutbox::replayDropAll(const std::string& node) {
    if (!_db) return;
    Statement s(_db, "DELETE FROM replay WHERE node=?");
    s.text(1, node);
    sqlite3_step(s.s);
}

int64_t ConnectionOutbox::oldestMs(const std::string& connection) {
    // Ids rise as messages are taken: the file's lowest is its oldest, and
    // the file's are older than what memory holds.
    if (_db) {
        Statement s(_db, "SELECT taken FROM outbox WHERE connection=? ORDER BY id LIMIT 1");
        s.text(1, connection);
        if (sqlite3_step(s.s) == SQLITE_ROW) return sqlite3_column_int64(s.s, 0);
    }
    auto held = _held.find(connection);
    if (held == _held.end() || held->second.empty()) return 0;
    return held->second.front().message.brokerTimeMs;
}

ConnectionOutbox::Totals ConnectionOutbox::totals(const std::string& connection) {
    Totals t;
    if (!_db) return t;
    Statement s(_db, "SELECT COUNT(*), COALESCE(SUM(bytes),0), COALESCE(MIN(taken),0) FROM outbox WHERE connection=?");
    s.text(1, connection);
    if (sqlite3_step(s.s) == SQLITE_ROW) {
        t.messages = (uint64_t)sqlite3_column_int64(s.s, 0);
        t.bytes = (uint64_t)sqlite3_column_int64(s.s, 1);
        t.oldestMs = sqlite3_column_int64(s.s, 2);
    }
    auto held = _held.find(connection);
    if (held != _held.end()) {
        for (const Held& h : held->second) {
            t.messages++;
            t.bytes += h.bytes;
            if (t.oldestMs == 0 || (h.message.brokerTimeMs != 0 && h.message.brokerTimeMs < t.oldestMs)) {
                t.oldestMs = h.message.brokerTimeMs;
            }
        }
    }
    return t;
}
