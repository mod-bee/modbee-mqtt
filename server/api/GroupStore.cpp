// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "GroupStore.h"
#include "ServerOs.h"

#include "sqlite3.h"
#include "MqttProperties.h"
#include "MqttWire.h"

#include <chrono>
#include <cstring>
#include <deque>
#include <map>



namespace {

const char* const kTables =
    "CREATE TABLE IF NOT EXISTS groups(connection BLOB, name BLOB, filters BLOB, events INTEGER, "
    "  pick INTEGER, expiry INTEGER, on_full INTEGER, exclude BLOB, empty_since INTEGER, subscribe BLOB, "
    "  PRIMARY KEY(connection, name)) WITHOUT ROWID;"
    "CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY, connection BLOB, name BLOB, message BLOB);"
    "CREATE INDEX IF NOT EXISTS messages_by_group ON messages(connection, name);";

bool exec(sqlite3* db, const char* sql) {
    return sqlite3_exec(db, sql, nullptr, nullptr, nullptr) == SQLITE_OK;
}

// A file from before the groups kept their subscription options (one byte per
// filter) gains the column; its groups subscribe at QoS 1, as they did.
bool addSubscribeColumn(sqlite3* db) {
    sqlite3_stmt* probe = nullptr;
    const bool has = sqlite3_prepare_v2(db, "SELECT subscribe FROM groups LIMIT 0", -1, &probe, nullptr) == SQLITE_OK;
    sqlite3_finalize(probe);
    return has || exec(db, "ALTER TABLE groups ADD COLUMN subscribe BLOB");
}

// A file from before groups could exclude filters gains the column, empty.
bool addExcludeFiltersColumn(sqlite3* db) {
    sqlite3_stmt* probe = nullptr;
    const bool has =
        sqlite3_prepare_v2(db, "SELECT exclude_filters FROM groups LIMIT 0", -1, &probe, nullptr) == SQLITE_OK;
    sqlite3_finalize(probe);
    return has || exec(db, "ALTER TABLE groups ADD COLUMN exclude_filters BLOB");
}

// A file from before a group could have its own disk allowance gains the
// column; 0, its share.
bool addMaxDiskColumn(sqlite3* db) {
    sqlite3_stmt* probe = nullptr;
    const bool has = sqlite3_prepare_v2(db, "SELECT max_disk FROM groups LIMIT 0", -1, &probe, nullptr) == SQLITE_OK;
    sqlite3_finalize(probe);
    return has || exec(db, "ALTER TABLE groups ADD COLUMN max_disk INTEGER");
}

// --- A message as a blob: length-prefixed fields, in order ---

void put(std::string& out, const std::string& field) {
    const uint32_t size = (uint32_t)field.size();
    out.append((const char*)&size, sizeof size);
    out += field;
}

void put(std::string& out, uint64_t value) {
    out.append((const char*)&value, sizeof value);
}

struct Reader {
    const char* at;
    const char* end;
    bool ok = true;
    std::string text() {
        uint32_t size = 0;
        if (end - at < (long)sizeof size) return fail();
        std::memcpy(&size, at, sizeof size);
        at += sizeof size;
        if (end - at < (long)size) return fail();
        std::string out(at, size);
        at += size;
        return out;
    }
    uint64_t number() {
        uint64_t value = 0;
        if (end - at < (long)sizeof value) {
            ok = false;
            return 0;
        }
        std::memcpy(&value, at, sizeof value);
        at += sizeof value;
        return value;
    }
    std::string fail() {
        ok = false;
        return std::string();
    }
};

// MQTT 5 properties as the PUBLISH codec writes them.
std::string encodeProperties(const MqttOwnedProperties& owned) {
    MqttProperties properties;
    owned.describeTo(properties);
    const size_t size = mq_propertiesSize(properties, MQ_PKT_PUBLISH);
    std::string out(size, '\0');
    MqttWriter writer((uint8_t*)&out[0], size);
    mq_encodeProperties(writer, properties, MQ_PKT_PUBLISH);
    if (!writer.ok()) return std::string();
    out.resize(writer.written());
    return out;
}

bool decodeProperties(const std::string& data, MqttOwnedProperties& into) {
    into.clear();
    if (data.empty()) return true;
    MqttReader reader((const uint8_t*)data.data(), data.size());
    MqttProperties properties;
    if (mq_decodeProperties(reader, MQ_PKT_PUBLISH, properties) != MqttError::None) return false;
    into.copyForForwarding(properties);
    return true;
}

std::string encodeMessage(const AppMessage& m) {
    std::string out;
    put(out, m.topic);
    put(out, m.payload);
    put(out, (uint64_t)m.qos | (uint64_t)(m.retain ? 0x100 : 0) | (uint64_t)(m.isEvent ? 0x200 : 0));
    put(out, encodeProperties(m.properties));
    put(out, m.clientId);
    put(out, m.login);
    put(out, m.tag);
    put(out, m.origin);
    put(out, (uint64_t)m.brokerTimeMs);
    put(out, m.connection);
    if (m.isEvent) {
        const AppClientEvent& e = m.event;
        put(out, (uint64_t)e.kind | (uint64_t)(e.resumed ? 0x100 : 0));
        put(out, e.clientId);
        put(out, e.login);
        put(out, e.filter);
        put(out, e.address);
        put(out, (uint64_t)e.timeMs);
        put(out, (uint64_t)e.reasonCode | ((uint64_t)e.qos << 32));
        put(out, e.detail);
    } else {
        // What a Sparkplug host knew of its aliases (written since; an older file's messages end before it).
        put(out, (uint64_t)m.names().size() | ((uint64_t)m.sparkplugFlags << 56));
        for (const AppSparkplugName& n : m.names()) {
            put(out, n.alias);
            put(out, n.name);
            put(out, (uint64_t)n.datatype);
        }
    }
    return out;
}

bool decodeMessage(const void* data, int size, AppMessage& m) {
    Reader r{(const char*)data, (const char*)data + size};
    m.topic = r.text();
    m.payload = r.text();
    const uint64_t flags = r.number();
    m.qos = (uint8_t)(flags & 0xFF);
    m.retain = (flags & 0x100) != 0;
    m.isEvent = (flags & 0x200) != 0;
    if (!decodeProperties(r.text(), m.properties)) return false;
    m.clientId = r.text();
    m.login = r.text();
    m.tag = r.text();
    m.origin = r.text();
    m.brokerTimeMs = (int64_t)r.number();
    m.connection = r.text();
    if (m.isEvent) {
        AppClientEvent& e = m.event;
        const uint64_t kind = r.number();
        e.kind = (AppClientEvent::Kind)(kind & 0xFF);
        e.resumed = (kind & 0x100) != 0;
        e.clientId = r.text();
        e.login = r.text();
        e.filter = r.text();
        e.address = r.text();
        e.timeMs = (int64_t)r.number();
        const uint64_t codes = r.number();
        e.reasonCode = (uint32_t)(codes & 0xFFFFFFFFu);
        e.qos = (uint32_t)(codes >> 32);
        // Written since handshake-failed events: an older file's events end here.
        if (r.ok && r.at < r.end) e.detail = r.text();
    } else if (r.ok && r.at < r.end) {
        const uint64_t head = r.number();
        m.sparkplugFlags = (uint8_t)(head >> 56);
        const uint64_t count = head & 0xFFFFFFFFull;
        std::shared_ptr<AppSparkplugNames> names;
        for (uint64_t i = 0; i < count && r.ok; i++) {
            AppSparkplugName n;
            n.alias = r.number();
            n.name = r.text();
            n.datatype = (uint32_t)r.number();
            if (!names) names.reset(new AppSparkplugNames());
            names->push_back(n);
        }
        if (names) m.sparkplugNames = names;
    }
    return r.ok;
}

// A list of filters or origins: each '\0'-terminated.
std::string joined(const std::vector<std::string>& list) {
    std::string out;
    for (const std::string& one : list) {
        out += one;
        out.push_back('\0');
    }
    return out;
}

std::vector<std::string> split(const void* data, int size) {
    std::vector<std::string> out;
    const char* at = (const char*)data;
    const char* end = at + (size > 0 ? size : 0);
    while (at < end) {
        const char* zero = (const char*)std::memchr(at, '\0', (size_t)(end - at));
        if (zero == nullptr) zero = end;
        out.emplace_back(at, zero);
        at = zero + 1;
    }
    return out;
}

std::string column(sqlite3_stmt* statement, int index) {
    const void* data = sqlite3_column_blob(statement, index);
    const int size = sqlite3_column_bytes(statement, index);
    return data ? std::string((const char*)data, (size_t)size) : std::string();
}

void bindBlob(sqlite3_stmt* statement, int index, const std::string& value) {
    sqlite3_bind_blob(statement, index, value.data(), (int)value.size(), SQLITE_TRANSIENT);
}

} // namespace

std::string encodeAppMessage(const AppMessage& message) { return encodeMessage(message); }

bool decodeAppMessage(const void* data, int size, AppMessage& message) { return decodeMessage(data, size, message); }

GroupStore::GroupStore(const GroupStoreConfig& config) : _config(config) {}

GroupStore::~GroupStore() {
    close();
}

std::string GroupStore::path() const {
    return _config.directory + "/groups.db";
}

bool GroupStore::open(std::vector<StoredGroup>& groups, uint64_t& nextId, std::function<void()> committed,
                      std::string& error, uint64_t memoryBytes, size_t maxMessages) {
    server_os::makeDirectory(_config.directory, 0700);
    const std::string file = path();
    if (sqlite3_open_v2(file.c_str(), &_db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) != SQLITE_OK) {
        error = file + ": " + (_db ? sqlite3_errmsg(_db) : "cannot open");
        sqlite3_close(_db);
        _db = nullptr;
        return false;
    }
    sqlite3_busy_timeout(_db, 5000);
    // A ROLLBACK JOURNAL, NOT WAL. Write-ahead logging writes every page
    // twice - to the log, then into the file at each checkpoint - and a group
    // keeping its newest on disk only ever adds pages: with a rollback
    // journal a page the file did not have before the commit is written once,
    // and only the few it changes (the last page, the tree above it) go to
    // the journal first. Measured, a group spilling to disk wrote 3.05 times
    // the bytes spilled under WAL, 1.8 times so. PERSIST: the journal is
    // emptied by its header, not deleted and made again on every commit (two
    // changes to the directory each time); kept to 4 MB at most. FULL: the
    // journal reaches the disk before the file is changed, so a power cut
    // never leaves the file damaged - one fsync more a commit than NORMAL,
    // and commits come at most every batchMs.
    if (!exec(_db, "PRAGMA journal_mode=PERSIST") || !exec(_db, "PRAGMA journal_size_limit=4194304") ||
        !exec(_db, "PRAGMA synchronous=FULL") ||
        !exec(_db, kTables) || !addSubscribeColumn(_db) || !addExcludeFiltersColumn(_db) || !addMaxDiskColumn(_db)) {
        error = file + ": " + sqlite3_errmsg(_db);
        sqlite3_close(_db);
        _db = nullptr;
        return false;
    }
    if (!load(groups, nextId, error, memoryBytes, maxMessages)) {
        sqlite3_close(_db);
        _db = nullptr;
        return false;
    }
    // Reading back what a group kept here alone, beside the writer: waiting
    // at most for one commit to finish (sqlite3_busy_timeout).
    if (sqlite3_open_v2(file.c_str(), &_reader, SQLITE_OPEN_READWRITE, nullptr) != SQLITE_OK) {
        error = file + ": " + (_reader ? sqlite3_errmsg(_reader) : "cannot open");
        sqlite3_close(_reader);
        _reader = nullptr;
        sqlite3_close(_db);
        _db = nullptr;
        return false;
    }
    sqlite3_busy_timeout(_reader, 5000);
    _onCommit = std::move(committed);
    _quit = false;
    _writer = std::thread([this] { server_os::nameThisThread("mb-groups"); write(); });
    return true;
}

bool GroupStore::load(std::vector<StoredGroup>& groups, uint64_t& nextId, std::string& error, uint64_t memoryBytes,
                      size_t maxMessages) {
    std::map<std::pair<std::string, std::string>, size_t> index;
    sqlite3_stmt* statement = nullptr;
    if (sqlite3_prepare_v2(_db, "SELECT connection, name, filters, events, pick, expiry, on_full, exclude, "
                                "empty_since, subscribe, exclude_filters, max_disk FROM groups", -1, &statement,
                           nullptr) != SQLITE_OK) {
        error = path() + ": " + sqlite3_errmsg(_db);
        return false;
    }
    while (sqlite3_step(statement) == SQLITE_ROW) {
        StoredGroup group;
        group.connection = column(statement, 0);
        group.name = column(statement, 1);
        group.options.group = group.name;
        group.options.connection = group.connection;
        group.options.filters = split(sqlite3_column_blob(statement, 2), sqlite3_column_bytes(statement, 2));
        group.options.events = sqlite3_column_int(statement, 3) != 0;
        group.options.pick = (AppPick)sqlite3_column_int(statement, 4);
        group.options.expirySeconds = (uint32_t)sqlite3_column_int64(statement, 5);
        group.options.onFull = (AppOnFull)sqlite3_column_int(statement, 6);
        group.options.excludeOrigins = split(sqlite3_column_blob(statement, 7), sqlite3_column_bytes(statement, 7));
        group.emptySinceMs = sqlite3_column_int64(statement, 8);
        const std::string subscribe = column(statement, 9);
        group.options.subscribeOptions.assign(subscribe.begin(), subscribe.end());
        group.options.excludeFilters = split(sqlite3_column_blob(statement, 10), sqlite3_column_bytes(statement, 10));
        group.options.maxDiskBytes = (uint64_t)sqlite3_column_int64(statement, 11);
        index[std::make_pair(group.connection, group.name)] = groups.size();
        groups.push_back(std::move(group));
    }
    sqlite3_finalize(statement);

    nextId = 1;
    if (sqlite3_prepare_v2(_db, "SELECT id, connection, name, message FROM messages ORDER BY id", -1, &statement,
                           nullptr) != SQLITE_OK) {
        error = path() + ": " + sqlite3_errmsg(_db);
        return false;
    }
    // INTO MEMORY UP TO EACH GROUP'S SHARE, in order; the rest stays here,
    // named, read back as its group has room - a group that kept gigabytes
    // on disk does not come back as gigabytes of memory.
    const uint64_t share = memoryBytes ? memoryBytes / std::max<size_t>(1, groups.size()) : 0;
    std::vector<uint64_t> held(groups.size(), 0);
    while (sqlite3_step(statement) == SQLITE_ROW) {
        const uint64_t id = (uint64_t)sqlite3_column_int64(statement, 0);
        nextId = std::max(nextId, id + 1);
        auto found = index.find(std::make_pair(column(statement, 1), column(statement, 2)));
        if (found == index.end()) continue;   // its group went; the row goes at the next drop
        StoredGroup& group = groups[found->second];
        const int size = sqlite3_column_bytes(statement, 3);
        // About what it costs held (AppHub's costOf): the message, its
        // entry and their blocks, beside its bytes.
        const uint64_t cost = (uint64_t)size + sizeof(AppMessage) + 256;
        if (!group.onDisk.empty() || group.messages.size() >= maxMessages ||
            (share != 0 && held[found->second] + cost > share)) {
            group.onDisk.emplace_back(id, (uint64_t)size + group.name.size() + group.connection.size());
            continue;
        }
        std::shared_ptr<AppMessage> message(new AppMessage());
        if (!decodeMessage(sqlite3_column_blob(statement, 3), size, *message)) continue;
        held[found->second] += cost;
        group.messages.emplace_back(id, std::move(message));
    }
    sqlite3_finalize(statement);
    // Rows of groups that are no longer kept.
    exec(_db, "DELETE FROM messages WHERE NOT EXISTS (SELECT 1 FROM groups g "
              "WHERE g.connection = messages.connection AND g.name = messages.name)");
    return true;
}

void GroupStore::close() {
    {
        std::lock_guard<std::mutex> guard(_lock);
        _quit = true;
    }
    _wake.notify_all();
    if (_writer.joinable()) _writer.join();
    {
        std::lock_guard<std::mutex> guard(_readLock);
        if (_reader) {
            sqlite3_close(_reader);
            _reader = nullptr;
        }
    }
    if (_db) {
        sqlite3_close(_db);
        _db = nullptr;
    }
}

uint64_t GroupStore::queue(Change change) {
    uint64_t number;
    {
        std::lock_guard<std::mutex> guard(_lock);
        if (change.kind == Change::DropMessage) {
            auto put = _pendingPut.find(change.id);
            if (put != _pendingPut.end()) {
                // ACKNOWLEDGED BEFORE IT WAS WRITTEN: neither is. The put
                // stays in the queue as Nothing, so the writer still says
                // committed past it.
                Change& gone = _queue[(size_t)(put->second - _queueBase)];
                if (gone.now && _nowWaiting > 0) _nowWaiting--;
                gone.kind = Change::Nothing;
                gone.pending.reset();
                std::string().swap(gone.message);
                _pendingPut.erase(put);
                return _queued;
            }
        }
        change.at = std::chrono::steady_clock::now();
        change.number = number = ++_queued;
        if (change.kind == Change::PutMessage) _pendingPut[change.id] = _queueBase + _queue.size();
        if (change.kind == Change::PutMessage && change.now) _nowWaiting++;
        _queue.push_back(std::move(change));
    }
    _wake.notify_one();
    return number;
}

uint64_t GroupStore::putGroup(const std::string& name, const std::string& connection,
                              const AppConsumeOptions& options, int64_t emptySinceMs) {
    Change change;
    change.kind = Change::PutGroup;
    change.name = name;
    change.connection = connection;
    change.options = options;
    change.emptySinceMs = emptySinceMs;
    return queue(std::move(change));
}

uint64_t GroupStore::dropGroup(const std::string& name, const std::string& connection) {
    Change change;
    change.kind = Change::DropGroup;
    change.name = name;
    change.connection = connection;
    return queue(std::move(change));
}

uint64_t GroupStore::putMessage(uint64_t id, const std::string& name, const std::string& connection,
                                const std::shared_ptr<const AppMessage>& message, bool now) {
    Change change;
    change.kind = Change::PutMessage;
    change.id = id;
    change.now = now;
    change.name = name;
    change.connection = connection;
    change.pending = message;
    change.bytes = message ? message->payload.size() + message->topic.size() : 0;
    if (_config.writeAfterMs == 0 && message) change.message = encodeMessage(*message);
    return queue(std::move(change));
}

uint64_t GroupStore::dropMessage(uint64_t id) {
    Change change;
    change.kind = Change::DropMessage;
    change.id = id;
    return queue(std::move(change));
}

bool GroupStore::flush(uint32_t ms) {
    std::unique_lock<std::mutex> guard(_lock);
    const uint64_t wanted = _queued;
    _flushing = true;
    _wake.notify_one();
    const bool done = _done.wait_for(guard, std::chrono::milliseconds(ms), [&] { return _committed.load() >= wanted; });
    _flushing = false;
    return done;
}

// Changes past which a commit does not wait for batchMs: as many as one
// transaction should hold.
const size_t kBatchMost = 20000;

void GroupStore::write() {
    const auto after = std::chrono::milliseconds(_config.writeAfterMs);
    std::unique_lock<std::mutex> guard(_lock);
    while (true) {
        _wake.wait(guard, [&] { return _quit || !_queue.empty(); });
        if (_queue.empty() && _quit) break;
        // WHAT IS DUE: the queue's front, up to the first message put less
        // than writeAfterMs ago - everything behind that is younger still.
        // Stopping (_quit) or flush(): all of it.
        const auto now = std::chrono::steady_clock::now();
        const bool all = _quit || _flushing || _config.writeAfterMs == 0;
        size_t due = 0;
        size_t overdue = 0;
        while (due < _queue.size()) {
            const Change& c = _queue[due];
            if (!all && c.kind == Change::PutMessage && !c.now && now - c.at < after) break;
            if (c.kind == Change::PutMessage) overdue += c.bytes;
            due++;
        }
        // ONE COMMIT IN batchMs AT MOST. Each commit writes every page it
        // touched in full - the table's last page, its index's, the oldest's
        // pages where a dead group drops - so a message a commit wrote a page
        // or four for a few hundred bytes: a dead group spilling a few thousand
        // a second wrote ten times what it kept. Taken together they share
        // their pages. Not when stopping or flushing, nor once a commit takes
        // longer than this: then there is no wait at all. With every message
        // written at once (writeAfterMs 0) as well, if asked for: AppHub's
        // sync: full has it 0 unless set.
        if (!_quit && !_flushing && _config.batchMs != 0 && due + _nowWaiting < kBatchMost) {
            const auto next = _lastCommit + std::chrono::milliseconds(_config.batchMs);
            if (now < next) {
                _overdueBytes.store(overdue, std::memory_order_relaxed);
                _wake.wait_until(guard, next);
                continue;
            }
        }
        // KEPT HERE ALONE (`now`) behind a younger message still in its wait:
        // taken out of turn - nothing else holds it, so it is not left in
        // memory for writeAfterMs. Not past a group dropped: a group made
        // again under its name could have its rows deleted by it.
        // Each change is looked at once: the scan goes on from where the
        // last one stopped (_scanFrom), never over the whole queue again.
        std::vector<Change> early;
        if (_nowWaiting > 0 && due < _queue.size()) {
            size_t at = std::max<size_t>(due, _scanFrom > _queueBase ? (size_t)(_scanFrom - _queueBase) : 0);
            for (; at < _queue.size(); at++) {
                Change& c = _queue[at];
                if (c.kind == Change::DropGroup) break;
                if (c.kind != Change::PutMessage || !c.now) continue;
                _pendingPut.erase(c.id);
                _nowWaiting--;
                overdue += c.bytes;
                early.push_back(std::move(c));
                c.kind = Change::Nothing;      // its place kept, so the positions hold
                c.pending.reset();
                std::string().swap(c.message);
            }
            _scanFrom = _queueBase + at;
        }
        _overdueBytes.store(overdue, std::memory_order_relaxed);
        if (due == 0 && early.empty()) {
            // The front is a message still inside its wait: wake when it is
            // due, or at a new change, a flush or the end.
            _wake.wait_until(guard, _queue.front().at + after);
            continue;
        }
        std::vector<Change> batch;
        batch.reserve(due + early.size());
        for (size_t n = 0; n < due; n++) {
            Change& c = _queue.front();
            if (c.kind == Change::PutMessage) {
                _pendingPut.erase(c.id);
                if (c.now && _nowWaiting > 0) _nowWaiting--;
            }
            batch.push_back(std::move(c));
            _queue.pop_front();
            _queueBase++;
        }
        // Every change up to the front taken is on disk after this commit;
        // one taken out of turn says nothing of those before it.
        const uint64_t last = due ? batch.back().number : 0;
        for (Change& c : early) batch.push_back(std::move(c));
        for (const Change& c : batch) {
            if (c.kind == Change::PutMessage && c.now && c.pending) _writing[c.id] = c.pending;
        }
        guard.unlock();
        for (Change& c : batch) {
            if (c.kind == Change::PutMessage && c.message.empty() && c.pending) c.message = encodeMessage(*c.pending);
            c.pending.reset();
        }
        if (!apply(batch)) _failures++;
        _lastCommit = std::chrono::steady_clock::now();
        _commits++;
        _changes += batch.size();
        _overdueBytes.store(0, std::memory_order_relaxed);
        // Whether or not it reached the disk: a writer that cannot write
        // must not hold every publisher's PUBACK for ever.
        if (last != 0) _committed.store(last);
        if (_onCommit) _onCommit();
        guard.lock();
        _writing.clear();
        _done.notify_all();
    }
}

bool GroupStore::apply(const std::vector<Change>& batch) {
    if (!exec(_db, "BEGIN")) return false;
    sqlite3_stmt* putGroup = nullptr;
    sqlite3_stmt* dropGroup = nullptr;
    sqlite3_stmt* dropGroupMessages = nullptr;
    sqlite3_stmt* putMessage = nullptr;
    sqlite3_stmt* dropMessage = nullptr;
    bool ok =
        sqlite3_prepare_v2(_db,
                           "INSERT OR REPLACE INTO groups(connection, name, filters, events, pick, expiry, on_full, "
                           "exclude, empty_since, subscribe, exclude_filters, max_disk) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                           -1, &putGroup, nullptr) == SQLITE_OK &&
        sqlite3_prepare_v2(_db, "DELETE FROM groups WHERE connection=? AND name=?", -1, &dropGroup, nullptr) ==
            SQLITE_OK &&
        sqlite3_prepare_v2(_db, "DELETE FROM messages WHERE connection=? AND name=?", -1, &dropGroupMessages,
                           nullptr) == SQLITE_OK &&
        sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO messages VALUES(?,?,?,?)", -1, &putMessage, nullptr) ==
            SQLITE_OK &&
        sqlite3_prepare_v2(_db, "DELETE FROM messages WHERE id=?", -1, &dropMessage, nullptr) == SQLITE_OK;
    for (size_t i = 0; ok && i < batch.size(); i++) {
        const Change& c = batch[i];
        sqlite3_stmt* s = nullptr;
        switch (c.kind) {
        case Change::PutGroup:
            s = putGroup;
            bindBlob(s, 1, c.connection);
            bindBlob(s, 2, c.name);
            bindBlob(s, 3, joined(c.options.filters));
            sqlite3_bind_int(s, 4, c.options.events ? 1 : 0);
            sqlite3_bind_int(s, 5, (int)c.options.pick);
            sqlite3_bind_int64(s, 6, c.options.expirySeconds);
            sqlite3_bind_int(s, 7, (int)c.options.onFull);
            bindBlob(s, 8, joined(c.options.excludeOrigins));
            sqlite3_bind_int64(s, 9, c.emptySinceMs);
            bindBlob(s, 10, std::string(c.options.subscribeOptions.begin(), c.options.subscribeOptions.end()));
            bindBlob(s, 11, joined(c.options.excludeFilters));
            sqlite3_bind_int64(s, 12, (sqlite3_int64)c.options.maxDiskBytes);
            break;
        case Change::DropGroup:
            bindBlob(dropGroupMessages, 1, c.connection);
            bindBlob(dropGroupMessages, 2, c.name);
            ok = sqlite3_step(dropGroupMessages) == SQLITE_DONE;
            sqlite3_reset(dropGroupMessages);
            s = dropGroup;
            bindBlob(s, 1, c.connection);
            bindBlob(s, 2, c.name);
            break;
        case Change::PutMessage:
            s = putMessage;
            sqlite3_bind_int64(s, 1, (sqlite3_int64)c.id);
            bindBlob(s, 2, c.connection);
            bindBlob(s, 3, c.name);
            bindBlob(s, 4, c.message);
            break;
        case Change::DropMessage:
            s = dropMessage;
            sqlite3_bind_int64(s, 1, (sqlite3_int64)c.id);
            break;
        case Change::Nothing:
            continue;
        }
        ok = ok && sqlite3_step(s) == SQLITE_DONE;
        sqlite3_reset(s);
    }
    sqlite3_finalize(putGroup);
    sqlite3_finalize(dropGroup);
    sqlite3_finalize(dropGroupMessages);
    sqlite3_finalize(putMessage);
    sqlite3_finalize(dropMessage);
    if (!ok) {
        exec(_db, "ROLLBACK");
        return false;
    }
    return exec(_db, "COMMIT");
}

void GroupStore::readMessages(const std::vector<uint64_t>& ids,
                              std::unordered_map<uint64_t, std::shared_ptr<const AppMessage>>& out) {
    // Waiting for the writer, or being written: from memory. Neither, under
    // the lock: its commit is done, and the file has it.
    std::vector<uint64_t> fromFile;
    {
        std::lock_guard<std::mutex> guard(_lock);
        for (uint64_t id : ids) {
            auto put = _pendingPut.find(id);
            if (put != _pendingPut.end()) {
                const Change& c = _queue[(size_t)(put->second - _queueBase)];
                if (c.pending) {
                    out[id] = c.pending;
                    continue;
                }
                std::shared_ptr<AppMessage> m(new AppMessage());
                if (decodeMessage(c.message.data(), (int)c.message.size(), *m)) out[id] = std::move(m);
                continue;
            }
            auto writing = _writing.find(id);
            if (writing != _writing.end()) {
                out[id] = writing->second;
                continue;
            }
            fromFile.push_back(id);
        }
    }
    if (fromFile.empty()) return;
    std::lock_guard<std::mutex> guard(_readLock);
    if (_reader == nullptr) return;
    sqlite3_stmt* statement = nullptr;
    if (sqlite3_prepare_v2(_reader, "SELECT message FROM messages WHERE id=?", -1, &statement, nullptr) != SQLITE_OK) {
        return;
    }
    // One read transaction for them all.
    exec(_reader, "BEGIN");
    for (uint64_t id : fromFile) {
        sqlite3_bind_int64(statement, 1, (sqlite3_int64)id);
        if (sqlite3_step(statement) == SQLITE_ROW) {
            std::shared_ptr<AppMessage> m(new AppMessage());
            if (decodeMessage(sqlite3_column_blob(statement, 0), sqlite3_column_bytes(statement, 0), *m)) {
                out[id] = std::move(m);
            }
        }
        sqlite3_reset(statement);
    }
    exec(_reader, "COMMIT");
    sqlite3_finalize(statement);
}

GroupStoreStatus GroupStore::status() const {
    GroupStoreStatus out;
    out.commits = _commits.load();
    out.changes = _changes.load();
    out.failures = _failures.load();
    return out;
}
