// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#include "GroupStore.h"
#include "DiagnosticsLog.h"
#include "ServerOs.h"

#include "sqlite3.h"
#include "MqttProperties.h"
#include "MqttWire.h"

#include <algorithm>
#include <chrono>
#include <climits>
#include <cstdio>
#include <cstring>
#include <deque>
#include <map>
#include <set>
#include <unordered_map>



namespace {

// `kept`: every message a group holds that is in the file - its group by
// number (groups.gkey), what it is counted at (GroupStore::diskCostOf), the
// alias table it names (`names`, NULL: none) and its fields (encodeRecord).
// The index gives a group's messages in order, with their bytes, without
// reading the messages. `names`: each alias table once; `names_refs`: how
// many messages name it and what it is counted at (GroupStore::namesCostOf)
// - apart from the tables, so a commit changing the counts rewrites a page or
// two, not the tables' pages. (A file from before has `messages` instead,
// the group's name and a copy of its table on every row: moved into these at
// open - migrate().)
const char* const kTables =
    "CREATE TABLE IF NOT EXISTS groups(connection BLOB, name BLOB, filters BLOB, events INTEGER, "
    "  pick INTEGER, expiry INTEGER, on_full INTEGER, exclude BLOB, empty_since INTEGER, subscribe BLOB, "
    "  PRIMARY KEY(connection, name)) WITHOUT ROWID;"
    "CREATE TABLE IF NOT EXISTS kept(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, bytes INTEGER NOT NULL, "
    "  names INTEGER, message BLOB NOT NULL);"
    "CREATE INDEX IF NOT EXISTS kept_by_group ON kept(grp, id, bytes);"
    "CREATE TABLE IF NOT EXISTS names(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, data BLOB NOT NULL);"
    "CREATE TABLE IF NOT EXISTS names_refs(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, refs INTEGER NOT NULL, "
    "  bytes INTEGER NOT NULL);"
    "DROP INDEX IF EXISTS names_by_group;";

// Moving a file from before (migrate): a table is written again once this
// many ids have passed since it was last, so what the move remembers of the
// tables it wrote stays small.
const uint64_t kNamesSpan = 16384;

// PRAGMA user_version of a file converted from before whose old pages are
// still to be given back (compact()).
const int kCompactWanted = 0x4d42;

// Changes past which a commit does not wait for batchMs: as many as one
// transaction should hold. The writer, waiting for its next commit, is woken
// at every kBatchWake changes to see whether it is there.
const size_t kBatchMost = 20000;
const size_t kBatchWake = 5000;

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

// A file from before the groups' messages named their group by number gains
// the column; its groups are numbered at open.
bool addKeyColumn(sqlite3* db) {
    sqlite3_stmt* probe = nullptr;
    const bool has = sqlite3_prepare_v2(db, "SELECT gkey FROM groups LIMIT 0", -1, &probe, nullptr) == SQLITE_OK;
    sqlite3_finalize(probe);
    return has || exec(db, "ALTER TABLE groups ADD COLUMN gkey INTEGER");
}

bool hasTable(sqlite3* db, const char* name) {
    sqlite3_stmt* probe = nullptr;
    if (sqlite3_prepare_v2(db, "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", -1, &probe, nullptr) !=
        SQLITE_OK) {
        return false;
    }
    sqlite3_bind_text(probe, 1, name, -1, SQLITE_STATIC);
    const bool has = sqlite3_step(probe) == SQLITE_ROW;
    sqlite3_finalize(probe);
    return has;
}

int64_t single(sqlite3* db, const char* sql) {
    sqlite3_stmt* statement = nullptr;
    int64_t out = 0;
    if (sqlite3_prepare_v2(db, sql, -1, &statement, nullptr) == SQLITE_OK && sqlite3_step(statement) == SQLITE_ROW) {
        out = sqlite3_column_int64(statement, 0);
    }
    sqlite3_finalize(statement);
    return out;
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

// --- A message as a row: varint lengths and numbers, nothing repeated ---
//
// The fields of encodeMessage, each length and number a varint (one byte for
// most), the alias table left out - written once in `names`, named by the
// row. A Sparkplug DDATA of 282 bytes took 598 as encodeMessage has it: a
// host's table of 300 bytes in every message, each number 8 bytes.

void putVarint(std::string& out, uint64_t value) {
    while (value >= 0x80) {
        out.push_back((char)(uint8_t)(value | 0x80));
        value >>= 7;
    }
    out.push_back((char)(uint8_t)value);
}

size_t varintSize(uint64_t value) {
    size_t n = 1;
    while (value >= 0x80) {
        value >>= 7;
        n++;
    }
    return n;
}

void putField(std::string& out, const std::string& field) {
    putVarint(out, field.size());
    out += field;
}

size_t fieldSize(const std::string& field) { return varintSize(field.size()) + field.size(); }

uint64_t zigzag(int64_t v) { return ((uint64_t)v << 1) ^ (uint64_t)(v >> 63); }
int64_t unzigzag(uint64_t v) { return (int64_t)(v >> 1) ^ -(int64_t)(v & 1); }

struct VarintReader {
    const uint8_t* at;
    const uint8_t* end;
    bool ok = true;
    uint64_t number() {
        uint64_t value = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            if (at >= end) break;
            const uint8_t b = *at++;
            value |= (uint64_t)(b & 0x7F) << shift;
            if ((b & 0x80) == 0) return value;
        }
        ok = false;
        return 0;
    }
    std::string text() {
        const uint64_t size = number();
        if (!ok || (uint64_t)(end - at) < size) {
            ok = false;
            return std::string();
        }
        std::string out((const char*)at, (size_t)size);
        at += size;
        return out;
    }
};

const uint64_t kRecordRetain = 1u << 2, kRecordEvent = 1u << 3, kRecordProperties = 1u << 4;

std::string encodeRecord(const AppMessage& m) {
    std::string out;
    const std::string properties = m.properties.empty() ? std::string() : encodeProperties(m.properties);
    out.reserve(m.topic.size() + m.payload.size() + properties.size() + m.clientId.size() + 32);
    putVarint(out, (uint64_t)(m.qos & 3) | (m.retain ? kRecordRetain : 0) | (m.isEvent ? kRecordEvent : 0) |
                       (properties.empty() ? 0 : kRecordProperties) | ((uint64_t)m.sparkplugFlags << 8));
    putField(out, m.topic);
    putField(out, m.payload);
    if (!properties.empty()) putField(out, properties);
    putField(out, m.clientId);
    putField(out, m.login);
    putField(out, m.tag);
    putField(out, m.origin);
    putVarint(out, zigzag(m.brokerTimeMs));
    putField(out, m.connection);
    if (m.isEvent) {
        const AppClientEvent& e = m.event;
        putVarint(out, (uint64_t)e.kind | (uint64_t)(e.resumed ? 0x100 : 0));
        putField(out, e.clientId);
        putField(out, e.login);
        putField(out, e.filter);
        putField(out, e.address);
        putVarint(out, zigzag(e.timeMs));
        putVarint(out, e.reasonCode);
        putVarint(out, e.qos);
        putField(out, e.detail);
    }
    return out;
}

bool decodeRecord(const void* data, int size, const std::shared_ptr<const AppSparkplugNames>& names, AppMessage& m) {
    VarintReader r{(const uint8_t*)data, (const uint8_t*)data + (size > 0 ? size : 0)};
    const uint64_t flags = r.number();
    m.qos = (uint8_t)(flags & 3);
    m.retain = (flags & kRecordRetain) != 0;
    m.isEvent = (flags & kRecordEvent) != 0;
    m.sparkplugFlags = (uint8_t)(flags >> 8);
    m.topic = r.text();
    m.payload = r.text();
    if ((flags & kRecordProperties) != 0) {
        if (!decodeProperties(r.text(), m.properties)) return false;
    } else {
        m.properties.clear();
    }
    m.clientId = r.text();
    m.login = r.text();
    m.tag = r.text();
    m.origin = r.text();
    m.brokerTimeMs = unzigzag(r.number());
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
        e.timeMs = unzigzag(r.number());
        e.reasonCode = (uint32_t)r.number();
        e.qos = (uint32_t)r.number();
        e.detail = r.text();
    }
    m.sparkplugNames = names;
    return r.ok;
}

// An alias table: how many, then each alias, name and datatype (its low bit
// byName).
std::string encodeNames(const AppSparkplugNames& names) {
    std::string out;
    putVarint(out, names.size());
    for (const AppSparkplugName& n : names) {
        putVarint(out, n.alias);
        putField(out, n.name);
        putVarint(out, ((uint64_t)n.datatype << 1) | (n.byName ? 1 : 0));
    }
    return out;
}

std::shared_ptr<const AppSparkplugNames> decodeNames(const void* data, int size) {
    if (data == nullptr || size <= 0) return nullptr;
    VarintReader r{(const uint8_t*)data, (const uint8_t*)data + size};
    const uint64_t count = r.number();
    std::shared_ptr<AppSparkplugNames> out(new AppSparkplugNames());
    out->reserve((size_t)std::min<uint64_t>(count, (uint64_t)size));
    for (uint64_t i = 0; i < count && r.ok; i++) {
        AppSparkplugName n;
        n.alias = r.number();
        n.name = r.text();
        const uint64_t type = r.number();
        n.datatype = (uint32_t)(type >> 1);
        n.byName = (type & 1) != 0;
        out->push_back(n);
    }
    return r.ok ? out : nullptr;
}

// The alias tables a read names, each read from the file once and shared by
// every message that names it.
struct NamesReader {
    sqlite3_stmt* statement = nullptr;
    std::unordered_map<int64_t, std::shared_ptr<const AppSparkplugNames>> read;
    explicit NamesReader(sqlite3* db) {
        if (sqlite3_prepare_v2(db, "SELECT data FROM names WHERE id=?", -1, &statement, nullptr) != SQLITE_OK) {
            statement = nullptr;
        }
    }
    ~NamesReader() { sqlite3_finalize(statement); }
    std::shared_ptr<const AppSparkplugNames> get(sqlite3_stmt* row, int column) {
        if (sqlite3_column_type(row, column) == SQLITE_NULL || statement == nullptr) return nullptr;
        const int64_t id = sqlite3_column_int64(row, column);
        auto found = read.find(id);
        if (found != read.end()) return found->second;
        std::shared_ptr<const AppSparkplugNames> names;
        sqlite3_bind_int64(statement, 1, id);
        if (sqlite3_step(statement) == SQLITE_ROW) {
            names = decodeNames(sqlite3_column_blob(statement, 0), sqlite3_column_bytes(statement, 0));
        }
        sqlite3_reset(statement);
        read[id] = names;
        return names;
    }
};

// A row and its index entry beside the record: the row's header, id, group,
// bytes and names; the index entry's group, id and bytes.
const uint64_t kRowCost = 40;

// A table's row and its count beside the table: their headers, ids, group,
// count and bytes.
const uint64_t kNamesRowCost = 32;

// Every table's count, from the messages that name it: a file from before
// the tables were counted.
std::string countNamesSql() {
    return "INSERT OR REPLACE INTO names_refs(id, grp, refs, bytes) SELECT kept.names, names.grp, count(*), "
           "length(names.data) + " + std::to_string(kNamesRowCost) +
           " FROM kept JOIN names ON names.id=kept.names GROUP BY kept.names";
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

// The writer's statements on its connection, made once when the file is
// opened: a commit made each of them again, every time.
struct GroupStore::Statements {
    sqlite3_stmt* putGroup = nullptr;
    sqlite3_stmt* dropGroup = nullptr;
    sqlite3_stmt* dropGroupMessages = nullptr;
    sqlite3_stmt* dropGroupNames = nullptr;
    sqlite3_stmt* dropGroupCounts = nullptr;
    sqlite3_stmt* putMessage = nullptr;
    sqlite3_stmt* namedBy = nullptr;          // the table a message names
    sqlite3_stmt* dropMessage = nullptr;
    sqlite3_stmt* count = nullptr;            // a table's count changed
    sqlite3_stmt* countOf = nullptr;          // and what it is now, its group and its bytes
    sqlite3_stmt* putNames = nullptr;
    sqlite3_stmt* putCount = nullptr;
    sqlite3_stmt* dropNames = nullptr;
    sqlite3_stmt* dropCount = nullptr;
    sqlite3_stmt* begin = nullptr;
    sqlite3_stmt* commit = nullptr;

    bool prepare(sqlite3* db) {
        const struct {
            sqlite3_stmt** statement;
            const char* sql;
        } all[] = {
            {&putGroup, "INSERT OR REPLACE INTO groups(connection, name, filters, events, pick, expiry, on_full, "
                        "exclude, empty_since, subscribe, exclude_filters, max_disk, gkey) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)"},
            {&dropGroup, "DELETE FROM groups WHERE connection=? AND name=?"},
            {&dropGroupMessages, "DELETE FROM kept WHERE grp=?"},
            {&dropGroupNames, "DELETE FROM names WHERE grp=?"},
            {&dropGroupCounts, "DELETE FROM names_refs WHERE grp=?"},
            // OR IGNORE, not OR REPLACE: a statement that may replace a row
            // keeps a statement journal - in memory, 64 kB made and freed at
            // each row, the pages it touches copied in: half the writer's
            // time. An id is never put twice; one that were is left as it is.
            {&putMessage, "INSERT OR IGNORE INTO kept(id, grp, bytes, names, message) VALUES(?,?,?,?,?)"},
            // Not one DELETE ... RETURNING: SQLite gathers what RETURNING
            // gives in a table of its own, made and freed at each step.
            {&namedBy, "SELECT names FROM kept WHERE id=?"},
            {&dropMessage, "DELETE FROM kept WHERE id=?"},
            {&count, "UPDATE names_refs SET refs=refs+? WHERE id=?"},
            {&countOf, "SELECT refs, grp, bytes FROM names_refs WHERE id=?"},
            {&putNames, "INSERT OR REPLACE INTO names(id, grp, data) VALUES(?,?,?)"},
            {&putCount, "INSERT OR REPLACE INTO names_refs(id, grp, refs, bytes) VALUES(?,?,?,?)"},
            {&dropNames, "DELETE FROM names WHERE id=?"},
            {&dropCount, "DELETE FROM names_refs WHERE id=?"},
            {&begin, "BEGIN"},
            {&commit, "COMMIT"},
        };
        for (const auto& one : all) {
            if (sqlite3_prepare_v3(db, one.sql, -1, SQLITE_PREPARE_PERSISTENT, one.statement, nullptr) != SQLITE_OK) {
                return false;
            }
        }
        return true;
    }
    ~Statements() {
        for (sqlite3_stmt* s : {putGroup, dropGroup, dropGroupMessages, dropGroupNames, dropGroupCounts, putMessage,
                                namedBy, dropMessage, count, countOf, putNames, putCount, dropNames, dropCount, begin,
                                commit}) {
            sqlite3_finalize(s);
        }
    }
};

namespace {

// Runs a statement made once to its end, then makes it ready again.
bool run(sqlite3_stmt* statement) {
    int rc;
    while ((rc = sqlite3_step(statement)) == SQLITE_ROW) {
    }
    sqlite3_reset(statement);
    return rc == SQLITE_DONE;
}

} // namespace

GroupStore::GroupStore(const GroupStoreConfig& config) : _config(config) {}

GroupStore::~GroupStore() {
    close();
}

std::string GroupStore::path() const {
    return _config.directory + "/groups.db";
}

bool GroupStore::openFile(sqlite3*& db, int flags, std::string& error) {
    const std::string file = path();
    if (sqlite3_open_v2(file.c_str(), &db, flags, nullptr) != SQLITE_OK) {
        error = file + ": " + (db ? sqlite3_errmsg(db) : "cannot open");
        sqlite3_close(db);
        db = nullptr;
        return false;
    }
    sqlite3_busy_timeout(db, 5000);
    // As open() says: a rollback journal, kept, synced at every commit.
    if (!exec(db, "PRAGMA journal_mode=PERSIST") || !exec(db, "PRAGMA journal_size_limit=4194304") ||
        !exec(db, "PRAGMA synchronous=FULL")) {
        error = file + ": " + sqlite3_errmsg(db);
        sqlite3_close(db);
        db = nullptr;
        return false;
    }
    return true;
}

bool GroupStore::open(std::vector<StoredGroup>& groups, uint64_t& nextId, std::function<void()> committed,
                      std::string& error, uint64_t memoryBytes, size_t maxMessages) {
    server_os::makeDirectory(_config.directory, 0700);
    const std::string file = path();
    // A copy being made when the server stopped (compact()): the file
    // itself is whole, and the copy is made again.
    std::remove((file + ".compact").c_str());
    std::remove((file + ".compact-journal").c_str());
    if (!openFile(_db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, error)) return false;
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
    // and commits come at most every batchMs. (openFile.)
    //
    // A file from before the tables were counted (names, no names_refs):
    // counted at open.
    const bool countNames = hasTable(_db, "names") && !hasTable(_db, "names_refs");
    if (!exec(_db, kTables) || !addSubscribeColumn(_db) || !addExcludeFiltersColumn(_db) || !addMaxDiskColumn(_db) ||
        !addKeyColumn(_db) ||
        (countNames && !exec(_db, countNamesSql().c_str()))) {
        error = file + ": " + sqlite3_errmsg(_db);
        sqlite3_close(_db);
        _db = nullptr;
        return false;
    }
    _statements.reset(new Statements());
    if (!load(groups, nextId, error, memoryBytes, maxMessages) || !_statements->prepare(_db)) {
        if (error.empty()) error = file + ": " + sqlite3_errmsg(_db);
        _statements.reset();
        sqlite3_close(_db);
        _db = nullptr;
        return false;
    }
    // Reading back what a group kept here alone, beside the writer: waiting
    // at most for one commit to finish (sqlite3_busy_timeout).
    if (!openFile(_reader, SQLITE_OPEN_READWRITE, error)) {
        _statements.reset();
        sqlite3_close(_db);
        _db = nullptr;
        return false;
    }
    _onCommit = std::move(committed);
    _quit = false;
    _writer = std::thread([this] { server_os::nameThisThread("mb-groups"); write(); });
    return true;
}

bool GroupStore::load(std::vector<StoredGroup>& groups, uint64_t& nextId, std::string& error, uint64_t memoryBytes,
                      size_t maxMessages) {
    std::vector<int64_t> keys;
    std::vector<size_t> unnumbered;
    sqlite3_stmt* statement = nullptr;
    if (sqlite3_prepare_v2(_db, "SELECT connection, name, filters, events, pick, expiry, on_full, exclude, "
                                "empty_since, subscribe, exclude_filters, max_disk, gkey FROM groups", -1, &statement,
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
        const int64_t key = sqlite3_column_int64(statement, 12);
        if (key <= 0) unnumbered.push_back(groups.size());
        _nextKey = std::max(_nextKey, key + 1);
        keys.push_back(key);
        groups.push_back(std::move(group));
    }
    sqlite3_finalize(statement);
    // Groups from a file from before: numbered now.
    if (!unnumbered.empty()) {
        exec(_db, "BEGIN");
        sqlite3_stmt* number = nullptr;
        sqlite3_prepare_v2(_db, "UPDATE groups SET gkey=? WHERE connection=? AND name=?", -1, &number, nullptr);
        for (size_t i : unnumbered) {
            keys[i] = _nextKey++;
            sqlite3_bind_int64(number, 1, keys[i]);
            bindBlob(number, 2, groups[i].connection);
            bindBlob(number, 3, groups[i].name);
            sqlite3_step(number);
            sqlite3_reset(number);
        }
        sqlite3_finalize(number);
        if (!exec(_db, "COMMIT")) {
            error = path() + ": " + sqlite3_errmsg(_db);
            exec(_db, "ROLLBACK");
            return false;
        }
    }
    std::map<std::pair<std::string, std::string>, int64_t> byName;
    std::set<int64_t> known;
    for (size_t i = 0; i < groups.size(); i++) {
        byName[std::make_pair(groups[i].connection, groups[i].name)] = keys[i];
        known.insert(keys[i]);
    }
    if (hasTable(_db, "messages") && !migrate(byName, error)) return false;
    {
        std::lock_guard<std::mutex> guard(_lock);
        _keys = byName;
    }

    // Rows of groups that are no longer kept: each group in the file looked
    // at once, through the index.
    {
        sqlite3_stmt* next = nullptr;
        sqlite3_stmt* drop = nullptr;
        if (sqlite3_prepare_v2(_db, "SELECT grp FROM kept WHERE grp>? ORDER BY grp LIMIT 1", -1, &next, nullptr) ==
                SQLITE_OK &&
            sqlite3_prepare_v2(_db, "DELETE FROM kept WHERE grp=?", -1, &drop, nullptr) == SQLITE_OK) {
            int64_t after = INT64_MIN;
            while (true) {
                sqlite3_bind_int64(next, 1, after);
                if (sqlite3_step(next) != SQLITE_ROW) break;
                after = sqlite3_column_int64(next, 0);
                sqlite3_reset(next);
                if (known.count(after) != 0) continue;
                sqlite3_bind_int64(drop, 1, after);
                sqlite3_step(drop);
                sqlite3_reset(drop);
            }
        }
        sqlite3_finalize(next);
        sqlite3_finalize(drop);
    }
    // Tables no message names (a group's gone, or a count that says none).
    exec(_db, "DELETE FROM names_refs WHERE refs<=0 OR grp NOT IN (SELECT gkey FROM groups)");
    exec(_db, "DELETE FROM names WHERE id NOT IN (SELECT id FROM names_refs)");
    nextId = (uint64_t)std::max<int64_t>(single(_db, "SELECT max(id) FROM kept"),
                                         single(_db, "SELECT max(id) FROM names")) + 1;
    {
        // What each group's tables take: counted against its disk allowance.
        sqlite3_stmt* bytes = nullptr;
        if (sqlite3_prepare_v2(_db, "SELECT grp, total(bytes) FROM names_refs GROUP BY grp", -1, &bytes, nullptr) ==
            SQLITE_OK) {
            std::lock_guard<std::mutex> guard(_lock);
            while (sqlite3_step(bytes) == SQLITE_ROW) {
                chargeNames(sqlite3_column_int64(bytes, 0), (int64_t)sqlite3_column_double(bytes, 1));
            }
        }
        sqlite3_finalize(bytes);
    }
    _compact = single(_db, "PRAGMA user_version") == kCompactWanted;

    // INTO MEMORY UP TO EACH GROUP'S SHARE, in order; the rest stays here,
    // counted, read back as its group has room - a group that kept gigabytes
    // on disk does not come back as gigabytes of memory, nor as a list of
    // every message it kept.
    const uint64_t share = memoryBytes ? memoryBytes / std::max<size_t>(1, groups.size()) : 0;
    sqlite3_stmt* rest = nullptr;
    if (sqlite3_prepare_v2(_db, "SELECT id, names, message FROM kept WHERE grp=? ORDER BY id", -1, &statement,
                           nullptr) != SQLITE_OK ||
        sqlite3_prepare_v2(_db, "SELECT count(*), total(bytes) FROM kept WHERE grp=? AND id>=?", -1, &rest,
                           nullptr) != SQLITE_OK) {
        error = path() + ": " + sqlite3_errmsg(_db);
        sqlite3_finalize(statement);
        sqlite3_finalize(rest);
        return false;
    }
    for (size_t i = 0; i < groups.size(); i++) {
        StoredGroup& group = groups[i];
        NamesReader names(_db);
        uint64_t held = 0;
        sqlite3_bind_int64(statement, 1, keys[i]);
        while (sqlite3_step(statement) == SQLITE_ROW) {
            const uint64_t id = (uint64_t)sqlite3_column_int64(statement, 0);
            const int size = sqlite3_column_bytes(statement, 2);
            // About what it costs held (AppHub's costOf): the message, its
            // entry and their blocks, beside its bytes.
            const uint64_t cost = (uint64_t)size + sizeof(AppMessage) + 256;
            if (group.messages.size() >= maxMessages || (share != 0 && held + cost > share)) {
                group.onDiskFrom = id;
                break;
            }
            std::shared_ptr<AppMessage> message(new AppMessage());
            if (!decodeRecord(sqlite3_column_blob(statement, 2), size, names.get(statement, 1), *message)) continue;
            held += cost;
            group.messages.emplace_back(id, std::move(message));
        }
        sqlite3_reset(statement);
        if (group.onDiskFrom != 0) {
            sqlite3_bind_int64(rest, 1, keys[i]);
            sqlite3_bind_int64(rest, 2, (sqlite3_int64)group.onDiskFrom);
            if (sqlite3_step(rest) == SQLITE_ROW) {
                group.onDisk = (uint64_t)sqlite3_column_int64(rest, 0);
                group.diskBytes = (uint64_t)sqlite3_column_double(rest, 1);
            }
            sqlite3_reset(rest);
        }
    }
    sqlite3_finalize(statement);
    sqlite3_finalize(rest);
    return true;
}

// A FILE FROM BEFORE: its messages, each with its group's name and a copy of
// its alias table, moved into `kept` and `names` some thousands at a time,
// then every table counted and the old table dropped, in one commit.
// Stopped part way (killed), it starts again: a row moved twice is the same
// row.
// Said in the log, start and end: a million messages take some seconds, and
// the server serves nothing meanwhile. The space the old rows took is given
// back once the server runs (compact()).
bool GroupStore::migrate(const std::map<std::pair<std::string, std::string>, int64_t>& keys, std::string& error) {
    const long long total = (long long)single(_db, "SELECT count(*) FROM messages");
    std::fprintf(stdout, "modbee-mqtt serve: consumer groups: converting %lld message(s) kept by an earlier version "
                         "in %s - the server starts when it is done\n", total, path().c_str());
    std::fflush(stdout);
    const auto started = std::chrono::steady_clock::now();
    sqlite3_stmt* select = nullptr;
    sqlite3_stmt* put = nullptr;
    sqlite3_stmt* putNames = nullptr;
    bool ok = sqlite3_prepare_v2(_db, "SELECT id, connection, name, message FROM messages WHERE id>? ORDER BY id "
                                      "LIMIT 16384", -1,
                                 &select, nullptr) == SQLITE_OK &&
              sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO kept(id, grp, bytes, names, message) "
                                      "VALUES(?,?,?,?,?)", -1, &put, nullptr) == SQLITE_OK &&
              sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO names(id, grp, data) VALUES(?,?,?)", -1, &putNames,
                                 nullptr) == SQLITE_OK;
    // An alias table, encoded, with its group: the row it went to.
    std::map<std::pair<int64_t, std::string>, uint64_t> written;
    long long done = 0;
    int64_t after = 0;
    while (ok) {
        ok = exec(_db, "BEGIN");
        size_t rows = 0;
        sqlite3_bind_int64(select, 1, after);
        while (ok && sqlite3_step(select) == SQLITE_ROW) {
            rows++;
            after = sqlite3_column_int64(select, 0);
            const uint64_t id = (uint64_t)after;
            auto key = keys.find(std::make_pair(column(select, 1), column(select, 2)));
            if (key == keys.end()) continue;    // its group went
            AppMessage m;
            if (!decodeMessage(sqlite3_column_blob(select, 3), sqlite3_column_bytes(select, 3), m)) continue;
            sqlite3_bind_null(put, 4);
            if (!m.names().empty()) {
                const std::pair<int64_t, std::string> names(key->second, encodeNames(m.names()));
                auto row = written.find(names);
                if (row == written.end() || id >= row->second + kNamesSpan) {
                    sqlite3_bind_int64(putNames, 1, (sqlite3_int64)id);
                    sqlite3_bind_int64(putNames, 2, key->second);
                    bindBlob(putNames, 3, names.second);
                    ok = sqlite3_step(putNames) == SQLITE_DONE;
                    sqlite3_reset(putNames);
                    written[names] = id;
                    sqlite3_bind_int64(put, 4, (sqlite3_int64)id);
                } else {
                    sqlite3_bind_int64(put, 4, (sqlite3_int64)row->second);
                }
            }
            sqlite3_bind_int64(put, 1, (sqlite3_int64)id);
            sqlite3_bind_int64(put, 2, key->second);
            sqlite3_bind_int64(put, 3, (sqlite3_int64)diskCostOf(m));
            bindBlob(put, 5, encodeRecord(m));
            ok = ok && sqlite3_step(put) == SQLITE_DONE;
            sqlite3_reset(put);
        }
        sqlite3_reset(select);
        // Tables written long enough ago are written again, not named.
        for (auto at = written.begin(); at != written.end();) {
            if ((uint64_t)after >= at->second + kNamesSpan) at = written.erase(at);
            else ++at;
        }
        if (!ok) {
            exec(_db, "ROLLBACK");
            break;
        }
        ok = exec(_db, "COMMIT");
        done += (long long)rows;
        if (rows == 0) break;
    }
    sqlite3_finalize(select);
    sqlite3_finalize(put);
    sqlite3_finalize(putNames);
    // Every table counted, the old table gone and the file marked to give
    // its space back: all or none.
    ok = ok && exec(_db, "BEGIN");
    if (ok) {
        ok = exec(_db, "DELETE FROM names_refs") && exec(_db, countNamesSql().c_str()) &&
             exec(_db, "DELETE FROM names WHERE id NOT IN (SELECT id FROM names_refs)") &&
             exec(_db, "DROP TABLE messages") &&
             exec(_db, ("PRAGMA user_version=" + std::to_string(kCompactWanted)).c_str()) && exec(_db, "COMMIT");
        if (!ok) exec(_db, "ROLLBACK");
    }
    if (!ok) {
        error = path() + ": moving the messages kept by an older version: " + sqlite3_errmsg(_db);
        return false;
    }
    std::fprintf(stdout, "modbee-mqtt serve: consumer groups: converted %lld message(s) in %.1f s\n", done,
                 std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count());
    std::fflush(stdout);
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
    _statements.reset();
    if (_db) {
        sqlite3_close(_db);
        _db = nullptr;
    }
}

uint64_t GroupStore::queue(Change change) {
    uint64_t number;
    bool wake = false;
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
                if (put->second < _dueEnd) _dueBytes -= std::min(_dueBytes, gone.bytes);
                if (gone.namesRow != 0) namesPutDone(gone.key, gone.names.get(), gone.namesRow);
                gone.kind = Change::Nothing;
                gone.pending.reset();
                gone.names.reset();
                std::string().swap(gone.message);
                _pendingPut.erase(put);
                return _queued;
            }
        }
        change.at = std::chrono::steady_clock::now();
        change.number = number = ++_queued;
        const bool now = change.kind == Change::PutMessage && change.now;
        if (change.kind == Change::PutMessage) _pendingPut[change.id] = _queueBase + _queue.size();
        if (now) _nowWaiting++;
        // The writer giving a converted file's space back takes nothing
        // meanwhile: what waits for it counts at once, so behind() holds
        // the groups to maxPendingBytes.
        if (_compacting && change.kind == Change::PutMessage) {
            _overdueBytes.fetch_add(change.bytes, std::memory_order_relaxed);
        }
        _queue.push_back(std::move(change));
        // THE WRITER WOKEN ONLY WHEN THIS CAN END ITS WAIT: an empty queue's;
        // a batch's, at every kBatchWake changes (it commits early past
        // kBatchMost); a younger message's at its front's, by a put kept
        // here alone, which it takes out of turn.
        switch (_waiting) {
        case Waiting::Changes: wake = true; break;
        case Waiting::Batch: wake = _queue.size() % kBatchWake == 0; break;
        case Waiting::Front: wake = now; break;
        case Waiting::No: break;
        }
    }
    if (wake) _wake.notify_one();
    return number;
}

int64_t GroupStore::keyOf(const std::string& name, const std::string& connection) {
    int64_t& key = _keys[std::make_pair(connection, name)];
    if (key == 0) key = _nextKey++;
    return key;
}

uint64_t GroupStore::putGroup(const std::string& name, const std::string& connection,
                              const AppConsumeOptions& options, int64_t emptySinceMs) {
    Change change;
    change.kind = Change::PutGroup;
    change.name = name;
    change.connection = connection;
    change.options = options;
    change.emptySinceMs = emptySinceMs;
    {
        std::lock_guard<std::mutex> guard(_lock);
        change.key = keyOf(name, connection);
    }
    return queue(std::move(change));
}

uint64_t GroupStore::dropGroup(const std::string& name, const std::string& connection) {
    Change change;
    change.kind = Change::DropGroup;
    change.name = name;
    change.connection = connection;
    {
        // A group made again under the name is another: a number of its own.
        std::lock_guard<std::mutex> guard(_lock);
        auto found = _keys.find(std::make_pair(connection, name));
        if (found != _keys.end()) {
            change.key = found->second;
            _keys.erase(found);
        }
    }
    return queue(std::move(change));
}

uint64_t GroupStore::putMessage(uint64_t id, const std::string& name, const std::string& connection,
                                const std::shared_ptr<const AppMessage>& message, bool now, uint64_t diskBytes) {
    Change change;
    change.kind = Change::PutMessage;
    change.id = id;
    change.now = now;
    change.pending = message;
    change.bytes = message ? message->payload.size() + message->topic.size() : 0;
    if (message) {
        change.names = message->sparkplugNames;
        change.diskBytes = diskBytes ? diskBytes : diskCostOf(*message);
    }
    if (_config.writeAfterMs == 0 && message) change.message = encodeRecord(*message);
    {
        std::lock_guard<std::mutex> guard(_lock);
        change.key = keyOf(name, connection);
        if (change.names && !change.names->empty()) change.namesRow = namesRowFor(change.key, change.names, id);
    }
    return queue(std::move(change));
}

uint64_t GroupStore::diskCostOf(const AppMessage& m) {
    uint64_t n = kRowCost + 2 + fieldSize(m.topic) + fieldSize(m.payload) + fieldSize(m.clientId) +
                 fieldSize(m.login) + fieldSize(m.tag) + fieldSize(m.origin) + 6 + fieldSize(m.connection);
    if (!m.properties.empty()) n += 16 + (uint64_t)m.properties.user.size() * 48;
    if (m.isEvent) {
        const AppClientEvent& e = m.event;
        n += 16 + fieldSize(e.clientId) + fieldSize(e.login) + fieldSize(e.filter) + fieldSize(e.address) +
             fieldSize(e.detail);
    }
    return n;
}

uint64_t GroupStore::dropMessage(uint64_t id, const std::string& name, const std::string& connection) {
    Change change;
    change.kind = Change::DropMessage;
    change.id = id;
    {
        std::lock_guard<std::mutex> guard(_lock);
        auto found = _keys.find(std::make_pair(connection, name));
        if (found != _keys.end()) change.key = found->second;
    }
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

void GroupStore::write() {
    if (_compact) compact();
    const auto after = std::chrono::milliseconds(_config.writeAfterMs);
    std::unique_lock<std::mutex> guard(_lock);
    while (true) {
        _waiting = Waiting::Changes;
        _wake.wait(guard, [&] { return _quit || !_queue.empty(); });
        _waiting = Waiting::No;
        if (_queue.empty() && _quit) break;
        // WHAT IS DUE: the queue's front, up to the first message put less
        // than writeAfterMs ago - everything behind that is younger still.
        // Stopping (_quit) or flush(): all of it. Looked at from where the
        // last look stopped: what was due is due still.
        const auto now = std::chrono::steady_clock::now();
        const bool all = _quit || _flushing || _config.writeAfterMs == 0;
        size_t due = _dueEnd > _queueBase ? (size_t)std::min<uint64_t>(_dueEnd - _queueBase, _queue.size()) : 0;
        size_t overdue = _dueBytes;
        while (due < _queue.size()) {
            const Change& c = _queue[due];
            if (!all && c.kind == Change::PutMessage && !c.now && now - c.at < after) break;
            if (c.kind == Change::PutMessage) overdue += c.bytes;
            due++;
        }
        _dueEnd = _queueBase + due;
        _dueBytes = overdue;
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
                _waiting = Waiting::Batch;
                _wake.wait_until(guard, next);
                continue;
            }
        }
        // KEPT HERE ALONE (`now`) behind a younger message still in its wait:
        // taken out of turn - nothing else holds it, so it is not left in
        // memory for writeAfterMs. Not past a group dropped: a group made
        // again under its name could have its rows deleted by it. The drops
        // among them go too: a full group's oldest, for which these are
        // taken - left in their turn, the file grew by writeAfterMs of
        // messages. What a drop names is in the file: one still waiting was
        // taken out of the queue with it (queue()).
        // Each change is looked at once: the scan goes on from where the
        // last one stopped (_scanFrom), never over the whole queue again.
        std::vector<Change> early;
        if (_nowWaiting > 0 && due < _queue.size()) {
            size_t at = std::max<size_t>(due, _scanFrom > _queueBase ? (size_t)(_scanFrom - _queueBase) : 0);
            for (; at < _queue.size(); at++) {
                Change& c = _queue[at];
                if (c.kind == Change::DropGroup) break;
                const bool put = c.kind == Change::PutMessage && c.now;
                if (!put && c.kind != Change::DropMessage) continue;
                if (put) {
                    _pendingPut.erase(c.id);
                    _nowWaiting--;
                    overdue += c.bytes;
                }
                early.push_back(std::move(c));
                c.kind = Change::Nothing;      // its place kept, so the positions hold
                c.pending.reset();
                c.names.reset();
                std::string().swap(c.message);
            }
            _scanFrom = _queueBase + at;
        }
        _overdueBytes.store(overdue, std::memory_order_relaxed);
        if (due == 0 && early.empty()) {
            // The front is a message still inside its wait: wake when it is
            // due, or at a put to take out of turn, a flush or the end.
            _waiting = Waiting::Front;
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
        _dueEnd = _queueBase;
        _dueBytes = 0;
        // Every change up to the front taken is on disk after this commit;
        // one taken out of turn says nothing of those before it.
        const uint64_t last = due ? batch.back().number : 0;
        for (Change& c : early) batch.push_back(std::move(c));
        for (const Change& c : batch) {
            if (c.kind == Change::PutMessage && c.now && c.pending) _writing[c.id] = c.pending;
        }
        guard.unlock();
        for (Change& c : batch) {
            if (c.kind == Change::PutMessage && c.message.empty() && c.pending) c.message = encodeRecord(*c.pending);
            c.pending.reset();
        }
        NamesDone done;
        {
            // Nothing is read meanwhile: a reader waiting for the file here,
            // and not in SQLite, has it as soon as this commit is done. In
            // SQLite it asks again every 100 ms, for 5 seconds: behind a
            // slow disk's commits, one after the other, it never found the
            // file free - and what it could not read was taken for lost.
            std::lock_guard<std::mutex> reading(_readLock);
            if (!apply(batch, done)) _failures++;
        }
        _lastCommit = std::chrono::steady_clock::now();
        _commits++;
        _changes += batch.size();
        _overdueBytes.store(0, std::memory_order_relaxed);
        guard.lock();
        namesCommitted(batch, done);
        guard.unlock();
        // Whether or not it reached the disk: a writer that cannot write
        // must not hold every publisher's PUBACK for ever.
        if (last != 0) _committed.store(last);
        if (_onCommit) _onCommit();
        guard.lock();
        _writing.clear();
        _done.notify_all();
    }
}

// THE ROW A MESSAGE'S ALIAS TABLE IS IN, under _lock: the one its group put
// it in while the table is in memory, else a new one, under the message's
// own id. Counted (namesBytes) from the first put that names it until the
// row is gone from the file and no put on its way names it.
uint64_t GroupStore::namesRowFor(int64_t key, const std::shared_ptr<const AppSparkplugNames>& names, uint64_t id) {
    NamesRow& row = _namesRows[std::make_pair(key, names.get())];
    if (row.names.lock() != names) {
        // New - or a table gone from memory whose place this one has: no put
        // names that one (each holds its table), and its row, if in the
        // file, goes with its last message.
        if (row.row != 0) _namesByRow.erase(row.row);
        row = NamesRow();
        row.names = names;
        row.row = id;
        row.bytes = namesCostOf(*names);
        _namesByRow[id] = std::make_pair(key, names.get());
    }
    if (!row.inFile && row.pending == 0) chargeNames(key, (int64_t)row.bytes);
    row.pending++;
    return row.row;
}

void GroupStore::chargeNames(int64_t key, int64_t bytes) {
    uint64_t& group = _namesBytes[key];
    if (bytes >= 0) {
        group += (uint64_t)bytes;
        _namesBytesAll += (uint64_t)bytes;
    } else {
        const uint64_t less = (uint64_t)-bytes;
        group -= std::min(group, less);
        _namesBytesAll -= std::min(_namesBytesAll, less);
    }
    if (group == 0) _namesBytes.erase(key);
}

// A put that names a row written, or dropped before it was: under _lock.
void GroupStore::namesPutDone(int64_t key, const AppSparkplugNames* names, uint64_t rowId) {
    auto found = _namesRows.find(std::make_pair(key, names));
    if (found == _namesRows.end() || found->second.row != rowId) return;
    NamesRow& row = found->second;
    if (row.pending > 0) row.pending--;
    if (row.pending == 0 && !row.inFile) chargeNames(key, -(int64_t)row.bytes);
}

// After a commit, under _lock: rows added are in the file, rows gone are not
// counted any more unless a put on its way names them (it writes them
// again), and each put is done. Tables gone from memory are let go here.
void GroupStore::namesCommitted(const std::vector<Change>& batch, const NamesDone& done) {
    for (uint64_t added : done.added) {
        auto found = _namesByRow.find(added);
        if (found != _namesByRow.end()) _namesRows[found->second].inFile = true;
    }
    for (const auto& gone : done.gone) {
        auto found = _namesByRow.find(gone.first);
        if (found != _namesByRow.end()) {
            NamesRow& row = _namesRows[found->second];
            row.inFile = false;
            if (row.pending == 0) chargeNames(gone.second.first, -(int64_t)gone.second.second);
        } else {
            chargeNames(gone.second.first, -(int64_t)gone.second.second);
        }
    }
    for (const Change& c : batch) {
        if (c.kind == Change::PutMessage && c.namesRow != 0) namesPutDone(c.key, c.names.get(), c.namesRow);
    }
    for (int64_t key : done.groupsGone) {
        auto bytes = _namesBytes.find(key);
        if (bytes != _namesBytes.end()) chargeNames(key, -(int64_t)bytes->second);
        for (auto at = _namesRows.lower_bound(std::make_pair(key, (const AppSparkplugNames*)nullptr));
             at != _namesRows.end() && at->first.first == key;) {
            _namesByRow.erase(at->second.row);
            at = _namesRows.erase(at);
        }
    }
    for (auto at = _namesRows.begin(); at != _namesRows.end();) {
        if (at->second.pending == 0 && at->second.names.expired()) {
            _namesByRow.erase(at->second.row);
            at = _namesRows.erase(at);
        } else {
            ++at;
        }
    }
}

void GroupStore::namesBytes(const std::string& name, const std::string& connection, const AppMessage* adding,
                            uint64_t& group, uint64_t& all) const {
    const AppSparkplugNames* table =
        adding && adding->sparkplugNames && !adding->sparkplugNames->empty() ? adding->sparkplugNames.get() : nullptr;
    bool known = false;
    {
        std::lock_guard<std::mutex> guard(_lock);
        group = 0;
        all = _namesBytesAll;
        auto key = _keys.find(std::make_pair(connection, name));
        if (key != _keys.end()) {
            auto bytes = _namesBytes.find(key->second);
            if (bytes != _namesBytes.end()) group = bytes->second;
            if (table != nullptr) {
                auto found = _namesRows.find(std::make_pair(key->second, table));
                known = found != _namesRows.end() && found->second.names.lock() == adding->sparkplugNames &&
                        (found->second.inFile || found->second.pending > 0);
            }
        }
    }
    if (table != nullptr && !known) {
        const uint64_t more = namesCostOf(*table);
        group += more;
        all += more;
    }
}

uint64_t GroupStore::namesCostOf(const AppSparkplugNames& names) {
    uint64_t n = kNamesRowCost + varintSize(names.size());
    for (const AppSparkplugName& one : names) {
        n += varintSize(one.alias) + fieldSize(one.name) + varintSize(((uint64_t)one.datatype << 1) | 1);
    }
    return n;
}

// THE SPACE A CONVERTED FILE'S OLD ROWS TOOK, GIVEN BACK: the file holds its
// pages free for rows to come, but a group that kept a million messages in
// the old format left several hundred MB that nothing may need again. A copy
// of what the file holds is made beside it (VACUUM INTO - written once,
// synced), then put in its place in one step and both connections opened on
// it. Done by the writer as it starts, so the server is up meanwhile: the
// changes wait in memory (behind() past maxPendingBytes), and readers wait
// only for the swap. Killed part way, the copy is thrown away at the next
// start and made again; a failure leaves the file as it was, said in the log.
void GroupStore::compact() {
    _compact = false;
    struct Compacting {
        GroupStore& store;
        explicit Compacting(GroupStore& s) : store(s) {
            std::lock_guard<std::mutex> guard(store._lock);
            store._compacting = true;
        }
        ~Compacting() {
            std::lock_guard<std::mutex> guard(store._lock);
            store._compacting = false;
        }
    } compacting(*this);
    const std::string file = path();
    const std::string copy = file + ".compact";
    const long long pages = (long long)single(_db, "PRAGMA page_count");
    const long long free = (long long)single(_db, "PRAGMA freelist_count");
    const long long pageSize = (long long)single(_db, "PRAGMA page_size");
    const auto started = std::chrono::steady_clock::now();
    if (free * 4 < pages) {
        // Not worth a copy: most of the file is in use.
        exec(_db, "PRAGMA user_version=0");
        return;
    }
    std::fprintf(stdout, "modbee-mqtt serve: consumer groups: giving back the %.0f MB the earlier version's rows "
                         "took in %s\n", (double)(free * pageSize) / 1048576.0, file.c_str());
    std::fflush(stdout);
    sqlite3_stmt* into = nullptr;
    bool ok = sqlite3_prepare_v2(_db, "VACUUM INTO ?", -1, &into, nullptr) == SQLITE_OK;
    if (ok) {
        sqlite3_bind_text(into, 1, copy.c_str(), -1, SQLITE_TRANSIENT);
        ok = sqlite3_step(into) == SQLITE_DONE;
    }
    std::string why = ok ? std::string() : std::string(sqlite3_errmsg(_db));
    sqlite3_finalize(into);
    if (ok) {
        std::lock_guard<std::mutex> guard(_readLock);
        _statements.reset();
        sqlite3_close(_reader);
        _reader = nullptr;
        sqlite3_close(_db);
        _db = nullptr;
        ok = server_os::replaceFile(copy, file);
        if (!ok) why = "could not replace the file: " + server_os::lastError();
        std::string error;
        // The file, the copy or the old one, opened again either way.
        if (!openFile(_db, SQLITE_OPEN_READWRITE, error) || !openFile(_reader, SQLITE_OPEN_READWRITE, error)) {
            diagnostics::error("messages", "consumer groups: %s - nothing more is written to it until a restart\n",
                               error.c_str());
            return;
        }
        _statements.reset(new Statements());
        if (!_statements->prepare(_db)) {
            diagnostics::error("messages", "consumer groups: %s: %s - nothing more is written to it until a restart\n",
                               file.c_str(), sqlite3_errmsg(_db));
            _statements.reset();
            return;
        }
    }
    std::remove(copy.c_str());
    if (!ok) {
        diagnostics::warning("messages", "consumer groups: the space in %s was not given back (%s); it is used again "
                                         "as the groups keep messages\n", file.c_str(), why.c_str());
    }
    exec(_db, "PRAGMA user_version=0");
    if (ok) {
        std::fprintf(stdout, "modbee-mqtt serve: consumer groups: %s is %.0f MB now, was %.0f MB (%.1f s)\n",
                     file.c_str(), (double)(single(_db, "PRAGMA page_count") * pageSize) / 1048576.0,
                     (double)(pages * pageSize) / 1048576.0,
                     std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count());
        std::fflush(stdout);
    }
}

bool GroupStore::apply(std::vector<Change>& batch, NamesDone& done) {
    Statements* s = _statements.get();
    if (s == nullptr || !run(s->begin)) return false;
    // DELETED FIRST, oldest first: the pages they free are then on the free
    // list when the new rows want pages, and each is journaled once in the
    // commit - as it is emptied - not again when a later commit fills it.
    // A full group dropping its oldest for its newest used to write each
    // page three times (journaled emptied, journaled again refilled, then
    // written); now twice. A message put and dropped in the same batch is
    // neither.
    std::vector<uint64_t> drops;
    for (const Change& c : batch) {
        if (c.kind == Change::DropMessage) drops.push_back(c.id);
    }
    std::sort(drops.begin(), drops.end());
    // How many more (or fewer) messages name each table, by its row: its
    // group, and the table, to write it if it is not in the file.
    struct Named {
        int64_t key = 0;
        int64_t more = 0;
        const AppSparkplugNames* names = nullptr;
    };
    std::map<uint64_t, Named> named;
    bool ok = true;
    for (size_t i = 0; ok && i < drops.size(); i++) {
        sqlite3_bind_int64(s->namedBy, 1, (sqlite3_int64)drops[i]);
        int rc;
        while ((rc = sqlite3_step(s->namedBy)) == SQLITE_ROW) {
            if (sqlite3_column_type(s->namedBy, 0) != SQLITE_NULL) {
                named[(uint64_t)sqlite3_column_int64(s->namedBy, 0)].more--;
            }
        }
        sqlite3_reset(s->namedBy);
        ok = rc == SQLITE_DONE;
        sqlite3_bind_int64(s->dropMessage, 1, (sqlite3_int64)drops[i]);
        ok = ok && run(s->dropMessage);
    }
    for (size_t i = 0; ok && i < batch.size(); i++) {
        const Change& c = batch[i];
        sqlite3_stmt* q = nullptr;
        switch (c.kind) {
        case Change::PutGroup:
            q = s->putGroup;
            bindBlob(q, 1, c.connection);
            bindBlob(q, 2, c.name);
            bindBlob(q, 3, joined(c.options.filters));
            sqlite3_bind_int(q, 4, c.options.events ? 1 : 0);
            sqlite3_bind_int(q, 5, (int)c.options.pick);
            sqlite3_bind_int64(q, 6, c.options.expirySeconds);
            sqlite3_bind_int(q, 7, (int)c.options.onFull);
            bindBlob(q, 8, joined(c.options.excludeOrigins));
            sqlite3_bind_int64(q, 9, c.emptySinceMs);
            bindBlob(q, 10, std::string(c.options.subscribeOptions.begin(), c.options.subscribeOptions.end()));
            bindBlob(q, 11, joined(c.options.excludeFilters));
            sqlite3_bind_int64(q, 12, (sqlite3_int64)c.options.maxDiskBytes);
            sqlite3_bind_int64(q, 13, c.key);
            break;
        case Change::DropGroup:
            if (c.key != 0) {
                // Its messages and its tables, all of them.
                for (sqlite3_stmt* drop : {s->dropGroupMessages, s->dropGroupNames, s->dropGroupCounts}) {
                    sqlite3_bind_int64(drop, 1, c.key);
                    ok = ok && run(drop);
                }
                for (auto at = named.begin(); at != named.end();) {
                    if (at->second.key == c.key) at = named.erase(at);
                    else ++at;
                }
                done.groupsGone.push_back(c.key);
            }
            q = s->dropGroup;
            bindBlob(q, 1, c.connection);
            bindBlob(q, 2, c.name);
            break;
        case Change::PutMessage:
            if (std::binary_search(drops.begin(), drops.end(), c.id)) continue;
            q = s->putMessage;
            sqlite3_bind_int64(q, 1, (sqlite3_int64)c.id);
            sqlite3_bind_int64(q, 2, c.key);
            sqlite3_bind_int64(q, 3, (sqlite3_int64)c.diskBytes);
            if (c.namesRow != 0 && c.names) {
                sqlite3_bind_int64(q, 4, (sqlite3_int64)c.namesRow);
            } else {
                sqlite3_bind_null(q, 4);
            }
            bindBlob(q, 5, c.message);
            ok = run(q);
            if (ok && c.namesRow != 0 && c.names && sqlite3_changes(_db) > 0) {
                Named& n = named[c.namesRow];
                n.key = c.key;
                n.more++;
                n.names = c.names.get();
            }
            continue;
        case Change::DropMessage:
        case Change::Nothing:
            continue;
        }
        ok = ok && run(q);
    }
    // THE TABLES' COUNTS: only those that changed - a full group dropping
    // one of a device's messages for each it adds changes none. A table
    // named and not in the file (new, or gone with its last message and
    // named again) is written; one named by none any more goes.
    for (auto at = named.begin(); ok && at != named.end(); ++at) {
        const Named& n = at->second;
        if (n.more == 0) continue;
        sqlite3_bind_int64(s->count, 1, n.more);
        sqlite3_bind_int64(s->count, 2, (sqlite3_int64)at->first);
        ok = run(s->count);
        if (!ok) break;
        const bool found = sqlite3_changes(_db) > 0;
        int64_t refs = 0, key = 0;
        uint64_t bytes = 0;
        if (found) {
            sqlite3_bind_int64(s->countOf, 1, (sqlite3_int64)at->first);
            if (sqlite3_step(s->countOf) == SQLITE_ROW) {
                refs = sqlite3_column_int64(s->countOf, 0);
                key = sqlite3_column_int64(s->countOf, 1);
                bytes = (uint64_t)sqlite3_column_int64(s->countOf, 2);
            }
            sqlite3_reset(s->countOf);
        }
        if (!found) {
            if (n.more <= 0 || n.names == nullptr) continue;
            const std::string data = encodeNames(*n.names);
            sqlite3_bind_int64(s->putNames, 1, (sqlite3_int64)at->first);
            sqlite3_bind_int64(s->putNames, 2, n.key);
            bindBlob(s->putNames, 3, data);
            sqlite3_bind_int64(s->putCount, 1, (sqlite3_int64)at->first);
            sqlite3_bind_int64(s->putCount, 2, n.key);
            sqlite3_bind_int64(s->putCount, 3, n.more);
            sqlite3_bind_int64(s->putCount, 4, (sqlite3_int64)(kNamesRowCost + data.size()));
            ok = run(s->putNames) && run(s->putCount);
            done.added.push_back(at->first);
        } else if (refs <= 0) {
            sqlite3_bind_int64(s->dropNames, 1, (sqlite3_int64)at->first);
            sqlite3_bind_int64(s->dropCount, 1, (sqlite3_int64)at->first);
            ok = run(s->dropNames) && run(s->dropCount);
            done.gone.emplace_back(at->first, std::make_pair(key, bytes));
        }
    }
    if (ok) ok = run(s->commit);
    if (!ok) {
        exec(_db, "ROLLBACK");
        done = NamesDone();
        return false;
    }
    return true;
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
                if (decodeRecord(c.message.data(), (int)c.message.size(), c.names, *m)) out[id] = std::move(m);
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
    if (sqlite3_prepare_v2(_reader, "SELECT names, message FROM kept WHERE id=?", -1, &statement, nullptr) !=
        SQLITE_OK) {
        return;
    }
    // One read transaction for them all; a table they share read once.
    exec(_reader, "BEGIN");
    {
        NamesReader names(_reader);
        for (uint64_t id : fromFile) {
            sqlite3_bind_int64(statement, 1, (sqlite3_int64)id);
            if (sqlite3_step(statement) == SQLITE_ROW) {
                std::shared_ptr<AppMessage> m(new AppMessage());
                if (decodeRecord(sqlite3_column_blob(statement, 1), sqlite3_column_bytes(statement, 1),
                                 names.get(statement, 0), *m)) {
                    out[id] = std::move(m);
                }
            }
            sqlite3_reset(statement);
        }
    }
    exec(_reader, "COMMIT");
    sqlite3_finalize(statement);
}

void GroupStore::readSpilled(const std::string& name, const std::string& connection, uint64_t after, size_t most,
                             std::vector<std::pair<uint64_t, uint64_t>>& out, bool waiting) {
    int64_t key = 0;
    {
        std::lock_guard<std::mutex> guard(_lock);
        auto found = _keys.find(std::make_pair(connection, name));
        if (found == _keys.end()) return;
        key = found->second;
    }
    std::lock_guard<std::mutex> guard(_readLock);
    if (_reader == nullptr || most == 0) return;
    sqlite3_stmt* statement = nullptr;
    // The index alone: the ids and bytes, not the messages.
    if (sqlite3_prepare_v2(_reader, "SELECT id, bytes FROM kept WHERE grp=? AND id>? ORDER BY id LIMIT ?", -1,
                           &statement, nullptr) != SQLITE_OK) {
        return;
    }
    sqlite3_bind_int64(statement, 1, key);
    sqlite3_bind_int64(statement, 2, (sqlite3_int64)after);
    sqlite3_bind_int64(statement, 3, (sqlite3_int64)std::min<uint64_t>(most, (uint64_t)INT64_MAX));
    int rc;
    while ((rc = sqlite3_step(statement)) == SQLITE_ROW) {
        out.emplace_back((uint64_t)sqlite3_column_int64(statement, 0), (uint64_t)sqlite3_column_int64(statement, 1));
    }
    sqlite3_finalize(statement);
    // Nothing after rows it could not read: they would be passed over.
    if (!waiting || rc != SQLITE_DONE || out.size() >= most) return;
    if (!out.empty()) after = out.back().first;
    std::lock_guard<std::mutex> queued(_lock);
    for (const Change& c : _queue) {
        if (c.kind != Change::PutMessage || c.key != key || c.id <= after) continue;
        out.emplace_back(c.id, c.diskBytes);
        if (out.size() >= most) break;
    }
}

GroupStoreStatus GroupStore::status() const {
    GroupStoreStatus out;
    out.commits = _commits.load();
    out.changes = _changes.load();
    out.failures = _failures.load();
    return out;
}
