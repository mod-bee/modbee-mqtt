// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "GroupStore.h"
#include "ServerOs.h"

#include "sqlite3.h"
#include "MqttProperties.h"
#include "MqttWire.h"

#include <algorithm>
#include <chrono>
#include <climits>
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
// reading the messages. (A file from before has `messages` instead, the
// group's name on every row: moved into these at open - migrate().)
const char* const kTables =
    "CREATE TABLE IF NOT EXISTS groups(connection BLOB, name BLOB, filters BLOB, events INTEGER, "
    "  pick INTEGER, expiry INTEGER, on_full INTEGER, exclude BLOB, empty_since INTEGER, subscribe BLOB, "
    "  PRIMARY KEY(connection, name)) WITHOUT ROWID;"
    "CREATE TABLE IF NOT EXISTS kept(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, bytes INTEGER NOT NULL, "
    "  names INTEGER, message BLOB NOT NULL);"
    "CREATE INDEX IF NOT EXISTS kept_by_group ON kept(grp, id, bytes);"
    "CREATE TABLE IF NOT EXISTS names(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, data BLOB NOT NULL);"
    "CREATE INDEX IF NOT EXISTS names_by_group ON names(grp, id);";

// A message names an alias table its group wrote at most this many ids
// before it; past that the table is written again. So a table no message can
// name any more is known by its id alone: older by this than the oldest its
// group still keeps - each group's own, so one holding an old message does
// not keep every other group's tables.
const uint64_t kNamesSpan = 16384;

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
        !exec(_db, kTables) || !addSubscribeColumn(_db) || !addExcludeFiltersColumn(_db) || !addMaxDiskColumn(_db) ||
        !addKeyColumn(_db)) {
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
    exec(_db, "DELETE FROM names WHERE grp NOT IN (SELECT gkey FROM groups)");
    nextId = (uint64_t)std::max<int64_t>(single(_db, "SELECT max(id) FROM kept"),
                                         single(_db, "SELECT max(id) FROM names")) + 1;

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
    for (int64_t key : keys) forgetNames(key);
    return true;
}

// A FILE FROM BEFORE: its messages, each with its group's name and a copy of
// its alias table, moved into `kept` and `names` a few thousand at a time,
// then the old table dropped. Stopped part way (killed), it starts again
// where the old table still is: a row moved twice is the same row.
bool GroupStore::migrate(const std::map<std::pair<std::string, std::string>, int64_t>& keys, std::string& error) {
    sqlite3_stmt* select = nullptr;
    sqlite3_stmt* put = nullptr;
    sqlite3_stmt* putNames = nullptr;
    bool ok = sqlite3_prepare_v2(_db, "SELECT id, connection, name, message FROM messages WHERE id>? ORDER BY id "
                                      "LIMIT 4096", -1, &select, nullptr) == SQLITE_OK &&
              sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO kept(id, grp, bytes, names, message) "
                                      "VALUES(?,?,?,?,?)", -1, &put, nullptr) == SQLITE_OK &&
              sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO names(id, grp, data) VALUES(?,?,?)", -1, &putNames,
                                 nullptr) == SQLITE_OK;
    // An alias table, encoded, with its group: the row it went to.
    std::map<std::pair<int64_t, std::string>, uint64_t> written;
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
        if (rows == 0) break;
    }
    sqlite3_finalize(select);
    sqlite3_finalize(put);
    sqlite3_finalize(putNames);
    if (!ok || !exec(_db, "DROP TABLE messages")) {
        error = path() + ": moving the messages kept by an older version: " + sqlite3_errmsg(_db);
        return false;
    }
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
            if (c.kind == Change::PutMessage && c.message.empty() && c.pending) c.message = encodeRecord(*c.pending);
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

// The row a message's alias table is in: one its group wrote fewer than
// kNamesSpan ids before it, else written now, under the message's own id.
uint64_t GroupStore::namesRowFor(const Change& c, sqlite3_stmt* putNames, bool& ok) {
    const std::pair<int64_t, const AppSparkplugNames*> key(c.key, c.names.get());
    auto found = _namesRows.find(key);
    if (found != _namesRows.end() && found->second.names.lock().get() == key.second &&
        c.id < found->second.row + kNamesSpan && found->second.row >= _namesFloor[c.key]) {
        return found->second.row;
    }
    sqlite3_bind_int64(putNames, 1, (sqlite3_int64)c.id);
    sqlite3_bind_int64(putNames, 2, c.key);
    bindBlob(putNames, 3, encodeNames(*c.names));
    ok = ok && sqlite3_step(putNames) == SQLITE_DONE;
    sqlite3_reset(putNames);
    NamesRow& row = _namesRows[key];
    row.names = c.names;
    row.row = c.id;
    return c.id;
}

// A GROUP'S ALIAS TABLES NO MESSAGE NAMES: older by kNamesSpan than the
// oldest message it keeps - a range off the front of its own, nothing read.
// None kept: all of them.
bool GroupStore::forgetNames(int64_t key) {
    sqlite3_stmt* statement = nullptr;
    if (sqlite3_prepare_v2(_db, "SELECT min(id) FROM kept WHERE grp=?", -1, &statement, nullptr) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_int64(statement, 1, key);
    bool any = false;
    uint64_t oldest = 0;
    if (sqlite3_step(statement) == SQLITE_ROW && sqlite3_column_type(statement, 0) != SQLITE_NULL) {
        any = true;
        oldest = (uint64_t)sqlite3_column_int64(statement, 0);
    }
    sqlite3_finalize(statement);
    const uint64_t floor = !any ? (uint64_t)INT64_MAX : oldest > kNamesSpan ? oldest - kNamesSpan : 0;
    uint64_t& was = _namesFloor[key];
    if (any && floor <= was) return true;
    if (sqlite3_prepare_v2(_db, "DELETE FROM names WHERE grp=? AND id<?", -1, &statement, nullptr) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_int64(statement, 1, key);
    sqlite3_bind_int64(statement, 2, (sqlite3_int64)floor);
    const bool ok = sqlite3_step(statement) == SQLITE_DONE;
    sqlite3_finalize(statement);
    if (!ok) return false;
    for (auto at = _namesRows.lower_bound(std::make_pair(key, (const AppSparkplugNames*)nullptr));
         at != _namesRows.end() && at->first.first == key;) {
        if (at->second.row < floor) at = _namesRows.erase(at);
        else ++at;
    }
    if (any) was = floor;
    else _namesFloor.erase(key);
    return true;
}

bool GroupStore::apply(std::vector<Change>& batch) {
    if (!exec(_db, "BEGIN")) return false;
    sqlite3_stmt* putGroup = nullptr;
    sqlite3_stmt* dropGroup = nullptr;
    sqlite3_stmt* dropGroupMessages = nullptr;
    sqlite3_stmt* putMessage = nullptr;
    sqlite3_stmt* dropMessage = nullptr;
    sqlite3_stmt* putNames = nullptr;
    bool ok =
        sqlite3_prepare_v2(_db,
                           "INSERT OR REPLACE INTO groups(connection, name, filters, events, pick, expiry, on_full, "
                           "exclude, empty_since, subscribe, exclude_filters, max_disk, gkey) "
                           "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           -1, &putGroup, nullptr) == SQLITE_OK &&
        sqlite3_prepare_v2(_db, "DELETE FROM groups WHERE connection=? AND name=?", -1, &dropGroup, nullptr) ==
            SQLITE_OK &&
        sqlite3_prepare_v2(_db, "DELETE FROM kept WHERE grp=?", -1, &dropGroupMessages, nullptr) == SQLITE_OK &&
        sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO kept(id, grp, bytes, names, message) VALUES(?,?,?,?,?)", -1,
                           &putMessage, nullptr) == SQLITE_OK &&
        sqlite3_prepare_v2(_db, "DELETE FROM kept WHERE id=?", -1, &dropMessage, nullptr) == SQLITE_OK &&
        sqlite3_prepare_v2(_db, "INSERT OR REPLACE INTO names(id, grp, data) VALUES(?,?,?)", -1, &putNames,
                           nullptr) == SQLITE_OK;
    // DELETED FIRST, oldest first: the pages they free are then on the free
    // list when the new rows want pages, and each is journaled once in the
    // commit - as it is emptied - not again when a later commit fills it.
    // A full group dropping its oldest for its newest used to write each
    // page three times (journaled emptied, journaled again refilled, then
    // written); now twice. A message put and dropped in the same batch is
    // neither.
    std::vector<uint64_t> drops;
    std::set<int64_t> dropsFrom;      // the groups whose alias tables may have gone out of use
    for (const Change& c : batch) {
        if (c.kind != Change::DropMessage) continue;
        drops.push_back(c.id);
        if (c.key != 0) dropsFrom.insert(c.key);
    }
    std::sort(drops.begin(), drops.end());
    for (size_t i = 0; ok && i < drops.size(); i++) {
        sqlite3_bind_int64(dropMessage, 1, (sqlite3_int64)drops[i]);
        ok = sqlite3_step(dropMessage) == SQLITE_DONE;
        sqlite3_reset(dropMessage);
    }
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
            sqlite3_bind_int64(s, 13, c.key);
            break;
        case Change::DropGroup:
            if (c.key != 0) {
                sqlite3_bind_int64(dropGroupMessages, 1, c.key);
                ok = sqlite3_step(dropGroupMessages) == SQLITE_DONE;
                sqlite3_reset(dropGroupMessages);
                dropsFrom.insert(c.key);
            }
            s = dropGroup;
            bindBlob(s, 1, c.connection);
            bindBlob(s, 2, c.name);
            break;
        case Change::PutMessage:
            if (std::binary_search(drops.begin(), drops.end(), c.id)) continue;
            s = putMessage;
            sqlite3_bind_int64(s, 1, (sqlite3_int64)c.id);
            sqlite3_bind_int64(s, 2, c.key);
            sqlite3_bind_int64(s, 3, (sqlite3_int64)c.diskBytes);
            if (c.names && !c.names->empty()) {
                sqlite3_bind_int64(s, 4, (sqlite3_int64)namesRowFor(c, putNames, ok));
            } else {
                sqlite3_bind_null(s, 4);
            }
            bindBlob(s, 5, c.message);
            break;
        case Change::DropMessage:
        case Change::Nothing:
            continue;
        }
        ok = ok && sqlite3_step(s) == SQLITE_DONE;
        sqlite3_reset(s);
    }
    for (auto key = dropsFrom.begin(); ok && key != dropsFrom.end(); ++key) ok = forgetNames(*key);
    sqlite3_finalize(putGroup);
    sqlite3_finalize(dropGroup);
    sqlite3_finalize(dropGroupMessages);
    sqlite3_finalize(putMessage);
    sqlite3_finalize(dropMessage);
    sqlite3_finalize(putNames);
    if (ok) ok = exec(_db, "COMMIT");
    if (!ok) {
        exec(_db, "ROLLBACK");
        // The tables this commit wrote are not in the file: none is named again.
        _namesRows.clear();
        return false;
    }
    // A table not named for kNamesSpan ids is written again next time: let go.
    if (!_namesRows.empty() && !batch.empty()) {
        uint64_t newest = 0;
        for (const Change& c : batch) newest = std::max(newest, c.id);
        for (auto at = _namesRows.begin(); at != _namesRows.end();) {
            if (at->second.names.expired() || newest >= at->second.row + kNamesSpan) at = _namesRows.erase(at);
            else ++at;
        }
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
                             std::vector<std::pair<uint64_t, uint64_t>>& out) {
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
    while (sqlite3_step(statement) == SQLITE_ROW) {
        out.emplace_back((uint64_t)sqlite3_column_int64(statement, 0), (uint64_t)sqlite3_column_int64(statement, 1));
    }
    sqlite3_finalize(statement);
}

GroupStoreStatus GroupStore::status() const {
    GroupStoreStatus out;
    out.commits = _commits.load();
    out.changes = _changes.load();
    out.failures = _failures.load();
    return out;
}
