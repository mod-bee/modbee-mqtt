// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "AuthStore.h"
#include "AuthHash.h"

#include "Json.h"

#include <ctime>

#include <chrono>
#include <cstdio>

namespace {

// Filters are stored one per line: a topic filter cannot usefully contain a
// newline, and the admin path refuses one that does.
std::string joinLines(const std::vector<std::string>& items) {
    std::string out;
    for (size_t i = 0; i < items.size(); i++) {
        if (i) out.push_back('\n');
        out += items[i];
    }
    return out;
}

std::vector<std::string> splitLines(const unsigned char* text) {
    std::vector<std::string> out;
    if (text == nullptr || *text == 0) return out;
    std::string all((const char*)text);
    size_t from = 0;
    for (;;) {
        const size_t next = all.find('\n', from);
        out.push_back(all.substr(from, next - from));
        if (next == std::string::npos) return out;
        from = next + 1;
    }
}

std::string column(sqlite3_stmt* s, int i) {
    const unsigned char* text = sqlite3_column_text(s, i);
    return text ? std::string((const char*)text) : std::string();
}

int64_t now() {
    return (int64_t)std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

const char kUserColumns[] =
    "username, hash, generated, enabled, pending, admin, publish, subscribe, provisioned_by, created, updated, "
    "fingerprint, site, data";

// A login's or key's data: a JSON object of strings in one column ("" = none).
std::string dataText(const std::map<std::string, std::string>& data) {
    if (data.empty()) return std::string();
    json::Object o;
    for (const auto& item : data) o.add(item.first, item.second);
    return o.str();
}

std::map<std::string, std::string> dataFrom(const std::string& text) {
    std::map<std::string, std::string> out;
    json::Value v;
    if (text.empty() || !json::parse(text, v) || v.type != json::Value::Object) return out;
    for (const auto& field : v.fields) {
        if (field.second.type == json::Value::String) out[field.first] = field.second.text;
    }
    return out;
}

void readUser(sqlite3_stmt* s, AuthUser& u) {
    u.username = column(s, 0);
    u.hash = column(s, 1);
    u.generated = sqlite3_column_int(s, 2) != 0;
    u.enabled = sqlite3_column_int(s, 3) != 0;
    u.pending = sqlite3_column_int(s, 4) != 0;
    u.admin = sqlite3_column_int(s, 5) != 0;
    u.publish = splitLines(sqlite3_column_text(s, 6));
    u.subscribe = splitLines(sqlite3_column_text(s, 7));
    u.provisionedBy = column(s, 8);
    u.created = sqlite3_column_int64(s, 9);
    u.updated = sqlite3_column_int64(s, 10);
    u.fingerprint = column(s, 11);
    u.site = column(s, 12);
    u.data = dataFrom(column(s, 13));
}

void readKey(sqlite3_stmt* s, AuthKey& k) {
    k.name = column(s, 0);
    k.hash = column(s, 1);
    k.manualApproval = sqlite3_column_int(s, 2) != 0;
    k.publish = splitLines(sqlite3_column_text(s, 3));
    k.subscribe = splitLines(sqlite3_column_text(s, 4));
    k.devices = sqlite3_column_int64(s, 5);
    k.expires = sqlite3_column_int64(s, 6);
    k.device = column(s, 7);
    k.created = sqlite3_column_int64(s, 8);
    k.site = column(s, 9);
    k.data = dataFrom(column(s, 10));
    k.state = sqlite3_column_int(s, 11);
    k.lookup = column(s, 12);
}

// The login store's shape. 2: keys and logins carry a site (2026-10-17). 3: and data (2026-10-18). 4: a
// key's state and a typed key's lookup (2026-12-07). An older store gains the columns in place, its logins
// and keys kept.
const char kSchema[] = "4";

// `uses_left` holds a key's devices at once (its name from when it counted down).
const char kKeyColumns[] =
    "name, hash, manual, publish, subscribe, uses_left, expires, device, created, site, data, state, lookup";

struct Statement {
    sqlite3_stmt* s = nullptr;
    Statement(sqlite3* db, const char* sql) { sqlite3_prepare_v2(db, sql, -1, &s, nullptr); }
    ~Statement() { sqlite3_finalize(s); }
    bool ok() const { return s != nullptr; }
    void text(int i, const std::string& v) { sqlite3_bind_text(s, i, v.data(), (int)v.size(), SQLITE_TRANSIENT); }
    void integer(int i, int64_t v) { sqlite3_bind_int64(s, i, v); }
    int step() { return sqlite3_step(s); }
};

} // namespace

AuthStore::~AuthStore() { close(); }

bool AuthStore::exec(const char* sql) {
    return sqlite3_exec(_writer, sql, nullptr, nullptr, nullptr) == SQLITE_OK;
}

std::string AuthStore::lastError() const {
    return _writer ? sqlite3_errmsg(_writer) : "the login store is not open";
}

bool AuthStore::open(const std::string& path, size_t readers, std::string& error) {
    close();
    _path = path;
    if (sqlite3_open_v2(path.c_str(), &_writer,
                        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX,
                        nullptr) != SQLITE_OK) {
        error = "cannot open the login store " + path + ": " +
                (_writer ? sqlite3_errmsg(_writer) : "out of memory") +
                " (in Docker, mount a volume at its folder - docs/docker.md)";
        close();
        return false;
    }
    sqlite3_busy_timeout(_writer, 5000);
    const bool schema =
        exec("PRAGMA journal_mode=WAL") && exec("PRAGMA synchronous=NORMAL") &&
        exec("CREATE TABLE IF NOT EXISTS users ("
             " username TEXT PRIMARY KEY, hash TEXT NOT NULL, generated INTEGER NOT NULL,"
             " enabled INTEGER NOT NULL, pending INTEGER NOT NULL, admin INTEGER NOT NULL,"
             " publish TEXT NOT NULL, subscribe TEXT NOT NULL, provisioned_by TEXT NOT NULL,"
             " created INTEGER NOT NULL, updated INTEGER NOT NULL,"
             " fingerprint TEXT NOT NULL DEFAULT '', site TEXT NOT NULL DEFAULT '',"
             " data TEXT NOT NULL DEFAULT '') WITHOUT ROWID") &&
        exec("CREATE TABLE IF NOT EXISTS keys ("
             " name TEXT PRIMARY KEY, hash TEXT NOT NULL, manual INTEGER NOT NULL,"
             " publish TEXT NOT NULL, subscribe TEXT NOT NULL, uses_left INTEGER NOT NULL,"
             " expires INTEGER NOT NULL, device TEXT NOT NULL, created INTEGER NOT NULL,"
             " site TEXT NOT NULL, data TEXT NOT NULL DEFAULT '',"
             " state INTEGER NOT NULL DEFAULT 0, lookup TEXT NOT NULL DEFAULT '')") &&
        exec("CREATE TABLE IF NOT EXISTS meta (name TEXT PRIMARY KEY, value TEXT)") &&
        exec("CREATE TABLE IF NOT EXISTS settings ("
             " name TEXT PRIMARY KEY, value TEXT NOT NULL, updated INTEGER NOT NULL) WITHOUT ROWID") &&
        exec((std::string("INSERT OR IGNORE INTO meta VALUES ('schema', '") + kSchema + "')").c_str());
    if (!schema) {
        error = "cannot set up the login store " + path + ": " + sqlite3_errmsg(_writer);
        close();
        return false;
    }
    // One shape of file, the current one: a file an earlier version made is refused, by name, rather
    // than read with columns it does not have.
    std::string found;
    {
        // Finalised before any close below: SQLite will not close a connection with a statement open.
        Statement st(_writer, "SELECT value FROM meta WHERE name = 'schema'");
        if (st.ok() && st.step() == SQLITE_ROW) found = column(st.s, 0);
    }
    if (found == "2") {
        // Shape 2 to 3: the data column, empty for every login and key already there.
        if (!exec("ALTER TABLE users ADD COLUMN data TEXT NOT NULL DEFAULT ''") ||
            !exec("ALTER TABLE keys ADD COLUMN data TEXT NOT NULL DEFAULT ''") ||
            !exec("UPDATE meta SET value = '3' WHERE name = 'schema'")) {
            error = "cannot upgrade the login store " + path + ": " + sqlite3_errmsg(_writer);
            close();
            return false;
        }
        found = "3";
    }
    if (found == "3") {
        // Shape 3 to 4: every key there is Active, and made, not typed.
        if (!exec("ALTER TABLE keys ADD COLUMN state INTEGER NOT NULL DEFAULT 0") ||
            !exec("ALTER TABLE keys ADD COLUMN lookup TEXT NOT NULL DEFAULT ''") ||
            !exec((std::string("UPDATE meta SET value = '") + kSchema + "' WHERE name = 'schema'").c_str())) {
            error = "cannot upgrade the login store " + path + ": " + sqlite3_errmsg(_writer);
            close();
            return false;
        }
        found = kSchema;
    }
    // A typed key is found by its lookup: one key a lookup.
    if (found == kSchema &&
        !exec("CREATE UNIQUE INDEX IF NOT EXISTS keys_lookup ON keys(lookup) WHERE lookup != ''")) {
        error = "cannot index the login store " + path + ": " + sqlite3_errmsg(_writer);
        close();
        return false;
    }
    if (found != kSchema) {
        error = "the login store " + path + " was made by an earlier version (schema " + found +
                ", this one reads " + kSchema + "); remove it and add the logins again";
        close();
        return false;
    }
    for (size_t i = 0; i < readers; i++) {
        Reader r;
        if (sqlite3_open_v2(path.c_str(), &r.db, SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX,
                            nullptr) != SQLITE_OK) {
            error = "cannot open the login store " + path + " to read";
            if (r.db) sqlite3_close(r.db);
            close();
            return false;
        }
        sqlite3_busy_timeout(r.db, 5000);
        const std::string sql = std::string("SELECT ") + kUserColumns + " FROM users WHERE username = ?1";
        sqlite3_prepare_v2(r.db, sql.c_str(), -1, &r.getUser, nullptr);
        _readers.push_back(r);
    }
    return true;
}

void AuthStore::close() {
    for (Reader& r : _readers) {
        sqlite3_finalize(r.getUser);
        sqlite3_close(r.db);
    }
    _readers.clear();
    if (_writer) sqlite3_close(_writer);
    _writer = nullptr;
}

bool AuthStore::getUser(size_t r, const std::string& username, AuthUser& out) {
    if (r >= _readers.size() || _readers[r].getUser == nullptr) return false;
    sqlite3_stmt* s = _readers[r].getUser;
    sqlite3_reset(s);
    sqlite3_bind_text(s, 1, username.data(), (int)username.size(), SQLITE_TRANSIENT);
    const bool found = sqlite3_step(s) == SQLITE_ROW;
    if (found) readUser(s, out);
    sqlite3_reset(s);
    return found;
}

AuthResult AuthStore::putUser(const AuthUser& u, bool replace) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return AuthResult::Failed;
    const std::string sql = std::string(replace ? "INSERT OR REPLACE" : "INSERT") + " INTO users (" +
                            kUserColumns + ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)";
    Statement st(_writer, sql.c_str());
    if (!st.ok()) return AuthResult::Failed;
    const int64_t t = now();
    st.text(1, u.username);
    st.text(2, u.hash);
    st.integer(3, u.generated);
    st.integer(4, u.enabled);
    st.integer(5, u.pending);
    st.integer(6, u.admin);
    st.text(7, joinLines(u.publish));
    st.text(8, joinLines(u.subscribe));
    st.text(9, u.provisionedBy);
    st.integer(10, u.created ? u.created : t);
    st.integer(11, t);
    st.text(12, u.fingerprint);
    st.text(13, u.site);
    st.text(14, dataText(u.data));
    const int rc = st.step();
    if (rc == SQLITE_CONSTRAINT) return AuthResult::Exists;
    if (rc != SQLITE_DONE) return AuthResult::Failed;
    changed();
    return AuthResult::Ok;
}

AuthResult AuthStore::removeUser(const std::string& username) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return AuthResult::Failed;
    Statement st(_writer, "DELETE FROM users WHERE username = ?1");
    st.text(1, username);
    if (st.step() != SQLITE_DONE) return AuthResult::Failed;
    if (sqlite3_changes(_writer) == 0) return AuthResult::NotFound;
    changed();
    return AuthResult::Ok;
}

bool AuthStore::findUser(const std::string& username, AuthUser& out) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    const std::string sql = std::string("SELECT ") + kUserColumns + " FROM users WHERE username = ?1";
    Statement st(_writer, sql.c_str());
    st.text(1, username);
    if (st.step() != SQLITE_ROW) return false;
    readUser(st.s, out);
    return true;
}

bool AuthStore::listUsers(const std::string& prefix, const std::string& after, size_t limit,
                          std::vector<AuthUser>& out) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    // In name order, a page at a time: "after" is the last name of the page
    // before. substr() rather than LIKE, so a prefix containing % or _ means
    // what it says.
    const std::string sql = std::string("SELECT ") + kUserColumns +
                            " FROM users WHERE username > ?1 AND substr(username, 1, length(?2)) = ?2"
                            " ORDER BY username LIMIT ?3";
    Statement st(_writer, sql.c_str());
    st.text(1, after);
    st.text(2, prefix);
    st.integer(3, (int64_t)limit);
    out.clear();
    while (st.step() == SQLITE_ROW) {
        AuthUser u;
        readUser(st.s, u);
        out.push_back(u);
    }
    return true;
}

size_t AuthStore::userCount() {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return 0;
    Statement st(_writer, "SELECT count(*) FROM users");
    return st.step() == SQLITE_ROW ? (size_t)sqlite3_column_int64(st.s, 0) : 0;
}

size_t AuthStore::adminCount() {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return 0;
    Statement st(_writer, "SELECT count(*) FROM users WHERE admin = 1 AND enabled = 1");
    return st.step() == SQLITE_ROW ? (size_t)sqlite3_column_int64(st.s, 0) : 0;
}

bool AuthStore::noticeOutsideWrites() {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    // data_version moves when ANOTHER connection commits - `modbee-mqtt admin`,
    // run beside the server - and never for this one's own writes.
    Statement st(_writer, "PRAGMA data_version");
    if (st.step() != SQLITE_ROW) return false;
    const int64_t version = sqlite3_column_int64(st.s, 0);
    const bool moved = _dataVersion != 0 && version != _dataVersion;
    _dataVersion = version;
    if (moved) changed();
    return moved;
}

AuthResult AuthStore::putKey(const AuthKey& k, bool replace) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return AuthResult::Failed;
    const std::string sql = std::string(replace ? "INSERT OR REPLACE" : "INSERT") + " INTO keys (" + kKeyColumns +
                            ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)";
    Statement st(_writer, sql.c_str());
    st.text(1, k.name);
    st.text(2, k.hash);
    st.integer(3, k.manualApproval);
    st.text(4, joinLines(k.publish));
    st.text(5, joinLines(k.subscribe));
    st.integer(6, k.devices);
    st.integer(7, k.expires);
    st.text(8, k.device);
    st.integer(9, k.created ? k.created : now());
    st.text(10, k.site);
    st.text(11, dataText(k.data));
    st.integer(12, k.state);
    st.text(13, k.lookup);
    const int rc = st.step();
    if (rc == SQLITE_CONSTRAINT) return AuthResult::Exists;
    if (rc != SQLITE_DONE) return AuthResult::Failed;
    changed();
    return AuthResult::Ok;
}

bool AuthStore::getSetting(const std::string& name, std::string& out) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    Statement st(_writer, "SELECT value FROM settings WHERE name = ?1");
    st.text(1, name);
    if (st.step() != SQLITE_ROW) return false;
    out = column(st.s, 0);
    return true;
}

AuthResult AuthStore::putSetting(const std::string& name, const std::string& value) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return AuthResult::Failed;
    Statement st(_writer, "INSERT INTO settings (name, value, updated) VALUES (?1, ?2, ?3)"
                          " ON CONFLICT(name) DO UPDATE SET value = excluded.value, updated = excluded.updated");
    st.text(1, name);
    st.text(2, value);
    st.integer(3, (int64_t)std::time(nullptr));
    return st.step() == SQLITE_DONE ? AuthResult::Ok : AuthResult::Failed;
}

AuthResult AuthStore::removeSetting(const std::string& name) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return AuthResult::Failed;
    Statement st(_writer, "DELETE FROM settings WHERE name = ?1");
    st.text(1, name);
    if (st.step() != SQLITE_DONE) return AuthResult::Failed;
    return sqlite3_changes(_writer) == 0 ? AuthResult::NotFound : AuthResult::Ok;
}

bool AuthStore::listSettings(const std::string& prefix, std::vector<std::pair<std::string, std::string>>& out) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    Statement st(_writer, "SELECT name, value FROM settings WHERE substr(name, 1, ?2) = ?1 ORDER BY name");
    st.text(1, prefix);
    st.integer(2, (int64_t)prefix.size());
    out.clear();
    int rc;
    while ((rc = st.step()) == SQLITE_ROW) out.emplace_back(column(st.s, 0), column(st.s, 1));
    return rc == SQLITE_DONE;
}

AuthResult AuthStore::removeKey(const std::string& name) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return AuthResult::Failed;
    Statement st(_writer, "DELETE FROM keys WHERE name = ?1");
    st.text(1, name);
    if (st.step() != SQLITE_DONE) return AuthResult::Failed;
    if (sqlite3_changes(_writer) == 0) return AuthResult::NotFound;
    changed();
    return AuthResult::Ok;
}

bool AuthStore::findKey(const std::string& name, AuthKey& out) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    const std::string sql = std::string("SELECT ") + kKeyColumns + " FROM keys WHERE name = ?1";
    Statement st(_writer, sql.c_str());
    st.text(1, name);
    if (st.step() != SQLITE_ROW) return false;
    readKey(st.s, out);
    return true;
}

std::string AuthStore::typedKeyLookup(const std::string& key) {
    std::string salt;
    {
        std::lock_guard<std::mutex> lock(_write);
        if (!_writer) return std::string();
        if (_keySalt.empty()) {
            Statement read(_writer, "SELECT value FROM meta WHERE name = 'key-salt'");
            if (read.ok() && read.step() == SQLITE_ROW) _keySalt = column(read.s, 0);
        }
        if (_keySalt.empty()) {
            uint8_t random[16];
            if (!auth::randomBytes(random, sizeof random)) return std::string();
            const std::string made = auth::toHex(random, sizeof random);
            Statement write(_writer, "INSERT OR IGNORE INTO meta VALUES ('key-salt', ?1)");
            write.text(1, made);
            if (write.step() != SQLITE_DONE) return std::string();
            Statement again(_writer, "SELECT value FROM meta WHERE name = 'key-salt'");
            if (again.ok() && again.step() == SQLITE_ROW) _keySalt = column(again.s, 0);
        }
        salt = _keySalt;
    }
    if (salt.empty()) return std::string();
    uint8_t out[32];
    auth::pbkdf2Sha256((const uint8_t*)key.data(), key.size(), (const uint8_t*)salt.data(), salt.size(), 4096, out,
                       sizeof out);
    return auth::toHex(out, sizeof out);
}

bool AuthStore::findKeyByLookup(const std::string& lookup, AuthKey& out) {
    if (lookup.empty()) return false;
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    const std::string sql = std::string("SELECT ") + kKeyColumns + " FROM keys WHERE lookup = ?1";
    Statement st(_writer, sql.c_str());
    st.text(1, lookup);
    if (st.step() != SQLITE_ROW) return false;
    readKey(st.s, out);
    return true;
}

bool AuthStore::listKeys(std::vector<AuthKey>& out) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) return false;
    const std::string sql = std::string("SELECT ") + kKeyColumns + " FROM keys ORDER BY name";
    Statement st(_writer, sql.c_str());
    out.clear();
    while (st.step() == SQLITE_ROW) {
        AuthKey k;
        readKey(st.s, k);
        out.push_back(k);
    }
    return true;
}

bool AuthStore::restore(const std::string& fromPath, const std::string& toPath, std::string& error) {
    sqlite3* from = nullptr;
    sqlite3* to = nullptr;
    if (sqlite3_open_v2(fromPath.c_str(), &from, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) {
        error = "cannot read " + fromPath + ": " + (from ? sqlite3_errmsg(from) : "out of memory");
        if (from) sqlite3_close(from);
        return false;
    }
    // Is it a login store at all?
    sqlite3_stmt* check = nullptr;
    const bool isStore = sqlite3_prepare_v2(from, "SELECT count(*) FROM users", -1, &check, nullptr) == SQLITE_OK &&
                         sqlite3_step(check) == SQLITE_ROW;
    sqlite3_finalize(check);
    if (!isStore) {
        error = fromPath + " is not a modbee login database";
        sqlite3_close(from);
        return false;
    }
    if (sqlite3_open_v2(toPath.c_str(), &to, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) != SQLITE_OK) {
        error = "cannot write " + toPath + ": " + (to ? sqlite3_errmsg(to) : "out of memory");
        if (to) sqlite3_close(to);
        sqlite3_close(from);
        return false;
    }
    sqlite3_busy_timeout(to, 2000);
    sqlite3_backup* b = sqlite3_backup_init(to, "main", from, "main");
    bool ok = b != nullptr;
    if (b) {
        ok = sqlite3_backup_step(b, -1) == SQLITE_DONE;
        sqlite3_backup_finish(b);
    }
    if (!ok) {
        error = std::string("restore failed: ") + sqlite3_errmsg(to) +
                (sqlite3_errcode(to) == SQLITE_BUSY ? " - stop the broker first" : "");
    }
    sqlite3_close(to);
    sqlite3_close(from);
    return ok;
}

bool AuthStore::backup(const std::string& toPath, std::string& error) {
    std::lock_guard<std::mutex> lock(_write);
    if (!_writer) {
        error = "the login store is not open";
        return false;
    }
    const std::string temporary = toPath + ".new";
    sqlite3* to = nullptr;
    if (sqlite3_open(temporary.c_str(), &to) != SQLITE_OK) {
        error = "cannot write " + temporary + ": " + (to ? sqlite3_errmsg(to) : "out of memory");
        if (to) sqlite3_close(to);
        return false;
    }
    sqlite3_backup* b = sqlite3_backup_init(to, "main", _writer, "main");
    bool ok = b != nullptr;
    if (b) {
        ok = sqlite3_backup_step(b, -1) == SQLITE_DONE;
        sqlite3_backup_finish(b);
    }
    if (!ok) error = std::string("backup failed: ") + sqlite3_errmsg(to);
    sqlite3_close(to);
    if (ok && std::rename(temporary.c_str(), toPath.c_str()) != 0) {
        error = "cannot rename the backup into place: " + toPath;
        ok = false;
    }
    if (!ok) std::remove(temporary.c_str());
    return ok;
}
