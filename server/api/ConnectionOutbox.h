// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// =============================================================================
// STORE AND FORWARD: WHAT A MANAGED CONNECTION HOLDS FOR THE OTHER BROKER
// =============================================================================
//
// STORE AND FORWARD: a message published on a connection with store and forward is
// written here before the application is answered, and leaves only when the
// other broker has acknowledged it. A connection that is down, a server that
// restarts, a crash - none of them loses one, and they go in the order they
// came. Bounded in messages and bytes; full, the connection refuses or drops
// its oldest, as it was told.
//
// One SQLite file for every connection (outbox.db in the API's state
// directory), or memory where there is no directory. Used from the
// connections' own thread only.

#include "AppHub.h"

#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

struct sqlite3;
struct sqlite3_stmt;

class ConnectionOutbox {
public:
    ConnectionOutbox() = default;
    ~ConnectionOutbox();
    ConnectionOutbox(const ConnectionOutbox&) = delete;
    ConnectionOutbox& operator=(const ConnectionOutbox&) = delete;

    // `directory` "": in memory, nothing outlives the process. `syncFull`:
    // every write on the disk before it is answered (power loss loses none).
    bool open(const std::string& directory, bool syncFull, std::string& error);
    void close();

    // WRITES IN ONE TRANSACTION while one lives: a SetValues keeping 500
    // values, the history proven delivered - one commit for them all, where
    // each was its own (its pages in the WAL each time, and the disk's sync).
    class Batch {
    public:
        explicit Batch(ConnectionOutbox& outbox) : _outbox(outbox), _open(outbox.beginBatch()) {}
        ~Batch() {
            if (_open) _outbox.endBatch();
        }
        Batch(const Batch&) = delete;
        Batch& operator=(const Batch&) = delete;

    private:
        ConnectionOutbox& _outbox;
        bool _open;
    };

    struct Kept {
        uint64_t id = 0;
        AppMessage message;          // brokerTimeMs: when it was taken
        size_t bytes = 0;
    };
    struct Totals {
        uint64_t messages = 0, bytes = 0;
        int64_t oldestMs = 0;        // when the oldest was taken; 0: none
    };

    // Kept, with its id; false when it could not be written.
    bool push(const std::string& connection, const AppMessage& message, uint64_t& id);
    // The oldest `limit` after `afterId`, in order. A row that will never
    // read (a damaged file) is dropped on the way, and said in `lost` (its id
    // and bytes; no message) - the caller counted it, and must stop counting
    // it, and settle whoever waits on it.
    std::vector<Kept> next(const std::string& connection, uint64_t afterId, size_t limit,
                           std::vector<Kept>* lost = nullptr);
    void drop(uint64_t id);
    // The oldest, given up to make room; false when there is none. Rows
    // that would not read, dropped on the way, are said in `lost` - they made
    // room too - and then `dropped` may be empty (id 0).
    bool dropOldest(const std::string& connection, Kept* dropped, std::vector<Kept>* lost = nullptr);
    uint64_t dropAll(const std::string& connection);
    Totals totals(const std::string& connection);
    // When the oldest kept was taken (0: none) - by the index, not a scan of them all.
    int64_t oldestMs(const std::string& connection);

    // WRITTEN ONLY WHEN NEEDED: a kept message is held in memory and written to the file
    // only once it has waited `writeAfterMs` unacknowledged, its connection
    // is down (down()), or what memory holds passes `maxMemoryBytes` (the
    // oldest first). One acknowledged before then - every message, while
    // the link is up and keeping up - never touches the disk; it was written
    // and deleted again for each one. In order whichever: next() reads the
    // file's, then memory's, and ids rise. A clean stop (close()) writes
    // what memory holds. writeAfterMs 0 (sync full): every one at once.
    void writeBehind(long long writeAfterMs, size_t maxMemoryBytes = (size_t)64 << 20) {
        _writeAfterMs = _syncFullOpen || writeAfterMs < 0 ? 0 : writeAfterMs;
        _maxMemoryBytes = maxMemoryBytes;
    }
    // A connection whose link is down: what it keeps is written now, and
    // what it is given meanwhile at once.
    void down(const std::string& connection, bool isDown);
    // What has waited long enough, written: from the manager's loop.
    void writeDue();
    void writeAll();
    size_t memoryBytes() const { return _memoryBytes; }
    // The newest id given: what is kept from now on is above it.
    uint64_t lastId() const { return _nextId - 1; }

    // A SPARKPLUG EDGE NODE'S REPLAY WINDOW (MqttSparkplugNode::replayJournal):
    // what it published live and has not proven delivered, kept here so a
    // process killed, or a power cut, while the link was dead does not lose
    // it. In the same file, so the same synchronous setting. By the edge
    // node's id, in serial order.
    struct Replay {
        uint64_t serial = 0;
        std::string device, name;
        uint32_t type = 0;           // MqttSparkplugDataType
        bool isNull = false;
        uint64_t bits = 0;           // MqttSparkplugValue::as, all eight bytes
        uint64_t timestamp = 0;
        int32_t quality = 0;
    };
    struct ReplayChange {
        enum Kind { Held, Released, Cleared } kind = Held;
        Replay value;                // Released: its serial only
    };
    // In one transaction, in order; false when it could not be written.
    bool replayApply(const std::string& node, const std::vector<ReplayChange>& changes);
    std::vector<Replay> replayHeld(const std::string& node);
    void replayDropAll(const std::string& node);

private:
    sqlite3* _db = nullptr;
    sqlite3_stmt* _insert = nullptr;          // prepared once
    unsigned _batches = 0;                    // Batch depth
    bool beginBatch();
    void endBatch();
    struct Held {
        uint64_t id = 0;
        AppMessage message;
        size_t bytes = 0;
        size_t cost = 0;                     // what holding it takes (costOf)
        std::chrono::steady_clock::time_point at;
    };
    static size_t costOf(const AppMessage& message);
    std::map<std::string, std::deque<Held>> _held;        // by connection, oldest first
    std::unordered_map<uint64_t, std::string> _heldBy;    // id: its connection
    std::set<std::string> _down;
    size_t _memoryBytes = 0;
    uint64_t _nextId = 1;
    long long _writeAfterMs = 5000;
    size_t _maxMemoryBytes = (size_t)64 << 20;
    bool _syncFullOpen = false;
    bool insert(const std::string& connection, uint64_t id, const AppMessage& message);
    std::vector<Kept> nextOnDisk(const std::string& connection, uint64_t afterId, size_t limit,
                                 std::vector<Kept>* lost);
    // The first `count` of a connection's held messages, written in one transaction.
    void writeHeld(const std::string& connection, size_t count);
};
