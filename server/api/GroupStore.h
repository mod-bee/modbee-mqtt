// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// =============================================================================
// CONSUMER GROUPS THAT OUTLIVE A RESTART (Application API: Messages)
// =============================================================================
//
// A named group is durable: it keeps collecting while no member is connected.
// With `sessions: store: file` it is kept on disk too, beside the sessions -
// what it is (its filters and options) and every message it holds that no
// member has acknowledged - so a server restarted, upgraded or killed comes
// back with the group already collecting and its messages waiting.
//
// HOW. AppHub hands every change here as it makes it (a group made or gone, a
// message taken, a message acknowledged); a writer thread commits them to
// <directory>/groups.db in batches, one transaction each, and the hub's shards
// are woken after each so a QoS 1 or 2 publisher's PUBACK, held until its
// message is on disk, goes. A rollback journal, synced at each commit,
// survives the process being killed and the power going (what was committed
// stays, the file undamaged); `sync: full` writes every message at once, so a
// power cut loses nothing a publisher was told was taken.
//
// PAST A GROUP'S MEMORY SHARE (on_full: keep) its newest messages are kept
// here alone: put at once (no write-after wait - nothing else holds them),
// and read back (readMessages) as the group has room in memory again. What
// AppHub holds of them does not grow with how many there are: it reads the
// next few ids ahead (readSpilled) and only counts the rest.
//
// SMALL ON DISK. Each message is one row: its group by number, not by name,
// and its fields with varint lengths. What a Sparkplug host knew of its
// aliases - the same table for every message of a device until its next
// birth - is written once, in `names`, and each message names the row.
// Each commit deletes before it adds, so the pages a dropped message frees
// are filled again in the same commit, and journaled once.
//
// WHAT IS NOT KEPT: which member held a message. After a restart every message
// waits for the group again, marked `replay` and `redelivered` - the server
// cannot know which had been sent.

#include "AppHub.h"

#include <atomic>
#include <chrono>
#include <deque>
#include <unordered_map>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

// A message as the stores keep it: its topic, payload, flags, MQTT 5
// properties, publisher and time (and a client event's fields). Shared by the
// groups and the connections' outboxes, so both read the same bytes.
std::string encodeAppMessage(const AppMessage& message);
bool decodeAppMessage(const void* data, int size, AppMessage& message);

struct sqlite3;
struct sqlite3_stmt;

struct GroupStoreConfig {
    std::string directory;       // groups.db in it
    bool syncFull = false;       // every message written at once (writeAfterMs 0 - AppHub's choice)
    // Messages waiting for the writer, in bytes, past which behind() is true:
    // the groups then take no more until it catches up (AppHub::take,
    // roomFor). Without a bound, a writer slower than the messages arriving
    // held them all in memory until the process was killed for it.
    size_t maxPendingBytes = (size_t)64 << 20;
    // WRITTEN ONLY IF IT WAITS. A message is written once it has waited this
    // long unacknowledged; one acknowledged sooner - nearly every one, while
    // the application keeps up - never touches the disk. Every message used
    // to be written and deleted a moment later: 36 MB a second at 2,500
    // messages a second, a disk's wear for nothing. A power cut loses at
    // most this much of what was not acknowledged. 0: every message at
    // once (syncFull's, where a power cut must lose nothing).
    uint32_t writeAfterMs = 5000;
    // ONE COMMIT IN THIS MANY MILLISECONDS AT MOST, the changes meanwhile
    // written together: each commit rewrites every page it touches, so one a
    // message wrote several times its bytes (a dead group spilling to disk).
    // What waits for it is held in memory meanwhile, as for writeAfterMs; a
    // publisher whose acknowledgement waits for the disk waits this much
    // longer at most. 0: each change as soon as it is due. A second: every
    // commit also rewrites a few pages whatever it holds (the table's and its
    // index's ends, the file's header, the journal's) - at 200 ms those were
    // half again what a dead group spilling a thousand messages a second
    // wrote; a spilled message waits in memory this long at most.
    uint32_t batchMs = 1000;
};

// A group as it was kept, and its messages, oldest first: read into memory
// up to its share, the rest left on disk, newer than all of those - counted,
// not listed: a group that kept millions does not come back as a list of them.
struct StoredGroup {
    std::string name, connection;
    AppConsumeOptions options;
    int64_t emptySinceMs = 0;    // UTC: when its last member left
    std::vector<std::pair<uint64_t, std::shared_ptr<AppMessage>>> messages;   // by the id it was kept under
    uint64_t onDisk = 0, diskBytes = 0;   // left on disk: how many, and their bytes (GroupStore::diskCostOf)
    uint64_t onDiskFrom = 0;              // the id of the first of them; every later one of the group is too
};

struct GroupStoreStatus {
    uint64_t commits = 0, changes = 0, failures = 0;
};

class GroupStore {
public:
    explicit GroupStore(const GroupStoreConfig& config);
    ~GroupStore();

    // Reads what was kept and starts the writer; `nextId` is the first id
    // free for a new message. `committed` is called on the writer's thread
    // after every commit. Each group's messages are read into memory up to
    // `memoryBytes` divided among the groups (0: no cap) and `maxMessages`;
    // past that, StoredGroup::onDisk counts them, to be read back later.
    bool open(std::vector<StoredGroup>& groups, uint64_t& nextId, std::function<void()> committed,
              std::string& error, uint64_t memoryBytes = 0, size_t maxMessages = (size_t)-1);
    // Whatever is still to be written, then the writer stops.
    void close();

    // Each queues a change and returns its number; nothing here waits. From
    // any thread.
    uint64_t putGroup(const std::string& name, const std::string& connection, const AppConsumeOptions& options,
                      int64_t emptySinceMs);
    uint64_t dropGroup(const std::string& name, const std::string& connection);
    // The message is shared, not copied: encoded only if it is written.
    // `now`: kept here alone (past a group's memory share) - written without
    // the writeAfterMs wait, ahead of younger messages still in theirs.
    // `diskBytes`: what it is counted at on disk (diskCostOf; 0: worked out
    // here), as readSpilled and open give it back.
    uint64_t putMessage(uint64_t id, const std::string& name, const std::string& connection,
                        const std::shared_ptr<const AppMessage>& message, bool now = false, uint64_t diskBytes = 0);
    uint64_t dropMessage(uint64_t id, const std::string& name, const std::string& connection);
    // READ BACK messages put with `now`, by id, from wherever each is: still
    // waiting for the writer, being written, or in the file. One not found
    // (dropped, or its write failed) is left out. From one thread at a time.
    void readMessages(const std::vector<uint64_t>& ids,
                      std::unordered_map<uint64_t, std::shared_ptr<const AppMessage>>& out);
    // THE NEXT A GROUP KEPT, after id `after`, in order: (id, diskBytes) of
    // at most `most`, from the file - what is still waiting for the writer is
    // not there yet. From one thread at a time, as readMessages.
    void readSpilled(const std::string& name, const std::string& connection, uint64_t after, size_t most,
                     std::vector<std::pair<uint64_t, uint64_t>>& out);
    // What a message takes in the file, about: its row, its index entry.
    static uint64_t diskCostOf(const AppMessage& message);

    // Every change up to this number is on disk.
    uint64_t committed() const { return _committed.load(); }
    // More waits for the writer than maxPendingBytes, past writeAfterMs: it
    // is not keeping up (what waits writeAfterMs on purpose does not count).
    bool behind() const { return _overdueBytes.load(std::memory_order_relaxed) > _config.maxPendingBytes; }
    uint32_t writeAfterMs() const { return _config.writeAfterMs; }
    // Waits, at most `ms`, for every change queued so far.
    bool flush(uint32_t ms);

    GroupStoreStatus status() const;
    uint64_t commits() const { return _commits.load(std::memory_order_relaxed); }
    std::string path() const;

    // A change on its way to the file. Defined here, not in the .cpp: a
    // std::deque of it is a member, and MSVC's deque needs the whole type.
    struct Change {
        enum Kind : uint8_t { PutGroup, DropGroup, PutMessage, DropMessage, Nothing } kind = PutGroup;
        uint64_t id = 0;
        std::string name, connection;
        AppConsumeOptions options;
        int64_t emptySinceMs = 0;
        int64_t key = 0;              // the group's number in the file
        std::string message;          // encoded - as it is written
        std::shared_ptr<const AppMessage> pending;    // PutMessage: until then
        std::shared_ptr<const AppSparkplugNames> names;   // PutMessage: written once, named by its row
        size_t bytes = 0;             // PutMessage: its payload, for behind()
        uint64_t diskBytes = 0;       // PutMessage: diskCostOf
        bool now = false;             // PutMessage: no writeAfterMs wait (putMessage's `now`)
        std::chrono::steady_clock::time_point at;     // made
        uint64_t number = 0;          // queue()'s answer
    };

private:
    GroupStoreConfig _config;
    sqlite3* _db = nullptr;
    std::function<void()> _onCommit;

    mutable std::mutex _lock;
    std::condition_variable _wake, _done;
    // In the order made; _queueBase is the absolute position of its front.
    std::deque<Change> _queue;
    uint64_t _queueBase = 0;
    uint64_t _queued = 0;
    // A message put, not yet written: by id, its absolute position in
    // _queue - so one acknowledged before the writer took it is never
    // written at all.
    std::unordered_map<uint64_t, uint64_t> _pendingPut;
    size_t _nowWaiting = 0;               // `now` puts in _queue past its due front
    uint64_t _scanFrom = 0;               // absolute: the queue looked at for them up to here
    // `now` puts the writer has taken and not yet committed: readMessages
    // finds them here.
    std::unordered_map<uint64_t, std::shared_ptr<const AppMessage>> _writing;
    sqlite3* _reader = nullptr;           // readMessages' own connection
    std::mutex _readLock;
    std::atomic<size_t> _overdueBytes{0};
    bool _flushing = false;               // flush(): everything, now
    bool _quit = false;
    std::thread _writer;
    std::atomic<uint64_t> _committed{0};
    std::chrono::steady_clock::time_point _lastCommit{};
    std::atomic<uint64_t> _commits{0}, _changes{0}, _failures{0};

    // Each group's number in the file, by (connection, name); under _lock.
    std::map<std::pair<std::string, std::string>, int64_t> _keys;
    int64_t _nextKey = 1;
    int64_t keyOf(const std::string& name, const std::string& connection);   // under _lock: made if new

    // The writer's: each alias table a group wrote lately, by the group and
    // the table, and the row it is in (the id of the message that wrote it).
    // A message names a row its group wrote fewer than kNamesSpan ids before
    // it, so a row older than that by the group's oldest message still kept
    // is named by none and goes.
    struct NamesRow {
        std::weak_ptr<const AppSparkplugNames> names;
        uint64_t row = 0;
    };
    std::map<std::pair<int64_t, const AppSparkplugNames*>, NamesRow> _namesRows;
    std::map<int64_t, uint64_t> _namesFloor;   // by group: every names row of it below this is gone

    uint64_t queue(Change change);
    void write();
    bool apply(std::vector<Change>& batch);
    bool load(std::vector<StoredGroup>& groups, uint64_t& nextId, std::string& error, uint64_t memoryBytes,
              size_t maxMessages);
    bool migrate(const std::map<std::pair<std::string, std::string>, int64_t>& keys, std::string& error);
    uint64_t namesRowFor(const Change& change, sqlite3_stmt* putNames, bool& ok);
    bool forgetNames(int64_t key);
};
