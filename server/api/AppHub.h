// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#pragma once

// =============================================================================
// MESSAGES IN AND OUT OF THE APPLICATION (Application API: Messages)
// =============================================================================
//
// A ShardExtension, so it is offered every message once, on the shard it was
// published on, with who published it - the way the Kafka pipe is. It keeps
// what the application's CONSUMER GROUPS have to be sent, and sends it:
//
//   ONE PUBLISHER, ONE MEMBER     a message goes to the member its publisher
//                                 hashes to (rendezvous hashing over the
//                                 members), so one device's messages arrive in
//                                 order at one instance; a member joining or
//                                 leaving moves only its own share
//   CONNECTED MEMBERS FIRST       a durable group with no member keeps what it
//                                 gets until one comes (`replay`)
//   NOTHING STAYS WITH ONE THAT   what a member had not acknowledged when its
//   WENT                          stream ended goes to the others (`redelivered`)
//   ONE GROUP NEVER STALLS        past its memory share a group keeps its newest
//   ANOTHER                       messages on disk, and past its disk allowance
//                                 drops its oldest (on_full: keep, the default);
//                                 only a group that asked to refuse when full
//                                 refuses (0x97) or holds its connection back
//   KEPT (sessions: store: file)  a named group and what it holds are on disk
//                                 (GroupStore) before a QoS 1/2 publisher's
//                                 PUBACK, and back after a restart
//
// And Publish: a message from the application, routed on a shard's own thread.
// Nothing here knows gRPC (ApiServer.cpp is the wire), so it is tested without.

#include "ShardedBroker.h"
#include "MqttOwnedProperties.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

// A LOSS THAT GOES ON, SAID BACKED OFF: counted as it happens, and said with
// everything since the last time folded in - a second after the first line,
// then each gap twice the last, to a line a minute however long it goes on
// (a gateway's log is on its flash), and a second again once it has stopped
// for twice its gap. A process killed mid-loss has said all but its last gap
// of it. Nothing is said while nothing is lost.
struct SaidSince {
    uint64_t unsaid = 0;                         // counted, not said yet
    std::chrono::steady_clock::time_point at;    // when it was last said
    std::chrono::seconds gap{1};                 // until it is said again
    // `n` more lost; true when it is time to say what is unsaid (then said()).
    bool add(uint64_t n, std::chrono::steady_clock::time_point now) {
        if (unsaid == 0 && now - at >= 2 * gap) gap = std::chrono::seconds(1);
        unsaid += n;
        return due(now);
    }
    bool due(std::chrono::steady_clock::time_point now) const {
        return unsaid != 0 && now - at >= gap;
    }
    void said(std::chrono::steady_clock::time_point now) {
        if (unsaid != 0) gap = std::min<std::chrono::seconds>(gap * 2, std::chrono::seconds(60));
        unsaid = 0;
        at = now;
    }
};

// A client event, from the server's own $modbee/events/... (BrokerEvents).
struct AppClientEvent {
    enum Kind : uint8_t { Unknown, Connected, Disconnected, Subscribed, Unsubscribed, ServerStarted,
                          PublishRefused, SubscribeRefused, ConnectRefused, HandshakeFailed };
    Kind kind = Unknown;
    std::string clientId, login, filter, address, detail;
    std::string listener;              // the named listener it came through; "" for the server's own
    int64_t timeMs = 0;
    bool resumed = false;
    uint32_t reasonCode = 0;
    uint32_t qos = 0;
};

// What a Sparkplug host on a connection knew of one alias when a message came:
// its metric's name and datatype, from the birth (data names neither).
struct AppSparkplugName {
    uint64_t alias = 0;
    std::string name;
    uint32_t datatype = 0;
    // A metric the message names, with no alias: its datatype from the birth,
    // found by name (`alias` means nothing).
    bool byName = false;
    bool operator==(const AppSparkplugName& o) const {
        return alias == o.alias && datatype == o.datatype && name == o.name && byName == o.byName;
    }
};
typedef std::vector<AppSparkplugName> AppSparkplugNames;

// One message as the application is given it (app.proto Delivery).
struct AppMessage {
    std::string topic;
    std::string payload;
    uint8_t qos = 0;
    bool retain = false;
    MqttOwnedProperties properties;
    std::string clientId, login, tag, origin;    // the publisher
    int64_t brokerTimeMs = 0;
    std::string connection;                      // a managed connection's id; "" for the broker's own clients
    bool isEvent = false;                        // a client event, not a message
    AppClientEvent event;
    // A Sparkplug message a host saw: what its aliases meant, and what the host
    // made of it (kSparkplugStale: a death of a session already replaced;
    // kSparkplugGap: seq skipped).
    // SHARED, never changed once made: every DDATA of a device names the same
    // metrics until its next birth, and each kept its own copy - a hundred
    // names, kilobytes, on every message a group held (see Host::inbound).
    std::shared_ptr<const AppSparkplugNames> sparkplugNames;
    const AppSparkplugNames& names() const {
        static const AppSparkplugNames none;
        return sparkplugNames ? *sparkplugNames : none;
    }
    uint8_t sparkplugFlags = 0;
    static const uint8_t kSparkplugStale = 1, kSparkplugGap = 2;
};

enum class AppPick : uint8_t { Publisher, RoundRobin };
// What a group does once it holds all it may (app.proto OnFull; the numbers
// are the wire's and groups.db's). Keep, the default: its newest on disk past
// its memory share, its oldest dropped past its disk allowance - it never
// holds a publisher or a connection back.
enum class AppOnFull : uint8_t { Refuse = 0, Drop = 1, Keep = 2 };

struct AppConsumeOptions {
    std::string group;                           // "": a stream of its own, nothing outlives it
    std::vector<std::string> filters;
    // On a managed connection, how it subscribes to each filter on the remote
    // broker: the MQTT 5 subscription options byte (QoS, no local, retain as
    // published, retain handling), one per filter in order. Missing: QoS 1.
    std::vector<uint8_t> subscribeOptions;
    std::string connection;
    uint32_t maxInFlight = 100;
    // FLOW IN BYTES as well: what this member holds unacknowledged, topics and
    // payloads, at most this much (0: no byte limit); and a budget several
    // members share - every group of one process, say - by name, its size set
    // by the first that gives one (later ones may change it). A member always
    // has one in flight, so a message larger than either still goes.
    uint64_t maxInFlightBytes = 0;
    std::string budget;
    uint64_t budgetBytes = 0;
    AppPick pick = AppPick::Publisher;
    bool events = false;
    uint32_t expirySeconds = 86400;
    AppOnFull onFull = AppOnFull::Keep;
    // Keep, a kept group: what it may hold on disk past its memory share, in
    // bytes; 0: its share of AppHubConfig::maxDiskBytes. Never past that total.
    uint64_t maxDiskBytes = 0;
    std::vector<std::string> excludeOrigins;
    // Topics it does not take though a filter matches: "spBv1.0/#" in a "#"
    // group leaves Sparkplug to the group that wants it.
    std::vector<std::string> excludeFilters;
    bool excludes(const MqttSpan& topic) const {
        for (const std::string& f : excludeFilters) {
            if (mq_topicMatches(MqttSpan{(const uint8_t*)f.data(), (uint32_t)f.size()}, topic)) return true;
        }
        return false;
    }
};

// One member: a Consume stream. deliver() is called with the hub's lock held
// and must neither block nor call back into the hub.
class AppConsumer {
public:
    virtual ~AppConsumer() {}
    virtual void deliver(uint64_t id, const AppMessage& message, bool replay, bool redelivered) = 0;
};

struct AppPublish {
    std::string topic;
    std::string payload;
    uint8_t qos = 0;
    bool retain = false;
    MqttOwnedProperties properties;
    std::string connection;
    std::string origin;
    // CONFIRM_DELIVERED: answered once every subscriber it reached has
    // acknowledged it (QoS 1/2), or at the deadline with what is still owed.
    bool confirmDelivered = false;
    uint32_t deadlineMs = 10000;
    uint64_t confirmId = 0;          // the hub's own, as it routes it
};

// Stored: on a connection with store and forward, kept on disk while it is
// down (or past the deadline, CONFIRM_DELIVERED): sent, in order, when it can be.
enum class AppPublishOutcome : uint8_t { Accepted, Delivered, NoSubscribers, Partial, Refused, NotConnected, Stored };

struct AppPublishResult {
    AppPublishOutcome outcome = AppPublishOutcome::Accepted;
    uint32_t reasonCode = 0;
    uint32_t matched = 0, acknowledged = 0, pending = 0;
};

// Filter i's subscription options byte (AppConsumeOptions::subscribeOptions).
uint8_t appSubscribeOptions(const AppConsumeOptions& options, size_t i);

struct AppGroupInfo {
    std::string group, connection;
    std::vector<std::string> filters;
    std::vector<uint8_t> subscribeOptions;       // one per filter
    uint32_t members = 0;
    uint64_t queued = 0, inFlight = 0, refused = 0;
    uint64_t queuedBytes = 0;                    // what it holds, in memory
    // When the broker took the oldest message it holds - waiting for a
    // member, assigned to one, or sent and not acknowledged (ms since 1970
    // UTC); 0 when it holds none. How far behind its application is, in time.
    int64_t oldestMs = 0;
    // Of `queued`, kept on disk past its memory share (on_full: keep), and
    // their bytes; what it may keep there; its oldest dropped because memory
    // and disk were both full.
    uint64_t onDisk = 0, diskBytes = 0, diskLimit = 0, droppedOldest = 0;
    AppOnFull onFull = AppOnFull::Keep;
};

struct AppHubConfig {
    size_t maxQueued = 100000;                   // per group: past it, the group refuses
    // What every group holds together, in bytes (each message counted at what
    // it costs in memory, not its payload alone): past it a group is full, as
    // at maxQueued. 0: no cap.
    uint64_t maxHeldBytes = 0;
    // WHAT THE KEPT GROUPS (on_full: keep) MAY HOLD ON DISK together, past
    // their memory share, in bytes: each its share (this divided among the
    // kept groups) or its own maxDiskBytes. 0: none - a group past its memory
    // share drops its oldest. Only with a directory.
    uint64_t maxDiskBytes = 0;
    bool eventsEnabled = false;                  // events: enabled - $modbee/events/... exist (at start)
    std::string directory;                       // set: named groups are kept in <directory>/groups.db
    bool syncFull = false;                       // and every commit reaches the disk first
    size_t maxPendingBytes = (size_t)64 << 20;   // waiting for the writer, past which the kept groups take no more
    // A kept group's message is written once it has waited this long
    // unacknowledged (GroupStore::writeAfterMs), and a QoS 1/2 publisher's
    // PUBACK no longer waits for the disk. syncFull: 0 - every one written
    // at once, the PUBACK after it, as a power cut must lose nothing.
    uint32_t writeAfterMs = 5000;
    // The file written at most once in this many ms, what changed meanwhile
    // written together (GroupStore::batchMs): a commit rewrites every page it
    // touches, so one a message wrote ten times its bytes. 0: each change
    // as soon as it is due. -1: 1000, or 0 with syncFull - where a QoS 1/2
    // publisher's PUBACK waits for the write.
    int64_t writeBatchMs = -1;
};

struct AppHubStatus {
    size_t groups = 0, members = 0;
    uint64_t taken = 0, delivered = 0, acknowledged = 0, redelivered = 0, refused = 0, dropped = 0;
    uint64_t published = 0;
    uint64_t restoredGroups = 0, restoredMessages = 0;   // put back at start
    // Every group together, in memory, against AppHubConfig::maxHeldBytes; and
    // messages refused or dropped because that was full.
    uint64_t heldBytes = 0, heldBytesLimit = 0, fullByBytes = 0;
    // On disk past their memory share (on_full: keep): messages and bytes now,
    // the cap (AppHubConfig::maxDiskBytes); and the oldest dropped because a
    // group's memory and disk were both full.
    uint64_t onDisk = 0, diskBytes = 0, diskBytesLimit = 0, droppedOldest = 0;
};

class AppConnections;
class GroupStore;

class AppHub : public ShardExtension {
public:
    explicit AppHub(const AppHubConfig& config);

    // Client events on or off, live (Admin.PutEvents): a Consume stream may
    // ask for them only while they are on.
    void eventsEnabled(bool on) { _eventsOn.store(on); }
    ~AppHub() override;

    // --- ShardExtension ---
    bool begin(size_t shards, std::string& error) override;
    void prepare(uint32_t shard, MqttBroker& broker) override;
    int waitHandle(uint32_t shard) override;
    uint32_t offer(uint32_t shard, MqttBroker& broker, const MqttBrokerRouted& message,
                   uint64_t deferral) override;
    void service(uint32_t shard, MqttBroker& broker) override;
    bool hasPendingWork(uint32_t) override { return false; }
    void stop(uint32_t shard, MqttBroker& broker) override;

    // --- The application's side, from any thread ---

    // A member joins `options.group` (made if it does not exist). Null, with
    // `error`, when it cannot: the group exists with other filters, say.
    struct Member;
    Member* open(const AppConsumeOptions& options, AppConsumer* consumer, std::string& error,
                 uint32_t* members, uint64_t* queued);
    void ack(Member* member, const std::vector<uint64_t>& ids);
    void retry(Member* member, const std::vector<uint64_t>& ids, uint32_t afterMs);
    // Its stream ended: what it held goes to the others. `member` is gone after.
    void close(Member* member);

    void publish(const AppPublish& message, std::function<void(const AppPublishResult&)> done);

    // --- Managed connections (AppConnections) ---
    void attachConnections(AppConnections* connections);
    // The filters every group opened on `connection` asks for, together, each
    // with its subscription options: where two groups ask for one filter, the
    // higher QoS, no local only if both, retain as published if either, and
    // the retained messages sent if either wants them.
    std::map<std::string, uint8_t> filtersFor(const std::string& connection) const;
    // A message a managed connection received, for its groups.
    // The groups that took it (0: none on the connection wants it).
    size_t connectionMessage(const std::string& connection, const std::shared_ptr<const AppMessage>& message);
    // Whether every group on `connection` that refuses when full (on_full:
    // refuse, asked for) has room for `more` messages. While one has not,
    // the connection reads nothing more (MqttClient::holdReceive): what it is
    // behind by waits where it is kept - the other broker's queue for its
    // session, or Kafka for a Kafka link - rather than being taken and dropped
    // here. MQTT has one brake a connection, so every group on it waits too.
    // A group that keeps (the default) or drops when full never holds a
    // connection back: it deals with its own overflow.
    bool roomFor(const std::string& connection, size_t more) const;

    std::vector<AppGroupInfo> groups() const;
    // False, with `why`, when there is no such group or it has members;
    // `discarded` what it still held.
    bool deleteGroup(const std::string& group, const std::string& connection, uint64_t* discarded,
                     std::string* why);

    AppHubStatus status() const;
    // Waits, at most `ms`, until everything the groups kept so far is in
    // their file; false if it is not by then. True without one.
    bool flushStore(uint32_t ms);

    struct Group;
    struct Entry;
    struct Shard;

private:
    AppHubConfig _config;
    std::atomic<bool> _eventsOn{false};
    std::vector<std::unique_ptr<Shard>> _shards;
    std::unique_ptr<GroupStore> _store;          // with a directory
    uint64_t _nextStored = 1;                    // under _lock
    uint64_t _restoredGroups = 0, _restoredMessages = 0;
    std::atomic<AppConnections*> _connections{nullptr};
    void groupsChanged(const std::string& connection);
    std::atomic<size_t> _nextShard{0};

    // The groups, and their members: one lock for them all - a member's stream,
    // a shard offering a message and the timer all go through it.
    mutable std::mutex _lock;
    // Byte budgets members share (AppConsumeOptions::budget), by name.
    struct Budget {
        uint64_t limit = 0, used = 0;
        std::vector<Member*> members;
    };
    std::map<std::string, Budget> _budgets;
    void pumpBudget(Budget* budget, Member* except);   // its members, room freed
    std::map<std::string, std::unique_ptr<Group>> _groups;    // by "<connection>\0<group>"
    uint64_t _nextPrivate = 1;

    std::condition_variable _tick;
    bool _quit = false;
    std::thread _timer;

    // --- Publishes followed to their subscribers (CONFIRM_DELIVERED) ---
    typedef std::chrono::steady_clock Clock;
    struct Followed {
        size_t reports = 0, expected = 0;     // shards that have routed it, of how many
        uint32_t matched = 0, awaited = 0, acknowledged = 0, lost = 0;
        // CONFIRM_ACCEPTED: answered once every shard has routed it (how many it
        // matched), without waiting for any acknowledgement.
        bool acceptedOnly = false;
        Clock::time_point deadline;
        std::function<void(const AppPublishResult&)> done;
    };
    std::mutex _followLock;
    std::unordered_map<uint64_t, Followed> _followed;
    std::atomic<uint64_t> _nextConfirm{1};
    static void confirmed(void* context, uint64_t confirm, MqttBrokerConfirm what, uint32_t matched,
                          uint32_t awaited);
    static AppPublishResult resultOf(const Followed& followed, bool timedOut);
    void expireFollowed();

    // Tickets of messages a kept group holds in memory only, by the store
    // change that writes them (keepTicket, releaseWritten).
    std::mutex _ticketLock;
    std::deque<std::pair<uint64_t, ShardTicket*>> _untilWritten;   // under _ticketLock
    void keepTicket(uint64_t change);
    void releaseWritten();

    std::atomic<uint64_t> _taken{0}, _delivered{0}, _acknowledged{0}, _redelivered{0}, _refused{0};
    std::atomic<uint64_t> _dropped{0}, _published{0}, _fullByBytes{0}, _droppedOldest{0};
    uint64_t _heldBytes = 0;                     // every group's queuedBytes, under _lock
    uint64_t _diskBytes = 0, _onDisk = 0;        // every group's spill, under _lock
    size_t _keptGroups = 0;                      // groups that may spill (durable, with the store), under _lock
    uint64_t _nextSerial = 1;                    // Group::serial, under _lock
    void release(Group& group, const Entry& entry);
    uint64_t shareOfHeld() const;                // a group's share of maxHeldBytes, under _lock
    void releaseAll(Group& group);               // a group going, with what it holds

    // --- Past its memory share (on_full: keep) ---
    bool canSpill(const Group& group) const;     // durable, the store, disk allowed
    uint64_t diskLimitOf(const Group& group) const;
    bool memoryFull(const Group& group, uint64_t cost) const;
    bool keep(Group& group, const std::shared_ptr<const AppMessage>& message, uint64_t cost, uint64_t* change);
    bool dropOldestInMemory(Group& group);       // the oldest not yet sent; false: none
    bool dropOldestOnDisk(Group& group);         // false: none read ahead
    void promote(Group& group);                  // the disk's oldest counted in memory, to be read back
    size_t aheadCap() const;                     // what a group reads ahead of its disk, at most
    void pushAhead(Group& group, uint64_t id, uint64_t disk);
    std::pair<uint64_t, uint64_t> popAhead(Group& group);   // its oldest read ahead: id, disk
    void wantReadAhead(Group& group);            // the timer to read ahead, when it is worth it
    uint64_t overAllowance(const Group& group) const;
    void trimToAllowance(Group& group);          // over its disk allowance, its oldest read back: they go
    void trimBeforeNextCommit();                 // the store's writer: the same, before it writes more
    std::atomic<bool> _overAllowance{false};     // a group is over, its oldest not read ahead yet
    void droppedOldest(Group& group, uint64_t n);
    // The timer: what was promoted, read back. `writer`: on the store's
    // writer's thread, between two commits.
    void refill(std::unique_lock<std::mutex>& guard, bool writer = false);
    std::mutex _refillLock;                      // one refill at a time; taken before _lock
    bool _refillWanted = false;                  // under _lock
    // Into memory, as every group holds a message it has room for.
    void hold(Group& group, const std::shared_ptr<const AppMessage>& message, uint64_t cost, uint64_t* change);
    SaidSince _droppedSaid;                      // what every group dropped, said backed off

    // `change`: the GroupStore change that keeps it, 0 when not kept.
    bool take(Group& group, const std::shared_ptr<const AppMessage>& message, uint64_t* change = nullptr);
    void keepGroup(const Group& group);
    void forgetGroup(const Group& group);
    void assign(Group& group, std::shared_ptr<Entry> entry);
    void pump(Group& group, Member& member);
    void leave(Group& group, Member& member);
    void timers();
};
