// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#include "AppHub.h"
#include "ServerOs.h"

#include "Authority.h"
#include "AppConnections.h"
#include "DiagnosticsLog.h"
#include "GroupStore.h"
#include "Json.h"
#include "MqttTopic.h"

#include <algorithm>
#include <cstring>

#include "WakeSignal.h"

namespace {

typedef std::chrono::steady_clock Clock;

std::string text(const MqttSpan& span) {
    return span.length ? std::string((const char*)span.data, span.length) : std::string();
}

MqttSpan spanOf(const std::string& s) {
    MqttSpan span;
    span.data = (const uint8_t*)s.data();
    span.length = (uint32_t)s.size();
    return span;
}

int64_t utcNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

// 64-bit FNV-1a: stable across runs and builds, which std::hash is not.
uint64_t fnv(const std::string& a, const std::string& b) {
    uint64_t h = 1469598103934665603ull;
    for (unsigned char c : a) h = (h ^ c) * 1099511628211ull;
    h = (h ^ 0xFF) * 1099511628211ull;
    for (unsigned char c : b) h = (h ^ c) * 1099511628211ull;
    return h;
}

// A rendezvous score: FNV's last bytes barely reach its high bits, so members
// whose ids differ only at the end would win unevenly - mixed (SplitMix64's
// finaliser) before the highest is taken.
uint64_t score(const std::string& key, const std::string& member) {
    uint64_t z = fnv(key, member);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

// WHOSE MESSAGES STAY TOGETHER (PICK_PUBLISHER). The publisher's client id
// when the message has one. A managed connection's messages do not - MQTT
// does not say who published what a server hands on - and keyed on nothing
// they all went to one member: a platform's 410 nodes on one of its three.
// Sparkplug's order is a node's (its seq), so the node: spBv1.0/<group>/<type>/
// <node>[/...] keys as <group>/<node>, a STATE as its host; anything else by
// its topic.
const std::string& publisherKey(const AppMessage& message, std::string& scratch) {
    if (message.isEvent) return message.event.clientId;
    if (!message.clientId.empty()) return message.clientId;
    const std::string& topic = message.topic;
    static const char kSparkplug[] = "spBv1.0/";
    const size_t prefix = sizeof kSparkplug - 1;
    if (topic.compare(0, prefix, kSparkplug) == 0) {
        const size_t g = topic.find('/', prefix);                     // end of <group>
        const size_t t = g == std::string::npos ? g : topic.find('/', g + 1);    // end of <type>
        if (g != std::string::npos && t != std::string::npos) {
            const size_t n = topic.find('/', t + 1);                  // end of <node>
            scratch.assign(topic, prefix, g - prefix);
            scratch.push_back('/');
            scratch.append(topic, t + 1, n == std::string::npos ? std::string::npos : n - t - 1);
            return scratch;
        }
    }
    return topic;
}

const char kEvents[] = "$modbee/events/";

// $modbee/events/<kind>: the JSON BrokerEvents publishes (docs/events.md).
AppClientEvent eventOf(const std::string& topic, const std::string& payload) {
    AppClientEvent event;
    const std::string kind = topic.substr(sizeof kEvents - 1);
    event.kind = kind == "connected"      ? AppClientEvent::Connected
               : kind == "disconnected"   ? AppClientEvent::Disconnected
               : kind == "subscribed"     ? AppClientEvent::Subscribed
               : kind == "unsubscribed"   ? AppClientEvent::Unsubscribed
               : kind == "started"        ? AppClientEvent::ServerStarted
               : kind == "publish-refused"   ? AppClientEvent::PublishRefused
               : kind == "subscribe-refused" ? AppClientEvent::SubscribeRefused
               : kind == "connect-refused"   ? AppClientEvent::ConnectRefused
               : kind == "handshake-failed"  ? AppClientEvent::HandshakeFailed
                                          : AppClientEvent::Unknown;
    json::Value value;
    if (!json::parse(payload, value)) return event;
    event.clientId = value.str("clientid");
    event.login = value.str("username");
    event.filter = value.str("filter");
    // A refused publish names its topic; the event carries it where a filter goes.
    if (event.filter.empty()) event.filter = value.str("topic");
    event.address = value.str("address");
    event.detail = value.str("detail");
    event.listener = value.str("listener");
    event.timeMs = value.integer("time");
    event.resumed = value.flag("resumed");
    event.reasonCode = (uint32_t)value.integer("reason");
    event.qos = (uint32_t)value.integer("qos");
    return event;
}

} // namespace

// =============================================================================
// GROUPS AND MEMBERS
// =============================================================================

struct AppHub::Entry {
    std::shared_ptr<const AppMessage> message;
    uint64_t stored = 0;          // its id in the GroupStore; 0 not kept
    bool replay = false;          // it waited while no member was connected
    bool redelivered = false;     // sent before, to a member that did not acknowledge it
    uint64_t cost = 0;            // what it is counted at in its group's queuedBytes
    uint64_t seq = 0;             // its group's, in the order taken: the oldest goes first
};

struct AppHub::Member {
    Group* group = nullptr;
    AppConsumer* consumer = nullptr;
    std::string stableId;                          // what the publisher hash is taken with
    uint32_t maxInFlight = 100;
    uint64_t maxInFlightBytes = 0;                 // 0: no byte limit
    uint64_t inFlightBytes = 0;
    AppHub::Budget* budget = nullptr;              // shared with other members; null: none
    uint64_t nextId = 1;
    std::deque<std::shared_ptr<Entry>> pending;    // assigned to it, not yet sent
    std::map<uint64_t, std::shared_ptr<Entry>> inFlight;   // sent, not acknowledged
};

namespace {
uint64_t bytesOf(const AppMessage& m) { return (uint64_t)m.topic.size() + m.payload.size(); }

// A string's own allocation, when it has one (short ones live inside it).
uint64_t heapOf(const std::string& s) { return s.capacity() > 15 ? (uint64_t)s.capacity() + 1 + 16 : 0; }

// WHAT A HELD MESSAGE COSTS IN MEMORY, not its topic and payload alone: the
// message and its strings, its properties, the entry that holds it, the two
// shared pointers' blocks and the queue's slot, each with an allocator's
// header. Counted as payload, a group of small messages held several times
// what its cap said.
uint64_t costOf(const AppMessage& m, size_t entry) {
    uint64_t n = sizeof(AppMessage) + entry + 3 * 32 + 64;
    n += heapOf(m.topic) + heapOf(m.payload) + heapOf(m.clientId) + heapOf(m.login) + heapOf(m.tag) +
         heapOf(m.origin) + heapOf(m.connection);
    if (!m.properties.empty()) n += 64 + (uint64_t)m.properties.user.size() * 96;   // strings it holds, roughly
    return n;
}

// What one kept on disk will cost once read back, about (as GroupStore::open
// reckons it): its bytes there, the message, its entry and their blocks.
uint64_t memoryOfSpilled(uint64_t disk) { return disk + sizeof(AppMessage) + 256; }
}  // namespace

struct AppHub::Group {
    std::string name, connection;
    bool durable = true;                           // named: it outlives its members
    AppConsumeOptions options;
    std::vector<Member*> members;
    std::deque<std::shared_ptr<Entry>> waiting;    // no member to give it to
    std::vector<std::pair<Clock::time_point, std::shared_ptr<Entry>>> delayed;   // Retry
    size_t queued = 0;                             // everything it holds: waiting, pending, in flight, delayed
    uint64_t queuedBytes = 0;                      // and what that costs in memory (Entry::cost)
    uint64_t refused = 0;
    size_t nextRound = 0;
    Clock::time_point emptySince = Clock::now();
    uint64_t serial = 0;                           // this group, not another made later under its name
    uint64_t nextSeq = 1;                          // Entry::seq
    // PAST ITS MEMORY SHARE (on_full: keep): its newest, on disk alone, in
    // order - every one newer than all it holds in memory. WHAT IT HOLDS OF
    // THEM DOES NOT GROW WITH HOW MANY THERE ARE: the oldest few are known
    // here (`ahead`: id and bytes, read ahead from the file as they are
    // wanted - GroupStore::readSpilled), the rest only counted (`past`). A
    // list of every one, 24 bytes each until it was read back, grew with the
    // disk allowance - 450 MB for a 4 GB allowance on a gateway given 256.
    // The first `promoted` of `ahead` are counted in memory already (queued,
    // queuedBytes), room having come: the timer reads them back (refill) and
    // deals them. `ahead` itself is counted in queuedBytes, at kAheadCost each.
    struct Spilled {
        uint64_t id = 0;                           // in the GroupStore
        uint64_t disk = 0;                         // what it takes there (GroupStore::diskCostOf)
    };
    std::deque<Spilled> ahead;
    size_t promoted = 0;
    uint64_t pastCount = 0, pastBytes = 0;         // on disk after `ahead`: how many, their bytes
    uint64_t lastKnown = 0;                        // every one in `past` has a greater id than this
    uint64_t lastSpill = 0;                        // the GroupStore change that put the newest
    // A read ahead found no more at the store's commit count readAheadAt:
    // none again until it has had another.
    bool readAheadDry = false;
    uint64_t readAheadAt = 0;
    uint64_t diskBytes = 0;                        // of `ahead` past `promoted`, and `past`
    uint64_t droppedOldest = 0;
    size_t onDisk() const { return ahead.size() - promoted + (size_t)pastCount; }
    bool spilling() const { return !ahead.empty() || pastCount != 0; }
};

namespace {
// What one entry of Group::ahead costs held: itself and its deque's slot.
const uint64_t kAheadCost = sizeof(AppHub::Group::Spilled) + 16;
}  // namespace

struct AppHub::Shard {
    uint32_t index = 0;
    MqttBroker* broker = nullptr;
    WakeSignal waker;
    std::mutex lock;
    std::deque<std::pair<AppPublish, std::function<void(const AppPublishResult&)>>> publishes;
    // While this hub's own publish is routed: its offer() knows it by this.
    char marker = 0;
    const std::string* publishingOrigin = nullptr;
    // PUBACKs held until what they gave a group is on disk: (the GroupStore
    // change, the deferral). This shard's thread only, in change order.
    std::deque<std::pair<uint64_t, uint64_t>> holds;

    void wake() {
        waker.signal();
    }
};

AppHub::AppHub(const AppHubConfig& config) : _config(config), _eventsOn(config.eventsEnabled) {}

AppHub::~AppHub() {
    {
        std::lock_guard<std::mutex> guard(_lock);
        _quit = true;
    }
    _tick.notify_all();
    if (_timer.joinable()) _timer.join();
    if (_store) _store->close();
    // Written, every one: the tickets still held go.
    std::deque<std::pair<uint64_t, ShardTicket*>> left;
    {
        std::lock_guard<std::mutex> guard(_ticketLock);
        left.swap(_untilWritten);
    }
    for (auto& one : left) one.second->release();
    for (auto& group : _groups) {
        for (Member* member : group.second->members) delete member;
    }
    for (std::unique_ptr<Shard>& shard : _shards) {
        shard->waker.close();
    }
}

bool AppHub::begin(size_t shards, std::string& error) {
    _shards.clear();
    for (size_t index = 0; index < shards; index++) {
        std::unique_ptr<Shard> shard(new Shard());
        shard->index = (uint32_t)index;
        if (!shard->waker.open()) {
            error = "messages: could not create a wake-up descriptor";
            return false;
        }
        _shards.push_back(std::move(shard));
    }
    if (!_config.directory.empty()) {
        GroupStoreConfig c;
        c.directory = _config.directory;
        c.syncFull = _config.syncFull;
        c.maxPendingBytes = _config.maxPendingBytes;
        c.writeAfterMs = _config.syncFull ? 0 : _config.writeAfterMs;
        c.batchMs = _config.writeBatchMs >= 0 ? (uint32_t)_config.writeBatchMs : (_config.syncFull ? 0u : 1000u);
        _store.reset(new GroupStore(c));
        std::vector<StoredGroup> kept;
        // After each commit the shards look at the PUBACKs they hold. Each
        // group read into memory up to its share; the rest stays on disk.
        if (!_store->open(kept, _nextStored, [this] {
                releaseWritten();
                for (auto& shard : _shards) shard->wake();
                trimBeforeNextCommit();
            }, error,
                          _config.maxHeldBytes, _config.maxQueued)) {
            _store.reset();
            return false;
        }
        // Back as they were, collecting; what they held waits for a member.
        const int64_t now = utcNowMs();
        for (StoredGroup& one : kept) {
            std::unique_ptr<Group> group(new Group());
            group->name = one.name;
            group->connection = one.connection;
            group->durable = true;
            group->options = one.options;
            group->serial = _nextSerial++;
            if (one.emptySinceMs > 0 && one.emptySinceMs < now) {
                group->emptySince = Clock::now() - std::chrono::milliseconds(now - one.emptySinceMs);
            }
            for (auto& message : one.messages) {
                std::shared_ptr<Entry> entry(new Entry());
                entry->message = message.second;
                entry->stored = message.first;
                entry->replay = true;
                entry->redelivered = true;     // it may have been sent before the restart
                entry->cost = costOf(*entry->message, sizeof(Entry));
                entry->seq = group->nextSeq++;
                group->waiting.push_back(entry);
                group->queued++;
                group->queuedBytes += entry->cost;
                _heldBytes += entry->cost;
                _restoredMessages++;
            }
            // Past its share: still on disk, counted; read ahead and back as
            // it has room.
            if (one.onDisk != 0) {
                group->pastCount = one.onDisk;
                group->pastBytes = one.diskBytes;
                group->lastKnown = one.onDiskFrom - 1;
                group->diskBytes += one.diskBytes;
                _diskBytes += one.diskBytes;
                _onDisk += one.onDisk;
                _restoredMessages += one.onDisk;
            }
            _keptGroups++;
            _restoredGroups++;
            std::string key = one.connection;
            key.push_back('\0');
            key += one.name;
            _groups[key] = std::move(group);
        }
        for (auto& named : _groups) promote(*named.second);
    }
    _timer = std::thread([this] { server_os::nameThisThread("mb-hub-timers"); timers(); });
    return true;
}

void AppHub::keepGroup(const Group& group) {
    if (!_store || !group.durable) return;
    _store->putGroup(group.name, group.connection, group.options, group.members.empty() ? utcNowMs() : 0);
}

void AppHub::forgetGroup(const Group& group) {
    if (_store && group.durable) _store->dropGroup(group.name, group.connection);
}

// THE TICKET of a message being handed over (ShardTicket: the Kafka pipe's,
// whose offset is committed only once the record is safe): held while what a
// kept group took of it is in memory only, let go once the store has written
// change `change` - or passed it, the message acknowledged or dropped first.
// Under _lock: changes are numbered in the order held.
void AppHub::keepTicket(uint64_t change) {
    ShardTicket* ticket = shardTicket();
    if (ticket == nullptr || change == 0 || !_store) return;
    ticket->hold();
    std::lock_guard<std::mutex> guard(_ticketLock);
    _untilWritten.emplace_back(change, ticket);
}

// The store has committed: every ticket up to it goes. On the writer's thread.
void AppHub::releaseWritten() {
    if (!_store) return;
    const uint64_t written = _store->committed();
    std::vector<ShardTicket*> safe;
    {
        std::lock_guard<std::mutex> guard(_ticketLock);
        while (!_untilWritten.empty() && _untilWritten.front().first <= written) {
            safe.push_back(_untilWritten.front().second);
            _untilWritten.pop_front();
        }
    }
    for (ShardTicket* ticket : safe) ticket->release();
}

void AppHub::prepare(uint32_t shard, MqttBroker& broker) {
    if (shard < _shards.size()) _shards[shard]->broker = &broker;
    broker.onConfirm(&AppHub::confirmed, this);
}

int AppHub::waitHandle(uint32_t shard) {
    return shard < _shards.size() ? _shards[shard]->waker.handle() : -1;
}

void AppHub::stop(uint32_t index, MqttBroker& broker) {
    if (index >= _shards.size()) return;
    Shard& shard = *_shards[index];
    // What is still being written, a bounded wait; then every PUBACK goes.
    if (_store && !shard.holds.empty()) _store->flush(2000);
    for (auto& hold : shard.holds) broker.concludeDeferred(hold.second, 1, 0);
    shard.holds.clear();
}

// --- Taking a message ------------------------------------------------------

uint32_t AppHub::offer(uint32_t index, MqttBroker& broker, const MqttBrokerRouted& message,
                       uint64_t deferral) {
    if (index >= _shards.size()) return 0;
    Shard& shard = *_shards[index];
    const std::string topic = text(message.topic);
    const bool isEvent = topic.compare(0, sizeof kEvents - 1, kEvents) == 0;
    const std::string origin =
        message.origin != nullptr && message.origin == &shard.marker && shard.publishingOrigin
            ? *shard.publishingOrigin : std::string();

    bool refused = false;
    bool taken = false;
    uint64_t kept = 0;            // the last GroupStore change that keeps it
    {
        std::lock_guard<std::mutex> guard(_lock);
        if (_groups.empty()) return 0;
        std::shared_ptr<AppMessage> built;
        for (auto& named : _groups) {
            Group& group = *named.second;
            if (!group.connection.empty()) continue;      // a managed connection's, not the broker's
            bool matches = false;
            if (isEvent) {
                matches = group.options.events;
            } else {
                for (const std::string& filter : group.options.filters) {
                    if (mq_topicMatches(spanOf(filter), message.topic)) {
                        matches = true;
                        break;
                    }
                }
            }
            if (!matches || (!isEvent && group.options.excludes(message.topic))) continue;
            if (!origin.empty() && std::find(group.options.excludeOrigins.begin(),
                                             group.options.excludeOrigins.end(),
                                             origin) != group.options.excludeOrigins.end()) {
                continue;
            }
            if (!built) {
                built.reset(new AppMessage());
                built->topic = topic;
                built->payload = text(message.payload);
                built->qos = message.qos;
                built->retain = message.retain;
                if (message.properties) built->properties.copyForForwarding(*message.properties);
                built->clientId = text(message.clientId);
                built->login = text(message.userName);
                built->tag = authorityTagOf(message.context);
                built->origin = origin;
                built->brokerTimeMs = utcNowMs();
                if (isEvent) {
                    built->isEvent = true;
                    built->event = eventOf(topic, built->payload);
                }
            }
            uint64_t change = 0;
            if (take(group, built, &change)) {
                taken = true;
                kept = std::max(kept, change);
            } else if (group.options.onFull == AppOnFull::Refuse) {
                refused = true;
            }
        }
        keepTicket(kept);
    }
    if (deferral == 0 || message.qos == MQ_QOS_0) return 0;
    // A group that had to take it could not: the publisher is told, and keeps it.
    if (refused) {
        broker.concludeDeferred(deferral, 0, 0, MQ_REASON_QUOTA_EXCEEDED);
        return 1;
    }
    // A group took it, so it has somewhere to go: not 0x10 No matching
    // subscribers, as with a Kafka mapping that took it.
    if (taken) {
        // Kept by a group: with every message written at once (sync full),
        // the PUBACK waits for the disk (service()); written only if it
        // waits, it goes now - the group has it.
        if (kept != 0 && _store && _store->writeAfterMs() == 0) shard.holds.emplace_back(kept, deferral);
        else broker.concludeDeferred(deferral, 1, 0);
        return 1;
    }
    return 0;
}

bool AppHub::take(Group& group, const std::shared_ptr<const AppMessage>& message, uint64_t* change) {
    const uint64_t cost = costOf(*message, sizeof(Entry));
    if (group.options.onFull == AppOnFull::Keep) return keep(group, message, cost, change);
    // Full - or kept on disk by a writer that has fallen far behind: as full
    // until it catches up (GroupStore::behind()). Not for a managed
    // connection's: what it already read is taken, and roomFor() stops it
    // reading more - refused here, it was lost.
    const bool writerBehind = _store && group.durable && group.connection.empty() && _store->behind();
    // EVERY GROUP TOGETHER (maxHeldBytes): once what they hold reaches it, a
    // group past its share (the cap divided among the groups) is full -
    // on_full says what then, as at maxQueued. One under its share still
    // takes: a group nobody reads, holding the rest, stopped every other group
    // and held its connection back for good. Together they hold under twice
    // the cap at worst, and the group that hogs it takes nothing more.
    const bool outOfBytes = _config.maxHeldBytes != 0 && _heldBytes + cost > _config.maxHeldBytes &&
                            group.queuedBytes + cost > shareOfHeld();
    // Still reading back what it kept on disk (a group that kept, opened
    // again to refuse or drop): full until that is in memory, in order.
    // A MANAGED CONNECTION'S REFUSE GROUP TAKES WHAT ITS CONNECTION READ.
    // roomFor() is its limit: past it the connection reads nothing more, and
    // the overshoot is the one poll read before - bounded. Refused here, a
    // message it had already read was gone, and a Kafka link, told nothing,
    // committed past it (a crash then had nothing to replay).
    const bool connectionsRefuse = !group.connection.empty() && group.options.onFull == AppOnFull::Refuse;
    if (!connectionsRefuse &&
        (group.queued >= _config.maxQueued || writerBehind || outOfBytes || group.spilling())) {
        group.refused++;
        (group.options.onFull == AppOnFull::Refuse ? _refused : _dropped)++;
        if (outOfBytes) _fullByBytes++;
        return false;
    }
    hold(group, message, cost, change);
    return true;
}

void AppHub::hold(Group& group, const std::shared_ptr<const AppMessage>& message, uint64_t cost, uint64_t* change) {
    std::shared_ptr<Entry> entry(new Entry());
    entry->message = message;
    entry->cost = cost;
    entry->seq = group.nextSeq++;
    group.queuedBytes += cost;
    _heldBytes += cost;
    if (_store && group.durable) {
        entry->stored = _nextStored++;
        const uint64_t n = _store->putMessage(entry->stored, group.name, group.connection, message);
        if (change) *change = n;
    }
    group.queued++;
    _taken++;
    assign(group, entry);
}

// --- Past its memory share (on_full: keep) -----------------------------------

bool AppHub::memoryFull(const Group& group, uint64_t cost) const {
    // As take() has it: its queue's limit, or every group together at the
    // byte cap with this one past its share.
    return group.queued >= _config.maxQueued ||
           (_config.maxHeldBytes != 0 && _heldBytes + cost > _config.maxHeldBytes &&
            group.queuedBytes + cost > shareOfHeld());
}

bool AppHub::canSpill(const Group& group) const {
    return _store && group.durable && _config.maxDiskBytes != 0 && group.options.onFull == AppOnFull::Keep;
}

uint64_t AppHub::diskLimitOf(const Group& group) const {
    if (!canSpill(group)) return 0;
    const uint64_t share = _config.maxDiskBytes / std::max<size_t>(1, _keptGroups);
    return std::min(_config.maxDiskBytes, group.options.maxDiskBytes ? group.options.maxDiskBytes : share);
}

// ONE GROUP NEVER STALLS ANOTHER. MQTT has one brake a connection: a group
// that held it back (refuse) stopped every live group on it with its own
// dead application. This one deals with its overflow itself: in memory while
// its share has room; past it, its newest on disk; past its disk allowance
// too, its OLDEST dropped, counted and said - this group's alone. It takes
// every message, so neither a publisher nor a connection is ever held back.
bool AppHub::keep(Group& group, const std::shared_ptr<const AppMessage>& message, uint64_t cost, uint64_t* change) {
    // Room in memory, and nothing on disk ahead of it: held, as by any group.
    if (!group.spilling() && !memoryFull(group, cost)) {
        hold(group, message, cost, change);
        return true;
    }
    uint64_t dropped = 0;
    // A writer that has fallen behind takes nothing more to keep alone.
    if (canSpill(group) && !_store->behind()) {
        const uint64_t disk = GroupStore::diskCostOf(*message);
        const uint64_t limit = diskLimitOf(group);
        // ITS ALIAS TABLES COUNT TOO, each once: what the file holds of them
        // for this group, and the one this message brings if new. Not
        // counted, they grew the file past the allowance - for ever while a
        // member held an old message. They go from the file with the last
        // message that names them, a commit after it is dropped.
        uint64_t names = 0, allNames = 0;
        _store->namesBytes(group.name, group.connection, message.get(), names, allNames);
        bool room = disk + names <= limit;
        // Its oldest go until it has room: the oldest not yet sent in memory
        // (and then the disk's oldest counted in memory in its place), else
        // the disk's own oldest. What every group keeps together is over the
        // cap with none of it this group's: it cannot make room by itself.
        while (room && (group.diskBytes + names + disk > limit ||
                        _diskBytes + allNames + disk > _config.maxDiskBytes)) {
            if (group.onDisk() == 0) {
                room = false;
                break;
            }
            // Its oldest on disk not read ahead yet - the file has not given
            // them back so far (a moment after a start, or a burst): over its
            // allowance by what comes meanwhile, until the timer has them. Not
            // the newest dropped for the oldest, nor all it holds in memory
            // for none of the disk's.
            if (group.ahead.size() == group.promoted) {
                _overAllowance.store(true);
                wantReadAhead(group);
                break;
            }
            if (!dropOldestInMemory(group)) dropOldestOnDisk(group);
            dropped++;
            promote(group);
        }
        if (room) {
            const uint64_t id = _nextStored++;
            const uint64_t n = _store->putMessage(id, group.name, group.connection, message, true, disk);
            if (change) *change = n;
            if (!group.spilling()) group.lastKnown = id - 1;
            // Next after all it knows of: known too, while `ahead` has room.
            if (group.pastCount == 0 && group.ahead.size() < aheadCap()) {
                pushAhead(group, id, disk);
            } else {
                group.pastCount++;
                group.pastBytes += disk;
            }
            group.lastSpill = n;
            group.diskBytes += disk;
            _diskBytes += disk;
            _onDisk++;
            _taken++;
            promote(group);      // room in memory already (a group behind only on disk): read back at once
            if (dropped) droppedOldest(group, dropped);
            return true;
        }
    }
    // NO DISK FOR IT - a stream of its own, a server that keeps nothing on
    // disk, api.group-disk-mb 0, or the disk not taking more now: in memory,
    // its oldest not yet sent dropped to make room.
    if (!group.spilling()) {
        while (memoryFull(group, cost) && dropOldestInMemory(group)) dropped++;
        if (dropped) droppedOldest(group, dropped);
        if (!memoryFull(group, cost)) {
            hold(group, message, cost, change);
            return true;
        }
    } else if (dropped) {
        droppedOldest(group, dropped);
    }
    // Nothing older to drop (all of it sent and not yet acknowledged), or it
    // would go ahead of what waits on disk: this one is dropped, counted.
    group.refused++;
    _dropped++;
    return false;
}

// READ AHEAD: at most a 16th of a group's memory share in ids and bytes of
// what it kept on disk - enough for the timer's next passes - and at least a
// few hundred.
size_t AppHub::aheadCap() const {
    const uint64_t share = _config.maxHeldBytes != 0 ? shareOfHeld() : (uint64_t)_config.maxQueued * 1024;
    return (size_t)std::max<uint64_t>(256, share / 16 / kAheadCost);
}

void AppHub::pushAhead(Group& group, uint64_t id, uint64_t disk) {
    Group::Spilled spilled;
    spilled.id = id;
    spilled.disk = disk;
    group.ahead.push_back(spilled);
    group.lastKnown = id;
    group.queuedBytes += kAheadCost;
    _heldBytes += kAheadCost;
}

std::pair<uint64_t, uint64_t> AppHub::popAhead(Group& group) {
    const Group::Spilled oldest = group.ahead.front();
    group.ahead.pop_front();
    group.queuedBytes -= std::min(group.queuedBytes, kAheadCost);
    _heldBytes -= std::min(_heldBytes, kAheadCost);
    return std::make_pair(oldest.id, oldest.disk);
}

// The timer reads ahead when few known are left, and only once the file has
// had a commit since it last found nothing more: not at every message.
void AppHub::wantReadAhead(Group& group) {
    if (group.pastCount == 0 || !_store) return;
    if (group.ahead.size() - group.promoted >= aheadCap() / 2) return;
    if (group.readAheadDry && group.readAheadAt == _store->commits()) return;
    if (!_refillWanted) {
        _refillWanted = true;
        _tick.notify_all();
    }
}

// How many of its oldest a group over its disk allowance has to drop, about:
// read ahead past aheadCap(), and dropped as soon as they are (trimToAllowance).
// A slow disk gives the file to a reader once a commit: a few thousand each
// time were fewer than came meanwhile, and the group went on growing.
uint64_t AppHub::overAllowance(const Group& group) const {
    if (!canSpill(group) || group.pastCount == 0) return 0;
    const uint64_t limit = diskLimitOf(group);
    uint64_t names = 0, allNames = 0;
    _store->namesBytes(group.name, group.connection, nullptr, names, allNames);
    if (group.diskBytes + names <= limit) return 0;
    const uint64_t each = std::max<uint64_t>(1, group.pastBytes / group.pastCount);
    return (group.diskBytes + names - limit) / each + 1;
}

// OVER ITS ALLOWANCE ONLY UNTIL THE TIMER HAS ITS OLDEST: keep() could not
// drop what the file had not given back yet (a slow writer, a burst), and
// took what came meanwhile. Read back now, they go here - not only with the
// group's next message, which may not come for a long time.
void AppHub::trimToAllowance(Group& group) {
    if (!canSpill(group) || group.onDisk() == 0) return;
    const uint64_t limit = diskLimitOf(group);
    uint64_t names = 0, allNames = 0;
    _store->namesBytes(group.name, group.connection, nullptr, names, allNames);
    uint64_t dropped = 0;
    while (group.onDisk() != 0 && group.diskBytes + names > limit && group.ahead.size() != group.promoted) {
        if (!dropOldestInMemory(group)) dropOldestOnDisk(group);
        dropped++;
        promote(group);
    }
    if (dropped) droppedOldest(group, dropped);
    if (group.onDisk() != 0 && group.diskBytes + names > limit) _overAllowance.store(true);
}

// THE FILE MAKES ROOM BEFORE IT TAKES MORE: on the writer's thread, between
// two commits. A group over its allowance reads its oldest ahead and drops
// them here, so that the next commit takes them out with what it adds. Left
// to the timer, a slow disk's writer, a commit behind already, was in the
// next one before the timer had read anything, and the file grew by it.
void AppHub::trimBeforeNextCommit() {
    if (!_overAllowance.exchange(false)) return;
    std::lock_guard<std::mutex> one(_refillLock);
    std::unique_lock<std::mutex> guard(_lock);
    if (_quit) return;
    _refillWanted = true;
    refill(guard, true);
}

bool AppHub::dropOldestInMemory(Group& group) {
    // Each queue is in the order taken: the oldest of their fronts. Sent and
    // not acknowledged stays - its member has it.
    std::deque<std::shared_ptr<Entry>>* from = nullptr;
    uint64_t oldest = 0;
    const auto consider = [&](std::deque<std::shared_ptr<Entry>>& queue) {
        if (queue.empty()) return;
        if (from == nullptr || queue.front()->seq < oldest) {
            from = &queue;
            oldest = queue.front()->seq;
        }
    };
    consider(group.waiting);
    for (Member* member : group.members) consider(member->pending);
    if (from == nullptr) return false;
    std::shared_ptr<Entry> entry = std::move(from->front());
    from->pop_front();
    if (_store && entry->stored != 0) _store->dropMessage(entry->stored, group.name, group.connection);
    release(group, *entry);
    group.queued -= std::min<size_t>(group.queued, 1);
    return true;
}

bool AppHub::dropOldestOnDisk(Group& group) {
    if (group.ahead.empty()) return false;
    const std::pair<uint64_t, uint64_t> popped = popAhead(group);
    Group::Spilled oldest;
    oldest.id = popped.first;
    oldest.disk = popped.second;
    if (group.promoted > 0) {
        // Counted in memory already, not yet read back.
        const uint64_t memory = memoryOfSpilled(oldest.disk);
        group.promoted--;
        group.queued -= std::min<size_t>(group.queued, 1);
        group.queuedBytes -= std::min(group.queuedBytes, memory);
        _heldBytes -= std::min(_heldBytes, memory);
    } else {
        group.diskBytes -= std::min(group.diskBytes, oldest.disk);
        _diskBytes -= std::min(_diskBytes, oldest.disk);
        _onDisk -= std::min<uint64_t>(_onDisk, 1);
    }
    if (_store) _store->dropMessage(oldest.id, group.name, group.connection);
    return true;
}

void AppHub::promote(Group& group) {
    const size_t before = group.promoted;
    while (group.promoted < group.ahead.size()) {
        const Group::Spilled& next = group.ahead[group.promoted];
        const uint64_t memory = memoryOfSpilled(next.disk);
        if (memoryFull(group, memory)) break;
        group.queued++;
        group.queuedBytes += memory;
        _heldBytes += memory;
        group.diskBytes -= std::min(group.diskBytes, next.disk);
        _diskBytes -= std::min(_diskBytes, next.disk);
        _onDisk -= std::min<uint64_t>(_onDisk, 1);
        group.promoted++;
    }
    if (group.promoted != before) {
        _refillWanted = true;
        _tick.notify_all();
    }
    wantReadAhead(group);
}

// Counted, and said - at most once a second, what came since folded in.
void AppHub::droppedOldest(Group& group, uint64_t n) {
    group.droppedOldest += n;
    _droppedOldest += n;
    const Clock::time_point now = Clock::now();
    if (!_droppedSaid.add(n, now)) return;
    const std::string where = group.connection.empty() ? std::string() : " on connection \"" + group.connection + "\"";
    diagnostics::warning("messages",
                         "consumer group \"%s\"%s is full - its memory share%s: %llu of its oldest message(s) dropped "
                         "(%llu by every group since last said); its application is behind or gone\n",
                         group.name.empty() ? "(a stream of its own)" : group.name.c_str(), where.c_str(),
                         canSpill(group) ? " and its disk allowance" : "", (unsigned long long)n,
                         (unsigned long long)_droppedSaid.unsaid);
    _droppedSaid.said(now);
}

// READ BACK what was promoted, and READ AHEAD the ids of what comes after -
// the timer, or the store's writer between two commits (trimBeforeNextCommit):
// off the hub's lock (the shards go on taking), then dealt in order - each
// still the group's oldest on disk, unless it was dropped meanwhile.
void AppHub::refill(std::unique_lock<std::mutex>& guard, bool writer) {
    if (!_store || !_refillWanted) return;
    _refillWanted = false;
    struct Job {
        std::string key, name, connection;
        uint64_t serial = 0;
        std::vector<uint64_t> ids;
        // Read ahead: after this id, at most this many; and whether every one
        // the group put was through the writer before the read.
        uint64_t after = 0;
        size_t most = 0;
        uint64_t commits = 0;
        bool allWritten = false;
    };
    std::vector<Job> jobs;
    const size_t cap = aheadCap();
    for (auto& named : _groups) {
        Group& group = *named.second;
        const uint64_t over = overAllowance(group);
        const bool readAhead = group.pastCount != 0 &&
                               (writer ? over != 0
                                       : group.ahead.size() - group.promoted < cap / 2 &&
                                             !(group.readAheadDry && group.readAheadAt == _store->commits()));
        if (group.promoted == 0 && !readAhead) continue;
        Job job;
        job.key = named.first;
        job.serial = group.serial;
        for (size_t i = 0; i < group.promoted; i++) job.ids.push_back(group.ahead[i].id);
        if (readAhead) {
            job.name = group.name;
            job.connection = group.connection;
            job.after = group.lastKnown;
            const size_t room = cap > group.ahead.size() ? cap - group.ahead.size() : 0;
            job.most = (size_t)std::min<uint64_t>(group.pastCount, room + over);
            job.commits = _store->commits();
            job.allWritten = _store->committed() >= group.lastSpill;
        }
        jobs.push_back(std::move(job));
    }
    if (jobs.empty()) return;
    guard.unlock();
    std::vector<std::unordered_map<uint64_t, std::shared_ptr<const AppMessage>>> read(jobs.size());
    std::vector<std::vector<std::pair<uint64_t, uint64_t>>> next(jobs.size());
    for (size_t j = 0; j < jobs.size(); j++) {
        if (!jobs[j].ids.empty()) _store->readMessages(jobs[j].ids, read[j]);
        if (jobs[j].most != 0) {
            _store->readSpilled(jobs[j].name, jobs[j].connection, jobs[j].after, jobs[j].most, next[j], writer);
        }
    }
    guard.lock();
    uint64_t lost = 0;
    for (size_t j = 0; j < jobs.size(); j++) {
        auto found = _groups.find(jobs[j].key);
        if (found == _groups.end() || found->second->serial != jobs[j].serial) continue;
        Group& group = *found->second;
        for (uint64_t id : jobs[j].ids) {
            if (group.promoted == 0 || group.ahead.front().id != id) continue;    // dropped meanwhile
            const uint64_t memory = memoryOfSpilled(popAhead(group).second);
            group.promoted--;
            group.queuedBytes -= std::min(group.queuedBytes, memory);
            _heldBytes -= std::min(_heldBytes, memory);
            auto message = read[j].find(id);
            if (message == read[j].end()) {
                // Not in the file (its write failed): gone.
                group.queued -= std::min<size_t>(group.queued, 1);
                lost++;
                continue;
            }
            std::shared_ptr<Entry> entry(new Entry());
            entry->message = message->second;
            entry->stored = id;
            entry->cost = costOf(*entry->message, sizeof(Entry));
            entry->seq = group.nextSeq++;
            group.queuedBytes += entry->cost;
            _heldBytes += entry->cost;
            assign(group, entry);
        }
        // What was read ahead follows what it knows - unless what it knew
        // changed meanwhile (all of it read back and a new spill begun).
        if (jobs[j].most != 0 && group.lastKnown == jobs[j].after) {
            for (const auto& one : next[j]) {
                if (group.pastCount == 0) break;
                pushAhead(group, one.first, one.second);
                group.pastCount--;
                group.pastBytes -= std::min(group.pastBytes, one.second);
            }
            if (next[j].size() < jobs[j].most) {
                if (jobs[j].allWritten && group.pastCount != 0) {
                    // Everything it put is through the writer and the file has
                    // no more: their writes failed - gone.
                    lost += group.pastCount;
                    group.diskBytes -= std::min(group.diskBytes, group.pastBytes);
                    _diskBytes -= std::min(_diskBytes, group.pastBytes);
                    _onDisk -= std::min<uint64_t>(_onDisk, group.pastCount);
                    group.pastCount = 0;
                }
                // Nothing more until the file has had another commit.
                group.readAheadDry = true;
                group.readAheadAt = jobs[j].commits;
            } else {
                group.readAheadDry = false;
            }
            if (group.pastCount == 0) group.pastBytes = 0;
        }
        promote(group);
        trimToAllowance(group);
    }
    if (lost) {
        diagnostics::warning("messages", "consumer groups: %llu message(s) kept on disk could not be read back\n",
                             (unsigned long long)lost);
    }
}

// --- Dealing it to a member ------------------------------------------------

void AppHub::assign(Group& group, std::shared_ptr<Entry> entry) {
    if (group.members.empty()) {
        entry->replay = true;
        group.waiting.push_back(std::move(entry));
        return;
    }
    Member* chosen = nullptr;
    if (group.options.pick == AppPick::RoundRobin) {
        chosen = group.members[group.nextRound++ % group.members.size()];
    } else {
        // Rendezvous: the member whose hash with this publisher is highest.
        // Stable while the members are, and a member's going moves only what
        // was its own.
        std::string scratch;
        const std::string& publisher = publisherKey(*entry->message, scratch);
        uint64_t best = 0;
        for (Member* member : group.members) {
            const uint64_t s = score(publisher, member->stableId);
            if (chosen == nullptr || s > best) {
                best = s;
                chosen = member;
            }
        }
    }
    chosen->pending.push_back(std::move(entry));
    pump(group, *chosen);
}

void AppHub::pump(Group&, Member& member) {
    while (member.inFlight.size() < member.maxInFlight && !member.pending.empty()) {
        // In bytes too: its own limit, and a budget it shares - one in flight
        // always, so a message larger than either still goes.
        const uint64_t size = bytesOf(*member.pending.front()->message);
        if (!member.inFlight.empty()) {
            if (member.maxInFlightBytes != 0 && member.inFlightBytes + size > member.maxInFlightBytes) break;
            if (member.budget != nullptr && member.budget->limit != 0 &&
                member.budget->used + size > member.budget->limit) {
                break;
            }
        }
        std::shared_ptr<Entry> entry = std::move(member.pending.front());
        member.pending.pop_front();
        const uint64_t id = member.nextId++;
        member.inFlightBytes += size;
        if (member.budget != nullptr) member.budget->used += size;
        member.inFlight[id] = entry;
        _delivered++;
        if (entry->redelivered) _redelivered++;
        member.consumer->deliver(id, *entry->message, entry->replay, entry->redelivered);
    }
}

void AppHub::leave(Group& group, Member& member) {
    group.members.erase(std::remove(group.members.begin(), group.members.end(), &member),
                        group.members.end());
    if (group.members.empty()) {
        group.emptySince = Clock::now();
        keepGroup(group);
    }
    // What it was sent and did not acknowledge, oldest first, then what was
    // still to be sent: dealt again to the others - or kept for the next.
    std::vector<std::shared_ptr<Entry>> held;
    for (auto& sent : member.inFlight) {
        sent.second->redelivered = true;
        held.push_back(sent.second);
    }
    for (auto& unsent : member.pending) held.push_back(unsent);
    member.inFlight.clear();
    member.pending.clear();
    Budget* budget = member.budget;
    if (budget != nullptr) {
        budget->used -= std::min(budget->used, member.inFlightBytes);
        budget->members.erase(std::remove(budget->members.begin(), budget->members.end(), &member),
                              budget->members.end());
        member.budget = nullptr;
    }
    member.inFlightBytes = 0;
    if (budget != nullptr) pumpBudget(budget, nullptr);
    for (std::shared_ptr<Entry>& entry : held) assign(group, std::move(entry));
}

// --- The members' side -----------------------------------------------------

AppHub::Member* AppHub::open(const AppConsumeOptions& options, AppConsumer* consumer, std::string& error,
                             uint32_t* members, uint64_t* queued) {
    if (options.filters.empty() && !options.events) {
        error = "a Consume stream needs at least one filter (or events)";
        return nullptr;
    }
    for (const std::string& filter : options.filters) {
        if (!mq_topicFilterIsValid(spanOf(filter)) || mq_isSharedFilter(spanOf(filter))) {
            error = "\"" + filter + "\" is not a topic filter";
            return nullptr;
        }
    }
    for (const std::string& filter : options.excludeFilters) {
        if (!mq_topicFilterIsValid(spanOf(filter)) || mq_isSharedFilter(spanOf(filter))) {
            error = "\"" + filter + "\" (exclude_filters) is not a topic filter";
            return nullptr;
        }
    }
    for (size_t i = 0; i < options.subscribeOptions.size(); i++) {
        const uint8_t byte = options.subscribeOptions[i];
        if ((byte & MQ_SUBOPT_QOS_MASK) > MQ_QOS_2 || (byte & MQ_SUBOPT_RESERVED_MASK) != 0 ||
            ((byte & MQ_SUBOPT_RETAIN_HANDLING_MASK) >> MQ_SUBOPT_RETAIN_HANDLING_SHIFT) > 2) {
            error = "the subscription options of \"" +
                    (i < options.filters.size() ? options.filters[i] : std::string()) +
                    "\" are not valid: QoS 0 to 2, retain handling 0 to 2";
            return nullptr;
        }
    }
    if (options.events && !_eventsOn.load()) {
        error = "client events are off on this server (events: enabled)";
        return nullptr;
    }
    std::lock_guard<std::mutex> guard(_lock);
    std::string key = options.connection;
    key.push_back('\0');
    const bool durable = !options.group.empty();
    key += durable ? options.group : "#stream-" + std::to_string(_nextPrivate++);
    auto found = _groups.find(key);
    if (found == _groups.end()) {
        std::unique_ptr<Group> group(new Group());
        group->name = options.group;
        group->connection = options.connection;
        group->durable = durable;
        group->options = options;
        group->serial = _nextSerial++;
        if (_store && durable) _keptGroups++;
        found = _groups.emplace(key, std::move(group)).first;
        keepGroup(*found->second);
    } else {
        std::vector<std::string> mine = options.filters, theirs = found->second->options.filters;
        std::sort(mine.begin(), mine.end());
        std::sort(theirs.begin(), theirs.end());
        if (mine != theirs || options.events != found->second->options.events) {
            error = "the group \"" + options.group + "\" exists with other filters";
            return nullptr;
        }
        // The same filters with other subscription options: the latest open
        // says how the connection subscribes from now on.
        Group& existing = *found->second;
        bool changed = false;
        for (size_t i = 0; i < options.filters.size() && !changed; i++) {
            const size_t at = (size_t)(std::find(existing.options.filters.begin(), existing.options.filters.end(),
                                                 options.filters[i]) -
                                       existing.options.filters.begin());
            changed = appSubscribeOptions(options, i) != appSubscribeOptions(existing.options, at);
        }
        if (changed) {
            existing.options.filters = options.filters;
            existing.options.subscribeOptions = options.subscribeOptions;
        }
        // Its excludes, as the latest open names them (topics and origins):
        // kept as first made, a group asked to leave Sparkplug to another
        // went on taking it, and nothing said so.
        auto sorted = [](std::vector<std::string> v) {
            std::sort(v.begin(), v.end());
            v.erase(std::unique(v.begin(), v.end()), v.end());
            return v;
        };
        if (sorted(options.excludeFilters) != sorted(existing.options.excludeFilters)) {
            existing.options.excludeFilters = options.excludeFilters;
            changed = true;
        }
        if (sorted(options.excludeOrigins) != sorted(existing.options.excludeOrigins)) {
            existing.options.excludeOrigins = options.excludeOrigins;
            changed = true;
        }
        // What it does when full, and its disk allowance, as the latest open
        // says: a group made before keep was the default takes it at its
        // application's next open.
        if (options.onFull != existing.options.onFull || options.maxDiskBytes != existing.options.maxDiskBytes) {
            existing.options.onFull = options.onFull;
            existing.options.maxDiskBytes = options.maxDiskBytes;
            changed = true;
        }
        if (changed) keepGroup(existing);
    }
    Group& group = *found->second;
    Member* member = new Member();
    member->group = &group;
    member->consumer = consumer;
    member->maxInFlight = options.maxInFlight ? options.maxInFlight : 100;
    member->maxInFlightBytes = options.maxInFlightBytes;
    if (!options.budget.empty()) {
        Budget& b = _budgets[options.budget];
        if (options.budgetBytes != 0) b.limit = options.budgetBytes;
        b.members.push_back(member);
        member->budget = &b;
    }
    member->stableId = std::to_string((uintptr_t)member) + "#" + std::to_string(_nextPrivate++);
    group.members.push_back(member);
    if (members) *members = (uint32_t)group.members.size();
    if (queued) *queued = group.queued + group.onDisk();
    // What waited for a member is dealt now.
    std::deque<std::shared_ptr<Entry>> waiting;
    waiting.swap(group.waiting);
    for (std::shared_ptr<Entry>& entry : waiting) assign(group, std::move(entry));
    if (!options.connection.empty()) groupsChanged(options.connection);
    return member;
}

void AppHub::ack(Member* member, const std::vector<uint64_t>& ids) {
    std::lock_guard<std::mutex> guard(_lock);
    Group& group = *member->group;
    for (uint64_t id : ids) {
        auto found = member->inFlight.find(id);
        if (found == member->inFlight.end()) continue;
        if (_store && found->second->stored != 0) {
            _store->dropMessage(found->second->stored, group.name, group.connection);
        }
        const uint64_t size = bytesOf(*found->second->message);
        member->inFlightBytes -= std::min(member->inFlightBytes, size);
        if (member->budget != nullptr) member->budget->used -= std::min(member->budget->used, size);
        release(group, *found->second);
        member->inFlight.erase(found);
        group.queued--;
        _acknowledged++;
    }
    // Room made: what it kept on disk comes back next.
    if (group.onDisk() != 0) promote(group);
    pump(group, *member);
    if (member->budget != nullptr) pumpBudget(member->budget, member);
}

// Room freed in a budget: its other members, which may have been held by it.
void AppHub::pumpBudget(Budget* budget, Member* except) {
    const std::vector<Member*> members = budget->members;
    for (Member* other : members) {
        if (other == except || other->pending.empty()) continue;
        pump(*other->group, *other);
    }
}

void AppHub::retry(Member* member, const std::vector<uint64_t>& ids, uint32_t afterMs) {
    std::lock_guard<std::mutex> guard(_lock);
    Group& group = *member->group;
    for (uint64_t id : ids) {
        auto found = member->inFlight.find(id);
        if (found == member->inFlight.end()) continue;
        std::shared_ptr<Entry> entry = found->second;
        const uint64_t size = bytesOf(*entry->message);
        member->inFlightBytes -= std::min(member->inFlightBytes, size);
        if (member->budget != nullptr) member->budget->used -= std::min(member->budget->used, size);
        member->inFlight.erase(found);
        entry->redelivered = true;
        if (afterMs == 0) {
            assign(group, entry);
        } else {
            group.delayed.emplace_back(Clock::now() + std::chrono::milliseconds(afterMs), entry);
        }
    }
    pump(group, *member);
    if (member->budget != nullptr) pumpBudget(member->budget, member);
    _tick.notify_all();
}

void AppHub::close(Member* member) {
    std::lock_guard<std::mutex> guard(_lock);
    Group& group = *member->group;
    leave(group, *member);
    delete member;
    if (!group.durable && group.members.empty()) {
        if (!group.connection.empty()) groupsChanged(group.connection);
        releaseAll(group);
        for (auto at = _groups.begin(); at != _groups.end(); ++at) {
            if (at->second.get() == &group) {
                _groups.erase(at);
                break;
            }
        }
    }
}

void AppHub::timers() {
    std::unique_lock<std::mutex> guard(_lock);
    while (!_quit) {
        // Every 50 ms - or at once when a group has room for what it kept on disk.
        _tick.wait_for(guard, std::chrono::milliseconds(50), [this] { return _quit || _refillWanted; });
        if (_quit) break;
        guard.unlock();
        expireFollowed();
        guard.lock();
        const Clock::time_point now = Clock::now();
        for (auto at = _groups.begin(); at != _groups.end();) {
            Group& group = *at->second;
            // Retries that are due.
            std::vector<std::shared_ptr<Entry>> due;
            for (auto d = group.delayed.begin(); d != group.delayed.end();) {
                if (d->first <= now) {
                    due.push_back(d->second);
                    d = group.delayed.erase(d);
                } else {
                    ++d;
                }
            }
            for (std::shared_ptr<Entry>& entry : due) assign(group, std::move(entry));
            // Room made elsewhere (a group gone, its share grown): read back.
            if (group.onDisk() != 0) promote(group);
            // A durable group nobody has opened for its expiry is gone.
            if (group.durable && group.members.empty() &&
                now - group.emptySince > std::chrono::seconds(group.options.expirySeconds)) {
                forgetGroup(group);
                releaseAll(group);
                at = _groups.erase(at);
                continue;
            }
            ++at;
        }
        if (!_refillWanted) continue;
        guard.unlock();
        std::lock_guard<std::mutex> one(_refillLock);
        guard.lock();
        refill(guard);
    }
}

// --- Out: the application publishes ------------------------------------------

void AppHub::publish(const AppPublish& message, std::function<void(const AppPublishResult&)> done) {
    AppPublishResult result;
    if (!mq_topicNameIsValid(spanOf(message.topic)) || message.qos > MQ_QOS_2) {
        result.outcome = AppPublishOutcome::Refused;
        result.reasonCode = MQ_REASON_TOPIC_NAME_INVALID;
        done(result);
        return;
    }
    if (!message.connection.empty()) {
        AppConnections* connections = _connections.load();
        if (connections) {
            connections->publish(message, std::move(done));
        } else {
            result.outcome = AppPublishOutcome::NotConnected;
            done(result);
        }
        return;
    }
    if (_shards.empty()) {
        result.outcome = AppPublishOutcome::NotConnected;
        done(result);
        return;
    }
    Shard& shard = *_shards[_nextShard++ % _shards.size()];
    AppPublish routed = message;
    // Followed, always: every shard reports how many of its subscribers it
    // reached - so even CONFIRM_ACCEPTED can say how many matched, or that
    // nobody did - and, for CONFIRM_DELIVERED, how each of those deliveries ended.
    {
        const uint64_t confirm = _nextConfirm++;
        {
            std::lock_guard<std::mutex> guard(_followLock);
            Followed& followed = _followed[confirm];
            followed.expected = _shards.size();
            followed.acceptedOnly = !message.confirmDelivered;
            followed.deadline = Clock::now() + std::chrono::milliseconds(message.deadlineMs);
            followed.done = std::move(done);
        }
        routed.confirmId = confirm;
        done = nullptr;
    }
    {
        std::lock_guard<std::mutex> guard(shard.lock);
        shard.publishes.emplace_back(routed, std::move(done));
    }
    shard.wake();
}

AppPublishResult AppHub::resultOf(const Followed& followed, bool timedOut) {
    AppPublishResult result;
    result.matched = followed.matched;
    if (followed.acceptedOnly) {
        // Taken; and whether anybody matched (a retained message is kept either way).
        result.outcome = followed.matched == 0 && !timedOut ? AppPublishOutcome::NoSubscribers : AppPublishOutcome::Accepted;
        return result;
    }
    result.acknowledged = followed.acknowledged;
    const uint32_t ended = followed.acknowledged + followed.lost;
    result.pending = followed.awaited > ended ? followed.awaited - ended : 0;
    if (followed.matched == 0 && !timedOut) {
        result.outcome = AppPublishOutcome::NoSubscribers;
    } else if (timedOut || followed.lost > 0) {
        result.outcome = AppPublishOutcome::Partial;
    } else {
        result.outcome = AppPublishOutcome::Delivered;
    }
    return result;
}

void AppHub::confirmed(void* context, uint64_t confirm, MqttBrokerConfirm what, uint32_t matched,
                       uint32_t awaited) {
    AppHub& self = *static_cast<AppHub*>(context);
    std::function<void(const AppPublishResult&)> done;
    AppPublishResult result;
    {
        std::lock_guard<std::mutex> guard(self._followLock);
        auto found = self._followed.find(confirm);
        if (found == self._followed.end()) return;      // answered already, at its deadline
        Followed& followed = found->second;
        switch (what) {
        case MqttBrokerConfirm::Routed:
            followed.reports++;
            followed.matched += matched;
            followed.awaited += awaited;
            break;
        case MqttBrokerConfirm::Acknowledged: followed.acknowledged++; break;
        case MqttBrokerConfirm::Lost: followed.lost++; break;
        }
        if (followed.reports < followed.expected ||
            (!followed.acceptedOnly && followed.acknowledged + followed.lost < followed.awaited)) {
            return;
        }
        result = resultOf(followed, false);
        done = std::move(followed.done);
        self._followed.erase(found);
    }
    if (done) done(result);
}

void AppHub::expireFollowed() {
    std::vector<std::pair<std::function<void(const AppPublishResult&)>, AppPublishResult>> due;
    {
        std::lock_guard<std::mutex> guard(_followLock);
        const Clock::time_point now = Clock::now();
        for (auto at = _followed.begin(); at != _followed.end();) {
            if (at->second.deadline <= now) {
                due.emplace_back(std::move(at->second.done), resultOf(at->second, true));
                at = _followed.erase(at);
            } else {
                ++at;
            }
        }
    }
    for (auto& one : due) {
        if (one.first) one.first(one.second);
    }
}

void AppHub::service(uint32_t index, MqttBroker& broker) {
    if (index >= _shards.size()) return;
    Shard& shard = *_shards[index];
    shard.waker.drain();
    // PUBACKs whose messages are now on disk.
    if (_store) {
        const uint64_t written = _store->committed();
        while (!shard.holds.empty() && shard.holds.front().first <= written) {
            broker.concludeDeferred(shard.holds.front().second, 1, 0);
            shard.holds.pop_front();
        }
    }
    std::deque<std::pair<AppPublish, std::function<void(const AppPublishResult&)>>> publishes;
    {
        std::lock_guard<std::mutex> guard(shard.lock);
        publishes.swap(shard.publishes);
    }
    for (auto& one : publishes) {
        const AppPublish& message = one.first;
        MqttProperties properties;
        message.properties.describeTo(properties);
        MqttBrokerRouted routed;
        routed.topic = spanOf(message.topic);
        routed.payload = spanOf(message.payload);
        routed.qos = message.qos;
        routed.retain = message.retain;
        routed.properties = &properties;
        routed.origin = &shard.marker;
        routed.confirm = message.confirmId;
        shard.publishingOrigin = &message.origin;
        const bool taken = broker.publishMessage(routed);
        shard.publishingOrigin = nullptr;
        _published++;
        AppPublishResult result;
        result.outcome = taken ? AppPublishOutcome::Accepted : AppPublishOutcome::Refused;
        if (!taken) result.reasonCode = MQ_REASON_QUOTA_EXCEEDED;
        if (message.confirmId != 0) {
            // Followed: answered as its subscribers acknowledge - unless it
            // was refused outright.
            if (taken) continue;
            std::function<void(const AppPublishResult&)> done;
            {
                std::lock_guard<std::mutex> guard(_followLock);
                auto found = _followed.find(message.confirmId);
                if (found == _followed.end()) continue;
                done = std::move(found->second.done);
                _followed.erase(found);
            }
            if (done) done(result);
            continue;
        }
        one.second(result);
    }
}

// --- Managed connections ---------------------------------------------------

void AppHub::attachConnections(AppConnections* connections) { _connections = connections; }

void AppHub::groupsChanged(const std::string& connection) {
    if (AppConnections* connections = _connections.load()) connections->groupsChanged(connection);
}

uint8_t appSubscribeOptions(const AppConsumeOptions& options, size_t i) {
    return i < options.subscribeOptions.size() ? options.subscribeOptions[i] : (uint8_t)MQ_QOS_1;
}

std::map<std::string, uint8_t> AppHub::filtersFor(const std::string& connection) const {
    std::lock_guard<std::mutex> guard(_lock);
    std::map<std::string, uint8_t> out;
    for (const auto& named : _groups) {
        const Group& group = *named.second;
        if (group.connection != connection) continue;
        for (size_t i = 0; i < group.options.filters.size(); i++) {
            const uint8_t mine = appSubscribeOptions(group.options, i);
            auto at = out.find(group.options.filters[i]);
            if (at == out.end()) {
                out.emplace(group.options.filters[i], mine);
                continue;
            }
            const uint8_t theirs = at->second;
            const uint8_t qos = std::max<uint8_t>(mine & MQ_SUBOPT_QOS_MASK, theirs & MQ_SUBOPT_QOS_MASK);
            const uint8_t noLocal = mine & theirs & MQ_SUBOPT_NO_LOCAL;
            const uint8_t asPublished = (mine | theirs) & MQ_SUBOPT_RETAIN_AS_PUB;
            const uint8_t handling = std::min<uint8_t>(mine & MQ_SUBOPT_RETAIN_HANDLING_MASK,
                                                       theirs & MQ_SUBOPT_RETAIN_HANDLING_MASK);
            at->second = (uint8_t)(qos | noLocal | asPublished | handling);
        }
    }
    return out;
}

size_t AppHub::connectionMessage(const std::string& connection, const std::shared_ptr<const AppMessage>& message) {
    std::lock_guard<std::mutex> guard(_lock);
    const MqttSpan topic = spanOf(message->topic);
    size_t groups = 0;
    uint64_t kept = 0;
    for (auto& named : _groups) {
        Group& group = *named.second;
        if (group.connection != connection) continue;
        for (const std::string& filter : group.options.filters) {
            if (mq_topicMatches(spanOf(filter), topic)) {
                // Refused only past the room AppHub::roomFor kept for it.
                if (!group.options.excludes(topic)) {
                    uint64_t change = 0;
                    if (take(group, message, &change)) kept = std::max(kept, change);
                    groups++;
                }
                break;
            }
        }
    }
    keepTicket(kept);
    return groups;
}

bool AppHub::roomFor(const std::string& connection, size_t more) const {
    std::lock_guard<std::mutex> guard(_lock);
    std::string key = connection;
    key.push_back('\0');
    for (auto at = _groups.lower_bound(key); at != _groups.end() && at->first.compare(0, key.size(), key) == 0; ++at) {
        const Group& group = *at->second;
        if (group.connection != connection) continue;
        if (group.options.onFull != AppOnFull::Refuse) continue;
        if (group.queued + more > _config.maxQueued) return false;
        if (group.spilling()) return false;              // still reading back what it kept on disk
        if (_store && group.durable && _store->behind()) return false;
        if (_config.maxHeldBytes != 0 && _heldBytes >= _config.maxHeldBytes && group.queuedBytes >= shareOfHeld()) {
            return false;
        }
    }
    return true;
}

uint64_t AppHub::shareOfHeld() const {
    return _config.maxHeldBytes / std::max<size_t>(1, _groups.size());
}

void AppHub::release(Group& group, const Entry& entry) {
    group.queuedBytes -= std::min(group.queuedBytes, entry.cost);
    _heldBytes -= std::min(_heldBytes, entry.cost);
}

void AppHub::releaseAll(Group& group) {
    _heldBytes -= std::min(_heldBytes, group.queuedBytes);
    group.queuedBytes = 0;
    _diskBytes -= std::min(_diskBytes, group.diskBytes);
    _onDisk -= std::min<uint64_t>(_onDisk, group.onDisk());
    group.diskBytes = 0;
    group.ahead.clear();
    group.promoted = 0;
    group.pastCount = group.pastBytes = 0;
    if (_store && group.durable && _keptGroups > 0) _keptGroups--;
}

// --- Looking at it -----------------------------------------------------------

std::vector<AppGroupInfo> AppHub::groups() const {
    std::lock_guard<std::mutex> guard(_lock);
    std::vector<AppGroupInfo> out;
    for (const auto& named : _groups) {
        const Group& group = *named.second;
        if (!group.durable) continue;
        AppGroupInfo info;
        info.group = group.name;
        info.connection = group.connection;
        info.filters = group.options.filters;
        for (size_t i = 0; i < info.filters.size(); i++) {
            info.subscribeOptions.push_back(appSubscribeOptions(group.options, i));
        }
        info.members = (uint32_t)group.members.size();
        info.queued = group.queued + group.onDisk();
        info.queuedBytes = group.queuedBytes;
        info.onDisk = group.onDisk();
        info.diskBytes = group.diskBytes;
        if (_store) {
            // Its alias tables in the file too, as its allowance counts them.
            uint64_t names = 0, all = 0;
            _store->namesBytes(group.name, group.connection, nullptr, names, all);
            info.diskBytes += names;
        }
        info.diskLimit = diskLimitOf(group);
        info.droppedOldest = group.droppedOldest;
        info.onFull = group.options.onFull;
        for (const Member* member : group.members) info.inFlight += member->inFlight.size();
        // Each queue is in the order it was taken: its first is its oldest.
        const auto older = [&info](const std::shared_ptr<Entry>& e) {
            const int64_t at = e && e->message ? e->message->brokerTimeMs : 0;
            if (at > 0 && (info.oldestMs == 0 || at < info.oldestMs)) info.oldestMs = at;
        };
        if (!group.waiting.empty()) older(group.waiting.front());
        for (const Member* member : group.members) {
            if (!member->pending.empty()) older(member->pending.front());
            if (!member->inFlight.empty()) older(member->inFlight.begin()->second);
        }
        info.refused = group.refused;
        out.push_back(info);
    }
    return out;
}

bool AppHub::deleteGroup(const std::string& name, const std::string& connection, uint64_t* discarded,
                         std::string* why) {
    std::lock_guard<std::mutex> guard(_lock);
    std::string key = connection;
    key.push_back('\0');
    key += name;
    auto found = _groups.find(key);
    if (found == _groups.end()) {
        if (why) *why = "no group \"" + name + "\"";
        return false;
    }
    if (!found->second->members.empty()) {
        if (why) *why = "the group \"" + name + "\" has members connected";
        return false;
    }
    if (discarded) *discarded = found->second->queued + found->second->onDisk();
    const std::string onConnection = found->second->connection;
    forgetGroup(*found->second);
    releaseAll(*found->second);
    _groups.erase(found);
    if (!onConnection.empty()) groupsChanged(onConnection);
    return true;
}

bool AppHub::flushStore(uint32_t ms) {
    return !_store || _store->flush(ms);
}

AppHubStatus AppHub::status() const {
    AppHubStatus out;
    {
        std::lock_guard<std::mutex> guard(_lock);
        out.groups = _groups.size();
        for (const auto& named : _groups) out.members += named.second->members.size();
        out.heldBytes = _heldBytes;
        out.onDisk = _onDisk;
        out.diskBytes = _diskBytes;
    }
    if (_store) {
        uint64_t names = 0, all = 0;
        _store->namesBytes(std::string(), std::string(), nullptr, names, all);
        out.diskBytes += all;
    }
    out.heldBytesLimit = _config.maxHeldBytes;
    out.diskBytesLimit = _store ? _config.maxDiskBytes : 0;
    out.droppedOldest = _droppedOldest.load();
    out.fullByBytes = _fullByBytes.load();
    out.taken = _taken.load();
    out.delivered = _delivered.load();
    out.acknowledged = _acknowledged.load();
    out.redelivered = _redelivered.load();
    out.refused = _refused.load();
    out.dropped = _dropped.load();
    out.published = _published.load();
    out.restoredGroups = _restoredGroups;
    out.restoredMessages = _restoredMessages;
    return out;
}
