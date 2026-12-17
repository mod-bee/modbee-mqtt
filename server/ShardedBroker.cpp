// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#include "ShardedBroker.h"
#include "ServerOs.h"

#include "SpscRing.h"

#include "transport/MqttTlsListener.h"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <deque>
#include <map>
#include <unordered_map>

#include "WakeSignal.h"

// --- Tickets (ShardTicket) ------------------------------------------------------

namespace {
thread_local ShardTicket* gTicketNow = nullptr;
std::mutex gParkedLock;
std::unordered_map<uint64_t, ShardTicket*> gParked;
uint64_t gNextParked = 0;
}  // namespace

const char* const kShardTicketProperty = "modbee-ticket";

ShardTicket* shardTicket() { return gTicketNow; }

ShardTicketScope::ShardTicketScope(ShardTicket* ticket) : _before(gTicketNow) { gTicketNow = ticket; }
ShardTicketScope::~ShardTicketScope() { gTicketNow = _before; }

uint64_t shardTicketPark(ShardTicket* ticket) {
    ticket->hold();
    std::lock_guard<std::mutex> guard(gParkedLock);
    // Numbers start somewhere no one guesses: one taken by a forged property
    // would let a record count as safe before it is.
    if (gNextParked == 0) {
        uint64_t seed = 0;
        server_os::randomBytes((uint8_t*)&seed, sizeof seed);
        gNextParked = (seed >> 1) | 1;
    }
    const uint64_t number = gNextParked++;
    gParked[number] = ticket;
    return number;
}

ShardTicket* shardTicketTake(uint64_t number) {
    std::lock_guard<std::mutex> guard(gParkedLock);
    auto at = gParked.find(number);
    if (at == gParked.end()) return nullptr;
    ShardTicket* ticket = at->second;
    gParked.erase(at);
    return ticket;
}

void shardTicketDrop(const std::function<bool(ShardTicket*)>& which) {
    std::vector<ShardTicket*> gone;
    {
        std::lock_guard<std::mutex> guard(gParkedLock);
        for (auto at = gParked.begin(); at != gParked.end();) {
            if (which(at->second)) {
                gone.push_back(at->second);
                at = gParked.erase(at);
            } else {
                ++at;
            }
        }
    }
    for (ShardTicket* ticket : gone) ticket->release();
}

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#elif defined(__APPLE__)
#include <pthread.h>
#endif

namespace {

// The token the wake-up signal is registered under in a shard's readiness
// set. The broker ignores tokens that name no connection slot, and this one
// cannot: no slot index is 0xFFFFFFFE.
const uint64_t kWakeToken = 0xFFFFFFFFFFFFFFFEull;
// And the extension's (ShardExtension::waitHandle), for the same reason.
const uint64_t kExtensionToken = 0xFFFFFFFFFFFFFFFDull;

// The connection slots a shard's broker keeps (MqttBroker::begin): its
// maxConnections, or the room asked for beyond it, never past its sessions.
size_t roomOf(const MqttBrokerConfig& config) {
    const size_t sessions = std::max(config.maxSessions, config.maxConnections);
    return std::min(std::max(config.maxConnections, config.connectionCapacity), sessions);
}

// Counters per shard for "might anybody here want this topic": one slot per
// routing-key hash, 256 kB a shard. Collisions only ever make a shard look
// interested when it is not, which costs a wasted send - never a lost one.
const size_t kInterestSlots = 1u << 16;

// Envelopes handled per pass, so a flood from one shard cannot starve this
// shard's own connections; the rest wait a pass, which is microseconds.
const size_t kDrainBudget = 4096;

// One copy of a message, shared by every shard it is sent to and freed by the
// last one to finish with it.
struct SharedMessage {
    std::atomic<uint32_t> refs{0};
    std::string topic;
    std::vector<uint8_t> payload;
    uint8_t qos = MQ_QOS_0;
    bool retain = false;
    MqttOwnedProperties properties;
    uint64_t confirm = 0;          // followed to its subscribers (MqttBrokerConfirm.h)
};

void unref(SharedMessage* message) {
    if (message != nullptr && message->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        delete message;
    }
}

MqttSpan spanOf(const std::string& text) {
    MqttSpan span;
    span.data = (const uint8_t*)text.data();
    span.length = (uint32_t)text.size();
    return span;
}

MqttSpan spanOf(const std::vector<uint8_t>& bytes) {
    MqttSpan span;
    span.data = bytes.empty() ? nullptr : bytes.data();
    span.length = (uint32_t)bytes.size();
    return span;
}

// One shared group - "$share/<name>/<filter>" - and how many of its members
// each shard holds. The counts are written by the shard that owns them and
// read by every shard choosing where a message goes.
struct ShareGroupEntry {
    std::string key;                                // name, NUL, filter
    std::string filter;
    std::unique_ptr<std::atomic<int32_t>[]> members;
    std::atomic<uint32_t> cursor{0};                // the rotation, server-wide
};

// The groups that exist, as an immutable list. Replaced - never edited - when
// a group appears or empties, which is rare; member counts change in place.
struct ShareSnapshot {
    std::vector<std::shared_ptr<ShareGroupEntry>> groups;
    std::unordered_map<std::string, ShareGroupEntry*> byKey;
};

std::string shareKey(const uint8_t* name, size_t nameLength,
                     const uint8_t* filter, size_t filterLength) {
    std::string key((const char*)name, nameLength);
    key.push_back('\0');
    key.append((const char*)filter, filterLength);
    return key;
}

} // namespace

struct ShardedBroker::ShareRegistry {
    std::mutex lock;
    std::map<std::string, std::shared_ptr<ShareGroupEntry>> byKey;   // under lock
    std::shared_ptr<const ShareSnapshot> snapshot;                    // under lock
    std::atomic<uint64_t> version{0};
    size_t shards = 0;

    void republish() {   // with the lock held
        std::shared_ptr<ShareSnapshot> fresh(new ShareSnapshot());
        for (auto& entry : byKey) {
            fresh->groups.push_back(entry.second);
            fresh->byKey[entry.first] = entry.second.get();
        }
        snapshot = fresh;
        version.fetch_add(1, std::memory_order_release);
    }

    std::shared_ptr<const ShareSnapshot> current() {
        std::lock_guard<std::mutex> guard(lock);
        return snapshot;
    }

    void member(uint32_t shard, const std::string& key, const std::string& filter, int delta) {
        std::lock_guard<std::mutex> guard(lock);
        auto found = byKey.find(key);
        if (found == byKey.end()) {
            if (delta <= 0) return;
            std::shared_ptr<ShareGroupEntry> entry(new ShareGroupEntry());
            entry->key = key;
            entry->filter = filter;
            entry->members.reset(new std::atomic<int32_t>[shards]);
            for (size_t index = 0; index < shards; index++) entry->members[index].store(0);
            found = byKey.insert(std::make_pair(key, entry)).first;
            entry->members[shard].fetch_add(delta, std::memory_order_release);
            republish();
            return;
        }
        // Release: the SUBACK goes out after this, so a message published by
        // somebody who saw that SUBACK is decided with this member counted.
        found->second->members[shard].fetch_add(delta, std::memory_order_release);
        int64_t total = 0;
        for (size_t index = 0; index < shards; index++) {
            total += found->second->members[index].load(std::memory_order_relaxed);
        }
        if (total <= 0) {
            byKey.erase(found);
            republish();
        }
    }
};

// What one shard says to another.
struct Envelope {
    enum Kind : uint8_t {
        Forward,     // route this message to your sessions; conclude if deferral != 0
        Conclude,    // your forwarded message's outcome on my shard
        HandOff,     // a connection whose session you own, with its bytes so far
        Release,     // you lent me this transport; it is finished
    };
    Kind kind = Forward;
    uint32_t from = 0;
    uint64_t deferral = 0;
    size_t matched = 0;
    size_t dropped = 0;
    SharedMessage* message = nullptr;
    MqttTransport* transport = nullptr;
    MqttListener* listener = nullptr;
    std::vector<uint8_t>* bytes = nullptr;
    // Forward: the shared groups (name, NUL, filter) the receiver delivers
    // this message to. Owned by the envelope; null for none.
    std::vector<std::string>* groups = nullptr;
};

// The "listener" an adopted connection points back to. A connection handed
// from shard A to shard B still belongs to A's listener pool, and only A's
// thread may touch that pool - so when B's broker finishes with it and calls
// release(), this posts the transport home rather than releasing it here.
class RemoteRelease : public MqttListener {
public:
    RemoteRelease(ShardedBroker::Shard* holder, uint32_t origin, MqttListener* listener)
        : _holder(holder), _origin(origin), _listener(listener) {}
    bool begin() override { return true; }
    void end() override {}
    MqttTransport* accept() override { return nullptr; }
    void release(MqttTransport* transport) override;
    bool isListening() const override { return false; }
    // What the listener it stands for is: its pool, if it counts its own, and
    // whether it is TLS. Both fixed when that listener was made.
    MqttConnectionPool* connectionPool() const override { return _listener->connectionPool(); }
    bool isSecure() const override { return _listener->isSecure(); }
    const char* onlyLogin() const override { return _listener->onlyLogin(); }
    MqttListener* listener() const { return _listener; }

private:
    ShardedBroker::Shard* _holder;
    uint32_t _origin;
    MqttListener* _listener;
};

// One shard's socket for the server's own connections to itself
// (ShardedBrokerConfig::internalLogin): loopback, an ephemeral port, that login
// only. Counted as every plain connection is.
class InternalListener : public MqttTcpListener {
public:
    std::string login;
    const char* onlyLogin() const override { return login.c_str(); }
};

// One shard's socket for a named listener: TLS, counted in the listener's own
// pool, shared with the same listener on every other shard.
class NamedTlsListener;
#if MQTT_TLS_SOCKETS
class NamedTlsListener : public MqttTlsListener {
public:
    NamedTlsListener(MqttConnectionPool* pool, const std::atomic<bool>* running)
        : _pool(pool), _running(running) {}
    MqttConnectionPool* connectionPool() const override { return _pool; }
    // False once the listener is turned off: a connection it lent that is
    // still on its way to its owning shard is not taken in.
    bool running() const { return _running->load(std::memory_order_acquire); }
    // proxies[holder]: where a connection this listener lent to shard
    // `holder` is released. Made with the listener, so a shard that has not
    // yet taken the change that started it can still adopt one.
    std::vector<std::unique_ptr<RemoteRelease>> proxies;

private:
    MqttConnectionPool* _pool;
    const std::atomic<bool>* _running;
};
#endif

struct ShardedBroker::Named {
    std::string name;
    MqttConnectionPool pool;           // pool.name is name's text
    std::atomic<bool> running{true};
    uint16_t port = 0;
    ShardedTlsConfig tls;              // as served
    size_t maxConnections = 0;
#if MQTT_TLS_SOCKETS
    std::vector<std::unique_ptr<NamedTlsListener>> listeners;   // one per shard
#endif
};

struct ShardedBroker::Shard {
    ShardedBroker* server = nullptr;
    uint32_t index = 0;
    MqttBrokerConfig config;
    char prefix[24] = {0};
    MqttBroker broker;
    MqttTcpListener listener;
#if MQTT_TLS_SOCKETS
    MqttTlsListener tlsListener;
#endif
    InternalListener internal;         // ShardedBrokerConfig::internalLogin
    MqttPollSet readiness;
    WakeSignal wake;
    // Waiting, or about to (run()): only then is it signalled (flushWakes()).
    std::atomic<bool> sleeping{false};
    bool sleptLastPass = true;               // its signal was given: read it (drain())
    std::thread thread;

    // A TLS context waiting to be swapped in (ShardedBroker::replaceTls), and
    // whether there is one - so the loop's check is one atomic load.
    std::mutex tlsSwapLock;
    void* tlsPending = nullptr;
    std::atomic<bool> tlsSwap{false};
    void takeTlsContext() {
        if (!tlsSwap.load(std::memory_order_acquire)) return;
        void* context = nullptr;
        {
            std::lock_guard<std::mutex> guard(tlsSwapLock);
            context = tlsPending;
            tlsPending = nullptr;
            tlsSwap.store(false, std::memory_order_release);
        }
#if MQTT_TLS_SOCKETS
        if (context != nullptr) tlsListener.useContext(context);
#else
        (void)context;   // a build without a TLS engine has no listener to give it to
#endif
    }

    // Changes to its listeners and limits (ShardedBroker::changeListeners),
    // made on its own thread between two passes of its loop, in order. A
    // socket is -1 for none: the listener is off, or this shard does not
    // listen.
    struct Change {
        bool plain = false, plainOff = false;
        int plainSocket = -1;
        uint16_t plainPort = 0;
        bool tls = false, tlsOff = false;
        int tlsSocket = -1;
        uint16_t tlsPort = 0;
        size_t maxConnections = 0;
        uint32_t maxPacket = 0;
        bool setQueue = false;              // all three, each shard's share of the total
        size_t queue = 0, queueBytes = 0, queueBytesTotal = 0;
        // Named listeners: started, moved, given new material or a larger
        // pool, or turned off.
        struct NamedStep {
            ShardedBroker::Named* named = nullptr;
            NamedTlsListener* listener = nullptr;   // this shard's
            bool place = false;                     // listen on `socket` (-1: this shard does not)
            int socket = -1;
            uint16_t port = 0;
            void* context = nullptr;                // new material, or null
            size_t pool = 0;                        // its transports, at least
            bool off = false;
        };
        std::vector<NamedStep> named;
    };
    std::mutex changeLock;
    std::deque<Change> changes;
    std::atomic<bool> changed{false};
    void takeChanges();
    // Every listener a connection on this shard may have been lent by: its
    // own, and each other shard's, through the proxy it is released to.
    std::vector<const MqttListener*> lenders(bool tls) const;
    // ...and for a named listener.
    std::vector<const MqttListener*> namedLenders(const ShardedBroker::Named& named) const;
    // The named listeners this shard listens on now.
    std::vector<NamedTlsListener*> named;

    // inbox[from]: the ring shard `from` writes and this shard reads.
    std::vector<std::unique_ptr<SpscRing<Envelope>>> inbox;
    // proxies[origin]: where this shard's adopted connections are released,
    // one for each listener on shard `origin` - a transport goes back to the
    // pool it came from.
    std::vector<std::vector<std::unique_ptr<RemoteRelease>>> proxies;
    RemoteRelease* proxyFor(uint32_t origin, MqttListener* listener) const {
        for (const std::unique_ptr<RemoteRelease>& proxy : proxies[origin]) {
            if (proxy->listener() == listener) return proxy.get();
        }
        return nullptr;
    }
    void endListeners() {
        listener.end();
        internal.end();
#if MQTT_TLS_SOCKETS
        tlsListener.end();
        for (NamedTlsListener* listening : named) listening->end();
#endif
    }
    std::vector<uint8_t> wakePending;
    // Envelopes this shard could not post because the ring was full and that
    // must not be lost - conclusions, hand-offs and releases. Retried every
    // pass. A forwarded MESSAGE is never parked here: a full ring is reported
    // as that shard refusing it.
    std::deque<std::pair<uint32_t, Envelope>> overflow;
    // WAITING IS NOT WORK. The loop waits 0 ms while there is work, and both
    // of these used to count as work while nothing could move: a forwarded
    // message held in the inbox for a subscriber that is behind, and one in
    // `overflow` for a ring that is full. A shard spun for as long as a
    // subscriber stayed behind. Each is retried at the loop's own pace
    // (20 ms) or sooner when something wakes it.
    bool inboxWaiting = false;      // the last drain left only what has to wait
    bool overflowMoved = false;     // retryOverflow() got something out this pass
    // Where the next drain starts: always inbox 0 let one busy sender use the
    // whole budget, and the others' rings filled and held their publishers.
    size_t drainFrom = 0;
    // Reports to a publishing shard that wait for this shard's extension -
    // a session store committing what the message queued - in the order they
    // were made, with the hold each waits for.
    struct Held {
        uint32_t to;
        Envelope reply;
        uint64_t hold;
    };
    // Not work of the shard's own: the extension's wait handle wakes the
    // shard when a hold is released.
    std::deque<Held> held;
    void releaseHeld(bool all);

    std::atomic<uint64_t> mailboxFull{0};
    std::atomic<uint64_t> skipped{0};       // messages not sent because nobody there could want them

    // INTEREST: per routing key, how many subscriptions this shard holds
    // under it. Written only by this shard (as its sessions subscribe and
    // unsubscribe) and read by every other shard deciding where to send.
    std::unique_ptr<std::atomic<int32_t>[]> interest;
    static void onRouteKey(void* context, uint32_t key, int delta) {
        Shard& shard = *static_cast<Shard*>(context);
        // Release: the SUBACK goes out after this, so a publisher who acts on
        // that SUBACK reaches a shard that already shows the interest.
        shard.interest[key & (kInterestSlots - 1)].fetch_add(delta, std::memory_order_release);
    }
    bool mightWant(const std::vector<uint32_t>& keys) const {
        for (uint32_t key : keys) {
            if (interest[key & (kInterestSlots - 1)].load(std::memory_order_acquire) > 0) return true;
        }
        return false;
    }
    std::vector<uint32_t> topicKeys;        // scratch for onEgress

    // SHARED GROUPS. `decisions` holds, for the message being published
    // here, which shard delivers each group: made when route() first asks
    // the gate, completed in onEgress for groups with no member here, and
    // cleared there. While a forwarded message is routed, `forwarded` is the
    // list of groups it was sent here for, and the gate answers from it.
    struct ShareDecision {
        const ShareGroupEntry* group;
        uint32_t shard;
    };
    std::vector<ShareDecision> decisions;
    std::shared_ptr<const ShareSnapshot> shares;
    uint64_t sharesVersion = UINT64_MAX;
    bool forwarding = false;
    const std::vector<std::string>* forwarded = nullptr;
    std::vector<int32_t> memberScratch;

    void refreshShares() {
        const uint64_t version = server->_shares->version.load(std::memory_order_acquire);
        if (version == sharesVersion) return;
        shares = server->_shares->current();
        sharesVersion = version;
    }

    // Which shard delivers this group's copy: the next member in a rotation
    // over every member on every shard. kNoShard if it has none left.
    static const uint32_t kNoShard = 0xFFFFFFFFu;
    uint32_t choose(ShareGroupEntry& group) {
        const size_t shards = server->_shards.size();
        memberScratch.resize(shards);
        uint64_t total = 0;
        for (size_t at = 0; at < shards; at++) {
            const int32_t count = group.members[at].load(std::memory_order_acquire);
            memberScratch[at] = count > 0 ? count : 0;
            total += (uint64_t)memberScratch[at];
        }
        if (total == 0) return kNoShard;
        uint64_t turn = group.cursor.fetch_add(1, std::memory_order_relaxed) % total;
        for (size_t at = 0; at < shards; at++) {
            if (turn < (uint64_t)memberScratch[at]) return (uint32_t)at;
            turn -= (uint64_t)memberScratch[at];
        }
        return kNoShard;
    }

    const ShareDecision* decided(const ShareGroupEntry* group) const {
        for (const ShareDecision& decision : decisions) {
            if (decision.group == group) return &decision;
        }
        return nullptr;
    }

    static void onShareMember(void* context, const std::string& name,
                              const std::string& filter, int delta);
    static bool onShareGate(void* context, const MqttSpan& name, const MqttSpan& filter);
    mutable std::mutex statusLock;
    MqttBrokerStatus snapshot;
    size_t connections = 0;
    mq_time_t snapshotAt = 0;

    // --- Posting ---

    bool post(uint32_t to, const Envelope& envelope) {
        Shard& target = *server->_shards[to];
        // COUNTED BEFORE IT IS VISIBLE. Counting after the push left a window
        // in which the envelope sat in a ring while the count read zero - and
        // a shard shutting down that saw zero would leave, with a transport
        // in its inbox that nobody would ever release.
        server->_inFlight.fetch_add(1, std::memory_order_acq_rel);
        if (!target.inbox[index]->push(envelope)) {
            server->_inFlight.fetch_sub(1, std::memory_order_acq_rel);
            return false;
        }
        wakePending[to] = 1;
        return true;
    }

    // For envelopes that must arrive: parked and retried if the ring is full.
    void postReliably(uint32_t to, const Envelope& envelope) {
        if (!overflow.empty() || !post(to, envelope)) {
            overflow.push_back(std::make_pair(to, envelope));
        }
    }

    void retryOverflow() {
        while (!overflow.empty()) {
            if (!post(overflow.front().first, overflow.front().second)) return;
            overflow.pop_front();
            overflowMoved = true;
        }
    }

    // One eventfd write per destination per pass, however many envelopes
    // went to it - a write per message would be a system call per message
    // per shard.
    // ...and only to a shard that is going to sleep, or asleep (`sleeping`,
    // set just before it waits): one in its pass reads its inbox at the next
    // pass anyway. A signal to every destination every pass was two
    // eventfd writes for every message a busy server took in. The fence
    // pairs with run()'s, so either this sees `sleeping`, or that shard
    // sees what was posted before it sleeps.
    void flushWakes() {
        bool any = false;
        for (size_t to = 0; to < wakePending.size(); to++) any = any || wakePending[to];
        if (!any) return;
        std::atomic_thread_fence(std::memory_order_seq_cst);
        for (size_t to = 0; to < wakePending.size(); to++) {
            if (!wakePending[to]) continue;
            wakePending[to] = 0;
            Shard& target = *server->_shards[to];
            if (target.sleeping.load(std::memory_order_relaxed)) target.wake.signal();
        }
    }

    bool inboxEmpty() const {
        for (size_t from = 0; from < inbox.size(); from++) {
            if (from != index && !inbox[from]->empty()) return false;
        }
        return true;
    }

    // --- The broker's hooks ---

    static uint32_t onEgress(void* context, const MqttBrokerRouted& routed, uint64_t deferral);
    uint32_t forwardToShards(const MqttBrokerRouted& routed, uint64_t deferral);
    static int onPlace(void* context, const MqttSpan& clientId);
    static void onHandOff(void* context, int target, MqttTransport& transport,
                          MqttListener* origin, const uint8_t* bytes, size_t length);

    void drain(bool stopping);
    void refreshSnapshot(mq_time_t now);
};

void RemoteRelease::release(MqttTransport* transport) {
    Envelope envelope;
    envelope.kind = Envelope::Release;
    envelope.from = _holder->index;
    envelope.transport = transport;
    envelope.listener = _listener;
    _holder->postReliably(_origin, envelope);
}

// =============================================================================
// PLACEMENT
// =============================================================================

uint32_t ShardedBroker::ownerOf(const uint8_t* identifier, size_t length, size_t shards) {
    if (shards <= 1) return 0;
    // An identifier THIS server assigned names its shard: "auto-s<k>-...";
    // so does a shard-local session's, "local-s<k>-..." (its own connection
    // to itself, one on every shard: MqttBrokerConfig::shardLocalLogins).
    for (const char* named : {"auto-s", "local-s"}) {
        const size_t prefix = std::strlen(named);
        if (length <= prefix || std::memcmp(identifier, named, prefix) != 0) continue;
        uint32_t shard = 0;
        size_t at = prefix;
        while (at < length && identifier[at] >= '0' && identifier[at] <= '9' && shard < 1000000) {
            shard = shard * 10 + (uint32_t)(identifier[at] - '0');
            at++;
        }
        if (at > prefix && at < length && identifier[at] == '-' && shard < shards) return shard;
    }
    uint32_t hash = 2166136261u;      // FNV-1a
    for (size_t at = 0; at < length; at++) {
        hash ^= identifier[at];
        hash *= 16777619u;
    }
    return hash % (uint32_t)shards;
}

int ShardedBroker::Shard::onPlace(void* context, const MqttSpan& clientId) {
    Shard& shard = *static_cast<Shard*>(context);
    // An empty identifier is assigned here, with this shard's prefix, so it is
    // this shard's by construction.
    if (clientId.length == 0) return -1;
    const uint32_t owner = ownerOf(clientId.data, clientId.length, shard.server->_shards.size());
    return owner == shard.index ? -1 : (int)owner;
}

void ShardedBroker::Shard::onHandOff(void* context, int target, MqttTransport& transport,
                                     MqttListener* origin, const uint8_t* bytes,
                                     size_t length) {
    Shard& shard = *static_cast<Shard*>(context);
    Envelope envelope;
    envelope.kind = Envelope::HandOff;
    envelope.from = shard.index;
    envelope.transport = &transport;
    envelope.listener = origin;
    envelope.bytes = new std::vector<uint8_t>(bytes, bytes + length);
    shard.postReliably((uint32_t)target, envelope);
}

// =============================================================================
// SHARED GROUPS ACROSS SHARDS
// =============================================================================

void ShardedBroker::Shard::onShareMember(void* context, const std::string& name,
                                         const std::string& filter, int delta) {
    Shard& shard = *static_cast<Shard*>(context);
    const std::string key = shareKey((const uint8_t*)name.data(), name.size(),
                                     (const uint8_t*)filter.data(), filter.size());
    shard.server->_shares->member(shard.index, key, filter, delta);
}

bool ShardedBroker::Shard::onShareGate(void* context, const MqttSpan& name,
                                       const MqttSpan& filter) {
    Shard& shard = *static_cast<Shard*>(context);
    const std::string key = shareKey(name.data, name.length, filter.data, filter.length);

    // A forwarded message: delivered here only if the publishing shard said so.
    if (shard.forwarding) {
        if (shard.forwarded == nullptr) return false;
        for (const std::string& group : *shard.forwarded) {
            if (group == key) return true;
        }
        return false;
    }

    // Published here: decide now, for the whole server, and remember it so
    // onEgress sends the same answer everywhere else.
    shard.refreshShares();
    const ShareGroupEntry* group = nullptr;
    if (shard.shares) {
        auto found = shard.shares->byKey.find(key);
        if (found != shard.shares->byKey.end()) group = found->second;
    }
    // Not registered: only possible in the instant a group is forming. The
    // member is here, so this shard delivers - and nobody else can, because
    // no other shard can decide a group it has not seen.
    if (group == nullptr) return true;
    if (const ShareDecision* decision = shard.decided(group)) {
        return decision->shard == shard.index;
    }
    uint32_t chosen = shard.choose(*const_cast<ShareGroupEntry*>(group));
    if (chosen == kNoShard) chosen = shard.index;
    shard.decisions.push_back(ShareDecision{group, chosen});
    return chosen == shard.index;
}

// =============================================================================
// ROUTING ACROSS SHARDS
// =============================================================================

// Every message that originated on this shard: to the other shards that might
// want it, then to the extension. Both kinds of party conclude the same
// deferral, and the acknowledgement waits for all of them.
uint32_t ShardedBroker::Shard::onEgress(void* context, const MqttBrokerRouted& routed,
                                        uint64_t deferral) {
    Shard& shard = *static_cast<Shard*>(context);
    uint32_t parties = shard.forwardToShards(routed, deferral);
    if (ShardExtension* extension = shard.server->_extension) {
        parties += extension->offer(shard.index, shard.broker, routed, deferral);
    }
    return parties;
}

uint32_t ShardedBroker::Shard::forwardToShards(const MqttBrokerRouted& routed, uint64_t deferral) {
    Shard& shard = *this;
    const size_t shards = shard.server->_shards.size();
    if (shards <= 1) return 0;

    // WHO MIGHT WANT IT. A shard none of whose subscriptions is filed under
    // any of this topic's keys cannot have a matching one (the keys are the
    // routing index's own, which only ever over-approximate), so it is not
    // sent the message and is not waited for. A RETAINED message goes to
    // every shard regardless: a subscriber that has not arrived yet will
    // want it from whichever shard it lands on.
    shard.topicKeys.clear();
    MqttRouteIndex::forEachTopicKey(routed.topic, [](void* context, uint32_t key) {
        static_cast<std::vector<uint32_t>*>(context)->push_back(key);
    }, &shard.topicKeys);

    // SHARED GROUPS: every group on the server whose filter matches, decided
    // now if route() did not already (it asks only about groups with a
    // member here), and each shard told which groups it delivers.
    std::vector<std::vector<std::string>*> groupsFor(shards, nullptr);
    shard.refreshShares();
    if (shard.shares && !shard.shares->groups.empty()) {
        for (const std::shared_ptr<ShareGroupEntry>& group : shard.shares->groups) {
            const ShareDecision* decision = shard.decided(group.get());
            uint32_t chosen;
            if (decision != nullptr) {
                chosen = decision->shard;
            } else {
                MqttSpan filter;
                filter.data = (const uint8_t*)group->filter.data();
                filter.length = (uint32_t)group->filter.size();
                if (!mq_topicMatches(filter, routed.topic)) continue;
                chosen = shard.choose(*group);
            }
            if (chosen == kNoShard || chosen == shard.index) continue;
            if (groupsFor[chosen] == nullptr) groupsFor[chosen] = new std::vector<std::string>();
            groupsFor[chosen]->push_back(group->key);
        }
    }
    shard.decisions.clear();

    std::vector<uint32_t> targets;
    targets.reserve(shards);
    for (uint32_t to = 0; to < shards; to++) {
        if (to == shard.index) continue;
        // A followed message goes everywhere: each shard says how many of its
        // subscribers there are, even none, so its publisher knows when it
        // has heard from them all.
        if (routed.retain || routed.confirm != 0 || groupsFor[to] != nullptr ||
            shard.server->_shards[to]->mightWant(shard.topicKeys)) {
            targets.push_back(to);
        } else {
            shard.skipped.fetch_add(1, std::memory_order_relaxed);
        }
    }
    if (targets.empty()) return 0;

    // ONE copy for every shard it goes to, built here, freed by the last reader.
    SharedMessage* message = new SharedMessage();
    message->topic.assign((const char*)routed.topic.data, routed.topic.length);
    if (routed.payload.length > 0) {
        message->payload.assign(routed.payload.data, routed.payload.data + routed.payload.length);
    }
    message->qos = routed.qos;
    message->retain = routed.retain;
    message->confirm = routed.confirm;
    if (routed.properties != nullptr) message->properties.copyForForwarding(*routed.properties);
    message->refs.store((uint32_t)targets.size(), std::memory_order_relaxed);

    uint32_t parties = 0;
    for (uint32_t to : targets) {
        Envelope envelope;
        envelope.kind = Envelope::Forward;
        envelope.from = shard.index;
        envelope.deferral = deferral;
        envelope.message = message;
        envelope.groups = groupsFor[to];
        parties++;
        if (shard.overflow.empty() && shard.post(to, envelope)) continue;
        // THE RING IS FULL: the message waits, in order, behind anything
        // already waiting, and this shard reads no more PUBLISHes until it has
        // gone (run(): pauseIngress) - so the publisher is slowed by TCP, as a
        // broker under load should slow it. It was dropped here, and a QoS 1
        // publisher told 0x97, or a QoS 0 one nothing at all. Counted still.
        shard.mailboxFull.fetch_add(1, std::memory_order_relaxed);
        shard.overflow.push_back(std::make_pair(to, envelope));
        shard.broker.pauseIngress(true);
    }
    return deferral != 0 ? parties : 0;
}

void ShardedBroker::Shard::drain(bool stopping) {
    // Read only when the readiness set said it was signalled (run()), not
    // every pass - a failed read() 20,000 times a second, otherwise.
    if (stopping || sleptLastPass) wake.drain();
    sleptLastPass = false;
    retryOverflow();

    size_t handled = 0;
    const size_t inboxes = inbox.size();
    const size_t first = inboxes != 0 ? drainFrom++ % inboxes : 0;
    for (size_t step = 0; step < inboxes && handled < kDrainBudget; step++) {
        const size_t from = (first + step) % inboxes;
        if (from == index) continue;
        Envelope envelope;
        for (;;) {
            if (handled >= kDrainBudget) break;
            // BACKPRESSURE: a forwarded message a subscriber here that is
            // behind would have to drop stays in the ring until it has room;
            // a full ring holds its publisher back (forwardToShards()).
            if (!stopping && broker.congestedSessions() != 0) {
                const Envelope* next = inbox[from]->peek();
                if (next != nullptr && next->kind == Envelope::Forward &&
                    !broker.roomFor(spanOf(next->message->topic))) {
                    break;
                }
            }
            if (!inbox[from]->pop(envelope)) break;
            handled++;
            switch (envelope.kind) {
            case Envelope::Forward: {
                SharedMessage* message = envelope.message;
                if (!stopping) {
                    MqttProperties properties;
                    message->properties.describeTo(properties);
                    MqttBrokerRouted routed;
                    routed.topic = spanOf(message->topic);
                    routed.payload = spanOf(message->payload);
                    routed.qos = message->qos;
                    routed.retain = message->retain;
                    routed.properties = &properties;
                    routed.confirm = message->confirm;
                    size_t dropped = 0;
                    forwarding = true;
                    forwarded = envelope.groups;
                    const size_t matched = broker.publishForwarded(routed, &dropped);
                    forwarding = false;
                    forwarded = nullptr;
                    if (envelope.deferral != 0) {
                        Envelope reply;
                        reply.kind = Envelope::Conclude;
                        reply.from = index;
                        reply.deferral = envelope.deferral;
                        reply.matched = matched;
                        reply.dropped = dropped;
                        // Reported once what it changed here is kept, so the
                        // publisher's PUBACK is a promise every shard made.
                        const uint64_t hold =
                            server->_extension ? server->_extension->forwardedHold(index) : 0;
                        if (hold == 0 && held.empty()) {
                            postReliably(envelope.from, reply);
                        } else {
                            // In order: a report behind a held one waits too.
                            held.push_back(Held{envelope.from, reply, hold});
                        }
                    }
                }
                delete envelope.groups;
                unref(message);
                break;
            }
            case Envelope::Conclude:
                if (!stopping) {
                    broker.concludeDeferred(envelope.deferral, envelope.matched,
                                            envelope.dropped);
                }
                break;
            case Envelope::HandOff: {
                bool adopted = false;
                RemoteRelease* proxy = proxyFor(envelope.from, envelope.listener);
                bool running = true;
#if MQTT_TLS_SOCKETS
                // A named listener's: its own proxies, made with it. Only a
                // named listener counts in a pool of its own.
                MqttConnectionPool* const pool =
                    envelope.listener != nullptr ? envelope.listener->connectionPool() : nullptr;
                if (proxy == nullptr && pool != nullptr) {
                    NamedTlsListener* const lender = static_cast<NamedTlsListener*>(envelope.listener);
                    if (index < lender->proxies.size()) proxy = lender->proxies[index].get();
                    running = lender->running();
                }
#endif
                if (!stopping && proxy != nullptr && running) {
                    const std::vector<uint8_t>& bytes = *envelope.bytes;
                    adopted = broker.adopt(*envelope.transport, proxy,
                                           bytes.empty() ? nullptr : bytes.data(),
                                           bytes.size());
                }
                delete envelope.bytes;
#if MQTT_TLS_SOCKETS
                // Counted in its pool when it was accepted; it ends here.
                if (!adopted && pool != nullptr) pool->give();
#endif
                // Its place in the server's count, kept across the hand-off, goes now.
                if (!adopted && (envelope.listener == nullptr || envelope.listener->connectionPool() == nullptr)) {
                    server->_liveTotal.fetch_sub(1, std::memory_order_relaxed);
                }
                if (!adopted) {
                    // Nowhere to put it (a full shard, or shutting down): it goes
                    // home and is closed there, by the only thread that may.
                    Envelope home;
                    home.kind = Envelope::Release;
                    home.from = index;
                    home.transport = envelope.transport;
                    home.listener = envelope.listener;
                    postReliably(envelope.from, home);
                }
                break;
            }
            case Envelope::Release:
                if (envelope.listener != nullptr) envelope.listener->release(envelope.transport);
                break;
            }
            server->_inFlight.fetch_sub(1, std::memory_order_acq_rel);
        }
    }
    // Under its budget, everything that could be taken was: what is left
    // waits for a subscriber to catch up (roomFor), or arrived since - and
    // that rang the eventfd.
    inboxWaiting = handled < kDrainBudget;
}

void ShardedBroker::Shard::releaseHeld(bool all) {
    while (!held.empty()) {
        const Held& front = held.front();
        if (!all && front.hold != 0 && server->_extension &&
            !server->_extension->forwardedSettled(index, front.hold)) {
            break;
        }
        postReliably(front.to, front.reply);
        held.pop_front();
    }
}

void ShardedBroker::Shard::refreshSnapshot(mq_time_t now) {
    if (snapshotAt != 0 && mq_elapsed(snapshotAt, now) < 100) return;
    snapshotAt = now;
    std::lock_guard<std::mutex> guard(statusLock);
    snapshot = broker.status();
    connections = snapshot.connections;
}

// =============================================================================
// THE SHARD THREAD
// =============================================================================

void ShardedBroker::run(Shard& shard) {
#if defined(__linux__)
    if (_shards.size() > 0 && shard.server != nullptr) {
        // Named, so a profiler or top -H can tell the shards apart.
        char name[16];
        std::snprintf(name, sizeof name, "mqtt-shard-%u", shard.index);
        pthread_setname_np(pthread_self(), name);
    }
#elif defined(__APPLE__)
    {
        char name[32];
        std::snprintf(name, sizeof name, "mqtt-shard-%u", shard.index);
        pthread_setname_np(name);   // macOS names only the calling thread
    }
#endif

    while (!_stopping.load(std::memory_order_acquire)) {
        // Before accepting anything this pass, so a connection that arrives
        // after replaceTls() returned is served the new certificate.
        shard.takeTlsContext();
        shard.takeChanges();
        shard.overflowMoved = false;
        // Held back while a forwarded message waits for room in a ring.
        shard.retryOverflow();
        shard.broker.pauseIngress(!shard.overflow.empty());
        shard.broker.poll();
        shard.drain(false);
        if (_extension) _extension->service(shard.index, shard.broker);
        shard.releaseHeld(false);
        shard.flushWakes();
        shard.refreshSnapshot(mq_millis());
        // The daemon may sleep - poll() never does - but not while there is
        // work no socket will announce: the broker's own, or an inbox with
        // something in it (the eventfd also wakes the wait, for envelopes
        // that arrive during it).
        const bool busy = shard.broker.hasPendingWork() ||
                          (!shard.inboxEmpty() && !shard.inboxWaiting) ||
                          (!shard.overflow.empty() && shard.overflowMoved) ||
                          (_extension && _extension->hasPendingWork(shard.index));
        if (busy) {
            shard.readiness.wait(0);
        } else {
            // About to sleep: said first, then the inbox looked at again - a
            // message posted after that look sees `sleeping` and signals.
            shard.sleeping.store(true, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (shard.inboxEmpty() || shard.inboxWaiting) shard.readiness.wait(20);
            shard.sleeping.store(false, std::memory_order_relaxed);
            // BATCHED: woken from idle by a message, it waits batchMicros
            // before it works, so the pass takes what arrived meanwhile too -
            // a pass, its system calls and its writes to each subscriber for
            // several messages instead of one. Measured (1,000 publishers, 4
            // subscribers, 20,000 messages a second in): 200 us halved the CPU
            // (101 % to 48 %) for a median of 0.6 ms; at five
            // times that, 218 % to 126 % with none dropped. 0: every message
            // the moment it arrives.
            if (_batchMicros > 0 && shard.readiness.readyCount() > 0) {
                std::this_thread::sleep_for(std::chrono::microseconds(_batchMicros));
            }
        }
        // Its signal is read when the set says it was given (level-triggered:
        // one not read now is said again at the next wait).
        for (size_t i = 0; i < shard.readiness.readyCount(); i++) {
            if (shard.readiness.readyToken(i) == kWakeToken) shard.sleptLastPass = true;
        }
    }

    // SHUTTING DOWN, in an order that loses nothing. Stop accepting; end the
    // broker, which tells every client 0x8B and releases every transport -
    // adopted ones by posting them home. Then keep handing envelopes on until
    // every shard has ended and nothing is in flight anywhere, so every
    // transport is released by the shard whose listener lent it.
    // The extension first, while clients are still connected: a held PUBACK
    // that its party can still conclude goes out rather than being lost.
    if (_extension) _extension->stop(shard.index, shard.broker);
    shard.releaseHeld(true);
    shard.endListeners();
    shard.broker.end();
    shard.flushWakes();
    _ended.fetch_add(1, std::memory_order_acq_rel);
    for (;;) {
        shard.drain(true);
        shard.releaseHeld(true);
        shard.flushWakes();
        if (_ended.load(std::memory_order_acquire) == _shards.size() &&
            _inFlight.load(std::memory_order_acquire) == 0 && shard.overflow.empty()) {
            break;
        }
        shard.readiness.wait(5);
    }
    {
        std::lock_guard<std::mutex> guard(shard.statusLock);
        shard.snapshot = shard.broker.status();
        shard.connections = 0;
    }
}

// One bucket every shard draws from: `perSecond` tokens a second, holding a
// second's worth, so a storm starts at once and then goes at the rate.
struct ShardedBroker::ConnectRate : MqttAcceptLimit {
    std::mutex lock;
    std::atomic<uint32_t> perSecond{0};
    double tokens = 0;
    std::chrono::steady_clock::time_point at = std::chrono::steady_clock::now();
    // In progress (ShardedBrokerConfig::maxConnecting): counted whatever the
    // cap, so a cap set or lifted while connections are in progress stays
    // true; held: times one waited for room.
    std::atomic<uint32_t> most{0};
    std::atomic<uint32_t> connecting{0};
    std::atomic<uint64_t> held{0};

    void set(uint32_t rate) {
        std::lock_guard<std::mutex> guard(lock);
        perSecond = rate;
        tokens = rate;
        at = std::chrono::steady_clock::now();
    }
    bool take(mq_time_t& retryInMs) override {
        const uint32_t cap = most.load(std::memory_order_relaxed);
        uint32_t now = connecting.load(std::memory_order_relaxed);
        do {
            if (cap != 0 && now >= cap) {
                // As soon as one is answered: a TLS handshake or a CONNECT is
                // a millisecond or so.
                retryInMs = 2;
                held.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
        } while (!connecting.compare_exchange_weak(now, now + 1, std::memory_order_relaxed));
        if (!takeRate(retryInMs)) {
            connecting.fetch_sub(1, std::memory_order_relaxed);
            return false;
        }
        return true;
    }
    void admitted() override {
        uint32_t now = connecting.load(std::memory_order_relaxed);
        while (now != 0 && !connecting.compare_exchange_weak(now, now - 1, std::memory_order_relaxed)) {}
    }
    bool takeRate(mq_time_t& retryInMs) {
        if (perSecond.load(std::memory_order_relaxed) == 0) return true;
        std::lock_guard<std::mutex> guard(lock);
        const double rate = perSecond.load(std::memory_order_relaxed);
        if (rate == 0) return true;
        const std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now();
        tokens = std::min(rate, tokens + std::chrono::duration<double>(now - at).count() * rate);
        at = now;
        if (tokens >= 1) {
            tokens -= 1;
            return true;
        }
        retryInMs = (mq_time_t)std::ceil((1 - tokens) * 1000.0 / rate);
        return false;
    }
    void giveBack() override {
        admitted();
        std::lock_guard<std::mutex> guard(lock);
        const double rate = perSecond.load(std::memory_order_relaxed);
        if (rate != 0) tokens = std::min(rate, tokens + 1);
    }
};

ShardedBroker::ShardedBroker() : _connectRate(new ConnectRate()) {}

uint32_t ShardedBroker::connectRate() const { return _connectRate->perSecond.load(); }
uint32_t ShardedBroker::maxConnecting() const { return _connectRate->most.load(); }
uint32_t ShardedBroker::connectingNow() const { return _connectRate->connecting.load(); }
uint64_t ShardedBroker::connectsHeld() const { return _connectRate->held.load(); }

ShardedBroker::~ShardedBroker() { stop(); }

// --- Named listeners ----------------------------------------------------------

namespace {

bool validListenerName(const std::string& name) {
    if (name.empty() || name.size() > 32) return false;
    for (char c : name) {
        if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-')) return false;
    }
    return true;
}

bool hasMaterial(const ShardedTlsConfig& tls) {
    return !tls.certificatePem.empty() || !tls.certificateFile.empty();
}

}  // namespace

// A named listener and its socket on every shard, made on the caller's thread
// before any shard hears of it: its pool, its listeners (each sized for its
// share, growing past it when the kernel hands it more), and the proxies a
// shard releases the connections it lends through.
static ShardedBroker::Named* makeNamed(const ShardedNamedListener& wanted,
                                      const std::vector<std::unique_ptr<ShardedBroker::Shard>>& shards) {
    ShardedBroker::Named* named = new ShardedBroker::Named();
    named->name = wanted.name;
    named->pool.name = named->name.c_str();
    named->pool.limit.store(wanted.maxConnections, std::memory_order_release);
    named->maxConnections = wanted.maxConnections;
#if MQTT_TLS_SOCKETS
    for (size_t i = 0; i < shards.size(); i++) {
        named->listeners.push_back(std::unique_ptr<NamedTlsListener>(new NamedTlsListener(&named->pool, &named->running)));
        named->listeners.back()->configure("", 0, ShardedBroker::perShard(wanted.maxConnections, shards.size()));
    }
    for (size_t origin = 0; origin < shards.size(); origin++) {
        for (size_t holder = 0; holder < shards.size(); holder++) {
            named->listeners[origin]->proxies.push_back(std::unique_ptr<RemoteRelease>(
                new RemoteRelease(shards[holder].get(), (uint32_t)origin, named->listeners[origin].get())));
        }
    }
#else
    (void)shards;
#endif
    return named;
}

bool ShardedBroker::start(const ShardedBrokerConfig& config) {
    _batchMicros = config.batchMicros;
    if (_running) return false;
    _connectRate->set(config.connectRate);
    _connectRate->most = config.maxConnecting;
    size_t count = config.shards;
    if (count == 0) count = server_os::usableCpus();

    _shards.clear();
    _named.clear();
    _namedLive.clear();
    _listenerRoom = config.listenerRoom;
    _extension = config.extension;
    if (_extension != nullptr) {
        std::string why;
        if (!_extension->begin(count, why)) {
            _lastError = why;
            return false;
        }
    }
    _shares.reset(new ShareRegistry());
    _shares->shards = count;
    _stopping = false;
    _ended = 0;
    _inFlight = 0;
    for (size_t index = 0; index < count; index++) {
        std::unique_ptr<Shard> shard(new Shard());
        shard->server = this;
        shard->index = (uint32_t)index;
        _shards.push_back(std::move(shard));
    }
    // Each sender's share of an inbox, rounded DOWN to a power of two (the
    // ring would round up, and up is where the memory went).
    size_t perRing = 1024;
    if (count > 1) {
        const size_t share = config.mailboxCapacity / (count - 1);
        while (perRing * 2 <= share) perRing *= 2;
    }
    for (std::unique_ptr<Shard>& shard : _shards) {
        for (size_t from = 0; from < count; from++) {
            shard->inbox.push_back(std::unique_ptr<SpscRing<Envelope>>(
                new SpscRing<Envelope>(from == shard->index ? 2 : perRing)));
        }
        shard->wakePending.assign(count, 0);
        shard->interest.reset(new std::atomic<int32_t>[kInterestSlots]);
        for (size_t slot = 0; slot < kInterestSlots; slot++) shard->interest[slot].store(0);
    }
    for (std::unique_ptr<Shard>& shard : _shards) {
        shard->proxies.resize(count);
        for (size_t origin = 0; origin < count; origin++) {
            shard->proxies[origin].push_back(std::unique_ptr<RemoteRelease>(new RemoteRelease(
                shard.get(), (uint32_t)origin, &_shards[origin]->listener)));
#if MQTT_TLS_SOCKETS
            shard->proxies[origin].push_back(std::unique_ptr<RemoteRelease>(new RemoteRelease(
                shard.get(), (uint32_t)origin, &_shards[origin]->tlsListener)));
#endif
            shard->proxies[origin].push_back(std::unique_ptr<RemoteRelease>(new RemoteRelease(
                shard.get(), (uint32_t)origin, &_shards[origin]->internal)));
        }
    }

    auto abandon = [this](const std::string& why) {
        _lastError = why;
        for (std::unique_ptr<Shard>& other : _shards) {
            other->endListeners();
            // Each shard's wake-up descriptor, too: a server that failed to
            // start and was asked again leaked one per shard per attempt.
            other->wake.close();
        }
        _shards.clear();
        _namedLive.clear();
        _named.clear();
        return false;
    };
#if !MQTT_TLS_SOCKETS
    if (config.tls.enabled) {
        return abandon("TLS was asked for, but this build has no TLS engine (engine: " +
                       std::string(MQTT_TLS_ENGINE_NAME) + ")");
    }
#endif

    // Listeners first, on the calling thread, so a port that cannot be had
    // is reported here rather than discovered by a thread. The first binds
    // (an ephemeral port, if 0 was asked for); the rest join it.
    //
    // WHERE THE KERNEL CANNOT SHARE A PORT between listeners (SO_REUSEPORT
    // balancing is Linux's; Windows has nothing like it) shard 0 alone
    // listens, and the hand-off every shard already does at CONNECT - to the
    // shard that owns the client identifier - spreads the connections.
#if defined(__linux__)
    const bool everyShardListens = true;
#else
    const bool everyShardListens = false;
#endif
    _everyShardListens = everyShardListens;
    _listenBacklog = config.listenBacklog;
    uint16_t port = config.port;
    uint16_t tlsPort = config.tls.port;
    uint16_t internalPort = 0;
    for (std::unique_ptr<Shard>& shard : _shards) {
        Shard& s = *shard;
        s.config = config.broker;
        std::snprintf(s.prefix, sizeof s.prefix, "auto-s%u-", s.index);
        s.config.assignedIdPrefix = s.prefix;
        s.config.shardIndex = s.index;
        // The pools grow when max connections is raised (changeListeners).
        const size_t pool = s.config.maxConnections;

        const bool listens = everyShardListens || s.index == 0;
        if (config.plain && listens) {
            s.listener.configure(config.address.c_str(), port, pool);
            s.listener.setReusePort(count > 1);
            s.listener.setBacklog(config.listenBacklog);
            if (!s.listener.begin()) {
                return abandon("shard " + std::to_string(s.index) + ": " + s.listener.lastError());
            }
            if (port == 0) port = s.listener.boundPort();
        }
        if (!config.internalLogin.empty() && listens) {
            s.internal.login = config.internalLogin;
            s.internal.configure("127.0.0.1", internalPort, pool);
            s.internal.setReusePort(count > 1);
            if (!s.internal.begin()) {
                return abandon("shard " + std::to_string(s.index) + " (internal): " + s.internal.lastError());
            }
            if (internalPort == 0) internalPort = s.internal.boundPort();
        }
#if MQTT_TLS_SOCKETS
        if (config.tls.enabled && listens) {
            const ShardedTlsConfig& tls = config.tls;
            const std::string& address = tls.address.empty() ? config.address : tls.address;
            s.tlsListener.configure(address.c_str(), tlsPort, pool);
            s.tlsListener.setReusePort(count > 1);
            s.tlsListener.setBacklog(config.listenBacklog);
            if (s.index == 0) {
                if (!tls.certificateFile.empty()) {
                    s.tlsListener.useCertificateFile(tls.certificateFile.c_str(), tls.keyFile.c_str());
                } else {
                    s.tlsListener.useCertificate(tls.certificatePem.c_str(), tls.keyPem.c_str());
                }
                if (!tls.clientCaPem.empty()) {
                    if (tls.clientCertificateOptional) {
                        s.tlsListener.requestClientCertificate(tls.clientCaPem.c_str());
                    } else {
                        s.tlsListener.requireClientCertificate(tls.clientCaPem.c_str());
                    }
                }
            } else {
                s.tlsListener.shareContextWith(_shards[0]->tlsListener);
            }
            if (!s.tlsListener.begin()) {
                return abandon("shard " + std::to_string(s.index) + " (TLS): " +
                               s.tlsListener.lastError());
            }
            if (tlsPort == 0) tlsPort = s.tlsListener.boundPort();
        }
#endif

        s.broker.begin(s.config);
        s.broker.watchOverload(&_overloaded);
        s.broker.exemptFromOverload(&ShardedBroker::exemptFromOverload, &s);
        s.broker.shareConnectionCount(&_liveTotal, &_maxConnections);
        s.broker.setAcceptLimit(_connectRate.get());
        if (config.plain && listens) s.broker.addListener(s.listener);
        if (!config.internalLogin.empty() && listens) s.broker.addListener(s.internal);
#if MQTT_TLS_SOCKETS
        if (config.tls.enabled && listens) s.broker.addListener(s.tlsListener);
#endif
        if (!s.readiness.beginPersistent()) return abandon("could not create a readiness set (epoll or kqueue)");
        s.broker.useReadiness(s.readiness);
        if (!s.wake.open()) return abandon("could not create a wake-up descriptor");
        s.readiness.add(s.wake.handle(), kWakeToken, false);
        if (_extension != nullptr) {
            std::vector<int> handles;
            _extension->waitHandles(s.index, handles);
            for (int handle : handles) s.readiness.add(handle, kExtensionToken, false);
            s.broker.onEgress(&Shard::onEgress, &s);   // one shard or many
        }
        if (count > 1) {
            s.broker.onEgress(&Shard::onEgress, &s);
            s.broker.onPlace(&Shard::onPlace, &Shard::onHandOff, &s);
            s.broker.onRouteKey(&Shard::onRouteKey, &s);
            s.broker.onShareMember(&Shard::onShareMember, &s);
            s.broker.onShareGate(&Shard::onShareGate, &s);
        }
        // AFTER the hooks: what an extension puts back - a session store's
        // subscriptions - must reach the other shards' view of who wants
        // what, or a message published elsewhere would never be sent here.
        if (_extension != nullptr) _extension->prepare(s.index, s.broker);
    }
    // The named listeners, beside the plain and TLS ones.
    if (!config.named.empty()) {
        std::string why;
        if (!checkNamed(config.named, config.plain ? port : 0, config.tls.enabled ? tlsPort : 0, why)) {
            return abandon(why);
        }
#if MQTT_TLS_SOCKETS
        for (const ShardedNamedListener& wanted : config.named) {
            if (!hasMaterial(wanted.tls)) return abandon("listener " + wanted.name + ": TLS needs a certificate and its key");
            std::vector<void*> contexts;
            if (!makeTlsContexts(wanted.tls, contexts, why)) return abandon("listener " + wanted.name + ": " + why);
            std::vector<int> sockets;
            uint16_t bound = 0;
            if (!openSockets(wanted.port, config.address, sockets, bound, why)) {
                for (void* made : contexts) MqttTlsListener::dropContext(made);
                return abandon("listener " + wanted.name + ": " + why);
            }
            Named* named = makeNamed(wanted, _shards);
            _named.push_back(std::unique_ptr<Named>(named));
            _namedLive.push_back(named);
            named->port = bound;
            named->tls = wanted.tls;
            named->tls.address = config.address;
            for (size_t i = 0; i < _shards.size(); i++) {
                Shard& s = *_shards[i];
                NamedTlsListener* listening = named->listeners[i].get();
                listening->useContext(contexts[i]);
                listening->useSocket(sockets[i], bound, perShard(wanted.maxConnections, _shards.size()));
                if (sockets[i] >= 0) {
                    s.broker.addListener(*listening);
                    s.named.push_back(listening);
                }
            }
        }
#endif
    }

    _overloadExempt = config.overloadExempt;
    _address = config.address;
    _port = config.plain ? port : 0;
    _tlsPort = config.tls.enabled ? tlsPort : 0;
    _internalPort = config.internalLogin.empty() ? 0 : internalPort;
    _maxConnections = config.maxConnectionsTotal ? config.maxConnectionsTotal
                                                 : _shards[0]->broker.config().maxConnections * count;
    _maxPacket = _shards[0]->broker.config().maximumPacketSize;
    _maxQueued = _shards[0]->broker.config().maxQueuedPerSession;
    _maxQueuedBytes = _shards[0]->broker.config().maxQueuedBytesPerSession;
    _maxQueuedBytesTotal = config.maxQueuedBytesTotal ? config.maxQueuedBytesTotal
                                                      : _shards[0]->broker.config().maxQueuedBytesTotal * count;
    {
        std::lock_guard<std::mutex> guard(_tlsLock);
        _tlsServed = config.tls;
        _tlsServed.port = _tlsPort;
    }

    for (std::unique_ptr<Shard>& shard : _shards) {
        Shard* s = shard.get();
        s->thread = std::thread([this, s] { run(*s); });
#if defined(__linux__)
        if (config.pinThreads) {
            cpu_set_t set;
            CPU_ZERO(&set);
            CPU_SET(server_os::usableCpu((unsigned)s->index), &set);
            pthread_setaffinity_np(s->thread.native_handle(), sizeof set, &set);
        }
#endif
    }
    _running = true;
    return true;
}

void ShardedBroker::stop() {
    if (!_running) return;
    _stopping.store(true, std::memory_order_release);
    for (std::unique_ptr<Shard>& shard : _shards) shard->wake.signal();
    for (std::unique_ptr<Shard>& shard : _shards) {
        if (shard->thread.joinable()) shard->thread.join();
    }
    for (std::unique_ptr<Shard>& shard : _shards) shard->wake.close();
    // Sockets a change brought that no pass took.
    for (std::unique_ptr<Shard>& shard : _shards) {
        std::lock_guard<std::mutex> guard(shard->changeLock);
        for (const Shard::Change& change : shard->changes) {
            if (change.plainSocket >= 0) MQ_CLOSE(change.plainSocket);
            if (change.tlsSocket >= 0) MQ_CLOSE(change.tlsSocket);
            for (const Shard::Change::NamedStep& step : change.named) {
                if (step.socket >= 0) MQ_CLOSE(step.socket);
#if MQTT_TLS_SOCKETS
                MqttTlsListener::dropContext(step.context);
#endif
            }
        }
        shard->changes.clear();
        shard->named.clear();
    }
#if MQTT_TLS_SOCKETS
    // A context replaceTls() delivered after the last pass took one.
    for (std::unique_ptr<Shard>& shard : _shards) {
        std::lock_guard<std::mutex> guard(shard->tlsSwapLock);
        MqttTlsListener::dropContext(shard->tlsPending);
        shard->tlsPending = nullptr;
    }
#endif
    // Every shard has ended and every transport is home: the named listeners,
    // those turned off while it ran included, can go.
    {
        std::lock_guard<std::mutex> guard(_namedLock);
        _namedLive.clear();
        _named.clear();
    }
    _running = false;
}

ShardedTlsConfig ShardedBroker::servedTls() const {
    std::lock_guard<std::mutex> guard(_tlsLock);
    return _tlsServed;
}

bool ShardedBroker::makeTlsContexts(const ShardedTlsConfig& tls, std::vector<void*>& contexts,
                                    std::string& error) {
#if !MQTT_TLS_SOCKETS
    (void)tls;
    (void)contexts;
    error = "this build has no TLS engine";
    return false;
#else
    // Built here, on the caller's thread, from a listener that never opens a
    // socket: it exists to turn settings into contexts. One context per
    // shard on an engine that cannot share one between threads, one shared
    // by every shard on an engine that can - the same arrangement start()
    // makes.
    MqttTlsListener maker;
    if (!tls.certificateFile.empty()) {
        maker.useCertificateFile(tls.certificateFile.c_str(), tls.keyFile.c_str());
    } else {
        maker.useCertificate(tls.certificatePem.c_str(), tls.keyPem.c_str());
    }
    if (!tls.clientCaPem.empty()) {
        if (tls.clientCertificateOptional) maker.requestClientCertificate(tls.clientCaPem.c_str());
        else maker.requireClientCertificate(tls.clientCaPem.c_str());
    }
    for (size_t i = 0; i < _shards.size(); i++) {
        void* context = i == 0 ? nullptr : MqttTlsListener::shareContext(contexts[0]);
        if (context == nullptr) context = maker.makeContext();
        if (context == nullptr) {
            error = maker.lastError();
            for (void* made : contexts) MqttTlsListener::dropContext(made);
            contexts.clear();
            return false;
        }
        contexts.push_back(context);
    }
    return true;
#endif
}

void ShardedBroker::deliverTlsContexts(const std::vector<void*>& contexts) {
#if MQTT_TLS_SOCKETS
    // Each shard woken so an idle one swaps now rather than at its next
    // timeout. A context still waiting from an earlier call was never served
    // and is dropped.
    for (size_t i = 0; i < _shards.size() && i < contexts.size(); i++) {
        Shard& shard = *_shards[i];
        {
            std::lock_guard<std::mutex> guard(shard.tlsSwapLock);
            MqttTlsListener::dropContext(shard.tlsPending);
            shard.tlsPending = contexts[i];
            shard.tlsSwap.store(true, std::memory_order_release);
        }
        shard.wake.signal();
    }
#else
    (void)contexts;
#endif
}

bool ShardedBroker::replaceTls(const ShardedTlsConfig& tls, std::string& error) {
    std::lock_guard<std::mutex> changing(_changeLock);
    if (!_running || _tlsPort == 0) {
        error = "there is no TLS listener running to change - turn it on first (changeListeners)";
        return false;
    }
    std::vector<void*> contexts;
    if (!makeTlsContexts(tls, contexts, error)) return false;
    deliverTlsContexts(contexts);
    std::lock_guard<std::mutex> guard(_tlsLock);
    const std::string address = _tlsServed.address;
    const uint16_t port = _tlsServed.port;
    _tlsServed = tls;
    _tlsServed.enabled = true;
    _tlsServed.address = address;
    _tlsServed.port = port;
    return true;
}


bool ShardedBroker::checkNamed(const std::vector<ShardedNamedListener>& named, uint16_t plainPort,
                               uint16_t tlsPort, std::string& error) const {
#if !MQTT_TLS_SOCKETS
    if (!named.empty()) {
        error = "named listeners are TLS, and this build has no TLS engine";
        return false;
    }
#endif
    size_t total = 0;
    for (size_t i = 0; i < named.size(); i++) {
        const ShardedNamedListener& one = named[i];
        if (!validListenerName(one.name)) {
            error = "listener name \"" + one.name + "\": 1 to 32 of a-z, 0-9 and -";
            return false;
        }
        if (one.maxConnections == 0) {
            error = "listener " + one.name + ": max connections must be at least 1";
            return false;
        }
        if (one.port != 0 && (one.port == plainPort || one.port == tlsPort)) {
            error = "listener " + one.name + ": port " + std::to_string(one.port) +
                    " is the server's " + (one.port == plainPort ? "plain" : "TLS") + " port";
            return false;
        }
        for (size_t j = 0; j < i; j++) {
            if (named[j].name == one.name) {
                error = "listener " + one.name + " is named twice";
                return false;
            }
            if (one.port != 0 && named[j].port == one.port) {
                error = "listeners " + named[j].name + " and " + one.name + " both ask for port " +
                        std::to_string(one.port);
                return false;
            }
        }
        total += one.maxConnections;
    }
    if (total > _listenerRoom) {
        error = "the named listeners ask for " + std::to_string(total) + " connections, and " +
                std::to_string(_listenerRoom) +
                " is the room kept for them at the start (max-listener-connections)";
        return false;
    }
    return true;
}

std::vector<ShardedNamedListenerInfo> ShardedBroker::namedListeners() const {
    std::vector<ShardedNamedListenerInfo> out;
    std::lock_guard<std::mutex> guard(_namedLock);
    for (const Named* named : _namedLive) {
        ShardedNamedListenerInfo info;
        info.name = named->name;
        info.port = named->port;
        info.tls = named->tls;
        info.maxConnections = named->maxConnections;
        info.connections = named->pool.live.load(std::memory_order_acquire);
        info.full = named->pool.full.load(std::memory_order_relaxed);
        out.push_back(info);
    }
    return out;
}

// --- Listeners and limits, while running -------------------------------------

bool ShardedBroker::exemptFromOverload(void* shard, const MqttSpan& login) {
    Shard& s = *static_cast<Shard*>(shard);
    if (!s.server->_overloadExempt) return false;
    return s.server->_overloadExempt(s.index, std::string((const char*)login.data, login.length));
}

size_t ShardedBroker::perShard(size_t total, size_t shards) {
    if (shards <= 1) return total;
    const size_t even = (total + shards - 1) / shards;
    return even + even / 4 + 16;
}

size_t ShardedBroker::maxConnectionsCeiling() const {
    if (_shards.empty()) return 0;
    const size_t room = roomOf(_shards[0]->config);
    if (_shards.size() == 1) return room;
    // The largest even share whose perShard() fits the room: e + e/4 <= R
    // holds for no e above (4R + 3) / 5.
    if (room <= 16) return 0;
    size_t even = ((room - 16) * 4 + 3) / 5 + 1;
    while (even > 0 && even + even / 4 + 16 > room) even--;
    return even * _shards.size();
}

bool ShardedBroker::openSockets(uint16_t port, const std::string& address, std::vector<int>& sockets,
                                uint16_t& bound, std::string& error) {
    sockets.assign(_shards.size(), -1);
    bound = port;
    for (size_t i = 0; i < _shards.size(); i++) {
        if (!_everyShardListens && i != 0) continue;
        const size_t backlog = _listenBacklog != 0 ? _listenBacklog : roomOf(_shards[i]->config) + 1;
        sockets[i] = mq_socket::openListeningSocket(address, bound, _shards.size() > 1,
                                                    backlog > 0x7FFFFFFF ? 0x7FFFFFFF : (int)backlog, bound, error);
        if (sockets[i] < 0) {
            for (int opened : sockets) {
                if (opened >= 0) MQ_CLOSE(opened);
            }
            return false;
        }
    }
    return true;
}

bool ShardedBroker::changeListeners(const ListenerChange& change, std::string& error) {
    std::lock_guard<std::mutex> changing(_changeLock);
    if (!_running) {
        error = "the server is not running";
        return false;
    }
    const ShardedTlsConfig served = servedTls();
    const bool plainOn = _port != 0, tlsOn = _tlsPort != 0;
    size_t perShardLimit = 0;
    if (change.maxConnections != 0) {
        perShardLimit = perShard(change.maxConnections, _shards.size());
        if (perShardLimit > roomOf(_shards[0]->config)) {
            error = "at most " + std::to_string(maxConnectionsCeiling()) +
                    " connections without a restart: the room kept for sessions at the start (max-sessions)";
            return false;
        }
    }
    if (change.maxPacket != 0 && (change.maxPacket < 64 || change.maxPacket > 268435455u)) {
        error = "max packet is 64 to 268435455 bytes";
        return false;
    }
    if (change.setQueue && (change.queue < 1 || change.queue > 1000000)) {
        error = "messages queued per session is 1 to 1000000";
        return false;
    }
    // No two listeners on one port: SO_REUSEPORT would let a second socket
    // bind it, and the kernel would share its connections between the two.
    {
        const uint16_t plainAfter = change.setPlain ? (change.plain ? change.port : 0) : _port.load();
        const uint16_t tlsAfter = change.setTls ? (change.tls.enabled ? change.tls.port : 0) : _tlsPort.load();
        if (change.setNamed) {
            if (!checkNamed(change.named, plainAfter, tlsAfter, error)) return false;
        } else {
            std::lock_guard<std::mutex> guard(_namedLock);
            for (const Named* named : _namedLive) {
                if (named->port != 0 && (named->port == plainAfter || named->port == tlsAfter)) {
                    error = "port " + std::to_string(named->port) + " is listener " + named->name + "'s";
                    return false;
                }
            }
        }
    }

    // The TLS material, when TLS is turned on or given new material.
    const bool tlsMaterial = change.setTls && change.tls.enabled &&
                             (!change.tls.certificatePem.empty() || !change.tls.certificateFile.empty());
    ShardedTlsConfig tls = served;
    if (tlsMaterial) {
        const std::string address = served.address;
        tls = change.tls;
        tls.address = address;
    }
    std::vector<void*> contexts;
    if (change.setTls && change.tls.enabled && (tlsMaterial || !tlsOn)) {
        if (!tlsMaterial && tls.certificatePem.empty() && tls.certificateFile.empty()) {
            error = "TLS needs a certificate and its key";
            return false;
        }
        if (!makeTlsContexts(tls, contexts, error)) return false;
    }

    // The sockets, last: what can still fail before anything changes.
    std::vector<int> plainSockets(_shards.size(), -1), tlsSockets(_shards.size(), -1);
    uint16_t plainPort = _port, tlsPort = _tlsPort;
    const bool plainMoves = change.setPlain && change.plain && (!plainOn || change.port != _port || change.port == 0);
    const bool tlsMoves = change.setTls && change.tls.enabled && (!tlsOn || change.tls.port != _tlsPort ||
                                                                  change.tls.port == 0);
    auto dropContexts = [&] {
#if MQTT_TLS_SOCKETS
        for (void* made : contexts) MqttTlsListener::dropContext(made);
#endif
    };
    if (plainMoves && !openSockets(change.port, _address, plainSockets, plainPort, error)) {
        dropContexts();
        return false;
    }
    if (tlsMoves) {
        const std::string& address = served.address.empty() ? _address : served.address;
        if (!openSockets(change.tls.port, address, tlsSockets, tlsPort, error)) {
            for (int opened : plainSockets) {
                if (opened >= 0) MQ_CLOSE(opened);
            }
            dropContexts();
            return false;
        }
    }

    // The named listeners' material and sockets, the same way: made here,
    // where anything can still be refused with nothing changed.
    struct NamedPlan {
        const ShardedNamedListener* wanted = nullptr;
        Named* existing = nullptr;
        bool moves = false;
        std::vector<int> sockets;
        uint16_t bound = 0;
        std::vector<void*> contexts;
    };
    std::vector<NamedPlan> plans;
    auto unwind = [&] {
        for (NamedPlan& plan : plans) {
            for (int opened : plan.sockets) {
                if (opened >= 0) MQ_CLOSE(opened);
            }
#if MQTT_TLS_SOCKETS
            for (void* made : plan.contexts) MqttTlsListener::dropContext(made);
#endif
        }
        for (int opened : plainSockets) {
            if (opened >= 0) MQ_CLOSE(opened);
        }
        for (int opened : tlsSockets) {
            if (opened >= 0) MQ_CLOSE(opened);
        }
        dropContexts();
    };
    if (change.setNamed) {
        for (const ShardedNamedListener& wanted : change.named) {
            plans.push_back(NamedPlan());
            NamedPlan& plan = plans.back();
            plan.wanted = &wanted;
            {
                std::lock_guard<std::mutex> guard(_namedLock);
                for (Named* named : _namedLive) {
                    if (named->name == wanted.name) plan.existing = named;
                }
            }
            if (plan.existing == nullptr && !hasMaterial(wanted.tls)) {
                error = "listener " + wanted.name + ": TLS needs a certificate and its key";
                unwind();
                return false;
            }
            if (hasMaterial(wanted.tls) && !makeTlsContexts(wanted.tls, plan.contexts, error)) {
                error = "listener " + wanted.name + ": " + error;
                unwind();
                return false;
            }
            plan.moves = plan.existing == nullptr || wanted.port != plan.existing->port || wanted.port == 0;
            if (plan.moves && !openSockets(wanted.port, _address, plan.sockets, plan.bound, error)) {
                plan.sockets.clear();       // closed by openSockets
                error = "listener " + wanted.name + ": " + error;
                unwind();
                return false;
            }
            if (!plan.moves) plan.bound = plan.existing->port;
        }
    }

    // Nothing can fail from here.
    if (!contexts.empty()) deliverTlsContexts(contexts);
    // New named listeners are made before any shard hears of them; those not
    // named any more stop taking in what they lent on its way to its shard.
    std::vector<Named*> nowLive;
    std::vector<Named*> retiring;
    if (change.setNamed) {
        std::lock_guard<std::mutex> guard(_namedLock);
        for (NamedPlan& plan : plans) {
            Named* named = plan.existing;
            if (named == nullptr) {
                named = makeNamed(*plan.wanted, _shards);
                _named.push_back(std::unique_ptr<Named>(named));
            }
            nowLive.push_back(named);
        }
        for (Named* named : _namedLive) {
            if (std::find(nowLive.begin(), nowLive.end(), named) != nowLive.end()) continue;
            named->running.store(false, std::memory_order_release);
            retiring.push_back(named);
        }
    }
    for (size_t i = 0; i < _shards.size(); i++) {
        Shard& shard = *_shards[i];
        Shard::Change c;
        c.plain = plainMoves || (change.setPlain && !change.plain && plainOn);
        c.plainOff = change.setPlain && !change.plain && plainOn;
        c.plainSocket = plainSockets[i];
        c.plainPort = plainPort;
        c.tls = tlsMoves || (change.setTls && !change.tls.enabled && tlsOn);
        c.tlsOff = change.setTls && !change.tls.enabled && tlsOn;
        c.tlsSocket = tlsSockets[i];
        c.tlsPort = tlsPort;
        c.maxConnections = perShardLimit;
        c.maxPacket = change.maxPacket;
        c.setQueue = change.setQueue || change.setQueueBytes || change.setQueueBytesTotal;
        c.queue = change.setQueue ? change.queue : _maxQueued.load();
        c.queueBytes = change.setQueueBytes ? change.queueBytes : _maxQueuedBytes.load();
        const size_t total = change.setQueueBytesTotal ? change.queueBytesTotal : _maxQueuedBytesTotal.load();
        c.queueBytesTotal = total == 0 ? 0 : (total + _shards.size() - 1) / _shards.size();
#if MQTT_TLS_SOCKETS
        for (size_t k = 0; k < plans.size(); k++) {
            Shard::Change::NamedStep step;
            step.named = nowLive[k];
            step.listener = nowLive[k]->listeners[i].get();
            step.place = plans[k].moves;
            step.socket = plans[k].moves ? plans[k].sockets[i] : -1;
            step.port = plans[k].bound;
            step.context = plans[k].contexts.empty() ? nullptr : plans[k].contexts[i];
            step.pool = perShard(plans[k].wanted->maxConnections, _shards.size());
            c.named.push_back(step);
        }
        for (Named* named : retiring) {
            Shard::Change::NamedStep step;
            step.named = named;
            step.listener = named->listeners[i].get();
            step.off = true;
            c.named.push_back(step);
        }
#endif
        {
            std::lock_guard<std::mutex> guard(shard.changeLock);
            shard.changes.push_back(c);
            shard.changed.store(true, std::memory_order_release);
        }
        shard.wake.signal();
    }
    if (change.setPlain) _port = change.plain ? plainPort : 0;
    if (change.setTls) {
        _tlsPort = change.tls.enabled ? tlsPort : 0;
        std::lock_guard<std::mutex> guard(_tlsLock);
        const std::string address = _tlsServed.address;
        _tlsServed = tls;
        _tlsServed.enabled = change.tls.enabled;
        _tlsServed.address = address;
        _tlsServed.port = _tlsPort;
    }
    if (change.setNamed) {
        std::lock_guard<std::mutex> guard(_namedLock);
        for (size_t k = 0; k < plans.size(); k++) {
            Named& named = *nowLive[k];
            const ShardedNamedListener& wanted = *plans[k].wanted;
            named.port = plans[k].bound;
            if (hasMaterial(wanted.tls)) {
                named.tls = wanted.tls;
                named.tls.address = _address;
            }
            named.maxConnections = wanted.maxConnections;
            // A lowered cap closes nobody: new connections are refused until
            // enough have gone.
            named.pool.limit.store(wanted.maxConnections, std::memory_order_release);
        }
        _namedLive = nowLive;
    }
    if (change.maxConnections != 0) _maxConnections = change.maxConnections;
    if (change.maxPacket != 0) _maxPacket = change.maxPacket;
    if (change.setQueue) _maxQueued = change.queue;
    if (change.setQueueBytes) _maxQueuedBytes = change.queueBytes;
    if (change.setQueueBytesTotal) _maxQueuedBytesTotal = change.queueBytesTotal;
    if (change.setConnectRate) _connectRate->set(change.connectRate);
    if (change.setMaxConnecting) _connectRate->most = change.maxConnecting;
    return true;
}

void ShardedBroker::Shard::takeChanges() {
    if (!changed.load(std::memory_order_acquire)) return;
    std::deque<Change> now;
    {
        std::lock_guard<std::mutex> guard(changeLock);
        now.swap(changes);
        changed.store(false, std::memory_order_release);
    }
    for (const Change& c : now) {
        if (c.maxPacket != 0) broker.setMaximumPacketSize(c.maxPacket);
        if (c.setQueue) broker.setQueueLimits(c.queue, c.queueBytes, c.queueBytesTotal);
        if (c.maxConnections != 0 && broker.setMaxConnections(c.maxConnections)) {
            listener.grow(c.maxConnections);
#if MQTT_TLS_SOCKETS
            tlsListener.grow(c.maxConnections);
#endif
        }
        const size_t pool = broker.config().maxConnections;
        if (c.plain) {
            broker.removeListener(listener);
            listener.useSocket(c.plainSocket, c.plainPort, pool);
            if (c.plainSocket >= 0) broker.addListener(listener);
            if (c.plainOff) broker.disconnectFrom(lenders(false), 0x98);
        }
#if MQTT_TLS_SOCKETS
        if (c.tls) {
            takeTlsContext();       // turned on: its context came first
            broker.removeListener(tlsListener);
            tlsListener.useSocket(c.tlsSocket, c.tlsPort, pool);
            if (c.tlsSocket >= 0) broker.addListener(tlsListener);
            if (c.tlsOff) broker.disconnectFrom(lenders(true), 0x98);
        }
        for (const Change::NamedStep& step : c.named) {
            NamedTlsListener& listening = *step.listener;
            if (step.context != nullptr) listening.useContext(step.context);
            if (step.pool != 0) listening.grow(step.pool);
            if (step.place || step.off) {
                broker.removeListener(listening);
                named.erase(std::remove(named.begin(), named.end(), &listening), named.end());
            }
            if (step.place) {
                listening.useSocket(step.socket, step.port, step.pool);
                if (step.socket >= 0) {
                    broker.addListener(listening);
                    named.push_back(&listening);
                }
            }
            if (step.off) {
                listening.end();
                broker.disconnectFrom(namedLenders(*step.named), 0x98);
            }
        }
#endif
    }
}

std::vector<const MqttListener*> ShardedBroker::Shard::namedLenders(const ShardedBroker::Named& lender) const {
    std::vector<const MqttListener*> out;
#if MQTT_TLS_SOCKETS
    for (size_t origin = 0; origin < lender.listeners.size(); origin++) {
        const NamedTlsListener* listening = lender.listeners[origin].get();
        if (origin == index) out.push_back(listening);
        else if (index < listening->proxies.size()) out.push_back(listening->proxies[index].get());
    }
#else
    (void)lender;
#endif
    return out;
}

std::vector<const MqttListener*> ShardedBroker::Shard::lenders(bool tls) const {
    std::vector<const MqttListener*> out;
    for (size_t origin = 0; origin < server->_shards.size(); origin++) {
        const Shard& other = *server->_shards[origin];
#if MQTT_TLS_SOCKETS
        const MqttListener* listening = tls ? (const MqttListener*)&other.tlsListener : &other.listener;
#else
        if (tls) break;
        const MqttListener* listening = &other.listener;
#endif
        if (origin == index) out.push_back(listening);
        else if (const RemoteRelease* proxy = proxyFor((uint32_t)origin, const_cast<MqttListener*>(listening))) {
            out.push_back(proxy);
        }
    }
    return out;
}

ShardedBrokerStatus ShardedBroker::status() const {
    ShardedBrokerStatus out;
    out.shards = _shards.size();
    out.total.overloadRefused = _refusedElsewhere.load(std::memory_order_relaxed);
    for (const std::unique_ptr<Shard>& shard : _shards) {
        std::lock_guard<std::mutex> guard(shard->statusLock);
        const MqttBrokerStatus& s = shard->snapshot;
        MqttBrokerStatus& t = out.total;
        t.accepted += s.accepted;
        t.connected += s.connected;
        t.refused += s.refused;
        t.disconnected += s.disconnected;
        t.takeovers += s.takeovers;
        t.published += s.published;
        t.delivered += s.delivered;
        t.publishedBytes += s.publishedBytes;
        t.deliveredBytes += s.deliveredBytes;
        t.dropped += s.dropped;
        t.droppedQueueFull += s.droppedQueueFull;
        t.droppedExpired += s.droppedExpired;
        t.droppedTooLarge += s.droppedTooLarge;
        t.subscriptionsRefused += s.subscriptionsRefused;
        t.retainedRefused += s.retainedRefused;
        t.overloadRefused += s.overloadRefused;
        t.protocolErrors += s.protocolErrors;
        t.keepAliveTimeouts += s.keepAliveTimeouts;
        t.willsPublished += s.willsPublished;
        t.sessionsExpired += s.sessionsExpired;
        t.retainedDelivered += s.retainedDelivered;
        t.handedOff += s.handedOff;
        t.adopted += s.adopted;
        t.connections += s.connections;
        t.sessions += s.sessions;
        t.queuedMessages += s.queuedMessages;
        t.queuedBytes += s.queuedBytes;
        t.pooledConnections += s.pooledConnections;
        t.secureConnections += s.secureConnections;
        t.retained = s.retained;     // replicated: every shard holds the same set
        out.mailboxFull += shard->mailboxFull.load(std::memory_order_relaxed);
        out.skipped += shard->skipped.load(std::memory_order_relaxed);
        out.connectionsPerShard.push_back(shard->connections);
    }
    return out;
}
