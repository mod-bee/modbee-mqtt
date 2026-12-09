// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

#pragma once

// =============================================================================
// WHAT THE SERVER KEEPS FOR ONE CLIENT
// =============================================================================
//
// [V5:4.1] defines Session State separately for each end, and the two lists
// are NOT the same. The client keeps its own packets to replay; the server
// keeps the client's subscriptions and the messages owed to it. So this is a
// different type from MqttSession rather than a reuse of it - the storage is
// genuinely different state, not the same state seen from the other side.
//
// The Server's list, quoted, because every field below exists for one line of
// it:
//
//   - The existence of a Session, even if the rest of the Session State is
//     empty.
//   - The Client's subscriptions, including any Subscription Identifiers.
//   - QoS 1 and QoS 2 messages which have been sent to the Client, but have
//     not been completely acknowledged.
//   - QoS 1 and QoS 2 messages pending transmission to the Client.
//   - QoS 2 messages which have been received from the Client, but have not
//     been completely acknowledged.
//   - Optionally, QoS 0 messages pending transmission to the Client.
//   - If the Session is currently not connected, the time at which the Session
//     will end and Session State will be discarded.
//
// MESSAGES ARE STORED DECODED, NOT ENCODED. The client's session stores the
// bytes it sent, because [V5:MQTT-4.4.0-1] requires the same Packet
// Identifiers replayed unchanged. A server cannot do that: the session may
// resume on a connection that negotiated a different protocol version, a
// different Maximum Packet Size, or different topic aliases, and bytes encoded
// for the old connection would be wrong on the new one in ways nothing would
// catch.

#include "../MqttFeatures.h"


#include "../MqttPacket.h"
#include "../MqttOwnedProperties.h"
#include "../MqttTopic.h"
#include "../MqttPlatform.h"
#include "../MqttTimerWheel.h"
#include "MqttSessionIndex.h"
#include "MqttRouteIndex.h"
#include "MqttSessionJournal.h"
#include "MqttBrokerConfirm.h"

#include <string>
#include <unordered_map>
#if defined(MQTT_PLATFORM_HOST)
#include <memory>
#endif
#include <vector>

// One of a client's subscriptions.
struct MqttBrokerSubscription {
    // As the client wrote it, including any "$share/name/" prefix, because
    // UNSUBSCRIBE matches on exactly what was sent.
    std::string filter;

    // For a shared subscription, the group name and the filter inside it.
    // Empty for an ordinary one. [V5:4.8.2]
    std::string shareName;

    // What routing matches against: the inner filter for a shared
    // subscription, and the filter itself otherwise.
    std::string effective;

    uint8_t options = 0;

    // [V5:3.8.2.1.2] Zero means none was given. A Subscription Identifier of
    // 0 is a Protocol Error, so zero is safe as "absent".
    uint32_t subscriptionId = 0;

    // RETAINED MESSAGES STILL OWED to this subscription, and where in the
    // retained store the walk has got to. A subscription to "plant/#" over
    // more retained topics than its session's queue holds is sent them in
    // instalments as the queue drains - they used to be dropped past the
    // queue's depth, which [MQTT-3.3.1-9] does not allow.
    bool retainedOwed = false;
    uint32_t retainedNext = 0;
    uint32_t retainedUpTo = 0;      // the store's sequence() when it was owed
    uint32_t retainedDropMark = 0;  // the session's messagesDropped then

#if defined(MQTT_PLATFORM_HOST)
    // Granted wider than the session may receive (MqttBrokerRequest::narrow):
    // each message through it is asked about first.
    bool narrowed = false;
#endif

    bool inUse() const { return !filter.empty(); }

    uint8_t qos() const { return options & MQ_SUBOPT_QOS_MASK; }
    bool noLocal() const { return (options & MQ_SUBOPT_NO_LOCAL) != 0; }
    bool retainAsPublished() const { return (options & MQ_SUBOPT_RETAIN_AS_PUB) != 0; }
    uint8_t retainHandling() const {
        return (uint8_t)((options & MQ_SUBOPT_RETAIN_HANDLING_MASK)
                         >> MQ_SUBOPT_RETAIN_HANDLING_SHIFT);
    }
    bool shared() const { return !shareName.empty(); }
};

// A message owed to this client.
struct MqttBrokerDelivery {
    std::string topic;
    std::vector<uint8_t> payload;
    uint8_t qos = MQ_QOS_0;
    bool retain = false;

    MqttOwnedProperties properties;

    // [V5:3.3.4] Every matching subscription's identifier travels with the
    // single copy that is delivered.
    uint32_t subscriptionIds[MQTT_MAX_SUBSCRIPTION_IDS] = {0};
    uint8_t subscriptionIdCount = 0;

    // Allocated when it goes out at QoS > 0, and held until the exchange
    // completes so a reconnect can replay it.
    uint16_t packetId = MQ_PACKET_ID_NONE;
    bool sent = false;
    // It has been on the wire - this session's connection, or the one before
    // it. A resend carries DUP [MQTT-3.3.1-1]; `sent` cannot say so, because
    // a reconnect clears it so the message goes again, and the identifier
    // cannot either, because a kept session is given its identifier before
    // the send (MqttSessionJournal).
    bool onWire = false;

    // The PUBREC has arrived and a PUBREL is owed. The QoS 2 exchange is now
    // half done and what must be replayed after a reconnect is the PUBREL, not
    // the PUBLISH. [V5:4.3.3]
    bool awaitingPubcomp = false;

    // A PUBREL is owed and has not gone out on THIS connection. Set when the
    // PUBREC arrives, and set again after a reconnect - [V5:4.4] requires the
    // PUBREL to be resent, and without a flag the queue cannot tell a PUBREL
    // already sent from one owed, so it would either send none or send one on
    // every poll for ever.
    bool pubrelOwed = false;

    mq_time_t queuedAt = 0;
#if defined(MQTT_PLATFORM_HOST)
    // The journal's ticket for its last change: it goes on the wire only once
    // the journal has kept that far. 0: nothing to wait for.
    uint64_t keptAfter = 0;
    // The confirm id of the message it carries (MqttBrokerRouted::confirm),
    // and whether its subscriber acknowledged it - reported as it ends.
    uint64_t confirm = 0;
    bool acknowledged = false;
#endif

    // Strictly increasing within the session, which is what ordering is
    // actually decided on. A millisecond timestamp will not do it: two
    // messages queued in the same millisecond tie, and a 32-bit millisecond
    // clock wraps every 49.7 days - at which point "oldest first" would
    // silently become "newest first" for one pass.
    uint64_t sequence = 0;

    // Its index in the session's queue, set by the session whenever the slot
    // is handed out (not by release(), and not by a copy into it). What lets
    // a delivery be found by its packet identifier without a walk: the
    // identifier the session gives it is this plus one.
    uint32_t slot = 0;

    // The bytes this entry holds against the session's and the broker's
    // budget (MqttBrokerSession::limitQueueBytes), refunded by discard().
    size_t charged = 0;

    bool inUse() const { return !topic.empty() || !payload.empty() || packetId != MQ_PACKET_ID_NONE; }
    // RELEASED IN PLACE, keeping the buffers this slot has already grown.
    //
    // `*this = MqttBrokerDelivery()` freed topic, payload and every property
    // buffer, so the next delivery through the slot allocated them all again.
    // On a queue that is doing its job - taking a message, sending it, taking
    // the next - that was an allocation per message per subscriber, for ever.
    void release() {
        topic.clear();
        payload.clear();
        properties.clear();
        qos = MQ_QOS_0;
        retain = false;
        subscriptionIdCount = 0;
        packetId = MQ_PACKET_ID_NONE;
        sent = false;
        onWire = false;
        awaitingPubcomp = false;
        pubrelOwed = false;
        queuedAt = 0;
#if defined(MQTT_PLATFORM_HOST)
        keptAfter = 0;
        confirm = 0;
        acknowledged = false;
#endif
        sequence = 0;
    }
};

// The Will, copied out of the CONNECT that carried it.
struct MqttBrokerWill {
    bool present = false;
    std::string topic;
    std::vector<uint8_t> payload;
    uint8_t qos = MQ_QOS_0;
    bool retain = false;
    MqttOwnedProperties properties;

    // [V5:3.1.3.2.2] Seconds the Server waits before publishing it. The wait
    // is what lets a device reboot without every dashboard flashing red.
    uint32_t delayInterval = 0;

    // When it becomes due, once the connection has gone. Zero means it is not
    // scheduled - either there is no Will, or the client disconnected cleanly
    // and it was deleted.
    // WHEN THE DELAY STARTED, not when it ends.
    //
    // Storing the deadline meant computing now + delayInterval * 1000, and
    // delayInterval is a uint32_t of SECONDS while mq_time_t is a uint32_t of
    // MILLISECONDS - so anything above 4,294,967 s wrapped, and anything above
    // 24.85 days landed in the past half of the comparison and fired the Will
    // on the very next poll. 0xFFFFFFFF, which is what a client means by
    // "effectively never", was the worst case of all.
    //
    // Divided down rather than multiplied up, exactly as hasExpired() does
    // with the Session Expiry Interval, and for exactly the same reason.
    mq_time_t scheduledAt = 0;
    bool scheduled = false;

    void clear() { *this = MqttBrokerWill(); }
};

// A SESSION'S DELIVERY SLOTS.
//
// On a board, one array, reserved once at its limit. On a host, BLOCKS THAT
// NEVER MOVE, each as large as all before it: two slots first, then 2, 4, 8 ...
// as a backlog needs them, up to the session's limit. It was one array,
// reserved whole on the first message - so the limit had to stay small (64),
// since every session that ever received anything paid for all of it, and a
// subscriber taking in a whole site (a Sparkplug host on spBv1.0/#) lost what
// arrived in a burst past 64: 2,662 of 4,614 values in one link flap in the
// cellular rig. Blocks let the limit be 1000 while a device that receives a
// command now and then holds two slots - a first block of 16 was 6.7 kB a
// subscriber, 330 MB for 50,000 of them, and the server was killed for its
// memory - and doubling keeps a deep backlog to a few blocks. They never
// move, so the pointers the broker holds into the queue while it works stay
// good, as they did with the array reserved once - an array that grew would
// move under them. A queue empty for a while gives them all back
// (MqttBrokerSession::nextUnsent).
class MqttDeliverySlots {
public:
#if defined(MQTT_PLATFORM_HOST)
    static const size_t kFirstBlock = 2;
    MqttDeliverySlots() = default;
    // Copied whole - a session is copied only where the broker builds its
    // array of them (std::vector needs it), before any has a message.
    MqttDeliverySlots(const MqttDeliverySlots& other) { *this = other; }
    MqttDeliverySlots& operator=(const MqttDeliverySlots& other) {
        if (this == &other) return *this;
        release();
        growTo(other._count);
        for (size_t index = 0; index < _count; index++) (*this)[index] = other[index];
        return *this;
    }
    size_t size() const { return _count; }
    // Block 0 holds slots [0, 2); block k after it [2^k, 2^(k+1)).
    MqttBrokerDelivery& operator[](size_t index) {
        size_t block, offset;
        locate(index, block, offset);
        return _blocks[block][offset];
    }
    const MqttBrokerDelivery& operator[](size_t index) const {
        size_t block, offset;
        locate(index, block, offset);
        return _blocks[block][offset];
    }
    // Room for at least `slots`, a whole block at a time, each the size of
    // all before it; nothing there moves.
    void growTo(size_t slots) {
        while (_count < slots) {
            const size_t add = _count == 0 ? kFirstBlock : _count;
            _blocks.push_back(std::unique_ptr<MqttBrokerDelivery[]>(new MqttBrokerDelivery[add]));
            _count += add;
        }
    }
    void release() {
        std::vector<std::unique_ptr<MqttBrokerDelivery[]>>().swap(_blocks);
        _count = 0;
    }

private:
    static void locate(size_t index, size_t& block, size_t& offset) {
        if (index < kFirstBlock) {
            block = 0;
            offset = index;
            return;
        }
        size_t k = 0;
        for (size_t v = index; v > 1; v >>= 1) k++;     // floor(log2(index)), index >= 2
        block = k;
        offset = index - ((size_t)1 << k);
    }
    std::vector<std::unique_ptr<MqttBrokerDelivery[]>> _blocks;
    size_t _count = 0;
#else
    size_t size() const { return _slots.size(); }
    MqttBrokerDelivery& operator[](size_t index) { return _slots[index]; }
    const MqttBrokerDelivery& operator[](size_t index) const { return _slots[index]; }
    // Once, with the whole limit (MqttBrokerSession::reserveQueue).
    void growTo(size_t slots) {
        if (_slots.size() < slots) _slots.resize(slots);
    }
    void release() { std::vector<MqttBrokerDelivery>().swap(_slots); }

private:
    std::vector<MqttBrokerDelivery> _slots;
#endif
public:
    bool empty() const { return size() == 0; }
};

// A session's subscription slots: in blocks that never move, so a pointer to
// one stays good however many more are added (the broker holds them while it
// routes). growFor() adds blocks to hold `needed`, never past `most`.
class MqttSubscriptionSlots {
public:
    static const size_t kBlock = 16;
    MqttSubscriptionSlots() = default;
    // Copied whole - a session is copied as the broker sizes its tables - and
    // the copy's blocks are its own.
    MqttSubscriptionSlots(const MqttSubscriptionSlots& other) { copyFrom(other); }
    MqttSubscriptionSlots& operator=(const MqttSubscriptionSlots& other) {
        if (this != &other) {
            clear();
            copyFrom(other);
        }
        return *this;
    }
    size_t size() const { return _capacity; }
    bool empty() const { return _capacity == 0; }
    void clear() {
        _blocks.clear();
        _capacity = 0;
    }
    void growTo(size_t slots) {
        while (_capacity < slots) {
            _blocks.emplace_back(new MqttBrokerSubscription[kBlock]);
            _capacity += kBlock;
        }
    }
    void growFor(size_t needed, size_t most) {
        if (needed <= _capacity) return;
        growTo(needed < most ? needed : most);
    }
    MqttBrokerSubscription& operator[](size_t index) { return _blocks[index / kBlock][index % kBlock]; }
    const MqttBrokerSubscription& operator[](size_t index) const { return _blocks[index / kBlock][index % kBlock]; }

private:
    void copyFrom(const MqttSubscriptionSlots& other) {
        growTo(other._capacity);
        for (size_t i = 0; i < other._capacity; i++) (*this)[i] = other[i];
    }
    std::vector<std::unique_ptr<MqttBrokerSubscription[]>> _blocks;
    size_t _capacity = 0;
};

class MqttBrokerSession {
public:
    // Sized once, at startup. A broker that grew these per client would do its
    // allocating exactly when it is busiest.
    // `reserveNow` false defers reserving the slots until first use; see
    // MqttBrokerConfig::reserveUpFront.
    void configure(size_t maxSubscriptions, size_t maxQueued, bool reserveNow = true);
    // Its own subscription limit (a deep-queue login's): slots grow to it as
    // it subscribes; never below what it holds.
    void setSubscriptionLimit(size_t most) {
        _maxSubscriptions = most > _subscriptionsUsed ? most : _subscriptionsUsed;
    }

    // A counter the session bumps whenever its SUBSCRIPTIONS change.
    //
    // The broker keeps a routing index and has to know when it is stale. It
    // could set a flag at each call site that adds or removes a subscription -
    // and a missed one would mean a message silently not delivered to a
    // client that was subscribed to it, which is the worst thing this library
    // could do. So the session bumps it itself, at the only three places
    // subscriptions can change, and the broker compares one integer.
    void attachSubscriptionRevision(uint32_t* revision) { _revision = revision; }

#if defined(MQTT_PLATFORM_HOST)
    // The broker's identifier index, which this session keeps up to date as
    // its identity changes in adopt() and release(). See MqttSessionIndex.h.
    void attachIndex(MqttSessionIndex* index, uint32_t self) { _index = index; _self = self; }
    // The broker's routing index, which this session tells about every filter
    // it gains and loses. See MqttRouteIndex.h.
    void attachRoutes(MqttRouteIndex* routes) { _routes = routes; }

    // What the permission hook gave this session at its CONNECT, handed back
    // with every request about it (MqttBrokerRequest::context). Ends with
    // the session.
    std::shared_ptr<const void> authContext;

    // Marks a subscription narrowed, or not (MqttBrokerRequest::narrow).
    void setNarrowed(const MqttSpan& filter, bool narrowed);

    // A session store, told of every change from here on; see
    // MqttSessionJournal.h. Null: nobody is told.
    void attachJournal(MqttSessionJournal* journal) { _journal = journal; }

    // Told when a delivery with a confirm id ends (MqttBrokerConfirmFn).
    void attachConfirm(MqttBrokerConfirmFn handler, void* context) {
        _confirm = handler;
        _confirmContext = context;
    }

    // What only the broker sees change: the record itself (connected or not,
    // expiry, Will), and a delivery's exchange moving on.
    void journalChanged() { if (_journal && _inUse) _journal->sessionChanged(*this); }
    void journalDelivery(MqttBrokerDelivery& entry) {
        if (_journal && _inUse && entry.qos > MQ_QOS_0) entry.keptAfter = _journal->deliveryChanged(*this, entry);
    }
    bool journaling() const { return _journal != nullptr; }
    // Whether the journal has kept the entry's last change, so it may go out.
    bool journalKept(const MqttBrokerDelivery& entry) const {
        return _journal == nullptr || entry.keptAfter == 0 || entry.keptAfter <= _journal->kept();
    }

    // RESTORING a session a store kept: a message put back under the sequence
    // it had, so the store and the queue go on naming it the same way, and a
    // QoS 2 identifier held again. Told to nobody - it is what the store has.
    bool restoreDelivery(const MqttBrokerDelivery& message);
    void restoreInbound(uint16_t packetId);
#endif

    void adopt(const MqttSpan& clientId);
    void release();

    bool inUse() const { return _inUse; }
    const std::string& clientId() const { return _clientId; }
    bool matchesClientId(const MqttSpan& clientId) const;

    // --- Subscriptions ---
    //
    // Returns the granted QoS, or 0x80 / a 5.0 reason code on refusal. A
    // filter already subscribed is REPLACED rather than added
    // [V5:MQTT-3.8.4-3]: "If a Server receives a SUBSCRIBE packet containing a
    // Topic Filter that is identical to a Non-shared Subscription's Topic
    // Filter for the current Session, then it MUST replace that existing
    // Subscription with a new Subscription." Whether it existed already is
    // reported, because Retain Handling 1 turns on exactly that question.
    bool addSubscription(const MqttSpan& filter, uint8_t options,
                         uint32_t subscriptionId, bool& replacedExisting);

    bool removeSubscription(const MqttSpan& filter);
    size_t subscriptionCount() const;
    const MqttBrokerSubscription* subscriptionAt(size_t index) const;
    void clearSubscriptions();

    // --- Retained messages owed to new subscriptions ---
    //
    // owe: the subscription at `index` is to be sent the retained messages
    // matching it, from the start of the store. progress: the walk got to
    // `next`, or finished. retainedOwed(): how many subscriptions are still
    // owed some, so the broker can skip the question in one comparison.
    void oweRetained(size_t index, uint32_t storedUpTo);
    void retainedProgress(size_t index, size_t next, bool finished);
    size_t retainedOwed() const { return _retainedOwed; }
    // The last walk stopped because the next message did not fit - the
    // queue's slots, or its bytes or the broker's total bytes, which
    // queueFull() cannot judge for a message it has not seen. The broker
    // retries on this connection's own traffic and on the deadline sweep, not
    // on every pass: a pass that cannot make progress must not keep the
    // thread from sleeping.
    bool retainedBlocked() const { return _retainedBlocked; }
    void setRetainedBlocked(bool blocked) { _retainedBlocked = blocked; }
    // Whether a message whose topic and payload are `bytes` fits the byte
    // budgets (as the memory it would hold), without counting a drop when it
    // does not.
    bool budgetAllows(size_t bytes) const;

    // --- The delivery queue ---
    bool enqueue(const MqttBrokerDelivery& message);

    // A slot to BUILD a delivery in, rather than a copy of one already built.
    //
    // route() used to construct a MqttBrokerDelivery on the stack, fill its
    // topic and payload, and hand it to enqueue() - which copy-assigned the
    // whole thing into a slot. That is two copies of topic and payload per
    // subscriber per message, and the stack temporary's buffers were
    // allocated and freed every time round.
    //
    // Reserving the slot first and filling it in place makes it one copy, into
    // a buffer the slot already owns, with no allocation at all once a queue
    // has been round once. commitDelivery() is what makes it ordered; until
    // then the slot is in use but has no sequence, and nothing looks at it.
    // `bytes`: what the message will hold - refused, and counted as dropped,
    // when it would take the session or the broker past its byte budget.
    MqttBrokerDelivery* reserveDelivery(size_t bytes = 0);
    void commitDelivery(MqttBrokerDelivery& entry);

    // EVERY QUEUED MESSAGE IS ALSO BYTES. The queue's depth was its only
    // bound, and each entry holds its own copy of the payload: 64 messages of
    // 64 kB for each of a few thousand sessions - offline ones fill as well -
    // is gigabytes. `perSession` caps one session, `totalMax` all of them
    // together through the broker's `total`; 0 = no cap.
    //
    // ON A HOST THE BYTES ARE ITS MEMORY: the slot a message takes, its topic,
    // payload and properties as the buffers that hold them, and what the
    // allocator adds to each. Topic and payload alone counted a 100-byte
    // message as about 100 while it held about 600, so a cap bounded a sixth
    // of what it said. On a board, its topic and payload (its slots are
    // reserved at start, whatever is queued).
    void limitQueueBytes(size_t perSession, size_t* total, size_t totalMax) {
        _maxQueuedBytes = perSession;
        _queuedBytesTotal = total;
        _maxQueuedBytesTotal = totalMax;
    }
    size_t queuedBytes() const { return _queuedBytes; }
    // Delivery slots it holds now, used or not (0: none - an idle session).
    size_t queueSlots() const { return _queue.size(); }
#if defined(MQTT_PLATFORM_HOST)
    // Messages queued now, here and - through `total` - in every session.
    void attachQueuedCount(size_t* total) { _queuedCountTotal = total; }
    size_t queuedCount() const { return _queuedCount; }

    // BEHIND, BUT KEEPING UP: its queue nine-tenths full while its connection
    // still takes what it is sent. What the broker holds a publisher back for
    // - not reading its next PUBLISH, not taking a forwarded one - rather than
    // filling this queue and dropping the rest. `total` counts them across the
    // broker's sessions, so nothing is checked while none is. A session whose
    // connection has taken nothing for a while is a slow consumer, not this:
    // its own messages are refused at its limit, and nobody waits for it.
    void attachCongestedCount(size_t* total) { _congestedTotal = total; }
    bool congested() const { return _congested; }
    mq_time_t lastSentAt = 0;           // the last delivery its connection took
    // The cap on messages held, changed while the broker runs. Lowered, the
    // queue keeps what it holds and refuses (and counts) new messages until it
    // is under the cap; raised, it grows to it as a backlog needs - reserved up
    // front, now, between two polls, where nothing holds one of its entries.
    void setQueueLimit(size_t maxQueued);
#endif
    // Done with an entry, however it ended - delivered, acknowledged, expired
    // or dropped. Its bytes go back to the budget, and a payload buffer that
    // grew large is given back rather than kept for the next message.
    void discard(MqttBrokerDelivery& entry);
    size_t queued() const;
    size_t queuedExtent() const { return _queueExtent; }
    size_t queueCapacity() const { return _maxQueued; }
    bool queueFull() const;

    // The next message that has not gone out. Oldest first: a broker that
    // delivered out of order would break every command/acknowledgement pattern
    // built on it, and MQTT's ordering guarantee [V5:4.6] is per topic in the
    // order received.
    // `allowQos12` false considers only QoS 0 entries.
    //
    // [V5:MQTT-4.6.0-6] requires order to be kept "for the same Topic AND
    // QoS", so passing over a QoS>0 entry that has no quota to send a QoS 0
    // one behind it keeps every ordering the standard asks for. Without this,
    // one unacknowledged setpoint silenced a telemetry stream completely -
    // which deliverQueued()'s own comment said it did not.
    //
    // A HOST'S IDLE QUEUE IS GIVEN BACK here: when nothing is queued and
    // nothing has been for kQueueIdleReleaseMs, its slots go - a subscriber
    // connected for days and sent something once an hour held them all along.
    // Here because nothing points into the queue when this finds nothing to
    // send; the next message makes the first block again.
    MqttBrokerDelivery* nextUnsent(bool allowQos12 = true);
#if defined(MQTT_PLATFORM_HOST)
    static const uint32_t kQueueIdleReleaseMs = 5000;
#endif
    MqttBrokerDelivery* findByPacketId(uint16_t packetId);
    MqttBrokerDelivery* deliveryAt(size_t index);
    void releaseDelivery(uint16_t packetId);
    void markAllUnsent();

    // A PUBREL may be owed (a PUBREC arrived, or a reconnect resumed a QoS 2
    // exchange): the delivery path looks for one only while this is set, and
    // clears it when its look finds none.
    void notePubrelOwed() { _mayOwePubrel = true; }
    bool mayOwePubrel() const { return _mayOwePubrel; }
    void noPubrelOwed() { _mayOwePubrel = false; }

    // --- Packet identifiers, per session [V5:MQTT-2.2.1-3] ---
    uint16_t allocatePacketId();
    // For this delivery: its slot plus one when that is free - always, unless
    // a restored session brought identifiers of its own - else the next free.
    uint16_t allocatePacketId(const MqttBrokerDelivery& entry);
    void releasePacketId(uint16_t packetId);
    bool packetIdInUse(uint16_t packetId) const;

    // --- Inbound QoS 2, method A [V5:4.3.3] ---
    //
    // The identifier is recorded when the PUBLISH is accepted and the message
    // is forwarded once. A second PUBLISH carrying the same identifier is
    // acknowledged but NOT forwarded again, which is what "exactly once" means
    // from this side.
    bool rememberInbound(uint16_t packetId);
    bool inboundKnown(uint16_t packetId) const;
    void forgetInbound(uint16_t packetId);
    void clearInbound();

    // --- Lifetime ---
    bool connected = false;

    // The user name the current connection logged in with ("" for none),
    // set at each CONNECT. Passed with every PUBLISH and SUBSCRIBE the hook is
    // asked about, so a permission can depend on who is asking - and so a
    // login that is revoked can have its connections found.
    std::string userName;

    // Sets userName, and keeps the broker's count of sessions per login
    // (attachLoginCounts) right: the one place a session changes hands.
    void setOwner(const std::string& name) {
        if (name == userName) return;
        if (_loginCounts) {
            if (!userName.empty()) {
                auto found = _loginCounts->find(userName);
                if (found != _loginCounts->end() && --found->second == 0) _loginCounts->erase(found);
            }
            if (!name.empty()) (*_loginCounts)[name]++;
        }
        userName = name;
    }
    void attachLoginCounts(std::unordered_map<std::string, uint32_t>* counts) { _loginCounts = counts; }

#if defined(MQTT_PLATFORM_HOST)
    // The broker's count of sessions held, and of those a connection through
    // a listener with its own pool made (MqttBrokerConfig::listenerRoom), kept
    // right as sessions are adopted, marked and released.
    void attachHeldCounts(size_t* held, size_t* pooled) {
        _heldCount = held;
        _pooledCount = pooled;
    }
    // Made through such a listener: counted against its room, not maxSessions.
    // Its queue is a deep one (MqttBrokerConfig::deepQueueLogins): kept when
    // the broker's limits change for every other session.
    bool deepQueue = false;
    // SHARD-LOCAL (MqttBrokerConfig::shardLocalLogins): it is sent only what
    // is published on this shard, and its filters are not told to the others.
    // Set before its first subscription and never while it has one - what was
    // added one way is removed the same way.
    bool shardLocal = false;
    void setPooled(bool pooled) {
        if (pooled == _pooled) return;
        _pooled = pooled;
        if (_pooledCount == nullptr) return;
        if (pooled) (*_pooledCount)++;
        else if (*_pooledCount > 0) (*_pooledCount)--;
    }
    bool pooled() const { return _pooled; }
#endif

    // How many retained topics its login may hold (MqttBrokerRetainedStore's
    // quota), as the authorise hook said at CONNECT; 0 = no limit.
    uint32_t retainedLimit = 0;

    // Which connection slot serves this session while it is connected, or
    // kNoConnection. Kept so that a broker can find the connection from the
    // session without walking every slot - which it used to do on every
    // takeover, and which an event-driven broker must do on every delivery,
    // to wake the connection that now has something to send.
    static const uint32_t kNoConnection = 0xFFFFFFFFu;
    uint32_t connectionSlot = kNoConnection;

#if defined(MQTT_PLATFORM_HOST)
    // The event-driven broker's deadlines for this session: its Will Delay
    // and its expiry. Armed when the session goes offline, cancelled when it
    // comes back. A board's broker walks its sessions instead and carries
    // neither.
    MqttTimer willTimer;
    MqttTimer expiryTimer;
#endif

    // [V5:3.1.2.11.2] 0 means the session ends when the connection does;
    // 0xFFFFFFFF means it does not end. At 3.1.1 there is no interval at all,
    // so Clean Session 0 is stored here as "never expires" and Clean Session 1
    // as zero - which is precisely what that version's two behaviours are.
    uint32_t expiryInterval = 0;
    mq_time_t offlineSince = 0;

    bool hasExpired(mq_time_t now) const;

    MqttBrokerWill will;

    // The version the session was created at. A session resumed by a CONNECT
    // at a different version is not the same session in any useful sense - the
    // subscriptions carry options 3.1.1 cannot express - so the broker starts
    // a clean one and says so.
    MqttVersion version = MqttVersion::V5;

    // Diagnostics, and what the tests assert on.
    uint32_t messagesDelivered = 0;
    uint32_t messagesDropped = 0;

#if defined(MQTT_PLATFORM_HOST)
    // What it has said and been sent, since the session began - kept across a
    // clean start by the same client and login - so an application can tell
    // whether a device is talking (Admin.ListSessions). The connection that
    // is up adds its own bytes and last packet while it lasts
    // (MqttBroker::describeSessions); they are folded in here when it goes.
    // 48 bytes a session.
    struct Traffic {
        uint64_t messagesIn = 0;              // PUBLISHes it sent
        uint64_t messagesOut = 0;             // PUBLISHes it was sent
        uint64_t bytesIn = 0, bytesOut = 0;   // its connections that have ended
        uint64_t lastActivityMs = 0;          // UTC ms of its last packet, as its last connection ended; 0: none
        uint32_t connects = 0;                // CONNECTs that took it: more than one, it has reconnected
    };
    Traffic traffic;
#endif

private:
    bool _inUse = false;
    std::string _clientId;

    // THE LIVE SUBSCRIPTIONS ARE KEPT AT THE FRONT, WITH NO HOLES.
    //
    // The broker walks every session's subscriptions for every message it
    // routes, so a hole is not free: with the default thirty-two slots and
    // one filter in use, thirty-one of every thirty-two loads on the hot
    // path were of an empty slot. Measured at five hundred sessions that was
    // 64 ns per session per message against 10 ns compacted - the scan cost
    // six times more than the work. removeSubscription() therefore moves the
    // last entry into the gap rather than leaving one.
    //
    // Nothing may hold a subscription index across a removal. MQTT gives no
    // meaning to the order of a session's filters ([V5:3.8.4] speaks of the
    // set, never a sequence), so moving one is invisible from the wire.
    size_t _maxSubscriptions = 0;
    size_t _maxQueued = 0;
    // Reserve the arrays on first use (MqttBrokerConfig::reserveUpFront false).
    // The subscriptions ALL AT ONCE when they are reserved, never grown
    // afterwards: the broker holds pointers into them while it works, and an
    // array that moved under them would leave those pointing at freed memory.
    // The queue the same on a board; on a host, its first block, and more as
    // freeSlot() needs them - blocks never move (MqttDeliverySlots).
    // A host's grow a block at a time instead (MqttSubscriptionSlots): blocks
    // never move either, so the pointers stay good, and a session pays for
    // the subscriptions it has, not for the most it may have - all of them
    // at once was 128 bytes a slot, 13 GB for 100,000 sessions allowed 1,024.
    void reserveSubscriptions() { _subscriptions.growFor(_subscriptionsUsed + 1, _maxSubscriptions); }
    void reserveQueue() {
#if defined(MQTT_PLATFORM_HOST)
        if (_queue.empty()) _queue.growTo(_maxQueued < MqttDeliverySlots::kFirstBlock ? _maxQueued : MqttDeliverySlots::kFirstBlock);
#else
        if (_queue.empty()) _queue.growTo(_maxQueued);
#endif
    }
    // The first free slot - on a host, a new block's when every one is taken
    // and the queue is under its limit - and its index. Null when full.
    MqttBrokerDelivery* freeSlot(size_t& index);
    bool _reservedUpFront = false;
    MqttSubscriptionSlots _subscriptions;
    size_t _subscriptionsUsed = 0;
    uint32_t* _revision = nullptr;
#if defined(MQTT_PLATFORM_HOST)
    MqttSessionIndex* _index = nullptr;
    MqttRouteIndex* _routes = nullptr;
    uint32_t _self = 0;
    MqttSessionJournal* _journal = nullptr;
    MqttBrokerConfirmFn _confirm = nullptr;
    void* _confirmContext = nullptr;
#endif
    void bumpRevision() { if (_revision) (*_revision)++; }
    MqttDeliverySlots _queue;
    size_t _queuedBytes = 0;
    std::unordered_map<std::string, uint32_t>* _loginCounts = nullptr;
#if defined(MQTT_PLATFORM_HOST)
    size_t* _heldCount = nullptr;
    size_t* _pooledCount = nullptr;
    bool _pooled = false;
#endif
    size_t _maxQueuedBytes = 0;
    size_t* _queuedBytesTotal = nullptr;
#if defined(MQTT_PLATFORM_HOST)
    size_t _queuedCount = 0;
    size_t* _queuedCountTotal = nullptr;
#endif
    size_t _maxQueuedBytesTotal = 0;
    bool withinBudget(size_t bytes) const;
    void charge(MqttBrokerDelivery& entry);
#if defined(MQTT_PLATFORM_HOST)
    void releaseIdleQueue();
    mq_time_t _queueIdleSince = 0;        // 0: not idle (or not looked at since)
#endif
    size_t _retainedOwed = 0;
    bool _retainedBlocked = false;

    // NO LIVE DELIVERY SITS AT OR ABOVE THIS INDEX.
    //
    // Every queue operation - enqueue, nextUnsent, findByPacketId,
    // packetIdInUse, the PUBREL scan - walked all maxQueuedPerSession slots,
    // which is 64 by default and mostly empty. An idle connection paid over a
    // hundred slot visits per poll for nothing, and allocatePacketId() was
    // worse than that: an O(64) loop calling an O(64) packetIdInUse(), so up
    // to ~4,160 visits across a 15 kB array for one identifier.
    //
    // An upper bound is enough to fix all of them and is far simpler to keep
    // honest than a live count: enqueue() raises it, and the scans lower it
    // when they notice trailing slots are free. It may lag high - that costs
    // a few wasted iterations and nothing else - but it can never lag low,
    // which is the only direction that would lose a delivery.
    size_t _queueExtent = 0;

    std::vector<uint16_t> _inbound;

    uint16_t _nextPacketId = 1;
    uint64_t _nextSequence = 1;

#if defined(MQTT_PLATFORM_HOST)
    bool _congested = false;
    size_t* _congestedTotal = nullptr;
    void updateCongestion();
#endif

    // NOTHING ON THE DELIVERY PATH WALKS THE QUEUE.
    //
    // nextUnsent() walked every slot for the lowest unsent sequence, freeSlot()
    // from the first slot for a free one, allocatePacketId() the queue once
    // per candidate, findByPacketId() it for every acknowledgement, and the
    // PUBREL check it again before each send: five walks a message, so a
    // subscriber with a deep queue - a busy one - was the slowest. Now:
    //
    //   _unsent      each class's unsent deliveries in sequence order, QoS 0
    //                and QoS 1/2 apart (a QoS 0 one may pass a QoS 1 one that
    //                has no quota, [V5:MQTT-4.6.0-6]). Entries go stale when
    //                sent or discarded and are dropped from the front; the
    //                (slot, sequence) pair tells a stale one from a reused slot.
    //                Rebuilt once after markAllUnsent() or a restore.
    //   _freeSlots   slots discard() freed, checked when taken.
    //   _foreignIds  deliveries whose identifier is not their slot plus one (a
    //                restored session, or the slot's own taken): only while
    //                there are any does an identifier need a walk.
    struct QueueOrder {
        uint32_t slot;
        uint64_t sequence;
    };
    // A vector read from `head`, compacted when half of it is spent: empty, it
    // allocates nothing - a std::deque allocated its map in every one of a
    // server's 100,000 reserved sessions, about 110 MB for nothing.
    struct OrderList {
        std::vector<QueueOrder> items;
        size_t head = 0;
        bool empty() const { return head == items.size(); }
        const QueueOrder& front() const { return items[head]; }
        void pop_front() {
            if (++head == items.size()) {
                items.clear();
                head = 0;
            } else if (head >= 64 && head * 2 >= items.size()) {
                items.erase(items.begin(), items.begin() + (std::ptrdiff_t)head);
                head = 0;
            }
        }
        void push_back(const QueueOrder& order) { items.push_back(order); }
        void clear() {
            std::vector<QueueOrder>().swap(items);
            head = 0;
        }
    };
    OrderList _unsent[2];
    std::vector<uint32_t> _freeSlots;
    size_t _foreignIds = 0;
    bool _orderStale = false;
    bool _mayOwePubrel = false;
    void ordered(const MqttBrokerDelivery& entry);
    void rebuildOrder();
    bool orderValid(const QueueOrder& order) const;

    int indexOfSubscription(const MqttSpan& filter) const;
};

