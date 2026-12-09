// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

#include "MqttBrokerSession.h"

#include <algorithm>


#include <string.h>
#include "../MqttNoExcept.h"

namespace {

std::string toString(const MqttSpan& span) {
    if (span.data == nullptr || span.length == 0) return std::string();
    return std::string((const char*)span.data, (size_t)span.length);
}

bool spanEqualsString(const MqttSpan& span, const std::string& text) {
    if (span.length != text.size()) return false;
    if (span.length == 0) return true;
    return memcmp(span.data, text.data(), text.size()) == 0;
}

} // namespace

// =============================================================================
// LIFETIME
// =============================================================================

void MqttBrokerSession::configure(size_t maxSubscriptions, size_t maxQueued,
                                  bool reserveNow) {
    if (maxSubscriptions == 0) maxSubscriptions = 1;
    if (maxQueued == 0) maxQueued = 1;
    _maxSubscriptions = maxSubscriptions;
    _maxQueued = maxQueued;

    _subscriptions.clear();
    _subscriptionsUsed = 0;
    _queue.release();
    _queueExtent = 0;
    _inbound.clear();
    _reservedUpFront = reserveNow;
    if (reserveNow) {
        _subscriptions.growTo(maxSubscriptions);
        _queue.growTo(maxQueued);
        _inbound.reserve(maxQueued);
    } else {
        // Truly empty, not merely cleared: a reconfigure must give the memory
        // back, which is the point of not reserving.
        _subscriptions.clear();
        std::vector<uint16_t>().swap(_inbound);
    }
}

void MqttBrokerSession::adopt(const MqttSpan& clientId) {
#if defined(MQTT_PLATFORM_HOST)
    // An identity being replaced leaves the index first, or the old name
    // would go on finding this slot.
    if (_inUse && _index) _index->erase(_self);
    // Its session has ended. What is cleared below went with it, so a store
    // is told once, not item by item.
    if (_inUse && _journal) _journal->sessionEnded(_clientId);
    MqttSessionJournal* const journal = _journal;
    _journal = nullptr;
    if (!_inUse && _heldCount) (*_heldCount)++;
    setPooled(false);           // a new identity: whoever made it says again
#endif
    _inUse = true;
    _clientId = toString(clientId);
#if defined(MQTT_PLATFORM_HOST)
    if (_index) {
        _index->markTaken(_self);
        _index->insert(_self);
    }
#endif
    _nextPacketId = 1;
    _nextSequence = 1;
#if defined(MQTT_PLATFORM_HOST)
    authContext.reset();
#endif
    connected = false;
    expiryInterval = 0;
    offlineSince = 0;
    messagesDelivered = 0;
    messagesDropped = 0;
#if defined(MQTT_PLATFORM_HOST)
    traffic = Traffic();
#endif
    will.clear();
    clearSubscriptions();
#if defined(MQTT_PLATFORM_HOST)
    shardLocal = false;      // after its filters left the way they came
#endif
    clearInbound();
    for (size_t index = 0; index < _queue.size(); index++) discard(_queue[index]);
    _queueExtent = 0;
#if defined(MQTT_PLATFORM_HOST)
    _journal = journal;
#endif
}

void MqttBrokerSession::release() {
#if defined(MQTT_PLATFORM_HOST)
    // While the identifier is still here to be found and removed.
    if (_inUse && _index) {
        _index->erase(_self);
        _index->giveBack(_self);
    }
    if (_inUse && _journal) _journal->sessionEnded(_clientId);
    MqttSessionJournal* const journal = _journal;
    _journal = nullptr;
    if (_inUse && _heldCount && *_heldCount > 0) (*_heldCount)--;
    setPooled(false);
#endif
    if (_inUse) setOwner(std::string());
    _inUse = false;
    _clientId.clear();
    connected = false;
    userName.clear();
    retainedLimit = 0;
#if defined(MQTT_PLATFORM_HOST)
    authContext.reset();
#endif
    connectionSlot = kNoConnection;
    will.clear();
    clearSubscriptions();
#if defined(MQTT_PLATFORM_HOST)
    shardLocal = false;      // after its filters left the way they came
#endif
    clearInbound();
    for (size_t index = 0; index < _queue.size(); index++) discard(_queue[index]);
    _queueExtent = 0;
#if defined(MQTT_PLATFORM_HOST)
    _journal = journal;
#endif
}

bool MqttBrokerSession::matchesClientId(const MqttSpan& clientId) const {
    return _inUse && spanEqualsString(clientId, _clientId);
}

bool MqttBrokerSession::hasExpired(mq_time_t now) const {
    if (!_inUse || connected) return false;

    // [V5:3.1.2.11.2] 0xFFFFFFFF means the Session does not expire.
    if (expiryInterval == 0xFFFFFFFFu) return false;

    // Seconds on the wire, milliseconds on the clock. The elapsed time is
    // divided down rather than the interval multiplied up, because the latter
    // overflows a 32-bit millisecond count at 49.7 days and a plant's session
    // expiry is very often a week.
    return (mq_elapsed(offlineSince, now) / 1000u) >= expiryInterval;
}

// =============================================================================
// SUBSCRIPTIONS
// =============================================================================

int MqttBrokerSession::indexOfSubscription(const MqttSpan& filter) const {
    for (size_t index = 0; index < _subscriptionsUsed; index++) {
        if (spanEqualsString(filter, _subscriptions[index].filter)) return (int)index;
    }
    return -1;
}

bool MqttBrokerSession::addSubscription(const MqttSpan& filter, uint8_t options,
                                        uint32_t subscriptionId,
                                        bool& replacedExisting) {
    replacedExisting = false;

    int slot = indexOfSubscription(filter);
    if (slot >= 0) {
        // [V5:MQTT-3.8.4-3] An identical Topic Filter REPLACES the existing
        // subscription; the message queue is NOT emptied by that replacement.
        replacedExisting = true;
    } else {
        if (_subscriptionsUsed >= _maxSubscriptions) return false;   // no room
        reserveSubscriptions();
        slot = (int)_subscriptionsUsed++;
    }

    bumpRevision();
    MqttBrokerSubscription& entry = _subscriptions[(size_t)slot];
    if (entry.retainedOwed) _retainedOwed--;    // a replacement starts over
    entry = MqttBrokerSubscription();
    entry.filter = toString(filter);
    entry.options = options;
    entry.subscriptionId = subscriptionId;

    // A shared subscription routes on the filter INSIDE the "$share/name/"
    // prefix. Matching on the whole thing would mean no message ever matched,
    // which is a failure that looks exactly like a misconfigured client.
    MqttSpan shareName;
    MqttSpan inner;
    if (mq_isSharedFilter(filter) && mq_splitSharedFilter(filter, shareName, inner)) {
        entry.shareName = toString(shareName);
        entry.effective = toString(inner);
    } else {
        entry.effective = entry.filter;
    }

#if defined(MQTT_PLATFORM_HOST)
    // A replacement keeps its filter text, so its place in the routing index
    // is unchanged; only a new filter is added.
    if (_routes && !replacedExisting) {
        _routes->add(_self, entry.effective, !shardLocal || entry.shared());
        if (entry.shared()) _routes->shareMembership(entry.shareName, entry.effective, +1);
    }
    if (_journal) _journal->subscriptionAdded(*this, entry);
#endif
    return true;
}

bool MqttBrokerSession::removeSubscription(const MqttSpan& filter) {
    const int index = indexOfSubscription(filter);
    if (index < 0) return false;

    // Close the gap by moving the last live entry into it, so the front of
    // the array stays dense. Removing the last one is the same statement
    // with the move as a self-assignment, which is why there is no branch.
    bumpRevision();
#if defined(MQTT_PLATFORM_HOST)
    if (_routes) {
        const MqttBrokerSubscription& leaving = _subscriptions[(size_t)index];
        _routes->remove(_self, leaving.effective, !shardLocal || leaving.shared());
        if (leaving.shared()) _routes->shareMembership(leaving.shareName, leaving.effective, -1);
    }
#endif
#if defined(MQTT_PLATFORM_HOST)
    if (_journal) _journal->subscriptionRemoved(*this, _subscriptions[(size_t)index].filter);
#endif
    if (_subscriptions[(size_t)index].retainedOwed) _retainedOwed--;
    const size_t last = --_subscriptionsUsed;
    _subscriptions[(size_t)index] = _subscriptions[last];
    _subscriptions[last] = MqttBrokerSubscription();
    return true;
}

#if defined(MQTT_PLATFORM_HOST)
void MqttBrokerSession::setNarrowed(const MqttSpan& filter, bool narrowed) {
    const int index = indexOfSubscription(filter);
    if (index >= 0) _subscriptions[(size_t)index].narrowed = narrowed;
}
#endif

size_t MqttBrokerSession::subscriptionCount() const {
    return _subscriptionsUsed;
}

const MqttBrokerSubscription* MqttBrokerSession::subscriptionAt(size_t index) const {
    if (index >= _subscriptionsUsed) return nullptr;
    return &_subscriptions[index];
}

void MqttBrokerSession::clearSubscriptions() {
    bumpRevision();
#if defined(MQTT_PLATFORM_HOST)
    if (_routes) {
        for (size_t index = 0; index < _subscriptionsUsed; index++) {
            const MqttBrokerSubscription& leaving = _subscriptions[index];
            _routes->remove(_self, leaving.effective, !shardLocal || leaving.shared());
            if (leaving.shared()) _routes->shareMembership(leaving.shareName, leaving.effective, -1);
        }
    }
#endif
    for (size_t index = 0; index < _subscriptions.size(); index++) {
        _subscriptions[index] = MqttBrokerSubscription();
    }
    _subscriptionsUsed = 0;
    _retainedOwed = 0;
    _retainedBlocked = false;
}

void MqttBrokerSession::oweRetained(size_t index, uint32_t storedUpTo) {
    if (index >= _subscriptionsUsed) return;
    MqttBrokerSubscription& entry = _subscriptions[index];
    if (!entry.retainedOwed) _retainedOwed++;
    entry.retainedOwed = true;
    entry.retainedNext = 0;
    entry.retainedUpTo = storedUpTo;
    entry.retainedDropMark = messagesDropped;
}

void MqttBrokerSession::retainedProgress(size_t index, size_t next, bool finished) {
    if (index >= _subscriptionsUsed) return;
    MqttBrokerSubscription& entry = _subscriptions[index];
    if (!entry.retainedOwed) return;
    if (finished) {
        entry.retainedOwed = false;
        _retainedOwed--;
    } else {
        entry.retainedNext = (uint32_t)next;
    }
}

// =============================================================================
// THE DELIVERY QUEUE
// =============================================================================

namespace {
#if defined(MQTT_PLATFORM_HOST)
// WHAT A QUEUED MESSAGE COSTS IN MEMORY (MqttBrokerSession::limitQueueBytes):
// the slot it takes, and each buffer it holds as allocated - its capacity,
// and the allocator's own bookkeeping beside it. An estimate the same on
// every allocator: about 16 bytes a block is what the common ones add.
const size_t kAllocOverhead = 16;
// A string's own room before it allocates (the library's short-string buffer).
size_t inlineString() {
    static const size_t room = std::string().capacity();
    return room;
}
size_t heapOf(const std::string& text) {
    return text.capacity() > inlineString() ? text.capacity() + 1 + kAllocOverhead : 0;
}
size_t heapOf(const std::vector<uint8_t>& bytes) {
    return bytes.capacity() != 0 ? bytes.capacity() + kAllocOverhead : 0;
}
size_t bytesOf(const MqttBrokerDelivery& entry) {
    size_t bytes = sizeof(MqttBrokerDelivery) + heapOf(entry.topic) + heapOf(entry.payload);
    const MqttOwnedProperties& p = entry.properties;
    bytes += heapOf(p.contentType) + heapOf(p.responseTopic) + heapOf(p.correlationData);
    if (p.user.capacity() != 0) {
        bytes += p.user.capacity() * sizeof(MqttOwnedProperties::UserProperty) + kAllocOverhead;
        for (const MqttOwnedProperties::UserProperty& u : p.user) bytes += heapOf(u.key) + heapOf(u.value);
    }
    return bytes;
}
// Before a message is built, from its topic and payload: the slot, and the
// two buffers they will take.
size_t costOf(size_t bytes) { return bytes + sizeof(MqttBrokerDelivery) + 2 * kAllocOverhead; }
#else
// A board's: the topic and payload copies. Its slots are reserved at start.
size_t bytesOf(const MqttBrokerDelivery& entry) { return entry.topic.size() + entry.payload.size(); }
size_t costOf(size_t bytes) { return bytes; }
#endif
// A payload buffer above this is given back when its entry is done with;
// below it, kept for the next message, as every slot always did.
const size_t kKeptPayloadBytes = 256;
} // namespace

bool MqttBrokerSession::withinBudget(size_t bytes) const {
    // A session holding nothing takes one message whatever its size: a message
    // larger than the per-session cap - the broker's max packet raised past it
    // - was refused by every session, idle ones too, so it reached nobody. Its
    // size is still bounded by the max packet, and the total cap still holds.
    if (_maxQueuedBytes != 0 && _queuedBytes != 0 && _queuedBytes + bytes > _maxQueuedBytes) return false;
    if (_queuedBytesTotal != nullptr && _maxQueuedBytesTotal != 0 &&
        *_queuedBytesTotal + bytes > _maxQueuedBytesTotal) {
        return false;
    }
    return true;
}

bool MqttBrokerSession::budgetAllows(size_t bytes) const { return withinBudget(costOf(bytes)); }

void MqttBrokerSession::charge(MqttBrokerDelivery& entry) {
    entry.charged = bytesOf(entry);
    _queuedBytes += entry.charged;
    if (_queuedBytesTotal) *_queuedBytesTotal += entry.charged;
#if defined(MQTT_PLATFORM_HOST)
    _queueIdleSince = 0;
    _queuedCount++;
    if (_queuedCountTotal) ++*_queuedCountTotal;
    updateCongestion();
#endif
}

#if defined(MQTT_PLATFORM_HOST)
void MqttBrokerSession::updateCongestion() {
    const bool nearFull = _queuedCount * 10 >= _maxQueued * 9 ||
                          (_maxQueuedBytes != 0 && _queuedBytes * 10 >= _maxQueuedBytes * 9);
    if (nearFull == _congested) return;
    _congested = nearFull;
    if (_congestedTotal) {
        if (nearFull) ++*_congestedTotal;
        else if (*_congestedTotal > 0) --*_congestedTotal;
    }
}
#endif

#if defined(MQTT_PLATFORM_HOST)
void MqttBrokerSession::setQueueLimit(size_t maxQueued) {
    _maxQueued = maxQueued ? maxQueued : 1;
    if (_reservedUpFront) _queue.growTo(_maxQueued);
}
#endif

void MqttBrokerSession::discard(MqttBrokerDelivery& entry) {
#if defined(MQTT_PLATFORM_HOST)
    if (_journal && entry.qos > MQ_QOS_0 && entry.sequence != 0) {
        _journal->deliveryRemoved(*this, entry.sequence);
    }
    // However it ended, whoever follows it is told.
    if (entry.confirm != 0 && _confirm) {
        _confirm(_confirmContext, entry.confirm,
                 entry.acknowledged ? MqttBrokerConfirm::Acknowledged : MqttBrokerConfirm::Lost, 0, 0);
    }
#endif
    if (entry.charged != 0) {
        _queuedBytes -= entry.charged < _queuedBytes ? entry.charged : _queuedBytes;
        if (_queuedBytesTotal) {
            *_queuedBytesTotal -= entry.charged < *_queuedBytesTotal ? entry.charged : *_queuedBytesTotal;
        }
#if defined(MQTT_PLATFORM_HOST)
        if (_queuedCount > 0) _queuedCount--;
        if (_queuedCountTotal && *_queuedCountTotal > 0) --*_queuedCountTotal;
        updateCongestion();
#endif
        entry.charged = 0;
    }
    if (entry.packetId != MQ_PACKET_ID_NONE && entry.packetId != entry.slot + 1 && _foreignIds > 0) {
        _foreignIds--;
    }
    entry.release();
    if (entry.payload.capacity() > kKeptPayloadBytes) std::vector<uint8_t>().swap(entry.payload);
    _freeSlots.push_back(entry.slot);
}

MqttBrokerDelivery* MqttBrokerSession::freeSlot(size_t& index) {
    reserveQueue();
    // A slot discard() freed, if it is still free (one may be listed twice).
    while (!_freeSlots.empty()) {
        index = _freeSlots.back();
        _freeSlots.pop_back();
        if (index < _queue.size() && !_queue[index].inUse()) {
            _queue[index].slot = (uint32_t)index;
            return &_queue[index];
        }
    }
    // Nothing is live at or above the extent.
    if (_queueExtent < _queue.size()) {
        index = _queueExtent;
        _queue[index].slot = (uint32_t)index;
        return &_queue[index];
    }
#if defined(MQTT_PLATFORM_HOST)
    // Every slot taken and the queue under its limit: another block.
    if (_queue.size() < _maxQueued) {
        index = _queue.size();
        _queue.growTo(2 * index < _maxQueued ? 2 * index : _maxQueued);
        _queue[index].slot = (uint32_t)index;
        return &_queue[index];
    }
#endif
    // A slot freed some other way than discard(): the walk, as it always was.
    for (index = 0; index < _queue.size(); index++) {
        if (!_queue[index].inUse()) {
            _queue[index].slot = (uint32_t)index;
            return &_queue[index];
        }
    }
    return nullptr;
}

MqttBrokerDelivery* MqttBrokerSession::reserveDelivery(size_t bytes) {
    reserveQueue();
#if defined(MQTT_PLATFORM_HOST)
    // A cap lowered while it runs: the slots are still there, the count is not.
    if (_queuedCount >= _maxQueued) {
        messagesDropped++;
        return nullptr;
    }
#endif
    if (!withinBudget(costOf(bytes))) {
        messagesDropped++;
        return nullptr;
    }
    size_t index = 0;
    MqttBrokerDelivery* entry = freeSlot(index);
    if (entry != nullptr) {
        entry->release();     // clean, and keeps the buffers it already grew
        if (index + 1 > _queueExtent) _queueExtent = index + 1;
        return entry;
    }
    // Full. Counted rather than ignored, exactly as enqueue() does.
    messagesDropped++;
    return nullptr;
}

void MqttBrokerSession::commitDelivery(MqttBrokerDelivery& entry) {
    entry.sequence = _nextSequence++;
    ordered(entry);
    charge(entry);
#if defined(MQTT_PLATFORM_HOST)
    journalDelivery(entry);
#endif
}

bool MqttBrokerSession::enqueue(const MqttBrokerDelivery& message) {
    reserveQueue();
    if (!withinBudget(bytesOf(message))) {
        messagesDropped++;
        return false;
    }
#if defined(MQTT_PLATFORM_HOST)
    if (_queuedCount >= _maxQueued) {        // its blocks may hold a few more than its limit
        messagesDropped++;
        return false;
    }
#endif
    size_t index = 0;
    if (MqttBrokerDelivery* entry = freeSlot(index)) {
        *entry = message;
        entry->slot = (uint32_t)index;      // the copy brought the source's
        entry->sequence = _nextSequence++;
        ordered(*entry);
        charge(*entry);
        if (index + 1 > _queueExtent) _queueExtent = index + 1;
#if defined(MQTT_PLATFORM_HOST)
        journalDelivery(*entry);
#endif
        return true;
    }
    // Full. Counted rather than ignored: a queue that silently drops is a
    // queue whose depth nobody ever discovers is wrong.
    messagesDropped++;
    return false;
}

size_t MqttBrokerSession::queued() const {
    size_t used = 0;
    for (size_t index = 0; index < _queueExtent; index++) {
        if (_queue[index].inUse()) used++;
    }
    return used;
}

bool MqttBrokerSession::queueFull() const {
    // Still the full array: "is there any room anywhere" is a question about
    // the whole queue, not about how deep it currently goes. A queue not yet
    // reserved has all of its room.
    //
    // And full when its bytes are spent: a queue that has slots but no byte
    // budget takes nothing, and a caller told otherwise - retained messages
    // still owed - would ask again on every pass.
    if (!withinBudget(costOf(1))) return true;
    if (_queue.empty()) return false;
#if defined(MQTT_PLATFORM_HOST)
    if (_queuedCount >= _maxQueued) return true;
    if (_queue.size() < _maxQueued) return false;      // room to grow
#endif
    for (size_t index = 0; index < _queue.size(); index++) {
        if (!_queue[index].inUse()) return false;
    }
    return true;
}

void MqttBrokerSession::ordered(const MqttBrokerDelivery& entry) {
    if (_orderStale) return;     // rebuilt from the slots at the next look
    QueueOrder order;
    order.slot = entry.slot;
    order.sequence = entry.sequence;
    _unsent[entry.qos > MQ_QOS_0 ? 1 : 0].push_back(order);
}

bool MqttBrokerSession::orderValid(const QueueOrder& order) const {
    if (order.slot >= _queue.size()) return false;
    const MqttBrokerDelivery& entry = _queue[order.slot];
    return entry.inUse() && !entry.sent && entry.sequence == order.sequence;
}

void MqttBrokerSession::rebuildOrder() {
    _unsent[0].clear();
    _unsent[1].clear();
    std::vector<QueueOrder> all;
    size_t foreign = 0;
    for (size_t index = 0; index < _queueExtent; index++) {
        const MqttBrokerDelivery& entry = _queue[index];
        if (!entry.inUse()) continue;
        if (entry.packetId != MQ_PACKET_ID_NONE && entry.packetId != entry.slot + 1) foreign++;
        if (entry.sent) continue;
        QueueOrder order;
        order.slot = (uint32_t)index;
        order.sequence = entry.sequence;
        all.push_back(order);
    }
    std::sort(all.begin(), all.end(),
              [](const QueueOrder& a, const QueueOrder& b) { return a.sequence < b.sequence; });
    for (const QueueOrder& order : all) {
        _unsent[_queue[order.slot].qos > MQ_QOS_0 ? 1 : 0].push_back(order);
    }
    _foreignIds = foreign;      // counted exactly, now and then
    _orderStale = false;
}

MqttBrokerDelivery* MqttBrokerSession::nextUnsent(bool allowQos12) {
    // The one place the extent is pulled back in, because this runs on the
    // delivery path and so is the scan that would otherwise keep paying for a
    // queue that was deep once and is not any more.
    while (_queueExtent > 0 && !_queue[_queueExtent - 1].inUse()) _queueExtent--;
    if (_orderStale) rebuildOrder();

    // Oldest first. [V5:4.6] requires messages on one topic to be delivered in
    // the order they were received, and the queue is filled in that order, so
    // "the earliest unsent entry" is the whole of the ordering rule - each
    // class's is the front of its list.
    for (OrderList& list : _unsent) {
        while (!list.empty() && !orderValid(list.front())) list.pop_front();
    }
    MqttBrokerDelivery* zero = _unsent[0].empty() ? nullptr : &_queue[_unsent[0].front().slot];
    MqttBrokerDelivery* higher =
        !allowQos12 || _unsent[1].empty() ? nullptr : &_queue[_unsent[1].front().slot];
    if (zero == nullptr && higher == nullptr) {
#if defined(MQTT_PLATFORM_HOST)
        releaseIdleQueue();
#endif
        return nullptr;
    }
    if (zero == nullptr) return higher;
    if (higher == nullptr) return zero;
    return higher->sequence < zero->sequence ? higher : zero;
}

#if defined(MQTT_PLATFORM_HOST)
void MqttBrokerSession::releaseIdleQueue() {
    // Nothing live anywhere (nextUnsent pulled the extent in to the last
    // slot in use), nothing counted, no retained messages about to come.
    if (_reservedUpFront || _queue.empty()) return;
    if (_queueExtent != 0 || _queuedCount != 0 || _retainedOwed != 0) {
        _queueIdleSince = 0;
        return;
    }
    const mq_time_t now = mq_millis();
    if (_queueIdleSince == 0) {
        _queueIdleSince = now != 0 ? now : 1;
        return;
    }
    if (mq_elapsed(_queueIdleSince, now) < kQueueIdleReleaseMs) return;
    _queue.release();
    std::vector<uint32_t>().swap(_freeSlots);
    _unsent[0].clear();
    _unsent[1].clear();
    _orderStale = false;
    _queueIdleSince = 0;
}
#endif

MqttBrokerDelivery* MqttBrokerSession::findByPacketId(uint16_t packetId) {
    if (packetId == MQ_PACKET_ID_NONE) return nullptr;
    // Its own slot, where the session gave it the identifier.
    const size_t slot = (size_t)packetId - 1;
    if (slot < _queue.size() && _queue[slot].inUse() && _queue[slot].packetId == packetId) {
        return &_queue[slot];
    }
    if (_foreignIds == 0) return nullptr;
    for (size_t index = 0; index < _queueExtent; index++) {
        MqttBrokerDelivery& entry = _queue[index];
        if (entry.inUse() && entry.packetId == packetId) return &entry;
    }
    return nullptr;
}

MqttBrokerDelivery* MqttBrokerSession::deliveryAt(size_t index) {
    if (index >= _queue.size()) return nullptr;
    return &_queue[index];
}

void MqttBrokerSession::releaseDelivery(uint16_t packetId) {
    MqttBrokerDelivery* entry = findByPacketId(packetId);
    if (entry) discard(*entry);
}

void MqttBrokerSession::markAllUnsent() {
    // After a reconnect everything in flight goes out again [V5:4.4]. A
    // half-finished QoS 2 exchange resumes at its PUBREL rather than its
    // PUBLISH, so those keep their `sent` flag - re-sending the PUBLISH there
    // would restart an exchange the peer has already half completed.
    for (size_t index = 0; index < _queueExtent; index++) {
        MqttBrokerDelivery& entry = _queue[index];
        if (!entry.inUse()) continue;
        if (entry.awaitingPubcomp) {
            entry.pubrelOwed = true;
            _mayOwePubrel = true;
        } else {
            entry.sent = false;
        }
    }
    _orderStale = true;
}

// =============================================================================
// PACKET IDENTIFIERS
// =============================================================================

bool MqttBrokerSession::packetIdInUse(uint16_t packetId) const {
    if (packetId == MQ_PACKET_ID_NONE) return true;
    for (size_t index = 0; index < _queueExtent; index++) {
        if (_queue[index].inUse() && _queue[index].packetId == packetId) return true;
    }
    return false;
}

uint16_t MqttBrokerSession::allocatePacketId() {
    // [V5:MQTT-2.2.1-3] Non-zero and currently unused. The search is bounded
    // by the queue depth rather than by the 65,535-value space, because at
    // most that many identifiers can be taken - so this cannot spin.
    for (size_t tried = 0; tried <= _queue.size(); tried++) {
        const uint16_t candidate = _nextPacketId;
        _nextPacketId = (uint16_t)(_nextPacketId == MQ_PACKET_ID_MAX
                                       ? 1 : _nextPacketId + 1);
        if (candidate != MQ_PACKET_ID_NONE && !packetIdInUse(candidate)) {
            return candidate;
        }
    }
    return MQ_PACKET_ID_NONE;
}

uint16_t MqttBrokerSession::allocatePacketId(const MqttBrokerDelivery& entry) {
    const uint32_t own = entry.slot + 1;
    if (own <= MQ_PACKET_ID_MAX && (_foreignIds == 0 || !packetIdInUse((uint16_t)own))) {
        return (uint16_t)own;
    }
    // Taken by a restored identifier: any free one, counted as foreign (an
    // over-count, if the send then fails, only costs walks until the next
    // exact count in rebuildOrder()).
    const uint16_t id = allocatePacketId();
    if (id != MQ_PACKET_ID_NONE) _foreignIds++;
    return id;
}

void MqttBrokerSession::releasePacketId(uint16_t packetId) {
    releaseDelivery(packetId);
}

// =============================================================================
// INBOUND QoS 2
// =============================================================================

bool MqttBrokerSession::rememberInbound(uint16_t packetId) {
    if (inboundKnown(packetId)) return false;
    if (_inbound.size() >= _maxQueued) return false;
    _inbound.push_back(packetId);
#if defined(MQTT_PLATFORM_HOST)
    if (_journal) _journal->inboundChanged(*this, packetId, true);
#endif
    return true;
}

bool MqttBrokerSession::inboundKnown(uint16_t packetId) const {
    for (uint16_t entry : _inbound) {
        if (entry == packetId) return true;
    }
    return false;
}

void MqttBrokerSession::forgetInbound(uint16_t packetId) {
    for (size_t index = 0; index < _inbound.size(); index++) {
        if (_inbound[index] == packetId) {
            _inbound.erase(_inbound.begin() + (long)index);
#if defined(MQTT_PLATFORM_HOST)
            if (_journal) _journal->inboundChanged(*this, packetId, false);
#endif
            return;
        }
    }
}

void MqttBrokerSession::clearInbound() { _inbound.clear(); }

#if defined(MQTT_PLATFORM_HOST)
// =============================================================================
// RESTORING WHAT A STORE KEPT
// =============================================================================

bool MqttBrokerSession::restoreDelivery(const MqttBrokerDelivery& message) {
    reserveQueue();
    if (!withinBudget(bytesOf(message)) || _queuedCount >= _maxQueued) {
        messagesDropped++;
        return false;
    }
    size_t index = 0;
    if (MqttBrokerDelivery* entry = freeSlot(index)) {
        *entry = message;
        entry->slot = (uint32_t)index;
        entry->charged = 0;
        charge(*entry);
        if (entry->packetId != MQ_PACKET_ID_NONE && entry->packetId != index + 1) _foreignIds++;
        _orderStale = true;      // restored in any order: sorted at the next look
        // Later messages are numbered after every one restored, whatever
        // order the store hands them over in.
        if (entry->sequence >= _nextSequence) _nextSequence = entry->sequence + 1;
        if (index + 1 > _queueExtent) _queueExtent = index + 1;
        return true;
    }
    messagesDropped++;
    return false;
}

void MqttBrokerSession::restoreInbound(uint16_t packetId) {
    if (inboundKnown(packetId) || _inbound.size() >= _maxQueued) return;
    _inbound.push_back(packetId);
}
#endif

