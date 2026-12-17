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
// ONE BROKER'S STATE ACROSS A RESTART (host only)
// =============================================================================
//
// A broker keeps everything in memory, which MQTT allows. A program that runs
// one MqttBroker - a PLC, a gateway - and must not lose its retained messages
// and persistent sessions when it restarts hands it a keeper:
//
//   MqttFileStorage storage("/var/lib/plc/mqtt");
//   MqttBrokerKeeper keeper;
//   broker.begin(config);
//   keeper.begin(broker, storage, error);   // puts back what was kept
//   broker.onEgress(&MqttBrokerKeeper::egress, &keeper);   // optional, see below
//   loop: broker.poll(); keeper.poll();
//   broker.end(); keeper.end();             // the last save
//
// WHAT IS KEPT. The retained messages, with what remains of each one's Message
// Expiry Interval. Every session with a Session Expiry Interval (a 3.1.1 Clean
// Session 0): its owner, expiry, Will, subscriptions, the QoS 1 and 2 messages
// owed to it - with the packet identifier one went out under and whether its
// PUBREC came - and the QoS 2 identifiers it waits to see a PUBREL for. And
// the Will of every connected client: a process that is killed saw no
// DISCONNECT, so those Wills are due when it is back. QoS 0 messages are not
// kept [V5:4.1 allows it].
//
// HOW. Sessions: the broker tells the keeper of every change
// (MqttSessionJournal); poll() writes them all, whole, when something
// changed. A QoS 1 or 2 message for a kept session goes on the wire only once
// that write is done (the journal's tickets), so a restart never resends one
// as new. Retained messages: poll() looks once a second (retainedEveryMs) and
// writes them, whole, if any changed. Each write goes to a temporary file that
// is flushed to the disk and then renamed over the old one, so the disk always
// holds one complete copy, the old or the new; a torn or damaged file is found
// by its checksum, not used at all, and moved aside (not written over) so it
// can still be looked at.
//
// THE PUBLISHER'S ACKNOWLEDGEMENT. With egress() as the broker's egress hook
// (or hold() called from the program's own), a QoS 1 or 2 PUBLISH that was
// queued for a kept session is acknowledged only once it is written, so a
// message the publisher was told is taken is on the disk. Without it the
// acknowledgement can go out up to one poll before the write.
//
// BOUNDED by what the broker holds (its sessions, queues and retained store
// have their limits) and by MqttFileStorage's maxBytes: a copy larger than
// that is not written, the last one stays, and status() says so. A write
// that fails does not hold the broker up: deliveries go on as if it had
// worked, and status() counts the failure.
//
// Everything runs on the broker's thread. The writes are local file writes;
// nothing here waits on a network.

#include "../MqttPlatform.h"

#if defined(MQTT_PLATFORM_HOST)

#include "MqttBroker.h"
#include "MqttSessionJournal.h"

#include <map>
#include <set>
#include <stdint.h>
#include <string>
#include <utility>
#include <vector>

// --- Where the copies go ---
//
// Two named blobs ("sessions", "retained"), each read whole and written whole.
// An implementation must replace a blob atomically: after a crash, load()
// returns the old copy or the new one, never part of either.
class MqttBrokerStorage {
public:
    virtual ~MqttBrokerStorage() {}
    // False with `error` set when it cannot be read; true with `found` false
    // when there is none yet.
    virtual bool load(const char* name, std::string& into, bool& found, std::string& error) = 0;
    virtual bool save(const char* name, const std::string& data, std::string& error) = 0;
    // A copy begin() found damaged: kept for a look rather than written over
    // by the next save, under a name of its own (`movedTo` says which). False
    // with `error` set when it could not be moved; a storage that cannot keep
    // one leaves this as it is.
    virtual bool setAside(const char* name, std::string& movedTo, std::string& error) {
        (void)name;
        movedTo.clear();
        error = "this storage cannot keep a damaged copy";
        return false;
    }
};

// Files in one directory: <directory>/<name>.mqs, written as <name>.mqs.tmp,
// flushed (fsync unless `sync` is false) and renamed over it. The directory
// is made if missing. A damaged copy is renamed to
// <name>.mqs.damaged-<UTC yyyymmdd-hhmmss> (with -2, -3... if that is taken).
class MqttFileStorage : public MqttBrokerStorage {
public:
    explicit MqttFileStorage(const std::string& directory, size_t maxBytes = 64u * 1024u * 1024u,
                             bool sync = true)
        : _directory(directory), _maxBytes(maxBytes), _sync(sync) {}

    bool load(const char* name, std::string& into, bool& found, std::string& error) override;
    bool save(const char* name, const std::string& data, std::string& error) override;
    bool setAside(const char* name, std::string& movedTo, std::string& error) override;

    const std::string& directory() const { return _directory; }
    std::string pathOf(const char* name) const;

private:
    std::string _directory;
    size_t _maxBytes;
    bool _sync;
};

struct MqttBrokerKeeperStatus {
    uint32_t retainedRestored = 0;   // put back at begin()
    uint32_t sessionsRestored = 0;
    uint32_t sessionsExpired = 0;    // found at begin(), expired while it was down
    uint32_t sessionsRefused = 0;    // found at begin(), no room for them
    uint32_t willsDue = 0;           // Wills of clients connected when it stopped
    uint32_t unreadable = 0;         // copies found damaged at begin(): none of it used
    std::vector<std::string> setAside;   // where each damaged copy was moved (empty if it could not be)
    uint32_t saves = 0;              // copies written
    uint32_t failures = 0;           // copies that could not be written
    uint32_t sessionsKept = 0;       // sessions in the copy now
    std::string lastError;           // the last thing that went wrong, for a status line
};

class MqttBrokerKeeper : public MqttSessionJournal {
public:
    // How often poll() looks for changed retained messages (and so the most a
    // crash can lose of them).
    uint32_t retainedEveryMs = 1000;

    // Reads what was kept and puts it back into `broker`, which has had
    // begin() and has no clients yet; then follows it. False only when the
    // storage cannot be reached at all (`error` says why). A damaged copy is
    // not used at all - the broker starts without what it held - and is set
    // aside (MqttBrokerStorage::setAside) so the next save does not write
    // over it; status() counts it, says where it went, and lastError says so.
    bool begin(MqttBroker& broker, MqttBrokerStorage& storage, std::string& error);

    // After each broker.poll(): writes what changed.
    void poll();

    // After broker.end(): writes everything one last time, and stops.
    void end();

    // For the broker's egress hook: holds a QoS 1/2 PUBLISH's acknowledgement
    // until what it queued for kept sessions is written.
    static uint32_t egress(void* context, const MqttBrokerRouted& message, uint64_t deferral);
    uint32_t hold(uint64_t deferral);

    const MqttBrokerKeeperStatus& status() const { return _status; }

    // --- MqttSessionJournal ---
    void sessionChanged(const MqttBrokerSession& session) override;
    void sessionEnded(const std::string& clientId) override;
    void subscriptionAdded(const MqttBrokerSession& session,
                           const MqttBrokerSubscription& subscription) override;
    void subscriptionRemoved(const MqttBrokerSession& session, const std::string& filter) override;
    uint64_t deliveryChanged(const MqttBrokerSession& session, const MqttBrokerDelivery& delivery) override;
    void deliveryRemoved(const MqttBrokerSession& session, uint64_t sequence) override;
    void inboundChanged(const MqttBrokerSession& session, uint16_t packetId, bool held) override;
    uint64_t kept() const override { return _kept; }

    // One kept session, as the copy holds it. Public for the encoder.
    struct Delivery {
        std::string topic, payload, properties;
        uint8_t qos = 0;
        bool retain = false;
        std::vector<uint32_t> subscriptionIds;
        uint16_t packetId = 0;
        bool awaitingPubcomp = false;
        uint64_t queuedUtc = 0;
    };
    struct Session {
        std::string owner;
        uint8_t version = 0;
        uint32_t expiry = 0;
        bool connected = false;
        uint64_t offlineUtc = 0;
        bool willPresent = false, willDue = false, willRetain = false;
        uint8_t willQos = 0;
        uint32_t willDelay = 0;
        std::string willTopic, willPayload, willProperties;
        std::map<std::string, std::pair<uint8_t, uint32_t>> subscriptions;   // filter: options, id
        std::map<uint64_t, Delivery> deliveries;                             // by sequence
        std::set<uint16_t> inbound;
    };

private:
    MqttBroker* _broker = nullptr;
    MqttBrokerStorage* _storage = nullptr;
    MqttBrokerKeeperStatus _status;

    std::map<std::string, Session> _sessions;
    bool _dirty = false;
    uint64_t _kept = 0;                 // the last ticket written
    std::vector<std::pair<uint64_t, uint64_t>> _held;   // ticket, deferral
    bool _heldSinceChange = true;       // no change since the last hold

    uint32_t _retainedSequence = 0;
    size_t _retainedCount = 0;
    mq_time_t _retainedLooked = 0;

    uint64_t ticket() const { return _kept + 1; }
    void changed() { _dirty = true; _heldSinceChange = false; }
    Session* durable(const MqttBrokerSession& session);
    void saveSessions();
    void saveRetained();
    void failed(const std::string& error);
    void damaged(const char* name, const char* what);
};

#endif  // MQTT_PLATFORM_HOST
