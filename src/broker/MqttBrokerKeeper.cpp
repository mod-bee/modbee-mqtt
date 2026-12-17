// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

#include "MqttBrokerKeeper.h"

#if defined(MQTT_PLATFORM_HOST)

#include "../MqttProperties.h"
#include "../MqttWire.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <direct.h>
#include <io.h>
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace {

uint64_t utcNow() {
    return (uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

// --- The copy's envelope: "MBK1", a kind, the body, a CRC-32 of all before it ---

const char kMagic[4] = {'M', 'B', 'K', '1'};
const uint8_t kSessions = 'S';
const uint8_t kRetained = 'R';

uint32_t crc32(const uint8_t* data, size_t length) {
    static uint32_t table[256];
    static bool made = false;
    if (!made) {
        for (uint32_t n = 0; n < 256; n++) {
            uint32_t c = n;
            for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            table[n] = c;
        }
        made = true;
    }
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < length; i++) crc = table[(crc ^ data[i]) & 0xFF] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

struct Out {
    std::string s;
    void u8(uint8_t v) { s.push_back((char)v); }
    void u16(uint16_t v) { u8((uint8_t)(v >> 8)); u8((uint8_t)v); }
    void u32(uint32_t v) { u16((uint16_t)(v >> 16)); u16((uint16_t)v); }
    void u64(uint64_t v) { u32((uint32_t)(v >> 32)); u32((uint32_t)v); }
    void str(const std::string& v) { u32((uint32_t)v.size()); s.append(v); }
    void bytes(const void* data, size_t length) { u32((uint32_t)length); s.append((const char*)data, length); }

    void open(uint8_t kind) { s.assign(kMagic, 4); u8(kind); }
    void seal() { u32(crc32((const uint8_t*)s.data(), s.size())); }
};

struct In {
    const uint8_t* p;
    size_t n, at = 0;
    bool ok = true;
    In(const std::string& data) : p((const uint8_t*)data.data()), n(data.size()) {}
    bool need(size_t k) { if (!ok || n - at < k) ok = false; return ok; }
    uint8_t u8() { return need(1) ? p[at++] : 0; }
    uint16_t u16() { const uint16_t hi = u8(); return (uint16_t)((hi << 8) | u8()); }
    uint32_t u32() { const uint32_t hi = u16(); return (hi << 16) | u16(); }
    uint64_t u64() { const uint64_t hi = u32(); return (hi << 32) | u32(); }
    std::string str() {
        const uint32_t length = u32();
        if (!need(length)) return std::string();
        std::string out((const char*)p + at, length);
        at += length;
        return out;
    }
    // A count of records each at least `each` bytes long: no more than fit.
    uint32_t count(size_t each) {
        const uint32_t c = u32();
        if (ok && (uint64_t)c * each > n - at) ok = false;
        return ok ? c : 0;
    }

    // The envelope: right magic, right kind, the checksum matches. The body
    // is what lies between.
    bool open(uint8_t kind) {
        if (n < 9 || memcmp(p, kMagic, 4) != 0 || p[4] != kind) return ok = false;
        const size_t body = n - 4;
        const uint32_t stored = ((uint32_t)p[body] << 24) | ((uint32_t)p[body + 1] << 16) |
                                ((uint32_t)p[body + 2] << 8) | p[body + 3];
        if (crc32(p, body) != stored) return ok = false;
        n = body;
        at = 5;
        return true;
    }
};

// MQTT 5 properties as the PUBLISH codec writes them: exact, user properties
// in order, and no format of our own to invent.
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

// The spans in `into` point into `encoded`, which must outlive them.
bool decodeProperties(const std::string& encoded, MqttProperties& into) {
    into = MqttProperties();
    if (encoded.empty()) return true;
    MqttReader reader((const uint8_t*)encoded.data(), encoded.size());
    return mq_decodeProperties(reader, MQ_PKT_PUBLISH, into) == MqttError::None;
}

bool decodeOwned(const std::string& encoded, MqttOwnedProperties& into) {
    into.clear();
    MqttProperties properties;
    if (!decodeProperties(encoded, properties)) return false;
    into.copyForForwarding(properties);
    return true;
}

// --- Sessions, encoded ---

void encodeSessions(const std::map<std::string, MqttBrokerKeeper::Session>& sessions, Out& out) {
    out.open(kSessions);
    out.u32((uint32_t)sessions.size());
    for (const auto& entry : sessions) {
        const MqttBrokerKeeper::Session& s = entry.second;
        out.str(entry.first);
        out.str(s.owner);
        out.u8(s.version);
        out.u32(s.expiry);
        out.u8(s.connected ? 1 : 0);
        out.u64(s.offlineUtc);
        out.u8(s.willPresent ? 1 : 0);
        out.u8(s.willDue ? 1 : 0);
        out.str(s.willTopic);
        out.str(s.willPayload);
        out.u8(s.willQos);
        out.u8(s.willRetain ? 1 : 0);
        out.u32(s.willDelay);
        out.str(s.willProperties);
        out.u32((uint32_t)s.subscriptions.size());
        for (const auto& sub : s.subscriptions) {
            out.str(sub.first);
            out.u8(sub.second.first);
            out.u32(sub.second.second);
        }
        out.u32((uint32_t)s.deliveries.size());
        for (const auto& d : s.deliveries) {
            const MqttBrokerKeeper::Delivery& m = d.second;
            out.u64(d.first);
            out.str(m.topic);
            out.str(m.payload);
            out.u8(m.qos);
            out.u8(m.retain ? 1 : 0);
            out.str(m.properties);
            out.u8((uint8_t)m.subscriptionIds.size());
            for (uint32_t id : m.subscriptionIds) out.u32(id);
            out.u16(m.packetId);
            out.u8(m.awaitingPubcomp ? 1 : 0);
            out.u64(m.queuedUtc);
        }
        out.u32((uint32_t)s.inbound.size());
        for (uint16_t id : s.inbound) out.u16(id);
    }
    out.seal();
}

bool decodeSessions(const std::string& data, std::map<std::string, MqttBrokerKeeper::Session>& into) {
    In in(data);
    if (!in.open(kSessions)) return false;
    const uint32_t count = in.count(8);
    for (uint32_t i = 0; i < count && in.ok; i++) {
        const std::string id = in.str();
        MqttBrokerKeeper::Session s;
        s.owner = in.str();
        s.version = in.u8();
        s.expiry = in.u32();
        s.connected = in.u8() != 0;
        s.offlineUtc = in.u64();
        s.willPresent = in.u8() != 0;
        s.willDue = in.u8() != 0;
        s.willTopic = in.str();
        s.willPayload = in.str();
        s.willQos = in.u8();
        s.willRetain = in.u8() != 0;
        s.willDelay = in.u32();
        s.willProperties = in.str();
        const uint32_t subscriptions = in.count(9);
        for (uint32_t k = 0; k < subscriptions && in.ok; k++) {
            const std::string filter = in.str();
            const uint8_t options = in.u8();
            const uint32_t subscriptionId = in.u32();
            s.subscriptions[filter] = std::make_pair(options, subscriptionId);
        }
        const uint32_t deliveries = in.count(32);
        for (uint32_t k = 0; k < deliveries && in.ok; k++) {
            const uint64_t sequence = in.u64();
            MqttBrokerKeeper::Delivery m;
            m.topic = in.str();
            m.payload = in.str();
            m.qos = in.u8();
            m.retain = in.u8() != 0;
            m.properties = in.str();
            const uint8_t ids = in.u8();
            for (uint8_t n = 0; n < ids && in.ok; n++) m.subscriptionIds.push_back(in.u32());
            m.packetId = in.u16();
            m.awaitingPubcomp = in.u8() != 0;
            m.queuedUtc = in.u64();
            s.deliveries[sequence] = std::move(m);
        }
        const uint32_t inbound = in.count(2);
        for (uint32_t k = 0; k < inbound && in.ok; k++) s.inbound.insert(in.u16());
        if (in.ok) into[id] = std::move(s);
    }
    return in.ok && in.at == in.n;
}

// --- Retained messages, encoded ---

struct RetainedWalk {
    Out* out;
    uint32_t count;
    uint64_t now;
};

void encodeRetained(void* context, const MqttRetainedMessage& message, uint32_t remaining,
                    bool hasRemaining) {
    RetainedWalk& walk = *static_cast<RetainedWalk*>(context);
    // The expiry goes as the moment it ends, not in the properties: a message
    // put back after a day away is not given a day's life again.
    MqttOwnedProperties properties = message.properties;
    properties.hasExpiry = false;
    properties.expiryInterval = 0;
    walk.out->str(message.topic);
    walk.out->bytes(message.payload.data(), message.payload.size());
    walk.out->u8(message.qos);
    walk.out->str(encodeProperties(properties));
    walk.out->u64(hasRemaining ? walk.now + (uint64_t)remaining * 1000u : 0);
    walk.count++;
}

// --- Files ---

bool makeDirectories(const std::string& path, std::string& error) {
    for (size_t at = 1; at <= path.size(); at++) {
        if (at != path.size() && path[at] != '/' && path[at] != '\\') continue;
        const std::string part = path.substr(0, at);
#if defined(_WIN32)
        if (part.size() == 2 && part[1] == ':') continue;    // "C:"
        const int made = _mkdir(part.c_str());
#else
        const int made = mkdir(part.c_str(), 0700);
#endif
        if (made != 0 && errno != EEXIST) {
            error = part + ": " + strerror(errno);
            return false;
        }
    }
    return true;
}

bool syncFile(FILE* file) {
    if (fflush(file) != 0) return false;
#if defined(_WIN32)
    return _commit(_fileno(file)) == 0;
#else
    return fsync(fileno(file)) == 0;
#endif
}

}  // namespace

// =============================================================================
// MqttFileStorage
// =============================================================================

std::string MqttFileStorage::pathOf(const char* name) const {
    std::string path = _directory;
    if (!path.empty() && path.back() != '/' && path.back() != '\\') path.push_back('/');
    return path + name + ".mqs";
}

bool MqttFileStorage::load(const char* name, std::string& into, bool& found, std::string& error) {
    into.clear();
    found = false;
    const std::string path = pathOf(name);
    FILE* file = fopen(path.c_str(), "rb");
    if (file == nullptr) {
        if (errno == ENOENT) return true;
        error = path + ": " + strerror(errno);
        return false;
    }
    char chunk[65536];
    size_t got;
    bool fits = true;
    while ((got = fread(chunk, 1, sizeof chunk, file)) > 0) {
        if (into.size() + got > _maxBytes) { fits = false; break; }
        into.append(chunk, got);
    }
    const bool failed = ferror(file) != 0;
    fclose(file);
    if (!fits || failed) {
        error = path + (fits ? ": could not be read" : ": larger than the limit");
        into.clear();
        return false;
    }
    found = true;
    return true;
}

bool MqttFileStorage::save(const char* name, const std::string& data, std::string& error) {
    const std::string path = pathOf(name);
    if (data.size() > _maxBytes) {
        error = path + ": " + std::to_string(data.size()) + " bytes, over the limit of " +
                std::to_string(_maxBytes) + "; the last copy is kept";
        return false;
    }
    if (!makeDirectories(_directory, error)) return false;
    const std::string temporary = path + ".tmp";
    FILE* file = fopen(temporary.c_str(), "wb");
    if (file == nullptr) {
        error = temporary + ": " + strerror(errno);
        return false;
    }
    bool ok = fwrite(data.data(), 1, data.size(), file) == data.size();
    ok = ok && (_sync ? syncFile(file) : fflush(file) == 0);
    const int saved = errno;
    ok = fclose(file) == 0 && ok;
    if (!ok) {
        error = temporary + ": " + strerror(saved ? saved : errno);
        remove(temporary.c_str());
        return false;
    }
#if defined(_WIN32)
    if (!MoveFileExA(temporary.c_str(), path.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
        error = path + ": could not be replaced";
        remove(temporary.c_str());
        return false;
    }
#else
    if (rename(temporary.c_str(), path.c_str()) != 0) {
        error = path + ": " + strerror(errno);
        remove(temporary.c_str());
        return false;
    }
    if (_sync) {
        // The rename itself reaches the disk with the directory.
        const int directory = open(_directory.c_str(), O_RDONLY);
        if (directory >= 0) {
            fsync(directory);
            close(directory);
        }
    }
#endif
    return true;
}

bool MqttFileStorage::setAside(const char* name, std::string& movedTo, std::string& error) {
    movedTo.clear();
    const std::string path = pathOf(name);
    const std::time_t now = std::time(nullptr);
    std::tm utc;
#if defined(_WIN32)
    gmtime_s(&utc, &now);
#else
    gmtime_r(&now, &utc);
#endif
    char stamp[32];
    std::strftime(stamp, sizeof stamp, "%Y%m%d-%H%M%S", &utc);
    const std::string base = path + ".damaged-" + stamp;
    // Never over another damaged copy: a second one within the same second
    // gets a number.
    for (int n = 1; n <= 100; n++) {
        const std::string target = n == 1 ? base : base + "-" + std::to_string(n);
        FILE* existing = fopen(target.c_str(), "rb");
        if (existing != nullptr) {
            fclose(existing);
            continue;
        }
        if (rename(path.c_str(), target.c_str()) != 0) {
            error = path + ": could not be moved aside: " + strerror(errno);
            return false;
        }
        movedTo = target;
        return true;
    }
    error = path + ": could not be moved aside: too many damaged copies";
    return false;
}

// =============================================================================
// MqttBrokerKeeper
// =============================================================================

void MqttBrokerKeeper::damaged(const char* name, const char* what) {
    _status.unreadable++;
    std::string movedTo, error;
    if (_storage->setAside(name, movedTo, error)) {
        _status.setAside.push_back(movedTo);
        _status.lastError = std::string("the kept ") + what + " were damaged and not used; moved to " + movedTo;
    } else {
        _status.lastError = std::string("the kept ") + what + " were damaged and not used (" + error + ")";
    }
}

void MqttBrokerKeeper::failed(const std::string& error) {
    _status.failures++;
    _status.lastError = error;
}

bool MqttBrokerKeeper::begin(MqttBroker& broker, MqttBrokerStorage& storage, std::string& error) {
    _broker = nullptr;
    _storage = &storage;
    _status = MqttBrokerKeeperStatus();
    _sessions.clear();
    _held.clear();
    _dirty = false;
    _gaps = pacingMs;
    _sessionsPace = Pace();
    _retainedPace = Pace();
    const uint64_t now = utcNow();

    // Retained messages first, so a Will put back below finds the store as
    // it was.
    std::string data;
    bool found = false;
    if (!storage.load("retained", data, found, error)) return false;
    if (found) {
        // Read whole before anything is put back: a damaged copy is used not
        // at all, rather than in part.
        struct Kept {
            std::string topic, payload, encoded;
            uint8_t qos;
            uint64_t expiresAt;
        };
        std::vector<Kept> kept;
        In in(data);
        const bool readable = in.open(kRetained);
        const uint32_t count = readable ? in.count(17) : 0;
        for (uint32_t i = 0; i < count && in.ok; i++) {
            Kept k;
            k.topic = in.str();
            k.payload = in.str();
            k.qos = in.u8();
            k.encoded = in.str();
            k.expiresAt = in.u64();
            if (in.ok) kept.push_back(std::move(k));
        }
        if (!readable || !in.ok || in.at != in.n) {
            damaged("retained", "retained messages");
            kept.clear();
        }
        for (const Kept& k : kept) {
            MqttProperties properties;
            if (!decodeProperties(k.encoded, properties)) continue;
            if (k.expiresAt != 0) {
                if (k.expiresAt <= now) continue;
                const uint64_t left = (k.expiresAt - now + 999u) / 1000u;
                properties.messageExpiryInterval = left < 0xFFFFFFFFull ? (uint32_t)left : 0xFFFFFFFFu;
                properties.markPresent(MQ_PROP_MESSAGE_EXPIRY_INTERVAL);
            }
            MqttSpan topicSpan, payloadSpan;
            topicSpan.data = (const uint8_t*)k.topic.data();
            topicSpan.length = (uint32_t)k.topic.size();
            payloadSpan.data = (const uint8_t*)k.payload.data();
            payloadSpan.length = (uint32_t)k.payload.size();
            if (broker.restoreRetained(topicSpan, payloadSpan, k.qos, properties)) _status.retainedRestored++;
        }
    }
    _retainedSequence = broker.retained().sequence();
    _retainedCount = broker.retained().count();
    _retainedLooked = mq_millis();

    // Then the sessions.
    std::map<std::string, Session> loaded;
    if (!storage.load("sessions", data, found, error)) return false;
    if (found && !decodeSessions(data, loaded)) {
        damaged("sessions", "sessions");
        loaded.clear();
    }
    _kept = 0;
    broker.onJournal(this);
    _broker = &broker;

    std::vector<MqttBrokerSessionImage> wills;
    for (auto& entry : loaded) {
        Session& s = entry.second;
        MqttBrokerSessionImage image;
        image.clientId = entry.first;
        image.owner = s.owner;
        image.version = s.version == (uint8_t)MqttVersion::V311 ? MqttVersion::V311 : MqttVersion::V5;
        image.expiryInterval = s.expiry;
        // Connected when it stopped: offline from now, and its Will owed.
        image.offlineMs = s.connected || now < s.offlineUtc
                              ? 0 : (uint32_t)std::min<uint64_t>(now - s.offlineUtc, 0xFFFFFFFFu);
        image.willDue = s.willPresent && (s.connected || s.willDue);
        image.will.present = s.willPresent;
        if (s.willPresent) {
            image.will.topic = s.willTopic;
            image.will.payload.assign(s.willPayload.begin(), s.willPayload.end());
            image.will.qos = s.willQos;
            image.will.retain = s.willRetain;
            image.will.delayInterval = s.willDelay;
            decodeOwned(s.willProperties, image.will.properties);
        }
        if (s.expiry == 0) {
            // A Will-only record: a client connected when it stopped.
            if (image.willDue) wills.push_back(std::move(image));
            continue;
        }
        if (!s.connected && s.expiry != 0xFFFFFFFFu && s.offlineUtc + (uint64_t)s.expiry * 1000u <= now) {
            _status.sessionsExpired++;
            continue;
        }
        for (const auto& sub : s.subscriptions) {
            MqttBrokerSubscription subscription;
            subscription.filter = sub.first;
            subscription.options = sub.second.first;
            subscription.subscriptionId = sub.second.second;
            image.subscriptions.push_back(subscription);
        }
        for (const auto& d : s.deliveries) {
            MqttBrokerRestoredDelivery restored;
            MqttBrokerDelivery& message = restored.message;
            message.sequence = d.first;
            message.topic = d.second.topic;
            message.payload.assign(d.second.payload.begin(), d.second.payload.end());
            message.qos = d.second.qos;
            message.retain = d.second.retain;
            decodeOwned(d.second.properties, message.properties);
            for (uint32_t id : d.second.subscriptionIds) {
                if (message.subscriptionIdCount < MQTT_MAX_SUBSCRIPTION_IDS) {
                    message.subscriptionIds[message.subscriptionIdCount++] = id;
                }
            }
            message.packetId = d.second.packetId;
            message.awaitingPubcomp = d.second.awaitingPubcomp;
            const uint64_t age = now > d.second.queuedUtc ? now - d.second.queuedUtc : 0;
            restored.ageMs = age < 0xFFFFFFFFull ? (uint32_t)age : 0xFFFFFFFFu;
            image.deliveries.push_back(std::move(restored));
        }
        image.inbound.assign(s.inbound.begin(), s.inbound.end());
        if (image.willDue) _status.willsDue++;
        if (broker.restoreSession(image)) {
            // The broker tells no journal of what it put back: the copy is
            // what was loaded, offline from now.
            if (s.connected) {
                s.connected = false;
                s.offlineUtc = now;
                s.willDue = s.willPresent;
            }
            _sessions[entry.first] = std::move(s);
            _status.sessionsRestored++;
        } else {
            _status.sessionsRefused++;
        }
    }
    // The Wills of clients connected when it stopped, now that every session
    // they may go to is back.
    for (const MqttBrokerSessionImage& image : wills) {
        _status.willsDue++;
        broker.restoreWill(image);
    }
    changed();
    saveSessions();
    // The gaps count from here: what was put back is not written again for
    // the first one.
    const mq_time_t started = mq_millis();
    _sessionsPace.written = started;
    _retainedPace.written = started;
    return true;
}

void MqttBrokerKeeper::poll() {
    if (_broker == nullptr) return;
    const mq_time_t now = mq_millis();
    if (paced()) {
        if (due(_sessionsPace, _dirty, now)) {
            saveSessions();
            wrote(_sessionsPace, now);
        }
        if (due(_retainedPace, retainedOwed(), now)) {
            saveRetained();
            wrote(_retainedPace, now);
        }
        return;
    }
    if (_dirty) saveSessions();
    if (mq_elapsed(_retainedLooked, now) >= retainedEveryMs) {
        _retainedLooked = now;
        saveRetained();
    }
}

void MqttBrokerKeeper::end() {
    if (_broker == nullptr) return;
    if (_dirty) saveSessions();
    saveRetained();
    _held.clear();
    _broker = nullptr;
}

// --- Pacing: the same rule as a PLC's RETAIN variables ---
//
// Looked at only once the gap since the last write is over. Owed then: it is
// written, and if it changed again within two gaps of that last write it
// keeps changing, so the gap grows a step. Owed nothing: once quiet for two
// gaps the gap comes down a step, and the next step down needs as long again.

bool MqttBrokerKeeper::due(Pace& pace, bool owed, mq_time_t now) {
    const uint64_t gap = _gaps[pace.step];
    const uint32_t since = mq_elapsed(pace.written, now);
    if (!pace.twoGaps && since >= 2 * gap) pace.twoGaps = true;
    if (!pace.twoGaps && since < gap) return false;
    if (!owed) {
        if (!pace.quiet) {
            pace.quiet = true;
            pace.quietFrom = now;
        }
        if (pace.step > 0 && mq_elapsed(pace.quietFrom, now) >= 2 * gap) {
            pace.step--;
            pace.quietFrom = now;
        }
        return false;
    }
    pace.quiet = false;
    if (pace.wroteOnce && !pace.twoGaps && pace.step + 1 < _gaps.size()) pace.step++;
    return true;
}

void MqttBrokerKeeper::wrote(Pace& pace, mq_time_t now) {
    // Written or not: a disk that fails is tried again a gap later, not at
    // every poll.
    pace.written = now;
    pace.wroteOnce = true;
    pace.twoGaps = false;
}

uint32_t MqttBrokerKeeper::dueIn(const Pace& pace, mq_time_t now) const {
    if (!paced() || pace.twoGaps) return 0;
    const uint32_t gap = _gaps[pace.step];
    const uint32_t since = mq_elapsed(pace.written, now);
    return since >= gap ? 0 : gap - since;
}

bool MqttBrokerKeeper::retainedOwed() const {
    if (_broker == nullptr) return false;
    const MqttRetainedStore& store = _broker->retained();
    return store.sequence() != _retainedSequence || store.count() != _retainedCount;
}

const MqttBrokerKeeperStatus& MqttBrokerKeeper::status() const {
    const mq_time_t now = mq_millis();
    _status.sessionsPending = _broker != nullptr && _dirty;
    _status.retainedPending = retainedOwed();
    _status.sessionsGapMs = gapOf(_sessionsPace);
    _status.retainedGapMs = gapOf(_retainedPace);
    _status.sessionsDueInMs = _status.sessionsPending ? dueIn(_sessionsPace, now) : 0;
    _status.retainedDueInMs = _status.retainedPending ? dueIn(_retainedPace, now) : 0;
    return _status;
}

void MqttBrokerKeeper::saveSessions() {
    Out out;
    encodeSessions(_sessions, out);
    std::string error;
    if (_storage->save("sessions", out.s, error)) {
        _status.saves++;
        _status.sessionsSaves++;
    } else {
        failed(error);
    }
    // Written or not, what waited may go: a disk that fails must not stop
    // the broker delivering (status() says the copy is behind).
    _kept = ticket();
    _dirty = false;
    _heldSinceChange = true;
    _status.sessionsKept = (uint32_t)_sessions.size();
    std::vector<std::pair<uint64_t, uint64_t>> held;
    held.swap(_held);
    for (const auto& entry : held) _broker->concludeDeferred(entry.second, 0, 0);
    _broker->journalKept();
}

void MqttBrokerKeeper::saveRetained() {
    const MqttRetainedStore& store = _broker->retained();
    // Every store counts up the sequence; everything else removes one. So
    // the two together change whenever the messages do.
    const uint32_t sequence = store.sequence();
    const size_t count = store.count();
    if (sequence == _retainedSequence && count == _retainedCount) return;
    Out out;
    out.open(kRetained);
    const size_t countAt = out.s.size();
    out.u32(0);
    RetainedWalk walk{&out, 0, utcNow()};
    store.visitAll(mq_millis(), &encodeRetained, &walk);
    for (int i = 0; i < 4; i++) out.s[countAt + i] = (char)(walk.count >> (24 - 8 * i));
    out.seal();
    std::string error;
    if (_storage->save("retained", out.s, error)) {
        _status.saves++;
        _status.retainedSaves++;
        _retainedSequence = sequence;
        _retainedCount = count;
    } else {
        failed(error);     // tried again at the next look
    }
}

uint32_t MqttBrokerKeeper::egress(void* context, const MqttBrokerRouted&, uint64_t deferral) {
    return deferral != 0 && context != nullptr ? static_cast<MqttBrokerKeeper*>(context)->hold(deferral) : 0;
}

uint32_t MqttBrokerKeeper::hold(uint64_t deferral) {
    // Nothing kept changed since the last save, or since the last
    // acknowledgement that waited: this one has nothing to wait for.
    // Paced, nothing waits for a write that may be minutes away.
    if (_broker == nullptr || paced() || !_dirty || _heldSinceChange) return 0;
    _heldSinceChange = true;
    _held.emplace_back(ticket(), deferral);
    return 1;
}

// --- MqttSessionJournal ---

MqttBrokerKeeper::Session* MqttBrokerKeeper::durable(const MqttBrokerSession& session) {
    if (session.expiryInterval == 0) return nullptr;
    auto found = _sessions.find(session.clientId());
    if (found == _sessions.end()) {
        sessionChanged(session);
        found = _sessions.find(session.clientId());
    }
    return found == _sessions.end() ? nullptr : &found->second;
}

void MqttBrokerKeeper::sessionChanged(const MqttBrokerSession& session) {
    const std::string& id = session.clientId();
    const bool isDurable = session.expiryInterval != 0;
    const bool willOnly = !isDurable && session.connected && session.will.present;
    auto found = _sessions.find(id);
    if (!isDurable && !willOnly) {
        // Ends with its connection and owes nothing: nothing to keep.
        if (found != _sessions.end()) {
            _sessions.erase(found);
            changed();
        }
        return;
    }
    Session& s = _sessions[id];
    if (!isDurable) {
        // Resumed with an expiry of zero, or never had one: only its Will.
        s.subscriptions.clear();
        s.deliveries.clear();
        s.inbound.clear();
    }
    s.owner = session.userName;
    s.version = (uint8_t)session.version;
    s.expiry = session.expiryInterval;
    s.connected = session.connected;
    if (!session.connected) {
        const uint64_t away = mq_elapsed(session.offlineSince, mq_millis());
        const uint64_t now = utcNow();
        s.offlineUtc = now > away ? now - away : now;
    }
    s.willPresent = session.will.present;
    s.willDue = session.will.present && session.will.scheduled;
    if (session.will.present) {
        s.willTopic = session.will.topic;
        s.willPayload.assign(session.will.payload.begin(), session.will.payload.end());
        s.willQos = session.will.qos;
        s.willRetain = session.will.retain;
        s.willDelay = session.will.delayInterval;
        s.willProperties = encodeProperties(session.will.properties);
    } else {
        s.willTopic.clear();
        s.willPayload.clear();
        s.willProperties.clear();
    }
    changed();
}

void MqttBrokerKeeper::sessionEnded(const std::string& clientId) {
    auto found = _sessions.find(clientId);
    if (found == _sessions.end()) return;
    _sessions.erase(found);
    changed();
}

void MqttBrokerKeeper::subscriptionAdded(const MqttBrokerSession& session,
                                         const MqttBrokerSubscription& subscription) {
    Session* s = durable(session);
    if (s == nullptr) return;
    s->subscriptions[subscription.filter] = std::make_pair(subscription.options, subscription.subscriptionId);
    changed();
}

void MqttBrokerKeeper::subscriptionRemoved(const MqttBrokerSession& session, const std::string& filter) {
    Session* s = durable(session);
    if (s == nullptr) return;
    if (s->subscriptions.erase(filter)) changed();
}

uint64_t MqttBrokerKeeper::deliveryChanged(const MqttBrokerSession& session, const MqttBrokerDelivery& delivery) {
    Session* s = durable(session);
    if (s == nullptr) return 0;
    auto found = s->deliveries.find(delivery.sequence);
    if (found == s->deliveries.end()) {
        Delivery& m = s->deliveries[delivery.sequence];
        m.topic = delivery.topic;
        m.payload.assign(delivery.payload.begin(), delivery.payload.end());
        m.qos = delivery.qos;
        m.retain = delivery.retain;
        m.properties = encodeProperties(delivery.properties);
        for (uint8_t i = 0; i < delivery.subscriptionIdCount && i < MQTT_MAX_SUBSCRIPTION_IDS; i++) {
            m.subscriptionIds.push_back(delivery.subscriptionIds[i]);
        }
        const uint64_t age = mq_elapsed(delivery.queuedAt, mq_millis());
        const uint64_t now = utcNow();
        m.queuedUtc = now > age ? now - age : now;
        m.packetId = delivery.packetId;
        m.awaitingPubcomp = delivery.awaitingPubcomp;
    } else {
        found->second.packetId = delivery.packetId;
        found->second.awaitingPubcomp = delivery.awaitingPubcomp;
    }
    changed();
    // Paced, the message goes without waiting for the write (ticket 0).
    return paced() ? 0 : ticket();
}

void MqttBrokerKeeper::deliveryRemoved(const MqttBrokerSession& session, uint64_t sequence) {
    Session* s = durable(session);
    if (s == nullptr) return;
    if (s->deliveries.erase(sequence)) changed();
}

void MqttBrokerKeeper::inboundChanged(const MqttBrokerSession& session, uint16_t packetId, bool held) {
    Session* s = durable(session);
    if (s == nullptr) return;
    if (held) s->inbound.insert(packetId);
    else s->inbound.erase(packetId);
    changed();
}

#endif  // MQTT_PLATFORM_HOST
