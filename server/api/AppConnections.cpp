// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#include "AppConnections.h"
#include "DiagnosticsLog.h"

#include "Json.h"
#include "MqttClient.h"
#include "sparkplug/MqttSparkplugHost.h"
#include "sparkplug/MqttSparkplugNode.h"
#include "sparkplug/MqttSparkplugTopic.h"
#include "transport/MqttPollSet.h"
#include "transport/MqttTcpTransport.h"
#if MQTT_TLS_SOCKETS
#include "transport/MqttTlsTransport.h"
#endif

#include <algorithm>
#include <set>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <mutex>
#include <random>
#include <sstream>
#include <unordered_set>

#include "ServerOs.h"
#include "GroupStore.h"

namespace {

typedef std::chrono::steady_clock Clock;

int64_t utcNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

// What a refusal by the remote broker means for the publish that asked.
// Why a connection could not be made, as its transport put it ("cannot connect to plant.local: connection refused",
// "cannot resolve ...", a TLS handshake that failed) - a person acts on that; "could not connect" alone they cannot.
template <typename C>
std::string whyNotConnected(const C& c) {
    std::string why;
    if (c.tcp) why = c.tcp->lastError();
#if MQTT_TLS_SOCKETS
    if (c.tls) why = c.tls->lastError();
#endif
    return why.empty() ? std::string("could not connect") : why;
}

AppPublishResult resultOf(MqttResult result, bool confirmDelivered) {
    AppPublishResult out;
    switch (result) {
    case MqttResult::Ok:
        out.outcome = confirmDelivered ? AppPublishOutcome::Delivered : AppPublishOutcome::Accepted;
        out.matched = 1;
        out.acknowledged = confirmDelivered ? 1 : 0;
        return out;
    case MqttResult::NoMatchingSubscribers:
        out.outcome = confirmDelivered ? AppPublishOutcome::NoSubscribers : AppPublishOutcome::Accepted;
        return out;
    case MqttResult::ConnectionLost:
    case MqttResult::SessionLost:
    case MqttResult::AckTimeout:
        // It may have arrived: nobody can say.
        out.outcome = AppPublishOutcome::Partial;
        out.pending = 1;
        return out;
    case MqttResult::NotConnected:
        out.outcome = AppPublishOutcome::NotConnected;
        return out;
    case MqttResult::NotAuthorized: out.reasonCode = MQ_REASON_NOT_AUTHORIZED; break;
    case MqttResult::TopicNameInvalid: out.reasonCode = MQ_REASON_TOPIC_NAME_INVALID; break;
    case MqttResult::PayloadFormatInvalid: out.reasonCode = MQ_REASON_PAYLOAD_FORMAT_INVALID; break;
    case MqttResult::QuotaExceededByPeer: out.reasonCode = MQ_REASON_QUOTA_EXCEEDED; break;
    case MqttResult::PacketIdentifierInUse: out.reasonCode = MQ_REASON_PACKET_IDENTIFIER_IN_USE; break;
    default: out.reasonCode = MQ_REASON_UNSPECIFIED_ERROR; break;
    }
    out.outcome = AppPublishOutcome::Refused;
    return out;
}

std::string hex(const std::string& bytes) {
    static const char digits[] = "0123456789abcdef";
    std::string out;
    for (unsigned char c : bytes) {
        out.push_back(digits[c >> 4]);
        out.push_back(digits[c & 15]);
    }
    return out;
}

std::string unhex(const std::string& text) {
    std::string out;
    for (size_t i = 0; i + 1 < text.size(); i += 2) out.push_back((char)std::strtoul(text.substr(i, 2).c_str(), nullptr, 16));
    return out;
}

// The Will, whole - its MQTT 5 properties too - as the stores keep a message.
std::string willText(const AppPublish& will) {
    AppMessage m;
    m.topic = will.topic;
    m.payload = will.payload;
    m.qos = will.qos;
    m.retain = will.retain;
    m.properties = will.properties;
    return hex(encodeAppMessage(m));
}

bool willFrom(const std::string& text, AppPublish& will) {
    const std::string bytes = unhex(text);
    AppMessage m;
    if (!decodeAppMessage(bytes.data(), (int)bytes.size(), m)) return false;
    will.topic = m.topic;
    will.payload = m.payload;
    will.qos = m.qos;
    will.retain = m.retain;
    will.properties = m.properties;
    return true;
}

// The CONNECT's Will: its message, properties and delay.
void applyWill(const AppConnectionSpec& spec, MqttConnectionConfig& connection) {
    connection.will = MqttWillConfig();
    if (!spec.hasWill) return;
    connection.will.set(spec.will.topic.c_str(), (const uint8_t*)spec.will.payload.data(), spec.will.payload.size(),
                        spec.will.qos, spec.will.retain);
    connection.will.properties = spec.will.properties;
    connection.will.delayInterval = spec.willDelaySeconds;
}

// A Sparkplug host's STATE, as the library writes it (QoS 1, retained).
std::string stateJson(bool online, uint64_t timestamp) {
    return std::string("{\"online\":") + (online ? "true" : "false") + ",\"timestamp\":" + std::to_string(timestamp) + "}";
}

// How long a backoff of up to `base` waits: anywhere from 100 ms to all of it
// (full jitter, as the library's client: MqttClient::scheduleReconnect).
std::chrono::milliseconds jittered(uint32_t base) {
    static std::mt19937 random{std::random_device{}()};
    static std::mutex lock;
    const uint32_t least = std::min<uint32_t>(base, 100);
    std::lock_guard<std::mutex> guard(lock);
    return std::chrono::milliseconds(least + random() % (base - least + 1));
}

// A connection's buffers: the largest packet either way. Megabytes, because a
// Sparkplug birth of thousands of metrics is (one of 1500 is 123 kB): at 64 kB
// the server's host never received such a birth and asked for it again for
// ever. Held only while a large packet needs it (kPacketStartBytes).
const uint32_t kPacketBytes = 16777216;
const uint32_t kPacketStartBytes = 65536;
const uint32_t kBackoffMaxMs = 60000;      // the library's reconnectMaximumMs
// The most messages one poll of a connection hands its groups: room for this
// many in each, or it is not read (MqttClient reads eight packets a poll).
const size_t kRoomPerPoll = 16;
const uint32_t kStableMs = 30000;          // MQ_RECONNECT_STABLE_MS
const uint32_t kBusyFloorMs = 60000;       // quota exceeded, connection rate exceeded: not sooner
const uint32_t kServerBusyMs = 5000;       // 0x89 Server Busy: from half of it to all, not at once

// The first server of a Server Reference ("host", "host:port", "[v6]:port",
// several separated by spaces). False when there is none to use.
bool referenceOf(const char* reference, AppEndpoint& out) {
    std::string text = reference ? reference : "";
    const size_t space = text.find(' ');
    if (space != std::string::npos) text.resize(space);
    if (text.empty()) return false;
    out = AppEndpoint();
    std::string host = text, port;
    if (text[0] == '[') {
        const size_t close = text.find(']');
        if (close == std::string::npos) return false;
        host = text.substr(1, close - 1);
        if (close + 1 < text.size() && text[close + 1] == ':') port = text.substr(close + 2);
    } else {
        const size_t colon = text.rfind(':');
        if (colon != std::string::npos && text.find(':') == colon) {
            host = text.substr(0, colon);
            port = text.substr(colon + 1);
        }
    }
    if (host.empty()) return false;
    out.host = host;
    if (!port.empty()) {
        const long n = std::strtol(port.c_str(), nullptr, 10);
        if (n <= 0 || n > 65535) return false;
        out.port = (uint16_t)n;
    }
    return true;
}
const uint32_t kRefusedRetryMs = 300000;   // a refused login, tried again (MqttClientConfig::rejectedCredentialsRetryMs)

// A connection's id names files beside connections.json (its TLS material),
// so it is a name, not a path: letters, digits and . _ - : @, at most 128,
// and not starting with a dot (no hidden files).
bool idIsName(const std::string& id) {
    if (id.empty() || id.size() > 128 || id[0] == '.') return false;
    for (char ch : id) {
        const bool ok = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') ||
                        ch == '.' || ch == '_' || ch == '-' || ch == ':' || ch == '@';
        if (!ok) return false;
    }
    return true;
}

// A CONNACK that refused this login - the only refusal that waits for
// kRefusedRetryMs (and Put or Reconnect) rather than the backoff. Every other
// one - unavailable, busy, quota, rate, use another server - backs off.
bool loginRefusal(uint8_t code, bool v311) {
    if (v311) return code == MQ_RETURN_BAD_CREDENTIALS || code == MQ_RETURN_NOT_AUTHORIZED;
    return code == MQ_REASON_BAD_USER_NAME_OR_PASSWORD || code == MQ_REASON_NOT_AUTHORIZED || code == 0x8A /* banned */ ||
           code == 0x8C /* bad authentication method */;
}

std::vector<std::string> topicParts(const std::string& topic) {
    std::vector<std::string> parts;
    size_t start = 0;
    for (size_t i = 0; i <= topic.size(); i++) {
        if (i == topic.size() || topic[i] == '/') {
            parts.push_back(topic.substr(start, i - start));
            start = i + 1;
        }
    }
    return parts;
}

bool writePrivate(const std::string& path, const std::string& text) {
    std::string ignored;
    return server_os::writeFileAtomically(path, text, ignored, 0600);
}

std::string toJson(const AppConnectionSpec& s) {
    json::Object o;
    o.add("id", s.id);
    std::vector<std::string> servers;
    for (const AppEndpoint& e : s.servers) servers.push_back(e.host + ":" + std::to_string(e.port));
    o.raw("servers", json::array(servers));
    o.add("clientId", s.clientId);
    if (s.hasUsername) o.add("username", s.username);
    if (s.hasPassword) o.add("password", s.password);
    o.add("tls", s.tls);
    o.add("ca", s.caPem);
    if (!s.serverName.empty()) o.add("serverName", s.serverName);
    o.add("certificate", s.certificatePem);
    o.add("key", s.keyPem);
    o.add("protocol", (long long)s.protocol);
    o.add("keepalive", (long long)s.keepaliveSeconds);
    o.add("cleanStart", s.cleanStart);
    o.add("sessionExpiry", (long long)s.sessionExpirySeconds);
    if (s.hasWill) {
        json::Object w;
        w.add("topic", s.will.topic);
        w.add("payload", s.will.payload);
        w.add("qos", (long long)s.will.qos);
        w.add("retain", s.will.retain);
        w.add("whole", willText(s.will));
        w.add("delay", (long long)s.willDelaySeconds);
        o.raw("will", w.str());
    }
    o.add("whenAsked", s.reconnectWhenAsked);
    if (s.thisServer) o.add("thisServer", true);
    if (s.kafka) {
        json::Object k;
        k.add("cluster", s.link.cluster);
        k.raw("in", json::array(s.link.inTopics));
        k.add("pattern", s.link.inPattern);
        k.add("out", s.link.outTopic);
        k.add("key", s.link.key);
        k.add("group", s.link.consumerGroup);
        k.add("stateConnection", s.link.stateConnection);
        if (s.link.maxMessageBytes) k.add("maxMessageBytes", (long long)s.link.maxMessageBytes);
        if (s.link.queueMessages) k.add("queueMessages", (long long)s.link.queueMessages);
        if (s.link.queueBytes) k.add("queueBytes", (long long)s.link.queueBytes);
        if (s.link.receiveMaximum) k.add("receiveMaximum", (long long)s.link.receiveMaximum);
        if (s.link.maxRetained) k.add("maxRetained", (long long)s.link.maxRetained);
        o.raw("kafka", k.str());
    }
    o.add("primaryCheck", (long long)s.primaryCheckSeconds);
    o.add("receiveMaximum", (long long)s.receiveMaximum);
    o.add("topicAliasMaximum", (long long)s.topicAliasMaximum);
    o.add("maximumPacketSize", (long long)s.maximumPacketSize);
    if (s.connectTimeoutSeconds) o.add("connectTimeout", (long long)s.connectTimeoutSeconds);
    if (s.ackTimeoutSeconds) o.add("ackTimeout", (long long)s.ackTimeoutSeconds);
    o.add("maxQueuedOperations", (long long)s.maxQueuedOperations);
    if (s.storeAndForward) {
        json::Object k;
        k.add("messages", (long long)s.storeMaxMessages);
        k.add("window", (long long)s.storeWindow);
        k.add("bytes", (long long)s.storeMaxBytes);
        k.add("dropOldest", s.storeDropOldest);
        o.raw("store", k.str());
    }
    return o.str();
}

bool fromJson(const json::Value& v, AppConnectionSpec& s) {
    s.id = v.str("id");
    std::vector<std::string> servers;
    v.strings("servers", servers);
    for (const std::string& server : servers) {
        const size_t colon = server.rfind(':');
        AppEndpoint e;
        e.host = server.substr(0, colon);
        e.port = colon == std::string::npos ? 0 : (uint16_t)std::atoi(server.c_str() + colon + 1);
        s.servers.push_back(e);
    }
    s.clientId = v.str("clientId");
    s.hasUsername = v.has("username");
    s.username = v.str("username");
    s.hasPassword = v.has("password");
    s.password = v.str("password");
    s.tls = v.flag("tls");
    s.caPem = v.str("ca");
    s.serverName = v.str("serverName");
    s.certificatePem = v.str("certificate");
    s.keyPem = v.str("key");
    s.protocol = (uint8_t)v.integer("protocol", 5);
    s.keepaliveSeconds = (uint32_t)v.integer("keepalive", 30);
    s.cleanStart = v.flag("cleanStart");
    s.sessionExpirySeconds = (uint32_t)v.integer("sessionExpiry");
    if (v.has("will")) {
        const json::Value& w = v["will"];
        s.hasWill = true;
        s.will.topic = w.str("topic");
        s.will.payload = w.str("payload");
        s.will.qos = (uint8_t)w.integer("qos");
        s.will.retain = w.flag("retain");
        if (w.has("whole")) willFrom(w.str("whole"), s.will);
        s.willDelaySeconds = (uint32_t)w.integer("delay");
    }
    s.reconnectWhenAsked = v.flag("whenAsked");
    s.thisServer = v.flag("thisServer");
    if (v.has("kafka")) {
        const json::Value& k = v["kafka"];
        s.kafka = true;
        s.link.cluster = k.str("cluster");
        k.strings("in", s.link.inTopics);
        s.link.inPattern = k.str("pattern");
        s.link.outTopic = k.str("out");
        s.link.key = k.str("key");
        s.link.consumerGroup = k.str("group");
        s.link.stateConnection = k.str("stateConnection");
        s.link.maxMessageBytes = (uint32_t)k.integer("maxMessageBytes");
        s.link.queueMessages = (uint64_t)k.integer("queueMessages");
        s.link.queueBytes = (uint64_t)k.integer("queueBytes");
        s.link.receiveMaximum = (uint32_t)k.integer("receiveMaximum");
        s.link.maxRetained = (uint32_t)k.integer("maxRetained");
    }
    s.primaryCheckSeconds = (uint32_t)v.integer("primaryCheck", 60);
    s.receiveMaximum = (uint16_t)v.integer("receiveMaximum");
    s.topicAliasMaximum = (uint16_t)v.integer("topicAliasMaximum");
    s.maximumPacketSize = (uint32_t)v.integer("maximumPacketSize");
    s.connectTimeoutSeconds = (uint32_t)v.integer("connectTimeout");
    s.ackTimeoutSeconds = (uint32_t)v.integer("ackTimeout");
    s.maxQueuedOperations = (uint32_t)v.integer("maxQueuedOperations", 4096);
    if (v.has("store")) {
        const json::Value& k = v["store"];
        s.storeAndForward = true;
        s.storeMaxMessages = (uint64_t)k.integer("messages", 100000);
        s.storeMaxBytes = (uint64_t)k.integer("bytes", 64ll << 20);
        s.storeWindow = (uint32_t)k.integer("window", 256);
        s.storeDropOldest = k.flag("dropOldest");
    }
    return !s.id.empty() && (!s.servers.empty() || s.thisServer || s.kafka);
}

bool sameSpec(const AppConnectionSpec& a, const AppConnectionSpec& b) { return toJson(a) == toJson(b); }

} // namespace

// =============================================================================
// A SPARKPLUG HOST ON A CONNECTION
// =============================================================================
//
// The library's host does the protocol - STATE, sessions, seq, aliases - on
// the connection's own client. This decides when to ask for a rebirth, with
// limits, and tells the connection what each alias of the message it is about
// to hand on meant: the library sees a message first (a client's hooks come
// before its handler), so its tables are this message's.

struct AppConnections::Host {
    AppSparkplugHostSpec spec;
    std::unique_ptr<MqttSparkplugHost> library;
    // What the message being received means, for received() straight after:
    // the library's own names, pointed at - copied only when they differ from
    // what this topic's last message had (a hundred strings a DDATA, made and
    // thrown away, when they did not).
    struct NameRef {
        uint64_t alias;
        const char* name;    // the library's; nullptr: not known
        uint32_t datatype;
        bool byName;         // named in the message, no alias (AppSparkplugName::byName)
    };
    std::vector<NameRef> names;
    static bool same(const AppSparkplugNames& kept, const std::vector<NameRef>& now) {
        if (kept.size() != now.size()) return false;
        for (size_t i = 0; i < now.size(); i++) {
            const AppSparkplugName& k = kept[i];
            if (k.alias != now[i].alias || k.datatype != now[i].datatype || k.byName != now[i].byName) return false;
            if (now[i].name == nullptr ? !k.name.empty() : k.name != now[i].name) return false;
        }
        return true;
    }
    static AppSparkplugNames copied(const std::vector<NameRef>& now) {
        AppSparkplugNames out(now.size());
        for (size_t i = 0; i < now.size(); i++) {
            out[i].alias = now[i].alias;
            if (now[i].name != nullptr) out[i].name = now[i].name;
            out[i].datatype = now[i].datatype;
            out[i].byName = now[i].byName;
        }
        return out;
    }
    // What each birth's Templates say their members are: "<metric>\x1f<member>"
    // (deeper members "\x1f" again), and in an NBIRTH each definition's,
    // "\x1e<definition>\x1f<member>" - by node, then "" (its NBIRTH) or the
    // device. Data names a member and need not say its datatype.
    std::map<std::string, std::map<std::string, AppSparkplugNames>> memberTypes;
    static void membersOf(const uint8_t* bytes, size_t length, const std::string& path, int depth,
                          AppSparkplugNames& out) {
        if (depth > 16 || bytes == nullptr || length == 0) return;
        MqttSparkplugTemplate t(length / 2 + 8, length + 64);
        if (mq_sparkplugDecodeTemplate(bytes, length, t) != MqttSparkplugError::None) return;
        for (size_t i = 0; i < t.members.metricCount; i++) {
            const MqttSparkplugMetric& member = t.members.metrics[i];
            if (member.name == nullptr) continue;
            const std::string at = path + '\x1f' + member.name;
            if (!member.datatypeAbsent && member.value.type != MqttSparkplugDataType::Unknown) {
                AppSparkplugName n;
                n.name = at;
                n.datatype = (uint32_t)member.value.type;
                n.byName = true;
                out.push_back(n);
            }
            if (member.value.type == MqttSparkplugDataType::Template) {
                membersOf(member.value.as.bytes.data, member.value.as.bytes.length, at, depth + 1, out);
            }
        }
    }
    // By topic: the names its last message carried, shared with the next
    // that carries the same (AppMessage::sparkplugNames).
    std::map<std::string, std::shared_ptr<const AppSparkplugNames>> shared;
    uint8_t flags = 0;
    bool fresh = false;
    std::map<std::string, uint32_t> gapsSeen;                // node -> its gaps at its last message
    std::map<std::string, Clock::time_point> lastAsked;      // node -> its last rebirth request
    std::map<std::string, mq_time_t> reorderAnswered;        // node -> the gap already answered
    uint64_t rebirths = 0;
    // THE NODES IT HAS SEEN BORN, by keyOf(), kept in the state directory
    // (AppConnections::_hostNodes): a node born while this server was down, or
    // before its subscription was in effect, and with nothing to report since,
    // would otherwise not be known until its next message.
    std::set<std::string>* seen = nullptr;
    bool seenChanged = false;
    size_t offlineMax = 0;                                   // offline-nodes-max
    // What it asks of them as its session begins, until each is born or asked:
    // the interval, or a full queue, may have the request wait.
    std::set<std::string> owed;
    Clock::time_point owedNext;
    bool kafka = false;                                      // on a Kafka link
    bool wasHeard = false;
    // Whether what a node publishes now reaches it. A Kafka link has no
    // subscription to wait for: what came before it is read too.
    bool heard() const { return kafka ? library->isBorn() : library->isAnnounced(); }
    uint32_t failures = 0;                                   // decode failures already answered
    // Each node's births as they arrived - "" its NBIRTH, else a device's
    // DBIRTH - for what they say of each metric beside its value (ListNodes):
    // an application that starts after them reads them here, and no node is
    // asked to be born again for it. An NBIRTH replaces them all.
    std::map<std::string, std::map<std::string, std::string>> births;
    bool birth = false, nodeBirth = false;                  // the message being received
    std::string birthOf, birthDevice;

    static std::string keyOf(const char* group, const char* node) {
        return std::string(group ? group : "") + "/" + (node ? node : "");
    }

    // AN OFFLINE NODE THE LIBRARY LET GO (sparkplug.offline-nodes-max) is let
    // go here too: its births, its names, what was asked of it. Kept, they
    // were the memory a host never gave back - every node id it ever saw.
    uint32_t forgottenSeen = 0;
    uint64_t forgottenSaid = 0;
    bool tracked(const std::string& key) const {
        const size_t slash = key.find('/');
        if (slash == std::string::npos) return false;
        return library->findNode(key.substr(0, slash).c_str(), key.substr(slash + 1).c_str()) != nullptr;
    }
    template <typename Map>
    void keepTracked(Map& map) {
        for (auto it = map.begin(); it != map.end();) {
            if (tracked(it->first)) ++it;
            else it = map.erase(it);
        }
    }
    void sawBorn(const std::string& key) {
        if (seen == nullptr || !seen->insert(key).second) return;
        seenChanged = true;
        // Those not heard again since a restart count as offline ones do.
        if (seen->size() > library->nodeCount() + offlineMax) keepTrackedSeen();
    }
    void keepTrackedSeen() {
        if (seen == nullptr) return;
        for (auto it = seen->begin(); it != seen->end();) {
            if (tracked(*it)) {
                ++it;
            } else {
                it = seen->erase(it);
                seenChanged = true;
            }
        }
    }
    // Its session has begun: every node it knows and has not seen born in it.
    void askAll() {
        owed.clear();
        owedNext = Clock::time_point();
        for (size_t i = 0; i < library->nodeCount(); i++) {
            const MqttSparkplugTrackedNode* node = library->nodeAt(i);
            if (node != nullptr) owed.insert(keyOf(node->group.c_str(), node->node.c_str()));
        }
        if (!kafka && seen != nullptr) owed.insert(seen->begin(), seen->end());
    }
    void askOwed(Clock::time_point now) {
        if (owed.empty() || now < owedNext) return;
        owedNext = now + std::chrono::milliseconds(250);
        for (auto it = owed.begin(); it != owed.end();) {
            const size_t slash = it->find('/');
            const std::string group = it->substr(0, slash), node = it->substr(slash + 1);
            const MqttSparkplugTrackedNode* known = library->findNode(group.c_str(), node.c_str());
            if ((known != nullptr && known->online) || !library->watching(group.c_str()) ||
                ask(group.c_str(), node.c_str(), false)) {
                it = owed.erase(it);
            } else {
                ++it;
            }
        }
    }
    void letGoForgotten() {
        keepTrackedSeen();
        keepTracked(gapsSeen);
        keepTracked(lastAsked);
        keepTracked(reorderAnswered);
        keepTracked(births);
        keepTracked(memberTypes);
        // By topic: spBv1.0/<group>/<kind>/<node>[/<device>].
        for (auto it = shared.begin(); it != shared.end();) {
            const std::string& topic = it->first;
            const size_t a = topic.find('/'), b = a == std::string::npos ? a : topic.find('/', a + 1);
            const size_t c = b == std::string::npos ? b : topic.find('/', b + 1);
            if (c == std::string::npos) {
                ++it;
                continue;
            }
            const size_t d = topic.find('/', c + 1);
            const std::string group = topic.substr(a + 1, b - a - 1);
            const std::string node = topic.substr(c + 1, d == std::string::npos ? std::string::npos : d - c - 1);
            if (library->findNode(group.c_str(), node.c_str()) != nullptr) ++it;
            else it = shared.erase(it);
        }
    }

    // A rebirth, unless this node was asked within the limit (or a person asks).
    bool ask(const char* group, const char* node, bool force) {
        const std::string key = keyOf(group, node);
        const Clock::time_point now = Clock::now();
        auto last = lastAsked.find(key);
        if (!force && last != lastAsked.end() &&
            now - last->second < std::chrono::milliseconds(spec.rebirthMinIntervalMs)) {
            return false;
        }
        if (!library->requestRebirth(group, node)) return false;
        lastAsked[key] = now;
        rebirths++;
        return true;
    }

    static void inbound(void* context, const MqttSparkplugInbound& in) {
        Host& h = *static_cast<Host*>(context);
        h.names.clear();
        h.flags = 0;
        h.fresh = true;
        h.nodeBirth = in.type == MqttSparkplugType::NBirth;
        h.birth = h.nodeBirth || in.type == MqttSparkplugType::DBirth;
        if (h.birth) {
            h.birthOf = keyOf(in.group, in.node);
            h.birthDevice = in.device ? in.device : "";
            h.sawBorn(h.birthOf);
        }
        const MqttSparkplugTrackedNode* node = h.library->findNode(in.group, in.node);
        const bool data = in.type == MqttSparkplugType::NData || in.type == MqttSparkplugType::DData;
        if (h.birth && in.payload != nullptr) {
            std::map<std::string, AppSparkplugNames>& byDevice = h.memberTypes[h.birthOf];
            if (h.nodeBirth) byDevice.clear();
            AppSparkplugNames& types = byDevice[h.birthDevice];
            types.clear();
            for (size_t i = 0; i < in.payload->metricCount; i++) {
                const MqttSparkplugMetric& m = in.payload->metrics[i];
                if (m.value.type != MqttSparkplugDataType::Template || m.name == nullptr) continue;
                bool definition = false;
                const uint8_t* ref = nullptr;
                size_t refLength = 0;
                mq_sparkplugTemplateHeader(m.value.as.bytes.data, m.value.as.bytes.length, definition, ref, refLength);
                membersOf(m.value.as.bytes.data, m.value.as.bytes.length,
                          (definition ? std::string("\x1e") : std::string()) + m.name, 0, types);
            }
            if (types.empty()) byDevice.erase(h.birthDevice);
            if (byDevice.empty()) h.memberTypes.erase(h.birthOf);
        }
        bool unknownAlias = false;
        for (size_t i = 0; in.payload != nullptr && i < in.payload->metricCount; i++) {
            const MqttSparkplugMetric& m = in.payload->metrics[i];
            if (!m.hasAlias) {
                // Named, as a node that sends names may: its datatype is the
                // birth's too, or a signed value read as unsigned (-128 as
                // 4294967168) - data need not carry one.
                if (data && node != nullptr && m.name != nullptr) {
                    const MqttSparkplugTrackedMetric* t = node->find(m.name, in.device);
                    if (t != nullptr && t->type != MqttSparkplugDataType::Unknown) {
                        h.names.push_back(Host::NameRef{0, t->name.c_str(), (uint32_t)t->type, true});
                    }
                }
                continue;
            }
            const char* name = node ? node->metricName(m.alias) : nullptr;
            if (!name && data) unknownAlias = true;
            h.names.push_back(Host::NameRef{m.alias, name, node ? (uint32_t)node->metricType(m.alias) : 0, false});
        }
        // A Template in data: its members' datatypes from the births - the
        // device's first, then the NBIRTH's (its instances and definitions).
        if (data && in.payload != nullptr) {
            bool templated = false;
            for (size_t i = 0; i < in.payload->metricCount && !templated; i++) {
                templated = in.payload->metrics[i].value.type == MqttSparkplugDataType::Template;
            }
            auto known = templated ? h.memberTypes.find(keyOf(in.group, in.node)) : h.memberTypes.end();
            if (known != h.memberTypes.end()) {
                for (const char* device : {in.device, (const char*)""}) {
                    if (device == nullptr) continue;
                    auto types = known->second.find(device);
                    if (types == known->second.end()) continue;
                    for (const AppSparkplugName& n : types->second) {
                        h.names.push_back(Host::NameRef{0, n.name.c_str(), n.datatype, true});
                    }
                    if (*device == '\0') break;
                }
            }
        }
        bool gap = false;
        if (node != nullptr) {
            if (in.type == MqttSparkplugType::NDeath && node->online) h.flags |= AppMessage::kSparkplugStale;
            uint32_t& seen = h.gapsSeen[keyOf(in.group, in.node)];
            if (node->gaps > seen) {
                h.flags |= AppMessage::kSparkplugGap;
                gap = true;
            }
            seen = node->gaps;
        }
        if (!h.spec.rebirthOnGap) return;
        const bool noSession = (data || in.type == MqttSparkplugType::DBirth) && (node == nullptr || !node->online);
        if ((gap && h.spec.reorderTimeoutMs == 0) || unknownAlias || noSession) h.ask(in.group, in.node, false);
    }
};

// =============================================================================
// A SPARKPLUG EDGE NODE ON A CONNECTION
// =============================================================================
//
// The library's node does the protocol on the connection's own client. Values
// set while it is not born are kept in the outbox under this node's key, and
// sent with is_historical once it is.

struct AppConnections::EdgeNode {
    AppSparkplugEdgeNodeSpec spec;
    std::unique_ptr<MqttSparkplugNode> library;
    uint64_t history = 0, historyLost = 0, historyBytes = 0;
    // WHAT IT KEPT, READ BACK A PAGE AT A TIME as it starts (restoreSome):
    // counted, and the newest of each metric its current value, before it is
    // born. Up to the id the outbox had reached when it started (what it keeps
    // after that is counted as it is kept); key 0 history_first's, 1 the rest.
    bool restoring = false;
    int restoreKey = 0;
    uint64_t restoreAfter = 0, restoreUpTo = 0;
    // What SetValues did with what it was given, in all: published live, kept
    // as history (in outbox.db); and live values the replay window wrote to
    // outbox.db for waiting write-after-ms unproven.
    uint64_t valuesSent = 0, valuesKept = 0, replayWritten = 0;
    // Its metrics' names by alias, for the commands that come to it - made
    // once, shared by every one, made again when its declarations change.
    std::shared_ptr<const AppSparkplugNames> commandNames;
    // NCMD and DCMD for it that no group on its connection took: dropped.
    uint64_t commandsUnclaimed = 0;
    // SetValues refused while its link was behind (setValues `busy`).
    uint64_t busyRefused = 0;
    // Its last kCalls SetValues, microseconds: waiting for the manager's
    // thread, and run there (published, or kept).
    static const size_t kCalls = 1024;
    std::vector<uint32_t> callWait, callRun;
    size_t callNext = 0;
    void timed(uint64_t waitUs, uint64_t runUs) {
        if (callWait.size() < kCalls) {
            callWait.push_back((uint32_t)std::min<uint64_t>(waitUs, 0xFFFFFFFFu));
            callRun.push_back((uint32_t)std::min<uint64_t>(runUs, 0xFFFFFFFFu));
            return;
        }
        callWait[callNext] = (uint32_t)std::min<uint64_t>(waitUs, 0xFFFFFFFFu);
        callRun[callNext] = (uint32_t)std::min<uint64_t>(runUs, 0xFFFFFFFFu);
        callNext = (callNext + 1) % kCalls;
    }
    // The bytes of each span metric's current value, by its index: the
    // library's node keeps a span into them until the next value (a rebirth
    // reads it), so they outlive the call that set them - each in a buffer of
    // its own, which stays put when metrics before it are removed and the
    // table closes up (redeclare()).
    std::vector<std::unique_ptr<std::string>> values;
    // By index: its declaration's history_first - what it keeps goes first.
    std::vector<char> first;
    // History sent this session: QoS 0, so it leaves the outbox only once a
    // probe the node sent after it is answered (MqttSparkplugNode::proveNow) -
    // lost with the link, or withdrawn by a rebirth, before then, it goes
    // again after the next birth, is_historical as before.
    struct Sent {
        uint64_t id;
        Clock::time_point at;
        size_t bytes;
        uint32_t probe;          // the node's probesSent() when it went: proven once a later probe is answered
    };
    std::vector<Sent> sentHistory;
    std::unordered_set<uint64_t> inFlight;   // sentHistory's ids: passed over when read again
    uint32_t walksSeen = 0;      // the node's serverWalks() last acted on
    uint32_t commandsSeen = 0;   // the node's commandsApplied() its writes were last let go at
    // EACH DEVICE'S HISTORY IN ITS OWN ORDER. What it kept is read in one id
    // order, by class (history_first's, then the rest): at or before
    // sentUpTo, every value is sent and on its way, or of a device waiting.
    uint64_t sentUpTo[2] = {0, 0};
    // A device offline: Sparkplug sends a device's data only while it is
    // born, so its values are passed over where they are met, and wait - the
    // other devices' go on. (They waited behind it: one PLC dead held back
    // every device's history for as long as it stayed dead.) By class, each
    // with the id before the first of it passed over. Born again
    // (devicesBornSeen), it is read again from there, in its order, what went
    // meanwhile passed over (inFlight).
    std::map<std::string, uint64_t> waiting[2];
    uint32_t devicesBornSeen = 0;    // the node's birthCount() waiting was last looked at under
    // Nothing to send now: what it kept next is of a device or metric it does
    // not know, and the application has not declared the node since this
    // start (held, and all after it, in its place); or all that is left is
    // on its way or of devices waiting. Not read again every pass until
    // something changes - a declaration (applyEdgeNode), a device online
    // (deviceState, a birth), a new session, a value kept, or the oldest let go.
    bool held = false;
    // A new session, or a birth: what is not proven goes again, from the first.
    void sendAgain() {
        sentHistory.clear();
        inFlight.clear();
        sentUpTo[0] = sentUpTo[1] = 0;
        waiting[0].clear();
        waiting[1].clear();
        held = false;
    }
    uint32_t birthsSeen = 0;     // the node's nodeBirthCount() the sent history went out under
    // history_rate: values it may send now, filled as time passes.
    double tokens = 0;
    Clock::time_point tokensAt;
    // What it keeps lost - a limit dropped the oldest, or values too old,
    // unreadable or no longer declared went: said once for each cause, in the
    // log and to watchers, until what it kept is empty again.
    bool dropping = false;
    uint8_t droppingWhy = 0;     // the causes said (LOST_*)
    uint64_t droppedSince = 0;
    // And while it goes on, how many so far again, backed off: the line that
    // closes it comes only once what it kept is empty, and a server killed
    // before then had said only the first of what it lost.
    SaidSince lossSaid;
    Clock::time_point expiredAt;
    // Devices the application took offline (SetDeviceState): a declaration
    // changed does not bring one back.
    std::set<std::string> devicesOff;
    // What a watcher was told last (announceEdge).
    std::string announced;
    uint64_t announcedCounts = 0;
    Clock::time_point announcedAt;
    // WHAT OUTLIVES A RESTART (AppConnections::saveEdgeState): the bdSeq last
    // used, so a node started again moves on from it rather than from zero,
    // and every metric's current value with when it was set, so the birth
    // after a restart carries what the application last gave - not nulls,
    // which a host would put over the values it had. A transient one is not
    // written: it is not to be stored anywhere.
    //
    // By index: whether the application gave it a value. Not given, the
    // library has a null since it was declared (declareMetric).
    std::vector<char> given;
    // When its current value was set, as the application said; 0: none given.
    uint64_t givenAt(size_t index) const { return given[index] ? library->valueTimeAt(index) : 0; }
    int savedBdSeq = -1;
    bool valuesChanged = false, saveFailed = false;
    Clock::time_point savedAt;
    // ITS REPLAY WINDOW, OUTSIDE THE PROCESS. What it published live and has
    // not proven delivered (MqttSparkplugNode::replayWindow) is memory, and a
    // link that dies without a word leaves up to a keep-alive and a half of it
    // in a socket that led nowhere: killed then, or the power cut, it was
    // lost - the window gone, nothing to send again. Every change to the
    // window is told here (replayJournal) and written to outbox.db, under its
    // synchronous setting, before the SetValues that caused it is answered;
    // put back in the window when the node starts again, it goes after the
    // next birth as history, as it would have had the process lived.
    std::vector<ConnectionOutbox::ReplayChange> journal;     // told, not yet looked at
    bool journalFailed = false;                              // said once
    // WRITTEN ONLY IF IT WAITS (writeJournal(e, false)): a value held in the
    // window is written to outbox.db only once it has been held
    // write-after-ms unproven - delivered sooner, as nearly every one is,
    // it never touches the disk. Every live value went to the disk and was
    // deleted again a moment later: at 10,000 values a second, 150 GB a day
    // of an SD card's or eMMC's wear, and most of the server's CPU. Kept
    // here meanwhile; `written`, what outbox.db holds.
    std::map<uint64_t, std::pair<ConnectionOutbox::ReplayChange, Clock::time_point>> unwritten;
    std::set<uint64_t> written;
    static void journaled(void* context, const MqttSparkplugReplayChange& change) {
        EdgeNode& e = *static_cast<EdgeNode*>(context);
        ConnectionOutbox::ReplayChange c;
        c.value.serial = change.serial;
        switch (change.event) {
            case MqttSparkplugReplayEvent::Cleared:
                e.journal.clear();                           // all of it goes: what was before, too
                c.kind = ConnectionOutbox::ReplayChange::Cleared;
                break;
            case MqttSparkplugReplayEvent::Released:
                c.kind = ConnectionOutbox::ReplayChange::Released;
                break;
            case MqttSparkplugReplayEvent::Held: {
                const MqttSparkplugPoint* point = e.library->pointAt(change.point);
                if (point == nullptr) return;
                const char* device = e.library->deviceOf(change.point);
                // A live-only device's values are never written to the disk:
                // its release then finds nothing to take off (writeJournal).
                if (device && !e.spec.liveOnlyDevices.empty() && e.spec.liveOnlyDevices.count(device)) return;
                c.kind = ConnectionOutbox::ReplayChange::Held;
                c.value.device = device ? device : "";
                c.value.name = point->name.c_str();
                c.value.type = (uint32_t)change.value.type;
                c.value.isNull = change.value.isNull;
                c.value.bits = change.value.isNull ? 0 : change.value.as.unsignedValue;
                c.value.timestamp = change.timestamp;
                c.value.quality = change.quality;
                break;
            }
        }
        e.journal.push_back(std::move(c));
    }
    // What it keeps, by class: history_first's drain before the rest.
    std::string key() const { return "sparkplug-node:" + spec.id; }
    std::string firstKey() const { return "sparkplug-node-first:" + spec.id; }
    const char* device(const std::string& d) const { return d.empty() ? nullptr : d.c_str(); }
    // A metric's current value - what the next NDATA, or the next birth,
    // carries, with its own time and quality - its text in `values`. Given,
    // whether or not it changed: one published live is the library's current
    // value already, and was taken for never given - null in the next birth
    // of a declaration changed, and after a restart. Refused, it is not.
    void setCurrent(size_t index, MqttSparkplugValue value, const std::string& text, uint64_t at, int32_t quality,
                    bool transient) {
        // The text it replaces lives until setTimedAt() has compared the two:
        // the library's current value still points into it.
        std::string previous;
        if (value.isSpan() && !value.isNull) {
            if (!values[index]) values[index].reset(new std::string());
            previous = text;                    // a buffer of its own: see `values`
            values[index]->swap(previous);
            value.as.bytes.data = (const uint8_t*)values[index]->data();
            value.as.bytes.length = (uint32_t)values[index]->size();
        }
        if (!library->setTimedAt(index, value, at, quality, transient)) return;
        given[index] = 1;
        valuesChanged = true;
    }
    // The tables by index, as long as the library's.
    void sized() {
        const size_t n = library->pointCount();
        values.resize(n);
        given.resize(n, 0);
        first.resize(n, 0);
    }
};

namespace {

// A value kept while the node was not born, as an outbox message: its metric
// name the topic, its device the publisher, its time the broker time. The
// payload: its datatype (the top bit: a quality follows), null, the value's
// bits, its quality when not Good, and a span's bytes. Read back from before
// quality was kept too: none, Good.
const uint32_t kKeptQuality = 0x80000000u;

AppMessage keptValue(const std::string& device, const AppSparkplugSet& set, int32_t quality) {
    AppMessage m;
    m.topic = set.name;
    m.clientId = device;
    m.brokerTimeMs = (int64_t)set.timestamp;
    const uint32_t type = (uint32_t)set.value.type | (quality != MQ_SP_QUALITY_GOOD ? kKeptQuality : 0);
    m.payload.assign((const char*)&type, sizeof type);
    m.payload.push_back(set.value.isNull ? 1 : 0);
    m.payload.append((const char*)&set.value.as.unsignedValue, sizeof set.value.as.unsignedValue);
    if (quality != MQ_SP_QUALITY_GOOD) m.payload.append((const char*)&quality, sizeof quality);
    if (set.value.isSpan()) m.payload += set.text;
    return m;
}

bool valueOfKept(const AppMessage& m, AppSparkplugSet& set) {
    size_t head = sizeof(uint32_t) + 1 + sizeof(uint64_t);
    if (m.payload.size() < head) return false;
    uint32_t type = 0;
    std::memcpy(&type, m.payload.data(), sizeof type);
    set.name = m.topic;
    set.timestamp = (uint64_t)m.brokerTimeMs;
    set.quality = MQ_SP_QUALITY_GOOD;
    set.hasQuality = false;
    if (type & kKeptQuality) {
        if (m.payload.size() < head + sizeof(int32_t)) return false;
        std::memcpy(&set.quality, m.payload.data() + head, sizeof set.quality);
        set.hasQuality = true;
        head += sizeof(int32_t);
        type &= ~kKeptQuality;
    }
    set.value.type = (MqttSparkplugDataType)type;
    set.value.isNull = m.payload[sizeof type] != 0;
    std::memcpy(&set.value.as.unsignedValue, m.payload.data() + sizeof type + 1, sizeof(uint64_t));
    if (set.value.isSpan()) {
        set.text = m.payload.substr(head);
        set.value.as.bytes.data = (const uint8_t*)set.text.data();
        set.value.as.bytes.length = (uint32_t)set.text.size();
    }
    return true;
}

// Declared on the node with what its births say; its index, or -1. Its value
// a null since `since`: that is when it was not known, not the moment of each
// birth that says so - which, later than a value read before the birth and
// given after it, had a host keep the null.
int declareMetric(MqttSparkplugNode& node, const AppSparkplugMetricDeclaration& m, uint64_t since) {
    const MqttSparkplugDataType type = (MqttSparkplugDataType)m.datatype;
    const char* device = m.device.empty() ? nullptr : m.device.c_str();
    if (device) {
        if (m.writable) node.declareWritableFor(device, m.name.c_str(), type);
        else node.declareFor(device, m.name.c_str(), type);
    } else {
        if (m.writable) node.declareWritable(m.name.c_str(), type);
        else node.declare(m.name.c_str(), type);
    }
    const int at = node.indexOf(device, m.name.c_str());
    if (at < 0) return -1;
    MqttSparkplugValue none;
    none.type = type;
    none.isNull = true;
    node.setTimedAt((size_t)at, none, since);
    const bool range = m.hasRange && m.low < m.high;
    if (m.properties.empty()) {
        if (!m.units.empty()) node.unitsAt((size_t)at, m.units.c_str());
        if (range) node.rangeAt((size_t)at, m.low, m.high);
    } else {
        // engUnit and the range go in with the rest: a metric has four
        // property slots, and those three and Quality fill them
        // (MqttSparkplugNode::propertiesAt).
        MqttSparkplugProperty own[3];
        size_t count = 0;
        if (!m.units.empty()) own[count++] = mq_spEngUnit(m.units.c_str());
        if (range) {
            own[count++] = mq_spEngLow(m.low);
            own[count++] = mq_spEngHigh(m.high);
        }
        std::string all;
        if (count > 0) {
            MqttSparkplugError error = MqttSparkplugError::None;
            all.resize(mq_sparkplugEncodePropertySet(nullptr, 0, own, count, error));
            if (!all.empty()) mq_sparkplugEncodePropertySet((uint8_t*)&all[0], all.size(), own, count, error);
        }
        all += m.properties;
        node.propertiesAt((size_t)at, (const uint8_t*)all.data(), all.size());
    }
    if (m.deadband != 0 || m.deadbandPercent != 0) node.deadbandAt((size_t)at, m.deadband, m.deadbandPercent);
    return at;
}

// What a birth says of it is the same: a change otherwise (a deadband, which
// class its history is) needs no birth.
bool sameInBirth(const AppSparkplugMetricDeclaration& a, const AppSparkplugMetricDeclaration& b) {
    return a.name == b.name && a.device == b.device && a.datatype == b.datatype && a.writable == b.writable &&
           a.units == b.units && a.hasRange == b.hasRange && (!a.hasRange || (a.low == b.low && a.high == b.high)) &&
           a.properties == b.properties;
}

// The declarations of one device ("": the node's own), in order.
const AppSparkplugDeclarations::Block& declarationsOf(const AppSparkplugEdgeNodeSpec& spec, const std::string& device) {
    return spec.metrics.of(device);
}

// A block both share is the same without a look; only a changed one is compared.
bool sameDeclarations(const AppSparkplugEdgeNodeSpec& a, const AppSparkplugEdgeNodeSpec& b,
                      const std::string& device) {
    if (a.metrics.shares(b.metrics, device)) return true;
    const AppSparkplugDeclarations::Block& x = declarationsOf(a, device);
    const AppSparkplugDeclarations::Block& y = declarationsOf(b, device);
    if (x.size() != y.size()) return false;
    for (size_t i = 0; i < x.size(); i++) {
        if (!sameInBirth(x[i], y[i])) return false;
    }
    return true;
}

bool sameTemplates(const AppSparkplugEdgeNodeSpec& a, const AppSparkplugEdgeNodeSpec& b) {
    if (a.templates.size() != b.templates.size()) return false;
    for (size_t i = 0; i < a.templates.size(); i++) {
        if (a.templates[i].name != b.templates[i].name || a.templates[i].encoded != b.templates[i].encoded) return false;
    }
    return true;
}

// The name a Template instance's template_ref gives; "" when it has none.
std::string templateRefOf(const MqttSparkplugValue& value) {
    bool isDefinition = false;
    const uint8_t* ref = nullptr;
    size_t length = 0;
    if (!mq_sparkplugTemplateHeader(value.as.bytes.data, value.as.bytes.length, isDefinition, ref, length) ||
        isDefinition || ref == nullptr) {
        return std::string();
    }
    return std::string((const char*)ref, length);
}

// A Sparkplug host's or edge node's Will (STATE offline, NDEATH) is put on the
// connection, which ends its session to take it - and a connection that
// reconnects only when asked then waited for ever, born never, saying nothing.
std::string whenAskedRefusal(const AppConnectionSpec& connection, const char* what) {
    return "the connection \"" + connection.id + "\" reconnects only when asked: a Sparkplug " + what +
           " puts its Will on it, which needs a connection that reconnects by itself";
}

// An edge node's file in the state directory: its id hashed (FNV-1a), since an
// edge node's id may hold what a file name may not. The id is in the file too,
// and checked.
std::string edgeStateName(const std::string& id) {
    uint64_t h = 1469598103934665603ull;
    for (unsigned char ch : id) {
        h ^= ch;
        h *= 1099511628211ull;
    }
    char name[48];
    std::snprintf(name, sizeof name, "sparkplug-node-%016llx.json", (unsigned long long)h);
    return name;
}

std::string hexOf(const std::string& bytes) {
    static const char digits[] = "0123456789abcdef";
    std::string out;
    out.reserve(bytes.size() * 2);
    for (unsigned char c : bytes) {
        out.push_back(digits[c >> 4]);
        out.push_back(digits[c & 15]);
    }
    return out;
}

std::string bytesOfHex(const std::string& hex) {
    auto nibble = [](char c) { return c <= '9' ? c - '0' : (c | 0x20) - 'a' + 10; };
    std::string out;
    for (size_t i = 0; i + 1 < hex.size(); i += 2) out.push_back((char)(nibble(hex[i]) << 4 | nibble(hex[i + 1])));
    return out;
}

} // namespace

// =============================================================================
// ONE CONNECTION
// =============================================================================

struct AppConnections::Connection {
    AppConnections* owner = nullptr;
    AppConnectionSpec spec;
    std::unique_ptr<MqttTransport> transport;
    // The same transport, typed, for its own words when a connect fails (this target has no RTTI).
    const MqttTcpTransport* tcp = nullptr;
#if MQTT_TLS_SOCKETS
    const MqttTlsTransport* tls = nullptr;
#endif
    // THE GROUPS' FILTERS FIRST IN EVERY SESSION. A host on the connection
    // publishes its STATE birth as its session begins, and Sparkplug wants
    // the namespace subscribed before that [tck-id-host-topic-phid-birth-sub-
    // required]: a host that watches one group subscribes only that group,
    // and the spBv1.0/# its consumers' groups want went after the STATE. A
    // layer sees the session begin in the order it attached, so this one is
    // attached before any host or edge node. Declared before the client,
    // which is destroyed first and never reaches it again.
    struct Filters : MqttClientHook {
        Connection* connection = nullptr;
        void sessionEstablished(bool) override { connection->owner->subscribeFilters(*connection, true); }
    } filters;
    MqttClient client;
    // THIS SERVER, A SESSION ON EVERY SHARD. `client`'s is shard 0's
    // ("local-s0-<id>"); one more client a shard takes what that shard's
    // publishers send (MqttBrokerConfig::shardLocalLogins), each message handed
    // on to `client` (MqttClient::handOn), so every hook - the host's, the
    // edge node's - sees it as its own. Their subscriptions are `client`'s,
    // copied (copySubscriptions); no Will, nothing published. One session took
    // every shard's messages, and the shard that held it did the delivering
    // for all of them: twice the others' work at a platform's storm.
    struct Receiver {
        Connection* main = nullptr;
        std::unique_ptr<MqttTransport> transport;     // before the client: it goes after it
        std::string clientId;
        MqttClient client;
        std::vector<std::pair<std::string, uint8_t>> copied;    // filter and options, as asked of it
        uint64_t readSeen = 0;                                  // client.bytesReceived() counted
        static void got(void* context, const MqttMessage& message) {
            static_cast<Receiver*>(context)->main->client.handOn(message);
        }
    };
    std::vector<std::unique_ptr<Receiver>> receivers;
    std::string ownId;                         // its client id on shard 0, "local-s0-..."
    Clock::time_point copiedAt;
    // Where the last server sent it (0x9C, 0x9D with a Server Reference), for
    // the next attempt only; the host the client connects to now.
    AppEndpoint redirect;
    bool redirected = false;
    uint64_t redirects = 0;
    std::string redirectHost;

    AppConnectionState state = AppConnectionState::Connecting;
    uint32_t serverIndex = 0;
    bool sessionPresent = false;
    std::string lastError;
    int64_t sinceMs = 0;
    uint64_t messagesIn = 0, messagesOut = 0;
    // Everything the connection sent, whoever gave it - a publish of the API's,
    // the edge node's NDATA and DDATA, a host's STATE, store and forward - as
    // the client counts it (countTraffic): messagesOut counted only the API's
    // and store and forward's, and stayed 0 while an edge node sent 10,000
    // values a second. Bytes too, its receivers' (other shards') included.
    uint64_t bytesIn = 0, bytesOut = 0;
    uint32_t publishedSeen = 0;                // client.status().published counted
    uint64_t sentSeen = 0, readSeen = 0;       // client.bytesSent(), bytesReceived() counted
    // Reading held for room in its groups (service()): now, times, how long before now.
    bool held = false;
    uint64_t holds = 0, heldMs = 0;
    Clock::time_point heldSince;

    MqttState seen = MqttState::Idle;          // the client's state at the last look
    bool attempting = false;                   // a connect() is in progress
    bool reachedThisAttempt = false;           // ...and got to Connected
    bool asked = false;                        // reconnect() wants a new attempt now
    Clock::time_point nextAttempt = Clock::now();
    // The backoff the next failure waits up to (full jitter, nextDelay()): it
    // doubles to kBackoffMaxMs and starts again only after a connection that
    // stayed up kStableMs - so a broker that accepts and drops at once is not
    // asked every 200 ms, and a site's gateways do not come back in step.
    uint32_t backoffMs = 1000;
    Clock::time_point upSince;
    // Back to the first server: how often it went wrong lately - each time, the
    // first is checked half as often (a load balancer that takes TCP for a
    // broker that is down would otherwise move the connection every minute).
    bool switchedBack = false;
    bool walkOwed = false;       // its edge node left this server for its primary host: the next one
    uint32_t primaryFailures = 0;
    // Store and forward: the other broker said quota exceeded (0x97) - nothing
    // more is sent until then, and what it refused goes again.
    Clock::time_point forwardAfter;
    uint32_t quotaBackoffMs = 0;

    std::map<std::string, uint8_t> subscribed; // what the remote broker has been asked for, with its options
    // ITS SPARKPLUG HOST'S OR EDGE NODE'S OWN FILTERS, UNSUBSCRIBED WHILE A
    // GROUP'S WIDER ONE COVERS THEM (filter -> its options), to be subscribed
    // again once none does (deOverlap). A broker may send a message once for
    // each subscription it matches - MQTT allows it - and a host's
    // spBv1.0/G/# beside a group's spBv1.0/# brought every Sparkplug message
    // to the application twice.
    std::map<std::string, uint8_t> covered;
    size_t heldSeen = (size_t)-1;   // the client's subscriptions when deOverlap last looked
    bool coverOwed = false;         // a group's filter was answered: look again
    // EVERY FILTER ASKED FOR A GROUP that the other broker may hold: from its
    // first SUBSCRIBE to the answer to its UNSUBSCRIBE, over any number of
    // sessions - a group gone while the link was down leaves here, and is
    // unsubscribed as the next session begins. Its entry is what the client
    // calls back with (subscribed, unsubscribed), at every session's SUBACK:
    // freed at the first answer, the next one read it.
    struct GroupFilter {
        Connection* connection = nullptr;
        std::string filter;
        bool leaving = false;       // its UNSUBSCRIBE is on the way
    };
    std::map<std::string, GroupFilter> groupFilters;
    // One the other broker refused - its subscription quota, a filter it does
    // not allow - with why: counted, logged and said in ConnectionInfo, and
    // asked again at the next change or session. It was sent and forgotten:
    // the 33rd filter on a broker that takes 32 was never subscribed, and
    // nothing anywhere said so.
    std::map<std::string, std::string> refusedFilters;      // filter: why
    uint64_t subscriptionsRefused = 0;
    // Messages larger than the other broker takes (its Maximum Packet Size),
    // never sent: the client's and an edge node's own refusals, as last seen.
    uint64_t tooLargeSeen = 0;
    // What a host or edge node on it lost or refused, as last logged (at most a minute apart).
    uint64_t replayLostSaid = 0, nodesRefusedSaid = 0, metricsRefusedSaid = 0;
    Clock::time_point lossSaidAt;
    bool filtersChanged = true;
    bool filtersThisSession = false;       // subscribed as this session began

    // The first server, while connected to another: is it back?
    std::unique_ptr<MqttTcpTransport> probe;
    Clock::time_point nextProbe;

    struct Pending {
        AppConnections::Connection* connection;
        bool confirmDelivered;
        std::function<void(const AppPublishResult&)> done;
    };
    std::vector<std::unique_ptr<Pending>> pending;

    static void completed(void* context, MqttResult result, uint16_t) {
        Pending* p = static_cast<Pending*>(context);
        if (p->done) p->done(resultOf(result, p->confirmDelivered));
        p->done = nullptr;
        Connection& self = *p->connection;
        self.pending.erase(std::remove_if(self.pending.begin(), self.pending.end(),
                                          [p](const std::unique_ptr<Pending>& one) { return one.get() == p; }),
                           self.pending.end());
    }

    // --- Store and forward ---
    uint64_t stored = 0, storedBytes = 0, storedDropped = 0, storedExpired = 0;
    std::set<uint64_t> inClient;               // kept messages handed to the client, not yet answered
    struct Waiting {                           // CONFIRM_DELIVERED: until the other broker has it, or the deadline
        uint64_t id;
        Clock::time_point deadline;
        std::function<void(const AppPublishResult&)> done;
    };
    std::vector<Waiting> waiting;
    struct Sent {
        Connection* connection;
        uint64_t id;
        size_t bytes;
    };
    std::vector<std::unique_ptr<Sent>> sent;

    // A kept message is answered by everyone waiting for it.
    void settle(uint64_t id, const AppPublishResult& result) {
        for (size_t i = 0; i < waiting.size(); i++) {
            if (waiting[i].id != id) continue;
            if (waiting[i].done) waiting[i].done(result);
            waiting.erase(waiting.begin() + (long)i--);
        }
    }

    // The other broker's answer to a kept message. Taken (or refused: its answer
    // is final) - it leaves the store; lost on the way - it stays, and goes again.
    static void forwarded(void* context, MqttResult result, uint16_t) {
        Sent* s = static_cast<Sent*>(context);
        Connection& self = *s->connection;
        // Not with the client any more: given up to make room while it was on its way.
        const bool held = self.inClient.erase(s->id) > 0;
        // Quota exceeded is the other broker saying "not now": kept, sent again
        // once forward() waits out the pause it sets. Any other refusal is final.
        const bool busy = result == MqttResult::QuotaExceededByPeer;
        if (busy) {
            self.quotaBackoffMs = self.quotaBackoffMs ? std::min<uint32_t>(self.quotaBackoffMs * 2, kBackoffMaxMs) : 1000;
            self.forwardAfter = Clock::now() + jittered(self.quotaBackoffMs);
        } else if (result == MqttResult::Ok) {
            self.quotaBackoffMs = 0;
        }
        // Cancelled: the client was ended under it (close() - a stop, a Put with
        // a change). Not acknowledged, so still kept - it used to be dropped,
        // and every shutdown lost what was on its way.
        const bool lost = result == MqttResult::ConnectionLost || result == MqttResult::SessionLost ||
                          result == MqttResult::AckTimeout || result == MqttResult::NotConnected ||
                          result == MqttResult::Cancelled || busy;
        if (held && !lost) {
            self.owner->_outbox.drop(s->id);
            if (self.stored > 0) self.stored--;
            self.storedBytes -= std::min<uint64_t>(self.storedBytes, s->bytes);
            AppPublishResult answer = resultOf(result, true);
            if (result == MqttResult::NoMatchingSubscribers) answer.outcome = AppPublishOutcome::NoSubscribers;
            self.settle(s->id, answer);
        }
        self.sent.erase(std::remove_if(self.sent.begin(), self.sent.end(),
                                       [s](const std::unique_ptr<Sent>& one) { return one.get() == s; }),
                        self.sent.end());
    }

    static void established(void* context, bool sessionPresent) {
        static_cast<Connection*>(context)->sessionPresent = sessionPresent;
    }

    static void received(void* context, const MqttMessage& message) {
        Connection& self = *static_cast<Connection*>(context);
        self.messagesIn++;
        std::shared_ptr<AppMessage> m(new AppMessage());
        m->topic.assign((const char*)message.topic.data, message.topic.length);
        m->payload.assign((const char*)message.payload.data, message.payload.length);
        m->qos = message.qos;
        m->retain = message.retain;
        if (message.properties) m->properties.copyForForwarding(*message.properties);
        // A Kafka link's record carries its ticket across this hop (the
        // link's pipe parked it, ShardTicket): taken back here and stripped,
        // so the groups that keep it hold it, and nobody sees the number.
        ShardTicket* ticket = nullptr;
        if (self.spec.kafka) {
            auto& user = m->properties.user;
            for (auto at = user.begin(); at != user.end();) {
                if (std::string(at->key.c_str()) != kShardTicketProperty) {
                    ++at;
                    continue;
                }
                const uint64_t number = std::strtoull(at->value.c_str(), nullptr, 10);
                if (ShardTicket* parked = number != 0 ? shardTicketTake(number) : nullptr) {
                    if (ticket != nullptr) ticket->release();
                    ticket = parked;
                }
                at = user.erase(at);
            }
        }
        // Let go once its groups have held it - or at once, none did.
        struct LetGo {
            ShardTicket* ticket;
            ~LetGo() { if (ticket) ticket->release(); }
        } letGo{ticket};
        ShardTicketScope handing(ticket);
        m->brokerTimeMs = utcNowMs();
        m->connection = self.spec.id;
        const bool command = self.edge && (m->topic.find("/NCMD/") != std::string::npos ||
                                           m->topic.find("/DCMD/") != std::string::npos);
        if (command) {
            // A command to this node names its metrics by the aliases its
            // births gave them: ONE TABLE, shared by every command until the
            // node's declarations change (EdgeNode::commandNames). A table
            // made for each - every one of a gateway's 50,000 names, 4 MB -
            // was 150 MB a second at the commands of a hundred screens, and
            // kept, one each, while the application read them slowly: its
            // server killed by the kernel at five times its memory.
            EdgeNode& e = *self.edge;
            if (!e.commandNames) {
                const MqttSparkplugNode& node = *e.library;
                std::shared_ptr<AppSparkplugNames> names(new AppSparkplugNames());
                names->reserve(node.pointCount());
                for (size_t i = 0; i < node.pointCount(); i++) {
                    const MqttSparkplugPoint* point = node.pointAt(i);
                    if (point == nullptr) continue;
                    AppSparkplugName n;
                    n.alias = point->alias;
                    n.name = point->name;
                    n.datatype = (uint32_t)point->type;
                    names->push_back(n);
                }
                e.commandNames = names;
            }
            m->sparkplugNames = e.commandNames;
        }
        if (self.host) {
            Host& h = *self.host;
            if (h.fresh) {
                // The names this topic's last message had, when they are
                // these again - as they are, birth to birth.
                std::shared_ptr<const AppSparkplugNames>& last = h.shared[m->topic];
                if (!h.names.empty()) {
                    if (!last || !Host::same(*last, h.names)) last.reset(new AppSparkplugNames(Host::copied(h.names)));
                    m->sparkplugNames = last;
                }
                h.names.clear();
                m->sparkplugFlags = h.flags;
                if (h.birth) {
                    std::map<std::string, std::string>& kept = h.births[h.birthOf];
                    if (h.nodeBirth) kept.clear();
                    kept[h.birthDevice] = m->payload;
                }
            }
            h.fresh = false;
            // A payload the library could not read: its node is asked again.
            if (h.library->decodeFailures() != h.failures) {
                h.failures = h.library->decodeFailures();
                const std::vector<std::string> parts = topicParts(m->topic);
                if (h.spec.rebirthOnGap && parts.size() >= 4 && parts[0] == "spBv1.0" && parts[1] != "STATE") {
                    h.ask(parts[1].c_str(), parts[3].c_str(), false);
                }
            }
        }
        const size_t taken = self.owner->_hub.connectionMessage(self.spec.id, m);
        // A command to its edge node no group took - the application not
        // attached: dropped, never kept (a write applied late is worse than
        // none), and counted. A rebirth request the node has answered itself.
        if (command && taken == 0) self.edge->commandsUnclaimed++;
    }

    // This server itself, as reachThisServer() says now, or a Kafka link's
    // own broker; or one of `servers`.
    AppEndpoint here;
    bool hereTls = false;
    bool local() const { return spec.thisServer || spec.kafka; }
    const AppEndpoint& endpoint(uint32_t index) const {
        return local() || spec.servers.empty() ? here : spec.servers[index % spec.servers.size()];
    }
    bool usesTls() const { return local() ? hereTls : spec.tls; }

    // --- A Kafka link: what it is doing, looked at twice a second ---
    AppKafkaLinkStatus link;
    Clock::time_point linkPolled;

    // --- The STATE connection of a host on a Kafka link (AppKafkaLinkSpec::
    // stateConnection): its Will the host's offline STATE, chosen at
    // `stateTimestamp`, and the online one published on each session it was
    // armed for - Kafka has no Will, so the STATE lives here.
    bool stateWill = false;                    // the next CONNECT carries it
    bool stateArmed = false;                   // ...and this session's did
    bool stateBorn = false;                    // online published on this session
    std::string stateTopic;
    uint64_t stateTimestamp = 0;
    bool stateReleasing = false;               // reconnect without it, once the offline STATE has gone
    Clock::time_point stateReleaseAt;

    // The host stopped: offline by hand, and its Will let go - its CONNECT
    // still carries the old offline STATE, which would be published, retained,
    // over a newer host's if it dropped. The reconnect waits a moment, so the
    // offline STATE leaves before the DISCONNECT.
    void releaseState() {
        if (!stateWill) return;
        if (stateBorn && client.isConnected()) {
            const std::string offline = stateJson(false, (uint64_t)utcNowMs());
            client.publish(stateTopic.c_str(), (const uint8_t*)offline.data(), offline.size(), MQ_QOS_1, true);
        }
        stateBorn = false;
        stateWill = false;
        if (client.state() != MqttState::Idle) {
            stateReleasing = true;
            stateReleaseAt = Clock::now() + std::chrono::milliseconds(500);
        }
    }
    uint16_t portOf(const AppEndpoint& e) const { return e.port ? e.port : (usesTls() ? 8883 : 1883); }

    // Last, so they go before the client they are attached to.
    std::unique_ptr<Host> host;
    std::unique_ptr<EdgeNode> edge;

    void setState(AppConnectionState next, const std::string& error = std::string()) {
        if (next == state && error == lastError) return;
        // Up, lost, backing off or refused - each change kept in the diagnostics log; a new attempt is not.
        if (next != AppConnectionState::Connecting) {
            DiagnosticsEntry e;
            e.kind = "link";
            e.clientId = spec.id;
            e.login = spec.username;
            e.reason = next == AppConnectionState::Connected ? std::string("connected")
                       : error.empty()                       ? std::string("not connected")
                                                             : error;
            e.detail = next == AppConnectionState::Connected ? "up"
                       : next == AppConnectionState::Waiting ? "lost - connecting again"
                       : next == AppConnectionState::Refused ? "refused - tried again later"
                                                             : "backing off";
            diagnostics::note(std::move(e));
        }
        state = next;
        if (!error.empty() || next == AppConnectionState::Connected) lastError = error;
        sinceMs = utcNowMs();
        owner->announce(*this);
    }
};

namespace {

// The Will this connection's next CONNECT carries: its own, or - the STATE
// connection of a host on a Kafka link - that host's offline STATE.
void willOf(AppConnections::Connection& c, MqttConnectionConfig& connection) {
    applyWill(c.spec, connection);
    c.stateArmed = c.stateWill;
    if (!c.stateWill) return;
    const std::string offline = stateJson(false, c.stateTimestamp);
    connection.will = MqttWillConfig();
    connection.will.set(c.stateTopic.c_str(), (const uint8_t*)offline.data(), offline.size(), MQ_QOS_1, true);
    connection.will.delayInterval = 0;
}

// Its client's login, from where it connects to (this server, or a link's broker).
void loginOf(const AppLocalAddress& where, MqttConnectionConfig& connection) {
    if (!where.hasLogin) return;
    connection.userName = where.user.c_str();
    connection.hasUserName = true;
    connection.password.assign(where.password.begin(), where.password.end());
    connection.hasPassword = true;
}

} // namespace

// =============================================================================
// THE MANAGER
// =============================================================================

AppConnections::AppConnections(AppHub& hub, const std::string& stateDirectory, bool syncFull)
    : _hub(hub), _directory(stateDirectory), _syncFull(syncFull) {}

AppConnections::~AppConnections() { stop(); }

bool AppConnections::start(std::string& error) {
    // What store and forward held when the server stopped, before the
    // connections it belongs to are opened again.
    if (!_outbox.open(_directory, _syncFull, error)) return false;
    _outbox.writeBehind(_journalAfterMs, _outboxMemory);
    if (!_directory.empty()) {
        server_os::makeDirectory(_directory, 0700);
        if (!loadHosts(error)) return false;
        if (!load(error)) return false;
    }
    _hub.attachConnections(this);
    _signal.open();     // or not: the manager then wakes every 5 ms, as it always did
    _thread = std::thread([this] { server_os::nameThisThread("mb-connections"); run(); });
    return true;
}

void AppConnections::stop() {
    {
        std::lock_guard<std::mutex> guard(_lock);
        if (_quit) return;
        _quit = true;
    }
    _wake.notify_all();
    _signal.signal();
    if (_thread.joinable()) _thread.join();
    _hub.attachConnections(nullptr);
    saveHosts();                             // a declaration changed and not yet written (saveHostsSoon), now
    for (auto& one : _connections) close(*one.second);
}

void AppConnections::post(std::function<void()> command) {
    {
        std::lock_guard<std::mutex> guard(_lock);
        _commands.push_back(std::move(command));
    }
    _wake.notify_all();
    _signal.signal();
}

void AppConnections::call(std::function<void()> command) const {
    {
        // Stopped (or never started): there is no thread to run it.
        std::lock_guard<std::mutex> guard(_lock);
        if (_quit || !_thread.joinable()) return;
    }
    std::mutex done;
    std::condition_variable answered;
    bool finished = false;
    const_cast<AppConnections*>(this)->post([&] {
        command();
        std::lock_guard<std::mutex> guard(done);
        finished = true;
        answered.notify_all();
    });
    std::unique_lock<std::mutex> guard(done);
    answered.wait(guard, [&] { return finished; });
}

// --- On the manager's thread -------------------------------------------------

// THE MANAGER'S LOOP. Each pass runs what was posted and polls every
// connection once; then it waits - for a command, for any connection's socket
// to have something, or 5 ms, whichever is first: the timers (keepalive,
// backoff, deadlines) are looked at at least that often.
//
// It does NOT wait while a connection has more to read than one poll takes
// (MqttClient::moreToRead()). It used to, every pass: a Kafka link handing a
// group thousands of messages a second was read eight per sleep, about 1,200
// a second, however fast everything either side of it was. Nor does a message
// wait out the 5 ms for its turn: the sockets wake the loop.
void AppConnections::run() {
    MqttPollSet ready;
    ready.begin();
    std::unique_lock<std::mutex> guard(_lock);
    while (!_quit) {
        std::vector<std::function<void()>> commands;
        commands.swap(_commands);
        guard.unlock();
        _signal.drain();     // before the work: a post after this wakes the wait below
        for (std::function<void()>& command : commands) command();
        _outbox.writeDue();  // what has waited write-after-ms unacknowledged, to the file
        if (_hostsPending && Clock::now() >= _hostsDueAt) saveHosts();   // declarations changed (saveHostsSoon)
        bool more = false;
        for (auto& one : _connections) {
            service(*one.second);
            if (one.second->client.moreToRead()) more = true;
            for (const auto& r : one.second->receivers) more = more || r->client.moreToRead();
        }
        guard.lock();
        if (more || !_commands.empty() || _quit) continue;
        if (!_signal.isOpen() || !ready.isOpen()) {
            _wake.wait_for(guard, std::chrono::milliseconds(5));
            continue;
        }
        guard.unlock();
        ready.clear();
        ready.watch(_signal.handle(), false);
        for (auto& one : _connections) {
            // Held: its socket has what it may not read yet, and would wake
            // the wait at once, every time - the tick looks for room instead.
            if (one.second->client.receiveHeld()) continue;
            const MqttTransport* transport = one.second->transport.get();
            const int handle = transport ? transport->waitHandle() : -1;
            if (handle >= 0) ready.watch(handle, false);
            for (const auto& r : one.second->receivers) {
                const int more = r->transport ? r->transport->waitHandle() : -1;
                if (more >= 0) ready.watch(more, false);
            }
        }
        ready.wait(5);
        guard.lock();
    }
}

// What its clients counted since the last look, added to the connection's.
static void countTraffic(AppConnections::Connection& c) {
    const uint32_t published = c.client.status().published;
    c.messagesOut += (uint32_t)(published - c.publishedSeen);   // wraps, as the client's does
    c.publishedSeen = published;
    const uint64_t sent = c.client.bytesSent(), read = c.client.bytesReceived();
    c.bytesOut += sent - c.sentSeen;
    c.bytesIn += read - c.readSeen;
    c.sentSeen = sent;
    c.readSeen = read;
    for (const auto& r : c.receivers) {
        const uint64_t more = r->client.bytesReceived();
        c.bytesIn += more - r->readSeen;
        r->readSeen = more;
    }
}

void AppConnections::open(Connection& c) {
    c.owner = this;
    if (c.transport) countTraffic(c);   // made again: what the last clients sent, kept
    MqttConnectionConfig connection;
    connection.clientId = c.spec.clientId.c_str();
    connection.version = c.spec.protocol == 4 ? MqttVersion::V311 : MqttVersion::V5;
    connection.keepAlive = (uint16_t)c.spec.keepaliveSeconds;
    connection.cleanStart = c.spec.cleanStart;
    if (c.spec.sessionExpirySeconds) {
        connection.sessionExpiryInterval = c.spec.sessionExpirySeconds;
        connection.hasSessionExpiry = true;
    }
    if (c.spec.hasUsername) {
        connection.userName = c.spec.username.c_str();
        connection.hasUserName = true;
    }
    if (c.spec.hasPassword) {
        connection.password.assign(c.spec.password.begin(), c.spec.password.end());
        connection.hasPassword = true;
    }
    c.receivers.clear();
    uint32_t shards = 1;
    if (c.spec.thisServer) {
        ThisServer where;
        if (_thisServer && _thisServer(where)) {
            c.here = AppEndpoint{where.host, where.port};
            c.hereTls = where.tls;
            loginOf(where, connection);
            shards = where.shards;
        }
    }
    if (shards > 1) {
        // Named for its shard: "local-s0-<its client id, or its id>".
        c.ownId = "local-s0-" + (c.spec.clientId.empty() ? c.spec.id : c.spec.clientId);
        connection.clientId = c.ownId.c_str();
    }
    if (c.spec.kafka) {
        // Its own broker, bridged to Kafka: made now (or kept, its link unchanged).
        AppLocalAddress where;
        std::string why;
        c.hereTls = false;
        if (_links && _links->open(c.spec.id, c.spec.link, where, why)) {
            c.here = AppEndpoint{where.host, where.port};
            loginOf(where, connection);
        }
    }
    willOf(c, connection);
    connection.receiveMaximum = c.spec.receiveMaximum;
    connection.topicAliasMaximum = c.spec.topicAliasMaximum;
    // What it can take, always said: its receive buffer, or less if the spec
    // asks. Not saying it let the other broker send a packet the buffer could
    // not hold - the connection failed, and the message came again with the
    // next session, for ever. (MQTT 5 only: 3.1.1 cannot say it.)
    // A Kafka link's: its largest record (max_message_bytes), and the packet around it.
    const uint32_t buffer = c.spec.kafka ? c.spec.link.messageBytes() + 65536u : kPacketBytes;
    connection.maximumPacketSize =
        c.spec.maximumPacketSize != 0 ? std::min<uint32_t>(c.spec.maximumPacketSize, buffer) : buffer;
    const AppEndpoint& first = c.endpoint(c.serverIndex);
    connection.host = first.host.c_str();
    connection.port = c.portOf(first);
#if MQTT_TLS_SOCKETS
    if (c.usesTls()) {
        MqttTlsTransport* tls = new MqttTlsTransport();
        // This server, over loopback: its own certificate, not checked.
        if (c.spec.thisServer) tls->setInsecureNoCertificateValidation();
        if (!c.spec.caPem.empty()) tls->setCaCertificate(c.spec.caPem.c_str());
        tls->setExpectedHostname(c.spec.serverName.c_str());
        if (!c.spec.certificatePem.empty() && !_directory.empty()) {
            const std::string base = _directory + "/" + c.spec.id;
            writePrivate(base + ".crt", c.spec.certificatePem);
            writePrivate(base + ".key", c.spec.keyPem);
            tls->setClientCertificate((base + ".crt").c_str(), (base + ".key").c_str());
        }
        c.transport.reset(tls);
        c.tls = tls;
        c.tcp = nullptr;
    } else
#endif
    {
        MqttTcpTransport* tcp = new MqttTcpTransport();
        c.transport.reset(tcp);
        c.tcp = tcp;
#if MQTT_TLS_SOCKETS
        c.tls = nullptr;
#endif
    }
    const ConnectionOutbox::Totals kept = _outbox.totals(c.spec.id);
    c.stored = kept.messages;
    c.storedBytes = kept.bytes;
    MqttClientConfig behaviour;
    // A Kafka link's broker acknowledges once Kafka has the record, however long
    // Kafka is away: the acknowledgement is not given up on (what is held is
    // in order, in librdkafka's queue, and goes when Kafka is back).
    if (c.spec.kafka) {
        behaviour.acknowledgementTimeoutMs = 0;
    } else {
        const uint32_t ack = c.spec.ackTimeoutSeconds
                                 ? c.spec.ackTimeoutSeconds
                                 : std::max<uint32_t>(120, 2 * std::max<uint32_t>(c.spec.keepaliveSeconds, 1));
        behaviour.acknowledgementTimeoutMs = (mq_time_t)ack * 1000;
    }
    behaviour.connectTimeoutMs = (mq_time_t)(c.spec.connectTimeoutSeconds ? c.spec.connectTimeoutSeconds : 30) * 1000;
    behaviour.autoReconnect = false;     // the manager decides: which server, and when
    // What waits to be sent (max_queued_operations), with room for store and
    // forward's window as well.
    behaviour.queueCapacity = std::max<size_t>(c.spec.maxQueuedOperations, (size_t)c.spec.storeWindow + 64);
    behaviour.receiveBufferSize = buffer;
    behaviour.transmitBufferSize = buffer;
    behaviour.initialBufferSize = c.spec.kafka ? 0 : kPacketStartBytes;
    c.client.begin(*c.transport, connection, behaviour);
    c.publishedSeen = c.client.status().published;
    c.sentSeen = c.client.bytesSent();
    c.readSeen = c.client.bytesReceived();
    c.filters.connection = &c;
    c.client.attach(c.filters);                // before the host's and the edge node's
    c.client.onMessage(&Connection::received, &c);
    c.client.onSessionEstablished(&Connection::established, &c);
    c.state = AppConnectionState::Connecting;
    c.nextAttempt = Clock::now();
    c.filtersChanged = true;
    for (uint32_t shard = 1; shard < shards; shard++) openReceiver(c, shard, connection, behaviour);
    startHost(c);
    startEdgeNode(c);
}

// One more session of a connection to this server, on `shard` (Connection::Receiver).
void AppConnections::openReceiver(Connection& c, uint32_t shard, const MqttConnectionConfig& main,
                                  const MqttClientConfig& mainBehaviour) {
    std::unique_ptr<Connection::Receiver> r(new Connection::Receiver());
    r->main = &c;
    r->clientId = "local-s" + std::to_string(shard) + c.ownId.substr(std::strlen("local-s0"));
    MqttConnectionConfig connection = main;
    connection.clientId = r->clientId.c_str();
    connection.will.enabled = false;           // the host's STATE is the main session's
    connection.host = c.here.host.c_str();
    connection.port = c.here.port;
    MqttClientConfig behaviour = mainBehaviour;
    behaviour.autoReconnect = true;            // its own: always this server, always this shard
    behaviour.queueCapacity = 256;             // its subscriptions, nothing else
#if MQTT_TLS_SOCKETS
    if (c.hereTls) {
        MqttTlsTransport* tls = new MqttTlsTransport();
        tls->setInsecureNoCertificateValidation();     // this server, over loopback
        tls->configure(c.here.host.c_str(), c.here.port);
        r->transport.reset(tls);
    } else
#endif
    {
        MqttTcpTransport* tcp = new MqttTcpTransport();
        tcp->configure(c.here.host.c_str(), c.here.port);
        r->transport.reset(tcp);
    }
    r->client.begin(*r->transport, connection, behaviour);
    r->readSeen = r->client.bytesReceived();
    r->client.onMessage(&Connection::Receiver::got, r.get());
    r->client.connect();
    c.receivers.push_back(std::move(r));
}

// The main session's subscriptions, on every other shard's: what a hook
// subscribed (the host's, the edge node's, the groups' filters), as it asked.
// A client keeps its own and makes them again after a reconnect.
void AppConnections::copySubscriptions(Connection& c) {
    const MqttSession& session = c.client.session();
    std::vector<std::pair<std::string, uint8_t>> want;
    for (size_t i = 0; i < session.subscriptionCount(); i++) {
        const MqttStoredSubscription* held = session.subscriptionAt(i);
        if (held == nullptr) continue;
        want.emplace_back(std::string((const char*)held->filter.data(), held->filter.size()), held->options);
    }
    for (std::unique_ptr<Connection::Receiver>& r : c.receivers) {
        if (r->copied == want) continue;
        for (const auto& had : r->copied) {
            bool kept = false;
            for (const auto& w : want) kept = kept || w.first == had.first;
            if (!kept) r->client.unsubscribe(had.first.c_str());
        }
        for (const auto& w : want) {
            bool same = false;
            for (const auto& had : r->copied) same = same || had == w;
            if (!same) r->client.subscribeWithOptions(w.first.c_str(), w.second);
        }
        r->copied = want;
    }
}

// ROWS THE OUTBOX COULD NOT READ, and dropped (ConnectionOutbox::next). They
// were counted when they were kept, so they stop being counted - kept, the
// count reached the store's limit with nothing in it, and every new message
// was refused until a restart - and whoever waits on one is answered.
static void stopCounting(AppConnections::Connection& c, const std::vector<ConnectionOutbox::Kept>& lost);
static void stopCounting(AppConnections::EdgeNode& e, const std::vector<ConnectionOutbox::Kept>& lost);

// WHAT AN EDGE NODE KEEPS, LOST: n values gone for one cause, counted in
// history_lost by the caller. Each cause is said once in the log, and to
// watchers (history_dropping), until what it kept is empty again; while it
// goes on, how many so far, backed off (SaidSince) - no value is lost unsaid,
// a server killed mid-loss included.
enum : uint8_t { LOST_FULL = 1, LOST_AGE = 2, LOST_UNREADABLE = 4, LOST_UNDECLARED = 8 };
static void sayLost(AppConnections::EdgeNode& e, uint8_t why, uint64_t n);
static void sayLostSoFar(AppConnections::EdgeNode& e, Clock::time_point now);

void AppConnections::startEdgeNode(Connection& c) {
    if (c.edge) {
        saveEdgeState(*c.edge, true);
        writeJournal(*c.edge);               // what it held, the next one's to send
    }
    c.edge.reset();
    c.filtersChanged = true;                 // what it held, a group's again (sparkplugHolds)
    for (const auto& one : _edgeNodes) {
        if (one.second.connection != c.spec.id) continue;
        std::unique_ptr<EdgeNode> e(new EdgeNode());
        e->spec = one.second;
        e->library.reset(new MqttSparkplugNode(c.client));
        MqttSparkplugNode& node = *e->library;
        node.group(e->spec.group.c_str());
        node.node(e->spec.node.c_str());
        if (!e->spec.primaryHostId.empty()) node.primaryHost(e->spec.primaryHostId.c_str());
        node.rebirthOnHostOnline(e->spec.rebirthOnHostOnline);
        // A write is the application's to act on, and to report (SetValues) once it has.
        node.applyWrites(false);
        node.epochNow((uint64_t)utcNowMs());
        for (const std::string& d : e->spec.devices) node.addDevice(d.c_str());
        // The definitions first: an instance set later is checked against them.
        for (const AppSparkplugTemplateDefinition& t : e->spec.templates) {
            node.declareTemplate(t.name.c_str(), (const uint8_t*)t.encoded.data(), t.encoded.size());
        }
        const uint64_t since = (uint64_t)utcNowMs();
        for (const AppSparkplugMetricDeclaration& m : e->spec.metrics) declareMetric(node, m, since);
        e->sized();
        for (const AppSparkplugMetricDeclaration& m : e->spec.metrics) {
            const int at = node.indexOf(e->device(m.device), m.name.c_str());
            if (at >= 0) e->first[(size_t)at] = m.historyFirst ? 1 : 0;
        }
        for (const std::string& d : e->spec.devices) node.deviceOnline(d.c_str());
        // Its bdSeq and values from before a restart; then what it kept and
        // has not sent - counted, the newest of each metric its current value
        // - a page at a time from the manager's loop (restoreSome), born once
        // it is all read. Read here in one go, a gateway's million values kept
        // through an outage took the manager's thread for many seconds as the
        // server started, every API call waiting behind it.
        loadEdgeState(*e);
        e->restoring = true;
        e->restoreUpTo = _outbox.lastId();
        // What a link that died unnoticed swallowed, sent again after the next
        // birth as history (MqttSparkplugNode::replayWindow): 4096 values,
        // 160 kB - and on the disk, so a kill or a power cut does not lose
        // it (EdgeNode::journal). What it held when the process ended goes
        // back in first.
        // Nothing older than its history_max_age, as for what the outbox keeps.
        // Twice its metrics (at least 4096) to start, GROWING AS VALUES FLOW
        // up to replay_window, or the server's replay-window-max: what it
        // needs is what flows between two proofs, which its declarations do
        // not say - a node declaring 4 metrics, its devices 50,000 more, at
        // 10,000 values a second overran a window sized from the 4 every
        // second, on a healthy link.
        const size_t most = e->spec.replayWindow ? (size_t)e->spec.replayWindow : _replayWindowMax;
        const size_t window = std::min(most, std::max<size_t>(4096, 2 * node.pointCount()));
        node.replayWindow(window, (uint32_t)std::min<uint64_t>(e->spec.historyMaxAgeMs, 0xFFFFFFFFu));
        node.replayGrowTo(most);
        // Proven every second while it holds values, not every half
        // keep-alive: what was proven is never sent again, and what arrived
        // but was not proven yet goes twice after a link that died. A second
        // of that, not thirty - for an UNSUBSCRIBE and its UNSUBACK a second
        // while values flow.
        node.replayProbe(1000);
        // What sendHistory() sends stays in the outbox until it is proven;
        // the window holding it as well sent it twice.
        node.replayKeepsHistory(false);
        node.replayJournal(&EdgeNode::journaled, e.get());
        restoreReplay(*e);
        e->tokensAt = Clock::now();
        c.edge = std::move(e);
        restoreSome(c);                            // connects once what it kept is read
        return;
    }
}

// What an edge node kept, read back for a few milliseconds a pass of the
// manager's loop: the API's calls run between passes. All read, it connects.
void AppConnections::restoreSome(Connection& c) {
    EdgeNode& e = *c.edge;
    MqttSparkplugNode& node = *e.library;
    const Clock::time_point until = Clock::now() + std::chrono::milliseconds(20);
    while (e.restoring) {
        if (e.restoreKey > 1) {
            e.restoring = false;
            makeRoom(e, 0);                    // its limits, now that it is counted
            expireHistory(e);
            node.connect();                    // its NDEATH is this connection's Will from now on
            break;
        }
        if (Clock::now() >= until) return;
        const std::string key = e.restoreKey == 0 ? e.firstKey() : e.key();
        std::vector<ConnectionOutbox::Kept> lost;
        std::vector<ConnectionOutbox::Kept> page = _outbox.next(key, e.restoreAfter, 1024, &lost);
        for (const ConnectionOutbox::Kept& k : lost) e.restoreAfter = std::max(e.restoreAfter, k.id);
        e.historyLost += lost.size();          // would not read: dropped on the way, never counted
        sayLost(e, LOST_UNREADABLE, lost.size());
        if (page.empty()) {
            if (lost.empty()) {
                e.restoreKey++;
                e.restoreAfter = 0;
            }
            continue;                          // those are gone: the same look again
        }
        for (const ConnectionOutbox::Kept& k : page) {
            if (k.id > e.restoreUpTo) {        // kept since it started: counted as it was
                e.restoreKey++;
                e.restoreAfter = 0;
                break;
            }
            e.restoreAfter = k.id;
            e.history++;
            e.historyBytes += k.bytes;
            AppSparkplugSet set;
            if (!valueOfKept(k.message, set)) continue;
            const int at = node.indexOf(e.device(k.message.clientId), set.name.c_str());
            if (at < 0 || node.pointAt((size_t)at)->type != set.value.type) continue;
            if (set.timestamp >= e.givenAt((size_t)at)) {
                e.setCurrent((size_t)at, set.value, set.text, set.timestamp, set.quality, false);
            }
        }
    }
}

void AppConnections::serviceEdgeNode(Connection& c) {
    if (!c.edge) return;
    if (c.edge->restoring) {
        restoreSome(c);
        if (c.edge->restoring) return;
    }
    EdgeNode& e = *c.edge;
    MqttSparkplugNode& node = *e.library;
    node.epochNow((uint64_t)utcNowMs());
    node.poll();
    // The node ended its session because its primary host went offline here:
    // Sparkplug sends it to the NEXT server
    // [tck-id-operational-behavior-primary-application-state-with-multiple-servers-walk],
    // and the server is this connection's to choose. It reconnected to the
    // same one, where the host was still offline, until the Eclipse TCK
    // (MultipleBrokerTest) said so.
    if (node.serverWalks() != e.walksSeen) {
        e.walksSeen = node.serverWalks();
        c.walkOwed = true;
    }
    saveEdgeState(e, false);
    // A host's writes reach the application on the connection, as NCMD and
    // DCMD; the node's own queue of them is let go - looked for only when one
    // came: every metric asked on every pass of the loop was most of a
    // gateway broker's CPU with 12,000 of them.
    if (node.commandsApplied() != e.commandsSeen) {
        e.commandsSeen = node.commandsApplied();
        MqttSparkplugValue ignored;
        for (size_t i = 0; i < node.pointCount(); i++) {
            while (node.commandPendingAt(i) && node.takeAt(i, ignored)) {}
        }
    }
    expireHistory(e);
    sendHistory(c);
    sayLostSoFar(e, Clock::now());           // what a burst lost, said a second on, without a later loss to carry it
    if (e.dropping && e.history == 0) {
        diagnostics::warning("connections", "sparkplug edge node \"%s\": what it kept is empty again; %llu of its values were "
                             "lost meanwhile (history_lost counts every one)\n",
                     e.spec.id.c_str(), (unsigned long long)e.droppedSince);
        e.dropping = false;
        e.droppingWhy = 0;
        e.droppedSince = 0;
        e.lossSaid = SaidSince();            // in that total: the next loss starts afresh
    }
    // What waited write-after-ms unproven, under either sync setting: sync
    // full is for what a client handed the server (a QoS 1/2 publish, a
    // group's message), on the disk before it is acknowledged. The node's own
    // live values, all of them written at once under it, cost a gateway most
    // of a core and its flash at 10,000 a second - for a loss that needs a
    // power cut at the moment its link also died unseen.
    writeJournal(e, false);
    if (_edgeWatched) announceEdge(e, false);
}

void AppConnections::writeJournal(EdgeNode& e, bool now) {
    const Clock::time_point at = Clock::now();
    std::vector<ConnectionOutbox::ReplayChange> write;
    for (ConnectionOutbox::ReplayChange& c : e.journal) {
        switch (c.kind) {
            case ConnectionOutbox::ReplayChange::Held:
                e.unwritten[c.value.serial] = std::make_pair(std::move(c), at);
                break;
            case ConnectionOutbox::ReplayChange::Released:
                // Proven before it was written: neither is.
                if (e.unwritten.erase(c.value.serial)) break;
                if (e.written.erase(c.value.serial)) write.push_back(std::move(c));
                break;
            case ConnectionOutbox::ReplayChange::Cleared:
                e.unwritten.clear();
                e.written.clear();
                write.push_back(std::move(c));   // and whatever a run before this one left
                break;
        }
    }
    e.journal.clear();
    // A LINK THAT STILL PROVES - slow, not dead - keeps what waits in memory:
    // it will be proven, and a gateway behind a slow WAN wrote every value it
    // sent, its proofs late behind what was queued. Proving: one came back
    // within twice write-after-ms. Only a link silent longer (dead and not
    // noticed yet), or a node not born, has what waits written - the bytes a
    // dead link's socket still takes say nothing, its buffers take them.
    const bool proving = e.library->isBorn() &&
                         e.library->replaySilentMs() < (mq_time_t)std::max<long long>(1, 2 * _journalAfterMs);
    for (auto it = e.unwritten.begin(); it != e.unwritten.end();) {
        if (!now && (proving || at - it->second.second < std::chrono::milliseconds(_journalAfterMs))) {
            ++it;
            continue;
        }
        e.written.insert(it->first);
        write.push_back(std::move(it->second.first));
        it = e.unwritten.erase(it);
        e.replayWritten++;
    }
    if (write.empty()) return;
    if (_outbox.replayApply(e.spec.id, write)) {
        e.journalFailed = false;
    } else if (!e.journalFailed) {
        // Not kept for another try: told again and again, it grew without
        // bound. The window still holds it; only a kill now would lose it.
        e.journalFailed = true;
        diagnostics::warning("connections", "sparkplug edge node \"%s\": its replay window could not be written to outbox.db - "
                             "what it holds now would not outlive a restart\n",
                     e.spec.id.c_str());
    }
    e.journal.clear();
}

// What the window held when the process last ended - killed, or the power
// cut, before the link it was writing to was known dead - back in the window:
// it goes after the next birth, oldest first, is_historical at the times it
// was first sent. A value whose metric is gone, or is another type now, is
// let go. The newest of each metric becomes its current value, if it is newer
// than the one kept.
void AppConnections::restoreReplay(EdgeNode& e) {
    MqttSparkplugNode& node = *e.library;
    size_t restored = 0, lost = 0;
    for (const ConnectionOutbox::Replay& r : _outbox.replayHeld(e.spec.id)) {
        e.written.insert(r.serial);           // on the disk: its release must take it off
        MqttSparkplugValue value;
        value.type = (MqttSparkplugDataType)r.type;
        value.isNull = r.isNull;
        if (!r.isNull) value.as.unsignedValue = r.bits;
        const int at = node.indexOf(e.device(r.device), r.name.c_str());
        if (at < 0 || !node.replayRestore(r.serial, (size_t)at, value, r.timestamp, r.quality)) {
            ConnectionOutbox::ReplayChange gone;
            gone.kind = ConnectionOutbox::ReplayChange::Released;
            gone.value.serial = r.serial;
            e.journal.push_back(gone);
            lost++;
            continue;
        }
        restored++;
        if (r.timestamp >= e.givenAt((size_t)at)) {
            e.setCurrent((size_t)at, value, std::string(), r.timestamp, r.quality, false);
        }
    }
    writeJournal(e);
    if (restored || lost) {
        diagnostics::warning("connections", "sparkplug edge node \"%s\": %zu values published before the restart were not proven "
                             "delivered - they go again after its birth, as history%s\n",
                     e.spec.id.c_str(), restored, lost ? " (some of a metric no longer declared were let go)" : "");
    }
}

// A goodbye this server means - stopping, the node replaced or its connection
// closed. The node's disconnect() lets its window go, as a goodbye on a
// working link should: what went ahead of it arrived. But the link may be
// dead without either end knowing yet. So the window is proven first, a
// moment at most; what is not proven stays on the disk, and goes after the
// next birth - this process's or the next one's.
void AppConnections::settleReplay(Connection& c) {
    if (!c.edge) return;
    EdgeNode& e = *c.edge;
    MqttSparkplugNode& node = *e.library;
    const Clock::time_point until = Clock::now() + std::chrono::seconds(2);
    while (node.replayHeld() > 0 && node.isBorn() && c.client.isConnected() && Clock::now() < until) {
        node.replayProveNow();               // when none is on its way already
        c.client.poll();
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    if (node.replayHeld() > 0) node.replayJournal(nullptr, nullptr);   // the disconnect does not let them go
    writeJournal(e);
}

// Born again: what was kept goes, oldest first, history_first's before the
// rest, a device at a time - each device's in its own order, one offline
// waiting for it while the others' go on - at most history_rate values a
// second. Live values never wait for it (setValues() publishes them at once).
void AppConnections::sendHistory(Connection& c) {
    EdgeNode& e = *c.edge;
    MqttSparkplugNode& node = *e.library;
    // DELIVERED, PROVEN: a probe the node sent after it went came back (TCP
    // keeps order, so it arrived ahead of the answer) - off the disk then.
    // It waited two keepalives born instead, and a rebirth sooner than that -
    // a host asking, a declaration changed - sent every value of it again,
    // after every birth, and its count never came back to 0.
    // (A batch only for some: opened every pass, for nothing, it was a
    // transaction of the outbox's file each time.)
    if (!e.sentHistory.empty() && (int32_t)(node.probesProven() - e.sentHistory.front().probe) > 0) {
        ConnectionOutbox::Batch batch(_outbox);
        size_t confirmed = 0;
        while (confirmed < e.sentHistory.size() &&
               (int32_t)(node.probesProven() - e.sentHistory[confirmed].probe) > 0) {
            _outbox.drop(e.sentHistory[confirmed].id);
            e.inFlight.erase(e.sentHistory[confirmed].id);
            e.history -= std::min<uint64_t>(e.history, 1);
            e.historyBytes -= std::min<uint64_t>(e.historyBytes, e.sentHistory[confirmed].bytes);
            confirmed++;
        }
        if (confirmed) e.sentHistory.erase(e.sentHistory.begin(), e.sentHistory.begin() + (long)confirmed);
    }
    if (!node.isBorn() || !c.client.isConnected()) {
        // The session ended before what was sent could be trusted to have arrived.
        e.sendAgain();
        e.tokens = 0;
        e.tokensAt = Clock::now();
        return;
    }
    // BORN AGAIN SINCE (a rebirth: a host asked, declarations changed). A
    // rebirth withdraws the data still queued - history counted as sent among
    // it - so what is not yet confirmed goes again after the new birth, in
    // its order, as after a session that ended: a value twice, never a gap.
    if (node.nodeBirthCount() != e.birthsSeen) {
        e.birthsSeen = node.nodeBirthCount();
        e.sendAgain();
    }
    // A DEVICE BORN AGAIN (SetDeviceState online, or a DBIRTH it owed): what
    // it kept is read again from where it began to wait - or one no longer
    // declared, to be let go. Looked at only when a birth went.
    if (node.birthCount() != e.devicesBornSeen) {
        e.devicesBornSeen = node.birthCount();
        for (int which = 0; which < 2; which++) {
            for (auto w = e.waiting[which].begin(); w != e.waiting[which].end();) {
                if (!node.deviceIsOnline(w->first.c_str()) && node.deviceIndexOf(w->first.c_str()) >= 0) {
                    ++w;
                    continue;
                }
                e.sentUpTo[which] = std::min(e.sentUpTo[which], w->second);
                e.held = false;
                w = e.waiting[which].erase(w);
            }
        }
    }
    const Clock::time_point now = Clock::now();
    // What went since the last probe: one now (none on its way already).
    if (!e.sentHistory.empty() && (int32_t)(node.probesSent() - e.sentHistory.back().probe) <= 0) node.proveNow();
    if (e.history <= e.sentHistory.size() || e.sentHistory.size() >= 65536) return;
    if (e.held) return;                      // nothing to send until something changes: not read again every pass
    size_t batch = 64;
    if (e.spec.historyRate != 0) {
        const double rate = e.spec.historyRate;
        e.tokens = std::min(e.tokens + rate * std::chrono::duration<double>(now - e.tokensAt).count(),
                            std::max(rate, 64.0));
        e.tokensAt = now;
        if (e.tokens < 1) return;
        batch = std::min<size_t>(batch, (size_t)e.tokens);
    }
    // Let go: unreadable, or of a metric a later declaration removed or gave
    // another datatype - counted lost. (Gone from the outbox, so the next look
    // does not meet it again.) A device or metric it does not know, while the
    // application has not declared the node since this start, is not that:
    // the node runs on the declaration it saved, and the application's -
    // milliseconds after a restart, or after a kill before a change was
    // written - may have it. Held then, and everything after it, in order.
    const bool declared = _declaredHere.count(e.spec.id) != 0;
    // Said for the batch, not value by value: the first line gives how many.
    uint64_t unreadable = 0, undeclared = 0;
    auto lose = [&](const ConnectionOutbox::Kept& k, uint8_t why) {
        _outbox.drop(k.id);
        e.history -= std::min<uint64_t>(e.history, 1);
        e.historyBytes -= std::min<uint64_t>(e.historyBytes, k.bytes);
        e.historyLost++;
        (why == LOST_UNREADABLE ? unreadable : undeclared)++;
    };
    std::vector<ConnectionOutbox::Kept> kept;
    std::vector<AppSparkplugSet> sets;
    std::vector<MqttSparkplugRecord> records;
    std::vector<EdgeNode::Sent> sent;
    std::string device;
    int which = 0;
    // The last read and done with (sent, let go or passed over), and where
    // it was before the first sent: published, sentUpTo moves to the one;
    // not, to the other - what was passed over after it is met again.
    uint64_t upTo = 0, beforeFirst = 0;
    // A page passed over whole - a device waiting, what is on its way - is
    // not a batch: the next is read, larger, for a few milliseconds a pass
    // at most.
    const Clock::time_point until = now + std::chrono::milliseconds(5);
    size_t page = batch;
    // history_first's first, and while any of it remains: a batch of it that
    // would not read is looked at again, not taken to mean it is all sent -
    // that sent ordinary history ahead of it.
    while (which < 2 && records.empty() && !e.held) {
        std::vector<ConnectionOutbox::Kept> lost;
        kept = _outbox.next(which == 0 ? e.firstKey() : e.key(), e.sentUpTo[which], page, &lost);
        stopCounting(e, lost);
        if (kept.empty()) {
            if (lost.empty()) which++;
            continue;
        }
        sets.assign(kept.size(), AppSparkplugSet());
        upTo = e.sentUpTo[which];
        for (size_t i = 0; i < kept.size(); i++) {
            const std::string& of = kept[i].message.clientId;
            // Sent, and on its way: met again once a device came back.
            if (e.inFlight.count(kept[i].id)) {
                upTo = kept[i].id;
                continue;
            }
            // Of a device live only now - kept before it was made so, or by a
            // version that kept every device's: let go, and not counted lost.
            // Nobody was promised it.
            if (!e.spec.liveOnlyDevices.empty() && e.spec.liveOnlyDevices.count(of)) {
                _outbox.drop(kept[i].id);
                e.history -= std::min<uint64_t>(e.history, 1);
                e.historyBytes -= std::min<uint64_t>(e.historyBytes, kept[i].bytes);
                upTo = kept[i].id;
                continue;
            }
            // Of a device waiting: passed over, in its place.
            if (!of.empty() && e.waiting[which].count(of)) {
                upTo = kept[i].id;
                continue;
            }
            if (!valueOfKept(kept[i].message, sets[i])) {
                lose(kept[i], LOST_UNREADABLE);
                upTo = kept[i].id;
                continue;
            }
            if (!records.empty() && (of != device || records.size() >= batch)) break;
            const int at = node.indexOf(e.device(of), sets[i].name.c_str());
            if (at < 0 && !declared) {
                e.held = true;
                break;
            }
            if (at < 0 || node.pointAt((size_t)at)->type != sets[i].value.type) {
                lose(kept[i], LOST_UNDECLARED);
                upTo = kept[i].id;
                continue;
            }
            // Of a device offline (SetDeviceState): it waits for the device,
            // from here, and is passed over meanwhile - not read again every
            // pass (it was: a fifth of a core for as long as a PLC stayed
            // dead), and holding back no other device's. The node's own
            // values never wait.
            if (!of.empty() && !node.deviceIsOnline(of.c_str())) {
                e.waiting[which].emplace(of, kept[i].id - 1);
                upTo = kept[i].id;
                continue;
            }
            if (records.empty()) beforeFirst = upTo;
            device = of;
            MqttSparkplugRecord r;
            r.index = (size_t)at;
            r.value = sets[i].value;
            r.timestamp = sets[i].timestamp;
            r.quality = sets[i].quality;
            records.push_back(r);
            sent.push_back(EdgeNode::Sent{kept[i].id, now, kept[i].bytes, node.probesSent()});
            upTo = kept[i].id;
        }
        if (!records.empty()) break;
        e.sentUpTo[which] = upTo;            // passed over or let go: not read again
        if (Clock::now() >= until) break;
        page = std::min<size_t>(page * 4, 1024);
    }
    sayLost(e, LOST_UNREADABLE, unreadable);
    sayLost(e, LOST_UNDECLARED, undeclared);
    if (records.empty()) {
        // All read: what is left is on its way, or waits for its device.
        if (which >= 2) e.held = true;
        return;
    }
    if (!node.publishRecords(records.data(), records.size(), true)) {
        e.sentUpTo[which] = beforeFirst;
        return;
    }
    for (const EdgeNode::Sent& one : sent) {
        e.sentHistory.push_back(one);
        e.inFlight.insert(one.id);
    }
    e.sentUpTo[which] = upTo;
    node.proveNow();                         // behind it, now - none on its way already
    if (e.spec.historyRate != 0) e.tokens -= (double)records.size();
}

void AppConnections::makeRoom(EdgeNode& e, size_t bytes) {
    // Still counting what it kept (restoreSome): its limits once it knows.
    if (e.restoring) return;
    const AppSparkplugEdgeNodeSpec& s = e.spec;
    auto full = [&] {
        return (s.historyMax != 0 && e.history >= s.historyMax) ||
               (s.historyMaxBytes != 0 && e.history != 0 && e.historyBytes + bytes > s.historyMaxBytes);
    };
    while (full()) {
        // The oldest sample first; history_first's only when no sample is left.
        ConnectionOutbox::Kept dropped;
        std::vector<ConnectionOutbox::Kept> lost;
        const bool made = _outbox.dropOldest(e.key(), &dropped, &lost) ||
                          _outbox.dropOldest(e.firstKey(), &dropped, &lost);
        stopCounting(e, lost);
        if (!made) break;
        if (dropped.id == 0) continue;      // only rows that would not read; counted
        e.held = false;                     // perhaps what it held: looked at again
        e.history -= std::min<uint64_t>(e.history, 1);
        e.historyBytes -= std::min<uint64_t>(e.historyBytes, dropped.bytes);
        e.historyLost++;
        sayLost(e, LOST_FULL, 1);
    }
}

void AppConnections::expireHistory(EdgeNode& e) {
    if (e.restoring || e.spec.historyMaxAgeMs == 0 || e.history == 0) return;
    const Clock::time_point now = Clock::now();
    if (now - e.expiredAt < std::chrono::seconds(1)) return;
    e.expiredAt = now;
    const uint64_t cutoff = (uint64_t)utcNowMs() - std::min<uint64_t>(e.spec.historyMaxAgeMs, (uint64_t)utcNowMs());
    // Oldest first, and not what is on its way (inFlight). From the first it
    // keeps: a device's that waits is before sentUpTo, where it was passed over.
    for (int which = 0; which < 2; which++) {
        const std::string key = which == 0 ? e.firstKey() : e.key();
        uint64_t after = 0;
        for (;;) {
            std::vector<ConnectionOutbox::Kept> lost;
            std::vector<ConnectionOutbox::Kept> page = _outbox.next(key, after, 256, &lost);
            stopCounting(e, lost);
            if (page.empty() && !lost.empty()) continue;
            size_t gone = 0, looked = 0;
            for (const ConnectionOutbox::Kept& k : page) {
                if ((uint64_t)k.message.brokerTimeMs >= cutoff) break;
                looked++;
                after = k.id;
                if (e.inFlight.count(k.id)) continue;
                _outbox.drop(k.id);
                e.history -= std::min<uint64_t>(e.history, 1);
                e.historyBytes -= std::min<uint64_t>(e.historyBytes, k.bytes);
                e.historyLost++;
                gone++;
            }
            sayLost(e, LOST_AGE, gone);
            if (gone) e.held = false;           // perhaps what it held: looked at again
            if (looked < page.size() || page.empty()) break;
        }
    }
}

void AppConnections::saveEdgeState(EdgeNode& e, bool now) {
    if (_directory.empty()) return;
    MqttSparkplugNode& node = *e.library;
    const int bdSeq = node.birthDeathSequence();
    const bool moved = bdSeq != e.savedBdSeq;
    if (!moved && !e.valuesChanged) return;
    // A new bdSeq at once - its CONNECT has gone, and a restart now must not
    // use it again - a failed write a second on. VALUES ONLY WITH IT, or at a
    // clean stop (`now`): they were written once a second while they changed,
    // 86,400 rewrites a day on a gateway's flash. A server killed births with
    // those last written, and its application's next values.
    const Clock::time_point at = Clock::now();
    if (!now && (!moved || (e.saveFailed && at - e.savedAt < std::chrono::seconds(1)))) return;
    std::string values = "[";
    bool first = true;
    for (const AppSparkplugMetricDeclaration& m : e.spec.metrics) {
        if (!m.device.empty() && e.spec.liveOnlyDevices.count(m.device)) continue;   // not declared after a restart
        const int index = node.indexOf(e.device(m.device), m.name.c_str());
        if (index < 0 || !e.given[(size_t)index]) continue;            // never set
        if (node.isTransientAt((size_t)index)) continue;               // not to be stored
        const MqttSparkplugValue v = node.valueAt((size_t)index);
        json::Object o;
        o.add("device", m.device).add("name", m.name).add("type", (long long)v.type).add("null", v.isNull);
        if (v.isSpan()) {
            o.add("text", v.isNull ? std::string() : hexOf(std::string((const char*)v.as.bytes.data, v.as.bytes.length)));
        } else {
            o.add("bits", std::to_string(v.as.unsignedValue));
        }
        o.add("at", (long long)e.givenAt((size_t)index));
        if (node.qualityOf((size_t)index) != MQ_SP_QUALITY_GOOD) o.add("quality", (long long)node.qualityOf((size_t)index));
        values += (first ? "\n" : ",\n") + o.str();
        first = false;
    }
    json::Object o;
    o.add("id", e.spec.id).add("bdSeq", (long long)bdSeq).raw("values", values + "]");
    e.savedAt = at;
    e.saveFailed = !writePrivate(_directory + "/" + edgeStateName(e.spec.id), o.str() + "\n");
    if (e.saveFailed) return;
    e.savedBdSeq = bdSeq;
    e.valuesChanged = false;
}

void AppConnections::loadEdgeState(EdgeNode& e) {
    if (_directory.empty()) return;
    std::ifstream in(_directory + "/" + edgeStateName(e.spec.id));
    if (!in) return;
    std::stringstream text;
    text << in.rdbuf();
    json::Value v;
    if (!json::parse(text.str(), v) || v.str("id") != e.spec.id) return;
    MqttSparkplugNode& node = *e.library;
    if (v.has("bdSeq")) {
        const uint8_t last = (uint8_t)v.integer("bdSeq");
        node.resumeBirthDeathSequence(last);
        e.savedBdSeq = last;
    }
    for (const json::Value& m : v["values"].items) {
        const int index = node.indexOf(e.device(m.str("device")), m.str("name").c_str());
        if (index < 0) continue;
        MqttSparkplugValue value;
        value.type = (MqttSparkplugDataType)m.integer("type");
        if (node.pointAt((size_t)index)->type != value.type) continue;   // declared again, as another type
        value.isNull = m.flag("null");
        std::string bytes;
        if (value.isSpan()) {
            bytes = bytesOfHex(m.str("text"));
        } else {
            value.as.unsignedValue = std::strtoull(m.str("bits").c_str(), nullptr, 10);
        }
        e.setCurrent((size_t)index, value, bytes, (uint64_t)m.integer("at"),
                     (int32_t)m.integer("quality", MQ_SP_QUALITY_GOOD), false);
    }
    e.valuesChanged = false;
}

void AppConnections::startHost(Connection& c) {
    c.host.reset();
    c.filtersChanged = true;                 // what it held, a group's again (sparkplugHolds)
    for (const auto& one : _hosts) {
        if (one.second.connection != c.spec.id) continue;
        std::unique_ptr<Host> h(new Host());
        h->spec = one.second;
        h->kafka = c.spec.kafka;
        h->seen = &_hostNodes[one.first];
        h->offlineMax = _offlineNodesMax;
        h->library.reset(new MqttSparkplugHost(c.client));
        h->library->metricLimit(h->spec.metricLimit);
        h->library->offlineNodeLimit(_offlineNodesMax);
        h->library->hostId(h->spec.hostId.c_str());
        h->library->watch(h->spec.groups.empty() ? nullptr : h->spec.groups.front().c_str());
        for (size_t g = 1; g < h->spec.groups.size(); g++) h->library->watchAlso(h->spec.groups[g].c_str());
        h->library->reorderTimeout(h->spec.reorderTimeoutMs);
        h->library->actAsPrimary(false);          // rebirths are asked here, with limits
        h->library->onMessage(&Host::inbound, h.get());
        h->library->connect();                     // its STATE is this connection's Will from now on
        c.host = std::move(h);
        return;
    }
}

void AppConnections::serviceHost(Connection& c) {
    if (!c.host) return;
    Host& h = *c.host;
    // A gap the reorder window did not close: asked before the library's own
    // pass forgets it.
    if (h.spec.rebirthOnGap && h.spec.reorderTimeoutMs != 0) {
        const mq_time_t now = mq_millis();
        for (size_t i = 0; i < h.library->nodeCount(); i++) {
            const MqttSparkplugTrackedNode* node = h.library->nodeAt(i);
            if (node == nullptr || !node->reordering) continue;
            if (mq_elapsed(node->reorderStartedAt, now) < h.spec.reorderTimeoutMs) continue;
            mq_time_t& answered = h.reorderAnswered[Host::keyOf(node->group.c_str(), node->node.c_str())];
            if (answered == node->reorderStartedAt) continue;
            answered = node->reorderStartedAt;
            h.ask(node->group.c_str(), node->node.c_str(), false);
        }
    }
    h.library->poll();
    if (h.library->nodesForgotten() != h.forgottenSeen) {
        h.forgottenSeen = h.library->nodesForgotten();
        h.letGoForgotten();
    }
    if (h.seenChanged) {
        h.seenChanged = false;
        saveHostsSoon();
    }
    // Its own session begun: every node it knows is asked again - what it
    // missed while it was away.
    const bool heard = h.heard() && c.client.isConnected();
    if (heard && h.spec.rebirthOnGap) {
        if (!h.wasHeard) h.askAll();
        h.askOwed(Clock::now());
    }
    h.wasHeard = heard;
}

// A KAFKA LINK: Connections.Watch sees it go down when Kafka cannot be
// reached, and up again when it can - its client stays connected to the
// link's broker throughout, and what is published waits there for Kafka.
void AppConnections::serviceLink(Connection& c) {
    if (!c.spec.kafka || _links == nullptr) return;
    const Clock::time_point now = Clock::now();
    if (now < c.linkPolled) return;
    c.linkPolled = now + std::chrono::milliseconds(500);
    _links->status(c.spec.id, c.link);
    if (!c.client.isConnected()) return;
    if (c.link.reachable && c.state != AppConnectionState::Connected) {
        c.setState(AppConnectionState::Connected);
    } else if (!c.link.reachable && c.state == AppConnectionState::Connected) {
        c.setState(AppConnectionState::BackingOff, "Kafka cannot be reached");
    }
}

// A SPARKPLUG HOST ON A KAFKA LINK, ITS STATE ON MQTT. Kafka has no Will, so
// the host's STATE is published on the link's state connection, by the one
// owner there is - this server - and that connection's Will is the offline
// STATE: its CONNECT carries {"online":false,"timestamp":T} and the online
// STATE that follows carries the same T [tck-id-payloads-state-birth-payload].
// The host itself runs on the link's own broker as it would anywhere; its
// STATE there is not written to Kafka (KafkaLinks leaves spBv1.0/STATE/# out).
// It goes offline when its session on the link ends; born again, with a new
// T, which takes a new CONNECT of the state connection (an edge node ignores
// a STATE older than the last it saw).
void AppConnections::serviceHostState(Connection& c) {
    if (!c.spec.kafka || c.spec.link.stateConnection.empty()) return;
    auto at = _connections.find(c.spec.link.stateConnection);
    if (at == _connections.end() || at->second.get() == &c) return;
    Connection& s = *at->second;
    const bool want = c.host && c.client.isConnected() && c.host->library->isBorn();
    if (want) {
        const std::string topic = "spBv1.0/STATE/" + c.host->spec.hostId;
        if (!s.stateWill || s.stateTopic != topic) {
            if (s.stateBorn && s.client.isConnected()) {
                // Another host id: the old one's STATE dies first.
                const std::string offline = stateJson(false, (uint64_t)utcNowMs());
                s.client.publish(s.stateTopic.c_str(), (const uint8_t*)offline.data(), offline.size(), MQ_QOS_1, true);
            }
            s.stateWill = true;
            s.stateReleasing = false;
            s.stateTopic = topic;
            s.stateTimestamp = (uint64_t)utcNowMs();
            s.stateBorn = false;
            // A new CONNECT, to carry it: a clean DISCONNECT first, which sends no Will.
            if (s.client.state() != MqttState::Idle) s.client.disconnect();
            if (s.state == AppConnectionState::Waiting) s.state = AppConnectionState::Connecting;
            s.asked = true;
            return;
        }
        // Online only once the link reads its partitions: a node answers the online STATE with its birth at
        // once, and a link still joining its group starts at the end and never sees it.
        if (s.client.isConnected() && s.stateArmed && !s.stateBorn && c.link.reading) {
            const std::string online = stateJson(true, s.stateTimestamp);
            if (mq_accepted(s.client.publish(s.stateTopic.c_str(), (const uint8_t*)online.data(), online.size(),
                                             MQ_QOS_1, true))) {
                s.stateBorn = true;
            }
        }
    } else {
        // Not running (its link's session ended, or it was deleted): offline
        // now - and armed afresh when it is born again.
        s.releaseState();
    }
}

void AppConnections::close(Connection& c) {
    // A host's STATE dies first, on purpose rather than by its Will.
    if (c.host || c.edge) {
        settleReplay(c);                      // while the link is as it was
        if (c.host) c.host->library->disconnect();
        if (c.edge) c.edge->library->disconnect();
        for (int pass = 0; pass < 20 && c.client.isConnected(); pass++) {
            c.client.poll();
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        if (c.edge) {
            saveEdgeState(*c.edge, true);
            writeJournal(*c.edge);
        }
        c.host.reset();
        c.edge.reset();
    }
    if (c.client.isConnected()) c.client.disconnect();
    for (std::unique_ptr<Connection::Receiver>& r : c.receivers) {
        if (r->client.isConnected()) r->client.disconnect();
    }
    for (int pass = 0; pass < 20; pass++) {
        bool up = c.client.isConnected();
        c.client.poll();
        for (std::unique_ptr<Connection::Receiver>& r : c.receivers) {
            r->client.poll();
            up = up || r->client.isConnected();
        }
        if (!up) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    for (std::unique_ptr<Connection::Receiver>& r : c.receivers) {
        r->client.end();
        if (r->transport) r->transport->end();
    }
    c.receivers.clear();
    c.client.end();
    if (c.transport) c.transport->end();
    if (c.probe) c.probe->end();
    for (auto& p : c.pending) {
        if (p->done) p->done(resultOf(MqttResult::ConnectionLost, p->confirmDelivered));
    }
    c.pending.clear();
    // Kept, and still kept: whoever waits is told so.
    AppPublishResult kept;
    kept.outcome = AppPublishOutcome::Stored;
    kept.pending = 1;
    for (auto& w : c.waiting) {
        if (w.done) w.done(kept);
    }
    c.waiting.clear();
    c.sent.clear();
    c.inClient.clear();
}

// What the groups on it want. As a session begins (`fresh`), every one, before
// any host's or edge node's own; after, what changed. A filter asked for again
// with other options is subscribed again: the remote broker replaces it.
bool AppConnections::sparkplugHolds(const Connection& c, const std::string& filter) {
    return (c.edge && c.edge->library->holdsFilter(filter.c_str())) ||
           (c.host && c.host->library->holdsFilter(filter.c_str()));
}

// WHETHER EVERY TOPIC `narrow` MATCHES, `wide` MATCHES TOO. Level by level: a
// '#' in `wide` takes the rest (and the parent level: a/# matches a); a '+'
// any one level but a '#'; a name only itself. A wildcard first level never
// takes a '$' topic, so neither does it cover a filter that starts with '$'.
static bool filterCovers(const std::string& wide, const std::string& narrow) {
    if (wide == narrow) return true;
    if (wide.compare(0, 7, "$share/") == 0 || narrow.compare(0, 7, "$share/") == 0) return false;
    auto levels = [](const std::string& f) {
        std::vector<std::string> out;
        size_t at = 0;
        for (;;) {
            const size_t slash = f.find('/', at);
            out.push_back(f.substr(at, slash == std::string::npos ? std::string::npos : slash - at));
            if (slash == std::string::npos) return out;
            at = slash + 1;
        }
    };
    const std::vector<std::string> w = levels(wide), n = levels(narrow);
    const bool dollar = !n.empty() && !n[0].empty() && n[0][0] == '$';
    for (size_t i = 0;; i++) {
        if (i == w.size()) return i == n.size();
        if (w[i] == "#") return !(i == 0 && dollar);
        if (i == n.size() || n[i] == "#") return false;
        if (w[i] == "+") {
            if (i == 0 && dollar) return false;
            continue;
        }
        if (w[i] != n[i]) return false;
    }
}

// A group's subscription (`wide`, its options) brings what the library's own
// (`narrow`, its options) would: at least its QoS, and not no-local where the
// library's is not. Retain handling need not agree - the library's own
// SUBSCRIBE, sent as each session begins, has already had the retained
// messages before it is taken back.
static bool subscriptionCovers(const std::string& wide, uint8_t wideOptions, const std::string& narrow, uint8_t narrowOptions) {
    if ((wideOptions & MQ_SUBOPT_QOS_MASK) < (narrowOptions & MQ_SUBOPT_QOS_MASK)) return false;
    if ((wideOptions & MQ_SUBOPT_NO_LOCAL) && !(narrowOptions & MQ_SUBOPT_NO_LOCAL)) return false;
    return filterCovers(wide, narrow);
}

// ONE SUBSCRIPTION A MESSAGE. A remote broker may deliver a message once for
// every subscription of the session it matches [MQTT-3.3.4-2 allows it], at
// 3.1.1 and 5.0 alike: a group's spBv1.0/# beside the host's
// spBv1.0/G/# and STATE gave the application every Sparkplug message twice,
// and doubled the link. The client's handlers see every message whichever
// subscription brought it, so while a group's subscription, granted, covers
// one of the host's or the edge node's own, that one is taken back; it is
// subscribed again as soon as nothing covers it. Not on this server (one copy)
// or a Kafka link (no subscriptions).
std::vector<std::string> AppConnections::clientFilters(const std::string& id) const {
    std::vector<std::string> out;
    call([&] {
        auto at = _connections.find(id);
        if (at == _connections.end()) return;
        const MqttSession& session = at->second->client.session();
        for (size_t i = 0; i < session.subscriptionCount(); i++) {
            const MqttStoredSubscription* held = session.subscriptionAt(i);
            if (held) out.emplace_back((const char*)held->filter.data(), held->filter.size());
        }
    });
    return out;
}

void AppConnections::deOverlap(Connection& c) {
    if (c.local()) return;
    c.coverOwed = false;
    const MqttSession& session = c.client.session();
    // What the groups hold, granted.
    std::vector<std::pair<std::string, uint8_t>> groups;
    std::vector<std::pair<std::string, uint8_t>> library;
    for (size_t i = 0; i < session.subscriptionCount(); i++) {
        const MqttStoredSubscription* held = session.subscriptionAt(i);
        if (held == nullptr) continue;
        const std::string filter((const char*)held->filter.data(), held->filter.size());
        if (c.subscribed.count(filter) && !sparkplugHolds(c, filter)) {
            if (held->established) groups.emplace_back(filter, held->options);
        } else if (sparkplugHolds(c, filter)) {
            library.emplace_back(filter, held->options);
        }
    }
    auto coveredBy = [&](const std::string& filter, uint8_t options) {
        for (const auto& g : groups) {
            if (subscriptionCovers(g.first, g.second, filter, options)) return true;
        }
        return false;
    };
    for (const auto& l : library) {
        if (!coveredBy(l.first, l.second)) continue;
        c.client.unsubscribe(l.first.c_str());
        c.covered[l.first] = l.second;
    }
    for (auto it = c.covered.begin(); it != c.covered.end();) {
        const bool held = sparkplugHolds(c, it->first);
        if (held && coveredBy(it->first, it->second)) {
            ++it;
            continue;
        }
        if (held) c.client.subscribeWithOptions(it->first.c_str(), it->second);
        it = c.covered.erase(it);
    }
    c.heldSeen = c.client.session().subscriptionCount();
}

void AppConnections::subscribeFilters(Connection& c, bool fresh) {
    c.filtersChanged = false;
    if (fresh) {
        c.subscribed.clear();
        c.filtersThisSession = true;
    }
    std::map<std::string, uint8_t> want = _hub.filtersFor(c.spec.id);
    // HELD BY ITS OWN SPARKPLUG NODE OR HOST for their whole session - an edge
    // node's NCMD and DCMD, a host's STATE and groups - neither asked again
    // for a group (that subscription brings the group its messages too) nor
    // ever unsubscribed when the group goes. It was: an MQTT subscription is
    // one per filter, so the group closing (an application restarting, its
    // stream broken) took the edge node's NCMD with it - born, and deaf to
    // its host's commands until it was born again.
    for (auto it = want.begin(); it != want.end();) {
        if (sparkplugHolds(c, it->first)) {
            it = want.erase(it);
        } else {
            ++it;
        }
    }
    std::vector<std::string> failed;
    for (const auto& filter : want) {
        auto had = c.subscribed.find(filter.first);
        if (had == c.subscribed.end() || had->second != filter.second) {
            Connection::GroupFilter& asked = c.groupFilters[filter.first];
            asked.connection = &c;
            asked.filter = filter.first;
            asked.leaving = false;
            const MqttResult r = c.client.subscribeWithOptions(filter.first.c_str(), filter.second,
                                                               &AppConnections::subscribed, &asked);
            if (!mq_accepted(r)) {
                failed.push_back(filter.first);
                refuseFilter(c, filter.first, mq_resultName(r), false);
            }
        }
    }
    // BEFORE ANY GROUP'S FILTER GOES, what of the library's it covered comes
    // back: never a moment with neither (deOverlap settles the rest).
    for (auto it = c.covered.begin(); it != c.covered.end();) {
        bool still = false;
        for (const auto& f : want) {
            if (subscriptionCovers(f.first, f.second, it->first, it->second)) {
                still = true;
                break;
            }
        }
        if (still || !sparkplugHolds(c, it->first)) {
            ++it;
            continue;
        }
        c.client.subscribeWithOptions(it->first.c_str(), it->second);
        it = c.covered.erase(it);
    }
    // What no group wants any more. As a session begins, those the last one
    // left too, asked or not: the other broker may have kept them.
    for (auto& held : c.groupFilters) {
        Connection::GroupFilter& f = held.second;
        if ((f.leaving && !fresh) || want.count(f.filter) || sparkplugHolds(c, f.filter)) continue;
        const MqttResult r = c.client.unsubscribe(f.filter.c_str(), &AppConnections::unsubscribed, &f);
        f.leaving = mq_accepted(r);
        if (!f.leaving) refuseFilter(c, f.filter, mq_resultName(r), true);
    }
    c.subscribed = want;
    for (const std::string& f : failed) c.subscribed.erase(f);      // asked again at the next change
    c.coverOwed = true;                       // a group's filter may cover the library's no more
}

// The link went, not the broker's answer: the next session asks again.
static bool linkWent(MqttResult result) {
    switch (result) {
        case MqttResult::ConnectionLost: case MqttResult::SessionLost: case MqttResult::NotConnected:
        case MqttResult::Cancelled: case MqttResult::AckTimeout: case MqttResult::KeepAliveTimeout:
        case MqttResult::SessionTakenOver:
            return true;
        default:
            return false;
    }
}

// The other broker's answers to what subscribeFilters() sent, on the
// manager's thread (inside the client's poll()). subscribed() comes again for
// every session the client issues the filter on: the context is the filter's
// own entry, which stays until unsubscribed() lets it go.
void AppConnections::subscribed(void* context, MqttResult result, uint16_t) {
    Connection::GroupFilter& f = *static_cast<Connection::GroupFilter*>(context);
    Connection& c = *f.connection;
    c.coverOwed = true;                       // granted or not: what covers what, again
    if (result == MqttResult::Ok) {
        c.refusedFilters.erase(f.filter);
        return;
    }
    c.subscribed.erase(f.filter);             // asked again at the next change of filters, or session
    if (!linkWent(result)) c.owner->refuseFilter(c, f.filter, mq_resultName(result), false);
}

void AppConnections::unsubscribed(void* context, MqttResult result, uint16_t) {
    Connection::GroupFilter& f = *static_cast<Connection::GroupFilter*>(context);
    Connection& c = *f.connection;
    c.coverOwed = true;
    if (!f.leaving) return;                   // a group wants it again
    if (result == MqttResult::Ok) {
        // Nothing the client still holds may name it.
        c.client.forgetCompletions(&f);
        c.refusedFilters.erase(f.filter);
        c.groupFilters.erase(c.groupFilters.find(f.filter));
        return;
    }
    f.leaving = false;                        // asked again at the next change of filters, or session
    if (!linkWent(result)) c.owner->refuseFilter(c, f.filter, mq_resultName(result), true);
}

void AppConnections::refuseFilter(Connection& c, const std::string& filter, const char* why, bool unsubscribe) {
    if (!unsubscribe) {
        const bool said = c.refusedFilters.count(filter) != 0;
        c.refusedFilters[filter] = why;
        c.subscriptionsRefused++;
        if (said) return;                     // once a filter, until it is granted
    }
    c.lastError = std::string(unsubscribe ? "unsubscribing from \"" : "a subscription to \"") + filter +
                  "\" was refused by the other broker: " + why +
                  (unsubscribe ? "" : " (a subscription quota on its side is the usual reason)");
    diagnostics::warning("connections", "connection \"%s\": %s\n", c.spec.id.c_str(), c.lastError.c_str());
}

void AppConnections::service(Connection& c) {
    const Clock::time_point now = Clock::now();
    countTraffic(c);
    // TOO LARGE FOR THE OTHER BROKER: never sent, and it used to vanish without
    // a word - a 1.9 MB DBIRTH against a 1 MB limit, a gap and a rebirth every
    // minute. Said in last_error and the log, counted in ConnectionInfo.
    {
        const uint64_t tooLarge = (uint64_t)c.client.status().publishTooLarge +
                                  (c.edge ? (uint64_t)c.edge->library->tooLargeForServer() : 0);
        if (tooLarge > c.tooLargeSeen) {
            const uint32_t limit = c.client.capabilities().maximumPacketSize;
            char why[256];
            std::snprintf(why, sizeof why,
                          "%llu message(s) larger than the other broker takes (its Maximum Packet Size: %s) were not sent",
                          (unsigned long long)(tooLarge - c.tooLargeSeen),
                          limit ? (std::to_string(limit) + " bytes").c_str() : "this client's buffer");
            c.lastError = why;
            diagnostics::warning("connections", "connection \"%s\": %s\n", c.spec.id.c_str(), why);
            c.tooLargeSeen = tooLarge;
        }
        // Counted inside the library, and nowhere else until now.
        if (now - c.lossSaidAt >= std::chrono::minutes(1)) {
            bool said = false;
            if (c.edge && c.edge->library->replayLost() > c.replayLostSaid) {
                diagnostics::warning("connections", "sparkplug edge node \"%s\": %llu live value(s) its replay window could not "
                                     "keep - not sent again if the link died unnoticed (replay_window)\n",
                                     c.edge->spec.id.c_str(),
                                     (unsigned long long)(c.edge->library->replayLost() - c.replayLostSaid));
                c.replayLostSaid = c.edge->library->replayLost();
                said = true;
            }
            if (c.host && (c.host->library->nodesRefused() > c.nodesRefusedSaid ||
                           c.host->library->metricsRefused() > c.metricsRefusedSaid)) {
                diagnostics::warning("connections", "sparkplug host \"%s\": %llu node(s) it could not follow, %llu message(s) "
                                     "with more metrics than it takes - refused\n", c.host->spec.id.c_str(),
                                     (unsigned long long)(c.host->library->nodesRefused() - c.nodesRefusedSaid),
                                     (unsigned long long)(c.host->library->metricsRefused() - c.metricsRefusedSaid));
                c.nodesRefusedSaid = c.host->library->nodesRefused();
                c.metricsRefusedSaid = c.host->library->metricsRefused();
                said = true;
            }
            if (c.host && c.host->library->nodesForgotten() > c.host->forgottenSaid) {
                diagnostics::warning("connections", "sparkplug host \"%s\": %llu offline node(s) let go, the longest offline "
                                     "first - it remembers %llu (sparkplug offline-nodes-max)\n", c.host->spec.id.c_str(),
                                     (unsigned long long)(c.host->library->nodesForgotten() - c.host->forgottenSaid),
                                     (unsigned long long)c.host->library->offlineNodeLimit());
                c.host->forgottenSaid = c.host->library->nodesForgotten();
                said = true;
            }
            if (said) c.lossSaidAt = now;
        }
    }
    // A group on it that refuses when full, full: nothing more is read until
    // it has room (AppHub::roomFor) - one poll's worth, at the least.
    // Its link down: what it keeps goes to the file now, and what it is given
    // meanwhile (ConnectionOutbox::down) - an edge node's history as well.
    {
        const bool linkDown = !c.client.isConnected();
        _outbox.down(c.spec.id, linkDown);
        if (c.edge) {
            _outbox.down(c.edge->key(), linkDown);
            _outbox.down(c.edge->firstKey(), linkDown);
        }
    }
    const bool hold = !_hub.roomFor(c.spec.id, kRoomPerPoll);
    if (hold && !c.held) {
        c.holds++;
        c.heldSince = now;
    } else if (!hold && c.held) {
        c.heldMs += (uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(now - c.heldSince).count();
    }
    c.held = hold;
    c.client.holdReceive(hold);
    c.client.poll();
    for (std::unique_ptr<Connection::Receiver>& r : c.receivers) {
        r->client.holdReceive(hold);
        r->client.poll();
    }
    if (!c.receivers.empty() && now - c.copiedAt >= std::chrono::milliseconds(50)) {
        c.copiedAt = now;
        copySubscriptions(c);
    }
    if (c.stateReleasing && now >= c.stateReleaseAt) {
        c.stateReleasing = false;
        if (c.client.state() != MqttState::Idle) c.client.disconnect();
        c.asked = true;
    }
    serviceHost(c);
    serviceHostState(c);
    serviceEdgeNode(c);
    serviceLink(c);
    // CONFIRM_DELIVERED past its deadline: kept, and sent when it can be.
    for (size_t i = 0; i < c.waiting.size(); i++) {
        if (now < c.waiting[i].deadline) continue;
        AppPublishResult kept;
        kept.outcome = AppPublishOutcome::Stored;
        kept.pending = 1;
        if (c.waiting[i].done) c.waiting[i].done(kept);
        c.waiting.erase(c.waiting.begin() + (long)i--);
    }
    // A server that cannot even be opened sends the client into its own
    // retry loop, whatever autoReconnect says. The manager decides which
    // server is next and when, so it takes the attempt back.
    // (It may go there and be taken back within one pass, so the attempt's
    // end is said, not inferred from a change of state.)
    bool takenBack = false;
    if (c.attempting && c.client.state() == MqttState::Reconnecting) {
        c.client.disconnect();
        takenBack = true;
    }
    const MqttState state = c.client.state();

    // --- Starting an attempt ---
    if (!c.attempting && state == MqttState::Idle &&
        c.state != AppConnectionState::Waiting && (c.asked || now >= c.nextAttempt)) {
        c.asked = false;
        if (c.spec.thisServer) {
            ThisServer where;
            if (!_thisServer || !_thisServer(where)) {
                c.nextAttempt = now + std::chrono::seconds(1);
                c.setState(AppConnectionState::BackingOff, "this server has no listener to reach it on");
                return;
            }
            if (where.tls != c.hereTls) {
                // TLS turned on or off since it was opened: a transport of the other kind.
                close(c);
                open(c);
                return;
            }
            c.here = AppEndpoint{where.host, where.port};
        }
        MqttConnectionConfig connection = c.client.connection();
        if (c.spec.kafka) {
            AppLocalAddress where;
            std::string why = "this server was built without Kafka";
            if (!_links || !_links->open(c.spec.id, c.spec.link, where, why)) {
                c.nextAttempt = now + std::chrono::seconds(1);
                c.setState(AppConnectionState::BackingOff, why);
                return;
            }
            c.here = AppEndpoint{where.host, where.port};
            loginOf(where, connection);
        }
        // Sent elsewhere by the last server (0x9C Use Another Server, 0x9D
        // Server Moved): there, this once.
        const AppEndpoint e = c.redirected ? c.redirect : c.endpoint(c.serverIndex);
        c.redirected = false;
        c.redirectHost = e.host;
        connection.host = c.redirectHost.c_str();
        connection.port = c.portOf(e);
        willOf(c, connection);
        c.client.reconfigure(connection);
#if MQTT_TLS_SOCKETS
        if (c.usesTls()) static_cast<MqttTlsTransport*>(c.transport.get())->configure(c.redirectHost.c_str(), c.portOf(e));
        else
#endif
            static_cast<MqttTcpTransport*>(c.transport.get())->configure(c.redirectHost.c_str(), c.portOf(e));
        c.attempting = true;
        c.reachedThisAttempt = false;
        c.setState(AppConnectionState::Connecting);
        c.client.connect();
        // As the attempt began - so it ending at Idle again, however soon, is
        // a change the next pass sees. This pass's `state` is from before it.
        c.seen = c.client.state();
        return;
    }

    // --- How it went ---
    if (state != c.seen || takenBack) {
        const MqttState was = c.seen;
        c.seen = state;
        if (state == MqttState::Connected) {
            c.reachedThisAttempt = true;
            c.stateBorn = false;
            c.upSince = now;
            // Subscribed as the session began (Connection::filters); again
            // only if a group changed since.
            if (!c.filtersThisSession) {
                c.filtersChanged = true;
                c.subscribed.clear();
            }
            c.nextProbe = now + std::chrono::seconds((uint64_t)c.spec.primaryCheckSeconds
                                                     << std::min<uint32_t>(c.primaryFailures, 6));
            c.setState(AppConnectionState::Connected);
        } else if (state == MqttState::Idle && (was != MqttState::Idle || takenBack) && c.attempting) {
            c.attempting = false;
            const uint8_t refused = c.reachedThisAttempt ? 0 : c.client.status().connectReasonCode;
            const bool stable = c.reachedThisAttempt && now - c.upSince >= std::chrono::milliseconds(kStableMs);
            // Back on the first server, and it did not last: it is checked less often.
            if (c.switchedBack && c.serverIndex == 0 && !stable) c.primaryFailures++;
            if (stable) {
                c.backoffMs = 1000;                // the network failed; the next try is soon
                if (c.serverIndex == 0) c.primaryFailures = 0;
            }
            c.switchedBack = false;
            if (loginRefusal(refused, c.spec.protocol == 4)) {
                // Never for good: an account fixed at the broker comes back by itself.
                char why[96];
                std::snprintf(why, sizeof why, "the server refused the login (0x%02X); tried again in 5 minutes", refused);
                c.nextAttempt = now + std::chrono::milliseconds(kRefusedRetryMs);
                c.setState(AppConnectionState::Refused, why);
            } else if (c.reachedThisAttempt && c.spec.reconnectWhenAsked) {
                c.setState(AppConnectionState::Waiting, "the connection was lost");
            } else {
                // Failed to connect: the next server. Lost after connecting:
                // the same one first.
                if ((!c.reachedThisAttempt || c.walkOwed) && !c.spec.servers.empty()) {
                    c.serverIndex = (c.serverIndex + 1) % (uint32_t)c.spec.servers.size();
                }
                if (c.walkOwed) {
                    c.walkOwed = false;
                    c.backoffMs = 1000;
                }
                std::chrono::milliseconds wait = jittered(c.backoffMs);
                // Quota exceeded, connection rate exceeded: asking again soon is the problem.
                if (refused == MQ_REASON_QUOTA_EXCEEDED || refused == 0x9F) {
                    wait = std::max(wait, std::chrono::milliseconds(kBusyFloorMs) + jittered(kBusyFloorMs / 2));
                }
                // Server Busy: not at once - a fleet told so together spreads.
                if (refused == MQ_REASON_SERVER_BUSY && c.spec.protocol != 4) {
                    wait = std::max(wait, std::chrono::milliseconds(kServerBusyMs / 2) + jittered(kServerBusyMs / 2));
                }
                // USE ANOTHER SERVER, SERVER MOVED - with the one to use, in its
                // CONNACK or DISCONNECT: there next, soon. Not for this server
                // itself or a Kafka link's own broker, which have no other.
                const uint8_t moved = refused ? refused : c.client.status().lastReasonCode;
                AppEndpoint there;
                if ((moved == 0x9C || moved == 0x9D) && !c.local() && referenceOf(c.client.serverReference(), there)) {
                    c.redirect = there;
                    c.redirected = true;
                    c.redirects++;
                    wait = jittered(1000);
                    diagnostics::warning("connections", "connection \"%s\": the server sent it to %s (0x%02X %s)\n",
                                         c.spec.id.c_str(), c.client.serverReference(), moved,
                                         moved == 0x9C ? "use another server" : "server moved");
                }
                c.backoffMs = std::min<uint32_t>(c.backoffMs * 2, kBackoffMaxMs);
                c.nextAttempt = now + wait;
                c.setState(AppConnectionState::BackingOff,
                           c.reachedThisAttempt ? std::string("the connection was lost") : whyNotConnected(c));
            }
        }
    }

    if (state != MqttState::Connected) return;

    forward(c);

    // --- Subscriptions: what the groups on it want ---
    c.filtersThisSession = false;
    if (c.filtersChanged) subscribeFilters(c, false);
    // A group's filter answered, or the host or edge node subscribed something
    // (each session begins with theirs again): what covers what, again.
    if (c.coverOwed || c.client.session().subscriptionCount() != c.heldSeen) deOverlap(c);

    // --- Back to the first server, once it answers ---
    // Not while an edge node on it follows a primary host: where to be is then
    // the host's STATE, and a server that merely answers may be one the host
    // has left - the node would sit there unborn.
    const bool followsHost = c.edge && !c.edge->spec.primaryHostId.empty();
    if (c.serverIndex != 0 && c.spec.primaryCheckSeconds != 0 && !followsHost) {
        if (!c.probe && now >= c.nextProbe) {
            const AppEndpoint& first = c.endpoint(0);
            c.probe.reset(new MqttTcpTransport());
            c.probe->configure(first.host.c_str(), c.portOf(first));
            c.probe->begin();
        }
        if (c.probe) {
            if (c.probe->isConnected()) {
                c.probe->end();
                c.probe.reset();
                c.serverIndex = 0;
                c.switchedBack = true;
                c.client.disconnect();
                c.asked = true;
            } else if (c.probe->connectFailed()) {
                c.probe->end();
                c.probe.reset();
                c.nextProbe = now + std::chrono::seconds((uint64_t)c.spec.primaryCheckSeconds
                                                         << std::min<uint32_t>(c.primaryFailures, 6));
            }
        }
    }
}

// --- The API's side ----------------------------------------------------------

std::string AppConnections::stateUser(const std::string& id) const {
    for (const auto& one : _connections) {
        const AppConnectionSpec& spec = one.second->spec;
        if (spec.kafka && spec.link.stateConnection == id) return one.first;
    }
    return std::string();
}

AppConnectionInfo AppConnections::infoOf(const Connection& c) const {
    AppConnectionInfo info;
    info.spec = c.spec;
    info.spec.password.clear();
    info.spec.keyPem.clear();
    info.state = c.state;
    info.serverIndex = c.serverIndex;
    info.sessionPresent = c.sessionPresent;
    info.lastError = c.lastError;
    info.sinceMs = c.sinceMs;
    info.messagesIn = c.messagesIn;
    info.messagesOut = c.messagesOut;
    info.bytesIn = c.bytesIn;
    info.bytesOut = c.bytesOut;
    info.outboundWaiting = c.client.operations().pending();
    info.outboundUnwrittenBytes = c.client.transmitPending();
    info.stored = c.stored;
    info.storedBytes = c.storedBytes;
    info.storedDropped = c.storedDropped;
    info.storedExpired = c.storedExpired;
    info.link = c.link;
    info.readingHeld = c.held;
    for (const auto& r : c.refusedFilters) info.refusedSubscriptions.push_back(r);
    info.subscriptionsRefused = c.subscriptionsRefused;
    info.droppedTooLarge = c.tooLargeSeen;
    info.readHolds = c.holds;
    info.readHeldMs = c.heldMs;
    if (c.held) {
        info.readHeldMs += (uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - c.heldSince).count();
    }
    if (c.stored != 0) info.oldestStoredMs = const_cast<ConnectionOutbox&>(_outbox).oldestMs(c.spec.id);
    return info;
}

void AppConnections::announce(Connection& c) {
    const AppConnectionInfo info = infoOf(c);
    std::vector<std::function<void(const AppConnectionInfo&)>> tell;
    {
        std::lock_guard<std::mutex> guard(_lock);
        for (auto& w : _watchers) {
            if (w.second.ids.empty() ||
                std::find(w.second.ids.begin(), w.second.ids.end(), c.spec.id) != w.second.ids.end()) {
                tell.push_back(w.second.changed);
            }
        }
    }
    for (auto& one : tell) one(info);
}

bool AppConnections::put(const AppConnectionSpec& spec, AppConnectionInfo* info, std::string& error) {
    if (spec.id.empty()) {
        error = "a connection needs an id";
        return false;
    }
    if (!idIsName(spec.id)) {
        error = "a connection's id is letters, digits and . _ - : @ (at most 128, not starting with '.'), not \"" +
                spec.id + "\"";
        return false;
    }
    if (spec.servers.empty() && !spec.thisServer && !spec.kafka) {
        error = "a connection needs at least one server (or this_server, or kafka)";
        return false;
    }
    if ((int)!spec.servers.empty() + (int)spec.thisServer + (int)spec.kafka > 1) {
        error = "a connection is to servers, to this_server, or over kafka - one of them";
        return false;
    }
    if (spec.kafka) {
        if (_links == nullptr) {
            error = "this server was built without Kafka (librdkafka), so a connection cannot have kafka";
            return false;
        }
        if (spec.tls) {
            error = "a kafka connection's TLS is its Kafka cluster's (Kafka.PutCluster), not the connection's";
            return false;
        }
        if (spec.link.stateConnection == spec.id) {
            error = "state_connection names this connection: it has to be an MQTT one";
            return false;
        }
    }
    bool ok = true;
    call([&] {
        if (spec.kafka && !_links->check(spec.id, spec.link, error)) {
            ok = false;
            return;
        }
        // A STATE CONNECTION (another connection's link.stateConnection) is
        // MQTT, and its Will is the host's: none of its own, and it reconnects
        // by itself.
        const auto unfitForState = [&](const AppConnectionSpec& state, const std::string& user) {
            std::string why;
            if (state.kafka) why = "it is over Kafka itself";
            else if (state.hasWill) why = "it has a Will of its own (a STATE connection's Will is the host's)";
            else if (state.reconnectWhenAsked) why = "it reconnects only when asked";
            for (const auto& h : _hosts) {
                if (h.second.connection == state.id) why = "a host runs on it: \"" + h.first + "\"";
            }
            for (const auto& e : _edgeNodes) {
                if (e.second.connection == state.id) why = "an edge node runs on it: \"" + e.first + "\"";
            }
            if (!why.empty()) {
                error = "\"" + state.id + "\" cannot carry the STATE of \"" + user + "\": " + why;
                return true;
            }
            return false;
        };
        if (spec.kafka && !spec.link.stateConnection.empty()) {
            auto state = _connections.find(spec.link.stateConnection);
            if (state != _connections.end() && unfitForState(state->second->spec, spec.id)) {
                ok = false;
                return;
            }
        }
        if (spec.reconnectWhenAsked) {
            for (const auto& h : _hosts) {
                if (h.second.connection == spec.id) {
                    error = whenAskedRefusal(spec, "host") + " (\"" + h.first + "\" runs on it)";
                    ok = false;
                    return;
                }
            }
            for (const auto& e : _edgeNodes) {
                if (e.second.connection == spec.id) {
                    error = whenAskedRefusal(spec, "edge node") + " (\"" + e.first + "\" runs on it)";
                    ok = false;
                    return;
                }
            }
        }
        for (const auto& one : _connections) {
            const AppConnectionSpec& other = one.second->spec;
            if (other.kafka && other.link.stateConnection == spec.id && one.first != spec.id &&
                unfitForState(spec, other.id)) {
                ok = false;
                return;
            }
            // One Will each: two hosts' STATE on one connection would take it in turns, for ever.
            if (spec.kafka && !spec.link.stateConnection.empty() && other.kafka && one.first != spec.id &&
                other.link.stateConnection == spec.link.stateConnection) {
                error = "\"" + spec.link.stateConnection + "\" carries the STATE of \"" + one.first +
                        "\" already: one Will each";
                ok = false;
                return;
            }
        }
        std::unique_ptr<Connection>& slot = _connections[spec.id];
        if (!slot || !sameSpec(slot->spec, spec)) {
            if (slot && slot->spec.kafka) {
                // Its host's STATE was on another connection: let go there.
                if (!slot->spec.link.stateConnection.empty() &&
                    slot->spec.link.stateConnection != spec.link.stateConnection) {
                    auto state = _connections.find(slot->spec.link.stateConnection);
                    if (state != _connections.end()) state->second->releaseState();
                }
                if (!spec.kafka && _links) _links->close(spec.id);
            }
            if (slot) close(*slot);
            slot.reset(new Connection());
            slot->spec = spec;
            open(*slot);
            save();
        }
        if (info) *info = infoOf(*slot);
    });
    return ok;
}

bool AppConnections::get(const std::string& id, AppConnectionInfo& info) const {
    bool found = false;
    call([&] {
        auto at = _connections.find(id);
        if (at == _connections.end()) return;
        info = infoOf(*at->second);
        found = true;
    });
    return found;
}

std::vector<AppConnectionInfo> AppConnections::list() const {
    std::vector<AppConnectionInfo> out;
    call([&] {
        for (const auto& one : _connections) out.push_back(infoOf(*one.second));
    });
    return out;
}

bool AppConnections::remove(const std::string& id) {
    bool found = false;
    call([&] {
        auto at = _connections.find(id);
        if (at == _connections.end()) return;
        const AppConnectionSpec& spec = at->second->spec;
        if (spec.kafka && !spec.link.stateConnection.empty()) {
            auto state = _connections.find(spec.link.stateConnection);
            if (state != _connections.end()) state->second->releaseState();
        }
        const bool kafka = spec.kafka;
        if (!_directory.empty()) {
            // Its TLS material, written at each open.
            std::remove((_directory + "/" + id + ".crt").c_str());
            std::remove((_directory + "/" + id + ".key").c_str());
        }
        close(*at->second);
        if (kafka && _links) _links->close(id);
        _connections.erase(at);
        _outbox.dropAll(id);              // nobody left to send it to
        found = true;
        save();
    });
    return found;
}

bool AppConnections::reconnect(const std::string& id, const AppPublish* will, AppConnectionInfo* info,
                               std::string& error) {
    bool found = false;
    call([&] {
        auto at = _connections.find(id);
        if (at != _connections.end()) {
            Connection& c = *at->second;
            if (will != nullptr) {
                c.spec.hasWill = true;
                c.spec.will = *will;
                save();
            }
            if (c.client.state() != MqttState::Idle) {
                c.client.disconnect();
            }
            c.state = AppConnectionState::Connecting;
            c.asked = true;
            // Asked for: the backoff starts again from its first step, so an
            // attempt that fails now is tried again in a second, not after
            // what the failures before the ask had grown it to.
            c.backoffMs = 1000;
            if (info) *info = infoOf(c);
            found = true;
        }
    });
    if (!found) error = "no connection \"" + id + "\"";
    return found;
}

uint64_t AppConnections::watch(const std::vector<std::string>& ids,
                               std::function<void(const AppConnectionInfo&)> changed) {
    uint64_t id;
    {
        std::lock_guard<std::mutex> guard(_lock);
        id = _nextWatcher++;
        _watchers[id] = Watcher{ids, changed};
    }
    // Each one's state now, from the manager's thread - unless it was let go first.
    post([this, id, ids, changed] {
        {
            std::lock_guard<std::mutex> guard(_lock);
            if (!_watchers.count(id)) return;
        }
        for (auto& one : _connections) {
            if (ids.empty() || std::find(ids.begin(), ids.end(), one.first) != ids.end()) {
                changed(infoOf(*one.second));
            }
        }
    });
    return id;
}

void AppConnections::unwatch(uint64_t watcher) {
    {
        std::lock_guard<std::mutex> guard(_lock);
        _watchers.erase(watcher);
    }
    // announce() calls its copies of the callbacks outside the lock, on the
    // manager's thread, and watch()'s first call is a command queued there:
    // one may be under way now. Once a command queued after them has run,
    // neither can be - and the caller may free what its callback points at.
    if (std::this_thread::get_id() != _thread.get_id()) call([] {});
}

void AppConnections::publish(const AppPublish& message, std::function<void(const AppPublishResult&)> done) {
    post([this, message, done] {
        auto at = _connections.find(message.connection);
        if (at != _connections.end() && at->second->spec.storeAndForward) {
            store(*at->second, message, done);
            return;
        }
        // A Kafka link whose Kafka cannot be reached is down, as any other
        // connection would be (store and forward keeps them, above).
        if (at == _connections.end() || !at->second->client.isConnected() ||
            (at->second->spec.kafka && !at->second->link.reachable)) {
            AppPublishResult result;
            result.outcome = AppPublishOutcome::NotConnected;
            done(result);
            return;
        }
        Connection& c = *at->second;
        std::unique_ptr<Connection::Pending> pending(new Connection::Pending());
        pending->connection = &c;
        pending->confirmDelivered = message.confirmDelivered;
        pending->done = done;
        Connection::Pending* p = pending.get();
        c.pending.push_back(std::move(pending));
        const MqttResult queued = c.client.publishSeries(
            message.topic.c_str(), (const uint8_t*)message.payload.data(), message.payload.size(), message.qos,
            message.retain, message.properties, &Connection::completed, p);
        if (queued != MqttResult::Queued && queued != MqttResult::Ok) {
            Connection::completed(p, queued, 0);
            return;
        }
        // CONFIRM_ACCEPTED: taken by the client is taken; the rest is the
        // remote broker's acknowledgement, which only DELIVERED waits for.
        if (!message.confirmDelivered) {
            AppPublishResult result;
            result.outcome = AppPublishOutcome::Accepted;
            p->done(result);
            p->done = nullptr;
        }
    });
}

// --- Store and forward ---------------------------------------------------------

void AppConnections::store(Connection& c, const AppPublish& message,
                           std::function<void(const AppPublishResult&)> done) {
    const uint64_t bytes = message.topic.size() + message.payload.size();
    AppPublishResult result;
    if (bytes > c.spec.storeMaxBytes) {
        result.outcome = AppPublishOutcome::Refused;
        result.reasonCode = MQ_REASON_PACKET_TOO_LARGE;
        return done(result);
    }
    // Full: the oldest makes room, or the new one is refused - as it was told.
    while (c.stored + 1 > c.spec.storeMaxMessages || c.storedBytes + bytes > c.spec.storeMaxBytes) {
        ConnectionOutbox::Kept oldest;
        std::vector<ConnectionOutbox::Kept> lost;
        const bool made = c.spec.storeDropOldest && _outbox.dropOldest(c.spec.id, &oldest, &lost);
        stopCounting(c, lost);
        if (!made) {
            result.outcome = AppPublishOutcome::Refused;
            result.reasonCode = MQ_REASON_QUOTA_EXCEEDED;
            return done(result);
        }
        if (oldest.id == 0) continue;       // only rows that would not read; counted
        c.stored = c.stored ? c.stored - 1 : 0;
        c.storedBytes -= std::min<uint64_t>(c.storedBytes, oldest.bytes);
        c.storedDropped++;
        c.inClient.erase(oldest.id);
        AppPublishResult dropped;
        dropped.outcome = AppPublishOutcome::Refused;
        dropped.reasonCode = MQ_REASON_QUOTA_EXCEEDED;
        c.settle(oldest.id, dropped);
    }
    AppMessage m;
    m.topic = message.topic;
    m.payload = message.payload;
    m.qos = message.qos;
    m.retain = message.retain;
    m.properties = message.properties;
    m.origin = message.origin;
    m.brokerTimeMs = utcNowMs();
    m.connection = c.spec.id;
    uint64_t id = 0;
    if (!_outbox.push(c.spec.id, m, id)) {
        result.outcome = AppPublishOutcome::Refused;
        result.reasonCode = MQ_REASON_IMPLEMENTATION_SPECIFIC_ERROR;
        return done(result);
    }
    c.stored++;
    c.storedBytes += bytes;
    if (message.confirmDelivered) {
        c.waiting.push_back(Connection::Waiting{
            id, Clock::now() + std::chrono::milliseconds(message.deadlineMs ? message.deadlineMs : 10000), done});
    } else {
        // Up: on its way now. Down: kept until it is back.
        result.outcome = c.client.isConnected() ? AppPublishOutcome::Accepted : AppPublishOutcome::Stored;
        done(result);
    }
    if (c.client.isConnected()) forward(c);
}

void AppConnections::forward(Connection& c) {
    // A window of kept messages with the client at once, oldest first; the
    // rest wait their turn, in order.
    const size_t kWindow = c.spec.storeWindow ? c.spec.storeWindow : 256;
    if (c.stored <= c.inClient.size() || c.inClient.size() >= kWindow) return;
    if (Clock::now() < c.forwardAfter) return;          // the other broker's quota, waited out
    const int64_t now = utcNowMs();
    std::vector<ConnectionOutbox::Kept> lost;
    std::vector<ConnectionOutbox::Kept> page = _outbox.next(c.spec.id, 0, kWindow + c.inClient.size(), &lost);
    stopCounting(c, lost);
    for (ConnectionOutbox::Kept& k : page) {
        if (c.inClient.size() >= kWindow) break;
        if (c.inClient.count(k.id)) continue;
        MqttOwnedProperties properties = k.message.properties;
        // [MQTT-3.3.2-6] what is left of its Message Expiry Interval; gone, it is not sent.
        if (properties.hasExpiry) {
            const int64_t waited = (now - k.message.brokerTimeMs) / 1000;
            if (waited >= (int64_t)properties.expiryInterval) {
                _outbox.drop(k.id);
                c.stored = c.stored ? c.stored - 1 : 0;
                c.storedBytes -= std::min<uint64_t>(c.storedBytes, k.bytes);
                c.storedExpired++;
                AppPublishResult expired;
                expired.outcome = AppPublishOutcome::Refused;
                expired.reasonCode = MQ_REASON_UNSPECIFIED_ERROR;
                c.settle(k.id, expired);
                continue;
            }
            properties.setMessageExpiry((uint32_t)(properties.expiryInterval - waited));
        }
        std::unique_ptr<Connection::Sent> sent(new Connection::Sent{&c, k.id, k.bytes});
        // At least QoS 1: it leaves the store only on the other broker's word.
        const uint8_t qos = k.message.qos > MQ_QOS_1 ? k.message.qos : MQ_QOS_1;
        const MqttResult queued = c.client.publishSeries(
            k.message.topic.c_str(), (const uint8_t*)k.message.payload.data(), k.message.payload.size(), qos,
            k.message.retain, properties, &Connection::forwarded, sent.get());
        // No room now - the queue, the send quota, packet identifiers: next pass.
        if (queued == MqttResult::QueueFull || queued == MqttResult::NotConnected ||
            queued == MqttResult::QuotaExceeded || queued == MqttResult::NoPacketIdentifier) {
            break;
        }
        if (queued != MqttResult::Queued && queued != MqttResult::Ok) {
            // Refused for good by this connection (retain or a QoS the other
            // broker does not offer, a property 3.1.1 cannot carry): it can
            // never go, and waiting for it stopped everything behind it.
            _outbox.drop(k.id);
            c.stored = c.stored ? c.stored - 1 : 0;
            c.storedBytes -= std::min<uint64_t>(c.storedBytes, k.bytes);
            c.settle(k.id, resultOf(queued, true));
            continue;
        }
        c.inClient.insert(k.id);
        c.sent.push_back(std::move(sent));
    }
}

static void stopCounting(AppConnections::Connection& c, const std::vector<ConnectionOutbox::Kept>& lost) {
    for (const ConnectionOutbox::Kept& k : lost) {
        c.stored = c.stored ? c.stored - 1 : 0;
        c.storedBytes -= std::min<uint64_t>(c.storedBytes, k.bytes);
        c.storedDropped++;
        c.inClient.erase(k.id);
        AppPublishResult gone;
        gone.outcome = AppPublishOutcome::Refused;
        gone.reasonCode = MQ_REASON_UNSPECIFIED_ERROR;
        c.settle(k.id, gone);
    }
}

static void stopCounting(AppConnections::EdgeNode& e, const std::vector<ConnectionOutbox::Kept>& lost) {
    for (const ConnectionOutbox::Kept& k : lost) {
        e.history -= std::min<uint64_t>(e.history, 1);
        e.historyBytes -= std::min<uint64_t>(e.historyBytes, k.bytes);
        e.historyLost++;
    }
    sayLost(e, LOST_UNREADABLE, lost.size());
}

// How many it lost since last said, and so far, while it goes on.
static void sayLostSoFar(AppConnections::EdgeNode& e, Clock::time_point now) {
    if (!e.lossSaid.due(now)) return;
    diagnostics::warning("connections", "sparkplug edge node \"%s\": %llu more of the values it kept lost since last said "
                         "(%llu lost so far; %llu values, %llu bytes kept)\n", e.spec.id.c_str(),
                         (unsigned long long)e.lossSaid.unsaid, (unsigned long long)e.droppedSince,
                         (unsigned long long)e.history, (unsigned long long)e.historyBytes);
    e.lossSaid.said(now);
}

static void sayLost(AppConnections::EdgeNode& e, uint8_t why, uint64_t n) {
    if (n == 0) return;
    e.droppedSince += n;
    e.dropping = true;
    const Clock::time_point now = Clock::now();
    if ((e.droppingWhy & why) != 0) {
        if (e.lossSaid.add(n, now)) sayLostSoFar(e, now);
        return;
    }
    e.droppingWhy |= why;
    e.lossSaid.said(now);                       // this line says them
    const char* what =
        why == LOST_FULL  ? "what it keeps is full (history_max or history_max_bytes): its oldest values are dropped from now on" :
        why == LOST_AGE   ? "values it kept passed history_max_age_ms and are dropped" :
        why == LOST_UNREADABLE ? "values it kept would not read back (cut short by a kill or a power cut) and are dropped" :
                            "values it kept of a metric its declaration no longer has, or now gives another datatype, are dropped";
    diagnostics::warning("connections", "sparkplug edge node \"%s\": %s (%llu lost so far; %llu values, %llu bytes kept)\n",
                         e.spec.id.c_str(), what, (unsigned long long)e.droppedSince, (unsigned long long)e.history,
                         (unsigned long long)e.historyBytes);
}

// --- Sparkplug hosts ------------------------------------------------------------

namespace {

// Whether a host's connection is up: on a Kafka link with a state connection,
// that one too, with the host's online STATE published on it.
bool hostConnected(const std::map<std::string, std::unique_ptr<AppConnections::Connection>>& connections,
                   const std::string& id) {
    auto at = connections.find(id);
    if (at == connections.end() || !at->second->client.isConnected()) return false;
    const AppConnectionSpec& spec = at->second->spec;
    if (!spec.kafka || spec.link.stateConnection.empty()) return true;
    auto state = connections.find(spec.link.stateConnection);
    return state != connections.end() && state->second->client.isConnected() && state->second->stateBorn;
}

AppSparkplugHostInfo hostInfoOf(const AppSparkplugHostSpec& spec, const AppConnections::Host* host,
                                bool connected) {
    AppSparkplugHostInfo info;
    info.spec = spec;
    if (host == nullptr) return info;
    info.online = connected && host->heard();
    info.nodes = host->library->nodeCount();
    info.decodeFailures = host->library->decodeFailures();
    info.rebirthsRequested = host->rebirths;
    info.nodesRefused = host->library->nodesRefused();
    info.metricsRefused = host->library->metricsRefused();
    info.nodesForgotten = host->library->nodesForgotten();
    return info;
}

} // namespace

std::string sparkplugIdRefusal(const char* what, const std::string& id) {
    const std::string refusal = std::string(what) + " \"" + id + "\" is not a Sparkplug id: ";
    if (id.size() + 1 > MQ_SP_MAX_ID) {
        return refusal + "it is " + std::to_string(id.size()) + " bytes, and one here is at most " +
               std::to_string(MQ_SP_MAX_ID - 1);
    }
    if (id.find('\0') != std::string::npos) return refusal + "it has a NUL";
    const char* problem = mq_sparkplugIdProblem(id.c_str());
    return problem == nullptr ? "" : refusal + "it " + problem;
}

// The same host on the same connection answering for other groups (or with
// other limits): its session goes on. To or from every group it starts again.
bool AppConnections::sameSessionOf(const AppSparkplugHostSpec& was, const AppSparkplugHostSpec& now) {
    return was.connection == now.connection && was.hostId == now.hostId && !was.groups.empty() && !now.groups.empty();
}

// A running host takes its new groups and limits as they are: a group gone is
// unsubscribed and its nodes no longer followed (when each was last asked to
// birth is kept, so a group that comes back is not asked again sooner than
// the limit), a group new is subscribed and its nodes asked as their messages
// come - no STATE, no rebirth of the groups it keeps.
void AppConnections::regroupHost(Host& h, const AppSparkplugHostSpec& spec) {
    for (const std::string& g : h.spec.groups) {
        if (std::find(spec.groups.begin(), spec.groups.end(), g) != spec.groups.end()) continue;
        h.library->unwatch(g.c_str());
        const std::string prefix = g + "/";
        for (auto it = h.seen->begin(); it != h.seen->end();) {
            it = it->compare(0, prefix.size(), prefix) == 0 ? h.seen->erase(it) : std::next(it);
        }
        h.seenChanged = true;
        for (auto it = h.births.begin(); it != h.births.end();) {
            it = it->first.compare(0, prefix.size(), prefix) == 0 ? h.births.erase(it) : std::next(it);
        }
        for (auto it = h.gapsSeen.begin(); it != h.gapsSeen.end();) {
            it = it->first.compare(0, prefix.size(), prefix) == 0 ? h.gapsSeen.erase(it) : std::next(it);
        }
    }
    for (const std::string& g : spec.groups) {
        if (std::find(h.spec.groups.begin(), h.spec.groups.end(), g) == h.spec.groups.end()) h.library->watchAlso(g.c_str());
    }
    h.library->reorderTimeout(spec.reorderTimeoutMs);
    h.spec = spec;
}

bool AppConnections::putHost(const AppSparkplugHostSpec& spec, AppSparkplugHostInfo* info, std::string& error) {
    if (spec.id.empty() || spec.connection.empty()) {
        error = "a host needs an id and the connection it runs on";
        return false;
    }
    error = sparkplugIdRefusal("host_id", spec.hostId);
    for (const std::string& g : spec.groups) {
        if (error.empty()) error = sparkplugIdRefusal("group", g);
    }
    if (!error.empty()) return false;
    bool ok = true;
    call([&] {
        auto on = _connections.find(spec.connection);
        if (on != _connections.end() && on->second->spec.reconnectWhenAsked) {
            error = whenAskedRefusal(on->second->spec, "host");
            ok = false;
            return;
        }
        for (const auto& one : _hosts) {
            if (one.first != spec.id && one.second.connection == spec.connection) {
                error = "the connection \"" + spec.connection + "\" has a host already: \"" + one.first + "\"";
                ok = false;
                return;
            }
        }
        for (const auto& one : _edgeNodes) {
            if (one.second.connection == spec.connection) {
                error = "the connection \"" + spec.connection + "\" has an edge node on it: one Will each";
                ok = false;
                return;
            }
        }
        if (!stateUser(spec.connection).empty()) {
            error = "the connection \"" + spec.connection + "\" carries the STATE of \"" + stateUser(spec.connection) +
                    "\": one Will each";
            ok = false;
            return;
        }
        auto had = _hosts.find(spec.id);
        const std::string before = had == _hosts.end() ? std::string() : had->second.connection;
        const bool regroup = had != _hosts.end() && sameSessionOf(had->second, spec);
        _hosts[spec.id] = spec;
        saveHosts();
        auto running = _connections.find(spec.connection);
        if (regroup && running != _connections.end() && running->second->host) {
            regroupHost(*running->second->host, spec);
        } else {
        // Started again where it runs: its STATE born anew, its sessions followed afresh.
        for (const std::string& id : {before, spec.connection}) {
            auto at = _connections.find(id);
            if (at == _connections.end()) continue;
            Connection& c = *at->second;
            if (c.host) {
                c.host->library->disconnect();
                c.host.reset();
            }
            startHost(c);
        }
        }
        auto at = _connections.find(spec.connection);
        if (info) {
            const bool up = hostConnected(_connections, spec.connection);
            *info = hostInfoOf(spec, at != _connections.end() ? at->second->host.get() : nullptr, up);
        }
    });
    return ok;
}

bool AppConnections::getHost(const std::string& id, AppSparkplugHostInfo& info) const {
    bool found = false;
    call([&] {
        auto spec = _hosts.find(id);
        if (spec == _hosts.end()) return;
        auto at = _connections.find(spec->second.connection);
        const bool up = hostConnected(_connections, spec->second.connection);
        info = hostInfoOf(spec->second, at != _connections.end() ? at->second->host.get() : nullptr, up);
        found = true;
    });
    return found;
}

std::vector<AppSparkplugHostInfo> AppConnections::hosts() const {
    std::vector<AppSparkplugHostInfo> out;
    call([&] {
        for (const auto& spec : _hosts) {
            auto at = _connections.find(spec.second.connection);
            const bool up = hostConnected(_connections, spec.second.connection);
            out.push_back(hostInfoOf(spec.second, at != _connections.end() ? at->second->host.get() : nullptr, up));
        }
    });
    return out;
}

bool AppConnections::removeHost(const std::string& id) {
    bool found = false;
    call([&] {
        auto spec = _hosts.find(id);
        if (spec == _hosts.end()) return;
        auto at = _connections.find(spec->second.connection);
        if (at != _connections.end() && at->second->host) {
            Connection& c = *at->second;
            c.host->library->disconnect();
            for (int pass = 0; pass < 20 && c.client.isConnected(); pass++) {
                c.client.poll();
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            c.host.reset();
        }
        _hosts.erase(spec);
        _hostNodes.erase(id);
        saveHosts();
        found = true;
    });
    return found;
}

bool AppConnections::nodes(const std::string& host, const std::string& group, const std::string& node,
                           std::vector<AppSparkplugNodeInfo>& out, std::string& error) const {
    bool found = false;
    call([&] {
        auto spec = _hosts.find(host);
        if (spec == _hosts.end()) return;
        found = true;
        auto at = _connections.find(spec->second.connection);
        if (at == _connections.end() || !at->second->host) return;
        const MqttSparkplugHost& library = *at->second->host->library;
        for (size_t i = 0; i < library.nodeCount(); i++) {
            const MqttSparkplugTrackedNode* n = library.nodeAt(i);
            if (n == nullptr || (!group.empty() && n->group != group) || (!node.empty() && n->node != node)) continue;
            AppSparkplugNodeInfo info;
            info.group = n->group;
            info.node = n->node;
            info.online = n->online;
            info.hasBdSeq = n->hasBdSeq;
            info.bdSeq = n->bdSeq;
            info.hasSeq = n->hasSeq;
            info.lastSeq = n->lastSeq;
            info.messages = n->messages;
            info.gaps = n->gaps;
            info.rebirthsRequested = n->rebirthsRequested;
            info.offlineAt = n->offlineAt;
            for (size_t m = 0; m < n->metricCount; m++) {
                const MqttSparkplugTrackedMetric& tracked = n->metrics[m];
                AppSparkplugMetricInfo metric;
                metric.name = tracked.name;
                metric.device = tracked.device;
                metric.alias = tracked.alias;
                // Per metric: a birth may alias some and not others (the TCK's edge node does), and a write
                // to one without must go by name.
                metric.hasAlias = tracked.hasAlias;
                metric.stale = tracked.stale;
                metric.staleAt = tracked.staleAt;
                metric.datatype = (uint32_t)tracked.type;
                metric.at = tracked.at;
                metric.quality = tracked.quality;
                metric.hasQuality = tracked.hasQuality;
                const MqttSparkplugValue& v = tracked.value;
                if (tracked.hasValue && !v.isNull) {
                    switch (v.type) {
                    case MqttSparkplugDataType::Int8: case MqttSparkplugDataType::Int16:
                    case MqttSparkplugDataType::Int32: case MqttSparkplugDataType::Int64:
                        metric.kind = AppSparkplugMetricInfo::Signed;
                        metric.i = v.as.signedValue;
                        break;
                    case MqttSparkplugDataType::UInt8: case MqttSparkplugDataType::UInt16:
                    case MqttSparkplugDataType::UInt32: case MqttSparkplugDataType::UInt64:
                    case MqttSparkplugDataType::DateTime:
                        metric.kind = AppSparkplugMetricInfo::Unsigned;
                        metric.u = v.as.unsignedValue;
                        break;
                    case MqttSparkplugDataType::Float: case MqttSparkplugDataType::Double:
                        metric.kind = AppSparkplugMetricInfo::Real;
                        metric.d = v.asNumber();
                        break;
                    case MqttSparkplugDataType::Boolean:
                        metric.kind = AppSparkplugMetricInfo::Boolean;
                        metric.b = v.as.boolean;
                        break;
                    default:
                        if (!v.isSpan()) break;
                        metric.kind = AppSparkplugMetricInfo::Span;
                        if (v.as.bytes.length > 0) {
                            metric.bytes.assign((const char*)v.as.bytes.data, v.as.bytes.length);
                        }
                        break;
                    }
                }
                info.metrics.push_back(metric);
            }
            // By their births: a device may have no metric.
            for (size_t d = 0; d < n->deviceCount; d++) {
                info.devices.push_back(n->devices[d].id);
                if (n->online && n->devices[d].online) info.devicesOnline.push_back(n->devices[d].id);
            }
            auto births = at->second->host->births.find(Host::keyOf(n->group.c_str(), n->node.c_str()));
            if (births != at->second->host->births.end()) {
                for (const auto& one : births->second) info.births.push_back(one);
            }
            out.push_back(std::move(info));
        }
    });
    if (!found) error = "no host \"" + host + "\"";
    return found;
}

bool AppConnections::rebirth(const std::string& host, const std::string& group, const std::string& node,
                             const std::string& device, std::string& error) {
    bool sent = false;
    error = sparkplugIdRefusal("group", group);
    if (error.empty()) error = sparkplugIdRefusal("node", node);
    if (error.empty() && !device.empty()) error = sparkplugIdRefusal("device", device);
    if (!error.empty()) return false;
    call([&] {
        auto spec = _hosts.find(host);
        if (spec == _hosts.end()) {
            error = "no host \"" + host + "\"";
            return;
        }
        auto at = _connections.find(spec->second.connection);
        if (at == _connections.end() || !at->second->host || !at->second->client.isConnected()) {
            error = "the host's connection is not up";
            return;
        }
        Host& h = *at->second->host;
        if (device.empty()) {
            sent = h.ask(group.c_str(), node.c_str(), true);
        } else {
            MqttSparkplugValue yes;
            yes.type = MqttSparkplugDataType::Boolean;
            yes.as.boolean = true;
            sent = h.library->commandDevice(group.c_str(), node.c_str(), device.c_str(), "Device Control/Rebirth", yes);
        }
        if (!sent) error = "it could not be sent";
    });
    return sent;
}

bool AppConnections::hostConnection(const std::string& host, std::string& connection) const {
    bool found = false;
    call([&] {
        auto spec = _hosts.find(host);
        if (spec == _hosts.end()) return;
        connection = spec->second.connection;
        found = true;
    });
    return found;
}

// --- Sparkplug edge nodes -------------------------------------------------------

namespace {

// `withDeclarations` false: a watcher's, without metrics and templates.
AppSparkplugEdgeNodeInfo edgeInfoOf(const AppSparkplugEdgeNodeSpec& spec, const AppConnections::EdgeNode* e,
                                    const ConnectionOutbox::Totals& kept, bool withDeclarations = true) {
    AppSparkplugEdgeNodeInfo info;
    if (withDeclarations) {
        info.spec = spec;
    } else {
        info.spec.id = spec.id;
        info.spec.connection = spec.connection;
        info.spec.group = spec.group;
        info.spec.node = spec.node;
        info.spec.primaryHostId = spec.primaryHostId;
        info.spec.rebirthOnHostOnline = spec.rebirthOnHostOnline;
        info.spec.devices = spec.devices;
        info.spec.liveOnlyDevices = spec.liveOnlyDevices;
        info.spec.historyMax = spec.historyMax;
        info.spec.historyMaxBytes = spec.historyMaxBytes;
        info.spec.historyMaxAgeMs = spec.historyMaxAgeMs;
        info.spec.historyRate = spec.historyRate;
    }
    info.history = kept.messages;
    info.historyBytes = kept.bytes;
    if (e == nullptr) return info;
    const MqttSparkplugNode& node = *e->library;
    info.born = node.isBorn();
    info.bdSeq = node.birthDeathSequence();
    info.primaryHostOnline = node.primaryHostOnline();
    info.births = node.birthCount();
    info.historyLost = e->historyLost;
    info.historyDropping = e->dropping;
    info.replayLost = node.replayLost();
    info.tooLargeForServer = node.tooLargeForServer();
    info.replayHeld = node.replayHeld();
    info.replaySize = node.replayDepth();
    info.replayWritten = e->replayWritten;
    info.valuesSent = e->valuesSent;
    info.valuesKept = e->valuesKept;
    info.commandsUnclaimed = e->commandsUnclaimed;
    info.busyRefused = e->busyRefused;
    info.setValuesWait = AppLatency::of(e->callWait);
    info.setValuesRun = AppLatency::of(e->callRun);
    for (const std::string& d : spec.devices) {
        if (node.deviceIsOnline(d.c_str())) info.devicesOnline.push_back(d);
    }
    return info;
}

// WHAT AN EDGE NODE KEEPS: a running one counts it as it goes (what its
// limits look at); only one not running is counted in the file. Counted
// there for every look, it was a scan of everything kept - a million rows on
// the manager's thread for each GetEdgeNode - and with a gateway's link down
// every other call waited behind it.
ConnectionOutbox::Totals keptBy(ConnectionOutbox& outbox, const std::string& id,
                                const AppConnections::EdgeNode* e = nullptr) {
    ConnectionOutbox::Totals all;
    if (e != nullptr) {
        all.messages = e->history;
        all.bytes = e->historyBytes;
        return all;
    }
    for (const std::string& key : {"sparkplug-node:" + id, "sparkplug-node-first:" + id}) {
        const ConnectionOutbox::Totals one = outbox.totals(key);
        all.messages += one.messages;
        all.bytes += one.bytes;
    }
    return all;
}

// What a spec says that needs no state: ids, datatypes, devices, definitions.
// `only`: one device's declarations changed (PutDevice) - its block is
// checked, and the templates; the rest were checked when they were put.
bool checkEdgeSpec(const AppSparkplugEdgeNodeSpec& spec, std::string& error, const std::string* only = nullptr) {
    if (spec.id.empty() || spec.connection.empty()) {
        error = "an edge node needs an id and the connection it runs on";
        return false;
    }
    error = sparkplugIdRefusal("group", spec.group);
    if (error.empty()) error = sparkplugIdRefusal("node", spec.node);
    if (!error.empty()) return false;
    std::set<std::string> devices;
    for (const std::string& d : spec.devices) {
        if (only == nullptr || d == *only) {
            error = sparkplugIdRefusal("device", d);
            if (!error.empty()) return false;
        }
        if (!devices.insert(d).second) {
            error = "device \"" + d + "\" is named twice";
            return false;
        }
    }
    for (const std::string& d : spec.liveOnlyDevices) {
        if (!devices.count(d)) {
            error = "live-only device \"" + d + "\" is not in devices";
            return false;
        }
    }
    std::set<std::string> templates;
    for (const AppSparkplugTemplateDefinition& t : spec.templates) {
        bool isDefinition = false;
        const uint8_t* ref = nullptr;
        size_t refLength = 0;
        if (t.name.empty() || !templates.insert(t.name).second) {
            error = "template \"" + t.name + "\": each definition needs a name of its own";
            return false;
        }
        if (!mq_sparkplugTemplateHeader((const uint8_t*)t.encoded.data(), t.encoded.size(), isDefinition, ref,
                                        refLength) ||
            !isDefinition || ref != nullptr) {
            error = "template \"" + t.name + "\": a definition has no template_ref";
            return false;
        }
    }
    std::set<std::pair<std::string, std::string>> names;
    auto check = [&](const AppSparkplugMetricDeclaration& m) {
        if (!mq_sparkplugDataTypeSupported((MqttSparkplugDataType)m.datatype)) {
            error = "metric \"" + m.name + "\": a metric cannot be " +
                    std::string(mq_sparkplugDataTypeName((MqttSparkplugDataType)m.datatype));
            return false;
        }
        if (m.device.empty() && templates.count(m.name)) {
            error = "metric \"" + m.name + "\": a template definition has that name (both are NBIRTH metrics)";
            return false;
        }
        if (!m.device.empty() && !devices.count(m.device)) {
            error = "metric \"" + m.name + "\": its device \"" + m.device + "\" is not in devices";
            return false;
        }
        if (m.name.empty() || !names.insert(std::make_pair(m.device, m.name)).second) {
            error = "metric \"" + m.name + "\"" + (m.device.empty() ? "" : " of device \"" + m.device + "\"") +
                    ": declared once, with a name";
            return false;
        }
        return true;
    };
    if (only == nullptr) {
        for (const AppSparkplugMetricDeclaration& m : spec.metrics) {
            if (!check(m)) return false;
        }
        return true;
    }
    // The device's own, and the node's (a template it brings may take one of their names).
    for (const AppSparkplugMetricDeclaration& m : declarationsOf(spec, *only)) {
        if (!check(m)) return false;
    }
    static const std::string theNode;
    if (!only->empty()) {
        for (const AppSparkplugMetricDeclaration& m : declarationsOf(spec, theNode)) {
            if (!check(m)) return false;
        }
    }
    return true;
}

// Born anew for these: they are its session's.
bool sameSession(const AppSparkplugEdgeNodeSpec& a, const AppSparkplugEdgeNodeSpec& b) {
    return a.connection == b.connection && a.group == b.group && a.node == b.node &&
           a.primaryHostId == b.primaryHostId && a.rebirthOnHostOnline == b.rebirthOnHostOnline;
}

// The current values of one device's metrics (-1: the node's own), by name,
// to be given back once it is declared again. Of one never given, since when.
struct Held {
    MqttSparkplugValue value;
    std::string text;
    uint64_t at = 0;
    int32_t quality = MQ_SP_QUALITY_GOOD;
    bool given = false;
    bool transient = false;
};

std::map<std::string, Held> holdValues(const AppConnections::EdgeNode& e, int device) {
    std::map<std::string, Held> held;
    const MqttSparkplugNode& node = *e.library;
    for (size_t i = 0; i < node.pointCount(); i++) {
        const MqttSparkplugPoint* p = node.pointAt(i);
        if (p->device != device) continue;
        Held h;
        h.value = node.valueAt(i);
        if (h.value.isSpan() && !h.value.isNull) h.text.assign((const char*)h.value.as.bytes.data, h.value.as.bytes.length);
        h.at = node.valueTimeAt(i);
        h.quality = node.qualityOf(i);
        h.given = e.given[i] != 0;
        h.transient = node.isTransientAt(i);
        held[p->name] = h;
    }
    return held;
}

// The server's tables by index, closed up as the library's are about to be
// for the metrics of `device` (the library's number; -1 the node's own).
void dropIndices(AppConnections::EdgeNode& e, int device) {
    const MqttSparkplugNode& node = *e.library;
    size_t kept = 0;
    for (size_t i = 0; i < node.pointCount(); i++) {
        if (node.pointAt(i)->device == device) continue;
        if (kept != i) {
            e.values[kept] = std::move(e.values[i]);
            e.given[kept] = e.given[i];
            e.first[kept] = e.first[i];
        }
        kept++;
    }
    e.values.resize(kept);
    e.given.resize(kept);
    e.first.resize(kept);
}

} // namespace

// The declarations of an edge node changed in the session it has. A device's
// changed: its DDEATH and a DBIRTH with what it is now. The node's own (or its
// Template definitions, which only the NBIRTH carries): a rebirth - NBIRTH and
// every DBIRTH, the same bdSeq - as a host's Rebirth asks. Aliases are new for
// every metric declared again: the node's one counter goes on. Values carry
// over for a metric declared again with the same name and datatype; what was
// kept for one removed or given another datatype is dropped, counted lost,
// when its turn comes.
void AppConnections::redeclare(Connection& c, const AppSparkplugEdgeNodeSpec& next) {
    EdgeNode& e = *c.edge;
    e.commandNames.reset();             // its names change: the next command's table is new
    MqttSparkplugNode& node = *e.library;
    const AppSparkplugEdgeNodeSpec was = e.spec;
    const bool rebirth = !sameDeclarations(was, next, "") || !sameTemplates(was, next);
    const uint64_t since = (uint64_t)utcNowMs();
    auto declare = [&](const std::string& device, const std::map<std::string, Held>& held) {
        for (const AppSparkplugMetricDeclaration& m : declarationsOf(next, device)) declareMetric(node, m, since);
        e.sized();
        for (const AppSparkplugMetricDeclaration& m : declarationsOf(next, device)) {
            const int at = node.indexOf(e.device(device), m.name.c_str());
            auto h = held.find(m.name);
            if (at < 0 || h == held.end() || node.pointAt((size_t)at)->type != h->second.value.type) continue;
            if (h->second.given) {
                e.setCurrent((size_t)at, h->second.value, h->second.text, h->second.at, h->second.quality,
                             h->second.transient);
            } else {
                node.setTimedAt((size_t)at, h->second.value, h->second.at);
            }
        }
    };
    // Devices gone: their DDEATH, and their metrics with them.
    for (const std::string& d : was.devices) {
        if (std::find(next.devices.begin(), next.devices.end(), d) != next.devices.end()) continue;
        e.devicesOff.erase(d);
        const int index = node.deviceIndexOf(d.c_str());
        if (index < 0) continue;
        dropIndices(e, index);
        node.removeDevice(d.c_str());
    }
    if (rebirth) {
        const std::map<std::string, Held> held = holdValues(e, -1);
        dropIndices(e, -1);
        node.removeMetrics(nullptr);
        node.removeTemplates();
        for (const AppSparkplugTemplateDefinition& t : next.templates) {
            node.declareTemplate(t.name.c_str(), (const uint8_t*)t.encoded.data(), t.encoded.size());
        }
        declare("", held);
    }
    std::vector<std::string> added;
    for (const std::string& d : next.devices) {
        const int index = node.deviceIndexOf(d.c_str());
        const bool existed = index >= 0;
        if (existed && sameDeclarations(was, next, d)) continue;
        std::map<std::string, Held> held;
        if (existed) {
            // A rebirth births it again anyway; otherwise its death says the old declaration is over.
            if (!rebirth) node.deviceOffline(d.c_str());
            held = holdValues(e, index);
            dropIndices(e, index);
            node.removeMetrics(d.c_str());
        } else {
            node.addDevice(d.c_str());
        }
        declare(d, held);
        if (!e.devicesOff.count(d) && (!existed || !rebirth)) added.push_back(d);
    }
    // What needs no birth: deadbands, and which history goes first - of the
    // blocks that changed (one unchanged is the very block it was).
    std::vector<std::string> blocks(1, std::string());
    blocks.insert(blocks.end(), next.devices.begin(), next.devices.end());
    for (const std::string& d : blocks) {
        if (was.metrics.shares(next.metrics, d) && !rebirth) continue;
        for (const AppSparkplugMetricDeclaration& m : declarationsOf(next, d)) {
            const int at = node.indexOf(e.device(m.device), m.name.c_str());
            if (at < 0) continue;
            node.deadbandAt((size_t)at, m.deadband, m.deadbandPercent);
            e.first[(size_t)at] = m.historyFirst ? 1 : 0;
        }
    }
    e.spec = next;
    e.valuesChanged = true;
    if (rebirth && node.isBorn()) node.rebirth();
    for (const std::string& d : added) node.deviceOnline(d.c_str());
}

bool AppConnections::applyEdgeNode(const AppSparkplugEdgeNodeSpec& spec, std::string& error) {
    auto on = _connections.find(spec.connection);
    if (on != _connections.end() && on->second->spec.reconnectWhenAsked) {
        error = whenAskedRefusal(on->second->spec, "edge node");
        return false;
    }
    for (const auto& one : _hosts) {
        if (one.second.connection == spec.connection) {
            error = "the connection \"" + spec.connection + "\" has a host on it: one Will each";
            return false;
        }
    }
    if (!stateUser(spec.connection).empty()) {
        error = "the connection \"" + spec.connection + "\" carries the STATE of \"" + stateUser(spec.connection) +
                "\": one Will each";
        return false;
    }
    for (const auto& one : _edgeNodes) {
        if (one.first != spec.id && one.second.connection == spec.connection) {
            error = "the connection \"" + spec.connection + "\" has an edge node already: \"" + one.first + "\"";
            return false;
        }
    }
    auto had = _edgeNodes.find(spec.id);
    const std::string before = had == _edgeNodes.end() ? std::string() : had->second.connection;
    _edgeNodes[spec.id] = spec;
    saveHostsSoon();
    // The application's own declaration: what the node held for a device or
    // metric it did not know is sent now, or, still unknown, really undeclared.
    _declaredHere.insert(spec.id);
    if (on != _connections.end() && on->second->edge && on->second->edge->spec.id == spec.id) {
        on->second->edge->held = false;
    }
    // Running, in the session it keeps: its declarations changed there.
    if (on != _connections.end() && on->second->edge && on->second->edge->spec.id == spec.id &&
        sameSession(on->second->edge->spec, spec)) {
        redeclare(*on->second, spec);
        announceEdge(*on->second->edge, true);
        return true;
    }
    // Born anew where it runs: a new session, a new bdSeq, its births from this declaration.
    for (const std::string& id : {before, spec.connection}) {
        auto at = _connections.find(id);
        if (at == _connections.end()) continue;
        Connection& c = *at->second;
        if (c.edge) {
            settleReplay(c);                  // what is not proven, the new one sends
            c.edge->library->disconnect();
            saveEdgeState(*c.edge, true);     // the new one moves on from its bdSeq
            writeJournal(*c.edge);
            c.edge.reset();
        }
        startEdgeNode(c);
    }
    auto at = _connections.find(spec.connection);
    if (at != _connections.end() && at->second->edge) announceEdge(*at->second->edge, true);
    return true;
}

bool AppConnections::putEdgeNode(const AppSparkplugEdgeNodeSpec& spec, AppSparkplugEdgeNodeInfo* info,
                                 std::string& error) {
    if (!checkEdgeSpec(spec, error)) return false;
    bool ok = true;
    call([&] {
        ok = applyEdgeNode(spec, error);
        if (!ok || !info) return;
        auto at = _connections.find(spec.connection);
        const EdgeNode* running = at != _connections.end() ? at->second->edge.get() : nullptr;
        *info = edgeInfoOf(spec, running, keptBy(_outbox, spec.id, running));
    });
    return ok;
}

bool AppConnections::putDevice(const std::string& id, const std::string& device,
                               const std::vector<AppSparkplugMetricDeclaration>& metrics,
                               const std::vector<AppSparkplugTemplateDefinition>& templates, bool liveOnly,
                               bool& online, bool& notFound, std::string& error) {
    bool ok = false;
    notFound = false;
    online = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        if (spec == _edgeNodes.end()) {
            notFound = true;
            error = "no edge node \"" + id + "\"";
            return;
        }
        // ITS OWN BLOCK, and nothing else: the rest of the node is shared with
        // what it was, unchecked and unchanged (checkEdgeSpec looked at it).
        AppSparkplugEdgeNodeSpec next = spec->second;
        if (std::find(next.devices.begin(), next.devices.end(), device) == next.devices.end()) {
            next.devices.push_back(device);
        }
        next.metrics.replace(device, metrics);
        // Said on every call: without it, an ordinary device again.
        if (liveOnly) next.liveOnlyDevices.insert(device);
        else next.liveOnlyDevices.erase(device);
        for (const AppSparkplugTemplateDefinition& t : templates) {
            auto same = std::find_if(next.templates.begin(), next.templates.end(),
                                     [&](const AppSparkplugTemplateDefinition& d) { return d.name == t.name; });
            if (same == next.templates.end()) next.templates.push_back(t);
            else *same = t;
        }
        if (!checkEdgeSpec(next, error, &device) || !applyEdgeNode(next, error)) return;
        auto at = _connections.find(next.connection);
        online = at != _connections.end() && at->second->edge && at->second->edge->library->deviceIsOnline(device.c_str());
        ok = true;
    });
    return ok;
}

bool AppConnections::removeDevice(const std::string& id, const std::string& device, bool& notFound,
                                  std::string& error) {
    bool ok = false;
    notFound = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        if (spec == _edgeNodes.end() ||
            std::find(spec->second.devices.begin(), spec->second.devices.end(), device) == spec->second.devices.end()) {
            notFound = true;
            error = spec == _edgeNodes.end() ? "no edge node \"" + id + "\"" : "no device \"" + device + "\" on it";
            return;
        }
        AppSparkplugEdgeNodeSpec next = spec->second;
        next.devices.erase(std::remove(next.devices.begin(), next.devices.end(), device), next.devices.end());
        next.liveOnlyDevices.erase(device);
        next.metrics.erase(device);
        ok = applyEdgeNode(next, error);
    });
    return ok;
}

bool AppConnections::getEdgeNode(const std::string& id, AppSparkplugEdgeNodeInfo& info) const {
    bool found = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        if (spec == _edgeNodes.end()) return;
        auto at = _connections.find(spec->second.connection);
        const EdgeNode* running = at != _connections.end() ? at->second->edge.get() : nullptr;
        info = edgeInfoOf(spec->second, running, keptBy(const_cast<ConnectionOutbox&>(_outbox), id, running));
        found = true;
    });
    return found;
}

std::vector<AppSparkplugEdgeNodeInfo> AppConnections::edgeNodes() const {
    std::vector<AppSparkplugEdgeNodeInfo> out;
    call([&] {
        for (const auto& spec : _edgeNodes) {
            auto at = _connections.find(spec.second.connection);
            const EdgeNode* running = at != _connections.end() ? at->second->edge.get() : nullptr;
            out.push_back(edgeInfoOf(spec.second, running,
                                     keptBy(const_cast<ConnectionOutbox&>(_outbox), spec.first, running)));
        }
    });
    return out;
}

bool AppConnections::removeEdgeNode(const std::string& id) {
    bool found = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        if (spec == _edgeNodes.end()) return;
        auto at = _connections.find(spec->second.connection);
        if (at != _connections.end() && at->second->edge) {
            Connection& c = *at->second;
            c.edge->library->disconnect();
            for (int pass = 0; pass < 20 && c.client.isConnected(); pass++) {
                c.client.poll();
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            c.edge.reset();
        }
        _outbox.dropAll("sparkplug-node:" + id);
        _outbox.dropAll("sparkplug-node-first:" + id);
        _outbox.replayDropAll(id);
        if (!_directory.empty()) std::remove((_directory + "/" + edgeStateName(id)).c_str());
        _edgeNodes.erase(spec);
        _declaredHere.erase(id);
        saveHosts();
        found = true;
        AppSparkplugEdgeNodeInfo gone;
        gone.spec.id = id;
        gone.deleted = true;
        announceEdgeInfo(gone);
    });
    return found;
}

bool AppConnections::datatypesOf(const std::string& id, const std::string& device, const std::vector<std::string>& names,
                                 std::vector<uint32_t>& datatypes) const {
    datatypes.assign(names.size(), 0);
    bool found = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        if (spec == _edgeNodes.end()) return;
        found = true;
        auto at = _connections.find(spec->second.connection);
        const EdgeNode* e = at != _connections.end() ? at->second->edge.get() : nullptr;
        if (e != nullptr) {
            // Running: its own index, by name.
            const MqttSparkplugNode& node = *e->library;
            for (size_t i = 0; i < names.size(); i++) {
                const int index = node.indexOf(e->device(device), names[i].c_str());
                if (index >= 0) datatypes[i] = (uint32_t)node.pointAt((size_t)index)->type;
            }
            return;
        }
        std::unordered_map<std::string, size_t> wanted;
        for (size_t i = 0; i < names.size(); i++) wanted.emplace(names[i], i);
        for (const AppSparkplugMetricDeclaration& d : spec->second.metrics) {
            if (d.device != device) continue;
            auto w = wanted.find(d.name);
            if (w != wanted.end()) datatypes[w->second] = d.datatype;
        }
    });
    return found;
}

bool AppConnections::setValues(const std::string& id, const std::string& device, std::vector<AppSparkplugSet>& values,
                               uint32_t& sent, uint32_t& kept, std::vector<std::string>& unknown,
                               std::vector<std::string>& refused, std::string& error, bool* busy) {
    sent = kept = 0;
    if (busy) *busy = false;
    // OVER ITS MEMORY GUARD: nothing more taken until it is under again.
    if (busy && _overloaded && _overloaded()) {
        *busy = true;
        if (_overloadRefused) _overloadRefused(values.size());
        error = "the server is over its memory guard (memory-limit-percent): send again later";
        return false;
    }
    bool found = false;
    const Clock::time_point asked = Clock::now();
    call([&] {
        const Clock::time_point began = Clock::now();
        auto spec = _edgeNodes.find(id);
        if (spec == _edgeNodes.end()) {
            error = "no edge node \"" + id + "\"";
            return;
        }
        found = true;
        auto at = _connections.find(spec->second.connection);
        EdgeNode* e = at != _connections.end() ? at->second->edge.get() : nullptr;
        if (e == nullptr) {
            error = "its connection \"" + spec->second.connection + "\" does not exist";
            found = false;
            return;
        }
        MqttSparkplugNode& node = *e->library;
        // What it keeps, and what it drops for room, in one commit.
        ConnectionOutbox::Batch batch(_outbox);
        // ITS LINK BEHIND: what it sent waits for its proof past half of
        // write-after-ms - a WAN slower than what is set, or dead and not
        // noticed yet. More would pile up in memory, then go to the disk:
        // the caller is told to send again later instead.
        if (busy && node.isBorn()) {
            // The older of what waits for its proof and the proof on its way: a
            // full window keeps only young entries however far behind the link is.
            const mq_time_t waited = std::max(node.replayOldestMs(), node.replayProbeWaitingMs());
            // And its client's queue without room for these (a data message
            // of 500 values is some 16 kB, as a rough upper bound per value):
            // what did not fit used to be kept as history - on the disk.
            const size_t messages = values.size() / 500 + 2;
            const MqttClient& client = at->second->client;
            const bool full = client.queueRoom() < messages || client.queueRoomBytes() < values.size() * 32 + 4096;
            if (full || waited > (mq_time_t)std::max<long long>(1000, _journalAfterMs / 2)) {
                *busy = true;
                found = false;
                e->busyRefused++;
                error = full ? std::string("its link is behind - its client's queue is full: send again later")
                             : "its link is behind - what it sent " + std::to_string(waited) +
                                   " ms ago is not proven delivered yet: send again later";
                return;
            }
        }
        struct Timed {
            EdgeNode& e;
            Clock::time_point asked, began;
            uint32_t &sent, &kept;
            ~Timed() {
                const Clock::time_point done = Clock::now();
                e.timed((uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(began - asked).count(),
                        (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(done - began).count());
                e.valuesSent += sent;
                e.valuesKept += kept;
            }
        } timed{*e, asked, began, sent, kept};
        // Born: sent now, live, even while what it kept is still going out as
        // history - that is filed at its own times, and never overwrites the
        // live picture, so the newest value must go as live data or the host
        // shows the older one until it next changes. (It waited behind the
        // history, and was kept as history itself.) A dead link the node has
        // not noticed yet is the replay window's (startEdgeNode).
        const bool born = node.isBorn();

        // Kept, to go as history once it is born: every value while it is not,
        // and one that could not go live now (the replay window first, the link's
        // queue full) while it is.
        // A live-only device's are not: neither sent nor kept, never on the
        // disk, never counted lost - promised to no one. Nor is a transient
        // value, which is not to be stored.
        const bool liveOnly = !device.empty() && e->spec.liveOnlyDevices.count(device) != 0;
        auto keep = [&](const AppSparkplugSet& set, size_t index, int32_t quality) {
            if (e->spec.historyMax == 0 || liveOnly || set.transient) return;
            const AppMessage message = keptValue(device, set, quality);
            makeRoom(*e, message.topic.size() + message.payload.size());
            uint64_t ignored = 0;
            if (_outbox.push(e->first[index] ? e->firstKey() : e->key(), message, ignored)) {
                // Something to send, perhaps: looked at again - unless its
                // device's history already waits for it.
                if (!e->waiting[e->first[index] ? 0 : 1].count(device)) e->held = false;
                e->history++;
                e->historyBytes += message.topic.size() + message.payload.size();
                kept++;
            }
        };

        // EVERY VALUE GIVEN, IN ORDER. Several of one metric - a second of a
        // fast tag, gathered into one call - each go as their own entry with
        // their own timestamp, in one DDATA (or NDATA) where they fit: only the
        // last of each used to go, as the metric's current value, and the reply
        // counted the rest as sent. Each is held to the deadband, and to "the
        // same value again is not news", against the one before it.
        std::vector<MqttSparkplugRecord> live;
        std::vector<const AppSparkplugSet*> liveSets;
        live.reserve(values.size());
        liveSets.reserve(values.size());
        // Each metric given: the last of it (what its current value becomes),
        // and its newest entry among `live` - looked up, not searched for: a
        // call of thousands went through every one before it, per value.
        struct Given {
            const AppSparkplugSet* last;
            size_t live;   // its newest in `live`; SIZE_MAX: none
        };
        std::unordered_map<size_t, Given> last;
        last.reserve(values.size());
        for (AppSparkplugSet& set : values) {
            const int index = node.indexOf(e->device(device), set.name.c_str());
            if (index < 0) {
                unknown.push_back(set.name);
                continue;
            }
            const MqttSparkplugPoint* point = node.pointAt((size_t)index);
            set.value.type = point->type;
            if (set.value.isSpan() && !set.value.isNull) {
                set.value.as.bytes.data = (const uint8_t*)set.text.data();
                set.value.as.bytes.length = (uint32_t)set.text.size();
            }
            // An instance of a definition this node publishes, and no other
            // ([tck-id-payloads-template-instance-ref]) - checked here, so
            // one is never kept as history it could not send.
            if (set.value.type == MqttSparkplugDataType::Template && !set.value.isNull) {
                const std::string ref = templateRefOf(set.value);
                const bool known = std::any_of(e->spec.templates.begin(), e->spec.templates.end(),
                                               [&](const AppSparkplugTemplateDefinition& t) { return t.name == ref; });
                if (!known) {
                    refused.push_back(set.name + ": its template_ref \"" + ref +
                                      "\" is not one of this edge node's templates");
                    continue;
                }
            }
            if (set.timestamp == 0) set.timestamp = (uint64_t)utcNowMs();
            const size_t at = (size_t)index;
            if (born) {
                MqttSparkplugRecord record;
                record.index = at;
                record.value = set.value;           // a text's span is set.text, alive for the call
                record.timestamp = set.timestamp;
                record.isTransient = set.transient;
                Given& given = last.emplace(at, Given{&set, SIZE_MAX}).first->second;
                given.last = &set;
                const MqttSparkplugRecord* previous = given.live != SIZE_MAX ? &live[given.live] : nullptr;
                // Its quality moves with it, or stays what it was.
                record.quality = set.hasQuality ? set.quality
                                                : previous ? previous->quality : node.qualityOf(at);
                // Not news: neither sent nor kept as history (it used to be kept).
                if (!node.isNewsAfter(at, record.value, record.quality, previous, record.isTransient)) continue;
                given.live = live.size();
                live.push_back(record);
                liveSets.push_back(&set);
                continue;
            }
            // Not born: its current value all the same - the NBIRTH carries the
            // newest, as current, where it carried the one from before the outage
            // and the newer ones only as history (which a host files and does not
            // show) - and kept, every one, to go as history once it is born.
            e->setCurrent(at, set.value, set.text, set.timestamp, set.hasQuality ? set.quality : node.qualityOf(at),
                          set.transient);
            keep(set, at, node.qualityOf(at));
        }
        if (!born) return;

        // In as few messages as they fit: a payload grows to its records, and
        // a run longer than this is a second message rather than one past what
        // a host was told it may receive.
        const size_t perMessage = 500;
        size_t from = 0;
        while (from < live.size()) {
            const size_t n = std::min(live.size() - from, perMessage);
            if (!node.publishRecords(&live[from], n, false)) break;
            sent += (uint32_t)n;
            from += n;
        }
        for (; from < live.size(); from++) keep(*liveSets[from], live[from].index, live[from].quality);

        // Each metric's current value - what the next birth carries - is the
        // last one given, whether it went or a deadband held it.
        for (const auto& given : last) {
            const AppSparkplugSet& set = *given.second.last;
            e->setCurrent(given.first, set.value, set.text, set.timestamp,
                          set.hasQuality ? set.quality : node.qualityOf(given.first), set.transient);
        }
        if (!last.empty()) node.publishChanged();
        // What went live and is not proven within write-after-ms goes to the
        // disk then (serviceEdgeNode): a power cut loses at most that much.
        writeJournal(*e, false);
    });
    return found;
}

bool AppConnections::deviceState(const std::string& id, const std::string& device, bool online, std::string& error) {
    bool done = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        auto at = spec == _edgeNodes.end() ? _connections.end() : _connections.find(spec->second.connection);
        if (at == _connections.end() || !at->second->edge) {
            error = "no edge node \"" + id + "\" running";
            return;
        }
        EdgeNode& e = *at->second->edge;
        MqttSparkplugNode& node = *e.library;
        done = online ? node.deviceOnline(device.c_str()) : node.deviceOffline(device.c_str());
        if (!done) {
            error = "no device \"" + device + "\" on it";
            return;
        }
        if (online) e.devicesOff.erase(device);
        else e.devicesOff.insert(device);
        if (online) e.held = false;          // what it held for this device: looked at again
    });
    return done;
}

bool AppConnections::tuneEdgeNode(const std::string& id, const EdgeTuning& t, AppSparkplugEdgeNodeInfo* info,
                                  std::string& error) {
    bool ok = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        if (spec == _edgeNodes.end()) {
            error = "no edge node \"" + id + "\"";
            return;
        }
        AppSparkplugEdgeNodeSpec& s = spec->second;
        if (t.hasHistoryRate) s.historyRate = t.historyRate;
        if (t.hasHistoryMax) s.historyMax = t.historyMax;
        if (t.hasHistoryMaxBytes) s.historyMaxBytes = t.historyMaxBytes;
        if (t.hasHistoryMaxAgeMs) s.historyMaxAgeMs = t.historyMaxAgeMs;
        if (t.hasReplayWindow) s.replayWindow = t.replayWindow;
        auto at = _connections.find(s.connection);
        EdgeNode* e = at != _connections.end() && at->second->edge && at->second->edge->spec.id == id
                          ? at->second->edge.get()
                          : nullptr;
        if (e != nullptr) {
            EdgeNode& running = *e;
            running.spec.historyRate = s.historyRate;
            running.spec.historyMax = s.historyMax;
            running.spec.historyMaxBytes = s.historyMaxBytes;
            running.spec.historyMaxAgeMs = s.historyMaxAgeMs;
            running.spec.replayWindow = s.replayWindow;
            if (t.hasReplayWindow) {
                running.library->replayGrowTo(s.replayWindow ? (size_t)s.replayWindow : _replayWindowMax);
            }
            expireHistory(running);                 // a lower limit: the oldest go now
            if (_edgeWatched) announceEdge(running, true);
        }
        saveHosts();                                // its own declaration's settings: small, and only if changed
        ok = true;
        if (info) *info = edgeInfoOf(s, e, keptBy(_outbox, id, e));
    });
    return ok;
}

bool AppConnections::rebirthEdgeNode(const std::string& id, std::string& error) {
    bool done = false;
    call([&] {
        auto spec = _edgeNodes.find(id);
        auto at = spec == _edgeNodes.end() ? _connections.end() : _connections.find(spec->second.connection);
        if (at == _connections.end() || !at->second->edge) {
            error = "no edge node \"" + id + "\" running";
            return;
        }
        // Born again now; or, between sessions (a connection put again, a
        // link down), by the next session's own birth, which carries what is
        // declared now; or, its birth not yet sendable (a primary host's STATE
        // awaited, no room to queue it), by the node as soon as it is. Asked
        // at any of those moments it is the same answer: a birth with the
        // aliases it declares now is coming. A gateway's application that
        // restarted and asked as its connection came back up was refused.
        at->second->edge->library->rebirth();
        done = true;
    });
    return done;
}

// --- Watching edge nodes --------------------------------------------------------

uint64_t AppConnections::watchEdgeNodes(const std::vector<std::string>& ids,
                                        std::function<void(const AppSparkplugEdgeNodeInfo&)> changed) {
    uint64_t id;
    {
        std::lock_guard<std::mutex> guard(_lock);
        id = _nextWatcher++;
        _edgeWatchers[id] = EdgeWatcher{ids, changed};
        _edgeWatched = true;
    }
    // Each one's state now, from the manager's thread - unless it was let go first.
    post([this, id, ids, changed] {
        {
            std::lock_guard<std::mutex> guard(_lock);
            if (!_edgeWatchers.count(id)) return;
        }
        for (const auto& spec : _edgeNodes) {
            if (!ids.empty() && std::find(ids.begin(), ids.end(), spec.first) == ids.end()) continue;
            auto at = _connections.find(spec.second.connection);
            const EdgeNode* running = at != _connections.end() ? at->second->edge.get() : nullptr;
            changed(edgeInfoOf(spec.second, running, keptBy(_outbox, spec.first, running), false));
        }
    });
    return id;
}

void AppConnections::unwatchEdgeNodes(uint64_t watcher) {
    {
        std::lock_guard<std::mutex> guard(_lock);
        _edgeWatchers.erase(watcher);
        _edgeWatched = !_edgeWatchers.empty();
    }
    // As unwatch(): a call under way on the manager's thread finishes first.
    if (std::this_thread::get_id() != _thread.get_id()) call([] {});
}

// Told when what it is changes - born, its host, its births, its devices,
// dropping - at once, and when only its history's counts do, at most once a
// second.
void AppConnections::announceEdge(EdgeNode& e, bool now) {
    if (!_edgeWatched) return;
    const MqttSparkplugNode& node = *e.library;
    std::string state;
    state += node.isBorn() ? 'B' : 'b';
    state += node.primaryHostOnline() ? 'H' : 'h';
    state += e.dropping ? 'D' : 'd';
    state += std::to_string(node.birthCount()) + "/" + std::to_string(node.birthDeathSequence());
    for (const std::string& d : e.spec.devices) {
        if (node.deviceIsOnline(d.c_str())) state += "\n" + d;
    }
    const uint64_t counts = e.history * 1000003u + e.historyLost;
    const Clock::time_point at = Clock::now();
    if (!now && state == e.announced &&
        (counts == e.announcedCounts || at - e.announcedAt < std::chrono::seconds(1))) {
        return;
    }
    e.announced = state;
    e.announcedCounts = counts;
    e.announcedAt = at;
    ConnectionOutbox::Totals kept;
    kept.messages = e.history;
    kept.bytes = e.historyBytes;
    announceEdgeInfo(edgeInfoOf(e.spec, &e, kept, false));
}

void AppConnections::announceEdgeInfo(const AppSparkplugEdgeNodeInfo& info) {
    std::vector<std::function<void(const AppSparkplugEdgeNodeInfo&)>> tell;
    {
        std::lock_guard<std::mutex> guard(_lock);
        for (auto& w : _edgeWatchers) {
            if (w.second.ids.empty() ||
                std::find(w.second.ids.begin(), w.second.ids.end(), info.spec.id) != w.second.ids.end()) {
                tell.push_back(w.second.changed);
            }
        }
    }
    for (auto& one : tell) one(info);
}

void AppConnections::saveHostsSoon() {
    if (_hostsPending) return;                  // a burst of them: written once, at the first one's time
    _hostsPending = true;
    // write-after-ms under either sync setting, as the node's live values:
    // what a burst of changes costs is one write of the whole file.
    _hostsDueAt = Clock::now() + std::chrono::milliseconds(_journalAfterMs);
}

void AppConnections::saveHosts() {
    _hostsPending = false;
    if (_directory.empty()) return;
    std::string text = "[";
    bool first = true;
    for (const auto& one : _hosts) {
        const AppSparkplugHostSpec& h = one.second;
        json::Object o;
        o.add("id", h.id).add("connection", h.connection).add("hostId", h.hostId);
        o.raw("groups", json::array(h.groups));
        o.add("rebirthOnGap", h.rebirthOnGap).add("reorderTimeoutMs", (long long)h.reorderTimeoutMs);
        o.add("rebirthMinIntervalMs", (long long)h.rebirthMinIntervalMs);
        o.add("metricLimit", (long long)h.metricLimit);
        const auto seen = _hostNodes.find(h.id);
        if (seen != _hostNodes.end() && !seen->second.empty()) {
            o.raw("nodes", json::array(std::vector<std::string>(seen->second.begin(), seen->second.end())));
        }
        text += (first ? "\n" : ",\n") + o.str();
        first = false;
    }
    {
        const size_t hash = std::hash<std::string>()(text);
        if (hash != _hostsSaved && writePrivate(_directory + "/sparkplug-hosts.json", text + "\n]\n")) _hostsSaved = hash;
    }
    text = "[";
    first = true;
    for (const auto& one : _edgeNodes) {
        const AppSparkplugEdgeNodeSpec& n = one.second;
        json::Object o;
        o.add("id", n.id).add("connection", n.connection).add("group", n.group).add("node", n.node);
        o.add("primaryHostId", n.primaryHostId).add("historyMax", (long long)n.historyMax);
        o.add("historyMaxBytes", (long long)n.historyMaxBytes).add("historyMaxAgeMs", (long long)n.historyMaxAgeMs);
        o.add("historyRate", (long long)n.historyRate);
        if (n.replayWindow) o.add("replayWindow", (long long)n.replayWindow);
        if (n.rebirthOnHostOnline) o.add("rebirthOnHostOnline", true);
        // A live-only device is not saved, nor its metrics: a screen's section
        // put and deleted many times an hour rewrote the whole file each time,
        // on a gateway's flash, and after a restart the application puts it
        // again if it still wants it.
        std::vector<std::string> devices;
        for (const std::string& d : n.devices) {
            if (!n.liveOnlyDevices.count(d)) devices.push_back(d);
        }
        o.raw("devices", json::array(devices));
        std::string metrics = "[";
        bool firstMetric = true;
        for (const AppSparkplugMetricDeclaration& m : n.metrics) {
            if (!m.device.empty() && n.liveOnlyDevices.count(m.device)) continue;
            json::Object d;
            d.add("name", m.name).add("device", m.device).add("datatype", (long long)m.datatype);
            d.add("writable", m.writable).add("units", m.units).add("hasRange", m.hasRange);
            d.add("low", std::to_string(m.low)).add("high", std::to_string(m.high));
            d.add("deadband", std::to_string(m.deadband)).add("deadbandPercent", std::to_string(m.deadbandPercent));
            if (!m.properties.empty()) d.add("properties", hexOf(m.properties));
            if (m.historyFirst) d.add("historyFirst", true);
            metrics += (firstMetric ? "" : ",") + d.str();
            firstMetric = false;
        }
        o.raw("metrics", metrics + "]");
        std::string defs = "[";
        for (size_t i = 0; i < n.templates.size(); i++) {
            json::Object d;
            d.add("name", n.templates[i].name).add("encoded", hexOf(n.templates[i].encoded));
            defs += (i ? "," : "") + d.str();
        }
        o.raw("templates", defs + "]");
        text += (first ? "\n" : ",\n") + o.str();
        first = false;
    }
    // The same again - an application putting its node as it reconnects,
    // after a restart too (loadHosts) - is not written.
    const size_t hash = std::hash<std::string>()(text);
    if (hash != _nodesSaved && writePrivate(_directory + "/sparkplug-nodes.json", text + "\n]\n")) _nodesSaved = hash;
}

// The hash saveHosts() gives the text it wrote to `file`: the same text
// again is not written after a restart either.
static size_t savedHashOf(const std::string& file) {
    static const std::string end = "\n]\n";
    if (file.size() < end.size() || file.compare(file.size() - end.size(), end.size(), end) != 0) return 0;
    return std::hash<std::string>()(file.substr(0, file.size() - end.size()));
}

bool AppConnections::loadHosts(std::string& error) {
    std::ifstream nodesIn(_directory + "/sparkplug-nodes.json");
    if (nodesIn) {
        std::stringstream text;
        text << nodesIn.rdbuf();
        json::Value all;
        if (!json::parse(text.str(), all)) {
            error = _directory + "/sparkplug-nodes.json: not JSON";
            return false;
        }
        _nodesSaved = savedHashOf(text.str());
        for (const json::Value& v : all.items) {
            AppSparkplugEdgeNodeSpec n;
            n.id = v.str("id");
            n.connection = v.str("connection");
            n.group = v.str("group");
            n.node = v.str("node");
            n.primaryHostId = v.str("primaryHostId");
            n.historyMax = (uint64_t)v.integer("historyMax", 100000);
            n.historyMaxBytes = (uint64_t)v.integer("historyMaxBytes", 0);
            n.historyMaxAgeMs = (uint64_t)v.integer("historyMaxAgeMs", 0);
            n.historyRate = (uint32_t)v.integer("historyRate", 1000);
            n.replayWindow = (uint32_t)v.integer("replayWindow", 0);
            n.rebirthOnHostOnline = v.flag("rebirthOnHostOnline", false);
            v.strings("devices", n.devices);
            for (const json::Value& d : v["metrics"].items) {
                AppSparkplugMetricDeclaration m;
                m.name = d.str("name");
                m.device = d.str("device");
                m.datatype = (uint32_t)d.integer("datatype");
                m.writable = d.flag("writable");
                m.units = d.str("units");
                m.hasRange = d.flag("hasRange");
                m.low = std::atof(d.str("low").c_str());
                m.high = std::atof(d.str("high").c_str());
                m.deadband = std::atof(d.str("deadband").c_str());
                m.deadbandPercent = std::atof(d.str("deadbandPercent").c_str());
                m.properties = bytesOfHex(d.str("properties"));
                m.historyFirst = d.flag("historyFirst");
                n.metrics.push_back(m);
            }
            for (const json::Value& d : v["templates"].items) {
                AppSparkplugTemplateDefinition t;
                t.name = d.str("name");
                t.encoded = bytesOfHex(d.str("encoded"));
                n.templates.push_back(t);
            }
            if (!n.id.empty()) _edgeNodes[n.id] = n;
        }
    }
    std::ifstream in(_directory + "/sparkplug-hosts.json");
    if (!in) return true;
    std::stringstream text;
    text << in.rdbuf();
    json::Value all;
    if (!json::parse(text.str(), all)) {
        error = _directory + "/sparkplug-hosts.json: not JSON";
        return false;
    }
    _hostsSaved = savedHashOf(text.str());
    for (const json::Value& v : all.items) {
        AppSparkplugHostSpec h;
        h.id = v.str("id");
        h.connection = v.str("connection");
        h.hostId = v.str("hostId");
        v.strings("groups", h.groups);
        // A state directory an earlier release wrote: its one group.
        if (h.groups.empty() && !v.str("group").empty()) h.groups.push_back(v.str("group"));
        h.rebirthOnGap = v.has("rebirthOnGap") ? v.flag("rebirthOnGap") : true;
        h.reorderTimeoutMs = (uint32_t)v.integer("reorderTimeoutMs", 2000);
        h.rebirthMinIntervalMs = (uint32_t)v.integer("rebirthMinIntervalMs", 60000);
        h.metricLimit = (uint32_t)v.integer("metricLimit", 1048576);
        if (h.id.empty()) continue;
        std::vector<std::string> seen;
        v.strings("nodes", seen);
        for (const std::string& node : seen) {
            if (node.find('/') != std::string::npos) _hostNodes[h.id].insert(node);
        }
        _hosts[h.id] = h;
    }
    return true;
}

void AppConnections::groupsChanged(const std::string& connection) {
    post([this, connection] {
        auto at = _connections.find(connection);
        if (at != _connections.end()) at->second->filtersChanged = true;
    });
}

// --- Kept ---------------------------------------------------------------------

void AppConnections::save() {
    if (_directory.empty()) return;
    std::vector<std::string> all;
    for (const auto& one : _connections) all.push_back(toJson(one.second->spec));
    std::string text = "[";
    for (size_t i = 0; i < all.size(); i++) text += (i ? ",\n" : "\n") + all[i];
    text += "\n]\n";
    writePrivate(_directory + "/connections.json", text);
}

bool AppConnections::load(std::string& error) {
    std::ifstream in(_directory + "/connections.json", std::ios::binary);
    if (!in) return true;          // nothing kept yet
    std::ostringstream text;
    text << in.rdbuf();
    json::Value all;
    if (!json::parse(text.str(), all) || all.type != json::Value::Array) {
        error = _directory + "/connections.json is not a list of connections";
        return false;
    }
    for (const json::Value& one : all.items) {
        AppConnectionSpec spec;
        if (!fromJson(one, spec)) continue;
        if (!idIsName(spec.id)) {
            diagnostics::warning("connections", "connections.json: \"%s\" is not a connection id any more (letters, digits and "
                                 ". _ - : @) - not opened; Put it again under another\n", spec.id.c_str());
            continue;
        }
        std::unique_ptr<Connection> c(new Connection());
        c->spec = spec;
        open(*c);
        _connections[spec.id] = std::move(c);
    }
    return true;
}
