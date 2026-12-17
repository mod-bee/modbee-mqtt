// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

// modbee-mqtt serve - the multi-core broker as a daemon.
//
// One MqttBroker per core behind one port (server/ShardedBroker.h). Options
// are flags for now; a YAML file arrives with the Kafka pipe.

#include "Args.h"
#include "Common.h"

#include <csignal>
#include <cstdlib>
#include <cstdio>
#include <cstring>

#if defined(MODBEE_HAVE_SERVER)

#include "ShardedBroker.h"
#include "ServerConfig.h"
#include "MetricsEndpoint.h"
#include "RetainedKeeper.h"
#include "ShardAccounts.h"
#include "AuthGate.h"
#include "TlsSettings.h"
#include "BrokerEvents.h"
#include "SparkplugAware.h"
#include "SessionKeeper.h"
#include "DiagnosticsLog.h"
#include "ServerOs.h"
#include "MemoryGuard.h"

#if defined(__GLIBC__)
#include <malloc.h>
#endif
#if defined(MODBEE_HAVE_APP_API)
#include "Authority.h"
#include "ApiServer.h"
#include "AppHub.h"
#include "AppConnections.h"
#include "AppAdmin.h"
#endif
#include "KafkaControl.h"
#if defined(MODBEE_HAVE_KAFKA)
#include "KafkaPipe.h"
#if defined(MODBEE_HAVE_APP_API)
#include "KafkaLinks.h"
#endif
#include "KafkaRetained.h"
#endif

#include <memory>

#include <fstream>
#include <sstream>
#include <chrono>
#include <random>
#include <thread>
#include "transport/MqttSocketSupport.h"   // gethostname, Winsock on Windows

namespace {

// serve --listener name=gateway,port=8885,cert=FILE,key=FILE,client-ca=FILE,client-cert=required,max=1000 - the
// keys of a broker.listeners entry, shortened where the flag would be long.
bool parseListenerFlag(const std::string& spec, NamedListenerSection& out, std::string& why) {
    out = NamedListenerSection();
    size_t at = 0;
    while (at <= spec.size()) {
        size_t comma = spec.find(',', at);
        if (comma == std::string::npos) comma = spec.size();
        const std::string part = spec.substr(at, comma - at);
        at = comma + 1;
        if (part.empty()) continue;
        const size_t equals = part.find('=');
        if (equals == std::string::npos) {
            why = "\"" + part + "\" is not key=value";
            return false;
        }
        const std::string key = part.substr(0, equals), value = part.substr(equals + 1);
        const auto number = [&](long long lo, long long hi, long long& into) {
            char* end = nullptr;
            const long long parsed = std::strtoll(value.c_str(), &end, 10);
            if (value.empty() || end == nullptr || *end != '\0' || parsed < lo || parsed > hi) {
                why = key + " is " + std::to_string(lo) + " to " + std::to_string(hi) + ", not \"" + value + "\"";
                return false;
            }
            into = parsed;
            return true;
        };
        long long n = 0;
        if (key == "name") out.name = value;
        else if (key == "port") {
            if (!number(0, 65535, n)) return false;
            out.port = (uint16_t)n;
        } else if (key == "cert") out.certificateFile = value;
        else if (key == "key") out.keyFile = value;
        else if (key == "client-ca") out.clientCaFile = value;
        else if (key == "client-cert" || key == "client-certificates") {
            if (value != "required" && value != "optional") {
                why = "client-cert is required or optional, not \"" + value + "\"";
                return false;
            }
            out.clientCertificates = value;
        } else if (key == "max" || key == "max-connections") {
            if (!number(1, 100000000, out.maxConnections)) return false;
        } else {
            why = "no key \"" + key + "\" (name, port, cert, key, client-ca, client-cert, max)";
            return false;
        }
    }
    if (out.name.empty()) {
        why = "name= is required";
        return false;
    }
    return true;
}

const std::vector<ArgSpec>& serveSpecs() {
    static const std::vector<ArgSpec> specs = {
        {"config", 'C', true, "modbee.yaml to run (flags given as well override it)"},
        {"data", 0, true, "keep everything in this folder - logins and settings (auth.db), sessions, the diagnostics log, and retained messages with --retained-store file; how `modbee-mqtt service` runs it"},
        {"address", 'a', true, "address to listen on (default 0.0.0.0)"},
        {"port", 'p', true, "port (default 1883)"},
        {"no-plain", 0, false, "no plain-TCP listener (TLS only)"},
        {"tls-port", 0, true, "also listen for TLS on this port (8883 by convention)"},
        {"cert", 0, true, "the broker's certificate, PEM file (with --tls-port)"},
        {"key", 0, true, "the broker's private key, PEM file (with --tls-port)"},
        {"client-ca", 0, true, "require client certificates signed by this CA, PEM file (mutual TLS)"},
        {"client-certificates", 0, true, "with --client-ca: required (default) or optional"},
        {"shards", 's', true, "brokers, one per CPU (default: one per CPU this process may use - a container's CPU limit counts)"},
        {"memory", 0, true, "the memory this server may use: bytes (512MB, 2GB) or a percent of what it detects (25%); every auto default is sized from it (default: all it detects)"},
        {"max-connections", 'c', true, "connections, whole server (default auto: from the memory and the open-files limit)"},
        {"max-connecting", 0, true, "connections taken but not yet answered at once - TLS, CONNECT, an authority's answer; the rest wait (default auto: 256 a CPU)"},
        {"max-refusing", 0, true, "connections told the server is full (0x89) at once, while it is full (default auto: 32 a CPU)"},
        {"refuse-timeout-ms", 0, true, "milliseconds a connection arriving while the server is full has to send its CONNECT and be told so (default 2000)"},
        {"listen-backlog", 0, true, "connections the kernel holds for each listener until the server takes them; past it the kernel drops them (default auto: every connection the server may hold, cut to the kernel's net.core.somaxconn)"},
        {"max-connect-rate", 0, true, "a fixed cap on new connections a second as well, whole server; the rest wait (default 0: none, paced by load)"},
        {"receive-maximum", 0, true, "QoS 1/2 publishes a client may have unacknowledged (default 1024)"},
        {"topic-alias-maximum", 0, true, "topic aliases a client may use, 0 none (default 64, at most 256)"},
        {"max-sessions", 0, true, "sessions, whole server (default = connections)"},
        {"listener", 0, true, "a named TLS listener with its own client CA and cap, apart from the others (repeatable): "
                              "name=NAME,port=N,cert=FILE,key=FILE[,client-ca=FILE][,client-cert=required|optional][,max=N]"},
        {"max-listener-connections", 0, true, "room kept for every named listener together, whole server (default auto: a tenth of max-connections, at least 100)"},
        {"max-packet", 0, true, "largest packet accepted, bytes (default 16777216)"},
        {"queue", 0, true, "messages held per session (default 1000)"},
        {"queue-bytes", 0, true, "bytes held per session (default 16777216, 0 no cap)"},
        {"queue-bytes-total", 0, true, "bytes held in every session together, whole server (default -1: a quarter of the memory it may use; 0 no cap)"},
        {"subscriptions", 0, true, "subscriptions per session (default 1024)"},
        {"internal-queue", 0, true, "messages held for the server's own connections to itself, each (default 1000000)"},
        {"internal-queue-bytes", 0, true, "bytes held for each of them (default -1: a quarter of the memory it may use, at least 16 MB)"},
        {"mailbox", 0, true, "messages a shard may hold for the others at once (default 262144)"},
        {"batch-us", 0, true, "woken from idle, a shard waits this long (us) so a pass takes several messages (default 200; 0: lowest latency, most CPU)"},
        {"memory-limit-percent", 0, true, "past this percent of the memory it may use, take nothing new in until 10 points under (default 85, 0 off)"},
        {"memory-guard-ms", 0, true, "how long the memory stays past the guard (or under it again) before it acts (default 1000)"},
        {"memory-guard-steady-ms", 0, true, "held this long with the memory not growing, the guard lets go (default 60000, 0 never)"},
        {"memory-guard-regrow-percent", 0, true, "after letting go of held memory, it takes hold again this many points higher (default 5)"},
        {"overload-exempt-login", 0, true, "a login still let in while the guard holds, beside admins (repeat for more)"},
        {"max-retained", 0, true, "retained topics kept, whole server (default auto: a sixteenth of the memory)"},
        {"max-session-expiry", 0, true, "the longest a disconnected session is kept, seconds (default 3600)"},
        {"connect-timeout", 0, true, "seconds a connection has to send its CONNECT, TLS included (default 10)"},
        {"max-sessions-per-login", 0, true, "sessions one login may hold, per shard (default 0: no limit)"},
        {"min-key-length", 0, true, "the shortest site key a person may type (default 16)"},
        {"api-memory-mb", 0, true, "memory the Application API's calls in progress may hold, MiB (default auto: a quarter of the memory, at least 32; 0 no cap)"},
        {"group-memory-mb", 0, true, "what every consumer group holds together, MiB; past it a group is full (default auto: an eighth of the memory; 0 no cap)"},
        {"group-disk-mb", 0, true, "what consumer groups past their memory share keep on disk together, MiB; past it a group drops its oldest (default auto: a tenth of the free space where sessions are kept, at most 4096; 0 nothing on disk)"},
        {"consume-opens", 0, true, "Consume streams opened a second, the whole server's (default auto: 100 a CPU; 0 no limit)"},
        {"consume-opens-per-client", 0, true, "Consume streams one client address may open a second (default auto: a fifth of consume-opens, at least 10)"},
        {"large-calls", 0, true, "Sparkplug calls carrying an edge node's declarations (PutEdgeNode, GetEdgeNode, ListEdgeNodes, PutDevice, ListNodes) run at once; past it RESOURCE_EXHAUSTED with retry-after-ms (default auto: one a CPU, at least 2; 0 no limit)"},
        {"group-queue", 0, true, "messages a consumer group holds (default auto: an eighth of the memory, 3 kB each)"},
        {"api-batch-us", 0, true, "a Consume stream waits this long (us) for more deliveries before it writes (default 1000; 0: at once)"},
        {"write-after-ms", 0, true, "a group's message or an edge node's value is written once unconfirmed this long (default 5000; sync full: at once)"},
        {"write-batch-ms", 0, true, "the consumer groups' file written at most once in this many ms, the changes meanwhile together (default 1000; sync full: 0, each at once)"},
        {"write-behind-mb", 0, true, "group messages waiting for the disk past which groups take no more, MB (default auto: an eighth of the memory)"},
        {"outbox-memory-mb", 0, true, "what store and forward and edge nodes' history hold in memory before the disk, MB (default auto: a sixteenth of the memory)"},
        {"retained-save-after-ms", 0, true, "--retained-store file: the topics changed, written this long after a change and at a clean stop (default 60000; 600000 is 10 minutes, 1800000 is 30)"},
        {"username", 0, true, "require this MQTT user name of every client (with --password)"},
        {"password", 0, true, "the password for --username"},
        {"retained-store", 0, true, "where retained messages are kept as well: memory (default), file, kafka"},
        {"retained-file", 0, true, "the file for --retained-store file (default /var/lib/modbee/retained.db)"},
        {"sessions-store", 0, true, "where persistent sessions are kept as well: memory (default), file"},
        {"sessions-directory", 0, true, "the directory for --sessions-store file (default /var/lib/modbee/sessions)"},
        {"reserve-up-front", 0, false, "reserve every slot at start instead of on use"},
        {"pin", 0, false, "pin each shard's thread to a core"},
        {"status-every", 0, true, "seconds between status lines (default 5, 0 off)"},
        {"metrics-port", 0, true, "serve Prometheus /metrics on this port (9464 by convention)"},
        {"api", 0, true, "serve the Application API here: unix:<path> or tcp://host:port (repeat for both)"},
        {"api-token-file", 0, true, "a file holding the token every API call must carry"},
        {"authority", 0, false, "logins are decided by the application, over the API (Authority.Serve)"},
        {"authority-timeout-ms", 0, true, "how long a CONNECT waits for the application's answer (default 2000)"},
        {"events", 0, false, "publish client events on $modbee/events/... (and to API consumers)"},
        {"sparkplug-aware", 0, false, "keep every Sparkplug birth on $sparkplug/certificates/... (Sparkplug Aware)"},
        {"replay-window-max", 0, true, "live values an edge node's replay window grows to (default: a 64th of memory, 40 bytes each)"},
        {"offline-nodes-max", 0, true, "offline Sparkplug nodes a host remembers; past them the longest offline is let go (default: a 64th of memory, 16 kB each)"},
        {"set", 0, true, "any setting by its place in modbee.yaml: --set broker.max-keepalive=60 (repeatable)"},
        {"help", 0, false, "show this help"},
    };
    return specs;
}

// What a /metrics scrape renders: the server's counters, and the pipe's.
struct MetricsSources {
    ShardedBroker* server = nullptr;
    unsigned long long memoryBudget = 0;
#if defined(MODBEE_HAVE_KAFKA)
    KafkaPipe* pipe = nullptr;
#endif
#if defined(MODBEE_HAVE_APP_API)
    AppConnections* connections = nullptr;
    AppHub* hub = nullptr;
#endif
};

bool serverReady(void* context, std::string& why) {
    MetricsSources& sources = *static_cast<MetricsSources*>(context);
    if (sources.server->shardCount() == 0) { why = "the broker is not running"; return false; }
#if defined(MODBEE_HAVE_KAFKA)
    if (sources.pipe && !sources.pipe->status().kafkaReachable) { why = "Kafka cannot be reached"; return false; }
#endif
    return true;
}

// GET /health: the pipes' health (docs/kafka.md, "Health"); 503 while stalled.
bool serverHealth(void* context, std::string& body) {
    MetricsSources& sources = *static_cast<MetricsSources*>(context);
#if defined(MODBEE_HAVE_KAFKA)
    if (sources.pipe) return renderKafkaHealth(sources.pipe->status(), body);
#endif
    if (sources.server->shardCount() == 0) {
        body = "{\"verdict\":\"stalled\",\"reasons\":[\"the broker is not running\"],\"fromKafka\":[],\"toKafka\":[]}\n";
        return false;
    }
    body = "{\"verdict\":\"healthy\",\"reasons\":[],\"fromKafka\":[],\"toKafka\":[]}\n";
    return true;
}

#if defined(MODBEE_HAVE_APP_API)
// /v1/... on the metrics listener: the Application API's REST surface.
int restCall(void* context, const std::string& method, const std::string& target,
             const std::string& authorization, const std::string& body, std::string& response) {
    return static_cast<ApiServer*>(context)->rest(method, target, authorization, body, response);
}
#endif

// One family's HELP and TYPE.
void family(std::string& out, const char* name, const char* type, const char* help) {
    out += std::string("# HELP ") + name + " " + help + "\n# TYPE " + name + " " + type + "\n";
}

void sample(std::string& out, const char* name, unsigned long long value) {
    out += std::string(name) + " " + std::to_string(value) + "\n";
}

// THE MEMORY, AND THE GUARD: what Admin.Stats says, for a scrape - the
// server's resident memory against what it may use, its container's, whether
// the guard holds and how often it has, and what the sessions hold.
void renderMemoryMetrics(const MetricsSources& sources, std::string& out) {
    const ShardedBrokerStatus s = sources.server->status();
    family(out, "modbee_memory_resident_bytes", "gauge", "The server's resident memory.");
    sample(out, "modbee_memory_resident_bytes", server_os::residentBytes());
    family(out, "modbee_memory_budget_bytes", "gauge", "The memory it may use (broker.memory): the memory guard is a percent of it.");
    sample(out, "modbee_memory_budget_bytes", sources.memoryBudget);
    unsigned long long used = 0, limit = 0;
    if (server_os::containerMemory(used, limit) && limit != 0) {
        family(out, "modbee_container_memory_used_bytes", "gauge", "Its container's memory, every process in it (less the file cache).");
        sample(out, "modbee_container_memory_used_bytes", used);
        family(out, "modbee_container_memory_limit_bytes", "gauge", "Its container's memory limit.");
        sample(out, "modbee_container_memory_limit_bytes", limit);
    }
    family(out, "modbee_overloaded", "gauge", "1 while the memory guard holds: nothing new taken in.");
    sample(out, "modbee_overloaded", sources.server->overloaded() ? 1 : 0);
    family(out, "modbee_overload_episodes_total", "counter", "Times the memory guard has taken hold.");
    sample(out, "modbee_overload_episodes_total", sources.server->overloadEpisodes());
    family(out, "modbee_connections_counted", "gauge",
           "Connections counted against max-connections, every shard together (those being refused included).");
    sample(out, "modbee_connections_counted", sources.server->liveConnections());
    family(out, "modbee_overload_steady_releases_total", "counter",
           "Times the guard let go of memory held and not growing (memory-guard-steady-ms).");
    sample(out, "modbee_overload_steady_releases_total", sources.server->steadyReleases());
    family(out, "modbee_queued_messages", "gauge", "Messages held for sessions now, every session together.");
    sample(out, "modbee_queued_messages", s.total.queuedMessages);
    family(out, "modbee_queued_bytes", "gauge", "Bytes held for sessions now.");
    sample(out, "modbee_queued_bytes", s.total.queuedBytes);
}

#if defined(MODBEE_HAVE_APP_API)
// A label's value as the exposition format writes it.
std::string labelValue(const std::string& v) {
    std::string out;
    for (char c : v) {
        if (c == '\\' || c == '"') out += '\\';
        if (c == '\n') { out += "\\n"; continue; }
        out += c;
    }
    return out;
}

// The managed connections and the Sparkplug edge nodes on them, one series each.
void renderConnectionMetrics(AppConnections& connections, std::string& out) {
    const std::vector<AppConnectionInfo> links = connections.list();
    if (!links.empty()) {
        struct Series { const char* name; const char* type; const char* help; uint64_t (*of)(const AppConnectionInfo&); };
        static const Series series[] = {
            {"modbee_connection_up", "gauge", "1 while the managed connection is connected.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.state == AppConnectionState::Connected ? 1 : 0; }},
            {"modbee_connection_messages_in_total", "counter", "Messages it received.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.messagesIn; }},
            {"modbee_connection_messages_out_total", "counter", "Messages published on it.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.messagesOut; }},
            {"modbee_connection_bytes_in_total", "counter", "Bytes it received, every MQTT packet whole.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.bytesIn; }},
            {"modbee_connection_bytes_out_total", "counter", "Bytes it sent, every MQTT packet whole.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.bytesOut; }},
            {"modbee_connection_outbound_waiting", "gauge", "Messages queued in its client, not written yet.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.outboundWaiting; }},
            {"modbee_connection_outbound_unwritten_bytes", "gauge", "Bytes its socket has not taken yet.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.outboundUnwrittenBytes; }},
            {"modbee_connection_stored_messages", "gauge", "Messages held for the other broker (store and forward).",
             [](const AppConnectionInfo& c) -> uint64_t { return c.stored; }},
            {"modbee_connection_stored_bytes", "gauge", "Bytes held for the other broker.",
             [](const AppConnectionInfo& c) -> uint64_t { return c.storedBytes; }},
        };
        for (const Series& one : series) {
            family(out, one.name, one.type, one.help);
            for (const AppConnectionInfo& c : links) {
                out += std::string(one.name) + "{connection=\"" + labelValue(c.spec.id) + "\"} " +
                       std::to_string(one.of(c)) + "\n";
            }
        }
    }
    const std::vector<AppSparkplugEdgeNodeInfo> nodes = connections.edgeNodes();
    if (nodes.empty()) return;
    struct Series { const char* name; const char* type; const char* help; uint64_t (*of)(const AppSparkplugEdgeNodeInfo&); };
    static const Series series[] = {
        {"modbee_sparkplug_edge_node_born", "gauge", "1 while the edge node is born.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.born ? 1 : 0; }},
        {"modbee_sparkplug_edge_node_births_total", "counter", "Its births, NBIRTH and DBIRTH.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.births; }},
        {"modbee_sparkplug_edge_node_values_sent_total", "counter", "Values SetValues published.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.valuesSent; }},
        {"modbee_sparkplug_edge_node_values_kept_total", "counter", "Values SetValues kept, to go as history.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.valuesKept; }},
        {"modbee_sparkplug_edge_node_busy_refused_total", "counter", "SetValues calls refused while its link was behind.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.busyRefused; }},
        {"modbee_sparkplug_edge_node_history_values", "gauge", "Values kept now, waiting to go as history.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.history; }},
        {"modbee_sparkplug_edge_node_history_bytes", "gauge", "What the kept values take.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.historyBytes; }},
        {"modbee_sparkplug_edge_node_history_lost_total", "counter", "Kept values given up to a limit.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.historyLost; }},
        {"modbee_sparkplug_edge_node_replay_held", "gauge", "Live values held until proven delivered.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.replayHeld; }},
        {"modbee_sparkplug_edge_node_replay_lost_total", "counter", "Live values its replay window could not keep.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.replayLost; }},
        {"modbee_sparkplug_edge_node_set_values_wait_p99_microseconds", "gauge",
         "SetValues: the time a call waited to be run, 99th percentile of the recent ones.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.setValuesWait.p99; }},
        {"modbee_sparkplug_edge_node_set_values_run_p99_microseconds", "gauge",
         "SetValues: the time a call ran, 99th percentile of the recent ones.",
         [](const AppSparkplugEdgeNodeInfo& e) -> uint64_t { return e.setValuesRun.p99; }},
    };
    for (const Series& one : series) {
        family(out, one.name, one.type, one.help);
        for (const AppSparkplugEdgeNodeInfo& e : nodes) {
            out += std::string(one.name) + "{edge_node=\"" + labelValue(e.spec.id) + "\"} " + std::to_string(one.of(e)) +
                   "\n";
        }
    }
}
#endif

void renderMetrics(void* context, std::string& out) {
    MetricsSources& sources = *static_cast<MetricsSources*>(context);
    renderBrokerMetrics(sources.server->status(), out);
    renderMemoryMetrics(sources, out);
    unsigned long long listenDrops = 0;
    if (server_os::kernelListenDrops(listenDrops)) {
        family(out, "modbee_kernel_listen_drops_total", "counter",
               "Connections the kernel dropped before they were taken, a listen backlog full (every listener in "
               "this network namespace; listen-backlog, net.core.somaxconn).");
        sample(out, "modbee_kernel_listen_drops_total", listenDrops);
    }
#if defined(MODBEE_HAVE_APP_API)
    if (sources.connections) renderConnectionMetrics(*sources.connections, out);
    if (sources.hub) {
        const AppHubStatus h = sources.hub->status();
        family(out, "modbee_groups_held_bytes", "gauge", "What every consumer group holds together, in memory.");
        sample(out, "modbee_groups_held_bytes", h.heldBytes);
        family(out, "modbee_groups_held_limit_bytes", "gauge", "The cap on it (api.group-memory-mb); 0: none.");
        sample(out, "modbee_groups_held_limit_bytes", h.heldBytesLimit);
        family(out, "modbee_groups_full_by_bytes_total", "counter",
               "Messages a group refused or dropped because every group together held its cap.");
        sample(out, "modbee_groups_full_by_bytes_total", h.fullByBytes);
        family(out, "modbee_groups_refused_total", "counter", "Messages groups that refuse when full refused.");
        sample(out, "modbee_groups_refused_total", h.refused);
        family(out, "modbee_groups_dropped_total", "counter", "Messages groups that drop when full dropped.");
        sample(out, "modbee_groups_dropped_total", h.dropped);
        family(out, "modbee_groups_on_disk", "gauge", "Messages groups past their memory share keep on disk now.");
        sample(out, "modbee_groups_on_disk", h.onDisk);
        family(out, "modbee_groups_disk_bytes", "gauge", "What groups past their memory share keep on disk now, bytes.");
        sample(out, "modbee_groups_disk_bytes", h.diskBytes);
        family(out, "modbee_groups_disk_limit_bytes", "gauge", "The cap on it (api.group-disk-mb); 0: nothing on disk.");
        sample(out, "modbee_groups_disk_limit_bytes", h.diskBytesLimit);
        family(out, "modbee_groups_dropped_oldest_total", "counter",
               "Oldest messages groups dropped because their memory share and disk allowance were both full.");
        sample(out, "modbee_groups_dropped_oldest_total", h.droppedOldest);
    }
    family(out, "modbee_consume_opens_refused_total", "counter",
           "Consume streams refused at open for their rate (api.consume-opens, consume-opens-per-client).");
    sample(out, "modbee_consume_opens_refused_total", ApiServer::consumeOpensRefused());
    family(out, "modbee_large_calls_refused_total", "counter",
           "Sparkplug calls carrying an edge node's declarations refused while api.large-calls of them ran.");
    sample(out, "modbee_large_calls_refused_total", ApiServer::largeCallsRefused());
#endif
#if defined(MODBEE_HAVE_KAFKA)
    if (sources.pipe) renderKafkaMetrics(sources.pipe->status(), out);
#endif
}

bool readWholeFile(const std::string& path, std::string& into) {
    std::ifstream file(path, std::ios::binary);
    if (!file) return false;
    std::ostringstream text;
    text << file.rdbuf();
    into = text.str();
    return true;
}

} // namespace

// SIZED FROM THE MACHINE: every limit left at auto, from the memory this
// server may use (broker.memory; its container's limit, else the machine's),
// its CPUs and the open files it may hold - what the industry's brokers do
// with their threads, and protect at run time (the memory guard, admission by
// load) rather than with fixed counts a small box runs out under and a big
// one is held to. Whatever is set stays as set; a connection limit the open
// files cannot hold is lowered to fit, and said. What was chosen is reported
// at start (sizedReport()).
struct Sized {
    unsigned cpus = 1;
    unsigned long long detected = 0, budget = 0, openFiles = 0;
    bool containerLimit = false, memoryUnknown = false;
    std::vector<std::string> chosen, warnings;
};

static std::string bytesText(unsigned long long n) {
    char text[32];
    if (n >= (1ull << 30)) std::snprintf(text, sizeof text, "%.1f GB", n / 1073741824.0);
    else std::snprintf(text, sizeof text, "%llu MB", n >> 20);
    return text;
}

// WHAT THINGS COST, measured at a stress test's limit (1 GB, two shards): a
// connection served plain once messages flow to it, one over TLS, a retained
// topic with its message, a message held by a consumer group.
constexpr unsigned long long kConnectionBytes = 17ull << 10;
constexpr unsigned long long kConnectionTlsBytes = 48ull << 10;
constexpr unsigned long long kRetainedBytes = 850;
constexpr unsigned long long kGroupMessageBytes = 3072;
// An offline Sparkplug node a host remembers: its tables, births and names -
// some 12 kB measured for one of three devices of five metrics.
constexpr unsigned long long kOfflineNodeBytes = 16ull << 10;

static bool sizeFromMachine(ServerConfig& file, Sized& z, std::string& error) {
    BrokerSection& b = file.broker;
    z.cpus = server_os::usableCpus();
    unsigned long long used = 0, limit = 0;
    z.containerLimit = server_os::containerMemory(used, limit);
    z.detected = server_os::usableMemoryBytes();
    if (z.detected == 0) {
        z.detected = 1ull << 30;
        z.memoryUnknown = true;
    }
    if (!memoryBudget(b.memory, z.detected, z.budget, error)) {
        error = "--memory / broker.memory " + error;
        return false;
    }
    if (z.budget > z.detected) {
        z.warnings.push_back("memory " + bytesText(z.budget) + " is more than the " + bytesText(z.detected) +
                             " detected: the memory guard and every auto limit assume it is there");
    }
    z.openFiles = server_os::raiseOpenFilesLimit();
    const unsigned long long B = z.budget;
    const size_t shards = b.shards > 0 ? b.shards : z.cpus;
    const auto clamp = [](unsigned long long v, long long lo, long long hi) {
        return (long long)std::max<unsigned long long>((unsigned long long)lo, std::min<unsigned long long>(v, (unsigned long long)hi));
    };
    const auto note = [&](const std::string& what, const std::string& value, bool automatic) {
        z.chosen.push_back(what + " " + value + (automatic ? "" : " (set)"));
    };

    // CONNECTIONS, at what one costs - measured at a stress test's limit: about
    // 17 kB served plain once messages flow to it (its slot, its buffers and
    // its first block of deliveries, about 10 kB in the server, and the
    // kernel's socket besides), about 48 kB over TLS (the engine's state on top)
    // - with HALF the memory for them. A connection cannot be shed in a hurry
    // the way a queued message is dropped, so the other half is kept for what
    // can be (queues, retained messages, groups) and for the server itself.
    // Sized at 16 kB with all of the memory, 50,000 subscribers took a 1 GB
    // server past its limit within a second of their first messages. Within
    // the open files too - 256 kept for the server's own (its databases, logs,
    // the API, Kafka).
    const unsigned long long perConnection = b.tls ? kConnectionTlsBytes : kConnectionBytes;
    const bool autoConnections = b.maxConnections < 0, autoListeners = b.maxListenerConnections < 0;
    if (autoConnections) b.maxConnections = clamp(B / 2 / perConnection, 64, 100000000);
    if (autoListeners) b.maxListenerConnections = std::max<long long>(100, b.maxConnections / 10);
    if (z.openFiles != 0) {
        const long long room = std::max<long long>(64, (long long)z.openFiles - 256);
        const long long total = b.maxConnections + b.maxListenerConnections;
        if (total > room) {
            const long long listeners = std::max<long long>(b.maxListenerConnections ? 1 : 0, room * b.maxListenerConnections / total);
            const long long main = std::max<long long>(1, room - listeners);
            if (!autoConnections || !autoListeners) {
                z.warnings.push_back("max-connections " + std::to_string(b.maxConnections) + " and max-listener-connections " +
                                     std::to_string(b.maxListenerConnections) + " need " + std::to_string(total + 256) +
                                     " open files; this process may hold " + std::to_string(z.openFiles) +
                                     " (raise it: ulimit -n, LimitNOFILE= in its service, --ulimit nofile= in Docker) - lowered to " +
                                     std::to_string(main) + " and " + std::to_string(listeners));
            }
            b.maxConnections = main;
            b.maxListenerConnections = listeners;
        }
    }
    note("connections", std::to_string(b.maxConnections), autoConnections);
    note("named-listener room", std::to_string(b.maxListenerConnections), autoListeners);
    // Logins in progress at once: 256 a CPU - a TLS handshake is a millisecond
    // or two of one, an authority's answer a few milliseconds of waiting.
    const bool autoConnecting = b.maxConnecting < 0;
    if (autoConnecting) b.maxConnecting = clamp(256ull * z.cpus, 256, 16384);
    b.maxConnecting = std::min(b.maxConnecting, b.maxConnections);
    note("connecting at once", std::to_string(b.maxConnecting), autoConnecting);
    // Told it is full at once: 32 a CPU - an answer is a CONNECT read and four
    // bytes written, unless the client is slow to send its CONNECT
    // (refuse-timeout-ms), when it waits on that client alone.
    const bool autoRefusing = b.maxRefusing < 0;
    if (autoRefusing) b.maxRefusing = clamp(32ull * z.cpus, 32, 4096);
    note("refused at once", std::to_string(b.maxRefusing), autoRefusing);
    // WAITING TO BE TAKEN, in the kernel: a storm past what the server answers
    // at once waits there, completed, rather than being dropped - every
    // connection the server may hold, as many as the kernel allows. Cut to
    // the kernel's limit without a word otherwise, so said here: a backlog of
    // 128 (a C library's constant once cut it) dropped hundreds of thousands
    // of SYNs and handshakes in one storm, and reset clients mid-CONNECT.
    const bool autoBacklog = b.listenBacklog < 0;
    if (autoBacklog) {
        b.listenBacklog = clamp((unsigned long long)b.maxConnections + (unsigned long long)b.maxListenerConnections +
                                    (unsigned long long)b.maxRefusing, 16, 1000000000);
    }
    const unsigned long long kernelBacklog = server_os::kernelListenBacklogLimit();
    if (kernelBacklog != 0 && (unsigned long long)b.listenBacklog > kernelBacklog) {
        if (!autoBacklog) {
            z.warnings.push_back("listen-backlog " + std::to_string(b.listenBacklog) + ": the kernel holds at most " +
                                 std::to_string(kernelBacklog) +
                                 " waiting connections a listener (net.core.somaxconn) - raise it "
                                 "(sysctl net.core.somaxconn, --sysctl in Docker) to have more");
        }
        note("waiting to be taken", std::to_string(kernelBacklog) + " a listener (the kernel's net.core.somaxconn)",
             autoBacklog);
    } else {
        note("waiting to be taken", std::to_string(b.listenBacklog) + " a listener", autoBacklog);
    }
    if (b.maxConnectRate > 0) note("connect rate", std::to_string(b.maxConnectRate) + "/s", false);
    // Retained: every shard holds every slot (216 bytes each), plus the message.
    const bool autoRetained = b.maxRetained < 0;
    if (autoRetained) b.maxRetained = clamp(B / 16 / (216ull * shards + 512), 1000, 100000000);
    note("retained", std::to_string(b.maxRetained), autoRetained);
    const bool autoQueued = b.queueBytesTotal < 0;
    if (autoQueued) b.queueBytesTotal = (long long)(B / 4);
    note("queued in sessions", b.queueBytesTotal ? bytesText((unsigned long long)b.queueBytesTotal) : std::string("no cap"), autoQueued);
    const bool autoInternal = b.internalQueueBytes < 0;
    if (autoInternal) b.internalQueueBytes = (long long)std::max<unsigned long long>(B / 4, 16ull << 20);
    note("queued for the server's own", bytesText((unsigned long long)b.internalQueueBytes), autoInternal);
    const bool autoGroups = file.api.maxQueued < 0;
    // 3 kB a held message, as measured (a Sparkplug DDATA of 11 metrics held by
    // a group): sized at 1 kB, two full groups took a 1 GB server past its limit.
    if (autoGroups) file.api.maxQueued = clamp(B / 8 / 3072, 1000, 100000000);
    note("a group's queue", std::to_string(file.api.maxQueued), autoGroups);
    const bool autoApiMemory = file.api.memoryMb < 0;
    if (autoApiMemory) file.api.memoryMb = (long long)(std::max<unsigned long long>(B / 4, 32ull << 20) >> 20);
    note("API calls in progress", file.api.memoryMb ? std::to_string(file.api.memoryMb) + " MB" : std::string("no cap"),
         autoApiMemory);
    // EVERY CONSUMER GROUP TOGETHER, in bytes as well as each in messages: two
    // groups an application had stopped reading filled to their message caps
    // and took a 1 GB server past its memory.
    const bool autoGroupMemory = file.api.groupMemoryMb < 0;
    if (autoGroupMemory) file.api.groupMemoryMb = std::max<long long>(16, (long long)((B / 8) >> 20));
    note("consumer groups together", file.api.groupMemoryMb ? std::to_string(file.api.groupMemoryMb) + " MB" : std::string("no cap"),
         autoGroupMemory);
    // PAST THEIR MEMORY SHARE, ON DISK: a group whose application is behind
    // or gone keeps its newest there rather than holding anything back. A
    // tenth of the space free where the sessions are kept, at most 4 GiB -
    // room for hours of a busy group, never the disk's last space. Groups are
    // kept on disk only with sessions: store: file.
    const bool groupsOnDisk = file.sessions.store == SessionStore::File;
    const bool autoGroupDisk = file.api.groupDiskMb < 0;
    if (!groupsOnDisk) {
        file.api.groupDiskMb = 0;
    } else if (autoGroupDisk) {
        const unsigned long long freeBytes = server_os::freeDiskBytes(file.sessions.directory);
        file.api.groupDiskMb = (long long)std::min<unsigned long long>(4096, (freeBytes / 10) >> 20);
    }
    if (groupsOnDisk) {
        note("consumer groups on disk", file.api.groupDiskMb ? std::to_string(file.api.groupDiskMb) + " MB" : std::string("none"),
             autoGroupDisk);
    }
    const bool autoOpens = file.api.consumeOpens < 0, autoOpensClient = file.api.consumeOpensPerClient < 0;
    if (autoOpens) file.api.consumeOpens = 100ll * z.cpus;
    if (autoOpensClient) file.api.consumeOpensPerClient = std::max<long long>(10, file.api.consumeOpens / 5);
    note("Consume opens", file.api.consumeOpens ? std::to_string(file.api.consumeOpens) + "/s, " +
                                                     std::to_string(file.api.consumeOpensPerClient) + "/s a client"
                                               : std::string("no limit"),
         autoOpens && autoOpensClient);
    const bool autoLarge = file.api.largeCalls < 0;
    if (autoLarge) file.api.largeCalls = std::max<long long>(2, (long long)z.cpus);
    note("large calls at once", file.api.largeCalls ? std::to_string(file.api.largeCalls) : std::string("no limit"),
         autoLarge);
    const bool autoBehind = file.sessions.writeBehindMb < 0;
    if (autoBehind) file.sessions.writeBehindMb = std::max<long long>(16, (long long)((B / 8) >> 20));
    note("write-behind", std::to_string(file.sessions.writeBehindMb) + " MB", autoBehind);
    // WHAT STORE AND FORWARD AND AN EDGE NODE'S HISTORY HOLD before the disk:
    // a fixed 64 MB, counted at a value's topic and payload alone, was some
    // 700 MB of a gateway's 256 MB share.
    const bool autoOutbox = file.sessions.outboxMemoryMb < 0;
    if (autoOutbox) file.sessions.outboxMemoryMb = std::max<long long>(4, (long long)((B / 16) >> 20));
    note("store and forward in memory", std::to_string(file.sessions.outboxMemoryMb) + " MB", autoOutbox);
    AuthoritySection& authority = file.authentication.authority;
    const bool autoCache = authority.cacheSize < 0, autoPending = authority.maxPending < 0;
    if (autoCache) authority.cacheSize = clamp(B / 16 / 256, 1000, 100000000);
    if (autoPending) authority.maxPending = b.maxConnecting;
    if (authority.enabled) {
        note("authority answers kept", std::to_string(authority.cacheSize), autoCache);
        note("authority waiting", std::to_string(authority.maxPending), autoPending);
    }
    const bool autoReplay = file.sparkplug.replayWindowMax == 0;
    if (autoReplay) file.sparkplug.replayWindowMax = (long long)std::max<unsigned long long>(4096, B / 64 / 40);
    note("replay window", std::to_string(file.sparkplug.replayWindowMax) + " values", autoReplay);
    const bool autoOffline = file.sparkplug.offlineNodesMax == 0;
    if (autoOffline) file.sparkplug.offlineNodesMax = (long long)std::max<unsigned long long>(256, B / 64 / kOfflineNodeBytes);
    note("offline nodes a host remembers", std::to_string(file.sparkplug.offlineNodesMax), autoOffline);

    // A LIMIT SET PAST THE MEMORY is taken - the memory guard holds before it
    // is reached - but said, with what it would take: 5,000,000 retained
    // topics set on a 1 GB server took it to its guard at a million, silently.
    const auto past = [&](const char* what, long long value, unsigned long long each, bool automatic) {
        if (automatic || value <= 0 || each == 0) return;
        const unsigned long long needs = (unsigned long long)value * each;
        if (needs <= B) return;
        z.warnings.push_back(std::string(what) + " " + std::to_string(value) + " could take about " + bytesText(needs) +
                             ", more than the " + bytesText(B) +
                             " this server may use: the memory guard will hold before it is reached");
    };
    past("max-connections", b.maxConnections, perConnection, autoConnections);
    past("max-retained", b.maxRetained, std::max<unsigned long long>(kRetainedBytes, 216ull * shards + 512), autoRetained);
    past("queue-bytes-total", b.queueBytesTotal, 1, autoQueued);
    past("internal-queue-bytes", b.internalQueueBytes, 1, autoInternal);
    past("group-queue", file.api.maxQueued, kGroupMessageBytes, autoGroups);
    past("write-behind-mb", file.sessions.writeBehindMb, 1ull << 20, autoBehind);
    past("outbox-memory-mb", file.sessions.outboxMemoryMb, 1ull << 20, autoOutbox);
    past("offline-nodes-max", file.sparkplug.offlineNodesMax, kOfflineNodeBytes, autoOffline);
    return true;
}

int cmdServe(int argc, char** argv) {
#if defined(__GLIBC__)
    // A BLOCK OF 256 kB OR MORE HAS A MAPPING OF ITS OWN, and freeing it gives
    // it back to the system at once. glibc raises that threshold by itself
    // after each such block is freed, and then keeps the next ones on its heap -
    // where a burst's blocks stayed, the server over its memory guard with
    // nothing to do. (musl, the release binaries' C library, returns them by
    // itself.)
    mallopt(M_MMAP_THRESHOLD, 256 * 1024);
#endif
    const std::vector<ArgSpec>& specs = serveSpecs();
    Args args;
    if (!args.parse(argc, argv, 2, specs)) {
        std::fprintf(stderr, "modbee-mqtt serve: %s\n", args.error().c_str());
        return 2;
    }
    if (args.has("help")) {
        Args::printHelp("modbee-mqtt serve [-C modbee.yaml] [options]", specs);
        return 0;
    }

    // THE FILE FIRST, then any flag given on the command line on top of it -
    // so `modbee-mqtt serve -c modbee.yaml -p 1884` is the file with another port.
    ServerConfig file;
    const std::string path = args.has("config") ? args.get("config") : std::string();
    if (!path.empty()) {
        std::vector<ConfigProblem> problems;
        const bool ok = loadServerConfigFile(path, file, problems);
        for (const ConfigProblem& problem : problems) {
            std::fprintf(stderr, "%s\n", describe(problem, path).c_str());
        }
        if (!ok) {
            std::fprintf(stderr, "modbee-mqtt serve: %s would not load (modbee-mqtt check -c %s)\n",
                         path.c_str(), path.c_str());
            return 2;
        }
    } else {
        // NO FILE: the defaults, and the environment over them. MODBEE_* was
        // read only with a file, so a server started on --data alone ran
        // without what its environment set (sessions.sync among them).
        std::vector<ConfigProblem> problems;
        ConfigSource source;
        source.name = "the environment";
        const bool ok = loadServerConfig(std::string(), source, file, problems);
        for (const ConfigProblem& problem : problems) {
            std::fprintf(stderr, "%s\n", describe(problem, "the environment").c_str());
        }
        if (!ok) {
            std::fprintf(stderr, "modbee-mqtt serve: the MODBEE_* environment would not load\n");
            return 2;
        }
    }
    // --data: EVERYTHING IN ONE FOLDER, and no file needed. The logins, the
    // admin (`modbee-mqtt admin`) and the settings (`modbee-mqtt config`) in its
    // auth.db; retained messages and sessions beside it. Applied before the
    // stored settings are read - they are in that database - and again after,
    // so a stored setting cannot move them elsewhere.
    const std::string data = args.has("data") ? args.get("data") : std::string();
    if (!data.empty() && !cliMakeDirectories(data)) {
        std::fprintf(stderr, "modbee-mqtt serve: cannot make the folder %s\n", data.c_str());
        return 1;
    }
    const auto keepIn = [&data](ServerConfig& c) {
        if (data.empty()) return;
        c.authentication.database = cliInFolder(data, "auth.db");
        // Retained messages stay in memory unless asked for (--retained-store
        // file): none is written to the disk by default - a gateway's flash is
        // spared. Asked for, the file is here.
        c.retained.file = cliInFolder(data, "retained.db");
        c.sessions.store = SessionStore::File;
        c.sessions.directory = cliInFolder(data, "sessions");
        c.api.stateDirectory = data;
        c.diagnostics.file = cliInFolder(data, "diagnostics.db");
    };
    keepIn(file);
    // SETTINGS STORED IN THE DATABASE, over the file (or the defaults, without
    // one) and under the environment and the flags below - and `--set
    // path=value`, any setting by its place in modbee.yaml, a flag over all of
    // those (the environment included). They
    // were validated when they were stored; if they no longer load - a newer
    // version, a changed file - the server starts without them and says so,
    // rather than not at all. A --set that will not load is refused.
    StoredSettings settings;
    if (!file.authentication.database.empty()) {
        AuthStore stored;
        std::string why;
        if (stored.open(file.authentication.database, 0, why)) {
            settings.hasDocument = stored.getSetting("config.document", settings.document);
            std::vector<std::pair<std::string, std::string>> rows;
            stored.listSettings("config.override.", rows);
            for (const auto& r : rows) settings.overrides.emplace_back(r.first.substr(16), r.second);
            stored.close();
        } else if (!data.empty()) {
            std::fprintf(stderr, "modbee-mqtt serve: %s: %s\n", file.authentication.database.c_str(), why.c_str());
            return 1;
        }
    }
    const size_t fromDatabase = settings.overrides.size();   // the stored ones, for saying so
    const std::vector<std::string> sets = args.all("set");
    for (const std::string& set : sets) {
        const size_t equals = set.find('=');
        if (equals == std::string::npos || equals == 0) {
            std::fprintf(stderr, "modbee-mqtt serve: --set is path=value (broker.max-keepalive=60), not \"%s\"\n",
                         set.c_str());
            return 2;
        }
        settings.flags.emplace_back(set.substr(0, equals), set.substr(equals + 1));
    }
    if (settings.hasDocument || !settings.overrides.empty() || !settings.flags.empty()) {
        std::string text;
        if (!path.empty()) readWholeFile(path, text);
        ServerConfig effective;
        std::vector<ConfigProblem> problems;
        if (loadEffectiveConfig(text, path.empty() ? "(defaults)" : path, settings, effective, problems)) {
            file = effective;
            keepIn(file);
            if (settings.hasDocument || fromDatabase != 0) {
                std::printf("modbee-mqtt serve: settings from the database (%s, %zu override(s))\n",
                            settings.hasDocument ? "a stored document" : path.empty() ? "the defaults" : "the file",
                            fromDatabase);
            }
        } else {
            for (const ConfigProblem& problem : problems) {
                std::fprintf(stderr, "%s\n", describe(problem, sets.empty() ? "stored settings" : "--set").c_str());
            }
            if (!sets.empty()) return 2;
            std::fprintf(stderr, "modbee-mqtt serve: the stored settings would not load - starting from %s alone\n",
                         path.empty() ? "the defaults" : path.c_str());
        }
    }
    BrokerSection& b = file.broker;
    long long n = 0;
    const auto flag = [&](const char* name, long long fallback, long long lo, long long hi,
                          long long& out) {
        if (!args.has(name)) return true;
        if (!args.getInt(name, fallback, lo, hi, n)) return false;
        out = n;
        return true;
    };
    long long port = b.port, tlsPort = b.tlsPort, shards = (long long)b.shards,
              packet = b.maxPacket, queue = (long long)b.queue,
              subscriptions = (long long)b.subscriptions,
              perLogin = file.authentication.maxSessionsPerLogin,
              retained = b.maxRetained;
    if (!flag("port", 1883, 0, 65535, port) || !flag("tls-port", 8883, 0, 65535, tlsPort) ||
        !flag("shards", 0, 0, 1024, shards) ||
        !flag("max-connections", 0, 1, 100000000, b.maxConnections) ||
        !flag("max-connect-rate", 0, 0, 10000000, b.maxConnectRate) ||
        !flag("max-connecting", 0, 1, 10000000, b.maxConnecting) ||
        !flag("max-refusing", 0, 1, 1000000, b.maxRefusing) ||
        !flag("refuse-timeout-ms", 2000, 100, 300000, b.refuseTimeoutMs) ||
        !flag("listen-backlog", 0, 16, 1000000000, b.listenBacklog) ||
        !flag("receive-maximum", 1024, 1, 65535, b.receiveMaximum) ||
        !flag("topic-alias-maximum", 64, 0, MQTT_MAX_ALIASES, b.topicAliasMaximum) ||
        !flag("max-sessions", 0, 0, 100000000, b.maxSessions) ||
        !flag("max-listener-connections", 0, 0, 100000000, b.maxListenerConnections) ||
        !flag("max-packet", 16777216, 64, 268435455, packet) ||
        !flag("queue", 1000, 1, 1000000, queue) ||
        !flag("subscriptions", 1024, 1, 1000000, subscriptions) ||
        !flag("internal-queue", 1000000, 1000, 100000000, b.internalQueue) ||
        !flag("internal-queue-bytes", -1, -1, 1LL << 44, b.internalQueueBytes) ||
        !flag("mailbox", 262144, 4096, 1LL << 28, b.mailbox) ||
        !flag("memory-limit-percent", 85, 0, 99, b.memoryLimitPercent) ||
        !flag("memory-guard-ms", 1000, 0, 600000, b.memoryGuardMs) ||
        !flag("memory-guard-steady-ms", 60000, 0, 86400000, b.memoryGuardSteadyMs) ||
        !flag("memory-guard-regrow-percent", 5, 1, 99, b.memoryGuardRegrowPercent) ||
        !flag("batch-us", 200, 0, 100000, b.batchUs) ||
        !flag("max-retained", 0, 0, 100000000, retained) ||
        !flag("max-session-expiry", 3600, 0, 4294967295LL, b.maxSessionExpiry) ||
        !flag("connect-timeout", 10, 1, 300, b.connectTimeout) ||
        !flag("max-sessions-per-login", 0, 0, 1000000, perLogin) ||
        !flag("min-key-length", 16, 8, 1024, file.authentication.minKeyLength) ||
        !flag("group-queue", 0, 1, 100000000, file.api.maxQueued) ||
        !flag("api-memory-mb", 0, 0, 1048576, file.api.memoryMb) ||
        !flag("group-memory-mb", 0, 0, 1048576, file.api.groupMemoryMb) ||
        !flag("group-disk-mb", 0, 0, 1LL << 30, file.api.groupDiskMb) ||
        !flag("consume-opens", 0, 0, 100000000, file.api.consumeOpens) ||
        !flag("consume-opens-per-client", 0, 0, 100000000, file.api.consumeOpensPerClient) ||
        !flag("large-calls", 0, 0, 100000, file.api.largeCalls) ||
        !flag("api-batch-us", 1000, 0, 100000, file.api.batchUs) ||
        !flag("write-after-ms", 5000, 0, 3600000, file.sessions.writeAfterMs) ||
        !flag("write-batch-ms", 1000, 0, 60000, file.sessions.writeBatchMs) ||
        !flag("replay-window-max", 0, 0, 1LL << 32, file.sparkplug.replayWindowMax) ||
        !flag("offline-nodes-max", 0, 0, 1LL << 24, file.sparkplug.offlineNodesMax) ||
        !flag("write-behind-mb", 0, 1, 1LL << 20, file.sessions.writeBehindMb) ||
        !flag("outbox-memory-mb", 0, 1, 1LL << 20, file.sessions.outboxMemoryMb) ||
        !flag("retained-save-after-ms", 60000, 0, 3600000, file.retained.saveAfterMs) ||
        !flag("status-every", 5, 0, 86400, b.statusEvery) ||
        !flag("queue-bytes", 16777216, 0, 1LL << 40, b.queueBytes) ||
        !flag("queue-bytes-total", -1, -1, 1LL << 44, b.queueBytesTotal) ||
        !flag("authority-timeout-ms", 2000, 50, 60000, file.authentication.authority.timeoutMs)) {
        std::fprintf(stderr, "modbee-mqtt serve: %s\n", args.error().c_str());
        return 2;
    }
    for (const std::string& login : args.all("overload-exempt-login")) b.overloadExemptLogins.push_back(login);
    b.port = (uint16_t)port;
    b.tlsPort = (uint16_t)tlsPort;
    b.shards = (size_t)shards;
    b.maxPacket = (uint32_t)packet;
    b.queue = (size_t)queue;
    b.subscriptions = (size_t)subscriptions;
    file.authentication.maxSessionsPerLogin = perLogin;
    b.maxRetained = retained;
    if (args.has("memory")) b.memory = args.get("memory");
    if (args.has("metrics-port")) {
        long long metricsPort = 0;
        if (!args.getInt("metrics-port", 9464, 0, 65535, metricsPort)) {
            std::fprintf(stderr, "modbee-mqtt serve: %s\n", args.error().c_str());
            return 2;
        }
        file.metrics.enabled = true;
        file.metrics.port = (uint16_t)metricsPort;
    }
    if (args.has("username") != args.has("password")) {
        std::fprintf(stderr, "modbee-mqtt serve: --username and --password go together\n");
        return 2;
    }
    if (args.has("username")) {
        file.authentication.accounts.push_back(MqttAccount{args.get("username"), args.get("password")});
    }
    if (args.has("retained-store")) {
        const std::string store = args.get("retained-store");
        if (store == "memory") file.retained.store = RetainedStore::Memory;
        else if (store == "file") file.retained.store = RetainedStore::File;
        else if (store == "kafka") file.retained.store = RetainedStore::Kafka;
        else {
            std::fprintf(stderr, "modbee-mqtt serve: --retained-store is memory, file or kafka, not \"%s\"\n",
                         store.c_str());
            return 2;
        }
    }
    if (args.has("retained-file")) {
        file.retained.file = args.get("retained-file");
        if (!args.has("retained-store")) file.retained.store = RetainedStore::File;
    }
    if (args.has("sessions-store")) {
        const std::string store = args.get("sessions-store");
        if (store == "memory") file.sessions.store = SessionStore::Memory;
        else if (store == "file") file.sessions.store = SessionStore::File;
        else {
            std::fprintf(stderr, "modbee-mqtt serve: --sessions-store is memory or file, not \"%s\"\n",
                         store.c_str());
            return 2;
        }
    }
    if (args.has("sessions-directory")) {
        file.sessions.directory = args.get("sessions-directory");
        if (!args.has("sessions-store")) file.sessions.store = SessionStore::File;
    }
    // THE APPLICATION API, AND WHAT IT DECIDES, from flags alone: an application
    // that runs this server needs no file.
    if (args.has("api")) file.api.grpc = args.all("api");
    if (args.has("api-token-file")) {
        std::string token;
        if (!readWholeFile(args.get("api-token-file"), token)) {
            std::fprintf(stderr, "modbee-mqtt serve: cannot read --api-token-file %s\n",
                         args.get("api-token-file").c_str());
            return 2;
        }
        while (!token.empty() && (token.back() == '\n' || token.back() == '\r' || token.back() == ' ')) token.pop_back();
        if (token.empty()) {
            std::fprintf(stderr, "modbee-mqtt serve: --api-token-file %s is empty\n", args.get("api-token-file").c_str());
            return 2;
        }
        file.api.token = token;
    }
    if (args.has("authority") || args.has("authority-timeout-ms")) file.authentication.authority.enabled = true;
    if (args.has("events")) file.events.enabled = true;
    if (args.has("sparkplug-aware")) file.sparkplug.aware = true;
    if (args.has("address")) b.address = args.get("address");
    if (args.has("no-plain")) b.plain = false;
    if (args.has("pin")) b.pinThreads = true;
    if (args.has("tls-port")) b.tls = true;
    if (args.has("cert")) b.certificateFile = args.get("cert");
    if (args.has("key")) b.keyFile = args.get("key");
    if (args.has("client-ca")) b.clientCaFile = args.get("client-ca");
    if (args.has("client-certificates")) {
        b.clientCertificates = args.get("client-certificates");
        if (b.clientCertificates != "required" && b.clientCertificates != "optional") {
            std::fprintf(stderr, "modbee-mqtt serve: --client-certificates is required or optional, not \"%s\"\n",
                         b.clientCertificates.c_str());
            return 2;
        }
    }
    // Named listeners: one named as in the file replaces it, the rest are added.
    for (const std::string& spec : args.all("listener")) {
        NamedListenerSection listener;
        std::string why;
        if (!parseListenerFlag(spec, listener, why)) {
            std::fprintf(stderr, "modbee-mqtt serve: --listener %s: %s\n", spec.c_str(), why.c_str());
            return 2;
        }
        bool replaced = false;
        for (NamedListenerSection& existing : b.listeners) {
            if (existing.name == listener.name) {
                existing = listener;
                replaced = true;
            }
        }
        if (!replaced) b.listeners.push_back(listener);
    }
    const bool pemPair = !b.certificatePem.empty() && !b.keyPem.empty();
    if (b.tls && !pemPair && (b.certificateFile.empty() || b.keyFile.empty())) {
        std::fprintf(stderr, "modbee-mqtt serve: TLS needs a certificate and a key (--cert, --key)\n");
        return 2;
    }
    if (!b.tls && (args.has("cert") || args.has("key") || args.has("client-ca"))) {
        std::fprintf(stderr, "modbee-mqtt serve: --cert, --key and --client-ca need --tls-port\n");
        return 2;
    }
    // No listener is a server opened later through its Application API (Admin.PutListeners); without the API
    // nothing could ever reach it.
    if (!b.plain && !b.tls && file.api.grpc.empty()) {
        std::fprintf(stderr, "modbee-mqtt serve: --no-plain without --tls-port leaves no listener: give --api to run "
                             "with none and open one later (Admin.PutListeners)\n");
        return 2;
    }

    // Every limit left at auto, from this machine (sizeFromMachine), before
    // anything is made of them.
    Sized sized;
    {
        std::string why;
        if (!sizeFromMachine(file, sized, why)) {
            std::fprintf(stderr, "modbee-mqtt serve: %s\n", why.c_str());
            return 2;
        }
    }

    ShardedBrokerConfig config;
    config.address = b.address;
    config.port = b.port;
    config.plain = b.plain;
    // The certificate, its key and the client CA as PEM text, whether the
    // settings name files or hold the text itself - the form the listeners
    // serve and a live change replaces (server/auth/TlsSettings.h).
    {
        std::string why;
        if (!tlsFromSettings(b, config.tls, why)) {
            std::fprintf(stderr, "modbee-mqtt serve: %s\n", why.c_str());
            return 2;
        }
    }
    config.shards = b.shards;
    config.pinThreads = b.pinThreads;
    const size_t count = b.shards > 0 ? b.shards : (size_t)server_os::usableCpus();
    // Per shard, with a quarter more than an even share: the hash spreads
    // sessions evenly on average, not exactly.
    config.broker.maxConnections = ShardedBroker::perShard((size_t)b.maxConnections, count);
    config.maxConnectionsTotal = (size_t)b.maxConnections;
    config.connectRate = (uint32_t)b.maxConnectRate;
    config.maxConnecting = (uint32_t)b.maxConnecting;
    config.broker.receiveMaximum = (uint16_t)b.receiveMaximum;
    config.broker.topicAliasMaximum = (uint16_t)b.topicAliasMaximum;
    const long long totalSessions = b.maxSessions > 0 ? b.maxSessions : b.maxConnections;
    config.broker.maxSessions = ShardedBroker::perShard((size_t)totalSessions, count);
    // Every connection has a session, so max-connections can be raised while
    // it runs (Admin.PutListeners) as far as max-sessions: the slots are kept.
    config.broker.connectionCapacity = config.broker.maxSessions;
    // The named listeners' room, beside it: their own slots and sessions.
    config.listenerRoom = (size_t)b.maxListenerConnections;
    config.broker.listenerRoom =
        b.maxListenerConnections > 0 ? ShardedBroker::perShard((size_t)b.maxListenerConnections, count) : 0;
    for (const NamedListenerSection& section : b.listeners) {
        ShardedNamedListener named;
        std::string why;
        if (!namedFromSettings(section, named, why)) {
            std::fprintf(stderr, "modbee-mqtt serve: %s\n", why.c_str());
            return 2;
        }
        config.named.push_back(named);
    }
    config.broker.receiveBufferSize = b.maxPacket;
    config.broker.transmitBufferSize = b.maxPacket;
    config.broker.maximumPacketSize = b.maxPacket;
    config.broker.maxQueuedPerSession = b.queue;
    config.broker.maxQueuedBytesPerSession = (size_t)b.queueBytes;
    config.broker.maxQueuedBytesTotal = (size_t)((b.queueBytesTotal + (long long)count - 1) / (long long)count);
    config.maxQueuedBytesTotal = (size_t)b.queueBytesTotal;
    config.mailboxCapacity = (size_t)b.mailbox;
    config.batchMicros = (uint32_t)b.batchUs;
    config.broker.maxSubscriptionsPerSession = b.subscriptions;
    config.broker.maximumSessionExpiry = (uint32_t)b.maxSessionExpiry;
    config.broker.connectTimeoutMs = (mq_time_t)(b.connectTimeout * 1000);
    config.broker.refuseSlots = (size_t)((b.maxRefusing + (long long)count - 1) / (long long)count);
    config.broker.refuseConnectTimeoutMs = (mq_time_t)b.refuseTimeoutMs;
    config.listenBacklog = (size_t)b.listenBacklog;
    config.broker.serverKeepAliveMaximum = (uint16_t)b.maxKeepAlive;
    config.broker.maxRetained = b.maxRetained;
    config.broker.reserveUpFront = args.has("reserve-up-front");

    // THE KAFKA PIPE, and THE RETAINED STORE, when retained messages are to
    // outlive a restart. Both see every message.
    //
    // The pipe is there in every build that has Kafka, mappings or not - with
    // none it makes no client and costs a loop over nothing - because the
    // Application API adds them live (Kafka.PutMapping). Its clusters and
    // mappings start from kafka.json in the state directory, when the API has
    // changed them before, and otherwise from the file.
    ShardExtensionChain extensions;
    std::string retainedCluster;
    if (file.retained.store == RetainedStore::Kafka) {
        retainedCluster = file.retained.cluster;
        if (retainedCluster.empty() && file.clusters.size() == 1) retainedCluster = file.clusters[0].id;
    }
    KafkaControl kafka(file, file.api.stateDirectory, retainedCluster);
    {
        std::string why;
        if (!kafka.load(why)) {
            std::fprintf(stderr, "modbee-mqtt serve: %s\n", why.c_str());
            return 2;
        }
    }
#if defined(MODBEE_HAVE_KAFKA)
    std::unique_ptr<KafkaPipe> pipe(new KafkaPipe(kafka.section()));
    kafka.attach(pipe.get());
    extensions.add(pipe.get());
#else
    const bool wantsKafka = !file.toKafka.empty() || !file.fromKafka.empty();
    if (wantsKafka || file.retained.store == RetainedStore::Kafka) {
        std::fprintf(stderr, "modbee-mqtt serve: the file uses Kafka, but this build has no "
                             "Kafka support (librdkafka was not found when it was built)\n");
        return 2;
    }
#endif
    std::unique_ptr<RetainedKeeper> keeper;
    if (file.retained.store == RetainedStore::File) {
        keeper.reset(new RetainedKeeper(makeRetainedFile(file.retained.file, file.retained.saveAfterMs)));
    }
#if defined(MODBEE_HAVE_KAFKA)
    if (file.retained.store == RetainedStore::Kafka) {
        const KafkaClusterConfig* cluster = file.cluster(file.retained.cluster);
        if (cluster == nullptr && file.clusters.size() == 1) cluster = &file.clusters[0];
        if (cluster == nullptr) {
            std::fprintf(stderr, "modbee-mqtt serve: retained: store: kafka needs a Kafka cluster "
                                 "(kafka.clusters)\n");
            return 2;
        }
        keeper.reset(new RetainedKeeper(makeRetainedKafka(*cluster, file.retained.topic, file.retained.kafkaLoadSeconds)));
    }
#endif
    if (keeper) extensions.add(keeper.get());
    // EVENTS BEFORE THE PIPE SEES THEM? Order does not matter: an event is a
    // message published from the shard's service pass, offered to every
    // extension - the Kafka pipe takes it when a mapping's filter matches.
    // Always there, switched on and off live (Admin.PutEvents): off, it makes
    // no event at all.
    std::unique_ptr<BrokerEvents> events(new BrokerEvents());
    events->enable(file.events.enabled);
    extensions.add(events.get());
#if defined(MODBEE_HAVE_KAFKA)
    // The pipes' health is an event too ($modbee/events/health), on while events are.
    {
        char host[256] = {0};
        mq_socket::ensureWinsock();
        pipe->setServerName(::gethostname(host, sizeof host - 1) == 0 ? host : "modbee");
        BrokerEvents* publisher = events.get();
        pipe->publishHealthWhile([publisher] { return publisher->enabled(); });
    }
#endif
    // THE DIAGNOSTICS LOG: what happened to whom, kept on disk for a week (docs/diagnostics.md). In the data
    // folder, beside the login database, or in /var/lib/modbee when it is there (the Docker image); anywhere else
    // only where diagnostics.file names a file. A file that will not open is said, and the broker runs without.
    DiagnosticsLog diagnosticsLog;
    std::string diagnosticsPath = file.diagnostics.file;
    if (diagnosticsPath.empty() && !file.authentication.database.empty()) {
        const std::string& db = file.authentication.database;
        const size_t slash = db.find_last_of("/\\");
        diagnosticsPath = slash == std::string::npos ? "diagnostics.db" : db.substr(0, slash + 1) + "diagnostics.db";
    }
    if (diagnosticsPath.empty() && server_os::isDirectory("/var/lib/modbee")) diagnosticsPath = "/var/lib/modbee/diagnostics.db";
    bool diagnosticsOn = false;
    if (!diagnosticsPath.empty()) {
        DiagnosticsSettings d;
        d.enabled = file.diagnostics.enabled;
        d.keepDays = file.diagnostics.keepDays;
        d.maxBytes = file.diagnostics.maxSizeMb * 1024 * 1024;
        d.maxRows = file.diagnostics.maxRows;
        d.writeEveryMs = file.diagnostics.writeEveryMs;
        d.memoryEntries = (size_t)file.diagnostics.memoryEntries;
        d.diskPerMinute = file.diagnostics.diskPerMinute;
        d.activityOnDisk = file.diagnostics.activityOnDisk;
        std::string why;
        if (diagnosticsLog.start(diagnosticsPath, d, why)) {
            diagnosticsOn = true;
            DiagnosticsLog::install(&diagnosticsLog);
            events->keepIn(&diagnosticsLog);
        } else {
            std::fprintf(stderr, "modbee-mqtt serve: %s - running without the diagnostics log\n", why.c_str());
        }
    }
    // SPARKPLUG AWARE: always there, so the API can turn it on while it runs.
    SparkplugAware aware(file.sparkplug.aware);
    extensions.add(&aware);
    // Logins: a live database of device logins (AuthGate), or a fixed list
    // from the file (ShardAccounts), or none.
    ShardAccounts accounts;
    std::unique_ptr<AuthGate> gate;
    // Declared before it is started, so the login gate can be told where it
    // is: config.* reports what its TLS listeners serve and changes their
    // certificate while it runs.
    ShardedBroker server;
#if defined(MODBEE_HAVE_APP_API)
    // LOGINS DECIDED BY THE APPLICATION, over the Application API: the fixed
    // logins from the file are still decided here - the application and the
    // modbee command log in with them - and every other is asked of it.
    std::unique_ptr<Authority> authority;
#else
    if (file.authentication.authority.enabled || !file.api.grpc.empty()) {
        std::fprintf(stderr, "modbee-mqtt serve: the file uses the Application API (api:, authentication: "
                             "authority:), but this build has none (gRPC was not found when it was built)\n");
        return 2;
    }
#endif
    // THE SERVER'S OWN LOGIN, for the connections it keeps to itself (a
    // Sparkplug host or edge node on its own devices): made fresh at each
    // start, known to nothing outside the process, an ordinary login - every
    // topic but the $ ones - with no limit on its sessions.
    const std::string internalUser = "modbee-mqtt-internal";
    std::string internalPassword;
    {
        std::random_device random;
        static const char digits[] = "0123456789abcdef";
        for (int i = 0; i < 48; i++) internalPassword.push_back(digits[random() & 15]);
    }
    bool internalLogin = false;
    // Reached on a listener of its own (loopback, an ephemeral port, this
    // login only), so it is up whatever device listeners are open - a
    // gateway with every device port closed still runs its own edge nodes.
    config.internalLogin = internalUser;
    config.broker.unlimitedLogins.push_back(internalUser);
    // The server's own connections to itself (a Sparkplug host taking every
    // node's data, a group's connection held back while its application is
    // behind) queue deeper than a device: 100,000 messages, 256 MB, their own.
    config.broker.deepQueueLogins.push_back(internalUser);
    // And a session of it on each shard, for each of those connections, each
    // taking that shard's publishers' messages (MqttBrokerConfig::shardLocalLogins).
    config.broker.shardLocalLogins.push_back(internalUser);
    config.broker.deepQueueMessages = (size_t)b.internalQueue;
    config.broker.deepQueueBytes = (size_t)b.internalQueueBytes;
    config.broker.deepQueueSubscriptions = 1000000;     // a host's filters, every group's: not a device's quota
    if (file.authentication.authority.enabled) {
#if defined(MODBEE_HAVE_APP_API)
        AuthorityConfig a;
        for (size_t i = 0; i < file.authentication.accounts.size(); i++) {
            const MqttAccount& account = file.authentication.accounts[i];
            (i == 0 && file.authentication.hasAdmin ? a.admins : a.logins)
                .push_back(std::make_pair(account.username, account.password));
        }
        const AuthoritySection& s = file.authentication.authority;
        a.timeoutMs = (uint32_t)s.timeoutMs;
        a.staleForSeconds = (uint32_t)s.staleForSeconds;
        a.cacheSize = (size_t)s.cacheSize;
        a.maxPending = (size_t)s.maxPending;
        // In the data folder, its answers outlive a restart (written once, at
        // a clean stop): devices coming back are answered from them.
        if (!data.empty()) a.keepFile = cliInFolder(data, "authority.keep");
        config.broker.maxSessionsPerLogin = (uint32_t)file.authentication.maxSessionsPerLogin;
        config.broker.maxRetainedPerLogin = (uint32_t)file.authentication.maxRetainedPerLogin;
        a.logins.push_back(std::make_pair(internalUser, internalPassword));
        internalLogin = true;
        authority.reset(new Authority(a));
        extensions.add(authority.get());
#endif
    } else if (!file.authentication.database.empty()) {
        AuthGateConfig g;
        g.database = file.authentication.database;
        g.configFile = args.has("config") ? args.get("config") : std::string();
        // config.* with "restart": true: the same graceful stop as a SIGTERM.
        // Under Docker the restart policy starts it again; without a supervisor
        // the server stays stopped, which config.set's reply says.
        g.restart = [](void*) { cliRequestRestart(); };
        g.certificateLogin = file.authentication.certificateLogin;
        g.minTypedKeyLength = (size_t)file.authentication.minKeyLength;
        g.noTopicsWithoutRules = file.authentication.defaultTopics == "none";
        // What one login may hold, set on every shard's broker; the fixed
        // admin and the registration login are not limited.
        config.broker.maxSessionsPerLogin = (uint32_t)file.authentication.maxSessionsPerLogin;
        config.broker.maxRetainedPerLogin = (uint32_t)file.authentication.maxRetainedPerLogin;
        config.broker.unlimitedLogins.push_back("$provision");
        if (file.authentication.hasAdmin && !file.authentication.accounts.empty()) {
            config.broker.unlimitedLogins.push_back(file.authentication.accounts[0].username);
        }
        g.server = &server;
        for (size_t i = 0; i < file.authentication.accounts.size(); i++) {
            const MqttAccount& a = file.authentication.accounts[i];
            (i == 0 && file.authentication.hasAdmin ? g.admins : g.logins)
                .push_back(std::make_pair(a.username, a.password));
        }
        g.logins.push_back(std::make_pair(internalUser, internalPassword));
        internalLogin = true;
        if (diagnosticsOn) g.diagnostics = &diagnosticsLog;
        events->gateLogsRefusals(diagnosticsOn);
        gate.reset(new AuthGate(g));
        extensions.add(gate.get());
    } else {
        for (const MqttAccount& account : file.authentication.accounts) {
            accounts.add(account.username, account.password);
        }
        if (accounts.count() > 0) {
            accounts.add(internalUser, internalPassword);
            internalLogin = true;
            extensions.add(&accounts);
        }
    }
    // SESSIONS, last: the logins are in place before a restored Will is
    // published, and it is told of every change the others cause.
    std::unique_ptr<SessionKeeper> sessions;
    if (file.sessions.store == SessionStore::File) {
        SessionKeeperConfig k;
        k.directory = file.sessions.directory;
        k.syncFull = file.sessions.syncFull;
        sessions.reset(new SessionKeeper(k));
        extensions.add(sessions.get());
    }
#if defined(MODBEE_HAVE_APP_API)
    // THE APPLICATION'S MESSAGES, wherever the Application API is served.
    std::unique_ptr<AppHub> hub;
    std::unique_ptr<AppAdmin> admin;
    if (!file.api.grpc.empty()) {
        AppHubConfig h;
        h.maxQueued = (size_t)file.api.maxQueued;
        h.maxHeldBytes = file.api.groupMemoryMb > 0 ? (uint64_t)file.api.groupMemoryMb << 20 : 0;
        h.maxDiskBytes = file.api.groupDiskMb > 0 ? (uint64_t)file.api.groupDiskMb << 20 : 0;
        h.eventsEnabled = file.events.enabled;
        // Named groups are kept wherever sessions are.
        if (file.sessions.store == SessionStore::File) {
            h.directory = file.sessions.directory;
            h.syncFull = file.sessions.syncFull;
            h.writeAfterMs = (uint32_t)file.sessions.writeAfterMs;
            h.writeBatchMs = file.sessions.writeBatchMs;     // -1: AppHub's choice (1000; 0 with sync full)
            h.maxPendingBytes = (size_t)file.sessions.writeBehindMb << 20;
        }
        hub.reset(new AppHub(h));
        extensions.add(hub.get());
        admin.reset(new AppAdmin());
        extensions.add(admin.get());
    }
#endif
#if !defined(MODBEE_HAVE_APP_API)
    (void)internalLogin; // only the Application API's connections log in with it
#endif
    if (!extensions.empty()) config.extension = &extensions;
    // WHO STILL GETS IN while the memory guard holds: the server's own login,
    // the file's admin, any login named in broker.overload-exempt-logins, and
    // every enabled admin login in the login database (read on the shard's
    // own thread, from its own reader) - to clear what holds the memory.
    {
        std::vector<std::string> exempt = b.overloadExemptLogins;
        exempt.push_back(internalUser);
        if (file.authentication.hasAdmin && !file.authentication.accounts.empty()) {
            exempt.push_back(file.authentication.accounts[0].username);
        }
        config.overloadExempt = overloadExemptLogins(exempt, gate.get());
    }

    cliInstallSignalHandlers();
#if defined(SIGHUP)
    // THE SERVER OUTLIVES WHAT STARTED IT: a hang-up - its terminal closed, the
    // session of the program that started it gone - is not a reason to stop.
    // The devices it holds stay connected while an application restarts and
    // takes it over again (docs/app-api.md, "Adopting a running server").
    std::signal(SIGHUP, SIG_IGN);
#endif
    if (!server.start(config)) {
        diagnostics::error("server", "modbee-mqtt serve: %s\n", server.lastError().c_str());
        return 3;
    }
#if defined(MODBEE_HAVE_APP_API)
    // THE APPLICATION API, once every shard is running: its calls reach them -
    // and the MQTT connections it keeps for the application, opened again from
    // what was kept.
#if defined(MODBEE_HAVE_KAFKA)
    // Connections whose link is Kafka: each its own broker and pipe. Made
    // before the connections, gone after them.
    std::unique_ptr<KafkaLinks> links(new KafkaLinks(kafka));
#endif
    std::unique_ptr<AppConnections> connections;
    ApiServer api;
    if (!file.api.grpc.empty()) {
        ApiServerConfig c;
        c.addresses = file.api.grpc;
        c.serverVersion = std::string("modbee-mqtt ") + MODBEE_VERSION;
        char host[256] = {0};
        mq_socket::ensureWinsock();
        c.serverId = ::gethostname(host, sizeof host - 1) == 0 ? host : "modbee";
        bool read = true;
        if (!file.api.tlsCert.empty()) read = readWholeFile(file.api.tlsCert, c.tlsCertPem) && read;
        if (!file.api.tlsKey.empty()) read = readWholeFile(file.api.tlsKey, c.tlsKeyPem) && read;
        if (!file.api.tlsClientCa.empty()) read = readWholeFile(file.api.tlsClientCa, c.tlsClientCaPem) && read;
        c.token = file.api.token;
        c.plainTcp = file.api.plain;
        c.maxMessageBytes = (int)(file.api.maxMessageMb << 20);
        c.memoryQuotaBytes = file.api.memoryMb > 0 ? (size_t)file.api.memoryMb << 20 : 0;
        c.consumeOpensPerSecond = (uint32_t)std::max<long long>(0, file.api.consumeOpens);
        c.consumeOpensPerClient = (uint32_t)std::max<long long>(0, file.api.consumeOpensPerClient);
        c.largeCalls = (uint32_t)std::max<long long>(0, file.api.largeCalls);
        c.sendGatherMicros = (uint32_t)file.api.batchUs;
        std::string why;
        if (!read) why = "api: a tls file could not be read";
        connections.reset(new AppConnections(*hub, file.api.stateDirectory, file.sessions.syncFull));
        connections->outboxMemory((size_t)file.sessions.outboxMemoryMb << 20);
        connections->journalAfterMs(file.sessions.writeAfterMs);
        connections->overloadedBy([&server] { return server.overloaded(); },
                                  [&server](uint64_t n) { server.noteOverloadRefused(n); });
        // sizeFromMachine: a 64th of the memory, 40 bytes a value - 1 GB holds
        // about 420,000, 42 s at 10,000 values a second unproven.
        connections->replayWindowMax((size_t)std::min<unsigned long long>((unsigned long long)file.sparkplug.replayWindowMax, 1ULL << 32));
        connections->offlineNodesMax((size_t)file.sparkplug.offlineNodesMax);
        connections->reachThisServer([&server, internalLogin, internalUser, internalPassword](
                                         AppConnections::ThisServer& where) {
            if (server.internalPort() != 0) {
                where.host = "127.0.0.1";
                where.port = server.internalPort();
                where.tls = false;
                // Always said: with no login checked at all, a name is still taken.
                where.hasLogin = true;
                where.user = internalUser;
                where.password = internalPassword;
                where.shards = (uint32_t)server.shardCount();
                return true;
            }
            where.port = server.port() != 0 ? server.port() : server.tlsPort();
            where.tls = server.port() == 0;
            // Loopback, unless the listener is bound to one address only.
            std::string address = where.tls ? server.servedTls().address : server.address();
            if (where.tls && address.empty()) address = server.address();
            where.host = address.empty() || address == "0.0.0.0" || address == "*" ? "127.0.0.1" : address;
            where.hasLogin = internalLogin;
            where.user = internalUser;
            where.password = internalPassword;
            where.shards = (uint32_t)server.shardCount();
            return where.port != 0;
        });
#if defined(MODBEE_HAVE_KAFKA)
        connections->linkKafka(links.get());
#endif
        if (read && !connections->start(why)) read = false;
        ApiServer::Services s;
        s.authority = authority.get();
        s.messages = hub.get();
        s.connections = connections.get();
        s.admin = admin.get();
        s.logins = gate.get();
        s.server = &server;
        s.kafka = &kafka;
        AppHub* eventsHub = hub.get();
        s.clientEvents = [&events] { return events->enabled(); };
        s.setClientEvents = [&events, eventsHub](bool on) {
            events->enable(on);
            if (eventsHub) eventsHub->eventsEnabled(on);
        };
        s.diagnostics = diagnosticsOn ? &diagnosticsLog : nullptr;
        s.memoryBudget = sized.budget;
        s.sparkplugAware = [&aware] { return aware.enabled(); };
        s.setSparkplugAware = [&aware](bool on) { aware.enable(on); };
        if (!read || !api.start(c, s, why)) {
            std::fprintf(stderr, "modbee-mqtt serve: %s\n", why.c_str());
            server.stop();
            return 3;
        }
    }
#endif
    std::printf("modbee-mqtt serve: %zu shard(s) on %s", server.shardCount(), config.address.c_str());
    if (config.plain) std::printf(" port %u", server.port());
    if (config.tls.enabled) {
        std::printf(" tls %u (%s%s)", server.tlsPort(), MQTT_TLS_ENGINE_NAME,
                    config.tls.clientCaPem.empty() ? ""
                    : config.tls.clientCertificateOptional ? ", client certificates optional"
                                                          : ", client certificates required");
    }
    std::printf(", up to %lld connections\n", b.maxConnections);
    // WHAT IT CHOSE, AND FROM WHAT: no limit a surprise.
    {
        std::string line = "modbee-mqtt serve: sized for " + std::to_string(sized.cpus) + " CPU(s) and " +
                           bytesText(sized.budget) +
                           (b.memory.empty() ? std::string() : " (memory " + b.memory + ")") + " of " +
                           bytesText(sized.detected) +
                           (sized.memoryUnknown ? " (unknown - assumed)" : sized.containerLimit ? " (its container's limit)" : " (the machine's)") +
                           ", " + (sized.openFiles ? std::to_string(sized.openFiles) + " open files" : std::string("no open-files limit")) +
                           ":";
        for (size_t i = 0; i < sized.chosen.size(); i++) line += (i ? ", " : " ") + sized.chosen[i];
        std::printf("%s\n", line.c_str());
        for (const std::string& w : sized.warnings) {
            std::printf("modbee-mqtt serve: warning: %s\n", w.c_str());
            diagnostics::warning("server", "%s\n", w.c_str());
        }
    }
    for (const ShardedNamedListenerInfo& named : server.namedListeners()) {
        std::printf("modbee-mqtt serve: listener %s on tls %u (%s), up to %zu connections\n", named.name.c_str(),
                    named.port,
                    named.tls.clientCaPem.empty() ? "no client certificates"
                    : named.tls.clientCertificateOptional ? "client certificates optional"
                                                          : "client certificates required",
                    named.maxConnections);
    }
    if (gate) {
        const bool fileAdmin = file.authentication.hasAdmin && !file.authentication.accounts.empty();
        const size_t admins = gate->store().adminCount();
        std::printf("modbee-mqtt serve: MQTT clients must log in - logins in %s (%zu, %zu admin(s))%s%s%s; "
                    "a login without rules uses %s\n", file.authentication.database.c_str(),
                    gate->store().userCount(), admins, fileAdmin ? ", and admin \"" : "",
                    fileAdmin ? file.authentication.accounts[0].username.c_str() : "", fileAdmin ? "\"" : "",
                    file.authentication.defaultTopics == "none" ? "no topic (default-topics: none)"
                                                                : "every topic (default-topics: all)");
        if (!fileAdmin && admins == 0) {
            const std::string where = !data.empty() ? (data == cliDataDirectory() ? "" : " --data " + data)
                                                    : " --database " + file.authentication.database;
            std::printf("modbee-mqtt serve: no admin login yet - set one on this server with `modbee-mqtt admin%s`; "
                        "it works at once, no restart\n", where.c_str());
        }
    } else if (accounts.count() > 0) {
        std::printf("modbee-mqtt serve: MQTT clients must log in (%zu user name(s))\n", accounts.count());
    } else if (file.authentication.authority.enabled) {
        // Said below, with the Application API.
    } else {
        std::printf("modbee-mqtt serve: MQTT clients need no user name or password\n");
    }
    if (gate && file.authentication.certificateLogin) {
        std::printf("modbee-mqtt serve: a verified client certificate logs in as the login its CN "
                    "names, without a password (certificate-login)\n");
    }
    if (events->enabled()) std::printf("modbee-mqtt serve: client events published on $modbee/events/...\n");
    if (diagnosticsOn) {
        const DiagnosticsSettings d = diagnosticsLog.settings();
        std::printf("modbee-mqtt serve: diagnostics log in %s%s (kept %lld day(s), up to %lld MB)\n", diagnosticsPath.c_str(),
                    d.enabled ? "" : " - off (diagnostics.enabled)", (long long)d.keepDays,
                    (long long)(d.maxBytes / (1024 * 1024)));
    } else if (diagnosticsPath.empty()) {
        std::printf("modbee-mqtt serve: no diagnostics log - give --data, or diagnostics.file\n");
    }
    {
        // THE SERVER STARTED, with what it serves: the first entry of each run.
        DiagnosticsEntry started;
        started.kind = "started";
        started.reason = std::string("modbee-mqtt ") + MODBEE_VERSION;
        started.detail = std::to_string(server.shardCount()) + " shard(s)";
        if (config.plain) started.detail += ", port " + std::to_string(server.port());
        if (config.tls.enabled) started.detail += ", tls " + std::to_string(server.tlsPort());
        for (const ShardedNamedListenerInfo& named : server.namedListeners()) {
            started.detail += ", listener " + named.name + " " + std::to_string(named.port);
        }
        diagnostics::note(started);
    }
#if defined(MODBEE_HAVE_APP_API)
    for (const std::string& address : api.listening()) {
        std::printf("modbee-mqtt serve: Application API (gRPC) on %s\n", address.c_str());
    }
    if (hub && file.sessions.store == SessionStore::File) {
        const AppHubStatus h = hub->status();
        std::printf("modbee-mqtt serve: consumer groups kept in %s/groups.db: %llu restored, holding %llu message(s)\n",
                    file.sessions.directory.c_str(), (unsigned long long)h.restoredGroups,
                    (unsigned long long)h.restoredMessages);
    }
    if (authority) {
        std::printf("modbee-mqtt serve: MQTT logins are decided by the application (authority), asked once "
                    "and kept; fixed logins: %zu\n", file.authentication.accounts.size());
    }
#endif
    if (keeper) {
        std::printf("modbee-mqtt serve: retained messages kept in %s: %zu restored",
                    keeper->where().c_str(), keeper->loaded() - (size_t)keeper->expired() -
                                             (size_t)keeper->refused());
        if (keeper->expired() > 0) std::printf(", %llu expired while stopped",
                                               (unsigned long long)keeper->expired());
        if (keeper->refused() > 0) std::printf(", %llu over max-retained and not restored",
                                               (unsigned long long)keeper->refused());
        std::printf("\n");
    }
    if (sessions) {
        const SessionKeeperStatus k = sessions->status();
        std::printf("modbee-mqtt serve: sessions kept in %s (sync %s): %llu restored",
                    sessions->directory().c_str(), file.sessions.syncFull ? "full" : "normal",
                    (unsigned long long)k.restored);
        if (k.expired > 0) std::printf(", %llu expired while stopped", (unsigned long long)k.expired);
        if (k.refused > 0) std::printf(", %llu over max-sessions and not restored", (unsigned long long)k.refused);
        if (k.willsDue > 0) std::printf(", %llu Wills owed", (unsigned long long)k.willsDue);
        std::printf("\n");
    }
    MetricsSources sources;
    sources.server = &server;
    sources.memoryBudget = sized.budget;
#if defined(MODBEE_HAVE_APP_API)
    sources.connections = connections.get();
    sources.hub = hub.get();
#endif
#if defined(MODBEE_HAVE_KAFKA)
    sources.pipe = pipe.get();
#endif
    MetricsEndpoint metrics;
    metrics.maxBody((size_t)file.api.maxMessageMb << 20);
    metrics.setReadiness(&serverReady, &sources);
    metrics.setHealth(&serverHealth, &sources);
#if defined(MODBEE_HAVE_APP_API)
    if (file.api.rest && !file.api.grpc.empty()) metrics.setRest(&restCall, &api);
#endif
    if (file.metrics.enabled) {
        std::string why;
        if (!metrics.start(file.metrics.address, file.metrics.port, &renderMetrics, &sources, why)) {
            std::fprintf(stderr, "modbee-mqtt serve: %s\n", why.c_str());
            server.stop();
            return 3;
        }
        std::printf("modbee-mqtt serve: metrics on http://%s:%u/metrics\n", file.metrics.address.c_str(),
                    metrics.port());
#if defined(MODBEE_HAVE_APP_API)
        if (file.api.rest && !file.api.grpc.empty()) {
            std::printf("modbee-mqtt serve: Application API (REST) on http://%s:%u/v1/\n", file.metrics.address.c_str(),
                        metrics.port());
        }
#endif
    }
#if defined(MODBEE_HAVE_KAFKA)
    {
        const ServerConfig section = kafka.section();
        std::printf("modbee-mqtt serve: kafka pipe (librdkafka %s): %zu cluster(s), %zu mqtt-to-kafka, "
                    "%zu kafka-to-mqtt\n", KafkaPipe::libraryVersion(), section.clusters.size(),
                    section.toKafka.size(), section.fromKafka.size());
    }
#endif

    const mq_time_t started = mq_millis();
    mq_time_t lastStatus = started;
    const long long every = b.statusEvery;
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
    mq_time_t lastTrim = started;   // glibc only: see the trim below
#endif
    // THE MEMORY GUARD (broker.memory-limit-percent): watched every 200 ms -
    // its own memory against what it may use (broker.memory), AND its
    // container's, every process in it together, against the container's
    // limit: the kernel kills at that limit whoever filled it, and a gateway's
    // broker sharing 1 GB with its core and drivers was killed while its own
    // share was a quarter of it.
    const unsigned long long memoryBudget = sized.budget;
    const long long guardPercent = file.broker.memoryLimitPercent;
    // SUSTAINED, NOT A MOMENT: past the guard for memory-guard-ms before it
    // acts, under it again as long before it lets go. Each sample over (or
    // under) counts; one the other way starts the count again. Its container
    // ten points further past - the kernel's limit near - acts at once.
    // Its decisions: server/MemoryGuard.h - sustained, not a moment; and it
    // lets go of memory held and not growing (memory-guard-steady-ms), taking
    // hold again memory-guard-regrow-percent points past where it let go.
    MemoryGuardSettings guardSettings;
    guardSettings.percent = guardPercent > 0 && memoryBudget > 0 ? (unsigned long long)guardPercent : 0;
    guardSettings.sustainSamples = std::max<long long>(1, (file.broker.memoryGuardMs + 199) / 200);
    guardSettings.steadySamples =
        file.broker.memoryGuardSteadyMs > 0 ? std::max<long long>(1, (file.broker.memoryGuardSteadyMs + 199) / 200) : 0;
    guardSettings.regrow = (unsigned long long)std::max<long long>(1, file.broker.memoryGuardRegrowPercent);
    MemoryGuard guard(guardSettings);
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
    mq_time_t lastGuardTrim = started - 5000;
#endif
    uint64_t refusedBefore = 0;
    // CONNECTIONS THE KERNEL DROPPED, never seen by the server: a listen
    // backlog full. Their clients see a slow connect or a reset and no
    // reason, so the server says it - the first at once, then at most a line
    // a minute while it goes on.
    unsigned long long dropsSeen = 0, dropsSaid = 0;
    const bool dropsKnown = server_os::kernelListenDrops(dropsSeen);
    const unsigned long long backlogHeld =
        server_os::kernelListenBacklogLimit() != 0 &&
                (unsigned long long)b.listenBacklog > server_os::kernelListenBacklogLimit()
            ? server_os::kernelListenBacklogLimit() : (unsigned long long)b.listenBacklog;
    dropsSaid = dropsSeen;
    mq_time_t dropsCheckedAt = started, dropsSaidAt = started - 60000;
    while (!cliStopRequested()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        if (guardSettings.percent != 0) {
            unsigned long long held = server_os::residentBytes();
            unsigned long long percent = held * 100 / memoryBudget;
            unsigned long long boxUsed = 0, boxLimit = 0, boxPercent = 0;
            if (server_os::containerMemory(boxUsed, boxLimit) && boxLimit != 0) boxPercent = boxUsed * 100 / boxLimit;
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
            // What the allocator holds free goes back first: it may be all of it.
            // At most every 5 s: memory hovering at the guard was trimmed every
            // 200 ms - every arena walked, every allocating thread waiting - and
            // measured under each time, so the guard never took hold.
            if (guard.firstPast(percent, boxPercent) && percent >= guard.armedAt() &&
                mq_millis() - lastGuardTrim >= 5000) {
                lastGuardTrim = mq_millis();
                malloc_trim(0);
                held = server_os::residentBytes();
                percent = held * 100 / memoryBudget;
            }
#endif
            switch (guard.sample(percent, boxPercent)) {
            case MemoryGuard::Act::TakeHold:
                server.overloaded(true);
                refusedBefore = server.status().total.overloadRefused;
                if (percent >= boxPercent) {
                    diagnostics::error("server", "OVERLOADED: %llu MB held, %llu%% of the %llu MB it may use - taking nothing new in "
                                       "(new connections refused 0x97, publishes refused 0x97 or dropped at QoS 0, "
                                       "SetValues refused; the server's own and admin logins still taken) until under "
                                       "%lld%%\n",
                                       held >> 20, percent, memoryBudget >> 20, guardPercent - 10);
                } else {
                    diagnostics::error("server", "OVERLOADED: its container uses %llu MB, %llu%% of its %llu MB limit (this server "
                                       "%llu MB of it) - taking nothing new in (new connections refused 0x97, publishes "
                                       "refused 0x97 or dropped at QoS 0, SetValues refused; the server's own and admin "
                                       "logins still taken) until under %lld%%, so the kernel kills nothing\n",
                                       boxUsed >> 20, boxPercent, boxLimit >> 20, held >> 20, guardPercent - 10);
                }
                break;
            case MemoryGuard::Act::LetGo:
                server.overloaded(false);
                diagnostics::warning("server", "no longer overloaded: %llu MB held (%llu%%), its container at %llu%% - taking "
                                     "connections and publishes again; %llu connection(s), publish(es) and value(s) "
                                     "were refused or dropped meanwhile\n",
                                     held >> 20, percent, boxPercent,
                                     (unsigned long long)(server.status().total.overloadRefused - refusedBefore));
                break;
            case MemoryGuard::Act::LetGoSteady:
                server.overloaded(false);
                server.noteSteadyRelease();
                diagnostics::warning("server", "the memory guard lets go: %llu MB held (%llu%%, its container at %llu%%) "
                                     "and not growing for %lld s - what holds it is kept on purpose (retained "
                                     "messages, connected sessions), not a load still arriving. It takes hold again "
                                     "past %llu%%; %llu connection(s), publish(es) and value(s) were refused or "
                                     "dropped meanwhile\n",
                                     held >> 20, percent, boxPercent, (long long)(file.broker.memoryGuardSteadyMs / 1000),
                                     guard.armedAt(),
                                     (unsigned long long)(server.status().total.overloadRefused - refusedBefore));
                break;
            case MemoryGuard::Act::None:
                break;
            }
        }
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
        // MEMORY A BACKLOG USED, GIVEN BACK. glibc keeps what is freed for the
        // next allocation, and a backlog that drained - a consumer group that
        // held a hundred thousand messages for a stalled application - left
        // the process at its peak for good. Every 10 s, when more than 64 MB
        // lies free inside the allocator, it goes back to the system. (musl,
        // the release binaries' C library, returns it by itself.)
        if (mq_millis() - lastTrim >= 10000) {
            lastTrim = mq_millis();
            if (mallinfo2().fordblks > ((size_t)64 << 20)) malloc_trim(0);
        }
#endif
        if (dropsKnown && mq_millis() - dropsCheckedAt >= 1000) {
            dropsCheckedAt = mq_millis();
            if (server_os::kernelListenDrops(dropsSeen) && dropsSeen > dropsSaid &&
                mq_millis() - dropsSaidAt >= 60000) {
                diagnostics::warning("server", "modbee-mqtt serve: the kernel dropped %llu connections before they were taken (a listen "
                                     "backlog full - %llu a listener here; counted for every listener on this host "
                                     "or container) - their clients saw a slow connect or a reset, not an answer. Raise "
                                     "listen-backlog (and the kernel's net.core.somaxconn), or max-refusing to answer "
                                     "more at once\n",
                                     dropsSeen - dropsSaid, backlogHeld);
                dropsSaid = dropsSeen;
                dropsSaidAt = mq_millis();
            }
        }
        if (every > 0 && mq_millis() - lastStatus >= (mq_time_t)every * 1000) {
            lastStatus = mq_millis();
            const ShardedBrokerStatus s = server.status();
            std::printf("t=%llus connections %zu sessions %zu published %llu delivered %llu "
                        "dropped %llu handed-off %u ring-full %llu",
                        (unsigned long long)((lastStatus - started) / 1000),
                        s.total.connections, s.total.sessions,
                        (unsigned long long)s.total.published,
                        (unsigned long long)s.total.delivered,
                        (unsigned long long)s.total.dropped, s.total.handedOff,
                        (unsigned long long)s.mailboxFull);
#if defined(MODBEE_HAVE_KAFKA)
            if (pipe) {
                const KafkaPipeStatus k = pipe->status();
                uint64_t sent = 0, ok = 0, failed = 0, large = 0, polled = 0, published = 0, stale = 0;
                for (const KafkaPipeStatus::Mapping& m : k.mappings) {
                    sent += m.send; ok += m.success; failed += m.failed; large += m.tooLarge;
                    polled += m.polled; published += m.published; stale += m.stale;
                }
                std::printf(" | kafka sent %llu ok %llu failed %llu too-large %llu held %llu "
                            "polled %llu published %llu stale %llu | %s",
                            (unsigned long long)sent, (unsigned long long)ok,
                            (unsigned long long)failed, (unsigned long long)large,
                            (unsigned long long)k.heldAcknowledgements,
                            (unsigned long long)polled, (unsigned long long)published,
                            (unsigned long long)stale, k.verdict.c_str());
            }
#endif
            if (accounts.count() > 0 && accounts.refused() > 0) {
                std::printf(" | logins refused %llu", (unsigned long long)accounts.refused());
            }
            if (gate) {
                const AuthGateStatus a = gate->status();
                std::printf(" | logins ok %llu refused %llu provisioned %llu",
                            (unsigned long long)a.accepted, (unsigned long long)a.refused,
                            (unsigned long long)a.provisioned);
                if (a.certificateAccepted + a.certificateRefused > 0) {
                    std::printf(" (by certificate: ok %llu refused %llu)",
                                (unsigned long long)a.certificateAccepted,
                                (unsigned long long)a.certificateRefused);
                }
            }
            if (keeper && keeper->failures() > 0) {
                std::printf(" | retained store failures %llu",
                            (unsigned long long)keeper->failures());
            }
#if defined(MODBEE_HAVE_APP_API)
            if (authority) {
                const AuthorityStatus a = authority->status();
                std::printf(" | authority: %zu instance(s), asked %llu cached %llu stale %llu unavailable %llu",
                            a.streams, (unsigned long long)a.asked, (unsigned long long)a.cached,
                            (unsigned long long)a.stale, (unsigned long long)a.unavailable);
            }
#endif
            if (sessions) {
                const SessionKeeperStatus k = sessions->status();
                std::printf(" | sessions kept %llu", (unsigned long long)k.kept);
                if (k.failures > 0) std::printf(" failures %llu", (unsigned long long)k.failures);
            }
            std::printf("\n");
        }
    }
    std::printf("modbee-mqtt serve: stopping\n");
    {
        DiagnosticsEntry stopped;
        stopped.kind = "stopped";
        stopped.reason = cliRestartRequested() ? "restarting to apply settings" : "asked to stop";
        diagnostics::note(stopped);
    }
    metrics.stop();      // first: its REST calls reach the Application API
#if defined(MODBEE_HAVE_APP_API)
    api.stop();          // before the shards: its calls reach them
    if (connections) connections->stop();
#endif
    server.stop();
#if defined(MODBEE_HAVE_APP_API)
    if (authority) {
        // Once, at the clean stop: the answers kept, for the restart.
        std::string why;
        if (!authority->save(why)) std::fprintf(stderr, "modbee-mqtt serve: the authority's answers were not kept: %s\n", why.c_str());
    }
#endif
    diagnosticsLog.stop();     // last: what the shards said on the way out is written
    return 0;
}

#else

int cmdServe(int, char**) {
    std::fprintf(stderr, "modbee-mqtt serve: this build has no server tier (Linux only)\n");
    return 2;
}

#endif
