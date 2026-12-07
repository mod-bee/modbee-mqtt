// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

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
        {"max-connections", 'c', true, "connections, whole server (default 100000)"},
        {"max-connect-rate", 0, true, "new connections taken a second, whole server; the rest wait (default 1000, 0 no limit)"},
        {"receive-maximum", 0, true, "QoS 1/2 publishes a client may have unacknowledged (default 1024)"},
        {"topic-alias-maximum", 0, true, "topic aliases a client may use, 0 none (default 64, at most 256)"},
        {"max-sessions", 0, true, "sessions, whole server (default = connections)"},
        {"listener", 0, true, "a named TLS listener with its own client CA and cap, apart from the others (repeatable): "
                              "name=NAME,port=N,cert=FILE,key=FILE[,client-ca=FILE][,client-cert=required|optional][,max=N]"},
        {"max-listener-connections", 0, true, "room kept for every named listener together, whole server (default 10000)"},
        {"max-packet", 0, true, "largest packet accepted, bytes (default 16777216)"},
        {"queue", 0, true, "messages held per session (default 1000)"},
        {"queue-bytes", 0, true, "bytes held per session (default 16777216, 0 no cap)"},
        {"queue-bytes-total", 0, true, "bytes held in every session together, whole server (default -1: a quarter of the memory it may use; 0 no cap)"},
        {"subscriptions", 0, true, "subscriptions per session (default 1024)"},
        {"internal-queue", 0, true, "messages held for the server's own connections to itself, each (default 1000000)"},
        {"internal-queue-bytes", 0, true, "bytes held for each of them (default -1: a quarter of the memory it may use, at least 256 MB)"},
        {"mailbox", 0, true, "messages a shard may hold for the others at once (default 262144)"},
        {"batch-us", 0, true, "woken from idle, a shard waits this long (us) so a pass takes several messages (default 200; 0: lowest latency, most CPU)"},
        {"memory-limit-percent", 0, true, "past this percent of the memory it may use, take nothing new in until 10 points under (default 85, 0 off)"},
        {"max-retained", 0, true, "retained topics kept, whole server (default 100000)"},
        {"max-session-expiry", 0, true, "the longest a disconnected session is kept, seconds (default 3600)"},
        {"connect-timeout", 0, true, "seconds a connection has to send its CONNECT, TLS included (default 10)"},
        {"max-sessions-per-login", 0, true, "sessions one login may hold, per shard (default 0: no limit)"},
        {"min-key-length", 0, true, "the shortest site key a person may type (default 16)"},
        {"group-queue", 0, true, "messages a consumer group holds (default 100000)"},
        {"api-batch-us", 0, true, "a Consume stream waits this long (us) for more deliveries before it writes (default 1000; 0: at once)"},
        {"write-after-ms", 0, true, "a group's message or an edge node's value is written once unconfirmed this long (default 5000; sync full: at once)"},
        {"write-behind-mb", 0, true, "group messages waiting for the disk past which groups take no more (default 256)"},
        {"retained-save-after-ms", 0, true, "--retained-store file: the topics changed, written this long after a change and at a clean stop (default 60000; 600000 is 10 minutes, 1800000 Mosquitto's 30)"},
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
        {"set", 0, true, "any setting by its place in modbee.yaml: --set broker.max-keepalive=60 (repeatable)"},
        {"help", 0, false, "show this help"},
    };
    return specs;
}

// What a /metrics scrape renders: the server's counters, and the pipe's.
struct MetricsSources {
    ShardedBroker* server = nullptr;
#if defined(MODBEE_HAVE_KAFKA)
    KafkaPipe* pipe = nullptr;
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

void renderMetrics(void* context, std::string& out) {
    MetricsSources& sources = *static_cast<MetricsSources*>(context);
    renderBrokerMetrics(sources.server->status(), out);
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

int cmdServe(int argc, char** argv) {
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
        // file): none is written to the disk by default, as EMQX keeps them.
        // Asked for, the file is here.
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
              retained = (long long)b.maxRetained;
    if (!flag("port", 1883, 0, 65535, port) || !flag("tls-port", 8883, 0, 65535, tlsPort) ||
        !flag("shards", 0, 0, 1024, shards) ||
        !flag("max-connections", 100000, 1, 100000000, b.maxConnections) ||
        !flag("max-connect-rate", 1000, 0, 10000000, b.maxConnectRate) ||
        !flag("receive-maximum", 1024, 1, 65535, b.receiveMaximum) ||
        !flag("topic-alias-maximum", 64, 0, MQTT_MAX_ALIASES, b.topicAliasMaximum) ||
        !flag("max-sessions", 0, 0, 100000000, b.maxSessions) ||
        !flag("max-listener-connections", 10000, 0, 100000000, b.maxListenerConnections) ||
        !flag("max-packet", 16777216, 64, 268435455, packet) ||
        !flag("queue", 1000, 1, 1000000, queue) ||
        !flag("subscriptions", 1024, 1, 1000000, subscriptions) ||
        !flag("internal-queue", 1000000, 1000, 100000000, b.internalQueue) ||
        !flag("internal-queue-bytes", -1, -1, 1LL << 44, b.internalQueueBytes) ||
        !flag("mailbox", 262144, 4096, 1LL << 28, b.mailbox) ||
        !flag("memory-limit-percent", 85, 0, 99, b.memoryLimitPercent) ||
        !flag("batch-us", 200, 0, 100000, b.batchUs) ||
        !flag("max-retained", 100000, 0, 100000000, retained) ||
        !flag("max-session-expiry", 3600, 0, 4294967295LL, b.maxSessionExpiry) ||
        !flag("connect-timeout", 10, 1, 300, b.connectTimeout) ||
        !flag("max-sessions-per-login", 0, 0, 1000000, perLogin) ||
        !flag("min-key-length", 16, 8, 1024, file.authentication.minKeyLength) ||
        !flag("group-queue", 100000, 1, 100000000, file.api.maxQueued) ||
        !flag("api-batch-us", 1000, 0, 100000, file.api.batchUs) ||
        !flag("write-after-ms", 5000, 0, 3600000, file.sessions.writeAfterMs) ||
        !flag("replay-window-max", 0, 0, 1LL << 32, file.sparkplug.replayWindowMax) ||
        !flag("write-behind-mb", 256, 1, 1LL << 20, file.sessions.writeBehindMb) ||
        !flag("retained-save-after-ms", 60000, 0, 3600000, file.retained.saveAfterMs) ||
        !flag("status-every", 5, 0, 86400, b.statusEvery) ||
        !flag("queue-bytes", 16777216, 0, 1LL << 40, b.queueBytes) ||
        !flag("queue-bytes-total", -1, -1, 1LL << 44, b.queueBytesTotal) ||
        !flag("authority-timeout-ms", 2000, 50, 60000, file.authentication.authority.timeoutMs)) {
        std::fprintf(stderr, "modbee-mqtt serve: %s\n", args.error().c_str());
        return 2;
    }
    b.port = (uint16_t)port;
    b.tlsPort = (uint16_t)tlsPort;
    b.shards = (size_t)shards;
    b.maxPacket = (uint32_t)packet;
    b.queue = (size_t)queue;
    b.subscriptions = (size_t)subscriptions;
    file.authentication.maxSessionsPerLogin = perLogin;
    b.maxRetained = (size_t)retained;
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
    // that runs this server needs no file (internal/APP-API-SPEC.md).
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
    // -1: a quarter of the memory the server may use (64 MB if that is unknown).
    if (b.queueBytesTotal < 0) {
        const unsigned long long memory = server_os::usableMemoryBytes();
        b.queueBytesTotal = memory ? (long long)(memory / 4) : 67108864LL;
    }
    config.broker.maxQueuedBytesTotal = (size_t)((b.queueBytesTotal + (long long)count - 1) / (long long)count);
    config.maxQueuedBytesTotal = (size_t)b.queueBytesTotal;
    config.mailboxCapacity = (size_t)b.mailbox;
    config.batchMicros = (uint32_t)b.batchUs;
    config.broker.maxSubscriptionsPerSession = b.subscriptions;
    config.broker.maximumSessionExpiry = (uint32_t)b.maxSessionExpiry;
    config.broker.connectTimeoutMs = (mq_time_t)(b.connectTimeout * 1000);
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
    config.broker.unlimitedLogins.push_back(internalUser);
    // The server's own connections to itself (a Sparkplug host taking every
    // node's data, a group's connection held back while its application is
    // behind) queue deeper than a device: 100,000 messages, 256 MB, their own.
    config.broker.deepQueueLogins.push_back(internalUser);
    // And a session of it on each shard, for each of those connections, each
    // taking that shard's publishers' messages (MqttBrokerConfig::shardLocalLogins).
    config.broker.shardLocalLogins.push_back(internalUser);
    config.broker.deepQueueMessages = (size_t)b.internalQueue;
    if (b.internalQueueBytes < 0) {
        const unsigned long long quarter = server_os::usableMemoryBytes() / 4;
        b.internalQueueBytes = (long long)std::max<unsigned long long>(quarter, 256ull << 20);
    }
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
        h.eventsEnabled = file.events.enabled;
        // Named groups are kept wherever sessions are.
        if (file.sessions.store == SessionStore::File) {
            h.directory = file.sessions.directory;
            h.syncFull = file.sessions.syncFull;
            h.writeAfterMs = (uint32_t)file.sessions.writeAfterMs;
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

    cliInstallSignalHandlers();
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
        c.sendGatherMicros = (uint32_t)file.api.batchUs;
        std::string why;
        if (!read) why = "api: a tls file could not be read";
        connections.reset(new AppConnections(*hub, file.api.stateDirectory, file.sessions.syncFull));
        connections->journalAfterMs(file.sessions.writeAfterMs);
        {
            // A 64th of what this server may use, 40 bytes a value: 1 GB holds
            // about 420,000 - 42 s at 10,000 values a second, unproven.
            unsigned long long most = (unsigned long long)file.sparkplug.replayWindowMax;
            if (most == 0) {
                const unsigned long long memory = server_os::usableMemoryBytes();
                most = memory != 0 ? memory / 64 / 40 : (1ULL << 20);
            }
            connections->replayWindowMax((size_t)std::min<unsigned long long>(most, 1ULL << 32));
        }
        connections->reachThisServer([&server, internalLogin, internalUser, internalPassword](
                                         AppConnections::ThisServer& where) {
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
    mq_time_t lastTrim = started;
    // THE MEMORY GUARD (broker.memory-limit-percent): watched every 200 ms.
    const unsigned long long memoryBudget = server_os::usableMemoryBytes();
    const long long guardPercent = file.broker.memoryLimitPercent;
    while (!cliStopRequested()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        if (guardPercent > 0 && memoryBudget > 0) {
            const unsigned long long held = server_os::residentBytes();
            const unsigned long long percent = held * 100 / memoryBudget;
            if (!server.overloaded() && percent >= (unsigned long long)guardPercent) {
                server.overloaded(true);
                diagnostics::error("server", "OVERLOADED: %llu MB held, %llu%% of the %llu MB it may use - taking nothing new in "
                                   "(new connections wait, publishes are refused 0x97 or dropped at QoS 0) until under %lld%%\n",
                                   held >> 20, percent, memoryBudget >> 20, guardPercent - 10);
            } else if (server.overloaded() && percent + 10 < (unsigned long long)guardPercent) {
                server.overloaded(false);
                diagnostics::warning("server", "no longer overloaded: %llu MB held (%llu%%) - taking connections and publishes "
                                     "again; %llu publish(es) were refused or dropped meanwhile\n",
                                     held >> 20, percent, (unsigned long long)server.status().total.overloadRefused);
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
    diagnosticsLog.stop();     // last: what the shards said on the way out is written
    return 0;
}

#else

int cmdServe(int, char**) {
    std::fprintf(stderr, "modbee-mqtt serve: this build has no server tier (Linux only)\n");
    return 2;
}

#endif
