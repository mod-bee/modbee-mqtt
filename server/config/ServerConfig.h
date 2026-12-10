// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// modbee.yaml: what `modbee-mqtt serve` runs and `modbee-mqtt check` validates.
//
// THE FILE IS THE DEFAULT; THE ENVIRONMENT WINS. Every scalar in the schema
// can be set by an environment variable named after its path - upper case,
// '-' and '.' as '_', list indices as numbers:
//
//     kafka.clusters[0].bootstrap-servers  ->  MODBEE_KAFKA_CLUSTERS_0_BOOTSTRAP_SERVERS
//
// which is how a Compose file or a Kubernetes manifest configures a container
// without rewriting the file. A list of scalars (topic filters) is set by one
// variable, comma-separated. A list of MAPPINGS comes from the file only: the
// environment can change a mapping, not invent one.
//
// SECRETS NEVER NEED TO BE IN THE FILE. Wherever a key is a secret
// (`password`), `<key>-file` names a file holding it, and the environment
// variable `<NAME>_FILE` does the same - Docker's convention for secrets.
//
// EVERY PROBLEM IS REPORTED, WITH ITS LINE. Loading does not stop at the first
// mistake: an operator fixing a file wants the whole list, each with where it
// is. An unknown key is an error, because a misspelt key that is silently
// ignored is a setting that silently is not set.

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

struct ConfigProblem {
    size_t line = 0;          // 1-based; 0 when it is not about one place in the file
    size_t column = 0;
    std::string path;         // "kafka.mqtt-to-kafka[0].kafka-acks"
    std::string message;
    bool warning = false;     // reported, but the file still loads
};

// --- broker: ---------------------------------------------------------------

// A named listener (broker.listeners): TLS on a port of its own, with its own
// client CA and its own cap on connections, counted apart from max-connections
// (ShardedNamedListener). The same as `serve --listener`.
struct NamedListenerSection {
    std::string name;
    uint16_t port = 0;
    std::string certificateFile, keyFile, clientCaFile;
    std::string certificatePem, keyPem, clientCaPem;   // text wins over a path, as for broker.tls
    std::string clientCertificates = "required";       // with a client CA: required or optional
    long long maxConnections = 1000;                   // whole server, through this listener
};

struct BrokerSection {
    std::string address = "0.0.0.0";
    bool plain = true;                 // the plain-TCP listener
    uint16_t port = 1883;
    // The TLS listener: on when the file has a `tls:` section, or when a
    // certificate and its key are given as PEM text (below).
    bool tls = false;
    uint16_t tlsPort = 8883;
    std::string certificateFile, keyFile, clientCaFile;
    // The same material as PEM TEXT rather than paths - cert-pem, key-pem,
    // client-ca-pem - set from the settings database (config.set) or the
    // environment. Text wins over a path, as every stored setting wins over
    // the file. While the server runs, a change to these is applied to the
    // listeners at once (server/auth/TlsSettings.h); nothing restarts.
    std::string certificatePem, keyPem, clientCaPem;
    // With a client CA: "required" - every client must present a certificate
    // it signed (the default) - or "optional": one is asked for and verified
    // when offered, and a client that offers none logs in as usual.
    std::string clientCertificates = "required";
    size_t shards = 0;                 // 0: one per core
    // THE MEMORY THIS SERVER MAY USE: bytes ("512MB", "2GB") or a share of
    // what it detects ("25%" of its container's limit, else the machine's).
    // "": all it detects. Every default below marked "auto" is sized from it,
    // and the memory guard (memory-limit-percent) is a percent of it - a
    // gateway's broker sharing a container with its core and drivers is
    // given its part, not the whole.
    std::string memory;
    // AUTO (-1): from the memory (16 kB a connection, the TLS ones and their
    // queues on average; an idle plain one is about 2.4 kB), and never more
    // than the open files the process may hold (raised to its hard limit at
    // start) leave room for.
    long long maxConnections = -1;     // whole server
    // New connections taken a second, whole server (ShardedBrokerConfig::
    // connectRate); 0 (the default): no fixed rate - paced by load
    // (max-connecting) instead.
    long long maxConnectRate = 0;
    // PACED BY LOAD: connections taken but not yet answered - their TLS
    // handshake, their CONNECT, their login asked of an authority - at most
    // this many at once; the rest wait in the kernel's backlog (a client sees
    // a slower connect, not a refusal). As fast as the server answers them,
    // and slower when it is busy, its authority slow or its memory high (the
    // memory guard holds them all). Auto (-1): 256 a usable CPU, at least 256.
    // Named listeners have their own room and are not held by it.
    long long maxConnecting = -1;
    // FULL, AND SAYING SO: connections being told the server is full (0x89,
    // 3 at 3.1.1) at once, whole server, split between shards. Each is
    // accepted, its CONNECT read, answered and closed, so a storm past
    // max-connections is answered rather than left in the kernel's backlog.
    // Auto (-1): 32 a usable CPU, at least 32.
    long long maxRefusing = -1;
    // Milliseconds one of those has to send its CONNECT (TLS included) before
    // it is closed: a client slow to sign in never holds up the answers to
    // the rest. Never more than connect-timeout.
    long long refuseTimeoutMs = 2000;
    // THE LISTEN BACKLOG: connections the kernel holds completed for each
    // listening socket until the server accepts them - the rest of a
    // connection storm waits there while the server answers those before it.
    // Past it the kernel drops new ones, and the clients see a slow connect
    // or a reset, never a reason. The kernel cuts it to its own limit (Linux
    // net.core.somaxconn), and a value it cuts is said at the start. Auto
    // (-1): every connection the server may hold.
    long long listenBacklog = -1;
    // QoS 1 and 2 PUBLISHes a client may have unacknowledged towards us, stated
    // in CONNACK and enforced (0x93). 1024: on a server of several shards an
    // acknowledgement waits for the others, so a client pipelining a burst
    // has more in flight than on one - and a widely used client library does
    // not keep to the limit, so the library's 32 disconnected it.
    long long receiveMaximum = 1024;
    // Topic aliases a client may use towards us, stated in CONNACK and
    // enforced (0x94): up to MQTT_MAX_ALIASES (256), 0 for none. 64 - a
    // Sparkplug gateway's data topics, its own and one per device.
    long long topicAliasMaximum = 64;
    long long maxSessions = 0;         // 0: = maxConnections
    // The room kept at start for every named listener together: their
    // connections and the sessions their clients make, apart from the above.
    // Auto (-1): a tenth of max-connections' auto, at least 100.
    long long maxListenerConnections = -1;
    std::vector<NamedListenerSection> listeners;
    // The largest packet taken: a Sparkplug birth of tens of thousands of
    // metrics is megabytes. Buffers start small and grow only for a packet
    // that needs it (reserve-up-front off), so the ceiling costs nothing idle.
    uint32_t maxPacket = 16777216;
    size_t queue = 1000;               // messages held per session (its slots grow as a backlog needs)
    // And the bytes they may hold: one session's queue, and every session's
    // together (the whole server; split evenly between shards). 0 = no cap;
    // -1 (queue-bytes-total's default) = a quarter of the memory the server
    // may use (its container's limit, else the machine's).
    long long queueBytes = 16777216;
    long long queueBytesTotal = -1;
    // Subscriptions per session. Slots grow sixteen at a time as a session
    // subscribes, so the ceiling costs a device with three filters nothing.
    size_t subscriptions = 1024;
    // The server's own connections to itself (a Sparkplug host on this_server,
    // a consumer group's connection held back while its application is
    // behind) queue deeper than any device, on a budget of their own:
    // messages, and bytes (-1: a quarter of the memory the server may use, at
    // least 256 MB). Their subscriptions are not limited.
    long long internalQueue = 1000000;
    long long internalQueueBytes = -1;
    // Messages one shard may hold for the others at once (each ring between
    // two shards gets its share); full, a shard stops reading publishes until
    // there is room - counted as ring-full.
    long long mailbox = 262144;
    // THE MEMORY GUARD: past this percent of the memory the server may use
    // (its container's limit, else the machine's) it takes nothing new in -
    // no connection, no publish (QoS 1/2 refused 0x97, QoS 0 dropped), all
    // counted - until it is ten points under again, while acknowledgements
    // and deliveries go on and the queues drain. 0: off.
    long long memoryLimitPercent = 85;
    // How long the memory must stay past the guard before it acts, and under
    // it again before it lets go (ms): a moment's spike - a large message
    // built and freed - is not an overload, and a guard that acted on each
    // turned a server on and off every second or two. Past it in its
    // container by ten points more, the kernel's limit near, it acts at once.
    long long memoryGuardMs = 1000;
    // HELD, NOT GROWING: after holding this long (ms) with the memory no
    // higher, the guard lets go - retained messages and connected sessions
    // are kept on purpose and do not drain, and a guard waiting for them held
    // for ever - and takes hold again only once the memory grows
    // memoryGuardRegrowPercent points past where it let go (or the container
    // nears the kernel's limit). 0: it waits until the memory falls.
    long long memoryGuardSteadyMs = 60000;
    long long memoryGuardRegrowPercent = 5;
    // Logins still let in while the guard holds, beside the server's own and
    // every admin login: names, exactly.
    std::vector<std::string> overloadExemptLogins;
    // Woken from idle by a message, a shard waits this long (microseconds)
    // before it works, so a pass takes what arrived meanwhile: half the CPU
    // at moderate loads for a fraction of a millisecond. 0: every message
    // the moment it arrives, the lowest latency and the most CPU.
    long long batchUs = 200;
    // The longest a disconnected session (and its queued messages) is kept, in
    // seconds, whatever an MQTT 5 client asks for. 4294967295 = until the
    // broker restarts (sessions are held in memory).
    long long maxSessionExpiry = 3600;
    // Seconds a connection has to send its CONNECT (a TLS handshake included)
    // before it is closed: how long a socket that never signs in holds a slot.
    long long connectTimeout = 10;
    // The longest Keep Alive a client may use, in seconds; 0 = whatever it
    // asks, including 0 - never timed out for silence.
    long long maxKeepAlive = 0;
    // Retained topics the server keeps. Every shard holds all of them (a
    // retained message must reach a subscriber on any shard), so the memory
    // is this times the shard count: about 216 bytes a slot, reserved at
    // start, plus each message's topic and payload once stored. Auto (-1): a
    // sixteenth of the memory, for those slots and half a kilobyte each.
    long long maxRetained = -1;
    bool pinThreads = false;
    long long statusEvery = 5;         // seconds between status lines; 0 off
};

// --- kafka: ----------------------------------------------------------------

struct KafkaClusterConfig {
    std::string id;
    std::string bootstrapServers;      // "host:port,host:port"
    bool tls = false;
    std::string caFile, certificateFile, keyFile;
    bool verifyHostname = true;
    std::string mechanism = "none";    // none | plain | scram-sha256 | scram-sha512 | oauthbearer
    std::string username, password;
    std::string passwordFile;          // where `password` was read from, when it was
    // Anything else, handed to librdkafka exactly as written ("linger.ms").
    std::vector<std::pair<std::string, std::string>> properties;
    // Seconds Kafka may be unreachable before the pipe's health says stalled.
    uint32_t downAfterSeconds = 30;
    size_t line = 0;
};

enum class KafkaKeyMode : uint8_t {
    Topic,      // the MQTT topic (default): one topic's messages stay in order
    ClientId,   // the publisher: one device's messages stay in order (Sparkplug)
    None,       // no key: spread over partitions
    Template,   // keyTemplate, with ${MQTT_TOPIC}, ${MQTT_CLIENTID}, ${MQTT_TOPIC_LEVEL_n}
};

// One Kafka header a mapping writes: a placeholder for part of the MQTT
// message ("mqtt-topic"), or a fixed name and value.
struct KafkaHeaderSpec {
    std::string name;
    std::string value;                 // fixed headers only
    bool fixed = false;
};

struct MqttToKafkaConfig {
    std::string id;
    std::string cluster;
    std::vector<std::string> filters;  // MQTT topic filters, wildcards allowed
    std::string kafkaTopic;
    int acks = -1;                     // -1 all, 0 zero, 1 one
    size_t maxRecordBytes = 1048576;
    KafkaKeyMode key = KafkaKeyMode::Topic;
    std::string keyTemplate;
    bool allHeaders = false;           // every mqtt-* placeholder: the lossless envelope
    std::vector<KafkaHeaderSpec> headers;
    bool uniform = false;              // partition-strategy: uniform (ignore the key)
    bool acknowledgeOnKafka = true;    // PUBACK when Kafka has it; false: when routed
    // Not in the file - what a connection whose link is Kafka (server/kafka/
    // KafkaLinks) asks of its private pipe: filters NOT carried (a host's
    // STATE, kept on MQTT), and how long a record may wait for Kafka
    // (0: until it is there; -1: the producer's 30 s).
    std::vector<std::string> excludeFilters;
    int messageTimeoutMs = -1;
    // A link's own out-mapping carries only what a client publishes on the
    // link's broker, never a message its in-mapping read from Kafka. Without
    // it, a link reading one topic and writing another writes every record it
    // reads to the far broker, which publishes it and - copying everything it
    // carries - writes it back to the topic the link reads: a loop.
    bool skipFromKafka = false;
    size_t line = 0;
};

struct KafkaToMqttConfig {
    std::string id;
    std::string cluster;
    std::vector<std::string> kafkaTopics;
    std::string kafkaTopicPattern;     // a librdkafka regex ("^plant\\..*"), instead of a list
    std::vector<std::string> mqttTopics;   // templates: ${KAFKA_TOPIC}, ${KAFKA_KEY}; several multicast
    bool fromHeaders = false;          // topic, QoS, retain and properties from the mqtt-* headers
    uint8_t qos = 1;
    bool retain = false;
    std::string group;                 // default modbee-<id>-group
    // MQTT 5 properties the messages are published with.
    std::string contentType;
    std::string responseTopic;
    bool hasPayloadFormat = false;
    uint8_t payloadFormat = 0;
    bool hasMessageExpiry = false;
    uint32_t messageExpiry = 0;
    std::vector<std::pair<std::string, std::string>> userProperties;
    // A record older than this (seconds, by its Kafka timestamp) is dropped,
    // never published: a command queued during an outage must not reach a
    // device hours later. 0 publishes records of any age.
    uint32_t maxAgeSeconds = 60;
    // Seconds a partition may wait with records it has not read - or the
    // mapping go without every partition - before it is stalled, recovered
    // and reported (docs/kafka.md, "When it stops reading").
    uint32_t stallAfterSeconds = 30;
    // Several servers read with this group, so this one holding only some of
    // the partitions is normal.
    bool sharedGroup = false;
    // A record the broker cannot take because every session it reaches has a
    // full queue: dropped (and counted) - the default - or WAITED FOR
    // (`when-full: wait`): its partition stops there and reads on once the
    // sessions have room, so Kafka holds what they are behind by. Waiting
    // stops the partition for every subscriber, so it suits a mapping whose
    // records go to one consumer - a Kafka link's connection always waits.
    bool waitWhenFull = false;
    // Not in the file: a record whose mqtt-link header is this is one the
    // link wrote itself, and is not read back (Kafka's No Local).
    std::string skipLink;
    size_t line = 0;
};

// --- metrics: ---------------------------------------------------------------

struct MetricsSection {
    bool enabled = false;              // a metrics: section turns it on, or any of its settings (MODBEE_METRICS_PORT)
    std::string address = "0.0.0.0";
    uint16_t port = 9464;              // Prometheus's registry convention for exporters
};

// --- events: ------------------------------------------------------------------
//
// Publish what clients do - connect, go, subscribe, unsubscribe - on
// $modbee/events/... (server/events/BrokerEvents.h). A Kafka mapping with the
// filter "$modbee/events/#" makes them durable.
struct EventsSection {
    bool enabled = false;              // an events: section turns it on
};

// --- diagnostics: -------------------------------------------------------------
//
// The diagnostics log (server/diagnostics/DiagnosticsLog.h): what happened to
// whom, kept in its own SQLite file for a week. On by default.
struct DiagnosticsSection {
    bool enabled = true;
    // "": diagnostics.db in the data folder (serve --data), or beside the
    // login database, or in /var/lib/modbee when that folder is there.
    std::string file;
    long long keepDays = 7;            // 0: no age limit
    long long maxSizeMb = 100;         // the file stays under this; the oldest entries make room
    long long maxRows = 1000000;       // 0: no row limit
    long long writeEveryMs = 10000;    // written in batches at most this often (each commit is 30-40 kB on the disk)
    // Connects, disconnects and subscriptions are kept in memory only (the
    // newest this many of every kind); what goes to the file is backed off: the
    // same again within a minute counted, and at most disk-per-minute a minute.
    long long memoryEntries = 20000;
    long long diskPerMinute = 120;     // 0: no per-minute limit
    bool activityOnDisk = false;       // connects, disconnects, subscriptions to the file too
};

// --- retained: ---------------------------------------------------------------
//
// Where retained messages are kept AS WELL AS memory, so a restart does not
// lose them. Memory alone is the default, as for every broker built on the
// library; `file` and `kafka` are for a server.
enum class RetainedStore : uint8_t {
    Memory,     // nothing outlives the process
    File,       // a snapshot file, written a few seconds after a change and at shutdown
    Kafka,      // a compacted Kafka topic, written as each change happens
};

struct RetainedSection {
    RetainedStore store = RetainedStore::Memory;
    // Retained messages are always held in memory, and by default only there
    // (store: memory): nothing written, none after a restart.
    // store: file - the topics changed since the last save are written this
    // long after the first change (each once, however often it changed), and
    // everything at a clean stop: 60 s, or 600000 (10 minutes), 1800000
    // (30 minutes). A crash loses at most this much of the changes.
    long long saveAfterMs = 60000;
    // store: kafka - how long the server waits at start to read the topic
    // back before it gives up (a large compacted topic takes a while).
    long long kafkaLoadSeconds = 300;
    std::string file = "/var/lib/modbee/retained.db";
    std::string topic = "modbee-retained";
    std::string cluster;               // empty: the only cluster
};

// --- sessions: ----------------------------------------------------------------
//
// Where persistent sessions are kept AS WELL AS memory - their subscriptions,
// the QoS 1 and 2 messages owed to them, and the Wills of connected clients -
// so a restart, or the process being killed, loses none of them
// (server/sessions/SessionKeeper.h). Memory alone is the default.
enum class SessionStore : uint8_t {
    Memory,     // nothing outlives the process
    File,       // one SQLite file per shard, written as each change happens
};

struct SessionsSection {
    SessionStore store = SessionStore::Memory;
    std::string directory = "/var/lib/modbee/sessions";
    // sync: full - every commit reaches the disk before the PUBACK, which
    // survives the power going; normal (the default) survives the process
    // being killed.
    bool syncFull = false;
    // WRITTEN ONLY IF IT WAITS: a consumer group's message, or an edge node's
    // live value, goes to the disk once it has waited this long unconfirmed -
    // one confirmed sooner, as nearly every one is, never does. A power cut
    // loses at most this much of what was unconfirmed. sync: full writes
    // everything at once instead.
    // (sync: full writes what a client handed us at once instead; an edge
    // node's own live values follow write-after-ms under either.)
    long long writeAfterMs = 5000;
    // The consumer groups' file written at most once in this many ms, what
    // changed meanwhile written together: each write rewrites every page it
    // touches, so a write a message - a group nobody reads, keeping its
    // newest on disk - wrote ten times the bytes it kept. Auto (-1): 200, or
    // 0 with sync: full, where a publisher's acknowledgement waits for the
    // write. 0: each change as soon as it is due.
    long long writeBatchMs = -1;
    // A kept group's messages waiting for the disk, past which the groups
    // take no more until it catches up (MB). Auto (-1): an eighth of the
    // memory, at least 16.
    long long writeBehindMb = -1;
    // What managed connections' store and forward and edge nodes' history
    // hold in memory before the disk - each value at what holding it costs -
    // past which the oldest are written at once (MB). Auto (-1): a sixteenth
    // of the memory, at least 4.
    long long outboxMemoryMb = -1;
};

// --- authentication: ---------------------------------------------------------
//
// Who may connect over MQTT. Empty: anyone - right on a closed network, and
// the library's default. Any account at all: every CONNECT must log in as one
// of them, with its password.
struct MqttAccount {
    std::string username;
    std::string password;
};

// --- authentication: authority: ----------------------------------------------
//
// Logins decided by the APPLICATION, over the Application API (api:), instead
// of a login database: every CONNECT not a fixed login is asked of it once and
// the answer kept (server/api/Authority.h). An authority: section turns it on.
// sparkplug: Sparkplug B the server does itself.
struct SparkplugSection {
    bool aware = false;          // keep every birth on $sparkplug/certificates/... (Sparkplug Aware)
    // The most live values an edge node's replay window grows to, held until
    // their delivery is proven (40 bytes each). 0: sized from the server's
    // memory (a 64th of it); an edge node's own replay_window overrides it.
    long long replayWindowMax = 0;
    // The offline nodes a Sparkplug host in the server remembers - their
    // births, names and last values - at most; past them the one offline
    // longest is let go (a node that comes back births again). 0: sized from
    // the server's memory (a 64th of it, 16 kB a node).
    long long offlineNodesMax = 0;
};

struct AuthoritySection {
    bool enabled = false;
    long long timeoutMs = 2000;          // a CONNECT asked waits this long for an answer
    long long staleForSeconds = 86400;   // an expired answer still serves this long while the application is away
    long long cacheSize = -1;            // answers kept, whole server; auto: a sixteenth of the memory, 256 B each
    long long maxPending = -1;           // CONNECTs waiting for an answer at once, whole server; auto: max-connecting
};

struct AuthenticationSection {
    // From `username`/`password` (MQTT_USERNAME / MQTT_PASSWORD in .env) and
    // `users:`. With a database they are fixed logins beside it, and the
    // first - username/password - is the ADMIN.
    std::vector<MqttAccount> accounts;
    bool hasAdmin = false;               // accounts[0] came from username/password

    // Device logins in a SQLite file, changed live - added, removed,
    // provisioned - through the admin topics and `modbee-mqtt user` / `modbee-mqtt key`.
    std::string database;

    // A client certificate the TLS listener verified IS the login: the login
    // is its subject's CN, and no password is asked for (docs/logins.md).
    // Needs the database, whose logins it names.
    bool certificateLogin = false;

    // What a database login with no publish / subscribe rules may use:
    // "all" (the default) every topic but the $ ones, as a broker without
    // per-login rules; "none" nothing - a login uses only the topics its rules
    // name, for a broker shared by several customers.
    std::string defaultTopics = "all";

    // What one login may hold, admins excepted: sessions (client
    // identifiers), and retained topics. 0 = no limit (the default): a fleet that shares one login -
    // hundreds of Sparkplug nodes, say - was refused past 8 a shard, a total
    // that hung on the shard count and the hash of each client id. For a
    // broker shared by several customers. Per shard.
    long long maxSessionsPerLogin = 0;
    long long maxRetainedPerLogin = 0;
    // The shortest key a person may type for a site key (key.create "key"), in bytes.
    long long minKeyLength = 16;

    AuthoritySection authority;
};

// --- api: ---------------------------------------------------------------------
//
// The Application API (proto/modbee/app/v1/app.proto): how an application -
// not a device - talks to the server. gRPC on a local socket, and optionally on
// TCP, which must have TLS and a token.
// tcp://127.0.0.1:7660, tcp://localhost:..., tcp://[::1]:...: reachable from
// this machine only.
inline bool apiAddressIsLoopback(const std::string& address) {
    if (address.compare(0, 6, "tcp://") != 0) return false;
    const std::string host = address.substr(6, address.rfind(':') == std::string::npos ? std::string::npos
                                                                                      : address.rfind(':') - 6);
    return host.compare(0, 4, "127.") == 0 || host == "localhost" || host == "[::1]";
}

struct ApiSection {
    std::vector<std::string> grpc;       // "unix:/run/modbee/api.sock", "tcp://0.0.0.0:7660"
    std::string tlsCert, tlsKey, tlsClientCa;   // PEM files, for tcp://
    // A token every call must carry ("authorization: Bearer ..."): api.token,
    // or api.token-file - and MODBEE_API_TOKEN or MODBEE_API_TOKEN_FILE.
    std::string token;
    // TCP without TLS on an address other machines could reach, the token
    // still required: for a port only published on 127.0.0.1, or a private
    // network (a Docker network beside the platform).
    bool plain = false;
    long long maxQueued = -1;            // per consumer group: past it, the group refuses; auto: an eighth of the memory, 1 kB each
    long long maxMessageMb = 64;         // the largest gRPC message a call sends or receives, MiB
    long long memoryMb = -1;             // what calls in progress may hold (gRPC's quota), MiB; -1: a quarter of broker.memory, at least 32; 0: no quota
    // What every consumer group holds together, MiB: past it a group is full,
    // as at max-queued (on_full). -1: an eighth of broker.memory; 0: no cap.
    long long groupMemoryMb = -1;
    // What the consumer groups that keep when full (on_full: keep, the
    // default) may hold ON DISK together past their memory share, MiB: each
    // its share (this divided among the named groups) or its own
    // max_disk_bytes; past it a group drops its oldest. Only where groups are
    // kept (sessions: store: file). -1: a tenth of the free space where the
    // sessions are, at most 4096 MiB; 0: nothing on disk (an SD card or eMMC).
    long long groupDiskMb = -1;
    // Consume streams opened a second, the whole server's and one client's
    // (its address): past them an open is answered RESOURCE_EXHAUSTED, to
    // come back later. -1: 100 a CPU, and a fifth of that a client; 0: no limit.
    long long consumeOpens = -1, consumeOpensPerClient = -1;
    // Sparkplug calls that carry an edge node's declarations (PutEdgeNode,
    // GetEdgeNode, ListEdgeNodes, PutDevice, ListNodes) run at once; past it a
    // call is answered RESOURCE_EXHAUSTED with when to come back. -1: one a CPU,
    // at least 2; 0: no limit.
    long long largeCalls = -1;
    long long batchUs = 1000;            // a Consume stream's sender waits this long (us) for more before it writes
    std::string stateDirectory = "/var/lib/modbee";   // managed connections are kept here
    // The REST surface, /v1/..., on the metrics listener: off a loopback
    // address only with the token.
    bool rest = false;
};

struct ServerConfig {
    BrokerSection broker;
    MetricsSection metrics;
    EventsSection events;
    DiagnosticsSection diagnostics;
    SparkplugSection sparkplug;
    RetainedSection retained;
    SessionsSection sessions;
    AuthenticationSection authentication;
    ApiSection api;
    std::vector<KafkaClusterConfig> clusters;
    std::vector<MqttToKafkaConfig> toKafka;
    std::vector<KafkaToMqttConfig> fromKafka;

    const KafkaClusterConfig* cluster(const std::string& id) const {
        for (const KafkaClusterConfig& c : clusters) if (c.id == id) return &c;
        return nullptr;
    }
};

// Where environment overrides come from. getenv by default; tests supply
// their own.
typedef const char* (*ConfigEnvFn)(void* context, const char* name);

struct ConfigSource {
    std::string name = "modbee.yaml";  // for messages
    ConfigEnvFn env = nullptr;         // null: the process environment
    void* envContext = nullptr;
};

// Parses and validates. True when there are no errors (warnings allowed);
// `problems` lists every error and warning, in file order.
bool loadServerConfig(const std::string& yamlText, const ConfigSource& source,
                      ServerConfig& out, std::vector<ConfigProblem>& problems);

// Reads the file first; a file that cannot be read is one problem.
bool loadServerConfigFile(const std::string& path, ServerConfig& out,
                          std::vector<ConfigProblem>& problems);

// "modbee.yaml:12:5: kafka.mqtt-to-kafka[0].kafka-acks: expected ..."
std::string describe(const ConfigProblem& problem, const std::string& fileName);

// --- Settings kept in the database ---------------------------------------------
//
// THE FILE IS THE BOOTSTRAP; THE DATABASE CAN HOLD THE REST. A server with a
// login database keeps its settings beside the logins, changed over MQTT
// ($modbee/admin config.*): a whole document that replaces the file, and
// per-setting overrides named by path ("broker.port"). The ENVIRONMENT STILL
// WINS over both - a setting pinned by a variable is reported as pinned - and
// an override goes through exactly the loader and validator the file does.
struct StoredSettings {
    bool hasDocument = false;
    std::string document;                                        // YAML, like modbee.yaml
    std::vector<std::pair<std::string, std::string>> overrides;  // path -> value
    // `serve --set path=value`: a flag, so over the environment as well.
    std::vector<std::pair<std::string, std::string>> flags;
};

struct EffectiveConfigInfo {
    // Environment variables that set something (they win over the database).
    std::vector<std::string> pinned;
};

// The file (or the stored document in its place), with the stored overrides
// under the environment. An override for a path the schema does not have is an
// error, like a misspelt key in the file.
bool loadEffectiveConfig(const std::string& fileText, const std::string& fileName,
                         const StoredSettings& stored, ServerConfig& out,
                         std::vector<ConfigProblem>& problems, EffectiveConfigInfo* info = nullptr);

// "broker.tls.port" -> "MODBEE_BROKER_TLS_PORT"
std::string configEnvironmentName(const std::string& path);

// --- The kafka: section on its own ---------------------------------------------
//
// What the Application API changes live (Kafka.PutCluster ...), and keeps in
// the state directory as kafka.json. The section is WRITTEN BACK AS TEXT and
// read by the same loader as modbee.yaml, so a change made over the API meets
// exactly the rules the file does - one copy of them. The text is JSON, which
// is YAML.
std::string renderKafkaSection(const std::vector<KafkaClusterConfig>& clusters,
                               const std::vector<MqttToKafkaConfig>& toKafka,
                               const std::vector<KafkaToMqttConfig>& fromKafka);

// Reads one back: clusters and mappings into `out`, nothing else, and no
// environment variables (they set the file's values, not these). False with
// every problem in `error`, one per line.
bool loadKafkaSection(const std::string& text, ServerConfig& out, std::string& error);

// broker.memory as bytes: "" the `detected` itself; "N%" that share of it;
// bytes with an optional unit (512MB, 2GB; powers of 1024). False, with why,
// for anything else or under 64 MB.
bool memoryBudget(const std::string& text, unsigned long long detected, unsigned long long& out, std::string& error);

// The placeholders a mqtt-to-kafka `headers:` list may name, and that
// `headers: all` writes. Null-terminated.
extern const char* const kMqttHeaderPlaceholders[];
