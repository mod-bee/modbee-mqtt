// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#pragma once

// =============================================================================
// MQTT CONNECTIONS THE SERVER KEEPS FOR THE APPLICATION (Application API:
// Connections)
// =============================================================================
//
// Another broker - a customer's, the platform's for a gateway's uplink, one a
// Sparkplug host or edge node lives on - reached by the server's own MQTT
// client, so the application needs no MQTT library and the connection stays
// up while the application restarts.
//
//   FAILOVER       `servers` in order of preference: an attempt that fails
//                  moves to the next; on any but the first, the first is
//                  checked every `primaryCheckSeconds` and gone back to once
//                  it answers
//   KEPT           the connections are written to a file in the server's data
//                  directory and opened again at start
//   IN             the messages it receives go to the consumer groups opened
//                  on it (AppHub), which subscribe it to their filters
//   OUT            a publish on it is answered when the remote broker has
//                  taken it - its PUBACK/PUBCOMP for CONFIRM_DELIVERED
//   WHEN ASKED     a connection that drops waits for reconnect() - with a new
//                  Will if it brings one (a Sparkplug edge node's NDEATH
//                  carries a new bdSeq each session)
//
// One thread owns every client (the library's MqttClient, single-threaded and
// non-blocking); calls from the API reach it through a queue.

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <memory>
#include <unordered_map>
#include <vector>

#include "AppHub.h"
#include "ConnectionOutbox.h"
#include "WakeSignal.h"
#include "sparkplug/MqttSparkplugTypes.h"
#include "sparkplug/MqttSparkplugValue.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

struct AppEndpoint {
    std::string host;
    uint16_t port = 0;           // 0: 1883, or 8883 with TLS
};

// A connection whose link is Kafka: its client is connected to a broker of
// its own, inside this server, which a Kafka pipe of its own bridges to these
// topics in the envelope (server/kafka/KafkaEnvelope.h) - so everything a
// connection does works on it unchanged. AppKafkaLinks makes that broker.
struct AppKafkaLinkSpec {
    std::string cluster;                   // "": the only one there is
    std::vector<std::string> inTopics;     // read from
    std::string inPattern;                 // a regular expression, instead
    std::string outTopic;                  // written to; "": nothing is
    std::string key;                       // topic ("") | clientid | none | a template
    std::string consumerGroup;             // "": modbee-conn-<id>
    // An MQTT connection carrying a Sparkplug host's STATE on this one -
    // Kafka has no Will. spBv1.0/STATE/# is then not written to Kafka.
    std::string stateConnection;
    // Its sizes; 0: the default (KafkaLinks.cpp).
    uint32_t maxMessageBytes = 0;
    uint64_t queueMessages = 0, queueBytes = 0;
    uint32_t receiveMaximum = 0, maxRetained = 0;
    uint32_t messageBytes() const { return maxMessageBytes ? maxMessageBytes : 1048576u; }
};

struct AppKafkaLinkStatus {
    bool reachable = false;
    uint64_t recordsOut = 0, recordsOutFailed = 0;   // Kafka has them; refused or given up
    uint64_t recordsIn = 0, recordsInInvalid = 0;    // read and handed on; could not be
    uint64_t recordsInRefused = 0;                   // the connection's broker could not take them: dropped
    bool waitingForRoom = false;                     // reading stopped until the connection catches up
    uint64_t roomWaits = 0;                          // times it stopped so
    int64_t lag = -1;                                // records not read yet; -1 not known
    bool reading = false;                            // its partitions fetched at a position: what comes, it reads
    uint64_t held = 0;                               // publishes on it waiting for Kafka now
};

struct AppConnectionSpec {
    std::string id;
    std::vector<AppEndpoint> servers;
    // A connection to this server itself, as one of its own clients: no
    // servers needed (reachThisServer() says where, and with what login).
    // What a Sparkplug host or edge node on the server's own devices runs on.
    bool thisServer = false;
    // Kafka as the link instead (AppKafkaLinkSpec): no servers either.
    bool kafka = false;
    AppKafkaLinkSpec link;
    std::string clientId;
    bool hasUsername = false;
    std::string username;
    bool hasPassword = false;
    std::string password;        // never read back
    bool tls = false;
    std::string caPem;           // "" the system's trust store
    std::string serverName;      // SNI and the name checked; "" the endpoint's host
    std::string certificatePem, keyPem;   // mutual TLS; the key never read back
    uint8_t protocol = 5;
    uint32_t keepaliveSeconds = 30;
    bool cleanStart = false;
    uint32_t sessionExpirySeconds = 0;
    bool hasWill = false;
    AppPublish will;
    bool reconnectWhenAsked = false;
    uint32_t primaryCheckSeconds = 60;
    // MQTT 5 CONNECT: the Will's delay (its properties are will.properties),
    // and what this end will take (0: the protocol's defaults).
    uint32_t willDelaySeconds = 0;
    uint16_t receiveMaximum = 0, topicAliasMaximum = 0;
    uint32_t maximumPacketSize = 0;
    // A slow link's timings (0: the defaults): how long a connect - DNS, TCP,
    // TLS and the CONNACK - may take (30 s), and how long an acknowledgement
    // is waited for before the message counts as lost (twice the keep-alive,
    // at least 120 s - a message waits behind others on a slow link, and
    // giving up early sends it again on a link that was only busy).
    uint32_t connectTimeoutSeconds = 0;
    uint32_t ackTimeoutSeconds = 0;
    // STORE AND FORWARD (ConnectionOutbox): every publish on it kept on disk
    // until the other broker has acknowledged it, whether it is up or not.
    bool storeAndForward = false;
    uint64_t storeMaxMessages = 100000;
    uint32_t storeWindow = 256;            // kept messages in flight to the other broker at once
    uint32_t maxQueuedOperations = 4096;   // the client's queue of what waits to be sent
    uint64_t storeMaxBytes = 64ull << 20;
    bool storeDropOldest = false;           // full: give up the oldest; otherwise refuse the new one (0x97)
};

enum class AppConnectionState : uint8_t { Connecting, Connected, Waiting, BackingOff, Refused };

struct AppConnectionInfo {
    AppConnectionSpec spec;      // as kept, the password and key left out
    AppConnectionState state = AppConnectionState::Connecting;
    uint32_t serverIndex = 0;
    bool sessionPresent = false;
    std::string lastError;
    int64_t sinceMs = 0;
    uint64_t messagesIn = 0, messagesOut = 0;   // out: published, by anything on it
    uint64_t bytesIn = 0, bytesOut = 0;         // every MQTT packet whole
    uint64_t outboundWaiting = 0;               // messages queued in its client, not written yet
    uint64_t outboundUnwrittenBytes = 0;        // bytes its socket has not taken yet
    uint64_t stored = 0, storedBytes = 0;   // held for the other broker now
    int64_t oldestStoredMs = 0;             // when the oldest of them was taken; 0: none
    uint64_t storedDropped = 0;             // given up to make room (store_and_forward.when_full)
    uint64_t storedExpired = 0;             // their Message Expiry Interval ran out while they waited
    AppKafkaLinkStatus link;                // spec.kafka: what its link is doing
    // Reading held back because a group on it that refuses when full is full
    // (AppHub::roomFor): the application is behind, and what it is behind by
    // waits at the other end. Now; times since it was made; for how long.
    bool readingHeld = false;
    uint64_t readHolds = 0, readHeldMs = 0;
    // Filters the other broker refused for a group on it, with why; and how
    // many refusals in all since the connection was made.
    std::vector<std::pair<std::string, std::string>> refusedSubscriptions;
    uint64_t subscriptionsRefused = 0;
    // Messages larger than the other broker's Maximum Packet Size: not sent.
    uint64_t droppedTooLarge = 0;
};

// "" when `id` is a Sparkplug id (group, node, device or host); else the
// refusal, naming it, what it is and why: `host_id "x" is 50 bytes; a Sparkplug
// id here is at most 127`.
std::string sparkplugIdRefusal(const char* what, const std::string& id);

// A Sparkplug B Host Application the server runs on one of its connections
// (the library's MqttSparkplugHost, sharing the connection's client): STATE
// born and died on it, every node's session followed - bdSeq, seq, aliases -
// and a rebirth asked for when a node's stream cannot be trusted: a gap that
// the reorder window did not close, data from a node with no birth, an alias
// no birth gave, a payload that does not decode, and every node when the
// host's own session begins - at most once a rebirthMinIntervalMs per node.
struct AppSparkplugHostSpec {
    std::string id;                        // this server's name for it
    std::string connection;                // the connection it runs on
    std::string hostId;                    // spBv1.0/STATE/<hostId>
    std::vector<std::string> groups;       // the groups it answers for; none: every group
    bool rebirthOnGap = true;
    uint32_t reorderTimeoutMs = 2000;      // how long a gap waits for the missing message
    uint32_t rebirthMinIntervalMs = 60000;
    uint32_t metricLimit = 1048576;        // metrics followed per node
};

struct AppSparkplugHostInfo {
    AppSparkplugHostSpec spec;
    bool online = false;                   // its STATE is born on a connection that is up
    size_t nodes = 0;
    uint32_t decodeFailures = 0;
    uint64_t rebirthsRequested = 0;
    uint64_t nodesRefused = 0, metricsRefused = 0;
    uint64_t nodesForgotten = 0;           // offline nodes let go past sparkplug.offline-nodes-max
};

// One metric a node's births declared, with the last value of a number or a
// bool (a host follows every metric's value; these are what it can say here).
struct AppSparkplugMetricInfo {
    std::string name, device;
    uint64_t alias = 0;
    bool hasAlias = false;
    uint32_t datatype = 0;
    enum Kind : uint8_t { None, Signed, Unsigned, Real, Boolean, Span } kind = None;
    int64_t i = 0;
    uint64_t u = 0;
    double d = 0;
    bool b = false;
    std::string bytes;                     // Span: text, bytes, an array's packed bytes, a DataSet or Template
    uint64_t at = 0;                       // the value's timestamp (ms since 1970)
    bool stale = false;                    // its node or device died since its birth
    uint64_t staleAt = 0;                  // when: the DDEATH's timestamp, or the host's time of the NDEATH
    int32_t quality = 0;                   // the last Quality its birth or data gave
    bool hasQuality = false;
};

struct AppSparkplugNodeInfo {
    std::string group, node;
    bool online = false;
    bool hasBdSeq = false, hasSeq = false;
    uint64_t bdSeq = 0;
    uint32_t lastSeq = 0;
    uint32_t messages = 0, gaps = 0, rebirthsRequested = 0;
    uint64_t offlineAt = 0;                // the host's UTC time of the NDEATH that took it offline
    std::vector<std::string> devices;
    std::vector<std::string> devicesOnline;
    std::vector<AppSparkplugMetricInfo> metrics;
    // The births its metrics come from, as they arrived: device "" the NBIRTH,
    // else that device's DBIRTH - every property they gave, for the API to read.
    std::vector<std::pair<std::string, std::string>> births;
};

// A Sparkplug B Edge Node the server runs on one of its connections (the
// library's MqttSparkplugNode, sharing the connection's client): NDEATH the
// connection's Will with a new bdSeq each session, births from what it
// declares (aliases its own), data as the application sets values -
// deadbands applied - a rebirth when a host asks, a primary host's STATE
// waited for. While it is not born, values set are kept on disk (the
// connections' outbox) and sent, oldest first, with is_historical once it is:
// Sparkplug's own store and forward. Every datatype, Templates' definitions
// in the NBIRTH. A declaration changed while it runs is published in the
// same session: a device's DDEATH and DBIRTH, or for the node's own metrics
// a rebirth.
struct AppSparkplugMetricDeclaration {
    std::string name, device;              // device "": the node's own
    uint32_t datatype = 0;
    bool writable = false;
    std::string units;
    bool hasRange = false;
    double low = 0, high = 0;
    double deadband = 0, deadbandPercent = 0;
    // What its births say beside engUnit, Quality and the range: the body of
    // an encoded PropertySet (keys, then values), as long as it is.
    std::string properties;
    bool historyFirst = false;             // what it kept goes before the rest
};

// A Template definition, published in the NBIRTH: `encoded` is its
// Payload.Template (is_definition true, no template_ref).
struct AppSparkplugTemplateDefinition {
    std::string name;
    std::string encoded;
};

// AN EDGE NODE'S DECLARATIONS, ONE BLOCK A DEVICE ("": the node's own),
// shared between copies of its spec. A gateway's node declares a hundred
// thousand points: every copy of them - a device put or deleted, its info read
// - was the whole list, tens of MB at a time on the manager's thread, while
// SetValues waited behind it and the memory guard saw the spike as an
// overload. Copying a spec now shares the blocks; changing one device makes
// that device's block anew (a block still shared is copied first). Iterated
// block by block, each in the order it was declared.
class AppSparkplugDeclarations {
public:
    using Block = std::vector<AppSparkplugMetricDeclaration>;

    class const_iterator {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = AppSparkplugMetricDeclaration;
        using difference_type = std::ptrdiff_t;
        using pointer = const AppSparkplugMetricDeclaration*;
        using reference = const AppSparkplugMetricDeclaration&;
        const_iterator(const AppSparkplugDeclarations* d, size_t block, size_t at) : _d(d), _block(block), _at(at) { skip(); }
        reference operator*() const { return (*_d->_blocks[_block].second)[_at]; }
        pointer operator->() const { return &**this; }
        const_iterator& operator++() {
            _at++;
            skip();
            return *this;
        }
        bool operator==(const const_iterator& o) const { return _block == o._block && _at == o._at; }
        bool operator!=(const const_iterator& o) const { return !(*this == o); }

    private:
        void skip() {
            while (_block < _d->_blocks.size() && _at >= _d->_blocks[_block].second->size()) {
                _block++;
                _at = 0;
            }
        }
        const AppSparkplugDeclarations* _d;
        size_t _block, _at;
    };

    const_iterator begin() const { return const_iterator(this, 0, 0); }
    const_iterator end() const { return const_iterator(this, _blocks.size(), 0); }
    size_t size() const { return _size; }
    bool empty() const { return _size == 0; }

    // Into its device's block, after the rest of it.
    void push_back(const AppSparkplugMetricDeclaration& m) {
        own(m.device).push_back(m);
        _size++;
    }
    void clear() {
        _blocks.clear();
        _index.clear();
        _size = 0;
    }
    // One device's, in order; empty when it declares none.
    const Block& of(const std::string& device) const {
        static const Block none;
        auto at = _index.find(device);
        return at == _index.end() ? none : *_blocks[at->second].second;
    }
    // Whether `other` holds this very block for `device` (a copy that has not
    // changed it): the same declarations, without comparing them.
    bool shares(const AppSparkplugDeclarations& other, const std::string& device) const {
        auto a = _index.find(device), b = other._index.find(device);
        if (a == _index.end() || b == other._index.end()) return a == _index.end() && b == other._index.end();
        return _blocks[a->second].second == other._blocks[b->second].second;
    }
    // `device`'s declarations become `metrics` (their device set to it); none: it has none.
    void replace(const std::string& device, Block metrics) {
        erase(device);
        if (metrics.empty()) return;
        for (AppSparkplugMetricDeclaration& m : metrics) m.device = device;
        _size += metrics.size();
        _index[device] = _blocks.size();
        _blocks.emplace_back(device, std::make_shared<Block>(std::move(metrics)));
    }
    void erase(const std::string& device) {
        auto at = _index.find(device);
        if (at == _index.end()) return;
        const size_t i = at->second;
        _size -= _blocks[i].second->size();
        _blocks.erase(_blocks.begin() + (long)i);
        _index.erase(at);
        for (auto& one : _index) {
            if (one.second > i) one.second--;
        }
    }

private:
    Block& own(const std::string& device) {
        auto at = _index.find(device);
        if (at == _index.end()) {
            _index[device] = _blocks.size();
            _blocks.emplace_back(device, std::make_shared<Block>());
            return *_blocks.back().second;
        }
        std::shared_ptr<Block>& block = _blocks[at->second].second;
        if (block.use_count() > 1) block = std::make_shared<Block>(*block);   // shared: copied first
        return *block;
    }

    std::vector<std::pair<std::string, std::shared_ptr<Block>>> _blocks;
    std::unordered_map<std::string, size_t> _index;
    size_t _size = 0;
};

struct AppSparkplugEdgeNodeSpec {
    std::string id, connection, group, node;
    std::string primaryHostId;             // "": born whenever connected
    bool rebirthOnHostOnline = false;      // born again for each host whose STATE comes online
    uint32_t replayWindow = 0;             // live values kept until proven delivered; 0: twice its metrics, at least 4096
    std::vector<std::string> devices;
    // Those of `devices` whose values are live only: not kept while it is not
    // born, and not saved with its declaration (sparkplug-nodes.json) - what
    // a screen watches for a while, put and deleted many times an hour.
    std::set<std::string> liveOnlyDevices;
    AppSparkplugDeclarations metrics;
    // What it keeps while not born - values, bytes, age; 0: no limit of that
    // kind. Past one, the oldest go (counted), samples before history_first's.
    uint64_t historyMax = 100000;
    uint64_t historyMaxBytes = 0, historyMaxAgeMs = 0;
    // Values a second sent as history once it is born (0: as fast as the link
    // takes); live values go at once, whatever history waits.
    uint32_t historyRate = 1000;
    std::vector<AppSparkplugTemplateDefinition> templates;
};

// Microseconds, over a recent window of samples.
struct AppLatency {
    uint32_t samples = 0, p50 = 0, p99 = 0, max = 0;
    static AppLatency of(std::vector<uint32_t> samples) {
        AppLatency l;
        if (samples.empty()) return l;
        std::sort(samples.begin(), samples.end());
        const size_t n = samples.size();
        l.samples = (uint32_t)n;
        l.p50 = samples[(n - 1) / 2];
        l.p99 = samples[std::min(n - 1, (n * 99) / 100)];
        l.max = samples.back();
        return l;
    }
};

struct AppSparkplugEdgeNodeInfo {
    AppSparkplugEdgeNodeSpec spec;
    bool born = false;
    uint32_t bdSeq = 0;
    bool primaryHostOnline = false;
    uint32_t births = 0;
    uint64_t history = 0, historyLost = 0;
    uint64_t historyBytes = 0;
    bool historyDropping = false;          // a limit is dropping the oldest, since the history last emptied
    std::vector<std::string> devicesOnline;
    bool deleted = false;                  // a watcher's: DeleteEdgeNode
    uint64_t replayLost = 0, tooLargeForServer = 0;
    uint64_t replayHeld = 0, replaySize = 0, replayWritten = 0;
    uint64_t valuesSent = 0, valuesKept = 0;
    uint64_t commandsUnclaimed = 0;        // NCMD and DCMD no group on its connection took: dropped
    uint64_t busyRefused = 0;              // SetValues refused while its link was behind
    AppLatency setValuesWait, setValuesRun;
};

// A value the application sets: `value` at the metric's datatype, `text` the
// bytes of a span one - String, Text, UUID, Bytes, File, an array's packed
// bytes, a DataSet's or Template's encoded message (value points into it).
struct AppSparkplugSet {
    std::string name;
    MqttSparkplugValue value;
    std::string text;
    uint64_t timestamp = 0;                // 0: now
    bool hasQuality = false;               // its Quality changed with it: 192, 0 or 500
    int32_t quality = MQ_SP_QUALITY_GOOD;
    bool transient = false;                // is_transient: published, never kept
};

// Where a connection's client connects when it is not to another broker:
// this server itself, or a Kafka link's own broker.
struct AppLocalAddress {
    std::string host = "127.0.0.1";
    uint16_t port = 0;
    bool tls = false;
    bool hasLogin = false;
    std::string user, password;
    // This server's shards: a connection to it holds a session on each
    // (MqttBrokerConfig::shardLocalLogins), so each shard delivers its own
    // publishers' messages. 1: one session.
    uint32_t shards = 1;
};

// What makes a Kafka link's broker (server/kafka/KafkaLinks), where Kafka is
// built; none, and a connection with `kafka` is refused. Called on the
// manager's thread.
class AppKafkaLinks {
public:
    virtual ~AppKafkaLinks() {}
    // Whether `link` can be run: its cluster exists, its topics are Kafka's.
    virtual bool check(const std::string& id, const AppKafkaLinkSpec& link, std::string& error) = 0;
    // Its broker running - made, or made again when `link` changed - and
    // where the connection's client reaches it.
    virtual bool open(const std::string& id, const AppKafkaLinkSpec& link, AppLocalAddress& where,
                      std::string& error) = 0;
    // Stopped: what it holds for Kafka given a few seconds to get there.
    virtual void close(const std::string& id) = 0;
    virtual bool status(const std::string& id, AppKafkaLinkStatus& out) const = 0;
};

class AppConnections {
public:
    // `stateDirectory` holds connections.json (and any TLS material given as
    // text), readable by the server's own user only. "" keeps nothing.
    // `syncFull`: what store and forward keeps is on the disk before the
    // publish is answered, power loss included.
    AppConnections(AppHub& hub, const std::string& stateDirectory, bool syncFull = false);
    ~AppConnections();

    // How a connection to this server itself (AppConnectionSpec::thisServer)
    // reaches it, asked at each attempt - its listeners may have moved: the
    // address and port, whether that port is TLS (loopback, so its certificate
    // is not checked), and the login the server keeps for its own clients.
    // False: it cannot be reached now. Set before start().
    typedef AppLocalAddress ThisServer;
    void reachThisServer(std::function<bool(ThisServer&)> where) { _thisServer = std::move(where); }
    // What makes Kafka links (not owned; outlives stop()). Set before start().
    void linkKafka(AppKafkaLinks* links) { _links = links; }
    // An edge node's live value is written to outbox.db once it has waited
    // this long unproven (sessions.write-after-ms); 0: at once.
    void journalAfterMs(long long ms) {
        _journalAfterMs = ms < 0 ? 0 : ms;
        _outbox.writeBehind(_syncFull ? 0 : _journalAfterMs, _outboxMemory);
    }
    // What the outbox holds in memory before the disk (sessions.outbox-memory-mb).
    void outboxMemory(size_t bytes) {
        _outboxMemory = bytes ? bytes : (size_t)64 << 20;
        _outbox.writeBehind(_syncFull ? 0 : _journalAfterMs, _outboxMemory);
    }
    bool kafkaLinks() const { return _links != nullptr; }
    // The most an edge node's replay window grows to, as values flow, when its
    // spec does not say (replay_window): sparkplug.replay-window-max.
    void replayWindowMax(size_t entries) { _replayWindowMax = entries < 4096 ? 4096 : entries; }
    // The offline nodes a host remembers, at most (sparkplug.offline-nodes-max):
    // past them, the one offline longest is let go.
    void offlineNodesMax(size_t nodes) { _offlineNodesMax = nodes < 1 ? 1 : nodes; }

    // Opens what was kept, and starts the thread.
    bool start(std::string& error);
    void stop();

    // Create, or replace by id: a changed spec reconnects; an unchanged one
    // does nothing.
    bool put(const AppConnectionSpec& spec, AppConnectionInfo* info, std::string& error);
    bool get(const std::string& id, AppConnectionInfo& info) const;
    std::vector<AppConnectionInfo> list() const;
    // The filters a connection's client holds subscribed now - its groups', its
    // host's and edge node's - for diagnostics and tests.
    std::vector<std::string> clientFilters(const std::string& id) const;
    bool remove(const std::string& id);
    // Connect again now - waiting (when asked) or not - with `will` from this
    // connect on, when given.
    bool reconnect(const std::string& id, const AppPublish* will, AppConnectionInfo* info, std::string& error);

    // Every change of state of these connections (all, when `ids` is empty),
    // starting with each one's state now. Called on the manager's thread.
    uint64_t watch(const std::vector<std::string>& ids, std::function<void(const AppConnectionInfo&)> changed);
    void unwatch(uint64_t watcher);

    // --- Sparkplug hosts (AppSparkplugHostSpec) ---
    bool putHost(const AppSparkplugHostSpec& spec, AppSparkplugHostInfo* info, std::string& error);
    bool getHost(const std::string& id, AppSparkplugHostInfo& info) const;
    std::vector<AppSparkplugHostInfo> hosts() const;
    // Its STATE dies first.
    bool removeHost(const std::string& id);
    // What the host knows of its nodes: `group` and `node` narrow it ("": all).
    bool nodes(const std::string& host, const std::string& group, const std::string& node,
               std::vector<AppSparkplugNodeInfo>& out, std::string& error) const;
    // Asked now, whatever the limits say (a person asked). `device` "": the node.
    bool rebirth(const std::string& host, const std::string& group, const std::string& node,
                 const std::string& device, std::string& error);
    // The connection a host runs on, to publish commands on.
    bool hostConnection(const std::string& host, std::string& connection) const;

    // --- Sparkplug edge nodes (AppSparkplugEdgeNodeSpec) ---
    bool putEdgeNode(const AppSparkplugEdgeNodeSpec& spec, AppSparkplugEdgeNodeInfo* info, std::string& error);
    bool getEdgeNode(const std::string& id, AppSparkplugEdgeNodeInfo& info) const;
    std::vector<AppSparkplugEdgeNodeInfo> edgeNodes() const;
    bool removeEdgeNode(const std::string& id);          // its NDEATH first
    // Born: set, and the changes published (NDATA or DDATA, deadbands applied).
    // Not born: kept, and sent as history once it is. `unknown`: names it never declared.
    // `refused`: "name: why" for a value its metric cannot take.
    // `busy` (when given): none taken - the server is over its memory guard,
    // or the node's link is behind (what it sent waits for its proof past half
    // of write-after-ms); the caller sends them again later, and nothing piles
    // up in memory or goes to the disk meanwhile. False with `busy` set.
    bool setValues(const std::string& id, const std::string& device, std::vector<AppSparkplugSet>& values,
                   uint32_t& sent, uint32_t& kept, std::vector<std::string>& unknown,
                   std::vector<std::string>& refused, std::string& error, bool* busy = nullptr);
    // The declared datatype of each of `names` on one of its devices ("": the
    // node's own), 0 where it is not declared - what a SetValues needs to read
    // its values, looked up by name. It used to ask getEdgeNode, a copy of
    // every declaration (12,000 on a gateway) and a count of all it kept, for
    // every call. False: no such edge node.
    bool datatypesOf(const std::string& id, const std::string& device, const std::vector<std::string>& names,
                     std::vector<uint32_t>& datatypes) const;
    // Over the memory guard: `values` refused for it, counted, before any work
    // is done for them. False: not overloaded.
    bool refuseOverloaded(size_t values, std::string& error) const {
        if (!_overloaded || !_overloaded()) return false;
        if (_overloadRefused) _overloadRefused(values);
        error = "the server is over its memory guard (memory-limit-percent): send again later";
        return true;
    }
    // The server's memory guard, asked before values are taken (setValues).
    // `refused`: told how many values a SetValues refused for it (counted with the guard's refusals).
    void overloadedBy(std::function<bool()> overloaded, std::function<void(uint64_t)> refused = nullptr) {
        _overloaded = std::move(overloaded);
        _overloadRefused = std::move(refused);
    }
    bool deviceState(const std::string& id, const std::string& device, bool online, std::string& error);
    bool rebirthEdgeNode(const std::string& id, std::string& error);
    // What an edge node keeps and how fast it sends it, while it runs: no
    // birth, its devices untouched. Each set field taken; the rest kept.
    struct EdgeTuning {
        bool hasHistoryRate = false, hasHistoryMax = false, hasHistoryMaxBytes = false;
        bool hasHistoryMaxAgeMs = false, hasReplayWindow = false;
        uint32_t historyRate = 0, replayWindow = 0;
        uint64_t historyMax = 0, historyMaxBytes = 0, historyMaxAgeMs = 0;
    };
    bool tuneEdgeNode(const std::string& id, const EdgeTuning& tuning, AppSparkplugEdgeNodeInfo* info,
                      std::string& error);
    // One device of an edge node declared again - `metrics` its own, `templates`
    // definitions they use that the node lacks - or added: its DDEATH if it was
    // born, and its DBIRTH, in the same session. A new or changed definition is
    // in the NBIRTH only, so the node is born again (same bdSeq). `online`:
    // whether it is born now. `notFound`: no such edge node (or device, to remove).
    // `liveOnly`: its values are not kept, nor it saved (AppSparkplugEdgeNodeSpec).
    bool putDevice(const std::string& id, const std::string& device,
                   const std::vector<AppSparkplugMetricDeclaration>& metrics,
                   const std::vector<AppSparkplugTemplateDefinition>& templates, bool liveOnly, bool& online,
                   bool& notFound, std::string& error);
    // Its DDEATH, and gone - with its metrics, and what was kept of them.
    bool removeDevice(const std::string& id, const std::string& device, bool& notFound, std::string& error);
    // Every change of these edge nodes (all, when `ids` is empty), starting
    // with each one's state now: born or not, the primary host, births,
    // devices online, history - its counts at most once a second. Without
    // metrics or templates (getEdgeNode has them). Called on the manager's thread.
    uint64_t watchEdgeNodes(const std::vector<std::string>& ids,
                            std::function<void(const AppSparkplugEdgeNodeInfo&)> changed);
    void unwatchEdgeNodes(uint64_t watcher);

    // From AppHub: a publish on a connection; a group on one opened or closed.
    void publish(const AppPublish& message, std::function<void(const AppPublishResult&)> done);
    void groupsChanged(const std::string& connection);

    struct Connection;
    struct Host;
    struct EdgeNode;

private:
    AppHub& _hub;
    std::string _directory;
    bool _syncFull = false;
    long long _journalAfterMs = 5000;
    size_t _outboxMemory = (size_t)64 << 20;
    size_t _replayWindowMax = (size_t)1 << 20;
    size_t _offlineNodesMax = (size_t)1 << 20;
    std::function<bool()> _overloaded;
    std::function<void(uint64_t)> _overloadRefused;
    std::function<bool(ThisServer&)> _thisServer;
    AppKafkaLinks* _links = nullptr;
    ConnectionOutbox _outbox;                 // the manager's thread only
    mutable std::mutex _lock;                 // the maps and the queue
    std::condition_variable _wake;            // when _signal could not be opened
    WakeSignal _signal;                       // a command posted: wakes the manager from its sockets
    std::map<std::string, std::unique_ptr<Connection>> _connections;
    std::map<std::string, AppSparkplugHostSpec> _hosts;      // by id; each runs on its connection
    std::map<std::string, std::set<std::string>> _hostNodes;  // by host id: the nodes it has seen born (Host::seen)
    std::map<std::string, AppSparkplugEdgeNodeSpec> _edgeNodes;
    std::vector<std::function<void()>> _commands;   // run on the manager's thread
    struct Watcher {
        std::vector<std::string> ids;
        std::function<void(const AppConnectionInfo&)> changed;
    };
    std::map<uint64_t, Watcher> _watchers;
    struct EdgeWatcher {
        std::vector<std::string> ids;
        std::function<void(const AppSparkplugEdgeNodeInfo&)> changed;
    };
    std::map<uint64_t, EdgeWatcher> _edgeWatchers;
    std::atomic<bool> _edgeWatched{false};
    uint64_t _nextWatcher = 1;
    bool _quit = false;
    std::thread _thread;

    void run();
    void open(Connection& connection);
    void openReceiver(Connection& connection, uint32_t shard, const MqttConnectionConfig& main,
                      const MqttClientConfig& behaviour);
    void copySubscriptions(Connection& connection);
    void close(Connection& connection);
    void service(Connection& connection);
    void subscribeFilters(Connection& connection, bool fresh);
    void deOverlap(Connection& connection);
    static void subscribed(void* context, MqttResult result, uint16_t packetId);
    static void unsubscribed(void* context, MqttResult result, uint16_t packetId);
    void refuseFilter(Connection& connection, const std::string& filter, const char* why, bool unsubscribe);
    void forward(Connection& connection);     // what store and forward holds, to the other broker
    void store(Connection& connection, const AppPublish& message,
               std::function<void(const AppPublishResult&)> done);
    void announce(Connection& connection);
    void save();
    bool load(std::string& error);
    void startHost(Connection& connection);   // the host its spec puts on it, if any
    static bool sameSessionOf(const AppSparkplugHostSpec& was, const AppSparkplugHostSpec& now);
    void regroupHost(Host& host, const AppSparkplugHostSpec& spec);   // its new groups, its session kept
    void serviceHost(Connection& connection);
    // Hosts and edge nodes to the state directory - what an operator or an
    // application set, never what runs (online devices, seq, values). The
    // whole declaration, every device and metric: a server killed comes back
    // with it complete, so what a node kept for its devices is theirs again
    // before the application declares them, not dropped as undeclared. Only
    // what changed: the same text again is not written - a gateway's core
    // putting the same declaration as it reconnects writes nothing.
    void saveHosts();
    // A declaration changed (PutEdgeNode, PutDevice, RemoveDevice): saved
    // write-after-ms from the first change, once for all of them. A gateway's
    // sections come and go as screens watch them, and saved at each PutDevice
    // that rewrote every declaration of every node - 9.6 MB a time, 220 MB as
    // a gateway put its 45.
    void saveHostsSoon();
    size_t _nodesSaved = 0, _hostsSaved = 0;   // hashes of what is on the disk
    bool _hostsPending = false;                // saveHostsSoon() asked; written at _hostsDueAt
    std::chrono::steady_clock::time_point _hostsDueAt;
    // Edge nodes the application declared since this start (PutEdgeNode,
    // PutDevice, RemoveDevice). Until it has, a kept value of a device or
    // metric the node does not know is held, not dropped: the declaration the
    // node started from may be older than the application's (sendHistory).
    std::set<std::string> _declaredHere;
    bool loadHosts(std::string& error);
    void startEdgeNode(Connection& connection);
    void restoreSome(Connection& connection);   // what it kept, a page at a time, then it connects
    void serviceEdgeNode(Connection& connection);
    // What an edge node keeps across a restart (EdgeNode::savedBdSeq):
    // written when its bdSeq moves, its values with it and at a clean stop.
    void saveEdgeState(EdgeNode& edge, bool now);
    void loadEdgeState(EdgeNode& edge);
    // Its replay window on the disk (EdgeNode::journal): written before a
    // SetValues is answered and after each service; put back in the window
    // when it starts; proven delivered, or kept, before a goodbye.
    // `now` false: what has waited write-after-ms unproven, and every release
    // and clear; true: everything held, as the node stops or is replaced.
    void writeJournal(EdgeNode& edge, bool now = true);
    void restoreReplay(EdgeNode& edge);
    void settleReplay(Connection& connection);
    // A spec stored and applied: where it runs, born anew when its session
    // must change (connection, group, node, primary host), else its
    // declarations changed in the session it has.
    bool applyEdgeNode(const AppSparkplugEdgeNodeSpec& spec, std::string& error);
    void redeclare(Connection& connection, const AppSparkplugEdgeNodeSpec& next);
    // Room for one more value of `bytes` in what it keeps, the oldest dropped
    // for it; and what is older than its age limit, dropped.
    void makeRoom(EdgeNode& edge, size_t bytes);
    void expireHistory(EdgeNode& edge);
    void sendHistory(Connection& connection);
    void announceEdge(EdgeNode& edge, bool now);
    void announceEdgeInfo(const AppSparkplugEdgeNodeInfo& info);
    // A host on a Kafka link: its STATE on the link's state connection.
    void serviceHostState(Connection& connection);
    void serviceLink(Connection& connection);
    void post(std::function<void()> command);
    // `filter` is one its edge node or host subscribes for its session.
    static bool sparkplugHolds(const Connection& c, const std::string& filter);
    // Runs `command` on the manager's thread and waits for it: every
    // connection is touched there and nowhere else.
    void call(std::function<void()> command) const;
    AppConnectionInfo infoOf(const Connection& connection) const;
    // The Kafka connection whose host's STATE `id` carries; "" none.
    std::string stateUser(const std::string& id) const;
};
