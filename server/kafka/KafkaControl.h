// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// THE KAFKA SECTION, CHANGED WHILE THE SERVER RUNS.
//
// The clusters and mappings the pipe runs, as the Application API's Kafka
// service changes them: one at a time, each change all or nothing. A change
// is written back as text and read by the same loader as modbee.yaml
// (renderKafkaSection, loadKafkaSection), so it meets exactly the file's
// rules; then the pipe takes it (KafkaLive::apply), and only then is it kept,
// in the state directory as kafka.json.
//
// WHERE THEY START: kafka.json when there is one, else the file's kafka:. What
// the API changed wins over the file - a server started from flags alone keeps its Kafka
// mappings, and a file edited later does not silently undo a change made live.
//
// No librdkafka here: a build without Kafka has this too, and says so.

#include "ServerConfig.h"

#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

// One partition a kafka-to-mqtt mapping reads, as its health last saw it.
// Offsets are -1 when not known yet.
struct KafkaPartitionHealth {
    std::string topic;
    int32_t partition = 0;
    bool assigned = false;         // this server's consumer holds it
    int64_t lag = -1;              // logEnd - position
    int64_t position = -1;         // the next offset it will read
    int64_t committed = -1;        // the group's committed offset
    int64_t logStart = -1, logEnd = -1;
    bool outOfRange = false;       // its position or committed offset is below the log start
    std::string fetchState;        // librdkafka's: active, offset-query, none, ...
};

// Records a recovery moved past without publishing them: [from, to).
struct KafkaSkippedRange {
    std::string topic;
    int32_t partition = 0;
    int64_t from = 0, to = 0;
};

struct KafkaRecovery {
    int64_t at = 0;                // Unix milliseconds
    std::string reason;            // "offset out of range", "no progress", "not assigned", ...
    std::string action;            // "seek" or "new consumer"
    std::vector<KafkaSkippedRange> skipped;
};

// What the shard running a kafka-to-mqtt consumer concluded about it, at most
// a second ago (KafkaPipe, "the watchdog").
struct KafkaConsumerHealth {
    std::string verdict = "starting";   // healthy | lagging | stalled | starting
    int64_t since = 0;                  // Unix ms the verdict began
    std::string state = "starting";     // starting | joining | assigned | unassigned | recovering
    std::vector<std::string> reasons;
    uint32_t assigned = 0, partitions = 0;
    int64_t lag = -1;
    std::vector<KafkaPartitionHealth> detail;
    uint64_t recoveries = 0;
    uint64_t skipped = 0;               // records recoveries moved past, in all
    bool hasRecovery = false;
    KafkaRecovery lastRecovery;
};

// Counters. Running totals; read at any time from any thread.
// Times are Unix milliseconds, 0 for never.
struct KafkaMappingCounters {
    std::atomic<uint64_t> send{0};        // mqtt-to-kafka: handed to the producer
    std::atomic<uint64_t> success{0};     //   acknowledged by Kafka
    std::atomic<uint64_t> failed{0};      //   refused by Kafka or the producer
    std::atomic<uint64_t> queueFull{0};   //   of them: refused at once, the producer's queue full
    std::atomic<uint64_t> retried{0};     //   deliveries that failed for a reason that passes (Kafka down, a
                                          //   timeout): kept, in order, and sent again - not failed
    std::atomic<int64_t> holding{0};      //   kept now, waiting to be sent again
    std::atomic<uint64_t> tooLarge{0};    //   over max-record-bytes, never sent
    std::atomic<uint64_t> latencyMicros{0};   // sum, for success; / success = mean
    std::atomic<int64_t> lastSuccessAt{0};    //   the last record Kafka acknowledged
    std::atomic<int64_t> failingSince{0};     //   the first failure since the last success; 0 not failing
    std::atomic<uint64_t> polled{0};      // kafka-to-mqtt: records read
    std::atomic<uint64_t> published{0};   //   published into the broker
    std::atomic<uint64_t> invalid{0};     //   could not be published (bad topic, ...)
    std::atomic<uint64_t> refused{0};     //   the broker could not take it (a queue or the retained store full): dropped
    std::atomic<uint64_t> waits{0};       //   when-full: wait - times a partition stopped for room
    std::atomic<uint32_t> waiting{0};     //   partitions stopped for room now
    std::atomic<uint64_t> stale{0};       //   older than max-age: dropped, never published
    std::atomic<int64_t> staleAt{0};      //   the last of them
    std::atomic<int64_t> lastPolledAt{0};
    std::atomic<int64_t> lastPublishedAt{0};
    std::atomic<int64_t> lag{-1};         //   records behind the end of its partitions, at the last statistics; -1 not known
    std::atomic<bool> fetching{false};    //   a partition fetching at a position (fetch_state active), at the last statistics
    mutable std::mutex healthLock;
    KafkaConsumerHealth health;           //   kafka-to-mqtt, under healthLock
    std::string lastFailure;              //   mqtt-to-kafka: why the last record failed, under healthLock
    int64_t lastFailureAt = 0;            //   and when (Unix ms), under healthLock
    int64_t failureLoggedAt = 0;          //   the log told of one, at most once a second, under healthLock
    int64_t retryLoggedAt = 0;            //   of one kept: when the failing began, then once a minute, under healthLock
    // A record that failed: counted, its reason kept and logged (problems only;
    // the log folds repeats together).
    void noteFailure(const std::string& mapping, const char* why, bool queueWasFull, int64_t now);
    // A delivery that failed for a reason that passes: the record is kept and
    // sent again. Counted, its reason kept and logged, never as failed.
    void noteRetry(const std::string& mapping, const char* why, int64_t now);
};

struct KafkaPipeStatus {
    struct Mapping {
        std::string id;
        bool toKafka = true;
        std::string cluster;
        uint64_t send = 0, success = 0, failed = 0, tooLarge = 0, latencyMicros = 0;
        uint64_t queueFull = 0;             // of failed: the producer's queue full
        uint64_t retried = 0;               // deliveries that failed and were kept to send again
        uint64_t holding = 0;               // kept now, waiting for Kafka
        std::string lastFailure;            // why the last one failed
        int64_t lastFailureAt = 0;          // Unix ms; 0 none since start
        int64_t lastSuccessAt = 0, failingSince = 0;
        uint64_t polled = 0, published = 0, invalid = 0, refused = 0, stale = 0;
        uint64_t waits = 0;
        uint64_t waiting = 0;
        bool waitWhenFull = false;
        int64_t staleAt = 0, lastPolledAt = 0, lastPublishedAt = 0;
        int64_t lag = -1;
        bool fetching = false;
        // kafka-to-mqtt
        std::string group;
        std::vector<std::string> topics;    // the Kafka topics it reads (a pattern's, as seen)
        uint32_t maxAgeSeconds = 0;
        KafkaConsumerHealth health;
        // mqtt-to-kafka: its own verdict (health.verdict/since/reasons hold it)
    };
    std::vector<Mapping> mappings;
    uint64_t heldAcknowledgements = 0;    // PUBACK/PUBRECs waiting on Kafka now
    // False from librdkafka's "all brokers down" (or statistics showing no
    // broker UP) until a statistics report shows one UP again, or Kafka
    // acknowledges a record - what /readyz reports. The pipe's own check of
    // each cluster (every 10 s) counts too, so a server that only reads from
    // Kafka knows as well.
    bool kafkaReachable = true;
    int64_t kafkaDownSince = 0;           // Unix ms, 0 while reachable
    // The worst of every mapping's verdict, and since when; why, in words.
    std::string verdict = "healthy";
    int64_t since = 0;
    std::vector<std::string> reasons;
    std::string server;                   // the server's name (its host name)
};

// GET /health's document (docs/kafka.md, "Health"): JSON, the verdict first -
// also the health event's ($modbee/events/health) and Kafka.Status's
// health_json. Returns false when the verdict is stalled (/health answers 503).
bool renderKafkaHealth(const KafkaPipeStatus& status, std::string& out);

// What runs a kafka: section: the pipe, where librdkafka is.
class KafkaLive {
public:
    virtual ~KafkaLive() {}
    // The clusters and mappings to run from now on, already checked. False,
    // with why, when a client for them cannot be made - and then the old ones
    // run on.
    virtual bool apply(const ServerConfig& section, std::string& error) = 0;
    virtual KafkaPipeStatus status() const = 0;
};

// A librdkafka setting whose value is a secret (a password, a key, a JAAS or
// OAUTHBEARER configuration): never given back by the API, and kept when a
// change gives it empty - as a cluster's password is.
bool kafkaSecretSetting(const std::string& name);

class KafkaControl {
public:
    // `file`: the configuration, whose kafka: is where the section starts.
    // `stateDirectory`: where kafka.json is kept ("" keeps nothing).
    // `retainedCluster`: the cluster the retained store writes to, which
    // cannot be deleted while it does. `live`: null in a build without Kafka.
    KafkaControl(const ServerConfig& file, const std::string& stateDirectory,
                 const std::string& retainedCluster, KafkaLive* live = nullptr);
    // The pipe, made from section() once load() has said where it starts.
    void attach(KafkaLive* live) { _live = live; }

    // kafka.json read, when there is one: the section the pipe should start
    // with. False, with why, when it cannot be read or is not valid.
    bool load(std::string& error);
    // The section, for the pipe at start (before apply is possible).
    ServerConfig section() const;

    bool available() const { return _live != nullptr; }

    // The clusters' other users - connections whose link is Kafka
    // (KafkaLinks): `usedBy` says who uses a cluster ("" nobody), asked
    // before one is deleted; `changed` is told the section after every change
    // that went through. Both are called under this object's lock, so neither
    // may call back into it. Set before the API serves.
    void share(std::function<std::string(const std::string& cluster)> usedBy,
               std::function<void(const ServerConfig& section)> changed) {
        _usedBy = std::move(usedBy);
        _changed = std::move(changed);
    }

    enum class Result { Ok, NotFound, Invalid, InUse, Unavailable, Failed };

    // Create, or replace by id. A cluster given with no password keeps the
    // one it has. A mapping replaces one of either direction with its id.
    Result putCluster(const KafkaClusterConfig& cluster, KafkaClusterConfig* stored, std::string& error);
    Result putToKafka(const MqttToKafkaConfig& mapping, MqttToKafkaConfig* stored, std::string& error);
    Result putFromKafka(const KafkaToMqttConfig& mapping, KafkaToMqttConfig* stored, std::string& error);
    Result deleteCluster(const std::string& id, std::string& error);
    Result deleteMapping(const std::string& id, std::string& error);

    KafkaPipeStatus status() const;

private:
    Result change(ServerConfig next, std::string& error);
    bool save(const ServerConfig& section, std::string& error) const;

    mutable std::mutex _lock;
    ServerConfig _section;                 // clusters, toKafka and fromKafka only
    std::string _path;                     // <state>/kafka.json, or ""
    std::string _retainedCluster;
    KafkaLive* _live;
    std::function<std::string(const std::string&)> _usedBy;
    std::function<void(const ServerConfig&)> _changed;
};
