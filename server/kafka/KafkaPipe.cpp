// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "KafkaPipe.h"
#include "ServerOs.h"
#include "DiagnosticsLog.h"
#include "KafkaCommon.h"
#include "KafkaEnvelope.h"
#include "Json.h"

#include "MqttTopic.h"

#include <librdkafka/rdkafka.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <iterator>
#include <set>
#include <thread>

#include "WakeSignal.h"

namespace {

// librdkafka wakes the shard when a queue has something: on Linux by
// writing to the shard's eventfd itself, elsewhere through a callback (its
// descriptor event needs a POSIX descriptor or, on Windows, its own kind of
// socket).
#if defined(_WIN32)
void signalShard(rd_kafka_t*, void* wake) { static_cast<WakeSignal*>(wake)->signal(); }
#endif

void wakeOnEvents(rd_kafka_queue_t* queue, WakeSignal& wake) {
#if defined(_WIN32)
    rd_kafka_queue_cb_event_enable(queue, &signalShard, &wake);
#else
    static const uint64_t kOne = 1;
    wake.writtenOutside();
    rd_kafka_queue_io_event_enable(queue, wake.handle(), &kOne, sizeof kOne);
#endif
}

// MQTT 5 reason codes the pipe answers a held PUBACK/PUBREC with.
const uint8_t kQuotaExceeded = 0x97;          // Kafka could not take it now
const uint8_t kImplementationError = 0x83;    // too large for this mapping, ever

// Records read from one consumer per pass, so a backlog cannot starve the
// shard's own connections. The rest wait a pass.
const int kConsumeBudget = 512;

// when-full: wait - how often a record the sessions had no room for is
// offered again, while its partition waits.
const mq_time_t kWaitRetryMs = 20;

// How often librdkafka's queues are served even with no wake-up: its own
// timers (retries, metadata refresh) post events that must not wait long.
const mq_time_t kServiceIntervalMs = 100;

// The watchdog: how often a shard looks at its consumers, and how often the
// pipe's own thread asks each cluster where its partitions start and end.
const mq_time_t kWatchIntervalMs = 1000;
const int kAskEverySeconds = 10;
const int kAskAgainSeconds = 1;     // while a cluster cannot be reached
// A consumer's session: how long Kafka holds a member's partitions after it
// has gone - after a restart of Kafka or of the broker, every partition the
// old member had waits this long. librdkafka's 45 s is the newer Java
// default; 10 s was Java's until Kafka 3.0. A downlink that carries commands
// takes its partitions back in 10 s. The file can change it.
const char* const kSessionTimeoutMs = "10000";
// A partition whose position Kafka has deleted (out of range) is moved on
// this soon, not after stall-after: it cannot read where it is.
const mq_time_t kOutOfRangeMs = 10000;
const int kAskTimeoutMs = 5000;
// A seek that has not got a partition moving is followed by a new consumer
// after this; a new consumer that has not, by another after stall-after,
// doubling, to kMaxBackoffMs.
const mq_time_t kSeekGraceMs = 10000;
// A partition just given to a consumer has this long to start reading before
// records that waited for it make it stuck.
const mq_time_t kAssignGraceMs = 5000;
const mq_time_t kMaxBackoffMs = 10 * 60 * 1000;
// A consumer being closed that has not closed by then is let go without it.
const mq_time_t kCloseGiveUpMs = 15000;
// mqtt-to-kafka: every record failing this long, while the cluster answers the
// pipe's own questions, makes the shard's producer anew.
const int64_t kProducerFailingMs = 60000;
// Held records sent again per pass, so a long outage's backlog cannot starve
// the shard's own connections. The rest go next pass, straight after.
const size_t kSendHeldBudget = 4096;
// Kept records are sent again once Kafka answers - and, should nothing say it
// does (statistics turned off, say), tried this often anyway: they come back
// if it still does not.
const mq_time_t kHeldProbeMs = 30000;
// Records dropped for their age are said at most this often, per mapping.
const mq_time_t kStaleNoteMs = 10000;
// The health event ($modbee/events/health), at least this often.
const mq_time_t kHealthEveryMs = 10000;

// How long ago `at` was, on a pass's clock (`now`, read as the pass began). A
// stamp read later in the same pass - by a delivery report it served - is no
// time ago: a plain mq_elapsed() makes it 49 days, and a wait that should
// have begun (to try an unreachable Kafka again) was already over.
mq_time_t ageAt(mq_time_t at, mq_time_t now) {
    return mq_isFuture(now, at) ? 0 : mq_elapsed(at, now);
}

// A delivery that failed for a reason that passes - Kafka down or slow, a
// partition between leaders, a timeout waiting for any of it - and that
// sending again fixes. Everything else (too large, not allowed, no such
// topic, a fatal producer error) sending again cannot fix: that one fails.
// librdkafka retries the broker's retriable errors itself until
// message.timeout.ms; what reaches a delivery report is mostly the timeout.
bool retriable(rd_kafka_resp_err_t error) {
    switch (error) {
    case RD_KAFKA_RESP_ERR__MSG_TIMED_OUT:
    case RD_KAFKA_RESP_ERR__TIMED_OUT:
    case RD_KAFKA_RESP_ERR__TIMED_OUT_QUEUE:
    case RD_KAFKA_RESP_ERR__TRANSPORT:
    case RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN:
    case RD_KAFKA_RESP_ERR__QUEUE_FULL:
    case RD_KAFKA_RESP_ERR__RETRY:
    case RD_KAFKA_RESP_ERR__NODE_UPDATE:
    case RD_KAFKA_RESP_ERR__WAIT_COORD:
    case RD_KAFKA_RESP_ERR__PURGE_QUEUE:
    case RD_KAFKA_RESP_ERR__PURGE_INFLIGHT:
    case RD_KAFKA_RESP_ERR_INVALID_MSG:          // corrupt on the way (CRC): Kafka's own retriable
    case RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE:
    case RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION:
    case RD_KAFKA_RESP_ERR_REQUEST_TIMED_OUT:
    case RD_KAFKA_RESP_ERR_BROKER_NOT_AVAILABLE:
    case RD_KAFKA_RESP_ERR_REPLICA_NOT_AVAILABLE:
    case RD_KAFKA_RESP_ERR_NETWORK_EXCEPTION:
    case RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS:
    case RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE:
    case RD_KAFKA_RESP_ERR_NOT_COORDINATOR:
    case RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS:
    case RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS_AFTER_APPEND:
    case RD_KAFKA_RESP_ERR_NOT_CONTROLLER:
    case RD_KAFKA_RESP_ERR_KAFKA_STORAGE_ERROR:
    case RD_KAFKA_RESP_ERR_FENCED_LEADER_EPOCH:
    case RD_KAFKA_RESP_ERR_UNKNOWN_LEADER_EPOCH:
    case RD_KAFKA_RESP_ERR_OFFSET_NOT_AVAILABLE:
    case RD_KAFKA_RESP_ERR_THROTTLING_QUOTA_EXCEEDED:
        return true;
    default:
        return false;
    }
}

// A producer setting as librdkafka holds it, a number; `otherwise` if not.
long long producerSetting(rd_kafka_t* producer, const char* name, long long otherwise) {
    char value[64];
    size_t size = sizeof value;
    if (rd_kafka_conf_get(rd_kafka_conf(producer), name, value, &size) != RD_KAFKA_CONF_OK) return otherwise;
    char* end = nullptr;
    const long long n = std::strtoll(value, &end, 10);
    return end != value && n > 0 ? n : otherwise;
}

int64_t unixMillis() {
    return (int64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// Where a message published from Kafka came from: carried through the broker
// as MqttBrokerRouted::origin, so an mqtt-to-kafka mapping never writes it
// back to the topic it was read from.
struct KafkaOrigin {
    uint32_t magic = 0x6B61666Bu;   // "kafk"
    const std::string* cluster = nullptr;   // its id
    const char* topic = nullptr;
};

std::string toText(const MqttSpan& span) {
    return std::string((const char*)span.data, span.length);
}

MqttSpan spanOf(const std::string& text) {
    MqttSpan span;
    span.data = (const uint8_t*)text.data();
    span.length = (uint32_t)text.size();
    return span;
}

// ${MQTT_TOPIC}, ${MQTT_CLIENTID}, ${MQTT_TOPIC_LEVEL_n}
std::string expandKey(const std::string& pattern, const MqttSpan& topic, const MqttSpan& clientId) {
    std::string out;
    size_t at = 0;
    while (at < pattern.size()) {
        const size_t open = pattern.find("${", at);
        if (open == std::string::npos) { out.append(pattern, at, std::string::npos); break; }
        out.append(pattern, at, open - at);
        const size_t close = pattern.find('}', open);
        // An unclosed "${" is text: without this, at = npos + 1 = 0 and the
        // loop began again from the start, for ever.
        if (close == std::string::npos) { out.append(pattern, open, std::string::npos); break; }
        const std::string name = pattern.substr(open + 2, close - open - 2);
        if (name == "MQTT_TOPIC") {
            out.append((const char*)topic.data, topic.length);
        } else if (name == "MQTT_CLIENTID") {
            out.append((const char*)clientId.data, clientId.length);
        } else if (name.compare(0, 17, "MQTT_TOPIC_LEVEL_") == 0) {
            const size_t want = (size_t)std::strtoul(name.c_str() + 17, nullptr, 10);
            size_t level = 0, start = 0;
            for (size_t i = 0; i <= topic.length; i++) {
                if (i == topic.length || topic.data[i] == '/') {
                    if (level == want) {
                        out.append((const char*)topic.data + start, i - start);
                        break;
                    }
                    level++;
                    start = i + 1;
                }
            }
        }
        at = close + 1;
    }
    return out;
}

// ${KAFKA_TOPIC}, ${KAFKA_KEY}
std::string expandTopic(const std::string& pattern, const char* kafkaTopic,
                        const void* key, size_t keyLength) {
    std::string out;
    size_t at = 0;
    while (at < pattern.size()) {
        const size_t open = pattern.find("${", at);
        if (open == std::string::npos) { out.append(pattern, at, std::string::npos); break; }
        out.append(pattern, at, open - at);
        const size_t close = pattern.find('}', open);
        // An unclosed "${" is text: without this, at = npos + 1 = 0 and the
        // loop began again from the start, for ever.
        if (close == std::string::npos) { out.append(pattern, open, std::string::npos); break; }
        const std::string name = pattern.substr(open + 2, close - open - 2);
        if (name == "KAFKA_TOPIC") out.append(kafkaTopic);
        else if (key != nullptr) out.append((const char*)key, keyLength);
        at = close + 1;
    }
    return out;
}

} // namespace

// --- The plan: the clusters and mappings, replaced whole ---------------------

struct KafkaPipe::ToKafka {
    MqttToKafkaConfig config;
    std::shared_ptr<KafkaMappingCounters> counters;
};

struct KafkaPipe::FromKafka {
    KafkaToMqttConfig config;
    std::shared_ptr<KafkaMappingCounters> counters;
    uint32_t owner = 0;            // the shard whose loop runs its consumer
};

struct KafkaPipe::Plan {
    std::vector<KafkaClusterConfig> clusters;
    std::vector<std::shared_ptr<ToKafka>> toKafka;
    std::vector<std::shared_ptr<FromKafka>> fromKafka;
    const KafkaClusterConfig* cluster(const std::string& id) const {
        for (const KafkaClusterConfig& c : clusters) if (c.id == id) return &c;
        return nullptr;
    }
};

namespace {

// Everything about a cluster a client is made from: two clusters with the
// same signature need no new client.
std::string clusterSignature(const KafkaClusterConfig& c) {
    std::string s = c.id + '\n' + c.bootstrapServers + '\n' + (c.tls ? "tls" : "plain") + '\n' + c.caFile + '\n' +
                    c.certificateFile + '\n' + c.keyFile + '\n' + (c.verifyHostname ? "verify" : "trust") + '\n' +
                    c.mechanism + '\n' + c.username + '\n' + c.password + '\n' + c.passwordFile + '\n';
    for (const auto& p : c.properties) s += p.first + '=' + p.second + '\n';
    return s;
}

// The shard owning a consumer: by its id, so a change to other mappings does
// not move it.
uint32_t ownerOf(const std::string& id, size_t shards) {
    return shards == 0 ? 0 : (uint32_t)(std::hash<std::string>()(id) % shards);
}

const char* acksText(int acks) { return acks == 0 ? "0" : acks == 1 ? "1" : "-1"; }

rd_kafka_conf_t* producerConf(const KafkaClusterConfig& cluster, bool allAcks, const std::string& clientId,
                              std::string& error) {
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    // Idempotence keeps a retried send from being written twice and keeps
    // order within a partition through retries. Kafka allows it only with
    // acks=all, so a cluster with any mapping on fewer acks goes without -
    // and docs/kafka.md says what that costs.
    const bool ok =
        kafkaClusterSettings(conf, cluster, clientId, error) &&
        kafkaSet(conf, "enable.idempotence", allAcks ? "true" : "false", error) &&
        kafkaSet(conf, "linger.ms", "5", error) &&
        kafkaSet(conf, "compression.type", "lz4", error) &&
        // The Java client's partitioner, so a key lands on the same partition
        // whether modbee or a Java producer wrote it.
        kafkaSet(conf, "partitioner", "murmur2_random", error) &&
        // How long a record waits for Kafka while Kafka takes none of its
        // topic's records. A record that times out while Kafka is down is not
        // given up on: it comes back here and is kept (Shard::Hold) and sent
        // again - so this is how soon the pipe sees an outage, and how soon a
        // refused login or certificate fails a record.
        // librdkafka's default is five minutes. The file can change it. The
        // pipe keeps it, not librdkafka (topicConf(), Shard::expire()).
        kafkaSet(conf, "message.timeout.ms", "30000", error) &&
        // What may wait for Kafka, in memory. librdkafka's default is a
        // gigabyte, per producer - so a Kafka that stalled while devices
        // published large payloads took a broker in a 256 MB container past
        // its limit, and the kernel killed it. A full queue is answered, not
        // waited out (offer()). The file can change it.
        kafkaSet(conf, "queue.buffering.max.kbytes", "65536", error) &&
        // Broker state for /readyz (onStatistics). The file can change it.
        kafkaSet(conf, "statistics.interval.ms", "5000", error) &&
        kafkaPassThrough(conf, cluster, error);
    if (!ok) {
        rd_kafka_conf_destroy(conf);
        error = "kafka cluster " + cluster.id + ": " + error;
        return nullptr;
    }
    return conf;
}

rd_kafka_conf_t* consumerConf(const KafkaClusterConfig& cluster, const KafkaToMqttConfig& mapping,
                              std::string& error) {
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    // At-least-once: offsets are STORED only once the broker has taken the
    // record, and committed (automatically) from the store.
    const bool ok =
        kafkaClusterSettings(conf, cluster, "modbee-" + mapping.id, error) &&
        kafkaSet(conf, "group.id", mapping.group, error) &&
        kafkaSet(conf, "enable.auto.commit", "true", error) &&
        kafkaSet(conf, "enable.auto.offset.store", "false", error) &&
        kafkaSet(conf, "auto.offset.reset", "latest", error) &&
        kafkaSet(conf, "session.timeout.ms", kSessionTimeoutMs, error) &&
        // Consumer lag, for status (onConsumerStatistics). The file can change it.
        kafkaSet(conf, "statistics.interval.ms", "5000", error) &&
        kafkaPassThrough(conf, cluster, error);
    if (!ok) {
        rd_kafka_conf_destroy(conf);
        error = "kafka mapping " + mapping.id + ": " + error;
        return nullptr;
    }
    return conf;
}

// The topic-level settings a mapping asks for, from the producer's defaults:
// the topic-level settings the file passed through (message.timeout.ms,
// compression per topic) live there, and a fresh one would silently drop
// every one of them.
//
// message.timeout.ms, whichever level set it, is handed back in timeoutMs and
// turned off in librdkafka: the pipe keeps it (Shard::expire()), as a
// producer that times records out by itself loses their order (Shard::Hold).
rd_kafka_topic_conf_t* topicConf(rd_kafka_t* producer, const MqttToKafkaConfig& mapping, mq_time_t& timeoutMs,
                                 std::string& error) {
    rd_kafka_topic_conf_t* conf = rd_kafka_default_topic_conf_dup(producer);
    char why[512];
    if (rd_kafka_topic_conf_set(conf, "acks", acksText(mapping.acks), why, sizeof why) != RD_KAFKA_CONF_OK ||
        rd_kafka_topic_conf_set(conf, "partitioner", mapping.uniform ? "random" : "murmur2_random", why,
                                sizeof why) != RD_KAFKA_CONF_OK) {
        rd_kafka_topic_conf_destroy(conf);
        error = "kafka mapping " + mapping.id + ": " + why;
        return nullptr;
    }
    if (mapping.messageTimeoutMs >= 0 &&
        rd_kafka_topic_conf_set(conf, "message.timeout.ms", std::to_string(mapping.messageTimeoutMs).c_str(), why,
                                sizeof why) != RD_KAFKA_CONF_OK) {
        rd_kafka_topic_conf_destroy(conf);
        error = "kafka mapping " + mapping.id + ": " + why;
        return nullptr;
    }
    char value[32] = "";
    size_t size = sizeof value;
    long long ms = 30000;
    if (rd_kafka_topic_conf_get(conf, "message.timeout.ms", value, &size) == RD_KAFKA_CONF_OK) {
        ms = std::strtoll(value, nullptr, 10);
    }
    timeoutMs = ms <= 0 ? 0 : ms > 0x7fffffffLL ? (mq_time_t)0x7fffffff : (mq_time_t)ms;
    // As librdkafka would have refused it, had it kept the timeout.
    if (timeoutMs != 0 && (long long)timeoutMs <= producerSetting(producer, "linger.ms", 0)) {
        rd_kafka_topic_conf_destroy(conf);
        error = "kafka mapping " + mapping.id + ": `message.timeout.ms` must be greater than `linger.ms`";
        return nullptr;
    }
    if (rd_kafka_topic_conf_set(conf, "message.timeout.ms", "0", why, sizeof why) != RD_KAFKA_CONF_OK) {
        rd_kafka_topic_conf_destroy(conf);
        error = "kafka mapping " + mapping.id + ": " + why;
        return nullptr;
    }
    return conf;
}

} // namespace

// --- The pipe's own look at Kafka --------------------------------------------
//
// One thread, a client per cluster of its own (a producer handle that never
// produces), asking every kAskEverySeconds (every kAskAgainSeconds while a
// cluster cannot be reached, so its return is seen at once): is the cluster there, how many
// partitions has each topic a kafka-to-mqtt mapping reads, and where does each
// start and end. The shards compare that with their consumers. Nothing a
// consumer knows is taken on trust here: a client that fails a question is
// let go, and a new one asks next time.

struct KafkaPipe::Watch {
    struct Ends {
        int64_t logStart = -1, logEnd = -1;
    };
    struct Cluster {
        bool known = false;            // asked at least once
        bool reachable = true;
        int64_t downSince = 0;         // Unix ms, while not reachable
        std::map<std::string, int> partitions;                     // by topic, the ones that exist
        std::map<std::pair<std::string, int32_t>, Ends> ends;
    };

    KafkaPipe* pipe = nullptr;
    std::mutex lock;
    std::condition_variable wake;
    bool stopping = false;                                       // under lock
    std::map<std::string, Cluster> clusters;                     // under lock, by cluster id
    std::map<std::string, std::set<std::string>> patternTopics;  // under lock: a pattern mapping's topics, as its consumer saw them
    std::thread thread;

    // The thread's own.
    struct Client {
        std::string signature;
        rd_kafka_t* handle = nullptr;
        std::map<std::string, rd_kafka_topic_t*> topics;
    };
    std::map<std::string, Client> clients;

    Cluster view(const std::string& id) {
        std::lock_guard<std::mutex> hold(lock);
        auto at = clusters.find(id);
        return at == clusters.end() ? Cluster() : at->second;
    }
    // Not known to be unreachable: never asked yet counts as there.
    bool reachable(const std::string& id) {
        std::lock_guard<std::mutex> hold(lock);
        auto at = clusters.find(id);
        return at == clusters.end() || !at->second.known || at->second.reachable;
    }

    void start() {
        thread = std::thread([this] { server_os::nameThisThread("mb-kafka-watch"); run(); });
    }
    void stop() {
        {
            std::lock_guard<std::mutex> hold(lock);
            stopping = true;
        }
        wake.notify_all();
        if (thread.joinable()) thread.join();
    }

    void run() {
        for (;;) {
            round();
            std::unique_lock<std::mutex> hold(lock);
            bool down = false;
            for (const auto& c : clusters) down = down || !c.second.reachable;
            const int seconds = down ? kAskAgainSeconds : kAskEverySeconds;
            if (wake.wait_for(hold, std::chrono::seconds(seconds), [this] { return stopping; })) break;
        }
        for (auto& c : clients) drop(c.second);
        clients.clear();
    }

    static void drop(Client& client) {
        for (auto& t : client.topics) rd_kafka_topic_destroy(t.second);
        client.topics.clear();
        if (client.handle) rd_kafka_destroy(client.handle);
        client.handle = nullptr;
    }

    bool connect(Client& client, const KafkaClusterConfig& cluster) {
        const std::string signature = clusterSignature(cluster);
        if (client.handle && client.signature == signature) return true;
        drop(client);
        std::string error;
        rd_kafka_conf_t* conf = rd_kafka_conf_new();
        // Quiet: the pipe's own clients already say when Kafka is gone. And it
        // must never create a topic by asking about it.
        const bool ok = kafkaClusterSettings(conf, cluster, "modbee-watch-" + cluster.id, error) &&
                        kafkaPassThrough(conf, cluster, error) &&
                        kafkaSet(conf, "log_level", "0", error) &&
                        kafkaSet(conf, "allow.auto.create.topics", "false", error);
        char reason[512];
        rd_kafka_t* handle = ok ? rd_kafka_new(RD_KAFKA_PRODUCER, conf, reason, sizeof reason) : nullptr;
        if (handle == nullptr) {
            rd_kafka_conf_destroy(conf);
            return false;
        }
        client.handle = handle;
        client.signature = signature;
        return true;
    }

    void round() {
        uint64_t ignored = 0;
        const std::shared_ptr<const Plan> plan = pipe->currentPlan(ignored);
        std::set<std::string> used;
        for (const KafkaClusterConfig& cluster : plan->clusters) {
            std::set<std::string> topics;
            bool wanted = false;
            for (const std::shared_ptr<ToKafka>& to : plan->toKafka) wanted = wanted || to->config.cluster == cluster.id;
            for (const std::shared_ptr<FromKafka>& from : plan->fromKafka) {
                if (from->config.cluster != cluster.id) continue;
                wanted = true;
                topics.insert(from->config.kafkaTopics.begin(), from->config.kafkaTopics.end());
                if (!from->config.kafkaTopicPattern.empty()) {
                    std::lock_guard<std::mutex> hold(lock);
                    const std::set<std::string>& seen = patternTopics[from->config.id];
                    topics.insert(seen.begin(), seen.end());
                }
            }
            if (!wanted) continue;
            used.insert(cluster.id);
            {
                std::lock_guard<std::mutex> hold(lock);
                if (stopping) return;
            }
            Client& client = clients[cluster.id];
            Cluster fresh;
            bool ok = connect(client, cluster);
            if (ok && topics.empty()) {
                const rd_kafka_metadata_t* metadata = nullptr;
                ok = rd_kafka_metadata(client.handle, 0, nullptr, &metadata, kAskTimeoutMs) == RD_KAFKA_RESP_ERR_NO_ERROR &&
                     metadata->broker_cnt > 0;
                if (metadata) rd_kafka_metadata_destroy(metadata);
            }
            for (const std::string& name : topics) {
                if (!ok) break;
                rd_kafka_topic_t*& topic = client.topics[name];
                if (topic == nullptr) topic = rd_kafka_topic_new(client.handle, name.c_str(), nullptr);
                if (topic == nullptr) continue;
                const rd_kafka_metadata_t* metadata = nullptr;
                if (rd_kafka_metadata(client.handle, 0, topic, &metadata, kAskTimeoutMs) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                    ok = false;
                    break;
                }
                std::vector<int32_t> ids;
                if (metadata->topic_cnt == 1 && metadata->topics[0].err == RD_KAFKA_RESP_ERR_NO_ERROR) {
                    for (int p = 0; p < metadata->topics[0].partition_cnt; p++) ids.push_back(metadata->topics[0].partitions[p].id);
                    fresh.partitions[name] = (int)ids.size();
                }
                rd_kafka_metadata_destroy(metadata);
                for (int32_t id : ids) {
                    int64_t low = -1, high = -1;
                    const rd_kafka_resp_err_t asked =
                        rd_kafka_query_watermark_offsets(client.handle, name.c_str(), id, &low, &high, kAskTimeoutMs);
                    if (asked == RD_KAFKA_RESP_ERR_NO_ERROR) {
                        fresh.ends[std::make_pair(name, id)] = Ends{low, high};
                    } else if (asked == RD_KAFKA_RESP_ERR__TIMED_OUT || asked == RD_KAFKA_RESP_ERR__TRANSPORT ||
                               asked == RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN) {
                        ok = false;
                        break;
                    }
                }
            }
            {
                std::lock_guard<std::mutex> hold(lock);
                Cluster& c = clusters[cluster.id];
                if (ok) {
                    c.reachable = true;
                    c.downSince = 0;
                    c.partitions.swap(fresh.partitions);
                    c.ends.swap(fresh.ends);
                } else {
                    if (c.reachable || !c.known) c.downSince = unixMillis();
                    c.reachable = false;
                }
                c.known = true;
            }
            // Nothing a client that failed held is trusted: a new one asks next time.
            if (!ok) drop(client);
        }
        for (auto at = clients.begin(); at != clients.end();) {
            if (used.count(at->first)) { ++at; continue; }
            drop(at->second);
            at = clients.erase(at);
        }
        std::lock_guard<std::mutex> hold(lock);
        for (auto at = clusters.begin(); at != clusters.end();) {
            at = used.count(at->first) ? std::next(at) : clusters.erase(at);
        }
    }
};

// --- One shard's clients -----------------------------------------------------

// --- kafka-to-mqtt: an offset committed once its record is safe -------------
//
// AT LEAST ONCE, ACROSS A CRASH. A record's offset may be committed only once
// nothing that took the record could still lose it with the process. A kept
// consumer group holds the record's ticket (ShardTicket) until the record is
// on disk or acknowledged; a live subscriber or a stream of its own takes it
// with no such promise and holds nothing. Per partition the consumer keeps
// the records it has handed over, in offset order, and stores the lowest one
// not yet safe - from the first record on, so a consumer group with nothing
// committed yet does not start again from the end. A crash reads again, from
// Kafka, everything not yet safe: a duplicate for whoever had it already.
//
// BOUNDED by what holds the tickets: a kept group lets go once the record is
// written (write-after, 5 s) or acknowledged, and a Kafka link's own broker
// holds no more than its queue.
struct KafkaRecordSink {
    std::mutex lock;
    struct Finished {
        uint32_t track;
        uint64_t serial;
    };
    std::vector<Finished> finished;   // under lock
    WakeSignal* wake = nullptr;       // under lock; null once its consumer has gone
};

class KafkaRecordTicket : public ShardTicket {
public:
    KafkaRecordTicket(const std::shared_ptr<KafkaRecordSink>& owner, uint32_t track, uint64_t serial)
        : sink(owner), _track(track), _serial(serial) {}
    uint32_t track() const { return _track; }
    uint64_t serial() const { return _serial; }
    const std::shared_ptr<KafkaRecordSink> sink;
    std::atomic<bool> forgotten{false};       // nobody to tell any more
    const void* tag() const override { return sink.get(); }

protected:
    void done() override {
        if (forgotten.load(std::memory_order_acquire)) return;
        std::lock_guard<std::mutex> guard(sink->lock);
        if (sink->wake == nullptr) return;
        sink->finished.push_back(KafkaRecordSink::Finished{_track, _serial});
        sink->wake->signal();
    }

private:
    uint32_t _track;
    uint64_t _serial;
};

struct KafkaPipe::Shard {
    KafkaPipe* pipe = nullptr;
    uint32_t index = 0;
    WakeSignal wake;
    MqttBroker* broker = nullptr;          // set on every call from the shard's thread
    mq_time_t servedAt = 0;
    bool backlog = false;                  // a consumer had more than its budget
    // In service(): a record being published reaches offer() on this same
    // thread (the broker's egress), and a plan taken there would free the
    // mapping and the consumer the record came from. Taken at the next pass.
    bool inService = false;
    std::atomic<uint64_t> held{0};         // acknowledgements waiting on Kafka

    // THE HOLD, one per cluster: records Kafka could not take for a reason
    // that passes (retriable()), kept in order and produced again once the
    // cluster can be reached - at-least-once, as the record was accepted for
    // Kafka. While it holds any, a new record for the cluster joins it behind
    // them rather than overtaking them. A held PUBACK/PUBREC stays held.
    //
    // ORDER, per key, as the broker took the records - through every timeout,
    // outage and sending again. Each record carries its place (`order`, given
    // as the cluster first takes it) through every try, and one that comes
    // back (onDelivery) goes where that place says, whatever order the
    // reports arrive in. A record that comes back means the records after it
    // must not reach Kafka before it does, so:
    //   - the producer never gives up on a record by itself (librdkafka's
    //     message.timeout.ms is off, Topic::timeoutMs): a producer that
    //     could, after its outage, gives up on the older records of a
    //     partition and still delivers the newer ones, and the older ones,
    //     sent again, land behind them. The pipe keeps the timeout instead
    //     (expire()): when a record has waited that long while Kafka took
    //     none of its topic's records, everything the producer has not yet
    //     sent comes back at once (rd_kafka_purge) - the newest of each
    //     partition, all of them, never some.
    //   - once one comes back, the cluster is `fenced`: new records join the
    //     hold, and nothing is sent again until the producers have none of
    //     the cluster's left (`queued` 0) - what is still on its way to Kafka
    //     is older than all of it, and lands, or comes back to its place,
    //     first.
    //
    // BOUND: the producer's own queue.buffering.max.messages and .kbytes,
    // shared - the hold and the producer's queue together never keep more
    // than the producer alone would. A record coming back only moves; a new
    // one with no room fails at once (counted, and a QoS 1/2 publisher told
    // 0x97), as a full producer queue always has.
    struct Held {
        std::shared_ptr<ToKafka> owner;    // the mapping it counts against; sent again by its route
        std::string topic;                 // its Kafka topic
        std::string payload, key;
        bool keyed = false;
        rd_kafka_headers_t* headers = nullptr;   // ours until produced
        int64_t timestamp = 0;             // its record time (Unix ms), kept through every try
        uint64_t deferral = 0;             // a held PUBACK/PUBREC; 0 none
        bool sent = false;                 // handed to a producer before (counted in send)
        uint64_t order = 0;                // its place among the cluster's records (Hold)
        size_t bytes() const { return payload.size() + (keyed ? key.size() : 0); }
    };
    struct Hold {
        std::deque<Held> records;          // by order
        // Records that came back older than the last kept: put in their
        // places once a pass (settle()). One at a time, each into the middle
        // of a long hold, a purge of 60,000 held the shard for seconds.
        std::vector<Held> returned;
        size_t bytes = 0;                  // payload and key, of records and returned
        size_t queued = 0, queuedBytes = 0;   // the cluster's records in the producers now
        uint64_t nextOrder = 1;            // the next record's place
        // A record came back, or the producers were told to give back what
        // they had not sent: new records join the hold, whether or not it
        // has any yet, until those all came back (`queued` 0).
        bool fenced = false;
        bool sending = false;
        bool told = false;                 // the log has said these are sent again (until a delivery succeeds)
        mq_time_t triedAt = 0;             // sending last began, or a record last came back
        size_t maxRecords = 100000, maxBytes = (size_t)65536 * 1024;   // the producer's, made
        size_t count() const { return records.size() + returned.size(); }
        bool room(size_t more) const {
            return count() + queued < maxRecords && bytes + queuedBytes + more <= maxBytes;
        }
        // In its place: after every record older than it - at once when it
        // is the newest, else at the next settle().
        void insert(Held&& record) {
            if (records.empty() || records.back().order < record.order) {
                records.push_back(std::move(record));
            } else {
                returned.push_back(std::move(record));
            }
        }
        void settle() {
            if (returned.empty()) return;
            const auto older = [](const Held& a, const Held& b) { return a.order < b.order; };
            std::stable_sort(returned.begin(), returned.end(), older);
            std::deque<Held> merged;
            std::merge(std::make_move_iterator(records.begin()), std::make_move_iterator(records.end()),
                       std::make_move_iterator(returned.begin()), std::make_move_iterator(returned.end()),
                       std::back_inserter(merged), older);
            records.swap(merged);
            returned.clear();
        }
    };
    std::map<std::string, Hold> holds;     // by cluster id; never erased (a Topic points at one)

    // One Kafka topic on one producer. Its delivery reports count against the
    // mapping that writes to it, kept alive here while its records are out.
    struct Topic {
        std::string name;
        int acks = -1;
        bool uniform = false;
        rd_kafka_topic_t* handle = nullptr;
        std::shared_ptr<ToKafka> owner;
        Hold* hold = nullptr;              // its cluster's
        // message.timeout.ms, as the file set it for this topic: kept by the
        // pipe (expire()), not librdkafka. 0: never.
        mq_time_t timeoutMs = 30000;
        // When Kafka last took one of its records (a delivery that
        // succeeded). A record waits its timeout from when it was handed
        // over or from then, whichever is later (expire()).
        mq_time_t tookAt = 0;
        bool took = false;
        // ITS RECORDS IN THE PRODUCER, in the order they went in: each one's
        // place, its held acknowledgement and when it went. A delivery
        // report finds its own by the message's opaque (a deque keeps an
        // element where it is while others come and go at its ends).
        struct Out {
            uint64_t order = 0;
            uint64_t deferral = 0;
            mq_time_t at = 0;
            bool done = false;
        };
        std::deque<Out> out;
        Out* push(uint64_t order, uint64_t deferral, mq_time_t at) {
            Out entry;
            entry.order = order;
            entry.deferral = deferral;
            entry.at = at;
            out.push_back(entry);
            return &out.back();
        }
    };
    struct Producer {
        std::string clusterId;
        std::string signature;
        rd_kafka_t* handle = nullptr;
        std::vector<std::unique_ptr<Topic>> topics;
        bool retiring = false;             // takes no more; destroyed once Kafka has answered it all
        bool down = false;                 // no broker up, as it last said (onError, onStatistics, a delivery)
        // Kafka refused its login or its certificate, as it last said: not an
        // outage but a setting to fix - what fails meanwhile is failed, not kept.
        std::string refused;
        // What it has not yet sent is asked back (expire()): at once, after a
        // record came back for a reason of its own (purgeNow), or when one has
        // waited its topic's timeout while Kafka took none of the topic's
        // records - then at most once a timeout.
        bool purgeNow = false;
        bool purged = false;
        mq_time_t purgedAt = 0;
        // Why it was asked back, said for each record that comes back.
        rd_kafka_resp_err_t purgeReason = RD_KAFKA_RESP_ERR__MSG_TIMED_OUT;
        Topic* topic(const std::string& name) {
            for (std::unique_ptr<Topic>& t : topics) if (t->name == name) return t.get();
            return nullptr;
        }
    };
    struct Consumer {
        std::string signature;
        std::shared_ptr<FromKafka> from;
        rd_kafka_t* handle = nullptr;
        rd_kafka_queue_t* closing = nullptr;   // being closed, without blocking the shard
        mq_time_t createdAt = 0;
        mq_time_t closingSince = 0;

        // Its last statistics (onConsumerStatistics): every partition of
        // the topics it reads, assigned here (desired) or not.
        struct Part {
            std::string topic;
            int32_t partition = 0;
            bool desired = false;
            std::string fetchState;
            int64_t next = -1, app = -1, committed = -1, low = -1, high = -1, stable = -1;
        };
        std::vector<Part> parts;
        bool statsKnown = false;
        bool brokerUp = false;
        std::string groupState, joinState;
        bool everAssigned = false;
        bool wedged = false, saidWedged = false;   // MODBEE_TEST_KAFKA_WEDGE

        // The watchdog's view of each assigned partition: where it was and
        // since when, and since when it has not been fetching.
        // Kept while a partition is not assigned: records that waited
        // through a rebalance have waited all along.
        struct Progress {
            mq_time_t movedAt = 0, idleSince = 0, assignedAt = 0;
        };
        std::map<std::pair<std::string, int32_t>, Progress> progress;
        // When a record of each partition last reached the shard (consume()):
        // progress is records read - not an offset stored, or a seek.
        std::map<std::pair<std::string, int32_t>, mq_time_t> readAt;

        // when-full: wait - per partition, the record the sessions had no
        // room for: its partition paused, its offset not stored, offered
        // again every kWaitRetryMs (consume()). Destroyed before the handle:
        // librdkafka's own destroy waits for every message it handed out.
        struct Waiting {
            rd_kafka_message_t* record = nullptr;
            size_t next = 0;               // its first MQTT topic not yet taken
            mq_time_t triedAt = 0;
            KafkaRecordTicket* ticket = nullptr;   // held: the topics before `next` took it
        };
        std::map<std::pair<std::string, int32_t>, Waiting> waiting;

        // WHAT IS SAFE (KafkaRecordSink): per partition it reads, the records
        // handed over and not yet safe, in offset order; and what was stored.
        struct Track {
            std::string topic;
            int32_t partition = 0;
            struct Out {
                int64_t offset;
                uint64_t serial;
                bool safe;
            };
            std::deque<Out> out;
            int64_t stored = -1;           // the offset last stored (the next to read after a restart)
            bool dirty = false;
        };
        std::vector<Track> tracks;
        std::map<std::pair<std::string, int32_t>, uint32_t> trackOf;
        std::vector<uint32_t> dirty;       // tracks whose store may have moved
        uint64_t nextSerial = 1;
        std::shared_ptr<KafkaRecordSink> sink = std::make_shared<KafkaRecordSink>();

        // A ticket let go of here, its record not handed over after all (its
        // partition gone): whoever else holds it no longer tells anyone.
        static void forget(KafkaRecordTicket* ticket) {
            if (ticket == nullptr) return;
            ticket->forgotten.store(true, std::memory_order_release);
            ticket->release();
        }
        void letGo() {
            for (auto& w : waiting) {
                rd_kafka_message_destroy(w.second.record);
                forget(w.second.ticket);
                if (from) from->counters->waiting.fetch_sub(1, std::memory_order_relaxed);
            }
            waiting.clear();
            // Nobody to tell from now on; what is parked for a link, let go.
            {
                std::lock_guard<std::mutex> guard(sink->lock);
                sink->wake = nullptr;
                sink->finished.clear();
            }
            const KafkaRecordSink* mine = sink.get();
            shardTicketDrop([mine](ShardTicket* t) { return t->tag() == mine; });
        }
    };

    // A kafka-to-mqtt mapping's watchdog: by id, so it outlives a consumer
    // made anew.
    struct Watchdog {
        bool down = false;                 // Kafka unreachable, as it last saw
        mq_time_t downSince = 0;
        mq_time_t unassignedSince = 0;     // fewer partitions than the topics have
        int level = 0;                     // recoveries tried in this stall
        mq_time_t actedAt = 0, backoff = 0;
        bool checkingAfterOutage = false;
        std::string verdict;
        int64_t verdictSince = 0;
        // Records dropped for their age, not yet said.
        uint64_t staleUnsaid = 0;
        std::string staleTopic;
        int32_t stalePartition = 0;
        int64_t staleFirst = -1, staleLast = -1, staleOldestMs = 0;
        mq_time_t staleSaidAt = 0;
        bool wedged = false;               // MODBEE_TEST_KAFKA_WEDGE, done
    };
    std::map<std::string, Watchdog> watchdogs;
    mq_time_t watchedAt = 0;
    // Shard 0: the health event's last publication, and what it said.
    mq_time_t healthAt = 0;
    std::string healthSaid;
    // Made anew at the next reconcile: consumers by mapping id, producers by
    // cluster id.
    std::set<std::string> renewConsumers, renewProducers;
    std::map<std::string, std::pair<mq_time_t, mq_time_t>> producerRenewal;   // cluster: when, backoff

    // The plan this shard runs, and what it made for it. route[i] is the
    // topic plan->toKafka[i] produces to (null: its cluster has no client).
    std::shared_ptr<const Plan> plan;
    uint64_t generation = 0;
    std::vector<std::unique_ptr<Producer>> producers;
    std::vector<Topic*> route;
    std::vector<Producer*> routeProducer;
    std::vector<std::unique_ptr<Consumer>> consumers;

    // Every client it made, destroyed before its wake-up descriptor closes:
    // librdkafka writes to that descriptor, and a number closed is soon
    // someone else's (a begin() that failed half way used to leave them).
    ~Shard() {
        broker = nullptr;
        for (auto& consumer : consumers) {
            consumer->letGo();
            if (consumer->closing) rd_kafka_queue_destroy(consumer->closing);
            if (consumer->handle) rd_kafka_destroy(consumer->handle);
        }
        for (auto& producer : producers) {
            for (auto& topic : producer->topics) rd_kafka_topic_destroy(topic->handle);
            rd_kafka_destroy(producer->handle);
        }
        for (auto& hold : holds) {
            hold.second.settle();
            for (Held& r : hold.second.records) if (r.headers) rd_kafka_headers_destroy(r.headers);
        }
        wake.close();
    }

    Producer* producerOf(rd_kafka_t* handle) {
        for (std::unique_ptr<Producer>& p : producers) if (p->handle == handle) return p.get();
        return nullptr;
    }
    static void onDelivery(rd_kafka_t*, const rd_kafka_message_t* message, void* opaque);
    static void onError(rd_kafka_t*, int error, const char* reason, void* opaque);
    static int onStatistics(rd_kafka_t*, char* json, size_t length, void* opaque);
    static int onConsumerStatistics(rd_kafka_t*, char* json, size_t length, void* opaque);
    // Takes the pipe's current plan, if it is not the one running.
    bool reconcile(std::string* error);
    Producer* makeProducer(const KafkaClusterConfig& cluster, const std::string& signature, bool allAcks,
                           std::string& error);
    bool makeConsumer(Consumer& consumer, const KafkaClusterConfig& cluster, std::string& error);
    void beginClose(Consumer& consumer);
    void retire();
    void expire(mq_time_t now);
    void consume(Consumer& consumer);
    bool publishRecord(FromKafka& mapping, const rd_kafka_message_t* record, size_t& next,
                       KafkaRecordTicket* ticket);
    void wait(Consumer& consumer, rd_kafka_message_t* record, size_t next, KafkaRecordTicket* ticket);
    uint32_t trackFor(Consumer& consumer, const rd_kafka_message_t* record);
    KafkaRecordTicket* ticketFor(Consumer& consumer, const rd_kafka_message_t* record);
    void handedOver(Consumer& consumer, const rd_kafka_message_t* record, KafkaRecordTicket* ticket);
    void settle(Consumer& consumer);
    void storeSafe(Consumer& consumer);
    void offerWaiting(Consumer& consumer, mq_time_t now);
    void watch(Consumer& consumer, mq_time_t now);
    void watchProducers(mq_time_t now);
    void sendHeld(mq_time_t now);
    void letGoHeld(Held& record, const char* why);
    void noteStale(Watchdog& dog, const FromKafka& from, const rd_kafka_message_t* record, int64_t ageMs);
    void sayStale(Watchdog& dog, const FromKafka& from, mq_time_t now, bool force);
    void reposition(Consumer& consumer, const std::vector<KafkaPartitionHealth>& stuck, bool seek,
                    KafkaRecovery& recovery);
};

// librdkafka's own errors. Only "every broker is unreachable" changes what the
// pipe reports (/readyz): the rest it retries by itself.
void KafkaPipe::Shard::onError(rd_kafka_t* handle, int error, const char* reason, void* opaque) {
    Shard& shard = *static_cast<Shard*>(opaque);
    if (error == RD_KAFKA_RESP_ERR__AUTHENTICATION || error == RD_KAFKA_RESP_ERR_SASL_AUTHENTICATION_FAILED ||
        (error == RD_KAFKA_RESP_ERR__SSL && reason != nullptr && std::strstr(reason, "verify") != nullptr)) {
        if (Producer* producer = shard.producerOf(handle)) {
            producer->refused = reason != nullptr ? reason : rd_kafka_err2str((rd_kafka_resp_err_t)error);
        }
    }
    if (error == RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN) {
        if (Producer* producer = shard.producerOf(handle)) producer->down = true;
        if (!shard.pipe->_brokersDown.exchange(true)) {
            shard.pipe->_brokersDownSince.store(unixMillis(), std::memory_order_relaxed);
            diagnostics::warning("kafka", "kafka: every broker is unreachable (%s) - publishers' acknowledgements wait\n",
                         reason ? reason : "");
        }
    }
}

// librdkafka's statistics, every few seconds: a broker in state "UP" means
// Kafka can be reached. This is what turns /readyz back to ready after an
// outage on a server with no traffic (a delivery would also, but there may be
// none). A substring test, not a parse: the document is librdkafka's own.
int KafkaPipe::Shard::onStatistics(rd_kafka_t* handle, char* json, size_t length, void* opaque) {
    Shard& shard = *static_cast<Shard*>(opaque);
    const std::string stats(json, length);
    const bool up = stats.find("\"state\":\"UP\"") != std::string::npos;
    if (Producer* producer = shard.producerOf(handle)) {
        producer->down = !up;
        if (up) producer->refused.clear();
    }
    if (shard.pipe->_brokersDown.exchange(!up, std::memory_order_relaxed) != !up) {
        shard.pipe->_brokersDownSince.store(up ? 0 : unixMillis(), std::memory_order_relaxed);
        if (up) shard.pipe->_brokersUpAt.store(unixMillis(), std::memory_order_relaxed);
    }
    return 0;   // librdkafka frees the document
}

// A consumer's statistics, inside rd_kafka_consumer_poll() on the shard's own
// thread: where each partition is, read by the watchdog (watch()). Its lag is
// the sum of every assigned partition's consumer_lag (-1, not known, for one
// it has no position in yet).
int KafkaPipe::Shard::onConsumerStatistics(rd_kafka_t*, char* json, size_t length, void* opaque) {
    Consumer& consumer = *static_cast<Consumer*>(opaque);
    json::Value doc;
    if (!json::parse(std::string(json, length), doc)) return 0;
    consumer.statsKnown = true;
    consumer.parts.clear();
    int64_t lag = 0;
    bool known = false, fetching = false;
    for (const auto& topic : doc["topics"].fields) {
        for (const auto& partition : topic.second["partitions"].fields) {
            const json::Value& p = partition.second;
            const long long id = p.integer("partition", -1);
            if (id < 0) continue;   // librdkafka's own unassigned queue
            Consumer::Part part;
            part.topic = topic.first;
            part.partition = (int32_t)id;
            part.desired = p.flag("desired");
            part.fetchState = p.str("fetch_state");
            // librdkafka says -1001 for "no offset": every negative is not known.
            const auto offset = [&](const char* name) { const long long v = p.integer(name, -1); return v < 0 ? -1 : (int64_t)v; };
            part.next = offset("next_offset");
            part.app = offset("app_offset");
            part.committed = offset("committed_offset");
            part.low = offset("lo_offset");
            part.high = offset("hi_offset");
            part.stable = offset("ls_offset");
            const long long one = p.integer("consumer_lag", -1);
            if (part.desired && one >= 0) { lag += one; known = true; }
            if (part.desired && part.fetchState == "active") fetching = true;
            consumer.parts.push_back(part);
        }
    }
    consumer.brokerUp = false;
    for (const auto& broker : doc["brokers"].fields) {
        if (broker.second.integer("nodeid", -1) >= 0 && broker.second.str("state") == "UP") consumer.brokerUp = true;
    }
    consumer.groupState = doc["cgrp"].str("state");
    consumer.joinState = doc["cgrp"].str("join_state");
    consumer.from->counters->lag.store(known ? lag : -1, std::memory_order_relaxed);
    // Fetching at a position: what it reads from now on reaches it (a lag stays -1 on a quiet topic until a record
    // is read, so it cannot say this).
    consumer.from->counters->fetching.store(fetching, std::memory_order_relaxed);
    return 0;
}

void KafkaMappingCounters::noteFailure(const std::string& mapping, const char* why, bool queueWasFull, int64_t now) {
    failed.fetch_add(1, std::memory_order_relaxed);
    if (queueWasFull) queueFull.fetch_add(1, std::memory_order_relaxed);
    int64_t none = 0;
    failingSince.compare_exchange_strong(none, now, std::memory_order_relaxed);
    std::string reason = why != nullptr ? why : "unknown";
    bool log = false;
    {
        std::lock_guard<std::mutex> guard(healthLock);
        lastFailure = reason;
        lastFailureAt = now;
        if (now - failureLoggedAt >= 1000) {
            failureLoggedAt = now;
            log = true;
        }
    }
    // Never silent: a burst that fails and then recovers within the minute the
    // stalled check waits for left only a count, and nobody could say why.
    if (log) {
        diagnostics::warning("kafka", "mqtt-to-kafka %s: records failed: %s - the publishers were refused (QoS 1/2) or the "
                                      "records lost (QoS 0)\n", mapping.c_str(), reason.c_str());
    }
}

void KafkaMappingCounters::noteRetry(const std::string& mapping, const char* why, int64_t now) {
    retried.fetch_add(1, std::memory_order_relaxed);
    int64_t none = 0;
    const bool began = failingSince.compare_exchange_strong(none, now, std::memory_order_relaxed);
    std::string reason = std::string(why != nullptr ? why : "unknown") + " (kept, to be sent again)";
    // SAID WHEN IT BEGINS, then once a minute while it lasts - not every
    // second of an outage: nothing is lost, and the counters say the rest.
    bool log = false;
    {
        std::lock_guard<std::mutex> guard(healthLock);
        lastFailure = reason;
        lastFailureAt = now;
        if (began || now - retryLoggedAt >= 60000) {
            retryLoggedAt = now;
            log = true;
        }
    }
    if (log) {
        diagnostics::warning("kafka", "mqtt-to-kafka %s: Kafka could not take records: %s - kept, in order, and sent "
                                      "again once it can (%lld kept now)\n",
                             mapping.c_str(), why != nullptr ? why : "unknown",
                             (long long)holding.load(std::memory_order_relaxed));
    }
}

// Runs inside rd_kafka_poll(), on the shard's own thread.
void KafkaPipe::Shard::onDelivery(rd_kafka_t* handle, const rd_kafka_message_t* message, void* opaque) {
    Shard& shard = *static_cast<Shard*>(opaque);
    Topic& topic = *static_cast<Topic*>(rd_kafka_topic_opaque(message->rkt));
    KafkaMappingCounters& counters = *topic.owner->counters;
    Topic::Out& out = *static_cast<Topic::Out*>(message->_private);
    const uint64_t deferral = out.deferral, order = out.order;
    out.done = true;
    while (!topic.out.empty() && topic.out.front().done) topic.out.pop_front();
    Hold& hold = *topic.hold;
    const size_t bytes = message->len + message->key_len;
    if (hold.queued > 0) hold.queued--;
    hold.queuedBytes = hold.queuedBytes > bytes ? hold.queuedBytes - bytes : 0;
    Producer* producer = shard.producerOf(handle);
    const bool refused = producer != nullptr && !producer->refused.empty();
    // Given back as the pipe asked (expire()): said as why it was asked.
    const char* why = message->err == RD_KAFKA_RESP_ERR__PURGE_QUEUE && producer != nullptr
                          ? rd_kafka_err2str(producer->purgeReason) : rd_kafka_err2str(message->err);
    if (message->err != RD_KAFKA_RESP_ERR_NO_ERROR && retriable(message->err) && !refused) {
        // Kept, in its place in the hold (see Hold), and sent again once
        // Kafka can be reached. Its acknowledgement stays held. Whatever the
        // producer has after it comes back too, and the cluster's new
        // records wait behind it.
        if (message->err != RD_KAFKA_RESP_ERR__PURGE_QUEUE && producer != nullptr) {
            producer->purgeNow = true;
            producer->purgeReason = message->err;
        }
        Held record;
        record.owner = topic.owner;
        record.topic = topic.name;
        if (message->payload != nullptr) record.payload.assign((const char*)message->payload, message->len);
        if (message->key != nullptr) {
            record.key.assign((const char*)message->key, message->key_len);
            record.keyed = true;
        }
        rd_kafka_headers_t* headers = nullptr;
        if (rd_kafka_message_headers(message, &headers) == RD_KAFKA_RESP_ERR_NO_ERROR && headers != nullptr) {
            record.headers = rd_kafka_headers_copy(headers);
        }
        record.timestamp = rd_kafka_message_timestamp(message, nullptr);
        if (record.timestamp <= 0) record.timestamp = unixMillis();
        record.deferral = deferral;
        record.sent = true;
        record.order = order;
        hold.bytes += record.bytes();
        hold.insert(std::move(record));
        hold.fenced = true;
        hold.sending = false;
        hold.triedAt = mq_millis();
        counters.holding.fetch_add(1, std::memory_order_relaxed);
        counters.noteRetry(topic.owner->config.id, why, unixMillis());
        return;
    }
    if (message->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
        topic.tookAt = mq_millis();
        topic.took = true;
        if (producer != nullptr) {
            producer->down = false;
            producer->refused.clear();
        }
        if (shard.pipe->_brokersDown.exchange(false, std::memory_order_relaxed)) {
            shard.pipe->_brokersDownSince.store(0, std::memory_order_relaxed);
            shard.pipe->_brokersUpAt.store(unixMillis(), std::memory_order_relaxed);
        }
        counters.success.fetch_add(1, std::memory_order_relaxed);
        counters.lastSuccessAt.store(unixMillis(), std::memory_order_relaxed);
        // KAFKA TAKES RECORDS AGAIN, as a delivery shows - said once, as the
        // failing ends; and this cluster's kept records, sent again from
        // here on, are said once more should it fail again.
        const int64_t failingSince = counters.failingSince.exchange(0, std::memory_order_relaxed);
        hold.told = false;
        if (failingSince != 0) {
            diagnostics::warning("kafka", "mqtt-to-kafka %s: Kafka takes records again, after %lld s - those kept are "
                                          "sent again, in order\n",
                                 topic.owner->config.id.c_str(), (long long)((unixMillis() - failingSince) / 1000));
        }
        const int64_t latency = rd_kafka_message_latency(message);
        if (latency > 0) counters.latencyMicros.fetch_add((uint64_t)latency, std::memory_order_relaxed);
    } else if (refused) {
        counters.noteFailure(topic.owner->config.id,
                             (std::string(why) + " - Kafka refused the connection: " + producer->refused).c_str(),
                             false, unixMillis());
    } else {
        counters.noteFailure(topic.owner->config.id, why, false, unixMillis());
    }
    if (deferral == 0) return;
    shard.held.fetch_sub(1, std::memory_order_relaxed);
    if (shard.broker == nullptr) return;    // shutting down: nobody to tell
    if (message->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
        shard.broker->concludeDeferred(deferral, 1, 0);
    } else {
        const uint8_t reason = message->err == RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE
                                   ? kImplementationError : kQuotaExceeded;
        shard.broker->concludeDeferred(deferral, 1, 1, reason);
    }
}

const char* KafkaPipe::libraryVersion() { return rd_kafka_version_str(); }

std::string KafkaPipe::libraryFeatures() {
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    char features[512] = "";
    size_t size = sizeof features;
    if (rd_kafka_conf_get(conf, "builtin.features", features, &size) != RD_KAFKA_CONF_OK) features[0] = 0;
    rd_kafka_conf_destroy(conf);
    std::string out(features);
    for (char& c : out) if (c == ',') c = ' ';
    return out;
}

// --- Construction ------------------------------------------------------------

KafkaPipe::KafkaPipe(const ServerConfig& config) {
    _plan = makePlan(config);
}

KafkaPipe::~KafkaPipe() {
    if (_watch) _watch->stop();
    // Each shard's clients go with it (~Shard).
    for (std::unique_ptr<Shard>& shard : _shards) shard->broker = nullptr;
}

std::shared_ptr<const KafkaPipe::Plan> KafkaPipe::makePlan(const ServerConfig& section) {
    // Under _planLock, or before anything else can see the pipe.
    std::shared_ptr<Plan> plan(new Plan());
    plan->clusters = section.clusters;
    std::set<std::string> ids;
    const auto countersFor = [&](const std::string& id) {
        ids.insert(id);
        std::shared_ptr<KafkaMappingCounters>& counters = _counters[id];
        if (!counters) counters.reset(new KafkaMappingCounters());
        return counters;
    };
    for (const MqttToKafkaConfig& m : section.toKafka) {
        std::shared_ptr<ToKafka> to(new ToKafka());
        to->config = m;
        to->counters = countersFor(m.id);
        plan->toKafka.push_back(to);
    }
    for (const KafkaToMqttConfig& m : section.fromKafka) {
        std::shared_ptr<FromKafka> from(new FromKafka());
        from->config = m;
        from->counters = countersFor(m.id);
        from->owner = ownerOf(m.id, _shardCount);
        plan->fromKafka.push_back(from);
    }
    // A mapping deleted takes its counters with it; made again, it counts
    // from zero.
    for (auto at = _counters.begin(); at != _counters.end();) {
        at = ids.count(at->first) ? std::next(at) : _counters.erase(at);
    }
    return plan;
}

std::shared_ptr<const KafkaPipe::Plan> KafkaPipe::currentPlan(uint64_t& generation) const {
    std::lock_guard<std::mutex> hold(_planLock);
    generation = _generation.load(std::memory_order_acquire);
    return _plan;
}

bool KafkaPipe::begin(size_t shards, std::string& error) {
    {
        std::lock_guard<std::mutex> hold(_planLock);
        _shardCount = shards;
        // The consumers' shards, now that there is a number of them.
        std::shared_ptr<Plan> plan(new Plan(*_plan));
        for (std::shared_ptr<FromKafka>& from : plan->fromKafka) {
            std::shared_ptr<FromKafka> placed(new FromKafka(*from));
            placed->owner = ownerOf(placed->config.id, shards);
            from = placed;
        }
        _plan = plan;
    }
    for (size_t s = 0; s < shards; s++) {
        std::unique_ptr<Shard> shard(new Shard());
        shard->pipe = this;
        shard->index = (uint32_t)s;
        if (!shard->wake.open()) {
            error = "kafka: no wake-up descriptor for shard " + std::to_string(s);
            return false;
        }
        // Its clients, here before its thread starts; later on its thread.
        if (!shard->reconcile(&error)) return false;
        _shards.push_back(std::move(shard));
    }
    _watch.reset(new Watch());
    _watch->pipe = this;
    _watch->start();
    return true;
}

bool KafkaPipe::apply(const ServerConfig& section, std::string& error) {
    // EVERY CLIENT IT NEEDS IS TRIED FIRST, here on the caller's thread and
    // then let go: a setting librdkafka refuses, a TLS file that is not there,
    // is a refused change and not a shard left without a producer.
    for (const KafkaClusterConfig& cluster : section.clusters) {
        bool produced = false, allAcks = true;
        for (const MqttToKafkaConfig& m : section.toKafka) {
            if (m.cluster != cluster.id) continue;
            produced = true;
            allAcks = allAcks && m.acks == -1;
        }
        if (produced) {
            rd_kafka_conf_t* conf = producerConf(cluster, allAcks, "modbee-check-" + cluster.id, error);
            if (conf == nullptr) return false;
            char reason[512];
            rd_kafka_t* probe = rd_kafka_new(RD_KAFKA_PRODUCER, conf, reason, sizeof reason);
            if (probe == nullptr) {
                rd_kafka_conf_destroy(conf);
                error = "kafka cluster " + cluster.id + ": " + reason;
                return false;
            }
            for (const MqttToKafkaConfig& m : section.toKafka) {
                if (m.cluster != cluster.id) continue;
                mq_time_t timeoutMs = 0;
                rd_kafka_topic_conf_t* tconf = topicConf(probe, m, timeoutMs, error);
                if (tconf == nullptr) {
                    rd_kafka_destroy(probe);
                    return false;
                }
                rd_kafka_topic_conf_destroy(tconf);
            }
            rd_kafka_destroy(probe);
        }
    }
    for (const KafkaToMqttConfig& m : section.fromKafka) {
        const KafkaClusterConfig* cluster = section.cluster(m.cluster);
        if (cluster == nullptr) {
            error = "kafka mapping " + m.id + ": no cluster \"" + m.cluster + "\"";
            return false;
        }
        rd_kafka_conf_t* conf = consumerConf(*cluster, m, error);
        if (conf == nullptr) return false;
        rd_kafka_conf_destroy(conf);
    }
    {
        std::lock_guard<std::mutex> hold(_planLock);
        _plan = makePlan(section);
        _generation.fetch_add(1, std::memory_order_release);
    }
    // Each shard takes it at once, not at its next message.
    for (std::unique_ptr<Shard>& shard : _shards) shard->wake.signal();
    return true;
}

// --- A shard takes a plan, on its own thread ------------------------------------

KafkaPipe::Shard::Producer* KafkaPipe::Shard::makeProducer(const KafkaClusterConfig& cluster,
                                                           const std::string& signature, bool allAcks,
                                                           std::string& error) {
    const std::string clientId = "modbee-s" + std::to_string(index) + "-" + cluster.id;
    rd_kafka_conf_t* conf = producerConf(cluster, allAcks, clientId, error);
    if (conf == nullptr) return nullptr;
    rd_kafka_conf_set_dr_msg_cb(conf, &Shard::onDelivery);
    rd_kafka_conf_set_error_cb(conf, &Shard::onError);
    rd_kafka_conf_set_stats_cb(conf, &Shard::onStatistics);
    rd_kafka_conf_set_opaque(conf, this);
    char reason[512];
    rd_kafka_t* handle = rd_kafka_new(RD_KAFKA_PRODUCER, conf, reason, sizeof reason);
    if (handle == nullptr) {
        rd_kafka_conf_destroy(conf);
        error = "kafka cluster " + cluster.id + ": " + reason;
        return nullptr;
    }
    rd_kafka_queue_t* queue = rd_kafka_queue_get_main(handle);
    wakeOnEvents(queue, wake);
    rd_kafka_queue_destroy(queue);
    std::unique_ptr<Producer> producer(new Producer());
    producer->clusterId = cluster.id;
    producer->signature = signature;
    producer->handle = handle;
    producers.push_back(std::move(producer));
    // The hold shares the producer's allowance (Hold), as librdkafka took it.
    Hold& hold = holds[cluster.id];
    hold.maxRecords = (size_t)producerSetting(handle, "queue.buffering.max.messages", (long long)hold.maxRecords);
    hold.maxBytes = (size_t)producerSetting(handle, "queue.buffering.max.kbytes", (long long)(hold.maxBytes / 1024)) * 1024;
    return producers.back().get();
}

bool KafkaPipe::Shard::makeConsumer(Consumer& consumer, const KafkaClusterConfig& cluster, std::string& error) {
    const KafkaToMqttConfig& mapping = consumer.from->config;
    rd_kafka_conf_t* conf = consumerConf(cluster, mapping, error);
    if (conf == nullptr) return false;
    rd_kafka_conf_set_stats_cb(conf, &Shard::onConsumerStatistics);
    rd_kafka_conf_set_opaque(conf, &consumer);
    char reason[512];
    rd_kafka_t* handle = rd_kafka_new(RD_KAFKA_CONSUMER, conf, reason, sizeof reason);
    if (handle == nullptr) {
        rd_kafka_conf_destroy(conf);
        error = "kafka mapping " + mapping.id + ": " + reason;
        return false;
    }
    rd_kafka_poll_set_consumer(handle);
    consumer.createdAt = mq_millis();
    {
        std::lock_guard<std::mutex> guard(consumer.sink->lock);
        consumer.sink->wake = &wake;       // a ticket let go of wakes this shard (settle())
    }
    rd_kafka_queue_t* queue = rd_kafka_queue_get_consumer(handle);
    wakeOnEvents(queue, wake);
    rd_kafka_queue_destroy(queue);

    const bool pattern = !mapping.kafkaTopicPattern.empty();
    rd_kafka_topic_partition_list_t* topics =
        rd_kafka_topic_partition_list_new(pattern ? 1 : (int)mapping.kafkaTopics.size());
    if (pattern) {
        rd_kafka_topic_partition_list_add(topics, mapping.kafkaTopicPattern.c_str(), RD_KAFKA_PARTITION_UA);
    } else {
        for (const std::string& t : mapping.kafkaTopics) {
            rd_kafka_topic_partition_list_add(topics, t.c_str(), RD_KAFKA_PARTITION_UA);
        }
    }
    const rd_kafka_resp_err_t subscribed = rd_kafka_subscribe(handle, topics);
    rd_kafka_topic_partition_list_destroy(topics);
    if (subscribed != RD_KAFKA_RESP_ERR_NO_ERROR) {
        rd_kafka_destroy(handle);
        error = "kafka mapping " + mapping.id + ": " + rd_kafka_err2str(subscribed);
        return false;
    }
    consumer.handle = handle;
    return true;
}

// Leaves its group and commits what it stored, without blocking the shard:
// the close runs on its own queue, which retire() polls.
void KafkaPipe::Shard::beginClose(Consumer& consumer) {
    if (consumer.handle == nullptr || consumer.closing != nullptr) return;
    // What it waited to publish was never stored: whoever reads the
    // partition next reads it again.
    consumer.letGo();
    consumer.closing = rd_kafka_queue_new(consumer.handle);
    consumer.closingSince = mq_millis();
    rd_kafka_error_t* failed = rd_kafka_consumer_close_queue(consumer.handle, consumer.closing);
    if (failed != nullptr) rd_kafka_error_destroy(failed);
}

// What a new plan replaced, let go once it is done: a producer once Kafka
// has answered every record it holds (each answer concludes a held PUBACK), a
// consumer once its close has finished.
void KafkaPipe::Shard::retire() {
    for (auto at = producers.begin(); at != producers.end();) {
        Producer& p = **at;
        if (!p.retiring) { ++at; continue; }
        for (int n = 0; n < 64 && rd_kafka_poll(p.handle, 0) > 0; n++) {
        }
        if (rd_kafka_outq_len(p.handle) > 0) { ++at; continue; }
        for (auto& topic : p.topics) rd_kafka_topic_destroy(topic->handle);
        rd_kafka_destroy(p.handle);
        at = producers.erase(at);
    }
    for (auto at = consumers.begin(); at != consumers.end();) {
        Consumer& c = **at;
        if (c.closing == nullptr) { ++at; continue; }
        // A close may hand back the group's revocation, which must be
        // answered (no rebalance callback is set) or the close never ends.
        while (rd_kafka_event_t* event = rd_kafka_queue_poll(c.closing, 0)) {
            if (rd_kafka_event_type(event) == RD_KAFKA_EVENT_REBALANCE &&
                rd_kafka_event_error(event) == RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS) {
                const char* protocol = rd_kafka_rebalance_protocol(c.handle);
                if (protocol != nullptr && std::strcmp(protocol, "COOPERATIVE") == 0) {
                    rd_kafka_error_t* failed =
                        rd_kafka_incremental_unassign(c.handle, rd_kafka_event_topic_partition_list(event));
                    if (failed) rd_kafka_error_destroy(failed);
                } else {
                    rd_kafka_assign(c.handle, nullptr);
                }
            }
            rd_kafka_event_destroy(event);
        }
        if (!rd_kafka_consumer_closed(c.handle)) {
            if (mq_elapsed(c.closingSince, mq_millis()) < kCloseGiveUpMs) { ++at; continue; }
            // A consumer that cannot even close - the one a recovery replaces,
            // say - is let go without it: Kafka drops it from the group when
            // its session times out, and its partitions go to the new one.
            diagnostics::warning("kafka", "kafka-to-mqtt %s: a consumer did not close within %u s - let go without closing\n",
                                 c.from->config.id.c_str(), (unsigned)(kCloseGiveUpMs / 1000));
        }
        rd_kafka_queue_destroy(c.closing);
        rd_kafka_destroy_flags(c.handle, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        at = consumers.erase(at);
    }
}

bool KafkaPipe::Shard::reconcile(std::string* error) {
    uint64_t now = 0;
    std::shared_ptr<const Plan> next = pipe->currentPlan(now);
    if (now == generation) return true;
    bool ok = true;
    std::string why;
    const auto failed = [&](const std::string& reason) {
        ok = false;
        if (error) *error = reason;
        else diagnostics::warning("kafka", "kafka: %s\n", reason.c_str());
    };

    // PRODUCERS: one per cluster that something is produced to.
    std::map<std::string, Producer*> live;
    for (const KafkaClusterConfig& cluster : next->clusters) {
        bool used = false, allAcks = true;
        for (const std::shared_ptr<ToKafka>& to : next->toKafka) {
            if (to->config.cluster != cluster.id) continue;
            used = true;
            allAcks = allAcks && to->config.acks == -1;
        }
        if (!used) continue;
        const std::string signature = clusterSignature(cluster) + (allAcks ? "idempotent" : "plain");
        Producer* keep = nullptr;
        for (std::unique_ptr<Producer>& p : producers) {
            if (!p->retiring && p->clusterId == cluster.id) keep = p.get();
        }
        // Kept, unless a topic it already writes to is asked for with other
        // acks or partitioning: librdkafka keeps one topic object per name, so
        // that takes a producer of its own.
        bool reusable = keep != nullptr && keep->signature == signature && !renewProducers.count(cluster.id);
        for (const std::shared_ptr<ToKafka>& to : next->toKafka) {
            if (!reusable || to->config.cluster != cluster.id) continue;
            const Topic* t = keep->topic(to->config.kafkaTopic);
            if (t != nullptr && (t->acks != to->config.acks || t->uniform != to->config.uniform)) reusable = false;
        }
        if (!reusable) {
            if (keep != nullptr) keep->retiring = true;
            keep = makeProducer(cluster, signature, allAcks, why);
            if (keep == nullptr) failed(why);
        }
        if (keep != nullptr) live[cluster.id] = keep;
    }
    for (std::unique_ptr<Producer>& p : producers) {
        if (!live.count(p->clusterId) || live[p->clusterId] != p.get()) p->retiring = true;
    }

    // ROUTES: each mapping's topic on its cluster's producer.
    route.assign(next->toKafka.size(), nullptr);
    routeProducer.assign(next->toKafka.size(), nullptr);
    std::set<Topic*> owned;
    for (size_t m = 0; m < next->toKafka.size(); m++) {
        const std::shared_ptr<ToKafka>& to = next->toKafka[m];
        auto p = live.find(to->config.cluster);
        if (p == live.end()) continue;
        Producer& producer = *p->second;
        Topic* topic = producer.topic(to->config.kafkaTopic);
        if (topic == nullptr) {
            mq_time_t timeoutMs = 0;
            rd_kafka_topic_conf_t* tconf = topicConf(producer.handle, to->config, timeoutMs, why);
            if (tconf == nullptr) {
                failed(why);
                continue;
            }
            std::unique_ptr<Topic> made(new Topic());
            made->name = to->config.kafkaTopic;
            made->acks = to->config.acks;
            made->uniform = to->config.uniform;
            made->hold = &holds[to->config.cluster];
            made->timeoutMs = timeoutMs;
            rd_kafka_topic_conf_set_opaque(tconf, made.get());
            made->handle = rd_kafka_topic_new(producer.handle, made->name.c_str(), tconf);
            if (made->handle == nullptr) {
                failed("kafka mapping " + to->config.id + ": " + rd_kafka_err2str(rd_kafka_last_error()));
                continue;
            }
            producer.topics.push_back(std::move(made));
            topic = producer.topics.back().get();
        }
        // Its reports count against the first mapping writing to it.
        if (owned.insert(topic).second) topic->owner = to;
        route[m] = topic;
        routeProducer[m] = &producer;
    }

    // CONSUMERS: each kafka-to-mqtt mapping on the shard that owns it - kept
    // when only its MQTT side changed, made anew when its Kafka side did.
    std::set<Consumer*> kept;
    for (const std::shared_ptr<FromKafka>& from : next->fromKafka) {
        if (from->owner != index) continue;
        const KafkaClusterConfig* cluster = next->cluster(from->config.cluster);
        if (cluster == nullptr) continue;
        std::string signature = clusterSignature(*cluster) + from->config.group + '\n' +
                                from->config.kafkaTopicPattern + '\n';
        for (const std::string& t : from->config.kafkaTopics) signature += t + ',';
        Consumer* match = nullptr;
        for (std::unique_ptr<Consumer>& c : consumers) {
            if (c->closing == nullptr && c->from->config.id == from->config.id) match = c.get();
        }
        if (match != nullptr && match->signature == signature && !renewConsumers.count(from->config.id)) {
            match->from = from;
            kept.insert(match);
            continue;
        }
        if (match != nullptr) beginClose(*match);
        std::unique_ptr<Consumer> made(new Consumer());
        made->signature = signature;
        made->from = from;
        if (!makeConsumer(*made, *cluster, why)) {
            failed(why);
            continue;
        }
        kept.insert(made.get());
        consumers.push_back(std::move(made));
    }
    for (std::unique_ptr<Consumer>& c : consumers) {
        if (!kept.count(c.get())) beginClose(*c);
    }

    renewConsumers.clear();
    renewProducers.clear();
    plan = next;
    generation = now;
    return ok;
}

// A KAFKA LINK'S DELIVERY, ENDED (prepare()): one lost - expired, or its
// session gone - never reaches the connection to be taken back, and its ticket
// would hold its partition's commit for good. Let go: what MQTT itself
// discarded counts as handled. Acknowledged, the connection took it already.
// On the link broker's own thread.
namespace {
void onLinkConfirm(void*, uint64_t confirm, MqttBrokerConfirm what, uint32_t, uint32_t) {
    if (what != MqttBrokerConfirm::Lost || confirm == 0) return;
    if (ShardTicket* parked = shardTicketTake(confirm)) parked->release();
}
} // namespace

void KafkaPipe::prepare(uint32_t, MqttBroker& broker) {
    // Only a link's pipe (its in-mapping skips the link's own records): on any
    // other broker the confirmations are someone else's (the Application API's).
    std::shared_ptr<const Plan> plan;
    {
        std::lock_guard<std::mutex> hold(_planLock);
        plan = _plan;
    }
    bool link = false;
    for (const std::shared_ptr<FromKafka>& from : plan->fromKafka) link = link || !from->config.skipLink.empty();
    if (link) broker.onConfirm(&onLinkConfirm, nullptr);
}

int KafkaPipe::waitHandle(uint32_t shard) {
    return shard < _shards.size() ? _shards[shard]->wake.handle() : -1;
}

uint32_t KafkaPipe::offer(uint32_t shardIndex, MqttBroker& broker, const MqttBrokerRouted& message,
                          uint64_t deferral) {
    Shard& shard = *_shards[shardIndex];
    shard.broker = &broker;
    // A plan changed since the last message: one atomic read to know.
    if (!shard.inService && shard.generation != _generation.load(std::memory_order_acquire)) {
        shard.reconcile(nullptr);
    }
    const KafkaOrigin* origin = static_cast<const KafkaOrigin*>(message.origin);
    if (origin != nullptr && origin->magic != KafkaOrigin().magic) origin = nullptr;

    uint32_t parties = 0;
    const Plan& plan = *shard.plan;
    for (size_t m = 0; m < plan.toKafka.size(); m++) {
        ToKafka& to = *plan.toKafka[m];
        const MqttToKafkaConfig& mapping = to.config;
        bool matches = false;
        for (const std::string& filter : mapping.filters) {
            if (mq_topicMatches(spanOf(filter), message.topic)) { matches = true; break; }
        }
        for (const std::string& filter : mapping.excludeFilters) {
            if (matches && mq_topicMatches(spanOf(filter), message.topic)) matches = false;
        }
        if (!matches) continue;
        // Never back where it came from: that is a loop, not a mapping.
        if (origin != nullptr && origin->cluster != nullptr && *origin->cluster == mapping.cluster &&
            mapping.kafkaTopic == origin->topic) {
            continue;
        }
        // A link's out-mapping: nothing read from Kafka goes out again, whatever topic it came from.
        if (mapping.skipFromKafka && origin != nullptr) continue;
        if (shard.route[m] == nullptr) continue;
        rd_kafka_topic_t* topic = shard.route[m]->handle;

        // The acknowledgement waits for Kafka only for a client's QoS 1/2
        // publish on a mapping that asks for it. Everything else is sent and
        // its outcome counted.
        const bool wait = deferral != 0 && mapping.acknowledgeOnKafka;

        std::string key;
        bool keyed = true;
        switch (mapping.key) {
        case KafkaKeyMode::Topic: key = toText(message.topic); break;
        case KafkaKeyMode::ClientId: key = toText(message.clientId); keyed = !key.empty(); break;
        case KafkaKeyMode::None: keyed = false; break;
        case KafkaKeyMode::Template: key = expandKey(mapping.keyTemplate, message.topic, message.clientId); break;
        }

        // HEADERS: the envelope (KafkaEnvelope.h), or the placeholders asked
        // for; then the fixed ones.
        rd_kafka_headers_t* headers = nullptr;
        size_t headerBytes = 0;
        if (mapping.allHeaders || !mapping.headers.empty()) {
            headers = rd_kafka_headers_new(8);
            headerBytes = kafkaWriteEnvelope(headers, &mapping, message.topic, message.qos, message.retain,
                                             message.clientId, message.userName, message.properties);
        }

        // TOO LARGE FOR THIS MAPPING: never sent, never truncated. At MQTT 5
        // the publisher is told 0x83; at 3.1.1 it cannot be, and it is counted.
        const size_t recordBytes = message.payload.length + (keyed ? key.size() : 0) + headerBytes;
        if (recordBytes > mapping.maxRecordBytes) {
            if (headers) rd_kafka_headers_destroy(headers);
            to.counters->tooLarge.fetch_add(1, std::memory_order_relaxed);
            if (deferral != 0) {
                broker.concludeDeferred(deferral, 1, 1, kImplementationError);
                parties++;
            }
            continue;
        }

        // KAFKA COULD NOT TAKE THE CLUSTER'S LAST RECORDS: they are kept (the
        // hold), and this one waits behind them - never overtaking them, nor
        // any still coming back (fenced).
        Shard::Hold& hold = *shard.route[m]->hold;
        const size_t bytes = message.payload.length + (keyed ? key.size() : 0);
        if (hold.count() != 0 || hold.fenced) {
            if (!hold.room(bytes)) {
                // As a full producer queue: refused at once, never silent.
                to.counters->noteFailure(to.config.id, "no room to keep it while Kafka cannot take the records before "
                                         "it (queue.buffering.max.messages / .kbytes)", true, unixMillis());
                if (headers) rd_kafka_headers_destroy(headers);
                if (deferral != 0) {
                    broker.concludeDeferred(deferral, 1, 1, kQuotaExceeded);
                    parties++;
                }
                continue;
            }
            Shard::Held record;
            record.owner = shard.route[m]->owner;
            record.topic = shard.route[m]->name;
            record.payload.assign((const char*)message.payload.data, message.payload.length);
            record.key = key;
            record.keyed = keyed;
            record.headers = headers;
            record.timestamp = unixMillis();
            record.deferral = wait ? deferral : 0;
            record.order = hold.nextOrder++;
            hold.bytes += bytes;
            hold.records.push_back(std::move(record));
            shard.route[m]->owner->counters->holding.fetch_add(1, std::memory_order_relaxed);
            if (wait) {
                shard.held.fetch_add(1, std::memory_order_relaxed);
                parties++;
            } else if (deferral != 0) {
                broker.concludeDeferred(deferral, 1, 0);
                parties++;
            }
            continue;
        }

        rd_kafka_vu_t vu[6];
        size_t n = 0;
        vu[n].vtype = RD_KAFKA_VTYPE_RKT; vu[n].u.rkt = topic; n++;
        vu[n].vtype = RD_KAFKA_VTYPE_VALUE;
        vu[n].u.mem.ptr = (void*)message.payload.data;
        vu[n].u.mem.size = message.payload.length; n++;
        if (keyed) {
            vu[n].vtype = RD_KAFKA_VTYPE_KEY;
            vu[n].u.mem.ptr = (void*)key.data();
            vu[n].u.mem.size = key.size(); n++;
        }
        if (headers) { vu[n].vtype = RD_KAFKA_VTYPE_HEADERS; vu[n].u.headers = headers; n++; }
        vu[n].vtype = RD_KAFKA_VTYPE_MSGFLAGS; vu[n].u.i32 = RD_KAFKA_MSG_F_COPY; n++;
        vu[n].vtype = RD_KAFKA_VTYPE_OPAQUE;
        vu[n].u.ptr = shard.route[m]->push(hold.nextOrder, wait ? deferral : 0, mq_millis()); n++;

        // Never blocks: RD_KAFKA_MSG_F_BLOCK is not passed. A full queue is
        // the backpressure signal, and it is answered, not waited out.
        rd_kafka_error_t* failure = rd_kafka_produceva(shard.routeProducer[m]->handle, vu, n);
        if (failure != nullptr) {
            shard.route[m]->out.pop_back();
            to.counters->noteFailure(to.config.id, rd_kafka_error_string(failure),
                                     rd_kafka_error_code(failure) == RD_KAFKA_RESP_ERR__QUEUE_FULL, unixMillis());
            rd_kafka_error_destroy(failure);
            if (headers) rd_kafka_headers_destroy(headers);   // still ours when the produce failed
            if (deferral != 0) {
                broker.concludeDeferred(deferral, 1, 1, kQuotaExceeded);
                parties++;
            }
            continue;
        }
        to.counters->send.fetch_add(1, std::memory_order_relaxed);
        hold.nextOrder++;
        hold.queued++;
        hold.queuedBytes += bytes;
        if (wait) {
            shard.held.fetch_add(1, std::memory_order_relaxed);
            parties++;
        } else if (deferral != 0) {
            // acknowledge: routed - the mapping took it, which is a match:
            // the publisher is told success, not 0x10.
            broker.concludeDeferred(deferral, 1, 0);
            parties++;
        }
    }
    return parties;
}

// --- Kafka -> MQTT -----------------------------------------------------------

// Publishes a record from its MQTT topic `next` on. False only for when-full:
// wait, when the sessions had no room for topic `next` - left there, the
// record to be offered again; true when it is done with, taken or not.
bool KafkaPipe::Shard::publishRecord(FromKafka& from, const rd_kafka_message_t* record, size_t& next,
                                     KafkaRecordTicket* ticket) {
    const KafkaToMqttConfig& mapping = from.config;
    const char* kafkaTopic = rd_kafka_topic_name(record->rkt);

    // What the MQTT message is: from the mapping, or from the mqtt-* headers
    // a headers: all mapping wrote - so it republishes as the same message.
    std::vector<std::string> topics;
    uint8_t qos = mapping.qos;
    bool retain = mapping.retain;
    MqttProperties properties;
    std::string contentType = mapping.contentType, responseTopic = mapping.responseTopic;
    std::string correlation;
    bool hasCorrelation = false;
    bool hasFormat = mapping.hasPayloadFormat;
    uint8_t format = mapping.payloadFormat;
    bool hasExpiry = mapping.hasMessageExpiry;
    uint32_t expiry = mapping.messageExpiry;
    std::vector<std::pair<std::string, std::string>> users = mapping.userProperties;

    rd_kafka_headers_t* headers = nullptr;
    const bool hasHeaders = rd_kafka_message_headers(record, &headers) == RD_KAFKA_RESP_ERR_NO_ERROR;
    KafkaEnvelope envelope;
    const bool readable = !hasHeaders || kafkaReadEnvelope(headers, envelope);
    // One this link wrote itself: Kafka has no No Local, so the link has it here.
    if (!mapping.skipLink.empty() && envelope.link == mapping.skipLink) return true;
    if (mapping.fromHeaders && hasHeaders) {
        if (!readable) {
            // A later version of the envelope: not guessed at.
            from.counters->invalid.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        if (envelope.hasTopic) topics.assign(1, envelope.topic);
        if (envelope.hasQos) qos = envelope.qos;
        if (envelope.hasRetain) retain = envelope.retain;
        contentType = envelope.contentType;
        responseTopic = envelope.responseTopic;
        correlation = envelope.correlation;
        hasCorrelation = envelope.hasCorrelation;
        hasFormat = envelope.hasFormat;
        format = envelope.format;
        hasExpiry = envelope.hasExpiry;
        expiry = envelope.expiry;
        users = envelope.users;
    }
    if (topics.empty()) {
        for (const std::string& pattern : mapping.mqttTopics) {
            topics.push_back(expandTopic(pattern, kafkaTopic, record->key, record->key_len));
        }
    }

    // EVERY STRING IS AN MQTT STRING: UTF-8, no more than 65,535 bytes. One
    // that is not would be refused by every client it reached - which drops
    // the connection as malformed, and gets it again on the next session.
    const auto mqttString = [](const std::string& text) {
        return text.size() <= 65535 &&
               mq_validateUtf8((const uint8_t*)text.data(), text.size()) == MqttError::None;
    };
    bool strings = mqttString(contentType) && mqttString(responseTopic);
    for (const auto& user : users) strings = strings && mqttString(user.first) && mqttString(user.second);
    for (const std::string& topic : topics) strings = strings && mqttString(topic);
    if (!strings) {
        from.counters->invalid.fetch_add(1, std::memory_order_relaxed);
        return true;
    }
    if (!contentType.empty()) { properties.contentType = spanOf(contentType); properties.markPresent(MQ_PROP_CONTENT_TYPE); }
    // A Response Topic is a topic name [MQTT-3.3.2-13]: one from a header that
    // is not - a wildcard, bad UTF-8 - is left off rather than handed to every
    // subscriber, which would be right to refuse the whole PUBLISH for it.
    if (!responseTopic.empty() && mq_topicNameIsValid(spanOf(responseTopic))) {
        properties.responseTopic = spanOf(responseTopic);
        properties.markPresent(MQ_PROP_RESPONSE_TOPIC);
    }
    if (hasCorrelation) { properties.correlationData = spanOf(correlation); properties.markPresent(MQ_PROP_CORRELATION_DATA); }
    if (hasFormat) { properties.payloadFormatIndicator = format; properties.markPresent(MQ_PROP_PAYLOAD_FORMAT_INDICATOR); }
    if (hasExpiry) { properties.messageExpiryInterval = expiry; properties.markPresent(MQ_PROP_MESSAGE_EXPIRY_INTERVAL); }
    for (const auto& user : users) properties.addUserProperty(spanOf(user.first), spanOf(user.second));

    // A KAFKA LINK'S RECORD crosses a connection - this broker to the
    // connection reading it, in this process - before a group can keep it:
    // its ticket goes along, parked under a number the message carries
    // (kShardTicketProperty), which the connection takes back and strips.
    static const std::string kTicketName = kShardTicketProperty;
    uint64_t parked = 0;
    std::string parkedText;
    if (ticket != nullptr && !mapping.skipLink.empty()) {
        parked = shardTicketPark(ticket);
        parkedText = std::to_string((unsigned long long)parked);
        if (!properties.addUserProperty(spanOf(kTicketName), spanOf(parkedText))) {
            if (ShardTicket* back = shardTicketTake(parked)) back->release();
            parked = 0;
        }
    }
    size_t routed = 0;
    ShardTicketScope handing(ticket);

    KafkaOrigin origin;
    origin.cluster = &from.config.cluster;
    origin.topic = kafkaTopic;
    for (; next < topics.size(); next++) {
        const std::string& topic = topics[next];
        MqttBrokerRouted message;
        message.topic = spanOf(topic);
        message.payload.data = (const uint8_t*)record->payload;
        message.payload.length = (uint32_t)record->len;
        message.qos = qos;
        message.retain = retain;
        message.properties = &properties;
        message.origin = &origin;
        // A $ topic is the server's own [MQTT-4.7.2-1]: $modbee/admin/request,
        // $modbee/events/... A record never speaks on one - whoever can write
        // to the Kafka topic must not be able to issue requests or forge events.
        if (!mq_topicNameIsValid(message.topic) || topic[0] == '$') {
            from.counters->invalid.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        // REFUSED: a subscriber's queue or the retained store was full.
        // Dropped and committed - a refusal would refuse again on a re-read -
        // and COUNTED; or, with when-full: wait and every queue full, waited
        // for (wait()): Kafka keeps it until the sessions have room. A record
        // no session subscribes to reaches nobody and is not counted here -
        // with several shards, this one cannot know whether another has a
        // subscriber; for the same reason, a wait sees this shard's sessions.
        bool queuesFull = false;
        size_t routedTo = 0;
        message.queuesFull = &queuesFull;
        message.routedTo = &routedTo;
        // Followed under its parked number: a delivery the link's broker
        // loses (expired, its session gone) lets the ticket go (onLinkConfirm).
        message.confirm = parked;
        if (!broker->publishMessage(message)) {
            if (queuesFull && mapping.waitWhenFull) {
                if (parked != 0 && routed == 0) {
                    if (ShardTicket* back = shardTicketTake(parked)) back->release();
                }
                return false;
            }
            from.counters->refused.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        routed += routedTo;
        from.counters->published.fetch_add(1, std::memory_order_relaxed);
        from.counters->lastPublishedAt.store(unixMillis(), std::memory_order_relaxed);
    }
    // Routed nowhere: nobody will take the parked ticket back.
    if (parked != 0 && routed == 0) {
        if (ShardTicket* back = shardTicketTake(parked)) back->release();
    }
    return true;
}

void KafkaPipe::Shard::consume(Consumer& consumer) {
    const std::shared_ptr<FromKafka> held = consumer.from;    // alive for the whole batch
    FromKafka& from = *held;
    const int64_t maxAgeMs = (int64_t)from.config.maxAgeSeconds * 1000;
    const mq_time_t read = mq_millis();
    rd_kafka_topic_t* lastTopic = nullptr;
    int32_t lastPartition = -1;
    if (!consumer.waiting.empty()) offerWaiting(consumer, read);
    for (int n = 0; n < kConsumeBudget; n++) {
        rd_kafka_message_t* record = rd_kafka_consumer_poll(consumer.handle, 0);
        if (record == nullptr) {
            storeSafe(consumer);
            return;
        }
        if (record->err == RD_KAFKA_RESP_ERR_NO_ERROR && !consumer.waiting.empty() &&
            consumer.waiting.count(std::make_pair(std::string(rd_kafka_topic_name(record->rkt)), record->partition))) {
            // Read before its partition paused, behind the record it waits
            // with: not stored, and read again when the partition goes on.
            rd_kafka_message_destroy(record);
            continue;
        }
        if (record->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
            if (record->rkt != lastTopic || record->partition != lastPartition) {
                lastTopic = record->rkt;
                lastPartition = record->partition;
                consumer.readAt[std::make_pair(std::string(rd_kafka_topic_name(record->rkt)), record->partition)] = read;
            }
            const int64_t now = unixMillis();
            from.counters->polled.fetch_add(1, std::memory_order_relaxed);
            from.counters->lastPolledAt.store(now, std::memory_order_relaxed);
            // TOO OLD: a command that waited in Kafka through an outage is not
            // carried out hours later. Dropped - and committed, so it is never
            // read again - and said (sayStale). Its Kafka timestamp: the
            // producer's clock, or the broker's for a LogAppendTime topic.
            rd_kafka_timestamp_type_t kind = RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;
            const int64_t at = rd_kafka_message_timestamp(record, &kind);
            KafkaRecordTicket* ticket = nullptr;
            if (maxAgeMs > 0 && kind != RD_KAFKA_TIMESTAMP_NOT_AVAILABLE && at > 0 && now - at > maxAgeMs) {
                from.counters->stale.fetch_add(1, std::memory_order_relaxed);
                from.counters->staleAt.store(now, std::memory_order_relaxed);
                noteStale(watchdogs[from.config.id], from, record, now - at);
            } else {
                size_t next = 0;
                ticket = ticketFor(consumer, record);
                if (!publishRecord(from, record, next, ticket)) {
                    wait(consumer, record, next, ticket);      // kept, not handed over
                    continue;
                }
            }
            // HANDED OVER: its offset is committed once it is safe (settle()).
            // A crash before then reads it again - at least once - rather
            // than committing one that was still only in memory.
            handedOver(consumer, record, ticket);
        } else if (record->err != RD_KAFKA_RESP_ERR__PARTITION_EOF) {
            diagnostics::warning("kafka", "kafka-to-mqtt %s: %s\n", from.config.id.c_str(),
                         rd_kafka_message_errstr(record));
        }
        rd_kafka_message_destroy(record);
    }
    storeSafe(consumer);
    backlog = true;
}

uint32_t KafkaPipe::Shard::trackFor(Consumer& consumer, const rd_kafka_message_t* record) {
    const std::pair<std::string, int32_t> key(rd_kafka_topic_name(record->rkt), record->partition);
    auto at = consumer.trackOf.find(key);
    if (at != consumer.trackOf.end()) return at->second;
    const uint32_t index = (uint32_t)consumer.tracks.size();
    consumer.tracks.push_back(Consumer::Track());
    consumer.tracks.back().topic = key.first;
    consumer.tracks.back().partition = key.second;
    consumer.trackOf[key] = index;
    return index;
}

KafkaRecordTicket* KafkaPipe::Shard::ticketFor(Consumer& consumer, const rd_kafka_message_t* record) {
    return new KafkaRecordTicket(consumer.sink, trackFor(consumer, record), consumer.nextSerial++);
}

// A record done with: handed over (its ticket), or dropped as too old (none:
// safe now). The publisher's hold on the ticket goes; with nobody else holding
// it - no kept group took it, nothing parked - it is safe at once.
void KafkaPipe::Shard::handedOver(Consumer& consumer, const rd_kafka_message_t* record, KafkaRecordTicket* ticket) {
    uint32_t index = 0;
    uint64_t serial = 0;
    bool safe = true;
    if (ticket != nullptr) {
        index = ticket->track();
        serial = ticket->serial();
        safe = ticket->holders() == 1;
        if (safe) ticket->forgotten.store(true, std::memory_order_relaxed);
    } else {
        index = trackFor(consumer, record);
        serial = consumer.nextSerial++;
    }
    Consumer::Track& track = consumer.tracks[index];
    // Read again from before what it holds (a seek, a partition given back):
    // from there on it is tracked again.
    while (!track.out.empty() && track.out.back().offset >= record->offset) track.out.pop_back();
    track.out.push_back(Consumer::Track::Out{record->offset, serial, safe});
    if (ticket != nullptr) ticket->release();
    if (!track.dirty) {
        track.dirty = true;
        consumer.dirty.push_back(index);
    }
}

// Tickets let go of since: their records safe.
void KafkaPipe::Shard::settle(Consumer& consumer) {
    std::vector<KafkaRecordSink::Finished> finished;
    {
        std::lock_guard<std::mutex> guard(consumer.sink->lock);
        if (consumer.sink->finished.empty()) return;
        finished.swap(consumer.sink->finished);
    }
    for (const KafkaRecordSink::Finished& f : finished) {
        if (f.track >= consumer.tracks.size()) continue;
        Consumer::Track& track = consumer.tracks[f.track];
        // In serial order, as handed over.
        auto at = std::lower_bound(track.out.begin(), track.out.end(), f.serial,
                                   [](const Consumer::Track::Out& o, uint64_t serial) { return o.serial < serial; });
        if (at == track.out.end() || at->serial != f.serial) continue;   // read again since: tracked anew
        at->safe = true;
        if (!track.dirty) {
            track.dirty = true;
            consumer.dirty.push_back(f.track);
        }
    }
    storeSafe(consumer);
}

// Each partition that moved: its lowest offset not yet safe stored, or the one
// after its last if all are - what a restart reads from.
void KafkaPipe::Shard::storeSafe(Consumer& consumer) {
    if (consumer.dirty.empty()) return;
    rd_kafka_topic_partition_list_t* list = nullptr;
    for (uint32_t index : consumer.dirty) {
        Consumer::Track& track = consumer.tracks[index];
        track.dirty = false;
        int64_t next = track.stored;
        while (!track.out.empty() && track.out.front().safe) {
            next = track.out.front().offset + 1;
            track.out.pop_front();
        }
        if (!track.out.empty()) next = track.out.front().offset;
        if (next < 0 || next == track.stored) continue;
        track.stored = next;
        if (list == nullptr) list = rd_kafka_topic_partition_list_new((int)consumer.dirty.size());
        rd_kafka_topic_partition_list_add(list, track.topic.c_str(), track.partition)->offset = next;
    }
    consumer.dirty.clear();
    if (list == nullptr) return;
    // A partition no longer assigned here is not stored: its next reader
    // starts from what was committed, before what was not safe.
    rd_kafka_resp_err_t ignored = rd_kafka_offsets_store(consumer.handle, list);
    (void)ignored;
    rd_kafka_topic_partition_list_destroy(list);
}

// WHEN FULL, WAIT. The sessions this record goes to have no room: its
// partition is paused and the record kept - its offset not stored, so a
// restart or a rebalance reads it again - and offerWaiting() offers it again
// until they have. Kafka then holds what they are behind by, as lag, where
// it was dropped and counted as refused before.
void KafkaPipe::Shard::wait(Consumer& consumer, rd_kafka_message_t* record, size_t next,
                            KafkaRecordTicket* ticket) {
    const char* topic = rd_kafka_topic_name(record->rkt);
    rd_kafka_topic_partition_list_t* one = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(one, topic, record->partition);
    rd_kafka_pause_partitions(consumer.handle, one);
    rd_kafka_topic_partition_list_destroy(one);
    Consumer::Waiting& w = consumer.waiting[std::make_pair(std::string(topic), record->partition)];
    if (w.record != nullptr) {
        rd_kafka_message_destroy(w.record);      // cannot be: one record waits per partition
        Consumer::forget(w.ticket);
    } else {
        consumer.from->counters->waiting.fetch_add(1, std::memory_order_relaxed);
    }
    w.record = record;
    w.next = next;
    w.ticket = ticket;
    w.triedAt = mq_millis();
    consumer.from->counters->waits.fetch_add(1, std::memory_order_relaxed);
}

// Each waiting record, offered again at most every kWaitRetryMs. Taken: its
// offset is stored, and its partition goes on from the record after it - a
// seek, after the resume, because the records read behind it before the pause
// took hold were let go unstored (consume()), and a resume alone would go on
// from the last of those. A partition no longer assigned here is let go: its
// next reader starts from the committed offset, before the record.
void KafkaPipe::Shard::offerWaiting(Consumer& consumer, mq_time_t now) {
    rd_kafka_topic_partition_list_t* assigned = nullptr;
    bool tried = false;
    for (auto at = consumer.waiting.begin(); at != consumer.waiting.end();) {
        Consumer::Waiting& w = at->second;
        if (ageAt(w.triedAt, now) < kWaitRetryMs) { ++at; continue; }
        w.triedAt = now;
        if (!tried) {
            tried = true;
            if (rd_kafka_assignment(consumer.handle, &assigned) != RD_KAFKA_RESP_ERR_NO_ERROR) assigned = nullptr;
        }
        const bool ours = assigned != nullptr &&
                          rd_kafka_topic_partition_list_find(assigned, at->first.first.c_str(), at->first.second) != nullptr;
        bool done = !ours;
        if (ours && publishRecord(*consumer.from, w.record, w.next, w.ticket)) {
            done = true;
            handedOver(consumer, w.record, w.ticket);
            w.ticket = nullptr;
            rd_kafka_topic_partition_list_t* one = rd_kafka_topic_partition_list_new(1);
            rd_kafka_topic_partition_list_add(one, at->first.first.c_str(), at->first.second)->offset = w.record->offset + 1;
            rd_kafka_resume_partitions(consumer.handle, one);
            rd_kafka_error_t* failed = rd_kafka_seek_partitions(consumer.handle, one, 0);
            if (failed) rd_kafka_error_destroy(failed);
            rd_kafka_topic_partition_list_destroy(one);
            consumer.readAt[at->first] = now;
        }
        if (!done) { ++at; continue; }
        rd_kafka_message_destroy(w.record);
        Consumer::forget(w.ticket);              // not ours any more: read again by whoever has it
        consumer.from->counters->waiting.fetch_sub(1, std::memory_order_relaxed);
        at = consumer.waiting.erase(at);
    }
    if (assigned) rd_kafka_topic_partition_list_destroy(assigned);
}

// --- The watchdog -------------------------------------------------------------

namespace {

std::string ageText(int64_t ms) {
    char text[64];
    if (ms < 120000) std::snprintf(text, sizeof text, "%lld s", (long long)(ms / 1000));
    else if (ms < 7200000) std::snprintf(text, sizeof text, "%lld min", (long long)(ms / 60000));
    else if (ms < 172800000) std::snprintf(text, sizeof text, "%lld h", (long long)(ms / 3600000));
    else std::snprintf(text, sizeof text, "%lld days", (long long)(ms / 86400000));
    return text;
}

std::string skippedText(const std::vector<KafkaSkippedRange>& skipped) {
    std::string out;
    for (const KafkaSkippedRange& r : skipped) {
        char one[256];
        std::snprintf(one, sizeof one, "%s%s [%d] %lld..%lld (%lld)", out.empty() ? "" : ", ", r.topic.c_str(),
                      (int)r.partition, (long long)r.from, (long long)(r.to - 1), (long long)(r.to - r.from));
        out += one;
    }
    return out;
}

} // namespace

void KafkaPipe::Shard::noteStale(Watchdog& dog, const FromKafka& from, const rd_kafka_message_t* record,
                                 int64_t ageMs) {
    const char* topic = rd_kafka_topic_name(record->rkt);
    if (dog.staleUnsaid > 0 && (dog.staleTopic != topic || dog.stalePartition != record->partition)) {
        sayStale(dog, from, mq_millis(), true);
    }
    if (dog.staleUnsaid == 0) {
        dog.staleTopic = topic;
        dog.stalePartition = record->partition;
        dog.staleFirst = record->offset;
        dog.staleOldestMs = 0;
    }
    dog.staleUnsaid++;
    dog.staleLast = record->offset;
    dog.staleOldestMs = std::max(dog.staleOldestMs, ageMs);
}

void KafkaPipe::Shard::sayStale(Watchdog& dog, const FromKafka& from, mq_time_t now, bool force) {
    if (dog.staleUnsaid == 0 || (!force && ageAt(dog.staleSaidAt, now) < kStaleNoteMs)) return;
    diagnostics::warning("kafka",
                         "kafka-to-mqtt %s: dropped %llu record(s) older than max-age %u s, never published: "
                         "%s [%d] %lld..%lld, the oldest %s old\n",
                         from.config.id.c_str(), (unsigned long long)dog.staleUnsaid, from.config.maxAgeSeconds,
                         dog.staleTopic.c_str(), (int)dog.stalePartition, (long long)dog.staleFirst,
                         (long long)dog.staleLast, ageText(dog.staleOldestMs).c_str());
    dog.staleUnsaid = 0;
    dog.staleSaidAt = now;
}

// Moves each stuck partition back to where it should read from, and stores
// that as its offset, so the group's commit moves past what Kafka deleted:
//   its own position, while Kafka still has it - a seek starts the fetch
//   again, and max-age drops what has waited too long;
//   the log start, when Kafka deleted records it had not read (they are
//   gone; that is what is skipped);
//   the end, when it has no position at all (as auto.offset.reset: latest).
void KafkaPipe::Shard::reposition(Consumer& consumer, const std::vector<KafkaPartitionHealth>& stuck, bool seek,
                                  KafkaRecovery& recovery) {
    rd_kafka_topic_partition_list_t* where = rd_kafka_topic_partition_list_new((int)stuck.size());
    rd_kafka_topic_partition_list_t* store = rd_kafka_topic_partition_list_new((int)stuck.size());
    for (const KafkaPartitionHealth& h : stuck) {
        if (!h.assigned) continue;
        int64_t target = h.position;
        if (h.position < 0) {
            target = h.logEnd >= 0 ? h.logEnd : RD_KAFKA_OFFSET_END;
        } else if (h.logStart >= 0 && h.position < h.logStart) {
            KafkaSkippedRange gone;
            gone.topic = h.topic;
            gone.partition = h.partition;
            gone.from = h.position;
            gone.to = h.logStart;
            recovery.skipped.push_back(gone);
            target = h.logStart;
        }
        rd_kafka_topic_partition_list_add(where, h.topic.c_str(), h.partition)->offset = target;
        if (target >= 0 && target != h.committed) {
            rd_kafka_topic_partition_list_add(store, h.topic.c_str(), h.partition)->offset = target;
        }
    }
    if (store->cnt > 0) rd_kafka_offsets_store(consumer.handle, store);
    if (seek && where->cnt > 0) {
        // Asynchronous (no wait): the shard never blocks on Kafka.
        rd_kafka_error_t* failed = rd_kafka_seek_partitions(consumer.handle, where, 0);
        if (failed) rd_kafka_error_destroy(failed);
    }
    rd_kafka_topic_partition_list_destroy(where);
    rd_kafka_topic_partition_list_destroy(store);
}

// Once a second, for each consumer this shard runs: is it reading what is
// there to read? See KafkaPipe.h and docs/kafka.md, "When it stops reading".
void KafkaPipe::Shard::watch(Consumer& consumer, mq_time_t now) {
    FromKafka& from = *consumer.from;
    const KafkaToMqttConfig& config = from.config;
    const std::string& id = config.id;
    Watchdog& dog = watchdogs[id];
    // FAULT INJECTION, for the tests only (docker/testing/kafka/stall): with
    // MODBEE_TEST_KAFKA_WEDGE=<mapping id>, the mapping's first consumer has
    // every partition it holds paused, each time it is given them - a
    // consumer that has silently stopped fetching, as on 1-4 Dec 2026. A
    // consumer made anew is not.
    static const char* const wedge = std::getenv("MODBEE_TEST_KAFKA_WEDGE");
    if (wedge != nullptr && id == wedge && !dog.wedged) {
        dog.wedged = true;
        consumer.wedged = true;
    }
    if (consumer.wedged) {
        rd_kafka_topic_partition_list_t* held = nullptr;
        if (rd_kafka_assignment(consumer.handle, &held) == RD_KAFKA_RESP_ERR_NO_ERROR && held != nullptr) {
            if (held->cnt > 0) {
                rd_kafka_pause_partitions(consumer.handle, held);
                if (!consumer.saidWedged) {
                    diagnostics::warning("kafka", "kafka-to-mqtt %s: TEST - %d partition(s) paused (MODBEE_TEST_KAFKA_WEDGE)\n",
                                         id.c_str(), held->cnt);
                }
                consumer.saidWedged = true;
            }
            rd_kafka_topic_partition_list_destroy(held);
        }
    }
    sayStale(dog, from, now, false);
    const mq_time_t stallMs = (mq_time_t)config.stallAfterSeconds * 1000;
    const KafkaClusterConfig* cluster = plan->cluster(config.cluster);
    const mq_time_t downMs = (mq_time_t)(cluster ? cluster->downAfterSeconds : 30) * 1000;
    // A consumer that joins - at start, after Kafka comes back - may wait for
    // Kafka to drop the member it replaces, a session timeout: no partition
    // missing for that long is a stall.
    mq_time_t sessionMs = (mq_time_t)std::strtoul(kSessionTimeoutMs, nullptr, 10);
    if (cluster) {
        for (const auto& p : cluster->properties) {
            if (p.first == "session.timeout.ms") sessionMs = (mq_time_t)std::strtoul(p.second.c_str(), nullptr, 10);
        }
    }
    // A consumer that has never held a partition may be waiting on a member
    // of another process - the broker before a restart - whose session this
    // one cannot know: librdkafka's default (45 s) at the least.
    const mq_time_t heldMs = std::max<mq_time_t>(sessionMs, consumer.everAssigned ? 0 : 45000);
    const mq_time_t joinMs = std::max<mq_time_t>(stallMs, heldMs + 15000);
    const int64_t nowUnix = unixMillis();
    const Watch::Cluster view = pipe->_watch ? pipe->_watch->view(config.cluster) : Watch::Cluster();

    // KAFKA THERE? The pipe's own client says; before its first answer, the consumer's.
    const bool reachable = view.known ? view.reachable : (!consumer.statsKnown || consumer.brokerUp);
    if (!reachable) {
        if (!dog.down) { dog.down = true; dog.downSince = now; }
    } else if (dog.down) {
        // KAFKA IS BACK, and the client library is not trusted to have found
        // its way back: every partition has stall-after from now to be read
        // again, or it is recovered like any other stall.
        dog.down = false;
        for (auto& p : consumer.progress) {
            p.second.movedAt = now;
            if (p.second.idleSince) p.second.idleSince = now;
        }
        if (dog.unassignedSince) dog.unassignedSince = now;
        dog.checkingAfterOutage = true;
        dog.level = 0;
        diagnostics::warning("kafka", "kafka-to-mqtt %s: Kafka answers again - checking that every partition is read within %u s\n",
                             id.c_str(), config.stallAfterSeconds);
    }

    // EVERY PARTITION of its topics: the pipe's own count and ends, the consumer's position.
    std::set<std::string> topics(config.kafkaTopics.begin(), config.kafkaTopics.end());
    const bool pattern = !config.kafkaTopicPattern.empty();
    if (pattern) {
        std::set<std::string> seen;
        for (const Consumer::Part& part : consumer.parts) seen.insert(part.topic);
        topics.insert(seen.begin(), seen.end());
        if (pipe->_watch) {
            std::lock_guard<std::mutex> hold(pipe->_watch->lock);
            pipe->_watch->patternTopics[id] = seen;
        }
    }
    std::map<std::pair<std::string, int32_t>, KafkaPartitionHealth> rows;
    for (const std::string& topic : topics) {
        auto count = view.partitions.find(topic);
        if (count == view.partitions.end()) continue;
        for (int p = 0; p < count->second; p++) {
            KafkaPartitionHealth& h = rows[std::make_pair(topic, (int32_t)p)];
            h.topic = topic;
            h.partition = p;
        }
    }
    std::map<std::pair<std::string, int32_t>, const Consumer::Part*> stats;
    for (const Consumer::Part& part : consumer.parts) {
        if (!topics.count(part.topic)) continue;
        const auto key = std::make_pair(part.topic, part.partition);
        stats[key] = &part;
        KafkaPartitionHealth& h = rows[key];
        h.topic = part.topic;
        h.partition = part.partition;
    }

    uint32_t assigned = 0;
    int64_t lag = 0;
    bool lagKnown = false, waitingAny = false;
    std::vector<std::string> reasons;
    std::vector<KafkaPartitionHealth> stuck;
    for (auto& row : rows) {
        KafkaPartitionHealth& h = row.second;
        auto s = stats.find(row.first);
        const Consumer::Part* part = s == stats.end() ? nullptr : s->second;
        auto ends = view.ends.find(row.first);
        const int64_t askedLow = ends == view.ends.end() ? -1 : ends->second.logStart;
        const int64_t askedHigh = ends == view.ends.end() ? -1 : ends->second.logEnd;
        if (part) {
            h.assigned = part->desired;
            h.fetchState = part->fetchState;
            h.committed = part->committed;
            h.position = part->app >= 0 ? part->app : part->committed >= 0 ? part->committed : part->next;
        }
        h.logStart = askedLow >= 0 ? askedLow : part ? part->low : -1;
        h.logEnd = askedHigh >= 0 ? askedHigh : part ? part->high : -1;
        h.outOfRange = h.logStart >= 0 && ((h.committed >= 0 && h.committed < h.logStart) ||
                                           (h.assigned && h.position >= 0 && h.position < h.logStart));
        if (!h.assigned) {
            auto kept = consumer.progress.find(row.first);
            if (kept != consumer.progress.end()) {
                kept->second.assignedAt = 0;
                kept->second.idleSince = 0;
            }
            continue;
        }
        assigned++;
        if (h.position >= 0 && h.logEnd >= 0) {
            h.lag = std::max<int64_t>(0, h.logEnd - h.position);
            lag += h.lag;
            lagKnown = true;
        }
        Consumer::Progress& progress = consumer.progress[row.first];
        if (progress.movedAt == 0) progress.movedAt = now;
        if (progress.assignedAt == 0) progress.assignedAt = now;
        const bool settled = mq_elapsed(progress.assignedAt, now) >= kAssignGraceMs;
        auto read = consumer.readAt.find(row.first);
        if (read != consumer.readAt.end()) {
            // Read during this pass, after `now` was taken: it moved now. Kept
            // as read, its age wrapped to 49 days and a partition that was
            // reading was taken for stalled, sought back and read again.
            if (mq_elapsed(progress.movedAt, read->second) < 0x80000000u) {
                progress.movedAt = mq_isFuture(now, read->second) ? now : read->second;
            }
            consumer.readAt.erase(read);
        }
        // WAITING: records past where it is. Not when it stands at the last
        // stable offset and its own fetches see the end Kafka told the pipe -
        // an open transaction, which read_committed rightly waits for.
        bool waiting = h.lag > 0 || (h.position < 0 && h.outOfRange);
        if (waiting && part->stable >= 0 && h.position >= part->stable && (askedHigh < 0 || askedHigh <= part->high)) {
            waiting = false;
        }
        if (!waiting) progress.movedAt = now;
        waitingAny = waitingAny || waiting;
        if (h.fetchState == "active") progress.idleSince = 0;
        else if (progress.idleSince == 0) progress.idleSince = now;
        // Paused because the sessions it feeds have no room (when-full:
        // wait): behind on purpose, not stalled - nothing to recover.
        if (consumer.waiting.count(row.first)) {
            progress.movedAt = now;
            progress.idleSince = 0;
        }
        if (!reachable) continue;
        char why[384] = "";
        const mq_time_t waited = mq_elapsed(progress.movedAt, now);
        if (settled && waiting && (waited >= stallMs || (h.outOfRange && waited >= std::min(stallMs, kOutOfRangeMs)))) {
            std::snprintf(why, sizeof why, "%s [%d]: %lld record(s) waiting at offset %lld (log %lld..%lld), not moved for %u s",
                          h.topic.c_str(), (int)h.partition, (long long)h.lag, (long long)h.position,
                          (long long)h.logStart, (long long)h.logEnd, (unsigned)(mq_elapsed(progress.movedAt, now) / 1000));
        } else if (progress.idleSince != 0 && mq_elapsed(progress.idleSince, now) >= stallMs) {
            std::snprintf(why, sizeof why, "%s [%d]: not fetching (%s) for %u s", h.topic.c_str(), (int)h.partition,
                          h.fetchState.c_str(), (unsigned)(mq_elapsed(progress.idleSince, now) / 1000));
        }
        if (why[0]) {
            reasons.push_back(why);
            stuck.push_back(h);
        }
    }
    if (assigned > 0) consumer.everAssigned = true;
    const uint32_t total = (uint32_t)rows.size();

    // EVERY PARTITION ASSIGNED - unless several servers share the group.
    const bool short_ = !config.sharedGroup && reachable && (total > 0 ? assigned < total : !pattern && view.known);
    if (!short_) dog.unassignedSince = 0;
    else if (dog.unassignedSince == 0) dog.unassignedSince = now;
    const bool unassignedStall = dog.unassignedSince != 0 && mq_elapsed(dog.unassignedSince, now) >= joinMs;
    if (unassignedStall) {
        char why[256];
        if (total > 0) {
            std::snprintf(why, sizeof why, "%u of %u partition(s) assigned for %u s", assigned, total,
                          (unsigned)(mq_elapsed(dog.unassignedSince, now) / 1000));
        } else {
            std::snprintf(why, sizeof why, "no partition to read for %u s - does the topic exist?",
                          (unsigned)(mq_elapsed(dog.unassignedSince, now) / 1000));
        }
        reasons.push_back(why);
    }
    const bool downStall = !reachable && mq_elapsed(dog.downSince, now) >= downMs;
    if (!reachable) {
        char why[256];
        std::snprintf(why, sizeof why, "Kafka cluster %s unreachable for %u s", config.cluster.c_str(),
                      (unsigned)(mq_elapsed(dog.downSince, now) / 1000));
        reasons.insert(reasons.begin(), why);
    }

    // THE VERDICT
    std::string verdict;
    if (downStall || !stuck.empty() || unassignedStall) {
        verdict = "stalled";
    } else if (!consumer.everAssigned && dog.level == 0 && ageAt(consumer.createdAt, now) < joinMs) {
        verdict = "starting";
        reasons.clear();
    } else if (waitingAny || dog.unassignedSince != 0 || !reachable) {
        verdict = "lagging";
        if (waitingAny) {
            char why[128];
            std::snprintf(why, sizeof why, "%lld record(s) waiting to be read", (long long)lag);
            reasons.push_back(why);
        }
        if (!consumer.waiting.empty()) {
            char why[160];
            std::snprintf(why, sizeof why, "%zu partition(s) paused until the sessions they feed have room (when-full: wait)",
                          consumer.waiting.size());
            reasons.push_back(why);
        }
        if (dog.unassignedSince != 0) {
            char why[128];
            std::snprintf(why, sizeof why, "%u of %u partition(s) assigned", assigned, total);
            reasons.push_back(why);
        }
    } else {
        verdict = "healthy";
    }

    // ACT: seek first; then make the consumer anew, backing off.
    KafkaRecovery recovery;
    bool acted = false;
    // A topic that does not exist is said, not acted on: no consumer reads it.
    if (reachable && (!stuck.empty() || (unassignedStall && total > 0)) &&
        (dog.level == 0 || mq_elapsed(dog.actedAt, now) >= dog.backoff)) {
        std::string why;
        for (const std::string& r : reasons) why += (why.empty() ? "" : "; ") + r;
        bool outOfRange = false;
        for (const KafkaPartitionHealth& h : stuck) outOfRange = outOfRange || h.outOfRange;
        recovery.at = nowUnix;
        recovery.reason = outOfRange ? "offset out of range" : !stuck.empty() ? "no progress"
                        : dog.checkingAfterOutage ? "not assigned after Kafka came back" : "not assigned";
        if (dog.level == 0 && !stuck.empty()) {
            recovery.action = "seek";
            reposition(consumer, stuck, true, recovery);
            diagnostics::error("kafka", "kafka-to-mqtt %s: STALLED (%s) - seeking %zu partition(s) to read again%s%s\n",
                               id.c_str(), why.c_str(), stuck.size(),
                               recovery.skipped.empty() ? "" : "; Kafka deleted records before they were read, skipped: ",
                               skippedText(recovery.skipped).c_str());
            dog.backoff = std::min(stallMs, kSeekGraceMs);
        } else {
            recovery.action = "new consumer";
            reposition(consumer, stuck, false, recovery);
            renewConsumers.insert(id);
            generation = 0;    // reconcile at the next pass makes it
            dog.backoff = dog.level <= 1 ? stallMs : std::min<mq_time_t>(dog.backoff * 2, kMaxBackoffMs);
            diagnostics::error("kafka", "kafka-to-mqtt %s: STALLED (%s) - making its consumer anew (recovery %d, the next "
                               "in %u s if this does not work)%s%s\n",
                               id.c_str(), why.c_str(), dog.level + 1, (unsigned)(dog.backoff / 1000),
                               recovery.skipped.empty() ? "" : "; Kafka deleted records before they were read, skipped: ",
                               skippedText(recovery.skipped).c_str());
        }
        dog.level++;
        dog.actedAt = now;
        acted = true;
    }
    if (verdict == "healthy" && (dog.level > 0 || dog.checkingAfterOutage)) {
        diagnostics::warning("kafka", "kafka-to-mqtt %s: reading again - %u partition(s) assigned, nothing waiting%s\n",
                             id.c_str(), assigned, dog.level > 0 ? " (recovered)" : " after Kafka came back");
        dog.level = 0;
        dog.checkingAfterOutage = false;
    }
    if (verdict != dog.verdict) {
        if (verdict == "stalled" && !acted) {
            std::string why;
            for (const std::string& r : reasons) why += (why.empty() ? "" : "; ") + r;
            diagnostics::error("kafka", "kafka-to-mqtt %s: STALLED - %s\n", id.c_str(), why.c_str());
        } else if (dog.verdict == "stalled") {
            diagnostics::warning("kafka", "kafka-to-mqtt %s: no longer stalled (%s)\n", id.c_str(), verdict.c_str());
        }
        dog.verdict = verdict;
        dog.verdictSince = nowUnix;
    }

    // WHAT /health AND /metrics READ
    KafkaMappingCounters& counters = *from.counters;
    std::lock_guard<std::mutex> hold(counters.healthLock);
    KafkaConsumerHealth& health = counters.health;
    health.verdict = verdict;
    health.since = dog.verdictSince;
    health.reasons = reasons;
    health.assigned = assigned;
    health.partitions = total;
    health.lag = lagKnown ? lag : -1;
    health.detail.clear();
    for (auto& row : rows) health.detail.push_back(row.second);
    if (!consumer.statsKnown) health.state = "starting";
    else if (dog.level > 0 && mq_elapsed(dog.actedAt, now) < stallMs) health.state = "recovering";
    else if (consumer.groupState != "up" || consumer.joinState != "steady") health.state = "joining";
    else health.state = assigned > 0 ? "assigned" : "unassigned";
    if (acted) {
        health.recoveries++;
        for (const KafkaSkippedRange& r : recovery.skipped) health.skipped += (uint64_t)(r.to - r.from);
        health.hasRecovery = true;
        health.lastRecovery = recovery;
    }
}

// mqtt-to-kafka: a producer whose every record has failed for a minute, while
// the cluster answers the pipe's own questions, is made anew - the same
// distrust of a long-lived client after trouble as for consumers.
void KafkaPipe::Shard::watchProducers(mq_time_t now) {
    if (!plan || !pipe->_watch) return;
    const int64_t nowUnix = unixMillis();
    std::set<std::string> failing;
    for (size_t m = 0; m < plan->toKafka.size() && m < routeProducer.size(); m++) {
        if (routeProducer[m] == nullptr) continue;
        const KafkaMappingCounters& counters = *plan->toKafka[m]->counters;
        const int64_t since = counters.failingSince.load(std::memory_order_relaxed);
        if (since != 0 && nowUnix - since >= kProducerFailingMs) failing.insert(plan->toKafka[m]->config.cluster);
    }
    for (auto at = producerRenewal.begin(); at != producerRenewal.end();) {
        at = failing.count(at->first) ? std::next(at) : producerRenewal.erase(at);
    }
    for (const std::string& cluster : failing) {
        const Watch::Cluster view = pipe->_watch->view(cluster);
        if (!view.known || !view.reachable) continue;   // Kafka itself is gone: nothing a new client would change
        auto renewal = producerRenewal.find(cluster);
        if (renewal != producerRenewal.end() && mq_elapsed(renewal->second.first, now) < renewal->second.second) continue;
        const mq_time_t backoff = renewal == producerRenewal.end()
                                      ? (mq_time_t)kProducerFailingMs
                                      : std::min<mq_time_t>(renewal->second.second * 2, kMaxBackoffMs);
        producerRenewal[cluster] = std::make_pair(now, backoff);
        renewProducers.insert(cluster);
        generation = 0;
        diagnostics::error("kafka", "mqtt-to-kafka: every record to cluster %s has failed for a minute or more while Kafka "
                           "answers - making shard %u's producer anew (again in %u s if this does not work)\n",
                           cluster.c_str(), index, (unsigned)(backoff / 1000));
    }
}

// A held record that cannot be sent again after all: failed, counted and said.
void KafkaPipe::Shard::letGoHeld(Held& record, const char* why) {
    KafkaMappingCounters& counters = *record.owner->counters;
    counters.holding.fetch_sub(1, std::memory_order_relaxed);
    counters.noteFailure(record.owner->config.id, why, false, unixMillis());
    if (record.headers) rd_kafka_headers_destroy(record.headers);
    record.headers = nullptr;
    if (record.deferral == 0) return;
    held.fetch_sub(1, std::memory_order_relaxed);
    if (broker != nullptr) broker->concludeDeferred(record.deferral, 1, 1, kQuotaExceeded);
}

// THE HOLD, SENT AGAIN (Hold): once the producers have none of the cluster's
// records left and the cluster can be reached, in order, by each record's
// mapping as it is now - up to kSendHeldBudget a pass, and while the
// producer's queue has room.
void KafkaPipe::Shard::sendHeld(mq_time_t now) {
    for (auto& entry : holds) {
        Hold& hold = entry.second;
        hold.settle();
        if (hold.records.empty()) {
            // All that was asked back was delivered after all: nothing waits.
            if (hold.fenced && hold.queued == 0) hold.fenced = false;
            continue;
        }
        if (!hold.sending) {
            if (hold.queued != 0) continue;
            // Kafka there, as the producer and the pipe's own questions see it:
            // sent sooner they would only time out and come back.
            bool down = false;
            for (std::unique_ptr<Producer>& p : producers) down = down || (p->clusterId == entry.first && p->down);
            if ((down || (pipe->_watch && !pipe->_watch->reachable(entry.first))) &&
                ageAt(hold.triedAt, now) < kHeldProbeMs) {
                continue;
            }
            hold.sending = true;
            hold.fenced = false;           // the hold itself keeps new records behind it from here
            hold.triedAt = now;
            // SAID ONCE, until a delivery to the cluster succeeds: they come
            // back and go again every time Kafka cannot take them, and each
            // time is not news. Nor is Kafka said to answer: tried at
            // kHeldProbeMs it may not - a delivery says when it does.
            if (!hold.told) {
                hold.told = true;
                const bool unreachable = down || (pipe->_watch && !pipe->_watch->reachable(entry.first));
                if (unreachable) {
                    diagnostics::warning("kafka", "mqtt-to-kafka: %zu records kept for Kafka cluster %s, which cannot be "
                                                  "reached - tried again in order every %u s until it takes them "
                                                  "(shard %u)\n",
                                         hold.records.size(), entry.first.c_str(), (unsigned)(kHeldProbeMs / 1000), index);
                } else {
                    diagnostics::warning("kafka", "mqtt-to-kafka: %zu records kept for Kafka cluster %s - sent again in "
                                                  "order now that it can be reached (shard %u)\n",
                                         hold.records.size(), entry.first.c_str(), index);
                }
            }
        }
        size_t budget = kSendHeldBudget;
        while (!hold.records.empty() && hold.sending) {
            if (budget-- == 0) {
                backlog = true;            // more, straight after
                break;
            }
            Held& record = hold.records.front();
            size_t m = route.size();
            for (size_t i = 0; i < route.size() && m == route.size(); i++) {
                if (route[i] != nullptr && plan->toKafka[i]->config.id == record.owner->config.id &&
                    route[i]->name == record.topic) m = i;
            }
            for (size_t i = 0; i < route.size() && m == route.size(); i++) {
                if (route[i] != nullptr && plan->toKafka[i]->config.cluster == entry.first &&
                    route[i]->name == record.topic) m = i;
            }
            const size_t bytes = record.bytes();
            if (m == route.size()) {
                hold.bytes -= bytes;
                letGoHeld(record, "its mapping was removed while it waited for Kafka");
                hold.records.pop_front();
                continue;
            }
            rd_kafka_vu_t vu[7];
            size_t n = 0;
            vu[n].vtype = RD_KAFKA_VTYPE_RKT; vu[n].u.rkt = route[m]->handle; n++;
            vu[n].vtype = RD_KAFKA_VTYPE_VALUE;
            vu[n].u.mem.ptr = (void*)record.payload.data();
            vu[n].u.mem.size = record.payload.size(); n++;
            if (record.keyed) {
                vu[n].vtype = RD_KAFKA_VTYPE_KEY;
                vu[n].u.mem.ptr = (void*)record.key.data();
                vu[n].u.mem.size = record.key.size(); n++;
            }
            if (record.headers) { vu[n].vtype = RD_KAFKA_VTYPE_HEADERS; vu[n].u.headers = record.headers; n++; }
            vu[n].vtype = RD_KAFKA_VTYPE_TIMESTAMP; vu[n].u.i64 = record.timestamp; n++;
            vu[n].vtype = RD_KAFKA_VTYPE_MSGFLAGS; vu[n].u.i32 = RD_KAFKA_MSG_F_COPY; n++;
            vu[n].vtype = RD_KAFKA_VTYPE_OPAQUE; vu[n].u.ptr = route[m]->push(record.order, record.deferral, now); n++;
            rd_kafka_error_t* failure = rd_kafka_produceva(routeProducer[m]->handle, vu, n);
            if (failure != nullptr) {
                route[m]->out.pop_back();
                const rd_kafka_resp_err_t code = rd_kafka_error_code(failure);
                const std::string why = rd_kafka_error_string(failure);
                rd_kafka_error_destroy(failure);
                if (code == RD_KAFKA_RESP_ERR__QUEUE_FULL) break;   // room again as Kafka takes what it has
                hold.bytes -= bytes;
                letGoHeld(record, why.c_str());
                hold.records.pop_front();
                continue;
            }
            record.headers = nullptr;          // the producer's now
            if (!record.sent) record.owner->counters->send.fetch_add(1, std::memory_order_relaxed);
            record.owner->counters->holding.fetch_sub(1, std::memory_order_relaxed);
            hold.queued++;
            hold.queuedBytes += bytes;
            hold.bytes -= bytes;
            hold.records.pop_front();
        }
        if (hold.records.empty()) hold.sending = false;
    }
}

// THE PIPE'S OWN message.timeout.ms (Hold): a producer that has had a record
// that long while Kafka took none of that topic's records, or that gave one
// back for a reason of its own, is asked for everything it has not yet sent -
// which comes back to the hold, each record to its place, and the cluster's
// new records wait behind it. What it has
// already sent is older than all of that: it lands, or comes back, first.
// Not blocking: librdkafka's own threads give back what they hold a moment
// later, and the fence keeps everything newer out of the producer until then.
void KafkaPipe::Shard::expire(mq_time_t now) {
    for (std::unique_ptr<Producer>& p : producers) {
        bool purge = p->purgeNow;
        rd_kafka_resp_err_t reason = purge ? p->purgeReason : RD_KAFKA_RESP_ERR__MSG_TIMED_OUT;
        for (size_t t = 0; t < p->topics.size() && !purge; t++) {
            const Topic& topic = *p->topics[t];
            if (topic.timeoutMs == 0 || topic.out.empty()) continue;
            // Timed from when it was handed over - or, while Kafka takes the
            // topic's records, from the last it took. A record behind a
            // backlog Kafka is taking (a long outage's, sent again all at
            // once) waits its turn: timed from its hand-off alone, it ran out
            // while Kafka took the records before it, and the whole backlog
            // came back, went again and came back again.
            mq_time_t waited = ageAt(topic.out.front().at, now);
            if (topic.took) waited = std::min(waited, ageAt(topic.tookAt, now));
            if (waited < topic.timeoutMs) continue;
            // Once a timeout: what it had sent when last asked waits for
            // Kafka's answer, and asking again would not give it back.
            if (p->purged && mq_elapsed(p->purgedAt, now) < topic.timeoutMs) continue;
            purge = true;
        }
        if (!purge) continue;
        p->purgeNow = false;
        p->purged = true;
        p->purgedAt = now;
        p->purgeReason = reason;
        Hold& hold = holds[p->clusterId];
        hold.fenced = true;
        hold.sending = false;
        rd_kafka_purge(p->handle, RD_KAFKA_PURGE_F_QUEUE | RD_KAFKA_PURGE_F_NON_BLOCKING);
    }
}

void KafkaPipe::service(uint32_t shardIndex, MqttBroker& broker) {
    Shard& shard = *_shards[shardIndex];
    shard.broker = &broker;
    const bool woken = shard.wake.drain();
    const mq_time_t now = mq_millis();
    if (!woken && !shard.backlog && mq_elapsed(shard.servedAt, now) < kServiceIntervalMs) return;
    shard.servedAt = now;
    shard.backlog = false;
    if (shard.generation != _generation.load(std::memory_order_acquire)) shard.reconcile(nullptr);
    for (std::unique_ptr<Shard::Producer>& producer : shard.producers) {
        if (producer->retiring) continue;
        // Every queued delivery report, not only the first.
        for (int n = 0; n < 64 && rd_kafka_poll(producer->handle, 0) > 0; n++) {
        }
    }
    shard.inService = true;
    for (size_t i = 0; i < shard.consumers.size(); i++) {
        Shard::Consumer& consumer = *shard.consumers[i];
        if (consumer.closing != nullptr) continue;
        shard.settle(consumer);
        shard.consume(consumer);
    }
    shard.inService = false;
    shard.retire();
    shard.expire(now);
    shard.sendHeld(now);
    if (mq_elapsed(shard.watchedAt, now) >= kWatchIntervalMs) {
        shard.watchedAt = now;
        for (size_t i = 0; i < shard.consumers.size(); i++) {
            Shard::Consumer& consumer = *shard.consumers[i];
            if (consumer.closing == nullptr) shard.watch(consumer, now);
        }
        shard.watchProducers(now);
        if (shardIndex == 0 && _healthEvents && _healthEvents()) publishHealth(shard, now);
    }
}

// $modbee/events/health (docs/events.md): the health document, as an event,
// from shard 0 - every 10 s, and at once when any verdict changes. It travels
// as any event does: to $modbee/events/# subscribers, and to Kafka by a
// mapping with that filter.
void KafkaPipe::publishHealth(Shard& shard, mq_time_t now) {
    const KafkaPipeStatus health = status();
    std::string said = health.verdict;
    for (const KafkaPipeStatus::Mapping& m : health.mappings) said += "," + m.id + "=" + m.health.verdict;
    if (said == shard.healthSaid && shard.healthAt != 0 && mq_elapsed(shard.healthAt, now) < kHealthEveryMs) return;
    shard.healthSaid = said;
    shard.healthAt = now;
    std::string document;
    renderKafkaHealth(health, document);
    while (!document.empty() && document.back() == '\n') document.pop_back();
    const std::string payload = "{\"event\":\"health\",\"time\":" + std::to_string(unixMillis()) + "," + document.substr(1);
    static const std::string kTopic = "$modbee/events/health";
    MqttProperties properties;
    MqttBrokerRouted message;
    message.topic = spanOf(kTopic);
    message.payload = spanOf(payload);
    message.qos = 0;
    message.retain = false;
    message.properties = &properties;
    // As a record's publication: what reaches offer() on this thread does not take a new plan mid-pass.
    shard.inService = true;
    shard.broker->publishMessage(message);
    shard.inService = false;
}

bool KafkaPipe::hasPendingWork(uint32_t shardIndex) {
    return _shards[shardIndex]->backlog;
}

void KafkaPipe::stop(uint32_t shardIndex, MqttBroker& broker) {
    Shard& shard = *_shards[shardIndex];
    shard.broker = &broker;
    // Consumers first: closing commits the offsets already stored, and no
    // more records arrive to publish into a broker that is about to end.
    for (std::unique_ptr<Shard::Consumer>& consumer : shard.consumers) {
        if (consumer->closing == nullptr) rd_kafka_consumer_close(consumer->handle);
    }
    // Then what is in flight to Kafka - from replaced producers too - within a
    // bound: each delivery report concludes its held PUBACK while the client
    // is still connected.
    for (std::unique_ptr<Shard::Producer>& producer : shard.producers) {
        rd_kafka_flush(producer->handle, _flushMillis);
    }
    // What is still kept for Kafka is not sent: memory only, and the server
    // is going. Counted and said, never silent.
    for (auto& entry : shard.holds) {
        Shard::Hold& hold = entry.second;
        hold.settle();
        if (hold.records.empty()) continue;
        diagnostics::warning("kafka", "mqtt-to-kafka: stopping with %zu records still kept for Kafka cluster %s "
                                      "(shard %u) - not sent\n",
                             hold.records.size(), entry.first.c_str(), shardIndex);
        for (Shard::Held& record : hold.records) shard.letGoHeld(record, "the server stopped before Kafka could take it");
        hold.records.clear();
        hold.bytes = 0;
        hold.sending = false;
    }
    shard.broker = nullptr;
}

namespace {

int rankOf(const std::string& verdict) {
    return verdict == "stalled" ? 3 : verdict == "lagging" ? 2 : verdict == "starting" ? 1 : 0;
}

} // namespace

KafkaPipeStatus KafkaPipe::status() const {
    KafkaPipeStatus out;
    const int64_t now = unixMillis();
    uint64_t ignored = 0;
    const std::shared_ptr<const Plan> plan = currentPlan(ignored);

    // KAFKA THERE? Its producers say (librdkafka), and the pipe's own questions do.
    std::map<std::string, int64_t> downSince;   // by cluster: Unix ms, 0 reachable
    const bool producersDown = _brokersDown.load(std::memory_order_relaxed);
    const int64_t producersDownSince = _brokersDownSince.load(std::memory_order_relaxed);
    const int64_t producersUpAt = _brokersUpAt.load(std::memory_order_relaxed);
    for (const KafkaClusterConfig& c : plan->clusters) {
        int64_t since = 0;
        if (_watch) {
            const Watch::Cluster view = _watch->view(c.id);
            if (view.known && !view.reachable) since = view.downSince ? view.downSince : now;
            // The producers connected since the pipe's own question failed:
            // Kafka is back, and the next question (within a second) agrees.
            if (since != 0 && !producersDown && producersUpAt > since) since = 0;
        }
        downSince[c.id] = since;
    }
    out.kafkaReachable = !producersDown;
    for (const auto& d : downSince) {
        if (d.second == 0) continue;
        out.kafkaReachable = false;
        if (out.kafkaDownSince == 0 || d.second < out.kafkaDownSince) out.kafkaDownSince = d.second;
    }
    if (producersDown) {
        const int64_t since = producersDownSince ? producersDownSince : now;
        if (out.kafkaDownSince == 0 || since < out.kafkaDownSince) out.kafkaDownSince = since;
    }

    for (const std::shared_ptr<ToKafka>& to : plan->toKafka) {
        KafkaPipeStatus::Mapping m;
        m.id = to->config.id;
        m.toKafka = true;
        m.cluster = to->config.cluster;
        m.send = to->counters->send.load();
        m.success = to->counters->success.load();
        m.failed = to->counters->failed.load();
        m.queueFull = to->counters->queueFull.load();
        m.retried = to->counters->retried.load();
        const int64_t holding = to->counters->holding.load();
        m.holding = holding > 0 ? (uint64_t)holding : 0;
        {
            std::lock_guard<std::mutex> guard(to->counters->healthLock);
            m.lastFailure = to->counters->lastFailure;
            m.lastFailureAt = to->counters->lastFailureAt;
        }
        m.tooLarge = to->counters->tooLarge.load();
        m.latencyMicros = to->counters->latencyMicros.load();
        m.lastSuccessAt = to->counters->lastSuccessAt.load();
        m.failingSince = to->counters->failingSince.load();
        // ITS VERDICT: records failing, or its cluster gone, for long enough.
        const KafkaClusterConfig* cluster = plan->cluster(m.cluster);
        const int64_t downMs = (int64_t)(cluster ? cluster->downAfterSeconds : 30) * 1000;
        int64_t down = downSince.count(m.cluster) ? downSince[m.cluster] : 0;
        if (down == 0 && producersDown) down = producersDownSince ? producersDownSince : now;
        KafkaConsumerHealth& h = m.health;
        char why[192];
        if (down != 0) {
            std::snprintf(why, sizeof why, "Kafka cluster %s unreachable for %lld s", m.cluster.c_str(),
                          (long long)((now - down) / 1000));
            h.reasons.push_back(why);
        }
        if (m.failingSince != 0) {
            std::snprintf(why, sizeof why, "every record has failed for %lld s", (long long)((now - m.failingSince) / 1000));
            h.reasons.push_back(why);
        }
        if (m.holding != 0) {
            std::snprintf(why, sizeof why, "%llu records kept, to be sent again once Kafka takes them",
                          (unsigned long long)m.holding);
            h.reasons.push_back(why);
        }
        h.verdict = (down != 0 && now - down >= downMs) || (m.failingSince != 0 && now - m.failingSince >= kProducerFailingMs)
                        ? "stalled" : (down != 0 || m.failingSince != 0) ? "lagging" : "healthy";
        h.since = h.verdict == "healthy" ? 0 : m.failingSince != 0 ? m.failingSince : down;
        out.mappings.push_back(m);
    }
    for (const std::shared_ptr<FromKafka>& from : plan->fromKafka) {
        KafkaPipeStatus::Mapping m;
        m.id = from->config.id;
        m.toKafka = false;
        m.cluster = from->config.cluster;
        m.group = from->config.group;
        m.maxAgeSeconds = from->config.maxAgeSeconds;
        m.polled = from->counters->polled.load();
        m.published = from->counters->published.load();
        m.invalid = from->counters->invalid.load();
        m.refused = from->counters->refused.load();
        m.waits = from->counters->waits.load();
        m.waiting = from->counters->waiting.load();
        m.waitWhenFull = from->config.waitWhenFull;
        m.stale = from->counters->stale.load();
        m.staleAt = from->counters->staleAt.load();
        m.lastPolledAt = from->counters->lastPolledAt.load();
        m.lastPublishedAt = from->counters->lastPublishedAt.load();
        m.lag = from->counters->lag.load();
        m.fetching = from->counters->fetching.load();
        {
            std::lock_guard<std::mutex> hold(from->counters->healthLock);
            m.health = from->counters->health;
        }
        if (m.health.since == 0) m.health.since = now;   // not looked at yet: starting
        std::set<std::string> topics(from->config.kafkaTopics.begin(), from->config.kafkaTopics.end());
        for (const KafkaPartitionHealth& p : m.health.detail) topics.insert(p.topic);
        m.topics.assign(topics.begin(), topics.end());
        out.mappings.push_back(m);
    }
    for (const std::unique_ptr<Shard>& shard : _shards) out.heldAcknowledgements += shard->held.load();

    // THE WORST OF THEM, and since when.
    int worst = 0;
    for (const KafkaPipeStatus::Mapping& m : out.mappings) {
        worst = std::max(worst, rankOf(m.health.verdict));
        for (const std::string& r : m.health.reasons) {
            if (m.health.verdict == "healthy" || m.health.verdict == "starting") continue;
            out.reasons.push_back((m.toKafka ? "mqtt-to-kafka " : "kafka-to-mqtt ") + m.id + ": " + r);
        }
    }
    out.verdict = worst == 3 ? "stalled" : worst == 2 ? "lagging" : worst == 1 ? "starting" : "healthy";
    std::lock_guard<std::mutex> hold(_verdictLock);
    if (out.verdict != _verdict) {
        _verdict = out.verdict;
        _verdictSince = now;
    }
    out.since = _verdictSince;
    out.server = _serverName;
    return out;
}

namespace {

std::string label(const std::string& id) {
    std::string out;
    for (char c : id) {
        if (c == '\\' || c == '"') out.push_back('\\');
        if (c == '\n') { out += "\\n"; continue; }
        out.push_back(c);
    }
    return out;
}

void series(std::string& out, const char* name, const char* type, const char* help,
            const KafkaPipeStatus& status, bool toKafka,
            uint64_t KafkaPipeStatus::Mapping::*field, double scale = 1.0) {
    out += std::string("# HELP ") + name + " " + help + "\n# TYPE " + name + " " + type + "\n";
    for (const KafkaPipeStatus::Mapping& m : status.mappings) {
        if (m.toKafka != toKafka) continue;
        char value[64];
        if (scale == 1.0) std::snprintf(value, sizeof value, "%llu", (unsigned long long)(m.*field));
        else std::snprintf(value, sizeof value, "%.6f", (double)(m.*field) * scale);
        out += std::string(name) + "{mapping=\"" + label(m.id) + "\"} " + value + "\n";
    }
}

} // namespace

void renderKafkaMetrics(const KafkaPipeStatus& status, std::string& out) {
    typedef KafkaPipeStatus::Mapping M;
    series(out, "modbee_kafka_mqtt_to_kafka_send_total", "counter",
           "Records handed to the Kafka producer.", status, true, &M::send);
    series(out, "modbee_kafka_mqtt_to_kafka_success_total", "counter",
           "Records Kafka acknowledged.", status, true, &M::success);
    series(out, "modbee_kafka_mqtt_to_kafka_failed_total", "counter",
           "Records Kafka or the producer refused.", status, true, &M::failed);
    series(out, "modbee_kafka_mqtt_to_kafka_queue_full_total", "counter",
           "Of the failed: refused at once, the producer's queue full.", status, true, &M::queueFull);
    series(out, "modbee_kafka_mqtt_to_kafka_retried_total", "counter",
           "Deliveries that failed for a reason that passes (Kafka down, a timeout): kept and sent again, not failed.",
           status, true, &M::retried);
    series(out, "modbee_kafka_mqtt_to_kafka_held", "gauge",
           "Records kept now, to be sent again once Kafka takes them.", status, true, &M::holding);
    series(out, "modbee_kafka_mqtt_to_kafka_too_large_total", "counter",
           "Messages over max-record-bytes, never sent.", status, true, &M::tooLarge);
    series(out, "modbee_kafka_mqtt_to_kafka_latency_seconds_sum", "counter",
           "Produce-to-acknowledgement time, summed; divide by success_total.", status, true,
           &M::latencyMicros, 1e-6);
    series(out, "modbee_kafka_kafka_to_mqtt_polled_total", "counter",
           "Records read from Kafka.", status, false, &M::polled);
    series(out, "modbee_kafka_kafka_to_mqtt_published_total", "counter",
           "MQTT messages published from Kafka records.", status, false, &M::published);
    series(out, "modbee_kafka_kafka_to_mqtt_invalid_total", "counter",
           "Records that made no valid MQTT message.", status, false, &M::invalid);
    series(out, "modbee_kafka_kafka_to_mqtt_refused_total", "counter",
           "Records the broker could not take, dropped: a subscriber's queue or the retained store was full.",
           status, false, &M::refused);
    series(out, "modbee_kafka_kafka_to_mqtt_waits_total", "counter",
           "when-full: wait - times a partition stopped until the sessions it feeds had room.",
           status, false, &M::waits);
    series(out, "modbee_kafka_kafka_to_mqtt_waiting", "gauge",
           "when-full: wait - partitions stopped for room now.", status, false, &M::waiting);
    out += "# HELP modbee_kafka_held_acknowledgements PUBACK/PUBRECs waiting on Kafka now.\n"
           "# TYPE modbee_kafka_held_acknowledgements gauge\n"
           "modbee_kafka_held_acknowledgements " + std::to_string(status.heldAcknowledgements) + "\n";
    series(out, "modbee_kafka_kafka_to_mqtt_stale_total", "counter",
           "Records older than max-age, dropped and never published.", status, false, &M::stale);

    // THE WATCHDOG'S (docs/kafka.md, "When it stops reading")
    const auto gauge = [&](const char* name, const char* help) {
        out += std::string("# HELP ") + name + " " + help + "\n# TYPE " + name + " gauge\n";
    };
    const auto one = [&](const char* name, const KafkaPipeStatus::Mapping& m, const std::string& value) {
        out += std::string(name) + "{mapping=\"" + label(m.id) + "\"} " + value + "\n";
    };
    const auto seconds = [](int64_t ms) {
        char text[32];
        std::snprintf(text, sizeof text, "%.3f", (double)ms / 1000.0);
        return std::string(text);
    };
    gauge("modbee_kafka_reachable", "1 while every Kafka cluster answers, 0 while one does not.");
    out += std::string("modbee_kafka_reachable ") + (status.kafkaReachable ? "1" : "0") + "\n";
    gauge("modbee_kafka_stalled", "1 while any mapping is stalled (GET /health answers 503).");
    out += std::string("modbee_kafka_stalled ") + (status.verdict == "stalled" ? "1" : "0") + "\n";
    gauge("modbee_kafka_kafka_to_mqtt_stalled", "1 while the mapping is stalled: it is not reading what is there to read.");
    for (const auto& m : status.mappings) if (!m.toKafka) one("modbee_kafka_kafka_to_mqtt_stalled", m, m.health.verdict == "stalled" ? "1" : "0");
    gauge("modbee_kafka_kafka_to_mqtt_assigned_partitions", "Partitions this server's consumer holds.");
    for (const auto& m : status.mappings) if (!m.toKafka) one("modbee_kafka_kafka_to_mqtt_assigned_partitions", m, std::to_string(m.health.assigned));
    gauge("modbee_kafka_kafka_to_mqtt_partitions", "Partitions its topics have.");
    for (const auto& m : status.mappings) if (!m.toKafka) one("modbee_kafka_kafka_to_mqtt_partitions", m, std::to_string(m.health.partitions));
    gauge("modbee_kafka_kafka_to_mqtt_last_polled_timestamp_seconds", "When the last record was read (Unix time; 0 never).");
    for (const auto& m : status.mappings) if (!m.toKafka) one("modbee_kafka_kafka_to_mqtt_last_polled_timestamp_seconds", m, seconds(m.lastPolledAt));
    gauge("modbee_kafka_kafka_to_mqtt_last_published_timestamp_seconds", "When the last message was published (Unix time; 0 never).");
    for (const auto& m : status.mappings) if (!m.toKafka) one("modbee_kafka_kafka_to_mqtt_last_published_timestamp_seconds", m, seconds(m.lastPublishedAt));
    out += "# HELP modbee_kafka_kafka_to_mqtt_recoveries_total Times the watchdog moved a stalled consumer on.\n"
           "# TYPE modbee_kafka_kafka_to_mqtt_recoveries_total counter\n";
    for (const auto& m : status.mappings) if (!m.toKafka) one("modbee_kafka_kafka_to_mqtt_recoveries_total", m, std::to_string(m.health.recoveries));
    out += "# HELP modbee_kafka_kafka_to_mqtt_skipped_total Records a recovery moved past: Kafka deleted them before they were read.\n"
           "# TYPE modbee_kafka_kafka_to_mqtt_skipped_total counter\n";
    for (const auto& m : status.mappings) if (!m.toKafka) one("modbee_kafka_kafka_to_mqtt_skipped_total", m, std::to_string(m.health.skipped));
    gauge("modbee_kafka_kafka_to_mqtt_lag", "Records past the consumer's position, per partition it holds.");
    for (const auto& m : status.mappings) {
        if (m.toKafka) continue;
        for (const KafkaPartitionHealth& p : m.health.detail) {
            if (!p.assigned || p.lag < 0) continue;
            out += "modbee_kafka_kafka_to_mqtt_lag{mapping=\"" + label(m.id) + "\",topic=\"" + label(p.topic) +
                   "\",partition=\"" + std::to_string(p.partition) + "\"} " + std::to_string(p.lag) + "\n";
        }
    }
    gauge("modbee_kafka_mqtt_to_kafka_stalled", "1 while every record has failed for a minute, or its cluster is unreachable.");
    for (const auto& m : status.mappings) if (m.toKafka) one("modbee_kafka_mqtt_to_kafka_stalled", m, m.health.verdict == "stalled" ? "1" : "0");
}


