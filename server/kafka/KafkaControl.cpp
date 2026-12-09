// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "KafkaControl.h"
#include "Json.h"

#include "ServerOs.h"

#include <algorithm>
#include <fstream>
#include <sstream>

bool kafkaSecretSetting(const std::string& name) {
    return name.find("password") != std::string::npos || name.find("secret") != std::string::npos ||
           name.find("jaas") != std::string::npos || name == "sasl.oauthbearer.config" ||
           name == "ssl.key.pem" || name == "ssl.keystore.password";
}

namespace {

// Settings that load code into the server: a librdkafka plugin, an OpenSSL
// engine. The file may name them - whoever writes it runs the server - but
// over the API they would let a token holder run any library on the machine.
bool loadsCode(const std::string& name) {
    return name == "plugin.library.paths" || name == "ssl.engine.location" || name == "ssl_engine_location" ||
           name == "ssl.engine.id";
}

} // namespace

KafkaControl::KafkaControl(const ServerConfig& file, const std::string& stateDirectory,
                           const std::string& retainedCluster, KafkaLive* live)
    : _path(stateDirectory.empty() ? std::string() : stateDirectory + "/kafka.json"),
      _retainedCluster(retainedCluster), _live(live) {
    _section.clusters = file.clusters;
    _section.toKafka = file.toKafka;
    _section.fromKafka = file.fromKafka;
}

bool KafkaControl::load(std::string& error) {
    if (_path.empty()) return true;
    std::ifstream in(_path);
    if (!in) return true;                 // never changed over the API: the file's stands
    std::stringstream text;
    text << in.rdbuf();
    ServerConfig loaded;
    if (!loadKafkaSection(text.str(), loaded, error)) {
        error = _path + ": " + error;
        return false;
    }
    std::lock_guard<std::mutex> hold(_lock);
    _section = loaded;
    return true;
}

ServerConfig KafkaControl::section() const {
    std::lock_guard<std::mutex> hold(_lock);
    return _section;
}

bool KafkaControl::save(const ServerConfig& section, std::string& error) const {
    if (_path.empty()) return true;
    // Readable by the server's own user only: it holds the clusters' passwords.
    return server_os::writeFileAtomically(
        _path, renderKafkaSection(section.clusters, section.toKafka, section.fromKafka), error, 0600);
}

KafkaControl::Result KafkaControl::change(ServerConfig next, std::string& error) {
    if (_live == nullptr) {
        error = "this build has no Kafka (librdkafka was not found when it was built)";
        return Result::Unavailable;
    }
    // Through the loader, as the file goes: one set of rules, and the
    // defaults it fills in (the only cluster, the consumer group).
    ServerConfig checked;
    if (!loadKafkaSection(renderKafkaSection(next.clusters, next.toKafka, next.fromKafka), checked, error)) {
        return Result::Invalid;
    }
    if (!_live->apply(checked, error)) return Result::Failed;
    std::string why;
    if (!save(checked, why)) {
        // Running, but not kept: said, not undone - undoing it would be a
        // second live change nobody asked for.
        error = "applied, but not kept: " + why;
        _section = checked;
        if (_changed) _changed(_section);
        return Result::Failed;
    }
    _section = checked;
    if (_changed) _changed(_section);
    return Result::Ok;
}

KafkaControl::Result KafkaControl::putCluster(const KafkaClusterConfig& cluster, KafkaClusterConfig* stored,
                                              std::string& error) {
    std::lock_guard<std::mutex> hold(_lock);
    if (cluster.id.empty()) {
        error = "a cluster needs an id";
        return Result::Invalid;
    }
    for (const auto& property : cluster.properties) {
        if (loadsCode(property.first)) {
            error = "\"" + property.first + "\" loads a library into the server: set it in modbee.yaml, not over the API";
            return Result::Invalid;
        }
    }
    ServerConfig next = _section;
    KafkaClusterConfig given = cluster;
    auto at = std::find_if(next.clusters.begin(), next.clusters.end(),
                           [&](const KafkaClusterConfig& c) { return c.id == cluster.id; });
    if (at != next.clusters.end()) {
        // No password given: the one it has (an answer never shows it).
        if (given.password.empty() && given.passwordFile.empty() && given.username == at->username) {
            given.password = at->password;
            given.passwordFile = at->passwordFile;
        }
        // Nor a secret setting's value: given empty, the one it has.
        for (auto& property : given.properties) {
            if (!property.second.empty() || !kafkaSecretSetting(property.first)) continue;
            for (const auto& had : at->properties) {
                if (had.first == property.first) property.second = had.second;
            }
        }
        *at = given;
    } else {
        next.clusters.push_back(given);
    }
    const Result result = change(next, error);
    if (result == Result::Ok && stored) *stored = *_section.cluster(cluster.id);
    return result;
}

KafkaControl::Result KafkaControl::putToKafka(const MqttToKafkaConfig& mapping, MqttToKafkaConfig* stored,
                                              std::string& error) {
    std::lock_guard<std::mutex> hold(_lock);
    if (mapping.id.empty()) {
        error = "a mapping needs an id";
        return Result::Invalid;
    }
    ServerConfig next = _section;
    // Replaced where it is, so the order of mappings - and the order they
    // are matched in - does not move.
    next.fromKafka.erase(std::remove_if(next.fromKafka.begin(), next.fromKafka.end(),
                                        [&](const KafkaToMqttConfig& m) { return m.id == mapping.id; }),
                         next.fromKafka.end());
    auto at = std::find_if(next.toKafka.begin(), next.toKafka.end(),
                           [&](const MqttToKafkaConfig& m) { return m.id == mapping.id; });
    if (at != next.toKafka.end()) *at = mapping;
    else next.toKafka.push_back(mapping);
    const Result result = change(next, error);
    if (result == Result::Ok && stored) {
        for (const MqttToKafkaConfig& m : _section.toKafka) {
            if (m.id == mapping.id) *stored = m;
        }
    }
    return result;
}

KafkaControl::Result KafkaControl::putFromKafka(const KafkaToMqttConfig& mapping, KafkaToMqttConfig* stored,
                                                std::string& error) {
    std::lock_guard<std::mutex> hold(_lock);
    if (mapping.id.empty()) {
        error = "a mapping needs an id";
        return Result::Invalid;
    }
    ServerConfig next = _section;
    next.toKafka.erase(std::remove_if(next.toKafka.begin(), next.toKafka.end(),
                                      [&](const MqttToKafkaConfig& m) { return m.id == mapping.id; }),
                       next.toKafka.end());
    auto at = std::find_if(next.fromKafka.begin(), next.fromKafka.end(),
                           [&](const KafkaToMqttConfig& m) { return m.id == mapping.id; });
    if (at != next.fromKafka.end()) *at = mapping;
    else next.fromKafka.push_back(mapping);
    const Result result = change(next, error);
    if (result == Result::Ok && stored) {
        for (const KafkaToMqttConfig& m : _section.fromKafka) {
            if (m.id == mapping.id) *stored = m;
        }
    }
    return result;
}

KafkaControl::Result KafkaControl::deleteCluster(const std::string& id, std::string& error) {
    std::lock_guard<std::mutex> hold(_lock);
    if (_section.cluster(id) == nullptr) {
        error = "no Kafka cluster \"" + id + "\"";
        return Result::NotFound;
    }
    if (!_retainedCluster.empty() && id == _retainedCluster) {
        error = "the retained store writes to cluster \"" + id + "\" (retained: store: kafka)";
        return Result::InUse;
    }
    const std::string user = _usedBy ? _usedBy(id) : std::string();
    if (!user.empty()) {
        error = user + " uses cluster \"" + id + "\"; delete it first";
        return Result::InUse;
    }
    for (const MqttToKafkaConfig& m : _section.toKafka) {
        if (m.cluster == id) {
            error = "mapping \"" + m.id + "\" uses cluster \"" + id + "\"; delete it first";
            return Result::InUse;
        }
    }
    for (const KafkaToMqttConfig& m : _section.fromKafka) {
        if (m.cluster == id) {
            error = "mapping \"" + m.id + "\" uses cluster \"" + id + "\"; delete it first";
            return Result::InUse;
        }
    }
    ServerConfig next = _section;
    next.clusters.erase(std::remove_if(next.clusters.begin(), next.clusters.end(),
                                       [&](const KafkaClusterConfig& c) { return c.id == id; }),
                        next.clusters.end());
    return change(next, error);
}

KafkaControl::Result KafkaControl::deleteMapping(const std::string& id, std::string& error) {
    std::lock_guard<std::mutex> hold(_lock);
    ServerConfig next = _section;
    const size_t before = next.toKafka.size() + next.fromKafka.size();
    next.toKafka.erase(std::remove_if(next.toKafka.begin(), next.toKafka.end(),
                                      [&](const MqttToKafkaConfig& m) { return m.id == id; }),
                       next.toKafka.end());
    next.fromKafka.erase(std::remove_if(next.fromKafka.begin(), next.fromKafka.end(),
                                        [&](const KafkaToMqttConfig& m) { return m.id == id; }),
                         next.fromKafka.end());
    if (next.toKafka.size() + next.fromKafka.size() == before) {
        error = "no Kafka mapping \"" + id + "\"";
        return Result::NotFound;
    }
    return change(next, error);
}

KafkaPipeStatus KafkaControl::status() const {
    if (_live == nullptr) {
        KafkaPipeStatus none;
        none.kafkaReachable = false;
        return none;
    }
    return _live->status();
}

// --- GET /health ---------------------------------------------------------------

namespace {

void jsonTime(std::string& out, const char* name, int64_t ms) {
    out += std::string(",\"") + name + "\":" + (ms > 0 ? std::to_string(ms) : std::string("null"));
}

void jsonReasons(std::string& out, const std::vector<std::string>& reasons) {
    out += ",\"reasons\":[";
    for (size_t i = 0; i < reasons.size(); i++) out += (i ? "," : "") + json::quote(reasons[i]);
    out += "]";
}

} // namespace

bool renderKafkaHealth(const KafkaPipeStatus& status, std::string& out) {
    out = "{\"verdict\":" + json::quote(status.verdict) + ",\"since\":" + std::to_string(status.since) +
          ",\"server\":" + json::quote(status.server);
    jsonReasons(out, status.reasons);
    out += std::string(",\"kafka\":{\"reachable\":") + (status.kafkaReachable ? "true" : "false");
    jsonTime(out, "downSince", status.kafkaDownSince);
    out += "},\"fromKafka\":[";
    bool first = true;
    for (const KafkaPipeStatus::Mapping& m : status.mappings) {
        if (m.toKafka) continue;
        const KafkaConsumerHealth& h = m.health;
        out += std::string(first ? "" : ",") + "{\"id\":" + json::quote(m.id) + ",\"group\":" + json::quote(m.group) +
               ",\"topics\":[";
        first = false;
        for (size_t i = 0; i < m.topics.size(); i++) out += (i ? "," : "") + json::quote(m.topics[i]);
        out += "],\"verdict\":" + json::quote(h.verdict) + ",\"since\":" + std::to_string(h.since) +
               ",\"state\":" + json::quote(h.state);
        jsonReasons(out, h.reasons);
        out += ",\"assigned\":" + std::to_string(h.assigned) + ",\"partitions\":" + std::to_string(h.partitions) +
               ",\"lag\":" + std::to_string(h.lag);
        jsonTime(out, "lastPolledAt", m.lastPolledAt);
        jsonTime(out, "lastPublishedAt", m.lastPublishedAt);
        out += ",\"polled\":" + std::to_string(m.polled) + ",\"published\":" + std::to_string(m.published) +
               ",\"stale\":{\"dropped\":" + std::to_string(m.stale);
        jsonTime(out, "lastAt", m.staleAt);
        out += ",\"maxAgeMs\":" + std::to_string((uint64_t)m.maxAgeSeconds * 1000) + "}" +
               ",\"recoveries\":" + std::to_string(h.recoveries) + ",\"skipped\":" + std::to_string(h.skipped) +
               ",\"lastRecovery\":";
        if (h.hasRecovery) {
            const KafkaRecovery& r = h.lastRecovery;
            out += "{\"at\":" + std::to_string(r.at) + ",\"reason\":" + json::quote(r.reason) +
                   ",\"action\":" + json::quote(r.action) + ",\"skipped\":[";
            for (size_t i = 0; i < r.skipped.size(); i++) {
                const KafkaSkippedRange& k = r.skipped[i];
                out += std::string(i ? "," : "") + "{\"topic\":" + json::quote(k.topic) + ",\"partition\":" +
                       std::to_string(k.partition) + ",\"from\":" + std::to_string(k.from) + ",\"to\":" + std::to_string(k.to) + "}";
            }
            out += "]}";
        } else {
            out += "null";
        }
        out += ",\"partitionsDetail\":[";
        for (size_t i = 0; i < h.detail.size(); i++) {
            const KafkaPartitionHealth& p = h.detail[i];
            out += std::string(i ? "," : "") + "{\"topic\":" + json::quote(p.topic) + ",\"partition\":" +
                   std::to_string(p.partition) + ",\"assigned\":" + (p.assigned ? "true" : "false") +
                   ",\"lag\":" + std::to_string(p.lag) + ",\"position\":" + std::to_string(p.position) +
                   ",\"committed\":" + std::to_string(p.committed) + ",\"logStart\":" + std::to_string(p.logStart) +
                   ",\"logEnd\":" + std::to_string(p.logEnd) + ",\"outOfRange\":" + (p.outOfRange ? "true" : "false") +
                   ",\"fetchState\":" + json::quote(p.fetchState) + "}";
        }
        out += "]}";
    }
    out += "],\"toKafka\":[";
    first = true;
    for (const KafkaPipeStatus::Mapping& m : status.mappings) {
        if (!m.toKafka) continue;
        out += std::string(first ? "" : ",") + "{\"id\":" + json::quote(m.id) + ",\"verdict\":" +
               json::quote(m.health.verdict) + ",\"since\":" + std::to_string(m.health.since);
        first = false;
        jsonReasons(out, m.health.reasons);
        out += ",\"send\":" + std::to_string(m.send) + ",\"success\":" + std::to_string(m.success) +
               ",\"failed\":" + std::to_string(m.failed) + ",\"failedQueueFull\":" + std::to_string(m.queueFull) +
               ",\"retried\":" + std::to_string(m.retried) + ",\"holding\":" + std::to_string(m.holding);
        jsonTime(out, "lastSuccessAt", m.lastSuccessAt);
        if (m.lastFailureAt != 0) {
            out += ",\"lastFailure\":" + json::quote(m.lastFailure);
            jsonTime(out, "lastFailureAt", m.lastFailureAt);
        }
        out += "}";
    }
    out += "]}\n";
    return status.verdict != "stalled";
}
