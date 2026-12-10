// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "ServerConfig.h"

#include "MqttAliases.h"
#include "MqttTopic.h"
#include "transport/MqttCertificate.h"

#include <yaml.h>

#include <ctime>

#include <algorithm>
#include <cerrno>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sstream>

const char* const kMqttHeaderPlaceholders[] = {
    "mqtt-topic",
    "mqtt-qos",
    "mqtt-retain",
    "mqtt-clientid",
    "mqtt-username",
    "mqtt-content-type",
    "mqtt-correlation-data",
    "mqtt-payload-format-indicator",
    "mqtt-response-topic",
    "mqtt-message-expiry-interval",
    "mqtt-user-properties",
    nullptr,
};

namespace {

const char* processEnvironment(void*, const char* name) { return std::getenv(name); }

// "kafka.clusters[0].bootstrap-servers" -> "MODBEE_KAFKA_CLUSTERS_0_BOOTSTRAP_SERVERS"
std::string environmentName(const std::string& path) {
    std::string name = "MODBEE_";
    for (char c : path) {
        if (c == ']') continue;
        if (c == '.' || c == '[' || c == '-') {
            name.push_back('_');
        } else if (c >= 'a' && c <= 'z') {
            name.push_back((char)(c - 'a' + 'A'));
        } else {
            name.push_back(c);
        }
    }
    return name;
}

size_t editDistance(const std::string& a, const std::string& b) {
    std::vector<size_t> row(b.size() + 1);
    for (size_t j = 0; j <= b.size(); j++) row[j] = j;
    for (size_t i = 1; i <= a.size(); i++) {
        size_t previous = row[0];
        row[0] = i;
        for (size_t j = 1; j <= b.size(); j++) {
            const size_t keep = row[j];
            const size_t substitute = previous + (a[i - 1] == b[j - 1] ? 0 : 1);
            row[j] = std::min(std::min(row[j] + 1, row[j - 1] + 1), substitute);
            previous = keep;
        }
    }
    return row[b.size()];
}

bool parseInteger(const std::string& text, long long& out) {
    if (text.empty()) return false;
    errno = 0;
    char* end = nullptr;
    const long long value = std::strtoll(text.c_str(), &end, 10);
    if (errno == ERANGE || end == nullptr || *end != '\0') return false;
    out = value;
    return true;
}

bool parseFlag(const std::string& text, bool& out) {
    if (text == "true" || text == "yes" || text == "on") { out = true; return true; }
    if (text == "false" || text == "no" || text == "off") { out = false; return true; }
    return false;
}

// Kafka's own rule: 1 to 249 of [A-Za-z0-9._-], and not "." or "..".
bool kafkaTopicIsValid(const std::string& topic) {
    if (topic.empty() || topic.size() > 249 || topic == "." || topic == "..") return false;
    for (char c : topic) {
        const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                        (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-';
        if (!ok) return false;
    }
    return true;
}

MqttSpan spanOf(const std::string& text) {
    MqttSpan span;
    span.data = (const uint8_t*)text.data();
    span.length = (uint32_t)text.size();
    return span;
}

// Checks the ${...} placeholders in a template against the allowed names, and
// returns the template with every placeholder removed - the literal text,
// which the caller can check on its own.
bool checkTemplate(const std::string& text, const char* const* allowed, bool allowLevel,
                   std::string& literal, std::string& error) {
    literal.clear();
    size_t at = 0;
    while (at < text.size()) {
        const size_t open = text.find("${", at);
        if (open == std::string::npos) {
            literal.append(text, at, std::string::npos);
            break;
        }
        literal.append(text, at, open - at);
        const size_t close = text.find('}', open + 2);
        if (close == std::string::npos) {
            error = "an unclosed ${ in \"" + text + "\"";
            return false;
        }
        const std::string name = text.substr(open + 2, close - open - 2);
        bool known = false;
        for (const char* const* candidate = allowed; *candidate != nullptr; candidate++) {
            if (name == *candidate) { known = true; break; }
        }
        static const char kLevel[] = "MQTT_TOPIC_LEVEL_";
        if (!known && allowLevel && name.compare(0, sizeof kLevel - 1, kLevel) == 0) {
            long long level = 0;
            known = parseInteger(name.substr(sizeof kLevel - 1), level) && level >= 0 && level < 1000;
        }
        if (!known) {
            std::string names;
            for (const char* const* candidate = allowed; *candidate != nullptr; candidate++) {
                if (!names.empty()) names += ", ";
                names += std::string("${") + *candidate + "}";
            }
            if (allowLevel) names += ", ${MQTT_TOPIC_LEVEL_n}";
            error = "unknown placeholder ${" + name + "}; the placeholders are " + names;
            return false;
        }
        at = close + 1;
    }
    return true;
}

class Loader;

// One mapping in the file - or one that is not there, in which case every
// lookup finds nothing but the environment can still answer.
class Section {
public:
    Section(Loader& loader, yaml_node_t* node, const std::string& path)
        : _loader(loader), _node(node), _path(path) {}

    bool present() const { return _node != nullptr; }
    yaml_node_t* node() const { return _node; }
    const std::string& path() const { return _path; }
    std::string pathOf(const char* key) const { return _path.empty() ? key : _path + "." + key; }

    // The node under `key`, or null. Marks the key as known.
    yaml_node_t* find(const char* key);

    bool text(const char* key, std::string& out, bool required = false);
    bool integer(const char* key, long long& out, long long minimum, long long maximum);
    bool flag(const char* key, bool& out);
    bool choice(const char* key, std::string& out, const char* const* allowed);
    bool list(const char* key, std::vector<std::string>& out);
    bool secret(const char* key, std::string& out);
    Section child(const char* key);
    size_t count(const char* key);
    Section item(const char* key, size_t index);

    // Every key that was not asked for is reported, with the nearest one
    // that was as a suggestion.
    void finish();

private:
    Loader& _loader;
    yaml_node_t* _node;
    std::string _path;
    std::vector<std::string> _asked;
    std::string _fromEnvironment;   // the variable the last value came from, if any
    std::string origin(const char* key) const {
        (void)key;
        return _fromEnvironment.empty() ? std::string() : " (from " + _fromEnvironment + ")";
    }
    bool scalarOf(yaml_node_t* value, const std::string& path, std::string& out);
};

class Loader {
public:
    Loader(const ConfigSource& source, std::vector<ConfigProblem>& problems)
        : _source(source), _problems(problems) {}

    yaml_document_t document;
    bool errors = false;

    void problem(const yaml_node_t* at, const std::string& path, const std::string& message,
                 bool warning = false) {
        ConfigProblem p;
        if (at != nullptr) {
            p.line = at->start_mark.line + 1;
            p.column = at->start_mark.column + 1;
        }
        p.path = path;
        p.message = message;
        p.warning = warning;
        _problems.push_back(p);
        if (!warning) errors = true;
    }

    const char* environment(const std::string& path) {
        const std::string name = environmentName(path);
        ConfigEnvFn fn = _source.env != nullptr ? _source.env : &processEnvironment;
        return fn(_source.envContext, name.c_str());
    }
    const char* environmentFile(const std::string& path) {
        const std::string name = environmentName(path) + "_FILE";
        ConfigEnvFn fn = _source.env != nullptr ? _source.env : &processEnvironment;
        return fn(_source.envContext, name.c_str());
    }

    yaml_node_t* node(int index) { return yaml_document_get_node(&document, index); }

    static std::string scalar(const yaml_node_t* node) {
        return std::string((const char*)node->data.scalar.value, node->data.scalar.length);
    }

private:
    const ConfigSource& _source;
    std::vector<ConfigProblem>& _problems;
};

yaml_node_t* Section::find(const char* key) {
    _asked.push_back(key);
    if (_node == nullptr || _node->type != YAML_MAPPING_NODE) return nullptr;
    yaml_node_t* found = nullptr;
    for (yaml_node_pair_t* pair = _node->data.mapping.pairs.start;
         pair < _node->data.mapping.pairs.top; pair++) {
        yaml_node_t* k = _loader.node(pair->key);
        if (k == nullptr || k->type != YAML_SCALAR_NODE) continue;
        if (Loader::scalar(k) != key) continue;
        if (found != nullptr) {
            _loader.problem(k, pathOf(key), std::string("\"") + key + "\" appears twice");
            continue;
        }
        found = _loader.node(pair->value);
    }
    return found;
}

bool Section::scalarOf(yaml_node_t* value, const std::string& path, std::string& out) {
    if (value->type != YAML_SCALAR_NODE) {
        _loader.problem(value, path, "expected a single value, not a list or a mapping");
        return false;
    }
    out = Loader::scalar(value);
    return true;
}

bool Section::text(const char* key, std::string& out, bool required) {
    const std::string path = pathOf(key);
    yaml_node_t* value = find(key);
    _fromEnvironment.clear();
    if (const char* fromEnvironment = _loader.environment(path)) {
        _fromEnvironment = environmentName(path);
        out = fromEnvironment;
        return true;
    }
    if (value == nullptr) {
        if (required) _loader.problem(_node, path, std::string("\"") + key + "\" is required");
        return false;
    }
    if (!scalarOf(value, path, out)) return false;
    if (required && out.empty()) {
        _loader.problem(value, path, std::string("\"") + key + "\" must not be empty");
        return false;
    }
    return true;
}

bool Section::integer(const char* key, long long& out, long long minimum, long long maximum) {
    std::string value;
    if (!text(key, value)) return false;
    long long parsed = 0;
    if (!parseInteger(value, parsed) || parsed < minimum || parsed > maximum) {
        _loader.problem(find(key), pathOf(key),
                        "expected a whole number from " + std::to_string(minimum) + " to " +
                        std::to_string(maximum) + ", not \"" + value + "\"" + origin(key));
        return false;
    }
    out = parsed;
    return true;
}

bool Section::flag(const char* key, bool& out) {
    std::string value;
    if (!text(key, value)) return false;
    if (!parseFlag(value, out)) {
        _loader.problem(find(key), pathOf(key),
                        "expected true or false, not \"" + value + "\"" + origin(key));
        return false;
    }
    return true;
}

bool Section::choice(const char* key, std::string& out, const char* const* allowed) {
    std::string value;
    if (!text(key, value)) return false;
    std::string names;
    for (const char* const* candidate = allowed; *candidate != nullptr; candidate++) {
        if (value == *candidate) { out = value; return true; }
        if (!names.empty()) names += ", ";
        names += *candidate;
    }
    _loader.problem(find(key), pathOf(key),
                    "expected one of " + names + ", not \"" + value + "\"" + origin(key));
    return false;
}

bool Section::list(const char* key, std::vector<std::string>& out) {
    const std::string path = pathOf(key);
    yaml_node_t* value = find(key);
    if (const char* fromEnvironment = _loader.environment(path)) {
        out.clear();
        std::string item;
        std::istringstream split(fromEnvironment);
        while (std::getline(split, item, ',')) {
            if (!item.empty()) out.push_back(item);
        }
        return true;
    }
    if (value == nullptr) return false;
    out.clear();
    if (value->type == YAML_SCALAR_NODE) {
        out.push_back(Loader::scalar(value));
        return true;
    }
    if (value->type != YAML_SEQUENCE_NODE) {
        _loader.problem(value, path, "expected a value or a list of values");
        return false;
    }
    bool ok = true;
    for (yaml_node_item_t* at = value->data.sequence.items.start;
         at < value->data.sequence.items.top; at++) {
        yaml_node_t* element = _loader.node(*at);
        std::string text;
        if (element != nullptr && scalarOf(element, path, text)) {
            out.push_back(text);
        } else {
            ok = false;
        }
    }
    return ok;
}

bool Section::secret(const char* key, std::string& out) {
    const std::string path = pathOf(key);
    const std::string fileKey = std::string(key) + "-file";
    std::string fileName;
    // Precedence: the environment over the file, and a direct value over a
    // file of it within each.
    if (const char* direct = _loader.environment(path)) {
        find(key);
        find(fileKey.c_str());
        out = direct;
        return true;
    }
    if (const char* named = _loader.environmentFile(path)) {
        fileName = named;
    }
    if (fileName.empty()) {
        if (text(key, out)) {
            find(fileKey.c_str());
            return true;
        }
        if (!text(fileKey.c_str(), fileName)) return false;
    } else {
        find(key);
        find(fileKey.c_str());
    }
    std::ifstream file(fileName, std::ios::binary);
    if (!file) {
        _loader.problem(find(fileKey.c_str()), path, "cannot read the secret file " + fileName);
        return false;
    }
    std::ostringstream contents;
    contents << file.rdbuf();
    out = contents.str();
    // One trailing newline is how every editor and `echo` writes a file; it is
    // never part of a password.
    while (!out.empty() && (out.back() == '\n' || out.back() == '\r')) out.pop_back();
    return true;
}

Section Section::child(const char* key) {
    yaml_node_t* value = find(key);
    if (value != nullptr && value->type == YAML_SCALAR_NODE && value->data.scalar.length == 0) {
        value = nullptr;     // "key:" with nothing after it
    }
    if (value != nullptr && value->type != YAML_MAPPING_NODE) {
        _loader.problem(value, pathOf(key), "expected a mapping of keys and values");
        value = nullptr;
    }
    return Section(_loader, value, pathOf(key));
}

size_t Section::count(const char* key) {
    yaml_node_t* value = find(key);
    if (value == nullptr) return 0;
    if (value->type == YAML_SCALAR_NODE && value->data.scalar.length == 0) return 0;
    if (value->type != YAML_SEQUENCE_NODE) {
        _loader.problem(value, pathOf(key), "expected a list (each entry starting with \"- \")");
        return 0;
    }
    return (size_t)(value->data.sequence.items.top - value->data.sequence.items.start);
}

Section Section::item(const char* key, size_t index) {
    yaml_node_t* list = find(key);
    const std::string path = pathOf(key) + "[" + std::to_string(index) + "]";
    yaml_node_t* element = _loader.node(list->data.sequence.items.start[index]);
    if (element != nullptr && element->type != YAML_MAPPING_NODE) {
        _loader.problem(element, path, "expected a mapping of keys and values");
        element = nullptr;
    }
    return Section(_loader, element, path);
}

void Section::finish() {
    if (_node == nullptr || _node->type != YAML_MAPPING_NODE) return;
    for (yaml_node_pair_t* pair = _node->data.mapping.pairs.start;
         pair < _node->data.mapping.pairs.top; pair++) {
        yaml_node_t* k = _loader.node(pair->key);
        if (k == nullptr || k->type != YAML_SCALAR_NODE) {
            _loader.problem(k, _path, "a key must be a plain name");
            continue;
        }
        const std::string name = Loader::scalar(k);
        bool known = false;
        for (const std::string& asked : _asked) {
            if (asked == name) { known = true; break; }
        }
        if (known) continue;
        std::string best;
        size_t bestDistance = 4;
        for (const std::string& asked : _asked) {
            const size_t distance = editDistance(name, asked);
            if (distance < bestDistance) { bestDistance = distance; best = asked; }
        }
        _loader.problem(k, pathOf(name.c_str()),
                        "unknown key \"" + name + "\"" +
                        (best.empty() ? std::string() : " - did you mean \"" + best + "\"?"));
    }
}

// --- The schema --------------------------------------------------------------

// The PEM text is checked here, where every other value is - so config.check
// and config.set refuse a certificate that will not load, or a key that is
// not its key, while the old one is still being served, rather than the
// server discovering it at the next start.
void checkTlsText(Loader& loader, Section& tls, const BrokerSection& out) {
    if (out.certificatePem.empty() != out.keyPem.empty()) {
        const char* missing = out.certificatePem.empty() ? "cert-pem" : "key-pem";
        loader.problem(nullptr, tls.pathOf(missing),
                       "cert-pem and key-pem go together: a certificate cannot be served "
                       "without its key, and a key is nothing without its certificate");
    }
#if MQTT_TLS_AVAILABLE
    if (!out.certificatePem.empty() && !out.keyPem.empty()) {
        std::string why;
        if (!mqttCertificateMatchesKey(out.certificatePem.c_str(), out.keyPem.c_str(), why)) {
            loader.problem(nullptr, tls.pathOf("cert-pem"), why);
        } else {
            MqttCertificateFacts facts;
            if (mqttReadCertificate(out.certificatePem.c_str(), facts, why) &&
                facts.notAfterSeconds < (int64_t)std::time(nullptr)) {
                loader.problem(nullptr, tls.pathOf("cert-pem"),
                               "the certificate expired at " + facts.notAfter +
                               ": clients that check will refuse it", true);
            }
        }
    }
    if (!out.clientCaPem.empty() && mqttCountCertificates(out.clientCaPem.c_str()) == 0) {
        loader.problem(nullptr, tls.pathOf("client-ca-pem"),
                       "the client CA would not parse: it must be one or more PEM certificates");
    }
#else
    if (!out.certificatePem.empty() || !out.clientCaPem.empty()) {
        loader.problem(nullptr, tls.pathOf("cert-pem"),
                       "this build has no TLS engine, so it cannot serve a certificate");
    }
#endif
}

void readBroker(Loader& loader, Section broker, BrokerSection& out) {
    long long n = 0;
    broker.text("address", out.address);
    broker.flag("plain", out.plain);
    if (broker.integer("port", n, 0, 65535)) out.port = (uint16_t)n;
    // TLS. Read whether or not the section is there, as events: is: a
    // certificate and its key given as PEM text - stored with config.set, or
    // in the environment - turn the listener on by themselves, so a server
    // whose file never mentioned TLS can be given it over MQTT.
    Section tls = broker.child("tls");
    if (tls.integer("port", n, 0, 65535)) out.tlsPort = (uint16_t)n;
    tls.text("cert-pem", out.certificatePem);
    tls.text("key-pem", out.keyPem);
    tls.text("client-ca-pem", out.clientCaPem);
    static const char* const kClientCertificates[] = {"required", "optional", nullptr};
    tls.choice("client-certificates", out.clientCertificates, kClientCertificates);
    const bool pemPair = !out.certificatePem.empty() && !out.keyPem.empty();
    if (tls.present()) {
        out.tls = true;
        // A path is required only when there is no text to serve instead.
        tls.text("cert", out.certificateFile, !pemPair);
        tls.text("key", out.keyFile, !pemPair);
        tls.text("client-ca", out.clientCaFile);
        tls.finish();
    } else if (pemPair) {
        out.tls = true;
    }
    checkTlsText(loader, tls, out);
    if (broker.integer("shards", n, 0, 1024)) out.shards = (size_t)n;
    broker.text("memory", out.memory);
    if (!out.memory.empty()) {
        unsigned long long ignored = 0;
        std::string why;
        if (!memoryBudget(out.memory, 1ull << 30, ignored, why)) {
            loader.problem(broker.find("memory"), broker.pathOf("memory"), why);
        }
    }
    broker.integer("max-connections", out.maxConnections, 1, 100000000);
    broker.integer("max-connect-rate", out.maxConnectRate, 0, 10000000);
    broker.integer("max-connecting", out.maxConnecting, 1, 10000000);
    broker.integer("max-refusing", out.maxRefusing, 1, 1000000);
    broker.integer("refuse-timeout-ms", out.refuseTimeoutMs, 100, 300000);
    broker.integer("listen-backlog", out.listenBacklog, 16, 1000000000);
    broker.integer("receive-maximum", out.receiveMaximum, 1, 65535);
    broker.integer("topic-alias-maximum", out.topicAliasMaximum, 0, MQTT_MAX_ALIASES);
    broker.integer("max-sessions", out.maxSessions, 0, 100000000);
    broker.integer("max-listener-connections", out.maxListenerConnections, 0, 100000000);
    const size_t named = broker.count("listeners");
    for (size_t i = 0; i < named; i++) {
        Section one = broker.item("listeners", i);
        if (!one.present()) continue;
        NamedListenerSection listener;
        one.text("name", listener.name, true);
        if (one.integer("port", n, 0, 65535)) listener.port = (uint16_t)n;
        one.text("cert-pem", listener.certificatePem);
        one.text("key-pem", listener.keyPem);
        one.text("client-ca-pem", listener.clientCaPem);
        const bool pair = !listener.certificatePem.empty() && !listener.keyPem.empty();
        one.text("cert", listener.certificateFile, !pair);
        one.text("key", listener.keyFile, !pair);
        one.text("client-ca", listener.clientCaFile);
        static const char* const kClientCertificates[] = {"required", "optional", nullptr};
        one.choice("client-certificates", listener.clientCertificates, kClientCertificates);
        one.integer("max-connections", listener.maxConnections, 1, 100000000);
        one.finish();
        out.listeners.push_back(listener);
    }
    if (broker.integer("max-packet", n, 64, 268435455)) out.maxPacket = (uint32_t)n;
    if (broker.integer("queue", n, 1, 1000000)) out.queue = (size_t)n;
    broker.integer("queue-bytes", out.queueBytes, 0, 1LL << 40);
    broker.integer("queue-bytes-total", out.queueBytesTotal, -1, 1LL << 44);
    if (broker.integer("subscriptions", n, 1, 1000000)) out.subscriptions = (size_t)n;
    broker.integer("internal-queue", out.internalQueue, 1000, 100000000);
    broker.integer("internal-queue-bytes", out.internalQueueBytes, -1, 1LL << 44);
    broker.integer("mailbox", out.mailbox, 4096, 1LL << 28);
    broker.integer("memory-limit-percent", out.memoryLimitPercent, 0, 99);
    broker.integer("memory-guard-ms", out.memoryGuardMs, 0, 600000);
    broker.integer("memory-guard-steady-ms", out.memoryGuardSteadyMs, 0, 86400000);
    broker.integer("memory-guard-regrow-percent", out.memoryGuardRegrowPercent, 1, 99);
    broker.list("overload-exempt-logins", out.overloadExemptLogins);
    broker.integer("batch-us", out.batchUs, 0, 100000);
    broker.integer("max-session-expiry", out.maxSessionExpiry, 0, 4294967295LL);
    broker.integer("connect-timeout", out.connectTimeout, 1, 300);
    broker.integer("max-keepalive", out.maxKeepAlive, 0, 65535);
    broker.integer("max-retained", out.maxRetained, 0, 100000000);
    broker.flag("pin-threads", out.pinThreads);
    broker.integer("status-every", out.statusEvery, 0, 86400);
    broker.finish();
}

void readCluster(Loader& loader, Section c, KafkaClusterConfig& out) {
    out.line = c.node() ? c.node()->start_mark.line + 1 : 0;
    c.text("id", out.id, true);
    std::vector<std::string> servers;
    if (c.list("bootstrap-servers", servers) && !servers.empty()) {
        for (const std::string& server : servers) {
            if (!out.bootstrapServers.empty()) out.bootstrapServers += ",";
            out.bootstrapServers += server;
        }
    } else {
        loader.problem(c.node(), c.pathOf("bootstrap-servers"), "\"bootstrap-servers\" is required");
    }
    Section tls = c.child("tls");
    if (tls.present()) {
        out.tls = true;
        tls.text("ca", out.caFile);
        tls.text("cert", out.certificateFile);
        tls.text("key", out.keyFile);
        tls.flag("verify-hostname", out.verifyHostname);
        tls.finish();
        if (out.certificateFile.empty() != out.keyFile.empty()) {
            loader.problem(tls.node(), tls.path(), "a client certificate needs both cert and key");
        }
    }
    Section auth = c.child("authentication");
    if (auth.present()) {
        static const char* const kMechanisms[] = {"none", "plain", "scram-sha256", "scram-sha512",
                                                  "oauthbearer", nullptr};
        auth.choice("mechanism", out.mechanism, kMechanisms);
        auth.text("username", out.username);
        auth.secret("password", out.password);
        // Kept as a name, so the file is read again at the next start, as
        // when the setting came from modbee.yaml.
        if (auth.find("password") == nullptr) auth.text("password-file", out.passwordFile);
        auth.finish();
        if ((out.mechanism == "plain" || out.mechanism.compare(0, 5, "scram") == 0) &&
            (out.username.empty() || out.password.empty())) {
            loader.problem(auth.node(), auth.path(),
                           out.mechanism + " needs a username and a password (or password-file)");
        }
    }
    if (yaml_node_t* properties = c.find("properties")) {
        if (properties->type != YAML_MAPPING_NODE) {
            loader.problem(properties, c.pathOf("properties"), "expected a mapping of librdkafka settings");
        } else {
            for (yaml_node_pair_t* pair = properties->data.mapping.pairs.start;
                 pair < properties->data.mapping.pairs.top; pair++) {
                yaml_node_t* k = loader.node(pair->key);
                yaml_node_t* v = loader.node(pair->value);
                if (k->type != YAML_SCALAR_NODE || v->type != YAML_SCALAR_NODE) {
                    loader.problem(k, c.pathOf("properties"), "each setting is a name and a single value");
                    continue;
                }
                out.properties.push_back(std::make_pair(Loader::scalar(k), Loader::scalar(v)));
            }
        }
    }
    long long seconds = 0;
    if (c.integer("down-after", seconds, 1, 86400)) out.downAfterSeconds = (uint32_t)seconds;
    c.finish();
}

void readHeaders(Loader& loader, Section& m, MqttToKafkaConfig& out) {
    yaml_node_t* headers = m.find("headers");
    if (const char* fromEnvironment = loader.environment(m.pathOf("headers"))) {
        const std::string value = fromEnvironment;
        if (value == "all") out.allHeaders = true;
        else if (value != "none") loader.problem(nullptr, m.pathOf("headers"), "the environment may set headers to all or none");
        return;
    }
    if (headers == nullptr) return;
    if (headers->type == YAML_SCALAR_NODE) {
        const std::string value = Loader::scalar(headers);
        if (value == "all") out.allHeaders = true;
        else if (value != "none" && !value.empty()) {
            loader.problem(headers, m.pathOf("headers"), "expected all, none, or a list, not \"" + value + "\"");
        }
        return;
    }
    if (headers->type != YAML_SEQUENCE_NODE) {
        loader.problem(headers, m.pathOf("headers"), "expected all, none, or a list");
        return;
    }
    for (yaml_node_item_t* at = headers->data.sequence.items.start;
         at < headers->data.sequence.items.top; at++) {
        yaml_node_t* element = loader.node(*at);
        KafkaHeaderSpec spec;
        if (element->type == YAML_SCALAR_NODE) {
            spec.name = Loader::scalar(element);
            bool known = false;
            for (const char* const* p = kMqttHeaderPlaceholders; *p != nullptr; p++) {
                if (spec.name == *p) { known = true; break; }
            }
            if (!known) {
                std::string best;
                size_t bestDistance = 5;
                for (const char* const* p = kMqttHeaderPlaceholders; *p != nullptr; p++) {
                    const size_t d = editDistance(spec.name, *p);
                    if (d < bestDistance) { bestDistance = d; best = *p; }
                }
                loader.problem(element, m.pathOf("headers"),
                               "unknown placeholder \"" + spec.name + "\"" +
                               (best.empty() ? std::string(" - a fixed header is written name: value")
                                             : " - did you mean \"" + best + "\"?"));
                continue;
            }
        } else if (element->type == YAML_MAPPING_NODE &&
                   element->data.mapping.pairs.top - element->data.mapping.pairs.start == 1) {
            yaml_node_t* k = loader.node(element->data.mapping.pairs.start->key);
            yaml_node_t* v = loader.node(element->data.mapping.pairs.start->value);
            if (k->type != YAML_SCALAR_NODE || v->type != YAML_SCALAR_NODE) {
                loader.problem(element, m.pathOf("headers"), "a fixed header is written name: value");
                continue;
            }
            spec.name = Loader::scalar(k);
            spec.value = Loader::scalar(v);
            spec.fixed = true;
            if (spec.name.compare(0, 5, "mqtt-") == 0) {
                loader.problem(k, m.pathOf("headers"),
                               "header names starting mqtt- are reserved for the MQTT message itself");
                continue;
            }
        } else {
            loader.problem(element, m.pathOf("headers"),
                           "each header is a placeholder (mqtt-topic) or name: value");
            continue;
        }
        out.headers.push_back(spec);
    }
}

void readToKafka(Loader& loader, Section m, const ServerConfig& config, MqttToKafkaConfig& out) {
    out.line = m.node() ? m.node()->start_mark.line + 1 : 0;
    m.text("id", out.id, true);
    if (!m.text("cluster", out.cluster) && config.clusters.size() == 1) out.cluster = config.clusters[0].id;
    if (!m.list("mqtt-topic-filters", out.filters) || out.filters.empty()) {
        loader.problem(m.node(), m.pathOf("mqtt-topic-filters"), "\"mqtt-topic-filters\" is required");
    }
    for (const std::string& filter : out.filters) {
        if (!mq_topicFilterIsValid(spanOf(filter))) {
            loader.problem(m.find("mqtt-topic-filters"), m.pathOf("mqtt-topic-filters"),
                           "\"" + filter + "\" is not a valid MQTT topic filter");
        } else if (mq_isSharedFilter(spanOf(filter))) {
            loader.problem(m.find("mqtt-topic-filters"), m.pathOf("mqtt-topic-filters"),
                           "\"" + filter + "\" is a shared subscription; a mapping takes every "
                           "matching message, so use the filter inside it");
        }
    }
    if (m.text("kafka-topic", out.kafkaTopic, true) && !kafkaTopicIsValid(out.kafkaTopic)) {
        loader.problem(m.find("kafka-topic"), m.pathOf("kafka-topic"),
                       "\"" + out.kafkaTopic + "\" is not a valid Kafka topic name "
                       "(1 to 249 of letters, digits, '.', '_' and '-')");
    }
    std::string acks;
    static const char* const kAcks[] = {"zero", "one", "all", nullptr};
    if (m.choice("kafka-acks", acks, kAcks)) out.acks = acks == "zero" ? 0 : acks == "one" ? 1 : -1;
    long long n = 0;
    if (m.integer("max-record-bytes", n, 1, 1LL << 30)) out.maxRecordBytes = (size_t)n;

    std::string key;
    if (m.text("key", key)) {
        if (key == "topic") out.key = KafkaKeyMode::Topic;
        else if (key == "clientid") out.key = KafkaKeyMode::ClientId;
        else if (key == "none") out.key = KafkaKeyMode::None;
        else if (key.find("${") != std::string::npos) {
            static const char* const kKeyPlaceholders[] = {"MQTT_TOPIC", "MQTT_CLIENTID", nullptr};
            std::string literal, error;
            if (checkTemplate(key, kKeyPlaceholders, true, literal, error)) {
                out.key = KafkaKeyMode::Template;
                out.keyTemplate = key;
            } else {
                loader.problem(m.find("key"), m.pathOf("key"), error);
            }
        } else {
            loader.problem(m.find("key"), m.pathOf("key"),
                           "expected topic, clientid, none, or a template such as "
                           "\"${MQTT_TOPIC_LEVEL_1}/${MQTT_TOPIC_LEVEL_2}\", not \"" + key + "\"");
        }
    }
    readHeaders(loader, m, out);
    std::string strategy;
    static const char* const kStrategies[] = {"key-based", "uniform", nullptr};
    if (m.choice("partition-strategy", strategy, kStrategies)) out.uniform = strategy == "uniform";
    std::string acknowledge;
    static const char* const kAcknowledge[] = {"kafka", "routed", nullptr};
    if (m.choice("acknowledge", acknowledge, kAcknowledge)) out.acknowledgeOnKafka = acknowledge == "kafka";
    m.finish();
}

void readFromKafka(Loader& loader, Section m, const ServerConfig& config, KafkaToMqttConfig& out) {
    out.line = m.node() ? m.node()->start_mark.line + 1 : 0;
    m.text("id", out.id, true);
    if (!m.text("cluster", out.cluster) && config.clusters.size() == 1) out.cluster = config.clusters[0].id;
    const bool listed = m.list("kafka-topics", out.kafkaTopics) && !out.kafkaTopics.empty();
    const bool pattern = m.text("kafka-topic-pattern", out.kafkaTopicPattern) && !out.kafkaTopicPattern.empty();
    if (listed == pattern) {
        loader.problem(m.node(), m.path(), "give exactly one of kafka-topics or kafka-topic-pattern");
    }
    for (const std::string& topic : out.kafkaTopics) {
        if (!kafkaTopicIsValid(topic)) {
            loader.problem(m.find("kafka-topics"), m.pathOf("kafka-topics"),
                           "\"" + topic + "\" is not a valid Kafka topic name");
        }
    }
    if (!m.list("mqtt-topic", out.mqttTopics) || out.mqttTopics.empty()) {
        out.mqttTopics.assign(1, "${KAFKA_TOPIC}");
    }
    static const char* const kTopicPlaceholders[] = {"KAFKA_TOPIC", "KAFKA_KEY", nullptr};
    for (const std::string& topic : out.mqttTopics) {
        std::string literal, error;
        if (!checkTemplate(topic, kTopicPlaceholders, false, literal, error)) {
            loader.problem(m.find("mqtt-topic"), m.pathOf("mqtt-topic"), error);
        } else if (literal.find_first_of("+#") != std::string::npos) {
            loader.problem(m.find("mqtt-topic"), m.pathOf("mqtt-topic"),
                           "\"" + topic + "\" contains a wildcard; a message is published to a topic, not a filter");
        } else if (topic.find("${") == std::string::npos && !mq_topicNameIsValid(spanOf(topic))) {
            loader.problem(m.find("mqtt-topic"), m.pathOf("mqtt-topic"),
                           "\"" + topic + "\" is not a valid MQTT topic name");
        }
    }
    m.flag("from-headers", out.fromHeaders);
    long long n = 0;
    if (m.integer("qos", n, 0, 2)) out.qos = (uint8_t)n;
    m.flag("retain", out.retain);
    if (!m.text("consumer-group", out.group) || out.group.empty()) out.group = "modbee-" + out.id + "-group";
    if (m.integer("max-age", n, 0, 31536000)) out.maxAgeSeconds = (uint32_t)n;
    if (m.integer("stall-after", n, 10, 86400)) out.stallAfterSeconds = (uint32_t)n;
    m.flag("shared-group", out.sharedGroup);
    std::string whenFull;
    if (m.text("when-full", whenFull)) {
        if (whenFull == "wait") out.waitWhenFull = true;
        else if (whenFull != "drop") {
            loader.problem(m.find("when-full"), m.pathOf("when-full"), "\"" + whenFull + "\": drop or wait");
        }
    }

    Section properties = m.child("properties");
    if (properties.present()) {
        properties.text("content-type", out.contentType);
        if (properties.text("response-topic", out.responseTopic) &&
            !mq_topicNameIsValid(spanOf(out.responseTopic))) {
            loader.problem(properties.find("response-topic"), properties.pathOf("response-topic"),
                           "\"" + out.responseTopic + "\" is not a valid MQTT topic name");
        }
        if (properties.integer("payload-format-indicator", n, 0, 1)) {
            out.hasPayloadFormat = true;
            out.payloadFormat = (uint8_t)n;
        }
        if (properties.integer("message-expiry-interval", n, 0, 4294967295LL)) {
            out.hasMessageExpiry = true;
            out.messageExpiry = (uint32_t)n;
        }
        if (yaml_node_t* user = properties.find("user-properties")) {
            bool ok = user->type == YAML_SEQUENCE_NODE;
            if (ok) {
                for (yaml_node_item_t* at = user->data.sequence.items.start;
                     at < user->data.sequence.items.top; at++) {
                    yaml_node_t* element = loader.node(*at);
                    if (element->type != YAML_MAPPING_NODE ||
                        element->data.mapping.pairs.top - element->data.mapping.pairs.start != 1) {
                        ok = false;
                        break;
                    }
                    yaml_node_t* k = loader.node(element->data.mapping.pairs.start->key);
                    yaml_node_t* v = loader.node(element->data.mapping.pairs.start->value);
                    if (k->type != YAML_SCALAR_NODE || v->type != YAML_SCALAR_NODE) { ok = false; break; }
                    out.userProperties.push_back(std::make_pair(Loader::scalar(k), Loader::scalar(v)));
                }
            }
            if (!ok) {
                loader.problem(user, properties.pathOf("user-properties"),
                               "expected a list of name: value pairs (a name may repeat)");
            }
        }
        properties.finish();
    }
    m.finish();
}

void crossCheck(Loader& loader, ServerConfig& config) {
    // A login database without an admin here is allowed: its admin can be a
    // login in the database itself, set with `modbee-mqtt admin` on the server.
    const BrokerSection& b = config.broker;
    const bool clientCa = !b.clientCaFile.empty() || !b.clientCaPem.empty();
    if (config.authentication.certificateLogin && config.authentication.database.empty()) {
        loader.problem(nullptr, "authentication.certificate-login",
                       "certificate-login takes the login from a certificate and looks it up in "
                       "the login database - it needs authentication.database");
    }
    if (config.authentication.certificateLogin && (!b.tls || !clientCa)) {
        loader.problem(nullptr, "authentication.certificate-login",
                       "no client certificate can be verified without TLS and a client CA "
                       "(broker.tls.client-ca or client-ca-pem), so nobody can log in this way",
                       true);
    }
    if (b.clientCertificates == "optional" && !clientCa) {
        loader.problem(nullptr, "broker.tls.client-certificates",
                       "optional client certificates need a client CA to verify them against "
                       "(broker.tls.client-ca or client-ca-pem); without one none is asked for",
                       true);
    }
    // No listener is a server opened later through its Application API (Admin.PutListeners).
    if (!b.plain && !b.tls && config.api.grpc.empty()) {
        loader.problem(nullptr, "broker.plain",
                       "no listener: plain is false, there is no tls section and no api to open one later");
    }
    const AuthoritySection& authority = config.authentication.authority;
    if (authority.enabled && !config.authentication.database.empty()) {
        loader.problem(nullptr, "authentication.authority",
                       "logins come from a database or from an authority, not both");
    }
    if (authority.enabled && config.api.grpc.empty()) {
        loader.problem(nullptr, "api.grpc",
                       "the authority answers over the Application API: it needs an address "
                       "(unix:/run/modbee/api.sock)");
    }
    for (const std::string& address : config.api.grpc) {
        if (address.compare(0, 5, "unix:") == 0) {
            // sun_path: 108 bytes with the terminating zero, on Linux.
            if (address.size() - 5 > 107) {
                loader.problem(nullptr, "api.grpc", "\"" + address + "\": a Unix socket's path is at most "
                               "107 bytes (this one is " + std::to_string(address.size() - 5) + ")");
            }
            continue;
        }
        if (address.compare(0, 6, "tcp://") != 0) {
            loader.problem(nullptr, "api.grpc", "\"" + address + "\" is neither unix:<path> nor tcp://<host>:<port>");
        } else if (apiAddressIsLoopback(address)) {
            // This machine only - an application beside the server, on
            // Windows as on Linux: the token is the lock.
            if (config.api.token.empty()) {
                loader.problem(nullptr, "api.grpc", "\"" + address + "\" needs api.token (or token-file): any "
                               "program on this machine can reach it");
            }
        } else if (config.api.plain) {
            // Without TLS, by choice: a port only published on 127.0.0.1, or a
            // private network. The token is still the lock.
            if (config.api.token.empty()) {
                loader.problem(nullptr, "api.grpc", "\"" + address + "\" with api.plain needs api.token (or token-file)");
            }
        } else if (config.api.tlsCert.empty() || config.api.tlsKey.empty() || config.api.token.empty()) {
            loader.problem(nullptr, "api.grpc",
                           "\"" + address + "\" is reachable from other hosts: it needs api.tls (cert, key) "
                           "and api.token - or api.plain, where only this machine or a private network reaches it");
        }
    }
    if (config.api.rest) {
        if (config.api.grpc.empty()) {
            loader.problem(nullptr, "api.rest", "REST is the Application API's: it needs api.grpc");
        } else if (!config.metrics.enabled) {
            loader.problem(nullptr, "api.rest", "REST is served on the metrics listener: it needs a metrics: section");
        } else if (config.metrics.address.compare(0, 4, "127.") != 0 && config.api.token.empty()) {
            // The metrics listener has no TLS: off loopback, a proxy in front
            // of it should add some.
            loader.problem(nullptr, "api.rest", "metrics.address " + config.metrics.address +
                           " is reachable from other hosts: REST there needs api.token");
        }
    }
    if (config.sessions.store == SessionStore::File && config.sessions.directory.empty()) {
        loader.problem(nullptr, "sessions.directory", "store: file needs a directory to keep them in");
    }
    RetainedSection& retained = config.retained;
    if (retained.store == RetainedStore::File && retained.file.empty()) {
        loader.problem(nullptr, "retained.file", "store: file needs a file to keep them in");
    }
    if (retained.store == RetainedStore::Kafka) {
        if (config.clusters.empty()) {
            loader.problem(nullptr, "retained.store",
                           "store: kafka needs a Kafka cluster - add kafka.clusters, or use store: file");
        } else if (retained.cluster.empty()) {
            if (config.clusters.size() == 1) retained.cluster = config.clusters[0].id;
            else loader.problem(nullptr, "retained.cluster",
                                "\"cluster\" is required when there is more than one");
        } else if (config.cluster(retained.cluster) == nullptr) {
            loader.problem(nullptr, "retained.cluster",
                           "no cluster has the id \"" + retained.cluster + "\"");
        }
        if (retained.topic.empty()) {
            loader.problem(nullptr, "retained.topic", "store: kafka needs a topic name");
        }
    }

    std::vector<std::string> ids;
    for (const KafkaClusterConfig& c : config.clusters) {
        for (const std::string& seen : ids) {
            if (seen == c.id) {
                loader.problem(nullptr, "kafka.clusters", "cluster id \"" + c.id + "\" is used twice");
            }
        }
        ids.push_back(c.id);
    }
    std::vector<std::pair<std::string, size_t>> mappings;
    const auto mappingId = [&](const std::string& id, size_t line, const std::string& path) {
        for (const auto& seen : mappings) {
            if (seen.first == id) {
                loader.problem(nullptr, path, "mapping id \"" + id + "\" (line " + std::to_string(line) +
                               ") is already used at line " + std::to_string(seen.second) +
                               "; ids name consumer groups and metrics, so they must be unique");
            }
        }
        mappings.push_back(std::make_pair(id, line));
    };
    for (size_t i = 0; i < config.toKafka.size(); i++) {
        const MqttToKafkaConfig& m = config.toKafka[i];
        const std::string path = "kafka.mqtt-to-kafka[" + std::to_string(i) + "]";
        mappingId(m.id, m.line, path);
        if (m.cluster.empty()) {
            loader.problem(nullptr, path + ".cluster", "\"cluster\" is required when there is not exactly one cluster");
        } else if (config.cluster(m.cluster) == nullptr) {
            loader.problem(nullptr, path + ".cluster", "no cluster has the id \"" + m.cluster + "\"");
        }
    }
    for (size_t i = 0; i < config.fromKafka.size(); i++) {
        const KafkaToMqttConfig& m = config.fromKafka[i];
        const std::string path = "kafka.kafka-to-mqtt[" + std::to_string(i) + "]";
        mappingId(m.id, m.line, path);
        if (m.cluster.empty()) {
            loader.problem(nullptr, path + ".cluster", "\"cluster\" is required when there is not exactly one cluster");
        } else if (config.cluster(m.cluster) == nullptr) {
            loader.problem(nullptr, path + ".cluster", "no cluster has the id \"" + m.cluster + "\"");
        }
        // A LOOP. A message consumed from Kafka topic T is published to MQTT,
        // where an mqtt-to-kafka mapping writing to T on the same cluster may
        // match it. The pipe never writes a message back to the topic it came
        // from, so this cannot spin; it is said because it is rarely intended.
        for (const MqttToKafkaConfig& to : config.toKafka) {
            if (to.cluster != m.cluster) continue;
            bool sameTopic = false;
            for (const std::string& topic : m.kafkaTopics) sameTopic = sameTopic || topic == to.kafkaTopic;
            if (!sameTopic) continue;
            for (const std::string& mqttTopic : m.mqttTopics) {
                bool matches = mqttTopic.find("${") != std::string::npos;    // cannot tell; say so
                for (const std::string& filter : to.filters) {
                    matches = matches || mq_topicMatches(spanOf(filter), spanOf(mqttTopic));
                }
                if (matches) {
                    loader.problem(nullptr, path,
                                   "messages from Kafka topic \"" + to.kafkaTopic +
                                   "\" may match mqtt-to-kafka mapping \"" + to.id +
                                   "\", which writes to the same topic. They are never written back "
                                   "(no loop), but check this is what you meant",
                                   true);
                    break;
                }
            }
        }
    }
}

} // namespace

bool loadServerConfig(const std::string& yamlText, const ConfigSource& source,
                      ServerConfig& out, std::vector<ConfigProblem>& problems) {
    out = ServerConfig();
    Loader loader(source, problems);

    yaml_parser_t parser;
    if (!yaml_parser_initialize(&parser)) {
        loader.problem(nullptr, "", "the YAML parser could not be created");
        return false;
    }
    yaml_parser_set_input_string(&parser, (const unsigned char*)yamlText.data(), yamlText.size());
    if (!yaml_parser_load(&parser, &loader.document)) {
        ConfigProblem p;
        p.line = parser.problem_mark.line + 1;
        p.column = parser.problem_mark.column + 1;
        p.message = std::string("not valid YAML: ") + (parser.problem ? parser.problem : "unknown error");
        if (parser.context) p.message += std::string(" ") + parser.context;
        problems.push_back(p);
        yaml_parser_delete(&parser);
        return false;
    }

    yaml_node_t* root = yaml_document_get_root_node(&loader.document);
    if (root != nullptr && root->type != YAML_MAPPING_NODE &&
        !(root->type == YAML_SCALAR_NODE && root->data.scalar.length == 0)) {
        loader.problem(root, "", "the file must be a mapping, starting with broker: or kafka:");
        root = nullptr;
    } else if (root != nullptr && root->type != YAML_MAPPING_NODE) {
        root = nullptr;
    }

    // One document only: a second "---" is almost always a paste accident.
    yaml_document_t second;
    if (yaml_parser_load(&parser, &second)) {
        if (yaml_document_get_root_node(&second) != nullptr) {
            yaml_node_t* extra = yaml_document_get_root_node(&second);
            ConfigProblem p;
            p.line = extra->start_mark.line + 1;
            p.message = "a second YAML document; modbee.yaml is one document";
            problems.push_back(p);
            loader.errors = true;
        }
        yaml_document_delete(&second);
    }

    Section top(loader, root, "");
    readBroker(loader, top.child("broker"), out.broker);
    // Read whether or not the section is there: MODBEE_METRICS_PORT (or
    // --set metrics.port) alone turns it on, as the section does. Read only
    // with the section, the environment and --set could not reach it.
    Section metrics = top.child("metrics");
    {
        bool on = metrics.present();
        long long port = 0;
        if (metrics.integer("port", port, 0, 65535)) {
            out.metrics.port = (uint16_t)port;
            on = true;
        }
        if (metrics.text("address", out.metrics.address)) on = true;
        bool enabled = on;
        if (metrics.flag("enabled", enabled)) on = enabled;
        out.metrics.enabled = on;
        if (metrics.present()) metrics.finish();
    }
    // Read whether or not the section is there, so MODBEE_EVENTS_ENABLED alone
    // turns it on.
    Section api = top.child("api");
    api.list("grpc", out.api.grpc);
    Section apiTls = api.child("tls");
    apiTls.text("cert", out.api.tlsCert);
    apiTls.text("key", out.api.tlsKey);
    apiTls.text("client-ca", out.api.tlsClientCa);
    if (apiTls.present()) apiTls.finish();
    api.secret("token", out.api.token);
    api.flag("plain", out.api.plain);
    api.integer("max-queued", out.api.maxQueued, 1, 100000000);
    api.integer("max-message-mb", out.api.maxMessageMb, 4, 1024);
    api.integer("memory-mb", out.api.memoryMb, -1, 1048576);
    api.integer("group-memory-mb", out.api.groupMemoryMb, -1, 1048576);
    api.integer("group-disk-mb", out.api.groupDiskMb, -1, 1LL << 30);
    api.integer("consume-opens", out.api.consumeOpens, -1, 100000000);
    api.integer("consume-opens-per-client", out.api.consumeOpensPerClient, -1, 100000000);
    api.integer("large-calls", out.api.largeCalls, -1, 100000);
    api.integer("batch-us", out.api.batchUs, 0, 100000);
    api.text("state-directory", out.api.stateDirectory);
    api.flag("rest", out.api.rest);
    if (api.present()) api.finish();

    Section events = top.child("events");
    if (events.present()) out.events.enabled = true;
    events.flag("enabled", out.events.enabled);
    if (events.present()) events.finish();

    // Read whether or not the section is there, so MODBEE_DIAGNOSTICS_KEEP_DAYS alone changes it.
    Section diagnostics = top.child("diagnostics");
    diagnostics.flag("enabled", out.diagnostics.enabled);
    diagnostics.text("file", out.diagnostics.file);
    diagnostics.integer("keep-days", out.diagnostics.keepDays, 0, 3650);
    diagnostics.integer("max-size-mb", out.diagnostics.maxSizeMb, 1, 1000000);
    diagnostics.integer("max-rows", out.diagnostics.maxRows, 0, 1000000000);
    diagnostics.integer("write-every-ms", out.diagnostics.writeEveryMs, 50, 3600000);
    diagnostics.integer("memory-entries", out.diagnostics.memoryEntries, 100, 10000000);
    diagnostics.integer("disk-per-minute", out.diagnostics.diskPerMinute, 0, 1000000);
    diagnostics.flag("activity-on-disk", out.diagnostics.activityOnDisk);
    if (diagnostics.present()) diagnostics.finish();

    // Read whether or not the section is there, so MODBEE_SPARKPLUG_AWARE alone turns it on.
    Section sparkplug = top.child("sparkplug");
    sparkplug.flag("aware", out.sparkplug.aware);
    sparkplug.integer("replay-window-max", out.sparkplug.replayWindowMax, 0, 1LL << 32);
    sparkplug.integer("offline-nodes-max", out.sparkplug.offlineNodesMax, 0, 1LL << 24);
    if (sparkplug.present()) sparkplug.finish();
    // Who may connect. One login for every device -
    //   authentication: {username: devices, password: ...}
    // - or a list, one per device. Read whether or not the section is there,
    // so MODBEE_AUTHENTICATION_USERNAME and _PASSWORD alone turn it on, which
    // is how the Docker stacks set it from .env.
    Section auth = top.child("authentication");
    {
        MqttAccount one;
        const bool hasName = auth.text("username", one.username);
        const bool hasPassword = auth.secret("password", one.password);
        if (hasName || hasPassword) {
            if (one.username.empty()) {
                loader.problem(auth.node(), "authentication.username", "a password needs a user name");
            } else if (one.password.empty()) {
                loader.problem(auth.node(), "authentication.password",
                               "user \"" + one.username + "\" needs a password");
            } else {
                out.authentication.accounts.push_back(one);
                out.authentication.hasAdmin = true;
            }
        }
        auth.text("database", out.authentication.database);
        auth.flag("certificate-login", out.authentication.certificateLogin);
        static const char* const kDefaultTopics[] = {"all", "none", nullptr};
        auth.choice("default-topics", out.authentication.defaultTopics, kDefaultTopics);
        auth.integer("max-sessions-per-login", out.authentication.maxSessionsPerLogin, 0, 1000000);
        auth.integer("max-retained-per-login", out.authentication.maxRetainedPerLogin, 0, 10000000);
        auth.integer("min-key-length", out.authentication.minKeyLength, 8, 1024);
        Section authority = auth.child("authority");
        AuthoritySection& a = out.authentication.authority;
        if (authority.present()) a.enabled = true;
        authority.flag("enabled", a.enabled);
        authority.integer("timeout-ms", a.timeoutMs, 50, 60000);
        authority.integer("stale-for", a.staleForSeconds, 0, 31536000);
        authority.integer("cache-size", a.cacheSize, 0, 100000000);
        authority.integer("max-pending", a.maxPending, 1, 10000000);
        if (authority.present()) authority.finish();
        const size_t users = auth.count("users");
        for (size_t i = 0; i < users; i++) {
            Section user = auth.item("users", i);
            MqttAccount account;
            user.text("username", account.username, true);
            user.secret("password", account.password);
            if (!account.username.empty() && account.password.empty()) {
                loader.problem(user.node(), "authentication.users[" + std::to_string(i) + "].password",
                               "user \"" + account.username + "\" needs a password");
            }
            user.finish();
            if (!account.username.empty() && !account.password.empty()) {
                for (const MqttAccount& seen : out.authentication.accounts) {
                    if (seen.username == account.username) {
                        loader.problem(user.node(), "authentication.users[" + std::to_string(i) + "]",
                                       "user \"" + account.username + "\" is listed twice");
                    }
                }
                out.authentication.accounts.push_back(account);
            }
        }
        auth.finish();
    }

    // Read whether or not the section is there, so MODBEE_RETAINED_STORE=file
    // alone turns it on.
    Section retained = top.child("retained");
    static const char* const kStores[] = {"memory", "file", "kafka", nullptr};
    std::string store;
    if (retained.choice("store", store, kStores)) {
        out.retained.store = store == "file"  ? RetainedStore::File
                           : store == "kafka" ? RetainedStore::Kafka
                                              : RetainedStore::Memory;
    }
    retained.text("file", out.retained.file);
    retained.text("topic", out.retained.topic);
    retained.text("cluster", out.retained.cluster);
    retained.integer("save-after-ms", out.retained.saveAfterMs, 0, 3600000);
    retained.integer("kafka-load-seconds", out.retained.kafkaLoadSeconds, 5, 86400);
    retained.finish();

    // Read whether or not the section is there, so MODBEE_SESSIONS_STORE=file
    // alone turns it on.
    Section sessions = top.child("sessions");
    static const char* const kSessionStores[] = {"memory", "file", nullptr};
    std::string sessionStore;
    if (sessions.choice("store", sessionStore, kSessionStores)) {
        out.sessions.store = sessionStore == "file" ? SessionStore::File : SessionStore::Memory;
    }
    sessions.text("directory", out.sessions.directory);
    static const char* const kSyncs[] = {"normal", "full", nullptr};
    std::string sync;
    if (sessions.choice("sync", sync, kSyncs)) out.sessions.syncFull = sync == "full";
    sessions.integer("write-after-ms", out.sessions.writeAfterMs, 0, 3600000);
    sessions.integer("write-batch-ms", out.sessions.writeBatchMs, 0, 60000);
    sessions.integer("write-behind-mb", out.sessions.writeBehindMb, 1, 1LL << 20);
    sessions.integer("outbox-memory-mb", out.sessions.outboxMemoryMb, 1, 1LL << 20);
    sessions.finish();

    Section kafka = top.child("kafka");
    const size_t clusters = kafka.count("clusters");
    for (size_t i = 0; i < clusters; i++) {
        KafkaClusterConfig c;
        readCluster(loader, kafka.item("clusters", i), c);
        out.clusters.push_back(c);
    }
    const size_t toKafka = kafka.count("mqtt-to-kafka");
    for (size_t i = 0; i < toKafka; i++) {
        MqttToKafkaConfig m;
        readToKafka(loader, kafka.item("mqtt-to-kafka", i), out, m);
        out.toKafka.push_back(m);
    }
    const size_t fromKafka = kafka.count("kafka-to-mqtt");
    for (size_t i = 0; i < fromKafka; i++) {
        KafkaToMqttConfig m;
        readFromKafka(loader, kafka.item("kafka-to-mqtt", i), out, m);
        out.fromKafka.push_back(m);
    }
    kafka.finish();
    if ((toKafka > 0 || fromKafka > 0) && clusters == 0) {
        loader.problem(kafka.node(), "kafka.clusters", "mappings need at least one cluster");
    }
    top.finish();
    crossCheck(loader, out);

    yaml_document_delete(&loader.document);
    yaml_parser_delete(&parser);

    // In file order: the order someone reading the file meets them.
    std::stable_sort(problems.begin(), problems.end(),
                     [](const ConfigProblem& a, const ConfigProblem& b) {
                         const size_t la = a.line == 0 ? (size_t)-1 : a.line;
                         const size_t lb = b.line == 0 ? (size_t)-1 : b.line;
                         return la < lb;
                     });
    return !loader.errors;
}

bool loadServerConfigFile(const std::string& path, ServerConfig& out,
                          std::vector<ConfigProblem>& problems) {
    std::ifstream file(path, std::ios::binary);
    if (!file) {
        ConfigProblem p;
        p.message = "cannot read " + path;
        problems.push_back(p);
        return false;
    }
    std::ostringstream text;
    text << file.rdbuf();
    ConfigSource source;
    source.name = path;
    return loadServerConfig(text.str(), source, out, problems);
}

std::string configEnvironmentName(const std::string& path) { return environmentName(path); }

namespace {

struct EffectiveEnvironment {
    std::vector<std::pair<std::string, std::string>> flags;       // MODBEE_ name -> value, over the environment
    std::vector<std::pair<std::string, std::string>> overrides;   // MODBEE_ name -> value
    std::vector<std::string> asked;                               // every name the loader asked for
    std::vector<std::string> pinned;
};

const char* effectiveEnvironment(void* context, const char* name) {
    EffectiveEnvironment& env = *static_cast<EffectiveEnvironment*>(context);
    env.asked.push_back(name);
    for (const auto& f : env.flags) if (f.first == name) return f.second.c_str();
    if (const char* value = std::getenv(name)) {
        env.pinned.push_back(name);
        return value;
    }
    for (const auto& o : env.overrides) if (o.first == name) return o.second.c_str();
    return nullptr;
}

} // namespace

bool loadEffectiveConfig(const std::string& fileText, const std::string& fileName,
                         const StoredSettings& stored, ServerConfig& out,
                         std::vector<ConfigProblem>& problems, EffectiveConfigInfo* info) {
    EffectiveEnvironment env;
    for (const auto& o : stored.overrides) env.overrides.emplace_back(environmentName(o.first), o.second);
    for (const auto& f : stored.flags) env.flags.emplace_back(environmentName(f.first), f.second);
    ConfigSource source;
    source.name = stored.hasDocument ? std::string("the stored settings") : fileName;
    source.env = &effectiveEnvironment;
    source.envContext = &env;
    bool ok = loadServerConfig(stored.hasDocument ? stored.document : fileText, source, out, problems);
    // An override the loader never asked about names no setting: refused, as a
    // misspelt key in the file is, because a setting silently not set is the
    // worse failure.
    std::vector<std::pair<std::string, std::string>> given = stored.overrides;
    given.insert(given.end(), stored.flags.begin(), stored.flags.end());
    for (const auto& o : given) {
        const std::string name = environmentName(o.first);
        bool asked = false;
        for (const std::string& a : env.asked) if (a == name) { asked = true; break; }
        if (!asked) {
            ConfigProblem p;
            p.path = o.first;
            p.message = "no setting is called \"" + o.first + "\"";
            problems.push_back(p);
            ok = false;
        }
    }
    if (info) {
        info->pinned.clear();
        for (const std::string& p : env.pinned) {
            if (std::find(info->pinned.begin(), info->pinned.end(), p) == info->pinned.end()) info->pinned.push_back(p);
        }
    }
    return ok;
}

std::string describe(const ConfigProblem& problem, const std::string& fileName) {
    std::string text = fileName;
    if (problem.line != 0) {
        text += ":" + std::to_string(problem.line);
        if (problem.column != 0) text += ":" + std::to_string(problem.column);
    }
    text += problem.warning ? ": warning: " : ": ";
    if (!problem.path.empty()) text += problem.path + ": ";
    text += problem.message;
    return text;
}

// =============================================================================
// THE KAFKA SECTION, WRITTEN BACK
// =============================================================================

namespace {

std::string quoted(const std::string& text) {
    std::string out = "\"";
    for (unsigned char c : text) {
        switch (c) {
        case '"': out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
        case '\t': out += "\\t"; break;
        default:
            if (c < 0x20) {
                char escaped[8];
                std::snprintf(escaped, sizeof escaped, "\\u%04x", c);
                out += escaped;
            } else {
                out += (char)c;
            }
        }
    }
    return out + "\"";
}

std::string list(const std::vector<std::string>& items) {
    std::string out = "[";
    for (size_t i = 0; i < items.size(); i++) out += (i ? "," : "") + quoted(items[i]);
    return out + "]";
}

// One "key": value pair at a time, commas handled.
struct JsonObject {
    std::string text = "{";
    void raw(const char* key, const std::string& value) {
        text += (text.size() > 1 ? "," : "") + quoted(key) + ":" + value;
    }
    void str(const char* key, const std::string& value) { raw(key, quoted(value)); }
    std::string done() const { return text + "}"; }
};

std::vector<std::string> split(const std::string& text, char by) {
    std::vector<std::string> out;
    size_t start = 0;
    while (start <= text.size()) {
        const size_t end = text.find(by, start);
        const std::string part = text.substr(start, end == std::string::npos ? std::string::npos : end - start);
        if (!part.empty()) out.push_back(part);
        if (end == std::string::npos) break;
        start = end + 1;
    }
    return out;
}

const char* noEnvironment(void*, const char*) { return nullptr; }

} // namespace

std::string renderKafkaSection(const std::vector<KafkaClusterConfig>& clusters,
                               const std::vector<MqttToKafkaConfig>& toKafka,
                               const std::vector<KafkaToMqttConfig>& fromKafka) {
    std::string clusterText = "[";
    for (size_t i = 0; i < clusters.size(); i++) {
        const KafkaClusterConfig& c = clusters[i];
        JsonObject o;
        o.str("id", c.id);
        o.raw("bootstrap-servers", list(split(c.bootstrapServers, ',')));
        if (c.tls) {
            JsonObject tls;
            if (!c.caFile.empty()) tls.str("ca", c.caFile);
            if (!c.certificateFile.empty()) tls.str("cert", c.certificateFile);
            if (!c.keyFile.empty()) tls.str("key", c.keyFile);
            tls.raw("verify-hostname", c.verifyHostname ? "true" : "false");
            o.raw("tls", tls.done());
        }
        if (c.mechanism != "none" || !c.username.empty()) {
            JsonObject auth;
            auth.str("mechanism", c.mechanism);
            if (!c.username.empty()) auth.str("username", c.username);
            if (!c.passwordFile.empty()) auth.str("password-file", c.passwordFile);
            else if (!c.password.empty()) auth.str("password", c.password);
            o.raw("authentication", auth.done());
        }
        if (!c.properties.empty()) {
            JsonObject properties;
            for (const auto& p : c.properties) properties.str(p.first.c_str(), p.second);
            o.raw("properties", properties.done());
        }
        o.raw("down-after", std::to_string(c.downAfterSeconds));
        clusterText += (i ? "," : "") + o.done();
    }
    clusterText += "]";

    std::string toText = "[";
    for (size_t i = 0; i < toKafka.size(); i++) {
        const MqttToKafkaConfig& m = toKafka[i];
        JsonObject o;
        o.str("id", m.id);
        if (!m.cluster.empty()) o.str("cluster", m.cluster);
        o.raw("mqtt-topic-filters", list(m.filters));
        o.str("kafka-topic", m.kafkaTopic);
        o.str("kafka-acks", m.acks == 0 ? "zero" : m.acks == 1 ? "one" : "all");
        o.raw("max-record-bytes", std::to_string(m.maxRecordBytes));
        switch (m.key) {
        case KafkaKeyMode::Topic: o.str("key", "topic"); break;
        case KafkaKeyMode::ClientId: o.str("key", "clientid"); break;
        case KafkaKeyMode::None: o.str("key", "none"); break;
        case KafkaKeyMode::Template: o.str("key", m.keyTemplate); break;
        }
        if (m.allHeaders) {
            o.str("headers", "all");
        } else if (!m.headers.empty()) {
            std::string headers = "[";
            for (size_t h = 0; h < m.headers.size(); h++) {
                const KafkaHeaderSpec& spec = m.headers[h];
                std::string one;
                if (spec.fixed) {
                    JsonObject fixed;
                    fixed.str(spec.name.c_str(), spec.value);
                    one = fixed.done();
                } else {
                    one = quoted(spec.name);
                }
                headers += (h ? "," : "") + one;
            }
            o.raw("headers", headers + "]");
        }
        o.str("partition-strategy", m.uniform ? "uniform" : "key-based");
        o.str("acknowledge", m.acknowledgeOnKafka ? "kafka" : "routed");
        toText += (i ? "," : "") + o.done();
    }
    toText += "]";

    std::string fromText = "[";
    for (size_t i = 0; i < fromKafka.size(); i++) {
        const KafkaToMqttConfig& m = fromKafka[i];
        JsonObject o;
        o.str("id", m.id);
        if (!m.cluster.empty()) o.str("cluster", m.cluster);
        if (!m.kafkaTopicPattern.empty()) o.str("kafka-topic-pattern", m.kafkaTopicPattern);
        else o.raw("kafka-topics", list(m.kafkaTopics));
        o.raw("mqtt-topic", list(m.mqttTopics));
        o.raw("from-headers", m.fromHeaders ? "true" : "false");
        o.raw("qos", std::to_string(m.qos));
        o.raw("retain", m.retain ? "true" : "false");
        o.str("consumer-group", m.group);
        o.raw("max-age", std::to_string(m.maxAgeSeconds));
        o.raw("stall-after", std::to_string(m.stallAfterSeconds));
        o.raw("shared-group", m.sharedGroup ? "true" : "false");
        o.str("when-full", m.waitWhenFull ? "wait" : "drop");
        JsonObject properties;
        if (!m.contentType.empty()) properties.str("content-type", m.contentType);
        if (!m.responseTopic.empty()) properties.str("response-topic", m.responseTopic);
        if (m.hasPayloadFormat) properties.raw("payload-format-indicator", std::to_string(m.payloadFormat));
        if (m.hasMessageExpiry) properties.raw("message-expiry-interval", std::to_string(m.messageExpiry));
        if (!m.userProperties.empty()) {
            std::string user = "[";
            for (size_t u = 0; u < m.userProperties.size(); u++) {
                JsonObject pair;
                pair.str(m.userProperties[u].first.c_str(), m.userProperties[u].second);
                user += (u ? "," : "") + pair.done();
            }
            properties.raw("user-properties", user + "]");
        }
        if (properties.text.size() > 1) o.raw("properties", properties.done());
        fromText += (i ? "," : "") + o.done();
    }
    fromText += "]";

    JsonObject kafka;
    kafka.raw("clusters", clusterText);
    kafka.raw("mqtt-to-kafka", toText);
    kafka.raw("kafka-to-mqtt", fromText);
    JsonObject top;
    top.raw("kafka", kafka.done());
    return top.done() + "\n";
}

bool loadKafkaSection(const std::string& text, ServerConfig& out, std::string& error) {
    ConfigSource source;
    source.name = "kafka";
    source.env = &noEnvironment;
    std::vector<ConfigProblem> problems;
    ServerConfig loaded;
    const bool ok = loadServerConfig(text, source, loaded, problems);
    error.clear();
    for (const ConfigProblem& p : problems) {
        if (p.warning) continue;
        if (!error.empty()) error += "\n";
        error += (p.path.empty() ? std::string() : p.path + ": ") + p.message;
    }
    if (!ok) return false;
    out.clusters = loaded.clusters;
    out.toKafka = loaded.toKafka;
    out.fromKafka = loaded.fromKafka;
    return true;
}

bool memoryBudget(const std::string& text, unsigned long long detected, unsigned long long& out, std::string& error) {
    out = detected;
    if (text.empty()) return true;
    size_t at = 0;
    while (at < text.size() && (std::isdigit((unsigned char)text[at]) || text[at] == '.')) at++;
    if (at == 0) {
        error = "\"" + text + "\": bytes (512MB, 2GB) or a percent (25%) of the memory detected";
        return false;
    }
    const double number = std::strtod(text.substr(0, at).c_str(), nullptr);
    std::string unit = text.substr(at);
    for (char& c : unit) c = (char)std::toupper((unsigned char)c);
    if (!unit.empty() && unit[0] == ' ') unit.erase(0, 1);
    double bytes = 0;
    if (unit == "%") {
        if (number <= 0 || number > 100) {
            error = "\"" + text + "\": a percent from 1 to 100";
            return false;
        }
        bytes = (double)detected * number / 100.0;
    } else if (unit.empty() || unit == "B") {
        bytes = number;
    } else if (unit == "K" || unit == "KB" || unit == "KIB") {
        bytes = number * 1024.0;
    } else if (unit == "M" || unit == "MB" || unit == "MIB") {
        bytes = number * 1048576.0;
    } else if (unit == "G" || unit == "GB" || unit == "GIB") {
        bytes = number * 1073741824.0;
    } else if (unit == "T" || unit == "TB" || unit == "TIB") {
        bytes = number * 1099511627776.0;
    } else {
        error = "\"" + text + "\": bytes (512MB, 2GB) or a percent (25%) of the memory detected";
        return false;
    }
    if (bytes < 64.0 * 1048576.0) {
        error = "\"" + text + "\": at least 64MB";
        return false;
    }
    out = (unsigned long long)bytes;
    return true;
}
