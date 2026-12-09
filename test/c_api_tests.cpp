// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

// THE C INTERFACE (c/modbee_mqtt_c.h), as another language would use it:
// the shared library, driven only through its C calls, against a broker in
// this process. Connect, subscribe, publish at QoS 0 and 1, the callbacks, a
// broker that goes and comes back, TLS with a CA and with a pin.

#include "TestClient.h"

#include "modbee_mqtt_c.h"

#include "sparkplug/MqttSparkplugPayload.h"
#include "transport/MqttIdentity.h"
#include "transport/MqttTlsListener.h"

#include <map>
#include <memory>
#include <string>
#include <vector>

using check::equal;
using check::ok;
using check::same;
using check::section;

namespace {

struct Broker {
    MqttBrokerConfig config;
    MqttTcpListener tcp;
#if MQTT_TLS_SOCKETS
    MqttTlsListener tls;
#endif
    MqttBroker broker;
    bool started = false;

    explicit Broker(uint16_t port = 0, const MqttIdentity* identity = nullptr) {
        config.maxConnections = 16;
        config.maxSessions = 32;
#if MQTT_TLS_SOCKETS
        if (identity) {
            tls.configure("127.0.0.1", port, config.maxConnections);
            tls.useCertificate(identity->certificatePem().c_str(), identity->privateKeyPem().c_str());
            started = tls.begin();
            broker.begin(config);
            broker.addListener(tls);
            return;
        }
#else
        (void)identity;
#endif
        tcp.configure("127.0.0.1", port, config.maxConnections);
        started = tcp.begin();
        broker.begin(config);
        broker.addListener(tcp);
    }
    ~Broker() { broker.end(); }
    uint16_t port() const {
#if MQTT_TLS_SOCKETS
        if (tls.boundPort()) return tls.boundPort();
#endif
        return tcp.boundPort();
    }
};

// What the callbacks were told.
struct Seen {
    std::vector<std::string> messages;           // "topic=payload@qos"
    std::vector<std::pair<uint32_t, int>> published;
    int ups = 0, downs = 0, lastDownResult = 0;
    std::vector<std::pair<std::string, int>> subscribed;
};

void onMessage(void* user, const char* topic, const uint8_t* payload, size_t length, int qos, int) {
    static_cast<Seen*>(user)->messages.push_back(std::string(topic) + "=" + std::string((const char*)payload, length) +
                                                 "@" + std::to_string(qos));
}
void onPublished(void* user, uint32_t id, int result) { static_cast<Seen*>(user)->published.emplace_back(id, result); }
void onConnection(void* user, int up, int result, int, const char*) {
    Seen& s = *static_cast<Seen*>(user);
    if (up) {
        s.ups++;
    } else {
        s.downs++;
        s.lastDownResult = result;
    }
}
void onSubscribed(void* user, const char* filter, int result) {
    static_cast<Seen*>(user)->subscribed.emplace_back(filter, result);
}

modbee_mqtt_callbacks_t callbacksFor(Seen& seen) {
    modbee_mqtt_callbacks_t c = {};
    c.size = sizeof c;
    c.user = &seen;
    c.on_message = &onMessage;
    c.on_published = &onPublished;
    c.on_connection = &onConnection;
    c.on_subscribed = &onSubscribed;
    return c;
}

bool until(const std::function<bool()>& done, Broker* broker, modbee_mqtt_t* h, int ms = 5000) {
    return check::until(done, [&] {
        if (broker) broker->broker.poll();
        modbee_mqtt_poll(h, 0);
    }, ms);
}

void refusedSettings() {
    section("settings that cannot work are refused at create");
    int error = 0;
    ok(modbee_mqtt_create(nullptr, nullptr, &error) == nullptr && error == MODBEE_MQTT_E_INVALID_ARGUMENT,
       "no options: no handle, invalid argument");
    modbee_mqtt_options_t o = {};
    o.size = sizeof o;
    ok(modbee_mqtt_create(&o, nullptr, &error) == nullptr && error == MODBEE_MQTT_E_INVALID_ARGUMENT, "no host");
    o.host = "127.0.0.1";
    modbee_mqtt_t* h = modbee_mqtt_create(&o, nullptr, &error);
    ok(h != nullptr && error == MODBEE_MQTT_OK, "a host is enough");
    equal("publishing before connect: not started", modbee_mqtt_publish(h, "a", nullptr, 0, 0, 0, nullptr),
          (int)MODBEE_MQTT_E_NOT_STARTED);
    same("results have names", modbee_mqtt_result_text(MODBEE_MQTT_E_QUEUE_FULL), "queue full");
    ok(modbee_mqtt_version()[0] != 0, std::string("a version: ") + modbee_mqtt_version());
    modbee_mqtt_destroy(h);
    modbee_mqtt_destroy(nullptr);
    ok(true, "destroy takes NULL");
}

void publishAndSubscribe() {
    section("connect, subscribe, publish at QoS 0 and 1: every callback");
    std::unique_ptr<Broker> broker(new Broker());
    ok(broker->started, "a broker on loopback");
    const uint16_t port = broker->port();
    Seen seen;
    const modbee_mqtt_callbacks_t callbacks = callbacksFor(seen);
    modbee_mqtt_options_t o = {};
    o.size = sizeof o;
    o.host = "127.0.0.1";
    o.port = port;
    o.client_id = "c-api";
    o.keepalive_s = 30;
    modbee_mqtt_t* h = modbee_mqtt_create(&o, &callbacks, nullptr);
    equal("connect", modbee_mqtt_connect(h), (int)MODBEE_MQTT_OK);
    ok(until([&] { return seen.ups == 1; }, broker.get(), h), "on_connection: up");
    equal("is_connected", modbee_mqtt_is_connected(h), 1);
    equal("subscribe", modbee_mqtt_subscribe(h, "c/#", 1), (int)MODBEE_MQTT_OK);
    ok(until([&] { return !seen.subscribed.empty(); }, broker.get(), h) && seen.subscribed[0].first == "c/#" &&
           seen.subscribed[0].second == MODBEE_MQTT_OK,
       "on_subscribed: granted");
    uint32_t id0 = 0, id1 = 0;
    const uint8_t zero[] = {'z', 'e', 'r', 'o'}, one[] = {'o', 'n', 'e'};
    equal("publish QoS 0", modbee_mqtt_publish(h, "c/a", zero, sizeof zero, 0, 0, &id0), (int)MODBEE_MQTT_OK);
    equal("publish QoS 1", modbee_mqtt_publish(h, "c/b", one, sizeof one, 1, 0, &id1), (int)MODBEE_MQTT_OK);
    ok(id0 != 0 && id1 != 0 && id0 != id1, "each publish has its own id");
    ok(until([&] { return seen.messages.size() >= 2; }, broker.get(), h), "on_message: both came back");
    ok(seen.messages.size() >= 2 && seen.messages[0] == "c/a=zero@0" && seen.messages[1] == "c/b=one@1",
       "  topic, payload and QoS as sent");
    ok(until([&] {
           for (const auto& p : seen.published) {
               if (p.first == id1) return true;
           }
           return false;
       }, broker.get(), h),
       "on_published: the QoS 1 acknowledged");
    bool acked = false;
    for (const auto& p : seen.published) acked = acked || (p.first == id1 && p.second == MODBEE_MQTT_OK);
    ok(acked, "  with result 0");
    equal("bad QoS refused", modbee_mqtt_publish(h, "c/x", one, 1, 3, 0, nullptr), (int)MODBEE_MQTT_E_INVALID_ARGUMENT);

    // A poll with nothing to do waits, up to its timeout.
    const auto began = std::chrono::steady_clock::now();
    modbee_mqtt_poll(h, 200);
    const long long waited = (long long)std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - began).count();
    ok(waited >= 150 && waited < 1500, "poll(200) with nothing to do waits about 200 ms (" + std::to_string(waited) + ")");

    section("the broker goes and comes back: down with a reason, up again, subscribed again");
    broker.reset();
    ok(until([&] { return seen.downs >= 1; }, nullptr, h), "on_connection: down");
    ok(seen.lastDownResult < 0, std::string("  with a reason: ") + modbee_mqtt_result_text(seen.lastDownResult));
    broker.reset(new Broker(port));
    ok(broker->started, "the broker back on its port");
    ok(until([&] { return seen.ups == 2; }, broker.get(), h, 15000), "on_connection: up again, by itself");
    const size_t before = seen.messages.size();
    modbee_mqtt_publish(h, "c/again", one, sizeof one, 1, 0, nullptr);
    ok(until([&] { return seen.messages.size() > before; }, broker.get(), h), "  subscribed again by itself: messages flow");

    section("disconnect says goodbye and stays down");
    const int downs = seen.downs;
    equal("disconnect", modbee_mqtt_disconnect(h), (int)MODBEE_MQTT_OK);
    ok(until([&] { return seen.downs > downs; }, broker.get(), h), "on_connection: down");
    check::until([] { return false; }, [&] { broker->broker.poll(); modbee_mqtt_poll(h, 0); }, 1500);
    equal("  and not up again", modbee_mqtt_is_connected(h), 0);

    // Destroyed with a publish outstanding: no callback after, nothing left behind.
    modbee_mqtt_connect(h);
    modbee_mqtt_publish(h, "c/late", one, sizeof one, 1, 0, nullptr);
    const size_t published = seen.published.size();
    modbee_mqtt_destroy(h);
    equal("destroyed with a publish outstanding: no callback after", seen.published.size(), published);
}

#if MQTT_TLS_SOCKETS
void tls() {
    section("TLS: the broker's CA, a pin, and a wrong pin");
    MqttIdentity identity;
    identity.setCommonName("127.0.0.1");
    identity.setSubjectAltNames("IP:127.0.0.1,DNS:localhost");
    ok(identity.generate(30), "a self-signed broker identity");
    Broker broker(0, &identity);
    ok(broker.started, "a TLS broker on loopback");
    const std::string pem = identity.certificatePem();

    auto attempt = [&](const char* what, const char* caPem, const char* pin, bool expectUp) {
        Seen seen;
        const modbee_mqtt_callbacks_t callbacks = callbacksFor(seen);
        modbee_mqtt_options_t o = {};
        o.size = sizeof o;
        o.host = "127.0.0.1";
        o.port = broker.port();
        o.tls = 1;
        o.ca_pem = caPem;
        o.pin = pin;
        o.client_id = "c-api-tls";
        int error = 0;
        modbee_mqtt_t* h = modbee_mqtt_create(&o, &callbacks, &error);
        ok(h != nullptr, std::string(what) + ": a handle");
        if (!h) return;
        modbee_mqtt_connect(h);
        const bool up = until([&] { return seen.ups > 0 || seen.downs > 0; }, &broker, h, 8000) && seen.ups > 0;
        ok(up == expectUp, std::string(what) + (expectUp ? ": up" : ": refused, not up"));
        if (up) ok(std::string(modbee_mqtt_peer_fingerprint(h)) == identity.fingerprint(),
                   "  the broker's key fingerprint, as pin takes it");
        modbee_mqtt_destroy(h);
    };
    attempt("the broker's certificate as the CA", pem.c_str(), nullptr, true);
    attempt("its key pinned", nullptr, identity.fingerprint().c_str(), true);
    attempt("another key pinned", nullptr, "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff", false);
}
#endif

// What a Sparkplug message said, by metric name.
// Data carries aliases only: their names are the birth's (gAliases).
struct Decoded {
    bool ok = false;
    std::map<std::string, MqttSparkplugValue> metrics;
};
std::map<uint64_t, std::string> gAliases;

Decoded decode(const std::string& bytes) {
    Decoded d;
    MqttSparkplugPayload payload;
    d.ok = mq_sparkplugDecode((const uint8_t*)bytes.data(), bytes.size(), payload) == MqttSparkplugError::None;
    for (size_t i = 0; d.ok && i < payload.metricCount; i++) {
        const MqttSparkplugMetric& m = payload.metrics[i];
        if (m.name && m.hasAlias) gAliases[m.alias] = m.name;
        const std::string name = m.name ? m.name : m.hasAlias && gAliases.count(m.alias) ? gAliases[m.alias] : "";
        if (!name.empty()) d.metrics[name] = m.value;
    }
    return d;
}

// The last message the host saw on a topic, or nullptr.
const check::Got* lastOn(const check::Client& host, const std::string& topic) {
    for (size_t i = host.got.size(); i-- > 0;) {
        if (host.got[i].topic == topic) return &host.got[i];
    }
    return nullptr;
}

struct Commands {
    std::vector<std::string> told;               // "device/name=value refused why"
    int64_t lastInt = 0;
};

void onCommand(void* user, const char* device, const char* name, const modbee_sp_value_t* value, int refused,
               const char* why) {
    Commands& c = *static_cast<Commands*>(user);
    c.lastInt = value->as.i;
    c.told.push_back(std::string(device) + "/" + name + "=" + std::to_string(value->as.i) + (refused ? " refused " : " ") +
                     why);
}

void sparkplugNode() {
    section("a Sparkplug B edge node: births, data, a host's write, its death");
    Broker broker;
    check::Client host("host", broker.port());
    host.subscribe("spBv1.0/G/#", 0);
    host.start();

    modbee_mqtt_options_t c = {};
    c.size = sizeof c;
    c.host = "127.0.0.1";
    c.port = broker.port();
    c.keepalive_s = 30;
    modbee_sp_node_options_t o = {};
    o.size = sizeof o;
    o.connection = &c;
    o.group_id = "G";
    o.edge_node_id = "phone";
    Commands commands;
    modbee_sp_node_callbacks_t callbacks = {};
    callbacks.size = sizeof callbacks;
    callbacks.user = &commands;
    callbacks.on_command = &onCommand;
    int error = 0;
    modbee_sp_node_t* n = modbee_sp_node_create(&o, &callbacks, &error);
    ok(n != nullptr && error == MODBEE_MQTT_OK, "a node");
    if (!n) return;
    const int battery = modbee_sp_node_declare(n, nullptr, "Battery", MODBEE_SP_DOUBLE, 0);
    const int setpoint = modbee_sp_node_declare(n, "", "Setpoint", MODBEE_SP_INT32, 1);
    equal("a device", modbee_sp_node_add_device(n, "sms"), (int)MODBEE_MQTT_OK);
    equal("  online", modbee_sp_node_device_online(n, "sms"), (int)MODBEE_MQTT_OK);
    const int sent = modbee_sp_node_declare(n, "sms", "Sent", MODBEE_SP_UINT32, 0);
    ok(battery >= 0 && setpoint >= 0 && sent >= 0, "metrics declared, each an index");
    equal("index_of finds one", modbee_sp_node_index_of(n, "sms", "Sent"), sent);
    ok(modbee_sp_node_declare(n, nullptr, "Battery", MODBEE_SP_DOUBLE, 0) < 0, "a name declared twice is refused");
    modbee_sp_node_set_double(n, battery, 87.5);
    modbee_sp_node_set_int(n, setpoint, 10);
    modbee_sp_node_set_uint(n, sent, 3);
    equal("a string to a number is refused", modbee_sp_node_set_string(n, battery, "x"),
          (int)MODBEE_MQTT_E_INVALID_ARGUMENT);
    auto serve = [&](const std::function<bool()>& done, int ms = 5000) {
        return check::until(done, [&] {
            broker.broker.poll();
            host.mqtt.poll();
            modbee_sp_node_poll(n, 0);
        }, ms);
    };
    ok(serve([&] { return host.subscribed > 0; }), "a host watching the group");
    equal("connect", modbee_sp_node_connect(n), (int)MODBEE_MQTT_OK);
    ok(serve([&] { return lastOn(host, "spBv1.0/G/DBIRTH/phone/sms") != nullptr; }), "NBIRTH and DBIRTH reach a host");

    equal("born", modbee_sp_node_is_born(n), 1);
    const check::Got* nb = lastOn(host, "spBv1.0/G/NBIRTH/phone");
    Decoded birth = decode(nb ? nb->payload : std::string());
    ok(birth.ok && birth.metrics.count("bdSeq") && birth.metrics.count("Battery") &&
           birth.metrics["Battery"].as.float64 == 87.5 && birth.metrics["Setpoint"].as.signedValue == 10,
       "  the NBIRTH: bdSeq, Battery 87.5, Setpoint 10");
    const check::Got* db = lastOn(host, "spBv1.0/G/DBIRTH/phone/sms");
    Decoded dbirth = decode(db ? db->payload : std::string());
    ok(dbirth.ok && dbirth.metrics.count("Sent") && dbirth.metrics["Sent"].as.unsignedValue == 3, "  the DBIRTH: Sent 3");

    modbee_sp_node_set_double(n, battery, 80.0);
    equal("publish", modbee_sp_node_publish(n), (int)MODBEE_MQTT_OK);
    ok(serve([&] { return lastOn(host, "spBv1.0/G/NDATA/phone") != nullptr; }), "NDATA for what changed");
    const check::Got* nd = lastOn(host, "spBv1.0/G/NDATA/phone");
    Decoded data = decode(nd ? nd->payload : std::string());
    ok(data.ok && data.metrics.count("Battery") && data.metrics["Battery"].as.float64 == 80.0 &&
           !data.metrics.count("Setpoint"),
       "  Battery 80, and nothing that did not change");

    // A host writes the writable metric, and then the read-only one.
    auto ncmd = [&](const char* name, const MqttSparkplugValue& value) {
        MqttSparkplugPayload p(4, 64);
        p.timestamp = 1;
        p.hasTimestamp = true;
        MqttSparkplugMetric m;
        m.name = name;
        m.value = value;
        p.addMetric(m);
        uint8_t bytes[256];
        MqttSparkplugError e = MqttSparkplugError::None;
        const size_t length = mq_sparkplugEncode(bytes, sizeof bytes, p, MqttSparkplugType::NCmd, e);
        host.publish("spBv1.0/G/NCMD/phone", std::string((const char*)bytes, length), 0);
    };
    ncmd("Setpoint", mq_spInt32(42));
    ok(serve([&] { return !commands.told.empty(); }), "on_command: the host's write");
    ok(!commands.told.empty() && commands.told[0] == "/Setpoint=42 ", "  the node's own, Setpoint, 42, taken");
    modbee_sp_node_publish(n);
    ok(serve([&] {
           for (const auto& g : host.got) {
               if (g.topic != "spBv1.0/G/NDATA/phone") continue;
               Decoded d = decode(g.payload);
               if (d.metrics.count("Setpoint") && d.metrics["Setpoint"].as.signedValue == 42) return true;
           }
           return false;
       }),
       "  applied: reported back as its value (commands_only off)");
    ncmd("Battery", mq_spDouble(1.0));
    ok(serve([&] { return commands.told.size() >= 2; }), "a write to a read-only metric");
    ok(commands.told.size() >= 2 && commands.told[1].find("refused") != std::string::npos,
       "  told, refused: " + (commands.told.size() >= 2 ? commands.told[1] : std::string()));

    equal("disconnect", modbee_sp_node_disconnect(n), (int)MODBEE_MQTT_OK);
    ok(serve([&] { return lastOn(host, "spBv1.0/G/NDEATH/phone") != nullptr; }), "NDEATH on a goodbye");
    modbee_sp_node_destroy(n);
}

}  // namespace

int main() {
    refusedSettings();
    publishAndSubscribe();
    sparkplugNode();
#if MQTT_TLS_SOCKETS
    tls();
#endif
    return check::report("c_api_tests");
}
