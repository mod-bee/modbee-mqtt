// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

// THE SERVER (`modbee-mqtt serve`'s engine), END TO END: one broker per core
// behind one port, messages crossing shards, a client id taken over from
// another shard, and what `sessions: store: file` and `retained: store: file`
// keep across a restart; and an admin login set beside the running server,
// as `modbee-mqtt admin` sets it. Real TCP on loopback, files in the system's
// temporary directory.

#include "TestClient.h"

#include "ShardedBroker.h"
#include "SessionKeeper.h"
#include "RetainedKeeper.h"
#include "AuthGate.h"
#include "AuthHash.h"
#include "transport/MqttIdentity.h"
#include "transport/MqttTlsTransport.h"

#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using check::Client;
using check::Fleet;
using check::equal;
using check::ok;
using check::section;

namespace {

namespace fs = std::filesystem;

// A directory of its own under the system's temporary one, gone afterwards.
struct TempDir {
    fs::path path;
    explicit TempDir(const char* name) {
        path = fs::temp_directory_path() /
               ("modbee-server-tests-" + std::string(name) + "-" +
                std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        fs::create_directories(path);
    }
    ~TempDir() {
        std::error_code ignored;
        fs::remove_all(path, ignored);
    }
};

// A server: shards on threads of their own, extensions as `modbee-mqtt serve` adds them.
struct Server {
    ShardedBroker broker;
    ShardExtensionChain chain;
    std::unique_ptr<SessionKeeper> sessions;
    std::unique_ptr<RetainedKeeper> retained;
    bool started = false;

    Server(size_t shards, const fs::path* keepIn = nullptr, uint16_t port = 0) {
        ShardedBrokerConfig c;
        c.address = "127.0.0.1";
        c.port = port;
        c.shards = shards;
        c.broker.maxConnections = 256;
        c.broker.maxSessions = 512;
        if (keepIn) {
            SessionKeeperConfig k;
            k.directory = (*keepIn / "sessions").string();
            fs::create_directories(k.directory);
            sessions.reset(new SessionKeeper(k));
            retained.reset(new RetainedKeeper(makeRetainedFile((*keepIn / "retained.db").string())));
            chain.add(retained.get());
            chain.add(sessions.get());
            c.extension = &chain;
        }
        started = broker.start(c);
    }
    ~Server() { broker.stop(); }
    uint16_t port() const { return broker.port(); }
};

void acrossShards() {
    section("one port, four shards: every client reaches every other");
    Server server(4);
    ok(server.started, "a server with four shards starts");
    equal<size_t>("  four shards", server.broker.shardCount(), 4u);
    Fleet fleet(server.port());
    std::vector<Client*> clients;
    for (int n = 0; n < 24; n++) {
        Client& c = fleet.make("unit-" + std::to_string(n));
        c.subscribe("units/" + std::to_string(n) + "/cmd", MQ_QOS_1);
        clients.push_back(&c);
    }
    bool all = true;
    for (Client* c : clients) all = fleet.connected(*c) && all;
    ok(all, "24 clients connect");
    ok(fleet.until([&] {
           for (Client* c : clients) if (c->subscribed < 1) return false;
           return true;
       }),
       "  each subscribes to its own topic");
    // The counters are a snapshot the shards refresh as they go.
    size_t busy = 0;
    fleet.until([&] {
        busy = 0;
        for (size_t n : server.broker.status().connectionsPerShard) busy += n > 0 ? 1 : 0;
        return busy >= 2;
    }, 3000);
    ok(busy >= 2, "  spread over " + std::to_string(busy) + " shards");
    Client& pub = fleet.make("controller");
    fleet.connected(pub);
    for (int n = 0; n < 24; n++) pub.publish("units/" + std::to_string(n) + "/cmd", "go-" + std::to_string(n), MQ_QOS_1);
    ok(fleet.until([&] {
           for (Client* c : clients) if (c->got.empty()) return false;
           return true;
       }),
       "a message to each, from one publisher, reaches every one whatever its shard");
    bool right = true;
    for (int n = 0; n < 24; n++) right = right && clients[n]->got.size() == 1 && clients[n]->got[0].payload == "go-" + std::to_string(n);
    ok(right, "  each its own, once");
    ok(fleet.until([&] { return pub.completed >= 24; }), "  and every PUBACK came back");
}

void takeover() {
    section("a client id that connects again takes the session over, from any shard");
    Server server(4);
    Fleet fleet(server.port());
    Client& first = fleet.make("same-id");
    fleet.connected(first);
    Client& second = fleet.make("same-id");
    ok(fleet.connected(second), "the second connection with the id is accepted");
    ok(fleet.until([&] { return !first.mqtt.isConnected(); }), "  the first is disconnected");
    equal<int>("  told 0x8E Session taken over", first.mqtt.status().lastReasonCode, 0x8E);
}

void keptAcrossRestart() {
    section("sessions: store: file and retained: store: file - a restart loses neither");
    TempDir dir("restart");
    uint16_t port = 0;
    {
        Server server(2, &dir.path);
        ok(server.started, "a server keeping sessions and retained messages in files starts");
        port = server.port();
        Fleet fleet(port);
        Client& unit = fleet.make("field-unit");
        unit.persistent(3600);
        unit.subscribe("cmd/field-unit/#", MQ_QOS_1);
        ok(fleet.connected(unit) && fleet.until([&] { return unit.subscribed >= 1; }), "a device with a session subscribes");
        unit.mqtt.disconnect();
        fleet.until([&] { return !unit.mqtt.isConnected(); });
        Client& pub = fleet.make("controller");
        fleet.connected(pub);
        pub.series("cmd/field-unit/set", "while-away", MQ_QOS_1);
        pub.publish("plant/state", "running", MQ_QOS_1, true);
        ok(fleet.until([&] { return pub.completed + pub.failed >= 2; }), "a command queued for it, and a retained state, both answered");
        equal<int>("  the command taken (queued for the session)", pub.completed, 1);
        // Nobody subscribes to plant/state: 0x10, and it is kept all the same.
        ok(pub.failed == 1 && pub.lastFailure == MqttResult::NoMatchingSubscribers,
           "  the retained state answered 0x10 No matching subscribers, and kept");
        pub.mqtt.disconnect();
        fleet.until([&] { return !pub.mqtt.isConnected(); });
    }
    {
        Server server(2, &dir.path, port);
        ok(server.started, "restarted on the same files");
        Fleet fleet(server.port());
        Client& unit = fleet.make("field-unit");
        unit.persistent(3600);
        ok(fleet.connected(unit), "the device comes back");
        ok(fleet.until([&] { return !unit.got.empty(); }) && unit.got[0].payload == "while-away",
           "  and is sent the command it missed, with no SUBSCRIBE of its own");
        Client& viewer = fleet.make("viewer");
        viewer.subscribe("plant/#", MQ_QOS_1);
        fleet.connected(viewer);
        ok(fleet.until([&] { return !viewer.got.empty(); }) && viewer.got[0].payload == "running" &&
               viewer.got[0].retain,
           "the retained state is still there");
    }
}

// `modbee-mqtt admin`: the login database written by ANOTHER program while the
// server runs - how the first admin is made, and a lost password replaced.
void adminSetBeside() {
    section("an admin set beside the running server (modbee-mqtt admin)");
    TempDir dir("admin");
    const std::string database = (dir.path / "auth.db").string();
    AuthGateConfig g;
    g.database = database;
    g.backupEveryHours = 0;
    AuthGate gate(g);
    ShardExtensionChain chain;
    chain.add(&gate);
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.extension = &chain;
    ShardedBroker broker;
    ok(broker.start(c), "a server with a login database and no admin");
    Fleet fleet(broker.port());
    Client& early = fleet.make("ops-1");
    early.login("admin", "first");
    ok(!fleet.connected(early, 1500), "  nobody logs in as admin");

    // What `modbee-mqtt admin` does: its own connection to the file.
    const auto setAdmin = [&](const std::string& password) {
        AuthStore other;
        std::string why;
        if (!other.open(database, 0, why)) return false;
        AuthUser u;
        other.findUser("admin", u);
        u.username = "admin";
        u.hash = auth::hashChosen(password);
        u.generated = false;
        u.admin = true;
        u.enabled = true;
        return other.putUser(u, true) == AuthResult::Ok;
    };
    const uint64_t before = gate.store().generation();
    ok(setAdmin("first"), "another program adds the admin to the database");
    Client& admin = fleet.make("ops-2");
    admin.login("admin", "first");
    ok(fleet.connected(admin), "  it logs in at once");
    ok(fleet.until([&] { return gate.store().generation() != before; }, 3000),
       "  and the server noticed the outside write, dropping what it had cached");
    ok(setAdmin("second"), "a new password, the same way");
    Client& old = fleet.make("ops-3");
    old.login("admin", "first");
    ok(!fleet.connected(old, 1500), "  the old one no longer works");
    Client& fresh = fleet.make("ops-4");
    fresh.login("admin", "second");
    ok(fleet.connected(fresh), "  the new one does");
    broker.stop();
}

// --- Named listeners ---------------------------------------------------------

#if MQTT_TLS_SOCKETS
// A client of a TLS listener, trusting the server by its key and presenting
// `own` when given. Connected, or given up on.
struct TlsClient {
    MqttTlsTransport tls;
    MqttClient mqtt;
    bool connect(uint16_t port, const std::string& id, const MqttIdentity& server, const MqttIdentity* own,
                 const fs::path& dir) {
        tls.configure("127.0.0.1", port);
        tls.setPinnedKeyFingerprint(server.fingerprint().c_str());
        if (own != nullptr) {
            const std::string crt = (dir / (id + ".crt")).string(), key = (dir / (id + ".key")).string();
            own->saveFiles(crt.c_str(), key.c_str());
            tls.setClientCertificate(crt.c_str(), key.c_str());
        }
        MqttConnectionConfig c;
        c.host = "127.0.0.1";
        c.port = port;
        c.clientId = id;
        c.keepAlive = 30;
        MqttClientConfig behaviour;
        behaviour.autoReconnect = false;
        mqtt.begin(tls, c, behaviour);
        mqtt.connect();
        check::until([&] { return mqtt.isConnected() || mqtt.state() == MqttState::Idle; }, [&] { mqtt.poll(); },
                     4000);
        return mqtt.isConnected();
    }
};

std::string onShard(const std::string& stem, uint32_t shard, size_t shards) {
    for (int n = 0;; n++) {
        const std::string id = stem + "-" + std::to_string(n);
        if (ShardedBroker::ownerOf((const uint8_t*)id.data(), id.size(), shards) == shard) return id;
    }
}

ShardedNamedListener gatewayListener(const MqttIdentity& server, const MqttIdentity& clientCa, size_t max) {
    ShardedNamedListener named;
    named.name = "gateway";
    named.port = 0;
    named.tls.certificatePem = server.certificatePem();
    named.tls.keyPem = server.privateKeyPem();
    named.tls.clientCaPem = clientCa.certificatePem();
    named.tls.clientCertificateOptional = false;
    named.maxConnections = max;
    return named;
}

// The named listener's own cap and its own room: full while the server's
// connections and sessions are, and the other way round.
void namedListenerCaps() {
    section("a named listener: its own cap, apart from the server's full connections and sessions");
    TempDir dir("named-caps");
    MqttIdentity server, gateway;
    server.setCommonName("localhost");
    ok(server.generate(2) && gateway.generate(2), "a server certificate and a gateway's");
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.broker.maxConnections = 1;      // a shard: two devices fill the server, and its sessions
    c.broker.maxSessions = 1;
    c.listenerRoom = 8;
    c.broker.listenerRoom = ShardedBroker::perShard(8, 2);
    c.named.push_back(gatewayListener(server, gateway, 2));
    ok(broker.start(c), "two shards of one connection each, and a named listener of 2");
    const std::vector<ShardedNamedListenerInfo> named = broker.namedListeners();
    if (!ok(named.size() == 1 && named[0].port != 0, "  it runs, on a port of its own")) return broker.stop();

    Fleet devices(broker.port());
    Client& d0 = devices.make(onShard("dev", 0, 2));
    Client& d1 = devices.make(onShard("dev", 1, 2));
    ok(devices.connected(d0) && devices.connected(d1), "two devices fill the server");
    Client& d2 = devices.make(onShard("dev-late", 0, 2));
    ok(!devices.connected(d2, 1500), "  a third is refused");

    std::vector<std::unique_ptr<TlsClient>> gateways;
    for (int n = 0; n < 2; n++) {
        gateways.emplace_back(new TlsClient());
        ok(gateways.back()->connect(named[0].port, onShard("gw" + std::to_string(n), 0, 2), server, &gateway, dir.path),
           "a gateway connects while the server is full");
    }
    TlsClient third;
    ok(!third.connect(named[0].port, "gw-third", server, &gateway, dir.path) &&
           third.mqtt.status().connectReasonCode == 0x89,
       "  a third gateway: 0x89 - the listener's own cap");
    equal<size_t>("  it counts 2", broker.namedListeners()[0].connections, 2u);

    d0.mqtt.disconnect();
    devices.until([] { return false; }, 150);
    Client& d3 = devices.make(onShard("dev-again", 0, 2));
    ok(devices.connected(d3), "the listener full: a device gets the room one left");
    for (std::unique_ptr<TlsClient>& g : gateways) g->mqtt.disconnect();
    check::until([] { return false; }, [&] { for (auto& g : gateways) g->mqtt.poll(); }, 150);
    broker.stop();
}

// Its own client CA, live: turned on, moved and turned off.
void namedListenerLive() {
    section("a named listener: required certificates from its own CA; on, moved and off, live");
    TempDir dir("named-live");
    MqttIdentity server, devicesCa, gatewaysCa;
    server.setCommonName("localhost");
    ok(server.generate(2) && devicesCa.generate(2) && gatewaysCa.generate(2), "three certificates");
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.broker.maxConnections = 32;
    c.broker.maxSessions = 64;
    c.tls.enabled = true;
    c.tls.port = 0;
    c.tls.certificatePem = server.certificatePem();
    c.tls.keyPem = server.privateKeyPem();
    c.tls.clientCaPem = devicesCa.certificatePem();
    c.listenerRoom = 8;
    c.broker.listenerRoom = ShardedBroker::perShard(8, 2);
    ok(broker.start(c), "plain and TLS - its CA the devices' - and no named listener");
    std::string error;
    ShardedBroker::ListenerChange on;
    on.setNamed = true;
    on.named.push_back(gatewayListener(server, gatewaysCa, 4));
    ok(broker.changeListeners(on, error) && broker.namedListeners().size() == 1, "a named listener turned on");
    if (broker.namedListeners().empty()) return broker.stop();
    const uint16_t first = broker.namedListeners()[0].port;

    TlsClient good, none, wrong, device;
    ok(good.connect(first, "gw-good", server, &gatewaysCa, dir.path), "a certificate from its CA: connected");
    ok(!none.connect(first, "gw-none", server, nullptr, dir.path), "none: refused at the handshake");
    ok(!wrong.connect(first, "gw-wrong", server, &devicesCa, dir.path),
       "one from the TLS listener's CA: refused at the handshake");
    ok(device.connect(broker.tlsPort(), "device-tls", server, &devicesCa, dir.path),
       "  which the TLS listener still takes");

    ok(broker.changeListeners(on, error) && broker.namedListeners()[0].port != first,
       "moved (port 0: another), its material given again");
    check::until([] { return false; }, [&] { good.mqtt.poll(); }, 150);
    ok(good.mqtt.isConnected(), "  its gateway stays");
    TlsClient moved;
    ok(moved.connect(broker.namedListeners()[0].port, "gw-moved", server, &gatewaysCa, dir.path),
       "  a new one connects on the new port");

    ShardedBroker::ListenerChange clash;
    clash.setNamed = true;
    clash.named.push_back(gatewayListener(server, gatewaysCa, 4));
    clash.named[0].port = broker.tlsPort();
    ok(!broker.changeListeners(clash, error), "on the TLS listener's port: refused");
    clash.named[0].port = 0;
    clash.named[0].maxConnections = 9;
    ok(!broker.changeListeners(clash, error) && error.find("room") != std::string::npos,
       "more than the room kept at the start: refused");

    ShardedBroker::ListenerChange off;
    off.setNamed = true;
    ok(broker.changeListeners(off, error) && broker.namedListeners().empty(), "turned off");
    ok(check::until([&] { return !good.mqtt.isConnected() && !moved.mqtt.isConnected(); },
                    [&] { good.mqtt.poll(); moved.mqtt.poll(); }) &&
           good.mqtt.status().lastReasonCode == 0x98,
       "  its gateways are closed, 0x98");
    ok(device.mqtt.isConnected() || (device.mqtt.poll(), device.mqtt.isConnected()), "  the TLS device is not");
    device.mqtt.disconnect();
    check::until([] { return false; }, [&] { device.mqtt.poll(); }, 100);
    broker.stop();
}
#endif

} // namespace

int main() {
    acrossShards();
    takeover();
    keptAcrossRestart();
    adminSetBeside();
#if MQTT_TLS_SOCKETS
    namedListenerCaps();
    namedListenerLive();
#endif
    return check::report("server_tests");
}
