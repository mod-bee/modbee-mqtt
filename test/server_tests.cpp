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
#include "MemoryGuard.h"
#include "SessionKeeper.h"
#include "RetainedKeeper.h"
#include "AuthGate.h"
#include "AuthHash.h"
#include "transport/MqttIdentity.h"
#include "transport/MqttTlsTransport.h"

#include "ServerOs.h"
#include "transport/MqttSocketSupport.h"
#if defined(__linux__)
#include <dirent.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <thread>
#endif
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


// A client id whose session is shard `shard`'s.
static std::string ownedBy(const std::string& stem, uint32_t shard, size_t shards) {
    for (int n = 0;; n++) {
        const std::string id = stem + "-" + std::to_string(n);
        if (ShardedBroker::ownerOf((const uint8_t*)id.data(), id.size(), shards) == shard) return id;
    }
}

// THE SERVER'S CAP, NOT EACH SHARD'S: each shard takes its share and a
// quarter more, for an uneven spread, and only its own count was checked -
// two shards held 81,952 where 65,536 was asked. One count for the server
// now, held exactly; the one past it is told so (0x89), wherever it lands.
static void serverWideCap() {
    section("max-connections holds for the whole server, not each shard's share");
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.maxConnectionsTotal = 4;
    c.broker.maxConnections = ShardedBroker::perShard(4, 2);
    c.broker.maxSessions = 64;
    ok(broker.start(c), "two shards, four connections for the server");
    Fleet fleet(broker.port());
    size_t in = 0;
    std::vector<Client*> clients;
    for (int n = 0; n < 6; n++) {
        Client& one = fleet.make(ownedBy("cap-" + std::to_string(n), (uint32_t)(n % 2), 2));
        clients.push_back(&one);
        if (fleet.connected(one, 1500)) in++;
    }
    equal<size_t>("  four connect, three on one shard's share or not", in, 4u);
    bool refused = true;
    for (Client* one : clients) {
        if (!one->mqtt.isConnected()) refused = refused && one->mqtt.status().connectReasonCode == 0x89;
    }
    ok(refused, "  the others are told 0x89 Server busy, not left waiting");
    equal<size_t>("  the server counts four", broker.liveConnections(), 4u);
    clients[0]->mqtt.disconnect();
    fleet.until([&] { return broker.liveConnections() == 3; }, 3000);
    Client& late = fleet.make(ownedBy("cap-late", 1, 2));
    ok(fleet.connected(late, 3000), "one leaves: the next gets its place");
    broker.stop();
}

// FULL, AND EVERY ARRIVAL TOLD SO PROMPTLY. A full broker refused through
// one slot, and a connection in it that had not sent its CONNECT kept it for
// the whole connect timeout (10 s): every other arrival waited in the kernel's
// backlog with no answer, the server idle. Now several slots refuse, and one
// whose client is silent gives it up after the refusal's own short deadline.
static void refusalsNeverWaitBehindASilentOne() {
    section("full: connections that never send their CONNECT do not hold up the answer to the rest");
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 1;
    c.broker.maxConnections = 1;
    c.broker.maxSessions = 16;
    ok(broker.start(c), "one shard, one connection");
    Fleet fleet(broker.port());
    Client& in = fleet.make("in");
    ok(fleet.connected(in), "  the one connects");
    // Opened, and never a byte sent: a client slow to sign in, or a scanner.
    std::vector<std::unique_ptr<MqttTcpTransport>> silent;
    const auto openSilent = [&](size_t count) {
        for (size_t n = 0; n < count; n++) {
            silent.emplace_back(new MqttTcpTransport());
            silent.back()->configure("127.0.0.1", broker.port());
            silent.back()->begin();
        }
        return fleet.until([&] {
            for (auto& t : silent) if (!t->isConnected() && !t->peerClosed()) return false;
            return true;
        }, 3000);
    };
    ok(openSilent(3), "  three connections that send nothing");
    fleet.until([] { return false; }, 300);       // taken into refusing slots
    Client& late = fleet.make("late");
    late.start();
    const auto told = [&](Client& one, int ms) {
        return fleet.until([&] { return one.mqtt.status().connectReasonCode != 0; }, ms) &&
               one.mqtt.status().connectReasonCode == 0x89;
    };
    ok(told(late, 1500), "  the next is told 0x89 at once, not after the silent ones' connect timeout");
    // Every refusing slot taken by a silent one: each gives it up after the
    // refusal's deadline (2 s), not the connect timeout (10 s).
    ok(openSilent(10), "  more silent ones than there are refusing slots (8 by default)");
    fleet.until([] { return false; }, 300);
    Client& later = fleet.make("later");
    later.start();
    ok(told(later, 5000), "  the next is still told 0x89 within the refusal's deadline");
    ok(fleet.until([&] {
           for (size_t n = 0; n < 3; n++) {
               (void)silent[n]->readable();      // reads, and so sees the close
               if (silent[n]->isConnected() && !silent[n]->peerClosed()) return false;
           }
           return true;
       }, 5000),
       "  and the silent ones are closed after it");
    ok(in.mqtt.isConnected(), "  the one connected stays");
    broker.stop();
}

#if defined(__linux__)
// The backlog the kernel gave each listening socket of this process on
// `port`: on a listener, TCP_INFO's tcpi_sacked is its limit.
static std::vector<unsigned> listenBacklogsOn(uint16_t port) {
    std::vector<unsigned> out;
    DIR* dir = opendir("/proc/self/fd");
    if (dir == nullptr) return out;
    while (struct dirent* entry = readdir(dir)) {
        const int fd = std::atoi(entry->d_name);
        if (fd <= 2) continue;
        int listening = 0;
        socklen_t length = sizeof listening;
        if (getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, &listening, &length) != 0 || !listening) continue;
        struct sockaddr_in address;
        socklen_t addressLength = sizeof address;
        if (getsockname(fd, (struct sockaddr*)&address, &addressLength) != 0 || address.sin_family != AF_INET ||
            ntohs(address.sin_port) != port) {
            continue;
        }
        struct tcp_info info;
        socklen_t infoLength = sizeof info;
        if (getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &infoLength) == 0) out.push_back(info.tcpi_sacked);
    }
    closedir(dir);
    return out;
}

// A CONNECTION STORM WAITS IN THE KERNEL'S BACKLOG while the server answers
// those before it. That backlog was cut to the C library's SOMAXCONN - 128 in
// the static musl release build, on a kernel that allows 4096 - and past it
// the kernel dropped handshakes: in a storm of 80,000 against a cap of
// 30,840, hundreds of thousands, and clients that had sent their CONNECT were
// reset without an answer, the server never having seen them. Now it is as
// asked (listen-backlog), cut only by the kernel's own limit, and what the
// kernel drops is counted.
static void listenBacklogAsAsked() {
    section("the listen backlog: as asked, cut only by the kernel's limit; the kernel's drops counted");
    const unsigned long long kernel = server_os::kernelListenBacklogLimit();
    ok(kernel != 0, "the kernel's limit is read (net.core.somaxconn)");
    const auto expect = [&](unsigned asked) { return kernel != 0 && asked > kernel ? (unsigned)kernel : asked; };
    uint16_t bound = 0;
    std::string error;
    const int socket = mq_socket::openListeningSocket("127.0.0.1", 0, false, 1000, bound, error);
    ok(socket >= 0, "  a listening socket asking for 1000");
    std::vector<unsigned> got = listenBacklogsOn(bound);
    ok(got.size() == 1 && got[0] == expect(1000), "  it holds 1000 (the kernel's limit if that is less), not 128");
    if (socket >= 0) MQ_CLOSE(socket);

    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.broker.maxConnections = 64;
    c.broker.maxSessions = 64;
    c.listenBacklog = 300;
    ok(broker.start(c), "two shards, listen-backlog 300");
    got = listenBacklogsOn(broker.port());
    ok(got.size() == 2 && got[0] == expect(300) && got[1] == expect(300), "  each shard's listener holds 300");
    broker.stop();

    // Never silent: a listener that takes nothing, a backlog of 16, and 64
    // connections at it - the kernel drops what does not fit, and says so.
    unsigned long long before = 0, after = 0;
    ok(server_os::kernelListenDrops(before), "the kernel's listen drops are read");
    const int small = mq_socket::openListeningSocket("127.0.0.1", 0, false, 16, bound, error);
    std::vector<int> clients;
    struct sockaddr_in to;
    std::memset(&to, 0, sizeof to);
    to.sin_family = AF_INET;
    to.sin_port = htons(bound);
    to.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    for (int n = 0; small >= 0 && n < 64; n++) {
        const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (fd < 0) break;
        (void)::connect(fd, (struct sockaddr*)&to, sizeof to);
        clients.push_back(fd);
    }
    bool counted = false;
    for (int waited = 0; waited < 3000 && !counted; waited += 50) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        counted = server_os::kernelListenDrops(after) && after > before;
    }
    ok(counted, "  connections past a full backlog are counted as the kernel's drops");
    for (int fd : clients) ::close(fd);
    if (small >= 0) MQ_CLOSE(small);
}
#endif

// OVER THE MEMORY GUARD, A NEW CONNECTION IS ANSWERED: it waited in the
// kernel's backlog for as long as the guard held - a timeout and no reason,
// and an admin locked out with everyone else. 0x97 Quota exceeded at 5.0,
// 0x03 Server unavailable at 3.1.1; the server's own login and an exempt one
// (an admin's) still get in, and an empty retained message - a deletion -
// is taken, since it only gives memory back.
static void refusedWhileOverloaded() {
    section("over the memory guard: new connections answered 0x97, the server's own and admins let in");
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.broker.maxConnections = 64;
    c.broker.maxSessions = 128;
    c.internalLogin = "own";
    c.overloadExempt = [](uint32_t, const std::string& login) { return login == "admin"; };
    ok(broker.start(c), "a server");
    Fleet fleet(broker.port());
    Client& before = fleet.make("before");
    ok(fleet.connected(before), "a device connected before");
    broker.overloaded(true);
    Client& v5 = fleet.make("late-5");
    ok(!fleet.connected(v5, 3000) && v5.mqtt.status().connectReasonCode == 0x97,
       "  overloaded: a new one at 5.0 is told 0x97 Quota exceeded");
    Client& v311 = fleet.make("late-311", MqttVersion::V311);
    ok(!fleet.connected(v311, 3000) && v311.mqtt.status().connectReasonCode == 0x03,
       "  and at 3.1.1, 0x03 Server unavailable");
    Client& admin = fleet.make("admin-tool");
    admin.login("admin", "x");
    ok(fleet.connected(admin), "  an admin's login is let in");
    Fleet own(broker.internalPort());
    Client& self = own.make("own-conn");
    self.login("own", "x");
    ok(own.connected(self), "  the server's own login, on its own listener, is let in");
    ok(before.mqtt.isConnected(), "  the device connected before stays");
    admin.publish("plant/keep", "", MQ_QOS_1, true);
    // Taken: acknowledged, here with 0x10 (nobody subscribes to it) - not 0x97.
    ok(fleet.until([&] { return admin.completed + admin.failed >= 1; }) &&
           (admin.completed == 1 || admin.lastFailure == MqttResult::NoMatchingSubscribers),
       "  the admin's publish is taken (it clears what holds the memory)");
    before.publish("plant/value", "1", MQ_QOS_1);
    ok(fleet.until([&] { return before.completed + before.failed >= 1; }) &&
           before.lastFailure == MqttResult::QuotaExceededByPeer,
       "  a device's publish is refused 0x97, as before");
    broker.overloaded(false);
    Client& after = fleet.make("after");
    ok(fleet.connected(after), "let go: a new one connects");
    broker.stop();
}

// HELD FOR GOOD - RETAINED MESSAGES PAST THE BUDGET - THE OPERATOR STILL GETS
// IN AND CLEARS IT, NO RESTART: the logins `modbee-mqtt serve` exempts
// (overloadExemptLogins) - an enabled admin in the login database, the file's
// own admin - are let in and may delete retained messages; a disabled admin
// and a device are not let in; a device connected before may delete its
// retained topics (an empty retained message only gives memory back) but
// publish nothing else.
static void operatorRecoversWhileOverloaded() {
    section("over the memory guard for good: the admin logins get in and delete retained, no restart");
    TempDir dir("overload-admin");
    const std::string database = (dir.path / "auth.db").string();
    AuthGateConfig g;
    g.database = database;
    g.backupEveryHours = 0;
    g.admins = {{"file-admin", "file-password-1"}};
    AuthGate gate(g);
    ShardExtensionChain chain;
    chain.add(&gate);
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.broker.maxConnections = 64;
    c.broker.maxSessions = 128;
    c.extension = &chain;
    c.overloadExempt = overloadExemptLogins({"file-admin"}, &gate);
    ShardedBroker broker;
    ok(broker.start(c), "a server with a login database and an admin in its file");
    // As `modbee-mqtt user add` and `modbee-mqtt admin` write them, beside it.
    const auto put = [&](const std::string& name, const std::string& password, bool admin, bool enabled) {
        AuthStore other;
        std::string why;
        if (!other.open(database, 0, why)) return false;
        AuthUser u;
        u.username = name;
        u.hash = auth::hashChosen(password);
        u.generated = false;
        u.admin = admin;
        u.enabled = enabled;
        return other.putUser(u, true) == AuthResult::Ok;
    };
    ok(put("ops", "ops-password-1", true, true) && put("ops-old", "old-password-1", true, false) &&
           put("dev-1", "dev-password-1", false, true) && put("dev-2", "dev-password-2", false, true),
       "  an admin, a disabled admin and two devices in the login database");
    Fleet fleet(broker.port());
    Client& device = fleet.make("dev-1");
    device.login("dev-1", "dev-password-1");
    ok(fleet.connected(device), "a device connects");
    device.publish("plant/a", "1", MQ_QOS_1, true);
    device.publish("plant/b", "1", MQ_QOS_1, true);
    device.publish("plant/c", "1", MQ_QOS_1, true);
    // Taken: acknowledged, or 0x10 (nobody subscribes to them).
    ok(fleet.until([&] { return device.completed + device.failed == 3 && broker.status().total.retained == 3; }) &&
           device.lastFailure != MqttResult::QuotaExceededByPeer,
       "  and keeps three retained topics");
    broker.overloaded(true);
    Client& late = fleet.make("dev-2");
    late.login("dev-2", "dev-password-2");
    ok(!fleet.connected(late, 3000) && late.mqtt.status().connectReasonCode == 0x97,
       "overloaded: another device is told 0x97");
    Client& disabled = fleet.make("ops-old");
    disabled.login("ops-old", "old-password-1");
    ok(!fleet.connected(disabled, 3000) && disabled.mqtt.status().connectReasonCode != 0,
       "  a disabled admin login is not let in");
    Client& ops = fleet.make("ops-tool");
    ops.login("ops", "ops-password-1");
    ok(fleet.connected(ops), "  the admin login from the database is let in");
    Client& fileAdmin = fleet.make("file-admin-tool");
    fileAdmin.login("file-admin", "file-password-1");
    ok(fleet.connected(fileAdmin), "  the file's admin is let in");
    ops.publish("plant/a", "", MQ_QOS_1, true);
    fileAdmin.publish("plant/b", "", MQ_QOS_1, true);
    ok(fleet.until([&] { return ops.completed + ops.failed >= 1 && fileAdmin.completed + fileAdmin.failed >= 1; }) &&
           ops.lastFailure != MqttResult::QuotaExceededByPeer &&
           fileAdmin.lastFailure != MqttResult::QuotaExceededByPeer,
       "  each deletes a retained topic: taken, not refused 0x97");
    device.publish("plant/c", "", MQ_QOS_1, true);
    ok(fleet.until([&] { return device.completed + device.failed >= 4; }) &&
           device.lastFailure != MqttResult::QuotaExceededByPeer,
       "  the device's own deletion is taken too");
    ok(fleet.until([&] { return broker.status().total.retained == 0; }), "  and every retained topic is gone");
    device.publish("plant/d", "2", MQ_QOS_1);
    ok(fleet.until([&] { return device.completed + device.failed >= 5; }) &&
           device.lastFailure == MqttResult::QuotaExceededByPeer,
       "  anything else it publishes is refused 0x97");
    broker.overloaded(false);
    Client& after = fleet.make("dev-2-again");
    after.login("dev-2", "dev-password-2");
    ok(fleet.connected(after), "the memory given back and the guard let go: the device connects, no restart");
    broker.stop();
}

// THE GUARD LETS GO OF MEMORY HELD ON PURPOSE. Retained messages and
// connected sessions do not drain: a guard that waited for them held for
// ever, every publish refused and every new connection with it.
static void memoryGuardLetsGoOfHeldMemory() {
    section("the memory guard: sustained, and it lets go of memory held and not growing");
    MemoryGuardSettings s;
    s.percent = 85;
    s.sustainSamples = 5;
    s.steadySamples = 20;
    s.regrow = 5;
    MemoryGuard g(s);
    int acts = 0;
    for (int i = 0; i < 4; i++) acts += g.sample(90, 0) != MemoryGuard::Act::None;
    ok(acts == 0 && !g.holding(), "four samples past: not yet (a moment is not an overload)");
    ok(g.sample(90, 0) == MemoryGuard::Act::TakeHold, "the fifth: it takes hold");
    MemoryGuard spike(s);
    ok(spike.sample(50, 96) == MemoryGuard::Act::TakeHold, "its container ten points past: at once");
    MemoryGuard::Act act = MemoryGuard::Act::None;
    int held = 0;
    for (; held < 100 && act == MemoryGuard::Act::None; held++) act = g.sample(91 + (held % 2), 0);
    ok(act == MemoryGuard::Act::LetGoSteady && held >= 20 && held <= 22,
       "held and not growing for its steady time: it lets go (" + std::to_string(held) + " samples)");
    equal<unsigned long long>("  and takes hold again five points past where it let go", g.armedAt(), 97u);
    for (int i = 0; i < 10; i++) act = g.sample(92, 0);
    ok(!g.holding(), "  the same memory: not again");
    for (int i = 0; i < 5; i++) act = g.sample(98, 0);
    ok(g.holding(), "  grown past it: again");
    MemoryGuard growing(s);
    for (int i = 0; i < 5; i++) growing.sample(86, 0);
    bool letGo = false;
    for (unsigned long long p = 87; p < 140; p += 2) letGo = letGo || growing.sample(p, 0) != MemoryGuard::Act::None;
    ok(!letGo && growing.holding(), "still growing: it holds");
    MemoryGuard nearLimit(s);
    for (int i = 0; i < 5; i++) nearLimit.sample(90, 0);
    bool nearLetGo = false;
    for (int i = 0; i < 100; i++) nearLetGo = nearLetGo || nearLimit.sample(90, 96) == MemoryGuard::Act::LetGoSteady;
    ok(!nearLetGo, "  never with the container near the kernel's limit");
    MemoryGuard off(s);
    for (int i = 0; i < 5; i++) off.sample(90, 0);
    bool fell = false;
    for (int i = 0; i < 5; i++) fell = off.sample(70, 0) == MemoryGuard::Act::LetGo || fell;
    ok(fell, "ten points under for as long: it lets go");
    MemoryGuardSettings never = s;
    never.steadySamples = 0;
    MemoryGuard waits(never);
    for (int i = 0; i < 5; i++) waits.sample(90, 0);
    bool waitsLetGo = false;
    for (int i = 0; i < 200; i++) waitsLetGo = waitsLetGo || waits.sample(90, 0) != MemoryGuard::Act::None;
    ok(!waitsLetGo, "memory-guard-steady-ms 0: it waits until the memory falls");

    // A GATEWAY'S BROKER AT 161 % OF ITS BUDGET, its container at 81 %: held
    // and not growing, it was let go - and grew on, its container to its limit.
    MemoryGuard over(s);
    for (int i = 0; i < 5; i++) over.sample(86, 60);
    ok(over.holding(), "a gateway's broker past its guard: it holds");
    bool overLetGo = false;
    for (int i = 0; i < 200; i++) overLetGo = overLetGo || over.sample(161, 81) != MemoryGuard::Act::None;
    ok(!overLetGo && over.holding(), "  held at 161 % of its budget, not growing: never let go");
    bool boxLetGo = false;
    MemoryGuard boxAtGuard(s);
    for (int i = 0; i < 5; i++) boxAtGuard.sample(90, 0);
    for (int i = 0; i < 200; i++) boxLetGo = boxLetGo || boxAtGuard.sample(90, 85) != MemoryGuard::Act::None;
    ok(!boxLetGo && boxAtGuard.holding(), "  nor with its container at the guard (85 %), not only near its limit");
    MemoryGuard within(s);
    for (int i = 0; i < 5; i++) within.sample(98, 70);
    act = MemoryGuard::Act::None;
    for (int i = 0; i < 100 && act == MemoryGuard::Act::None; i++) act = within.sample(98, 70);
    ok(act == MemoryGuard::Act::LetGoSteady, "  within its budget, its container under the guard: let go");
    equal<unsigned long long>("  and takes hold again past its budget at the latest", within.armedAt(), 101u);
    MemoryGuard again = within;
    for (int i = 0; i < 4; i++) again.sample(101, 70);
    ok(!again.holding() && again.sample(101, 70) == MemoryGuard::Act::TakeHold,
       "  grown past its budget: taken hold again, sustained as ever");
    MemoryGuard box = within;
    for (int i = 0; i < 4; i++) box.sample(98, 85);
    ok(box.sample(98, 85) == MemoryGuard::Act::TakeHold, "  its container grown to the guard: taken hold again");
    MemoryGuard kernel = within;
    ok(kernel.sample(98, 99) == MemoryGuard::Act::TakeHold, "  its container near its limit (98.7 %): at once");
    MemoryGuard lower(s);
    for (int i = 0; i < 5; i++) lower.sample(88, 40);
    act = MemoryGuard::Act::None;
    for (int i = 0; i < 100 && act == MemoryGuard::Act::None; i++) act = lower.sample(88, 40);
    ok(act == MemoryGuard::Act::LetGoSteady && lower.armedAt() == 93u, "  let go at 88 %: armed at 93 %");
    for (int i = 0; i < 5; i++) lower.sample(93, 40);
    ok(lower.holding(), "  grown five points: taken hold again");
}

int main() {
    acrossShards();
    takeover();
    keptAcrossRestart();
    adminSetBeside();
    serverWideCap();
    refusalsNeverWaitBehindASilentOne();
#if defined(__linux__)
    listenBacklogAsAsked();
#endif
    refusedWhileOverloaded();
    operatorRecoversWhileOverloaded();
    memoryGuardLetsGoOfHeldMemory();
#if MQTT_TLS_SOCKETS
    namedListenerCaps();
    namedListenerLive();
#endif
    return check::report("server_tests");
}
