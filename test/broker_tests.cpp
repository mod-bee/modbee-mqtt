// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

// THE LIBRARY'S BROKER AND CLIENT, END TO END over real TCP on loopback:
// publish and subscribe at every QoS, retained messages, Wills, sessions that
// outlive a connection, shared subscriptions, logins, 3.1.1 - and a raw peer
// for what a well-behaved client never does, which is where the regressions
// live.

#include "TestClient.h"
#include "sparkplug/MqttSparkplugHost.h"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <vector>

using check::equal;
using check::ok;
using check::same;
using check::section;
using check::span;
using check::text;
using check::Client;
using check::Got;

namespace {

// --- A broker on an ephemeral port, and everything polled with it ---

struct Bench {
    MqttBrokerConfig config;
    MqttTcpListener listener;
    MqttBroker broker;
    MqttBrokerAccounts accounts;
    std::vector<std::function<void()>> others;
    bool started = false;

    explicit Bench(bool logins = false, const std::function<void(MqttBrokerConfig&)>& tune = nullptr) {
        config.maxConnections = 32;
        config.maxSessions = 64;
        config.receiveBufferSize = 300000;
        config.transmitBufferSize = 300000;
        config.maximumPacketSize = 300000;
        if (tune) tune(config);
        listener.configure("127.0.0.1", 0, config.maxConnections);
        started = listener.begin();
        broker.begin(config);
        if (logins) broker.onAuthorise(&MqttBrokerAccounts::hook, &accounts);
        broker.addListener(listener);
    }
    ~Bench() { broker.end(); }
    uint16_t port() const { return listener.boundPort(); }
    void poll() {
        broker.poll();
        for (auto& other : others) other();
    }
    bool until(const std::function<bool()>& done, int ms = 5000) {
        return check::until(done, [this] { poll(); }, ms);
    }
};

// The bench's clients, polled with its broker.
struct Clients {
    check::Fleet fleet;
    Bench& bench;
    explicit Clients(Bench& b) : fleet(b.port()), bench(b) {
        b.others.push_back([this] {
            for (auto& c : fleet.all) c->mqtt.poll();
        });
    }
    ~Clients() { bench.others.clear(); }
    Client& make(const std::string& id, MqttVersion version = MqttVersion::V5) { return fleet.make(id, version); }
    bool connected(Client& c, int ms = 5000) {
        c.start();
        return bench.until([&] { return c.mqtt.isConnected(); }, ms);
    }
};

// --- A raw peer: packets by hand, for what a real client never does ---

struct Raw {
    MqttTcpTransport transport;
    std::vector<uint8_t> in;
    MqttCodecV5 codec;
    Bench& bench;

    struct Packet {
        uint8_t type = 0;
        uint16_t packetId = 0;
        bool dup = false;
        uint8_t qos = 0, reasonCode = 0;
        bool sessionPresent = false;
        std::string topic, payload;
    };

    explicit Raw(Bench& b) : bench(b) {}

    bool open() {
        in.clear();
        transport.configure("127.0.0.1", bench.port());
        transport.begin();
        return bench.until([&] { return transport.isConnected(); }, 3000);
    }
    void close() { transport.end(); }
    bool send(const MqttPacket& packet) {
        std::vector<uint8_t> bytes(codec.size(packet));
        size_t written = 0;
        if (codec.encode(bytes.data(), bytes.size(), packet, written) != MqttError::None) return false;
        size_t sent = 0;
        bench.until([&] {
            sent += transport.write(bytes.data() + sent, written - sent);
            return sent >= written;
        }, 3000);
        return sent == written;
    }
    void sendBytes(const std::vector<uint8_t>& bytes) {
        size_t sent = 0;
        bench.until([&] {
            sent += transport.write(bytes.data() + sent, bytes.size() - sent);
            return sent >= bytes.size();
        }, 3000);
    }
    // The next packet of `type`, or false.
    bool next(uint8_t type, Packet& out, int ms = 3000) {
        bool found = false;
        bench.until([&] {
            uint8_t chunk[4096];
            size_t n;
            while ((n = transport.read(chunk, sizeof chunk)) > 0) in.insert(in.end(), chunk, chunk + n);
            while (!in.empty()) {
                MqttFixedHeader header;
                if (mq_decodeFixedHeader(in.data(), in.size(), header) != MqttError::None) return false;
                if (in.size() < header.packetSize()) return false;
                MqttPacket p;
                const bool decoded =
                    codec.decode(header, in.data() + header.headerLength, header.remainingLength, p) == MqttError::None;
                Packet got;
                got.type = header.type;
                if (decoded && header.type == MQ_PKT_PUBLISH) {
                    got.packetId = p.publish.packetId;
                    got.dup = p.publish.dup;
                    got.qos = p.publish.qos;
                    got.topic = text(p.publish.topic);
                    got.payload = text(p.publish.payload);
                } else if (decoded && header.type == MQ_PKT_CONNACK) {
                    got.reasonCode = p.connack.reasonCode;
                    got.sessionPresent = p.connack.sessionPresent;
                } else if (decoded && header.type == MQ_PKT_DISCONNECT) {
                    got.reasonCode = p.disconnect.reasonCode;
                } else if (decoded && (header.type == MQ_PKT_PUBACK || header.type == MQ_PKT_SUBACK)) {
                    got.packetId = header.type == MQ_PKT_PUBACK ? p.ack.packetId : p.suback.packetId;
                    got.reasonCode = header.type == MQ_PKT_PUBACK ? p.ack.reasonCode : p.suback.reasons[0];
                }
                in.erase(in.begin(), in.begin() + header.packetSize());
                if (got.type == type) {
                    out = got;
                    found = true;
                    return true;
                }
            }
            return false;
        }, ms);
        return found;
    }
    // Whether the broker closed the connection within `ms`.
    bool closed(int ms) {
        return bench.until([&] {
            uint8_t chunk[256];
            while (transport.read(chunk, sizeof chunk) > 0) {}
            return transport.peerClosed() || !transport.isConnected();
        }, ms);
    }
    bool connect(const std::string& id, bool cleanStart, uint32_t expiry, uint16_t keepAlive, Packet& ack) {
        MqttPacket p;
        p.header.type = MQ_PKT_CONNECT;
        p.connect.version = MqttVersion::V5;
        p.connect.clientId = span(id);
        p.connect.cleanStart = cleanStart;
        p.connect.keepAlive = keepAlive;
        if (expiry) {
            MQ_PROPERTIES(p, p.connect).sessionExpiryInterval = expiry;
            MQ_PROPERTIES(p, p.connect).markPresent(MQ_PROP_SESSION_EXPIRY_INTERVAL);
        }
        return send(p) && next(MQ_PKT_CONNACK, ack);
    }
    bool subscribe(const std::string& filter, uint8_t qos, uint16_t id) {
        MqttPacket p;
        p.header.type = MQ_PKT_SUBSCRIBE;
        p.header.flags = 0x02;
        p.subscribe.packetId = id;
        p.subscribe.filters[0].filter = span(filter);
        p.subscribe.filters[0].options = qos;
        p.subscribe.count = 1;
        Packet ack;
        return send(p) && next(MQ_PKT_SUBACK, ack) && ack.reasonCode == qos;
    }
};

// =============================================================================

void publishAndSubscribe() {
    section("publish and subscribe, at every QoS");
    Bench bench;
    ok(bench.started, "a broker listens on an ephemeral port");
    Clients clients(bench);
    Client& sub = clients.make("sub");
    Client& pub = clients.make("pub");
    sub.subscribe("plant/#", MQ_QOS_2);
    ok(clients.connected(sub) && clients.connected(pub), "two clients connect");
    bench.until([&] { return sub.subscribed >= 1; }, 2000);
    for (uint8_t qos = 0; qos <= 2; qos++) pub.publish("plant/qos" + std::to_string(qos), "v" + std::to_string(qos), qos);
    ok(bench.until([&] { return sub.got.size() >= 3; }), "the subscriber receives all three");
    bool right = sub.got.size() == 3;
    for (size_t i = 0; right && i < 3; i++) {
        right = sub.got[i].qos == i && sub.got[i].payload == "v" + std::to_string(i) && !sub.got[i].retain;
    }
    ok(right, "  in order, each at the QoS it was published with");
    ok(bench.until([&] { return pub.completed >= 3; }), "the publisher's three complete (PUBACK, PUBCOMP)");
    equal<int>("  none failed", pub.failed, 0);

    // The subscription's QoS caps the delivery.
    Client& low = clients.make("low");
    low.subscribe("plant/#", MQ_QOS_0);
    clients.connected(low);
    bench.until([&] { return low.subscribed >= 1; }, 2000);
    pub.publish("plant/capped", "c", MQ_QOS_2);
    ok(bench.until([&] { return !low.got.empty(); }) && low.got[0].qos == 0, "a QoS 0 subscription gets QoS 2 as QoS 0");

    // Unsubscribed, nothing more arrives.
    bool unsubscribed = false;
    low.mqtt.unsubscribe("plant/#", [](void* c, MqttResult, uint16_t) { *static_cast<bool*>(c) = true; }, &unsubscribed);
    bench.until([&] { return unsubscribed; }, 2000);
    const size_t before = low.got.size();
    pub.publish("plant/after", "x", MQ_QOS_1);
    bench.until([&] { return pub.completed >= 5; }, 2000);
    equal<size_t>("after UNSUBSCRIBE, nothing", low.got.size(), before);
}

void retained() {
    section("retained messages");
    Bench bench;
    Clients clients(bench);
    Client& pub = clients.make("pub");
    clients.connected(pub);
    pub.publish("plant/state", "running", MQ_QOS_1, true);
    bench.until([&] { return pub.completed >= 1; });
    Client& late = clients.make("late");
    late.subscribe("plant/#", MQ_QOS_1);
    clients.connected(late);
    ok(bench.until([&] { return !late.got.empty(); }) && late.got[0].payload == "running" && late.got[0].retain,
       "a subscriber that comes later gets it, marked retained");
    pub.publish("plant/state", "", MQ_QOS_1, true);
    bench.until([&] { return pub.completed >= 2; });
    Client& later = clients.make("later");
    later.subscribe("plant/#", MQ_QOS_1);
    clients.connected(later);
    bench.until([&] { return false; }, 300);
    ok(later.got.empty(), "an empty retained message clears it");
}

void wills() {
    section("Wills");
    Bench bench;
    Clients clients(bench);
    Client& watch = clients.make("watch");
    watch.subscribe("status/#", MQ_QOS_1);
    clients.connected(watch);
    Client& gone = clients.make("gone");
    gone.will("status/gone", "offline", MQ_QOS_1, false);
    clients.connected(gone);
    gone.transport.end();                  // the socket closed, no DISCONNECT
    ok(bench.until([&] { return !watch.got.empty(); }) && watch.got[0].topic == "status/gone" &&
           watch.got[0].payload == "offline",
       "a client that vanishes has its Will published");
    Client& tidy = clients.make("tidy");
    tidy.will("status/tidy", "offline", MQ_QOS_1, false);
    clients.connected(tidy);
    tidy.mqtt.disconnect();
    bench.until([&] { return false; }, 400);
    bool any = false;
    for (const Got& g : watch.got) any = any || g.topic == "status/tidy";
    ok(!any, "one that sends DISCONNECT does not");
}

void sessions() {
    section("a session outlives its connection");
    Bench bench;
    Clients clients(bench);
    Client& pub = clients.make("pub");
    clients.connected(pub);
    {
        Client& away = clients.make("field-unit");
        away.persistent(300);
        away.subscribe("cmd/field-unit/#", MQ_QOS_1);
        ok(clients.connected(away), "a client with a session expiry connects and subscribes");
        bench.until([&] { return away.subscribed >= 1; }, 2000);
        away.mqtt.disconnect();
        bench.until([&] { return !away.mqtt.isConnected(); }, 2000);
    }
    for (int n = 0; n < 3; n++) pub.series("cmd/field-unit/set", "s" + std::to_string(n), MQ_QOS_1);
    bench.until([&] { return pub.completed >= 3; });
    Client& back = clients.make("field-unit");
    back.persistent(300);
    ok(clients.connected(back), "it comes back");
    ok(bench.until([&] { return back.got.size() >= 3; }), "  and is sent the three it missed, without subscribing again");
    ok(back.got.size() == 3 && back.got[0].payload == "s0" && back.got[2].payload == "s2", "  in order");
}

void shared() {
    section("shared subscriptions");
    Bench bench;
    Clients clients(bench);
    Client& a = clients.make("worker-a");
    Client& b = clients.make("worker-b");
    a.subscribe("$share/workers/jobs/#", MQ_QOS_1);
    b.subscribe("$share/workers/jobs/#", MQ_QOS_1);
    clients.connected(a);
    clients.connected(b);
    Client& pub = clients.make("pub");
    clients.connected(pub);
    bench.until([&] { return a.subscribed >= 1 && b.subscribed >= 1; }, 2000);
    for (int n = 0; n < 40; n++) pub.publish("jobs/" + std::to_string(n), "j", MQ_QOS_1);
    ok(bench.until([&] { return a.got.size() + b.got.size() >= 40; }), "40 jobs, each to one worker");
    equal<size_t>("  no job twice", a.got.size() + b.got.size(), 40u);
    ok(!a.got.empty() && !b.got.empty(), "  both workers had some");
}

void logins() {
    section("logins");
    Bench bench(true);
    bench.accounts.set("device-1", "right");
    Clients clients(bench);
    Client& wrong = clients.make("device-1");
    wrong.login("device-1", "wrong");
    ok(!clients.connected(wrong, 1500), "a wrong password is refused");
    equal<int>("  0x86 Bad user name or password", wrong.mqtt.status().connectReasonCode, 0x86);
    Client& right = clients.make("device-1b");
    right.login("device-1", "right");
    ok(clients.connected(right), "the right one connects");
}

void version311() {
    section("an MQTT 3.1.1 client");
    Bench bench;
    Clients clients(bench);
    Client& old = clients.make("legacy", MqttVersion::V311);
    old.subscribe("plant/#", MQ_QOS_1);
    ok(clients.connected(old), "connects at 3.1.1");
    Client& pub = clients.make("pub");
    clients.connected(pub);
    bench.until([&] { return old.subscribed >= 1; }, 2000);
    pub.publish("plant/x", "from 5.0", MQ_QOS_1);
    ok(bench.until([&] { return !old.got.empty(); }) && old.got[0].payload == "from 5.0",
       "receives what a 5.0 client published");
}

// --- Regressions: what a raw peer can provoke -----------------------------------

void redeliveredWithDup() {
    section("regression: a QoS 1 message resent after a reconnect carries DUP and its packet identifier");
    Bench bench;
    Clients clients(bench);
    Client& pub = clients.make("pub");
    clients.connected(pub);
    Raw raw(bench);
    Raw::Packet ack, first, again;
    ok(raw.open() && raw.connect("raw-1", true, 300, 60, ack) && ack.reasonCode == 0, "a raw client connects");
    ok(raw.subscribe("r/#", MQ_QOS_1, 1), "  subscribes at QoS 1");
    pub.publish("r/1", "once", MQ_QOS_1);
    ok(raw.next(MQ_PKT_PUBLISH, first) && !first.dup && first.packetId != 0, "it is sent the message, DUP 0");
    raw.close();                            // and never acknowledges it
    bench.until([&] { return false; }, 200);
    ok(raw.open() && raw.connect("raw-1", false, 300, 60, ack) && ack.sessionPresent, "back, its session present");
    ok(raw.next(MQ_PKT_PUBLISH, again), "  the message is sent again");
    ok(again.dup, "  with DUP set");
    equal<int>("  under the same packet identifier", again.packetId, first.packetId);
    same("  the same message", again.payload, std::string("once"));
}

void noMatchingSubscribers() {
    section("regression: PUBACK says 0x10 when nobody matched (5.0)");
    Bench bench;
    Raw raw(bench);
    Raw::Packet ack;
    raw.open();
    raw.connect("raw-2", true, 0, 60, ack);
    MqttPacket p;
    p.header.type = MQ_PKT_PUBLISH;
    const std::string topic = "nobody/listens", payload = "x";
    p.publish.topic = span(topic);
    p.publish.payload = span(payload);
    p.publish.qos = MQ_QOS_1;
    p.publish.packetId = 5;
    raw.send(p);
    Raw::Packet puback;
    ok(raw.next(MQ_PKT_PUBACK, puback) && puback.packetId == 5, "PUBACK for packet 5");
    equal<int>("  0x10 No matching subscribers", puback.reasonCode, 0x10);
}

void keepAlive() {
    section("regression: a client that falls silent is closed after one and a half keep alives");
    Bench bench;
    Raw raw(bench);
    Raw::Packet ack;
    raw.open();
    ok(raw.connect("silent", true, 0, 1, ack), "a client with a 1 s keep alive connects, then says nothing");
    const auto start = std::chrono::steady_clock::now();
    ok(raw.closed(4000), "it is closed");
    const long ms = (long)std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    ok(ms >= 1000 && ms < 3500, "  after " + std::to_string(ms) + " ms (1.5 s allowed, not before 1 s)");
}

void malformed() {
    section("regression: a malformed packet closes the connection");
    Bench bench;
    Raw raw(bench);
    Raw::Packet ack;
    raw.open();
    raw.connect("rude", true, 0, 60, ack);
    // SUBSCRIBE with reserved flags 0000 instead of 0010 [MQTT-3.8.1-1].
    raw.sendBytes({0x80, 0x08, 0x00, 0x01, 0x00, 0x00, 0x02, 'a', '/', 0x01});
    Raw::Packet bye;
    const bool told = raw.next(MQ_PKT_DISCONNECT, bye, 2000);
    ok(raw.closed(2000), "the broker closes it");
    if (told) ok(bye.reasonCode == 0x81, "  telling it 0x81 Malformed Packet first");
    Client* fine = nullptr;
    Clients clients(bench);
    fine = &clients.make("fine");
    ok(clients.connected(*fine), "and goes on serving others");
}

// --- A clock that moves on every reading ---
//
// A pass reads the clock once, as `now`, and what it does next stamps with a
// fresh reading. On this clock every reading is later than the one before, so
// each of those stamps is ahead of the `now` it is then compared with - the
// case a real clock meets whenever a pass takes a millisecond or more.
mq_time_t g_steppingAt = 0;
mq_time_t g_steppingBy = 1;
mq_time_t steppingMillis() { return g_steppingAt += g_steppingBy; }

struct SteppingClock {
    SteppingClock() {
        g_steppingAt = 100000;
        g_steppingBy = 1;
        mq_setClockSource(&steppingMillis, nullptr);
    }
    ~SteppingClock() { mq_resetClockSource(); }
};

// The broker as the server runs it: event-driven, from a persistent set.
// False where the platform has none.
bool eventDriven(Bench& bench, MqttPollSet& set) {
    if (!set.beginPersistent()) return false;
    bench.broker.useReadiness(set);
    return true;
}

void stampsAfterNow() {
    section("regression: a stamp taken during a pass is not read as 49 days old");
    // Readings go by hundreds a second on this clock; an hour's connect
    // timeout is what keeps it out of the way.
    const auto patient = [](MqttBrokerConfig& c) { c.connectTimeoutMs = 3600000u; };
    {
        SteppingClock clock;
        MqttPollSet set;
        Bench bench(false, patient);
        if (!eventDriven(bench, set)) {
            ok(true, "  (no persistent readiness set on this platform: skipped)");
            return;
        }
        Raw raw(bench);
        Raw::Packet ack;
        ok(raw.open(), "a connection is accepted and has not sent its CONNECT yet");
        ok(!raw.closed(300), "  the sweeps that follow leave it open");
        ok(raw.connect("early", true, 0, 0, ack) && ack.reasonCode == 0, "  its CONNECT is answered with a CONNACK");
    }
    {
        SteppingClock clock;
        MqttPollSet set;
        Bench bench(false, patient);
        if (!eventDriven(bench, set)) return;
        Raw keeper(bench);
        Raw::Packet ack;
        keeper.open();
        ok(keeper.connect("keeper", true, 0, 0, ack), "a publisher connects");
        // A second per reading: the housekeeping that sweeps retained
        // messages runs on every pass, the one that stores this among them.
        g_steppingBy = 1000;
        const std::string topic = "plant/setpoint", payload = "42";
        MqttPacket p;
        p.header.type = MQ_PKT_PUBLISH;
        p.publish.topic = span(topic);
        p.publish.payload = span(payload);
        p.publish.qos = MQ_QOS_1;
        p.publish.retain = true;
        p.publish.packetId = 7;
        MQ_PROPERTIES(p, p.publish).messageExpiryInterval = 30u * 86400u;
        MQ_PROPERTIES(p, p.publish).markPresent(MQ_PROP_MESSAGE_EXPIRY_INTERVAL);
        Raw::Packet puback;
        ok(keeper.send(p) && keeper.next(MQ_PKT_PUBACK, puback) && puback.reasonCode < 0x80,
           "  it stores a retained message that expires in 30 days");
        g_steppingBy = 1;
        Raw late(bench);
        late.open();
        Raw::Packet got;
        ok(late.connect("late", true, 0, 0, ack) && late.subscribe("plant/#", MQ_QOS_1, 1) &&
               late.next(MQ_PKT_PUBLISH, got) && got.payload == payload,
           "  a subscriber that comes later still gets it");
    }
}


// --- Kept across a restart (MqttBrokerKeeper) ---

struct KeptDirectory {
    std::filesystem::path path;
    KeptDirectory() {
        path = std::filesystem::temp_directory_path() /
               ("modbee-keeper-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    }
    ~KeptDirectory() {
        std::error_code ignored;
        std::filesystem::remove_all(path, ignored);
    }
};

void keptAcrossRestart() {
    section("retained messages and sessions kept across a restart");
    KeptDirectory directory;
    MqttFileStorage storage(directory.path.string());
    std::string error;
    uint16_t packetId = 0;
    {
        MqttBrokerKeeper keeper;   // outlives the broker, which tells it as it ends
        Bench bench;
        ok(keeper.begin(bench.broker, storage, error), "a keeper starts with nothing kept");
        bench.broker.onEgress(&MqttBrokerKeeper::egress, &keeper);
        Clients clients(bench);
        bench.others.push_back([&] { keeper.poll(); });
        Client& pub = clients.make("pub");
        clients.connected(pub);
        pub.publish("plant/state", "running", MQ_QOS_1, true);
        {
            Client& away = clients.make("field-unit");
            away.persistent(300);
            away.subscribe("cmd/field-unit/#", MQ_QOS_1);
            clients.connected(away);
            bench.until([&] { return away.subscribed >= 1; }, 2000);
            away.mqtt.disconnect();
            bench.until([&] { return !away.mqtt.isConnected(); }, 2000);
        }
        // A raw subscriber takes a QoS 1 message and never acknowledges it.
        Raw raw(bench);
        Raw::Packet ack, got;
        ok(raw.open() && raw.connect("raw-unit", true, 300, 0, ack) && raw.subscribe("cmd/raw/#", MQ_QOS_1, 1),
           "  a raw client with a session subscribes");
        pub.series("cmd/raw/go", "once", MQ_QOS_1);
        ok(raw.next(MQ_PKT_PUBLISH, got) && got.payload == "once" && !got.dup, "  it is sent one, and does not answer");
        packetId = got.packetId;
        for (int n = 0; n < 3; n++) pub.series("cmd/field-unit/set", "s" + std::to_string(n), MQ_QOS_1);
        // The retained one matched nobody: 0x10, reported as a failure.
        ok(bench.until([&] { return pub.completed + pub.failed >= 5; }) && pub.completed == 4,
           "  the publisher's five are acknowledged");
        // Looked at once a second: give the retained copy its turn.
        bench.until([&] { return std::filesystem::exists(directory.path / "retained.mqs"); }, 3000);
        ok(std::filesystem::exists(directory.path / "sessions.mqs") &&
               std::filesystem::exists(directory.path / "retained.mqs") &&
               !std::filesystem::exists(directory.path / "sessions.mqs.tmp"),
           "  both copies are on disk, no temporary left");
        raw.close();
        // Stopped as if killed: no keeper.end(), nothing written after this.
    }
    {
        MqttBrokerKeeper keeper;
        Bench bench;
        ok(keeper.begin(bench.broker, storage, error), "a new broker starts from what was kept");
        equal<uint32_t>("  one retained message put back", keeper.status().retainedRestored, 1);
        equal<uint32_t>("  two sessions put back", keeper.status().sessionsRestored, 2);
        equal<uint32_t>("  nothing damaged", keeper.status().unreadable, 0);
        Clients clients(bench);
        bench.others.push_back([&] { keeper.poll(); });
        Client& late = clients.make("late");
        late.subscribe("plant/#", MQ_QOS_1);
        clients.connected(late);
        ok(bench.until([&] { return !late.got.empty(); }) && late.got[0].payload == "running" && late.got[0].retain,
           "  a new subscriber gets the retained message");
        Client& back = clients.make("field-unit");
        back.persistent(300);
        ok(clients.connected(back), "  the client with a session comes back");
        ok(bench.until([&] { return back.got.size() >= 3; }) && back.got.size() == 3 &&
               back.got[0].payload == "s0" && back.got[2].payload == "s2",
           "  and is sent the three it missed, in order, without subscribing again");
        Raw raw(bench);
        Raw::Packet ack, got;
        ok(raw.open() && raw.connect("raw-unit", false, 300, 0, ack) && ack.sessionPresent,
           "  the raw client is told its session is there");
        ok(raw.next(MQ_PKT_PUBLISH, got) && got.payload == "once" && got.dup && got.packetId == packetId,
           "  the unanswered message comes again: DUP, the same packet identifier");
        raw.close();
        bench.broker.end();
        keeper.end();
    }
}

void keptCopyDamaged() {
    section("a damaged copy is moved aside and not used, a copy too large is not written");
    KeptDirectory directory;
    std::filesystem::create_directories(directory.path);
    const std::string damagedSessions = "MBK1S not what was written";
    {
        std::ofstream file(directory.path / "sessions.mqs", std::ios::binary);
        file << damagedSessions;
    }
    MqttFileStorage storage(directory.path.string());
    std::string error;
    {
        MqttBrokerKeeper keeper;
        Bench bench;
        ok(keeper.begin(bench.broker, storage, error), "a broker starts over a damaged copy");
        equal<uint32_t>("  counted as damaged", keeper.status().unreadable, 1);
        equal<uint32_t>("  nothing put back", keeper.status().sessionsRestored, 0);
        equal<size_t>("  set aside once", keeper.status().setAside.size(), 1);
        const std::string movedTo = keeper.status().setAside.empty() ? "" : keeper.status().setAside[0];
        ok(movedTo.find("sessions.mqs.damaged-") != std::string::npos, "  as sessions.mqs.damaged-<time>");
        ok(keeper.status().lastError.find(movedTo) != std::string::npos && !movedTo.empty(),
           "  and the status line says where");
        {
            std::ifstream file(directory.path / "sessions.mqs", std::ios::binary);
            const std::string now((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
            ok(now != damagedSessions, "  the damaged copy is not where it was");
        }
        {
            std::ifstream file(movedTo, std::ios::binary);
            const std::string kept((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
            ok(kept == damagedSessions, "  and is kept as it was");
        }
        Clients clients(bench);
        bench.others.push_back([&] { keeper.poll(); });
        Client& pub = clients.make("pub");
        clients.connected(pub);
        pub.publish("plant/a", "1", MQ_QOS_1, true);
        pub.publish("plant/b", "2", MQ_QOS_1, true);
        ok(bench.until([&] { return std::filesystem::exists(directory.path / "retained.mqs"); }, 3000),
           "  the broker goes on and keeps what is new");
        bench.broker.end();
        keeper.end();
    }
    // The retained copy that broker wrote, one byte of it changed: the
    // checksum no longer matches.
    {
        std::fstream file(directory.path / "retained.mqs", std::ios::binary | std::ios::in | std::ios::out);
        file.seekg(12);
        char c = 0;
        file.get(c);
        file.seekp(12);
        file.put((char)(c ^ 0x55));
    }
    {
        MqttBrokerKeeper keeper;
        Bench bench;
        ok(keeper.begin(bench.broker, storage, error), "a broker starts over a damaged retained copy");
        equal<uint32_t>("  counted as damaged", keeper.status().unreadable, 1);
        equal<uint32_t>("  none of it put back", keeper.status().retainedRestored, 0);
        equal<size_t>("  nothing in the store", bench.broker.retained().count(), 0);
        ok(keeper.status().setAside.size() == 1 &&
               keeper.status().setAside[0].find("retained.mqs.damaged-") != std::string::npos,
           "  moved aside as retained.mqs.damaged-<time>");
        // Two damaged copies in one second: the second does not replace the first.
        size_t damagedFiles = 0;
        for (const auto& entry : std::filesystem::directory_iterator(directory.path)) {
            if (entry.path().filename().string().find(".damaged-") != std::string::npos) damagedFiles++;
        }
        equal<size_t>("  both damaged copies are there", damagedFiles, 2);
        bench.broker.end();
        keeper.end();
    }
    {
        // A storage of its own that cannot keep one: said, and the broker starts.
        struct Memory : MqttBrokerStorage {
            bool load(const char*, std::string& into, bool& found, std::string&) override {
                into = "MBK1R damaged";
                found = true;
                return true;
            }
            bool save(const char*, const std::string&, std::string&) override { return true; }
        } memory;
        MqttBrokerKeeper keeper;
        Bench bench;
        ok(keeper.begin(bench.broker, memory, error), "a storage that cannot set a copy aside still starts");
        equal<uint32_t>("  both copies counted as damaged", keeper.status().unreadable, 2);
        ok(keeper.status().setAside.empty() &&
               keeper.status().lastError.find("cannot keep a damaged copy") != std::string::npos,
           "  and says it could not keep them");
        bench.broker.end();
        keeper.end();
    }

    // Room for nothing: every write is refused, and the broker goes on.
    MqttFileStorage tiny((directory.path / "tiny").string(), 8);
    MqttBrokerKeeper keeper;
    Bench bench;
    keeper.begin(bench.broker, tiny, error);
    bench.broker.onEgress(&MqttBrokerKeeper::egress, &keeper);
    Clients clients(bench);
    bench.others.push_back([&] { keeper.poll(); });
    Client& sub = clients.make("kept-sub");
    sub.persistent(300);
    sub.subscribe("plant/#", MQ_QOS_1);
    clients.connected(sub);
    bench.until([&] { return sub.subscribed >= 1; }, 2000);
    Client& pub = clients.make("pub");
    clients.connected(pub);
    pub.series("plant/x", "1", MQ_QOS_1);
    ok(bench.until([&] { return !sub.got.empty() && pub.completed >= 1; }),
       "  a message to a kept session is still delivered and acknowledged");
    ok(keeper.status().failures >= 1 && keeper.status().lastError.find("over the limit") != std::string::npos,
       "  the refused write is counted and said");
    ok(!std::filesystem::exists(directory.path / "tiny" / "sessions.mqs"), "  and nothing was written");
    bench.broker.end();
    keeper.end();
}


// --- Paced writes (MqttBrokerKeeper::pacingMs) ---
//
// On a clock moved by hand, so ten minutes cost none. The clients send no
// keepalive and the session never expires while connected, so nothing else
// minds the jumps.

mq_time_t g_handAt = 0;
mq_time_t handMillis() { return g_handAt; }

struct HandClock {
    HandClock() {
        g_handAt = 1000000;
        mq_setClockSource(&handMillis, nullptr);
    }
    ~HandClock() { mq_resetClockSource(); }
};

// Kept in memory, each write counted.
struct CountingStorage : MqttBrokerStorage {
    std::map<std::string, std::string> blobs;
    std::map<std::string, int> saves;
    bool load(const char* name, std::string& into, bool& found, std::string&) override {
        const auto it = blobs.find(name);
        found = it != blobs.end();
        into = found ? it->second : std::string();
        return true;
    }
    bool save(const char* name, const std::string& data, std::string&) override {
        blobs[name] = data;
        saves[name]++;
        return true;
    }
};

bool rawPublish(Raw& raw, const std::string& topic, const std::string& payload, bool retain, uint16_t id) {
    MqttPacket p;
    p.header.type = MQ_PKT_PUBLISH;
    p.publish.topic = span(topic);
    p.publish.payload = span(payload);
    p.publish.qos = MQ_QOS_1;
    p.publish.retain = retain;
    p.publish.packetId = id;
    Raw::Packet puback;
    return raw.send(p) && raw.next(MQ_PKT_PUBACK, puback) && puback.packetId == id;
}

void keptPaced() {
    section("paced writes: on change, at most every 10 s, backing off to 60 s, 5 min, 10 min");
    HandClock clock;
    CountingStorage storage;
    std::string error;
    {
        MqttBrokerKeeper keeper;
        keeper.pacingMs = {10000, 60000, 300000, 600000};
        Bench bench;
        ok(keeper.begin(bench.broker, storage, error), "a paced keeper starts");
        bench.broker.onEgress(&MqttBrokerKeeper::egress, &keeper);
        bench.others.push_back([&] { keeper.poll(); });
        const auto after = [&](uint32_t ms) {
            g_handAt += ms;
            bench.poll();
        };
        const int started = storage.saves["sessions"];
        equal<int>("  begin() writes the sessions it put back, once", started, 1);
        equal<uint32_t>("  the gap starts at 10 s", keeper.status().sessionsGapMs, 10000);

        Raw sub(bench), pub(bench);
        Raw::Packet ack, got;
        ok(sub.open() && sub.connect("kept-unit", true, 86400, 0, ack) && sub.subscribe("cmd/#", MQ_QOS_1, 1),
           "  a client with a session subscribes");
        ok(pub.open() && pub.connect("pub", true, 0, 0, ack) && rawPublish(pub, "plant/a", "1", true, 1),
           "  a retained message is published");
        ok(keeper.status().sessionsPending && keeper.status().retainedPending, "  both changes are owed");
        ok(keeper.status().sessionsDueInMs == 10000 && keeper.status().retainedDueInMs == 10000,
           "  each due 10 s after the start");

        // Nothing is held for a write that is still to come.
        ok(rawPublish(pub, "cmd/go", "now", false, 2), "  a QoS 1 message to the kept session is acknowledged at once");
        ok(sub.next(MQ_PKT_PUBLISH, got) && got.payload == "now", "  and delivered at once");
        equal<uint32_t>("  hold() holds nothing", keeper.hold(1), 0u);
        equal<int>("  and nothing is written yet", storage.saves["sessions"], started);

        after(9999);
        ok(storage.saves["sessions"] == started && storage.saves["retained"] == 0, "  not written before 10 s");
        after(1);
        ok(storage.saves["sessions"] == started + 1 && storage.saves["retained"] == 1, "  both written at 10 s");
        ok(!keeper.status().sessionsPending && !keeper.status().retainedPending, "  nothing owed");
        equal<uint32_t>("  the first write does not step up", keeper.status().sessionsGapMs, 10000);

        // Changed again within two gaps of each write: the gap grows.
        const uint32_t steps[4] = {60000, 300000, 600000, 600000};
        uint32_t gap = 10000;
        bool grew = true;
        for (int n = 0; n < 4; n++) {
            sub.subscribe("more/" + std::to_string(n), MQ_QOS_1, (uint16_t)(10 + n));
            after(gap - 1);
            grew = grew && storage.saves["sessions"] == started + 1 + n;
            after(1);
            grew = grew && storage.saves["sessions"] == started + 2 + n && keeper.status().sessionsGapMs == steps[n];
            gap = steps[n];
        }
        ok(grew, "  changing all the time: written after 10 s, 60 s, 5 min, then every 10 min");
        equal<uint32_t>("  the retained copy keeps its own gap", keeper.status().retainedGapMs, 10000);
        const int busy = storage.saves["sessions"];

        // Quiet: one step down for every two gaps without a change.
        for (int n = 0; n < 180; n++) after(10000);    // 30 min
        equal<uint32_t>("  quiet for two gaps after the first: back to 5 min", keeper.status().sessionsGapMs, 300000);
        for (int n = 0; n < 100; n++) after(10000);
        equal<uint32_t>("  quiet a while longer: back to 10 s", keeper.status().sessionsGapMs, 10000);
        equal<int>("  and nothing written while nothing changed", storage.saves["sessions"], busy);
        sub.subscribe("late/#", MQ_QOS_1, 20);
        after(1);
        equal<int>("  a change after the quiet is written at the next poll", storage.saves["sessions"], busy + 1);
        equal<uint32_t>("  without stepping up", keeper.status().sessionsGapMs, 10000);

        // A clean stop writes what is owed, at once.
        sub.subscribe("last/#", MQ_QOS_1, 21);
        ok(rawPublish(pub, "plant/b", "2", true, 3) && storage.saves["retained"] == 2,
           "  a retained message after the quiet is written at once");
        rawPublish(pub, "plant/b", "3", true, 4);
        ok(keeper.status().sessionsPending && keeper.status().retainedPending &&
               keeper.status().sessionsDueInMs > 0 && keeper.status().sessionsDueInMs <= 10000 &&
               keeper.status().retainedDueInMs == 10000,
           "  changes owed at the stop, each due within 10 s");
        sub.close();
        pub.close();
        bench.broker.end();
        keeper.end();
        equal<int>("  end() writes the sessions", storage.saves["sessions"], busy + 2);
        equal<int>("  and the retained messages", storage.saves["retained"], 3);
        ok(!keeper.status().sessionsPending && !keeper.status().retainedPending, "  nothing owed after it");
        equal<uint32_t>("  writes counted", keeper.status().sessionsSaves + keeper.status().retainedSaves,
                        keeper.status().saves);
    }
    {
        // Not paced (the default): every change written at once, as before.
        MqttBrokerKeeper keeper;
        Bench bench;
        ok(keeper.begin(bench.broker, storage, error), "a keeper without pacing starts from the paced one's copy");
        equal<uint32_t>("  the session put back", keeper.status().sessionsRestored, 1);
        equal<uint32_t>("  both retained messages put back", keeper.status().retainedRestored, 2);
        equal<uint32_t>("  no gap", keeper.status().sessionsGapMs, 0);
        bench.others.push_back([&] { keeper.poll(); });
        const int before = storage.saves["sessions"];
        Raw sub(bench);
        Raw::Packet ack;
        ok(sub.open() && sub.connect("kept-unit", false, 86400, 0, ack) && ack.sessionPresent &&
               sub.subscribe("again/#", MQ_QOS_1, 1),
           "  the client is back and subscribes");
        bench.poll();
        ok(storage.saves["sessions"] > before && !keeper.status().sessionsPending,
           "  written at the next poll, the clock not moved");
        const int retainedBefore = storage.saves["retained"];
        Raw pub(bench);
        ok(pub.open() && pub.connect("pub", true, 0, 0, ack) && rawPublish(pub, "plant/c", "3", true, 1),
           "  a retained message is published");
        g_handAt += keeper.retainedEveryMs;
        bench.poll();
        equal<int>("  written at the next look", storage.saves["retained"], retainedBefore + 1);
        sub.close();
        pub.close();
        bench.broker.end();
        keeper.end();
    }
}

// --- Passwords kept as hashes (mq_auth), checked in a program's own hook ---

std::string hexOf(const uint8_t* data, size_t length) { return mq_auth::toHex(data, length); }

void passwordHashes() {
    section("passwords kept as hashes: the published vectors, the stored forms");
    uint8_t out[64];
    mq_auth::sha256((const uint8_t*)"abc", 3, out);
    same("SHA-256 of \"abc\" (FIPS 180-2)", hexOf(out, 32),
         "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    const std::string jefe = "what do ya want for nothing?";
    mq_auth::hmacSha256((const uint8_t*)"Jefe", 4, (const uint8_t*)jefe.data(), jefe.size(), out);
    same("HMAC-SHA256 (RFC 4231 case 2)", hexOf(out, 32),
         "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
    mq_auth::pbkdf2Sha256((const uint8_t*)"passwd", 6, (const uint8_t*)"salt", 4, 1, out, 64);
    same("PBKDF2-HMAC-SHA256, 1 round, 64 bytes (RFC 7914 section 11)", hexOf(out, 64),
         "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc"
         "49ca9cccf179b645991664b39d77ef317c71b845b1e30bd509112041d3a19783");
    mq_auth::pbkdf2Sha256((const uint8_t*)"password", 8, (const uint8_t*)"salt", 4, 4096, out, 32);
    same("PBKDF2-HMAC-SHA256, 4096 rounds", hexOf(out, 32),
         "c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a");

    // A stored form made elsewhere (Python's hashlib.pbkdf2_hmac), checked here.
    const std::string made =
        "pbkdf2-sha256$4096$000102030405060708090a0b0c0d0e0f$"
        "8ab820f53e3732a65d766cae2e28dda1ccf556124f1303cf2b7495f46db09bd3";
    ok(mq_auth::verify(made, "plc-operator"), "a hash made by another tool is checked");
    ok(!mq_auth::verify(made, "plc-operatoR"), "  one letter different is refused");
    std::string tampered = made;
    tampered[tampered.size() - 1] = '4';
    ok(!mq_auth::verify(tampered, "plc-operator"), "  a changed hash is refused");
    ok(!mq_auth::verify("pbkdf2-sha256$0$000102030405060708090a0b0c0d0e0f$"
                        "8ab820f53e3732a65d766cae2e28dda1ccf556124f1303cf2b7495f46db09bd3", "plc-operator"),
       "  0 rounds is refused");
    ok(!mq_auth::verify("pbkdf2-sha256$10000001$00$00", "x"), "  more than 10,000,000 rounds is refused");
    ok(!mq_auth::verify("md5$00$00", "x") && !mq_auth::verify("", "") && !mq_auth::verify("plain", "plain"),
       "  a form it does not know is refused, a plain password too");

    const std::string chosen = mq_auth::hashChosen("Line 3 operator");
    ok(chosen.compare(0, 19, "pbkdf2-sha256$4096$") == 0 && chosen.size() == 19 + 32 + 1 + 64,
       "hashChosen: pbkdf2-sha256$4096$<16-byte salt>$<32-byte hash>");
    ok(mq_auth::verify(chosen, "Line 3 operator") && !mq_auth::verify(chosen, "Line 3 Operator"),
       "  checked: the right password only");
    ok(mq_auth::hashChosen("Line 3 operator") != chosen, "  a new salt each time");
    // A password is binary [V5:3.1.3.5]: nothing stops at a NUL.
    const std::string binary = mq_auth::hashChosen(std::string("ab\0cd", 5));
    ok(mq_auth::verify(binary, std::string("ab\0cd", 5)) && !mq_auth::verify(binary, "ab") &&
           !mq_auth::verify(binary, std::string("ab\0ce", 5)),
       "  a password with a NUL in it is checked whole");
    const std::string secret = mq_auth::generateSecret();
    equal<size_t>("generateSecret: 32 characters", secret.size(), 32);
    const std::string generated = mq_auth::hashGenerated(secret);
    ok(generated.compare(0, 7, "sha256$") == 0 && mq_auth::verify(generated, secret) &&
           !mq_auth::verify(generated, secret + "x"),
       "hashGenerated: sha256$<salt>$<hash>, checked");
    ok(mq_auth::verify(mq_auth::hashChosen("few", 2), "few"), "a chosen number of rounds is kept in the form");

    section("a broker's own hook checks a CONNECT against a kept hash");
    struct Hashed {
        std::map<std::string, std::string> users;   // user name: stored form
        static bool hook(void* context, const MqttBrokerRequest& request, uint8_t& reasonCode) {
            if (request.action != MqttBrokerAction::Connect) return true;
            const Hashed& self = *(const Hashed*)context;
            const auto found = self.users.find(std::string((const char*)request.userName.data, request.userName.length));
            if (found != self.users.end() &&
                mq_auth::verify(found->second, request.password.data, request.password.length)) {
                return true;
            }
            reasonCode = MQ_REASON_BAD_USER_NAME_OR_PASSWORD;
            return false;
        }
    } hashed;
    hashed.users["hmi"] = mq_auth::hashChosen("panel-pass");
    Bench bench;
    bench.broker.onAuthorise(&Hashed::hook, &hashed);
    Clients clients(bench);
    Client& wrong = clients.make("hmi-1");
    wrong.login("hmi", "panel-Pass");
    ok(!clients.connected(wrong, 1500), "a wrong password is refused");
    equal<int>("  0x86 Bad user name or password", wrong.mqtt.status().connectReasonCode, 0x86);
    Client& stranger = clients.make("hmi-2");
    stranger.login("nobody", "panel-pass");
    ok(!clients.connected(stranger, 1500), "an unknown user is refused");
    Client& right = clients.make("hmi-3");
    right.login("hmi", "panel-pass");
    ok(clients.connected(right), "the right one connects");
}

// A HOST'S STATE QUEUED IS NOT YET A HOST THAT HEARS: its SUBSCRIBE is still on
// its way, and a node's birth taken meanwhile passes it by. The order made
// certain here: the server reads nothing from when the STATE is queued.
// What a subscription's handler is owed, over sessions, with the answers
// late or lost.
struct Caller {
    MqttClient* client = nullptr;
    int calls = 0;
    bool last = false;                  // let go at its first call, as one that frees itself does
    std::vector<MqttResult> results;
    static void answered(void* context, MqttResult result, uint16_t) {
        Caller& self = *static_cast<Caller*>(context);
        self.calls++;
        self.results.push_back(result);
        if (self.last) {
            self.client->forgetCompletions(&self);
            delete &self;
        }
    }
};

void subscriptionsOverSessions() {
    check::section("a subscription's handler and its filter over sessions: answers late, links lost in between");
    for (const bool present : {false, true}) {
        const std::string kind = present ? " (the session kept)" : " (a new session)";
        check::ScriptedBroker peer;
        Client c("caller", peer.port());
        if (present) c.persistent(600);
        const auto until = [&](const std::function<bool()>& done) {
            return check::until(done, [&] { peer.poll(); c.mqtt.poll(); }, 5000);
        };
        const auto again = [&] {
            peer.drop();
            if (!until([&] { return !c.mqtt.isConnected(); })) return false;
            peer.remembers = present;
            const int before = peer.connects;
            c.mqtt.connect();
            return until([&] { return peer.connects > before && c.mqtt.isConnected(); });
        };
        // What was asked settles: nothing more in a while.
        const auto settled = [&] {
            const auto stop = std::chrono::steady_clock::now() + std::chrono::milliseconds(60);
            while (std::chrono::steady_clock::now() < stop) { peer.poll(); c.mqtt.poll(); }
        };
        const auto count = [&](const std::string& what) {
            return (int)std::count(peer.asked.begin(), peer.asked.end(), what);
        };
        c.start();
        ok(until([&] { return c.mqtt.isConnected(); }), "connected" + kind);

        // Its handler called at each session the filter is asked of.
        Caller kept;
        peer.answer = false;
        c.mqtt.subscribe("kept", MQ_QOS_1, &Caller::answered, &kept);
        ok(until([&] { return peer.wasAsked("+kept"); }) && kept.calls == 0, "  asked, not answered yet");
        ok(again() && until([&] { return peer.wasAsked("+kept"); }), "  the link lost: asked again");
        settled();
        equal<int>("  once", count("+kept"), 1);
        peer.answer = true;
        ok(until([&] { return !kept.results.empty() && kept.results.back() == MqttResult::Ok; }), "  and answered to the same caller");

        // One that lets go at its first call is not called again.
        Caller* once = new Caller;
        once->client = &c.mqtt;
        once->last = true;
        peer.answer = false;
        c.mqtt.subscribe("once", MQ_QOS_1, &Caller::answered, once);
        ok(until([&] { return peer.wasAsked("+once"); }), "one that frees itself at its first call");
        peer.answer = true;
        ok(again(), "  the link lost before the answer");
        settled();
        ok(again(), "  and once more: never called with what it freed");

        // Unsubscribed is unsubscribed, answered or not.
        c.mqtt.subscribe("gone", MQ_QOS_1);
        until([&] { return peer.wasAsked("+gone"); });
        settled();
        peer.answer = false;
        c.mqtt.unsubscribe("gone");
        ok(until([&] { return peer.wasAsked("-gone"); }), "unsubscribed, the link lost before the answer");
        ok(again(), "  connected again");
        settled();
        ok(!peer.wasAsked("+gone"), "  not subscribed again");
        peer.answer = true;
        settled();

        // Unsubscribed while its SUBSCRIBE is unanswered.
        peer.answer = false;
        c.mqtt.subscribe("brief", MQ_QOS_1);
        until([&] { return peer.wasAsked("+brief"); });
        c.mqtt.unsubscribe("brief");
        until([&] { return peer.wasAsked("-brief"); });
        ok(again(), "unsubscribed before its SUBSCRIBE was answered, the link lost");
        settled();
        ok(!peer.wasAsked("+brief"), "  not subscribed again");

        // Unsubscribed and subscribed again before the answers: it stands.
        c.mqtt.subscribe("back", MQ_QOS_1);
        c.mqtt.unsubscribe("back");
        c.mqtt.subscribe("back", MQ_QOS_1);
        ok(until([&] { return count("+back") == 2; }), "unsubscribed and subscribed again");
        ok(again(), "  the link lost before any answer");
        settled();
        ok(!peer.asked.empty() && count("+back") == 1 && count("-back") == 0, "  subscribed, and not taken back");
        peer.answer = true;
        settled();
        peer.remembers = false;
        ok(again() && until([&] { return peer.connects > 0; }), "  a link lost again");
        settled();
        ok(present || count("+back") == 1, "  still subscribed");
        c.mqtt.end();
    }
}

// More conclusions at once than one pass gives: the rest wait for the next,
// where forgetCompletions() finds them as well.
void forgottenWhileOwed() {
    check::section("a caller let go while it is still owed answers is not called with them");
    check::ScriptedBroker peer;
    peer.answer = false;
    Client c("owed", peer.port());
    struct Owner {
        MqttClient* client;
        int calls = 0;
        int* all;
        std::vector<Owner*>* rest;
        static void told(void* context, MqttResult, uint16_t) {
            Owner& self = *static_cast<Owner*>(context);
            (*self.all)++;
            std::vector<Owner*>& rest = *self.rest;
            if (&self != rest.front()) return;
            // The first one told, from inside: every publish concludes now, and is owed.
            if (self.calls++ == 0) self.client->end();
        }
        static void letGo(void* context, MqttResult, uint16_t) {
            Owner& self = *static_cast<Owner*>(context);
            std::vector<Owner*>& rest = *self.rest;
            for (size_t i = 1; i < rest.size(); i++) {
                self.client->forgetCompletions(rest[i]);
                delete rest[i];
            }
            rest.resize(1);
            (*self.all)++;
        }
    };
    int all = 0;
    std::vector<Owner*> owners;
    c.start();
    ok(check::until([&] { return c.mqtt.isConnected(); }, [&] { peer.poll(); c.mqtt.poll(); }), "connected");
    // The first told ends the client; 64 more are told in that pass; the 66th,
    // at the next, lets go of all those after it.
    Owner first{&c.mqtt, 0, &all, &owners}, chief{&c.mqtt, 0, &all, &owners};
    std::vector<Owner*> filler;
    owners.push_back(&first);
    const auto ask = [&](Owner* who, MqttCompletionFn fn, int n) {
        c.mqtt.subscribe(("owed/" + std::to_string(n)).c_str(), MQ_QOS_1, fn, who);
    };
    int n = 0;
    ask(&first, &Owner::told, n++);
    for (int i = 0; i < 64; i++) {
        filler.push_back(new Owner{&c.mqtt, 0, &all, &owners});
        ask(filler.back(), &Owner::told, n++);
    }
    ask(&chief, &Owner::letGo, n++);
    for (int i = 0; i < 20; i++) {
        owners.push_back(new Owner{&c.mqtt, 0, &all, &owners});
        ask(owners.back(), &Owner::told, n++);
    }
    c.mqtt.end();
    equal<int>("told: the 65 before it and itself, none it let go", all, 66);
    equal<size_t>("  let go", owners.size(), 1);
    for (Owner* one : filler) delete one;
}

void sparkplugHostAnnounced() {
    check::section("a Sparkplug host: announced once the server has taken its subscriptions and its STATE");
    Bench bench;
    Clients clients(bench);
    Client& node = clients.make("node");
    ok(clients.connected(node), "a client connects");
    MqttSparkplugHost host;
    host.hostId("announced");
    host.watch("plants");
    host.server("127.0.0.1", bench.port());
    ok(host.connect() && check::until([&] { return host.isBorn(); }, [&] { bench.poll(); host.poll(); }, 5000),
       "its STATE queued: born");
    ok(!host.isAnnounced(), "  not announced: the server has not read it");
    const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (std::chrono::steady_clock::now() < until) host.poll();
    ok(host.isBorn() && !host.isAnnounced(), "  nor by the time that passes");
    ok(check::until([&] { return host.isAnnounced(); }, [&] { bench.poll(); host.poll(); }, 5000),
       "the server answers: announced");
}
} // namespace

int main() {
    publishAndSubscribe();
    retained();
    wills();
    sessions();
    shared();
    logins();
    version311();
    redeliveredWithDup();
    noMatchingSubscribers();
    keepAlive();
    malformed();
    stampsAfterNow();
    keptAcrossRestart();
    keptCopyDamaged();
    keptPaced();
    passwordHashes();
    sparkplugHostAnnounced();
    subscriptionsOverSessions();
    forgottenWhileOwed();
    return check::report("broker_tests");
}
