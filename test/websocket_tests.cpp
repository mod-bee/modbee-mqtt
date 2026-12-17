// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

// MQTT OVER WEBSOCKETS [V5:6] [RFC6455], the broker's end, over real TCP (and
// TLS where an engine is compiled in) on loopback: the accept key against
// RFC 6455's own example, the upgrade and its refusals, masked and fragmented
// frames, ping and pong, close - and MQTT through all of it, with an ordinary
// TCP client on the same broker.

#include "TestClient.h"

#include <memory>
#include <vector>

using check::equal;
using check::ok;
using check::same;
using check::section;
using check::span;
using check::text;

namespace {

struct Bench {
    MqttBrokerConfig config;
    MqttTcpListener tcp;          // ordinary MQTT
    MqttTcpListener wsInner;      // under the WebSocket listener
#if MQTT_TLS_SOCKETS
    MqttIdentity identity;
    MqttTlsListener tlsInner;
#endif
    std::unique_ptr<MqttWebSocketListener> ws;
    MqttBroker broker;
    std::vector<std::function<void()>> others;

    explicit Bench(bool tls = false, const char* path = "") {
        config.maxConnections = 32;
        config.maxSessions = 64;
        config.receiveBufferSize = 300000;
        config.transmitBufferSize = 300000;
        config.maximumPacketSize = 300000;
        tcp.configure("127.0.0.1", 0, 16);
        tcp.begin();
        MqttListener* inner = &wsInner;
#if MQTT_TLS_SOCKETS
        if (tls) {
            identity.setCommonName("localhost");
            identity.generate();
            tlsInner.configure("127.0.0.1", 0, 16);
            tlsInner.useCertificate(identity.certificatePem().c_str(), identity.privateKeyPem().c_str());
            inner = &tlsInner;
        } else
#endif
        {
            (void)tls;
            wsInner.configure("127.0.0.1", 0, 16);
        }
        ws.reset(new MqttWebSocketListener(*inner));
        ws->setPath(path);
        ws->begin();
        broker.begin(config);
        broker.addListener(tcp);
        broker.addListener(*ws);
    }
    ~Bench() { broker.end(); }
    uint16_t wsPort() const {
#if MQTT_TLS_SOCKETS
        if (tlsInner.isListening()) return tlsInner.boundPort();
#endif
        return wsInner.boundPort();
    }
    void poll() {
        broker.poll();
        for (auto& other : others) other();
    }
    bool until(const std::function<bool()>& done, int ms = 5000) {
        return check::until(done, [this] { poll(); }, ms);
    }
};

// A WebSocket client by hand, over a plain or a TLS transport.
struct Peer {
    Bench& bench;
    MqttTcpTransport plain;
#if MQTT_TLS_SOCKETS
    MqttTlsTransport secure;
#endif
    MqttTransport* link = &plain;
    std::vector<uint8_t> in;
    MqttCodecV5 codec;
    std::string response;   // the upgrade's answer

    struct Frame {
        uint8_t opcode = 0xFF;
        bool fin = false, masked = false;
        std::vector<uint8_t> payload;
    };

    Peer(Bench& b, bool tls = false) : bench(b) {
#if MQTT_TLS_SOCKETS
        if (tls) {
            secure.configure("127.0.0.1", b.wsPort());
            secure.setInsecureNoCertificateValidation();
            link = &secure;
            return;
        }
#endif
        (void)tls;
        plain.configure("127.0.0.1", b.wsPort());
    }

    bool open() {
        link->begin();
        return bench.until([&] { return link->isConnected(); }, 3000);
    }
    void sendBytes(const std::string& bytes) {
        size_t sent = 0;
        bench.until([&] {
            sent += link->write((const uint8_t*)bytes.data() + sent, bytes.size() - sent);
            return sent >= bytes.size();
        }, 3000);
    }
    void pull() {
        uint8_t chunk[4096];
        size_t n;
        while ((n = link->read(chunk, sizeof chunk)) > 0) in.insert(in.end(), chunk, chunk + n);
    }
    // Sends an upgrade request with `extra` header lines, and reads the answer.
    bool upgrade(const std::string& extra, const std::string& target = "/mqtt") {
        sendBytes("GET " + target + " HTTP/1.1\r\nHost: 127.0.0.1\r\n" + extra + "\r\n");
        bench.until([&] {
            pull();
            const std::string got(in.begin(), in.end());
            const size_t end = got.find("\r\n\r\n");
            if (end == std::string::npos) return false;
            response = got.substr(0, end + 4);
            in.erase(in.begin(), in.begin() + (long)(end + 4));
            return true;
        }, 3000);
        return response.compare(0, 12, "HTTP/1.1 101") == 0;
    }
    static std::string standard(const std::string& protocol = "mqtt") {
        return "Upgrade: websocket\r\nConnection: keep-alive, Upgrade\r\n"
               "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n" +
               (protocol.empty() ? std::string() : "Sec-WebSocket-Protocol: " + protocol + "\r\n");
    }
    // A frame as a browser sends it: masked.
    void frame(uint8_t opcode, bool fin, const std::vector<uint8_t>& payload, bool masked = true) {
        std::string out;
        out += (char)((fin ? 0x80 : 0) | opcode);
        const uint8_t m = masked ? 0x80 : 0;
        if (payload.size() < 126) {
            out += (char)(m | payload.size());
        } else if (payload.size() <= 0xFFFF) {
            out += (char)(m | 126);
            out += (char)(payload.size() >> 8);
            out += (char)(payload.size() & 0xFF);
        } else {
            out += (char)(m | 127);
            for (int i = 0; i < 8; i++) out += (char)((uint64_t)payload.size() >> (56 - 8 * i));
        }
        const uint8_t key[4] = {0x37, 0xFA, 0x21, 0x3D};
        if (masked) out.append((const char*)key, 4);
        for (size_t i = 0; i < payload.size(); i++) out += (char)(masked ? payload[i] ^ key[i & 3] : payload[i]);
        sendBytes(out);
    }
    // The next whole frame from the broker.
    bool next(Frame& f, int ms = 3000) {
        bool found = false;
        bench.until([&] {
            pull();
            if (in.size() < 2) return false;
            size_t length = in[1] & 0x7F, header = 2;
            if (length == 126) {
                if (in.size() < 4) return false;
                length = (size_t)in[2] << 8 | in[3];
                header = 4;
            } else if (length == 127) {
                if (in.size() < 10) return false;
                length = 0;
                for (int i = 0; i < 8; i++) length = length << 8 | in[2 + i];
                header = 10;
            }
            if (in.size() < header + length) return false;
            f.fin = (in[0] & 0x80) != 0;
            f.opcode = in[0] & 0x0F;
            f.masked = (in[1] & 0x80) != 0;
            f.payload.assign(in.begin() + (long)header, in.begin() + (long)(header + length));
            in.erase(in.begin(), in.begin() + (long)(header + length));
            found = true;
            return true;
        }, ms);
        return found;
    }
    std::vector<uint8_t> encode(const MqttPacket& packet) {
        std::vector<uint8_t> bytes(codec.size(packet));
        size_t written = 0;
        codec.encode(bytes.data(), bytes.size(), packet, written);
        bytes.resize(written);
        return bytes;
    }
    static MqttPacket connectPacket(const std::string& id) {
        MqttPacket p;
        p.header.type = MQ_PKT_CONNECT;
        p.connect.version = MqttVersion::V5;
        p.connect.clientId = span(id);
        p.connect.cleanStart = true;
        return p;
    }
    // MQTT packets out of binary frames, however they were split.
    std::vector<uint8_t> stream;
    bool packet(uint8_t& type, MqttPacket& p, int ms = 3000) {
        const auto start = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() - start < std::chrono::milliseconds(ms)) {
            MqttFixedHeader header;
            if (!stream.empty() && mq_decodeFixedHeader(stream.data(), stream.size(), header) == MqttError::None &&
                stream.size() >= header.packetSize()) {
                type = header.type;
                held.assign(stream.begin(), stream.begin() + (long)header.packetSize());
                const bool decoded = codec.decode(header, held.data() + header.headerLength,
                                                  header.remainingLength, p) == MqttError::None;
                stream.erase(stream.begin(), stream.begin() + (long)header.packetSize());
                return decoded;
            }
            Frame f;
            if (!next(f, 200)) continue;
            if (f.opcode == 0x2 || f.opcode == 0x0) stream.insert(stream.end(), f.payload.begin(), f.payload.end());
        }
        return false;
    }
    std::vector<uint8_t> held;   // the last packet's bytes: spans point into them
    bool closedByBroker(int ms = 3000) {
        return bench.until([&] {
            pull();
            return link->peerClosed() || !link->isConnected();
        }, ms);
    }
};

std::vector<uint8_t> bytes(const std::string& s) { return std::vector<uint8_t>(s.begin(), s.end()); }

uint16_t closeCode(const Peer::Frame& f) {
    return f.payload.size() >= 2 ? (uint16_t)(f.payload[0] << 8 | f.payload[1]) : 0;
}

// =============================================================================

void vectors() {
    section("SHA-1, base64 and the accept key");
    uint8_t digest[20];
    mq_ws::sha1((const uint8_t*)"abc", 3, digest);
    same("  SHA-1(\"abc\"), RFC 3174's first test", mq_ws::base64(digest, 20), "qZk+NkcGgWq6PiVxeFDCbJzQ2J0=");
    const std::string million(1000000, 'a');
    mq_ws::sha1((const uint8_t*)million.data(), million.size(), digest);
    same("  SHA-1 of a million 'a', RFC 3174's third", mq_ws::base64(digest, 20), "NKqXPNTE2qT2Husr260nMWU0AW8=");
    const std::string fifty6 = "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
    mq_ws::sha1((const uint8_t*)fifty6.data(), fifty6.size(), digest);
    same("  SHA-1 of 56 bytes, two blocks of padding", mq_ws::base64(digest, 20), "hJg+RBw70m66rkqh+VEp5eVGcPE=");
    same("  base64 \"\"", mq_ws::base64((const uint8_t*)"", 0), "");
    same("  base64 \"f\"", mq_ws::base64((const uint8_t*)"f", 1), "Zg==");
    same("  base64 \"fo\"", mq_ws::base64((const uint8_t*)"fo", 2), "Zm8=");
    same("  base64 \"foobar\", RFC 4648 10", mq_ws::base64((const uint8_t*)"foobar", 6), "Zm9vYmFy");
    same("  RFC 6455 1.3: the key \"dGhlIHNhbXBsZSBub25jZQ==\" is accepted as", mq_ws::acceptFor("dGhlIHNhbXBsZSBub25jZQ=="),
         "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    ok(mq_ws::validKey("dGhlIHNhbXBsZSBub25jZQ=="), "  a 16-byte key is valid");
    ok(!mq_ws::validKey("dGhlIHNhbXBsZQ=="), "  a 10-byte key is not");
    ok(!mq_ws::validKey("dGhlIHNhbXBsZSBub25j*Q=="), "  nor one that is not base64");
}

void upgradeAndMqtt(bool tls) {
    section(tls ? "wss://: MQTT through a WebSocket over TLS" : "ws://: MQTT through a WebSocket");
    Bench bench(tls);
    Peer a(bench, tls);
    ok(a.open(), "  the connection opens");
    ok(a.upgrade(Peer::standard("mqttv3.1, mqtt")), "  the upgrade is answered 101");
    ok(a.response.find("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n") != std::string::npos,
       "  with RFC 6455's accept key");
    ok(a.response.find("Sec-WebSocket-Protocol: mqtt\r\n") != std::string::npos,
       "  and the subprotocol \"mqtt\" [MQTT-6.0.0-4]");

    // CONNECT split across two fragments, with a Ping between them - a control
    // frame may come inside a fragmented message [RFC6455:5.4].
    const std::vector<uint8_t> connect = a.encode(Peer::connectPacket("browser"));
    const size_t half = connect.size() / 2;
    a.frame(0x2, false, std::vector<uint8_t>(connect.begin(), connect.begin() + (long)half));
    a.frame(0x9, true, bytes("are you there"));
    a.frame(0x0, true, std::vector<uint8_t>(connect.begin() + (long)half, connect.end()));
    Peer::Frame f;
    ok(a.next(f) && f.opcode == 0xA && std::string(f.payload.begin(), f.payload.end()) == "are you there" && !f.masked,
       "  a Ping is answered with a Pong carrying its payload, unmasked");
    uint8_t type = 0;
    MqttPacket p;
    ok(a.packet(type, p) && type == MQ_PKT_CONNACK && p.connack.reasonCode == 0,
       "  a CONNECT in two fragments is accepted (CONNACK 0)");

    // SUBSCRIBE and its SUBACK.
    MqttPacket sub;
    sub.header.type = MQ_PKT_SUBSCRIBE;
    sub.header.flags = 0x02;
    sub.subscribe.packetId = 7;
    const std::string filter = "hmi/#";
    sub.subscribe.filters[0].filter = span(filter);
    sub.subscribe.filters[0].options = MQ_QOS_1;
    sub.subscribe.count = 1;
    a.frame(0x2, true, a.encode(sub));
    ok(a.packet(type, p) && type == MQ_PKT_SUBACK && p.suback.packetId == 7, "  SUBSCRIBE is answered SUBACK");

    // An ordinary TCP client on the same broker publishes; the browser hears it.
    check::Fleet fleet(bench.tcp.boundPort());
    bench.others.push_back([&] { for (auto& c : fleet.all) c->mqtt.poll(); });
    check::Client& plc = fleet.make("plc");
    plc.subscribe("plc/#", MQ_QOS_1);
    plc.start();
    ok(bench.until([&] { return plc.mqtt.isConnected() && plc.subscribed == 1; }), "  a TCP client connects beside it");
    const std::string big(70000, 'x');   // a 64-bit length on the way out
    plc.publish("hmi/temperature", "21.5", MQ_QOS_1);
    plc.publish("hmi/big", big, MQ_QOS_0);
    // Two topics, two QoS: the order between them is not the broker's to keep.
    std::string smallOne, largeOne;   // not small: <windows.h> defines it
    for (int i = 0; i < 2 && a.packet(type, p) && type == MQ_PKT_PUBLISH; i++) {
        if (text(p.publish.topic) == "hmi/temperature") smallOne = text(p.publish.payload);
        if (text(p.publish.topic) == "hmi/big") largeOne = text(p.publish.payload);
        if (p.publish.qos == MQ_QOS_1) {
            MqttPacket ack;
            ack.header.type = MQ_PKT_PUBACK;
            ack.ack.packetId = p.publish.packetId;
            a.frame(0x2, true, a.encode(ack));
        }
    }
    ok(smallOne == "21.5", "  the browser receives the TCP client's PUBLISH");
    ok(largeOne == big, "  and a 70,000-byte one, in a frame with a 64-bit length");

    // The browser publishes, in one frame with a 16-bit length, two packets in it.
    MqttPacket pub;
    pub.header.type = MQ_PKT_PUBLISH;
    const std::string topic = "plc/setpoint", payload(300, 's');
    pub.publish.topic = span(topic);
    pub.publish.payload = span(payload);
    std::vector<uint8_t> two = a.encode(pub);
    const std::vector<uint8_t> again = two;
    two.insert(two.end(), again.begin(), again.end());
    a.frame(0x2, true, two);
    ok(bench.until([&] { return plc.got.size() == 2; }) && plc.got[0].topic == topic && plc.got[1].payload == payload,
       "  two PUBLISHes in one frame both reach the TCP client [MQTT-6.0.0-2]");

    // A Close is answered with a Close and the code echoed.
    std::vector<uint8_t> normal = {0x03, 0xE8};
    a.frame(0x8, true, normal);
    ok(a.next(f) && f.opcode == 0x8 && closeCode(f) == 1000, "  a Close is answered with a Close, code 1000");
    ok(a.closedByBroker(), "  and the connection ends");
    bench.others.clear();
}

void refusals() {
    section("refused upgrades");
    {
        Bench bench(false, "/mqtt");
        Peer a(bench);
        a.open();
        ok(!a.upgrade(Peer::standard(), "/other") && a.response.compare(0, 12, "HTTP/1.1 404") == 0,
           "  a path that is not the broker's: 404");
        Peer b(bench);
        b.open();
        ok(b.upgrade(Peer::standard(), "/mqtt?x=1"), "  the broker's path with a query: 101");
    }
    Bench bench;
    Peer a(bench);
    a.open();
    ok(!a.upgrade("Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n") &&
           a.response.compare(0, 12, "HTTP/1.1 400") == 0,
       "  no Sec-WebSocket-Key: 400");
    ok(a.closedByBroker(), "  and the connection ends");
    Peer b(bench);
    b.open();
    ok(!b.upgrade("Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                  "Sec-WebSocket-Version: 8\r\n") &&
           b.response.compare(0, 12, "HTTP/1.1 426") == 0 &&
           b.response.find("Sec-WebSocket-Version: 13\r\n") != std::string::npos,
       "  version 8: 426, naming version 13");
    Peer c(bench);
    c.open();
    ok(!c.upgrade("Connection: close\r\n") && c.response.compare(0, 12, "HTTP/1.1 400") == 0,
       "  a plain HTTP GET: 400");
    Peer d(bench);
    d.open();
    ok(d.upgrade(Peer::standard("")) && d.response.find("Sec-WebSocket-Protocol") == std::string::npos,
       "  no subprotocol offered: 101 without one, as RFC 6455 4.2.2 allows");
}

void protocolErrors() {
    section("frames a server must refuse");
    Bench bench;
    Peer::Frame f;
    {
        Peer a(bench);
        a.open();
        a.upgrade(Peer::standard());
        a.frame(0x2, true, a.encode(Peer::connectPacket("x")), false);
        ok(a.next(f) && f.opcode == 0x8 && closeCode(f) == 1002, "  an unmasked frame: Close 1002 [RFC6455:5.1]");
        ok(a.closedByBroker(), "  and the connection ends");
    }
    {
        Peer a(bench);
        a.open();
        a.upgrade(Peer::standard());
        a.frame(0x1, true, bytes("{\"hello\":1}"));
        ok(a.next(f) && f.opcode == 0x8 && closeCode(f) == 1003, "  a text frame: Close 1003 [MQTT-6.0.0-1]");
    }
    {
        Peer a(bench);
        a.open();
        a.upgrade(Peer::standard());
        a.frame(0x0, true, bytes("stray"));
        ok(a.next(f) && f.opcode == 0x8 && closeCode(f) == 1002, "  a continuation with nothing to continue: 1002");
    }
    {
        Peer a(bench);
        a.open();
        a.upgrade(Peer::standard());
        a.frame(0x9, false, bytes("p"));
        ok(a.next(f) && f.opcode == 0x8 && closeCode(f) == 1002, "  a fragmented Ping: 1002");
    }
}

} // namespace

int main() {
    vectors();
    upgradeAndMqtt(false);
#if MQTT_TLS_SOCKETS
    upgradeAndMqtt(true);
#else
    section("wss:// not tested: no TLS engine in this build");
#endif
    refusals();
    protocolErrors();
    return check::report("websocket_tests");
}
