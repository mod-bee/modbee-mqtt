// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

#pragma once

// =============================================================================
// MQTT OVER WEBSOCKETS, THE ACCEPTING END
// =============================================================================
//
// A browser cannot open a TCP socket; it can open a WebSocket. [V5:6] says how
// MQTT rides one: binary data frames only [MQTT-6.0.0-1], a packet may span
// frames and a frame may hold several packets [MQTT-6.0.0-2], and the
// subprotocol is "mqtt" [MQTT-6.0.0-3] [MQTT-6.0.0-4]. RFC 6455 says the rest:
// the HTTP Upgrade, Sec-WebSocket-Accept, masking, fragmentation, ping, pong
// and close.
//
// A WRAPPER, NOT ANOTHER SOCKET. MqttWebSocketListener sits on any other
// listener - an MqttTcpListener for ws://, an MqttTlsListener for wss:// - and
// each connection it hands out sits on the connection that listener accepted.
// The socket, the TLS, the pool and its limits stay where they already are;
// this file adds only the framing. The broker cannot tell it from any other
// listener, which is the point of MqttListener.
//
// NOTHING HERE BLOCKS. The handshake is read a piece at a time inside read(),
// the way MqttAcceptedTlsTransport finishes its TLS handshake; isConnected()
// is true from the start and read() gives nothing until the upgrade is done.
// The broker's CONNECT timeout bounds a peer that never finishes it.
//
// WRITES COST NO COPY. Server-to-client frames are never masked [RFC6455:5.1],
// so a write is a frame header followed by the caller's own bytes, and a
// partial write leaves the frame open for the next call - which, by the
// transport contract, begins with the bytes that were not taken.
//
// Host only, as MqttTcpListener is: a board's server class has no listener
// underneath to wrap.

#include "../MqttFeatures.h"
#include "../MqttListener.h"
#include "../MqttTransport.h"

#if defined(MQTT_PLATFORM_HOST)

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace mq_ws {

// SHA-1 [RFC3174] over `data`, into 20 bytes. For Sec-WebSocket-Accept only,
// where RFC 6455 names it; it proves nothing about anybody.
void sha1(const uint8_t* data, size_t length, uint8_t out[20]);

// Base64 [RFC4648:4], with padding.
std::string base64(const uint8_t* data, size_t length);

// Sec-WebSocket-Accept for a Sec-WebSocket-Key [RFC6455:4.2.2]: the key and
// the fixed GUID, SHA-1, base64.
std::string acceptFor(const std::string& key);

// Whether `key` is base64 of 16 bytes, as a Sec-WebSocket-Key must be
// [RFC6455:4.1].
bool validKey(const std::string& key);

} // namespace mq_ws

// What a listener tells each connection it hands out.
struct MqttWebSocketOptions {
    // The request path a client must ask for, such as "/mqtt". Empty: any.
    std::string path;
};

// One WebSocket connection over a connection somebody else accepted.
class MqttWebSocketTransport : public MqttTransport {
public:
    MqttWebSocketTransport() = default;

    MqttWebSocketTransport(const MqttWebSocketTransport&) = delete;
    MqttWebSocketTransport& operator=(const MqttWebSocketTransport&) = delete;

    // Wraps `inner`, which the caller keeps owning, from its first byte.
    void adopt(MqttTransport* inner, const MqttWebSocketOptions* options);

    // Sends a Close if the connection is open and nothing is half-sent, and
    // forgets the inner transport, which is handed back to the caller.
    MqttTransport* detach();
    MqttTransport* inner() const { return _inner; }

    bool begin() override { return _inner != nullptr && _inner->begin(); }
    void end() override;
    size_t readable() override;
    size_t read(uint8_t* into, size_t length) override;
    size_t write(const uint8_t* buffer, size_t length) override;
    bool isConnected() const override;
    int waitHandle() const override { return _inner ? _inner->waitHandle() : -1; }
    bool hasBufferedInput() const override;
    bool peerClosed() const override;
    const char* peerName() const override { return _inner ? _inner->peerName() : ""; }
    const char* peerCertificateName() const override { return _inner ? _inner->peerCertificateName() : ""; }
    const char* peerCertificateFingerprint() const override {
        return _inner ? _inner->peerCertificateFingerprint() : "";
    }
    // The inner transport's (a TLS handshake that failed), else why the
    // WebSocket upgrade was refused.
    const char* handshakeFailure() const override;

    // Whether the upgrade has completed. Diagnostics and tests.
    bool upgraded() const { return _state == State::Open || _state == State::Closing; }

    // Why the connection was failed, in RFC 6455's words. Empty until then.
    const std::string& lastError() const { return _lastError; }

    // The subprotocol the upgrade agreed: "mqtt", "mqttv3.1", or empty when
    // the client offered neither (RFC 6455 then leaves it to the client).
    const std::string& subprotocol() const { return _subprotocol; }

private:
    enum class State : uint8_t { Idle, Handshake, Open, Closing, Closed };

    MqttTransport* _inner = nullptr;
    const MqttWebSocketOptions* _options = nullptr;
    State _state = State::Idle;
    bool _failed = false;          // isConnected() false from now on
    bool _closeSent = false;
    std::string _lastError;
    std::string _handshakeFailure;
    std::string _subprotocol;

    // Bytes read from the inner transport and not yet taken: the request,
    // then frame headers and control frames. A data frame's payload is read
    // straight into the caller's buffer whenever nothing is held here.
    std::vector<uint8_t> _in;
    size_t _inHead = 0;
    size_t _inTail = 0;

    // The frame being read.
    bool _inFrame = false;
    uint64_t _payloadLeft = 0;
    uint8_t _mask[4] = {0, 0, 0, 0};
    uint8_t _maskAt = 0;
    bool _messageOpen = false;     // a binary message whose last fragment has not come

    // The response to the upgrade, pongs and Close: sent between data frames,
    // never inside one.
    std::string _control;
    size_t _controlSent = 0;

    // The data frame being written.
    uint8_t _header[10] = {0};
    uint8_t _headerLength = 0;
    uint8_t _headerSent = 0;
    uint64_t _frameLeft = 0;

    void reset();
    size_t buffered() const { return _inTail - _inHead; }
    bool fill();
    void handshake();
    void refuse(const char* status, const char* why, const char* extraHeaders = "");
    bool flushControl();
    bool frameOpen() const { return _headerSent < _headerLength || _frameLeft > 0; }
    // Reads headers and control frames until a data frame's payload is next.
    // False when that needs bytes that have not come, or the connection ended.
    bool advance();
    void sendClose(uint16_t code);
    void fail(uint16_t code, const char* why);
};

class MqttWebSocketListener : public MqttListener {
public:
    // `inner` is the listener whose connections are upgraded: configured,
    // and begun by begin() below.
    explicit MqttWebSocketListener(MqttListener& inner) : _inner(inner) {}
    ~MqttWebSocketListener() override = default;

    MqttWebSocketListener(const MqttWebSocketListener&) = delete;
    MqttWebSocketListener& operator=(const MqttWebSocketListener&) = delete;

    // The request path a client must ask for ("/mqtt"); a request for any
    // other is answered 404. Empty, the default: any path.
    void setPath(const char* path) { _options.path = path ? path : ""; }

    bool begin() override { return _inner.begin(); }
    void end() override { _inner.end(); }
    MqttTransport* accept() override;
    void release(MqttTransport* transport) override;
    bool isListening() const override { return _inner.isListening(); }
    int waitHandle() const override { return _inner.waitHandle(); }
    size_t capacityRemaining() const override { return _inner.capacityRemaining(); }
#if MQTT_LISTENER_POOLS
    MqttConnectionPool* connectionPool() const override { return _inner.connectionPool(); }
    bool isSecure() const override { return _inner.isSecure(); }
    const char* onlyLogin() const override { return _inner.onlyLogin(); }
#endif

    // Connections handed out and not yet released.
    size_t active() const { return _index.size(); }

private:
    MqttListener& _inner;
    MqttWebSocketOptions _options;
    std::vector<std::unique_ptr<MqttWebSocketTransport>> _pool;
    std::vector<size_t> _free;
    std::unordered_map<const MqttTransport*, size_t> _index;
};

#endif // MQTT_PLATFORM_HOST
