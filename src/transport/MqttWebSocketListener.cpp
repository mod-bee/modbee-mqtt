// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

#include "MqttWebSocketListener.h"

#if defined(MQTT_PLATFORM_HOST)

#include <algorithm>
#include <cstring>
#include <map>

// =============================================================================
// SHA-1 AND BASE64, FOR THE ACCEPT KEY
// =============================================================================

namespace mq_ws {

namespace {

inline uint32_t rotl(uint32_t value, int bits) { return (value << bits) | (value >> (32 - bits)); }

void sha1Block(uint32_t h[5], const uint8_t block[64]) {
    uint32_t w[80];
    for (int i = 0; i < 16; i++) {
        w[i] = (uint32_t)block[i * 4] << 24 | (uint32_t)block[i * 4 + 1] << 16 | (uint32_t)block[i * 4 + 2] << 8 |
               (uint32_t)block[i * 4 + 3];
    }
    for (int i = 16; i < 80; i++) w[i] = rotl(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
    uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4];
    for (int i = 0; i < 80; i++) {
        uint32_t f, k;
        if (i < 20) {
            f = (b & c) | (~b & d);
            k = 0x5A827999;
        } else if (i < 40) {
            f = b ^ c ^ d;
            k = 0x6ED9EBA1;
        } else if (i < 60) {
            f = (b & c) | (b & d) | (c & d);
            k = 0x8F1BBCDC;
        } else {
            f = b ^ c ^ d;
            k = 0xCA62C1D6;
        }
        const uint32_t t = rotl(a, 5) + f + e + k + w[i];
        e = d;
        d = c;
        c = rotl(b, 30);
        b = a;
        a = t;
    }
    h[0] += a;
    h[1] += b;
    h[2] += c;
    h[3] += d;
    h[4] += e;
}

const char kAlphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

// [RFC6455:1.3]
const char kGuid[] = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

} // namespace

void sha1(const uint8_t* data, size_t length, uint8_t out[20]) {
    uint32_t h[5] = {0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0};
    size_t at = 0;
    for (; at + 64 <= length; at += 64) sha1Block(h, data + at);
    uint8_t last[128] = {0};
    const size_t rest = length - at;
    if (rest) memcpy(last, data + at, rest);
    last[rest] = 0x80;
    const size_t blocks = rest + 9 <= 64 ? 1 : 2;
    const uint64_t bits = (uint64_t)length * 8;
    for (int i = 0; i < 8; i++) last[blocks * 64 - 1 - i] = (uint8_t)(bits >> (8 * i));
    for (size_t i = 0; i < blocks; i++) sha1Block(h, last + i * 64);
    for (int i = 0; i < 5; i++) {
        out[i * 4] = (uint8_t)(h[i] >> 24);
        out[i * 4 + 1] = (uint8_t)(h[i] >> 16);
        out[i * 4 + 2] = (uint8_t)(h[i] >> 8);
        out[i * 4 + 3] = (uint8_t)h[i];
    }
}

std::string base64(const uint8_t* data, size_t length) {
    std::string out;
    out.reserve((length + 2) / 3 * 4);
    for (size_t i = 0; i < length; i += 3) {
        const uint32_t n = (uint32_t)data[i] << 16 | (i + 1 < length ? (uint32_t)data[i + 1] << 8 : 0) |
                           (i + 2 < length ? (uint32_t)data[i + 2] : 0);
        out += kAlphabet[(n >> 18) & 63];
        out += kAlphabet[(n >> 12) & 63];
        out += i + 1 < length ? kAlphabet[(n >> 6) & 63] : '=';
        out += i + 2 < length ? kAlphabet[n & 63] : '=';
    }
    return out;
}

std::string acceptFor(const std::string& key) {
    const std::string joined = key + kGuid;
    uint8_t digest[20];
    sha1((const uint8_t*)joined.data(), joined.size(), digest);
    return base64(digest, sizeof digest);
}

bool validKey(const std::string& key) {
    // 16 bytes are 22 characters of base64 and two of padding.
    if (key.size() != 24 || key[22] != '=' || key[23] != '=') return false;
    for (size_t i = 0; i < 22; i++) {
        if (strchr(kAlphabet, key[i]) == nullptr || key[i] == '\0') return false;
    }
    return true;
}

} // namespace mq_ws

// =============================================================================
// THE CONNECTION
// =============================================================================

namespace {

// The longest upgrade request taken. A browser's is well under 1 kB; cookies
// for the page's origin come with it, which is what the rest is for.
const size_t kMaxRequest = 8192;

// What one fill() asks the inner transport for; a request, or headers and
// control frames, which never exceed 14 + 125 bytes.
const size_t kInSize = kMaxRequest;

std::string lower(std::string text) {
    for (auto& c : text) c = (char)tolower((unsigned char)c);
    return text;
}

std::string trim(const std::string& text) {
    size_t a = 0, b = text.size();
    while (a < b && (text[a] == ' ' || text[a] == '\t')) a++;
    while (b > a && (text[b - 1] == ' ' || text[b - 1] == '\t')) b--;
    return text.substr(a, b - a);
}

// The comma-separated tokens of a header value [RFC7230:7].
std::vector<std::string> tokens(const std::string& value) {
    std::vector<std::string> out;
    size_t at = 0;
    while (at <= value.size()) {
        size_t comma = value.find(',', at);
        if (comma == std::string::npos) comma = value.size();
        const std::string one = trim(value.substr(at, comma - at));
        if (!one.empty()) out.push_back(one);
        at = comma + 1;
    }
    return out;
}

bool hasToken(const std::string& value, const char* token, bool anyCase) {
    for (const auto& one : tokens(value)) {
        if (anyCase ? lower(one) == lower(token) : one == token) return true;
    }
    return false;
}

} // namespace

void MqttWebSocketTransport::reset() {
    _inner = nullptr;
    _options = nullptr;
    _state = State::Idle;
    _failed = false;
    _closeSent = false;
    _lastError.clear();
    _handshakeFailure.clear();
    _subprotocol.clear();
    _inHead = _inTail = 0;
    _inFrame = false;
    _payloadLeft = 0;
    _maskAt = 0;
    _messageOpen = false;
    _control.clear();
    _controlSent = 0;
    _headerLength = _headerSent = 0;
    _frameLeft = 0;
}

void MqttWebSocketTransport::adopt(MqttTransport* inner, const MqttWebSocketOptions* options) {
    reset();
    _inner = inner;
    _options = options;
    _state = inner ? State::Handshake : State::Idle;
    if (_in.size() < kInSize) _in.resize(kInSize);
}

MqttTransport* MqttWebSocketTransport::detach() {
    MqttTransport* inner = _inner;
    if (inner != nullptr && _state == State::Open) sendClose(1000);
    reset();
    return inner;
}

void MqttWebSocketTransport::end() {
    if (_inner == nullptr) return;
    if (_state == State::Open) sendClose(1000);
    _inner->end();
    _state = State::Closed;
}

bool MqttWebSocketTransport::isConnected() const {
    return _inner != nullptr && !_failed && _inner->isConnected();
}

bool MqttWebSocketTransport::peerClosed() const {
    return _inner == nullptr || _state == State::Closed || _inner->peerClosed();
}

const char* MqttWebSocketTransport::handshakeFailure() const {
    if (_inner != nullptr && _inner->handshakeFailure()[0] != '\0') return _inner->handshakeFailure();
    return _handshakeFailure.c_str();
}

bool MqttWebSocketTransport::fill() {
    if (_inHead == _inTail) _inHead = _inTail = 0;
    if (_inTail == _in.size() && _inHead > 0) {
        memmove(_in.data(), _in.data() + _inHead, buffered());
        _inTail -= _inHead;
        _inHead = 0;
    }
    if (_inTail == _in.size()) return false;
    const size_t got = _inner->read(_in.data() + _inTail, _in.size() - _inTail);
    _inTail += got;
    return got > 0;
}

bool MqttWebSocketTransport::flushControl() {
    while (_controlSent < _control.size()) {
        const size_t sent =
            _inner->write((const uint8_t*)_control.data() + _controlSent, _control.size() - _controlSent);
        if (sent == 0) return false;
        _controlSent += sent;
    }
    _control.clear();
    _controlSent = 0;
    return true;
}

void MqttWebSocketTransport::refuse(const char* status, const char* why, const char* extraHeaders) {
    _control = std::string("HTTP/1.1 ") + status + "\r\nConnection: close\r\nContent-Length: 0\r\n" + extraHeaders +
               "\r\n";
    _controlSent = 0;
    flushControl();   // once: the connection is ending either way
    _handshakeFailure = std::string("WebSocket upgrade refused: ") + why;
    _lastError = _handshakeFailure;
    _failed = true;
    _state = State::Closed;
}

void MqttWebSocketTransport::handshake() {
    size_t end = std::string::npos;
    while (true) {
        static const uint8_t kEnd[] = {13, 10, 13, 10};
        const uint8_t* begin = _in.data() + _inHead;
        const uint8_t* found = std::search(begin, (const uint8_t*)_in.data() + _inTail, kEnd, kEnd + 4);
        if (found != _in.data() + _inTail) {
            end = (size_t)(found - _in.data());
            break;
        }
        if (buffered() >= kMaxRequest) {
            refuse("400 Bad Request", "the request is too long");
            return;
        }
        if (!fill()) {
            if (_inner->peerClosed()) _state = State::Closed;
            return;
        }
    }
    const std::string request((const char*)_in.data() + _inHead, end - _inHead);
    _inHead = end + 4;

    // The request line, then the header fields [RFC7230:3].
    std::map<std::string, std::string> fields;
    size_t at = request.find("\r\n");
    const std::string line = request.substr(0, at);
    while (at != std::string::npos) {
        const size_t from = at + 2;
        at = request.find("\r\n", from);
        const std::string field = request.substr(from, at == std::string::npos ? std::string::npos : at - from);
        const size_t colon = field.find(':');
        if (colon == std::string::npos || colon == 0) {
            refuse("400 Bad Request", "a header line without a name");
            return;
        }
        std::string& value = fields[lower(field.substr(0, colon))];
        const std::string more = trim(field.substr(colon + 1));
        value = value.empty() ? more : value + ", " + more;
    }

    // [RFC6455:4.2.1]: a GET of HTTP/1.1 or higher, with Host, Upgrade:
    // websocket, Connection: Upgrade, a 16-byte key and version 13.
    const size_t space1 = line.find(' ');
    const size_t space2 = space1 == std::string::npos ? std::string::npos : line.find(' ', space1 + 1);
    if (space2 == std::string::npos || line.compare(0, space1, "GET") != 0 ||
        line.compare(space2 + 1, std::string::npos, "HTTP/1.1") != 0) {
        refuse("400 Bad Request", "not a GET of HTTP/1.1");
        return;
    }
    std::string path = line.substr(space1 + 1, space2 - space1 - 1);
    if (fields.find("host") == fields.end()) {
        refuse("400 Bad Request", "no Host");
        return;
    }
    if (!hasToken(fields["upgrade"], "websocket", true) || !hasToken(fields["connection"], "upgrade", true)) {
        refuse("400 Bad Request", "not a WebSocket upgrade");
        return;
    }
    const std::string key = fields["sec-websocket-key"];
    if (!mq_ws::validKey(key)) {
        refuse("400 Bad Request", "no valid Sec-WebSocket-Key");
        return;
    }
    // [RFC6455:4.4]: a version the server does not speak is answered with the
    // versions it does.
    if (fields["sec-websocket-version"] != "13") {
        refuse("426 Upgrade Required", "WebSocket version is not 13", "Sec-WebSocket-Version: 13\r\n");
        return;
    }
    if (_options != nullptr && !_options->path.empty()) {
        const size_t query = path.find('?');
        if (query != std::string::npos) path.resize(query);
        if (path != _options->path) {
            refuse("404 Not Found", "the path is not the broker's");
            return;
        }
    }

    // [MQTT-6.0.0-4]: the subprotocol chosen is "mqtt". "mqttv3.1" is the name
    // MQTT 3.1 clients still offer. Neither offered: no Sec-WebSocket-Protocol
    // in the answer, which RFC 6455 4.2.2 allows and leaves to the client.
    const std::string offered = fields["sec-websocket-protocol"];
    if (hasToken(offered, "mqtt", false)) _subprotocol = "mqtt";
    else if (hasToken(offered, "mqttv3.1", false)) _subprotocol = "mqttv3.1";

    _control = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               "Sec-WebSocket-Accept: " + mq_ws::acceptFor(key) + "\r\n";
    if (!_subprotocol.empty()) _control += "Sec-WebSocket-Protocol: " + _subprotocol + "\r\n";
    _control += "\r\n";
    _controlSent = 0;
    _state = State::Open;
    flushControl();
}

void MqttWebSocketTransport::sendClose(uint16_t code) {
    // Not inside a data frame: it would become part of its payload.
    if (_closeSent || frameOpen() || _inner == nullptr) return;
    _control += (char)0x88;
    if (code == 0) {
        _control += (char)0;
    } else {
        _control += (char)2;
        _control += (char)(code >> 8);
        _control += (char)(code & 0xFF);
    }
    _closeSent = true;
    flushControl();
}

void MqttWebSocketTransport::fail(uint16_t code, const char* why) {
    // [RFC6455:7.1.7]: a Close with the reason, then the connection ends.
    _lastError = why;
    sendClose(code);
    _failed = true;
    _state = State::Closed;
}

bool MqttWebSocketTransport::advance() {
    while (_state == State::Open) {
        if (_inFrame) {
            if (_payloadLeft > 0) return true;
            _inFrame = false;
            continue;
        }
        if (buffered() < 2) {
            if (!fill()) return false;
            continue;
        }
        const uint8_t* p = _in.data() + _inHead;
        const bool fin = (p[0] & 0x80) != 0;
        const uint8_t opcode = p[0] & 0x0F;
        const uint8_t length7 = p[1] & 0x7F;
        const size_t lengthBytes = length7 == 126 ? 2 : length7 == 127 ? 8 : 0;
        const size_t headerSize = 2 + lengthBytes + 4;
        if (buffered() < headerSize) {
            if (!fill()) return false;
            continue;
        }
        if ((p[0] & 0x70) != 0) {
            fail(1002, "a frame with reserved bits set, and no extension agreed");
            return false;
        }
        // [RFC6455:5.1]: a server closes on a frame the client did not mask.
        if ((p[1] & 0x80) == 0) {
            fail(1002, "a client frame that was not masked");
            return false;
        }
        uint64_t length = length7;
        if (lengthBytes) {
            length = 0;
            for (size_t i = 0; i < lengthBytes; i++) length = (length << 8) | p[2 + i];
        }
        if (lengthBytes == 8 && (length >> 63) != 0) {
            fail(1002, "a frame length with its top bit set");
            return false;
        }
        const uint8_t* mask = p + 2 + lengthBytes;

        if (opcode & 0x08) {
            // Control frames: whole, final, at most 125 bytes [RFC6455:5.5].
            if (!fin || length > 125) {
                fail(1002, "a control frame that is fragmented or longer than 125 bytes");
                return false;
            }
            if (opcode != 0x8 && opcode != 0x9 && opcode != 0xA) {
                fail(1002, "a reserved control opcode");
                return false;
            }
            if (buffered() < headerSize + length) {
                if (!fill()) return false;
                continue;
            }
            uint8_t payload[125];
            for (size_t i = 0; i < length; i++) payload[i] = p[headerSize + i] ^ mask[i & 3];
            _inHead += headerSize + (size_t)length;

            if (opcode == 0x9) {
                // [RFC6455:5.5.2]: a Pong with the Ping's payload, as soon as
                // nothing is half-sent.
                _control += (char)0x8A;
                _control += (char)length;
                _control.append((const char*)payload, (size_t)length);
                if (!frameOpen()) flushControl();
            } else if (opcode == 0x8) {
                if (length == 1) {
                    fail(1002, "a Close with a one-byte body");
                    return false;
                }
                // [RFC6455:5.5.1]: answered with a Close, usually echoing the code.
                const uint16_t code = length >= 2 ? (uint16_t)(payload[0] << 8 | payload[1]) : 0;
                sendClose(code);
                _state = State::Closed;
                return false;
            }
            continue;   // a Pong: nothing to do
        }

        // Data frames. [MQTT-6.0.0-1]: binary only, anything else closes.
        if (opcode == 0x1) {
            fail(1003, "a text frame: MQTT is carried in binary frames");
            return false;
        }
        if (opcode == 0x0 && !_messageOpen) {
            fail(1002, "a continuation frame with no message to continue");
            return false;
        }
        if (opcode == 0x2 && _messageOpen) {
            fail(1002, "a new message before the last one's final fragment");
            return false;
        }
        if (opcode != 0x0 && opcode != 0x2) {
            fail(1002, "a reserved data opcode");
            return false;
        }
        _messageOpen = !fin;
        memcpy(_mask, mask, 4);
        _maskAt = 0;
        _payloadLeft = length;
        _inFrame = true;
        _inHead += headerSize;
    }
    return false;
}

size_t MqttWebSocketTransport::readable() {
    if (_inner == nullptr) return 0;
    if (_state == State::Handshake) handshake();
    if (!advance()) return 0;
    const size_t held = buffered() > 0 ? buffered() : _inner->readable();
    return (size_t)std::min<uint64_t>(_payloadLeft, held);
}

size_t MqttWebSocketTransport::read(uint8_t* into, size_t length) {
    if (_inner == nullptr || into == nullptr) return 0;
    if (_state == State::Handshake) handshake();
    if (_state != State::Open) return 0;
    if (!frameOpen() && !_control.empty()) flushControl();

    size_t taken = 0;
    while (taken < length && advance()) {
        const size_t want = (size_t)std::min<uint64_t>(length - taken, _payloadLeft);
        size_t got;
        if (buffered() > 0) {
            got = std::min(want, buffered());
            memcpy(into + taken, _in.data() + _inHead, got);
            _inHead += got;
        } else {
            got = _inner->read(into + taken, want);   // straight in: no copy through _in
            if (got == 0) break;
        }
        for (size_t i = 0; i < got; i++) into[taken + i] ^= _mask[(_maskAt + i) & 3];
        _maskAt = (uint8_t)((_maskAt + got) & 3);
        _payloadLeft -= got;
        taken += got;
    }
    return taken;
}

size_t MqttWebSocketTransport::write(const uint8_t* buffer, size_t length) {
    if (_inner == nullptr || buffer == nullptr || length == 0 || _state != State::Open || _closeSent) return 0;
    size_t taken = 0;
    while (taken < length) {
        if (!frameOpen()) {
            if (!_control.empty() && !flushControl()) break;
            // One binary frame, final, unmasked, for what the caller has.
            const uint64_t n = length - taken;
            _header[0] = 0x82;
            if (n < 126) {
                _header[1] = (uint8_t)n;
                _headerLength = 2;
            } else if (n <= 0xFFFF) {
                _header[1] = 126;
                _header[2] = (uint8_t)(n >> 8);
                _header[3] = (uint8_t)n;
                _headerLength = 4;
            } else {
                _header[1] = 127;
                for (int i = 0; i < 8; i++) _header[2 + i] = (uint8_t)(n >> (56 - 8 * i));
                _headerLength = 10;
            }
            _headerSent = 0;
            _frameLeft = n;
        }
        if (_headerSent < _headerLength) {
            _headerSent += (uint8_t)_inner->write(_header + _headerSent, _headerLength - _headerSent);
            if (_headerSent < _headerLength) break;
        }
        const size_t sent = _inner->write(buffer + taken, (size_t)std::min<uint64_t>(_frameLeft, length - taken));
        _frameLeft -= sent;
        taken += sent;
        if (sent == 0) break;
    }
    if (!frameOpen() && !_control.empty()) flushControl();
    return taken;
}

bool MqttWebSocketTransport::hasBufferedInput() const {
    if (_inner == nullptr) return false;
    if (_inner->hasBufferedInput()) return true;
    if (_state != State::Open || buffered() == 0) return false;
    if (_inFrame && _payloadLeft > 0) return true;
    // A whole header, and a control frame's whole payload, is something a
    // read can act on; less is waiting for the wire.
    const uint8_t* p = _in.data() + _inHead;
    if (buffered() < 2) return false;
    const uint8_t length7 = p[1] & 0x7F;
    const size_t headerSize = 2 + (length7 == 126 ? 2 : length7 == 127 ? 8 : 0) + 4;
    if (buffered() < headerSize) return false;
    if ((p[0] & 0x08) && length7 <= 125) return buffered() >= headerSize + length7;
    return true;
}

// =============================================================================
// THE LISTENER
// =============================================================================

MqttTransport* MqttWebSocketListener::accept() {
    MqttTransport* inner = _inner.accept();
    if (inner == nullptr) return nullptr;
    size_t index;
    if (_free.empty()) {
        index = _pool.size();
        _pool.emplace_back(new MqttWebSocketTransport());
    } else {
        index = _free.back();
        _free.pop_back();
    }
    MqttWebSocketTransport* transport = _pool[index].get();
    transport->adopt(inner, &_options);
    _index[transport] = index;
    return transport;
}

void MqttWebSocketListener::release(MqttTransport* transport) {
    if (transport == nullptr) return;
    const auto found = _index.find(transport);
    if (found == _index.end()) {
        _inner.release(transport);   // not ours; the inner listener tolerates what is not its own either
        return;
    }
    const size_t index = found->second;
    _index.erase(found);
    _inner.release(_pool[index]->detach());
    _free.push_back(index);
}

#endif // MQTT_PLATFORM_HOST
