// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

// The C interface (modbee_mqtt_c.h): MqttDevice behind plain C. Every entry
// point catches what C++ could throw - a std::string's bad_alloc - so nothing
// unwinds into a caller written in another language.

#include "modbee_mqtt_c.h"

#include "MqttDevice.h"
#include "sparkplug/MqttSparkplugNode.h"
#include "MqttResult.h"
#include "transport/MqttSocketSupport.h"

#include <chrono>
#include <cstring>
#include <map>
#include <new>
#include <string>
#include <thread>

#if !defined(_WIN32)
#include <poll.h>
#endif

#ifndef MODBEE_MQTT_C_VERSION
#define MODBEE_MQTT_C_VERSION "unknown"
#endif

#if defined(__cpp_exceptions) || defined(__EXCEPTIONS) || defined(_CPPUNWIND)
#define MODBEE_C_TRY try
#define MODBEE_C_CATCH(failed)                                         \
    catch (const std::bad_alloc&) { failed(MODBEE_MQTT_E_NO_MEMORY); } \
    catch (...) { failed(MODBEE_MQTT_E_INTERNAL); }
#else
#define MODBEE_C_TRY if (true)
#define MODBEE_C_CATCH(failed) else { (void)(failed); }
#endif

// The C codes are the library's results, negated: kept in step here.
static_assert((int)MqttResult::NotInitialised == -MODBEE_MQTT_E_NOT_STARTED, "results moved");
static_assert((int)MqttResult::QueueFull == -MODBEE_MQTT_E_QUEUE_FULL, "results moved");
static_assert((int)MqttResult::Refused == -MODBEE_MQTT_E_REFUSED, "results moved");
static_assert((int)MqttResult::NotAuthorized == -MODBEE_MQTT_E_NOT_AUTHORIZED, "results moved");
static_assert((int)MqttResult::ConnectionLost == -MODBEE_MQTT_E_CONNECTION_LOST, "results moved");
static_assert((int)MqttResult::SessionTakenOver == -MODBEE_MQTT_E_SESSION_TAKEN_OVER, "results moved");

namespace {

int codeOf(MqttResult result) {
    // Queued and accepted are both "taken"; no matching subscribers is a
    // broker's success with a note [V5:3.4.2.1].
    if (result == MqttResult::Ok || result == MqttResult::Queued || result == MqttResult::NoMatchingSubscribers) {
        return MODBEE_MQTT_OK;
    }
    return -(int)result;
}

int codeOf(bool accepted, MqttResult lastError) {
    return accepted ? MODBEE_MQTT_OK : (codeOf(lastError) != MODBEE_MQTT_OK ? codeOf(lastError) : MODBEE_MQTT_E_REFUSED);
}

}  // namespace

struct modbee_mqtt {
    // The transports first: the device uses one, and goes before them.
    MqttTcpTransport tcp;
#if MQTT_TLS_SOCKETS
    MqttTlsTransport tls;
#endif
    MqttTransport* transport = nullptr;
    MqttDevice* device = nullptr;

    modbee_mqtt_callbacks_t callbacks;
    std::string host, clientId, username, password, provisionKey, willTopic, willPayload, caPem;
    uint16_t port = 0;
    bool started = false, destroying = false;

    uint32_t nextId = 1;
    int ran = 0;                                  // callbacks run in this poll
    bool wasUp = false;
    MqttState lastState = MqttState::Idle;
    std::map<std::string, MqttResult> answered;   // each subscription's last answer reported
    std::string fingerprint;

    modbee_mqtt() { std::memset(&callbacks, 0, sizeof callbacks); }
    ~modbee_mqtt() {
        destroying = true;
        delete device;
    }
};

namespace {

struct PublishSlot {
    modbee_mqtt* handle;
    uint32_t id;
};

void onConcluded(void* context, MqttResult result, uint16_t) {
    PublishSlot* slot = static_cast<PublishSlot*>(context);
    modbee_mqtt* h = slot->handle;
    if (!h->destroying && h->callbacks.on_published) {
        h->ran++;
        h->callbacks.on_published(h->callbacks.user, slot->id, codeOf(result));
    }
    delete slot;
}

void onMessage(const char* topic, const MqttPayload& payload, void* context) {
    modbee_mqtt* h = static_cast<modbee_mqtt*>(context);
    if (!h->callbacks.on_message) return;
    h->ran++;
    h->callbacks.on_message(h->callbacks.user, topic, payload.bytes(), payload.length(), (int)payload.qos(),
                            payload.retained() ? 1 : 0);
}

bool loadLogin(void* context, char* user, size_t userSize, char* password, size_t passwordSize) {
    const modbee_mqtt* h = static_cast<const modbee_mqtt*>(context);
    if (h->username.empty() || h->username.size() >= userSize || h->password.size() >= passwordSize) return false;
    std::memcpy(user, h->username.c_str(), h->username.size() + 1);
    std::memcpy(password, h->password.c_str(), h->password.size() + 1);
    return true;
}

void saveLogin(void* context, const char* user, const char* password) {
    modbee_mqtt* h = static_cast<modbee_mqtt*>(context);
    h->username = user ? user : "";
    h->password = password ? password : "";
    if (h->callbacks.on_login) {
        h->ran++;
        h->callbacks.on_login(h->callbacks.user, user, password);
    }
}

// What changed since the last poll: the link, and the subscriptions' answers.
void report(modbee_mqtt* h) {
    MqttDevice& d = *h->device;
    const MqttState state = d.state();
    if (state != h->lastState) {
        const MqttStatus& status = d.status();
        if (state == MqttState::Connected && !h->wasUp) {
            h->wasUp = true;
#if MQTT_TLS_SOCKETS
            // The key's, as `pin` takes it.
            if (h->transport == &h->tls) h->fingerprint = h->tls.peerKeyFingerprint();
#endif
            if (h->callbacks.on_connection) {
                h->ran++;
                h->callbacks.on_connection(h->callbacks.user, 1, MODBEE_MQTT_OK, status.connectReasonCode, "connected");
            }
        } else if ((state == MqttState::Reconnecting || state == MqttState::Idle) &&
                   (h->wasUp || h->lastState != MqttState::Reconnecting)) {
            // Down, or an attempt that failed: once each.
            h->wasUp = false;
            if (h->callbacks.on_connection) {
                h->ran++;
                const int code = codeOf(status.lastError);
                h->callbacks.on_connection(h->callbacks.user, 0, code == MODBEE_MQTT_OK ? MODBEE_MQTT_E_CONNECTION_LOST : code,
                                           status.lastReasonCode, mq_resultName(status.lastError));
            }
        }
        h->lastState = state;
    }
    for (size_t i = 0; i < d.subscriptionCount(); i++) {
        const MqttDeviceSubscription* s = d.subscriptionAt(i);
        if (s == nullptr || s->lastResult == MqttResult::Queued) continue;
        auto at = h->answered.find(s->filter);
        if (at != h->answered.end() && at->second == s->lastResult) continue;
        h->answered[s->filter] = s->lastResult;
        if (h->callbacks.on_subscribed) {
            h->ran++;
            h->callbacks.on_subscribed(h->callbacks.user, s->filter.c_str(), codeOf(s->lastResult));
        }
    }
}

// Until the socket has something, or the time is up: at most 50 ms a wait, so
// the timers run in between.
void waitOn(MqttTransport* transport, int ms) {
    const int handle = transport ? transport->waitHandle() : -1;
    if (handle < 0 || transport->hasBufferedInput()) {
        if (handle < 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms < 10 ? ms : 10));
        return;
    }
#if defined(_WIN32)
    WSAPOLLFD one;
    one.fd = (SOCKET)handle;
    one.events = POLLRDNORM;
    one.revents = 0;
    WSAPoll(&one, 1, ms);
#else
    struct pollfd one;
    one.fd = handle;
    one.events = POLLIN;
    one.revents = 0;
    ::poll(&one, 1, ms);
#endif
}

}  // namespace

extern "C" {

modbee_mqtt_t* modbee_mqtt_create(const modbee_mqtt_options_t* options, const modbee_mqtt_callbacks_t* callbacks,
                                  int* error) {
    int failure = MODBEE_MQTT_OK;
    modbee_mqtt* h = nullptr;
    auto failed = [&](int code) { failure = code; };
    MODBEE_C_TRY {
        if (options == nullptr || options->size < sizeof(size_t) || options->host == nullptr || !options->host[0]) {
            failure = MODBEE_MQTT_E_INVALID_ARGUMENT;
        } else {
            // A caller's struct may be older (smaller) than ours: what it does not have is zero.
            modbee_mqtt_options_t o;
            std::memset(&o, 0, sizeof o);
            std::memcpy(&o, options, options->size < sizeof o ? options->size : sizeof o);
#if !MQTT_TLS_SOCKETS
            if (o.tls) failure = MODBEE_MQTT_E_NO_TLS;
#endif
            if (failure == MODBEE_MQTT_OK) {
                h = new modbee_mqtt();
                if (callbacks != nullptr) {
                    std::memcpy(&h->callbacks, callbacks,
                                callbacks->size < sizeof h->callbacks ? callbacks->size : sizeof h->callbacks);
                }
                h->host = o.host;
                h->port = o.port ? o.port : (o.tls ? 8883 : 1883);
                h->clientId = o.client_id ? o.client_id : "";
                h->username = o.username ? o.username : "";
                h->password = o.password ? o.password : "";
                h->provisionKey = o.provision_key ? o.provision_key : "";
                h->transport = &h->tcp;
#if MQTT_TLS_SOCKETS
                if (o.tls) {
                    h->transport = &h->tls;
                    if (o.pin && o.pin[0]) h->tls.setPinnedKeyFingerprint(o.pin);
                    if (o.ca_pem) {
                        h->caPem = o.ca_pem_length ? std::string(o.ca_pem, o.ca_pem_length) : std::string(o.ca_pem);
                        h->tls.setCaCertificate(h->caPem.c_str());
                    }
                    if (o.ca_file && o.ca_file[0]) h->tls.setCaFile(o.ca_file);
                    if (o.server_name && o.server_name[0]) h->tls.setExpectedHostname(o.server_name);
                }
#endif
                h->device = new MqttDevice(*h->transport);
                MqttDevice& d = *h->device;
                if (o.mqtt_version == 4) d.only(MqttVersion::V311);
                else if (o.mqtt_version == 5) d.only(MqttVersion::V5);
                d.keepAlive(o.keepalive_s ? o.keepalive_s : 60);
                if (!o.clean_start) d.rememberSession(o.session_expiry_s ? o.session_expiry_s : 3600);
                if (o.will_topic && o.will_topic[0]) {
                    h->willTopic = o.will_topic;
                    h->willPayload.assign((const char*)o.will_payload, o.will_payload ? o.will_length : 0);
                    d.will(h->willTopic.c_str(), (const uint8_t*)h->willPayload.data(), h->willPayload.size(),
                           (uint8_t)(o.will_qos < 0 ? 0 : o.will_qos > 2 ? 2 : o.will_qos), o.will_retain != 0);
                }
                if (!h->provisionKey.empty()) {
                    d.provision(h->provisionKey.c_str(), &loadLogin, &saveLogin, h);
                } else if (!h->username.empty()) {
                    d.credentials(h->username.c_str(), h->password.c_str());
                }
                d.onMessage(&onMessage, h);
            }
        }
    }
    MODBEE_C_CATCH(failed)
    if (failure != MODBEE_MQTT_OK) {
        delete h;
        h = nullptr;
    }
    if (error) *error = failure;
    return h;
}

void modbee_mqtt_destroy(modbee_mqtt_t* handle) {
    MODBEE_C_TRY { delete handle; }
    MODBEE_C_CATCH([](int) {})
}

int modbee_mqtt_connect(modbee_mqtt_t* h) {
    if (h == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
#if MQTT_TLS_SOCKETS
        if (h->transport == &h->tls) h->tls.configure(h->host.c_str(), h->port);
        else
#endif
        h->tcp.configure(h->host.c_str(), h->port);
        const bool ok = h->clientId.empty() ? h->device->connect(h->host.c_str(), h->port)
                                            : h->device->connect(h->host.c_str(), h->port, h->clientId.c_str());
        code = ok ? MODBEE_MQTT_OK : MODBEE_MQTT_E_INVALID_ARGUMENT;
        h->started = h->started || ok;
    }
    MODBEE_C_CATCH(failed)
    return code;
}

int modbee_mqtt_disconnect(modbee_mqtt_t* h) {
    if (h == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY { h->device->disconnect(); }
    MODBEE_C_CATCH(failed)
    return code;
}

int modbee_mqtt_poll(modbee_mqtt_t* h, int timeout_ms) {
    if (h == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
        h->ran = 0;
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms > 0 ? timeout_ms : 0);
        for (;;) {
            h->device->poll();
            report(h);
            if (h->ran > 0) break;
            const auto now = std::chrono::steady_clock::now();
            if (now >= until) break;
            const long long left = std::chrono::duration_cast<std::chrono::milliseconds>(until - now).count();
            waitOn(h->transport, left > 50 ? 50 : (int)left);
        }
    }
    MODBEE_C_CATCH(failed)
    return code == MODBEE_MQTT_OK ? h->ran : code;
}

int modbee_mqtt_publish(modbee_mqtt_t* h, const char* topic, const uint8_t* payload, size_t length, int qos, int retain,
                        uint32_t* id) {
    if (h == nullptr || topic == nullptr || (payload == nullptr && length != 0) || qos < 0 || qos > 2) {
        return MODBEE_MQTT_E_INVALID_ARGUMENT;
    }
    if (!h->started) return MODBEE_MQTT_E_NOT_STARTED;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
        PublishSlot* slot = new PublishSlot{h, h->nextId++};
        if (h->nextId == 0) h->nextId = 1;
        const MqttResult r = h->device->client().publish(topic, payload, length, (uint8_t)qos, retain != 0,
                                                         &onConcluded, slot);
        if (!mq_accepted(r)) {
            delete slot;                          // refused at once: never concluded
            code = codeOf(r) == MODBEE_MQTT_OK ? MODBEE_MQTT_E_REFUSED : codeOf(r);
        } else if (id) {
            *id = slot->id;
        }
    }
    MODBEE_C_CATCH(failed)
    return code;
}

int modbee_mqtt_subscribe(modbee_mqtt_t* h, const char* filter, int qos) {
    if (h == nullptr || filter == nullptr || qos < 0 || qos > 2) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    if (!h->started) return MODBEE_MQTT_E_NOT_STARTED;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
        h->answered.erase(filter);                // its answer, reported anew
        code = codeOf(h->device->subscribe(filter, (uint8_t)qos), h->device->lastError());
    }
    MODBEE_C_CATCH(failed)
    return code;
}

int modbee_mqtt_unsubscribe(modbee_mqtt_t* h, const char* filter) {
    if (h == nullptr || filter == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    if (!h->started) return MODBEE_MQTT_E_NOT_STARTED;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
        h->answered.erase(filter);
        code = codeOf(h->device->unsubscribe(filter), h->device->lastError());
    }
    MODBEE_C_CATCH(failed)
    return code;
}

int modbee_mqtt_is_connected(const modbee_mqtt_t* h) { return h && h->device->isConnected() ? 1 : 0; }

size_t modbee_mqtt_queued(const modbee_mqtt_t* h) { return h ? h->device->queued() : 0; }

const char* modbee_mqtt_peer_fingerprint(const modbee_mqtt_t* h) { return h ? h->fingerprint.c_str() : ""; }

const char* modbee_mqtt_result_text(int result) {
    switch (result) {
    case MODBEE_MQTT_OK: return "ok";
    case MODBEE_MQTT_E_NO_MEMORY: return "out of memory";
    case MODBEE_MQTT_E_NO_TLS: return "built without a TLS engine";
    case MODBEE_MQTT_E_INTERNAL: return "internal error";
    default: break;
    }
    if (result < 0 && result > -256) return mq_resultName((MqttResult)(-result));
    return "unknown result";
}

const char* modbee_mqtt_version(void) { return MODBEE_MQTT_C_VERSION; }

}  // extern "C"

// =============================================================================
// THE SPARKPLUG B EDGE NODE
// =============================================================================

struct modbee_sp_node {
    MqttTcpTransport tcp;
#if MQTT_TLS_SOCKETS
    MqttTlsTransport tls;
#endif
    MqttTransport* transport = nullptr;
    MqttSparkplugNode* node = nullptr;

    modbee_sp_node_callbacks_t callbacks;
    std::string host, username, password, caPem;
    uint16_t port = 0;
    int ran = 0;
    bool wasUp = false;
    MqttState lastState = MqttState::Idle;

    modbee_sp_node() { std::memset(&callbacks, 0, sizeof callbacks); }
    ~modbee_sp_node() { delete node; }
};

namespace {

// A number, as the caller gave it: made the metric's declared datatype.
struct Number {
    enum Kind { Signed, Unsigned, Real } kind;
    int64_t i;
    uint64_t u;
    double d;
    int64_t asSigned() const { return kind == Signed ? i : kind == Unsigned ? (int64_t)u : (int64_t)d; }
    uint64_t asUnsigned() const { return kind == Unsigned ? u : kind == Signed ? (uint64_t)i : (uint64_t)d; }
    double asReal() const { return kind == Real ? d : kind == Signed ? (double)i : (double)u; }
};

bool numberAs(MqttSparkplugDataType type, const Number& n, MqttSparkplugValue& out) {
    switch (type) {
    case MqttSparkplugDataType::Int8: out = mq_spInt8((int8_t)n.asSigned()); return true;
    case MqttSparkplugDataType::Int16: out = mq_spInt16((int16_t)n.asSigned()); return true;
    case MqttSparkplugDataType::Int32: out = mq_spInt32((int32_t)n.asSigned()); return true;
    case MqttSparkplugDataType::Int64: out = mq_spInt64(n.asSigned()); return true;
    case MqttSparkplugDataType::UInt8: out = mq_spUInt8((uint8_t)n.asUnsigned()); return true;
    case MqttSparkplugDataType::UInt16: out = mq_spUInt16((uint16_t)n.asUnsigned()); return true;
    case MqttSparkplugDataType::UInt32: out = mq_spUInt32((uint32_t)n.asUnsigned()); return true;
    case MqttSparkplugDataType::UInt64: out = mq_spUInt64(n.asUnsigned()); return true;
    case MqttSparkplugDataType::Float: out = mq_spFloat((float)n.asReal()); return true;
    case MqttSparkplugDataType::Double: out = mq_spDouble(n.asReal()); return true;
    case MqttSparkplugDataType::Boolean: out = mq_spBool(n.asReal() != 0.0); return true;
    case MqttSparkplugDataType::DateTime: out = mq_spDateTime(n.asUnsigned()); return true;
    default: return false;
    }
}

void toC(const MqttSparkplugValue& v, modbee_sp_value_t& out) {
    std::memset(&out, 0, sizeof out);
    out.datatype = (int)v.type;
    out.is_null = v.isNull ? 1 : 0;
    if (v.isNull) return;
    switch (v.type) {
    case MqttSparkplugDataType::Int8:
    case MqttSparkplugDataType::Int16:
    case MqttSparkplugDataType::Int32:
    case MqttSparkplugDataType::Int64: out.as.i = v.as.signedValue; break;
    case MqttSparkplugDataType::Float: out.as.f = v.as.float32; break;
    case MqttSparkplugDataType::Double: out.as.d = v.as.float64; break;
    case MqttSparkplugDataType::Boolean: out.as.b = v.as.boolean ? 1 : 0; break;
    default:
        if (v.isSpan()) {
            out.as.bytes.data = v.as.bytes.data;
            out.as.bytes.length = v.as.bytes.length;
        } else {
            out.as.u = v.as.unsignedValue;
        }
        break;
    }
}

void tellCommand(modbee_sp_node* n, const MqttSparkplugCommand& command, bool refused) {
    if (!n->callbacks.on_command) return;
    modbee_sp_value_t value;
    toC(command.value, value);
    n->ran++;
    n->callbacks.on_command(n->callbacks.user, command.device ? command.device : "", command.name ? command.name : "",
                            &value, refused ? 1 : 0, refused ? mq_sparkplugCommandOutcomeName(command.outcome) : "");
}

void onCommandTaken(void* context, const MqttSparkplugCommand& command) {
    tellCommand(static_cast<modbee_sp_node*>(context), command, false);
}

void onCommandRefused(void* context, const MqttSparkplugCommand& command) {
    tellCommand(static_cast<modbee_sp_node*>(context), command, true);
}

void reportNode(modbee_sp_node* n) {
    MqttClient& client = n->node->client();
    const MqttState state = client.state();
    if (state == n->lastState) return;
    const MqttStatus& status = client.status();
    if (state == MqttState::Connected && !n->wasUp) {
        n->wasUp = true;
        if (n->callbacks.on_connection) {
            n->ran++;
            n->callbacks.on_connection(n->callbacks.user, 1, MODBEE_MQTT_OK, status.connectReasonCode, "connected");
        }
    } else if ((state == MqttState::Reconnecting || state == MqttState::Idle) &&
               (n->wasUp || n->lastState != MqttState::Reconnecting)) {
        n->wasUp = false;
        if (n->callbacks.on_connection) {
            n->ran++;
            const int code = codeOf(status.lastError);
            n->callbacks.on_connection(n->callbacks.user, 0, code == MODBEE_MQTT_OK ? MODBEE_MQTT_E_CONNECTION_LOST : code,
                                       status.lastReasonCode, mq_resultName(status.lastError));
        }
    }
    n->lastState = state;
}

bool validIndex(const modbee_sp_node* n, int index) {
    return n != nullptr && index >= 0 && (size_t)index < n->node->pointCount();
}

const char* deviceOrNull(const char* device) { return device && device[0] ? device : nullptr; }

int setNumber(modbee_sp_node_t* n, int index, const Number& number) {
    if (!validIndex(n, index)) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
        MqttSparkplugValue v;
        if (!numberAs(n->node->pointAt((size_t)index)->type, number, v)) code = MODBEE_MQTT_E_INVALID_ARGUMENT;
        else code = n->node->setAt((size_t)index, v) ? MODBEE_MQTT_OK : MODBEE_MQTT_E_REFUSED;
    }
    MODBEE_C_CATCH(failed)
    return code;
}


}  // namespace

extern "C" {

modbee_sp_node_t* modbee_sp_node_create(const modbee_sp_node_options_t* options,
                                        const modbee_sp_node_callbacks_t* callbacks, int* error) {
    int failure = MODBEE_MQTT_OK;
    modbee_sp_node* n = nullptr;
    auto failed = [&](int code) { failure = code; };
    MODBEE_C_TRY {
        modbee_sp_node_options_t o;
        std::memset(&o, 0, sizeof o);
        if (options) std::memcpy(&o, options, options->size < sizeof o ? options->size : sizeof o);
        modbee_mqtt_options_t c;
        std::memset(&c, 0, sizeof c);
        if (o.connection) std::memcpy(&c, o.connection, o.connection->size < sizeof c ? o.connection->size : sizeof c);
        if (options == nullptr || o.connection == nullptr || c.host == nullptr || !c.host[0] || o.group_id == nullptr ||
            o.edge_node_id == nullptr) {
            failure = MODBEE_MQTT_E_INVALID_ARGUMENT;
        }
#if !MQTT_TLS_SOCKETS
        if (failure == MODBEE_MQTT_OK && c.tls) failure = MODBEE_MQTT_E_NO_TLS;
#endif
        if (failure == MODBEE_MQTT_OK) {
            n = new modbee_sp_node();
            if (callbacks) {
                std::memcpy(&n->callbacks, callbacks,
                            callbacks->size < sizeof n->callbacks ? callbacks->size : sizeof n->callbacks);
            }
            n->host = c.host;
            n->port = c.port ? c.port : (c.tls ? 8883 : 1883);
            n->transport = &n->tcp;
#if MQTT_TLS_SOCKETS
            if (c.tls) {
                n->transport = &n->tls;
                if (c.pin && c.pin[0]) n->tls.setPinnedKeyFingerprint(c.pin);
                if (c.ca_pem) {
                    n->caPem = c.ca_pem_length ? std::string(c.ca_pem, c.ca_pem_length) : std::string(c.ca_pem);
                    n->tls.setCaCertificate(n->caPem.c_str());
                }
                if (c.ca_file && c.ca_file[0]) n->tls.setCaFile(c.ca_file);
                if (c.server_name && c.server_name[0]) n->tls.setExpectedHostname(c.server_name);
            }
#endif
            n->node = new MqttSparkplugNode(*n->transport);
            MqttSparkplugNode& node = *n->node;
            if (!node.group(o.group_id) || !node.node(o.edge_node_id) || !node.server(n->host.c_str(), n->port)) {
                failure = MODBEE_MQTT_E_INVALID_ARGUMENT;
            } else {
                if (c.username && c.username[0]) {
                    n->username = c.username;
                    n->password = c.password ? c.password : "";
                    node.credentials(n->username.c_str(), n->password.c_str());
                }
                if (c.keepalive_s) node.keepAlive(c.keepalive_s);
                if (c.mqtt_version == 4) node.only(MqttVersion::V311);
                else if (c.mqtt_version == 5) node.only(MqttVersion::V5);
                if (o.primary_host_id && o.primary_host_id[0]) node.primaryHost(o.primary_host_id);
                node.applyWrites(o.commands_only == 0);
                node.onCommand(&onCommandTaken, n);
                node.onCommandRefused(&onCommandRefused, n);
            }
        }
    }
    MODBEE_C_CATCH(failed)
    if (failure != MODBEE_MQTT_OK) {
        delete n;
        n = nullptr;
    }
    if (error) *error = failure;
    return n;
}

void modbee_sp_node_destroy(modbee_sp_node_t* node) {
    MODBEE_C_TRY { delete node; }
    MODBEE_C_CATCH([](int) {})
}

int modbee_sp_node_declare(modbee_sp_node_t* n, const char* device, const char* name, int datatype, int writable) {
    if (n == nullptr || name == nullptr || !name[0]) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
        const MqttSparkplugDataType type = (MqttSparkplugDataType)datatype;
        const char* d = deviceOrNull(device);
        uint64_t alias;
        if (d) alias = writable ? n->node->declareWritableFor(d, name, type) : n->node->declareFor(d, name, type);
        else alias = writable ? n->node->declareWritable(name, type) : n->node->declare(name, type);
        const int index = n->node->indexOf(d, name);
        code = alias == 0 || index < 0 ? MODBEE_MQTT_E_INVALID_ARGUMENT : index;
    }
    MODBEE_C_CATCH(failed)
    return code;
}

int modbee_sp_node_index_of(const modbee_sp_node_t* n, const char* device, const char* name) {
    if (n == nullptr || name == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    const int index = n->node->indexOf(deviceOrNull(device), name);
    return index < 0 ? MODBEE_MQTT_E_INVALID_ARGUMENT : index;
}

#define MODBEE_SP_CALL(n, expression)                                    \
    if ((n) == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;           \
    int code = MODBEE_MQTT_OK;                                           \
    auto failed = [&](int c) { code = c; };                              \
    MODBEE_C_TRY { code = (expression) ? MODBEE_MQTT_OK : MODBEE_MQTT_E_INVALID_ARGUMENT; } \
    MODBEE_C_CATCH(failed)                                               \
    return code

int modbee_sp_node_add_device(modbee_sp_node_t* n, const char* device) {
    if (device == nullptr || !device[0]) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    MODBEE_SP_CALL(n, n->node->addDevice(device));
}

int modbee_sp_node_remove_device(modbee_sp_node_t* n, const char* device) {
    if (device == nullptr || !device[0]) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    MODBEE_SP_CALL(n, n->node->removeDevice(device));
}

int modbee_sp_node_device_online(modbee_sp_node_t* n, const char* device) {
    if (device == nullptr || !device[0]) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    MODBEE_SP_CALL(n, n->node->deviceOnline(device));
}

int modbee_sp_node_device_offline(modbee_sp_node_t* n, const char* device) {
    if (device == nullptr || !device[0]) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    MODBEE_SP_CALL(n, n->node->deviceOffline(device));
}

int modbee_sp_node_set_int(modbee_sp_node_t* n, int index, int64_t value) {
    return setNumber(n, index, Number{Number::Signed, value, 0, 0.0});
}

int modbee_sp_node_set_uint(modbee_sp_node_t* n, int index, uint64_t value) {
    return setNumber(n, index, Number{Number::Unsigned, 0, value, 0.0});
}

int modbee_sp_node_set_double(modbee_sp_node_t* n, int index, double value) {
    return setNumber(n, index, Number{Number::Real, 0, 0, value});
}

int modbee_sp_node_set_bool(modbee_sp_node_t* n, int index, int value) {
    if (validIndex(n, index) && n->node->pointAt((size_t)index)->type == MqttSparkplugDataType::Boolean) {
        MODBEE_SP_CALL(n, n->node->setAt((size_t)index, mq_spBool(value != 0)));
    }
    return setNumber(n, index, Number{Number::Signed, value != 0 ? 1 : 0, 0, 0.0});
}

int modbee_sp_node_set_string(modbee_sp_node_t* n, int index, const char* value) {
    if (!validIndex(n, index) || value == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    const MqttSparkplugDataType type = n->node->pointAt((size_t)index)->type;
    if (type == MqttSparkplugDataType::String) { MODBEE_SP_CALL(n, n->node->setAt((size_t)index, mq_spString(value))); }
    if (type == MqttSparkplugDataType::Text) { MODBEE_SP_CALL(n, n->node->setAt((size_t)index, mq_spText(value))); }
    if (type == MqttSparkplugDataType::UUID) { MODBEE_SP_CALL(n, n->node->setAt((size_t)index, mq_spUuid(value))); }
    return MODBEE_MQTT_E_INVALID_ARGUMENT;
}

int modbee_sp_node_set_bytes(modbee_sp_node_t* n, int index, const uint8_t* data, size_t length) {
    if (!validIndex(n, index) || (data == nullptr && length != 0) || length > 0xFFFFFFFFu) {
        return MODBEE_MQTT_E_INVALID_ARGUMENT;
    }
    const MqttSparkplugDataType type = n->node->pointAt((size_t)index)->type;
    if (type == MqttSparkplugDataType::Bytes) {
        MODBEE_SP_CALL(n, n->node->setAt((size_t)index, mq_spBytes(data, (uint32_t)length)));
    }
    if (type == MqttSparkplugDataType::File) {
        MODBEE_SP_CALL(n, n->node->setAt((size_t)index, mq_spFile(data, (uint32_t)length)));
    }
    return MODBEE_MQTT_E_INVALID_ARGUMENT;
}

int modbee_sp_node_set_null(modbee_sp_node_t* n, int index) {
    if (!validIndex(n, index)) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    MODBEE_SP_CALL(n, n->node->setAt((size_t)index, mq_spNull(n->node->pointAt((size_t)index)->type)));
}

// Nothing changed, or not born yet (its values go in its birth): nothing to send, and not a failure.
int modbee_sp_node_publish(modbee_sp_node_t* n) { MODBEE_SP_CALL(n, (n->node->publishChanged(), true)); }

int modbee_sp_node_rebirth(modbee_sp_node_t* n) { MODBEE_SP_CALL(n, n->node->rebirth()); }

int modbee_sp_node_connect(modbee_sp_node_t* n) {
    if (n == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
#if MQTT_TLS_SOCKETS
        if (n->transport == &n->tls) n->tls.configure(n->host.c_str(), n->port);
        else
#endif
        n->tcp.configure(n->host.c_str(), n->port);
        code = n->node->connect() ? MODBEE_MQTT_OK : MODBEE_MQTT_E_INVALID_ARGUMENT;
    }
    MODBEE_C_CATCH(failed)
    return code;
}

int modbee_sp_node_disconnect(modbee_sp_node_t* n) { MODBEE_SP_CALL(n, (n->node->disconnect(), true)); }

int modbee_sp_node_poll(modbee_sp_node_t* n, int timeout_ms) {
    if (n == nullptr) return MODBEE_MQTT_E_INVALID_ARGUMENT;
    int code = MODBEE_MQTT_OK;
    auto failed = [&](int c) { code = c; };
    MODBEE_C_TRY {
        n->ran = 0;
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms > 0 ? timeout_ms : 0);
        for (;;) {
            n->node->poll();
            reportNode(n);
            if (n->ran > 0) break;
            const auto now = std::chrono::steady_clock::now();
            if (now >= until) break;
            const long long left = std::chrono::duration_cast<std::chrono::milliseconds>(until - now).count();
            waitOn(n->transport, left > 50 ? 50 : (int)left);
        }
    }
    MODBEE_C_CATCH(failed)
    return code == MODBEE_MQTT_OK ? n->ran : code;
}

int modbee_sp_node_is_connected(const modbee_sp_node_t* n) { return n && n->node->isConnected() ? 1 : 0; }
int modbee_sp_node_is_born(const modbee_sp_node_t* n) { return n && n->node->isBorn() ? 1 : 0; }
int modbee_sp_node_primary_host_online(const modbee_sp_node_t* n) { return n && n->node->primaryHostOnline() ? 1 : 0; }

}  // extern "C"
