// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#include "ApiServer.h"
#include "auth/AuthHash.h"
#include "SparkplugCodec.h"
#include "ServerConfig.h"   // apiAddressIsLoopback
#include "Authority.h"
#include "AppHub.h"
#include "AppConnections.h"
#include "AppAdmin.h"
#include "AuthGate.h"
#include "Json.h"
#include "KafkaControl.h"
#include "ShardedBroker.h"
#include "DiagnosticsLog.h"
#include "ServerOs.h"
#if MQTT_TLS_SOCKETS
#include "transport/MqttCertificate.h"
#endif

#include "modbee/app/v1/app.grpc.pb.h"

#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <grpcpp/support/message_allocator.h>
#include <google/protobuf/arena.h>
#include <google/protobuf/util/json_util.h>
#include <google/protobuf/stubs/common.h>   // GOOGLE_PROTOBUF_VERSION

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <map>
#include <deque>
#include <fstream>
#include <mutex>
#include <set>
#include <sstream>
#include <thread>
#include <unordered_map>

#if !defined(_WIN32)
#include <sys/stat.h>   // chmod: the local socket's permissions
#endif

namespace v1 = modbee::app::v1;

namespace {

const char* const kApiVersion = "1.0";

// --- Who may call ------------------------------------------------------------

// The same whatever the bytes: how long it took says nothing of how many matched.
bool sameSecret(const std::string& a, const std::string& b) {
    unsigned char differ = a.size() == b.size() ? 0 : 1;
    const size_t n = std::max(a.size(), b.size());
    for (size_t i = 0; i < n; i++) {
        differ |= (unsigned char)((i < a.size() ? a[i] : 0) ^ (i < b.size() ? b[i] : 0));
    }
    return differ == 0;
}

bool allowed(grpc::CallbackServerContext* context, const std::string& token) {
    if (token.empty()) return true;
    const auto& metadata = context->client_metadata();
    const auto found = metadata.find("authorization");
    if (found == metadata.end()) return false;
    const std::string presented(found->second.data(), found->second.size());
    return sameSecret(presented, "Bearer " + token);
}

grpc::Status refusedToken() {
    return grpc::Status(grpc::StatusCode::UNAUTHENTICATED,
                        "this call needs \"authorization: Bearer <token>\" (api.token)");
}

// CONSUME STREAMS OPENED AT THE PACE THE SERVER KEEPS UP WITH. Each open makes
// a member, perhaps a group and its subscriptions; a client opening and
// dropping streams in a loop - 16,000 a second - took the server's time from
// everything else, and its own probe went unanswered for seconds. A bucket for
// the whole server and one for each client address, each a second's worth of
// opens deep: past either, RESOURCE_EXHAUSTED and when to come back.
class OpenAdmission {
public:
    void configure(uint32_t total, uint32_t perClient) {
        std::lock_guard<std::mutex> guard(_lock);
        _total = total;
        _perClient = perClient;
        _all = Bucket{(double)total, Clock::now()};
        _clients.clear();
    }

    // True: admitted. False: refused, `retryMs` from now it would be.
    bool admit(const std::string& peer, uint32_t& retryMs) {
        std::lock_guard<std::mutex> guard(_lock);
        const Clock::time_point now = Clock::now();
        Bucket* client = nullptr;
        if (_perClient != 0) {
            if (_clients.size() > 10000) prune(now);
            auto at = _clients.find(peer);
            if (at == _clients.end()) at = _clients.emplace(peer, Bucket{(double)_perClient, now}).first;
            client = &at->second;
            refill(*client, _perClient, now);
        }
        if (_total != 0) refill(_all, _total, now);
        const bool allOk = _total == 0 || _all.tokens >= 1.0;
        const bool clientOk = client == nullptr || client->tokens >= 1.0;
        if (allOk && clientOk) {
            if (_total != 0) _all.tokens -= 1.0;
            if (client) client->tokens -= 1.0;
            return true;
        }
        double wait = 0;
        if (!allOk) wait = std::max(wait, (1.0 - _all.tokens) / _total);
        if (!clientOk) wait = std::max(wait, (1.0 - client->tokens) / _perClient);
        retryMs = (uint32_t)std::max(1.0, wait * 1000.0 + 1.0);
        _refused++;
        return false;
    }

    uint64_t refused() const { return _refused.load(); }

private:
    typedef std::chrono::steady_clock Clock;
    struct Bucket {
        double tokens;
        Clock::time_point at;
    };
    static void refill(Bucket& b, uint32_t rate, Clock::time_point now) {
        const double seconds = std::chrono::duration<double>(now - b.at).count();
        b.at = now;
        b.tokens = std::min((double)rate, b.tokens + seconds * rate);
    }
    // Clients whose bucket has filled again hold nothing worth keeping.
    void prune(Clock::time_point now) {
        for (auto at = _clients.begin(); at != _clients.end();) {
            refill(at->second, _perClient, now);
            at = at->second.tokens >= _perClient ? _clients.erase(at) : std::next(at);
        }
    }
    std::mutex _lock;
    uint32_t _total = 0, _perClient = 0;
    Bucket _all{0, Clock::now()};
    std::unordered_map<std::string, Bucket> _clients;
    std::atomic<uint64_t> _refused{0};
};

OpenAdmission& openAdmission() {
    static OpenAdmission admission;
    return admission;
}

uint64_t consumeOpensRefused() { return openAdmission().refused(); }

// CALLS THAT CARRY AN EDGE NODE'S DECLARATIONS, A FEW AT A TIME. A reply or a
// request with tens of thousands of declarations is as many small objects to
// make, copy and free. A core polling ListEdgeNodes while its two edge nodes
// of 12,000 points were put again, on a gateway's single CPU, had ten or more
// of them building at once: every one waiting on the allocator's lock, none
// finishing before its client gave up and asked again, the CPU taken for
// minutes and the memory guard tripped, while PutEdgeNode waited 40 s for its
// turn. At most `limit` run at once; past it, RESOURCE_EXHAUSTED at once, with
// a retry hint (trailing metadata "retry-after-ms") from how long they take.
class LargeCalls {
public:
    void configure(uint32_t limit) {
        std::lock_guard<std::mutex> guard(_lock);
        _limit = limit;
    }

    // True: admitted, and leave() is owed. False: refused, `retryMs` the hint.
    bool enter(uint32_t& retryMs) {
        std::lock_guard<std::mutex> guard(_lock);
        if (_limit == 0 || _running < _limit) {
            _running++;
            return true;
        }
        // About when one running now is done: the recent average, at least 20 ms.
        retryMs = (uint32_t)std::min<double>(5000.0, std::max(20.0, _averageMs));
        _refused++;
        return false;
    }

    void leave(std::chrono::steady_clock::time_point began) {
        const double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - began).count();
        std::lock_guard<std::mutex> guard(_lock);
        if (_running > 0) _running--;
        _averageMs = _averageMs <= 0 ? ms : _averageMs * 0.8 + ms * 0.2;
    }

    uint64_t refused() const { return _refused.load(); }

private:
    std::mutex _lock;
    uint32_t _limit = 0, _running = 0;
    double _averageMs = 0;
    std::atomic<uint64_t> _refused{0};
};

LargeCalls& largeCalls() {
    static LargeCalls calls;
    return calls;
}

// A large call's reactor: admitted, it holds its place until the call is
// done - its reply written, not only made.
class LargeCallReactor final : public grpc::ServerUnaryReactor {
public:
    // False: answered already - refused with its retry hint, or its caller gone.
    bool admit(grpc::CallbackServerContext* context) {
        if (context->IsCancelled()) {
            Finish(grpc::Status(grpc::StatusCode::CANCELLED, "the caller gave up before it was answered"));
            return false;
        }
        uint32_t retryMs = 0;
        if (!largeCalls().enter(retryMs)) {
            context->AddTrailingMetadata("retry-after-ms", std::to_string(retryMs));
            Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED,
                                "busy with other calls that carry an edge node's declarations (api.large-calls): "
                                "send again in " + std::to_string(retryMs) + " ms"));
            return false;
        }
        _in = true;
        return true;
    }
    void OnDone() override {
        if (_in) largeCalls().leave(_began);
        delete this;
    }

private:
    std::chrono::steady_clock::time_point _began = std::chrono::steady_clock::now();
    bool _in = false;
};

// A client's address without its port: "ipv4:10.0.0.7:51234" is "ipv4:10.0.0.7".
std::string clientAddressOf(const std::string& peer) {
    const size_t colon = peer.rfind(':');
    if (colon == std::string::npos || colon + 1 >= peer.size()) return peer;
    for (size_t i = colon + 1; i < peer.size(); i++) {
        if (peer[i] < '0' || peer[i] > '9') return peer;
    }
    return peer.substr(0, colon);
}

grpc::Status noAuthority() {
    return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                        "logins are decided by this server's login database "
                        "(authentication: database), not an authority");
}

// --- Between the wire and Authority.h -------------------------------------------

// This run of the server: when it started, and an id new at every start
// (HelloReply.run_id) - what an application that restarts checks before it
// takes the server over.
struct ThisRun {
    int64_t startedMs = 0;
    std::string id;
};
const ThisRun& thisRun() {
    static const ThisRun run = [] {
        ThisRun r;
        r.startedMs = (int64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::system_clock::now().time_since_epoch()).count();
        uint8_t bytes[12] = {0};
        auth::randomBytes(bytes, sizeof bytes);
        static const char hex[] = "0123456789abcdef";
        for (uint8_t b : bytes) {
            r.id.push_back(hex[b >> 4]);
            r.id.push_back(hex[b & 15]);
        }
        return r;
    }();
    return run;
}

AuthorityRefusal refusalOf(v1::Refusal refusal) {
    switch (refusal) {
    case v1::REFUSAL_BAD_CREDENTIALS: return AuthorityRefusal::BadCredentials;
    case v1::REFUSAL_BANNED: return AuthorityRefusal::Banned;
    case v1::REFUSAL_QUOTA: return AuthorityRefusal::Quota;
    case v1::REFUSAL_UNAVAILABLE: return AuthorityRefusal::Unavailable;
    case v1::REFUSAL_BUSY: return AuthorityRefusal::Busy;
    default: break;
    }
    return AuthorityRefusal::NotAuthorized;
}

std::shared_ptr<const AuthorityScope> scopeOf(const v1::Scope& wire) {
    std::shared_ptr<AuthorityScope> scope(new AuthorityScope());
    scope->publish.assign(wire.publish().begin(), wire.publish().end());
    scope->subscribe.assign(wire.subscribe().begin(), wire.subscribe().end());
    scope->subscribeWide.assign(wire.subscribe_wide().begin(), wire.subscribe_wide().end());
    scope->deny.assign(wire.deny().begin(), wire.deny().end());
    scope->hasMaxSessions = wire.has_max_sessions();
    scope->maxSessions = wire.max_sessions();
    scope->hasMaxRetained = wire.has_max_retained();
    scope->maxRetained = wire.max_retained();
    scope->tag = wire.tag().substr(0, 255);
    scope->settle();
    return scope;
}

AuthorityDecision decisionOf(const v1::Decision& wire) {
    AuthorityDecision decision;
    decision.id = wire.id();
    decision.allow = wire.allow();
    decision.refusal = refusalOf(wire.refusal());
    decision.ttlSeconds = wire.ttl_seconds();
    if (decision.allow) decision.scope = scopeOf(wire.scope());
    decision.hasLogin = wire.has_login();
    decision.login = wire.login();
    decision.replaceSession = wire.replace_session();
    return decision;
}

void questionTo(const AuthorityQuestion& question, v1::ConnectQuestion& wire) {
    wire.set_id(question.id);
    wire.set_client_id(question.clientId);
    if (question.hasUsername) wire.set_username(question.username);
    if (question.hasPassword) wire.set_password(question.password);
    wire.set_address(question.address);
    wire.set_listener(question.secure ? v1::LISTENER_TLS : v1::LISTENER_PLAIN);
    wire.set_listener_name(question.listenerName);
    wire.set_protocol_version(question.protocol);
    if (!question.certificateName.empty()) {
        wire.mutable_certificate()->set_common_name(question.certificateName);
        wire.mutable_certificate()->set_fingerprint(question.certificateFingerprint);
    }
}

// --- Messages: properties, deliveries, events -----------------------------------

void propertiesTo(const MqttOwnedProperties& p, v1::Properties& wire) {
    if (p.hasPayloadFormat) wire.set_payload_is_utf8(p.payloadFormat == 1);
    if (p.hasContentType) wire.set_content_type(p.contentType);
    if (p.hasResponseTopic) wire.set_response_topic(p.responseTopic);
    if (p.hasCorrelationData) {
        wire.set_correlation_data(std::string(p.correlationData.begin(), p.correlationData.end()));
    }
    if (p.hasExpiry) wire.set_message_expiry_seconds(p.expiryInterval);
    for (const auto& user : p.user) {
        v1::UserProperty* one = wire.add_user_properties();
        one->set_name(user.key);
        one->set_value(user.value);
    }
}

MqttOwnedProperties propertiesOf(const v1::Properties& wire) {
    MqttOwnedProperties p;
    if (wire.has_payload_is_utf8()) p.setPayloadFormat(wire.payload_is_utf8());
    if (!wire.content_type().empty()) p.setContentType(wire.content_type().c_str());
    if (!wire.response_topic().empty()) p.setResponseTopic(wire.response_topic().c_str());
    if (!wire.correlation_data().empty()) {
        p.setCorrelationData((const uint8_t*)wire.correlation_data().data(), wire.correlation_data().size());
    }
    if (wire.has_message_expiry_seconds()) p.setMessageExpiry(wire.message_expiry_seconds());
    for (const v1::UserProperty& user : wire.user_properties()) {
        p.addUserProperty(user.name().c_str(), user.value().c_str());
    }
    return p;
}

void deliveryTo(uint64_t id, const AppMessage& m, bool replay, bool redelivered, v1::ConsumeDown& down) {
    if (m.isEvent) {
        v1::ClientEvent* event = down.mutable_event();
        event->set_id(id);
        switch (m.event.kind) {
        case AppClientEvent::Connected: event->set_kind(v1::CLIENT_EVENT_CONNECTED); break;
        case AppClientEvent::Disconnected: event->set_kind(v1::CLIENT_EVENT_DISCONNECTED); break;
        case AppClientEvent::Subscribed: event->set_kind(v1::CLIENT_EVENT_SUBSCRIBED); break;
        case AppClientEvent::Unsubscribed: event->set_kind(v1::CLIENT_EVENT_UNSUBSCRIBED); break;
        case AppClientEvent::ServerStarted: event->set_kind(v1::CLIENT_EVENT_SERVER_STARTED); break;
        case AppClientEvent::PublishRefused: event->set_kind(v1::CLIENT_EVENT_PUBLISH_REFUSED); break;
        case AppClientEvent::SubscribeRefused: event->set_kind(v1::CLIENT_EVENT_SUBSCRIBE_REFUSED); break;
        case AppClientEvent::ConnectRefused: event->set_kind(v1::CLIENT_EVENT_CONNECT_REFUSED); break;
        case AppClientEvent::HandshakeFailed: event->set_kind(v1::CLIENT_EVENT_HANDSHAKE_FAILED); break;
        default: event->set_kind(v1::CLIENT_EVENT_UNSPECIFIED); break;
        }
        event->set_client_id(m.event.clientId);
        event->set_login(m.event.login);
        event->set_time_ms(m.event.timeMs);
        event->set_resumed(m.event.resumed);
        event->set_reason_code(m.event.reasonCode);
        event->set_filter(m.event.filter);
        event->set_qos(m.event.qos);
        event->set_address(m.event.address);
        event->set_detail(m.event.detail);
        event->set_listener(m.event.listener);
        return;
    }
    v1::Delivery* d = down.mutable_delivery();
    d->set_id(id);
    d->set_topic(m.topic);
    d->set_payload(m.payload);
    d->set_qos(m.qos);
    d->set_retain(m.retain);
    propertiesTo(m.properties, *d->mutable_properties());
    v1::Publisher* publisher = d->mutable_publisher();
    publisher->set_client_id(m.clientId);
    publisher->set_login(m.login);
    publisher->set_tag(m.tag);
    publisher->set_origin(m.origin);
    d->set_broker_time_ms(m.brokerTimeMs);
    d->set_replay(replay);
    d->set_redelivered(redelivered);
    d->set_connection(m.connection);
}

v1::PublishOutcome outcomeOf(AppPublishOutcome outcome) {
    switch (outcome) {
    case AppPublishOutcome::Accepted: return v1::PUBLISH_ACCEPTED;
    case AppPublishOutcome::Delivered: return v1::PUBLISH_DELIVERED;
    case AppPublishOutcome::NoSubscribers: return v1::PUBLISH_NO_SUBSCRIBERS;
    case AppPublishOutcome::Partial: return v1::PUBLISH_PARTIAL;
    case AppPublishOutcome::Refused: return v1::PUBLISH_REFUSED;
    case AppPublishOutcome::NotConnected: return v1::PUBLISH_NOT_CONNECTED;
    case AppPublishOutcome::Stored: return v1::PUBLISH_STORED;
    }
    return v1::PUBLISH_OUTCOME_UNSPECIFIED;
}

void resultTo(const AppPublishResult& result, uint64_t requestId, v1::PublishReply& reply) {
    reply.set_request_id(requestId);
    reply.set_outcome(outcomeOf(result.outcome));
    reply.set_reason_code(result.reasonCode);
    reply.set_matched(result.matched);
    reply.set_acknowledged(result.acknowledged);
    reply.set_pending(result.pending);
}

// CONFIRM_DELIVERED waits as long as the call may: its gRPC deadline, or ten
// seconds for one with none.
uint32_t deadlineMsOf(grpc::CallbackServerContext* context) {
    const auto deadline = context->deadline();
    const auto now = std::chrono::system_clock::now();
    if (deadline <= now || deadline - now > std::chrono::hours(24)) return 10000;
    return (uint32_t)std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
}

// A Sparkplug payload given typed (PublishRequest.sparkplug) is encoded here,
// in place of message.payload; `error` says why when it cannot be.
AppPublish publishOf(const v1::PublishRequest& request, std::string* error = nullptr) {
    AppPublish message;
    message.confirmDelivered = request.confirm() == v1::CONFIRM_DELIVERED;
    message.topic = request.message().topic();
    message.payload = request.message().payload();
    message.qos = (uint8_t)request.message().qos();
    message.retain = request.message().retain();
    message.properties = propertiesOf(request.message().properties());
    message.connection = request.connection();
    message.origin = request.origin();
    if (request.has_sparkplug()) {
        std::string why;
        if (!sparkplug_codec::encode(request.sparkplug(), request.sparkplug_compress(), message.payload, why) && error) {
            *error = "sparkplug: " + why;
        }
    }
    return message;
}

// --- Connections -------------------------------------------------------------------

AppPublish messageOf(const v1::Message& wire) {
    AppPublish m;
    m.topic = wire.topic();
    m.payload = wire.payload();
    m.qos = (uint8_t)wire.qos();
    m.retain = wire.retain();
    m.properties = propertiesOf(wire.properties());
    return m;
}

// A ConsumeOpen's filters, each with its subscription options byte.
void subscriptionsOf(const v1::ConsumeOpen& wire, AppConsumeOptions& options) {
    options.filters.assign(wire.filters().begin(), wire.filters().end());
    options.subscribeOptions.assign(options.filters.size(), (uint8_t)MQ_QOS_1);
    for (const v1::Subscription& one : wire.subscriptions()) {
        // Out of range is kept out of range, for AppHub::open to refuse.
        const uint32_t qos = one.has_qos() ? one.qos() : 1u;
        const uint32_t handling = (uint32_t)one.retain_handling();
        uint8_t byte = (uint8_t)(qos > 3 ? 3 : qos);
        if (one.no_local()) byte |= MQ_SUBOPT_NO_LOCAL;
        if (one.retain_as_published()) byte |= MQ_SUBOPT_RETAIN_AS_PUB;
        byte |= (uint8_t)((handling > 3 ? 3 : handling) << MQ_SUBOPT_RETAIN_HANDLING_SHIFT);
        auto at = std::find(options.filters.begin(), options.filters.end(), one.filter());
        if (at == options.filters.end()) {
            options.filters.push_back(one.filter());
            options.subscribeOptions.push_back(byte);
        } else {
            options.subscribeOptions[(size_t)(at - options.filters.begin())] = byte;
        }
    }
}

void groupTo(const AppGroupInfo& info, v1::GroupInfo& group) {
    group.set_group(info.group);
    group.set_connection(info.connection);
    for (size_t i = 0; i < info.filters.size(); i++) {
        group.add_filters(info.filters[i]);
        const uint8_t byte = i < info.subscribeOptions.size() ? info.subscribeOptions[i] : (uint8_t)MQ_QOS_1;
        v1::Subscription* one = group.add_subscriptions();
        one->set_filter(info.filters[i]);
        one->set_qos(byte & MQ_SUBOPT_QOS_MASK);
        one->set_no_local((byte & MQ_SUBOPT_NO_LOCAL) != 0);
        one->set_retain_as_published((byte & MQ_SUBOPT_RETAIN_AS_PUB) != 0);
        one->set_retain_handling(
            (v1::RetainHandling)((byte & MQ_SUBOPT_RETAIN_HANDLING_MASK) >> MQ_SUBOPT_RETAIN_HANDLING_SHIFT));
    }
    group.set_members(info.members);
    group.set_queued(info.queued);
    group.set_in_flight(info.inFlight);
    group.set_refused(info.refused);
    group.set_oldest_ms(info.oldestMs);
    group.set_queued_bytes(info.queuedBytes);
    group.set_queued_on_disk(info.onDisk);
    group.set_disk_bytes(info.diskBytes);
    group.set_disk_limit(info.diskLimit);
    group.set_dropped_oldest(info.droppedOldest);
    group.set_on_full(info.onFull == AppOnFull::Refuse ? v1::ON_FULL_REFUSE
                      : info.onFull == AppOnFull::Drop ? v1::ON_FULL_DROP
                                                       : v1::ON_FULL_KEEP);
}

// A Put refused: a kafka connection in a build without Kafka is not the
// caller's mistake.
grpc::Status putRefused(const AppConnections& connections, const v1::ConnectionSpec& wire, const std::string& error) {
    if (wire.has_kafka() && !connections.kafkaLinks()) return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, error);
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error);
}

AppConnectionSpec specOf(const v1::ConnectionSpec& wire) {
    AppConnectionSpec s;
    s.id = wire.id();
    for (const v1::Endpoint& e : wire.servers()) s.servers.push_back(AppEndpoint{e.host(), (uint16_t)e.port()});
    s.clientId = wire.client_id();
    s.hasUsername = wire.has_username();
    s.username = wire.username();
    s.hasPassword = wire.has_password();
    s.password = wire.password();
    s.tls = wire.tls().enabled();
    s.caPem = wire.tls().ca_pem();
    s.serverName = wire.tls().server_name();
    s.certificatePem = wire.tls().certificate_pem();
    s.keyPem = wire.tls().key_pem();
    s.protocol = wire.protocol_version() == 4 ? 4 : 5;
    s.keepaliveSeconds = wire.keepalive_seconds() ? wire.keepalive_seconds() : 30;
    s.cleanStart = wire.clean_start();
    s.sessionExpirySeconds = wire.session_expiry_seconds();
    if (wire.has_will() && !wire.will().topic().empty()) {
        s.hasWill = true;
        s.will = messageOf(wire.will());
    }
    s.reconnectWhenAsked = wire.reconnect() == v1::RECONNECT_WHEN_ASKED;
    s.primaryCheckSeconds = wire.primary_check_seconds() ? wire.primary_check_seconds() : 60;
    s.thisServer = wire.this_server();
    if (wire.has_kafka()) {
        const v1::KafkaLink& k = wire.kafka();
        s.kafka = true;
        s.link.cluster = k.cluster();
        s.link.inTopics.assign(k.kafka_topics().begin(), k.kafka_topics().end());
        s.link.inPattern = k.kafka_topic_pattern();
        s.link.outTopic = k.kafka_topic();
        s.link.key = k.key();
        s.link.consumerGroup = k.consumer_group();
        s.link.stateConnection = k.state_connection();
        s.link.maxMessageBytes = k.max_message_bytes();
        s.link.queueMessages = k.queue_messages();
        s.link.queueBytes = k.queue_bytes();
        s.link.receiveMaximum = k.receive_maximum();
        s.link.maxRetained = k.max_retained();
    }
    s.willDelaySeconds = wire.will_delay_seconds();
    s.receiveMaximum = (uint16_t)std::min<uint32_t>(wire.receive_maximum(), 65535);
    s.topicAliasMaximum = (uint16_t)std::min<uint32_t>(wire.topic_alias_maximum(), 65535);
    s.maximumPacketSize = wire.maximum_packet_size();
    s.connectTimeoutSeconds = wire.connect_timeout_seconds();
    s.ackTimeoutSeconds = wire.ack_timeout_seconds();
    if (wire.max_queued_operations()) s.maxQueuedOperations = wire.max_queued_operations();
    if (wire.store_and_forward().enabled()) {
        const v1::StoreAndForward& k = wire.store_and_forward();
        s.storeAndForward = true;
        if (k.max_messages()) s.storeMaxMessages = k.max_messages();
        if (k.window()) s.storeWindow = std::min<uint32_t>(k.window(), 256);
        if (k.max_bytes()) s.storeMaxBytes = k.max_bytes();
        s.storeDropOldest = k.when_full() == v1::WHEN_FULL_DROP_OLDEST;
    }
    return s;
}

void infoTo(const AppConnectionInfo& info, v1::ConnectionInfo& wire) {
    v1::ConnectionSpec* s = wire.mutable_spec();
    s->set_id(info.spec.id);
    for (const AppEndpoint& e : info.spec.servers) {
        v1::Endpoint* endpoint = s->add_servers();
        endpoint->set_host(e.host);
        endpoint->set_port(e.port);
    }
    s->set_client_id(info.spec.clientId);
    if (info.spec.hasUsername) s->set_username(info.spec.username);
    s->mutable_tls()->set_enabled(info.spec.tls);
    s->mutable_tls()->set_ca_pem(info.spec.caPem);
    s->mutable_tls()->set_server_name(info.spec.serverName);
    s->mutable_tls()->set_certificate_pem(info.spec.certificatePem);
    s->set_protocol_version(info.spec.protocol);
    s->set_keepalive_seconds(info.spec.keepaliveSeconds);
    s->set_clean_start(info.spec.cleanStart);
    s->set_session_expiry_seconds(info.spec.sessionExpirySeconds);
    if (info.spec.hasWill) {
        v1::Message* will = s->mutable_will();
        will->set_topic(info.spec.will.topic);
        will->set_payload(info.spec.will.payload);
        will->set_qos(info.spec.will.qos);
        will->set_retain(info.spec.will.retain);
        propertiesTo(info.spec.will.properties, *will->mutable_properties());
    }
    s->set_this_server(info.spec.thisServer);
    if (info.spec.kafka) {
        v1::KafkaLink* k = s->mutable_kafka();
        k->set_cluster(info.spec.link.cluster);
        for (const std::string& t : info.spec.link.inTopics) k->add_kafka_topics(t);
        k->set_kafka_topic_pattern(info.spec.link.inPattern);
        k->set_kafka_topic(info.spec.link.outTopic);
        k->set_key(info.spec.link.key);
        k->set_consumer_group(info.spec.link.consumerGroup);
        k->set_state_connection(info.spec.link.stateConnection);
        k->set_max_message_bytes(info.spec.link.maxMessageBytes);
        k->set_queue_messages(info.spec.link.queueMessages);
        k->set_queue_bytes(info.spec.link.queueBytes);
        k->set_receive_maximum(info.spec.link.receiveMaximum);
        k->set_max_retained(info.spec.link.maxRetained);
        v1::KafkaLinkStatus* status = wire.mutable_kafka();
        status->set_reachable(info.link.reachable);
        status->set_records_out(info.link.recordsOut);
        status->set_records_out_failed(info.link.recordsOutFailed);
        status->set_records_in(info.link.recordsIn);
        status->set_records_in_invalid(info.link.recordsInInvalid);
        status->set_records_in_refused(info.link.recordsInRefused);
        status->set_waiting_for_room(info.link.waitingForRoom);
        status->set_room_waits(info.link.roomWaits);
        status->set_lag(info.link.lag);
        status->set_held_acknowledgements(info.link.held);
    }
    s->set_will_delay_seconds(info.spec.willDelaySeconds);
    s->set_receive_maximum(info.spec.receiveMaximum);
    s->set_topic_alias_maximum(info.spec.topicAliasMaximum);
    s->set_maximum_packet_size(info.spec.maximumPacketSize);
    s->set_connect_timeout_seconds(info.spec.connectTimeoutSeconds);
    s->set_ack_timeout_seconds(info.spec.ackTimeoutSeconds);
    s->set_max_queued_operations(info.spec.maxQueuedOperations);
    if (info.spec.storeAndForward) {
        v1::StoreAndForward* k = s->mutable_store_and_forward();
        k->set_enabled(true);
        k->set_max_messages(info.spec.storeMaxMessages);
        k->set_window(info.spec.storeWindow);
        k->set_max_bytes(info.spec.storeMaxBytes);
        k->set_when_full(info.spec.storeDropOldest ? v1::WHEN_FULL_DROP_OLDEST : v1::WHEN_FULL_REFUSE);
    }
    wire.set_stored(info.stored);
    wire.set_stored_bytes(info.storedBytes);
    wire.set_oldest_stored_ms(info.oldestStoredMs);
    wire.set_stored_dropped(info.storedDropped);
    wire.set_stored_expired(info.storedExpired);
    wire.set_reading_held(info.readingHeld);
    wire.set_read_holds(info.readHolds);
    wire.set_read_held_ms(info.readHeldMs);
    for (const auto& r : info.refusedSubscriptions) {
        v1::RefusedSubscription* one = wire.add_refused_subscriptions();
        one->set_filter(r.first);
        one->set_reason(r.second);
    }
    wire.set_subscriptions_refused(info.subscriptionsRefused);
    wire.set_dropped_too_large(info.droppedTooLarge);
    s->set_reconnect(info.spec.reconnectWhenAsked ? v1::RECONNECT_WHEN_ASKED : v1::RECONNECT_AUTOMATIC);
    s->set_primary_check_seconds(info.spec.primaryCheckSeconds);
    switch (info.state) {
    case AppConnectionState::Connecting: wire.set_state(v1::CONNECTION_CONNECTING); break;
    case AppConnectionState::Connected: wire.set_state(v1::CONNECTION_CONNECTED); break;
    case AppConnectionState::Waiting: wire.set_state(v1::CONNECTION_WAITING); break;
    case AppConnectionState::BackingOff: wire.set_state(v1::CONNECTION_BACKING_OFF); break;
    case AppConnectionState::Refused: wire.set_state(v1::CONNECTION_REFUSED); break;
    }
    wire.set_server_index(info.serverIndex);
    wire.set_session_present(info.sessionPresent);
    wire.set_last_error(info.lastError);
    wire.set_since_ms(info.sinceMs);
    wire.set_messages_in(info.messagesIn);
    wire.set_messages_out(info.messagesOut);
    wire.set_bytes_in(info.bytesIn);
    wire.set_bytes_out(info.bytesOut);
    wire.set_outbound_waiting(info.outboundWaiting);
    wire.set_outbound_unwritten_bytes(info.outboundUnwrittenBytes);
}


// =============================================================================
// ADMIN: one function per call, on proto types - the gRPC service and the REST
// surface both call these, so the two cannot say different things
// =============================================================================

typedef std::function<void(const grpc::Status&)> Done;

std::string dataJson(const google::protobuf::Map<std::string, std::string>& data) {
    json::Object o;
    for (const auto& pair : data) o.add(pair.first, pair.second);
    return o.str();
}

void dataFrom(const json::Value& value, google::protobuf::Map<std::string, std::string>& into) {
    for (const auto& field : value.fields) into[field.first] = field.second.text;
}

void loginFrom(const json::Value& u, v1::Login& login) {
    login.set_name(u.str("username"));
    login.set_enabled(u.flag("enabled"));
    login.set_pending(u.flag("pending"));
    login.set_admin(u.flag("admin"));
    std::vector<std::string> publish, subscribe;
    u.strings("publish", publish);
    u.strings("subscribe", subscribe);
    for (const std::string& f : publish) login.add_publish(f);
    for (const std::string& f : subscribe) login.add_subscribe(f);
    login.set_fingerprint(u.str("fingerprint"));
    login.set_site(u.str("site"));
    const std::string by = u.str("provisioned_by");
    login.set_made_by(by.empty() ? "hand" : by);
    dataFrom(u["data"], *login.mutable_data());
}

void keyFrom(const json::Value& k, v1::SiteKey& key) {
    key.set_name(k.str("name"));
    key.set_site(k.str("site"));
    key.set_manual_approval(k.str("approval") == "manual");
    key.set_devices((int32_t)k.integer("devices", -1));
    key.set_expires_ms(k.integer("expires") * 1000);
    key.set_device(k.str("device"));
    std::vector<std::string> publish, subscribe;
    k.strings("publish", publish);
    k.strings("subscribe", subscribe);
    for (const std::string& f : publish) key.add_publish(f);
    for (const std::string& f : subscribe) key.add_subscribe(f);
    dataFrom(k["data"], *key.mutable_data());
    const std::string state = k.str("state");
    key.set_state(state == "suspended" ? v1::KEY_SUSPENDED : state == "revoked" ? v1::KEY_REVOKED : v1::KEY_ACTIVE);
    key.set_typed(k.flag("typed"));
}

const char* keyStateName(v1::KeyState state) {
    return state == v1::KEY_SUSPENDED ? "suspended" : state == v1::KEY_REVOKED ? "revoked" : "active";
}

class AdminCore {
public:
    AdminCore(const ApiServer::Services& services)
        : _s(services),
          _startedMs(std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch()).count()) {}

    // --- Logins and site keys: the login database's own requests ---

    // A request to the login database; its answer, or false with `status`.
    bool ask(const std::string& request, json::Value& reply, grpc::Status& status) {
        if (_s.logins == nullptr) {
            status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                                  "logins are not kept by this server (authentication: database)");
            return false;
        }
        if (!json::parse(_s.logins->admin(request, std::string(), std::string(), "the Application API"), reply) ||
            !reply.flag("ok")) {
            const std::string error = reply.str("error", "the login database did not answer");
            const grpc::StatusCode code =
                error.find("no user") != std::string::npos || error.find("no key") != std::string::npos
                    ? grpc::StatusCode::NOT_FOUND
                : error.find("exists") != std::string::npos ? grpc::StatusCode::ALREADY_EXISTS
                                                            : grpc::StatusCode::INVALID_ARGUMENT;
            status = grpc::Status(code, error);
            return false;
        }
        return true;
    }

    // --- Settings: the login database's config.* ---

    static void problemsFrom(const json::Value& list, google::protobuf::RepeatedPtrField<v1::SettingProblem>& out) {
        for (const json::Value& p : list.items) {
            v1::SettingProblem* problem = out.Add();
            problem->set_path(p.str("path"));
            problem->set_message(p.str("message"));
            problem->set_line((uint32_t)p.integer("line"));
            problem->set_warning(p.flag("warning"));
        }
    }

    // A config.* request; false, with `status`, when there is no settings store or it would not answer.
    bool settings(const std::string& command, const v1::SettingsChange* change, json::Value& answer,
                  grpc::Status& status) {
        if (_s.logins == nullptr) {
            status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                                  "settings are kept in the login database (serve --data, or authentication: database)");
            return false;
        }
        json::Object q;
        q.add("command", command);
        if (change != nullptr) {
            if (!change->set().empty()) {
                json::Object set;
                for (const auto& kv : change->set()) set.add(kv.first, kv.second);
                q.raw("set", set.str());
            }
            if (change->remove_size() > 0) {
                std::vector<std::string> remove(change->remove().begin(), change->remove().end());
                q.raw("remove", json::array(remove));
            }
            if (change->has_document()) q.add("document", change->document());
            if (change->restart()) q.add("restart", true);
        }
        if (!json::parse(_s.logins->admin(q.str(), std::string(), std::string(), "the Application API"), answer)) {
            status = grpc::Status(grpc::StatusCode::INTERNAL, "the settings store did not answer");
            return false;
        }
        return true;
    }

    void getSettings(v1::Settings* reply, Done done) {
        json::Value answer;
        grpc::Status status;
        if (!settings("config.get", nullptr, answer, status)) return done(status);
        if (!answer.flag("ok")) return done(grpc::Status(grpc::StatusCode::INTERNAL, answer.str("error")));
        reply->set_source(answer.str("source"));
        reply->set_file(answer.str("file"));
        reply->set_document(answer.str("document"));
        for (const auto& f : answer["overrides"].fields) (*reply->mutable_overrides())[f.first] = f.second.text;
        for (const json::Value& p : answer["pinned"].items) reply->add_pinned(p.text);
        problemsFrom(answer["problems"], *reply->mutable_problems());
        reply->set_restart_required(answer.flag("restart_required"));
        done(grpc::Status::OK);
    }

    void changeSettings(const std::string& command, const v1::SettingsChange& request, v1::SettingsResult* reply,
                        Done done) {
        json::Value answer;
        grpc::Status status;
        if (!settings(command, &request, answer, status)) return done(status);
        problemsFrom(answer["problems"], *reply->mutable_problems());
        reply->set_restart_required(answer.flag("restart_required"));
        reply->set_restarting(answer.flag("restarting"));
        reply->set_tls_applied(answer.flag("tls_applied"));
        // A check answers with the problems; a change that would not load is refused, saying why.
        if (!answer.flag("ok") && command != "config.check") {
            std::string why = answer.str("error", "the settings were not stored");
            for (const v1::SettingProblem& p : reply->problems()) {
                if (!p.warning()) why += "; " + (p.path().empty() ? std::string() : p.path() + ": ") + p.message();
            }
            return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, why));
        }
        done(grpc::Status::OK);
    }

    void listLogins(const v1::ListRequest& request, v1::ListLoginsReply* reply, Done done) {
        json::Object q;
        q.add("command", "user.list").add("prefix", request.prefix()).add("after", request.page_token());
        q.add("limit", (long long)(request.page_size() ? std::min(request.page_size(), 1000u) : 100u));
        json::Value answer;
        grpc::Status status;
        if (!ask(q.str(), answer, status)) return done(status);
        for (const json::Value& u : answer["users"].items) loginFrom(u, *reply->add_logins());
        reply->set_total((uint64_t)answer.integer("total"));
        reply->set_next_page_token(answer.str("next"));
        done(grpc::Status::OK);
    }

    void getLogin(const std::string& name, v1::Login* reply, Done done) {
        json::Object q;
        q.add("command", "user.get").add("username", name);
        json::Value answer;
        grpc::Status status;
        if (!ask(q.str(), answer, status)) return done(status);
        loginFrom(answer["user"], *reply);
        done(grpc::Status::OK);
    }

    void putLogin(const v1::PutLoginRequest& request, v1::PutLoginReply* reply, Done done) {
        const v1::Login& login = request.login();
        if (login.name().empty()) return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "the login needs a name"));
        json::Value answer;
        grpc::Status status;
        json::Object exists;
        exists.add("command", "user.get").add("username", login.name());
        const bool known = ask(exists.str(), answer, status);
        if (!known && status.error_code() != grpc::StatusCode::NOT_FOUND) return done(status);
        std::vector<std::string> publish(login.publish().begin(), login.publish().end());
        std::vector<std::string> subscribe(login.subscribe().begin(), login.subscribe().end());
        json::Object q;
        q.add("command", known ? "user.set" : "user.add").add("username", login.name());
        q.raw("publish", json::array(publish)).raw("subscribe", json::array(subscribe));
        q.add("admin", login.admin());
        if (known) q.add("enabled", login.enabled());
        if (!login.fingerprint().empty() || known) q.add("fingerprint", login.fingerprint());
        q.raw("data", dataJson(login.data()));
        if (request.has_password()) q.add("password", request.password());
        if (!ask(q.str(), answer, status)) return done(status);
        reply->set_password(answer.str("password"));
        if (request.approve()) {
            json::Object approve;
            approve.add("command", "user.approve").add("username", login.name());
            if (!ask(approve.str(), answer, status)) return done(status);
        }
        getLogin(login.name(), reply->mutable_login(), done);
    }

    void deleteLogin(const std::string& name, v1::DeleteReply* reply, Done done) {
        json::Object q;
        q.add("command", "user.remove").add("username", name);
        json::Value answer;
        grpc::Status status;
        if (!ask(q.str(), answer, status)) return done(status);
        reply->set_removed(1);
        done(grpc::Status::OK);
    }

    void resetLogin(const std::string& name, v1::PutLoginReply* reply, Done done) {
        json::Object q;
        q.add("command", "user.reset").add("username", name);
        json::Value answer;
        grpc::Status status;
        if (!ask(q.str(), answer, status)) return done(status);
        reply->set_password(answer.str("password"));
        getLogin(name, reply->mutable_login(), done);
    }

    void listKeys(v1::ListKeysReply* reply, Done done) {
        json::Value answer;
        grpc::Status status;
        if (!ask("{\"command\":\"key.list\"}", answer, status)) return done(status);
        for (const json::Value& k : answer["keys"].items) keyFrom(k, *reply->add_keys());
        done(grpc::Status::OK);
    }

    void putKey(const v1::SiteKey& key, v1::PutKeyReply* reply, Done done) {
        // A pasted "<name>.<secret>" is named by itself.
        const std::string named = !key.name().empty() || key.key_text().find('.') == std::string::npos
                                      ? key.name() : key.key_text().substr(0, key.key_text().find('.'));
        if (named.empty()) return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "the key needs a name"));
        json::Value answer;
        grpc::Status status;
        if (!ask("{\"command\":\"key.list\"}", answer, status)) return done(status);
        bool known = false;
        for (const json::Value& k : answer["keys"].items) known = known || k.str("name") == named;
        json::Object q;
        if (known) {
            // A key flashed into devices never changes; what it allows does, in place: its devices at once (when
            // given), approval, expiry and what it hands its devices. Its rules, site and device are set when made.
            q.add("command", "key.set").add("name", named).raw("data", dataJson(key.data()));
            q.add("approval", key.manual_approval() ? "manual" : "auto");
            q.add("expires", (long long)(key.expires_ms() / 1000));
            if (key.has_devices()) q.add("devices", (long long)(key.devices() < -1 ? -1 : key.devices()));
            if (key.has_state()) q.add("state", keyStateName(key.state()));
            if (!key.key_text().empty()) {
                return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                         "a key's text is set when it is made: delete it and make it again"));
            }
        } else {
            std::vector<std::string> publish(key.publish().begin(), key.publish().end());
            std::vector<std::string> subscribe(key.subscribe().begin(), key.subscribe().end());
            q.add("command", "key.create").add("name", named).add("site", key.site());
            q.add("approval", key.manual_approval() ? "manual" : "auto");
            if (key.has_devices() && key.devices() >= 0) q.add("devices", (long long)key.devices());
            if (key.expires_ms() != 0) q.add("expires", (long long)(key.expires_ms() / 1000));
            if (!key.device().empty()) q.add("device", key.device());
            if (key.has_state()) q.add("state", keyStateName(key.state()));
            if (!key.key_text().empty()) q.add("key", key.key_text());
            q.raw("publish", json::array(publish)).raw("subscribe", json::array(subscribe));
            q.raw("data", dataJson(key.data()));
        }
        if (!ask(q.str(), answer, status)) return done(status);
        reply->set_secret(answer.str("key"));
        v1::ListKeysReply keys;
        listKeys(&keys, [&](const grpc::Status&) {});
        for (const v1::SiteKey& k : keys.keys()) {
            if (k.name() == named) *reply->mutable_key() = k;
        }
        done(grpc::Status::OK);
    }

    void deleteKey(const std::string& name, v1::DeleteReply* reply, Done done) {
        json::Object q;
        q.add("command", "key.remove").add("name", name);
        json::Value answer;
        grpc::Status status;
        if (!ask(q.str(), answer, status)) return done(status);
        reply->set_removed(1);
        done(grpc::Status::OK);
    }

    // --- Sessions, on every shard ---

    void listSessions(const v1::ListSessionsRequest& request, v1::ListSessionsReply* reply, Done done) {
        if (_s.admin == nullptr) return done(unavailable());
        struct Gathered {
            std::mutex lock;
            std::vector<MqttBrokerSessionSummary> all;
        };
        std::shared_ptr<Gathered> gathered(new Gathered());
        const v1::ListSessionsRequest filter = request;
        _s.admin->everyShard(
            [gathered, filter](uint32_t, MqttBroker& broker) {
                std::vector<MqttBrokerSessionSummary> mine;
                broker.describeSessions([](void* context, const MqttBrokerSessionSummary& s) {
                    static_cast<std::vector<MqttBrokerSessionSummary>*>(context)->push_back(s);
                }, &mine, filter.client_id_prefix(), filter.login());
                std::lock_guard<std::mutex> guard(gathered->lock);
                for (auto& s : mine) gathered->all.push_back(std::move(s));
            },
            [gathered, filter, reply, done]() {
                std::vector<MqttBrokerSessionSummary>& all = gathered->all;
                std::sort(all.begin(), all.end(), [](const MqttBrokerSessionSummary& a, const MqttBrokerSessionSummary& b) {
                    return a.clientId < b.clientId;
                });
                const size_t limit = filter.page_size() ? std::min<size_t>(filter.page_size(), 1000) : 100;
                const int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::system_clock::now().time_since_epoch()).count();
                for (const MqttBrokerSessionSummary& s : all) {
                    if (!filter.page_token().empty() && s.clientId <= filter.page_token()) continue;
                    if (s.clientId.compare(0, filter.client_id_prefix().size(), filter.client_id_prefix()) != 0) continue;
                    if (!filter.login().empty() && s.login != filter.login()) continue;
                    if (filter.connected_only() && !s.connected) continue;
                    if ((size_t)reply->sessions_size() == limit) {
                        reply->set_next_page_token(reply->sessions(reply->sessions_size() - 1).client_id());
                        break;
                    }
                    v1::Session* out = reply->add_sessions();
                    out->set_client_id(s.clientId);
                    out->set_login(s.login);
                    out->set_connected(s.connected);
                    out->set_address(s.address);
                    out->set_protocol_version(s.protocol);
                    if (s.connected) out->set_connected_since_ms(now - s.connectedForMs);
                    out->set_expiry_seconds(s.expiryInterval);
                    for (const std::string& f : s.subscriptions) out->add_subscriptions(f);
                    out->set_queued(s.queued);
                    out->set_in_flight(s.inFlight);
                    out->set_messages_in(s.messagesIn);
                    out->set_messages_out(s.messagesOut);
                    out->set_bytes_in(s.bytesIn);
                    out->set_bytes_out(s.bytesOut);
                    out->set_last_activity_ms((int64_t)s.lastActivityMs);
                    out->set_connects(s.connects);
                }
                done(grpc::Status::OK);
            });
    }

    void kick(const v1::KickRequest& request, v1::KickReply* reply, Done done) {
        if (_s.admin == nullptr) return done(unavailable());
        if (request.client_id().empty() && request.login().empty()) {
            return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "kick a client_id or a login"));
        }
        std::shared_ptr<std::atomic<uint32_t>> closed(new std::atomic<uint32_t>(0));
        const v1::KickRequest asked = request;
        _s.admin->everyShard(
            [closed, asked](uint32_t, MqttBroker& broker) {
                if (!asked.login().empty()) {
                    MqttSpan login;
                    login.data = (const uint8_t*)asked.login().data();
                    login.length = (uint32_t)asked.login().size();
                    *closed += (uint32_t)broker.disconnectUser(login, MQ_REASON_ADMINISTRATIVE_ACTION);
                } else {
                    MqttSpan id;
                    id.data = (const uint8_t*)asked.client_id().data();
                    id.length = (uint32_t)asked.client_id().size();
                    *closed += (uint32_t)broker.disconnectClient(id, MQ_REASON_ADMINISTRATIVE_ACTION,
                                                                 asked.discard_session());
                }
            },
            [closed, reply, done]() {
                reply->set_closed(closed->load());
                done(grpc::Status::OK);
            });
    }

    // --- Retained messages: every shard holds them all, so one is asked ---

    void listRetained(const v1::ListRetainedRequest& request, v1::ListRetainedReply* reply, Done done) {
        if (_s.admin == nullptr) return done(unavailable());
        const v1::ListRetainedRequest asked = request;
        _s.admin->oneShard(0, [asked, reply, done](MqttBroker& broker) {
            struct Visit {
                std::vector<const MqttRetainedMessage*> found;
            } visit;
            const std::string filter = asked.filter().empty() ? "#" : asked.filter();
            MqttSpan span;
            span.data = (const uint8_t*)filter.data();
            span.length = (uint32_t)filter.size();
            broker.retained().visitMatching(span, mq_millis(), [](void* context, const MqttRetainedMessage& m, uint32_t, bool) {
                static_cast<Visit*>(context)->found.push_back(&m);
            }, &visit);
            std::sort(visit.found.begin(), visit.found.end(),
                      [](const MqttRetainedMessage* a, const MqttRetainedMessage* b) { return a->topic < b->topic; });
            const size_t limit = asked.page_size() ? std::min<size_t>(asked.page_size(), 1000) : 100;
            const mq_time_t now = mq_millis();
            const int64_t utc = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::system_clock::now().time_since_epoch()).count();
            for (const MqttRetainedMessage* m : visit.found) {
                if (!asked.page_token().empty() && m->topic <= asked.page_token()) continue;
                if ((size_t)reply->messages_size() == limit) {
                    reply->set_next_page_token(reply->messages(reply->messages_size() - 1).message().topic());
                    break;
                }
                v1::RetainedMessage* out = reply->add_messages();
                out->mutable_message()->set_topic(m->topic);
                if (asked.payloads()) out->mutable_message()->set_payload(std::string(m->payload.begin(), m->payload.end()));
                out->mutable_message()->set_qos(m->qos);
                out->mutable_message()->set_retain(true);
                propertiesTo(m->properties, *out->mutable_message()->mutable_properties());
                out->set_size((uint32_t)m->payload.size());
                out->set_stored_ms(utc - (int64_t)mq_elapsed(m->storedAt, now));
            }
            done(grpc::Status::OK);
        });
    }

    // Cleared the way any MQTT client clears one - an empty retained message -
    // so every shard, and wherever retained messages are kept, forgets it.
    void deleteRetained(const v1::DeleteRetainedRequest& request, v1::DeleteReply* reply, Done done) {
        if (_s.admin == nullptr || _s.messages == nullptr) return done(unavailable());
        if (request.filter().empty()) return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "a topic or filter is required"));
        // A CHUNK AT A TIME, the next once the last is gone from every shard.
        // Every matching topic was listed and an empty retained message queued
        // for each at once: a server held by the memory guard for its retained
        // messages - the moment an operator reaches for this - was killed for
        // the memory that took (600,000 topics, 400 MB). Now at most kChunk
        // are listed and on their way; the walk goes on from the slot it
        // stopped at, and takes only what was stored when it was asked.
        struct Job {
            AppAdmin* admin;
            AppHub* hub;
            std::string filter;
            v1::DeleteReply* reply;
            Done done;
            size_t from = 0;
            bool started = false;
            uint32_t storedUpTo = 0;
            uint64_t removed = 0;
            std::atomic<size_t> owed{0};
        };
        std::shared_ptr<Job> job(new Job{_s.admin, _s.messages, request.filter(), reply, std::move(done)});
        step(job);
    }

    static constexpr size_t kDeleteChunk = 4096;

    template <typename JobPtr>
    static void step(JobPtr job) {
        job->admin->oneShard(0, [job](MqttBroker& broker) {
            if (!job->started) {
                job->started = true;
                job->storedUpTo = broker.retained().sequence();
            }
            std::vector<std::string> topics;
            MqttSpan span;
            span.data = (const uint8_t*)job->filter.data();
            span.length = (uint32_t)job->filter.size();
            job->from = broker.retained().visitMatchingFrom(
                span, mq_millis(), job->from,
                [](void* context, const MqttRetainedMessage& m, uint32_t, bool) {
                    std::vector<std::string>& into = *static_cast<std::vector<std::string>*>(context);
                    if (into.size() >= kDeleteChunk) return false;     // this one starts the next chunk
                    into.push_back(m.topic);
                    return true;
                },
                &topics, 0, job->storedUpTo);
            job->removed += topics.size();
            if (topics.empty()) {
                job->reply->set_removed(job->removed);
                job->done(grpc::Status::OK);
                return;
            }
            const bool last = job->from == MqttRetainedStore::kDone;
            job->owed.store(topics.size());
            for (const std::string& topic : topics) {
                AppPublish clear;
                clear.topic = topic;
                clear.retain = true;
                clear.origin = "admin";
                // Answered once every shard has taken it: the next chunk is
                // walked after this one is gone everywhere.
                job->hub->publish(clear, [job, last](const AppPublishResult&) {
                    if (job->owed.fetch_sub(1) != 1) return;
                    if (!last) return step(job);
                    job->reply->set_removed(job->removed);
                    job->done(grpc::Status::OK);
                });
            }
        });
    }

    // --- Listeners, TLS, status ---

    void listeners(v1::Listeners* reply, Done done) {
        if (_s.server == nullptr) return done(unavailable());
        reply->set_max_connections(_s.server->maxConnections());
        reply->set_max_connections_ceiling(_s.server->maxConnectionsCeiling());
        reply->set_max_packet(_s.server->maxPacket());
        reply->set_queue((uint32_t)_s.server->maxQueued());
        reply->set_queue_bytes(_s.server->maxQueuedBytes());
        reply->set_queue_bytes_total(_s.server->maxQueuedBytesTotal());
        reply->set_connect_rate(_s.server->connectRate());
        reply->set_max_connecting(_s.server->maxConnecting());
        reply->set_connecting(_s.server->connectingNow());
        reply->set_connects_held(_s.server->connectsHeld());
        reply->set_listener_connections_ceiling(_s.server->listenerRoom());
        // Connected now, by listener: the shards' counts, refreshed ten times a second.
        const MqttBrokerStatus counts = _s.server->status().total;
        const size_t ownConnections = counts.connections - std::min(counts.connections, counts.pooledConnections);
        if (_s.server->port() != 0) {
            v1::ListenerInfo* plain = reply->add_listeners();
            plain->set_kind(v1::LISTENER_PLAIN);
            plain->set_address(_s.server->address());
            plain->set_port(_s.server->port());
            plain->set_connections(ownConnections - std::min(ownConnections, counts.secureConnections));
        }
        const ShardedTlsConfig tls = _s.server->servedTls();
        if (tls.enabled) {
            v1::ListenerInfo* secure = reply->add_listeners();
            secure->set_kind(v1::LISTENER_TLS);
            secure->set_address(tls.address);
            secure->set_port(_s.server->tlsPort());
            secure->set_connections(counts.secureConnections);
            certificateFacts(tls, *secure);
        }
        for (const ShardedNamedListenerInfo& named : _s.server->namedListeners()) {
            v1::ListenerInfo* one = reply->add_listeners();
            one->set_kind(v1::LISTENER_TLS);
            one->set_name(named.name);
            one->set_address(_s.server->address());
            one->set_port(named.port);
            one->set_connections(named.connections);
            one->set_max_connections(named.maxConnections);
            one->set_client_certificate_required(!named.tls.clientCaPem.empty() &&
                                                 !named.tls.clientCertificateOptional);
            certificateFacts(named.tls, *one);
        }
        done(grpc::Status::OK);
    }

    // The certificate a TLS listener serves: its subject, and when it expires.
    static void certificateFacts(const ShardedTlsConfig& tls, v1::ListenerInfo& out) {
#if MQTT_TLS_SOCKETS
        std::string pem = tls.certificatePem;
        if (pem.empty() && !tls.certificateFile.empty()) {
            std::ifstream in(tls.certificateFile, std::ios::binary);
            std::ostringstream text;
            text << in.rdbuf();
            pem = text.str();
        }
        MqttCertificateFacts facts;
        std::string error;
        if (!pem.empty() && mqttReadCertificate(pem.c_str(), facts, error)) {
            out.set_certificate_subject(facts.subject);
            out.set_certificate_expires_ms(facts.notAfterSeconds * 1000);
        }
#else
        (void)tls;
        (void)out;
#endif
    }

    void putTls(const v1::ServerTls& request, v1::Listeners* reply, Done done) {
        if (_s.server == nullptr) return done(unavailable());
        ShardedTlsConfig tls = _s.server->servedTls();
        tls.certificateFile.clear();
        tls.keyFile.clear();
        tls.certificatePem = request.certificate_pem();
        tls.keyPem = request.key_pem();
        tls.clientCaPem = request.client_ca_pem();
        tls.clientCertificateOptional = request.client_certificate_optional();
        std::string error;
        if (!_s.server->replaceTls(tls, error)) return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
        listeners(reply, done);
    }

    void putListeners(const v1::ListenersChange& request, v1::Listeners* reply, Done done) {
        if (_s.server == nullptr) return done(unavailable());
        ShardedBroker::ListenerChange change;
        if (request.has_port()) {
            if (request.port() > 65535) return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "port: 0 to 65535"));
            change.setPlain = true;
            change.plain = request.port() != 0;
            change.port = (uint16_t)request.port();
        }
        if (request.has_tls_port()) {
            if (request.tls_port() > 65535) {
                return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "tls_port: 0 to 65535"));
            }
            change.setTls = true;
            change.tls.enabled = request.tls_port() != 0;
            change.tls.port = (uint16_t)request.tls_port();
            if (request.has_tls()) {
                change.tls.certificatePem = request.tls().certificate_pem();
                change.tls.keyPem = request.tls().key_pem();
                change.tls.clientCaPem = request.tls().client_ca_pem();
                change.tls.clientCertificateOptional = request.tls().client_certificate_optional();
            }
        } else if (request.has_tls()) {
            return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "tls comes with tls_port (or use PutTls)"));
        }
        if (request.has_max_connections()) {
            if (request.max_connections() == 0) {
                return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "max_connections: at least 1"));
            }
            change.maxConnections = (size_t)request.max_connections();
        }
        if (request.has_max_packet()) {
            if (request.max_packet() < 64 || request.max_packet() > 268435455u) {
                return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "max_packet: 64 to 268435455 bytes"));
            }
            change.maxPacket = request.max_packet();
        }
        if (request.has_queue()) {
            if (request.queue() < 1 || request.queue() > 1000000) {
                return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "queue: 1 to 1000000 messages"));
            }
            change.setQueue = true;
            change.queue = request.queue();
        }
        if (request.has_queue_bytes()) {
            change.setQueueBytes = true;
            change.queueBytes = (size_t)request.queue_bytes();
        }
        if (request.has_queue_bytes_total()) {
            change.setQueueBytesTotal = true;
            change.queueBytesTotal = (size_t)request.queue_bytes_total();
        }
        if (request.has_connect_rate()) {
            change.setConnectRate = true;
            change.connectRate = request.connect_rate();
        }
        if (request.has_max_connecting()) {
            change.setMaxConnecting = true;
            change.maxConnecting = request.max_connecting();
        }
        if (request.has_extra()) {
            change.setNamed = true;
            for (const v1::ExtraListener& wire : request.extra().listeners()) {
                const std::string where = "listener " + wire.name() + ": ";
                if (wire.port() > 65535) {
                    return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, where + "port: 0 to 65535"));
                }
                if (wire.max_connections() == 0) {
                    return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, where + "max_connections: at least 1"));
                }
                if (wire.tls().certificate_pem().empty() != wire.tls().key_pem().empty()) {
                    return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                             where + "tls.certificate_pem and tls.key_pem go together"));
                }
                if (wire.client_certificate_required() && wire.tls().client_ca_pem().empty() &&
                    !wire.tls().certificate_pem().empty()) {
                    return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                             where + "client_certificate_required needs tls.client_ca_pem"));
                }
                ShardedNamedListener named;
                named.name = wire.name();
                named.port = (uint16_t)wire.port();
                named.maxConnections = (size_t)wire.max_connections();
                named.tls.certificatePem = wire.tls().certificate_pem();
                named.tls.keyPem = wire.tls().key_pem();
                named.tls.clientCaPem = wire.tls().client_ca_pem();
                // With a client CA: required, or asked for and checked when offered.
                named.tls.clientCertificateOptional = !wire.client_certificate_required();
                change.named.push_back(named);
            }
        }
        std::string error;
        if (!_s.server->changeListeners(change, error)) {
            const bool taken = error.find("in use") != std::string::npos ||
                               error.find("without a restart") != std::string::npos ||
                               error.find("kept for them at the start") != std::string::npos;
            return done(grpc::Status(taken ? grpc::StatusCode::FAILED_PRECONDITION : grpc::StatusCode::INVALID_ARGUMENT,
                                     error));
        }
        listeners(reply, done);
    }

    void backup(const v1::BackupRequest& request, v1::BackupReply* reply, Done done) {
        json::Value answer;
        grpc::Status status;
        if (!ask("{\"command\":\"backup\"}", answer, status)) return done(status);
        const std::string file = answer.str("file");
        reply->set_file(file);
        std::ifstream in(file, std::ios::binary);
        if (!in) return done(grpc::Status(grpc::StatusCode::INTERNAL, "the backup was made but cannot be read: " + file));
        std::stringstream bytes;
        bytes << in.rdbuf();
        reply->set_size(bytes.str().size());
        if (request.contents()) reply->set_contents(bytes.str());
        done(grpc::Status::OK);
    }

    void listLog(const v1::ListLogRequest& request, v1::ListLogReply* reply, Done done) {
        if (_s.diagnostics == nullptr) {
            return done(grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                                     "this server keeps no diagnostics log (docs/diagnostics.md)"));
        }
        DiagnosticsQuery q;
        q.clientId = request.client_id();
        q.login = request.login();
        for (const std::string& kind : request.kinds()) {
            // REST gives them comma-separated in one value.
            size_t from = 0;
            while (from <= kind.size()) {
                size_t comma = kind.find(',', from);
                if (comma == std::string::npos) comma = kind.size();
                if (comma > from) q.kinds.push_back(kind.substr(from, comma - from));
                from = comma + 1;
            }
        }
        q.sinceMs = request.since_ms();
        q.untilMs = request.until_ms();
        q.forward = request.has_after_id();
        q.afterId = (int64_t)request.after_id();
        if (!request.page_token().empty()) {
            char* end = nullptr;
            const long long token = std::strtoll(request.page_token().c_str(), &end, 10);
            if (end == nullptr || *end != '\0' || token <= 0) {
                return done(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "page_token is not one this call gave"));
            }
            // FOLLOWING (after_id), a page's token is its last entry, and the
            // next page is what comes after it. Read as "older than" - the
            // backward meaning - a pager that sent the same request back with
            // the token got the first page again, less one, and stopped.
            if (q.forward) {
                if ((int64_t)token > q.afterId) q.afterId = (int64_t)token;
            } else {
                q.beforeId = (int64_t)token;
            }
        }
        q.limit = request.page_size() == 0 ? 100 : std::min<uint32_t>(request.page_size(), 1000);
        std::vector<DiagnosticsEntry> entries;
        std::string error;
        if (!_s.diagnostics->query(q, entries, error)) return done(grpc::Status(grpc::StatusCode::INTERNAL, error));
        for (const DiagnosticsEntry& e : entries) {
            v1::LogEntry* out = reply->add_entries();
            out->set_id((uint64_t)e.id);
            out->set_time_ms(e.timeMs);
            out->set_kind(e.kind);
            out->set_client_id(e.clientId);
            out->set_login(e.login);
            out->set_address(e.address);
            if (e.reasonCode >= 0) out->set_reason_code((uint32_t)e.reasonCode);
            out->set_reason(e.reason);
            out->set_detail(e.detail);
        }
        if (!entries.empty() && entries.size() == q.limit) reply->set_next_page_token(std::to_string(entries.back().id));
        const DiagnosticsStatus log = _s.diagnostics->status();
        reply->set_dropped(log.dropped);
        reply->set_repeated(log.repeated);
        reply->set_over_rate(log.overRate);
        done(grpc::Status::OK);
    }

    void getEvents(v1::EventsSetting* reply, Done done) {
        if (!_s.clientEvents) return done(grpc::Status(grpc::StatusCode::UNAVAILABLE, "this server has no client events"));
        reply->set_enabled(_s.clientEvents());
        done(grpc::Status::OK);
    }

    void putEvents(const v1::EventsSetting& request, v1::EventsSetting* reply, Done done) {
        if (!_s.setClientEvents) return done(grpc::Status(grpc::StatusCode::UNAVAILABLE, "this server has no client events"));
        _s.setClientEvents(request.enabled());
        reply->set_enabled(_s.clientEvents());
        done(grpc::Status::OK);
    }

    void stats(v1::StatsReply* reply, Done done) {
        if (_s.server == nullptr) return done(unavailable());
        const ShardedBrokerStatus status = _s.server->status();
        reply->set_connections(status.total.connections);
        reply->set_sessions(status.total.sessions);
        reply->set_retained(status.total.retained / (status.shards ? status.shards : 1));
        reply->set_messages_in(status.total.published);
        reply->set_messages_out(status.total.delivered);
        reply->set_dropped(status.total.dropped);
        reply->set_dropped_queue_full(status.total.droppedQueueFull);
        reply->set_dropped_expired(status.total.droppedExpired);
        reply->set_dropped_too_large(status.total.droppedTooLarge);
        reply->set_bytes_in(status.total.publishedBytes);
        reply->set_bytes_out(status.total.deliveredBytes);
        reply->set_subscriptions_refused(status.total.subscriptionsRefused);
        reply->set_retained_refused(status.total.retainedRefused);
        reply->set_overloaded(_s.server->overloaded());
        reply->set_overload_refused(status.total.overloadRefused);
        reply->set_disk_written_bytes(server_os::processWrittenBytes());
        reply->set_state_files_written_bytes(server_os::stateFilesWritten());
        reply->set_resident_bytes(server_os::residentBytes());
        reply->set_memory_budget(_s.memoryBudget);
        unsigned long long used = 0, limit = 0;
        if (server_os::containerMemory(used, limit)) {
            reply->set_container_memory_used(used);
            reply->set_container_memory_limit(limit);
        }
        reply->set_refused_connects(status.total.refused);
        reply->set_shards((uint32_t)status.shards);
        reply->set_started_ms(_startedMs);
        reply->set_queued_messages(status.total.queuedMessages);
        reply->set_queued_bytes(status.total.queuedBytes);
        if (_s.authority) {
            const AuthorityStatus a = _s.authority->status();
            reply->set_authority_asked(a.asked);
            reply->set_authority_cached(a.cached);
            reply->set_authority_stale(a.stale);
            reply->set_authority_pending(a.pending);
            reply->set_authority_waiting(a.waiting);
            reply->set_authority_timeouts(a.timeouts);
            reply->set_authority_busy_answers(a.busyAnswers);
            reply->set_authority_withdrawn(a.withdrawn);
            reply->set_authority_expired_waiting(a.expiredWaiting);
            reply->set_authority_answer_p50_us(a.answerP50Us);
            reply->set_authority_answer_p99_us(a.answerP99Us);
        }
        if (_s.messages) {
            const AppHubStatus h = _s.messages->status();
            reply->set_groups_held_bytes(h.heldBytes);
            reply->set_groups_held_limit(h.heldBytesLimit);
            reply->set_groups_full_by_bytes(h.fullByBytes);
            reply->set_groups_on_disk(h.onDisk);
            reply->set_groups_disk_bytes(h.diskBytes);
            reply->set_groups_disk_limit(h.diskBytesLimit);
            reply->set_groups_dropped_oldest(h.droppedOldest);
        }
        reply->set_consume_opens_refused(consumeOpensRefused());
        reply->set_large_calls_refused(largeCalls().refused());
        done(grpc::Status::OK);
    }

private:
    static grpc::Status unavailable() {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "the server is not running");
    }
    const ApiServer::Services& _s;
    const int64_t _startedMs;     // the API starts with the server, once its shards run
};

// =============================================================================
// Authority.Serve: one application instance answering
// =============================================================================
//
// Writes go one at a time (gRPC's rule): a question asked while one is on its
// way waits in `queue`. A deque, so the one being written does not move.

class AuthorityReactor : public grpc::ServerBidiReactor<v1::AuthorityUp, v1::AuthorityDown>,
                         public AuthorityStream {
public:
    AuthorityReactor(Authority& authority, bool allowedIn) : _authority(authority) {
        if (!allowedIn) {
            // Refused: a status and nothing before it (trailers only), so a
            // refusal is never taken for an accept.
            _finished = true;
            Finish(refusedToken());
            return;
        }
        // ACCEPTED, SAID AT ONCE: the headers go now, not with the first
        // question - an authority that is asked nothing for a while sees it
        // is open (and its reconnect backoff resets).
        StartSendInitialMetadata();
        StartRead(&_up);
    }

    void ask(const AuthorityQuestion& question) override {
        v1::AuthorityDown* next = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            if (_ending) return;
            _queue.emplace_back();
            questionTo(question, *_queue.back().mutable_connect());
            if (_writing) return;
            _writing = true;
            next = &_queue.front();
        }
        StartWrite(next);
    }

    void withdraw(uint64_t id) override {
        v1::AuthorityDown* next = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            if (_ending) return;
            _queue.emplace_back();
            _queue.back().mutable_withdrawn()->set_id(id);
            if (_writing) return;
            _writing = true;
            next = &_queue.front();
        }
        StartWrite(next);
    }

    void OnReadDone(bool ok) override {
        if (!ok) {
            // The instance has gone, or closed its side: what it was asked is
            // asked of another, and the stream ends once its last write has.
            _authority.detach(this);
            end();
            return;
        }
        if (_up.has_open()) {
            _authority.attach(this, _up.open().max_in_flight());
        } else if (_up.has_decision()) {
            _authority.decided(this, decisionOf(_up.decision()));
        }
        StartRead(&_up);
    }

    void OnWriteDone(bool ok) override {
        // A write that failed means the instance has gone: what it was asked
        // goes to another, and what was still queued for it with it.
        if (!ok) _authority.detach(this);
        v1::AuthorityDown* next = nullptr;
        bool finish = false;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _queue.pop_front();
            if (!ok) _ending = true;
            if (!_ending && !_queue.empty()) {
                next = &_queue.front();
            } else {
                _writing = false;
                if (_ending && !_finished) {
                    _finished = true;
                    finish = true;
                }
            }
        }
        if (next) StartWrite(next);
        if (finish) Finish(grpc::Status::OK);
    }

    void OnDone() override {
        _authority.detach(this);
        delete this;
    }

private:
    void end() {
        bool finish = false;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _ending = true;
            if (!_writing && !_finished) {
                _finished = true;
                finish = true;
            }
        }
        if (finish) Finish(grpc::Status::OK);
    }

    Authority& _authority;
    v1::AuthorityUp _up;
    std::mutex _lock;
    std::deque<v1::AuthorityDown> _queue;
    bool _writing = false;
    bool _ending = false;
    bool _finished = false;
};

// =============================================================================
// THE CONSUME STREAMS' SENDERS
// =============================================================================
//
// A delivery is dealt on whichever thread has it - a shard's, or a managed
// connection's - and a stream with nothing being written used to decode and
// write it right there: the Sparkplug decode, the protobuf encode and the
// system call, on the thread every message of a connection goes through. One
// platform's storm (410 nodes, 4,100 messages a second, one stream) had that
// thread its busiest, a third of it the stream's work.
//
// Here it is handed to a sender of the stream's own - a few threads, the
// streams spread over them - which waits `api.batch-us` for what else comes,
// and starts the write; gRPC's threads carry on from there, a delivery after
// another, each but the last of what is queued without a flush of its own. So
// the thread that dealt it goes back to its connections, and the deliveries of
// a millisecond go out in one write rather than one each.

class StreamSenders {
public:
    struct Stream {
        virtual ~Stream() = default;
        virtual void send() = 0;
    };

    StreamSenders(size_t lanes, uint32_t gatherMicros) : _gather(gatherMicros) {
        for (size_t i = 0; i < (lanes ? lanes : 1); i++) {
            _lanes.emplace_back(new Lane());
            Lane* lane = _lanes.back().get();
            lane->thread = std::thread([this, lane] {
                server_os::nameThisThread("mb-api-send");
                run(*lane);
            });
        }
    }
    ~StreamSenders() { stop(); }

    // A stream's lane, for its life.
    size_t lane() { return _next.fetch_add(1, std::memory_order_relaxed) % _lanes.size(); }

    // `stream` has a delivery to start: its send() is called on its lane.
    // Once stopped, here and now.
    void post(Stream* stream, size_t lane) {
        Lane& l = *_lanes[lane % _lanes.size()];
        {
            std::lock_guard<std::mutex> hold(l.lock);
            if (!l.stopping) {
                l.ready.push_back(stream);
                if (l.ready.size() == 1) l.wake.notify_one();
                return;
            }
        }
        stream->send();
    }

    // After the gRPC server has ended: what was posted is sent first.
    void stop() {
        for (std::unique_ptr<Lane>& l : _lanes) {
            {
                std::lock_guard<std::mutex> hold(l->lock);
                l->stopping = true;
            }
            l->wake.notify_one();
        }
        for (std::unique_ptr<Lane>& l : _lanes) {
            if (l->thread.joinable()) l->thread.join();
        }
    }

private:
    struct Lane {
        std::mutex lock;
        std::condition_variable wake;
        std::vector<Stream*> ready;
        bool stopping = false;
        std::thread thread;
    };

    void run(Lane& lane) {
        std::vector<Stream*> batch;
        for (;;) {
            {
                std::unique_lock<std::mutex> hold(lane.lock);
                lane.wake.wait(hold, [&] { return lane.stopping || !lane.ready.empty(); });
                if (lane.ready.empty()) return;    // stopping, and nothing left
            }
            if (_gather > 0) std::this_thread::sleep_for(std::chrono::microseconds(_gather));
            {
                std::lock_guard<std::mutex> hold(lane.lock);
                batch.swap(lane.ready);
            }
            for (Stream* s : batch) s->send();
            batch.clear();
        }
    }

    const uint32_t _gather;
    std::vector<std::unique_ptr<Lane>> _lanes;
    std::atomic<size_t> _next{0};
};

// =============================================================================
// Messages.Consume: one member of a consumer group
// =============================================================================
//
// The first message up is the open. Deliveries come down as the hub deals
// them, in-flight bounded by max_in_flight; acks and retries go up. While the
// open is answered, deliveries wait behind the `opened` reply: it is first.

class ConsumeReactor : public grpc::ServerBidiReactor<v1::ConsumeUp, v1::ConsumeDown>,
                       public AppConsumer,
                       public StreamSenders::Stream {
public:
    ConsumeReactor(AppHub& hub, StreamSenders& senders, bool allowedIn,
                   const grpc::Status& refused = grpc::Status::OK)
        : _hub(hub), _senders(senders), _lane(senders.lane()) {
        if (!allowedIn || !refused.ok()) {
            _finished = true;
            Finish(!allowedIn ? refusedToken() : refused);
            return;
        }
        StartRead(&_up);
    }

    void deliver(uint64_t id, const AppMessage& message, bool replay, bool redelivered) override {
        {
            std::lock_guard<std::mutex> guard(_lock);
            if (_ending) return;
            _queue.push_back(newDown());
            deliveryTo(id, message, replay, redelivered, *_queue.back().down);
            // What a host on the connection knew of its aliases, for dress().
            if (_sparkplug && (message.sparkplugNames || message.sparkplugFlags != 0)) {
                _hosted[id] = std::make_pair(message.sparkplugNames, message.sparkplugFlags);
            }
            if (_writing || _holding || _posted) return;
            _posted = true;
        }
        _senders.post(this, _lane);
    }

    // On the stream's sender: the first of what is queued is written, and
    // OnWriteDone() the rest.
    void send() override {
        v1::ConsumeDown* next = nullptr;
        bool more = false;
        bool gone = false;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _posted = false;
            gone = _gone;
            if (!gone && !_writing && !_holding && !_ending && !_queue.empty()) {
                _writing = true;
                next = _queue.front().down;
                more = _queue.size() > 1;
            }
        }
        if (gone) {
            delete this;    // OnDone() came while this was posted, and left the deleting here
            return;
        }
        if (next == nullptr) return;
        dress(next);
        StartWrite(next, more ? grpc::WriteOptions().set_buffer_hint() : grpc::WriteOptions());
    }

    void OnReadDone(bool ok) override {
        if (!ok) {
            end(grpc::Status::OK);
            return;
        }
        grpc::Status failed = grpc::Status::OK;
        {
            // THE MEMBER IN USE: leave() - from OnWriteDone or OnDone, on
            // another thread - closes it under this same lock. An ack read as
            // the stream ended reached a member already closed and freed: a
            // client acknowledging and going at once, as one that reconnects
            // in a loop does, took the server down.
            std::lock_guard<std::mutex> inUse(_memberLock);
            AppHub::Member* member = nullptr;
            bool ending = false;
            {
                std::lock_guard<std::mutex> guard(_lock);
                member = _member;
                ending = _ending;
            }
            if (ending) return;            // it is going: nothing more is read
            if (!_opened) {
                failed = _up.has_open() ? open(_up.open())
                                        : grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                                       "the first message on a Consume stream is open");
            } else if (member != nullptr && _up.has_ack()) {
                _hub.ack(member, std::vector<uint64_t>(_up.ack().ids().begin(), _up.ack().ids().end()));
            } else if (member != nullptr && _up.has_retry()) {
                _hub.retry(member, std::vector<uint64_t>(_up.retry().ids().begin(), _up.retry().ids().end()),
                           _up.retry().after_ms());
            }
        }
        if (!failed.ok()) {
            end(failed);
            return;
        }
        StartRead(&_up);
    }

    void OnWriteDone(bool ok) override {
        v1::ConsumeDown* next = nullptr;
        bool finish = false;
        bool more = false;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _queue.pop_front();
            if (!ok) _ending = true;
            if (!_ending && !_queue.empty()) {
                next = _queue.front().down;
                more = _queue.size() > 1;
            } else {
                _writing = false;
                if (_ending && !_finished) {
                    _finished = true;
                    finish = true;
                }
            }
        }
        if (!ok) leave();
        if (next) {
            dress(next);
            // With more behind it, gRPC may hold this one for them: several
            // deliveries a frame and a system call, not one each. The last
            // of them goes without the hint, which sends what was held.
            StartWrite(next, more ? grpc::WriteOptions().set_buffer_hint() : grpc::WriteOptions());
        }
        if (finish) Finish(_status);
    }

    void OnDone() override {
        leave();
        {
            std::lock_guard<std::mutex> guard(_lock);
            _gone = true;
            if (_posted) return;      // its sender deletes it, in send()
        }
        delete this;
    }

private:
    // A Sparkplug message is decoded as it goes out (ConsumeOpen.sparkplug):
    // on this stream's own thread, not under the hub's lock.
    void dress(v1::ConsumeDown* down) {
        if (!_sparkplug || down == nullptr || !down->has_delivery()) return;
        v1::Delivery& d = *down->mutable_delivery();
        if (d.has_sparkplug() || !sparkplug_codec::isSparkplugTopic(d.topic())) return;
        std::pair<std::shared_ptr<const AppSparkplugNames>, uint8_t> hosted;
        {
            std::lock_guard<std::mutex> guard(_lock);
            auto at = _hosted.find(d.id());
            if (at != _hosted.end()) {
                hosted = std::move(at->second);
                _hosted.erase(at);
            }
        }
        v1::SparkplugMessage& sparkplug = *d.mutable_sparkplug();
        sparkplug_codec::decodeForStream(d.topic(), d.payload(), sparkplug,
                                         hosted.first && !hosted.first->empty() ? hosted.first.get() : nullptr);
        sparkplug.set_stale((hosted.second & AppMessage::kSparkplugStale) != 0);
        sparkplug.set_gap((hosted.second & AppMessage::kSparkplugGap) != 0);
    }

    // Under _memberLock (OnReadDone): the stream is ended by the caller on a failure.
    grpc::Status open(const v1::ConsumeOpen& wire) {
        _opened = true;
        _sparkplug = wire.sparkplug();
        AppConsumeOptions options;
        options.group = wire.group();
        subscriptionsOf(wire, options);
        options.connection = wire.connection();
        options.maxInFlight = wire.max_in_flight() ? wire.max_in_flight() : 1000;
        options.maxInFlightBytes = wire.max_in_flight_bytes();
        options.budget = wire.budget();
        options.budgetBytes = wire.budget_bytes();
        options.pick = wire.pick() == v1::PICK_ROUND_ROBIN ? AppPick::RoundRobin : AppPick::Publisher;
        options.events = wire.events();
        options.expirySeconds = wire.expiry_seconds() ? wire.expiry_seconds() : 86400;
        // Absent: keep - a group never holds its connection back unless asked to.
        options.onFull = !wire.has_on_full()                  ? AppOnFull::Keep
                         : wire.on_full() == v1::ON_FULL_DROP   ? AppOnFull::Drop
                         : wire.on_full() == v1::ON_FULL_REFUSE ? AppOnFull::Refuse
                                                                : AppOnFull::Keep;
        options.maxDiskBytes = wire.max_disk_bytes();
        options.excludeOrigins.assign(wire.exclude_origins().begin(), wire.exclude_origins().end());
        options.excludeFilters.assign(wire.exclude_filters().begin(), wire.exclude_filters().end());
        v1::ConsumeDown* opened = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _holding = true;
            _queue.push_back(newDown());
            opened = _queue.back().down;
        }
        std::string error;
        uint32_t members = 0;
        uint64_t queued = 0;
        AppHub::Member* member = _hub.open(options, this, error, &members, &queued);
        v1::ConsumeDown* next = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _member = member;
            _holding = false;
            if (member != nullptr) {
                opened->mutable_opened()->set_members(members);
                opened->mutable_opened()->set_queued(queued);
                _writing = true;
                next = _queue.front().down;
            }
        }
        if (member == nullptr) return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, error);
        dress(next);
        StartWrite(next);
        return grpc::Status::OK;
    }

    // The member leaves the group - what it held goes to the others - and the
    // stream ends once its last write has.
    void end(const grpc::Status& status) {
        leave();
        bool finish = false;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _ending = true;
            _status = status;
            if (!_writing && !_finished) {
                _finished = true;
                finish = true;
            }
        }
        if (finish) Finish(status);
    }

    void leave() {
        std::lock_guard<std::mutex> inUse(_memberLock);     // not while an ack uses it (OnReadDone)
        AppHub::Member* member = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            member = _member;
            _member = nullptr;
            _ending = true;
        }
        if (member) _hub.close(member);
    }

    AppHub& _hub;
    StreamSenders& _senders;
    const size_t _lane;
    bool _posted = false;     // on its sender's list (under _lock)
    bool _gone = false;       // OnDone() has been (under _lock)
    AppHub::Member* _member = nullptr;
    bool _opened = false;                // its open was read (OnReadDone's thread only)
    std::mutex _memberLock;              // held while _member is used, and while it is closed
    v1::ConsumeUp _up;
    std::mutex _lock;
    // A delivery, freed when it has been written.
    struct Down {
        std::unique_ptr<v1::ConsumeDown> owned;
        v1::ConsumeDown* down = nullptr;
    };
    static Down newDown() {
        Down d;
        d.owned.reset(new v1::ConsumeDown());
        d.down = d.owned.get();
        return d;
    }
    std::deque<Down> _queue;
    bool _writing = false;
    bool _holding = false;
    bool _ending = false;
    bool _finished = false;
    bool _sparkplug = false;
    std::map<uint64_t, std::pair<std::shared_ptr<const AppSparkplugNames>, uint8_t>> _hosted;   // by delivery id
    grpc::Status _status = grpc::Status::OK;
};

// Messages.PublishStream: each request answered as it is routed (in the order
// they are routed, which need not be the order they were sent).
class PublishStreamReactor : public grpc::ServerBidiReactor<v1::PublishRequest, v1::PublishReply> {
public:
    PublishStreamReactor(AppHub& hub, bool allowedIn, uint32_t deadlineMs) : _hub(hub), _deadlineMs(deadlineMs) {
        if (!allowedIn) {
            _finished = true;
            Finish(refusedToken());
            return;
        }
        StartRead(&_request);
    }

    void OnReadDone(bool ok) override {
        if (!ok) {
            std::lock_guard<std::mutex> guard(_lock);
            _readsDone = true;
            finishIfDone();
            return;
        }
        {
            std::lock_guard<std::mutex> guard(_lock);
            _outstanding++;
        }
        const uint64_t requestId = _request.request_id();
        std::string error;
        AppPublish message = publishOf(_request, &error);
        message.deadlineMs = _deadlineMs;
        if (!error.empty()) {
            AppPublishResult refused;
            refused.outcome = AppPublishOutcome::Refused;
            refused.reasonCode = MQ_REASON_PAYLOAD_FORMAT_INVALID;
            v1::PublishReply reply;
            resultTo(refused, requestId, reply);
            reply_(reply);
            StartRead(&_request);
            return;
        }
        _hub.publish(message, [this, requestId](const AppPublishResult& result) {
            v1::PublishReply reply;
            resultTo(result, requestId, reply);
            reply_(reply);
        });
        StartRead(&_request);
    }

    void OnWriteDone(bool) override {
        v1::PublishReply* next = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _queue.pop_front();
            if (!_queue.empty()) {
                next = &_queue.front();
            } else {
                _writing = false;
                finishIfDone();
            }
        }
        if (next) StartWrite(next);
    }

    void OnDone() override { delete this; }

private:
    void reply_(const v1::PublishReply& reply) {
        v1::PublishReply* next = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _outstanding--;
            _queue.push_back(reply);
            if (_writing || _finished) return;
            _writing = true;
            next = &_queue.front();
        }
        StartWrite(next);
    }

    // With the lock held.
    void finishIfDone() {
        if (_readsDone && _outstanding == 0 && !_writing && !_finished) {
            _finished = true;
            Finish(grpc::Status::OK);
        }
    }

    AppHub& _hub;
    uint32_t _deadlineMs;
    v1::PublishRequest _request;
    std::mutex _lock;
    std::deque<v1::PublishReply> _queue;
    size_t _outstanding = 0;
    bool _writing = false;
    bool _readsDone = false;
    bool _finished = false;
};

// =============================================================================
// System.Attach: an application instance's presence, and its Wills
// =============================================================================
//
// Open with the Wills; Close first for a clean end. A stream that ends any
// other way - the process killed, the socket gone - has its Wills published,
// in order, as a device's would be.

class AttachReactor : public grpc::ServerBidiReactor<v1::AttachUp, v1::AttachDown> {
public:
    AttachReactor(AppHub* hub, bool allowedIn) : _hub(hub) {
        if (!allowedIn) {
            _done = true;
            Finish(refusedToken());
            return;
        }
        StartRead(&_up);
    }

    void OnReadDone(bool ok) override {
        if (!ok) {
            // Gone without a Close: its Wills are owed.
            if (!_closed && _hub) {
                for (const AppPublish& will : _wills) _hub->publish(will, [](const AppPublishResult&) {});
            }
            finish(grpc::Status::OK);
            return;
        }
        if (_up.has_open() && !_opened) {
            _opened = true;
            for (const v1::Message& will : _up.open().wills()) {
                AppPublish one;
                one.topic = will.topic();
                one.payload = will.payload();
                one.qos = (uint8_t)will.qos();
                one.retain = will.retain();
                one.properties = propertiesOf(will.properties());
                one.origin = _up.open().instance();
                _wills.push_back(one);
            }
            _reply.set_opened(true);
            _writing = true;
            StartWrite(&_reply);
        } else if (_up.has_close()) {
            _closed = true;
        }
        StartRead(&_up);
    }

    void OnWriteDone(bool) override {
        std::lock_guard<std::mutex> guard(_lock);
        _writing = false;
        if (_ending && !_done) {
            _done = true;
            Finish(_status);
        }
    }

    void OnDone() override { delete this; }

private:
    void finish(const grpc::Status& status) {
        std::lock_guard<std::mutex> guard(_lock);
        _ending = true;
        _status = status;
        if (!_writing && !_done) {
            _done = true;
            Finish(status);
        }
    }

    AppHub* _hub;
    v1::AttachUp _up;
    v1::AttachDown _reply;
    std::vector<AppPublish> _wills;
    std::mutex _lock;
    bool _opened = false, _closed = false, _writing = false, _ending = false, _done = false;
    grpc::Status _status = grpc::Status::OK;
};

// Connections.Watch and Sparkplug.WatchEdgeNodes: every change of state, as it
// happens. A server stream: it ends when the caller cancels it. `watch` starts
// the watcher with what to call on each change (on the manager's thread),
// `unwatch` ends it, `to` puts one change on the wire.
//
// THE NEWEST STATE OF EACH, NOT EVERY CHANGE: a caller that reads slower than
// things change - a gateway's core on a CPU it shares - had every change
// queued for it, without limit. A change for one (`keyOf`) still waiting to
// be written now takes the place of the one before it, so what waits is at
// most one each.
template <typename Wire, typename Info>
class WatchReactor : public grpc::ServerWriteReactor<Wire> {
public:
    WatchReactor(std::function<uint64_t(std::function<void(const Info&)>)> watch, std::function<void(uint64_t)> unwatch,
                 void (*to)(const Info&, Wire&), const grpc::Status& refused,
                 std::string (*keyOf)(const Info&) = nullptr)
        : _unwatch(std::move(unwatch)), _to(to) {
        if (!refused.ok()) {
            _finished = true;
            this->Finish(refused);
            return;
        }
        _watcher = watch([this, keyOf](const Info& info) {
            Wire* next = nullptr;
            {
                std::lock_guard<std::mutex> guard(_lock);
                if (_ending) return;
                const std::string key = keyOf ? keyOf(info) : std::string();
                if (keyOf) {
                    // Not the one being written (the front, while writing): that is the gRPC layer's.
                    for (size_t i = _writing ? 1 : 0; i < _queue.size(); i++) {
                        if (_keys[i] != key) continue;
                        _queue[i].Clear();
                        _to(info, _queue[i]);
                        return;
                    }
                }
                _queue.emplace_back();
                _keys.push_back(key);
                _to(info, _queue.back());
                if (_writing) return;
                _writing = true;
                next = &_queue.front();
            }
            this->StartWrite(next);
        });
    }

    void OnWriteDone(bool ok) override {
        Wire* next = nullptr;
        {
            std::lock_guard<std::mutex> guard(_lock);
            _queue.pop_front();
            _keys.pop_front();
            if (ok && !_ending && !_queue.empty()) {
                next = &_queue.front();
            } else {
                _writing = false;
            }
        }
        if (next) this->StartWrite(next);
    }

    void OnCancel() override {
        if (_watcher) _unwatch(_watcher);
        std::lock_guard<std::mutex> guard(_lock);
        _ending = true;
        if (!_finished) {
            _finished = true;
            this->Finish(grpc::Status::OK);
        }
    }

    void OnDone() override {
        if (_watcher) _unwatch(_watcher);
        delete this;
    }

private:
    std::function<void(uint64_t)> _unwatch;
    void (*_to)(const Info&, Wire&);
    uint64_t _watcher = 0;
    std::mutex _lock;
    std::deque<Wire> _queue;
    std::deque<std::string> _keys;     // each queued one's keyOf
    bool _writing = false, _ending = false, _finished = false;
};

std::string connectionKey(const AppConnectionInfo& info) { return info.spec.id; }
std::string edgeNodeKey(const AppSparkplugEdgeNodeInfo& info) { return info.spec.id; }

// =============================================================================
// THE SERVICES
// =============================================================================

class SystemService final : public v1::System::CallbackService {
public:
    SystemService(const ApiServerConfig& config, bool authority, AppHub* messages, bool connections, bool admin,
                  bool aware = false, bool kafka = false, bool kafkaLinks = false)
        : _config(config), _authority(authority), _hub(messages), _messages(messages != nullptr),
          _connections(connections), _admin(admin), _aware(aware), _kafka(kafka), _kafkaLinks(kafkaLinks) {}

    grpc::ServerBidiReactor<v1::AttachUp, v1::AttachDown>* Attach(grpc::CallbackServerContext* context) override {
        return new AttachReactor(_hub, allowed(context, _config.token));
    }

    grpc::ServerUnaryReactor* Hello(grpc::CallbackServerContext* context, const v1::HelloRequest*,
                                    v1::HelloReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        reply->set_api_version(kApiVersion);
        reply->set_server_version(_config.serverVersion);
        reply->set_server_id(_config.serverId);
        reply->set_pid((uint32_t)server_os::processId());
        reply->set_started_ms(thisRun().startedMs);
        reply->set_run_id(thisRun().id);
        if (_authority) reply->add_features("authority");
        if (_messages) reply->add_features("messages");
        if (_connections) reply->add_features("connections");
        if (_connections) reply->add_features("connections.subscriptions");
        // ConnectionSpec.kafka: Kafka as a connection's link.
        if (_kafkaLinks) reply->add_features("connections.kafka");
        if (_admin) reply->add_features("admin");
        if (_admin) reply->add_features("admin.listeners");
        if (_admin) reply->add_features("admin.listeners.extra");
        if (_messages) reply->add_features("events.handshake");
        reply->add_features("sparkplug.codec");
        if (_connections) reply->add_features("sparkplug.host");
        if (_connections) reply->add_features("sparkplug.edge");
        // Its edge node takes Template definitions, arrays and DataSets; ListNodes reports every value.
        if (_connections) reply->add_features("sparkplug.structures");
        // The edge node: a Quality per value; is_transient with it; properties in its births; devices changed in the session (PutDevice,
        // DeleteDevice, PutEdgeNode without a new session); what it keeps limited by bytes and age; history sent
        // at a set rate; history_first; WatchEdgeNodes. The host: ListNodes gives each birth's properties and Quality.
        if (_connections) {
            for (const char* f : {"sparkplug.edge.quality", "sparkplug.edge.transient",
                                  "sparkplug.edge.properties", "sparkplug.edge.devices",
                                  "sparkplug.edge.history-limits", "sparkplug.edge.history-rate",
                                  "sparkplug.edge.history-first", "sparkplug.edge.watch", "sparkplug.host.properties"}) {
                reply->add_features(f);
            }
        }
        if (_aware) reply->add_features("sparkplug.aware");
        if (_kafka) reply->add_features("kafka");           // Kafka.*, live
        if (_admin) reply->add_features("admin.backup");
        if (_admin) reply->add_features("events.live");    // Admin.PutEvents
        if (_admin) reply->add_features("admin.log");      // Admin.ListLog
        if (_messages) reply->add_features("messages.exclude-filters");   // ConsumeOpen.exclude_filters
        if (_admin) reply->add_features("stats.dropped-by-cause");        // StatsReply.dropped_*
        if (_admin) reply->add_features("stats.bytes");                   // StatsReply.bytes_in, bytes_out
        if (_messages) reply->add_features("groups.oldest");              // GroupInfo.oldest_ms
        if (_messages) reply->add_features("groups.keep");                // ON_FULL_KEEP, max_disk_bytes, GroupInfo.queued_on_disk, ...
        if (_connections) reply->add_features("connections.reading-held");   // ConnectionInfo.reading_held, ...
        if (_kafka) reply->add_features("kafka.wait-when-full");          // KafkaKafkaToMqtt.wait_when_full
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

private:
    const ApiServerConfig& _config;
    bool _authority;
    AppHub* _hub;
    bool _messages;
    bool _connections;
    bool _admin;
    bool _aware;
    bool _kafka;
    bool _kafkaLinks;
};


class AdminService final : public v1::Admin::CallbackService {
public:
    AdminService(const ApiServerConfig& config, AdminCore& core) : _config(config), _core(core) {}

#define MODBEE_ADMIN_CALL(Name, Request, Reply, call)                                                     \
    grpc::ServerUnaryReactor* Name(grpc::CallbackServerContext* context, const Request* request,          \
                                   Reply* reply) override {                                               \
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();                                    \
        if (!allowed(context, _config.token)) {                                                           \
            reactor->Finish(refusedToken());                                                              \
            return reactor;                                                                               \
        }                                                                                                 \
        (void)request;                                                                                    \
        call;                                                                                             \
        return reactor;                                                                                   \
    }
#define MODBEE_FINISH [reactor](const grpc::Status& status) { reactor->Finish(status); }

    MODBEE_ADMIN_CALL(ListLogins, v1::ListRequest, v1::ListLoginsReply, _core.listLogins(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(GetLogin, v1::NameRef, v1::Login, _core.getLogin(request->name(), reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(PutLogin, v1::PutLoginRequest, v1::PutLoginReply, _core.putLogin(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(DeleteLogin, v1::NameRef, v1::DeleteReply, _core.deleteLogin(request->name(), reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(ResetLogin, v1::NameRef, v1::PutLoginReply, _core.resetLogin(request->name(), reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(ListKeys, v1::ListRequest, v1::ListKeysReply, _core.listKeys(reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(PutKey, v1::SiteKey, v1::PutKeyReply, _core.putKey(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(DeleteKey, v1::NameRef, v1::DeleteReply, _core.deleteKey(request->name(), reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(ListSessions, v1::ListSessionsRequest, v1::ListSessionsReply, _core.listSessions(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(Kick, v1::KickRequest, v1::KickReply, _core.kick(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(ListRetained, v1::ListRetainedRequest, v1::ListRetainedReply, _core.listRetained(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(DeleteRetained, v1::DeleteRetainedRequest, v1::DeleteReply, _core.deleteRetained(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(GetListeners, v1::Empty, v1::Listeners, _core.listeners(reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(PutTls, v1::ServerTls, v1::Listeners, _core.putTls(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(PutListeners, v1::ListenersChange, v1::Listeners,
                      _core.putListeners(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(GetSettings, v1::Empty, v1::Settings, _core.getSettings(reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(CheckSettings, v1::SettingsChange, v1::SettingsResult,
                      _core.changeSettings("config.check", *request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(SetSettings, v1::SettingsChange, v1::SettingsResult,
                      _core.changeSettings("config.set", *request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(ApplySettings, v1::SettingsChange, v1::SettingsResult,
                      _core.changeSettings("config.apply", *request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(ResetSettings, v1::SettingsChange, v1::SettingsResult,
                      _core.changeSettings("config.reset", *request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(Stats, v1::Empty, v1::StatsReply, _core.stats(reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(Backup, v1::BackupRequest, v1::BackupReply, _core.backup(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(GetEvents, v1::Empty, v1::EventsSetting, _core.getEvents(reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(ListLog, v1::ListLogRequest, v1::ListLogReply, _core.listLog(*request, reply, MODBEE_FINISH))
    MODBEE_ADMIN_CALL(PutEvents, v1::EventsSetting, v1::EventsSetting, _core.putEvents(*request, reply, MODBEE_FINISH))

#undef MODBEE_FINISH
#undef MODBEE_ADMIN_CALL

private:
    const ApiServerConfig& _config;
    AdminCore& _core;
};

// =============================================================================
// Kafka: the clusters and mappings, live (server/kafka/KafkaControl.h)
// =============================================================================

namespace {

std::string joined(const google::protobuf::RepeatedPtrField<std::string>& items, const char* by) {
    std::string out;
    for (const std::string& item : items) out += (out.empty() ? "" : by) + item;
    return out;
}

// A choice the file spells as a word: checked here, because the config
// struct holds the meaning and not the word. The file's own message.
bool choice(const std::string& given, const char* field, std::initializer_list<const char*> allowed,
            std::string& out, std::string& error) {
    if (given.empty()) {
        out = *allowed.begin();
        return true;
    }
    std::string list;
    for (const char* a : allowed) {
        if (given == a) {
            out = given;
            return true;
        }
        list += (list.empty() ? "" : ", ") + std::string(a);
    }
    error = std::string(field) + ": expected one of " + list + ", not \"" + given + "\"";
    return false;
}

KafkaClusterConfig clusterFrom(const v1::KafkaCluster& c) {
    KafkaClusterConfig out;
    out.id = c.id();
    out.bootstrapServers = joined(c.bootstrap_servers(), ",");
    out.tls = c.has_tls();
    out.caFile = c.tls().ca();
    out.certificateFile = c.tls().cert();
    out.keyFile = c.tls().key();
    out.verifyHostname = !c.tls().has_verify_hostname() || c.tls().verify_hostname();
    out.mechanism = c.authentication().mechanism().empty() ? "none" : c.authentication().mechanism();
    out.username = c.authentication().username();
    out.password = c.authentication().password();
    out.passwordFile = c.authentication().password_file();
    for (const auto& p : c.properties()) out.properties.push_back(std::make_pair(p.first, p.second));
    std::sort(out.properties.begin(), out.properties.end());
    return out;
}

void clusterTo(const KafkaClusterConfig& c, v1::KafkaCluster& out) {
    out.set_id(c.id);
    size_t start = 0;
    while (start <= c.bootstrapServers.size()) {
        const size_t end = c.bootstrapServers.find(',', start);
        const std::string one = c.bootstrapServers.substr(start, end == std::string::npos ? std::string::npos
                                                                                          : end - start);
        if (!one.empty()) out.add_bootstrap_servers(one);
        if (end == std::string::npos) break;
        start = end + 1;
    }
    if (c.tls) {
        v1::KafkaClusterTls* tls = out.mutable_tls();
        tls->set_ca(c.caFile);
        tls->set_cert(c.certificateFile);
        tls->set_key(c.keyFile);
        tls->set_verify_hostname(c.verifyHostname);
    }
    if (c.mechanism != "none" || !c.username.empty()) {
        v1::KafkaClusterAuthentication* auth = out.mutable_authentication();
        auth->set_mechanism(c.mechanism);
        auth->set_username(c.username);
        auth->set_password_file(c.passwordFile);
        auth->set_password_set(!c.password.empty() || !c.passwordFile.empty());   // never the password itself
    }
    // A secret setting's value is never given back: empty, and a Put with it empty keeps it.
    for (const auto& p : c.properties) (*out.mutable_properties())[p.first] = kafkaSecretSetting(p.first) ? "" : p.second;
}

bool toKafkaFrom(const std::string& id, const v1::KafkaMqttToKafka& m, MqttToKafkaConfig& out, std::string& error) {
    out.id = id;
    out.cluster = m.cluster();
    out.filters.assign(m.mqtt_topic_filters().begin(), m.mqtt_topic_filters().end());
    out.kafkaTopic = m.kafka_topic();
    std::string word;
    if (!choice(m.kafka_acks(), "kafka_acks", {"all", "one", "zero"}, word, error)) return false;
    out.acks = word == "zero" ? 0 : word == "one" ? 1 : -1;
    if (m.has_max_record_bytes()) out.maxRecordBytes = (size_t)m.max_record_bytes();
    const std::string& key = m.key();
    if (key.empty() || key == "topic") out.key = KafkaKeyMode::Topic;
    else if (key == "clientid") out.key = KafkaKeyMode::ClientId;
    else if (key == "none") out.key = KafkaKeyMode::None;
    else {
        out.key = KafkaKeyMode::Template;   // the loader checks it is one
        out.keyTemplate = key;
    }
    if (!choice(m.headers(), "headers", {"none", "all"}, word, error)) return false;
    out.allHeaders = word == "all";
    if (out.allHeaders && m.header_list_size() > 0) {
        error = "headers: all, or a header_list - not both";
        return false;
    }
    for (const v1::KafkaHeader& h : m.header_list()) {
        KafkaHeaderSpec spec;
        if (!h.placeholder().empty()) {
            spec.name = h.placeholder();
        } else {
            spec.name = h.name();
            spec.value = h.value();
            spec.fixed = true;
        }
        out.headers.push_back(spec);
    }
    if (!choice(m.partition_strategy(), "partition_strategy", {"key-based", "uniform"}, word, error)) return false;
    out.uniform = word == "uniform";
    if (!choice(m.acknowledge(), "acknowledge", {"kafka", "routed"}, word, error)) return false;
    out.acknowledgeOnKafka = word == "kafka";
    return true;
}

void toKafkaTo(const MqttToKafkaConfig& m, v1::KafkaMapping& out) {
    out.set_id(m.id);
    v1::KafkaMqttToKafka* to = out.mutable_mqtt_to_kafka();
    to->set_cluster(m.cluster);
    for (const std::string& f : m.filters) to->add_mqtt_topic_filters(f);
    to->set_kafka_topic(m.kafkaTopic);
    to->set_kafka_acks(m.acks == 0 ? "zero" : m.acks == 1 ? "one" : "all");
    to->set_max_record_bytes(m.maxRecordBytes);
    switch (m.key) {
    case KafkaKeyMode::Topic: to->set_key("topic"); break;
    case KafkaKeyMode::ClientId: to->set_key("clientid"); break;
    case KafkaKeyMode::None: to->set_key("none"); break;
    case KafkaKeyMode::Template: to->set_key(m.keyTemplate); break;
    }
    to->set_headers(m.allHeaders ? "all" : "none");
    for (const KafkaHeaderSpec& h : m.headers) {
        v1::KafkaHeader* header = to->add_header_list();
        if (h.fixed) {
            header->set_name(h.name);
            header->set_value(h.value);
        } else {
            header->set_placeholder(h.name);
        }
    }
    to->set_partition_strategy(m.uniform ? "uniform" : "key-based");
    to->set_acknowledge(m.acknowledgeOnKafka ? "kafka" : "routed");
}

bool fromKafkaFrom(const std::string& id, const v1::KafkaKafkaToMqtt& m, KafkaToMqttConfig& out, std::string& error) {
    out.id = id;
    out.cluster = m.cluster();
    out.kafkaTopics.assign(m.kafka_topics().begin(), m.kafka_topics().end());
    out.kafkaTopicPattern = m.kafka_topic_pattern();
    out.mqttTopics.assign(m.mqtt_topic().begin(), m.mqtt_topic().end());
    if (out.mqttTopics.empty()) out.mqttTopics.assign(1, "${KAFKA_TOPIC}");
    out.fromHeaders = m.from_headers();
    if (m.has_qos()) {
        if (m.qos() > 2) {
            error = "qos: 0, 1 or 2";
            return false;
        }
        out.qos = (uint8_t)m.qos();
    }
    out.retain = m.retain();
    out.group = m.consumer_group();
    out.waitWhenFull = m.wait_when_full();
    const v1::KafkaMqttProperties& p = m.properties();
    out.contentType = p.content_type();
    out.responseTopic = p.response_topic();
    if (p.has_payload_format_indicator()) {
        if (p.payload_format_indicator() > 1) {
            error = "properties.payload_format_indicator: 0 or 1";
            return false;
        }
        out.hasPayloadFormat = true;
        out.payloadFormat = (uint8_t)p.payload_format_indicator();
    }
    if (p.has_message_expiry_interval()) {
        out.hasMessageExpiry = true;
        out.messageExpiry = p.message_expiry_interval();
    }
    for (const v1::KafkaUserProperty& u : p.user_properties()) {
        out.userProperties.push_back(std::make_pair(u.name(), u.value()));
    }
    return true;
}

void fromKafkaTo(const KafkaToMqttConfig& m, v1::KafkaMapping& out) {
    out.set_id(m.id);
    v1::KafkaKafkaToMqtt* from = out.mutable_kafka_to_mqtt();
    from->set_cluster(m.cluster);
    for (const std::string& t : m.kafkaTopics) from->add_kafka_topics(t);
    from->set_kafka_topic_pattern(m.kafkaTopicPattern);
    for (const std::string& t : m.mqttTopics) from->add_mqtt_topic(t);
    from->set_from_headers(m.fromHeaders);
    from->set_qos(m.qos);
    from->set_retain(m.retain);
    from->set_consumer_group(m.group);
    from->set_wait_when_full(m.waitWhenFull);
    v1::KafkaMqttProperties* p = from->mutable_properties();
    p->set_content_type(m.contentType);
    p->set_response_topic(m.responseTopic);
    if (m.hasPayloadFormat) p->set_payload_format_indicator(m.payloadFormat);
    if (m.hasMessageExpiry) p->set_message_expiry_interval(m.messageExpiry);
    for (const auto& u : m.userProperties) {
        v1::KafkaUserProperty* property = p->add_user_properties();
        property->set_name(u.first);
        property->set_value(u.second);
    }
}

grpc::Status statusOf(KafkaControl::Result result, const std::string& error) {
    switch (result) {
    case KafkaControl::Result::Ok: return grpc::Status::OK;
    case KafkaControl::Result::NotFound: return grpc::Status(grpc::StatusCode::NOT_FOUND, error);
    case KafkaControl::Result::Invalid: return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error);
    case KafkaControl::Result::InUse:
    case KafkaControl::Result::Unavailable:
    case KafkaControl::Result::Failed: return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, error);
    }
    return grpc::Status(grpc::StatusCode::INTERNAL, error);
}

} // namespace

// Each call, for the gRPC service and the REST surface alike.
namespace kafka_calls {

grpc::Status putCluster(KafkaControl& kafka, const v1::KafkaCluster& request, v1::KafkaCluster& reply) {
    std::string error;
    KafkaClusterConfig stored;
    const KafkaControl::Result result = kafka.putCluster(clusterFrom(request), &stored, error);
    if (result == KafkaControl::Result::Ok) clusterTo(stored, reply);
    return statusOf(result, error);
}

grpc::Status getCluster(KafkaControl& kafka, const std::string& id, v1::KafkaCluster& reply) {
    const ServerConfig section = kafka.section();
    const KafkaClusterConfig* cluster = section.cluster(id);
    if (cluster == nullptr) return grpc::Status(grpc::StatusCode::NOT_FOUND, "no Kafka cluster \"" + id + "\"");
    clusterTo(*cluster, reply);
    return grpc::Status::OK;
}

grpc::Status listClusters(KafkaControl& kafka, v1::KafkaClusterList& reply) {
    for (const KafkaClusterConfig& c : kafka.section().clusters) clusterTo(c, *reply.add_clusters());
    return grpc::Status::OK;
}

grpc::Status deleteCluster(KafkaControl& kafka, const std::string& id) {
    std::string error;
    return statusOf(kafka.deleteCluster(id, error), error);
}

grpc::Status putMapping(KafkaControl& kafka, const v1::KafkaMapping& request, v1::KafkaMapping& reply) {
    std::string error;
    KafkaControl::Result result = KafkaControl::Result::Invalid;
    if (request.has_mqtt_to_kafka()) {
        MqttToKafkaConfig mapping, stored;
        if (!toKafkaFrom(request.id(), request.mqtt_to_kafka(), mapping, error)) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error);
        }
        result = kafka.putToKafka(mapping, &stored, error);
        if (result == KafkaControl::Result::Ok) toKafkaTo(stored, reply);
    } else if (request.has_kafka_to_mqtt()) {
        KafkaToMqttConfig mapping, stored;
        if (!fromKafkaFrom(request.id(), request.kafka_to_mqtt(), mapping, error)) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error);
        }
        result = kafka.putFromKafka(mapping, &stored, error);
        if (result == KafkaControl::Result::Ok) fromKafkaTo(stored, reply);
    } else {
        error = "a mapping is mqtt_to_kafka or kafka_to_mqtt";
    }
    return statusOf(result, error);
}

grpc::Status getMapping(KafkaControl& kafka, const std::string& id, v1::KafkaMapping& reply) {
    const ServerConfig section = kafka.section();
    for (const MqttToKafkaConfig& m : section.toKafka) {
        if (m.id != id) continue;
        toKafkaTo(m, reply);
        return grpc::Status::OK;
    }
    for (const KafkaToMqttConfig& m : section.fromKafka) {
        if (m.id != id) continue;
        fromKafkaTo(m, reply);
        return grpc::Status::OK;
    }
    return grpc::Status(grpc::StatusCode::NOT_FOUND, "no Kafka mapping \"" + id + "\"");
}

grpc::Status listMappings(KafkaControl& kafka, v1::KafkaMappingList& reply) {
    const ServerConfig section = kafka.section();
    for (const MqttToKafkaConfig& m : section.toKafka) toKafkaTo(m, *reply.add_mappings());
    for (const KafkaToMqttConfig& m : section.fromKafka) fromKafkaTo(m, *reply.add_mappings());
    return grpc::Status::OK;
}

grpc::Status deleteMapping(KafkaControl& kafka, const std::string& id) {
    std::string error;
    return statusOf(kafka.deleteMapping(id, error), error);
}

grpc::Status status(KafkaControl& kafka, v1::KafkaStatus& reply) {
    const KafkaPipeStatus status = kafka.status();
    reply.set_reachable(status.kafkaReachable);
    reply.set_held_acknowledgements(status.heldAcknowledgements);
    reply.set_verdict(status.verdict);
    std::string health;
    renderKafkaHealth(status, health);
    reply.set_health_json(health);
    for (const KafkaPipeStatus::Mapping& m : status.mappings) {
        v1::KafkaMappingStatus* out = reply.add_mappings();
        out->set_id(m.id);
        out->set_to_kafka(m.toKafka);
        out->set_send(m.send);
        out->set_success(m.success);
        out->set_failed(m.failed);
        out->set_failed_queue_full(m.queueFull);
        out->set_last_failure(m.lastFailure);
        out->set_last_failure_ms(m.lastFailureAt);
        out->set_too_large(m.tooLarge);
        out->set_latency_micros(m.latencyMicros);
        out->set_polled(m.polled);
        out->set_published(m.published);
        out->set_invalid(m.invalid);
        out->set_refused(m.refused);
        out->set_lag(m.toKafka ? 0 : m.lag);
        out->set_waits(m.waits);
        out->set_waiting(m.waiting);
    }
    return grpc::Status::OK;
}

const grpc::Status kNoKafka(grpc::StatusCode::FAILED_PRECONDITION, "this server has no Kafka (built without librdkafka)");

} // namespace kafka_calls

class KafkaService final : public v1::Kafka::CallbackService {
public:
    KafkaService(const ApiServerConfig& config, KafkaControl* kafka) : _config(config), _kafka(kafka) {}

#define MODBEE_KAFKA_CALL(Name, Request, Reply, call)                                                     \
    grpc::ServerUnaryReactor* Name(grpc::CallbackServerContext* context, const Request* request,          \
                                   Reply* reply) override {                                               \
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();                                    \
        (void)request;                                                                                    \
        (void)reply;                                                                                      \
        if (!allowed(context, _config.token)) reactor->Finish(refusedToken());                            \
        else if (_kafka == nullptr || !_kafka->available()) reactor->Finish(kafka_calls::kNoKafka);       \
        else reactor->Finish(call);                                                                       \
        return reactor;                                                                                   \
    }
    MODBEE_KAFKA_CALL(PutCluster, v1::KafkaCluster, v1::KafkaCluster, kafka_calls::putCluster(*_kafka, *request, *reply))
    MODBEE_KAFKA_CALL(GetCluster, v1::KafkaRef, v1::KafkaCluster, kafka_calls::getCluster(*_kafka, request->id(), *reply))
    MODBEE_KAFKA_CALL(ListClusters, v1::Empty, v1::KafkaClusterList, kafka_calls::listClusters(*_kafka, *reply))
    MODBEE_KAFKA_CALL(DeleteCluster, v1::KafkaRef, v1::Empty, kafka_calls::deleteCluster(*_kafka, request->id()))
    MODBEE_KAFKA_CALL(PutMapping, v1::KafkaMapping, v1::KafkaMapping, kafka_calls::putMapping(*_kafka, *request, *reply))
    MODBEE_KAFKA_CALL(GetMapping, v1::KafkaRef, v1::KafkaMapping, kafka_calls::getMapping(*_kafka, request->id(), *reply))
    MODBEE_KAFKA_CALL(ListMappings, v1::Empty, v1::KafkaMappingList, kafka_calls::listMappings(*_kafka, *reply))
    MODBEE_KAFKA_CALL(DeleteMapping, v1::KafkaRef, v1::Empty, kafka_calls::deleteMapping(*_kafka, request->id()))
    MODBEE_KAFKA_CALL(Status, v1::Empty, v1::KafkaStatus, kafka_calls::status(*_kafka, *reply))
#undef MODBEE_KAFKA_CALL

private:
    const ApiServerConfig& _config;
    KafkaControl* _kafka;
};

class ConnectionsService final : public v1::Connections::CallbackService {
public:
    ConnectionsService(const ApiServerConfig& config, AppConnections& connections)
        : _config(config), _connections(connections) {}

    grpc::ServerUnaryReactor* Put(grpc::CallbackServerContext* context, const v1::ConnectionSpec* spec,
                                  v1::ConnectionInfo* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        AppConnectionInfo info;
        std::string error;
        if (!_connections.put(specOf(*spec), &info, error)) {
            reactor->Finish(putRefused(_connections, *spec, error));
            return reactor;
        }
        infoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* Get(grpc::CallbackServerContext* context, const v1::ConnectionRef* ref,
                                  v1::ConnectionInfo* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        AppConnectionInfo info;
        if (!_connections.get(ref->id(), info)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, "no connection \"" + ref->id() + "\""));
            return reactor;
        }
        infoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* List(grpc::CallbackServerContext* context, const v1::ListConnectionsRequest*,
                                   v1::ListConnectionsReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        for (const AppConnectionInfo& info : _connections.list()) infoTo(info, *reply->add_connections());
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* Delete(grpc::CallbackServerContext* context, const v1::ConnectionRef* ref,
                                     v1::DeleteConnectionReply*) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        if (!_connections.remove(ref->id())) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, "no connection \"" + ref->id() + "\""));
            return reactor;
        }
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerWriteReactor<v1::ConnectionInfo>* Watch(grpc::CallbackServerContext* context,
                                                        const v1::WatchConnectionsRequest* request) override {
        const std::vector<std::string> ids(request->ids().begin(), request->ids().end());
        AppConnections* connections = &_connections;
        return new WatchReactor<v1::ConnectionInfo, AppConnectionInfo>(
            [connections, ids](std::function<void(const AppConnectionInfo&)> changed) {
                return connections->watch(ids, std::move(changed));
            },
            [connections](uint64_t watcher) { connections->unwatch(watcher); }, &infoTo,
            allowed(context, _config.token) ? grpc::Status::OK : refusedToken(), &connectionKey);
    }

    grpc::ServerUnaryReactor* Reconnect(grpc::CallbackServerContext* context, const v1::ReconnectRequest* request,
                                        v1::ConnectionInfo* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        AppPublish will;
        const bool hasWill = request->has_will() && !request->will().topic().empty();
        if (hasWill) will = messageOf(request->will());
        AppConnectionInfo info;
        std::string error;
        if (!_connections.reconnect(request->id(), hasWill ? &will : nullptr, &info, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, error));
            return reactor;
        }
        infoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

private:
    const ApiServerConfig& _config;
    AppConnections& _connections;
};

class MessagesService final : public v1::Messages::CallbackService {
public:
    MessagesService(const ApiServerConfig& config, AppHub& hub, StreamSenders& senders)
        : _config(config), _hub(hub), _senders(senders) {}

    grpc::ServerBidiReactor<v1::ConsumeUp, v1::ConsumeDown>* Consume(grpc::CallbackServerContext* context) override {
        const bool allowedIn = allowed(context, _config.token);
        uint32_t retryMs = 0;
        if (allowedIn && !openAdmission().admit(clientAddressOf(context->peer()), retryMs)) {
            context->AddTrailingMetadata("retry-after-ms", std::to_string(retryMs));
            return new ConsumeReactor(_hub, _senders, true,
                                      grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED,
                                                   "Consume streams are opened faster than the server takes them "
                                                   "(api.consume-opens): open again in " +
                                                       std::to_string(retryMs) + " ms"));
        }
        return new ConsumeReactor(_hub, _senders, allowedIn);
    }

    grpc::ServerUnaryReactor* Publish(grpc::CallbackServerContext* context, const v1::PublishRequest* request,
                                      v1::PublishReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        const uint64_t requestId = request->request_id();
        std::string error;
        AppPublish message = publishOf(*request, &error);
        if (!error.empty()) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
            return reactor;
        }
        message.deadlineMs = deadlineMsOf(context);
        _hub.publish(message, [reactor, reply, requestId](const AppPublishResult& result) {
            resultTo(result, requestId, *reply);
            reactor->Finish(grpc::Status::OK);
        });
        return reactor;
    }

    grpc::ServerBidiReactor<v1::PublishRequest, v1::PublishReply>* PublishStream(
        grpc::CallbackServerContext* context) override {
        return new PublishStreamReactor(_hub, allowed(context, _config.token), deadlineMsOf(context));
    }

    grpc::ServerUnaryReactor* ListGroups(grpc::CallbackServerContext* context, const v1::ListGroupsRequest*,
                                         v1::ListGroupsReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        for (const AppGroupInfo& info : _hub.groups()) groupTo(info, *reply->add_groups());
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* DeleteGroup(grpc::CallbackServerContext* context, const v1::DeleteGroupRequest* request,
                                          v1::DeleteGroupReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        uint64_t discarded = 0;
        std::string why;
        if (!_hub.deleteGroup(request->group(), request->connection(), &discarded, &why)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, why));
            return reactor;
        }
        reply->set_discarded(discarded);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

private:
    const ApiServerConfig& _config;
    AppHub& _hub;
    StreamSenders& _senders;
};

// =============================================================================
// Sparkplug: the codec on its own
// =============================================================================

// A declaration from the wire, with what its births say of it encoded. False,
// with `error`, for a property it does not carry: Quality (a value's), a key
// twice, engUnit / engLow / engHigh given by units / low / high as well.
bool declarationOf(const v1::SparkplugMetricDeclaration& d, AppSparkplugMetricDeclaration& m, std::string& error) {
    m.name = d.name();
    m.device = d.device();
    m.datatype = (uint32_t)d.datatype();
    m.writable = d.writable();
    m.units = d.units();
    m.hasRange = d.has_low() || d.has_high();
    m.low = d.low();
    m.high = d.high();
    m.deadband = d.deadband();
    m.deadbandPercent = d.deadband_percent();
    m.historyFirst = d.history_first();
    if (d.properties_size() == 0) return true;
    std::set<std::string> keys;
    v1::SparkplugPropertySet set;
    for (const v1::SparkplugProperty& p : d.properties()) {
        const std::string& k = p.key();
        std::string why;
        if (k.empty() || !keys.insert(k).second) why = "each property needs a key of its own";
        else if (k == MQ_SP_PROPERTY_QUALITY) why = "Quality is a value's: SetValues gives it";
        else if (k == "engUnit" && !m.units.empty()) why = "units says it: give it once";
        else if ((k == "engLow" && d.has_low()) || (k == "engHigh" && d.has_high())) why = "low / high say it: give it once";
        if (!why.empty()) {
            error = "metric \"" + m.name + "\": property \"" + k + "\": " + why;
            return false;
        }
        *set.add_properties() = p;
    }
    std::string why;
    if (!sparkplug_codec::encodePropertySet(set, m.properties, why)) {
        error = "metric \"" + m.name + "\": " + why;
        return false;
    }
    return true;
}

bool templatesOf(const google::protobuf::RepeatedPtrField<v1::SparkplugTemplateDefinition>& wire,
                 std::vector<AppSparkplugTemplateDefinition>& out, std::string& error) {
    for (const v1::SparkplugTemplateDefinition& d : wire) {
        AppSparkplugTemplateDefinition t;
        t.name = d.name();
        v1::SparkplugTemplate definition = d.definition();
        definition.set_is_definition(true);
        std::string why;
        if (!sparkplug_codec::encodeTemplate(definition, t.encoded, why)) {
            error = "template \"" + t.name + "\": " + why;
            return false;
        }
        out.push_back(t);
    }
    return true;
}

void declarationTo(const AppSparkplugMetricDeclaration& m, v1::SparkplugMetricDeclaration& d) {
    d.set_name(m.name);
    d.set_device(m.device);
    d.set_datatype((v1::SparkplugDataType)m.datatype);
    d.set_writable(m.writable);
    d.set_units(m.units);
    if (m.hasRange) {
        d.set_low(m.low);
        d.set_high(m.high);
    }
    d.set_deadband(m.deadband);
    d.set_deadband_percent(m.deadbandPercent);
    d.set_history_first(m.historyFirst);
    if (!m.properties.empty()) {
        v1::SparkplugPropertySet set;
        std::string ignored;
        sparkplug_codec::decodePropertySet(m.properties, set, ignored);
        for (const v1::SparkplugProperty& p : set.properties()) *d.add_properties() = p;
    }
}

void edgeInfoTo(const AppSparkplugEdgeNodeInfo& info, v1::SparkplugEdgeNodeInfo& wire) {
    v1::SparkplugEdgeNodeSpec* s = wire.mutable_spec();
    s->set_id(info.spec.id);
    if (info.deleted) {
        wire.set_deleted(true);
        return;
    }
    s->set_connection(info.spec.connection);
    s->set_group(info.spec.group);
    s->set_node(info.spec.node);
    s->set_primary_host_id(info.spec.primaryHostId);
    for (const std::string& d : info.spec.devices) s->add_devices(d);
    for (const std::string& d : info.spec.liveOnlyDevices) s->add_live_only_devices(d);
    s->set_history_max(info.spec.historyMax);
    if (info.spec.replayWindow) s->set_replay_window(info.spec.replayWindow);
    s->set_history_max_bytes(info.spec.historyMaxBytes);
    s->set_history_max_age_ms(info.spec.historyMaxAgeMs);
    s->set_history_rate(info.spec.historyRate);
    s->set_rebirth_on_host_online(info.spec.rebirthOnHostOnline);
    for (const AppSparkplugMetricDeclaration& m : info.spec.metrics) declarationTo(m, *s->add_metrics());
    for (const AppSparkplugTemplateDefinition& t : info.spec.templates) {
        v1::SparkplugTemplateDefinition* d = s->add_templates();
        d->set_name(t.name);
        std::string ignored;
        sparkplug_codec::decodeTemplate(t.encoded, *d->mutable_definition(), ignored);
    }
    wire.set_born(info.born);
    wire.set_bd_seq(info.bdSeq);
    wire.set_primary_host_online(info.primaryHostOnline);
    wire.set_births(info.births);
    wire.set_history(info.history);
    wire.set_history_lost(info.historyLost);
    wire.set_replay_lost(info.replayLost);
    wire.set_too_large_for_server(info.tooLargeForServer);
    for (const std::string& d : info.devicesOnline) wire.add_devices_online(d);
    wire.set_history_bytes(info.historyBytes);
    wire.set_history_dropping(info.historyDropping);
    wire.set_replay_held(info.replayHeld);
    wire.set_replay_size(info.replaySize);
    wire.set_replay_written(info.replayWritten);
    wire.set_values_sent(info.valuesSent);
    wire.set_values_kept(info.valuesKept);
    wire.set_commands_unclaimed(info.commandsUnclaimed);
    wire.set_busy_refused(info.busyRefused);
    const auto latency = [](const AppLatency& l, v1::Latency& out) {
        out.set_samples(l.samples);
        out.set_p50_us(l.p50);
        out.set_p99_us(l.p99);
        out.set_max_us(l.max);
    };
    if (info.setValuesWait.samples) latency(info.setValuesWait, *wire.mutable_set_values_wait());
    if (info.setValuesRun.samples) latency(info.setValuesRun, *wire.mutable_set_values_run());
}

// A value given in any field, as `type` holds it.
void coerce(const v1::SparkplugValue& v, MqttSparkplugDataType type, AppSparkplugSet& set) {
    double n = 0;
    switch (v.kind_case()) {
    case v1::SparkplugValue::kIntValue: n = (double)v.int_value(); break;
    case v1::SparkplugValue::kUintValue: n = (double)v.uint_value(); break;
    case v1::SparkplugValue::kFloatValue: n = v.float_value(); break;
    case v1::SparkplugValue::kDoubleValue: n = v.double_value(); break;
    case v1::SparkplugValue::kBooleanValue: n = v.boolean_value() ? 1 : 0; break;
    default: return;                  // text and bytes stay as given
    }
    MqttSparkplugValue& out = set.value;
    switch (type) {
    case MqttSparkplugDataType::Int8: case MqttSparkplugDataType::Int16:
    case MqttSparkplugDataType::Int32: case MqttSparkplugDataType::Int64:
        out.as.signedValue = v.kind_case() == v1::SparkplugValue::kIntValue ? v.int_value() : (int64_t)n;
        break;
    case MqttSparkplugDataType::UInt8: case MqttSparkplugDataType::UInt16: case MqttSparkplugDataType::UInt32:
    case MqttSparkplugDataType::UInt64: case MqttSparkplugDataType::DateTime:
        out.as.unsignedValue = v.kind_case() == v1::SparkplugValue::kUintValue ? v.uint_value() : (uint64_t)n;
        break;
    case MqttSparkplugDataType::Float: out.as.float32 = (float)n; break;
    case MqttSparkplugDataType::Double: out.as.float64 = n; break;
    case MqttSparkplugDataType::Boolean: out.as.boolean = n != 0; break;
    default: break;
    }
}

void hostSpecTo(const AppSparkplugHostSpec& spec, v1::SparkplugHostSpec& wire) {
    wire.set_id(spec.id);
    wire.set_connection(spec.connection);
    wire.set_host_id(spec.hostId);
    for (const std::string& g : spec.groups) wire.add_groups(g);
    wire.set_rebirth_on_gap(spec.rebirthOnGap);
    wire.set_reorder_timeout_ms(spec.reorderTimeoutMs);
    wire.set_metric_limit(spec.metricLimit);
    wire.set_rebirth_min_interval_ms(spec.rebirthMinIntervalMs);
}

void hostInfoTo(const AppSparkplugHostInfo& info, v1::SparkplugHostInfo& wire) {
    hostSpecTo(info.spec, *wire.mutable_spec());
    wire.set_online(info.online);
    wire.set_nodes(info.nodes);
    wire.set_decode_failures(info.decodeFailures);
    wire.set_rebirths_requested(info.rebirthsRequested);
    wire.set_nodes_refused(info.nodesRefused);
    wire.set_nodes_forgotten(info.nodesForgotten);
    wire.set_metrics_refused(info.metricsRefused);
}

// A CALL'S MESSAGES IN AN ARENA OF THEIR OWN: a SetValues of thousands of
// values, or an edge node's info with a hundred thousand declarations, is as
// many small objects, and freed one by one they left the heap in pieces - a
// gateway's broker held 270 MB with nothing to do after a burst, and one read
// every 10 s of a large node's info took an idle server over its memory guard
// in five minutes. In an arena they come and go in a few blocks (from 64 kB,
// at most 1 MB each).
template <typename Request, typename Reply>
class ArenaMessages : public grpc::MessageAllocator<Request, Reply> {
    class Holder : public grpc::MessageHolder<Request, Reply> {
    public:
        Holder() : _arena(options()) {
            this->set_request(google::protobuf::Arena::Create<Request>(&_arena));
            this->set_response(google::protobuf::Arena::Create<Reply>(&_arena));
        }
        void Release() override { delete this; }

    private:
        static google::protobuf::ArenaOptions options() {
            google::protobuf::ArenaOptions o;
            o.start_block_size = 64 << 10;
            o.max_block_size = 1 << 20;
            return o;
        }
        google::protobuf::Arena _arena;
    };

public:
    grpc::MessageHolder<Request, Reply>* AllocateMessages() override { return new Holder(); }
};

class SparkplugService final : public v1::Sparkplug::CallbackService {
public:
    SparkplugService(const ApiServerConfig& config, AppConnections* connections, AppHub* hub,
                     const ApiServer::Services& services)
        : _config(config), _connections(connections), _hub(hub), _services(services) {
        SetMessageAllocatorFor_SetValues(&_valuesMessages);
        SetMessageAllocatorFor_GetEdgeNode(&_edgeNodeMessages);
        SetMessageAllocatorFor_ListEdgeNodes(&_edgeNodesMessages);
        SetMessageAllocatorFor_ListNodes(&_nodesMessages);
    }

    // --- Edge nodes ---

    grpc::ServerUnaryReactor* PutEdgeNode(grpc::CallbackServerContext* context, const v1::SparkplugEdgeNodeSpec* request,
                                          v1::SparkplugEdgeNodeInfo* reply) override {
        LargeCallReactor* reactor = new LargeCallReactor();
        if (!ready(context, reactor) || !reactor->admit(context)) return reactor;
        AppSparkplugEdgeNodeSpec spec;
        spec.id = request->id();
        spec.connection = request->connection();
        spec.group = request->group();
        spec.node = request->node();
        spec.primaryHostId = request->primary_host_id();
        spec.devices.assign(request->devices().begin(), request->devices().end());
        spec.liveOnlyDevices.insert(request->live_only_devices().begin(), request->live_only_devices().end());
        if (request->has_history_max()) spec.historyMax = request->history_max();
        if (request->has_history_max_bytes()) spec.historyMaxBytes = request->history_max_bytes();
        if (request->has_history_max_age_ms()) spec.historyMaxAgeMs = request->history_max_age_ms();
        if (request->has_history_rate()) spec.historyRate = request->history_rate();
        if (request->has_replay_window()) spec.replayWindow = request->replay_window();
        spec.rebirthOnHostOnline = request->rebirth_on_host_online();
        std::string error;
        for (const v1::SparkplugMetricDeclaration& d : request->metrics()) {
            AppSparkplugMetricDeclaration m;
            if (!declarationOf(d, m, error)) {
                reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
                return reactor;
            }
            spec.metrics.push_back(m);
        }
        if (!templatesOf(request->templates(), spec.templates, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
            return reactor;
        }
        AppSparkplugEdgeNodeInfo info;
        if (!_connections->putEdgeNode(spec, &info, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
            return reactor;
        }
        edgeInfoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* GetEdgeNode(grpc::CallbackServerContext* context, const v1::SparkplugEdgeNodeRef* request,
                                          v1::SparkplugEdgeNodeInfo* reply) override {
        LargeCallReactor* reactor = new LargeCallReactor();
        if (!ready(context, reactor) || !reactor->admit(context)) return reactor;
        AppSparkplugEdgeNodeInfo info;
        if (!_connections->getEdgeNode(request->id(), info)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, "no edge node \"" + request->id() + "\""));
            return reactor;
        }
        edgeInfoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* ListEdgeNodes(grpc::CallbackServerContext* context, const v1::Empty*,
                                            v1::SparkplugEdgeNodeList* reply) override {
        LargeCallReactor* reactor = new LargeCallReactor();
        if (!ready(context, reactor) || !reactor->admit(context)) return reactor;
        for (const AppSparkplugEdgeNodeInfo& info : _connections->edgeNodes()) edgeInfoTo(info, *reply->add_edge_nodes());
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* DeleteEdgeNode(grpc::CallbackServerContext* context,
                                             const v1::SparkplugEdgeNodeRef* request, v1::Empty*) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        reactor->Finish(_connections->removeEdgeNode(request->id())
                            ? grpc::Status::OK
                            : grpc::Status(grpc::StatusCode::NOT_FOUND, "no edge node \"" + request->id() + "\""));
        return reactor;
    }

    grpc::ServerUnaryReactor* SetValues(grpc::CallbackServerContext* context, const v1::SparkplugValuesRequest* request,
                                        v1::SparkplugValuesReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        // OVER THE MEMORY GUARD: refused before anything is done for it - not
        // read, not looked up on the manager's thread. A refusal that cost a
        // call there kept a gateway's broker at 100 % of its CPU, every other
        // call waiting behind the refused ones.
        {
            std::string error;
            if (_connections->refuseOverloaded((size_t)request->metrics_size(), error)) {
                reactor->Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, error));
                return reactor;
            }
        }
        // The declarations first: a value is read as its metric's datatype wants it.
        std::vector<std::string> names;
        names.reserve((size_t)request->metrics_size());
        for (const v1::SparkplugMetric& m : request->metrics()) names.push_back(m.name());
        std::vector<uint32_t> datatypes;
        _connections->datatypesOf(request->edge_node(), request->device(), names, datatypes);
        std::vector<AppSparkplugSet> sets;
        std::vector<std::string> refused;
        size_t nth = 0;
        for (const v1::SparkplugMetric& m : request->metrics()) {
            const uint32_t datatype = nth < datatypes.size() ? datatypes[nth] : (uint32_t)v1::DATATYPE_UNKNOWN;
            nth++;
            AppSparkplugSet set;
            set.name = m.name();
            set.timestamp = m.has_timestamp() ? m.timestamp() : 0;
            set.transient = m.is_transient();
            // Beside the value, its Quality - and nothing else: what it cannot
            // carry is refused, never dropped.
            std::string why;
            if (m.has_metadata()) why = "metadata is not carried (a value and its Quality are)";
            for (const v1::SparkplugProperty& p : m.properties()) {
                if (!why.empty()) break;
                if (p.key() != MQ_SP_PROPERTY_QUALITY) {
                    why = "property \"" + p.key() + "\" is not carried: a declaration's (properties) are in its births";
                } else if (set.hasQuality) {
                    why = "Quality given twice";
                } else if ((p.type() != v1::DATATYPE_INT32 && p.type() != v1::DATATYPE_UNKNOWN) || p.is_null() ||
                           (p.value().kind_case() != v1::SparkplugValue::kIntValue &&
                            p.value().kind_case() != v1::SparkplugValue::kUintValue)) {
                    why = "Quality is an Int32";
                } else {
                    const int64_t q = p.value().kind_case() == v1::SparkplugValue::kIntValue
                                          ? p.value().int_value() : (int64_t)p.value().uint_value();
                    if (q != MQ_SP_QUALITY_GOOD && q != MQ_SP_QUALITY_BAD && q != MQ_SP_QUALITY_STALE) {
                        why = "Quality " + std::to_string(q) + ": Sparkplug allows 192 (Good), 0 (Bad) or 500 (Stale)";
                    }
                    set.hasQuality = true;
                    set.quality = (int32_t)q;
                }
            }
            if (!why.empty()) {
                refused.push_back(m.name() + ": " + why);
                continue;
            }
            MqttSparkplugValue& v = set.value;
            v.type = (MqttSparkplugDataType)datatype;
            v.isNull = m.is_null();
            if ((v.isArray() || v.isStructured()) && !v.isNull) {
                // An array's packed bytes, a DataSet's or Template's message: what the library's node carries.
                std::string why;
                if (!sparkplug_codec::encodeValue(datatype, m.value(), set.text, why)) {
                    refused.push_back(m.name() + ": " + why);
                    continue;
                }
                sets.push_back(std::move(set));
                continue;
            }
            switch (m.value().kind_case()) {
            case v1::SparkplugValue::kIntValue: v.as.signedValue = m.value().int_value(); break;
            case v1::SparkplugValue::kUintValue: v.as.unsignedValue = m.value().uint_value(); break;
            case v1::SparkplugValue::kFloatValue: v.as.float32 = m.value().float_value(); break;
            case v1::SparkplugValue::kDoubleValue: v.as.float64 = m.value().double_value(); break;
            case v1::SparkplugValue::kBooleanValue: v.as.boolean = m.value().boolean_value(); break;
            case v1::SparkplugValue::kStringValue: set.text = m.value().string_value(); break;
            case v1::SparkplugValue::kBytesValue: set.text = m.value().bytes_value(); break;
            default: v.isNull = true; break;
            }
            // A value given in another field than its datatype's is read as that datatype wants it.
            if (datatype != v1::DATATYPE_UNKNOWN) coerce(m.value(), (MqttSparkplugDataType)datatype, set);
            sets.push_back(std::move(set));
        }
        for (AppSparkplugSet& set : sets) {
            if (set.value.isSpan() || !set.text.empty()) {
                set.value.as.bytes.data = (const uint8_t*)set.text.data();
                set.value.as.bytes.length = (uint32_t)set.text.size();
            }
        }
        uint32_t sent = 0, kept = 0;
        std::vector<std::string> unknown;
        std::string error;
        bool busy = false;
        if (!_connections->setValues(request->edge_node(), request->device(), sets, sent, kept, unknown, refused,
                                     error, &busy)) {
            // Busy: none taken - send the same again later (RESOURCE_EXHAUSTED).
            reactor->Finish(grpc::Status(busy ? grpc::StatusCode::RESOURCE_EXHAUSTED : grpc::StatusCode::NOT_FOUND, error));
            return reactor;
        }
        reply->set_sent(sent);
        reply->set_kept(kept);
        for (const std::string& u : unknown) reply->add_unknown(u);
        for (const std::string& r : refused) reply->add_refused(r);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* SetDeviceState(grpc::CallbackServerContext* context,
                                             const v1::SparkplugDeviceStateRequest* request, v1::Empty*) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        std::string error;
        reactor->Finish(_connections->deviceState(request->edge_node(), request->device(), request->online(), error)
                            ? grpc::Status::OK
                            : grpc::Status(grpc::StatusCode::NOT_FOUND, error));
        return reactor;
    }

    grpc::ServerUnaryReactor* TuneEdgeNode(grpc::CallbackServerContext* context,
                                           const v1::SparkplugEdgeNodeTuning* request,
                                           v1::SparkplugEdgeNodeInfo* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        AppConnections::EdgeTuning t;
        t.hasHistoryRate = request->has_history_rate();
        t.historyRate = request->history_rate();
        t.hasHistoryMax = request->has_history_max();
        t.historyMax = request->history_max();
        t.hasHistoryMaxBytes = request->has_history_max_bytes();
        t.historyMaxBytes = request->history_max_bytes();
        t.hasHistoryMaxAgeMs = request->has_history_max_age_ms();
        t.historyMaxAgeMs = request->history_max_age_ms();
        t.hasReplayWindow = request->has_replay_window();
        t.replayWindow = request->replay_window();
        AppSparkplugEdgeNodeInfo info;
        std::string error;
        if (!_connections->tuneEdgeNode(request->id(), t, &info, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, error));
            return reactor;
        }
        edgeInfoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* RebirthEdgeNode(grpc::CallbackServerContext* context,
                                              const v1::SparkplugEdgeNodeRef* request, v1::Empty*) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        std::string error;
        reactor->Finish(_connections->rebirthEdgeNode(request->id(), error)
                            ? grpc::Status::OK
                            : grpc::Status(grpc::StatusCode::NOT_FOUND, error));
        return reactor;
    }

    grpc::ServerUnaryReactor* PutDevice(grpc::CallbackServerContext* context, const v1::SparkplugDeviceSpec* request,
                                        v1::SparkplugDeviceInfo* reply) override {
        LargeCallReactor* reactor = new LargeCallReactor();
        if (!ready(context, reactor) || !reactor->admit(context)) return reactor;
        std::vector<AppSparkplugMetricDeclaration> metrics;
        std::vector<AppSparkplugTemplateDefinition> templates;
        std::string error;
        for (const v1::SparkplugMetricDeclaration& d : request->metrics()) {
            AppSparkplugMetricDeclaration m;
            if (!declarationOf(d, m, error)) break;
            if (!m.device.empty() && m.device != request->device()) {
                error = "metric \"" + m.name + "\": its device is \"" + request->device() + "\"";
                break;
            }
            metrics.push_back(m);
        }
        if (error.empty()) templatesOf(request->templates(), templates, error);
        bool online = false, notFound = false;
        if (error.empty() &&
            _connections->putDevice(request->edge_node(), request->device(), metrics, templates,
                                    request->live_only(), online, notFound, error)) {
            reply->set_edge_node(request->edge_node());
            reply->set_device(request->device());
            reply->set_online(online);
            reply->set_metrics((uint32_t)metrics.size());
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }
        reactor->Finish(grpc::Status(notFound ? grpc::StatusCode::NOT_FOUND : grpc::StatusCode::INVALID_ARGUMENT, error));
        return reactor;
    }

    grpc::ServerUnaryReactor* DeleteDevice(grpc::CallbackServerContext* context, const v1::SparkplugDeviceRef* request,
                                           v1::Empty*) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        bool notFound = false;
        std::string error;
        reactor->Finish(_connections->removeDevice(request->edge_node(), request->device(), notFound, error)
                            ? grpc::Status::OK
                            : grpc::Status(notFound ? grpc::StatusCode::NOT_FOUND
                                                    : grpc::StatusCode::FAILED_PRECONDITION,
                                           error));
        return reactor;
    }

    grpc::ServerWriteReactor<v1::SparkplugEdgeNodeInfo>* WatchEdgeNodes(
        grpc::CallbackServerContext* context, const v1::SparkplugWatchEdgeNodesRequest* request) override {
        const std::vector<std::string> ids(request->ids().begin(), request->ids().end());
        AppConnections* connections = _connections;
        grpc::Status refused = grpc::Status::OK;
        if (!allowed(context, _config.token)) refused = refusedToken();
        else if (connections == nullptr) refused = grpc::Status(grpc::StatusCode::UNAVAILABLE, "this server keeps no connections");
        return new WatchReactor<v1::SparkplugEdgeNodeInfo, AppSparkplugEdgeNodeInfo>(
            [connections, ids](std::function<void(const AppSparkplugEdgeNodeInfo&)> changed) {
                return connections->watchEdgeNodes(ids, std::move(changed));
            },
            [connections](uint64_t watcher) { connections->unwatchEdgeNodes(watcher); }, &edgeInfoTo, refused,
            &edgeNodeKey);
    }

    grpc::ServerUnaryReactor* GetAware(grpc::CallbackServerContext* context, const v1::Empty*,
                                       v1::SparkplugAwareSetting* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
        } else if (!_services.sparkplugAware) {
            reactor->Finish(grpc::Status(grpc::StatusCode::UNAVAILABLE, "this server has no Sparkplug Aware"));
        } else {
            reply->set_enabled(_services.sparkplugAware());
            reactor->Finish(grpc::Status::OK);
        }
        return reactor;
    }

    grpc::ServerUnaryReactor* PutAware(grpc::CallbackServerContext* context, const v1::SparkplugAwareSetting* request,
                                       v1::SparkplugAwareSetting* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
        } else if (!_services.setSparkplugAware) {
            reactor->Finish(grpc::Status(grpc::StatusCode::UNAVAILABLE, "this server has no Sparkplug Aware"));
        } else {
            _services.setSparkplugAware(request->enabled());
            reply->set_enabled(_services.sparkplugAware());
            reactor->Finish(grpc::Status::OK);
        }
        return reactor;
    }

    // Every host call: the token, and the connections it lives on.
    bool ready(grpc::CallbackServerContext* context, grpc::ServerUnaryReactor* reactor) {
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return false;
        }
        if (_connections == nullptr || _hub == nullptr) {
            reactor->Finish(grpc::Status(grpc::StatusCode::UNAVAILABLE, "this server keeps no connections"));
            return false;
        }
        return true;
    }

    grpc::ServerUnaryReactor* PutHost(grpc::CallbackServerContext* context, const v1::SparkplugHostSpec* request,
                                      v1::SparkplugHostInfo* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        AppSparkplugHostSpec spec;
        spec.id = request->id();
        spec.connection = request->connection();
        spec.hostId = request->host_id();
        spec.groups.assign(request->groups().begin(), request->groups().end());
        spec.rebirthOnGap = request->has_rebirth_on_gap() ? request->rebirth_on_gap() : true;
        if (request->has_reorder_timeout_ms()) spec.reorderTimeoutMs = request->reorder_timeout_ms();
        if (request->has_metric_limit()) spec.metricLimit = request->metric_limit();
        if (request->has_rebirth_min_interval_ms()) spec.rebirthMinIntervalMs = request->rebirth_min_interval_ms();
        AppSparkplugHostInfo info;
        std::string error;
        if (!_connections->putHost(spec, &info, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
            return reactor;
        }
        hostInfoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* GetHost(grpc::CallbackServerContext* context, const v1::SparkplugHostRef* request,
                                      v1::SparkplugHostInfo* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        AppSparkplugHostInfo info;
        if (!_connections->getHost(request->id(), info)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, "no host \"" + request->id() + "\""));
            return reactor;
        }
        hostInfoTo(info, *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* ListHosts(grpc::CallbackServerContext* context, const v1::Empty*,
                                        v1::SparkplugHostList* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        for (const AppSparkplugHostInfo& info : _connections->hosts()) hostInfoTo(info, *reply->add_hosts());
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* DeleteHost(grpc::CallbackServerContext* context, const v1::SparkplugHostRef* request,
                                         v1::Empty*) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        reactor->Finish(_connections->removeHost(request->id())
                            ? grpc::Status::OK
                            : grpc::Status(grpc::StatusCode::NOT_FOUND, "no host \"" + request->id() + "\""));
        return reactor;
    }

    grpc::ServerUnaryReactor* ListNodes(grpc::CallbackServerContext* context, const v1::SparkplugNodesRequest* request,
                                        v1::SparkplugNodesReply* reply) override {
        LargeCallReactor* reactor = new LargeCallReactor();
        if (!ready(context, reactor) || !reactor->admit(context)) return reactor;
        std::vector<AppSparkplugNodeInfo> nodes;
        std::string error;
        if (!_connections->nodes(request->host(), request->group(), request->node(), nodes, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, error));
            return reactor;
        }
        for (const AppSparkplugNodeInfo& n : nodes) {
            // What its births said of each metric, every property: read from
            // the births as they arrived (the host's own table keeps four).
            std::map<std::string, v1::SparkplugMessage> births;
            std::map<std::pair<std::string, std::string>, const v1::SparkplugMetric*> said;
            for (const auto& b : n.births) {
                const std::string topic = "spBv1.0/" + n.group + (b.first.empty() ? "/NBIRTH/" + n.node
                                                                                   : "/DBIRTH/" + n.node + "/" + b.first);
                v1::SparkplugMessage& read = births[b.first];
                sparkplug_codec::decode(topic, b.second, read);
                for (const v1::SparkplugMetric& m : read.payload().metrics()) said[std::make_pair(b.first, m.name())] = &m;
            }
            v1::SparkplugNode* out = reply->add_nodes();
            out->set_group(n.group);
            out->set_node(n.node);
            out->set_online(n.online);
            if (n.hasBdSeq) out->set_bd_seq(n.bdSeq);
            if (n.hasSeq) out->set_last_seq(n.lastSeq);
            out->set_messages(n.messages);
            out->set_gaps(n.gaps);
            out->set_rebirths_requested(n.rebirthsRequested);
            for (const std::string& d : n.devices) out->add_devices(sparkplug_codec::utf8(d));
            for (const std::string& d : n.devicesOnline) out->add_devices_online(sparkplug_codec::utf8(d));
            out->set_offline_at(n.offlineAt);
            for (const AppSparkplugMetricInfo& m : n.metrics) {
                v1::SparkplugNodeMetric* metric = out->add_metrics();
                // A name or a text value is what a node sent: a proto2 string, never checked to be
                // UTF-8. One that was not made the whole ListNodes reply unsendable ("No message
                // returned"), for every node, as long as that node was known.
                metric->set_name(sparkplug_codec::utf8(m.name));
                metric->set_device(sparkplug_codec::utf8(m.device));
                if (m.hasAlias) metric->set_alias(m.alias);
                metric->set_datatype((v1::SparkplugDataType)m.datatype);
                metric->set_timestamp(m.at);
                metric->set_stale(m.stale);
                metric->set_stale_at(m.staleAt);
                // The birth's properties, its Quality the latest said.
                bool quality = false;
                auto birth = said.find(std::make_pair(m.device, m.name));
                if (birth != said.end()) {
                    for (const v1::SparkplugProperty& p : birth->second->properties()) {
                        v1::SparkplugProperty* copy = metric->add_properties();
                        *copy = p;
                        if (p.key() != MQ_SP_PROPERTY_QUALITY) continue;
                        quality = true;
                        if (m.hasQuality) copy->mutable_value()->set_int_value(m.quality);
                        else if (p.value().kind_case() == v1::SparkplugValue::kIntValue) {
                            metric->set_quality((int32_t)p.value().int_value());
                        }
                    }
                }
                if (m.hasQuality) {
                    metric->set_quality(m.quality);
                    if (!quality) {
                        v1::SparkplugProperty* q = metric->add_properties();
                        q->set_key(MQ_SP_PROPERTY_QUALITY);
                        q->set_type(v1::DATATYPE_INT32);
                        q->mutable_value()->set_int_value(m.quality);
                    }
                }
                switch (m.kind) {
                case AppSparkplugMetricInfo::Signed: metric->mutable_value()->set_int_value(m.i); break;
                case AppSparkplugMetricInfo::Unsigned: metric->mutable_value()->set_uint_value(m.u); break;
                case AppSparkplugMetricInfo::Real:
                    if (m.datatype == v1::DATATYPE_FLOAT) metric->mutable_value()->set_float_value((float)m.d);
                    else metric->mutable_value()->set_double_value(m.d);
                    break;
                case AppSparkplugMetricInfo::Boolean: metric->mutable_value()->set_boolean_value(m.b); break;
                case AppSparkplugMetricInfo::Span: {
                    v1::SparkplugValue* value = metric->mutable_value();
                    std::string why;
                    switch (m.datatype) {
                    case v1::DATATYPE_STRING: case v1::DATATYPE_TEXT: case v1::DATATYPE_UUID:
                        value->set_string_value(sparkplug_codec::utf8(m.bytes));
                        break;
                    case v1::DATATYPE_BYTES: case v1::DATATYPE_FILE:
                        value->set_bytes_value(m.bytes);
                        break;
                    default:   // an array, a DataSet or a Template; as it came if it does not read
                        if (!sparkplug_codec::decodeValue(m.datatype, m.bytes, *value, why)) {
                            value->Clear();
                            value->set_bytes_value(m.bytes);
                        }
                        break;
                    }
                    break;
                }
                default: break;
                }
            }
        }
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* Rebirth(grpc::CallbackServerContext* context, const v1::SparkplugRebirthRequest* request,
                                      v1::SparkplugCommandReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        std::string error;
        if (!_connections->rebirth(request->host(), request->group(), request->node(), request->device(), error)) {
            reactor->Finish(grpc::Status(error.find("no host") == 0 ? grpc::StatusCode::NOT_FOUND
                                                                    : grpc::StatusCode::FAILED_PRECONDITION,
                                         error));
            return reactor;
        }
        reply->set_sent(true);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* Write(grpc::CallbackServerContext* context, const v1::SparkplugWriteRequest* request,
                                    v1::SparkplugCommandReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!ready(context, reactor)) return reactor;
        std::string connection, error = sparkplugIdRefusal("group", request->group());
        if (error.empty()) error = sparkplugIdRefusal("node", request->node());
        if (error.empty() && !request->device().empty()) error = sparkplugIdRefusal("device", request->device());
        if (!error.empty()) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
            return reactor;
        }
        std::vector<AppSparkplugNodeInfo> nodes;
        if (!_connections->hostConnection(request->host(), connection) ||
            !_connections->nodes(request->host(), request->group(), request->node(), nodes, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, "no host \"" + request->host() + "\""));
            return reactor;
        }
        // Only to what is born now. An alias is good for the session of the birth that gave it, so a
        // command to a node or device that has died since, or was never born to this host, could carry
        // neither a name nor an alias its edge node knows: refused, naming what is not born, rather
        // than sent and called delivered. Born again (Rebirth, or a lease of it), it can be written.
        auto refuse = [reactor, reply](const std::string& why) {
            reply->set_sent(false);
            reactor->Finish(grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, why));
            return reactor;
        };
        const std::string where = request->group() + "/" + request->node();
        if (nodes.empty() || !nodes[0].online) return refuse("edge node \"" + where + "\" is not born");
        const AppSparkplugNodeInfo& born = nodes[0];
        if (!request->device().empty() &&
            std::find(born.devicesOnline.begin(), born.devicesOnline.end(), request->device()) ==
                born.devicesOnline.end()) {
            return refuse("device \"" + request->device() + "\" of \"" + where + "\" is not born");
        }
        // By the alias and at the datatype the birth gave each metric: a command names no metric its node
        // gave an alias ([tck-id-payloads-alias-data-cmd-requirement]). One the birth did not give (a
        // Node or Device Control metric it left out) goes by its name.
        v1::SparkplugPayload payload;
        payload.set_timestamp((uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
                                  std::chrono::system_clock::now().time_since_epoch()).count());
        for (const v1::SparkplugMetric& wanted : request->metrics()) {
            if (wanted.name().empty()) return refuse("each metric of a Write is named");
            v1::SparkplugMetric* m = payload.add_metrics();
            *m = wanted;
            m->clear_alias();
            for (const AppSparkplugMetricInfo& known : born.metrics) {
                if (known.name != wanted.name() || known.device != request->device()) continue;
                if (known.stale) {
                    return refuse("metric \"" + wanted.name() + "\": its " +
                                  (request->device().empty() ? "edge node" : "device") + " is not born");
                }
                if (m->datatype() == v1::DATATYPE_UNKNOWN) m->set_datatype((v1::SparkplugDataType)known.datatype);
                if (known.hasAlias) {
                    m->set_alias(known.alias);
                    m->clear_name();
                }
                break;
            }
        }
        AppPublish message;
        message.connection = connection;
        message.topic = "spBv1.0/" + request->group() + (request->device().empty() ? "/NCMD/" : "/DCMD/") +
                        request->node() + (request->device().empty() ? "" : "/" + request->device());
        message.qos = 0;
        message.origin = "sparkplug";
        if (!sparkplug_codec::encode(payload, false, message.payload, error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
            return reactor;
        }
        _hub->publish(message, [reactor, reply](const AppPublishResult& result) {
            const bool sent = result.outcome == AppPublishOutcome::Accepted ||
                              result.outcome == AppPublishOutcome::Delivered ||
                              result.outcome == AppPublishOutcome::NoSubscribers ||
                              result.outcome == AppPublishOutcome::Stored;
            reply->set_sent(sent);
            reactor->Finish(sent ? grpc::Status::OK
                                 : grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "the host's connection is not up"));
        });
        return reactor;
    }

    grpc::ServerUnaryReactor* Decode(grpc::CallbackServerContext* context, const v1::SparkplugDecodeRequest* request,
                                     v1::SparkplugMessage* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        if (!sparkplug_codec::isSparkplugTopic(request->topic())) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "not a Sparkplug B topic (spBv1.0/...)"));
            return reactor;
        }
        // What could not be read is said in `error`, beside what could.
        sparkplug_codec::decode(request->topic(), request->payload(), *reply);
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

    grpc::ServerUnaryReactor* Encode(grpc::CallbackServerContext* context, const v1::SparkplugEncodeRequest* request,
                                     v1::SparkplugEncodeReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return reactor;
        }
        std::string error;
        if (!sparkplug_codec::encode(request->payload(), request->compress(), *reply->mutable_payload(), error)) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error));
            return reactor;
        }
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }

private:
    const ApiServerConfig& _config;
    ArenaMessages<v1::SparkplugValuesRequest, v1::SparkplugValuesReply> _valuesMessages;
    ArenaMessages<v1::SparkplugEdgeNodeRef, v1::SparkplugEdgeNodeInfo> _edgeNodeMessages;
    ArenaMessages<v1::Empty, v1::SparkplugEdgeNodeList> _edgeNodesMessages;
    ArenaMessages<v1::SparkplugNodesRequest, v1::SparkplugNodesReply> _nodesMessages;
    AppConnections* _connections;
    AppHub* _hub;
    const ApiServer::Services& _services;
};

class AuthorityService final : public v1::Authority::CallbackService {
public:
    AuthorityService(const ApiServerConfig& config, Authority* authority)
        : _config(config), _authority(authority) {}

    grpc::ServerBidiReactor<v1::AuthorityUp, v1::AuthorityDown>* Serve(
        grpc::CallbackServerContext* context) override {
        if (_authority == nullptr) {
            // A reactor that only says why.
            struct Refusal : grpc::ServerBidiReactor<v1::AuthorityUp, v1::AuthorityDown> {
                Refusal() { Finish(noAuthority()); }
                void OnDone() override { delete this; }
            };
            return new Refusal();
        }
        return new AuthorityReactor(*_authority, allowed(context, _config.token));
    }

    grpc::ServerUnaryReactor* Revoke(grpc::CallbackServerContext* context, const v1::RevokeRequest* request,
                                     v1::RevokeReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!check(context, reactor)) return reactor;
        if (request->login().empty()) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "login is required"));
            return reactor;
        }
        _authority->revoke(request->login(), refusalOf(request->reason()),
                           [reactor, reply](const AuthorityChange& change) {
                               reply->set_closed((uint32_t)change.closed);
                               reactor->Finish(grpc::Status::OK);
                           });
        return reactor;
    }

    grpc::ServerUnaryReactor* Regrant(grpc::CallbackServerContext* context, const v1::RegrantRequest* request,
                                      v1::RegrantReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!check(context, reactor)) return reactor;
        if (request->login().empty()) {
            reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "login is required"));
            return reactor;
        }
        _authority->regrant(request->login(), request->has_client_id() ? request->client_id() : std::string(),
                            scopeOf(request->scope()), request->ttl_seconds(),
                            [reactor, reply](const AuthorityChange& change) {
                                reply->set_sessions((uint32_t)change.sessions);
                                reply->set_subscriptions_removed((uint32_t)change.removed);
                                reactor->Finish(grpc::Status::OK);
                            });
        return reactor;
    }

    grpc::ServerUnaryReactor* Forget(grpc::CallbackServerContext* context, const v1::ForgetRequest* request,
                                     v1::ForgetReply* reply) override {
        grpc::ServerUnaryReactor* reactor = context->DefaultReactor();
        if (!check(context, reactor)) return reactor;
        _authority->forget(request->has_login() ? request->login() : std::string(),
                           [reactor, reply](const AuthorityChange& change) {
                               reply->set_forgotten(change.forgotten);
                               reactor->Finish(grpc::Status::OK);
                           });
        return reactor;
    }

private:
    bool check(grpc::CallbackServerContext* context, grpc::ServerUnaryReactor* reactor) {
        if (!allowed(context, _config.token)) {
            reactor->Finish(refusedToken());
            return false;
        }
        if (_authority == nullptr) {
            reactor->Finish(noAuthority());
            return false;
        }
        return true;
    }

    const ApiServerConfig& _config;
    Authority* _authority;
};

} // namespace

// =============================================================================
// THE SERVER
// =============================================================================

struct ApiServer::Impl {
    ApiServerConfig config;
    ApiServer::Services services;
    std::unique_ptr<AdminCore> core;
    std::unique_ptr<AdminService> admin;
    std::unique_ptr<SystemService> system;
    std::unique_ptr<AuthorityService> authority;
    std::unique_ptr<StreamSenders> senders;     // before messages: its streams post to it
    std::unique_ptr<MessagesService> messages;
    std::unique_ptr<ConnectionsService> connections;
    std::unique_ptr<SparkplugService> sparkplug;
    std::unique_ptr<KafkaService> kafka;
    std::unique_ptr<grpc::Server> server;
    std::vector<std::string> listening;
    std::vector<std::string> sockets;      // Unix socket files, removed at stop
};

ApiServer::ApiServer() : _impl(new Impl()) {}

ApiServer::~ApiServer() { stop(); }

uint64_t ApiServer::consumeOpensRefused() { return openAdmission().refused(); }
uint64_t ApiServer::largeCallsRefused() { return largeCalls().refused(); }

bool ApiServer::start(const ApiServerConfig& config, const Services& services, std::string& error) {
    (void)thisRun();     // started now, not at the first Hello
    Impl& self = *_impl;
    self.config = config;
    self.services = services;
    openAdmission().configure(config.consumeOpensPerSecond, config.consumeOpensPerClient);
    largeCalls().configure(config.largeCalls);
    Authority* authority = services.authority;
    AppHub* messages = services.messages;
    AppConnections* connections = services.connections;
    self.core.reset(new AdminCore(self.services));
    self.admin.reset(new AdminService(self.config, *self.core));
    self.system.reset(new SystemService(self.config, authority != nullptr, messages, connections != nullptr,
                                         services.admin != nullptr, (bool)services.sparkplugAware,
                                         services.kafka != nullptr && services.kafka->available(),
                                         connections != nullptr && connections->kafkaLinks()));
    self.authority.reset(new AuthorityService(self.config, authority));
    if (messages) {
        // A sender for every four CPUs the server may use (at least one, at most four).
        const size_t lanes = std::max<size_t>(1, std::min<size_t>(4, server_os::usableCpus() / 4));
        self.senders.reset(new StreamSenders(lanes, config.sendGatherMicros));
        self.messages.reset(new MessagesService(self.config, *messages, *self.senders));
    }
    if (connections) self.connections.reset(new ConnectionsService(self.config, *connections));
    self.sparkplug.reset(new SparkplugService(self.config, connections, messages, self.services));
    self.kafka.reset(new KafkaService(self.config, services.kafka));

    grpc::EnableDefaultHealthCheckService(true);
    grpc::ServerBuilder builder;
    builder.SetMaxReceiveMessageSize(config.maxMessageBytes);
    builder.SetMaxSendMessageSize(config.maxMessageBytes);
    if (config.memoryQuotaBytes > 0) {
        grpc::ResourceQuota quota("modbee-api");
        quota.Resize(config.memoryQuotaBytes);
        builder.SetResourceQuota(quota);
    }
    std::vector<std::unique_ptr<int>> ports;
    for (const std::string& address : config.addresses) {
        if (address.compare(0, 5, "unix:") == 0) {
            const std::string path = address.substr(5);
            if (path.size() > 107) {
                error = "api.grpc: \"" + address + "\": a Unix socket's path is at most 107 bytes";
                return false;
            }
            std::remove(path.c_str());    // one a server before this one left
            builder.AddListeningPort(address, grpc::InsecureServerCredentials());
            self.sockets.push_back(path);
            self.listening.push_back(address);
            ports.emplace_back();
        } else if (address.compare(0, 6, "tcp://") == 0 && (apiAddressIsLoopback(address) || config.plainTcp) &&
                   config.tlsCertPem.empty()) {
            // This machine only, the token the lock: how an application
            // beside the server reaches it on Windows (and may on Linux).
            ports.emplace_back(new int(0));
            builder.AddListeningPort(address.substr(6), grpc::InsecureServerCredentials(), ports.back().get());
            self.listening.push_back(address);
        } else if (address.compare(0, 6, "tcp://") == 0) {
            grpc::SslServerCredentialsOptions tls(
                config.tlsClientCaPem.empty() ? GRPC_SSL_DONT_REQUEST_CLIENT_CERTIFICATE
                                              : GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY);
            tls.pem_root_certs = config.tlsClientCaPem;
            tls.pem_key_cert_pairs.push_back({config.tlsKeyPem, config.tlsCertPem});
            ports.emplace_back(new int(0));
            builder.AddListeningPort(address.substr(6), grpc::SslServerCredentials(tls), ports.back().get());
            self.listening.push_back(address);
        } else {
            error = "api.grpc: \"" + address + "\" is neither unix:<path> nor tcp://<host>:<port>";
            return false;
        }
    }
    builder.RegisterService(self.system.get());
    builder.RegisterService(self.authority.get());
    if (self.messages) builder.RegisterService(self.messages.get());
    if (self.connections) builder.RegisterService(self.connections.get());
    builder.RegisterService(self.admin.get());
    builder.RegisterService(self.sparkplug.get());
    builder.RegisterService(self.kafka.get());
    self.server = builder.BuildAndStart();
    if (!self.server) {
        error = "the Application API could not listen on every address (in use, or no permission?)";
        return false;
    }
    for (size_t index = 0; index < ports.size(); index++) {
        if (!ports[index]) continue;
        const std::string& address = self.listening[index];
        const size_t colon = address.rfind(':');
        if (*ports[index] == 0) {
            error = "api.grpc: could not listen on " + address;
            stop();
            return false;
        }
        self.listening[index] = address.substr(0, colon + 1) + std::to_string(*ports[index]);
    }
    // Only its own user and group: the file is the lock on the local socket.
#if !defined(_WIN32)
    for (const std::string& path : self.sockets) ::chmod(path.c_str(), 0660);
#endif
    return true;
}

void ApiServer::stop() {
    Impl& self = *_impl;
    if (self.server) {
        self.server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
        self.server->Wait();
        self.server.reset();
    }
    if (self.senders) self.senders->stop();
    for (const std::string& path : self.sockets) std::remove(path.c_str());
    self.sockets.clear();
}

const std::vector<std::string>& ApiServer::listening() const { return _impl->listening; }

std::string ApiServer::libraryVersion() { return grpc::Version(); }

// =============================================================================
// THE REST SURFACE: the same calls, as JSON over HTTP
// =============================================================================

namespace {

std::string percentDecoded(const std::string& in) {
    std::string out;
    for (size_t i = 0; i < in.size(); i++) {
        if (in[i] == '%' && i + 2 < in.size() && std::isxdigit((unsigned char)in[i + 1]) &&
            std::isxdigit((unsigned char)in[i + 2])) {
            out.push_back((char)std::stoi(in.substr(i + 1, 2), nullptr, 16));
            i += 2;
        } else if (in[i] == '+') {
            out.push_back(' ');
        } else {
            out.push_back(in[i]);
        }
    }
    return out;
}

std::map<std::string, std::string> queryOf(const std::string& query) {
    std::map<std::string, std::string> out;
    size_t at = 0;
    while (at < query.size()) {
        size_t end = query.find('&', at);
        if (end == std::string::npos) end = query.size();
        const std::string pair = query.substr(at, end - at);
        const size_t equals = pair.find('=');
        if (equals == std::string::npos) out[percentDecoded(pair)] = "true";
        else out[percentDecoded(pair.substr(0, equals))] = percentDecoded(pair.substr(equals + 1));
        at = end + 1;
    }
    return out;
}

// As grpc-gateway maps them.
int httpOf(grpc::StatusCode code) {
    switch (code) {
    case grpc::StatusCode::OK: return 200;
    case grpc::StatusCode::INVALID_ARGUMENT:
    case grpc::StatusCode::FAILED_PRECONDITION:
    case grpc::StatusCode::OUT_OF_RANGE: return 400;
    case grpc::StatusCode::UNAUTHENTICATED: return 401;
    case grpc::StatusCode::PERMISSION_DENIED: return 403;
    case grpc::StatusCode::NOT_FOUND: return 404;
    case grpc::StatusCode::ALREADY_EXISTS:
    case grpc::StatusCode::ABORTED: return 409;
    case grpc::StatusCode::RESOURCE_EXHAUSTED: return 429;
    case grpc::StatusCode::UNIMPLEMENTED: return 501;
    case grpc::StatusCode::UNAVAILABLE: return 503;
    case grpc::StatusCode::DEADLINE_EXCEEDED: return 504;
    default: return 500;
    }
}

std::string errorBody(int code, const std::string& message) {
    json::Object o;
    o.add("code", (long long)code).add("message", message);
    return o.str();
}

std::string jsonOf(const google::protobuf::Message& message) {
    google::protobuf::util::JsonPrintOptions options;
    // Renamed in protobuf 26 (C++ 5.26): the same switch, every field shown.
#if (defined(PROTOBUF_VERSION) && PROTOBUF_VERSION >= 5026000) || \
    (defined(GOOGLE_PROTOBUF_VERSION) && GOOGLE_PROTOBUF_VERSION >= 5026000)
    options.always_print_fields_with_no_presence = true;
#else
    options.always_print_primitive_fields = true;
#endif
    std::string out;
    google::protobuf::util::MessageToJsonString(message, &out, options);
    return out;
}

bool parsed(const std::string& body, google::protobuf::Message& message, std::string& error) {
    if (body.empty()) return true;
    google::protobuf::util::JsonParseOptions options;
    options.ignore_unknown_fields = false;
    const auto status = google::protobuf::util::JsonStringToMessage(body, &message, options);
    if (status.ok()) return true;
    error = std::string(status.message());
    return false;
}

// One call, waited for. The request and the answer are held by whoever lets go
// last - this thread, or a call that answers after the wait gave up on it.
struct RestCall {
    std::mutex lock;
    std::condition_variable answered;
    bool finished = false;
    grpc::Status status;
    std::shared_ptr<google::protobuf::Message> request, reply;
};

grpc::Status waited(std::shared_ptr<google::protobuf::Message> request,
                    std::shared_ptr<google::protobuf::Message> reply, std::function<void(Done)> call) {
    std::shared_ptr<RestCall> state(new RestCall());
    state->request = request;
    state->reply = reply;
    call([state](const grpc::Status& status) {
        std::lock_guard<std::mutex> guard(state->lock);
        state->status = status;
        state->finished = true;
        state->answered.notify_all();
    });
    std::unique_lock<std::mutex> guard(state->lock);
    if (!state->answered.wait_for(guard, std::chrono::seconds(10), [&] { return state->finished; })) {
        return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "no answer in time");
    }
    return state->status;
}

template <typename T>
std::shared_ptr<T> made() { return std::make_shared<T>(); }

} // namespace

int ApiServer::rest(const std::string& method, const std::string& target, const std::string& authorization,
                    const std::string& body, std::string& response) {
    Impl& self = *_impl;
    if (!self.core) {
        response = errorBody(503, "the Application API is not running");
        return 503;
    }
    if (!self.config.token.empty() && !sameSecret(authorization, "Bearer " + self.config.token)) {
        response = errorBody(401, "this call needs \"Authorization: Bearer <token>\" (api.token)");
        return 401;
    }
    const size_t mark = target.find('?');
    const std::string path = target.substr(0, mark);
    std::map<std::string, std::string> query = queryOf(mark == std::string::npos ? "" : target.substr(mark + 1));
    auto number = [&](const char* key) { return (uint32_t)std::strtoul(query[key].c_str(), nullptr, 10); };
    if (path.compare(0, 4, "/v1/") != 0) {
        response = errorBody(404, "the REST surface is under /v1/");
        return 404;
    }
    // "<collection>/<name>[:verb]", the name percent-decoded (a login may hold '/').
    const std::string rest = path.substr(4);
    const size_t slash = rest.find('/');
    std::string collection = rest.substr(0, slash);
    std::string name = slash == std::string::npos ? "" : rest.substr(slash + 1);
    std::string verb;
    // "<collection>:verb", with no name: settings:check.
    if (slash == std::string::npos && collection.find(':') != std::string::npos) {
        name = collection.substr(collection.find(':'));
        collection = collection.substr(0, collection.find(':'));
    }
    const size_t colon = name.rfind(':');
    if (colon != std::string::npos) {
        verb = name.substr(colon + 1);
        name = name.substr(0, colon);
    }
    name = percentDecoded(name);
    AdminCore* core = self.core.get();
    std::string error;
    grpc::Status status = grpc::Status(grpc::StatusCode::NOT_FOUND, "no such call: " + method + " " + path);
    std::shared_ptr<google::protobuf::Message> reply;
    // An answer made here, at once.
    auto answer = [&](std::shared_ptr<google::protobuf::Message> out, const grpc::Status& result) {
        reply = out;
        status = result;
    };
    // An answer the core gives, perhaps on another thread.
    auto run = [&](std::shared_ptr<google::protobuf::Message> request, std::shared_ptr<google::protobuf::Message> out,
                   std::function<void(Done)> call) {
        reply = out;
        status = waited(request, out, call);
    };
    // A body parsed into `request`, or false with the status said.
    auto read = [&](google::protobuf::Message& request) {
        if (parsed(body, request, error)) return true;
        status = grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, error);
        return false;
    };

    if (collection == "logins") {
        if (method == "GET" && name.empty()) {
            auto r = made<v1::ListRequest>();
            r->set_prefix(query["prefix"]);
            r->set_page_size(number("pageSize"));
            r->set_page_token(query["pageToken"]);
            auto out = made<v1::ListLoginsReply>();
            run(r, out, [=](Done done) { core->listLogins(*r, out.get(), done); });
        } else if (method == "GET") {
            auto out = made<v1::Login>();
            run(nullptr, out, [=](Done done) { core->getLogin(name, out.get(), done); });
        } else if (method == "PUT") {
            auto r = made<v1::PutLoginRequest>();
            if (read(*r)) {
                r->mutable_login()->set_name(name);
                auto out = made<v1::PutLoginReply>();
                run(r, out, [=](Done done) { core->putLogin(*r, out.get(), done); });
            }
        } else if (method == "DELETE") {
            auto out = made<v1::DeleteReply>();
            run(nullptr, out, [=](Done done) { core->deleteLogin(name, out.get(), done); });
        } else if (method == "POST" && verb == "reset") {
            auto out = made<v1::PutLoginReply>();
            run(nullptr, out, [=](Done done) { core->resetLogin(name, out.get(), done); });
        } else if (method == "POST" && verb == "kick") {
            auto r = made<v1::KickRequest>();
            if (read(*r)) {
                r->set_login(name);
                auto out = made<v1::KickReply>();
                run(r, out, [=](Done done) { core->kick(*r, out.get(), done); });
            }
        }
    } else if (collection == "keys") {
        if (method == "GET") {
            auto out = made<v1::ListKeysReply>();
            run(nullptr, out, [=](Done done) { core->listKeys(out.get(), done); });
        } else if (method == "PUT") {
            auto r = made<v1::SiteKey>();
            if (read(*r)) {
                r->set_name(name);
                auto out = made<v1::PutKeyReply>();
                run(r, out, [=](Done done) { core->putKey(*r, out.get(), done); });
            }
        } else if (method == "DELETE") {
            auto out = made<v1::DeleteReply>();
            run(nullptr, out, [=](Done done) { core->deleteKey(name, out.get(), done); });
        }
    } else if (collection == "sessions") {
        if (method == "GET") {
            auto r = made<v1::ListSessionsRequest>();
            r->set_client_id_prefix(query["clientIdPrefix"]);
            r->set_login(query["login"]);
            r->set_connected_only(query["connectedOnly"] == "true");
            r->set_page_size(number("pageSize"));
            r->set_page_token(query["pageToken"]);
            auto out = made<v1::ListSessionsReply>();
            run(r, out, [=](Done done) { core->listSessions(*r, out.get(), done); });
        } else if (method == "POST" && verb == "kick") {
            auto r = made<v1::KickRequest>();
            if (read(*r)) {
                r->set_client_id(name);
                auto out = made<v1::KickReply>();
                run(r, out, [=](Done done) { core->kick(*r, out.get(), done); });
            }
        }
    } else if (collection == "retained") {
        if (method == "GET") {
            auto r = made<v1::ListRetainedRequest>();
            r->set_filter(query["filter"]);
            r->set_payloads(query["payloads"] == "true");
            r->set_page_size(number("pageSize"));
            r->set_page_token(query["pageToken"]);
            auto out = made<v1::ListRetainedReply>();
            run(r, out, [=](Done done) { core->listRetained(*r, out.get(), done); });
        } else if (method == "DELETE") {
            auto r = made<v1::DeleteRetainedRequest>();
            r->set_filter(query["filter"]);
            auto out = made<v1::DeleteReply>();
            run(r, out, [=](Done done) { core->deleteRetained(*r, out.get(), done); });
        }
    } else if (collection == "listeners") {
        if (method == "GET" && name.empty()) {
            auto out = made<v1::Listeners>();
            run(nullptr, out, [=](Done done) { core->listeners(out.get(), done); });
        } else if (method == "PUT" && name == "tls") {
            auto r = made<v1::ServerTls>();
            if (read(*r)) {
                auto out = made<v1::Listeners>();
                run(r, out, [=](Done done) { core->putTls(*r, out.get(), done); });
            }
        } else if ((method == "PUT" || method == "PATCH") && name.empty()) {
            auto r = made<v1::ListenersChange>();
            if (read(*r)) {
                auto out = made<v1::Listeners>();
                run(r, out, [=](Done done) { core->putListeners(*r, out.get(), done); });
            }
        }
    } else if (collection == "settings") {
        if (method == "GET" && name.empty() && verb.empty()) {
            auto out = made<v1::Settings>();
            run(nullptr, out, [=](Done done) { core->getSettings(out.get(), done); });
        } else {
            const char* command = method == "PATCH" && verb.empty()             ? "config.set"
                                  : method == "PUT" && verb.empty()             ? "config.apply"
                                  : method == "POST" && verb == "check"         ? "config.check"
                                  : method == "POST" && verb == "reset"         ? "config.reset"
                                                                                : nullptr;
            auto r = made<v1::SettingsChange>();
            if (command != nullptr && name.empty() && (body.empty() || read(*r))) {
                auto out = made<v1::SettingsResult>();
                const std::string which = command;
                run(r, out, [=](Done done) { core->changeSettings(which, *r, out.get(), done); });
            }
        }
    } else if (collection == "stats" && method == "GET") {
        auto out = made<v1::StatsReply>();
        run(nullptr, out, [=](Done done) { core->stats(out.get(), done); });
    } else if (collection == "health" && method == "GET") {
        response = "{\"status\":\"SERVING\"}";
        return 200;
    } else if (collection == "connections" && self.services.connections) {
        AppConnections& connections = *self.services.connections;
        const grpc::Status missing(grpc::StatusCode::NOT_FOUND, "no connection \"" + name + "\"");
        if (method == "GET" && name.empty()) {
            auto out = made<v1::ListConnectionsReply>();
            for (const AppConnectionInfo& info : connections.list()) infoTo(info, *out->add_connections());
            answer(out, grpc::Status::OK);
        } else if (method == "GET") {
            AppConnectionInfo info;
            auto out = made<v1::ConnectionInfo>();
            const bool found = connections.get(name, info);
            if (found) infoTo(info, *out);
            answer(out, found ? grpc::Status::OK : missing);
        } else if (method == "POST" && verb == "reconnect") {
            v1::ReconnectRequest r;
            if (body.empty() || read(r)) {
                AppPublish will;
                const bool hasWill = r.has_will() && !r.will().topic().empty();
                if (hasWill) will = messageOf(r.will());
                AppConnectionInfo info;
                auto out = made<v1::ConnectionInfo>();
                const bool done = connections.reconnect(name, hasWill ? &will : nullptr, &info, error);
                if (done) infoTo(info, *out);
                answer(out, done ? grpc::Status::OK : grpc::Status(grpc::StatusCode::NOT_FOUND, error));
            }
        } else if (method == "PUT") {
            v1::ConnectionSpec r;
            if (read(r)) {
                r.set_id(name);
                AppConnectionInfo info;
                auto out = made<v1::ConnectionInfo>();
                const bool put = connections.put(specOf(r), &info, error);
                if (put) infoTo(info, *out);
                answer(out, put ? grpc::Status::OK : putRefused(connections, r, error));
            }
        } else if (method == "DELETE") {
            answer(made<v1::DeleteConnectionReply>(), connections.remove(name) ? grpc::Status::OK : missing);
        }
    } else if (collection == "backups" && method == "POST" && name.empty()) {
        auto r = made<v1::BackupRequest>();
        if (body.empty() || read(*r)) {
            auto out = made<v1::BackupReply>();
            run(r, out, [=](Done done) { core->backup(*r, out.get(), done); });
        }
    } else if (collection == "log" && name.empty() && method == "GET") {
        auto r = made<v1::ListLogRequest>();
        r->set_client_id(query["clientId"]);
        r->set_login(query["login"]);
        if (!query["kinds"].empty()) r->add_kinds(query["kinds"]);
        r->set_since_ms(std::strtoll(query["sinceMs"].c_str(), nullptr, 10));
        r->set_until_ms(std::strtoll(query["untilMs"].c_str(), nullptr, 10));
        r->set_page_size(number("pageSize"));
        r->set_page_token(query["pageToken"]);
        if (!query["afterId"].empty()) r->set_after_id(std::strtoull(query["afterId"].c_str(), nullptr, 10));
        auto out = made<v1::ListLogReply>();
        run(r, out, [=](Done done) { core->listLog(*r, out.get(), done); });
    } else if (collection == "events" && name.empty() && (method == "GET" || method == "PUT")) {
        if (method == "GET") {
            auto out = made<v1::EventsSetting>();
            run(nullptr, out, [=](Done done) { core->getEvents(out.get(), done); });
        } else {
            auto r = made<v1::EventsSetting>();
            if (read(*r)) {
                auto out = made<v1::EventsSetting>();
                run(r, out, [=](Done done) { core->putEvents(*r, out.get(), done); });
            }
        }
    } else if (collection == "kafka-clusters" || collection == "kafka-mappings" || collection == "kafka-status") {
        KafkaControl* kafka = self.services.kafka;
        if (kafka == nullptr || !kafka->available()) {
            answer(made<v1::Empty>(), kafka_calls::kNoKafka);
        } else if (collection == "kafka-status" && method == "GET") {
            auto out = made<v1::KafkaStatus>();
            answer(out, kafka_calls::status(*kafka, *out));
        } else if (collection == "kafka-clusters") {
            if (method == "GET" && name.empty()) {
                auto out = made<v1::KafkaClusterList>();
                answer(out, kafka_calls::listClusters(*kafka, *out));
            } else if (method == "GET") {
                auto out = made<v1::KafkaCluster>();
                answer(out, kafka_calls::getCluster(*kafka, name, *out));
            } else if (method == "PUT") {
                v1::KafkaCluster r;
                if (read(r)) {
                    r.set_id(name);
                    auto out = made<v1::KafkaCluster>();
                    answer(out, kafka_calls::putCluster(*kafka, r, *out));
                }
            } else if (method == "DELETE") {
                answer(made<v1::Empty>(), kafka_calls::deleteCluster(*kafka, name));
            }
        } else if (collection == "kafka-mappings") {
            if (method == "GET" && name.empty()) {
                auto out = made<v1::KafkaMappingList>();
                answer(out, kafka_calls::listMappings(*kafka, *out));
            } else if (method == "GET") {
                auto out = made<v1::KafkaMapping>();
                answer(out, kafka_calls::getMapping(*kafka, name, *out));
            } else if (method == "PUT") {
                v1::KafkaMapping r;
                if (read(r)) {
                    r.set_id(name);
                    auto out = made<v1::KafkaMapping>();
                    answer(out, kafka_calls::putMapping(*kafka, r, *out));
                }
            } else if (method == "DELETE") {
                answer(made<v1::Empty>(), kafka_calls::deleteMapping(*kafka, name));
            }
        }
    } else if (collection == "groups" && self.services.messages) {
        AppHub& hub = *self.services.messages;
        if (method == "GET") {
            auto out = made<v1::ListGroupsReply>();
            for (const AppGroupInfo& info : hub.groups()) groupTo(info, *out->add_groups());
            answer(out, grpc::Status::OK);
        } else if (method == "DELETE") {
            uint64_t discarded = 0;
            auto out = made<v1::DeleteGroupReply>();
            const bool deleted = hub.deleteGroup(name, query["connection"], &discarded, &error);
            out->set_discarded(discarded);
            answer(out, deleted ? grpc::Status::OK : grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, error));
        }
    } else if (collection == "publish" && method == "POST" && self.services.messages) {
        auto r = made<v1::PublishRequest>();
        if (read(*r)) {
            std::string encodeError;
            const AppPublish message = publishOf(*r, &encodeError);
            if (!encodeError.empty()) {
                status = grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, encodeError);
            } else {
                auto out = made<v1::PublishReply>();
                AppHub* hub = self.services.messages;
                run(r, out, [=](Done done) {
                    hub->publish(message, [r, out, done](const AppPublishResult& result) {
                        resultTo(result, r->request_id(), *out);
                        done(grpc::Status::OK);
                    });
                });
            }
        }
    }

    const int code = httpOf(status.error_code());
    response = status.ok() && reply ? jsonOf(*reply) : errorBody(code, status.error_message());
    return code;
}
