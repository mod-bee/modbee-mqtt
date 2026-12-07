// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "Authority.h"
#include <iterator>
#include <fstream>

#include <algorithm>
#include "ServerOs.h"

#include "AuthHash.h"
#include "TopicRules.h"
#include "MqttTopic.h"

#include <cstring>
#include <list>

#include "WakeSignal.h"

namespace {

typedef std::chrono::steady_clock Clock;

std::string text(const MqttSpan& span) {
    return span.length ? std::string((const char*)span.data, span.length) : std::string();
}

MqttSpan spanOf(const std::string& s) {
    MqttSpan span;
    span.data = (const uint8_t*)s.data();
    span.length = (uint32_t)s.size();
    return span;
}

// The server's own requests: an admin's only.
bool isAdminTopic(const std::string& topic) {
    static const char kAdmin[] = "$modbee/admin";
    const size_t n = sizeof kAdmin - 1;
    return topic.compare(0, n, kAdmin) == 0 && (topic.size() == n || topic[n] == '/');
}

uint8_t reasonFor(AuthorityRefusal refusal) {
    switch (refusal) {
    case AuthorityRefusal::BadCredentials: return MQ_REASON_BAD_USER_NAME_OR_PASSWORD;
    case AuthorityRefusal::Banned: return MQ_REASON_BANNED;
    case AuthorityRefusal::Quota: return MQ_REASON_QUOTA_EXCEEDED;
    case AuthorityRefusal::Unavailable: return MQ_REASON_SERVER_UNAVAILABLE;
    case AuthorityRefusal::Busy: return MQ_REASON_SERVER_BUSY;
    case AuthorityRefusal::NotAuthorized: break;
    }
    return MQ_REASON_NOT_AUTHORIZED;
}

// What a 5.0 client is told when its login is revoked: a code DISCONNECT may
// carry [V5:3.14.2.1], so "banned" and "bad credentials" are 0x87 there.
uint8_t disconnectReasonFor(AuthorityRefusal refusal) {
    switch (refusal) {
    case AuthorityRefusal::Quota: return MQ_REASON_QUOTA_EXCEEDED;
    case AuthorityRefusal::Unavailable: return MQ_REASON_SERVER_BUSY;
    case AuthorityRefusal::Busy: return MQ_REASON_SERVER_BUSY;
    default: break;
    }
    return MQ_REASON_NOT_AUTHORIZED;
}

// --- The rules, as they apply to one session ---

// What a session carries (MqttBrokerRequest::context): its scope's rules with
// its own ${username} and ${clientid} put in, once, at its CONNECT - so a
// PUBLISH matches and never builds a string. A rule whose value cannot be put
// in grants nothing and is left out (expand()).
struct SessionGrant {
    std::shared_ptr<const AuthorityScope> scope;
    std::vector<std::string> publish, subscribe, subscribeWide, deny;
};

std::vector<std::string> expanded(const std::vector<std::string>& rules, const std::string& user,
                                  const std::string& client) {
    std::vector<std::string> out;
    out.reserve(rules.size());
    std::string one;
    for (const std::string& rule : rules) {
        if (expand(rule, user, client, one)) out.push_back(one);
    }
    return out;
}

std::shared_ptr<const SessionGrant> grantFor(const std::shared_ptr<const AuthorityScope>& scope,
                                             const std::string& user, const std::string& client) {
    std::shared_ptr<SessionGrant> grant(new SessionGrant());
    grant->scope = scope;
    if (scope->templated) {
        grant->publish = expanded(scope->publish, user, client);
        grant->subscribe = expanded(scope->subscribe, user, client);
        grant->subscribeWide = expanded(scope->subscribeWide, user, client);
        grant->deny = expanded(scope->deny, user, client);
    } else {
        grant->publish = scope->publish;
        grant->subscribe = scope->subscribe;
        grant->subscribeWide = scope->subscribeWide;
        grant->deny = scope->deny;
    }
    return grant;
}

bool anyMatches(const std::vector<std::string>& rules, const std::string& topic) {
    const MqttSpan name = spanOf(topic);
    for (const std::string& filter : rules) {
        if (mq_topicMatches(spanOf(filter), name)) return true;
    }
    return false;
}

// A `$` filter is inside a rule only by naming it: a wildcard first level never
// reaches the `$` topics [MQTT-4.7.2-1].
bool anyCovers(const std::vector<std::string>& rules, const std::string& requested) {
    const bool dollar = !requested.empty() && requested[0] == '$';
    for (const std::string& filter : rules) {
        if (dollar && !filter.empty() && (filter[0] == '+' || filter[0] == '#')) continue;
        if (covers(filter, requested)) return true;
    }
    return false;
}

bool anyOverlaps(const std::vector<std::string>& rules, const std::string& requested) {
    const MqttSpan other = spanOf(requested);
    for (const std::string& filter : rules) {
        if (mq_filtersOverlap(spanOf(filter), other)) return true;
    }
    return false;
}

bool mayPublish(const SessionGrant& grant, const std::string& topic) {
    if (grant.scope->admin) return true;
    if (isAdminTopic(topic)) return false;
    if (grant.scope->everything) return topic.empty() || topic[0] != '$';
    if (anyMatches(grant.deny, topic)) return false;
    return anyMatches(grant.publish, topic);
}

bool mayReceive(const SessionGrant& grant, const std::string& topic) {
    if (grant.scope->admin) return true;
    if (isAdminTopic(topic)) return false;
    if (grant.scope->everything) return topic.empty() || topic[0] != '$';
    if (anyMatches(grant.deny, topic)) return false;
    return anyMatches(grant.subscribe, topic);
}

// Granted inside `subscribe` and clear of `deny`: delivered unchecked. Inside
// `subscribe` but touching `deny`, or inside `subscribeWide`: granted, every
// message through it asked about (narrow).
bool maySubscribe(const SessionGrant& grant, const MqttSpan& filter, bool& narrow) {
    narrow = false;
    MqttSpan share, inner = filter;
    if (mq_isSharedFilter(filter)) mq_splitSharedFilter(filter, share, inner);
    const std::string requested = text(inner);
    if (grant.scope->admin) return true;
    if (isAdminTopic(requested)) return false;
    if (grant.scope->everything) return requested.empty() || requested[0] != '$';
    if (anyCovers(grant.deny, requested)) return false;
    if (anyCovers(grant.subscribe, requested)) {
        narrow = anyOverlaps(grant.deny, requested);
        return true;
    }
    if (anyCovers(grant.subscribeWide, requested)) {
        narrow = true;
        return true;
    }
    return false;
}

// For MqttBroker::regrant: each session's own grant.
struct Regrant {
    std::shared_ptr<const AuthorityScope> scope;
};

std::shared_ptr<const void> regrantFor(void* context, const MqttBrokerSession& session) {
    return grantFor(static_cast<Regrant*>(context)->scope, session.userName, session.clientId());
}

} // namespace

std::string authorityTagOf(const void* context) {
    if (context == nullptr) return std::string();
    return static_cast<const SessionGrant*>(context)->scope->tag;
}

void AuthorityScope::settle() {
    templated = false;
    for (const std::vector<std::string>* rules : {&publish, &subscribe, &subscribeWide, &deny}) {
        for (const std::string& rule : *rules) {
            if (rule.find("${") != std::string::npos) templated = true;
        }
    }
}

// =============================================================================
// ONE SHARD: its kept decisions, and what the hub sends it
// =============================================================================

struct Authority::Command {
    enum Kind { Revoke, Regrant, Forget };
    Kind kind = Forget;
    std::string login, clientId;
    AuthorityRefusal reason = AuthorityRefusal::NotAuthorized;
    std::shared_ptr<const AuthorityScope> scope;
    uint32_t ttlSeconds = 0;
    std::atomic<size_t> remaining{0};
    std::mutex sum;
    AuthorityChange total;
    std::function<void(const AuthorityChange&)> done;
};

struct Authority::Shard {
    Authority* owner = nullptr;
    uint32_t index = 0;
    MqttBroker* broker = nullptr;
    WakeSignal waker;

    // --- The shard's own thread ---
    struct Kept {
        std::string login;               // the CONNECT's user name, for revoke and forget
        AuthorityDecision decision;      // allowed, or a refusal; never Unavailable
        // Revoke, Regrant and Forget name a login: the CONNECT's user name or
        // the one the decision gave the session (a certificate's login, say).
        // Kept under either, or a revoked login's allowance would still serve.
        bool belongsTo(const std::string& who) const {
            return who == login || (decision.hasLogin && who == decision.login);
        }
        Clock::time_point fresh;         // answered from without asking until
        Clock::time_point stale;         // allowed: still serves while the application is away
        std::list<std::string>::iterator place;
    };
    std::unordered_map<std::string, Kept> kept;
    std::list<std::string> order;        // most recently used first
    size_t capacity = 0;

    struct Outcome {
        bool unavailable = true;
        bool busy = false;               // with unavailable: the application said busy (0x89)
        AuthorityDecision decision;
        std::string key;
        std::string login;               // the CONNECT's user name
    };
    std::unordered_map<uint64_t, Outcome> answers;   // a parked CONNECT's answer, by ticket

    // --- From the hub and the gRPC threads ---
    std::mutex lock;
    std::vector<std::pair<uint64_t, Outcome>> arrivals;
    std::vector<std::shared_ptr<Command>> commands;

    void wake() {
        waker.signal();
    }

    void keep(const std::string& key, const std::string& login, const AuthorityDecision& decision,
              uint32_t staleForSeconds) {
        if (capacity == 0) return;
        const Clock::time_point now = Clock::now();
        const Clock::time_point fresh = now + std::chrono::seconds(decision.ttlSeconds);
        // A refusal is kept only as long as it said; an allowance also as a
        // stand-in while the application is away.
        if (!decision.allow && decision.ttlSeconds == 0) return;
        if (decision.allow && decision.ttlSeconds == 0 && staleForSeconds == 0) return;
        auto found = kept.find(key);
        if (found == kept.end()) {
            while (kept.size() >= capacity && !order.empty()) {
                kept.erase(order.back());
                order.pop_back();
            }
            order.push_front(key);
            found = kept.emplace(key, Kept()).first;
            found->second.place = order.begin();
        } else {
            order.splice(order.begin(), order, found->second.place);
        }
        Kept& entry = found->second;
        entry.login = login;
        entry.decision = decision;
        entry.fresh = fresh;
        entry.stale = decision.allow ? fresh + std::chrono::seconds(staleForSeconds) : fresh;
    }

    size_t forgetLogin(const std::string& login) {
        size_t count = 0;
        for (auto at = kept.begin(); at != kept.end();) {
            if (login.empty() || at->second.belongsTo(login)) {
                order.erase(at->second.place);
                at = kept.erase(at);
                count++;
            } else {
                ++at;
            }
        }
        return count;
    }
};

// =============================================================================
// THE EXTENSION
// =============================================================================

Authority::Authority(const AuthorityConfig& config) : _config(config) {
    std::memset(_salt, 0, sizeof _salt);
    std::shared_ptr<AuthorityScope> admin(new AuthorityScope());
    admin->admin = true;
    _adminScope = admin;
    std::shared_ptr<AuthorityScope> everything(new AuthorityScope());
    everything->everything = true;
    _everythingScope = everything;
}

Authority::~Authority() {
    {
        std::lock_guard<std::mutex> guard(_hub);
        _quit = true;
    }
    _tick.notify_all();
    if (_timer.joinable()) _timer.join();
    for (std::unique_ptr<Shard>& shard : _shards) {
        shard->waker.close();
    }
}

bool Authority::begin(size_t shards, std::string& error) {
    if (!auth::randomBytes(_salt, sizeof _salt)) {
        error = "authority: the kernel gave no random bytes";
        return false;
    }
    struct Load {
        Authority& self;
        ~Load() { self.load(); }               // once the shards exist
    } load{*this};
    _shards.clear();
    for (size_t index = 0; index < shards; index++) {
        std::unique_ptr<Shard> shard(new Shard());
        shard->owner = this;
        shard->index = (uint32_t)index;
        shard->capacity = shards ? (_config.cacheSize + shards - 1) / shards : 0;
        if (!shard->waker.open()) {
            error = "authority: could not create a wake-up descriptor";
            return false;
        }
        _shards.push_back(std::move(shard));
    }
    _timer = std::thread([this] { server_os::nameThisThread("mb-authority"); timeouts(); });
    return true;
}

void Authority::prepare(uint32_t shard, MqttBroker& broker) {
    if (shard >= _shards.size()) return;
    _shards[shard]->broker = &broker;
    broker.onAuthorise(&Authority::hook, _shards[shard].get());
}

int Authority::waitHandle(uint32_t shard) {
    return shard < _shards.size() ? _shards[shard]->waker.handle() : -1;
}

void Authority::stop(uint32_t, MqttBroker&) {}

// --- The permission hook ---------------------------------------------------

bool Authority::hook(void* context, const MqttBrokerRequest& request, uint8_t& reasonCode) {
    Shard& shard = *static_cast<Shard*>(context);
    Authority& self = *shard.owner;
    if (request.action == MqttBrokerAction::Connect) return self.connect(shard, request, reasonCode);

    reasonCode = MQ_REASON_NOT_AUTHORIZED;
    const SessionGrant* grant = static_cast<const SessionGrant*>(request.context);
    // A session with no decision behind it - one restored from before a
    // restart, not yet back - may do nothing until it CONNECTs again.
    if (grant == nullptr) return false;
    switch (request.action) {
    case MqttBrokerAction::Publish:
        return mayPublish(*grant, text(request.topic));
    case MqttBrokerAction::Subscribe: {
        bool narrow = false;
        const bool ok = maySubscribe(*grant, request.topic, narrow);
        if (request.narrow) *request.narrow = narrow;
        return ok;
    }
    case MqttBrokerAction::Deliver:
        return mayReceive(*grant, text(request.topic));
    case MqttBrokerAction::Connect:
        break;
    }
    return false;
}

std::string Authority::keyOf(const MqttBrokerRequest& request) const {
    // Client id, user name, the password only as a salted hash - never kept in
    // clear - and the certificate: a different secret is a different question.
    std::string key = text(request.clientId);
    key.push_back('\0');
    key.push_back(request.userName.length ? '1' : '0');
    key += text(request.userName);
    key.push_back('\0');
    std::string salted((const char*)_salt, sizeof _salt);
    salted += text(request.password);
    uint8_t digest[32];
    auth::sha256((const uint8_t*)salted.data(), salted.size(), digest);
    key.append((const char*)digest, sizeof digest);
    key.push_back('\0');
    key += request.certificateFingerprint ? request.certificateFingerprint : "";
    // And where it came in: an answer for one listener is not one for another
    // (an application may admit a certificate only on its own named listener).
    key.push_back('\0');
    key.push_back(request.secure ? 'T' : 'P');
    key += request.listenerName ? request.listenerName : "";
    return key;
}

namespace {

bool apply(const MqttBrokerRequest& request, const AuthorityDecision& decision, uint8_t& reasonCode) {
    if (!decision.allow || !decision.scope) {
        reasonCode = reasonFor(decision.refusal);
        return false;
    }
    // ${username} is the session's login: the one the decision names, if any.
    if (request.setContext) {
        *request.setContext = grantFor(decision.scope, decision.hasLogin ? decision.login : text(request.userName),
                                       text(request.clientId));
    }
    if (decision.hasLogin && request.login) *request.login = decision.login;
    if (decision.replaceSession && request.replaceSession) *request.replaceSession = true;
    if (decision.scope->hasMaxSessions && request.sessionLimit) *request.sessionLimit = decision.scope->maxSessions;
    if (decision.scope->hasMaxRetained && request.retainedLimit) *request.retainedLimit = decision.scope->maxRetained;
    return true;
}

} // namespace

bool Authority::connect(Shard& shard, const MqttBrokerRequest& request, uint8_t& reasonCode) {
    const std::string user = text(request.userName);

    // THE CONFIGURATION'S OWN LOGINS: the application itself, the modbee
    // command. Never asked - an application cannot be the authority for the
    // login it needs to reach the server.
    if (request.userName.length != 0) {
        const std::string password = text(request.password);
        for (int admin = 1; admin >= 0; admin--) {
            for (const auto& fixed : admin ? _config.admins : _config.logins) {
                if (fixed.first != user) continue;
                if (fixed.second != password) {
                    reasonCode = MQ_REASON_BAD_USER_NAME_OR_PASSWORD;
                    return false;
                }
                if (request.setContext) *request.setContext = grantFor(admin ? _adminScope : _everythingScope, user, "");
                if (admin && request.sessionLimit) *request.sessionLimit = 0;
                if (admin && request.retainedLimit) *request.retainedLimit = 0;
                _fixed++;
                return true;
            }
        }
    }

    const std::string key = keyOf(request);
    const Clock::time_point now = Clock::now();

    // Nobody to ask, no answer in time, or too many waiting already: an
    // earlier answer still serves; without one, come back later.
    auto fromStale = [&](bool busy) {
        auto found = shard.kept.find(key);
        if (found != shard.kept.end() && found->second.decision.allow && now < found->second.stale) {
            _stale++;
            return apply(request, found->second.decision, reasonCode);
        }
        (busy ? _busy : _unavailable)++;
        reasonCode = busy ? MQ_REASON_SERVER_BUSY : MQ_REASON_SERVER_UNAVAILABLE;
        return false;
    };

    // Run again with its answer (retryConnect).
    if (request.ticket != 0) {
        auto answered = shard.answers.find(request.ticket);
        if (answered != shard.answers.end()) {
            Shard::Outcome outcome = std::move(answered->second);
            shard.answers.erase(answered);
            if (outcome.unavailable) return fromStale(outcome.busy);
            return apply(request, outcome.decision, reasonCode);
        }
    }

    auto found = shard.kept.find(key);
    if (found != shard.kept.end() && now < found->second.fresh) {
        shard.order.splice(shard.order.begin(), shard.order, found->second.place);
        _cached++;
        return apply(request, found->second.decision, reasonCode);
    }

    AuthorityQuestion question;
    question.clientId = text(request.clientId);
    question.hasUsername = request.userName.length != 0;
    question.username = user;
    question.hasPassword = request.password.length != 0;
    question.password = text(request.password);
    question.address = request.peerName ? request.peerName : "";
    question.protocol = (uint8_t)request.version;
    question.certificateName = request.certificateName ? request.certificateName : "";
    question.certificateFingerprint = request.certificateFingerprint ? request.certificateFingerprint : "";
    question.secure = request.secure;
    question.listenerName = request.listenerName ? request.listenerName : "";
    const Asked asked = request.defer ? ask(shard.index, request.ticket, key, question) : Asked::NobodyToAsk;
    if (asked == Asked::Yes) {
        *request.defer = true;
        _asked++;
        return false;
    }
    return fromStale(asked == Asked::Full);
}

// --- The hub ---------------------------------------------------------------

Authority::Instance* Authority::instanceOf(AuthorityStream* stream) {
    for (Instance& one : _streams) {
        if (one.stream == stream) return &one;
    }
    return nullptr;
}

// WAITING QUESTIONS TO INSTANCES WITH ROOM: a named listener's first (a
// gateway's link never waits behind a herd of devices on the main ports),
// then in the order they came; each instance asked in turn, never past its
// max-in-flight. One whose time ran out while it waited is never asked.
void Authority::dispatchLocked() {
    while (!_waitingFirst.empty() || !_waiting.empty()) {
        Instance* room = nullptr;
        for (size_t tries = 0; tries < _streams.size(); tries++) {
            Instance& one = _streams[_nextStream++ % _streams.size()];
            if (one.maxInFlight == 0 || one.inFlight < one.maxInFlight) {
                room = &one;
                break;
            }
        }
        if (room == nullptr) return;
        std::deque<uint64_t>& from = !_waitingFirst.empty() ? _waitingFirst : _waiting;
        const uint64_t id = from.front();
        from.pop_front();
        auto found = _pending.find(id);
        if (found == _pending.end() || found->second.on != nullptr) continue;   // gone, or asked already
        found->second.on = room->stream;
        room->inFlight++;
        room->stream->ask(found->second.question);
    }
}

Authority::Asked Authority::ask(uint32_t shard, uint64_t ticket, const std::string& key,
                                const AuthorityQuestion& question) {
    std::lock_guard<std::mutex> guard(_hub);
    if (_streams.empty()) return Asked::NobodyToAsk;
    // max-pending bounds what waits; a named listener's have a quarter more
    // beside it, so a herd that fills it cannot turn a gateway away.
    const bool first = !question.listenerName.empty();
    const size_t most = first ? _config.maxPending + _config.maxPending / 4 + 16 : _config.maxPending;
    if (_pending.size() >= most) return Asked::Full;
    Pending pending;
    pending.shard = shard;
    pending.ticket = ticket;
    pending.key = key;
    pending.question = question;
    pending.question.id = _nextId++;
    pending.askedAt = Clock::now();
    pending.deadline = pending.askedAt + std::chrono::milliseconds(_config.timeoutMs);
    const uint64_t id = pending.question.id;
    _pending.emplace(id, std::move(pending));
    (first ? _waitingFirst : _waiting).push_back(id);
    dispatchLocked();
    return Asked::Yes;
}

void Authority::answer(const Pending& pending, const AuthorityDecision* decision) {
    if (pending.shard >= _shards.size()) return;
    Shard& shard = *_shards[pending.shard];
    Shard::Outcome outcome;
    outcome.key = pending.key;
    outcome.login = pending.question.username;
    if (decision != nullptr && (decision->allow || (decision->refusal != AuthorityRefusal::Unavailable &&
                                                    decision->refusal != AuthorityRefusal::Busy))) {
        outcome.unavailable = false;
        outcome.decision = *decision;
    }
    // Busy: 0x89, never kept - an earlier answer still serves.
    outcome.busy = decision != nullptr && !decision->allow && decision->refusal == AuthorityRefusal::Busy;
    {
        std::lock_guard<std::mutex> guard(shard.lock);
        shard.arrivals.emplace_back(pending.ticket, std::move(outcome));
    }
    shard.wake();
}

void Authority::attach(AuthorityStream* stream, uint32_t maxInFlight) {
    std::lock_guard<std::mutex> guard(_hub);
    if (Instance* known = instanceOf(stream)) {
        known->maxInFlight = maxInFlight;
    } else {
        Instance one;
        one.stream = stream;
        one.maxInFlight = maxInFlight;
        _streams.push_back(one);
    }
    dispatchLocked();
}

void Authority::detach(AuthorityStream* stream) {
    std::vector<Pending> unanswered;
    {
        std::lock_guard<std::mutex> guard(_hub);
        bool known = false;
        for (size_t at = 0; at < _streams.size(); at++) {
            if (_streams[at].stream == stream) {
                _streams.erase(_streams.begin() + (long)at);
                known = true;
                break;
            }
        }
        if (!known) return;
        // What it was asked and did not answer is asked again of another
        // instance, once and first in line; with none, or asked twice
        // already, it is unavailable.
        for (auto at = _pending.begin(); at != _pending.end();) {
            Pending& pending = at->second;
            if (pending.on != stream) {
                ++at;
                continue;
            }
            if (!_streams.empty() && !pending.resent) {
                pending.resent = true;
                pending.on = nullptr;
                _waitingFirst.push_front(at->first);
                _resent++;
                ++at;
            } else {
                unanswered.push_back(std::move(pending));
                at = _pending.erase(at);
            }
        }
        if (_streams.empty()) {
            // Nobody left to ask what was waiting either.
            for (auto at = _pending.begin(); at != _pending.end();) {
                unanswered.push_back(std::move(at->second));
                at = _pending.erase(at);
            }
            _waitingFirst.clear();
            _waiting.clear();
        }
        dispatchLocked();
    }
    for (const Pending& pending : unanswered) answer(pending, nullptr);
}

void Authority::decided(AuthorityStream* from, const AuthorityDecision& decision) {
    Pending pending;
    {
        std::lock_guard<std::mutex> guard(_hub);
        auto found = _pending.find(decision.id);
        if (found == _pending.end()) return;     // late, withdrawn, or never asked
        pending = std::move(found->second);
        _pending.erase(found);
        if (Instance* one = instanceOf(pending.on ? pending.on : from)) {
            if (one->inFlight > 0) one->inFlight--;
        }
        const uint64_t us = (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - pending.askedAt).count();
        const uint32_t sample = (uint32_t)std::min<uint64_t>(us, 0xFFFFFFFFu);
        if (_latency.size() < 1024) {
            _latency.push_back(sample);
        } else {
            _latency[_latencyNext] = sample;
            _latencyNext = (_latencyNext + 1) % 1024;
        }
        dispatchLocked();
    }
    _answered++;
    if (!decision.allow && decision.refusal == AuthorityRefusal::Busy) _busyAnswers++;
    answer(pending, &decision);
}

void Authority::timeouts() {
    std::unique_lock<std::mutex> guard(_hub);
    while (!_quit) {
        _tick.wait_for(guard, std::chrono::milliseconds(10));
        if (_quit) break;
        const Clock::time_point now = Clock::now();
        std::vector<Pending> expired;
        for (auto at = _pending.begin(); at != _pending.end();) {
            if (at->second.deadline <= now) {
                Pending& pending = at->second;
                if (pending.on != nullptr) {
                    // Asked, and no answer is waited for now: its instance
                    // is told, so the work can be skipped.
                    if (Instance* one = instanceOf(pending.on)) {
                        if (one->inFlight > 0) one->inFlight--;
                        one->stream->withdraw(at->first);
                    }
                    _withdrawn++;
                } else {
                    _expiredWaiting++;           // never asked: nothing to skip
                }
                expired.push_back(std::move(pending));
                at = _pending.erase(at);
            } else {
                ++at;
            }
        }
        if (expired.empty()) continue;
        dispatchLocked();
        guard.unlock();
        for (const Pending& pending : expired) {
            _timeouts++;
            answer(pending, nullptr);
        }
        guard.lock();
    }
}

// --- On each shard's thread ------------------------------------------------

void Authority::service(uint32_t index, MqttBroker& broker) {
    if (index >= _shards.size()) return;
    Shard& shard = *_shards[index];
    shard.waker.drain();

    std::vector<std::pair<uint64_t, Shard::Outcome>> arrivals;
    std::vector<std::shared_ptr<Command>> commands;
    {
        std::lock_guard<std::mutex> guard(shard.lock);
        arrivals.swap(shard.arrivals);
        commands.swap(shard.commands);
    }

    for (auto& arrival : arrivals) {
        Shard::Outcome& outcome = arrival.second;
        if (!outcome.unavailable) {
            shard.keep(outcome.key, outcome.login, outcome.decision, _config.staleForSeconds);
        }
        const uint64_t ticket = arrival.first;
        shard.answers[ticket] = std::move(outcome);
        // Gone meanwhile: its answer is kept, for when it comes back.
        if (!broker.retryConnect(ticket)) shard.answers.erase(ticket);
    }

    for (const std::shared_ptr<Command>& command : commands) {
        AuthorityChange change;
        switch (command->kind) {
        case Command::Revoke:
            change.forgotten = shard.forgetLogin(command->login);
            change.closed = broker.disconnectUser(spanOf(command->login), disconnectReasonFor(command->reason));
            break;
        case Command::Regrant: {
            size_t removed = 0;
            Regrant made;
            made.scope = command->scope;
            change.sessions = broker.regrant(spanOf(command->login), spanOf(command->clientId),
                                             &regrantFor, &made, &removed);
            change.removed = removed;
            for (auto& entry : shard.kept) {
                if (!entry.second.belongsTo(command->login) || !entry.second.decision.allow) continue;
                entry.second.decision.scope = command->scope;
                entry.second.fresh = Clock::now() + std::chrono::seconds(command->ttlSeconds);
                entry.second.stale = entry.second.fresh + std::chrono::seconds(_config.staleForSeconds);
            }
            break;
        }
        case Command::Forget:
            change.forgotten = shard.forgetLogin(command->login);
            break;
        }
        {
            std::lock_guard<std::mutex> guard(command->sum);
            command->total.closed += change.closed;
            command->total.sessions += change.sessions;
            command->total.removed += change.removed;
            command->total.forgotten += change.forgotten;
        }
        if (command->remaining.fetch_sub(1) == 1 && command->done) command->done(command->total);
    }
}

void Authority::broadcast(std::shared_ptr<Command> command) {
    if (_shards.empty()) {
        if (command->done) command->done(command->total);
        return;
    }
    command->remaining = _shards.size();
    for (std::unique_ptr<Shard>& shard : _shards) {
        {
            std::lock_guard<std::mutex> guard(shard->lock);
            shard->commands.push_back(command);
        }
        shard->wake();
    }
}

void Authority::revoke(const std::string& login, AuthorityRefusal reason,
                       std::function<void(const AuthorityChange&)> done) {
    std::shared_ptr<Command> command(new Command());
    command->kind = Command::Revoke;
    command->login = login;
    command->reason = reason;
    command->done = std::move(done);
    broadcast(command);
}

void Authority::regrant(const std::string& login, const std::string& clientId,
                        std::shared_ptr<const AuthorityScope> scope, uint32_t ttlSeconds,
                        std::function<void(const AuthorityChange&)> done) {
    std::shared_ptr<Command> command(new Command());
    command->kind = Command::Regrant;
    command->login = login;
    command->clientId = clientId;
    command->scope = std::move(scope);
    command->ttlSeconds = ttlSeconds;
    command->done = std::move(done);
    broadcast(command);
}

void Authority::forget(const std::string& login, std::function<void(const AuthorityChange&)> done) {
    std::shared_ptr<Command> command(new Command());
    command->kind = Command::Forget;
    command->login = login;
    command->done = std::move(done);
    broadcast(command);
}

// =============================================================================
// THE ANSWERS KEPT, ACROSS A RESTART (AuthorityConfig::keepFile)
// =============================================================================
// "MBAK1", the salt (the keys hold the passwords' hashes salted with it), when
// it was written (UTC ms), then each answer: its key, login, decision, scope,
// and the milliseconds it had left fresh and stale. Read back less the time
// the server was down; one with nothing left is dropped. Binary and 0600: it
// holds salted password hashes.

namespace {

void putU32(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; i++) out.push_back((char)(v >> (8 * i)));
}
void putU64(std::string& out, uint64_t v) {
    for (int i = 0; i < 8; i++) out.push_back((char)(v >> (8 * i)));
}
void putText(std::string& out, const std::string& v) {
    putU32(out, (uint32_t)v.size());
    out += v;
}
void putList(std::string& out, const std::vector<std::string>& v) {
    putU32(out, (uint32_t)v.size());
    for (const std::string& one : v) putText(out, one);
}

struct Reader {
    const std::string& in;
    size_t at = 0;
    bool ok = true;
    uint64_t number(int bytes) {
        if (at + (size_t)bytes > in.size()) {
            ok = false;
            return 0;
        }
        uint64_t v = 0;
        for (int i = 0; i < bytes; i++) v |= (uint64_t)(uint8_t)in[at + (size_t)i] << (8 * i);
        at += (size_t)bytes;
        return v;
    }
    std::string text() {
        const uint32_t n = (uint32_t)number(4);
        if (!ok || at + n > in.size()) {
            ok = false;
            return std::string();
        }
        std::string v = in.substr(at, n);
        at += n;
        return v;
    }
    std::vector<std::string> list() {
        const uint32_t n = (uint32_t)number(4);
        std::vector<std::string> v;
        for (uint32_t i = 0; i < n && ok; i++) v.push_back(text());
        return v;
    }
};

int64_t utcNowMs() {
    return (int64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

}  // namespace

bool Authority::save(std::string& error) {
    if (_config.keepFile.empty()) return true;
    const Clock::time_point now = Clock::now();
    std::string out = "MBAK1";
    out.append((const char*)_salt, sizeof _salt);
    putU64(out, (uint64_t)utcNowMs());
    uint64_t count = 0;
    std::string entries;
    for (const std::unique_ptr<Shard>& shard : _shards) {
        // Least recently used first: read back in this order, the newest end up first.
        for (auto it = shard->order.rbegin(); it != shard->order.rend(); ++it) {
            auto found = shard->kept.find(*it);
            if (found == shard->kept.end()) continue;
            const Shard::Kept& k = found->second;
            if (k.stale <= now) continue;
            const AuthorityDecision& d = k.decision;
            putText(entries, found->first);
            putText(entries, k.login);
            entries.push_back(d.allow ? 1 : 0);
            entries.push_back((char)d.refusal);
            putU32(entries, d.ttlSeconds);
            entries.push_back(d.hasLogin ? 1 : 0);
            putText(entries, d.login);
            entries.push_back(d.replaceSession ? 1 : 0);
            const bool scoped = d.scope != nullptr;
            entries.push_back(scoped ? 1 : 0);
            if (scoped) {
                const AuthorityScope& sc = *d.scope;
                putList(entries, sc.publish);
                putList(entries, sc.subscribe);
                putList(entries, sc.subscribeWide);
                putList(entries, sc.deny);
                entries.push_back(sc.hasMaxSessions ? 1 : 0);
                putU32(entries, sc.maxSessions);
                entries.push_back(sc.hasMaxRetained ? 1 : 0);
                putU32(entries, sc.maxRetained);
                putText(entries, sc.tag);
            }
            const auto left = [&](Clock::time_point t) {
                return (uint64_t)std::max<int64_t>(
                    0, (int64_t)std::chrono::duration_cast<std::chrono::milliseconds>(t - now).count());
            };
            putU64(entries, left(k.fresh));
            putU64(entries, left(k.stale));
            count++;
        }
    }
    putU64(out, count);
    out += entries;
    return server_os::writeFileAtomically(_config.keepFile, out, error, 0600);
}

void Authority::load() {
    if (_config.keepFile.empty() || _shards.empty()) return;
    std::ifstream file(_config.keepFile, std::ios::binary);
    if (!file) return;
    const std::string in((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    if (in.size() < 5 + sizeof _salt + 16 || in.compare(0, 5, "MBAK1") != 0) return;
    Reader r{in, 5};
    std::memcpy(_salt, in.data() + 5, sizeof _salt);
    r.at += sizeof _salt;
    const int64_t savedAt = (int64_t)r.number(8);
    const uint64_t count = r.number(8);
    const int64_t down = std::max<int64_t>(0, utcNowMs() - savedAt);
    const Clock::time_point now = Clock::now();
    for (uint64_t i = 0; i < count && r.ok; i++) {
        const std::string key = r.text();
        const std::string login = r.text();
        AuthorityDecision d;
        d.allow = r.number(1) != 0;
        d.refusal = (AuthorityRefusal)r.number(1);
        d.ttlSeconds = (uint32_t)r.number(4);
        d.hasLogin = r.number(1) != 0;
        d.login = r.text();
        d.replaceSession = r.number(1) != 0;
        if (r.number(1) != 0) {
            std::shared_ptr<AuthorityScope> sc(new AuthorityScope());
            sc->publish = r.list();
            sc->subscribe = r.list();
            sc->subscribeWide = r.list();
            sc->deny = r.list();
            sc->hasMaxSessions = r.number(1) != 0;
            sc->maxSessions = (uint32_t)r.number(4);
            sc->hasMaxRetained = r.number(1) != 0;
            sc->maxRetained = (uint32_t)r.number(4);
            sc->tag = r.text();
            sc->settle();
            d.scope = sc;
        }
        const int64_t fresh = (int64_t)r.number(8) - down;
        const int64_t stale = (int64_t)r.number(8) - down;
        if (!r.ok || stale <= 0) continue;
        // Its shard now: the client id leads the key (the shard count may have changed).
        const size_t end = key.find('\0');
        const std::string clientId = key.substr(0, end);
        const uint32_t owner =
            ShardedBroker::ownerOf((const uint8_t*)clientId.data(), clientId.size(), _shards.size());
        Shard& shard = *_shards[owner < _shards.size() ? owner : 0];
        if (shard.capacity == 0) continue;
        while (shard.kept.size() >= shard.capacity && !shard.order.empty()) {
            shard.kept.erase(shard.order.back());
            shard.order.pop_back();
        }
        auto placed = shard.kept.find(key);
        if (placed != shard.kept.end()) {
            shard.order.erase(placed->second.place);
            shard.kept.erase(placed);
        }
        shard.order.push_front(key);
        Shard::Kept& k = shard.kept[key];
        k.place = shard.order.begin();
        k.login = login;
        k.decision = d;
        k.fresh = now + std::chrono::milliseconds(std::max<int64_t>(0, fresh));
        k.stale = now + std::chrono::milliseconds(stale);
        _restored++;
    }
}

AuthorityStatus Authority::status() const {
    AuthorityStatus out;
    out.asked = _asked.load();
    out.answered = _answered.load();
    out.cached = _cached.load();
    out.stale = _stale.load();
    out.unavailable = _unavailable.load();
    out.timeouts = _timeouts.load();
    out.resent = _resent.load();
    out.fixed = _fixed.load();
    out.busy = _busy.load();
    out.busyAnswers = _busyAnswers.load();
    out.withdrawn = _withdrawn.load();
    out.expiredWaiting = _expiredWaiting.load();
    std::lock_guard<std::mutex> guard(_hub);
    out.streams = _streams.size();
    out.pending = _pending.size();
    for (const auto& one : _pending) {
        if (one.second.on == nullptr) out.waiting++;
    }
    if (!_latency.empty()) {
        std::vector<uint32_t> sorted = _latency;
        std::sort(sorted.begin(), sorted.end());
        out.answerP50Us = sorted[(sorted.size() - 1) / 2];
        out.answerP99Us = sorted[std::min(sorted.size() - 1, sorted.size() * 99 / 100)];
        out.answerMaxUs = sorted.back();
    }
    return out;
}
