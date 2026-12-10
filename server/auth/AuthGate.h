// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// =============================================================================
// DEVICE LOGINS, LIVE: who may connect, what they may touch, and how devices
// are added - without a restart (authentication: database: in modbee.yaml)
// =============================================================================
//
// A ShardExtension. On every shard it is the broker's permission hook:
//
//   CONNECT    an admin login (from the config), a device login (from the
//              SQLite store, AuthStore.h), or `$provision` with a
//              provisioning key. Nothing else: anonymous is refused.
//              With certificate-login, a client certificate the TLS
//              handshake verified is a login of its own: its CN names the
//              login, no password is asked, and a login bound to one
//              certificate (its `fingerprint`) accepts that one only.
//   PUBLISH,   a device: only the topic filters in its record, with
//   SUBSCRIBE  ${username} and ${clientid} expanded - and never a `$` topic.
//              An admin: anything. `$provision`: its own request and reply
//              topics, nothing more.
//
// And it answers two kinds of request, published to `$modbee/` topics that
// no ordinary subscription can see [MQTT-4.7.2-1]:
//
//   $modbee/admin/request                 from an admin: add, reset, remove,
//      -> $modbee/admin/<clientid>/reply  approve devices; create keys;
//                                         backup. The modbee CLI uses it.
//   $modbee/provision/<clientid>/request  from a device with a provisioning
//      -> $modbee/provision/<clientid>/reply  key: its own login, generated
//
// Every change is live. A new login works at its first CONNECT; one that is
// removed, disabled or reset has its live connections closed (0x87) within a
// shard's loop pass; cached permissions are dropped when the store's
// generation moves. internal/AUTH-PLAN.md is the design.

#include "ShardedBroker.h"
#include "AuthStore.h"
#include "ServerConfig.h"
#include "Json.h"
#include "DiagnosticsLog.h"

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

struct AuthGateConfig {
    std::string database;                                       // the SQLite file
    // The shortest key a person may type for a key (key.create "key"), in
    // bytes: it is guessed only as hard as it is long (authentication:
    // min-key-length, --min-key-length).
    size_t minTypedKeyLength = 16;
    std::vector<std::pair<std::string, std::string>> admins;    // fixed admin logins
    std::vector<std::pair<std::string, std::string>> logins;    // fixed ordinary logins
    std::string backupDirectory;                                // "" = <database's folder>/backups
    int backupsKept = 7;
    int backupEveryHours = 24;                                  // 0 = only on request
    // The server's settings (config.* on $modbee/admin): the file they start
    // from, and how to restart so a change takes effect. No restart function:
    // a change is stored and applies at the next start.
    std::string configFile;
    void (*restart)(void* context) = nullptr;
    void* restartContext = nullptr;
    // authentication.certificate-login: a verified client certificate's CN is
    // the login, without a password.
    bool certificateLogin = false;
    // authentication.default-topics "none": a login with no rules may use no topic (default: every topic).
    bool noTopicsWithoutRules = false;
    // The running server, for what its TLS listeners serve and to change
    // their certificate live (config.*). Not owned; may be set after the gate
    // is made, before the server starts. Null: TLS is reported as not served
    // and a change to it waits for the restart.
    ShardedBroker* server = nullptr;
    // The diagnostics log: every refused login with its reason, every sign-up
    // and its answer, every change made on $modbee/admin; and log.list reads
    // it. Not owned. Null: none of it is kept.
    DiagnosticsLog* diagnostics = nullptr;
};

struct AuthGateStatus {
    uint64_t accepted = 0;
    uint64_t refused = 0;
    uint64_t provisioned = 0;
    uint64_t kicked = 0;
    // Of accepted and refused: the logins a client certificate made.
    uint64_t certificateAccepted = 0;
    uint64_t certificateRefused = 0;
};

class AuthGate : public ShardExtension {
public:
    explicit AuthGate(const AuthGateConfig& config);
    ~AuthGate() override;

    bool begin(size_t shards, std::string& error) override;
    void prepare(uint32_t shard, MqttBroker& broker) override;
    int waitHandle(uint32_t) override { return -1; }
    uint32_t offer(uint32_t shard, MqttBroker& broker, const MqttBrokerRouted& message,
                   uint64_t deferral) override;
    void service(uint32_t shard, MqttBroker& broker) override;
    bool hasPendingWork(uint32_t shard) override;
    void stop(uint32_t shard, MqttBroker& broker) override;

    // The request handlers, callable directly (tests, and the CLI's own
    // offline commands): a request document in, a reply document out.
    std::string admin(const std::string& request);
    // The same, saying who asked - kept in the diagnostics log with each
    // change it makes; `via` ("the Application API") when not over MQTT.
    std::string admin(const std::string& request, const std::string& clientId, const std::string& login,
                      const char* via = nullptr);
    // A signed-in device asking again for its data (its login's), with no new secret.
    std::string refresh(const std::string& username);
    std::string provision(const std::string& clientId, const std::string& keyName,
                          const std::string& request);

    AuthStore& store() { return _store; }
    AuthGateStatus status() const;
    // The running server, when it was not known as the gate was made.
    void attach(ShardedBroker* server) { _config.server = server; }
    std::string lastBackup() const;

private:
    struct Compiled {
        bool found = false;
        bool admin = false;
        bool suspended = false;          // its key is suspended: it publishes nothing
        std::vector<std::string> publish;
        std::vector<std::string> subscribe;
    };
    struct Request {
        bool admin = false;
        std::string clientId;
        std::string login;          // the publisher's login: "$provision", or a device asking again (refresh)
        std::string payload;
    };
    struct Shard {
        AuthGate* gate = nullptr;
        uint32_t index = 0;
        std::unordered_map<std::string, Compiled> cache;
        uint64_t cacheGeneration = 0;
        std::mutex mutex;                        // guards the two lists below
        std::vector<std::string> kicks;
        std::vector<Request> requests;
        std::atomic<bool> pending{false};
    };

    static bool hook(void* context, const MqttBrokerRequest& request, uint8_t& reasonCode);
    // A connection accepted or ended: who is online, for a key's "devices at once".
    static void connectionHook(void* context, const MqttSpan& clientId, bool connected, uint8_t reasonCode);
    // How many of the devices a key let in are online now - not counting `except` - and whether `name` is.
    size_t onlineOf(const std::string& keyName, const std::string& except);
    bool online(const std::string& username);
    bool authorise(Shard& shard, const MqttBrokerRequest& request, uint8_t& reasonCode);
    const Compiled& permissions(Shard& shard, const std::string& username);
    bool fixedLogin(const std::vector<std::pair<std::string, std::string>>& list,
                    const MqttSpan& user, const MqttSpan& password) const;
    bool isFixedAdmin(const std::string& username) const;
    bool isFixedLogin(const std::string& username) const;
    bool checkKey(const std::string& offered, const std::string& clientId, std::string& keyName, std::string& why);
    std::string answerAdmin(const std::string& request);
    std::string signUp(const std::string& clientId, const std::string& keyName, const std::string& request);

    // --- The diagnostics log ---
    void noteRefusal(const MqttBrokerRequest& request, uint8_t code, const std::string& why, const std::string& detail);
    void noteAdminChange(const std::string& request, const std::string& answer, const std::string& clientId,
                         const std::string& login, const char* via);
    std::string listLog(const json::Value& request);
    bool certificateLogin(Shard& shard, const MqttBrokerRequest& request, uint8_t& reasonCode);

    // Closes every live connection of a login, on every shard.
    void kick(const std::string& username);
    void queue(uint32_t shard, const Request& request);

    bool backupNow(std::string& path, std::string& error);

    // --- config.* (AuthGateSettings.cpp) ---
    std::string configCommand(const std::string& command, const json::Value& request);
    StoredSettings storedSettings();
    void rememberRunningSettings();
    std::string fileText() const;
    ShardedTlsConfig servedTls() const;
    bool behind(const StoredSettings& stored, const ServerConfig& effective) const;
    bool applyTlsLive(const ServerConfig& effective, std::vector<ConfigProblem>& problems);
    std::atomic<bool> _restartAfterReply{false};
    StoredSettings _running;                    // what the server started with
    void backupLoop();

    AuthGateConfig _config;
    AuthStore _store;
    std::vector<std::unique_ptr<Shard>> _shards;

    // Which provisioning key each `$provision` session connected with, by
    // client identifier - set at its CONNECT, read at its request.
    std::mutex _provisioningMutex;
    std::unordered_map<std::string, std::string> _provisioning;
    // WHO IS ONLINE, across every shard: a client identifier accepted at CONNECT with its login (`_connecting`), then
    // counted from the broker's own word that the connection is up until it says it ended (`_online`).
    std::mutex _onlineMutex;
    std::unordered_map<std::string, std::string> _connecting;
    std::unordered_map<std::string, std::pair<std::string, uint32_t>> _online;

    std::atomic<uint64_t> _accepted{0}, _refused{0}, _provisioned{0}, _kicked{0};
    std::atomic<uint64_t> _certificateAccepted{0}, _certificateRefused{0};

    std::thread _backups;
    std::mutex _backupMutex;
    std::condition_variable _backupWake;
    bool _quit = false;
    std::string _lastBackup;
    std::atomic<size_t> _stopped{0};
};

// WHO STILL GETS IN while the memory guard holds (ShardedBrokerConfig::
// overloadExempt), to clear what holds the memory: the logins named - the
// server's own, the file's admin, broker.overload-exempt-logins - and every
// enabled admin login in `gate`'s login database (read on the shard's own
// thread, from its own reader). `gate` may be null: the names alone.
std::function<bool(uint32_t shard, const std::string& login)> overloadExemptLogins(std::vector<std::string> names,
                                                                                     AuthGate* gate);
