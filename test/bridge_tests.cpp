// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

// THE BRIDGE, END TO END: a broker in this process - a panel's own - and a
// second one standing for the site, both over real TCP on loopback, with the
// bridge between them as a panel runs it: its local end on the panel's
// broker, its remote end logged in to the site's. What crosses each way and
// under which name, a wrong password, the site dropping the bridge and taking
// it back, and a subscription the site's access list refuses.

#include "TestClient.h"

#include <cstring>
#include <memory>
#include <vector>

using check::equal;
using check::ok;
using check::section;
using check::Client;

namespace {

// A broker on an ephemeral port. With `logins`, its accounts decide CONNECT,
// and nothing under "site7/secret/" may be subscribed to.
struct Broker {
    MqttBrokerConfig config;
    MqttTcpListener listener;
    MqttBroker broker;
    MqttBrokerAccounts accounts;
    bool logins;

    explicit Broker(bool withLogins = false) : logins(withLogins) {
        config.maxConnections = 16;
        config.maxSessions = 32;
        listener.configure("127.0.0.1", 0, config.maxConnections);
        listener.begin();
        broker.begin(config);
        if (logins) broker.onAuthorise(&Broker::authorise, this);
        broker.addListener(listener);
    }
    ~Broker() { broker.end(); }
    uint16_t port() const { return listener.boundPort(); }

    static bool authorise(void* context, const MqttBrokerRequest& request, uint8_t& reasonCode) {
        Broker& self = *static_cast<Broker*>(context);
        static const char secret[] = "site7/secret/";
        if (request.action == MqttBrokerAction::Subscribe &&
            request.topic.length >= sizeof(secret) - 1 &&
            std::memcmp(request.topic.data, secret, sizeof(secret) - 1) == 0) {
            reasonCode = MQ_REASON_NOT_AUTHORIZED;
            return false;
        }
        return MqttBrokerAccounts::hook(&self.accounts, request, reasonCode);
    }
};

// A panel's broker, the site's, the bridge between them and a client on each.
struct Rig {
    Broker panel;
    Broker site{true};
    MqttTcpTransport localLink, remoteLink;
    MqttBridge bridge;
    MqttBridgeConfig config;
    std::unique_ptr<Client> onPanel, onSite;

    explicit Rig(const std::string& password = "secret") {
        site.accounts.set("plc-7", "secret");
        site.accounts.set("dashboard", "dash");

        localLink.configure("127.0.0.1", panel.port());
        remoteLink.configure("127.0.0.1", site.port());

        config.name = "plc-7";
        config.local.clientId = "plc-7-bridge-local";
        config.remote.clientId = "plc-7-bridge-remote";
        config.local.version = config.remote.version = MqttVersion::V5;
        config.remote.hasUserName = true;
        config.remote.userName = "plc-7";
        config.remote.hasPassword = true;
        config.remote.password.assign(password.begin(), password.end());
        config.behaviour.autoReconnect = true;
        config.behaviour.reconnectInitialMs = 100;
        config.behaviour.reconnectMaximumMs = 200;

        // Readings up into the site's "site7/" space, commands down from it.
        MqttBridgeTopic up;
        up.filter = "plant/#";
        up.direction = MqttBridgeDirection::Out;
        up.qos = MQ_QOS_1;
        up.remotePrefix = "site7/";
        config.topics.push_back(up);

        MqttBridgeTopic down;
        down.filter = "cmd/#";
        down.direction = MqttBridgeDirection::In;
        down.qos = MQ_QOS_1;
        down.remotePrefix = "site7/";
        config.topics.push_back(down);

        onPanel.reset(new Client("hmi", panel.port()));
        onSite.reset(new Client("dashboard", site.port()));
        onSite->login("dashboard", "dash");
    }

    void poll() {
        panel.broker.poll();
        site.broker.poll();
        bridge.poll();
        if (onPanel->begun) onPanel->mqtt.poll();
        if (onSite->begun) onSite->mqtt.poll();
    }
    bool until(const std::function<bool()>& done, int ms = 5000) {
        return check::until(done, [this] { poll(); }, ms);
    }
    bool begin() {
        if (!mq_accepted(bridge.begin(localLink, remoteLink, config))) return false;
        bridge.start();
        return true;
    }
};

void bothWays() {
    section("a panel's broker bridged to a site broker with a login: readings up, commands down");
    Rig rig;
    ok(rig.begin(), "the bridge takes the configuration");
    ok(rig.until([&] { return rig.bridge.state() == MqttBridgeState::Up; }), "  both ends up");

    rig.onPanel->subscribe("cmd/#", MQ_QOS_1);
    rig.onSite->subscribe("site7/plant/#", MQ_QOS_1);
    rig.onPanel->start();
    rig.onSite->start();
    ok(rig.until([&] { return rig.onPanel->subscribed == 1 && rig.onSite->subscribed == 1; }),
       "  a client on each broker subscribed");
    // The bridge's own subscriptions are answered too.
    rig.until([&] { return false; }, 200);

    rig.onPanel->publish("plant/line1/temp", "21.5", MQ_QOS_1);
    ok(rig.until([&] { return !rig.onSite->got.empty(); }), "a reading reaches the site");
    if (!rig.onSite->got.empty()) {
        check::same("  under the site's name", rig.onSite->got[0].topic, "site7/plant/line1/temp");
        check::same("  as it was sent", rig.onSite->got[0].payload, "21.5");
        equal<int>("  at QoS 1", rig.onSite->got[0].qos, 1);
    }

    rig.onSite->publish("site7/cmd/start", "1", MQ_QOS_1);
    ok(rig.until([&] { return !rig.onPanel->got.empty(); }), "a command reaches the panel");
    if (!rig.onPanel->got.empty()) {
        check::same("  without the site's prefix", rig.onPanel->got[0].topic, "cmd/start");
    }

    // Nothing comes back round: a moment more, and the counts stay at one.
    rig.until([&] { return false; }, 300);
    equal<uint32_t>("  one carried out", rig.bridge.status().forwardedOut, 1);
    equal<uint32_t>("  one carried in", rig.bridge.status().forwardedIn, 1);
    equal<size_t>("  the panel had the command once", rig.onPanel->got.size(), 1);
    equal<size_t>("  the site had the reading once", rig.onSite->got.size(), 1);
    equal<uint32_t>("  no subscription refused", rig.bridge.status().refusedSubscriptions, 0);
}

void wrongPassword() {
    section("a wrong password at the site: the panel's end stays up, the reason is there to read");
    Rig rig("wrong");
    ok(rig.begin(), "the bridge takes the configuration");
    ok(rig.until([&] { return rig.bridge.remoteClient().status().connectReasonCode != 0; }, 3000),
       "  the site answers the login");
    equal<int>("  0x86 Bad user name or password", rig.bridge.remoteClient().status().connectReasonCode, 0x86);
    // The panel's end may still be connecting when the site answers: waited
    // for, not read at that moment.
    ok(rig.until([&] { return rig.bridge.state() == MqttBridgeState::Degraded; }, 3000), "  degraded, not down");
    ok(rig.bridge.status().localUp && !rig.bridge.status().remoteUp, "  local up, remote not");
}

void siteDropsIt() {
    section("the site drops the bridge: it comes back on its own and carries again");
    Rig rig;
    ok(rig.begin(), "the bridge takes the configuration");
    ok(rig.until([&] { return rig.bridge.state() == MqttBridgeState::Up; }), "  both ends up");
    rig.onSite->subscribe("site7/plant/#", MQ_QOS_1);
    rig.onSite->start();
    rig.onPanel->start();
    ok(rig.until([&] { return rig.onSite->subscribed == 1 && rig.onPanel->mqtt.isConnected(); }),
       "  a client on each broker");

    const char user[] = "plc-7";
    MqttSpan login;
    login.data = (const uint8_t*)user;
    login.length = (uint32_t)(sizeof(user) - 1);
    equal<size_t>("the site closes the bridge's connection",
                  rig.site.broker.disconnectUser(login, MQ_REASON_ADMINISTRATIVE_ACTION), 1);
    ok(rig.until([&] { return rig.bridge.status().remoteConnects >= 2 && rig.bridge.isUp(); }),
       "  the bridge connects again");

    // Its subscriptions are issued again when the end comes back.
    rig.until([&] { return false; }, 200);
    rig.onPanel->publish("plant/line1/temp", "22.0", MQ_QOS_1);
    ok(rig.until([&] { return !rig.onSite->got.empty(); }), "  and carries a reading");
}

void siteRefusesASubscription() {
    section("the site's access list refuses a rule's subscription: counted and named");
    Rig rig;
    MqttBridgeTopic secret;
    secret.filter = "secret/#";
    secret.direction = MqttBridgeDirection::In;
    secret.qos = MQ_QOS_1;
    secret.remotePrefix = "site7/";
    rig.config.topics.push_back(secret);
    ok(rig.begin(), "the bridge takes the configuration");
    ok(rig.until([&] { return rig.bridge.status().refusedSubscriptions == 1; }), "  one refused");
    check::same("  which, and why", rig.bridge.lastRefusedSubscription(),
                "remote \"site7/secret/#\": " + std::string(mq_resultName(MqttResult::NotAuthorized)));
    ok(rig.bridge.isUp(), "  the bridge stays up for its other rules");
}

} // namespace

int main() {
    bothWays();
    wrongPassword();
    siteDropsIt();
    siteRefusesASubscription();
    return check::report("bridge_tests");
}
