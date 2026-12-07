// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

// modbee-mqtt user / modbee-mqtt key / modbee-mqtt backup - managing device logins.
//
// Every command is one request on $modbee/admin/request, answered on
// $modbee/admin/<clientid>/reply (server/auth/AuthGate.h), so it works the
// same against the broker beside it or one across the world, and the broker
// is the only thing that writes its database: every change is live. Inside a
// modbee container the server's own admin login is used without being typed
// (Common.cpp); from anywhere else, -u and -P.

#include "Common.h"
#include <sstream>
#include <fstream>
#include "Json.h"
#if defined(MODBEE_HAVE_SERVER)
#include "AuthStore.h"
#include "AuthHash.h"
#endif

#include <cstdio>
#include <cstring>
#include <ctime>
#include <string>
#include <vector>

#if !defined(_WIN32)
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace {

struct AdminState {
    std::string id;
    std::string reply;
    bool answered = false;
    bool subscribed = false;
    MqttResult subscribeResult = MqttResult::Queued;
};
AdminState* g_admin = nullptr;

void onSubscribed(void*, MqttResult result, uint16_t) {
    if (!g_admin) return;
    g_admin->subscribed = true;
    g_admin->subscribeResult = result;
}

void onMessage(void*, const MqttMessage& message) {
    if (!g_admin || g_admin->answered) return;
    const std::string body((const char*)message.payload.data, message.payload.length);
    json::Value v;
    if (!json::parse(body, v) || v.str("id") != g_admin->id) return;   // someone else's
    g_admin->reply = body;
    g_admin->answered = true;
}

// Sends one request and waits for its answer. 0 ok, 1 refused, 3 no broker.
int ask(CliClient& cli, const std::string& clientId, json::Object request, json::Value& reply,
        std::string& replyText) {
    AdminState state;
    state.id = std::to_string(cliProcessId()) + "-" + std::to_string((long)mq_millis());
    request.add("id", state.id);
    g_admin = &state;
    cli.client.onMessage(&onMessage, nullptr);
    if (!cli.connectAndWait(10000)) {
        g_admin = nullptr;
        return 3;
    }
    const std::string replyTopic = "$modbee/admin/" + clientId + "/reply";
    cli.client.subscribe(replyTopic.c_str(), MQ_QOS_1, &onSubscribed, nullptr);
    cli.pollUntil([&] { return state.subscribed; }, 10000);
    if (!state.subscribed || state.subscribeResult == MqttResult::NotAuthorized ||
        !mq_accepted(state.subscribeResult)) {
        std::fprintf(stderr, "modbee-mqtt: this login is not an admin on that broker "
                             "(or the broker has no login database)\n");
        cli.shutdown();
        g_admin = nullptr;
        return 1;
    }
    const std::string body = request.str();
    const MqttResult sent =
        cli.client.publish("$modbee/admin/request", (const uint8_t*)body.data(), body.size(), MQ_QOS_1, false);
    if (!mq_accepted(sent)) {
        // Said, rather than waited out as "no answer": a request the client
        // could not even send never reaches anybody who could reply.
        std::fprintf(stderr, "modbee-mqtt: the request (%zu bytes) could not be sent: %s\n", body.size(),
                     mq_resultName(sent));
        cli.shutdown();
        g_admin = nullptr;
        return 1;
    }
    cli.pollUntil([&] { return state.answered; }, 15000);
    cli.shutdown();
    g_admin = nullptr;
    if (!state.answered) {
        std::fprintf(stderr, "modbee-mqtt: no answer - is `authentication: database:` set on that broker?\n");
        return 1;
    }
    replyText = state.reply;
    json::parse(state.reply, reply);
    if (!reply.flag("ok")) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", reply.str("error", "refused").c_str());
        return 1;
    }
    return 0;
}

std::string joined(const json::Value& list) {
    std::string out;
    for (const json::Value& item : list.items) {
        if (!out.empty()) out += " ";
        out += item.text;
    }
    return out.empty() ? "(any)" : out;
}

// An admin request can carry a whole settings document or a certificate chain
// in PEM - far past the client's default 4 kB buffer, which would refuse it
// before it left. The broker's own max-packet is still the limit that counts.
void adminBuffers(CliClient& cli) {
    cli.behaviour.transmitBufferSize = 256 * 1024;
    cli.behaviour.receiveBufferSize = 256 * 1024;
}

const char* kUserUsage =
    "modbee-mqtt user <list|show|add|set|remove|enable|disable|approve|reset|password|permissions|admin> [name] [options]";
const char* kKeyUsage = "modbee-mqtt key <create|set|list|remove> [name] [options]";

const std::vector<ArgSpec>& adminSpecs() {
    static const std::vector<ArgSpec> specs = withConnectionSpecs({
        {"publish", 0, true, "a topic filter it may publish to; repeat for more (${username}, ${clientid})"},
        {"subscribe", 0, true, "a topic filter it may subscribe to; repeat for more"},
        {"secret", 0, true, "user add / password: a password you choose (default: generate one)"},
        {"admin", 0, false, "user add: an admin, who may manage logins"},
        {"no-admin", 0, false, "user admin: take admin away"},
        {"fingerprint", 0, true, "user add / set: the SHA-256 of the one client certificate it may log in "
                                 "with (certificate-login); \"\" clears it"},
        {"prefix", 0, true, "user list: only names starting with this"},
        {"approval", 0, true, "key create: auto (default) or manual - devices wait for approval"},
        {"devices", 0, true, "key create / set: how many of its devices may be online at once (0: off; default / unlimited: no limit)"},
        {"days", 0, true, "key create / set: stops working this many days from now (default never)"},
        {"never-expires", 0, false, "key set: never stops working"},
        {"state", 0, true, "key create / set: active, suspended (its devices stay connected, nothing they publish is "
                           "taken) or revoked (signed out and refused)"},
        {"key", 0, true, "key create: the key itself - one backed up and pasted back (<name>.<secret>, its devices "
                         "carry on), or another text of at least authentication: min-key-length - instead of a new one"},
        {"device", 0, true, "key create: the one device name it may create"},
        {"site", 0, true, "key create: the site its devices belong to; it registers again only those"},
        {"data", 0, true, "key create / set, user add / set: a value handed to the device, name=value; "
                          "repeat for more (set: replaces them all; --data '' clears them)"},
    });
    return specs;
}

int prepare(int argc, char** argv, const char* usage, Args& args, CliClient& cli, std::string& clientId) {
    if (!args.parse(argc, argv, 3, adminSpecs())) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str());
        return 2;
    }
    // `modbee-mqtt user --help`: the action's place holds the help request, as for
    // `modbee-mqtt config --help`.
    const bool helpAsked = argc >= 3 && (std::strcmp(argv[2], "--help") == 0 ||
                                         std::strcmp(argv[2], "-h") == 0 ||
                                         std::strcmp(argv[2], "help") == 0);
    if (args.has("help") || argc < 3 || helpAsked) {
        Args::printHelp(usage, adminSpecs());
        return -1;
    }
    std::string error;
    adminBuffers(cli);
    if (!cli.configure(args, "modbee-admin", error)) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", error.c_str());
        return 2;
    }
    clientId = cli.connection.clientId;
    return 0;
}

void rules(Args& args, json::Object& request) {
    if (args.has("publish")) request.raw("publish", json::array(args.all("publish")));
    if (args.has("subscribe")) request.raw("subscribe", json::array(args.all("subscribe")));
}

// --data name=value ..., as the request's "data" object. False, said, for one without "=".
bool data(Args& args, json::Object& request) {
    if (!args.has("data")) return true;
    json::Object d;
    for (const std::string& item : args.all("data")) {
        if (item.empty()) continue;                      // --data '': none
        const size_t eq = item.find('=');
        if (eq == std::string::npos || eq == 0) {
            std::fprintf(stderr, "modbee-mqtt: --data takes name=value, not '%s'\n", item.c_str());
            return false;
        }
        d.add(item.substr(0, eq), item.substr(eq + 1));
    }
    request.raw("data", d.str());
    return true;
}

// A data object as "name=value, ...", or "-".
std::string dataText(const json::Value& d) {
    std::string out;
    for (const auto& field : d.fields) out += (out.empty() ? "" : ", ") + field.first + "=" + field.second.text;
    return out.empty() ? "-" : out;
}

} // namespace

int cmdUser(int argc, char** argv) {
    Args args;
    CliClient cli;
    std::string clientId;
    const int rc = prepare(argc, argv, kUserUsage, args, cli, clientId);
    if (rc != 0) return rc < 0 ? 0 : rc;
    const std::string action = argv[2];
    const std::vector<std::string>& names = args.positional();
    const std::string name = names.empty() ? "" : names[0];
    const bool needsName = action != "list";
    if (needsName && name.empty()) {
        std::fprintf(stderr, "usage: modbee-mqtt user %s <name>\n", action.c_str());
        return 2;
    }

    json::Object request;
    json::Value reply;
    std::string text;
    if (action == "list") {
        // Every page, unless --json (which prints them as they come).
        std::string after;
        size_t shown = 0;
        long long total = 0;
        bool header = false;
        for (;;) {
            json::Object page;
            page.add("command", "user.list").add("prefix", args.get("prefix")).add("after", after).add("limit", 500LL);
            CliClient pageCli;
            std::string error;
            adminBuffers(pageCli);
            pageCli.configure(args, "modbee-admin", error);
            const int r = ask(pageCli, pageCli.connection.clientId, page, reply, text);
            if (r != 0) return r;
            total = reply.integer("total");
            if (cli.json) {
                std::printf("%s\n", text.c_str());
                break;
            }
            if (!header) {
                std::printf("%-24s %-9s %-9s %-14s %s\n", "USER", "STATUS", "PASSWORD", "PROVISIONED BY",
                            "MAY PUBLISH / SUBSCRIBE  ((any) = every topic except $)");
                header = true;
            }
            for (const json::Value& u : reply["users"].items) {
                shown++;
                const char* status = !u.flag("enabled") ? "disabled" : u.flag("pending") ? "pending"
                                     : u.flag("admin") ? "admin" : "ok";
                std::printf("%-24s %-9s %-9s %-14s %s / %s\n", u.str("username").c_str(), status,
                            u.str("password").c_str(),
                            u.str("provisioned_by").empty() ? "-" : u.str("provisioned_by").c_str(),
                            joined(u["publish"]).c_str(), joined(u["subscribe"]).c_str());
            }
            if (!reply.has("next") || cli.json) break;
            after = reply.str("next");
        }
        if (!cli.json) std::printf("%zu of %lld login(s)\n", shown, total);
        return 0;
    }
    if (action == "add") {
        request.add("command", "user.add").add("username", name);
        if (args.has("secret")) request.add("password", args.get("secret"));
        if (args.has("admin")) request.add("admin", true);
        if (args.has("fingerprint")) request.add("fingerprint", args.get("fingerprint"));
        rules(args, request);
        if (!data(args, request)) return 2;
    } else if (action == "set") {
        // Only what was given changes: --fingerprint, --publish/--subscribe,
        // --admin/--no-admin, --secret.
        request.add("command", "user.set").add("username", name);
        if (args.has("fingerprint")) request.add("fingerprint", args.get("fingerprint"));
        if (args.has("admin")) request.add("admin", true);
        if (args.has("no-admin")) request.add("admin", false);
        if (args.has("secret")) request.add("password", args.get("secret"));
        rules(args, request);
        if (!data(args, request)) return 2;
    } else if (action == "show") {
        request.add("command", "user.get").add("username", name);
    } else if (action == "remove" || action == "enable" || action == "disable" || action == "approve" ||
               action == "reset") {
        request.add("command", "user." + action).add("username", name);
    } else if (action == "password") {
        if (!args.has("secret")) {
            std::fprintf(stderr, "usage: modbee-mqtt user password <name> --secret <password>\n");
            return 2;
        }
        request.add("command", "user.password").add("username", name).add("password", args.get("secret"));
    } else if (action == "permissions") {
        request.add("command", "user.permissions").add("username", name);
        rules(args, request);
    } else if (action == "admin") {
        request.add("command", "user.admin").add("username", name).add("admin", !args.has("no-admin"));
    } else {
        std::fprintf(stderr, "modbee-mqtt user: unknown action '%s'\n", action.c_str());
        Args::printHelp(kUserUsage, adminSpecs());
        return 2;
    }
    const int r = ask(cli, clientId, request, reply, text);
    if (r != 0) return r;
    if (cli.json) {
        std::printf("%s\n", text.c_str());
        return 0;
    }
    if (action == "show") {
        const json::Value& u = reply["user"];
        std::printf("%s\n  status:          %s\n  password:        %s (never shown again; `modbee-mqtt user reset` issues a new one)\n"
                    "  may publish:     %s\n  may subscribe:   %s\n  provisioned by:  %s\n  site:            %s\n  admin:           %s\n"
                    "  certificate:     %s\n  data:            %s\n",
                    u.str("username").c_str(),
                    !u.flag("enabled") ? "disabled" : u.flag("pending") ? "pending approval" : "enabled",
                    u.str("password").c_str(), joined(u["publish"]).c_str(), joined(u["subscribe"]).c_str(),
                    u.str("provisioned_by").empty() ? "-" : u.str("provisioned_by").c_str(),
                    u.str("site").empty() ? "-" : u.str("site").c_str(),
                    u.flag("admin") ? "yes" : "no",
                    u.str("fingerprint").empty() ? "any whose CN is this name (certificate-login)"
                                                 : u.str("fingerprint").c_str(),
                    dataText(u["data"]).c_str());
    } else if (reply.has("password")) {
        std::printf("%s %s\n  password: %s\n  (shown once - it cannot be read back; `modbee-mqtt user reset %s` "
                    "issues a new one)\n",
                    action == "reset" ? "reset" : "added", name.c_str(), reply.str("password").c_str(),
                    name.c_str());
    } else {
        const char* done = action == "add" ? "added" : action == "set" ? "changed" : action == "remove" ? "removed"
                         : action == "enable" ? "enabled" : action == "disable" ? "disabled (and disconnected)"
                         : action == "approve" ? "approved" : action == "password" ? "new password set for"
                         : action == "permissions" ? "new permissions for (reconnecting)"
                         : args.has("no-admin") ? "no longer an admin:" : "now an admin:";
        std::printf("%s %s\n", done, name.c_str());
    }
    return 0;
}

int cmdKey(int argc, char** argv) {
    Args args;
    CliClient cli;
    std::string clientId;
    const int rc = prepare(argc, argv, kKeyUsage, args, cli, clientId);
    if (rc != 0) return rc < 0 ? 0 : rc;
    const std::string action = argv[2];
    const std::string name = args.positional().empty() ? "" : args.positional()[0];
    json::Object request;
    if (action == "create") {
        if (name.empty() && !args.has("key")) {
            std::fprintf(stderr, "usage: modbee-mqtt key create <name> [--approval manual] [--publish F] ...\n");
            return 2;
        }
        request.add("command", "key.create").add("approval", args.get("approval", "auto"));
        if (!name.empty()) request.add("name", name);
        rules(args, request);
        long long n = 0;
        if (args.has("devices")) {
            if (!args.getInt("devices", 0, 0, 1000000000, n)) { std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str()); return 2; }
            request.add("devices", n);
        }
        if (args.has("days")) {
            if (!args.getInt("days", 0, 1, 36500, n)) { std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str()); return 2; }
            request.add("days", n);
        }
        if (args.has("device")) request.add("device", args.get("device"));
        if (args.has("site")) request.add("site", args.get("site"));
        if (args.has("state")) request.add("state", args.get("state"));
        if (args.has("key")) request.add("key", args.get("key"));
        if (!data(args, request)) return 2;
    } else if (action == "set") {
        if (name.empty() || (!args.has("data") && !args.has("devices") && !args.has("approval") && !args.has("days") &&
                             !args.has("never-expires") && !args.has("state"))) {
            std::fprintf(stderr, "usage: modbee-mqtt key set <name> [--state active|suspended|revoked] [--devices <at once>|unlimited] [--approval auto|manual] [--days <from now>|--never-expires] [--data name=value ...]\n");
            return 2;
        }
        request.add("command", "key.set").add("name", name);
        if (args.has("devices")) {
            if (args.get("devices") == "unlimited") {
                request.add("devices", -1LL);
            } else {
                long long n = 0;
                if (!args.getInt("devices", 0, 0, 1000000, n)) { std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str()); return 2; }
                request.add("devices", n);
            }
        }
        if (args.has("approval")) request.add("approval", args.get("approval"));
        if (args.has("state")) request.add("state", args.get("state"));
        if (args.has("days")) {
            long long days = 0;
            if (!args.getInt("days", 0, 1, 36500, days)) { std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str()); return 2; }
            request.add("days", days);
        } else if (args.has("never-expires")) {
            request.add("expires", 0LL);
        }
        if (args.has("data") && !data(args, request)) return 2;
    } else if (action == "list") {
        request.add("command", "key.list");
    } else if (action == "remove") {
        if (name.empty()) { std::fprintf(stderr, "usage: modbee-mqtt key remove <name>\n"); return 2; }
        request.add("command", "key.remove").add("name", name);
    } else {
        std::fprintf(stderr, "modbee-mqtt key: unknown action '%s'\n", action.c_str());
        Args::printHelp(kKeyUsage, adminSpecs());
        return 2;
    }
    json::Value reply;
    std::string text;
    const int r = ask(cli, clientId, request, reply, text);
    if (r != 0) return r;
    if (cli.json) {
        std::printf("%s\n", text.c_str());
    } else if (action == "create") {
        std::printf("key %s\n  %s\n  (shown once - flash it into the devices this key is for; they register\n"
                    "  themselves with it. `modbee-mqtt key remove %s` stops it working.)\n",
                    name.c_str(), reply.str("key").c_str(), name.c_str());
    } else if (action == "list") {
        std::printf("%-20s %-12s %-9s %-10s %-12s %s\n", "KEY", "SITE", "APPROVAL", "AT ONCE", "DEVICE",
                    "DEVICES MAY PUBLISH / SUBSCRIBE; DATA");
        for (const json::Value& k : reply["keys"].items) {
            const long long uses = k.integer("devices");
            std::printf("%-20s %-12s %-9s %-10s %-12s %s / %s; %s\n", k.str("name").c_str(),
                        k.str("site").empty() ? "-" : k.str("site").c_str(), k.str("approval").c_str(),
                        uses < 0 ? "unlimited" : std::to_string(uses).c_str(),
                        k.str("device").empty() ? "any" : k.str("device").c_str(),
                        joined(k["publish"]).c_str(), joined(k["subscribe"]).c_str(), dataText(k["data"]).c_str());
        }
    } else if (action == "set") {
        std::printf("key %s: data %s\n", name.c_str(), dataText(reply["key"]["data"]).c_str());
    } else {
        std::printf("removed key %s\n", name.c_str());
    }
    return 0;
}

int cmdBackup(int argc, char** argv) {
    Args args;
    if (!args.parse(argc, argv, 2, withConnectionSpecs({}))) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str());
        return 2;
    }
    if (args.has("help")) {
        Args::printHelp("modbee-mqtt backup   (a copy of the broker's login database, in its backups folder)",
                        withConnectionSpecs({}));
        return 0;
    }
    CliClient cli;
    std::string error;
    adminBuffers(cli);
    if (!cli.configure(args, "modbee-admin", error)) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", error.c_str());
        return 2;
    }
    json::Object request;
    request.add("command", "backup");
    json::Value reply;
    std::string text;
    const int r = ask(cli, cli.connection.clientId, request, reply, text);
    if (r != 0) return r;
    if (cli.json) std::printf("%s\n", text.c_str());
    else std::printf("backed up to %s (on the broker's machine)\n", reply.str("file").c_str());
    return 0;
}

// modbee-mqtt config <get|set|apply|check|reset> - the server's settings, stored
// beside its logins and changed over MQTT (docs/settings.md). Every change is
// validated by the loader modbee.yaml goes through; refused with its problems.
//
//   modbee-mqtt config get
//   modbee-mqtt config set broker.port=1884 broker.max-connections=50000 [--restart]
//   modbee-mqtt config set --remove broker.port
//   modbee-mqtt config apply --file new.yaml [--restart]
//   modbee-mqtt config check --file new.yaml     (or path=value ...)
//   modbee-mqtt config reset
int cmdConfig(int argc, char** argv) {
    const std::vector<ArgSpec> specs = withConnectionSpecs({
        {"file", 0, true, "apply / check: a whole settings document (YAML, like modbee.yaml)"},
        {"remove", 0, true, "set: drop a stored setting, back to the file's; repeat for more"},
        {"restart", 0, false, "set / apply: restart the server once the change is stored"},
    });
    Args args;
    if (!args.parse(argc, argv, 3, specs)) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str());
        return 2;
    }
    if (args.has("help") || argc < 3 || std::strcmp(argv[2], "--help") == 0 || std::strcmp(argv[2], "help") == 0) {
        Args::printHelp("modbee-mqtt config <get|set|apply|check|reset> [path=value ...] [options]", specs);
        return argc < 3 ? 2 : 0;
    }
    const std::string action = argv[2];
    if (action != "get" && action != "set" && action != "apply" && action != "check" && action != "reset") {
        std::fprintf(stderr, "modbee-mqtt config: get, set, apply, check or reset - not \"%s\"\n", action.c_str());
        return 2;
    }
    CliClient cli;
    std::string error;
    adminBuffers(cli);
    if (!cli.configure(args, "modbee-admin", error)) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", error.c_str());
        return 2;
    }
    json::Object request;
    request.add("command", "config." + action);
    json::Object set;
    bool anySet = false;
    for (const std::string& p : args.positional()) {
        const size_t eq = p.find('=');
        if (eq == std::string::npos || eq == 0) {
            std::fprintf(stderr, "modbee-mqtt config: settings are path=value, like broker.port=1884 (not \"%s\")\n", p.c_str());
            return 2;
        }
        const std::string path = p.substr(0, eq);
        std::string value = p.substr(eq + 1);
        // broker.tls.cert-pem=@server.crt: the PEM text from a file on THIS
        // computer, because nobody types a certificate on a command line.
        const bool pemPath = path.size() > 4 && path.compare(path.size() - 4, 4, "-pem") == 0;
        if (pemPath && !value.empty() && value[0] == '@') {
            std::ifstream in(value.substr(1), std::ios::binary);
            if (!in) {
                std::fprintf(stderr, "modbee-mqtt config: cannot read %s\n", value.substr(1).c_str());
                return 2;
            }
            std::ostringstream text;
            text << in.rdbuf();
            value = text.str();
        }
        set.add(path, value);
        anySet = true;
    }
    if (anySet) request.raw("set", set.str());
    if (args.has("remove")) request.raw("remove", json::array(args.all("remove")));
    if (args.has("file")) {
        std::ifstream in(args.get("file"), std::ios::binary);
        if (!in) {
            std::fprintf(stderr, "modbee-mqtt config: cannot read %s\n", args.get("file").c_str());
            return 2;
        }
        std::ostringstream text;
        text << in.rdbuf();
        request.add("document", text.str());
    }
    if (action == "apply" && !args.has("file")) {
        std::fprintf(stderr, "modbee-mqtt config apply needs --file\n");
        return 2;
    }
    if (args.has("restart")) request.add("restart", true);

    json::Value reply;
    std::string text;
    const int r = ask(cli, cli.connection.clientId, request, reply, text);
    if (cli.json) std::printf("%s\n", text.c_str());
    for (const json::Value& p : reply["problems"].items) {
        std::fprintf(stderr, "  %s%s%s: %s\n", p.str("path").c_str(),
                     p.integer("line") > 0 ? (" (line " + std::to_string(p.integer("line")) + ")").c_str() : "",
                     p.flag("warning") ? " [warning]" : "", p.str("message").c_str());
    }
    if (r != 0 || cli.json) return r;
    if (action == "get") {
        std::printf("settings from: %s%s\n", reply.str("source").c_str(),
                    reply.str("source") == "file" ? (" (" + reply.str("file") + ")").c_str() : " (a stored document)");
        for (const auto& o : reply["overrides"].fields) {
            // A certificate is a screenful; what it is comes under "tls:".
            const bool pem = o.second.text.find("-----BEGIN") != std::string::npos;
            std::printf("  %s = %s\n", o.first.c_str(),
                        pem ? ("(PEM, " + std::to_string(o.second.text.size()) + " bytes)").c_str()
                            : o.second.text.c_str());
        }
        for (const json::Value& p : reply["pinned"].items) std::printf("  pinned by the environment: %s\n", p.text.c_str());
        const json::Value& tls = reply["tls"];
        if (!tls.flag("serving")) {
            std::printf("tls: not serving\n");
        } else {
            const json::Value& c = tls["certificate"];
            std::printf("tls: serving on %lld (%s)\n  certificate: %s, until %s\n               sha256 %s\n",
                        tls.integer("port"), tls.str("engine").c_str(), c.str("subject").c_str(),
                        c.str("not_after").c_str(), c.str("fingerprint").c_str());
            if (tls["client_ca"].type == json::Value::Object) {
                std::printf("  client certificates: %s, from %s\n", tls.str("client_certificates").c_str(),
                            tls["client_ca"].str("subject").c_str());
            } else {
                std::printf("  client certificates: none asked for\n");
            }
            std::printf("  certificate login: %s\n", tls.flag("certificate_login") ? "on" : "off");
        }
        if (reply.flag("restart_required")) std::printf("the running server is behind these settings - restart it to apply them\n");
    } else if (action == "check") {
        std::printf("these settings would load\n");
    } else {
        std::printf("stored%s\n", reply.flag("restarting") ? " - the server is restarting to apply them"
                                   : reply.flag("restart_required") ? " - restart the server to apply them"
                                   : reply.flag("tls_applied") ? " - and the TLS listener is serving it now" : "");
    }
    return 0;
}

// modbee-mqtt provision <key> [--name N] - what a device does on first boot:
// register with a provisioning key and receive its own login. For a device
// that cannot provision itself (configure it with what this prints), and for
// trying the flow from a terminal.
int cmdProvision(int argc, char** argv) {
    // The key is the first argument, not an option: --key is already the
    // TLS client key, for a device that also uses mutual TLS.
    static const std::vector<ArgSpec> specs = withConnectionSpecs({
        {"name", 'n', true, "the device's name, which becomes its user name (default: --id)"},
    });
    Args args;
    if (!args.parse(argc, argv, 2, specs)) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str());
        return 2;
    }
    if (args.has("help") || args.positional().size() != 1) {
        Args::printHelp("modbee-mqtt provision <provisioning key> --name <device>", specs);
        return args.has("help") ? 0 : 2;
    }
    CliClient cli;
    std::string error;
    if (!cli.configure(args, "modbee-device", error)) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", error.c_str());
        return 2;
    }
    // The device's name is its Client Identifier, and the key its password.
    const std::string name = args.has("name") ? args.get("name") : cli.connection.clientId;
    cli.connection.clientId = name;
    cli.connection.hasUserName = true;
    cli.connection.userName = "$provision";
    const std::string key = args.positional()[0];
    cli.connection.hasPassword = true;
    cli.connection.password.assign(key.begin(), key.end());
    cli.client.reconfigure(cli.connection);

    struct State { std::string reply; bool answered = false; bool subscribed = false; } state;
    cli.client.onMessage([](void* c, const MqttMessage& m) {
        State& s = *static_cast<State*>(c);
        s.reply.assign((const char*)m.payload.data, m.payload.length);
        s.answered = true;
    }, &state);
    if (!cli.connectAndWait(10000)) return 3;
    const std::string base = "$modbee/provision/" + name;
    cli.client.subscribe((base + "/reply").c_str(), MQ_QOS_1,
                         [](void* c, MqttResult, uint16_t) { static_cast<State*>(c)->subscribed = true; }, &state);
    cli.pollUntil([&] { return state.subscribed; }, 10000);
    cli.client.publish((base + "/request").c_str(), (const uint8_t*)"{}", 2, MQ_QOS_1, false);
    cli.pollUntil([&] { return state.answered; }, 15000);
    cli.shutdown();
    if (!state.answered) {
        std::fprintf(stderr, "modbee-mqtt: no answer from the broker\n");
        return 1;
    }
    json::Value reply;
    json::parse(state.reply, reply);
    if (cli.json) {
        std::printf("%s\n", state.reply.c_str());
    } else if (reply.str("status") == "ok") {
        std::printf("provisioned %s\n  username: %s\n  password: %s\n  (shown once - store it in the device)\n",
                    name.c_str(), reply.str("username").c_str(), reply.str("password").c_str());
    } else if (reply.str("status") == "pending") {
        std::printf("%s is waiting for approval: `modbee-mqtt user approve %s`, then run this again\n",
                    name.c_str(), name.c_str());
    } else {
        std::printf("refused: %s\n", reply.str("reason").c_str());
    }
    return reply.str("status") == "ok" ? 0 : 1;
}

// modbee-mqtt restore <backup> [--database path] - puts a backup of the login
// database back, with the broker STOPPED (it is a file operation, not a
// request). In Docker:
//   docker compose stop modbee
//   docker compose run --rm --no-deps modbee restore /var/lib/modbee/backups/auth-....db
//   docker compose start modbee
int cmdRestore(int argc, char** argv) {
    static const std::vector<ArgSpec> specs = {
        {"database", 'd', true, "the login database to replace (default /var/lib/modbee/auth.db)"},
        {"help", 0, false, "show this help"},
    };
    Args args;
    if (!args.parse(argc, argv, 2, specs)) {
        std::fprintf(stderr, "modbee-mqtt: %s\n", args.error().c_str());
        return 2;
    }
    if (args.has("help") || args.positional().size() != 1) {
        Args::printHelp("modbee-mqtt restore <backup file>   (with the broker stopped)", specs);
        return args.has("help") ? 0 : 2;
    }
#if defined(MODBEE_HAVE_SERVER)
    const std::string from = args.positional()[0];
    const std::string to = args.get("database", "/var/lib/modbee/auth.db");
    std::string error;
    if (!AuthStore::restore(from, to, error)) {
        std::fprintf(stderr, "modbee-mqtt restore: %s\n", error.c_str());
        return 1;
    }
    std::printf("restored %s from %s - start the broker\n", to.c_str(), from.c_str());
    return 0;
#else
    std::fprintf(stderr, "modbee-mqtt restore: this build has no server tier (Linux only)\n");
    return 2;
#endif
}

// modbee-mqtt admin - THE ADMIN LOGIN, SET ON THE SERVER ITSELF.
//
// Not a request over MQTT like every command above: it is how the first
// admin is made, when there is nobody yet to ask, and how a lost admin
// password is replaced. So it writes the login database directly - which only
// someone who may write that file can do (root; Administrator on Windows) -
// and a running server takes the change within a second
// (AuthStore::noticeOutsideWrites), no restart.
int cmdAdmin(int argc, char** argv) {
    static const std::vector<ArgSpec> specs = {
        {"secret", 0, true, "the password (asked for, unseen, when not given)"},
        {"data", 0, true, "the server's folder, as `modbee-mqtt serve --data` (default /var/lib/modbee-mqtt; Windows: %ProgramData%\\ModBee\\modbee-mqtt)"},
        {"database", 'd', true, "the login database itself, as authentication.database in a modbee.yaml"},
        {"help", 0, false, "show this help"},
    };
    Args args;
    if (!args.parse(argc, argv, 2, specs)) {
        std::fprintf(stderr, "modbee-mqtt admin: %s\n", args.error().c_str());
        return 2;
    }
    if (args.has("help") || args.positional().size() > 1) {
        Args::printHelp("modbee-mqtt admin [<login, default admin>]   (on the server, as root / Administrator)\n\n"
                        "Adds the admin login, or gives it a new password. It works at once, on a running\n"
                        "server too.",
                        specs);
        return args.has("help") ? 0 : 2;
    }
#if defined(MODBEE_HAVE_SERVER)
    const std::string name = args.positional().empty() ? std::string("admin") : args.positional()[0];
    bool nameOk = !name.empty() && name.size() <= 256 && name[0] != '$';
    for (char c : name) nameOk = nameOk && (unsigned char)c >= 0x20 && c != 0x7f;
    if (!nameOk) {
        std::fprintf(stderr, "modbee-mqtt admin: a login may not be empty, longer than 256, start with $, "
                             "or hold control characters\n");
        return 2;
    }
    const std::string folder = args.has("data") ? args.get("data") : cliDataDirectory();
    const std::string path = args.has("database") ? args.get("database") : cliInFolder(folder, "auth.db");

    std::string secret = args.get("secret", "");
    if (!args.has("secret")) {
        const std::string prompt = "Password for " + name + ": ";
        if (!cliReadSecret(prompt.c_str(), secret)) return 2;
        if (cliIsTerminal()) {
            std::string again;
            if (!cliReadSecret("Again: ", again)) return 2;
            if (again != secret) {
                std::fprintf(stderr, "modbee-mqtt admin: the two were not the same - nothing changed\n");
                return 2;
            }
        }
    }
    if (secret.empty()) {
        std::fprintf(stderr, "modbee-mqtt admin: a password is required\n");
        return 2;
    }

#if !defined(_WIN32)
    // AS THE SERVER'S OWN USER, when run as root: SQLite's journal files
    // belong to whoever writes, and the server must still be able to write
    // after this has gone.
    if (geteuid() == 0) {
        struct stat owner;
        if ((::stat(path.c_str(), &owner) == 0 || ::stat(folder.c_str(), &owner) == 0) && owner.st_uid != 0) {
            if (setgid(owner.st_gid) != 0 || setuid(owner.st_uid) != 0) {
                std::fprintf(stderr, "modbee-mqtt admin: cannot act as the server's user\n");
                return 1;
            }
        }
    }
#endif
    const size_t slash = path.find_last_of("/\\");
    if (slash != std::string::npos && slash > 0 && !cliMakeDirectories(path.substr(0, slash))) {
        std::fprintf(stderr, "modbee-mqtt admin: cannot make the folder %s\n", path.substr(0, slash).c_str());
        return 1;
    }
    AuthStore store;
    std::string why;
    if (!store.open(path, 0, why)) {
        std::fprintf(stderr, "modbee-mqtt admin: %s: %s (run it as root, or as Administrator on Windows)\n",
                     path.c_str(), why.c_str());
        return 1;
    }
    AuthUser user;
    const bool existed = store.findUser(name, user);
    const int64_t now = (int64_t)std::time(nullptr);
    if (!existed) {
        user = AuthUser();
        user.username = name;
        user.created = now;
    }
    user.hash = auth::hashChosen(secret);
    user.generated = false;
    user.admin = true;
    user.enabled = true;
    user.pending = false;
    user.updated = now;
    if (store.putUser(user, true) != AuthResult::Ok) {
        std::fprintf(stderr, "modbee-mqtt admin: %s could not be written\n", path.c_str());
        return 1;
    }
    store.close();
    std::printf("%s admin login \"%s\" in %s - it works now, no restart\n",
                existed ? "changed the password of the" : "added the", name.c_str(), path.c_str());
    std::printf("  for example: modbee-mqtt user list -u %s -P '<password>'\n", name.c_str());
    return 0;
#else
    std::fprintf(stderr, "modbee-mqtt admin: this build has no server tier\n");
    return 2;
#endif
}
