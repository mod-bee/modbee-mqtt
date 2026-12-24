// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

// THE APPLICATION API, over gRPC, the way an application beside the server
// reaches it on Windows and Linux alike: TCP on loopback, with the token.
// A call without the token is refused; Hello answers; a consumer group gets
// a device's message, with who published it; Publish reaches a device.

#include "TestClient.h"

#include "ShardedBroker.h"
#include "RetainedKeeper.h"
#include "AppHub.h"
#include "AppAdmin.h"
#include "AppConnections.h"
#include "SparkplugAware.h"
#include "ApiServer.h"
#include "Authority.h"
#include "BrokerEvents.h"
#include "transport/MqttIdentity.h"
#include "transport/MqttTlsTransport.h"
#include "modbee/app/v1/app.grpc.pb.h"
#include "modbee/sparkplug/v1/wire.pb.h"
#include "sqlite3.h"
#if defined(__linux__)
#if defined(__linux__)
#include <sys/resource.h>
#endif
#include <unistd.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#endif

#include <zlib.h>
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#if defined(__SANITIZE_ADDRESS__)
#define MODBEE_TEST_ASAN 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define MODBEE_TEST_ASAN 1
#endif
#endif
#if defined(MODBEE_TEST_ASAN)
// The sanitizer's own count of what is allocated (its runtime has it; not
// every compiler installs its header).
extern "C" size_t __sanitizer_get_current_allocated_bytes(void);
#endif

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <set>
#include <mutex>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <regex>
#include <sstream>
#include <thread>

using check::Client;
using check::Fleet;
using check::equal;
using check::ok;
using check::section;

namespace v1 = modbee::app::v1;

namespace {

const char* const kToken = "api-tests-token";

struct Server {
    AppHub hub{AppHubConfig()};
    AppAdmin admin;
    SparkplugAware aware;
    std::unique_ptr<AppConnections> connections;
    ShardExtensionChain chain;
    ShardedBroker broker;
    ApiServer api;
    std::string target;     // host:port for a gRPC channel
    bool started = false;

    // `directory`: where the connections keep their state ("": nowhere).
    explicit Server(uint32_t largeCalls = 0, const std::string& directory = "") {
        chain.add(&hub);
        chain.add(&admin);
        chain.add(&aware);
        ShardedBrokerConfig c;
        c.address = "127.0.0.1";
        c.port = 0;
        c.shards = 2;
        c.broker.maxRetained = 20000;     // past DeleteRetained's chunk, twice
        c.extension = &chain;
        if (!broker.start(c)) return;
        ApiServerConfig a;
        a.addresses.push_back("tcp://127.0.0.1:0");
        a.token = kToken;
        a.serverVersion = "modbee-mqtt test";
        a.serverId = "api-tests";
        a.largeCalls = largeCalls;
        // Connections - one to this server itself among them, which is where a
        // Sparkplug host on its own devices runs.
        connections.reset(new AppConnections(hub, directory));
        connections->reachThisServer([this](AppConnections::ThisServer& where) {
            where.port = broker.port();
            return where.port != 0;
        });
        std::string error;
        connections->start(error);
        ApiServer::Services s;
        s.messages = &hub;
        s.admin = &admin;
        s.server = &broker;
        s.connections = connections.get();
        s.sparkplugAware = [this] { return aware.enabled(); };
        s.setSparkplugAware = [this](bool on) { aware.enable(on); };
        std::string why;
        started = api.start(a, s, why);
        if (!started) std::printf("    api: %s\n", why.c_str());
        else target = api.listening()[0].substr(6);
    }
    ~Server() {
        api.stop();
        if (connections) connections->stop();
        broker.stop();
    }
    std::shared_ptr<grpc::Channel> channel() {
        return grpc::CreateChannel(target, grpc::InsecureChannelCredentials());
    }
};

void authorize(grpc::ClientContext& context) {
    context.AddMetadata("authorization", std::string("Bearer ") + kToken);
}

void helloAndToken(Server& server) {
    section("loopback TCP with the token");
    ok(server.started, "the API listens on " + server.target);
    auto system = v1::System::NewStub(server.channel());
    {
        grpc::ClientContext context;
        v1::HelloRequest request;
        v1::HelloReply reply;
        equal<int>("without the token: UNAUTHENTICATED", system->Hello(&context, request, &reply).error_code(),
                   grpc::StatusCode::UNAUTHENTICATED);
    }
    grpc::ClientContext context;
    authorize(context);
    v1::HelloRequest request;
    request.set_api_version("1.0");
    v1::HelloReply reply;
    ok(system->Hello(&context, request, &reply).ok() && reply.server_id() == "api-tests",
       "with it: Hello answers, its server id");
}

void consumeAndPublish(Server& server) {
    section("Messages: a consumer group gets a device's message; Publish reaches a device");
    auto messages = v1::Messages::NewStub(server.channel());
    grpc::ClientContext context;
    authorize(context);
    std::unique_ptr<grpc::ClientReaderWriter<v1::ConsumeUp, v1::ConsumeDown>> stream(messages->Consume(&context));
    v1::ConsumeUp open;
    open.mutable_open()->set_group("ingest");
    open.mutable_open()->add_filters("plant/#");
    stream->Write(open);
    v1::ConsumeDown down;
    ok(stream->Read(&down) && down.has_opened(), "a member opens the group");

    std::mutex lock;
    std::vector<v1::Delivery> got;
    std::thread reader([&] {
        v1::ConsumeDown d;
        while (stream->Read(&d)) {
            if (!d.has_delivery()) continue;
            v1::ConsumeUp ack;
            ack.mutable_ack()->add_ids(d.delivery().id());
            stream->Write(ack);
            std::lock_guard<std::mutex> guard(lock);
            got.push_back(d.delivery());
        }
    });

    Fleet fleet(server.broker.port());
    Client& device = fleet.make("pump-1");
    device.subscribe("cmd/pump-1/#", MQ_QOS_1);
    ok(fleet.connected(device) && fleet.until([&] { return device.subscribed >= 1; }), "a device connects");
    device.publish("plant/pump-1/pressure", "3.2", MQ_QOS_1);
    const bool delivered = fleet.until([&] {
        std::lock_guard<std::mutex> guard(lock);
        return !got.empty();
    });
    {
        std::lock_guard<std::mutex> guard(lock);
        ok(delivered && got[0].topic() == "plant/pump-1/pressure" && got[0].payload() == "3.2" &&
               got[0].publisher().client_id() == "pump-1",
           "the group gets it, with the device that published it");
    }

    grpc::ClientContext publishContext;
    authorize(publishContext);
    v1::PublishRequest publish;
    publish.mutable_message()->set_topic("cmd/pump-1/speed");
    publish.mutable_message()->set_payload("1450");
    publish.mutable_message()->set_qos(1);
    publish.set_confirm(v1::CONFIRM_DELIVERED);
    v1::PublishReply reply;
    // The device answers while Publish waits for its acknowledgement: polled
    // on a thread of its own meanwhile.
    std::atomic<bool> waiting{true};
    std::thread devicePoll([&] {
        while (waiting) {
            fleet.poll();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    const grpc::Status status = messages->Publish(&publishContext, publish, &reply);
    waiting = false;
    devicePoll.join();
    if (!status.ok() || reply.outcome() != v1::PUBLISH_DELIVERED) {
        std::printf("    status %d %s, outcome %s, matched %u acknowledged %u\n", (int)status.error_code(),
                    status.error_message().c_str(), v1::PublishOutcome_Name(reply.outcome()).c_str(), reply.matched(),
                    reply.acknowledged());
    }
    ok(status.ok() && reply.outcome() == v1::PUBLISH_DELIVERED, "Publish, answered once the device acknowledged it");
    ok(fleet.until([&] { return !device.got.empty(); }) && device.got[0].payload == "1450", "the device has it");

    context.TryCancel();
    reader.join();
}

// A birth with something of every kind in it.
v1::SparkplugPayload everything() {
    v1::SparkplugPayload p;
    p.set_timestamp(1793000000000ull);
    p.set_seq(0);
    auto metric = [&](const char* name, v1::SparkplugDataType type) {
        v1::SparkplugMetric* m = p.add_metrics();
        m->set_name(name);
        m->set_datatype(type);
        m->set_alias((uint64_t)p.metrics_size());
        return m;
    };
    metric("i8", v1::DATATYPE_INT8)->mutable_value()->set_int_value(-5);
    metric("i64", v1::DATATYPE_INT64)->mutable_value()->set_int_value(-9000000000ll);
    metric("u64", v1::DATATYPE_UINT64)->mutable_value()->set_uint_value(18000000000000000000ull);
    metric("f", v1::DATATYPE_FLOAT)->mutable_value()->set_float_value(1.5f);
    metric("d", v1::DATATYPE_DOUBLE)->mutable_value()->set_double_value(-2.25);
    metric("b", v1::DATATYPE_BOOLEAN)->mutable_value()->set_boolean_value(true);
    metric("s", v1::DATATYPE_STRING)->mutable_value()->set_string_value("pump \"7\"");
    metric("t", v1::DATATYPE_DATETIME)->mutable_value()->set_uint_value(1793000000123ull);
    metric("raw", v1::DATATYPE_BYTES)->mutable_value()->set_bytes_value(std::string("\0\1\2", 3));
    metric("null", v1::DATATYPE_INT32)->set_is_null(true);
    v1::SparkplugArray* a = metric("i16s", v1::DATATYPE_INT16_ARRAY)->mutable_value()->mutable_array_value();
    for (int v : {-32768, -1, 0, 32767}) a->add_ints(v);
    a = metric("bits", v1::DATATYPE_BOOLEAN_ARRAY)->mutable_value()->mutable_array_value();
    for (int i = 0; i < 10; i++) a->add_booleans(i % 3 == 0);
    a = metric("names", v1::DATATYPE_STRING_ARRAY)->mutable_value()->mutable_array_value();
    a->add_strings("a");
    a->add_strings("");
    a->add_strings("ccc");
    a = metric("ds", v1::DATATYPE_DOUBLE_ARRAY)->mutable_value()->mutable_array_value();
    a->add_doubles(0.5);
    a->add_doubles(-1e300);
    v1::SparkplugDataSet* set = metric("table", v1::DATATYPE_DATASET)->mutable_value()->mutable_dataset_value();
    set->add_columns("n");
    set->add_columns("name");
    set->add_types(v1::DATATYPE_INT32);
    set->add_types(v1::DATATYPE_STRING);
    v1::SparkplugRow* row = set->add_rows();
    row->add_values()->set_int_value(-3);
    row->add_values()->set_string_value("x");
    v1::SparkplugTemplate* t = metric("Motor", v1::DATATYPE_TEMPLATE)->mutable_value()->mutable_template_value();
    t->set_version("1.0");
    t->set_is_definition(true);
    v1::SparkplugMetric* rpm = t->add_metrics();
    rpm->set_name("rpm");
    rpm->set_datatype(v1::DATATYPE_UINT16);
    rpm->mutable_value()->set_uint_value(1450);
    v1::SparkplugParameter* param = t->add_parameters();
    param->set_name("poles");
    param->set_type(v1::DATATYPE_INT32);
    param->mutable_value()->set_int_value(4);
    v1::SparkplugMetric* level = metric("level", v1::DATATYPE_DOUBLE);
    level->mutable_value()->set_double_value(3.2);
    level->set_is_historical(true);
    level->set_timestamp(1792999999000ull);
    v1::SparkplugProperty* unit = level->add_properties();
    unit->set_key("engUnit");
    unit->set_type(v1::DATATYPE_STRING);
    unit->mutable_value()->set_string_value("m");
    v1::SparkplugProperty* nested = level->add_properties();
    nested->set_key("limits");
    nested->set_type(v1::DATATYPE_PROPERTY_SET);
    v1::SparkplugProperty* high = nested->mutable_set()->add_properties();
    high->set_key("high");
    high->set_type(v1::DATATYPE_DOUBLE);
    high->mutable_value()->set_double_value(9.5);
    level->mutable_metadata()->set_description("tank level");
    return p;
}

void sparkplugCodec(Server& server) {
    section("Sparkplug B through the API: every datatype, decoded and encoded, delivered decoded, published typed");
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    const v1::SparkplugPayload birth = everything();
    for (bool compress : {false, true}) {
        grpc::ClientContext encodeContext;
        authorize(encodeContext);
        v1::SparkplugEncodeRequest encode;
        *encode.mutable_payload() = birth;
        encode.set_compress(compress);
        v1::SparkplugEncodeReply bytes;
        ok(sparkplug->Encode(&encodeContext, encode, &bytes).ok() && !bytes.payload().empty(),
           compress ? "Encode, compressed (DEFLATE)" : "Encode every datatype");
        grpc::ClientContext decodeContext;
        authorize(decodeContext);
        v1::SparkplugDecodeRequest decode;
        decode.set_topic("spBv1.0/plant/NBIRTH/gw-1");
        decode.set_payload(bytes.payload());
        v1::SparkplugMessage read;
        ok(sparkplug->Decode(&decodeContext, decode, &read).ok() && read.error().empty() &&
               read.kind() == v1::SPARKPLUG_NBIRTH && read.group() == "plant" && read.node() == "gw-1",
           "  Decode: an NBIRTH, its group and node");
        v1::SparkplugPayload back = read.payload();
        equal<bool>("  says whether it came compressed", back.compressed(), compress);
        back.set_compressed(false);
        ok(back.SerializeAsString() == birth.SerializeAsString(),
           "  every metric back as it was: arrays, datasets, templates, nested properties, metadata, nulls");
    }

    // What the library's own codec (a board's, TCK-tested) writes, read here.
    {
        MqttSparkplugPayload board(8, 256);
        MqttSparkplugMetric m;
        m.name = board.intern("Inputs/Level");
        m.value.type = MqttSparkplugDataType::Int32;
        m.value.as.signedValue = -7;
        board.addMetric(m);
        MqttSparkplugMetric flag;
        flag.name = board.intern("Run");
        flag.value.type = MqttSparkplugDataType::Boolean;
        flag.value.as.boolean = true;
        board.addMetric(flag);
        board.hasSeq = true;
        board.seq = 3;
        std::vector<uint8_t> wire(512);
        MqttSparkplugError error = MqttSparkplugError::None;
        const size_t length = mq_sparkplugEncode(wire.data(), wire.size(), board, MqttSparkplugType::NData, error);
        grpc::ClientContext context;
        authorize(context);
        v1::SparkplugDecodeRequest decode;
        decode.set_topic("spBv1.0/plant/NDATA/plc-1");
        decode.set_payload(std::string((const char*)wire.data(), length));
        v1::SparkplugMessage read;
        sparkplug->Decode(&context, decode, &read);
        ok(read.payload().seq() == 3 && read.payload().metrics_size() == 2 &&
               read.payload().metrics(0).value().int_value() == -7 && read.payload().metrics(1).value().boolean_value(),
           "what the library's board codec writes reads here: seq, a negative Int32, a Boolean");
    }

    // A device's message, delivered decoded; a typed publish, reaching a device as Sparkplug bytes.
    auto messages = v1::Messages::NewStub(server.channel());
    grpc::ClientContext context;
    authorize(context);
    std::unique_ptr<grpc::ClientReaderWriter<v1::ConsumeUp, v1::ConsumeDown>> stream(messages->Consume(&context));
    v1::ConsumeUp open;
    open.mutable_open()->add_filters("spBv1.0/#");
    open.mutable_open()->set_sparkplug(true);
    stream->Write(open);
    v1::ConsumeDown down;
    ok(stream->Read(&down) && down.has_opened(), "a Consume stream with sparkplug: true");
    Fleet fleet(server.broker.port());
    Client& node = fleet.make("gw-1");
    node.subscribe("spBv1.0/plant/NCMD/gw-1", MQ_QOS_1);
    ok(fleet.connected(node) && fleet.until([&] { return node.subscribed >= 1; }), "an edge node connects");
    std::string bytes;
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEncodeRequest encode;
        *encode.mutable_payload() = birth;
        v1::SparkplugEncodeReply reply;
        sparkplug->Encode(&c, encode, &reply);
        bytes = reply.payload();
    }
    node.publish("spBv1.0/plant/DDATA/gw-1/tank", bytes, MQ_QOS_1);
    std::atomic<bool> got{false};
    v1::Delivery delivery;
    std::thread reader([&] {
        v1::ConsumeDown d;
        while (stream->Read(&d)) {
            if (!d.has_delivery()) continue;
            delivery = d.delivery();
            got = true;
            v1::ConsumeUp ack;
            ack.mutable_ack()->add_ids(d.delivery().id());
            stream->Write(ack);
            return;
        }
    });
    ok(fleet.until([&] { return got.load(); }), "  its DDATA is delivered");
    reader.join();
    ok(delivery.sparkplug().kind() == v1::SPARKPLUG_DDATA && delivery.sparkplug().device() == "tank" &&
           delivery.sparkplug().payload().metrics_size() == birth.metrics_size() &&
           delivery.sparkplug().payload().metrics(0).value().int_value() == -5,
       "  decoded: DDATA, its device, every metric typed");
    context.TryCancel();
    {
        grpc::ClientContext c;
        authorize(c);
        v1::PublishRequest publish;
        publish.mutable_message()->set_topic("spBv1.0/plant/NCMD/gw-1");
        publish.mutable_message()->set_qos(1);
        v1::SparkplugMetric* rebirth = publish.mutable_sparkplug()->add_metrics();
        rebirth->set_name("Node Control/Rebirth");
        rebirth->set_datatype(v1::DATATYPE_BOOLEAN);
        rebirth->mutable_value()->set_boolean_value(true);
        publish.mutable_sparkplug()->set_timestamp(1793000000000ull);
        v1::PublishReply reply;
        ok(messages->Publish(&c, publish, &reply).ok(), "Publish with a typed Sparkplug payload: an NCMD");
    }
    ok(fleet.until([&] { return !node.got.empty(); }), "  the node has it");
    if (!node.got.empty()) {
        MqttSparkplugPayload read(8, 256);
        const std::string& p = node.got[0].payload;
        ok(mq_sparkplugDecode((const uint8_t*)p.data(), p.size(), read) == MqttSparkplugError::None &&
               read.metricCount == 1 && std::string(read.metrics[0].name) == "Node Control/Rebirth" &&
               read.metrics[0].value.as.boolean,
           "  and the library's board codec reads it: Node Control/Rebirth = true");
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::PublishRequest publish;
        publish.mutable_message()->set_topic("spBv1.0/plant/NCMD/gw-1");
        v1::SparkplugMetric* bad = publish.mutable_sparkplug()->add_metrics();
        bad->set_name("x");
        bad->set_datatype(v1::DATATYPE_PROPERTY_SET);
        bad->mutable_value()->set_int_value(1);
        v1::PublishReply reply;
        equal<int>("a metric its datatype cannot carry: INVALID_ARGUMENT", messages->Publish(&c, publish, &reply).error_code(),
                   grpc::StatusCode::INVALID_ARGUMENT);
    }
    {
        // A DEFLATE bomb: a few kilobytes that inflate to 8 MiB of NULs, a
        // StringArray of eight million empty strings - which decoded to about
        // half a gigabyte. Refused, said why, and the server is still here.
        modbee::sparkplug::v1::Payload inner;
        modbee::sparkplug::v1::Payload::Metric* m = inner.add_metrics();
        m->set_name("bomb");
        m->set_datatype(v1::DATATYPE_STRING_ARRAY);
        m->set_bytes_value(std::string(8u << 20, '\0'));
        const std::string plain = inner.SerializeAsString();
        uLongf size = compressBound((uLong)plain.size());
        std::string packed(size, '\0');
        compress2((Bytef*)&packed[0], &size, (const Bytef*)plain.data(), (uLong)plain.size(), Z_BEST_COMPRESSION);
        packed.resize(size);
        modbee::sparkplug::v1::Payload outer;
        outer.set_uuid("SPBV1.0_COMPRESSED");
        outer.set_body(packed);
        modbee::sparkplug::v1::Payload::Metric* algorithm = outer.add_metrics();
        algorithm->set_name("algorithm");
        algorithm->set_datatype(v1::DATATYPE_STRING);
        algorithm->set_string_value("DEFLATE");
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDecodeRequest decode;
        decode.set_topic("spBv1.0/plant/NDATA/bomb");
        decode.set_payload(outer.SerializeAsString());
        v1::SparkplugMessage read;
        const grpc::Status status = sparkplug->Decode(&c, decode, &read);
        std::printf("  note  the bomb: %zu bytes, 8 MiB inflated\n", decode.payload().size());
        ok(status.ok(), "  the answer comes (no reply too large to take)");
        ok(read.payload().metrics_size() == 1 && read.payload().metrics(0).value().array_value().strings_size() == 0,
           "a DEFLATE bomb: its array is not expanded");
        ok(!read.error().empty(), "  and the answer says why");
        grpc::ClientContext h;
        authorize(h);
        v1::HelloRequest hello;
        v1::HelloReply reply;
        ok(v1::System::NewStub(server.channel())->Hello(&h, hello, &reply).ok(), "  the server answers on");
    }
}

// What a watcher on the broker has seen on a topic.
size_t seen(Client& c, const std::string& topic) {
    size_t n = 0;
    for (const check::Got& g : c.got) n += g.topic == topic ? 1 : 0;
    return n;
}

void sparkplugHost(Server& server) {
    section("a Sparkplug host in the server: STATE, aliases resolved in what it delivers, the registry, writes, rebirths");
    auto connections = v1::Connections::NewStub(server.channel());
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    auto messages = v1::Messages::NewStub(server.channel());
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("watcher");
    watcher.subscribe("spBv1.0/STATE/#", MQ_QOS_1);
    watcher.subscribe("spBv1.0/plant/NBIRTH/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.until([&] { return watcher.subscribed >= 2; }), "a watcher on STATE and births");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::ConnectionSpec local;
        local.set_id("local");
        local.set_this_server(true);
        local.set_client_id("sparkplug-host");
        v1::ConnectionInfo info;
        ok(connections->Put(&c, local, &info).ok(), "a connection to this server itself");
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostSpec host;
        host.set_id("h");
        host.set_connection("local");
        host.set_host_id("platform");
        host.add_groups("plant");
        host.set_reorder_timeout_ms(200);
        host.set_rebirth_min_interval_ms(0);
        v1::SparkplugHostInfo info;
        ok(sparkplug->PutHost(&c, host, &info).ok(), "PutHost on it");
    }
    ok(fleet.until([&] {
           for (const check::Got& g : watcher.got) {
               if (g.topic == "spBv1.0/STATE/platform" && g.payload.find("\"online\":true") != std::string::npos) return true;
           }
           return false;
       }),
       "  its STATE is born");

    grpc::ClientContext consumeContext;
    authorize(consumeContext);
    std::unique_ptr<grpc::ClientReaderWriter<v1::ConsumeUp, v1::ConsumeDown>> stream(messages->Consume(&consumeContext));
    v1::ConsumeUp open;
    open.mutable_open()->set_connection("local");
    open.mutable_open()->add_filters("spBv1.0/plant/#");
    open.mutable_open()->set_sparkplug(true);
    stream->Write(open);
    v1::ConsumeDown down;
    ok(stream->Read(&down) && down.has_opened(), "a Consume stream on the host's connection, sparkplug: true");
    std::mutex lock;
    std::vector<v1::SparkplugMessage> got;
    std::thread reader([&] {
        v1::ConsumeDown d;
        while (stream->Read(&d)) {
            if (!d.has_delivery()) continue;
            {
                std::lock_guard<std::mutex> guard(lock);
                got.push_back(d.delivery().sparkplug());
            }
            v1::ConsumeUp ack;
            ack.mutable_ack()->add_ids(d.delivery().id());
            stream->Write(ack);
        }
    });
    auto find = [&](v1::SparkplugKind kind, std::function<bool(const v1::SparkplugMessage&)> also) {
        std::lock_guard<std::mutex> guard(lock);
        for (const v1::SparkplugMessage& m : got) {
            if (m.kind() == kind && also(m)) return true;
        }
        return false;
    };

    // The library's edge node (a board's, TCK-tested): aliases in its data, datatypes only in its birth.
    MqttTcpTransport transport;
    transport.configure("127.0.0.1", server.broker.port());
    MqttSparkplugNode node(transport);
    node.group("plant");
    node.node("gw-1");
    node.server("127.0.0.1", server.broker.port());
    node.epochNow((uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::system_clock::now().time_since_epoch()).count());
    node.declare("Level", MqttSparkplugDataType::Int8);
    node.declareWritable("Setpoint", MqttSparkplugDataType::Double);
    node.addDevice("plc1");
    node.declareWritableFor("plc1", "Speed", MqttSparkplugDataType::Double);
    MqttSparkplugValue level;
    level.type = MqttSparkplugDataType::Int8;
    node.connect();
    auto run = [&](std::function<bool()> done, int ms = 5000) {
        return check::until(done, [&] { node.poll(); fleet.poll(); }, ms);
    };
    ok(run([&] { return node.isBorn(); }), "an edge node is born");
    level.as.signedValue = -5;
    node.set("Level", level);
    node.publishChanged();
    ok(run([&] {
           return find(v1::SPARKPLUG_NDATA, [](const v1::SparkplugMessage& m) {
               return m.payload().metrics_size() == 1 && m.payload().metrics(0).name() == "Level" &&
                      m.payload().metrics(0).datatype() == v1::DATATYPE_INT8 &&
                      m.payload().metrics(0).value().int_value() == -5 && m.payload().metrics(0).has_alias();
           });
       }),
       "its NDATA is delivered with the name and datatype its birth gave the alias: Level, Int8, -5");

    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugNodesRequest request;
        request.set_host("h");
        v1::SparkplugNodesReply reply;
        bool shown = false;
        if (sparkplug->ListNodes(&c, request, &reply).ok() && reply.nodes_size() == 1) {
            const v1::SparkplugNode& n = reply.nodes(0);
            for (const v1::SparkplugNodeMetric& m : n.metrics()) {
                if (m.name() == "Level") shown = n.online() && n.has_bd_seq() && m.value().int_value() == -5;
            }
        }
        ok(shown, "ListNodes: the node online, its bdSeq, Level's last value");
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugWriteRequest write;
        write.set_host("h");
        write.set_group("plant");
        write.set_node("gw-1");
        v1::SparkplugMetric* setpoint = write.add_metrics();
        setpoint->set_name("Setpoint");
        setpoint->mutable_value()->set_double_value(42.5);
        v1::SparkplugCommandReply reply;
        ok(sparkplug->Write(&c, write, &reply).ok() && reply.sent(), "Write Setpoint = 42.5 (an NCMD, by its alias)");
    }
    const int setpointAt = node.indexOf(nullptr, "Setpoint");
    MqttSparkplugValue written;
    ok(run([&] { return setpointAt >= 0 && node.commandPendingAt((size_t)setpointAt); }) &&
           node.takeAt((size_t)setpointAt, written) && written.as.float64 == 42.5,
       "  the node has it: 42.5");

    // Only to what is born now: a command its node could not read is refused, not called sent.
    auto deviceBorn = [&] {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugNodesRequest request;
        request.set_host("h");
        v1::SparkplugNodesReply reply;
        if (!sparkplug->ListNodes(&c, request, &reply).ok() || reply.nodes_size() != 1) return false;
        for (const std::string& d : reply.nodes(0).devices_online()) {
            if (d == "plc1") return true;
        }
        return false;
    };
    auto writeTo = [&](const std::string& group, const std::string& node, const std::string& device,
                       const std::string& metric, v1::SparkplugCommandReply& reply) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugWriteRequest write;
        write.set_host("h");
        write.set_group(group);
        write.set_node(node);
        write.set_device(device);
        v1::SparkplugMetric* m = write.add_metrics();
        m->set_name(metric);
        m->mutable_value()->set_double_value(7);
        return sparkplug->Write(&c, write, &reply);
    };
    node.deviceOnline("plc1");
    ok(run([&] { return deviceBorn(); }), "a device of the node is born");
    {
        v1::SparkplugCommandReply reply;
        ok(writeTo("plant", "gw-1", "plc1", "Speed", reply).ok() && reply.sent(), "  Write to it: a DCMD, sent");
    }
    const int speedAt = node.indexOf("plc1", "Speed");
    ok(run([&] { return speedAt >= 0 && node.commandPendingAt((size_t)speedAt); }) &&
           node.takeAt((size_t)speedAt, written) && written.as.float64 == 7,
       "  the node has it: 7");
    node.deviceOffline("plc1");
    ok(run([&] { return !deviceBorn(); }), "the device dies");
    {
        v1::SparkplugCommandReply reply;
        const grpc::Status s = writeTo("plant", "gw-1", "plc1", "Speed", reply);
        ok(s.error_code() == grpc::StatusCode::FAILED_PRECONDITION && !reply.sent() &&
               s.error_message().find("\"plc1\"") != std::string::npos &&
               s.error_message().find("not born") != std::string::npos,
           "  Write to it now: refused, FAILED_PRECONDITION, \"device \"plc1\" ... is not born\"");
    }
    {
        v1::SparkplugCommandReply reply;
        const grpc::Status s = writeTo("plant", "gw-1", "plc9", "Speed", reply);
        ok(s.error_code() == grpc::StatusCode::FAILED_PRECONDITION && !reply.sent(),
           "  Write to a device never born: refused");
    }
    {
        v1::SparkplugCommandReply reply;
        const grpc::Status s = writeTo("plant", "gw-9", "", "Setpoint", reply);
        ok(s.error_code() == grpc::StatusCode::FAILED_PRECONDITION &&
               s.error_message().find("not born") != std::string::npos,
           "  Write to a node never born: refused");
    }
    {
        v1::SparkplugCommandReply reply;
        const grpc::Status s = writeTo(std::string(130, 'g'), "gw-1", "", "Setpoint", reply);
        ok(s.error_code() == grpc::StatusCode::INVALID_ARGUMENT &&
               s.error_message().find("130 bytes") != std::string::npos &&
               s.error_message().find("at most 127") != std::string::npos,
           "  Write to a group of 130 bytes: INVALID_ARGUMENT, saying its length and the limit");
    }
    {
        // A UUID and a prefix - 50 bytes - is a Sparkplug id here; past 127 is not, and the refusal says why.
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostSpec host;
        host.set_id("long");
        host.set_connection("local");
        host.set_host_id(std::string(140, 'h'));
        v1::SparkplugHostInfo info;
        const grpc::Status s = sparkplug->PutHost(&c, host, &info);
        ok(!s.ok() && s.error_message().find("140 bytes") != std::string::npos &&
               s.error_message().find("at most 127") != std::string::npos,
           "PutHost with a host_id of 140 bytes: refused, saying its length and the limit");
        grpc::ClientContext c2;
        authorize(c2);
        v1::SparkplugEdgeNodeSpec edge;
        edge.set_id("long");
        edge.set_connection("local");
        edge.set_group("plant");
        edge.set_node("gw-1");
        edge.add_devices("bad/device");
        v1::SparkplugEdgeNodeInfo edgeInfo;
        const grpc::Status e = sparkplug->PutEdgeNode(&c2, edge, &edgeInfo);
        ok(!e.ok() && e.error_message().find("'/'") != std::string::npos,
           "PutEdgeNode with a device \"bad/device\": refused, saying it has a '/'");
    }

    const size_t births = seen(watcher, "spBv1.0/plant/NBIRTH/gw-1");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugRebirthRequest rebirth;
        rebirth.set_host("h");
        rebirth.set_group("plant");
        rebirth.set_node("gw-1");
        v1::SparkplugCommandReply reply;
        ok(sparkplug->Rebirth(&c, rebirth, &reply).ok() && reply.sent(), "Rebirth");
    }
    ok(run([&] { return seen(watcher, "spBv1.0/plant/NBIRTH/gw-1") > births; }), "  the node is born again");

    // A gap the reorder window does not close: a rebirth asked for, and the message marked.
    const size_t before = seen(watcher, "spBv1.0/plant/NBIRTH/gw-1");
    {
        v1::SparkplugPayload p;
        p.set_seq(200);
        p.set_timestamp(1793000000000ull);
        std::string bytes, error;
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEncodeRequest encode;
        *encode.mutable_payload() = p;
        v1::SparkplugEncodeReply reply;
        sparkplug->Encode(&c, encode, &reply);
        Client& rogue = fleet.make("rogue");
        ok(fleet.connected(rogue), "something publishes as the node, out of sequence");
        rogue.publish("spBv1.0/plant/NDATA/gw-1", reply.payload(), MQ_QOS_1);
    }
    ok(run([&] { return find(v1::SPARKPLUG_NDATA, [](const v1::SparkplugMessage& m) { return m.gap(); }); }),
       "  delivered marked gap");
    ok(run([&] { return seen(watcher, "spBv1.0/plant/NBIRTH/gw-1") > before; }),
       "  and once the reorder window passes, the node is asked to rebirth, and is born again");

    // A death whose bdSeq is not the live session's - an old Will, say - is no death.
    {
        v1::SparkplugPayload p;
        p.set_timestamp(1793000000000ull);
        v1::SparkplugMetric* bd = p.add_metrics();
        bd->set_name("bdSeq");
        bd->set_datatype(v1::DATATYPE_UINT64);
        bd->mutable_value()->set_uint_value(99);
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEncodeRequest encode;
        *encode.mutable_payload() = p;
        v1::SparkplugEncodeReply reply;
        sparkplug->Encode(&c, encode, &reply);
        Client& old = fleet.make("old-will");
        fleet.connected(old);
        old.publish("spBv1.0/plant/NDEATH/gw-1", reply.payload(), MQ_QOS_1);
    }
    ok(run([&] { return find(v1::SPARKPLUG_NDEATH, [](const v1::SparkplugMessage& m) { return m.stale(); }); }),
       "an NDEATH of a session already replaced: delivered marked stale");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugNodesRequest request;
        request.set_host("h");
        v1::SparkplugNodesReply reply;
        sparkplug->ListNodes(&c, request, &reply);
        ok(reply.nodes_size() == 1 && reply.nodes(0).online(), "  and the node is still online");
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostRef ref;
        ref.set_id("h");
        v1::Empty none;
        ok(sparkplug->DeleteHost(&c, ref, &none).ok(), "DeleteHost");
    }
    ok(fleet.until([&] {
           for (const check::Got& g : watcher.got) {
               if (g.topic == "spBv1.0/STATE/platform" && g.payload.find("\"online\":false") != std::string::npos) return true;
           }
           return false;
       }),
       "  its STATE made offline first");
    node.disconnect();
    run([] { return false; }, 200);
    consumeContext.TryCancel();
    reader.join();
}

void sparkplugEdgeNode(Server& server) {
    section("a Sparkplug edge node in the server: births, history while its host is away, data, a host's writes");
    auto connections = v1::Connections::NewStub(server.channel());
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    auto messages = v1::Messages::NewStub(server.channel());
    auto decode = [&](const check::Got& g) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDecodeRequest request;
        request.set_topic(g.topic);
        request.set_payload(g.payload);
        v1::SparkplugMessage out;
        sparkplug->Decode(&c, request, &out);
        return out;
    };
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("edge-watcher");
    watcher.subscribe("spBv1.0/plant2/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.until([&] { return watcher.subscribed >= 1; }), "a watcher on the group");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::ConnectionSpec edge;
        edge.set_id("edge");
        edge.set_this_server(true);
        edge.set_client_id("gw-9");
        v1::ConnectionInfo info;
        connections->Put(&c, edge, &info);
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeSpec spec;
        spec.set_id("gw");
        spec.set_connection("edge");
        spec.set_group("plant2");
        spec.set_node("gw-9");
        spec.set_primary_host_id("ph");
        spec.add_devices("plc1");
        v1::SparkplugMetricDeclaration* temp = spec.add_metrics();
        temp->set_name("Temp");
        temp->set_datatype(v1::DATATYPE_DOUBLE);
        temp->set_units("C");
        v1::SparkplugMetricDeclaration* run = spec.add_metrics();
        run->set_name("Run");
        run->set_device("plc1");
        run->set_datatype(v1::DATATYPE_BOOLEAN);
        run->set_writable(true);
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, spec, &info).ok() && !info.born(), "PutEdgeNode, waiting for its primary host");
    }
    auto setTemp = [&](double value, uint64_t at) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node("gw");
        v1::SparkplugMetric* m = request.add_metrics();
        m->set_name("Temp");
        m->mutable_value()->set_double_value(value);
        if (at) m->set_timestamp(at);
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
        return reply;
    };
    // Several values of the one metric in one call, as a gateway gathers a
    // second of a fast tag: every one goes, not only the last.
    auto setTemps = [&](const std::vector<std::pair<double, uint64_t>>& run) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node("gw");
        for (const auto& v : run) {
            v1::SparkplugMetric* m = request.add_metrics();
            m->set_name("Temp");
            m->mutable_value()->set_double_value(v.first);
            m->set_timestamp(v.second);
        }
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
        return reply;
    };
    fleet.until([&] { return false; }, 300);
    uint32_t kept = 0;
    for (int i = 1; i <= 3; i++) kept += setTemp(i, 1793000000000ull + (uint64_t)i).kept();
    equal<uint32_t>("its host away: three values kept", kept, 3);
    equal<uint32_t>("  three more of it in one call: each kept",
                    setTemps({{4, 1793000000004ull}, {5, 1793000000005ull}, {6, 1793000000006ull}}).kept(), 3);
    Client& host = fleet.make("ph-host");
    ok(fleet.connected(host), "the primary host comes online");
    host.publish("spBv1.0/STATE/ph", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
    auto births = [&](const char* topic) {
        size_t n = 0;
        for (const check::Got& g : watcher.got) n += g.topic == topic ? 1 : 0;
        return n;
    };
    ok(fleet.until([&] { return births("spBv1.0/plant2/NBIRTH/gw-9") >= 1 && births("spBv1.0/plant2/DBIRTH/gw-9/plc1") >= 1; }),
       "  it is born: NBIRTH, and a DBIRTH for its device");
    std::vector<double> history;
    ok(fleet.until([&] {
           history.clear();
           for (const check::Got& g : watcher.got) {
               if (g.topic != "spBv1.0/plant2/NDATA/gw-9") continue;
               const v1::SparkplugMessage read = decode(g);
               for (const v1::SparkplugMetric& m : read.payload().metrics()) {
                   if (m.is_historical()) history.push_back(m.value().double_value());
               }
           }
           return history.size() >= 6;
       }),
       "  what it kept is sent, is_historical");
    ok(history == std::vector<double>({1, 2, 3, 4, 5, 6}), "  in order, as it was set - all three of the one call");
    const v1::SparkplugEdgeNodeRef ref = [] { v1::SparkplugEdgeNodeRef r; r.set_id("gw"); return r; }();
    {
        v1::SparkplugValuesReply reply = setTemp(21.5, 0);
        ok(reply.sent() == 1 && reply.kept() == 0, "born: a value is sent at once");
    }
    ok(fleet.until([&] {
           for (const check::Got& g : watcher.got) {
               if (g.topic != "spBv1.0/plant2/NDATA/gw-9") continue;
               const v1::SparkplugMessage read = decode(g);
               for (const v1::SparkplugMetric& m : read.payload().metrics()) {
                   if (!m.is_historical() && m.value().double_value() == 21.5) return true;
               }
           }
           return false;
       }),
       "  an NDATA, live");
    {
        // Born, five of it in one call, one the same as the one before: four
        // entries in one NDATA, in order, each with its own timestamp.
        const uint64_t t0 = 1793000100000ull;
        const v1::SparkplugValuesReply reply =
            setTemps({{30, t0}, {31, t0 + 100}, {31, t0 + 200}, {32, t0 + 300}, {33, t0 + 400}});
        equal<uint32_t>("born, five of one metric in one call: four sent (one was the same again)", reply.sent(), 4);
        std::vector<double> got;
        std::vector<uint64_t> at;
        ok(fleet.until([&] {
               for (const check::Got& g : watcher.got) {
                   if (g.topic != "spBv1.0/plant2/NDATA/gw-9") continue;
                   const v1::SparkplugMessage read = decode(g);
                   got.clear();
                   at.clear();
                   for (const v1::SparkplugMetric& m : read.payload().metrics()) {
                       if (m.is_historical()) continue;
                       got.push_back(m.value().double_value());
                       at.push_back(m.timestamp());
                   }
                   if (got.size() == 4) return true;
               }
               return false;
           }),
           "  one NDATA carries all four");
        ok(got == std::vector<double>({30, 31, 32, 33}), "  in the order given");
        ok(at == std::vector<uint64_t>({t0, t0 + 100, t0 + 300, t0 + 400}), "  each with its own timestamp");
        const size_t birthsBefore = births("spBv1.0/plant2/NBIRTH/gw-9");
        grpc::ClientContext c;
        authorize(c);
        v1::Empty none;
        sparkplug->RebirthEdgeNode(&c, ref, &none);
        ok(fleet.until([&] {
               if (births("spBv1.0/plant2/NBIRTH/gw-9") <= birthsBefore) return false;
               const check::Got* newest = nullptr;
               for (const check::Got& g : watcher.got) {
                   if (g.topic == "spBv1.0/plant2/NBIRTH/gw-9") newest = &g;
               }
               const v1::SparkplugMessage birth = decode(*newest);
               for (const v1::SparkplugMetric& m : birth.payload().metrics()) {
                   if (m.name() == "Temp") return m.value().double_value() == 33;
               }
               return false;
           }),
           "  and the current value, in the next NBIRTH, is the last one given");
    }

    // A host's write: the application reads it on the connection, by name.
    uint64_t runAlias = 0;
    for (const check::Got& g : watcher.got) {
        if (g.topic != "spBv1.0/plant2/DBIRTH/gw-9/plc1") continue;
        const v1::SparkplugMessage read = decode(g);
               for (const v1::SparkplugMetric& m : read.payload().metrics()) {
            if (m.name() == "Run") runAlias = m.alias();
        }
    }
    ok(runAlias != 0, "the DBIRTH gave Run an alias");
    grpc::ClientContext consumeContext;
    authorize(consumeContext);
    std::unique_ptr<grpc::ClientReaderWriter<v1::ConsumeUp, v1::ConsumeDown>> stream(messages->Consume(&consumeContext));
    v1::ConsumeUp open;
    open.mutable_open()->set_connection("edge");
    open.mutable_open()->add_filters("spBv1.0/plant2/DCMD/gw-9/#");
    open.mutable_open()->set_sparkplug(true);
    stream->Write(open);
    v1::ConsumeDown down;
    stream->Read(&down);
    {
        v1::SparkplugPayload p;
        p.set_timestamp(1793000000000ull);
        v1::SparkplugMetric* run = p.add_metrics();
        run->set_alias(runAlias);
        run->set_datatype(v1::DATATYPE_BOOLEAN);
        run->mutable_value()->set_boolean_value(true);
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEncodeRequest encode;
        *encode.mutable_payload() = p;
        v1::SparkplugEncodeReply bytes;
        sparkplug->Encode(&c, encode, &bytes);
        host.publish("spBv1.0/plant2/DCMD/gw-9/plc1", bytes.payload(), MQ_QOS_0);
    }
    std::atomic<bool> written{false};
    std::thread reader([&] {
        v1::ConsumeDown d;
        while (stream->Read(&d)) {
            if (!d.has_delivery()) continue;
            const v1::SparkplugMessage& m = d.delivery().sparkplug();
            written = m.kind() == v1::SPARKPLUG_DCMD && m.payload().metrics_size() == 1 &&
                      m.payload().metrics(0).name() == "Run" && m.payload().metrics(0).value().boolean_value();
            return;
        }
    });
    ok(fleet.until([&] { return written.load(); }), "a host's DCMD reaches the application: Run = true, by name");
    consumeContext.TryCancel();
    reader.join();
    {
        grpc::ClientContext c;
        authorize(c);
        v1::Empty none;
        ok(sparkplug->DeleteEdgeNode(&c, ref, &none).ok(), "DeleteEdgeNode");
    }
    ok(fleet.until([&] { return births("spBv1.0/plant2/NDEATH/gw-9") >= 1; }), "  its NDEATH first");
}

// What a gateway needs of the edge node in the server: a quality with each
// value, properties in the births, devices changed in the session, store and
// forward's limits and rate, events before samples, watching, and a host that
// keeps what the births said.
void sparkplugEdgeChanges(Server& server) {
    section("an edge node changed while it runs: quality, properties, devices in the session, history limits and rate");
    auto connections = v1::Connections::NewStub(server.channel());
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    auto decode = [&](const check::Got& g) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDecodeRequest request;
        request.set_topic(g.topic);
        request.set_payload(g.payload);
        v1::SparkplugMessage out;
        sparkplug->Decode(&c, request, &out);
        return out;
    };
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("edge-changes-watcher");
    watcher.subscribe("spBv1.0/plant4/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.until([&] { return watcher.subscribed >= 1; }), "a watcher on the group");
    auto on = [&](const std::string& topic) {
        std::vector<v1::SparkplugMessage> out;
        for (const check::Got& g : watcher.got) {
            if (g.topic == topic) out.push_back(decode(g));
        }
        return out;
    };
    auto count = [&](const std::string& topic) {
        size_t n = 0;
        for (const check::Got& g : watcher.got) n += g.topic == topic ? 1 : 0;
        return n;
    };
    auto property = [](const v1::SparkplugMetric& m, const std::string& key) -> const v1::SparkplugProperty* {
        for (const v1::SparkplugProperty& p : m.properties()) {
            if (p.key() == key) return &p;
        }
        return nullptr;
    };
    auto quality = [&](const v1::SparkplugMetric& m) {
        const v1::SparkplugProperty* p = property(m, "Quality");
        return p ? (int)p->value().int_value() : -1;
    };
    for (const char* id : {"edge4", "host4", "edge5", "edge6"}) {
        grpc::ClientContext c;
        authorize(c);
        v1::ConnectionSpec spec;
        spec.set_id(id);
        spec.set_this_server(true);
        spec.set_client_id(std::string(id) + "-client");
        v1::ConnectionInfo info;
        connections->Put(&c, spec, &info);
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostSpec host;
        host.set_id("h4");
        host.set_connection("host4");
        host.set_host_id("reader4");
        host.add_groups("plant4");
        v1::SparkplugHostInfo info;
        ok(sparkplug->PutHost(&c, host, &info).ok(), "a host in the server, following the group");
    }
    // Online before the node is born: a host whose session begins asks every node it knows to be born again.
    fleet.until([&] {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostRef ref;
        ref.set_id("h4");
        v1::SparkplugHostInfo info;
        return sparkplug->GetHost(&c, ref, &info).ok() && info.online();
    });
    v1::SparkplugEdgeNodeSpec spec;
    spec.set_id("gw4");
    spec.set_connection("edge4");
    spec.set_group("plant4");
    spec.set_node("gw-4");
    spec.set_primary_host_id("ph4");
    spec.add_devices("plc1");
    spec.set_history_rate(20);
    {
        v1::SparkplugMetricDeclaration* alarm = spec.add_metrics();
        alarm->set_name("Alarm");
        alarm->set_datatype(v1::DATATYPE_STRING);
        alarm->set_history_first(true);
        v1::SparkplugMetricDeclaration* level = spec.add_metrics();
        level->set_name("Level");
        level->set_datatype(v1::DATATYPE_DOUBLE);
        level->set_units("m");
        level->set_low(0);
        level->set_high(10);
        v1::SparkplugProperty* description = level->add_properties();
        description->set_key("Description");
        description->set_type(v1::DATATYPE_STRING);
        description->mutable_value()->set_string_value(std::string(200, 'd') + " - raw water tank level");
        v1::SparkplugProperty* format = level->add_properties();
        format->set_key("Format");
        format->set_type(v1::DATATYPE_STRING);
        format->mutable_value()->set_string_value("%.2f");
        v1::SparkplugProperty* readOnly = level->add_properties();
        readOnly->set_key("readOnly");
        readOnly->set_type(v1::DATATYPE_BOOLEAN);
        readOnly->mutable_value()->set_boolean_value(true);
        v1::SparkplugMetricDeclaration* flow = spec.add_metrics();
        flow->set_name("Flow");
        flow->set_device("plc1");
        flow->set_datatype(v1::DATATYPE_FLOAT);
    }
    {
        v1::SparkplugEdgeNodeSpec wrong = spec;
        v1::SparkplugProperty* q = wrong.mutable_metrics(1)->add_properties();
        q->set_key("Quality");
        q->set_type(v1::DATATYPE_INT32);
        q->mutable_value()->set_int_value(192);
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        equal<int>("a declaration's Quality property: INVALID_ARGUMENT (a value's)",
                   sparkplug->PutEdgeNode(&c, wrong, &info).error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, spec, &info).ok() && !info.born() && info.spec().history_rate() == 20,
           "PutEdgeNode with properties, history_first and a history rate; waiting for its primary host");
    }
    // Watched from the start.
    grpc::ClientContext watchContext;
    authorize(watchContext);
    v1::SparkplugWatchEdgeNodesRequest watchRequest;
    watchRequest.add_ids("gw4");
    std::unique_ptr<grpc::ClientReader<v1::SparkplugEdgeNodeInfo>> watch(sparkplug->WatchEdgeNodes(&watchContext, watchRequest));
    std::mutex watchedLock;
    std::vector<v1::SparkplugEdgeNodeInfo> watched;
    std::thread watching([&] {
        v1::SparkplugEdgeNodeInfo info;
        while (watch->Read(&info)) {
            std::lock_guard<std::mutex> guard(watchedLock);
            watched.push_back(info);
        }
    });
    auto watchedThat = [&](const std::function<bool(const v1::SparkplugEdgeNodeInfo&)>& what) {
        std::lock_guard<std::mutex> guard(watchedLock);
        return std::any_of(watched.begin(), watched.end(), what);
    };
    ok(fleet.until([&] { return watchedThat([](const v1::SparkplugEdgeNodeInfo& i) { return !i.born(); }); }),
       "WatchEdgeNodes: its state now, not born");

    auto set = [&](const std::string& device, std::function<void(v1::SparkplugValuesRequest&)> fill) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node("gw4");
        request.set_device(device);
        fill(request);
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
        return reply;
    };
    auto withQuality = [](v1::SparkplugMetric* m, int64_t q) {
        v1::SparkplugProperty* p = m->add_properties();
        p->set_key("Quality");
        p->set_type(v1::DATATYPE_INT32);
        p->mutable_value()->set_int_value(q);
    };
    const uint64_t t0 = 1793000000000ull;
    uint32_t kept = 0;
    for (int i = 1; i <= 40; i++) {
        kept += set("", [&](v1::SparkplugValuesRequest& r) {
                    v1::SparkplugMetric* m = r.add_metrics();
                    m->set_name("Level");
                    m->mutable_value()->set_double_value(i);
                    m->set_timestamp(t0 + (uint64_t)i);
                }).kept();
    }
    kept += set("", [&](v1::SparkplugValuesRequest& r) {
                v1::SparkplugMetric* m = r.add_metrics();
                m->set_name("Alarm");
                m->mutable_value()->set_string_value("high level");
                m->set_timestamp(t0 + 50);
            }).kept();
    kept += set("plc1", [&](v1::SparkplugValuesRequest& r) {
                v1::SparkplugMetric* m = r.add_metrics();
                m->set_name("Flow");
                m->mutable_value()->set_float_value(2.5f);
                withQuality(m, 0);
            }).kept();
    equal<uint32_t>("its host away: 42 values kept, a Bad one among them", kept, 42);
    {
        v1::SparkplugValuesReply reply = set("", [&](v1::SparkplugValuesRequest& r) {
            v1::SparkplugMetric* a = r.add_metrics();
            a->set_name("Level");
            a->mutable_value()->set_double_value(1);
            v1::SparkplugProperty* d = a->add_properties();
            d->set_key("Description");
            d->set_type(v1::DATATYPE_STRING);
            d->mutable_value()->set_string_value("x");
            v1::SparkplugMetric* b = r.add_metrics();
            b->set_name("Level");
            b->mutable_value()->set_double_value(1);
            withQuality(b, 7);
            v1::SparkplugMetric* c = r.add_metrics();
            c->set_name("Level");
            c->mutable_value()->set_double_value(1);
            c->mutable_metadata()->set_content_type("text/plain");
        });
        ok(reply.refused_size() == 3 && reply.kept() == 0 && reply.refused(0).find("Description") != std::string::npos &&
               reply.refused(1).find("500") != std::string::npos && reply.refused(2).find("metadata") != std::string::npos,
           "SetValues refuses another property, a quality Sparkplug does not have, and metadata - never drops them");
    }
    Client& primary = fleet.make("ph4-host");
    ok(fleet.connected(primary), "the primary host comes online");
    primary.publish("spBv1.0/STATE/ph4", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
    ok(fleet.until([&] { return count("spBv1.0/plant4/NBIRTH/gw-4") >= 1 && count("spBv1.0/plant4/DBIRTH/gw-4/plc1") >= 1; }),
       "  born: NBIRTH and DBIRTH");
    const auto bornAt = std::chrono::steady_clock::now();
    std::map<std::string, uint64_t> alias;
    {
        const v1::SparkplugMessage birth = on("spBv1.0/plant4/NBIRTH/gw-4")[0];
        bool all = false;
        for (const v1::SparkplugMetric& m : birth.payload().metrics()) {
            alias[m.name()] = m.alias();
            if (m.name() != "Level") continue;
            const v1::SparkplugProperty* d = property(m, "Description");
            all = property(m, "engUnit") && property(m, "engUnit")->value().string_value() == "m" &&
                  property(m, "engLow") && property(m, "engHigh") && property(m, "engHigh")->value().double_value() == 10 &&
                  quality(m) == 192 && d && d->value().string_value().size() > 200 && property(m, "Format") &&
                  property(m, "readOnly") && property(m, "readOnly")->value().boolean_value();
        }
        ok(all, "  its NBIRTH: engUnit, engLow, engHigh, Quality, and Description (uncut), Format, readOnly");
        const v1::SparkplugMessage device = on("spBv1.0/plant4/DBIRTH/gw-4/plc1")[0];
        ok(device.payload().metrics_size() == 1 && quality(device.payload().metrics(0)) == 0 &&
               device.payload().metrics(0).value().float_value() == 2.5f,
           "  its DBIRTH: Flow at 2.5, Quality 0 - the quality it was given while not born");
        alias["Flow"] = device.payload().metrics(0).alias();
    }
    // History: the event first, then the samples, at 20 a second.
    auto historical = [&](const std::string& topic) {
        std::vector<v1::SparkplugMetric> out;
        for (const v1::SparkplugMessage& m : on(topic)) {
            for (const v1::SparkplugMetric& x : m.payload().metrics()) {
                if (x.is_historical()) out.push_back(x);
            }
        }
        return out;
    };
    ok(fleet.until([&] { return !historical("spBv1.0/plant4/NDATA/gw-4").empty(); }), "  what it kept is sent");
    ok(historical("spBv1.0/plant4/NDATA/gw-4")[0].alias() == alias["Alarm"],
       "  history_first's first: the alarm before the forty samples kept before it");
    fleet.until([&] { return std::chrono::steady_clock::now() - bornAt > std::chrono::milliseconds(1000); }, 3000);
    const size_t inASecond = historical("spBv1.0/plant4/NDATA/gw-4").size();
    ok(inASecond < 41, "  at history_rate: " + std::to_string(inASecond) + " of 41 within a second of the birth");
    ok(fleet.until([&] { return historical("spBv1.0/plant4/NDATA/gw-4").size() >= 41; }, 8000),
       "  and all of it, in time");
    ok(fleet.until([&] {
           const std::vector<v1::SparkplugMetric> sent = historical("spBv1.0/plant4/DDATA/gw-4/plc1");
           return sent.size() == 1 && quality(sent[0]) == 0;
       }),
       "  the device's kept value went with its Quality 0");
    ok(fleet.until([&] { return watchedThat([](const v1::SparkplugEdgeNodeInfo& i) { return i.born() && i.births() >= 2; }); }),
       "WatchEdgeNodes: born, its births counted");

    // Live: a quality that moves is news, the value the same or not.
    set("plc1", [&](v1::SparkplugValuesRequest& r) {
        v1::SparkplugMetric* m = r.add_metrics();
        m->set_name("Flow");
        m->mutable_value()->set_float_value(2.5f);
        withQuality(m, 192);
    });
    ok(fleet.until([&] {
           for (const v1::SparkplugMessage& m : on("spBv1.0/plant4/DDATA/gw-4/plc1")) {
               for (const v1::SparkplugMetric& x : m.payload().metrics()) {
                   if (!x.is_historical() && quality(x) == 192) return true;
               }
           }
           return false;
       }),
       "the same value, Good again: a DDATA saying Quality 192");

    // The host in the server kept what the births said.
    auto nodeMetric = [&](const std::string& device, const std::string& name) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugNodesRequest request;
        request.set_host("h4");
        request.set_node("gw-4");
        v1::SparkplugNodesReply reply;
        sparkplug->ListNodes(&c, request, &reply);
        v1::SparkplugNodeMetric out;
        for (const v1::SparkplugNode& n : reply.nodes()) {
            for (const v1::SparkplugNodeMetric& m : n.metrics()) {
                if (m.device() == device && m.name() == name) out = m;
            }
        }
        return out;
    };
    ok(fleet.until([&] {
           const v1::SparkplugNodeMetric level = nodeMetric("", "Level");
           bool description = false, format = false;
           for (const v1::SparkplugProperty& p : level.properties()) {
               description = description || (p.key() == "Description" && p.value().string_value().size() > 200);
               format = format || p.key() == "Format";
           }
           return description && format && level.has_quality() && level.quality() == 192;
       }),
       "ListNodes: Level's birth properties (Description, Format) and its Quality");
    ok(fleet.until([&] {
           const v1::SparkplugNodeMetric flow = nodeMetric("plc1", "Flow");
           return flow.has_quality() && flow.quality() == 192;
       }),
       "  Flow's quality the latest a DDATA gave");

    // Devices changed in the session: no NDEATH, no new bdSeq.
    uint32_t bdSeq = 0;
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id("gw4");
        v1::SparkplugEdgeNodeInfo info;
        sparkplug->GetEdgeNode(&c, ref, &info);
        bdSeq = info.bd_seq();
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDeviceSpec device;
        device.set_edge_node("gw4");
        device.set_device("plc2");
        v1::SparkplugMetricDeclaration* speed = device.add_metrics();
        speed->set_name("Speed");
        speed->set_datatype(v1::DATATYPE_DOUBLE);
        v1::SparkplugDeviceInfo info;
        ok(sparkplug->PutDevice(&c, device, &info).ok() && info.online() && info.metrics() == 1,
           "PutDevice: a device added while the node is born");
    }
    ok(fleet.until([&] { return count("spBv1.0/plant4/DBIRTH/gw-4/plc2") == 1; }), "  its DBIRTH");
    const size_t plc1Births = count("spBv1.0/plant4/DBIRTH/gw-4/plc1"), plc1Deaths = count("spBv1.0/plant4/DDEATH/gw-4/plc1");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDeviceSpec device;
        device.set_edge_node("gw4");
        device.set_device("plc1");
        v1::SparkplugMetricDeclaration* flow = device.add_metrics();
        flow->set_name("Flow");
        flow->set_datatype(v1::DATATYPE_FLOAT);
        v1::SparkplugMetricDeclaration* pressure = device.add_metrics();
        pressure->set_name("Pressure");
        pressure->set_datatype(v1::DATATYPE_DOUBLE);
        v1::SparkplugDeviceInfo info;
        ok(sparkplug->PutDevice(&c, device, &info).ok() && info.online() && info.metrics() == 2,
           "PutDevice: a born device given another metric");
    }
    auto lastIndex = [&](const std::string& topic) {
        long at = -1;
        for (size_t i = 0; i < watcher.got.size(); i++) {
            if (watcher.got[i].topic == topic) at = (long)i;
        }
        return at;
    };
    if (!ok(fleet.until([&] {
               return count("spBv1.0/plant4/DDEATH/gw-4/plc1") == plc1Deaths + 1 &&
                      count("spBv1.0/plant4/DBIRTH/gw-4/plc1") >= plc1Births + 1 &&
                      lastIndex("spBv1.0/plant4/DDEATH/gw-4/plc1") < lastIndex("spBv1.0/plant4/DBIRTH/gw-4/plc1");
           }),
            "  its DDEATH, then a DBIRTH")) {
        std::printf("    DDEATH %zu DBIRTH %zu NBIRTH %zu\n", count("spBv1.0/plant4/DDEATH/gw-4/plc1"),
                    count("spBv1.0/plant4/DBIRTH/gw-4/plc1"), count("spBv1.0/plant4/NBIRTH/gw-4"));
        for (const check::Got& g : watcher.got) {
            if (g.topic.find("gw-4") != std::string::npos && g.topic.find("DATA") == std::string::npos) {
                std::printf("      %s seq %llu\n", g.topic.c_str(), (unsigned long long)decode(g).payload().seq());
            }
        }
    }
    {
        const std::vector<v1::SparkplugMessage> births = on("spBv1.0/plant4/DBIRTH/gw-4/plc1");
        const v1::SparkplugPayload& again = births.back().payload();
        uint64_t flowAlias = 0;
        float flowValue = 0;
        for (const v1::SparkplugMetric& m : again.metrics()) {
            if (m.name() != "Flow") continue;
            flowAlias = m.alias();
            flowValue = m.value().float_value();
        }
        ok(again.metrics_size() == 2 && flowAlias != 0 && flowAlias != alias["Flow"] && flowValue == 2.5f,
           "  with both metrics, Flow's value carried over and a new alias (never an old one)");
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDeviceRef ref;
        ref.set_edge_node("gw4");
        ref.set_device("plc2");
        v1::Empty none;
        ok(sparkplug->DeleteDevice(&c, ref, &none).ok(), "DeleteDevice");
    }
    ok(fleet.until([&] { return count("spBv1.0/plant4/DDEATH/gw-4/plc2") == 1; }), "  its DDEATH");
    const size_t nbirths = count("spBv1.0/plant4/NBIRTH/gw-4");
    {
        v1::SparkplugEdgeNodeSpec again = spec;
        v1::SparkplugMetricDeclaration* mode = again.add_metrics();
        mode->set_name("Mode");
        mode->set_datatype(v1::DATATYPE_STRING);
        again.clear_devices();
        again.add_devices("plc1");
        v1::SparkplugMetricDeclaration* pressure = again.add_metrics();
        pressure->set_name("Pressure");
        pressure->set_device("plc1");
        pressure->set_datatype(v1::DATATYPE_DOUBLE);
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, again, &info).ok() && info.born() && info.bd_seq() == bdSeq,
           "PutEdgeNode with a node metric more: still born, the same bdSeq");
    }
    ok(fleet.until([&] { return count("spBv1.0/plant4/NBIRTH/gw-4") >= nbirths + 1; }), "  a rebirth in the session");
    {
        const v1::SparkplugMessage birth = on("spBv1.0/plant4/NBIRTH/gw-4").back();
        bool mode = false;
        for (const v1::SparkplugMetric& m : birth.payload().metrics()) mode = mode || m.name() == "Mode";
        ok(mode, "  its NBIRTH declares Mode");
    }
    fleet.until([] { return false; }, 300);
    equal<size_t>("and in all of it no NDEATH", count("spBv1.0/plant4/NDEATH/gw-4"), 0);
    watchContext.TryCancel();
    watching.join();

    // What it keeps, by bytes and by age.
    v1::SparkplugEdgeNodeSpec tight;
    tight.set_id("gw5");
    tight.set_connection("edge5");
    tight.set_group("plant4");
    tight.set_node("gw-5");
    tight.set_primary_host_id("nobody");
    tight.set_history_max_bytes(400);
    {
        v1::SparkplugMetricDeclaration* level = tight.add_metrics();
        level->set_name("Level");
        level->set_datatype(v1::DATATYPE_DOUBLE);
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        sparkplug->PutEdgeNode(&c, tight, &info);
    }
    for (int i = 0; i < 50; i++) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node("gw5");
        v1::SparkplugMetric* m = request.add_metrics();
        m->set_name("Level");
        m->mutable_value()->set_double_value(i);
        m->set_timestamp((uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::system_clock::now().time_since_epoch()).count() - 60000);
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
    }
    auto gw5 = [&] {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id("gw5");
        v1::SparkplugEdgeNodeInfo info;
        sparkplug->GetEdgeNode(&c, ref, &info);
        return info;
    };
    {
        const v1::SparkplugEdgeNodeInfo info = gw5();
        ok(info.history() > 0 && info.history() < 50 && info.history_bytes() <= 400 &&
               info.history_lost() + info.history() == 50 && info.history_dropping(),
           "history_max_bytes 400: " + std::to_string(info.history()) + " kept in " +
               std::to_string(info.history_bytes()) + " bytes, the oldest dropped and counted, history_dropping");
    }
    tight.set_history_max_age_ms(30000);
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, tight, &info).ok(), "history_max_age_ms 30 s, changed live");
    }
    ok(fleet.until([&] { return gw5().history() == 0 && gw5().history_lost() == 50; }, 5000),
       "  values a minute old are dropped, and counted");

    // Lost by age alone, with younger values still kept: said, as a limit's
    // drop is (history_dropping) - it was counted in history_lost unsaid.
    v1::SparkplugEdgeNodeSpec aged = tight;
    aged.set_id("gw6");
    aged.set_connection("edge6");
    aged.set_node("gw-6");
    aged.clear_history_max_bytes();
    aged.set_history_max_age_ms(30000);
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        sparkplug->PutEdgeNode(&c, aged, &info);
    }
    for (int i = 0; i < 10; i++) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node("gw6");
        v1::SparkplugMetric* m = request.add_metrics();
        m->set_name("Level");
        m->mutable_value()->set_double_value(i);
        m->set_timestamp((uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::system_clock::now().time_since_epoch()).count() - (i < 5 ? 60000 : 0));
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
    }
    auto gw6 = [&] {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id("gw6");
        v1::SparkplugEdgeNodeInfo info;
        sparkplug->GetEdgeNode(&c, ref, &info);
        return info;
    };
    ok(fleet.until([&] { const v1::SparkplugEdgeNodeInfo i = gw6(); return i.history_lost() == 5 && i.history() == 5; }, 5000),
       "history_max_age_ms alone: the 5 a minute old dropped, the 5 new kept");
    ok(gw6().history_dropping(), "  the loss by age is said (history_dropping), not only counted");
    for (const char* id : {"gw4", "gw5", "gw6"}) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id(id);
        v1::Empty none;
        sparkplug->DeleteEdgeNode(&c, ref, &none);
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostRef ref;
        ref.set_id("h4");
        v1::Empty none;
        sparkplug->DeleteHost(&c, ref, &none);
    }
}

void sparkplugStructures(Server& server) {
    section("an edge node in the server publishes a PLC struct (Template), an array, a DataSet and text; a host here reads them");
    auto connections = v1::Connections::NewStub(server.channel());
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    auto decode = [&](const check::Got& g) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDecodeRequest request;
        request.set_topic(g.topic);
        request.set_payload(g.payload);
        v1::SparkplugMessage out;
        sparkplug->Decode(&c, request, &out);
        return out;
    };
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("structures-watcher");
    watcher.subscribe("spBv1.0/plant3/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.until([&] { return watcher.subscribed >= 1; }), "a watcher on the group");
    for (const char* id : {"edge3", "host3"}) {
        grpc::ClientContext c;
        authorize(c);
        v1::ConnectionSpec spec;
        spec.set_id(id);
        spec.set_this_server(true);
        spec.set_client_id(std::string(id) + "-client");
        v1::ConnectionInfo info;
        connections->Put(&c, spec, &info);
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostSpec host;
        host.set_id("h3");
        host.set_connection("host3");
        host.set_host_id("reader3");
        host.add_groups("plant3");
        v1::SparkplugHostInfo info;
        ok(sparkplug->PutHost(&c, host, &info).ok(), "a host in the server, following the group");
    }
    // Online once its session has its Will - and its subscriptions, made just before its STATE.
    ok(fleet.until([&] {
           grpc::ClientContext c;
           authorize(c);
           v1::SparkplugHostRef ref;
           ref.set_id("h3");
           v1::SparkplugHostInfo info;
           return sparkplug->GetHost(&c, ref, &info).ok() && info.online();
       }),
       "  and online");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeSpec spec;
        spec.set_id("gw3");
        spec.set_connection("edge3");
        spec.set_group("plant3");
        spec.set_node("gw-30");
        v1::SparkplugTemplateDefinition* pump = spec.add_templates();
        pump->set_name("Pump");
        v1::SparkplugMetric* running = pump->mutable_definition()->add_metrics();
        running->set_name("running");
        running->set_datatype(v1::DATATYPE_BOOLEAN);
        running->mutable_value()->set_boolean_value(false);
        v1::SparkplugMetric* hours = pump->mutable_definition()->add_metrics();
        hours->set_name("hours");
        hours->set_datatype(v1::DATATYPE_DOUBLE);
        hours->mutable_value()->set_double_value(0);
        const std::pair<const char*, v1::SparkplugDataType> metrics[] = {
            {"pump1", v1::DATATYPE_TEMPLATE}, {"curve", v1::DATATYPE_FLOAT_ARRAY},
            {"table", v1::DATATYPE_DATASET}, {"note", v1::DATATYPE_STRING}};
        for (const auto& one : metrics) {
            v1::SparkplugMetricDeclaration* d = spec.add_metrics();
            d->set_name(one.first);
            d->set_datatype(one.second);
        }
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, spec, &info).ok(), "PutEdgeNode with a template definition and those metrics");
        ok(info.spec().templates_size() == 1 && info.spec().templates(0).name() == "Pump" &&
               info.spec().templates(0).definition().is_definition() &&
               info.spec().templates(0).definition().metrics_size() == 2,
           "  its spec gives the definition back");
    }
    auto births = [&](const char* topic) {
        size_t n = 0;
        for (const check::Got& g : watcher.got) n += g.topic == topic ? 1 : 0;
        return n;
    };
    ok(fleet.until([&] { return births("spBv1.0/plant3/NBIRTH/gw-30") >= 1; }), "  it is born");
    {
        bool definition = false;
        for (const check::Got& g : watcher.got) {
            if (g.topic != "spBv1.0/plant3/NBIRTH/gw-30") continue;
            const v1::SparkplugMessage read = decode(g);
            for (const v1::SparkplugMetric& m : read.payload().metrics()) {
                definition |= m.name() == "Pump" && m.datatype() == v1::DATATYPE_TEMPLATE &&
                              m.value().template_value().is_definition();
            }
        }
        ok(definition, "  the NBIRTH carries the Pump definition");
    }
    auto set = [&](const std::vector<v1::SparkplugMetric>& metrics) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node("gw3");
        for (const v1::SparkplugMetric& m : metrics) *request.add_metrics() = m;
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
        return reply;
    };
    std::vector<v1::SparkplugMetric> values(4);
    values[0].set_name("pump1");
    v1::SparkplugTemplate* instance = values[0].mutable_value()->mutable_template_value();
    instance->set_template_ref("Pump");
    v1::SparkplugMetric* member = instance->add_metrics();
    member->set_name("running");
    member->set_datatype(v1::DATATYPE_BOOLEAN);
    member->mutable_value()->set_boolean_value(true);
    member = instance->add_metrics();
    member->set_name("hours");
    member->set_datatype(v1::DATATYPE_DOUBLE);
    member->mutable_value()->set_double_value(3.5);
    values[1].set_name("curve");
    for (float f : {1.0f, 2.0f, 3.0f}) values[1].mutable_value()->mutable_array_value()->add_floats(f);
    values[2].set_name("table");
    v1::SparkplugDataSet* table = values[2].mutable_value()->mutable_dataset_value();
    table->add_columns("tag");
    table->add_types(v1::DATATYPE_STRING);
    table->add_columns("count");
    table->add_types(v1::DATATYPE_INT32);
    v1::SparkplugRow* row = table->add_rows();
    row->add_values()->set_string_value("a");
    row->add_values()->set_int_value(-4);
    values[3].set_name("note");
    values[3].mutable_value()->set_string_value("hello from the server");
    {
        const v1::SparkplugValuesReply reply = set(values);
        equal<uint32_t>("SetValues: all four sent", reply.sent(), 4);
        ok(reply.refused_size() == 0 && reply.unknown_size() == 0, "  none refused");
    }
    ok(fleet.until([&] {
           bool pump = false, curve = false, rows = false;
           for (const check::Got& g : watcher.got) {
               if (g.topic != "spBv1.0/plant3/NDATA/gw-30") continue;
               const v1::SparkplugMessage read = decode(g);
            for (const v1::SparkplugMetric& m : read.payload().metrics()) {
                   const v1::SparkplugTemplate& t = m.value().template_value();
                   pump |= t.template_ref() == "Pump" && t.metrics_size() == 2 && t.metrics(1).value().double_value() == 3.5;
                   curve |= m.value().array_value().floats_size() == 3 && m.value().array_value().floats(2) == 3.0f;
                   rows |= m.value().dataset_value().rows_size() == 1 &&
                           m.value().dataset_value().rows(0).values(1).int_value() == -4;
               }
           }
           return pump && curve && rows;
       }),
       "  NDATA carries the instance of Pump, the FloatArray and the DataSet");
    {
        std::vector<v1::SparkplugMetric> stranger(1, values[0]);
        stranger[0].mutable_value()->mutable_template_value()->set_template_ref("Valve");
        const v1::SparkplugValuesReply reply = set(stranger);
        ok(reply.sent() == 0 && reply.refused_size() == 1 && reply.refused(0).find("Valve") != std::string::npos,
           "an instance of a type the node does not declare is refused, saying why");
        std::vector<v1::SparkplugMetric> wrong(1);
        wrong[0].set_name("curve");
        wrong[0].mutable_value()->set_double_value(1);
        ok(set(wrong).refused_size() == 1, "and an array metric given a number");
    }
    {
        const v1::SparkplugValuesReply again = set(std::vector<v1::SparkplugMetric>(1, values[3]));
        ok(again.sent() == 0 && again.kept() == 0, "the same text again: nothing sent, and not kept as history");
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id("gw3");
        v1::SparkplugEdgeNodeInfo info;
        sparkplug->GetEdgeNode(&c, ref, &info);
        equal<uint64_t>("  nothing waiting as history", info.history(), 0);
    }
    {
        // A rebirth reads every value again - the text from the server's own copy, not the request long gone.
        const size_t before = births("spBv1.0/plant3/NBIRTH/gw-30");
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id("gw3");
        v1::Empty none;
        sparkplug->RebirthEdgeNode(&c, ref, &none);
        ok(fleet.until([&] { return births("spBv1.0/plant3/NBIRTH/gw-30") > before; }), "RebirthEdgeNode");
        std::string note;
        for (const check::Got& g : watcher.got) {
            if (g.topic != "spBv1.0/plant3/NBIRTH/gw-30") continue;
            const v1::SparkplugMessage read = decode(g);
            for (const v1::SparkplugMetric& m : read.payload().metrics()) {
                if (m.name() == "note") note = m.value().string_value();
            }
        }
        ok(note == "hello from the server", "  the new NBIRTH carries the text set earlier");
    }
    {
        bool text = false, array = false, instance = false;
        fleet.until([&] {
            grpc::ClientContext c;
            authorize(c);
            v1::SparkplugNodesRequest request;
            request.set_host("h3");
            v1::SparkplugNodesReply reply;
            sparkplug->ListNodes(&c, request, &reply);
            for (const v1::SparkplugNode& n : reply.nodes()) {
                for (const v1::SparkplugNodeMetric& m : n.metrics()) {
                    text |= m.name() == "note" && m.value().string_value() == "hello from the server";
                    array |= m.name() == "curve" && m.value().array_value().floats_size() == 3;
                    instance |= m.name() == "pump1" && m.value().template_value().template_ref() == "Pump";
                }
            }
            return text && array && instance;
        });
        ok(text, "ListNodes: the host reports the text");
        ok(array && instance, "  and the array and the template instance, decoded");
    }
    for (const char* id : {"gw3"}) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id(id);
        v1::Empty none;
        sparkplug->DeleteEdgeNode(&c, ref, &none);
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugHostRef ref;
        ref.set_id("h3");
        v1::Empty none;
        sparkplug->DeleteHost(&c, ref, &none);
    }
}

void kafkaWithoutKafka(Server& server) {
    section("Kafka.* on a server without Kafka: said, not pretended");
    auto kafka = v1::Kafka::NewStub(server.channel());
    auto system = v1::System::NewStub(server.channel());
    grpc::ClientContext c;
    authorize(c);
    v1::Empty none;
    v1::KafkaClusterList clusters;
    const grpc::Status status = kafka->ListClusters(&c, none, &clusters);
    ok(status.error_code() == grpc::StatusCode::FAILED_PRECONDITION, "ListClusters: FAILED_PRECONDITION");
    grpc::ClientContext h;
    authorize(h);
    v1::HelloRequest hello;
    v1::HelloReply reply;
    system->Hello(&h, hello, &reply);
    bool listed = false, links = false;
    for (const std::string& f : reply.features()) {
        listed |= f == "kafka";
        links |= f == "connections.kafka";
    }
    ok(!listed, "  and Hello does not list kafka");
    ok(!links, "  nor connections.kafka");

    // A connection whose link is Kafka: refused, saying why - not a mistake in the request.
    auto connections = v1::Connections::NewStub(server.channel());
    grpc::ClientContext p;
    authorize(p);
    v1::ConnectionSpec spec;
    spec.set_id("over-kafka");
    spec.mutable_kafka()->set_kafka_topic("plant-out");
    v1::ConnectionInfo info;
    const grpc::Status put = connections->Put(&p, spec, &info);
    ok(put.error_code() == grpc::StatusCode::FAILED_PRECONDITION, "Connections.Put with kafka: FAILED_PRECONDITION");
    ok(put.error_message().find("without Kafka") != std::string::npos, "  saying the build has no Kafka");
}

void sparkplugAware(Server& server) {
    section("Sparkplug Aware: births kept on $sparkplug/certificates/..., cleared by deaths, turned on and off live");
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    auto set = [&](bool on) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugAwareSetting setting;
        setting.set_enabled(on);
        v1::SparkplugAwareSetting now;
        return sparkplug->PutAware(&c, setting, &now).ok() && now.enabled() == on;
    };
    ok(set(true), "PutAware: on");
    Fleet fleet(server.broker.port());
    Client& node = fleet.make("aware-node");
    ok(fleet.connected(node), "an edge node connects");
    const std::string nbirth("\x08\x01\x18\x00", 4), dbirth("\x08\x02\x18\x01", 4);
    node.publish("spBv1.0/plant/NBIRTH/n1", nbirth, MQ_QOS_1);
    node.publish("spBv1.0/plant/DBIRTH/n1/pump", dbirth, MQ_QOS_1);
    fleet.until([&] { return node.completed >= 2; });
    Client& late = fleet.make("late-host");
    late.subscribe("$sparkplug/certificates/#", MQ_QOS_0);
    ok(fleet.connected(late) && fleet.until([&] { return late.got.size() >= 2; }),
       "a host that subscribes later is sent both births");
    bool same = late.got.size() >= 2;
    for (const check::Got& g : late.got) {
        if (g.topic == "$sparkplug/certificates/spBv1.0/plant/NBIRTH/n1") same = same && g.payload == nbirth && g.retain;
        else if (g.topic == "$sparkplug/certificates/spBv1.0/plant/DBIRTH/n1/pump") same = same && g.payload == dbirth && g.retain;
        else same = false;
    }
    ok(same, "  retained, at their topics, the bytes as the node sent them");
    node.publish("spBv1.0/plant/NDEATH/n1", std::string("\x08\x03", 2), MQ_QOS_1);
    fleet.until([&] { return node.completed >= 3; });
    Client& after = fleet.make("after-death");
    after.subscribe("$sparkplug/certificates/#", MQ_QOS_0);
    fleet.connected(after);
    fleet.until([&] { return false; }, 400);
    ok(after.got.empty(), "the NDEATH clears the node's and its device's");
    node.publish("spBv1.0/plant/NBIRTH/n2", nbirth, MQ_QOS_1);
    fleet.until([&] { return node.completed >= 4; });
    ok(set(false), "PutAware: off");
    fleet.until([&] { return false; }, 300);
    Client& off = fleet.make("when-off");
    off.subscribe("$sparkplug/certificates/#", MQ_QOS_0);
    fleet.connected(off);
    fleet.until([&] { return false; }, 400);
    ok(off.got.empty(), "  and clears what it kept");
}

v1::Session sessionOf(Server& server, const std::string& clientId) {
    auto admin = v1::Admin::NewStub(server.channel());
    grpc::ClientContext context;
    authorize(context);
    v1::ListSessionsRequest request;
    request.set_client_id_prefix(clientId);
    v1::ListSessionsReply reply;
    admin->ListSessions(&context, request, &reply);
    for (const v1::Session& s : reply.sessions()) {
        if (s.client_id() == clientId) return s;
    }
    return v1::Session();
}

void sessionCounters(Server& server) {
    section("ListSessions: what each device has said and been sent, and how often it has connected");
    Fleet fleet(server.broker.port());
    Client& first = fleet.make("meter-9");
    first.persistent(60);                                    // its session outlives a connection
    first.subscribe("cmd/meter-9", MQ_QOS_1);
    ok(fleet.connected(first) && fleet.until([&] { return first.subscribed >= 1; }), "a device connects");
    const int64_t before = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::system_clock::now().time_since_epoch()).count();
    for (int n = 0; n < 3; n++) first.series("plant/meter-9/kwh", std::to_string(n), MQ_QOS_1);
    first.publish("cmd/meter-9", "read", MQ_QOS_1);          // to itself: one in, one out
    ok(fleet.until([&] { return first.completed >= 4 && !first.got.empty(); }), "  publishes 4, is sent 1");
    v1::Session s = sessionOf(server, "meter-9");
    equal<uint64_t>("  messages_in", s.messages_in(), 4u);
    equal<uint64_t>("  messages_out", s.messages_out(), 1u);
    ok(s.bytes_in() > 0 && s.bytes_out() > 0 && s.bytes_in() > s.bytes_out(), "  bytes both ways, more in than out");
    ok(s.last_activity_ms() >= before - 1000 && s.connects() == 1, "  its last packet just now, connected once");

    first.mqtt.disconnect();
    fleet.until([&] { return !first.mqtt.isConnected(); }, 1000);
    Client& resumed = fleet.make("meter-9");
    resumed.persistent(60);
    resumed.config.cleanStart = false;
    ok(fleet.connected(resumed), "it reconnects, resuming its session");
    v1::Session t = sessionOf(server, "meter-9");
    ok(t.connects() == 2 && t.messages_in() == 4 && t.bytes_in() > s.bytes_in(),
       "  connected twice, its counts kept, the new connection's bytes added");
    resumed.mqtt.disconnect();
    fleet.until([&] { return !resumed.mqtt.isConnected(); }, 1000);
    Client& clean = fleet.make("meter-9");                   // clean start: a new session, the same device
    clean.persistent(60);
    ok(fleet.connected(clean), "it connects again, starting clean");
    v1::Session u = sessionOf(server, "meter-9");
    ok(u.connects() == 3 && u.messages_in() == 4, "  a new MQTT session, the device's counts carried over");
}

// A port no one listens on: one the kernel picked, given back.
uint16_t freePort() {
    uint16_t port = 0;
    std::string error;
    const int socket = mq_socket::openListeningSocket("127.0.0.1", 0, false, 16, port, error);
    if (socket >= 0) MQ_CLOSE(socket);
    return port;
}

void listenersLive(Server& server) {
    section("Admin.PutListeners: the port moved and max packet lowered, while devices are connected");
    auto admin = v1::Admin::NewStub(server.channel());
    const uint16_t first = server.broker.port();
    Fleet before(first);
    Client& early = before.make("early");
    early.subscribe("echo/early", MQ_QOS_1);
    ok(before.connected(early) && before.until([&] { return early.subscribed >= 1; }),
       "a device connects on the first port");

    const uint16_t moved = freePort();
    v1::ListenersChange change;
    change.set_port(moved);
    change.set_max_packet(512);
    v1::Listeners reply;
    {
        grpc::ClientContext context;
        authorize(context);
        const grpc::Status status = admin->PutListeners(&context, change, &reply);
        ok(status.ok() && reply.listeners_size() == 1 && reply.listeners(0).port() == moved &&
               reply.max_packet() == 512,
           "PutListeners: the plain listener on another port, max packet 512");
    }
    early.publish("echo/early", std::string(1000, 'x'), MQ_QOS_1);
    ok(before.until([&] { return !early.got.empty(); }) && early.mqtt.isConnected(),
       "the device on the old port stays connected, and keeps the packet size it was told");

    Fleet after(moved);
    Client& late = after.make("late");
    ok(after.connected(late), "a new device connects on the new port");
    const MqttResult big = late.publish("echo/late", std::string(1000, 'x'), MQ_QOS_1);
    ok(big == MqttResult::PacketTooLarge || after.until([&] { return late.failed > 0; }),
       "  and is held to 512 bytes");
    Fleet gone(first);
    Client& stray = gone.make("stray");
    ok(!gone.connected(stray, 1000), "nothing listens on the first port");

    {
        grpc::ClientContext context;
        authorize(context);
        v1::ListenersChange caps;
        caps.set_queue(5);
        caps.set_queue_bytes(4096);
        caps.set_queue_bytes_total(1u << 20);
        v1::Listeners now;
        ok(admin->PutListeners(&context, caps, &now).ok() && now.queue() == 5 && now.queue_bytes() == 4096 &&
               now.queue_bytes_total() == (1u << 20),
           "the three queue caps, live, and Listeners says them");
        grpc::ClientContext statsContext;
        authorize(statsContext);
        v1::StatsReply stats;
        ok(admin->Stats(&statsContext, v1::Empty(), &stats).ok() && stats.queued_messages() == 0,
           "Stats says what is queued now: nothing");
    }
    for (uint32_t rate : {250u, 0u}) {
        grpc::ClientContext context;
        authorize(context);
        v1::ListenersChange change;
        change.set_connect_rate(rate);
        v1::Listeners now;
        ok(admin->PutListeners(&context, change, &now).ok() && now.connect_rate() == rate,
           rate ? "connect_rate 250 a second, live, and Listeners says it" : "  and 0, no limit");
    }
    {
        grpc::ClientContext context;
        authorize(context);
        v1::ListenersChange tooMany;
        tooMany.set_max_connections(reply.max_connections_ceiling() + 1);
        v1::Listeners refused;
        equal<int>("more connections than the room kept at start: FAILED_PRECONDITION",
                   admin->PutListeners(&context, tooMany, &refused).error_code(),
                   grpc::StatusCode::FAILED_PRECONDITION);
    }
    {
        grpc::ClientContext context;
        authorize(context);
        v1::ListenersChange off;
        off.set_port(0);
        v1::Listeners none;
        ok(admin->PutListeners(&context, off, &none).ok() && none.listeners_size() == 0,
           "the last listener turned off: the server runs with none, reached through the API");
        Fleet closed(moved);
        Client& shut = closed.make("shut");
        ok(!closed.connected(shut, 1000), "  nothing listens on its port");
    }
    {
        grpc::ClientContext context;
        authorize(context);
        const uint16_t again = freePort();
        v1::ListenersChange on;
        on.set_port(again);
        v1::Listeners one;
        ok(admin->PutListeners(&context, on, &one).ok() && one.listeners_size() == 1 &&
               one.listeners(0).port() == again,
           "  and one opened again, live");
        Fleet back(again);
        Client& returning = back.make("returning");
        ok(back.connected(returning), "  a device connects on it");
    }
}

} // namespace

void sparkplugRebirthForHosts(Server& server) {
    section("an edge node born again for each host that comes online (rebirth_on_host_online)");
    auto connections = v1::Connections::NewStub(server.channel());
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("rebirth-watcher");
    watcher.subscribe("spBv1.0/plant5/#", MQ_QOS_1);
    Client& hosts = fleet.make("rebirth-hosts");
    ok(fleet.connected(watcher) && fleet.connected(hosts) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    const auto stamp = [] {
        return std::to_string((uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
                                  std::chrono::system_clock::now().time_since_epoch()).count());
    };
    // A host online already, its STATE retained: given to the node as it subscribes, before its birth.
    hosts.publish("spBv1.0/STATE/early", "{\"online\":true,\"timestamp\":" + stamp() + "}", MQ_QOS_1, true);
    {
        grpc::ClientContext c;
        authorize(c);
        v1::ConnectionSpec edge;
        edge.set_id("edge5");
        edge.set_this_server(true);
        edge.set_client_id("gw-5");
        v1::ConnectionInfo info;
        connections->Put(&c, edge, &info);
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeSpec spec;
        spec.set_id("gw5");
        spec.set_connection("edge5");
        spec.set_group("plant5");
        spec.set_node("gw-5");
        spec.set_rebirth_on_host_online(true);
        v1::SparkplugMetricDeclaration* temp = spec.add_metrics();
        temp->set_name("Temp");
        temp->set_datatype(v1::DATATYPE_DOUBLE);
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, spec, &info).ok() && info.spec().rebirth_on_host_online(),
           "PutEdgeNode, no primary host, rebirth_on_host_online");
    }
    const std::string births = "spBv1.0/plant5/NBIRTH/gw-5";
    ok(fleet.until([&] { return seen(watcher, births) == 1; }), "  it is born");
    fleet.until([] { return false; }, 1500);
    ok(seen(watcher, births) == 1, "  once: the host online before its birth (a retained STATE) asks nothing");
    hosts.publish("spBv1.0/STATE/late", "{\"online\":true,\"timestamp\":" + stamp() + "}", MQ_QOS_1, true);
    ok(fleet.until([&] { return seen(watcher, births) == 2; }), "a host comes online later: the node is born again");
    hosts.publish("spBv1.0/STATE/late", "{\"online\":false,\"timestamp\":" + stamp() + "}", MQ_QOS_1, true);
    fleet.until([] { return false; }, 1500);
    ok(seen(watcher, births) == 2, "  and its going offline asks nothing");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id("gw5");
        v1::Empty none;
        sparkplug->DeleteEdgeNode(&c, ref, &none);
        grpc::ClientContext c2;
        authorize(c2);
        v1::ConnectionRef conn;
        conn.set_id("edge5");
        v1::DeleteConnectionReply deleted;
        connections->Delete(&c2, conn, &deleted);
    }
    hosts.publish("spBv1.0/STATE/early", "", MQ_QOS_1, true);
    hosts.publish("spBv1.0/STATE/late", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 200);
}

void sparkplugHistoryAcrossRebirths(Server& server) {
    section("what an edge node kept goes, every value, across rebirths and a redeclaration while it is sent");
    auto connections = v1::Connections::NewStub(server.channel());
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("history-watcher");
    watcher.subscribe("spBv1.0/plant6/#", MQ_QOS_1);
    Client& primary = fleet.make("ph6-host");
    ok(fleet.connected(watcher) && fleet.connected(primary) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::ConnectionSpec edge;
        edge.set_id("edge6");
        edge.set_this_server(true);
        edge.set_client_id("gw-6");
        edge.set_keepalive_seconds(5);     // what was sent is confirmed after two keep-alives born
        v1::ConnectionInfo info;
        connections->Put(&c, edge, &info);
    }
    v1::SparkplugEdgeNodeSpec spec;
    spec.set_id("gw6");
    spec.set_connection("edge6");
    spec.set_group("plant6");
    spec.set_node("gw-6");
    spec.set_primary_host_id("ph6");
    spec.set_history_rate(0);              // as fast as the link takes it: some always queued
    v1::SparkplugMetricDeclaration* level = spec.add_metrics();
    level->set_name("Level");
    level->set_datatype(v1::DATATYPE_DOUBLE);
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, spec, &info).ok() && !info.born(), "an edge node waiting for its primary host");
    }
    const int total = 3000;
    uint32_t kept = 0;
    for (int from = 1; from <= total; from += 500) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node("gw6");
        for (int i = from; i < from + 500 && i <= total; i++) {
            v1::SparkplugMetric* m = request.add_metrics();
            m->set_name("Level");
            m->mutable_value()->set_double_value(i);
            m->set_timestamp(1793000000000ull + (uint64_t)i);
        }
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
        kept += reply.kept();
    }
    equal<uint32_t>("its host away: every value kept", kept, (uint32_t)total);
    std::set<double> historical;
    size_t decoded = 0;
    auto decodeAll = [&] {
        for (; decoded < watcher.got.size(); decoded++) {
            const check::Got& g = watcher.got[decoded];
            if (g.topic != "spBv1.0/plant6/NDATA/gw-6") continue;
            grpc::ClientContext c;
            authorize(c);
            v1::SparkplugDecodeRequest request;
            request.set_topic(g.topic);
            request.set_payload(g.payload);
            v1::SparkplugMessage out;
            sparkplug->Decode(&c, request, &out);
            for (const v1::SparkplugMetric& m : out.payload().metrics()) {
                if (m.is_historical() && m.value().has_double_value()) historical.insert(m.value().double_value());
            }
        }
    };
    const v1::SparkplugEdgeNodeRef ref = [] { v1::SparkplugEdgeNodeRef r; r.set_id("gw6"); return r; }();
    primary.publish("spBv1.0/STATE/ph6", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
    ok(fleet.until([&] { return seen(watcher, "spBv1.0/plant6/NBIRTH/gw-6") >= 1; }), "its host online: born");
    // Rebirths while it sends: each withdraws what is still queued.
    for (int i = 0; i < 4; i++) {
        fleet.until([] { return false; }, 15);
        grpc::ClientContext c;
        authorize(c);
        v1::Empty none;
        sparkplug->RebirthEdgeNode(&c, ref, &none);
    }
    {
        // A redeclaration (one metric more) is a rebirth too.
        v1::SparkplugMetricDeclaration* extra = spec.add_metrics();
        extra->set_name("Extra");
        extra->set_datatype(v1::DATATYPE_INT32);
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        ok(sparkplug->PutEdgeNode(&c, spec, &info).ok(), "  rebirths and a redeclaration while what it kept is sent");
    }
    ok(fleet.until([&] { return seen(watcher, "spBv1.0/plant6/NBIRTH/gw-6") >= 6; }), "  born six times");
    size_t arrived = 0;
    ok(fleet.until([&] {
           decodeAll();
           arrived = historical.size();
           return arrived == (size_t)total;
       }, 20000),
       "  every value arrives, is_historical");
    if (arrived != (size_t)total) std::printf("    (%zu of %d)\n", arrived, total);
    v1::SparkplugEdgeNodeInfo info;
    ok(fleet.until([&] {
           grpc::ClientContext c;
           authorize(c);
           info = v1::SparkplugEdgeNodeInfo();
           sparkplug->GetEdgeNode(&c, ref, &info);
           return info.history() == 0;
       }, 30000) && info.history_lost() == 0,
       "  and nothing is counted lost; what it kept is empty once confirmed");
    if (info.history() != 0 || info.history_lost() != 0) {
        std::printf("    (%llu kept, %llu lost)\n", (unsigned long long)info.history(),
                    (unsigned long long)info.history_lost());
    }
    {
        grpc::ClientContext c;
        authorize(c);
        v1::Empty none;
        sparkplug->DeleteEdgeNode(&c, ref, &none);
        grpc::ClientContext c2;
        authorize(c2);
        v1::ConnectionRef conn;
        conn.set_id("edge6");
        v1::DeleteConnectionReply deleted;
        connections->Delete(&c2, conn, &deleted);
    }
    primary.publish("spBv1.0/STATE/ph6", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 200);
}

#if MQTT_TLS_SOCKETS
// Named listeners over the API, with an authority that is a gRPC client as a
// platform is: it admits a certificate only on the listener named "gateway".
void namedListenersOverApi() {
    section("Admin.PutListeners extra: a named listener, live; the authority is told its name");
    MqttIdentity serverId, gatewayId;
    serverId.setCommonName("localhost");
    gatewayId.setCommonName("gw-1");
    ok(serverId.generate(2) && gatewayId.generate(2), "a server certificate and a gateway's");

    AuthorityConfig ac;
    ac.timeoutMs = 2000;
    Authority authority(ac);
    AppHub hub{AppHubConfig()};
    AppAdmin admin;
    ShardExtensionChain chain;
    ShardedBroker broker;
    ApiServer api;
    chain.add(&authority);
    chain.add(&hub);
    chain.add(&admin);
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = 0;
    c.shards = 2;
    c.listenerRoom = 16;
    c.broker.listenerRoom = ShardedBroker::perShard(16, 2);
    c.extension = &chain;
    if (!ok(broker.start(c), "a server with an authority, room for 16 on named listeners")) return;
    ApiServerConfig a;
    a.addresses.push_back("tcp://127.0.0.1:0");
    a.token = kToken;
    a.serverVersion = "modbee-mqtt test";
    a.serverId = "api-tests-named";
    ApiServer::Services services;
    services.authority = &authority;
    services.messages = &hub;
    services.admin = &admin;
    services.server = &broker;
    std::string why;
    if (!ok(api.start(a, services, why), "  and its API")) return broker.stop();
    auto channel = grpc::CreateChannel(api.listening()[0].substr(6), grpc::InsecureChannelCredentials());

    // The application: admits a certificate on "gateway", a password on the plain listener.
    std::mutex lock;
    std::vector<std::string> asked;     // "client-id|listener_name|kind"
    auto authorityStub = v1::Authority::NewStub(channel);
    grpc::ClientContext serving;
    authorize(serving);
    auto stream = authorityStub->Serve(&serving);
    v1::AuthorityUp open;
    open.mutable_open()->set_instance("api-tests");
    stream->Write(open);
    std::thread reader([&] {
        v1::AuthorityDown down;
        while (stream->Read(&down)) {
            if (!down.has_connect()) continue;
            const v1::ConnectQuestion& q = down.connect();
            {
                std::lock_guard<std::mutex> guard(lock);
                asked.push_back(q.client_id() + "|" + q.listener_name() + "|" + v1::Listener_Name(q.listener()));
            }
            v1::AuthorityUp up;
            v1::Decision* d = up.mutable_decision();
            d->set_id(q.id());
            const bool gateway = q.listener_name() == "gateway" && !q.certificate().common_name().empty();
            d->set_allow(gateway || q.password() == "device");
            if (!d->allow()) d->set_refusal(v1::REFUSAL_NOT_AUTHORIZED);
            d->mutable_scope()->add_publish("#");
            d->mutable_scope()->add_subscribe("#");
            stream->Write(up);
        }
    });
    check::until([&] { return authority.status().streams == 1; }, [] {}, 3000);

    auto adminStub = v1::Admin::NewStub(channel);
    auto put = [&](const v1::ListenersChange& change, v1::Listeners& answer) {
        grpc::ClientContext context;
        authorize(context);
        return adminStub->PutListeners(&context, change, &answer);
    };
    auto gatewayChange = [&](uint32_t port, uint64_t max) {
        v1::ListenersChange change;
        v1::ExtraListener* one = change.mutable_extra()->add_listeners();
        one->set_name("gateway");
        one->set_port(port);
        one->mutable_tls()->set_certificate_pem(serverId.certificatePem());
        one->mutable_tls()->set_key_pem(serverId.privateKeyPem());
        one->mutable_tls()->set_client_ca_pem(gatewayId.certificatePem());
        one->set_client_certificate_required(true);
        one->set_max_connections(max);
        return change;
    };
    v1::Listeners reply;
    ok(put(gatewayChange(0, 2), reply).ok(), "PutListeners with one extra listener");
    uint16_t port = 0;
    for (const v1::ListenerInfo& info : reply.listeners()) {
        if (info.name() != "gateway") continue;
        port = (uint16_t)info.port();
        ok(info.kind() == v1::LISTENER_TLS && info.port() != 0 && info.max_connections() == 2 &&
               info.client_certificate_required() && info.certificate_subject().find("localhost") != std::string::npos,
           "  Listeners says it: TLS, its port, its cap, certificates required, what it serves");
    }
    equal<uint64_t>("  and the room the named listeners have", reply.listener_connections_ceiling(), 16u);

    {
        v1::Listeners refused;
        v1::ListenersChange bad = gatewayChange(0, 0);
        equal<int>("max_connections 0: INVALID_ARGUMENT", put(bad, refused).error_code(),
                   grpc::StatusCode::INVALID_ARGUMENT);
        bad = gatewayChange(0, 2);
        bad.mutable_extra()->mutable_listeners(0)->mutable_tls()->clear_client_ca_pem();
        equal<int>("certificates required, no CA: INVALID_ARGUMENT", put(bad, refused).error_code(),
                   grpc::StatusCode::INVALID_ARGUMENT);
        bad = gatewayChange(broker.port(), 2);
        equal<int>("the plain listener's port: INVALID_ARGUMENT", put(bad, refused).error_code(),
                   grpc::StatusCode::INVALID_ARGUMENT);
        bad = gatewayChange(0, 17);
        equal<int>("past the room kept at the start: FAILED_PRECONDITION", put(bad, refused).error_code(),
                   grpc::StatusCode::FAILED_PRECONDITION);
        uint16_t taken = 0;
        std::string error;
        const int holder = mq_socket::openListeningSocket("127.0.0.1", 0, false, 16, taken, error);
        bad = gatewayChange(taken, 2);
        equal<int>("a port in use: FAILED_PRECONDITION", put(bad, refused).error_code(),
                   grpc::StatusCode::FAILED_PRECONDITION);
        MQ_CLOSE(holder);
    }

    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-named-" +
                          std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const std::string crt = (dir / "gw-1.crt").string(), key = (dir / "gw-1.key").string();
    gatewayId.saveFiles(crt.c_str(), key.c_str());
    MqttTlsTransport tls;
    tls.configure("127.0.0.1", port);
    tls.setPinnedKeyFingerprint(serverId.fingerprint().c_str());
    tls.setClientCertificate(crt.c_str(), key.c_str());
    MqttConnectionConfig gc;
    gc.host = "127.0.0.1";
    gc.port = port;
    gc.clientId = "gw-1";
    MqttClientConfig behaviour;
    behaviour.autoReconnect = false;
    MqttClient gw;
    gw.begin(tls, gc, behaviour);
    gw.connect();
    ok(check::until([&] { return gw.isConnected(); }, [&] { gw.poll(); }),
       "a gateway connects on it, with its certificate");

    Fleet devices(broker.port());
    Client& device = devices.make("dev-1");
    device.login("dev-1", "device");
    ok(devices.connected(device), "a device on the plain listener");
    {
        std::lock_guard<std::mutex> guard(lock);
        ok(std::find(asked.begin(), asked.end(), "gw-1|gateway|LISTENER_TLS") != asked.end(),
           "the authority was asked with listener_name \"gateway\", LISTENER_TLS");
        ok(std::find(asked.begin(), asked.end(), "dev-1||LISTENER_PLAIN") != asked.end(),
           "  and for the device with none, LISTENER_PLAIN");
    }
    ok(check::until(
           [&] {
               grpc::ClientContext context;
               authorize(context);
               v1::Listeners now;
               if (!adminStub->GetListeners(&context, v1::Empty(), &now).ok()) return false;
               for (const v1::ListenerInfo& info : now.listeners()) {
                   if (info.name() == "gateway" && info.connections() == 1) return true;
               }
               return false;
           },
           [&] {
               gw.poll();
               devices.poll();
           }),
       "GetListeners: the gateway counted on its listener");

    MqttBrokerClientEvent event;
    event.kind = MqttBrokerClientEventKind::ConnectRefused;
    event.clientId = mq_topicSpan("gw-9");
    event.reasonCode = 0x89;
    event.listener = "gateway";
    ok(BrokerEvents::document(event, 1).find("\"listener\":\"gateway\"") != std::string::npos,
       "a client event names the listener");

    v1::ListenersChange off;
    off.mutable_extra();
    ok(put(off, reply).ok(), "PutListeners with an empty extra: turned off");
    ok(check::until([&] { return !gw.isConnected(); }, [&] { gw.poll(); }) && gw.status().lastReasonCode == 0x98,
       "  its gateway is closed, 0x98");
    bool gone = true;
    for (const v1::ListenerInfo& info : reply.listeners()) gone = gone && info.name().empty();
    ok(gone, "  and Listeners no longer has it");

    devices.poll();
    serving.TryCancel();
    reader.join();
    api.stop();
    broker.stop();
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}
#endif

// DELETERETAINED IN CHUNKS: every matching topic, however many - here more
// than two chunks' worth - and none of what did not match. It listed them all
// and queued a deletion for each at once: a server held by the memory guard
// for its retained messages, when an operator reaches for this, was killed
// for the memory that took.
void deleteRetainedInChunks(Server& server) {
    section("DeleteRetained: ten thousand topics, a chunk at a time, every one gone and nothing else");
    Fleet fleet(server.broker.port());
    Client& device = fleet.make("bulk-publisher");
    ok(fleet.connected(device), "a device connects");
    const size_t before = server.broker.status().total.retained;
    const int kTopics = 10000;
    int sent = 0;
    fleet.until([&] {
        while (sent < kTopics) {
            const MqttResult r = device.publish("bulk/" + std::to_string(sent), "v", MQ_QOS_0, true);
            if (r != MqttResult::Ok && r != MqttResult::Queued) break;     // its queue full: polled, then more
            sent++;
        }
        return sent == kTopics && server.broker.status().total.retained >= before + kTopics;
    }, 30000);
    device.publish("kept/one", "v", MQ_QOS_0, true);
    ok(fleet.until([&] { return server.broker.status().total.retained == before + kTopics + 1; }, 10000),
       "  10,000 retained topics under bulk/, and one under kept/");
    auto admin = v1::Admin::NewStub(server.channel());
    grpc::ClientContext context;
    authorize(context);
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(60));
    v1::DeleteRetainedRequest request;
    request.set_filter("bulk/#");
    v1::DeleteReply reply;
    const grpc::Status status = admin->DeleteRetained(&context, request, &reply);
    ok(status.ok(), "DeleteRetained bulk/# answers");
    equal<uint64_t>("  every one of them removed", reply.removed(), (uint64_t)kTopics);
    ok(fleet.until([&] { return server.broker.status().total.retained == before + 1; }, 10000),
       "  gone from the server, and kept/one is still there");
}

// What this process has written to storage so far (Linux), less what it
// wrote and then truncated away before it reached the disk; -1 elsewhere.
long long storageWritten() {
#if defined(__linux__)
    FILE* f = std::fopen("/proc/self/io", "r");
    if (f == nullptr) return -1;
    char line[128];
    long long written = -1, cancelled = 0;
    while (std::fgets(line, sizeof line, f) != nullptr) {
        long long n = 0;
        if (std::sscanf(line, "write_bytes: %lld", &n) == 1) written = n;
        if (std::sscanf(line, "cancelled_write_bytes: %lld", &n) == 1) cancelled = n;
    }
    std::fclose(f);
    return written < 0 ? -1 : written - cancelled;
#else
    return -1;
#endif
}

// A GROUP NOBODY READS, KEEPING ITS NEWEST ON DISK, WRITES ABOUT WHAT IT
// KEEPS. Each message spilled was a commit of its own, rewriting every page
// it touched, and the file wrote each page twice (write-ahead log, then the
// file): a dead group at a few thousand messages a second wrote five to ten
// times what it kept, on storage (an SD card, eMMC) that wears with every
// write. Then, batched, each message still carried its Sparkplug host's alias
// table (300 bytes for a 280-byte DDATA) with every number 8 bytes wide, and
// a full group dropping its oldest journaled each page twice: 8 times the
// bytes it was given.
struct SpillWrites {
    uint64_t given = 0, dropped = 0, kept = 0;
    long long written = -1;      // -1: not measured here
    // From the moment it was full (its oldest first dropped) to the end.
    uint64_t fullGiven = 0;
    long long fullWritten = -1;
};

SpillWrites spillFor(bool pastAllowance) {
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-spill-" +
                          std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    SpillWrites out;
    long long before = -1, full = -1;
    {
        AppHubConfig config;
        config.directory = dir.string();
        config.maxQueued = 100;                    // its memory share: 100 messages
        // On disk past that: 2 MB, its oldest dropped past it - or room for all.
        config.maxDiskBytes = pastAllowance ? (2ull << 20) : (64ull << 20);
        AppHub hub(config);
        std::string error;
        if (!hub.begin(1, error)) return out;
        struct Nobody : AppConsumer {
            void deliver(uint64_t, const AppMessage&, bool, bool) override {}
        } nobody;
        AppConsumeOptions dead;
        dead.group = "dead";
        dead.filters = {"spBv1.0/plant/DDATA/#"};
        dead.connection = "link";
        hub.close(hub.open(dead, &nobody, error, nullptr, nullptr));
        // What a Sparkplug host knew of each device's aliases: one table a
        // device, shared by every DDATA of it until its next birth - twelve
        // metrics, about 300 bytes as it was written in every message.
        const int kDevices = 50;
        std::vector<std::shared_ptr<const AppSparkplugNames>> tables;
        for (int d = 0; d < kDevices; d++) {
            std::shared_ptr<AppSparkplugNames> names(new AppSparkplugNames());
            for (int k = 0; k < 12; k++) {
                AppSparkplugName n;
                n.alias = (uint64_t)(d * 100 + k);
                n.name = "Motor " + std::to_string(k) + "/Speed";
                n.datatype = 9;
                names->push_back(n);
            }
            tables.push_back(names);
        }
        before = storageWritten();
        // 4,000 a second - a steady flow, not one burst the writer takes in
        // a few commits - of 235 bytes each, a Sparkplug DDATA's size.
        const int kRate = 4000, kSeconds = pastAllowance ? 8 : 4;
        const auto start = std::chrono::steady_clock::now();
        for (int n = 0; n < kRate * kSeconds; n++) {
            std::shared_ptr<AppMessage> m(new AppMessage());
            m->topic = "spBv1.0/plant/DDATA/node-" + std::to_string(n % kDevices) + "/dev";
            m->payload = std::to_string(n) + std::string(200, 'x');
            m->qos = 1;
            m->clientId = "node-" + std::to_string(n % kDevices);
            m->sparkplugNames = tables[(size_t)(n % kDevices)];
            out.given += m->topic.size() + m->payload.size();
            if (full >= 0) out.fullGiven += m->topic.size() + m->payload.size();
            hub.connectionMessage("link", m);
            if (n % 40 == 39) {
                std::this_thread::sleep_until(start + std::chrono::microseconds((long long)(n + 1) * 1000000 / kRate));
            }
            if (pastAllowance && full < 0 && n % 400 == 399) {
                for (const AppGroupInfo& g : hub.groups()) {
                    if (g.group == "dead" && g.droppedOldest > 0) full = storageWritten();
                }
            }
        }
        for (const AppGroupInfo& g : hub.groups()) {
            if (g.group == "dead") out.dropped = g.droppedOldest;
        }
    }   // the hub ended: everything still waiting written, as at a clean stop
    const long long after = storageWritten();
    std::error_code ignored;
    out.kept = (uint64_t)fs::file_size(dir / "groups.db", ignored);
    if (before >= 0 && after >= 0) out.written = after - before;
    if (full >= 0 && after >= 0) out.fullWritten = after - full;
    fs::remove_all(dir, ignored);
    return out;
}

void spillWritesWhatItKeeps() {
    section("a dead group spilling to disk writes about what it keeps, not several times it");
    const SpillWrites growing = spillFor(false);
    if (growing.written < 0) {
        std::printf("  (not measured: this system does not count a process's writes)\n");
        return;
    }
    if (growing.written == 0) {
        std::printf("  (not measured: the temporary directory is in memory)\n");
        return;
    }
    std::printf("  filling: %llu bytes given, a file of %llu: %lld written (%.2f times the file, %.2f the bytes "
                "given)\n",
                (unsigned long long)growing.given, (unsigned long long)growing.kept, growing.written,
                (double)growing.written / (double)growing.kept, (double)growing.written / (double)growing.given);
    ok((double)growing.written <= 1.6 * (double)growing.kept,
       "  everything kept: written to storage within 1.6 times the file it keeps them in (5 times before)");
    ok((double)growing.written <= 2.0 * (double)growing.given,
       "  and within 2 times the bytes it was given, each with its host's alias table (4 times before)");
    const SpillWrites cycling = spillFor(true);
    std::printf("  full: %llu oldest dropped; from then, %llu bytes given: %lld written (%.2f times)\n",
                (unsigned long long)cycling.dropped, (unsigned long long)cycling.fullGiven, cycling.fullWritten,
                cycling.fullGiven ? (double)cycling.fullWritten / (double)cycling.fullGiven : 0.0);
    ok(cycling.dropped > 0 && cycling.fullGiven > 0 &&
           (double)cycling.fullWritten <= 3.0 * (double)cycling.fullGiven,
       "  full, its oldest dropped for its newest: within 3 times the bytes given (8 times before)");
}

// What this process holds on its heap now, in bytes: what the allocator has
// handed out and not had back (freed memory it keeps for later not counted,
// nor a sanitizer's quarantine). 0: not known here.
uint64_t heapInUse() {
#if defined(MODBEE_TEST_ASAN)
    return (uint64_t)__sanitizer_get_current_allocated_bytes();
#elif defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
    const struct mallinfo2 info = mallinfo2();
    return (uint64_t)info.uordblks + (uint64_t)info.hblkhd;
#else
    return 0;
#endif
}

// A GROUP NOBODY READS, MILLIONS OF MESSAGES ON DISK: ITS MEMORY DOES NOT
// GROW WITH THEM. It kept a list entry of 24 bytes for every message on
// disk until it was read back - bounded only by its disk allowance: 4 GB was
// some 19 million messages, 450 MB of memory on a gateway given 256. And a
// restart listed every one again. Now it knows the next few and counts the
// rest, read ahead from the file as they are wanted.
void spillMemoryFlat() {
    section("a group nobody reads, millions of messages on disk: its memory does not grow with them, nor at a restart");
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-flat-" +
                          std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    AppHubConfig config;
    config.directory = dir.string();
    config.maxQueued = 1000;
    config.maxHeldBytes = 4ull << 20;
    config.maxDiskBytes = 4ull << 30;
#if defined(MODBEE_TEST_ASAN)
    // A sanitizer counts every allocation exactly, and is slow: half a
    // million, and a closer bound.
    const uint64_t kFew = 50000, kMany = 500000;
    const uint64_t kFlat = 4u << 20;
#else
    const uint64_t kFew = 200000, kMany = 2000000;
    const uint64_t kFlat = 8u << 20;
#endif
    uint64_t heapFew = 0, heapMany = 0, onDisk = 0, refused = 0, queued = 0;
    {
        AppHub hub(config);
        std::string error;
        if (!hub.begin(1, error)) {
            ok(false, "a hub keeping its groups on disk starts: " + error);
            return;
        }
        struct Nobody : AppConsumer {
            void deliver(uint64_t, const AppMessage&, bool, bool) override {}
        } nobody;
        AppConsumeOptions dead;
        dead.group = "dead";
        dead.filters = {"t/#"};
        dead.connection = "link";
        hub.close(hub.open(dead, &nobody, error, nullptr, nullptr));
        uint64_t sent = 0;
        const auto send = [&](uint64_t upTo) {
            while (sent < upTo) {
                std::shared_ptr<AppMessage> m(new AppMessage());
                m->topic = "t/node-" + std::to_string(sent % 100);
                m->payload = std::to_string(sent);
                hub.connectionMessage("link", m);
                // Never far ahead of the writer: what waits for it is not what
                // is measured.
                if (++sent % 20000 == 0) hub.flushStore(30000);
            }
            hub.flushStore(30000);
        };
        send(kFew);
        heapFew = heapInUse();
        send(kMany);
        heapMany = heapInUse();
        for (const AppGroupInfo& g : hub.groups()) {
            if (g.group == "dead") {
                onDisk = g.onDisk;
                refused = g.refused;
                queued = g.queued;
            }
        }
        std::printf("  %llu on disk (%llu refused): heap %.1f MB at %llu, %.1f MB at %llu\n",
                    (unsigned long long)onDisk, (unsigned long long)refused, heapFew / 1048576.0,
                    (unsigned long long)kFew, heapMany / 1048576.0, (unsigned long long)kMany);
        ok(onDisk + 1000 >= kMany && refused == 0, "  all of them on disk, none refused");
        ok(hub.status().heldBytes <= config.maxHeldBytes, "  what the groups hold stays within their memory cap");
    }
    uint64_t heapBefore = heapInUse(), heapAfter = 0, restored = 0, back = 0;
    {
        AppHub hub(config);
        std::string error;
        ok(hub.begin(1, error), "restarted on the same file");
        heapAfter = heapInUse();
        restored = hub.status().restoredMessages;
        for (const AppGroupInfo& g : hub.groups()) {
            if (g.group == "dead") back = g.queued;
        }
    }
    std::printf("  restarted: %llu back, heap %.1f MB before, %.1f MB after\n", (unsigned long long)restored,
                heapBefore / 1048576.0, heapAfter / 1048576.0);
    ok(back == queued && restored == queued, "  every message back, counted");
    if (heapFew != 0 && heapMany != 0) {
        ok(heapMany < heapFew + kFlat,
           "  from a tenth of them on disk to all: its memory within a few MB (before: about 24 bytes more a message)");
        ok(heapAfter < heapBefore + kFlat,
           "  and a restart with them all on disk takes no more (before: a list of them, 50 MB for two million)");
    } else {
        std::printf("  (memory not measured: this system's allocator does not say what it holds)\n");
    }
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

// The consumer groups' writer thread: its CPU time (utime + stime, in clock
// ticks) and how many times it went to sleep (voluntary context switches).
// False where the system does not say.
struct WriterWork {
    long long ticks = 0, sleeps = 0;
};

bool writerWork(WriterWork& out) {
#if defined(__linux__)
    namespace fs = std::filesystem;
    std::error_code error;
    for (const fs::directory_entry& task : fs::directory_iterator("/proc/self/task", error)) {
        std::FILE* f = std::fopen((task.path() / "comm").string().c_str(), "r");
        if (f == nullptr) continue;
        char comm[32] = {0};
        const bool named = std::fgets(comm, sizeof comm, f) != nullptr && std::strncmp(comm, "mb-groups", 9) == 0;
        std::fclose(f);
        if (!named) continue;
        f = std::fopen((task.path() / "stat").string().c_str(), "r");
        if (f == nullptr) return false;
        char line[1024] = {0};
        const size_t n = std::fread(line, 1, sizeof line - 1, f);
        std::fclose(f);
        line[n] = 0;
        const char* at = std::strrchr(line, ')');
        if (at == nullptr) return false;
        // After the name: state (field 3) ... utime (14), stime (15).
        unsigned long long user = 0, system = 0;
        if (std::sscanf(at + 2, "%*c %*d %*d %*d %*d %*d %*u %*u %*u %*u %*u %llu %llu", &user, &system) != 2) {
            return false;
        }
        out.ticks = (long long)(user + system);
        f = std::fopen((task.path() / "status").string().c_str(), "r");
        if (f == nullptr) return false;
        char row[256];
        out.sleeps = -1;
        while (std::fgets(row, sizeof row, f) != nullptr) {
            long long v = 0;
            if (std::sscanf(row, "voluntary_ctxt_switches: %lld", &v) == 1) out.sleeps = v;
        }
        std::fclose(f);
        return out.sleeps >= 0;
    }
#else
    (void)out;
#endif
    return false;
}

// A SLOW DISK, on any system: SQLite's own way to its files, whose sync takes
// `syncMs` longer. For the files opened while there is one.
class SlowDisk {
public:
    explicit SlowDisk(int syncMs) {
        real() = sqlite3_vfs_find(nullptr);
        delay() = syncMs;
        if (syncMs == 0) return;
        static sqlite3_vfs slow;
        slow = *real();
        slow.pNext = nullptr;
        slow.zName = "slow-disk";
        slow.xOpen = &SlowDisk::open;
        _slow = &slow;
        sqlite3_vfs_register(_slow, 1);
    }
    ~SlowDisk() {
        if (_slow) sqlite3_vfs_unregister(_slow);
        sqlite3_vfs_register(real(), 1);
        delay() = 0;
    }

private:
    static sqlite3_vfs*& real() {
        static sqlite3_vfs* vfs = nullptr;
        return vfs;
    }
    static std::atomic<int>& delay() {
        static std::atomic<int> ms{0};
        return ms;
    }
    // The real methods, and the same with the slow sync: kept for as long as
    // the program runs, one pair for each kind of file the system has.
    struct Methods {
        const sqlite3_io_methods* real;
        sqlite3_io_methods slow;
    };
    static std::vector<std::unique_ptr<Methods>>& kinds() {
        static std::vector<std::unique_ptr<Methods>> all;
        return all;
    }
    static std::mutex& kindsLock() {
        static std::mutex lock;
        return lock;
    }
    static int open(sqlite3_vfs*, const char* name, sqlite3_file* file, int flags, int* outFlags) {
        const int rc = real()->xOpen(real(), name, file, flags, outFlags);
        if (rc != SQLITE_OK || file->pMethods == nullptr) return rc;
        std::lock_guard<std::mutex> guard(kindsLock());
        for (const auto& kind : kinds()) {
            if (kind->real == file->pMethods) {
                file->pMethods = &kind->slow;
                return rc;
            }
        }
        std::unique_ptr<Methods> kind(new Methods{file->pMethods, *file->pMethods});
        kind->slow.xSync = &SlowDisk::sync;
        file->pMethods = &kind->slow;
        kinds().push_back(std::move(kind));
        return rc;
    }
    static int sync(sqlite3_file* file, int flags) {
        const sqlite3_io_methods* methods = nullptr;
        {
            std::lock_guard<std::mutex> guard(kindsLock());
            for (const auto& kind : kinds()) {
                if (&kind->slow == file->pMethods) methods = kind->real;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(delay().load()));
        return methods->xSync(file, flags);
    }
    sqlite3_vfs* _slow = nullptr;
};

// A MEMBER HOLDING MESSAGES IT NEVER ACKNOWLEDGES DOES NOT GROW THE FILE. A
// Sparkplug host's alias table was written again every 16,384 messages of
// its group and went only once the group's oldest message was older than
// it: the 100 a hung member held kept every table written after them, and
// the disk allowance did not count tables - the file grew 4 MB a minute at
// 4,000 messages a second, for ever. A table now goes with the last message
// that names it and counts against the allowance. And the writer is woken
// for a commit, not for every message: it was, to look over everything
// waiting each time - twice the CPU it had before.
//
// Nor does a slow disk (`syncMs` more for each sync, some six a commit): what
// is dropped for the newest leaves the file in the commit that adds them,
// however much came during the one before.
void spillBoundedWhileHeld(int syncMs) {
    section(syncMs == 0 ? "a group full on disk, its member holding 100 unacknowledged: the file stays within its "
                          "allowance, each alias table goes with the last message that names it"
                        : "the same on a slow disk, a commit taking seconds");
    SlowDisk disk(syncMs);
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-held-" +
                          std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const fs::path file = dir / "groups.db";
    const auto tables = [&file](const char* sql) {
        sqlite3* db = nullptr;
        long long out = -1;
        if (sqlite3_open_v2(file.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) == SQLITE_OK) {
            sqlite3_busy_timeout(db, 5000);
            sqlite3_stmt* s = nullptr;
            if (sqlite3_prepare_v2(db, sql, -1, &s, nullptr) == SQLITE_OK && sqlite3_step(s) == SQLITE_ROW) {
                out = sqlite3_column_int64(s, 0);
            }
            sqlite3_finalize(s);
        }
        sqlite3_close(db);
        return out;
    };
    AppHubConfig config;
    config.directory = dir.string();
    // In memory 200 at most (written too after a while, for a restart);
    // on disk past that, 4 MB.
    config.maxQueued = 200;
    config.maxHeldBytes = 4ull << 20;
    config.maxDiskBytes = 4ull << 20;
    const uint64_t allowance = config.maxDiskBytes;
    // 40,000 messages at 4,000 a second (about 1.4 MB a second of rows, the
    // allowance about 3 seconds of them) from 200 devices, each born again
    // every 4,000.
    const int kDevices = 200, kBirths = 10, kEach = 4000, kRate = 4000;
    uint64_t fullAt = 0, largest = 0, diskBytes = 0, diskLimit = 0, dropped = 0, refused = 0, held = 0, kept = 0;
    // Tables in the file no message there names.
    const char* const kOrphans =
        "SELECT count(*) FROM names WHERE id NOT IN (SELECT names FROM kept WHERE names IS NOT NULL)";
    long long rows = -1, names = -1, orphans = -1, namesAfter = -1;
    WriterWork before, after;
    bool measured = false;
    {
        AppHub hub(config);
        std::string error;
        if (!hub.begin(1, error)) {
            ok(false, "a hub keeping its groups on disk starts: " + error);
            return;
        }
        struct Holder : AppConsumer {
            std::atomic<uint64_t> got{0};
            std::mutex lock;
            std::vector<uint64_t> ids;
            void deliver(uint64_t id, const AppMessage&, bool, bool) override {
                got++;
                std::lock_guard<std::mutex> guard(lock);
                ids.push_back(id);
            }
        } holder;
        AppConsumeOptions o;
        o.group = "held";
        o.filters = {"spBv1.0/#"};
        o.connection = "link";
        o.maxInFlight = 100;
        AppHub::Member* member = hub.open(o, &holder, error, nullptr, nullptr);
        if (member == nullptr) {
            ok(false, "the member opens: " + error);
            return;
        }
        std::vector<std::shared_ptr<const AppSparkplugNames>> table(kDevices);
        // The writer names its thread as it starts.
        for (int i = 0; i < 100 && !(measured = writerWork(before)); i++) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        const auto start = std::chrono::steady_clock::now();
        for (int n = 0; n < kBirths * kEach; n++) {
            const int d = n % kDevices;
            if (n % kEach == d) {
                // A birth: the device's aliases, a table of its own from now.
                std::shared_ptr<AppSparkplugNames> names(new AppSparkplugNames());
                for (int k = 0; k < 20; k++) {
                    AppSparkplugName one;
                    one.alias = (uint64_t)k;
                    one.name = "Line " + std::to_string(d) + "/Motor " + std::to_string(k) + "/Speed";
                    one.datatype = 9;
                    names->push_back(one);
                }
                table[(size_t)d] = names;
            }
            std::shared_ptr<AppMessage> m(new AppMessage());
            m->topic = "spBv1.0/plant/DDATA/node-" + std::to_string(d / 10) + "/dev-" + std::to_string(d % 10);
            m->payload = std::to_string(n) + std::string(200, 'x');
            m->qos = 1;
            m->sparkplugNames = table[(size_t)d];
            hub.connectionMessage("link", m);
            if (n % 40 == 39) {
                std::this_thread::sleep_until(start + std::chrono::microseconds((long long)(n + 1) * 1000000 / kRate));
            }
            // Looked at ten times a second: the file never gives its pages
            // back, so its largest is seen whenever that was.
            if (n % 400 == 399) {
                for (const AppGroupInfo& g : hub.groups()) {
                    if (g.group == "held" && g.droppedOldest > 0 && fullAt == 0) fullAt = (uint64_t)n;
                }
                std::error_code ignored;
                largest = std::max<uint64_t>(largest, (uint64_t)fs::file_size(file, ignored));
            }
        }
        hub.flushStore(30000);
        measured = measured && writerWork(after);
        std::error_code ignored;
        largest = std::max<uint64_t>(largest, (uint64_t)fs::file_size(file, ignored));
        // Over its allowance only until the timer has read its oldest back
        // (a slow writer's commits came after the last messages): a moment.
        for (int i = 0; i < 100; i++) {
            for (const AppGroupInfo& g : hub.groups()) {
                if (g.group == "held") {
                    diskBytes = g.diskBytes;
                    diskLimit = g.diskLimit;
                    dropped = g.droppedOldest;
                    refused = g.refused;
                    kept = g.queued;
                }
            }
            if (diskBytes <= diskLimit) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        held = holder.got.load();
        hub.flushStore(30000);
        rows = tables("SELECT count(*) FROM kept");
        names = tables("SELECT count(*) FROM names");
        orphans = tables(kOrphans);
        // The member acknowledges what it held, and goes: the tables only
        // those named stay - none of an earlier birth.
        std::vector<uint64_t> ids;
        {
            std::lock_guard<std::mutex> guard(holder.lock);
            ids.swap(holder.ids);
        }
        hub.ack(member, ids);
        hub.close(member);
        hub.flushStore(30000);
        namesAfter = tables(kOrphans);
    }
    const double seconds = (double)(kBirths * kEach) / kRate;
    std::printf("  %d messages of %d devices, %d births each; %llu held by the member, %llu oldest dropped\n",
                kBirths * kEach, kDevices, kBirths, (unsigned long long)held, (unsigned long long)dropped);
    std::printf("  file at most %.2f MB for an allowance of %.2f MB; the group counts %.2f MB of %.2f, %llu messages, %lld "
                "in the file; %lld alias tables there, %lld named by no message\n",
                largest / 1048576.0, allowance / 1048576.0, diskBytes / 1048576.0, diskLimit / 1048576.0,
                (unsigned long long)kept, rows, names, orphans);
    ok(fullAt != 0 && held == 100, "  full past its allowance, the member holding 100 it never acknowledges");
    // Beside the allowance: what the group holds in memory (300 messages, in
    // the file too after a while), and pages part full.
    ok(largest <= allowance + allowance / 8,
       "  full, the file grows no more (before: by every table written while the member held its messages, by five "
       "seconds of messages while one in memory was not yet due, and by all that came during a slow disk's commit)");
    ok(refused == 0 && dropped + kept == (uint64_t)(kBirths * kEach) && rows == (long long)kept,
       "  every message kept, or dropped as the oldest; the file holds the kept ones, all and alone");
    ok(diskBytes <= diskLimit, "  what the group counts on disk, its alias tables too, within its allowance");
    ok(names > 0 && orphans == 0,
       "  only the tables messages still name, the 100 held ones' among them (before: every table written since "
       "them)");
    ok(namesAfter == 0, "  acknowledged, the held ones' tables go with them");
    if (measured && before.sleeps >= 0) {
        const long long sleeps = after.sleeps - before.sleeps;
#if defined(__linux__)
        const long long tick = sysconf(_SC_CLK_TCK);
#else
        const long long tick = 100;    // not reached: writerWork() says nothing elsewhere
#endif
        std::printf("  the writer: %.1f%% of a core, %.2f microseconds a message; %lld sleeps (%.0f a second)\n",
                    100.0 * (double)(after.ticks - before.ticks) / (double)tick / seconds,
                    1e6 * (double)(after.ticks - before.ticks) / (double)tick / (kBirths * kEach), sleeps,
                    (double)sleeps / seconds);
        ok(sleeps <= (long long)(kBirths * kEach) / 20,
           "  the writer woken for its commits, not for every message (before: about once a message)");
    } else {
        std::printf("  (the writer's work not measured: this system does not say)\n");
    }
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

// A CORE POLLING ITS EDGE NODES WHILE THEY ARE LARGE: sixteen ListEdgeNodes at
// once, each a reply of 24,000 declarations. With api.large-calls 2, at most two
// are built at a time and the rest are answered at once RESOURCE_EXHAUSTED with
// retry-after-ms; asked again after the hint, every one is answered. Without a
// limit all sixteen are built together - on a gateway's one CPU, minutes of it.
void largeCallsAtOnce() {
    section("api.large-calls: calls carrying an edge node's declarations, a few at a time");
    Server server(2);
    if (!ok(server.started, "a server with api.large-calls 2")) return;
    auto sparkplug = v1::Sparkplug::NewStub(server.channel());
    for (int n = 0; n < 2; n++) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeSpec spec;
        spec.set_id("big" + std::to_string(n));
        spec.set_connection("big-link" + std::to_string(n));
        spec.set_group("G");
        spec.set_node("big" + std::to_string(n));
        spec.add_devices("plc");
        for (int m = 0; m < 12000; m++) {
            v1::SparkplugMetricDeclaration* d = spec.add_metrics();
            d->set_name("tag-number-" + std::to_string(m));
            d->set_device("plc");
            d->set_datatype(v1::DATATYPE_DOUBLE);
            d->set_units("kPa");
        }
        v1::SparkplugEdgeNodeInfo info;
        const grpc::Status st = sparkplug->PutEdgeNode(&c, spec, &info);
        if (!st.ok()) std::printf("    PutEdgeNode: %s\n", st.error_message().c_str());
        ok(st.ok(), "PutEdgeNode of 12,000 declarations");
    }
    std::atomic<int> answered{0}, refused{0}, hinted{0}, other{0}, afterHint{0};
    std::atomic<long long> slowestMs{0};
    // Sixteen callers held at a line and let go together, in bursts until the
    // limit has refused one: threads started one by one on a fast machine had
    // each been answered before the next began, and nothing was refused.
    int bursts = 0;
    for (; bursts < 20 && refused.load() == 0; bursts++) {
        std::atomic<bool> go{false};
        std::vector<std::thread> callers;
        for (int t = 0; t < 16; t++) {
            callers.emplace_back([&] {
                auto stub = v1::Sparkplug::NewStub(server.channel());
                while (!go.load()) std::this_thread::yield();
                for (int attempt = 0; attempt < 400; attempt++) {
                    grpc::ClientContext c;
                    authorize(c);
                    c.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                    v1::Empty e;
                    v1::SparkplugEdgeNodeList list;
                    const auto began = std::chrono::steady_clock::now();
                    const grpc::Status st = stub->ListEdgeNodes(&c, e, &list);
                    const long long took = (long long)std::chrono::duration_cast<std::chrono::milliseconds>(
                                               std::chrono::steady_clock::now() - began).count();
                    long long was = slowestMs.load();
                    while (took > was && !slowestMs.compare_exchange_weak(was, took)) {}
                    if (st.ok() && list.edge_nodes_size() == 2 && list.edge_nodes(0).spec().metrics_size() == 12000) {
                        answered++;
                        if (attempt > 0) afterHint++;
                        return;
                    }
                    if (st.error_code() != grpc::StatusCode::RESOURCE_EXHAUSTED) {
                        other++;
                        return;
                    }
                    refused++;
                    auto hint = c.GetServerTrailingMetadata().find("retry-after-ms");
                    long long wait = 10;
                    if (hint != c.GetServerTrailingMetadata().end()) {
                        hinted++;
                        wait = std::atoll(std::string(hint->second.data(), hint->second.size()).c_str());
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(std::max(1LL, std::min(wait, 1000LL))));
                }
            });
        }
        go = true;
        for (std::thread& t : callers) t.join();
    }
    std::printf("    16 callers in %d burst(s): %d answered (%d after a hint), %d refusals, slowest call %lld ms\n",
                bursts, answered.load(), afterHint.load(), refused.load(), slowestMs.load());
    equal("every caller answered in the end, each reply whole", answered.load(), 16 * bursts);
    equal("no other error", other.load(), 0);
    ok(refused.load() > 0, "more than two at once: some refused RESOURCE_EXHAUSTED");
    equal("each refusal with its retry-after-ms", hinted.load(), refused.load());
    grpc::ClientContext c;
    authorize(c);
    v1::Empty e;
    v1::StatsReply stats;
    ok(v1::Admin::NewStub(server.channel())->Stats(&c, e, &stats).ok() &&
           stats.large_calls_refused() == (uint64_t)refused.load(),
       "Admin.Stats large_calls_refused counts them");
}

// AN EDGE NODE'S DECLARATION ON THE DISK: every device and metric, written
// once for a burst of changes, and not at all when the same declaration is
// put again - a gateway's core puts its whole declaration on every reconnect,
// and these gateways run on SD cards and eMMC.
void declarationWrittenOnlyWhenChanged() {
    section("an edge node's declaration on the disk: whole, once for a burst, never for the same again");
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-decl-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const fs::path file = dir / "sparkplug-nodes.json";
    const long long windowMs = 1500;           // write-after-ms
    AppSparkplugEdgeNodeSpec spec;
    spec.id = "gwd";
    spec.connection = "upd";
    spec.group = "plantd";
    spec.node = "gw-d";
    for (int d = 0; d < 12; d++) {
        const std::string device = "dev" + std::to_string(d);
        spec.devices.push_back(device);
        for (int m = 0; m < 1000; m++) {
            AppSparkplugMetricDeclaration one;
            one.name = "m" + std::to_string(m);
            one.device = device;
            one.datatype = 10;
            spec.metrics.push_back(one);
        }
    }
    auto text = [&] {
        std::ifstream in(file, std::ios::binary);
        std::stringstream all;
        all << in.rdbuf();
        return all.str();
    };
    auto stamp = [&] {
        std::error_code ignored;
        return fs::last_write_time(file, ignored);
    };
    // Every change of the file seen, looked at every 10 ms for `ms`.
    auto writesFor = [&](int ms) {
        int writes = 0;
        fs::file_time_type was = stamp();
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
        while (std::chrono::steady_clock::now() < until) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            const fs::file_time_type now = stamp();
            if (now != was) writes++;
            was = now;
        }
        return writes;
    };
    AppSparkplugEdgeNodeSpec last;
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        connections.journalAfterMs(windowMs);
        std::string error;
        ok(connections.start(error), "started");
        ok(connections.putEdgeNode(spec, nullptr, error), "a node of 12 devices, 12,000 metrics, put");
        ok(!fs::exists(file), "  not written at once: write-after-ms gathers what follows");
        ok(check::until([&] { return text().find("\"device\":\"dev11\"") != std::string::npos; },
                        [] { std::this_thread::sleep_for(std::chrono::milliseconds(10)); }, (int)windowMs + 3000),
           "  then written, every device and metric with it");
        std::printf("    %zu bytes\n", text().size());
        for (int i = 0; i < 20; i++) connections.putEdgeNode(spec, nullptr, error);
        ok(writesFor((int)windowMs + 1000) == 0, "  the same declaration put 20 times more: not written");
        // A burst: a section's metrics as screens open it, 20 changes.
        for (int i = 1; i <= 20; i++) {
            std::vector<AppSparkplugMetricDeclaration> metrics;
            for (int m = 0; m < i; m++) {
                AppSparkplugMetricDeclaration one;
                one.name = "s" + std::to_string(m);
                one.datatype = 10;
                metrics.push_back(one);
            }
            bool online = false, notFound = false;
            connections.putDevice("gwd", "section", metrics, {}, false, online, notFound, error);
        }
        ok(writesFor((int)windowMs + 1000) == 1, "  20 PutDevice calls at once: written once");
        ok(text().find("\"name\":\"s19\",\"device\":\"section\"") != std::string::npos, "  with the last of them");
        AppSparkplugEdgeNodeInfo info;
        connections.getEdgeNode("gwd", info);
        last = info.spec;
        const fs::file_time_type before = stamp();
        connections.stop();
        ok(stamp() == before, "  a clean stop: nothing changed, not written");
    }
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        connections.journalAfterMs(windowMs);
        std::string error;
        ok(connections.start(error), "started again on the same directory");
        AppSparkplugEdgeNodeInfo info;
        ok(connections.getEdgeNode("gwd", info) && info.spec.devices.size() == 13 && info.spec.metrics.size() == 12020,
           "  its whole declaration back: 13 devices, 12,020 metrics");
        for (int i = 0; i < 20; i++) connections.putEdgeNode(last, nullptr, error);
        ok(writesFor((int)windowMs + 1000) == 0, "  the same declaration put 20 times after a restart: not written");
        connections.stop();
    }
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

// A LIVE-ONLY DEVICE IS NOT SAVED: a screen's section, put and deleted many
// times an hour, rewrote the whole declaration on a gateway's flash each time.
// Through PutDevice or PutEdgeNode it changes nothing on the disk; an ordinary
// device does, once, after write-after-ms.
void liveOnlyNotSaved() {
    section("a live-only device: not saved with its node's declaration, so its put and delete write nothing");
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-live-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const fs::path file = dir / "sparkplug-nodes.json";
    const long long windowMs = 500;            // write-after-ms
    auto metric = [](const std::string& device, const std::string& name) {
        AppSparkplugMetricDeclaration m;
        m.device = device;
        m.name = name;
        m.datatype = 10;
        return m;
    };
    AppSparkplugEdgeNodeSpec spec;
    spec.id = "gwl";
    spec.connection = "upl";
    spec.group = "plantl";
    spec.node = "gw-l";
    spec.devices = {"dev0", "dev1"};
    spec.metrics.push_back(metric("", "Uptime"));
    for (const char* d : {"dev0", "dev1"}) {
        for (int m = 0; m < 50; m++) spec.metrics.push_back(metric(d, "m" + std::to_string(m)));
    }
    auto withSection = [&](const AppSparkplugEdgeNodeSpec& base, const std::string& name) {
        AppSparkplugEdgeNodeSpec s = base;
        s.devices.push_back(name);
        for (int m = 0; m < 20; m++) s.metrics.push_back(metric(name, "s" + std::to_string(m)));
        s.liveOnlyDevices.insert(name);
        return s;
    };
    std::vector<AppSparkplugMetricDeclaration> sectionMetrics;
    for (int m = 0; m < 20; m++) sectionMetrics.push_back(metric("", "s" + std::to_string(m)));
    auto text = [&] {
        std::ifstream in(file, std::ios::binary);
        std::stringstream all;
        all << in.rdbuf();
        return all.str();
    };
    auto stamp = [&] {
        std::error_code ignored;
        return fs::last_write_time(file, ignored);
    };
    auto writesFor = [&](int ms) {
        int writes = 0;
        fs::file_time_type was = stamp();
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
        while (std::chrono::steady_clock::now() < until) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            const fs::file_time_type now = stamp();
            if (now != was) writes++;
            was = now;
        }
        return writes;
    };
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        connections.journalAfterMs(windowMs);
        std::string error;
        ok(connections.start(error), "started");
        ok(connections.putEdgeNode(spec, nullptr, error), "a node of 2 devices put");
        ok(check::until([&] { return text().find("\"device\":\"dev1\"") != std::string::npos; },
                        [] { std::this_thread::sleep_for(std::chrono::milliseconds(10)); }, (int)windowMs + 3000),
           "  written after write-after-ms");
        const std::string saved = text();
        bool online = false, notFound = false, each = true;
        for (int i = 0; i < 10; i++) {
            each = connections.putDevice("gwl", "section", sectionMetrics, {}, true, online, notFound, error) &&
                   connections.removeDevice("gwl", "section", notFound, error) && each;
        }
        ok(each, "a live-only section put and deleted, 10 times");
        ok(connections.putDevice("gwl", "section", sectionMetrics, {}, true, online, notFound, error),
           "  and put once more, left there");
        AppSparkplugEdgeNodeInfo info;
        ok(connections.getEdgeNode("gwl", info) && info.spec.liveOnlyDevices.count("section") &&
               std::find(info.spec.devices.begin(), info.spec.devices.end(), "section") != info.spec.devices.end(),
           "  GetEdgeNode names it, among its devices and as live only");
        ok(writesFor((int)windowMs + 700) == 0 && text() == saved, "  nothing written: the file is as it was");
        ok(connections.putDevice("gwl", "dev2", sectionMetrics, {}, false, online, notFound, error),
           "an ordinary device put");
        ok(writesFor((int)windowMs / 2) == 0, "  not written at once");
        ok(writesFor((int)windowMs + 700) == 1 && text().find("\"device\":\"dev2\"") != std::string::npos &&
               text().find("section") == std::string::npos,
           "  then written once, with it and without the live-only section");
        ok(connections.removeDevice("gwl", "dev2", notFound, error) && connections.removeDevice("gwl", "section", notFound, error),
           "  both deleted");
        ok(writesFor((int)windowMs + 700) == 1 && text() == saved, "  written once, as it was before them");

        // Through PutEdgeNode: live_only_devices, said in full on every call.
        ok(connections.putEdgeNode(withSection(spec, "section"), nullptr, error), "PutEdgeNode with a live-only section");
        ok(connections.putEdgeNode(spec, nullptr, error), "  the same without it");
        ok(connections.putEdgeNode(withSection(spec, "other"), nullptr, error), "  the same with another section");
        ok(writesFor((int)windowMs + 700) == 0 && text() == saved, "  nothing written for the three");
        AppSparkplugEdgeNodeSpec edited = withSection(spec, "other");
        edited.metrics.push_back(metric("dev0", "added"));
        ok(connections.putEdgeNode(edited, nullptr, error), "a tag added while the section is named");
        ok(writesFor((int)windowMs + 700) == 1 && text().find("\"name\":\"added\"") != std::string::npos &&
               text().find("other") == std::string::npos,
           "  written once, without the section");
        ok(connections.getEdgeNode("gwl", info) && info.spec.liveOnlyDevices.size() == 1 &&
               info.spec.liveOnlyDevices.count("other"),
           "  the section still live only");
        // A PutDevice without the flag: an ordinary device, saved.
        ok(connections.putDevice("gwl", "other", sectionMetrics, {}, false, online, notFound, error) &&
               connections.getEdgeNode("gwl", info) && info.spec.liveOnlyDevices.empty(),
           "PutDevice without live_only: the section an ordinary device");
        ok(writesFor((int)windowMs + 700) == 1 && text().find("\"device\":\"other\"") != std::string::npos,
           "  written once, with it");
        AppSparkplugEdgeNodeSpec wrong = spec;
        wrong.liveOnlyDevices.insert("nowhere");
        const bool refusedWrong = !connections.putEdgeNode(wrong, nullptr, error);
        ok(refusedWrong && error.find("not in devices") != std::string::npos,
           "a live-only device not in devices: refused (" + error + ")");
        ok(connections.putEdgeNode(withSection(edited, "section"), nullptr, error), "the section put live only again");
        connections.stop();
    }
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        std::string error;
        ok(connections.start(error), "started again on the same directory");
        AppSparkplugEdgeNodeInfo info;
        bool any = false;
        if (connections.getEdgeNode("gwl", info)) {
            for (const AppSparkplugMetricDeclaration& m : info.spec.metrics) any = any || m.device == "section";
        }
        ok(info.spec.devices.size() == 2 && !any && info.spec.liveOnlyDevices.empty(),
           "  its declaration back without the live-only section, nor its metrics");
        connections.stop();
    }
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

#if defined(__linux__)
// WHAT AN EDGE NODE KEPT, THROUGH A KILL: the server killed while its node
// kept values (its link down), started again on the same directory with its
// primary host online, and the application's PutEdgeNode - every device and
// metric, as a gateway's core sends it once its stream is back - arriving a
// moment after the node is born. Every kept value is sent; none counted lost.
// `withoutDevices`: the declaration on the disk has the node's own metrics
// only - one an earlier release wrote, or a kill before a change was saved -
// so what was kept for the devices waits for the application's declaration.
// `liveOnly`: a live-only section given values too in the first life (1:
// put by PutDevice, 2: named in PutEdgeNode) and not declared in the second,
// as an application holding no screens after a restart does: nothing of it
// kept, so nothing of it counted lost or said.
namespace killrig {
AppSparkplugEdgeNodeSpec nodeSpec(int devices, int metrics, uint32_t historyRate) {
    AppSparkplugEdgeNodeSpec spec;
    spec.id = "gwk";
    spec.connection = "upk";
    spec.group = "plantk";
    spec.node = "gw-k";
    spec.primaryHostId = "scadak";
    spec.historyRate = historyRate;
    AppSparkplugMetricDeclaration uptime;
    uptime.name = "Uptime";
    uptime.datatype = 10;                  // Double
    spec.metrics.push_back(uptime);
    for (int d = 0; d < devices; d++) {
        const std::string device = "dev" + std::to_string(d);
        spec.devices.push_back(device);
        for (int m = 0; m < metrics; m++) {
            AppSparkplugMetricDeclaration one;
            one.name = "m" + std::to_string(m);
            one.device = device;
            one.datatype = 10;
            spec.metrics.push_back(one);
        }
    }
    return spec;
}
uint16_t freePort() {
    const int s = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = 0;
    ::bind(s, (sockaddr*)&a, sizeof a);
    socklen_t n = sizeof a;
    ::getsockname(s, (sockaddr*)&a, &n);
    const uint16_t port = ntohs(a.sin_port);
    ::close(s);
    return port;
}
} // namespace killrig

void edgeHistoryThroughKill(uint32_t historyRate, bool withoutDevices, int liveOnly = 0) {
    const std::string title = "an edge node's kept values through a kill, history_rate " + std::to_string(historyRate) +
                              (withoutDevices ? ", its devices not on the disk" : "") +
                              (liveOnly == 1   ? ", a live-only section put by PutDevice"
                               : liveOnly == 2 ? ", a live-only section named in PutEdgeNode"
                                               : "") +
                              ": the declaration back a moment after the birth, none lost";
    section(title.c_str());
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-kill-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const uint16_t port = killrig::freePort();
    const int devices = 7, metrics = 10, rounds = 50;
    const AppSparkplugEdgeNodeSpec spec = killrig::nodeSpec(devices, metrics, historyRate);
    const uint64_t total = (uint64_t)rounds * (uint64_t)(devices * metrics + 1);
    int ready[2];
    if (::pipe(ready) != 0) return;
    const pid_t child = ::fork();
    if (child == 0) {
        // The first life: its link's broker not there, so the node is never born and keeps everything.
        ::close(ready[0]);
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        connections.journalAfterMs(0);     // on the disk at once, as after write-after-ms
        std::string error;
        if (!connections.start(error)) ::_exit(2);
        AppConnectionSpec link;
        link.id = "upk";
        link.servers.push_back(AppEndpoint{"127.0.0.1", port});
        link.clientId = "gw-k-link";
        link.keepaliveSeconds = 5;
        if (!connections.put(link, nullptr, error)) ::_exit(3);
        std::vector<AppSparkplugMetricDeclaration> section;
        for (int m = 0; m < 3; m++) {
            AppSparkplugMetricDeclaration one;
            one.name = "s" + std::to_string(m);
            one.datatype = 10;
            section.push_back(one);
        }
        AppSparkplugEdgeNodeSpec first = spec;
        if (liveOnly == 2) {
            first.devices.push_back("section");
            for (AppSparkplugMetricDeclaration one : section) {
                one.device = "section";
                first.metrics.push_back(one);
            }
            first.liveOnlyDevices.insert("section");
        }
        if (!connections.putEdgeNode(first, nullptr, error)) ::_exit(4);
        bool online = false, notFound = false;
        if (liveOnly == 1 && !connections.putDevice("gwk", "section", section, {}, true, online, notFound, error)) {
            ::_exit(6);
        }
        uint64_t kept = 0;
        for (int r = 0; r < rounds; r++) {
            if (liveOnly) {
                std::vector<AppSparkplugSet> sets;
                for (int m = 0; m < 3; m++) {
                    AppSparkplugSet s;
                    s.name = "s" + std::to_string(m);
                    s.value = mq_spDouble(5000000.0 + r * 10 + m);
                    s.timestamp = 1793000000000ull + (uint64_t)r;
                    sets.push_back(s);
                }
                uint32_t sent = 0, k = 0;
                std::vector<std::string> unknown, refused;
                connections.setValues("gwk", "section", sets, sent, k, unknown, refused, error);
                kept += k;                 // none: `total` is the ordinary values alone
            }
            for (int d = -1; d < devices; d++) {
                std::vector<AppSparkplugSet> sets;
                for (int m = 0; m < (d < 0 ? 1 : metrics); m++) {
                    AppSparkplugSet s;
                    s.name = d < 0 ? "Uptime" : "m" + std::to_string(m);
                    s.value = mq_spDouble(d < 0 ? 900000.0 + r : (double)(d * 100000 + r * 100 + m));
                    s.timestamp = 1793000000000ull + (uint64_t)r;
                    sets.push_back(s);
                }
                uint32_t sent = 0, k = 0;
                std::vector<std::string> unknown, refused;
                connections.setValues("gwk", d < 0 ? "" : "dev" + std::to_string(d), sets, sent, k, unknown, refused,
                                      error);
                kept += k;
            }
        }
        AppSparkplugEdgeNodeInfo info;
        connections.getEdgeNode("gwk", info);
        const char yes = kept == total && info.history == total ? 1 : 0;
        if (::write(ready[1], &yes, 1) != 1) ::_exit(5);
        for (;;) std::this_thread::sleep_for(std::chrono::seconds(1));    // killed here
    }
    ::close(ready[1]);
    char yes = 0;
    const bool told = ::read(ready[0], &yes, 1) == 1;
    ::close(ready[0]);
    ::kill(child, SIGKILL);
    ::waitpid(child, nullptr, 0);
    if (!ok(told && yes == 1, "the first life keeps " + std::to_string(total) + " values, its link down; then SIGKILL"))
        return;
    {
        std::ifstream in(dir / "sparkplug-nodes.json");
        std::stringstream text;
        text << in.rdbuf();
        std::string saved = text.str();
        ok(saved.find("\"device\":\"dev6\"") != std::string::npos,
           "  its declaration on the disk with every device and metric, though it never stopped cleanly");
        if (liveOnly) ok(saved.find("section") == std::string::npos, "  and without the live-only section");
        if (withoutDevices) {
            // The node's own metric first, its devices' after it.
            saved = std::regex_replace(saved, std::regex(",\\{\"name\":\"[^\"]*\",\"device\":\"[^\"]+\"[^{}]*\\}"), "");
            saved = std::regex_replace(saved, std::regex("\"devices\":\\[[^\\]]*\\]"), "\"devices\":[]");
            std::ofstream(dir / "sparkplug-nodes.json", std::ios::binary | std::ios::trunc) << saved;
            ok(saved.find("dev0") == std::string::npos && saved.find("Uptime") != std::string::npos,
               "  written again without its devices");
        }
    }

    // The second life: the link's broker there, the primary host online.
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = port;
    c.shards = 2;
    if (!ok(broker.start(c), "its link's broker up")) return;
    Fleet fleet(port);
    Client& watcher = fleet.make("kill-watcher");
    watcher.subscribe("spBv1.0/plantk/#", MQ_QOS_1);
    Client& host = fleet.make("scadak-host");
    ok(fleet.connected(watcher) && fleet.connected(host) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    host.publish("spBv1.0/STATE/scadak", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
    fleet.until([] { return false; }, 200);
    // Its stderr, which the server's log lines go to, read back below.
    const fs::path said = dir / "stderr.txt";
    std::fflush(stderr);
    const int stderrWas = ::dup(2);
    const int into = ::open(said.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    ::dup2(into, 2);
    ::close(into);
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        std::string error;
        ok(connections.start(error), "started again on the same directory");
        AppSparkplugEdgeNodeInfo info;
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwk", info);
               return info.born;
           }, 10000),
           "  born from its restored spec");
        size_t restoredDeviceMetrics = 0;
        for (const AppSparkplugMetricDeclaration& m : info.spec.metrics) restoredDeviceMetrics += !m.device.empty();
        std::printf("    restored spec at the birth: %zu devices, %zu device metrics; history %llu, lost %llu\n",
                    info.spec.devices.size(), restoredDeviceMetrics, (unsigned long long)info.history,
                    (unsigned long long)info.historyLost);
        // The core's stream back: its one PutEdgeNode, every device and metric.
        fleet.until([] { return false; }, 50);
        ok(connections.putEdgeNode(spec, nullptr, error), "  the application's PutEdgeNode, a moment later");
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwk", info);
               return info.history == 0;
           }, 30000),
           "  what it kept is sent and proven");
        // The last of it on its way to the watcher still: waited for.
        std::set<double> historical;
        size_t decoded = 0;
        fleet.until([&] {
            for (; decoded < watcher.got.size(); decoded++) {
                const check::Got& g = watcher.got[decoded];
                if (g.topic.find("DATA") == std::string::npos) continue;
                modbee::sparkplug::v1::Payload p;
                if (!p.ParseFromString(g.payload)) continue;
                for (const auto& m : p.metrics()) {
                    if (m.is_historical()) historical.insert(m.double_value());
                }
            }
            return historical.size() + info.historyLost >= total;
        }, 3000);
        if (!ok(info.historyLost == 0 && historical.size() == total,
                "  none counted lost, every kept value arrives is_historical")) {
            std::printf("    history_lost %llu; %zu of %llu arrived is_historical\n",
                        (unsigned long long)info.historyLost, historical.size(), (unsigned long long)total);
        }
        ok(!info.historyDropping, "  history_dropping never set");
        connections.stop();
    }
    std::fflush(stderr);
    ::dup2(stderrWas, 2);
    ::close(stderrWas);
    {
        std::ifstream in(said);
        size_t lossLines = 0;
        for (std::string line; std::getline(in, line);) {
            std::fprintf(stderr, "%s\n", line.c_str());          // as it would have been
            if (line.find("\"gwk\"") != std::string::npos &&
                (line.find(" lost") != std::string::npos || line.find("let go") != std::string::npos)) {
                lossLines++;
            }
        }
        ok(lossLines == 0, "  no loss said in the log (" + std::to_string(lossLines) + " lines)");
    }
    host.publish("spBv1.0/STATE/scadak", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 100);
    broker.stop();
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

// AND WHAT IS REALLY UNDECLARED: once the application has declared the node
// in this process, a kept value of a device it removed, or of a metric it gave
// another datatype, is dropped and counted - said once for the cause, and
// with the total once what it kept is empty - never held for ever.
void edgeHistoryReallyUndeclared() {
    section("an edge node's kept values of a device removed, a metric retyped, by the application: dropped, counted, said once");
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-undecl-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const uint16_t port = killrig::freePort();
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = port;
    c.shards = 2;
    if (!ok(broker.start(c), "a broker up")) return;
    Fleet fleet(port);
    Client& watcher = fleet.make("undecl-watcher");
    watcher.subscribe("spBv1.0/plantu/#", MQ_QOS_1);
    Client& host = fleet.make("scadau-host");
    ok(fleet.connected(watcher) && fleet.connected(host) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    auto metric = [](const std::string& device, const std::string& name, uint32_t datatype) {
        AppSparkplugMetricDeclaration m;
        m.device = device;
        m.name = name;
        m.datatype = datatype;
        return m;
    };
    AppSparkplugEdgeNodeSpec spec;
    spec.id = "gwu";
    spec.connection = "upu";
    spec.group = "plantu";
    spec.node = "gw-u";
    spec.primaryHostId = "scadau";             // offline: never born, so it keeps what it is given
    spec.devices = {"dev0", "dev1"};
    spec.metrics.push_back(metric("", "Uptime", 10));
    spec.metrics.push_back(metric("dev0", "m0", 10));
    spec.metrics.push_back(metric("dev0", "m1", 10));
    spec.metrics.push_back(metric("dev1", "m0", 10));
    // Its stderr, which the server's log lines go to, read back below.
    const fs::path said = dir / "stderr.txt";
    std::fflush(stderr);
    const int stderrWas = ::dup(2);
    const int into = ::open(said.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    ::dup2(into, 2);
    ::close(into);
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, (dir / "state").string());
        std::string error;
        ok(connections.start(error), "started");
        AppConnectionSpec link;
        link.id = "upu";
        link.servers.push_back(AppEndpoint{"127.0.0.1", port});
        link.clientId = "gw-u-link";
        link.keepaliveSeconds = 5;
        ok(connections.put(link, nullptr, error) && connections.putEdgeNode(spec, nullptr, error),
           "a node of two devices, its primary host offline");
        // Each round: Uptime; dev0's m0 and m1; dev1's m0 - every value its own.
        uint64_t kept = 0;
        for (int r = 0; r < 10; r++) {
            for (int d = -1; d < 2; d++) {
                std::vector<AppSparkplugSet> sets;
                const std::vector<std::string> names =
                    d < 0 ? std::vector<std::string>{"Uptime"}
                          : d == 0 ? std::vector<std::string>{"m0", "m1"} : std::vector<std::string>{"m0"};
                for (const std::string& name : names) {
                    AppSparkplugSet one;
                    one.name = name;
                    one.value = mq_spDouble(1000.0 * r + 100.0 * (d + 1) + (double)sets.size());
                    one.timestamp = 1793000000000ull + (uint64_t)r;
                    sets.push_back(one);
                }
                uint32_t sent = 0, k = 0;
                std::vector<std::string> unknown, refused;
                connections.setValues("gwu", d < 0 ? "" : "dev" + std::to_string(d), sets, sent, k, unknown, refused,
                                      error);
                kept += k;
            }
        }
        ok(kept == 40, "  40 values kept, not born (" + std::to_string(kept) + ")");
        // Declared again by the application: dev1 gone, dev0's m0 an Int64 now.
        AppSparkplugEdgeNodeSpec next = spec;
        next.devices = {"dev0"};
        next.metrics = AppSparkplugEdgeNodeSpec().metrics;
        next.metrics.push_back(metric("", "Uptime", 10));
        next.metrics.push_back(metric("dev0", "m0", 4));
        next.metrics.push_back(metric("dev0", "m1", 10));
        ok(connections.putEdgeNode(next, nullptr, error), "  declared again: a device removed, a metric retyped");
        host.publish("spBv1.0/STATE/scadau", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
        AppSparkplugEdgeNodeInfo info;
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwu", info);
               return info.born && info.history == 0;
           }, 10000),
           "  born, and what it kept is empty: nothing held for ever");
        ok(info.historyLost == 20,
           "  the 20 of dev1 and of the retyped m0 counted lost (" + std::to_string(info.historyLost) + ")");
        std::set<double> historical;
        size_t decoded = 0;
        fleet.until([&] {
            for (; decoded < watcher.got.size(); decoded++) {
                const check::Got& g = watcher.got[decoded];
                if (g.topic.find("DATA") == std::string::npos) continue;
                modbee::sparkplug::v1::Payload p;
                if (!p.ParseFromString(g.payload)) continue;
                for (const auto& m : p.metrics()) {
                    if (m.is_historical()) historical.insert(m.double_value());
                }
            }
            return historical.size() >= 20;
        }, 3000);
        ok(historical.size() == 20, "  the other 20 sent, is_historical (" + std::to_string(historical.size()) + ")");
        connections.stop();
    }
    {
        // A loss that goes on - full, a value dropped every 100 ms for 1.5 s -
        // said again as it goes, not only at its first and once it is empty.
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, (dir / "state-full").string());
        std::string error;
        AppConnectionSpec link;
        link.id = "upf";
        link.servers.push_back(AppEndpoint{"127.0.0.1", port});
        link.clientId = "gw-f-link";
        link.keepaliveSeconds = 5;
        AppSparkplugEdgeNodeSpec full;
        full.id = "gwf";
        full.connection = "upf";
        full.group = "plantu";
        full.node = "gw-f";
        full.primaryHostId = "nobody";
        full.historyMax = 5;
        full.metrics.push_back(metric("", "Uptime", 10));
        ok(connections.start(error) && connections.put(link, nullptr, error) &&
               connections.putEdgeNode(full, nullptr, error),
           "a node keeping at most 5, never born");
        for (int i = 0; i < 16; i++) {
            AppSparkplugSet one;
            one.name = "Uptime";
            one.value = mq_spDouble((double)i);
            uint32_t sent = 0, k = 0;
            std::vector<std::string> unknown, refused;
            std::vector<AppSparkplugSet> sets(1, one);
            connections.setValues("gwf", "", sets, sent, k, unknown, refused, error);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        // Past the back-off - a second after the first line, then two - the rest said.
        std::this_thread::sleep_for(std::chrono::milliseconds(3000));
        AppSparkplugEdgeNodeInfo info;
        connections.getEdgeNode("gwf", info);
        ok(info.historyLost == 11, "  11 dropped (" + std::to_string(info.historyLost) + ")");
        connections.stop();
    }
    std::fflush(stderr);
    ::dup2(stderrWas, 2);
    ::close(stderrWas);
    std::ifstream in(said);
    size_t cause = 0, closing = 0, fullFirst = 0, fullSoFar = 0, fullLost = 0;
    for (std::string line; std::getline(in, line);) {
        std::fprintf(stderr, "%s\n", line.c_str());          // as it would have been
        if (line.find("\"gwf\"") != std::string::npos) {
            fullFirst += line.find("what it keeps is full") != std::string::npos;
            const size_t at = line.find(" more of the values it kept lost since last said (");
            if (at != std::string::npos) {
                fullSoFar++;
                fullLost = std::strtoull(line.c_str() + at + std::strlen(" more of the values it kept lost since last said ("),
                                         nullptr, 10);
            }
        }
        if (line.find("\"gwu\"") == std::string::npos) continue;
        if (line.find("no longer has, or now gives another datatype") != std::string::npos) cause++;
        if (line.find("empty again; 20 of its values were lost") != std::string::npos) closing++;
    }
    ok(cause == 1, "  the cause said once in the log (" + std::to_string(cause) + ")");
    ok(closing == 1, "  and the total once it is empty");
    ok(fullFirst == 1 && fullSoFar >= 1 && fullSoFar <= 3 && fullLost == 11,
       "  a loss that goes on: said at its first, then how many so far, backed off (" +
           std::to_string(fullSoFar) + " lines, the last saying " + std::to_string(fullLost) + ")");
    host.publish("spBv1.0/STATE/scadau", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 100);
    broker.stop();
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

// A LIVE-ONLY DEVICE'S VALUES, NOT BORN AND BORN: while the node is not born
// they are neither sent nor kept - nothing on the disk, nothing counted lost -
// where an ordinary device's are kept; what was kept of it before it was made
// live only is let go uncounted; live values while born go out as ever, and
// moving a device between live only and kept is no birth.
void liveOnlyValues() {
    section("a live-only device's values: not kept while not born, live while born, never a birth to change");
    const uint16_t port = killrig::freePort();
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = port;
    c.shards = 2;
    if (!ok(broker.start(c), "a broker up")) return;
    Fleet fleet(port);
    Client& watcher = fleet.make("live-watcher");
    watcher.subscribe("spBv1.0/plantv/#", MQ_QOS_1);
    Client& host = fleet.make("scadav-host");
    ok(fleet.connected(watcher) && fleet.connected(host) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    auto metric = [](const std::string& device, const std::string& name) {
        AppSparkplugMetricDeclaration m;
        m.device = device;
        m.name = name;
        m.datatype = 10;
        return m;
    };
    AppSparkplugEdgeNodeSpec spec;
    spec.id = "gwv";
    spec.connection = "upv";
    spec.group = "plantv";
    spec.node = "gw-v";
    spec.primaryHostId = "scadav";             // offline: not born until its STATE says so
    spec.devices = {"dev0"};
    spec.metrics.push_back(metric("", "Uptime"));
    spec.metrics.push_back(metric("dev0", "m0"));
    spec.metrics.push_back(metric("dev0", "m1"));
    const std::vector<AppSparkplugMetricDeclaration> section = {metric("", "s0"), metric("", "s1")};
    auto values = [](const char* a, const char* b, double v) {
        std::vector<AppSparkplugSet> sets(2);
        sets[0].name = a;
        sets[1].name = b;
        sets[0].value = mq_spDouble(v);
        sets[1].value = mq_spDouble(v + 1);
        return sets;
    };
    // Messages of this kind ("DBIRTH", "DDATA") for this device ("": the node's) the watcher has.
    auto count = [&](const std::string& kind, const std::string& device, bool historicalOnly = false) {
        const std::string topic = "spBv1.0/plantv/" + kind + "/gw-v" + (device.empty() ? "" : "/" + device);
        size_t n = 0;
        for (const check::Got& g : watcher.got) {
            if (g.topic != topic) continue;
            if (!historicalOnly) {
                n++;
                continue;
            }
            modbee::sparkplug::v1::Payload p;
            if (!p.ParseFromString(g.payload)) continue;
            for (const auto& m : p.metrics()) n += m.is_historical() ? 1 : 0;
        }
        return n;
    };
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, std::string());
        std::string error;
        AppConnectionSpec link;
        link.id = "upv";
        link.servers.push_back(AppEndpoint{"127.0.0.1", port});
        link.clientId = "gw-v-link";
        link.keepaliveSeconds = 5;
        bool online = false, notFound = false;
        ok(connections.start(error) && connections.put(link, nullptr, error) &&
               connections.putEdgeNode(spec, nullptr, error) &&
               connections.putDevice("gwv", "section", section, {}, true, online, notFound, error),
           "a node with an ordinary device and a live-only section, not born");
        uint32_t sent = 0, kept = 0, sectionSent = 0, sectionKept = 0;
        std::vector<std::string> unknown, refused;
        for (int i = 0; i < 5; i++) {
            std::vector<AppSparkplugSet> sets = values("m0", "m1", 100.0 + 10 * i);
            uint32_t s = 0, k = 0;
            connections.setValues("gwv", "dev0", sets, s, k, unknown, refused, error);
            sent += s;
            kept += k;
            sets = values("s0", "s1", 200.0 + 10 * i);
            connections.setValues("gwv", "section", sets, s, k, unknown, refused, error);
            sectionSent += s;
            sectionKept += k;
        }
        AppSparkplugEdgeNodeInfo info;
        connections.getEdgeNode("gwv", info);
        ok(kept == 10 && sent == 0, "  the ordinary device's 10 values kept (" + std::to_string(kept) + ")");
        ok(sectionKept == 0 && sectionSent == 0 && unknown.empty() && refused.empty(),
           "  the section's 10: neither sent nor kept (kept " + std::to_string(sectionKept) + ")");
        ok(info.history == 10 && info.historyLost == 0 && !info.historyDropping,
           "  history 10, none lost, not dropping (" + std::to_string(info.history) + ", " +
               std::to_string(info.historyLost) + ")");
        // Kept while ordinary, then made live only: let go uncounted once born.
        connections.putDevice("gwv", "section", section, {}, false, online, notFound, error);
        std::vector<AppSparkplugSet> sets = values("s0", "s1", 300.0);
        connections.setValues("gwv", "section", sets, sectionSent, sectionKept, unknown, refused, error);
        ok(sectionKept == 2, "  made ordinary, the section's values are kept");
        connections.putDevice("gwv", "section", section, {}, true, online, notFound, error);
        connections.getEdgeNode("gwv", info);
        ok(info.history == 12, "  and stay kept once it is live only again (" + std::to_string(info.history) + ")");

        host.publish("spBv1.0/STATE/scadav", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwv", info);
               return info.born && info.history == 0;
           }, 10000),
           "its host online: born, and what it kept gone");
        fleet.until([&] { return count("DDATA", "dev0", true) >= 10; }, 3000);
        ok(info.historyLost == 0 && !info.historyDropping, "  none counted lost");
        ok(count("DDATA", "dev0", true) == 10 && count("DDATA", "section", true) == 0,
           "  the ordinary device's 10 sent as history, none of the section's (" +
               std::to_string(count("DDATA", "section", true)) + ")");

        const size_t nbirths = count("NBIRTH", ""), dev0Births = count("DBIRTH", "dev0"),
                     sectionBirths = count("DBIRTH", "section");
        ok(nbirths == 1 && dev0Births == 1 && sectionBirths == 1, "  born once, each device once");
        sets = values("s0", "s1", 400.0);
        connections.setValues("gwv", "section", sets, sectionSent, sectionKept, unknown, refused, error);
        ok(sectionSent == 2 && sectionKept == 0 &&
               fleet.until([&] { return count("DDATA", "section") >= 1; }, 3000),
           "  born: the section's values go out live");
        connections.putDevice("gwv", "section", section, {}, false, online, notFound, error);
        connections.putDevice("gwv", "section", section, {}, true, online, notFound, error);
        AppSparkplugEdgeNodeSpec edited = spec;
        edited.metrics.push_back(metric("dev0", "added"));
        edited.devices.push_back("section");
        edited.metrics.push_back(metric("section", "s0"));
        edited.metrics.push_back(metric("section", "s1"));
        edited.liveOnlyDevices.insert("section");
        ok(connections.putEdgeNode(edited, nullptr, error), "  made ordinary, live only again, then a tag added to dev0");
        fleet.until([&] { return count("DBIRTH", "dev0") > dev0Births; }, 3000);
        fleet.until([] { return false; }, 300);
        ok(count("NBIRTH", "") == nbirths && count("DBIRTH", "section") == sectionBirths &&
               count("DBIRTH", "dev0") == dev0Births + 1,
           "  dev0 born again for its tag; the node and the section not (" +
               std::to_string(count("DBIRTH", "section") - sectionBirths) + " section births)");
        ok(connections.getEdgeNode("gwv", info) && info.spec.liveOnlyDevices.count("section") == 1,
           "  the section still live only");
        connections.stop();
    }
    host.publish("spBv1.0/STATE/scadav", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 100);
    broker.stop();
}

// The server's CPU time so far, every thread of it (this process), in ms.
static double processCpuMs() {
    struct rusage u;
    getrusage(RUSAGE_SELF, &u);
    return (u.ru_utime.tv_sec + u.ru_stime.tv_sec) * 1000.0 + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) / 1000.0;
}

void offlineDeviceHistoryWaits() {
    section("history of a device offline waits for it, without reading it again every pass, and goes once it is back");
    const uint16_t port = killrig::freePort();
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = port;
    c.shards = 2;
    if (!ok(broker.start(c), "a broker up")) return;
    Fleet fleet(port);
    Client& watcher = fleet.make("off-watcher");
    watcher.subscribe("spBv1.0/planto/#", MQ_QOS_1);
    Client& host = fleet.make("scadao-host");
    ok(fleet.connected(watcher) && fleet.connected(host) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    AppSparkplugEdgeNodeSpec spec;
    spec.id = "gwo";
    spec.connection = "upo";
    spec.group = "planto";
    spec.node = "gw-o";
    spec.primaryHostId = "scadao";             // offline: not born until its STATE says so
    spec.devices = {"plc"};
    AppSparkplugMetricDeclaration m;
    m.device = "plc";
    m.name = "m0";
    m.datatype = 10;
    spec.metrics.push_back(m);
    auto historical = [&] {
        size_t n = 0;
        for (const check::Got& g : watcher.got) {
            if (g.topic != "spBv1.0/planto/DDATA/gw-o/plc") continue;
            modbee::sparkplug::v1::Payload p;
            if (!p.ParseFromString(g.payload)) continue;
            for (const auto& one : p.metrics()) n += one.is_historical() ? 1 : 0;
        }
        return n;
    };
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, std::string());
        std::string error;
        AppConnectionSpec link;
        link.id = "upo";
        link.servers.push_back(AppEndpoint{"127.0.0.1", port});
        link.clientId = "gw-o-link";
        link.keepaliveSeconds = 5;
        ok(connections.start(error) && connections.put(link, nullptr, error) &&
               connections.putEdgeNode(spec, nullptr, error),
           "a node with one device, not born");
        std::vector<std::string> unknown, refused;
        for (int i = 0; i < 2000; i++) {
            std::vector<AppSparkplugSet> sets(1);
            sets[0].name = "m0";
            sets[0].value = mq_spDouble(i);
            uint32_t sent = 0, kept = 0;
            connections.setValues("gwo", "plc", sets, sent, kept, unknown, refused, error);
        }
        ok(connections.deviceState("gwo", "plc", false, error), "  2,000 values kept, then its PLC gone: offline");
        host.publish("spBv1.0/STATE/scadao", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
        AppSparkplugEdgeNodeInfo info;
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwo", info);
               return info.born;
           }, 10000),
           "its host online: the node born");
        fleet.until([] { return false; }, 500);
        // Two seconds born with its history waiting on the device: no work.
        // (Read again every pass, it took a fifth of a core here.)
        const double cpu0 = processCpuMs();
        fleet.until([] { return false; }, 2000);
        const double cpu = processCpuMs() - cpu0;
        connections.getEdgeNode("gwo", info);
        ok(info.history == 2000 && historical() == 0, "  its 2,000 wait for the device (" +
               std::to_string(info.history) + " kept, " + std::to_string(historical()) + " sent)");
        ok(connections.deviceState("gwo", "plc", true, error), "  the PLC back: online");
        ok(fleet.until([&] { return historical() >= 2000; }, 10000) && historical() == 2000,
           "  all 2,000 sent as history (" + std::to_string(historical()) + ")");
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwo", info);
               return info.history == 0;
           }, 10000) && info.historyLost == 0,
           "  none kept now, none lost");
        // The same two seconds with nothing waiting: what this process costs
        // idle, broker and clients included. Waiting on a device costs no
        // more than that (read again every pass, it cost about twice as much).
        fleet.until([] { return false; }, 500);
        const double idle0 = processCpuMs();
        fleet.until([] { return false; }, 2000);
        const double idle = processCpuMs() - idle0;
#if defined(MODBEE_TEST_ASAN)
        const int allowed = 200;               // the sanitizer's own cost swings more than the 50
#else
        const int allowed = 50;
#endif
        ok(cpu < idle + allowed, "  waiting on the device cost " + std::to_string((int)cpu) + " ms of CPU in 2 s, idle " +
                                std::to_string((int)idle) + " ms (within " + std::to_string(allowed) + " of it)");
        connections.stop();
    }
    host.publish("spBv1.0/STATE/scadao", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 100);
    broker.stop();
}

// EACH DEVICE'S HISTORY IN ITS OWN ORDER. What a node kept for its devices
// while it was not born, the same seconds of each interleaved; one device's
// PLC dead (offline). The others' history goes, each in its order, while the
// dead one's waits - it held back every device kept after it, for as long as
// the PLC stayed dead.
namespace perdevice {
// Each device's values as they arrived (the node's own under ""), historical or live.
struct Arrived {
    std::map<std::string, std::vector<double>> historical, live;
};
Arrived arrived(const std::vector<check::Got>& got, const std::string& prefix) {
    Arrived a;
    for (const check::Got& g : got) {
        std::string device;
        if (g.topic == prefix + "NDATA/gw-p") {
            device = "";
        } else if (g.topic.compare(0, (prefix + "DDATA/gw-p/").size(), prefix + "DDATA/gw-p/") == 0) {
            device = g.topic.substr((prefix + "DDATA/gw-p/").size());
        } else {
            continue;
        }
        modbee::sparkplug::v1::Payload p;
        if (!p.ParseFromString(g.payload)) continue;
        for (const auto& m : p.metrics()) (m.is_historical() ? a.historical : a.live)[device].push_back(m.double_value());
    }
    return a;
}
// Every one of `want` there, and in its order: a value again is allowed (a
// rebirth, a link lost), one out of its order or missing is not.
bool inOrder(const std::vector<double>& got, const std::vector<double>& want) {
    size_t next = 0;
    std::set<double> seen;
    for (double v : got) {
        if (seen.count(v)) continue;
        if (next >= want.size() || v != want[next]) return false;
        seen.insert(v);
        next++;
    }
    return next == want.size();
}
AppSparkplugEdgeNodeSpec nodeSpec(uint32_t historyRate) {
    AppSparkplugEdgeNodeSpec spec;
    spec.id = "gwp";
    spec.connection = "upp";
    spec.group = "plantp";
    spec.node = "gw-p";
    spec.primaryHostId = "scadap";             // offline: not born until its STATE says so
    spec.historyRate = historyRate;
    spec.devices = {"a", "b", "c"};
    for (const char* d : {"", "a", "b", "c"}) {
        AppSparkplugMetricDeclaration m;
        m.device = d;
        m.name = "m0";
        m.datatype = 10;
        spec.metrics.push_back(m);
    }
    return spec;
}
// The value of a device's i-th: told apart by device, rising with i.
double valueOf(const std::string& device, int i) {
    return (device.empty() ? 0.0 : (double)(device[0] - 'a' + 1) * 100000.0) + (double)i;
}
// `n` values of the node and each device, a second of each in turn.
bool keepInterleaved(AppConnections& connections, int n) {
    bool all = true;
    for (int i = 0; i < n; i++) {
        for (const char* d : {"a", "", "b", "c"}) {
            std::vector<AppSparkplugSet> sets(1);
            sets[0].name = "m0";
            sets[0].value = mq_spDouble(valueOf(d, i));
            sets[0].timestamp = 1793000000000ull + (uint64_t)i * 1000;
            uint32_t sent = 0, kept = 0;
            std::vector<std::string> unknown, refused;
            std::string error;
            connections.setValues("gwp", d, sets, sent, kept, unknown, refused, error);
            all = all && kept == 1;
        }
    }
    return all;
}
std::vector<double> expected(const std::string& device, int n) {
    std::vector<double> v;
    for (int i = 0; i < n; i++) v.push_back(valueOf(device, i));
    return v;
}
} // namespace perdevice

void perDeviceHistoryOrder() {
    section("each device's history in its own order: one device offline holds back none of the others'");
    using namespace perdevice;
    const uint16_t port = killrig::freePort();
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = port;
    c.shards = 2;
    if (!ok(broker.start(c), "a broker up")) return;
    Fleet fleet(port);
    Client& watcher = fleet.make("perdev-watcher");
    watcher.subscribe("spBv1.0/plantp/#", MQ_QOS_1);
    Client& host = fleet.make("scadap-host");
    ok(fleet.connected(watcher) && fleet.connected(host) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    const std::string prefix = "spBv1.0/plantp/";
    const int n = 150;
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, std::string());
        std::string error;
        AppConnectionSpec link;
        link.id = "upp";
        link.servers.push_back(AppEndpoint{"127.0.0.1", port});
        link.clientId = "gw-p-link";
        link.keepaliveSeconds = 5;
        // history_rate 100: long enough on its way to take a device offline part way.
        ok(connections.start(error) && connections.put(link, nullptr, error) &&
               connections.putEdgeNode(nodeSpec(100), nullptr, error),
           "a node with three devices, not born");
        ok(keepInterleaved(connections, n), "  150 values of the node and of each device kept, interleaved in time");
        ok(connections.deviceState("gwp", "c", false, error), "  device c's PLC gone: offline");
        host.publish("spBv1.0/STATE/scadap", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
        AppSparkplugEdgeNodeInfo info;
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwp", info);
               return info.born;
           }, 10000),
           "its host online: the node born");

        // A DEVICE OFFLINE PART WAY: b, once some of its history went.
        const bool someOfB = fleet.until([&] { return arrived(watcher.got, prefix).historical["b"].size() >= 20; }, 10000);
        ok(someOfB, "  b's history going (" + std::to_string(arrived(watcher.got, prefix).historical["b"].size()) +
                        " of it), c's waiting");
        ok(connections.deviceState("gwp", "b", false, error), "  then b offline too");
        fleet.until([] { return false; }, 300);
        const size_t bOff = arrived(watcher.got, prefix).historical["b"].size();
        const size_t aThen = arrived(watcher.got, prefix).historical["a"].size();
        fleet.until([] { return false; }, 1000);
        Arrived now = arrived(watcher.got, prefix);
        ok(now.historical["b"].size() == bOff && now.historical["a"].size() > aThen,
           "  b's waits where it was, a's goes on (b " + std::to_string(bOff) + " then " +
               std::to_string(now.historical["b"].size()) + "; a " + std::to_string(aThen) + " then " +
               std::to_string(now.historical["a"].size()) + ")");
        ok(connections.deviceState("gwp", "b", true, error), "  b back online");

        ok(fleet.until([&] {
               Arrived a = arrived(watcher.got, prefix);
               return a.historical["a"].size() >= (size_t)n && a.historical["b"].size() >= (size_t)n &&
                      a.historical[""].size() >= (size_t)n;
           }, 20000),
           "  the node's, a's and b's history all sent while c is offline");
        now = arrived(watcher.got, prefix);
        ok(inOrder(now.historical["a"], expected("a", n)) && inOrder(now.historical["b"], expected("b", n)) &&
               inOrder(now.historical[""], expected("", n)),
           "  each in its own order, none missing");
        ok(now.historical["c"].empty(), "  none of c's: it waits for its device (" +
                                            std::to_string(now.historical["c"].size()) + " sent)");
        const bool proven = fleet.until([&] {
            info = AppSparkplugEdgeNodeInfo();
            connections.getEdgeNode("gwp", info);
            return info.history == (uint64_t)n;
        }, 5000);
        ok(proven, "  c's 150 kept, the rest proven (" + std::to_string(info.history) + " kept)");

        // A live value of a device online while c's history waits: at once.
        std::vector<AppSparkplugSet> sets(1);
        sets[0].name = "m0";
        sets[0].value = mq_spDouble(777.0);
        uint32_t sent = 0, kept = 0;
        std::vector<std::string> unknown, refused;
        const bool set = connections.setValues("gwp", "a", sets, sent, kept, unknown, refused, error);
        const bool live = fleet.until([&] {
            const Arrived got = arrived(watcher.got, prefix);
            auto a = got.live.find("a");
            return a != got.live.end() && std::find(a->second.begin(), a->second.end(), 777.0) != a->second.end();
        }, 2000);
        ok(set && sent == 1 && kept == 0 && live, "  a live value of a meanwhile: sent at once, not historical (sent " +
                                                     std::to_string(sent) + ", kept " + std::to_string(kept) + error + ")");

        // Only c's history left: no work, as much CPU as idle (measured below).
        fleet.until([] { return false; }, 500);
        const double cpu0 = processCpuMs();
        fleet.until([] { return false; }, 2000);
        const double cpu = processCpuMs() - cpu0;

        ok(connections.deviceState("gwp", "c", true, error), "  c's PLC back: online");
        const bool cSent = fleet.until([&] { return arrived(watcher.got, prefix).historical["c"].size() >= (size_t)n; }, 20000);
        ok(cSent && inOrder(arrived(watcher.got, prefix).historical["c"], expected("c", n)),
           "  c's 150 sent as history, in its order (" +
               std::to_string(arrived(watcher.got, prefix).historical["c"].size()) + ")");
        const bool empty = fleet.until([&] {
            info = AppSparkplugEdgeNodeInfo();
            connections.getEdgeNode("gwp", info);
            return info.history == 0;
        }, 10000);
        ok(empty && info.historyLost == 0, "  none kept now, none lost (history " + std::to_string(info.history) +
                                              ", lost " + std::to_string(info.historyLost) + ")");
        fleet.until([] { return false; }, 500);
        const double idle0 = processCpuMs();
        fleet.until([] { return false; }, 2000);
        const double idle = processCpuMs() - idle0;
        ok(cpu < idle + 50, "  c's history waiting cost " + std::to_string((int)cpu) + " ms of CPU in 2 s, idle " +
                                std::to_string((int)idle) + " ms (within 50 of it)");

        // THE STORE FULL WHILE A DEVICE WAITS: its oldest are the oldest, let
        // go and counted; the rest goes once it is back, in its order.
        AppConnections::EdgeTuning tuning;
        tuning.hasHistoryMax = true;
        tuning.historyMax = 50;
        ok(connections.tuneEdgeNode("gwp", tuning, nullptr, error) && connections.deviceState("gwp", "c", false, error),
           "  history_max 50, and c offline again");
        uint32_t keptNow = 0;
        for (int i = 0; i < 80; i++) {
            sets[0].value = mq_spDouble(valueOf("c", 1000 + i));
            sets[0].timestamp = 0;
            connections.setValues("gwp", "c", sets, sent, kept, unknown, refused, error);
            keptNow += kept;
        }
        connections.getEdgeNode("gwp", info);
        ok(keptNow == 80 && info.history == 50 && info.historyLost == 30 && info.historyDropping,
           "  80 of c's kept while it is offline: the oldest 30 let go, counted lost (kept " + std::to_string(keptNow) +
               ", history " + std::to_string(info.history) + ", lost " + std::to_string(info.historyLost) + ")");
        const size_t cBefore = arrived(watcher.got, prefix).historical["c"].size();
        ok(connections.deviceState("gwp", "c", true, error), "  c back online");
        std::vector<double> last50;
        for (int i = 30; i < 80; i++) last50.push_back(valueOf("c", 1000 + i));
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwp", info);
               return info.history == 0 && arrived(watcher.got, prefix).historical["c"].size() >= cBefore + 50;
           }, 10000),
           "  its other 50 sent, none kept now");
        const std::vector<double> ofC = arrived(watcher.got, prefix).historical["c"];
        ok(inOrder(std::vector<double>(ofC.begin() + (long)cBefore, ofC.end()), last50) && info.historyLost == 30,
           "  in its order, and lost still 30 (" + std::to_string(info.historyLost) + ")");
        connections.stop();
    }
    host.publish("spBv1.0/STATE/scadap", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 100);
    broker.stop();
}

// THROUGH A KILL: the other devices' history sent and proven while one
// device's waited, then the server killed - and started again, what the
// offline device kept is all there, and goes once it is back.
void perDeviceHistoryThroughKill() {
    section("a device offline when the server is killed: the history it kept waits through the restart, none lost");
    using namespace perdevice;
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-perdev-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const uint16_t port = killrig::freePort();
    const int n = 100;
    const std::string prefix = "spBv1.0/plantp/";
    int ready[2];
    if (::pipe(ready) != 0) return;
    const pid_t child = ::fork();
    if (child == 0) {
        // The first life: born, c offline, the rest of its history sent and proven.
        ::close(ready[0]);
        ShardedBroker broker;
        ShardedBrokerConfig c;
        c.address = "127.0.0.1";
        c.port = port;
        c.shards = 1;
        if (!broker.start(c)) ::_exit(2);
        Fleet fleet(port);
        Client& host = fleet.make("scadap-host");
        if (!fleet.connected(host)) ::_exit(3);
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        connections.journalAfterMs(0);     // on the disk at once, as after write-after-ms
        std::string error;
        AppConnectionSpec link;
        link.id = "upp";
        link.servers.push_back(AppEndpoint{"127.0.0.1", port});
        link.clientId = "gw-p-link";
        link.keepaliveSeconds = 5;
        if (!connections.start(error) || !connections.put(link, nullptr, error) ||
            !connections.putEdgeNode(nodeSpec(0), nullptr, error)) {
            ::_exit(4);
        }
        if (!keepInterleaved(connections, n)) ::_exit(5);
        if (!connections.deviceState("gwp", "c", false, error)) ::_exit(6);
        host.publish("spBv1.0/STATE/scadap", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
        AppSparkplugEdgeNodeInfo info;
        const bool proven = fleet.until([&] {
            info = AppSparkplugEdgeNodeInfo();
            connections.getEdgeNode("gwp", info);
            return info.born && info.history == (uint64_t)n;
        }, 20000);
        fleet.until([] { return false; }, 200);
        connections.getEdgeNode("gwp", info);
        const char yes = proven && info.history == (uint64_t)n && info.historyLost == 0 ? 1 : 0;
        if (::write(ready[1], &yes, 1) != 1) ::_exit(7);
        for (;;) std::this_thread::sleep_for(std::chrono::seconds(1));    // killed here
    }
    ::close(ready[1]);
    char yes = 0;
    const bool told = ::read(ready[0], &yes, 1) == 1;
    ::close(ready[0]);
    ::kill(child, SIGKILL);
    ::waitpid(child, nullptr, 0);
    if (!ok(told && yes == 1, "the first life: born, c offline, the others' history proven, c's 100 kept; then SIGKILL"))
        return;

    // The second life: the device still offline as far as the application
    // knows - it says so again once the node runs - then back.
    ShardedBroker broker;
    ShardedBrokerConfig c;
    c.address = "127.0.0.1";
    c.port = port;
    c.shards = 2;
    if (!ok(broker.start(c), "its link's broker up again")) return;
    Fleet fleet(port);
    Client& watcher = fleet.make("perdev-kill-watcher");
    watcher.subscribe("spBv1.0/plantp/#", MQ_QOS_1);
    Client& host = fleet.make("scadap-host2");
    ok(fleet.connected(watcher) && fleet.connected(host) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    {
        AppHub hub{AppHubConfig()};
        AppConnections connections(hub, dir.string());
        std::string error;
        ok(connections.start(error), "started again on the same directory");
        AppSparkplugEdgeNodeInfo info;
        connections.getEdgeNode("gwp", info);
        ok(info.history == (uint64_t)n, "  c's 100 kept still (" + std::to_string(info.history) + ")");
        ok(connections.putEdgeNode(nodeSpec(0), nullptr, error) && connections.deviceState("gwp", "c", false, error),
           "  the application's PutEdgeNode, and c offline again, before its host is online");
        host.publish("spBv1.0/STATE/scadap", "{\"online\":true,\"timestamp\":1793000000000}", MQ_QOS_1, true);
        ok(fleet.until([&] {
               info = AppSparkplugEdgeNodeInfo();
               connections.getEdgeNode("gwp", info);
               return info.born;
           }, 10000),
           "  born");
        fleet.until([] { return false; }, 1000);
        connections.getEdgeNode("gwp", info);
        ok(info.history == (uint64_t)n && arrived(watcher.got, prefix).historical["c"].empty(),
           "  c's history waits for it (" + std::to_string(info.history) + " kept)");
        ok(connections.deviceState("gwp", "c", true, error), "  c back online");
        const bool cSent = fleet.until([&] { return arrived(watcher.got, prefix).historical["c"].size() >= (size_t)n; }, 10000);
        ok(cSent && inOrder(arrived(watcher.got, prefix).historical["c"], expected("c", n)),
           "  all of c's 100 arrive is_historical, in order (" +
               std::to_string(arrived(watcher.got, prefix).historical["c"].size()) + ")");
        const bool empty = fleet.until([&] {
            info = AppSparkplugEdgeNodeInfo();
            connections.getEdgeNode("gwp", info);
            return info.history == 0;
        }, 10000);
        ok(empty && info.historyLost == 0, "  none kept now, none lost (lost " + std::to_string(info.historyLost) + ")");
        connections.stop();
    }
    host.publish("spBv1.0/STATE/scadap", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 100);
    broker.stop();
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}
#endif


namespace {

// ===========================================================================
// AN EDGE NODE'S VALUES, EACH WITH ITS OWN TIME
// ===========================================================================

// What the tests below share: calls as an application makes them, and what a
// watcher on the group saw.
struct EdgeCalls {
    std::unique_ptr<v1::Connections::Stub> connections;
    std::unique_ptr<v1::Sparkplug::Stub> sparkplug;

    explicit EdgeCalls(Server& server)
        : connections(v1::Connections::NewStub(server.channel())), sparkplug(v1::Sparkplug::NewStub(server.channel())) {}

    // `port`: another broker's (0: this server itself).
    bool connection(const std::string& id, uint16_t port = 0) {
        grpc::ClientContext c;
        authorize(c);
        v1::ConnectionSpec spec;
        spec.set_id(id);
        spec.set_client_id(id + "-client");
        if (port == 0) {
            spec.set_this_server(true);
        } else {
            v1::Endpoint* at = spec.add_servers();
            at->set_host("127.0.0.1");
            at->set_port(port);
        }
        v1::ConnectionInfo info;
        return connections->Put(&c, spec, &info).ok();
    }
    // What is born before a host is online, it does not hear.
    bool hostOnline(const std::string& id, Fleet& fleet) {
        return fleet.until([&] {
            grpc::ClientContext c;
            authorize(c);
            v1::SparkplugHostRef ref;
            ref.set_id(id);
            v1::SparkplugHostInfo info;
            return sparkplug->GetHost(&c, ref, &info).ok() && info.online();
        });
    }
    bool host(const std::string& id, const std::string& connection, const std::string& hostId, const std::string& group,
              Fleet& fleet) {
        {
            grpc::ClientContext c;
            authorize(c);
            v1::SparkplugHostSpec host;
            host.set_id(id);
            host.set_connection(connection);
            host.set_host_id(hostId);
            host.add_groups(group);
            v1::SparkplugHostInfo info;
            if (!sparkplug->PutHost(&c, host, &info).ok()) return false;
        }
        return hostOnline(id, fleet);
    }
    bool put(const v1::SparkplugEdgeNodeSpec& spec) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeInfo info;
        return sparkplug->PutEdgeNode(&c, spec, &info).ok();
    }
    v1::SparkplugEdgeNodeInfo info(const std::string& id) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id(id);
        v1::SparkplugEdgeNodeInfo out;
        sparkplug->GetEdgeNode(&c, ref, &out);
        return out;
    }
    bool device(const std::string& id, const std::string& device, bool online) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDeviceStateRequest request;
        request.set_edge_node(id);
        request.set_device(device);
        request.set_online(online);
        v1::Empty none;
        return sparkplug->SetDeviceState(&c, request, &none).ok();
    }
    bool rebirth(const std::string& id) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id(id);
        v1::Empty none;
        return sparkplug->RebirthEdgeNode(&c, ref, &none).ok();
    }
    v1::SparkplugNode node(const std::string& host, const std::string& group) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugNodesRequest request;
        request.set_host(host);
        request.set_group(group);
        v1::SparkplugNodesReply reply;
        sparkplug->ListNodes(&c, request, &reply);
        return reply.nodes_size() == 1 ? reply.nodes(0) : v1::SparkplugNode();
    }
    v1::SparkplugMessage decode(const check::Got& g) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDecodeRequest request;
        request.set_topic(g.topic);
        request.set_payload(g.payload);
        v1::SparkplugMessage out;
        sparkplug->Decode(&c, request, &out);
        return out;
    }
    v1::SparkplugValuesReply set(const std::string& id, const std::string& device,
                                 const std::vector<v1::SparkplugMetric>& metrics) {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugValuesRequest request;
        request.set_edge_node(id);
        request.set_device(device);
        for (const v1::SparkplugMetric& m : metrics) *request.add_metrics() = m;
        v1::SparkplugValuesReply reply;
        sparkplug->SetValues(&c, request, &reply);
        return reply;
    }
    static v1::SparkplugMetric value(const std::string& name, double v, uint64_t at, bool transient = false) {
        v1::SparkplugMetric m;
        m.set_name(name);
        m.set_timestamp(at);
        m.set_is_transient(transient);
        m.mutable_value()->set_double_value(v);
        return m;
    }
    static v1::SparkplugMetricDeclaration declared(const std::string& name, const std::string& device = "",
                                                   const std::string& units = "") {
        v1::SparkplugMetricDeclaration m;
        m.set_name(name);
        m.set_device(device);
        m.set_datatype(v1::DATATYPE_DOUBLE);
        m.set_units(units);
        return m;
    }
};

uint64_t nowMs() {
    return (uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

// The messages on one topic, decoded, oldest first.
std::vector<v1::SparkplugMessage> messagesOn(EdgeCalls& calls, const Client& watcher, const std::string& topic) {
    std::vector<v1::SparkplugMessage> out;
    for (const check::Got& g : watcher.got) {
        if (g.topic == topic) out.push_back(calls.decode(g));
    }
    return out;
}

size_t countOn(const Client& watcher, const std::string& topic) {
    return (size_t)std::count_if(watcher.got.begin(), watcher.got.end(),
                                 [&](const check::Got& g) { return g.topic == topic; });
}

v1::SparkplugMetric metricOf(const v1::SparkplugMessage& m, const std::string& name) {
    for (const v1::SparkplugMetric& one : m.payload().metrics()) {
        if (one.name() == name) return one;
    }
    return v1::SparkplugMetric();
}

int qualityIn(const v1::SparkplugMetric& m) {
    for (const v1::SparkplugProperty& p : m.properties()) {
        if (p.key() == "Quality") return (int)p.value().int_value();
    }
    return -1;
}

// A BIRTH SAYS WHEN EACH VALUE WAS READ, not when it was sent. Stamped with
// the birth's own time, the value before the last came out later than the
// last - read while its device was offline, given after the DBIRTH - and a
// host that keeps the newest by its timestamp kept the old one for good.
void birthsCarryValueTimes(Server& server) {
    section("an edge node's births: every value with its own timestamp, the payload alone with the birth's");
    EdgeCalls calls(server);
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("birth-times-watcher");
    watcher.subscribe("spBv1.0/plantb/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.until([&] { return watcher.subscribed >= 1; }), "a watcher on the group");
    const std::string nbirth = "spBv1.0/plantb/NBIRTH/gw-b", dbirth = "spBv1.0/plantb/DBIRTH/gw-b/d",
                      ddata = "spBv1.0/plantb/DDATA/gw-b/d";
    v1::SparkplugEdgeNodeSpec spec;
    spec.set_id("gwb");
    spec.set_connection("upb");
    spec.set_group("plantb");
    spec.set_node("gw-b");
    spec.add_devices("d");
    *spec.add_metrics() = EdgeCalls::declared("Uptime");
    for (const char* name : {"speed", "never", "gone", "bad"}) *spec.add_metrics() = EdgeCalls::declared(name, "d");
    ok(calls.connection("upb") && calls.put(spec), "a node with a device of four metrics");
    ok(fleet.until([&] { return countOn(watcher, dbirth) == 1; }), "  born");
    if (countOn(watcher, dbirth) != 1) return;

    // Read some time ago, each at its own moment.
    const uint64_t t = nowMs() - 60000;
    calls.set("gwb", "", {EdgeCalls::value("Uptime", 7, t)});
    v1::SparkplugMetric gone = EdgeCalls::value("gone", 0, t + 2);
    gone.clear_value();
    gone.set_is_null(true);
    v1::SparkplugMetric bad = EdgeCalls::value("bad", 9, t + 3);
    v1::SparkplugProperty* q = bad.add_properties();
    q->set_key("Quality");
    q->set_type(v1::DATATYPE_INT32);
    q->mutable_value()->set_int_value(0);
    calls.set("gwb", "d", {EdgeCalls::value("speed", 20, t + 1), gone, bad});
    calls.device("gwb", "d", false);
    fleet.until([] { return false; }, 50);
    const uint64_t read = nowMs();                       // a new value read while it is offline...
    fleet.until([] { return false; }, 50);
    calls.device("gwb", "d", true);
    calls.set("gwb", "d", {EdgeCalls::value("speed", 1, read), EdgeCalls::value("never", 2, read)});   // ...given after its DBIRTH
    fleet.until([&] { return countOn(watcher, dbirth) == 2 && countOn(watcher, ddata) == 2; });
    std::vector<v1::SparkplugMessage> births = messagesOn(calls, watcher, dbirth);
    if (!ok(births.size() == 2, "a device offline and online again: its DBIRTH")) return;
    const v1::SparkplugMessage& second = births[1];
    ok(second.payload().timestamp() > read, "  the payload's timestamp is the birth's");
    const v1::SparkplugMetric speed = metricOf(second, "speed");
    ok(speed.value().double_value() == 20 && speed.timestamp() == t + 1,
       "  a value: the timestamp it was given with");
    ok(speed.timestamp() < read, "  so the one read before the birth and given after it is the newer");
    ok(metricOf(second, "gone").is_null() && metricOf(second, "gone").timestamp() == t + 2,
       "  a null given: when it was given");
    ok(metricOf(second, "bad").value().double_value() == 9 && qualityIn(metricOf(second, "bad")) == 0 &&
           metricOf(second, "bad").timestamp() == t + 3,
       "  a value whose quality is Bad: the timestamp it was given with");
    const v1::SparkplugMetric never = metricOf(second, "never");
    ok(never.is_null() && never.timestamp() > t && never.timestamp() < read,
       "  one never given: null, since it was declared - older than any value read of it");
    const std::vector<v1::SparkplugMessage> data = messagesOn(calls, watcher, ddata);
    ok(data.size() == 2 && data[1].payload().metrics_size() == 2 && data[1].payload().metrics(0).timestamp() == read,
       "  and the DDATA after it with the value's own, as before");

    // Not news, so not sent: read again all the same, and the birth says so.
    calls.set("gwb", "", {EdgeCalls::value("Uptime", 7, t + 100)});
    ok(calls.rebirth("gwb") && fleet.until([&] { return countOn(watcher, dbirth) == 3; }), "born again as a whole");
    const std::vector<v1::SparkplugMessage> nbirths = messagesOn(calls, watcher, nbirth);
    births = messagesOn(calls, watcher, dbirth);
    if (nbirths.size() != 2 || births.size() != 3) return;
    ok(metricOf(nbirths[1], "Uptime").value().double_value() == 7 && metricOf(nbirths[1], "Uptime").timestamp() == t + 100,
       "  the node's own metric: when the same value was last read");
    ok(metricOf(nbirths[1], "bdSeq").timestamp() == nbirths[1].payload().timestamp() &&
           metricOf(nbirths[1], "Node Control/Rebirth").timestamp() == nbirths[1].payload().timestamp(),
       "  bdSeq and Node Control/Rebirth, the birth's own: the birth's");
    ok(metricOf(births[2], "speed").value().double_value() == 1 && metricOf(births[2], "speed").timestamp() == read,
       "  and the device's value with its own, unchanged by another birth");
}

// A VALUE ONLY EVER SENT LIVE IS A VALUE GIVEN: it was not marked so - the
// library had taken it as the metric's current value first, "unchanged" when
// the server looked - and a declaration changed births the metric null.
void redeclaredValuesCarryOver(Server& server) {
    section("an edge node declared again: a value only ever sent live is in the births");
    EdgeCalls calls(server);
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("redeclared-watcher");
    watcher.subscribe("spBv1.0/plantr/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.until([&] { return watcher.subscribed >= 1; }), "a watcher on the group");
    const std::string nbirth = "spBv1.0/plantr/NBIRTH/gw-r", dbirth = "spBv1.0/plantr/DBIRTH/gw-r/d";
    auto spec = [](const char* deviceUnits, const char* nodeUnits) {
        v1::SparkplugEdgeNodeSpec s;
        s.set_id("gwr");
        s.set_connection("upr");
        s.set_group("plantr");
        s.set_node("gw-r");
        s.add_devices("d");
        *s.add_metrics() = EdgeCalls::declared("Uptime", "", nodeUnits);
        *s.add_metrics() = EdgeCalls::declared("speed", "d", deviceUnits);
        return s;
    };
    ok(calls.connection("upr") && calls.put(spec("a", "s")) &&
           fleet.until([&] { return countOn(watcher, dbirth) == 1; }), "a node and its device, born");
    const uint64_t t = nowMs() - 5000;
    calls.set("gwr", "d", {EdgeCalls::value("speed", 20, t)});
    calls.set("gwr", "", {EdgeCalls::value("Uptime", 3, t + 1)});
    auto newest = [&](const std::string& topic, const char* name) {
        const std::vector<v1::SparkplugMessage> all = messagesOn(calls, watcher, topic);
        return all.empty() ? v1::SparkplugMetric() : metricOf(all.back(), name);
    };
    ok(calls.put(spec("b", "s")) && fleet.until([&] { return countOn(watcher, dbirth) == 2; }),
       "PutEdgeNode with the device's metric changed: its DBIRTH");
    v1::SparkplugMetric speed = newest(dbirth, "speed");
    ok(!speed.is_null() && speed.value().double_value() == 20 && speed.timestamp() == t,
       "  with the value sent live before it, at its own time");
    ok(calls.put(spec("b", "ms")) && fleet.until([&] { return countOn(watcher, dbirth) == 3; }),
       "PutEdgeNode with the node's own metric changed: a rebirth");
    ok(newest(nbirth, "Uptime").value().double_value() == 3 && newest(nbirth, "Uptime").timestamp() == t + 1 &&
           newest(dbirth, "speed").value().double_value() == 20,
       "  the node's value and the device's in it");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugDeviceSpec device;
        device.set_edge_node("gwr");
        device.set_device("d");
        *device.add_metrics() = EdgeCalls::declared("speed", "", "c");
        v1::SparkplugDeviceInfo info;
        ok(calls.sparkplug->PutDevice(&c, device, &info).ok() &&
               fleet.until([&] { return countOn(watcher, dbirth) == 4; }) &&
               newest(dbirth, "speed").value().double_value() == 20,
           "PutDevice, the same");
    }
}

// A DEVICE IS BORN BY ITS DBIRTH, not by its metrics: one with none was in
// neither list of ListNodes, though it was born and could die.
void devicesWithoutMetrics(Server& server) {
    section("ListNodes: a device born with no metrics is one of its node's, online until its DDEATH");
    EdgeCalls calls(server);
    Fleet fleet(server.broker.port());
    ok(calls.connection("hostq") && calls.connection("upq") && calls.host("hq", "hostq", "readerq", "plantq", fleet),
       "a host in the server, following the group");
    v1::SparkplugEdgeNodeSpec spec;
    spec.set_id("gwq");
    spec.set_connection("upq");
    spec.set_group("plantq");
    spec.set_node("gw-q");
    spec.add_devices("Pump");
    spec.add_devices("Valve");
    *spec.add_metrics() = EdgeCalls::declared("speed", "Pump");
    ok(calls.put(spec), "a node of two devices, one with a metric");
    auto lists = [&](std::set<std::string> devices, std::set<std::string> online) {
        return fleet.until([&] {
            const v1::SparkplugNode n = calls.node("hq", "plantq");
            return n.devices_size() == (int)devices.size() && n.devices_online_size() == (int)online.size() &&
                   std::set<std::string>(n.devices().begin(), n.devices().end()) == devices &&
                   std::set<std::string>(n.devices_online().begin(), n.devices_online().end()) == online;
        });
    };
    ok(lists({"Pump", "Valve"}, {"Pump", "Valve"}), "both listed, both online");
    calls.device("gwq", "Valve", false);
    ok(lists({"Pump", "Valve"}, {"Pump"}), "its DDEATH: listed, not online");
    calls.rebirth("gwq");
    fleet.until([&] { return calls.node("hq", "plantq").online(); });
    ok(lists({"Pump"}, {"Pump"}), "the node born again without it: an NBIRTH starts the list afresh");
    calls.device("gwq", "Valve", true);
    calls.device("gwq", "Pump", false);
    ok(lists({"Pump", "Valve"}, {"Valve"}), "its DBIRTH again, the other's DDEATH");
    {
        grpc::ClientContext c;
        authorize(c);
        v1::SparkplugEdgeNodeRef ref;
        ref.set_id("gwq");
        v1::Empty none;
        calls.sparkplug->DeleteEdgeNode(&c, ref, &none);
    }
    ok(lists({"Pump", "Valve"}, {}), "the node's NDEATH: both listed, none online");
}

// TRANSIENT: of interest now, and never to be stored. The flag was dropped -
// the DDATA said false - and the value kept as history like any other.
void transientValues(Server& server) {
    section("is_transient: in the DDATA and the birth while it is the value; never kept, the next value ordinary");
    EdgeCalls calls(server);
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("transient-watcher");
    Client& host = fleet.make("transient-host");
    watcher.subscribe("spBv1.0/plantx/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.connected(host) && fleet.until([&] { return watcher.subscribed >= 1; }),
       "a watcher on the group");
    const std::string dbirth = "spBv1.0/plantx/DBIRTH/gw-x/d", ddata = "spBv1.0/plantx/DDATA/gw-x/d";
    v1::SparkplugEdgeNodeSpec spec;
    spec.set_id("gwx");
    spec.set_connection("upx");
    spec.set_group("plantx");
    spec.set_node("gw-x");
    spec.set_primary_host_id("phx");
    spec.add_devices("d");
    *spec.add_metrics() = EdgeCalls::declared("speed", "d");
    v1::SparkplugMetricDeclaration level = EdgeCalls::declared("level", "d");
    level.set_deadband(5);
    *spec.add_metrics() = level;
    ok(calls.connection("upx") && calls.put(spec), "a node waiting for its primary host");
    const uint64_t t = nowMs() - 60000;
    v1::SparkplugValuesReply reply = calls.set("gwx", "d", {EdgeCalls::value("speed", 1, t)});
    ok(reply.kept() == 1, "not born: an ordinary value is kept");
    reply = calls.set("gwx", "d", {EdgeCalls::value("speed", 2, t + 1, true)});
    ok(reply.kept() == 0 && reply.sent() == 0 && reply.refused_size() == 0 && calls.info("gwx").history() == 1,
       "  a transient one is not, nor refused");
    host.publish("spBv1.0/STATE/phx", "{\"online\":true,\"timestamp\":" + std::to_string(nowMs()) + "}", MQ_QOS_1, true);
    ok(fleet.until([&] { return countOn(watcher, dbirth) == 1 && calls.info("gwx").history() == 0; }),
       "its host online: born, what it kept gone");
    fleet.until([&] { return countOn(watcher, ddata) >= 1; });
    fleet.until([] { return false; }, 200);
    std::vector<v1::SparkplugMessage> data = messagesOn(calls, watcher, ddata);
    v1::SparkplugMessage birth = messagesOn(calls, watcher, dbirth)[0];
    ok(metricOf(birth, "speed").value().double_value() == 2 && metricOf(birth, "speed").is_transient() &&
           metricOf(birth, "speed").timestamp() == t + 1 && !metricOf(birth, "level").is_transient(),
       "  the birth carries it as the current value, transient");
    ok(data.size() == 1 && data[0].payload().metrics_size() == 1 && data[0].payload().metrics(0).is_historical() &&
           data[0].payload().metrics(0).value().double_value() == 1 && !data[0].payload().metrics(0).is_transient(),
       "  the history is the ordinary value alone");
    if (data.size() != 1) return;

    auto last = [&](size_t n) {
        fleet.until([&] { return countOn(watcher, ddata) >= n; }, 2000);
        const std::vector<v1::SparkplugMessage> all = messagesOn(calls, watcher, ddata);
        return all.size() == n ? all.back().payload() : v1::SparkplugPayload();
    };
    reply = calls.set("gwx", "d", {EdgeCalls::value("speed", 42, t + 2, true)});
    v1::SparkplugPayload p = last(2);
    ok(reply.sent() == 1 && p.metrics_size() == 1 && p.metrics(0).is_transient() &&
           p.metrics(0).value().double_value() == 42 && !p.metrics(0).is_historical(),
       "born: its DDATA says is_transient");
    reply = calls.set("gwx", "d", {EdgeCalls::value("speed", 42, t + 3, true)});
    ok(reply.sent() == 0, "  the same again: no news");
    reply = calls.set("gwx", "d", {EdgeCalls::value("speed", 42, t + 4)});
    p = last(3);
    ok(reply.sent() == 1 && p.metrics_size() == 1 && !p.metrics(0).is_transient() && p.metrics(0).timestamp() == t + 4,
       "  the same value without the flag: news, and ordinary");
    reply = calls.set("gwx", "d", {EdgeCalls::value("level", 10, t + 5), EdgeCalls::value("level", 11, t + 6, true),
                                   EdgeCalls::value("level", 12, t + 7, true), EdgeCalls::value("level", 12, t + 8)});
    p = last(4);
    ok(reply.sent() == 3 && p.metrics_size() == 3 && !p.metrics(0).is_transient() && p.metrics(1).is_transient() &&
           p.metrics(1).value().double_value() == 11 && !p.metrics(2).is_transient() &&
           p.metrics(2).value().double_value() == 12,
       "  four at once inside a deadband: each change of the flag goes, what it holds back does not");
    calls.set("gwx", "d", {EdgeCalls::value("speed", 43, t + 9, true)});
    last(5);
    calls.device("gwx", "d", false);
    calls.device("gwx", "d", true);
    fleet.until([&] { return countOn(watcher, dbirth) == 2; });
    std::vector<v1::SparkplugMessage> births = messagesOn(calls, watcher, dbirth);
    ok(births.size() == 2 && metricOf(births[1], "speed").is_transient() && !metricOf(births[1], "level").is_transient(),
       "  its device born again: transient in the DBIRTH while it is the value");
    level.set_units("m");
    *spec.mutable_metrics(1) = level;
    calls.put(spec);
    fleet.until([&] { return countOn(watcher, dbirth) == 3; });
    births = messagesOn(calls, watcher, dbirth);
    ok(births.size() == 3 && metricOf(births[2], "speed").is_transient() &&
           metricOf(births[2], "speed").value().double_value() == 43,
       "  and declared again, the same");
    calls.set("gwx", "d", {EdgeCalls::value("speed", 44, t + 10)});
    last(6);
    calls.rebirth("gwx");
    fleet.until([&] { return countOn(watcher, dbirth) == 4; });
    births = messagesOn(calls, watcher, dbirth);
    ok(births.size() == 4 && !metricOf(births[3], "speed").is_transient() &&
           metricOf(births[3], "speed").value().double_value() == 44,
       "  an ordinary value after it: an ordinary birth");
    host.publish("spBv1.0/STATE/phx", "", MQ_QOS_1, true);
    fleet.until([] { return false; }, 100);
}

#if defined(__linux__)
// A link that dies without a word: what goes in is taken and lost, nothing
// comes back, and neither end is told - until cut() resets it.
struct DyingLink {
    uint16_t port = 0;
    std::atomic<bool> dead{false}, stopping{false}, cutNow{false};
    explicit DyingLink(uint16_t server) : _server(server) {
        std::string error;
        _listening = mq_socket::openListeningSocket("127.0.0.1", 0, false, 16, port, error);
        _thread = std::thread([this] { run(); });
    }
    ~DyingLink() {
        stopping = true;
        _thread.join();
        if (_listening >= 0) ::close(_listening);
    }
    void cut() {
        cutNow = true;
        while (cutNow) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        dead = false;
    }

private:
    void run() {
        std::vector<std::pair<int, int>> pairs;
        char buffer[65536];
        while (!stopping) {
            fd_set readable;
            FD_ZERO(&readable);
            FD_SET(_listening, &readable);
            int most = _listening;
            for (const auto& p : pairs) {
                FD_SET(p.first, &readable);
                FD_SET(p.second, &readable);
                most = std::max(most, std::max(p.first, p.second));
            }
            struct timeval wait = {0, 5000};
            if (::select(most + 1, &readable, nullptr, nullptr, &wait) < 0) FD_ZERO(&readable);
            if (cutNow) {
                for (const auto& p : pairs) {
                    ::close(p.first);
                    ::close(p.second);
                }
                pairs.clear();
                cutNow = false;
                continue;
            }
            for (size_t i = 0; i < pairs.size();) {
                bool gone = false;
                for (const auto& way : {pairs[i], std::make_pair(pairs[i].second, pairs[i].first)}) {
                    if (!FD_ISSET(way.first, &readable)) continue;
                    const ssize_t n = ::recv(way.first, buffer, sizeof buffer, 0);
                    if (n <= 0) gone = true;
                    else if (!dead && ::send(way.second, buffer, (size_t)n, MSG_NOSIGNAL) != n) gone = true;
                }
                if (gone) {
                    ::close(pairs[i].first);
                    ::close(pairs[i].second);
                    pairs.erase(pairs.begin() + (long)i);
                } else {
                    i++;
                }
            }
            if (FD_ISSET(_listening, &readable)) {
                const int in = ::accept(_listening, nullptr, nullptr);
                const int out = ::socket(AF_INET, SOCK_STREAM, 0);
                struct sockaddr_in to = {};
                to.sin_family = AF_INET;
                to.sin_port = htons(_server);
                to.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
                if (in >= 0 && ::connect(out, (struct sockaddr*)&to, sizeof to) == 0) {
                    pairs.emplace_back(in, out);
                } else {
                    if (in >= 0) ::close(in);
                    ::close(out);
                }
            }
        }
        for (const auto& p : pairs) {
            ::close(p.first);
            ::close(p.second);
        }
    }
    uint16_t _server;
    int _listening = -1;
    std::thread _thread;
};

void transientOnADeadLink(Server& server) {
    section("is_transient on a link that died unnoticed: the ordinary value goes again as history, the transient never");
    EdgeCalls calls(server);
    Fleet fleet(server.broker.port());
    Client& watcher = fleet.make("dead-link-watcher");
    watcher.subscribe("spBv1.0/plantl/#", MQ_QOS_1);
    ok(fleet.connected(watcher) && fleet.until([&] { return watcher.subscribed >= 1; }), "a watcher on the group");
    const std::string dbirth = "spBv1.0/plantl/DBIRTH/gw-l/d", ddata = "spBv1.0/plantl/DDATA/gw-l/d";
    DyingLink link(server.broker.port());
    v1::SparkplugEdgeNodeSpec spec;
    spec.set_id("gwl");
    spec.set_connection("upl");
    spec.set_group("plantl");
    spec.set_node("gw-l");
    spec.add_devices("d");
    for (const char* name : {"speed", "peek"}) *spec.add_metrics() = EdgeCalls::declared(name, "d");
    ok(calls.connection("upl", link.port) && calls.put(spec) &&
           fleet.until([&] { return countOn(watcher, dbirth) == 1; }),
       "a node behind a link of its own, born");
    link.dead = true;
    const uint64_t t = nowMs();
    const v1::SparkplugValuesReply reply =
        calls.set("gwl", "d", {EdgeCalls::value("speed", 5, t), EdgeCalls::value("peek", 6, t, true)});
    ok(reply.sent() == 2 && calls.info("gwl").replay_held() == 1,
       "both sent into the dead link; the window holds the ordinary one (" +
           std::to_string(calls.info("gwl").replay_held()) + ")");
    fleet.until([] { return false; }, 200);
    ok(countOn(watcher, ddata) == 0, "  neither arrived");
    link.cut();
    ok(fleet.until([&] { return countOn(watcher, dbirth) == 2 && countOn(watcher, ddata) >= 1; }, 10000),
       "the link back: born again, the history after it");
    fleet.until([] { return false; }, 300);
    const std::vector<v1::SparkplugMessage> births = messagesOn(calls, watcher, dbirth), data = messagesOn(calls, watcher, ddata);
    ok(births.size() == 2 && metricOf(births[1], "peek").is_transient() &&
           metricOf(births[1], "peek").value().double_value() == 6 && metricOf(births[1], "peek").timestamp() == t,
       "  the transient value is in the birth, as the current one");
    int historical = 0, transient = 0;
    for (const v1::SparkplugMessage& m : data) {
        for (const v1::SparkplugMetric& one : m.payload().metrics()) {
            historical += one.is_historical() && one.value().double_value() == 5 ? 1 : 0;
            transient += one.is_transient() || one.value().double_value() == 6 ? 1 : 0;
        }
    }
    ok(historical == 1 && transient == 0, "  the ordinary one again as history, the transient not");
    ok(calls.info("gwl").replay_lost() == 0 && calls.info("gwl").history_lost() == 0, "  and not counted lost");
}
#endif

// WHAT A RESTART KEEPS: each value sent live, with its own time; nothing of a
// transient one; and a host's list of devices from the births that follow.
void edgeValuesThroughRestart() {
    section("a server started again: values sent live in its births at their own times, a transient one nowhere");
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-values-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    const uint64_t t = nowMs() - 60000;
    for (int life = 0; life < 2; life++) {
        Server server(0, dir.string());
        if (!ok(server.started, life == 0 ? "a server with a state directory" : "started again on it")) break;
        EdgeCalls calls(server);
        Fleet fleet(server.broker.port());
        Client& watcher = fleet.make("restart-watcher");
        watcher.subscribe("spBv1.0/plants/#", MQ_QOS_1);
        fleet.connected(watcher);
        fleet.until([&] { return watcher.subscribed >= 1; });
        const std::string dbirth = "spBv1.0/plants/DBIRTH/gw-s/d";
        if (life == 0) {
            ok(calls.connection("hosts") && calls.host("hs", "hosts", "readers", "plants", fleet), "  a host, online");
            v1::SparkplugEdgeNodeSpec spec;
            spec.set_id("gws");
            spec.set_connection("ups");
            spec.set_group("plants");
            spec.set_node("gw-s");
            spec.add_devices("d");
            spec.add_devices("Valve");
            for (const char* name : {"speed", "peek"}) *spec.add_metrics() = EdgeCalls::declared(name, "d");
            ok(calls.connection("ups") && calls.put(spec) &&
                   fleet.until([&] { return countOn(watcher, dbirth) >= 1; }), "  a node, born");
            const v1::SparkplugValuesReply reply =
                calls.set("gws", "d", {EdgeCalls::value("speed", 42, t), EdgeCalls::value("peek", 1234.5, t, true)});
            ok(reply.sent() == 2, "  a value and a transient one sent live");
        } else {
            // Back from the directory; born again for the watcher, which its first birth may have been before.
            ok(calls.hostOnline("hs", fleet), "  the host online");
            fleet.until([&] { return calls.info("gws").born(); });
            calls.rebirth("gws");
            ok(fleet.until([&] { return countOn(watcher, dbirth) >= 1; }, 10000), "  the node born");
            const std::vector<v1::SparkplugMessage> births = messagesOn(calls, watcher, dbirth);
            if (!births.empty()) {
                const v1::SparkplugMetric speed = metricOf(births.back(), "speed"), peek = metricOf(births.back(), "peek");
                ok(speed.value().double_value() == 42 && speed.timestamp() == t, "  the value, at its own time");
                ok(peek.is_null() && !peek.is_transient(), "  the transient one not known: null");
            }
        }
        ok(fleet.until([&] {
               const v1::SparkplugNode n = calls.node("hs", "plants");
               return n.devices_size() == 2 && n.devices_online_size() == 2;
           }, 10000), "  ListNodes: both devices online, the one without metrics too");
    }
    const double value = 1234.5;
    uint64_t bits = 0;
    std::memcpy(&bits, &value, sizeof bits);
    bool found = false;
    for (const auto& file : fs::recursive_directory_iterator(dir)) {
        if (!file.is_regular_file()) continue;
        std::ifstream in(file.path(), std::ios::binary);
        std::stringstream all;
        all << in.rdbuf();
        const std::string text = all.str();
        found = found || text.find(std::to_string(bits)) != std::string::npos ||
                text.find(std::string((const char*)&bits, sizeof bits)) != std::string::npos;
    }
    ok(!found, "no file of the state directory holds the transient value");
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

// A SERVER STARTED AGAIN BESIDE NODES THAT STAYED UP, and have nothing to
// report: they are not born for it, so its host asks those it has seen. The
// same as a node born before the host's subscription is in effect, as every
// start of a server with its devices on it may have it - but certain here: the
// node is on another broker, born long before.
void hostAsksNodesItHasSeen() {
    section("a host started again asks the nodes it has seen: one that stayed up and is silent is listed");
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() /
                         ("modbee-api-tests-seen-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    {
        Server plant;
        EdgeCalls there(plant);
        Fleet fleet(plant.broker.port());
        Client& watcher = fleet.make("seen-watcher");
        watcher.subscribe("spBv1.0/plants/#", MQ_QOS_1);
        fleet.connected(watcher);
        fleet.until([&] { return watcher.subscribed >= 1; });
        const std::string nbirth = "spBv1.0/plants/NBIRTH/gw-q";
        const auto listed = [&](EdgeCalls& calls) {
            return fleet.until([&] {
                const v1::SparkplugNode n = calls.node("hq", "plants");
                return n.online() && n.devices_size() == 2 && n.devices_online_size() == 2;
            }, 5000);
        };
        // The watcher has its own copy, sooner or later than the host.
        const auto births = [&](size_t n) {
            return fleet.until([&] { return countOn(watcher, nbirth) >= n; }) &&
                   !fleet.until([&] { return countOn(watcher, nbirth) > n; }, 700);
        };
        for (int life = 0; life < 3; life++) {
            Server server(0, dir.string());
            EdgeCalls calls(server);
            if (life == 0) {
                ok(calls.connection("plant", plant.broker.port()) && calls.host("hq", "plant", "quiet-readers", "plants", fleet),
                   "a host on another broker, online");
                v1::SparkplugEdgeNodeSpec spec;
                spec.set_id("gwq");
                spec.set_connection("ups");
                spec.set_group("plants");
                spec.set_node("gw-q");
                spec.add_devices("d");
                spec.add_devices("Valve");
                *spec.add_metrics() = EdgeCalls::declared("speed", "d");
                ok(there.connection("ups") && there.put(spec) && listed(calls), "  a node there, born: listed, its devices online");
                ok(births(1), "  asked nothing: one birth");
                continue;
            }
            const std::string again = life == 1 ? "started again" : "and again";
            ok(calls.hostOnline("hq", fleet), again + ": the host online");
            ok(listed(calls), "  the node, up and silent all along, listed, both devices online (before: not until it had news)");
            ok(births((size_t)life + 1), "  asked once: one birth more");
        }
        // Deleted, what it had seen goes with it.
        {
            Server server(0, dir.string());
            EdgeCalls calls(server);
            grpc::ClientContext c;
            authorize(c);
            v1::SparkplugHostRef ref;
            ref.set_id("hq");
            v1::Empty none;
            ok(calls.hostOnline("hq", fleet) && listed(calls) && calls.sparkplug->DeleteHost(&c, ref, &none).ok(),
               "the host deleted");
            ok(calls.host("hq", "plant", "quiet-readers", "plants", fleet), "  put again under its id: online");
            ok(births(4), "  it knows no node of before, and asks none");
        }
    }
    std::error_code ignored;
    fs::remove_all(dir, ignored);
}

// A group's filter on a connection whose other broker answers late, or not at
// all, before its link goes: the group deleted, its options changed, the
// connection deleted or put again, each while a SUBSCRIBE is unanswered. The
// next session asks for what is wanted then, once, and for nothing else.
void groupFiltersOverSessions() {
    section("a group's filters on a connection: changed while the other broker has not answered, the link lost");
    struct Nobody : AppConsumer {
        void deliver(uint64_t, const AppMessage&, bool, bool) override {}
    } nobody;
    enum Change { DeletedWhileDown, DeletedFirst, Refused, Options, PutAgain, ConnectionDeleted };
    struct Case { Change change; const char* says; };
    for (const Case one : {Case{DeletedWhileDown, "the link lost, then the group deleted"},
                           Case{DeletedFirst, "the group deleted, then the link lost"},
                           Case{Refused, "refused, the group deleted, then the link lost"},
                           Case{Options, "its options changed, then the link lost"},
                           Case{PutAgain, "the connection put again, the group deleted"},
                           Case{ConnectionDeleted, "the connection deleted"}}) {
        for (const bool present : {false, true}) {
            check::ScriptedBroker peer;
            Server server;
            const std::string says = std::string(one.says) + (present ? " (the session kept)" : "");
            const auto until = [&](const std::function<bool()>& done, int ms = 8000) {
                return check::until(done, [&] { peer.poll(); }, ms);
            };
            const auto settled = [&] { until([] { return false; }, 150); };
            const auto count = [&](const std::string& what) {
                return (int)std::count(peer.asked.begin(), peer.asked.end(), what);
            };
            // A group with this filter, its member gone at once.
            const auto group = [&](const char* name, uint8_t options) {
                AppConsumeOptions o;
                o.group = name;
                o.connection = "far";
                o.filters = {name};
                o.subscribeOptions = {options};
                std::string error;
                AppHub::Member* member = server.hub.open(o, &nobody, error, nullptr, nullptr);
                if (member) server.hub.close(member);
                return member != nullptr;
            };
            AppConnectionSpec spec;
            spec.id = "far";
            spec.servers.push_back(AppEndpoint{"127.0.0.1", peer.port()});
            if (present) spec.sessionExpirySeconds = 600;
            std::string error;
            peer.answer = false;
            if (one.change == Refused) peer.code = 0x97;
            ok(group("stays", 1) && group("goes", 1) && server.connections->put(spec, nullptr, error) &&
                   until([&] { return peer.wasAsked("+stays") && peer.wasAsked("+goes"); }),
               says + ": both asked, unanswered");
            const auto deleted = [&] { return server.hub.deleteGroup("goes", "far", nullptr, nullptr); };
            // The next session, whose CONNECT is answered once `then` is done.
            const auto next = [&](const std::function<bool()>& then) {
                const int before = peer.connects;
                peer.welcome = false;
                peer.remembers = present;
                peer.drop();
                if (!until([&] { return !peer.in.empty(); }) || !then()) return false;
                peer.welcome = true;
                return until([&] { return peer.connects > before; });
            };
            const auto nothing = [] { return true; };
            bool again = false;
            switch (one.change) {
            case DeletedWhileDown:
                again = next(deleted);
                break;
            case DeletedFirst:
                again = deleted() && until([&] { return peer.wasAsked("-goes"); }) && next(nothing);
                break;
            case Refused:
                peer.answer = true;
                again = until([&] { return peer.owed.empty(); }) && deleted() && until([&] { return peer.wasAsked("-goes"); });
                peer.answer = false;
                peer.code = 0;
                again = again && next(nothing);
                break;
            case Options:
                again = group("goes", 2) && until([&] { return count("+goes") == 2; }) && next(nothing);
                break;
            case PutAgain:
                spec.keepaliveSeconds = 31;
                peer.welcome = false;
                again = server.connections->put(spec, nullptr, error) && until([&] { return !peer.greeted && !peer.in.empty(); }) &&
                        deleted();
                peer.welcome = true;
                again = again && until([&] { return peer.greeted; });
                break;
            case ConnectionDeleted:
                ok(server.connections->remove("far") && until([&] { return !peer.greeted; }), "  gone, its link with it");
                settled();
                continue;
            }
            ok(again && until([&] { return peer.wasAsked("+stays"); }), "  the next session");
            settled();
            equal<int>("  the group that stays, asked once", count("+stays"), 1);
            equal<int>("  the other filter, as often as it is wanted", count("+goes"), one.change == Options ? 1 : 0);
            peer.answer = true;                         // the answers, to whoever is there
            settled();
            ok(next(nothing) && until([&] { return peer.wasAsked("+stays"); }), "  answered, and a session more");
            settled();
            equal<int>("  the other filter, as often as it is wanted", count("+goes"), one.change == Options ? 1 : 0);
            equal<int>("  or taken back", count("-goes"), 0);
        }
    }
}

} // namespace

int main() {
#if defined(__linux__)
    // First, while no thread runs yet: each forks the life it kills.
    edgeHistoryThroughKill(1000, false);
    edgeHistoryThroughKill(0, false);
    edgeHistoryThroughKill(1000, true);
    edgeHistoryThroughKill(1000, false, 1);
    edgeHistoryThroughKill(1000, false, 2);
    perDeviceHistoryThroughKill();
    edgeHistoryReallyUndeclared();
    liveOnlyValues();
    offlineDeviceHistoryWaits();
    perDeviceHistoryOrder();
#endif
    declarationWrittenOnlyWhenChanged();
    liveOnlyNotSaved();
    largeCallsAtOnce();
    spillWritesWhatItKeeps();
    spillMemoryFlat();
    spillBoundedWhileHeld(0);
    spillBoundedWhileHeld(400);
    Server server;
    helloAndToken(server);
    if (server.started) consumeAndPublish(server);
    if (server.started) sparkplugCodec(server);
    if (server.started) sparkplugHost(server);
    if (server.started) sparkplugAware(server);
    if (server.started) sparkplugEdgeNode(server);
    if (server.started) sparkplugStructures(server);
    if (server.started) sparkplugEdgeChanges(server);
    if (server.started) sparkplugRebirthForHosts(server);
    if (server.started) sparkplugHistoryAcrossRebirths(server);
    if (server.started) birthsCarryValueTimes(server);
    if (server.started) redeclaredValuesCarryOver(server);
    if (server.started) devicesWithoutMetrics(server);
    if (server.started) transientValues(server);
#if defined(__linux__)
    if (server.started) transientOnADeadLink(server);
#endif
    edgeValuesThroughRestart();
    hostAsksNodesItHasSeen();
    groupFiltersOverSessions();
    if (server.started) kafkaWithoutKafka(server);
    if (server.started) sessionCounters(server);
    if (server.started) listenersLive(server);
    if (server.started) deleteRetainedInChunks(server);
#if MQTT_TLS_SOCKETS
    namedListenersOverApi();
#endif
    return check::report("api_tests");
}
