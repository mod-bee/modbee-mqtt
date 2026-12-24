// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#pragma once

// =============================================================================
// A SPARKPLUG EDGE NODE
// =============================================================================
//
// An L4 layer over MqttClient, the same level as MqttDevice and following the
// same rule from docs/ARCHITECTURE.md: A CONVENIENCE LAYER MAY CHOOSE A DEFAULT
// AND MAY NOT HIDE AN OUTCOME.
//
// What it chooses for you, because the specification does and a pin that can
// only hold one value is a lie on a rung:
//
//   - Clean Start true, Session Expiry 0 [tck-id-principles-persistence-clean-
//     session-50]. A configuration saying otherwise is REFUSED, not corrected.
//   - NBIRTH and NDATA at QoS 0, retain false [tck-id-topics-nbirth-mqtt],
//     [tck-id-topics-ndata-mqtt].
//   - The Will at QoS 1, retain FALSE [tck-id-payloads-ndeath-will-message-qos],
//     -retain. Note the difference from a Host Application's Will, which is
//     retain TRUE - the two are not the same and swapping them is a real bug.
//   - NCMD and DCMD subscribed at QoS 1, mandatory in both cases
//     [tck-id-message-flow-edge-node-ncmd-subscribe],
//     [tck-id-message-flow-device-dcmd-subscribe].
//
// WHAT IT WILL NOT DO. A metric that was not declared before the birth cannot
// be written: [tck-id-operational-behavior-data-publish-nbirth] requires the
// NBIRTH to carry every metric the node will ever publish, so the set is closed
// and a write to a name outside it is refused and counted. That is the API's
// central constraint and it is deliberate - the alternative is a node that
// publishes metrics a Host Application has never been told about, which a
// conformant one discards silently.
//
// THE SEQUENCE NUMBERS ARE PRIVATE. Exposing them would let a caller produce a
// non-conformant node, which is the thing this layer exists to prevent. They
// are readable - sequence(), birthDeathSequence() - because a function block
// needs to show them, and not writable.

#include "MqttSparkplugPayload.h"
#include "MqttSparkplugTopic.h"

#include "../MqttClient.h"
#include "../MqttFeatures.h"
#include "../MqttOwnedTransport.h"

#include <memory>
#include <string>
#include <type_traits>
#include <vector>
#include "../MqttFixed.h"

// A board's text fields (MQTT_LEAN, MqttFixed.h). Ids are already at most
// MQ_SP_MAX_ID everywhere. A metric name longer than its field is refused at
// declare(); units are cut to theirs. A metric's VALUE is not held in one of
// these: text, an array or a template is as long as it is (MqttSparkplugBytes).
#if MQTT_LEAN
    #ifndef MQ_SP_POINT_NAME
    #define MQ_SP_POINT_NAME 96
    #endif
    #ifndef MQ_SP_POINT_UNITS
    #define MQ_SP_POINT_UNITS 16
    #endif
    #ifndef MQ_SP_POINT_DESCRIPTION
    #define MQ_SP_POINT_DESCRIPTION 64
    #endif
    #ifndef MQ_SP_WILL_BYTES
    #define MQ_SP_WILL_BYTES 64       // the NDEATH: one bdSeq metric
    #endif
#endif

// How many servers a node can fail over through.
//
// [tck-id-operational-behavior-primary-application-state-with-multiple-servers-walk]
// and -host-offline-reconnect require a node to move to the NEXT server in its
// list when the primary host goes offline, so a list is a feature rather than a
// configuration convenience. Three is the specification's own worked example.
// THE LARGEST VALUE A HOST MAY WRITE to a text, bytes, array, DataSet or
// Template metric - what commandLimit() starts at. A command's value is copied
// into the metric's own storage (and into each queue slot, with
// queueWrites()), so without a limit a host - or anybody who can publish on
// NCMD - could make a board allocate whatever it sent: a megabyte string to
// each writable metric and the heap was gone. Refused and counted past it
// (MqttSparkplugCommandOutcome::TooLarge).
#ifndef MQ_SP_COMMAND_LIMIT
    #if MQTT_LEAN
        #define MQ_SP_COMMAND_LIMIT 4096
    #else
        #define MQ_SP_COMMAND_LIMIT 1048576
    #endif
#endif

// The default for rebirthHoldoff(): no more than one birth sequence answers
// rebirth requests in this many milliseconds.
#ifndef MQ_SP_REBIRTH_HOLDOFF
#define MQ_SP_REBIRTH_HOLDOFF 2000
#endif

#ifndef MQ_SP_MAX_SERVERS
#define MQ_SP_MAX_SERVERS 4
#endif

// Devices under one node: no fixed number, on a host or a board. The device
// table grows with addDevice() until memory runs out (outOfMemory()), or the
// 32767 an int16_t can number. (It was MQ_SP_MAX_DEVICES, 8.)

// --- What a command looks like when it arrives ---

// What became of one metric in an NCMD or DCMD.
//
// Every refusal used to be a counter and nothing else: commandsRefused() went
// up and the application could not say WHICH write, from which host, for what
// reason. A commissioning engineer whose setpoint "does nothing" needs exactly
// that, so each reason is named - and they are different faults: an unknown
// metric is a host with the wrong tag list, a read-only one is a host that
// thinks it can write a sensor, a wrong type is a host that ignored the birth.
enum class MqttSparkplugCommandOutcome : uint8_t {
    Applied = 0,     // written to the metric, or a rebirth performed
    Undecodable,     // the payload was not a Sparkplug payload at all
    UnknownDevice,   // a DCMD for a device this node never added
    UnknownMetric,   // a name or alias this node never declared
    ReadOnly,        // declared, but not with declareWritable()
    WrongType,       // a value that is not the declared datatype
    NotARequest,     // a Rebirth metric whose value is false, which asks nothing
    TooLarge,        // a value longer than commandLimit()
};

const char* mq_sparkplugCommandOutcomeName(MqttSparkplugCommandOutcome outcome);

struct MqttSparkplugCommand {
    // Empty for an NCMD, the device id for a DCMD.
    const char* device = nullptr;

    // The name as WE declared it, not as it arrived - a command may carry only
    // an alias [tck-id-payloads-alias-data-cmd-requirement], and the caller
    // wants the name they wrote in their own code. Resolved through the alias
    // table before the handler sees it.
    //
    // For a REFUSED command the name may be one this node never declared, as
    // the host sent it - or null, when the host sent only an alias nothing
    // here answers to, or a payload that would not decode.
    const char* name = nullptr;

    uint64_t alias = 0;
    MqttSparkplugValue value;

    // True when this is Node Control/Rebirth or Device Control/Rebirth. Handled
    // internally before the handler runs - the node has already republished -
    // and surfaced so an application can log it.
    bool isRebirth = false;

    // Always Applied in what onCommand() hands over; the reason otherwise, in
    // what onCommandRefused() does.
    MqttSparkplugCommandOutcome outcome = MqttSparkplugCommandOutcome::Applied;
    bool applied() const { return outcome == MqttSparkplugCommandOutcome::Applied; }
};

typedef void (*MqttSparkplugCommandFn)(const MqttSparkplugCommand& command);
typedef void (*MqttSparkplugCommandContextFn)(void* context,
                                              const MqttSparkplugCommand& command);

// --- The replay window, told to a store that outlives the process ---
//
// See MqttSparkplugNode::replayJournal(). Each value the window holds has a
// serial number, larger than every one before it; it keeps that number while
// it is held, sent again or not.
enum class MqttSparkplugReplayEvent : uint8_t {
    Held,       // `serial` is held: `point`, `value`, `timestamp`, `quality`
    Released,   // `serial` is let go: proven delivered, or lost and counted
    Cleared     // every value held is let go (a goodbye the node meant)
};

struct MqttSparkplugReplayChange {
    MqttSparkplugReplayEvent event = MqttSparkplugReplayEvent::Held;
    uint64_t serial = 0;
    size_t point = 0;                      // the metric, by index (pointAt())
    MqttSparkplugValue value;              // never a span: the window keeps none
    uint64_t timestamp = 0;                // UTC milliseconds, when it was first sent
    int32_t quality = MQ_SP_QUALITY_GOOD;
};

typedef void (*MqttSparkplugReplayFn)(void* context,
                                      const MqttSparkplugReplayChange& change);

// --- Writes waiting to be taken ---
//
// The writes to one metric that the application has not taken, oldest first:
// a ring of queueWrites() slots, made the first time the metric is written (on
// a board, when the node connects) - a metric nobody writes pays a null
// pointer.
//
// ONE BLOCK, in PSRAM where the board has some (mq_allocLarge): the values,
// and beside them, for a SPAN metric only (text, bytes, an array, a dataset,
// a template), the bytes each one owns - a decoded one is a span into the
// receive buffer, which the next packet overwrites, so a value kept past the
// message it came in cannot be one. A number's slots carry none.
struct MqttSparkplugWriteQueue {
    MqttSparkplugValue* values = nullptr;          // `depth` of them
    MqttSparkplugBytes* texts = nullptr;           // a span metric's; else null
    uint8_t depth = 0;
    uint8_t head = 0;
    uint8_t count = 0;
};

// --- What a span metric owns ---
//
// A STRING, TEXT, UUID, BYTES, FILE, array, DataSet or Template metric, and
// only one of those: made when it is declared, in PSRAM where the board has
// some. Each copy is as long as the value it holds - it was a 127-character
// field on a board, which cut a longer value.
struct MqttSparkplugPointText {
    // Owns the value, whoever gave it: the application or a host's write.
    // It was a span into the application's buffer, and a PLC's STRING
    // expression - a CONCAT result, a literal - is a temporary, gone once the
    // block's call returns: the next scan compared with memory handed back
    // (stack-use-after-return under ASan; wrong words or a crash on a board).
    // A host's write would otherwise point into a receive buffer since reused.
    MqttSparkplugBytes value;

    // Owns the text of what was last published. A span kept as "what was last
    // published" moved with the application's buffer: the comparison was the
    // buffer with itself, and a change that kept the length was never
    // reported.
    MqttSparkplugBytes published;
};

// --- One declared metric ---

// One value for publishRecords(): a declared metric (by index, as indexOf()
// answers), the value in its declared type, and the moment it belongs to.
struct MqttSparkplugRecord {
    size_t index = 0;
    MqttSparkplugValue value;
    uint64_t timestamp = 0;   // UTC milliseconds
    // Its Quality property when it is not Good (MQ_SP_QUALITY_*).
    int32_t quality = MQ_SP_QUALITY_GOOD;
    // is_transient: of interest now, never to be stored (setTimedAt()).
    bool isTransient = false;
};

// WHAT A METRIC IS - its name, its alias, what its birth says about it - and
// what is read only now and then: a deadband once a value has moved, a write
// queue when a host writes. Allocated with the others in PSRAM where the board
// has some.
//
// ITS VALUE IS NOT HERE. What a scan reads and writes - the value, the one
// last published, and the marks that decide whether it goes - is in the node's
// small state table, a cache line a metric (see MqttSparkplugNode, "TWO
// TABLES"). Read it with valueAt(), changePendingAt(), commandPendingAt() and
// isHeldAt(). (It was all one record, 608 bytes on a board, and a scan touched
// five of its cache lines to set one value.)
struct MqttSparkplugPoint {
    MQ_STRING(MQ_SP_POINT_NAME) name;
    MqttSparkplugDataType type = MqttSparkplugDataType::Unknown;

    uint64_t alias = 0;

    // Which device it belongs to, or -1 for a node-level metric. An index
    // rather than a name so the hot path is an integer compare.
    int16_t device = -1;

    // Whether a DCMD or NCMD may write it. A command for a read-only metric is
    // refused and counted rather than applied: a Host Application that thinks
    // it can write a sensor reading should find out.
    bool writable = false;

    // The display range, engLow and engHigh in the birth. Only when hasRange.
    bool hasRange = false;
    double engLow = 0.0;
    double engHigh = 0.0;

    // REPORT BY EXCEPTION, AND WHAT COUNTS AS AN EXCEPTION. A numeric metric
    // whose value has moved from the one last PUBLISHED by no more than
    // `deadband` (in its own units) or no more than `deadbandPercent` of that
    // published value is not "changed" for publishChanged(). Both zero - the
    // default - means any change at all, as the specification's
    // [tck-id-principles-rbe-recommended] has it; set both and a change must
    // clear both. Measured against what was last published, never against the
    // last scan, so a slow drift still adds up and goes. Not applied to
    // Boolean or text metrics, and not to a birth or publishAll(): those carry
    // every value as it is.
    double deadband = 0.0;
    double deadbandPercent = 0.0;

    // The text it owns - a text metric's only; null for a number.
    MqttSparkplugPointText* text = nullptr;

    // What its birth says beside engUnit, Quality and the range, encoded
    // (propertiesAt()) - null for a metric with none.
    MqttSparkplugBytes* properties = nullptr;

    // The writes not taken yet, when queueWrites() is on; see there.
    MqttSparkplugWriteQueue* queue = nullptr;

    // Writes dropped because the queue was full: the oldest goes, the newest
    // is kept, and each one dropped is counted here and in writesLost().
    uint32_t writesLost = 0;

    // Writes taken so far. A program that looks at the oldest write before
    // taking it (peekAt) compares this to know another caller took the one it
    // looked at, and that what it sees now is the next write.
    uint32_t writesTaken = 0;

    // The moment its value belongs to, where it was given with one - read by
    // valueTimeAt() (publishRecords(), setTimedAt()).
    uint64_t valueTime = 0;

    int32_t quality = MQ_SP_QUALITY_GOOD;
    MQ_STRING(MQ_SP_POINT_UNITS) units;
    MQ_STRING(MQ_SP_POINT_DESCRIPTION) description;
};

// --- The node ---

class MqttSparkplugNode : private MqttClientHook {
public:
    // --- Construction: the network, three ways, as MqttDevice takes it ---

    // On a board: the sketch's network channel - WiFiClient, EthernetClient,
    // TinyGsmClient, or WiFiClientSecure / SSLClient for TLS. It is yours and
    // must outlive the node; the node points it at each server in turn.
    template <typename ChannelType,
              typename = typename std::enable_if<
                  !std::is_base_of<MqttTransport, ChannelType>::value>::type>
    explicit MqttSparkplugNode(ChannelType& channel) : MqttSparkplugNode() {
        _net.adopt(channel);
    }

    // On a host: nothing to supply. Plain TCP, or TLS after useTls(). (On a
    // board this has no network, and connect() returns false.)
    MqttSparkplugNode() MQ_NOEXCEPT;

    // A transport you built and configured yourself. Never reconfigured here -
    // so it stays pointed where you pointed it, and a server LIST cannot walk
    // it. Use one of the constructors above to fail over between servers.
    explicit MqttSparkplugNode(MqttTransport& transport) MQ_NOEXCEPT;

    // ON A CLIENT SOMEBODY ELSE OWNS - the connection a device already has,
    // shared with its own topics and its firmware updates. One radio, one
    // login, one session.
    //
    // The client's owner keeps everything about the connection: where, how,
    // as whom, and whether to be connected at all. server(), credentials(),
    // keepAlive(), only() and the TLS calls do nothing here, and poll() does
    // not poll the client - its owner does. What Sparkplug needs of the
    // session it takes for itself, on every CONNECT: the Will (the NDEATH,
    // claimed with MqttClient::claimWill - refused if another layer owns it),
    // Clean Start, no session expiry, and a transmit buffer that holds the
    // birth certificate.
    //
    // connect() starts the node: when the session in progress was opened
    // without its Will, it restarts the client once so the next CONNECT
    // carries it. disconnect() publishes the NDEATH and stands the node down,
    // leaving the connection to everybody else. A primary host going offline
    // restarts the connection, as Sparkplug requires; a server list is the
    // owner's business.
    explicit MqttSparkplugNode(MqttClient& shared) MQ_NOEXCEPT;
    ~MqttSparkplugNode();

    MqttSparkplugNode(const MqttSparkplugNode&) = delete;
    MqttSparkplugNode& operator=(const MqttSparkplugNode&) = delete;

    // --- Identity. All before connect() ---

    // [tck-id-topic-structure-namespace-valid-group-id] Refused rather than
    // sanitised if it contains + / or #.
    bool group(const char* groupId);
    bool node(const char* edgeNodeId);

    void credentials(const char* user, const char* password);
    // No user name and no password on the next CONNECT.
    void clearCredentials();
    void keepAlive(uint16_t seconds);

    // Which protocol version to ask for. Both are legal for Sparkplug 3.0 -
    // [tck-id-principles-persistence-clean-session-311] and -50 cover each.
    // 5.0 by default, falling back, because 5.0 lets an intentional disconnect
    // carry reason 0x04 and have the SERVER publish the NDEATH
    // [tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50].
    void only(MqttVersion version);

    // --- The clock, and it is not optional ---
    //
    // [tck-id-payloads-timestamp-in-UTC] This timestamp MUST be in UTC.
    // [tck-id-topics-nbirth-timestamp] and its siblings make a timestamp
    // mandatory on every message type, so it cannot be omitted either.
    //
    // mq_millis() IS NOT THIS. It is a monotonic counter since boot - correct
    // for every deadline in this library and wrong here by about fifty-six
    // years. The Eclipse TCK caught it: "payloads-timestamp-in-UTC: FAIL",
    // which is exactly the class of fault our own tests could not find,
    // because they were written from the same reading of the specification as
    // the code.
    //
    // ON A HOST there is a system clock and the default uses it. ON A BOARD
    // there may be no clock at all - an ESP32 with no NTP and no RTC knows
    // only how long it has been running - so the epoch has to be supplied.
    // Call this once, with milliseconds since 1970-01-01 UTC, from whatever
    // the device does have: an NTP block, an RTC, a value the SCADA system
    // wrote down. The node then adds its own uptime to it.
    //
    // Without it on such a board, timestamps are boot-relative and the node is
    // NOT CONFORMANT - which clockIsSet() reports rather than hiding.
    void epochNow(uint64_t millisecondsSinceEpoch);
    bool clockIsSet() const;

    // --- Servers. One, or a list to fail over through ---

    // Replaces the list with a single entry.
    bool server(const char* host, uint16_t port = 0);

    // Appends. The list is walked IN ORDER, and a valid offline STATE from the
    // primary host moves to the next entry rather than retrying this one.
    bool addServer(const char* host, uint16_t port = 0);

    size_t serverCount() const { return _serverCount; }
    size_t activeServer() const { return _serverIndex; }

    // --- TLS, on a host ---
    //
    // On the transport the node made for itself (the no-argument
    // constructor), and before connect(). Each returns false otherwise: on a
    // board TLS is the channel's - WiFiClientSecure or SSLClient - and a
    // transport you brought is configured by you.
    //
    // A server added with port 0 gets 8883 once TLS is on.
#if MQTT_TLS_SOCKETS
    // Verify the broker against the system's certificate store.
    bool useTls(bool enabled = true);
    // Verify it against this CA file instead.
    bool trustFile(const char* path);
    // Trust exactly one broker key: its SHA-256 public-key fingerprint, 64
    // hexadecimal characters. What a plant broker nobody signed for wants;
    // docs/security.md, "Learning the key the first time", says how to read
    // it off the broker.
    bool pinnedKey(const char* fingerprint);
#endif

    // --- The primary host, if there is one. OFF by default ---
    //
    // Configured, the node will not publish its birth sequence until this host
    // publishes online=true [tck-id-operational-behavior-edge-node-birth-
    // sequence-wait], and a valid offline moves it to the next server
    // [tck-id-operational-behavior-edge-node-termination-host-offline-reconnect].
    //
    // Not configured, the node births as soon as the session is up. That is the
    // default because it is what a single-broker plant wants, and because a
    // node waiting for a host that does not exist looks exactly like a node
    // that is broken.
    void primaryHost(const char* sparkplugHostId);
    bool hasPrimaryHost() const { return !_primaryHostId.empty(); }
    // Whether `filter` is one this node subscribes for its session - its
    // NCMD, its devices' DCMD (once one has a writable metric), its primary
    // host's STATE, every host's STATE for rebirthOnHostOnline(). A client it
    // shares must not unsubscribe one for someone else's sake: the
    // subscription is the same one, and the node would stay born deaf.
    bool holdsFilter(const char* filter) const;
    bool primaryHostOnline() const { return _primaryHostOnline; }

    // --- Born again for every host that comes online. OFF by default ---
    //
    // A node is born once a session. A host that comes online later sees no
    // birth and, with nothing to decode yet, has no reason to ask for one -
    // so a node serving several hosts, none of them primary, is never learnt
    // by a late one. On, the node also watches spBv1.0/STATE/+ and publishes
    // a rebirth (the same session and bdSeq: what an NCMD rebirth does) when
    // any host's online STATE arrives live - not the retained ones a new
    // subscription is given, which were online before this birth - at most
    // once a second, several hosts at once taking one. The primary host's own
    // new session still cycles the session, as it must. Set before connect().
    void rebirthOnHostOnline(bool on) { _rebirthOnHostOnline = on; }
    bool rebirthOnHostOnline() const { return _rebirthOnHostOnline; }
    // Rebirths it has published for a host that came online.
    uint32_t hostRebirths() const { return _hostRebirths; }

    // --- Declaring metrics ---
    //
    // Returns the alias, or 0 on refusal - a full table, an invalid name, an
    // unsupported datatype, or a name already declared.
    //
    // ALIASES ARE ASSIGNED HERE AND START AT 1. Zero is the "no alias" value,
    // and [tck-id-payloads-alias-uniqueness] requires uniqueness across the
    // node's ENTIRE set of metrics - including every device's - so they come
    // from one counter rather than one per device.
    uint64_t declare(const char* name, MqttSparkplugDataType type);
    uint64_t declare(const char* name, MqttSparkplugDataType type,
                     const char* units, int32_t quality = MQ_SP_QUALITY_GOOD);

    // Declared writable, so an NCMD may set it. Still published as a metric -
    // a setpoint the node does not report back is a setpoint nobody can verify.
    uint64_t declareWritable(const char* name, MqttSparkplugDataType type);

    // The typed-layer spelling, for the OpenPLC wrapper: every MqttValueType
    // has a Sparkplug datatype, so a STRUCT member's declared IEC type is
    // enough and nothing is inferred from a first sample.
    uint64_t declareTyped(const char* name, MqttValueType type);

    // --- Templates: a PLC's STRUCT or UDT as one metric ---
    //
    // A DEFINITION is the type, declared once and published in every NBIRTH
    // ([tck-id-topics-nbirth-templates], and only there,
    // [tck-id-payloads-template-definition-nbirth-only]); `definition` is the
    // encoded Payload.Template (mq_sparkplugEncodeTemplate) with
    // is_definition true and no template_ref. Copied. A metric declared with
    // datatype Template is then an INSTANCE: each value set on it must be an
    // instance (is_definition false) whose template_ref names a definition
    // declared here, or it is refused (TemplateReference) - so the far end
    // never meets an instance of a type the birth did not describe
    // [tck-id-payloads-template-definition-nbirth]. Returns the alias (or 1
    // with aliases off), 0 when refused: not a definition, a name a
    // definition or node metric already has, out of memory.
    uint64_t declareTemplate(const char* name, const uint8_t* definition,
                             size_t length);
    size_t templateCount() const { return _templateCount; }

    size_t pointCount() const { return _pointCount; }
    const MqttSparkplugPoint* pointAt(size_t index) const;
    // The device a metric belongs to, by its index: nullptr for a node
    // metric or an index past pointCount().
    const char* deviceOf(size_t index) const;
    const MqttSparkplugPoint* findPoint(const char* name) const;
    const MqttSparkplugPoint* findPointFor(const char* deviceId,
                                           const char* name) const;

    // HOW MANY METRICS THIS NODE MAY DECLARE, node and devices together.
    //
    // No limit but memory, on a host or a board - as many as the program
    // declares, in PSRAM where a board has some; a declaration memory cannot
    // take is refused (0) and outOfMemory() says so. (It was 1024 on a host
    // and on a board with PSRAM, MQ_SP_MAX_METRICS_LARGE.) Nothing is
    // reserved up front: the tables grow with the declarations, and the
    // payloads and encode buffer are sized to the birth certificate when the
    // node first connects.
    size_t metricLimit() const;
    // Override it - for a board whose application knows better. Before the
    // declarations; it never refuses a metric already declared.
    void metricLimit(size_t limit) { _metricLimit = limit; }

    // The tables (metrics, devices, the birth's buffers) grow with the
    // program, and this says one of them could not: something was refused
    // for want of memory. For SPARKPLUG_NODE's LAST_ERROR.
    bool outOfMemory() const { return _outOfMemory; }

    // A DEADBAND on a numeric metric: see MqttSparkplugPoint::deadband. False
    // when the metric is not declared, is not numeric, or a value is negative.
    bool deadband(const char* name, double absolute, double percent = 0.0);
    bool deadbandFor(const char* deviceId, const char* name, double absolute,
                     double percent = 0.0);

    // Whether this metric would go in the next publishChanged() - it has
    // moved past its deadband since it was last published. A null or empty
    // device means a node metric. False for an undeclared one.
    bool changePending(const char* deviceId, const char* name) const;

    // --- By index, for a block that binds many metrics ---
    //
    // A STRUCT of a hundred members looked every one up by name, every scan:
    // ten thousand string compares to say what had changed. The index is
    // stable for the life of the node - unless the program removes metrics
    // (removeMetrics(), removeDevice()), which no block does - so a block
    // looks each one up once, at declaration, and keeps the number.
    // Every call refuses an index past pointCount() rather than trusting it.
    //
    // A null or empty device means a node metric. -1 when not declared.
    //
    // setAt() answers whether the value CHANGED: false for the same value
    // again, and false when refused - an index past pointCount(), or a value
    // of another type (lastPayloadError() then says ValueTypeMismatch).
    int indexOf(const char* deviceId, const char* name) const;
    bool setAt(size_t index, const MqttSparkplugValue& value);
    bool changePendingAt(size_t index) const;
    bool commandPendingAt(size_t index) const;
    bool takeAt(size_t index, MqttSparkplugValue& into);

    // THE VALUE a metric holds now - what the next message would carry. A
    // text value is a span into the node's own copy, good until the metric is
    // next written. The text handed to setAt() or set() is copied, so it may
    // be a temporary. An index past pointCount()
    // answers a value of type Unknown.
    MqttSparkplugValue valueAt(size_t index) const;

    // --- Every write, in order: the write queue ---
    //
    // OFF (depth 0) BY DEFAULT, and then a write replaces the one before it:
    // the metric holds the latest value, and a host that writes 1 and then 0
    // faster than the application takes them is seen to write 0 only - the
    // command in the 1 is lost. That is what the onCommand() callback, which
    // sees every write as it arrives, needs nothing more than.
    //
    // ON, every write to a metric waits in a queue of `depth` until taken,
    // and each take() hands over the OLDEST - so a program that takes one per
    // scan sees each written value, in order, for a scan each. What a PLC
    // block wants, and the OpenPLC blocks turn it on. When the queue is full
    // the oldest write is dropped, the newest kept, and the drop counted
    // (writesLost(), writesLostAt()) - never silently. A write's value is the
    // metric's value from when it is TAKEN, and it is reported back then.
    //
    // Depth 1..16. Set it before the first write; a metric's queue keeps the
    // depth it was made with.
    void queueWrites(size_t depth);
    size_t writeQueueDepth() const { return _writeDepth; }

    // WHETHER A WRITE BECOMES THE METRIC'S VALUE. On by default: a host's
    // write to a writable metric is its value (or waits in the write queue),
    // reported at the next publish - a node that acts on its own commands.
    // Off: the command is handed on (onCommand()) and nothing else; the value
    // stays what the application last set, and it reports the outcome itself
    // once it has acted (a gateway that writes a PLC first). A write is a
    // request, and its echo before the act told the host it was done.
    void applyWrites(bool on) { _applyWrites = on; }
    bool appliesWrites() const { return _applyWrites; }

    // The oldest write waiting, without taking it - for a program that looks
    // before it decides. Its text stays valid until it is taken.
    bool peekAt(size_t index, MqttSparkplugValue& into) const;
    uint32_t writesLostAt(size_t index) const;
    uint32_t writesTakenAt(size_t index) const;
    uint32_t writesLost() const { return _writesLost; }
    // A numeric metric's deadband. A non-numeric one takes only 0, 0.
    bool deadbandAt(size_t index, double absolute, double percent);

    // HELD, or not: a held metric goes only when reportAt() asks for it, in a
    // birth, or with publishAll() - never with publishChanged() just because
    // it moved. For a set published on its own clock (every PERIOD, on
    // request), whose values would otherwise ride along in every other
    // metric's report-by-exception message.
    bool holdAt(size_t index, bool held);
    bool isHeldAt(size_t index) const;

    // Puts this metric in the next publishChanged(), changed or not, held or
    // not. A set published on its own clock marks its members and publishes:
    // one message with them and whatever else moved, and nothing of anyone
    // else's that did not.
    bool reportAt(size_t index);

    // What the birth says about a metric beside its value: engUnit (null or
    // "" for none), and the engLow/engHigh display range (low >= high for
    // none). Kept, and sent with the next birth - a host only reads them
    // there, so a change made after the birth shows at the next one.
    bool unitsAt(size_t index, const char* units);
    bool rangeAt(size_t index, double low, double high);

    // ANY OTHER PROPERTIES its birth carries - a description, a display
    // format, read-only, a key of the application's own - as the body of an
    // encoded PropertySet (mq_sparkplugEncodePropertySet), copied. They take
    // one of a metric's MQ_SP_MAX_PROPERTIES slots, after engUnit, Quality and
    // the range - with all of those there is no room left, so a metric with
    // units, a range and these puts its engUnit, engLow and engHigh in here
    // too (unitsAt() and rangeAt() unset). Null or 0 removes them. False for
    // an unknown index, or out of memory.
    bool propertiesAt(size_t index, const uint8_t* encoded, size_t length);

    // ITS QUALITY: MQ_SP_QUALITY_GOOD (192), _BAD (0) or _STALE (500), the
    // codes [tck-id-payloads-propertyset-quality-value-value] allows - any
    // other is refused. Every birth carries it; a change puts the metric in
    // the next data message (deadband or not, with the value it has now) with
    // a Quality property, and every data message carries one while it is not
    // Good - so a host that reads no Quality as Good, and one that keeps the
    // last it read, both see the same. Whether it changed.
    bool qualityAt(size_t index, int32_t quality);
    int32_t qualityOf(size_t index) const;

    // A VALUE WITH THE MOMENT IT WAS READ (UTC milliseconds; 0: none), its
    // quality with it. Every message that carries it - a birth above all,
    // which may come hours later - gives the metric that timestamp: the
    // specification's "time at which the value of a metric was captured".
    // Stamped with the birth's own time, a value read before the last one
    // looked newer than it, and a host that keeps the newest kept the old one.
    // A value given without a time (set(), setAt()) is what the program reads
    // now, scan after scan, and carries the time of the message it goes in.
    //
    // `isTransient` is Sparkplug's is_transient: of interest to a host, never
    // to be stored. It goes with the value in every message, a birth too,
    // until the next value; a change of it alone is news, whatever the
    // deadband says; and the replay window does not hold one, so it is never
    // sent again as history.
    //
    // Whether the value was TAKEN - changed or not. False when refused, as
    // setAt(), and nothing of it is.
    bool setTimedAt(size_t index, const MqttSparkplugValue& value, uint64_t timestamp,
                    int32_t quality = MQ_SP_QUALITY_GOOD, bool isTransient = false);
    // The timestamp its value was given with; 0 for none.
    uint64_t valueTimeAt(size_t index) const;
    bool isTransientAt(size_t index) const;

    // --- Devices ---

    bool addDevice(const char* deviceId);
    size_t deviceCount() const { return _deviceCount; }

    // A metric belonging to a device. Same alias space as the node's own.
    uint64_t declareFor(const char* deviceId, const char* name,
                        MqttSparkplugDataType type);
    uint64_t declareWritableFor(const char* deviceId, const char* name,
                                MqttSparkplugDataType type);

    // DBIRTH. [tck-id-message-flow-device-birth-publish-nbirth-wait] A device
    // can publish a DBIRTH only once an NBIRTH has been sent, so this is
    // deferred until the node has birthed rather than refused. A DBIRTH the
    // queue has no room for is owed the same way: the device is online only
    // once its DBIRTH is away, and poll() births an owed device - once, however
    // often this is called meanwhile. False only for an unknown device.
    bool deviceOnline(const char* deviceId);

    // DDEATH. [tck-id-operational-behavior-device-ddeath] Required when the
    // EDGE NODE loses contact with a device - not only when the node itself
    // dies. A DDEATH carries a sequence number, unlike an NDEATH.
    bool deviceOffline(const char* deviceId);

    bool deviceIsOnline(const char* deviceId) const;
    // Its number - what MqttSparkplugPoint::device holds - or -1.
    int deviceIndexOf(const char* deviceId) const { return findDeviceIndex(deviceId); }

    // --- Declarations changed while the node runs ---
    //
    // A device's metrics replaced, a device gone, the node's own metrics
    // redeclared - without ending the session: the same bdSeq, the same
    // connection. What the caller then publishes is the Sparkplug way to say
    // so: a device's DDEATH and a DBIRTH with its new metrics, or for the
    // node's own a rebirth (NBIRTH and every DBIRTH), as a host's Rebirth
    // asks.
    //
    // ALIASES ARE NEVER REUSED. A metric declared again takes the next one
    // from the node's one counter, so no host can read an alias of the old
    // declaration as the new one [tck-id-payloads-alias-uniqueness].
    //
    // INDICES MOVE: every metric after one removed moves down; look them up
    // again (indexOf()). What the replay window held of a metric removed is
    // let go, and counted (replayLost()).
    //
    // Removes every metric of the device (null or "": the node's own), and
    // keeps the device. Says how many went. Nothing is published: a born
    // device's metrics go only with its DDEATH (deviceOffline() first), the
    // node's own with a rebirth().
    size_t removeMetrics(const char* deviceId);
    // The device and its metrics: its DDEATH first, when it is online. False
    // for an unknown device.
    bool removeDevice(const char* deviceId);
    // Every Template definition, to be declared again before a rebirth().
    void removeTemplates();

    // --- Connecting ---

    bool connect();

    // MOVES THE NODE TO ANOTHER TRANSPORT - a settings change that needs a
    // different medium (plain to TLS, Wi-Fi to cellular, a new broker on a
    // board link). Every declaration, alias, device and the write queues stay;
    // the client keeps its counters. Whatever the old transport held is closed
    // without a death certificate of its own, so call disconnect() and let it
    // go first when the old broker should see one (with 5.0 the broker sends
    // the NDEATH Will on that DISCONNECT). The node is down until connect(),
    // which births again with the next bdSeq. The transport is the caller's,
    // as with the MqttTransport constructor: it is never re-pointed here.
    bool rebind(MqttTransport& transport);

    // Intentional. At 3.1.1 an NDEATH is published first
    // [tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt311];
    // at 5.0 the DISCONNECT carries reason 0x04 and the SERVER publishes it
    // [-disconnect-mqtt50]. The version decides, not the caller.
    void disconnect();

    void poll();

    // --- Values out ---

    bool set(const char* name, const MqttSparkplugValue& value);
    bool setFor(const char* deviceId, const char* name,
                const MqttSparkplugValue& value);

    // One NDATA per node and one DDATA per device carrying only what moved.
    // [tck-id-principles-rbe-recommended] is the report-by-exception
    // recommendation, and this is it.
    //
    // IT LOOKS ONLY AT WHAT WAS MARKED. A metric is marked when its value
    // changes (set(), setAt()), when a host's write is applied, and by
    // reportAt(); it stays marked while it differs from what was last
    // published - a move inside its deadband, a held metric - and leaves the
    // mark when it goes. So a call walks the metrics that moved, not all of
    // them: it walked every metric of the node once, and again for every
    // online device, on every call.
    bool publishChanged();

    // ONE MESSAGE A POLL, for a program that sets its values in many places.
    // Owes one publishChanged() to the next poll(): every part of the program
    // with something to say asks, and the node then sends ONE NDATA, and one
    // DDATA per online device, carrying everything that moved - where each
    // asking part used to send its own. Asking twice before the poll
    // is asking once.
    //
    // pollPublishes() counts the ones poll() has made, and pollPublishSent()
    // says whether the last of them went (publishChanged()'s answer). A caller
    // that asked keeps the count from when it asked; once the count has moved,
    // its message has been made and pollPublishSent() is its result.
    void publishAtPoll() { _publishOwed = true; }
    uint32_t pollPublishes() const { return _pollPublishes; }
    bool pollPublishSent() const { return _pollPublishSent; }

    // Every metric, changed or not. What a recipe download wants.
    bool publishAll();

    // VALUES OUTSIDE REPORT BY EXCEPTION, EACH WITH ITS OWN TIMESTAMP.
    //
    // For what must reach the host even when its value repeats - an event,
    // a day's total - and for store-and-forward. All the records belong to one
    // device, or all to the node; that is what the first one says.
    //
    // `historical` sets is_historical on every metric, and that is the
    // specification's store-and-forward: the host files each value at its
    // own timestamp and does NOT update the live tag. Not historical, each
    // value becomes the metric's live value and its last published one, as if
    // publishChanged() had sent it.
    //
    // False when not born, while a rebirth is pending, for a record naming a
    // metric of another device or a value of the wrong type, or when nothing
    // could be queued. Published at QoS 0 like every NDATA/DDATA, so delivery
    // is the broker's best effort: a caller that must not lose a record keeps
    // it until a probe sent after it is answered (proveNow()). The replay window
    // holds them too, unless replayKeepsHistory(false) says the caller does.
    bool publishRecords(const MqttSparkplugRecord* records, size_t count, bool historical);

    // WHETHER A VALUE IS NEWS, for a caller sending a run of a metric's values
    // through publishRecords() - several of the same metric, each with its own
    // timestamp - by the rules report by exception keeps: a value the same as
    // the one before it, or within the metric's deadband of it, is not; a
    // change of quality or of is_transient is, whatever the value. "The one
    // before it" is `previous` - the last of this metric the caller is already
    // sending - or, when null, the value last published. A metric never
    // published, or one a host wrote, is news.
    bool isNewsAfter(size_t index, const MqttSparkplugValue& value, int32_t quality,
                     const MqttSparkplugRecord* previous, bool isTransient = false) const;

    // The timestamp this node stamps a message with now: UTC milliseconds, or
    // uptime while no clock is set (see clockIsSet()).
    uint64_t timestamp() const { return utcNow(); }

    // Republish the whole birth sequence: NBIRTH at seq 0, then every online
    // device's DBIRTH. What a Node Control/Rebirth NCMD triggers, and callable
    // directly.
    bool rebirth();

    // --- How often a host can make this node rebirth ---
    //
    // A rebirth request is answered by the whole birth sequence - the largest
    // messages this node sends - and nothing stops a host, a misconfigured
    // second host, or anybody who can publish on NCMD from asking again and
    // again: each request was a full NBIRTH and every DBIRTH, on whatever link
    // the node had. So a request within this many milliseconds of the last
    // birth is NOT ignored - data stops at once, as
    // [tck-id-operational-behavior-data-commands-rebirth-action-1] requires -
    // but the birth that answers it waits until the time is up, and every
    // request in between is answered by that one birth (rebirthsHeld() counts
    // them). The first request after a quiet spell is answered immediately.
    // Zero answers every request with its own birth. rebirth() called by the
    // application is never held.
    void rebirthHoldoff(mq_time_t milliseconds) { _rebirthHoldoff = milliseconds; }
    mq_time_t rebirthHoldoff() const { return _rebirthHoldoff; }
    uint32_t rebirthsHeld() const { return _rebirthsHeld; }

    // --- The largest value a host may write ---
    //
    // Bytes, for a text, bytes, array, DataSet or Template metric; a longer
    // write is refused (TooLarge) before anything is copied. Default
    // MQ_SP_COMMAND_LIMIT: 4 kB on a board, 1 MB on a host.
    void commandLimit(size_t bytes) { _commandLimit = bytes; }
    size_t commandLimit() const { return _commandLimit; }

    // --- THE REPLAY WINDOW: what a dead link swallowed, sent again ---
    //
    // A cellular link can die without either end being told. Until the
    // keepalive notices - up to one and a half keepalive intervals - the node
    // is "born" and every NDATA it writes goes into a socket that leads
    // nowhere. Sparkplug data is QoS 0, so nothing says it was lost; and the
    // NBIRTH after the reconnect carries only current values. A tank that
    // filled and emptied in that minute never did, as far as the historian
    // knows.
    //
    // With a window, the node keeps the last `entries` values it published,
    // each with its point and its own timestamp, until it has PROOF the broker
    // has them: every so often (replayProbe(), half the keepalive by default)
    // while values are held, it sends one UNSUBSCRIBE for a filter it never
    // subscribed to, and the broker's UNSUBACK - on the same connection, after
    // everything written before it - proves every value published before the
    // probe arrived. Those are let go. If the session then ends WITHOUT the
    // node meaning it to (the link lost, not disconnect() or a host's offline
    // STATE), what is still held is published again after the next birth -
    // NBIRTH first, then each device's DBIRTH, then the held values, oldest
    // first, every one marked is_historical with the time it was first sent,
    // and only then the live data that waited behind them. A host files them
    // in its history and does not let them overwrite the live picture. Some
    // may have arrived the first time: a historian sees the same value at the
    // same timestamp twice, which is a duplicate, not a lie.
    //
    // This is the in-flight half of Sparkplug store and forward; the outage half - values recorded while the node
    // cannot publish at all - is MqttSparkplugHistory and publishRecords().
    //
    // OFF BY DEFAULT, on a host and a board: it changes what goes on the wire
    // after a reconnect, which a host should be ready for. `entries` of 40
    // bytes each, allocated here, once (mq_allocLarge: PSRAM first) - 64 is
    // 2.5 kB - and `maxAgeMs`, if not zero, drops anything older than that
    // when the time comes to send it. Numbers, booleans and dates only: a
    // text or other span value is not kept (replayLost() counts it). False,
    // and no window, without the memory. replayWindow(0) turns it off.
    bool replayWindow(size_t entries, uint32_t maxAgeMs = 0);
    size_t replayDepth() const { return _replayDepth; }
    // Held now, not yet proven delivered.
    size_t replayHeld() const { return _replayCount; }
    // Sent again after an unclean end.
    uint32_t replayed() const { return _replayedCount; }
    // Values the window could not keep: it was full, too old to send, a span,
    // or for a device that did not birth again.
    uint32_t replayLost() const { return _replayLost; }
    // How long the oldest value held has waited for its proof, ms (0: none
    // held). A link that keeps up proves within a second or two; one that
    // falls behind - slower than what is sent, or dead and not noticed yet -
    // lets it grow, so a caller can stop handing it more.
    mq_time_t replayOldestMs() const;
    // How long since a proof last came back (or since this session began):
    // a link that is slow still proves; one that is dead does not.
    mq_time_t replaySilentMs() const { return mq_elapsed(_replayProvedAt, mq_millis()); }
    // How long the probe on its way has waited for its answer (0: none on its
    // way) - the link's lag now, everything written before it ahead of it.
    // replayOldestMs() stops saying so once the window is full: its oldest
    // entries go to make room, and what is left is always young.
    mq_time_t replayProbeWaitingMs() const {
        return _replayProbeInFlight ? mq_elapsed(_replayProbedAt, mq_millis()) : 0;
    }
    // How often to prove delivery while values are held; 0 (the default)
    // means half the keepalive.
    void replayProbe(mq_time_t milliseconds) { _replayProbeEvery = milliseconds; }
    // ROOM AS THE VALUES FLOW. Full, the window doubles - up to `entries`,
    // never past it - rather than letting the oldest go; it needs what flows
    // between two proofs, which a node's declarations do not say (a node
    // that declares 4 metrics and gets 50,000 more from its devices sends
    // 10,000 values a second). 0, or no more than replayDepth(): it stays the
    // size replayWindow() made it. Memory that cannot be had stops the
    // growing; the oldest goes from then on, counted (replayLost()).
    // Half full, a proof goes at the next poll rather than waiting for
    // replayProbe()'s time: what is held is then bounded by the round trip,
    // and only a slow or dead link makes it grow.
    void replayGrowTo(size_t entries) { _replayGrowTo = entries; }
    size_t replayGrowTo() const { return _replayGrowTo; }
    // Whether the window holds what publishRecords() sends as history (it
    // does by default). A caller that keeps its own history until it is
    // proven - a server's outbox - says false: held by both, it went twice.
    void replayKeepsHistory(bool keep) { _replayHistory = keep; }
    // Prove it now, not at the next interval: before a goodbye, say, so what
    // the window holds is known delivered (replayHeld() goes to 0) or not.
    // False when there is nothing to prove, a probe is already on its way,
    // the node is not born on a connected link, or a replay is still going.
    bool replayProveNow();

    // PROOF FOR WHAT ITS CALLER SENT (history it keeps itself, say): a probe
    // sent now, window or not - false when one is on its way already, or the
    // node is not born on a connected link. probesSent() counts the probes
    // sent; probesProven() is the number of the last one answered on a link
    // still the same, with no rebirth since it was sent. So what was
    // published while probesSent() was N arrived once probesProven() passes
    // N. (A rebirth withdraws data still queued: a probe sent before it
    // proves nothing.)
    bool proveNow();
    uint32_t probesSent() const { return _probesSent; }
    uint32_t probesProven() const { return _probesProven; }

    // WHAT THE WINDOW HOLDS, OUTSIDE THE PROCESS. The window is memory; a
    // process killed, or a power cut, while the link was dead loses it - the
    // values it held never reach the host. Where there is a store (a server's
    // disk), `fn` is told each change, in order: a value held (its serial
    // number, metric, value, time and quality), a value let go, every value
    // let go. A store that keeps the held ones, and gives them back to
    // replayRestore() when the process starts again, carries the window
    // across the restart. Called from inside poll() and the publish calls;
    // nullptr stops it. Set after replayWindow(), which tells no one.
    void replayJournal(MqttSparkplugReplayFn fn, void* context) {
        _replayJournal = fn;
        _replayJournalContext = context;
    }
    // One value a journal kept, put back in the window as left by a session
    // that ended uncleanly: it goes after the next birth, as history, like
    // the rest. Oldest first, by serial; before connect(), with the metrics
    // declared. Not told to the journal again (it has it); later values are
    // numbered after it. False with no window, while born, for an index past
    // pointCount(), a value of another type or a span. Full, the oldest goes,
    // and the journal is told.
    bool replayRestore(uint64_t serial, size_t point, const MqttSparkplugValue& value,
                       uint64_t timestamp, int32_t quality);

    // --- Commands in. Callback AND pollable, because R4 ---

    void onCommand(MqttSparkplugCommandFn handler);
    void onCommand(MqttSparkplugCommandContextFn handler, void* context);

    // EVERY METRIC THAT WAS NOT APPLIED, one call each, with the reason in
    // command.outcome. Separate from onCommand() rather than folded into it,
    // so an application that acts on what its handler is given can never act
    // on a write the node refused. Between the two, every metric of every
    // NCMD and DCMD is seen exactly once - which is what a log, a test rig or
    // an audit trail wants. commandsRefused() still counts them.
    void onCommandRefused(MqttSparkplugCommandFn handler);
    void onCommandRefused(MqttSparkplugCommandContextFn handler, void* context);

    // The pollable half. Generated IEC code cannot register a lambda.
    //
    // A NODE metric. A command for a metric under a DEVICE (a DCMD) is held on
    // that device's metric and is reached with the ...For() pair - a name is
    // only unique within its device, so asking for it without one cannot be
    // answered. Before these existed a DCMD was applied, counted, and then
    // never handed to anyone.
    bool commandPending(const char* name) const;
    bool take(const char* name, MqttSparkplugValue& into);
    bool commandPendingFor(const char* deviceId, const char* name) const;
    bool takeFor(const char* deviceId, const char* name,
                 MqttSparkplugValue& into);

    // --- Knowing what is going on ---

    bool isConnected() const { return _client.isConnected(); }

    // True once the NBIRTH has gone. Not the same as isConnected(): a node
    // waiting on a primary host is connected and not born.
    bool isBorn() const { return _born; }

    uint8_t sequence() const { return _seq; }
    uint8_t birthDeathSequence() const { return _bdSeq; }

    // THE bdSeq ACROSS A RESTART. Every CONNECT moves bdSeq on by one, but a
    // node that starts again starts at zero: a gateway killed, a board that
    // rebooted, made two sessions in a row with the same number - and a host
    // matching a death to its birth by bdSeq could take the old session's
    // Will, arriving late, as the death of the new one. Keep
    // birthDeathSequence() somewhere that outlives the process (OpenPLC's
    // RETAIN memory, a file) whenever it changes, and give it back here
    // before connect(): the next CONNECT uses the number after it. False,
    // changing nothing, once this node has made a CONNECT.
    bool resumeBirthDeathSequence(uint8_t last) {
        if (_bdSeqUsed) return false;
        _bdSeq = last;
        _bdSeqUsed = true;
        return true;
    }

    const MqttStatus& status() const { return _client.status(); }
    const char* lastErrorText() const;

    // WHY A CONNECTED NODE HAS NOT BIRTHED, in an operator's words - or "" when
    // it has, or when it is not connected (lastErrorText() covers that).
    //
    // Connected-and-not-born is ordinary for a moment and a fault if it lasts,
    // and the two look identical on a panel unless somebody says which: waiting
    // for a primary host that is down, a broker that refused the subscription
    // the node needs to hear that host, or a birth certificate that would not
    // go. All three used to show as a healthy link with nothing to say.
    const char* waitingFor() const;
    MqttSparkplugError lastPayloadError() const { return _lastPayloadError; }

    // Commands refused because the metric was unknown or read-only. Counted
    // rather than dropped: a Host Application writing to the wrong name shows
    // up here and nowhere else.
    uint32_t commandsRefused() const { return _commandsRefused; }
    uint32_t commandsApplied() const { return _commandsApplied; }
    // Messages not sent because they were larger than the server's Maximum
    // Packet Size (its CONNACK, at 5.0): a birth among them leaves the node
    // unborn, and lastPayloadError() says Overflow.
    uint32_t tooLargeForServer() const { return _tooLargeForServer; }
    // Times the primary host's offline STATE made the node end its session to
    // try the NEXT server [tck-id-operational-behavior-primary-application-
    // state-with-multiple-servers-walk]. A node on a shared client cannot
    // choose the server itself: the client's owner watches this and moves on.
    uint32_t serverWalks() const { return _serverWalks; }

    // Births and deaths published, for a function block to show.
    uint32_t birthCount() const { return _birthCount; }
    // NBIRTHs alone: each starts a new picture, and withdraws the data still
    // queued under the old one (rebirth()).
    uint32_t nodeBirthCount() const { return _nodeBirthCount; }

    // The whole library, when this is not enough.
    MqttClient& client() { return _client; }

    // Built on a client somebody else owns.
    bool sharesClient() const { return _shared; }
private:
    struct Server {
        MQ_STRING(MQTT_CONFIG_HOST) host;
        uint16_t port = 0;
    };

    // --- TWO TABLES ---
    //
    // A metric is two records. MqttSparkplugPoint is what it IS - its name,
    // alias, units, range, deadband, write queue - read when it is declared,
    // when it births, when a host writes it, and when a moved value is
    // checked against its deadband. PointState is what a scan reads and
    // writes: the value, the one last published, and the marks that decide
    // whether it goes. 32 bytes, one cache line on an ESP32, where the old
    // single record spread those over five lines of 608 bytes in PSRAM.
    //
    // A text metric's value is in its MqttSparkplugPointText (kText): the
    // span does not fit in 8 bytes on a 64-bit host, and a text value is read
    // with its text anyway.
    struct PointState {
        // A number's or a Boolean's value as the bits differsFrom() compares
        // - a Float's four, a Boolean as 0 or 1, the rest all eight - so a
        // change is two integers that differ. 0 while null, and for a text
        // metric.
        uint64_t value = 0;
        uint64_t published = 0;
        // The next metric on its slot's change list, as index + 1; 0 ends it.
        uint32_t nextChanged = 0;
        int16_t device = -1;
        uint8_t type = 0;          // MqttSparkplugDataType
        uint8_t spare = 0;
        uint16_t flags = 0;
    };
    static constexpr uint16_t kValueNull = 1u << 0;
    static constexpr uint16_t kPublishedNull = 1u << 1;
    // What was last actually published is known, so publishChanged() can
    // tell. Not before the first birth.
    static constexpr uint16_t kEverPublished = 1u << 2;
    // A COMMANDED VALUE IS ALWAYS REPORTED BACK, deadband or not. Set when an
    // NCMD or DCMD writes the point (or reportAt() asks), cleared when it is
    // published. Without it a setpoint written 0.3 away from the last report,
    // under a 0.5 deadband, was never echoed - and the host, which watches for
    // the echo, decided the write had failed.
    static constexpr uint16_t kReportNext = 1u << 3;
    // HELD: reported only when asked (reportAt), in a birth, or by
    // publishAll() - never by publishChanged() just for having moved. See
    // holdAt().
    static constexpr uint16_t kHeld = 1u << 4;
    // A command has written it and the application has not taken it yet. The
    // pollable half of R4.
    static constexpr uint16_t kCommandPending = 1u << 5;
    // On its slot's change list.
    static constexpr uint16_t kListed = 1u << 6;
    // A deadband is set: only then is the cold record read for it.
    static constexpr uint16_t kDeadband = 1u << 7;
    // A span metric (text, bytes, array, dataset, template): its value is in
    // its MqttSparkplugPointText.
    static constexpr uint16_t kText = 1u << 8;
    // Its quality changed since it was last published (qualityAt()).
    static constexpr uint16_t kQualityOwed = 1u << 9;
    // Its value was given with the moment it belongs to: the metric's
    // valueTime, read only when a message carries it.
    static constexpr uint16_t kTimed = 1u << 10;
    // Its value is transient, and what was last published was (setTimedAt()).
    static constexpr uint16_t kTransient = 1u << 11;
    static constexpr uint16_t kPublishedTransient = 1u << 12;
    static bool transientOwed(uint16_t flags) {
        return ((flags & kTransient) != 0) != ((flags & kPublishedTransient) != 0);
    }

    // THE METRICS THAT MAY HAVE TO GO, one list a slot - the node's own, and
    // each device's - threaded through PointState::nextChanged. A metric is
    // put on when its value changes, a host writes it or reportAt() asks, and
    // stays on while it differs from what was last published (a move inside
    // its deadband, a held metric), so publishChanged() looks at those and
    // nothing else. In order of index unless `sorted` says otherwise.
    struct ChangeList {
        uint32_t head = 0;   // index + 1; 0 for an empty list
        uint32_t tail = 0;
        bool sorted = true;
    };

    struct Device {
        MQ_STRING(MQ_SP_MAX_ID) id;
        bool online = false;
        // Whether a DBIRTH is owed once the node births. deviceOnline() before
        // the node is born sets this rather than failing.
        bool wantsBirth = false;
        ChangeList changes;
    };

    // --- Session wiring ---
    void beginClient();
#if MQTT_LEAN
    void prepareWriteQueues();
#endif
    void applyConnectionConfig();
    bool publishBirth();
    bool publishDeviceBirth(Device& device);
    void deviceBirthRefused(bool refused);
    bool publishData(int16_t device, bool onlyChanged);
    // `awaited`: as MqttSparkplugHost::publishDeath - a shared client's
    // node stands down without the completion, and may be destroyed then.
    bool publishNodeDeath(bool awaited = true);
    uint8_t goodbyeReason() const;
    // The subscriptions in `which` (kSubscribe*); returns those still owed -
    // refused for a reason that may pass. One that cannot pass on this
    // connection (the broker has no wildcards) is recorded, not owed.
    static const uint8_t kSubscribeCommands = 1, kSubscribeDeviceCommands = 2,
                         kSubscribePrimaryState = 4, kSubscribeAllState = 8,
                         kSubscribeAll = 15;
    uint8_t subscribeCommands(uint8_t which = kSubscribeAll);

    void advanceServer();
    bool connectInFlight() const;
    void nextSequence();
    void endBirth();

    // --- Payload assembly ---
    bool buildPayload(MqttSparkplugPayload& payload, MqttSparkplugType type,
                      int16_t device, bool onlyChanged, bool includeBirthExtras);
    bool addPointMetric(MqttSparkplugPayload& payload, size_t index,
                        bool isBirth);
    bool sendPayload(MqttSparkplugType type, const char* deviceId,
                     const MqttSparkplugPayload& payload, uint8_t qos,
                     bool retain, bool asWill);

    // --- Inbound ---
    void handleMessage(const MqttMessage& message);
    void handleCommand(const MqttSparkplugTopicParts& parts,
                       const uint8_t* payload, size_t length);
    void handleState(const uint8_t* payload, size_t length);
    void deliverCommand(MqttSparkplugCommand& command);
    void refuseCommand(const char* device, const char* name, uint64_t alias,
                       const MqttSparkplugValue& value,
                       MqttSparkplugCommandOutcome outcome);

    int findPointIndex(const char* name, int16_t device) const;
    void indexPoint(size_t index);
    int findPointByAlias(uint64_t alias) const;
    int findDeviceIndex(const char* deviceId) const;

    uint64_t declareInternal(const char* name, MqttSparkplugDataType type,
                             int16_t device, bool writable,
                             const char* units, int32_t quality);

    // The registry grows as metrics are declared - see metricLimit().
    bool growPoints(size_t wanted);

    // Whether a point is "changed" for report by exception: its value differs
    // from the one last published by more than its deadband.
    bool pointChanged(size_t index) const;
    // Whether `value` is past the metric's deadband from `reference`: always,
    // without a deadband or for what a deadband cannot measure.
    bool pastDeadband(size_t index, const MqttSparkplugValue& value,
                      const MqttSparkplugValue& reference) const;
    // Whether it must stay on its change list: never published, a report
    // owed, or a value other than the one last published.
    bool pointOwed(size_t index) const;

    // --- The two tables (see TWO TABLES) ---
    MqttSparkplugValue stateValue(size_t index) const;
    MqttSparkplugValue publishedValue(size_t index) const;
    // A value into the state table as it is: a text value's span kept. With
    // no time of its own and not transient, until stampValue() says.
    bool storeValue(size_t index, const MqttSparkplugValue& value);
    void stampValue(size_t index, uint64_t timestamp, bool isTransient);
    // A host's value: its text copied into the metric's own storage first.
    void storeCommand(size_t index, const MqttSparkplugValue& value);
    // The value becomes what was last published; the report owed is paid.
    void markPublished(size_t index);
    // The declared type wins; whether the value changed, in `changed`.
    bool putValue(size_t index, const MqttSparkplugValue& value, bool& changed);

    ChangeList& changesOf(int16_t device);
    void markChanged(size_t index);
    void sortChanges(ChangeList& list);
    // After a message (`published`: the changed ones went) or a look that
    // found nothing to send: what still differs stays, the rest leaves.
    void settleChanges(ChangeList& list, bool published);
    // A birth carried them all: the list is empty.
    void forgetChanges(ChangeList& list);

    bool makeQueue(size_t index);
    static void freeQueue(MqttSparkplugWriteQueue* queue);
    static void freeText(MqttSparkplugPointText* text);
    static void freeProperties(MqttSparkplugBytes* properties);

    // publishAtPoll(), paid.
    void publishOwed();

    // The payloads, the encode buffer and the client's transmit buffer, sized
    // to this node's birth certificate. Called by connect(), before the client
    // exists the first time, and before every birth.
    bool sizeBuffers();
    bool ensureScratch(size_t bytes);

    // A host's write to a point: the latest value, or one more in its queue.
    void acceptWrite(size_t index, const MqttSparkplugValue& value);

    static void deathTrampoline(void* context, MqttResult result,
                                uint16_t packetId);
    static void stateSubscribed(void* context, MqttResult result, uint16_t packetId);
    static void commandSubscribed(void* context, MqttResult result, uint16_t packetId);
    static void replayProbed(void* context, MqttResult result, uint16_t packetId);
    bool sendProbe();

    // --- The replay window ---
    struct ReplayEntry {
        uint64_t bits = 0;
        uint64_t timestamp = 0;
        uint64_t serial = 0;
        uint32_t point = 0;
        uint16_t epoch = 0;
        uint8_t isNull = 0;
        uint8_t spare = 0;
        int32_t quality = MQ_SP_QUALITY_GOOD;
        uint32_t heldAt = 0;        // mq_millis() when it was held (sent), for replayOldestMs()
    };
    void replayRecord(const MqttSparkplugPayload& payload, int16_t device);
    void replayKeep(size_t point, const MqttSparkplugValue& value,
                    uint64_t timestamp, int32_t quality);
    // The front entry let go, the journal told.
    void replayDropFront();
    // Full: doubled, up to replayGrowTo(); false when it may not or cannot.
    bool replayGrow();
    // Told to replayJournal(), if it is set.
    void replayTell(MqttSparkplugReplayEvent event, const ReplayEntry* entry);
    // The metrics `removed` marks gone, the rest moved down (removeMetrics()).
    void compactPoints(const uint8_t* removed);
    void rebuildPointIndex();
    void replayService();
    bool replayFlush();
    void replayForget();
    void withdrawData();
    // --- The client's events, as a layer on it (MqttClientHook) ---
    void prepareConnect(MqttConnectionConfig& connection) override;
    void sessionEstablished(bool sessionPresent) override;
    void stateChanged(MqttState state, MqttResult reason) override;
    bool message(const MqttMessage& message) override;

    // The numbers a new session starts with: bdSeq onwards, seq from zero.
    void nextSession();
    // Ends this session so the next one births afresh: the NDEATH, then a new
    // CONNECT - the node's own, or a restart of a shared client.
    void cycleSession();
    bool startShared();
    void restartShared(uint8_t reasonCode);
    // The client: the node's own, or a shared one (see the constructor).
    MqttClient _ownClient;
    MqttClient& _client;
    bool _shared = false;

    // The node wants to be online: connect() until disconnect().
    bool _active = false;
    // The CONNECT that opened this session carried the node's Will.
    bool _willArmed = false;
    // A shared client must restart, from poll(): the session came up without
    // the Will, or the birth certificate outgrew the transmit buffer.
    bool _restartOwed = false;
    // Another layer owns the shared client's Will.
    bool _willRefused = false;
    // A shared session to end from poll(): the primary host went offline, or
    // came back as a new session (cycleSession); the 3.1.1 NDEATH concluded.
    bool _cycleOwed = false;
    bool _restartAfterDeath = false;
    MqttOwnedTransport _net;
    bool _begun = false;

    MqttConnectionConfig _connection;
    MqttClientConfig _behaviour;

    MQ_STRING(MQ_SP_MAX_ID) _group;
    MQ_STRING(MQ_SP_MAX_ID) _node;

    Server _servers[MQ_SP_MAX_SERVERS];
    size_t _serverCount = 0;
    size_t _serverIndex = 0;
    bool _retargetOwed = false;   // applyConnectionConfig() during an attempt

    MQ_STRING(MQ_SP_MAX_TOPIC) _primaryHostId;
    bool _primaryHostOnline = false;

    // The last online=true timestamp seen from the primary host.
    //
    // THIS FIELD IS THE WHOLE OF [tck-id-operational-behavior-edge-node-
    // termination-host-offline-timestamp], and it is the subtlest requirement
    // in the specification. An offline STATE is only believed if its timestamp
    // is at or after this: an OLD host death certificate can be delivered after
    // a new host session is already up, and a node that believed it would tear
    // itself down every time the host reconnected.
    uint64_t _primaryHostOnlineAt = 0;
    bool _sawPrimaryHostOnline = false;

    // The last STATE timestamp accepted as current, of EITHER kind.
    //
    // A SEPARATE FIELD FROM _primaryHostOnlineAt ABOVE, and the difference is
    // not an oversight. The specification states two comparisons and they have
    // different right-hand sides:
    //
    //   [tck-id-message-flow-edge-node-birth-publish-phid-wait-timestamp]
    //   deciding the host IS online compares against "the previous STATE
    //   message timestamp value" - any STATE message, online or offline.
    //
    //   [tck-id-operational-behavior-edge-node-termination-host-offline]
    //   deciding to leave the session compares against "the previous ONLINE
    //   STATE message timestamp value" - only an online one.
    //
    // One field cannot serve both. This is the first; _primaryHostOnlineAt is
    // the second.
    uint64_t _lastStateAt = 0;
    bool _sawState = false;

    // Allocated (mq_allocLarge, so in PSRAM where there is some) and grown as
    // metrics are declared. A node with five metrics pays for five. Two
    // tables, one entry each a metric: see TWO TABLES. The state table starts
    // on a 32-byte boundary, so each entry is one cache line on an ESP32;
    // _stateBlock is the allocation it is in.
    MqttSparkplugPoint* _points = nullptr;
    PointState* _state = nullptr;
    void* _stateBlock = nullptr;
    ChangeList _nodeChanges;
    size_t _pointCount = 0;
    size_t _pointCapacity = 0;
    // NAME TO INDEX, for findPointIndex(): open addressing on the name and
    // device, each slot a point's index + 1 (0 empty), at most half full, and
    // grown with the points. Declaring used to search every metric declared
    // before it, so a thousand-metric program made half a million name
    // compares in its first scan. Null (0 slots) when it could not be had, and
    // then the search is the plain one.
    uint32_t* _pointIndex = nullptr;
    size_t _pointSlots = 0;
    size_t _metricLimit = 0;   // 0: the platform's default, metricLimit()
    size_t _writeDepth = 0;    // queueWrites(); 0 = the latest write wins
    bool _applyWrites = true;  // applyWrites()
    uint32_t _writesLost = 0;
    uint64_t _nextAlias = 1;

    MqttGrowList<Device> _devices;

    // The template definitions, published in the NBIRTH after the node's
    // metrics. Few, and read only at a birth or when an instance is set.
    struct TemplateDefinition {
        MQ_STRING(MQ_SP_POINT_NAME) name;
        MqttSparkplugBytes bytes;
        uint64_t alias = 0;
    };
    MqttGrowList<TemplateDefinition> _templates;
    size_t _templateCount = 0;
    int findTemplate(const uint8_t* name, size_t length) const;
    // Not a Template, or an instance of a definition declared here.
    bool knownInstance(const MqttSparkplugValue& value) const;
    bool _outOfMemory = false;
    size_t _deviceCount = 0;

    // [tck-id-topics-nbirth-bdseq-increment] The bdSeq number MUST start at
    // zero and increment by one on each new MQTT CONNECT.
    uint8_t _bdSeq = 0;
    bool _bdSeqUsed = false;

    // [tck-id-topics-nbirth-seq-num] 0 in the NBIRTH, then +1 per message.
    uint8_t _seq = 0;

    bool _born = false;
    bool _aliasesEnabled = true;

    // publishAtPoll(): owed, how many poll() has made, and the last answer.
    bool _publishOwed = false;
    bool _pollPublishSent = false;
    uint32_t _pollPublishes = 0;

    // OWED, AND RETRIED - not attempted once and forgotten.
    //
    // A birth that failed (queue full, a payload too large) or a subscription
    // the client refused locally used to be tried exactly once, at the moment
    // that triggered it. The node then sat connected and unborn for the life of
    // the session: a further online STATE changed nothing because the host was
    // already "online", and nothing else would ever try again. poll() now
    // retries both, no more than once a second.
    bool _birthOwed = false;
    // WHICH subscriptions are owed, one bit each (kSubscribe*): retrying all
    // of them when one was refused re-subscribed the rest once a second for
    // the whole session, and the broker re-sent the retained STATE each time.
    uint8_t _subscriptionsOwed = 0;
    mq_time_t _owedTriedAt = 0;

    // AN OWED DBIRTH WAITS between tries. A DBIRTH refused for want of queue
    // room was rebuilt - every metric of the device - and refused again on
    // every poll, which is every PLC scan, for as long as the queue stayed
    // full. Now, like the owed NBIRTH, no more than once a second.
    bool _deviceBirthWaiting = false;
    mq_time_t _deviceBirthTriedAt = 0;

    // A SUBACK refusal is the broker's answer, not ours, and retrying it would
    // only be refused again - so it is recorded for waitingFor() to report.
    // Topic-specific because "the broker refused the STATE subscription" sends
    // an engineer to the ACL; "something failed" sends them nowhere.
    // WHAT THE PRIMARY HOST HAS SAID, for waitingFor() to report. "Waiting
    // for the host" covers three different faults - its STATE never reached
    // us, it says offline, or what arrived was older than what we had - and
    // each one sends an engineer somewhere different.
    uint32_t _stateMessages = 0;
    uint32_t _stateStale = 0;
    bool _lastStateOnline = false;

    // rebirthOnHostOnline(): a host's live online STATE owes a rebirth, at
    // most one a second.
    bool _rebirthOnHostOnline = false;
    bool _hostRebirthOwed = false;
    uint32_t _hostRebirthAt = 0;
    uint32_t _hostRebirths = 0;

    MqttResult _stateSubscribeRefused = MqttResult::Ok;
    MqttResult _commandSubscribeRefused = MqttResult::Ok;
    mutable char _waitText[160];

    // A 3.1.1 disconnect is TWO steps and they must not be reordered.
    //
    // [tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt311] says
    // the NDEATH must reach the server BEFORE the DISCONNECT packet, because a
    // DISCONNECT tells the server not to publish the Will. publishSeries()
    // QUEUES, so sending the DISCONNECT on the next line discarded the death
    // certificate - a conformance failure that looked like a clean shutdown.
    // So the publish carries a completion handler and the DISCONNECT goes when
    // the PUBACK arrives.
    bool _disconnectAfterDeath = false;

    // When the death certificate was asked for, so the deferred disconnect
    // above it has a bound. disconnect() has to mean disconnect even if the
    // acknowledgement never arrives.
    mq_time_t _deathAskedAt = 0;

    // A valid offline STATE means DISCONNECT AND GO SOMEWHERE ELSE, and the
    // second half needs driving.
    //
    // [tck-id-operational-behavior-edge-node-termination-host-offline-reconnect]
    // "it MUST attempt to connect to the NEXT MQTT Server in its connection
    // list to start the session establishment procedure over again."
    //
    // The client's own autoReconnect does not cover this: our disconnect is
    // INTENTIONAL, and an intentional disconnect concludes as Cancelled, which
    // the reconnect path deliberately does not retry - otherwise disconnect()
    // would not mean disconnect. So the node reconnects itself, and this flag
    // is how poll() knows to.
    //
    // Found by the Eclipse TCK's PrimaryHostTest, which watched the node go
    // offline and never come back.
    bool _reconnectAfterOffline = false;

    // A REBIRTH MEANS STOP TALKING FIRST.
    //
    // [tck-id-operational-behavior-data-commands-rebirth-action-1] "When an
    // Edge Node receives a Rebirth Request, it MUST IMMEDIATELY STOP SENDING
    // DATA MESSAGES." Only then -action-2: "it MUST send a complete BIRTH
    // sequence".
    //
    // Which is not automatic, because publishSeries() QUEUES. A data message
    // accepted a moment before the request arrives is already in the send
    // queue and drains after the NBIRTH, so the far end sees data between the
    // request and the birth. The Eclipse TCK's ReceiveCommandTest is what
    // noticed.
    //
    // So: this goes true the instant a rebirth request is seen, and no data is
    // accepted until the birth sequence has been acknowledged as sent. It
    // cannot retract what is already queued - nothing can - but it stops the
    // node adding to it, which is what "immediately stop" means for a layer
    // that does not own the queue.
    bool _rebirthPending = false;

    // rebirthHoldoff(): when the last birth went, and whether a request is
    // waiting for the holdoff to pass.
    mq_time_t _rebirthHoldoff = MQ_SP_REBIRTH_HOLDOFF;
    mq_time_t _lastBirthAt = 0;
    bool _rebirthDeferred = false;
    uint32_t _rebirthsHeld = 0;
    size_t _commandLimit = MQ_SP_COMMAND_LIMIT;

    // The replay window (replayWindow()), a ring of _replayDepth entries.
    ReplayEntry* _replay = nullptr;
    size_t _replayDepth = 0;
    size_t _replayGrowTo = 0;       // replayGrowTo()
    bool _replayProbeSoon = false;  // half full: a proof at the next poll
    mq_time_t _replayProvedAt = 0;  // a proof last came back (replaySilentMs())
    uint32_t _probesSent = 0;       // probesSent()
    uint32_t _probeNumber = 0;      // the one on its way
    uint32_t _probesProven = 0;     // probesProven()
    bool _probeVoid = false;        // the probe on its way proves nothing (a rebirth since)
    size_t _replayFirst = 0;
    size_t _replayCount = 0;
    uint32_t _replayMaxAge = 0;
    mq_time_t _replayProbeEvery = 0;
    mq_time_t _replayProbedAt = 0;
    uint16_t _replayEpoch = 0;      // the probe new entries wait for
    bool _replayProbeInFlight = false;
    bool _replayCarried = false;    // the last session ended uncleanly
    bool _replayOwed = false;       // the held entries go after this birth
    size_t _replayOwedCount = 0;    // ... this many, at the front of the ring
    mq_time_t _replayOwedAt = 0;
    uint32_t _replayedCount = 0;
    uint32_t _replayLost = 0;
    uint64_t _replaySerial = 1;     // the next entry's
    bool _replayHistory = true;     // replayKeepsHistory()
    MqttSparkplugReplayFn _replayJournal = nullptr;
    void* _replayJournalContext = nullptr;

    // The wall clock. `_epochAtBoot` is UTC milliseconds at the moment
    // mq_millis() read `_epochSetAt`, so now() is a subtraction away.
    // Mutable: utcNow() moves the anchor forward as it reads it, so the
    // 32-bit millisecond counter's wrap never reaches the sum (see utcNow()).
    mutable uint64_t _epochAtBoot = 0;
    mutable mq_time_t _epochSetAt = 0;
    bool _epochSet = false;

    // UTC milliseconds now, for a payload timestamp.
    uint64_t utcNow() const;

    MqttSparkplugError _lastPayloadError = MqttSparkplugError::None;
    uint32_t _commandsRefused = 0;
    uint32_t _commandsApplied = 0;
    uint32_t _birthCount = 0;
    uint32_t _nodeBirthCount = 0;

    uint32_t _tooLargeForServer = 0;
    uint32_t _serverWalks = 0;
    MqttSparkplugCommandFn _commandHandler = nullptr;
    MqttSparkplugCommandContextFn _commandContextHandler = nullptr;
    void* _commandContext = nullptr;
    MqttSparkplugCommandFn _refusedHandler = nullptr;
    MqttSparkplugCommandContextFn _refusedContextHandler = nullptr;
    void* _refusedContext = nullptr;

    // The Will bytes have to survive from before the CONNECT until the server
    // uses them, so they are held here rather than built on the stack.
    MQ_BYTES(MQ_SP_WILL_BYTES) _willBytes;

    // One scratch buffer for outbound payloads, grown to the largest message
    // this node has had to encode - which is its birth certificate, sized
    // exactly by sizeBuffers() before the first one goes. It was a fixed
    // 120 bytes a metric inside the node, which is a guess, and a guess that
    // was 4 kB of internal RAM on every board.
    uint8_t* _scratch = nullptr;
    size_t _scratchSize = 0;

    // One decode payload, reused, sized for a command that writes every
    // writable metric at once. A member rather than a stack local because it
    // carries its own name arena.
    MqttSparkplugPayload _inbound{(size_t)0, (size_t)0};

    // Assembled outbound payload, sized to the birth certificate.
    MqttSparkplugPayload _outbound{(size_t)0, (size_t)0};

    char _topic[MQ_SP_MAX_TOPIC];
};
