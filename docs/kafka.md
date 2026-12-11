# The Kafka pipe

`modbee-mqtt serve` can pass MQTT messages to Apache Kafka and Kafka records back to
MQTT, **untouched**. The payload bytes are the record's value. The MQTT topic,
QoS, retain flag and every MQTT 5 property can travel as Kafka headers. A
message that goes MQTT → Kafka → MQTT comes back as the identical message.

There is no transformation, no schema registry and no scripting. Sparkplug B is
MQTT to the pipe: topic and protobuf bytes go through as they are.

```
 MQTT clients ──MQTT──► modbee-mqtt serve ══ mqtt-to-kafka ══► Kafka topics
                        (one broker   ◄═ kafka-to-mqtt ══
                         per core)
```

It needs a build with librdkafka (2.x) installed; `modbee-mqtt serve --help` and the
first line it prints say whether the pipe is in. Everything else is
`modbee.yaml` - or the command line and the Application API, while it runs
([below](#changing-it-while-it-runs)):

```bash
modbee-mqtt check -C modbee.yaml      # every problem, with its line; exit 0 if it would load
modbee-mqtt serve -C modbee.yaml      # flags given as well override the file
```

---

**Writing an app that uses this?** [kafka-apps.md](kafka-apps.md) is the
step-by-step guide: what a record from your devices looks like, how to send
them commands, and a working Node.js app.

## Running it in Docker

The image `ghcr.io/mod-bee/modbee-mqtt` has the pipe built in.
`docker/compose.yml` runs it beside a single Kafka node to try it.
The `*-kafka` folders of [`docker/examples/`](../docker/examples) run modbee
and Kafka together on a server - on your own network, or on the internet behind
Traefik or Nginx Proxy Manager - with nothing to set up but passwords and a
domain name.
[docker.md](docker.md) walks through each, through connecting your own
programs to that Kafka, and through using a Nginx Proxy Manager you already
have.

```bash
docker compose -f docker/compose.yml up -d
modbee-mqtt pub -t plant/tank-01/level -m 4.25 -q 1     # the PUBACK means Kafka has it
```

---

## A complete example

```yaml
broker:
  port: 1883
  shards: 0                # one per CPU it may use (a container's limit counts)
  max-connections: 200000

metrics:
  port: 9464               # Prometheus: http://host:9464/metrics

kafka:
  clusters:
    - id: main
      bootstrap-servers: [kafka-1:9092, kafka-2:9092]
      tls: { ca: /certs/kafka-ca.pem }
      authentication:
        mechanism: scram-sha512
        username: modbee
        password-file: /run/secrets/kafka-password

  mqtt-to-kafka:
    - id: sparkplug
      mqtt-topic-filters: ["spBv1.0/#"]
      kafka-topic: mqtt-sparkplug
      key: "${MQTT_TOPIC_LEVEL_1}/${MQTT_TOPIC_LEVEL_3}"   # group/node: one node, one partition
      headers: all

    - id: telemetry
      mqtt-topic-filters: ["plant/+/data/#"]
      kafka-topic: mqtt-telemetry

  kafka-to-mqtt:
    - id: commands
      kafka-topics: [mqtt-commands]
      mqtt-topic: "plant/${KAFKA_KEY}/cmd"
      qos: 1
```

With one cluster, a mapping's `cluster:` can be left out.

---

## What an acknowledgement means

This is the part to read before relying on the pipe.

| The publisher sent | It is told | When |
| --- | --- | --- |
| QoS 1 or 2, to a topic a mapping takes | **Success** | Once **Kafka** has acknowledged the record, at the mapping's `kafka-acks`. Not before. |
| … while Kafka cannot be reached | Nothing yet | The record is kept and sent again once Kafka is back ([below](#when-kafka-is-down)); the acknowledgement waits for it. |
| … and Kafka refused it for good (not allowed, no such topic, a login or certificate it will not take) | **`0x97` Quota exceeded** | When the producer gives up (`message.timeout.ms`, 30 s by default). |
| … and there is no room left to keep it while Kafka is down | **`0x97`** | At once. |
| … and the producer's queue is full | **`0x97`** | At once. A full queue is backpressure, and it is answered, not waited out. |
| … and the record is larger than `max-record-bytes` | **`0x83`** | At once. Never sent, never truncated. |
| QoS 0 | Nothing (QoS 0 has no answer) | The record is still sent - kept and sent again through an outage like any other - and its outcome counted. |
| QoS 1/2 to a mapping with `acknowledge: routed` | Success | As soon as the record is handed to the producer, without waiting for Kafka. |

- **A Kafka refusal decides the answer**, even when MQTT subscribers received
  the message. Telling the publisher "success" for a message that is missing
  from Kafka would make the loss invisible.
- **`0x10` No matching subscribers is never sent** when a mapping took the
  message. The data reached Kafka; the publisher is told success.
- **MQTT 3.1.1 has no reason codes on PUBACK.** A 3.1.1 publisher is
  acknowledged anyway, and the refusal is only counted in the metrics.
- **While Kafka is slow, publishers slow down.** A held acknowledgement holds
  one of the client's in-flight slots (its Receive Maximum), so a client that
  keeps publishing fills its own window and waits. Nothing is dropped
  silently on the way.

Tested by stopping Kafka for 12 seconds in the middle of a 3,000-message run:
every message acknowledged with success was in Kafka afterwards, exactly once.

### When Kafka is down

A message the server took for Kafka is not lost to a Kafka outage, at any
QoS. A record whose delivery fails for a reason that passes - Kafka stopped
or unreachable, a timeout, a partition between leaders, Kafka out of
replicas or storage for a moment - is **kept**, in order, and sent again
once Kafka answers. It is counted in `retried_total`, not `failed_total`.
While any are kept, newer records for the same cluster wait behind them, so
each key's records reach Kafka in the order they were published. A kept
record keeps its own time (the record's timestamp is when it was
published, not when it was finally sent).

- **What counts as failed** is only what sending again cannot fix: a
  record Kafka will not take (too large, not allowed, no such topic), a
  login or certificate it refuses, and a record there was no room to keep.
- **How much is kept**: the producer's own allowance, shared -
  `queue.buffering.max.messages` (100,000) and `queue.buffering.max.kbytes`
  (64 MB) per producer (one per shard and cluster), in memory. What waits in
  the producer and what is kept together never exceed it. Past it a new
  record is refused at once - counted as failed and queue full, a QoS 1/2
  publisher told `0x97` - and nothing already kept is dropped for it. Raise
  them under `properties:` for longer outages at a higher rate.
- **`message.timeout.ms`** (30 s) is now how long one attempt waits, not
  how long a record lives: a record that times out while Kafka is down is
  kept and tried again. The server keeps this timeout itself, not
  librdkafka: when a record has waited that long while Kafka took none of
  its topic's records, every record the producer has not yet sent is kept
  with it, so a newer record of a key never reaches Kafka ahead of an older
  one sent again - not even when Kafka comes back between their timeouts. A
  record waiting its turn behind a backlog Kafka is taking does not time out.
- **QoS 1 and 2**: the acknowledgement waits until Kafka has the record. A
  publisher that keeps publishing fills its in-flight window and waits, as
  for a slow Kafka.
- **Only in memory**: a server stopped while records are kept does not send
  them (it says how many in its log, and counts them as failed). For
  messages that must survive a restart of the server too, use a Kafka
  connection with store and forward ([below](#kafka-as-a-connections-link)).
- **At least once**: a record whose send was cut off mid-way may already be
  in Kafka when it is sent again, so a consumer can see it twice.
- **Seen from outside**: `/metrics` `modbee_kafka_mqtt_to_kafka_retried_total`
  and `modbee_kafka_mqtt_to_kafka_held`, `/health` `retried` and `holding`
  (with a reason while any are kept), and a log line when records are first
  kept and when they are sent again.

Tested by stopping Kafka for 15 seconds, five times `message.timeout.ms`,
under a steady 400 QoS 0 and 50 QoS 1 messages a second: every message in
Kafka afterwards, each key's in order, none refused, `failed_total` 0.

Idempotence (`enable.idempotence`) is on for a cluster whenever every one of
its mappings uses `kafka-acks: all`, the default. A retried send is then never
written twice, and retries never reorder a partition. Setting a mapping to
`one` or `zero` turns it off for that cluster, and with it that promise: a
send librdkafka retries by itself may then be written twice or out of order.

---

## MQTT → Kafka: the record

- **Value:** the MQTT payload, byte for byte.
- **Key** (`key:`):

  | `key:` | The key | Keeps in order |
  | --- | --- | --- |
  | `topic` (default) | The MQTT topic | Each topic's messages |
  | `clientid` | The publisher's client identifier; no key for a message that came from Kafka | Each device's messages, across all its topics |
  | `none` | No key | Nothing; records spread over partitions |
  | a template | e.g. `"${MQTT_TOPIC_LEVEL_1}/${MQTT_TOPIC_LEVEL_3}"` | Whatever the template groups |

  Templates may use `${MQTT_TOPIC}`, `${MQTT_CLIENTID}` and
  `${MQTT_TOPIC_LEVEL_n}` (levels counted from 0). Partitioning is murmur2,
  the Java client's, so a key lands on the same partition whichever client
  wrote it. `partition-strategy: uniform` ignores the key for partitioning.

  For **one mapping that carries everything** (`mqtt-topic-filters: ["#"]`),
  `clientid` is the one to choose: it keeps the order MQTT itself promises,
  each publisher's messages as it sent them, which `topic` does not once one
  device publishes on several topics. The `docker/examples` ship this way. The
  topic is then read from the `mqtt-topic` header (`headers: all`).

- **Headers** (`headers:`): none by default. `headers: all` writes every one
  below; a list writes the ones named, and `name: value` entries add fixed
  headers.

  | Header | Value |
  | --- | --- |
  | `mqtt-topic` | The topic |
  | `mqtt-qos` | `0`, `1` or `2` |
  | `mqtt-retain` | `true` or `false` |
  | `mqtt-clientid` | The publisher. A Will carries the client id of the session it belonged to. Absent only for a message that came from Kafka, or one the broker publishes itself (its replies to admin and provisioning requests) |
  | `mqtt-username` | The login the publisher connected with, as the broker checked it - so a reader knows whose message it is without trusting the payload or the topic. For a device that logged in by its client certificate it is the login the certificate named ([logins.md](logins.md#logging-in-with-a-certificate)), not whatever user name the CONNECT carried. A Will carries its session's. Absent without a login, and for the same messages as `mqtt-clientid` |
  | `mqtt-content-type` | MQTT 5 Content Type, if present |
  | `mqtt-correlation-data` | MQTT 5 Correlation Data, raw bytes, if present |
  | `mqtt-payload-format-indicator` | `0` or `1`, if present |
  | `mqtt-response-topic` | MQTT 5 Response Topic, if present |
  | `mqtt-message-expiry-interval` | Seconds, if present |
  | `mqtt-user-properties` | Each MQTT 5 user property as a header of its own name, in order, repeats kept. A property whose name starts `mqtt-` is written as `mqtt-user-property-<name>`, so it cannot be mistaken for one of these. |

  The packet identifier, DUP flag, topic alias and subscription identifiers
  are not headers: they belong to one hop of one connection, not to the
  message.

### The envelope: one MQTT message, one Kafka record

`headers: all` is **the envelope**, and it is a contract: every part of modbee
that puts MQTT into Kafka or takes it out - the pipe, a [connection whose link
is Kafka](#kafka-as-a-connections-link), and `modbee-mqtt pub|sub|req --kafka` -
reads and writes exactly this, from one piece of code (`server/kafka/KafkaEnvelope`).

- The value is the payload, untouched: binary, empty, whatever it was.
- The headers are the table above, plus **`mqtt-envelope: 1`**, the version of
  this contract. A connection over Kafka also writes **`mqtt-link`**: its
  consumer group, so it never reads its own records back.
- Every property survives the round trip: correlation data as raw bytes, user
  properties in order with their repeats, a payload format indicator, an
  expiry (what is left of it, as MQTT forwards it), an empty payload, the
  retain flag. Tested in `internal/test/test_kafka_link.cpp`.
- **Versions.** A reader refuses a record whose `mqtt-envelope` is a version
  it does not know - counted as `invalid`, not guessed at. A record with no
  `mqtt-envelope` at all (written by another producer, or before the header
  existed) is read as version 1. The version goes up only when a header's
  meaning changes; adding a header does not change it.
- **Not in it**, deliberately: the packet identifier, DUP, a topic alias,
  subscription identifiers - one hop's, not the message's.

- **Each message is produced once**, by the broker it was published on,
  however many shards there are.

---

## Kafka → MQTT

```yaml
  kafka-to-mqtt:
    - id: commands
      kafka-topics: [mqtt-commands]          # or kafka-topic-pattern: "^plant\\..*"
      mqtt-topic: "plant/${KAFKA_KEY}/cmd"   # or a list: one message per topic
      qos: 1                                 # default 1
      retain: false
      max-age: 60                            # seconds; an older record is dropped (0: never)
      stall-after: 30                        # seconds without reading what waits: stalled
      when-full: drop                        # or wait: see "When the broker cannot take it"
      properties:
        content-type: application/json
        user-properties: [{origin: kafka}]
```

- **`mqtt-topic`** defaults to `${KAFKA_TOPIC}`. `${KAFKA_KEY}` is the record's
  key. A record that makes an invalid MQTT topic is skipped and counted
  (`invalid`) - and so is one that makes a topic starting with `$`: those are
  the server's own (`$modbee/admin/request`, `$modbee/events/...`), and
  writing to a Kafka topic must not be a way to send the broker admin
  requests or forge events.
- **`from-headers: true`** takes the topic, QoS, retain flag and properties
  from the `mqtt-*` headers a `headers: all` mapping wrote, and every other
  header becomes a user property. The message republished is the one that was
  produced.
- **Consumer groups:** one per mapping, `modbee-<id>-group` unless
  `consumer-group:` says otherwise. Several `modbee-mqtt serve` processes with the
  same file share the group, so Kafka spreads the partitions between them -
  and each record is then published on **only one** of those servers. A device
  connected to another of them does not receive it: servers do not pass MQTT
  messages between each other (one `modbee-mqtt serve` is one process; see "Not a
  multi-machine cluster" in the [README](../README.md#what-it-is-not)). Give
  each server its own `consumer-group:` for every server to publish every
  record.
- **At-least-once, across a crash:** a record's offset is committed only
  once the record is **safe** - once every kept consumer group that took it
  (a named group of the Application API, with `sessions: store: file`) has it
  on disk or acknowledged by its application. Until then the record is in
  memory only, and a server or container killed meanwhile reads it again from
  Kafka when it starts: a group sees it twice, rather than never. Per
  partition the commit stops at the lowest record not yet safe. A record that
  reaches only live MQTT subscribers or a stream of its own (no group name)
  is safe once handed over: those make no promise to keep it. A kept group
  writes what its application has not acknowledged after `write-after-ms`
  (5 s), so a commit runs at most that far behind. The same holds for a
  [Kafka connection](#kafka-as-a-connections-link): what its own broker and
  its groups hold in memory is read again after a crash. Handed over is not
  the same as delivered: a record on a topic no session subscribes to reaches
  nobody and is still committed - MQTT keeps nothing for a client that has
  no session (a retained record is kept as the retained message, as it would
  be from any publisher). Tested by killing the server (SIGKILL) with 2,000
  records in a kept group's memory only, through a mapping and through a
  Kafka connection: every one in the group after the restart.
  One the broker could not take - a subscriber's queue, or the retained store,
  was full - is counted as `refused`, and is dropped: unless the mapping
  waits (below).
- **When the broker cannot take it** because every session it goes to has a
  full queue, `when-full: drop` (the default) drops it and counts it as
  `refused`. **`when-full: wait`** waits instead: the record's partition
  stops there - its offset is not committed - and the record is offered
  again until the sessions have room, then reading goes on from the record
  after it. What they are behind by stays in Kafka, as lag, and nothing is
  lost. Waiting stops the partition for every subscriber, so it suits
  records that go to one consumer - which is why a
  [Kafka link](#kafka-as-a-connections-link) always waits. A partition that
  waits is `lagging` in the [health](#health), never `stalled`, and counted
  (`modbee_kafka_kafka_to_mqtt_waits_total`, `..._waiting`). A full retained
  store is never waited for: that room does not come back by itself.
- **A new group starts at the latest offset**, not the beginning of the topic.
  To replay, set `auto.offset.reset: earliest` under the cluster's
  `properties:` - and `max-age: 0`, or the old records are dropped as stale.
- **A record older than `max-age` is dropped, never published** - 60 seconds
  by default, by the record's own Kafka timestamp. A command written while
  the broker, Kafka or the network was down must not reach a plant hours
  later. A dropped record is committed, counted (`stale`), and logged as a
  WARN naming the offsets and the oldest one's age. `max-age: 0` turns it
  off; a [Kafka link](#kafka-as-a-connections-link) never drops, because its
  store and forward is the point.
- **A consumer that stops reading is found and moved on**: see
  [When it stops reading](#when-it-stops-reading).
- **Create a topic before writing to it.** If Kafka creates the topic on its
  first record, modbee joins it after that record, which is then never read.
  The `docker/examples` create their topics before modbee starts.

**No loops.** A message read from Kafka topic T is never written back to T by
an mqtt-to-kafka mapping, even when its filters match. It is still written to
any other topic a mapping sends it to. `modbee-mqtt check` warns when a file has
such an overlap, because it is rarely intended.

---

## When it stops reading

A consumer can stop with records waiting and say nothing: a partition whose
committed offset Kafka has since deleted (after a full disk, say), a group that
never rejoins after Kafka has been away, a fetch that never starts again. The
broker does not trust the Kafka client to recover by itself. It checks each
`kafka-to-mqtt` mapping once a second against what Kafka itself says - its
own connection asks Kafka every 10 seconds (every second while Kafka cannot
be reached) where each partition starts and ends.

A mapping is **stalled** when:

| | |
| --- | --- |
| **Records wait and none are read** | A partition has records after the consumer's position, and it has read none for `stall-after` seconds (30 by default) - or for 10 seconds when Kafka has deleted the record at its position (out of range): it cannot read where it is |
| **A partition is not fetched** | An assigned partition has not been fetching for `stall-after` seconds |
| **Partitions are not assigned** | The group holds fewer than all of the topics' partitions for `stall-after` seconds, or 15 seconds past the consumer's `session.timeout.ms` when that is longer - Kafka holds a partition that long for a consumer that has gone, after a restart. A consumer that has not yet held a partition is given 60 seconds: the one it replaces, in the process before a restart, may have had librdkafka's 45-second session. Not checked with `shared-group: true` |
| **Kafka cannot be reached** | For the cluster's `down-after` seconds (30 by default) |

**What it does.** First it moves the stuck partitions on and fetches them
again: from where the consumer was, while Kafka still has that record; from
the start of the log, when Kafka deleted records before they were read.
After 10 seconds without progress, it makes the consumer anew, and again
after `stall-after`, then twice as long each time, up to 10 minutes. While
Kafka cannot be reached it only waits: nothing a new consumer would change.
When Kafka answers again, it checks that every partition is read again
within `stall-after` seconds rather than assuming so.

**What it says**, in the log and the [diagnostics log](diagnostics.md):

```
kafka-to-mqtt commands: STALLED (mqtt-commands [1]: 65 record(s) waiting at offset 289745 (log 289759..289824), not moved for 30 s) - seeking 1 partition(s) to read again; Kafka deleted records before they were read, skipped: mqtt-commands [1] 289745..289758 (14)
kafka-to-mqtt commands: dropped 65 record(s) older than max-age 60 s, never published: mqtt-commands [1] 289759..289823, the oldest 2 days old
kafka-to-mqtt commands: reading again - 3 partition(s) assigned, nothing waiting (recovered)
```

The skipped records are named because they are gone: Kafka deleted them,
and no consumer can read them any more. Every recovery is counted, and the
last one is kept with what it skipped (`/health`, below).

A **producer** is checked too: when every record to a cluster has failed for
a minute while that cluster answers the broker's own questions, the shard's
producer is made anew.

---

## Health

**`GET /health`** on the metrics port answers what the pipes are doing, as
JSON: **`200`** while they work, **`503`** while any mapping is stalled. The
Docker image's health check reads it ([docker.md](docker.md#running-it-well)). The
same document is the `health` event (`$modbee/events/health`,
[events.md](events.md#the-pipes-health)), published every 10 seconds and
whenever a verdict changes, and `Kafka.Status`'s `health_json` over the
[Application API](app-api.md#kafka).

| Verdict | Means |
| --- | --- |
| `healthy` | Every partition assigned and read, Kafka answering |
| `starting` | A consumer is joining its group, for up to the join time above |
| `lagging` | Records are waiting, a partition is not yet assigned, or Kafka has been away for less than `down-after` - not stalled yet |
| `stalled` | One of the rules above. `/health` answers 503 |

The server's verdict is its worst mapping's. A server with no Kafka is
`healthy` while the broker runs.

```json
{"verdict":"stalled","since":1796346067812,"server":"modbee-1",
 "reasons":["kafka-to-mqtt commands: Kafka cluster main unreachable for 41 s"],
 "kafka":{"reachable":false,"downSince":1796346026000},
 "fromKafka":[{"id":"commands","group":"modbee-commands-group","topics":["mqtt-commands"],
   "verdict":"stalled","since":1796346067812,"state":"assigned","reasons":["Kafka cluster main unreachable for 41 s"],
   "assigned":3,"partitions":3,"lag":4,"lastPolledAt":1796345990120,"lastPublishedAt":1796345990121,
   "polled":1763,"published":1763,"stale":{"dropped":0,"lastAt":null,"maxAgeMs":60000},
   "recoveries":0,"skipped":0,"lastRecovery":null,
   "partitionsDetail":[{"topic":"mqtt-commands","partition":1,"assigned":true,"lag":4,"position":53,
     "committed":53,"logStart":50,"logEnd":57,"outOfRange":false,"fetchState":"active"}]}],
 "toKafka":[{"id":"messages","verdict":"stalled","since":1796346026000,
   "reasons":["Kafka cluster main unreachable for 41 s"],"send":1335,"success":1332,"failed":3,
   "failedQueueFull":0,"lastSuccessAt":1796346025000,
   "lastFailure":"Local: Message timed out","lastFailureAt":1796346056000}]}
```

- **Times** are milliseconds since 1970 (UTC), `null` when never. `since` is
  when the verdict began.
- **`failed`** counts since the server started; `failedQueueFull` those of
  them refused at once because the producer's queue was full. `retried`
  counts deliveries that failed for a reason that passes and were kept to
  send again ([when Kafka is down](#when-kafka-is-down)); `holding` is how
  many are kept now. `lastFailure`
  says why the last one failed and `lastFailureAt` when (absent when none has).
- **`server`** is the machine's host name - in Docker, the container's
  (`hostname:` in compose).
- **`state`**: `starting`, `joining` (no partition yet), `assigned`,
  `unassigned` (it had partitions and lost them), `recovering` (a consumer
  being made anew).
- **`lag`**: records waiting, over every assigned partition; `-1` when not
  known. Each partition's own is in `partitionsDetail`, with the consumer's
  `position`, the group's `committed` offset, and Kafka's `logStart` and
  `logEnd`. `outOfRange` is true when the position is before the log start:
  Kafka deleted what it was about to read.
- **`lastRecovery`**: `{at, reason, action, skipped:[{topic, partition, from, to}]}`,
  `action` `seek` or `new consumer`; `from` is the first record skipped, `to`
  the one after the last.
- **An mqtt-to-kafka mapping** is `stalled` when its cluster has been away for
  `down-after` seconds, or every record has failed for a minute.

**A health event that stops arriving is itself the alarm.** While Kafka is
away the event cannot reach Kafka; it is published again when Kafka is back.
Whatever reads it should treat no event for, say, 60 seconds as unhealthy.

---

## Client events

Which devices are connected now, and which topics each one listens on, are
known only to the broker. `events: enabled: true` publishes them - connected,
disconnected, subscribed, unsubscribed, and what was refused - on
`$modbee/events/...`, and a
mapping makes them durable in Kafka:

```yaml
  mqtt-to-kafka:
    - id: events
      mqtt-topic-filters: ["$modbee/events/#"]
      kafka-topic: modbee-events
      key: clientid
```

A `["#"]` mapping does not carry them, because `#` never matches a topic
starting with `$`. [events.md](events.md) has the messages.

---

## Sparkplug B

Births, data, deaths (through Wills), commands and STATE all pass as they
are. With a mapping keyed by publisher - `key: clientid`, as
the `docker/examples` ship - nothing Sparkplug-specific is needed: a node's
NBIRTH, NDATA and DDATA, and its Will (NDEATH), all carry its client id, so
they share a partition and are read in the order they were published, which
keeps Sparkplug's `seq` in order.

With the default `key: topic` they have different topics, can land in
different partitions, and are read out of order.[^sparkplug-key]

[^sparkplug-key]: A template giving group and node,
    `"${MQTT_TOPIC_LEVEL_1}/${MQTT_TOPIC_LEVEL_3}"`, also keeps one node's
    messages together, and does not depend on the node's client id.

---

## Kafka as a connection's link

The pipe joins **this broker** to Kafka. A **connection whose link is Kafka**
is the other half: one of the MQTT connections the server keeps for an
application (`Connections.Put`, [app-api.md](app-api.md#connections-to-other-brokers)) with
Kafka in the middle instead of another broker - so an application, a
Sparkplug host or an edge node that works over an MQTT connection works over
Kafka unchanged.

```
 application ──API──► modbee-mqtt serve
                       └ connection "plant" ──MQTT──► its own broker ══ envelope ══► Kafka topics
                                                      (inside serve,   ◄══ envelope ══
                                                       127.0.0.1 only)
```

Each such connection gets **a broker of its own** inside the server, reached
over loopback with a login made for it at random, and a Kafka pipe of its own
between that broker and the connection's Kafka topics. The connection's MQTT
client connects to it like to any broker, and everything a connection does
works as it does elsewhere: Consume and Publish, store and forward, request
and response, per-filter subscription options, a Sparkplug host or edge node.
Its topics are its own - nothing published on it reaches this server's
clients, and nothing of theirs reaches it.

```bash
modbee-mqtt kafka-clusters put --id main --bootstrap-servers kafka-1:9092
modbee-mqtt connections put --id plant --kafka.cluster main \
    --kafka.kafka-topic plant-up --kafka.kafka-topics plant-down
```

| `kafka.` | |
| --- | --- |
| `cluster` | A cluster from `Kafka.PutCluster` (TLS and login are the cluster's); `""` the only one there is. A cluster a connection uses cannot be deleted. A change to it is taken live. |
| `kafka_topic` | Written to: every message published on the connection, one record each, in the envelope |
| `kafka_topics`, `kafka_topic_pattern` | Read from: each record becomes a message on the connection, as its headers say (a record with none comes on the Kafka topic's own name). A pattern is a regular expression starting with `^`, as Kafka's clients take one |
| `key` | The record key: `topic` (default), `clientid`, `none`, or a template - as for a mapping |
| `consumer_group` | Default `modbee-conn-<id>`. Starts at the latest offset, like a mapping's |
| `state_connection` | An MQTT connection for a Sparkplug host's STATE (below) |

What it means:

- **An acknowledgement means Kafka has it.** A QoS 1 or 2 publish on the
  connection is acknowledged once Kafka has the record (`CONFIRM_DELIVERED`
  says `DELIVERED` then). While Kafka cannot be reached nothing is given up
  on: records wait, in order, and go when it is back. The connection reports
  `BACKING_OFF`, "Kafka cannot be reached", in `Get` and `Watch` meanwhile, and
  a publish without store and forward is answered `NOT_CONNECTED`.
- **Store and forward** works as on any connection, and is what to use for
  messages that must survive a restart: kept on disk until Kafka has them.
  Tested with Kafka stopped and started mid-stream: every message in Kafka
  once, in order.
- **What it reads survives a crash.** A record read from Kafka is committed
  only once every kept group on the connection that took it has it on disk
  or acknowledged ([at-least-once](#kafka--mqtt)); what waits in the link's
  own broker (up to 50,000 messages) or in a group's memory when the server
  dies is read again from Kafka when it starts. A message the link's broker
  itself discards by MQTT's rules - its expiry passed, or the connection's
  session ended - counts as handled.
- **One Kafka topic both ways** is allowed (`kafka_topic` among
  `kafka_topics`): many servers can share one topic as one bus. A connection
  never reads back a record it wrote itself - Kafka has no No Local, so the
  `mqtt-link` header does that job - and a record read from a topic is never
  written back to it. Its own messages reach its own subscriptions once, from
  its broker, as on one MQTT broker.
- **`ConnectionInfo.kafka`**: whether Kafka can be reached, records written
  and refused, records read (`records_in`), not MQTT messages
  (`records_in_invalid`) and dropped because the connection's broker could
  not take them (`records_in_refused`, 0 while it works as it should), the
  lag (records not read yet, every 5 s), publishes waiting for Kafka now, and
  `waiting_for_room` / `room_waits`.
- **Kafka is the buffer** for a group that refuses when full
  (`on_full: ON_FULL_REFUSE`, asked for). A group that keeps (the default)
  never holds the connection back - past its memory and disk allowance it
  drops its own oldest - so for an application that must lose nothing and
  have Kafka hold what it is behind by, open its group with `ON_FULL_REFUSE`,
  best alone on its link. When the connection is behind - that group's
  application is not taking its messages as fast as they come - the link's broker fills
  (50,000 messages) and the link **stops reading Kafka** (`waiting_for_room`)
  until there is room again: what it is behind by waits in Kafka, as lag, and
  nothing read is dropped (`when-full: wait`). Before 0.1.17 a record it
  could not hand on was committed and lost.
- **Key Sparkplug records by edge node.** A Sparkplug edge node numbers
  everything it sends, NDATA and every device's DDATA, in one sequence. Its
  records must stay in one partition to arrive in that order:
  `key: "${MQTT_TOPIC_LEVEL_1}/${MQTT_TOPIC_LEVEL_3}"` (group/node) on the
  mapping that writes them. Keyed by topic (the default), each device's
  records go to their own partition, a host reading them sees the sequence
  out of order - a gap for every one - and asks the node to rebirth.
- **Wills.** A Will is sent when a session ends without a clean disconnect.
  A Kafka connection's session is inside the server, so that does not happen
  while it runs, and **a crash of the whole server sends nothing: Kafka has
  no Will.** What needs to know that a party went away should use the
  Sparkplug STATE below, or its own heartbeat. A Sparkplug edge node on a
  Kafka connection sends its NDEATH into Kafka when it is deleted or the
  server stops cleanly - by hand, as Sparkplug does on a shared connection.
- **Its messages are up to 1 MiB**, Kafka's own default record size, and
  it keeps up to 1,000 retained messages (records with `mqtt-retain: true`).
- **A record that is not an MQTT message is refused and counted**
  (`records_in_invalid`), never handed on: a topic or a string property that
  is not UTF-8 or is longer than MQTT allows - the pipe's mappings too. A
  client given one would drop the connection, and get it again.
- **Each costs about 4 MB of memory** while idle - its broker and two Kafka
  clients (measured on a release build) - so it is a link, not a per-device
  object: tens per server, not thousands.

### A Sparkplug host on Kafka, its STATE on MQTT

A Sparkplug Host Application announces itself with a retained STATE message
whose offline form is its MQTT Will - and Kafka has no Will. So a host whose
data comes through Kafka keeps its STATE on a real MQTT connection: name one
as the Kafka connection's `state_connection` - a connection to the broker the
edge nodes are on, or `this_server` - and the server publishes the host's
online STATE there, with its Will the offline one carrying the same
timestamp [tck-id-payloads-state-birth-payload]. One owner, the server, so
no lock is needed between instances. The STATE topic (`spBv1.0/STATE/#`) is
then not written to Kafka. The state connection is an ordinary MQTT
connection with no Will, host or edge node of its own.

```bash
modbee-mqtt connections put --id state --this-server
modbee-mqtt connections put --id scada-in --kafka.kafka-topics spb-data --kafka.kafka-topic spb-commands \
    --kafka.state-connection state
modbee-mqtt sparkplug-hosts put --id scada --connection scada-in --host-id scada1
```

Its births, data, aliases, `ListNodes` and rebirth requests (NCMD, written to
Kafka) work as on MQTT; tested with an edge node on another Kafka connection.
The host is online while its link runs and the state connection is up; if
the server crashes, the state connection's Will says offline. Without a
`state_connection` the STATE goes into Kafka like any message, with no Will.

An **edge node** on a Kafka connection needs nothing special. One gated on a
primary host (`primary_host_id`) waits for that host's STATE to come in
through Kafka.

### A bridge with Kafka at one end

On a **board**, Kafka is reached the way a board reaches anything: MQTT, to
a server whose pipe carries its topics on to Kafka. A board never has a Kafka
client (librdkafka is host-only), and a connection's own broker listens on the
server's loopback only, see [bridge.md](bridge.md#kafka-at-one-end).

On a **server**, there are two ways, and both keep the loop prevention a
bridge needs. This broker's own topics to and from Kafka are **the pipe**: a
message read from a Kafka topic is never written back to it. Another broker's
topics to and from Kafka are an application **relaying two connections** -
Consume on one, Publish on the other - one of them over Kafka: subscribe the
MQTT side with `no_local`, and on the Kafka side a connection never reads back
a record it wrote. A connection's own broker is not reachable from outside the
server (loopback, a login made at random), so nothing else connects to it.
Tested both ways between two sites sharing one Kafka topic, with the
library's bridge on each site's side of a link: each message arrives once on
the other site, nothing comes back, Kafka holds each once.

### Testing a link from the command line

`pub`, `sub` and `req` take `--kafka <bootstrap>` and talk to Kafka directly,
in the envelope - what a person needs to test the far side of a link:

```bash
modbee-mqtt sub --kafka kafka-1:9092 --kafka-topic plant-up -t 'plant/#' -v      # records, printed as MQTT messages
modbee-mqtt sub --kafka kafka-1:9092 --kafka-topic spb-data --sparkplug          # Sparkplug decoded, JSON lines
modbee-mqtt pub --kafka kafka-1:9092 --kafka-topic plant-down -t plant/cmd -m start -q 1
modbee-mqtt req --kafka kafka-1:9092 --kafka-topic svc-in --kafka-reply-topic svc-out -t svc/time -m now
```

`sub` reads every partition from its end (`--kafka-from-start` from its
start) with no consumer group unless `--kafka-group` names one; `pub` writes
one record per message as the pipe would; `req` reads the reply topic before
it writes the request, and prints the record carrying its correlation data.
TLS and SASL as a cluster takes them: `--kafka-tls`, `--kafka-ca`,
`--kafka-cert`/`--kafka-key-file`, `--kafka-insecure`, `--kafka-sasl
plain|scram-sha256|scram-sha512`, `--kafka-user`, `--kafka-password` or
`--kafka-password-file`, and `--kafka-set name=value` for any librdkafka
setting. A build without librdkafka refuses `--kafka`, saying so.

---

## Clusters

```yaml
  clusters:
    - id: main
      bootstrap-servers: kafka:9092         # or a list
      tls:                                  # omit for plaintext
        ca: /certs/ca.pem
        cert: /certs/client.pem             # client certificate, optional
        key: /certs/client.key
        verify-hostname: true
      authentication:
        mechanism: scram-sha512             # none | plain | scram-sha256 | scram-sha512 | oauthbearer
        username: modbee
        password-file: /run/secrets/kafka
      properties:                           # passed to librdkafka exactly as written
        linger.ms: 10
        message.timeout.ms: 60000
```

The pipe sets `linger.ms: 5`, `compression.type: lz4` and
`message.timeout.ms: 30000` (one attempt's wait: a record that times out
while Kafka is down is kept and tried again - [when Kafka is down](#when-kafka-is-down)), and for `kafka-to-mqtt` consumers
`session.timeout.ms: 10000` - after a restart of Kafka or of the broker,
Kafka holds the partitions of a consumer that has gone for this long, so a
downlink reads again within seconds rather than librdkafka's 45;
`properties:` overrides any of them. Topic-level
librdkafka settings work here too. Over the API (`Kafka.PutCluster`) two
kinds are different: a setting whose value is a secret (a password, a key,
JAAS or OAUTHBEARER configuration) is never given back - an answer has it
empty, and a Put with it empty keeps it - and `plugin.library.paths` and
`ssl.engine.location`, which load a library into the server, are refused:
they belong in the file, which only whoever runs the server writes.

**TLS and SCRAM are tested end to end** against Kafka 4.3 with a SASL_SSL
listener and SCRAM-SHA-512 (`docker/testing/kafka/run-sasl-ssl.sh`):

- `tls.ca` is the CA that signed the Kafka brokers' certificates.
- Host names are verified by default. Each broker's certificate must name
  the host modbee connects to - the bootstrap address and every advertised
  listener - or the handshake fails (`certificate verify failed` in the log).
  `verify-hostname: false` turns this off.
- A wrong password or a certificate that does not verify is never silent:
  the log names it, `/readyz` answers `503 not ready: Kafka cannot be
  reached` within a second, QoS 1 and 2 publishers are answered `0x97` once
  `message.timeout.ms` has passed, and nothing reaches Kafka.
- `properties:` reach both the producing and the consuming side, so one
  that only a consumer knows - `auto.offset.reset` - makes the producer log a
  harmless CONFWARN line.

Kafka's TLS is librdkafka's, which is OpenSSL in the published image,
whichever engine serves MQTT ([docker.md](docker.md#building-the-image-yourself)).

---

## Changing it while it runs

Clusters and mappings can be added, changed and removed while the server
runs - from the command line, the Application API (`Kafka.PutCluster` ...
`Kafka.Status`, [app-api.md](app-api.md#kafka)) or its REST surface - with
**the same fields as this file**, named as it names them, and checked by the
same rules. Each change is all or nothing:

```sh
modbee-mqtt kafka-clusters put --id main --bootstrap-servers kafka-1:9092
modbee-mqtt kafka-mappings put --id telemetry \
    --mqtt-to-kafka.mqtt-topic-filters 'plant/#' --mqtt-to-kafka.kafka-topic telemetry
modbee-mqtt kafka-mappings put --id commands \
    --kafka-to-mqtt.kafka-topics commands --kafka-to-mqtt.mqtt-topic 'cmd/${KAFKA_KEY}'
modbee-mqtt kafka status
```

- **Only what a change touches restarts.** A change to a mapping's MQTT side
  (its filters, key, headers, how it acknowledges) restarts nothing. A
  producer is replaced when its cluster's settings change, or a Kafka topic
  it writes to is asked for with other acks or partitioning; a consumer when
  its cluster, Kafka topics or group change. A producer that is replaced takes
  no more records and lets go only once Kafka has answered every one it holds
  - so **a PUBACK already waiting on Kafka is still sent**, when Kafka
  acknowledges the record, as it would have been.
- **Refused before anything changes:** a setting the file would refuse, a
  mapping on a cluster that does not exist, a librdkafka setting librdkafka
  refuses, a cluster a mapping or the retained store still uses.
- **Kept in the state directory** (`kafka.json` beside `connections.json`),
  so a server started from flags alone keeps its mappings. The file's
  `kafka:` is where they start: once the API has changed them, `kafka.json`
  wins - and
  a file edited later does not quietly undo a change made live. Delete
  `kafka.json` to start from the file again.
- **A password is never given back**: an answer says `password_set`, and a
  change with no password keeps the one the cluster has.
- **Counters carry through a change** to a mapping, and start again from zero
  when it is deleted and made anew.

## Every key, and the environment

| Section | Keys |
| --- | --- |
| `broker:` | `address`, `plain`, `port`, `tls: {port, cert, key, client-ca, client-certificates, cert-pem, key-pem, client-ca-pem}` ([below](#tls-for-mqtt)), `shards`, `memory`, `max-connections`, `max-connecting`, `max-refusing`, `refuse-timeout-ms`, `listen-backlog`, `max-connect-rate`, `receive-maximum`, `topic-alias-maximum`, `max-sessions`, `max-listener-connections`, `listeners: [{name, port, cert, key, client-ca, cert-pem, key-pem, client-ca-pem, client-certificates, max-connections}]` ([below](#named-listeners)), `max-session-expiry`, `connect-timeout`, `max-keepalive`, `max-packet`, `queue-bytes`, `queue-bytes-total`, `queue`, `subscriptions`, `internal-queue`, `internal-queue-bytes`, `mailbox`, `memory-limit-percent`, `batch-us`, `max-retained`, `pin-threads`, `status-every` ([sizes and safeguards](#sizes-and-safeguards)) |
| `authentication:` | `database`: device logins in SQLite, managed live ([logins.md](logins.md)), with `username`/`password` (or `password-file`) as the admin. Without `database`: `username`/`password` and `users:` are a fixed set of logins. Any login makes logging in required. `certificate-login`: a verified client certificate logs in as the login its CN names ([logins.md](logins.md#logging-in-with-a-certificate)). `default-topics`: `all` (default) or `none` - what a database login with no rules may use ([logins.md](logins.md#what-a-device-may-do)) |
| `authentication: authority:` | Logins decided by your application over the Application API: `timeout-ms` (2000), `stale-for` (86400 s), `cache-size`, `max-pending` ([app-api.md](app-api.md#logins-decided-by-your-application)) |
| `api:` | The Application API: `grpc` (`unix:<path>`, `tcp://<host>:<port>`), `tls: {cert, key, client-ca}`, `token` or `token-file`, `plain` (TCP without TLS where only this machine or a private network reaches it, the token still required), `max-queued` (100000 per consumer group), `max-message-mb` (64: the largest call either way, gRPC and REST), `group-memory-mb` (an eighth of `memory`: every consumer group together), `group-disk-mb` (a tenth of the free space where sessions are kept, at most 4096: what groups past their memory share keep on disk together; 0 nothing on disk), `consume-opens` and `consume-opens-per-client` (Consume streams opened a second), `large-calls` (one a CPU, at least 2: Sparkplug calls carrying an edge node's declarations at once), `memory-mb` (a quarter of `memory`, at least 32; `--api-memory-mb`: what calls in progress may hold - past it gRPC reads no more until calls end, so callers wait rather than the server holding what they send without limit; 0 no cap), `batch-us` (1000: a Consume stream waits this long for more deliveries and writes them together; 0 writes each at once), `state-directory` (`/var/lib/modbee`, where managed connections, and Kafka changes made live, are kept), `rest` (the Admin calls as JSON on the metrics listener; off loopback only with a token) ([app-api.md](app-api.md)) |
| `retained:` | `store` (`memory`, `file` or `kafka`), `file` (default `/var/lib/modbee/retained.db`), `save-after-ms` (60000: `file` writes the topics changed since the last save, each once, this long after the first change, and everything at a clean stop), `topic` (default `modbee-retained`), `cluster`, `kafka-load-seconds` (300: how long the start waits to read the topic back) |
| `sessions:` | `store` (`memory` or `file`), `directory` (default `/var/lib/modbee/sessions`), `sync` (`normal` or `full`) ([docker.md](docker.md#sessions)), `write-after-ms` (5000), `write-batch-ms` (1000; 0 with `sync: full`), `write-behind-mb` (256), `outbox-memory-mb` (a sixteenth of `memory`) - see [what is written to the disk](#what-is-written-to-the-disk) |
| `metrics:` | `enabled`, `address`, `port` (default 9464) |
| `events:` | `enabled`: publish what clients do on `$modbee/events/...` ([events.md](events.md)) |
| `diagnostics:` | The diagnostics log: `enabled` (`true`), `keep-days` (`7`), `max-size-mb` (`100`), `max-rows` (`1000000`), `file` (`""`: in the data folder) ([diagnostics.md](diagnostics.md)) |
| `sparkplug:` | `aware`: keep every Sparkplug birth on `$sparkplug/certificates/...` ([app-api.md](app-api.md#sparkplug-b)); `replay-window-max`: the most live values an edge node's replay window grows to (0, the default: a 64th of the server's memory, 40 bytes a value; an edge node's `replay_window` overrides it); `offline-nodes-max`: the offline nodes a host in the server remembers - their births, names and last values - past which the one offline longest is let go and counted (`nodes_forgotten`; 0, the default: a 64th of the server's memory, 16 kB a node; at least 256) |
| `kafka.clusters[]` | `id`, `bootstrap-servers`, `tls`, `authentication`, `properties`, `down-after` (30 s: unreachable that long is stalled) |
| `kafka.mqtt-to-kafka[]` | `id`, `cluster`, `mqtt-topic-filters`, `kafka-topic`, `kafka-acks` (`zero`, `one`, `all`), `max-record-bytes` (1 MB), `key`, `headers`, `partition-strategy` (`key-based`, `uniform`), `acknowledge` (`kafka`, `routed`) |
| `kafka.kafka-to-mqtt[]` | `id`, `cluster`, `kafka-topics` or `kafka-topic-pattern`, `mqtt-topic`, `from-headers`, `qos`, `retain`, `consumer-group`, `max-age` (60 s; 0 never drops), `stall-after` (30 s, at least 10), `shared-group` (`false`; `true` when several servers share the consumer group, so none expects every partition), `when-full` (`drop`, or `wait`: Kafka holds what the sessions have no room for), `properties: {content-type, response-topic, payload-format-indicator, message-expiry-interval, user-properties}` |

- **`broker: max-session-expiry`** is the longest a disconnected session, and
  the messages queued for it, is kept: in seconds, whatever an MQTT 5 client
  asks for, and for an MQTT 3.1.1 persistent session too; 3600 by default.
  `4294967295` keeps it until the broker restarts, since sessions are held in
  memory - or for good, with `sessions: store: file`.
- **`broker: queue-bytes`** and **`queue-bytes-total`** bound the memory queued
  messages hold - each is its own copy of topic and payload, and a session
  that is offline queues as well. A message is counted as the memory it
  holds: the slot it takes in its session's queue, its topic, payload and
  properties as allocated, and what the allocator adds to each (about 560
  bytes for a 100-byte message), the same as `Admin.Stats` `queued_bytes` and
  `modbee_queued_bytes`. The defaults: 1 MB for one session, 64 MB for all of them
  together by default (0 = no cap). A message that would go past either is
  not queued for that subscriber, and is counted as dropped, as with a full
  `queue`; a QoS 1 or 2 publisher whose every subscriber refused it hears
  0x97. The server's own connections to itself - a Sparkplug host or a
  consumer group on `this_server` - are not devices: each holds up to 100,000
  messages and 256 MB of its own, outside `queue-bytes-total`, so a birth
  storm or an application that fell behind for a moment does not drop what
  every device sent. `Admin.Stats` counts drops by cause: a full queue, an
  expired message, one too large for its client.
- **`broker: connect-timeout`** is how long, in seconds, a connection has to
  send its CONNECT - a TLS handshake included - before it is closed; 10 by
  default. It bounds how long a socket that never signs in holds a slot.
- **`broker: max-refusing`** and **`refuse-timeout-ms`**: a server at
  `max-connections` still takes each new connection, reads its CONNECT and
  answers 0x89 Server busy (3 at 3.1.1), so a client knows why rather than
  timing out. `max-refusing` (32 a CPU) is how many it answers so at once;
  `refuse-timeout-ms` (2000) is how long one of those has to send its CONNECT
  before it is closed, so a client slow to sign in, or a scanner, never holds
  up the answers to the rest of a connection storm.
- **`broker: listen-backlog`** is how many connections the kernel holds,
  completed, for each listening socket until the server takes them: the rest
  of a connection storm waits there while the server answers those before
  it. Past it the kernel drops new ones, and their clients see a slow
  connect or a reset rather than an answer. By default it is every
  connection the server may hold; the kernel cuts it to its own limit (Linux
  `net.core.somaxconn`, 4096 on most systems), and `serve` says at the start
  what it holds - and warns when a value set is more than the kernel allows.
  Raise both for storms larger than that (`sysctl net.core.somaxconn`, or
  `--sysctl net.core.somaxconn=` in Docker). What the kernel drops is never
  silent: `modbee_kernel_listen_drops_total`, and a warning in the log (at
  most one a minute while it goes on).
- **`broker: max-keepalive`** is the longest Keep Alive a client may use, in
  seconds; a client asking for more, or for 0, is given this (MQTT 5 tells it
  so in CONNACK). 0, the default, lets every client choose - including never
  being timed out for silence.
- **Any value can come from the environment**, named after its path:
  `kafka.clusters[0].bootstrap-servers` is
  `MODBEE_KAFKA_CLUSTERS_0_BOOTSTRAP_SERVERS`. A list of values is one
  variable, comma-separated. The environment can change a mapping in the
  file, not add one.
- **Secrets need never be in the file:** `password-file:` names a file holding
  the password, and so does `MODBEE_..._PASSWORD_FILE` in the environment,
  Docker's convention for secrets.
- **An unknown key is an error**, with the nearest real key suggested. A
  misspelt setting is a setting that is silently not set.

### TLS for MQTT

```yaml
broker:
  tls:
    port: 8883
    cert: /etc/modbee/broker.pem         # the certificate, or its full chain
    key: /etc/modbee/broker.key
    client-ca: /etc/modbee/devices-ca.pem   # optional: verify client certificates
    client-certificates: required        # or optional
```

| Key | |
| --- | --- |
| `port` | 8883 by default |
| `cert`, `key` | PEM files: the certificate (a full chain is presented whole) and its unencrypted key |
| `client-ca` | One or more PEM certificates. Set, client certificates are verified against it |
| `client-certificates` | `required` (the default): every client must present a certificate the CA signed. `optional`: one is asked for and verified when offered - a bad one still fails the handshake - and a client that offers none logs in with a user name and password as usual |
| `cert-pem`, `key-pem`, `client-ca-pem` | The same material as PEM **text**, for the settings database (`config.set`) or the environment. Text wins over a path. A certificate and its key given this way turn the listener on by themselves, with no `tls:` section in the file |

A change to the material - `cert-pem`, `key-pem`, `client-ca-pem` or
`client-certificates` - is applied to the running server at once, with no
restart: new handshakes see it, connections already up carry on
([settings.md](settings.md#the-tls-material-applied-while-it-runs)).

### Named listeners

A port apart for one kind of client - edge gateways, say - with its own
client CA and its own cap on connections:

```yaml
broker:
  max-listener-connections: 10000      # room for every named listener together, kept at the start
  listeners:
    - name: gateway                     # 1 to 32 of a-z, 0-9 and -
      port: 8885
      cert: /etc/modbee/broker.pem
      key: /etc/modbee/broker.key
      client-ca: /etc/modbee/gateways-ca.pem   # trusted on this listener only
      client-certificates: required     # or optional
      max-connections: 1000             # whole server, through this listener
```

| Key | |
| --- | --- |
| `name` | 1 to 32 of a-z, 0-9 and -; unique. What the authority's question carries as `listener_name`, and what events and the diagnostics log name |
| `port` | Not the plain or TLS port, nor another named listener's |
| `cert`, `key`, `client-ca`, `cert-pem`, `key-pem`, `client-ca-pem`, `client-certificates` | As for `tls:` above - its own, apart from the TLS listener's: a certificate the TLS listener's CA signed does not pass here unless this `client-ca` signed it too |
| `max-connections` | 1000 by default. Its connections count against this and **never** against `max-connections`; the sessions its clients make count against `max-listener-connections` and never against `max-sessions`. Full, the next client is told `0x89` Server busy (3.1.1: `3`), and the `connect-refused` event and the diagnostics log name the listener |
| `max-listener-connections` | (in `broker:`) 10000 by default: what every named listener's `max-connections` may add up to, added or raised while the server runs as well. Kept at the start beside `max-sessions`, so a device flood that fills those cannot lock a named listener's clients out |

Every shard listens on it, as on the TLS listener. `serve --listener` gives
the same from the command line ([cli.md](cli.md#serving)), and
`Admin.PutListeners` `extra` changes the whole set while the server runs
([app-api.md](app-api.md#administration-and-rest)).

- **With a login database, settings can be stored in it** and changed over
  MQTT - `modbee-mqtt config set broker.max-session-expiry=86400` - applied at
  the next restart; the environment still wins over them
  ([settings.md](settings.md)).

---

## Sizes and safeguards

Every limit has a setting - a `serve` flag, the same key in `broker:`, and
the Application API where it can change while the server runs. Those that
are a matter of memory are **sized from the machine** unless set: from the
memory the server may use (`memory`), its CPUs, and the open files it may
hold - as the large brokers size their threads, and protect at run time
rather than with fixed counts a small box runs out under and a big one is
held to. A setting always wins.

| Setting (flag / `broker:` key) | Default | What it is |
| --- | --- | --- |
| `memory` | all it detects | THE MEMORY THIS SERVER MAY USE: bytes (`512MB`, `2GB`) or a percent of what it detects (`25%` - its container's limit, else the machine's). Every default below that is a share of memory is a share of this, and the memory guard is a percent of it - a gateway's broker sharing its container with other programs is given its part, not the whole |
| `max-connections` | half the memory at what a connection costs (about 17 kB plain, 48 kB with TLS), and the open files | The whole server, held exactly across its shards: the one past it is told `0x89` Server busy (3.1.1: `3`). Never more than the open files the process may hold leave room for: at start the soft limit is raised to the hard one, and a setting past it is lowered to fit - and said |
| `max-listener-connections` | a tenth of `max-connections` | The room kept for every named listener together |
| `max-connecting` | 256 a CPU | PACED BY LOAD: connections taken and not yet answered - a TLS handshake, a CONNECT, an authority's answer - at most this many at once; the rest wait in the kernel's backlog, a slower connect rather than a refusal a client would back off from for long. Taken as fast as they are answered, so as fast as the server keeps up, and never a hundred thousand handshakes and authority questions at once after a restart. Named listeners are not held by it. `Admin.PutListeners` `max_connecting`; `Admin.ListListeners` says how many are in progress (`connecting`) and how often one waited (`connects_held`) |
| `listen-backlog` | every connection, cut to the kernel's `net.core.somaxconn` | WAITING, NOT DROPPED: connections the kernel holds completed for each listener until the server takes them - past it the kernel drops them (`modbee_kernel_listen_drops_total`, and a warning) |
| `max-refusing`, `refuse-timeout-ms` | 32 a CPU; 2000 | FULL, AND SAYING SO: past `max-connections` a new connection is still taken, its CONNECT read and answered 0x89 (3 at 3.1.1) - this many at once, each with this long to send its CONNECT, so one slow to sign in never holds up the answers to the rest |
| `max-connect-rate` | 0: none | A fixed cap on new connections a second as well, if you want one |
| `max-packet` | 16 MiB | The largest packet taken - a Sparkplug birth of tens of thousands of metrics is megabytes. Buffers start small and grow only for a packet that needs one |
| `subscriptions` | 1024 | Per session. Slots grow sixteen at a time as a session subscribes |
| `queue`, `queue-bytes` | 1000, 16 MiB | What one session holds |
| `queue-bytes-total` | a quarter of `memory` | What every session holds together (`0`: no cap) |
| `internal-queue`, `internal-queue-bytes` | 1,000,000, a quarter of `memory` (at least 16 MB) | Each of the server's own connections to itself - a Sparkplug host on `this_server`, a consumer group's connection held back - with no subscription limit |
| `mailbox` | 262144 | Messages one shard holds for the others |
| `max-retained` | a sixteenth of `memory` | Retained topics, the whole server (every shard holds a 216-byte slot for each, reserved at start) |
| `memory-limit-percent` | 85 | THE MEMORY GUARD, below |
| `memory-guard-ms` | 1000 | How long the memory stays past the guard before it acts, and under it again before it lets go |
| `memory-guard-steady-ms` | 60000 | Held this long with the memory not growing, the guard lets go (`0`: it waits until the memory falls) |
| `memory-guard-regrow-percent` | 5 | After letting go of held memory, it takes hold again this many points higher |
| `overload-exempt-logins` | none | Logins still let in while the guard holds, beside the server's own and every admin |
| `batch-us` | 200 | Woken from idle by a message, a shard waits this long (microseconds) before it works, so one pass - its system calls, its writes to each subscriber - takes several messages. Half the CPU at moderate loads for a median of about half a millisecond; `0` sends every message the moment it arrives, the lowest latency and the most CPU |
| `group-queue` (`api: max-queued`) | an eighth of `memory`, 3 kB a message (as measured) | A consumer group's queue |
| `api-memory-mb` (`api: memory-mb`) | a quarter of `memory`, at least 32 MB | What the Application API's calls in progress may hold |
| `group-memory-mb` (`api: group-memory-mb`) | an eighth of `memory`, at least 16 MB | What every consumer group holds together, each message counted at what it costs in memory: past it a group is full, as at `group-queue` |
| `group-disk-mb` (`api: group-disk-mb`) | a tenth of the space free where sessions are kept (`sessions: store: file`), at most 4096 MB; none without | What consumer groups that keep when full (the default) hold on disk together past their memory share - each its share (this divided among the named groups) or its own `max_disk_bytes` - past which a group drops its oldest. The Sparkplug alias tables kept with a group's messages count in it too; `groups.db` stays within it plus about what one write adds (`sessions.write-batch-ms` of messages) and what the groups hold in memory. `0` keeps nothing on disk, for an SD card or eMMC |
| `consume-opens`, `consume-opens-per-client` (`api:`) | 100 a second a CPU; a fifth of that a client address, at least 10 | Consume streams opened a second, the whole server's and one client's: past either an open is answered `RESOURCE_EXHAUSTED` with `retry-after-ms` |
| `large-calls` (`api:`) | one a CPU, at least 2 | Sparkplug calls carrying an edge node's declarations (`PutEdgeNode`, `GetEdgeNode`, `ListEdgeNodes`, `PutDevice`, `ListNodes`) running at once: past it a call is answered `RESOURCE_EXHAUSTED` with `retry-after-ms`; 0 no limit |
| `write-behind-mb` (`sessions:`) | an eighth of `memory` | Kept groups' messages waiting for the disk |
| `outbox-memory-mb` (`sessions:`) | a sixteenth of `memory`, at least 4 MB | What managed connections' store and forward and edge nodes' history hold in memory before the disk, each message counted at what holding it costs: past it the oldest are written at once |
| `authentication: authority: cache-size`, `max-pending` | a sixteenth of `memory` (256 B an answer); `max-connecting` | An authority's answers kept; logins waiting for one |
| `replay-window-max` (`sparkplug:`) | a 64th of `memory`, 40 B a value | An edge node's replay window, at most |
| `offline-nodes-max` (`sparkplug:`) | a 64th of `memory`, 16 kB a node (at least 256) | Offline nodes a host in the server remembers; past them the longest offline is let go |
| `max-sessions-per-login`, `max-session-expiry`, `connect-timeout`, `max-refusing`, `refuse-timeout-ms`, `listen-backlog`, `api-batch-us`, `write-after-ms`, `write-batch-ms`, `retained-save-after-ms` | | As their keys in `authentication:`, `broker:`, `api: batch-us`, `sessions:` and `retained:` |

Shards default to the CPUs it may use (a container's CPU quota counts).
**What it chose is said at start**, with what it saw:

```
modbee-mqtt serve: sized for 2 CPU(s) and 256 MB (memory 25%) of 1.0 GB (its container's limit), 65536 open files:
  connections 16384, named-listener room 1638, connecting at once 512, retained 17772, queued in sessions 64 MB, ...
```

`Admin.Stats` gives the memory as it goes - `resident_bytes`, `memory_budget`,
and the container's `container_memory_used` and `container_memory_limit` -
and what the server has written to storage since it started
(`disk_written_bytes`; of it, `state_files_written_bytes`), so a gateway's
flash wear can be watched.

**The memory guard.** Past `memory-limit-percent` of `memory` - or, in a
container, past that percent of the container's limit for every process in
it together (less the file cache the kernel can drop): the kernel kills at
that limit whichever process filled it, and a gateway's broker was killed
while its own share was a quarter of it - it takes nothing new in: a new connection is answered at once with
CONNACK 0x97 (Quota exceeded; at 3.1.1, 0x03 Server unavailable) and closed, a QoS 1 or 2 publish is refused
with 0x97 (Quota exceeded - the
client keeps it and sends it again; at MQTT 3.1.1, which has no reason code,
the connection is closed and the client sends it again when it is back), a
QoS 0 publish is dropped, and `Sparkplug.SetValues` is refused
(`RESOURCE_EXHAUSTED`: send again later). Acknowledgements and deliveries go
on, so the queues drain; ten points under, it takes everything again. Still
let in: the server's own connections, every admin login (and any in
`overload-exempt-logins`), and their publishes - so what holds the memory can
be cleared - and an empty retained message from anyone, which only deletes.

It acts on memory that **stays** past it, for `memory-guard-ms` (1000), and
lets go once it has stayed ten points under as long: a moment's spike - a
large message built and freed - is not an overload, and a guard that acted on
each turned a server on and off every second or two. In a container ten
points past it, the kernel's limit near, it acts at once.

**Memory held on purpose is not an overload.** Retained messages and connected
sessions do not drain, and a guard that waited for them held for ever - every
publish refused, the server locked out until it was restarted. Once it has
held for `memory-guard-steady-ms` (a minute) with the memory no higher, it
lets go and takes hold again `memory-guard-regrow-percent` (5) points past
where it let go - past 100 % of `memory` at the latest - or with its
container at the guard. It never lets go while the server is past what it may
use (100 % of `memory`), nor while its container is at the guard: a gateway's
broker let go at 161 % and grew on until its container was at its limit. Every refusal is counted -
connections, publishes and SetValues' values (`Admin.Stats` `overloaded`,
`overload_refused`; `modbee_overloaded`, `modbee_overload_refused_total`,
`modbee_overload_episodes_total`, `modbee_overload_steady_releases_total`) -
and every change is in the diagnostics log. A limit set past the memory -
`max-retained`, `max-connections`, `queue-bytes-total` and the like - is
taken, and said at start with what it could take. A server is slowed at its limit, never killed for its memory. `0` turns
it off.

### What is written to the disk

Nothing for a message that is delivered and acknowledged promptly. A
consumer group's message (`--data`, or `sessions: store: file`) and an edge
node's live value are written only once they have waited `write-after-ms`
(5 s) unconfirmed - a backlog, an application that has stopped - so a server
whose applications keep up writes almost nothing however many messages it
carries, and a power cut loses at most that much of what was unconfirmed.
`sessions: sync: full` writes what a client handed the server - a consumer
group's message, a QoS 1/2 publish kept for a session - at once instead,
before it is acknowledged, power loss included. An edge node's own live values
follow `write-after-ms` under either setting: written at once, every one, they
cost a gateway most of a core and its flash at 10,000 a second, for a loss
that needs a power cut at the moment its link also died unseen. The consumer
groups' file is written at most every `write-batch-ms` (1000 ms), what changed
meanwhile together: each write rewrites every page it touches, and a group
nobody reads, keeping its newest messages on disk, wrote ten times their bytes
one message a write. It keeps a rollback journal, synced at every write, so a
page it adds is written once and a power cut leaves the file whole. A message
is kept with its lengths and numbers as small as they go, and a Sparkplug
host's alias table once for all the messages that share it, not in each - it
goes with the last of them, whatever else the group still holds, and counts
against the group's disk allowance; a
write frees the pages of what it drops before it fills them again, so each is
journaled once. A group filling its disk allowance writes about 1.1 times what
the file holds (1.3 times the bytes it is given); one past it, dropping its
oldest as each new one comes, under 3 times the bytes it is given (2.8 for
Sparkplug data at 4,000 messages a second). What a group keeps on disk costs
it no memory a message: it reads the next few ids ahead from the file and
only counts the rest, so millions on disk - and a restart with them - take no
more memory than a few. With `sync: full` it is 0 - a publisher's
acknowledgement waits for the write - unless set. Retained messages are always held in memory; `retained: store: file`
writes the topics that changed, each once, `save-after-ms` (60 s) after the
first change and at a clean stop - never the whole set. A crash loses at most
that much of the retained changes. Store and forward (a connection's `store_and_forward`) writes every
message it holds - that is what it is for. What an edge node keeps while it
is not born goes to `outbox.db` in batches - one commit a `SetValues`, not
one a value - and is read back a page at a time as the server starts, so a
gateway that kept a million values through an outage answers its API at once
and is born when they are read. An edge node's state is written
when it must be: its bdSeq as it moves (a few bytes, once a session), its
whole declaration, devices and their metrics included, `write-after-ms` after
it changes - once for a burst of `PutDevice` calls, and not at all when the
same declaration is put again, as a gateway's application does on every
reconnect, so a server killed comes back with it complete - and its current
values at a clean stop - never on every change.
The diagnostics log keeps comings and goings in memory, and writes what is
wrong backed off and in batches ([diagnostics.md](diagnostics.md)). A
gateway-shaped load - 50,000 metrics, 45 devices, 10,000 values a second -
writes nothing while it runs.

## Metrics

`metrics:` (or `--metrics-port`, or `MODBEE_METRICS_PORT` - a setting of the section alone turns it on) serves `GET /metrics` in the Prometheus text
format, `GET /healthz`, `GET /readyz` and `GET /health` ([above](#health)):

| | Answers | Means |
| --- | --- | --- |
| `/healthz` | `200 ok` | **Liveness**: the process answers. Restart it only if this fails |
| `/readyz` | `200 ready`, or `503 not ready: <why>` | **Readiness**: give it clients. Not ready while the broker is not running, or while Kafka cannot be reached |
| `/health` | JSON, `200` or `503` | **The pipes**: 503 while a mapping is stalled - not reading what waits, partitions not held, Kafka away for `down-after` ([Health](#health)) |

Kafka holds publishers' acknowledgements, so a server that cannot reach it
cannot finish a QoS 1 or 2 publish - it is alive, and not ready.
`/readyz` turns `503 not ready: Kafka cannot be reached` the moment
librdkafka reports that every broker is down, and back to ready when its
statistics (every 5 seconds, `statistics.interval.ms`) show a broker up again (or Kafka acknowledges a
record). The broker's own questions to Kafka (every 10 seconds) count too,
so a server whose only mappings are `kafka-to-mqtt` turns not ready as well.
One with no Kafka at all always reads ready.

Besides the broker's own counters
(`modbee_connections`, `modbee_messages_published_total`, …), the memory
and the guard:

| Metric | |
| --- | --- |
| `modbee_memory_resident_bytes` | The server's resident memory |
| `modbee_memory_budget_bytes` | The memory it may use (`memory`): the guard is a percent of it |
| `modbee_container_memory_used_bytes`, `modbee_container_memory_limit_bytes` | Its container's, every process in it - in a container only |
| `modbee_overloaded` | 1 while the memory guard holds |
| `modbee_overload_episodes_total` | Times the guard has taken hold |
| `modbee_overload_refused_total` | Publishes refused or dropped, and SetValues' values refused, while it held |
| `modbee_queued_messages`, `modbee_queued_bytes` | What the sessions hold now |
| `modbee_kernel_listen_drops_total` | Connections the kernel dropped before the server could take them - a listen backlog full (`listen-backlog`). Every listener in its network namespace: in a container, the server's own. Linux only |

each managed connection (Application API) and each Sparkplug edge node on
one:

| Metric | |
| --- | --- |
| `modbee_connection_up{connection}` | 1 while it is connected |
| `modbee_connection_messages_in_total`, `_out_total`, `modbee_connection_bytes_in_total`, `_out_total` | Its traffic |
| `modbee_connection_outbound_waiting{connection}`, `modbee_connection_outbound_unwritten_bytes` | What waits to go out now: its back-pressure |
| `modbee_connection_stored_messages{connection}`, `modbee_connection_stored_bytes` | Held for the other broker (store and forward) |
| `modbee_sparkplug_edge_node_born{edge_node}` | 1 while it is born |
| `modbee_sparkplug_edge_node_births_total{edge_node}` | Its births, NBIRTH and DBIRTH |
| `modbee_sparkplug_edge_node_values_sent_total`, `_values_kept_total` | SetValues' values published, and kept to go as history |
| `modbee_sparkplug_edge_node_busy_refused_total{edge_node}` | SetValues calls refused while its link was behind |
| `modbee_sparkplug_edge_node_history_values`, `_history_bytes`, `_history_lost_total` | What it keeps while not born, and what a limit gave up |
| `modbee_sparkplug_edge_node_replay_held`, `_replay_lost_total` | Live values held until proven delivered, and those its window could not keep |
| `modbee_sparkplug_edge_node_set_values_wait_p99_microseconds`, `_run_p99_microseconds` | SetValues: how long recent calls waited to run, and ran (99th percentile) |

and each Kafka mapping:

| Metric | |
| --- | --- |
| `modbee_kafka_mqtt_to_kafka_send_total{mapping}` | Records handed to the producer |
| `modbee_kafka_mqtt_to_kafka_success_total{mapping}` | Acknowledged by Kafka |
| `modbee_kafka_mqtt_to_kafka_failed_total{mapping}` | Refused by Kafka or the producer, since the server started. Why the last one failed is in `Kafka.Status` (`last_failure`, `last_failure_ms`) and `/health` (`lastFailure`), and the [diagnostics log](diagnostics.md) has a warning naming the reason (at most one a second; repeats folded together) |
| `modbee_kafka_mqtt_to_kafka_queue_full_total{mapping}` | Of those: refused at once because the producer's queue was full - Kafka slower than the flow, or down longer than what may be kept |
| `modbee_kafka_mqtt_to_kafka_retried_total{mapping}` | Deliveries that failed for a reason that passes (Kafka down, a timeout) - kept and sent again, not failed ([when Kafka is down](#when-kafka-is-down)) |
| `modbee_kafka_mqtt_to_kafka_held{mapping}` | Records kept now, to be sent again once Kafka takes them |
| `modbee_kafka_mqtt_to_kafka_too_large_total{mapping}` | Over `max-record-bytes` |
| `modbee_kafka_mqtt_to_kafka_latency_seconds_sum{mapping}` | Produce-to-acknowledgement time; divide by `success_total` |
| `modbee_kafka_kafka_to_mqtt_polled_total{mapping}` | Records read |
| `modbee_kafka_kafka_to_mqtt_published_total{mapping}` | MQTT messages published |
| `modbee_kafka_kafka_to_mqtt_invalid_total{mapping}` | Records that made no valid MQTT message |
| `modbee_kafka_kafka_to_mqtt_refused_total{mapping}` | Records the broker could not take, dropped: a subscriber's queue was full, or the retained store was full |
| `modbee_kafka_kafka_to_mqtt_waits_total{mapping}` | `when-full: wait`: times a partition stopped until the sessions had room |
| `modbee_kafka_kafka_to_mqtt_waiting{mapping}` | `when-full: wait`: partitions stopped for room now |
| `modbee_kafka_kafka_to_mqtt_stale_total{mapping}` | Records dropped as older than `max-age` |
| `modbee_kafka_kafka_to_mqtt_stalled{mapping}` | 1 while the mapping is stalled |
| `modbee_kafka_kafka_to_mqtt_assigned_partitions{mapping}` | Partitions its consumer holds |
| `modbee_kafka_kafka_to_mqtt_partitions{mapping}` | Partitions its topics have |
| `modbee_kafka_kafka_to_mqtt_lag{mapping,topic,partition}` | Records waiting in each assigned partition |
| `modbee_kafka_kafka_to_mqtt_last_polled_timestamp_seconds{mapping}` | When it last read a record (Unix seconds; 0 never) |
| `modbee_kafka_kafka_to_mqtt_last_published_timestamp_seconds{mapping}` | When it last published one |
| `modbee_kafka_kafka_to_mqtt_recoveries_total{mapping}` | Times the watchdog moved it on or made it anew |
| `modbee_kafka_kafka_to_mqtt_skipped_total{mapping}` | Records Kafka deleted before they were read |
| `modbee_kafka_mqtt_to_kafka_stalled{mapping}` | 1 while the mapping is stalled |
| `modbee_kafka_reachable` | 1 while Kafka answers |
| `modbee_kafka_stalled` | 1 while any mapping is stalled |
| `modbee_kafka_held_acknowledgements` | PUBACK/PUBRECs waiting on Kafka now |

An alert on `modbee_kafka_stalled == 1` for a minute, or on
`time() - modbee_kafka_kafka_to_mqtt_last_polled_timestamp_seconds` while
`lag` is above 0, finds a downlink that has stopped.

---

## What Kafka keeps

Kafka is not a queue that empties as it is read: each topic is a log on disk,
and a record stays there for the topic's retention time - **seven days** by
default (`log.retention.hours`) - however many consumers have read it. A
consumer, or a new mapping, can start from the beginning.

**Retained messages** can be kept in Kafka too, so they survive a restart of
modbee - `retained: store: kafka`:

```yaml
retained:
  store: kafka
  topic: modbee-retained     # the default; created, compacted, if missing
  cluster: main              # needed only with more than one cluster
```

The topic is *compacted* (`cleanup.policy=compact`): Kafka keeps the newest
record for each key, which is the MQTT topic, so it holds exactly the current
retained set - one record per topic, a cleared topic removed in time. Each
record is the payload, with the QoS and MQTT 5 properties as `mqtt-*` headers,
as the pipe writes them, so anything that reads Kafka can read it. modbee
reads it all back when it starts, before it accepts a client.
[docker.md](docker.md#where-messages-are-kept) compares it with `memory` and
`file`.

## Limits

- **User properties:** a message published from Kafka carries at most the
  library's `MQTT_MAX_USER_PROPERTIES` (8 by default); further ones are
  dropped.
- **Throughput:** measured on one PC (8 shards, a single Kafka broker in a
  container): 400,000 QoS 1 messages a second from 1,000 publishers, every
  PUBACK held for `acks: all`, none refused. That was the highest rate tried,
  not a ceiling that was found.
