# The Application API

Devices speak MQTT to `modbee-mqtt serve`. **Your application** - a platform
backend, a gateway's own software - can speak to it a different way: over
the Application API, gRPC on a local socket, with no MQTT library at all.

The contract is [`proto/modbee/app/v1/app.proto`](../proto/modbee/app/v1/app.proto).
The server answers all seven of its services:

| Service | What it is for |
| --- | --- |
| `System.Hello` | What this server is, which API version it speaks, and what it can do (`features`) |
| `Messages` | **Every device's messages, shared by your application's instances, and messages back to the devices** - [below](#messages) |
| `Connections` | **MQTT connections the server keeps to other brokers for your application** - [below](#connections-to-other-brokers) |
| `Sparkplug` | **Sparkplug B, decoded and encoded** - [below](#sparkplug-b) |
| `Authority` | **Your application decides who may log in, and what each login may do** - [below](#logins-decided-by-your-application) |
| `Kafka` | **The Kafka pipe's clusters and mappings, changed while it runs** - [below](#kafka) |
| `Admin` | **Logins, site keys, sessions, kicks, retained messages, listeners, TLS, counters, settings, events, backups, the diagnostics log** - [below](#administration-and-rest), and the same calls as JSON over HTTP |

Every call is also a command - `modbee-mqtt sessions list`, `modbee-mqtt listeners set --port 1884` - with the
call's own fields as its flags ([cli.md](cli.md#the-application-api-from-the-command-line)), and the server is
started with flags alone (`serve --api unix:<path> --api-token-file <file> --authority --events`).

`Hello`'s `features` lists what a server serves (`authority`, `messages`, `connections`, `admin`), and what
it added since (`connections.subscriptions`: subscription options on a connection; `admin.listeners`:
`PutListeners`; `admin.listeners.extra`: named listeners, `PutListeners` `extra`; `events.handshake`; `sparkplug.codec`; `sparkplug.host`; `sparkplug.edge`; `sparkplug.structures` - the edge node's templates, arrays and DataSets; `sparkplug.aware`; `kafka`: the `Kafka` service; `connections.kafka`: a connection over Kafka; `admin.backup`: `Backup`; `events.live`: `GetEvents` and `PutEvents`; `admin.log`: `ListLog`;
`messages.exclude-filters`: `ConsumeOpen.exclude_filters`; `stats.dropped-by-cause`: `StatsReply.dropped_*`;
`stats.bytes`: `StatsReply.bytes_in` and `bytes_out`; `groups.oldest`: `GroupInfo.oldest_ms`; `groups.keep`: `ON_FULL_KEEP`, `max_disk_bytes` and the disk fields of `GroupInfo` and `StatsReply`;
`connections.reading-held`: `ConnectionInfo.reading_held`, `read_holds`, `read_held_ms`;
`kafka.wait-when-full`: `wait_when_full` on a Kafka-to-MQTT mapping; the edge node's
`sparkplug.edge.quality` - a Quality with each value, `sparkplug.edge.transient` - `is_transient` with it,
`sparkplug.edge.properties` - properties in its births,
`sparkplug.edge.devices` - `PutDevice`, `DeleteDevice` and `PutEdgeNode` changed in the session,
`sparkplug.edge.history-limits` - `history_max_bytes` and `history_max_age_ms`, `sparkplug.edge.history-rate`,
`sparkplug.edge.history-first`, `sparkplug.edge.watch` - `WatchEdgeNodes`; and the host's
`sparkplug.host.properties` - every birth's properties and the latest Quality in `ListNodes`), so an application asks
rather than guesses.

**`System.Attach`** is an instance's presence. Open it with the messages to
publish should the instance vanish - its Wills, as an MQTT client has one:

```js
const attach = system.Attach(metadata());
attach.write({ open: { instance: 'backend-1', wills: [
  { topic: 'spBv1.0/STATE/host-1', payload: offline, qos: 1, retain: true } ] } });
// ... and on a clean shutdown:
attach.write({ close: {} }); attach.end();
```

A stream that ends without `close` - the process killed, the socket gone -
has its Wills published, in order. One that closes first has none.

---

## Turning it on

On a server installed with `modbee-mqtt service install`, one command - TCP on
this machine, with a token you choose:

```bash
modbee-mqtt config set api.grpc=tcp://127.0.0.1:7660 api.token=<token> --restart -u admin -P <password>
```

In a `modbee.yaml` (the Docker image's way):

```yaml
api:
  grpc: ["unix:/run/modbee/api.sock"]
```

Or with flags alone: `modbee-mqtt serve --api unix:/run/modbee/api.sock
--api-token-file <file>` (`--api` repeats for a socket and a TCP address).

`modbee-mqtt serve` says where it listens:

```
modbee-mqtt serve: Application API (gRPC) on unix:/run/modbee/api.sock
```

- **The socket is the lock.** It is made readable and writable by the server's
  own user and group only (`0660`): put your application in that group, or
  run it as that user. A Unix socket's path is at most 107 bytes.
- **From another host**, add a TCP address. It must have TLS and a token -
  the server refuses to start otherwise:

  ```yaml
  api:
    grpc: ["unix:/run/modbee/api.sock", "tcp://0.0.0.0:7660"]
    tls:
      cert: /etc/modbee/api.pem
      key: /etc/modbee/api.key
      client-ca: /etc/modbee/apps-ca.pem    # optional: callers present a certificate it signed
    token-file: /run/secrets/modbee-api     # or token: <the token itself>
  ```

  Every call then carries the token as gRPC metadata,
  `authorization: Bearer <token>`, on the socket as well; one without it is
  refused `UNAUTHENTICATED`.
- Any gRPC library reaches it: `@grpc/grpc-js` for Node.js
  (`unix:/run/modbee/api.sock` is a valid target), `google.golang.org/grpc`
  for Go, `grpcio` for Python. The standard `grpc.health.v1.Health` service
  answers too, for a supervisor's health check.
- The server needs gRPC to serve it: a build where gRPC was not found says
  so and does not start with an `api:` section (Ubuntu/Debian:
  `libgrpc++-dev protobuf-compiler-grpc libprotobuf-dev`). The Docker image
  and the Windows build have it.
- **An application on the same machine, on Windows as on Linux**, can use TCP
  on loopback with the token alone - no TLS, since nothing off the machine
  reaches it:

  ```yaml
  api:
    grpc: ["tcp://127.0.0.1:7660"]
    token-file: /run/secrets/modbee-api
  ```

  That is how it is reached on Windows ([windows.md](windows.md)); the
  server refuses a loopback address without a token.
- **The server in Docker, your application beside it** (on the host, or in
  another container): TCP inside the container with `plain: true` - no TLS,
  the token still required - and the port published on `127.0.0.1` only, or
  kept on the Docker network. Every setting comes from the environment as
  well ([docker.md](docker.md#the-application-api)):

  ```yaml
  environment:
    MODBEE_API_GRPC: tcp://0.0.0.0:7660
    MODBEE_API_PLAIN: "true"
    MODBEE_API_TOKEN: ${MODBEE_API_TOKEN}     # or MODBEE_API_TOKEN_FILE: /run/secrets/...
  ports:
    - "127.0.0.1:7660:7660"
  ```

  `api.plain` is a promise that nothing else reaches the port; the server
  cannot check it, so it is never the default.
- **The token**: `api.token` (the token itself) or `api.token-file` (a file
  holding it) - or `MODBEE_API_TOKEN` / `MODBEE_API_TOKEN_FILE`.

---

## Messages

### Reading every device's messages: `Messages.Consume`

Open a stream, send `open` with a **group** name and the topic filters it
wants, and the messages arrive, one `Delivery` each. Acknowledge each one
(`ack`, by its `id`) once you have handled it - stored it, acted on it - not
before.

```js
call.write({ open: { group: 'platform', filters: ['#'], maxInFlight: 100 } });
call.on('data', (down) => {
  if (down.delivery) { handle(down.delivery); call.write({ ack: { ids: [down.delivery.id] } }); }
});
```

**Run as many instances as you like with the same group: they share it.**

| | |
| --- | --- |
| **One device, one instance, in order** | Every message is dealt to the instance its publisher's client id hashes to, so one device's messages reach one instance, in the order the server took them. A managed connection's messages carry no publisher (MQTT does not say who published what a server hands on): one Sparkplug edge node's (`spBv1.0/<group>/<type>/<node>/...`) stay together, and other topics each their own. An instance joining or leaving moves only its own share (`pick: PICK_ROUND_ROBIN` turns this off) |
| **Nothing is lost when an instance stops** | What it had been sent and not acknowledged - killed, crashed, restarting - goes to the others, marked `redelivered`. A message can therefore arrive twice: handle it so a repeat is harmless (store it under the device and its own time) |
| **The group outlives its instances** | With none connected, a named group keeps collecting, and what waited arrives marked `replay` when one is back. One nobody opens for `expiry_seconds` (a day by default) is dropped |
| **And the server, with `sessions: store: file`** | A named group and every message it holds that nobody has acknowledged are kept beside the sessions (`groups.db`), and a QoS 1 or 2 device's acknowledgement waits until its message is written - so a restart, an upgrade or modbee killed outright loses none of them. After it the group is collecting again before any instance opens it, and what it held arrives marked `replay` and `redelivered` (the server cannot know which had been sent). Without it, a restart starts every group afresh. A stream of its own (`group: ""`) is never kept |
| **One group never holds up another** | What a group does once it holds all it may - its share of `api.group-memory-mb` (an eighth of the server's memory, divided among the groups; one under its share still takes while the groups together are under it) or `api.max-queued` messages (100,000) - is its `on_full`. **`ON_FULL_KEEP`, the default** (no `on_full` given): a named group keeps its newest messages **on disk** past that, up to its share of `api.group-disk-mb` (the total divided among the named groups) or its own `max_disk_bytes`, and past that too drops its **oldest** - that group alone, counted in `GroupInfo.dropped_oldest` and said in the diagnostics log at most once a second. It never refuses a device or holds a connection back. Its application, back, reads everything still kept, in order, the oldest first; what is on disk outlives a restart. Disk is written only for a group that is behind or has nobody reading: one that keeps up never touches it. A stream of its own (no group name), a server that keeps nothing on disk (`sessions: store: memory`, or `api.group-disk-mb: 0` for an SD card or eMMC) drops its oldest once its memory share is full. **`ON_FULL_REFUSE`**, asked for: a device publishing at QoS 1 or 2 is told `0x97` Quota exceeded and keeps the message to send again; QoS 0 is dropped and counted - and on a managed connection the connection stops reading, so **every** group on it waits with it: for a group that must never lose anything, best alone on its connection. **`ON_FULL_DROP`**: the new message is dropped and counted. A group opened again with another `on_full` or `max_disk_bytes` takes it. `GroupInfo` `queued` (memory and disk), `queued_bytes`, `queued_on_disk`, `disk_bytes`, `disk_limit`, `dropped_oldest`, `on_full` for a group; `Admin.Stats` `groups_held_bytes`, `groups_held_limit`, `groups_full_by_bytes`, `groups_on_disk`, `groups_disk_bytes`, `groups_disk_limit`, `groups_dropped_oldest` for them all |
| **Opening streams** | Consume streams are opened at most `api.consume-opens` a second (100 a CPU), and `api.consume-opens-per-client` from one client address (a fifth of that): past either, an open is answered `RESOURCE_EXHAUSTED` with trailing metadata `retry-after-ms`, counted in `Admin.Stats` `consume_opens_refused` - a client opening streams in a loop cannot take the server's time from the others |
| **Large calls** | Sparkplug calls that carry an edge node's declarations - `PutEdgeNode`, `GetEdgeNode`, `ListEdgeNodes`, `PutDevice`, `ListNodes` - run at most `api.large-calls` at once (one a CPU, at least 2): past it, a call is answered at once `RESOURCE_EXHAUSTED` with trailing metadata `retry-after-ms` (about how long one takes), counted in `Admin.Stats` `large_calls_refused` - a client polling a node of tens of thousands of points cannot take the CPU and memory from the rest, and a call whose caller has given up is not started |
| **Flow** | An instance is given at most `max_in_flight` unacknowledged messages at once (1000 by default), and at most `max_in_flight_bytes` of them in bytes (topic and payload; 0: no byte limit); acknowledge to get more. Several groups of one process can share one byte limit: `budget` names it and `budget_bytes` sizes it - births of megabytes cannot pile up past the memory the application has. An instance always has one in flight, so a message larger than either still goes |
| **Not now** | `retry` with an `after_ms` sends one again later, to any instance |

Each delivery says who published it, which a device cannot fake: its
`publisher` (`client_id`, the `login` the server checked, and the login's
`tag` from its [scope](#the-scope)), `broker_time_ms` - when the server took
it, a clock you can trust - and the MQTT 5 properties it was published with.

- **`$` topics** come only when a filter names them (`$modbee/provision/+/request`).
- **`events: true`** adds client events - connected, disconnected, subscribed,
  unsubscribed, a publish, subscribe or CONNECT refused, a TLS handshake that
  failed (`ClientEvent.address`, `detail`; `listener`: the [named
  listener](#named-listeners) it came through) - dealt like the messages: to the instance that gets that
  client's messages, in order with them, acknowledged by `id`. The server
  needs `events: enabled`, `serve --events` or `Admin.PutEvents`
  ([events.md](events.md)).
- **`exclude_origins`** keeps messages your application published itself
  (with that `origin`) out of the group.
- **`exclude_filters`** keeps topics out though a filter matches them: a
  `#` group with `exclude_filters: ["spBv1.0/#"]` leaves Sparkplug to the
  group that consumes it, and the server delivers it once. Kept with the
  group, across a restart.
- **`group: ""`** is a stream of its own, gone when it ends.
- `Messages.ListGroups` lists the groups - members, what each holds
  (`queued`, `in_flight`), what it refused, and `oldest_ms`: when the server
  took the oldest message it holds, so how far behind your application is
  in time; `Messages.DeleteGroup` removes one nobody is connected to.

[`examples/app-api/nodejs/consumer.js`](../examples/app-api/nodejs/consumer.js)
is a whole member: start two, kill one mid-stream, and every message still
arrives.

### Sending to the devices: `Messages.Publish`

`Publish` routes a message - topic, payload, QoS, retain, MQTT 5 properties -
to the devices subscribed to it. `PublishStream` does the same for a stream
of them, each answered by its `request_id`. `origin` names who published it,
for `exclude_origins` and for the `publisher.origin` a group sees. When the
answer comes is up to you (`confirm`):

| `confirm` | Answered |
| --- | --- |
| `CONFIRM_ACCEPTED` (the default) | Once the server has taken it: `PUBLISH_ACCEPTED`, with how many subscribers it `matched` - no acknowledgement is waited for. Nobody subscribed: `PUBLISH_NO_SUBSCRIBERS` (a retained message is still kept) |
| `CONFIRM_DELIVERED` | Once **every subscriber it reached has acknowledged it** - PUBACK at QoS 1, PUBCOMP at QoS 2 - on whichever CPU core's share of the server each one is: `PUBLISH_DELIVERED`, with how many it `matched`. Nobody subscribed: `PUBLISH_NO_SUBSCRIBERS` at once |

The wait is bounded by the call's gRPC deadline (ten seconds without one).
When it comes first the answer is `PUBLISH_PARTIAL`, with how many
`acknowledged` and how many are `pending` - a subscriber that is offline
counts as pending, and its message waits in its session. A subscriber that
never could have it (its queue full, the message expired or too large for
it) also makes it `PARTIAL`. Use it for a command that must have reached its
device before your application goes on; a store-and-forward outbox deletes
only what came back `PUBLISH_DELIVERED`.

---

## Sparkplug B

Sparkplug is kept once, here: your application needs no Sparkplug codec of its own.

| | |
| --- | --- |
| **Read** | `ConsumeOpen.sparkplug: true`: a delivery on `spBv1.0/...` comes with `sparkplug` - what it is (`SPARKPLUG_NBIRTH` ... `SPARKPLUG_STATE`), its group, node, device or host id, and its payload typed: every datatype of Sparkplug B 3.0, arrays unpacked, datasets, templates (definitions and instances), property sets and their lists, metadata, `is_historical`, `is_transient`, nulls. A compressed payload (`SPBV1.0_COMPRESSED`, DEFLATE or GZIP) arrives inflated, with `compressed` set. One that cannot be read says why in `error`; the delivery still has its bytes |
| **Write** | `PublishRequest.sparkplug`: the payload typed, encoded here in place of `message.payload` (`sparkplug_compress` to DEFLATE it). A value its datatype cannot carry is `INVALID_ARGUMENT` |
| **On their own** | `Sparkplug.Decode` (a topic and bytes) and `Sparkplug.Encode` (a payload, to bytes) |
| **A Host Application, in the server** | `Sparkplug.PutHost` on one of its connections - one to another broker, or `this_server: true` for the server's own devices. Its STATE becomes the connection's Will, born at each connect with the Will's own timestamp, made offline before an intended stop (`DeleteHost`) and born again if anything says otherwise. It follows every node's session - bdSeq, seq, aliases - and asks a node to rebirth when its stream cannot be trusted: a gap the reorder window (`reorder_timeout_ms`, 2000) did not close, data from a node with no birth, an alias no birth gave, a payload that does not decode, and every node when its own session begins, those it saw born before a restart of the server too (kept with it in the state directory): a node that stayed up and has nothing to report is listed again without waiting for its next value - at most once a `rebirth_min_interval_ms` (60000) per node. It follows up to `metric_limit` (1,048,576) metrics a node; `SparkplugHostInfo.nodes_refused` and `metrics_refused` count what it could not, and the log says so. It remembers the server's `sparkplug: offline-nodes-max` offline nodes (a 64th of its memory, 16 kB a node); past them the one offline longest is let go - its births, names and values - counted in `nodes_forgotten` and said in the log, and it births again when it comes back. It answers for its `groups` and only those (none: every group) - what arrives on the connection for another group, through a subscription of anyone else's, is never tracked or asked to rebirth, so several hosts and their nodes can share one broker. Put again with only its groups or limits changed, a running host keeps its session: no new STATE, no rebirth of the groups it keeps; a group added is subscribed at once and its nodes asked as their messages come. Kept in the state directory, up while your application restarts |
| **What it delivers** | On a Consume stream on its connection (`sparkplug: true`), data that carries only aliases arrives with the names and datatypes the births gave them, so an `Int8` reads as one. `stale`: an NDEATH of a session already replaced - not a death. `gap`: seq skipped |
| **What it knows** | `Sparkplug.ListNodes`: each node's session (online, bdSeq, last seq, messages, gaps, rebirths asked, `offline_at`), its devices and which are online (`devices_online`), every metric its births declared - name, alias, datatype - and the last value of each: numbers, bools, text, bytes, arrays, DataSets and Templates, `stale` (with `stale_at`) once its device or node has died: the DDEATH's timestamp, or the host's time of the NDEATH, as the specification has a host mark them. And what each birth said of each metric, every property (`properties`: engUnit, ranges, Description, Format, readOnly, a node's own keys), with `Quality` the latest - the birth's, then the last a data message gave (`quality`, unset when none was said). The host keeps the births as they arrived, so an application restarted while the host stayed up reads it all here, and asks no node to be born again for it |
| **Several servers and a primary host** | An edge node with a `primary_host_id` on a connection with more than one server follows the host: when its STATE goes offline on one server the node ends its session and the connection moves to the next ([tck-id-operational-behavior-primary-application-state-with-multiple-servers-walk]); `primary_check_seconds` does not move it back to the first while it does |
| **An Edge Node, in the server** | `Sparkplug.PutEdgeNode` on one of its connections (a host or an edge node on each: one Will; not one that reconnects only when asked, since taking the Will ends its session): the library's TCK-tested node - NDEATH the connection's Will with a new bdSeq each session, an NBIRTH and a DBIRTH per device from what it declares (aliases its own, units, ranges, deadbands, writable metrics), NDATA and DDATA as `SetValues` sets them, a rebirth when a host asks, and a `primary_host_id`'s STATE waited for. While it is not born, values set are kept on disk and sent, oldest first, with `is_historical` once it is - Sparkplug's own store and forward (`history_max`, 100000) - and the newest is each metric's current value, so the NBIRTH carries it, as current. Its bdSeq is kept in the state directory as it moves (a few bytes, once a session), so a server restarted, or killed, births with the next bdSeq, never zero again; its whole declaration, every device and metric, is written `write-after-ms` after it changes - once for a burst of `PutDevice` calls, and not at all when the same declaration is put again ([what is written](kafka.md#what-is-written-to-the-disk)) - so a server killed comes back with it complete; its current values are written at a clean stop, so a restart births with what was last set - never on every change, which would wear a gateway's flash (after a kill, your application sets its values again as its stream reconnects). Live data written into a link that died unnoticed is sent again after the next birth, `is_historical` (a replay window that grows with what flows - from twice its metrics, at least 4096, up to `replay_window` or the server's `sparkplug: replay-window-max` - proven delivered every second while values flow, and at once when it is half full) - and what waits in the window `write-after-ms` (5 s) unproven goes on disk too (`outbox.db`; under either sync setting), so a server killed or a power cut before the link was known dead sends it after the restart, in order, at the times first sent; a server stopped on purpose first waits up to 2 s for proof that what it holds arrived, and keeps what is not proven the same way. Text and other span values are not held. The node holds its NCMD and DCMD subscriptions for its whole session, whatever your application's groups on the connection do: it answers a rebirth request itself, attached or not; any other command no group on the connection takes - your application's own stream (`group` "") closed - is dropped, never kept for later (a write applied late is worse than none), and counted (`commands_unclaimed`); a named group keeps what comes for its next member. QoS 0, as all Sparkplug data: what it sent leaves the disk once the broker has answered a probe the node sent after it (an UNSUBSCRIBE round trip, within a moment), and goes again after the next birth only if the link dropped, or a rebirth withdrew it, before then (a historian sees the same timestamp twice, not a gap) - `SparkplugEdgeNodeInfo.history` comes back to 0 once it has gone. A host's writes reach your application on the connection, as NCMD and DCMD with names filled in (`ConsumeOpen.sparkplug`). `SetDeviceState` sends a DBIRTH or DDEATH; `RebirthEdgeNode` a new birth. `rebirth_on_host_online`: born again (the same session and bdSeq) whenever a host's STATE comes online after its birth - at most once a second, hosts arriving together sharing one - for a node serving several hosts, none of them its primary, which a host that comes online later would otherwise not learn until data made it ask; not for the retained STATE of a host online before the birth. Every metric datatype: numbers, Boolean, String, Text, UUID, Bytes, File, DateTime, the arrays (`array_value`), DataSet (`dataset_value`) and Template |
| **A value's quality** | `SetValues` takes a `Quality` property with a value (Int32: 192 Good, 0 Bad, 500 Stale - the codes Sparkplug allows), when it changes: a point whose read failed goes Bad and its device stays born. Published with the value in its NDATA or DDATA - a change of quality alone is news, whatever the deadband - and in every data message while it is not Good; kept with it as history; in the next birth; and kept across a restart. Any other property, `metadata`, or another quality code is `refused` ("name: why"), never dropped |
| **A value's time** | `SetValues` takes each value's `timestamp` (now, without one), and every message that carries the value has it: its NDATA or DDATA, its history, and an NBIRTH or DBIRTH however much later - "the time at which the value of a metric was captured". Only the payload has the birth's own time. So a birth may carry a timestamp hours old, and the same one again in the next birth. A value the same as the last is not sent, but the next birth carries when it was last given. A null given, and a value of a bad quality, have theirs like any other; a metric never given a value is born null, stamped when it was declared: older than any value read of it since |
| **A transient value** | `is_transient` with a value in `SetValues`: of interest now, never to be stored. It is in its NDATA or DDATA, and in a birth while it is the metric's current value. It is never kept: not while the node or its device is not born (the reply counts it neither sent nor kept), not sent again as history after a link that died unnoticed, not on disk - after a restart the metric is born null until it is given a value. The next value without the flag is ordinary, and a change of the flag alone is news, whatever the deadband |
| **Properties in the births** | `SparkplugMetricDeclaration.properties`: Description, Format, readOnly, keys of your own - any type a property can be, PropertySets too, as long as they are (nothing cut) - published in every NBIRTH or DBIRTH beside engUnit (`units`), engLow / engHigh (`low` / `high`) and Quality. Not `Quality` (a value's), nor a key `units`, `low` or `high` already gives: `INVALID_ARGUMENT` |
| **Devices, changed while it runs** | `Sparkplug.PutDevice` adds a device, or replaces its metrics, in the session the node has: its DDEATH if it was born, then a DBIRTH with what it is now - the same bdSeq, new aliases from the node's one counter (never one an old declaration used), the values of metrics kept with the same name and datatype. Born unless `SetDeviceState` took it offline. `DeleteDevice`: its DDEATH, and it is gone. `PutEdgeNode` again with the same connection, group, node and primary host does the same for every device it changes, and a change to the node's own metrics or `templates` is a rebirth in the session (NBIRTH and every DBIRTH, the same bdSeq), as a host's Rebirth is; deadbands, `history_first` and the history settings need no birth. A Template definition a device needs that the node lacks is in the NBIRTH only: `PutDevice` with it births the node again. What was kept of a metric removed, or declared again as another datatype, is dropped and counted in `history_lost`; of every other metric it goes after the new birth, in its order, with its timestamps. What was kept of a device or metric the node does not know while your application has not declared it since the server started - a declaration on the disk older than yours - waits, in its place, for your `PutEdgeNode` or `PutDevice`, and is not dropped. A rebirth while history is being sent - a host's, `RebirthEdgeNode`, a redeclaration - withdraws the data still queued, as Sparkplug requires: what was sent and not yet confirmed goes again after the new birth, so a value may arrive twice, never not at all. Live data withdrawn this way is not sent again: the birth carries each metric's current value |
| **Pushed back** | `SetValues` answers `RESOURCE_EXHAUSTED`, nothing taken, while the server is over its memory guard or the node's link is behind - what it sent waits for its proof past half of `write-after-ms` (2.5 s), or its connection's client has no room: send the same again later. Nothing piles up in its memory or goes to its disk meanwhile; `busy_refused` counts them. `ConnectionInfo.outbound_waiting` and `outbound_unwritten_bytes` say what waits to go on a connection |
| **Live-only devices** | A device whose values are only watched while a screen is open: `PutDevice` with `live_only`, or named in `PutEdgeNode`'s `live_only_devices`. While the node is not born its values are neither sent nor kept - nothing of them goes to the disk, `kept` and `history_lost` never count them - and it and its metrics are not saved with the node's declaration, so putting and deleting one writes nothing; after a restart it is back once your application puts it again. Said on every call: a `PutDevice` without the flag, or a `PutEdgeNode` not naming it, makes it an ordinary device, and the reverse - neither is a birth. What is published while born is the same either way |
| **Tuned while it runs** | `Sparkplug.TuneEdgeNode` changes how fast it sends what it kept (`history_rate`), how much it keeps (`history_max`, `history_max_bytes`, `history_max_age_ms`) and its `replay_window`, on the node as it runs: no birth, its devices untouched (`PutEdgeNode` would replace them). Twenty gateways back at once can be told to send their history slower, and faster again once the platform has caught up |
| **Store and forward's limits** | What it keeps while not born is at most `history_max` values (100000), `history_max_bytes` bytes and `history_max_age_ms` old (0: no limit of that kind). Past one, the oldest go - samples first, `history_first`'s only when no sample is left - counted in `history_lost`. Every value lost is said, whatever the cause - a limit, its age, unreadable after a kill or a power cut, or of a metric a later declaration removed or retyped: a line in the server's log for each cause when it starts, how many so far again at most once a second while it goes on, and one when what it kept is empty again, with how many were lost; and `history_dropping` in `GetEdgeNode` and `WatchEdgeNodes`. `history_bytes`: what it takes on disk. In the state directory's `outbox.db`, not encrypted: protect the data folder |
| **History and live data** | Once born, what it kept goes out at `history_rate` values a second (1000; 0: as fast as the link takes it), at most 64 a message; live values never wait behind it - `SetValues` publishes them at once. Live values are kept until their delivery is proven (the replay window: from twice its metrics, at least 4096, growing as values flow up to `replay_window` or `sparkplug: replay-window-max`; `replay_lost` counts any let go; `replay_size`, `replay_held`, `replay_written` say what it is doing). `values_sent` and `values_kept` count what `SetValues` published and kept; `set_values_wait` and `set_values_run` time its last 1,024 calls, and written to the disk only if one waits 5 s unproven ([what is written](kafka.md#what-is-written-to-the-disk)). Several values of one metric in one `SetValues` (a second of a fast tag) each go, in order, with their own timestamps, in one data message where they fit; each is held to the deadband, and "the same value again" is not sent, against the one before it; the metric's current value is the last one given; `sent` counts what was published. A declaration with `history_first` (an event: a rule's notification, a link failing) drains before the rest, oldest first in each. Each device's history goes in its own order: one taken offline (`SetDeviceState`) waits for it, in its place, and the other devices' and the node's own go on |
| **Watching** | `Sparkplug.WatchEdgeNodes`: every change of the edge nodes named (all, for none) as it happens - born, its primary host, births, bdSeq, devices online, `history_dropping`, a `deleted` one - and their history's counts at most once a second, starting with each one's state now; its spec without metrics or templates (`GetEdgeNode` has them). A server stream, ended by cancelling it; `modbee-mqtt sparkplug-nodes watch`. A caller that reads slower than they change gets each one's newest state, not every change: what waits for it is at most one each (`Connections.Watch` too) |
| **Commands to the edge node** | Every NCMD and DCMD reaches your application on the connection - to a metric declared `writable` or not, and one it never declared: the node applies none itself, so check `writable` (and the value) before acting. Node Control/Rebirth it answers itself |
| **PLC structs** | A struct or UDT is a Template. Its definition goes in the edge node's `templates` (a name, and the members with their datatypes and starting values, and any parameters) and is published in every NBIRTH; a metric declared `DATATYPE_TEMPLATE` is an instance, set with a `template_value` whose `template_ref` names a definition - in a birth with every member, in data with those that changed. A member may be a Template too (a struct in a struct), an array or a DataSet. `SetValues` answers `refused` ("name: why") for a value its metric cannot take - an instance of a definition the node does not have, an array metric given a number; the same value again is neither sent nor kept as history |
| **Sparkplug Aware** | `Sparkplug.PutAware` (or `serve --sparkplug-aware`, `sparkplug: {aware: true}`): every NBIRTH and DBIRTH the server's clients publish kept, retained and byte for byte, on `$sparkplug/certificates/spBv1.0/<group>/NBIRTH/<node>` (`.../DBIRTH/<node>/<device>`), and cleared by its death - an NDEATH clears its devices' too - so a host that starts late reads every dictionary without asking for a rebirth. Every login may read them; none may write them. Turned off live, it clears what it kept |
| **Commands** | `Sparkplug.Write`: an NCMD (or with `device`, a DCMD) of metrics by name, sent by the alias and at the datatype their birth gave - any datatype, Node and Device Control metrics too (Next Server, Scan Rate, Reboot; one the birth left out goes by its name). Only to what is born now: to a node the host has no live birth of, a device not born (never, or dead since), or a metric whose node or device died, it is `FAILED_PRECONDITION`, `sent: false`, naming what is not born - an alias is good only for the session that gave it, so such a command could carry neither a name nor an alias its node knows. Lease or rebirth it and write again. `Sparkplug.Rebirth`: now, unlimited - a person asked |
| **Ids** | A group, edge node, device or host id is UTF-8 without `/`, `+` or `#`, not empty, and on the server at most 127 bytes (47 in a board's build): a UUID and a prefix fit. A refusal names the id and says why - its length and the limit, or the character it has |

A value is in the field its datatype names: `Int8`-`Int64` in `int_value`, `UInt8`-`UInt64` and `DateTime` (ms since
1970) in `uint_value`, `String`/`Text`/`UUID` in `string_value`, `Bytes`/`File` in `bytes_value`, an array's elements
in `array_value` (`ints`, `uints`, `floats`, `doubles`, `booleans`, `strings`).

---

## Kafka

`Kafka.PutCluster` / `GetCluster` / `ListClusters` / `DeleteCluster`, `Kafka.PutMapping` / `GetMapping` /
`ListMappings` / `DeleteMapping`: the clusters, and the mappings between this broker's topics and Kafka's, with the
fields of modbee.yaml's `kafka:` section ([kafka.md](kafka.md)) and its rules - changed live and all or nothing, kept in
the state directory (`kafka.json`), and a publisher's acknowledgement already waiting on Kafka kept through any change
([kafka.md](kafka.md#changing-it-while-it-runs)). `Kafka.Status`: each mapping's counters (a kafka-to-mqtt one's
`lag` too), the acknowledgements waiting on Kafka now, and whether Kafka can be reached; `verdict` (`healthy`,
`starting`, `lagging` or `stalled`) and `health_json`, the document `GET /health` serves
([kafka.md](kafka.md#health)): each mapping's verdict and reasons, per-partition lag and offsets, when a record was last
read and published, and the watchdog's recoveries. A server built without librdkafka answers `FAILED_PRECONDITION`, and
Hello lists `kafka` only where it has it. REST: `/v1/kafka-clusters/{id}`, `/v1/kafka-mappings/{id}`,
`GET /v1/kafka-status`.

---

## Connections to other brokers

Your application can have the server hold an MQTT connection to another
broker for it - a customer's, the platform's (a gateway's uplink), one a
Sparkplug host or edge node lives on - with no MQTT library of its own. The
server's own client does it, so the connection stays up while your
application restarts.

`Connections.Put` with a `ConnectionSpec`: an `id`, the `servers` in order of
preference, the client id, login, TLS, keep-alive, session, Will.

| | |
| --- | --- |
| **Failover** | An attempt that fails moves to the next server. Connected to any but the first, it checks the first every `primary_check_seconds` (60) and goes back to it once it answers; when going back did not last, it checks half as often each time (a load balancer that takes TCP for a broker that is down does not move the connection every minute) |
| **Reconnecting** | As the library's own client does: a backoff from 1 s doubling to 60 s, each wait drawn at random from all of it (full jitter, so a site's gateways do not come back in step after an outage), started afresh only after a connection that stayed up 30 s - a broker that accepts and drops at once is not asked again every moment. `0x97` quota exceeded and `0x9F` connection rate exceeded wait at least a minute; `0x89` Server Busy between 2.5 and 5 s, never at once. `0x9C` Use Another Server or `0x9D` Server Moved with a Server Reference (in the CONNACK, or a DISCONNECT): the next attempt goes there, soon, and is said in the log - then back to its `servers` as before |
| **Kept** | Written to `connections.json` in `api.state-directory` (`/var/lib/modbee`), readable by the server's user only, and opened again when the server starts. `Put` again with a change reconnects; with none, nothing happens. `Delete` closes and forgets it |
| **Messages in** | A `Consume` stream with `connection` set to its id: the group's filters become the connection's subscriptions, and what the other broker sends arrives as any delivery does, its `connection` set |
| **Messages in, at load** | Read as fast as the other broker sends them. While a group on the connection that refuses when full (`ON_FULL_REFUSE`, asked for - not the default) is full - its application is behind - the connection **stops reading**, for every group on it: what it is behind by waits where it is kept, in the other broker's queue for the session, or in Kafka for a link over Kafka, and is read when the group has room. Nothing is taken and dropped. A group that keeps (`ON_FULL_KEEP`, the default) or drops (`ON_FULL_DROP`) when full never holds a connection back: it deals with its own overflow, so one group whose application is gone cannot stop the others. A group kept on disk whose writer has fallen behind counts as full until it catches up. `ConnectionInfo.reading_held` says it is holding back now, `read_holds` and `read_held_ms` how often and for how long |
| **What it says went wrong** | A filter the other broker refused - its subscription quota, a filter it does not allow - is in `refused_subscriptions` with why, counted in `subscriptions_refused`, logged, said in `last_error`, and asked for again at the next change of filters or session; it is never taken as subscribed. A message larger than the other broker takes (its Maximum Packet Size) is counted in `dropped_too_large` and said in `last_error` and the log |
| **Its sizes** | `max_queued_operations` (4096): what the connection holds waiting to be sent before Publish is refused. `store_and_forward.window` (256): kept messages in flight at once. Over Kafka, `kafka.max_message_bytes` (1 MiB), `queue_messages` (50,000) and `queue_bytes` (64 MiB) before the link stops reading Kafka, `receive_maximum` (4096), `max_retained` (10,000) |
| **How it subscribes** | QoS 1 for a filter in `filters`. `subscriptions` sets each filter's own: `qos` 0 to 2, and MQTT 5's `no_local`, `retain_as_published` and `retain_handling`. Two groups asking for one filter share one subscription - the higher QoS, and the retained messages if either wants them. Opening the group again with other options subscribes again with them; `ListGroups` shows what each filter has |
| **Messages out** | `Publish` with `connection` set. `CONFIRM_DELIVERED` answers when **the other broker** has acknowledged it (PUBACK, PUBCOMP); `PUBLISH_NOT_CONNECTED` when the connection is down - nothing was sent |
| **Store and forward** | `store_and_forward: {enabled: true}` - what a bridge does. Every publish on the connection is kept until the other broker has acknowledged it, and they go **in the order they were published**, at QoS 1 or more. Kept in memory while the link is up and keeping up - one acknowledged at once never touches the disk - and written to disk (`outbox.db` beside `connections.json`) when the connection is down, when one has waited `sessions.write-after-ms` (5 s) unacknowledged, or when memory holds more than 64 MiB of them. A restart or a link down loses none; a crash loses at most the last few seconds of what the link had not yet acknowledged. Answers: `PUBLISH_ACCEPTED` (up, on its way), `PUBLISH_STORED` (down: kept, sent when it is back), `PUBLISH_DELIVERED` (`CONFIRM_DELIVERED`, acknowledged before the deadline; `STORED` past it). A message the other broker refuses with `0x97` quota exceeded is kept, and nothing more is sent for a while (1 s doubling to a minute); one it refuses for good (not authorised, a topic it will not take) or this connection can never send (retained to a broker without retain, a QoS it does not offer) is given up and answered, so it does not hold up those behind it. Bounded by `max_messages` (100000) and `max_bytes` (64 MiB); full, `WHEN_FULL_REFUSE` refuses the new one (`0x97`) and `WHEN_FULL_DROP_OLDEST` gives up the oldest. A message whose Message Expiry Interval runs out while it waits is not sent, and one sent late carries what is left of it. `ConnectionInfo` says `stored`, `stored_bytes`, `oldest_stored_ms`, `stored_dropped`, `stored_expired`; `Delete` drops what it holds. `sessions: sync: full` puts each on the disk before it is answered, power loss and crash included |
| **This server itself** | `this_server: true`, no `servers`: a connection to the server, as one of its clients, with a login the server makes for it at each start - an ordinary one, every topic but the `$` ones - on a listener the server keeps for its own connections alone: loopback, a port the system picks, that login only (any other is refused, 0x87). So it is up with every device port closed (`--no-plain` and no TLS, a gateway's devices not let in yet), and stays up when the device listeners are turned off or moved. What a Sparkplug host or edge node on the server's own devices runs on. It holds a session on every shard (`local-s<k>-<client id>`), each sent only what that shard's devices publish, so every shard delivers its own devices' messages - one session took them all, and its shard did the work for every other; a device's messages still come in order. Retained messages come once, through shard 0's |
| **Over Kafka** | `kafka: {cluster, kafka_topic, kafka_topics, ...}`, no `servers`: Kafka is the link. The connection's client talks to a broker of its own inside the server, bridged to those Kafka topics in the envelope, so everything in this table works on it - a publish acknowledged once Kafka has it, store and forward through a Kafka outage, request/response, a Sparkplug host or edge node. `ConnectionInfo.kafka` says whether Kafka can be reached, records in and out, the lag; `BACKING_OFF` "Kafka cannot be reached" while it cannot. A Sparkplug host on it keeps its STATE on the MQTT connection `state_connection` names - Kafka has no Will. One of `servers`, `this_server` and `kafka`; `FAILED_PRECONDITION` in a build without Kafka; Hello lists `connections.kafka`. [kafka.md](kafka.md#kafka-as-a-connections-link) |
| **MQTT 5 at CONNECT** | The Will's properties (`will.properties`) and `will_delay_seconds`; `receive_maximum`, `topic_alias_maximum`, `maximum_packet_size` - what this end will take |
| **`RECONNECT_WHEN_ASKED`** | A connection that drops stays down (`CONNECTION_WAITING`) until `Connections.Reconnect`, which can bring a new Will for the next session - what a Sparkplug edge node needs, its NDEATH carrying a new `bdSeq` each time |
| **A refused login** | `0x86`, `0x87`, `0x8A`, `0x8C` (3.1.1: 4, 5): `CONNECTION_REFUSED`, with what the other broker said in `last_error`, and tried again every five minutes - never given up on, as an account fixed at the broker should come back by itself, but not every second, which gets a site banned. `Put` or `Reconnect` tries at once. Every other refusal backs off as above |
| **Slow links** | `connect_timeout_seconds` (30): DNS, TCP, TLS and the CONNACK together; `ack_timeout_seconds` (twice the keep-alive, at least 120) before a message counts as lost - on a cellular uplink a message can wait behind others, and giving up sooner sends it again on a link that was only busy. With store and forward, a message whose acknowledgement times out stays kept and goes again |
| **Ids** | Letters, digits and `. _ - : @`, at most 128, not starting with a dot: an id names the files of its TLS material beside `connections.json` |
| **Packet size** | It tells the other broker the largest packet it takes - 16 MiB, or `maximum_packet_size` if smaller (1 MiB over Kafka) - so at MQTT 5 a larger message is dropped there rather than sent to break the connection. At 3.1.1 it cannot say so. Its buffers start at 64 KiB and grow only for a packet that needs it, then shrink back: a Sparkplug birth of thousands of metrics is hundreds of kilobytes |

`Get` and `List` say each one's state, which server it is on, and its counts -
never its password or key. `Watch` streams every change of state.

TLS: `ca_pem` (empty: the system's trust store), and `certificate_pem` and
`key_pem` for mutual TLS, written beside `connections.json`. The name checked,
and sent as SNI, is `server_name` - for a broker reached at a site address or
an IP whose certificate names something else (a gateway's `gw.<id>`) - or,
empty, the server's `host`.

**A Sparkplug host on a broker you do not own**, built on nothing but this:
[`examples/app-api/sparkplug-host`](../examples/app-api/sparkplug-host/README.md),
which passes the Eclipse Sparkplug TCK's Host Application profile through the
API - its Will renewed on every connect with `RECONNECT_WHEN_ASKED`, its
STATE birth answered by the other broker's PUBACK.

---

## Administration, and REST

`Admin` is what an operator - or the platform's own console - does to a
running server, without restarting it:

| Calls | |
| --- | --- |
| `ListLogins` `GetLogin` `PutLogin` `DeleteLogin` `ResetLogin` | The logins in the server's login database (`authentication.database`). `PutLogin` without a password generates one and returns it, once. `ResetLogin` gives a new one and closes the login's connections. With logins decided by your application, there is no database: `FAILED_PRECONDITION` |
| `ListKeys` `PutKey` `DeleteKey` | Site keys devices register with. A new key's secret, `<name>.<secret>`, is returned once. `devices`: how many of the devices it let in may be online at once (`0` off, absent no limit). `PutKey` again on a key that exists changes it in place - its `devices`, approval, expiry, data and `state`; the key itself, its rules and its site never change. `state`: `KEY_SUSPENDED` - its devices stay connected and nothing they publish is taken; `KEY_REVOKED` - signed out and refused; `KEY_ACTIVE` - back; left out, unchanged. `key_text` on a new key: a key backed up and pasted back (`<name>.<secret>`, its devices carry on; `name` may be left out), or another text of `min-key-length` (16) or more, found by its whole text; never returned ([logins.md](logins.md#a-key-backed-up-pasted-back)) |
| `ListSessions` | Every session on every shard, connected or not: its login, address, protocol, subscriptions, what is queued and in flight - and whether it is talking: `messages_in`, `messages_out`, `bytes_in`, `bytes_out`, `last_activity_ms` (its last packet) and `connects` (more than 1: it has reconnected). The counts run since the session began and carry over when the same client and login start clean while its session is still held; a restart of the server starts them again. `client_id_prefix` and `login` are applied on each shard before anything is gathered, so asking about one device is cheap |
| `Kick` | Closes a client's connection, or every connection of a login, with DISCONNECT `0x98` (administrative action); its Will is published. `discard_session` ends the session too |
| `ListRetained` `DeleteRetained` | Retained messages under a filter, with payloads if asked; deleting is the same as a device publishing an empty retained message to each, 4,096 at a time (so it works on a server held by its memory guard for its retained messages); `removed` counts those stored when it was asked |
| `GetListeners` `PutTls` | The listeners, and the TLS certificate they serve - replaced live: new handshakes use it, open connections keep theirs |
| `PutListeners` | Changed live, all or nothing: the plain and TLS ports (`0` turns one off, the last one too: the server then takes no connection until one is opened again, as `serve --no-plain --api ...` starts it; turning TLS on brings its certificate in `tls`), `max_connections` and `max_packet`. A listener that moves keeps its connections - they have their sockets already; one turned off closes its own with DISCONNECT `0x98`. `max_connections` goes as far as `max_connections_ceiling`, the room kept for sessions at the start (`--max-sessions`); lowered, it closes nobody and refuses new connections (`0x89`) until enough have gone. A connection already up keeps the packet size its CONNACK told it. A taken port is `FAILED_PRECONDITION`, with nothing changed. The queue caps too: `queue` (messages a session holds), `queue_bytes` (its bytes) and `queue_bytes_total` (every session's together, the whole server's; `0`: no cap) - a queue already over a lowered cap keeps what it holds and refuses new messages, counted as dropped, until it drains below it. And `connect_rate`: new connections taken a second, the whole server's (`serve --max-connect-rate`, 1000 by default; `0`: no limit) - past it the rest wait in the kernel's backlog, so a reconnect storm sees a slower connect, not a refusal it would back off from. Like `PutTls` it is not kept: the next start uses what the server is started with. **`extra`**: the named listeners ([below](#named-listeners)) |
| `Stats` | The server's counters: connections, sessions, messages in and out, what is queued right now (`queued_messages`, `queued_bytes`), logins asked of your application and answered from its cache; `dropped`, and why: `dropped_queue_full` (a session's queue), `dropped_expired` (its Message Expiry ran out while it waited), `dropped_too_large` (larger than the client's Maximum Packet Size); `subscriptions_refused` (past a session's quota) and `retained_refused` (a full retained store); `overloaded` and `overload_refused` (the [memory guard](kafka.md#sizes-and-safeguards)); `bytes_in` and `bytes_out`, the payload bytes of `messages_in` and `messages_out` - every publish, Sparkplug and all, so an application need not subscribe to everything to count the data |
| `Backup` | A copy of the login database, made now in its backups folder - what `modbee-mqtt backup` does over MQTT - and its file named; with `contents: true`, its bytes too, for an application on another machine. A restore is `modbee-mqtt restore`, with the server stopped: a running server cannot have its database replaced under it |
| `GetEvents` `PutEvents` | [Client events](events.md) on or off, live. Not kept: a lasting change is `serve --events` or `SetSettings` `events.enabled` |
| `ListLog` | The [diagnostics log](diagnostics.md): every connection and how it ended, every refused login with its reason in words, sign-ups and their answers, changes made by admins, the server's warnings - kept on disk for a week, with client events on or off. Newest first, a page at a time (`page_size` 100, at most 1000; `next_page_token`); filtered by `client_id`, `login`, `kinds`, `since_ms`, `until_ms`. `after_id` instead returns the entries after that one, oldest first - to follow it (`0`: from the oldest). Each `LogEntry`: `id`, `time_ms`, `kind`, `client_id`, `login`, `address`, `reason_code` (where there is one), `reason`, `detail`; `dropped` counts what the server could not keep up with. A login refused is kept whether the logins are in the database or the file; one your application decides (`--authority`) is the application's. A server without a log: `FAILED_PRECONDITION` |
| `GetSettings` `CheckSettings` `SetSettings` `ApplySettings` `ResetSettings` | The settings kept in the login database - what `modbee-mqtt config` does over MQTT ([settings.md](settings.md)): single settings by their path (`set`, `remove`), or a whole `modbee.yaml` (`document`), validated as the file is and applied at the next start, or at once with `restart`; the TLS material is applied live. A change that would not load is `INVALID_ARGUMENT`, naming the setting; `CheckSettings` answers with the problems instead. Without a login database, `FAILED_PRECONDITION` |

### Named listeners

`PutListeners` `extra` sets the server's **named listeners**: TLS on a port of
their own, each with its own client CA and its own cap - a port for edge
gateways beside the devices' 1883 and 8883, say. The whole set at once: one
named as now keeps its connections (a port that moves too, and material given
applies to new handshakes); one left out is turned off and its connections
closed (`0x98`); an empty `extra` turns them all off; no `extra` leaves them
as they are.

```json
{"extra": {"listeners": [{"name": "gateway", "port": 8885, "max_connections": 1000,
  "client_certificate_required": true,
  "tls": {"certificate_pem": "...", "key_pem": "...", "client_ca_pem": "...gateways' CA..."}}]}}
```

| `ExtraListener` field | |
| --- | --- |
| `name` | 1 to 32 of a-z, 0-9 and -; unique. Sent as `ConnectQuestion.listener_name`, and in `ClientEvent.listener` |
| `port` | Not the plain or TLS port, nor another's; `0`: one the system picks |
| `tls` | Its certificate, key and `client_ca_pem` - the CAs trusted for client certificates on this listener only, apart from the TLS listener's. None given, one running now keeps what it serves; a new one needs them. `client_certificate_optional` is not read |
| `client_certificate_required` | A client without a certificate from `client_ca_pem` fails its handshake. False, with a CA: one is asked for and checked when offered |
| `max_connections` | At least 1; the whole server's, through this listener |

Its connections count against its `max_connections` and **never** against the
server's `max_connections`, and the sessions its clients make never against
`--max-sessions`: a flood that fills the server's listeners cannot lock its
clients out, and its clients cannot fill theirs. Full, the next client is told
`0x89` Server busy (3.1.1: `3`), and the `CONNECT_REFUSED` event says
`listener`. Every named listener's `max_connections` together fits in
`Listeners.listener_connections_ceiling` - room kept at the start
(`serve --max-listener-connections`, 10000 by default); past it is
`FAILED_PRECONDITION`, as is a port in use. A name, a port that clashes or a
`max_connections` of 0 is `INVALID_ARGUMENT`. All or nothing, with the rest of
the change.

`Listeners` lists each as a `ListenerInfo` of kind `LISTENER_TLS` with its
`name`, `max_connections` and `client_certificate_required`; every listener
says how many are `connections` through it now. `serve --listener` and
`broker: listeners:` start the server with them ([cli.md](cli.md#serving));
like the rest of `PutListeners`, a change is not kept.

### REST

The same calls, as JSON, on the HTTP listener `/metrics` is on:

```yaml
metrics:
  address: 127.0.0.1
  port: 9464
api:
  grpc: ["unix:/run/modbee/api.sock"]
  rest: true
```

```
modbee-mqtt serve: Application API (REST) on http://127.0.0.1:9464/v1/
```

```sh
curl -X PUT localhost:9464/v1/logins/sensor-7 -d '{"login":{"publish":["plant/sensor-7/#"]}}'
# {"login":{"name":"sensor-7","enabled":true,...},"password":"YT4SDLSozVV1cuLkvKLnKeB6xCC49mBb"}
curl 'localhost:9464/v1/retained?filter=plant/%23&payloads=true'
curl -X POST localhost:9464/v1/sessions/pump-1:kick
```

| REST | gRPC |
| --- | --- |
| `GET /v1/logins?prefix=&pageSize=&pageToken=` | `Admin.ListLogins` |
| `GET` · `PUT` · `DELETE /v1/logins/{name}` | `GetLogin` · `PutLogin` · `DeleteLogin` |
| `POST /v1/logins/{name}:reset` · `POST /v1/logins/{name}:kick` | `ResetLogin` · `Kick` |
| `GET /v1/keys` · `PUT` · `DELETE /v1/keys/{name}` | `ListKeys` · `PutKey` · `DeleteKey` |
| `GET /v1/sessions?clientIdPrefix=&login=&connectedOnly=` · `POST /v1/sessions/{clientId}:kick` | `ListSessions` · `Kick` |
| `GET /v1/retained?filter=&payloads=` · `DELETE /v1/retained?filter=` | `ListRetained` · `DeleteRetained` |
| `GET /v1/listeners` · `PUT /v1/listeners` · `PUT /v1/listeners/tls` | `GetListeners` · `PutListeners` · `PutTls` |
| `GET /v1/stats` · `GET /v1/health` | `Stats` · health |
| `POST /v1/backups` · `GET` · `PUT /v1/events` | `Backup` · `GetEvents` · `PutEvents` |
| `GET /v1/log?clientId=&login=&kinds=a,b&sinceMs=&untilMs=&pageSize=&pageToken=&afterId=` | `ListLog` |
| `GET` · `PUT` · `DELETE /v1/kafka-clusters/{id}`, `/v1/kafka-mappings/{id}` · `GET /v1/kafka-status` | `Kafka.*` |
| `GET /v1/settings` · `PATCH` · `PUT /v1/settings` · `POST /v1/settings:check` · `POST /v1/settings:reset` | `GetSettings` · `SetSettings` · `ApplySettings` · `CheckSettings` · `ResetSettings` |
| `GET /v1/connections` · `GET` · `PUT` · `DELETE /v1/connections/{id}` · `POST /v1/connections/{id}:reconnect` | `Connections.*` (`Watch` is gRPC only) |
| `GET /v1/groups` · `DELETE /v1/groups/{group}?connection=` | `Messages.ListGroups` · `DeleteGroup` |
| `POST /v1/publish` | `Messages.Publish` (the streams are gRPC only) |

- **The JSON is protobuf's own mapping**: field names in lowerCamelCase,
  64-bit numbers as strings, `bytes` (a password, a payload) as base64, enums
  by name. A field the message does not have is refused, `400`.
- **Errors** are the gRPC status as HTTP - `400` invalid, `401` no token,
  `404` not found, `409` exists, `503` unavailable - with
  `{"code": 404, "message": "..."}`.
- **Who may call.** With a token (`api.token`), every request carries
  `Authorization: Bearer <token>`. Without one, REST must be on a loopback
  address (`metrics.address: 127.x`); the server refuses to start otherwise.
  The listener has no TLS: reach it from another host through a proxy that
  adds it.
- One request at a time, as `/metrics` is: it is for an operator and a
  console, not for traffic. Messages in volume go over gRPC.

---

### Adopting a running server

An application that starts the server itself need not stop it when the
application restarts - an update, a crash - and every device with it. The
server keeps running when what started it goes (a hang-up does not stop it);
its devices stay connected, logins it has answered before are let in from
what it kept (`stale-for`), and a named consumer group keeps what arrives
until a member opens it again. So an application coming back:

1. Calls `Hello` on the server's API. Same `server_version` as it would start,
   and the `run_id` it last saw (or simply the server it expects, by
   `server_id`): **take it over** - `Attach`, `Authority.Serve`, its `Consume`
   groups, its watches - and nothing restarts. Another version, or a server
   that does not answer: stop it (SIGTERM; it writes what it keeps) and start
   the new one.
2. Starts the server so it is not stopped with the application: in its own
   session (`setsid`, Node's `detached: true` with its own output files), and
   in a container under an init (`tini`, `--init`) rather than as a child of
   the application's PID 1 - or as its own service or container.

`Hello` says this run: `pid`, `started_ms`, `run_id` (new at every start).

## Logins decided by your application

```yaml
authentication:
  username: platform              # your application's own login: never asked
  password: ...
  authority: {}                   # every other login is asked of your application
api:
  grpc: ["unix:/run/modbee/api.sock"]
```

Logins then come from your application instead of a login database
(`authentication: database` and `authority` cannot be used together). The
fixed logins in the file - `username`/`password` (an admin) and `users:` -
are still decided by the server itself: that is how your application, and the
`modbee-mqtt` command, log in without asking themselves.

### What is asked, and when

Your application opens `Authority.Serve` - a stream - and sends `open`. From
then on, when a device connects with a login the server has no answer for, it
sends your application a `ConnectQuestion`: the client id, the user name and
password, where it came from, the MQTT version, and the client certificate
when the TLS handshake verified one - and the listener: `listener`
(`LISTENER_PLAIN` or `LISTENER_TLS`) and `listener_name`, the [named
listener](#named-listeners) it came through (`""` for the plain and TLS
listeners), so a certificate can be admitted on one listener only. Your
application sends back a `Decision` with the question's `id`. What is kept is
kept per listener too: an answer given on one is not reused on another.

**Only CONNECT is asked, and only once per login.** The answer says how long
it holds (`ttl_seconds`); until then the same client id, login and password
are answered from what was kept, without asking. The answer to "may it
connect" also says **what the login may do** - its scope - and the server
checks every PUBLISH and SUBSCRIBE against that itself, so no message ever
waits on your application.

While a CONNECT is asked, nothing waits: that connection is parked until the
answer comes, and every other connection carries on.

**As many at once as your application takes.** `open` may say how many
questions an instance takes unanswered (`max_in_flight` - its pool of
database connections, say); the rest wait in the server, **those through a
[named listener](#named-listeners) first** - a gateway's link is never kept
waiting behind a herd of devices on the main ports - then in the order they
came. One whose time (`timeout-ms`) runs out while it waits is never asked;
one asked whose time runs out is **withdrawn** (`AuthorityDown.withdrawn`,
its id): skip the work, the client has been told 0x88 and an answer still
sent is ignored. Too busy to check now? Answer `REFUSAL_BUSY`: the client is
told `0x89` Server Busy and comes back; it is never kept, and an answer kept
from before still serves. `Admin.Stats` says how many wait, how many were
withdrawn or answered busy, and how long answers take (p50, p99).

### The answer

| `Decision` field | |
| --- | --- |
| `allow` | |
| `refusal` | When `allow` is false - the table below |
| `ttl_seconds` | How long it holds. `0`: ask at every CONNECT |
| `scope` | What the login may do (when allowed) |
| `login` | Optional: the session's login, when it is not the CONNECT's user name |
| `replace_session` | Optional: it may take over a session another login holds under this client id |

| `refusal` | MQTT 5.0 | MQTT 3.1.1 |
| --- | --- | --- |
| `REFUSAL_BAD_CREDENTIALS` | 0x86 | 4 |
| `REFUSAL_NOT_AUTHORIZED` | 0x87 | 5 |
| `REFUSAL_BANNED` | 0x8A | 5 |
| `REFUSAL_QUOTA` | 0x97 | 3 |
| `REFUSAL_UNAVAILABLE` | 0x88 | 3 |

**Say `REFUSAL_UNAVAILABLE` when you could not check** - your database is
down - never "bad credentials". A device told its password is wrong stops
trying; one told the server is unavailable comes back. An unavailable answer
is never kept, and a login the server still holds an earlier answer for is let
in on that instead.

### The scope

| `Scope` field | Means |
| --- | --- |
| `publish` | Topic filters it may publish to - its Will included |
| `subscribe` | Topic filters whose messages it may **receive**. A SUBSCRIBE inside one of them is granted |
| `subscribe_wide` | Filters it may also subscribe **with**, receiving only what `subscribe` allows |
| `deny` | Never, whatever the lists above say: nothing published there, nothing delivered from there |
| `max_sessions`, `max_retained` | This login's limits (absent: `authentication: max-sessions-per-login` / `max-retained-per-login`) |
| `tag` | Up to 255 bytes, yours: kept with each session of the login |

- `${username}` and `${clientid}` in a filter are put in for each session. A
  value containing `/`, `+` or `#` is never put into a filter: that rule then
  grants nothing (so a login named `acme/pump-07` gets its topics from
  explicit rules, as with the [login database](logins.md#names-with--in-them)).
- `$` topics are reached only by naming them; a filter starting with a
  wildcard never reaches them. `$modbee/admin/...` is for the fixed admin
  login only, whatever a scope says.
- **`subscribe_wide`** is for a subscriber that asks for more than it may
  have - a Sparkplug host subscribing `spBv1.0/#`, say. It is granted, and each message through it is checked: on a
  server shared by several customers the host receives its own groups and no
  one else's, retained messages included.
- **`deny`** keeps a login out of levels inside a namespace it otherwise
  owns - `acme/+/$ota/#`, every device's firmware level, for a shared login.
  A subscription that reaches into one (`acme/#`) is granted, and what it
  would deliver from there is held back.

A platform's shapes, as an example:

| Login | `publish` | `subscribe` | `subscribe_wide` | `deny` |
| --- | --- | --- | --- | --- |
| A device's own | `acme/pump-07/#` | `acme/pump-07/#` | | |
| A shared login for a namespace | `acme/#` | `acme/#` | | `acme/+/$ota/#` |
| A Sparkplug host | `spBv1.0/acme/#`, `spBv1.0/STATE/acme-host` | `spBv1.0/acme/#`, `spBv1.0/STATE/+` | `spBv1.0/#` | |
| A read-only key | (none) | `acme/#` | | |

### When your application is away

| Situation | What happens |
| --- | --- |
| No instance connected, or none answers within `timeout-ms` | A login answered before is let in on that answer, for `stale-for` after it expired; any other is refused `0x88` (3.1.1: `3`), which a client retries |
| Several instances connected | Questions are dealt round them |
| An instance stops with questions it has not answered | They are asked of another, once |
| It comes back | It is asked again as before |
| The server restarts | With `--data`, the answers kept are written once at a clean stop (`authority.keep`, 0600: it holds salted password hashes) and read back at the start, less the time it was down: the devices coming back are answered from them, not asked of your application all at once |

```yaml
authentication:
  authority:
    timeout-ms: 2000         # how long a CONNECT waits for an answer
    stale-for: 86400         # seconds an expired answer still serves while your application is away
    cache-size: 1000000      # answers kept, whole server
    max-pending: 10000       # CONNECTs waiting for an answer at once; one more is told 0x89 Server busy (3.1.1: 3)
                             # (a named listener's have a quarter more beside it)
```

### Changing a login while it is connected

| Call | Does |
| --- | --- |
| `Authority.Revoke(login)` | Forgets its kept answers and closes its connections (MQTT 5: `0x87`). It is asked again when it reconnects |
| `Authority.Regrant(login, [client_id], scope)` | Its live sessions take the new scope at once, and stay up; a subscription the new scope no longer allows is removed |
| `Authority.Forget([login])` | Forgets kept answers - one login's, or all - so the next CONNECT asks again; live sessions are untouched |

Each answers once every CPU core's share of the server has done it, with how
many connections, sessions and answers it touched.

**Open is said at once.** `Serve` sends its response headers the moment it
accepts the stream, before any question, so an authority that is asked
nothing for a while still sees it is open (and can reset its reconnect
backoff). A stream it refuses - a wrong token, a server with no `--authority` -
ends with a status and nothing before it (trailers only), so a refusal is never
taken for an accept.

### An example

[`examples/app-api/nodejs/authority.js`](../examples/app-api/nodejs/authority.js)
is a whole authority in Node.js - `Hello`, `Serve`, and coming back after a
restart - with a small table standing in for your database:

```bash
cd examples/app-api/nodejs && npm install
MODBEE_API=unix:/run/modbee/api.sock node authority.js
```

```
modbee-mqtt 0.1.18 (API 1.0, authority) at unix:/run/modbee/api.sock
asked about "acme/pump-07" (client pump-07): allowed
```
