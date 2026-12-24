# Changelog

What changed in each release. The release workflow publishes a version's
section here as its release notes, and refuses a tag without one - so a
change worth knowing about is written here when it is made, under
**Unreleased**, and the heading becomes the version when it ships.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [Semantic Versioning](https://semver.org/). Until 1.0.0 a
minor version may change the API or the configuration, and says how here.

## [Unreleased]

## [0.1.37]

A server with consumer groups on a connection no longer stops when a group is deleted as the connection is made again.

### Fixed

- **The server could stop (a memory fault: a segmentation fault, or an abort with `bad_alloc` or `length_error`) when a
  consumer group on a connection was deleted while the connection's link was down.** Most easily just after a start with
  a group kept in `groups.db` and nobody attached: `Connections.Put`, `Sparkplug.PutHost` (which makes the connection
  again) and `Messages.DeleteGroup`, one after the other. The client asked the other broker for the deleted group's
  filter again in the new session, and its answer reached a record freed at the last session's end. In every
  version since 0.1.18.
- **A group deleted while its connection's link was down left its filter subscribed** on the other broker, its messages
  still coming, for as long as the connection lasted. It is unsubscribed as the next session begins.
- **In the client library, on every platform, boards included:**
  - **An unsubscribed filter came back** when the link went before the broker had answered the UNSUBSCRIBE: it was
    subscribed again on the next session. It is given up as `unsubscribe()` is accepted.
  - **A filter unsubscribed and at once subscribed again could be lost**: the answer to the UNSUBSCRIBE removed the new
    subscription, which was then not asked for on a new session; and on a session the broker had kept, the old UNSUBSCRIBE
    was sent again after the new SUBSCRIBE.
  - **A SUBSCRIBE unanswered when the link went was sent twice** on a session the broker had kept.
  - **`forgetCompletions()` did not reach a completion already due**, when more than 64 came due at once: the handler
    was called with a context its owner had let go.
  - **On a board, a completion handler could be called twice** when more completions came due inside one handler than the
    list holds (`MQTT_DEFERRED_COMPLETIONS`).

### Changed

- **`MqttClient::subscribe()` says what its handler is owed**: a call for each session the subscription is asked of, with
  the same context (docs/api.md). It always was; a context freed at the first call is a fault in the caller.

## [0.1.36]

A Sparkplug host in the server finds every node again after a restart.

### Fixed

- **After a restart of the server, a host could leave a node out of `ListNodes` until the node had news**: one born
  before the host's subscription was in effect, or that stayed up on another broker meanwhile. A host asks the nodes it
  knows to be born again as its session begins, but knew none after a restart. The ones it has seen born are now kept
  with it in the state directory (`sparkplug-hosts.json`, written `write-after-ms` after a new one) and asked - each
  once, and not one heard born since. `DeleteHost` forgets them.
- **A rebirth a host could not ask for as its session began was not asked for later**: within
  `rebirth_min_interval_ms` of the last one, or with the connection's queue full. It is, as soon as it may be.
- **`SparkplugHostInfo.online` was true before the host could hear.** It was so once the STATE was queued, with the
  subscriptions still on their way: a birth asked for then could pass it by. It is true once the server has
  acknowledged the STATE, which follows them.

### Added

- **`MqttSparkplugHost::isAnnounced()`**: the online STATE acknowledged, the subscriptions in effect.

## [0.1.35]

The Sparkplug edge node's births say when each value was read, and carry every value; `is_transient` is carried.

### Added

- **`is_transient` with a value** (`Sparkplug.SetValues`, `sparkplug-nodes set`): it was dropped without a word - the
  DDATA said false. It is in the value's NDATA or DDATA, and in a birth while that value is the metric's current one.
  A transient value is never kept: not while the node or its device is not born, not in `outbox.db`, not sent again as
  history after a link that died unnoticed, not with the current values at a stop. The next value without the flag is
  ordinary, and a change of the flag alone is news. `Hello` lists `sparkplug.edge.transient`.
- **`MqttSparkplugNode::setTimedAt()`**: a value with the moment it was read, its quality and `is_transient`;
  `valueTimeAt()` and `isTransientAt()` read them back, and `MqttSparkplugRecord::isTransient` gives it to
  `publishRecords()`. 8 bytes more a metric.

### Fixed

- **`groups.db` grew past a consumer group's disk allowance, on a slow disk to several times it.** A full group's
  oldest messages leave the file in the same commit that adds its newest, however much came during the commit before.
  Three things kept them back: while a message held in memory was not yet due (five seconds, `sessions.write-after-ms`),
  the new messages went to the file ahead of the drops that made room for them; a commit taking seconds kept the file
  from being read, so the oldest were not known; and once known, a few thousand went at a time, after the next commit.
  With a commit of 2.4 seconds and 4,000 messages a second, an allowance of 24 MB became a file of 47 MB; it is 24.
- **A message kept on disk could be taken for lost** ("could not be read back") when one commit, or several one after
  the other, held the file for more than 5 seconds: it was not delivered, and its row stayed in the file until a
  restart. Reading back waits for the commit now.
- **A birth stamped every value with its own time.** A device back online was born with the value from before,
  timestamped later than one read meanwhile and given after the birth - and a host that keeps the newest by its
  timestamp dropped the new value and showed the old one until the next change. Each metric in an NBIRTH and a DBIRTH
  now carries its value's own timestamp, the one `SetValues` or `publishRecords()` gave it; only the payload (and
  `bdSeq`, `Node Control/Rebirth` and the Template definitions) has the birth's. A metric never given a value is null
  since it was declared. A value that could not go live at once, and goes later, has its own time too. `set()` and
  `setAt()` in a program are as they were: read now, at the message's time.
- **A value only ever sent live was born null** after `PutEdgeNode` or `PutDevice` changed its device or the node's
  own metrics, and after a clean restart. It carries over, with its time and quality, as they promise.
- **`ListNodes` left out a device born with no metrics**, in `devices` and `devices_online`
  (`MqttSparkplugTrackedNode::deviceOnline()` said false of it). Both follow each device's DBIRTH and DDEATH now,
  whatever it declares (`MqttSparkplugTrackedNode::devices`).
- `test/c_api_tests.cpp` compiles where there is TLS - everywhere the CI and the release of 0.1.34 build it, and why
  both failed.

## [0.1.34]

The broker links in a device build.

### Fixed

- **`MqttBroker` on a device (Arduino, ESP-IDF)**: `admittedNow` was defined only in the host build, but
  `closeConnection` calls it in every build, so a device program that used the broker did not link
  ("undefined reference to `MqttBroker::admittedNow`"). It is now defined in every build; only its accept limit
  stays host-only.
- The C API tests build where no TLS engine is found (`MqttIdentity` is declared there, not defined).

## [0.1.33]

The server runs on macOS, and the release publishes it for Apple silicon and Intel Macs. On Windows, loading a
certificate and key from files no longer stops the program.

### Added

- **The server on macOS**: `modbee-mqtt-<version>-macos-arm64` and `-macos-x86_64`, static builds for macOS 12
  and later, with Kafka and the Application API, signed ad hoc. The readiness set the shards wait on uses kqueue
  on macOS and the BSDs (epoll on Linux, wepoll on Windows), and the shard threads carry their names there too.
  CI builds and tests both on every push.

### Fixed

- **`MqttIdentity::loadFiles` on Windows**: it read the PEM files through OpenSSL with the program's own `FILE*`,
  which a separately built OpenSSL DLL cannot use - the program stopped with "OPENSSL_Uplink: no OPENSSL_Applink".
  Each file is now read whole and parsed from memory, on every system.
- **A consumer group over its disk allowance** - while its oldest on disk were not read back yet, it takes what
  comes meanwhile - goes back within it when the timer reads them back, not only when its next message comes.
- The server builds where `<cstdint>` is not included by another header (`server/api/ApiServer.h`), and with
  `-Werror` where glibc does not trim (`modbee-mqtt serve`); the tests build with MSVC's `<windows.h>`.

## [0.1.32]

`MqttIdentity` makes a new certificate for the key it already holds, so a device whose addresses or name change
keeps the fingerprint its clients pinned.

### Added

- **`MqttIdentity::reissue(validDays = 3650)`**: a new self-signed certificate for the key the identity already
  holds, loaded or generated - the names set now (`setCommonName`, `setSubjectAltNames`), a new random serial, and
  the same extensions and validity rules as `generate()`, which it shares the certificate-making code with on both
  engines. For a device whose addresses or name change: `fingerprint()` (of the key) stays the same, so clients that
  pinned it keep connecting, and only `certificatePem()` changes. With no identity, or when the certificate cannot be
  made, it returns false with `lastError()` set and the old certificate is kept. On wolfSSL it takes an EC key
  (PKCS#8 or SEC1); an RSA key is refused with that reason. test/identity_tests: the fingerprint kept, a new PEM and
  serial, the new names in and the old ones out, after `load()` (PKCS#8 and SEC1) and `loadFiles()`, refused with no
  identity, a failed reissue keeping the old certificate.

## [0.1.31]

The licence is plain AGPL-3.0-only.

### Changed

- **Licence: plain AGPL-3.0-only.** The non-commercial additional terms at the end of `LICENSE` are removed; the
  sources carry `SPDX-License-Identifier: AGPL-3.0-only`, and the packages and SBOMs say AGPL-3.0-only.

## [0.1.30]

A host broker keeps its retained messages and persistent sessions across a restart, serves MQTT over WebSockets,
and can check its users' passwords against hashes; the bridge says which of its subscriptions a broker refused.

### Added

- **A host broker's state across a restart**: `MqttBrokerKeeper` (src/broker/MqttBrokerKeeper.h) keeps one
  `MqttBroker`'s retained messages and persistent sessions - subscriptions, QoS 1 and 2 messages owed with their
  packet identifiers, QoS 2 identifiers awaiting PUBREL, Wills - through `MqttBrokerStorage`, and puts them back at
  `begin()`. `MqttFileStorage` writes each copy whole to a temporary file, flushes it and renames it over the last,
  under a size limit. A message for a kept session goes on the wire only once it is written, and with
  `MqttBrokerKeeper::egress` as the egress hook a publisher is acknowledged only then too. Host only; a board
  compiles none of it. `MqttRetainedStore::visitAll()` walks every live message.
- **Paced writes for flash that wears** (`MqttBrokerKeeper::pacingMs`, opt-in; empty by default, which writes every
  change at once as above): each copy is written on change but at most once per gap - with
  `{10000, 60000, 300000, 600000}` every 10 s, growing a step (60 s, 5 min, 10 min) while it changed again within two
  gaps of its last write, and a step back down for every two gaps it is quiet; the first gap counts from `begin()`,
  and `end()` always writes what is owed. Paced, nothing waits for a write: QoS 1 and 2 deliveries and
  acknowledgements go at once (`hold()` and `egress()` hold nothing), so a power cut loses up to one gap of changes
  and may resend an in-flight QoS 1 or 2 message as new after the restart. `MqttBrokerKeeperStatus` says what is
  owed (`sessionsPending`, `retainedPending`), the gap in force (`sessionsGapMs`, `retainedGapMs`), when the next
  write may go (`sessionsDueInMs`, `retainedDueInMs`) and the writes of each (`sessionsSaves`, `retainedSaves`).
- **A damaged copy is set aside, not written over**: a copy `begin()` finds damaged (its checksum, or what it holds)
  is not used at all - the broker starts without it, rather than with part of it - and is renamed to
  `<name>.mqs.damaged-<UTC yyyymmdd-hhmmss>` (`MqttBrokerStorage::setAside`; `-2`, `-3`... if that name is taken),
  so it can still be looked at. `MqttBrokerKeeperStatus` counts it (`unreadable`), lists where each went
  (`setAside`) and says so in `lastError`.
- **MQTT over WebSockets for the broker** (`MqttWebSocketListener`, host only): wraps any listener, an
  `MqttTcpListener` for `ws://` or an `MqttTlsListener` for `wss://`, and upgrades each connection it accepted as
  RFC 6455 and MQTT 5 section 6 say - the HTTP upgrade with `Sec-WebSocket-Accept`, the subprotocol `mqtt` (or
  `mqttv3.1` when only that is offered), masked client frames, fragments, Ping answered with Pong, Close answered
  with Close; text frames, unmasked frames and the like close the connection with 1003 or 1002. A request path can
  be required (`setPath("/mqtt")`; any other is answered 404). Nothing blocks: the upgrade is read inside `read()`,
  and a write is a frame header and the caller's own bytes, never copied.
- **Passwords kept as hashes** (src/broker/MqttPasswordHash.h, namespace `mq_auth`, host only): the server's login
  hashing moved into the library, so a program running one `MqttBroker` keeps its users' passwords hashed and checks
  a CONNECT in its own `onAuthorise` hook with `mq_auth::verify()`. The same stored forms as before -
  `pbkdf2-sha256$<rounds>$<salt>$<hash>` for a password a person chose (`hashChosen`, 4096 rounds of
  PBKDF2-HMAC-SHA256), `sha256$<salt>$<hash>` for a generated secret (`hashGenerated`) - so a hash made by either is
  checked by the other. `modbee-mqtt serve` and the CLI use this one implementation (server/auth/AuthHash.cpp is
  gone; AuthHash.h names it). Random bytes from the operating system: `getrandom()`, `arc4random_buf()` on Android,
  macOS and the BSDs, `rand_s()` on Windows.
- The bridge counts a rule's subscription a broker refused (`MqttBridgeStatus::refusedSubscriptions`) and names the
  last one (`lastRefusedSubscription()`: the end, the filter and the answer). Before, a rule an access list would not
  let the bridge read carried nothing with both ends up and no sign of why.
- Tests: `test/bridge_tests` (a broker in the process bridged to a second one with a login, both ways under prefixes
  and with nothing coming back round; a wrong password, degraded, 0x86 to read; the far broker dropping the bridge
  and the bridge coming back on its own; a refused subscription), `test/websocket_tests`, `test/identity_tests`, and
  in `test/broker_tests` the keeper, its damaged copies, its paced writes on a clock moved by hand, and the hashes against RFC 4231's and RFC 7914's vectors and
  through a broker's hook.

### Fixed

- **`MqttIdentity::saveFiles` writes each file whole**: to `<path>.tmp`, flushed to the disk and renamed over
  `<path>`, so a crash leaves the old file or the new one, never a torn key. The key's file is created `0600` from
  the start (it was written with the default mode and narrowed by `chmod` after, readable by others in between); a
  stale temporary, or a link left at its name, is removed rather than written through. It now says why it failed in
  `lastError()`.
- **A private key protected by a password is never asked for on a terminal**: OpenSSL's default reads one from the
  terminal, and a PLC runtime or a service sat waiting on a prompt nobody saw. `MqttIdentity::load`/`loadFiles` fail
  with "the private key is protected by a password, which is not supported - store it without one", and
  `loadOrGenerate` fails rather than replacing that key with a new one. `MqttTlsListener`, `MqttTlsTransport` (a
  client certificate's key), `MqttTlsAccept` and the certificate check read keys the same way.

## [0.1.29]

TLS on a board builds on ESP-IDF 6 (Arduino-ESP32 4, mbedTLS 4) as well as on ESP-IDF 5 (Arduino-ESP32 3,
mbedTLS 3).

### Fixed

- **A board's TLS builds on mbedTLS 4**: `MqttChannelTls.cpp` used parts of mbedTLS that version 4 moved into PSA
  (its own random number generator, the SHA-256 call, the key parser's RNG arguments), so the library did not compile
  on ESP-IDF 6. On mbedTLS 4 it now takes its random numbers from PSA, hashes the broker's key with PSA, and reads
  running out of memory from PSA's one code; on mbedTLS 3 nothing changes. mbedTLS 4 has no RSA key transport, so
  there the two `TLS_RSA_WITH_AES_*_GCM` suites are not offered; the four ECDHE suites with AES-GCM and the four with
  AES-CBC remain, and certificate chains of every kind are verified as before.

## [0.1.28]

A PLC that dies no longer holds back the history of the others on its gateway: each device's history goes in its own
order, an offline device's waiting for it at no CPU cost while the rest goes on.

### Fixed

- **One device offline no longer holds back the others' history**: what an edge node kept went out in one order
  across all its devices, so the first value of a device taken offline (`SetDeviceState` - a PLC that died) held back
  every value of every other device kept after it, for as long as the PLC stayed dead or until the oldest were let go.
  Each device's history now goes in its own order: an offline device's waits for it, costing no CPU, and goes once it
  is back; the other devices' and the node's own go on.

## [0.1.27]

A gateway killed while its link was down loses none of what it kept: its whole declaration is saved as it changes,
and kept values wait for the application to declare their devices again instead of being dropped. Every value its
store and forward does lose is said in the log with its cause. Live-only devices keep screen-only values off the
disk. A gateway restarting under a client that polls its edge nodes stays fast, and history waiting for a device
that is offline costs no CPU.

### Added

- **Live-only devices, for what is only watched while a screen is open**: `PutDevice` with `live_only`, or a device
  named in `PutEdgeNode`'s `live_only_devices` (`--live-only`, `--live-only-devices` on the command line). Its values
  are not kept while the node is not born, so nothing of them is written to the disk and none counts in
  `history_lost`, and it is not saved with the node's declaration: a section put and deleted many times an hour no
  longer rewrites the whole declaration on a gateway's flash each time, and its values after a restart are no longer
  reported lost. Moving a device between live only and kept is no birth; `GetEdgeNode` says which are.

### Fixed

- **History waiting for a device that is offline costs no CPU**: Sparkplug sends a device's data only while it is
  born, so values kept for a device taken offline (`SetDeviceState`) wait for it - but the sender read the same values
  from the store again on every pass, about a fifth of a core for as long as a PLC stayed dead. They now wait without
  being looked at until the device comes online, a declaration or a birth.
- **A gateway's broker comes back in seconds after it is killed, however its core asks**: a core that polled
  `ListEdgeNodes` while it put its two edge nodes of 12,000 points again could have ten or more of those replies,
  each of every declaration, built at once on a single CPU. Each was tens of thousands of small allocations, all
  waiting on the allocator's lock; none finished before its caller gave up and asked again, so the CPU stayed taken
  for one to two minutes, the memory guard tripped, and `PutEdgeNode` and `SetValues` ran out their deadlines - in
  about half the restarts. Calls that carry an edge node's declarations (`PutEdgeNode`, `GetEdgeNode`,
  `ListEdgeNodes`, `PutDevice`, `ListNodes`) now run at most `api.large-calls` at once (`--large-calls`,
  `MODBEE_API_LARGE_CALLS`; one a CPU, at least 2, said at start-up; 0 no limit). One more is answered at once
  `RESOURCE_EXHAUSTED` with `retry-after-ms`, counted in `Admin.Stats` `large_calls_refused` and
  `modbee_large_calls_refused_total`, and a call whose caller has already given up is not started.
- **Every value an edge node's store and forward loses is said, not only counted**: only a limit reached
  (`history_max`, `history_max_bytes`) wrote a line in the log and set `history_dropping`. Values dropped for
  `history_max_age_ms`, values that would not read back after a kill or a power cut, and values of a metric a later
  declaration removed or retyped were counted in `history_lost` and nothing else, so a loss could not be traced from
  the log. Each cause is now said once in the log, naming it, and sets `history_dropping`, until what it kept is
  empty again; the closing line gives how many were lost. While the loss goes on, how many so far is said again at
  most once a second, so a server killed before what it kept emptied has still said what it lost.
- **What a gateway kept while its link was down survives the broker being killed**: an edge node's devices and their
  metrics were written to the disk only at a clean stop. Killed and started again, the node came back with its own
  metrics only and was born from that at once, so the values it had kept for its devices were dropped as undeclared,
  and counted in `history_lost`, in the moment before its application declared the node again - thousands at one
  kill. The whole declaration is now written `write-after-ms` after it changes, once for a burst of `PutDevice` calls
  and not at all when the same declaration is put again, so it survives a kill; and a kept value of a device or
  metric the node does not know yet waits for the application's declaration instead of being dropped. Nothing is
  lost.

## [0.1.26]

The server proven at its limits, at real scale and in a quick gate. A consumer group keeping its messages on disk
holds its memory flat and stays within its disk allowance, writing about what it keeps and at a fraction of the CPU;
a full server answers every connection at once; a Sparkplug host forgets the offline nodes offline longest; Kafka keeps
each key's order across outages, drains a backlog once and never re-reads what it delivered; a server held by its
memory guard can be recovered by deleting its retained messages, with no restart.

### Fixed

- **A consumer group keeping its messages on disk stays within its disk allowance, and its writer costs a fraction
  of the CPU**: a member that held messages it never acknowledged - an application hung with messages in flight, or
  one acknowledgement lost - kept every Sparkplug alias table the group wrote after them, and the group's disk
  allowance (`api.group-disk-mb`) did not count the tables: with a 100 MB allowance at 4,000 messages a second the
  file grew 4 MB a minute, for as long as the member held them (from 74 to 150 MB in 20 minutes). Each table is now
  counted by the messages that name it and goes with the last of them, and the tables count against the allowance
  and in the group's `disk_bytes`; the same test held at 70 MB for the whole 20 minutes. The file stays within the
  allowance plus about what one write adds (a second of messages at the default `sessions.write-batch-ms`). The
  group's writer was also woken for every message to find its next write not yet due, and each message it wrote
  made and freed a 64 kB scratch copy of the pages it touched: it took 31 % of a core at 8,000 messages a second, and
  now takes 6 %.
- **In a connection storm every client turned away is told so, none reset by the kernel first**: the connections
  the kernel holds for the server until it takes them (the listen backlog) were cut to a constant of the C library -
  128 in the Linux release binary, on a kernel that allows 4096. Past it the kernel dropped handshakes: in a storm of
  80,000 clients against a server holding 30,840 it dropped over 300,000, and 73 to 766 clients a run that had
  already sent their CONNECT were reset or closed with no answer - most by the kernel, never seen by the server, the
  rest so late that their 2 s to be refused ran out. The backlog is now every connection the server may hold, cut
  only by the kernel's own limit (`net.core.somaxconn`), and can be set (`--listen-backlog`,
  `broker.listen-backlog`); `serve` says at the start how many it holds. What the kernel still drops is no longer
  silent: `modbee_kernel_listen_drops_total`, and a warning at most once a minute. In the same storm no client was
  left without an answer, every connection the server took was answered, and the cap still held exactly.
- **Records kept through a Kafka outage reach Kafka in the order they were published**: when Kafka came back between
  the moments its waiting records timed out, the older records of a key were kept to be sent again while the newer
  ones still waiting were delivered first, so a consumer read that key out of order (the outage test caught it once
  in eleven runs; a test that starts Kafka again at that moment did it every time). The server now keeps
  `message.timeout.ms` itself: when a record has waited that long while Kafka took none of its topic's records, every
  record not yet sent is kept with it, each in its place, and all are sent again in publish order. Nothing accepted is
  lost, and a QoS 1 publish is still acknowledged only once Kafka has it.
- **A backlog kept through a Kafka outage drains once, while Kafka takes it**: once Kafka was back, every record kept
  through the outage went to the producer at once and was timed from that moment, so a backlog bigger than Kafka takes
  within `message.timeout.ms` timed out again while Kafka was taking it - taken back, sent again and taken back again.
  The log alternated "Kafka could not take records" with "Kafka takes records again, after 0 s" (35 times in 45 s in
  one test run), and a 15-second outage test counted 18,000 to 25,500 records retried. A record now times out only
  when it has waited that long while Kafka took none of its topic's records, so the backlog drains once, in order, and
  the log says once that Kafka stopped taking records and once that it takes them again. Two smaller faults fed the
  loop and are fixed too: records taken back were sometimes sent again at once rather than at the next 30-second try
  of a Kafka that could not be reached, and putting a backlog taken back into order took time that grew with the
  square of its size, holding up that shard's MQTT clients meanwhile. The same outage test now counts 1,233 to 1,271
  retried.
- **A Kafka consumer no longer thinks it is stalled and re-reads records it already delivered**: a partition that
  had just read records could be judged "not moved for 4294967 s", sought back and read again, so records reached MQTT
  twice (12,000 to 113,000 times in a 15,000-message-a-second test).
- **A gateway's edge node costs a fraction of the CPU it did**: every pass of the managed connections' loop - up to
  200 a second, busy or idle - asked each of an edge node's points whether a host had written to it, walked every
  slot of each connection's send queue whether anything was in it or not, and opened a transaction on the outbox
  file to confirm history when there was none. A gateway's broker with 12,000 points and its link took 2.5 % of a
  core doing nothing and 3.5 % at 3,000 values a second (about 12 microseconds a value). The points are now asked
  only when a command came, the queues' walks stop at the last message in them, and the file is touched only for
  history that was sent; values given several at a time no longer search the ones before them. The same gateway
  now takes 2.0 % at 3,000 values a second and 1.1 % idle (about 7 microseconds a value).
- **Devices sign in faster**: checking a password did twice the hashing it needed - the key's padding was hashed
  again for each of its 8,192 rounds - and a storm of 200 devices signing in at once to a gateway's broker on one
  core waited up to 2.1 s (95th percentile). Each check now costs half, with the same stored passwords; the same
  storm now waits 1.0 s, and 0.6 s over TLS where it waited 2.5 s.
- **A Sparkplug host in the server no longer grows for ever with nodes that come and go**: it remembered every node
  it ever saw - births, names, last values - so nodes coming back under new ids (a device that makes one up at
  each start, a fleet replaced) took a gateway's broker 2.5 MB further every 200, never given back, until its
  memory guard refused new connections. It now remembers at most `sparkplug: offline-nodes-max` offline nodes
  (`--offline-nodes-max`, `MODBEE_SPARKPLUG_OFFLINE_NODES_MAX`; default a 64th of the server's memory at 16 kB a
  node, at least 256) and lets go of the one offline longest past that - counted in `nodes_forgotten` on the
  host's info and said in the log. An online node is never let go; one that comes back births again.

- **A full server answers every connection promptly**: at its connection cap, a server told new clients it was
  full (0x89, 3 at 3.1.1) through one spare slot a shard, and a client in it that had not sent its CONNECT yet
  kept it for the whole connect timeout (10 s). Every other arrival then waited in the kernel's backlog with no
  answer while the server sat idle: in a connection storm to 80,000, probes hung for 8 s and thousands of clients
  saw their connection dropped with no reason. The spare slots are now a pool (`--max-refusing`,
  `broker.max-refusing`; 32 a CPU), and a client in one has 2 s to send its CONNECT (`--refuse-timeout-ms`,
  `broker.refuse-timeout-ms`). In the same storm no probe hung and every client turned away was told why; the
  cap still holds exactly.
- **A consumer group keeping its messages on disk wears the disk far less**: a group nobody read, keeping its
  newest messages on disk past its memory share, wrote each one in a commit of its own, and the file wrote every
  page twice (a write-ahead log, then the file) - 10.5 GB written for 2.1 GB kept; in a test at 4,000 messages a
  second, 11 times the bytes it was given. The file is now written at most once a second with what changed meanwhile
  (`--write-batch-ms`, `sessions.write-batch-ms`; 0 with `sync: full`, where a publisher's acknowledgement waits
  for the write), and with a rollback journal, so a page it adds is written once. The journal is synced at every
  commit, so a power cut leaves the file whole.
- **A consumer group keeping millions of messages on disk no longer fills the server's memory, and writes less**: a
  group whose application was gone kept a 24-byte note in memory for every message it had put on disk - outside its
  memory share, bounded only by its disk allowance: with 4 GB allowed, some 450 MB, more than a 256 MB gateway has. A
  gateway whose site application stopped reading grew 1.3 MB a minute until its memory guard refused devices and
  sign-ins took seconds, and a restart made the same list again. A group now knows only the next few messages on disk,
  read ahead from the file as it wants them, and counts the rest: two million on disk take the same memory as two
  hundred thousand, before and after a restart. The same gateway, its site application gone for 25 minutes with a
  million messages on disk, now holds at 79 MB where it climbed to 104. On disk, each message carried its Sparkplug
  host's whole alias table (300 bytes beside a 280-byte DDATA) with every number 8 bytes wide, and a group that was
  full journaled each page twice as it dropped its oldest for its newest: 8 times the bytes it was given. A message is
  now kept with varint lengths, its alias table once for every message that shares it, and the pages a commit frees
  are filled again in the same commit; commits come once a second, not five times (`--write-batch-ms`,
  `sessions.write-batch-ms`). The same full group writes 2.8 times the bytes it is given, and one filling its
  allowance 1.3 times (4 times before). A groups file from an earlier version is converted when the server starts,
  said in the log as it begins and ends, and the space the old rows took is given back once the server runs.
- **Deleting retained messages through the API no longer kills a server held by its memory guard**:
  `Admin.DeleteRetained` (`modbee-mqtt retained delete`, `DELETE /v1/retained`) listed every matching topic and
  queued a deletion for each at once. A server held by its memory guard for its retained messages - just when an
  operator reaches for this - was killed for the memory that took: 418,000 retained topics on a server given
  400 MB. It now deletes them 4,096 at a time, the next once the last are gone from every shard; the same call
  removed all 418,302 in about a second, the memory fell from 355 MB to 249 MB, the guard let go and devices
  connected again, with no restart. While the guard holds, the admin logins - the file's own, and every enabled
  admin in the login database - and the server's own connections still get in, and anyone's empty retained
  message (a deletion) is taken.
- **The Kafka pipe's log says what is true, once**: while Kafka could not be reached, the pipe logged "Kafka
  cluster k answers - sending 9168 kept records again" about once a second, which it did not, and "Kafka could not
  take records" every second as well. Records kept for Kafka are now said once when they are first sent again -
  that Kafka can be reached, or that they are tried every 30 s until it takes them - "Kafka could not take
  records" when it begins and then once a minute, and "Kafka takes records again" once, when a delivery
  succeeds.
- **An idle server holds only what it uses**: given half of a 31 GB host, a server with nobody connected held
  about 250 MB (330 MB with 8 shards), and one given 256 MB about 80 MB - too much for a panel with 1 or 2 GB.
  Each listener built a slot for every connection the server might take, the shards' mailboxes to each other were
  built whole for `--mailbox`, and the subscription index held a bucket for every two sessions the server might
  hold. They now grow as clients connect, messages wait and subscriptions arrive, in fixed blocks up to the same
  limits, and the mailboxes give their blocks back as they empty. Idle, the server now takes 18 to 27 MB whatever
  `--memory` says; the figures are in docs/footprint.md.
- **The memory guard no longer lets go of a server past its memory**: after a minute held with the memory not
  growing it let go - meant for retained messages and sessions kept on purpose - even with the server at 161 % of
  what it may use and its container at 81 %, and each minute after that it let go again a little higher, while the
  server grew on until its container was at its limit. It now lets go of held memory only with the server within
  what it may use and its container under the guard, and takes hold again 5 points past where it let go, past
  100 % at the latest, or as soon as its container reaches the guard. And a server hovering at its guard now takes
  hold: the memory the allocator held free was given back before every sample, five times a second - each time a
  walk of the whole heap with every allocating thread waiting - and measured under the guard each time, so a
  gateway at 99 % of its share never did (Linux builds on glibc; now at most every 5 s).
- **A gateway's API answers while its broker is overloaded**: every `SetValues` first fetched a copy of the edge
  node's whole declaration (12,000 metrics on a gateway) and a count of everything it had kept - a scan of up to a
  million stored values - on the thread that runs the connections, even when the memory guard was about to refuse
  it. With the link down and history piling up, calls took seconds, the gateway's core timed out
  (`DEADLINE_EXCEEDED`), and each call waiting held its own copy of the declarations. `SetValues` now looks up only
  the metrics it is given, is refused at once while the server is over its memory guard, and `GetEdgeNode`,
  `ListEdgeNodes` and `PutEdgeNode` count what an edge node keeps from its running totals instead of the disk.
- **An edge node's history no longer costs ten times what was counted**: what managed connections and edge nodes
  hold in memory before the disk was capped at 64 MB counted as the topic and payload alone - some 700 MB of real
  memory for a gateway with a 256 MB share. It is now counted at what holding it costs, capped at a sixteenth of the
  server's memory (`sessions: outbox-memory-mb`, `--outbox-memory-mb`, `MODBEE_SESSIONS_OUTBOX_MEMORY_MB`) and said
  at start with the other limits. The values a `SetValues` keeps are written in one commit, not one each.
- **A gateway restarted after an outage answers at once**: an edge node read everything it had kept - a million
  values after a long outage - in one go as the server started, every API call waiting behind it. It now reads
  them back a page at a time between other work, and is born once they are read.
- **A retained message with an expiry is no longer dropped the moment it is stored**: one stored while the server
  was busy could be read as 49 days old by the same pass and deleted at once, so a later subscriber never got it.
  The same holds for a queued message's expiry and for every connection and session timer measured from a moment
  inside a pass (a client's CONNECT deadline, its keep alive, a session's expiry).

## [0.1.25]

The server at its limits. Run to failure with fixed CPU and memory - message storms, connection storms, slow and
stalled consumers, retained floods, gateways faster than their links, Kafka stopped and restarted - it now throttles,
answers every refusal with a reason, counts what it gives up, and recovers: never killed for its memory, never left
waiting. A consumer group keeps its own overflow and never stalls the others, and nothing it accepted is lost to a
Kafka outage or a crash.

### Changed

- **A consumer group whose application is gone no longer stops the others**: a group that was full refused more by
  default, and on a managed connection that stopped the whole connection reading - MQTT has one brake a connection -
  so every live group on it starved with the dead one (675,000 messages stuck in a stress test). The default is now
  `on_full: ON_FULL_KEEP`: past its memory share a named group keeps its newest messages on disk, past its disk
  allowance it drops its own oldest, counted and logged, and it never refuses a device or holds a connection back.
  Its application, back, reads everything still kept, in order. **To keep the old behaviour**, open the group with
  `on_full: ON_FULL_REFUSE`: it still refuses (`0x97`) and holds its connection back - for a group that must never
  lose anything (a link over Kafka that leaves what it is behind by in Kafka, say), best alone on its connection. A
  group kept from before takes the new default at its application's next open that gives no `on_full`.

### Added

- **Consumer groups keep on disk past their memory share** (`ON_FULL_KEEP`): `api.group-disk-mb`
  (`--group-disk-mb`, `MODBEE_API_GROUP_DISK_MB`) is what they keep there together - a tenth of the space free where
  sessions are kept, at most 4 GB; `0` keeps nothing on disk, for an SD card or eMMC - each its share, or its own
  `ConsumeOpen.max_disk_bytes`. Only a group that is behind or has nobody reading writes to the disk; what it keeps
  there outlives a restart, and at start only its memory share is read back into memory. `GroupInfo` `queued_on_disk`,
  `disk_bytes`, `disk_limit`, `dropped_oldest`, `on_full`; `Admin.Stats` `groups_on_disk`, `groups_disk_bytes`,
  `groups_disk_limit`, `groups_dropped_oldest`; `/metrics` `modbee_groups_on_disk`, `modbee_groups_disk_bytes`,
  `modbee_groups_disk_limit_bytes`, `modbee_groups_dropped_oldest_total`; `Hello` feature `groups.keep`.

### Fixed

- **A crash no longer loses what was read from Kafka but not yet safe**: a `kafka-to-mqtt` mapping, and a Kafka
  connection, committed a record's offset as soon as the server's own queue held it - so a server or container that
  died lost everything in that queue (up to 50,000 messages on a Kafka connection) and in the consumer groups' memory,
  and Kafka never sent it again. A platform lost 246,000 values this way. Now a record is committed only once every
  kept consumer group that took it (a named group, with `sessions: store: file`) has it on disk or acknowledged; per
  partition the commit stops at the lowest record not yet safe, and after a crash the rest is read again from Kafka -
  a group may see a record twice, never not at all. A record that reaches only live subscribers or a stream of its
  own is safe once handed over, as before.
- **A Kafka outage no longer loses what was on its way to Kafka**: a message sent to Kafka by an `mqtt-to-kafka`
  mapping that Kafka had not taken within 30 s (`message.timeout.ms`) was dropped and counted as failed - every
  QoS 0 message published in the first seconds of an outage, before the publishers noticed, and QoS 1/2 publishers
  were told `0x97`. A platform lost 6,150 Sparkplug messages to a two-minute Kafka stop this way. Now a delivery that
  fails for a reason that passes (Kafka down, a timeout, a partition between leaders) is kept, in order, and sent
  again once Kafka answers; newer records wait behind it, so each key's records still arrive in publish order, and a
  QoS 1/2 acknowledgement waits for Kafka. What is kept shares the producer's own allowance
  (`queue.buffering.max.messages` / `.kbytes`); past it a new message is refused at once and counted. Only what
  sending again cannot fix - too large, not allowed, no such topic, a refused login or certificate - counts as
  failed. New: `modbee_kafka_mqtt_to_kafka_retried_total` and `modbee_kafka_mqtt_to_kafka_held`, and `retried` and
  `holding` in `/health`. Kept records are in memory: a server stopped meanwhile says how many it did not send.
- **max-connections is the whole server's, exactly**: each shard took its share and a quarter more, for an uneven
  spread, and checked only its own count - two shards held 81,952 connections where 65,536 were asked. One count
  for the server now; the one past it is told 0x89 Server busy, wherever it lands.
- **Connections are sized from what they cost**: the default allowed a connection per 16 kB of the memory, all of it,
  while one being sent to costs about 17 kB (48 kB with TLS) - 50,000 subscribers took a 1 GB server past its limit
  within a second of their first messages. Half the memory now, at the measured cost.
- **Over the memory guard, a new connection is answered, not left waiting**: it sat in the kernel's backlog while
  the guard held - a timeout and no reason, and an admin locked out with everyone else. It is told 0x97 Quota
  exceeded (3.1.1: 0x03) and closed; the server's own connections, every admin login (and any in
  `overload-exempt-logins`) still get in, and their publishes and empty retained messages (deletions) are taken.
- **The memory guard lets go of memory held on purpose**: retained messages and connected sessions do not drain,
  and the guard held for ever, every publish refused until a restart. Held a minute with the memory not growing
  (`memory-guard-steady-ms`), it lets go, and takes hold again 5 points higher (`memory-guard-regrow-percent`) or
  with the container near the kernel's limit (`modbee_overload_steady_releases_total`).
- **The retained store grows a chunk at a time**: its slots were one array that doubled when full, and at a
  million topics a growth needed the old array and one twice its size at once - on every shard together, since each
  holds every retained topic. A 1 GB server went from 870 MB to its limit within a second, before its memory guard
  looked again, and was killed. Slots come 4,096 at a time now, and none moves.
- **A limit set past the memory is said at start**: `max-retained` 5,000,000 on a 1 GB server, about 4 GB of
  retained messages, was taken silently. It is still taken - the guard holds before it is reached - with what it
  could take, at start and in the diagnostics log.
- **Every consumer group together is held to a share of the memory**: each group was capped in messages only, so
  two groups an application had stopped reading filled to their caps - 131,072 messages each, about 3 kB a
  message - and a 1 GB server was killed for its memory. What they hold together is counted at what each message
  costs in memory and capped (`api.group-memory-mb`, `--group-memory-mb`; an eighth of the memory): past it a group
  holding more than its share is full, refusing (0x97, the connection held back) or dropping as it says, counted,
  and room comes back as the application reads. A group under its share still takes, so one nobody reads cannot
  stop the others. `GroupInfo.queued_bytes`, `Admin.Stats` `groups_held_bytes`, `groups_held_limit`,
  `groups_full_by_bytes`, and the same in `/metrics`.
- **Consume streams are opened at the pace the server keeps up with**: a client opening and dropping streams in a
  loop, 16,000 a second, took the server's time from everything else, and other callers went unanswered for
  seconds. Opens are paced for the whole server and for each client address (`api.consume-opens`,
  `api.consume-opens-per-client`; 100 a second a CPU, a fifth of that a client): past either, an open is answered
  `RESOURCE_EXHAUSTED` with `retry-after-ms`, counted (`consume_opens_refused`, `modbee_consume_opens_refused_total`).
- **An edge node's link that falls behind is refused, whatever its replay window holds**: `SetValues` says "send
  again later" once what it sent waits too long for its proof. That was read from the oldest entry of the replay
  window, and once the window was full its oldest went to make room - what was left was always young, so a gateway
  sending more than its link carried accepted everything while the link fell tens of seconds behind and its queue
  grew. The probe the node sends behind its data says how far behind the link is, and is read now.
- **The Application API's calls hold no more memory than the server allows**: each call is read whole before it is
  answered, so many large `SetValues` at once held hundreds of MB the memory guard could not refuse - a gateway's
  box was killed for its memory at a million values a second. gRPC's own quota now bounds what calls in progress
  hold (`api.memory-mb`, `--api-memory-mb`; a quarter of `memory` by default, at least 32 MB): past it, callers
  wait. A `SetValues`, and an edge node's info read (`GetEdgeNode`, `ListEdgeNodes`, `ListNodes`), are made in a
  block of memory of their own and freed whole: their thousands of small pieces left the heap fragmented, and a
  server polled for a large node's info every 10 s went over its memory guard while idle.
- **A Consume stream acknowledging as it ends no longer takes the server down**: the acknowledgement was handled on
  one thread while the stream's end freed its group member on another, and the server used the freed member - a
  client that reconnected in a loop crashed it within seconds under load.
- **A consumer group's default limit is sized from what a held message really costs**: 3 kB as measured, not 1 kB -
  two groups full at the old default took a 1 GB server past its memory.
- **A subscriber that is sent little holds little**: each session's queue started at a block of 16 delivery slots,
  about 6.7 kB with their buffers, kept for as long as it was connected - 50,000 subscribers took 330 MB, and a
  1 GB server was killed for its memory. A queue starts at two slots now and grows by doubling, and one that has
  been empty for 5 seconds gives its slots back.
- **The queue byte caps count the memory a message holds**: `queue-bytes` and `queue-bytes-total` counted a queued
  message's topic and payload alone, about 110 bytes for a 100-byte message holding about 560, so a cap bounded a
  sixth of the memory it said. A message is counted as its slot, its buffers as allocated and the allocator's own
  share; `queued_bytes` in `Admin.Stats` and `modbee_queued_bytes` say the same. A cap set for small messages now
  holds fewer of them, as it always meant to.

## [0.1.24]

Android, and C for any language. The client and a Sparkplug B edge node behind a plain C interface, as one small
shared library with TLS - in every release for Android's three ABIs, built and tested on an emulator by GitHub. And a
link to a broker that sends a copy per subscription carries each message once.

### Added

- **Android, and a C interface any language can call**: the client and a Sparkplug B edge node behind plain C
  (`c/modbee_mqtt_c.h`), built as one shared library, `libmodbee_mqtt.so` (`modbee_mqtt.dll` on Windows), with
  TLS inside - for Dart through `dart:ffi`, Kotlin, Python or anything else that calls C. It starts no thread: the
  app polls, and callbacks run inside the poll. Every release now carries it for Android's three ABIs
  (`modbee-mqtt-<version>-android-<abi>.tar.gz`: the `.so` at about 0.9 MB on arm64 with wolfSSL trimmed to a
  client, plus the whole C++ library and its headers), built and tested on an emulator by GitHub on every push.
  Android 5.0 (API 21) and later ([android.md](docs/android.md)).

### Fixed
- **A random session id on Android before 9**: the broker's session index took its random seed from `getrandom`,
  which Android has only from API 28; it uses `arc4random` there.
- **A Sparkplug message reaches the application once on a link to a broker that copies per subscription**: a
  broker may send a message once for each subscription of the session it matches, and some do. A Sparkplug host on a managed connection
  subscribes its groups and its STATE, and a consumer group on the same connection reading `spBv1.0/#` subscribed
  that too - so every birth, death and data message came to the application twice, and crossed the link twice.
  While a group's subscription, granted, covers the host's or the edge node's own, theirs is taken back (they still
  see every message); it is subscribed again, before the group's goes, once nothing covers it.
- **A wolfSSL that cannot check an IP address says so**: a client dialling a broker by its address, trusting a CA,
  on a wolfSSL built without IP address names (`--enable-ip-alt-name`; a client-only build may leave it out) was
  refused after the handshake as "not issued to" that address - the wrong reason, sending you to the broker's
  certificate. It is refused before the handshake now, with what to do: build wolfSSL with it, dial a name the
  certificate carries, or pin the key. The server's image has it (`opensslall` turns it on), and a board dials
  TLS through its core's own engine, not wolfSSL.

## [0.1.23]

The gateway's broker, steady. A large edge node's devices put and deleted as screens lease them no longer copy the
whole node, so its memory stays where it is and SetValues keeps up on one CPU; the memory guard acts on memory that
stays, not a moment's spike; settings from the environment work without a file; /metrics says where the memory is.
On the platform's gateway rig (1 CPU, 1 GB, a 256 MB share, 50,000 points, 100 screens): no overload, at most 87 MB,
10,000 values a second at under a second - where 0.1.22 was overloaded 58 times, at up to 354 MB.

### Fixed

- **A device put or deleted on a large edge node costs that device, not the node**: a gateway's edge node declares
  every point it reads - 100,000 on the platform's gateway - and each `PutDevice` or `DeleteDevice` (a screen's
  section leased or dropped) copied all of the declarations four times, checked every one and compared every
  device's, as did reading the node (`GetEdgeNode`, `ListEdgeNodes`). Tens of MB at a time, on the thread
  `SetValues` waits for: on a gateway's one CPU a call took 0.4 s, the memory jumped by 100-200 MB and back, and
  the memory guard took each jump for an overload - on and off every second or two, refusing most values. A
  node's declarations are kept a block a device, shared by every copy: a change makes its own device's block,
  and checks it. Measured on a gateway's shape (1 CPU, 1 GB, a 256 MB share, 100,000 points, 8,400 values a
  second, sections leased and dropped every second): 0.1-0.4 s and 106,600 of 771,800 values delivered before, 7 ms
  and every value after, the memory steady at about 105 MB.
- **The memory guard acts on memory that stays past it, not a moment's spike**: past `memory-limit-percent` for
  `memory-guard-ms` (1000, new: `broker.memory-guard-ms`, `--memory-guard-ms`) before it takes hold, and under
  it again as long before it lets go - at once only when its container is ten points further past, the kernel's
  limit near. Its refusals now count `SetValues`' values too (`overload_refused` stayed 0 while they were
  refused), and the line it logs when it lets go says what was refused in that episode, not since the start.
- **`MODBEE_*` settings are read without a configuration file**: a server started with `--data` alone ignored
  its environment - `MODBEE_SESSIONS_SYNC=full` ran as `normal`. And `metrics:` was read only when the file had
  the section, so `MODBEE_METRICS_PORT` and `--set metrics.port=` did nothing: a setting of it alone turns
  metrics on now.
- **An API edge node no longer echoes a host's write as the metric's value**: a write to a metric declared
  `writable` was kept as its value and published back at the node's next publish (NDATA, its next NBIRTH),
  though the API says the node applies none itself - a write is a request, and the echo told the host it was done
  before the application had acted. A platform's Live Demand lease came back as data and flapped on it. The
  command still reaches the application; the value is what it sets (SetValues). The library's node has
  `applyWrites(false)` for this; its default, a node that carries out its own writes, is unchanged.
- **A watch keeps a slow reader's newest state, not every change**: `Connections.Watch` and
  `Sparkplug.WatchEdgeNodes` queued every change for a caller that read slower than they came, without limit;
  what waits is at most one for each connection or edge node now.

### Added

- **/metrics says where the memory is**: the server's resident memory, its budget, its container's, the guard
  (`modbee_overloaded`, `modbee_overload_episodes_total`), what the sessions hold, and each managed connection
  (up, traffic, what waits to go out, what is stored) and Sparkplug edge node (born, births, values sent and
  kept, busy refusals, history, replay, SetValues latency).

## [0.1.22]

Sparkplug alias 0. A metric an edge node numbers 0 - some edge nodes number their metrics from 0 - keeps its birth
value and its data is read by that alias.

### Fixed

- **A Sparkplug metric with alias 0 keeps its value and is found by its alias**: 0 is a valid alias, and some edge
  nodes number their metrics from it, but the host took 0 for "no alias". The metric's birth value
  was dropped (ListNodes showed it without one until data came) and its data went unresolved; on a board, data by
  alias 0 landed on a metric born without an alias instead.

## [0.1.21]

Sparkplug as it is sent. Data by name with no datatype - as Sparkplug says data should be - is read as its birth
declared it, signed integers and a Template's members included. An edge node's history goes once, proven, however
often it is born again. A reopened group takes its new excludes, and a record Kafka did not take says why.

### Fixed

- **A Sparkplug metric sent by name with no datatype is read as its birth declared it**: a node that sends data by
  name, not alias, and leaves the datatype out (as Sparkplug says data should) had its values read without one -
  an Int8 of -128 reached the application as 4294967168, Int16 and Int32 the same. The birth's datatype is applied
  by name now, as it was by alias, and to a Template's members too (by their place in the instance, or the
  definition it names).
- **An edge node's history is sent once, not again after every birth**: what it kept left the outbox only after the
  node had stayed born for two keep-alives, so a node born again sooner - a host's rebirth request, a declaration
  changed - sent all of it again each time, and `history` never came back to 0. Each batch is now proven by a probe
  the node sends behind it (a round trip, within a moment) and goes then; only what a lost link or a rebirth
  withdrew before its proof is sent again.
- **A named group opened again with other `exclude_filters` takes them**: it kept the excludes it was first made
  with, so a `#` group told to leave Sparkplug to another went on taking it, and nothing said so. The latest open's
  excludes - and `exclude_origins` - are the group's now, kept across a restart. An exclude that is not a topic
  filter is refused, naming it.
- **A record Kafka did not take says why**: `modbee_kafka_mqtt_to_kafka_failed_total` counted, and nothing said what
  failed - a burst that recovered within the minute the stalled check waits for left only a number. Each mapping
  now keeps the last failure's reason and time (`Kafka.Status` `last_failure`, `last_failure_ms`; `/health`
  `lastFailure`, `lastFailureAt`), counts those refused because the producer's queue was full
  (`failed_queue_full`, `modbee_kafka_mqtt_to_kafka_queue_full_total`), and the diagnostics log has a warning naming
  the reason - at most one a second, repeats folded together.

## [0.1.20]

The storm and the gateway. A gateway that kept the commands of a hundred screens no longer grows until it is killed:
one table of names per edge node, shared by every command. A storm of reconnects is taken at the pace the server and
its application keep up with - an authority asked at its own pace, its answers kept across a restart, a running
server taken over by an application that restarts, consume flow in bytes, a client told "not now" waiting. And a
gateway with every device port closed runs its own edge nodes: the server's connections to itself have a listener of
their own.

### Fixed

- **A gateway's server grew until the kernel killed it while screens watched it**: every NCMD or DCMD for an edge node
  the server runs carried a table of all the node's metric names made for it alone - 4 MB for a gateway of 50,000 -
  and a command read slowly kept its own, so the commands of a hundred screens grew the server by megabytes a
  second, past its memory share, until it was killed. One table per node now, shared by every command and made again
  only when its declarations change: the same load measured 918 MB before, 146 MB flat after.
- **A slow link no longer writes every value to the disk**: an edge node's held values are written only once its link
  has proven nothing for twice `write-after-ms` (dead, not noticed yet) or it is not born - a link that still proves,
  however late, keeps them in memory.
- **`RebirthEdgeNode` is no longer refused between sessions**: asked while the node's connection was coming up again -
  put again, or the link down - or while its birth waited for a primary host's STATE, it answered
  `FAILED_PRECONDITION` "it is not connected", and an application that restarted and asked at once logged a failure.
  It is taken now: born at once, or by the next birth, with what the node declares then. `NOT_FOUND` only for a node
  that is not running.
- **A `this_server` connection connects with every device port closed**: it used the plain listener, or the TLS one,
  so a server started `--no-plain` with no TLS - a gateway whose devices may not connect yet - left it backing off
  ("this server has no listener to reach it on") and the edge nodes on it never born; and turning the plain listener
  off disconnected it with the devices. The server's own connections now have a listener of their own: loopback, a
  port the system picks, its own login only (any other refused, 0x87), up whatever device listeners are open.
- **`Connections.Reconnect` starts the backoff again** from its first step: an attempt asked for that fails is tried
  again within a second, not after what earlier failures had grown the wait to (up to a minute).

### Added

- **`SetValues` pushes back** (`RESOURCE_EXHAUSTED`, nothing taken - send the same again later) while the server is
  over its memory guard, or the node's link is behind: what it sent waits for its proof past half of
  `write-after-ms`, or its client's queue has no room. Counted (`SparkplugEdgeNodeInfo.busy_refused`). And a
  connection's back-pressure: `ConnectionInfo.outbound_waiting`, `outbound_unwritten_bytes`.

- **An application's authority takes questions at its own pace** (`AuthorityOpen.max_in_flight`): past it they wait
  in the server, those through a named listener first - a gateway's link is never kept waiting behind a herd of
  devices - then in the order they came. One whose time runs out while it waits is never asked; one asked is
  withdrawn (`AuthorityDown.withdrawn`), so the application can skip the work. A busy application answers
  `REFUSAL_BUSY`: 0x89 Server Busy, never kept, an earlier answer still serving. `Admin.Stats` says what waits, what
  was withdrawn or answered busy, and how long answers take.
- **An authority's answers outlive a restart**: with `--data`, written once at a clean stop (`authority.keep`) and
  read back at the start, less the time it was down - devices coming back are answered from them, not asked of the
  application all at once.
- **Taking over a running server**: `Hello` says this run (`pid`, `started_ms`, `run_id`), and a hang-up no longer
  stops `serve` - an application that restarts finds the server it started, takes it over, and no device notices
  ([app-api.md](docs/app-api.md#adopting-a-running-server)).
- **Consume flow in bytes**: `max_in_flight_bytes` per member, and a byte `budget` several groups of one process
  share - megabyte births cannot pile up past the memory the application has.
- **`Sparkplug.TuneEdgeNode`**: an edge node's history rate, history limits and replay window changed while it
  runs - no birth, its devices untouched.

### Changed

- **Told "not now", a client waits**: the library's client and the server's connections wait at least 2.5-5 s after
  0x89 Server Busy (`busyBackoffMs`), and the library's at least 30 s after 0x9F or 0x97 (`rateBackoffMs`), drawn at
  random as every reconnect - a fleet told busy together spreads. A connection told 0x9C Use Another Server or 0x9D
  Server Moved with a Server Reference goes there next (`MqttClient::serverReference()`).

## [0.1.19]

The disk, the machine and the edge. A gateway on an SD card or eMMC: under 10,000 values a second the server writes
nothing to its disk, its log keeps only what is wrong and backs off, and declaring a gateway's devices no longer
rewrites megabytes. Limits that are a matter of memory are sized from the machine - or from the share given it
(`--memory 25%`) - and said at start; a container's limit is watched so the kernel kills nothing; new connections
are taken as fast as the server answers them. An edge node keeps its host's commands whatever the application does,
and its replay window follows the flow. Site keys can be suspended, revoked and pasted back.

### Changed

- **Limits sized from the machine.** Those that are a matter of memory are no longer fixed numbers: `--memory` /
  `broker.memory` (bytes, or a percent of what is detected: its container's limit, else the machine's; default all
  of it) is what the server may use, and connections (16 kB each, within the open files), the named listeners' room,
  retained topics, a consumer group's queue, the write-behind, an authority's cache and an edge node's replay window
  are each a share of it unless set. A gateway's broker given `--memory 25%` takes a quarter, not the whole
  container it shares. At start the open-files soft limit is raised to the hard one, a connection limit past what it
  allows is lowered to fit and said, and one line says what was chosen from what. **Changed on upgrade**: defaults
  follow the machine - `max-connections` was 100,000, `max-retained` 100,000, `group-queue` 100,000,
  `write-behind-mb` 256, the authority's `cache-size` 1,000,000 and `max-pending` 10,000; set them to keep those.
- **New connections paced by load** (`--max-connecting`, `broker.max-connecting`, `Admin.PutListeners`
  `max_connecting`; 256 a CPU): connections taken and not yet answered - a TLS handshake, a CONNECT, an authority's
  answer - are at most that many at once, and the rest wait in the kernel's backlog, taken as fast as the server
  answers them. A restart's storm of devices is admitted at the pace the server keeps up with, never a hundred
  thousand handshakes and authority questions at once; named listeners are not held by it. The fixed 1,000 a second
  (`max-connect-rate`) is off by default (0), still settable; 20,000 devices took 20 s to get in under it.
- **The memory guard watches the container too**: past `memory-limit-percent` of its limit for every process in it
  together (less the file cache), it takes nothing new in, as for its own share. A gateway's broker was killed by the
  kernel at the container's limit while its own share was a quarter of it.
- **The diagnostics log writes only what is wrong, backed off.** Connects, disconnects and subscriptions are kept in
  memory (the newest 20,000 of every kind, `memory-entries`), read with the file; refusals, warnings and errors,
  sign-ups, admin changes, links, starts and stops go to the file - the same again within a minute counted and
  written once with its count, at most `disk-per-minute` (120) a minute, in batches at most every `write-every-ms`
  (10 s): each commit is 30-40 kB of write-ahead log, and one an entry was a megabyte for 25 entries on a gateway.
  `activity-on-disk: true` keeps the comings and goings in the file too.

- **`Authority.Serve` says it is open at once**: its response headers go when it accepts the stream, not with the
  first question, so an authority asked nothing for a while sees it is open (a refusal is still a status alone).
- **The hosts file is not rewritten when nothing in it changed** (a gateway rewrote an empty one 28 times in 20 s).
- **An edge node's devices and current values are written at a clean stop, not on every change.** Each `PutDevice`
  rewrote every declaration of every edge node - 9.6 MB a time for a gateway of 50,000 metrics, its 45 sections
  about 200 MB at each start and 9.6 MB more whenever a screen began watching a section - and its current values
  were rewritten once a second while they changed. Now its bdSeq is written as it moves (a few bytes), its node's
  own declaration when `PutEdgeNode` changes it (the same again is not written), and devices and values at a clean
  stop; after a kill the application declares its devices again as its stream reconnects.
- **`sessions: sync: full` no longer writes an edge node's own live values at once**: they follow
  `write-after-ms`, as under `normal` - on the disk only if one waits unproven. Full is for what a client handed the
  server (a consumer group's message, a QoS 1/2 publish kept for a session), on the disk before it is acknowledged,
  as before. Writing every live value cost a gateway at 10,000 values a second most of a core and its flash: a
  SetValues call 0.19 ms became 0.93, every value written.
- **No per-login limit by default** (`max-sessions-per-login`, `max-retained-per-login`: 0, no limit). They were 8 sessions and 1,000 retained topics a shard: a fleet sharing one login - 410
  Sparkplug nodes on a platform - had 94 refused, a total that hung on the shard count and the hash of each client
  id. Still settable, for a broker shared by several customers; the server's `max-sessions` and `max-retained` bound
  every login as before. **Changed on upgrade**: set them back to 8 and 1000 to keep the old limits.

- **A connection to this server takes each shard's messages on that shard** (`this_server`: a Sparkplug host or edge
  node on the server's own devices). It held one session, so every device's message went to the one shard holding
  it, which did the delivering for all the others - twice the others' work at a platform's storm of 410 nodes, the
  next limit at scale. It now holds a session on every shard (`local-s<k>-<client id>`, the internal login's,
  "shard-local"): each is sent only what its own shard's devices publish, so each shard delivers its own, nothing
  crosses between them for it, and a device's messages still come in order; retained messages once, through shard
  0's. Measured at 10,000 Sparkplug messages a second through such a host: the server's CPU 1.6 cores to 1.0, p99
  17-32 ms to 16 ms; at 4,100 the busiest shard 2.3 times the others to even.

### Added

- **A site key's state: suspended, revoked, active** (`key set --state`, `key.set "state"`, `PutKey` `state`), over
  every login the key let in and its own sign-ups. Suspended: the devices stay connected and nothing they publish is
  taken (refused, counted, logged) - a suspected breach stops the data, not the devices. Revoked: signed out at once
  and refused (0x8A). Active: back on their next try. No device signs up with a suspended or revoked key.
- **A site key backed up and pasted back** (`key create --key`, `key.create "key"`, `PutKey` `key_text`): its
  `<name>.<secret>` makes it the same key again - on a new server, or after it was removed - so every device that
  has it carries on: it signs up as before, and the logins it let in log in as they did. A key in another form (one
  a person chose, or from another system) is kept too: at least `authentication: min-key-length` (16,
  `--min-key-length`) characters, found by its whole text, kept as a PBKDF2 hash with the store's own salt. The login
  store gains two columns in place (its shape 4); every key there stays as it was, active.
- **`Admin.Stats`: the disk and the memory** - what the process has written to storage since it started
  (`disk_written_bytes`, of it `state_files_written_bytes`), so a gateway's flash wear can be watched; what it holds
  (`resident_bytes`), may use (`memory_budget`), and its container's use and limit. `Admin.ListListeners`:
  `max_connecting`, `connecting` now, `connects_held`. `Admin.ListLog`: `repeated`, `over_rate`.
- **What an edge node the server runs did, in its `SparkplugEdgeNodeInfo`**: its last 1,024 `SetValues` timed
  (`set_values_wait`, waiting for the connections thread; `set_values_run`, run there - p50, p99, max); values sent
  live and kept as history (`values_sent`, `values_kept`); its replay window's size, what it holds, and what it wrote
  to `outbox.db` (`replay_size`, `replay_held`, `replay_written`); commands for it no group took, dropped
  (`commands_unclaimed`). And a connection's bytes both ways
  (`ConnectionInfo.bytes_in`, `bytes_out`).

### Fixed

- **An edge node the server runs lost its host's commands while the application's stream was closed** (a restart, a
  broken stream): its NCMD and DCMD were the application's subscriptions, and an MQTT subscription is one per filter,
  so the stream closing unsubscribed the node - born, and deaf to Live Demand and rebirth requests until it was born
  again. The node holds them for its whole session now, as Sparkplug asks, and a host its own STATE and groups. It
  answers a rebirth request itself, the application attached or not; any other command no group takes is dropped
  and counted (`commands_unclaimed`) - never kept for later, as a write applied late is worse than none - and a
  named group keeps what comes while it has no member, for its next one.
- **An edge node's replay window let values go every second on a healthy link**: it was sized from the node's own
  metrics (twice them, at least 4,096), and a node declaring 4 whose devices add 50,000 sends 10,000 values a second
  between proofs. It grows now as values flow, up to `replay_window` or the server's `sparkplug: replay-window-max`
  (`--replay-window-max`; a 64th of memory, 40 bytes a value), and asks for proof as soon as it is half full, so what
  it holds is bounded by the round trip and only a slow or dead link makes it grow. Measured at 10,000 values a
  second: nothing lost from it, nothing written to disk, `SetValues` p99 under 12 ms.
- **A connection's `messages_out` stayed 0 while an edge node sent 10,000 values a second on it**: it counted only
  the API's publishes and store and forward's. It counts everything published on the connection now.

- **A CONNECT an application's authority refused, or had no answer for in time, was in no log**: the events left
  every login-gate refusal to the gate to log, and only the login database's does. They are kept now, and say what
  happened - 0x88 "no answer about its login in time (authority-timeout-ms), or nobody to ask - come back", 0x89 "too
  many logins waiting for an answer" - where every one used to read "its login was refused".

## [0.1.18]

Limits, safeguards and the disk. Every limit the server has can be set - a `serve` flag, a `modbee.yaml` key, the
Application API where it changes live - with defaults sized for a server; hitting one is counted, logged and said,
never silent. A memory guard keeps the server from being killed for its memory. A message the applications confirm
promptly is no longer written to the disk at all. Measured on the stress rig: a durable consumer group at 2,500
messages a second wrote 2.9 GB in 80 s, and now 1 MB; a birth storm of 410 Sparkplug nodes and about a million
metrics comes up with nothing dropped. Half the CPU at moderate loads, a Consume stream off the thread that feeds it, and Kafka's records no longer waiting for a timer.

**Changed on upgrade** - defaults, each settable back: `max-packet` 64 KiB to 16 MiB; `queue-bytes` 1 MiB to 16 MiB;
`queue-bytes-total` 64 MiB to a quarter of the memory the server may use; `subscriptions` 32 to 1024 per session;
`max-retained` 10,000 to 100,000; a Consume stream's `max_in_flight` 100 to 1000; a Kafka link's `receive_maximum` 256
to 4096 and retained 1,000 to 10,000. A durable consumer group (`--data`) acknowledges a device's QoS 1 message once
the group has it, and writes it only if it waits 5 s unconfirmed (`sessions: sync: full` keeps writing every one
before its acknowledgement); an edge node's live values likewise. `retained: store: file` is now a SQLite file of the
topics, written as they change; the old snapshot is converted at the first start and kept as `.snapshot`. Retained messages are
kept in memory only by default, `--data` included (it used to turn the file store on): `--retained-store file` keeps
them on disk too. A managed connection's messages in a consumer group are dealt by Sparkplug edge node (else topic),
not all to one member.

### Changed

- **Half the CPU at moderate loads: a shard woken from idle waits 200 us before it works** (`broker.batch-us`,
  `--batch-us`), so one pass - its system calls, its writes to each subscriber - takes several messages instead of
  one. Measured on a 4-CPU container (1,000 publishers, 4 subscribers, 2 KB at QoS 1, 20,000 a second in): 101 % CPU
  down to 48 %, median latency 0.07 ms to 0.58 ms, p99 1.2 ms. At five times the load: 218 % to 126 %, and none dropped. `0` keeps every message the
  moment it arrives - the lowest latency, the most CPU.

- **Retained messages are kept in memory only by default** - nothing written to the disk for them - `--data`
  included (it used to turn the file store on). `--retained-store file` keeps them on disk as well:
  the topics that changed are written `retained.save-after-ms` after a change (60 s by default; 600000 is ten
  minutes, 1800000 thirty) and everything when the server stops. It was two seconds, and a fleet whose retained topics all changed every second wrote 58 GB a day.
- **Store and forward writes the disk only when it is needed**: a message is kept in memory while the link is up and keeping up, and written to `outbox.db` once the link is
  down, it has waited `sessions.write-after-ms` (5 s) unacknowledged, or memory holds 64 MiB of them; everything at a
  clean stop. A message acknowledged at once never touches the disk - every one was written and deleted again. A
  crash loses at most the last few seconds the link had not acknowledged; `sessions: sync: full` writes every one at
  once, as before.

- **A Consume stream sends on threads of its own** (`mb-api-send`), not on the thread that dealt it the message - a
  shard's, or a managed connection's, which every message of that connection goes through. It waits `api.batch-us`
  (`--api-batch-us`, 1000 us; 0: at once) for more, and they go out in one write. A Sparkplug payload of plain
  metrics goes from its bytes to the API's in one pass, nothing built in between; DataSets, Templates, arrays,
  metadata and properties are read as before. Measured on one platform's storm (410 Sparkplug nodes, 4,100 messages
  a second of 100 metrics, a managed host and one stream): the server's CPU from 0.66 of a core to 0.47, the
  connection's thread from 30 % to 16 %, none lost, p99 17 ms.
- **The server's threads have names** - `mb-connections`, `mb-groups`, `mb-sessions`, `mb-api-send`, `mqtt-shard-N` -
  so `top -H` and a profiler say which part is busy.

### Fixed

- **A managed connection's messages all went to one member of a consumer group** (`PICK_PUBLISHER`): they carry no
  publisher's client id, and keyed on nothing they all hashed alike - a platform's 410 nodes on one of its three
  members. One Sparkplug edge node's messages now stay together, in order, and the nodes spread over the members;
  other topics each their own.
- **A Sparkplug decode's error could break a Consume stream**: it named the metric as the payload did, and a name
  that was not UTF-8 made the whole message one a client's parser refuses. The error is UTF-8 now.
- **Kafka: records waited for a 100 ms timer, and a shard with a Kafka mapping never slept** (Linux). Kafka's client
  wakes a shard by writing its descriptor itself; since the shards stopped reading a descriptor nothing had
  signalled, that write was never read, so the shard kept waking with nothing to do and its Kafka work ran only on the
  100 ms timer - about 100 ms more at each Kafka step. Measured on the platform's path (10,000 Sparkplug messages a
  second, MQTT to Kafka to a managed connection): median 111 ms to 14 ms, p99 130-214 ms to 21-44 ms.
- **The Windows build compiles again** - a queue of a type MSVC's `std::deque` needs whole (`GroupStore`).

- **A managed connection kept at most 32 subscriptions, and the rest vanished.** The broker's default of 32 a session
  applied to the server's own connections too, so the 33rd filter of a Sparkplug host or consumer group on
  `this_server` was refused - and the connection took it as subscribed anyway: no log, no counter, commands that never
  arrived, a host that thought every node offline. A refused filter is now followed to its answer, never taken as
  subscribed, said in `ConnectionInfo.refused_subscriptions` with why, counted, logged and asked for again; the broker
  counts a refusal over the quota (`subscriptions_refused`) and says it as a `subscribe-refused` event; the server's
  own connections have no subscription limit; and the default is 1024, the slots growing sixteen at a time.
- **The disk was written for every message.** A durable consumer group wrote each message to `groups.db` and deleted
  it a moment later when the application confirmed it (36 MB a second at 2,500 messages a second); an edge node did
  the same with every live value in `outbox.db` (150 GB a day at 10,000 values a second, and most of a gateway's
  CPU). Both now write only what waits unconfirmed (`sessions: write-after-ms`, 5 s), and a message confirmed before
  then is never written. The retained store rewrote every retained message two seconds after any change; it now
  writes only the topics that changed.
- **A message larger than the other broker takes vanished.** A managed connection's message over the other broker's
  Maximum Packet Size - a 1.9 MB Sparkplug birth against 1 MB - was dropped with no sign. It is counted
  (`ConnectionInfo.dropped_too_large`), said in `last_error` and logged.
- **The Application API refused any message over 4 MiB** (gRPC's default): an edge node of 50,000 metrics could not be
  declared. 64 MiB, `api.max-message-mb`, gRPC and REST alike.
- **Refused connections with no reason.** A CONNECT turned away by the login check (a password, the authority), for
  an MQTT version, a client identifier or an invalid Will had no `connect-refused` event and, outside the login
  check, no diagnostics entry. Every one now has both, with why.
- **Loss counted nowhere.** A Sparkplug host's refused nodes and metrics (`SparkplugHostInfo.nodes_refused`,
  `metrics_refused`), an edge node's live values its replay window let go (`replay_lost`) and births refused as too
  large (`too_large_for_server`), Sparkplug Aware births a full retained store could not keep, and retained messages
  a full store refused (`retained_refused`) - each is now counted and logged.
- **Fixed sizes a server outgrew** (the library's host build): 16 QoS 1/2 publishes in flight per connection (256),
  8 subscribes in flight (64), 16 filters in one SUBSCRIBE (128 - a client sending 17 was disconnected), 8 user
  properties (32 - the ninth disconnected its sender), 4 subscription identifiers (32), a Sparkplug template's 8
  parameters (64 - the ninth failed the whole birth, and its rebirth failed the same way, for ever), 4 properties kept
  per metric (8). A board's sizes are unchanged.

- **A quarter of the CPU went on system calls that did nothing.** Every shard called accept() on every pass whether
  a connection waited or not, signalled the other shards on every pass whether they were asleep or not, and read its
  own wake-up whether it had been woken or not: 860,000 system calls in 10 s at 20,000 messages a second, half of
  them failing. A listener is now accepted from when the readiness set says a connection waits, a shard is signalled
  only when it is going to sleep, and a wake-up is read only when it was given. Measured (1,000 publishers, 4
  subscribers, 2 KB at QoS 1, 4 CPUs): 129 % CPU down to 96 % for the same messages, median latency 91 to 66 us.

### Added

- **The memory guard** (`broker.memory-limit-percent`, 85): past that share of the memory the server may use it takes
  nothing new in - QoS 1/2 publishes refused 0x97 (at 3.1.1 the connection is closed), QoS 0 dropped, new connections
  left in the kernel's backlog - while acknowledgements and deliveries go on, until ten points under. Counted
  (`Stats.overloaded`, `overload_refused`, `modbee_overload_refused_total`) and logged.
- **A setting for every limit**: `serve` flags `--internal-queue`, `--internal-queue-bytes`, `--mailbox`,
  `--memory-limit-percent`, `--max-session-expiry`, `--connect-timeout`, `--max-sessions-per-login`,
  `--group-queue`, `--write-after-ms`, `--write-behind-mb`, `--retained-save-after-ms`, and their keys; the API's
  `ConnectionSpec.max_queued_operations`, `StoreAndForward.window`, a Kafka link's `max_message_bytes`,
  `queue_messages`, `queue_bytes`, `receive_maximum` and `max_retained`, `SparkplugEdgeNodeSpec.replay_window`,
  `SparkplugHostSpec.metric_limit`; `retained.kafka-load-seconds`. docs/kafka.md, "Sizes and safeguards".
- **`StatsReply.bytes_in` and `bytes_out`**: the payload bytes of `messages_in` and `messages_out`, Sparkplug and the
  Kafka pipe's included - so an application can count the data without a group on everything, and leave Sparkplug
  out of its general group with `exclude_filters`. Metrics `modbee_messages_published_bytes_total`,
  `..._delivered_bytes_total`.
- **How far behind an application is, in time**: `GroupInfo.oldest_ms`. **A connection holding back says so**:
  `ConnectionInfo.reading_held`, `read_holds`, `read_held_ms`.
- `Hello` features `stats.bytes`, `groups.oldest`, `connections.reading-held`.
- `modbee-mqtt bench`: `--session-expiry` (persistent sessions) and `--retain`; `bench conn --lean` takes a host name
  as well as an address.

Measured on a 4-CPU, 2 GB container (`docker/testing/stress`, not shipped): at 20,000 messages a second in and 80,000
out, every message delivered with p99 0.4 ms; at 100,000 in and 400,000 out, 99.995 % with p99 1.4 ms. Two million Sparkplug tags (1,000 nodes) at a million values a second: none lost, 1 GB of memory, 2 MB
written to disk. 100,000 connections held: 690 MB, idle.

## [0.1.17]

Load and backpressure: what a platform does with this server - a Sparkplug host on a managed connection handing every
node's data to a consumer group, over the server's own listener or a Kafka link - now runs at the rate the devices
publish, and an application that falls behind holds messages back instead of losing them. Measured with 250 edge
nodes x 10 devices x 100 metrics, a 4-CPU container: 0.1.16 delivered 891 of 2,443 DDATA a second and lost 41 %; this
release delivers all of 10,000 a second (a million metric values) with p99 17 ms, none lost, and survives twice its
ceiling without running out of memory. Nothing to change on upgrade. Two counters changed meaning:
`KafkaLinkStatus.records_in_invalid` no longer includes records the link's broker refused (`records_in_refused`
does), and a server's default shard count is now the CPUs it may use, not the machine's.

### Fixed

- **A managed connection read about 1,300 messages a second, however fast both ends were.** The thread that runs the
  managed connections read eight packets from each and then slept up to 5 ms, every pass. A Sparkplug host on
  `this_server` or on a Kafka link fell behind at a thousand DDATA a second, its session queue on the broker
  overflowed, and the platform lost 25-45 % of its data with seconds of latency, at a few percent CPU. It now reads
  until there is nothing left and waits on the sockets, not a timer.
- **A Kafka link lost every record its connection could not take.** A record the link's own broker refused (its
  connection was behind and the 50,000 messages it holds were full) was committed and counted with the invalid ones.
  The link now stops reading Kafka while its connection is behind - the partition paused, the record kept and offered
  again, its offset not committed - and goes on from it once there is room: Kafka holds the backlog, as lag, and none
  is lost. `KafkaLinkStatus.records_in_refused` counts any dropped (0 while it works), apart from `records_in_invalid`;
  `waiting_for_room` and `room_waits` say when it waited.
- **A consumer group on a managed connection dropped what it could not hold.** A group that refuses when full (the
  default) refused messages from a managed connection to nobody - there is no publisher to tell. The connection now
  stops reading while such a group is full: what the application is behind by waits in the other broker's queue for
  the session, or in Kafka, and is read when the group has room.
- **A kept group's disk writer had no bound.** Every message a durable group took (`--data`, `sessions: store:
  file`) waited for its writer in memory; a writer slower than the messages arriving held them all until the process
  was killed for its memory (at about 20,000 Sparkplug DDATA a second in a 2 GB container). A message acknowledged
  before it is written is now never written at all, and past 64 MB waiting a kept group takes no more until the writer
  catches up - a managed connection holds back, a device's QoS 1 message is refused with 0x97.
- **Every Sparkplug message a group held carried its own copy of its metrics' names.** A hundred names on each DDATA
  a host resolved - kilobytes a message, twice the payload. Messages of one device now share them until its next
  birth: a backlog of 100,000 Sparkplug messages takes half the memory.
- **Memory a backlog used was kept after it drained.** With glibc (the Docker image), the server now gives back what
  the allocator holds free past 64 MB, every 10 s: a drained backlog of 100,000 messages went from 640 MB held to 200.
- **The server's own connections queued as little as a device.** A Sparkplug host on `this_server` takes every
  node's data on one session, which held 1,000 messages or 1 MB like any device's - a fifth of a second at 2,500
  DDATA a second - so a birth storm at start dropped messages. Its sessions now hold up to 100,000 messages and 256 MB
  of their own, outside `queue-bytes-total`.
- **`serve` ran one shard per core of the machine, not of the container.** In a container given 4 CPUs on a
  24-core host it ran 24, and spent a third more CPU for the same messages with the slowest deliveries four times
  slower. The default is now the CPUs the process may use: its affinity and the container's CPU limit (cgroup v1 and
  v2). `--pin-threads` pins to those CPUs.

### Added

- **`when-full: wait` on a `kafka-to-mqtt` mapping** (`wait_when_full` in the API): a record every session it goes
  to has no room for waits in Kafka - its partition paused - instead of being dropped and counted as `refused`.
  `drop` stays the default; a Kafka link always waits. `modbee_kafka_kafka_to_mqtt_waits_total` and
  `modbee_kafka_kafka_to_mqtt_waiting`, `KafkaMappingStatus.waits` and `waiting`. A waiting partition is `lagging`,
  never `stalled`.
- **`exclude_filters` on `Messages.Consume`**: topics a group does not take though one of its filters matches them -
  a `#` group with `spBv1.0/#` excluded leaves Sparkplug to the group that consumes it. Kept with the group across a
  restart.
- **Drops counted by cause**: `StatsReply.dropped_queue_full`, `dropped_expired` and `dropped_too_large`, and
  `modbee_messages_dropped_queue_full_total`, `..._expired_total`, `..._too_large_total`.
- `Hello` features `messages.exclude-filters`, `stats.dropped-by-cause` and `kafka.wait-when-full`.

### Documented

- Sparkplug records written to Kafka must be keyed by edge node (`key: "${MQTT_TOPIC_LEVEL_1}/${MQTT_TOPIC_LEVEL_3}"`)
  to keep a node's sequence in order; keyed by topic, a host reading them sees a gap on almost every message.
  docs/kafka.md.

## [0.1.16]

Named listeners: a port apart for one kind of client - edge gateways, say - with its own client CA and its own cap
on connections, apart from the server's. Nothing to configure on upgrade: a server without named listeners runs as
before, with room for them kept (`max-listener-connections`, 10000). The authority's `ConnectQuestion.listener` now
says `LISTENER_PLAIN` or `LISTENER_TLS` where it always said unspecified. Also fixed: a full server of several
shards could leave a client unanswered while a shard spun.

### Added

- **Named listeners: a port apart for one kind of client, with its own client CA and its own cap.** Beside the plain
  and TLS listeners, a server can run any number of named TLS listeners - edge gateways on 8885, say, apart from the
  devices' 1883 and 8883. Each has its own certificate, its own client CA (`client-certificates: required`: a client
  without a certificate from THAT CA fails the handshake - one the TLS listener's CA signed does not pass) and its own
  `max-connections`. Its connections count against its own cap and never against the server's `max-connections`, and
  the sessions its clients make never against `max-sessions`, so a flood that fills those cannot lock its clients out.
  Full, the next client is told 0x89 Server busy and the `connect-refused` event and the diagnostics log name the
  listener. Every shard listens on it, as on the TLS listener. `serve --listener
  name=gateway,port=8885,cert=FILE,key=FILE,client-ca=FILE,client-cert=required,max=1000` (repeatable), `broker:
  listeners:` in the file, and `Admin.PutListeners` `extra` while the server runs - the whole set, all or nothing, a
  listener that moves keeps its connections and one left out closes its own with 0x98. Every named listener together
  fits in `max-listener-connections` (10000 by default), room kept at the start. docs/kafka.md, "Named listeners".
- **The authority is told which listener a client came through.** `ConnectQuestion.listener` is now `LISTENER_PLAIN`
  or `LISTENER_TLS` (it was always unspecified), and `listener_name` names the named listener, so a certificate can be
  admitted on one listener only. A decision kept is kept per listener. `ClientEvent.listener`, the events'
  `listener` and `ListenerInfo.name` / `connections` / `max_connections` / `client_certificate_required` say the
  same; `Listeners.listener_connections_ceiling` is the room. `Hello` adds the feature `admin.listeners.extra`.

### Fixed

- **A full server of several shards could leave a client unanswered, with a shard spinning.** A shard's listener
  lends its connections to the shards that own their sessions, and it was sized for its own share - so when the
  kernel handed it more than that, it stopped accepting while the server still had room: the next client waited
  with no answer (not even 0x89 Server busy), and the shard, its listening socket readable, ran at 100% CPU until a
  connection it had lent ended. A listener on a host now takes more when every connection it holds is lent; the
  brokers' own limits still bound what is accepted.
- **On Windows, a listener moved onto a port in use was not refused.** `Admin.PutListeners` moving the plain, TLS
  or a named listener onto a port another socket was listening on succeeded, and the two shared its connections:
  Windows' `SO_REUSEADDR` allows that. It is now refused, `FAILED_PRECONDITION`, as on Linux.

## [0.1.15]

A Kafka → MQTT mapping that stops reading is found, moved on and reported, and stale commands are no longer
delivered. Nothing to configure on upgrade; a command older than 60 seconds is now dropped by default (`max-age`).

### Fixed

- **A Kafka → MQTT consumer could stop reading for good and nobody was told.** After Kafka had been away - a full
  disk, a restart - a `kafka-to-mqtt` mapping could stop with records waiting for it: no error, `polled` frozen, the
  container still `healthy`, and no command reaching a device until the broker was restarted by hand. The broker now
  checks every consumer once a second against what Kafka itself says (its own connection asks where each partition
  starts and ends). A mapping with records waiting and none read for `stall-after` seconds (30), a partition not
  fetched, partitions not assigned, or Kafka away for `down-after` seconds (30) is **stalled**: the broker moves it on
  by itself - fetching again from where it was, or from the start of the log when Kafka deleted records it had not
  read - then makes the consumer anew, backing off, with no restart. Each step is an ERROR in the log naming the
  partitions and the records skipped. After Kafka comes back it checks that every partition is read again rather
  than trusting the client library to recover. A producer whose every record has failed for a minute while Kafka
  answers is made anew too. A partition whose position Kafka has deleted is moved on after 10 seconds. A
  `kafka-to-mqtt` consumer's `session.timeout.ms` is now 10 seconds (librdkafka's is 45), so after a restart Kafka
  hands its partitions back sooner; `properties:` can change it. docs/kafka.md, "When it stops reading".
- **A command queued during an outage was delivered when the outage ended.** A `kafka-to-mqtt` record older than
  `max-age` (60 seconds by default, by its Kafka timestamp) is dropped, committed and counted, never published, and
  logged as a WARN. `max-age: 0` keeps the old behaviour; a Kafka link's store and forward never drops.
- **The container said `healthy` whatever the Kafka pipes were doing.** The image's health check now reads
  `GET /health` on the metrics port, when metrics are on, and fails while a mapping is stalled.
- **`/readyz` read ready on a server whose only mappings read from Kafka**, whatever Kafka was doing. The broker's
  own questions to Kafka now count too.

### Added

- **`GET /health`** on the metrics port: JSON, `200` or `503`, with each mapping's verdict (`healthy`, `starting`,
  `lagging`, `stalled`), reasons, per-partition lag and offsets, when a record was last read and published, and
  the recoveries made. The same document as a **`$modbee/events/health`** event every 10 seconds and on every change
  (with events on), and as `Kafka.Status`'s `verdict` and `health_json` over the Application API. docs/kafka.md,
  "Health".
- **Metrics:** `modbee_kafka_stalled`, `modbee_kafka_reachable`, and per mapping `..._stalled`,
  `..._assigned_partitions`, `..._partitions`, `..._lag{topic,partition}`, `..._last_polled_timestamp_seconds`,
  `..._last_published_timestamp_seconds`, `..._recoveries_total`, `..._skipped_total` and `..._stale_total`.
- **Settings:** `kafka-to-mqtt` `max-age`, `stall-after` and `shared-group` (several servers sharing one consumer
  group: none expects to hold every partition); a cluster's `down-after`. The status line ends with the pipes'
  verdict.

## [0.1.14]

A Sparkplug text metric keeps its own copy of the value it is given. Nothing to configure on upgrade.

### Fixed

- **A Sparkplug text metric pointed at the caller's text.** `MqttSparkplugNode::setAt()` and `set()` kept a String
  (or bytes, array, DataSet or Template) value as a pointer into the buffer it was handed, not a copy. A PLC's
  STRING expression - a CONCAT result, a literal - is a temporary, gone once the block's call returns, so the next
  scan compared the new value with memory that had been handed back: wrong words in a birth or an NDATA, or a crash
  on a board. The node now keeps its own copy of the value, and a value that cannot be copied for want of memory
  is refused (`setAt()` returns false, `outOfMemory()` says so) instead of half-kept.

## [0.1.13]

A client told to stop while it was waiting to retry now stops. Nothing to configure on upgrade.

### Fixed

- **A stopped client went on dialling the broker.** `disconnect()` stood the client down only when it sent a
  DISCONNECT. A client that was not connected - waiting to retry after a refused login or a lost link, or part way
  through a restart - was closed without it, and after a refused login the close took the slow credential retry and
  went back to Reconnecting: a PLC told to disconnect kept trying until it was restarted. A stop now stands the
  client down on every path before anything closes, and a cancelled close never schedules another attempt.

## [0.1.12]

The rest of the review that found 0.1.11's fixes: more ways the broker stayed busy or a message went twice, and
the client, Sparkplug and the server's stores. Nothing to configure on upgrade.

### Fixed

- **A shard stayed busy while a subscriber was behind.** A publisher held back for it, and a message from another
  shard waiting for it, were tried again on every pass without sleeping - for as long as the subscriber stayed
  behind, which for one that is slow but alive (a cellular link) was continuously. They now wait, and go on when the
  subscriber catches up, when the rings have room, or every 10 ms. A shard also drained the others' messages always
  starting from the first, so one busy shard could hold up publishers on the rest.
- **A retained topic sent twice.** One retained while a subscription's retained messages were still being sent (a
  large store, or a queue that had filled) went to the subscriber as it was published, and then again with the
  rest - at QoS 2 too. It goes once.
- **A client sent publishes again out of order** after reconnecting to a kept session, once a slot had been reused;
  and sent them without counting them against the broker's Receive Maximum, so a broker that allows fewer than
  sixteen at once (ten, say) could refuse them and drop the connection, again on every reconnect.
- **A client with `reconnectInitialMs` 0 tried to connect on every poll** for as long as the broker was away. It now
  waits at least 100 ms, doubling as before; and a `reconnectMaximumMs` of 2^31 ms or more no longer wraps to no
  wait.
- **A completion was never called** when a handler that ended the connection concluded more than 256 operations at
  once (64 on a board) - the caller's slot waited for ever. None is dropped now.
- **`subscribe()` said QueueFull while connected and subscribed anyway at the next reconnect.** It now says Queued,
  and goes as soon as the queue has room.
- **A board that could not allocate a larger send buffer was left with none**, and never connected again. It keeps
  the buffer it had, and a Sparkplug node on a shared client no longer reconnects over and over asking for one it
  cannot have.
- **A Sparkplug node or host told to stop, on a client it shares, came back by itself.** A node answered a host's
  online STATE or a Rebirth command with a birth (with no Will, so its death would never be seen); a host answered
  its own offline STATE, echoed back, with online. Neither does now.
- **A Sparkplug node re-subscribed everything once a second** for the whole session when one subscription was
  refused on the client side (a broker without wildcard subscriptions, say), and the broker re-sent the retained
  STATE each time. Only what can still succeed is tried again; what cannot is reported in its status.
- **A device registering with a key waited for ever** if the reply to its request never came. It asks again every
  30 seconds, as it does while the answer is pending.
- **The Kafka retained store could finish loading with a partition only part read** while another server wrote to
  the topic, and the retained messages in the rest were missing until the next restart.
- **A connection's store refused every message, until a restart, after rows in `outbox.db` could not be read**
  (a damaged file): they were dropped but still counted against its limits. They stop being counted, a sender
  waiting on one is answered, and an edge node's history from before its first birth is no longer overtaken by later
  history when some of it will not read.
- **`modbee-mqtt pub --stdin-line` could write to freed memory** when a publish was answered after the wait for it
  had timed out.
- **`Admin.ListLog` (`GET /v1/log`) following with `after_id`** went back to the first page when given the
  `next_page_token` it had returned. The token now carries on from there.
- **The diagnostics log could delete more than `max-rows` asked** after the clock stepped back and the age limit had
  taken entries out of the middle.

## [0.1.11]

Fixes only: a broker that used a whole core while one client stayed connected, three more ways for it to stay busy
or lose a message, and a client that could stop sending on a link that was still up. Nothing to configure on upgrade.

### Fixed

- **A shard used a whole core for as long as a client that had been sent retained messages stayed connected.** On a
  server (where the retained store holds 1,024 topics or more and grows as topics are retained), a subscription's
  retained messages were never marked as all sent unless the store was full, so the broker came back to that
  connection on every pass and never slept. Any subscription that asked for retained messages was enough, whether it
  matched one or not. It stopped when the client disconnected and started again when it reconnected. Present since
  0.1.4, when the retained store started growing as topics are retained.
- **The same, while a retained message waited for room.** A retained message larger than the queued bytes left - the
  session's (`queue-bytes`) or every session's together (`queue-bytes-total`), often held by sessions that are away - was
  tried again on every pass, and counted as a dropped message each time, for as long as the bytes stayed spent. It
  now waits without keeping the broker busy, uncounted, and goes once there is room.
- **The broker stayed busy while a delivery waited for the session store's disk write** (a kept session's QoS 1 or 2
  message), for as long as the write took, instead of waiting to be told it was done.
- **A large message to a subscriber that was behind was dropped instead of waiting.** A delivery was judged too large
  for the connection against its send buffer as it stood at that moment, not the size it may grow to - so a message
  within the limit, behind others still waiting to go, was discarded (counted as dropped; at QoS 1 or 2, lost). It
  now waits its turn. Since 0.1.4.
- **A client stopped sending after sixteen QoS 1 or 2 publishes went unacknowledged** (eight SUBSCRIBEs) on one
  connection. Each one given up on (`acknowledgementTimeoutMs`) kept its packet identifier, so the next had none to
  use, and it and everything queued behind it waited for ever on a link that was up and answering pings. When every
  identifier held belongs to something already given up on, the client now closes that connection and reconnects,
  and what was queued goes on the new one. A kept session also no longer loses a SUBSCRIBE identifier each time the
  link drops with one unanswered.
- **A client whose broker stopped reading stayed in Disconnecting for ever** - and a Sparkplug edge node waiting for
  it to finish never reconnected. It now gives up after `connectTimeoutMs`.
- **A SUBSCRIBE that went unacknowledged gave back a unit of the broker's Receive Maximum it never took**, letting one
  publish too many be in flight, which a strict broker answers by disconnecting.
- **`MqttDevice` reports of a sensor that read NaN** were published on every scan with no deadband, and the return
  from NaN to a number went unreported with one. NaN to NaN is now no change; to or from NaN always is.

## [0.1.10]

A diagnostics log: when a device will not connect, the broker says why - afterwards. `modbee-mqtt serve` keeps every
connection and how it ended, every refused login with its reason in words (wrong password, no such login, disabled,
waiting for approval, its key off or its devices at once all online, a key's secret wrong or expired, the client id
held by another login's session, the server full), every sign-up with a key and its answer (ok, pending, or refused
and why), every login and key change made over `$modbee/admin` and what it set, subscriptions and refused publishes,
failed TLS handshakes, the server starting and stopping, and its own warnings and errors (the Kafka pipe, kept
connections, the retained and session stores, TLS) - whether client events are on or not. In its own SQLite file,
`diagnostics.db` in the data folder (beside the login database; `/var/lib/modbee` in the Docker image), written by a
thread of its own from a bounded queue, so the broker never waits on it: what it cannot keep up with is dropped and
counted. Kept 7 days, at most 100 MB - near that, the oldest entries are deleted and new ones written over the space -
and at most a million entries: `diagnostics: enabled, keep-days, max-size-mb, max-rows, file` in `modbee.yaml`, the
environment, or `config.set`, which applies all but `file` at once. Read with `modbee-mqtt log` (`--client`,
`--login`, `--kind`, `--since 2h`, `--until`, `--limit`, `--follow`, `--json`) - over MQTT with an admin login
(`log.list`), or the file itself with `--data`, with the broker stopped too - and `Admin.ListLog` /
`GET /v1/log` on the Application API ([docs/diagnostics.md](docs/diagnostics.md)).

`$modbee/events/connect-refused` is also published when a CONNECT names a client id another login's session holds
(133) or carries a Will on a topic its login may not publish to (135).

A key's number is how many of its devices may be ONLINE AT ONCE, not a count of sign-ups left. `devices` (in
`key.create`, `key.set` and `key.list`, `--devices`) replaces `uses`: 1 - one board at a time, any board; 2 - two at
once, a third refused until one goes; 0 - the key is off: its devices are signed out and refused until it is raised;
none - no limit. Nothing counts down, so a replaced board signs up with the same key, and nothing has to be raised:
once the old board is offline. While a board is connected as a device, a board signing up again as it is refused - a
device no longer takes over the session of a board still online, so a copy of a key cannot knock a working board off.
A device the key let in counts on every CONNECT: with its key's number of the others online, it is refused
(0x97 Quota exceeded); with its key off, 0x87.

On the Application API, `SiteKey.devices` (absent: no limit; `0`: off) replaces `uses`, and `Admin.PutKey` on a key
that exists changes it in place - its devices at once, approval, expiry and data (`PUT /v1/keys/{name}` again); the
read-only `used` is gone.

Changes on upgrade: a key's `uses_left` is read as its devices at once (a key left with 1 lets one device be online).
`uses` / `uses_left` / `--uses` are `devices` / `--devices`; `SiteKey.uses` is `SiteKey.devices`.
A server with a data folder or a login database starts keeping `diagnostics.db` beside it, up to 100 MB;
`diagnostics: enabled: false` (or `MODBEE_DIAGNOSTICS_ENABLED=false`) turns it off.

## [0.1.9]

A key's allowance and expiry change in place. `key.set` takes `uses` (how many more devices it may register: `0` closes it,
`-1` no limit) and `approval`, beside `data`; only what is named changes, and the key, its rules and its site stay -
so a site kept to exactly the devices it has is opened for one more and closes again by itself, and a key that is
stolen while closed lets nobody in. Before, the only way to a new allowance was a new key, flashed into every device
still to come. Its expiry changes the same way - `expires` (UTC seconds, `0` never) or `days` from now: set, extended
or taken away. `modbee-mqtt key set <name> --uses 2` (or `unlimited`), `--approval manual`, `--days 30` /
`--never-expires`.

Changes on upgrade: none.

## [0.1.8]

One Sparkplug host for many groups on a shared broker, and a client that notices a link that only seems alive.

A Sparkplug host answers for a list of groups, and only those. `SparkplugHostSpec.group` (one group, or every one) is
now `groups`: the groups it answers for, none for every group. A host never acted on its group, only subscribed to
it: whatever else reached its connection - through `spBv1.0/#` an application's consumer group asked for, or a Kafka
link that carries a whole broker - was tracked, and a node of another group with no birth seen was asked to rebirth.
On a broker several hosts share, that was a command to somebody else's node, paid for on its link. Now a message of a
group the host does not answer for is not its own: never tracked, never asked to rebirth, never handed on with names
(the library's `MqttSparkplugHost::watching()`, with `watchAlso()` / `unwatch()` beside `watch()`). And a host Put
again with only its groups or limits changed keeps its session: a group added is subscribed and its nodes asked as
they speak, a group removed unsubscribed and its nodes no longer followed - no new STATE, no rebirth of the rest. So
ONE host can answer for many groups and take one more without its nodes seeing it go. Proven in `test_connections`
("a host answers only for its groups") and `test_sparkplug_host`.

Changes on upgrade: `PutHost` / `ListHosts` carry `groups` (a list) in place of `group`; on the wire the field is
the same (4), so a single group from an older client reads as a list of one. A state directory an earlier release
wrote is read with its one group.

A client that hears nothing from its broker for `MqttClientConfig::maxSilenceMs` ends the connection, however its own
bytes are moving. The keep-alive put off its silence rule while our own backlog drained, taking that for the far
end's TCP acknowledging it; a cellular modem's socket takes the bytes into its own buffer and says "sent" whether or
not anything reaches the broker, so a dead path looked alive for as long as the device kept publishing (a field unit
stayed "connected" to nobody for over an hour). `MqttClient::heardAgoMs()` says how long since anything arrived, for
a supervisor to judge the link by the broker's side.

Changes on upgrade: none; `maxSilenceMs` is 0 (off) unless set.

## [0.1.7]

Two fixes for a Sparkplug host on a Kafka link, found by the platform on 0.1.6 against a site broker.

A Kafka link no longer echoes what it reads. A connection whose link is Kafka wrote EVERY message on its broker to its
out-topic - those its in-topic had just delivered too. The guard only skipped a record going back to the very topic
it came from, and a link reads one topic and writes another (`mqtt-messages` in, `mqtt-commands` out). Joined to a
broker that copies every message it carries into Kafka - its published commands included - each record went round
without end: a Sparkplug host on such a link sent its node's commands back to the node hundreds of times a second,
and the node answered each with a birth. A link's out-mapping now carries only what a client publishes on the
link's broker, never a message read from Kafka (`skipFromKafka`). Proven in `test_kafka_link` ("NO ECHO"): with a
far broker configured as a site runs one, a command reaches the device once, a reading reaches the link once, and
neither Kafka topic grows when nothing is published.

Changes on upgrade: none to configure.

A Sparkplug host on a Kafka link says online only once it can hear. Its online STATE went out as soon as its
session on the link's broker was up, while the link was still joining its consumer group - and a link starts at the
end of its topic. A node waiting for that host answers the online STATE with its birth at once, so the birth went
by unread and the host never learned the node (it showed offline until something else made it birth again). The
online STATE now waits until the link fetches its partitions at a position (`fetch_state` active in librdkafka's
statistics, kept as `AppKafkaLinkStatus.reading`); the Will is armed as before. Proven in `test_kafka_link`: put
in the order a platform puts them (host, STATE connection, link), the host now learns the node from its one birth.

Changes on upgrade: none to configure. A host on a Kafka link comes online up to a statistics interval (5 s) later.

## [0.1.6]

A fix found by the platform on 0.1.5: a server edge node's live values that had not been proven delivered were lost
when the server was killed, or the power cut, before it noticed its link had died. They are now kept on disk and
sent after the restart, as history.

Changes on upgrade: none to configure. `outbox.db` gains a table (an older server ignores it). An edge node proves
delivery every second while values flow (an UNSUBSCRIBE of a filter it never subscribed, about 40 bytes, and its
UNSUBACK); with `MODBEE_SESSIONS_SYNC=full`, each `SetValues` waits for one disk sync.

### Fixed

- **A server edge node's live values lost when the server was killed on a link that had died unnoticed.** Values
  published into a dead link before the keep-alive noticed (up to a keep-alive and a half) were held only in memory,
  the replay window: a SIGKILL or a power cut in that time lost them, and nothing sent them after the restart. The
  window is now written to `outbox.db` as it changes - in the same file, so under the same sync setting
  (`MODBEE_SESSIONS_SYNC=full` survives a power cut) - before `SetValues` answers, and put back when the server
  starts: after the next birth it goes oldest first, `is_historical`, at the times the values were first sent. A
  server stopped on purpose (a service stop, a node replaced) waits up to 2 s for proof that what it holds arrived,
  and keeps what is not proven the same way; it used to let it go.
- **Values that had arrived sent again after a link that died.** Delivery is now proven every second while values
  flow, not every half keep-alive, so after a link dies at most the last second's values may arrive twice; and a
  value sent as history from the outbox is no longer also held by the replay window, which sent it twice
  (`MqttSparkplugNode::replayKeepsHistory(false)`; a node on a board still holds its history by default). The
  window also follows the edge node's `history_max_age`, as the outbox does.

### Added

- `MqttSparkplugNode::replayJournal()`, `replayRestore()`, `replayProveNow()`, `replayKeepsHistory()` and `deviceOf()`: the replay window
  told to a store that outlives the process, and given back from it. A replay window entry is 40 bytes (was 32;
  the docs said 24).

## [0.1.5]

Fixes found by the platform on 0.1.4: a Sparkplug command to something not born is refused instead of sent nameless,
history is no longer lost to a rebirth while it is being sent, a host's STATE no longer goes before its consumers'
subscriptions, and a revoked login's kept allowance goes with it.

Changes on upgrade: `Sparkplug.Write` answers `FAILED_PRECONDITION` (`sent: false`) for a node or device that is not
born now, where it sent the command and said `sent: true`; a Sparkplug id may be 127 bytes on the server, was 47;
`ClientTls.server_name` is now the name checked.

### Added

- **`SparkplugEdgeNodeSpec.rebirth_on_host_online`** (and `MqttSparkplugNode::rebirthOnHostOnline()`): an edge node
  serving several hosts, none of them its primary, is born again (the same session and bdSeq) when a host's STATE
  comes online after its birth - at most once a second, hosts arriving together sharing one. A host that came online
  later saw no birth and, with no data to decode, never asked for one. Off by default; the retained STATE of a host
  already online asks nothing.

### Fixed

- **`Sparkplug.Write` sent a command its edge node could not read, and said it was delivered.** A write to a device
  that had died, or to a node or device this host had no live birth of, went with the old session's alias and no
  name - or, for a device never born, by a name it did not have - and answered `sent: true`. It is now refused,
  `FAILED_PRECONDITION` and `sent: false`, naming the node, device or metric that is not born, so the caller can
  lease or rebirth it and write again. A write's group, node and device are checked as Sparkplug ids first.
- **History lost to a rebirth while it was being sent.** A rebirth - a host's request, `RebirthEdgeNode`, a
  redeclaration, a host coming online - withdraws the data still queued, as Sparkplug requires, history the server
  had already counted as sent among it; two keep-alives later that history left the disk, never sent and not counted
  in `history_lost`. In a test of 3,000 kept values and five rebirths while they went, 320 never arrived. What was
  sent and not yet confirmed now goes again after the new birth, in its order: a value may arrive twice, never not at
  all.
- **A host's STATE birth before its consumers' subscriptions.** On a managed connection, a host following one group
  subscribed that group and published its STATE birth as the session began; the `spBv1.0/#` its consumers' groups
  wanted went after, so the Eclipse Sparkplug TCK's SessionEstablishmentTest failed three assertions ("Namespace topic
  filter is missing"). The groups' filters are now subscribed first in every session, before any host or edge node
  on the connection.
- **"Not a Sparkplug id" did not say why, and the server's limit was a board's.** Group, node, device and host ids
  were refused past 47 bytes - a UUID and a prefix is a natural id, and Sparkplug sets no limit - with a message
  naming only `/`, `+` and `#`. On the server an id may now be 127 bytes (a board's build keeps 47), and every refusal
  - `PutHost`, `PutEdgeNode`, `PutDevice`, `Write`, `Rebirth` - names the id and says why: its length and the limit,
  the character it has, empty, or not UTF-8 (`mq_sparkplugIdProblem()` in the library).
- **`ClientTls.server_name` was not used.** The name checked, and sent as SNI, was always the endpoint's host, so a
  panel reaching its gateway at a site address needed the gateway's certificate to name that address. It is now
  `server_name` when set (`MqttTlsTransport::setExpectedHostname()`), the host when not.
- **`Authority.Revoke` left a kept allowance of a login a decision named.** A decision kept for a CONNECT was filed
  under the CONNECT's user name only, so revoking the login the decision gave the session - a certificate's, say -
  left it to let the next CONNECT in without asking. It is now kept under both, for `Revoke`, `Regrant` and `Forget`.

## [0.1.4]

Every value `Sparkplug.SetValues` is given goes, not only the last of each metric; and the server is several
times faster and holds publishers back instead of dropping their messages - and an idle server takes about 40 MB,
was 216.

Changes on upgrade: `SparkplugValuesReply.sent` counts only what was published; a full inter-shard ring or a
subscriber that is behind slows its publishers (TCP) rather than losing messages, and `modbee_mailbox_full_total`
counts messages that waited; `serve` builds its sessions and slots as clients arrive (`--reserve-up-front` as before).

### Changed

- **The server holds a publisher back instead of dropping its messages.** Publishers and subscribers on different
  shards dropped most of a fast stream - 40 to 90% in a fan-out benchmark, QoS 1 included, after the publisher had
  been acknowledged - because a shard took up to 4,096 forwarded messages at a time into subscriber queues of 1,000.
  Now a forwarded message waits in its ring while a subscriber it is for is behind but keeping up, a full ring stops
  the publishing shard taking PUBLISHes (acknowledgements and pings still go), and a PUBLISH a subscriber that is
  behind would have to drop is left unread until it has room: TCP slows the publisher. A subscriber that has taken
  nothing for 250 ms is a slow consumer and holds nobody back; its messages are refused at its queue limit, as before.
  `modbee_mailbox_full_total` now counts messages that waited for a ring, not ones dropped.
- **Faster delivery.** A session's queue is no longer walked for each message - to store it, find the next to send,
  give it a packet identifier, find it again for its acknowledgement and look for an owed PUBREL - and up to 256
  messages go to a connection a pass, not 32; each packet decoded resets only its own kind. In a fan-out benchmark
  (N publishers x M subscribers, 64-byte payloads) on 4 shards: QoS 0 4x4 683K -> 1.0-1.3M deliveries a second and 1x16
  720K -> 1.5-1.6M, QoS 1 4x4 367K -> 650K, with nothing dropped where 40-65% was.
- **One write per connection per pass.** Every packet the server sent - each delivery, each PUBACK - was a system
  call of its own. A connection's packets of a pass now go in one write. The same benchmark, 4 CPUs, deliveries a
  second: QoS 0 1x1 1.14M, 4x4 4.5-5.0M, 8x1 1.5-1.6M with none dropped, 1x16 4.6-4.9M; QoS 1 1x1 300K, 4x4
  1.26-1.45M.
- **The MQTT client writes once a poll** - every connection the server makes, the Sparkplug edge node and host
  included. The acknowledgements a poll answers with and the publishes it sends go in one write, where each was a
  write of its own: on TLS one record instead of one a packet (about 22 bytes each), and one TCP segment where several
  fit - a gateway sending a DDATA for each of its devices in the same second sends them together.
- **Memory grows with use.** `serve` built every session and connection slot it might ever hold at start - 1.2 kB
  each, about 150 MB for its default 100,000 - and every retained slot (10,000 a shard), and sized its session index
  and routing marks to the limit. They are now built as clients and retained topics arrive, never past the limits: an
  idle `serve` on 4 shards takes about 40 MB, was 216 MB. `--reserve-up-front` builds them all, as before.

### Fixed

- **`Sparkplug.SetValues` sent only the last of several values of one metric.** A gateway that gathers a second of
  values into one call lost every value of a tag that changed more than once in that second - on the host's live view
  and in its history - while the reply counted them all as sent. Each value now goes, in order, with its own
  timestamp, in one NDATA/DDATA where they fit (the same metric more than once, by its alias); the deadband and "the
  same value again is not sent" hold for each against the one before it; the metric's current value, which the next
  birth carries, is the last one given. One that cannot go live at that moment (the replay window first, the link's
  queue full) is kept and sent as history rather than dropped. Not born, every value was already kept.
- **`SparkplugValuesReply.sent` counts what was published**: a value held back by its deadband, or the same as the one
  before it, is no longer counted (it was "set and published, deadbands may hold some back").
- Setting a text metric to a new value could read the text it replaced after freeing it.
- A Sparkplug edge node or host removed while one of its subscriptions was unanswered could still be called after a
  reconnect: the client kept each subscription's completion to reissue it, and handed the removed one back. Forgotten
  too now.

## [0.1.3]

The client sends MQTT 5 topic aliases: on a cellular link a Sparkplug topic was most of every small message.

Defaults that change on upgrade: the server offers 64 topic aliases a connection (was 8).

### Changed

- **The MQTT client uses topic aliases** whenever the broker's CONNACK allows them (Topic Alias Maximum above 0) -
  every connection the server makes (`Connections.Put`, `modbee-mqtt connect`), its Sparkplug edge node and host
  included. The first publish to a topic on a connection carries the topic and an alias, every later one the alias
  alone: a value alone in a message on a Sparkplug topic of 62 bytes is 62 bytes smaller. When every alias the broker
  allows is in use, the one sent least recently is given the new topic. The table starts empty on every connection,
  a resumed session included; a QoS 1 or 2 publish resent after a reconnect carries its full topic; at MQTT 3.1.1
  nothing changes. Nothing to configure, and nothing changes for a broker that offers no aliases.
- **The server offers 64 topic aliases** a connection (`serve --topic-alias-maximum`, `broker: topic-alias-maximum`,
  0 to 256; the library's `MqttBrokerConfig::topicAliasMaximum`), was 8: a gateway sends a data topic for itself and
  one for each device. A host's alias table holds up to 256 (`MQTT_MAX_ALIASES`, a board's 8) and grows only as
  aliases are used, so a connection that uses none costs less memory than before.

### Fixed

- With `useOutboundTopicAliases` on, a broker delivery that had to wait for room in the transmit buffer was sent
  again by its alias alone, though the topic had never gone with it; the subscriber closed the connection with 0x94.
  An alias is now recorded only once the publish carrying it is queued.
- A Sparkplug edge node or host removed from a connection (`DeleteEdgeNode`, `DeleteHost`) while one of its
  subscriptions was still unanswered could crash the server when that connection later closed: the connection's
  client finished the subscription by calling into the removed node. A node or host now has the client forget it
  first (`MqttClient::forgetCompletions`).

## [0.1.2]

A gateway's broker closed to devices listens on nothing.

### Changed

- The server may run with **no listener** when its Application API is on: `serve --no-plain --api ...` (no
  `--tls-port`) starts with none, and `Admin.PutListeners` may turn the last one off and open one again later. A
  gateway keeps its broker closed to devices this way instead of on an unused port. Without the API, no listener is
  still refused (`serve`, and a config file with `plain: false`, no `tls` and no `api`).

## [0.1.1]

Reliability, for cellular links and Sparkplug: dropouts, outages, dead links, a broker restart and a failed DNS on the
cellular rig lose no value; the Sparkplug edge node and host pass the Eclipse Sparkplug TCK and interoperate with
independent Sparkplug implementations; the MQTT client and server were tested against other brokers and an
independent conformance suite. Builds on Windows (MSVC), macOS and
Linux without warnings. The server's Sparkplug edge node is ready for a gateway to run on: a quality with each
value, properties in its births, devices added, changed and removed without a new session, store and forward limited
by count, bytes and age and sent at a set rate with events first, and a watch of its state; its host keeps what every
birth said. Each is a feature `System.Hello` lists.

Defaults that change on upgrade: `serve` holds up to 1000 messages a client (`--queue`, was 64), states a Receive
Maximum of 1024 (`--receive-maximum`) and takes up to 1000 new connections a second (`--max-connect-rate`); a host
socket with nothing acknowledged for 300 s is closed as dead (`TCP_USER_TIMEOUT`); every Sparkplug metric carries its own
timestamp, and a Sparkplug host asks every node to rebirth when its own session comes back.

### Added

- **What a gateway needs of the server's Sparkplug edge node.** Each one is a
  Hello feature, a `modbee-mqtt` command and in [app-api.md](docs/app-api.md#sparkplug-b):
  - **A quality with each value** (`sparkplug.edge.quality`): `SetValues` takes a `Quality` property (192 Good, 0
    Bad, 500 Stale - the codes Sparkplug allows) and publishes it with the value - a change of quality alone is news,
    whatever the deadband - in every data message while it is not Good, with the value in history, in the next birth,
    and across a restart. A read that failed goes Bad and its device stays born. Any other property, `metadata`, or
    another code is `refused`; they were dropped without a word.
  - **Properties in the births** (`sparkplug.edge.properties`): `SparkplugMetricDeclaration.properties` -
    Description, Format, readOnly, keys of your own, any type, as long as they are - beside engUnit, the range and
    Quality.
  - **Devices changed in the session** (`sparkplug.edge.devices`): `Sparkplug.PutDevice` (`modbee-mqtt
    sparkplug-devices put`) adds a device or replaces its metrics with its DDEATH and a new DBIRTH - the same bdSeq,
    new aliases from the node's one counter, values carried over - and `DeleteDevice` sends its DDEATH. `PutEdgeNode`
    again with the same connection, group, node and primary host now changes a running node the same way, and a
    change to its own metrics or templates is a rebirth in the session: it was a new session, an NDEATH and every
    device born again, for any change.
  - **Store and forward's limits** (`sparkplug.edge.history-limits`): `history_max_bytes` and `history_max_age_ms`
    beside `history_max`; the oldest go, samples first, counted in `history_lost`, a line in the log when dropping
    starts, `history_bytes` and `history_dropping` in its info.
  - **History at a set rate** (`sparkplug.edge.history-rate`): `history_rate`, 1000 values a second by default (0:
    as fast as the link takes it); live values never wait behind it. **Events before samples**
    (`sparkplug.edge.history-first`): a declaration's `history_first` drains ahead of the rest.
  - **`Sparkplug.WatchEdgeNodes`** (`sparkplug.edge.watch`, `modbee-mqtt sparkplug-nodes watch`): every change of
    an edge node as it happens - born, its primary host, births, devices online, history.
- **The server's Sparkplug host keeps what the births said** (`sparkplug.host.properties`): `ListNodes` gives each
  metric every property its birth had - engUnit, ranges, Description, Format, readOnly, a node's own keys - and its
  latest `quality` (the birth's, then the last a data message gave), so an application restarted while the host
  stayed up asks no node to be born again.
- **In the library**: `MqttSparkplugNode::qualityAt()` / `qualityOf()`, `MqttSparkplugRecord::quality` (the replay
  window keeps it too), `propertiesAt()` (an encoded PropertySet in the birth, `mq_spEncodedProperties()`), and
  `removeMetrics()`, `removeDevice()`, `removeTemplates()` to declare again in the session;
  `MqttSparkplugTrackedMetric::quality` on the host. On an ESP32 (`Sparkplug_Edge_Node`): 496 bytes more flash,
  the same static RAM; on the heap a pointer more a metric and 8 bytes more a replay-window entry.

- **New connections a second, whole server** (`serve --max-connect-rate`, `broker: max-connect-rate`, default 1000;
  `Admin.PutListeners` `connect_rate`, live; `0` no limit). A reconnect storm - the broker restarted, a tower back
  after an outage, a fleet's power returning - is taken at that rate, a second's worth at once, and the rest wait in
  the kernel's backlog: a slower connect, not a refusal a client would back off from, and TLS handshakes and session
  restores at a pace the server can serve. One budget for every shard; the shards stop watching their listeners while
  it is spent, so nothing spins.
- **Cellular-grade connections, in the library.** Every address of a host name is raced (RFC 8305: families
  interleaved, 250 ms head start), so a broken IPv6 route or a dead A record costs 250 ms, not the connect timeout.
  **The last good DNS answer** for each name is used when a fresh lookup fails or takes over 1.8 s (RFC 8767) - for
  at most 24 hours (`setStaleAddressLimit()`), a fresh answer always wins and replaces it at once, and a remembered
  address that is refused is forgotten - so a carrier DNS outage does not stop a reconnect, and a server that moves
  is followed. Host sockets get `SO_KEEPALIVE` and `TCP_USER_TIMEOUT` (300 s, `setDeadLinkTimeout()`; 120 s ended live connections on a lossy link).
  `MqttClientConfig::firstConnectSpreadMs` spreads a fleet's first connect after a power cut (default off).
  `MqttDevice::connecting()` / `connectInBackground()`, `MqttConnectTask::settle()`, `MqttTransport::connectWithin()`.
- **Sparkplug B, production-sized.** The host's node and metric tables are hash-indexed on a host (one lookup a
  metric at any plant size - 84.7 s to 0.9 s in the test), with limits (`nodeLimit()`, `metricLimit()`) and counted
  refusals; its decode buffer is sized to each message (`mq_sparkplugMeasure()`) and given back. A sequence window
  tells a late or duplicate message from a gap. Rebirth requests are held to one a node a `rebirthHoldoff()` - on
  the host (5 s) and the node (2 s: a burst of 50 NCMDs made 54 births, now 2). The node's opt-in **replay
  window** (`replayWindow()`) sends again, as `is_historical` after the next birth, values written into a link that
  died without either end noticing (an UNSUBSCRIBE probe proves what was delivered): a 7-hour flaky-link soak lost
  6,772 values before, none now. `MqttSparkplugHistory::save()` / `restore()` keep the ring across a restart.
  `commandLimit()`, `mq_spArrayNext()`, linear-time DataSet reading. Each managed connection has
  `connect_timeout_seconds` (30) and `ack_timeout_seconds` (twice the keep-alive, at least 120) for slow links.

- **Kafka as a connection's link** (`ConnectionSpec.kafka`: `cluster`, `kafka_topic`, `kafka_topics` or
  `kafka_topic_pattern`, `key`, `consumer_group`, `state_connection`): a managed connection with Kafka in the middle
  instead of another broker. Its client talks to a broker of its own inside the server - loopback, a login made for
  it at random - bridged to its Kafka topics by a pipe of its own, so Consume, Publish, store and forward,
  request/response and a Sparkplug host or edge node work on it unchanged, and its topics are not this server's. A
  publish is acknowledged once Kafka has the record, and while Kafka is away nothing is given up: records wait, in
  order (tested: Kafka stopped mid-stream, every message in Kafka once, in order). `BACKING_OFF` "Kafka cannot be
  reached" in `Get` and `Watch` meanwhile; `ConnectionInfo.kafka` says records in and out, refusals, the lag and the
  publishes waiting. One Kafka topic both ways works as one bus: a link never reads back a record it wrote (the
  `mqtt-link` header - Kafka has no No Local). A **Sparkplug host** on it keeps its STATE on the MQTT connection
  `state_connection` names, that connection's Will the offline STATE, since Kafka has no Will; `spBv1.0/STATE/#` is
  then not written to Kafka. A cluster a connection uses cannot be deleted, and a change to it is taken live. About
  4 MB of memory per link, idle. Hello says `connections.kafka`; a build without Kafka answers `FAILED_PRECONDITION`.
- **The envelope, as a contract** (docs/kafka.md): one MQTT message is one Kafka record - the payload untouched, the
  topic, QoS, retain and every MQTT 5 property in `mqtt-*` headers - now with **`mqtt-envelope: 1`** on every
  `headers: all` record, and read by one piece of code everywhere. A record in a version this cannot read is refused
  and counted (`invalid`); one without the header is read as version 1.
- **`modbee-mqtt pub|sub|req --kafka <bootstrap> --kafka-topic T`**: records written and read in the envelope, for
  testing the far side of a link - `sub` prints them as the MQTT messages they carry (`--json`, `--sparkplug`), with
  no consumer group unless `--kafka-group`; `req` reads the reply topic before it writes the request. TLS and SASL
  (`--kafka-tls`, `--kafka-ca`, `--kafka-cert`, `--kafka-sasl scram-sha512`, `--kafka-password-file`, ...) and any
  librdkafka setting (`--kafka-set`).
- **Consumer lag** of each kafka-to-mqtt mapping in `Kafka.Status` (`lag`), from librdkafka's statistics.

- **`Admin.Backup`** (`modbee-mqtt logins backup`, `POST /v1/backups`): a copy of the login database made in its
  backups folder, as `modbee-mqtt backup` does over MQTT, and named; with `contents`, its bytes too. Hello says
  `admin.backup`.
- **Client events turned on and off live** (`Admin.GetEvents` / `PutEvents`, `modbee-mqtt events get|set`,
  `GET`/`PUT /v1/events`): published on `$modbee/events/...` and to Consume streams only while on. Not kept, as
  `PutListeners` is not; `--events` and `events.enabled` still set it at start. Hello says `events.live`.
- **Kafka through the Application API and the CLI, live** (`Kafka.PutCluster` ... `DeleteMapping`, `Kafka.Status`;
  `modbee-mqtt kafka-clusters|kafka-mappings put|get|list|delete`, `modbee-mqtt kafka status`; REST
  `/v1/kafka-clusters`, `/v1/kafka-mappings`, `/v1/kafka-status`): clusters and mappings with the fields of the file's
  `kafka:` section, checked by the same loader, applied all or nothing while the server runs. Only what a change
  touches restarts - a producer when its cluster or a topic's acks or partitioning change, a consumer when its
  cluster, topics or group do - and a replaced producer is let go only once Kafka has answered every record it held,
  so a PUBACK already waiting on Kafka is still sent. Kept in the state directory (`kafka.json`), which wins over the
  file once the API has changed anything; passwords never come back out. The pipe is now there in
  every build with librdkafka, mappings or not.
- **Sparkplug B arrays, structs and tables in the library** - every metric datatype, on a board too. The thirteen
  array types (`mq_spPackArray` from a program's own C array, `mq_spArrayCount` / `mq_spArrayAt` to read one),
  Templates - a PLC `STRUCT` or UDT: `MqttSparkplugTemplate`, `mq_sparkplugEncodeTemplate` / `DecodeTemplate`, and on
  the edge node `declareTemplate()`, its definition published in every NBIRTH and each value of a Template metric
  checked to be an instance of a declared one (`TemplateReference` otherwise) - DataSets (`mq_sparkplugEncodeDataSet`,
  `MqttSparkplugDataSetReader`), and a property whose value is a PropertySet or a PropertySetList. A value is carried
  as its own wire bytes, so a program that uses none of them links none of it: the ESP32 Sparkplug example grew by
  1.4 kB of flash and 16 bytes of RAM. They were refused by name until now - a choice made in the library's first
  commit, not a limit of the boards. Checked byte for byte against an independent Sparkplug codec both ways, and by the Sparkplug TCK
  (its template statements included). A PropertySet is now written keys first, then values, as generated encoders
  write it - the same message, now byte-identical with theirs.
- **The server's edge node takes them too**: `SparkplugEdgeNodeSpec.templates` (definitions, kept with the node),
  arrays, DataSets and Template instances in `SetValues`, and `SparkplugValuesReply.refused` ("name: why") for a value
  its metric cannot take. `ListNodes` reports the last value of every metric - text, bytes, arrays, DataSets and
  Templates as well as numbers and bools. Hello says `sparkplug.structures`.
- **`sub --sparkplug`**: Sparkplug B messages printed decoded, as JSON lines - the same codec the Application API
  uses.
- **A Sparkplug B Edge Node in the server** (`Sparkplug.PutEdgeNode` ... `DeleteEdgeNode`, `SetValues`,
  `SetDeviceState`, `RebirthEdgeNode`; `modbee-mqtt sparkplug-nodes ...`): the library's TCK-tested node on one of the
  server's connections - births from what it declares, data as values are set, a primary host waited for - and
  Sparkplug's store and forward: values set while it is not born kept on disk and sent `is_historical`, in order,
  once it is. A host's writes reach the application on the connection, names filled in.
- **Sparkplug Aware** (Sparkplug B 3.0 section 10; `serve --sparkplug-aware`, `sparkplug: aware`, `Sparkplug.PutAware`
  live): every NBIRTH and DBIRTH kept retained on `$sparkplug/certificates/...`, cleared by its death; every login may
  read them, none may write them.
- **A Sparkplug B Host Application in the server** (`Sparkplug.PutHost` ... `DeleteHost`, `ListNodes`, `Rebirth`,
  `Write`; `modbee-mqtt sparkplug-hosts ...`, `sparkplug nodes|rebirth|write`): the library's TCK-tested host on one
  of the server's connections, its STATE that connection's Will. It follows every node's session and asks for
  rebirths with limits (a gap past the reorder window, data with no birth, an unknown alias, a payload that does
  not decode, every node when its own session begins); data delivered on the connection carries the names and
  datatypes the births gave its aliases, and says `stale` (a death of a replaced session) and `gap`. Writes go by
  alias at the birth's datatype, any datatype. Kept across restarts.
- **A connection to this server itself** (`ConnectionSpec.this_server`): over loopback, with a login the server makes
  at each start - what a Sparkplug host or edge node on the server's own devices runs on.
- **Sparkplug B through the Application API, every part of it**: `ConsumeOpen.sparkplug` delivers `spBv1.0/...`
  messages decoded (`Delivery.sparkplug`) - every datatype, arrays, datasets, templates, property sets and their
  lists, metadata, compressed payloads (DEFLATE, GZIP) - `PublishRequest.sparkplug` publishes a typed payload, and
  `Sparkplug.Decode` / `Encode` convert one on their own (`modbee-mqtt sparkplug decode|encode`). The server's codec
  is its own (proto/modbee/sparkplug/v1/wire.proto), typed through; the library's, for boards, carries the same
  datatypes as their wire bytes (above).
- **Store and forward on a managed connection** (`ConnectionSpec.store_and_forward`): every publish on it is kept on
  disk until the other broker acknowledges it - a connection that is down, a restart or a crash loses none, and
  they are sent in order, at QoS 1 or more. `PUBLISH_STORED` while it is down; bounded in messages and bytes, full
  it refuses (0x97) or drops the oldest; expired messages are not sent. `ConnectionInfo` says what it holds.
- **A managed connection's CONNECT, all of MQTT 5's**: the Will's properties (they were accepted and not sent) and
  delay, `receive_maximum`, `topic_alias_maximum`, `maximum_packet_size`; a connection kept across a restart now
  keeps its Will's properties too.
- **`pub`, `sub` and `req` take a Will** (`--will-topic`, `--will-message`, `--will-qos`, `--will-retain`,
  `--will-delay`) **and MQTT 5's connect limits** (`--receive-maximum`, `--topic-alias-maximum`,
  `--maximum-packet-size`).
- **The Application API from the command line, one command for each call**: `modbee-mqtt hello`, `authority
  revoke|regrant|forget`, `messages publish|consume`, `groups list|delete`, `connections
  put|get|list|delete|watch|reconnect`, `logins ...`, `keys ...`, `sessions list|kick`, `retained list|delete`,
  `listeners get|set`, `tls set`, `stats`, `settings get|check|set|apply|reset`. A command's flags are its call's
  request fields, read from the contract compiled into the program (`--client-id-prefix`, `--message.topic`,
  `--set k=v`, `@file`, `--json`), its output is the call's answer as JSON, its errors the call's status. `--api`,
  `--token-file` (or `MODBEE_API`, `MODBEE_API_TOKEN_FILE`). One table in docs/cli.md maps each command to its call
  and REST route, and `cli_api_tests` fails when the commands, the contract and that table disagree.
- **`serve --set path=value`**: any setting by its place in modbee.yaml, as a flag - over the environment, checked
  as the file is - so no setting needs the file.
- **`POST /v1/connections/{id}:reconnect`**, the REST route for `Connections.Reconnect`.
- **`serve` takes everything an application needs at start as flags**, so it needs no file: `--api unix:<path>` /
  `tcp://host:port` (repeatable), `--api-token-file`, `--authority`, `--authority-timeout-ms`, `--events`,
  `--queue-bytes`, `--queue-bytes-total`.
- **Queue caps change live** (`Admin.PutListeners`, `PUT /v1/listeners`): `queue` (messages per session),
  `queue_bytes` (per session) and `queue_bytes_total` (the whole server), beside max connections and max packet, all
  or nothing; `Listeners` says them. A queue already over a lowered cap keeps what it holds and refuses new
  messages, counted as dropped, until it drains below it; raised, a queue grows at once.
- **`Stats` says what is queued now**: `queued_messages` and `queued_bytes`, every session together.
- **The stored settings over the Application API**: `Admin.GetSettings`, `CheckSettings`, `SetSettings`,
  `ApplySettings`, `ResetSettings` (`GET`/`PATCH`/`PUT /v1/settings`, `POST /v1/settings:check`, `:reset`) - what
  `modbee-mqtt config` does over MQTT, wherever a login database keeps them.
- **Per-session counters** (Application API, `Admin.ListSessions`): `messages_in`, `messages_out`, `bytes_in`,
  `bytes_out`, `last_activity_ms` and `connects` for each session, the connection that is up included - so an
  application can say whether a device is talking. They carry over when the same client starts clean while its
  session is held; 48 bytes a session. `ListSessions` now filters by client id and login on each shard before it
  gathers, rather than describing every session on every call.
- **A failed TLS handshake is a client event** (platform builds): `$modbee/events/handshake-failed`, and
  `CLIENT_EVENT_HANDSHAKE_FAILED` over the Application API, with the address and the TLS engine's own words
  (`ClientEvent.detail`) - a client certificate missing or untrusted, a protocol neither end shares, HTTP on the TLS
  port - so an application can see a device that never got as far as CONNECT. A port check that sends nothing is
  not one.
- **Listeners and limits changed live** (Application API, `Admin.PutListeners`, `PUT /v1/listeners`): the plain and
  TLS ports, either listener on or off (TLS turned on with its certificate), max connections and max packet - all or
  nothing, without a restart. A listener that moves keeps its connections; one turned off closes them (`0x98`).
  Max connections goes as far as the room kept for sessions at start (`--max-sessions`; `Listeners.
  max_connections_ceiling`), which costs no memory until used; lowered, it closes nobody. A connection already up
  keeps its packet size. `GetListeners` now also says the limits and the plain listener's address.
- **Subscription options on a managed connection** (Application API): `ConsumeOpen.subscriptions` sets each
  filter's QoS (0 to 2; a filter in `filters` alone stays QoS 1) and MQTT 5's no-local, retain-as-published and
  retain handling, for how the connection subscribes on the other broker. Groups asking for one filter share one
  subscription (the higher QoS); opening a group again with other options re-subscribes with them; a named group
  keeps them across a restart; `GroupInfo.subscriptions` lists them. Additive: an application that sends none sees
  no change.
- **Refusals are client events** (platform builds): `$modbee/events/publish-refused`, `subscribe-refused` and
  `connect-refused` (the server full, or a login at its session limit), and over the Application API as
  `CLIENT_EVENT_PUBLISH_REFUSED` / `_SUBSCRIBE_REFUSED` / `_CONNECT_REFUSED` with the topic or filter and the reason
  code — so an application can say why a device is not getting through. A board build compiles none of it.

### Changed

- **The server's edge node refuses a declaration it would have dropped**: a device id that is not a Sparkplug id or
  is given twice, and a metric declared twice, are `INVALID_ARGUMENT`. Every NCMD and DCMD reaches the application,
  to a metric declared `writable` or not, as before - now said in app-api.md: check `writable` before acting.

### Fixed

- **A kept value of a metric declared again as another datatype stopped the edge node's history for good**: it
  could never be sent and stayed at the head. It is dropped and counted in `history_lost`, as one of a metric
  removed now is (that one was dropped without being counted).

- **The release rebuilt gRPC from source (40 minutes a Linux build) after a few pushes**: CI saved a new 2 GB copy
  of its Windows packages on every run, and GitHub, which keeps 10 GB a repository, dropped the release's Linux
  packages to make room. Each set of packages is now saved once, named by what is in it.

- **The tree builds again on Windows, macOS, and Linux without the Application API**: a variable named `small` (a
  macro in the Windows headers) broke MSVC, an unused field broke clang's `-Werror`, and two names used only by the
  Application API were unused warnings - errors under `-Werror` - in a build without gRPC. On Windows, `req` and the
  Kafka options included `unistd.h`, and `cmd_api.cpp` called protobuf `pb`, a name protobuf itself now declares. With
  protobuf 6 (what vcpkg builds, for the Windows build and the Linux release) `modbee-mqtt api` did not compile: a
  descriptor's name is a `string_view` there, not a `std::string`.

- **A client that pipelined QoS 1 publishes was disconnected (0x93) by `serve`**: some clients do not keep to the
  server's Receive Maximum, and on a server of several shards an acknowledgement waits for the others, so
  a burst of 300 was really in flight against the library's 32. `serve` states 1024 now (`--receive-maximum`,
  `broker: receive-maximum`), still enforced.
- **A message larger than `--queue-bytes` (1 MiB) reached nobody**, idle subscribers included, once `--max-packet` was
  raised past it - a 60,000-row Sparkplug DataSet birth was lost this way. A session holding nothing now takes one
  message whatever its size (still bounded by the max packet and the whole server's `--queue-bytes-total`).
- **One node with a non-UTF-8 metric name broke `Sparkplug.ListNodes` for every node.** Sparkplug strings are proto2
  strings, never checked; the API's are proto3 and must be UTF-8, so the reply could not be sent ("No message
  returned") for as long as that node was known. Names, devices and text values in it now have invalid sequences
  replaced with U+FFFD, as `Consume` and `Sparkplug.Decode` already did.
- **The server's edge node stayed on a server its primary host had left.** On a connection with several servers, a
  valid offline STATE ended the node's session and the connection reconnected to the same server, where the host was
  still offline; the Eclipse Sparkplug TCK (MultipleBrokerTest) failed it. The node now reports the walk
  (`MqttSparkplugNode::serverWalks()`), the connection moves to the next server, and it does not probe back to the
  first while an edge node on it follows a primary host.
- **A connection took packets of at most 64 KiB, so the server's Sparkplug host never received a large birth.** A
  1500-metric NBIRTH (123 kB) was dropped by the other broker for this connection, and the host asked for it again for
  ever. Connections now take up to 16 MiB (`maximum_packet_size` lowers it), with buffers that start at 64 KiB and
  grow only while a large packet needs them.
- **Sparkplug node: a birth larger than the server takes no longer counts as a birth.** At MQTT 5.0 the server states
  its Maximum Packet Size; a larger NBIRTH was queued, dropped by the client, and the node counted itself born and sent
  data no host could name while every host asked for the birth again. It is refused now: the node stays unborn,
  `lastPayloadError()` says `Overflow`, `tooLargeForServer()` counts it. `modbee-mqtt serve` takes 64 kB unless
  `--max-packet` says more; a thousand-metric birth is about 67 kB.
- **Sparkplug host: a birth over 4 kB never arrived.** `MqttSparkplugHost` kept the client's 4 kB receive buffer, so an
  NBIRTH of more than about seventy metrics failed the connection (or, at 5.0, was never sent), the host asked for it
  again for ever and could name none of the node's data. It now takes up to `MQ_SP_HOST_PACKET` (4 MB on a host,
  16 kB on a board; `host.maximumPacket()`), says so as its Maximum Packet Size, and holds the memory only while a
  large message needs it (`MqttClientConfig::initialBufferSize`, new: buffers that start small and grow).
- **On a board, a message over 64 kB went out cut to its last 16 bits of length.** The board build's byte area and its
  views (`MqttByteArea`, `MqttAreaBytes`, `MQTT_LEAN`) kept a length in 16 bits: an NBIRTH of a thousand metrics
  (67,093 bytes) was published as its first 1,557 bytes, which no host could decode, and every rebirth repeated it.
  Lengths are 32-bit now (4 bytes more per queue entry).
- **A Sparkplug edge node or host put on a connection that reconnects only when asked never birthed, and said
  nothing**: putting its Will on the connection ends the session, and that connection waited to be asked. Refused
  now, saying why - and such a connection is not changed to reconnect only when asked while one runs on it.
- **Sparkplug host: after a broker restart, nodes stayed "online" after they died.** Nodes that reconnected before
  the host did birthed unseen; their data read as duplicates and their NDEATH, with a bdSeq the host never saw born, was
  not believed - 157 of 500 nodes in a load test. A primary `MqttSparkplugHost` whose session returns now forgets each
  node's sequence, no longer takes it to be online until it births, and asks it to birth again - on its next message if
  the request could not be queued at once - as the server's host already did.
- **Application API: `Sparkplug.Write` to a metric the birth gave no alias went by alias 0.** A birth may alias some
  metrics and not others (the Eclipse TCK's edge node does); the server took "any alias" to mean "all", so the NCMD
  carried alias 0 and no name. The host now keeps, per metric, whether it had an alias, and such a write goes by name.
- **Application API: `Sparkplug.ListNodes` says what died.** Each node's `offline_at` and `devices_online`, and each
  metric's `stale` and `stale_at` - what the server's host now keeps (above). The Eclipse Sparkplug TCK's Host profile
  passes through the API with them: 128 assertions, none failed.
- **Sparkplug host: birth metrics without an alias were ignored.** Aliases are optional, and some edge nodes never
  send them; the host tracked only aliased metrics, so such a node's
  values could not be read and `Sparkplug.Write` refused a write to one ("DATATYPE_UNKNOWN is not a scalar") - the TCK's
  own edge node births `TCK_metric/Int32` without one. They are tracked by name now.
- **Sparkplug host: a death marks the device or node offline and its metrics stale.** The Eclipse Sparkplug TCK
  (Host profile, EdgeSessionTerminationTest) failed five statements: after a DDEATH the device MUST be offline and
  its metrics STALE at the DDEATH's timestamp, after an NDEATH the node, its devices and every metric at the host's
  UTC time. `MqttSparkplugTrackedMetric::stale` / `staleAt`, `MqttSparkplugTrackedNode::offlineAt` and
  `deviceOnline()`; only a birth makes a metric current again.
- **Sparkplug: at MQTT 5.0 an intentional disconnect publishes its NDEATH first.** It sent only DISCONNECT with the
  Will reason code and left the NDEATH to the broker; the Eclipse Sparkplug TCK (SessionTerminationTest) failed it on
  [tck-id-operational-behavior-edge-node-intentional-disconnect-ndeath] - an NDEATH MUST be published before the
  connection ends, at either version. The DISCONNECT still carries 0x04, so the broker publishes the Will as well.
- **Sparkplug: UInt32 is written in `long_value`.** It went in `int_value`, which the specification's table ("uint32")
  allows a reading of, but the Eclipse Sparkplug TCK fails (its value check takes UInt32 from `long_value` only), and
  other Sparkplug implementations write it there - some read it from nowhere else, so our UInt32 metrics arrived as
  null. Metrics, properties, template parameters and DataSet cells;
  every decoder here still reads either field.
- **Sparkplug: a DataSet with a UInt32 column was refused whole.** Other Sparkplug implementations write a UInt32
  cell in `long_value`; the DataSet reader took `int_value` alone. It takes either now.
- **Sparkplug: every metric carries a timestamp.** The node put a timestamp on the payload only; the Eclipse Sparkplug
  TCK failed it on [tck-id-payloads-name-birth-data-requirement] (the timestamp MUST be on every metric of NBIRTH,
  DBIRTH, NDATA and DDATA). Each metric now carries the message's time - about 7 bytes a metric on the wire.
- **Sparkplug: `Node Control/Rebirth` is born without an alias.** The Eclipse Sparkplug TCK failed the node on
  [tck-id-operational-behavior-data-commands-rebirth-name-aliases]: an NBIRTH MUST NOT give it one, so a host that never
  saw the birth can still ask for a rebirth by name. A request by the old alias (0xFFFFFFFE) is still honoured.
- **`modbee-mqtt sub` could not show a message over 4 KiB** - a Sparkplug birth, often. Its client kept the library's
  4 KiB receive buffer, so at 3.1.1 such a message ended the command ("packet too large") and at 5.0 the broker
  discarded it unseen; `--maximum-packet-size` was stated to the broker without sizing the buffer. `pub`, `sub` and
  `req` now take messages up to 1 MiB, or what `--maximum-packet-size` says.
- **The client lost QoS 2 messages under load, silently.** With more inbound QoS 2 messages awaiting their PUBREL
  than its table holds (`MQTT_SESSION_MAX_INBOUND_QOS2`, 16) - which a broker may send, the client allowing 65,535 in
  flight - each new one was taken for a duplicate: acknowledged with a PUBREC and never delivered. 200 publishers at
  50 msg/s QoS 2 into one subscriber lost 8%. Every one is delivered now;
  only a known identifier is a duplicate. And at 5.0 the client states the table's size as its Receive Maximum
  (255 on a host, 16 on a board; a smaller `receiveMaximum` is kept), so a broker never has more in flight than it can
  tell apart and each stays exactly once.
- **A client with a small receive buffer could be shut out by one large message.** At MQTT 5 the client left Maximum
  Packet Size out of CONNECT unless told one, while its receive buffer (4 KiB by default) is a hard limit: a larger
  PUBLISH ended the connection with `0x95`, and a retained message, or one queued in its session, came again on
  every connect - a device that never stayed up. The client now states its receive buffer as its Maximum Packet
  Size (or `MqttConnectionConfig::maximumPacketSize` if smaller), and the broker discards what is too big for it.
- **A connection displaced by a takeover never had its Will published.** A second CONNECT with the same Client
  Identifier closed the first and discarded its Will, so a device whose dead link the broker only noticed when it came
  back never reported going away. [V5:3.1.4] says the Will is published as for any other close: now it is, unless the
  new connection resumes the session inside the Will Delay - found by the interop rig's `will-takeover-matrix`
  (`docker/testing/interop-mqtt/`).
- **A server edge node's birth carried old values after an outage, and nulls after a restart.** A value set while it
  was not born went only into its history, which a host files and never shows, so the NBIRTH said the value from
  before the outage (265 s stale in the cellular rig) and the host kept showing it. It is now the metric's current
  value as well, and a value set while the node is born but still sending history goes live at once. The bdSeq and
  every current value are kept in the state directory (`sparkplug-node-<hash>.json`), so a server killed and started
  again births with what the application last set - and **its bdSeq moves on from the last session's**: it began at
  zero in every process, so two sessions in a row had the same number and a late Will could kill the new one. The
  library has `MqttSparkplugNode::resumeBirthDeathSequence()` for a board to do the same from RETAIN memory. The
  server's edge node now has a replay window of 4096 values.
- **A burst to one subscriber past 64 messages was dropped.** `modbee-mqtt serve` held 64 messages per session, so a
  subscriber taking in a whole site - a Sparkplug host on `spBv1.0/#` - lost what arrived in a burst: 2,662 of 4,614
  values in one link flap in the cellular rig, 0.28% in the 10K benchmark. The default is now 1000, and on a host a session's queue grows in blocks of sixteen as a backlog needs them, never moving
  what is queued - so a device that hardly ever receives holds one block (4.5 kB) where it held 64 slots (18 kB).
- **A long transfer over a slow link is no longer ended by the keep-alive and retried for ever**: bytes moving
  either way are signs of life, no PINGREQ waits behind a backlog, and "sent" - for the keep-alive and for the
  acknowledgement deadline - means its last byte has left. A Server Keep Alive of 0 no longer turns off dead-link
  detection, and a long one no longer outlasts NAT timeouts: the client pings at the shorter of the two.
- **A resumed session sent each in-flight QoS 1/2 publish twice** - as the DUP replay and again as a new message.
  Once now.
- **Day 50**: a connection up 49.7 days counted as unstable when it dropped; `MqttDevice::isFresh()` and
  `MqttPoller` called a value silent for 49.7 days fresh; a Sparkplug node's timestamps jumped back 49.7 days.
- **ESP32: a reconnect no longer stalls `loop()`**: `MqttDevice` and the Sparkplug classes open an adopted channel
  on a task of their own (inline if there is no memory for one), bounded by the connect timeout where the channel
  allows (TinyGSM's own default is 75 s); and a channel write is at most 1 KB a call, never into a full socket, at
  most 20 ms a poll - `WiFiClient::write` waited up to 10 s on a dead link. Node and host never retarget the
  transport while a connect is reading the host name. The cellular example no longer sends AT commands while a
  connect is dialling.
- **A host TLS connection that moved to a second address ran its handshake over the socket it had just closed.**
- **Sparkplug host**: repeated DBIRTHs grew its tables for ever (a DBIRTH now replaces its device's metrics); a
  birth with more than four properties on a metric lost the node (the extra properties are counted now); a STATE
  timestamp that overflowed read as 0; a primary host never asked a node it had no birth for; a late or duplicate
  message counted as a gap. Node: command values grew without limit (`TooLarge` past `commandLimit()`), a reused
  property slot kept old data, alias lookup was linear.

- **A Kafka mapping changed while records were being read could crash the server** (use after free): a record
  published into the broker reached the pipe's own offer() on the same thread, which took the new plan there and
  freed the mapping and consumer the record came from. A change is now taken between passes. Tested: 579 changes
  while 50,000 records were read, under AddressSanitizer.
- **A Kafka record that is not an MQTT message is refused and counted** (`invalid`): a topic or a string property
  that is not UTF-8, or longer than MQTT allows, was handed to every subscriber, whose client dropped the connection
  as malformed - and got it again on the next session.
- **Store and forward lost what was on its way at every stop**: up to 64 messages sent and not yet acknowledged were
  deleted when the server stopped or a connection was changed. They are kept. A message the other broker refuses
  with `0x97` quota exceeded is kept and sent again after a pause; one that can never be sent on the connection (a
  retained message to a broker without retain, a QoS it does not offer) is given up and answered, instead of holding
  up everything behind it; a stored row that cannot be read any more is dropped and logged.
- **A managed connection's reconnects**: a broker that accepted and dropped it was asked again every 200 ms, and a
  site's gateways backed off in step. Now as the library's client: full jitter, 1 s doubling to 60 s, started afresh
  only after 30 s up; `0x97` and `0x9F` wait at least a minute. Only a refused login (`0x86`, `0x87`, `0x8A`, `0x8C`)
  is `REFUSED` - and tried again every five minutes, never given up on; `0x9F` connection rate exceeded, `0x97`,
  `0x80` and the rest used to leave a connection `REFUSED` until a person stepped in. Going back to the first server
  after it failed to last checks it half as often each time.
- **A managed connection says the largest packet it takes** (its 64 KiB buffer, 1 MiB over Kafka): the other broker
  could send more than the buffer held, and the connection failed on the same message every session.
- **A connection's id is a name**: letters, digits and `. _ - : @`. An id with `../` wrote its TLS material outside
  the state directory. Its files are removed with it.
- **Kafka clusters over the API**: `plugin.library.paths` and `ssl.engine.location` (which load a library into the
  server) are refused - the file may still set them - and a secret setting (a password, a key, JAAS) is never
  given back.
- **A Sparkplug payload can no longer decode into gigabytes**: 8 KiB of DEFLATE inflated to an eight-million-string
  array. Every decode has a budget of elements, Templates and PropertySets nest at most 16 deep, and invalid UTF-8
  in names and strings becomes U+FFFD (proto3 strings must be UTF-8, or a client's stream breaks).
- **The library's edge node spent a sequence number on an NDATA, DDATA or DDEATH its client refused** (queue full,
  on a slow link): the host saw a gap and asked for a rebirth - a large NBIRTH on the link that was already full.
  Not sent, not spent, as the DBIRTH already was. And **bdSeq moves on with every CONNECT**
  [tck-id-topics-nbirth-bdseq-increment], also after a session that never birthed (waiting for its primary host).
  The Sparkplug TCK edge profile passes, 6 of 6. 84 bytes.
- **The server's edge node deleted its history once it was queued**: sent QoS 0, it was lost if the link dropped
  then. It stays on disk until the node has stayed born for two keep-alives, and goes again after the next birth
  otherwise.
- **Connections.Watch**: a stream that ended while a change was being announced could be called after it was
  freed. The API token is compared in constant time; `sub -v` prints a topic's control characters as `?`.
- **A Kafka link's broker kept room for 100,000 retained messages** (26 MB each, idle): 1,000 now, about 4 MB a link.
  A link stopped is let go on a thread of its own, so the others' keep-alives do not wait for its Kafka. Two links
  cannot share one state connection (each would take its STATE in turn, for ever). A Kafka pipe that failed half way
  through starting left its librdkafka clients writing to a closed descriptor.

- **A Sparkplug host or edge node sharing a connection could be used after it was freed.** Standing down (a server's
  `DeleteHost`, `DeleteEdgeNode`, or a host put again) it published its offline STATE or NDEATH with a completion
  callback pointing at itself, and was then destroyed; the acknowledgement arriving later called into freed memory.
  It shows once the acknowledgement takes longer - over a Kafka link, it waits for Kafka. Nothing waits on it there,
  so it now goes without one. 59 bytes in the library.
- **The Docker image ran the server for the Application API's commands**: `docker run <image> connections list` (and
  `messages`, `kafka-clusters`, ...) started a broker instead, the entrypoint knowing only the older commands. Any
  first word that is not an option is now a command.

- **A Sparkplug host could read another message's text**: `MqttSparkplugHost` kept a String, Text or Bytes value as a
  pointer into its receive buffer, which the next message reuses, so `read()` could return the wrong bytes. It keeps
  its own copy now (`MqttSparkplugTrackedMetric::owned`).
- **A board's Sparkplug text was cut to 126 characters**: a node's copies of a metric's last-published and written
  values were fixed 127-character fields; they are as long as the value now, and only a text metric has them.
- **The server's edge node**: a String it was given kept pointing into the request after the call returned, so a
  rebirth could read freed memory - it keeps its own copy now; and `SetValues` with an unchanged value while born
  kept it as history and later sent it again, `is_historical`.
- A named group kept on disk lost a handshake-failed event's `detail` across a restart.
- **Client events say where a client came from**: `connected` and `connect-refused` carry `address`, and so does
  `ClientEvent.address` over the Application API, which the contract promised for CONNECTED and was always empty.
- **Managed connections say why they cannot connect**: `ConnectionInfo.last_error` reads "cannot connect to plant.local:
  connection refused" (timed out, no route to host, a name that does not resolve, a TLS handshake that failed) — the
  transport's own words, from the socket's error — instead of "could not connect".
- **Application API:** `Messages.Publish` with `CONFIRM_ACCEPTED` now says how many subscribers it matched
  (`matched`) and answers `PUBLISH_NO_SUBSCRIBERS` when none did, as the contract promised; before, it always answered
  `PUBLISH_ACCEPTED` with `matched` 0. The publish is followed across the shards until each has routed it — no
  acknowledgement is awaited.

## [0.1.0]

The first release: the library for boards and hosts, and `modbee-mqtt`, the server
built from it, as downloads for Linux and Windows and as a Docker image.

### The library

- MQTT 5.0 and 3.1.1 in C++14, with nothing that waits on the network: a
  client, a broker and a bridge, the same source on a board and a host.
- `MqttDevice`, typed values, Sparkplug B (an edge node and a host
  application, tested with the Eclipse Sparkplug TCK).
- Boards: ESP32, ESP8266, mbed (Portenta, Opta, Nano 33), RP2040, STM32 - over
  Wi-Fi, Ethernet or cellular, with TLS on each.

### The server

- `modbee-mqtt serve`: one broker per CPU core behind one port, configured with
  one `modbee.yaml`; sessions and retained messages that survive a restart;
  device logins and provisioning.
- The Kafka pipe: MQTT to Kafka and back, messages passed through untouched,
  a PUBACK only once Kafka has the message.
- The Application API, gRPC with a REST admin surface: consumer groups that
  share a device's messages, publishing to devices, connections, sessions,
  retained messages and logins - on a Unix socket, or TCP with a token.
- Linux (x86-64, ARM64) and Windows (x86-64), as a service on both.

### Ready to run

- `.deb` and `.rpm` packages, x86-64 and ARM64.
- Set up with the `modbee-mqtt` command alone, the same on Linux and Windows:
  `modbee-mqtt service install` runs it as a service (systemd, or a Windows
  service) keeping everything in one folder, and `modbee-mqtt admin` sets the
  admin login. No configuration file.
- `modbee-mqtt` for Linux as one static binary that runs on any distribution, and
  `modbee-mqtt.exe` for Windows as one file - each with the broker, the Kafka pipe,
  the Application API and the CLI inside; `modbee-mqtt --version` lists them.
- Each attested by GitHub, with a CycloneDX SBOM, and a checksum list signed
  with Sigstore. [docs/releases.md](https://github.com/mod-bee/modbee-mqtt/blob/main/docs/releases.md)
  shows how to check one.
- The Docker image: `ghcr.io/mod-bee/modbee-mqtt:0.1.0`, amd64 and arm64.

[Unreleased]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.36...HEAD
[0.1.36]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.35...v0.1.36
[0.1.35]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.34...v0.1.35
[0.1.34]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.33...v0.1.34
[0.1.33]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.32...v0.1.33
[0.1.32]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.31...v0.1.32
[0.1.31]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.30...v0.1.31
[0.1.30]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.29...v0.1.30
[0.1.29]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.28...v0.1.29
[0.1.28]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.27...v0.1.28
[0.1.27]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.26...v0.1.27
[0.1.26]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.25...v0.1.26
[0.1.25]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.24...v0.1.25
[0.1.24]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.23...v0.1.24
[0.1.23]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.22...v0.1.23
[0.1.22]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.21...v0.1.22
[0.1.21]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.20...v0.1.21
[0.1.20]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.19...v0.1.20
[0.1.19]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.18...v0.1.19
[0.1.18]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.17...v0.1.18
[0.1.17]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.16...v0.1.17
[0.1.16]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.15...v0.1.16
[0.1.15]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.14...v0.1.15
[0.1.14]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.13...v0.1.14
[0.1.13]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.12...v0.1.13
[0.1.12]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.11...v0.1.12
[0.1.11]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.10...v0.1.11
[0.1.10]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.9...v0.1.10
[0.1.9]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.8...v0.1.9
[0.1.8]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.7...v0.1.8
[0.1.7]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/mod-bee/modbee-mqtt/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/mod-bee/modbee-mqtt/releases/tag/v0.1.0
