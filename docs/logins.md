# Device logins

Every device has a login of its own - a user name and a secret - and you can
add, reset, disable and remove them **while the broker runs**. A change takes
effect at once: a new device can connect immediately, and one you disable is
disconnected on the spot. Nothing is restarted.

There are two ways a device gets its login:

| | How | Best for |
| --- | --- | --- |
| **It registers itself** (provisioning) | Every device is flashed with the same *provisioning key*. On first boot it asks the broker for a login, keeps it, and connects as itself | Many devices; devices you cannot easily reach |
| **You add it** | `modbee-mqtt user add tank-01` prints a secret; you put it in the device | A few devices; equipment that cannot register itself |

Both are kept in a small database in the broker's data volume, and both can
be managed from the command line or from your own platform.

This is how the [`docker/examples`](../docker/examples) ship. [Without Docker](#without-docker)
is the same with one setting.

**Or let your own application decide.** A platform that already keeps its
devices' logins can answer for them itself, over the Application API -
asked once per login, and kept: [app-api.md](app-api.md#logins-decided-by-your-application).

---

## The admin login

`MQTT_USERNAME` (default `admin`) and `MQTT_PASSWORD` in `.env` are the
**admin** login. It is for you, your own apps and services, and the `modbee-mqtt`
command - not for devices. It may use every topic, and it is the only login
that can manage the others (until you make another admin).

Inside the stack, the `modbee-mqtt` command uses it by itself:

```bash
docker compose exec modbee modbee-mqtt user list
```

From any other computer, give it: `modbee-mqtt user list -h mqtt.example.com --tls -u admin -P '...'`.

---

## Adding a device by hand

```bash
docker compose exec modbee modbee-mqtt user add tank-01 \
  --publish 'plant/${username}/#' --subscribe 'plant/${username}/cmd'
```

```
added tank-01
  password: F3mQBcg8GVsexV2nd2GOTZcE5BtqIN65
  (shown once - it cannot be read back; `modbee-mqtt user reset tank-01` issues a new one)
```

To choose the password yourself, add `--secret '<password>'`
(`modbee-mqtt user password tank-01 --secret ...` changes it later).
Put `tank-01` and that password into the device (for this library:
`mqtt.credentials("tank-01", "F3mQ...")`). The `--publish` and `--subscribe`
rules are [what it may do](#what-a-device-may-do).

**The secret is shown once, and the broker cannot show it again** - it keeps
only a salted hash of it, so a copy of the database is no use to anyone. If a
secret is lost, you do not need it back: `modbee-mqtt user reset tank-01` gives the
device a new one, and the old one stops working.

| Command | Does |
| --- | --- |
| `modbee-mqtt user list` | Every login: status, how it was made, what it may do |
| `modbee-mqtt user show tank-01` | One login |
| `modbee-mqtt user reset tank-01` | A new secret; the old one stops working and the device is disconnected |
| `modbee-mqtt user disable tank-01` / `enable` | Lock it out (disconnected at once) / let it back in |
| `modbee-mqtt user permissions tank-01 --publish ... --subscribe ...` | Change what it may do |
| `modbee-mqtt user password tank-01 --secret '...'` | A password you choose, for equipment where you must type one |
| `modbee-mqtt user admin someone` | Make a login an admin (`--no-admin` to undo) |
| `modbee-mqtt user set tank-01 --fingerprint ...` | Change several things at once - `--fingerprint`, `--publish`/`--subscribe`, `--admin`/`--no-admin`, `--secret` - and nothing else |
| `modbee-mqtt user remove tank-01` | Delete it (disconnected at once) |

---

## Devices that register themselves

Create a **provisioning key** once, for a site or a product, and name the
site its devices belong to:

```bash
docker compose exec modbee modbee-mqtt key create site-north --site north \
  --publish 'plant/${username}/#' --subscribe 'plant/${username}/cmd'
```

```
key site-north
  site-north.eDjPQkJQq6X9L0q9paHAxReD9KZc72PH
```

Flash that key into every device for the site. Each device also needs a
**unique name** (`tank-07`, a serial number, a tag) - it becomes its user name,
so it may not contain `/`, `+` or `#`, or start with `$`.
With this library that is two lines in the sketch, plus where to keep the
login ([`Provisioned_Device`](../examples/arduino/Provisioned_Device) is the
whole ESP32 sketch):

```cpp
mqtt.provision("site-north.eDjPQ...", &loadLogin, &saveLogin);
mqtt.connect("mqtt.example.com", "tank-07");
```

On first boot the device:

1. connects with the key (and can do nothing else with it),
2. is given its own login - its name and a secret only it holds,
3. keeps the login in flash (`saveLogin`), and
4. reconnects as itself, with the key's permissions.

From then on it connects with its own login, and nobody ever types, records
or looks up its secret.

### How many devices at once

A key can say how many of the devices it let in may be **online at the same
time** - any of them (`--devices`):

| `--devices` | What it means |
| --- | --- |
| `1` | One board at a time. While it is online, any other board with this key is refused - a second device signing up, or the same device's login on another board. When it goes offline, another may take its place |
| `2` | Two at once; a third is refused until one goes |
| `0` | The key is **off**: every device it let in is signed out now and refused, and nothing signs up with it, until you raise it again (`key set --devices`) |
| left out | No limit |

Nothing counts down: a device signing up again, or a replaced board, uses no
"place" of its own - only being online does. A device counts against the key
it last signed up with.

**On an OpenPLC PLC** it is one block beside `MQTT_CLIENT`: `MQTT_PROVISION`,
with the key on its `KEY` pin and the PLC's name as the client's `CLIENT_ID`.
The login is kept in the block's retained memory. The modbee-openplc library's
page *13 Provisioning* has the whole of it.

**When things change, it sorts itself out:**

| Situation | What happens |
| --- | --- |
| A board is replaced | Flash the new one with the same name and a key of the same site. Once the old board is offline it registers, gets a new login, and the old board's login stops working. While a board is still connected as that device, a new one is refused - a copy of the key cannot knock a working board off |
| A device's flash is wiped | It has no login, so it registers again |
| You reset a device (`modbee-mqtt user reset`) | Its stored login is refused, so it registers again by itself - no site visit |
| The broker's login store is lost, or restored from an old backup | Every device's login is refused at once. Each registers again with its key but **keeps its stored login** - it is replaced only when the broker issues a new one - and tries it again every five minutes, so a store that comes back lets the fleet straight back in, with nothing to approve |
| A board is stolen or lost | Disable its login (`modbee-mqtt user disable tank-07`): it is signed out now and refused from then on, wherever it is. Nothing else changes - not the key, not another device. `user enable` lets the same login back in |
| Someone copies the key | Nothing they can do while your boards are online: a key never signs a board up over one that is connected, and a key at its number of devices refuses the rest. Turn the key off (`key set --devices 0`) or limit it, and approve each device (`--approval manual`) |
| You turn the key off (`key set --devices 0`) | Every device it let in is signed out and refused - and nothing signs up with it - until you raise it again; the same key then works again, nothing to flash |
| You disable a device | It stays out: registering again does not undo it |
| You remove the key (`modbee-mqtt key remove`) | No new device can register with it; devices already registered keep working, counted against no key |
| You issue a new key for the site | Devices keep working (they log in with their own login, not the key); a new or wiped device registers with the new key |
| A key of **another** site is used with a device's name | Refused: a key registers again only devices of its own site, so one customer's key cannot take another's device |

A login **you** added by hand is never taken over by a device holding a key.
A key that wants each device approved (`--approval manual`) holds a device that
registers again as well: it waits, pending, until you approve it. While it
waits it still holds its old login, and tries it again every five minutes
(`rejectedCredentialsRetryMs`); on a PLC, `MQTT_PROVISION`'s retained login is
not cleared by a refusal, only overwritten by a login the broker has issued.

### Options for a key

| Option | Means |
| --- | --- |
| `--approval manual` | A new device waits until you approve it: `modbee-mqtt user list` shows it `pending`, `modbee-mqtt user approve tank-07` lets it in. Without this, devices are let in straight away |
| `--devices 2` | At most 2 of the devices it let in may be online at once - any of them: a third is refused until one goes. `0` turns the key off: its devices are signed out and refused until it is raised (`key set --devices`). Without it, no limit |
| `--days 30` | Signing up with it stops after 30 days (devices it let in keep working). Without it, a key never expires |
| `--site north` | The site its devices belong to: a key registers again only devices of its own site, so one customer's key cannot take another's device. Keys without a site share one - a broker for a single site needs none |
| `--device tank-07` | It may register only that one device - e.g. a key your platform creates for one device; that device's replacement board registers with the same key once the old one is offline |
| `--data group=north-plant` | A value handed to each device it registers - repeat for more ([below](#what-a-key-hands-its-devices)) |

`modbee-mqtt key list` shows every key; `modbee-mqtt key remove site-north` retires one.

### Changing a key

A key is flashed into devices that may be hard to reach, so **the key itself
never changes**: what it allows does, in place.

```bash
docker compose exec modbee modbee-mqtt key set site-north --devices 3     # three online at once (unlimited: no limit)
docker compose exec modbee modbee-mqtt key set site-north --devices 0     # off: its devices signed out and refused
docker compose exec modbee modbee-mqtt key set site-north --approval manual
docker compose exec modbee modbee-mqtt key set site-north --days 90       # stops 90 days from now
docker compose exec modbee modbee-mqtt key set site-north --never-expires
docker compose exec modbee modbee-mqtt key set site-north --state suspended   # online, nothing they publish taken
docker compose exec modbee modbee-mqtt key set site-north --state revoked     # signed out and refused
docker compose exec modbee modbee-mqtt key set site-north --state active      # back as it was
```

Only what you name changes; the key, its rules and its site stay. Making a new
key for a site is for one that has been lost to someone else - every device
flashed with the old one then needs the new one before it can sign up again.

### What a key hands its devices

A key can carry a few named values that every device it registers is given, so
whoever sets the device up types only the key, the device's name and its
network. The broker keeps them and hands them out; it does not read them.

```bash
docker compose exec modbee modbee-mqtt key create site-north --site north \
  --publish 'spBv1.0/north-plant/+/${username}' --publish 'acme/north/${username}/#' \
  --data group=north-plant --data prefix=acme/north
```

- **At sign-up** the answer carries them: `"data": {"group": "north-plant", "prefix": "acme/north"}`.
- **They stay with the device's login**, copied from the key when it registers.
  `modbee-mqtt user set tank-07 --data group=... --data prefix=...` changes one
  device's; `modbee-mqtt key set site-north --data ...` changes what the key hands
  devices that register from then on. A set replaces them all; `--data ''`
  clears them.
- **A device asks again whenever it likes** (its own values only, no new
  password) - devices of this library do so at every connect, so a change
  reaches them at their next connect.

Names are 1-32 letters, digits, `-`, `_` or `.`; values up to 255 bytes; 16 at
most. ModBee's PLC library reads `group` (its Sparkplug group) and `prefix`
(the start of its own topics, such as `prefix/<name>/$ota` for firmware
updates); anything else is yours to name.

### A key's state: suspended, revoked, active

A key's state covers every login it let in, and its own sign-ups:

| State | Its devices | Signing up with it |
|---|---|---|
| `active` | As the key was made | Works |
| `suspended` | Stay connected; nothing they publish is taken - refused (0x87 at QoS 1 and 2; at QoS 0 dropped), counted, and in the log. For a suspected breach: the data stops, the devices stay where they are | Refused |
| `revoked` | Signed out at once (0x87) and refused when they come back (0x8A Banned; 3.1.1: 5) | Refused |

`active` again and they are back on their next try; nothing was forgotten, nothing
needs flashing. The same in the Application API: `PutKey` with `state`
(`KEY_SUSPENDED`, `KEY_REVOKED`, `KEY_ACTIVE`; left out, it stays as it is).

### A key backed up, pasted back

The server keeps a key's hash, never the key: keep the `<name>.<secret>` it gave
you when it was made. Pasted back - on a new server, or after the key was removed -
it is the same key again, and every device that has it carries on: it signs up as
before, and the logins it let in log in as they always did.

```bash
docker compose exec modbee modbee-mqtt key create --key 'site-north.Xr7...' --site north \
  --publish 'spBv1.0/north-plant/+/${username}'
```

Its name is the key's own (`site-north`); another name is refused. Its rules, site,
devices and data are given again, as when it was made.

A key in another form - one a person chose, or one from another system - is kept
the same way: at least `authentication: min-key-length` (16) characters, no
spaces, found by its whole text, so it needs no `<name>.`, and the name given is
only what it is shown as (`key.list`: `"typed": true`). It is kept as a PBKDF2 hash
(4,096 rounds, the store's own salt), as a password a person chose is; two keys
cannot have the same text. A key's text is set when it is made: to change it, make
a new one.

### A device that cannot register itself

First, why: `modbee-mqtt log --client gateway-3 --kind signup,connect-refused`
shows each attempt and the answer it got - the key's secret wrong, the key
expired or off, its devices at once all online, a board already connected as
that name ([diagnostics.md](diagnostics.md#why-a-login-is-refused)).

Register it from a computer instead, with the same key, and configure the
device with what comes back:

```bash
modbee-mqtt provision 'site-north.eDjPQ...' --name gateway-3 -h mqtt.example.com --tls
```

---

## A login store from an earlier version

The login store's layout carries a version. This version keeps a site on every
key and login; a store an earlier version made is refused when the broker
starts:

```
modbee-mqtt serve: the login store /var/lib/modbee/auth.db was made by an earlier version (schema 1, this one reads 2); remove it and add the logins again
```

Remove `auth.db` (and `auth.db-wal`, `auth.db-shm` beside it) from the
`modbee-data` volume - only those files: retained messages and Kafka are not in
it - start the broker, and add the logins and keys again.

---

## What a device may do

Each login has two lists of topic filters: what it may **publish** to and
what it may **subscribe** to. `${username}` and `${clientid}` in a filter are
replaced by the device's own, so one rule fits every device:

| Rule | `tank-07` may |
| --- | --- |
| publish `plant/${username}/#` | publish to `plant/tank-07/level`, `plant/tank-07/status`... and nowhere else |
| subscribe `plant/${username}/cmd` | receive its own commands - not another device's |
| no rules at all | use every topic (except the broker's own `$` topics), as on any broker without per-login rules - or, with `default-topics: none`, no topic at all |

**Separate devices by `${username}`, not `${clientid}`.** The user name is
proven by the password; the client identifier is whatever the client sends. A
login may not take an identifier another login's session holds, but it may
choose any identifier nobody is using - so `plant/${clientid}/#` lets a login
connecting as `tank-08` reach `tank-08`'s topics while that device is away.

A broker shared by several customers should not let a login without rules see
everything. Set, in `modbee.yaml`:

```yaml
authentication:
  default-topics: none     # all (default) | none - MODBEE_AUTHENTICATION_DEFAULT_TOPICS
```

and a login uses only the topics its rules name; one that should use every
topic is given `#` on purpose.

**One login, one share.** On a broker shared by several customers, no login
may take what the others need. Off by default (0 = no limit, as Mosquitto,
EMQX and HiveMQ have none): a fleet of devices sharing one login is the usual
case, and the server's own `max-sessions` and `max-retained` still bound it.

```yaml
authentication:
  max-sessions-per-login: 8      # client identifiers one login may hold (default 0 = no limit)
  max-retained-per-login: 1000   # retained topics one login may hold (default 0 = no limit)
```

A CONNECT that would give a login one session more is refused with 0x97
Quota exceeded (0x03 at 3.1.1); a retained message on a new topic past the
second limit is refused with 0x97 too, while replacing or clearing one of its
own always works. The admin login (`MQTT_USERNAME`) and `$provision` are not
limited; a database login marked admin is. Both are counted per shard.

A device's **Will** is held to its publish rules too: a CONNECT whose Will it
could not publish is refused. A Sparkplug node's NDEATH topic must be inside
them.

A subscription is allowed only if everything it could ever match is allowed,
so a device limited to `plant/tank-07/#` cannot subscribe to `plant/#`. When
you change a device's rules it is disconnected, and reconnects under the new
ones.

A key's rules are given to every device that registers with it.

### Names with `/` in them

A login you add may be named with a `/`: a platform that names its devices
`<namespace>/<device>` can give each one exactly that, `acme/riverbend/pump-plc`.
A login's name may be anything MQTT allows in a user name except empty,
longer than 256 bytes, starting with `$`, or holding a control character.

Such a login takes **explicit** rules, because a `${username}` rule never
fits it:

```bash
docker compose exec modbee modbee-mqtt user add acme/riverbend/pump-plc \
  --publish 'acme/riverbend/#' --subscribe 'acme/riverbend/#'
```

**A `${username}` or `${clientid}` rule never widens.** The broker will not
put a value containing `/`, `+` or `#` into a filter - for such a login the
rule simply does not match, and grants nothing. A value is put in once and
never read again, so a login named `t${clientid}` connecting as `ank-07` is
`plant/t${clientid}/#`, not `plant/tank-07/#`. Otherwise `plant/${username}/#`
for a login named `+` would become `plant/+/#` - every device's topics - and
one named `acme/riverbend` would reach into the levels of every device below
it. (Mosquitto made the same choice for the same reason: CVE-2017-7650.)

**A name that becomes a topic keeps the strict rule.** The name a device
registers itself with, and a key's `--device`, may not contain `/`, `+` or
`#`, or start with `$`: the name is part of the device's provisioning topics,
and a key's rules are written with `${username}`. A key's own name is letters,
digits, `-` and `_`.

---

## Logging in with a certificate

A device can log in with **its client certificate instead of a password**.
Its certificate's Common Name is its login; the TLS handshake has already
proved it holds the key, so no password is asked for, and nothing secret is
ever typed into it or kept for it.

It needs TLS with a client CA - the authority that issues the devices'
certificates - and one setting, in `modbee.yaml` or the environment:

```yaml
broker:
  tls:
    cert: /etc/modbee/broker.pem
    key: /etc/modbee/broker.key
    client-ca: /etc/modbee/devices-ca.pem
    client-certificates: required        # or optional
authentication:
  database: /var/lib/modbee/auth.db
  certificate-login: true                # MODBEE_AUTHENTICATION_CERTIFICATE_LOGIN=true
```

The CA can be given over MQTT instead, and changed while the broker runs
([settings.md](settings.md#the-tls-material-applied-while-it-runs)).
`certificate-login` itself is file and environment only, like the rest of
`authentication:`.

Then add the login the certificate names, with its rules, as for any device:

```bash
docker compose exec modbee modbee-mqtt user add tank-01 --publish 'plant/${username}/#'
```

and the device connects over TLS presenting a certificate the CA issued to
`CN=tank-01` - with no user name and no password.

| When a client certificate the handshake VERIFIED arrives | |
| --- | --- |
| The login | Its CN. The login's rules apply exactly as for a password, `${username}` is the CN, and the Kafka header `mqtt-username` and the client events carry it |
| The CONNECT has a user name | It must BE the CN, or the device is refused (0x86) - a certificate is not a ticket to be somebody else. Its password is not checked |
| No login has that name | Refused (0x86) |
| The login is disabled or waiting for approval | Refused (0x87) |
| The login has a `fingerprint` | Only the certificate with that fingerprint is accepted; another the same CA issued with the same CN is refused (0x86) |
| The certificate is expired, or from another CA | The handshake fails: there is no connection to refuse |
| The subject has two CNs | It names nobody, and is refused |

A device that presents **no** certificate - where `client-certificates` is
`optional` - logs in with a user name and password as usual. Every refusal is
counted with the rest (`status`, and the server's status line, which shows
certificate logins separately) and printed to the server's log with the CN,
where the device came from and the certificate's fingerprint:

```
modbee-mqtt serve: certificate login refused for "tank-01" from 10.0.4.7:51544 (certificate cfb913...84ae): the login is bound to a different certificate (its fingerprint)
```

The [diagnostics log](diagnostics.md) keeps the same, as a `connect-refused`
entry with the CN and fingerprint in its detail - and a handshake that failed
(an expired certificate, one from another CA) as `handshake-failed`, with
where it came from and what the TLS engine said.

### Binding a login to one certificate

A CA may issue more than one certificate with the same CN - a replaced
device, a copied file. To accept **one**, give the login that certificate's
fingerprint:

```bash
openssl x509 -noout -fingerprint -sha256 -in tank-01.crt
docker compose exec modbee modbee-mqtt user set tank-01 --fingerprint 'CF:B9:13:...:84:AE'
```

The fingerprint is SHA-256 of the certificate's DER, stored as 64 lowercase
hexadecimal characters; openssl's own spelling - upper case, colons,
`sha256 Fingerprint=` in front - is accepted and tidied. Binding a new one
disconnects a device on any other certificate at once. `--fingerprint ""`
clears it, and `modbee-mqtt user add ... --fingerprint` sets it from the start. A
login with a fingerprint can still log in with its password, where it has
one.

---

## From your own platform

Everything above is also a JSON message over MQTT, which is how the `modbee-mqtt`
command does it - so a platform, dashboard or script can manage logins with
nothing but an MQTT connection with an admin login. The same logins and
keys are also calls of the [Application API](app-api.md#administration-and-rest),
over gRPC or REST (`Admin.PutLogin`, `PUT /v1/logins/{name}`), and commands
over it (`modbee-mqtt logins put`, `keys put`).

Subscribe to `$modbee/admin/<your client id>/reply`, then publish a request to
`$modbee/admin/request`:

```json
{"id": "42", "command": "user.add", "username": "tank-01",
 "publish": ["plant/${username}/#"], "subscribe": ["plant/${username}/cmd"]}
```

The answer arrives on your reply topic, with the same `id`:

```json
{"id": "42", "ok": true, "username": "tank-01", "password": "F3mQBcg8GVsexV2nd2GOTZcE5BtqIN65"}
```

or `{"id": "42", "ok": false, "error": "user tank-01 already exists"}`.

| `command` | Fields | Answer |
| --- | --- | --- |
| `user.add` | `username`; optional `password` (else one is generated), `publish`, `subscribe`, `admin`, `fingerprint`, `data` | `password` if generated |
| `user.set` | `username`, and any of `fingerprint` (`""` clears it), `publish`, `subscribe`, `admin`, `enabled`, `password`, `data` (the whole set; `{}` clears it) - only those named change | `user`, as it now is |
| `user.get` | `username` | `user`, with its `fingerprint` (`""` for none) |
| `user.list` | optional `prefix`, `after`, `limit` (up to 1000) | `users`, `total`, and `next` when there are more |
| `user.reset` | `username` | the new `password` |
| `user.password` | `username`, `password` | |
| `user.permissions` | `username`, `publish`, `subscribe` | |
| `user.enable`, `user.disable`, `user.approve`, `user.remove` | `username` | |
| `user.admin` | `username`, `admin` (true/false) | |
| `key.create` | `name`; optional `site`, `approval` (`auto`/`manual`), `publish`, `subscribe`, `devices` (online at once), `days`, `device`, `data` | `key` - shown once |
| `key.set` | `name`, and any of `devices` (how many of its devices may be online at once: `0` turns it off and signs them out, `-1` no limit), `approval` (`auto`/`manual`), `expires` (UTC seconds, `0` never) or `days` (from now), `data` (the whole set; `{}` clears it) - only those named change; the key, its rules and its site stay | `key`, as it now is |
| `key.list`, `key.remove` | `name` for remove | `keys` |
| `backup` | | `file` |
| `status` | | counts of logins, accepted, refused, provisioned, and of logins by certificate: `certificate_accepted`, `certificate_refused` |
| `log.list` | optional `client`, `login`, `kinds`, `since`, `until` (UTC ms), `limit` (up to 1000), `before`, or `after` to follow | `entries` of the [diagnostics log](diagnostics.md#reading-it), newest first, `next` when there are more, `dropped` |

A user or key record never includes a secret or its hash. A user's
`fingerprint` is a certificate's, which is public.

The same channel carries the server's **settings**: `config.get`,
`config.check`, `config.set`, `config.apply` and `config.reset` read and
change them, applied at the next restart ([settings.md](settings.md)). With
`events:` turned on, an admin can also follow what clients do - connect, go,
subscribe - on `$modbee/events/#` ([events.md](events.md)). Every refused login, with its
reason, every sign-up and its answer, and every change made here is kept in
the [diagnostics log](diagnostics.md) - `modbee-mqtt log`, or `log.list`.

The device side is just as open, for firmware that does not use this library:
CONNECT with user name `$provision`, the key as password and the device's name
as Client Identifier; subscribe to `$modbee/provision/<name>/reply`; publish
`{}` to `$modbee/provision/<name>/request`. The answer is
`{"status": "ok", "username": "...", "password": "...", "data": {...}}`,
`{"status": "pending"}` or `{"status": "refused", "reason": "..."}`. A device
signed in with its own login asks again the same way, on the same two topics
of its Client Identifier (the only `$` topics it may use): the answer is
`{"status": "ok", "data": {...}}` - its login's data, never a password.
`data` is a JSON object, `"name": "value"` pairs, written without spaces.

---

## Backups

The logins live in `/var/lib/modbee/auth.db`, in the `modbee-data` volume. If
that volume were lost, every device's login would be gone - devices that
registered themselves would register again by themselves, but ones you added
by hand would be locked out. So:

- **A copy is made every 24 hours** in `/var/lib/modbee/backups/`, and the
  last 7 are kept.
- **`modbee-mqtt backup`** makes one now:
  `docker compose exec modbee modbee-mqtt backup`.
- **Over the Application API**, `Admin.Backup` (`modbee-mqtt logins backup`,
  `POST /v1/backups`) makes one in the same folder and names it; with
  `contents: true` its bytes come back too, for an application on another
  machine.
- **Keep a copy somewhere else**, as for any database:
  `docker compose cp modbee:/var/lib/modbee/backups ./modbee-backups`.

To restore one, stop modbee, restore, and start it:

```bash
docker compose stop modbee
docker compose run --rm --no-deps modbee restore /var/lib/modbee/backups/auth-20261005-010000.db
docker compose start modbee
```

`modbee-mqtt restore` copies through SQLite itself, so a half-written log left
beside the old database is dealt with rather than replayed over the backup.

---

## How it holds up

- **The logins are in SQLite**, built into modbee: one file, nothing extra to
  run. Finding a login by name takes microseconds whether there are a thousand
  devices or ten million, and uses little memory.
- **Secrets are never stored**, only salted hashes. A secret the broker
  generated is 32 random characters, which cannot be guessed, so one fast
  SHA-256 hash protects it - and a million devices reconnecting after
  an outage cost the broker seconds, not hours. A password a person chose is
  stretched with PBKDF2 (4096 rounds) instead, because people choose
  guessable ones.
- **Changes are live on every CPU core of the server**: a new login works at
  its first CONNECT, and a removed, reset or disabled one is refused and
  disconnected within a fraction of a second.

---

## Without Docker

Installed as a service - `sudo modbee-mqtt service install`, on Linux or Windows
([releases.md](releases.md#installing-it)) - the login database is already
there, in the data folder. The admin login is set on the server itself:

```bash
sudo modbee-mqtt admin                  # asks for its password; again to change it
```

It works at once, on the running server. Then manage the logins with the
same `modbee-mqtt user` and `modbee-mqtt key` commands, giving the admin login with
`-u` and `-P` (or `MODBEE_AUTHENTICATION_USERNAME` and `_PASSWORD` in the
environment). Until there is an admin, nobody can log in.

With a `modbee.yaml` instead, `authentication: database:` names the file, and
`modbee-mqtt admin --database <that file>` sets its admin - or the file's
`username` and `password` (or `password-file`) are an admin of their own.

Without a `database`, `username`/`password` (and a `users:` list) are a fixed
set of logins, read at start - simple, and enough for a handful of clients
that never change. A broker running on a board (`MqttBroker` in a sketch) has
the same fixed kind: [broker.md](broker.md).
