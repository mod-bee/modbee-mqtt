# Android

The library's MQTT client and its Sparkplug B edge node, for an Android app:
one small shared library with a plain C interface, so Dart (`dart:ffi`),
Kotlin or Java (JNI, JNA) or anything else that calls C can use it. The full
C++ library comes in the same package for C++ and JNI code.

Every release carries one package per ABI:

| ABI | Devices | `libmodbee_mqtt.so` |
| --- | --- | ---: |
| `arm64-v8a` | Phones and tablets of the last decade | about 0.9 MB |
| `armeabi-v7a` | Older 32-bit phones | about 0.65 MB |
| `x86_64` | The emulator | about 0.9 MB |

`modbee-mqtt-<version>-android-<abi>.tar.gz`, in SHA256SUMS and signed like
every other download ([releases.md](releases.md)). The `.so` holds the client,
the Sparkplug edge node and TLS (wolfSSL), and needs nothing on the phone but
its C library: it depends on `libc`, `libm` and `libdl`, and exports only the
`modbee_*` functions. Compressed in an APK it is a little under half its size;
with Play's per-ABI splits each phone downloads one.

It runs on **Android 5.0 (API 21) and later**.

## What is in the package

```
lib/libmodbee_mqtt.so          the C interface: client and Sparkplug edge node, with TLS
include/modbee_mqtt_c.h        its header - the only one an app using the .so needs
lib/libmodbee-mqtt.a           the whole C++ library (client, broker, bridge, typed values, Sparkplug)
lib/libwolfssl.a               wolfSSL, for the C++ library
include/modbee/...             the C++ library's headers
include/wolfssl/...            wolfSSL's headers (the library's headers look for them)
lib/cmake/modbee-mqtt/         find_package(modbee-mqtt): ModBee::mqtt, ModBee::mqtt_c, ModBee::wolfssl
LICENSE, wolfssl-COPYING, wolfssl-LICENSING, README.md
```

## Using it from an app

Put each ABI's `libmodbee_mqtt.so` in `src/main/jniLibs/<abi>/`.

**Dart / Flutter**: `DynamicLibrary.open('libmodbee_mqtt.so')`, and generate
the bindings from `modbee_mqtt_c.h` with `ffigen`.

**Kotlin / Java**: JNA over the same functions, or a small JNI shim of your
own.

**C++ with the NDK**: add the extracted package to `CMAKE_FIND_ROOT_PATH` (or
set `modbee-mqtt_DIR` to its `lib/cmake/modbee-mqtt`) and link
`ModBee::mqtt` for the C++ library, or `ModBee::mqtt_c` for the `.so`.

The C interface in brief - [`c/modbee_mqtt_c.h`](../c/modbee_mqtt_c.h) has
every call, field and code:

```c
modbee_mqtt_options_t o = { sizeof o };
o.host = "broker.example.com";
o.tls = 1;
o.ca_pem = brokerCa;                 /* or o.pin, or nothing: the system's CAs */
o.client_id = "phone-7";
o.username = user; o.password = pass;
o.keepalive_s = 240;

modbee_mqtt_callbacks_t cb = { sizeof cb };
cb.on_message = onMessage;           /* topic, payload, QoS, retain */
cb.on_published = onPublished;       /* the id publish() gave, and the outcome */
cb.on_connection = onConnection;     /* up or down, and why */

modbee_mqtt_t* h = modbee_mqtt_create(&o, &cb, NULL);
modbee_mqtt_connect(h);
modbee_mqtt_subscribe(h, "site/phone-7/cmd/#", 1);
for (;;) modbee_mqtt_poll(h, 1000);  /* on the service's own thread */
```

A Sparkplug B edge node is the same shape (`modbee_sp_node_*`): declare its
metrics and devices, set values and publish what changed; the library births
it, keeps its bdSeq, leaves its NDEATH as the Will, answers Node
Control/Rebirth, and hands NCMD and DCMD to `on_command`
([sparkplug.md](sparkplug.md)).

## Threads

**The library starts no thread.** `modbee_mqtt_poll(handle, timeout_ms)` (or
`modbee_sp_node_poll`) does the network, the timers and reconnecting, and runs
every callback on the thread that calls it. Use a handle from one thread at a
time; handles are independent of each other. Strings and bytes given to a
callback are valid until it returns - copy what you keep. Nothing the library
returns is yours to free, and no C++ exception crosses the interface.

Poll in a loop, `modbee_mqtt_poll(h, 1000)`: it returns as soon as there is
something to do, and otherwise after a second. **Nothing happens between
polls** - no keep-alive, no reconnect - so the gap between them must stay well
inside the keep-alive.

## The phone: services, sleep and the network

- **Run it in a foreground service**, on a thread of its own. Android stops
  the network of an app in the background; a foreground service keeps it.
- **With the screen off the CPU sleeps**, and a sleeping CPU polls nothing.
  Hold a partial wake lock while the connection must stay up, or wake the
  service with an exact alarm (`setExactAndAllowWhileIdle`) at least once per
  keep-alive to poll. A wake lock is simplest and costs battery; an alarm per
  keep-alive costs less and is how long-lived MQTT clients on Android work.
- **The network changes under it** - Wi-Fi to cellular, no signal for hours.
  The client notices a dead link at the keep-alive at the latest, says so
  (`on_connection`, up 0) and reconnects by itself with a backoff. Call
  `modbee_mqtt_connect()` from a `ConnectivityManager` network callback to try
  at once when a network comes back.
- **No message is lost across a reconnect.** With `clean_start` 0 (the
  default) the session outlives the link for `session_expiry_s` (an hour
  unless set): a QoS 1 or 2 message on the wire when the link died is sent
  again, either way.

## What a keep-alive costs

An idle connection sends one PINGREQ and gets one PINGRESP per keep-alive -
about 150 to 200 bytes on the wire for the pair, with TCP, IP and TLS around
them.

| Keep-alive | Idle, per hour | Idle, per month |
| --- | ---: | ---: |
| 60 s | about 11 KB | about 8 MB |
| 240 s | about 3 KB | about 2 MB |
| 600 s | about 1 KB | under 1 MB |

A longer keep-alive saves data and battery, but a mobile network's NAT drops
an idle connection after a few minutes on many carriers - then the link is
dead and nobody knows until the next ping. **240 s** stays inside most of
them; measure on the networks the phones use. Each message costs its topic,
its payload and about 60-100 bytes around it.

## TLS

wolfSSL, built for a client and trimmed to what one needs: TLS 1.2 and 1.3;
ECDSA (P-256, P-384) and RSA certificates; AES-GCM and ChaCha20-Poly1305;
SHA-2; SNI; certificates checked against a name or an IP address. Older
protocol versions, CBC, 3DES and the server side are left out.

What it trusts, the first of these that is given:

| | |
| --- | --- |
| `ca_file` or `ca_pem` | These CAs - a private CA, the usual case for a ModBee broker |
| `pin` | Exactly this key: the SHA-256 of the broker's public key, for a self-signed broker. Its name is not checked |
| none of them | The phone's public CAs (`/system/etc/security/cacerts`), for a broker with a public certificate. A CA the user installed is not among them |

`modbee_mqtt_peer_fingerprint()` gives the connected broker's key hash, to
show or to pin.

## Building it yourself

The release workflow builds it; to build it locally you need the NDK (r27c),
CMake, Ninja, curl and autotools:

```bash
export ANDROID_NDK_HOME=/path/to/android-ndk-r27c
sh scripts/release/build-android.sh arm64-v8a      # or armeabi-v7a, x86_64; [min-api], 21 by default
# dist/modbee-mqtt-<version>-android-arm64-v8a.tar.gz
```

It downloads wolfSSL at a pinned version and checksum, builds it, builds the
library and its tests, and checks the `.so` exports only `modbee_*` and needs
only the system's libraries. `scripts/release/test-android.sh
build-android-<abi>` runs the tests on a device or emulator through `adb`;
GitHub runs them on an x86_64 emulator on every push.
