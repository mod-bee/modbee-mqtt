/*
 * ModBee MQTT.
 *
 * Licensed under the GNU Affero General Public License, Version 3, WITH
 * ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
 */

/*
 * =============================================================================
 * THE C INTERFACE: an MQTT client any language can load
 * =============================================================================
 *
 * The library's client (MqttDevice) behind plain C, built as a shared library
 * (libmodbee_mqtt.so, modbee_mqtt.dll): Dart through dart:ffi, Kotlin or Java
 * through JNI, Python through ctypes, Swift, Go's cgo - anything that calls C.
 * A client - MQTT 5.0 (falling back to 3.1.1), QoS 0, 1 and 2, TLS,
 * sessions that outlive a dropped link, a Will, reconnecting by itself, and
 * registering with a site key - and a Sparkplug B edge node (modbee_sp_*,
 * further down). No broker.
 *
 * THREADS. The library starts none. modbee_mqtt_poll() does all the work -
 * the network, the timers, the reconnects - and runs every callback, on the
 * thread that called it. One handle is used from one thread at a time: call
 * everything for a handle from the thread that polls it (or guard it with a
 * lock of your own). Handles are independent of each other.
 *
 * POLL OFTEN. Nothing happens between polls: no keep-alive is sent, no
 * message is read, no reconnect is tried. Poll in a loop with a timeout -
 * modbee_mqtt_poll(h, 1000) returns as soon as there is something to do, and
 * otherwise after at most a second. A gap longer than the keep-alive lets the
 * broker drop the connection (it is then re-established, with the session, at
 * the next poll). On a phone, poll from a foreground service's thread.
 *
 * MEMORY. Nothing the library returns is the caller's to free. Strings and
 * bytes handed to a callback are valid only until the callback returns: copy
 * them to keep them. Everything passed in is copied before the call returns.
 *
 * ERRORS. Calls return MODBEE_MQTT_OK (0) or a negative modbee_mqtt_result;
 * modbee_mqtt_result_text() names one. No C++ exception crosses this
 * interface.
 */
#ifndef MODBEE_MQTT_C_H
#define MODBEE_MQTT_C_H

#include <stddef.h>
#include <stdint.h>

#if defined(_WIN32)
#  if defined(MODBEE_MQTT_C_BUILD)
#    define MODBEE_MQTT_API __declspec(dllexport)
#  else
#    define MODBEE_MQTT_API __declspec(dllimport)
#  endif
#elif defined(__GNUC__)
#  define MODBEE_MQTT_API __attribute__((visibility("default")))
#else
#  define MODBEE_MQTT_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* Results. 0 is success; each negative one names what went wrong. */
typedef enum modbee_mqtt_result {
    MODBEE_MQTT_OK = 0,
    MODBEE_MQTT_E_NOT_STARTED = -2,          /* connect() first */
    MODBEE_MQTT_E_INVALID_ARGUMENT = -3,
    MODBEE_MQTT_E_INVALID_TOPIC = -4,
    MODBEE_MQTT_E_NOT_CONNECTED = -5,
    MODBEE_MQTT_E_QUEUE_FULL = -6,           /* too much waiting to go: poll, and try again */
    MODBEE_MQTT_E_SUPERSEDED = -8,
    MODBEE_MQTT_E_CANCELLED = -9,
    MODBEE_MQTT_E_NOT_SUPPORTED_BY_PROTOCOL = -10,
    MODBEE_MQTT_E_NOT_SUPPORTED_BY_BROKER = -11,
    MODBEE_MQTT_E_PACKET_TOO_LARGE = -12,
    MODBEE_MQTT_E_QUOTA_EXCEEDED = -13,
    MODBEE_MQTT_E_REFUSED = -15,             /* the broker said no */
    MODBEE_MQTT_E_NOT_AUTHORIZED = -18,
    MODBEE_MQTT_E_CONNECTION_LOST = -22,
    MODBEE_MQTT_E_SESSION_LOST = -23,
    MODBEE_MQTT_E_CONNECTION_REFUSED = -24,
    MODBEE_MQTT_E_PROTOCOL_ERROR = -25,
    MODBEE_MQTT_E_KEEPALIVE_TIMEOUT = -27,
    MODBEE_MQTT_E_ACK_TIMEOUT = -28,
    MODBEE_MQTT_E_SESSION_TAKEN_OVER = -29,
    /* Others from the library may appear; modbee_mqtt_result_text() names them. */
    MODBEE_MQTT_E_NO_MEMORY = -200,
    MODBEE_MQTT_E_NO_TLS = -201,             /* built without a TLS engine */
    MODBEE_MQTT_E_INTERNAL = -202
} modbee_mqtt_result;

typedef struct modbee_mqtt modbee_mqtt_t;

/* What a handle connects to, and how. Zero it, set `size`, fill in what you
 * need: every field left 0 or NULL takes its default. `size` lets a newer
 * library take an older caller's struct. */
typedef struct modbee_mqtt_options {
    size_t size;                     /* sizeof(modbee_mqtt_options_t) */

    const char* host;                /* required: a name or an address */
    uint16_t port;                   /* 0: 1883, or 8883 with TLS */
    const char* client_id;           /* NULL: the broker assigns one (5.0) */
    const char* username;            /* NULL: none */
    const char* password;

    /* TLS. With tls set and neither ca_pem nor ca_file nor pin, the system's
     * certificate store is trusted (on Android, /system/etc/security/cacerts:
     * the public CAs, not one a user installed - give a private CA here, or
     * a pin). */
    int tls;                         /* 1: TLS */
    const char* ca_pem;              /* the CA(s) to trust, PEM text */
    size_t ca_pem_length;            /* 0: ca_pem is NUL-terminated */
    const char* ca_file;             /* or a PEM file of them */
    const char* pin;                 /* or trust exactly this key: the SHA-256
                                        of the broker's public key, 64 hex
                                        characters - replaces CA and name checks,
                                        for a self-signed broker */
    const char* server_name;         /* the name its certificate is issued to,
                                        when it is not `host` (also sent as SNI) */

    int mqtt_version;                /* 0: 5.0, falling back to 3.1.1; 4 or 5: only that */
    uint16_t keepalive_s;            /* 0: 60 */
    int clean_start;                 /* 1: start with no session. 0 (default):
                                        keep one for session_expiry_s, so a
                                        QoS 1 message on the wire when the link
                                        dies is sent again when it is back */
    uint32_t session_expiry_s;       /* 0 with clean_start 0: 3600 */

    /* A Will: published by the broker if this client goes without saying so. */
    const char* will_topic;          /* NULL: no Will */
    const uint8_t* will_payload;
    size_t will_length;
    int will_qos;
    int will_retain;

    /* REGISTERING WITH A SITE KEY. With a key and no username, the client
     * connects as `$provision`, asks for a login of its own (its user name is
     * client_id), and reconnects with it; on_login gets the login to store.
     * Give that stored login back as username/password next time. */
    const char* provision_key;
} modbee_mqtt_options_t;

/* A message arrived on one of the subscriptions. */
typedef void (*modbee_mqtt_message_fn)(void* user, const char* topic, const uint8_t* payload, size_t length,
                                       int qos, int retain);
/* A publish concluded: `result` 0 when the broker acknowledged it (QoS 1/2),
 * or it was written (QoS 0); negative when it was refused or lost. `id` is
 * what modbee_mqtt_publish() gave for it. */
typedef void (*modbee_mqtt_published_fn)(void* user, uint32_t id, int result);
/* The connection came up (up 1) or went down, or an attempt failed (up 0).
 * `result` says why it went (0 when up); `reason_code` is the MQTT reason
 * code the broker gave, if any (CONNACK, DISCONNECT); `text` in words. */
typedef void (*modbee_mqtt_connection_fn)(void* user, int up, int result, int reason_code, const char* text);
/* A subscription was answered: `result` 0 when the broker granted it. It is
 * made again after every reconnect; told again only if that answer differs
 * (a broker that now refuses it). */
typedef void (*modbee_mqtt_subscribed_fn)(void* user, const char* filter, int result);
/* Registration with a site key gave this client its own login: store it. */
typedef void (*modbee_mqtt_login_fn)(void* user, const char* username, const char* password);

typedef struct modbee_mqtt_callbacks {
    size_t size;                     /* sizeof(modbee_mqtt_callbacks_t) */
    void* user;                      /* passed to every callback */
    modbee_mqtt_message_fn on_message;
    modbee_mqtt_published_fn on_published;
    modbee_mqtt_connection_fn on_connection;
    modbee_mqtt_subscribed_fn on_subscribed;
    modbee_mqtt_login_fn on_login;
} modbee_mqtt_callbacks_t;

/* A handle, or NULL with *error (if given) saying why. Nothing is opened yet. */
MODBEE_MQTT_API modbee_mqtt_t* modbee_mqtt_create(const modbee_mqtt_options_t* options,
                                                  const modbee_mqtt_callbacks_t* callbacks, int* error);
/* Closes at once (no goodbye: use disconnect and poll for that) and frees it. */
MODBEE_MQTT_API void modbee_mqtt_destroy(modbee_mqtt_t* handle);

/* Starts connecting and returns: the link comes up across later polls, and
 * on_connection says when. Reconnects by itself after a loss, backing off. */
MODBEE_MQTT_API int modbee_mqtt_connect(modbee_mqtt_t* handle);
/* Says goodbye (DISCONNECT) across the next polls, and stops reconnecting. */
MODBEE_MQTT_API int modbee_mqtt_disconnect(modbee_mqtt_t* handle);

/* Does the work, runs the callbacks, and waits up to timeout_ms for more.
 * Returns how many callbacks ran, or a negative result. */
MODBEE_MQTT_API int modbee_mqtt_poll(modbee_mqtt_t* handle, int timeout_ms);

/* Queued, after connect(): sent now or once the link is up. `id` (if given)
 * is what on_published will name. */
MODBEE_MQTT_API int modbee_mqtt_publish(modbee_mqtt_t* handle, const char* topic, const uint8_t* payload,
                                        size_t length, int qos, int retain, uint32_t* id);
/* Kept, and made again after every reconnect: at most 16 filters a handle. */
MODBEE_MQTT_API int modbee_mqtt_subscribe(modbee_mqtt_t* handle, const char* filter, int qos);
MODBEE_MQTT_API int modbee_mqtt_unsubscribe(modbee_mqtt_t* handle, const char* filter);

MODBEE_MQTT_API int modbee_mqtt_is_connected(const modbee_mqtt_t* handle);
/* Messages waiting to go out. */
MODBEE_MQTT_API size_t modbee_mqtt_queued(const modbee_mqtt_t* handle);
/* The broker's key fingerprint once a TLS link is up (what `pin` takes); "" before. */
MODBEE_MQTT_API const char* modbee_mqtt_peer_fingerprint(const modbee_mqtt_t* handle);

MODBEE_MQTT_API const char* modbee_mqtt_result_text(int result);
MODBEE_MQTT_API const char* modbee_mqtt_version(void);

/*
 * =============================================================================
 * A SPARKPLUG B EDGE NODE
 * =============================================================================
 *
 * The same rules: one thread per node, modbee_sp_node_poll() does the work and
 * runs the callbacks, nothing to free, no exceptions. The library does the
 * protocol - bdSeq, the NDEATH Will, seq, aliases, births and deaths, waiting
 * for the primary host's STATE, Node Control/Rebirth - and the application
 * declares its metrics, sets their values and publishes what changed.
 *
 * Declare everything, then connect: a node is born with what it declares, and
 * a metric declared or a device added later is born with it (a DBIRTH, or a
 * rebirth for the node's own). Metrics are found by an index - what declare
 * returns, or modbee_sp_node_index_of(). Removing a device renumbers those
 * after it: look them up again.
 */

/* Sparkplug datatypes (the specification's numbers). */
typedef enum modbee_sp_datatype {
    MODBEE_SP_INT8 = 1, MODBEE_SP_INT16 = 2, MODBEE_SP_INT32 = 3, MODBEE_SP_INT64 = 4,
    MODBEE_SP_UINT8 = 5, MODBEE_SP_UINT16 = 6, MODBEE_SP_UINT32 = 7, MODBEE_SP_UINT64 = 8,
    MODBEE_SP_FLOAT = 9, MODBEE_SP_DOUBLE = 10, MODBEE_SP_BOOLEAN = 11, MODBEE_SP_STRING = 12,
    MODBEE_SP_DATETIME = 13, MODBEE_SP_TEXT = 14, MODBEE_SP_UUID = 15, MODBEE_SP_BYTES = 17,
    MODBEE_SP_FILE = 18
} modbee_sp_datatype;

/* A value, as a command carries it. Which member holds it follows the
 * datatype: i (signed integers), u (unsigned, DateTime: ms since 1970), f,
 * d, b, or bytes (String, Text, UUID - not NUL-terminated - Bytes, File). */
typedef struct modbee_sp_value {
    int datatype;                    /* modbee_sp_datatype */
    int is_null;
    union {
        int64_t i;
        uint64_t u;
        float f;
        double d;
        int b;
        struct {
            const uint8_t* data;
            size_t length;
        } bytes;
    } as;
} modbee_sp_value_t;

typedef struct modbee_sp_node modbee_sp_node_t;

typedef struct modbee_sp_node_options {
    size_t size;                     /* sizeof(modbee_sp_node_options_t) */
    /* Where, and how: host, port, TLS (ca_pem, ca_file, pin, server_name),
     * username, password, mqtt_version and keepalive_s. Its client id, session
     * and Will are Sparkplug's and the library's own: those fields are not used. */
    const modbee_mqtt_options_t* connection;
    const char* group_id;            /* required */
    const char* edge_node_id;        /* required */
    const char* primary_host_id;     /* NULL: born as soon as connected; set: once
                                        that host's STATE says it is online */
    int commands_only;               /* 0 (default): a host's write to a writable
                                        metric becomes its value and is reported
                                        back - a node that acts on its own writes.
                                        1: it is only handed to on_command; the
                                        application sets the value it took */
} modbee_sp_node_options_t;

/* A host wrote to a metric (NCMD, or DCMD for `device`; "" for the node's
 * own). refused 0: taken (applied, unless commands_only); 1: refused, `why`
 * says so (read-only, unknown metric, wrong type...) - nothing applied.
 * Node Control/Rebirth is answered by the library before this is told. */
typedef void (*modbee_sp_command_fn)(void* user, const char* device, const char* name,
                                     const modbee_sp_value_t* value, int refused, const char* why);

typedef struct modbee_sp_node_callbacks {
    size_t size;                     /* sizeof(modbee_sp_node_callbacks_t) */
    void* user;
    modbee_sp_command_fn on_command;
    modbee_mqtt_connection_fn on_connection;
} modbee_sp_node_callbacks_t;

MODBEE_MQTT_API modbee_sp_node_t* modbee_sp_node_create(const modbee_sp_node_options_t* options,
                                                        const modbee_sp_node_callbacks_t* callbacks, int* error);
MODBEE_MQTT_API void modbee_sp_node_destroy(modbee_sp_node_t* node);

/* `device` NULL or "": the node's own metric. Returns its index (>= 0), or a
 * negative result (a name declared twice, an unknown device). */
MODBEE_MQTT_API int modbee_sp_node_declare(modbee_sp_node_t* node, const char* device, const char* name,
                                           int datatype, int writable);
MODBEE_MQTT_API int modbee_sp_node_index_of(const modbee_sp_node_t* node, const char* device, const char* name);
MODBEE_MQTT_API int modbee_sp_node_add_device(modbee_sp_node_t* node, const char* device);
MODBEE_MQTT_API int modbee_sp_node_remove_device(modbee_sp_node_t* node, const char* device);
/* A device is born (DBIRTH) once it is online - online after add_device, before or
 * after connect - and offline sends its DDEATH. */
MODBEE_MQTT_API int modbee_sp_node_device_online(modbee_sp_node_t* node, const char* device);
MODBEE_MQTT_API int modbee_sp_node_device_offline(modbee_sp_node_t* node, const char* device);

/* Set a metric's value, converted to its declared datatype (a number to any
 * numeric type, a string to String, Text or UUID). Published by the next
 * modbee_sp_node_publish(). */
MODBEE_MQTT_API int modbee_sp_node_set_int(modbee_sp_node_t* node, int index, int64_t value);
MODBEE_MQTT_API int modbee_sp_node_set_uint(modbee_sp_node_t* node, int index, uint64_t value);
MODBEE_MQTT_API int modbee_sp_node_set_double(modbee_sp_node_t* node, int index, double value);
MODBEE_MQTT_API int modbee_sp_node_set_bool(modbee_sp_node_t* node, int index, int value);
MODBEE_MQTT_API int modbee_sp_node_set_string(modbee_sp_node_t* node, int index, const char* value);
MODBEE_MQTT_API int modbee_sp_node_set_bytes(modbee_sp_node_t* node, int index, const uint8_t* data, size_t length);
MODBEE_MQTT_API int modbee_sp_node_set_null(modbee_sp_node_t* node, int index);

/* NDATA and DDATA for what changed since the last; nothing when nothing did. */
MODBEE_MQTT_API int modbee_sp_node_publish(modbee_sp_node_t* node);
/* Born again: NBIRTH and every DBIRTH, with every value. */
MODBEE_MQTT_API int modbee_sp_node_rebirth(modbee_sp_node_t* node);

MODBEE_MQTT_API int modbee_sp_node_connect(modbee_sp_node_t* node);
/* NDEATH, then DISCONNECT, across the next polls; stays down. */
MODBEE_MQTT_API int modbee_sp_node_disconnect(modbee_sp_node_t* node);
MODBEE_MQTT_API int modbee_sp_node_poll(modbee_sp_node_t* node, int timeout_ms);

MODBEE_MQTT_API int modbee_sp_node_is_connected(const modbee_sp_node_t* node);
MODBEE_MQTT_API int modbee_sp_node_is_born(const modbee_sp_node_t* node);
MODBEE_MQTT_API int modbee_sp_node_primary_host_online(const modbee_sp_node_t* node);

#ifdef __cplusplus
}
#endif

#endif /* MODBEE_MQTT_C_H */
