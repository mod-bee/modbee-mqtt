/* ModBee MQTT.
 *
 * Licensed under the GNU Affero General Public License, Version 3, WITH
 * ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
 *
 * THE ANDROID PACKAGE'S .so, AS AN APP USES IT: loaded by the system's linker,
 * driven through the C interface alone, over TLS to a real broker - the
 * wolfSSL built into it, a client's only, against a server's certificate.
 * Built and run by scripts/release/build-android.sh and test-android.sh.
 *
 *   android-tls-probe <host> <port> ca <ca.pem> [server-name]
 *   android-tls-probe <host> <port> pin <sha256-of-the-key>
 *   android-tls-probe <host> <port> system          (the system's CA store)
 *
 * Connects, subscribes, publishes at QoS 1, and waits for the broker's
 * acknowledgement and for its own message back. Exit 0 when all of it came.
 */
#include "modbee_mqtt_c.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct probe {
    int up, failed, acknowledged, received;
    char why[256];
};

static void on_connection(void* user, int up, int result, int reason_code, const char* text) {
    struct probe* p = (struct probe*)user;
    if (up) {
        p->up = 1;
    } else {
        p->failed = 1;
        snprintf(p->why, sizeof p->why, "%s (result %d, reason 0x%02x)", text ? text : "", result, reason_code);
    }
}

static void on_published(void* user, uint32_t id, int result) {
    (void)id;
    if (result == 0) ((struct probe*)user)->acknowledged = 1;
}

static void on_message(void* user, const char* topic, const uint8_t* payload, size_t length, int qos, int retain) {
    (void)qos;
    (void)retain;
    if (strcmp(topic, "probe/android") == 0 && length == 5 && memcmp(payload, "hello", 5) == 0) {
        ((struct probe*)user)->received = 1;
    }
}

int main(int argc, char** argv) {
    if (argc < 4) {
        fprintf(stderr, "android-tls-probe <host> <port> ca <ca.pem> [server-name] | pin <sha256> | system\n");
        return 2;
    }
    modbee_mqtt_options_t o;
    memset(&o, 0, sizeof o);
    o.size = sizeof o;
    o.host = argv[1];
    o.port = (uint16_t)atoi(argv[2]);
    o.tls = 1;
    o.clean_start = 1;
    if (strcmp(argv[3], "ca") == 0 && argc >= 5) {
        o.ca_file = argv[4];
        if (argc >= 6) o.server_name = argv[5];
    } else if (strcmp(argv[3], "pin") == 0 && argc >= 5) {
        o.pin = argv[4];
    } else if (strcmp(argv[3], "system") != 0) {
        fprintf(stderr, "android-tls-probe: ca <file>, pin <sha256> or system\n");
        return 2;
    }
    struct probe p;
    memset(&p, 0, sizeof p);
    modbee_mqtt_callbacks_t c;
    memset(&c, 0, sizeof c);
    c.size = sizeof c;
    c.user = &p;
    c.on_connection = on_connection;
    c.on_published = on_published;
    c.on_message = on_message;
    int error = 0;
    modbee_mqtt_t* mqtt = modbee_mqtt_create(&o, &c, &error);
    if (mqtt == NULL) {
        printf("android-tls-probe: create refused: %s\n", modbee_mqtt_result_text(error));
        return 1;
    }
    printf("android-tls-probe: %s, %s:%s, %s\n", modbee_mqtt_version(), o.host, argv[2], argv[3]);
    modbee_mqtt_connect(mqtt);
    for (int i = 0; i < 200 && !p.up && !p.failed; i++) modbee_mqtt_poll(mqtt, 100);
    if (!p.up) {
        printf("android-tls-probe: not up: %s\n", p.failed ? p.why : "no answer in 20 s");
        modbee_mqtt_destroy(mqtt);
        return 1;
    }
    printf("android-tls-probe: up, the broker's key %s\n", modbee_mqtt_peer_fingerprint(mqtt));
    modbee_mqtt_subscribe(mqtt, "probe/#", 1);
    for (int i = 0; i < 10; i++) modbee_mqtt_poll(mqtt, 50);
    modbee_mqtt_publish(mqtt, "probe/android", (const uint8_t*)"hello", 5, 1, 0, NULL);
    for (int i = 0; i < 100 && !(p.acknowledged && p.received); i++) modbee_mqtt_poll(mqtt, 100);
    modbee_mqtt_disconnect(mqtt);
    for (int i = 0; i < 10; i++) modbee_mqtt_poll(mqtt, 50);
    modbee_mqtt_destroy(mqtt);
    printf("android-tls-probe: QoS 1 %s, own message %s\n", p.acknowledged ? "acknowledged" : "NOT acknowledged",
           p.received ? "back" : "NOT back");
    return p.acknowledged && p.received ? 0 : 1;
}
