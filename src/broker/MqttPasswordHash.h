// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

#ifndef MODBEE_MQTT_PASSWORD_HASH_H
#define MODBEE_MQTT_PASSWORD_HASH_H

// =============================================================================
// PASSWORDS KEPT AS HASHES (host only)
// =============================================================================
//
// A program that runs an MqttBroker and keeps its users' passwords on its own
// disk - a PLC, a gateway - keeps them hashed, and checks a CONNECT's password
// against the hash in its own onAuthorise() hook:
//
//   stored = mq_auth::hashChosen("the password");   // once, when it is set
//   ...
//   bool hook(void* context, const MqttBrokerRequest& request, uint8_t& reasonCode) {
//       if (request.action != MqttBrokerAction::Connect) return true;
//       const std::string* hash = lookUp(request.userName);   // the program's own table
//       if (hash && mq_auth::verify(*hash, request.password.data, request.password.length)) return true;
//       reasonCode = MQ_REASON_BAD_USER_NAME_OR_PASSWORD;
//       return false;
//   }
//
// The server tier (server/auth) uses this same code: one implementation, one
// stored form, so a hash made by either is checked by the other.
//
// SHA-256, HMAC-SHA256 and PBKDF2-HMAC-SHA256 written here, small and
// dependency-free, so it builds the same with or without a TLS engine. Two
// stored forms:
//
//   "sha256$<salt>$<hash>"            a secret a program GENERATED: 32 random
//                                     characters cannot be guessed, so one
//                                     salted SHA-256 protects it fully - and a
//                                     million reconnects cost seconds
//   "pbkdf2-sha256$<n>$<salt>$<hash>" a password a PERSON chose: n rounds of
//                                     PBKDF2 (4096 by default), so each guess
//                                     costs what n hashes do
//
// Salt (16 random bytes) and hash (32 bytes) are lowercase hex. verify()
// runs over the whole value whatever the offered password is, so it takes the
// same time right or wrong; it refuses a form it does not know, and more than
// 10,000,000 rounds.
//
// Random bytes come from the operating system: getrandom() on Linux,
// arc4random_buf() on Android, macOS and the BSDs, rand_s() on Windows.
//
// A board compiles none of it (MQTT_PLATFORM_HOST); a host program that never
// calls it pays nothing - the linker drops it.

#include "../MqttPlatform.h"

#if defined(MQTT_PLATFORM_HOST)

#include <stddef.h>
#include <stdint.h>
#include <string>

namespace mq_auth {

void sha256(const uint8_t* data, size_t length, uint8_t out[32]);
void hmacSha256(const uint8_t* key, size_t keyLength, const uint8_t* data, size_t length,
                uint8_t out[32]);
// RFC 8018 section 5.2.
void pbkdf2Sha256(const uint8_t* password, size_t passwordLength, const uint8_t* salt,
                  size_t saltLength, uint32_t iterations, uint8_t* out, size_t outLength);

// From the operating system. False only if it would not give any.
bool randomBytes(uint8_t* out, size_t length);

// A secret for a device or a provisioning key: `length` characters from
// [A-Za-z0-9], every one uniformly random.
std::string generateSecret(size_t length = 32);

// The stored forms above. Empty if the operating system gave no random bytes
// for the salt.
std::string hashGenerated(const std::string& secret);
std::string hashChosen(const std::string& password, uint32_t iterations = 4096);

// True when `offered` is the password `stored` was made from.
bool verify(const std::string& stored, const uint8_t* offered, size_t offeredLength);
inline bool verify(const std::string& stored, const std::string& offered) {
    return verify(stored, (const uint8_t*)offered.data(), offered.size());
}

std::string toHex(const uint8_t* data, size_t length);

} // namespace mq_auth

#endif // MQTT_PLATFORM_HOST
#endif // MODBEE_MQTT_PASSWORD_HASH_H
