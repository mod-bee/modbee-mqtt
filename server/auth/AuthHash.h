// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// Hashing for device logins. It lives in the library now -
// src/broker/MqttPasswordHash.h, namespace mq_auth - so a host program that
// runs one MqttBroker can check the same stored forms in its own onAuthorise
// hook. The server uses that one implementation under its old names:
//
//   "sha256$<salt>$<hash>"            a secret modbee GENERATED
//   "pbkdf2-sha256$<n>$<salt>$<hash>" a password a PERSON chose: 4096 rounds

#include "broker/MqttPasswordHash.h"

namespace auth {

using mq_auth::sha256;
using mq_auth::hmacSha256;
using mq_auth::pbkdf2Sha256;
using mq_auth::randomBytes;
using mq_auth::generateSecret;
using mq_auth::hashGenerated;
using mq_auth::hashChosen;
using mq_auth::verify;
using mq_auth::toHex;

} // namespace auth
