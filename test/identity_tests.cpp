// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

// MqttIdentity ON DISK: saveFiles() writes each file whole (a temporary,
// flushed and renamed over it), the key created owner-only from the start;
// a key protected by a password is refused with a clear error - never asked
// for on a terminal - and loadOrGenerate() does not replace it. reissue()
// makes a new certificate for the key already held: the fingerprint stays,
// the names and the serial are new, and a failure keeps the old one.

#include "Check.h"
#include "ModBeeMqtt.h"

#include <chrono>
#include <ctime>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

using check::equal;
using check::ok;
using check::section;

#if MQTT_TLS_AVAILABLE

#include "transport/MqttCertificate.h"
#include "transport/MqttIdentity.h"
#include "transport/MqttTlsSupport.h"   // either engine's X509 and BIO, for the serial
#if MQTT_TLS_ENGINE_OPENSSL
#include <openssl/evp.h>
#include <openssl/pem.h>
#endif
#if !defined(_WIN32)
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace fs = std::filesystem;

namespace {

struct Directory {
    fs::path path;
    Directory() {
        path = fs::temp_directory_path() /
               ("modbee-identity-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        fs::create_directories(path);
    }
    ~Directory() {
        std::error_code ignored;
        fs::remove_all(path, ignored);
    }
};

std::string readAll(const fs::path& path) {
    std::ifstream file(path, std::ios::binary);
    return std::string((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
}

void writeAll(const fs::path& path, const std::string& data) {
    std::ofstream file(path, std::ios::binary | std::ios::trunc);
    file << data;
}

#if !defined(_WIN32)
unsigned modeOf(const fs::path& path) {
    struct stat st;
    return stat(path.c_str(), &st) == 0 ? (unsigned)(st.st_mode & 0777) : 0xFFFFu;
}
#endif

void savedWhole() {
    section("saveFiles: whole files, the key owner-only from the start");
    Directory dir;
    const fs::path cert = dir.path / "cert.pem", key = dir.path / "key.pem";
    MqttIdentity identity;
    ok(identity.generate(), "an identity is made");
#if !defined(_WIN32)
    // With no umask to narrow it, what the file is created with is what it has.
    const mode_t before = umask(0);
#endif
    const bool saved = identity.saveFiles(cert.string().c_str(), key.string().c_str());
#if !defined(_WIN32)
    umask(before);
#endif
    ok(saved, "it is written");
    ok(readAll(cert) == identity.certificatePem() && readAll(key) == identity.privateKeyPem(),
       "  both files hold exactly what was made");
    ok(!fs::exists(dir.path / "cert.pem.tmp") && !fs::exists(dir.path / "key.pem.tmp"), "  no temporary left");
#if !defined(_WIN32)
    equal<unsigned>("  the key is 0600 even with umask 0", modeOf(key), 0600);
    equal<unsigned>("  the certificate is 0644", modeOf(cert), 0644);
#endif
    MqttIdentity again;
    ok(again.loadFiles(cert.string().c_str(), key.string().c_str()) &&
           again.fingerprint() == identity.fingerprint(),
       "  read back: the same fingerprint");

    // Over files already there: a key someone left readable to all, and a
    // stale temporary that is a link to a file that must not be written.
    MqttIdentity next;
    next.generate();
#if !defined(_WIN32)
    fs::permissions(key, fs::perms::owner_read | fs::perms::owner_write | fs::perms::group_read |
                             fs::perms::others_read);
    const fs::path victim = dir.path / "victim.txt";
    writeAll(victim, "untouched");
    fs::create_symlink(victim, dir.path / "key.pem.tmp");
#endif
    ok(next.saveFiles(cert.string().c_str(), key.string().c_str()), "a new identity is written over the old");
    ok(readAll(key) == next.privateKeyPem() && readAll(cert) == next.certificatePem(), "  the new pair is there");
#if !defined(_WIN32)
    equal<unsigned>("  the key is owner-only again", modeOf(key), 0600);
    ok(readAll(victim) == "untouched", "  a link left at the temporary's name is not written through");
#endif

    // Where it cannot write: false, said, and the files there are untouched.
    const fs::path nowhere = dir.path / "missing" / "cert.pem";
    ok(!next.saveFiles(nowhere.string().c_str(), (dir.path / "missing" / "key.pem").string().c_str()),
       "a directory that is not there is refused");
    ok(!next.lastError().empty(), "  with a reason: " + next.lastError());
    MqttIdentity none;
    ok(!none.saveFiles(cert.string().c_str(), key.string().c_str()) && !none.lastError().empty(),
       "nothing to write is refused, with a reason");
    ok(readAll(key) == next.privateKeyPem(), "  and the key there is untouched");
}

// The certificate's serial as hexadecimal, or "" if it will not parse.
std::string serialOf(const std::string& pem) {
    BIO* bio = BIO_new_mem_buf(pem.data(), (int)pem.size());
    X509* cert = bio ? PEM_read_bio_X509(bio, nullptr, nullptr, nullptr) : nullptr;
    if (bio) BIO_free(bio);
    if (cert == nullptr) return std::string();
    std::string out;
    BIGNUM* number = ASN1_INTEGER_to_BN(X509_get_serialNumber(cert), nullptr);
    char* hex = number ? BN_bn2hex(number) : nullptr;
    if (hex) out = hex;
    OPENSSL_free(hex);
    BN_free(number);
    X509_free(cert);
    return out;
}

MqttCertificateFacts factsOf(const std::string& pem) {
    MqttCertificateFacts facts;
    std::string error;
    mqttReadCertificate(pem.c_str(), facts, error);
    return facts;
}

// ": <lastError()>", or nothing when there is none.
std::string reason(const MqttIdentity& identity) {
    return identity.lastError().empty() ? std::string() : ": " + identity.lastError();
}

// The identity's key as SEC1 ("EC PRIVATE KEY"), the form other tools write.
std::string sec1Of(const MqttIdentity& identity) {
    BIO* in = BIO_new_mem_buf(identity.privateKeyPem().data(), (int)identity.privateKeyPem().size());
    EVP_PKEY* key = in ? PEM_read_bio_PrivateKey(in, nullptr, nullptr, nullptr) : nullptr;
    if (in) BIO_free(in);
    std::string pem;
    BIO* out = BIO_new(BIO_s_mem());
#if MQTT_TLS_ENGINE_OPENSSL
    // OpenSSL 3 writes a key's own traditional form without the EC_KEY calls
    // it has deprecated.
    const bool wrote = key && out &&
                       PEM_write_bio_PrivateKey_traditional(out, key, nullptr, nullptr, 0, nullptr, nullptr) == 1;
#else
    EC_KEY* ec = key ? EVP_PKEY_get1_EC_KEY(key) : nullptr;
    const bool wrote = ec && out && PEM_write_bio_ECPrivateKey(out, ec, nullptr, nullptr, 0, nullptr, nullptr) == 1;
    EC_KEY_free(ec);
#endif
    if (wrote) {
        char* data = nullptr;
        const long length = BIO_get_mem_data(out, &data);
        if (data && length > 0) pem.assign(data, (size_t)length);
    }
    if (out) BIO_free(out);
    EVP_PKEY_free(key);
    return pem;
}

bool names(const MqttCertificateFacts& facts, const std::string& name) {
    for (const std::string& each : facts.names) {
        if (each == name) return true;
    }
    return false;
}

void reissued() {
    section("reissue: a new certificate for the same key");
    MqttIdentity identity;
    identity.setCommonName("device-a");
    identity.setSubjectAltNames("DNS:old.local,IP:10.0.0.10");
    ok(identity.generate(), "an identity is made");
    const std::string fingerprint = identity.fingerprint();
    const std::string certificate = identity.certificatePem();
    const std::string key = identity.privateKeyPem();
    const std::string serial = serialOf(certificate);
    ok(!serial.empty(), "  its serial reads: " + serial);
    ok(names(factsOf(certificate), "DNS:old.local") && names(factsOf(certificate), "IP:10.0.0.10"),
       "  it carries the first names");

    identity.setCommonName("device-b");
    identity.setSubjectAltNames("DNS:new.local,IP:10.0.0.20");
    ok(identity.reissue(), "reissued with new names" + reason(identity));
    ok(identity.valid(), "  still an identity");
    ok(identity.fingerprint() == fingerprint, "  the fingerprint is the same: " + identity.fingerprint());
    ok(identity.privateKeyPem() == key, "  the key is the same");
    ok(identity.certificatePem() != certificate, "  the certificate is new");
    const std::string newSerial = serialOf(identity.certificatePem());
    ok(!newSerial.empty() && newSerial != serial, "  with a new serial: " + newSerial);
    ok(mqttKeyFingerprint(identity.certificatePem().c_str()) == fingerprint,
       "  the certificate's key gives the same fingerprint");
    std::string error;
    ok(mqttCertificateMatchesKey(identity.certificatePem().c_str(), identity.privateKeyPem().c_str(), error),
       "  the key matches it" + (error.empty() ? std::string() : ": " + error));

    const MqttCertificateFacts facts = factsOf(identity.certificatePem());
    ok(facts.commonName == "device-b", "  the new common name: " + facts.commonName);
    ok(names(facts, "DNS:new.local") && names(facts, "IP:10.0.0.20"), "  the new names are in it");
    ok(!names(facts, "DNS:old.local") && !names(facts, "IP:10.0.0.10"), "  the old names are gone");
    ok(facts.notAfterSeconds > (int64_t)std::time(nullptr) + 3600LL * 24 * 3000, "  valid for years, as generate()");

    ok(identity.reissue(30), "reissued again, for 30 days");
    const MqttCertificateFacts shortLived = factsOf(identity.certificatePem());
    ok(shortLived.notAfterSeconds < (int64_t)std::time(nullptr) + 3600LL * 24 * 31, "  valid for 30 days");
    ok(identity.fingerprint() == fingerprint, "  and the fingerprint still has not moved");
}

void reissuedAfterLoad() {
    section("reissue after load(): the key it was given");
    MqttIdentity made;
    made.setSubjectAltNames("DNS:before.local");
    ok(made.generate(), "an identity is made elsewhere");

    MqttIdentity loaded;
    ok(loaded.load(made.certificatePem().c_str(), made.privateKeyPem().c_str()), "it is loaded from PEM");
    loaded.setSubjectAltNames("DNS:after.local,IP:192.168.1.5");
    ok(loaded.reissue(), "reissued" + reason(loaded));
    ok(loaded.fingerprint() == made.fingerprint(), "  the fingerprint is the one it was loaded with");
    ok(loaded.certificatePem() != made.certificatePem(), "  the certificate is new");
    const MqttCertificateFacts facts = factsOf(loaded.certificatePem());
    ok(names(facts, "DNS:after.local") && names(facts, "IP:192.168.1.5") && !names(facts, "DNS:before.local"),
       "  with the new names and not the old");

    // A key in SEC1 form, as other tools write it, is read the same way.
    const std::string sec1 = sec1Of(made);
    ok(sec1.find("BEGIN EC PRIVATE KEY") != std::string::npos, "the key is rewritten as SEC1 for the test");
    MqttIdentity fromSec1;
    ok(fromSec1.load(made.certificatePem().c_str(), sec1.c_str()), "  it loads");
    fromSec1.setSubjectAltNames("DNS:sec1.local");
    ok(fromSec1.reissue() && fromSec1.fingerprint() == made.fingerprint() &&
           names(factsOf(fromSec1.certificatePem()), "DNS:sec1.local"),
       "  reissued for that key" + reason(fromSec1));

    // What a device does with it: write it down, and find it again at the
    // next start - the same key, the new names.
    Directory dir;
    const fs::path cert = dir.path / "cert.pem", key = dir.path / "key.pem";
    ok(made.saveFiles(cert.string().c_str(), key.string().c_str()), "the first pair is written");
    MqttIdentity device;
    device.setSubjectAltNames("DNS:after.local");
    ok(device.loadFiles(cert.string().c_str(), key.string().c_str()) && device.reissue() &&
           device.saveFiles(cert.string().c_str(), key.string().c_str()),
       "loaded from files, reissued, written back");
    MqttIdentity restarted;
    ok(restarted.loadFiles(cert.string().c_str(), key.string().c_str()), "read at the next start");
    ok(restarted.fingerprint() == made.fingerprint(), "  the same fingerprint");
    ok(names(factsOf(restarted.certificatePem()), "DNS:after.local"), "  and the new name");
}

void reissueRefused() {
    section("reissue refused: nothing held is lost");
    MqttIdentity none;
    ok(!none.reissue(), "with no identity it is refused");
    ok(!none.lastError().empty(), "  with a reason: " + none.lastError());
    ok(!none.valid() && none.fingerprint().empty(), "  and there is still none");

    MqttIdentity identity;
    identity.setSubjectAltNames("DNS:kept.local");
    ok(identity.generate(), "an identity is made");
    const std::string certificate = identity.certificatePem();
    const std::string fingerprint = identity.fingerprint();
    identity.setSubjectAltNames("BOGUS:nothing");
    ok(!identity.reissue(), "names that cannot be encoded are refused");
    ok(!identity.lastError().empty(), "  with a reason: " + identity.lastError());
    ok(identity.valid() && identity.certificatePem() == certificate && identity.fingerprint() == fingerprint,
       "  and the old certificate is still the one held");

    identity.setSubjectAltNames("DNS:kept.local,DNS:also.local");
    ok(identity.reissue() && identity.fingerprint() == fingerprint &&
           names(factsOf(identity.certificatePem()), "DNS:also.local"),
       "a reissue after the refused one works");
}

#if MQTT_TLS_ENGINE_OPENSSL
// The identity's key, as PEM under a password.
std::string withPassword(const MqttIdentity& identity) {
    BIO* in = BIO_new_mem_buf(identity.privateKeyPem().data(), (int)identity.privateKeyPem().size());
    EVP_PKEY* key = PEM_read_bio_PrivateKey(in, nullptr, nullptr, nullptr);
    BIO_free(in);
    BIO* out = BIO_new(BIO_s_mem());
    PEM_write_bio_PrivateKey(out, key, EVP_aes_256_cbc(), (unsigned char*)"secret", 6, nullptr, nullptr);
    char* data = nullptr;
    const long length = BIO_get_mem_data(out, &data);
    std::string pem(data, (size_t)length);
    BIO_free(out);
    EVP_PKEY_free(key);
    return pem;
}

void passwordKey() {
    section("a key protected by a password: refused, never asked for");
    Directory dir;
    const fs::path cert = dir.path / "cert.pem", key = dir.path / "key.pem";
    MqttIdentity made;
    made.generate();
    const std::string locked = withPassword(made);
    ok(locked.find("ENCRYPTED") != std::string::npos, "a key under a password is made for the test");
    writeAll(cert, made.certificatePem());
    writeAll(key, locked);

    MqttIdentity fromText;
    ok(!fromText.load(made.certificatePem().c_str(), locked.c_str()), "load() refuses it");
    ok(fromText.lastError().find("protected by a password") != std::string::npos,
       "  and says why: " + fromText.lastError());
    MqttIdentity fromFiles;
    ok(!fromFiles.loadFiles(cert.string().c_str(), key.string().c_str()), "loadFiles() refuses it");
    ok(fromFiles.lastError().find("protected by a password") != std::string::npos &&
           fromFiles.lastError().find(key.string()) != std::string::npos,
       "  and names the file: " + fromFiles.lastError());
    MqttIdentity started;
    ok(!started.loadOrGenerate(cert.string().c_str(), key.string().c_str()), "loadOrGenerate() fails over it");
    ok(readAll(key) == locked && readAll(cert) == made.certificatePem(), "  and does not replace that key");
    ok(started.lastError().find("protected by a password") != std::string::npos, "  saying why");

    // An ordinary key still loads after one that was refused.
    writeAll(key, made.privateKeyPem());
    ok(started.loadOrGenerate(cert.string().c_str(), key.string().c_str()) &&
           started.fingerprint() == made.fingerprint(),
       "the same files without the password load as before");

    MqttTlsListener listener;
    listener.useCertificateFile(cert.string().c_str(), key.string().c_str());
    writeAll(key, locked);
    listener.configure("127.0.0.1", 0, 1);
    ok(!listener.begin(), "a TLS listener given that key file does not start (and asks nothing)");
    ok(listener.lastError().find("private key") != std::string::npos, "  for its key: " + listener.lastError());
}
#endif

} // namespace

int main() {
    savedWhole();
    reissued();
    reissuedAfterLoad();
    reissueRefused();
#if MQTT_TLS_ENGINE_OPENSSL
    passwordKey();
#endif
    return check::report("identity_tests");
}

#else

int main() {
    std::printf("identity_tests: no TLS engine, nothing to test\n");
    return 0;
}

#endif
