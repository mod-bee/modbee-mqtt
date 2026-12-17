// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

// MqttIdentity ON DISK: saveFiles() writes each file whole (a temporary,
// flushed and renamed over it), the key created owner-only from the start;
// a key protected by a password is refused with a clear error - never asked
// for on a terminal - and loadOrGenerate() does not replace it.

#include "Check.h"
#include "ModBeeMqtt.h"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

using check::equal;
using check::ok;
using check::section;

#if MQTT_TLS_AVAILABLE

#include "transport/MqttIdentity.h"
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
