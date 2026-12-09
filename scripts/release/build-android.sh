#!/bin/sh
# ModBee MQTT.
#
# Licensed under the GNU Affero General Public License, Version 3, WITH
# ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
#
# THE ANDROID PACKAGE OF ONE ABI. Two ways in, one tarball:
#
#   lib/libmodbee_mqtt.so    the MQTT client (and a Sparkplug edge node) behind
#                            plain C (include/modbee_mqtt_c.h) - what an app
#                            loads from Dart (dart:ffi), Kotlin (JNA, or JNI of
#                            its own) or C. Exports only modbee_*; wolfSSL,
#                            built for a client alone, and libc++ are inside.
#   lib/libmodbee-mqtt.a     the whole C++ library - client, Sparkplug node and
#   lib/libwolfssl.a         host, typed layer, broker, bridge - with its headers
#   include/modbee/...       and wolfSSL's, and lib/cmake/modbee-mqtt for
#                            find_package(modbee-mqtt): ModBee::mqtt (C++) and
#                            ModBee::mqtt_c (the .so).
#
#   sh scripts/release/build-android.sh <arm64-v8a|armeabi-v7a|x86_64> [min-api]
#
# From the repository's root, on Linux, with ANDROID_NDK_HOME (or
# ANDROID_NDK_ROOT) the NDK (r27c), cmake, ninja, curl, autoconf, automake and
# libtool. Locally the toolchain is in Docker (docker/testing/android). With
# MODBEE_ANDROID_CACHE set, wolfSSL's download and builds are kept there.
#
# Leaves dist/modbee-mqtt-<version>-android-<abi>.tar.gz, and
# build-android-<abi>/ with the test programs (scripts/release/test-android.sh).
set -eu

abi=${1:-}
api=${2:-21}
case "$abi" in
    arm64-v8a) host=aarch64-linux-android clang=aarch64-linux-android ;;
    armeabi-v7a) host=arm-linux-androideabi clang=armv7a-linux-androideabi ;;
    x86_64) host=x86_64-linux-android clang=x86_64-linux-android ;;
    *) echo "build-android: give an ABI: arm64-v8a, armeabi-v7a or x86_64" >&2; exit 2 ;;
esac
ndk=${ANDROID_NDK_HOME:-${ANDROID_NDK_ROOT:-}}
[ -n "$ndk" ] && [ -f "$ndk/build/cmake/android.toolchain.cmake" ] || {
    echo "build-android: ANDROID_NDK_HOME is not an NDK" >&2; exit 1; }
version=$(sed -n 's/^ *VERSION \([0-9][0-9.]*\)$/\1/p' CMakeLists.txt | head -1)
[ -n "$version" ] || { echo "build-android: no VERSION in CMakeLists.txt" >&2; exit 1; }
name=modbee-mqtt-$version-android-$abi
root=$(pwd)
jobs=${MODBEE_JOBS:-$(nproc 2>/dev/null || echo 4)}
toolchain=$ndk/toolchains/llvm/prebuilt/linux-x86_64
build=$root/build-android-$abi
echo "build-android: $name (API $api)"

# --- wolfSSL: the broker image's release (docker/Dockerfile), twice.
WOLFSSL_VERSION=$(sed -n 's/^ARG WOLFSSL_VERSION=//p' docker/Dockerfile | head -1)
WOLFSSL_SHA256=$(sed -n 's/^ARG WOLFSSL_SHA256=//p' docker/Dockerfile | head -1)
[ -n "$WOLFSSL_VERSION" ] && [ -n "$WOLFSSL_SHA256" ] || {
    echo "build-android: no WOLFSSL_VERSION/WOLFSSL_SHA256 in docker/Dockerfile" >&2; exit 1; }
cache=${MODBEE_ANDROID_CACHE:-$build/cache}
mkdir -p "$cache"
cache=$(cd "$cache" && pwd)
tarball=$cache/wolfssl-$WOLFSSL_VERSION.tgz
if [ ! -f "$tarball" ] || ! echo "$WOLFSSL_SHA256  $tarball" | sha256sum -c - >/dev/null 2>&1; then
    curl -fsSL -o "$tarball.part" \
        "https://github.com/wolfSSL/wolfssl/archive/refs/tags/v$WOLFSSL_VERSION-stable.tar.gz"
    echo "$WOLFSSL_SHA256  $tarball.part" | sha256sum -c - >/dev/null || {
        echo "build-android: wolfSSL's download does not match its checksum" >&2; exit 1; }
    mv "$tarball.part" "$tarball"
fi

# wolfssl <kind> <extra CFLAGS> <configure options...>: built static, for
# size, into $wolfssl_prefix - once per ABI, API, kind and options (the
# prefix names all four, so a changed option builds anew).
wolfssl() {
    kind=$1 cflags=$2
    shift 2
    options=$(printf '%s %s' "$cflags" "$*" | sha256sum | cut -c1-12)
    prefix=$cache/wolfssl-$WOLFSSL_VERSION-$abi-$api-$kind-$options
    wolfssl_prefix=$prefix
    [ -f "$prefix/lib/libwolfssl.a" ] && return 0
    work=$cache/wolfssl-src-$abi-$kind
    rm -rf "$work" "$prefix"
    mkdir -p "$work"
    tar xzf "$tarball" -C "$work" --strip-components=1
    (
        cd "$work"
        ./autogen.sh >/dev/null 2>&1
        CC="$toolchain/bin/$clang$api-clang" AR="$toolchain/bin/llvm-ar" RANLIB="$toolchain/bin/llvm-ranlib" \
        CFLAGS="-Os -fPIC -ffunction-sections -fdata-sections $cflags" \
        ./configure --host="$host" --prefix="$prefix" --enable-static --disable-shared \
            --disable-examples --disable-crypttests --disable-benchmark "$@" >/dev/null
        make -j"$jobs" >/dev/null
        make install >/dev/null
    ) || { echo "build-android: wolfSSL ($kind) did not build" >&2; exit 1; }
    rm -rf "$work"
}

# FOR THE .so, WHAT A CLIENT NEEDS: TLS 1.2 and 1.3, ECDHE on P-256 and
# P-384, RSA and ECDSA certificates, AES-GCM and ChaCha20-Poly1305, SHA-2,
# X.509 verification and the system's CA store (/system/etc/security/cacerts).
# No DH, 3DES, AES-CBC, SHA-3, ML-KEM or X25519. The math in its small form,
# no assembly tables: a handshake costs a phone milliseconds either way, and
# the tables alone were 1.5 MB of a 2.6 MB library. ip-alt-name: a broker
# dialled by its address (a gateway on a LAN) is checked against its
# certificate's IP names - without it, every such connection with a CA failed
# verification. No server side, no session cache or tickets (the client does
# not resume) - a hundred kB of the .so. Certificate generation stays built:
# the client's sources compile against it, and nothing the .so calls reaches it.
wolfssl client \
    "-DNO_WOLFSSL_SERVER -DECC_USER_CURVES -DHAVE_ECC384 -DNO_SESSION_CACHE -DWOLFSSL_SP_SMALL -DWOLFSSL_ALT_NAMES" \
    --enable-opensslextra --enable-certgen --enable-certext \
    --enable-tls13 --enable-sni --enable-ip-alt-name --disable-session-ticket --disable-oldtls \
    --disable-dh --disable-des3 --disable-aescbc --disable-sha3 --disable-mlkem --disable-curve25519 \
    --enable-sp=yes --enable-sp-math-all
client=$wolfssl_prefix

# FOR THE C++ LIBRARY, EVERYTHING IT CAN DO: the broker image's options - a
# server side, minting its own identity, X25519, resumption - with the math
# in its small form, so an app that links only the client stays small too.
wolfssl full "-DWOLFSSL_SP_SMALL" \
    --enable-opensslall --enable-opensslextra \
    --enable-certgen --enable-certext --enable-keygen \
    --enable-tls13 --enable-session-ticket --enable-sni --enable-ip-alt-name --enable-curve25519 \
    --enable-sp=yes --enable-sp-math-all
full=$wolfssl_prefix

# --- The library, built twice: against each wolfSSL.
mkdir -p "$build"
configure() {
    tree=$1 prefix=$2
    shift 2
    cmake -S "$root" -B "$tree" -G Ninja \
        -DCMAKE_TOOLCHAIN_FILE="$ndk/build/cmake/android.toolchain.cmake" \
        -DANDROID_ABI="$abi" -DANDROID_PLATFORM="android-$api" -DANDROID_STL=c++_static \
        -DCMAKE_BUILD_TYPE=MinSizeRel \
        -DCMAKE_C_FLAGS="-ffunction-sections -fdata-sections" \
        -DCMAKE_CXX_FLAGS="-ffunction-sections -fdata-sections" \
        -DCMAKE_SHARED_LINKER_FLAGS="-Wl,-Map=$tree/libmodbee_mqtt.map" \
        -DCMAKE_EXE_LINKER_FLAGS="-Wl,--gc-sections" \
        -Dwolfssl_DIR="$prefix/lib/cmake/wolfssl" -DWOLFSSL_LIBRARY="$prefix/lib/libwolfssl.a" \
        -DMQTT_BUILD_SERVER=OFF -DMQTT_BUILD_CLI=OFF -DMQTT_BUILD_EXAMPLES=OFF -DMQTT_BUILD_DEV_TESTS=OFF \
        "$@" > "$tree.configure.txt"
    grep -q "wolfSSL found" "$tree.configure.txt" || {
        echo "build-android: wolfSSL was not found by the library's build" >&2; cat "$tree.configure.txt" >&2; exit 1; }
}
# The .so that ships: the C interface's own build of the client's sources,
# against the client's wolfSSL (tested on a device by the probe, over TLS).
configure "$build/client" "$client" -DMQTT_BUILD_TESTS=OFF -DMQTT_BUILD_C_API=ON
cmake --build "$build/client" -j "$jobs" --target modbee_mqtt_c
# The C++ library and every test, against the full one - the C interface's
# test serves TLS from a broker in its own process, which needs a server side.
configure "$build/full" "$full" -DMQTT_BUILD_TESTS=ON -DMQTT_BUILD_C_API=ON
cmake --build "$build/full" -j "$jobs"

so=$(find "$build/client" -name libmodbee_mqtt.so -type f | head -1)
archive=$(find "$build/full" -name libmodbee-mqtt.a -type f | head -1)
header=$root/c/modbee_mqtt_c.h
[ -n "$so" ] && [ -n "$archive" ] && [ -f "$header" ] || {
    echo "build-android: libmodbee_mqtt.so, libmodbee-mqtt.a or c/modbee_mqtt_c.h is missing" >&2; exit 1; }

# The probe: the .so loaded and driven as an app's own C would (test-android.sh).
"$toolchain/bin/$clang$api-clang" -Os -Wall -Wextra -I "$root/c" "$root/scripts/release/android-tls-probe.c" \
    -L "$(dirname "$so")" -lmodbee_mqtt -o "$build/client/android-tls-probe"

# --- What the .so needs and gives: the system's libraries only, and the C
# interface only.
needed=$("$toolchain/bin/llvm-readelf" -d "$so" | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p')
for lib in $needed; do
    case "$lib" in
        libc.so|libm.so|libdl.so|liblog.so) ;;
        *) echo "build-android: libmodbee_mqtt.so needs $lib - only the system's libraries are allowed" >&2; exit 1 ;;
    esac
done
others=$("$toolchain/bin/llvm-nm" -D --defined-only "$so" | awk '{print $NF}' | grep -v '^modbee_' || true)
[ -z "$others" ] || { echo "build-android: libmodbee_mqtt.so exports more than its C interface:" >&2;
    echo "$others" | head -20 >&2; exit 1; }

# --- The package.
stage=$build/package/$name
rm -rf "$build/package"
mkdir -p "$stage/lib/cmake/modbee-mqtt" "$stage/include/modbee"
"$toolchain/bin/llvm-strip" --strip-unneeded -o "$stage/lib/libmodbee_mqtt.so" "$so"
cp "$archive" "$stage/lib/libmodbee-mqtt.a"
cp "$full/lib/libwolfssl.a" "$stage/lib/libwolfssl.a"
"$toolchain/bin/llvm-strip" --strip-debug "$stage/lib/libmodbee-mqtt.a" "$stage/lib/libwolfssl.a"
cp "$header" "$stage/include/"
# The C++ headers as a CMake consumer includes them (include/modbee), and
# wolfSSL's beside them: the library's headers choose the TLS engine by what
# they can include, so a consumer must see the one it was built with.
(cd "$root/src" && find . -name '*.h' | while read -r h; do
    mkdir -p "$stage/include/modbee/$(dirname "$h")"
    cp "$h" "$stage/include/modbee/$h"
done)
cp -R "$full/include/wolfssl" "$stage/include/"
cat > "$stage/lib/cmake/modbee-mqtt/modbee-mqttConfig.cmake" <<EOF
# ModBee MQTT $version for Android ($abi, API $api and later).
#   find_package(modbee-mqtt CONFIG REQUIRED)   # with <package>/lib/cmake on CMAKE_PREFIX_PATH
#   ModBee::mqtt     the C++ library (static), wolfSSL with it
#   ModBee::mqtt_c   libmodbee_mqtt.so, the C interface
get_filename_component(_modbee_prefix "\${CMAKE_CURRENT_LIST_DIR}/../../.." ABSOLUTE)
if(NOT TARGET ModBee::wolfssl)
    add_library(ModBee::wolfssl STATIC IMPORTED)
    set_target_properties(ModBee::wolfssl PROPERTIES
        IMPORTED_LOCATION "\${_modbee_prefix}/lib/libwolfssl.a"
        INTERFACE_INCLUDE_DIRECTORIES "\${_modbee_prefix}/include")
endif()
if(NOT TARGET ModBee::mqtt)
    add_library(ModBee::mqtt STATIC IMPORTED)
    set_target_properties(ModBee::mqtt PROPERTIES
        IMPORTED_LOCATION "\${_modbee_prefix}/lib/libmodbee-mqtt.a"
        INTERFACE_INCLUDE_DIRECTORIES "\${_modbee_prefix}/include/modbee;\${_modbee_prefix}/include"
        INTERFACE_COMPILE_FEATURES cxx_std_14
        INTERFACE_LINK_LIBRARIES "ModBee::wolfssl;m")
endif()
if(NOT TARGET ModBee::mqtt_c)
    add_library(ModBee::mqtt_c SHARED IMPORTED)
    set_target_properties(ModBee::mqtt_c PROPERTIES
        IMPORTED_LOCATION "\${_modbee_prefix}/lib/libmodbee_mqtt.so"
        IMPORTED_SONAME "libmodbee_mqtt.so"
        INTERFACE_INCLUDE_DIRECTORIES "\${_modbee_prefix}/include")
endif()
unset(_modbee_prefix)
EOF
cat > "$stage/lib/cmake/modbee-mqtt/modbee-mqttConfigVersion.cmake" <<EOF
set(PACKAGE_VERSION "$version")
if(PACKAGE_FIND_VERSION VERSION_GREATER PACKAGE_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if(PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
EOF
cp "$root/LICENSE" "$stage/LICENSE"
for f in COPYING LICENSING; do
    tar xzf "$tarball" -O --wildcards "*/$f" > "$stage/wolfssl-$f" 2>/dev/null || rm -f "$stage/wolfssl-$f"
done
cat > "$stage/README.md" <<EOF
# ModBee MQTT $version for Android ($abi, API $api and later)

- \`lib/libmodbee_mqtt.so\` - the client behind the C interface in \`include/modbee_mqtt_c.h\`,
  with wolfSSL $WOLFSSL_VERSION (a client's) and libc++ inside: it needs only the system's own
  libraries. Put it in an app's \`jniLibs/$abi/\` and load it as \`modbee_mqtt\` - Dart
  \`DynamicLibrary.open('libmodbee_mqtt.so')\`, Kotlin through JNA or a JNI shim, C directly.
- \`lib/libmodbee-mqtt.a\`, \`lib/libwolfssl.a\`, \`include/modbee/\`, \`include/wolfssl/\` - the
  whole C++ library, for C++ and JNI code: \`find_package(modbee-mqtt)\` with this folder on
  \`CMAKE_PREFIX_PATH\`, then link \`ModBee::mqtt\` (or \`ModBee::mqtt_c\` for the .so).

The calls, the threads and what an app must do: https://github.com/mod-bee/modbee-mqtt/blob/main/docs/android.md

ModBee MQTT is under the GNU Affero General Public License, Version 3, with additional terms
(\`LICENSE\`); wolfSSL is under its own licence (\`wolfssl-COPYING\`, \`wolfssl-LICENSING\`).
EOF
mkdir -p "$root/dist"
tar czf "$root/dist/$name.tar.gz" -C "$build/package" "$name"
echo "build-android: dist/$name.tar.gz - libmodbee_mqtt.so $(wc -c < "$stage/lib/libmodbee_mqtt.so") bytes," \
     "libmodbee-mqtt.a $(wc -c < "$stage/lib/libmodbee-mqtt.a"), libwolfssl.a $(wc -c < "$stage/lib/libwolfssl.a")"
