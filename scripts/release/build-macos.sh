#!/bin/sh
# ModBee MQTT.
#
# Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
# SPDX-License-Identifier: AGPL-3.0-only
#
# THE macOS RELEASE BINARY: modbee as one file that needs nothing macOS does
# not have - the broker, the Kafka pipe, the Application API and every
# command. For the Mac it runs on (Apple silicon or Intel), macOS 12 and
# later. ci.yml runs it on every push (which keeps the packages cached for a
# release) and release.yml for the release; the same works on any Mac with
# Xcode's command-line tools and cmake:
#
#   VCPKG_DEFAULT_BINARY_CACHE=~/.cache/modbee-vcpkg sh scripts/release/build-macos.sh
#
# Leaves, in dist/:
#   modbee-mqtt-<version>-macos-<arch>            the binary
#   modbee-mqtt-<version>-macos-<arch>.cdx.json   its CycloneDX SBOM
#
# gRPC, protobuf, librdkafka and OpenSSL are built from source by vcpkg, at
# the version VCPKG_TAG pins (the Linux build's), so the packages a run built
# are the ones the next run asks for. Most of an hour the first time;
# VCPKG_DEFAULT_BINARY_CACHE keeps what was built.

set -eu

VCPKG_TAG=2026.10.16
VCPKG_ROOT=${VCPKG_ROOT:-$HOME/vcpkg-$VCPKG_TAG}
export VCPKG_DISABLE_METRICS=1

case "$(uname -m)" in
    x86_64) arch=x86_64 triplet=x64-osx-static-release ;;
    arm64) arch=arm64 triplet=arm64-osx-static-release ;;
    *) echo "build-macos: no release for $(uname -m)" >&2; exit 1 ;;
esac
test "$(uname -s)" = Darwin || { echo "build-macos: run this on a Mac" >&2; exit 1; }

version=$(sed -n 's/^ *VERSION \([0-9][0-9.]*\)$/\1/p' CMakeLists.txt | head -1)
test -n "$version" || { echo "build-macos: no VERSION in CMakeLists.txt" >&2; exit 1; }
name=modbee-mqtt-$version-macos-$arch
echo "build-macos: $name"

if [ ! -x "$VCPKG_ROOT/vcpkg" ]; then
    git clone --quiet --depth 1 --branch "$VCPKG_TAG" https://github.com/microsoft/vcpkg "$VCPKG_ROOT"
    "$VCPKG_ROOT/bootstrap-vcpkg.sh" -disableMetrics
fi
if [ -n "${VCPKG_DEFAULT_BINARY_CACHE:-}" ]; then mkdir -p "$VCPKG_DEFAULT_BINARY_CACHE"; fi

# shellcheck disable=SC2046 - the list is words on purpose
"$VCPKG_ROOT/vcpkg" install $(grep -v '^#' .github/vcpkg-packages.txt) \
    --overlay-triplets=.github/vcpkg-triplets --triplet "$triplet" --host-triplet "$triplet" \
    --clean-after-build

export MACOSX_DEPLOYMENT_TARGET=12.0
rm -rf build-release-macos
cmake -S . -B build-release-macos \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
    -DVCPKG_OVERLAY_TRIPLETS="$PWD/.github/vcpkg-triplets" \
    -DVCPKG_TARGET_TRIPLET="$triplet" -DVCPKG_HOST_TRIPLET="$triplet" \
    -DMQTT_BUILD_APP_API=ON -DMQTT_BUILD_EXAMPLES=OFF -DMQTT_BUILD_DEV_TESTS=OFF -DMQTT_BUILD_C_API=OFF \
    | tee build-release-macos.configure.txt
# Everything, or no release: a modbee without Kafka or the API would pass
# every test below and still not be what the release promises.
for part in 'librdkafka .* found' 'gRPC .* found' 'OpenSSL found'; do
    grep -q "$part" build-release-macos.configure.txt || { echo "build-macos: not found: $part" >&2; exit 1; }
done

cmake --build build-release-macos -j "$(sysctl -n hw.ncpu)"
ctest --test-dir build-release-macos --output-on-failure

binary=build-release-macos/cli/modbee-mqtt
# Stripped, then signed again ad hoc: Apple silicon runs no code without a
# signature, and stripping changes what the linker's one covered.
strip -x "$binary"
codesign --force --sign - "$binary"
codesign --verify "$binary"
"$binary" --version | tee build-release-macos.version.txt
for part in 'Kafka pipe: librdkafka.*ssl' 'sasl_scram' 'zstd' 'Application API: gRPC'; do
    grep -q "$part" build-release-macos.version.txt || { echo "build-macos: --version lacks: $part" >&2; exit 1; }
done
# One file: it needs only what every Mac has.
otool -L "$binary"
foreign=$(otool -L "$binary" | tail -n +2 | awk '{print $1}' | grep -v -E '^(/usr/lib/|/System/Library/)' || true)
test -z "$foreign" || { echo "build-macos: needs libraries macOS does not have: $foreign" >&2; exit 1; }

mkdir -p dist
cp "$binary" "dist/$name"
python3 scripts/release/sbom.py --installed "$VCPKG_ROOT/installed/$triplet" --version "$version" \
    --platform "macos-$arch" --out "dist/$name.cdx.json"
ls -l dist
