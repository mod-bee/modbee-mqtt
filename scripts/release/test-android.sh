#!/bin/sh
# ModBee MQTT.
#
# Licensed under the GNU Affero General Public License, Version 3, WITH
# ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
#
# THE LIBRARY'S TESTS ON AN ANDROID DEVICE OR EMULATOR: what
# scripts/release/build-android.sh built for its ABI - the codec, a broker in
# the test's own process and a client against it over loopback, and the C
# interface (libmodbee_mqtt.so) as an app loads it - pushed to
# /data/local/tmp and run there, under bionic.
#
#   sh scripts/release/test-android.sh build-android-x86_64
#
# With adb connected to one device. Exit 0 when every test passed.
set -eu

build=${1:-}
[ -n "$build" ] && [ -d "$build" ] || { echo "test-android: give the build folder (build-android-<abi>)" >&2; exit 2; }
command -v adb >/dev/null || { echo "test-android: no adb" >&2; exit 2; }
dir=/data/local/tmp/modbee-tests
adb wait-for-device
adb shell "rm -rf $dir && mkdir -p $dir" >/dev/null

# The tests (build-android.sh's full tree), and the .so the C interface's
# test loads - that tree's own, beside them.
tests=$(find "$build" -path '*/full/test/*' -type f -name '*_tests' | sort)
[ -n "$tests" ] || { echo "test-android: no tests under $build" >&2; exit 2; }
for so in $(find "$build" -path '*/full/*' -type f -name 'libmodbee_mqtt.so'); do
    adb push "$so" "$dir/" >/dev/null
done

failed=0
for t in $tests; do
    name=$(basename "$t")
    adb push "$t" "$dir/$name" >/dev/null
    adb shell chmod 755 "$dir/$name"
    # adb's own exit status is the shell's only on newer devices: the code is
    # printed and read back instead.
    out=$(adb shell "cd $dir && LD_LIBRARY_PATH=$dir timeout 600 ./$name 2>&1; echo \"exit=\$?\"" | tr -d '\r')
    code=$(printf '%s\n' "$out" | sed -n 's/^exit=\([0-9]*\)$/\1/p' | tail -1)
    printf '%s\n' "$out" | grep -E 'FAIL|passed|failed|: OK|: FAILED' | tail -8
    if [ "$code" = 0 ]; then
        echo "test-android: $name passed"
    else
        echo "test-android: $name FAILED (exit ${code:-unknown})"
        printf '%s\n' "$out" | tail -40
        failed=1
    fi
done
# THE .so THAT SHIPS, OVER TLS, against a real broker - its wolfSSL, a
# client's only, to a server's certificate. In a folder of its own, beside
# nothing but the probe. Given where a broker is:
#   MODBEE_TEST_TLS="<host> <port>"   with MODBEE_TEST_TLS_CA (a PEM file here)
#                                     and/or MODBEE_TEST_TLS_PIN (the key's SHA-256)
#   MODBEE_TEST_TLS_SYSTEM="<host> <port>"   a broker with a public CA: the
#                                     device's own store (/system/etc/security/cacerts)
probe=$build/client/android-tls-probe
shipped=$(find "$build/client" -type f -name 'libmodbee_mqtt.so' | head -1)
run_probe() {
    out=$(adb shell "cd $dir/ship && LD_LIBRARY_PATH=$dir/ship ./android-tls-probe $*; echo \"exit=\$?\"" | tr -d '\r')
    printf '%s\n' "$out" | grep -v '^exit='
    if [ "$(printf '%s\n' "$out" | sed -n 's/^exit=\([0-9]*\)$/\1/p' | tail -1)" = 0 ]; then
        echo "test-android: TLS probe ($1 $3) passed"
    else
        echo "test-android: TLS probe ($1 $3) FAILED"
        failed=1
    fi
}
if [ -f "$probe" ] && [ -n "$shipped" ] && { [ -n "${MODBEE_TEST_TLS:-}" ] || [ -n "${MODBEE_TEST_TLS_SYSTEM:-}" ]; }; then
    adb shell "mkdir -p $dir/ship" >/dev/null
    adb push "$shipped" "$dir/ship/" >/dev/null
    adb push "$probe" "$dir/ship/android-tls-probe" >/dev/null
    adb shell chmod 755 "$dir/ship/android-tls-probe"
    if [ -n "${MODBEE_TEST_TLS:-}" ]; then
        set -- $MODBEE_TEST_TLS
        if [ -n "${MODBEE_TEST_TLS_CA:-}" ]; then
            adb push "$MODBEE_TEST_TLS_CA" "$dir/ship/ca.pem" >/dev/null
            run_probe "$1" "$2" ca "$dir/ship/ca.pem"
        fi
        [ -n "${MODBEE_TEST_TLS_PIN:-}" ] && run_probe "$1" "$2" pin "$MODBEE_TEST_TLS_PIN"
    fi
    if [ -n "${MODBEE_TEST_TLS_SYSTEM:-}" ]; then
        set -- $MODBEE_TEST_TLS_SYSTEM
        run_probe "$1" "$2" system
    fi
fi

adb shell "rm -rf $dir" >/dev/null || true
exit $failed
