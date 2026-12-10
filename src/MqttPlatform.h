// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.
//
// Deliberately no SPDX-License-Identifier: the additional terms mean this is
// not plain AGPL-3.0, and stamping that identifier on it would tell automated
// tooling the opposite of what LICENSE says.

#pragma once

// =============================================================================
// PLATFORM
// =============================================================================
//
// The only file in the library that knows whether it is on an Arduino or a
// host. Everything above it asks for the time and yields; nothing above it
// includes a platform header.
//
// Two things are settled here and they are settled once: how wide a time value
// is, and where it comes from.

#include <stdint.h>
#include <stddef.h>

#if defined(ARDUINO)
    #define MQTT_PLATFORM_ARDUINO 1
#else
    #define MQTT_PLATFORM_HOST 1
#endif

// --- Time ---

// Fixed at 32 bits on every target.
//
// `unsigned long` is 32-bit on ESP32 and MSVC but 64-bit on Linux and macOS,
// so a library that used it would roll over after 49.7 days on the board and
// never on the host that tests it. Pinning the width keeps every timeout
// calculation identical everywhere, which means a rollover defect shows up on
// every target or on none - and the one that shows up nowhere is the one that
// takes a plant down in seven weeks.
typedef uint32_t mq_time_t;

// Milliseconds since start. Wraps about every 49.7 days.
mq_time_t mq_millis();

// Microseconds since start. Wraps about every 71.6 minutes.
//
// That wrap is short enough to hit in an afternoon, so every subtraction on
// this clock goes through mq_elapsed() below.
mq_time_t mq_micros();

// --- UTC, which is a different question from elapsed time ---
//
// Milliseconds since 1970-01-01 UTC, or ZERO where the platform has no such
// clock.
//
// mq_millis() above is monotonic from an arbitrary zero - correct for every
// deadline in this library and useless as a date. Some payload formats need a
// real one: Sparkplug's [tck-id-payloads-timestamp-in-UTC] requires every
// message's timestamp to be UTC, and a boot-relative counter there is wrong by
// however long the device has been running.
//
// ZERO IS AN HONEST ANSWER, and the reason this is not just "the time". An
// ESP32 with no RTC and no NTP knows only how long it has been on; returning a
// made-up date would be worse than saying nothing, because a layer above can
// be given the epoch from somewhere else - an NTP block, a value the SCADA
// system wrote down - and cannot correct a number it was told was real.
//
// This is here rather than behind a guard in the layer that needs it because
// R9 is right: a platform's habits belong in the platform layer, and a wall
// clock is a platform capability like any other.
//
// ON A BOARD THAT KEEPS A SYSTEM CLOCK - ESP32, ESP8266, RP2040 - this is that
// clock, once something has set it: lwIP's SNTP client, settimeofday() from a
// modem's network time, an RTC read at start-up. Until then those boards count
// from boot like any other, and a reading before 2024 is answered as zero
// rather than passed off as a date in 1970. Every other board answers zero.
uint64_t mq_epochMillis();

// Set the platform's wall clock, milliseconds since 1970-01-01 UTC. True where
// the platform has a clock this library may set - the boards named above. A
// host answers false: its clock belongs to the operating system and its time
// service, and a program running as a service has no business stepping it.
bool mq_setEpochMillis(uint64_t millisecondsSinceEpoch);

// --- Large tables ---
//
// For the few tables that grow with an application rather than with the
// library - a Sparkplug node's metric registry and its birth certificate. On an
// ESP32 with PSRAM these PREFER the external RAM, whatever their size, so a
// hundred-metric node costs the internal heap nothing; anywhere else, and when
// the external RAM is full, they are malloc(). Null when there is no memory -
// never an exception, because a board core builds without them.
void* mq_allocLarge(size_t bytes);
void mq_freeLarge(void* pointer);

// Whether this target has memory to spare for large tables: external RAM on a
// board, always on a host. What a capacity limit that must stay small on a
// small board asks before allowing more.
bool mq_hasLargeMemory();

// How long has passed between two readings of the same clock.
//
// Unsigned arithmetic wraps, so this is correct across the rollover for any
// interval shorter than the clock's full range. Prefer it over a bare
// subtraction everywhere: writing it this way says the wrap was considered.
inline mq_time_t mq_elapsed(mq_time_t since, mq_time_t now) {
    return (mq_time_t)(now - since);
}

// How old a stamp is at `now`, when the stamp may have been taken a moment
// AFTER `now` was read: a pass reads the clock once, and the work it does
// next (accepting a connection, queueing a message, reading a packet) stamps
// with a fresh reading. mq_elapsed() reads such a stamp as 49 days old - a
// connection accepted a millisecond after the pass began was closed for not
// sending its CONNECT in time. A stamp up to a minute ahead of `now` is that,
// and is no age at all; every other age reads as mq_elapsed() gives it.
static const mq_time_t MQ_AHEAD_SLACK_MS = 60000u;
inline mq_time_t mq_age(mq_time_t stamp, mq_time_t now) {
    const mq_time_t elapsed = mq_elapsed(stamp, now);
    return elapsed > (mq_time_t)(0u - MQ_AHEAD_SLACK_MS) ? 0 : elapsed;
}

// Whether a deadline is still ahead of us.
//
// Half the range is treated as the future and half as the past, which is the
// only test that works on a clock that wraps. A plain `now < deadline` reads a
// deadline just past the wrap as long expired and fires everything at once.
inline bool mq_isFuture(mq_time_t now, mq_time_t deadline) {
    const mq_time_t remaining = mq_elapsed(now, deadline);
    return remaining != 0 && remaining < 0x80000000u;
}

// THE LONGEST AGE A REMEMBERED TIMESTAMP IS ALLOWED TO REACH: 2^30 ms, about
// twelve days. mq_elapsed() is exact up to 49.7 days and then starts again
// from zero - so a value last heard from fifty days ago reads as heard a
// moment ago, and a dead sensor looks fresh for a minute every seven weeks.
// Anything that keeps a "last heard" time for a reader to ask about holds it
// no older than this, from its poll: see mq_ageCeiling() below.
static const mq_time_t MQ_AGE_CEILING_MS = 0x40000000u;

// Keep `stamp` no further behind `now` than MQ_AGE_CEILING_MS. Once there it
// stays there, so its age reads as "at least twelve days" for ever instead of
// wrapping round to young again.
inline void mq_ageCeiling(mq_time_t& stamp, mq_time_t now) {
    if (mq_elapsed(stamp, now) > MQ_AGE_CEILING_MS) stamp = (mq_time_t)(now - MQ_AGE_CEILING_MS);
}

// --- Clock source ---

// The clock is replaceable, for two reasons.
//
// PORTING. A target this library has never seen supplies its own two functions
// and needs no #ifdef here.
//
// TESTING. A test drives time by hand, so a keepalive interval or a session
// expiry measured in hours costs no wall clock, and so the 49.7 day rollover
// can be exercised in milliseconds rather than never being exercised at all.
typedef mq_time_t (*mq_clock_fn)();

// Either argument may be null, which restores the platform clock for that one.
//
// A replacement must be monotonic within its width and must WRAP rather than
// saturate, matching the platform clocks it stands in for. A source that
// saturates makes mq_elapsed() return a constant and every timeout stops.
void mq_setClockSource(mq_clock_fn millisSource, mq_clock_fn microsSource);

void mq_resetClockSource();

// --- Yielding ---

// Give the rest of the system a turn.
//
// Called where the library would otherwise spin without making progress. There
// is exactly one such place - MqttBroker::end(), draining every connection's
// last DISCONNECT before the sockets close - and it is a bounded shutdown
// loop, not a steady-state one.
//
// IT IS NOT THE PARTIAL-WRITE PATH, though this comment used to say it was.
// MqttLink::serviceTransmit() does not retry until the medium has room: a
// write that takes nothing RETURNS, and the rest goes out on the next poll
// from the cursor where it stopped. Nothing in the send path spins, so nothing
// in the send path yields - and it must not, because yield() on an ESP8266
// runs the WiFi stack and calling it per successful write would cost more than
// it could ever save.
//
// On Arduino this is the core's own yield(), which feeds the watchdog and runs
// the network stack on an ESP8266. Without it, a full transmit buffer on that
// part is a reset rather than a wait.
void mq_yield();
