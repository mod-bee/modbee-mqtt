// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "WakeSignal.h"

#if defined(__linux__)

#include <sys/eventfd.h>
#include <unistd.h>

#include <cstdint>

bool WakeSignal::open() {
    close();
    _handle = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    return _handle >= 0;
}

void WakeSignal::close() {
    if (_handle >= 0) ::close(_handle);
    _handle = -1;
    _pending.store(false);
}

void WakeSignal::raise() {
    const uint64_t one = 1;
    const ssize_t ignored = ::write(_handle, &one, sizeof one);
    (void)ignored;
}

bool WakeSignal::consume() {
    uint64_t counter = 0;
    return ::read(_handle, &counter, sizeof counter) == (ssize_t)sizeof counter;   // non-blocking
}

#else

#include "transport/MqttSocketSupport.h"

#include <cstring>

bool WakeSignal::open() {
    close();
    mq_socket::ensureWinsock();
    const int s = (int)::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (s < 0) return false;
    sockaddr_in at;
    std::memset(&at, 0, sizeof at);
    at.sin_family = AF_INET;
    at.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    at.sin_port = 0;
    socklen_t length = sizeof at;
    // Bound to an ephemeral loopback port, and connected to itself: a datagram
    // sent is a datagram this same socket reads.
    if (::bind(s, (sockaddr*)&at, sizeof at) != 0 || ::getsockname(s, (sockaddr*)&at, &length) != 0 ||
        ::connect(s, (sockaddr*)&at, sizeof at) != 0 || !mq_socket::setNonBlocking(s)) {
        MQ_CLOSE(s);
        return false;
    }
    _handle = s;
    return true;
}

void WakeSignal::close() {
    if (_handle >= 0) MQ_CLOSE(_handle);
    _handle = -1;
    _pending.store(false);
}

void WakeSignal::raise() {
    const char one = 1;
    ::send(_handle, &one, 1, 0);
}

bool WakeSignal::consume() {
    char discard[64];
    bool signalled = false;
    while (::recv(_handle, discard, (int)sizeof discard, 0) > 0) signalled = true;
    return signalled;
}

#endif

// A SYSTEM CALL ONLY WHEN IT CHANGES SOMETHING. Every shard, and every part of
// the server with work for one, signals and drains its descriptor each pass;
// a write to one already signalled, and a read of one not, were two system
// calls in three on a busy server - a failed read() each pass of every shard.
// `_pending` says whether the descriptor holds a signal: signal() writes only
// if it did not, drain() reads only if it does.
//
// No signal is lost. drain() reads the descriptor and then clears `_pending`
// with an exchange: one signal() racing it either finds `_pending` still set
// (and its work was posted before - the exchange reading its write makes that
// work visible to whoever drained) or finds it clear and writes again.
void WakeSignal::signal() {
    if (_pending.exchange(true, std::memory_order_acq_rel)) return;
    raise();
}

//
// A descriptor written outside signal() is read every time: `_pending` knows
// nothing of those writes, and one left unread keeps the shard from sleeping
// while the work it announced waits for a timer.
bool WakeSignal::drain() {
    const bool outside = _outside.load(std::memory_order_relaxed);
    if (!outside && !_pending.load(std::memory_order_acquire)) return false;
    const bool read = consume();
    const bool wasPending = _pending.exchange(false, std::memory_order_acq_rel);
    return wasPending || (outside && read);
}
