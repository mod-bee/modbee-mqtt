// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3 - see LICENSE.
// SPDX-License-Identifier: AGPL-3.0-only

#include "MqttPollSet.h"

#if defined(MQTT_PLATFORM_HOST)

#include "MqttSocketSupport.h"

#include <cstring>

// ONE SYSCALL PER WAIT, AND NO MEMBERSHIP TO KEEP IN STEP.
//
// poll(2) is handed the whole list each call and answers for all of it, so
// watching N descriptors costs one syscall and no bookkeeping. Windows spells
// it WSAPoll and it behaves the same way.
//
// WHY NOT epoll. It was tried first, and measured worse. epoll is O(1) in the
// kernel but the set has to be BUILT - one epoll_ctl per descriptor - and a
// set rebuilt each round to stay in step with a recycled connection pool cost
// 43,042 epoll_ctl calls to save 1,171 recvfrom calls at 200 clients. Keeping
// the set across rounds avoids that but means tracking membership against a
// pool whose slots are reused, and a stale registration is a descriptor that
// was closed and reopened as something else - the worst class of bug this
// library could carry.
//
// poll() scans its list in the kernel, so at a few thousand descriptors epoll
// with persistent membership would win again. That is a real refinement and
// it is not this: the syscall this removes is the one per CONNECTION, and
// poll() removes all of them for one.
#if defined(_WIN32)
    #include <winsock2.h>
    #define MQ_POLL WSAPoll
    typedef WSAPOLLFD MqPollFd;
#else
    #include <poll.h>
    #define MQ_POLL ::poll
    typedef struct pollfd MqPollFd;
#endif

#if defined(__linux__)
    #include <sys/epoll.h>
    #include <unistd.h>
    #define MQ_HAVE_EPOLL 1
    namespace {
    typedef int MqEpoll;
    MqEpoll epollOf(intptr_t stored) { return (MqEpoll)stored; }
    intptr_t createEpoll() {
        const int made = epoll_create1(EPOLL_CLOEXEC);
        return made < 0 ? -1 : (intptr_t)made;
    }
    void closeEpoll(intptr_t stored) { ::close((int)stored); }
    }
#elif defined(_WIN32) && defined(MQTT_HAVE_WEPOLL)
    // Windows: the same calls, by wepoll (third_party/wepoll), which a CMake
    // build on Windows compiles in.
    #include "wepoll.h"
    #define MQ_HAVE_EPOLL 1
    namespace {
    typedef HANDLE MqEpoll;
    MqEpoll epollOf(intptr_t stored) { return (MqEpoll)stored; }
    intptr_t createEpoll() {
        const HANDLE made = epoll_create1(0);
        return made == nullptr ? -1 : (intptr_t)made;
    }
    void closeEpoll(intptr_t stored) { epoll_close((HANDLE)stored); }
    }
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
    // macOS and the BSDs: kqueue, which keeps its membership as epoll does.
    // A descriptor is one read filter, always there, and a write filter only
    // while output is waiting; both carry the token. Level-triggered (no
    // EV_CLEAR), as the epoll set is.
    #include <sys/types.h>
    #include <sys/event.h>
    #include <sys/time.h>
    #include <fcntl.h>
    #include <unistd.h>
    #include <algorithm>
    #define MQ_HAVE_KQUEUE 1
    namespace {
    intptr_t createKqueue() {
        const int made = ::kqueue();
        if (made < 0) return -1;
        ::fcntl(made, F_SETFD, FD_CLOEXEC);
        return (intptr_t)made;
    }
    void closeKqueue(intptr_t stored) { ::close((int)stored); }
    // One change, applied at once; false if the kernel refused it.
    bool change(intptr_t queue, int handle, int16_t filter, uint16_t flags, uint64_t token) {
        struct kevent event;
        EV_SET(&event, (uintptr_t)handle, filter, flags, 0, 0, (void*)(uintptr_t)token);
        return ::kevent((int)queue, &event, 1, nullptr, 0, nullptr) == 0;
    }
    }
#endif

#if defined(MQ_HAVE_EPOLL) || defined(MQ_HAVE_KQUEUE)
namespace {
// Events collected per wait. Level-triggered, so anything beyond this is
// simply reported on the next wait rather than lost.
const size_t kEventsPerWait = 4096;
}
#endif

MqttPollSet::MqttPollSet() : _open(false) {}

MqttPollSet::~MqttPollSet() { end(); }

bool MqttPollSet::begin() {
    _open = true;
    return true;
}

void MqttPollSet::end() {
    _watched.clear();
    _ready.clear();
#if defined(MQ_HAVE_EPOLL)
    if (_epoll != kNoEpoll) closeEpoll(_epoll);
#elif defined(MQ_HAVE_KQUEUE)
    if (_epoll != kNoEpoll) closeKqueue(_epoll);
#endif
    _epoll = kNoEpoll;
    _open = false;
}

bool MqttPollSet::beginPersistent() {
#if defined(MQ_HAVE_EPOLL)
    end();
    _epoll = createEpoll();
    if (_epoll == kNoEpoll) return false;
    _events.resize(kEventsPerWait * sizeof(struct epoll_event));
    _ready.reserve(kEventsPerWait);
    _open = true;
    return true;
#elif defined(MQ_HAVE_KQUEUE)
    end();
    _epoll = createKqueue();
    if (_epoll == kNoEpoll) return false;
    _events.resize(kEventsPerWait * sizeof(struct kevent));
    _ready.reserve(kEventsPerWait);
    _open = true;
    return true;
#else
    return false;
#endif
}

bool MqttPollSet::add(int handle, uint64_t token, bool wantWrite) {
#if defined(MQ_HAVE_EPOLL)
    if (_epoll == kNoEpoll || handle < 0) return false;
    struct epoll_event event;
    std::memset(&event, 0, sizeof event);
    event.events = EPOLLIN | EPOLLRDHUP | (wantWrite ? (uint32_t)EPOLLOUT : 0u);
    event.data.u64 = token;
    return epoll_ctl(epollOf(_epoll), EPOLL_CTL_ADD, handle, &event) == 0;
#elif defined(MQ_HAVE_KQUEUE)
    if (_epoll == kNoEpoll || handle < 0) return false;
    if (!change(_epoll, handle, EVFILT_READ, EV_ADD | EV_ENABLE, token)) return false;
    if (wantWrite && !change(_epoll, handle, EVFILT_WRITE, EV_ADD | EV_ENABLE, token)) {
        change(_epoll, handle, EVFILT_READ, EV_DELETE, 0);
        return false;
    }
    return true;
#else
    (void)handle; (void)token; (void)wantWrite;
    return false;
#endif
}

bool MqttPollSet::update(int handle, uint64_t token, bool wantWrite) {
#if defined(MQ_HAVE_EPOLL)
    if (_epoll == kNoEpoll || handle < 0) return false;
    struct epoll_event event;
    std::memset(&event, 0, sizeof event);
    event.events = EPOLLIN | EPOLLRDHUP | (wantWrite ? (uint32_t)EPOLLOUT : 0u);
    event.data.u64 = token;
    return epoll_ctl(epollOf(_epoll), EPOLL_CTL_MOD, handle, &event) == 0;
#elif defined(MQ_HAVE_KQUEUE)
    if (_epoll == kNoEpoll || handle < 0) return false;
    // EV_ADD on a filter already there replaces its token. A write filter
    // that is not there to delete is no failure.
    if (!change(_epoll, handle, EVFILT_READ, EV_ADD | EV_ENABLE, token)) return false;
    if (wantWrite) return change(_epoll, handle, EVFILT_WRITE, EV_ADD | EV_ENABLE, token);
    change(_epoll, handle, EVFILT_WRITE, EV_DELETE, 0);
    return true;
#else
    (void)handle; (void)token; (void)wantWrite;
    return false;
#endif
}

void MqttPollSet::remove(int handle) {
#if defined(MQ_HAVE_EPOLL)
    if (_epoll == kNoEpoll || handle < 0) return;
    // The event argument is ignored for DEL but must be non-null before
    // Linux 2.6.9; passing one costs nothing.
    struct epoll_event event;
    std::memset(&event, 0, sizeof event);
    epoll_ctl(epollOf(_epoll), EPOLL_CTL_DEL, handle, &event);
#elif defined(MQ_HAVE_KQUEUE)
    if (_epoll == kNoEpoll || handle < 0) return;
    change(_epoll, handle, EVFILT_READ, EV_DELETE, 0);
    change(_epoll, handle, EVFILT_WRITE, EV_DELETE, 0);
#else
    (void)handle;
#endif
}

bool MqttPollSet::isOpen() const { return _open; }

void MqttPollSet::clear() { _watched.clear(); }

void MqttPollSet::watch(int handle, bool forWriting) {
    if (handle < 0) return;
    Watched entry;
    entry.handle = handle;
    entry.forWriting = forWriting;
    entry.ready = false;
    _watched.push_back(entry);
}

int MqttPollSet::wait(int timeoutMs) {
#if defined(MQ_HAVE_EPOLL)
    if (_epoll != kNoEpoll) {
        _ready.clear();
        _fresh = true;
        struct epoll_event* events = (struct epoll_event*)_events.data();
        const int count = epoll_wait(epollOf(_epoll), events, (int)kEventsPerWait, timeoutMs);
        if (count <= 0) return 0;
        for (int index = 0; index < count; index++) {
            // EPOLLERR and EPOLLHUP are readiness, for the same reason POLLERR
            // is below: a dead socket has something to say.
            _ready.push_back(events[index].data.u64);
        }
        return count;
    }
#elif defined(MQ_HAVE_KQUEUE)
    if (_epoll != kNoEpoll) {
        _ready.clear();
        _fresh = true;
        struct kevent* events = (struct kevent*)_events.data();
        struct timespec limit;
        limit.tv_sec = timeoutMs < 0 ? 0 : timeoutMs / 1000;
        limit.tv_nsec = timeoutMs < 0 ? 0 : (long)(timeoutMs % 1000) * 1000000L;
        const int count = ::kevent((int)_epoll, nullptr, 0, events, (int)kEventsPerWait,
                                   timeoutMs < 0 ? nullptr : &limit);
        if (count <= 0) return 0;
        for (int index = 0; index < count; index++) {
            // EV_EOF and EV_ERROR are readiness, as EPOLLHUP is: a dead
            // socket has something to say.
            _ready.push_back((uint64_t)(uintptr_t)events[index].udata);
        }
        // A descriptor ready to read and to write is two events here and
        // one under epoll; the broker is told of it once.
        if (_ready.size() > 1) {
            std::sort(_ready.begin(), _ready.end());
            _ready.erase(std::unique(_ready.begin(), _ready.end()), _ready.end());
        }
        return (int)_ready.size();
    }
#endif
    for (size_t index = 0; index < _watched.size(); index++) _watched[index].ready = false;
    if (_watched.empty()) return 0;

    const size_t needed = _watched.size() * sizeof(MqPollFd);
    if (_fds.size() != needed) _fds.resize(needed);
    MqPollFd* fds = (MqPollFd*)_fds.data();

    for (size_t index = 0; index < _watched.size(); index++) {
        std::memset(&fds[index], 0, sizeof(MqPollFd));
        fds[index].fd = _watched[index].handle;
        fds[index].events = POLLIN;
        if (_watched[index].forWriting) fds[index].events |= POLLOUT;
    }

    const int ready = MQ_POLL(fds, (unsigned)_watched.size(), timeoutMs);
    if (ready <= 0) return 0;

    for (size_t index = 0; index < _watched.size(); index++) {
        const MqPollFd& entry = fds[index];
        // POLLERR and POLLHUP ARE READINESS. The connection has something to
        // say and what it has to say is that it is over; calling that "not
        // ready" would leave a dead socket unserviced for ever.
        if (entry.revents != 0) _watched[index].ready = true;
    }
    return ready;
}

bool MqttPollSet::isReady(int handle) const {
    // Persistent mode answers by token, not by descriptor; a caller asking
    // this question there gets the safe answer.
    if (_epoll != kNoEpoll) return true;
    if (handle < 0) return false;
    for (size_t index = 0; index < _watched.size(); index++) {
        if (_watched[index].handle == handle) return _watched[index].ready;
    }
    // NOT WATCHED MEANS SERVICE IT ANYWAY. A caller that asks about a
    // descriptor this set was never told about must not be told "idle" - it
    // would stop servicing a connection for ever. Unknown is "yes".
    return true;
}

#endif  // MQTT_PLATFORM_HOST
