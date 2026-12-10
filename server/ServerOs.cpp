// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "ServerOs.h"

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>

#if defined(_WIN32)
    #include <windows.h>
    #include <psapi.h>
    #include <bcrypt.h>
    #include <direct.h>
    #include <fcntl.h>
    #include <io.h>
    #include <sys/stat.h>
#else
    #include <dirent.h>
    #include <fcntl.h>
    #include <sys/stat.h>
    #include <unistd.h>
    #include <pthread.h>
    #include <sys/resource.h>
    #include <sys/statvfs.h>
    #include <climits>
    #if defined(__linux__)
        #include <sched.h>
        #include <sys/random.h>
    #endif
#endif

#include <cmath>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>

namespace server_os {

std::string lastError() {
#if defined(_WIN32)
    const DWORD code = GetLastError();
    if (code != 0) {
        char text[256] = {0};
        FormatMessageA(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS, nullptr, code, 0, text,
                       sizeof text, nullptr);
        std::string out = text;
        while (!out.empty() && (out.back() == '\n' || out.back() == '\r' || out.back() == '.')) out.pop_back();
        if (!out.empty()) return out;
    }
#endif
    return std::strerror(errno);
}

bool replaceFile(const std::string& from, const std::string& to) {
#if defined(_WIN32)
    // rename() on Windows refuses an existing target; this replaces it, and
    // does not return until it is on the disk.
    return MoveFileExA(from.c_str(), to.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0;
#else
    return std::rename(from.c_str(), to.c_str()) == 0;
#endif
}

namespace {
std::atomic<unsigned long long> g_stateWritten{0};
}

unsigned long long stateFilesWritten() { return g_stateWritten.load(std::memory_order_relaxed); }

unsigned long processId() {
#if defined(_WIN32)
    return (unsigned long)GetCurrentProcessId();
#else
    return (unsigned long)::getpid();
#endif
}

unsigned long long processWrittenBytes() {
#if defined(__linux__)
    std::ifstream io("/proc/self/io");
    std::string key;
    unsigned long long n = 0;
    while (io >> key >> n) {
        if (key == "write_bytes:") return n;
    }
    return 0;
#elif defined(_WIN32)
    IO_COUNTERS counters;
    if (GetProcessIoCounters(GetCurrentProcess(), &counters)) return (unsigned long long)counters.WriteTransferCount;
    return 0;
#else
    return 0;
#endif
}

bool writeFileAtomically(const std::string& path, const std::string& data, std::string& error, int mode) {
    g_stateWritten.fetch_add(data.size(), std::memory_order_relaxed);
    const std::string temporary = path + ".new";
#if defined(_WIN32)
    (void)mode;
    const int fd = _open(temporary.c_str(), _O_WRONLY | _O_CREAT | _O_TRUNC | _O_BINARY, _S_IREAD | _S_IWRITE);
#else
    std::remove(temporary.c_str());          // so the mode below is the one it gets
    const int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, (mode_t)mode);
#endif
    if (fd < 0) {
        error = lastError();
        return false;
    }
    size_t written = 0;
    while (written < data.size()) {
#if defined(_WIN32)
        const int n = _write(fd, data.data() + written, (unsigned)(data.size() - written));
#else
        const ssize_t n = ::write(fd, data.data() + written, data.size() - written);
        if (n < 0 && errno == EINTR) continue;
#endif
        if (n <= 0) break;
        written += (size_t)n;
    }
#if defined(_WIN32)
    bool ok = written == data.size() && _commit(fd) == 0;
    ok = _close(fd) == 0 && ok;
#else
    bool ok = written == data.size() && ::fsync(fd) == 0;
    ok = ::close(fd) == 0 && ok;
#endif
    if (!ok || !replaceFile(temporary, path)) {
        error = lastError();
        std::remove(temporary.c_str());
        return false;
    }
    return true;
}

bool canWrite(const std::string& path, std::string& error) {
    std::FILE* probe = std::fopen(path.c_str(), "wb");
    if (probe == nullptr) {
        error = lastError();
        return false;
    }
    std::fclose(probe);
    std::remove(path.c_str());
    return true;
}

bool isDirectory(const std::string& path) {
#if defined(_WIN32)
    struct _stat info;
    return _stat(path.c_str(), &info) == 0 && (info.st_mode & _S_IFDIR) != 0;
#else
    struct stat info;
    return ::stat(path.c_str(), &info) == 0 && S_ISDIR(info.st_mode);
#endif
}

unsigned long long freeDiskBytes(const std::string& path) {
    // The folder may not exist yet (made at start): the nearest one above it.
    std::string at = path.empty() ? std::string(".") : path;
    while (!isDirectory(at)) {
        const size_t slash = at.find_last_of("/\\");
        if (slash == std::string::npos) {
            at = ".";
            break;
        }
        if (slash == 0) {
            at = "/";
            break;
        }
        at.erase(slash);
    }
#if defined(_WIN32)
    ULARGE_INTEGER available;
    if (!GetDiskFreeSpaceExA(at.c_str(), &available, nullptr, nullptr)) return 0;
    return (unsigned long long)available.QuadPart;
#else
    struct statvfs info;
    if (::statvfs(at.c_str(), &info) != 0) return 0;
    return (unsigned long long)info.f_bavail * (unsigned long long)info.f_frsize;
#endif
}

bool makeDirectory(const std::string& path, int mode) {
#if defined(_WIN32)
    (void)mode;
    if (_mkdir(path.c_str()) == 0) return true;
    struct _stat info;
    return _stat(path.c_str(), &info) == 0 && (info.st_mode & _S_IFDIR) != 0;
#else
    if (::mkdir(path.c_str(), (mode_t)mode) == 0) return true;
    struct stat info;
    return errno == EEXIST && ::stat(path.c_str(), &info) == 0 && S_ISDIR(info.st_mode);
#endif
}

std::vector<std::string> listDirectory(const std::string& path) {
    std::vector<std::string> names;
#if defined(_WIN32)
    WIN32_FIND_DATAA found;
    const HANDLE search = FindFirstFileA((path + "\\*").c_str(), &found);
    if (search == INVALID_HANDLE_VALUE) return names;
    do {
        const std::string name = found.cFileName;
        if (name != "." && name != "..") names.push_back(name);
    } while (FindNextFileA(search, &found));
    FindClose(search);
#else
    if (DIR* dir = ::opendir(path.c_str())) {
        while (dirent* entry = ::readdir(dir)) {
            const std::string name = entry->d_name;
            if (name != "." && name != "..") names.push_back(name);
        }
        ::closedir(dir);
    }
#endif
    return names;
}

bool randomBytes(uint8_t* out, size_t length) {
#if defined(_WIN32)
    return BCryptGenRandom(nullptr, out, (ULONG)length, BCRYPT_USE_SYSTEM_PREFERRED_RNG) == 0;
#elif defined(__linux__)
    size_t got = 0;
    while (got < length) {
        const ssize_t n = getrandom(out + got, length - got, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        got += (size_t)n;
    }
    return true;
#else
    arc4random_buf(out, length);
    return true;
#endif
}

#if defined(__linux__)
namespace {
// A cgroup's quota as CPUs, rounded up; 0 when there is none or it cannot be read.
unsigned quotaCpus() {
    {
        std::ifstream v2("/sys/fs/cgroup/cpu.max");
        std::string quota;
        double period = 0;
        if (v2 >> quota >> period) {
            if (quota == "max" || period <= 0) return 0;
            const double q = std::atof(quota.c_str());
            return q > 0 ? (unsigned)std::ceil(q / period) : 0;
        }
    }
    std::ifstream q1("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"), p1("/sys/fs/cgroup/cpu/cpu.cfs_period_us");
    double quota = 0, period = 0;
    if ((q1 >> quota) && (p1 >> period) && quota > 0 && period > 0) return (unsigned)std::ceil(quota / period);
    return 0;
}
} // namespace
#endif

#if defined(__linux__)
namespace {
// A memory.stat counter (`key`), 0 when it is not there.
unsigned long long statOf(const char* file, const char* key) {
    std::ifstream stat(file);
    std::string name;
    unsigned long long n = 0;
    while (stat >> name >> n) {
        if (name == key) return n;
    }
    return 0;
}
}  // namespace
#endif

bool containerMemory(unsigned long long& used, unsigned long long& limit) {
    used = limit = 0;
#if defined(__linux__)
    // THE WORKING SET, as the kernel's OOM decision and Kubernetes see it:
    // what is used less the file cache it can drop (inactive_file) - a
    // container whose page cache filled it is not near being killed.
    {
        std::ifstream max("/sys/fs/cgroup/memory.max"), current("/sys/fs/cgroup/memory.current");
        std::string text;
        if (max >> text && text != "max" && current >> used) {
            limit = std::strtoull(text.c_str(), nullptr, 10);
            const unsigned long long cache = statOf("/sys/fs/cgroup/memory.stat", "inactive_file");
            used = used > cache ? used - cache : 0;
            return limit != 0;
        }
    }
    {
        std::ifstream max("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
            current("/sys/fs/cgroup/memory/memory.usage_in_bytes");
        unsigned long long n = 0;
        // v1 says "no limit" with a number near 2^63.
        if (max >> n && n < (1ull << 60) && current >> used) {
            limit = n;
            const unsigned long long cache = statOf("/sys/fs/cgroup/memory/memory.stat", "total_inactive_file");
            used = used > cache ? used - cache : 0;
            return limit != 0;
        }
    }
#endif
    used = limit = 0;
    return false;
}

unsigned long long kernelListenBacklogLimit() {
#if defined(__linux__)
    std::ifstream file("/proc/sys/net/core/somaxconn");
    unsigned long long n = 0;
    if (file >> n) return n;
#endif
    return 0;
}

bool kernelListenDrops(unsigned long long& drops) {
    drops = 0;
#if defined(__linux__)
    // Two lines per group: the names, then the values in the same order.
    std::ifstream file("/proc/net/netstat");
    std::string names, values;
    while (std::getline(file, names) && std::getline(file, values)) {
        if (names.compare(0, 7, "TcpExt:") != 0 || values.compare(0, 7, "TcpExt:") != 0) continue;
        std::istringstream n(names), v(values);
        std::string name, value;
        while (n >> name && v >> value) {
            if (name == "ListenDrops") {
                drops = std::strtoull(value.c_str(), nullptr, 10);
                return true;
            }
        }
        return false;
    }
#endif
    return false;
}

unsigned long long raiseOpenFilesLimit() {
#if defined(_WIN32)
    return 0;
#else
    struct rlimit files;
    if (getrlimit(RLIMIT_NOFILE, &files) != 0) return 0;
    if (files.rlim_cur != files.rlim_max) {
        struct rlimit raised = files;
        raised.rlim_cur = files.rlim_max;
#if defined(__APPLE__)
        // macOS refuses more than OPEN_MAX for files (setrlimit(2)).
        if (raised.rlim_cur == RLIM_INFINITY || raised.rlim_cur > (rlim_t)OPEN_MAX) raised.rlim_cur = (rlim_t)OPEN_MAX;
#endif
        if (setrlimit(RLIMIT_NOFILE, &raised) == 0) files.rlim_cur = raised.rlim_cur;
    }
    if (files.rlim_cur == RLIM_INFINITY) return 0;
    return (unsigned long long)files.rlim_cur;
#endif
}

unsigned long long usableMemoryBytes() {
    unsigned long long machine = 0;
#if defined(__linux__)
    {
        std::ifstream info("/proc/meminfo");
        std::string key;
        unsigned long long kb = 0;
        std::string unit;
        while (info >> key >> kb >> unit) {
            if (key == "MemTotal:") {
                machine = kb * 1024ull;
                break;
            }
        }
    }
    unsigned long long limit = 0;
    {
        std::ifstream v2("/sys/fs/cgroup/memory.max");
        std::string text;
        if (v2 >> text && text != "max") limit = std::strtoull(text.c_str(), nullptr, 10);
    }
    if (limit == 0) {
        std::ifstream v1("/sys/fs/cgroup/memory/memory.limit_in_bytes");
        unsigned long long n = 0;
        if (v1 >> n) limit = n;
    }
    if (limit != 0 && (machine == 0 || limit < machine)) return limit;
    return machine;
#elif defined(_WIN32)
    MEMORYSTATUSEX status;
    status.dwLength = sizeof status;
    if (GlobalMemoryStatusEx(&status)) machine = status.ullTotalPhys;
    return machine;
#else
    return machine;
#endif
}

unsigned long long residentBytes() {
#if defined(__linux__)
    std::ifstream statm("/proc/self/statm");
    unsigned long long size = 0, resident = 0;
    if (statm >> size >> resident) return resident * (unsigned long long)sysconf(_SC_PAGESIZE);
    return 0;
#elif defined(_WIN32)
    PROCESS_MEMORY_COUNTERS counters;
    if (GetProcessMemoryInfo(GetCurrentProcess(), &counters, sizeof counters)) return counters.WorkingSetSize;
    return 0;
#else
    return 0;
#endif
}

unsigned usableCpus() {
    unsigned count = std::thread::hardware_concurrency();
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof set, &set) == 0) {
        const int allowed = CPU_COUNT(&set);
        if (allowed > 0) count = (unsigned)allowed;
    }
    const unsigned quota = quotaCpus();
    if (quota > 0 && quota < count) count = quota;
#endif
    return count > 0 ? count : 1;
}

unsigned usableCpu(unsigned index) {
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof set, &set) == 0) {
        const int allowed = CPU_COUNT(&set);
        if (allowed > 0) {
            unsigned want = index % (unsigned)allowed;
            for (unsigned cpu = 0; cpu < CPU_SETSIZE; cpu++) {
                if (!CPU_ISSET(cpu, &set)) continue;
                if (want-- == 0) return cpu;
            }
        }
    }
#endif
    const unsigned all = std::thread::hardware_concurrency();
    return all > 0 ? index % all : 0;
}

std::tm utcTime(std::time_t when) {
    std::tm out;
#if defined(_WIN32)
    gmtime_s(&out, &when);
#else
    gmtime_r(&when, &out);
#endif
    return out;
}

void nameThisThread(const char* name) {
#if defined(__linux__)
    pthread_setname_np(pthread_self(), name);
#elif defined(__APPLE__)
    pthread_setname_np(name);
#else
    (void)name;
#endif
}

} // namespace server_os
