// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "ServerOs.h"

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
    #if defined(__linux__)
        #include <sched.h>
        #include <sys/random.h>
    #endif
#endif

#include <cmath>
#include <cstdlib>
#include <fstream>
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

bool writeFileAtomically(const std::string& path, const std::string& data, std::string& error, int mode) {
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
