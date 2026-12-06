// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#pragma once

// The few things the server asks of the operating system beyond sockets, the
// same on Linux and Windows: files written so a crash leaves the old one or
// the new one and never half of either, directories only the server can read,
// the system's random numbers, the time in UTC.

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <string>
#include <vector>

namespace server_os {

// Writes `data` to `path` + ".new", flushes it to the disk, then puts it in
// place of `path` in one step. False, with `error`, when any of it fails;
// `path` is then as it was. `mode` is the file's permissions on POSIX (0600:
// the server's user alone).
bool writeFileAtomically(const std::string& path, const std::string& data, std::string& error,
                         int mode = 0644);

// Whether a file can be created at `path` (it is created and removed).
bool canWrite(const std::string& path, std::string& error);

// Replaces `to` with `from` in one step (rename, over an existing file too).
bool replaceFile(const std::string& from, const std::string& to);

// Makes `path` if it is not there, readable by the server's own user only
// where the system has such a thing (`mode` on POSIX). True if it exists
// afterwards.
bool makeDirectory(const std::string& path, int mode);

// Whether `path` is a directory that is there now.
bool isDirectory(const std::string& path);

// The names in a directory (not "." or ".."); empty when it cannot be read.
std::vector<std::string> listDirectory(const std::string& path);

// Fills `out` from the system's cryptographic random source.
bool randomBytes(uint8_t* out, size_t length);

// `when` in UTC.
std::tm utcTime(std::time_t when);

// The last system error as text.
std::string lastError();

// HOW MANY CPUs THIS PROCESS MAY USE - not how many the machine has. On Linux
// the fewest of: the CPUs its affinity allows, and a container's CPU quota
// (cgroup v2 cpu.max, or v1 cpu.cfs_quota_us), rounded up. A server sized by
// the machine's count ran 24 shards in a container given 4 CPUs: a third more
// CPU for the same messages, and the slowest deliveries four times slower.
// Elsewhere the machine's count. At least 1.
unsigned usableCpus();

// The CPU the i-th of usableCpus() is, to pin a thread to (Linux; i itself elsewhere).
unsigned usableCpu(unsigned index);

// HOW MUCH MEMORY THIS PROCESS MAY USE: a container's limit (cgroup v2
// memory.max, v1 memory.limit_in_bytes) when there is one, else the
// machine's. What the server's "auto" budgets are a share of. 0: unknown.
unsigned long long usableMemoryBytes();

// The memory this process holds now (resident). 0: unknown.
unsigned long long residentBytes();

// Names the calling thread (at most 15 characters; Linux and macOS), so top -H
// and a profiler say which part of the server a thread's CPU is.
void nameThisThread(const char* name);

} // namespace server_os
