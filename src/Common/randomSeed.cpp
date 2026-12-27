#include <cerrno>
#include <ctime>
#include <unistd.h>
#include <sys/types.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/randomSeed.h>
#include <Common/SipHash.h>
#include <base/getThreadId.h>
#include <base/types.h>

#if defined(__linux__)
#include <sys/syscall.h>
#include <sys/utsname.h>
#elif defined(OS_DARWIN)
#include <sys/random.h>
#endif

namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_CLOCK_GETTIME;
    extern const int SYSTEM_ERROR;
}
}


UInt64 randomSeed()
{
    struct timespec times{};
    if (clock_gettime(CLOCK_MONOTONIC, &times))
        throw DB::ErrnoException(DB::ErrorCodes::CANNOT_CLOCK_GETTIME, "Cannot clock_gettime");

    /// Not cryptographically secure as time, pid and stack address can be predictable.

    SipHash hash;
    hash.update(times.tv_nsec);
    hash.update(times.tv_sec);
    hash.update(getThreadId());

    /// It makes sense to add something like hostname to avoid seed collision when multiple servers start simultaneously.
    /// But randomSeed() must be signal-safe and gethostname and similar functions are not.
    /// Let's try to get utsname.nodename using uname syscall (it's signal-safe).
#if defined(__linux__)
    struct utsname sysinfo{};
    if (uname(&sysinfo) == 0)
        hash.update<std::identity>(sysinfo);

    /// Processes in their own PID namespaces on one host can have the same thread ids and host name.
    UInt64 entropy = 0;
    ssize_t read_bytes = 0;
    do
        read_bytes = ::syscall(SYS_getrandom, &entropy, sizeof(entropy), 0);
    while (read_bytes < 0 && errno == EINTR);
    if (read_bytes != static_cast<ssize_t>(sizeof(entropy)))
        throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot getrandom");
    hash.update(entropy);
#elif defined(OS_DARWIN)
    /// `CLOCK_MONOTONIC` has a resolution of 1 us here, so seeds taken one after another on a thread can repeat.
    UInt64 entropy = 0;
    if (getentropy(&entropy, sizeof(entropy)) != 0)
        throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot getentropy");
    hash.update(entropy);
#endif

    return hash.get64();
}
