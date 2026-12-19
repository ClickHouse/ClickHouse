#if defined(OS_LINUX)

#include <gtest/gtest.h>

#include <Common/KernelFileDescriptor.h>

#include <array>
#include <cerrno>
#include <fcntl.h>
#include <linux/perf_event.h>
#include <poll.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>

/// Older sysroots (e.g. the one of the FIPS builds) do not define it. The number is the same on all architectures.
#ifndef SYS_pidfd_open
#    define SYS_pidfd_open 434
#endif

/// Some descriptors are created with the `syscall` function, because libc has no function for the
/// system call: `pidfd_open` in `waitForPid`, `perf_event_open` in `ThreadProfileEvents`. With the
/// randomized file descriptors of the bundled musl (see `Common/KernelFileDescriptor.h`), `syscall`
/// translates descriptors like the other functions of libc do, so these are descriptors of the
/// program like any other, and not kernel ones.

namespace
{

/// Whether a descriptor made by a function of libc differs from its kernel descriptor.
bool descriptorsAreRandomized()
{
    std::array<int, 2> pipe_fds{};
    if (0 != ::pipe2(pipe_fds.data(), O_CLOEXEC))
        return false;
    const bool res = DB::toKernelFileDescriptor(pipe_fds[0]) != pipe_fds[0];
    EXPECT_EQ(0, ::close(pipe_fds[0]));
    EXPECT_EQ(0, ::close(pipe_fds[1]));
    return res;
}

}

TEST(SyscallFileDescriptors, PidFd)
{
    const int fd = static_cast<int>(::syscall(SYS_pidfd_open, ::getpid(), 0));
    if (fd < 0 && (errno == ENOSYS || errno == EPERM))
        GTEST_SKIP() << "`pidfd_open` is not available: " << errno;
    ASSERT_GE(fd, 0) << errno;

    EXPECT_EQ(descriptorsAreRandomized(), DB::toKernelFileDescriptor(fd) != fd);

    /// This process has not exited, so the descriptor is valid and not readable.
    pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
    EXPECT_EQ(0, ::poll(&descriptor, 1, 0));
    EXPECT_EQ(0, descriptor.revents);
    EXPECT_GE(::fcntl(fd, F_GETFD), 0);
    EXPECT_EQ(0, ::close(fd));
}

TEST(SyscallFileDescriptors, PerfEvent)
{
    perf_event_attr attr{};
    attr.type = PERF_TYPE_SOFTWARE;
    attr.size = sizeof(attr);
    attr.config = PERF_COUNT_SW_TASK_CLOCK;
    attr.disabled = 1;
    attr.exclude_kernel = 1;
    attr.exclude_hv = 1;

    const int fd = static_cast<int>(::syscall(SYS_perf_event_open, &attr, 0, -1, -1, 0));
    if (fd < 0)
        GTEST_SKIP() << "`perf_event_open` is not available: " << errno;

    EXPECT_EQ(descriptorsAreRandomized(), DB::toKernelFileDescriptor(fd) != fd);
    EXPECT_GE(::fcntl(fd, F_GETFL), 0);
    EXPECT_EQ(0, ::ioctl(fd, PERF_EVENT_IOC_ENABLE, 0));

    /// The group of an event is given by a descriptor of the program as well.
    const int member = static_cast<int>(::syscall(SYS_perf_event_open, &attr, 0, -1, fd, 0));
    EXPECT_GE(member, 0) << errno;
    if (member >= 0)
        EXPECT_EQ(0, ::close(member));
    EXPECT_EQ(0, ::close(fd));
}

#endif
