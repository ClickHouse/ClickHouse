#if defined(OS_LINUX)

#include <gtest/gtest.h>

#include <Common/KernelFileDescriptor.h>

#include <array>
#include <cerrno>
#include <fcntl.h>
#include <system_error>
#include <unistd.h>

/// `dup2` and `dup3` with a target that is not open, with the randomized file descriptors of the bundled
/// musl (see `Common/KernelFileDescriptor.h`). Such a target is the encoding of some kernel descriptor:
/// it is taken only if that kernel descriptor is free, and it never replaces an unrelated file that
/// has the same kernel descriptor.

namespace
{

struct TestPipe
{
    int read_fd = -1;
    int write_fd = -1;

    TestPipe()
    {
        std::array<int, 2> fds{};
        /// Thrown before the members are assigned: on failure, `fds` stays zero, and the destructor
        /// would close the standard input.
        if (0 != ::pipe2(fds.data(), O_CLOEXEC))
            throw std::system_error(errno, std::generic_category(), "Cannot create a pipe");
        read_fd = fds[0];
        write_fd = fds[1];
    }

    ~TestPipe()
    {
        if (read_fd >= 0)
            EXPECT_EQ(0, ::close(read_fd));
        if (write_fd >= 0)
            EXPECT_EQ(0, ::close(write_fd));
    }

    /// Closes the read end and returns its descriptor, which is stale from now on.
    int closeReadEnd()
    {
        const int fd = read_fd;
        EXPECT_EQ(0, ::close(read_fd));
        read_fd = -1;
        return fd;
    }
};

bool descriptorsAreRandomized()
{
    TestPipe pipe;
    return DB::toKernelFileDescriptor(pipe.read_fd) != pipe.read_fd;
}

}

/// A stale target whose kernel descriptor is free becomes a copy of the old descriptor.
TEST(Dup2FileDescriptors, StaleTargetWithFreeKernelDescriptor)
{
    if (!descriptorsAreRandomized())
        GTEST_SKIP() << "File descriptors are not randomized";

    TestPipe pipe;
    TestPipe other;
    const int kernel_fd = DB::toKernelFileDescriptor(pipe.read_fd);
    const int stale = pipe.closeReadEnd();
    ASSERT_EQ(-1, DB::toKernelFileDescriptor(stale));

    ASSERT_EQ(stale, ::dup2(other.write_fd, stale)) << errno;
    EXPECT_EQ(kernel_fd, DB::toKernelFileDescriptor(stale));
    EXPECT_EQ(0, ::fcntl(stale, F_GETFD));
    /// Fatal: a failed write would leave the following read blocked on an empty pipe.
    ASSERT_EQ(1, ::write(stale, "x", 1)) << errno;
    char c = 0;
    EXPECT_EQ(1, ::read(other.read_fd, &c, 1));
    EXPECT_EQ('x', c);
    EXPECT_EQ(0, ::close(stale));

    /// `dup3` sets the flag of the new descriptor, and rejects other flags.
    ASSERT_EQ(stale, ::dup3(other.write_fd, stale, O_CLOEXEC)) << errno;
    EXPECT_EQ(FD_CLOEXEC, ::fcntl(stale, F_GETFD));
    EXPECT_EQ(0, ::close(stale));

    errno = 0;
    EXPECT_EQ(-1, ::dup3(other.write_fd, stale, O_NONBLOCK));
    EXPECT_EQ(EINVAL, errno);
}

/// A stale target whose kernel descriptor holds another file is an error, and the other file stays open.
TEST(Dup2FileDescriptors, StaleTargetWithTakenKernelDescriptor)
{
    if (!descriptorsAreRandomized())
        GTEST_SKIP() << "File descriptors are not randomized";

    TestPipe pipe;
    TestPipe other;
    const int kernel_fd = DB::toKernelFileDescriptor(pipe.read_fd);
    const int stale = pipe.closeReadEnd();

    /// The current descriptor of the same kernel descriptor.
    const int current = DB::fromKernelFileDescriptor(kernel_fd);
    ASSERT_NE(stale, current);
    ASSERT_EQ(current, ::dup2(other.read_fd, current)) << errno;

    errno = 0;
    EXPECT_EQ(-1, ::dup2(pipe.write_fd, stale));
    EXPECT_EQ(EBADF, errno);
    errno = 0;
    EXPECT_EQ(-1, ::dup3(pipe.write_fd, stale, O_CLOEXEC));
    EXPECT_EQ(EBADF, errno);

    /// `current` still refers to the read end of `other`.
    EXPECT_EQ(kernel_fd, DB::toKernelFileDescriptor(current));
    ASSERT_EQ(1, ::write(other.write_fd, "x", 1)) << errno;
    char c = 0;
    EXPECT_EQ(1, ::read(current, &c, 1));
    EXPECT_EQ('x', c);
    EXPECT_EQ(0, ::close(current));
}

#endif
