#if defined(OS_LINUX)

#include <gtest/gtest.h>

#include <Common/KernelFileDescriptor.h>

#include <array>
#include <cerrno>
#include <fcntl.h>
#include <system_error>
#include <thread>
#include <sys/wait.h>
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

bool readByte(int fd)
{
    char c = 0;
    return 1 == ::read(fd, &c, 1);
}

bool writeByte(int fd)
{
    return 1 == ::write(fd, "x", 1);
}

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

namespace
{

/// The scenario of `VforkChildTargetClosedByParent`. Returns the exit code of the process: 0 on success.
int runVforkChildTargetClosedByParent()
{
    TestPipe victim;
    TestPipe source;
    TestPipe to_helper;
    TestPipe to_child;
    const int kernel_fd = DB::toKernelFileDescriptor(victim.read_fd);

    /// Closes `victim.read_fd` when the child has computed its target, and lets the child continue.
    std::thread helper([&]
    {
        if (readByte(to_helper.read_fd))
            victim.closeReadEnd();
        writeByte(to_child.write_fd);
    });

    pid_t pid = vfork(); // NOLINT(bugprone-unsafe-functions,cert-msc24-c,cert-msc33-c,clang-analyzer-security.insecureAPI.vfork)
    // NOLINTBEGIN(clang-analyzer-unix.Vfork)
    if (pid == 0)
    {
        const int target = DB::fromKernelFileDescriptor(kernel_fd);
        if (!writeByte(to_helper.write_fd) || !readByte(to_child.read_fd))
            _exit(10);
        if (target != ::dup2(source.write_fd, target))
            _exit(errno == EBADF ? 11 : 12);
        /// What matters after `exec` is the kernel descriptor. The child shares the generations
        /// with the parent, where `target` is stale now, so the kernel descriptor is written through
        /// its current descriptor of the program.
        if (!writeByte(DB::fromKernelFileDescriptor(kernel_fd)))
            _exit(13);
        _exit(0);
    }
    // NOLINTEND(clang-analyzer-unix.Vfork)

    if (pid < 0)
    {
        /// Let the helper finish.
        writeByte(to_helper.write_fd);
        helper.join();
        return 20;
    }

    int status = 0;
    const pid_t waited = ::waitpid(pid, &status, 0);
    helper.join();
    if (waited != pid || !WIFEXITED(status))
        return 21;
    if (WEXITSTATUS(status) != 0)
        return WEXITSTATUS(status);
    if (victim.read_fd != -1)
        return 22;
    if (!readByte(source.read_fd))
        return 23;
    return 0;
}

}

/// The child of `vfork` has a copy of the table of descriptors of the parent, so a descriptor that
/// another thread of the parent closes after `vfork` is still open in the child, and `dup2` replaces
/// it there, as `ShellCommand` does to place the extra pipes of a command at their kernel descriptors.
TEST(Dup2FileDescriptors, VforkChildTargetClosedByParent)
{
    if (!descriptorsAreRandomized())
        GTEST_SKIP() << "File descriptors are not randomized";

    /// The scenario runs in a child process: a debugger such as gdb, under which the unit tests run
    /// in CI, stops all threads of a traced process until its child of `vfork` exits, but the helper
    /// thread must run meanwhile. The child of `fork` is not traced (gdb detaches it by default).
    pid_t pid = ::fork();
    ASSERT_GE(pid, 0) << errno;
    if (pid == 0)
    {
        /// Fails the test instead of hanging it if something goes wrong.
        ::alarm(60);
        _exit(runVforkChildTargetClosedByParent());
    }

    int status = 0;
    ASSERT_EQ(pid, ::waitpid(pid, &status, 0)) << errno;
    ASSERT_TRUE(WIFEXITED(status)) << "status " << status;
    /// 11: `dup2` failed with `EBADF` for the target that the parent closed.
    EXPECT_EQ(0, WEXITSTATUS(status));
}

#endif
