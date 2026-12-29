#if defined(OS_LINUX)

#include <gtest/gtest.h>

#include <base/types.h>

#include <array>
#include <cerrno>
#include <fcntl.h>
#include <sys/syscall.h>
#include <thread>
#include <unistd.h>

/// Older sysroots (e.g. the one of the FIPS builds) do not define it. The number is the same on all architectures.
#ifndef SYS_close_range
#    define SYS_close_range 436
#endif

/// A thread can get its own copy of the table of file descriptors, e.g. with the `CLOSE_RANGE_UNSHARE`
/// flag of `close_range`: what it closes there remains open in the other threads. With the randomized
/// file descriptors of the bundled musl (see `Common/KernelFileDescriptor.h`), libc tracks which
/// descriptors are valid, and it has to track that for every such table.
TEST(UnsharedFileDescriptors, CloseRangeInThread)
{
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(0, ::pipe2(pipe_fds.data(), O_CLOEXEC));

    Int64 res = -1;
    int error = 0;
    bool closed_in_thread = false;

    std::thread thread([&]
    {
        constexpr unsigned close_range_unshare = 2;
        res = ::syscall(SYS_close_range, 3U, ~0U, close_range_unshare);
        error = errno;
        if (res == 0)
            closed_in_thread = -1 == ::fcntl(pipe_fds[0], F_GETFD) && errno == EBADF;
    });
    thread.join();

    if (res != 0 && (error == ENOSYS || error == EPERM))
    {
        EXPECT_EQ(0, ::close(pipe_fds[0]));
        EXPECT_EQ(0, ::close(pipe_fds[1]));
        GTEST_SKIP() << "`close_range` is not available: " << error;
    }
    ASSERT_EQ(0, res) << error;
    EXPECT_TRUE(closed_in_thread);

    /// The descriptors of this thread are open.
    char c = 0;
    EXPECT_EQ(1, ::write(pipe_fds[1], "x", 1));
    EXPECT_EQ(1, ::read(pipe_fds[0], &c, 1));
    EXPECT_EQ('x', c);
    EXPECT_EQ(0, ::close(pipe_fds[0]));
    EXPECT_EQ(0, ::close(pipe_fds[1]));
}

#endif
