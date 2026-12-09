#if defined(OS_LINUX)

#include <gtest/gtest.h>

#include <Common/KernelFileDescriptor.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <fcntl.h>
#include <sys/select.h>
#include <sys/time.h>
#include <system_error>
#include <unistd.h>
#include <vector>

/// `select` with the randomized file descriptors of the bundled musl (see `Common/KernelFileDescriptor.h`
/// and `contrib/musl/include/sys/select.h`): the descriptors are large numbers, so `fd_set` is a list
/// of descriptors instead of a bitmap, and `select` checks and translates them at the time of the call.
/// The first three tests hold for any libc, and the rest only with the randomization.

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
        closeReadEnd();
        if (write_fd >= 0)
            EXPECT_EQ(0, ::close(write_fd));
    }

    void closeReadEnd()
    {
        if (read_fd >= 0)
            EXPECT_EQ(0, ::close(read_fd));
        read_fd = -1;
    }

    void writeByte() const
    {
        ASSERT_EQ(1, ::write(write_fd, "x", 1));
    }
};

/// Does not wait: returns the number of ready descriptors, or -1.
int selectNow(int max_fd, fd_set * read_set, fd_set * write_set = nullptr)
{
    timeval timeout{};
    return ::select(max_fd + 1, read_set, write_set, nullptr, &timeout);
}

bool descriptorsAreRandomized()
{
    TestPipe pipe;
    return DB::toKernelFileDescriptor(pipe.read_fd) != pipe.read_fd;
}

/// Without the randomization, `fd_set` is a bitmap of `FD_SETSIZE` bits, which larger descriptors do not fit in.
bool fitsInSet(int max_fd)
{
    return descriptorsAreRandomized() || max_fd < FD_SETSIZE;
}

}

TEST(SelectFileDescriptors, Readiness)
{
    TestPipe ready;
    TestPipe idle;
    int max_fd = std::max({ready.read_fd, ready.write_fd, idle.read_fd});
    if (!fitsInSet(max_fd))
        GTEST_SKIP() << "Too many open files for `select`";
    ready.writeByte();

    fd_set read_set{};
    fd_set write_set{};
    FD_ZERO(&read_set);
    FD_ZERO(&write_set);
    FD_SET(ready.read_fd, &read_set);
    FD_SET(idle.read_fd, &read_set);
    FD_SET(ready.write_fd, &write_set);

    ASSERT_EQ(2, selectNow(max_fd, &read_set, &write_set));
    EXPECT_TRUE(FD_ISSET(ready.read_fd, &read_set));
    EXPECT_FALSE(FD_ISSET(idle.read_fd, &read_set));
    EXPECT_TRUE(FD_ISSET(ready.write_fd, &write_set));

    fd_set copy = read_set;
    EXPECT_TRUE(FD_ISSET(ready.read_fd, &copy));
    FD_CLR(ready.read_fd, &copy);
    EXPECT_FALSE(FD_ISSET(ready.read_fd, &copy));
    EXPECT_EQ(0, selectNow(max_fd, &copy));
}

/// The first argument of `select` is a bound for the descriptors, whatever their numbers are:
/// the ones that are not below it are not looked at. A bound of at least `FD_SETSIZE` means all
/// descriptors (no descriptor in a bitmap could reach it), so the bound below is less than that.
TEST(SelectFileDescriptors, NumberOfDescriptors)
{
    TestPipe pipe;
    if (!fitsInSet(pipe.read_fd))
        GTEST_SKIP() << "Too many open files for `select`";
    pipe.writeByte();

    fd_set read_set{};
    FD_ZERO(&read_set);
    FD_SET(pipe.read_fd, &read_set);
    timeval timeout{};
    EXPECT_EQ(0, ::select(std::min(pipe.read_fd, FD_SETSIZE - 1), &read_set, nullptr, nullptr, &timeout));

    FD_ZERO(&read_set);
    FD_SET(pipe.read_fd, &read_set);
    EXPECT_EQ(1, selectNow(pipe.read_fd, &read_set));
    EXPECT_TRUE(FD_ISSET(pipe.read_fd, &read_set));
}

/// A descriptor that is closed, and removed from the set before `select`, is not an error:
/// neither for a set that is cleared, nor for the usual `close` and then `FD_CLR` of a server.
TEST(SelectFileDescriptors, ClosedDescriptorRemovedFromSet)
{
    TestPipe closed;
    TestPipe other;
    int closed_fd = closed.read_fd;
    int max_fd = std::max(closed_fd, other.read_fd);
    if (!fitsInSet(max_fd))
        GTEST_SKIP() << "Too many open files for `select`";

    fd_set master_set{};
    FD_ZERO(&master_set);
    FD_SET(closed_fd, &master_set);
    FD_SET(other.read_fd, &master_set);
    closed.closeReadEnd();
    FD_CLR(closed_fd, &master_set);
    EXPECT_FALSE(FD_ISSET(closed_fd, &master_set));

    fd_set read_set = master_set;
    EXPECT_EQ(0, selectNow(max_fd, &read_set));
    other.writeByte();
    read_set = master_set;
    EXPECT_EQ(1, selectNow(max_fd, &read_set));
    EXPECT_TRUE(FD_ISSET(other.read_fd, &read_set));

    /// The descriptor is added when it is already closed.
    FD_ZERO(&read_set);
    FD_SET(closed_fd, &read_set);
    FD_CLR(closed_fd, &read_set);
    EXPECT_EQ(0, selectNow(max_fd, &read_set));

    FD_SET(closed_fd, &read_set);
    FD_ZERO(&read_set);
    EXPECT_EQ(0, selectNow(max_fd, &read_set));
}

/// A closed descriptor in the set is an error, also when the kernel has given its number to another file.
TEST(SelectFileDescriptors, ClosedDescriptorInSet)
{
    if (!descriptorsAreRandomized())
        GTEST_SKIP() << "File descriptors are not randomized";

    TestPipe closed;
    int closed_fd = closed.read_fd;

    fd_set read_set{};
    FD_ZERO(&read_set);
    FD_SET(closed_fd, &read_set);
    closed.closeReadEnd();
    /// Usually takes the kernel descriptor that was just closed.
    TestPipe other;
    other.writeByte();

    errno = 0;
    EXPECT_EQ(-1, selectNow(closed_fd, &read_set));
    EXPECT_EQ(EBADF, errno);

    /// The same if it is added after it was closed.
    FD_ZERO(&read_set);
    FD_SET(closed_fd, &read_set);
    errno = 0;
    EXPECT_EQ(-1, selectNow(closed_fd, &read_set));
    EXPECT_EQ(EBADF, errno);
}

/// The kernel descriptor may be larger than `FD_SETSIZE`: there is no bitmap of that size to overflow.
TEST(SelectFileDescriptors, LargeKernelDescriptor)
{
    if (!descriptorsAreRandomized())
        GTEST_SKIP() << "File descriptors are not randomized";

    TestPipe pipe;
    int fd = ::fcntl(pipe.read_fd, F_DUPFD_CLOEXEC, FD_SETSIZE + 100);
    if (fd < 0)
        GTEST_SKIP() << "The limit of open files is too low: " << errno;

    EXPECT_GE(DB::toKernelFileDescriptor(fd), FD_SETSIZE + 100);
    pipe.writeByte();

    fd_set read_set{};
    FD_ZERO(&read_set);
    FD_SET(fd, &read_set);
    EXPECT_EQ(1, selectNow(fd, &read_set));
    EXPECT_TRUE(FD_ISSET(fd, &read_set));
    EXPECT_EQ(0, ::close(fd));
}

/// A set holds `FD_SETSIZE` descriptors, as with any libc, whatever their numbers are.
/// One more is an error of `select` instead of a write outside of the set.
TEST(SelectFileDescriptors, SetCapacity)
{
    if (!descriptorsAreRandomized())
        GTEST_SKIP() << "File descriptors are not randomized";

    constexpr size_t capacity = FD_SETSIZE;
    TestPipe pipe;
    pipe.writeByte();

    std::vector<int> fds;
    int max_fd = 0;
    while (fds.size() <= capacity)
    {
        int fd = ::fcntl(pipe.read_fd, F_DUPFD_CLOEXEC, 0);
        if (fd < 0)
            break;
        fds.push_back(fd);
        max_fd = std::max(max_fd, fd);
    }

    if (fds.size() > capacity)
    {
        fd_set read_set{};
        FD_ZERO(&read_set);
        for (size_t i = 0; i < capacity; ++i)
            FD_SET(fds[i], &read_set);
        EXPECT_EQ(static_cast<int>(capacity), selectNow(max_fd, &read_set));
        EXPECT_TRUE(FD_ISSET(fds[0], &read_set));
        EXPECT_TRUE(FD_ISSET(fds[capacity - 1], &read_set));

        FD_SET(fds[capacity], &read_set);
        errno = 0;
        EXPECT_EQ(-1, selectNow(max_fd, &read_set));
        EXPECT_EQ(EINVAL, errno);

        FD_ZERO(&read_set);
        FD_SET(fds[capacity], &read_set);
        EXPECT_EQ(1, selectNow(max_fd, &read_set));
    }

    const bool enough_descriptors = fds.size() > capacity;
    for (int fd : fds)
        EXPECT_EQ(0, ::close(fd));
    if (!enough_descriptors)
        GTEST_SKIP() << "The limit of open files is too low";
}

#endif
