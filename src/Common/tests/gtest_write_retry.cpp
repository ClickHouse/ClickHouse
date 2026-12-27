#include <gtest/gtest.h>

#if defined(OS_LINUX)

/// glibc defines `sa_handler` (and musl `sigev_notify_thread_id`) as self-referential macros.
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

#include <cerrno>
#include <chrono>
#include <csignal>
#include <ctime>
#include <string>
#include <thread>

#include <fcntl.h>
#include <unistd.h>

#include <base/getThreadId.h>
#include <base/types.h>
#include <Common/IO.h>

namespace
{

void onSignal(int)
{
}

/// Delivers `SIGALRM` to the calling thread every `period_nanoseconds`, through a per-thread kernel
/// timer, like the query profiler. The handler is installed without `SA_RESTART`, so a `write` blocked
/// on a full pipe returns early: with the count of the bytes that went in, or with `EINTR` when none did.
class PeriodicSignalToThisThread
{
public:
    explicit PeriodicSignalToThisThread(Int64 period_nanoseconds)
    {
        struct sigaction sa = {};
        sa.sa_handler = onSignal;
        EXPECT_EQ(sigaction(SIGALRM, &sa, &old_sa), 0);

        struct sigevent sev {};
        sev.sigev_notify = SIGEV_THREAD_ID;
        sev.sigev_signo = SIGALRM;
#if defined(USE_MUSL)
        sev.sigev_notify_thread_id = static_cast<pid_t>(getThreadId());
#else
        sev._sigev_un._tid = static_cast<pid_t>(getThreadId());
#endif
        EXPECT_EQ(timer_create(CLOCK_MONOTONIC, &sev, &timer_id), 0);

        itimerspec period = {{0, period_nanoseconds}, {0, period_nanoseconds}};
        EXPECT_EQ(timer_settime(timer_id, 0, &period, nullptr), 0);
    }

    ~PeriodicSignalToThisThread()
    {
        timer_delete(timer_id);
        sigaction(SIGALRM, &old_sa, nullptr);
    }

private:
    struct sigaction old_sa = {};
    timer_t timer_id = nullptr;
};

}

/// `writeRetry` must hand over every byte exactly once when `write` is interrupted: after `EINTR` it
/// retries from the same position, and after a partial write it continues after the bytes that went in.
TEST(WriteRetry, InterruptedAndPartialWritesToPipe)
{
    int fds[2];
    ASSERT_EQ(pipe(fds), 0);
    /// The smallest pipe the kernel allows (one page), so that the writer blocks often.
    const int capacity = fcntl(fds[1], F_SETPIPE_SZ, 4096);
    ASSERT_GT(capacity, 0);

    std::string data(16 * static_cast<size_t>(capacity), '\0');
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<char>(i * 31 % 251);

    PeriodicSignalToThisThread signals(1'000'000); /// 1 ms

    /// Check that the harness produces both returns that `writeRetry` must handle. Nobody reads yet, so
    /// a write of more than the pipe holds fills it, blocks, and returns the partial count on the next
    /// signal; the next write, into the full pipe, blocks with nothing written and fails with `EINTR`.
    ASSERT_EQ(::write(fds[1], data.data(), 2 * static_cast<size_t>(capacity)), capacity);
    errno = 0;
    ASSERT_EQ(::write(fds[1], data.data(), 1), -1);
    ASSERT_EQ(errno, EINTR);
    std::string drained(capacity, '\0');
    ASSERT_EQ(::read(fds[0], drained.data(), drained.size()), capacity);

    /// A slow reader keeps the pipe full, so the signals interrupt `writeRetry`'s writes, some after a
    /// part of the bytes went in and some before any did.
    std::string received;
    std::thread reader(
        [&]
        {
            char chunk[1000];
            ssize_t res;
            while ((res = ::read(fds[0], chunk, sizeof(chunk))) > 0)
            {
                received.append(chunk, res);
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            EXPECT_EQ(res, 0);
        });

    EXPECT_TRUE(writeRetry(fds[1], data.data(), data.size()));
    /// An empty string writes nothing: a size of 0 means `strlen`, which is 0 for it.
    const std::string empty;
    EXPECT_TRUE(writeRetry(fds[1], empty.data(), empty.size()));
    close(fds[1]);
    reader.join();
    close(fds[0]);

    EXPECT_EQ(received.size(), data.size());
    EXPECT_TRUE(received == data);
}

#endif
