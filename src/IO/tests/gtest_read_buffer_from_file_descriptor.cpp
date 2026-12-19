#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <thread>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>

#include <base/types.h>
#include <Common/filesystemHelpers.h>
#include <Common/Stopwatch.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ForkWriteBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/AsynchronousReadBufferFromFile.h>
#include <IO/SynchronousReader.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Disks/IO/ThreadPoolReader.h>

#include <cstring>
#include <random>

using namespace DB;

/// Test that `rewind` fully resets the buffer state, including the `canceled` flag.
/// This covers the scenario in `AsynchronousMetrics` where `/proc` files are read
/// in a loop: if a read fails and cancels the buffer, the next rewind+read
/// cycle must work without hitting the `chassert` in `ReadBuffer::next`.
TEST(ReadBufferFromFileDescriptor, RewindResetsBufferState)
{
    auto tmp_file = createTemporaryFile("/tmp/");

    {
        WriteBufferFromFile out(tmp_file->path());
        writeString(std::string_view{"hello world\n"}, out);
        out.finalize();
    }

    ReadBufferFromFile buf(tmp_file->path());

    /// First read should work.
    String line;
    readStringUntilEOF(line, buf);
    ASSERT_FALSE(line.empty());

    /// Simulate what happens when `nextImpl` throws: manually cancel the buffer.
    buf.cancel();
    ASSERT_TRUE(buf.isCanceled());

    /// `rewind` must fully reset the buffer.
    buf.rewind();

    ASSERT_FALSE(buf.isCanceled()) << "rewind() must reset the canceled flag";
    ASSERT_EQ(buf.getPosition(), 0) << "rewind() must reset file position to zero";
    ASSERT_EQ(buf.available(), 0) << "rewind() must clear the working buffer";

    /// Reading after rewind must return the same content.
    String line2;
    readStringUntilEOF(line2, buf);
    ASSERT_EQ(line, line2);
}

/// Same test for the asynchronous variant of the buffer.
TEST(AsynchronousReadBufferFromFileDescriptor, RewindResetsBufferState)
{
    auto tmp_file = createTemporaryFile("/tmp/");

    {
        WriteBufferFromFile out(tmp_file->path());
        writeString(std::string_view{"hello world\n"}, out);
        out.finalize();
    }

    SynchronousReader reader;
    AsynchronousReadBufferFromFileWithDescriptorsCache buf(reader, {}, tmp_file->path());

    /// First read should work.
    String line;
    readStringUntilEOF(line, buf);
    ASSERT_FALSE(line.empty());

    /// Simulate what happens when `nextImpl` throws: manually cancel the buffer.
    buf.cancel();
    ASSERT_TRUE(buf.isCanceled());

    /// `rewind` must fully reset the buffer.
    buf.rewind();

    ASSERT_FALSE(buf.isCanceled()) << "rewind() must reset the canceled flag";
    ASSERT_EQ(buf.getPosition(), 0) << "rewind() must reset file position to zero";
    ASSERT_EQ(buf.available(), 0) << "rewind() must clear the working buffer";

    /// Reading after rewind must return the same content.
    String line2;
    readStringUntilEOF(line2, buf);
    ASSERT_EQ(line, line2);
}

#if defined(OS_LINUX)
TEST(WriteBufferFromFileDescriptor, PreservesUnwrittenDataAfterInterruption)
{
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(0, ::pipe(pipe_fds.data()));

    /// One complete PIPE_BUF write succeeds, then the pipe is full and the interruption hook
    /// makes nextImpl() give control back to the caller before the remaining data is written.
    ASSERT_EQ(4096, ::fcntl(pipe_fds[1], F_SETPIPE_SZ, 4096));

    const String data(8192, 'x');
    bool interrupted = false;
    WriteBufferFromFileDescriptor out(pipe_fds[1], data.size());
    out.setCancellationHook([] { return false; }, [&] { return interrupted; });
    writeString(data, out);

    interrupted = true;
    out.next();
    /// The retained suffix must not be counted twice.
    EXPECT_EQ(data.size(), out.count());

    String result(data.size(), '\0');
    ASSERT_EQ(4096, ::read(pipe_fds[0], result.data(), 4096));

    interrupted = false;
    out.finalize();
    EXPECT_EQ(data.size(), out.count());
    ASSERT_EQ(4096, ::read(pipe_fds[0], result.data() + 4096, 4096));
    EXPECT_EQ(data, result);

    ASSERT_EQ(0, ::close(pipe_fds[0]));
    ASSERT_EQ(0, ::close(pipe_fds[1]));
}

TEST(WriteBufferFromFileDescriptor, PreservesFullBufferAfterInterruption)
{
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(0, ::pipe(pipe_fds.data()));
    ASSERT_EQ(4096, ::fcntl(pipe_fds[1], F_SETPIPE_SZ, 4096));

    const String filler(4096, 'f');
    ASSERT_EQ(static_cast<ssize_t>(filler.size()), ::write(pipe_fds[1], filler.data(), filler.size()));

    bool interrupted = true;
    const String preserved(4096, 'p');
    WriteBufferFromFileDescriptor out(pipe_fds[1], preserved.size());
    out.setCancellationHook([] { return false; }, [&] { return interrupted; });
    writeString(preserved, out);
    out.next();

    EXPECT_GT(out.available(), 0);
    EXPECT_EQ(preserved.size(), out.count());

    String result(filler.size(), '\0');
    ASSERT_EQ(static_cast<ssize_t>(result.size()), ::read(pipe_fds[0], result.data(), result.size()));
    EXPECT_EQ(filler, result);

    interrupted = false;
    out.next();

    result.resize(preserved.size());
    ASSERT_EQ(static_cast<ssize_t>(result.size()), ::read(pipe_fds[0], result.data(), result.size()));
    EXPECT_EQ(preserved, result);

    const String appended = " appended";
    writeString(appended, out);
    out.finalize();
    EXPECT_EQ(preserved.size() + appended.size(), out.count());

    result.resize(appended.size());
    ASSERT_EQ(static_cast<ssize_t>(result.size()), ::read(pipe_fds[0], result.data(), result.size()));
    EXPECT_EQ(appended, result);

    ASSERT_EQ(0, ::close(pipe_fds[0]));
    ASSERT_EQ(0, ::close(pipe_fds[1]));
}

TEST(WriteBufferFromFileDescriptor, AppendsPromptlyToStuckSinkAfterInterruption)
{
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(0, ::pipe(pipe_fds.data()));
    ASSERT_EQ(4096, ::fcntl(pipe_fds[1], F_SETPIPE_SZ, 4096));

    const String filler(4096, 'f');
    ASSERT_EQ(static_cast<ssize_t>(filler.size()), ::write(pipe_fds[1], filler.data(), filler.size()));

    /// The reader stays paused while much more data than the buffer holds is appended. Every
    /// flush waits for one poll() timeout and retains the data, so this must not degrade into
    /// one timeout per few appended bytes.
    WriteBufferFromFileDescriptor out(pipe_fds[1], 4096);
    out.setCancellationHook([] { return false; }, [] { return true; });

    const String data(64 * 1024, 'd');
    Stopwatch watch;
    writeString(data, out);
    out.next();
    EXPECT_LT(watch.elapsedMilliseconds(), 10000);
    EXPECT_EQ(data.size(), out.count());

    /// Drain the pipe concurrently while finalizing and check that nothing was lost.
    out.setCancellationHook({});
    String result;
    std::thread reader([&]
    {
        std::array<char, 4096> chunk{};
        ssize_t res = 0;
        while ((res = ::read(pipe_fds[0], chunk.data(), chunk.size())) > 0)
            result.append(chunk.data(), res);
    });
    out.finalize();
    ASSERT_EQ(0, ::close(pipe_fds[1]));
    reader.join();
    EXPECT_EQ(filler + data, result);

    ASSERT_EQ(0, ::close(pipe_fds[0]));
}

TEST(ForkWriteBuffer, DoesNotReplayPreservedPrimarySuffixToSecondary)
{
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(0, ::pipe(pipe_fds.data()));
    ASSERT_EQ(4096, ::fcntl(pipe_fds[1], F_SETPIPE_SZ, 4096));

    const String filler(4096, 'f');
    ASSERT_EQ(static_cast<ssize_t>(filler.size()), ::write(pipe_fds[1], filler.data(), filler.size()));

    bool interrupted = true;
    auto primary = std::make_shared<WriteBufferFromFileDescriptor>(pipe_fds[1], 4096);
    primary->setCancellationHook([] { return false; }, [&] { return interrupted; });

    String mirrored;
    auto secondary = std::make_shared<WriteBufferFromString>(mirrored);
    ForkWriteBuffer fork({primary, secondary});

    const String preserved = "preserved suffix";
    writeString(preserved, fork);
    fork.next();
    EXPECT_EQ(preserved.size(), fork.count());

    String drained(filler.size(), '\0');
    ASSERT_EQ(static_cast<ssize_t>(drained.size()), ::read(pipe_fds[0], drained.data(), drained.size()));

    interrupted = false;
    const String appended = " plus new data";
    writeString(appended, fork);
    fork.finalize();
    EXPECT_EQ(preserved.size() + appended.size(), fork.count());

    EXPECT_EQ(preserved + appended, mirrored);

    ASSERT_EQ(0, ::close(pipe_fds[0]));
    ASSERT_EQ(0, ::close(pipe_fds[1]));
}

/// Another writer of the same pipe (e.g. server logs written from another thread with `2>&1`)
/// can take the room reported by poll() before the buffer writes. The responsive path must not
/// then sleep in a blocking write(): once cancellation is requested and the reader stops, next()
/// has to return promptly. The shared descriptor must not be switched to non-blocking mode.
TEST(WriteBufferFromFileDescriptor, DoesNotBlockWhenAnotherWriterTakesRoom)
{
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(0, ::pipe(pipe_fds.data()));
    ASSERT_GT(::fcntl(pipe_fds[1], F_SETPIPE_SZ, 4096), 0);

    /// The competing writer uses its own non-blocking open file description of the same pipe and
    /// refills the pipe as soon as any room appears.
    const std::string proc_fd_path = "/proc/self/fd/" + std::to_string(pipe_fds[1]);
    const int competitor_fd = ::open(proc_fd_path.c_str(), O_WRONLY | O_CLOEXEC | O_NONBLOCK);
    ASSERT_GE(competitor_fd, 0);

    std::atomic<bool> stop_competitor = false;
    std::thread competitor([&]
    {
        const String chunk(4096, 'c');
        while (!stop_competitor)
        {
            pollfd poll_fd{.fd = competitor_fd, .events = POLLOUT, .revents = 0};
            if (::poll(&poll_fd, 1, 10) > 0)
            {
                [[maybe_unused]] ssize_t res = ::write(competitor_fd, chunk.data(), chunk.size());
            }
        }
    });

    std::atomic<bool> cancelled = false;
    std::atomic<bool> flushed = false;
    const String data(64 * 1024, 'd');
    WriteBufferFromFileDescriptor out(pipe_fds[1], data.size());
    out.setCancellationHook([&] { return cancelled.load(); });
    writeString(data, out);

    std::thread flusher([&]
    {
        out.next();
        flushed = true;
    });

    /// Let the reader free some room repeatedly, so that the buffer and the competitor race for it.
    std::array<char, 4096> drained{};
    for (size_t i = 0; i < 50; ++i)
    {
        EXPECT_GT(::read(pipe_fds[0], drained.data(), drained.size()), 0);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    /// The reader stops: the pipe stays full from now on.
    cancelled = true;
    Stopwatch watch;
    while (!flushed && watch.elapsedMilliseconds() < 10000)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    const bool returned_promptly = flushed;

    /// Unblock the flusher if it is stuck in write(), so the test can finish.
    stop_competitor = true;
    competitor.join();
    while (!flushed)
    {
        pollfd poll_fd{.fd = pipe_fds[0], .events = POLLIN, .revents = 0};
        if (::poll(&poll_fd, 1, 10) > 0)
            EXPECT_GT(::read(pipe_fds[0], drained.data(), drained.size()), 0);
    }
    flusher.join();

    /// The interrupted `next` only discarded the pending bytes; the buffer itself is not cancelled yet.
    out.cancel();

    EXPECT_TRUE(returned_promptly);
    EXPECT_EQ(0, ::fcntl(pipe_fds[1], F_GETFL) & O_NONBLOCK);

    ASSERT_EQ(0, ::close(competitor_fd));
    ASSERT_EQ(0, ::close(pipe_fds[0]));
    ASSERT_EQ(0, ::close(pipe_fds[1]));
}
#endif

namespace
{

/// Random reads, prefetches and seeks on the buffer, each checked against the file content at the position a model tracks.
void checkReadBigAgainstModel(bool with_seeks)
{
    std::mt19937_64 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic seed for reproducible test
    std::string data(3 * 1024 * 1024 + 123, '\0');
    for (auto & c : data)
        c = static_cast<char>(rng());

    auto tmp_file = createTemporaryFile("/tmp/");
    {
        WriteBufferFromFile out(tmp_file->path());
        out.write(data.data(), data.size());
        out.finalize();
    }

    SynchronousReader sync_reader;
    ThreadPoolReader pool_reader(4, 1000000);
    const std::vector<std::pair<std::string, IAsynchronousReader *>> readers{{"SynchronousReader", &sync_reader}, {"ThreadPoolReader", &pool_reader}};

    for (const auto & [reader_name, reader] : readers)
    for (size_t buf_size : {size_t{4097}, size_t{65536}, size_t{131072}})
    for (bool known_size : {true, false})
    {
        SCOPED_TRACE(fmt::format("{}, buffer size {}, file size {}", reader_name, buf_size, known_size ? "known" : "unknown"));

        std::optional<size_t> file_size;
        if (known_size)
            file_size = data.size();
        AsynchronousReadBufferFromFileWithDescriptorsCache buf(*reader, {}, tmp_file->path(), buf_size, -1, nullptr, 0, file_size);

        size_t pos = 0;
        std::string to;
        auto read_and_check = [&](size_t n, bool big)
        {
            to.assign(n, '\0');
            size_t got = big ? buf.readBig(to.data(), n) : buf.read(to.data(), n);
            ASSERT_EQ(got, std::min(n, data.size() - pos)) << "at position " << pos;
            ASSERT_EQ(0, memcmp(to.data(), data.data() + pos, got)) << "wrong bytes at position " << pos;
            pos += got;
        };

        for (size_t i = 0; i < 300; ++i)
        {
            size_t op = rng() % 20;
            if (!with_seeks)
                op = op % 10;

            if (op < 4)
            {
                ASSERT_NO_FATAL_FAILURE(read_and_check(rng() % (3 * buf_size + 1), true));
            }
            else if (op < 7)
            {
                ASSERT_NO_FATAL_FAILURE(read_and_check(rng() % 100, false));
            }
            else if (op < 10)
            {
                buf.prefetch(Priority{});
            }
            else if (op < 13)
            {
                size_t target = rng() % (data.size() + 1);
                ASSERT_EQ(buf.seek(target, SEEK_SET), static_cast<off_t>(target));
                pos = target;
            }
            else if (op < 17)
            {
                size_t back = std::min(pos, 2 * buf_size);
                size_t forward = std::min(data.size() - pos, 2 * buf_size);
                off_t shift = static_cast<off_t>(rng() % (back + forward + 1)) - static_cast<off_t>(back);
                ASSERT_EQ(buf.seek(shift, SEEK_CUR), static_cast<off_t>(pos) + shift);
                pos = static_cast<size_t>(static_cast<off_t>(pos) + shift);
            }
            else
            {
                /// A backward seek of less than one buffer right after a read that may have bypassed the buffer.
                ASSERT_NO_FATAL_FAILURE(read_and_check(2 * buf_size + rng() % buf_size, true));
                if (pos > 0)
                {
                    off_t shift = -static_cast<off_t>(1 + rng() % std::min(pos, buf_size - 1));
                    ASSERT_EQ(buf.seek(shift, SEEK_CUR), static_cast<off_t>(pos) + shift);
                    pos = static_cast<size_t>(static_cast<off_t>(pos) + shift);
                }
            }

            ASSERT_EQ(buf.getPosition(), static_cast<off_t>(pos)) << "after operation " << i;
            if (!with_seeks)
                ASSERT_EQ(buf.count(), pos) << "after operation " << i;
        }

        ASSERT_NO_FATAL_FAILURE(read_and_check(data.size() - pos + 10, true));
        ASSERT_TRUE(buf.eof());
    }
}

}

TEST(AsynchronousReadBufferFromFileDescriptor, ReadBigMatchesFileSequential)
{
    checkReadBigAgainstModel(false);
}

TEST(AsynchronousReadBufferFromFileDescriptor, ReadBigMatchesFileWithSeeks)
{
    checkReadBigAgainstModel(true);
}
