#include <gtest/gtest.h>

#include "config.h"

#if USE_LIBURING

#include <Disks/IO/IOUringReader.h>

#include <chrono>
#include <cstring>
#include <memory>
#include <string_view>
#include <thread>

#include <sys/ioctl.h>
#include <unistd.h>

using namespace DB;


TEST(IOUringReader, ShortReadIsResumedAfterReadBytes)
{
    IOUringReader reader(16);
    if (!reader.isSupported())
        GTEST_SKIP() << "io_uring is not supported by this system";

    int fds[2];
    ASSERT_EQ(pipe(fds), 0);

    /// A pipe returns only the bytes written so far, so the first completion is a short read.
    ASSERT_EQ(write(fds[1], "ABCDEFGH", 8), 8);

    char buf[16];
    std::memset(buf, '?', sizeof(buf));

    IAsynchronousReader::Request request;
    request.descriptor = std::make_shared<IAsynchronousReader::LocalFileDescriptor>(fds[0]);
    request.offset = 0;
    request.size = sizeof(buf);
    request.buf = buf;
    auto future = reader.submit(request);

    int available = 0;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do
    {
        std::this_thread::yield();
        ASSERT_EQ(ioctl(fds[0], FIONREAD, &available), 0);
    } while (available > 0 && std::chrono::steady_clock::now() < deadline);
    ASSERT_EQ(available, 0);

    ASSERT_EQ(write(fds[1], "IJKLMNOP", 8), 8);
    close(fds[1]);

    auto result = future.get();
    close(fds[0]);

    EXPECT_EQ(result.size, sizeof(buf));
    EXPECT_EQ(std::string_view(buf, sizeof(buf)), "ABCDEFGHIJKLMNOP");
}

#endif
