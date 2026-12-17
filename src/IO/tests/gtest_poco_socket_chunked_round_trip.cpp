#include <gtest/gtest.h>

#include <IO/ReadBufferFromPocoSocketChunked.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromPocoSocketChunked.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <functional>
#include <random>

using namespace DB;

namespace
{

/// Writes through a chunked writer with a `buffer_size` byte buffer and returns what a chunked reader receives.
std::string roundTrip(size_t buffer_size, const std::function<void(WriteBufferFromPocoSocketChunked &)> & write)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    Poco::Net::StreamSocket client;
    client.connect(listener.address());
    Poco::Net::StreamSocket server = listener.acceptConnection();

    {
        WriteBufferFromPocoSocketChunked out(client, buffer_size);
        out.enableChunked();
        write(out);
        out.finalize();
    }
    client.shutdownSend();

    ReadBufferFromPocoSocketChunked in(server);
    in.enableChunked();
    std::string received;
    readStringUntilEOF(received, in);
    return received;
}

}

TEST(WriteBufferFromPocoSocketChunked, FinishChunkTwiceAfterChunkFillsBuffer)
{
    /// The first chunk (4-byte size, 1-byte payload, 4-byte end marker) fills the 9-byte buffer exactly.
    std::string received;
    EXPECT_NO_THROW(received = roundTrip(9, [](WriteBufferFromPocoSocketChunked & out)
    {
        out.write('X');
        out.finishChunk();
        out.next();
        out.finishChunk();
        out.write('Y');
        out.finishChunk();
        out.next();
    }));
    EXPECT_EQ(received, "XY");
}

TEST(WriteBufferFromPocoSocketChunked, RoundTripRandomSequences)
{
    constexpr ssize_t finish_chunk = 0;
    constexpr ssize_t next_buffer = -1;

    std::mt19937 rng(42); /// NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp) deterministic seed, so a failure is reproducible
    for (size_t buffer_size = 5; buffer_size <= 20; ++buffer_size)
    {
        for (size_t iteration = 0; iteration < 100; ++iteration)
        {
            /// A positive operation writes that many bytes.
            std::vector<ssize_t> operations(1 + rng() % 12);
            for (auto & operation : operations)
            {
                operation = static_cast<ssize_t>(rng() % 3) - 1;
                if (operation > 0)
                    operation = static_cast<ssize_t>(1 + rng() % (2 * buffer_size));
            }
            operations.push_back(finish_chunk);
            operations.push_back(next_buffer);

            std::string expected;
            std::string description = fmt::format("buffer size {}:", buffer_size);
            for (ssize_t operation : operations)
            {
                if (operation == finish_chunk)
                    description += " finishChunk()";
                else if (operation == next_buffer)
                    description += " next()";
                else
                {
                    description += fmt::format(" write({})", operation);
                    expected.append(static_cast<size_t>(operation), static_cast<char>('a' + expected.size() % 26));
                }
            }
            SCOPED_TRACE(description);

            std::string received;
            EXPECT_NO_THROW(received = roundTrip(buffer_size, [&](WriteBufferFromPocoSocketChunked & out)
            {
                size_t written = 0;
                for (ssize_t operation : operations)
                {
                    if (operation == finish_chunk)
                        out.finishChunk();
                    else if (operation == next_buffer)
                        out.next();
                    else
                    {
                        out.write(expected.data() + written, static_cast<size_t>(operation));
                        written += static_cast<size_t>(operation);
                    }
                }
            }));
            EXPECT_EQ(received, expected);
        }
    }
}
