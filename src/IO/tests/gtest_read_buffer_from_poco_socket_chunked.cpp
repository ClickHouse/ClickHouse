#include <gtest/gtest.h>

#include <IO/ReadBufferFromPocoSocketChunked.h>
#include <IO/ReadHelpers.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <stdexcept>
#include <string>
#include <vector>

using namespace DB;

namespace
{

/// The size of a chunk as it goes over the wire: 4 bytes, little endian. 0 ends the chunk.
std::string chunkSize(UInt32 size)
{
    std::string bytes(4, '\0');
    for (size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = static_cast<char>((size >> (8 * i)) & 0xFF);
    return bytes;
}

/// Nothing reads `to` meanwhile, so the bytes available there only grow until all of `piece` is there.
void sendAndWait(Poco::Net::StreamSocket & from, Poco::Net::StreamSocket & to, const std::string & piece)
{
    from.sendBytes(piece.data(), static_cast<int>(piece.size()));
    while (static_cast<size_t>(to.available()) < piece.size())
        if (!to.poll(Poco::Timespan(10, 0), Poco::Net::Socket::SELECT_READ))
            throw std::runtime_error("The sent bytes did not arrive");
}

/// What a chunked reader receives when the stream arrives in `pieces`: the first piece is there before the reader
/// starts, and each next one is sent only when the reader has received everything before it and would wait.
std::string receiveInPieces(const std::vector<std::string> & pieces)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    Poco::Net::StreamSocket client;
    client.connect(listener.address());
    Poco::Net::StreamSocket server = listener.acceptConnection();

    sendAndWait(client, server, pieces.front());
    size_t next_piece = 1;

    ReadBufferFromPocoSocketChunked in(server);
    in.enableChunked();
    in.setAsyncCallback([&](int, Poco::Timespan, AsyncEventTimeoutType, const std::string &, uint32_t)
    {
        if (next_piece < pieces.size())
        {
            const std::string & piece = pieces[next_piece];
            ++next_piece;
            sendAndWait(client, server, piece);
        }
        else if (next_piece == pieces.size())
        {
            ++next_piece;
            client.shutdownSend();
            if (!server.poll(Poco::Timespan(10, 0), Poco::Net::Socket::SELECT_READ))
                throw std::runtime_error("The end of the stream did not arrive");
        }
        else
        {
            throw std::runtime_error("The reader waits after the end of the stream");
        }
    });

    std::string received;
    readStringUntilEOF(received, in);
    return received;
}

}

TEST(ReadBufferFromPocoSocketChunked, ChunkSizeSplitAcrossReads)
{
    /// The first read returns 2 of the 4 bytes of the size of the chunk.
    const std::string stream = chunkSize(5) + "Hello" + chunkSize(0);
    EXPECT_EQ(receiveInPieces({stream.substr(0, 2), stream.substr(2)}), "Hello");
}

TEST(ReadBufferFromPocoSocketChunked, ChunkSizeSplitAfterBufferedByte)
{
    /// The read of the data of the first part also returns the first byte of the size of the next part,
    /// and the next read returns only one more byte of it.
    const std::string stream = chunkSize(3) + "abc" + chunkSize(2) + "de" + chunkSize(0);
    EXPECT_EQ(receiveInPieces({stream.substr(0, 8), stream.substr(8, 1), stream.substr(9)}), "abcde");
}

TEST(ReadBufferFromPocoSocketChunked, StreamArrivesOneByteAtATime)
{
    const std::string stream = chunkSize(3) + "abc" + chunkSize(2) + "de" + chunkSize(0) + chunkSize(3) + "fgh" + chunkSize(0);
    std::vector<std::string> pieces;
    for (char byte : stream)
        pieces.emplace_back(1, byte);
    EXPECT_EQ(receiveInPieces(pieces), "abcdefgh");
}
