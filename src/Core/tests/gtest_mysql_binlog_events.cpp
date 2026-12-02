#include <gtest/gtest.h>

#include <Core/MySQL/MySQLBinaryDecimal.h>
#include <Core/MySQL/MySQLBinaryJSON.h>
#include <Core/MySQL/MySQLBinlogEvents.h>
#include <Core/MySQL/MySQLReplicationReader.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/WriteBufferFromString.h>
#include <base/unaligned.h>

#include <zstd.h>

using namespace DB;
using namespace DB::MySQLReplication;

/// The values which a server does not write: what the events of the binary log tell about themselves is not trusted.

namespace
{

using Compression = TransactionPayloadEvent::Compression;

/// An event of `size` bytes whose header tells `size_in_header` (the same if it is zero).
String makeEvent(UInt32 size, UInt32 size_in_header = 0)
{
    String res(size, 'x');
    memset(res.data(), 0, EventHeader::size);
    unalignedStoreLittleEndian<UInt32>(res.data() + 9, size_in_header ? size_in_header : size);
    return res;
}

String compress(const String & data)
{
    String res(ZSTD_compressBound(data.size()), '\0');
    const size_t size = ZSTD_compress(res.data(), res.size(), data.data(), data.size(), 1);
    EXPECT_FALSE(ZSTD_isError(size));
    res.resize(size);
    return res;
}

TransactionPayloadEvent makePayload(const String & payload, Compression compression, std::optional<UInt64> uncompressed_size)
{
    TransactionPayloadEvent event;
    event.compression = compression;
    event.uncompressed_size = uncompressed_size;
    event.payload = payload;
    return event;
}

/// The sizes of the events which the reader returns before the end or before an exception.
VectorWithMemoryTracking<size_t> readSizes(const String & payload, Compression compression, std::optional<UInt64> uncompressed_size, bool & thrown)
{
    TransactionPayloadReader reader(makePayload(payload, compression, uncompressed_size));
    VectorWithMemoryTracking<size_t> sizes;
    thrown = false;
    try
    {
        while (true)
        {
            const std::string_view event = reader.next();
            if (event.empty())
                break;
            sizes.push_back(event.size());
        }
    }
    catch (const Exception &)
    {
        thrown = true;
    }
    return sizes;
}

}

TEST(MySQLTransactionPayloadReader, DeclaredSize)
{
    /// The second event is larger than a block of the decompressor.
    const String events = makeEvent(30) + makeEvent(300000) + makeEvent(50);
    const UInt64 size = events.size();
    using Sizes = VectorWithMemoryTracking<size_t>;

    for (const auto compression : {Compression::None, Compression::ZSTD})
    {
        const String payload = compression == Compression::ZSTD ? compress(events) : events;
        bool thrown = false;

        EXPECT_EQ(readSizes(payload, compression, size, thrown), (Sizes{30, 300000, 50}));
        EXPECT_FALSE(thrown);

        /// The size is not told.
        EXPECT_EQ(readSizes(payload, compression, std::nullopt, thrown), (Sizes{30, 300000, 50}));
        EXPECT_FALSE(thrown);

        /// The events are shorter than it is told: the last event, which commits the transaction, is not returned.
        EXPECT_EQ(readSizes(payload, compression, size + 100, thrown), (Sizes{30, 300000}));
        EXPECT_TRUE(thrown);

        /// The events are longer than it is told.
        EXPECT_EQ(readSizes(payload, compression, size - 1, thrown), (Sizes{30, 300000}));
        EXPECT_TRUE(thrown);
        EXPECT_EQ(readSizes(payload, compression, 40, thrown), (Sizes{30}));
        EXPECT_TRUE(thrown);
        EXPECT_EQ(readSizes(payload, compression, 0, thrown), Sizes{});
        EXPECT_TRUE(thrown);
    }

    /// No events while some are told.
    bool thrown = false;
    EXPECT_EQ(readSizes("", Compression::None, 30, thrown), Sizes{});
    EXPECT_TRUE(thrown);
    EXPECT_EQ(readSizes("", Compression::None, 0, thrown), Sizes{});
    EXPECT_FALSE(thrown);
}

TEST(MySQLTransactionPayloadReader, TruncatedCompressedData)
{
    const String events = makeEvent(30) + makeEvent(50);
    const String payload = compress(events);
    bool thrown = false;

    readSizes(payload, Compression::ZSTD, events.size(), thrown);
    EXPECT_FALSE(thrown);

    /// The end of the frame is missing: it is not the end of the events, whatever was decompressed.
    for (size_t missing = 1; missing <= 4; ++missing)
    {
        const String truncated = payload.substr(0, payload.size() - missing);
        readSizes(truncated, Compression::ZSTD, events.size(), thrown);
        EXPECT_TRUE(thrown) << missing;
        readSizes(truncated, Compression::ZSTD, std::nullopt, thrown);
        EXPECT_TRUE(thrown) << missing;
    }
}

TEST(MySQLTransactionPayloadReader, SizeOfEvent)
{
    /// An event which tells that it is of 4 GiB: the memory is not allocated for what is not there.
    const String events = makeEvent(30) + makeEvent(EventHeader::size, 0xFFFFFFF0);
    using Sizes = VectorWithMemoryTracking<size_t>;

    for (const auto compression : {Compression::None, Compression::ZSTD})
    {
        const String payload = compression == Compression::ZSTD ? compress(events) : events;
        bool thrown = false;

        EXPECT_EQ(readSizes(payload, compression, std::nullopt, thrown), (Sizes{30}));
        EXPECT_TRUE(thrown);
        EXPECT_EQ(readSizes(payload, compression, 30 + 0xFFFFFFF0ULL, thrown), (Sizes{30}));
        EXPECT_TRUE(thrown);
    }

    /// An event which is shorter than its header.
    bool thrown = false;
    EXPECT_EQ(readSizes(makeEvent(EventHeader::size, 5), Compression::None, std::nullopt, thrown), Sizes{});
    EXPECT_TRUE(thrown);
    EXPECT_EQ(readSizes(String(5, 'x'), Compression::None, std::nullopt, thrown), Sizes{});
    EXPECT_TRUE(thrown);
}

TEST(MySQLPayloadReader, WidthOfInteger)
{
    /// The width of a value of an `ENUM` or of a `SET` is told by the event of the table map.
    const String data(16, 'x');
    {
        PayloadReader in(data);
        EXPECT_EQ(in.readUInt(8), 0x7878787878787878ULL);
    }
    {
        PayloadReader in(data);
        EXPECT_THROW(in.readUInt(9), Exception);
    }
    {
        PayloadReader in(data);
        EXPECT_THROW(in.readUIntBigEndian(9), Exception);
    }
}

TEST(MySQLBinaryJSON, DamagedTemporal)
{
    /// An opaque value of the `TIME` type whose packed form is the smallest signed number: it cannot be negated.
    const char data[] = {0x0f, 0x0b, 0x08, 0, 0, 0, 0, 0, 0, 0, static_cast<char>(0x80)};
    WriteBufferFromOwnString out;
    convertBinaryJSONToText(std::string_view(data, sizeof(data)), out, true);
    EXPECT_EQ(out.str(), "\"-00:00:00.000000\"");
}

TEST(MySQLBinaryJSON, EmptyAndNotFinite)
{
    auto convert = [](std::string_view data)
    {
        WriteBufferFromOwnString out;
        convertBinaryJSONToText(data, out, true);
        return out.str();
    };

    /// MySQL writes a value of zero bytes for a `JSON` column which is not nullable and was given `NULL`
    /// in a mode which is not strict, and shows it as `null`.
    EXPECT_EQ(convert(""), "null");
    /// The literal `null`.
    EXPECT_EQ(convert(std::string_view("\x04\x00", 2)), "null");

    /// Bytes after a value: the document is one value.
    EXPECT_THROW(convert(std::string_view("\x04\x00\xff", 3)), Exception);
    EXPECT_THROW(convert(std::string_view("\x05\x01\x00\x00", 4)), Exception);
    EXPECT_THROW(convert(std::string_view("\x0c\x01\x61\x62", 4)), Exception);
    EXPECT_EQ(convert(std::string_view("\x0c\x02\x61\x62", 4)), "\"ab\"");
    /// An empty object and an empty array, with the right size and with one byte more.
    EXPECT_EQ(convert(std::string_view("\x00\x00\x00\x04\x00", 5)), "{}");
    EXPECT_EQ(convert(std::string_view("\x02\x00\x00\x04\x00", 5)), "[]");
    EXPECT_THROW(convert(std::string_view("\x00\x00\x00\x04\x00\x00", 6)), Exception);

    /// A number: 1.5, and the ones which JSON does not have.
    EXPECT_EQ(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf8\x3f", 9)), "1.5");
    EXPECT_THROW(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf8\x7f", 9)), Exception);
    EXPECT_THROW(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf0\x7f", 9)), Exception);
    EXPECT_THROW(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf0\xff", 9)), Exception);
}

TEST(MySQLBinaryDecimal, Groups)
{
    auto read = [](std::initializer_list<UInt8> bytes, UInt32 precision, UInt32 scale)
    {
        String data;
        for (UInt8 byte : bytes)
            data += static_cast<char>(byte);
        return readBinaryDecimal<Int64>(data, precision, scale);
    };

    EXPECT_EQ(read({0x80, 0x00, 0x00, 0x01}, 9, 0), 1);
    EXPECT_EQ(read({0x7F, 0xFF, 0xFF, 0xFE}, 9, 0), -1);
    EXPECT_EQ(read({0xBB, 0x9A, 0xC9, 0xFF}, 9, 0), 999999999);
    EXPECT_EQ(read({0x81, 0x0D, 0xFB, 0x38, 0xD2, 0x04, 0xD2}, 14, 4), 12345678901234);

    /// The bytes of a group hold a larger number than its digits make.
    EXPECT_THROW(read({0xBB, 0x9A, 0xCA, 0x00}, 9, 0), Exception);
    EXPECT_THROW(read({0xFF, 0xFF, 0xFF, 0xFF}, 9, 0), Exception);
    EXPECT_THROW(read({0x00, 0x00, 0x00, 0x00}, 9, 0), Exception);
    EXPECT_THROW(read({0xFF}, 2, 0), Exception);
}
