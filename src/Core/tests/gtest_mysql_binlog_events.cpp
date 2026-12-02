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

/// An event of the type `type` with the body `body`, without a checksum.
String makeEventWithBody(EventType type, const String & body)
{
    String res(EventHeader::size, '\0');
    res[4] = static_cast<char>(type);
    unalignedStoreLittleEndian<UInt32>(res.data() + 9, static_cast<UInt32>(EventHeader::size + body.size()));
    return res + body;
}

/// Parses an event as a parser does it after the format description event of a server which does not write checksums.
Event parseEvent(EventType type, const String & body)
{
    String description;
    description += String("\x04\x00", 2);
    String version = "5.5.0";
    version.resize(50, '\0');
    description += version;
    description += String(4, '\0');
    description += static_cast<char>(EventHeader::size);
    description += String(200, '\0');

    EventParser parser;
    parser.parse(makeEventWithBody(EventType::FormatDescription, description));
    return parser.parse(makeEventWithBody(type, body));
}

String fromHex(std::string_view hex)
{
    String res;
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        res += static_cast<char>(std::stoi(String(hex.substr(i, 2)), nullptr, 16));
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

TEST(MySQLEventParser, TaggedGTID)
{
    /// An event of MySQL 8.4: the version of the format is 1, the size is the size of the body, no field is required
    /// to be known; then the flags, the UUID, the number 51, the tag `tag_a` and eight fields which are not read.
    const String body = fromHex(
        "027c00000002d50215039d036cb503590322c503f102090379035503262102885604cc060a7461675f6108180a240c7f3ca161a8ab610610f90412ebd009");
    ASSERT_EQ(body.size(), 62);

    {
        const Event event = parseEvent(EventType::GTIDTagged, body);
        const auto & gtid = std::get<GTIDEvent>(event.body).gtid;
        ASSERT_TRUE(gtid.has_value());
        EXPECT_EQ(gtid->number, 51);
        EXPECT_EQ(gtid->source.tag, "tag_a");
    }

    /// The third integer of the header is the number of the last field which a reader must know, plus one.
    /// The integers are written shifted by one bit when they fit into seven bits.
    auto with_required_fields = [&](UInt8 required_fields)
    {
        String res = body;
        res[2] = static_cast<char>(required_fields << 1);
        return res;
    };

    /// The twelve fields of MySQL 8.4 and 9.7 are known.
    for (UInt8 required_fields = 0; required_fields <= 12; ++required_fields)
        EXPECT_NO_THROW(parseEvent(EventType::GTIDTagged, with_required_fields(required_fields))) << static_cast<int>(required_fields);

    /// A field after them which must be known: an event of a newer format, which is not taken for a known one.
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, with_required_fields(13)), Exception);
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, with_required_fields(60)), Exception);

    /// Another version of the format of the serialization.
    {
        String other_version = body;
        other_version[0] = 0x04;
        EXPECT_THROW(parseEvent(EventType::GTIDTagged, other_version), Exception);
    }

    /// An event which is shorter than it tells.
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, body.substr(0, body.size() - 1)), Exception);
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, body.substr(0, 20)), Exception);
}

TEST(MySQLEventParser, MariaDBGTIDWithXA)
{
    /// The sequence number, the domain, the flags; then what the flags tell about.
    auto make_body = [](UInt8 flags, const String & rest)
    {
        String res(13, '\0');
        res[0] = 7;
        res[12] = static_cast<char>(flags);
        return res + rest;
    };

    constexpr UInt8 flag_group_commit_id = 2;
    constexpr UInt8 flag_prepared_xa = 64;
    constexpr UInt8 flag_completed_xa = 128;

    const String commit_id(8, '\1');
    /// The format, the lengths of the two parts and the parts.
    const String xid = String("\x01\x00\x00\x00\x03\x02", 6) + "abc" + "de";

    {
        const Event event = parseEvent(EventType::MariaDBGTID, make_body(0, ""));
        const auto & gtid = std::get<GTIDEvent>(event.body);
        EXPECT_TRUE(gtid.is_mariadb);
        EXPECT_EQ(gtid.mariadb_sequence_number, 7);
        EXPECT_TRUE(gtid.mariadb_prepared_xid.empty());
    }

    String prepared_xid;
    {
        const Event event = parseEvent(EventType::MariaDBGTID, make_body(flag_prepared_xa, xid));
        prepared_xid = std::get<GTIDEvent>(event.body).mariadb_prepared_xid;
        EXPECT_FALSE(prepared_xid.empty());
    }
    {
        const Event event = parseEvent(EventType::MariaDBGTID, make_body(flag_group_commit_id | flag_prepared_xa, commit_id + xid));
        EXPECT_EQ(std::get<GTIDEvent>(event.body).mariadb_prepared_xid, prepared_xid);
    }
    {
        const Event event = parseEvent(EventType::MariaDBGTID, make_body(flag_completed_xa, xid));
        EXPECT_TRUE(std::get<GTIDEvent>(event.body).mariadb_prepared_xid.empty());
    }

    /// The flags tell that the identifier is there, and the event ends before the end of it: a damaged event,
    /// not an event without an XA transaction.
    for (const UInt8 flags : {flag_prepared_xa, flag_completed_xa})
    {
        for (size_t size = 0; size < xid.size(); ++size)
            EXPECT_THROW(parseEvent(EventType::MariaDBGTID, make_body(flags, xid.substr(0, size))), Exception) << size;
        for (size_t size = 0; size < commit_id.size() + xid.size(); ++size)
            EXPECT_THROW(parseEvent(EventType::MariaDBGTID,
                make_body(flags | flag_group_commit_id, (commit_id + xid).substr(0, size))), Exception) << size;
    }
    for (size_t size = 0; size < commit_id.size(); ++size)
        EXPECT_THROW(parseEvent(EventType::MariaDBGTID, make_body(flag_group_commit_id, commit_id.substr(0, size))), Exception) << size;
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
