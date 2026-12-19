#include <gtest/gtest.h>

#include "config.h"

#include <Core/MySQL/MySQLBinaryDecimal.h>
#include <Core/MySQL/MySQLBinaryJSON.h>
#include <Core/MySQL/MySQLBinlogEvents.h>
#include <Core/MySQL/MySQLCharset.h>
#include <Core/MySQL/MySQLReplicationReader.h>
#include <Common/DequeWithMemoryTracking.h>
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

/// An event of the type `type` with the body `body`, without a checksum. The type is a number: also of a type
/// which is not known.
String makeEventWithBody(UInt8 type, const String & body)
{
    String res(EventHeader::size, '\0');
    res[4] = static_cast<char>(type);
    unalignedStoreLittleEndian<UInt32>(res.data() + 9, static_cast<UInt32>(EventHeader::size + body.size()));
    return res + body;
}

String makeEventWithBody(EventType type, const String & body)
{
    return makeEventWithBody(static_cast<UInt8>(type), body);
}

/// Parses an event as a parser does it after the format description event of a server which does not write checksums.
/// The body of a format description event of a server which does not write checksums.
String makeFormatDescription()
{
    String description;
    description += String("\x04\x00", 2);
    String version = "5.5.0";
    version.resize(50, '\0');
    description += version;
    description += String(4, '\0');
    description += static_cast<char>(EventHeader::size);
    description += String(200, '\0');
    return description;
}

/// An event refers to the data which it is parsed from (the strings of it are views): the data of the events
/// which the tests parse is kept here, in a container which does not move its elements.
DequeWithMemoryTracking<String> data_of_parsed_events;

Event parseEvent(UInt8 type, const String & body)
{
    EventParser parser;
    parser.parse(makeEventWithBody(EventType::FormatDescription, makeFormatDescription()));
    return parser.parse(data_of_parsed_events.emplace_back(makeEventWithBody(type, body)));
}

Event parseEvent(EventType type, const String & body)
{
    return parseEvent(static_cast<UInt8>(type), body);
}

String fromHex(std::string_view hex)
{
    String res;
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        res += static_cast<char>(std::stoi(String(hex.substr(i, 2)), nullptr, 16));
    return res;
}

String toHex(std::string_view data)
{
    static constexpr char digits[] = "0123456789abcdef";
    String res;
    for (const char c : data)
    {
        res += digits[static_cast<UInt8>(c) >> 4];
        res += digits[static_cast<UInt8>(c) & 0xF];
    }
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
        /// An event reaches the told size, but more events follow it: that event is not returned.
        EXPECT_EQ(readSizes(payload, compression, 30 + 300000, thrown), (Sizes{30}));
        EXPECT_TRUE(thrown);
        EXPECT_EQ(readSizes(payload, compression, 30, thrown), Sizes{});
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

    /// An event which is longer than it tells: the size of the message is 20 or 61, and the body has 62 bytes;
    /// and a body with a byte after the message.
    for (const int message_size : {20, 61})
    {
        String other_size = body;
        other_size[1] = static_cast<char>(message_size * 2);
        EXPECT_THROW(parseEvent(EventType::GTIDTagged, other_size), Exception) << message_size;
    }
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, body + String(1, '\0')), Exception);

    /// The message is read up to its end. The length of the tag is the byte 36 (5 as 0x0a), the tag is the bytes
    /// from 37 to 41, and the fields 4, 5, 6, 8 and 9 follow. With another length of the tag the rest
    /// of the message is not the fields anymore: the tag must not be taken as it is.
    auto with_byte = [&](size_t position, UInt8 value)
    {
        String res = body;
        res[position] = static_cast<char>(value);
        return res;
    };
    for (const UInt8 length : {UInt8(3), UInt8(4), UInt8(6), UInt8(7)})
        EXPECT_THROW(parseEvent(EventType::GTIDTagged, with_byte(36, static_cast<UInt8>(length << 1))), Exception) << static_cast<int>(length);

    /// An empty tag: a GTID without a tag is written without the field, and an empty tag is not taken for no tag.
    {
        String empty_tag = body.substr(0, 36) + String(1, '\0') + body.substr(42);
        empty_tag[1] = static_cast<char>(empty_tag.size() << 1);
        EXPECT_THROW(parseEvent(EventType::GTIDTagged, empty_tag), Exception);
    }

    /// A tag is letters, digits and underscores, and it does not begin with a digit; it is kept in lower case.
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, with_byte(41, UInt8('-'))), Exception);
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, with_byte(37, UInt8('1'))), Exception);
    {
        const Event event = parseEvent(EventType::GTIDTagged, with_byte(41, UInt8('B')));
        EXPECT_EQ(std::get<GTIDEvent>(event.body).gtid->source.tag, "tag_b");
    }
    {
        const Event event = parseEvent(EventType::GTIDTagged, with_byte(41, UInt8('7')));
        EXPECT_EQ(std::get<GTIDEvent>(event.body).gtid->source.tag, "tag_7");
    }

    /// The fields are in the order of their numbers: the field 2 (0x04) in the place of the field 4 (the byte 42).
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, with_byte(42, 0x04)), Exception);
    /// A field which is not known (12 as 0x18) in the place of the last one, the field 9 (the byte 58).
    EXPECT_THROW(parseEvent(EventType::GTIDTagged, with_byte(58, 0x18)), Exception);
    /// The fields which have the default values are not written: an event which ends after the field 6.
    {
        String shorter = body.substr(0, 55);
        shorter[1] = static_cast<char>(55 << 1);
        const Event event = parseEvent(EventType::GTIDTagged, shorter);
        EXPECT_EQ(std::get<GTIDEvent>(event.body).gtid->source.tag, "tag_a");
    }
}

TEST(MySQLEventParser, CompressedQueryOfMariaDB)
{
    /// The event of a statement of MariaDB with `log_bin_compress`: the session, the duration, the length of the name
    /// of the database, the error code, the length of the status variables; the name of the database and a zero byte;
    /// then the header of the compressed data (the length is in one byte), the length and the data of zlib
    /// (a block which is stored as it is).
    const String header = String(4 + 4 + 1 + 2 + 2, '\0') + String(1, '\0');
    const String compressed = fromHex("8108" "7801010800f7ff53454c45435420310a1d0212");

    {
        const Event event = parseEvent(EventType::MariaDBQueryCompressed, header + compressed);
        EXPECT_EQ(std::get<QueryEvent>(event.body).query, "SELECT 1");
    }

    /// The compressed data is the rest of the event: a byte after it is not of an event of a server.
    EXPECT_THROW(parseEvent(EventType::MariaDBQueryCompressed, header + compressed + String(1, '\0')), Exception);
    EXPECT_THROW(parseEvent(EventType::MariaDBQueryCompressed, header + compressed + "SELECT 2"), Exception);
    /// The data which is not whole, and the length which is not the one of the data.
    EXPECT_THROW(parseEvent(EventType::MariaDBQueryCompressed, header + compressed.substr(0, compressed.size() - 1)), Exception);
    EXPECT_THROW(parseEvent(EventType::MariaDBQueryCompressed, header + fromHex("8107" "7801010800f7ff53454c45435420310a1d0212")), Exception);
    EXPECT_THROW(parseEvent(EventType::MariaDBQueryCompressed, header + fromHex("8109" "7801010800f7ff53454c45435420310a1d0212")), Exception);
}

TEST(MySQLEventParser, StatusVariablesOfQuery)
{
    /// The event of a statement: the session, the duration, the length of the name of the database, the error code,
    /// the length of the status variables; the status variables; the name of the database and a zero byte; the statement.
    auto make = [](std::string_view variables)
    {
        String res(4 + 4 + 1 + 2, '\0');
        res += static_cast<char>(variables.size());
        res += '\0';
        res += variables;
        res += '\0';
        res += "SELECT 1";
        return res;
    };

    /// `Q_TIME_ZONE_CODE` with `+03:00`.
    const String time_zone = fromHex("05062b30333a3030");
    {
        const Event event = parseEvent(EventType::Query, make(time_zone));
        const auto & query = std::get<QueryEvent>(event.body);
        EXPECT_EQ(query.time_zone, "+03:00");
        EXPECT_EQ(query.query, "SELECT 1");
    }
    /// The status variables of MariaDB: `Q_XID`, `Q_GTID_FLAGS3` (with and without the number of an `ALTER` statement)
    /// and `Q_CHARACTER_SET_COLLATIONS` with one pair, before the time zone.
    {
        const String mariadb = fromHex("810102030405060708" "8204" "0102030405060708" "8200" "830121002d00");
        const Event event = parseEvent(EventType::Query, make(mariadb + time_zone));
        EXPECT_EQ(std::get<QueryEvent>(event.body).time_zone, "+03:00");
    }
    /// A status variable which is not known: the ones after it cannot be read, and the event is not taken as it is.
    EXPECT_THROW(parseEvent(EventType::Query, make(fromHex("ff") + time_zone)), Exception);
    /// A status variable which is longer than the place of the status variables.
    EXPECT_THROW(parseEvent(EventType::Query, make(fromHex("0506"))), Exception);
}

TEST(MySQLEventParser, TransactionPayloadIsTheRestOfTheEvent)
{
    /// The fields of the header (the type, the length, the value): the size of the payload is 5, there is no
    /// compression, the size without compression is 5; then the end of the header and the payload.
    const String header = String("\x01\x01\x05\x02\x03\xfc\xff\x00\x03\x01\x05\x00", 12);
    {
        const Event event = parseEvent(EventType::TransactionPayload, header + "12345");
        const auto & payload = std::get<TransactionPayloadEvent>(event.body);
        EXPECT_EQ(payload.payload, "12345");
        EXPECT_EQ(payload.uncompressed_size, 5);
    }

    /// An event with bytes after the payload, and an event which ends before the end of the payload.
    EXPECT_THROW(parseEvent(EventType::TransactionPayload, header + "123456"), Exception);
    EXPECT_THROW(parseEvent(EventType::TransactionPayload, header + "1234"), Exception);
}

TEST(MySQLEventParser, EventsOfUnknownTypes)
{
    /// The events which are known not to change the tables.
    for (const UInt8 type : {UInt8(5), UInt8(14), UInt8(29), UInt8(160), UInt8(161), UInt8(163)})
        EXPECT_NO_THROW(parseEvent(type, "any")) << static_cast<int>(type);

    /// An event of a type which is not known: it is skipped only if the server marks it as one which can be skipped.
    for (const UInt8 type : {UInt8(200), UInt8(43), UInt8(171)})
        EXPECT_THROW(parseEvent(type, "any"), Exception) << static_cast<int>(type);
    {
        String event = makeEventWithBody(UInt8(200), "any");
        event[17] = static_cast<char>(0x80);
        EventParser parser;
        parser.parse(makeEventWithBody(EventType::FormatDescription, makeFormatDescription()));
        EXPECT_NO_THROW(parser.parse(event));
    }
}

TEST(MySQLEventParser, PartsOfRowsEventOfMariaDB)
{
    /// The number of the parts, the number of the part, the flags; the first part has the size of the whole event.
    {
        const Event event = parseEvent(EventType::MariaDBPartialRowData,
            String("\x05\x00\x00\x00\x01\x00\x00\x00\x01\x24\x10\x00\x00\x00\x00\x00\x00", 17) + "data");
        const auto & partial = std::get<PartialRowsEvent>(event.body);
        EXPECT_EQ(partial.total_fragments, 5);
        EXPECT_EQ(partial.sequence_number, 1);
        EXPECT_EQ(partial.original_event_size, 4132);
        EXPECT_EQ(partial.data, "data");
    }
    {
        const Event event = parseEvent(EventType::MariaDBPartialRowData, String("\x05\x00\x00\x00\x02\x00\x00\x00\x00", 9) + "more");
        const auto & partial = std::get<PartialRowsEvent>(event.body);
        EXPECT_EQ(partial.sequence_number, 2);
        EXPECT_FALSE(partial.original_event_size.has_value());
        EXPECT_EQ(partial.data, "more");
    }
    EXPECT_THROW(parseEvent(EventType::MariaDBPartialRowData, String("\x05\x00\x00\x00\x02", 5)), Exception);

    /// What the parts make must be a rows event of the size which its header tells (with or without a checksum).
    EventParser parser;
    parser.parse(makeEventWithBody(EventType::FormatDescription, makeFormatDescription()));
    EXPECT_THROW(parser.parseReassembledRows(makeEventWithBody(EventType::Query, "any")), Exception);
    {
        String event = makeEventWithBody(EventType::WriteRowsV1, String(20, '\0'));
        unalignedStoreLittleEndian<UInt32>(event.data() + 9, static_cast<UInt32>(event.size() + 9));
        EXPECT_THROW(parser.parseReassembledRows(event), Exception);
    }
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
    /// An opaque value: the type of the column, the length, and the packed form of a temporal value in eight bytes.
    auto convert = [](ColumnType type, UInt64 packed)
    {
        String data;
        data += static_cast<char>(0x0f);
        data += static_cast<char>(type);
        data += static_cast<char>(0x08);
        for (size_t i = 0; i < 8; ++i)
            data += static_cast<char>(packed >> (8 * i));

        WriteBufferFromOwnString out;
        convertBinaryJSONToText(data, out, true);
        return out.str();
    };
    auto pack_time = [](UInt64 hour, UInt64 minute, UInt64 second, UInt64 microsecond)
    {
        return (((hour << 12) | (minute << 6) | second) << 24) | microsecond;
    };
    auto pack_date_time = [](UInt64 year, UInt64 month, UInt64 day, UInt64 hour, UInt64 minute, UInt64 second, UInt64 microsecond)
    {
        return ((((((year * 13 + month) << 5) | day) << 17) | (hour << 12) | (minute << 6) | second) << 24) | microsecond;
    };
    /// A negative value is the two's complement of the number: it is calculated so that nothing overflows,
    /// as the tests run with the check of the overflows of the unsigned numbers.
    auto negate = [](UInt64 value) { return ~value + 1; };

    /// The edges of the ranges of the servers.
    EXPECT_EQ(convert(ColumnType::Time, pack_time(838, 59, 59, 0)), "\"838:59:59.000000\"");
    EXPECT_EQ(convert(ColumnType::Time, negate(pack_time(838, 59, 59, 0))), "\"-838:59:59.000000\"");
    EXPECT_EQ(convert(ColumnType::Time, pack_time(23, 59, 59, 999999)), "\"23:59:59.999999\"");
    EXPECT_EQ(convert(ColumnType::Time, negate(pack_time(0, 0, 0, 1))), "\"-00:00:00.000001\"");
    EXPECT_EQ(convert(ColumnType::DateTime, pack_date_time(9999, 12, 31, 23, 59, 59, 999999)), "\"9999-12-31 23:59:59.999999\"");
    EXPECT_EQ(convert(ColumnType::DateTime, 0), "\"0000-00-00 00:00:00.000000\"");
    EXPECT_EQ(convert(ColumnType::Timestamp, pack_date_time(2038, 1, 19, 3, 14, 7, 999999)), "\"2038-01-19 03:14:07.999999\"");
    /// The dates which the servers store: without a month and a day, and with a day which the month does not have.
    EXPECT_EQ(convert(ColumnType::Date, pack_date_time(2024, 0, 0, 0, 0, 0, 0)), "\"2024-00-00\"");
    EXPECT_EQ(convert(ColumnType::Date, pack_date_time(2024, 2, 31, 0, 0, 0, 0)), "\"2024-02-31\"");

    /// The packed form has more bits than the ranges need: 63 minutes and 63 seconds.
    EXPECT_THROW(convert(ColumnType::Time, pack_time(1, 63, 63, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::Time, pack_time(0, 60, 0, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::Time, pack_time(0, 0, 60, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::Time, pack_time(0, 0, 0, 1000000)), Exception);
    EXPECT_THROW(convert(ColumnType::Time, pack_time(839, 0, 0, 0)), Exception);
    /// The bits above the ten bits of the hours.
    EXPECT_THROW(convert(ColumnType::Time, pack_time(1024, 0, 0, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::Time, pack_time(1ULL << 20, 0, 0, 0)), Exception);
    /// The smallest signed number: it cannot be negated.
    EXPECT_THROW(convert(ColumnType::Time, 1ULL << 63), Exception);

    EXPECT_THROW(convert(ColumnType::DateTime, pack_date_time(10000, 1, 1, 0, 0, 0, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::DateTime, pack_date_time(2024, 1, 1, 24, 0, 0, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::DateTime, pack_date_time(2024, 1, 1, 0, 60, 0, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::DateTime, pack_date_time(2024, 1, 1, 0, 0, 60, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::DateTime, pack_date_time(2024, 1, 1, 0, 0, 0, 1000000)), Exception);
    EXPECT_THROW(convert(ColumnType::Timestamp, pack_date_time(2024, 1, 1, 0, 0, 63, 0)), Exception);
    /// Only `TIME` is negative.
    EXPECT_THROW(convert(ColumnType::DateTime, negate(pack_date_time(2024, 1, 1, 0, 0, 0, 0))), Exception);
    EXPECT_THROW(convert(ColumnType::Date, negate(pack_date_time(2024, 1, 1, 0, 0, 0, 0))), Exception);
    /// A date is a date with a zero time.
    EXPECT_THROW(convert(ColumnType::Date, pack_date_time(2024, 1, 1, 1, 0, 0, 0)), Exception);
    EXPECT_THROW(convert(ColumnType::Date, pack_date_time(2024, 1, 1, 0, 0, 0, 1)), Exception);
}

TEST(MySQLBinaryJSON, LayoutOfObjectsAndArrays)
{
    auto convert = [](std::string_view hex)
    {
        const String data = fromHex(hex);
        WriteBufferFromOwnString out;
        convertBinaryJSONToText(data, out, true);
        return out.str();
    };

    /// A small object: the number of the elements and the size, the offsets and the lengths of the keys,
    /// the types and the values (or the offsets of the values), the keys, the values.
    EXPECT_EQ(convert("00" "0100" "0c00" "0b000100" "040100" "61"), "{\"a\": true}");
    EXPECT_EQ(convert("00" "0100" "0e00" "0b000100" "0c0c00" "61" "0162"), "{\"a\": \"b\"}");
    EXPECT_EQ(convert("00" "0200" "1400" "12000100" "13000100" "040100" "040200" "6162"), "{\"a\": true, \"b\": false}");

    /// The key is the first byte of the header: there are no bytes of keys after the lists.
    EXPECT_THROW(convert("00" "0100" "0b00" "00000100" "040100"), Exception);
    /// The key is a byte of the list of the values.
    EXPECT_THROW(convert("00" "0100" "0c00" "08000100" "040100" "61"), Exception);
    /// The second key is the first one again.
    EXPECT_THROW(convert("00" "0200" "1400" "12000100" "12000100" "040100" "040200" "6162"), Exception);
    /// The keys which are not one after another.
    EXPECT_THROW(convert("00" "0200" "1400" "13000100" "12000100" "040100" "040200" "6162"), Exception);
    /// The value is the bytes of the key (which are a string of one byte).
    EXPECT_THROW(convert("00" "0100" "0d00" "0b000200" "0c0b00" "0162"), Exception);
    /// The value is the list of the values itself.
    EXPECT_THROW(convert("00" "0100" "0e00" "0b000100" "0c0800" "61" "0162"), Exception);

    /// A small array: a string, and the offset which points to the list.
    EXPECT_EQ(convert("02" "0100" "0900" "0c0700" "0162"), "[\"b\"]");
    EXPECT_THROW(convert("02" "0100" "0900" "0c0400" "0162"), Exception);
    /// More elements than the size has a place for.
    EXPECT_THROW(convert("02" "0300" "0900" "0c0700" "0162"), Exception);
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
    /// A string and a key which are not valid UTF-8: the server keeps them in `utf8mb4`.
    EXPECT_EQ(convert(std::string_view("\x0c\x02\xc3\xa9", 4)), "\"\xc3\xa9\"");
    EXPECT_THROW(convert(std::string_view("\x0c\x01\x80", 3)), Exception);
    EXPECT_THROW(convert(std::string_view("\x0c\x02\xc3\x28", 4)), Exception);
    /// An object with one element: the number of the elements, the size, the offset and the length of the key,
    /// the type and the value of the element (the literal `null`), the key.
    EXPECT_EQ(convert(std::string_view("\x00\x01\x00\x0c\x00\x0b\x00\x01\x00\x04\x00\x00\x61", 13)), "{\"a\": null}");
    EXPECT_THROW(convert(std::string_view("\x00\x01\x00\x0c\x00\x0b\x00\x01\x00\x04\x00\x00\xff", 13)), Exception);
    /// An empty object and an empty array, with the right size and with one byte more.
    EXPECT_EQ(convert(std::string_view("\x00\x00\x00\x04\x00", 5)), "{}");
    EXPECT_EQ(convert(std::string_view("\x02\x00\x00\x04\x00", 5)), "[]");
    EXPECT_THROW(convert(std::string_view("\x00\x00\x00\x04\x00\x00", 6)), Exception);

    /// A number: 1.5, and the ones which JSON does not have.
    EXPECT_EQ(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf8\x3f", 9)), "1.5");
    /// The negative zero keeps its sign, as in the text of MySQL.
    EXPECT_EQ(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\x00\x80", 9)), "-0.0");
    EXPECT_EQ(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\x00\x00", 9)), "0.0");
    EXPECT_THROW(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf8\x7f", 9)), Exception);
    EXPECT_THROW(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf0\x7f", 9)), Exception);
    EXPECT_THROW(convert(std::string_view("\x0b\x00\x00\x00\x00\x00\x00\xf0\xff", 9)), Exception);
}

TEST(MySQLBinaryJSON, OpaqueDecimal)
{
    auto convert = [](const String & data)
    {
        WriteBufferFromOwnString out;
        convertBinaryJSONToText(data, out, true);
        return out.str();
    };

    /// An opaque value: the type of the column (`DECIMAL` is 246), the length, then the precision, the scale
    /// and the value: `DECIMAL(1, 0)` takes one byte, `DECIMAL(10, 2)` takes five.
    EXPECT_EQ(convert(String("\x0f\xf6\x03\x01\x00\x81", 6)), "1");
    EXPECT_EQ(convert(String("\x0f\xf6\x07\x0a\x02\x80\x00\x00\x7b\x2d", 10)), "123.45");

    /// The values as MySQL 8.0 writes them: arrays of one number. The precision is the one of the value of the server,
    /// not of a column: 9 for `CAST(1 AS DECIMAL(1, 0))`, 10 for `CAST(-0.5 AS DECIMAL(3, 1))`, 66 for a value
    /// of `DECIMAL(65, 30)`, 72 for a number of 65 digits; and a literal with 40 digits of the fraction.
    EXPECT_EQ(convert(fromHex("0201000f000f0700f606090080000001")), "[1]");
    EXPECT_EQ(convert(fromHex("02010010000f0700f6070a017ffffffffa")), "[-0.5]");
    EXPECT_EQ(convert(fromHex("02010018000f0700f60f1d1480000000000000000000000000")), "[0.00000000000000000000]");
    EXPECT_EQ(convert(fromHex(
        "02010029000f0700f620421e7a0a1f00c4653600c4653600c4653600c4653600c4653600c4653600fc18")),
        "[-99999999999999999999999999999999999.999999999999999999999999999999]");
    EXPECT_EQ(convert(fromHex(
        "0201002b000f0700f6224800800000633b9ac9ff3b9ac9ff3b9ac9ff3b9ac9ff3b9ac9ff3b9ac9ff3b9ac9ff")),
        "[99999999999999999999999999999999999999999999999999999999999999999]");
    EXPECT_EQ(convert(fromHex("0ff615292880075bcd1500bc614e35b7bf87350e34c01ed2")), "0.1234567890123456789012345678901234567890");

    /// More digits than a value of the server can have.
    EXPECT_THROW(convert(fromHex("0ff6275200") + String(37, '\x80')), Exception);

    /// The length tells about more bytes than the value of this precision and scale takes, or about less:
    /// a damaged value, not a number with something after it.
    EXPECT_THROW(convert(String("\x0f\xf6\x04\x01\x00\x81\xff", 7)), Exception);
    EXPECT_THROW(convert(String("\x0f\xf6\x08\x0a\x02\x80\x00\x00\x7b\x2d\x00", 11)), Exception);
    EXPECT_THROW(convert(String("\x0f\xf6\x06\x0a\x02\x80\x00\x00\x7b", 9)), Exception);
    EXPECT_THROW(convert(String("\x0f\xf6\x02\x01\x00", 5)), Exception);
}

TEST(MySQLCharset, AsServersSend)
{
    /// The values are the bytes which the servers keep, and the results are what the servers send for them to a client
    /// which reads in `utf8mb4` (MySQL 5.7, 8.0, 8.4, 9.7, MariaDB 10.4 and 13.0, unless another is told).
    bool is_exact = false;
    auto convert = [&](const String & charset, std::string_view hex)
    {
        CharsetConverter converter(charset);
        String res;
        is_exact = converter.convert(fromHex(hex), res);
        return toHex(res);
    };

    /// A unit of `ucs2` is a character, a surrogate too, and two surrogates are not one character.
    EXPECT_EQ(convert("ucs2", "0041d8000042"), "41eda08042");
    EXPECT_EQ(convert("ucs2", "0041dc000042"), "41edb08042");
    EXPECT_EQ(convert("ucs2", "d83dde00"), "eda0bdedb880");
    EXPECT_EQ(convert("ucs2", "00410416"), "41d096");

    /// In `utf16` two surrogates are one character, and the servers do not keep a surrogate without its pair.
    EXPECT_EQ(convert("utf16", "d83dde00"), "f09f9880");
    EXPECT_EQ(convert("utf16le", "3dd800de"), "f09f9880");
    EXPECT_THROW(convert("utf16", "0041d8000042"), Exception);
    EXPECT_THROW(convert("utf16", "dc00d800"), Exception);
    EXPECT_THROW(convert("utf16", "0041d800"), Exception);
    EXPECT_THROW(convert("utf16le", "410000d84200"), Exception);

    /// MariaDB keeps a surrogate in `utf32`; no server keeps a number which is more than the last character.
    EXPECT_EQ(convert("utf32", "000000410000d80000000042"), "41eda08042");
    EXPECT_EQ(convert("utf32", "0001f600"), "f09f9880");
    EXPECT_THROW(convert("utf32", "00110000"), Exception);

    /// A part of a unit.
    EXPECT_THROW(convert("ucs2", "004100"), Exception);
    EXPECT_THROW(convert("utf32", "000000"), Exception);

    /// The single-byte character sets are converted by the tables of the servers. A byte for which a character set
    /// has no character is a question mark, and it is told: the value is not exact.
    EXPECT_EQ(convert("latin1", "41e98042"), "41c3a9e282ac42");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert("cp1251", "c6e8"), "d096d0b8");
    EXPECT_EQ(convert("koi8u", "95"), "e280a2");
    EXPECT_EQ(convert("tis620", "80a1"), "c280e0b881");
    EXPECT_EQ(convert("swe7", "5b5c5d"), "c384c396c385");
    EXPECT_EQ(convert("armscii8", "b2"), "d4b1");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert("cp1250", "41814a"), "413f4a");
    EXPECT_FALSE(is_exact);
    /// MySQL before 8.0 and MariaDB keep such bytes in `ascii`.
    EXPECT_EQ(convert("ascii", "41e9"), "413f");
    EXPECT_FALSE(is_exact);

#if USE_ICU
    /// The multi-byte character sets are converted by the ICU library. `euckr` of MySQL is the extended one
    /// of Windows: these are the characters which are not in the standard.
    EXPECT_EQ(convert("euckr", "9f41b0a1"), "ec9aa8eab080");
    EXPECT_EQ(convert("gbk", "41a1a142"), "41e3808042");
    EXPECT_EQ(convert("sjis", "41889f42"), "41e4ba9c42");
    EXPECT_EQ(convert("cp932", "8160"), "efbd9e");
    EXPECT_EQ(convert("big5", "41a44042"), "41e4b88042");
    EXPECT_EQ(convert("ujis", "a4a2"), "e38182");
    EXPECT_EQ(convert("gb18030", "8139ef309439da33"), "e39081f09f92a9");
    EXPECT_TRUE(is_exact);

    /// The bytes of ASCII are the characters of ASCII in the servers, also where the tables of the library
    /// have other control characters.
    EXPECT_EQ(convert("sjis", "411a1c7f"), "411a1c7f");
    EXPECT_EQ(convert("cp932", "411a1c7f"), "411a1c7f");

    /// A character which the character set has and Unicode does not is a question mark, and it is told.
    EXPECT_EQ(convert("sjis", "4185404142"), "413f4142");
    EXPECT_FALSE(is_exact);
    EXPECT_EQ(convert("cp932", "41eb404142"), "413f4142");
    EXPECT_FALSE(is_exact);

    /// The tables of the library are not the ones of the servers in the areas of the vendors and of the users:
    /// for these characters a server sends a question mark, and the library has characters of the private use area.
    EXPECT_EQ(convert("gbk", "41a2ab42"), "41ee9da642");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert("big5", "41c8a142"), "41ef9fab42");

    /// The bytes which are not a character of the character set: the servers do not keep such a value.
    EXPECT_THROW(convert("gbk", "41813042"), Exception);
    EXPECT_THROW(convert("gbk", "4181"), Exception);
    EXPECT_THROW(convert("sjis", "4181ff42"), Exception);
    EXPECT_THROW(convert("euckr", "41b0"), Exception);
#endif

    /// A value of a key must identify the string: of the bytes with the same character, only the one which
    /// the character is converted back to is exact.
    auto convert_key = [&](const String & charset, std::string_view hex)
    {
        CharsetConverter converter(charset);
        String res;
        is_exact = converter.convertKey(fromHex(hex), res);
        return toHex(res);
    };
    EXPECT_EQ(convert_key("armscii8", "28"), "28");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert_key("armscii8", "a5"), "28");
    EXPECT_FALSE(is_exact);
    EXPECT_EQ(convert_key("latin1", "41e98042"), "41c3a9e282ac42");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert_key("cp1250", "41814a"), "413f4a");
    EXPECT_FALSE(is_exact);
    EXPECT_EQ(convert_key("ucs2", "0041d800"), "41eda080");
    EXPECT_TRUE(is_exact);
#if USE_ICU
    EXPECT_EQ(convert_key("gbk", "41a1a142"), "41e3808042");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert_key("sjis", "411a1c7f"), "411a1c7f");
    EXPECT_TRUE(is_exact);
    /// The same character is in two areas of `cp932`: the ones of NEC and of IBM.
    EXPECT_EQ(convert_key("cp932", "fa5c"), "e7ba8a");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert_key("cp932", "ed40"), "e7ba8a");
    EXPECT_FALSE(is_exact);
#endif
}

TEST(MySQLCharset, TextWhichIsNotChecked)
{
    /// The text of a statement: what is not valid is replaced, and it is told.
    auto convert = [](const String & charset, std::string_view hex, bool & is_exact)
    {
        CharsetConverter converter(charset);
        String res;
        is_exact = converter.convertReplacingInvalid(fromHex(hex), res);
        return toHex(res);
    };

    bool is_exact = false;
    EXPECT_EQ(convert("utf16", "00410042", is_exact), "4142");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert("utf16", "0041d8000042", is_exact), "41efbfbd42");
    EXPECT_FALSE(is_exact);
    EXPECT_EQ(convert("utf16", "004100", is_exact), "41efbfbd");
    EXPECT_FALSE(is_exact);
    EXPECT_EQ(convert("utf32", "0000004100110000", is_exact), "41efbfbd");
    EXPECT_FALSE(is_exact);
    EXPECT_EQ(convert("latin1", "41e942", is_exact), "41c3a942");
    EXPECT_TRUE(is_exact);

#if USE_ICU
    EXPECT_EQ(convert("gbk", "41a1a142", is_exact), "41e3808042");
    EXPECT_TRUE(is_exact);
    EXPECT_EQ(convert("gbk", "41813042", is_exact), "41efbfbd3042");
    EXPECT_FALSE(is_exact);
#endif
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
