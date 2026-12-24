#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <gtest/gtest.h>

#include <base/types.h>

#include "MemoryPeak.h"

#include <limits>

using DB::Kafka::Exception;
using DB::Kafka::ErrorKind;
using DB::Kafka::Protocol::Reader;
using DB::Kafka::Protocol::Writer;
using DB::VectorWithMemoryTracking;

namespace
{

String bytes(std::initializer_list<UInt8> list)
{
    String out;
    for (UInt8 b : list)
        out.push_back(static_cast<char>(b));
    return out;
}

}

TEST(KafkaClientWire, UnsignedVarintRoundTrip)
{
    for (UInt32 v : {0u, 1u, 127u, 128u, 255u, 16383u, 16384u, std::numeric_limits<UInt32>::max()})
    {
        Writer w;
        w.writeUnsignedVarint(v);
        Reader r(w.view());
        EXPECT_EQ(r.readUnsignedVarint(), v);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientWire, UnsignedVarintKnownEncodings)
{
    Writer w;
    w.writeUnsignedVarint(0);
    w.writeUnsignedVarint(1);
    w.writeUnsignedVarint(127);
    w.writeUnsignedVarint(128);
    w.writeUnsignedVarint(300);
    EXPECT_EQ(w.view(), bytes({0x00, 0x01, 0x7F, 0x80, 0x01, 0xAC, 0x02}));
}

TEST(KafkaClientWire, UnsignedVarintTooLongRejected)
{
    const String payload = bytes({0xFF, 0xFF, 0xFF, 0xFF, 0xFF});
    Reader r(payload);
    EXPECT_THROW(r.readUnsignedVarint(), Exception);
}

TEST(KafkaClientWire, ZigzagVarintRoundTripAndKnownEncodings)
{
    for (Int32 v : {0, 1, -1, 63, -64, std::numeric_limits<Int32>::max(), std::numeric_limits<Int32>::min()})
    {
        Writer w;
        w.writeVarint(v);
        Reader r(w.view());
        EXPECT_EQ(r.readVarint(), v);
        EXPECT_TRUE(r.empty());
    }
    // Zig-zag: 0 -> 0, -1 -> 1, 1 -> 2, -2 -> 3, 2 -> 4.
    Writer w;
    w.writeVarint(0);
    w.writeVarint(-1);
    w.writeVarint(1);
    w.writeVarint(-2);
    w.writeVarint(2);
    EXPECT_EQ(w.view(), bytes({0x00, 0x01, 0x02, 0x03, 0x04}));
}

TEST(KafkaClientWire, VarlongRoundTrip)
{
    for (Int64 v :
         {Int64{0}, Int64{1}, Int64{-1}, std::numeric_limits<Int64>::max(), std::numeric_limits<Int64>::min()})
    {
        Writer w;
        w.writeVarlong(v);
        Reader r(w.view());
        EXPECT_EQ(r.readVarlong(), v);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientWire, FixedIntegersAreBigEndian)
{
    Writer w;
    w.writeInt16(0x0102);
    w.writeInt32(0x01020304);
    w.writeInt64(0x0102030405060708);
    EXPECT_EQ(w.view(), bytes({0x01, 0x02, 0x01, 0x02, 0x03, 0x04, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}));

    Reader r(w.view());
    EXPECT_EQ(r.readInt16(), 0x0102);
    EXPECT_EQ(r.readInt32(), 0x01020304);
    EXPECT_EQ(r.readInt64(), 0x0102030405060708);

    Writer wn;
    wn.writeInt32(-1);
    EXPECT_EQ(wn.view(), bytes({0xFF, 0xFF, 0xFF, 0xFF}));
    Reader rn(wn.view());
    EXPECT_EQ(rn.readInt32(), -1);
}

TEST(KafkaClientWire, CompactStringRoundTrip)
{
    const std::vector<String> samples{String{}, String{"x"}, String{"hello"}, String(200, 'a')};
    for (const String & s : samples)
    {
        Writer w;
        w.writeCompactString(s);
        Reader r(w.view());
        EXPECT_EQ(r.readCompactString(), s);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientWire, CompactNullableStringNullPath)
{
    Writer w;
    w.writeCompactNullableString(std::nullopt);
    EXPECT_EQ(w.view(), bytes({0x00}));
    Reader r(w.view());
    EXPECT_EQ(r.readCompactNullableString(), std::nullopt);
}

TEST(KafkaClientWire, NullableStringRoundTrip)
{
    Writer w;
    w.writeNullableString(std::nullopt);
    w.writeNullableString(std::optional<String>{"hi"});
    EXPECT_EQ(w.view(), bytes({0xFF, 0xFF, 0x00, 0x02, 'h', 'i'}));
    Reader r(w.view());
    EXPECT_EQ(r.readNullableString(), std::nullopt);
    EXPECT_EQ(r.readNullableString(), std::optional<String>{"hi"});
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientWire, BytesVariantsRoundTrip)
{
    const String payload = bytes({0x00, 0x01, 0xFF});
    Writer w;
    w.writeBytes(payload);
    w.writeNullableBytes(std::nullopt);
    w.writeCompactBytes(payload);
    w.writeCompactNullableBytes(std::nullopt);
    Reader r(w.view());
    EXPECT_EQ(r.readBytes(), payload);
    EXPECT_EQ(r.readNullableBytes(), std::nullopt);
    EXPECT_EQ(r.readCompactBytes(), payload);
    EXPECT_EQ(r.readCompactNullableBytes(), std::nullopt);
    EXPECT_TRUE(r.empty());
}

/// A string and the bytes of a message are read into a plain `String`, whose allocation the limit of the
/// memory counts and does not refuse, and the one who has sent the message decides how long they are. So
/// the limit is asked before the bytes are copied: what does not fit is refused, and the memory does not go
/// over the limit with it.
TEST(KafkaClientWire, AStringThatDoesNotFitIntoTheMemoryLimitIsRefused)
{
    struct Field
    {
        const char * type;
        size_t size;
        Int64 limit;
        void (*write)(Writer &, const String &);
        /// The size of what was read.
        size_t (*read)(Reader &);
    };

    /// A string of the versions that are not flexible is no longer than 32767 bytes.
    constexpr size_t short_size = 32767;
    constexpr Int64 short_limit = 16 << 10;
    constexpr size_t size = 4 << 20;
    constexpr Int64 limit = 1 << 20;

    const Field fields[] = {
        {"STRING", short_size, short_limit,
            [](Writer & w, const String & s) { w.writeString(s); },
            [](Reader & r) { return r.readString().size(); }},
        {"NULLABLE_STRING", short_size, short_limit,
            [](Writer & w, const String & s) { w.writeNullableString(std::optional<String>{s}); },
            [](Reader & r) { return r.readNullableString().value().size(); }},
        {"COMPACT_STRING", size, limit,
            [](Writer & w, const String & s) { w.writeCompactString(s); },
            [](Reader & r) { return r.readCompactString().size(); }},
        {"COMPACT_NULLABLE_STRING", size, limit,
            [](Writer & w, const String & s) { w.writeCompactNullableString(std::optional<String>{s}); },
            [](Reader & r) { return r.readCompactNullableString().value().size(); }},
        {"BYTES", size, limit,
            [](Writer & w, const String & s) { w.writeBytes(s); },
            [](Reader & r) { return r.readBytes().size(); }},
        {"NULLABLE_BYTES", size, limit,
            [](Writer & w, const String & s) { w.writeNullableBytes(std::optional<String>{s}); },
            [](Reader & r) { return r.readNullableBytes().value().size(); }},
        {"COMPACT_BYTES", size, limit,
            [](Writer & w, const String & s) { w.writeCompactBytes(s); },
            [](Reader & r) { return r.readCompactBytes().size(); }},
        {"COMPACT_NULLABLE_BYTES", size, limit,
            [](Writer & w, const String & s) { w.writeCompactNullableBytes(std::optional<String>{s}); },
            [](Reader & r) { return r.readCompactNullableBytes().value().size(); }},
    };

    for (const auto & field : fields)
    {
        SCOPED_TRACE(field.type);

        Writer w;
        field.write(w, String(field.size, 'x'));
        const String message = w.take();

        size_t read = 0;
        const auto refused = DB::Kafka::Tests::runUnderMemoryLimit(field.limit, [&]
        {
            Reader r(message);
            read = field.read(r);
        });
        EXPECT_TRUE(refused.is_refused);
        EXPECT_EQ(read, 0u);
        /// The exception takes memory as well, which is not little next to the limit of the short strings.
        if (field.limit == limit)
        {
            EXPECT_LE(refused.peak, field.limit);
        }

        const auto fits = DB::Kafka::Tests::runUnderMemoryLimit(1 << 30, [&]
        {
            Reader r(message);
            read = field.read(r);
        });
        EXPECT_FALSE(fits.is_refused);
        EXPECT_EQ(read, field.size);
    }
}

/// A string that is kept in the object itself allocates nothing, so there is nothing to ask the limit for:
/// it is read when the memory is over the limit.
TEST(KafkaClientWire, AStringThatAllocatesNothingIsReadWhenTheMemoryIsOverTheLimit)
{
    Writer w;
    w.writeCompactString("short");
    const String message = w.take();

    String read;
    const auto run = DB::Kafka::Tests::runUnderMemoryLimit(1 << 20, [&]
    {
        const DB::Kafka::Tests::TakenMemory something_else(3 << 20);
        Reader r(message);
        read = r.readCompactString();
    });
    EXPECT_FALSE(run.is_refused);
    EXPECT_GT(run.peak, 1 << 20);
    EXPECT_EQ(read, "short");
}

TEST(KafkaClientWire, CompactArrayRoundTrip)
{
    const VectorWithMemoryTracking<Int32> items{10, 20, 30};
    Writer w;
    w.writeCompactArray(items, [](Writer & wr, Int32 v) { wr.writeInt32(v); });
    Reader r(w.view());
    const auto got = r.readCompactArray<Int32>([](Reader & rd) { return rd.readInt32(); });
    EXPECT_EQ(got, items);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientWire, LegacyArrayRoundTrip)
{
    const VectorWithMemoryTracking<String> items{"a", "bc"};
    Writer w;
    w.writeArray(items, [](Writer & wr, const String & s) { wr.writeString(s); });
    Reader r(w.view());
    const auto got = r.readArray<String>([](Reader & rd) { return rd.readString(); });
    EXPECT_EQ(got, items);
    EXPECT_TRUE(r.empty());
}

/// A null array is not an empty one. Where the schema of a message does not let a field be null, a message
/// that has null there is not a message of the protocol: the Java client refuses it, and it was read as an
/// empty array here.
TEST(KafkaClientWire, ANullArrayIsRefusedWhereTheFieldIsNotNullable)
{
    const auto read_int = [](Reader & rd) { return rd.readInt32(); };
    const auto expect_protocol_error = [](const String & wire, auto && read)
    {
        Reader r(wire);
        try
        {
            read(r);
            FAIL() << "expected throw";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
            EXPECT_FALSE(e.isRetriable());
        }
    };

    /// Legacy ARRAY: a null array is the count -1.
    const String legacy_null = bytes({0xFF, 0xFF, 0xFF, 0xFF});
    expect_protocol_error(legacy_null, [&](Reader & r) { r.readArray<Int32>(read_int); });
    expect_protocol_error(legacy_null, [&](Reader & r) { r.readArr<Int32>(false, read_int); });
    {
        Reader r(legacy_null);
        EXPECT_FALSE(r.readNullableArr<Int32>(false, read_int).has_value());
        EXPECT_TRUE(r.empty());
    }

    /// COMPACT_ARRAY: a null array is 0, and an empty one is 1.
    const String compact_null = bytes({0x00});
    expect_protocol_error(compact_null, [&](Reader & r) { r.readCompactArray<Int32>(read_int); });
    expect_protocol_error(compact_null, [&](Reader & r) { r.readArr<Int32>(true, read_int); });
    {
        Reader r(compact_null);
        EXPECT_FALSE(r.readNullableArr<Int32>(true, read_int).has_value());
        EXPECT_TRUE(r.empty());
    }

    /// An empty array is read as before, by the readers of both kinds of fields.
    const String legacy_empty = bytes({0x00, 0x00, 0x00, 0x00});
    const String compact_empty = bytes({0x01});
    for (const bool compact : {false, true})
    {
        const String & wire = compact ? compact_empty : legacy_empty;
        Reader r(wire);
        EXPECT_TRUE(r.readArr<Int32>(compact, read_int).empty());
        EXPECT_TRUE(r.empty());

        Reader nullable(wire);
        const auto items = nullable.readNullableArr<Int32>(compact, read_int);
        ASSERT_TRUE(items.has_value());
        EXPECT_TRUE(items->empty());
    }
}

TEST(KafkaClientWire, CorruptArrayCountDoesNotReserveHugeMemory)
{
    // COMPACT_ARRAY claiming ~500M elements with 2 bytes of payload.
    Writer w;
    w.writeUnsignedVarint(500'000'000);
    w.writeInt16(0);
    Reader r(w.view());
    EXPECT_THROW(r.readCompactArray<Int16>([](Reader & rd) { return rd.readInt16(); }), Exception);
}

TEST(KafkaClientWire, AnArrayCountDoesNotSizeTheAllocationBeyondTheBytesOfTheMessage)
{
    /// An element that takes 256 bytes in memory, and is a `BYTES` field in the message.
    struct Wide
    {
        char data[256];
    };
    constexpr size_t payload_size = 1 << 20;

    /// The array declares one element for every byte that remains: the largest count that is not refused
    /// at once. The first element is there (so the array is really written to), and the length of the
    /// second one points far behind the end of the message.
    Writer w;
    w.writeInt32(static_cast<Int32>(payload_size));
    w.writeInt32(1);
    String message(w.view());
    message.push_back('x');
    message.append(payload_size - 5, '\x7F');

    const Int64 peak = DB::Kafka::Tests::peakMemoryOf([&]
    {
        Reader r(message);
        size_t decoded = 0;
        try
        {
            r.readArray<Wide>([&](Reader & rd)
            {
                Wide element{};
                const String value = rd.readBytes();
                element.data[0] = value.at(0);
                ++decoded;
                return element;
            });
            FAIL() << "expected throw";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Protocol) << e.message();
        }
        EXPECT_EQ(decoded, 1u);
    });

    /// The declared count would reserve 256 MiB. The reservation is bounded by the bytes of the message.
    EXPECT_LE(peak, static_cast<Int64>(2 * payload_size));
}

TEST(KafkaClientWire, UnderflowIsAProtocolError)
{
    const String one = bytes({0x00});
    Reader r(one);
    try
    {
        r.readInt32();
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_FALSE(e.isRetriable());
    }
}

TEST(KafkaClientWire, TopicIDRoundTrip)
{
    DB::Kafka::TopicID id;
    for (size_t i = 0; i < 16; ++i)
        id.data[i] = static_cast<UInt8>(i + 1);
    Writer w;
    w.writeTopicID(id);
    Reader r(w.view());
    EXPECT_EQ(r.readTopicID(), id);
    EXPECT_EQ(id.toString(), "01020304-0506-0708-090a-0b0c0d0e0f10");
}

TEST(KafkaClientWire, TaggedFieldsSkipUnknownTags)
{
    // 2 tags: tag=1 size=3 data=[1,2,3], tag=42 size=0, then a sentinel byte.
    Writer w;
    w.writeUnsignedVarint(2);
    w.writeUnsignedVarint(1);
    w.writeUnsignedVarint(3);
    w.writeRaw(bytes({1, 2, 3}));
    w.writeUnsignedVarint(42);
    w.writeUnsignedVarint(0);
    w.writeRaw(bytes({0xAA}));

    Reader r(w.view());
    r.skipTaggedFields();
    EXPECT_EQ(r.remaining(), 1);
    EXPECT_EQ(static_cast<UInt8>(r.readRaw(1)[0]), 0xAA);
}

TEST(KafkaClientWire, EmptyTaggedFieldsIsASingleZeroByte)
{
    Writer w;
    w.writeEmptyTaggedFields();
    EXPECT_EQ(w.view(), bytes({0x00}));
    Reader r(w.view());
    r.skipTaggedFields();
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientWire, VersionGuardThrowsNotSupported)
{
    try
    {
        DB::Kafka::Protocol::checkVersionSupported(7, 12, 13, "Metadata");
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
        EXPECT_TRUE(String(e.message()).contains("Metadata v7"));
    }
}
