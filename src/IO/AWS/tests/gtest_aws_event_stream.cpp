#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/EventStream.h>

#include <Common/Exception.h>
#include <Common/Hex.h>
#include <IO/ReadBufferFromString.h>

#include <gtest/gtest.h>

#include <initializer_list>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int INCORRECT_DATA;
}

/// The messages are encoded by another implementation of the format: the first three are the test vectors
/// of the reference one (`aws-c-event-stream`), and the checksums of the others are of `zlib.crc32` of Python.

namespace
{

String fromHex(std::string_view hex)
{
    String res(hex.size() / 2, '\0');
    for (size_t i = 0; i < res.size(); ++i)
        res[i] = static_cast<char>(unhex2(hex.data() + 2 * i));
    return res;
}

constexpr std::string_view EMPTY_MESSAGE = "000000100000000005c248eb7d98c8ff";

constexpr std::string_view MESSAGE_WITH_PAYLOAD = "0000001d00000000fd528c5a7b27666f6f273a27626172277dc3653936";

constexpr std::string_view MESSAGE_WITH_HEADER
    = "0000003d0000002007fd83960c636f6e74656e742d747970650700106170706c69636174696f6e2f6a736f6e"
      "7b27666f6f273a27626172277d8d9c08b1";

/// A header of every type of a value.
constexpr std::string_view MESSAGE_WITH_ALL_TYPES
    = "0000007200000061dc853d0801740001660102693802fb0369313603fed40369333204000186a00369363405fffffffed5fa0e00"
      "0562797465730600036162630373747207000474657874027473080000018bcfe56800047575696409000102030405060708090a"
      "0b0c0d0e0f7829ab0eb0";

/// An event of `ConverseStream` of Amazon Bedrock.
constexpr std::string_view EVENT
    = "0000007e00000057d6cf45900b3a6576656e742d74797065070011636f6e74656e74426c6f636b44656c74610d3a636f6e74656e"
      "742d747970650700106170706c69636174696f6e2f6a736f6e0d3a6d6573736167652d747970650700056576656e747b2264656c"
      "7461223a7b2274657874223a224869227d7d48768d49";

/// An error that Amazon Bedrock reports inside a stream.
constexpr std::string_view EXCEPTION
    = "00000090000000618e91a9b70f3a657863657074696f6e2d747970650700137468726f74746c696e67457863657074696f6e0d3a"
      "636f6e74656e742d747970650700106170706c69636174696f6e2f6a736f6e0d3a6d6573736167652d7479706507000965786365"
      "7074696f6e7b226d657373616765223a22546f6f206d616e79207265717565737473227de67f8005";

void expectError(const String & data, int code)
{
    ReadBufferFromString in(data);
    AWS::EventStreamMessage message;
    try
    {
        AWS::readEventStreamMessage(in, message);
        FAIL() << "No exception for " << data.size() << " bytes";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), code) << e.message();
    }
}

}

TEST(AWSEventStream, EmptyStream)
{
    String data;
    ReadBufferFromString in(data);
    AWS::EventStreamMessage message;
    EXPECT_FALSE(AWS::readEventStreamMessage(in, message));
}

TEST(AWSEventStream, EmptyMessage)
{
    String data = fromHex(EMPTY_MESSAGE);
    ReadBufferFromString in(data);
    AWS::EventStreamMessage message;

    ASSERT_TRUE(AWS::readEventStreamMessage(in, message));
    EXPECT_TRUE(message.headers.empty());
    EXPECT_TRUE(message.payload.empty());
    EXPECT_EQ(message.getHeader(":message-type"), "");

    EXPECT_FALSE(AWS::readEventStreamMessage(in, message));
}

TEST(AWSEventStream, Payload)
{
    String data = fromHex(MESSAGE_WITH_PAYLOAD);
    ReadBufferFromString in(data);
    AWS::EventStreamMessage message;

    ASSERT_TRUE(AWS::readEventStreamMessage(in, message));
    EXPECT_TRUE(message.headers.empty());
    EXPECT_EQ(message.payload, "{'foo':'bar'}");
}

TEST(AWSEventStream, Header)
{
    String data = fromHex(MESSAGE_WITH_HEADER);
    ReadBufferFromString in(data);
    AWS::EventStreamMessage message;

    ASSERT_TRUE(AWS::readEventStreamMessage(in, message));
    ASSERT_EQ(message.headers.size(), 1u);
    EXPECT_EQ(message.getHeader("content-type"), "application/json");
    EXPECT_EQ(message.payload, "{'foo':'bar'}");
}

TEST(AWSEventStream, TypesOfHeaders)
{
    String data = fromHex(MESSAGE_WITH_ALL_TYPES);
    ReadBufferFromString in(data);
    AWS::EventStreamMessage message;

    ASSERT_TRUE(AWS::readEventStreamMessage(in, message));
    EXPECT_EQ(message.headers.size(), 10u);
    EXPECT_EQ(message.getHeader("t"), "true");
    EXPECT_EQ(message.getHeader("f"), "false");
    EXPECT_EQ(message.getHeader("i8"), "-5");
    EXPECT_EQ(message.getHeader("i16"), "-300");
    EXPECT_EQ(message.getHeader("i32"), "100000");
    EXPECT_EQ(message.getHeader("i64"), "-5000000000");
    EXPECT_EQ(message.getHeader("bytes"), "abc");
    EXPECT_EQ(message.getHeader("str"), "text");
    EXPECT_EQ(message.getHeader("ts"), "1700000000000");
    EXPECT_EQ(message.getHeader("uuid"), "00010203-0405-0607-0809-0a0b0c0d0e0f");
    EXPECT_EQ(message.payload, "x");
}

TEST(AWSEventStream, Sequence)
{
    String data = fromHex(EVENT) + fromHex(EMPTY_MESSAGE) + fromHex(EXCEPTION);
    ReadBufferFromString in(data);
    AWS::EventStreamMessage message;

    ASSERT_TRUE(AWS::readEventStreamMessage(in, message));
    EXPECT_EQ(message.getHeader(":message-type"), "event");
    EXPECT_EQ(message.getHeader(":event-type"), "contentBlockDelta");
    EXPECT_EQ(message.getHeader(":content-type"), "application/json");
    EXPECT_EQ(message.payload, R"({"delta":{"text":"Hi"}})");

    /// Nothing of the previous message is left in the next one.
    ASSERT_TRUE(AWS::readEventStreamMessage(in, message));
    EXPECT_TRUE(message.headers.empty());
    EXPECT_TRUE(message.payload.empty());

    ASSERT_TRUE(AWS::readEventStreamMessage(in, message));
    EXPECT_EQ(message.getHeader(":message-type"), "exception");
    EXPECT_EQ(message.getHeader(":exception-type"), "throttlingException");
    EXPECT_EQ(message.getHeader(":event-type"), "");
    EXPECT_EQ(message.payload, R"({"message":"Too many requests"})");

    EXPECT_FALSE(AWS::readEventStreamMessage(in, message));
}

TEST(AWSEventStream, TruncatedStream)
{
    String data = fromHex(MESSAGE_WITH_HEADER);

    /// The stream ends inside the prelude, inside the headers, inside the payload, and inside the checksum.
    for (size_t size : std::initializer_list<size_t>{1, 11, 12, 30, 50, data.size() - 1})
        expectError(data.substr(0, size), ErrorCodes::CANNOT_READ_ALL_DATA);

    /// A message without headers and without a payload, which ends inside its checksum.
    expectError(fromHex(EMPTY_MESSAGE).substr(0, 15), ErrorCodes::CANNOT_READ_ALL_DATA);
}

TEST(AWSEventStream, CorruptedMessage)
{
    String original = fromHex(MESSAGE_WITH_HEADER);

    /// Every byte of a message is under a checksum: of the prelude, or of the message.
    for (size_t pos = 0; pos < original.size(); ++pos)
    {
        String data = original;
        data[pos] = static_cast<char>(data[pos] ^ 0x10);
        expectError(data, ErrorCodes::CHECKSUM_DOESNT_MATCH);
    }
}

TEST(AWSEventStream, NotAStreamOfEvents)
{
    /// What a proxy answers with instead of the service. Its first bytes are not taken for a length to allocate.
    expectError("<html><body>502 Bad Gateway</body></html>", ErrorCodes::CHECKSUM_DOESNT_MATCH);
    expectError(R"({"message":"The security token included in the request is invalid."})", ErrorCodes::CHECKSUM_DOESNT_MATCH);
}

TEST(AWSEventStream, ImpossibleLengths)
{
    /// The preludes have the right checksums.

    /// A message is not shorter than its prelude and its checksum.
    expectError(fromHex("0000000f00000000e77248b8"), ErrorCodes::INCORRECT_DATA);
    /// The headers do not fit into the message.
    expectError(fromHex("0000002000000011ce53d09f000000000000000000000000000000000f97f928"), ErrorCodes::INCORRECT_DATA);
    /// A message is not longer than 24 MiB.
    expectError(fromHex("01800001000000001cfe1cb5"), ErrorCodes::INCORRECT_DATA);
}

TEST(AWSEventStream, MalformedHeaders)
{
    /// The messages have the right checksums.

    /// A value of an unknown type: its size is not known, so the rest of the headers cannot be read.
    expectError(fromHex("0000001300000003db6b638101610affab9622"), ErrorCodes::INCORRECT_DATA);
    /// The name of a header is longer than the headers.
    expectError(fromHex("0000001300000003db6b6381056162bbcbd794"), ErrorCodes::INCORRECT_DATA);
    /// The value of a header is longer than the headers.
    expectError(fromHex("000000160000000663e1187e01610700097890671226"), ErrorCodes::INCORRECT_DATA);
}

#endif
