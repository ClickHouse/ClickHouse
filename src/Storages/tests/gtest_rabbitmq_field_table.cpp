#include <gtest/gtest.h>
#include <config.h>

#if USE_RABBITMQ

#include <Storages/RabbitMQ/AMQPClient.h>
#include <Common/Exception.h>

#include <string>

using namespace std::string_literals;

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/// An encoded field table: per field a short string name, a type octet and the value, big-endian.
TEST(RabbitMQFieldTable, SignedLongLongWithBothTags)
{
    const auto table = "\x01" "l" "l" "\xff\xff\xff\xff\xff\xff\xff\xfd"s
        + "\x01" "L" "L" "\xff\xff\xff\xff\xff\xff\xff\xfd"s
        + "\x01" "a" "A" "\x00\x00\x00\x09" "L" "\x00\x00\x01\x00\x00\x00\x00\x00"s;

    const auto fields = DB::AMQP::decodeFieldTable(table);
    ASSERT_EQ(fields.size(), 3);
    EXPECT_EQ(fields[0], (std::pair<String, String>{"l", "-3"}));
    EXPECT_EQ(fields[1], (std::pair<String, String>{"L", "-3"}));
    EXPECT_EQ(fields[2], (std::pair<String, String>{"a", "[1099511627776]"}));
}

/// Deeper than a recursive decoder could go: a header can nest as deeply as a frame allows.
TEST(RabbitMQFieldTable, DeeplyNestedArray)
{
    constexpr UInt32 depth = 100000;
    /// The field `a` is an array whose only element is an array, `depth` arrays in all: per array its type octet and size.
    std::string table = "\x01" "a";
    for (UInt32 level = depth; level > 0; --level)
    {
        const UInt32 size = (level - 1) * 5;
        table += 'A';
        table += static_cast<char>(size >> 24);
        table += static_cast<char>(size >> 16);
        table += static_cast<char>(size >> 8);
        table += static_cast<char>(size);
    }

    const auto fields = DB::AMQP::decodeFieldTable(table);
    ASSERT_EQ(fields.size(), 1);
    EXPECT_EQ(fields[0].first, "a");
    EXPECT_EQ(fields[0].second, std::string(depth, '[') + std::string(depth, ']'));
}

TEST(RabbitMQFieldTable, MalformedTable)
{
    const auto expect_incorrect_data = [](const std::string & table)
    {
        try
        {
            DB::AMQP::decodeFieldTable(table);
            FAIL() << "no exception";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::INCORRECT_DATA) << e.message();
        }
    };
    /// An unknown type, a string longer than the table, and a string longer than the nested table that holds it.
    expect_incorrect_data("\x01" "a" "Z"s);
    expect_incorrect_data("\x01" "a" "S" "\x00\x00\x00\x05" "abc"s);
    expect_incorrect_data("\x01" "a" "F" "\x00\x00\x00\x07" "\x01" "b" "S" "\x00\x00\x00\x05"s);
}

#endif
