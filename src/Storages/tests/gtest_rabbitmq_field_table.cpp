#include <gtest/gtest.h>
#include <config.h>

#if USE_RABBITMQ

#include <Storages/RabbitMQ/AMQPClient.h>

#include <string>

using namespace std::string_literals;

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

#endif
