#include <Storages/Kafka/Clients/Protocol/CRC32C.h>

#include <gtest/gtest.h>

#include <base/types.h>

using DB::Kafka::Protocol::crc32c;

TEST(KafkaClientCRC32C, CRC32CKnownVectors)
{
    // "123456789" is the canonical CRC32C check value.
    EXPECT_EQ(crc32c(""), 0x00000000);
    EXPECT_EQ(crc32c("123456789"), 0xE3069283);
}

TEST(KafkaClientCRC32C, CRC32CIsOrderDependent)
{
    EXPECT_NE(crc32c("abc"), crc32c("cba"));
}

TEST(KafkaClientCRC32C, CRC32CHandlesEmbeddedZeroBytes)
{
    const String with_zeros("a\0b\0c", 5);
    const String without_zeros("abc", 3);
    EXPECT_NE(crc32c(with_zeros), crc32c(without_zeros));
}
