#include <Storages/MergeTree/MergeTreePartition.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeFactory.h>

#include <limits>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

Block partitionKeySample(const Strings & type_names)
{
    Block sample;
    for (const auto & type_name : type_names)
    {
        const auto type = DataTypeFactory::instance().get(type_name);
        sample.insert(ColumnWithTypeAndName(type->createColumn(), type, type_name));
    }
    return sample;
}

std::optional<Row> tryParseValue(const String & partition_id, const Strings & type_names)
{
    return MergeTreePartition::tryParseValueFromID(partition_id, partitionKeySample(type_names));
}

/// Hash ID of a partition written while the key was DateTime64; the key is DateTime now.
const String hash_id = "47430d5b85868da5d6fa40a1a638e8b7";
const String digits_only_hash_id = "11243160714127850358467230683025";

}

TEST(MergeTreePartition, TryParseValueFromIDCanonicalID)
{
    {
        auto value = tryParseValue("42", {"UInt64"});
        ASSERT_TRUE(value.has_value());
        ASSERT_EQ(value->size(), 1u);
        ASSERT_EQ((*value)[0].safeGet<UInt64>(), UInt64(42));
    }
    {
        auto value = tryParseValue("-42", {"Int64"});
        ASSERT_TRUE(value.has_value());
        ASSERT_EQ(value->size(), 1u);
        ASSERT_EQ((*value)[0].safeGet<Int64>(), Int64(-42));
    }
    {
        /// DateTime keys are stored as the number of seconds.
        auto value = tryParseValue("1795654800", {"DateTime"});
        ASSERT_TRUE(value.has_value());
        ASSERT_EQ(value->size(), 1u);
        ASSERT_EQ((*value)[0].safeGet<UInt64>(), UInt64(1795654800));
    }
    {
        /// Date keys are stored as the day number.
        auto value = tryParseValue("20240120", {"Date"});
        ASSERT_TRUE(value.has_value());
        ASSERT_EQ(value->size(), 1u);
        UInt32 day = DateLUT::serverTimezoneInstance().YYYYMMDDToDayNum(20240120);
        ASSERT_EQ((*value)[0].safeGet<UInt64>(), UInt64(day));
    }
}

TEST(MergeTreePartition, TryParseValueFromIDCompositeKey)
{
    Block sample = partitionKeySample({"UInt8", "Int8"});
    auto value = MergeTreePartition::tryParseValueFromID("1--2", sample);
    ASSERT_TRUE(value.has_value());
    ASSERT_EQ(value->size(), 2u);
    ASSERT_EQ((*value)[0].safeGet<UInt64>(), UInt64(1));
    ASSERT_EQ((*value)[1].safeGet<Int64>(), Int64(-2));
    ASSERT_EQ(MergeTreePartition(*value).getID(sample), "1--2");
}

TEST(MergeTreePartition, TryParseValueFromIDIntegerBounds)
{
    {
        auto value = tryParseValue("18446744073709551615", {"UInt64"});
        ASSERT_TRUE(value.has_value());
        ASSERT_EQ((*value)[0].safeGet<UInt64>(), std::numeric_limits<UInt64>::max());
    }
    EXPECT_FALSE(tryParseValue("18446744073709551616", {"UInt64"}).has_value());

    {
        auto value = tryParseValue("-9223372036854775808", {"Int64"});
        ASSERT_TRUE(value.has_value());
        ASSERT_EQ((*value)[0].safeGet<Int64>(), std::numeric_limits<Int64>::min());
    }
    {
        auto value = tryParseValue("9223372036854775807", {"Int64"});
        ASSERT_TRUE(value.has_value());
        ASSERT_EQ((*value)[0].safeGet<Int64>(), std::numeric_limits<Int64>::max());
    }
    EXPECT_FALSE(tryParseValue("-9223372036854775809", {"Int64"}).has_value());
    EXPECT_FALSE(tryParseValue("9223372036854775808", {"Int64"}).has_value());
}

TEST(MergeTreePartition, TryParseValueFromIDHashID)
{
    /// The type of a partition key expression can change between versions, leaving partitions with hash IDs
    /// in a table whose key is numeric now.
    for (const auto & type_name : Strings({"UInt8", "UInt64", "Int32", "Int64", "Date", "DateTime"}))
    {
        auto value = tryParseValue(hash_id, {type_name});
        EXPECT_FALSE(value.has_value()) << type_name;
    }

    Strings composite = {"UInt8", "Int8"};
    EXPECT_FALSE(tryParseValue(hash_id, composite).has_value());

    /// A hash ID that happens to consist of digits only does not fit into an integer type.
    for (const auto & type_name : Strings({"UInt64", "Int64", "Date", "DateTime"}))
    {
        auto value = tryParseValue(digits_only_hash_id, {type_name});
        EXPECT_FALSE(value.has_value()) << type_name;
    }
}

TEST(MergeTreePartition, TryParseValueFromIDMalformedID)
{
    /// Decimal IDs of another shape, e.g. left by a key that changed its type.
    for (const auto & partition_id : Strings({"", "-", "+42", "007", "42x", "42-", "2024-01"}))
    {
        auto value = tryParseValue(partition_id, {"UInt64"});
        EXPECT_FALSE(value.has_value()) << partition_id;
    }
    for (const auto & partition_id : Strings({"202401", "1795654800", "20261301", "20240230"}))
    {
        auto value = tryParseValue(partition_id, {"Date"});
        EXPECT_FALSE(value.has_value()) << partition_id;
    }

    Strings composite = {"UInt8", "Int8"};
    for (const auto & partition_id : Strings({"1", "1-", "1-2-3"}))
        EXPECT_FALSE(tryParseValue(partition_id, composite).has_value()) << partition_id;

    EXPECT_FALSE(MergeTreePartition::tryParseValueFromID("202401", Block()).has_value());
}

TEST(MergeTreePartition, TryParseValueFromIDNotNumericKey)
{
    /// The value of a non-numeric key is never restored from its ID.
    EXPECT_FALSE(tryParseValue("20240120", {"String"}).has_value());
    EXPECT_FALSE(tryParseValue("20240120", {"Nullable(UInt32)"}).has_value());
    EXPECT_FALSE(tryParseValue(hash_id, {"String"}).has_value());
}

TEST(MergeTreePartition, TryParseValueFromIDNoPartitionKey)
{
    auto value = MergeTreePartition::tryParseValueFromID("all", Block());
    ASSERT_TRUE(value.has_value());
    ASSERT_TRUE(value->empty());
}
