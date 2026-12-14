#include <Storages/ColumnsDescription.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/StringUtils.h>
#include <Common/scope_guard_safe.h>
#include <Common/tests/gtest_global_register.h>
#include <base/clickhouseGetEnv.h>

#include <Poco/Logger.h>
#include <Poco/AutoPtr.h>
#include <Poco/ConsoleChannel.h>

#include <gtest/gtest.h>

#include <optional>
#include <thread>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

class ColumnsDescriptionTest : public testing::Test
{
public:
    void SetUp() override
    {
        Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel(std::cerr));
        Poco::Logger::root().setChannel(channel);

        if (const char * test_log_level = clickhouseGetEnv("TEST_LOG_LEVEL"))
            Poco::Logger::root().setLevel(test_log_level);
        else
            Poco::Logger::root().setLevel("none");
    }

    void TearDown() override {}
};

TEST_F(ColumnsDescriptionTest, Normalize)
{
    constexpr auto columns = "columns format version: 1\n"
                             "3 columns:\n"
                             "`a` UInt32\n"
                             "`b` String\tDEFAULT\tIf(a = 0, 'true', 'false')\n"
                             "`c` String\tDEFAULT\tcAsT(a, 'String')\n";

    constexpr auto columns_normalized = "columns format version: 1\n"
                                        "3 columns:\n"
                                        "`a` UInt32\n"
                                        "`b` String\tDEFAULT\tif(a = 0, 'true', 'false')\n"
                                        "`c` String\tDEFAULT\tcast(a, 'String')\n";

    tryRegisterFunctions();

    ASSERT_EQ(ColumnsDescription::parse(columns), ColumnsDescription::parse(columns_normalized));
}

TEST_F(ColumnsDescriptionTest, ColumnUUIDSurvivesTextRoundTrip)
{
    tryRegisterFunctions();

    ColumnDescription column("x", make_intrusive<DataTypeUInt8>());
    column.comment = "identity";
    const UUID expected_uuid = UUIDHelpers::generateV4();

    ColumnsDescription columns({column});
    columns.setUUID("x", expected_uuid);
    ASSERT_EQ(columns.getUUID("x"), expected_uuid);

    const String text = columns.toString(/*include_comments=*/ true, /*include_codecs=*/ true, /*include_column_uuids=*/ true);
    ASSERT_NE(text.find("COLUMN_UUID"), String::npos);

    /// `toString` is the payload of the replicated `ALTER_METADATA` entry and of the ZooKeeper
    /// `/columns` node, so the identity must survive the parse.
    ColumnsDescription restored = ColumnsDescription::parse(text);
    EXPECT_EQ(restored.getUUID("x"), expected_uuid);
    EXPECT_EQ(restored, columns);
}

TEST_F(ColumnsDescriptionTest, NilColumnUUIDIsNotWritten)
{
    tryRegisterFunctions();

    ColumnDescription column("x", make_intrusive<DataTypeUInt8>());
    ColumnsDescription columns({column});

    /// A column without an identity keeps the text form of the previous versions, and the default text
    /// form never carries identities (it is shared with `KeeperMap`, `S3Queue` and ZooKeeper `/columns`).
    EXPECT_EQ(columns.toString(/*include_comments=*/ true, /*include_codecs=*/ true, /*include_column_uuids=*/ true).find("COLUMN_UUID"), String::npos);
    EXPECT_EQ(ColumnsDescription::parse(columns.toString(/*include_comments=*/ true)).getUUID("x"), UUIDHelpers::Nil);
}

TEST_F(ColumnsDescriptionTest, ColumnsSameAsSubcolumns1)
{
    auto columns = ColumnsDescription::parse(trim(R"(
columns format version: 1
3 columns:
`attribute` Map(LowCardinality(String), String)
`attribute.names` Array(LowCardinality(String))	ALIAS mapKeys(attribute)
`attribute.values` Array(String)	ALIAS mapValues(attribute)
    )", isWhitespaceASCII) + "\n");

    for (const auto & column : columns)
    {
        columns.modify(column.name, [&](ColumnDescription &)
        {
            /* No-op */
        });
    }
}

TEST_F(ColumnsDescriptionTest, ColumnsSameAsSubcolumns2)
{
    auto columns = ColumnsDescription::parse(trim(R"(
columns format version: 1
3 columns:
`attribute.names` Array(LowCardinality(String))	ALIAS mapKeys(attribute)
`attribute.values` Array(String)	ALIAS mapValues(attribute)
`attribute` Map(LowCardinality(String), String)
    )", isWhitespaceASCII) + "\n");

    for (const auto & column : columns)
    {
        columns.modify(column.name, [&](ColumnDescription &)
        {
            /* No-op */
        });
    }
}

/// Sanitizers replace `operator new`, so its allocations are not tracked and cannot hit the memory limit.
#if !defined(SANITIZER)
TEST_F(ColumnsDescriptionTest, MoveConstructorThrowsOnMemoryLimit)
{
    ColumnsDescription source(NamesAndTypesList{{"a", make_intrusive<DataTypeUInt64>()}});
    std::optional<ColumnsDescription> target;

    /// In a thread without a `ThreadStatus`, every allocation goes straight to `total_memory_tracker`.
    int error_code = 0;
    std::thread thread([&]
    {
        ASSERT_FALSE(CurrentThread::isInitialized());
        const UInt64 prev_min_allocation_size_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
        SCOPE_EXIT_SAFE(CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(prev_min_allocation_size_to_throw));
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        const Int64 prev_hard_limit = total_memory_tracker.getHardLimit();
        SCOPE_EXIT_SAFE(total_memory_tracker.setHardLimit(prev_hard_limit));
        total_memory_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1);

        /// The move allocates the headers of the containers; the exception must reach here instead of calling `std::terminate`.
        try
        {
            target.emplace(std::move(source));
        }
        catch (const Exception & e)
        {
            error_code = e.code();
        }
    });
    thread.join();
    ASSERT_EQ(error_code, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    ASSERT_FALSE(target.has_value());
}
#endif
