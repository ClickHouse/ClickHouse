#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Cache/QueryResultCache.h>
#include <Parsers/ParserSelectQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Chunk.h>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <limits>
#include <thread>
#include <vector>

using namespace DB;

namespace
{

constexpr size_t kUnlimitedQuota = std::numeric_limits<size_t>::max();

ASTPtr parseSelect(const String & sql)
{
    ParserSelectQuery parser;
    return parseQuery(parser, sql.data(), sql.data() + sql.size(), "", 0, 0, 0);
}

SharedHeader makeUInt64Header()
{
    auto col = ColumnUInt64::create();
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(std::move(col), make_intrusive<DataTypeUInt64>(), "x")});
}

Chunk makeUInt64Chunk(size_t num_rows)
{
    auto col = ColumnUInt64::create(num_rows);
    auto & data = col->getData();
    for (size_t i = 0; i < num_rows; ++i)
        data[i] = i;
    Columns cols;
    cols.emplace_back(std::move(col));
    return Chunk(std::move(cols), num_rows);
}

QueryResultCache::Key makeWriteKey(const String & sql, bool is_compressed = false)
{
    Settings settings;
    auto now = std::chrono::system_clock::now();
    return QueryResultCache::Key(
        parseSelect(sql),
        "default",
        settings,
        makeUInt64Header(),
        "test_query_id",
        std::nullopt,
        {},
        /*is_shared_=*/ true,
        now,
        now + std::chrono::seconds(60),
        is_compressed,
        /*subquery_limits=*/ nullptr);
}

QueryResultCache::Key makeReadKey(const String & sql)
{
    Settings settings;
    return QueryResultCache::Key(
        parseSelect(sql),
        "default",
        settings,
        "test_query_id",
        std::nullopt,
        {},
        /*subquery_limits=*/ nullptr);
}

QueryResultCacheWriter makeWriter(QueryResultCache & cache, const QueryResultCache::Key & key)
{
    return cache.createWriter(
        key,
        std::chrono::milliseconds(0),
        /*squash_partial_results=*/ false,
        /*max_block_size=*/ 65536,
        kUnlimitedQuota,
        kUnlimitedQuota);
}

}

TEST(QueryResultCacheConfigReload, ZeroMaxEntrySizeInBytesBlocksInFlightWriter)
{
    QueryResultCache cache(10 * 1024 * 1024, 100, 1024 * 1024, 10000);
    const String sql = "SELECT 1";
    auto writer = makeWriter(cache, makeWriteKey(sql));
    writer.buffer(makeUInt64Chunk(10), QueryResultCacheWriter::ChunkType::Result);

    cache.updateConfiguration(10 * 1024 * 1024, 100, /*max_entry_size_in_bytes_=*/ 0, 10000);
    writer.finalizeWrite();

    EXPECT_EQ(cache.count(), 0);
    EXPECT_FALSE(cache.createReader(makeReadKey(sql)).hasCacheEntryForKey(false));
}

TEST(QueryResultCacheConfigReload, ZeroMaxEntrySizeInRowsBlocksInFlightWriter)
{
    QueryResultCache cache(10 * 1024 * 1024, 100, 1024 * 1024, 10000);
    const String sql = "SELECT 2";
    auto writer = makeWriter(cache, makeWriteKey(sql));
    writer.buffer(makeUInt64Chunk(10), QueryResultCacheWriter::ChunkType::Result);

    cache.updateConfiguration(10 * 1024 * 1024, 100, 1024 * 1024, /*max_entry_size_in_rows_=*/ 0);
    writer.finalizeWrite();

    EXPECT_EQ(cache.count(), 0);
    EXPECT_FALSE(cache.createReader(makeReadKey(sql)).hasCacheEntryForKey(false));
}

TEST(QueryResultCacheConfigReload, ZeroTotalSizeOrMaxEntriesBlocksInFlightWriter)
{
    {
        QueryResultCache cache(10 * 1024 * 1024, 100, 1024 * 1024, 10000);
        const String sql = "SELECT 3";
        auto writer = makeWriter(cache, makeWriteKey(sql));
        writer.buffer(makeUInt64Chunk(10), QueryResultCacheWriter::ChunkType::Result);

        cache.updateConfiguration(/*max_size_in_bytes=*/ 0, 100, 1024 * 1024, 10000);
        writer.finalizeWrite();

        EXPECT_EQ(cache.count(), 0);
        EXPECT_FALSE(cache.createReader(makeReadKey(sql)).hasCacheEntryForKey(false));
    }
    {
        QueryResultCache cache(10 * 1024 * 1024, 100, 1024 * 1024, 10000);
        const String sql = "SELECT 4";
        auto writer = makeWriter(cache, makeWriteKey(sql));
        writer.buffer(makeUInt64Chunk(10), QueryResultCacheWriter::ChunkType::Result);

        cache.updateConfiguration(10 * 1024 * 1024, /*max_entries=*/ 0, 1024 * 1024, 10000);
        writer.finalizeWrite();

        EXPECT_EQ(cache.count(), 0);
        EXPECT_FALSE(cache.createReader(makeReadKey(sql)).hasCacheEntryForKey(false));
    }
}

TEST(QueryResultCacheConfigReload, ZeroLimitBlocksEmptyResultInFlightWriter)
{
    QueryResultCache cache(10 * 1024 * 1024, 100, 1024 * 1024, 10000);
    const String sql = "SELECT 5";
    auto writer = makeWriter(cache, makeWriteKey(sql));
    /// No rows buffered: 0 bytes and 0 rows must still be rejected when limits are reloaded to 0.
    cache.updateConfiguration(10 * 1024 * 1024, 100, /*max_entry_size_in_bytes_=*/ 0, 10000);
    writer.finalizeWrite();

    EXPECT_EQ(cache.count(), 0);
    EXPECT_FALSE(cache.createReader(makeReadKey(sql)).hasCacheEntryForKey(false));
}

TEST(QueryResultCacheConfigReload, LoweredNonZeroLimitsEnforcedOnInFlightWriter)
{
    QueryResultCache cache(10 * 1024 * 1024, 100, 1024 * 1024, 10000);

    const String sql_big_rows = "SELECT 6";
    auto writer_big_rows = makeWriter(cache, makeWriteKey(sql_big_rows));
    writer_big_rows.buffer(makeUInt64Chunk(50), QueryResultCacheWriter::ChunkType::Result);

    const String sql_small_rows = "SELECT 7";
    auto writer_small_rows = makeWriter(cache, makeWriteKey(sql_small_rows));
    writer_small_rows.buffer(makeUInt64Chunk(5), QueryResultCacheWriter::ChunkType::Result);

    cache.updateConfiguration(10 * 1024 * 1024, 100, 1024 * 1024, /*max_entry_size_in_rows_=*/ 10);
    writer_big_rows.finalizeWrite();
    writer_small_rows.finalizeWrite();

    EXPECT_FALSE(cache.createReader(makeReadKey(sql_big_rows)).hasCacheEntryForKey(false));
    EXPECT_TRUE(cache.createReader(makeReadKey(sql_small_rows)).hasCacheEntryForKey(false));
    EXPECT_EQ(cache.count(), 1);

    const String sql_big_bytes = "SELECT 8";
    auto writer_big_bytes = makeWriter(cache, makeWriteKey(sql_big_bytes));
    writer_big_bytes.buffer(makeUInt64Chunk(10), QueryResultCacheWriter::ChunkType::Result);

    cache.updateConfiguration(10 * 1024 * 1024, 100, /*max_entry_size_in_bytes_=*/ 16, 10000);
    writer_big_bytes.finalizeWrite();

    EXPECT_FALSE(cache.createReader(makeReadKey(sql_big_bytes)).hasCacheEntryForKey(false));
}

TEST(QueryResultCacheConfigReload, CopiedWriterRespectsReloadedLimits)
{
    QueryResultCache cache(10 * 1024 * 1024, 100, 1024 * 1024, 10000);
    const String sql = "SELECT 9";
    auto original = makeWriter(cache, makeWriteKey(sql));
    QueryResultCacheWriter cloned(original);
    cloned.buffer(makeUInt64Chunk(20), QueryResultCacheWriter::ChunkType::Result);

    cache.updateConfiguration(10 * 1024 * 1024, 100, /*max_entry_size_in_bytes_=*/ 0, 10000);
    cloned.finalizeWrite();

    EXPECT_EQ(cache.count(), 0);
    EXPECT_FALSE(cache.createReader(makeReadKey(sql)).hasCacheEntryForKey(false));
}

TEST(QueryResultCacheConfigReload, ConcurrentFinalizeAndZeroReloadNeverLeavesEntry)
{
    QueryResultCache cache(10 * 1024 * 1024, 1000, 1024 * 1024, 10000);
    constexpr int kIterations = 25;
    constexpr int kWriters = 4;

    for (int iter = 0; iter < kIterations; ++iter)
    {
        cache.updateConfiguration(10 * 1024 * 1024, 1000, 1024 * 1024, 10000);
        std::vector<QueryResultCacheWriter> writers;
        writers.reserve(kWriters);
        for (int w = 0; w < kWriters; ++w)
        {
            String sql = "SELECT " + std::to_string(iter * 100 + w);
            writers.emplace_back(makeWriter(cache, makeWriteKey(sql)));
            writers.back().buffer(makeUInt64Chunk(8), QueryResultCacheWriter::ChunkType::Result);
        }

        std::atomic<bool> start{false};
        std::vector<std::thread> threads;
        threads.reserve(kWriters + 1);
        for (int w = 0; w < kWriters; ++w)
        {
            threads.emplace_back([&, w]()
            {
                while (!start.load(std::memory_order_acquire))
                {
                }
                writers[w].finalizeWrite();
            });
        }
        threads.emplace_back([&]()
        {
            while (!start.load(std::memory_order_acquire))
            {
            }
            cache.updateConfiguration(10 * 1024 * 1024, 1000, /*max_entry_size_in_bytes_=*/ 0, 10000);
        });

        start.store(true, std::memory_order_release);
        for (auto & t : threads)
            t.join();

        EXPECT_EQ(cache.count(), 0);
    }
}
