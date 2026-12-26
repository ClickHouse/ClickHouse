#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>

#include <Columns/ColumnString.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <limits>
#include <thread>
#include <vector>

using namespace DB;

namespace CurrentMetrics
{
    extern const Metric TimeSeriesTagsDeduplicationCacheEntries;
    extern const Metric TimeSeriesTagsDeduplicationCacheBytes;
}

namespace ProfileEvents
{
    extern const Event TimeSeriesTagsDeduplicationCacheHits;
    extern const Event TimeSeriesTagsDeduplicationCacheMisses;
}

namespace
{
    Block makeBlock(const std::vector<String> & keys)
    {
        auto column = ColumnString::create();
        for (const auto & key : keys)
            column->insert(key);
        return Block{ColumnWithTypeAndName{std::move(column), DB::make_intrusive<DataTypeString>(), "key"}};
    }

    std::vector<String> keysOf(const Block & block)
    {
        std::vector<String> keys;
        const auto & column = *block.getByPosition(0).column;
        for (size_t i = 0; i != column.size(); ++i)
            keys.emplace_back(column.getDataAt(i));
        return keys;
    }

    std::vector<String> makeKeys(size_t num_keys)
    {
        std::vector<String> keys;
        for (size_t i = 0; i != num_keys; ++i)
            keys.push_back("k" + std::to_string(i));
        return keys;
    }

    struct Fixture
    {
        /// Keep in sync with `TimeSeriesDeduplicationCache::APPROXIMATE_ENTRY_SIZE`.
        static constexpr size_t ENTRY_BYTES = 144;
        static constexpr UInt64 EXPIRATION_SECONDS = 3600;
        /// Mirrors `MIN_LIFETIME_RATIO` in TimeSeriesDeduplicationCache.cpp.
        static constexpr UInt64 MIN_LIFETIME_SECONDS = EXPIRATION_SECONDS * 4 / 5;

        TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};

        TimeSeriesDeduplicationCache cache;

        explicit Fixture(UInt64 expiration_seconds = EXPIRATION_SECONDS, size_t cache_bytes = 1024 * 1024)
            : cache(
                  cache_bytes,
                  expiration_seconds,
                  CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries,
                  CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes,
                  ProfileEvents::TimeSeriesTagsDeduplicationCacheHits,
                  ProfileEvents::TimeSeriesTagsDeduplicationCacheMisses,
                  [this] { return now; })
        {
        }

        /// Writes `keys` and marks them as written.
        void write(const std::vector<String> & keys)
        {
            TimeSeriesDeduplicationCache::PendingRows pending_rows;
            auto written = cache.filterOutWrittenRows(makeBlock(keys), 0, pending_rows);
            ASSERT_EQ(keysOf(written), keys);
            cache.markRowsAsWritten(std::move(pending_rows));
        }

        /// Returns the keys an insert of `keys` would write now, without marking them as written.
        std::vector<String> toWrite(const std::vector<String> & keys)
        {
            TimeSeriesDeduplicationCache::PendingRows pending_rows;
            return keysOf(cache.filterOutWrittenRows(makeBlock(keys), 0, pending_rows));
        }
    };
}

TEST(TimeSeriesDeduplicationCache, RowsWrittenTogetherExpireAcrossTheLastFifth)
{
    Fixture f;

    const auto keys = makeKeys(100);
    f.write(keys);

    const auto written_at = f.now;

    f.now = written_at;
    EXPECT_EQ(f.toWrite(keys).size(), 0u);

    f.now = written_at + std::chrono::seconds(Fixture::MIN_LIFETIME_SECONDS - 1);
    EXPECT_EQ(f.toWrite(keys).size(), 0u);

    /// Each row's lifetime is uniform over the last fifth, so the chance that all 100 land on one side of the midpoint is 2 * 2^-100.
    f.now = written_at + std::chrono::seconds((Fixture::MIN_LIFETIME_SECONDS + Fixture::EXPIRATION_SECONDS) / 2);
    size_t num_expired_at_midpoint = f.toWrite(keys).size();
    EXPECT_GT(num_expired_at_midpoint, 0u);
    EXPECT_LT(num_expired_at_midpoint, 100u);

    f.now = written_at + std::chrono::seconds(Fixture::EXPIRATION_SECONDS);
    EXPECT_EQ(f.toWrite(keys).size(), 100u);
}

TEST(TimeSeriesDeduplicationCache, RewriteRestartsThePeriod)
{
    Fixture f;

    f.write({"a"});

    const auto first_written_at = f.now;
    f.now = first_written_at + std::chrono::seconds(Fixture::EXPIRATION_SECONDS);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{"a"});
    f.write({"a"});

    const auto second_written_at = f.now;
    f.now = second_written_at + std::chrono::seconds(Fixture::MIN_LIFETIME_SECONDS - 1);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now = second_written_at + std::chrono::seconds(Fixture::EXPIRATION_SECONDS);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{"a"});
}

TEST(TimeSeriesDeduplicationCache, MaximumExpirationNeverExpires)
{
    Fixture f(std::numeric_limits<UInt64>::max());

    f.write({"a"});

    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now += std::chrono::seconds(1);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now += std::chrono::hours(24 * 365 * 100);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});
}

TEST(TimeSeriesDeduplicationCache, OneSecondPeriodExpiresWithinASecond)
{
    Fixture f(1);

    f.write({"a"});

    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now += std::chrono::seconds(1);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{"a"});
}

TEST(TimeSeriesDeduplicationCache, ReuseKeepsProtectedRowsAndMetrics)
{
    const auto entries_before = CurrentMetrics::get(CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries);
    const auto bytes_before = CurrentMetrics::get(CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes);
    {
        Fixture f(Fixture::EXPIRATION_SECONDS, 3 * Fixture::ENTRY_BYTES);
        f.write({"a"});
        f.write({"b"});
        f.write({"c"});
        EXPECT_TRUE(f.toWrite({"a"}).empty());

        for (const auto & key : makeKeys(100))
            f.write({key});

        EXPECT_EQ(f.toWrite({"a", "b", "c"}), (std::vector<String>{"b", "c"}));
        EXPECT_TRUE(f.toWrite({"k99"}).empty());
        /// Touching `k99` demotes `a`, which will now be evicted by a scan.
        f.write({"x"});
        f.write({"y"});
        EXPECT_EQ(f.toWrite({"a", "k99"}), std::vector<String>{"a"});
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries), entries_before + 3);
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes), bytes_before + static_cast<Int64>(3 * Fixture::ENTRY_BYTES));
    }
    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries), entries_before);
    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes), bytes_before);
}

TEST(TimeSeriesDeduplicationCache, RetainFullCapacityAcrossShards)
{
    /// Exercise an odd number of slots. Two disjoint batches fill all shards, even with skew.
    constexpr size_t capacity = 8193;
    Fixture f(Fixture::EXPIRATION_SECONDS, capacity * Fixture::ENTRY_BYTES);
    const auto keys = makeKeys(2 * capacity);
    f.write({keys.begin(), keys.begin() + capacity});
    f.write({keys.begin() + capacity, keys.end()});
    EXPECT_EQ(f.toWrite(keys).size(), keys.size() - capacity);
}

TEST(TimeSeriesDeduplicationCache, TinyCapacity)
{
    Fixture too_small(Fixture::EXPIRATION_SECONDS, Fixture::ENTRY_BYTES - 1);
    too_small.write({"a"});
    EXPECT_EQ(too_small.toWrite({"a"}), std::vector<String>{"a"});

    Fixture one(Fixture::EXPIRATION_SECONDS, Fixture::ENTRY_BYTES);
    one.write({"a"});
    EXPECT_TRUE(one.toWrite({"a"}).empty());
    one.write({"b"});
    EXPECT_EQ(one.toWrite({"a", "b"}), std::vector<String>{"a"});
}

TEST(TimeSeriesDeduplicationCache, PreserveOrderAcrossShardsAndOnlyPublishOnSuccess)
{
    Fixture f(Fixture::EXPIRATION_SECONDS, 16 * 1024 * 1024);
    const auto keys = makeKeys(2048);
    std::vector<String> even;
    std::vector<String> odd;
    for (size_t i = 0; i < keys.size(); ++i)
        (i % 2 ? odd : even).push_back(keys[i]);

    f.write(even);
    TimeSeriesDeduplicationCache::PendingRows pending;
    EXPECT_EQ(keysOf(f.cache.filterOutWrittenRows(makeBlock(keys), 0, pending)), odd);
    EXPECT_TRUE(keysOf(f.cache.filterOutWrittenRows(makeBlock(keys), 0, pending)).empty());
    EXPECT_EQ(f.toWrite(keys), odd);
    f.cache.markRowsAsWritten(std::move(pending));
    EXPECT_TRUE(f.toWrite(keys).empty());
}

TEST(TimeSeriesDeduplicationCache, ConcurrentPublishOfSharedKeys)
{
    Fixture f(Fixture::EXPIRATION_SECONDS, 16 * 1024 * 1024);
    const auto keys = makeKeys(4096);
    constexpr size_t num_writers = 4;
    /// Prepare all inserts before publishing any of them. A concurrent publication can only
    /// replace an entry with the same row, and the working set fits comfortably in each shard.
    std::array<TimeSeriesDeduplicationCache::PendingRows, num_writers> pending;
    for (auto & rows : pending)
        ASSERT_EQ(f.cache.filterOutWrittenRows(makeBlock(keys), 0, rows).rows(), keys.size());

    std::array<std::jthread, num_writers> writers;
    for (size_t i = 0; i < num_writers; ++i)
    {
        writers[i] = std::jthread([&, i]
        {
            f.cache.markRowsAsWritten(std::move(pending[i]));
            EXPECT_TRUE(f.toWrite(keys).empty());
        });
    }
    for (auto & writer : writers)
        writer.join();
    EXPECT_TRUE(f.toWrite(keys).empty());
}
