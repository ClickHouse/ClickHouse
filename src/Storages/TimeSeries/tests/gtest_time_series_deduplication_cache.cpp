#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>

#include <Columns/ColumnString.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>

#include <gtest/gtest.h>

#include <chrono>
#include <limits>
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
        static constexpr UInt64 EXPIRATION_SECONDS = 3600;
        /// Mirrors `MIN_LIFETIME_RATIO` in TimeSeriesDeduplicationCache.cpp.
        static constexpr UInt64 MIN_LIFETIME_SECONDS = EXPIRATION_SECONDS * 4 / 5;

        TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};

        TimeSeriesDeduplicationCache cache;

        explicit Fixture(UInt64 expiration_seconds = EXPIRATION_SECONDS)
            : cache(
                  1024 * 1024,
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

TEST(TimeSeriesDeduplicationCache, DefaultTagsCacheSizeScalesWithWorkingMemory)
{
    EXPECT_EQ(getDefaultTagsDeduplicationCacheSizeBytes(0), DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES);
    EXPECT_EQ(getDefaultTagsDeduplicationCacheSizeBytes(1), 1uz);
    EXPECT_EQ(getDefaultTagsDeduplicationCacheSizeBytes(1_GiB), static_cast<size_t>(static_cast<double>(1_GiB) * 0.1));
    EXPECT_EQ(getDefaultTagsDeduplicationCacheSizeBytes(16_GiB), static_cast<size_t>(static_cast<double>(16_GiB) * 0.1));
    EXPECT_EQ(getDefaultTagsDeduplicationCacheSizeBytes(50_GiB), DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES);
    EXPECT_EQ(getDefaultTagsDeduplicationCacheSizeBytes(64_GiB), DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES);
    EXPECT_EQ(getDefaultTagsDeduplicationCacheSizeBytes(256_GiB), DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES);
    EXPECT_EQ(
        getDefaultTagsDeduplicationCacheSizeBytes(std::numeric_limits<size_t>::max()),
        DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES);
}

namespace
{
    void writeTo(TimeSeriesDeduplicationCache & cache, const std::vector<String> & keys)
    {
        TimeSeriesDeduplicationCache::PendingRows pending_rows;
        auto written = cache.filterOutWrittenRows(makeBlock(keys), 0, pending_rows);
        ASSERT_EQ(keysOf(written), keys);
        cache.markRowsAsWritten(std::move(pending_rows));
    }

    std::vector<String> toWriteFor(TimeSeriesDeduplicationCache & cache, const std::vector<String> & keys)
    {
        TimeSeriesDeduplicationCache::PendingRows pending_rows;
        return keysOf(cache.filterOutWrittenRows(makeBlock(keys), 0, pending_rows));
    }

    TimeSeriesTagsDeduplicationCachePtr makeSharedTagsCache(size_t max_size_bytes)
    {
        return std::make_shared<TimeSeriesTagsDeduplicationCache>(
            CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes,
            CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries,
            max_size_bytes);
    }

    TimeSeriesDeduplicationCache makeSharedHandle(
        TimeSeriesTagsDeduplicationCachePtr shared,
        UInt64 expiration_seconds,
        TimeSeriesDeduplicationCache::Clock clock)
    {
        return TimeSeriesDeduplicationCache(
            std::move(shared),
            expiration_seconds,
            ProfileEvents::TimeSeriesTagsDeduplicationCacheHits,
            ProfileEvents::TimeSeriesTagsDeduplicationCacheMisses,
            std::move(clock));
    }
}

TEST(TimeSeriesDeduplicationCache, SharedCacheIsolatesHandlesAndInvalidatesOneHandle)
{
    TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
    auto clock = [&] { return now; };
    auto shared = makeSharedTagsCache(1024 * 1024);

    auto handle_1 = makeSharedHandle(shared, 3600, clock);
    auto handle_2 = makeSharedHandle(shared, 3600, clock);

    writeTo(handle_1, {"a"});
    writeTo(handle_2, {"a"});
    EXPECT_EQ(toWriteFor(handle_1, {"a"}), std::vector<String>{});
    EXPECT_EQ(toWriteFor(handle_2, {"a"}), std::vector<String>{});

    auto handle_1_recreated = makeSharedHandle(shared, 3600, clock);
    EXPECT_EQ(toWriteFor(handle_1_recreated, {"a"}), std::vector<String>{"a"});
    EXPECT_EQ(toWriteFor(handle_2, {"a"}), std::vector<String>{});
}

TEST(TimeSeriesDeduplicationCache, SharedCacheSupportsPerHandleExpiration)
{
    TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
    auto clock = [&] { return now; };
    auto shared = makeSharedTagsCache(1024 * 1024);

    auto short_ttl = makeSharedHandle(shared, 10, clock);
    auto long_ttl = makeSharedHandle(shared, 100, clock);

    writeTo(short_ttl, {"a"});
    writeTo(long_ttl, {"a"});

    now += std::chrono::seconds(10);
    EXPECT_EQ(toWriteFor(short_ttl, {"a"}), std::vector<String>{"a"});
    EXPECT_EQ(toWriteFor(long_ttl, {"a"}), std::vector<String>{});

    now += std::chrono::seconds(90);
    EXPECT_EQ(toWriteFor(long_ttl, {"a"}), std::vector<String>{"a"});
}

TEST(TimeSeriesDeduplicationCache, SharedCacheEnforcesCombinedCapacityAcrossHandles)
{
    TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
    auto clock = [&] { return now; };
    constexpr size_t entry_size = TimeSeriesTagsDeduplicationCache::APPROXIMATE_ENTRY_SIZE;
    auto shared = makeSharedTagsCache(3 * entry_size);

    auto handle_1 = makeSharedHandle(shared, 3600, clock);
    auto handle_2 = makeSharedHandle(shared, 3600, clock);

    writeTo(handle_1, {"a"});
    writeTo(handle_1, {"b"});
    writeTo(handle_2, {"c"});
    writeTo(handle_2, {"d"});

    EXPECT_EQ(shared->count(), 3uz);
    EXPECT_EQ(shared->sizeInBytes(), 3 * entry_size);
    EXPECT_EQ(toWriteFor(handle_1, {"a"}), std::vector<String>{"a"});
    EXPECT_EQ(toWriteFor(handle_1, {"b"}), std::vector<String>{});
}

TEST(TimeSeriesDeduplicationCache, SharedCacheTrimPendingRowsRemovesOnlyCallingScope)
{
    TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
    auto clock = [&] { return now; };
    constexpr size_t entry_size = TimeSeriesTagsDeduplicationCache::APPROXIMATE_ENTRY_SIZE;
    auto shared = makeSharedTagsCache(2 * entry_size);

    auto handle_1 = makeSharedHandle(shared, 3600, clock);
    auto handle_2 = makeSharedHandle(shared, 3600, clock);

    writeTo(handle_1, {"x"});
    writeTo(handle_2, {"x"});

    /// Change `"x"` in a 3-row block on `handle_1` so `pending_rows` overflows `max_pending_rows = 2` and trims `"x"`.
    auto key_col = ColumnString::create();
    auto val_col = ColumnString::create();
    for (const auto & [k, v] : std::vector<std::pair<String, String>>{{"y", "1"}, {"z", "1"}, {"x", "changed"}})
    {
        key_col->insert(k);
        val_col->insert(v);
    }
    Block block{
        ColumnWithTypeAndName{std::move(key_col), DB::make_intrusive<DataTypeString>(), "key"},
        ColumnWithTypeAndName{std::move(val_col), DB::make_intrusive<DataTypeString>(), "val"},
    };

    TimeSeriesDeduplicationCache::PendingRows pending_rows;
    auto filtered = handle_1.filterOutWrittenRows(block, 0, pending_rows);
    EXPECT_EQ(filtered.rows(), 3uz);

    /// `handle_1`'s cached `"x"` was removed by `trimPendingRows`, while `handle_2`'s `"x"` stays cached.
    EXPECT_EQ(toWriteFor(handle_1, {"x"}), std::vector<String>{"x"});
    EXPECT_EQ(toWriteFor(handle_2, {"x"}), std::vector<String>{});
}

TEST(TimeSeriesDeduplicationCache, SharedCacheInvalidationReclaimsProtectedQueueCapacity)
{
    TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
    auto clock = [&] { return now; };
    constexpr size_t entry_size = TimeSeriesTagsDeduplicationCache::APPROXIMATE_ENTRY_SIZE;
    auto shared = makeSharedTagsCache(10 * entry_size);

    auto handle_1 = makeSharedHandle(shared, 3600, clock);
    auto handle_2 = makeSharedHandle(shared, 3600, clock);

    const auto old_keys = makeKeys(8);
    writeTo(handle_1, old_keys);
    /// Second lookup promotes entries into the SLRU protected queue (5 of 10 slots).
    EXPECT_EQ(toWriteFor(handle_1, old_keys), std::vector<String>{});

    writeTo(handle_2, {"sibling"});
    EXPECT_EQ(shared->count(), 9uz);

    handle_1.invalidate();
    EXPECT_EQ(shared->count(), 1uz);
    EXPECT_EQ(shared->sizeInBytes(), entry_size);
    EXPECT_EQ(toWriteFor(handle_2, {"sibling"}), std::vector<String>{});

    auto handle_1_recreated = makeSharedHandle(shared, 3600, clock);
    writeTo(handle_1_recreated, old_keys);
    EXPECT_EQ(toWriteFor(handle_1_recreated, old_keys), std::vector<String>{});
    EXPECT_EQ(shared->count(), 9uz);
}

TEST(TimeSeriesDeduplicationCache, SharedCacheDestructorReclaimsScopeEntries)
{
    TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
    auto clock = [&] { return now; };
    constexpr size_t entry_size = TimeSeriesTagsDeduplicationCache::APPROXIMATE_ENTRY_SIZE;
    auto shared = makeSharedTagsCache(10 * entry_size);

    const auto keys = makeKeys(8);
    {
        auto handle = makeSharedHandle(shared, 3600, clock);
        writeTo(handle, keys);
        EXPECT_EQ(toWriteFor(handle, keys), std::vector<String>{});
        EXPECT_EQ(shared->count(), 8uz);
    }

    EXPECT_EQ(shared->count(), 0uz);
    EXPECT_EQ(shared->sizeInBytes(), 0uz);

    auto replacement = makeSharedHandle(shared, 3600, clock);
    writeTo(replacement, keys);
    EXPECT_EQ(toWriteFor(replacement, keys), std::vector<String>{});
    EXPECT_EQ(shared->count(), 8uz);
}

TEST(TimeSeriesDeduplicationCache, SharedCacheInvalidatedHandleIgnoresLateMarkRowsAsWritten)
{
    TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
    auto clock = [&] { return now; };
    constexpr size_t entry_size = TimeSeriesTagsDeduplicationCache::APPROXIMATE_ENTRY_SIZE;
    auto shared = makeSharedTagsCache(10 * entry_size);

    auto handle = makeSharedHandle(shared, 3600, clock);
    TimeSeriesDeduplicationCache::PendingRows pending_rows;
    auto filtered = handle.filterOutWrittenRows(makeBlock({"a", "b"}), 0, pending_rows);
    ASSERT_EQ(filtered.rows(), 2uz);

    handle.invalidate();
    handle.markRowsAsWritten(std::move(pending_rows));
    EXPECT_EQ(shared->count(), 0uz);
    EXPECT_EQ(shared->sizeInBytes(), 0uz);
}
