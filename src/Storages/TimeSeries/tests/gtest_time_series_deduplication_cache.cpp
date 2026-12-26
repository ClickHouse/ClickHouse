#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>

#include <Columns/ColumnString.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>

#include <gtest/gtest.h>

#include <chrono>
#include <limits>
#include <utility>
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

    /// Rows of string values, all of the same length.
    using Rows = std::vector<std::vector<String>>;

    /// Makes a block of the string columns `c0`, `c1`, ... from non-empty `rows`.
    Block makeBlockOfRows(const Rows & rows)
    {
        MutableColumns columns;
        for (size_t i = 0; i != rows.front().size(); ++i)
            columns.push_back(ColumnString::create());
        for (const auto & row : rows)
            for (size_t i = 0; i != columns.size(); ++i)
                columns[i]->insert(row.at(i));

        Block block;
        for (size_t i = 0; i != columns.size(); ++i)
            block.insert(ColumnWithTypeAndName{std::move(columns[i]), DB::make_intrusive<DataTypeString>(), "c" + std::to_string(i)});
        return block;
    }

    Rows rowsOf(const Block & block)
    {
        Rows rows(block.rows());
        for (const auto & column : block)
            for (size_t i = 0; i != rows.size(); ++i)
                rows[i].emplace_back(column.column->getDataAt(i));
        return rows;
    }

    /// The numbers of the hits and the misses of the cache counted by the process so far.
    std::pair<ProfileEvents::Count, ProfileEvents::Count> getHitsAndMisses()
    {
        return {
            ProfileEvents::global_counters[ProfileEvents::TimeSeriesTagsDeduplicationCacheHits],
            ProfileEvents::global_counters[ProfileEvents::TimeSeriesTagsDeduplicationCacheMisses]};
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

        /// Writes the rows an insert of `rows` writes now, identified by the column `key_column_index`
        /// (and only by it if `key_identifies_row`), marks them as written and returns them.
        Rows writeRows(const Rows & rows, size_t key_column_index, bool key_identifies_row)
        {
            TimeSeriesDeduplicationCache::PendingRows pending_rows;
            auto written = cache.filterOutWrittenRows(makeBlockOfRows(rows), key_column_index, pending_rows, {}, key_identifies_row);
            cache.markRowsAsWritten(std::move(pending_rows));
            return rowsOf(written);
        }

        /// The same for rows identified by two columns together.
        Rows writeRows(const Rows & rows, std::pair<size_t, size_t> key_column_indices, bool key_identifies_row)
        {
            TimeSeriesDeduplicationCache::PendingRows pending_rows;
            auto written = cache.filterOutWrittenRows(makeBlockOfRows(rows), key_column_indices, pending_rows, {}, key_identifies_row);
            cache.markRowsAsWritten(std::move(pending_rows));
            return rowsOf(written);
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

TEST(TimeSeriesDeduplicationCache, RowWithOtherValuesIsWritten)
{
    Fixture f;
    const auto [hits_before, misses_before] = getHitsAndMisses();

    /// A row with the key of a written row but other values is written and replaces the written row.
    EXPECT_EQ(f.writeRows({{"a", "1"}}, 0, false), (Rows{{"a", "1"}}));
    EXPECT_EQ(f.writeRows({{"a", "2"}}, 0, false), (Rows{{"a", "2"}}));
    EXPECT_EQ(f.writeRows({{"a", "1"}}, 0, false), (Rows{{"a", "1"}}));
    EXPECT_EQ(f.writeRows({{"a", "1"}}, 0, false), Rows{});

    /// The same in one insert: a row with other values than the pending row of its key is written and becomes the pending row.
    EXPECT_EQ(f.writeRows({{"b", "1"}, {"b", "2"}, {"b", "2"}, {"b", "1"}}, 0, false), (Rows{{"b", "1"}, {"b", "2"}, {"b", "1"}}));

    const auto [hits_after, misses_after] = getHitsAndMisses();
    EXPECT_EQ(hits_after - hits_before, 2u);
    EXPECT_EQ(misses_after - misses_before, 6u);
}

TEST(TimeSeriesDeduplicationCache, KeyIdentifiesRow)
{
    Fixture f;
    const auto [hits_before, misses_before] = getHitsAndMisses();

    /// If the key identifies the row, the other values aren't compared: a row with the key of a written row is skipped.
    EXPECT_EQ(f.writeRows({{"a", "1"}}, 0, true), (Rows{{"a", "1"}}));
    EXPECT_EQ(f.writeRows({{"a", "2"}}, 0, true), Rows{});
    EXPECT_EQ(f.writeRows({{"a", "1"}}, 0, true), Rows{});

    /// The same in one insert: only the first row of a key is written.
    EXPECT_EQ(f.writeRows({{"b", "1"}, {"b", "2"}, {"a", "3"}, {"c", "1"}, {"b", "1"}}, 0, true), (Rows{{"b", "1"}, {"c", "1"}}));

    const auto [hits_after, misses_after] = getHitsAndMisses();
    EXPECT_EQ(hits_after - hits_before, 5u);
    EXPECT_EQ(misses_after - misses_before, 3u);
}

TEST(TimeSeriesDeduplicationCache, KeyOfTwoColumnsIdentifiesRow)
{
    /// Rows identified by the first two columns together (like `id` and `bucket` of the tags table), the third column differs.
    const Rows first_rows{{"a", "x", "1"}, {"a", "y", "1"}};
    const Rows next_rows{{"a", "x", "2"}, {"a", "y", "1"}, {"b", "x", "2"}};

    Fixture f;
    EXPECT_EQ(f.writeRows(first_rows, std::pair{0, 1}, false), first_rows);
    EXPECT_EQ(f.writeRows(next_rows, std::pair{0, 1}, false), (Rows{{"a", "x", "2"}, {"b", "x", "2"}}));

    Fixture g;
    EXPECT_EQ(g.writeRows(first_rows, std::pair{0, 1}, true), first_rows);
    EXPECT_EQ(g.writeRows(next_rows, std::pair{0, 1}, true), (Rows{{"b", "x", "2"}}));
}

TEST(TimeSeriesDeduplicationCache, KeyIdentifyingRowExpires)
{
    Fixture f;

    EXPECT_EQ(f.writeRows({{"a", "1"}}, 0, true), (Rows{{"a", "1"}}));

    f.now += std::chrono::seconds(Fixture::MIN_LIFETIME_SECONDS - 1);
    EXPECT_EQ(f.writeRows({{"a", "2"}}, 0, true), Rows{});

    f.now += std::chrono::seconds(Fixture::EXPIRATION_SECONDS);
    EXPECT_EQ(f.writeRows({{"a", "2"}}, 0, true), (Rows{{"a", "2"}}));
}
