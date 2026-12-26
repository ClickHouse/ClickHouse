#include <Storages/TimeSeries/TimeSeriesIDCache.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>

#include <gtest/gtest.h>

#include <array>
#include <initializer_list>
#include <optional>
#include <string_view>
#include <utility>


using namespace DB;

namespace
{
    struct Series
    {
        ColumnString::MutablePtr names = ColumnString::create();
        ColumnString::MutablePtr keys = ColumnString::create();
        ColumnString::MutablePtr values = ColumnString::create();
        IColumn::Offsets offsets;

        void add(std::string_view name, std::initializer_list<std::pair<std::string_view, std::string_view>> tags)
        {
            names->insertData(name.data(), name.size());
            for (const auto & [key, value] : tags)
            {
                keys->insertData(key.data(), key.size());
                values->insertData(value.data(), value.size());
            }
            offsets.push_back(keys->size());
        }

        [[nodiscard]] TimeSeriesIDCache::Input input() const { return {*names, offsets, *keys, *values}; }
    };

    auto getMany(TimeSeriesIDCache & cache, const TimeSeriesIDCache::Input & input, size_t num_rows)
    {
        VectorWithMemoryTracking<std::optional<TimeSeriesIDCache::Value>> result(num_rows);
        cache.visitHits(input, num_rows, [&](size_t i, const TimeSeriesIDCache::Value & value) { result[i] = value; });
        return result;
    }

    TimeSeriesIDCache::Value makeValue(UInt64 n)
    {
        return {n, UUID{UInt128{n + 1}}, static_cast<Int64>(n + 2), UInt128{n + 3}, UInt128{n + 4}};
    }
}

TEST(TimeSeriesIDCache, RawIdentityIncludesLengthsOrderAndMetricName)
{
    using namespace std::string_view_literals;

    TimeSeriesIDCache cache(1 << 20);
    Series data;
    data.add("a", {{"bc", "d\0e"sv}, {"f", "g"}});
    data.add("ab", {{"c", "d\0e"sv}, {"f", "g"}});
    data.add("a", {{"b", "cd\0e"sv}, {"f", "g"}});
    data.add("a", {{"bc", "d\0x"sv}, {"f", "g"}});
    data.add("a", {{"f", "g"}, {"bc", "d\0e"sv}});
    data.add("a", {{"bc", "d\0e"sv}, {"f", "g"}, {"", ""}});
    data.add("b", {{"bc", "d\0e"sv}, {"f", "g"}});
    data.add("a", {});
    data.add("a", {{"bc", "d\0e"sv}, {"f", "g"}});

    const std::array<size_t, 2> rows{7, 0};
    cache.setMany(data.input(), rows, std::array{makeValue(10), makeValue(20)});
    const auto results = getMany(cache, data.input(), data.names->size());
    ASSERT_EQ(results.size(), 9u);
    for (size_t i = 1; i < 7; ++i)
        EXPECT_FALSE(results[i]) << i;
    ASSERT_TRUE(results[7]);
    EXPECT_EQ(results[7]->metric_hash, 10u);
    for (size_t i : {0u, 8u})
    {
        ASSERT_TRUE(results[i]);
        EXPECT_EQ(results[i]->metric_hash, 20u);
        EXPECT_EQ(results[i]->tags_hash, UUID{UInt128{21}});
        EXPECT_EQ(results[i]->bucket, 22);
        EXPECT_EQ(results[i]->key_hash, UInt128{23});
        EXPECT_EQ(results[i]->row_hash, UInt128{24});
    }
}

TEST(TimeSeriesIDCache, ConcatenatedFieldsPreserveBoundaries)
{
    TimeSeriesIDCache cache(1 << 20);
    Series data;
    data.add("a", {{"ab", "x"}, {"c", "yz"}});
    data.add("a", {{"a", "x"}, {"bc", "yz"}});
    data.add("a", {{"ab", "xy"}, {"c", "z"}});
    data.add("a", {{"abc", "xyz"}, {"", ""}});

    cache.setMany(data.input(), std::array<size_t, 1>{0}, std::array{makeValue(10)});
    const auto results = getMany(cache, data.input(), data.names->size());
    ASSERT_TRUE(results[0]);
    for (size_t i = 1; i < results.size(); ++i)
        EXPECT_FALSE(results[i]) << i;
}

TEST(TimeSeriesIDCache, PlainAndGenericColumnsEncodeIdentically)
{
    TimeSeriesIDCache cache(1 << 20);
    constexpr size_t count = 130;
    const String key(128, 'k');
    Series data;
    data.names->insertData("a", 1);
    for (size_t i = 0; i < count; ++i)
    {
        data.keys->insertData(key.data(), key.size());
        data.values->insertData("", 0);
    }
    data.offsets.push_back(count);

    Series singleton;
    singleton.add("a", {{key, ""}});
    auto keys = ColumnConst::create(std::move(singleton.keys), count);
    auto values = ColumnConst::create(std::move(singleton.values), count);
    const TimeSeriesIDCache::Input generic{*data.names, data.offsets, *keys, *values};

    cache.setMany(data.input(), std::array<size_t, 1>{0}, std::array{makeValue(10)});
    auto results = getMany(cache, generic, 1);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(results[0]->metric_hash, 10u);
    cache.setMany(generic, std::array<size_t, 1>{0}, std::array{makeValue(20)});
    results = getMany(cache, data.input(), 1);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(results[0]->metric_hash, 20u);
}

TEST(TimeSeriesIDCache, UpdatesTheWholeValueAndAccountsForKeyBytes)
{
    TimeSeriesIDCache cache(4096);
    Series data;
    const String large_value(3000, 'a');
    data.add("a", {{"k", large_value}});
    data.add("b", {{"k", large_value}});
    data.add("c", {{"k", String(8192, 'a')}});

    cache.setMany(data.input(), std::array<size_t, 3>{0, 2, 1}, std::array{makeValue(1), makeValue(2), makeValue(3)});
    auto results = getMany(cache, data.input(), data.names->size());
    ASSERT_EQ(results.size(), 3u);
    EXPECT_FALSE(results[0]);
    ASSERT_TRUE(results[1]);
    EXPECT_EQ(results[1]->metric_hash, 3u);
    EXPECT_FALSE(results[2]);

    cache.setMany(data.input(), std::array<size_t, 1>{1}, std::array{makeValue(9)});
    results = getMany(cache, data.input(), data.names->size());
    ASSERT_TRUE(results[1]);
    EXPECT_EQ(results[1]->bucket, 11);
    EXPECT_EQ(results[1]->key_hash, UInt128{12});
    EXPECT_EQ(results[1]->row_hash, UInt128{13});
}

TEST(TimeSeriesIDCache, MultipleBatchesPreserveOriginalRowPositions)
{
    TimeSeriesIDCache cache(4 << 20);
    Series data;
    EXPECT_TRUE(getMany(cache, data.input(), data.names->size()).empty());
    VectorWithMemoryTracking<size_t> rows;
    VectorWithMemoryTracking<TimeSeriesIDCache::Value> values;
    for (size_t i = 0; i < 3000; ++i)
    {
        data.add(std::to_string(i), {{"job", "test"}});
        if (i % 2)
        {
            rows.push_back(i);
            values.push_back(makeValue(i));
        }
    }

    cache.setMany(data.input(), rows, values);
    const auto results = getMany(cache, data.input(), data.names->size());
    ASSERT_EQ(results.size(), 3000u);
    for (size_t i = 0; i < results.size(); ++i)
    {
        ASSERT_EQ(results[i].has_value(), i % 2 != 0);
        if (results[i])
            EXPECT_EQ(results[i]->metric_hash, i);
    }
}

TEST(TimeSeriesIDCache, SamplesDoNotPromoteOneOffSeriesOrUseTrailingRows)
{
    using Mode = TimeSeriesIDCache::LookupMode;
    TimeSeriesIDCache cache(1 << 20);
    Series data;
    for (size_t i = 0; i < 256; ++i)
        data.add("cold", {{"host", std::to_string(i)}});
    for (size_t i = 0; i < 256; ++i)
        data.add("warm", {{"job", "web"}});

    EXPECT_EQ(cache.getLookupMode(data.input(), 1), Mode::Eager);
    EXPECT_EQ(cache.getLookupMode(data.input(), 512), Mode::Bypass);
    cache.setMany(data.input(), std::array<size_t, 1>{256}, std::array{makeValue(7)});
    EXPECT_EQ(cache.getLookupMode(data.input(), 256), Mode::Bypass);
    EXPECT_EQ(cache.getLookupMode(data.input(), 512), Mode::OnReuse);
    EXPECT_EQ(cache.getLookupMode(data.input(), 256), Mode::Bypass);
    /// The first position is sampled. One recurring key there shouldn't force a lookup for the other 255.
    cache.setMany(data.input(), std::array<size_t, 1>{0}, std::array{makeValue(8)});
    EXPECT_EQ(cache.getLookupMode(data.input(), 256), Mode::Bypass);
    const auto results = getMany(cache, data.input(), 512);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(results[0]->metric_hash, 8u);
    EXPECT_FALSE(results[1]);
    ASSERT_TRUE(results[511]);
    EXPECT_EQ(results[511]->metric_hash, 7u);
}
