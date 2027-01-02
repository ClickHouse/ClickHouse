#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <optional>
#include <set>
#include <thread>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Transforms/DistinctSetFilter.h>
#include <Common/assert_cast.h>
#include <Common/ColumnsHashing.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/iota.h>

namespace DB::ErrorCodes
{
    extern const int SET_SIZE_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

using RowsMultiset = std::multiset<std::vector<Field>>;

RowsMultiset collectRows(const Columns & columns, size_t num_rows)
{
    RowsMultiset rows;
    for (size_t i = 0; i < num_rows; ++i)
    {
        std::vector<Field> row;
        row.reserve(columns.size());
        for (const auto & column : columns)
            row.push_back((*column)[i]);
        rows.insert(std::move(row));
    }
    return rows;
}

/// Feeds the chunks through the filter and checks that the keys extracted from the set are exactly
/// the comparison keys of the emitted rows.
void checkExtractionRoundTrip(
    const Block & header, std::vector<Columns> chunks, size_t max_batch_rows = 1)
{
    std::optional<DistinctSetFilter> filter(
        std::in_place, header, ColumnNumbers{}, SizeLimits{});

    RowsMultiset emitted;
    size_t emitted_count = 0;
    for (auto & columns : chunks)
    {
        const size_t num_rows = columns.front()->size();
        Chunk filtered = filter->filter(Chunk(std::move(columns), num_rows));
        if (filtered.hasRows())
        {
            emitted_count += filtered.getNumRows();
            if (filter->getKeyRepresentation() == SpillKeyRepresentation::Hash128)
            {
                ColumnRawPtrs keys;
                for (const auto & column : filtered.getColumns())
                    keys.push_back(column.get());
                for (size_t row = 0; row < filtered.getNumRows(); ++row)
                    emitted.insert({Field(ColumnsHashing::hash128(row, keys.size(), keys))});
            }
            else
            {
                auto rows = collectRows(filtered.getColumns(), filtered.getNumRows());
                emitted.merge(rows);
            }
        }
    }

    const size_t expected_count = filter->getTotalRowCount();
    auto extractor = std::move(*filter).extractSeenGroups();
    filter.reset();

    std::vector<Columns> batches;
    size_t extracted_count = 0;
    while (true)
    {
        auto batch = extractor->next(max_batch_rows, /*max_bytes=*/ 0);
        if (batch.keys.empty())
            break;

        const size_t num_rows = batch.keys.front()->size();
        EXPECT_GT(num_rows, 0);
        EXPECT_LE(num_rows, max_batch_rows);
        extracted_count += num_rows;

        /// Each `DISTINCT` key stands for the one row emitted for it.
        ASSERT_EQ(batch.seen_rows->size(), num_rows);
        for (size_t row = 0; row < num_rows; ++row)
            EXPECT_EQ(batch.seen_rows->getUInt(row), 1);

        Columns columns;
        for (auto & column : batch.keys)
            columns.push_back(std::move(column));
        batches.push_back(std::move(columns));
    }

    EXPECT_TRUE(extractor->next(max_batch_rows, /*max_bytes=*/ 0).keys.empty());
    extractor.reset();

    /// The materialized values remain readable after the extractor and its table are released.
    RowsMultiset extracted;
    for (const auto & columns : batches)
    {
        auto rows = collectRows(columns, columns.front()->size());
        extracted.merge(rows);
    }

    EXPECT_EQ(extracted_count, emitted_count);
    EXPECT_EQ(extracted_count, expected_count);
    EXPECT_EQ(extracted, emitted);
}

template <typename ColumnType, typename T>
ColumnPtr makeNumberColumn(const std::vector<T> & values)
{
    auto column = ColumnType::create();
    for (const auto & value : values)
        column->insertValue(value);
    return column;
}

ColumnPtr makeColumn(const std::vector<UInt64> & values)
{
    auto column = ColumnUInt64::create();
    for (const auto value : values)
        column->insertValue(value);
    return column;
}

ColumnPtr makeStringColumn(const std::vector<String> & values)
{
    auto column = ColumnString::create();
    for (const auto & value : values)
        column->insertData(value.data(), value.size());
    return column;
}

}

TEST(DistinctSetFilterExtraction, Key8)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt8>(), "k")};
    checkExtractionRoundTrip(
        header,
        {{makeNumberColumn<ColumnUInt8, UInt8>({0, 1, 1, 255})}, {makeNumberColumn<ColumnUInt8, UInt8>({255, 7})}});
}

TEST(DistinctSetFilterExtraction, Key16)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt16>(), "k")};
    checkExtractionRoundTrip(header, {{makeNumberColumn<ColumnUInt16, UInt16>({0, 1, 40000, 40000, 65535})}});
}

TEST(DistinctSetFilterExtraction, Key32)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt32>(), "k")};
    checkExtractionRoundTrip(header, {{makeNumberColumn<ColumnUInt32, UInt32>({0, 1, 2, 1000000000, 0})}});
}

TEST(DistinctSetFilterExtraction, Key64)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};
    checkExtractionRoundTrip(header, {{makeNumberColumn<ColumnUInt64, UInt64>({0, 1, 2, 1, 0, 999999999999})}});
}

TEST(DistinctSetFilterExtraction, Key64Batching)
{
    std::vector<UInt64> values(100);
    for (size_t i = 0; i < values.size(); ++i)
        values[i] = i % 37;

    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};
    checkExtractionRoundTrip(header, {{makeNumberColumn<ColumnUInt64, UInt64>(values)}}, /*max_batch_rows=*/ 10);
}

TEST(DistinctSetFilterExtraction, KeyString)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "k")};
    checkExtractionRoundTrip(
        header,
        {{makeStringColumn({"", "a", "a", "some long string that certainly does not fit inline"})},
         {makeStringColumn({"", "b", "some long string that certainly does not fit inline"})}});
}

TEST(DistinctSetFilterExtraction, KeyFixedString)
{
    auto column = ColumnFixedString::create(40);
    for (const auto & value : {String(40, 'a'), String(40, 'b'), String(40, 'a'), String(40, 'c')})
        column->insertData(value.data(), value.size());

    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeFixedString>(40), "k")};
    checkExtractionRoundTrip(header, {{std::move(column)}});
}

TEST(DistinctSetFilterExtraction, KeysFixedMultipleColumns)
{
    const Block header
        = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt32>(), "a"),
           ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "b")};
    checkExtractionRoundTrip(
        header,
        {{makeNumberColumn<ColumnUInt32, UInt32>({1, 1, 2, 2}), makeNumberColumn<ColumnUInt64, UInt64>({10, 10, 10, 20})},
         {makeNumberColumn<ColumnUInt32, UInt32>({1, 3}), makeNumberColumn<ColumnUInt64, UInt64>({10, 30})}});
}

TEST(DistinctSetFilterExtraction, KeysFixedReorderedBySize)
{
    /// The prepared-keys packing lays the columns out by size in descending order, not in the column
    /// order; the extraction must invert that permutation.
    const Block header
        = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt8>(), "a"),
           ColumnWithTypeAndName(make_intrusive<DataTypeUInt32>(), "b"),
           ColumnWithTypeAndName(make_intrusive<DataTypeUInt16>(), "c")};
    checkExtractionRoundTrip(
        header,
        {{makeNumberColumn<ColumnUInt8, UInt8>({1, 1, 2}),
          makeNumberColumn<ColumnUInt32, UInt32>({100, 100, 200}),
          makeNumberColumn<ColumnUInt16, UInt16>({7, 7, 8})}});
}

TEST(DistinctSetFilterExtraction, NullableKey)
{
    auto make_column = [](const std::vector<std::optional<UInt64>> & values)
    {
        auto column = ColumnNullable::create(ColumnUInt64::create(), ColumnUInt8::create());
        for (const auto & value : values)
        {
            if (value)
                column->insert(Field(*value));
            else
                column->insertDefault();
        }
        return ColumnPtr(std::move(column));
    };

    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "k")};
    checkExtractionRoundTrip(header, {{make_column({1, {}, 2, {}, 1, 42})}});
}

TEST(DistinctSetFilterExtraction, FloatBitPatternsSurviveExtraction)
{
    /// NaNs with different payloads are different distinct values (binary comparison); the extraction must
    /// preserve both. `-0.` is the same key as `0.` (see `replaceNegativeZeros`), and the set holds `0.`.
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeFloat64>(), "k")};

    const Float64 nan = std::bit_cast<Float64>(0x7ff8000000000000ULL);
    const Float64 nan_with_payload = std::bit_cast<Float64>(0x7ff8000000000001ULL);

    DistinctSetFilter filter(header, {}, SizeLimits{});
    auto column = makeNumberColumn<ColumnFloat64, Float64>({-0., 0., nan, nan_with_payload, nan, -0.});
    Chunk filtered = filter.filter(Chunk({column}, 6));
    ASSERT_EQ(filtered.getNumRows(), 3u);

    auto extractor = std::move(filter).extractSeenGroups();
    auto batch = extractor->next(3, /*max_bytes=*/ 0).keys;
    ASSERT_EQ(batch.size(), 1u);
    EXPECT_TRUE(extractor->next(3, /*max_bytes=*/ 0).keys.empty());
    const auto & extracted = assert_cast<const ColumnFloat64 &>(*batch[0]).getData();
    ASSERT_EQ(extracted.size(), 3u);
    std::vector<UInt64> extracted_bits;
    for (const auto value : extracted)
        extracted_bits.push_back(std::bit_cast<UInt64>(value));
    std::ranges::sort(extracted_bits);
    EXPECT_EQ(extracted_bits, (std::vector<UInt64>{0, 0x7ff8000000000000ULL, 0x7ff8000000000001ULL}));
}

TEST(DistinctSetFilterSemantics, ThrowModeAllowsReachingTheLimitExactly)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};

    SizeLimits limits(/*max_rows=*/ 2, /*max_bytes=*/ 0, OverflowMode::THROW);
    DistinctSetFilter filter(header, {}, limits);

    /// The 'throw' mode uses a strict comparison: a set of exactly `max_rows` keys is allowed.
    EXPECT_EQ(filter.filter(Chunk({makeColumn({1, 2})}, 2)).getNumRows(), 2u);
    EXPECT_ANY_THROW(filter.filter(Chunk({makeColumn({3})}, 1)));
}

TEST(DistinctSetFilterSemantics, BreakModeKeepsTheCrossingChunkAndReportsTheLimit)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};

    SizeLimits limits(/*max_rows=*/ 2, /*max_bytes=*/ 0, OverflowMode::BREAK);
    DistinctSetFilter filter(header, {}, limits);

    EXPECT_EQ(filter.filter(Chunk({makeColumn({1})}, 1)).getNumRows(), 1u);
    EXPECT_FALSE(filter.isLimitReached());

    /// The 'break' mode returns the new rows of the chunk that crosses the limit (their keys are in
    /// the set) and reports the limit, so that the caller stops reading with a partial result instead
    /// of discarding the crossing chunk.
    EXPECT_EQ(filter.filter(Chunk({makeColumn({2, 3})}, 2)).getNumRows(), 2u);
    EXPECT_EQ(filter.getTotalRowCount(), 3u);
    EXPECT_TRUE(filter.isLimitReached());
}

TEST(DistinctSetFilterSemantics, LowCardinalityPathMatchesGenericPath)
{
    /// The `LowCardinality` fast path must produce exactly the same distinct rows as the generic hash path
    /// over the equal data.
    auto lc_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block lc_header = {ColumnWithTypeAndName(lc_type, "k")};
    const Block str_header = {ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "k")};

    const std::vector<std::vector<String>> chunks_data
        = {{"a", "b", "a"}, {"b", "c", "c"}, {"a", "d"}, {"d", "d", "d"}};

    DistinctSetFilter lc_filter(lc_header, {}, SizeLimits{});
    DistinctSetFilter str_filter(str_header, {}, SizeLimits{});

    std::multiset<String> lc_emitted;
    std::multiset<String> str_emitted;

    for (const auto & values : chunks_data)
    {
        auto lc_column = lc_type->createColumn();
        for (const auto & value : values)
            lc_column->insertData(value.data(), value.size());

        auto lc_result = lc_filter.filter(Chunk(Columns{std::move(lc_column)}, values.size()));
        for (size_t i = 0; i < lc_result.getNumRows(); ++i)
            lc_emitted.insert((*lc_result.getColumns()[0])[i].safeGet<String>());

        auto str_result = str_filter.filter(Chunk(Columns{makeStringColumn(values)}, values.size()));
        for (size_t i = 0; i < str_result.getNumRows(); ++i)
            str_emitted.insert((*str_result.getColumns()[0])[i].safeGet<String>());
    }

    EXPECT_EQ(lc_emitted, str_emitted);
    EXPECT_EQ(lc_emitted, (std::multiset<String>{"a", "b", "c", "d"}));
}

TEST(DistinctSetFilterExtraction, Keys32TwoSmallColumns)
{
    /// `UInt8` and `UInt16` use `keys32`, with the wider column packed first.
    const Block header
        = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt8>(), "a"),
           ColumnWithTypeAndName(make_intrusive<DataTypeUInt16>(), "b")};

    checkExtractionRoundTrip(
        header,
        {{makeNumberColumn<ColumnUInt8, UInt8>({1, 2, 1, 255}), makeNumberColumn<ColumnUInt16, UInt16>({7, 7, 40000, 40000})}});
}

TEST(DistinctSetFilterExtraction, Keys256MultipleColumns)
{
    /// Three `UInt64` columns occupy 24 bytes and use `keys256`.
    const Block header
        = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "a"),
           ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "b"),
           ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "c")};

    checkExtractionRoundTrip(
        header,
        {{makeNumberColumn<ColumnUInt64, UInt64>({1, 1, 2, 1}),
          makeNumberColumn<ColumnUInt64, UInt64>({10, 10, 10, 11}),
          makeNumberColumn<ColumnUInt64, UInt64>({100, 100, 100, 100})}});
}

TEST(DistinctSetFilterExtraction, NullableKeys256TwoColumns)
{
    auto make_column = [](const std::vector<std::optional<UInt64>> & values)
    {
        auto column = ColumnNullable::create(ColumnUInt64::create(), ColumnUInt8::create());
        for (const auto & value : values)
        {
            if (value)
                column->insert(Field(*value));
            else
                column->insertDefault();
        }
        return ColumnPtr(std::move(column));
    };

    /// Two nullable `UInt64` columns need 16 value bytes plus a null bitmap and use `nullable_keys256`.
    const Block header
        = {ColumnWithTypeAndName(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "a"),
           ColumnWithTypeAndName(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "b")};

    checkExtractionRoundTrip(
        header, {{make_column({1, {}, 1, {}, 1}), make_column({2, 2, {}, {}, 2})}});
}

TEST(DistinctSetFilterExtraction, MixedNullableAndPlainColumns)
{
    auto make_nullable_column = [](const std::vector<std::optional<UInt64>> & values)
    {
        auto column = ColumnNullable::create(ColumnUInt32::create(), ColumnUInt8::create());
        for (const auto & value : values)
        {
            if (value)
                column->insert(Field(*value));
            else
                column->insertDefault();
        }
        return ColumnPtr(std::move(column));
    };

    /// A nullable and a plain column use `nullable_keys128`, exercising both nullability paths in unpacking.
    const Block header
        = {ColumnWithTypeAndName(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt32>()), "a"),
           ColumnWithTypeAndName(make_intrusive<DataTypeUInt32>(), "b")};

    checkExtractionRoundTrip(
        header,
        {{make_nullable_column({1, {}, 1, {}}), makeNumberColumn<ColumnUInt32, UInt32>({5, 5, 6, 6})}});
}

namespace
{

/// A `LowCardinality(String)` column of `num_rows` rows whose dictionary holds at least `dictionary_size`
/// entries: the rows are cut from a column that used them all, and a cut keeps the dictionary.
ColumnPtr makeLowCardinalityColumnWithLargeDictionary(const DataTypePtr & lc_type, size_t dictionary_size, size_t num_rows)
{
    auto column = lc_type->createColumn();
    for (size_t i = 0; i < dictionary_size; ++i)
    {
        const auto value = std::to_string(i);
        column->insertData(value.data(), value.size());
    }

    auto rows = column->cut(0, num_rows);
    EXPECT_GE(assert_cast<const ColumnLowCardinality &>(*rows).getDictionary().size(), dictionary_size);
    return rows;
}

}

TEST(DistinctLowCardinalityFilter, ReleasesDisabledDictionaryState)
{
    MemoryTracker query{&total_memory_tracker, VariableContext::Process, false};
    std::thread([&]
    {
        ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&query);
        thread_status.untracked_memory_limit = 0;
        const auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
        const size_t dictionary_size = 200000;
        const Columns dictionaries{
            makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size, 6),
            makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size + 1, 6)};
        DistinctLowCardinalityFilter filter;
        for (size_t i = 0; i < 4; ++i)
        {
            const auto column = dictionaries[i % dictionaries.size()]->cut(i, 1);
            const auto mask = filter.buildMaskIfApplicable(*column, 1);
            ASSERT_TRUE(mask.has_value());
            ASSERT_EQ(mask->size(), 1);
            EXPECT_EQ((*mask)[0], 1);
        }

        const auto column = dictionaries.front()->cut(4, 1);
        const size_t bitmap_bytes = filter.getTotalByteCount();
        ASSERT_GE(bitmap_bytes, 2 * dictionary_size);
        const auto memory_before = query.get();
        const auto mask = filter.buildMaskIfApplicable(*column, 1);
        const auto memory_after = query.get();
        ASSERT_TRUE(mask.has_value());
        ASSERT_EQ(mask->size(), 1);
        EXPECT_EQ((*mask)[0], 1);
        EXPECT_EQ(filter.getTotalByteCount(), 0);
        EXPECT_LE(
            memory_after, memory_before - static_cast<Int64>(bitmap_bytes) + static_cast<Int64>(mask->allocated_bytes()));
        EXPECT_FALSE(filter.buildMaskIfApplicable(*dictionaries.front(), 6).has_value());
        EXPECT_EQ(filter.getTotalByteCount(), 0);
    }).join();
}

TEST(DistinctLowCardinalityFilter, RetainsUsefulDictionaryState)
{
    const auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const auto dictionary = makeLowCardinalityColumnWithLargeDictionary(type, 100, 2);
    const auto repeated = dictionary->cut(0, 1);
    DistinctLowCardinalityFilter filter;
    for (size_t i = 0; i < 6; ++i)
    {
        const auto mask = filter.buildMaskIfApplicable(*repeated, 1);
        ASSERT_TRUE(mask.has_value());
        EXPECT_EQ(mask->size(), i == 0 ? 1 : 0);
        EXPECT_GE(filter.getTotalByteCount(), 100);
    }
    const auto next = dictionary->cut(1, 1);
    const auto mask = filter.buildMaskIfApplicable(*next, 1);
    ASSERT_TRUE(mask.has_value());
    ASSERT_EQ(mask->size(), 1);
    EXPECT_EQ((*mask)[0], 1);
}

TEST(DistinctLowCardinalityFilter, DoesNotKeepUnrepeatedNonSharedDictionaries)
{
    const auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const size_t num_chunks = 50;
    const size_t num_rows = 100;
    /// Every chunk has a dictionary of its own, `{"", "u<i>", "v<i % 10>"}`: a unique value in the first row and
    /// a value shared with other chunks in the rest.
    const auto make_column = [&](size_t i)
    {
        auto column = type->createColumn();
        const auto unique_value = "u" + std::to_string(i);
        column->insertData(unique_value.data(), unique_value.size());
        const auto repeated_value = "v" + std::to_string(i % 10);
        for (size_t row = 1; row < num_rows; ++row)
            column->insertData(repeated_value.data(), repeated_value.size());
        return ColumnPtr(std::move(column));
    };

    const auto make_shared_column = [&](size_t dictionary_size)
    {
        const auto source = makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size, 3);
        const auto & source_lc = assert_cast<const ColumnLowCardinality &>(*source);
        return ColumnLowCardinality::create(source_lc.getDictionaryPtr(), source_lc.getIndexesPtr(), /*is_shared=*/true);
    };

    DistinctLowCardinalityFilter lc_filter;

    /// Shared dictionaries do not count towards the observation window, neither a new one nor one that recurs.
    const auto early_shared_column = make_shared_column(4);
    for (size_t i = 0; i < 2; ++i)
    {
        const auto mask = lc_filter.buildMaskIfApplicable(*early_shared_column, 3);
        ASSERT_TRUE(mask.has_value());
        EXPECT_EQ(mask->size(), i == 0 ? 3 : 0);
    }

    size_t retained_bytes = lc_filter.getTotalByteCount();
    for (size_t i = 0; i < num_chunks; ++i)
    {
        const auto mask = lc_filter.buildMaskIfApplicable(*make_column(i), num_rows);
        ASSERT_TRUE(mask.has_value());
        ASSERT_EQ(mask->size(), num_rows);
        for (size_t row = 0; row < num_rows; ++row)
            ASSERT_EQ((*mask)[row], static_cast<UInt8>(row < 2)) << "chunk " << i << ", row " << row;

        /// Only the states of the first five dictionaries are kept.
        EXPECT_EQ(lc_filter.getTotalByteCount() > retained_bytes, i < 5) << "chunk " << i;
        retained_bytes = lc_filter.getTotalByteCount();
    }
    EXPECT_EQ(lc_filter.estimateGrowthMemory(*make_column(num_chunks)), 0);

    /// A shared dictionary is still identified by content: its second chunk reuses the state of the first.
    const auto shared_column = make_shared_column(3);
    EXPECT_GT(lc_filter.estimateGrowthMemory(*shared_column), 0);
    const auto first_shared_mask = lc_filter.buildMaskIfApplicable(*shared_column, 3);
    ASSERT_TRUE(first_shared_mask.has_value());
    EXPECT_EQ(first_shared_mask->size(), 3);
    EXPECT_GT(lc_filter.getTotalByteCount(), retained_bytes);
    const auto second_shared_mask = lc_filter.buildMaskIfApplicable(*shared_column, 3);
    ASSERT_TRUE(second_shared_mask.has_value());
    EXPECT_EQ(second_shared_mask->size(), 0);

    const Block header = {ColumnWithTypeAndName(type, "k")};
    DistinctSetFilter filter(header, {}, SizeLimits{});
    std::set<String> emitted;
    size_t emitted_count = 0;
    for (size_t i = 0; i < num_chunks; ++i)
    {
        const auto result = filter.filter(Chunk({make_column(i)}, num_rows));
        emitted_count += result.getNumRows();
        for (size_t row = 0; row < result.getNumRows(); ++row)
            emitted.insert((*result.getColumns().front())[row].safeGet<String>());
    }

    std::set<String> expected;
    for (size_t i = 0; i < num_chunks; ++i)
        expected.insert("u" + std::to_string(i));
    for (size_t i = 0; i < 10; ++i)
        expected.insert("v" + std::to_string(i));
    EXPECT_EQ(emitted_count, expected.size());
    EXPECT_EQ(emitted, expected);
}

TEST(DistinctLowCardinalityFilter, KeepsRecurringNonSharedDictionaries)
{
    const auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    DistinctLowCardinalityFilter filter;
    /// Two separately built dictionaries with equal content: the second one finds the state of the first.
    for (size_t i = 0; i < 2; ++i)
    {
        const auto mask = filter.buildMaskIfApplicable(*makeLowCardinalityColumnWithLargeDictionary(type, 3, 3), 3);
        ASSERT_TRUE(mask.has_value());
        EXPECT_EQ(mask->size(), i == 0 ? 3 : 0);
    }

    /// After a recurrence, more new dictionaries than the observation window still get a kept state.
    for (size_t dictionary_size = 4; dictionary_size < 10; ++dictionary_size)
    {
        SCOPED_TRACE(dictionary_size);
        const auto column = makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size, 3);
        EXPECT_GT(filter.estimateGrowthMemory(*column), 0);
        const size_t bytes_before = filter.getTotalByteCount();
        ASSERT_TRUE(filter.buildMaskIfApplicable(*column, 3).has_value());
        EXPECT_GT(filter.getTotalByteCount(), bytes_before);
    }
}

TEST(DistinctSetFilterSemantics, DisabledLowCardinalityStateDoesNotConsumeByteLimit)
{
    const auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block header = {ColumnWithTypeAndName(type, "k")};
    const size_t dictionary_size = 200000;
    const auto small_dictionary = makeLowCardinalityColumnWithLargeDictionary(type, 4, 4);
    const auto large_dictionary = makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size, 6);
    for (const auto overflow_mode : {OverflowMode::THROW, OverflowMode::BREAK})
    {
        SCOPED_TRACE(static_cast<int>(overflow_mode));
        const SizeLimits limits(/*max_rows=*/ 0, /*max_bytes=*/ dictionary_size / 2, overflow_mode);
        DistinctSetFilter filter(header, {}, limits);
        for (size_t i = 0; i < 4; ++i)
            ASSERT_EQ(filter.filter(Chunk({small_dictionary->cut(i, 1)}, 1)).getNumRows(), 1);

        /// The fifth chunk disables the bitmap while the hash set retains all previously seen keys.
        auto result = filter.filter(Chunk({large_dictionary->cut(3, 2)}, 2));
        ASSERT_EQ(result.getNumRows(), 1);
        EXPECT_EQ((*result.getColumns().front())[0].safeGet<String>(), "4");
        EXPECT_LT(filter.getTotalByteCount(), limits.max_bytes);
        EXPECT_FALSE(filter.isLimitReached());

        result = filter.filter(Chunk({large_dictionary}, 6));
        ASSERT_EQ(result.getNumRows(), 1);
        EXPECT_EQ((*result.getColumns().front())[0].safeGet<String>(), "5");
        EXPECT_EQ(filter.getTotalRowCount(), 6);
        EXPECT_LT(filter.getTotalByteCount(), limits.max_bytes);
        EXPECT_FALSE(filter.isLimitReached());
    }
}

TEST(DistinctSetFilterSemantics, LowCardinalityBitmapsCountTowardsTheByteSize)
{
    /// The `LowCardinality` fast path keeps a bitmap of the seen indices per dictionary. Its size is that
    /// of the dictionary, not of the data seen, so a few rows over a large dictionary occupy far more than
    /// their keys in the set, and the reported size must include it.
    auto lc_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block header = {ColumnWithTypeAndName(lc_type, "k")};
    const size_t dictionary_size = 200000;

    DistinctSetFilter filter(header, {}, SizeLimits{});
    filter.filter(Chunk(Columns{makeLowCardinalityColumnWithLargeDictionary(lc_type, dictionary_size, 3)}, 3));
    EXPECT_GE(filter.getTotalByteCount(), dictionary_size);
}

TEST(DistinctSetFilterSemantics, ByteLimitSeesTheLowCardinalityBitmaps)
{
    /// The same three rows stay far below the limit as plain strings; over a large dictionary the bitmap
    /// of the fast path exceeds it, and the limit must notice.
    auto lc_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block lc_header = {ColumnWithTypeAndName(lc_type, "k")};
    const Block str_header = {ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "k")};
    const size_t dictionary_size = 200000;
    SizeLimits limits(/*max_rows=*/ 0, /*max_bytes=*/ dictionary_size / 2, OverflowMode::THROW);

    DistinctSetFilter str_filter(str_header, {}, limits);
    EXPECT_NO_THROW(str_filter.filter(Chunk(Columns{makeStringColumn({"0", "1", "2"})}, 3)));

    DistinctSetFilter lc_filter(lc_header, {}, limits);
    EXPECT_ANY_THROW(lc_filter.filter(Chunk(Columns{makeLowCardinalityColumnWithLargeDictionary(lc_type, dictionary_size, 3)}, 3)));
}

TEST(DistinctSetFilterSemantics, DuplicateKeysEnforceByteLimit)
{
    auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block header = {ColumnWithTypeAndName(type, "k")};
    const size_t dictionary_size = 200000;

    for (const auto overflow_mode : {OverflowMode::THROW, OverflowMode::BREAK})
    {
        SCOPED_TRACE(static_cast<int>(overflow_mode));
        const SizeLimits limits(/*max_rows=*/ 0, /*max_bytes=*/ dictionary_size / 2, overflow_mode);
        DistinctSetFilter filter(header, {}, limits);
        const auto small_dictionary = makeLowCardinalityColumnWithLargeDictionary(type, 3, 3);

        ASSERT_EQ(filter.filter(Chunk({small_dictionary}, 3)).getNumRows(), 3);
        auto larger_dictionary = makeLowCardinalityColumnWithLargeDictionary(type, 100, 3);
        EXPECT_FALSE(filter.filter(Chunk({larger_dictionary}, 3)).hasRows());
        EXPECT_FALSE(filter.isLimitReached());
        ASSERT_LT(filter.getTotalByteCount(), limits.max_bytes);

        /// A new dictionary retains a bitmap even when its rows contain only previously seen keys.
        auto duplicates = makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size, 3);
        if (overflow_mode == OverflowMode::THROW)
        {
            try
            {
                filter.filter(Chunk({duplicates}, 3));
                ADD_FAILURE() << "Expected the dictionary bitmap to exceed the byte limit";
            }
            catch (const Exception & exception)
            {
                EXPECT_EQ(exception.code(), ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
            }
        }
        else
        {
            EXPECT_FALSE(filter.filter(Chunk({duplicates}, 3)).hasRows());
            EXPECT_TRUE(filter.isLimitReached());
        }
        EXPECT_EQ(filter.getTotalRowCount(), 3);
        EXPECT_GT(filter.getTotalByteCount(), limits.max_bytes);
    }
}

TEST(DistinctSetFilterExtraction, CompositeFingerprints)
{
    /// Composite variable-width keys retain the same fingerprints used for hash-table equality.
    const Block header
        = {ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "a"), ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "b")};
    checkExtractionRoundTrip(
        header,
        {{makeStringColumn({"a", "b", "a"}), makeStringColumn({"x", "y", "x"})}, {makeStringColumn({"a", "c"}), makeStringColumn({"y", "z"})}},
        /*max_batch_rows=*/ 2);
}

TEST(DistinctSetFilterExtraction, LowCardinalityFingerprints)
{
    auto lc_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block header = {ColumnWithTypeAndName(lc_type, "k")};

    std::vector<Columns> chunks;
    for (const auto & values : std::vector<std::vector<String>>{{"a", "b", "a"}, {"c", "a", "d"}})
    {
        auto column = lc_type->createColumn();
        for (const auto & value : values)
            column->insertData(value.data(), value.size());
        chunks.push_back({std::move(column)});
    }
    checkExtractionRoundTrip(header, std::move(chunks), /*max_batch_rows=*/ 2);
}

TEST(DistinctSetFilterExtraction, NullableStringFingerprints)
{
    auto type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>());
    const Block header = {ColumnWithTypeAndName(type, "k")};

    auto column = type->createColumn();
    column->insert(Field("a"));
    column->insertDefault();
    column->insert(Field("b"));
    column->insert(Field("a"));
    column->insertDefault();
    checkExtractionRoundTrip(header, {{std::move(column)}}, /*max_batch_rows=*/ 2);
}

TEST(DistinctSetFilterExtraction, ByteTargetSplitsVariableWidthKeys)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "k")};
    std::vector<String> values;
    for (size_t i = 0; i < 100; ++i)
        values.push_back(std::to_string(i) + String(1000 + i, 'x'));

    auto input = makeStringColumn(values);
    const auto expected = collectRows({input}, values.size());
    DistinctSetFilter filter(header, {}, SizeLimits{});
    filter.filter(Chunk({std::move(input)}, values.size()));
    auto extractor = std::move(filter).extractSeenGroups();

    RowsMultiset extracted;
    size_t batch_count = 0;
    while (true)
    {
        const size_t byte_target = batch_count % 2 == 0 ? 4096 : 8192;
        auto batch = extractor->next(1000, byte_target).keys;
        if (batch.empty())
            break;
        ASSERT_EQ(batch.size(), 1);
        const size_t rows = batch.front()->size();
        EXPECT_GT(rows, 0);
        EXPECT_LT(rows, values.size());

        Columns columns;
        columns.push_back(std::move(batch.front()));
        auto current_rows = collectRows(columns, rows);
        extracted.merge(current_rows);
        if (extracted.size() < values.size())
            EXPECT_GE(columns.front()->allocatedBytes(), byte_target);
        ++batch_count;
    }

    EXPECT_GT(batch_count, 1);
    EXPECT_EQ(extracted, expected);
}

TEST(DistinctSetFilterExtraction, KeyLargerThanByteTargetMakesProgress)
{
    const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "k")};
    const String value(16384, 'x');
    DistinctSetFilter filter(header, {}, SizeLimits{});
    filter.filter(Chunk({makeStringColumn({value})}, 1));
    auto extractor = std::move(filter).extractSeenGroups();

    auto batch = extractor->next(1000, /*max_bytes=*/ 1024).keys;
    ASSERT_EQ(batch.size(), 1);
    ASSERT_EQ(batch.front()->size(), 1);
    EXPECT_GT(batch.front()->allocatedBytes(), 1024);
    EXPECT_TRUE(extractor->next(1000, /*max_bytes=*/ 1024).keys.empty());
    extractor.reset();
    EXPECT_EQ((*batch.front())[0].safeGet<String>(), value);
}

TEST(DistinctSetFilterExtraction, ReturnedColumnsSurviveEarlyExtractorDestruction)
{
    for (const size_t key_count : {1, 2})
    {
        SCOPED_TRACE(key_count);
        auto type = make_intrusive<DataTypeString>();
        Block header = {ColumnWithTypeAndName(type, "a")};
        Columns columns = {makeStringColumn({"first", "second", "third"})};
        if (key_count == 2)
        {
            header.insert(ColumnWithTypeAndName(type, "b"));
            columns.push_back(makeStringColumn({"first suffix", "second suffix", "third suffix"}));
        }

        /// One string retains arena-backed values; two strings retain fingerprints.
        ColumnRawPtrs keys;
        for (const auto & column : columns)
            keys.push_back(column.get());
        std::set<UInt128> expected_hashes;
        for (size_t row = 0; row < 3; ++row)
            expected_hashes.insert(ColumnsHashing::hash128(row, keys.size(), keys));
        DistinctSetFilter filter(header, {}, SizeLimits{});
        filter.filter(Chunk(std::move(columns), 3));
        auto extractor = std::move(filter).extractSeenGroups();
        auto batch = extractor->next(1, /*max_bytes=*/ 0).keys;
        ASSERT_EQ(batch.size(), 1);
        ASSERT_EQ(batch.front()->size(), 1);
        extractor.reset();

        if (key_count == 1)
        {
            const auto key = (*batch.front())[0].safeGet<String>();
            EXPECT_TRUE(key == "first" || key == "second" || key == "third");
        }
        else
            EXPECT_TRUE(expected_hashes.contains((*batch.front())[0].safeGet<UInt128>()));
    }
}

TEST(DistinctSetFilterGrowth, PreparationAndGrowthEstimationDoNotInsertRows)
{
    constexpr size_t num_rows = 1024;
    for (const bool populated : {false, true})
    {
        SCOPED_TRACE(populated);
        const Block header = {ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};
        DistinctSetFilter filter(header, {}, SizeLimits{});
        if (populated)
            filter.filter(Chunk({makeColumn({1, 2, 3, 4})}, 4));

        auto column = ColumnUInt64::create();
        column->getData().resize(num_rows);
        iota(column->getData().data(), column->size(), UInt64(0));
        Chunk input(Columns{std::move(column)}, num_rows);
        filter.prepareForInsert(input);

        const size_t prepared_bytes = filter.getTotalByteCount();
        const size_t growth_memory = filter.estimateGrowthMemory(input);
        EXPECT_GT(growth_memory, 0);
        EXPECT_EQ(filter.estimateGrowthMemory(input), growth_memory);
        EXPECT_EQ(filter.estimateGrowthMemory(Chunk(input.cloneEmptyColumns(), 0)), 0);
        EXPECT_EQ(filter.getTotalByteCount(), prepared_bytes);
        EXPECT_EQ(filter.getTotalRowCount(), populated ? 4 : 0);
        EXPECT_EQ(input.getNumRows(), num_rows);
        EXPECT_EQ(input.getColumns().front()->getUInt(num_rows - 1), num_rows - 1);

        const auto output = filter.filter(std::move(input));
        EXPECT_EQ(output.getNumRows(), num_rows - (populated ? 4 : 0));
        EXPECT_EQ(filter.getTotalRowCount(), num_rows);
    }
}

TEST(DistinctSetFilterGrowth, FixedTablesNeedNoGrowthMemory)
{
    for (const auto & type : DataTypes{make_intrusive<DataTypeUInt8>(), make_intrusive<DataTypeUInt16>()})
    {
        SCOPED_TRACE(type->getName());
        const Block header = {ColumnWithTypeAndName(type, "k")};
        DistinctSetFilter filter(header, {}, SizeLimits{});
        auto column = type->createColumn();
        column->insert(Field(UInt64(1)));
        column->insert(Field(UInt64(2)));
        Chunk input(Columns{std::move(column)}, 2);
        filter.prepareForInsert(input);

        EXPECT_EQ(filter.estimateGrowthMemory(Chunk(input.cloneEmptyColumns(), 0)), 0);
        Chunk large_input(Columns{input.getColumns().front()->cloneResized(1048576)}, 1048576);
        EXPECT_EQ(filter.estimateGrowthMemory(large_input), 0);
        filter.filter(std::move(input));
        EXPECT_EQ(filter.estimateGrowthMemory(large_input), 0);
    }
}

TEST(DistinctSetFilterGrowth, LowCardinalityBitmapGrowth)
{
    for (const auto & nested_type : DataTypes{
             make_intrusive<DataTypeString>(),
             make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>())})
    {
        const auto type = make_intrusive<DataTypeLowCardinality>(nested_type);
        const Block header = {ColumnWithTypeAndName(type, "k")};
        for (const size_t dictionary_size : {3, 200000})
        {
            SCOPED_TRACE(type->getName());
            SCOPED_TRACE(dictionary_size);
            DistinctSetFilter filter(header, {}, SizeLimits{});
            const auto column = makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size, 3);
            Chunk input({column}, 3);
            filter.prepareForInsert(input);

            const size_t bytes_before = filter.getTotalByteCount();
            const size_t estimated_growth = filter.estimateGrowthMemory(input);
            EXPECT_EQ(filter.estimateGrowthMemory(input), estimated_growth);
            EXPECT_EQ(filter.getTotalByteCount(), bytes_before);
            EXPECT_EQ(filter.getTotalRowCount(), 0);
            EXPECT_EQ(filter.estimateGrowthMemory(Chunk({column->cut(0, 0)}, 0)), 0);

            ASSERT_EQ(filter.filter(std::move(input)).getNumRows(), 3);
            EXPECT_EQ(estimated_growth, filter.getTotalByteCount() - bytes_before);
            EXPECT_GE(estimated_growth, dictionary_size);
            EXPECT_EQ(filter.estimateGrowthMemory(Chunk({column}, 3)), 0);

            const auto same_dictionary = makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size, 3);
            EXPECT_EQ(filter.estimateGrowthMemory(Chunk({same_dictionary}, 3)), 0);

            const auto new_dictionary = makeLowCardinalityColumnWithLargeDictionary(type, dictionary_size + 1, 3);
            Chunk duplicates({new_dictionary}, 3);
            const size_t bytes_with_first_dictionary = filter.getTotalByteCount();
            const size_t next_growth = filter.estimateGrowthMemory(duplicates);
            EXPECT_GE(next_growth, dictionary_size + 1);
            EXPECT_EQ(filter.filter(std::move(duplicates)).getNumRows(), 0);
            EXPECT_EQ(next_growth, filter.getTotalByteCount() - bytes_with_first_dictionary);
        }
    }
}

TEST(DistinctSetFilterGrowth, DisabledLowCardinalityBitmapNeedsNoGrowth)
{
    const auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block header = {ColumnWithTypeAndName(type, "k")};
    const auto column = makeLowCardinalityColumnWithLargeDictionary(type, 5, 5);
    DistinctSetFilter filter(header, {}, SizeLimits{});
    for (size_t row = 0; row < 5; ++row)
        ASSERT_EQ(filter.filter(Chunk({column->cut(row, 1)}, 1)).getNumRows(), 1);

    Chunk input({makeLowCardinalityColumnWithLargeDictionary(type, 200000, 3)}, 3);
    EXPECT_EQ(filter.estimateGrowthMemory(input), 0);
    EXPECT_EQ(filter.filter(std::move(input)).getNumRows(), 0);
}

TEST(DistinctSetFilterGrowth, MultipleKeysNeedNoLowCardinalityBitmap)
{
    const auto type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    const Block header = {
        ColumnWithTypeAndName(type, "k"),
        ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "other")};
    DistinctSetFilter filter(header, {}, SizeLimits{});
    Chunk input({makeLowCardinalityColumnWithLargeDictionary(type, 200000, 3), makeColumn({1, 2, 3})}, 3);
    filter.prepareForInsert(input);
    EXPECT_EQ(filter.estimateGrowthMemory(input), 0);
    EXPECT_EQ(filter.filter(std::move(input)).getNumRows(), 3);
}

TEST(DistinctSetFilterGrowth, PreparationMaterializesEveryInput)
{
    constexpr size_t num_rows = 1024;
    const Block header = {
        ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k"),
        ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "payload")};
    ColumnPtr constant = ColumnConst::create(makeStringColumn({String(128, 'x')}), num_rows);
    auto sparse = ColumnSparse::create(ColumnString::create());
    sparse->insertManyDefaults(num_rows - 1);
    sparse->insert(Field("last"));
    const Columns payloads{
        constant->convertToFullColumnIfConst(),
        constant,
        ColumnReplicated::create(makeStringColumn({String(128, 'x')}), ColumnUInt8::create(num_rows, UInt8(0))),
        std::move(sparse)};

    for (const auto & payload : payloads)
    {
        SCOPED_TRACE(payload->getName());
        for (const bool populated : {false, true})
        {
            SCOPED_TRACE(populated);
            DistinctSetFilter filter(header, {header.getPositionByName("k")}, SizeLimits{});
            if (populated)
                filter.filter(Chunk({makeColumn({0}), makeStringColumn({"first"})}, 1));

            auto keys = ColumnUInt64::create(num_rows);
            iota(keys->getData().data(), num_rows, UInt64(0));
            Chunk input(Columns{std::move(keys), payload}, num_rows);
            filter.prepareForInsert(input);

            ASSERT_TRUE(typeid_cast<const ColumnString *>(input.getColumns()[1].get()));
            for (size_t row = 0; row < num_rows; ++row)
                EXPECT_EQ((*input.getColumns()[1])[row], (*payload)[row]);
            EXPECT_EQ(filter.getTotalRowCount(), populated ? 1 : 0);
            EXPECT_EQ(filter.filter(std::move(input)).getNumRows(), num_rows - populated);
        }
    }
}

TEST(DistinctSetFilterConstants, PreservesHeaderConstants)
{
    const DataTypes types{
        make_intrusive<DataTypeString>(),
        make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())};
    for (const auto & type : types)
    {
        auto value_column = type->createColumn();
        const Field value = isArray(type) ? Field(Array{Field(String(4096, 'x'))}) : Field(String(4096, 'x'));
        value_column->insert(value);
        const ColumnPtr constant = ColumnConst::create(std::move(value_column), 0);
        const Block header = {
            ColumnWithTypeAndName(constant, type, "payload"),
            ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};

        for (const bool prepare : {false, true})
        {
            for (const ColumnNumbers & keys : {ColumnNumbers{}, ColumnNumbers{header.getPositionByName("k")}})
            {
                SCOPED_TRACE(::testing::Message() << type->getName() << ", prepare=" << prepare << ", keys=" << keys.size());
                DistinctSetFilter filter(header, keys, SizeLimits{});
                const auto & constant_data = assert_cast<const ColumnConst &>(*constant).getDataColumn();
                auto check_constant = [&](const Chunk & chunk)
                {
                    const auto * output = typeid_cast<const ColumnConst *>(chunk.getColumns()[0].get());
                    ASSERT_NE(output, nullptr);
                    EXPECT_EQ(output->size(), chunk.getNumRows());
                    EXPECT_EQ(&output->getDataColumn(), &constant_data);
                    EXPECT_EQ((*output)[0], value);
                };

                const Columns inputs{makeColumn({1, 2, 3}), makeColumn({2, 3, 4}), makeColumn({1, 2, 3})};
                const std::array<size_t, 3> expected_rows{3, 1, 0};
                for (size_t i = 0; i < inputs.size(); ++i)
                {
                    Chunk input({constant->cloneResized(3), inputs[i]}, 3);
                    if (prepare)
                    {
                        filter.prepareForInsert(input);
                        check_constant(input);
                    }
                    auto output = filter.filter(std::move(input));
                    ASSERT_EQ(output.getNumRows(), expected_rows[i]);
                    if (output.hasRows())
                        check_constant(output);
                }
                EXPECT_EQ(filter.getTotalRowCount(), 4);
            }
        }
    }
}

TEST(DistinctSetFilterGrowth, RetainedStringsGrowWithSpareTableCapacity)
{
    const DataTypes types{
        make_intrusive<DataTypeString>(),
        make_intrusive<DataTypeFixedString>(8192),
        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()),
        make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())};
    for (const auto & type : types)
    {
        for (const bool populated : {false, true})
        {
            SCOPED_TRACE(::testing::Message() << type->getName() << ", populated=" << populated);
            const Block header = {
                ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "payload"),
                ColumnWithTypeAndName(type, "key")};
            auto make_input = [&](const std::vector<String> & values)
            {
                auto keys = type->createColumn();
                for (const auto & value : values)
                    keys->insert(isArray(type) ? Field(Array{Field(value)}) : Field(value));
                return Chunk(Columns{ColumnUInt64::create(values.size()), std::move(keys)}, values.size());
            };
            DistinctSetFilter filter(header, {header.getPositionByName("key")}, SizeLimits{});
            if (populated)
                filter.filter(make_input({"seed"}));

            auto input = make_input({String(4096, 'a'), String(8192, 'b'), String(6144, 'c')});
            filter.prepareForInsert(input);
            const size_t before = filter.getTotalByteCount();
            const auto estimate = filter.estimateGrowthMemory(input);
            EXPECT_EQ(filter.estimateGrowthMemory(Chunk(input.cloneEmptyColumns(), 0)), 0);
            EXPECT_EQ(filter.estimateGrowthMemory(input), estimate);
            EXPECT_EQ(filter.getTotalByteCount(), before);
            EXPECT_EQ(filter.getTotalRowCount(), populated ? 1 : 0);
            if (isStringOrFixedString(type))
                EXPECT_GT(estimate, 0);
            else
                EXPECT_EQ(estimate, 0);

            EXPECT_EQ(filter.filter(input.clone()).getNumRows(), 3);
            const size_t after = filter.getTotalByteCount();
            EXPECT_GE(estimate, after - before);
            if (isStringOrFixedString(type))
                EXPECT_GT(after, before);
            else
                EXPECT_EQ(after, before);

            EXPECT_EQ(filter.filter(std::move(input)).getNumRows(), 0);
            EXPECT_EQ(filter.getTotalByteCount(), after);
        }
    }
}

TEST(DistinctSetFilterGrowth, PreparationMaterializesRetainedStringKeys)
{
    const DataTypes types{make_intrusive<DataTypeString>(), make_intrusive<DataTypeFixedString>(8192)};
    constexpr size_t num_rows = 3;
    for (const auto & type : types)
    {
        const Block header = {
            ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "payload"),
            ColumnWithTypeAndName(type, "key")};
        auto mutable_value = type->createColumn();
        mutable_value->insert(String(8192, 'x'));
        const ColumnPtr value = std::move(mutable_value);
        auto sparse = ColumnSparse::create(type->createColumn());
        sparse->insertManyDefaults(num_rows - 1);
        sparse->insert(String(8192, 'x'));
        const Columns inputs{
            ColumnConst::create(value, num_rows),
            ColumnReplicated::create(value, ColumnUInt8::create(num_rows, UInt8(0))),
            std::move(sparse)};
        for (const auto & keys : inputs)
        {
            for (const bool populated : {false, true})
            {
                SCOPED_TRACE(::testing::Message() << type->getName() << ", " << keys->getName()
                    << ", populated=" << populated);
                DistinctSetFilter filter(header, {header.getPositionByName("key")}, SizeLimits{});
                if (populated)
                {
                    auto seed = type->createColumn();
                    seed->insert(String(8192, 's'));
                    filter.filter(Chunk(Columns{ColumnUInt64::create(1), std::move(seed)}, 1));
                }
                Chunk input(Columns{ColumnUInt64::create(num_rows), keys}, num_rows);
                filter.prepareForInsert(input);
                ASSERT_EQ(input.getColumns()[1]->getName(), value->getName());
                /// Rows of a replicated key that refer to the same value have equal keys,
                /// so the preparation keeps only the first of them.
                const size_t prepared_rows = keys->isReplicated() ? 1 : num_rows;
                ASSERT_EQ(input.getNumRows(), prepared_rows);
                ASSERT_EQ(input.getColumns()[0]->size(), prepared_rows);
                for (size_t row = 0; row < prepared_rows; ++row)
                    EXPECT_EQ((*input.getColumns()[1])[row], (*keys)[row]);

                const size_t before = filter.getTotalByteCount();
                const size_t estimate = filter.estimateGrowthMemory(input);
                EXPECT_EQ(filter.getTotalByteCount(), before);
                EXPECT_EQ(filter.getTotalRowCount(), populated ? 1 : 0);
                const size_t expected_rows = keys->isSparse() ? 2 : 1;
                EXPECT_EQ(filter.filter(input.clone()).getNumRows(), expected_rows);
                EXPECT_GE(estimate, filter.getTotalByteCount() - before);
                EXPECT_EQ(filter.filter(std::move(input)).getNumRows(), 0);
            }
        }
    }
}

TEST(DistinctSetFilterSemantics, ExtractionRetainsMemoryUntilTheLastKey)
{
    const Block header{ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};
    DistinctSetFilter filter(header, {}, {});
    filter.filter(Chunk({makeNumberColumn<ColumnUInt64>(std::vector<UInt64>{1, 2, 3})}, 3));
    const auto bytes = filter.getTotalByteCount();
    ASSERT_GT(bytes, 0);
    auto extractor = std::move(filter).extractSeenGroups();
    EXPECT_EQ(extractor->getTotalByteCount(), bytes);
    for (size_t i = 0; i < 3; ++i)
    {
        const auto seen = extractor->next(1, 0);
        ASSERT_EQ(seen.keys.front()->size(), 1);
        EXPECT_EQ(extractor->getTotalByteCount(), i == 2 ? 0 : bytes);
    }
}

TEST(DistinctSetFilterWorkspace, PreparedKeysMatchActualAllocation)
{
    const auto u8 = make_intrusive<DataTypeUInt8>();
    const auto u16 = make_intrusive<DataTypeUInt16>();
    const auto u32 = make_intrusive<DataTypeUInt32>();
    const auto u64 = make_intrusive<DataTypeUInt64>();
    const std::vector<DataTypes> key_types{
        {u8}, {u64}, {u8, u16}, {u8, u32}, {u8, u64}, {u64, u64}, {u64, u64, u64},
        {make_intrusive<DataTypeNullable>(u8), u64},
        {make_intrusive<DataTypeNullable>(u64), u64},
        {make_intrusive<DataTypeFixedString>(3), u64},
        {make_intrusive<DataTypeLowCardinality>(u64), u64},
        {make_intrusive<DataTypeArray>(u64)}};

    for (const auto & types : key_types)
    {
        for (const size_t rows : {0, 1, 256, 1 << 20})
        {
            Columns columns;
            ColumnRawPtrs key_columns;
            for (const auto & type : types)
            {
                auto column = type->createColumn();
                column->insertManyDefaults(rows);
                key_columns.push_back(column.get());
                columns.emplace_back(std::move(column));
            }
            Sizes key_sizes;
            SetVariants set;
            set.init(SetVariants::chooseMethod(key_columns, key_sizes));
            SCOPED_TRACE(::testing::Message() << "method=" << static_cast<int>(set.type) << ", rows=" << rows);

            set.callOnMethod([&]<typename Method>(const Method &)
            {
                typename Method::State state(key_columns, key_sizes, {});
                size_t actual_bytes = 0;
                if constexpr (requires { state.prepared_keys; })
                {
                    /// A state may pack its keys when the first row is asked for.
                    Arena arena;
                    if (rows)
                        state.getKeyHolder(0, arena);
                    /// An empty array uses shared static padding without allocating a batch buffer.
                    if (!state.prepared_keys.empty())
                        actual_bytes = state.prepared_keys.allocated_bytes();
                }
                EXPECT_EQ(set.estimatePreparedKeysMemory(rows, key_sizes), actual_bytes);
            });
        }
    }
}

TEST(DistinctSetFilterInsertion, CheckedPrefixPreservesKeysAndPayloads)
{
    const auto u8 = make_intrusive<DataTypeUInt8>();
    const auto u16 = make_intrusive<DataTypeUInt16>();
    const auto u32 = make_intrusive<DataTypeUInt32>();
    const auto u64 = make_intrusive<DataTypeUInt64>();
    const std::vector<DataTypes> key_types{
        {u8}, {u16}, {u32}, {u64}, {u8, u16}, {u8, u32}, {u8, u64}, {u64, u64, u64},
        {make_intrusive<DataTypeNullable>(u64)}, {make_intrusive<DataTypeNullable>(u64), u64},
        {make_intrusive<DataTypeString>()},
        {make_intrusive<DataTypeFixedString>(64)}, {make_intrusive<DataTypeLowCardinality>(u64)},
        {make_intrusive<DataTypeArray>(u64)}};

    for (const auto & types : key_types)
    {
        for (const size_t allowed_keys : {0, 2, 3})
        {
            Block header;
            Columns columns;
            ColumnNumbers keys;
            for (size_t pos = 0; pos < types.size(); ++pos)
            {
                const auto & type = types[pos];
                keys.push_back(pos);
                header.insert(ColumnWithTypeAndName(type, "k" + std::to_string(pos)));
                auto column = type->createColumn();
                for (const UInt64 value : {1, 1, 2, 2, 3, 3})
                {
                    if (isString(type) || isFixedString(type))
                        column->insert(Field(std::to_string(value)));
                    else if (isArray(type))
                        column->insert(Field(Array{Field(value)}));
                    else if (type->isNullable() && value == 1)
                        column->insertDefault();
                    else
                        column->insert(Field(value));
                }
                columns.emplace_back(std::move(column));
            }
            header.insert(ColumnWithTypeAndName(u64, "payload"));
            auto payload = ColumnUInt64::create(6);
            iota(payload->getData().data(), 6, UInt64{0});
            columns.emplace_back(std::move(payload));
            Chunk input(std::move(columns), 6);
            DistinctSetFilter filter(header, keys, SizeLimits{});
            filter.prepareForInsert(input);
            SCOPED_TRACE(::testing::Message() << input.dumpStructure() << ", allowed_keys=" << allowed_keys);
            size_t checks = 0;
            auto result = filter.filterWithInsertionCheck(input.clone(), [&](size_t)
            {
                const bool res = checks < allowed_keys;
                ++checks;
                return res;
            });
            EXPECT_EQ(result.processed_rows, allowed_keys * 2);
            ASSERT_EQ(result.chunk.getNumRows(), allowed_keys);
            for (size_t row = 0; row < allowed_keys; ++row)
                EXPECT_EQ((*result.chunk.getColumns().back())[row], Field(UInt64(row * 2)));

            /// The rejected suffix must still be eligible for insertion, including dictionary indices
            /// that were not consumed by checked insertion.
            if (result.processed_rows < input.getNumRows())
            {
                Columns suffix;
                for (const auto & column : input.getColumns())
                    suffix.push_back(column->cut(result.processed_rows, 6 - result.processed_rows));
                auto tail = filter.filter(Chunk(std::move(suffix), 6 - result.processed_rows));
                ASSERT_EQ(tail.getNumRows(), 3 - allowed_keys);
                for (size_t row = 0; row < tail.getNumRows(); ++row)
                    EXPECT_EQ((*tail.getColumns().back())[row], Field(UInt64((row + allowed_keys) * 2)));
            }

            auto duplicates = filter.filterWithInsertionCheck(input.clone(), [&](size_t)
            {
                ADD_FAILURE() << "Existing keys must not request insertion memory";
                return false;
            });
            EXPECT_EQ(duplicates.processed_rows, 6);
            EXPECT_EQ(duplicates.chunk.getNumRows(), 0);
        }
    }
}

TEST(DistinctSetFilterInsertion, CheckedStringGrowthUsesCurrentRow)
{
    const auto type = make_intrusive<DataTypeString>();
    Block header{ColumnWithTypeAndName(type, "k")};
    auto column = ColumnString::create();
    column->insert(Field(String(4 << 20, 'x')));
    column->insert(Field("y"));
    Chunk input(Columns{std::move(column)}, 2);
    DistinctSetFilter filter(header, ColumnNumbers{}, SizeLimits{});
    filter.prepareForInsert(input);
    std::vector<size_t> estimates;
    auto result = filter.filterWithInsertionCheck(std::move(input), [&](size_t growth)
    {
        estimates.push_back(growth);
        return true;
    });
    ASSERT_EQ(estimates.size(), 2);
    EXPECT_GE(estimates[0], 4 << 20);
    EXPECT_LT(estimates[1], 1 << 20);
    EXPECT_EQ(result.processed_rows, 2);
    EXPECT_EQ(result.chunk.getNumRows(), 2);
}

TEST(DistinctSetFilterInsertion, CheckedPrefixRespectsSizeLimits)
{
    const Block header{ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "k")};
    for (const auto mode : {OverflowMode::THROW, OverflowMode::BREAK})
    {
        DistinctSetFilter filter(header, {}, SizeLimits(/*max_rows=*/ 2, /*max_bytes=*/ 0, mode));
        Chunk input({makeColumn({1, 2, 3, 4})}, 4);
        filter.prepareForInsert(input);
        size_t checks = 0;
        const auto can_insert = [&](size_t)
        {
            const bool res = checks < 3;
            ++checks;
            return res;
        };
        if (mode == OverflowMode::THROW)
            EXPECT_THROW(filter.filterWithInsertionCheck(std::move(input), can_insert), Exception);
        else
        {
            auto result = filter.filterWithInsertionCheck(std::move(input), can_insert);
            EXPECT_EQ(result.processed_rows, 3);
            EXPECT_EQ(result.chunk.getNumRows(), 3);
            EXPECT_TRUE(filter.isLimitReached());
        }
    }
}
