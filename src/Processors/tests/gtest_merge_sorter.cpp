#include <gtest/gtest.h>

#include "config.h"

#include <algorithm>
#include <bit>
#include <functional>
#include <limits>
#include <numeric>
#include <thread>
#include <tuple>
#include <vector>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Common/FieldVisitorToString.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/scope_guard_safe.h>
#include <Core/Block.h>
#include <Core/SortCursor.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Transforms/SortingTransform.h>

using namespace DB;

namespace
{

SharedHeader makeHeader(const DataTypePtr & key_type)
{
    return std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(key_type, "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "payload")});
}

Chunk makeChunk(const Block & header, const Array & keys, UInt64 first_payload)
{
    auto columns = header.cloneEmptyColumns();
    for (const auto & key : keys)
    {
        columns[0]->insert(key);
        columns[1]->insert(first_payload);
        ++first_payload;
    }
    return Chunk(std::move(columns), keys.size());
}

std::vector<UInt64> readPayloads(MergeSorter & sorter, size_t block_size)
{
    std::vector<UInt64> result;
    while (auto chunk = sorter.read())
    {
        EXPECT_LE(chunk.getNumRows(), block_size);
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
            result.push_back(chunk.getColumns().back()->getUInt(row));
    }
    EXPECT_FALSE(sorter.read());
    return result;
}

SortDescription ascending()
{
    SortDescription description;
    description.emplace_back("key", 1, 1);
    return description;
}

template <typename Queue>
struct QueueCursor;

template <typename Cursor, SortingQueueStrategy strategy, SortingQueueContainer container>
struct QueueCursor<SortingQueueImpl<Cursor, strategy, container>>
{
    using Type = Cursor;
};

template <typename Cursor>
constexpr bool is_cached_key_cursor = false;

template <typename ColumnType>
constexpr bool is_cached_key_cursor<SpecializedSingleColumnCachedKeySortCursor<ColumnType>> = true;

/// Both the default and the batch queue for one `key` column of this type compare cached keys.
bool queuesCompareCachedKeys(const DataTypePtr & type)
{
    const Block header{{type->createColumn(), type, "key"}};
    SortQueueVariants variants(header, bindSortDescription(ascending(), header));
    auto is_cached = [](auto & queue) { return is_cached_key_cursor<typename QueueCursor<std::decay_t<decltype(queue)>>::Type>; };
    bool default_queue = variants.callOnVariant(is_cached);
    bool batch_queue = variants.callOnBatchVariant(is_cached);
    EXPECT_EQ(default_queue, batch_queue) << type->getName();
    return default_queue && batch_queue;
}

}

TEST(MergeSorter, LimitedGroupRowsKeepFirstPayloadAcrossBatches)
{
    const auto numbers = DB::make_intrusive<DataTypeUInt64>();
    const std::vector<std::pair<DataTypePtr, Array>> cases{
        {numbers, {0u, 1u, 2u, 3u, 4u}},
        {DB::make_intrusive<DataTypeNullable>(numbers), {0u, 1u, 2u, 3u, Null{}}},
        {DB::make_intrusive<DataTypeString>(), {"a", "b", "c", "d", "e"}},
        {DB::make_intrusive<DataTypeArray>(numbers), {Array{0u}, Array{1u}, Array{2u}, Array{3u}, Array{4u}}}};

    for (const auto & [type, keys] : cases)
    {
        const auto header = makeHeader(type);
        for (const size_t block_size : {1, 2, 4, 64})
        {
            for (const UInt64 limit : {0, 1, 3, 5, 8})
            {
                SCOPED_TRACE(type->getName() + ", block_size=" + std::to_string(block_size) + ", limit=" + std::to_string(limit));
                Chunks chunks;
                chunks.push_back(makeChunk(*header, {keys[0], keys[2], keys[4]}, 100));
                chunks.push_back(makeChunk(*header, {}, 0));
                chunks.push_back(makeChunk(*header, keys, 200));
                chunks.push_back(makeChunk(*header, {keys[2], keys[4]}, 300));
                MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), block_size, limit, MergeSorter::Mode::LimitGroupRows);
                std::vector<UInt64> expected{100, 201, 101, 203, 102};
                if (limit && limit < expected.size())
                    expected.resize(limit);
                EXPECT_EQ(readPayloads(sorter, block_size), expected);
            }
        }
    }
}

TEST(MergeSorter, DuplicateBatchPrefixKeepsRemainingRange)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    for (const size_t block_size : {2, 3, 64})
    {
        Chunks chunks;
        chunks.push_back(makeChunk(*header, {1u, 5u}, 100));
        chunks.push_back(makeChunk(*header, {1u, 2u, 3u, 4u, 5u, 6u, 7u}, 200));
        MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), block_size, 0, MergeSorter::Mode::LimitGroupRows);
        EXPECT_EQ(readPayloads(sorter, block_size), (std::vector<UInt64>{100, 201, 202, 203, 101, 205, 206}));
    }
}

TEST(MergeSorter, DuplicateOnlyReadsPreserveProgress)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    Chunks chunks;
    for (size_t index = 0; index < 9; ++index)
        chunks.push_back(makeChunk(*header, {1u}, index));
    chunks.push_back(makeChunk(*header, {2u}, 9));
    MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), 2, 0, MergeSorter::Mode::LimitGroupRows);

    auto first = sorter.read();
    ASSERT_EQ(first.getNumRows(), 1);
    EXPECT_EQ(first.getColumns()[1]->getUInt(0), 0);
    for (size_t index = 0; index < 3; ++index)
    {
        auto progress = sorter.read();
        EXPECT_TRUE(progress);
        EXPECT_EQ(progress.getNumRows(), 0);
        EXPECT_EQ(progress.getNumColumns(), 2);
    }
    auto last = sorter.read();
    ASSERT_EQ(last.getNumRows(), 1);
    EXPECT_EQ(last.getColumns()[1]->getUInt(0), 9);
    EXPECT_FALSE(sorter.read());
}

TEST(MergeSorter, ExhaustedDuplicateTailFinishes)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {1u}, 100));
    chunks.push_back(makeChunk(*header, {1u}, 200));
    MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), 1, 0, MergeSorter::Mode::LimitGroupRows);
    EXPECT_EQ(readPayloads(sorter, 1), (std::vector<UInt64>{100}));
}

TEST(MergeSorter, CompositeKeysAndDescendingOrder)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    SortDescription description;
    description.emplace_back("key", 1, 1);
    description.emplace_back("payload", -1, -1);
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {1u, 2u}, 100));
    chunks.push_back(makeChunk(*header, {1u, 2u}, 200));
    chunks.push_back(makeChunk(*header, {1u, 2u}, 100));
    MergeSorter sorter(header, std::move(chunks), bindSortDescription(description, *header), 2, 0, MergeSorter::Mode::LimitGroupRows);
    EXPECT_EQ(readPayloads(sorter, 2), (std::vector<UInt64>{200, 100, 201, 101}));
}

#if USE_ICU
TEST(MergeSorter, CollationKeepsFirstRepresentation)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeString>());
    SortDescription description;
    description.emplace_back("key", 1, 1, std::make_shared<Collator>("en-u-ks-level2"));
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {"a", "C"}, 100));
    chunks.push_back(makeChunk(*header, {"A", "b", "c"}, 200));
    MergeSorter sorter(header, std::move(chunks), bindSortDescription(description, *header), 2, 0, MergeSorter::Mode::LimitGroupRows);
    std::vector<String> keys;
    std::vector<UInt64> payloads;
    while (auto chunk = sorter.read())
    {
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
        {
            keys.emplace_back(chunk.getColumns()[0]->getDataAt(row));
            payloads.push_back(chunk.getColumns()[1]->getUInt(row));
        }
    }
    EXPECT_EQ(keys, (std::vector<String>{"a", "b", "C"}));
    EXPECT_EQ(payloads, (std::vector<UInt64>{100, 201, 101}));
}
#endif

TEST(MergeSorter, SortEqualFloatingPointKeysKeepFirstBits)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeFloat64>());
    const auto nan = std::numeric_limits<Float64>::quiet_NaN();
    const auto other_nan = std::bit_cast<Float64>(std::bit_cast<UInt64>(nan) ^ 1);
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {-0., nan}, 100));
    chunks.push_back(makeChunk(*header, {0., other_nan}, 200));
    MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), 1, 0, MergeSorter::Mode::LimitGroupRows);
    std::vector<UInt64> bits;
    while (auto chunk = sorter.read())
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
            bits.push_back(std::bit_cast<UInt64>(chunk.getColumns()[0]->getFloat64(row)));
    EXPECT_EQ(bits, (std::vector<UInt64>{std::bit_cast<UInt64>(-0.), std::bit_cast<UInt64>(nan)}));
}

TEST(MergeSorter, EmptyAndSingleChunkRespectBounds)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::LimitGroupRows})
    {
        MergeSorter empty(header, {}, bindSortDescription(ascending(), *header), 2, 0, mode);
        EXPECT_FALSE(empty.read());
        for (const size_t block_size : {1, 2, 64})
        {
            for (const UInt64 limit : {0, 1, 3, 5})
            {
                SCOPED_TRACE(::testing::Message() << "mode=" << static_cast<int>(mode) << ", block_size=" << block_size << ", limit=" << limit);
                Chunks chunks;
                chunks.push_back(makeChunk(*header, {}, 0));
                chunks.push_back(makeChunk(*header, {1u, 2u, 3u}, 100));
                MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), block_size, limit, mode);
                std::vector<UInt64> expected{100, 101, 102};
                if (limit && limit < expected.size())
                    expected.resize(limit);
                EXPECT_EQ(readPayloads(sorter, block_size), expected);
            }
        }
    }
}

TEST(MergeSorter, PreserveRowsKeepsDuplicates)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    for (const UInt64 limit : {0, 1, 3, 5, 8})
    {
        Chunks chunks;
        chunks.push_back(makeChunk(*header, {1u, 1u, 2u}, 100));
        chunks.push_back(makeChunk(*header, {1u, 2u}, 200));
        MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), 2, limit);
        std::vector<UInt64> expected{100, 101, 200, 102, 201};
        if (limit && limit < expected.size())
            expected.resize(limit);
        EXPECT_EQ(readPayloads(sorter, 2), expected);
    }
}

TEST(MergeSorter, ConstantSparseAndReplicatedColumns)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::LimitGroupRows})
    {
        Chunks chunks;
        chunks.emplace_back(Columns{
            ColumnConst::create(ColumnUInt64::create(1, 1), 1),
            ColumnConst::create(ColumnUInt64::create(1, 100), 1)}, 1);
        auto sparse = ColumnSparse::create(ColumnUInt64::create());
        sparse->insert(2u);
        sparse->insert(3u);
        auto payloads = ColumnUInt64::create();
        payloads->insertValue(200);
        payloads->insertValue(201);
        chunks.emplace_back(Columns{std::move(sparse), ColumnReplicated::create(ColumnPtr(std::move(payloads)))}, 2);
        auto replicated = makeChunk(*header, {1u, 4u}, 300);
        auto columns = replicated.detachColumns();
        columns[0] = ColumnReplicated::create(columns[0]);
        chunks.emplace_back(std::move(columns), 2);
        MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), 2, 0, mode);
        const std::vector<UInt64> expected = mode == MergeSorter::Mode::PreserveRows
            ? std::vector<UInt64>{100, 300, 200, 201, 301} : std::vector<UInt64>{100, 200, 201, 301};
        EXPECT_EQ(readPayloads(sorter, 2), expected);
    }
}

TEST(MergeSorter, PreferredBytesRespectTheRowLimit)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    for (const size_t row_limit : {1, 64, 1024})
    for (const size_t byte_target : {0, 1, 4096})
    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::LimitGroupRows})
    {
        SCOPED_TRACE(::testing::Message() << "row_limit=" << row_limit << ", byte_target=" << byte_target);
        Array keys;
        for (UInt64 key = 0; key < 1024; ++key)
            keys.emplace_back(key);
        Chunks chunks;
        chunks.push_back(makeChunk(*header, keys, 0));
        MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), row_limit, 0, mode, byte_target);
        EXPECT_LE(sorter.getMaxMergedBlockSize(), row_limit);
        if (byte_target && row_limit > 128)
            EXPECT_LT(sorter.getMaxMergedBlockSize(), row_limit);
        const auto payloads = readPayloads(sorter, sorter.getMaxMergedBlockSize());
        ASSERT_EQ(payloads.size(), keys.size());
        for (size_t row = 0; row < payloads.size(); ++row)
            EXPECT_EQ(payloads[row], row);
    }

    MergeSorter empty(header, {}, bindSortDescription(ascending(), *header), 1024, 0, MergeSorter::Mode::PreserveRows, 4096);
    EXPECT_FALSE(empty.read());
}

TEST(MergeSorter, FixedSizeColumnsGrowTogether)
{
    /// Values of 1, 3, 16 and 32 bytes reach different row capacities, and a String column takes the generic path.
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt8>(), "u8"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeFixedString>(3), "fs"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUUID>(), "uuid"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt256>(), "u256"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeString>(), "str"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "payload")});
    const auto fixed_string = [](UInt64 payload) { return std::to_string(1000000 + payload).substr(4); };

    /// The first chunk is empty, so cursor positions differ from chunk numbers, and the second one has 2 rows,
    /// so the output outgrows its initial reservation.
    std::vector<std::vector<UInt64>> chunk_keys{{}, {5, 50}, {}, {}};
    for (UInt64 key = 0; key < 100; ++key)
        chunk_keys[2].push_back(key);
    for (UInt64 key = 1; key < 200; key += 2)
        chunk_keys[3].push_back(key);

    struct Row { UInt64 key; UInt64 payload; };
    std::vector<Row> sorted_rows;
    for (size_t c = 0; c < chunk_keys.size(); ++c)
        for (size_t r = 0; r < chunk_keys[c].size(); ++r)
            sorted_rows.push_back({chunk_keys[c][r], c * 1000 + r});
    std::ranges::stable_sort(sorted_rows, {}, &Row::key);

    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::LimitGroupRows})
    for (const size_t block_size : {1, 3, 7, 64, 1000})
    for (const UInt64 limit : {0, 10})
    {
        SCOPED_TRACE(::testing::Message() << "mode=" << static_cast<int>(mode) << ", block_size=" << block_size << ", limit=" << limit);
        std::vector<Row> expected;
        for (const auto & row : sorted_rows)
            if (mode == MergeSorter::Mode::PreserveRows || expected.empty() || expected.back().key != row.key)
                expected.push_back(row);
        if (limit && limit < expected.size())
            expected.resize(limit);

        Chunks chunks;
        for (size_t c = 0; c < chunk_keys.size(); ++c)
        {
            auto columns = header->cloneEmptyColumns();
            for (size_t r = 0; r < chunk_keys[c].size(); ++r)
            {
                const UInt64 payload = c * 1000 + r;
                const String fs = fixed_string(payload);
                const String str = std::to_string(payload);
                columns[0]->insert(chunk_keys[c][r]);
                assert_cast<ColumnUInt8 &>(*columns[1]).getData().push_back(static_cast<UInt8>(payload % 251));
                columns[2]->insertData(fs.data(), fs.size());
                assert_cast<ColumnUUID &>(*columns[3]).getData().push_back(UUID(UInt128(payload * 7)));
                assert_cast<ColumnUInt256 &>(*columns[4]).getData().push_back(UInt256(payload) << 200);
                columns[5]->insertData(str.data(), str.size());
                columns[6]->insert(payload);
            }
            chunks.emplace_back(std::move(columns), chunk_keys[c].size());
        }

        MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), block_size, limit, mode);
        size_t index = 0;
        while (auto chunk = sorter.read())
        {
            ASSERT_LE(chunk.getNumRows(), block_size);
            const auto & columns = chunk.getColumns();
            for (size_t row = 0; row < chunk.getNumRows(); ++row, ++index)
            {
                ASSERT_LT(index, expected.size());
                const UInt64 payload = columns[6]->getUInt(row);
                ASSERT_EQ(payload, expected[index].payload);
                EXPECT_EQ(columns[0]->getUInt(row), expected[index].key);
                EXPECT_EQ(columns[1]->getUInt(row), payload % 251);
                EXPECT_EQ(columns[2]->getDataAt(row), fixed_string(payload));
                EXPECT_EQ(assert_cast<const ColumnUUID &>(*columns[3]).getData()[row], UUID(UInt128(payload * 7)));
                EXPECT_EQ(assert_cast<const ColumnUInt256 &>(*columns[4]).getData()[row], UInt256(payload) << 200);
                EXPECT_EQ(columns[5]->getDataAt(row), std::to_string(payload));
            }
        }
        EXPECT_EQ(index, expected.size());
    }
}

TEST(MergeSorter, OneIntegerDateTimeOrDecimalKeyComparesCachedKeys)
{
    const DataTypes cached = {
        DB::make_intrusive<DataTypeUInt8>(), DB::make_intrusive<DataTypeUInt16>(), DB::make_intrusive<DataTypeUInt32>(),
        DB::make_intrusive<DataTypeUInt64>(), DB::make_intrusive<DataTypeInt8>(), DB::make_intrusive<DataTypeInt16>(),
        DB::make_intrusive<DataTypeInt32>(), DB::make_intrusive<DataTypeInt64>(), DB::make_intrusive<DataTypeDate>(),
        DB::make_intrusive<DataTypeDate32>(), DB::make_intrusive<DataTypeDateTime>(), DB::make_intrusive<DataTypeDateTime64>(3),
        DB::make_intrusive<DataTypeTime64>(3), DB::make_intrusive<DataTypeDecimal32>(9, 2),
        DB::make_intrusive<DataTypeDecimal64>(18, 4),
        DB::make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{{"neg", -2}, {"pos", 3}}), DB::make_intrusive<DataTypeIPv4>()};
    for (const auto & type : cached)
        EXPECT_TRUE(queuesCompareCachedKeys(type)) << type->getName();

    const DataTypes not_cached = {
        DB::make_intrusive<DataTypeFloat64>(), DB::make_intrusive<DataTypeInt128>(), DB::make_intrusive<DataTypeUUID>(),
        DB::make_intrusive<DataTypeString>(), DB::make_intrusive<DataTypeDecimal128>(38, 4),
        makeNullable(DB::make_intrusive<DataTypeInt64>()),
        DB::make_intrusive<DataTypeLowCardinality>(DB::make_intrusive<DataTypeUInt64>())};
    for (const auto & type : not_cached)
        EXPECT_FALSE(queuesCompareCachedKeys(type)) << type->getName();
}

TEST(MergeSorter, ByteSizeOfMergedRowsDoesNotCountReplicatedColumnWithArray)
{
    /// A chunk may hold `Replicated` a column of the header: with an `Array` in it, it is not counted; any other is.
    const auto low_cardinality_string = []
    { return DB::make_intrusive<DataTypeLowCardinality>(DB::make_intrusive<DataTypeString>()); };
    const auto array_of_empty_tuples = []
    { return DB::make_intrusive<DataTypeArray>(DB::make_intrusive<DataTypeTuple>(DataTypes{})); };
    const auto array_of_strings = []
    { return DB::make_intrusive<DataTypeArray>(DB::make_intrusive<DataTypeString>()); };
    const auto string_map = []
    { return DB::make_intrusive<DataTypeMap>(
        DB::make_intrusive<DataTypeString>(), DB::make_intrusive<DataTypeString>()); };
    const auto tuple_of = [](const DataTypes & elements) { return DB::make_intrusive<DataTypeTuple>(elements); };
    const Tuple with_array{Array{Tuple{}, Tuple{}}, Field("a")};
    const auto value_of = [](const Field & value) { return [value](IColumn & column) { column.insert(value); }; };

    /// The type, a row of it, and whether its `Replicated` copy is counted.
    /// A `LowCardinality` field makes a `Tuple` be counted by `byteSizeAt`, not by offsets.
    const std::vector<std::tuple<DataTypePtr, std::function<void(IColumn &)>, bool>> cases{
        {array_of_empty_tuples(), value_of(Array{Tuple{}}), false},
        {tuple_of({DB::make_intrusive<DataTypeString>(), low_cardinality_string()}),
            value_of(Tuple{Field("s"), Field("a")}), true},
        {tuple_of({array_of_empty_tuples(), low_cardinality_string()}), value_of(with_array), false},
        {tuple_of({array_of_strings(), low_cardinality_string()}),
            value_of(Tuple{Array{Field("x")}, Field("a")}), false},
        {tuple_of({string_map(), low_cardinality_string()}),
            value_of(Tuple{Map{Tuple{Field("k"), Field("v")}}, Field("a")}), false},
        {DB::make_intrusive<DataTypeNullable>(tuple_of({array_of_empty_tuples(), low_cardinality_string()})),
            value_of(with_array), false},
        {tuple_of({tuple_of({array_of_empty_tuples()}), low_cardinality_string()}),
            value_of(Tuple{Tuple{Array{Tuple{}}}, Field("a")}), false}};

    const size_t not_counted = std::numeric_limits<size_t>::max();
    for (const auto & [type, append, counted] : cases)
    {
        SCOPED_TRACE(type->getName());
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
            ColumnWithTypeAndName(type, "value")});
        const size_t rows = 4;
        auto plain = type->createColumn();
        for (size_t row = 0; row < rows; ++row)
            append(*plain);
        const ColumnPtr key = ColumnUInt64::create(rows, 1);

        size_t expected = 0;
        for (size_t row = 0; row < rows; ++row)
            expected += key->byteSizeAt(row) + plain->byteSizeAt(row);

        Chunks chunks;
        chunks.emplace_back(Columns{key, std::move(plain)}, rows);
        EXPECT_EQ(MergeSorter::byteSizeOfMergedRows(*header, chunks, bindSortDescription(ascending(), *header), rows, not_counted), expected);

        /// The same column `Replicated`: one row nested, every index zero.
        auto nested = type->createColumn();
        append(*nested);
        auto indexes = ColumnUInt8::create();
        for (size_t row = 0; row < rows; ++row)
            indexes->insert(0);
        chunks.clear();
        chunks.emplace_back(Columns{key, ColumnReplicated::create(std::move(nested), std::move(indexes))}, rows);
        EXPECT_EQ(
            MergeSorter::byteSizeOfMergedRows(*header, chunks, bindSortDescription(ascending(), *header), rows, not_counted),
            counted ? expected : not_counted);
    }
}

namespace
{

using PayloadRow = std::pair<UInt64, std::string>;

/// A `FixedString` pads its value with zeros to the length: the value as it was inserted.
std::string_view unpadded(std::string_view data)
{
    while (!data.empty() && data.back() == '\0')
        data.remove_suffix(1);
    return data;
}

/// How the payload column is held: as it is, in a `Tuple` with a byte, or `Replicated`.
enum class Held
{
    Plain,
    Tuple,
    Replicated,
};

DataTypePtr payloadType(Held held)
{
    const auto fixed_string = [] { return DataTypePtr(DB::make_intrusive<DataTypeFixedString>(4)); };
    if (held == Held::Tuple)
        return DB::make_intrusive<DataTypeTuple>(DataTypes{fixed_string(), DB::make_intrusive<DataTypeUInt8>()});
    return fixed_string();
}

std::string_view payloadAt(const IColumn & column, size_t row)
{
    const IColumn * payload = &column;
    if (const auto * tuple = checkAndGetColumn<ColumnTuple>(&column))
        payload = tuple->getColumns()[0].get();
    return unpadded(payload->getDataAt(row));
}

/// A chunk sorted by `key`, with a `FixedString(4)` payload held the given way: sparse, or full.
Chunk makePayloadChunk(const std::vector<std::pair<UInt64, std::string>> & rows, Held held, bool sparse)
{
    auto key = ColumnUInt64::create();
    auto tag = ColumnUInt8::create();
    MutableColumnPtr values;
    if (sparse)
        values = ColumnSparse::create(ColumnFixedString::create(4));
    else
        values = ColumnFixedString::create(4);
    for (const auto & [k, value] : rows)
    {
        key->insertValue(k);
        /// The byte of a `Tuple` grows with the key, to be told apart in the result.
        tag->insertValue(k % 251);
        if (value.empty())
            values->insertDefault();
        else
            values->insert(value);
    }
    ColumnPtr payload;
    if (held == Held::Tuple)
        payload = ColumnTuple::create(Columns{std::move(values), std::move(tag)});
    else if (held == Held::Replicated)
        payload = ColumnReplicated::create(std::move(values));
    else
        payload = std::move(values);
    return Chunk(Columns{std::move(key), std::move(payload)}, rows.size());
}

/// A chunk of `rows` rows sorted by `key`, with a `FixedString(1024)` payload held the given way: a value in every
/// thousandth row, the rest default; the column sparse, or full.
Chunk makeWideChunk(size_t first_key, size_t rows, Held held, bool sparse = true)
{
    auto key = ColumnUInt64::create();
    auto tag = ColumnUInt8::create();
    MutableColumnPtr payload = ColumnFixedString::create(1024);
    if (sparse)
        payload = ColumnSparse::create(std::move(payload));
    for (size_t row = 0; row < rows; ++row)
    {
        key->insertValue(first_key + row);
        tag->insertValue(0);
        if (row % 1000 == 0)
            payload->insert(std::string(1024, 'x'));
        else
            payload->insertDefault();
    }
    ColumnPtr column = std::move(payload);
    if (held == Held::Tuple)
        column = ColumnTuple::create(Columns{std::move(column), std::move(tag)});
    else if (held == Held::Replicated)
        column = ColumnReplicated::create(column);
    return Chunk(Columns{std::move(key), std::move(column)}, rows);
}

/// The peak bytes of what `body` allocates in a thread of its own, charged to a tracker of that thread only.
size_t peakBytesOf(const std::function<void()> & body)
{
    size_t peak = 0;
    std::thread measured([&]
    {
        ThreadStatus thread_status;
        auto & thread_tracker = CurrentThread::get().memory_tracker;
        /// An own tracker between the thread and the total one.
        MemoryTracker scope_tracker(
            &total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor=*/false);
        MemoryTracker * prev_parent = thread_tracker.getParent();
        Int64 prev_untracked_limit = CurrentThread::get().untracked_memory_limit;
        CurrentThread::flushUntrackedMemory();
        SCOPE_EXIT_SAFE({
            CurrentThread::flushUntrackedMemory();
            CurrentThread::get().untracked_memory_limit = prev_untracked_limit;
            thread_tracker.setParent(prev_parent);
        });
        /// Without this the allocations are batched below the 4 MiB default and never reach the tracker.
        CurrentThread::get().untracked_memory_limit = 1;
        thread_tracker.setParent(&scope_tracker);
        body();
        CurrentThread::flushUntrackedMemory();
        peak = scope_tracker.getPeak();
    });
    measured.join();
    return peak;
}

}

TEST(MergeSorter, SparsePayloadIsMaterializedForTheRowsCopied)
{
    /// Sorted by `key`; the chunk order decides between equal keys.
    const std::vector<std::vector<std::pair<UInt64, std::string>>> input{
        {{1, "a"}, {3, ""}, {5, "b"}, {9, ""}},
        {{2, ""}, {3, "c"}, {4, ""}, {8, "d"}},
        {{0, "e"}, {6, ""}, {7, "f"}},
        {{7, "g"}, {10, "h"}}};
    const std::vector<std::pair<UInt64, std::string>> merged{
        {0, "e"}, {1, "a"}, {2, ""}, {3, ""}, {3, "c"}, {4, ""}, {5, "b"}, {6, ""}, {7, "f"}, {7, "g"}, {8, "d"}, {9, ""}, {10, "h"}};
    const auto first = [&](size_t rows)
    { return rows < merged.size() ? std::vector<std::pair<UInt64, std::string>>(merged.begin(), merged.begin() + rows) : merged; };
    /// The second row of each of the keys 3 and 7 is left out by a group limit of one.
    const std::vector<std::pair<UInt64, std::string>> one_row_of_a_key{
        {0, "e"}, {1, "a"}, {2, ""}, {3, ""}, {4, ""}, {5, "b"}, {6, ""}, {7, "f"}, {8, "d"}, {9, ""}, {10, "h"}};

    struct Case
    {
        MergeSorter::Mode mode;
        size_t group_limit;
        UInt64 limit;
        std::vector<std::pair<UInt64, std::string>> expected;
    };
    const std::vector<Case> cases{
        {MergeSorter::Mode::PreserveRows, 1, 0, merged},
        {MergeSorter::Mode::PreserveRows, 1, 1, first(1)},
        {MergeSorter::Mode::PreserveRows, 1, 4, first(4)},
        {MergeSorter::Mode::PreserveRows, 1, 100, merged},
        /// After four rows the last key is 3: its second row follows.
        {MergeSorter::Mode::WithTies, 1, 4, first(5)},
        {MergeSorter::Mode::WithTies, 1, 9, first(10)},
        {MergeSorter::Mode::LimitGroupRows, 1, 0, one_row_of_a_key},
        {MergeSorter::Mode::LimitGroupRows, 2, 0, merged},
        {MergeSorter::Mode::LimitGroupRows, 2, 5, first(5)},
    };
    const auto name = [](Held held)
    { return held == Held::Plain ? "plain" : held == Held::Tuple ? "tuple" : "replicated"; };

    for (const Held held : {Held::Plain, Held::Tuple, Held::Replicated})
    {
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
            ColumnWithTypeAndName(payloadType(held), "payload")});
        for (const bool sparse_first : {true, false})
        for (const size_t block_size : {1, 3, 100})
        for (const auto & [mode, group_limit, limit, expected] : cases)
        {
            SCOPED_TRACE(::testing::Message()
                << name(held) << ", sparse_first=" << sparse_first << ", block_size=" << block_size << ", mode="
                << static_cast<int>(mode) << ", group_limit=" << group_limit << ", limit=" << limit);
            Chunks chunks;
            for (size_t i = 0; i < input.size(); ++i)
                chunks.push_back(makePayloadChunk(input[i], held, (i % 2 == 0) == sparse_first));

            MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), block_size, limit, mode, 0, group_limit);
            std::vector<std::pair<UInt64, std::string>> rows;
            while (auto chunk = sorter.read())
            {
                EXPECT_LE(chunk.getNumRows(), block_size);
                for (const auto & column : chunk.getColumns())
                    EXPECT_FALSE(recursiveHasSparse(column));
                for (size_t row = 0; row < chunk.getNumRows(); ++row)
                {
                    rows.emplace_back(chunk.getColumns()[0]->getUInt(row), payloadAt(*chunk.getColumns()[1], row));
                    if (held == Held::Tuple)
                        EXPECT_EQ(assert_cast<const ColumnTuple &>(*chunk.getColumns()[1]).getColumns()[1]->getUInt(row), rows.back().first % 251);
                }
            }
            EXPECT_FALSE(sorter.read());
            EXPECT_EQ(rows, expected);
        }

        /// One chunk within the limit is returned as it is, its columns full; past it, cut by the merge.
        Chunks single_chunks;
        single_chunks.push_back(makePayloadChunk(input[2], held, true));
        MergeSorter single(header, std::move(single_chunks), bindSortDescription(ascending(), *header), 100, 3);
        const auto chunk = single.read();
        ASSERT_EQ(chunk.getNumRows(), 3);
        for (const auto & column : chunk.getColumns())
            EXPECT_FALSE(recursiveHasSparse(column));
        EXPECT_EQ(payloadAt(*chunk.getColumns()[1], 2), "f");
        EXPECT_FALSE(single.read());

        Chunks longer_chunks;
        longer_chunks.push_back(makePayloadChunk(input[0], held, true));
        MergeSorter longer(header, std::move(longer_chunks), bindSortDescription(ascending(), *header), 100, 2);
        const auto cut_chunk = longer.read();
        ASSERT_EQ(cut_chunk.getNumRows(), 2);
        EXPECT_EQ(payloadAt(*cut_chunk.getColumns()[1], 1), "");
        EXPECT_EQ(cut_chunk.getColumns()[0]->getUInt(1), 3);
        EXPECT_FALSE(longer.read());

        /// A sparse row is counted as the merge materializes it: at least its bytes, at most 8 bytes more.
        const size_t tag_bytes = held == Held::Tuple ? 4 : 0;
        for (const bool sparse_first : {true, false})
        {
            Chunks chunks;
            for (size_t i = 0; i < input.size(); ++i)
                chunks.push_back(makePayloadChunk(input[i], held, (i % 2 == 0) == sparse_first));
            const size_t bytes = MergeSorter::byteSizeOfMergedRows(*header, chunks, bindSortDescription(ascending(), *header), 4, 1 << 20);
            EXPECT_GE(bytes, 4 * (8 + 4) + tag_bytes);
            EXPECT_LE(bytes, 4 * (8 + 4) + tag_bytes + 4 * 8);
        }
    }
}

TEST(MergeSorter, ByteSizeOfMergedRowsDoesNotMaterializeSparsePayload)
{
    /// Materialized, the payload of the chunks would take 256 MiB; the lookup counts its rows by `IColumn::byteSizeAt`.
    constexpr size_t chunks_number = 32;
    constexpr size_t rows_in_chunk = 8192;
    const auto fixed_string = [] { return DataTypePtr(DB::make_intrusive<DataTypeFixedString>(1024)); };

    for (const Held held : {Held::Plain, Held::Tuple})
    {
        SCOPED_TRACE(held == Held::Plain ? "plain" : "tuple");
        const DataTypePtr type = held == Held::Tuple
            ? DB::make_intrusive<DataTypeTuple>(DataTypes{fixed_string(), DB::make_intrusive<DataTypeUInt8>()})
            : fixed_string();
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
            ColumnWithTypeAndName(type, "payload")});

        const size_t peak = peakBytesOf([&]
        {
            Chunks chunks;
            for (size_t number = 0; number < chunks_number; ++number)
                chunks.push_back(makeWideChunk(number * rows_in_chunk, rows_in_chunk, held));
            /// The first 1000 rows: key, payload, the byte of a `Tuple`, and 8 for the offset of the one value.
            const size_t tag_bytes = held == Held::Tuple ? 1000 : 0;
            const size_t bytes = MergeSorter::byteSizeOfMergedRows(*header, chunks, bindSortDescription(ascending(), *header), 1000, 1 << 30);
            EXPECT_EQ(bytes, 1000 * (8 + 1024) + tag_bytes + 8);
        });
        EXPECT_LT(peak, 16 << 20);
    }
}

TEST(MergeSorter, ByteSizeOfMergedRowsLeavesMaterializedKeysToTheFullThreshold)
{
    /// A merge materializes its sort keys for every buffered row. With a sparse or a `Replicated` key the lookup is
    /// not made: nothing is materialized, and the answer is "not countable".
    constexpr size_t chunks_number = 32;
    constexpr size_t rows_in_chunk = 8192;
    const size_t not_counted = std::numeric_limits<size_t>::max();
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeFixedString>(1024), "second")});
    SortDescription both_keys = ascending();
    both_keys.emplace_back("second", 1, 1);

    const size_t peak = peakBytesOf([&]
    {
        Chunks chunks;
        for (size_t number = 0; number < chunks_number; ++number)
            chunks.push_back(makeWideChunk(number * rows_in_chunk, rows_in_chunk, Held::Plain));
        EXPECT_EQ(MergeSorter::byteSizeOfMergedRows(*header, chunks, bindSortDescription(both_keys, *header), 1000, 1 << 30), not_counted);
    });
    EXPECT_LT(peak, 16 << 20);

    /// A `Replicated` key with no sparse column in it is materialized by the merge as well.
    const auto replicated_header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeFixedString>(4), "payload")});
    SortDescription description = ascending();
    description.emplace_back("payload", 1, 1);
    Chunks replicated;
    replicated.push_back(makePayloadChunk({{1, "a"}, {2, ""}}, Held::Replicated, false));
    EXPECT_EQ(MergeSorter::byteSizeOfMergedRows(*replicated_header, replicated, bindSortDescription(description, *replicated_header), 2, 1 << 30), not_counted);
}

TEST(MergeSorter, ReplicatedSparsePayloadKeepsReusingItsRows)
{
    /// Two chunks reference one payload row each, their keys interleaved: the merged column must reuse the rows as a
    /// merge over the chunks converted beforehand does, not grow a value per row, and keeps the payload sparse.
    constexpr size_t rows_in_chunk = 2000;
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeFixedString>(2048), "payload")});
    const auto make_chunk = [&](size_t parity)
    {
        auto key = ColumnUInt64::create();
        auto indexes = ColumnUInt8::create();
        for (size_t row = 0; row < rows_in_chunk; ++row)
        {
            key->insertValue(2 * row + parity);
            indexes->insertValue(0);
        }
        auto payload = ColumnSparse::create(ColumnFixedString::create(2048));
        payload->insert(std::string(2048, static_cast<char>('a' + parity)));
        ColumnPtr payload_column = ColumnReplicated::create(ColumnPtr(std::move(payload)), ColumnPtr(std::move(indexes)));
        return Chunk(Columns{std::move(key), std::move(payload_column)}, rows_in_chunk);
    };
    Chunks lazy;
    Chunks converted;
    for (size_t parity = 0; parity < 2; ++parity)
    {
        lazy.push_back(make_chunk(parity));
        converted.push_back(make_chunk(parity));
    }
    MergeSorter lazy_sorter(header, std::move(lazy), bindSortDescription(ascending(), *header), 1000, 2 * rows_in_chunk);
    MergeSorter converted_sorter(header, std::move(converted), bindSortDescription(ascending(), *header), 1000, 0);

    /// The rows with the first byte of their payload, and the values the merged column keeps behind them; a sparse
    /// nested column keeps a default value first, not counted.
    const auto read_rows = [](MergeSorter & sorter, bool kept_sparse) -> std::pair<std::vector<std::string>, size_t>
    {
        std::vector<std::string> rows;
        size_t values = 0;
        while (auto chunk = sorter.read())
        {
            EXPECT_FALSE(recursiveHasSparse(chunk.getColumns()[0]));
            EXPECT_EQ(recursiveHasSparse(chunk.getColumns()[1]), kept_sparse);
            const auto & nested = *assert_cast<const ColumnReplicated &>(*chunk.getColumns()[1]).getNestedColumn();
            values += kept_sparse ? assert_cast<const ColumnSparse &>(nested).getValuesColumn().size() - 1 : nested.size();
            for (size_t row = 0; row < chunk.getNumRows(); ++row)
                rows.push_back(std::string(payloadAt(*chunk.getColumns()[1], row).substr(0, 1))
                    + std::to_string(chunk.getColumns()[0]->getUInt(row)));
        }
        return std::pair(rows, values);
    };
    const auto [lazy_rows, lazy_values] = read_rows(lazy_sorter, true);
    const auto [converted_rows, converted_values] = read_rows(converted_sorter, false);
    ASSERT_EQ(converted_rows.size(), 2 * rows_in_chunk);
    EXPECT_EQ(lazy_rows, converted_rows);
    EXPECT_LT(converted_values, converted_rows.size() / 64);
    EXPECT_EQ(lazy_values, converted_values);
}

TEST(MergeSorter, InterleavedSparsePayloadRowsGoInOrder)
{
    /// Every chunk holds the same keys, so the merge takes one row of a chunk after another. A value tells its key
    /// and its chunk; every third row of a chunk has one.
    constexpr size_t keys = 40;
    constexpr size_t chunks_number = 8;
    constexpr size_t limit = keys * chunks_number - 7;

    for (const Held held : {Held::Plain, Held::Tuple})
    for (const size_t block_size : {100, 300})
    {
        SCOPED_TRACE(::testing::Message()
            << (held == Held::Plain ? "plain" : "tuple") << ", block_size=" << block_size);
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
            ColumnWithTypeAndName(payloadType(held), "payload")});
        std::vector<std::pair<UInt64, std::string>> expected;
        for (size_t key = 0; key < keys; ++key)
            for (size_t number = 0; number < chunks_number; ++number)
            {
                const std::string value = (number + key) % 3 == 0
                    ? std::string(1, static_cast<char>('a' + key % 26)) + std::to_string(number)
                    : std::string();
                expected.emplace_back(key, value);
            }
        Chunks chunks;
        for (size_t number = 0; number < chunks_number; ++number)
        {
            std::vector<std::pair<UInt64, std::string>> rows;
            for (size_t key = 0; key < keys; ++key)
                rows.emplace_back(key, expected[number + key * chunks_number].second);
            chunks.push_back(makePayloadChunk(rows, held, true));
        }
        expected.resize(limit);

        MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), block_size, limit);
        std::vector<std::pair<UInt64, std::string>> rows;
        while (auto chunk = sorter.read())
            for (size_t row = 0; row < chunk.getNumRows(); ++row)
                rows.emplace_back(chunk.getColumns()[0]->getUInt(row), payloadAt(*chunk.getColumns()[1], row));
        EXPECT_EQ(rows, expected);
    }
}

TEST(MergeSorter, ReplicatedAndPlainSparsePayloadsInOneMerge)
{
    /// The first chunk holds its payload `Replicated` around a `Tuple` with a sparse field, the second one the same
    /// `Tuple` as it is: the merged column, `Replicated` while it is filled, takes the rows of both.
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(payloadType(Held::Tuple), "payload")});
    Chunks chunks;
    chunks.push_back(makePayloadChunk({{0, "a"}, {2, ""}, {3, "b"}}, Held::Tuple, true));
    chunks.push_back(makePayloadChunk({{1, "c"}, {2, "d"}, {4, ""}}, Held::Tuple, true));
    auto columns = chunks[0].getColumns();
    columns[1] = ColumnReplicated::create(columns[1]);
    chunks[0].setColumns(std::move(columns), chunks[0].getNumRows());

    MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), 100, 100);
    std::vector<std::pair<UInt64, std::string>> rows;
    while (auto chunk = sorter.read())
    {
        const auto payload = chunk.getColumns()[1]->convertToFullColumnIfReplicated();
        EXPECT_FALSE(recursiveHasSparse(payload));
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
            rows.emplace_back(chunk.getColumns()[0]->getUInt(row), payloadAt(*payload, row));
    }
    const std::vector<std::pair<UInt64, std::string>> expected{
        {0, "a"}, {1, "c"}, {2, ""}, {2, "d"}, {3, "b"}, {4, ""}};
    EXPECT_EQ(rows, expected);
}

TEST(MergeSorter, NullablePayloadOfManyOneRowChunks)
{
    /// No chunk holds a sparse column, so the payload has no sources: one-row chunks merge with a limit, and by
    /// groups of two rows a key.
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeNullable>(DB::make_intrusive<DataTypeUInt8>()), "payload")});
    constexpr size_t chunks_number = 300;
    constexpr size_t keys = 50;
    constexpr size_t limit = 100;
    const auto text_of = [](size_t number) { return number % 5 == 0 ? String("NULL") : std::to_string(number % 256); };
    const auto make_chunks = [&]
    {
        Chunks chunks;
        for (size_t number = 0; number < chunks_number; ++number)
        {
            auto columns = header->cloneEmptyColumns();
            columns[0]->insert(static_cast<UInt64>(number % keys));
            columns[1]->insert(number % 5 == 0 ? Field() : Field(static_cast<UInt64>(number % 256)));
            chunks.emplace_back(std::move(columns), 1);
        }
        return chunks;
    };

    /// By the key, then by the chunk: the order the merge takes the rows in.
    std::vector<size_t> numbers(chunks_number);
    std::iota(numbers.begin(), numbers.end(), 0);
    std::stable_sort(numbers.begin(), numbers.end(), [&](size_t lhs, size_t rhs) { return lhs % keys < rhs % keys; });

    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::LimitGroupRows})
    {
        const size_t group_limit = mode == MergeSorter::Mode::LimitGroupRows ? 2 : 1;
        MergeSorter sorter(header, make_chunks(), bindSortDescription(ascending(), *header), 64, limit, mode, 0, group_limit);
        std::vector<std::pair<UInt64, String>> rows;
        while (auto chunk = sorter.read())
            for (size_t row = 0; row < chunk.getNumRows(); ++row)
            {
                Field payload;
                chunk.getColumns()[1]->get(row, payload);
                rows.emplace_back(chunk.getColumns()[0]->getUInt(row), applyVisitor(FieldVisitorToString(), payload));
            }

        std::vector<std::pair<UInt64, String>> expected;
        std::vector<size_t> taken(keys, 0);
        for (const size_t number : numbers)
        {
            if (expected.size() == limit)
                break;
            if (mode == MergeSorter::Mode::LimitGroupRows)
            {
                const size_t taken_before = taken[number % keys];
                ++taken[number % keys];
                if (taken_before >= group_limit)
                    continue;
            }
            expected.emplace_back(number % keys, text_of(number));
        }
        EXPECT_EQ(rows, expected);
    }
}

TEST(MergeSorter, InputBytesCountSparsePayloadsAsFull)
{
    /// With a limit a sparse payload stays compact until its rows are copied, and a spill writes them as full: the
    /// input bytes count them so, plain, in a `Tuple`, or under `Replicated`, whose nested column is read as full.
    const auto wide_string = [] { return DataTypePtr(DB::make_intrusive<DataTypeFixedString>(1024)); };
    for (const Held held : {Held::Plain, Held::Tuple, Held::Replicated})
    {
        const DataTypePtr payload_type = held == Held::Tuple
            ? DataTypePtr(DB::make_intrusive<DataTypeTuple>(DataTypes{wide_string(), DB::make_intrusive<DataTypeUInt8>()}))
            : wide_string();
        const size_t payload_bytes = 1000 * (held == Held::Tuple ? 1024 + 1 : 1024);

        Chunks chunks;
        chunks.push_back(makeWideChunk(0, 1000, held));
        const size_t key_bytes = chunks[0].getColumns()[0]->allocatedBytes();
        EXPECT_LT(chunks[0].getColumns()[1]->allocatedBytes(), payload_bytes / 2);
        const size_t input_bytes = MergeSorter::materializedBytesOf(chunks);
        EXPECT_GE(input_bytes - key_bytes, payload_bytes);

        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
            ColumnWithTypeAndName(payload_type, "payload")});
        MergeSorter sorter(header, std::move(chunks), bindSortDescription(ascending(), *header), 4096, 1000);
        EXPECT_EQ(sorter.getInputBytes(), input_bytes);

        auto chunk = sorter.read();
        ASSERT_TRUE(chunk);
        EXPECT_EQ(chunk.getNumRows(), 1000);
        EXPECT_FALSE(recursiveHasSparse(chunk.getColumns()[1]));
        EXPECT_FALSE(sorter.read());

        /// Two chunks are merged: a `Replicated` payload keeps its sparse nested column, the others come out full.
        Chunks two_chunks;
        two_chunks.push_back(makeWideChunk(0, 1000, held));
        two_chunks.push_back(makeWideChunk(1000, 1000, held));
        MergeSorter merged(header, std::move(two_chunks), bindSortDescription(ascending(), *header), 4096, 2000);
        const auto merged_chunk = merged.read();
        ASSERT_TRUE(merged_chunk);
        EXPECT_EQ(merged_chunk.getNumRows(), 2000);
        EXPECT_EQ(recursiveHasSparse(merged_chunk.getColumns()[1]), held == Held::Replicated);
        EXPECT_FALSE(merged.read());

        if (held == Held::Replicated)
        {
            /// The same under a `Tuple`.
            Chunks wrapped;
            wrapped.push_back(makeWideChunk(0, 1000, held));
            auto columns = wrapped[0].getColumns();
            auto tag = ColumnUInt8::create();
            tag->insertManyDefaults(1000);
            columns[1] = ColumnTuple::create(Columns{columns[1], std::move(tag)});
            wrapped[0].setColumns(std::move(columns), 1000);
            EXPECT_GE(MergeSorter::materializedBytesOf(wrapped) - key_bytes, payload_bytes);
        }
    }
}

TEST(MergeSorter, MixedReplicatedSparsePayloadGoesWithTheInputs)
{
    /// A `Replicated` payload, sparse in one chunk and full in another, is merged into a full one, the sparse chunk
    /// converted for it. Once the merge has finished, nothing of the inputs stays: the last output is processed
    /// downstream while the merge is alive.
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeFixedString>(1024), "payload")});
    Int64 held = 0;
    peakBytesOf([&]
    {
        Chunks chunks;
        chunks.push_back(makeWideChunk(0, 8000, Held::Replicated));
        chunks.push_back(makeWideChunk(8000, 8000, Held::Replicated, /*sparse=*/false));
        auto sorter = std::make_unique<MergeSorter>(
            header, std::move(chunks), bindSortDescription(ascending(), *header), 4096, 16000);
        size_t rows = 0;
        while (auto chunk = sorter->read())
            rows += chunk.getNumRows();
        EXPECT_EQ(rows, 16000);
        CurrentThread::flushUntrackedMemory();
        held = CurrentThread::get().memory_tracker.get();
    });
    /// The converted copy of the sparse chunk alone would be 8 MiB.
    EXPECT_LT(held, 1 << 20);
}
