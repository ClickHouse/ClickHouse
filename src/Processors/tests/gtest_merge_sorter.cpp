#include <gtest/gtest.h>

#include <bit>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/SortCursor.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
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
        ColumnWithTypeAndName(std::make_shared<DataTypeUInt64>(), "payload")});
}

Chunk makeChunk(const Block & header, const Array & keys, UInt64 first_payload)
{
    auto columns = header.cloneEmptyColumns();
    for (const auto & key : keys)
    {
        columns[0]->insert(key);
        columns[1]->insert(first_payload++);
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
    SortQueueVariants variants(DataTypes{type}, ascending());
    auto is_cached = [](auto & queue) { return is_cached_key_cursor<typename QueueCursor<std::decay_t<decltype(queue)>>::Type>; };
    bool default_queue = variants.callOnVariant(is_cached);
    bool batch_queue = variants.callOnBatchVariant(is_cached);
    EXPECT_EQ(default_queue, batch_queue) << type->getName();
    return default_queue && batch_queue;
}

}

TEST(MergeSorter, UniqueChunksKeepFirstPayloadAcrossBatches)
{
    const auto numbers = std::make_shared<DataTypeUInt64>();
    const std::vector<std::pair<DataTypePtr, Array>> cases{
        {numbers, {0u, 1u, 2u, 3u, 4u}},
        {std::make_shared<DataTypeNullable>(numbers), {0u, 1u, 2u, 3u, Null{}}},
        {std::make_shared<DataTypeString>(), {"a", "b", "c", "d", "e"}},
        {std::make_shared<DataTypeArray>(numbers), {Array{0u}, Array{1u}, Array{2u}, Array{3u}, Array{4u}}}};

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
                MergeSorter sorter(header, std::move(chunks), ascending(), block_size, limit, MergeSorter::Mode::MergeUniqueChunks);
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
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    for (const size_t block_size : {2, 3, 64})
    {
        Chunks chunks;
        chunks.push_back(makeChunk(*header, {1u, 5u}, 100));
        chunks.push_back(makeChunk(*header, {1u, 2u, 3u, 4u, 5u, 6u, 7u}, 200));
        MergeSorter sorter(header, std::move(chunks), ascending(), block_size, 0, MergeSorter::Mode::MergeUniqueChunks);
        EXPECT_EQ(readPayloads(sorter, block_size), (std::vector<UInt64>{100, 201, 202, 203, 101, 205, 206}));
    }
}

TEST(MergeSorter, DuplicateOnlyReadsPreserveProgress)
{
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    Chunks chunks;
    for (size_t index = 0; index < 9; ++index)
        chunks.push_back(makeChunk(*header, {1u}, index));
    chunks.push_back(makeChunk(*header, {2u}, 9));
    MergeSorter sorter(header, std::move(chunks), ascending(), 2, 0, MergeSorter::Mode::MergeUniqueChunks);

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
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {1u}, 100));
    chunks.push_back(makeChunk(*header, {1u}, 200));
    MergeSorter sorter(header, std::move(chunks), ascending(), 1, 0, MergeSorter::Mode::MergeUniqueChunks);
    EXPECT_EQ(readPayloads(sorter, 1), (std::vector<UInt64>{100}));
}

TEST(MergeSorter, CompositeKeysAndDescendingOrder)
{
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    SortDescription description;
    description.emplace_back("key", 1, 1);
    description.emplace_back("payload", -1, -1);
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {1u, 2u}, 100));
    chunks.push_back(makeChunk(*header, {1u, 2u}, 200));
    chunks.push_back(makeChunk(*header, {1u, 2u}, 100));
    MergeSorter sorter(header, std::move(chunks), description, 2, 0, MergeSorter::Mode::MergeUniqueChunks);
    EXPECT_EQ(readPayloads(sorter, 2), (std::vector<UInt64>{200, 100, 201, 101}));
}

TEST(MergeSorter, CollationKeepsFirstRepresentation)
{
    const auto header = makeHeader(std::make_shared<DataTypeString>());
    SortDescription description;
    description.emplace_back("key", 1, 1, std::make_shared<Collator>("en-u-ks-level2"));
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {"a", "C"}, 100));
    chunks.push_back(makeChunk(*header, {"A", "b", "c"}, 200));
    MergeSorter sorter(header, std::move(chunks), description, 2, 0, MergeSorter::Mode::MergeUniqueChunks);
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

TEST(MergeSorter, SortEqualFloatingPointKeysKeepFirstBits)
{
    const auto header = makeHeader(std::make_shared<DataTypeFloat64>());
    const auto nan = std::numeric_limits<Float64>::quiet_NaN();
    const auto other_nan = std::bit_cast<Float64>(std::bit_cast<UInt64>(nan) ^ 1);
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {-0., nan}, 100));
    chunks.push_back(makeChunk(*header, {0., other_nan}, 200));
    MergeSorter sorter(header, std::move(chunks), ascending(), 1, 0, MergeSorter::Mode::MergeUniqueChunks);
    std::vector<UInt64> bits;
    while (auto chunk = sorter.read())
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
            bits.push_back(std::bit_cast<UInt64>(chunk.getColumns()[0]->getFloat64(row)));
    EXPECT_EQ(bits, (std::vector<UInt64>{std::bit_cast<UInt64>(-0.), std::bit_cast<UInt64>(nan)}));
}

TEST(MergeSorter, EmptyAndSingleChunkRespectBounds)
{
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::MergeUniqueChunks})
    {
        MergeSorter empty(header, {}, ascending(), 2, 0, mode);
        EXPECT_FALSE(empty.read());
        for (const size_t block_size : {1, 2, 64})
        {
            for (const UInt64 limit : {0, 1, 3, 5})
            {
                SCOPED_TRACE(::testing::Message() << "mode=" << static_cast<int>(mode) << ", block_size=" << block_size << ", limit=" << limit);
                Chunks chunks;
                chunks.push_back(makeChunk(*header, {}, 0));
                chunks.push_back(makeChunk(*header, {1u, 2u, 3u}, 100));
                MergeSorter sorter(header, std::move(chunks), ascending(), block_size, limit, mode);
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
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    for (const UInt64 limit : {0, 1, 3, 5, 8})
    {
        Chunks chunks;
        chunks.push_back(makeChunk(*header, {1u, 1u, 2u}, 100));
        chunks.push_back(makeChunk(*header, {1u, 2u}, 200));
        MergeSorter sorter(header, std::move(chunks), ascending(), 2, limit);
        std::vector<UInt64> expected{100, 101, 200, 102, 201};
        if (limit && limit < expected.size())
            expected.resize(limit);
        EXPECT_EQ(readPayloads(sorter, 2), expected);
    }
}

TEST(MergeSorter, ConstantSparseAndReplicatedColumns)
{
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::MergeUniqueChunks})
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
        MergeSorter sorter(header, std::move(chunks), ascending(), 2, 0, mode);
        const std::vector<UInt64> expected = mode == MergeSorter::Mode::PreserveRows
            ? std::vector<UInt64>{100, 300, 200, 201, 301} : std::vector<UInt64>{100, 200, 201, 301};
        EXPECT_EQ(readPayloads(sorter, 2), expected);
    }
}

TEST(MergeSorter, PreferredBytesRespectTheRowLimit)
{
    const auto header = makeHeader(std::make_shared<DataTypeUInt64>());
    for (const size_t row_limit : {1, 64, 1024})
    for (const size_t byte_target : {0, 1, 4096})
    for (const auto mode : {MergeSorter::Mode::PreserveRows, MergeSorter::Mode::MergeUniqueChunks})
    {
        SCOPED_TRACE(::testing::Message() << "row_limit=" << row_limit << ", byte_target=" << byte_target);
        Array keys;
        for (UInt64 key = 0; key < 1024; ++key)
            keys.emplace_back(key);
        Chunks chunks;
        chunks.push_back(makeChunk(*header, keys, 0));
        MergeSorter sorter(header, std::move(chunks), ascending(), row_limit, 0, mode, byte_target);
        EXPECT_LE(sorter.getMaxMergedBlockSize(), row_limit);
        if (byte_target && row_limit > 128)
            EXPECT_LT(sorter.getMaxMergedBlockSize(), row_limit);
        const auto payloads = readPayloads(sorter, sorter.getMaxMergedBlockSize());
        ASSERT_EQ(payloads.size(), keys.size());
        for (size_t row = 0; row < payloads.size(); ++row)
            EXPECT_EQ(payloads[row], row);
    }

    MergeSorter empty(header, {}, ascending(), 1024, 0, MergeSorter::Mode::PreserveRows, 4096);
    EXPECT_FALSE(empty.read());
}

TEST(MergeSorter, OneIntegerDateTimeOrDecimalKeyComparesCachedKeys)
{
    const DataTypes cached = {
        std::make_shared<DataTypeUInt8>(), std::make_shared<DataTypeUInt16>(), std::make_shared<DataTypeUInt32>(),
        std::make_shared<DataTypeUInt64>(), std::make_shared<DataTypeInt8>(), std::make_shared<DataTypeInt16>(),
        std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeDate>(),
        std::make_shared<DataTypeDate32>(), std::make_shared<DataTypeDateTime>(), std::make_shared<DataTypeDateTime64>(3),
        std::make_shared<DataTypeTime64>(3), std::make_shared<DataTypeDecimal32>(9, 2),
        std::make_shared<DataTypeDecimal64>(18, 4),
        std::make_shared<DataTypeEnum8>(DataTypeEnum8::Values{{"neg", -2}, {"pos", 3}})};
    for (const auto & type : cached)
        EXPECT_TRUE(queuesCompareCachedKeys(type)) << type->getName();

    const DataTypes not_cached = {
        std::make_shared<DataTypeFloat64>(), std::make_shared<DataTypeInt128>(), std::make_shared<DataTypeUUID>(),
        std::make_shared<DataTypeString>(), std::make_shared<DataTypeDecimal128>(38, 4),
        makeNullable(std::make_shared<DataTypeInt64>())};
    for (const auto & type : not_cached)
        EXPECT_FALSE(queuesCompareCachedKeys(type)) << type->getName();
}
