#include <gtest/gtest.h>

#include <algorithm>
#include <bit>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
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
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <Processors/Transforms/MergeSorter.h>
#include <Processors/Transforms/MergeSortingTransform.h>
#include <QueryPipeline/QueryPipeline.h>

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
    SortQueueVariants variants(DataTypes{type}, ascending());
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
                MergeSorter sorter(header, std::move(chunks), ascending(), block_size, limit, MergeSorter::Mode::LimitGroupRows);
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
        MergeSorter sorter(header, std::move(chunks), ascending(), block_size, 0, MergeSorter::Mode::LimitGroupRows);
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
    MergeSorter sorter(header, std::move(chunks), ascending(), 2, 0, MergeSorter::Mode::LimitGroupRows);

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
    MergeSorter sorter(header, std::move(chunks), ascending(), 1, 0, MergeSorter::Mode::LimitGroupRows);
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
    MergeSorter sorter(header, std::move(chunks), description, 2, 0, MergeSorter::Mode::LimitGroupRows);
    EXPECT_EQ(readPayloads(sorter, 2), (std::vector<UInt64>{200, 100, 201, 101}));
}

TEST(MergeSorter, CollationKeepsFirstRepresentation)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeString>());
    SortDescription description;
    description.emplace_back("key", 1, 1, std::make_shared<Collator>("en-u-ks-level2"));
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {"a", "C"}, 100));
    chunks.push_back(makeChunk(*header, {"A", "b", "c"}, 200));
    MergeSorter sorter(header, std::move(chunks), description, 2, 0, MergeSorter::Mode::LimitGroupRows);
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
    const auto header = makeHeader(DB::make_intrusive<DataTypeFloat64>());
    const auto nan = std::numeric_limits<Float64>::quiet_NaN();
    const auto other_nan = std::bit_cast<Float64>(std::bit_cast<UInt64>(nan) ^ 1);
    Chunks chunks;
    chunks.push_back(makeChunk(*header, {-0., nan}, 100));
    chunks.push_back(makeChunk(*header, {0., other_nan}, 200));
    MergeSorter sorter(header, std::move(chunks), ascending(), 1, 0, MergeSorter::Mode::LimitGroupRows);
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

TEST(MergeSorter, ShortTailReservesOnlyRemainingRows)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeUInt64>());
    constexpr size_t block_size = 4096;

    /// The last row can come from the end of the input or from a limit inside the input.
    for (const size_t limit : {size_t{0}, block_size + 1})
    {
        const size_t rows = limit ? 2 * block_size : block_size + 1;
        Chunks chunks;
        chunks.emplace_back(Columns{ColumnUInt64::create(rows, 1), ColumnUInt64::create(rows, 2)}, rows);
        MergeSorter sorter(header, std::move(chunks), ascending(), block_size, limit);
        const auto full = sorter.read();
        const auto tail = sorter.read();
        ASSERT_EQ(full.getNumRows(), block_size);
        ASSERT_EQ(tail.getNumRows(), 1);
        EXPECT_LT(tail.allocatedBytes(), full.allocatedBytes());
        EXPECT_FALSE(sorter.read());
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
        MergeSorter sorter(header, std::move(chunks), ascending(), 2, limit);
        std::vector<UInt64> expected{100, 101, 200, 102, 201};
        if (limit && limit < expected.size())
            expected.resize(limit);
        EXPECT_EQ(readPayloads(sorter, 2), expected);
    }
}

TEST(MergeSorter, SharedStringValues)
{
    const auto type = DB::make_intrusive<DataTypeString>();
    const auto header = makeHeader(type);
    auto strings = type->createColumn();
    strings->insert("c");
    strings->insert("a");
    strings->insert("b");
    ColumnPtr dictionary = std::move(strings);
    auto numbers = ColumnUInt64::create();
    for (UInt64 value : {3u, 1u, 2u})
        numbers->insertValue(value);
    const ColumnPtr payload = std::move(numbers);

    Chunks chunks;
    for (UInt8 first : {UInt8{1}, UInt8{2}})
    {
        auto indexes = ColumnUInt8::create();
        indexes->insertValue(first);
        indexes->insertValue(0);
        ColumnPtr mapping = std::move(indexes);
        chunks.emplace_back(Columns{ColumnReplicated::create(dictionary, mapping), ColumnReplicated::create(payload, mapping)}, 2);
    }
    MergeSorter sorter(header, std::move(chunks), ascending(), 2, 0);
    String merged;
    while (auto chunk = sorter.read())
    {
        const auto & key = chunk.getColumns().front();
        ASSERT_TRUE(key->isReplicated());
        const auto & keys = assert_cast<const ColumnReplicated &>(*key);
        const auto & values = assert_cast<const ColumnReplicated &>(*chunk.getColumns().back());
        EXPECT_EQ(keys.getNestedColumn(), dictionary);
        EXPECT_EQ(values.getNestedColumn(), payload);
        EXPECT_EQ(keys.getIndexesColumn(), values.getIndexesColumn());
        for (size_t i = 0; i < chunk.getNumRows(); ++i)
            merged += key->getDataAt(i);
    }
    EXPECT_EQ(merged, "abcc");
}

TEST(MergeSorter, BufferPreservesOverlappingDictionaries)
{
    const auto header = makeHeader(DB::make_intrusive<DataTypeString>());
    auto strings = ColumnString::create();
    strings->insert("c");
    strings->insert("a");
    strings->insert("b");
    const ColumnPtr dictionary = std::move(strings);

    /// Each chunk omits one key. The merge can still copy only indexes if buffering
    /// preserves the common dictionary until both chunks reach the writer.
    Chunks chunks;
    for (UInt8 first : {UInt8{1}, UInt8{2}})
    {
        auto indexes = ColumnUInt8::create();
        indexes->getData() = {first, first, 0, 0};
        auto key = ColumnReplicated::create(dictionary, ColumnPtr(std::move(indexes)));
        chunks.emplace_back(Columns{std::move(key), ColumnUInt64::create(4, first)}, 4);
    }

    auto source = std::make_shared<SourceFromChunks>(header, std::move(chunks));
    auto sort = std::make_shared<MergeSortingTransform>(
        header, ascending(), /*max_merged_block_size_=*/ 4, 0, 0, false, 0, 0., 0, 0, 0, nullptr, 0, 0);
    connect(source->getPort(), sort->getInputs().front());
    auto processors = std::make_shared<Processors>(Processors{source, sort});
    QueryPipeline pipeline(QueryPlanResourceHolder{}, processors, &sort->getOutputs().front());
    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
    String merged;
    while (executor.pull(chunk))
    {
        const auto & key = chunk.getColumns().front();
        ASSERT_TRUE(key->isReplicated());
        EXPECT_EQ(assert_cast<const ColumnReplicated &>(*key).getNestedColumn(), dictionary);
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
            merged += key->getDataAt(row);
    }
    EXPECT_EQ(merged, "aabbcccc");
}

TEST(MergeSorter, MixedPayloadAcrossOutputBlocks)
{
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeString>(), "payload")});

    /// The first range spans multiple batches of deferred copies. The second output
    /// block contains both replicated rows and ordinary strings, truncated by the limit.
    auto strings = ColumnString::create();
    strings->insert("a");
    strings->insert("b");
    auto indexes = ColumnUInt8::create();
    for (size_t i = 0; i < 600; ++i)
        indexes->insertValue(i % 2);
    Chunks chunks;
    chunks.emplace_back(Columns{ColumnUInt64::create(600, 1), ColumnReplicated::create(MutableColumnPtr(std::move(strings)), std::move(indexes))}, 600);
    auto tail = ColumnString::create();
    tail->insert("c");
    tail->insert("d");
    chunks.emplace_back(Columns{ColumnUInt64::create(2, 2), std::move(tail)}, 2);

    MergeSorter sorter(header, std::move(chunks), ascending(), 500, 601);
    size_t row = 0;
    while (auto chunk = sorter.read())
    {
        const auto & payload = chunk.getColumns().back();
        for (size_t i = 0; i < chunk.getNumRows(); ++i, ++row)
            EXPECT_EQ(payload->getDataAt(i), row == 600 ? "c" : (row % 2 ? "b" : "a"));
    }
    EXPECT_EQ(row, 601);
}

TEST(MergeSorter, MixedReplicatedPayloadSizes)
{
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeString>(), "payload")});

    /// Alternate the sources. Reusing the long value requires finding it again
    /// after inserting a short value. When both sizes are close, bulk copies win.
    for (size_t short_size : {16, 768})
    {
        const String short_value(short_size, 's');
        const String long_value(1024, 'l');
        Chunks chunks;
        for (UInt64 source : {0u, 1u})
        {
            auto keys = ColumnUInt64::create();
            keys->getData() = {source, source + 2};
            auto values = ColumnString::create();
            values->insert(source ? long_value : short_value);
            auto payload = ColumnReplicated::create(MutableColumnPtr(std::move(values)), ColumnUInt8::create(2, UInt8{0}));
            chunks.emplace_back(Columns{std::move(keys), std::move(payload)}, 2);
        }

        MergeSorter sorter(header, std::move(chunks), ascending(), 4, 0);
        auto chunk = sorter.read();
        ASSERT_EQ(chunk.getNumRows(), 4);
        const auto & payload = chunk.getColumns().back();
        EXPECT_EQ(payload->isReplicated(), short_size == 16);
        for (size_t row = 0; row < 4; ++row)
            EXPECT_EQ(payload->getDataAt(row), row % 2 ? long_value : short_value);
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
        MergeSorter sorter(header, std::move(chunks), ascending(), 2, 0, mode);
        const std::vector<UInt64> expected = mode == MergeSorter::Mode::PreserveRows
            ? std::vector<UInt64>{100, 300, 200, 201, 301} : std::vector<UInt64>{100, 200, 201, 301};
        EXPECT_EQ(readPayloads(sorter, 2), expected);
    }
}

TEST(MergeSorter, PreferredBytesAccountForExpandedPayload)
{
    const auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "key"),
        ColumnWithTypeAndName(DB::make_intrusive<DataTypeString>(), "payload")});

    /// Two short inputs expand to about 512 bytes per row, so a 64 KiB block
    /// holds about 128 rows. With one large input the short one still expands,
    /// even though the output can retain indexes for the large values.
    for (const size_t second_width : {512, 4096})
    {
        Chunks chunks;
        for (char value : {'a', 'b'})
        {
            auto strings = ColumnString::create();
            strings->insert(String(value == 'a' ? 512 : second_width, value));
            auto payload = ColumnReplicated::create(MutableColumnPtr(std::move(strings)), ColumnUInt8::create(1024, UInt8{0}));
            chunks.emplace_back(Columns{ColumnUInt64::create(1024, value == 'a' ? 1 : 2), std::move(payload)}, 1024);
        }

        MergeSorter sorter(header, std::move(chunks), ascending(), 1024, 0, MergeSorter::Mode::PreserveRows, 64 * 1024);
        if (second_width == 512)
            EXPECT_EQ(sorter.getMaxMergedBlockSize(), MergeSorter::MIN_BYTE_SIZED_BLOCK_ROWS);
        else
            EXPECT_LE(sorter.getMaxMergedBlockSize(), 256);
        const auto first = sorter.read();
        ASSERT_EQ(first.getNumRows(), sorter.getMaxMergedBlockSize());
        EXPECT_EQ(first.getColumns().back()->getDataAt(0), String(512, 'a'));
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

        MergeSorter sorter(header, std::move(chunks), ascending(), block_size, limit, mode);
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
