#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Executors/Runtime/V1/PipelineExecutor.h>
#include <Processors/ISink.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <Processors/Transforms/ScatterByPartitionTransform.h>
#include <Common/HashTable/Hash.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>

#include <algorithm>
#include <unordered_set>

using namespace DB;
using namespace DB::Runtime::V1;

namespace
{

struct TestChunkInfo : public ChunkInfoCloneable<TestChunkInfo>
{
    TestChunkInfo() = default;
    TestChunkInfo(const TestChunkInfo &) = default;
};

SharedHeader makeHeader()
{
    return std::make_shared<const Block>(
        Block{ColumnWithTypeAndName(ColumnUInt64::create(), DB::make_intrusive<DataTypeUInt64>(), "x")});
}

Chunk makeChunk(size_t rows)
{
    auto column = ColumnUInt64::create();
    for (size_t i = 0; i < rows; ++i)
        column->insertValue(i);
    Columns columns;
    columns.emplace_back(std::move(column));
    return Chunk(std::move(columns), rows);
}

class CollectingSink : public ISink
{
public:
    explicit CollectingSink(SharedHeader header) : ISink(std::move(header)) {}
    String getName() const override { return "CollectingSink"; }
    Chunks collected;

protected:
    void consume(Chunk chunk) override { collected.push_back(std::move(chunk)); }
};

Chunk makeSingleValueChunk(UInt64 value)
{
    auto column = ColumnUInt64::create();
    column->insertValue(value);
    Columns columns;
    columns.emplace_back(std::move(column));
    return Chunk(std::move(columns), 1);
}

std::vector<UInt64> collectedValues(const Chunks & chunks)
{
    std::vector<UInt64> values;
    values.reserve(chunks.size());
    for (const auto & chunk : chunks)
        values.push_back(assert_cast<const ColumnUInt64 &>(*chunk.getColumns().front()).getElement(0));
    return values;
}

/// Takes a single chunk and closes its input, like a satisfied LIMIT downstream.
class OneChunkSink final : public IProcessor
{
public:
    explicit OneChunkSink(SharedHeader header_) : IProcessor({std::move(header_)}, {}) { }

    String getName() const override { return "OneChunkSink"; }

    Status prepare() override
    {
        auto & input = inputs.front();

        if (!collected.empty() || input.isFinished())
        {
            input.close();
            return Status::Finished;
        }

        input.setNeeded();
        if (!input.hasData())
            return Status::NeedData;

        collected.push_back(input.pull());
        input.close();
        return Status::Finished;
    }

    Chunks collected;
};

void runSingleThreaded(const Processors & processors)
{
    auto shared_processors = std::make_shared<Processors>(processors);
    QueryStatusPtr status;
    PipelineExecutor executor(shared_processors, status);
    executor.execute(1, false);
}

}

/// Round-robin scatter must spread whole chunks across all outputs, starting at the given
/// bucket, and keep each chunk's ChunkInfo (the exchange sinks serialize it).
TEST(ScatterRoundRobin, SpreadsChunksAndKeepsChunkInfo)
{
    constexpr size_t bucket_count = 3;
    constexpr size_t start_bucket = 2;
    auto header = makeHeader();

    Chunks input;
    for (size_t rows = 1; rows <= 5; ++rows)
        input.push_back(makeChunk(rows));
    input[0].getChunkInfos().add(std::make_shared<TestChunkInfo>());

    auto source = std::make_shared<SourceFromChunks>(header, std::move(input));
    auto scatter = ScatterByPartitionTransform::createRoundRobin(header, bucket_count, start_bucket);
    connect(source->getPort(), scatter->getInputs().front());

    auto processors = std::make_shared<Processors>();
    processors->push_back(source);
    processors->push_back(scatter);

    std::vector<std::shared_ptr<CollectingSink>> sinks;
    for (auto & output : scatter->getOutputs())
    {
        auto sink = std::make_shared<CollectingSink>(header);
        connect(output, sink->getPort());
        sinks.push_back(sink);
        processors->push_back(sink);
    }

    QueryStatusPtr status;
    PipelineExecutor executor(processors, status);
    executor.execute(1, false);

    /// Chunk i (1-based rows count i) goes to bucket (start_bucket + i - 1) % bucket_count:
    /// bucket 0 gets chunks 2 and 5, bucket 1 gets chunk 3, bucket 2 gets chunks 1 and 4.
    ASSERT_EQ(sinks[0]->collected.size(), 2u);
    EXPECT_EQ(sinks[0]->collected[0].getNumRows(), 2u);
    EXPECT_EQ(sinks[0]->collected[1].getNumRows(), 5u);
    ASSERT_EQ(sinks[1]->collected.size(), 1u);
    EXPECT_EQ(sinks[1]->collected[0].getNumRows(), 3u);
    ASSERT_EQ(sinks[2]->collected.size(), 2u);
    EXPECT_EQ(sinks[2]->collected[0].getNumRows(), 1u);
    EXPECT_EQ(sinks[2]->collected[1].getNumRows(), 4u);

    /// The first chunk carried a ChunkInfo; it landed in bucket 2 and must keep it.
    EXPECT_FALSE(sinks[2]->collected[0].getChunkInfos().empty());
}

/// A finished output never becomes pushable again, so the transform must drop its chunk and keep
/// serving the others instead of waiting forever.
TEST(ScatterRoundRobin, FinishedOutputDoesNotWedgeThePipeline)
{
    constexpr size_t bucket_count = 3;
    constexpr size_t total_chunks = 12;
    auto header = makeHeader();

    Chunks input;
    for (size_t i = 0; i < total_chunks; ++i)
        input.push_back(makeSingleValueChunk(i));

    auto source = std::make_shared<SourceFromChunks>(header, std::move(input));
    auto scatter = ScatterByPartitionTransform::createRoundRobin(header, bucket_count, /*start_bucket=*/0);
    connect(source->getPort(), scatter->getInputs().front());

    Processors processors{source, scatter};

    auto early_finisher = std::make_shared<OneChunkSink>(header);
    std::vector<std::shared_ptr<CollectingSink>> sinks;
    size_t bucket = 0;
    for (auto & output : scatter->getOutputs())
    {
        const size_t current_bucket = bucket;
        ++bucket;
        if (current_bucket == 1)
        {
            connect(output, early_finisher->getInputs().front());
            processors.push_back(early_finisher);
            continue;
        }

        auto sink = std::make_shared<CollectingSink>(header);
        connect(output, sink->getPort());
        sinks.push_back(sink);
        processors.push_back(sink);
    }

    runSingleThreaded(processors);

    EXPECT_EQ(collectedValues(early_finisher->collected), (std::vector<UInt64>{1}));
    EXPECT_EQ(collectedValues(sinks[0]->collected), (std::vector<UInt64>{0, 3, 6, 9}));
    EXPECT_EQ(collectedValues(sinks[1]->collected), (std::vector<UInt64>{2, 5, 8, 11}));
}

/// Hash mode scatters rows into per-output chunks that live until they are handed over, so a chunk
/// that could not be pushed must hold the transform at `PortFull`: consuming the next input chunk
/// would scatter on top of the pending one.
TEST(ScatterByPartition, DoesNotPullAnotherChunkWhileOneIsPending)
{
    constexpr size_t bucket_count = 2;
    constexpr size_t rows = 25;
    auto header = makeHeader();

    auto scatter = std::make_shared<ScatterByPartitionTransform>(header, bucket_count, ColumnNumbers{0});

    OutputPort upstream(header);
    connect(upstream, scatter->getInputs().front());

    InputPort accepting(header);
    InputPort refusing(header);
    auto output_it = scatter->getOutputs().begin();
    connect(*output_it, accepting);
    ++output_it;
    connect(*output_it, refusing);

    /// `refusing` never asks for data, so the scatter cannot hand over its bucket.
    accepting.setNeeded();

    ASSERT_EQ(scatter->prepare(), IProcessor::Status::NeedData);
    upstream.push(makeChunk(rows));
    ASSERT_EQ(scatter->prepare(), IProcessor::Status::Ready);
    scatter->work();

    EXPECT_EQ(scatter->prepare(), IProcessor::Status::PortFull);
    ASSERT_TRUE(accepting.hasData());
    ASSERT_FALSE(refusing.hasData());

    /// Once the refusing output accepts, both output ports hold data and no further input is needed.
    refusing.setNeeded();
    EXPECT_EQ(scatter->prepare(), IProcessor::Status::PortFull);
    ASSERT_TRUE(refusing.hasData());

    std::vector<UInt64> routed;
    for (auto * port : {&accepting, &refusing})
    {
        const auto chunk = port->pull();
        const auto & column = assert_cast<const ColumnUInt64 &>(*chunk.getColumns().front());
        for (size_t i = 0; i < chunk.getNumRows(); ++i)
            routed.push_back(column.getElement(i));
    }

    std::sort(routed.begin(), routed.end());
    std::vector<UInt64> expected(rows);
    iota(expected.data(), expected.size(), UInt64{0});
    EXPECT_EQ(routed, expected);
}

TEST(ScatterByPartition, WaitsForDownstreamDemand)
{
    for (bool round_robin : {false, true})
    {
        SCOPED_TRACE(round_robin);
        const auto header = makeHeader();
        auto scatter = round_robin ? ScatterByPartitionTransform::createRoundRobin(header, 2, 0)
                                   : std::make_shared<ScatterByPartitionTransform>(header, 2, ColumnNumbers{0});
        OutputPort upstream(header);
        connect(upstream, scatter->getInputs().front());
        InputPort first(header);
        InputPort second(header);
        auto output = scatter->getOutputs().begin();
        connect(*output, first);
        ++output;
        connect(*output, second);

        EXPECT_EQ(scatter->prepare(), IProcessor::Status::PortFull);
        EXPECT_FALSE(upstream.canPush());

        first.setNeeded();
        EXPECT_EQ(scatter->prepare(), IProcessor::Status::NeedData);
        EXPECT_TRUE(upstream.canPush());

        first.setNotNeeded();
        EXPECT_EQ(scatter->prepare(), IProcessor::Status::PortFull);
        EXPECT_FALSE(upstream.canPush());

        first.setNeeded();
        first.close();
        EXPECT_EQ(scatter->prepare(), IProcessor::Status::PortFull);
        EXPECT_FALSE(upstream.canPush());

        second.setNeeded();
        EXPECT_EQ(scatter->prepare(), IProcessor::Status::NeedData);
        EXPECT_TRUE(upstream.canPush());

        second.close();
        EXPECT_EQ(scatter->prepare(), IProcessor::Status::Finished);
        EXPECT_TRUE(upstream.isFinished());
    }
}

/// A rowless chunk with a `ChunkInfo` (such as a watermark of a streaming read) reaches every output
/// of the hash scatter, also with no key columns.
TEST(ScatterByPartition, BroadcastsRowlessChunkInfo)
{
    for (const auto & key_columns : {ColumnNumbers{0}, ColumnNumbers{}})
    {
        SCOPED_TRACE(key_columns.size());
        const auto header = makeHeader();
        auto scatter = std::make_shared<ScatterByPartitionTransform>(header, 2, key_columns);
        OutputPort upstream(header);
        connect(upstream, scatter->getInputs().front());
        InputPort first(header);
        InputPort second(header);
        auto output = scatter->getOutputs().begin();
        connect(*output, first);
        ++output;
        connect(*output, second);
        first.setNeeded();
        second.setNeeded();

        ASSERT_EQ(scatter->prepare(), IProcessor::Status::NeedData);
        auto marker = makeChunk(0);
        marker.getChunkInfos().add(std::make_shared<TestChunkInfo>());
        upstream.push(std::move(marker));
        ASSERT_EQ(scatter->prepare(), IProcessor::Status::Ready);
        scatter->work();
        scatter->prepare();

        for (auto * port : {&first, &second})
        {
            ASSERT_TRUE(port->hasData());
            const auto chunk = port->pull();
            EXPECT_EQ(chunk.getNumRows(), 0);
            EXPECT_TRUE(chunk.getChunkInfos().has<TestChunkInfo>());
        }
    }
}

namespace
{

/// The key columns of the rows that `scatter` sends to its first output.
Columns rowsOfFirstOutput(const std::shared_ptr<ScatterByPartitionTransform> & scatter, const SharedHeader & header, Chunk chunk)
{
    OutputPort upstream(header);
    connect(upstream, scatter->getInputs().front());
    InputPorts downstream(scatter->getOutputs().size(), header);
    auto port = downstream.begin();
    for (auto & output : scatter->getOutputs())
    {
        connect(output, *port);
        port->setNeeded();
        ++port;
    }

    scatter->prepare();
    upstream.push(std::move(chunk));
    scatter->prepare();
    scatter->work();
    scatter->prepare();
    return downstream.front().pull().detachColumns();
}

}

/// The rows of one output of a scatter with `mix_hash` are spread evenly when they are hashed by the same keys again: by
/// another scatter, and by the CRC32 hash tables of `GROUP BY` and `JOIN`.
TEST(ScatterByPartition, MixedHashIsIndependentOfTheNextHash)
{
    constexpr size_t rows = 1 << 18;
    constexpr size_t output_count = 8;

    for (size_t key_count = 1; key_count <= 4; ++key_count)
    {
        SCOPED_TRACE(key_count);

        /// The first of several keys is constant, as after a filter by this key.
        ColumnsWithTypeAndName header_columns;
        ColumnNumbers key_columns;
        Columns columns;
        for (size_t key = 0; key < key_count; ++key)
        {
            auto column = ColumnUInt64::create();
            for (size_t row = 0; row < rows; ++row)
                column->insertValue(key == 0 && key_count > 1 ? 2000 : intHash64(row + key * rows) % 1000000);
            columns.push_back(std::move(column));
            header_columns.emplace_back(ColumnUInt64::create(), DB::make_intrusive<DataTypeUInt64>(), "k" + std::to_string(key));
            key_columns.push_back(key);
        }
        const auto header = std::make_shared<const Block>(header_columns);

        auto shuffle = std::make_shared<ScatterByPartitionTransform>(
            header, output_count, key_columns, DataTypes{}, /*mix_hash_=*/ true);
        const auto shuffled = rowsOfFirstOutput(shuffle, header, Chunk(columns, rows));
        const size_t shuffled_rows = shuffled.front()->size();
        EXPECT_NEAR(static_cast<double>(shuffled_rows), static_cast<double>(rows) / output_count, 2000);

        auto next_scatter = std::make_shared<ScatterByPartitionTransform>(header, output_count, key_columns);
        const auto scattered = rowsOfFirstOutput(next_scatter, header, Chunk(shuffled, shuffled_rows));
        EXPECT_NEAR(static_cast<double>(scattered.front()->size()), static_cast<double>(shuffled_rows) / output_count, 1000);

        /// A hash table with twice as many cells as rows. Random places give about 79% different places.
        std::unordered_set<size_t> keys_hashes;
        std::unordered_set<size_t> places;
        for (size_t row = 0; row < shuffled_rows; ++row)
        {
            UInt256 packed_keys = 0;
            for (size_t key = 0; key < key_count; ++key)
                packed_keys.items[UInt256::_impl::little(static_cast<unsigned>(key))] = shuffled[key]->getUInt(row);
            const size_t hash_value = UInt256HashCRC32()(packed_keys);
            keys_hashes.insert(hash_value);
            places.insert(hash_value & (2 * rows / output_count - 1));
        }
        EXPECT_GT(static_cast<double>(places.size()), 0.7 * static_cast<double>(keys_hashes.size()));
    }
}
