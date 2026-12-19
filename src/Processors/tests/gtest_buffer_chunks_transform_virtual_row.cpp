#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/BufferChunksTransform.h>

using namespace DB;

/// A virtual row that `BufferChunksTransform` buffers behind a chunk the merge has not taken yet sets its input
/// not needed. The upstream runs on another thread and may still push a chunk after that, so the transform must not
/// pull such a port until the buffered virtual row is delivered and data is demanded again.
///
/// The order of the upstream's push against the transform's `setNotNeeded` cannot be controlled from SQL,
/// hence a processor-level test.

namespace
{

SharedHeader makeHeader()
{
    return std::make_shared<Block>(
        Block{ColumnWithTypeAndName(ColumnUInt64::create(), DB::make_intrusive<DataTypeUInt64>(), "x")});
}

Chunk makeChunk(UInt64 value)
{
    Columns columns;
    columns.emplace_back(ColumnUInt64::create(1, value));
    return Chunk(std::move(columns), 1);
}

/// The shape `VirtualRowTransform` produces: no rows, the sorting key value in `MergeTreeReadInfo`.
Chunk makeVirtualRow(UInt64 value)
{
    Block pk_block{ColumnWithTypeAndName(ColumnUInt64::create(1, value), DB::make_intrusive<DataTypeUInt64>(), "x")};

    Columns columns;
    columns.emplace_back(ColumnUInt64::create());
    Chunk chunk(std::move(columns), 0);
    chunk.getChunkInfos().add(std::make_shared<MergeTreeReadInfo>(0, pk_block, nullptr));
    return chunk;
}

/// A processor is only needed as an owner of the ports the tested processor is connected to;
/// its own `prepare` is never called, the ports are driven by the test directly.
class PortOwner final : public IProcessor
{
public:
    PortOwner(SharedHeader header, size_t num_inputs, size_t num_outputs)
        : IProcessor(InputPorts(num_inputs, header), OutputPorts(num_outputs, header))
    {
    }

    String getName() const override { return "PortOwner"; }
    Status prepare() override { return Status::Finished; }
};

struct Harness
{
    SharedHeader header = makeHeader();
    PortOwner upstream_owner{header, 0, 1};
    PortOwner downstream_owner{header, 1, 0};
    BufferChunksTransform transform{header, /*max_rows_to_buffer_=*/ 1000, /*max_bytes_to_buffer_=*/ 1 << 20, /*limit_=*/ 0};

    OutputPort & upstream;
    InputPort & downstream;

    Harness()
        : upstream(upstream_owner.getOutputs().front())
        , downstream(downstream_owner.getInputs().front())
    {
        connect(upstream, transform.getInputs().front());
        connect(transform.getOutputs().front(), downstream);
        downstream.setNeeded();
    }

    /// The downstream holds chunk 1, and the virtual row 2 is buffered behind it.
    void bufferVirtualRowBehindChunk()
    {
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        ASSERT_TRUE(upstream.canPush());
        upstream.push(makeChunk(1));
        transform.prepare();
        ASSERT_TRUE(downstream.hasData());

        ASSERT_TRUE(upstream.canPush());
        upstream.push(makeVirtualRow(2));
        EXPECT_EQ(transform.prepare(), IProcessor::Status::PortFull);
        ASSERT_FALSE(upstream.hasData());
        ASSERT_FALSE(upstream.canPush());
    }
};

}

TEST(BufferChunksTransform, ChunkPushedAfterBufferedVirtualRow)
{
    Harness harness;
    ASSERT_NO_FATAL_FAILURE(harness.bufferVirtualRowBehindChunk());

    /// The upstream saw `canPush` before the transform set its input not needed.
    harness.upstream.push(makeChunk(3));
    EXPECT_EQ(harness.transform.prepare(), IProcessor::Status::PortFull);
    EXPECT_TRUE(harness.upstream.hasData());
    /// A spurious wake-up.
    EXPECT_EQ(harness.transform.prepare(), IProcessor::Status::PortFull);
    EXPECT_TRUE(harness.upstream.hasData());

    auto chunk = harness.downstream.pull();
    EXPECT_EQ(chunk.getColumns()[0]->getUInt(0), 1u);

    harness.transform.prepare();
    ASSERT_TRUE(harness.downstream.hasData());
    chunk = harness.downstream.pull();
    EXPECT_TRUE(isVirtualRow(chunk));

    harness.transform.prepare();
    ASSERT_TRUE(harness.downstream.hasData());
    chunk = harness.downstream.pull();
    EXPECT_EQ(chunk.getColumns()[0]->getUInt(0), 3u);
    EXPECT_FALSE(harness.upstream.hasData());
}

TEST(BufferChunksTransform, NoReadAheadWhileVirtualRowIsBuffered)
{
    Harness harness;
    ASSERT_NO_FATAL_FAILURE(harness.bufferVirtualRowBehindChunk());

    EXPECT_EQ(harness.transform.prepare(), IProcessor::Status::PortFull);
    EXPECT_FALSE(harness.upstream.canPush());
}

TEST(BufferChunksTransform, ChunkPushedAfterVirtualRowBufferedBehindChunk)
{
    Harness harness;
    ASSERT_EQ(harness.transform.prepare(), IProcessor::Status::NeedData);
    harness.upstream.push(makeChunk(1));
    harness.transform.prepare();
    ASSERT_TRUE(harness.downstream.hasData());

    /// The output is full, so chunk 2 and then the virtual row 3 are buffered.
    ASSERT_TRUE(harness.upstream.canPush());
    harness.upstream.push(makeChunk(2));
    EXPECT_EQ(harness.transform.prepare(), IProcessor::Status::NeedData);
    ASSERT_FALSE(harness.upstream.hasData());
    ASSERT_TRUE(harness.upstream.canPush());
    harness.upstream.push(makeVirtualRow(3));
    EXPECT_EQ(harness.transform.prepare(), IProcessor::Status::PortFull);
    ASSERT_FALSE(harness.upstream.canPush());

    /// The upstream saw `canPush` before the transform set its input not needed.
    harness.upstream.push(makeChunk(4));
    EXPECT_EQ(harness.transform.prepare(), IProcessor::Status::PortFull);
    EXPECT_TRUE(harness.upstream.hasData());

    /// Chunk 2 goes out while the virtual row is still buffered behind it.
    auto chunk = harness.downstream.pull();
    EXPECT_EQ(chunk.getColumns()[0]->getUInt(0), 1u);
    EXPECT_EQ(harness.transform.prepare(), IProcessor::Status::PortFull);
    EXPECT_TRUE(harness.upstream.hasData());
    ASSERT_TRUE(harness.downstream.hasData());
    chunk = harness.downstream.pull();
    EXPECT_EQ(chunk.getColumns()[0]->getUInt(0), 2u);

    harness.transform.prepare();
    ASSERT_TRUE(harness.downstream.hasData());
    chunk = harness.downstream.pull();
    EXPECT_TRUE(isVirtualRow(chunk));

    harness.transform.prepare();
    ASSERT_TRUE(harness.downstream.hasData());
    chunk = harness.downstream.pull();
    EXPECT_EQ(chunk.getColumns()[0]->getUInt(0), 4u);
    EXPECT_FALSE(harness.upstream.hasData());
}
