#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <functional>
#include <initializer_list>
#include <set>
#include <thread>
#include <tuple>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/ISink.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <Processors/Transforms/BufferingFileTransforms.h>
#include <Processors/Transforms/DistinctLimitsCheckingTransform.h>
#include <Processors/Transforms/ExternalDistinctTransform.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/RemoteStreamBoundedness.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>

namespace ProfileEvents
{
    extern const Event ExternalDistinctMerge;
    extern const Event ExternalDistinctTailSpilledRows;
    extern const Event ExternalDistinctTailKeptRows;
}

namespace DB::ErrorCodes
{
    extern const int SET_SIZE_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

Chunk makeChunk(std::initializer_list<UInt64> values)
{
    auto column = ColumnUInt64::create();
    for (auto value : values)
        column->insertValue(value);
    return Chunk(Columns{std::move(column)}, values.size());
}

Chunk makeFloatChunk(std::initializer_list<Float64> values)
{
    auto column = ColumnFloat64::create();
    for (auto value : values)
        column->insertValue(value);
    return Chunk(Columns{std::move(column)}, values.size());
}

/// Each value becomes a one-element array, a key that `DISTINCT` compares by its fingerprint.
Chunk makeArrayChunk(std::initializer_list<UInt64> values)
{
    auto column = ColumnArray::create(ColumnUInt64::create());
    for (auto value : values)
        column->insert(Array{value});
    return Chunk(Columns{std::move(column)}, values.size());
}

void expectSetSizeLimitExceeded(const std::function<void()> & body)
{
    try
    {
        body();
        ADD_FAILURE() << "Expected SET_SIZE_LIMIT_EXCEEDED";
    }
    catch (const Exception & exception)
    {
        EXPECT_EQ(exception.code(), ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
    }
}

class MergeCountingChunkInfo : public ChunkInfoCloneable<MergeCountingChunkInfo>
{
public:
    explicit MergeCountingChunkInfo(size_t & merge_calls_)
        : merge_calls(merge_calls_)
    {
    }

    [[nodiscard]] Ptr merge(const Ptr & right) const override
    {
        ++merge_calls;
        return right;
    }

private:
    size_t & merge_calls;
};

class CollectingSink : public ISink
{
public:
    explicit CollectingSink(SharedHeader header)
        : ISink(std::move(header))
    {
    }

    String getName() const override
    {
        return "CollectingSink";
    }

    Chunks chunks;

protected:
    void consume(Chunk chunk) override
    {
        chunks.push_back(std::move(chunk));
    }
};

struct ConnectedDistinct
{
    SharedHeader header;
    OutputPort upstream{header};
    InputPort downstream{header};
    ExternalDistinctTransform transform;
    Processors processors;

    static constexpr UInt64 default_spill_threshold = 64 << 20;

    explicit ConnectedDistinct(
        TemporaryDataOnDiskScopePtr tmp_data, UInt64 limit_hint = 0, UInt64 threshold = default_spill_threshold,
        DistinctSetMemoryTracker::SharedCounter shared_set_bytes = nullptr, const SizeLimits & key_limits = {},
        DistinctSetMemoryTracker::SharedCounter estimated_keys = nullptr,
        const DataTypePtr & key_type = std::make_shared<DataTypeUInt64>(), RemoteStreamsBoundedness remote_streams = {})
        : header(std::make_shared<const Block>(Block{ColumnWithTypeAndName(key_type, "k")}))
        , transform(header, GroupLimitParams{.key_columns = Names{}, .limit_hint = limit_hint, .remote_streams = std::move(remote_streams)}, threshold,
            std::move(tmp_data), /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 2, /*max_block_size_rows_=*/ 2,
            /*preferred_block_bytes_=*/ DEFAULT_BLOCK_SIZE * 256, /*preserve_input_order_=*/ false,
            std::move(shared_set_bytes), key_limits, std::move(estimated_keys))
    {
        connect(upstream, transform.getInputs().front());
        connect(transform.getOutputs().front(), downstream);
        downstream.setNeeded();
    }

    /// Populate the set and consume its output before introducing memory pressure for the next chunk.
    void hashChunk(std::initializer_list<UInt64> values) { hashChunk(makeChunk(values)); }

    void hashChunk(Chunk chunk)
    {
        const size_t rows = chunk.getNumRows();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        upstream.push(std::move(chunk));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        ASSERT_TRUE(downstream.hasData());
        EXPECT_EQ(downstream.pull().getNumRows(), rows);
    }

    /// Feed a chunk to a transform that collects its input after a spill.
    void collectChunk(Chunk chunk)
    {
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        upstream.push(std::move(chunk));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        ASSERT_NO_THROW(transform.work());
    }

    BufferingToFileSink * attachRun()
    {
        IProcessor::PipelineUpdate update;
        transform.updatePipeline(update);
        EXPECT_EQ(update.to_add.size(), 1);
        auto * sink = typeid_cast<BufferingToFileSink *>(update.to_add.front().get());
        processors.splice(processors.end(), update.to_add);
        return sink;
    }

    /// Hands the finished file of the attached run to the transform, which removes its sink.
    void completeRun()
    {
        IProcessor::PipelineUpdate update;
        transform.updatePipeline(update);
        EXPECT_TRUE(update.to_add.empty());
        for (const auto & processor : update.to_remove)
            processors.remove(processor);
    }
};

void readFirstSpillRun(ExternalDistinctTransform & transform, Blocks & blocks)
{
    ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
    IProcessor::PipelineUpdate update;
    transform.updatePipeline(update);
    auto sink_it = std::ranges::find_if(update.to_add, [](const auto & processor)
    {
        return typeid_cast<BufferingToFileSink *>(processor.get());
    });
    ASSERT_NE(sink_it, update.to_add.end());
    auto & sink = assert_cast<BufferingToFileSink &>(**sink_it);
    while (true)
    {
        const auto sink_status = sink.prepare();
        if (sink_status == IProcessor::Status::Finished)
            break;
        if (sink_status == IProcessor::Status::Ready)
            sink.work();
        else
            ASSERT_EQ(sink_status, IProcessor::Status::NeedData);
        const auto status = transform.prepare();
        if (status == IProcessor::Status::Ready)
            transform.work();
        else
            ASSERT_TRUE(status == IProcessor::Status::NeedData || status == IProcessor::Status::PortFull);
    }
    /// The transform takes the finished file in its next pipeline update. Taking it here instead leaves
    /// the run unregistered, so callers inspect the file and do not drive the transform further.
    auto file = sink.releaseFile();
    auto reader = file.getReadStream();
    for (auto block = reader->read(); !block.empty(); block = reader->read())
        blocks.push_back(std::move(block));
}

class ExternalDistinctTransformTest : public testing::Test
{
protected:
    void SetUp() override
    {
        /// These tests switch states of a few keys to external mode to exercise the spill mechanics, which the
        /// spill floor would keep hashing.
        FailPointInjection::enableFailPoint("external_group_limit_skip_spill_floor");
        disk = createDisk("external_distinct");
        tmp_data = std::make_shared<TemporaryDataOnDiskScope>(
            TemporaryDataOnDiskSettings{}, std::make_shared<SingleDiskVolume>("temporary", disk));
    }

    void TearDown() override
    {
        tmp_data.reset();
        destroyDisk(disk);
        FailPointInjection::disableFailPoint("external_group_limit_skip_spill_floor");
    }

    /// Track query allocations independently of the thread running the test suite.
    void withQueryThread(const std::function<void()> & body)
    {
        MemoryTracker query{&total_memory_tracker, VariableContext::Process, false};
        std::thread([&]
        {
            ThreadStatus thread_status;
            thread_status.memory_tracker.setParent(&query);
            thread_status.untracked_memory_limit = 0;
            body();
        }).join();
    }

    DiskPtr disk;
    TemporaryDataOnDiskScopePtr tmp_data;
};

}

TEST_F(ExternalDistinctTransformTest, SchedulerSpillsTailAfterEOF)
{
    withQueryThread([&]
    {
        ConnectedDistinct connected(tmp_data, /*limit_hint=*/ 0, /*threshold=*/ 0);
        auto & transform = connected.transform;
        auto * spillable = transform.getSpillables().front();
        ASSERT_NO_FATAL_FAILURE(connected.hashChunk({1, 2}));

        /// Only an explicit scheduler request can enter external mode with the threshold disabled. It writes the
        /// seen runs synchronously, so their files need no pipeline update.
        ASSERT_GT(spillable->spill(1), 0);
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        connected.upstream.push(makeChunk({2, 3, 4, 4}));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        const auto resident_bytes = spillable->getMemoryStats().spillable_memory_bytes;
        ASSERT_GT(resident_bytes, 0);

        /// EOF moves the pending input into the tail before the next execution job can claim a spill.
        connected.upstream.finish();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        EXPECT_EQ(spillable->getMemoryStats().spillable_memory_bytes, resident_bytes);
        ASSERT_GT(spillable->spill(resident_bytes), 0);
        EXPECT_EQ(spillable->getMemoryStats().spillable_memory_bytes, 0);
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
    });
}

TEST_F(ExternalDistinctTransformTest, SchedulerSpillsOnlyOverRemoteStreamsThatEnd)
{
    enum class Report
    {
        Bounded,
        Unbounded,
        UnboundedThenEnded,
    };
    for (const auto report : {Report::Bounded, Report::Unbounded, Report::UnboundedThenEnded})
    {
        SCOPED_TRACE(::testing::Message() << "report=" << static_cast<int>(report));
        withQueryThread([&]
        {
            const auto stream = std::make_shared<RemoteStreamBoundedness>();
            ConnectedDistinct connected(tmp_data, /*limit_hint=*/ 0, /*threshold=*/ 0, /*shared_set_bytes=*/ nullptr,
                /*key_limits=*/ {}, /*estimated_keys=*/ nullptr, std::make_shared<DataTypeUInt64>(), {stream});
            auto & transform = connected.transform;
            auto * spillable = transform.getSpillables().front();
            ASSERT_NO_FATAL_FAILURE(connected.hashChunk({1, 2}));

            /// Nothing can spill before the remote stream reports whether it ends.
            EXPECT_EQ(spillable->getMemoryStats().spillable_memory_bytes, 0);
            EXPECT_EQ(spillable->spill(1), 0);

            stream->report(report != Report::Bounded);
            if (report != Report::Bounded)
            {
                EXPECT_EQ(spillable->getMemoryStats().spillable_memory_bytes, 0);
                EXPECT_EQ(spillable->spill(1), 0);
                if (report == Report::Unbounded)
                    return;
                /// The end of the source overrides the earlier report that the stream may not end.
                stream->reportEnd();
            }
            ASSERT_GT(spillable->spill(1), 0);
            ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
            connected.attachRun();
        });
    }
}

TEST_F(ExternalDistinctTransformTest, SpillCompletionIsIndependentOfResultBackpressure)
{
    withQueryThread([&]
    {
        ConnectedDistinct connected(tmp_data);
        auto & transform = connected.transform;
        auto & downstream = connected.downstream;
        ASSERT_NO_FATAL_FAILURE(connected.hashChunk({1, 2, 3, 4, 5, 6}));
        connected.upstream.push(makeChunk({5, 7, 8, 9}));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        downstream.setNotNeeded();
        /// Another operator consumes half the threshold. Its remaining budget cannot fit hashing
        /// and spill workspace, although current query memory is still below the threshold.
        std::ignore = CurrentMemoryTracker::alloc(ConnectedDistinct::default_spill_threshold / 2);
        SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(ConnectedDistinct::default_spill_threshold / 2));
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
        auto * seen = connected.attachRun();
        ASSERT_TRUE(seen);
        auto & seen_sink = *seen;
        ASSERT_EQ(seen_sink.prepare(), IProcessor::Status::Ready);
        seen_sink.work();
        ASSERT_EQ(seen_sink.prepare(), IProcessor::Status::NeedData);

        /// The three two-row seen chunks drain while result output is blocked.
        for (size_t i = 0; i < 3; ++i)
        {
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            transform.work();
            ASSERT_EQ(seen_sink.prepare(), IProcessor::Status::Ready);
            seen_sink.work();
            ASSERT_EQ(seen_sink.prepare(), IProcessor::Status::NeedData);
            EXPECT_FALSE(downstream.hasData());
        }

        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        ASSERT_EQ(seen_sink.prepare(), IProcessor::Status::Ready);
        EXPECT_EQ(transform.prepare(), IProcessor::Status::NeedData);

        /// Finalizing the file releases the seen-run dependency, even with output still blocked.
        seen_sink.work();
        ASSERT_EQ(seen_sink.prepare(), IProcessor::Status::Finished);
        ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
        connected.completeRun();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        EXPECT_EQ(transform.prepare(), IProcessor::Status::PortFull);

        downstream.setNeeded();
        /// The chunk rejected before insertion remains available after the seen groups are extracted.
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        EXPECT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        EXPECT_TRUE(connected.upstream.isNeeded());
    });
}

TEST_F(ExternalDistinctTransformTest, InputRunFinishesBeforeCollectionResumes)
{
    withQueryThread([&]
    {
        ConnectedDistinct connected(tmp_data, /*limit_hint=*/ 0, /*threshold=*/ 1);
        auto & transform = connected.transform;
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        connected.upstream.push(makeChunk({5, 7, 8, 9}));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        /// An empty set needs no seen run. The rejected chunk starts the first input run.
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
        auto * input = connected.attachRun();
        ASSERT_TRUE(input);
        auto & input_sink = *input;
        ASSERT_EQ(input_sink.prepare(), IProcessor::Status::Ready);
        input_sink.work();
        ASSERT_EQ(input_sink.prepare(), IProcessor::Status::NeedData);
        for (size_t i = 0; i < 2; ++i)
        {
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            transform.work();
            ASSERT_EQ(input_sink.prepare(), IProcessor::Status::Ready);
            input_sink.work();
            ASSERT_EQ(input_sink.prepare(), IProcessor::Status::NeedData);
        }

        /// Finalization releases the writer's buffers before the next run can accumulate input.
        EXPECT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        EXPECT_FALSE(connected.upstream.isNeeded());
        ASSERT_EQ(input_sink.prepare(), IProcessor::Status::Ready);
        input_sink.work();
        EXPECT_EQ(input_sink.prepare(), IProcessor::Status::Finished);
        ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
        connected.completeRun();
        EXPECT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        EXPECT_TRUE(connected.upstream.isNeeded());
    });
}

TEST_F(ExternalDistinctTransformTest, LimitRetainsPendingResultUntilOutputIsReady)
{
    withQueryThread([&]
    {
        ConnectedDistinct connected(tmp_data, /*limit_hint=*/ 1);
        auto & transform = connected.transform;
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        connected.upstream.push(makeChunk({1, 2}));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        connected.downstream.setNotNeeded();
        transform.work();
        EXPECT_EQ(transform.prepare(), IProcessor::Status::PortFull);

        connected.downstream.setNeeded();
        EXPECT_EQ(transform.prepare(), IProcessor::Status::Finished);
        EXPECT_TRUE(connected.upstream.isFinished());
        ASSERT_TRUE(connected.downstream.hasData());
        EXPECT_EQ(connected.downstream.pull().getNumRows(), 2);
        EXPECT_TRUE(connected.downstream.isFinished());
    });
}

TEST_F(ExternalDistinctTransformTest, DownstreamClosureTerminatesRunDependencies)
{
    withQueryThread([&]
    {
        for (bool connect_run : {false, true})
        {
            ConnectedDistinct connected(tmp_data);
            auto & transform = connected.transform;
            ASSERT_NO_FATAL_FAILURE(connected.hashChunk({1, 2, 3}));
            connected.upstream.push(makeChunk({1}));
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            std::ignore = CurrentMemoryTracker::alloc(ConnectedDistinct::default_spill_threshold);
            SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(ConnectedDistinct::default_spill_threshold));
            transform.work();
            ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
            if (connect_run)
                connected.attachRun();

            connected.downstream.close();
            EXPECT_EQ(transform.prepare(), IProcessor::Status::Finished);
            for (const auto & output : transform.getOutputs())
                EXPECT_TRUE(output.isFinished());
            for (const auto & input : transform.getInputs())
                EXPECT_TRUE(input.isFinished());
        }
    });
}

#ifndef DEBUG_OR_SANITIZER_BUILD

/// `LOGICAL_ERROR` aborts during construction in Debug and sanitizer builds. Release enforces the
/// completion protocol with an exception that the caller can observe.
TEST_F(ExternalDistinctTransformTest, CompletionPortRejectsData)
{
    withQueryThread([&]
    {
        ConnectedDistinct connected(tmp_data);
        auto & transform = connected.transform;
        ASSERT_NO_FATAL_FAILURE(connected.hashChunk({1}));
        connected.upstream.push(makeChunk({1}));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        std::ignore = CurrentMemoryTracker::alloc(ConnectedDistinct::default_spill_threshold);
        SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(ConnectedDistinct::default_spill_threshold));
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
        auto * sink = connected.attachRun();
        ASSERT_TRUE(sink);
        ASSERT_EQ(sink->prepare(), IProcessor::Status::Ready);
        sink->work();
        ASSERT_EQ(sink->prepare(), IProcessor::Status::NeedData);
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        ASSERT_EQ(sink->prepare(), IProcessor::Status::Ready);
        sink->work();
        ASSERT_EQ(sink->prepare(), IProcessor::Status::NeedData);
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);

        /// Completion is signaled by closing the port, never by sending a chunk with an empty header.
        sink->getCompletionPort().push(Chunk{});
        try
        {
            transform.prepare();
            FAIL() << "Expected an exception for data on the completion port";
        }
        catch (const Exception & exception)
        {
            EXPECT_EQ(exception.code(), ErrorCodes::LOGICAL_ERROR);
        }
    });
}

#endif

TEST_F(ExternalDistinctTransformTest, SpillsBeforeLowCardinalityBitmapAllocation)
{
    MemoryTracker query{&total_memory_tracker, VariableContext::Process, false};
    std::thread([&]
    {
        ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&query);
        thread_status.untracked_memory_limit = 0;
        const auto type = std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>());
        const auto header = std::make_shared<const Block>(Block{ColumnWithTypeAndName(type, "k")});
        constexpr size_t dictionary_size = 200000;
        auto column = type->createColumn();
        for (size_t i = 0; i < dictionary_size; ++i)
            column->insert(Field(std::to_string(i)));
        auto input = column->cut(0, 3);
        column.reset();
        ASSERT_GE(assert_cast<const ColumnLowCardinality &>(*input).getDictionary().size(), dictionary_size);
        const UInt64 threshold = query.get() + 128 * 1024;
        ExternalDistinctTransform transform(header, GroupLimitParams{.key_columns = Names{}},
            threshold, tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 2,
            /*max_block_size_rows_=*/ 3, /*preferred_block_bytes_=*/ DEFAULT_BLOCK_SIZE * 256,
            /*preserve_input_order_=*/ false);
        OutputPort upstream{header};
        InputPort downstream{header};
        connect(upstream, transform.getInputs().front());
        connect(transform.getOutputs().front(), downstream);
        downstream.setNeeded();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        upstream.push(Chunk({std::move(input)}, 3));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);

        /// Spilling must start before allocating a bitmap for the dictionary retained by these
        /// three rows.
        ASSERT_NO_THROW(transform.work());
        EXPECT_FALSE(downstream.hasData());
        EXPECT_EQ(transform.prepare(), IProcessor::Status::Ready);

        /// The unconsumed input is collected into an input run without constructing the LC bitmap.
        ASSERT_NO_THROW(transform.work());
        EXPECT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
    }).join();
}

TEST_F(ExternalDistinctTransformTest, SpillsBeforeFilteringWithSpareTableCapacity)
{
    MemoryTracker query{&total_memory_tracker, VariableContext::Process, false};
    std::thread([&]
    {
        ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&query);
        thread_status.untracked_memory_limit = 0;
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(std::make_shared<DataTypeUInt64>(), "k"),
            ColumnWithTypeAndName(std::make_shared<DataTypeString>(), "payload")});
        constexpr size_t num_rows = 8;
        auto value = ColumnString::create();
        value->insert(Field(String(1 << 20, 'x')));
        ColumnPtr constant = ColumnConst::create(std::move(value), num_rows);
        const Columns payloads{
            constant->convertToFullColumnIfConst(),
            constant,
            ColumnReplicated::create(assert_cast<const ColumnConst &>(*constant).getDataColumnPtr(),
                ColumnUInt8::create(num_rows, UInt8(0)))};
        for (const auto & payload : payloads)
        {
            SCOPED_TRACE(payload->getName());
            auto input = makeChunk({1, 2, 3, 4, 5, 6, 7, 7});
            input.addColumn(payload);
            size_t materialization_bytes = 0;
            size_t filtering_bytes = 0;
            {
                auto prepared = input.clone();
                materializeChunk(prepared);
                filtering_bytes = prepared.allocatedBytes();
                if (prepared.getColumns()[1] != payload)
                    materialization_bytes = prepared.getColumns()[1]->allocatedBytes();
            }
            /// The table needs no growth, but filtering would copy most of the wide payload.
            const UInt64 threshold = query.get() + materialization_bytes + filtering_bytes / 4 + 65536;
            ExternalDistinctTransform transform(header, GroupLimitParams{.key_columns = Names{"k"}},
                threshold, tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 2,
                /*max_block_size_rows_=*/ 2, /*preferred_block_bytes_=*/ DEFAULT_BLOCK_SIZE * 256,
                /*preserve_input_order_=*/ false);
            OutputPort upstream{header};
            InputPort downstream{header};
            connect(upstream, transform.getInputs().front());
            connect(transform.getOutputs().front(), downstream);
            downstream.setNeeded();
            ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
            upstream.push(std::move(input));
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            ASSERT_NO_THROW(transform.work());
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            EXPECT_FALSE(downstream.hasData());

            /// The unconsumed input is collected into an input run after switching to spilling.
            ASSERT_NO_THROW(transform.work());
            EXPECT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
        }
    }).join();
}

TEST_F(ExternalDistinctTransformTest, SpillingReleasesOnlyItsOwnSetMemory)
{
    withQueryThread([&]
    {
        auto shared_set_bytes = std::make_shared<std::atomic<UInt64>>(0);
        ConnectedDistinct first(tmp_data, 0, ConnectedDistinct::default_spill_threshold, shared_set_bytes);
        ConnectedDistinct second(tmp_data, 0, ConnectedDistinct::default_spill_threshold, shared_set_bytes);
        ASSERT_NO_FATAL_FAILURE(second.hashChunk({10, 11}));
        const auto second_bytes = shared_set_bytes->load();
        ASSERT_GT(second_bytes, 0);
        ASSERT_NO_FATAL_FAILURE(first.hashChunk({1, 2, 3, 4, 5, 6}));
        ASSERT_GT(shared_set_bytes->load(), second_bytes);

        first.upstream.push(makeChunk({5, 7, 8}));
        ASSERT_EQ(first.transform.prepare(), IProcessor::Status::Ready);
        std::ignore = CurrentMemoryTracker::alloc(ConnectedDistinct::default_spill_threshold / 2);
        SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(ConnectedDistinct::default_spill_threshold / 2));
        first.transform.work();
        ASSERT_EQ(first.transform.prepare(), IProcessor::Status::UpdatePipeline);
        /// Extracted seen-group columns own the keys, so only the other stream's set remains counted.
        EXPECT_EQ(shared_set_bytes->load(), second_bytes);
        ASSERT_TRUE(first.attachRun());
        first.downstream.close();
        EXPECT_EQ(first.transform.prepare(), IProcessor::Status::Finished);
    });
}

TEST_F(ExternalDistinctTransformTest, GlobalLimitsCombineHashingAndSpilledStreams)
{
    withQueryThread([&]
    {
        for (auto mode : {OverflowMode::THROW, OverflowMode::BREAK})
        {
            for (UInt64 row_limit : {5, 8})
            {
                SCOPED_TRACE(::testing::Message() << "mode=" << static_cast<int>(mode) << ", row_limit=" << row_limit);
                const auto header = std::make_shared<const Block>(
                    Block{ColumnWithTypeAndName(std::make_shared<DataTypeUInt64>(), "k")});
                auto shared_set_bytes = std::make_shared<std::atomic<UInt64>>(0);
                Pipes pipes;
                for (UInt64 stream : {0, 1})
                {
                    const auto base = stream * 10;
                    Chunks chunks;
                    chunks.push_back(makeChunk({base, base + 1, base}));
                    chunks.push_back(makeChunk({base + 1, base + 2, base + 3}));
                    Pipe pipe(std::make_shared<SourceFromChunks>(header, std::move(chunks)));
                    /// One stream spills immediately, while the other emits its keys during hashing.
                    const auto threshold = stream == 0 ? 1 : ConnectedDistinct::default_spill_threshold;
                    pipe.addTransform(std::make_shared<ExternalDistinctTransform>(
                        header, GroupLimitParams{.key_columns = Names{}}, threshold, tmp_data, /*min_free_disk_space_=*/ 0,
                        /*max_external_merge_fan_in_=*/ 0, /*max_block_size_rows_=*/ 2, DEFAULT_BLOCK_SIZE * 256,
                        /*preserve_input_order_=*/ false, shared_set_bytes));
                    pipes.push_back(std::move(pipe));
                }
                auto pipe = Pipe::unitePipes(std::move(pipes));
                pipe.addTransform(std::make_shared<DistinctLimitsCheckingTransform>(header, SizeLimits(row_limit, 0, mode), 2));
                pipe.resize(1);
                QueryPipeline pipeline(std::move(pipe));
                PullingPipelineExecutor executor(pipeline);
                std::set<UInt64> keys;
                size_t rows = 0;
                auto read = [&]
                {
                    Block block;
                    while (executor.pull(block))
                    {
                        rows += block.rows();
                        const auto & column = assert_cast<const ColumnUInt64 &>(*block.getByPosition(0).column);
                        for (size_t i = 0; i < block.rows(); ++i)
                            keys.insert(column.getElement(i));
                    }
                };
                if (mode == OverflowMode::THROW && row_limit == 5)
                    EXPECT_THROW(read(), Exception);
                else
                {
                    ASSERT_NO_THROW(read());
                    EXPECT_EQ(rows, keys.size());
                    if (row_limit == 8)
                        EXPECT_EQ(keys, (std::set<UInt64>{0, 1, 2, 3, 10, 11, 12, 13}));
                    else
                    {
                        EXPECT_GE(rows, 5);
                        EXPECT_LE(rows, 8);
                    }
                }
            }
        }
    });
}

TEST_F(ExternalDistinctTransformTest, EstimatedRowLimitCountsSeenKeysOnce)
{
    withQueryThread([&]
    {
        struct KeyCase
        {
            DataTypePtr type;
            Chunk (*make)(std::initializer_list<UInt64>);
            OverflowMode mode;
        };
        const auto u64 = std::make_shared<DataTypeUInt64>();
        for (const auto & key_case : {
            KeyCase{u64, makeChunk, OverflowMode::THROW},
            KeyCase{u64, makeChunk, OverflowMode::BREAK},
            KeyCase{std::make_shared<DataTypeArray>(u64), makeArrayChunk, OverflowMode::THROW}})
        {
            const bool throws = key_case.mode == OverflowMode::THROW;
            SCOPED_TRACE(::testing::Message() << "key=" << key_case.type->getName() << ", throw=" << throws);
            /// 'throw' accepts four keys, 'break' stops at five: the six keys below cross either limit.
            ConnectedDistinct connected(tmp_data, /*limit_hint=*/ 0, /*threshold=*/ 0, /*shared_set_bytes=*/ nullptr,
                SizeLimits(throws ? 4 : 5, 0, key_case.mode), std::make_shared<std::atomic<UInt64>>(0), key_case.type);
            auto & transform = connected.transform;
            ASSERT_NO_FATAL_FAILURE(connected.hashChunk(key_case.make({1, 2, 3})));
            ASSERT_GT(transform.getSpillables().front()->spill(1), 0);

            /// The seen keys read again after the spill count once.
            for (size_t i = 0; i < 5; ++i)
                ASSERT_NO_FATAL_FAILURE(connected.collectChunk(key_case.make({1, 2, 3})));
            ASSERT_NO_FATAL_FAILURE(connected.collectChunk(key_case.make({4})));
            EXPECT_EQ(transform.prepare(), IProcessor::Status::NeedData);

            connected.upstream.push(key_case.make({5, 6}));
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            if (throws)
                expectSetSizeLimitExceeded([&] { transform.work(); });
            else
            {
                transform.work();
                EXPECT_FALSE(connected.upstream.isFinished());
                EXPECT_EQ(transform.prepare(), IProcessor::Status::Ready);
                EXPECT_TRUE(connected.upstream.isFinished());
            }
        }

        /// `-0.` read after the spill is the key `0.` of the set; the next new key exceeds the limit.
        {
            ConnectedDistinct connected(tmp_data, /*limit_hint=*/ 0, /*threshold=*/ 0, /*shared_set_bytes=*/ nullptr,
                SizeLimits(3, 0, OverflowMode::THROW), std::make_shared<std::atomic<UInt64>>(0),
                std::make_shared<DataTypeFloat64>());
            auto & transform = connected.transform;
            ASSERT_NO_FATAL_FAILURE(connected.hashChunk(makeFloatChunk({0., 1., 2.})));
            ASSERT_GT(transform.getSpillables().front()->spill(1), 0);
            ASSERT_NO_FATAL_FAILURE(connected.collectChunk(makeFloatChunk({-0., 1., 2.})));
            EXPECT_EQ(transform.prepare(), IProcessor::Status::NeedData);
            connected.upstream.push(makeFloatChunk({3.}));
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            expectSetSizeLimitExceeded([&] { transform.work(); });
        }

        /// A spill before hashing: 'break' stops reading after the first chunk that reaches the limit, as in memory.
        for (const UInt64 limit : {1, 2})
        {
            SCOPED_TRACE(::testing::Message() << "break limit=" << limit);
            ConnectedDistinct connected(tmp_data, /*limit_hint=*/ 0, /*threshold=*/ 1, /*shared_set_bytes=*/ nullptr,
                SizeLimits(limit, 0, OverflowMode::BREAK), std::make_shared<std::atomic<UInt64>>(0));
            auto & transform = connected.transform;
            ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
            connected.upstream.push(makeChunk({7}));
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            transform.work();
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            transform.work();
            ASSERT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
            auto * sink = connected.attachRun();
            ASSERT_TRUE(sink);
            for (size_t i = 0; i < 16 && !connected.upstream.isFinished(); ++i)
            {
                if (sink && sink->prepare() == IProcessor::Status::Ready)
                    sink->work();
                const auto status = transform.prepare();
                if (status == IProcessor::Status::Ready)
                    transform.work();
                else if (status == IProcessor::Status::UpdatePipeline)
                {
                    /// The transform takes the finished file and removes its sink.
                    connected.completeRun();
                    sink = nullptr;
                }
            }
            EXPECT_EQ(connected.upstream.isFinished(), limit == 1);
        }
    });
}

TEST_F(ExternalDistinctTransformTest, SharedEstimateCountsHashingPartitions)
{
    withQueryThread([&]
    {
        for (const bool exceed : {false, true})
        {
            SCOPED_TRACE(::testing::Message() << "exceed=" << exceed);
            const SizeLimits limits(4, 0, OverflowMode::THROW);
            auto estimated_keys = std::make_shared<std::atomic<UInt64>>(0);
            /// One partition keeps its keys in memory and receives nothing more; the other spills before hashing.
            ConnectedDistinct hashing(tmp_data, /*limit_hint=*/ 0, ConnectedDistinct::default_spill_threshold,
                /*shared_set_bytes=*/ nullptr, limits, estimated_keys);
            ConnectedDistinct spilled(tmp_data, /*limit_hint=*/ 0, /*threshold=*/ 1, /*shared_set_bytes=*/ nullptr,
                limits, estimated_keys);
            ASSERT_NO_FATAL_FAILURE(hashing.hashChunk({1, 2, 3}));

            auto & transform = spilled.transform;
            ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
            spilled.upstream.push(exceed ? makeChunk({10, 11}) : makeChunk({10}));
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            transform.work();
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            if (exceed)
                expectSetSizeLimitExceeded([&] { transform.work(); });
            else
                EXPECT_NO_THROW(transform.work());
        }
    });
}

TEST_F(ExternalDistinctTransformTest, ReservesSeenRunMemoryAlongsideFilteredOutput)
{
    MemoryTracker query{&total_memory_tracker, VariableContext::Process, false};
    std::thread([&]
    {
        ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&query);
        thread_status.untracked_memory_limit = 0;
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(std::make_shared<DataTypeUInt64>(), "k"),
            ColumnWithTypeAndName(std::make_shared<DataTypeString>(), "payload")});
        constexpr UInt64 threshold = 256 << 20;
        ExternalDistinctTransform transform(header, GroupLimitParams{.key_columns = Names{"k"}},
            threshold, tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 0,
            /*max_block_size_rows_=*/ 8, /*preferred_block_bytes_=*/ DEFAULT_BLOCK_SIZE * 256,
            /*preserve_input_order_=*/ false);
        OutputPort upstream{header};
        InputPort downstream{header};
        connect(upstream, transform.getInputs().front());
        connect(transform.getOutputs().front(), downstream);
        downstream.setNeeded();

        /// Retain a key so switching to spilling must prepare a seen run.
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        auto first = makeChunk({0});
        auto first_payload = ColumnString::create();
        first_payload->insertDefault();
        first.addColumn(std::move(first_payload));
        upstream.push(std::move(first));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        ASSERT_TRUE(downstream.hasData());
        EXPECT_EQ(downstream.pull().getNumRows(), 1);
        downstream.setNeeded();

        auto input = makeChunk({1, 2, 3, 4, 5, 6, 7, 7});
        auto payload = ColumnString::create();
        payload->insertMany(Field(String(4 << 20, 'x')), input.getNumRows());
        /// Keep the original payload alive independently of the transform. Filtering the duplicate
        /// row allocates output columns without releasing this shared input storage.
        ColumnPtr shared_payload = std::move(payload);
        input.addColumn(shared_payload);
        const size_t input_bytes = input.allocatedBytes();
        upstream.push(std::move(input));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);

        /// Either the filtering copy or the seen-run workspace fits on its own, but the copy can stay
        /// in the pending output while the seen run starts. Reserve room for both before inserting.
        const Int64 pressure = threshold - query.get() - static_cast<Int64>(input_bytes + (16 << 20));
        ASSERT_GT(pressure, 0);
        std::ignore = CurrentMemoryTracker::alloc(pressure);
        SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(pressure));
        ASSERT_NO_THROW(transform.work());
        EXPECT_EQ(transform.prepare(), IProcessor::Status::UpdatePipeline);
        EXPECT_FALSE(downstream.hasData());
    }).join();
}

TEST_F(ExternalDistinctTransformTest, CheckedInsertionSpillsUnprocessedSuffix)
{
    withQueryThread([&]
    {
        for (const bool ordered : {false, true})
        {
            SCOPED_TRACE(ordered);
            const auto u64 = std::make_shared<DataTypeUInt64>();
            const auto header = std::make_shared<const Block>(Block{
                ColumnWithTypeAndName(u64, "k"), ColumnWithTypeAndName(u64, "payload")});
            constexpr size_t rows = 65536;
            constexpr size_t unique_keys = 32769;
            auto keys = ColumnUInt64::create(rows);
            auto payload = ColumnUInt64::create(rows);
            for (size_t row = 0; row < rows; ++row)
            {
                keys->getData()[row] = unique_keys - 1 - row % unique_keys;
                payload->getData()[row] = row;
            }
            Chunk input(Columns{std::move(keys), std::move(payload)}, rows);
            /// Keep the source columns shared while the transform filters and cuts its input.
            auto shared_input = input.clone();
            Chunks chunks;
            chunks.push_back(std::move(input));
            auto source = std::make_shared<SourceFromChunks>(header, std::move(chunks));
            constexpr UInt64 threshold = 256 << 20;
            auto transform = std::make_shared<ExternalDistinctTransform>(header, GroupLimitParams{.key_columns = Names{"k"}},
                threshold, tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 0,
                rows, DEFAULT_BLOCK_SIZE * 256, ordered);
            connect(source->getPort(), transform->getInputs().front());
            auto * output_port = &transform->getOutputs().front();
            auto processors = std::make_shared<Processors>();
            processors->emplace_back(std::move(source));
            processors->emplace_back(std::move(transform));
            QueryPipeline pipeline(QueryPlanResourceHolder{}, processors, output_port);
            PullingPipelineExecutor executor(pipeline);

            /// The full-chunk growth cannot fit, but checked insertion can emit a prefix before the
            /// next table growth forces its suffix into input runs.
            const Int64 pressure = threshold - getCurrentQueryMemoryUsage() - (43 << 20);
            ASSERT_GT(pressure, 0);
            std::ignore = CurrentMemoryTracker::alloc(pressure);
            SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(pressure));
            Block block;
            size_t output_rows = 0;
            std::vector<bool> seen(unique_keys);
            while (executor.pull(block))
            {
                if (output_rows == 0)
                {
                    EXPECT_GT(block.rows(), 0);
                    EXPECT_LT(block.rows(), unique_keys);
                }
                for (size_t row = 0; row < block.rows(); ++row)
                {
                    const auto key = block.getByPosition(0).column->getUInt(row);
                    const auto value = block.getByPosition(1).column->getUInt(row);
                    ASSERT_LT(key, unique_keys);
                    EXPECT_FALSE(seen[key]);
                    seen[key] = true;
                    EXPECT_EQ(value, unique_keys - 1 - key);
                    if (ordered)
                        EXPECT_EQ(key, unique_keys - 1 - output_rows);
                    ++output_rows;
                }
            }
            EXPECT_EQ(output_rows, unique_keys);
        }
    });
}

TEST_F(ExternalDistinctTransformTest, OrderRestorationLimitsRowsAfterHashingPrefix)
{
    withQueryThread([&]
    {
        const auto u64 = std::make_shared<DataTypeUInt64>();
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(u64, "k"), ColumnWithTypeAndName(u64, "payload")});
        constexpr size_t rows = 65536;
        constexpr size_t unique_keys = 49153;
        constexpr size_t limit_hint = 40000;
        auto keys = ColumnUInt64::create(rows);
        auto payload = ColumnUInt64::create(rows);
        for (size_t row = 0; row < rows; ++row)
        {
            keys->getData()[row] = unique_keys - 1 - row % unique_keys;
            payload->getData()[row] = row;
        }
        Chunk input(Columns{std::move(keys), std::move(payload)}, rows);
        /// Retain upstream ownership while checked insertion filters the prefix and cuts its suffix.
        auto shared_input = input.clone();
        Chunks chunks;
        chunks.push_back(std::move(input));
        auto source = std::make_shared<SourceFromChunks>(header, std::move(chunks));
        constexpr UInt64 threshold = 256 << 20;
        auto transform = std::make_shared<ExternalDistinctTransform>(header,
            GroupLimitParams{.key_columns = Names{"k"}, .limit_hint = limit_hint}, threshold, tmp_data,
            /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 0,
            rows, DEFAULT_BLOCK_SIZE * 256, /*preserve_input_order_=*/ true);
        connect(source->getPort(), transform->getInputs().front());
        auto * output_port = &transform->getOutputs().front();
        auto processors = std::make_shared<Processors>();
        processors->emplace_back(std::move(source));
        processors->emplace_back(std::move(transform));
        QueryPipeline pipeline(QueryPlanResourceHolder{}, processors, output_port);
        PullingPipelineExecutor executor(pipeline);

        /// Checked insertion emits a prefix before table growth forces spilling. Order restoration
        /// must account for that prefix when retaining the remaining rows under the limit hint.
        const Int64 pressure = threshold - getCurrentQueryMemoryUsage() - (43 << 20);
        ASSERT_GT(pressure, 0);
        std::ignore = CurrentMemoryTracker::alloc(pressure);
        SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(pressure));
        Block block;
        size_t output_rows = 0;
        while (executor.pull(block))
        {
            if (output_rows == 0)
            {
                ASSERT_GT(block.rows(), 0);
                ASSERT_LT(block.rows(), limit_hint);
            }
            for (size_t row = 0; row < block.rows(); ++row)
            {
                EXPECT_EQ(block.getByName("k").column->getUInt(row), unique_keys - 1 - output_rows);
                EXPECT_EQ(block.getByName("payload").column->getUInt(row), output_rows);
                ++output_rows;
            }
        }
        EXPECT_EQ(output_rows, limit_hint);
    });
}

TEST_F(ExternalDistinctTransformTest, SpillFilesUseByteSizedBlocks)
{
    withQueryThread([&]
    {
        for (const bool seen : {false, true})
        for (const bool uneven : {false, true})
        for (const size_t preferred_bytes : {0, 65536})
        {
            SCOPED_TRACE(::testing::Message() << "seen=" << seen << ", uneven=" << uneven
                << ", preferred_bytes=" << preferred_bytes);
            const auto header = std::make_shared<const Block>(Block{
                ColumnWithTypeAndName(std::make_shared<DataTypeString>(), "k"),
                ColumnWithTypeAndName(std::make_shared<DataTypeUInt64>(), "payload")});
            constexpr size_t rows = 512;
            auto columns = header->cloneEmptyColumns();
            Strings expected_keys;
            for (size_t row = 0; row < rows; ++row)
            {
                auto key = std::to_string(row);
                key.resize(uneven && row % 8 == 0 ? 8192 : 1024, 'x');
                expected_keys.push_back(key);
                columns[0]->insert(key);
                columns[1]->insert(UInt64(row));
            }
            std::ranges::sort(expected_keys);
            Chunk input(std::move(columns), rows);
            constexpr size_t hashing_threshold = 128 << 20;
            ExternalDistinctTransform transform(header, GroupLimitParams{.key_columns = Names{"k"}},
                seen ? hashing_threshold : 1, tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 0,
                /*max_block_size_rows_=*/ rows, preferred_bytes, /*preserve_input_order_=*/ false);
            OutputPort upstream{header};
            InputPort downstream{header};
            connect(upstream, transform.getInputs().front());
            connect(transform.getOutputs().front(), downstream);
            downstream.setNeeded();
            ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
            upstream.push(input.clone());
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            transform.work();

            /// Seen runs contain keys already emitted during hashing. Memory used by another
            /// operator forces the next chunk to spill while the retained keys still need extraction.
            if (seen)
            {
                ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
                ASSERT_TRUE(downstream.hasData());
                ASSERT_EQ(downstream.pull().getNumRows(), rows);
                upstream.push(input.clone());
            }
            const Int64 pressure = seen ? hashing_threshold : 0;
            std::ignore = CurrentMemoryTracker::alloc(pressure);
            SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(pressure));
            ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
            transform.work();

            /// Inspect the serialized blocks themselves: reducing only final output sizes would not
            /// reduce the decoded block retained by each temporary-file reader.
            Blocks spilled_blocks;
            ASSERT_NO_FATAL_FAILURE(readFirstSpillRun(transform, spilled_blocks));
            Strings actual_keys;
            size_t blocks = 0;
            for (const auto & block : spilled_blocks)
            {
                EXPECT_LE(block.rows(), preferred_bytes ? 128 : rows);
                for (size_t row = 0; row < block.rows(); ++row)
                    actual_keys.emplace_back(block.getByName("k").column->getDataAt(row));
                ++blocks;
            }
            EXPECT_EQ(blocks, preferred_bytes ? 4 : 1);
            EXPECT_EQ(actual_keys, expected_keys);
        }
    });
}

TEST_F(ExternalDistinctTransformTest, CoalescedInputKeepsFirstPayload)
{
    withQueryThread([&]
    {
        const auto u64 = std::make_shared<DataTypeUInt64>();
        const DataTypes key_types{
            u64, std::make_shared<DataTypeNullable>(u64),
            std::make_shared<DataTypeArray>(u64), std::make_shared<DataTypeString>()};
        for (const auto & type : key_types)
        for (const bool ordered : {false, true})
        {
            SCOPED_TRACE(::testing::Message() << "type=" << type->getName() << ", ordered=" << ordered);
            const auto header = std::make_shared<const Block>(Block{
                ColumnWithTypeAndName(type, "k"), ColumnWithTypeAndName(u64, "payload")});
            /// Every 32nd `String` key is wide, so its sorting units reach their byte limit before their row
            /// limit.
            const auto make_key = [&](UInt64 key) -> Field
            {
                if (type->getTypeId() == TypeIndex::Array)
                    return Array{key};
                if (type->isNullable() && key == 0)
                    return Null{};
                if (type->getTypeId() == TypeIndex::String)
                    return std::to_string(key) + String(key % 32 == 0 ? 8192 : 8, 'x');
                return key;
            };
            constexpr size_t rows = 131071;
            constexpr size_t unique_keys = 4093;
            constexpr size_t input_rows = 127;
            constexpr Int64 threshold = 256 << 20;
            size_t metadata_merge_calls = 0;
            auto transform = std::make_shared<ExternalDistinctTransform>(
                header, GroupLimitParams{.key_columns = Names{"k"}}, threshold,
                tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 0,
                input_rows, /*preferred_block_bytes_=*/ 65536, ordered);
            auto sink = std::make_shared<CollectingSink>(header);
            connect(transform->getOutputs().front(), sink->getPort());
            auto processors = std::make_shared<Processors>();
            processors->emplace_back(transform);
            processors->emplace_back(sink);
            QueryPipeline pipeline(QueryPlanResourceHolder{}, processors, &transform->getInputs().front());
            PushingPipelineExecutor executor(pipeline);
            SCOPE_EXIT(executor.cancel());
            const auto & events = CurrentThread::getProfileEvents();
            const auto merges_before = events[ProfileEvents::ExternalDistinctMerge];
            const auto tail_rows_before = events[ProfileEvents::ExternalDistinctTailKeptRows]
                + events[ProfileEvents::ExternalDistinctTailSpilledRows];
            for (size_t begin = 0; begin < rows; begin += input_rows)
            {
                auto columns = header->cloneEmptyColumns();
                const size_t count = std::min(input_rows, rows - begin);
                for (size_t row = begin; row < begin + count; ++row)
                {
                    columns[0]->insert(make_key(unique_keys - 1 - row % unique_keys));
                    columns[1]->insert(UInt64(row));
                }
                Chunk chunk(std::move(columns), count);
                chunk.getChunkInfos().add(std::make_shared<MergeCountingChunkInfo>(metadata_merge_calls));

                /// Another operator's memory forces the first chunk to spill. It is released afterwards,
                /// so later chunks have room to coalesce into sorting units that span many chunks.
                const Int64 pressure = begin == 0 ? threshold : 0;
                std::ignore = CurrentMemoryTracker::alloc(pressure);
                SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(pressure));
                executor.push(std::move(chunk));
            }
            executor.finish();

            size_t output_rows = 0;
            std::vector<bool> seen(unique_keys);
            for (auto & chunk : sink->chunks)
            {
                const auto block = header->cloneWithColumns(chunk.detachColumns());
                for (size_t row = 0; row < block.rows(); ++row)
                {
                    const auto payload = block.getByName("payload").column->getUInt(row);
                    ASSERT_LT(payload, unique_keys);
                    EXPECT_FALSE(seen[payload]);
                    seen[payload] = true;
                    EXPECT_EQ((*block.getByName("k").column)[row], make_key(unique_keys - 1 - payload));
                    if (ordered)
                        EXPECT_EQ(payload, output_rows);
                    ++output_rows;
                }
            }
            EXPECT_EQ(output_rows, unique_keys);
            EXPECT_EQ(metadata_merge_calls, 0);
            EXPECT_EQ(events[ProfileEvents::ExternalDistinctMerge] - merges_before, 1);

            /// The threshold leaves room for every sorting unit, so no run follows the first one, and the
            /// later chunks reach the end of the input as the tail. A chunk has no repeated keys, and a
            /// sorting unit keeps one row per key, so the tail is smaller than these chunks only when its
            /// sorting units span chunks.
            const auto tail_rows = events[ProfileEvents::ExternalDistinctTailKeptRows]
                + events[ProfileEvents::ExternalDistinctTailSpilledRows] - tail_rows_before;
            EXPECT_LT(tail_rows, rows - input_rows);
        }
    });
}

TEST_F(ExternalDistinctTransformTest, SeenRunSortingKeepsSortEquivalentKeys)
{
    withQueryThread([&]
    {
        const auto header = std::make_shared<const Block>(Block{
            ColumnWithTypeAndName(std::make_shared<DataTypeFloat64>(), "k")});
        /// Hashing retains distinct NaN bit patterns. Sorting seen keys must keep every
        /// representation even when different NaNs compare equal in the sort order.
        /// `-0.` is the same key as `0.` (see `replaceNegativeZeros`), so it is dropped as a duplicate.
        const std::vector<UInt64> input_bits{0, 0x8000000000000000ULL, 0x7ff8000000000000ULL, 0x7ff8000000000001ULL};
        std::vector<UInt64> expected{0, 0x7ff8000000000000ULL, 0x7ff8000000000001ULL};
        auto keys = ColumnFloat64::create();
        for (const auto bits : input_bits)
            keys->insertValue(std::bit_cast<Float64>(bits));
        Chunk input(Columns{std::move(keys)}, input_bits.size());
        constexpr size_t threshold = 64 << 20;
        ExternalDistinctTransform transform(header, GroupLimitParams{.key_columns = Names{}}, threshold,
            tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 0, /*max_block_size_rows_=*/ 1,
            /*preferred_block_bytes_=*/ 65536, /*preserve_input_order_=*/ false);
        OutputPort upstream{header};
        InputPort downstream{header};
        connect(upstream, transform.getInputs().front());
        connect(transform.getOutputs().front(), downstream);
        downstream.setNeeded();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        upstream.push(input.clone());
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        ASSERT_TRUE(downstream.hasData());
        ASSERT_EQ(downstream.pull().getNumRows(), expected.size());
        upstream.push(std::move(input));
        std::ignore = CurrentMemoryTracker::alloc(threshold);
        SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(threshold));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        Blocks blocks;
        ASSERT_NO_FATAL_FAILURE(readFirstSpillRun(transform, blocks));
        std::vector<UInt64> actual;
        for (const auto & block : blocks)
            for (size_t row = 0; row < block.rows(); ++row)
                actual.push_back(std::bit_cast<UInt64>(block.getByName("k").column->getFloat64(row)));
        std::ranges::sort(actual);
        std::ranges::sort(expected);
        EXPECT_EQ(actual, expected);
    });
}


TEST_F(ExternalDistinctTransformTest, TailBudgetPreservesFirstPayloadAndOrder)
{
    withQueryThread([&]
    {
        struct TailCase
        {
            bool external;
            Int64 merge_headroom;
            bool spills_tail;
            bool keeps_tail;
        };

        const auto u64 = std::make_shared<DataTypeUInt64>();
        for (const auto & key_type : DataTypes{u64, std::make_shared<DataTypeArray>(u64)})
        for (const bool ordered : {false, true})
        for (const auto & test_case : {
            TailCase{false, 0, false, false},
            TailCase{true, 32 << 20, false, true},
            TailCase{true, 0, true, true},
            TailCase{true, -(32 << 20), true, false}})
        {
            SCOPED_TRACE(::testing::Message() << "key=" << key_type->getName()
                << ", ordered=" << ordered << ", external=" << test_case.external
                << ", merge_headroom=" << test_case.merge_headroom);
            const auto header = std::make_shared<const Block>(Block{
                ColumnWithTypeAndName(key_type, "k"), ColumnWithTypeAndName(u64, "payload"),
                ColumnWithTypeAndName(std::make_shared<DataTypeFixedString>(128), "padding")});
            constexpr size_t rows = 40960;
            constexpr size_t unique_keys = 16381;
            constexpr size_t block_rows = 1024;
            constexpr Int64 threshold = 128 << 20;
            auto transform = std::make_shared<ExternalDistinctTransform>(
                header, GroupLimitParams{.key_columns = Names{"k"}}, threshold,
                tmp_data, /*min_free_disk_space_=*/ 0, /*max_external_merge_fan_in_=*/ 0,
                block_rows, /*preferred_block_bytes_=*/ 65536, ordered);
            auto sink = std::make_shared<CollectingSink>(header);
            connect(transform->getOutputs().front(), sink->getPort());
            auto processors = std::make_shared<Processors>();
            processors->emplace_back(transform);
            processors->emplace_back(sink);
            QueryPipeline pipeline(QueryPlanResourceHolder{}, processors, &transform->getInputs().front());

            /// Account for another operator's memory to force external processing from the first
            /// chunk. The remaining input is smaller than the run-size floor, leaving a tail at EOF.
            Int64 pressure = test_case.external ? threshold : 0;
            std::ignore = CurrentMemoryTracker::alloc(pressure);
            SCOPE_EXIT(std::ignore = CurrentMemoryTracker::free(pressure));
            PushingPipelineExecutor executor(pipeline);
            SCOPE_EXIT(executor.cancel());
            const auto & events = CurrentThread::getProfileEvents();
            const auto spills_before = events[ProfileEvents::ExternalDistinctTailSpilledRows];
            const auto kept_before = events[ProfileEvents::ExternalDistinctTailKeptRows];
            const auto merges_before = events[ProfileEvents::ExternalDistinctMerge];
            for (size_t begin = 0; begin < rows; begin += block_rows)
            {
                auto columns = header->cloneEmptyColumns();
                for (size_t row = begin; row < begin + block_rows; ++row)
                {
                    const UInt64 key = row % unique_keys;
                    columns[0]->insert(key_type->getTypeId() == TypeIndex::Array ? Field(Array{key}) : Field(key));
                    columns[1]->insert(UInt64(row));
                    columns[2]->insert(String(128, 'x'));
                }
                executor.push(Chunk(std::move(columns), block_rows));
            }

            /// Set the headroom relative to actual tracked usage before closing the input. Room for
            /// all readers keeps the tail; no headroom requires a prefix to pay for them; usage well
            /// above the threshold requires the whole tail. Existing allocations therefore do not
            /// determine which path the test exercises.
            std::ignore = CurrentMemoryTracker::free(pressure);
            pressure = 0;
            if (test_case.external)
            {
                pressure = threshold - getCurrentQueryMemoryUsage() - test_case.merge_headroom;
                ASSERT_GT(pressure, 0);
                std::ignore = CurrentMemoryTracker::alloc(pressure);
            }
            executor.finish();

            size_t output_rows = 0;
            std::vector<bool> seen(unique_keys);
            for (auto & chunk : sink->chunks)
            {
                const auto block = header->cloneWithColumns(chunk.detachColumns());
                for (size_t row = 0; row < block.rows(); ++row)
                {
                    const UInt64 payload = block.getByName("payload").column->getUInt(row);
                    ASSERT_LT(payload, unique_keys);
                    EXPECT_EQ((*block.getByName("k").column)[row],
                        key_type->getTypeId() == TypeIndex::Array ? Field(Array{payload}) : Field(payload));
                    EXPECT_FALSE(seen[payload]);
                    seen[payload] = true;
                    EXPECT_EQ(block.getByName("padding").column->getDataAt(row), String(128, 'x'));
                    if (ordered)
                        EXPECT_EQ(payload, output_rows);
                    ++output_rows;
                }
            }
            EXPECT_EQ(output_rows, unique_keys);
            EXPECT_EQ(events[ProfileEvents::ExternalDistinctMerge] - merges_before, test_case.external);
            EXPECT_EQ(events[ProfileEvents::ExternalDistinctTailSpilledRows] > spills_before, test_case.spills_tail);
            EXPECT_EQ(events[ProfileEvents::ExternalDistinctTailKeptRows] > kept_before, test_case.keeps_tail);
        }
    });
}

TEST_F(ExternalDistinctTransformTest, ForwardsRowlessMarkerChunksBeforeSpilling)
{
    withQueryThread([&]
    {
        ConnectedDistinct connected(tmp_data);
        auto & transform = connected.transform;
        auto & downstream = connected.downstream;
        ASSERT_NO_FATAL_FAILURE(connected.hashChunk({1, 2}));

        /// A rowless chunk with a `ChunkInfo` is a marker for the consumer, such as a watermark of a
        /// streaming read. It must reach the output in its place among the hashing results.
        size_t merge_calls = 0;
        Chunk marker(connected.header->cloneEmptyColumns(), 0);
        marker.getChunkInfos().add(std::make_shared<MergeCountingChunkInfo>(merge_calls));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        connected.upstream.push(std::move(marker));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        ASSERT_TRUE(downstream.hasData());
        auto forwarded = downstream.pull();
        EXPECT_EQ(forwarded.getNumRows(), 0);
        EXPECT_TRUE(forwarded.getChunkInfos().has<MergeCountingChunkInfo>());

        /// A rowless chunk without a `ChunkInfo` carries nothing and is dropped.
        connected.upstream.push(Chunk(connected.header->cloneEmptyColumns(), 0));
        ASSERT_EQ(transform.prepare(), IProcessor::Status::Ready);
        transform.work();
        ASSERT_EQ(transform.prepare(), IProcessor::Status::NeedData);
        EXPECT_FALSE(downstream.hasData());

        ASSERT_NO_FATAL_FAILURE(connected.hashChunk({3}));
    });
}
