#include <gtest/gtest.h>

#include <Processors/Port.h>
#include <Processors/Streaming/Markers.h>
#include <Processors/Streaming/Watermarks/CalibrateWatermarksProcessor.h>

#include <DataTypes/DataTypesNumber.h>

#include <Columns/ColumnsNumber.h>

#include <Core/Block.h>

#include <fmt/format.h>

#include <iterator>
#include <list>
#include <memory>

using namespace DB;

namespace
{

SharedHeader makeHeader()
{
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(ColumnUInt64::create(), DB::make_intrusive<DataTypeUInt64>(), "x")});
}

Chunk watermark(const Block & header, UInt64 value)
{
    return WatermarkMarker::create(header, Field(value));
}

Chunk rows(UInt64 value)
{
    auto column = ColumnUInt64::create();
    column->insertValue(value);

    Columns columns;
    columns.emplace_back(std::move(column));
    return Chunk(std::move(columns), 1);
}

String describe(const Chunk & chunk)
{
    if (const auto marker = chunk.getChunkInfos().get<WatermarkMarker>())
        return fmt::format("watermark {}", marker->watermark.safeGet<UInt64>());

    if (chunk.getChunkInfos().has<IdleMarker>())
        return "idle";

    if (chunk.getChunkInfos().has<ActiveMarker>())
        return "active";

    if (const auto marker = chunk.getChunkInfos().get<BarrierMarker>())
        return fmt::format("barrier {}", marker->snapshot_id);

    return fmt::format("rows {}", chunk.getColumns().front()->getUInt(0));
}

struct CalibratorRun
{
    CalibratorRun(size_t num_inputs, Field initial_watermark, bool initial_idle, bool ended_input_is_idle)
        : header(makeHeader())
        , processor(std::make_shared<CalibrateWatermarksProcessor>(header, num_inputs, /*num_outputs=*/1, std::move(initial_watermark), initial_idle, ended_input_is_idle))
        , sink(header)
    {
        for (auto & input : processor->getInputs())
            connect(sources.emplace_back(header), input);

        connect(processor->getOutputs().front(), sink);
        sink.setNeeded();
        prepare({});
    }

    void push(size_t input_number, Chunk chunk)
    {
        std::next(sources.begin(), input_number)->push(std::move(chunk));
        prepare({&*std::next(processor->getInputs().begin(), input_number)});
    }

    void pushAndFinish(size_t input_number, Chunk chunk)
    {
        std::next(sources.begin(), input_number)->push(std::move(chunk));
        std::next(sources.begin(), input_number)->finish();
        prepare({&*std::next(processor->getInputs().begin(), input_number)});
    }

    void finish(size_t input_number)
    {
        std::next(sources.begin(), input_number)->finish();
        prepare({&*std::next(processor->getInputs().begin(), input_number)});
    }

    void prepare(const IProcessor::UpdatedInputPorts & updated_inputs)
    {
        status = processor->prepare(updated_inputs, {});

        while (sink.hasData())
        {
            output.push_back(describe(sink.pull()));
            status = processor->prepare({}, {&processor->getOutputs().front()});
        }
    }

    const SharedHeader header;
    const std::shared_ptr<CalibrateWatermarksProcessor> processor;
    std::list<OutputPort> sources;
    InputPort sink;
    Strings output;
    IProcessor::Status status = IProcessor::Status::NeedData;
};

}

TEST(CalibrateWatermarksProcessor, SmallestOfActiveInputs)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, watermark(header, 30));
    EXPECT_EQ(run.output, (Strings{}));

    run.push(1, watermark(header, 10));
    EXPECT_EQ(run.output, (Strings{"watermark 10"}));
}

TEST(CalibrateWatermarksProcessor, AllIdleGivesLargestInAnyOrder)
{
    for (const size_t first_idle : {size_t{0}, size_t{1}})
    {
        CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
        const auto & header = *run.header;

        run.push(0, watermark(header, 30));
        run.push(1, watermark(header, 10));
        run.push(first_idle, IdleMarker::create(header));
        run.push(1 - first_idle, IdleMarker::create(header));

        EXPECT_EQ(run.output, (Strings{"watermark 10", "watermark 30", "idle"}));
    }
}

TEST(CalibrateWatermarksProcessor, ActiveAgainHoldsTheWatermark)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, watermark(header, 10));
    run.push(1, watermark(header, 10));
    run.push(0, IdleMarker::create(header));
    run.push(1, IdleMarker::create(header));
    run.push(0, ActiveMarker::create(header));
    run.push(1, ActiveMarker::create(header));
    run.push(1, watermark(header, 20));

    EXPECT_EQ(run.output, (Strings{"watermark 10", "idle", "active"}));
}

TEST(CalibrateWatermarksProcessor, StartsFromInitialState)
{
    CalibratorRun run(/*num_inputs=*/2, Field(UInt64(30)), /*initial_idle=*/true, /*ended_input_is_idle=*/false);
    const auto & header = *run.header;

    run.push(0, watermark(header, 10));
    run.push(1, watermark(header, 20));
    EXPECT_EQ(run.output, (Strings{"active"}));

    run.push(0, watermark(header, 50));
    run.push(1, watermark(header, 60));
    EXPECT_EQ(run.output, (Strings{"active", "watermark 50"}));
}

TEST(CalibrateWatermarksProcessor, EndedInputKeepsItsWatermark)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/false);
    const auto & header = *run.header;

    run.pushAndFinish(0, watermark(header, 10));
    run.push(1, watermark(header, 20));
    EXPECT_EQ(run.output, (Strings{"watermark 10"}));

    run.pushAndFinish(1, watermark(header, 30));
    EXPECT_EQ(run.output, (Strings{"watermark 10"}));
    EXPECT_EQ(run.status, IProcessor::Status::Finished);
}

TEST(CalibrateWatermarksProcessor, BarrierWaitsForAllInputs)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, BarrierMarker::create(header, "s1"));
    run.push(0, rows(1));
    run.push(1, rows(2));
    EXPECT_EQ(run.output, (Strings{"rows 2"}));

    run.push(1, BarrierMarker::create(header, "s1"));
    EXPECT_EQ(run.output, (Strings{"rows 2", "barrier s1", "rows 1"}));
}

TEST(CalibrateWatermarksProcessor, WatermarkAfterBarrierComesAfterIt)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, watermark(header, 10));
    run.push(1, watermark(header, 10));
    run.push(0, BarrierMarker::create(header, "s1"));
    run.push(0, watermark(header, 30));
    run.push(1, watermark(header, 20));
    run.push(1, BarrierMarker::create(header, "s1"));

    EXPECT_EQ(run.output, (Strings{"watermark 10", "barrier s1", "watermark 20"}));
}

TEST(CalibrateWatermarksProcessor, EndedInputCompletesBarrierWait)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, BarrierMarker::create(header, "s1"));
    EXPECT_EQ(run.output, (Strings{}));

    run.finish(1);
    EXPECT_EQ(run.output, (Strings{"barrier s1"}));

    run.pushAndFinish(0, BarrierMarker::create(header, "s2"));
    EXPECT_EQ(run.output, (Strings{"barrier s1", "barrier s2", "idle"}));
    EXPECT_EQ(run.status, IProcessor::Status::Finished);
}

TEST(CalibrateWatermarksProcessor, EndedInputStopsHolding)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, watermark(header, 10));
    run.push(1, watermark(header, 30));
    EXPECT_EQ(run.output, (Strings{"watermark 10"}));

    run.finish(0);
    EXPECT_EQ(run.output, (Strings{"watermark 10", "watermark 30"}));
}

TEST(CalibrateWatermarksProcessor, AllInputsEndWithLargestWatermark)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, watermark(header, 10));
    run.push(1, watermark(header, 20));
    run.pushAndFinish(1, watermark(header, 40));
    EXPECT_EQ(run.output, (Strings{"watermark 10"}));

    run.finish(0);
    EXPECT_EQ(run.output, (Strings{"watermark 10", "watermark 40", "idle"}));
    EXPECT_EQ(run.status, IProcessor::Status::Finished);
}

TEST(CalibrateWatermarksProcessor, EndOfInputComesAfterItsBarrier)
{
    CalibratorRun run(/*num_inputs=*/2, Field{}, /*initial_idle=*/false, /*ended_input_is_idle=*/true);
    const auto & header = *run.header;

    run.push(0, watermark(header, 10));
    run.push(1, watermark(header, 30));
    run.pushAndFinish(0, BarrierMarker::create(header, "s1"));
    EXPECT_EQ(run.output, (Strings{"watermark 10"}));

    run.push(1, BarrierMarker::create(header, "s1"));
    EXPECT_EQ(run.output, (Strings{"watermark 10", "barrier s1", "watermark 30"}));
}
