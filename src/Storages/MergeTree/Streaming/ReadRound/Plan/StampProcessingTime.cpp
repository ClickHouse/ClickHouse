#include <Storages/MergeTree/Streaming/ReadRound/Plan/StampProcessingTime.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/AlignStreams.h>

#include <Processors/Chunk.h>
#include <Processors/IInflatingTransform.h>
#include <Processors/Port.h>
#include <Processors/Streaming/Markers.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Streaming/StreamColumns.h>
#include <Core/Streaming/Time/TimeUnits.h>

#include <DataTypes/IDataType.h>

#include <Columns/ColumnConst.h>

#include <algorithm>
#include <chrono>
#include <queue>
#include <utility>

namespace DB
{

namespace
{

ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        .data_stream_traits = {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        .transform_traits = {
            .preserves_number_of_rows = true,
        },
    };
}

SharedHeader buildOutputHeader(const Block & input_header, const DataTypePtr & time_attribute_type)
{
    Block header = input_header;
    header.insert(ColumnWithTypeAndName(time_attribute_type->createColumn(), time_attribute_type, getStreamColumnName(StreamColumn::TimeAttribute)));

    return std::make_shared<const Block>(std::move(header));
}

Field getSystemTime(const IDataType & time_attribute_type)
{
    const auto since_epoch = std::chrono::system_clock::now().time_since_epoch();
    return fromTimeUnits(since_epoch / getTimeUnit(time_attribute_type), time_attribute_type);
}

class StampProcessingTimeTransform final : public IInflatingTransform
{
    void consume(Chunk chunk) override
    {
        last_time = std::max(getSystemTime(*time_attribute_type), last_time);

        auto info = std::make_shared<PartitionWatermarkInfo>();
        info->partition_id = partition_id;
        info->watermark = last_time;

        chunk.addColumn(time_attribute_type->createColumnConst(chunk.getNumRows(), last_time)->convertToFullColumnIfConst());
        chunk.getChunkInfos().add(std::move(info));
        ready_chunks.push(std::move(chunk));

        if (last_time > last_watermark)
        {
            last_watermark = last_time;
            ready_chunks.push(WatermarkMarker::create(output.getHeader(), last_watermark));
        }
    }

    bool canGenerate() override
    {
        return !ready_chunks.empty();
    }

    Chunk generate() override
    {
        auto chunk = std::move(ready_chunks.front());
        ready_chunks.pop();
        return chunk;
    }

public:
    StampProcessingTimeTransform(SharedHeader input_header_, SharedHeader output_header_, String partition_id_, DataTypePtr time_attribute_type_, Field initial_watermark_)
        : IInflatingTransform(std::move(input_header_), std::move(output_header_))
        , partition_id(std::move(partition_id_))
        , time_attribute_type(std::move(time_attribute_type_))
        , last_time(std::move(initial_watermark_))
    {
        consume(Chunk(input.getHeader().cloneEmptyColumns(), 0));
        can_generate = canGenerate();
    }

    String getName() const override { return "StampProcessingTime"; }

private:
    const String partition_id;
    const DataTypePtr time_attribute_type;

    Field last_time;
    Field last_watermark;
    std::queue<Chunk> ready_chunks;
};

}

StampProcessingTimeStep::StampProcessingTimeStep(SharedHeader input_header_, String partition_id_, DataTypePtr time_attribute_type_, Field initial_watermark_)
    : ITransformingStep(input_header_, buildOutputHeader(*input_header_, time_attribute_type_), getTraits())
    , partition_id(std::move(partition_id_))
    , time_attribute_type(std::move(time_attribute_type_))
    , initial_watermark(std::move(initial_watermark_))
{
}

void StampProcessingTimeStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    pipeline.addSimpleTransform([this](const SharedHeader & header) -> ProcessorPtr
    {
        return std::make_shared<StampProcessingTimeTransform>(header, getOutputHeader(), partition_id, time_attribute_type, initial_watermark);
    });
}

void StampProcessingTimeStep::updateOutputHeader()
{
    output_header = buildOutputHeader(*input_headers.front(), time_attribute_type);
}

QueryPlanStepPtr StampProcessingTimeStep::clone() const
{
    return std::make_unique<StampProcessingTimeStep>(*this);
}

}
