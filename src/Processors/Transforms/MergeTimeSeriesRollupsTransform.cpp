#include <Processors/Transforms/MergeTimeSeriesRollupsTransform.h>

#include <Core/Block.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>

namespace DB
{

MergeTimeSeriesRollupsTransform::MergeTimeSeriesRollupsTransform(
    const SharedHeader & input_header, const SharedHeader & output_header, TimeSeriesRollupReadPtr read)
    : IAccumulatingTransform(input_header, output_header)
    , merger(output.getHeader(), std::move(read))
    , tags_position(input_header->getPositionByName(TimeSeriesColumnNames::Tags))
    , samples_position(input_header->getPositionByName(TimeSeriesColumnNames::Samples))
{
    merger.prepareWrites(*input_header);
}

void MergeTimeSeriesRollupsTransform::cancel(CancelReason reason) noexcept
{
    /// `IProcessor` ignores `PartialResult`, but an incomplete result must never enter the cache.
    cancelled = true;
    IAccumulatingTransform::cancel(reason);
}

void MergeTimeSeriesRollupsTransform::consume(Chunk chunk)
{
    if (!chunk.hasRows())
        return;
    materializeChunk(chunk);
    const auto & columns = chunk.getColumns();
    setReadyChunk(merger.merge(columns[tags_position], columns[samples_position]));
}

Chunk MergeTimeSeriesRollupsTransform::generate()
{
    if (auto remaining = merger.drain())
        return remaining;
    merger.publish(cancelled);
    return {};
}

}
