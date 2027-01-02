#include <IO/NullWriteBuffer.h>
#include <Processors/Formats/LazyOutputFormat.h>
#include <Processors/Port.h>
#include <Processors/QueryResultPreview.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Common/Scheduler/CurrentCPULease.h>

#include <optional>


namespace DB
{

NullWriteBuffer LazyOutputFormat::out;

LazyOutputFormat::LazyOutputFormat(SharedHeader header, bool with_query_result_previews_)
    : IOutputFormat(std::move(header), out), queue(2), with_query_result_previews(with_query_result_previews_)
{
}

Chunk LazyOutputFormat::getChunk(UInt64 milliseconds)
{
    if (isFinished())
        return {};

    Chunk chunk;
    {
        std::optional<CPULeaseParkGuard> park;
        if (queue.empty())
            park.emplace();

        if (milliseconds)
        {
            if (!queue.tryPop(chunk, milliseconds))
                return {};
        }
        else
        {
            if (!queue.pop(chunk))
                return {};
        }
    }

    /// Query result previews (see `QueryResultPreview.h`) are not part of the result and must not
    /// count towards the rows and bytes of `ProfileInfo`.
    if (chunk && !isQueryResultPreview(chunk))
        info.update(chunk.getNumRows(), chunk.allocatedBytes());

    return chunk;
}

void LazyOutputFormat::consume(Chunk chunk)
{
    enqueue(std::move(chunk));
}

void LazyOutputFormat::enqueue(Chunk chunk)
{
    /// This is the only producer (results and previews are both pushed by the format), so a free place stays free.
    std::optional<CPULeaseParkGuard> park;
    if (queue.size() >= queue.maxFill())
        park.emplace();

    (void)(queue.emplace(std::move(chunk)));
}

Chunk LazyOutputFormat::getTotals()
{
    return std::move(totals);
}

Chunk LazyOutputFormat::getExtremes()
{
    return std::move(extremes);
}

void LazyOutputFormat::setRowsBeforeLimit(size_t rows_before_limit)
{
    info.setRowsBeforeLimit(rows_before_limit);
}

void LazyOutputFormat::setRowsBeforeAggregation(size_t rows_before_aggregation)
{
    info.setRowsBeforeAggregation(rows_before_aggregation);
}

}
