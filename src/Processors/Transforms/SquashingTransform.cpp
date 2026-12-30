#include <algorithm>
#include <utility>
#include <Processors/Transforms/SquashingTransform.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSparse.h>
#include <Columns/IColumn.h>
#include <Common/typeid_cast.h>
#include <Interpreters/Squashing.h>
#include <Processors/Chunk.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

SquashingTransform::SquashingTransform(
    SharedHeader header, size_t min_block_size_rows, size_t min_block_size_bytes,
    size_t max_block_size_rows, size_t max_block_size_bytes, bool squash_with_strict_limits)
    : ExceptionKeepingTransform(header, header, false)
    , squashing(header, min_block_size_rows, min_block_size_bytes,
                max_block_size_rows, max_block_size_bytes, squash_with_strict_limits)
{
}

void SquashingTransform::onConsume(Chunk chunk)
{
    squashing.add(std::move(chunk));
}

SquashingTransform::GenerateResult SquashingTransform::onGenerate()
{
    cur_chunk = Squashing::squash(squashing.generate(), getInputPort().getSharedHeader());

    GenerateResult res;
    res.chunk = std::move(cur_chunk);
    res.is_done = !canGenerate();
    return res;
}

bool SquashingTransform::canGenerate()
{
    return squashing.canGenerate();
}

void SquashingTransform::onFinish()
{
    finish_chunk = Squashing::squash(squashing.flush(), getInputPort().getSharedHeader());
}

void SquashingTransform::work()
{
    if (stage == Stage::Exception)
    {
        data.chunk.clear();
        ready_input = false;
        return;
    }

    ExceptionKeepingTransform::work();

    if (finish_chunk)
    {
        data.chunk = std::move(finish_chunk);
        ready_output = true;
    }
}

namespace
{

/// `Chunk::bytes` with constant columns at their materialized size, as `Squashing::squash` materializes them.
size_t squashedBytes(const Chunk & chunk)
{
    size_t bytes = 0;
    for (const auto & column : chunk.getColumns())
    {
        /// `byteSize` of the stored row, not `byteSizeAt`, which walks every element of an array.
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
            bytes += column_const->getDataColumn().byteSize() * column_const->size();
        else
            bytes += column->byteSize();
    }
    return bytes;
}

}

SimpleSquashingChunksTransform::SimpleSquashingChunksTransform(
    SharedHeader header, size_t min_block_size_rows, size_t min_block_size_bytes,
    size_t max_block_size_rows_, size_t max_block_size_bytes_, bool pass_first_rows_, bool pass_replicated_and_sparse_,
    LimitProgressPtr limit_progress_)
    : IInflatingTransform(header, header)
    , squashing(header, min_block_size_rows, min_block_size_bytes)
    , max_block_size_rows(max_block_size_rows_)
    , max_block_size_bytes(max_block_size_bytes_)
    , pass_replicated_and_sparse(pass_replicated_and_sparse_)
    , pass_first_rows(pass_first_rows_)
    , limit_progress(std::move(limit_progress_))
{
}

void SimpleSquashingChunksTransform::consume(Chunk chunk)
{
    if (pass_first_rows && chunk.hasRows())
    {
        pass_first_rows = false;
        flushed_chunk = std::move(chunk);
        return;
    }

    if (pass_replicated_and_sparse && chunk.getNumRows()
        && std::ranges::any_of(chunk.getColumns(), [](const ColumnPtr & column) { return column->isReplicated() || recursiveHasSparse(column); }))
    {
        if (squashing.getRows())
            flushed_chunk = Squashing::squash(squashing.flush(), getOutputPort().getSharedHeader());
        passed_chunk = std::move(chunk);
        return;
    }

    const size_t chunk_bytes = max_block_size_bytes && chunk.getNumRows() ? squashedBytes(chunk) : 0;
    const size_t buffered_rows = squashing.getRows();
    /// A generation round always empties `squashing`, so the buffered bytes are those added since it was last empty.
    if (!buffered_rows)
        buffered_bytes = 0;
    else if ((max_block_size_rows && buffered_rows + chunk.getNumRows() > max_block_size_rows)
             || (max_block_size_bytes && buffered_bytes + chunk_bytes > max_block_size_bytes))
    {
        flushed_chunk = Squashing::squash(squashing.flush(), getOutputPort().getSharedHeader());
        buffered_bytes = 0;
    }

    buffered_bytes += chunk_bytes;
    squashing.add(std::move(chunk));
}

Chunk SimpleSquashingChunksTransform::generate()
{
    Chunk result;
    if (flushed_chunk)
    {
        result.swap(flushed_chunk);
    }
    else if (passed_chunk)
    {
        result.swap(passed_chunk);
    }
    else
    {
        /// Without a full block, the rows are for the `LIMIT`. Its progress has changed since `canGenerate`, so it is not tested again.
        result = Squashing::squash(
            squashing.canGenerate() ? squashing.generate() : squashing.flush(), getOutputPort().getSharedHeader());

        if (result.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't generate chunk in SimpleSquashingChunksTransform");
    }

    released_rows += result.getNumRows();
    return result;
}

bool SimpleSquashingChunksTransform::canGenerate()
{
    return static_cast<bool>(flushed_chunk) || static_cast<bool>(passed_chunk) || squashing.canGenerate()
        || (limit_progress && squashing.getRows() >= getMinRowsForLimit());
}

Chunk SimpleSquashingChunksTransform::getRemaining()
{
    chassert(!flushed_chunk && !passed_chunk);
    return Squashing::squash(squashing.flush(), getOutputPort().getSharedHeader());
}

size_t SimpleSquashingChunksTransform::getMinRowsForLimit() const
{
    double rows = static_cast<double>(released_rows);
    const size_t received = limit_progress->received_rows.load(std::memory_order_relaxed);
    if (received && received < limit_progress->limit)
        rows *= std::min(1.0, static_cast<double>(limit_progress->limit - received) / static_cast<double>(received));
    return std::max<size_t>(1, static_cast<size_t>(rows));
}

ProgressiveSquashingChunksTransform::ProgressiveSquashingChunksTransform(
    SharedHeader header, size_t min_block_size_rows, size_t min_block_size_bytes_)
    : IInflatingTransform(header, header)
    , squashing(header, min_block_size_rows, min_block_size_bytes_)
    , min_block_size_bytes(min_block_size_bytes_)
{
}

void ProgressiveSquashingChunksTransform::addToPipeline(
    QueryPipelineBuilder & pipeline, size_t min_block_size_rows, size_t min_block_size_bytes)
{
    if (!min_block_size_rows && !min_block_size_bytes)
        return;

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<ProgressiveSquashingChunksTransform>(header, min_block_size_rows, min_block_size_bytes);
    });
}

void ProgressiveSquashingChunksTransform::consume(Chunk chunk)
{
    /// These chunks pass as they are, after the rows that came before them.
    if (!chunk.hasRows() || chunk.getChunkInfos().has<AggregatedChunkInfo>())
    {
        takeSquashedChunks(/*all_rows=*/ true);
        ready_chunks.push_back(std::move(chunk));
        return;
    }

    held_bytes += squashedBytes(chunk);
    squashing.add(std::move(chunk));
    takeSquashedChunks(/*all_rows=*/ false);

    /// Keep at most as many rows as the stream already sent: the first chunk leaves at once and the
    /// next ones double. Otherwise a `LIMIT` would wait for a full chunk or for the end of the stream.
    /// The check in bytes is for constant columns: `Squashing` counts them as one value.
    if (squashing.getRows() >= squashed_rows_sent || (min_block_size_bytes && held_bytes >= min_block_size_bytes))
        takeSquashedChunks(/*all_rows=*/ true);
}

void ProgressiveSquashingChunksTransform::takeSquashedChunks(bool all_rows)
{
    const auto & header = getOutputPort().getSharedHeader();
    while (Chunk squashed = Squashing::squash(all_rows ? squashing.flush() : squashing.generate(), header))
    {
        squashed_rows_sent += squashed.getNumRows();
        ready_chunks.push_back(std::move(squashed));
    }

    if (!squashing.getRows())
        held_bytes = 0;
}

bool ProgressiveSquashingChunksTransform::canGenerate()
{
    return !ready_chunks.empty();
}

Chunk ProgressiveSquashingChunksTransform::generate()
{
    Chunk chunk = std::move(ready_chunks.front());
    ready_chunks.pop_front();
    return chunk;
}

Chunk ProgressiveSquashingChunksTransform::getRemaining()
{
    chassert(ready_chunks.empty());
    return Squashing::squash(squashing.flush(), getOutputPort().getSharedHeader());
}

}
