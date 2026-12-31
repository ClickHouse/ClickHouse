#include <Processors/Transforms/WindowTransform.h>

#include <WindowFunctions/IGeneralWindowFunction.h>

#include <Processors/Port.h>
#include <Processors/QueryResultPreview.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/DataTypeLowCardinality.h>

#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <iterator>
#include <limits>
#include <ranges>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

Columns materializeColumns(Columns columns, const VectorWithMemoryTracking<bool> & should_materialize)
{
    for (auto && [column, materialize] : std::views::zip(columns, should_materialize))
        if (materialize)
            column = recursiveRemoveLowCardinality(column->convertToFullIfWrapped());

    return columns;
}

GeneralWindowFunctionSlot createGeneralSlot(GeneralWindowFunctionPtr general, size_t function_index)
{
    GeneralWindowFunctionSlot slot{
        .function = general,
        .state = {},
        .result_type = general->getResultType(),
        .function_index = function_index,
    };

    if (slot.function->sizeOfState() != 0)
    {
        slot.state.reset(slot.function->sizeOfState(), slot.function->alignOfState());
        slot.function->createState(slot.state.data());
    }

    return slot;
}

AggregateWindowFunctionSlot createAggregateSlot(AggregateFunctionPtr function, const WindowTransformParams & params, size_t function_index)
{
    return AggregateWindowFunctionSlot{
        .function = createAggregateWindowFunction(function, params.window_description, params.function_settings),
        .result_type = function->getResultType(),
        .function_index = function_index,
    };
}

void destroyStates(VectorWithMemoryTracking<GeneralWindowFunctionSlot> & general_functions)
{
    for (auto & slot : general_functions)
        if (slot.state.data())
            slot.function->destroyState(slot.state.data());
}

void resetPartitions(VectorWithMemoryTracking<GeneralWindowFunctionSlot> & general_functions, VectorWithMemoryTracking<AggregateWindowFunctionSlot> & aggregate_functions)
{
    for (auto & slot : general_functions)
        slot.function->resetPartition(slot.state.data());

    for (auto & slot : aggregate_functions)
        slot.function->resetPartition();
}

MutableColumns initializeResultColumns(const VectorWithMemoryTracking<GeneralWindowFunctionSlot> & general_functions, const VectorWithMemoryTracking<AggregateWindowFunctionSlot> & aggregate_functions, int64_t rows_count)
{
    MutableColumns columns(general_functions.size() + aggregate_functions.size());

    for (const auto & slot : general_functions)
        columns[slot.function_index] = slot.result_type->createColumn();

    for (const auto & slot : aggregate_functions)
        columns[slot.function_index] = slot.result_type->createColumn();

    for (auto & column : columns)
        column->reserve(rows_count);

    return columns;
}

Int64 evaluateFunctions(
    VectorWithMemoryTracking<GeneralWindowFunctionSlot> & general_functions,
    VectorWithMemoryTracking<AggregateWindowFunctionSlot> & aggregate_functions,
    const WindowBounds & bounds, SlidingArguments & arguments, MutableColumns & results)
{
    Int64 first_row = std::numeric_limits<Int64>::max();

    for (auto & slot : general_functions)
        first_row = std::min(first_row, slot.function->evaluate(slot.state.data(), bounds, arguments.view(slot.function_index), *results[slot.function_index]));

    for (auto & slot : aggregate_functions)
        first_row = std::min(first_row, slot.function->evaluate(bounds, arguments.view(slot.function_index), *results[slot.function_index]));

    return first_row;
}

Chunk packBlock(const SlidingBlock & block, MutableColumns results, const VectorWithMemoryTracking<size_t> & passthrough_indices)
{
    Columns columns;
    columns.reserve(passthrough_indices.size() + results.size());
    for (size_t index : passthrough_indices)
        columns.push_back(block.input_columns[index]);
    columns.insert(columns.end(), std::make_move_iterator(results.begin()), std::make_move_iterator(results.end()));

    Chunk chunk;
    chunk.setColumns(std::move(columns), block.rows_count);
    return chunk;
}

bool isRowReady(const WindowFunctionRequirements & required, const Frame & frame, const Peers & peers, const Partition & partition)
{
    return (!required.frame_start || frame.bounds().start_visible)
        && (!required.frame_end || frame.bounds().end_visible)
        && (!required.peers_start || peers.bounds().start_visible)
        && (!required.peers_end || peers.bounds().end_visible)
        && (!required.partition_end || partition.bounds().end_visible);
}

}

WindowTransform::WindowTransform(SharedHeader input_header_, SharedHeader output_header_, const WindowTransformParams & params_)
    : IProcessor({input_header_}, {std::move(output_header_)})
    , params(params_)
    , indexes(params)
    , arguments(params.input_header, params.functions)
    , frame(params)
{
    try
    {
        general_functions.reserve(params.functions.size());
        aggregate_functions.reserve(params.functions.size());
        for (size_t function_index = 0; function_index < params.functions.size(); ++function_index)
        {
            const WindowFunctionDescription & function = params.functions[function_index];
            if (function.general_function)
                general_functions.push_back(createGeneralSlot(function.general_function, function_index));
            else
                aggregate_functions.push_back(createAggregateSlot(function.aggregate_function, params, function_index));
        }
    }
    catch (...)
    {
        destroyStates(general_functions);
        throw;
    }

    /// With an unbounded frame start the aggregate functions only add the rows the frame end advanced by,
    /// which are bounded by the block size; the other implementations update their states incrementally.
    count_batch_frame_rows = params.requirements.frame_start && params.requirements.frame_end
        && params.window_description.frame.begin_type != WindowFrame::BoundaryType::Unbounded
        && std::ranges::any_of(aggregate_functions, [](const auto & slot) { return slot.function->recalculatesFrames(); });
    if (count_batch_frame_rows)
        next_periodic_check = periodic_check_interval;
}

WindowTransform::~WindowTransform()
{
    destroyStates(general_functions);
}

void WindowTransform::addInputBlock(Chunk chunk)
{
    auto rows_count = static_cast<int64_t>(chunk.getNumRows());
    auto materialized_columns = materializeColumns(chunk.getColumns(), params.should_materialize);
    auto index = indexes.calculate(materialized_columns, rows_count);
    arguments.add(materialized_columns, rows_count);
    blocks.add(std::move(chunk), std::move(materialized_columns), std::move(index));
    partition.advance(blocks);
}

void WindowTransform::computeReadyRows()
{
    /// Cancellation of the processor is checked per row here; window functions evaluate each batch observing
    /// only the killed flag and the time limit of the query (see `AggregateState`), so a batch is also evaluated
    /// once its estimated work is large: otherwise a single batch with a moving frame (e.g.
    /// `quantileExact(x) OVER (ROWS BETWEEN 50000 PRECEDING AND CURRENT ROW)`, which recalculates the aggregate
    /// over the whole frame on each row) would keep running long after the processor is cancelled.
    /// Everything else is checked by `runPeriodicCheck`, every `periodic_check_interval` rows: any other per-row
    /// work here is a measurable slowdown of cheap functions such as `count`.
    while (!isCancelled())
    {
        if (bounds.rows >= next_periodic_check && !runPeriodicCheck())
            break;

        if (bounds.rows != 0 && peers.current().location.block != batch_start.block)
            evaluateRowsBatch();

        if (peers.current().location == partition.bounds().end)
        {
            /// The rest of this partition is not read yet, or the last partition is done.
            if (!partition.bounds().end_visible || input_is_finished)
                break;

            evaluateRowsBatch();
            startNextPartition();
        }

        if (params.requirements.peers_start || params.requirements.peers_end)
            peers.advancePeerGroupBounds(blocks, partition.bounds());
        if (params.requirements.frame_start || params.requirements.frame_end)
            frame.advance(blocks, peers.current(), partition.bounds());
        if (!isRowReady(params.requirements, frame, peers, partition))
            break;

        recordCurrentRowBounds();
        peers.advanceCurrentRow(blocks);
    }

    evaluateRowsBatch();
}

void WindowTransform::recordCurrentRowBounds()
{
    const RowPoint & current = peers.current();
    if (bounds.rows == 0)
        batch_start = current.location;

    bounds.row.push_back(current.row_index_in_partition);
    if (params.requirements.frame_start)
        bounds.frame_start.push_back(frame.bounds().start.row_index_in_partition);
    if (params.requirements.frame_end)
        bounds.frame_end.push_back(frame.bounds().end.row_index_in_partition);
    if (params.requirements.peers_start)
        bounds.peers_start.push_back(peers.bounds().start.row_index_in_partition);
    if (params.requirements.peers_start)
        bounds.peer_group_index.push_back(peers.bounds().group_index);
    if (params.requirements.peers_end)
        bounds.peers_end.push_back(peers.bounds().end.row_index_in_partition);
    if (params.requirements.partition_end)
        bounds.partition_end.push_back(partition.bounds().rows_count);
    ++bounds.rows;
}

bool WindowTransform::runPeriodicCheck()
{
    if (outer_cancellation_flag && outer_cancellation_flag->load(std::memory_order_acquire))
        return false;

    next_periodic_check = bounds.rows + periodic_check_interval;
    if (count_batch_frame_rows && updateBatchFrameRows())
        evaluateRowsBatch();
    return true;
}

bool WindowTransform::updateBatchFrameRows()
{
    /// Mirrors `AggregateWindowFunctionRecalculate`: it adds the whole frame when the frame start moves,
    /// and the rows the frame end advanced by otherwise. Locals, because the members could alias the bounds.
    const Int64 rows = bounds.rows;
    const Int64 * frame_starts = bounds.frame_start.data();
    const Int64 * frame_ends = bounds.frame_end.data();
    Int64 previous_start = previous_frame_start;
    Int64 previous_end = previous_frame_end;
    Int64 added = 0;
    for (Int64 row = batch_frame_rows_counted; row < rows; ++row)
    {
        const Int64 frame_start = frame_starts[row];
        const Int64 frame_end = frame_ends[row];
        const Int64 added_from = frame_start != previous_start ? frame_start : previous_end;
        added += std::max<Int64>(frame_end - added_from, 0);
        previous_start = frame_start;
        previous_end = frame_end;
    }
    previous_frame_start = previous_start;
    previous_frame_end = previous_end;
    batch_frame_rows += added;
    batch_frame_rows_counted = rows;
    return batch_frame_rows >= max_batch_frame_rows;
}

void WindowTransform::evaluateRowsBatch()
{
    if (bounds.rows == 0)
        return;

    const SlidingBlock & block = blocks.blockAt(batch_start.block);
    if (current_results.empty())
        current_results = initializeResultColumns(general_functions, aggregate_functions, block.rows_count);

    first_row_read_by_functions = evaluateFunctions(general_functions, aggregate_functions, bounds, arguments, current_results);

    const bool block_complete = batch_start.row + bounds.rows == block.rows_count;
    if (block_complete)
        pending_outputs.push_back(packBlock(block, std::exchange(current_results, {}), params.passthrough_indices));

    if (count_batch_frame_rows)
    {
        /// The next batch continues the partition from the last row of this one.
        previous_frame_start = bounds.frame_start[bounds.rows - 1];
        previous_frame_end = bounds.frame_end[bounds.rows - 1];
        batch_frame_rows = 0;
        batch_frame_rows_counted = 0;
    }
    if (count_batch_frame_rows || outer_cancellation_flag)
        next_periodic_check = periodic_check_interval;

    clearBounds(bounds);
}

void WindowTransform::startNextPartition()
{
    const RowNumber partition_start = partition.bounds().end;
    chassert(peers.current().location == partition_start);

    arguments.startPartition(peers.current().row_index_in_partition);
    partition.beginAt(blocks, partition_start);
    peers.enterPartition(partition_start);
    frame.enterPartition(partition_start);
    first_row_read_by_functions = 0;
    previous_frame_start = 0;
    previous_frame_end = 0;

    resetPartitions(general_functions, aggregate_functions);
}

IProcessor::Status WindowTransform::prepare()
{
    InputPort & input = inputs.front();
    OutputPort & output = outputs.front();

    /// The consumer closed the port early, or the query was cancelled: nothing more to produce.
    if (output.isFinished() || isCancelled())
    {
        input.close();
        return Status::Finished;
    }

    /// An out-of-band query result preview computed by `work` (see `QueryResultPreview.h`).
    if (pending_query_result_preview)
    {
        if (output.canPush())
            output.push(std::move(pending_query_result_preview));
        return Status::PortFull;
    }

    if (!pending_outputs.empty())
    {
        if (output.canPush())
        {
            output.push(std::move(pending_outputs.front()));
            pending_outputs.pop_front();
        }
        return Status::PortFull;
    }

    /// The input ended at the previous cycle and no output is queued, so everything is out.
    if (input_is_finished)
    {
        output.finish();
        return Status::Finished;
    }

    if (pending_input)
        return Status::Ready;

    /// No more input: one more work closes the last partition.
    if (input.isFinished())
    {
        input_is_finished = true;
        return Status::Ready;
    }

    if (input.hasData())
    {
        pending_input = input.pull(/*set_not_needed=*/true);

        /// A query result preview is computed standalone by `work`, out of band (see
        /// `QueryResultPreview.h`); it must not enter the window calculation state.
        if (isQueryResultPreview(*pending_input))
            query_result_preview_input = std::exchange(pending_input, std::nullopt).value();

        return Status::Ready;
    }

    input.setNeeded();
    return Status::NeedData;
}

void WindowTransform::computeQueryResultPreview()
{
    Chunk preview = std::exchange(query_result_preview_input, Chunk{});

    /// The marker must not enter the one-shot pipeline: the fresh transform would divert
    /// the chunk right back instead of computing it. It is put back on the computed preview, which
    /// keeps the sequence number of the original one.
    auto preview_info = preview.getChunkInfos().extract<QueryResultPreviewInfo>();

    /// A window function may throw on the intermediate values of a preview (see
    /// `QueryResultPreview.h`); then the preview is dropped.
    Chunk computed;
    try
    {
        /// The one-shot transform is driven right here instead of by a nested executor: this thread
        /// already holds the CPU slot of the query, and an executor would wait for another one (with
        /// a workload limited to one concurrent thread, forever).
        WindowTransform transform(
            inputs.front().getSharedHeader(), outputs.front().getSharedHeader(), params);
        /// The executor cancels this transform only, so the one-shot one observes its flag in its periodic check.
        transform.outer_cancellation_flag = &getCancellationFlag();
        transform.next_periodic_check = periodic_check_interval;
        OutputPort source(inputs.front().getSharedHeader());
        InputPort sink(outputs.front().getSharedHeader());
        connect(source, transform.getInputs().front());
        connect(transform.getOutputs().front(), sink);

        source.push(std::move(preview));
        source.finish();
        sink.setNeeded();

        /// A single input chunk produces a single output chunk, but drain defensively.
        while (true)
        {
            if (isCancelled())
                return;

            const auto status = transform.prepare();
            if (status == Status::Finished)
                break;

            if (status == Status::Ready)
            {
                transform.work();
            }
            else if (status == Status::PortFull && sink.hasData())
            {
                Chunk next = sink.pull();
                sink.setNeeded();
                if (!next.hasRows())
                    continue;
                if (!computed)
                    computed = std::move(next);
                else
                    computed.append(next);
            }
            else
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "Unexpected status {} of a window transform computing a query result preview", statusToName(status));
            }
        }

        if (sink.hasData())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A window transform computing a query result preview finished with unread output");

        /// An empty preview is a preview state of its own: it replaces the previous one and tells the
        /// client to clear it, so it is forwarded instead of being dropped (a preview emptied upstream
        /// by `HAVING`, `OFFSET` or `LIMIT` arrives here with no rows).
        /// Inside the guard: these steps allocate, and a preview must not fail the query.
        if (!computed.hasColumns())
            computed.setColumns(outputs.front().getHeader().cloneEmptyColumns(), 0);

        /// A copy of the pointer, so the handler below still has it if `add` throws.
        computed.getChunkInfos().add(preview_info);
    }
    catch (const Exception & e)
    {
        onQueryResultPreviewEvaluationError(e, *preview_info, isCancelled());
        return;
    }

    pending_query_result_preview = std::move(computed);
}

void WindowTransform::work()
{
    /// Test the marker: a preview without rows and columns is still a preview.
    if (isQueryResultPreview(query_result_preview_input))
    {
        computeQueryResultPreview();
        return;
    }

    chassert(pending_input || input_is_finished);

    if (pending_input)
    {
        Chunk chunk = std::exchange(pending_input, std::nullopt).value();
        if (!chunk.hasRows())
            return;

        addInputBlock(std::move(chunk));
    }
    else
    {
        partition.finish();
    }

    computeReadyRows();
    releaseUnusedBlocks();
}

void WindowTransform::releaseUnusedBlocks()
{
    const RowPoint & current = peers.current();
    const Int64 first_row_read_by_frame = (params.requirements.frame_start || params.requirements.frame_end) ? frame.firstRowToRead() : std::numeric_limits<Int64>::max();
    const Int64 first_row_to_keep = std::min({current.row_index_in_partition, first_row_read_by_frame, first_row_read_by_functions});
    const Int64 first_position_to_keep = blocks.positionOf(current.location) - (current.row_index_in_partition - first_row_to_keep);

    while (blocks.begin() != blocks.end() && blocks.front().end_position <= first_position_to_keep)
    {
        blocks.pop();
        arguments.pop();
    }
}

}
