#include <Columns/ColumnConst.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/Defines.h>
#include <Interpreters/JoinUtils.h>
#include <Processors/Transforms/BlockNestedLoopJoinTransform.h>
#include <Common/ProfileEvents.h>
#include <Common/RadixSort.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <limits>
#include <ranges>
#include <span>
#include <utility>

namespace ProfileEvents
{
    extern const Event JoinProbeTableRowCount;
    extern const Event JoinResultRowCount;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

BlockNestedLoopOutputColumns BlockNestedLoopOutputColumns::all(const Block & probe_header, const Block & build_header)
{
    BlockNestedLoopOutputColumns result{
        VectorWithMemoryTracking<size_t>(probe_header.columns()), VectorWithMemoryTracking<size_t>(build_header.columns())};
    iota(result.probe.data(), result.probe.size(), size_t(0));
    iota(result.build.data(), result.build.size(), size_t(0));
    return result;
}

BlockNestedLoopBuildTransform::BlockNestedLoopBuildTransform(
    SharedHeader input_header, BlockNestedLoopJoinDataPtr data_, FinishCounterPtr finish_counter_, size_t stream_index_)
    : IProcessor({std::move(input_header)}, {Block()})
    , data(std::move(data_))
    , finish_counter(std::move(finish_counter_))
    , stream_index(stream_index_)
{
}

InputPort * BlockNestedLoopBuildTransform::addTotalsPort()
{
    if (inputs.size() > 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Totals port was already added to BlockNestedLoopBuildTransform");

    return &inputs.emplace_back(inputs.front().getHeader(), this);
}

IProcessor::Status BlockNestedLoopBuildTransform::prepare()
{
    auto & output = outputs.front();
    auto & input = inputs.front();

    if (output.isFinished())
    {
        for (auto & in : inputs)
            in.close();
        if (!build_finished)
        {
            finish_build_requested = true;
            return Status::Ready;
        }
        return Status::Finished;
    }

    if (!output.canPush())
    {
        for (auto & in : inputs)
            in.setNotNeeded();
        return Status::PortFull;
    }

    if (stop_reading)
        input.close();
    else if (!input.isFinished())
    {
        input.setNeeded();

        if (!input.hasData())
            return Status::NeedData;

        chunk = input.pull(true);
        return Status::Ready;
    }

    /// The totals row is stored after the build rows, so that the store is closed only once it is in.
    if (inputs.size() > 1)
    {
        auto & totals_input = inputs.back();
        if (!totals_input.isFinished())
        {
            totals_input.setNeeded();

            if (!totals_input.hasData())
                return Status::NeedData;

            chunk = totals_input.pull(true);
            for_totals = true;
            return Status::Ready;
        }
    }

    if (!build_finished)
    {
        finish_build_requested = true;
        return Status::Ready;
    }

    output.finish();
    return Status::Finished;
}

void BlockNestedLoopBuildTransform::work()
{
    /// Closing the store allocates the match flags over the whole build side and flushes the
    /// temporary file, which is this processor's own work rather than something to do in `prepare`:
    /// that runs under the executor's node lock and is not timed as this processor's time.
    if (finish_build_requested)
    {
        finish_build_requested = false;
        finishBuild();
        return;
    }

    auto num_rows = chunk.getNumRows();
    auto block = inputs.front().getHeader().cloneWithColumns(chunk.detachColumns());
    if (for_totals)
        data->setBuildSideTotals(std::move(block));
    else
        stop_reading = !data->addBlock(std::move(block), num_rows, stream_index);
}

void BlockNestedLoopBuildTransform::finishBuild()
{
    /// Exactly one stream observes `isLast`, and it does so only once every stream has stopped
    /// appending, so the store is closed exactly once and never while a block is still going in.
    if (std::exchange(build_finished, true))
        return;

    if (finish_counter->isLast())
        data->finish();
}

namespace
{

/// The tile's view of `column`: `indexes` picks one source row per candidate pair.
ColumnPtr tileColumn(const ColumnPtr & column, const ColumnPtr & indexes)
{
    return column->index(*indexes, 0);
}

/// A side whose window is one row, as a constant: what that buys is what a function makes of a
/// constant argument - a `LIKE` pattern compiled once for the tile rather than once per pair.
ColumnPtr tileColumnFromSingleRow(const ColumnPtr & column, size_t row, size_t tile_rows)
{
    return ColumnConst::create(column->cut(row, 1)->convertToFullIfWrapped(), tile_rows);
}

size_t estimateRowBytes(const Columns & columns, size_t num_rows)
{
    if (num_rows == 0)
        return 0;

    size_t bytes = 0;
    for (const auto & column : columns)
        bytes += column->byteSize();
    return (bytes + num_rows - 1) / num_rows;
}

size_t estimateRowBytes(const Columns & columns, const VectorWithMemoryTracking<size_t> & positions, size_t num_rows)
{
    if (num_rows == 0)
        return 0;

    size_t bytes = 0;
    for (const size_t position : positions)
        bytes += columns[position]->byteSize();
    return (bytes + num_rows - 1) / num_rows;
}

/// How many rows one output chunk may hold under both limits, for rows of about `row_bytes` each.
size_t outputChunkRowLimit(size_t max_block_size, size_t max_block_bytes, size_t row_bytes)
{
    size_t limit = max_block_size != 0 ? max_block_size : std::numeric_limits<size_t>::max();
    if (max_block_bytes != 0 && row_bytes != 0)
        limit = std::min(limit, std::max<size_t>(1, max_block_bytes / row_bytes));
    return limit;
}

/// How many candidate pairs one tile holds. The bound is the operator's own, deliberately not
/// `max_joined_block_size_rows`: what it limits is not the output chunk but how large the columns the
/// condition is evaluated on grow, and it has to stay small however large the chunks the query asks
/// for - a wide intermediate value in the condition costs this many rows of it.
constexpr size_t TILE_PAIRS = DEFAULT_BLOCK_SIZE;

/// How many candidate pairs one `work` call may evaluate before returning without an output chunk.
/// A walk that matches nothing produces no output for a long time, and this is what gives the
/// executor a chance to notice cancellation; how long it may be held is not a property of how large
/// the chunks the query asks for are, so the budget does not follow `max_block_size`.
constexpr size_t WORK_BUDGET_PAIRS = 8 * TILE_PAIRS;

/// A probe window at least this wide fills a tile on its own, so the tile takes a single build row and
/// the condition sees it as a constant; a narrower one packs build rows in to fill the tile instead.
constexpr size_t MIN_PROBE_WINDOW_PAIRS = 8192;

/// Tiles are cut smaller when idle threads can evaluate them, but not below so many pairs: a thread has to do more work than it
/// takes to start it.
constexpr size_t MIN_PAIRS_PER_THREAD = 128;

/// Tiles differ in cost, so there are more of them than threads.
constexpr size_t TILES_PER_THREAD = 4;

/// How many candidate pairs of a spatial index are collected at a time. Every batch is one pass over the build blocks, so a
/// larger one reads a spilled build side back fewer times.
constexpr size_t MAX_CANDIDATE_PAIRS = 16 * TILE_PAIRS;

/// The bounding boxes of so many probe rows are computed at a time.
constexpr size_t PROBE_BOXES_SLICE = 1024;

/// So many candidate pairs of one row are evaluated with that row as a constant, which lets a predicate preprocess its
/// geometry once. Shorter groups are not worth a separate evaluation of the condition.
constexpr size_t MIN_PAIRS_WITH_CONSTANT_ROW = 32;

/// The same if repeating the row for its pairs would copy so many bytes, however few pairs it has: preprocessing a large
/// geometry again for every pair costs more than a separate evaluation.
constexpr size_t MIN_REPEATED_BYTES_WITH_CONSTANT_ROW = 64 * 1024;

/// Pairs of a probe row with different build blocks are evaluated together if repeating the probe rows would copy so many
/// bytes for a pair on average. For smaller geometries it costs less to repeat them than to go over the blocks out of order.
constexpr size_t MIN_REPEATED_PAIR_BYTES_TO_SPAN_BLOCKS = 1024;

/// A shorter run of pairs with the same build block is copied to the output row by row. Pairs in the order of the probe rows
/// can have a run of their own each, and temporary columns for every run would cost more than the values.
constexpr size_t MIN_RUN_ROWS_TO_GATHER = 16;

/// The limit on the values that are copied for one tile of candidate pairs. A geometry can be large, and a tile repeats it
/// for every pair, unless it is a constant.
constexpr size_t MAX_CANDIDATE_TILE_BYTES = 16 * 1024 * 1024;

/// How many bytes of build blocks the probe streams of one step may keep alive together for pairs they
/// have not emitted yet. The bound is the operator's own: what it limits is the copies the streams make
/// of stored blocks, neither the output chunk (`max_joined_block_size_bytes`) nor the store as a whole
/// (`max_bytes_in_join`, `max_bytes_before_external_join`). Those bound something else, are 0 by
/// default, and this has to stay bounded whatever they are - and whatever `max_threads` is.
constexpr size_t MAX_RETAINED_BUILD_BYTES = 4 * 1024 * 1024;

/// What that leaves one of `num_probe_streams` streams.
size_t maxRetainedBuildBytesPerStream(size_t num_probe_streams)
{
    return MAX_RETAINED_BUILD_BYTES / std::max<size_t>(1, num_probe_streams);
}

}

BlockNestedLoopProbeTransform::BlockNestedLoopProbeTransform(
    SharedHeader probe_header_,
    SharedHeader output_header_,
    BlockNestedLoopJoinDataPtr data_,
    BlockNestedLoopPredicate predicate_,
    size_t max_block_size_,
    size_t max_block_bytes_,
    JoinAnalyzeMode analyze_mode_,
    size_t num_probe_streams_,
    std::optional<BlockNestedLoopOutputColumns> output_columns_,
    std::optional<SpatialKeyColumn> spatial_key_)
    : IProcessor({probe_header_}, {output_header_})
    , probe_header(std::move(probe_header_))
    , output_header(std::move(output_header_))
    , data(std::move(data_))
    , build_reader(data)
    , predicate(std::move(predicate_))
    , max_block_size(max_block_size_)
    , max_block_bytes(max_block_bytes_)
    , max_retained_build_bytes(maxRetainedBuildBytesPerStream(num_probe_streams_))
    , num_probe_streams(std::max<size_t>(1, num_probe_streams_))
    , rules(data->getRules())
    /// `EXPLAIN ANALYZE matches = 1` asks how many probe rows matched, so it records them where the
    /// result itself has no use for the record.
    , track_probe_row_match(
        rules.keep_unmatched_probe_rows || rules.early_exit_per_probe_row || rules.one_pair_per_probe_row
        || analyze_mode_ == JoinAnalyzeMode::Exact)
    , output_columns(
        output_columns_ ? std::move(*output_columns_) : BlockNestedLoopOutputColumns::all(*probe_header, *data->getHeader()))
    , spatial_key(spatial_key_)
{
    if (output_header->columns() != output_columns.probe.size() + output_columns.build.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Block nested loop join output header [{}] does not consist of the output columns of its inputs [{}] and [{}]",
            output_header->dumpStructure(), probe_header->dumpStructure(), data->getHeader()->dumpStructure());

    for (const auto & required_column : predicate.actions->getRequiredColumnsWithTypes())
        predicate_input_header.insert(ColumnWithTypeAndName(nullptr, required_column.type, required_column.name));
    predicate_input_positions = predicate.actions->getInputPositions(predicate_input_header);
    set_spillables.add(predicate.actions->getActionsDAG());
}

IProcessor::Status BlockNestedLoopProbeTransform::prepare()
{
    auto & output = outputs.front();
    auto & input = inputs.front();

    if (output.isFinished())
    {
        input.close();
        releaseProbeState();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (output_chunk)
    {
        output.push(std::move(*output_chunk));
        output_chunk.reset();
        return Status::PortFull;
    }

    if (walk.has_probe_chunk || pending_probe_chunk)
        return Status::Ready;

    if (input.isFinished())
    {
        output.finish();
        releaseProbeState();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    pending_probe_chunk = input.pull(true);
    return Status::Ready;
}

void BlockNestedLoopProbeTransform::startProbeChunk(Chunk chunk)
{
    walk = {};
    walk.has_probe_chunk = true;
    const size_t num_rows = chunk.getNumRows();
    walk.probe_rows_end = num_rows;
    if (const auto range = chunk.getChunkInfos().extract<ProbeRowsRange>())
    {
        walk.probe_rows_begin = range->begin;
        walk.probe_rows_end = range->begin + range->size;
    }
    const size_t num_rows_to_match = walk.probe_rows_end - walk.probe_rows_begin;
    total_probe_rows += num_rows_to_match;
    ProfileEvents::increment(ProfileEvents::JoinProbeTableRowCount, num_rows_to_match);
    walk.probe_columns = chunk.detachColumns();
    /// The tile indexes into these columns and the output gathers from them; neither is possible
    /// on a Const or Sparse representation.
    for (auto & column : walk.probe_columns)
        column = recursiveRemoveSparse(column->convertToFullColumnIfConst());

    /// A probe chunk with no rows has no pair to evaluate, and unmatched build rows - the only
    /// rows an empty probe side can still produce - are emitted by a stage of their own. It leaves
    /// the walk with no active probe row, which is what ends it.
    if (num_rows_to_match == 0)
        return;

    walk.probe_row_bytes = estimateRowBytes(walk.probe_columns, output_columns.probe, num_rows);

    if (spatial_key)
    {
        spatial_index = data->getSpatialIndex();
        if (spatial_index)
        {
            walk.use_spatial_index = true;
            walk.probe_boxes_begin = walk.probe_rows_begin;
            walk.probe_box_cursor = walk.probe_rows_begin;
            walk.unmatched_probe_cursor = walk.probe_rows_begin;
            if (track_probe_row_match)
                walk.probe_row_matched.resize_fill(num_rows, 0);
            walk.probe_box_reader.emplace(
                walk.probe_columns[spatial_key->position],
                probe_header->getByPosition(spatial_key->position).type,
                *spatial_key);
            return;
        }
    }
    startAllPairs();
}

void BlockNestedLoopProbeTransform::startAllPairs()
{
    const size_t num_rows = walk.probe_rows_end - walk.probe_rows_begin;
    for (auto & column : walk.probe_columns)
        if (column->size() != num_rows)
            column = column->cut(walk.probe_rows_begin, num_rows);

    walk.use_spatial_index = false;
    walk.probe_box_reader.reset();
    walk.probe_rows_begin = 0;
    walk.probe_rows_end = num_rows;
    walk.unmatched_probe_cursor = 0;
    if (track_probe_row_match)
        walk.probe_row_matched.assign(num_rows, UInt8(0));
    walk.active_probe_rows.resize_exact(num_rows);
    iota(walk.active_probe_rows.data(), num_rows, UInt64(0));
}

bool BlockNestedLoopProbeTransform::hasPairsToMatch() const
{
    if (walk.use_spatial_index)
        return walk.candidate_cursor < walk.candidates.size() || walk.probe_box_cursor < walk.probe_rows_end;
    return !walk.active_probe_rows.empty() && walk.build_block_cursor < data->getNumBlocks();
}

void BlockNestedLoopProbeTransform::work()
{
    data->enterProbe();
    SCOPE_EXIT({ data->leaveProbe(); });

    if (pending_probe_chunk)
    {
        auto chunk = std::move(*pending_probe_chunk);
        pending_probe_chunk.reset();
        startProbeChunk(std::move(chunk));
    }

    size_t evaluated_pairs = 0;

    /// How far the walk has got is the cursors themselves: it matches while a probe row is still in
    /// it and a stored block is still ahead, drains what it accumulated, and then - for the kinds
    /// that keep them - emits the probe rows nothing matched.
    while (!output_chunk)
    {
        if (hasPairsToMatch() && !hasFullOutputChunk())
        {
            evaluated_pairs += walk.use_spatial_index ? matchNextCandidates() : matchNextTile();
            if (evaluated_pairs >= WORK_BUDGET_PAIRS)
                return;
            continue;
        }

        if (numPendingPairs() != 0)
        {
            output_chunk = takeMatchedRows();
            continue;
        }

        if (rules.keep_unmatched_probe_rows && walk.unmatched_probe_cursor < walk.probe_rows_end)
        {
            /// A window in which every probe row matched yields nothing; the cursor still advances,
            /// so the walk ends.
            auto chunk = takeUnmatchedProbeRows();
            if (chunk.getNumRows() != 0)
                output_chunk = std::move(chunk);
            continue;
        }

        /// The chunk is fully processed and a new one may be pulled. Its matched probe rows are
        /// counted here, where the record of them is complete and about to be dropped.
        if (track_probe_row_match)
            total_matched_probe_rows += countBytesInFilter(walk.probe_row_matched);
        walk.has_probe_chunk = false;
        walk.probe_columns.clear();
        walk.current_build_block.reset();
        return;
    }
}

std::optional<UInt64> BlockNestedLoopProbeTransform::getMatchedProbeRows() const
{
    if (!track_probe_row_match)
        return {};
    return total_matched_probe_rows;
}

/// TODO: prune tiles by interval arithmetic over the condition against the min/max of the tile's
/// values on each side, to skip a provably-empty tile and to shortcut a provably-all-true one without
/// evaluating the condition on it at all.
size_t BlockNestedLoopProbeTransform::matchNextTile()
{
    /// Every path that empties the walk also puts the build cursor past the last block, so a tile is
    /// never asked for once there is no probe row left to build one from.
    chassert(!walk.active_probe_rows.empty());

    if (!walk.current_build_block)
    {
        walk.current_build_block = build_reader.read(walk.build_block_cursor);
        walk.build_row_bytes
            = estimateRowBytes(walk.current_build_block->columns, output_columns.build, walk.current_build_block->num_rows);
    }

    const auto & block = *walk.current_build_block;
    const size_t block_rows = block.num_rows;
    /// The tile is sized in pairs, independently of the output limit: it bounds the columns the
    /// condition is evaluated on, while the output chunk is cut to `max_block_size` when the
    /// accumulated pairs are materialized. Both sides are windowed, so a probe chunk larger than the
    /// budget is swept in several passes over the same build rows.
    /// The build sub-range is sized from the widest window of the sweep rather than from the one at
    /// hand: a narrower last window must not reach further into the block than the windows before
    /// it, or the build rows in between would be left out of the walk.
    const size_t probe_window_rows = std::min<size_t>(walk.active_probe_rows.size(), TILE_PAIRS);
    const size_t tile_probe_rows = std::min(walk.active_probe_rows.size() - walk.probe_window_cursor, probe_window_rows);
    const size_t build_rows_per_tile = probe_window_rows >= MIN_PROBE_WINDOW_PAIRS
        ? 1
        : std::max<size_t>(1, TILE_PAIRS / probe_window_rows);
    const size_t tile_build_rows = std::min(block_rows - walk.build_row_cursor, build_rows_per_tile);
    const size_t tile_rows = tile_probe_rows * tile_build_rows;

    /// A single build row is a constant for the whole tile, so the pairs need no build index of
    /// their own, and the probe index is the window of the walk itself rather than a value repeated
    /// per build row.
    const bool tile_is_single_build_row = tile_build_rows == 1;
    /// With nothing dropped from the walk on top of that, the probe side is a range of the chunk and
    /// needs no index at all.
    const bool probe_window_is_range = tile_is_single_build_row && walk.active_probe_rows.size() == walk.probe_rows_end;

    ColumnPtr probe_tile;
    ColumnPtr build_tile;
    if (tile_is_single_build_row)
    {
        if (!probe_window_is_range)
        {
            auto probe_tile_indexes = ColumnUInt64::create();
            probe_tile_indexes->getData().insert(
                walk.active_probe_rows.begin() + walk.probe_window_cursor,
                walk.active_probe_rows.begin() + walk.probe_window_cursor + tile_probe_rows);
            probe_tile = std::move(probe_tile_indexes);
        }
    }
    else
    {
        auto probe_tile_indexes = ColumnUInt64::create();
        auto build_tile_indexes = ColumnUInt64::create();
        auto & probe_values = probe_tile_indexes->getData();
        auto & build_values = build_tile_indexes->getData();
        probe_values.resize_exact(tile_rows);
        build_values.resize_exact(tile_rows);

        /// The tile is probe-row major: pair `i * tile_build_rows + j` is the `i`-th probe row still
        /// in the walk against the `j`-th build row of the tile. A build row's index into the
        /// block's columns is its position in the block, so the first row's indexes are the
        /// sub-range itself and every later row repeats them.
        iota(build_values.data(), tile_build_rows, UInt64(walk.build_row_cursor));
        for (size_t i = 0; i < tile_probe_rows; ++i)
        {
            const size_t offset = i * tile_build_rows;
            if (i != 0)
                std::copy_n(build_values.begin(), tile_build_rows, build_values.begin() + offset);
            std::fill_n(probe_values.begin() + offset, tile_build_rows, walk.active_probe_rows[walk.probe_window_cursor + i]);
        }

        probe_tile = std::move(probe_tile_indexes);
        build_tile = std::move(build_tile_indexes);
    }

    Columns condition_inputs;
    condition_inputs.reserve(predicate.inputs.size());
    for (const auto & source : predicate.inputs)
    {
        const bool from_probe = source.side == 0;
        const auto & column = from_probe ? walk.probe_columns[source.position] : block.columns[source.position];
        if (from_probe && probe_window_is_range)
            condition_inputs.push_back(tile_probe_rows == walk.probe_rows_end
                ? column
                : column->cut(walk.probe_window_cursor, tile_probe_rows));
        else if (!from_probe && tile_is_single_build_row)
            condition_inputs.push_back(tileColumnFromSingleRow(column, walk.build_row_cursor, tile_rows));
        else
            condition_inputs.push_back(tileColumn(column, from_probe ? probe_tile : build_tile));
    }

    const ColumnPtr condition = evaluateCondition(std::move(condition_inputs), tile_rows);

    /// A NULL condition value is not a match, which is what `FilterDescription` makes of the null
    /// map of a `Nullable` condition column; it also materializes a `Const`, `LowCardinality` or
    /// `Sparse` one.
    FilterDescription matched(*condition);
    if (const size_t num_matched = matched.countBytesInFilter(); num_matched != 0)
    {
        if (tile_is_single_build_row)
        {
            /// Every pair of the tile is against the row the build cursor is on.
            ColumnPtr matched_probe_rows;
            if (probe_window_is_range)
            {
                /// Pair `i` is probe row `probe_window_cursor + i`.
                auto matched_probe_indexes = ColumnUInt64::create();
                auto & matched_probe_values = matched_probe_indexes->getData();
                matched_probe_values.reserve_exact(num_matched);
                const auto & filter = *matched.data;
                for (size_t i = 0; i < tile_rows; ++i)
                {
                    if (filter[i])
                        matched_probe_values.push_back(walk.probe_window_cursor + i);
                }
                matched_probe_rows = std::move(matched_probe_indexes);
            }
            else
                matched_probe_rows = matched.filter(*probe_tile, num_matched);

            auto matched_build_rows = ColumnUInt64::create();
            matched_build_rows->getData().resize_fill(num_matched, walk.build_row_cursor);
            appendMatchedPairs(*matched_probe_rows, *matched_build_rows, num_matched);
        }
        else
            appendMatchedPairs(*matched.filter(*probe_tile, num_matched), *matched.filter(*build_tile, num_matched), num_matched);
    }

    /// The build rows are only left behind once every probe row still in the walk has been matched
    /// against them. That keeps the order a pair is seen in - and with it which pair a strictness
    /// that takes one per row settles on - the same as it would be for a single-window sweep.
    walk.probe_window_cursor += tile_probe_rows;
    if (walk.probe_window_cursor < walk.active_probe_rows.size())
        return tile_rows;
    walk.probe_window_cursor = 0;

    walk.build_row_cursor += tile_build_rows;
    if (walk.build_row_cursor >= block_rows)
    {
        walk.build_row_cursor = 0;
        ++walk.build_block_cursor;
        walk.current_build_block.reset();
    }

    if (rules.early_exit_per_probe_row)
    {
        dropMatchedProbeRows();
        /// Every probe row of the chunk has its match: no build row further on can change the
        /// result, so the walk ends here and gives up the block it was in.
        if (walk.active_probe_rows.empty())
            walk.current_build_block.reset();
    }

    return tile_rows;
}

ColumnPtr BlockNestedLoopProbeTransform::evaluateCondition(Columns condition_inputs, size_t num_pairs) const
{
    size_t num_rows = num_pairs;
    Columns condition = predicate.actions->executeOnColumns(
        std::move(condition_inputs), predicate_input_header, predicate_input_positions, num_rows);
    /// The condition answers one candidate pair per row of the tile. The step constructor rejects
    /// the one function that can break that, so a mismatch here is a bug rather than a bad query.
    if (num_rows != num_pairs)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Block nested loop join condition returned {} rows for a tile of {} candidate pairs", num_rows, num_pairs);
    return condition.at(0);
}

static UInt64 packPair(UInt64 major, UInt64 minor)
{
    return (major << 32) | minor;
}

static UInt32 majorRow(UInt64 pair)
{
    return static_cast<UInt32>(pair >> 32);
}

static UInt32 minorRow(UInt64 pair)
{
    return static_cast<UInt32>(pair);
}

void BlockNestedLoopProbeTransform::findCandidates()
{
    walk.candidates.clear();
    walk.candidate_cursor = 0;
    walk.candidate_block_end = 0;
    walk.probe_is_major = false;
    walk.tiles_span_blocks = false;

    const bool is_first_batch = walk.probe_box_cursor == walk.probe_rows_begin && walk.search.isFinished();
    size_t num_probe_rows_with_candidates = 0;
    size_t repeated_probe_bytes = 0;
    PaddedPODArray<UInt32> build_rows;
    while (walk.probe_box_cursor < walk.probe_rows_end && walk.candidates.size() < MAX_CANDIDATE_PAIRS)
    {
        const size_t probe_row = walk.probe_box_cursor;
        if (probe_row == walk.probe_boxes_begin + walk.probe_boxes.size())
        {
            walk.probe_boxes_begin = probe_row;
            walk.probe_box_reader->read(probe_row, std::min(probe_row + PROBE_BOXES_SLICE, walk.probe_rows_end), walk.probe_boxes);
        }

        const bool is_settled = rules.early_exit_per_probe_row && walk.probe_row_matched[probe_row];
        if (is_settled)
        {
            walk.search = {};
            ++walk.probe_box_cursor;
            continue;
        }

        if (walk.search.isFinished())
            spatial_index->start(walk.search, walk.probe_boxes[probe_row - walk.probe_boxes_begin]);

        const size_t size_before = walk.candidates.size();
        while (!walk.search.isFinished() && walk.candidates.size() < MAX_CANDIDATE_PAIRS)
        {
            build_rows.clear();
            spatial_index->next(walk.search, build_rows);
            for (const UInt32 build_row : build_rows)
                walk.candidates.push_back(packPair(build_row, probe_row));
        }
        if (const size_t num_pairs = walk.candidates.size() - size_before)
        {
            ++num_probe_rows_with_candidates;
            for (const auto & source : predicate.inputs)
                if (source.side == 0)
                    repeated_probe_bytes += num_pairs * walk.probe_columns[source.position]->byteSizeAt(probe_row);
        }

        /// An unfinished search goes on with the next batch.
        if (walk.search.isFinished())
            ++walk.probe_box_cursor;
    }

    if (walk.candidates.empty())
        return;

    /// When most of the pairs are candidates, going over all pairs is cheaper than collecting and sorting them. Nothing of the
    /// chunk is evaluated yet, so it can still be done.
    const size_t num_searched_rows = walk.probe_box_cursor - walk.probe_rows_begin + !walk.search.isFinished();
    if (is_first_batch && walk.candidates.size() >= MAX_CANDIDATE_PAIRS
        && walk.candidates.size() >= num_searched_rows * data->getTotalRows() / 2)
    {
        walk.candidates.clear();
        startAllPairs();
        return;
    }

    RadixSort<RadixSortUIntTraits<UInt64>>::executeLSD(walk.candidates.data(), walk.candidates.size());

    /// The side with fewer different rows is the one to group by, since its rows are the ones that repeat.
    size_t num_build_rows_with_candidates = 1;
    for (size_t i = 1; i < walk.candidates.size(); ++i)
        num_build_rows_with_candidates += majorRow(walk.candidates[i]) != majorRow(walk.candidates[i - 1]);

    if (num_probe_rows_with_candidates >= num_build_rows_with_candidates)
        return;

    walk.probe_is_major = true;

    /// The pairs of one probe row can be spread thinly over many blocks. Blocks that stay in memory can be visited in any
    /// order, so such pairs are evaluated together, with the probe row as a constant. Other blocks are read one by one.
    walk.tiles_span_blocks = repeated_probe_bytes / walk.candidates.size() >= MIN_REPEATED_PAIR_BYTES_TO_SPAN_BLOCKS
        && std::ranges::all_of(
            std::views::iota(size_t{0}, data->getNumBlocks()), [&](size_t index) { return data->isBlockSharedInMemory(index); });
    if (walk.tiles_span_blocks)
    {
        if (build_input_row_bytes.empty())
        {
            build_input_row_bytes.reserve(data->getNumBlocks());
            for (size_t i = 0; i < data->getNumBlocks(); ++i)
            {
                const auto block = build_reader.read(i);
                build_input_row_bytes.push_back(conditionInputRowBytes(1, block->columns, block->num_rows));
            }
        }

        for (auto & pair : walk.candidates)
            pair = packPair(minorRow(pair), majorRow(pair));
        /// The pairs of a single probe row are in the order of the build rows already.
        if (num_probe_rows_with_candidates > 1)
            RadixSort<RadixSortUIntTraits<UInt64>>::executeLSD(walk.candidates.data(), walk.candidates.size());
        walk.candidate_block_end = walk.candidates.size();
        return;
    }

    const auto & row_offsets = data->getRowOffsets();
    for (size_t begin = 0; begin < walk.candidates.size();)
    {
        const UInt64 block_end_row = *std::ranges::upper_bound(row_offsets, majorRow(walk.candidates[begin]));
        size_t end = begin;
        for (; end < walk.candidates.size() && majorRow(walk.candidates[end]) < block_end_row; ++end)
            walk.candidates[end] = packPair(minorRow(walk.candidates[end]), majorRow(walk.candidates[end]));
        RadixSort<RadixSortUIntTraits<UInt64>>::executeLSD(walk.candidates.data() + begin, end - begin);
        begin = end;
    }
}

void BlockNestedLoopProbeTransform::setCurrentBuildBlock(size_t block_index)
{
    if (walk.current_build_block && walk.build_block_cursor == block_index)
        return;
    walk.current_build_block.reset();
    walk.build_block_cursor = block_index;
    walk.current_build_block = build_reader.read(block_index);
    walk.build_row_bytes
        = estimateRowBytes(walk.current_build_block->columns, output_columns.build, walk.current_build_block->num_rows);
}

size_t BlockNestedLoopProbeTransform::conditionInputRowBytes(size_t side, const Columns & columns, size_t num_rows) const
{
    size_t bytes = 0;
    for (const auto & source : predicate.inputs)
        if (source.side == side)
            bytes += estimateRowBytes({columns[source.position]}, num_rows);
    return bytes;
}

/// Calls `callback` with the number of a block, and the begin and the end of a run of consecutive `rows` in this block.
template <typename Callback>
static void forEachRunOfOneBlock(std::span<const UInt64> rows, std::span<const size_t> row_offsets, Callback && callback)
{
    for (size_t begin = 0; begin < rows.size();)
    {
        const size_t block_index = std::ranges::upper_bound(row_offsets, rows[begin]) - row_offsets.begin() - 1;
        size_t end = begin + 1;
        while (end < rows.size() && rows[end] >= row_offsets[block_index] && rows[end] < row_offsets[block_index + 1])
            ++end;
        callback(block_index, begin, end);
        begin = end;
    }
}

ColumnPtr BlockNestedLoopProbeTransform::gatherBuildRows(
    size_t position, std::span<const UInt64> rows, BuildSideBlockReader & reader) const
{
    const auto & row_offsets = data->getRowOffsets();
    auto result = data->getHeader()->getByPosition(position).type->createColumn();
    result->reserve(rows.size());
    forEachRunOfOneBlock(rows, row_offsets, [&](size_t block_index, size_t begin, size_t end)
    {
        const auto block = reader.read(block_index);
        const auto & column = block->columns[position];
        const size_t offset = row_offsets[block_index];
        /// The store keeps `Replicated` columns as they are, and only some of the blocks can have them.
        if (column->isReplicated())
        {
            auto indexes = ColumnUInt64::create();
            indexes->getData().reserve_exact(end - begin);
            for (size_t i = begin; i < end; ++i)
                indexes->getData().push_back(rows[i] - offset);
            result->insertRangeFrom(*column->index(*indexes, 0)->convertToFullColumnIfReplicated(), 0, end - begin);
            return;
        }

        for (size_t i = begin; i < end; ++i)
            result->insertFrom(*column, rows[i] - offset);
    });
    return result;
}

void BlockNestedLoopProbeTransform::appendMatchedPairsOfManyBlocks(const IColumn & matched_probe, const IColumn & matched_build)
{
    const auto & probe_values = assert_cast<const ColumnUInt64 &>(matched_probe).getData();
    const auto & build_values = assert_cast<const ColumnUInt64 &>(matched_build).getData();
    const auto & row_offsets = data->getRowOffsets();
    /// The runs can be short, so they share the memory.
    auto probe_rows = ColumnUInt64::create();
    auto build_rows = ColumnUInt64::create();
    forEachRunOfOneBlock({build_values.data(), build_values.size()}, row_offsets, [&](size_t block_index, size_t begin, size_t end)
    {
        probe_rows->getData().assign(probe_values.begin() + begin, probe_values.begin() + end);
        build_rows->getData().clear();
        for (size_t i = begin; i < end; ++i)
            build_rows->getData().push_back(build_values[i] - row_offsets[block_index]);

        setCurrentBuildBlock(block_index);
        appendMatchedPairs(*probe_rows, *build_rows, end - begin);
    });
}

BlockNestedLoopProbeTransform::CandidateTile BlockNestedLoopProbeTransform::takeCandidateTile(size_t max_tile_pairs)
{
    const auto & row_offsets = data->getRowOffsets();
    auto build_row_of = [&](UInt64 pair) { return walk.probe_is_major ? minorRow(pair) : majorRow(pair); };
    auto probe_row_of = [&](UInt64 pair) { return walk.probe_is_major ? majorRow(pair) : minorRow(pair); };

    if (walk.candidate_cursor == walk.candidate_block_end)
    {
        const auto next_block = std::ranges::upper_bound(row_offsets, build_row_of(walk.candidates[walk.candidate_cursor]));
        const size_t block_index = next_block - row_offsets.begin() - 1;
        setCurrentBuildBlock(block_index);
        walk.candidate_block_end = std::partition_point(
            walk.candidates.begin() + walk.candidate_cursor, walk.candidates.end(),
            [&](UInt64 pair) { return build_row_of(pair) < *next_block; }) - walk.candidates.begin();
    }

    /// There is no current block for a tile that spans many of them, and the build rows keep their global numbers.
    const size_t block_row_offset = walk.tiles_span_blocks ? 0 : row_offsets[walk.build_block_cursor];

    /// What repeating the inputs of the condition costs for one pair. The rows of one block can be much larger than those of
    /// another, so a tile that spans blocks is cut below, where the block of every pair is known.
    const size_t probe_input_bytes = conditionInputRowBytes(0, walk.probe_columns, walk.probe_columns.front()->size());
    const size_t build_input_bytes = walk.tiles_span_blocks
        ? 0
        : conditionInputRowBytes(1, walk.current_build_block->columns, walk.current_build_block->num_rows);
    const size_t major_input_bytes = walk.probe_is_major ? probe_input_bytes : build_input_bytes;
    const size_t minor_input_bytes = walk.probe_is_major ? build_input_bytes : probe_input_bytes;
    auto max_pairs = [&](size_t bytes_per_pair)
    {
        return std::clamp<size_t>(MAX_CANDIDATE_TILE_BYTES / std::max<size_t>(1, bytes_per_pair), 1, max_tile_pairs);
    };

    auto find_group_end = [&](size_t begin)
    {
        size_t end = begin + 1;
        while (end < walk.candidate_block_end && majorRow(walk.candidates[end]) == majorRow(walk.candidates[begin]))
            ++end;
        return end;
    };

    /// The average says little about a single geometry, so the size of the major row is exact.
    auto is_worth_constant = [&](size_t begin, size_t end)
    {
        if (end - begin >= MIN_PAIRS_WITH_CONSTANT_ROW)
            return true;
        size_t bytes = 0;
        for (const auto & source : predicate.inputs)
        {
            if ((source.side == 0) != walk.probe_is_major)
                continue;
            const size_t row = majorRow(walk.candidates[begin]) - (walk.probe_is_major ? 0 : block_row_offset);
            bytes += (walk.probe_is_major ? walk.probe_columns : walk.current_build_block->columns)[source.position]->byteSizeAt(row);
        }
        return (end - begin) * bytes >= MIN_REPEATED_BYTES_WITH_CONSTANT_ROW;
    };

    /// Either one row with many pairs, or any number of rows with few pairs each.
    const size_t tile_begin = walk.candidate_cursor;
    size_t tile_end = find_group_end(tile_begin);
    const bool major_is_constant = is_worth_constant(tile_begin, tile_end);
    if (major_is_constant)
    {
        tile_end = std::min(tile_end, tile_begin + max_pairs(minor_input_bytes));
    }
    else
    {
        const size_t limit = tile_begin + max_pairs(major_input_bytes + minor_input_bytes);
        while (tile_end < std::min(limit, walk.candidate_block_end))
        {
            const size_t group_end = find_group_end(tile_end);
            if (is_worth_constant(tile_end, group_end))
                break;
            tile_end = group_end;
        }
        tile_end = std::min(tile_end, limit);
    }

    auto probe_indexes = ColumnUInt64::create();
    auto build_indexes = ColumnUInt64::create();
    auto & probe_rows = probe_indexes->getData();
    auto & build_rows = build_indexes->getData();
    probe_rows.reserve(tile_end - tile_begin);
    build_rows.reserve(tile_end - tile_begin);
    size_t tile_bytes = 0;
    size_t block_index = 0;
    for (size_t i = tile_begin; i < tile_end; ++i)
    {
        const size_t probe_row = probe_row_of(walk.candidates[i]);
        const size_t build_row = build_row_of(walk.candidates[i]);
        if (rules.early_exit_per_probe_row && walk.probe_row_matched[probe_row])
            continue;

        if (walk.tiles_span_blocks)
        {
            if (build_row < row_offsets[block_index] || build_row >= row_offsets[block_index + 1])
                block_index = std::ranges::upper_bound(row_offsets, build_row) - row_offsets.begin() - 1;
            tile_bytes += build_input_row_bytes[block_index] + (major_is_constant ? 0 : probe_input_bytes);
            if (tile_bytes > MAX_CANDIDATE_TILE_BYTES && !probe_rows.empty())
            {
                tile_end = i;
                break;
            }
        }

        probe_rows.push_back(probe_row);
        build_rows.push_back(build_row - block_row_offset);
    }
    walk.candidate_cursor = tile_end;
    return {std::move(probe_indexes), std::move(build_indexes), major_is_constant};
}

ColumnPtr BlockNestedLoopProbeTransform::evaluateCandidateTile(const CandidateTile & tile, BuildSideBlockReader & reader) const
{
    const auto & probe_rows = assert_cast<const ColumnUInt64 &>(*tile.probe_rows).getData();
    const auto & build_rows = assert_cast<const ColumnUInt64 &>(*tile.build_rows).getData();
    const size_t num_pairs = probe_rows.size();

    Columns condition_inputs;
    condition_inputs.reserve(predicate.inputs.size());
    for (const auto & source : predicate.inputs)
    {
        const bool from_probe = source.side == 0;
        if (!from_probe && walk.tiles_span_blocks)
        {
            condition_inputs.push_back(gatherBuildRows(source.position, {build_rows.data(), build_rows.size()}, reader));
            continue;
        }

        const auto & column = (from_probe ? walk.probe_columns : walk.current_build_block->columns)[source.position];
        if (tile.major_is_constant && from_probe == walk.probe_is_major)
            condition_inputs.push_back(tileColumnFromSingleRow(column, from_probe ? probe_rows[0] : build_rows[0], num_pairs));
        else
            condition_inputs.push_back(tileColumn(column, from_probe ? tile.probe_rows : tile.build_rows));
    }

    return evaluateCondition(std::move(condition_inputs), num_pairs);
}

size_t BlockNestedLoopProbeTransform::matchNextCandidates()
{
    if (walk.candidate_cursor == walk.candidates.size())
    {
        findCandidates();
        if (walk.candidates.empty())
            return 0;
    }

    /// One probe row can have most of the pairs of the join, and a small probe side is a single chunk. When the other streams
    /// have nothing to do, this one evaluates several tiles at a time with their threads. The tiles either span blocks or are
    /// all of the current block. A match must not exclude the pairs of the next tiles then.
    const size_t num_threads
        = rules.early_exit_per_probe_row ? 1 : std::max<size_t>(1, num_probe_streams / data->getNumActiveProbes());
    const size_t max_tiles = num_threads == 1 ? 1 : num_threads * TILES_PER_THREAD;
    const size_t max_tile_pairs = num_threads == 1
        ? TILE_PAIRS
        : std::clamp((walk.candidates.size() - walk.candidate_cursor) / num_threads, MIN_PAIRS_PER_THREAD, TILE_PAIRS);

    VectorWithMemoryTracking<CandidateTile> tiles;
    size_t num_pairs = 0;
    do
    {
        auto tile = takeCandidateTile(max_tile_pairs);
        if (tile.probe_rows->empty())
            continue;
        num_pairs += tile.probe_rows->size();
        tiles.push_back(std::move(tile));
    } while (tiles.size() < max_tiles && walk.candidate_cursor < walk.candidate_block_end);

    Columns conditions(tiles.size());
    if (tiles.size() == 1)
    {
        conditions[0] = evaluateCandidateTile(tiles[0], build_reader);
    }
    else if (tiles.size() > 1)
    {
        ThreadPoolCallbackRunnerLocal<void> runner(data->getProbePool(num_probe_streams), ThreadName::SPATIAL_JOIN);
        for (size_t i = 0; i < tiles.size(); ++i)
            runner.enqueueAndKeepTrack([this, &tiles, &conditions, i]
            {
                BuildSideBlockReader reader(data);
                conditions[i] = evaluateCandidateTile(tiles[i], reader);
            });
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    for (size_t i = 0; i < tiles.size(); ++i)
    {
        FilterDescription matched(*conditions[i]);
        const size_t num_matched = matched.countBytesInFilter();
        if (num_matched == 0)
            continue;

        const auto matched_probe = matched.filter(*tiles[i].probe_rows, num_matched);
        const auto matched_build = matched.filter(*tiles[i].build_rows, num_matched);
        if (walk.tiles_span_blocks)
            appendMatchedPairsOfManyBlocks(*matched_probe, *matched_build);
        else
            appendMatchedPairs(*matched_probe, *matched_build, num_matched);
    }

    return num_pairs;
}

void BlockNestedLoopProbeTransform::appendMatchedPairs(
    const IColumn & matched_probe, const IColumn & matched_build, size_t num_matched)
{
    const auto & probe_values = assert_cast<const ColumnUInt64 &>(matched_probe).getData();
    const auto & build_values = assert_cast<const ColumnUInt64 &>(matched_build).getData();
    /// A row's index into its block's columns is also its position in the block, so the global row
    /// number the flags are indexed by is just the block's row offset plus it.
    const size_t block_row_offset = rules.flag_matched_build_rows ? data->getRowOffsets()[walk.build_block_cursor] : 0;

    if (rules.takes_every_pair)
    {
        walk.matched_probe_rows.insert(probe_values.begin(), probe_values.end());
        walk.matched_build_rows.insert(build_values.begin(), build_values.end());
        addBuildRun(num_matched);

        if (track_probe_row_match)
            for (auto probe_row : probe_values)
                walk.probe_row_matched[probe_row] = 1;

        if (rules.flag_matched_build_rows)
            for (auto build_row : build_values)
                data->setBuildRowMatched(block_row_offset + build_row);

        return;
    }

    /// The tile is probe-row major, so a probe row's first match comes before its others, and a
    /// build row goes to the earliest probe row of the tile that matched it.
    size_t num_selected = 0;
    for (size_t i = 0; i < num_matched; ++i)
    {
        const UInt64 probe_row = probe_values[i];
        const UInt64 build_row = build_values[i];

        /// Both limits have to hold, and the build row is claimed only where it would settle the
        /// probe row - so a probe row whose match is already spoken for keeps looking instead of
        /// taking a build row away from a row that could still use it.
        const bool selected = !rules.emits_no_pairs
            && (!rules.one_pair_per_probe_row || !walk.probe_row_matched[probe_row])
            && (!rules.claim_build_rows || data->claimBuildRow(block_row_offset + build_row));

        /// A probe row of an `ANY INNER` - the one kind limited on both sides - counts as matched
        /// only once it has its pair; otherwise a match is final, and the build rows it passed over
        /// stay behind.
        if (track_probe_row_match && (selected || !(rules.one_pair_per_probe_row && rules.claim_build_rows)))
            walk.probe_row_matched[probe_row] = 1;
        /// A claim flags the build row itself; the other selections flag the rows they matched but
        /// did not take, so that the stage after the probe does not report them as unmatched.
        if (rules.flag_matched_build_rows && !rules.claim_build_rows)
            data->setBuildRowMatched(block_row_offset + build_row);

        if (selected)
        {
            walk.matched_probe_rows.push_back(probe_row);
            walk.matched_build_rows.push_back(build_row);
            ++num_selected;
        }
    }

    if (num_selected != 0)
        addBuildRun(num_selected);
}

void BlockNestedLoopProbeTransform::addBuildRun(size_t length)
{
    if (!walk.build_runs.empty() && walk.build_runs.back().block_index == walk.build_block_cursor)
    {
        walk.build_runs.back().length += length;
        return;
    }

    /// A block the store hands out as it is costs the run nothing; one it had to decompress or read
    /// back from disk lives only as long as the run holds it.
    const size_t retained_bytes
        = data->isBlockSharedInMemory(walk.build_block_cursor) ? 0 : walk.current_build_block->allocatedBytes();
    walk.retained_build_bytes += retained_bytes;
    walk.build_runs.push_back({walk.build_block_cursor, length, walk.current_build_block, retained_bytes});
}

void BlockNestedLoopProbeTransform::dropMatchedProbeRows()
{
    size_t kept = 0;
    for (auto probe_row : walk.active_probe_rows)
        if (!walk.probe_row_matched[probe_row])
            walk.active_probe_rows[kept++] = probe_row;
    walk.active_probe_rows.resize(kept);
}

bool BlockNestedLoopProbeTransform::hasFullOutputChunk() const
{
    if (max_block_size != 0 && numPendingPairs() >= max_block_size)
        return true;
    if (max_block_bytes != 0 && numPendingPairs() * (walk.probe_row_bytes + walk.build_row_bytes) >= max_block_bytes)
        return true;
    /// The pending pairs keep alive every materialized block they came from; emitting them early
    /// releases those blocks, so that a selective condition does not pin the whole build side.
    ///
    /// The limit is the step's budget divided among its probe streams. A stream holds at most that plus
    /// the block it is walking, which it needs whether or not any of its pairs survived yet; for the
    /// same reason the pairs of a single block are always emitted together. A block several streams
    /// pin is counted by each of them, which overstates what is held rather than understating it.
    return walk.build_runs.size() > 1 && walk.retained_build_bytes >= max_retained_build_bytes;
}

size_t BlockNestedLoopProbeTransform::maxOutputChunkRows(size_t row_bytes) const
{
    /// One tile's worth of pairs is accumulated before the size of the pending output is looked at
    /// again, so the byte limit has to cut the chunk here as well, not only stop the accumulation.
    return outputChunkRowLimit(max_block_size, max_block_bytes, row_bytes);
}

Chunk BlockNestedLoopProbeTransform::takeMatchedRows()
{
    const size_t total_rows = numPendingPairs();
    const size_t num_rows = std::min(total_rows, maxOutputChunkRows(walk.probe_row_bytes + walk.build_row_bytes));
    chassert(num_rows != 0);

    const auto * pending_probe_begin = walk.matched_probe_rows.begin() + walk.matched_rows_offset;
    const auto * pending_build_begin = walk.matched_build_rows.begin() + walk.matched_rows_offset;

    Columns result;
    result.reserve(output_header->columns());

    /// The probe half of the chunk: the pending pairs' probe rows, gathered from the probe chunk. The
    /// scope releases the gather indexes before the build side allocates its own.
    {
        auto indexes = ColumnUInt64::create();
        indexes->getData().insert(pending_probe_begin, pending_probe_begin + num_rows);
        for (const size_t position : output_columns.probe)
            result.push_back(walk.probe_columns[position]->index(*indexes, 0));
    }

    /// The pairs of one output chunk can span several stored blocks; each group is gathered from
    /// its own block and the pieces are concatenated. A single group is the common case and needs
    /// no concatenation.
    VectorWithMemoryTracking<BuildRun> emitted_runs;
    for (size_t rest = num_rows; rest != 0;)
    {
        const auto & run = walk.build_runs.at(emitted_runs.size());
        const size_t length = std::min(rest, run.length);
        emitted_runs.push_back({run.block_index, length, run.block});
        rest -= length;
    }

    /// The gather indexes of a group are the same for every column of its block, so they are built once, by the first column
    /// that needs them.
    VectorWithMemoryTracking<ColumnPtr> emitted_run_indexes(emitted_runs.size());
    auto gather_run = [&](const IColumn & column, size_t run_index, const UInt64 * rows_begin)
    {
        auto & run_indexes = emitted_run_indexes[run_index];
        if (!run_indexes)
        {
            auto indexes = ColumnUInt64::create();
            indexes->getData().insert(rows_begin, rows_begin + emitted_runs[run_index].length);
            run_indexes = std::move(indexes);
        }
        return column.index(*run_indexes, 0);
    };

    for (const size_t i : output_columns.build)
    {
        if (emitted_runs.size() == 1)
        {
            result.push_back(gather_run(*emitted_runs[0].block->columns[i], 0, pending_build_begin));
            continue;
        }

        auto target = data->getHeader()->getByPosition(i).type->createColumn();
        target->reserve(num_rows);
        const auto * rows_begin = pending_build_begin;
        for (size_t run_index = 0; run_index < emitted_runs.size(); ++run_index)
        {
            const auto & run = emitted_runs[run_index];
            const auto & column = *run.block->columns[i];
            if (run.length < MIN_RUN_ROWS_TO_GATHER && !column.isReplicated())
            {
                for (size_t row = 0; row < run.length; ++row)
                    target->insertFrom(column, rows_begin[row]);
            }
            else
            {
                const auto part = gather_run(column, run_index, rows_begin)->convertToFullColumnIfReplicated();
                target->insertRangeFrom(*part, 0, part->size());
            }
            rows_begin += run.length;
        }
        result.push_back(std::move(target));
    }

    walk.matched_rows_offset += num_rows;
    dropEmittedPairs();
    for (const auto & run : emitted_runs)
    {
        if (walk.build_runs.front().length == run.length)
        {
            walk.retained_build_bytes -= walk.build_runs.front().retained_bytes;
            walk.build_runs.pop_front();
        }
        else
            walk.build_runs.front().length -= run.length;
    }

    ProfileEvents::increment(ProfileEvents::JoinResultRowCount, num_rows);

    Chunk chunk;
    chunk.setColumns(std::move(result), num_rows);
    return chunk;
}

void BlockNestedLoopProbeTransform::dropEmittedPairs()
{
    /// Moving the pairs still pending costs what they are, so the prefix is only dropped once it is
    /// at least as large as they are: over the drain of one tile that amounts to moving each pair a
    /// constant number of times, rather than once per output chunk cut from the tile.
    if (walk.matched_rows_offset < numPendingPairs())
        return;

    if (walk.matched_rows_offset == walk.matched_probe_rows.size())
    {
        walk.matched_probe_rows.clear();
        walk.matched_build_rows.clear();
    }
    else
    {
        walk.matched_probe_rows.erase(walk.matched_probe_rows.begin(), walk.matched_probe_rows.begin() + walk.matched_rows_offset);
        walk.matched_build_rows.erase(walk.matched_build_rows.begin(), walk.matched_build_rows.begin() + walk.matched_rows_offset);
    }

    walk.matched_rows_offset = 0;
}

/// `rows` copies of the type default, which for an `Enum` is its smallest value rather than the column's zero.
static MutableColumnPtr createDefaultsColumn(const DataTypePtr & type, size_t rows)
{
    auto column = type->createColumn();
    if (type->isDefaultInsertTrivial())
        column->insertManyDefaults(rows);
    else
        JoinCommon::addDefaultValues(*column, type, rows);
    return column;
}

Chunk BlockNestedLoopProbeTransform::takeUnmatchedProbeRows()
{
    auto indexes = ColumnUInt64::create();
    auto & unmatched = indexes->getData();
    /// The byte limit counts the probe side alone: what the padded build columns cost is a matter of
    /// their defaults, which for most types is nothing worth measuring.
    const size_t limit = maxOutputChunkRows(walk.probe_row_bytes);
    while (walk.unmatched_probe_cursor < walk.probe_rows_end && unmatched.size() < limit)
    {
        if (!walk.probe_row_matched[walk.unmatched_probe_cursor])
            unmatched.push_back(walk.unmatched_probe_cursor);
        ++walk.unmatched_probe_cursor;
    }

    if (unmatched.empty())
        return {};

    Columns result;
    result.reserve(output_header->columns());
    for (const size_t position : output_columns.probe)
        result.push_back(walk.probe_columns[position]->index(*indexes, 0));

    /// The default of the column type, which is NULL where `addToNullableIfNeeded` made the padded
    /// side's columns `Nullable` in the pre-join actions.
    for (const size_t position : output_columns.build)
        result.push_back(createDefaultsColumn(data->getHeader()->getByPosition(position).type, unmatched.size()));

    ProfileEvents::increment(ProfileEvents::JoinResultRowCount, unmatched.size());

    Chunk chunk;
    chunk.setColumns(std::move(result), unmatched.size());
    return chunk;
}

void BlockNestedLoopProbeTransform::releaseProbeState()
{
    /// A finished processor is only destroyed with the pipeline, and the stage that emits the
    /// unmatched build rows runs after this one: the pairs accumulated for a chunk that will not be
    /// emitted, and above all the stored blocks they pinned, must not stay charged to the query
    /// until then.
    build_reader.release();
    walk = {};
    pending_probe_chunk.reset();
    output_chunk.reset();
}

/// How many of the output columns come from the probe side, which is what this stage pads.
static size_t probeColumnCount(const Block & output_header, size_t num_build_columns)
{
    if (output_header.columns() < num_build_columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Block nested loop join output header [{}] has fewer columns than the {} of its build side",
            output_header.dumpStructure(), num_build_columns);
    return output_header.columns() - num_build_columns;
}

BlockNestedLoopUnmatchedBuildRowsTransform::BlockNestedLoopUnmatchedBuildRowsTransform(
    SharedHeader output_header_,
    BlockNestedLoopJoinDataPtr data_,
    size_t max_block_size_,
    size_t max_block_bytes_,
    size_t stream_index_,
    size_t num_streams_,
    VectorWithMemoryTracking<size_t> output_build_columns_)
    /// The rows this stage emits were read by the build side and are only handed out again here,
    /// so counting them as read would double them in the query's read progress and quotas.
    : ISource(std::move(output_header_), /*enable_auto_progress=*/ false)
    , data(std::move(data_))
    , build_reader(data)
    , output_build_columns(std::move(output_build_columns_))
    , num_probe_columns(probeColumnCount(getPort().getHeader(), output_build_columns.size()))
    , max_block_size(max_block_size_)
    , max_block_bytes(max_block_bytes_)
    , stream_index(stream_index_)
    , num_streams(num_streams_)
    , block_cursor(stream_index_)
{
    if (!data->hasBuildSideMatchFlags())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Block nested loop join keeps no build-side match flags for {} {} JOIN",
            toString(data->getStrictness()), toString(data->getKind()));
}

IProcessor::Status BlockNestedLoopUnmatchedBuildRowsTransform::prepare()
{
    auto status = ISource::prepare();
    /// The scan does not always reach the last block - a `LIMIT` above the join finishes the output
    /// port first - and a finished processor is only destroyed with the pipeline. The block the
    /// reader materialized and its handle on the temporary file must not stay charged to the query
    /// until then, so they go here rather than only where the scan runs out of blocks.
    if (status == Status::Finished)
        build_reader.release();
    return status;
}

Chunk BlockNestedLoopUnmatchedBuildRowsTransform::generate()
{
    const auto & header = getPort().getHeader();
    const auto & row_offsets = data->getRowOffsets();

    /// A spilled block is only reachable by a forward pass over the temporary file, so a strided
    /// scan would make every stream decode the whole of it. One stream walks them all instead.
    if (!std::exchange(scan_partitioned, true) && data->getNumSpilledBlocks() != 0)
    {
        if (stream_index != 0)
            return {};
        num_streams = 1;
    }

    /// One chunk comes from one stored block, so that its build columns are gathered in one go.
    /// A block in which every row matched contributes nothing and the scan moves on to the next.
    while (block_cursor < data->getNumBlocks())
    {
        const size_t block_index = block_cursor;
        const size_t block_rows = data->getBlockNumRows(block_index);
        const size_t block_row_offset = row_offsets[block_index];

        /// The flags alone say whether the rest of the block contributes anything, so one in which
        /// every row matched is never read back - and the block has to be at hand before the byte
        /// limit can be turned into a row count.
        size_t first_unmatched = row_cursor;
        while (first_unmatched < block_rows && data->isBuildRowMatched(block_row_offset + first_unmatched))
            ++first_unmatched;

        if (first_unmatched >= block_rows)
        {
            row_cursor = 0;
            block_cursor += num_streams;
            continue;
        }

        auto block = build_reader.read(block_index);
        /// The byte limit counts the build side alone; the padded probe columns are defaults.
        const size_t limit = outputChunkRowLimit(
            max_block_size, max_block_bytes, estimateRowBytes(block->columns, output_build_columns, block_rows));

        auto indexes = ColumnUInt64::create();
        auto & unmatched = indexes->getData();
        for (row_cursor = first_unmatched; row_cursor < block_rows && unmatched.size() < limit; ++row_cursor)
        {
            if (!data->isBuildRowMatched(block_row_offset + row_cursor))
                unmatched.push_back(row_cursor);
        }

        if (row_cursor >= block_rows)
        {
            row_cursor = 0;
            block_cursor += num_streams;
        }

        Columns result;
        result.reserve(header.columns());
        /// The default of the column type, which is NULL where `addToNullableIfNeeded` made the
        /// padded side's columns `Nullable` in the pre-join actions.
        for (size_t i = 0; i < num_probe_columns; ++i)
            result.push_back(createDefaultsColumn(header.getByPosition(i).type, unmatched.size()));
        for (const size_t position : output_build_columns)
            result.push_back(block->columns[position]->index(*indexes, 0));

        ProfileEvents::increment(ProfileEvents::JoinResultRowCount, unmatched.size());

        Chunk chunk;
        chunk.setColumns(std::move(result), unmatched.size());
        return chunk;
    }

    return {};
}

BlockNestedLoopTotalsTransform::BlockNestedLoopTotalsTransform(
    SharedHeader probe_header_,
    SharedHeader output_header_,
    BlockNestedLoopJoinDataPtr data_,
    bool probe_totals_are_default_,
    BlockNestedLoopOutputColumns output_columns_)
    : ISimpleTransform(std::move(probe_header_), std::move(output_header_), /*skip_empty_chunks_=*/ true)
    , data(std::move(data_))
    , probe_totals_are_default(probe_totals_are_default_)
    , output_columns(std::move(output_columns_))
{
}

/// The totals value of the column at `position` of `source`, or the type's default when `source`
/// does not reach that far.
static ColumnPtr totalsColumnAt(const Block & source, size_t position, const DataTypePtr & type)
{
    if (position >= source.columns())
        return type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst();

    return JoinCommon::totalsColumnToSingleRow(source.getByPosition(position).column, type)->convertToFullColumnIfConst();
}

void BlockNestedLoopTotalsTransform::transform(Chunk & chunk)
{
    const auto & build_totals = data->getBuildSideTotals();
    if (probe_totals_are_default && build_totals.columns() == 0)
    {
        chunk.clear();
        return;
    }

    const auto & probe_header = getInputPort().getHeader();
    const auto & output_header = getOutputPort().getHeader();
    Block probe_totals = probe_header.cloneWithColumns(chunk.detachColumns());

    Columns columns;
    columns.reserve(output_header.columns());
    for (size_t i = 0; i < output_header.columns(); ++i)
    {
        const auto & target = output_header.getByPosition(i);
        columns.push_back(i < output_columns.probe.size()
            ? totalsColumnAt(probe_totals, output_columns.probe[i], target.type)
            : totalsColumnAt(build_totals, output_columns.build[i - output_columns.probe.size()], target.type));
    }

    chunk.setColumns(std::move(columns), 1);
}

}
