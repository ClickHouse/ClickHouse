#include <Columns/ColumnSparse.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/Transforms/BlockNestedLoopJoinData.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadPool.h>

#include <algorithm>
#include <optional>

namespace ProfileEvents
{
    extern const Event JoinBuildTableRowCount;
    extern const Event ExternalJoinCompressedBytes;
    extern const Event ExternalJoinUncompressedBytes;
    extern const Event ExternalJoinWritePart;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForJoin;
    extern const Metric SpatialJoinThreads;
    extern const Metric SpatialJoinThreadsActive;
    extern const Metric SpatialJoinThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SET_SIZE_LIMIT_EXCEEDED;
}

std::optional<BlockNestedLoopJoinRules> BlockNestedLoopJoinRules::forJoin(JoinKind kind, JoinStrictness strictness)
{
    /// ASOF and PASTE prescribe the shape of the join condition (one inequality, or none at all),
    /// so an arbitrary predicate is not a condition they can express.
    if (strictness == JoinStrictness::Asof || isPaste(kind))
        return {};

    const bool cross = isCrossOrComma(kind);
    switch (strictness)
    {
        /// `ANY FULL` is left out on purpose: nothing in ClickHouse implements it (the query tree
        /// rejects it with NOT_IMPLEMENTED), so the operator has no reference semantics to answer
        /// with. `RightAny` is the old `any_join_distinct_right_table_keys` form, which does have
        /// them - one build row joined to every probe row, whatever the kind.
        case JoinStrictness::Any:
            if (!isInner(kind) && !isLeftOrRight(kind) && !cross)
                return {};
            break;
        case JoinStrictness::All:
        case JoinStrictness::RightAny:
            if (!isInner(kind) && !isLeftOrRight(kind) && !isFull(kind) && !cross)
                return {};
            break;
        case JoinStrictness::Semi:
        case JoinStrictness::Anti:
            if (!isLeftOrRight(kind))
                return {};
            break;
        default:
            return {};
    }

    /// An explicit cartesian join has no strictness of its own.
    const bool one_pair_per_driving_row = !cross && (strictness == JoinStrictness::Any || strictness == JoinStrictness::Semi);

    BlockNestedLoopJoinRules rules;
    rules.one_pair_per_probe_row = !cross
        && (strictness == JoinStrictness::RightAny || (one_pair_per_driving_row && (isInner(kind) || !isRight(kind))));
    rules.claim_build_rows = one_pair_per_driving_row && (isInner(kind) || isRight(kind));
    rules.emits_no_pairs = !cross && strictness == JoinStrictness::Anti;
    rules.takes_every_pair = !rules.one_pair_per_probe_row && !rules.claim_build_rows && !rules.emits_no_pairs;

    /// `SEMI` keeps no unmatched row on either side; `ANTI` keeps them on the side it is driven by.
    if (strictness == JoinStrictness::Anti)
    {
        rules.keep_unmatched_probe_rows = isLeft(kind);
        rules.keep_unmatched_build_rows = isRight(kind);
    }
    else if (strictness != JoinStrictness::Semi)
    {
        rules.keep_unmatched_probe_rows = isLeftOrFull(kind);
        rules.keep_unmatched_build_rows = isRightOrFull(kind);
    }

    rules.flag_matched_build_rows = rules.claim_build_rows || rules.keep_unmatched_build_rows;
    rules.flags_count_every_match = rules.flag_matched_build_rows && !(rules.claim_build_rows && rules.one_pair_per_probe_row);
    rules.early_exit_per_probe_row = (rules.one_pair_per_probe_row || rules.emits_no_pairs) && !rules.keep_unmatched_build_rows;
    return rules;
}

namespace
{

/// The same rows, with every column decompressed. A block that was never compressed is returned as
/// it is, so this is cheap to call on a store that outgrew nothing.
BuildBlockPtr decompressBuildBlock(const BuildBlock & build_block)
{
    Columns columns;
    columns.reserve(build_block.columns.size());
    for (const auto & column : build_block.columns)
        columns.push_back(column->decompress());

    return std::make_shared<const BuildBlock>(BuildBlock{std::move(columns), build_block.num_rows, build_block.index});
}

/// The same rows with every column that shrinks replaced by its compressed form, or `nullopt` when
/// none of them shrinks. A column that did not shrink comes back wrapped in a `ColumnCompressed`
/// that decompresses to that very column; keeping the wrapper would make every read materialize the
/// block anew - and charge the reader for memory it does not retain, cutting its output chunks
/// short - for no saving at all.
std::optional<BuildBlock> compressBuildBlock(const BuildBlock & build_block)
{
    Columns columns;
    columns.reserve(build_block.columns.size());
    bool any_compressed = false;
    for (const auto & column : build_block.columns)
    {
        auto compressed_column = column->compress(/*force_compression=*/ false);
        if (compressed_column->byteSize() >= column->byteSize())
            compressed_column = column;
        else
            any_compressed = true;
        columns.push_back(std::move(compressed_column));
    }

    if (!any_compressed)
        return {};

    return BuildBlock{std::move(columns), build_block.num_rows, build_block.index};
}

/// What one stored block is kept under, in a store that may compress or spill: such a block is
/// materialized whole on every read, and a probe stream holds what it read, so the largest stored
/// block is what bounds that. A block arriving larger than this is sliced.
///
/// Slicing is not free for the walk over the store: a tile of candidate pairs never spans two stored
/// blocks, so where the tile packs several build rows - a probe window narrower than
/// `MIN_PROBE_WINDOW_PAIRS`, which is what an early-exit strictness leaves behind - a smaller block
/// means a smaller tile and the condition is evaluated more often for the same pairs. Where the probe
/// window fills a tile on its own, which is the common case, the tile is one build row wide and block
/// boundaries make no difference at all.
constexpr size_t MAX_STORED_BUILD_BLOCK_BYTES = 1024 * 1024;

/// How many bytes of materialized blocks the store keeps reachable after the reader that made them
/// moved on, so that a probe stream lagging behind the others finds them instead of materializing
/// them again. One block is always kept, however large it is.
constexpr size_t MAX_MATERIALIZED_WINDOW_BYTES = 4 * 1024 * 1024;

/// The same settings, with the spill directed at a scope of the store's own, so that the bytes and
/// the files it writes are counted as a join's external data the way `GraceHashJoin` counts its own.
BlockNestedLoopStoreSettings withJoinTemporaryDataScope(BlockNestedLoopStoreSettings settings)
{
    if (!settings.tmp_data)
        return settings;

    settings.tmp_data = settings.tmp_data->childScope(
        {
            .current_metric = CurrentMetrics::TemporaryFilesForJoin,
            .bytes_compressed = ProfileEvents::ExternalJoinCompressedBytes,
            .bytes_uncompressed = ProfileEvents::ExternalJoinUncompressedBytes,
            .num_files = ProfileEvents::ExternalJoinWritePart,
            .spilled_to_disk_operator = "join",
        },
        settings.temporary_files_buffer_size,
        settings.temporary_files_codec);
    return settings;
}

BlockNestedLoopJoinRules rulesForSupportedJoin(JoinKind kind, JoinStrictness strictness)
{
    auto rules = BlockNestedLoopJoinRules::forJoin(kind, strictness);
    if (!rules)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join does not support {} {} JOIN",
            toString(strictness), toString(kind));
    return *rules;
}

}

size_t BuildBlock::allocatedBytes() const
{
    size_t bytes = 0;
    for (const auto & column : columns)
        bytes += column->allocatedBytes();
    return bytes;
}

BlockNestedLoopJoinData::BlockNestedLoopJoinData(
    SharedHeader build_header_,
    JoinKind kind_,
    JoinStrictness strictness_,
    const SizeLimits & size_limits_,
    BlockNestedLoopStoreSettings store_settings_,
    size_t num_build_streams_,
    std::optional<SpatialKeyColumn> spatial_key_)
    : build_header(std::move(build_header_))
    , kind(kind_)
    , strictness(strictness_)
    , size_limits(size_limits_)
    , store_settings(withJoinTemporaryDataScope(std::move(store_settings_)))
    , rules(rulesForSupportedJoin(kind_, strictness_))
    , spatial_key(spatial_key_)
    , spill_sinks(std::max<size_t>(1, num_build_streams_) + 1)
{
}

BlockNestedLoopJoinData::~BlockNestedLoopJoinData() = default;

ThreadPool & BlockNestedLoopJoinData::getProbePool(size_t num_threads)
{
    callOnce(probe_pool_created, [&]
    {
        probe_pool = std::make_unique<ThreadPool>(
            CurrentMetrics::SpatialJoinThreads,
            CurrentMetrics::SpatialJoinThreadsActive,
            CurrentMetrics::SpatialJoinThreadsScheduled,
            num_threads);
    });
    return *probe_pool;
}

bool BlockNestedLoopJoinData::canSpill() const
{
    /// A build side of columnless rows is row-count metadata rather than data: the `Native` format
    /// cannot persist it, and it costs no memory to keep.
    return store_settings.tmp_data != nullptr && build_header->columns() != 0;
}

bool BlockNestedLoopJoinData::addBlock(Block block, size_t num_rows, size_t stream_index)
{
    if (isFinished())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add a block to a finished block nested loop join build side");

    /// A block with no columns still carries rows, and the row count alone can decide the result
    /// (an empty build side is not the same as a build side of rows with nothing selected from it).
    chassert(block.columns() == 0 || block.rows() == num_rows);
    if (num_rows == 0)
        return true;

    assertCompatibleHeader(block, *build_header, "block nested loop join build side");

    /// The step outputs the concatenation of the input headers, whose columns are all full, and the
    /// probe builds its tiles by indexing into the stored columns. Const and Sparse cannot serve
    /// either purpose; Replicated can, and is kept as it is because unwrapping it would copy.
    Columns columns = block.getColumns();
    for (auto & column : columns)
        column = recursiveRemoveSparse(column->convertToFullColumnIfConst());

    BuildBlock build_block{std::move(columns), num_rows, /*index=*/ 0};

    /// A store that may compress or spill materializes a block whole on every read, and a probe
    /// stream holds what it read for as long as pairs of it are waiting to be emitted, so a block
    /// much larger than `MAX_STORED_BUILD_BLOCK_BYTES` would cost that many copies of itself. Slicing
    /// it here is what bounds them. A store that keeps its blocks as they are hands the same block to
    /// every reader and needs no slicing.
    size_t slice_rows = num_rows;
    if (mayMaterializeBlocks())
    {
        if (const size_t bytes_per_row = build_block.allocatedBytes() / num_rows; bytes_per_row != 0)
            slice_rows = std::clamp<size_t>(MAX_STORED_BUILD_BLOCK_BYTES / bytes_per_row, 1, num_rows);
    }

    StoreSize store_size;
    if (slice_rows == num_rows)
    {
        store_size = appendBlock(std::move(build_block), stream_index);
    }
    else
    {
        for (size_t offset = 0; offset < num_rows; offset += slice_rows)
        {
            const size_t length = std::min(slice_rows, num_rows - offset);
            Columns slice;
            slice.reserve(build_block.columns.size());
            for (const auto & column : build_block.columns)
                slice.push_back(column->cut(offset, length));
            store_size = appendBlock(BuildBlock{std::move(slice), length, /*index=*/ 0}, stream_index);
        }
    }

    ProfileEvents::increment(ProfileEvents::JoinBuildTableRowCount, num_rows);

    return size_limits.check(store_size.rows, store_size.bytes, "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
}

BlockNestedLoopJoinData::StoreSize BlockNestedLoopJoinData::appendBlock(BuildBlock build_block, size_t stream_index)
{
    const size_t sink_index = stream_index + 1;
    const size_t num_rows = build_block.num_rows;
    const size_t block_bytes = build_block.allocatedBytes();

    const size_t rows_in_join = total_rows.fetch_add(num_rows, std::memory_order_relaxed) + num_rows;
    const size_t bytes_in_join = total_bytes.fetch_add(block_bytes, std::memory_order_relaxed) + block_bytes;

    /// Before the block can be compressed or spilled, and outside of the lock.
    SpatialBoxes spatial_boxes;
    if (spatial_key)
    {
        const SpatialBoxReader reader(
            build_block.columns.at(spatial_key->position), build_header->getByPosition(spatial_key->position).type, *spatial_key);
        reader.read(0, num_rows, spatial_boxes);
    }

    /// Compressing a block is per-block work with nothing shared in it, and under the store lock it
    /// would serialize the build streams. It has to happen before the lock decides whether the block
    /// stays in memory or is spilled, so it is speculative: a block that turns out to be spilled is
    /// written out uncompressed and the compressed copy is dropped. A store that has already started
    /// spilling never compresses again, since every later block goes to disk as well.
    std::optional<BuildBlock> compressed_block;
    if (getNumSpilledBlocks() == 0
        && ((store_settings.min_rows_to_compress != 0 && rows_in_join >= store_settings.min_rows_to_compress)
            || (store_settings.min_bytes_to_compress != 0 && bytes_in_join >= store_settings.min_bytes_to_compress)))
        compressed_block = compressBuildBlock(build_block);

    /// What keeping this block would add to memory, which is the compressed form where there is one.
    /// `block_bytes` is what it costs decompressed - what the spill writes out, and what
    /// `max_bytes_in_join` counts so that neither compressing nor spilling quietly raises that limit -
    /// and comparing it against a threshold on what stays resident would spill a build side that fits.
    const size_t resident_bytes = compressed_block ? compressed_block->allocatedBytes() : block_bytes;

    /// What this call writes once the lock is released, in the order the file takes them: whatever a
    /// flush took out of memory, and this block after it.
    VectorWithMemoryTracking<BuildBlockPtr> to_spill;
    {
        std::lock_guard lock(mutex);

        const size_t index = blocks.size();
        auto & entry = blocks.emplace_back();
        entry.num_rows = num_rows;
        entry.spatial_boxes = std::move(spatial_boxes);

        const bool spill = canSpill()
            && (getNumSpilledBlocks() != 0
                || (store_settings.max_bytes_in_memory != 0
                    && getInMemoryBytes() + resident_bytes > store_settings.max_bytes_in_memory));

        if (spill)
        {
            /// What is still in memory goes out first, into this stream's own file, so that the file
            /// keeps its blocks in index order and this block lands after them.
            if (getNumSpilledBlocks() == 0)
                to_spill = takeInMemoryBlocksLocked(sink_index);
            entry.sink_index = sink_index;
            num_spilled_blocks.fetch_add(1, std::memory_order_relaxed);
            to_spill.push_back(std::make_shared<const BuildBlock>(std::move(build_block)));
        }
        else if (compressed_block)
            storeBlock(entry, index, std::move(*compressed_block), /*compressed=*/ true, block_bytes);
        else
            storeBlock(entry, index, std::move(build_block), /*compressed=*/ false, block_bytes);
    }

    writeSpilledBlocks(sink_index, std::move(to_spill));

    return {rows_in_join, bytes_in_join};
}

void BlockNestedLoopJoinData::storeBlock(
    BuildBlockEntry & entry, size_t index, BuildBlock build_block, bool compressed, size_t uncompressed_bytes)
{
    build_block.index = index;
    entry.compressed = compressed;

    const size_t stored_bytes = build_block.allocatedBytes();
    entry.block = std::make_shared<const BuildBlock>(std::move(build_block));

    /// Every writer holds the store lock, so reading a maximum back before raising it is not a race.
    const size_t bytes_in_memory = in_memory_bytes.fetch_add(stored_bytes, std::memory_order_relaxed) + stored_bytes;
    if (bytes_in_memory > getPeakInMemoryBytes())
        peak_in_memory_bytes.store(bytes_in_memory, std::memory_order_relaxed);
    if (uncompressed_bytes > getMaxInMemoryBlockBytes())
        max_in_memory_block_bytes.store(uncompressed_bytes, std::memory_order_relaxed);
    if (compressed)
        has_compressed_blocks.store(true, std::memory_order_relaxed);
}

void BlockNestedLoopJoinData::writeSpilledBlocks(size_t sink_index, VectorWithMemoryTracking<BuildBlockPtr> blocks_to_write)
{
    if (blocks_to_write.empty())
        return;

    auto & sink = spill_sinks.at(sink_index);
    if (!sink)
        sink = std::make_unique<TemporaryBlockStreamHolder>(build_header, store_settings.tmp_data);

    for (auto & block : blocks_to_write)
    {
        /// A block that was compressed is written out as it will be read back, and one that was not
        /// comes back from `decompress` as it is. Either way the store's hold on it ends here.
        auto to_write = decompressBuildBlock(*block);
        block.reset();
        (*sink)->write(build_header->cloneWithColumns(to_write->columns));
    }
}

ProcessorMemoryStats BlockNestedLoopJoinData::getMemoryStats() const
{
    if (isFinished() || !canSpill())
        return {};

    ProcessorMemoryStats stats;
    stats.spillable_memory_bytes = getInMemoryBytes();
    /// Blocks are written one at a time: reserve space for the largest decompressed block and
    /// the buffer the temporary stream writes it through.
    stats.need_reserved_memory_bytes = 2 * getMaxInMemoryBlockBytes();
    return stats;
}

/// TODO: a build side that does not fit in memory is spilled sequentially and re-read once per probe
/// chunk. Grace partitioning - partitioning both sides on a monotone part of the condition, if any -
/// would replace that with one pass per partition pair.
size_t BlockNestedLoopJoinData::spill(size_t /*at_least_bytes*/)
{
    std::lock_guard spill_lock(scheduler_spill_mutex);
    VectorWithMemoryTracking<BuildBlockPtr> taken;
    size_t bytes_to_free = 0;
    {
        std::lock_guard lock(mutex);

        /// Once the store is closed the temporary files are closed for writing too, and the readers
        /// the probe streams hold would not see anything appended to them anyway.
        if (finished.load(std::memory_order_relaxed) || !canSpill())
            return 0;

        bytes_to_free = getInMemoryBytes();
        if (bytes_to_free == 0)
            return 0;

        taken = takeInMemoryBlocksLocked(0);
    }

    writeSpilledBlocks(0, std::move(taken));
    return bytes_to_free;
}

VectorWithMemoryTracking<BuildBlockPtr> BlockNestedLoopJoinData::takeInMemoryBlocksLocked(size_t sink_index)
{
    /// In increasing index order, so that the file keeps its blocks in that order: every block added
    /// after this point is written out too, and gets a higher index.
    VectorWithMemoryTracking<BuildBlockPtr> taken;
    for (auto & entry : blocks)
    {
        if (!entry.block)
            continue;

        entry.sink_index = sink_index;
        taken.push_back(std::move(entry.block));
        entry.compressed = false;
    }

    num_spilled_blocks.fetch_add(taken.size(), std::memory_order_relaxed);
    /// The blocks are out of the store's hands and are released as they are written, which is a moment
    /// later than the counters say.
    in_memory_bytes.store(0, std::memory_order_relaxed);
    max_in_memory_block_bytes.store(0, std::memory_order_relaxed);
    return taken;
}

void BlockNestedLoopJoinData::setBuildSideTotals(Block totals)
{
    if (isFinished())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set the totals of a finished block nested loop join build side");

    std::lock_guard lock(mutex);
    build_side_totals = std::move(totals);
}

const Block & BlockNestedLoopJoinData::getBuildSideTotals() const
{
    return finishedState("the build side totals").build_side_totals;
}

void BlockNestedLoopJoinData::finish()
{
    /// An idle build processor may spill even after crossing the producer finish barrier.
    std::lock_guard spill_lock(scheduler_spill_mutex);
    std::lock_guard lock(mutex);

    if (finished.load(std::memory_order_relaxed))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join build side is finished twice");

    auto state = std::make_unique<FinishedState>();
    state->blocks = std::move(blocks);
    state->build_side_totals = std::move(build_side_totals);
    state->spill_sinks = std::move(spill_sinks);

    /// Group the blocks by the file they went to, so that a walk over them in index order reads each
    /// file forward and one open reader is enough. A file holds its blocks in index order, so a stable
    /// sort keeps that, and a block's place in its group is its position in the file.
    if (getNumSpilledBlocks() != 0)
    {
        chassert(
            std::ranges::none_of(state->blocks, [](const BuildBlockEntry & entry) { return entry.block != nullptr; }),
            "a block nested loop join build side that spilled kept a block in memory");
        std::ranges::stable_sort(state->blocks, {}, &BuildBlockEntry::sink_index);

        VectorWithMemoryTracking<size_t> next_ordinal(state->spill_sinks.size(), 0);
        for (auto & entry : state->blocks)
            entry.spill_ordinal = next_ordinal[entry.sink_index]++;
    }

    state->row_offsets.resize(state->blocks.size() + 1);
    size_t offset = 0;
    for (size_t i = 0; i < state->blocks.size(); ++i)
    {
        state->row_offsets[i] = offset;
        offset += state->blocks[i].num_rows;
    }
    state->row_offsets.back() = offset;
    chassert(offset == total_rows.load(std::memory_order_relaxed));

    /// The blocks have their final order here, so the row numbers of the index are the global ones.
    if (spatial_key && offset <= SpatialJoinIndex::MAX_ROWS)
    {
        VectorWithMemoryTracking<SpatialBoxes> boxes;
        boxes.reserve(state->blocks.size());
        for (auto & entry : state->blocks)
            boxes.push_back(std::move(entry.spatial_boxes));
        /// The other build streams have finished, so their threads are free. The slot 0 of the sinks belongs to no stream.
        state->spatial_index.emplace(boxes, state->spill_sinks.size() - 1);
    }

    if (rules.flag_matched_build_rows && offset != 0)
        matched_flags = std::make_unique<std::atomic_bool[]>(offset);

    {
        std::lock_guard materialized_lock(materialized_mutex);
        materialized.assign(state->blocks.size(), {});
    }

    /// Nothing more will be written, and the readers can only be created once it is flushed.
    for (const auto & sink : state->spill_sinks)
        if (sink)
            sink->finishWriting();

    finished_state = std::move(state);
    /// Publishes everything written above, `matched_flags` included, to every reader that has seen
    /// `isFinished`.
    finished.store(true, std::memory_order_release);
}

void BlockNestedLoopJoinData::setBuildRowMatched(size_t global_row)
{
    chassert(global_row < getTotalRows());
    matched_flags[global_row].store(true, std::memory_order_relaxed);
}

bool BlockNestedLoopJoinData::claimBuildRow(size_t global_row)
{
    chassert(global_row < getTotalRows());
    /// An atomic read-modify-write, so exactly one probe stream finds the flag unset and takes the
    /// row. Relaxed is enough: nothing but the claim itself travels through this access.
    return !matched_flags[global_row].exchange(true, std::memory_order_relaxed);
}

bool BlockNestedLoopJoinData::isBuildRowMatched(size_t global_row) const
{
    chassert(global_row < getTotalRows());
    return matched_flags[global_row].load(std::memory_order_relaxed);
}

std::optional<UInt64> BlockNestedLoopJoinData::countMatchedBuildRows() const
{
    /// The flags are allocated by `finish`, so a store the query left still growing has none of them,
    /// whatever the kind.
    if (!rules.flags_count_every_match || !isFinished())
        return {};

    const size_t num_rows = getTotalRows();
    UInt64 matched = 0;
    for (size_t global_row = 0; global_row < num_rows; ++global_row)
        matched += matched_flags[global_row].load(std::memory_order_relaxed);
    return matched;
}

size_t BlockNestedLoopJoinData::getSpilledCompressedBytes() const
{
    if (!isFinished())
        return 0;

    size_t compressed_bytes = 0;
    for (const auto & sink : finishedState("the spilled bytes").spill_sinks)
        if (sink)
            compressed_bytes += sink->getHolder()->getStat().compressed_size;
    return compressed_bytes;
}

const BlockNestedLoopJoinData::FinishedState & BlockNestedLoopJoinData::finishedState(const char * what) const
{
    /// The acquire that pairs with the release in `finish`: everything that call wrote is visible
    /// from here on, which is what lets the state below be read with no lock at all.
    if (!isFinished())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join build side is not finished, cannot read {}", what);
    return *finished_state;
}

size_t BlockNestedLoopJoinData::getNumBlocks() const
{
    return finishedState("the stored blocks").blocks.size();
}

size_t BlockNestedLoopJoinData::getBlockNumRows(size_t index) const
{
    return getBlockEntry(index).num_rows;
}

const BlockNestedLoopJoinData::BuildBlockEntry & BlockNestedLoopJoinData::getBlockEntry(size_t index) const
{
    return finishedState("the stored blocks").blocks.at(index);
}

TemporaryBlockStreamReaderHolder BlockNestedLoopJoinData::createSpillReadStream(size_t sink_index) const
{
    const auto & sink = finishedState("the spilled blocks").spill_sinks.at(sink_index);
    if (!sink)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Block nested loop join build side spilled nothing to the file {}", sink_index);
    return sink->getReadStream();
}

const VectorWithMemoryTracking<size_t> & BlockNestedLoopJoinData::getRowOffsets() const
{
    return finishedState("the row offsets").row_offsets;
}

const SpatialJoinIndex * BlockNestedLoopJoinData::getSpatialIndex() const
{
    const auto & index = finishedState("the spatial index").spatial_index;
    return index ? &*index : nullptr;
}

bool BlockNestedLoopJoinData::isBlockSharedInMemory(size_t index) const
{
    const auto & entry = getBlockEntry(index);
    return entry.block != nullptr && !entry.compressed;
}

BuildBlockPtr BlockNestedLoopJoinData::findMaterializedBlock(size_t index) const
{
    std::lock_guard lock(materialized_mutex);
    chassert(index < materialized.size());
    return materialized[index].lock();
}

BuildBlockPtr BlockNestedLoopJoinData::publishMaterializedBlock(size_t index, BuildBlockPtr block)
{
    const size_t block_bytes = block->allocatedBytes();

    std::lock_guard lock(materialized_mutex);
    chassert(index < materialized.size());

    /// Two readers can reach the same block at once, since materializing it happens outside this
    /// lock. The one that gets here second drops what it made and takes the published block, so that
    /// the copy the readers share is the same one.
    if (auto published = materialized[index].lock())
        return published;

    materialized[index] = block;
    materialized_window.push_back(block);
    materialized_window_bytes += block_bytes;
    while (materialized_window.size() > 1 && materialized_window_bytes > MAX_MATERIALIZED_WINDOW_BYTES)
    {
        materialized_window_bytes -= materialized_window.front()->allocatedBytes();
        materialized_window.pop_front();
    }

    return block;
}

BuildSideBlockReader::BuildSideBlockReader(BlockNestedLoopJoinDataPtr data_)
    : data(std::move(data_))
{
}

BuildSideBlockReader::~BuildSideBlockReader() = default;

BuildBlockPtr BuildSideBlockReader::read(size_t index)
{
    if (current && current_index == index)
        return current;

    /// A read that throws must not leave `current_index` naming a block that `current` does not hold,
    /// or the fast path above would hand out the previous block under the new index.
    current.reset();
    const auto & entry = data->getBlockEntry(index);
    if (entry.block && !entry.compressed)
    {
        current = entry.block;
    }
    else if (auto shared = data->findMaterializedBlock(index))
    {
        /// Another reader has this block materialized already. A spilled block found this way leaves
        /// this reader's file cursor behind, so the next block it does have to materialize itself is
        /// reached by reading forward over the ones it skipped - which publishes them in turn, so no
        /// reader pays that twice.
        current = std::move(shared);
    }
    else
    {
        auto block = entry.block
            ? decompressBuildBlock(*entry.block)
            : readSpilledBlock(index, entry.sink_index, entry.spill_ordinal);
        current = data->publishMaterializedBlock(index, std::move(block));
    }
    current_index = index;
    return current;
}

void BuildSideBlockReader::release()
{
    current = nullptr;
    spill_stream = nullptr;
    spill_stream_sink = 0;
    next_spill_ordinal = 0;
}

BuildBlockPtr BuildSideBlockReader::readSpilledBlock(size_t index, size_t sink_index, size_t spill_ordinal)
{
    /// A file holds its blocks in index order and cannot be seeked, so a block behind the reader - or
    /// one in another file - is only reachable by starting that file over. Walking the blocks in index
    /// order moves from one file to the next, so that costs one restart per file per walk, which is
    /// what a new probe chunk pays anyway.
    if (!spill_stream || spill_stream_sink != sink_index || spill_ordinal < next_spill_ordinal)
    {
        spill_stream = std::make_unique<TemporaryBlockStreamReaderHolder>(data->createSpillReadStream(sink_index));
        spill_stream_sink = sink_index;
        next_spill_ordinal = 0;
    }

    /// The blocks of one file are a contiguous range of indexes, since `finish` numbered them in that
    /// order, so the block at ordinal `o` of this file is at index `index - spill_ordinal + o`. That is
    /// what lets a skip publish what it reads on the way instead of throwing it away: the reader that
    /// skips is doing the work the readers behind it would otherwise each repeat.
    const size_t first_index_of_file = index - spill_ordinal;

    Block block;
    while (next_spill_ordinal <= spill_ordinal)
    {
        block = (*spill_stream)->read();
        if (block.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Block nested loop join build side is missing the spilled block {} of {}",
                spill_ordinal, data->getNumSpilledBlocks());
        if (next_spill_ordinal != spill_ordinal)
        {
            const size_t skipped_index = first_index_of_file + next_spill_ordinal;
            data->publishMaterializedBlock(
                skipped_index,
                std::make_shared<const BuildBlock>(BuildBlock{block.getColumns(), block.rows(), skipped_index}));
        }
        ++next_spill_ordinal;
    }

    /// The global row numbering was fixed when the block went out, so a block that comes back with
    /// a different row count would misname every build row after it.
    if (block.rows() != data->getBlockNumRows(index))
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Block nested loop join read back {} rows for the spilled block {}, expected {}",
            block.rows(), index, data->getBlockNumRows(index));

    return std::make_shared<const BuildBlock>(BuildBlock{block.getColumns(), block.rows(), index});
}

}
