#include <Compression/CompressedWriteBuffer.h>
#include <Formats/NativeWriter.h>
#include <Formats/formatBlock.h>
#include <Interpreters/Context.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Interpreters/JoinParameters.h>
#include <Interpreters/RowRefs.h>
#include <Interpreters/Squashing.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadStatus.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Common/iota.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinUtils.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Core/Settings.h>

#include <optional>
#include <fmt/format.h>


namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForJoin;
}

namespace ProfileEvents
{
    extern const Event ExternalJoinCompressedBytes;
    extern const Event ExternalJoinUncompressedBytes;
    extern const Event ExternalJoinWritePart;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SET_SIZE_LIMIT_EXCEEDED;
}

namespace FailPoints
{
    extern const char grace_hash_join_fail_in_delayed_block_read[];
    extern const char grace_hash_join_fail_in_bucket_load[];
}

namespace
{
    class AccumulatedBlockReader
    {
    public:
        AccumulatedBlockReader(TemporaryBlockStreamReaderHolder reader_,
                               std::mutex & mutex_,
                               size_t min_block_rows_,
                               size_t min_block_bytes_,
                               bool inject_read_failure_ = false)
            : reader(std::move(reader_))
            , mutex(mutex_)
            , min_block_rows(min_block_rows_)
            , min_block_bytes(min_block_bytes_)
            , inject_read_failure(inject_read_failure_)
        {
            if (!reader)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Reader is nullptr");
        }

        /// Each input block is split between all buckets, so a read merges the small parts back up to the join's input block size.
        Block read()
        {
            std::unique_lock lock(mutex);

            if (eof)
                return {};

            Blocks blocks;
            size_t rows_read = 0;
            size_t bytes_read = 0;
            // One AccumulatedBlockReader is shared between concurrent DelayedJoinedBlocksWorkerTransform
            // threads. If reader->read() throws (e.g. a mid-read MEMORY_LIMIT_EXCEEDED cancels the
            // underlying ReadBuffer), mark the reader finished before propagating so a sibling worker
            // does not re-enter read() on the now-canceled buffer (which trips chassert(!isCanceled())).
            try
            {
                while (true)
                {
                    // Only the left (delayed) reader arms this, so the failure can only be injected
                    // into the reader that several workers share. Canceling the buffer before
                    // throwing reproduces what ReadBuffer::next does on a real mid-read failure.
                    if (inject_read_failure)
                        fiu_do_on(FailPoints::grace_hash_join_fail_in_delayed_block_read,
                        {
                            reader.getHolder()->cancel();
                            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in delayed block read");
                        });

                    Block block = pending ? std::move(*std::exchange(pending, std::nullopt)) : reader->read();
                    if (block.empty())
                    {
                        eof = true;
                        break;
                    }
                    /// `HashJoin` takes at most `RowRef::row_no`'s maximum rows per block.
                    if (!blocks.empty() && rows_read + block.rows() > std::numeric_limits<decltype(RowRef::row_no)>::max())
                    {
                        pending = std::move(block);
                        break;
                    }
                    rows_read += block.rows();
                    bytes_read += block.bytes();
                    blocks.push_back(std::move(block));

                    if ((!min_block_rows && !min_block_bytes) || (min_block_rows && rows_read >= min_block_rows)
                        || (min_block_bytes && bytes_read >= min_block_bytes))
                        break;
                }
            }
            catch (...)
            {
                eof = true;
                throw;
            }

            lock.unlock();

            if (blocks.size() <= 1)
                return blocks.empty() ? Block{} : std::move(blocks.front());

            /// Unlike `concatenateBlocks`, reserves the exact size: the bucket's hash join keeps this block.
            Block header = blocks.front().cloneEmpty();
            Chunks chunks;
            chunks.reserve(blocks.size());
            for (auto & block : blocks)
            {
                size_t rows = block.rows();
                chunks.emplace_back(block.getColumns(), rows);
                block.clear();
            }
            return header.cloneWithColumns(Squashing::squashWithoutChunkInfo(std::move(chunks)).detachColumns());
        }

    private:
        TemporaryBlockStreamReaderHolder reader;
        std::mutex & mutex;

        const size_t min_block_rows;
        const size_t min_block_bytes;
        const bool inject_read_failure;
        bool eof = false;
        std::optional<Block> pending;
    };

    std::vector<size_t> generateRandomPermutation(size_t from, size_t to)
    {
        size_t size = to - from;
        std::vector<size_t> indices(size);
        iota(indices.data(), indices.size(), from);
        std::shuffle(indices.begin(), indices.end(), thread_local_rng);
        return indices;
    }

    constexpr size_t RIGHT_PART_BYTES = 8 * DBMS_DEFAULT_BUFFER_SIZE;
}

class GraceHashJoin::FileBucket : boost::noncopyable
{
    enum class State : uint8_t
    {
        WRITING_BLOCKS,
        JOINING_BLOCKS,
        FINISHED,
    };

public:
    using BucketLock = std::unique_lock<std::mutex>;

    explicit FileBucket(size_t bucket_index_, TemporaryBlockStreamHolder left_file_, TemporaryBlockStreamHolder right_file_, LoggerPtr log_)
        : idx(bucket_index_)
        , left_file(std::move(left_file_))
        , right_file(std::move(right_file_))
        , state(State::WRITING_BLOCKS)
        , log(log_)
    {
    }

    void addLeftBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(left_file_mutex);
        addBlockImpl(block, left_file, lock);
    }

    void addRightBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(right_file_mutex);
        addBlockImpl(block, right_file, lock);
        addToRightPart(block);
    }

    bool tryAddLeftBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(left_file_mutex, std::try_to_lock);
        return addBlockImpl(block, left_file, lock);
    }

    bool tryAddRightBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(right_file_mutex, std::try_to_lock);
        if (!addBlockImpl(block, right_file, lock))
            return false;
        addToRightPart(block);
        return true;
    }

    bool empty() const { return is_empty.load(); }

    VectorWithMemoryTracking<RightPart> startJoining()
    {
        LOG_TRACE(log, "Joining file bucket {}", idx);
        VectorWithMemoryTracking<RightPart> parts;
        {
            std::unique_lock<std::mutex> left_lock(left_file_mutex);
            std::unique_lock<std::mutex> right_lock(right_file_mutex);

            state = State::JOINING_BLOCKS;
            for (const auto & part : right_parts)
                if (part.num_blocks > 0)
                    parts.push_back(part);
        }
        return parts;
    }

    AccumulatedBlockReader getRightTableReader(size_t min_block_rows, size_t min_block_bytes)
    {
        ensureState(State::JOINING_BLOCKS);
        return AccumulatedBlockReader(right_file.getReadStream(), right_file_mutex, min_block_rows, min_block_bytes);
    }

    TemporaryBlockStreamReaderHolder getRightTableReader(const RightPart & part)
    {
        ensureState(State::JOINING_BLOCKS);
        return right_file.getReadStream(part.position, part.end);
    }

    AccumulatedBlockReader getLeftTableReader(size_t min_block_rows, size_t min_block_bytes)
    {
        ensureState(State::JOINING_BLOCKS);
        return AccumulatedBlockReader(
            left_file.getReadStream(), left_file_mutex, min_block_rows, min_block_bytes, /*inject_read_failure_=*/true);
    }

    /// Spilled bytes for this bucket. Only called after the join
    /// has finished, when no thread is writing to the files.
    TemporaryDataBuffer::Stat leftSpillStat() const { return left_file.getHolder()->getStat(); }
    TemporaryDataBuffer::Stat rightSpillStat() const { return right_file.getHolder()->getStat(); }

    const size_t idx;

private:
    bool addBlockImpl(const Block & block, TemporaryBlockStreamHolder & writer, std::unique_lock<std::mutex> & lock)
    {
        ensureState(State::WRITING_BLOCKS);

        if (!lock.owns_lock())
            return false;

        if (block.rows())
            is_empty = false;

        writer->write(block);
        return true;
    }

    /// Caller holds `right_file_mutex` and has written `block` to the right file.
    void addToRightPart(const Block & block)
    {
        ++right_parts.back().num_blocks;
        right_part_bytes += block.bytes();
        if (right_part_bytes >= RIGHT_PART_BYTES)
        {
            const size_t next_position = right_file.getHolder()->startNewBlock();
            right_parts.push_back(RightPart{.position = next_position});
            right_parts[right_parts.size() - 2].end = next_position;
            right_part_bytes = 0;
        }
    }

    void transition(State expected, State desired)
    {
        State prev = state.exchange(desired);
        if (prev != expected)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid state transition from {} (got {}) to {}", expected, prev, desired);
    }

    void ensureState(State expected) const
    {
        State cur_state = state.load();
        if (cur_state != expected)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid state transition, expected {}, got {}", expected, state.load());
    }

    TemporaryBlockStreamHolder left_file;
    TemporaryBlockStreamHolder right_file;
    mutable std::mutex left_file_mutex;
    mutable std::mutex right_file_mutex;

    std::atomic_bool is_empty = true;
    /// Guarded by `right_file_mutex`.
    VectorWithMemoryTracking<RightPart> right_parts = {RightPart{}};
    size_t right_part_bytes = 0;

    std::atomic<State> state;

    LoggerPtr log;
};

namespace
{

template <JoinTableSide table_side>
void flushBlocksToBuckets(Blocks & blocks, const GraceHashJoin::Buckets & buckets, size_t except_index = 0)
{
    chassert(blocks.size() == buckets.size());

    /// The buckets whose file was being written by another thread when we tried them.
    std::vector<size_t> busy_buckets;

    /// First, write to the buckets that are free at the moment.
    /// The order is random, so that the threads do not go to the same buckets at the same time.
    for (size_t i : generateRandomPermutation(1, buckets.size())) // skipping 0 block, since we join it in memory w/o spilling on disk
    {
        /// Skip empty and current bucket
        if (!blocks[i].rows() || i == except_index)
            continue;

        bool flushed = false;
        if constexpr (table_side == JoinTableSide::Left)
            flushed = buckets[i]->tryAddLeftBlock(blocks[i]);
        if constexpr (table_side == JoinTableSide::Right)
            flushed = buckets[i]->tryAddRightBlock(blocks[i]);

        if (flushed)
            blocks[i].clear();
        else
            busy_buckets.push_back(i);
    }

    /// Then wait for the others. It is important to wait on the mutex and not to try again in a loop:
    /// the owner of a mutex compresses and writes a block while holding it, so with many threads and
    /// few buckets the threads would spend most of the CPU time on the attempts to lock.
    for (size_t i : busy_buckets)
    {
        if constexpr (table_side == JoinTableSide::Left)
            buckets[i]->addLeftBlock(blocks[i]);
        if constexpr (table_side == JoinTableSide::Right)
            buckets[i]->addRightBlock(blocks[i]);

        blocks[i].clear();
    }
}
}

GraceHashJoin::GraceHashJoin(
    size_t initial_num_buckets_,
    size_t max_num_buckets_,
    JoinParametersPtr parameters_,
    SharedHeader left_sample_block_,
    SharedHeader right_sample_block_,
    TemporaryDataOnDiskScopePtr tmp_data_,
    bool any_take_last_row_,
    size_t external_join_threshold_,
    size_t max_threads_)
    : log{getLogger("GraceHashJoin")}
    , parameters{std::move(parameters_)}
    , left_sample_block{std::move(left_sample_block_)}
    , right_sample_block{std::move(right_sample_block_)}
    , any_take_last_row{any_take_last_row_}
    , initial_num_buckets(initial_num_buckets_)
    , max_num_buckets(max_num_buckets_)
    , external_join_threshold(external_join_threshold_)
    , max_threads(std::max<size_t>(1, max_threads_))
    , tmp_data(tmp_data_->childScope({
            .current_metric = CurrentMetrics::TemporaryFilesForJoin,
            .bytes_compressed = ProfileEvents::ExternalJoinCompressedBytes,
            .bytes_uncompressed = ProfileEvents::ExternalJoinUncompressedBytes,
            .num_files = ProfileEvents::ExternalJoinWritePart,
            .spilled_to_disk_operator = "join",
        }, parameters->settings.temporary_files_buffer_size, parameters->settings.temporary_files_codec))
    , hash_join(makeInMemoryJoin("grace0"))
    , hash_join_sample_block(hash_join->savedBlockSample())
    , hash_join_sample_positions(hash_join->savedColumnsPositions())
{
    if (!GraceHashJoin::isSupported(*parameters->spec))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "GraceHashJoin is not supported for this join type");

    const auto & join_spec = parameters->spec;
    if (left_sample_block->columns() != join_spec->left_header->columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The left header [{}] of GraceHashJoin does not have the columns of the join specification [{}]",
            left_sample_block->dumpNames(), join_spec->left_header->dumpNames());

    const auto & clause = join_spec->clauses.front();
    for (const auto & key : clause.keys)
    {
        left_key_positions.push_back(key.left);
        right_key_positions.push_back(hash_join->getSavedPosition(key.right));
    }
    if (clause.right_condition)
        right_condition_position = hash_join->getSavedPosition(*clause.right_condition);

    /// A right row goes to the hash table unless a key part is NULL or the `ON` filter of the right side rejects it.
    all_right_rows_have_keys = !clause.right_condition
        && std::ranges::none_of(clause.keys, [&](const auto & key)
        {
            return isNullableOrLowCardinalityNullable(right_sample_block->getByPosition(key.right).type);
        });

    /// In legacy mode the size limits still drive spilling, so there is nothing to require here.
    if (external_join_threshold == 0 && !parameters->settings.legacy_join_size_limits_trigger_spilling)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "join_algorithm = 'grace_hash' is external from the first block and needs a spill threshold, but neither "
            "max_bytes_before_external_join nor max_bytes_ratio_before_external_join resolved to a non-zero value. Set "
            "max_bytes_before_external_join, or set max_bytes_ratio_before_external_join on a server that has memory limits "
            "configured (the ratio is ignored without them). Leaving join_algorithm at its default lets ClickHouse "
            "pick an algorithm that fits the settings you have");

    initBuckets();
}

void GraceHashJoin::initBuckets()
{
    if (!buckets.empty())
        return;

    size_t initial_rounded_num_buckets = roundUpToPowerOfTwoOrZero(
        std::clamp<size_t>(initial_num_buckets, 1, max_num_buckets));

    addBuckets(initial_rounded_num_buckets);

    if (buckets.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No buckets created");

    LOG_TRACE(log, "Initialize {} bucket{}", buckets.size(), buckets.size() > 1 ? "s" : "");

    current_bucket = buckets.front().get();
    current_bucket->startJoining();
}

bool GraceHashJoin::isSupported(const JoinSpec & spec)
{
    return spec.strictness != JoinStrictness::Asof && (isInnerOrLeft(spec.kind) || isRightOrFull(spec.kind)) && spec.hasOneClause();
}

GraceHashJoin::~GraceHashJoin() = default;

bool GraceHashJoin::addChunk(Chunk chunk, JoinBuildContext context)
{
    if (current_bucket == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "GraceHashJoin is not initialized");

    /// Another thread already latched the stop below, so the bucket must stay exactly as it was then:
    /// a repartition here would move half of it into buckets `getDelayedChunks` is about to drop.
    if (stop_after_current_bucket)
        return false;

    Block materialized = materializeBlock(makeRightBlock(std::move(chunk)));
    if (join_bloom_filter)
        join_bloom_filter->insert(materialized);
    addBlockToJoinImpl(prepareRightBlock(materialized), context);

    /// In legacy mode these limits make us spill instead (see `hasMemoryOverflow`), so don't fail on them.
    if (!context.joinChecksLimits() || parameters->settings.legacy_join_size_limits_trigger_spilling)
        return true;

    /// Spilling does not earn a query the right to go over the limits.
    if (checkSizeLimits())
        return true;

    /// `join_overflow_mode = 'break'`: the caller stops feeding this side, but the buckets already on disk
    /// would still be joined in `getDelayedChunks` - well past the cap. Latch the stop here as well, so
    /// the join ends with the bucket in memory, the way `HashJoin` ends with the block that crossed the cap.
    stop_after_current_bucket = true;
    return false;
}

bool GraceHashJoin::checkSizeLimits() const
{
    /// Count what the hash tables hold, exactly as `HashJoin` does when it checks the same limits: the
    /// buckets built so far plus the one in memory now. Rows a bucket drops (NULL keys) or collapses
    /// behind one key are not counted, and the map overhead is. A bucket still on disk has no hash table
    /// yet, so a spilled join reaches the cap only once that bucket is loaded in `getDelayedChunks`.
    return parameters->getSizeLimits().check(
        accounted_right_rows + getTotalRowCount(),
        accounted_right_bytes + getTotalByteCount(),
        "JOIN",
        ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
}

bool GraceHashJoin::hasMemoryOverflow(size_t total_rows, size_t total_bytes) const
{
    /// One row can't be split, avoid loop
    if (total_rows < 2)
        return false;
    /// Only the threshold decides when to spill, the size limits are caps checked in `addChunk`.
    /// Half of it, because the hash table doubles in power-of-two steps and briefly holds 3x while resizing.
    bool has_overflow = external_join_threshold > 0 && total_bytes * 2 >= external_join_threshold;

    /// Legacy mode: the size limits spill as well. Standalone `grace_hash` is built with no threshold
    /// then, `SpillingHashJoin` still passes one, so whichever comes first wins for the adaptive path.
    if (!has_overflow && parameters->settings.legacy_join_size_limits_trigger_spilling)
        has_overflow = !parameters->getSizeLimits().softCheck(total_rows, total_bytes);

    if (has_overflow)
        LOG_TRACE(log, "Memory overflow at {} in {} rows (spill threshold {}, max_bytes_in_join {}, max_rows_in_join {})",
            ReadableSize(total_bytes), total_rows, ReadableSize(external_join_threshold),
            ReadableSize(parameters->getSizeLimits().max_bytes), parameters->getSizeLimits().max_rows);

    return has_overflow;
}

GraceHashJoin::Buckets GraceHashJoin::rehashBuckets()
{
    std::unique_lock lock(rehash_mutex);

    if (!isPowerOf2(buckets.size())) [[unlikely]]
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of buckets should be power of 2 but it's {}", buckets.size());

    const size_t to_size = buckets.size() * 2;
    size_t current_size = buckets.size();

    if (to_size > max_num_buckets)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "Too many grace hash join buckets ({} > {}). Raise grace_hash_join_max_buckets, or raise the spill "
            "threshold max_bytes_before_external_join / max_bytes_ratio_before_external_join: a threshold below "
            "the size of an empty hash table can never be reached, so the buckets keep splitting",
            to_size,
            max_num_buckets);
    }

    LOG_TRACE(log, "Rehashing from {} to {}", current_size, to_size);

    addBuckets(to_size - current_size);
    ++stats.num_rehashes;

    return buckets;
}

void GraceHashJoin::addBuckets(const size_t bucket_count)
{
    // Exception can be thrown in number of cases:
    // - during creation of temporary files for buckets
    // - in CI tests, there is a certain probability of failure in allocating memory, see memory_tracker_fault_probability
    // Therefore, new buckets are added only after all of them created successfully,
    // otherwise we can end up having unexpected number of buckets

    const size_t current_size = buckets.size();
    Buckets tmp_buckets;
    tmp_buckets.reserve(bucket_count);
    for (size_t i = 0; i < bucket_count; ++i)
        try
        {
            TemporaryBlockStreamHolder left_file(left_sample_block, tmp_data);
            TemporaryBlockStreamHolder right_file(std::make_shared<const Block>(prepareRightBlock(*right_sample_block)), tmp_data);

            BucketPtr new_bucket = std::make_shared<FileBucket>(current_size + i, std::move(left_file), std::move(right_file), log);
            tmp_buckets.emplace_back(std::move(new_bucket));
        }
        catch (...)
        {
            LOG_ERROR(
                getLogger("GraceHashJoin"),
                "Can't create bucket {} due to error: {}",
                current_size + i,
                getCurrentExceptionMessage(false));
            throw;
        }

    buckets.reserve(buckets.size() + bucket_count);
    for (auto & bucket : tmp_buckets)
        buckets.emplace_back(std::move(bucket));
}

JoinResultPtr GraceHashJoin::joinChunk(Chunk chunk)
{
    Block block = makeLeftBlock(std::move(chunk));

    /// Check if hash join post build optimizations could be performed.
    if (hash_join && getNumBuckets() <= 1)
    {
        std::lock_guard lock(hash_join_mutex);
        hash_join->runPostBuildPhase();
    }

    if (block.rows() == 0)
        return hash_join->joinBlock(block);

    materializeBlockInplace(block);

    /// number of buckets doesn't change after right table is split to buckets, i.e. read-only access to buckets
    /// so, no need to copy buckets here
    size_t num_buckets = getNumBuckets();
    Blocks blocks = JoinCommon::scatterBlockByHash(left_key_positions, block, num_buckets);

    block = std::move(blocks[current_bucket->idx]);
    flushBlocksToBuckets<JoinTableSide::Left>(blocks, buckets);
    blocks.clear();

    auto res = hash_join->joinBlock(std::move(block));
    return res;
}

/// Each bucket is joined by a `HashJoin` of one structure.
VectorWithMemoryTracking<JoinColumnSource> GraceHashJoin::getResultSources() const
{
    std::lock_guard lock(hash_join_mutex);
    return hash_join->getResultSources();
}

void GraceHashJoin::setTotals(Chunk chunk)
{
    std::lock_guard lock(totals_mutex);
    IJoin::setTotals(std::move(chunk));
}

const std::optional<Chunk> & GraceHashJoin::getTotals() const
{
    std::lock_guard lock(totals_mutex);
    return IJoin::getTotals();
}

size_t GraceHashJoin::getTotalRowCount() const
{
    std::lock_guard lock(hash_join_mutex);
    /// A failed rehash leaves no in-memory join until the next `addBlockToJoinImpl` rebuilds one,
    /// and the spill scheduler reads these counts from another thread meanwhile.
    if (!hash_join)
        return 0;
    return hash_join->getTotalRowCount();
}

size_t GraceHashJoin::getTotalByteCount() const
{
    std::lock_guard lock(hash_join_mutex);
    if (!hash_join)
        return 0;
    return hash_join->getTotalByteCount();
}

void GraceHashJoin::GraceHashJoinStats::foldIn(const HashJoin & in_memory_join)
{
    UInt64 right_table_rows = in_memory_join.getRightTableRowCount();
    right_rows += right_table_rows;
    unique_keys += in_memory_join.getTotalRowCount();
    peak_in_memory_bytes = std::max(peak_in_memory_bytes, in_memory_join.getPeakBuildBytes());

    if (const auto * match_stats = in_memory_join.getMatchStats())
    {
        left_rows_total += match_stats->getInputLeft();

        matched_left.add(match_stats->getMatchedLeft());
        matched_right.add(match_stats->getMatchedRight(right_table_rows));
    }
}

GraceHashJoin::GraceHashJoinStats GraceHashJoin::collectStats() const
{
    GraceHashJoinStats result = stats;

    if (current_bucket && hash_join)
        result.foldIn(*hash_join);

    Buckets buckets_snapshot = getCurrentBuckets();
    result.num_buckets = buckets_snapshot.size();
    for (const auto & bucket : buckets_snapshot)
    {
        result.left_spilled_compressed_bytes += bucket->leftSpillStat().compressed_size;
        result.right_spilled_compressed_bytes += bucket->rightSpillStat().compressed_size;
    }
    return result;
}

StepAnalysisReport GraceHashJoin::getAnalysisReport() const
{
    const GraceHashJoinStats stats_snapshot = collectStats();

    StepAnalysisReport report = buildMatchedRowsReport({
        .left_rows = stats_snapshot.left_rows_total,
        .matched_left = stats_snapshot.matched_left.get(),
        .right_rows = stats_snapshot.right_rows,
        .matched_right = stats_snapshot.matched_right.get()});

    MetricList hash_table_metrics;
    hash_table_metrics.emplace_back(MetricKey::UniqueKeys, stats_snapshot.unique_keys);
    hash_table_metrics.emplace_back(MetricKey::Memory, stats_snapshot.peak_in_memory_bytes);
    hash_table_metrics.emplace_back(MetricKey::Buckets, stats_snapshot.num_buckets);
    hash_table_metrics.emplace_back(MetricKey::Rehashes, stats_snapshot.num_rehashes);
    report.push_back({MetricGroupKey::HashTable, std::move(hash_table_metrics)});

    MetricList spill_metrics;
    spill_metrics.emplace_back(MetricKey::LeftSpilled, stats_snapshot.left_spilled_compressed_bytes);
    spill_metrics.emplace_back(MetricKey::RightSpilled, stats_snapshot.right_spilled_compressed_bytes);
    report.push_back({MetricGroupKey::Spill, std::move(spill_metrics)});

    return report;
}

bool GraceHashJoin::alwaysReturnsEmptySet() const
{
    if (!isEmptyForEmptyRightSide(parameters->spec->kind, parameters->spec->strictness))
        return false;

    bool file_buckets_are_empty = [this]()
    {
        std::shared_lock lock(rehash_mutex);
        return std::all_of(buckets.begin(), buckets.end(), [](const auto & bucket) { return bucket->empty(); });
    }();

    if (!file_buckets_are_empty)
        return false;

    chassert(hash_join);
    bool hash_join_is_empty = hash_join->alwaysReturnsEmptySet();

    return hash_join_is_empty;
}

/// Each bucket are handled by the following steps
/// 1. build hash_join by the right side blocks.
/// 2. join left side with the hash_join,
/// 3. read right non-joined blocks from hash_join.
/// buckets are handled one by one, each hash_join will not be release before the right non-joined blocks are emitted.
///
/// There is a finished counter in JoiningTransform/DelayedJoinedBlocksWorkerTransform,
/// only one processor could take the non-joined blocks from right stream, and ensure all rows from
/// left stream have been emitted before this.
ChunksStreamPtr GraceHashJoin::getNonJoinedChunks(UInt64 max_block_size_) const
{
    return hash_join->getNonJoinedChunks(max_block_size_);
}

class GraceHashJoin::DelayedBlocks : public IChunksStream
{
public:
    explicit DelayedBlocks(
        size_t current_bucket_,
        Buckets buckets_,
        InMemoryJoinPtr hash_join_,
        const VectorWithMemoryTracking<size_t> & left_key_positions_,
        size_t min_block_rows,
        size_t min_block_bytes)
        : current_bucket(current_bucket_)
        , buckets(std::move(buckets_))
        , hash_join(std::move(hash_join_))
        , left_reader(buckets[current_bucket]->getLeftTableReader(min_block_rows, min_block_bytes))
        , left_key_positions(left_key_positions_)
    {
    }

    std::optional<Chunk> nextImpl() override
    {
        std::shared_lock shared(eof_mutex);

        /// A result goes back to the queue after each chunk: only its next call tells that it has no more chunks.
        while (true)
        {
            JoinResultPtr not_processed;
            {
                std::lock_guard lock(extra_block_mutex);
                if (not_processed_results.empty())
                    break;

                not_processed = std::move(not_processed_results.front());
                not_processed_results.pop_front();
            }

            if (auto chunk = not_processed->next())
            {
                std::lock_guard lock(extra_block_mutex);
                not_processed_results.emplace_back(std::move(not_processed));
                return chunk;
            }
        }

        Block block;
        size_t num_buckets = buckets.size();
        size_t current_idx = buckets[current_bucket]->idx;

        do
        {
            // One DelayedBlocks is shared among multiple DelayedJoinedBlocksWorkerTransform.
            // There is a lock inside left_reader.read() .
            block = left_reader.read();
            if (block.empty())
            {
                shared.unlock();
                bool there_are_still_might_be_rows_to_process = false;
                {
                    /// The following race condition could happen without this mutex:
                    /// * we're called from `IChunksStream::next()`
                    /// * another thread just read the last block from `left_reader` and now is in the process of or about to call `joinBlock()`
                    /// * it might be that `joinBlock()` will leave some rows in the `not_processed`
                    /// * but if the current thread will return nothing now `finished` will be set to true in `IChunksStream::next()` and
                    ///   these not processed rows will be lost
                    /// So we shouldn't finish execution while there is at least one in-flight `joinBlock()` call. Let's wait until we're alone
                    /// and double check if there are any not processed rows left.
                    std::unique_lock exclusive(eof_mutex);

                    std::lock_guard lock(extra_block_mutex);
                    if (!not_processed_results.empty())
                        there_are_still_might_be_rows_to_process = true;
                }
                return there_are_still_might_be_rows_to_process ? nextImpl() : std::optional<Chunk>();
            }

            // block comes from left_reader, need to join with right table to get the result.
            Blocks blocks = JoinCommon::scatterBlockByHash(left_key_positions, block, num_buckets);
            block = std::move(blocks[current_idx]);

            /*
             * We need to filter out blocks that were written to the current bucket `B_{n}`
             * but then virtually moved to another bucket `B_{n+i}` on rehash.
             * Bucket `B_{n+i}` is waiting for the buckets with smaller index to be processed,
             * and rows can be moved only forward (because we increase hash modulo twice on each rehash),
             * so it is safe to add blocks.
             */
            for (size_t bucket_idx = 0; bucket_idx < num_buckets; ++bucket_idx)
            {
                if (blocks[bucket_idx].rows() == 0)
                    continue;

                if (bucket_idx == current_idx) // Rows that are still in our bucket
                    continue;

                buckets[bucket_idx]->addLeftBlock(blocks[bucket_idx]);
            }
        } while (block.rows() == 0);

        auto res = hash_join->joinBlock(block);
        auto next = res->next();

        /// Returning nothing here would end the stream of the whole bucket.
        if (!next)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The join of a block with {} rows has no result", block.rows());

        std::lock_guard lock(extra_block_mutex);
        not_processed_results.emplace_back(std::move(res));
        return next;
    }

    const size_t current_bucket;
    Buckets buckets;
    InMemoryJoinPtr hash_join;

    AccumulatedBlockReader left_reader;

    VectorWithMemoryTracking<size_t> left_key_positions;

    std::mutex extra_block_mutex;
    std::list<JoinResultPtr> not_processed_results TSA_GUARDED_BY(extra_block_mutex);

    SharedMutex eof_mutex;
};

/// The load of a bucket's right side from disk into the hash table of the bucket, for several streams of the
/// pipeline to do together. A stream takes the next part of the right file that no stream has taken, and every
/// step reads one block of the part and inserts it. The hash table is two-level, with a build stream for each of
/// the streams that load.
///
/// The steps are called from `DelayedJoinedBlocksWorkerTransform::work`, so the load runs on the threads that the
/// executor of the pipeline gives to these processors, and stops between two blocks when the query is cancelled.
class GraceHashJoin::BucketLoad final : public IDelayedBlocksBuild
{
public:
    BucketLoad(
        GraceHashJoin & join_, BucketPtr bucket_, VectorWithMemoryTracking<RightPart> parts_, size_t num_streams, size_t num_build_streams_)
        : join(join_)
        , bucket(std::move(bucket_))
        , parts(std::move(parts_))
        , num_build_streams(num_build_streams_)
        , streams(num_streams)
    {
    }

    bool step(size_t stream_index) override
    {
        if (stream_index >= streams.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Stream {} of {} is out of range for the load of grace hash join bucket {}",
                stream_index, streams.size(), bucket->idx);

        Stream & stream = streams[stream_index];
        if (!stream.reader)
        {
            /// The hash table has fewer build streams than the pipeline has streams when the bucket has few parts
            /// or the pipeline is wider than `max_threads`. The first streams to come take them.
            if (!stream.build_stream)
            {
                const size_t build_stream = next_build_stream.fetch_add(1, std::memory_order_relaxed);
                if (build_stream >= num_build_streams)
                    return false;
                stream.build_stream = build_stream;
            }

            const size_t part = next_part.fetch_add(1, std::memory_order_relaxed);
            if (part >= parts.size())
                return false;

            stream.part = part;
            stream.blocks_left = parts[part].num_blocks;
            stream.reader.emplace(bucket->getRightTableReader(parts[part]));
        }

        Block block = (*stream.reader)->read();
        if (block.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of grace hash join bucket {} ended {} blocks before its {} blocks were read",
                stream.part, bucket->idx, stream.blocks_left, parts[stream.part].num_blocks);

        /// A step that fails while the other streams are in the middle of the same load.
        fiu_do_on(FailPoints::grace_hash_join_fail_in_bucket_load,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the load of grace hash join bucket {}", bucket->idx);
        });

        num_rows.fetch_add(block.rows(), std::memory_order_relaxed);
        join.addBlockToJoinImpl(
            std::move(block), JoinBuildContext::forStream(*stream.build_stream, num_build_streams), /*parallel_load=*/ true);

        --stream.blocks_left;
        if (stream.blocks_left == 0)
        {
            stream.reader.reset();
            num_loaded_parts.fetch_add(1, std::memory_order_relaxed);
        }
        return true;
    }

    [[nodiscard]] size_t getNumRows() const { return num_rows.load(std::memory_order_relaxed); }
    [[nodiscard]] size_t getNumParts() const { return parts.size(); }
    [[nodiscard]] size_t getNumLoadedParts() const { return num_loaded_parts.load(std::memory_order_relaxed); }

private:
    /// What one stream of the pipeline is doing. Only that stream reads and writes it.
    struct Stream
    {
        /// The build stream of the hash table that this stream inserts through.
        std::optional<size_t> build_stream;
        /// The part that the stream is reading, and how many of its blocks are left.
        std::optional<TemporaryBlockStreamReaderHolder> reader;
        size_t part = 0;
        size_t blocks_left = 0;
    };

    /// The join outlives the load: every processor that can call `step` holds the join.
    GraceHashJoin & join;
    const BucketPtr bucket;
    const VectorWithMemoryTracking<RightPart> parts;
    const size_t num_build_streams;

    VectorWithMemoryTracking<Stream> streams;
    std::atomic<size_t> next_build_stream = 0;
    std::atomic<size_t> next_part = 0;
    std::atomic<size_t> num_loaded_parts = 0;
    std::atomic<size_t> num_rows = 0;
};

bool GraceHashJoin::startNextBucket(size_t num_streams)
{
    if (current_bucket == nullptr)
        return false;

    size_t bucket_idx = current_bucket->idx;

    if (hash_join)
    {
        stats.foldIn(*hash_join);
        /// This bucket is about to be released, so its share of the hard cap has to survive it.
        accounted_right_rows += hash_join->getTotalRowCount();
        accounted_right_bytes += hash_join->getTotalByteCount();
    }

    if (stop_after_current_bucket)
    {
        current_bucket = nullptr;
        return false;
    }

    size_t prev_keys_num = 0;
    if (hash_join && buckets.size() > 1)
    {
        prev_keys_num = hash_join->getTotalRowCount();
    }

    for (bucket_idx = bucket_idx + 1; bucket_idx < buckets.size(); ++bucket_idx)
    {
        current_bucket = buckets[bucket_idx].get();
        if (current_bucket->empty())
        {
            LOG_TRACE(log, "Skipping empty bucket {}", bucket_idx);
            continue;
        }

        auto right_parts = current_bucket->startJoining();
        /// A build stream of the hash table for every stream that can have a part of its own, but no more than
        /// `max_threads` of them: that is how many an in-memory join made later for this bucket has.
        const size_t load_streams = std::min({num_streams, max_threads, right_parts.size()});
        /// Not with join size limits, which would count every bucket's empty two-level table.
        bool parallel = load_streams > 1 && !parameters->settings.legacy_join_size_limits_trigger_spilling && parameters->getSizeLimits().max_bytes == 0
            && parameters->settings.hash_join_layout == HashJoinLayout::PARALLEL
            && parameters->canUseParallelLayout();
        hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_idx), prev_keys_num, parallel ? load_streams : 0);
        hash_join_has_rows_without_keys = false;
        /// The bucket splits at half of the threshold: an empty two-level table that took more than half of that would split it on every block.
        if (parallel && external_join_threshold > 0 && hash_join->getTotalByteCount() * 4 > external_join_threshold)
        {
            parallel = false;
            hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_idx), prev_keys_num);
        }

        if (parallel)
        {
            LOG_TRACE(log, "Loading bucket {} from {} parts through {} build streams", bucket_idx, right_parts.size(), load_streams);
            bucket_load = std::make_shared<BucketLoad>(*this, buckets[bucket_idx], std::move(right_parts), num_streams, load_streams);
        }

        bucket_started = true;
        return true;
    }

    LOG_TRACE(log, "Finished loading all {} buckets", buckets.size());

    current_bucket = nullptr;
    return false;
}

DelayedBlocksBuildPtr GraceHashJoin::getDelayedBlocksBuild(size_t num_streams)
{
    std::lock_guard current_bucket_lock(current_bucket_mutex);

    if (bucket_started)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Grace hash join bucket {} was started and not finished", current_bucket->idx);

    /// Without a bucket, or with a bucket that one stream loads, there is nothing to share:
    /// `getDelayedChunks` ends the join or loads the bucket.
    if (!startNextBucket(num_streams))
        return nullptr;
    return bucket_load;
}

ChunksStreamPtr GraceHashJoin::getDelayedChunks()
{
    std::lock_guard current_bucket_lock(current_bucket_mutex);

    if (!bucket_started && !startNextBucket(1))
        return nullptr;
    bucket_started = false;

    const size_t bucket_idx = current_bucket->idx;
    const size_t min_block_rows = parameters->settings.min_joined_block_size_rows;
    const size_t min_block_bytes = parameters->settings.min_joined_block_size_bytes;
    size_t num_rows = 0; /// count rows that were written and rehashed
    if (auto load = std::exchange(bucket_load, nullptr))
    {
        /// A part is taken by one stream, which reads it to the end, and the caller has let every stream do all
        /// its steps: no part can be left.
        if (load->getNumLoadedParts() != load->getNumParts())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only {} of {} parts of grace hash join bucket {} are loaded",
                load->getNumLoadedParts(), load->getNumParts(), bucket_idx);
        num_rows = load->getNumRows();
    }
    else
    {
        /// An ALL join stores every right block it is given. The ANY, SEMI and ANTI maps of a LEFT or INNER join
        /// drop a block that adds no new key, and a merged read would keep the rows of the parts they drop.
        const bool merge_right_reads = parameters->spec->strictness == JoinStrictness::All;
        auto right_reader = current_bucket->getRightTableReader(
            merge_right_reads ? min_block_rows : 0, merge_right_reads ? min_block_bytes : 0);
        for (Block block = right_reader.read(); !block.empty(); block = right_reader.read())
        {
            num_rows += block.rows();
            addBlockToJoinImpl(std::move(block), JoinBuildContext::serial());
        }
    }
    hash_join->onBuildPhaseFinish();

    /// The same hard cap as during the build phase, now that this bucket's hash table is complete.
    /// `join_overflow_mode = 'break'` keeps this bucket, the way `HashJoin` keeps the block that crossed
    /// the cap, and stops before the next one.
    if (!parameters->settings.legacy_join_size_limits_trigger_spilling && !checkSizeLimits())
        stop_after_current_bucket = true;

    LOG_TRACE(log, "Loaded bucket {} with {}(/{}) rows, {}",
        bucket_idx, hash_join->getTotalRowCount(), num_rows, ReadableSize(hash_join->getTotalByteCount()));

    return std::make_unique<DelayedBlocks>(
        bucket_idx, buckets, hash_join, left_key_positions, min_block_rows, min_block_bytes);
}

GraceHashJoin::InMemoryJoinPtr GraceHashJoin::makeInMemoryJoin(const String & bucket_id, size_t reserve_num, size_t parallel_streams)
{
    /// One bucket unless several streams load the bucket together: an empty two-level table counts against
    /// `max_bytes_before_external_join`. A one-bucket join still gets `max_threads` build streams, one per caller.
    auto join = std::make_unique<HashJoin>(
        parameters, right_sample_block, any_take_last_row, reserve_num, bucket_id,
        parallel_streams > 0 ? HashJoinBuildLayout::twoLevel(parallel_streams) : HashJoinBuildLayout::oneBucket(max_threads));
    /// A bucket that outgrows memory is rebucketed, which reads its right blocks back out - and that
    /// can happen at any point, so these blocks are never dropped.
    join->keepRightBlocksForAnotherAlgorithm();
    return join;
}

Block GraceHashJoin::prepareRightBlock(const Block & block)
{
    return HashJoin::prepareRightBlock(block, hash_join_sample_block, hash_join_sample_positions);
}

bool GraceHashJoin::hasRightRowsWithoutKeys(const Block & block) const
{
    if (all_right_rows_have_keys || block.rows() == 0)
        return false;

    for (size_t key_position : right_key_positions)
    {
        const ColumnPtr column = block.getByPosition(key_position).column->convertToFullColumnIfConst();
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(column.get()))
        {
            /// A column without a null map has no NULLs.
            auto null_map = nullable->tryGetNullMapData();
            if (null_map && std::ranges::any_of(*null_map, [](UInt8 is_null) { return is_null != 0; }))
                return true;
        }
        else if (const auto * low_cardinality = checkAndGetColumn<ColumnLowCardinality>(column.get()))
        {
            if (low_cardinality->containsNull())
                return true;
        }
    }

    if (!right_condition_position)
        return false;

    const JoinCommon::JoinMask mask = JoinCommon::getColumnAsMask(block, right_condition_position);
    if (mask.getKind() == JoinCommon::JoinMask::Kind::AllTrue)
        return false;
    for (size_t row = 0, rows = block.rows(); row < rows; ++row)
        if (mask.isRowFiltered(row))
            return true;
    return false;
}

bool GraceHashJoin::canForceRepartition() const
{
    /// A forced split must not fail the query, so skip it once the bucket count is at the limit. Nor
    /// after `join_overflow_mode = 'break'` latched: the halves it would flush are about to be dropped.
    return hash_join && !stop_after_current_bucket && hash_join->getTotalRowCount() > 1
        && getNumBuckets() * 2 <= max_num_buckets;
}

/// Split the bucket held in memory: `rehashBuckets` doubles the bucket count, so about half of its rows
/// move to the new bucket on disk. Caller holds `hash_join_mutex`; `leftover` is not in the table yet.
void GraceHashJoin::repartitionCurrentBucket(size_t prev_keys_num, Block leftover, JoinBuildContext context)
{
    const size_t bucket_index = current_bucket->idx;
    // Must use the latest buckets snapshot in case that it has been rehashed by other threads.
    Buckets buckets_snapshot = rehashBuckets();
    /// The replacement table reserves only ~half, so capture the peak before the rehash splits it away.
    stats.peak_in_memory_bytes = std::max(stats.peak_in_memory_bytes, hash_join->getPeakBuildBytes());
    /// `releaseJoinedBlocks` resets the join's data before it finishes allocating, so detach
    /// first: a throw must not leave `hash_join` pointing at a join whose data is gone.
    auto released_join = std::move(hash_join);
    auto right_blocks = released_join->releaseJoinedBlocks(/* restructure */ false);
    const size_t parallel_streams = released_join->supportParallelJoin() ? released_join->getMaxBuildThreads() : 0;
    released_join.reset();

    {
        Blocks leftovers;
        leftovers.reserve(right_blocks.size() + 1);

        if (leftover.rows() > 0)
        {
            Blocks blocks = JoinCommon::scatterBlockByHash(right_key_positions, leftover, buckets_snapshot.size());
            flushBlocksToBuckets<JoinTableSide::Right>(blocks, buckets_snapshot, bucket_index);
            leftovers.emplace_back(std::move(blocks[bucket_index]));
        }

        for (const auto & right_block : right_blocks)
        {
            Blocks blocks = JoinCommon::scatterBlockByHash(right_key_positions, right_block, buckets_snapshot.size());
            flushBlocksToBuckets<JoinTableSide::Right>(blocks, buckets_snapshot, bucket_index);
            leftovers.emplace_back(std::move(blocks[bucket_index]));
        }

        leftover = concatenateBlocks(leftovers);
    }

    /// The rows without a key may have moved to the other half.
    hash_join_has_rows_without_keys = hasRightRowsWithoutKeys(leftover);

    /// `rehashBuckets` doubles the bucket count from N to 2N. Of the `prev_keys_num` rows that
    /// were in this bucket, about half map to bucket `i` and half to bucket `i + N` under the
    /// new modulus, so ~half stay here and the rest are flushed to disk. Reserving for the
    /// full `prev_keys_num` would allocate a power-of-two buffer for the pre-rehash size and
    /// immediately blow past `max_bytes_before_external_join`.
    hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_index), prev_keys_num / 2, parallel_streams);

    if (leftover.rows() > 0)
        hash_join->addSavedBlockToJoin(leftover, context.callerChecksLimits());
}

ProcessorMemoryStats GraceHashJoin::getMemoryStats() const
{
    std::lock_guard lock(hash_join_mutex);
    /// Offer nothing once this bucket cannot be split any further, so that the scheduler moves on to a
    /// join that can still free memory instead of asking this one again.
    if (!canForceRepartition())
        return {};

    ProcessorMemoryStats res;
    const auto bytes = hash_join->getTotalByteCount();
    /// One split moves about half of the in-memory bucket to disk.
    res.spillable_memory_bytes = bytes / 2;
    /// Reserve for hash-table growth using the full bucket size.
    res.need_reserved_memory_bytes = bytes * 3;
    return res;
}

size_t GraceHashJoin::spill(size_t at_least_bytes)
{
    std::lock_guard load_lock(load_mutex);
    std::lock_guard lock(hash_join_mutex);
    if (!at_least_bytes || !canForceRepartition())
        return 0;

    /// Let the scheduler check the remaining estimate before requesting another split.
    const size_t before = hash_join->getTotalByteCount();
    /// The bucket's inner `HashJoin` is exclusively held by `hash_join_mutex`.
    repartitionCurrentBucket(hash_join->getTotalRowCount(), {}, JoinBuildContext::serial());
    const size_t after = hash_join->getTotalByteCount();
    return before > after ? before - after : 0;
}

void GraceHashJoin::addBlockToJoinImpl(Block block, JoinBuildContext context, bool parallel_load)
{
    Buckets buckets_snapshot = getCurrentBuckets();
    size_t bucket_index = current_bucket->idx;
    Block current_block;

    {
        Blocks blocks = JoinCommon::scatterBlockByHash(right_key_positions, block, buckets_snapshot.size());
        flushBlocksToBuckets<JoinTableSide::Right>(blocks, buckets_snapshot, bucket_index);
        current_block = std::move(blocks[bucket_index]);
    }

    if (current_block.rows() == 0)
        return;

    bool block_added = false;
    if (parallel_load)
    {
        std::shared_lock load_lock(load_mutex);
        if (hash_join && hash_join->supportParallelJoin() && buckets_snapshot.size() == getNumBuckets()
            && !(external_join_threshold > 0 && hash_join->getTotalByteCount() * 2 >= external_join_threshold))
        {
            /// Record the rows without a key that are added here as well: a later block that takes the path below
            /// must not mistake a bucket that holds such rows for a bucket of one key.
            if (!hash_join_has_rows_without_keys && hasRightRowsWithoutKeys(current_block))
                hash_join_has_rows_without_keys = true;
            hash_join->addSavedBlockToJoin(current_block, context.callerChecksLimits());
            if (!hasMemoryOverflow(hash_join->getTotalRowCount(), hash_join->getTotalByteCount()))
                return;
            block_added = true;
        }
    }

    // Add block to the in-memory join
    {
        std::unique_lock load_lock(load_mutex, std::defer_lock);
        if (parallel_load)
            load_lock.lock();
        std::lock_guard lock(hash_join_mutex);
        if (!hash_join)
        {
            hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_index));
            hash_join_has_rows_without_keys = false;
        }

        // buckets size has been changed in other threads. Need to scatter current_block again.
        // rehash could only happen under hash_join_mutex's scope.
        auto current_buckets = getCurrentBuckets();
        if (buckets_snapshot.size() != current_buckets.size())
        {
            /// The split that changed the count took this block with the rest of the bucket.
            if (block_added)
                return;
            LOG_TRACE(log, "mismatch buckets size. previous:{}, current:{}", buckets_snapshot.size(), getCurrentBuckets().size());
            Blocks blocks = JoinCommon::scatterBlockByHash(right_key_positions, current_block, current_buckets.size());
            flushBlocksToBuckets<JoinTableSide::Right>(blocks, current_buckets, bucket_index);
            current_block = std::move(blocks[bucket_index]);
            if (!current_block.rows())
                return;
        }
        auto prev_keys_num = hash_join->getTotalRowCount();
        size_t pre_total_bytes = hash_join->getTotalByteCount();

        /// Pre-check: rehash when the in-memory bucket alone is already past half of the
        /// owner-supplied auto-spill cap. The inner `HashJoin::addBlockToJoin` grows its
        /// hash buffer in power-of-two steps. Doubling from X to 2X transiently holds 3X
        /// (old buffer + new buffer being filled), so a post-add check can race with that
        /// doubling and observe the OOM only as an allocator exception.
        ///
        /// We trigger the rehash on the existing table size and deliberately do NOT factor
        /// in the incoming block: `block.allocatedBytes()` is a misleading lower bound on
        /// the actual hash-table cost (cell overhead, load-factor padding, resize peaks),
        /// so a tiny block could leave a near-full bucket bypassing the pre-check and OOM
        /// during the resize. Mirrors `SpillingHashJoin::addChunk`.
        ///
        /// Skip it for a bucket of one key, as `hasMemoryOverflow` does: one key can't be split, every split would move
        /// the whole bucket and double the bucket count again. Only when every right row the bucket keeps is in the hash
        /// table, though: rows with a NULL key part or rejected by the `ON` filter are kept too (by `ALL` joins and outer
        /// joins) without a key of their own, and they can still be split. This looks at the rows the bucket actually
        /// holds, not at the key types: a `Nullable` key whose values in this bucket are not NULL can't be split either.
        /// The block joins the bucket either way: it is added below, or carried over by `repartitionCurrentBucket`.
        if (!hash_join_has_rows_without_keys)
            hash_join_has_rows_without_keys = hasRightRowsWithoutKeys(current_block);
        const bool one_key_bucket = prev_keys_num == 1 && !hash_join_has_rows_without_keys;
        const bool pre_threshold_overflow
            = !one_key_bucket && external_join_threshold > 0 && pre_total_bytes * 2 >= external_join_threshold;

        if (!block_added && !pre_threshold_overflow)
        {
            hash_join->addSavedBlockToJoin(current_block, context.callerChecksLimits());
            block_added = true;
            size_t hash_join_total_keys = hash_join->getTotalRowCount();
            size_t hash_join_total_bytes = hash_join->getTotalByteCount();
            if (!hasMemoryOverflow(hash_join_total_keys, hash_join_total_bytes))
                return;
        }

        if (block_added)
            current_block = {};
        /// else: we did not add the block, so we must include it when re-scattering after rehash.

        repartitionCurrentBucket(prev_keys_num, std::move(current_block), context);

        /// One split per block, so a bucket can end the build phase above the threshold - a single huge block,
        /// or one whose rows nearly all belong here. The threshold says when to start spilling, it is not a
        /// ceiling on the bucket: splitting until it fits would fail outright on data one key cannot split.
    }
}

size_t GraceHashJoin::getNumBuckets() const
{
    std::shared_lock lock(rehash_mutex);
    return buckets.size();
}

GraceHashJoin::Buckets GraceHashJoin::getCurrentBuckets() const
{
    std::shared_lock lock(rehash_mutex);
    return buckets;
}

void GraceHashJoin::onBuildPhaseFinish()
{
    // It cannot be called concurrently with other IJoin methods
    if (auto filter = std::exchange(join_bloom_filter, nullptr))
        filter->publish();

    if (!hash_join)
        return;

    hash_join->onBuildPhaseFinish();
}

void GraceHashJoin::takeOverJoinBloomFilters()
{
    prepareJoinBloomFilter(leaveBloomFiltersToJoin(*parameters, /*decides_from_probed_rows=*/false));
}

void GraceHashJoin::prepareJoinBloomFilter(VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates)
{
    if (candidates.empty())
        return;
    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        return;
    /// A standalone `grace_hash` join in legacy mode has no threshold. Its cap is `max_bytes_in_join`, and zero does not
    /// mean unlimited here: the filter starts at the stream filter's size.
    const size_t max_filter_bytes = external_join_threshold ? external_join_threshold / 2 : parameters->getSizeLimits().max_bytes;
    join_bloom_filter
        = std::make_unique<GraceJoinBloomFilter>(query_context->getRuntimeFilterLookup(), std::move(candidates), max_filter_bytes);
}
}
