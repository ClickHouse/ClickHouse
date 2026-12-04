#include <Compression/CompressedWriteBuffer.h>
#include <Core/Settings.h>
#include <Formats/NativeWriter.h>
#include <Formats/formatBlock.h>
#include <Interpreters/Context.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinSpillBudget.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/FailPoint.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/thread_local_rng.h>

#include <numeric>
#include <fmt/format.h>


namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForJoin;
    extern const Metric GraceHashJoinLoadThreads;
    extern const Metric GraceHashJoinLoadThreadsActive;
    extern const Metric GraceHashJoinLoadThreadsScheduled;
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
}

namespace
{
    class AccumulatedBlockReader
    {
    public:
        AccumulatedBlockReader(TemporaryBlockStreamReaderHolder reader_,
                               std::mutex & mutex_,
                               size_t result_block_size_ = 0,
                               bool inject_read_failure_ = false)
            : reader(std::move(reader_))
            , mutex(mutex_)
            , result_block_size(result_block_size_)
            , inject_read_failure(inject_read_failure_)
        {
            if (!reader)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Reader is nullptr");
        }

        Block read()
        {
            std::lock_guard lock(mutex);

            if (eof)
                return {};

            Blocks blocks;
            size_t rows_read = 0;
            // One AccumulatedBlockReader is shared between concurrent DelayedJoinedBlocksWorkerTransform
            // threads. If reader->read() throws (e.g. a mid-read MEMORY_LIMIT_EXCEEDED cancels the
            // underlying ReadBuffer), mark the reader finished before propagating so a sibling worker
            // does not re-enter read() on the now-canceled buffer (which trips chassert(!isCanceled())).
            try
            {
                do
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

                    Block block = reader->read();
                    rows_read += block.rows();
                    if (block.empty())
                    {
                        eof = true;
                        return concatenateBlocks(blocks);
                    }
                    blocks.push_back(std::move(block));
                } while (rows_read < result_block_size);
            }
            catch (...)
            {
                eof = true;
                throw;
            }

            return concatenateBlocks(blocks);
        }

    private:
        TemporaryBlockStreamReaderHolder reader;
        std::mutex & mutex;

        const size_t result_block_size;
        const bool inject_read_failure;
        bool eof = false;
    };

    std::vector<size_t> generateRandomPermutation(size_t from, size_t to)
    {
        size_t size = to - from;
        std::vector<size_t> indices(size);
        std::iota(indices.begin(), indices.end(), from);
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
        addBlockImpl(block, left_file, left_write_error, lock);
    }

    void addRightBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(right_file_mutex);
        addBlockImpl(block, right_file, right_write_error, lock);
        addToRightPart(block);
    }

    bool tryAddLeftBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(left_file_mutex, std::try_to_lock);
        return addBlockImpl(block, left_file, left_write_error, lock);
    }

    bool tryAddRightBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(right_file_mutex, std::try_to_lock);
        if (!addBlockImpl(block, right_file, right_write_error, lock))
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

    AccumulatedBlockReader getRightTableReader()
    {
        ensureState(State::JOINING_BLOCKS);
        return AccumulatedBlockReader(right_file.getReadStream(), right_file_mutex);
    }

    TemporaryBlockStreamReaderHolder getRightTableReader(const RightPart & part)
    {
        ensureState(State::JOINING_BLOCKS);
        return right_file.getReadStream(part.position, part.end);
    }

    AccumulatedBlockReader getLeftTableReader()
    {
        ensureState(State::JOINING_BLOCKS);
        return AccumulatedBlockReader(left_file.getReadStream(), left_file_mutex, 0, /*inject_read_failure_=*/true);
    }

    /// Spilled bytes for this bucket. Only called after the join
    /// has finished, when no thread is writing to the files.
    TemporaryDataBuffer::Stat leftSpillStat() const { return left_file.getHolder()->getStat(); }
    TemporaryDataBuffer::Stat rightSpillStat() const { return right_file.getHolder()->getStat(); }

    const size_t idx;

private:
    bool
    addBlockImpl(const Block & block, TemporaryBlockStreamHolder & writer, ExecutionStatus & error, std::unique_lock<std::mutex> & lock)
    {
        ensureState(State::WRITING_BLOCKS);

        if (!lock.owns_lock())
            return false;

        /// A failed write cancels the file, and the query fails with that error, not with a write to the canceled file.
        if (error.code)
            throw Exception(error.code, "Bucket {} failed to write a block before: {}", idx, error.message);

        if (block.rows())
            is_empty = false;

        try
        {
            writer->write(block);
        }
        catch (...)
        {
            error = ExecutionStatus(getCurrentExceptionCode(), getCurrentExceptionMessage(/*with_stacktrace=*/false));
            throw;
        }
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
    /// Under the mutex of their file.
    ExecutionStatus left_write_error;
    ExecutionStatus right_write_error;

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
    std::shared_ptr<TableJoin> table_join_,
    SharedHeader left_sample_block_,
    SharedHeader right_sample_block_,
    TemporaryDataOnDiskScopePtr tmp_data_,
    bool any_take_last_row_,
    size_t external_join_threshold_,
    size_t max_threads_,
    JoinSpillBudgetPtr spill_budget_)
    : log{getLogger("GraceHashJoin")}
    , table_join{std::move(table_join_)}
    , left_sample_block{left_sample_block_}
    , right_sample_block{right_sample_block_}
    , any_take_last_row{any_take_last_row_}
    , initial_num_buckets(initial_num_buckets_)
    , max_num_buckets(max_num_buckets_)
    , external_join_threshold(external_join_threshold_)
    , max_threads(std::max<size_t>(1, max_threads_))
    , spill_budget(
          spill_budget_ ? std::move(spill_budget_)
                        : (external_join_threshold_ ? std::make_shared<JoinSpillBudget>(external_join_threshold_) : nullptr))
    , left_key_names(table_join->getOnlyClause().key_names_left)
    , right_key_names(table_join->getOnlyClause().key_names_right)
    , tmp_data(tmp_data_->childScope(
          {
              .current_metric = CurrentMetrics::TemporaryFilesForJoin,
              .bytes_compressed = ProfileEvents::ExternalJoinCompressedBytes,
              .bytes_uncompressed = ProfileEvents::ExternalJoinUncompressedBytes,
              .num_files = ProfileEvents::ExternalJoinWritePart,
              .spilled_to_disk_operator = "join",
          },
          table_join->temporaryFilesBufferSize(),
          table_join->temporaryFilesCodec()))
    , hash_join(makeInMemoryJoin("grace0"))
    , hash_join_sample_block(hash_join->savedBlockSample())
{
    if (!GraceHashJoin::isSupported(table_join))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "GraceHashJoin is not supported for this join type");

    /// In legacy mode the size limits still drive spilling, so there is nothing to require here.
    if (external_join_threshold == 0 && !table_join->legacyJoinSizeLimitsTriggerSpilling())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "join_algorithm = 'grace_hash' is external from the first block and needs a spill threshold, but neither "
            "max_bytes_before_external_join nor max_bytes_ratio_before_external_join resolved to a non-zero value. Set "
            "max_bytes_before_external_join, or set max_bytes_ratio_before_external_join on a server that has memory limits "
            "configured (the ratio is ignored without them). Leaving join_algorithm at its default lets ClickHouse "
            "pick an algorithm that fits the settings you have");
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

bool GraceHashJoin::isSupported(const std::shared_ptr<TableJoin> & table_join)
{
    bool is_asof = (table_join->strictness() == JoinStrictness::Asof);
    auto kind = table_join->kind();
    return !is_asof && (isInner(kind) || isLeft(kind) || isRight(kind) || isFull(kind)) && table_join->oneDisjunct();
}

GraceHashJoin::~GraceHashJoin() = default;

bool GraceHashJoin::addBlockToJoin(const Block & block, size_t /*num_rows*/, JoinBuildContext context)
{
    if (current_bucket == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "GraceHashJoin is not initialized");

    /// The bucket in memory reached a `break` limit.
    if (stop_after_current_bucket)
        return false;

    addBlockToJoinImpl(materializeBlock(block), context);

    if (stop_after_current_bucket)
        return false;

    /// In legacy mode the size limits spill instead (see `hasMemoryOverflow`). Otherwise the blocks wait for a round that may
    /// drop some of them, so the limits are checked after it.
    return true;
}

bool GraceHashJoin::checkSizeLimits() const
{
    /// Count what the hash tables hold, exactly as `HashJoin` does when it checks the same limits: the
    /// buckets built so far plus the one in memory now. Rows a bucket drops (NULL keys) or collapses
    /// behind one key are not counted, and the map overhead is. A bucket still on disk has no hash table
    /// yet, so a spilled join reaches the cap only once that bucket is loaded in `getDelayedBlocks`.
    return table_join->sizeLimits().check(
        accounted_right_rows + getTotalRowCount(),
        accounted_right_bytes + getTotalByteCount(),
        "JOIN",
        ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
}

bool GraceHashJoin::hasMemoryOverflow(size_t total_rows, size_t total_bytes) const
{
    /// One row (or one scatter hash) can't be split, avoid loop.
    if (!residentRowsCanSplit())
        return false;
    /// Only the threshold decides when to spill, the size limits are caps (see `checkSizeLimits`).
    bool has_overflow = spill_budget && spill_budget->exhausted();

    /// Legacy mode: the size limits spill as well. Standalone `grace_hash` is built with no threshold
    /// then, `SpillingHashJoin` still passes one, so whichever comes first wins for the adaptive path.
    if (!has_overflow && table_join->legacyJoinSizeLimitsTriggerSpilling())
        has_overflow = !table_join->sizeLimits().softCheck(total_rows, total_bytes);

    if (has_overflow)
        LOG_TRACE(log, "Memory overflow at {} in {} rows (spill threshold {}, max_bytes_in_join {}, max_rows_in_join {})",
            ReadableSize(total_bytes), total_rows, ReadableSize(external_join_threshold),
            ReadableSize(table_join->sizeLimits().max_bytes), table_join->sizeLimits().max_rows);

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

void GraceHashJoin::checkTypesOfKeys(const Block & block) const
{
    chassert(hash_join);
    hash_join->checkTypesOfKeys(block);
}

void GraceHashJoin::initialize(const Block & sample_block)
{
    left_sample_block = std::make_shared<const Block>(sample_block.cloneEmpty());
    output_sample_block = left_sample_block->cloneEmpty();
    auto res = hash_join->joinBlock(output_sample_block)->next();
    output_sample_block = std::move(res.block);
    initBuckets();
}

JoinResultPtr GraceHashJoin::joinBlock(Block block)
{
    throwIfFailed();
    if (wave_pending.load(std::memory_order_acquire))
        finishWavesInline();

    /// Check if hash join post build optimizations could be performed.
    if (bucket_sealed.load(std::memory_order_acquire) && hash_join && getNumBuckets() <= 1)
    {
        std::lock_guard lock(hash_join_mutex);
        if (hash_join && hash_join->hasPostBuildPhase())
            hash_join->runPostBuildPhase();
    }

    if (block.rows() == 0)
        return hash_join->joinBlock(block);

    materializeBlockInplace(block);

    /// number of buckets doesn't change after right table is split to buckets, i.e. read-only access to buckets
    /// so, no need to copy buckets here
    size_t num_buckets = getNumBuckets();
    Blocks blocks = JoinCommon::scatterBlockByHash(left_key_names, block, num_buckets);

    block = std::move(blocks[current_bucket->idx]);
    flushBlocksToBuckets<JoinTableSide::Left>(blocks, buckets);
    blocks.clear();

    auto res = hash_join->joinBlock(std::move(block));
    return res;
}

void GraceHashJoin::setTotals(const Block & block)
{
    std::lock_guard lock(totals_mutex);
    IJoin::setTotals(block);
}

const Block & GraceHashJoin::getTotals() const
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
    if (!isEmptyForEmptyRightSide(table_join->kind(), table_join->strictness()))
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
IBlocksStreamPtr
GraceHashJoin::getNonJoinedBlocks(const Block & left_sample_block_, const Block & result_sample_block_, UInt64 max_block_size_) const
{
    return hash_join->getNonJoinedBlocks(left_sample_block_, result_sample_block_, max_block_size_);
}

class GraceHashJoin::DelayedBlocks : public IBlocksStream
{
public:
    explicit DelayedBlocks(
        size_t current_bucket_,
        Buckets buckets_,
        InMemoryJoinPtr hash_join_,
        const Names & left_key_names_,
        const Names & right_key_names_)
        : current_bucket(current_bucket_)
        , buckets(std::move(buckets_))
        , hash_join(std::move(hash_join_))
        , left_reader(buckets[current_bucket]->getLeftTableReader())
        , left_key_names(left_key_names_)
        , right_key_names(right_key_names_)
    {
    }

    Block nextImpl() override
    {
        JoinResultPtr not_processed = nullptr;
        std::shared_lock shared(eof_mutex);

        while (true)
        {
            if (not_processed)
            {
                auto res = not_processed->next();
                chassert(!res.next_block);
                if (!res.is_last)
                {
                    std::lock_guard lock(extra_block_mutex);
                    not_processed_results.emplace_back(std::move(not_processed));
                }

                return std::move(res.block);
            }

            std::lock_guard lock(extra_block_mutex);
            if (not_processed_results.empty())
                break;

            not_processed = std::move(not_processed_results.front());
            not_processed_results.pop_front();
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
                    /// * we're called from `IBlocksStream::next()`
                    /// * another thread just read the last block from `left_reader` and now is in the process of or about to call `joinBlock()`
                    /// * it might be that `joinBlock()` will leave some rows in the `not_processed`
                    /// * but if the current thread will return now an empty block `finished` will be set to true in `IBlocksStream::next()` and
                    ///   these not processed rows will be lost
                    /// So we shouldn't finish execution while there is at least one in-flight `joinBlock()` call. Let's wait until we're alone
                    /// and double check if there are any not processed rows left.
                    std::unique_lock exclusive(eof_mutex);

                    std::lock_guard lock(extra_block_mutex);
                    if (!not_processed_results.empty())
                        there_are_still_might_be_rows_to_process = true;
                }
                return there_are_still_might_be_rows_to_process ? nextImpl() : Block();
            }

            // block comes from left_reader, need to join with right table to get the result.
            Blocks blocks = JoinCommon::scatterBlockByHash(left_key_names, block, num_buckets);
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

        chassert(!next.next_block);
        if (!next.is_last)
        {
            std::lock_guard lock(extra_block_mutex);
            not_processed_results.emplace_back(std::move(res));
        }

        return std::move(next.block);
    }

    const size_t current_bucket;
    Buckets buckets;
    InMemoryJoinPtr hash_join;

    AccumulatedBlockReader left_reader;

    Names left_key_names;
    Names right_key_names;

    std::mutex extra_block_mutex;
    std::list<JoinResultPtr> not_processed_results TSA_GUARDED_BY(extra_block_mutex);

    SharedMutex eof_mutex;
};

IBlocksStreamPtr GraceHashJoin::getDelayedBlocks()
{
    throwIfFailed();
    if (wave_pending.load(std::memory_order_acquire))
        finishWavesInline();

    std::lock_guard current_bucket_lock(current_bucket_mutex);

    if (current_bucket == nullptr)
        return nullptr;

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
        return nullptr;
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

        const auto right_parts = current_bucket->startJoining();
        const size_t load_threads = std::min(max_threads, right_parts.size());
        /// Not with join size limits, which would count every bucket's empty two-level table.
        bool parallel = load_threads > 1 && !table_join->legacyJoinSizeLimitsTriggerSpilling() && table_join->sizeLimits().max_bytes == 0
            && table_join->hashJoinLayout() == HashJoinLayout::PARALLEL
            && table_join->preferParallelHashLayout(HashJoinLayout::PARALLEL, {}, 0);
        {
            std::lock_guard lock(hash_join_mutex);
            startInMemoryJoin(bucket_idx, prev_keys_num, parallel ? load_threads : 0);
            /// The bucket splits at half of the threshold: an empty two-level table that took more than half of that would split it on every block.
            if (parallel && external_join_threshold > 0 && hash_join->getTotalByteCount() * 4 > external_join_threshold)
            {
                parallel = false;
                startInMemoryJoin(bucket_idx, prev_keys_num);
            }
        }
        size_t num_rows = 0; /// count rows that were written and rehashed
        if (parallel)
            num_rows = loadBucketInParallel(right_parts, load_threads);
        else
        {
            auto right_reader = current_bucket->getRightTableReader();
            for (Block block = right_reader.read(); !block.empty(); block = right_reader.read())
            {
                num_rows += block.rows();
                addBlockToJoinImpl(std::move(block), JoinBuildContext::serial());
            }
        }
        onBuildPhaseFinish();
        if (wave_pending.load(std::memory_order_acquire))
            finishWavesInline();

        LOG_TRACE(log, "Loaded bucket {} with {}(/{}) rows, {}",
            bucket_idx, hash_join->getTotalRowCount(), num_rows, ReadableSize(hash_join->getTotalByteCount()));

        return std::make_unique<DelayedBlocks>(current_bucket->idx, buckets, hash_join, left_key_names, right_key_names);
    }

    LOG_TRACE(log, "Finished loading all {} buckets", buckets.size());

    current_bucket = nullptr;
    return nullptr;
}

size_t GraceHashJoin::loadBucketInParallel(const VectorWithMemoryTracking<RightPart> & parts, size_t threads)
{
    if (!load_pool)
        load_pool = std::make_unique<ThreadPool>(CurrentMetrics::GraceHashJoinLoadThreads,
            CurrentMetrics::GraceHashJoinLoadThreadsActive, CurrentMetrics::GraceHashJoinLoadThreadsScheduled, max_threads - 1);
    LOG_TRACE(log, "Loading bucket {} from {} parts on {} threads", current_bucket->idx, parts.size(), threads);

    auto next_part = std::make_shared<std::atomic<size_t>>(0);
    auto num_rows = std::make_shared<std::atomic<size_t>>(0);
    auto load = [this, &parts, next_part, num_rows, threads](size_t stream)
    {
        const auto context = JoinBuildContext::forStream(stream, threads);
        for (size_t i = next_part->fetch_add(1); i < parts.size(); i = next_part->fetch_add(1))
        {
            auto reader = current_bucket->getRightTableReader(parts[i]);
            for (size_t block_num = 0; block_num < parts[i].num_blocks; ++block_num)
            {
                Block block = reader->read();
                if (block.empty())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of grace hash join bucket {} ended after {} of {} blocks",
                        i, current_bucket->idx, block_num, parts[i].num_blocks);
                num_rows->fetch_add(block.rows(), std::memory_order_relaxed);
                addBlockToJoinImpl(std::move(block), context, /*popped=*/nullptr, /*parallel_load=*/true);
            }
        }
    };

    ThreadPoolCallbackRunnerLocal<void> runner(*load_pool, ThreadName::GRACE_HASH_JOIN_LOAD);
    for (size_t stream = 1; stream < threads; ++stream)
        runner.enqueueAndKeepTrack([load, stream] { load(stream); });
    load(0);
    runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
    return num_rows->load();
}

GraceHashJoin::InMemoryJoinPtr GraceHashJoin::makeInMemoryJoin(const String & bucket_id, size_t reserve_num, size_t parallel_streams)
{
    /// One bucket unless the bucket is loaded on several threads: an empty two-level table counts against
    /// `max_bytes_before_external_join`. A one-bucket join still gets `max_threads` build streams, one per caller.
    auto join = std::make_unique<HashJoin>(
        table_join, right_sample_block, any_take_last_row, reserve_num, bucket_id,
        parallel_streams > 0 ? HashJoinBuildLayout::twoLevel(parallel_streams) : HashJoinBuildLayout::oneBucket(max_threads));
    /// A bucket that outgrows memory is rebucketed, which reads its right blocks back out - and that
    /// can happen at any point, so these blocks are never dropped.
    join->keepRightBlocksForAnotherAlgorithm();
    if (spill_budget)
        join->enableTwoPhaseBuild(spill_budget, /*limit_stops_each_stream=*/false);
    return join;
}

void GraceHashJoin::startInMemoryJoin(size_t bucket_index, size_t reserve_num, size_t parallel_streams)
{
    hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_index), reserve_num, parallel_streams);
    resident_hash.store(no_resident_rows, std::memory_order_relaxed);
    bucket_sealed.store(false, std::memory_order_release);
}

bool GraceHashJoin::bucketChecksLimits() const
{
    /// A bucket loaded after the probe is kept whole, and `getDelayedBlocks` checks the limits after it.
    return spill_budget && !table_join->legacyJoinSizeLimitsTriggerSpilling() && table_join->sizeLimits().hasLimits() && current_bucket
        && current_bucket->idx == 0;
}

Block GraceHashJoin::prepareRightBlock(const Block & block)
{
    return HashJoin::prepareRightBlock(block, hash_join_sample_block);
}

bool GraceHashJoin::canForceRepartition() const
{
    /// A forced split must not fail the query, so skip it once the bucket count is at the limit, once
    /// the bucket is sealed for probing, when all rows share one scatter hash, or after a `break` cap.
    return hash_join && !bucket_sealed.load(std::memory_order_relaxed) && !stop_after_current_bucket && residentRowsCanSplit()
        && getNumBuckets() * 2 <= max_num_buckets;
}

bool GraceHashJoin::residentRowsCanSplit() const
{
    if (!spill_budget)
        return hash_join && hash_join->getTotalRowCount() > 1;
    return resident_hash.load(std::memory_order_relaxed) == mixed_resident_hashes;
}

bool GraceHashJoin::addToInMemoryJoin(const Block & block, JoinBuildContext context, bool checked, bool & refused)
{
    const size_t raw_before = hash_join->getRawByteCount();
    const size_t rows_before = hash_join->getTotalRowCount();
    const JoinBuildContext join_context = bucketChecksLimits() ? context : context.callerChecksLimits();
    const bool keep_going = hash_join->tryAddBlockToJoin(block, join_context, refused, checked);
    if (!keep_going || hash_join->limitReached())
        stop_after_current_bucket = true;
    return !refused && (hash_join->getRawByteCount() != raw_before || hash_join->getTotalRowCount() != rows_before);
}

std::optional<UInt32> GraceHashJoin::residentHashOf(const Block & block) const
{
    /// Without `spill_budget` nothing reads it, and once the bucket holds rows of two hashes no block changes that.
    if (!spill_budget || resident_hash.load(std::memory_order_relaxed) == mixed_resident_hashes)
        return {};
    return JoinCommon::oneScatterHash(right_key_names, block);
}

void GraceHashJoin::addResidentRows(std::optional<UInt32> block_hash, bool stored)
{
    if (!spill_budget || !stored)
        return;
    const UInt64 block_state = block_hash ? *block_hash : mixed_resident_hashes;
    UInt64 state = resident_hash.load(std::memory_order_relaxed);
    while (state != block_state && state != mixed_resident_hashes
           && !resident_hash.compare_exchange_weak(
               state, state == no_resident_rows ? block_state : mixed_resident_hashes, std::memory_order_relaxed))
    {
    }
}

/// Split the bucket held in memory: `rehashBuckets` doubles the bucket count, so about half of its rows
/// move to the new bucket on disk. Caller holds `hash_join_mutex`; `leftover` is not in the table yet.
void GraceHashJoin::repartitionCurrentBucket(Block leftover, JoinBuildContext context)
{
    try
    {
        const size_t bucket_index = current_bucket->idx;
        /// A two-phase join ignores the reserve.
        const size_t prev_keys_num = hash_join->getTotalRowCount();
        // Must use the latest buckets snapshot in case that it has been rehashed by other threads.
        Buckets buckets_snapshot = rehashBuckets();
        /// The replacement table reserves only ~half, so capture the peak before the rehash splits it away.
        stats.peak_in_memory_bytes = std::max(stats.peak_in_memory_bytes, hash_join->getPeakBuildBytes());
        /// Detached first: a throw must not leave `hash_join` pointing at a join whose maps are gone.
        auto released_join = std::move(hash_join);
        const size_t parallel_streams = released_join->supportParallelJoin() ? released_join->getMaxBuildThreads() : 0;
        auto right_blocks = released_join->takeStoredBlocks();

        /// The shares are concatenated up to the rows of the largest block split: a scattered `LowCardinality` column keeps the
        /// whole dictionary of its block, and a concatenated one only the values it holds.
        VectorWithMemoryTracking<Block> kept_shares;
        Blocks group;
        size_t group_rows = 0;
        size_t max_block_rows = 0;
        auto flush_group = [&]
        {
            if (!group.empty())
                kept_shares.emplace_back(concatenateBlocks(group));
            group.clear();
            group_rows = 0;
        };
        auto scatter_share = [&](Block && block)
        {
            if (!block.rows())
                return;
            max_block_rows = std::max(max_block_rows, block.rows());
            Blocks blocks = JoinCommon::scatterBlockByHash(right_key_names, std::move(block), buckets_snapshot.size());
            flushBlocksToBuckets<JoinTableSide::Right>(blocks, buckets_snapshot, bucket_index);
            if (!blocks[bucket_index].rows())
                return;
            group_rows += blocks[bucket_index].rows();
            group.emplace_back(std::move(blocks[bucket_index]));
            if (group_rows >= max_block_rows)
                flush_group();
        };

        scatter_share(std::move(leftover));
        while (!right_blocks.empty())
        {
            HashJoin::StoredBlocksList taken;
            taken.splice(taken.end(), right_blocks, right_blocks.begin());
            scatter_share(released_join->materializeTakenBlock(std::move(taken)));
        }
        /// A last share alone would keep its whole dictionary.
        if (group.size() == 1 && !kept_shares.empty())
        {
            group.insert(group.begin(), std::move(kept_shares.back()));
            kept_shares.pop_back();
        }
        flush_group();

        startInMemoryJoin(bucket_index, prev_keys_num / 2, parallel_streams);
        for (const auto & kept : kept_shares)
        {
            if (!spill_budget)
            {
                hash_join->addBlockToJoin(kept, kept.rows(), context.callerChecksLimits());
                continue;
            }
            /// After its one split a block goes in whatever its size.
            const auto block_hash = residentHashOf(kept);
            bool refused = false;
            addResidentRows(block_hash, addToInMemoryJoin(kept, context, /*checked=*/false, refused));
        }
    }
    catch (...)
    {
        recordFailureFromCurrentException();
        throw;
    }
}

ProcessorMemoryStats GraceHashJoin::getMemoryStats() const
{
    std::lock_guard lock(hash_join_mutex);
    /// Offer nothing once this bucket cannot be split any further, so that the scheduler moves on to a
    /// join that can still free memory instead of asking this one again.
    if (!canForceRepartition())
        return {};

    ProcessorMemoryStats res;
    const size_t bytes = JoinSpillBudget::add(hash_join->getRawByteCount(), hash_join->getNextRoundBytes());
    /// One split moves about half of the in-memory bucket to disk.
    res.spillable_memory_bytes = bytes / 2;
    /// Once a two-phase bucket's table is built and no blocks wait, no table growth remains.
    res.need_reserved_memory_bytes = (!spill_budget || hash_join->hasWaitingBlocks()) ? JoinSpillBudget::mul(bytes, 3) : bytes;
    return res;
}

size_t GraceHashJoin::spill(size_t at_least_bytes)
{
    if (!at_least_bytes)
        return 0;

    std::unique_lock load_lock(load_mutex);
    std::unique_lock<SharedMutex> wave_lock(wave_mutex, std::defer_lock);
    std::unique_lock lock(hash_join_mutex);
    while (true)
    {
        throwIfFailed();
        if (!canForceRepartition())
            return 0;
        if (!wave_running.load(std::memory_order_relaxed) || !hash_join)
            break;

        InMemoryJoinPtr in_mem_join = hash_join;
        lock.unlock();
        if (wave_lock.owns_lock())
            wave_lock.unlock();
        load_lock.unlock();
        in_mem_join->stopBuildWave();
        load_lock.lock();
        wave_lock.lock();
        lock.lock();
        throwIfFailed();
        if (wave_running.load(std::memory_order_relaxed) && hash_join == in_mem_join)
        {
            wave_running.store(false, std::memory_order_release);
            try
            {
                hash_join->closeBuildWave();
                if (hash_join->limitReached())
                    stop_after_current_bucket = true;
            }
            catch (...)
            {
                recordFailureFromCurrentException();
                throw;
            }
            break;
        }
    }

    if (!canForceRepartition())
        return 0;

    /// Let the scheduler check the remaining estimate before requesting another split.
    const size_t before = hash_join->getRawByteCount();
    repartitionCurrentBucket({}, JoinBuildContext::serial());
    const size_t after = hash_join->getRawByteCount();
    return before > after ? before - after : 0;
}

void GraceHashJoin::addHandedOverBlock(HashJoin::PoppedStoredBlock popped, JoinBuildContext context)
{
    Block block = popped.materialize();
    addBlockToJoinImpl(std::move(block), context, &popped);
}

void GraceHashJoin::recordFailureFromCurrentException()
{
    if (failed.load(std::memory_order_relaxed))
        return;
    failure = ExecutionStatus(getCurrentExceptionCode(), getCurrentExceptionMessage(/*with_stacktrace=*/false));
    failed.store(true, std::memory_order_release);
}

void GraceHashJoin::throwIfFailed() const
{
    /// Each thread gets its own exception, because the pipeline appends to the message of the one it catches.
    if (failed.load(std::memory_order_acquire))
        throw Exception(failure.code, "A round of the bucket in memory failed: {}", failure.message);
}

void GraceHashJoin::addBlockToJoinImpl(Block block, JoinBuildContext context, HashJoin::PoppedStoredBlock * popped, bool parallel_load)
{
    throwIfFailed();
    block = prepareRightBlock(block);
    Buckets buckets_snapshot = getCurrentBuckets();
    size_t bucket_index = current_bucket->idx;
    Block current_block;

    {
        Blocks blocks = JoinCommon::scatterBlockByHash(right_key_names, std::move(block), buckets_snapshot.size());
        flushBlocksToBuckets<JoinTableSide::Right>(blocks, buckets_snapshot, bucket_index);
        current_block = std::move(blocks[bucket_index]);
    }

    if (current_block.rows() == 0)
        return;

    bool block_added = false;
    if (parallel_load)
    {
        std::shared_lock load_lock(load_mutex);
        const UInt64 resident = resident_hash.load(std::memory_order_relaxed);
        if (hash_join && hash_join->supportParallelJoin() && buckets_snapshot.size() == getNumBuckets() && !stop_after_current_bucket
            && (resident == no_resident_rows || resident == mixed_resident_hashes)
            && !hasMemoryOverflow(hash_join->getKeyCountEstimate(), hash_join->getRawByteCount()))
        {
            throwIfFailed();
            if (!spill_budget)
            {
                hash_join->addBlockToJoin(current_block, current_block.rows(), context.callerChecksLimits());
                if (!hasMemoryOverflow(hash_join->getTotalRowCount(), hash_join->getTotalByteCount()))
                    return;
                block_added = true;
            }
            else
            {
                bool refused = false;
                const bool checked = getNumBuckets() * 2 <= max_num_buckets;
                hash_join->tryAddBlockToJoin(current_block, context.callerChecksLimits(), refused, checked);
                if (!refused)
                {
                    addResidentRows(residentHashOf(current_block), /*stored=*/true);
                    if (!hasMemoryOverflow(hash_join->getKeyCountEstimate(), hash_join->getRawByteCount()))
                        return;
                    block_added = true;
                }
            }
        }
    }

    // Add block to the in-memory join
    {
        std::unique_lock load_lock(load_mutex, std::defer_lock);
        if (parallel_load)
            load_lock.lock();
        std::lock_guard lock(hash_join_mutex);
        /// A wave of another stream may have failed while this one scattered its block.
        throwIfFailed();
        /// Or reached a `break` limit, and then the bucket stays as it is.
        if (stop_after_current_bucket)
            return;
        if (!hash_join)
            startInMemoryJoin(bucket_index);

        // buckets size has been changed in other threads. Need to scatter current_block again.
        // rehash could only happen under hash_join_mutex's scope.
        auto current_buckets = getCurrentBuckets();
        if (buckets_snapshot.size() != current_buckets.size())
        {
            /// The split that changed the count took this block with the rest of the bucket.
            if (block_added)
                return;
            LOG_TRACE(log, "mismatch buckets size. previous:{}, current:{}", buckets_snapshot.size(), current_buckets.size());
            Blocks blocks = JoinCommon::scatterBlockByHash(right_key_names, std::move(current_block), current_buckets.size());
            flushBlocksToBuckets<JoinTableSide::Right>(blocks, current_buckets, bucket_index);
            current_block = std::move(blocks[bucket_index]);
        }

        if (popped)
            popped->releaseBudget();
        if (!current_block.rows())
            return;

        if (!spill_budget)
        {
            if (!block_added)
                hash_join->addBlockToJoin(current_block, current_block.rows(), context.callerChecksLimits());
            if (hasMemoryOverflow(hash_join->getTotalRowCount(), hash_join->getTotalByteCount()))
                repartitionCurrentBucket({}, context);
            return;
        }

        if (block_added)
        {
            if (hasMemoryOverflow(hash_join->getKeyCountEstimate(), hash_join->getRawByteCount()))
                repartitionCurrentBucket({}, context);
            return;
        }

        /// A refused block splits the bucket. A split cannot separate rows of one hash, and it throws at the bucket limit: in those
        /// cases the block goes in unchecked, and its size after the insert decides.
        const auto block_hash = residentHashOf(current_block);
        const UInt64 resident = resident_hash.load(std::memory_order_relaxed);
        const bool split_cannot_separate = block_hash && (resident == no_resident_rows || resident == *block_hash);
        const bool checked = !split_cannot_separate && getNumBuckets() * 2 <= max_num_buckets;
        bool refused = false;
        bool stored = addToInMemoryJoin(current_block, context, checked, refused);
        if (stop_after_current_bucket)
            return;
        if (refused)
        {
            size_t freed = 0;
            try
            {
                freed = hash_join->tryFreeByEarlyRound(current_block.allocatedBytes());
                if (hash_join->limitReached())
                    stop_after_current_bucket = true;
            }
            catch (...)
            {
                recordFailureFromCurrentException();
                throw;
            }
            if (stop_after_current_bucket)
                return;
            if (freed > 0)
            {
                refused = false;
                stored = addToInMemoryJoin(current_block, context, checked, refused);
                if (stop_after_current_bucket)
                    return;
            }
        }
        if (refused)
        {
            repartitionCurrentBucket(std::move(current_block), context);
            return;
        }
        addResidentRows(block_hash, stored);
        if (hasMemoryOverflow(hash_join->getKeyCountEstimate(), hash_join->getRawByteCount()))
            repartitionCurrentBucket({}, context);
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
    throwIfFailed();
    std::unique_lock lock(hash_join_mutex);
    if (!hash_join)
        return;

    if (!spill_budget)
    {
        bucket_sealed.store(true, std::memory_order_release);
        hash_join->onBuildPhaseFinish();
        lock.unlock();
        if (!table_join->legacyJoinSizeLimitsTriggerSpilling() && !checkSizeLimits())
            stop_after_current_bucket = true;
        return;
    }

    wave_pending.store(true, std::memory_order_release);
}

size_t GraceHashJoin::beginNextBuildWave()
{
    throwIfFailed();
    std::unique_lock lock(hash_join_mutex);
    throwIfFailed();
    if (!wave_pending.load(std::memory_order_relaxed))
        return 0;

    bool wave_just_fit = false;
    if (wave_running.exchange(false, std::memory_order_acq_rel) && hash_join)
    {
        bool fit = false;
        try
        {
            fit = hash_join->closeBuildWave();
            if (hash_join->limitReached())
                stop_after_current_bucket = true;
        }
        catch (...)
        {
            recordFailureFromCurrentException();
            throw;
        }
        if (!fit && canForceRepartition())
            repartitionCurrentBucket({}, JoinBuildContext::serial());
        else
            wave_just_fit = !hash_join || !hash_join->hasWaitingBlocks();
    }

    auto open_next_wave_under_lock = [&]() -> std::optional<size_t>
    {
        while (hash_join)
        {
            bool fit = false;
            size_t workers = 0;
            try
            {
                workers = hash_join->openBuildWave(canForceRepartition(), fit);
                if (hash_join->limitReached())
                    stop_after_current_bucket = true;
            }
            catch (...)
            {
                recordFailureFromCurrentException();
                throw;
            }
            if (!fit)
            {
                repartitionCurrentBucket({}, JoinBuildContext::serial());
                continue;
            }
            if (workers > 0)
            {
                wave_running.store(true, std::memory_order_release);
                return workers;
            }
            break;
        }
        return std::nullopt;
    };

    if (!wave_just_fit)
    {
        if (auto workers = open_next_wave_under_lock())
            return *workers;
    }

    while (true)
    {
        /// Must run outside `hash_join_mutex` so a scheduler-triggered `spill` can repartition the bucket before seal.
        lock.unlock();
        syncJoinBuildWaveBeforeSeal(&spillable);
        lock.lock();
        throwIfFailed();
        if (!wave_pending.load(std::memory_order_relaxed))
            return 0;
        if (!hash_join || !hash_join->hasWaitingBlocks())
            break;
        if (auto workers = open_next_wave_under_lock())
            return *workers;
        break;
    }

    bucket_sealed.store(true, std::memory_order_release);
    wave_pending.store(false, std::memory_order_release);
    if (hash_join)
    {
        hash_join->onBuildPhaseFinish();
        if (getNumBuckets() <= 1 && hash_join->hasPostBuildPhase())
            hash_join->runPostBuildPhase();
    }
    lock.unlock();

    if (!table_join->legacyJoinSizeLimitsTriggerSpilling() && !checkSizeLimits())
        stop_after_current_bucket = true;
    return 0;
}

void GraceHashJoin::runBuildWave(size_t stream)
{
    std::shared_lock wave_lock(wave_mutex);
    if (!wave_running.load(std::memory_order_acquire))
        return;

    try
    {
        hash_join->runBuildWave(stream);
    }
    catch (...)
    {
        std::lock_guard lock(hash_join_mutex);
        recordFailureFromCurrentException();
        throw;
    }
}

void GraceHashJoin::cancelBuildWaves()
{
    std::unique_lock load_lock(load_mutex);
    std::unique_lock<SharedMutex> wave_lock(wave_mutex, std::defer_lock);
    std::unique_lock lock(hash_join_mutex);
    while (wave_running.load(std::memory_order_relaxed) && hash_join)
    {
        InMemoryJoinPtr in_mem_join = hash_join;
        lock.unlock();
        if (wave_lock.owns_lock())
            wave_lock.unlock();
        load_lock.unlock();
        in_mem_join->stopBuildWave();
        load_lock.lock();
        wave_lock.lock();
        lock.lock();
        if (wave_running.load(std::memory_order_relaxed) && hash_join == in_mem_join)
        {
            wave_running.store(false, std::memory_order_release);
            try
            {
                hash_join->closeBuildWave();
            }
            catch (...) /// Ok: saved for `throwIfFailed`
            {
                recordFailureFromCurrentException();
            }
            break;
        }
    }
    wave_pending.store(false, std::memory_order_release);
    bucket_sealed.store(true, std::memory_order_release);
}

void GraceHashJoin::finishWavesInline()
{
    while (const size_t workers = beginNextBuildWave())
    {
        if (workers == 1)
        {
            runBuildWave(0);
            continue;
        }
        if (!load_pool)
            load_pool = std::make_unique<ThreadPool>(
                CurrentMetrics::GraceHashJoinLoadThreads,
                CurrentMetrics::GraceHashJoinLoadThreadsActive,
                CurrentMetrics::GraceHashJoinLoadThreadsScheduled,
                max_threads - 1);
        ThreadPoolCallbackRunnerLocal<void> runner(*load_pool, ThreadName::GRACE_HASH_JOIN_LOAD);
        for (size_t stream = 1; stream < workers; ++stream)
            runner.enqueueAndKeepTrack([this, stream] { runBuildWave(stream); });
        runBuildWave(0);
        runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
    }
}
}
