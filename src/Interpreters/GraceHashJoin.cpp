#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnsNumber.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Formats/NativeWriter.h>
#include <Formats/formatBlock.h>
#include <Functions/FunctionHelpers.h>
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
#include <Core/Settings.h>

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
    Chunk concatenateChunks(Chunks chunks)
    {
        if (chunks.size() == 1)
            return std::move(chunks.front());
        return Squashing::squashWithoutChunkInfo(std::move(chunks));
    }

    /// The spill files have named columns, the join does not need the names.
    Chunk readChunk(NativeReader & reader)
    {
        const Block block = reader.read();
        return Chunk(block.getColumns(), block.rows());
    }

    /// Returns an empty chunk at the end of the file.
    class AccumulatedChunkReader
    {
    public:
        AccumulatedChunkReader(TemporaryBlockStreamReaderHolder reader_,
                               std::mutex & mutex_,
                               size_t min_chunk_rows_,
                               size_t min_chunk_bytes_,
                               bool inject_read_failure_ = false)
            : reader(std::move(reader_))
            , mutex(mutex_)
            , min_chunk_rows(min_chunk_rows_)
            , min_chunk_bytes(min_chunk_bytes_)
            , inject_read_failure(inject_read_failure_)
        {
            if (!reader)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Reader is nullptr");
        }

        /// Each input chunk is split between all buckets, so a read merges the small parts back up to the join's input block size.
        Chunk read()
        {
            std::unique_lock lock(mutex);

            if (eof)
                return {};

            Chunks chunks;
            size_t rows_read = 0;
            size_t bytes_read = 0;
            // One AccumulatedChunkReader is shared between concurrent DelayedJoinedBlocksWorkerTransform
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

                    Chunk chunk = pending.empty() ? readChunk(*reader) : std::exchange(pending, {});
                    if (chunk.empty())
                    {
                        eof = true;
                        break;
                    }
                    /// `HashJoin` takes at most `RowRef::row_no`'s maximum rows per chunk.
                    if (!chunks.empty() && rows_read + chunk.getNumRows() > std::numeric_limits<decltype(RowRef::row_no)>::max())
                    {
                        pending = std::move(chunk);
                        break;
                    }
                    rows_read += chunk.getNumRows();
                    bytes_read += chunk.bytes();
                    chunks.push_back(std::move(chunk));

                    if ((!min_chunk_rows && !min_chunk_bytes) || (min_chunk_rows && rows_read >= min_chunk_rows)
                        || (min_chunk_bytes && bytes_read >= min_chunk_bytes))
                        break;
                }
            }
            catch (...)
            {
                eof = true;
                throw;
            }

            lock.unlock();
            return concatenateChunks(std::move(chunks));
        }

    private:
        TemporaryBlockStreamReaderHolder reader;
        std::mutex & mutex;

        const size_t min_chunk_rows;
        const size_t min_chunk_bytes;
        const bool inject_read_failure;
        bool eof = false;
        Chunk pending;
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

    void addLeftChunk(const Chunk & chunk)
    {
        std::unique_lock<std::mutex> lock(left_file_mutex);
        addChunkImpl<JoinTableSide::Left>(chunk, lock);
    }

    void addRightChunk(const Chunk & chunk)
    {
        std::unique_lock<std::mutex> lock(right_file_mutex);
        addChunkImpl<JoinTableSide::Right>(chunk, lock);
    }

    bool tryAddLeftChunk(const Chunk & chunk)
    {
        std::unique_lock<std::mutex> lock(left_file_mutex, std::try_to_lock);
        return addChunkImpl<JoinTableSide::Left>(chunk, lock);
    }

    bool tryAddRightChunk(const Chunk & chunk)
    {
        std::unique_lock<std::mutex> lock(right_file_mutex, std::try_to_lock);
        return addChunkImpl<JoinTableSide::Right>(chunk, lock);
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
            /// Finish the file before several threads read its parts: if its last flush fails, only one thread must report it.
            if (!parts.empty())
                right_file.getHolder()->finishWriting();
        }
        return parts;
    }

    AccumulatedChunkReader getRightTableReader(size_t min_chunk_rows, size_t min_chunk_bytes)
    {
        ensureState(State::JOINING_BLOCKS);
        return AccumulatedChunkReader(right_file.getReadStream(), right_file_mutex, min_chunk_rows, min_chunk_bytes);
    }

    TemporaryBlockStreamReaderHolder getRightTableReader(const RightPart & part)
    {
        ensureState(State::JOINING_BLOCKS);
        return right_file.getReadStream(part.position, part.end);
    }

    /// `num_workers` threads share the reader. A read merges at most the share of one of them, or one would probe a small bucket alone.
    AccumulatedChunkReader getLeftTableReader(size_t min_chunk_rows, size_t min_chunk_bytes, size_t num_workers)
    {
        ensureState(State::JOINING_BLOCKS);
        if (min_chunk_rows || min_chunk_bytes)
        {
            const size_t share = std::max<size_t>(1, left_file.finishWriting().uncompressed_size / num_workers);
            min_chunk_bytes = min_chunk_bytes ? std::min(min_chunk_bytes, share) : share;
        }
        return AccumulatedChunkReader(
            left_file.getReadStream(), left_file_mutex, min_chunk_rows, min_chunk_bytes, /*inject_read_failure_=*/true);
    }

    /// Spilled bytes for this bucket. Only called after the join
    /// has finished, when no thread is writing to the files.
    TemporaryDataBuffer::Stat leftSpillStat() const { return left_file.getHolder()->getStat(); }
    TemporaryDataBuffer::Stat rightSpillStat() const { return right_file.getHolder()->getStat(); }

    const size_t idx;

private:
    template <JoinTableSide side>
    bool addChunkImpl(const Chunk & chunk, std::unique_lock<std::mutex> & lock)
    {
        ensureState(State::WRITING_BLOCKS);

        if (!lock.owns_lock())
            return false;

        if (chunk.hasRows())
            is_empty = false;

        auto & file = side == JoinTableSide::Left ? left_file : right_file;
        auto & write_failure = side == JoinTableSide::Left ? left_write_failure : right_write_failure;
        if (write_failure)
            std::rethrow_exception(write_failure);

        try
        {
            file->write(file.getHeader().cloneWithColumns(chunk.getColumns()));
            if constexpr (side == JoinTableSide::Right)
                addToRightPart(chunk);
        }
        catch (...)
        {
            write_failure = std::current_exception();
            throw;
        }
        return true;
    }

    /// Caller holds `right_file_mutex` and has written `chunk` to the right file.
    void addToRightPart(const Chunk & chunk)
    {
        ++right_parts.back().num_blocks;
        right_part_bytes += chunk.bytes();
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

    /// A failed write cancels the file, so the threads that write to it later throw the original error.
    /// Each is guarded by the mutex of its file.
    std::exception_ptr left_write_failure;
    std::exception_ptr right_write_failure;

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
void flushChunksToBuckets(Chunks & chunks, const GraceHashJoin::Buckets & buckets, size_t except_index = 0)
{
    chassert(chunks.size() == buckets.size());

    /// The buckets whose file was being written by another thread when we tried them.
    std::vector<size_t> busy_buckets;

    /// First, write to the buckets that are free at the moment.
    /// The order is random, so that the threads do not go to the same buckets at the same time.
    for (size_t i : generateRandomPermutation(1, buckets.size())) // skipping 0 chunk, since we join it in memory w/o spilling on disk
    {
        /// Skip empty and current bucket
        if (!chunks[i].hasRows() || i == except_index)
            continue;

        bool flushed = false;
        if constexpr (table_side == JoinTableSide::Left)
            flushed = buckets[i]->tryAddLeftChunk(chunks[i]);
        if constexpr (table_side == JoinTableSide::Right)
            flushed = buckets[i]->tryAddRightChunk(chunks[i]);

        if (flushed)
            chunks[i].clear();
        else
            busy_buckets.push_back(i);
    }

    /// Then wait for the others. It is important to wait on the mutex and not to try again in a loop:
    /// the owner of a mutex compresses and writes a block while holding it, so with many threads and
    /// few buckets the threads would spend most of the CPU time on the attempts to lock.
    for (size_t i : busy_buckets)
    {
        if constexpr (table_side == JoinTableSide::Left)
            buckets[i]->addLeftChunk(chunks[i]);
        if constexpr (table_side == JoinTableSide::Right)
            buckets[i]->addRightChunk(chunks[i]);

        chunks[i].clear();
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
    JoinSpillBudgetPtr spill_budget_,
    size_t max_threads_)
    : log{getLogger("GraceHashJoin")}
    , parameters{std::move(parameters_)}
    , left_sample_block{std::move(left_sample_block_)}
    , right_sample_block{std::move(right_sample_block_)}
    , any_take_last_row{any_take_last_row_}
    , initial_num_buckets(roundUpToPowerOfTwoOrZero(std::clamp<size_t>(initial_num_buckets_, 1, max_num_buckets_)))
    , max_num_buckets(max_num_buckets_)
    , max_threads(std::max<size_t>(1, max_threads_))
    , spill_budget(std::move(spill_budget_))
    , tmp_data(tmp_data_->childScope({
            .current_metric = CurrentMetrics::TemporaryFilesForJoin,
            .bytes_compressed = ProfileEvents::ExternalJoinCompressedBytes,
            .bytes_uncompressed = ProfileEvents::ExternalJoinUncompressedBytes,
            .num_files = ProfileEvents::ExternalJoinWritePart,
            .spilled_to_disk_operator = "join",
        }, parameters->settings.temporary_files_buffer_size, parameters->settings.temporary_files_codec))
    , hash_join(makeInMemoryJoin("grace0"))
    , empty_join_bytes(hash_join->getEmptyJoinBytes())
    , hash_join_sample_block(std::make_shared<const Block>(hash_join->savedBlockSample()))
{
    if (!GraceHashJoin::isSupported(*parameters->spec))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "GraceHashJoin is not supported for this join type");

    const auto & join_spec = parameters->spec;
    if (left_sample_block->columns() != join_spec->left_header->columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The left header [{}] of GraceHashJoin does not have the columns of the join specification [{}]",
            left_sample_block->dumpNames(), join_spec->left_header->dumpNames());

    for (const auto & key : join_spec->clauses.front().keys)
    {
        left_key_positions.push_back(key.left);
        right_key_positions.push_back(key.right);
    }

    /// In legacy mode the size limits still drive spilling, so there is nothing to require here.
    if (spill_budget->isUnlimited() && !parameters->settings.legacy_join_size_limits_trigger_spilling)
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

    addBuckets(initial_num_buckets);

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

    /// Another thread already latched the stop, so the bucket must stay exactly as it was then:
    /// a repartition here would move half of it into buckets `getDelayedChunks` is about to drop.
    if (stop_after_current_bucket)
        return false;

    const Block & right_header = *parameters->spec->right_header;
    if (chunk.getNumColumns() != right_header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A right chunk of a grace hash join has {} columns for the header [{}]", chunk.getNumColumns(), right_header.dumpNames());

    materializeChunk(chunk);
    if (join_bloom_filter)
        join_bloom_filter->insert(chunk.getColumns());
    /// In legacy mode the limits spill instead.
    const bool check_limits = parameters->getSizeLimits().hasLimits() && !parameters->settings.legacy_join_size_limits_trigger_spilling;
    addChunkImpl(std::move(chunk), check_limits ? context : context.callerChecksLimits());
    return !stop_after_current_bucket;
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

bool GraceHashJoin::hasMemoryOverflow() const
{
    const bool legacy = parameters->settings.legacy_join_size_limits_trigger_spilling;
    const bool exhausted = spill_budget->exhausted();
    if (!legacy && !exhausted)
        return false;

    const size_t rows = hash_join->getKeyCountEstimate();
    const size_t bytes = hash_join->getByteCountEstimate();
    if ((!exhausted && parameters->getSizeLimits().softCheck(rows, bytes)) || planSplit().check == HashJoin::SpillCheck::CountOnly)
        return false;

    LOG_TRACE(log, "Memory overflow at {} in {} rows (spill threshold {}, max_bytes_in_join {}, max_rows_in_join {})",
        ReadableSize(bytes), rows, ReadableSize(spill_budget->getLimit()),
        ReadableSize(parameters->getSizeLimits().max_bytes), parameters->getSizeLimits().max_rows);
    return true;
}

GraceHashJoin::Buckets GraceHashJoin::rehashBuckets()
{
    std::unique_lock lock(rehash_mutex);

    if (!isPowerOf2(buckets.size())) [[unlikely]]
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of buckets should be power of 2 but it's {}", buckets.size());

    const size_t to_size = buckets.size() * 2;
    size_t current_size = buckets.size();

    /// `planSplit` allows no split past the limit.
    chassert(to_size <= max_num_buckets);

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
            TemporaryBlockStreamHolder right_file(hash_join_sample_block, tmp_data);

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
    const Block & left_header = *parameters->spec->left_header;
    if (chunk.getNumColumns() != left_header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A left chunk of a grace hash join has {} columns for the header [{}]", chunk.getNumColumns(), left_header.dumpNames());

    if (!chunk.hasRows())
        return hash_join->joinChunk(std::move(chunk));

    materializeChunk(chunk);

    /// number of buckets doesn't change after right table is split to buckets, i.e. read-only access to buckets
    /// so, no need to copy buckets here
    const size_t num_buckets = getNumBuckets();
    if (num_buckets == 1)
        return hash_join->joinChunk(std::move(chunk));
    Chunks chunks = JoinCommon::scatterChunkByHash(left_key_positions, std::move(chunk), num_buckets);

    chunk = std::move(chunks[current_bucket->idx]);
    flushChunksToBuckets<JoinTableSide::Left>(chunks, buckets);
    chunks.clear();

    return hash_join->joinChunk(std::move(chunk));
}

/// Each bucket is joined by a `HashJoin` of one structure.
VectorWithMemoryTracking<JoinColumnSource> GraceHashJoin::getResultSources() const
{
    std::lock_guard lock(hash_join_mutex);
    return hash_join->getResultSources();
}

size_t GraceHashJoin::getTotalRowCount() const
{
    std::lock_guard lock(hash_join_mutex);
    /// A failed split leaves no in-memory join, and the spill scheduler may still read these counts from another thread.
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
        size_t min_chunk_rows,
        size_t min_chunk_bytes,
        size_t num_workers)
        : current_bucket(current_bucket_)
        , buckets(std::move(buckets_))
        , hash_join(std::move(hash_join_))
        , left_reader(buckets[current_bucket]->getLeftTableReader(min_chunk_rows, min_chunk_bytes, num_workers))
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

            if (auto result = not_processed->next())
            {
                std::lock_guard lock(extra_block_mutex);
                not_processed_results.emplace_back(std::move(not_processed));
                return result;
            }
        }

        Chunk chunk;
        size_t num_buckets = buckets.size();
        size_t current_idx = buckets[current_bucket]->idx;

        do
        {
            // One DelayedBlocks is shared among multiple DelayedJoinedBlocksWorkerTransform.
            // There is a lock inside left_reader.read() .
            chunk = left_reader.read();
            if (chunk.empty())
            {
                shared.unlock();
                bool there_are_still_might_be_rows_to_process = false;
                {
                    /// The following race condition could happen without this mutex:
                    /// * we're called from `IChunksStream::next()`
                    /// * another thread just read the last block from `left_reader` and now is in the process of or about to call `joinChunk()`
                    /// * it might be that `joinChunk()` will leave some rows in the `not_processed`
                    /// * but if the current thread will return nothing now `finished` will be set to true in `IChunksStream::next()` and
                    ///   these not processed rows will be lost
                    /// So we shouldn't finish execution while there is at least one in-flight `joinChunk()` call. Let's wait until we're alone
                    /// and double check if there are any not processed rows left.
                    std::unique_lock exclusive(eof_mutex);

                    std::lock_guard lock(extra_block_mutex);
                    if (!not_processed_results.empty())
                        there_are_still_might_be_rows_to_process = true;
                }
                return there_are_still_might_be_rows_to_process ? nextImpl() : std::optional<Chunk>();
            }

            // chunk comes from left_reader, need to join with right table to get the result.
            Chunks chunks = JoinCommon::scatterChunkByHash(left_key_positions, std::move(chunk), num_buckets);
            chunk = std::move(chunks[current_idx]);

            /*
             * We need to filter out blocks that were written to the current bucket `B_{n}`
             * but then virtually moved to another bucket `B_{n+i}` on rehash.
             * Bucket `B_{n+i}` is waiting for the buckets with smaller index to be processed,
             * and rows can be moved only forward (because we increase hash modulo twice on each rehash),
             * so it is safe to add blocks.
             */
            for (size_t bucket_idx = 0; bucket_idx < num_buckets; ++bucket_idx)
            {
                if (!chunks[bucket_idx].hasRows())
                    continue;

                if (bucket_idx == current_idx) // Rows that are still in our bucket
                    continue;

                buckets[bucket_idx]->addLeftChunk(chunks[bucket_idx]);
            }
        } while (!chunk.hasRows());

        const size_t num_rows = chunk.getNumRows();
        auto res = hash_join->joinChunk(std::move(chunk));
        auto next = res->next();

        /// Returning nothing here would end the stream of the whole bucket.
        if (!next)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The join of a chunk with {} rows has no result", num_rows);

        std::lock_guard lock(extra_block_mutex);
        not_processed_results.emplace_back(std::move(res));
        return next;
    }

    const size_t current_bucket;
    Buckets buckets;
    InMemoryJoinPtr hash_join;

    AccumulatedChunkReader left_reader;

    VectorWithMemoryTracking<size_t> left_key_positions;

    std::mutex extra_block_mutex;
    std::list<JoinResultPtr> not_processed_results TSA_GUARDED_BY(extra_block_mutex);

    SharedMutex eof_mutex;
};

/// The load of a bucket's right side from disk into the hash table of the bucket, for several streams of the
/// pipeline to do together. A stream takes the next part of the right file that no stream has taken, and every
/// step reads one block of the part and adds it to the join of the bucket, which may store it and insert its keys only
/// in a later round. The hash table is two-level, with a build stream for each of the streams that load.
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

        Chunk chunk = readChunk(**stream.reader);
        if (chunk.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of grace hash join bucket {} ended {} blocks before its {} blocks were read",
                stream.part, bucket->idx, stream.blocks_left, parts[stream.part].num_blocks);

        /// A step that fails while the other streams are in the middle of the same load.
        fiu_do_on(FailPoints::grace_hash_join_fail_in_bucket_load,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the load of grace hash join bucket {}", bucket->idx);
        });

        num_rows.fetch_add(chunk.getNumRows(), std::memory_order_relaxed);
        join.addChunkImpl(
            std::move(chunk),
            JoinBuildContext::forStream(*stream.build_stream, num_build_streams).callerChecksLimits(),
            /*parallel_load=*/true);

        --stream.blocks_left;
        if (stream.blocks_left == 0)
        {
            stream.reader.reset();
            num_loaded_parts.fetch_add(1, std::memory_order_relaxed);
        }
        return true;
    }

    [[nodiscard]] size_t getNumRows() const { return num_rows.load(std::memory_order_relaxed); }

    void checkComplete() const
    {
        /// A part is taken by one stream, which reads it to the end, and the caller has let every stream do all
        /// its steps: no part can be left.
        const size_t loaded = num_loaded_parts.load(std::memory_order_relaxed);
        if (loaded != parts.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Only {} of {} parts of grace hash join bucket {} are loaded",
                loaded,
                parts.size(),
                bucket->idx);
    }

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

/// A build step of the last round of a bucket that several streams loaded: each stream inserts the blocks of the round that it
/// claims from their shared index, until none is left. `HashJoin` takes no more streams than the round has workers.
class GraceHashJoin::BucketBuildStep final : public IDelayedBlocksBuild
{
public:
    explicit BucketBuildStep(GraceHashJoin & join_)
        : join(join_)
    {
    }

    bool step(size_t stream_index) override
    {
        join.hash_join->runBuildStep(stream_index);
        return false;
    }

private:
    GraceHashJoin & join;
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
        std::lock_guard lock(hash_join_mutex);
        startInMemoryJoin(bucket_idx, parallel ? load_streams : 0);
        /// An empty two-level table that took more than a quarter of the threshold would leave too little of it for the rows.
        if (parallel && hash_join->getTotalByteCount() * 4 > spill_budget->getLimit())
        {
            parallel = false;
            startInMemoryJoin(bucket_idx);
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

    /// Without a bucket, or with a bucket that one stream loads, there is nothing to share:
    /// `getDelayedChunks` ends the join or loads the bucket.
    if (!bucket_started)
        return startNextBucket(num_streams) ? bucket_load : nullptr;
    if (!bucket_load)
        return nullptr;

    bucket_load->checkComplete();
    if (beginNextBucketBuildStep())
        return std::make_shared<BucketBuildStep>(*this);
    return nullptr;
}

ChunksStreamPtr GraceHashJoin::getDelayedChunks()
{
    std::lock_guard current_bucket_lock(current_bucket_mutex);

    if (!bucket_started && !startNextBucket(1))
        return nullptr;
    bucket_started = false;

    const size_t bucket_idx = current_bucket->idx;
    const size_t min_chunk_rows = parameters->settings.min_joined_block_size_rows;
    const size_t min_chunk_bytes = parameters->settings.min_joined_block_size_bytes;
    size_t num_rows = 0; /// count rows that were written and rehashed
    if (auto load = std::exchange(bucket_load, nullptr))
    {
        num_rows = load->getNumRows();
    }
    else
    {
        /// An ALL join stores every right chunk it is given. The ANY, SEMI and ANTI maps of a LEFT or INNER join
        /// drop a chunk that adds no new key, and a merged read would keep the rows of the parts they drop.
        /// Merging `LowCardinality` columns rebuilds the dictionary, which can cost more than the small chunks do.
        const bool merge_right_reads = parameters->spec->strictness == JoinStrictness::All
            && !hasLowCardinalityTypes(right_sample_block->getColumnsWithTypeAndName());
        auto right_reader = current_bucket->getRightTableReader(
            merge_right_reads ? min_chunk_rows : 0, merge_right_reads ? min_chunk_bytes : 0);
        for (Chunk chunk = right_reader.read(); !chunk.empty(); chunk = right_reader.read())
        {
            num_rows += chunk.getNumRows();
            /// The limits are checked when the bucket is sealed.
            addChunkImpl(std::move(chunk), JoinBuildContext::serial().callerChecksLimits());
        }
    }
    onBuildPhaseFinish();

    LOG_TRACE(log, "Loaded bucket {} with {}(/{}) rows, {}",
        bucket_idx, hash_join->getTotalRowCount(), num_rows, ReadableSize(hash_join->getTotalByteCount()));

    return std::make_unique<DelayedBlocks>(
        bucket_idx, buckets, hash_join, left_key_positions, min_chunk_rows, min_chunk_bytes, max_threads);
}

GraceHashJoin::InMemoryJoinPtr GraceHashJoin::makeInMemoryJoin(const String & bucket_id, size_t parallel_streams)
{
    /// One bucket unless several streams load the bucket together: an empty two-level table counts against
    /// `max_bytes_before_external_join`. A one-bucket join still gets `max_threads` build streams, one per caller.
    return std::make_unique<HashJoin>(
        parameters, right_sample_block, any_take_last_row, bucket_id,
        parallel_streams > 0 ? HashJoinBuildLayout::twoLevel(parallel_streams) : HashJoinBuildLayout::oneBucket(max_threads),
        HashJoinStatsCollectingParams{},
        HashJoinBuildPolicy{.owner = HashJoinBuildPolicy::Owner::Grace, .budget = spill_budget});
}

void GraceHashJoin::startInMemoryJoin(size_t bucket_index, size_t parallel_streams)
{
    /// The empty tables of the new join count against the spill budget, so release the old join first.
    hash_join.reset();
    hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_index), parallel_streams);
    empty_join_bytes = hash_join->getEmptyJoinBytes();
    bucket_destination.store(no_destination, std::memory_order_relaxed);
    split_scratch.store(0, std::memory_order_relaxed);
    bucket_build_step_open = false;
    bucket_sealed = false;
}

void GraceHashJoin::noteBucketChunk(const Chunk & chunk, const std::optional<size_t> * destination)
{
    if (!chunk.hasRows())
        return;

    /// A split copies columns one chunk at a time. Allow for the destination buffers
    /// doubling while a previous allocation is still live.
    const size_t bytes = chunk.allocatedBytes() + chunk.bytes() * 2;
    size_t largest = split_scratch.load(std::memory_order_relaxed);
    while (largest < bytes && !split_scratch.compare_exchange_weak(largest, bytes, std::memory_order_relaxed))
    {
    }

    UInt64 state = bucket_destination.load(std::memory_order_relaxed);
    if (state == mixed_destinations)
        return;
    const UInt64 chunk_state
        = (destination ? *destination : JoinCommon::singleScatterBucket(right_key_positions, chunk, max_num_buckets)).value_or(mixed_destinations);
    while (state != chunk_state && state != mixed_destinations
           && !bucket_destination.compare_exchange_weak(
               state, state == no_destination ? chunk_state : mixed_destinations, std::memory_order_relaxed))
    {
    }
}

GraceHashJoin::SplitPlan GraceHashJoin::planSplit(bool before_round) const
{
    if (bucket_destination.load(std::memory_order_relaxed) != mixed_destinations)
        return {};
    const size_t count = getNumBuckets();
    if (count > max_num_buckets / 2)
        return {};

    /// Half the rows move to disk on average. Each new bucket needs a file for each side.
    const size_t bytes = hash_join->getByteCountEstimate();
    const size_t moved = bytes > empty_join_bytes ? (bytes - empty_join_bytes) / 2 : 0;
    const size_t file_buffers = getTemporaryFileWriteBuffersSize(tmp_data->getSettings().buffer_size);
    const size_t added = count * 2 * file_buffers;
    /// Keep the bucket when the split itself would need more space than the build
    /// and the query cannot afford the extra buffers.
    const size_t scatter = split_scratch.load(std::memory_order_relaxed);
    if (!before_round && scatter > bytes && scatter + added > HashJoin::getQueryRoom())
        return {};
    if (moved > added)
        return {HashJoin::SpillCheck::RefuseIfNoRoom, moved - added};

    /// A split starts the join of the bucket again with the same empty tables, such as the whole table of `UInt16` keys.
    const size_t max_bytes = parameters->getSizeLimits().max_bytes;
    const bool fits = empty_join_bytes < spill_budget->getLimit()
        && (!parameters->settings.legacy_join_size_limits_trigger_spilling || !max_bytes || empty_join_bytes < max_bytes);
    return {fits ? HashJoin::SpillCheck::BudgetOnly : HashJoin::SpillCheck::CountOnly, 0};
}

size_t GraceHashJoin::spillableBytes() const
{
    if (!hash_join || bucket_sealed || bucket_build_step_open || stop_after_current_bucket)
        return 0;
    return planSplit().freed;
}

bool GraceHashJoin::addToInMemoryJoin(const Chunk & chunk, JoinBuildContext context, HashJoin::CheckChunk check_chunk)
{
    const bool refused = hash_join->tryAddChunk(chunk, context, check_chunk) == HashJoin::AddChunkResult::Refused;
    if (hash_join->limitReached())
        stop_after_current_bucket = true;
    return refused;
}

/// Rebuilds the shared dictionaries that the rows of `chunk` hardly use. A scattered `LowCardinality` column keeps the whole
/// dictionary of its chunk, so without this a split would free little memory, and the join would split again and again.
static void compactSharedDictionaries(Chunk & chunk)
{
    const auto compact = [](IColumn & column)
    {
        auto * low_cardinality = typeid_cast<ColumnLowCardinality *>(&column);
        if (!low_cardinality || !low_cardinality->isSharedDictionary())
            return;
        /// Worth it when less than half of the values are used: a compacted dictionary also has a lookup index.
        const size_t values = std::as_const(*low_cardinality).getDictionary().size();
        if (values <= 2 * column.size())
        {
            const auto rows_of_value = low_cardinality->countKeys();
            const size_t unused = std::ranges::count(assert_cast<const ColumnUInt64 &>(*rows_of_value).getData(), 0);
            if (unused <= values / 2)
                return;
        }
        low_cardinality->compactDictionaryInplace();
    };
    const size_t num_rows = chunk.getNumRows();
    auto columns = chunk.mutateColumns();
    for (auto & column : columns)
    {
        compact(*column);
        column->forEachMutableSubcolumnRecursively(compact);
    }
    chunk.setColumns(std::move(columns), num_rows);
}

void GraceHashJoin::repartitionCurrentBucket(Chunk leftover, JoinBuildContext context)
{
    try
    {
        const size_t bucket_index = current_bucket->idx;
        // Must use the latest buckets snapshot in case that it has been rehashed by other threads.
        Buckets buckets_snapshot = rehashBuckets();
        /// The split replaces this join, so keep its peak.
        stats.peak_in_memory_bytes = std::max(stats.peak_in_memory_bytes, hash_join->getPeakBuildBytes());
        /// Detached first: a throw must not leave `hash_join` pointing at a join whose maps are gone.
        auto released_join = std::move(hash_join);
        const size_t parallel_streams = released_join->supportParallelJoin() ? released_join->getMaxBuildThreads() : 0;

        /// The stored rows go back as the bucket took them: unchecked by the limits if every block came unchecked.
        const JoinBuildContext stored_context = released_join->checksJoinSizeLimits()
            ? JoinBuildContext::forStream(context.getStream(), context.getNumStreams())
            : context.callerChecksLimits();
        released_join->releaseJoinMaps();

        /// The shares are concatenated until they reach the rows of the largest chunk split, so that `LowCardinality` values that
        /// repeat in several chunks stay in memory once per concatenated share.
        Chunks kept_shares;
        Chunks group;
        size_t group_rows = 0;
        size_t max_chunk_rows = 0;
        auto flush_group = [&]
        {
            if (group.empty())
                return;
            Chunk & kept = kept_shares.emplace_back(concatenateChunks(std::exchange(group, {})));
            compactSharedDictionaries(kept);
            group_rows = 0;
        };
        auto scatter_share = [&](Chunk && chunk)
        {
            if (!chunk.hasRows())
                return false;
            max_chunk_rows = std::max<size_t>(max_chunk_rows, chunk.getNumRows());
            Chunks chunks = JoinCommon::scatterChunkByHash(right_key_positions, std::move(chunk), buckets_snapshot.size());
            flushChunksToBuckets<JoinTableSide::Right>(chunks, buckets_snapshot, bucket_index);
            if (!chunks[bucket_index].hasRows())
                return false;
            group_rows += chunks[bucket_index].getNumRows();
            group.emplace_back(std::move(chunks[bucket_index]));
            if (group_rows >= max_chunk_rows)
                flush_group();
            return true;
        };

        /// The rows keep their order: `ANY` takes the first or the last row of a key, and a `break` limit must cut the newest rows.
        /// A block stays charged to the spill budget until it is scattered.
        while (auto taken_block = released_join->takeStoredBlock())
            scatter_share(std::move(taken_block.chunk));
        const bool kept_leftover = scatter_share(std::move(leftover));
        /// Freed before `startInMemoryJoin` makes the tables of the new join.
        released_join.reset();
        flush_group();

        startInMemoryJoin(bucket_index, parallel_streams);
        for (auto & share : kept_shares)
        {
            /// After its one split a chunk goes in whatever its size.
            const bool has_leftover = kept_leftover && &share == &kept_shares.back();
            const Chunk kept = std::move(share);
            noteBucketChunk(kept);
            addToInMemoryJoin(kept, has_leftover && context.joinChecksLimits() ? context : stored_context, HashJoin::countOnly);
        }
    }
    catch (...)
    {
        /// Does not allocate, so a failure at the memory limit is saved as well.
        failure = std::current_exception();
        throw;
    }
}

ProcessorMemoryStats GraceHashJoin::getMemoryStats() const
{
    std::lock_guard lock(hash_join_mutex);
    const size_t freed = spillableBytes();
    if (!freed)
        return {};

    ProcessorMemoryStats res;
    res.spillable_memory_bytes = freed;
    /// Reserve for hash-table growth using the full bucket size.
    res.need_reserved_memory_bytes = hash_join->getByteCountEstimate() * 3;
    return res;
}

size_t GraceHashJoin::spill(size_t at_least_bytes)
{
    if (!at_least_bytes)
        return 0;

    std::lock_guard load_lock(load_mutex);
    std::lock_guard lock(hash_join_mutex);
    throwIfFailed();
    if (!spillableBytes())
        return 0;

    /// Let the scheduler check the remaining estimate before requesting another split.
    const size_t before = hash_join->getTotalByteCount();
    /// The bucket's inner `HashJoin` is exclusively held by `hash_join_mutex`.
    repartitionCurrentBucket({}, JoinBuildContext::serial());
    const size_t after = hash_join->getTotalByteCount();
    return before > after ? before - after : 0;
}

void GraceHashJoin::addTakenBlock(HashJoin::TakenStoredBlock taken_block, JoinBuildContext context)
{
    if (join_bloom_filter)
        join_bloom_filter->insert(taken_block.chunk.getColumns());
    addChunkImpl(std::move(taken_block.chunk), context, /*parallel_load=*/false, std::move(taken_block.budget_charge));
}

void GraceHashJoin::throwIfFailed() const
{
    if (failure)
        throw Exception(
            getExceptionErrorCode(failure),
            "Building the bucket in memory failed: {}",
            getExceptionMessage(failure, /*with_stacktrace=*/false));
}

void GraceHashJoin::addChunkImpl(Chunk chunk, JoinBuildContext context, bool parallel_load, scope_guard previous_charge)
{
    const size_t num_rows = chunk.getNumRows();
    chunk.setColumns(
        JoinCommon::materializeRightColumns(chunk.detachColumns(), *parameters->spec->right_header, *hash_join_sample_block), num_rows);
    const size_t bucket_index = current_bucket->idx;
    Buckets buckets_snapshot = getCurrentBuckets();
    Chunk current_chunk;
    /// The destination of the rows of `current_chunk`, set by the scatter that made it.
    std::optional<JoinCommon::ShardDestination> scattered;
    const auto scatter = [&](Chunk && from, const Buckets & to)
    {
        scattered.reset();
        if (bucket_destination.load(std::memory_order_relaxed) != mixed_destinations)
            scattered.emplace(JoinCommon::ShardDestination{.shard = bucket_index, .max_buckets = max_num_buckets, .bucket = {}});
        Chunks chunks = JoinCommon::scatterChunkByHash(right_key_positions, std::move(from), to.size(), scattered ? &*scattered : nullptr);
        flushChunksToBuckets<JoinTableSide::Right>(chunks, to, bucket_index);
        compactSharedDictionaries(chunks[bucket_index]);
        return std::move(chunks[bucket_index]);
    };

    /// The chunks of a bucket other than 0 come from its file. While the bucket count is still the initial one, every row in the
    /// file was scattered there by this count, so all rows of the chunk stay in the bucket. A split after the snapshot reroutes
    /// the chunk below, under the lock.
    if (buckets_snapshot.size() == 1 || (bucket_index != 0 && buckets_snapshot.size() == initial_num_buckets))
        current_chunk = std::move(chunk);
    else
        current_chunk = scatter(std::move(chunk), buckets_snapshot);

    if (!current_chunk.hasRows())
        return;

    const auto check_chunk = [&](const Chunk & retained)
    {
        /// The known-key filter can drop rows of `current_chunk`. The rows left share a destination if all of them did.
        const bool known = scattered && (scattered->bucket || retained.getNumRows() == current_chunk.getNumRows());
        noteBucketChunk(retained, known ? &scattered->bucket : nullptr);
        return planSplit(/*before_round=*/retained.hasRows()).check;
    };

    bool block_added = false;
    if (parallel_load)
    {
        std::shared_lock load_lock(load_mutex);
        /// A split that failed meanwhile may have left no join.
        throwIfFailed();
        if (hash_join && hash_join->supportParallelJoin() && buckets_snapshot.size() == getNumBuckets() && !hasMemoryOverflow())
        {
            const auto result = hash_join->tryAddChunk(current_chunk, context, check_chunk);
            if (result != HashJoin::AddChunkResult::Refused)
            {
                if (!hasMemoryOverflow())
                    return;
                block_added = true;
            }
        }
    }

    // Add chunk to the in-memory join
    {
        std::unique_lock load_lock(load_mutex, std::defer_lock);
        if (parallel_load)
            load_lock.lock();
        std::lock_guard lock(hash_join_mutex);
        /// A split on another stream may have failed while this one scattered its chunk.
        throwIfFailed();
        /// Or reached a `break` limit, and then the bucket stays as it is.
        if (stop_after_current_bucket)
            return;

        /// Only a split can invalidate the snapshot. The join lock prevents a second split.
        if (buckets_snapshot.size() != getNumBuckets())
        {
            /// The split that changed the count took this chunk with the rest of the bucket.
            if (block_added)
                return;
            buckets_snapshot = getCurrentBuckets();
            current_chunk = scatter(std::move(current_chunk), buckets_snapshot);
        }

        previous_charge.reset();
        if (!current_chunk.hasRows())
            return;

        if (block_added)
        {
            if (hasMemoryOverflow())
                repartitionCurrentBucket({}, context);
            return;
        }

        bool refused = addToInMemoryJoin(current_chunk, context, check_chunk);
        /// The round made no room, and the query cannot afford the split.
        if (refused && !hash_join->roundRefused() && planSplit().check == HashJoin::SpillCheck::CountOnly)
            refused = addToInMemoryJoin(current_chunk, context, HashJoin::countOnly);
        if (!stop_after_current_bucket && (refused || hasMemoryOverflow()))
            repartitionCurrentBucket(refused ? std::move(current_chunk) : Chunk{}, context);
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

    /// `insertRoundBlocks` takes blocks until none is left, so one call inserts the whole build step.
    while (beginNextBucketBuildStep())
        hash_join->runBuildStep(/*stream=*/0);
}

size_t GraceHashJoin::beginNextBucketBuildStep()
{
    std::unique_lock lock(hash_join_mutex);
    throwIfFailed();
    if (bucket_sealed)
        return 0;
    chassert(hash_join);

    /// A split replaces the join of the bucket, and the rows that it keeps wait for another last round.
    const bool legacy = parameters->settings.legacy_join_size_limits_trigger_spilling;
    while (true)
    {
        const auto check = stop_after_current_bucket ? HashJoin::SpillCheck::CountOnly : planSplit().check;
        /// Stays set if the round throws, so that `spill` does not split a failed join.
        bucket_build_step_open = true;
        if (const size_t workers = hash_join->beginNextBuildStep(check))
            return workers;
        bucket_build_step_open = false;
        if (hash_join->limitReached())
            stop_after_current_bucket = true;
        /// A join whose round was refused inserts nothing more, so only a split rebuilds the maps.
        if (hash_join->roundRefused() || (legacy && !stop_after_current_bucket && hasMemoryOverflow()))
        {
            repartitionCurrentBucket({}, JoinBuildContext::serial());
            continue;
        }

        if (spill_budget->isUnlimited())
            break;
        /// Freeing memory may split the bucket again. Only seal it after the tracker has synced.
        lock.unlock();
        HashJoin::syncAndSpillBeforeSeal(&spillable);
        lock.lock();
        throwIfFailed();
        if (!hash_join->hasWaitingRows())
            break;
    }

    bucket_sealed = true;
    hash_join->onBuildPhaseFinish();
    if (getNumBuckets() <= 1)
        hash_join->runPostBuildPhase();
    lock.unlock();

    /// The same hard cap as during the build phase, now that this bucket's hash table is complete.
    /// `join_overflow_mode = 'break'` keeps this bucket, the way `HashJoin` keeps the round that crossed
    /// the cap, and stops before the next one.
    if (!parameters->settings.legacy_join_size_limits_trigger_spilling && !checkSizeLimits())
        stop_after_current_bucket = true;
    return 0;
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
    const size_t max_filter_bytes = spill_budget->isUnlimited() ? parameters->getSizeLimits().max_bytes : spill_budget->getLimit() / 2;
    join_bloom_filter
        = std::make_unique<GraceJoinBloomFilter>(query_context->getRuntimeFilterLookup(), std::move(candidates), max_filter_bytes);
}
}
