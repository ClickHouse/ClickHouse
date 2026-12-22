#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Core/Settings.h>
#include <Formats/NativeWriter.h>
#include <Formats/formatBlock.h>
#include <Interpreters/Context.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadStatus.h>
#include <Common/formatReadable.h>
#include <Common/iota.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>

#include <algorithm>
#include <bit>
#include <limits>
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
        AccumulatedBlockReader(
            TemporaryBlockStreamReaderHolder reader_, std::mutex & mutex_, size_t result_block_size_ = 0, bool inject_read_failure_ = false)
            : mutex(mutex_)
            , result_block_size(result_block_size_)
            , inject_read_failure(inject_read_failure_)
        {
            if (!reader_)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Reader is nullptr");
            readers.emplace_back(std::move(reader_));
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
                while (true)
                {
                    // Only the left (delayed) reader arms this, so the failure can only be injected
                    // into the reader that several workers share. Canceling the buffer before
                    // throwing reproduces what ReadBuffer::next does on a real mid-read failure.
                    if (inject_read_failure)
                        fiu_do_on(FailPoints::grace_hash_join_fail_in_delayed_block_read,
                        {
                            readers.front().getHolder()->cancel();
                            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in delayed block read");
                        });

                    Block block = readers.front()->read();
                    rows_read += block.rows();
                    if (block.empty())
                    {
                        readers.pop_front();
                        if (!readers.empty())
                            continue;
                        eof = true;
                        return concatenateBlocks(blocks);
                    }
                    blocks.push_back(std::move(block));
                    if (rows_read >= result_block_size)
                        return concatenateBlocks(blocks);
                }
            }
            catch (...)
            {
                eof = true;
                throw;
            }
        }

    private:
        std::deque<TemporaryBlockStreamReaderHolder> readers;
        std::mutex & mutex;

        const size_t result_block_size;
        const bool inject_read_failure;
        bool eof = false;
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

class GraceHashJoin::BucketRouting
{
    static constexpr size_t NO_CHILD = std::numeric_limits<size_t>::max();

    struct Node
    {
        size_t bucket_index;
        size_t first_child = NO_CHILD;
        size_t depth;
    };

public:
    explicit BucketRouting(size_t initial_buckets)
        : initial_mask(initial_buckets - 1)
    {
        const size_t initial_depth = std::countr_zero(initial_buckets);
        for (size_t i = 0; i < initial_buckets; ++i)
        {
            nodes.push_back({i, NO_CHILD, initial_depth});
            leaves.push_back(i);
        }
    }

    [[nodiscard]] size_t depth(size_t bucket_index) const { return nodes[leaves[bucket_index]].depth; }

    void split(size_t bucket_index)
    {
        const size_t leaf = leaves[bucket_index];
        const size_t child_depth = nodes[leaf].depth + 1;
        const size_t first_child = nodes.size();
        nodes.push_back({bucket_index, NO_CHILD, child_depth});
        nodes.push_back({leaves.size(), NO_CHILD, child_depth});
        leaves[bucket_index] = first_child;
        leaves.push_back(first_child + 1);
        nodes[leaf].first_child = first_child;
    }

    [[nodiscard]] Blocks scatter(const Names & keys, const Block & block, VectorWithMemoryTracking<size_t> * next_bit_ones = nullptr) const
    {
        if (next_bit_ones)
            next_bit_ones->assign(leaves.size(), 0);
        auto hashes = JoinCommon::computeJoinKeyHashes(keys, block);
        auto selector = JoinCommon::hashToSelector(
            hashes,
            [this, next_bit_ones](size_t hash)
            {
                size_t node = hash & initial_mask;
                while (nodes[node].first_child != NO_CHILD)
                    node = nodes[node].first_child + ((hash >> nodes[node].depth) & 1);
                const auto & leaf = nodes[node];
                if (next_bit_ones && leaf.depth < std::numeric_limits<UInt32>::digits)
                    (*next_bit_ones)[leaf.bucket_index] += (hash >> leaf.depth) & 1;
                return leaf.bucket_index;
            });
        return JoinCommon::scatterBlockBySelector(block, leaves.size(), selector);
    }

private:
    const size_t initial_mask;
    std::vector<Node> nodes;
    std::vector<size_t> leaves;
};

class GraceHashJoin::FileBucket : boost::noncopyable
{
    struct RightPartition
    {
        TemporaryBlockStreamHolder file;
        size_t rows;
        size_t bytes;
    };

    enum class State : uint8_t
    {
        WRITING_BLOCKS,
        JOINING_BLOCKS,
        FINISHED,
    };

public:
    using BucketLock = std::unique_lock<std::mutex>;

    explicit FileBucket(
        size_t bucket_index_,
        TemporaryBlockStreamHolder left_file_,
        TemporaryBlockStreamHolder right_file_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        LoggerPtr log_)
        : idx(bucket_index_)
        , left_file(std::move(left_file_))
        , right_file(std::move(right_file_))
        , tmp_data(std::move(tmp_data_))
        , state(State::WRITING_BLOCKS)
        , log(log_)
    {
    }

    void addLeftBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(left_file_mutex);
        addBlockImpl(block, left_file, lock);
    }

    bool tryAddLeftBlock(const Block & block)
    {
        std::unique_lock<std::mutex> lock(left_file_mutex, std::try_to_lock);
        return addBlockImpl(block, left_file, lock);
    }

    bool tryAddRightBlock(const Block & block, bool inherited, size_t ones)
    {
        std::unique_lock<std::mutex> lock(right_file_mutex, std::try_to_lock);
        if (!lock.owns_lock())
            return false;
        addRightBlockLocked(block, inherited, ones, lock);
        return true;
    }

    void addRightBlock(const Block & block, bool inherited, size_t ones)
    {
        BucketLock lock(right_file_mutex);
        addRightBlockLocked(block, inherited, ones, lock);
    }

    bool hasSplitEvidence() const
    {
        const size_t ones = next_bit_ones.load();
        return ones > 0 && ones < right_rows.load();
    }

    /// Returns the sibling's planning estimates. Caller holds `rehash_mutex` exclusively.
    std::pair<size_t, size_t> sealRightPartition()
    {
        std::lock_guard lock(right_file_mutex);
        ensureState(State::WRITING_BLOCKS);
        chassert(hasSplitEvidence());
        const size_t rows = right_rows.load();
        const size_t bytes = right_bytes.load();
        TemporaryBlockStreamHolder new_file(std::make_shared<const Block>(right_file.getHeader()), tmp_data);
        right_files.reserve(right_files.size() + 1);
        right_file.finishWriting();
        right_files.push_back({std::move(right_file), rows, bytes});
        right_file = std::move(new_file);

        const size_t ones = next_bit_ones.load();
        const auto [total_rows, total_bytes] = plannedRightSize();
        /// Applying the observed fraction to total rows gives the sibling exactly `ones` direct rows
        /// plus a proportional estimate of older rows. Both rounding remainders stay in the retained child.
        auto sibling_share = [ones, rows](size_t total) { return static_cast<size_t>(static_cast<__uint128_t>(total) * ones / rows); };
        const size_t sibling_rows = sibling_share(total_rows);
        const size_t sibling_bytes = sibling_share(total_bytes);
        LOG_TRACE(log, "Sealed bucket {}: {} of {} directly written rows have the next bit set", idx, ones, rows);
        next_bit_ones = 0;
        right_rows = 0;
        right_bytes = 0;
        inherited_rows_estimate = total_rows - sibling_rows;
        inherited_bytes_estimate = total_bytes - sibling_bytes;
        return {sibling_rows, sibling_bytes};
    }

    void setInheritedEstimate(std::pair<size_t, size_t> estimate)
    {
        inherited_rows_estimate = estimate.first;
        inherited_bytes_estimate = estimate.second;
    }

    /// Rows and logical bytes estimated for this leaf: written directly since the last seal plus inherited. For split planning only.
    std::pair<size_t, size_t> plannedRightSize() const
    {
        auto add_estimate
            = [](size_t direct, size_t inherited) { return direct + std::min(inherited, std::numeric_limits<size_t>::max() - direct); };
        return {
            add_estimate(right_rows.load(), inherited_rows_estimate.load()),
            add_estimate(right_bytes.load(), inherited_bytes_estimate.load())};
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
            /// The prefix is physically written last, but contains rows that precede all direct input.
            for (const auto & part : right_parts)
                if (part.file_index == 0 && part.num_blocks > 0)
                    parts.push_back(part);
            for (const auto & part : right_parts)
                if (part.file_index != 0 && part.num_blocks > 0)
                    parts.push_back(part);
        }
        return parts;
    }

    TemporaryBlockStreamReaderHolder getRightTableReader(const RightPart & part)
    {
        ensureState(State::JOINING_BLOCKS);
        if (!part.file_index)
            return right_prefix_file->getReadStream(part.position, part.end);
        const auto & file = part.file_index <= right_files.size() ? right_files[part.file_index - 1].file : right_file;
        return file.getReadStream(part.position, part.end);
    }

    AccumulatedBlockReader getLeftTableReader()
    {
        ensureState(State::JOINING_BLOCKS);
        return AccumulatedBlockReader(left_file.getReadStream(), left_file_mutex, 0, /*inject_read_failure_=*/true);
    }

    /// Spilled bytes for this bucket. Only called after the join
    /// has finished, when no thread is writing to the files.
    TemporaryDataBuffer::Stat leftSpillStat() const { return left_file.getHolder()->getStat(); }
    TemporaryDataBuffer::Stat rightSpillStat() const
    {
        auto result = right_file.getHolder()->getStat();
        auto add_stat = [&](const TemporaryBlockStreamHolder & file)
        {
            const auto file_stat = file.getHolder()->getStat();
            result.compressed_size += file_stat.compressed_size;
            result.uncompressed_size += file_stat.uncompressed_size;
        };
        if (right_prefix_file)
            add_stat(*right_prefix_file);
        for (const auto & file : right_files)
            add_stat(file.file);
        return result;
    }

    const size_t idx;

private:
    void addRightBlockLocked(const Block & block, bool inherited, size_t ones, BucketLock & lock)
    {
        if (inherited)
        {
            /// Ancestors are read before descendants, so this prefix also preserves right-side input order.
            if (!right_prefix_file)
                right_prefix_file.emplace(std::make_shared<const Block>(right_file.getHeader()), tmp_data);
        }
        auto & file = inherited ? *right_prefix_file : right_file;
        addBlockImpl(block, file, lock);
        addToRightPart(block, file, inherited ? 0 : right_files.size() + 1);
        right_rows += block.rows();
        right_bytes += block.bytes();
        if (ones)
            next_bit_ones += ones;
    }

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
    void addToRightPart(const Block & block, TemporaryBlockStreamHolder & file, size_t file_index)
    {
        if (right_parts.empty() || right_parts.back().file_index != file_index)
        {
            right_parts.push_back(RightPart{.file_index = file_index});
            right_part_bytes = 0;
        }
        ++right_parts.back().num_blocks;
        right_part_bytes += block.bytes();
        if (right_part_bytes >= RIGHT_PART_BYTES)
        {
            const size_t next_position = file.getHolder()->startNewBlock();
            right_parts.push_back(RightPart{.file_index = file_index, .position = next_position});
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
    TemporaryDataOnDiskScopePtr tmp_data;
    std::vector<RightPartition> right_files;
    std::optional<TemporaryBlockStreamHolder> right_prefix_file;
    std::atomic<size_t> right_rows = 0;
    std::atomic<size_t> right_bytes = 0;
    std::atomic<size_t> next_bit_ones = 0;
    /// For split planning only: use the observed next-bit fraction to apportion older row estimates and all logical bytes.
    /// Neither estimate is evidence about the child's next bit.
    std::atomic<size_t> inherited_rows_estimate = 0;
    std::atomic<size_t> inherited_bytes_estimate = 0;
    mutable std::mutex left_file_mutex;
    mutable std::mutex right_file_mutex;

    std::atomic_bool is_empty = true;
    /// Guarded by `right_file_mutex`.
    VectorWithMemoryTracking<RightPart> right_parts;
    size_t right_part_bytes = 0;

    std::atomic<State> state;

    LoggerPtr log;
};

namespace
{

template <JoinTableSide table_side>
void flushBlocksToBuckets(
    Blocks & blocks,
    const GraceHashJoin::Buckets & buckets,
    size_t except_index = 0,
    bool inherited_right = false,
    std::span<const size_t> next_bit_ones = {})
{
    chassert(blocks.size() == buckets.size());
    chassert(next_bit_ones.empty() || next_bit_ones.size() == blocks.size());

    /// The buckets whose file was being written by another thread when we tried them.
    std::vector<size_t> busy_buckets;

    /// First, write to the buckets that are free at the moment.
    /// The order is random, so that the threads do not go to the same buckets at the same time.
    for (size_t i : generateRandomPermutation(0, buckets.size()))
    {
        /// Skip empty and current bucket
        if (!blocks[i].rows() || i == except_index)
            continue;

        bool flushed = false;
        if constexpr (table_side == JoinTableSide::Left)
            flushed = buckets[i]->tryAddLeftBlock(blocks[i]);
        if constexpr (table_side == JoinTableSide::Right)
        {
            if (inherited_right)
                chassert(i > except_index);
            flushed = buckets[i]->tryAddRightBlock(blocks[i], inherited_right, next_bit_ones.empty() ? 0 : next_bit_ones[i]);
        }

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
            buckets[i]->addRightBlock(blocks[i], inherited_right, next_bit_ones.empty() ? 0 : next_bit_ones[i]);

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
    size_t max_threads_)
    : log{getLogger("GraceHashJoin")}
    , table_join{std::move(table_join_)}
    , left_sample_block{left_sample_block_}
    , right_sample_block{right_sample_block_}
    , any_take_last_row{any_take_last_row_}
    , initial_num_buckets(initial_num_buckets_)
    , max_num_buckets(max_num_buckets_)
    , external_join_threshold(external_join_threshold_)
    , max_threads(std::max<size_t>(1, max_threads_))
    , left_key_names(table_join->getOnlyClause().key_names_left)
    , right_key_names(table_join->getOnlyClause().key_names_right)
    , tmp_data(tmp_data_->childScope({
            .current_metric = CurrentMetrics::TemporaryFilesForJoin,
            .bytes_compressed = ProfileEvents::ExternalJoinCompressedBytes,
            .bytes_uncompressed = ProfileEvents::ExternalJoinUncompressedBytes,
            .num_files = ProfileEvents::ExternalJoinWritePart,
            .spilled_to_disk_operator = "join",
        }, table_join->temporaryFilesBufferSize(), table_join->temporaryFilesCodec()))
    , hash_join(makeInMemoryJoin("grace0"))
    , hash_join_sample_block(hash_join->savedBlockSample())
{
    /// Nothing is inserted yet. `HashJoin` allocates its maps in its constructor (`dataMapInit`), so this is the
    /// initial buffer that every unreserved bucket starts with. Its arena allocates lazily and grows with the data.
    empty_build_bytes = hash_join->getTotalByteCount();
    max_reserved_bytes_per_key = hash_join->getMaxReservedBytesPerKey();

    if (!GraceHashJoin::isSupported(table_join))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "GraceHashJoin is not supported for this join type");

    /// A right row goes to the hash table unless a key part is NULL or the `ON` filter of the right side rejects it.
    all_right_rows_have_keys = table_join->getOnlyClause().condColumnNames().second.empty()
        && std::ranges::all_of(right_key_names, [&](const String & name)
        {
            const auto * column = right_sample_block->findByName(name);
            return column && !isNullableOrLowCardinalityNullable(column->type);
        });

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
    initial_rounded_num_buckets = std::min(initial_rounded_num_buckets, std::bit_floor(max_num_buckets));

    addBuckets(initial_rounded_num_buckets);
    bucket_routing = std::make_shared<BucketRouting>(initial_rounded_num_buckets);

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

    /// Another thread already latched the stop below, so the bucket must stay exactly as it was then:
    /// a repartition here would move half of it into buckets `getDelayedBlocks` is about to drop.
    if (stop_after_current_bucket)
        return false;

    Block materialized = materializeBlock(block);
    if (join_bloom_filter)
        join_bloom_filter->insert(materialized);
    addBlockToJoinImpl(std::move(materialized), context);

    /// In legacy mode these limits make us spill instead (see `hasMemoryOverflow`), so don't fail on them.
    if (!context.joinChecksLimits() || table_join->legacyJoinSizeLimitsTriggerSpilling())
        return true;

    /// Spilling does not earn a query the right to go over the limits.
    if (checkSizeLimits())
        return true;

    /// `join_overflow_mode = 'break'`: the caller stops feeding this side, but the buckets already on disk
    /// would still be joined in `getDelayedBlocks` - well past the cap. Latch the stop here as well, so
    /// the join ends with the bucket in memory, the way `HashJoin` ends with the block that crossed the cap.
    stop_after_current_bucket = true;
    return false;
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
    /// One row can't be split, avoid loop
    if (total_rows < 2)
        return false;
    /// Only the threshold decides when to spill now, the size limits are caps checked in `addBlockToJoin`.
    /// Half of it, because the hash table doubles in power-of-two steps and briefly holds 3x while resizing.
    bool has_overflow = external_join_threshold > 0 && total_bytes * 2 >= external_join_threshold;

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

bool GraceHashJoin::canSplitBucket(size_t bucket_index) const
{
    return buckets.size() < max_num_buckets && bucket_routing->depth(bucket_index) < std::numeric_limits<UInt32>::digits;
}

GraceHashJoin::BucketPtr GraceHashJoin::splitBucket(size_t bucket_index, bool spilled)
{
    const size_t to_size = buckets.size() + 1;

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

    if (bucket_routing->depth(bucket_index) >= std::numeric_limits<UInt32>::digits)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Cannot split grace hash join bucket {} beyond the join-key hash width", bucket_index);

    auto new_routing = std::make_shared<BucketRouting>(*bucket_routing);
    new_routing->split(bucket_index);
    /// Prepare all allocations before sealing the parent or publishing new routing.
    buckets.reserve(to_size);
    TemporaryBlockStreamHolder left_file(left_sample_block, tmp_data);
    TemporaryBlockStreamHolder right_file(std::make_shared<const Block>(prepareRightBlock(*right_sample_block)), tmp_data);
    auto sibling = std::make_shared<FileBucket>(buckets.size(), std::move(left_file), std::move(right_file), tmp_data, log);
    /// An in-memory split writes the sibling's rows physically, so only a spilled split leaves an estimate to inherit.
    if (spilled)
        sibling->setInheritedEstimate(buckets[bucket_index]->sealRightPartition());

    buckets.emplace_back(sibling);
    bucket_routing = std::move(new_routing);
    ++stats.num_rehashes;

    LOG_TRACE(log, "Splitting bucket {} into {} and {}, {} buckets", bucket_index, bucket_index, sibling->idx, to_size);
    return sibling;
}

size_t GraceHashJoin::estimateBuildBytes(size_t logical_bytes) const
{
    /// A heuristic, so relaxed ordering is enough.
    const double estimate
        = static_cast<double>(empty_build_bytes) + build_amplification.load(std::memory_order_relaxed) * static_cast<double>(logical_bytes);
    /// Saturate, so that callers can double the estimate without overflow.
    constexpr size_t max_estimate = std::numeric_limits<size_t>::max() / 2;
    if (estimate >= static_cast<double>(max_estimate))
        return max_estimate;
    return static_cast<size_t>(estimate);
}

size_t GraceHashJoin::delayedBucketReserve(size_t prev_keys, const FileBucket & bucket) const
{
    /// Without a reserve, the table of every loaded bucket grows from its initial buffer and rehashes at each step.
    /// A reserve is only an estimate, so it takes the smallest of three bounds and can only be too small:
    ///  - The key count of the preceding table: a measured value. It keeps a bucket of a few keys with many rows
    ///    from a reserve by its row count. The preceding leaf can be much larger than this one, hence the next bound.
    ///  - The planned row count of this leaf: it does not hold more keys than rows.
    ///  - The byte budget below.
    size_t keys = std::min(prev_keys, bucket.plannedRightSize().first);
    if (!keys)
        return 0;

    /// The reserved buffer must not make an empty table look like an overflow (see `hasMemoryOverflow`), and it must fit
    /// under the hard cap together with the buckets that are already accounted (see `checkSizeLimits`).
    size_t budget_bytes = std::numeric_limits<size_t>::max();
    if (external_join_threshold > 0)
        budget_bytes = (external_join_threshold - 1) / 2;
    if (const size_t max_bytes = table_join->sizeLimits().max_bytes)
    {
        const size_t accounted_bytes = accounted_right_bytes.load();
        budget_bytes = std::min(budget_bytes, max_bytes > accounted_bytes ? max_bytes - accounted_bytes : 0);
    }
    budget_bytes = budget_bytes > empty_build_bytes ? budget_bytes - empty_build_bytes : 0;
    return std::min(keys, budget_bytes / max_reserved_bytes_per_key);
}

void GraceHashJoin::updateBuildAmplification(size_t build_bytes, bool before_split)
{
    /// Spilled buckets do not split during delayed loading, so there is nothing left to plan.
    if (reading_delayed_buckets)
        return;
    /// A small table gives a noisy ratio. Once the map grows past its initial buffer, that buffer is freed, so
    /// subtracting `empty_build_bytes` is off by up to `empty_build_bytes`; 16 times that in logical bytes keeps the
    /// error below 1/16. The 64 KiB floor means thousands of narrow rows - several growth steps past the initial
    /// 256-cell map - and many blocks, so the allocation padding of a few small blocks does not dominate.
    if (resident_logical_bytes < std::max<size_t>(64 * 1024, 16 * empty_build_bytes))
        return;
    /// Sticky: a later split resets `resident_logical_bytes`, but the calibration stays valid.
    build_amplification_calibrated.store(true, std::memory_order_relaxed);

    /// A first-match table can stop growing long before it splits. Its input bytes are then not a lower bound
    /// on table size. Use the actual bytes (not the capped split sample) to detect this case.
    const bool discount_input = table_join->strictness() != JoinStrictness::All && build_bytes < resident_logical_bytes;
    if (!before_split && !discount_input)
    {
        /// Keep the split-time calibration unless the table has outgrown a previous discount.
        if (build_amplification.load(std::memory_order_relaxed) < 1.0)
            build_amplification.store(1.0, std::memory_order_relaxed);
        return;
    }

    /// The resize that crossed the threshold can overshoot it several times, but a table of these logical bytes
    /// does reach it. Counting no more than the threshold, a spilled bucket splits once it holds as many logical
    /// bytes as this table; counting the overshoot would split spilled buckets that fit.
    const size_t sample_bytes
        = external_join_threshold > 0 ? std::min(build_bytes, external_join_threshold / 2 + external_join_threshold % 2) : build_bytes;
    const size_t table_bytes = sample_bytes > empty_build_bytes ? sample_bytes - empty_build_bytes : 0;
    const double ratio = static_cast<double>(table_bytes) / static_cast<double>(resident_logical_bytes);
    const double amplification = discount_input ? ratio : std::max(1.0, ratio);
    build_amplification.store(amplification, std::memory_order_relaxed);

    if (!before_split)
        return;
    LOG_TRACE(
        log,
        "Build amplification {:.2f} from {} logical bytes and {} build bytes ({} empty) before a split",
        amplification,
        resident_logical_bytes,
        build_bytes,
        empty_build_bytes);
}

bool GraceHashJoin::hasSpilledBucketOverflow(size_t rows, size_t logical_bytes) const
{
    if (rows < 2)
        return false;
    /// A join that discards duplicate input can keep much less than the logical bytes, and only a sample from the
    /// resident bucket tells how much. Without a sample (the resident bucket got no rows, or too few), do not split:
    /// duplicate rows of a few keys would split again and again, and each split costs new file buffers. A bucket
    /// that is really too large splits when it is loaded, where the size of its table is known.
    if (table_join->strictness() != JoinStrictness::All && !build_amplification_calibrated.load(std::memory_order_relaxed))
        return false;
    /// A spilled bucket has no hash table yet. Same convention as `hasMemoryOverflow` for the estimated table.
    const size_t estimated_bytes = estimateBuildBytes(logical_bytes);
    if (external_join_threshold > 0 && estimated_bytes * 2 >= external_join_threshold)
        return true;
    return table_join->legacyJoinSizeLimitsTriggerSpilling() && !table_join->sizeLimits().softCheck(rows, estimated_bytes);
}

void GraceHashJoin::splitSpilledBuckets(const std::vector<size_t> & candidates, bool build_finished)
{
    if (candidates.empty())
        return;
    /// No `hash_join_mutex`: the in-memory table is not touched here. The exclusive `rehash_mutex` guards everything that
    /// is: `buckets`, `bucket_routing`, the file buckets and `stats` in `splitBucket`. `current_bucket` does not change
    /// during the build, `build_amplification` is atomic and `empty_build_bytes` is constant. A split of the in-memory
    /// bucket that only answers a spill request checks again for a free leaf under the exclusive lock, so taking the
    /// last one here cannot make that request fail the query.
    std::unique_lock lock(rehash_mutex);
    if (stop_after_current_bucket)
        return;

    /// Children need new input to observe their next bit, including when this is the final pass.
    for (size_t bucket_index : candidates)
    {
        if (bucket_index == current_bucket->idx || !canSplitBucket(bucket_index) || !buckets[bucket_index]->hasSplitEvidence())
            continue;
        const auto [rows, logical_bytes] = buckets[bucket_index]->plannedRightSize();
        if (!hasSpilledBucketOverflow(rows, logical_bytes))
            continue;
        LOG_TRACE(
            log,
            "Splitting spilled bucket {} {} with an estimated {} rows and {} logical bytes, estimated build size {}",
            bucket_index,
            build_finished ? "after the build" : "during input",
            rows,
            logical_bytes,
            ReadableSize(estimateBuildBytes(logical_bytes)));
        splitBucket(bucket_index, true);
    }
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

            BucketPtr new_bucket
                = std::make_shared<FileBucket>(current_size + i, std::move(left_file), std::move(right_file), tmp_data, log);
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
    Blocks blocks = bucket_routing->scatter(left_key_names, block);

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
        const Names & right_key_names_,
        std::shared_ptr<const BucketRouting> bucket_routing_)
        : current_bucket(current_bucket_)
        , buckets(std::move(buckets_))
        , hash_join(std::move(hash_join_))
        , left_reader(buckets[current_bucket]->getLeftTableReader())
        , left_key_names(left_key_names_)
        , right_key_names(right_key_names_)
        , bucket_routing(std::move(bucket_routing_))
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
            Blocks blocks = bucket_routing->scatter(left_key_names, block);
            block = std::move(blocks[current_idx]);

            /*
             * A local split keeps the current leaf's ID and appends its sibling.
             * Historical left rows can therefore move only to unprocessed descendants with larger IDs.
             */
            for (size_t bucket_idx = 0; bucket_idx < num_buckets; ++bucket_idx)
            {
                if (blocks[bucket_idx].rows() == 0)
                    continue;

                if (bucket_idx == current_idx) // Rows that are still in our bucket
                    continue;

                chassert(bucket_idx > current_idx);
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
    std::shared_ptr<const BucketRouting> bucket_routing;

    std::mutex extra_block_mutex;
    std::list<JoinResultPtr> not_processed_results TSA_GUARDED_BY(extra_block_mutex);

    SharedMutex eof_mutex;
};

/// The load of a bucket's right side from disk into the hash table of the bucket. A stream takes the next part of
/// the right file that no stream has taken, and every step reads one block of the part and inserts it.
///
/// With `parallel`, several streams of the pipeline load together: the hash table is two-level, with a build stream
/// for each of the streams that load, and each file finishes before the next one starts. Otherwise one stream loads
/// all the parts in order, through the one-bucket hash table.
///
/// The steps are called from `DelayedJoinedBlocksWorkerTransform::work`, so the load runs on the threads that the
/// executor of the pipeline gives to these processors. Between two blocks, the executor can stop the load when the
/// query is cancelled, or split the bucket for the memory scheduler.
class GraceHashJoin::BucketLoad final : public IDelayedBlocksBuild
{
public:
    BucketLoad(
        GraceHashJoin & join_, BucketPtr bucket_, VectorWithMemoryTracking<RightPart> parts_, size_t num_streams,
        size_t num_build_streams_, bool parallel_)
        : join(join_)
        , bucket(std::move(bucket_))
        , parts(std::move(parts_))
        , num_build_streams(num_build_streams_)
        , parallel(parallel_)
        , streams(num_streams)
    {
        if (parts.empty() || num_build_streams == 0 || (!parallel && num_build_streams != 1))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Invalid load of grace hash join bucket {}: {} parts, {} build streams, parallel {}",
                bucket->idx, parts.size(), num_build_streams, parallel);
        selectFile();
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
            if (part >= file_end)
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
        if (parallel)
            fiu_do_on(FailPoints::grace_hash_join_fail_in_bucket_load,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the load of grace hash join bucket {}", bucket->idx);
            });

        num_rows.fetch_add(block.rows(), std::memory_order_relaxed);
        if (parallel)
            join.addBlockToJoinImpl(
                std::move(block), JoinBuildContext::forStream(*stream.build_stream, num_build_streams), /*parallel_load=*/ true);
        else
            join.addBlockToJoinImpl(std::move(block), JoinBuildContext::serial());

        if (--stream.blocks_left == 0)
        {
            stream.reader.reset();
            num_loaded_parts.fetch_add(1, std::memory_order_relaxed);
        }
        return true;
    }

    [[nodiscard]] size_t getNumRows() const { return num_rows.load(std::memory_order_relaxed); }
    [[nodiscard]] size_t getNumParts() const { return parts.size(); }
    [[nodiscard]] size_t getNumLoadedParts() const { return num_loaded_parts.load(std::memory_order_relaxed); }

    /// Called after all workers have finished the current file, before dispatching the next one.
    bool advanceFile()
    {
        if (getNumLoadedParts() != file_end)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only {} of {} expected parts of grace hash join bucket {} are loaded",
                getNumLoadedParts(), file_end, bucket->idx);
        if (file_end == parts.size())
            return false;
        selectFile();
        return true;
    }

private:
    void selectFile()
    {
        next_part.store(file_end, std::memory_order_relaxed);
        /// One stream reads the parts in order, so it needs no barrier between the files.
        if (!parallel)
        {
            file_end = parts.size();
            return;
        }
        const size_t file_index = parts[file_end].file_index;
        while (file_end < parts.size() && parts[file_end].file_index == file_index)
            ++file_end;
    }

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
    const bool parallel;

    VectorWithMemoryTracking<Stream> streams;
    size_t file_end = 0;
    std::atomic<size_t> next_build_stream = 0;
    std::atomic<size_t> next_part = 0;
    std::atomic<size_t> num_loaded_parts = 0;
    std::atomic<size_t> num_rows = 0;
};

bool GraceHashJoin::startNextBucket(size_t num_streams)
{
    if (current_bucket == nullptr)
        return false;

    reading_delayed_buckets = true;
    size_t bucket_idx = current_bucket->idx;

    size_t prev_keys = 0;
    if (hash_join)
    {
        stats.foldIn(*hash_join);
        prev_keys = hash_join->getTotalRowCount();
        /// This bucket is about to be released, so its share of the hard cap has to survive it.
        accounted_right_rows += prev_keys;
        accounted_right_bytes += hash_join->getTotalByteCount();
    }

    if (stop_after_current_bucket)
    {
        std::lock_guard hash_join_lock(hash_join_mutex);
        current_bucket = nullptr;
        return false;
    }

    for (bucket_idx = bucket_idx + 1; bucket_idx < buckets.size(); ++bucket_idx)
    {
        if (buckets[bucket_idx]->empty())
        {
            LOG_TRACE(log, "Skipping empty bucket {}", bucket_idx);
            continue;
        }

        auto right_parts = buckets[bucket_idx]->startJoining();
        /// A build stream of the hash table for every stream that can have a part of its own, but no more than
        /// `max_threads` of them: that is how many an in-memory join made later for this bucket has.
        const size_t load_streams = std::min({num_streams, max_threads, right_parts.size()});
        /// Not with join size limits, which would count every bucket's empty two-level table.
        bool parallel = load_streams > 1
            && !table_join->legacyJoinSizeLimitsTriggerSpilling() && table_join->sizeLimits().max_bytes == 0
            && table_join->hashJoinLayout() == HashJoinLayout::PARALLEL
            && table_join->preferParallelHashLayout(HashJoinLayout::PARALLEL, {}, 0);
        const size_t reserve_keys = delayedBucketReserve(prev_keys, *buckets[bucket_idx]);
        {
            std::lock_guard hash_join_lock(hash_join_mutex);
            current_bucket = buckets[bucket_idx].get();
            /// Only the one-level table is reserved. The check below is about the size of an empty two-level table, and
            /// its replacement must not reserve a buffer while that table is still allocated.
            hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_idx), parallel ? 0 : reserve_keys, parallel ? load_streams : 0);
            hash_join_has_rows_without_keys = false;
            if (parallel && external_join_threshold > 0 && hash_join->getTotalByteCount() * 4 > external_join_threshold)
            {
                parallel = false;
                hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_idx));
            }
            resident_logical_bytes = 0;
        }

        /// A bucket of left rows only has nothing to load.
        if (!right_parts.empty())
        {
            const size_t build_streams = parallel ? load_streams : 1;
            LOG_TRACE(log, "Loading bucket {} from {} parts through {} build streams", bucket_idx, right_parts.size(), build_streams);
            bucket_load = std::make_shared<BucketLoad>(
                *this, buckets[bucket_idx], std::move(right_parts), num_streams, build_streams, parallel);
        }

        bucket_started = true;
        return true;
    }

    LOG_TRACE(log, "Finished loading all {} buckets", buckets.size());

    std::lock_guard hash_join_lock(hash_join_mutex);
    current_bucket = nullptr;
    return false;
}

DelayedBlocksBuildPtr GraceHashJoin::getDelayedBlocksBuild(size_t num_streams)
{
    std::lock_guard current_bucket_lock(current_bucket_mutex);

    if (bucket_started)
        return bucket_load && bucket_load->advanceFile() ? bucket_load : nullptr;

    /// Without a bucket, or with a bucket without right rows, there is nothing to load:
    /// `getDelayedBlocks` ends the join or finishes the bucket.
    if (!startNextBucket(num_streams) || !bucket_load)
        return nullptr;

    /// The memory scheduler can split the bucket between the steps of the caller, until `getDelayedBlocks`.
    std::lock_guard hash_join_lock(hash_join_mutex);
    delayed_build_spill_window = true;
    return bucket_load;
}

IBlocksStreamPtr GraceHashJoin::getDelayedBlocks()
{
    std::lock_guard current_bucket_lock(current_bucket_mutex);
    {
        /// From here on, the bucket's hash table is finished and then joined, so it must not be split any more.
        /// A spill request scheduled before checks the window again under this lock.
        std::lock_guard hash_join_lock(hash_join_mutex);
        delayed_build_spill_window = false;
    }

    /// A caller that did not ask `getDelayedBlocksBuild` for the load does it here, in one stream.
    const bool caller_loads = !bucket_started;
    if (caller_loads && !startNextBucket(1))
        return nullptr;
    bucket_started = false;

    const size_t bucket_idx = current_bucket->idx;
    size_t num_rows = 0; /// count rows that were written and rehashed
    if (auto load = std::exchange(bucket_load, nullptr))
    {
        if (caller_loads)
        {
            /// `startNextBucket(1)` made a load for one stream, which has no barriers between the files.
            while (load->step(0))
            {
            }
        }

        /// A part is taken by one stream, which reads it to the end, and the caller has let every stream do all
        /// its steps: no part can be left.
        if (load->getNumLoadedParts() != load->getNumParts())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only {} of {} parts of grace hash join bucket {} are loaded",
                load->getNumLoadedParts(), load->getNumParts(), bucket_idx);
        num_rows = load->getNumRows();
    }
    {
        std::lock_guard hash_join_lock(hash_join_mutex);
        hash_join->onBuildPhaseFinish();
    }

    /// The same hard cap as during the build phase, now that this bucket's hash table is complete.
    /// `join_overflow_mode = 'break'` keeps this bucket, the way `HashJoin` keeps the block that crossed
    /// the cap, and stops before the next one.
    if (!table_join->legacyJoinSizeLimitsTriggerSpilling() && !checkSizeLimits())
        stop_after_current_bucket = true;

    LOG_TRACE(log, "Loaded bucket {} with {}(/{}) rows, {}",
        bucket_idx, hash_join->getTotalRowCount(), num_rows, ReadableSize(hash_join->getTotalByteCount()));

    return std::make_unique<DelayedBlocks>(bucket_idx, buckets, hash_join, left_key_names, right_key_names, bucket_routing);
}

GraceHashJoin::InMemoryJoinPtr GraceHashJoin::makeInMemoryJoin(const String & bucket_id, size_t reserve_num, size_t parallel_streams)
{
    /// One bucket unless several streams load the bucket together: an empty two-level table counts against
    /// `max_bytes_before_external_join`. A one-bucket join still gets `max_threads` build streams, one per caller.
    auto join = std::make_unique<HashJoin>(
        table_join, right_sample_block, any_take_last_row, reserve_num, bucket_id,
        parallel_streams > 0 ? HashJoinBuildLayout::twoLevel(parallel_streams) : HashJoinBuildLayout::oneBucket(max_threads));
    /// A bucket that outgrows memory is rebucketed, which reads its right blocks back out - and that
    /// can happen at any point, so these blocks are never dropped.
    join->keepRightBlocksForAnotherAlgorithm();
    return join;
}

Block GraceHashJoin::prepareRightBlock(const Block & block)
{
    return HashJoin::prepareRightBlock(block, hash_join_sample_block);
}

bool GraceHashJoin::hasRightRowsWithoutKeys(const Block & block) const
{
    if (all_right_rows_have_keys || block.rows() == 0)
        return false;

    for (const auto & name : right_key_names)
    {
        const ColumnPtr column = block.getByName(name).column->convertToFullColumnIfConst();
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

    const auto & right_filter_names = table_join->getOnlyClause().condColumnNames().second;
    if (right_filter_names.empty())
        return false;

    const JoinCommon::JoinMask mask = JoinCommon::getColumnAsMask(block, right_filter_names);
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
    /// Only a pre-check: a spilled split can take the last leaf before the exclusive lock, so `repartitionCurrentBucket`
    /// checks again.
    std::shared_lock lock(rehash_mutex);
    return hash_join && current_bucket && !stop_after_current_bucket && hash_join->getTotalRowCount() > 1
        && canSplitBucket(current_bucket->idx);
}

/// Split only the active leaf. Caller holds `hash_join_mutex`; `leftover` is not in the table yet.
void GraceHashJoin::repartitionCurrentBucket(size_t prev_keys_num, Block leftover, JoinBuildContext context, bool forced_only)
{
    /// A split that only answers a spill request comes after the block was inserted, or without a block.
    chassert(!forced_only || !leftover.rows());
    const size_t bucket_index = current_bucket->idx;
    std::unique_lock routing_lock(rehash_mutex);
    /// Another builder's spilled split may have taken the last leaf since `canForceRepartition`. A spill request of the
    /// memory scheduler must not fail the query, so it frees nothing then.
    if (forced_only && (stop_after_current_bucket || !canSplitBucket(bucket_index)))
        return;
    const size_t split_bit = bucket_routing->depth(bucket_index);
    auto sibling = splitBucket(bucket_index, false);
    /// Capture the peak before the split releases the old hash table.
    stats.peak_in_memory_bytes = std::max(stats.peak_in_memory_bytes, hash_join->getPeakBuildBytes());
    updateBuildAmplification(hash_join->getTotalByteCount(), /*before_split=*/true);
    /// `releaseJoinedBlocks` resets the join's data before it finishes allocating, so detach
    /// first: a throw must not leave `hash_join` pointing at a join whose data is gone.
    auto released_join = std::move(hash_join);
    auto right_blocks = released_join->releaseJoinedBlocks(/* restructure */ false);
    const size_t parallel_streams = released_join->supportParallelJoin() ? released_join->getMaxBuildThreads() : 0;
    released_join.reset();

    Blocks retained;
    retained.reserve(right_blocks.size() + 1);
    size_t retained_rows = 0;
    auto partition = [&](const Block & right_block)
    {
        if (!right_block.rows())
            return;
        auto hashes = JoinCommon::computeJoinKeyHashes(right_key_names, right_block);
        size_t next_bit_ones = 0;
        const bool observe = !reading_delayed_buckets && split_bit + 1 < std::numeric_limits<UInt32>::digits;
        auto selector = JoinCommon::hashToSelector(
            hashes,
            [&](size_t hash)
            {
                const size_t child = (hash >> split_bit) & 1;
                if (observe && child)
                    next_bit_ones += (hash >> (split_bit + 1)) & 1;
                return child;
            });
        auto parts = JoinCommon::scatterBlockBySelector(right_block, 2, selector);
        if (parts[1].rows())
        {
            /// Exclusive routing access excludes writers to the newly created sibling.
            const bool written = sibling->tryAddRightBlock(parts[1], reading_delayed_buckets, next_bit_ones);
            chassert(written);
        }
        retained_rows += parts[0].rows();
        if (parts[0].rows())
            retained.emplace_back(std::move(parts[0]));
    };

    /// Rebuild in input order, including a pre-insert overflow's incoming block last.
    for (auto & right_block : right_blocks)
    {
        partition(right_block);
        right_block.clear();
    }
    right_blocks.clear();
    partition(leftover);
    leftover.clear();

    /// Retained rows bound the key count; duplicate rows must not reserve more than the old key count.
    hash_join = makeInMemoryJoin(fmt::format("grace{}", bucket_index), std::min(prev_keys_num, retained_rows), parallel_streams);
    resident_logical_bytes = 0;
    hash_join_has_rows_without_keys = false;
    for (const auto & retained_block : retained)
    {
        if (!hash_join_has_rows_without_keys && hasRightRowsWithoutKeys(retained_block))
            hash_join_has_rows_without_keys = true;
        hash_join->addBlockToJoin(retained_block, retained_block.rows(), context.callerChecksLimits());
        resident_logical_bytes += retained_block.bytes();
    }
}

ProcessorMemoryStats GraceHashJoin::getMemoryStats() const
{
    std::lock_guard lock(hash_join_mutex);
    return getMemoryStatsLocked();
}

size_t GraceHashJoin::spill(size_t at_least_bytes)
{
    std::lock_guard load_lock(load_mutex);
    std::lock_guard lock(hash_join_mutex);
    return spillLocked(at_least_bytes);
}

ProcessorMemoryStats GraceHashJoin::getDelayedBuildMemoryStats() const
{
    std::lock_guard lock(hash_join_mutex);
    if (!delayed_build_spill_window)
        return {};
    return getMemoryStatsLocked();
}

size_t GraceHashJoin::spillDelayedBuild(size_t at_least_bytes)
{
    /// Excludes the inserts of a parallel load; the inserts of a load by one stream take `hash_join_mutex`.
    std::lock_guard load_lock(load_mutex);
    std::lock_guard lock(hash_join_mutex);
    /// The request may have been scheduled before the load ended.
    if (!delayed_build_spill_window)
        return 0;
    return spillLocked(at_least_bytes);
}

ProcessorMemoryStats GraceHashJoin::getMemoryStatsLocked() const
{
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

size_t GraceHashJoin::spillLocked(size_t at_least_bytes)
{
    if (!at_least_bytes || !canForceRepartition())
        return 0;

    /// Let the scheduler check the remaining estimate before requesting another split.
    const size_t before = hash_join->getTotalByteCount();
    /// The bucket's inner `HashJoin` is exclusively held by `hash_join_mutex`.
    repartitionCurrentBucket(hash_join->getTotalRowCount(), {}, JoinBuildContext::serial(), /*forced_only=*/true);
    const size_t after = hash_join->getTotalByteCount();
    return before > after ? before - after : 0;
}

void GraceHashJoin::addBlockToJoinImpl(Block block, JoinBuildContext context, bool parallel_load)
{
    block = prepareRightBlock(block);
    size_t bucket_index = current_bucket->idx;
    Block current_block;
    std::shared_ptr<const BucketRouting> previous_routing;
    std::vector<size_t> split_candidates;

    /// Caller holds `rehash_mutex` through scatter and flush, so the counts and the rows use the same routing.
    auto scatter_and_flush = [&](const Block & right_block, bool collect_candidates)
    {
        VectorWithMemoryTracking<size_t> ones;
        auto blocks
            = bucket_routing->scatter(right_key_names, right_block, reading_delayed_buckets || buckets.size() == 1 ? nullptr : &ones);
        if (collect_candidates && !ones.empty())
        {
            for (size_t i = 0; i < blocks.size(); ++i)
                if (i != bucket_index && blocks[i].rows())
                    split_candidates.push_back(i);
        }
        flushBlocksToBuckets<JoinTableSide::Right>(blocks, buckets, bucket_index, reading_delayed_buckets, ones);
        return std::move(blocks[bucket_index]);
    };

    {
        std::shared_lock routing_lock(rehash_mutex);
        previous_routing = bucket_routing;
        current_block = scatter_and_flush(block, /*collect_candidates=*/true);
        /// Ordinary spill writes keep their parallelism; only likely splits need exclusive routing access.
        std::erase_if(
            split_candidates,
            [&](size_t index)
            {
                const auto [rows, logical_bytes] = buckets[index]->plannedRightSize();
                return !buckets[index]->hasSplitEvidence() || !hasSpilledBucketOverflow(rows, logical_bytes);
            });
    }
    block.clear();
    splitSpilledBuckets(split_candidates, /*build_finished=*/false);

    if (current_block.rows() == 0)
        return;

    bool block_added = false;
    if (parallel_load)
    {
        std::shared_lock load_lock(load_mutex);
        if (hash_join && hash_join->supportParallelJoin() && previous_routing == bucket_routing
            && !(external_join_threshold > 0 && hash_join->getTotalByteCount() * 2 >= external_join_threshold))
        {
            /// Record the rows without a key that are added here as well: a later block that takes the path below
            /// must not mistake a bucket that holds such rows for a bucket of one key.
            if (!hash_join_has_rows_without_keys && hasRightRowsWithoutKeys(current_block))
                hash_join_has_rows_without_keys = true;
            hash_join->addBlockToJoin(current_block, current_block.rows(), context.callerChecksLimits());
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
            resident_logical_bytes = 0;
        }

        /// Another builder may have split the active leaf since this block was scattered.
        {
            std::shared_lock routing_lock(rehash_mutex);
            if (previous_routing->depth(bucket_index) != bucket_routing->depth(bucket_index))
            {
                /// A concurrent split already redistributed this block if the parallel insert succeeded.
                if (block_added)
                    return;
                current_block = scatter_and_flush(current_block, /*collect_candidates=*/false);
                if (!current_block.rows())
                    return;
            }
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
        /// during the resize. Mirrors `SpillingHashJoin::addBlockToJoin`.
        ///
        /// Skip it for an empty bucket or a bucket of one key, as `hasMemoryOverflow` does: a split cannot separate
        /// its existing rows. This applies only when every right row the bucket keeps is in the hash
        /// table, though: rows with a NULL key part or rejected by the `ON` filter are kept too (by `ALL` joins and outer
        /// joins) without a key of their own, and they can still be split. This looks at the rows the bucket actually
        /// holds, not at the key types: a `Nullable` key whose values in this bucket are not NULL can't be split either.
        /// The block joins the bucket either way: it is added below, or carried over by `repartitionCurrentBucket`.
        if (!hash_join_has_rows_without_keys)
            hash_join_has_rows_without_keys = hasRightRowsWithoutKeys(current_block);
        const bool can_split_existing_rows = prev_keys_num > 1 || hash_join_has_rows_without_keys;
        const bool pre_threshold_overflow
            = can_split_existing_rows && external_join_threshold > 0 && pre_total_bytes * 2 >= external_join_threshold;

        if (!block_added && !pre_threshold_overflow)
        {
            hash_join->addBlockToJoin(current_block, current_block.rows(), context.callerChecksLimits());
            block_added = true;
            resident_logical_bytes += current_block.bytes();
            size_t hash_join_total_keys = hash_join->getTotalRowCount();
            size_t hash_join_total_bytes = hash_join->getTotalByteCount();
            if (!hasMemoryOverflow(hash_join_total_keys, hash_join_total_bytes))
            {
                if (table_join->strictness() != JoinStrictness::All)
                    updateBuildAmplification(hash_join_total_bytes, /*before_split=*/false);
                return;
            }
        }

        if (block_added)
            current_block = {};
        /// else: we did not add the block, so we must include it when re-scattering after rehash.

        /// The threshold or the size limits require this split; spill requests of the scheduler come through `spill`.
        repartitionCurrentBucket(prev_keys_num, std::move(current_block), context, /*forced_only=*/false);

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

    /// Also consider the sibling written by the last in-memory split, which may receive no more input.
    std::vector<size_t> candidates(getNumBuckets());
    iota(candidates.data(), candidates.size(), 0uz);
    splitSpilledBuckets(candidates, /*build_finished=*/true);

    std::lock_guard hash_join_lock(hash_join_mutex);
    hash_join->onBuildPhaseFinish();
}

void GraceHashJoin::takeOverJoinBloomFilters()
{
    prepareJoinBloomFilter(leaveBloomFiltersToJoin(*table_join, *right_sample_block, /*decides_from_probed_rows=*/false));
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
    const size_t max_filter_bytes = external_join_threshold ? external_join_threshold / 2 : table_join->sizeLimits().max_bytes;
    join_bloom_filter
        = std::make_unique<GraceJoinBloomFilter>(query_context->getRuntimeFilterLookup(), std::move(candidates), max_filter_bytes);
}
}
