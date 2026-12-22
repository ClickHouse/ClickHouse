#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/SpillableAdapter.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

#include <Core/Block.h>
#include <Core/Block_fwd.h>

#include <Common/MultiVersion.h>
#include <Common/SharedMutex.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>

#include <mutex>
#include <span>

namespace DB
{
class TableJoin;
class HashJoin;
class GraceJoinBloomFilter;
struct JoinBloomFilterCandidate;

/**
 * External-memory `JOIN` based on `HashJoin`, with parallel build and probe streams.
 * Supports most `JOIN` modes, except `CROSS` and `ASOF`.
 *
 * The joining algorithm consists of three stages:
 *
 * 1) During the first stage we accumulate blocks of the right table via `addBlockToJoin`.
 * Each input block is split into multiple buckets based on the hash of the row join keys.
 * The first bucket is added to the in-memory `HashJoin`, and the remaining buckets are written to disk.
 * A bucket that reaches the spill threshold splits locally using its next hash bit.
 * The in-memory bucket is rebuilt immediately. A spilled bucket splits only if both values of the next bit were observed.
 * It retains its old files and routes new rows to its children.
 * A spilled bucket has no hash table yet, so its size is estimated from its logical bytes, scaled by the ratio of
 * hash-table memory to logical bytes measured on the in-memory bucket.
 * There can be multiple threads calling `addBlockToJoin`, just like `HashJoin`.
 *
 * 2) At the second stage we process left table blocks via `joinBlock`.
 * Again, each input block is split into multiple buckets by hash.
 * The first bucket is joined in-memory via `HashJoin::joinBlock`, and the remaining buckets are written to disk.
 *
 * 3) When the last thread reading left table block finishes, the last stage begins.
 * `DelayedJoinedBlocksTransform` calls `getDelayedBlocks` until there are no unfinished buckets left.
 * Historical files are redistributed through the partition tree as they are read.
 * Right-side files inherited from ancestors are read before newer files, then the leaf is joined with its left-side blocks.
 *
 * `getDelayedBlocksBuild` selects the bucket, the pipeline loads its right side one block per step, and `getDelayedBlocks`
 * finishes it after the load. Between the steps, the memory scheduler can split the bucket through
 * `getDelayedBuildSpillable`. With `hash_join_layout = 'parallel'`, pipeline streams can load the parts of each right-side
 * file together. If the bucket spans several files, each file finishes before workers start the next one.
 *
 * After joining the left table blocks, we emit unmatched right-side rows for `RIGHT` and `FULL JOIN`.
 * Note that non-joined rows are processed in multiple threads, unlike `MergeJoin`.
 */
class GraceHashJoin final : public IJoin
{
    class FileBucket;
    class DelayedBlocks;
    class BucketRouting;
    class BucketLoad;

    using InMemoryJoinPtr = std::shared_ptr<HashJoin>;

    struct GraceHashJoinStats
    {
        size_t right_rows = 0;
        size_t unique_keys = 0;
        size_t peak_in_memory_bytes = 0;
        size_t num_rehashes = 0;
        size_t num_buckets = 0;
        size_t left_spilled_compressed_bytes = 0;
        size_t right_spilled_compressed_bytes = 0;

        UInt64 left_rows_total = 0;
        MatchedRowsAccumulator matched_left;
        MatchedRowsAccumulator matched_right;

        void foldIn(const HashJoin & in_memory_join);
    };

public:
    using BucketPtr = std::shared_ptr<FileBucket>;
    using Buckets = std::vector<BucketPtr>;

    /// `external_join_threshold_` comes from `max_bytes_before_external_join` (or the ratio): we rehash the
    /// buckets once the in-memory table reaches half of it. Only legacy mode passes 0.
    GraceHashJoin(
        size_t initial_num_buckets_,
        size_t max_num_buckets_,
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader left_sample_block_, SharedHeader right_sample_block_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        bool any_take_last_row_,
        size_t external_join_threshold_,
        size_t max_threads_);

    ~GraceHashJoin() override;

    std::string getName() const override { return "GraceHashJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::GRACE_HASH); }
    const TableJoin & getTableJoin() const override { return *table_join; }
    bool anyTakeLastRow() const override { return any_take_last_row; }

    void initialize(const Block & sample_block) override;

    bool addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context) override;
    void checkTypesOfKeys(const Block & block) const override;
    JoinResultPtr joinBlock(Block block) override;

    void setTotals(const Block & block) override;
    const Block & getTotals() const override;

    size_t getTotalRowCount() const override;
    size_t getTotalByteCount() const override;
    StepAnalysisReport getAnalysisReport() const override;
    bool alwaysReturnsEmptySet() const override;

    bool supportParallelJoin() const override { return true; }
    size_t getMaxBuildThreads() const override { return max_threads; }

    IBlocksStreamPtr
    getNonJoinedBlocks(const Block & left_sample_block_, const Block & result_sample_block_, UInt64 max_block_size) const override;

    /// Open iterator over joined blocks.
    /// Must be called after all @joinBlock calls.
    IBlocksStreamPtr getDelayedBlocks() override;
    /// Selects the next bucket and returns the load of its right side, one block per step, for up to `num_streams`
    /// streams to do together. Returns nullptr when the bucket has no right rows or no bucket is left.
    DelayedBlocksBuildPtr getDelayedBlocksBuild(size_t num_streams) override;
    bool hasDelayedBlocks() const override { return true; }

    void onBuildPhaseFinish() override;

    void takeOverJoinBloomFilters() override;
    /// Call before the first right block, including blocks replayed during a spill.
    void prepareJoinBloomFilter(VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates);

    static bool isSupported(const std::shared_ptr<TableJoin> & table_join);

    ISpillable * getSpillable() override { return &spillable; }
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

    ISpillable * getDelayedBuildSpillable() override { return &delayed_build_spillable; }
    /// The same as `getMemoryStats` and `spill`, but only while steps of `getDelayedBlocksBuild` load the bucket.
    ProcessorMemoryStats getDelayedBuildMemoryStats() const;
    size_t spillDelayedBuild(size_t at_least_bytes);

private:
    SpillableAdapter<GraceHashJoin> spillable{*this};
    SpillableMemberAdapter<GraceHashJoin, &GraceHashJoin::getDelayedBuildMemoryStats, &GraceHashJoin::spillDelayedBuild>
        delayed_build_spillable{*this};

    ProcessorMemoryStats getMemoryStatsLocked() const TSA_REQUIRES(hash_join_mutex);
    size_t spillLocked(size_t at_least_bytes) TSA_REQUIRES(hash_join_mutex);

    void initBuckets();
    /// Create empty join for in-memory processing; two-level for `parallel_streams` > 0 build streams.
    InMemoryJoinPtr makeInMemoryJoin(const String & bucket_id, size_t reserve_num = 0, size_t parallel_streams = 0);

    /// Add a right-side block, splitting the active bucket on overflow.
    void addBlockToJoinImpl(Block block, JoinBuildContext context, bool parallel_load = false);

    /// A part of a bucket's right file: whole blocks in [position, end), or up to the end of the file when end is 0.
    struct RightPart
    {
        /// Zero is the inherited prefix; direct files are numbered from one in write order.
        size_t file_index = 0;
        size_t position = 0;
        size_t end = 0;
        size_t num_blocks = 0;
    };

    /// Moves `current_bucket` to the next bucket that has data and makes its empty in-memory join. When the bucket
    /// has right rows, also makes `bucket_load` for up to `num_streams` streams, or for one stream when they cannot
    /// load the bucket together. Returns false when no bucket is left. Caller holds `current_bucket_mutex`.
    bool startNextBucket(size_t num_streams);

    /// Split the bucket held in memory in two, half of it onto disk. During a parallel load the caller also holds `load_mutex`.
    /// A scheduler-only split is skipped if no leaf is left or the stop latched, so `spill` frees nothing.
    void repartitionCurrentBucket(size_t prev_keys_num, Block leftover, JoinBuildContext context, bool forced_only)
        TSA_REQUIRES(hash_join_mutex);
    bool canForceRepartition() const TSA_REQUIRES(hash_join_mutex);

    /// Whether the in-memory bucket reached the spill threshold, or the size limits in legacy mode. Spill requests of
    /// the memory scheduler come through `spill`.
    bool hasMemoryOverflow(size_t total_rows, size_t total_bytes) const;

    /// Add bucket_count new buckets
    /// Throws if a bucket creation fails
    void addBuckets(size_t bucket_count);

    /// Caller holds `rehash_mutex` exclusively. Each split adds one leaf.
    BucketPtr splitBucket(size_t bucket_index, bool spilled);
    bool canSplitBucket(size_t bucket_index) const;
    /// Consider each candidate once, using observations at its current depth.
    void splitSpilledBuckets(const std::vector<size_t> & candidates, bool build_finished);
    /// `rows` and `logical_bytes` (`Block::bytes`) are the planned size of a leaf, including its inherited estimate.
    /// The bytes are compared as the estimated hash-table size.
    bool hasSpilledBucketOverflow(size_t rows, size_t logical_bytes) const;
    /// Estimated memory of a hash table built from `logical_bytes`, see `build_amplification`.
    size_t estimateBuildBytes(size_t logical_bytes) const;
    /// Number of keys to reserve in the hash table of a spilled bucket that is about to be loaded. `prev_keys` is the
    /// key count of the table that was in memory before it.
    size_t delayedBucketReserve(size_t prev_keys, const FileBucket & bucket) const;
    /// Measure growth at a split, or discount duplicate input that the resident table did not retain.
    void updateBuildAmplification(size_t build_bytes, bool before_split) TSA_REQUIRES(hash_join_mutex);

    /// `max_rows_in_join` / `max_bytes_in_join` as a hard cap on the whole right side. False means
    /// `join_overflow_mode = 'break'`; it throws for `'throw'`.
    bool checkSizeLimits() const;

    size_t getNumBuckets() const;
    Buckets getCurrentBuckets() const;

    GraceHashJoinStats collectStats() const;

    /// Structure block to store in the HashJoin according to sample_block.
    Block prepareRightBlock(const Block & block);

    /// Whether some row of a right block does not go to the hash table: a key part is NULL or the `ON` filter rejects it.
    bool hasRightRowsWithoutKeys(const Block & block) const;

    LoggerPtr log;
    std::shared_ptr<TableJoin> table_join;
    SharedHeader left_sample_block;
    SharedHeader right_sample_block;
    Block output_sample_block;
    bool any_take_last_row;
    const size_t initial_num_buckets;
    const size_t max_num_buckets;
    const size_t external_join_threshold;
    const size_t max_threads;

    Names left_key_names;
    Names right_key_names;
    /// Every right row is in the hash table: no right key part is `Nullable` and the right side has no `ON` filter.
    bool all_right_rows_have_keys = false;

    TemporaryDataOnDiskScopePtr tmp_data;

    Buckets buckets;
    std::shared_ptr<const BucketRouting> bucket_routing;
    mutable SharedMutex rehash_mutex;
    /// During delayed loading, redistributed right rows precede a child's own input.
    bool reading_delayed_buckets = false;

    FileBucket * current_bucket = nullptr;
    /// A bucket crossed the hard cap under `join_overflow_mode = 'break'`: emit it, then stop.
    /// Set from the concurrent build phase (`addBlockToJoin`) as well as from `getDelayedBlocks`.
    std::atomic<bool> stop_after_current_bucket = false;

    mutable std::mutex current_bucket_mutex;

    /// `startNextBucket` has selected a bucket that `getDelayedBlocks` has not finished yet, and the load of
    /// that bucket when several streams do it together. Guarded by `current_bucket_mutex`.
    bool bucket_started = false;
    std::shared_ptr<BucketLoad> bucket_load;

    std::unique_ptr<GraceJoinBloomFilter> join_bloom_filter;

    InMemoryJoinPtr hash_join;
    /// The bucket in `hash_join` holds a row that is not in its hash table, see `hasRightRowsWithoutKeys`.
    /// Atomic, because the streams that load a bucket together set it while they hold `load_mutex` only shared.
    /// Whatever decides on a split reads it under `hash_join_mutex`, with `load_mutex` held exclusively during such
    /// a load, so it sees every row added before.
    std::atomic<bool> hash_join_has_rows_without_keys = false;
    Block hash_join_sample_block;
    /// `HashJoin::getTotalByteCount` of an empty unreserved join, measured once in the constructor.
    size_t empty_build_bytes = 0;
    /// `HashJoin::getMaxReservedBytesPerKey`, measured once in the constructor: every bucket has the same key type.
    size_t max_reserved_bytes_per_key = 0;
    mutable std::mutex hash_join_mutex;
    /// Taken shared by the inserts of a bucket that several streams load together, and
    /// exclusively, before hash_join_mutex, by whatever splits the bucket meanwhile.
    SharedMutex load_mutex;
    /// The steps of `bucket_load` are loading the bucket for the caller of `getDelayedBlocksBuild`, so that
    /// `delayed_build_spillable` can split it. Closed before the bucket's hash table is finished and joined.
    bool delayed_build_spill_window TSA_GUARDED_BY(hash_join_mutex) = false;

    /// `Block::bytes` of the right-side blocks offered to `hash_join`, including blocks it discards.
    size_t resident_logical_bytes TSA_GUARDED_BY(hash_join_mutex) = 0;
    /// Hash-table memory above `empty_build_bytes` per logical byte offered to the resident bucket.
    /// Initially 1; it can fall below 1 when duplicate-only blocks are discarded. Written under
    /// `hash_join_mutex`, read without it.
    std::atomic<double> build_amplification = 1.0;
    /// True once the resident bucket gave a sample large enough for `build_amplification`. Until then a join
    /// that discards duplicate input has no estimate for a spilled bucket. Same access rule as `build_amplification`.
    std::atomic<bool> build_amplification_calibrated = false;

    /// What the buckets built and already released held, for the `max_rows_in_join` /
    /// `max_bytes_in_join` check. The bucket in memory right now is added on top, see `checkSizeLimits`.
    std::atomic<size_t> accounted_right_rows = 0;
    std::atomic<size_t> accounted_right_bytes = 0;

    GraceHashJoinStats stats;

    mutable std::mutex totals_mutex;
};

}
