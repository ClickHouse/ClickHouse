#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/HashJoin/HashJoin.h>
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

#include <exception>
#include <limits>
#include <mutex>
#include <optional>

namespace DB
{
class TableJoin;
class GraceJoinBloomFilter;
struct JoinBloomFilterCandidate;

/**
 * Efficient and highly parallel implementation of external memory JOIN based on HashJoin.
 * Supports most of the JOIN modes, except CROSS and ASOF.
 *
 * The joining algorithm consists of three stages:
 *
 * 1) During the first stage we accumulate blocks of the right table via @addBlockToJoin.
 * Each input block is split into multiple buckets based on the hash of the row join keys.
 * The first bucket is added to the in-memory HashJoin, and the remaining buckets are written to disk for further processing.
 * When the size of HashJoin exceeds the limits, we double the number of buckets.
 * There can be multiple threads calling addBlockToJoin, just like HashJoin.
 *
 * 2) At the second stage we process left table blocks via @joinBlock.
 * Again, each input block is split into multiple buckets by hash.
 * The first bucket is joined in-memory via HashJoin::joinBlock, and the remaining buckets are written to the disk.
 *
 * 3) When the last thread reading left table block finishes, the last stage begins.
 * Each @DelayedJoinedBlocksTransform calls repeatedly @getDelayedBlocks until there are no more unfinished buckets left.
 * Inside @getDelayedBlocks we select the next unprocessed bucket, load right table blocks from disk into in-memory HashJoin,
 * And then join them with left table blocks.
 *
 * With `hash_join_layout = 'parallel'`, a bucket can be loaded by several streams of the pipeline instead:
 * @getDelayedBlocksBuild selects the bucket and returns its load as an @IDelayedBlocksBuild. The
 * @DelayedJoinedBlocksWorkerTransform processors do its steps, each reading its own parts of the bucket's right file.
 * They then run the build steps of the last round of the bucket, and @getDelayedBlocks finishes the bucket. The join starts
 * no threads for it.
 *
 * After joining the left table blocks, we can load non-joined rows from the right table for RIGHT/FULL JOINs.
 * Note that non-joined rows are processed in multiple threads, unlike MergeJoin.
 */
class GraceHashJoin final : public IJoin
{
    class FileBucket;
    class DelayedBlocks;
    class BucketLoad;
    class BucketBuildStep;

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

    /// `external_join_threshold_` comes from `max_bytes_before_external_join` (or the ratio): a bucket splits before its in-memory
    /// join would go over the spill budget of this threshold, unless no split can make room or the bucket count is at
    /// `grace_hash_join_max_buckets`. Only legacy mode passes 0. Without `spill_budget_`, a threshold makes a budget of its own.
    GraceHashJoin(
        size_t initial_num_buckets_,
        size_t max_num_buckets_,
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader left_sample_block_, SharedHeader right_sample_block_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        bool any_take_last_row_,
        size_t external_join_threshold_,
        size_t max_threads_,
        JoinSpillBudgetPtr spill_budget_ = nullptr);

    ~GraceHashJoin() override;

    std::string getName() const override { return "GraceHashJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::GRACE_HASH); }
    const TableJoin & getTableJoin() const override { return *table_join; }
    bool anyTakeLastRow() const override { return any_take_last_row; }

    void initialize(const Block & sample_block) override;

    bool addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context) override;
    void checkTypesOfKeys(const Block & block) const override;
    JoinResultPtr joinBlock(Block block) override;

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
    /// Selects the next bucket and returns the load of its right side for `num_streams` streams to do together,
    /// or nullptr when `getDelayedBlocks` loads the bucket itself. Asked again after that load, returns the build steps
    /// of the bucket's last round, and nullptr once the bucket is built.
    DelayedBlocksBuildPtr getDelayedBlocksBuild(size_t num_streams) override;
    bool hasDelayedBlocks() const override { return true; }

    /// Runs the rounds of the current bucket in memory and seals it for probing.
    void onBuildPhaseFinish() override;

    void takeOverJoinBloomFilters() override;
    /// Call before the first right block, including blocks replayed during a spill.
    void prepareJoinBloomFilter(VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates);

    static bool isSupported(const std::shared_ptr<TableJoin> & table_join);

    ISpillable * getSpillable() override { return &spillable; }
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

    /// Scatters a block taken from the `HashJoin` of `SpillingHashJoin`, releasing its budget charge right before storing
    /// bucket 0's share. Like `addBlockToJoin`, adds its keys to the join Bloom filter.
    void addTakenBlock(HashJoin::TakenStoredBlock taken_block, JoinBuildContext context);

private:
    SpillableAdapter<GraceHashJoin> spillable{*this};

    void initBuckets();
    /// Create empty join for in-memory processing; two-level for `parallel_streams` > 0 build streams.
    InMemoryJoinPtr makeInMemoryJoin(const String & bucket_id, size_t parallel_streams = 0);
    /// Replaces `hash_join` with an empty join for bucket `bucket_index`.
    void startInMemoryJoin(size_t bucket_index, size_t parallel_streams = 0);

    /// Where a right block comes from: the right side of the query or a block that `SpillingHashJoin` hands over, or the right
    /// file of `current_bucket`, read by one stream or by one of the streams that load the bucket together.
    enum class RightBlockSource : uint8_t
    {
        Input,
        BucketFile,
        ParallelBucketFile,
    };

    /// Scatters a right block into the buckets and splits the bucket in memory on overflow.
    void addBlockToJoinImpl(
        Block block,
        JoinBuildContext context,
        RightBlockSource source = RightBlockSource::Input,
        scope_guard previous_charge = {});

    /// Bucket 0 checks the limits at the end of each of its rounds, see `HashJoin::closeRound`. A bucket loaded
    /// after the probe is kept whole, and `beginNextBucketBuildStep` checks the limits when it seals the bucket. In legacy mode
    /// the limits spill instead.
    bool bucketChecksLimits() const;
    /// Adds `block` to `hash_join`. Returns whether the join refused it. Caller holds `hash_join_mutex`.
    bool addToInMemoryJoin(const Block & block, JoinBuildContext context, HashJoin::CheckBlock check_block);

    /// A part of a bucket's right file: whole blocks in [position, end), or up to the end of the file when end is 0.
    struct RightPart
    {
        size_t position = 0;
        size_t end = 0;
        size_t num_blocks = 0;
    };

    /// Moves `current_bucket` to the next bucket that has data and makes its empty in-memory join. When up to
    /// `num_streams` streams can load the bucket together, also makes `bucket_load` for them. Returns false when
    /// no bucket is left. Caller holds `current_bucket_mutex`.
    bool startNextBucket(size_t num_streams);

    /// Begins the next build step of the rounds that `onBuildPhaseFinish` runs, or seals the bucket after the last one. Returns how
    /// many streams can call `runBucketBuildStep` next, or 0 once the bucket is sealed.
    size_t beginNextBucketBuildStep();
    void runBucketBuildStep(size_t stream);
    /// Saves the current exception, unless one is saved already, for `throwIfFailed` to throw. Caller holds `hash_join_mutex`.
    /// It does not allocate, so a failure at the memory limit is saved as well.
    void recordFailureFromCurrentException() noexcept;
    void throwIfFailed() const;

    /// Split the bucket held in memory in two, half of it onto disk. `leftover` has not entered the table yet. Caller holds
    /// `hash_join_mutex`, and `load_mutex` during a parallel load.
    void repartitionCurrentBucket(Block leftover, JoinBuildContext context);
    struct SplitPlan
    {
        HashJoin::SpillCheck check = HashJoin::SpillCheck::CountOnly;
        size_t freed = 0;
    };
    /// The spill check that lets `hash_join` refuse rows so that the bucket splits, `CountOnly` when it must not split, and
    /// what a split frees net of the write buffers of its new files. Under `hash_join_mutex` or, during a parallel load,
    /// `load_mutex`.
    SplitPlan planSplit() const;
    size_t spillableBytes() const;
    /// `destination` is `JoinCommon::singleScatterBucket` of `block`, if its scatter found it.
    void noteBucketBlock(const Block & block, const std::optional<size_t> * destination = nullptr);
    /// Whether `noteBucketBlock` still reads the destination of a block, with `num_buckets` buckets.
    bool tracksDestination(size_t num_buckets) const;

    /// Whether the bucket in memory must split: a split can separate its rows and helps, and the spill budget is exhausted or,
    /// in legacy mode, the size limits are crossed.
    bool hasMemoryOverflow() const;

    /// Add bucket_count new buckets
    /// Throws if a bucket creation fails
    void addBuckets(size_t bucket_count);

    /// Increase number of buckets to match desired_size.
    /// Called when HashJoin in-memory table for one bucket exceeds the limits.
    ///
    /// NB: after @rehashBuckets there may be rows that are written to the buckets that they do not belong to.
    /// It is fine; these rows will be written to the corresponding buckets during the third stage.
    Buckets rehashBuckets();

    /// `max_rows_in_join` / `max_bytes_in_join` as a hard cap on the whole right side. False means
    /// `join_overflow_mode = 'break'`; it throws for `'throw'`.
    bool checkSizeLimits() const;

    size_t getNumBuckets() const;
    Buckets getCurrentBuckets() const;

    GraceHashJoinStats collectStats() const;

    LoggerPtr log;
    std::shared_ptr<TableJoin> table_join;
    SharedHeader left_sample_block;
    SharedHeader right_sample_block;
    Block output_sample_block;
    bool any_take_last_row;
    /// `initial_num_buckets_` clamped to `[1, max_num_buckets]` and rounded up to a power of two.
    const size_t initial_num_buckets;
    const size_t max_num_buckets;
    const size_t external_join_threshold;
    const size_t max_threads;

    /// Null without `external_join_threshold`. Shared with `SpillingHashJoin` on switch.
    JoinSpillBudgetPtr spill_budget;

    Names left_key_names;
    Names right_key_names;

    TemporaryDataOnDiskScopePtr tmp_data;

    Buckets buckets;
    mutable SharedMutex rehash_mutex;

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
    /// `HashJoin::getEmptyJoinBytes` of `hash_join` before its first row. Written with `hash_join`.
    size_t empty_join_bytes = 0;
    /// The bucket that every row of `hash_join` reaches after all allowed doublings. Two different keys can share one.
    /// Parallel loaders update this under a shared `load_mutex`. A stale read can only delay a split.
    static constexpr UInt64 no_destination = std::numeric_limits<UInt64>::max();
    static constexpr UInt64 mixed_destinations = no_destination - 1;
    std::atomic<UInt64> bucket_destination{no_destination};
    std::atomic<size_t> split_scratch{0};
    /// True once the current bucket's `HashJoin` is sealed for probing, forbidding mid-probe repartition. Under `hash_join_mutex`.
    bool bucket_sealed = false;
    /// A round or a split on `hash_join` threw. Written under `hash_join_mutex`, the error before the flag.
    std::atomic<bool> failed{false};
    std::exception_ptr failure;
    /// Whether a build step of the last round of `hash_join` is open: no split runs until it closes. Under `hash_join_mutex`.
    bool bucket_build_step_open = false;
    /// The right file header survives replacement of the in-memory join.
    SharedHeader hash_join_sample_block;
    mutable std::mutex hash_join_mutex;
    /// Taken shared by the inserts of a bucket that several streams load together, and
    /// exclusively, before hash_join_mutex, by whatever splits the bucket meanwhile.
    SharedMutex load_mutex;

    /// What the buckets built and already released held, for the `max_rows_in_join` /
    /// `max_bytes_in_join` check. The bucket in memory right now is added on top, see `checkSizeLimits`.
    std::atomic<size_t> accounted_right_rows = 0;
    std::atomic<size_t> accounted_right_bytes = 0;

    GraceHashJoinStats stats;
};

}
