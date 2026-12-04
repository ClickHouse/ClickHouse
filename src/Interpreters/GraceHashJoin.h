#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinSpillBudget.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Processors/SpillableAdapter.h>

#include <Core/Block.h>
#include <Core/Block_fwd.h>

#include <Common/MultiVersion.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>

#include <atomic>
#include <limits>
#include <list>
#include <mutex>
#include <optional>

namespace DB
{
class TableJoin;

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
 * After joining the left table blocks, we can load non-joined rows from the right table for RIGHT/FULL JOINs.
 * Note that non-joined rows are processed in multiple threads, unlike MergeJoin.
 */
class GraceHashJoin final : public IJoin
{
    class FileBucket;
    class DelayedBlocks;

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
    /// buckets before the in-memory table would reach it, unless a split cannot separate its rows. Only legacy mode passes 0.
    GraceHashJoin(
        size_t initial_num_buckets_,
        size_t max_num_buckets_,
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader left_sample_block_,
        SharedHeader right_sample_block_,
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
    bool hasDelayedBlocks() const override { return true; }

    void onBuildPhaseFinish() override;
    bool hasBuildWaves() const override { return spill_budget != nullptr; }
    size_t beginNextBuildWave() override;
    void runBuildWave(size_t stream) override;
    void cancelBuildWaves() override;

    static bool isSupported(const std::shared_ptr<TableJoin> & table_join);

    ISpillable * getSpillable() override { return &spillable; }
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

    /// Scatters a popped block from `SpillingHashJoin`, releasing its budget share right before inserting bucket 0's slice.
    void addHandedOverBlock(HashJoin::PoppedStoredBlock popped, JoinBuildContext context);

private:
    SpillableAdapter<GraceHashJoin> spillable{*this};

    void initBuckets();
    /// Create empty join for in-memory processing; two-level for `parallel_streams` > 0 build streams.
    InMemoryJoinPtr makeInMemoryJoin(const String & bucket_id, size_t reserve_num = 0, size_t parallel_streams = 0);
    /// Replaces `hash_join` with an empty join for bucket `bucket_index`, with no resident rows.
    void startInMemoryJoin(size_t bucket_index, size_t reserve_num = 0, size_t parallel_streams = 0);
    /// With a threshold the bucket of the build phase keeps its blocks waiting, so it checks the limits itself: a round runs
    /// before they can be crossed, and `break` stops reading the right side once the bucket reaches them.
    bool bucketChecksLimits() const;

    /// Scatters a right block into the buckets and splits the bucket in memory on overflow.
    /// `popped` releases its budget share under `hash_join_mutex` once the disk buckets are flushed.
    /// `parallel_load` is set by the threads of `loadBucketInParallel`.
    void
    addBlockToJoinImpl(Block block, JoinBuildContext context, HashJoin::PoppedStoredBlock * popped = nullptr, bool parallel_load = false);

    /// A part of a bucket's right file: whole blocks in [position, end), or up to the end of the file when end is 0.
    struct RightPart
    {
        size_t position = 0;
        size_t end = 0;
        size_t num_blocks = 0;
    };

    /// Loads the current bucket's right file on `threads` threads, each reading its own parts. Returns the rows read.
    size_t loadBucketInParallel(const VectorWithMemoryTracking<RightPart> & parts, size_t threads);
    /// Inserts `block` into `hash_join`. Returns whether the join stored it. Caller holds `hash_join_mutex`.
    bool addToInMemoryJoin(const Block & block, JoinBuildContext context, bool checked, bool & refused);

    /// The scatter hash that all rows of `block` share, if they share one and `resident_hash` still needs it.
    std::optional<UInt32> residentHashOf(const Block & block) const;
    /// Records a block with `block_hash` that went into `hash_join`; `stored` says whether the join kept it. The threads of a
    /// parallel load call it concurrently.
    void addResidentRows(std::optional<UInt32> block_hash, bool stored);
    /// Whether a split can separate the rows of `hash_join`.
    bool residentRowsCanSplit() const;

    /// Completes pending build waves synchronously for delayed buckets and direct non-pipeline callers.
    void finishWavesInline();
    /// Records the active exception under `hash_join_mutex` so subsequent calls fail deterministically.
    void recordFailureFromCurrentException();
    void throwIfFailed() const;

    /// Split the bucket held in memory in two, half of it onto disk. Caller holds `hash_join_mutex`, and `load_mutex` during a parallel load.
    void repartitionCurrentBucket(Block leftover, JoinBuildContext context);
    bool canForceRepartition() const;

    /// Whether the bucket in memory must split: the spill budget is exhausted, or in legacy mode the size limits are crossed.
    /// Caller holds `hash_join_mutex`.
    bool hasMemoryOverflow(size_t total_rows, size_t total_bytes) const;

    /// Add bucket_count new buckets
    /// Throws if a bucket creation fails
    void addBuckets(size_t bucket_count);

    /// Increase number of buckets to match desired_size.
    /// Called when HashJoin in-memory table for one bucket exceeds the limits.
    ///
    /// NB: after @rehashBuckets there may be rows that are written to the buckets that they do not belong to.
    /// It is fine; these rows will be written to the corresponding buckets during the third stage.
    Buckets rehashBuckets();

    /// Perform some bookkeeping after all calls to @joinBlock.
    void startReadingDelayedBlocks();

    /// `max_rows_in_join` / `max_bytes_in_join` as a hard cap on the whole right side. False means
    /// `join_overflow_mode = 'break'`; it throws for `'throw'`.
    bool checkSizeLimits() const;

    size_t getNumBuckets() const;
    Buckets getCurrentBuckets() const;

    GraceHashJoinStats collectStats() const;

    /// Structure block to store in the HashJoin according to sample_block.
    Block prepareRightBlock(const Block & block);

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

    /// Null without `external_join_threshold`. Shared with `SpillingHashJoin` on switch.
    JoinSpillBudgetPtr spill_budget;

    Names left_key_names;
    Names right_key_names;

    TemporaryDataOnDiskScopePtr tmp_data;

    Buckets buckets;
    mutable SharedMutex rehash_mutex;

    FileBucket * current_bucket = nullptr;
    /// A bucket crossed the hard cap under `join_overflow_mode = 'break'`: emit it, then stop.
    std::atomic<bool> stop_after_current_bucket = false;

    mutable std::mutex current_bucket_mutex;

    InMemoryJoinPtr hash_join;
    /// Lock order when combined: `load_mutex` -> `wave_mutex` -> `hash_join_mutex`.
    SharedMutex load_mutex;
    std::unique_ptr<ThreadPool> load_pool;
    SharedMutex wave_mutex;
    std::atomic<bool> wave_pending{false};
    std::atomic<bool> wave_running{false};
    /// True once the current bucket's `HashJoin` is sealed for probing, forbidding mid-probe repartition.
    std::atomic<bool> bucket_sealed{false};
    /// A build wave or repartition on `hash_join` threw. Written under `hash_join_mutex`, the error before the flag.
    std::atomic<bool> failed{false};
    ExecutionStatus failure;
    /// The scatter hash that every row of `hash_join` has, so that no split can separate them: `no_resident_rows` while it is
    /// empty, `mixed_resident_hashes` once it holds rows of two hashes.
    static constexpr UInt64 no_resident_rows = std::numeric_limits<UInt64>::max();
    static constexpr UInt64 mixed_resident_hashes = no_resident_rows - 1;
    std::atomic<UInt64> resident_hash{no_resident_rows};
    Block hash_join_sample_block;
    mutable std::mutex hash_join_mutex;

    /// What the buckets built and already released held, for the `max_rows_in_join` /
    /// `max_bytes_in_join` check. The bucket in memory right now is added on top, see `checkSizeLimits`.
    std::atomic<size_t> accounted_right_rows = 0;
    std::atomic<size_t> accounted_right_bytes = 0;

    GraceHashJoinStats stats;

    mutable std::mutex totals_mutex;
};

}
