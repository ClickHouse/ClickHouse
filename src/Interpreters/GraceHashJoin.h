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
#include <base/defines.h>

#include <list>
#include <mutex>
#include <optional>

namespace DB
{
class TableJoin;
class HashJoin;
class JoinSpillBudget;
struct StoredBlock;
namespace JoinCommon { struct ShardHash; }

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
    bool hasDelayedBlocks() const override { return true; }

    void onBuildPhaseFinish() override;

    static bool isSupported(const std::shared_ptr<TableJoin> & table_join);

    ISpillable * getSpillable() override { return &spillable; }
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

    /// The join whose blocks this one takes over: they count against the threshold until scattered. Call before the first block.
    void setHandOverSource(std::shared_ptr<HashJoin> join) { hand_over_source = std::move(join); }
    /// Takes over a block of the `setHandOverSource` join, freeing each column once it is scattered.
    void addHandedOverBlock(std::list<StoredBlock> taken, JoinBuildContext context);

private:
    SpillableAdapter<GraceHashJoin> spillable{*this};

    void initBuckets();
    /// Create empty join for in-memory processing.
    InMemoryJoinPtr makeInMemoryJoin(const String & bucket_id, size_t reserve_num = 0);
    /// Replaces `hash_join` with an empty join for bucket `bucket_index`, with no resident rows.
    void startInMemoryJoin(size_t bucket_index, size_t reserve_num = 0);
    /// With a threshold the bucket of the build phase keeps its blocks waiting, so it checks the limits itself: a round runs
    /// before they can be crossed, and `break` stops reading the right side once the bucket reaches them.
    bool bucketChecksLimits() const;

    /// Scatters a right block into the buckets and splits the bucket in memory on overflow. An `owned` block is freed as it is
    /// scattered. `handed_over_bytes` is what `hand_over_source` still counts of the block; it drops to 0 once this join counts it.
    void addBlockToJoinImpl(Block block, JoinBuildContext context, bool owned = false, size_t * handed_over_bytes = nullptr);
    /// Inserts `block` into `hash_join`. Returns whether the join stored it, which it does not for a refused block or one it
    /// drops. `refused` is set when the spill budget refused the block; without it the block goes in whatever its size.
    /// Caller holds `hash_join_mutex`.
    bool addToInMemoryJoin(const Block & block, JoinBuildContext context, bool * refused);
    size_t heldElsewhereBytes() const;

    /// The scatter hash that all rows of `block` share, if they share one and `resident_hash` still needs it. `scattered` is
    /// what the scatter that produced `block` found. Caller holds `hash_join_mutex`.
    std::optional<UInt32> residentHashOf(const Block & block, const JoinCommon::ShardHash & scattered) const;
    /// Records a block with `block_hash` that went into `hash_join`; `stored` says whether the join kept it. Caller holds
    /// `hash_join_mutex`.
    void addResidentRows(std::optional<UInt32> block_hash, bool stored);

    /// Runs the last round of the bucket in memory, see `HashJoin::runRound`.
    void finishBucketBuild();
    /// A round of the bucket in memory, checked while the bucket can still split. Returns whether it fit. A round that throws
    /// fails the join. Caller holds `hash_join_mutex`.
    bool runRound(bool last);
    void throwIfFailed() const;

    /// Split the bucket held in memory in two, half of it onto disk. Caller holds `hash_join_mutex`.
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

    /// Null without `external_join_threshold`. The in-memory joins of the buckets admit their inserts against it.
    std::unique_ptr<JoinSpillBudget> spill_budget;
    std::shared_ptr<HashJoin> hand_over_source;

    Names left_key_names;
    Names right_key_names;

    TemporaryDataOnDiskScopePtr tmp_data;

    Buckets buckets;
    mutable SharedMutex rehash_mutex;

    FileBucket * current_bucket = nullptr;
    /// A bucket crossed the hard cap under `join_overflow_mode = 'break'`: emit it, then stop.
    /// Set from the concurrent build phase (`runRound`) as well as from `onBuildPhaseFinish` and `getDelayedBlocks`.
    std::atomic<bool> stop_after_current_bucket = false;

    mutable std::mutex current_bucket_mutex;

    InMemoryJoinPtr hash_join;
    /// A round of `hash_join` threw. Written under `hash_join_mutex`, the error before the flag. Every insert, round and split
    /// checks it under that mutex.
    std::atomic<bool> failed{false};
    ExecutionStatus failure;
    /// `resident_hash` is set while every row of `hash_join` has that scatter hash: no split can separate them.
    bool has_resident_rows = false;
    std::optional<UInt32> resident_hash;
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
