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

namespace DB
{
struct JoinParameters;
class HashJoin;
class GraceJoinBloomFilter;
struct JoinBloomFilterCandidate;
class QueryJoinSpillBudget;

/**
 * Efficient and highly parallel implementation of external memory JOIN based on HashJoin.
 * Supports most of the JOIN modes, except CROSS and ASOF.
 *
 * The joining algorithm consists of three stages:
 *
 * 1) During the first stage we accumulate blocks of the right table via @addChunk.
 * Each input block is split into multiple buckets based on the hash of the row join keys.
 * The first bucket is added to the in-memory HashJoin, and the remaining buckets are written to disk for further processing.
 * When the size of HashJoin exceeds the limits, we double the number of buckets.
 * There can be multiple threads calling addChunk, just like HashJoin.
 *
 * 2) At the second stage we process left table blocks via @joinChunk.
 * Again, each input block is split into multiple buckets by hash.
 * The first bucket is joined in-memory via HashJoin::joinBlock, and the remaining buckets are written to the disk.
 *
 * 3) When the last thread reading left table block finishes, the last stage begins.
 * Each @DelayedJoinedBlocksTransform calls repeatedly @getDelayedChunks until there are no more unfinished buckets left.
 * Inside @getDelayedChunks we select the next unprocessed bucket, load right table blocks from disk into in-memory HashJoin,
 * And then join them with left table blocks.
 *
 * With `hash_join_layout = 'parallel'`, a bucket can be loaded by several streams of the pipeline instead:
 * @getDelayedBlocksBuild selects the bucket and returns its load as an @IDelayedBlocksBuild. The
 * @DelayedJoinedBlocksWorkerTransform processors do its steps, each reading its own parts of the bucket's right file,
 * and @getDelayedChunks then finishes the bucket. The join starts no threads for it.
 *
 * After joining the left table blocks, we can load non-joined rows from the right table for RIGHT/FULL JOINs.
 * Note that non-joined rows are processed in multiple threads, unlike MergeJoin.
 */
class GraceHashJoin final : public IJoin
{
    class FileBucket;
    class DelayedBlocks;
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
    /// `spill_budget_` is the budget of the `SpillingHashJoin` this join replaces; without it the join makes its own.
    GraceHashJoin(
        size_t initial_num_buckets_,
        size_t max_num_buckets_,
        JoinParametersPtr parameters_,
        SharedHeader left_sample_block_, SharedHeader right_sample_block_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        bool any_take_last_row_,
        size_t external_join_threshold_,
        size_t max_threads_,
        std::shared_ptr<QueryJoinSpillBudget> spill_budget_ = nullptr);

    ~GraceHashJoin() override;

    std::string getName() const override { return "GraceHashJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::GRACE_HASH); }
    const JoinParameters & getParameters() const override { return *parameters; }
    VectorWithMemoryTracking<JoinColumnSource> getResultSources() const override;
    bool anyTakeLastRow() const override { return any_take_last_row; }

    bool addChunk(Chunk chunk, JoinBuildContext context) override;
    JoinResultPtr joinChunk(Chunk chunk) override;

    void setTotals(Chunk chunk) override;
    const std::optional<Chunk> & getTotals() const override;

    size_t getTotalRowCount() const override;
    size_t getTotalByteCount() const override;
    StepAnalysisReport getAnalysisReport() const override;
    bool alwaysReturnsEmptySet() const override;

    bool supportParallelJoin() const override { return true; }
    size_t getMaxBuildThreads() const override { return max_threads; }

    ChunksStreamPtr getNonJoinedChunks(UInt64 max_block_size) const override;

    /// Open iterator over joined chunks.
    /// Must be called after all @joinChunk calls.
    ChunksStreamPtr getDelayedChunks() override;
    /// Selects the next bucket and returns the load of its right side for `num_streams` streams to do together,
    /// or nullptr when `getDelayedChunks` loads the bucket itself.
    DelayedBlocksBuildPtr getDelayedBlocksBuild(size_t num_streams) override;
    bool hasDelayedBlocks() const override { return true; }

    void onBuildPhaseFinish() override;

    void takeOverJoinBloomFilters() override;
    /// Call before the first right block, including blocks replayed during a spill.
    void prepareJoinBloomFilter(VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates);

    static bool isSupported(const JoinSpec & spec);

    ISpillable * getSpillable() override { return &spillable; }
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

private:
    SpillableAdapter<GraceHashJoin> spillable{*this};

    void initBuckets();
    /// Create empty join for in-memory processing; two-level for `parallel_streams` > 0 build streams.
    InMemoryJoinPtr makeInMemoryJoin(const String & bucket_id, size_t reserve_num = 0, size_t parallel_streams = 0);

    /// Add right table block to the @join. Calls @rehash on overflow.
    /// `block` has the layout of the saved sample of the in-memory join (`prepareRightBlock`).
    void addBlockToJoinImpl(Block block, JoinBuildContext context, bool parallel_load = false);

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

    /// Split the bucket held in memory in two, half of it onto disk. Caller holds `hash_join_mutex`, and `load_mutex` during a parallel load.
    void repartitionCurrentBucket(size_t prev_keys_num, Block leftover, JoinBuildContext context);
    bool canForceRepartition() const;
    /// The share of the query's spill budget the bucket may keep now, or 0. Caller holds `hash_join_mutex`.
    size_t shareForSplit();

    /// Check that join satisfies limits on rows/bytes in parameters.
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

    /// Perform some bookkeeping after all calls to @joinChunk.
    void startReadingDelayedBlocks();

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
    JoinParametersPtr parameters;
    SharedHeader left_sample_block;
    SharedHeader right_sample_block;
    bool any_take_last_row;
    const size_t initial_num_buckets;
    const size_t max_num_buckets;
    const size_t external_join_threshold;
    const size_t max_threads;

    /// The keys of the clause: positions in a left block, and in a right block with the layout of `hash_join_sample_block`.
    VectorWithMemoryTracking<size_t> left_key_positions;
    VectorWithMemoryTracking<size_t> right_key_positions;
    /// The `ON` filter of the right side in a right block with the layout of `hash_join_sample_block`.
    std::optional<size_t> right_condition_position;
    /// Every right row is in the hash table: no right key part is `Nullable` and the right side has no `ON` filter.
    bool all_right_rows_have_keys = false;

    TemporaryDataOnDiskScopePtr tmp_data;

    Buckets buckets;
    mutable SharedMutex rehash_mutex;

    FileBucket * current_bucket = nullptr;
    /// A bucket crossed the hard cap under `join_overflow_mode = 'break'`: emit it, then stop.
    /// Set from the concurrent build phase (`addChunk`) as well as from `getDelayedChunks`.
    std::atomic<bool> stop_after_current_bucket = false;

    mutable std::mutex current_bucket_mutex;

    /// `startNextBucket` has selected a bucket that `getDelayedChunks` has not finished yet, and the load of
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
    /// The position in the right header of each column of `hash_join_sample_block`.
    VectorWithMemoryTracking<size_t> hash_join_sample_positions;
    mutable std::mutex hash_join_mutex;
    /// Taken shared by the inserts of a bucket that several streams load together, and
    /// exclusively, before hash_join_mutex, by whatever splits the bucket meanwhile.
    SharedMutex load_mutex;

    std::shared_ptr<QueryJoinSpillBudget> spill_budget;
    /// A split decided by the share alone waits until the bucket has doubled since its previous split, so a bucket
    /// that a split cannot divide (one key) is not split again at every block. Guarded by `hash_join_mutex`.
    size_t min_bytes_for_share_split = 0;

    /// What the buckets built and already released held, for the `max_rows_in_join` /
    /// `max_bytes_in_join` check. The bucket in memory right now is added on top, see `checkSizeLimits`.
    std::atomic<size_t> accounted_right_rows = 0;
    std::atomic<size_t> accounted_right_bytes = 0;

    GraceHashJoinStats stats;

    mutable std::mutex totals_mutex;
};

}
