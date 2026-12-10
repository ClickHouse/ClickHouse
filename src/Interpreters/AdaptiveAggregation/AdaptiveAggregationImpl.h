#pragma once

#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <string_view>
#include <variant>
#include <vector>

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Columns/IColumn.h>
#include <Common/HashTable/Hash.h>
#include <Common/HyperLogLogCounter.h>
#include <Common/PODArray.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregation.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveDistinctKeyCounter.h>
#include <Interpreters/AdaptiveAggregation/AdaptivePartitionLayout.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptivePartitionTails.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKNullKey.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKThreshold.h>
#include <Interpreters/TemporaryDataOnDisk.h>

namespace DB
{

/// Tuning of the adaptive aggregation.
/// A learning table slices its blocks so that it freezes exactly at the key-count threshold (see
/// `Aggregator::executeImplUntilAdaptiveFreeze`), until it has taken more than this many times the threshold in rows.
/// A table still below the threshold by then gains on average fewer than one key per this many rows, so a block of
/// 65,536 rows that crosses it overshoots by about 4,096 keys, as many as `adaptive_learning_slice_rows` already
/// allows. Its blocks are then aggregated whole, and the check between blocks still freezes it. A table that never
/// reaches the threshold, such as one of few groups or one held to its K best keys by the `GROUP BY` top-K, would
/// otherwise slice every block, and the extra calls cost a few percent of the aggregation.
constexpr size_t adaptive_learning_slicing_row_multiple = 16;
/// The probe bypass decides after this many post-freeze rows per thread. It must be reachable
/// by every stream: at 64 threads a thread sees 1/64th of the input, so a filtered ~13M-row
/// aggregation still leaves ~200K rows per thread.
constexpr size_t adaptive_bypass_sample_rows = 65'536;
/// Probing the frozen table pays off only while at least one row in this many hits it.
constexpr size_t adaptive_bypass_hit_rate_inverse = 4;
/// Lookahead of the append-position prefetch into the producer's partitions (see `appendDelayedRecords`).
constexpr size_t adaptive_append_prefetch_distance = 8;
/// The staged records of this many consecutive buckets share allocation blocks, so their memory is released as the
/// merge tasks advance through the bucket order, while the grouping holds when the pruning reorders the buckets.
constexpr size_t adaptive_staging_block_buckets = 16;
/// Fixed-width arguments are gathered column by column into bounded batches of staged records, so
/// width and nullability are dispatched once per field while the destination rows remain in cache.
constexpr size_t adaptive_argument_staging_batch_rows = 1024;
/// A batch of misses that keeps the bytes of its keys (see `AdaptiveMissBatch`) is staged once it holds this many of
/// them, in the middle of the block if need be. The serialized methods serialize row by row when the keys of a block are
/// large, so the kept keys of a whole block could take as much memory as its records. Bounded, they are a small scratch
/// per producer, which the writer reads back from the cache.
constexpr size_t adaptive_miss_batch_max_key_bytes = 256 << 10;
/// Fixed lookahead of the drain's hash prefetch.
constexpr size_t adaptive_drain_prefetch_look_ahead = 16;
/// How much of the next range a walk over staged records requests into L2 as it enters a range: a page,
/// the most a hardware stream prefetcher covers without a fresh start.
constexpr size_t adaptive_drain_range_prefetch_bytes = 4096;
/// A merge unit's table is prefetched into only when it is larger than this: below it the table stays in the
/// cache through the drain, and a prefetch of a cache-resident slot is pure overhead.
constexpr size_t adaptive_drain_prefetch_min_table_bytes = 512 << 10;
/// A producer over the external-aggregation threshold writes its staged records to disk only once they take this much
/// memory, its learning table only once the table holds this much, and its frozen table only once the table's states
/// grew by this much since its freeze (see `Aggregator::adaptiveTableWorthSpilling`). A smaller threshold lowers the
/// floor to half of the threshold split among the threads. A write of staged records takes a block and a lock per
/// partition, and a written table learns its keys again from empty, so a producer that just wrote must not write a
/// trickle of new bytes on every block that follows.
constexpr size_t adaptive_spill_min_bytes = 16 << 20;
/// The spill streams of a session, one per partition, are open together, and each holds about three buffers of the
/// streams' buffer size: the compression input, the compressed block and the file's write buffer. Their buffer size
/// therefore follows the external-aggregation threshold, so that the streams together take at most an eighth of it,
/// but not below this floor, under which the writes and the compressed blocks get too small, and not above the buffer
/// size configured for temporary files. Without a threshold they take the floor.
constexpr size_t adaptive_spill_min_buffer_bytes = 4 << 10;
/// The merge takes a bucket's partitions in units of about this many records and source cells each, so a unit's
/// table, grown to hold them, stays in the cache while the unit is drained and converted; a bucket smaller than a
/// unit is merged as one, which spares a small bucket the fixed cost of every further unit.
/// A claim of the bucket merge takes as many consecutive buckets as give it about one unit (see
/// `Aggregator::adaptiveMergeBucketsPerClaim`).
constexpr size_t adaptive_merge_unit_records = 16'384;
/// A claim of the bucket merge takes half a unit with at most this many merge threads: few threads merge
/// more records each, into a table that grows with the claim, and measurements showed half a unit faster.
constexpr size_t adaptive_merge_few_threads = 4;
/// A claim of the bucket merge holds its keys and states until it converts them, in table order, to its
/// chunk: the claims merging at once hold that much memory, and the conversion and every reader of a result
/// of states walk the claim's arena. So a claim takes at most this many bytes of keys and states:
/// measurements showed the readers of states as fast with this bound as with one bucket per claim.
constexpr size_t adaptive_merge_claim_bytes = 512 << 10;
/// A block of the output of the bucket merge holds `max_block_size` rows or this many bytes, whichever comes
/// first, the memory by which the merge by partitions bounds its chunks too (see `planPartitionMerge`). A
/// unit converts into chunks of at most a block, and a merge source joins smaller chunks into blocks (see
/// `AdaptiveClaimChunkSquashing`).
constexpr size_t adaptive_merge_block_bytes = 4 << 20;
/// Once the merge ends, what the producers left is freed in parallel jobs of this many producers each (see
/// `Aggregator::releaseAdaptiveMergeSources`). Freeing a producer's table, cell index, arenas, staging buffer and
/// count bins takes about twenty microseconds, as waking a thread of the pool does, so fewer producers do not pay
/// for a job.
constexpr size_t adaptive_release_producers_per_job = 16;
/// Groups below this work estimate use the existing parallelism across merge buckets. Above the upper
/// bound, a group has enough work to amortize additional merge tasks even while other buckets are busy.
/// Between the bounds, the threshold follows the estimated work per worker for this query.
constexpr size_t adaptive_parallel_merge_min_work = 16'384;
constexpr size_t adaptive_parallel_merge_max_work = 1'000'000;

/// The thaw guard: the table filled and froze, but the stream behind it keeps repeating the same missing
/// keys instead of bringing rare ones. Staged misses are supposed to be rare keys, each staged about once.
/// A key's first staged record is the price of storing it once, repaid by the merge working on deduplicated
/// keys; repeats can instead be absorbed by in-place updates. The guard weighs the repeated records'
/// bytes against the state retained by an ordinary table. Cheap, fixed-size states use the calibrated
/// minimum cost below. Larger inline states raise that cost, and a supported model of state growth adds
/// the estimated distinct payload. Switching mid-stream must pay for retaining the records already staged,
/// so the thaw multiplies the whole state cost by four. For cheap states this gives a bound of 300 bytes.
///
/// Each thread decides on its own stream: its baseline table would absorb only the repeats it sees itself,
/// and a key that every thread stages once costs no more than the one cell per thread the baseline would
/// keep. The repeat factor is estimated from a sparse sample of distinct staged hashes and the exact number
/// of staged records. For several producers, the repeats weigh only while the staged records are at least a
/// share of the rows the frozen table saw (`adaptive_thaw_staged_share_inverse`): a table that absorbs nearly
/// every row in place loses little to a sliver of repeated misses, and its thaw would give up the frozen
/// table's merge; a lone producer has no such merge on its ordinary path.
///
/// The weighting separates the shapes by how much a repeat costs. With an accurate cardinality estimate,
/// a near-unique stream has repeat ~ 1 and wasted bytes ~ 0 regardless of the records' size. A stream of
/// narrow fixed-width records pays ~ 24 bytes per repeat (a numeric key, a small argument and the cost per
/// record), so it crosses the bound only past repeat ~ 13, where the pathological mid-cardinality streams live.
/// Wide keys or wide arguments pay the whole payload per repeat, so ~ 100-byte records cross already
/// at repeat ~ 4.
/// For cheap states, the bound of 300 splits the measured shapes: every shape that wants the thaw wastes
/// at least ~ 440 bytes per key (a 90-byte string key at repeat ~ 3, a 90-byte string argument at repeat ~ 5,
/// high-repeat count streams land in the kilobytes), and every shape that wins when kept engaged wastes
/// at most ~ 275 (fixed-width arguments up to repeat ~ 12.5, count streams far below).
/// `adaptive_thaw_min_staged_records` is the evidence floor of a thread before it may thaw. It is
/// in records rather than bytes because the repeat estimate's confidence comes from sampled observations.
///
/// The only producer of an aggregation weighs the state cost once
/// (`adaptive_thaw_lone_producer_state_cost_multiplier`), so its bound for cheap states is 75 bytes. For
/// several producers the factor of four also stands for the merge of their ordinary path: every thread's
/// table keeps a state for a key, and the merge of the tables pays for each of them. The ordinary path of a
/// lone producer has no merge: its table is the result. So a repeated record only adds a second pass over
/// what one in-place update does, and it is waste once the repeats outweigh the state itself. A count record
/// of a `UInt64` key (9 bytes and the cost per record) thaws past 5.4 records per key instead of 18.6, and a
/// record with one 8-byte argument past 4.1 instead of 13.5.
/// The bound of 75 splits the measured shapes of one stream on one thread. Every shape that repeats its keys
/// 9 times or more crosses it: staging them takes 1.1 to 2.2 times as long as an ordinary table, from 200
/// thousand to 10 million keys. The streams that are faster frozen stay below it although they repeat: `hits`
/// grouped by the minute and `UserID` opens with 3.1 records of 22 bytes per key (47 bytes) and settles at
/// 1.75 over 52 million keys, where staging is 1.2 times faster.
constexpr UInt64 adaptive_thaw_sample_mask = 0xFF;
constexpr size_t adaptive_thaw_min_staged_records = 65'536;
constexpr size_t adaptive_thaw_state_cost_multiplier = 4;
constexpr size_t adaptive_thaw_lone_producer_state_cost_multiplier = 1;
constexpr size_t adaptive_thaw_staged_share_inverse = 4;

/// The thaw weighs every staged record at its bytes plus this fixed cost, for the lookup of its group that the merge
/// pays per record, where an ordinary table updates the state in place. Its value is the cost per record that the
/// bounds above are calibrated with.
constexpr size_t adaptive_thaw_record_cost = 8;

/// The least per-key state cost that the thaw guard above weighs, the cost of cheap, fixed-size states.
/// Multiplied by `adaptive_thaw_state_cost_multiplier`, it gives the bound of 300 bytes.
constexpr size_t adaptive_thaw_min_state_bytes_per_key = 75;

/// A lone `count()` under the top-K pruning stays frozen while the pruning is expected to free most of its
/// staged records (see `Aggregator::adaptiveTopKPruningFreesStaging`). A bin counts as pruned while it holds
/// less than the producer's local top divided by the number of producers. The merge bounds a bin by the sum
/// of all producers' bins, but the threshold is only sure to reach the producer's own top, because each
/// producer may have hot keys of its own. For example, with 32 producers and a local top of 960 rows, a bin
/// of 40 rows can be bounded by 1280 rows at the merge, above the top: 40 is not below 960 / 32, so the bin
/// does not count as pruned. The divisor is at least `adaptive_thaw_min_pruned_bin_divisor`: the local top of
/// a uniform stream is a bin that holds several keys by chance, with a few times the rows of a one-key bin,
/// and the one-key bins must not count as pruned. The producer stays frozen while the pruned bins hold at
/// least `1 / adaptive_thaw_pruned_share_inverse` as many rows as it staged records. So a uniform stream,
/// whose bins all reach the top, thaws as without the pruning, and a skewed one, whose cold tail sits in
/// bins far below the top, stays frozen.
constexpr size_t adaptive_thaw_min_pruned_bin_divisor = 8;
constexpr size_t adaptive_thaw_pruned_share_inverse = 2;

/// The hot-key admission of a frozen producer (see `Aggregator::admitAdaptiveHotKeys`): its check period in staged records
/// per partition, the growth of a hot partition (absolute and relative to the mean), and its bound in freeze thresholds.
constexpr size_t adaptive_admission_check_records_per_partition = 16;
constexpr size_t adaptive_admission_min_partition_records = 8;
constexpr size_t adaptive_admission_hot_partition_factor = 4;
constexpr size_t adaptive_admission_bound_multiple = 2;

struct AdaptiveAggregationSession
{
    AdaptiveAggregationSession(
        size_t producers_,
        AdaptivePartitionLayout layout_,
        TemporaryDataOnDiskScopePtr spill_scope_,
        std::unique_ptr<AdaptiveTopKPruning> top_k_pruning_)
        : producers(producers_)
        , layout(layout_)
        , spill_scope(std::move(spill_scope_))
        , top_k_pruning(std::move(top_k_pruning_))
        , spilled_partitions(layout_.numPartitions())
    {
    }

    /// Maps a merge claim to the first of the `buckets_per_claim` consecutive buckets that it merges: claim
    /// `n` starts at bucket `n * buckets_per_claim`. Under the pruning, whose claims take one bucket each,
    /// claim `n` takes the `n`-th bucket of the order of the pruning bounds.
    UInt32 bucketToMerge(UInt32 claim, UInt32 buckets_per_claim) const;

    /// Whether some producer froze. Read after the finish barrier.
    bool engaged() const { return frozen_producers > 0; }

    /// Whether the aggregation has one producer. Nothing merges the table of a lone producer on the ordinary
    /// path, so its thaw weighs the state cost once (see
    /// `adaptive_thaw_lone_producer_state_cost_multiplier`), and the verdict of its run holds only for the
    /// runs with one producer (see `Aggregator::adaptiveStagingVerdict`).
    bool hasLoneProducer() const { return producers == 1; }

    /// Whether the tables take the adaptive bucket merge (see `Aggregator::mergeAndConvertAdaptiveBucket`):
    /// when some producer froze, because only that merge drains the staged records, or when the merge prunes
    /// by the top-K, which only that merge does (see `Aggregator::prepareAdaptiveTopK`). Otherwise the
    /// tables take the ordinary merge, which merges single-level tables by partitions through their cell
    /// indexes when every table has one. Before the preparation `top_k_pruning` is set for every top-K
    /// query, so the answer is only valid after it.
    bool mergesByBuckets() const
    {
        chassert(top_k_pruning_prepared);
        return engaged() || top_k_pruning;
    }

    /// The number of producers: the pipeline's aggregation streams.
    const size_t producers;

    /// Every producer uses the layout chosen for the pipeline's aggregation streams.
    const AdaptivePartitionLayout layout;

    /// The aggregation's temporary data scope with the buffer size of the spill streams (see
    /// `adaptive_spill_min_buffer_bytes`), when the aggregation may spill.
    const TemporaryDataOnDiskScopePtr spill_scope;

    /// Set when the aggregation feeds `ORDER BY count() DESC LIMIT n`, or the same by `uniqExact` or `uniqExactIf` (see
    /// `AdaptiveTopKPruning`). The producers hand their count bins, or their tables if they never froze, over to it,
    /// and after the finish barrier `Aggregator::prepareAdaptiveTopK` keeps it only for a merge that can
    /// prune. It is kept only together with `top_k_threshold`, whose value it prunes by.
    std::unique_ptr<AdaptiveTopKPruning> top_k_pruning;
    /// Set by `Aggregator::prepareAdaptiveTopK`.
    bool top_k_pruning_prepared = false;

    /// The threshold of a top-K that the merge threads share (see `AdaptiveTopKThreshold`). It has no role
    /// while the producers run: `Aggregator::prepareAdaptiveTopK` creates it after the finish barrier for
    /// every bucket merge of a top-K (see `mergesByBuckets`) but the external one, whose units output partial
    /// states.
    std::unique_ptr<AdaptiveTopKThreshold> top_k_threshold;

    /// The producers' staged records, handed over by each producer when it finishes (see
    /// `Aggregator::finishAdaptiveProducer`). While other producers still run, the memory scheduler may write them to
    /// `spilled_partitions` under the mutex (see `Aggregator::spillHandedOverStagedRecords`), until the last producer
    /// ends those spills at the finish barrier (see `endHandedOverSpills`). The merge tasks read them without the
    /// mutex: they are created after the finish barrier, which ordered every hand-over and spill before them.
    std::mutex producer_buffers_mutex;
    std::vector<std::unique_ptr<PartitionedRecordBuffer>> producer_buffers;
    /// The memory of the records in `producer_buffers` that a spill can still free, changed under the mutex. Read
    /// without it: the scheduler reads it around every job of a producer, which must not wait for a spill.
    std::atomic<size_t> spillable_handed_over_bytes = 0;

    /// Ends the spills of the records in `producer_buffers` at the finish barrier: waits for a spill in progress, and
    /// zeroes `spillable_handed_over_bytes`, which no hand-over raises again, so the later requests find nothing to
    /// spill.
    void endHandedOverSpills();

    /// Published under the same mutex and read after the finish barrier. Retained states contribute their
    /// merge-work estimates, and each staged record contributes one unit per aggregate using this merge.
    /// The total and the number of merge workers give each worker's share of the merge (see
    /// `Aggregator::parallelMergeThreshold`).
    size_t estimated_merge_work = 0;

    /// The producers that handed their tables over, published under the same mutex. Once every producer of
    /// the session did, the counts in their tables sum to the NULL key's final count, which an ascending
    /// top-K then offers before the merge (see `AdaptiveTopKNullKey::offerBeforeMerge`).
    size_t finished_producers = 0;

    /// The producers whose tables froze at least once, and those of them that thawed. Published under the
    /// same mutex, they make the verdict of the run (see `Aggregator::adaptiveStagingVerdict`).
    size_t frozen_producers = 0;
    size_t thawed_producers = 0;

    /// The cells of the producers' tables and the used bytes of their arenas, and their staged records and
    /// the bytes of those, published under the same mutex. The bucket merge sizes its claims by them (see
    /// `Aggregator::adaptiveMergeBucketsPerClaim`).
    size_t table_cells = 0;
    size_t table_arena_bytes = 0;
    size_t staged_records = 0;
    size_t staged_record_bytes = 0;

    /// A rank that `bucket_top_k` groups of a descending top-K are known to reach, the floor that the merge's
    /// threshold starts from (see `AdaptiveTopKThreshold`): the largest of the producers' floors, each the threshold
    /// of the ranks of the producer's own table (see `Aggregator::finishAdaptiveProducer`). Published under the same
    /// mutex.
    UInt64 top_k_floor = 0;

    /// The NULL key of a top-K over a method that keeps it in a slot of its own (see `AdaptiveTopKNullKey`).
    /// The producers that hold the NULL key add their ranks under the same mutex (see
    /// `Aggregator::finishAdaptiveProducer`), and `Aggregator::prepareAdaptiveTopK` offers it to
    /// `top_k_threshold`.
    AdaptiveTopKNullKey top_k_null_key;

    /// The staged records the producers spilled over the external-aggregation threshold (see
    /// `Aggregator::spillAdaptivePartitions`): one raw stream per partition, shared by the producers and created by the
    /// first spill into it, so that a merge unit reads back the records of its own partitions only. A stream is a
    /// sequence of blocks, one per spill into the partition, {UInt64 bytes, the records}; the merge task of the
    /// partition's bucket reads it back after the finish barrier, a block at a time.
    class SpilledPartition
    {
    public:
        /// Appends the records of partition `partition` of `partitions` to the stream as one block, creating the stream
        /// in `scope` on the first append, and returns the block's bytes. On a temporary volume the stream is created
        /// on a disk with `reserve_size` bytes of room, and the append throws `NOT_ENOUGH_SPACE` when no disk has them.
        /// A later append throws it when the disk of the stream lacks them. The appends of one spill share
        /// `space_check`, which checks each disk once. Producers append concurrently. After a failed write the stream
        /// takes no more appends: they rethrow that failure.
        UInt64 append(
            const TemporaryDataOnDiskScopePtr & scope,
            const PartitionedRecordBuffer & partitions,
            size_t partition,
            size_t reserve_size,
            TemporaryAppendSpaceCheck & space_check);

        /// Reads the stream back in the order the producers wrote it and calls `callback(block)` with the records of
        /// each block in a padded buffer like a chunk's. Every block comes in the same buffer, which the next block
        /// overwrites, so the records of a block are valid only during its call. The read stops when `callback`
        /// returns false. The stream stays, so a merge unit that passes over its records twice reads it again; the
        /// merge removes it once the unit no longer needs it. Called by the one task that merges the partition's
        /// bucket, after the finish barrier, so no producer appends any more.
        void readBack(const std::function<bool(PaddedSpan<const char>)> & callback);

        /// The records appended to the stream, which the merge counts before it reads them back.
        [[nodiscard]] size_t recordCount() const { return record_count; }

        /// Removes the stream, read back or not.
        void release() { stream.reset(); }

    private:
        /// Serializes the producers' appends and the creation of the stream.
        std::mutex mutex;
        std::unique_ptr<TemporaryDataBuffer> stream;
        /// A failed write cancels the stream and may leave a partial block in it.
        std::exception_ptr write_failure;
        size_t record_count = 0;
    };
    /// One per partition of the layout.
    std::vector<SpilledPartition> spilled_partitions;
};

/// One adaptive merge task, which merges a sequence of buckets one at a time (see
/// `Aggregator::mergeAndConvertAdaptiveBucket`). It keeps the bucket it merged last, whose table it takes over for the
/// next one, and its working memory, so the units of its buckets do not allocate it again: the places of a unit's
/// merge and the source slots whose states merge into them, the places, pointers and ranges of a partition's records,
/// and for a count-first unit the hashes of its best groups and the counts an ascending selection keeps.
struct AdaptiveMergeTask
{
    /// The first bucket of the run of buckets that the task merged last, whose slot holds the task's table,
    /// or -1 before its first.
    Int32 previous_bucket = -1;


    PaddedPODArray<AggregateDataPtr> places;
    PaddedPODArray<AggregateDataPtr *> source_slots;
    /// The merges of `source_slots` into `places` ordered by their destination, and one destination's states, for the
    /// pool-parallel merge of a group many producers hold (see `Aggregator::mergeSourceStates`).
    PaddedPODArray<UInt32> merge_order;
    AggregateDataPtrs merge_group;
    PaddedPODArray<AggregateDataPtr> record_places;
    RowPointers records;
    AdaptiveRecordRanges ranges;
    std::vector<std::pair<UInt64, UInt64>> best_counts_and_hashes;
    PaddedPODArray<UInt64> best_hashes;
};

/// What `Aggregator::appendDelayedRecords` staged for a batch, for the accounting of the batch (see
/// `Aggregator::accountStagedBatch`): the bytes of the keys, and the bytes of the whole records as the buffer
/// holds them.
struct AdaptiveStagedBytes
{
    size_t key_bytes = 0;
    size_t record_bytes = 0;
};

/// The misses of a frozen producer's current block, or of a part of it, one descriptor per delayed record in
/// staging order: the routing hash, the source row of the record's arguments, the multiplicity of a record
/// that stands for several rows, and the key. The misses are added in row order. A descriptor stands for the
/// misses of its key that combined into it as the tail of its partition (see `AdaptivePartitionTails`): a
/// count record counts them, and the record of a row selection takes the best of their rows (see
/// `AdaptiveRowSelection`), so its source row moves forward to a later row. The source rows are therefore
/// distinct, but they ascend only until a source row moves. A batch has a multiplicity for every record or
/// for none: it is filled by `add` while it has none and by `addCount` once it has them, from its first
/// record or from `materializeMultiplicities` on. A string-like key is kept as its size, and the writer
/// reads its bytes from the key state, which holds them for the whole block. When the state
/// does not, as with the serialized methods that serialize row by row, the kernel keeps the bytes as well,
/// one key after another, and once for all the records of a constant key: building the key again would
/// serialize it a second time. The kernel stages such a batch whenever the kept bytes reach
/// `adaptive_miss_batch_max_key_bytes`. A fixed-width key is kept as its value, which the kernel has at hand,
/// while reading it back from the key columns would pack it a second time. A key of fixed-width values and a
/// string is kept as its size, `sizeof(Keys)` plus the size of the string, from which the record format takes
/// the size it stores, and the writer reads both parts from the key state. The arrays are cleared after every
/// staging but keep their capacity.
class AdaptiveMissBatch
{
public:
    /// Adds the miss of `row`, with the bytes of a string-like key if `keep_key_bytes`. The row follows every
    /// row that the batch took.
    template <typename RecordKey, typename Key>
    ALWAYS_INLINE void add(UInt32 row, UInt64 hash, const Key & key, bool keep_key_bytes)
    {
        chassert(source_rows.empty() || source_rows.back() < row);
        chassert(multiplicities.empty());
        source_rows.push_back(row);
        hashes.push_back(hash);
        addKey<RecordKey>(key, keep_key_bytes);
    }

    /// Adds a record of the key of `row` that stands for `multiplicity` rows, a count record or the record of
    /// a row selection that counts rows, with the bytes of a string-like key if `keep_key_bytes`. A
    /// fixed-width key stages no size: the writer substitutes the compile-time constant, so the hot staging
    /// loop skips a dead store per record.
    template <typename RecordKey, typename Key>
    ALWAYS_INLINE void addCount(UInt32 row, UInt64 hash, const Key & key, UInt32 multiplicity, bool keep_key_bytes)
    {
        chassert(source_rows.empty() || source_rows.back() < row);
        chassert(multiplicities.size() == source_rows.size());
        hashes.push_back(hash);
        multiplicities.push_back(multiplicity);
        addKey<RecordKey>(key, keep_key_bytes);
        source_rows.push_back(row);
    }

    /// The multiplicity of record `i` of a batch that has multiplicities, which grows by the rows that
    /// combine into the record. The reference is valid until the next `addCount`.
    ALWAYS_INLINE UInt32 & multiplicityOf(size_t i) { return multiplicities[i]; }

    /// Whether the records of the batch carry multiplicities. The records of a row selection that counts
    /// rows may go without while each stands for one row (see `AdaptiveRunCombiner`), and the writer then
    /// gives each the multiplicity 1.
    [[nodiscard]] bool hasMultiplicities() const { return !multiplicities.empty(); }

    /// Gives the records of the batch, all added by `add`, the multiplicity 1, before the first of them
    /// takes another row.
    void materializeMultiplicities()
    {
        chassert(multiplicities.empty());
        multiplicities.resize_fill(size(), 1);
    }

    /// Moves the arguments of record `i` to `row`, a better row of its key under a row selection (see
    /// `AdaptiveRowSelection`). The row is the kernel's current one, so it follows every row that the batch
    /// took.
    ALWAYS_INLINE void setSourceRow(size_t i, UInt32 row)
    {
        chassert(row > source_rows[i]);
        source_rows[i] = row;
    }

    /// Notes that a record of the batch replaces a record of an earlier batch, of `staged` bytes, which a
    /// better row of its key rolled back (see `AdaptivePartitionTails`). The accounting counts the staged
    /// records net of them.
    ALWAYS_INLINE void addReplaced(const AdaptiveStagedBytes & staged)
    {
        ++replaced_records;
        replaced.key_bytes += staged.key_bytes;
        replaced.record_bytes += staged.record_bytes;
    }
    [[nodiscard]] size_t replacedRecords() const { return replaced_records; }
    [[nodiscard]] const AdaptiveStagedBytes & replacedBytes() const { return replaced; }

    /// Marks the block's keys as constant, before the misses are added: their columns hold a single row, from which every
    /// key is read, while the arguments of each record stay at its source row. The records then share the kept bytes of
    /// the key.
    void setKeysConst()
    {
        chassert(empty());
        keys_are_const = true;
    }
    [[nodiscard]] bool keysAreConst() const { return keys_are_const; }

    [[nodiscard]] size_t size() const { return hashes.size(); }
    [[nodiscard]] bool empty() const { return hashes.empty(); }

    /// The descriptors, read-only, for the writer and the accounting of the batch. The keys are the sizes of string-like
    /// keys with the bytes the kernel kept, one key after another, or the raw bytes of one fixed-width key per record.
    [[nodiscard]] const PaddedPODArray<UInt32> & getSourceRows() const { return source_rows; }
    [[nodiscard]] const PaddedPODArray<UInt64> & getHashes() const { return hashes; }
    [[nodiscard]] const PaddedPODArray<UInt64> & getKeySizes() const { return key_sizes; }
    [[nodiscard]] const PaddedPODArray<char> & getKeys() const { return keys; }
    [[nodiscard]] const PaddedPODArray<UInt32> & getMultiplicities() const { return multiplicities; }

    void clear()
    {
        source_rows.clear();
        hashes.clear();
        key_sizes.clear();
        keys.clear();
        multiplicities.clear();
        keys_are_const = false;
        replaced_records = 0;
        replaced = {};
    }

    /// Appends misses of a fixed-width key as the batch's `add` would, or its `addCount` with multiplicities,
    /// through array ends that the caller's loop keeps in registers. The batch's `add` and `addCount` store
    /// every end back after each miss, and the key's bytes, stored as `char`, may alias the ends, so the next
    /// miss loads them all again. Its appends check nothing: the caller makes room for them with `reserve`.
    /// The caller guarantees that nothing else touches the batch until `commit` sets the sizes of the arrays.
    /// Every member is inlined: a call that took the appender's address would keep its ends in memory, where
    /// the stores of the keys' bytes may alias them.
    template <typename RecordKey, bool with_multiplicities>
    class FixedKeyAppender
    {
    public:
        explicit ALWAYS_INLINE FixedKeyAppender(AdaptiveMissBatch & batch_)
            : batch(batch_)
        {
            static_assert(!adaptive_key_stages_bytes<RecordKey>);
            const size_t records = batch.source_rows.size();
            chassert(batch.hashes.size() == records && batch.keys.size() == records * sizeof(RecordKey));
            chassert(with_multiplicities ? batch.multiplicities.size() == records : batch.multiplicities.empty());
            setEnds(records);
        }

        /// Makes room for `max_records` records after those appended so far.
        void ALWAYS_INLINE reserve(size_t max_records)
        {
            commit();
            const size_t records = batch.source_rows.size();
            batch.source_rows.reserve(records + max_records);
            batch.hashes.reserve(records + max_records);
            batch.keys.reserve((records + max_records) * sizeof(RecordKey));
            if constexpr (with_multiplicities)
                batch.multiplicities.reserve(records + max_records);
            setEnds(records);
        }

        void ALWAYS_INLINE add(UInt32 row, UInt64 hash, const RecordKey & key)
            requires(!with_multiplicities)
        {
            addDescriptor(row, hash, key);
        }

        void ALWAYS_INLINE addCount(UInt32 row, UInt64 hash, const RecordKey & key, UInt32 multiplicity)
            requires with_multiplicities
        {
            addDescriptor(row, hash, key);
            *multiplicities_end++ = multiplicity;
        }

        /// The multiplicity of the batch's last record. The caller guarantees that the batch has a record.
        UInt32 & ALWAYS_INLINE lastMultiplicity()
            requires with_multiplicities
        {
            return multiplicities_end[-1];
        }

        void ALWAYS_INLINE commit()
        {
            const size_t records = rows_end - batch.source_rows.data();
            batch.source_rows.resize_assume_reserved(records);
            batch.hashes.resize_assume_reserved(records);
            batch.keys.resize_assume_reserved(records * sizeof(RecordKey));
            if constexpr (with_multiplicities)
                batch.multiplicities.resize_assume_reserved(records);
        }

    private:
        void ALWAYS_INLINE setEnds(size_t records)
        {
            rows_end = batch.source_rows.data() + records;
            hashes_end = batch.hashes.data() + records;
            keys_end = batch.keys.data() + records * sizeof(RecordKey);
            if constexpr (with_multiplicities)
                multiplicities_end = batch.multiplicities.data() + records;
        }

        void ALWAYS_INLINE addDescriptor(UInt32 row, UInt64 hash, const RecordKey & key)
        {
            *rows_end++ = row;
            *hashes_end++ = hash;
            unalignedStore<RecordKey>(keys_end, key);
            keys_end += sizeof(RecordKey);
        }

        AdaptiveMissBatch & batch;
        UInt32 * rows_end = nullptr;
        UInt64 * hashes_end = nullptr;
        char * keys_end = nullptr;
        [[maybe_unused]] UInt32 * multiplicities_end = nullptr;
    };

private:
    template <typename RecordKey, typename Key>
    ALWAYS_INLINE void addKey(const Key & key, [[maybe_unused]] bool keep_key_bytes)
    {
        if constexpr (is_keys_and_packed_string<RecordKey>)
        {
            /// The state reads the packed values and the string in place, so the batch keeps only the size of
            /// the key, which the record format turns into the size it stores (see
            /// `StagedKeysAndPackedStringKey`).
            key_sizes.push_back(sizeof(key.keys) + static_cast<std::string_view>(key.str).size());
        }
        else if constexpr (adaptive_key_stages_bytes<RecordKey>)
        {
            const auto bytes = static_cast<std::string_view>(key);
            /// The records of a constant key share the bytes kept for the first of them.
            if (keep_key_bytes && (!keys_are_const || key_sizes.empty()))
                keys.insert(bytes.data(), bytes.data() + bytes.size());
            key_sizes.push_back(bytes.size());
        }
        else
        {
            const RecordKey staged = key;
            const char * bytes = reinterpret_cast<const char *>(&staged);
            keys.insert(bytes, bytes + sizeof(staged));
        }
    }

    PaddedPODArray<UInt32> source_rows;
    PaddedPODArray<UInt64> hashes;
    PaddedPODArray<UInt64> key_sizes;
    PaddedPODArray<char> keys;
    PaddedPODArray<UInt32> multiplicities;
    bool keys_are_const = false;
    size_t replaced_records = 0;
    AdaptiveStagedBytes replaced;
};

/// Whether `Method` keeps the NULL key in a slot of its own outside the cells of its table (see
/// `AggregationDataWithNullKey`), as the methods of a single `Nullable` or `LowCardinality` key do.
template <typename Method>
constexpr bool keeps_null_key_slot = Method::low_cardinality_optimization || Method::one_key_nullable_optimization;

/// How the frozen local table took the rows of a block: the hits, and the rows of the NULL key, which go to
/// the key's slot without a lookup (see `AdaptiveAggregationProducer::FrozenState`). The other rows are
/// misses.
struct AdaptiveLocalProbes
{
    size_t hits = 0;
    size_t null_rows = 0;
};

/// Per-transform context of the adaptive aggregation: the thread's lifecycle phase and its
/// phase-owned counters, its staged records, and the current block's misses.
struct AdaptiveAggregationProducer
{
    /// A `max_rows_to_group_by` gives the producer its distinct key counter. The gate admits the limit only
    /// in throw mode.
    explicit AdaptiveAggregationProducer(AdaptiveAggregationSessionPtr shared_, UInt64 max_rows_to_group_by = 0)
        : session(std::move(shared_))
        , distinct_key_counter(max_rows_to_group_by ? std::make_unique<AdaptiveDistinctKeyCounter>(max_rows_to_group_by) : nullptr)
    {
    }

    /// The thread starts learning: the local table inserts as usual while the freeze rule
    /// watches its growth (see `executeOnBlock`). A frozen table that was written to disk
    /// under memory pressure learns again from empty.
    struct LearningState
    {
        /// Rows that the table took while learning, which end the slicing of its blocks (see
        /// `adaptive_learning_slicing_row_multiple`).
        size_t rows = 0;
    };

    /// The adaptive phase proper: the local table only updates the keys it already holds and misses are
    /// staged for the merge. The NULL key of a method that keeps it in a slot of its own (see
    /// `keeps_null_key_slot`) is the exception: the table takes every row of that key into the slot, whether
    /// it holds the key yet or not. A staged record keeps the nested value as its key, so such a row has no
    /// record, and the slot never grows the table. The row takes no lookup, so it is neither a hit nor a miss.
    /// Between blocks the table may also take new hot keys (see `Aggregator::admitAdaptiveHotKeys`).
    ///
    /// Carries the post-freeze hit-rate sampling: when the frozen table turns out to hold almost none of the
    /// stream's keys (a uniform high-cardinality distribution), probing it is pure overhead on every row;
    /// after the sample window the kernel switches to staging ordinary blocks without the lookup.
    /// Constant-key blocks still look up their one key, so they can keep growing the retained states even
    /// after per-row probes are bypassed.
    struct FrozenState
    {
        FrozenState(size_t used_arena_bytes_at_freeze_, size_t memory_usage_at_freeze_)
            : used_arena_bytes_at_freeze(used_arena_bytes_at_freeze_)
            , memory_usage_at_freeze(memory_usage_at_freeze_)
        {
        }

        /// Bytes that the table's keys and states took in its arenas at the freeze (see
        /// `AggregatedDataVariants::usedArenaBytes`), and the table's tracked memory then, which also counts the heap
        /// memory that its states own (see `AggregatedDataVariants::memoryUsage`). The frozen-table spill guard
        /// measures the growth of the states against both.
        size_t used_arena_bytes_at_freeze;
        size_t memory_usage_at_freeze;
        size_t sampled_hits = 0;
        size_t sampled_rows = 0;
        bool bypass_local_probe = false;

        /// Records the rows represented by local lookups and the hits among them, and returns whether per-row probing
        /// was just bypassed. Nothing is recorded once it is.
        bool recordLocalProbeResults(size_t hits, size_t probe_rows)
        {
            if (bypass_local_probe)
                return false;
            sampled_hits += hits;
            sampled_rows += probe_rows;
            if (sampled_rows >= adaptive_bypass_sample_rows
                && sampled_hits * adaptive_bypass_hit_rate_inverse < sampled_rows)
            {
                bypass_local_probe = true;
                return true;
            }
            return false;
        }

        /// The thaw evidence of this thread (see `Aggregator::adaptiveStagingRepeats`): the rows the frozen table saw,
        /// the records it staged and their cost (see `Aggregator::accountStagedBatch`), and a sparse sample of distinct
        /// staged hashes. Scaling the sample estimates the number of keys, which the known record count turns into a
        /// repetition estimate.
        size_t rows = 0;
        size_t staged_records = 0;
        size_t staged_bytes = 0;
        /// The staged records at which a lone `count()` under the top-K pruning weighs the pruning again (see
        /// `Aggregator::adaptiveTopKPruningFreesStaging`).
        size_t next_pruning_check = 0;
        HyperLogLogCounter<12, UInt64, TrivialHash, UInt64> distinct_sampled_hashes;

        /// Sampled hashes share their low bits (the sample mask) and may be 32-bit, so they are mixed before
        /// the sketch.
        void addSampledHash(UInt64 hash) { distinct_sampled_hashes.insert(intHash64(hash)); }

        [[nodiscard]] size_t getEstimatedStagedKeyCount() const
        {
            /// Staged keys that all fall outside the sample number fewer than about one sample's worth, so an empty
            /// sample counts as one sampled key.
            return std::max<size_t>(distinct_sampled_hashes.size(), 1) * (adaptive_thaw_sample_mask + 1);
        }

        [[nodiscard]] size_t getEstimatedDistinctInputCount() const
        {
            return distinct_sampled_inputs ? distinct_sampled_inputs->size() * (adaptive_thaw_sample_mask + 1) : 0;
        }

        /// Adds the hash of a sampled group key together with its aggregate argument tuple.
        void addSampledInputHash(UInt64 hash)
        {
            if (!distinct_sampled_inputs)
                distinct_sampled_inputs = std::make_unique<HyperLogLogCounter<12, UInt64, TrivialHash, UInt64>>();
            distinct_sampled_inputs->insert(hash);
        }

    private:
        /// Distinct argument tuples of the sampled keys estimate the payload a growing set state would retain.
        /// The sketch stays bounded even when a sampled key has arbitrarily many distinct arguments.
        std::unique_ptr<HyperLogLogCounter<12, UInt64, TrivialHash, UInt64>> distinct_sampled_inputs;
    };

    /// Terminal: the thread aggregates exactly as with the feature off. It stands down at its
    /// thaw, once its own staged stream proves to repeat its misses (see
    /// `Aggregator::adaptiveStagingRepeats`).
    struct BaselineState
    {
    };

    using Phase = std::variant<LearningState, FrozenState, BaselineState>;
    Phase phase = LearningState{};

    [[nodiscard]] bool isLearning() const { return std::holds_alternative<LearningState>(phase); }
    [[nodiscard]] bool isFrozen() const { return std::holds_alternative<FrozenState>(phase); }
    [[nodiscard]] bool isBaseline() const { return std::holds_alternative<BaselineState>(phase); }

    /// Starts a frozen phase. The tails of an earlier phase go, so a record of this phase replaces only
    /// records whose bytes this phase's thaw evidence counted.
    void freeze(size_t used_arena_bytes_at_freeze, size_t memory_usage_at_freeze)
    {
        phase.emplace<FrozenState>(used_arena_bytes_at_freeze, memory_usage_at_freeze);
        tails.reset();
    }
    void learnAgain() { phase = LearningState{}; }
    void standDown() { phase = BaselineState{}; }

    AdaptiveAggregationSessionPtr session;

    /// The keys of the thread under a throw-mode `max_rows_to_group_by`, from its start: the keys that its
    /// tables insert and those that it stages (see `Aggregator::checkEstimatedGroupLimit`). A thawed producer
    /// drops the counter once its table holds nearly all of them (see `Aggregator::advanceAdaptiveProducer`).
    std::unique_ptr<AdaptiveDistinctKeyCounter> distinct_key_counter;

    /// The records this producer staged, created by its freeze; a producer that stands down keeps them for the
    /// merge. Handed over to the session when the producer finishes.
    std::unique_ptr<PartitionedRecordBuffer> partitions;
    /// Memory that the staged records in `partitions` take.
    [[nodiscard]] size_t stagedBytes() const { return partitions ? partitions->allocatedChunkBytes() : 0; }
    /// The producer's staged records and their bytes as the buffer holds them, including those written to
    /// disk. The records count in the merge-work estimate, and both size the claims of the bucket merge (see
    /// `Aggregator::adaptiveMergeBucketsPerClaim`).
    size_t total_staged_records = 0;
    size_t total_staged_record_bytes = 0;

    /// The current block's misses.
    AdaptiveMissBatch misses;
    /// The tails of the producer's partitions, into which the misses of a key-only, count or row-selection
    /// aggregation combine (see `AdaptivePartitionTails`). The first frozen block of a phase creates them,
    /// and they are dropped with the records they point into.
    std::unique_ptr<IAdaptivePartitionTails> tails;
    /// The ranks of the current block's rows under the aggregation's row selection, filled as far as the
    /// kernel asks for them (see `AdaptiveRowSelectionRanks`).
    AdaptiveRowSelectionRanks row_selection_ranks;

    /// The producer's count bins when the aggregation prunes by the top-K, allocated by the first freeze and handed
    /// over at the finish.
    AdaptiveTopKCountBins count_bins;

    /// The hot-key admission, set by every freeze: its bounds (0 bytes: no byte bound) and the records at the last check.
    size_t admission_cap_keys = 0;
    size_t admission_cap_bytes = 0;
    VectorWithMemoryTracking<UInt64> records_at_check;
    size_t staged_at_check = 0;
    /// Sized by the freeze.
    VectorWithMemoryTracking<UInt64> admission_growth;
    VectorWithMemoryTracking<size_t> admission_hot_partitions;
};

}
