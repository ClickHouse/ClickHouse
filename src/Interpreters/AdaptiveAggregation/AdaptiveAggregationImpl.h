#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <concepts>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <variant>
#include <vector>

#include <base/crc32c.h>
#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Columns/IColumn.h>
#include <Common/AlignedBuffer.h>
#include <Common/Arena.h>
#include <Common/HashTable/Hash.h>
#include <Common/HyperLogLogCounter.h>
#include <Common/PODArray.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregation.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveDistinctKeyCounter.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveMissBatch.h>
#include <Interpreters/AdaptiveAggregation/AdaptivePartitionLayout.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveSpillStreams.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptivePartitionTails.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowArguments.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKAvg.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKNullKey.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKThreshold.h>
#include <Interpreters/AdaptiveAggregation/TopK/BucketTopK.h>
#include <Interpreters/TemporaryDataOnDisk.h>

namespace DB
{

struct AggregatedDataVariants;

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

/// Relearning and thawing sample the same keys so that one pass over the hashes feeds both estimates.
constexpr UInt64 adaptive_key_sample_mask = 0xFF;

/// Lookahead of the append-position prefetch into the producer's partitions (see `appendDelayedRecords`).
constexpr size_t adaptive_append_prefetch_distance = 8;
/// The staged records of this many consecutive buckets share allocation blocks, so their memory is released as the
/// merge tasks advance through the bucket order, while the grouping holds when the pruning reorders the buckets.
constexpr size_t adaptive_staging_block_buckets = 16;
/// Fixed-width arguments are gathered column by column into bounded batches of staged records, so
/// width and nullability are dispatched once per field while the destination rows remain in cache.
constexpr size_t adaptive_argument_staging_batch_rows = 1024;
/// Fixed lookahead of the drain's hash prefetch.
constexpr size_t adaptive_drain_prefetch_look_ahead = 16;
/// How much of the next range a walk over staged records requests into L2 as it enters a range: a page,
/// the most a hardware stream prefetcher covers without a fresh start.
constexpr size_t adaptive_drain_range_prefetch_bytes = 4096;
/// A merge unit's table is prefetched into only when it is larger than this: below it the table stays in the
/// cache through the drain, and a prefetch of a cache-resident slot is pure overhead.
constexpr size_t adaptive_drain_prefetch_min_table_bytes = 512 << 10;

/// A walk that reads the states of the groups of a producer's table takes the groups in batches of this many,
/// whose states it prefetches together (see `Aggregator::collectAdaptiveTableStatistics` and
/// `Aggregator::TableGroupsWriter`).
constexpr size_t adaptive_table_group_batch = 64;

/// The write of a table to disk prefetches at most this many bytes of the states and of the string key of a
/// group, and serializes about this many bytes of states at a time (see `Aggregator::TableGroupsWriter`).
constexpr size_t adaptive_group_write_prefetch_bytes = 256;
constexpr size_t adaptive_group_write_batch_bytes = 64 << 10;

/// A group that occupies more than an average bucket can hold up its merge unit. The pool can
/// deserialize such groups together. Below 16 KiB the work rarely pays for scheduling.
constexpr size_t adaptive_large_states_min_bytes = 16 << 10;
/// A producer streams larger groups directly so its scratch space stays bounded.
constexpr size_t adaptive_group_buffer_bytes = 1 << 20;
/// The pool takes one job per this many serialized bytes, up to one per group.
constexpr size_t adaptive_large_states_job_bytes = 256 << 10;

/// Over the external-aggregation threshold a producer applies this minimum separately to its staged
/// records, its completed tables together and its active table (see `Aggregator::adaptiveTableWorthSpilling`).
/// For a learning or thawed table only growth since the last spill counts. For a frozen table only
/// state growth since the freeze counts. A smaller threshold lowers the floor to half of the threshold
/// split among the threads. Every write takes a block and a lock per partition, and a spilled active
/// table fills again from empty, so a producer that just wrote must not write a trickle of new bytes
/// on every block that follows.
constexpr size_t adaptive_spill_min_bytes = 16 << 20;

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

/// The range index needs the CRC32C partition and the bounds of every staged and spilled key.
/// A method can store a `UInt32` key in a `UInt64` cell. Both widths hash the zero-extended key.
template <typename Method>
constexpr bool supports_adaptive_range = CRC32C_HASH
    && (std::same_as<AdaptiveRecordKey<Method>, UInt32> || std::same_as<AdaptiveRecordKey<Method>, UInt64>)
    && std::is_base_of_v<HashCRC32<typename AdaptiveBucketTable<Method>::key_type>, AdaptiveBucketTable<Method>>;

/// The bounds of the stored unsigned keys, including packed keys. A separate NULL has no slot.
struct AdaptiveKeyRange
{
    UInt64 min = std::numeric_limits<UInt64>::max();
    UInt64 max = 0;

    [[nodiscard]] bool empty() const { return min > max; }

    void add(UInt64 key)
    {
        min = std::min(min, key);
        max = std::max(max, key);
    }

    void merge(const AdaptiveKeyRange & other)
    {
        min = std::min(min, other.min);
        max = std::max(max, other.max);
    }
};

struct AdaptiveAggregationSession
{
    AdaptiveAggregationSession(
        size_t producers_,
        AdaptivePartitionLayout layout_,
        const TemporaryDataOnDiskScopePtr & tmp_data,
        size_t max_bytes_before_external_group_by,
        const BucketTopK & top_k,
        bool starts_thawed_)
        : producers(producers_)
        , layout(layout_)
        , starts_thawed(starts_thawed_)
        , top_k_pruning(top_k.prunes() ? std::make_unique<AdaptiveTopKPruning>(top_k.bound()) : nullptr)
        , spill_streams(layout_.numPartitions(), tmp_data, max_bytes_before_external_group_by)
    {
    }

    /// Maps a merge claim to the first of the `buckets_per_claim` consecutive buckets that it merges: claim
    /// `n` starts at bucket `n * buckets_per_claim`. Under the pruning, whose claims take one bucket each,
    /// claim `n` takes the `n`-th bucket of the order of the pruning bounds.
    UInt32 bucketToMerge(UInt32 claim, UInt32 buckets_per_claim) const;

    /// Whether the aggregation has one producer. Nothing merges the table of a lone producer on the ordinary
    /// path, so its thaw weighs the state cost once (see
    /// `adaptive_thaw_lone_producer_state_cost_multiplier`), and the verdict of its run holds only for the
    /// runs with one producer (see `Aggregator::adaptiveStagingVerdict`).
    bool hasLoneProducer() const { return producers == 1; }

    /// `Aggregator::prepareAdaptiveMerge` selects the bucket merge after the finish barrier if a producer
    /// froze or spilled a table, or the merge prunes by a top-K. Otherwise the ordinary merge can use
    /// the cell indexes to merge single-level tables by partition.
    bool merge_by_buckets = false;

    /// The number of producers: the pipeline's aggregation streams.
    const size_t producers;

    /// Every producer uses the layout chosen for the pipeline's aggregation streams.
    const AdaptivePartitionLayout layout;

    /// Whether the producers aggregate on the baseline path from their first block (see
    /// `Aggregator::adaptiveProducersStartThawed`). Such a run stages no records. It is adaptive only in how its
    /// tables go to disk (see `Aggregator::spillAdaptiveTable`), and in its merge if a table did or if the merge
    /// prunes by the top-K (see `merge_by_buckets`).
    const bool starts_thawed;

    /// Set for a descending top-K by `count`, `uniqExact`, `uniqExactIf`, `max`, `sum`, `countIf` or `sumIf`, or an
    /// ascending one by `min`, or either order by `avg`. Producers hand over their bins or their tables.
    /// `Aggregator::prepareAdaptiveMerge` keeps it only if the merge can prune by `top_k_threshold`.
    std::unique_ptr<AdaptiveTopKPruning> top_k_pruning;

    /// The first sample decides for all producers. The merge can use bins only if every producer
    /// accounted for its staged rows (see `Aggregator::accountAdaptiveLearningRows`).
    enum class CountBins : UInt8
    {
        Undecided,
        Collect,
        Skip,
    };

    std::atomic<CountBins> count_bins{CountBins::Undecided};

    [[nodiscard]] bool skipCountBins() const { return count_bins.load(std::memory_order_relaxed) == CountBins::Skip; }

    /// The threshold of a top-K that the merge threads share (see `AdaptiveTopKThreshold`). It has no role
    /// while the producers run: `Aggregator::prepareAdaptiveMerge` creates it after the finish barrier for
    /// every bucket merge of a top-K except a positive sum or an `avg` without pruning.
    std::unique_ptr<AdaptiveTopKThreshold> top_k_threshold;

    /// Finished producers hand over their staged records under this mutex. The memory scheduler can
    /// spill the buffers under the same mutex until `Aggregator::prepareAdaptiveMerge` stops spills at
    /// the finish barrier. The merge tasks then read the buffers without locking.
    std::mutex producer_buffers_mutex;
    std::vector<std::unique_ptr<PartitionedRecordBuffer>> producer_buffers;

    /// Completed, indexed tables join the other merge sources after the last producer finishes.
    VectorWithMemoryTracking<std::shared_ptr<AggregatedDataVariants>> completed_tables;

    /// The memory of the records in `producer_buffers` that a spill can still free, changed under the mutex. Read
    /// without it: the scheduler reads it around every job of a producer, which must not wait for a spill.
    std::atomic<size_t> spillable_handed_over_bytes = 0;

    /// Published under the same mutex and read after the finish barrier. The states of the producers' tables,
    /// those that went to disk included, contribute their merge-work estimates, and each staged record
    /// contributes one unit per aggregate using this merge.
    /// The total and the number of merge workers give each worker's share of the merge (see
    /// `Aggregator::parallelMergeThreshold`).
    size_t estimated_merge_work = 0;

    /// The producers whose tables froze at least once, and those of them that thawed. Published under the
    /// same mutex, they make the verdict of the run (see `Aggregator::adaptiveStagingVerdict`).
    size_t frozen_producers = 0;
    size_t thawed_producers = 0;

    /// Whether a producer wrote a table to disk (see `Aggregator::spillAdaptiveTable`), published under
    /// the same mutex.
    bool has_spilled_tables = false;

    /// The bucket merge sizes its claims by the table cells left in memory, their arenas, and the records
    /// it will read (see `Aggregator::adaptiveMergeBucketsPerClaim`). Records include both staged rows and
    /// groups of spilled tables. Published under the same mutex.
    size_t table_cells = 0;
    size_t table_arena_bytes = 0;
    size_t records = 0;
    size_t record_bytes = 0;
    AdaptiveKeyRange record_key_range;

    /// A rank that K groups of a descending top-K are known to reach, the floor that the merge's
    /// threshold starts from (see `AdaptiveTopKThreshold`): the largest of the floors of the producers' tables, those
    /// that went to disk included, each the threshold of the ranks of one table (see
    /// `Aggregator::accountAdaptiveTable`). Published under the same mutex.
    UInt64 top_k_floor = 0;

    /// Bounds the numerator and rounding error of `avg` across all producers.
    AdaptiveTopKAvg top_k_avg;

    /// The NULL key of a top-K over a method that keeps it in a slot of its own (see `AdaptiveTopKNullKey`).
    /// The producers that hold the NULL key add their ranks under the same mutex (see
    /// `Aggregator::finishAdaptiveProducer`), and `Aggregator::prepareAdaptiveMerge` offers it to
    /// `top_k_threshold`.
    AdaptiveTopKNullKey top_k_null_key;

    /// Stores staged records and groups from spilled tables. Once a producer has spilled, the other
    /// producers also spill at finish if doing so frees enough memory (see `Aggregator::finishAdaptiveProducer`).
    AdaptiveSpillStreams spill_streams;
};

/// One adaptive merge task, which merges a sequence of buckets one at a time (see
/// `Aggregator::mergeAndConvertAdaptiveBucket`). It keeps the bucket it merged last, whose table it takes over for the
/// next one, and its working memory, so the units of its buckets do not allocate it again: the places of a unit's
/// merge and the source slots whose states merge into them, the places, pointers and ranges of a partition's records
/// and the indexes of the records that carry slot fields, for a count-first unit the hashes of its best groups and
/// the counts an ascending selection keeps, and the states that a spilled group is read back into.
struct AdaptiveMergeTask
{
    /// The first bucket of the run of buckets that the task merged last, whose slot holds the task's table,
    /// or -1 before its first.
    Int32 previous_bucket = -1;

    /// The last unfiltered unit estimates how many distinct keys a partition contributes.
    std::optional<size_t> groups_per_partition;

    PaddedPODArray<AggregateDataPtr> places;
    PaddedPODArray<AggregateDataPtr *> source_slots;
    /// The merges of `source_slots` into `places` ordered by their destination, and one destination's states, for the
    /// pool-parallel merge of a group many producers hold (see `Aggregator::mergeSourceStates`).
    PaddedPODArray<UInt32> merge_order;
    AggregateDataPtrs merge_group;
    PaddedPODArray<AggregateDataPtr> record_places;
    RowPointers records;
    PaddedPODArray<UInt32> diverged_records;
    VectorWithMemoryTracking<std::string_view> ranges;
    std::vector<std::pair<UInt64, UInt64>> best_counts_and_hashes;
    PaddedPODArray<UInt64> best_hashes;
    PaddedPODArray<UInt64> best_hash_bits;

    /// Where the states of a spilled group are read back before they merge into those of its key, and the
    /// arena of the memory that they allocate (see `Aggregator::mergeSpilledStates`).
    AlignedBuffer spilled_states;
    ArenaPtr spilled_states_arena;

    /// The partition reader reuses its buffer, so the batch owns the states until the pool joins.
    struct PendingLargeStates
    {
        AggregateDataPtr place;
        PODArray<char> bytes;
        /// A group larger than the batch is deserialized alone before the block callback returns.
        ReadBuffer * stream = nullptr;
    };
    VectorWithMemoryTracking<PendingLargeStates> large_states;
    size_t large_state_bytes = 0;
    size_t large_state_batch_bytes = 0;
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
    /// The missed rows that repeat the previous row in the key and the compared arguments, which the probe
    /// left out of the stager (see `FrozenTableProbe::probeRows`).
    size_t collapsed = 0;
};

/// Per-transform context of the adaptive aggregation: the thread's lifecycle phase and its
/// phase-owned counters, its staged records, and the current block's misses.
struct AdaptiveAggregationProducer
{
    /// A `max_rows_to_group_by` gives the producer its distinct key counter. The gate admits the limit only
    /// in throw mode.
    AdaptiveAggregationProducer(AdaptiveAggregationSessionPtr shared_, size_t index_, UInt64 max_rows_to_group_by = 0)
        : session(std::move(shared_))
        , index(index_)
        , distinct_key_counter(max_rows_to_group_by ? std::make_unique<AdaptiveDistinctKeyCounter>(max_rows_to_group_by) : nullptr)
    {
        chassert(index < session->producers);
        if (session->starts_thawed)
            standDown();
    }

    /// The thread starts learning, unless its session starts thawed: the local table inserts as usual while
    /// the freeze rule watches its growth (see `executeOnBlock`). A thread whose learning or frozen table was
    /// written to disk learns again in an empty one.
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
    ///
    /// A low hit rate ends probing. A table that reduced the input well can give way to a new one
    /// immediately. Otherwise the producer stages misses directly and watches for new frequent keys.
    /// Constant-key blocks still look up their one key, so they can keep growing the retained states even
    /// after per-row probes are bypassed.
    struct FrozenState
    {
        enum class Action : UInt8
        {
            Probe,
            Bypass,
            Relearn
        };

        FrozenState(size_t learning_rows_, size_t used_arena_bytes_at_freeze_, size_t memory_usage_at_freeze_)
            : learning_rows(learning_rows_)
            , used_arena_bytes_at_freeze(used_arena_bytes_at_freeze_)
            , memory_usage_at_freeze(memory_usage_at_freeze_)
        {
        }

        size_t learning_rows;

        /// Bytes that the table's keys and states took in its arenas at the freeze (see
        /// `AggregatedDataVariants::usedArenaBytes`), and the table's tracked memory then, which also counts the heap
        /// memory that its states own (see `AggregatedDataVariants::memoryUsage`). The frozen-table spill guard
        /// measures the growth of the states against both.
        size_t used_arena_bytes_at_freeze;
        size_t memory_usage_at_freeze;

        Action action = Action::Probe;
        [[nodiscard]] bool bypassLocalProbe() const { return action == Action::Bypass; }

        /// A kernel can report probes before staging its last batch. Decide once the whole block
        /// has been staged, so the decision includes the effect of combining misses.
        void recordLocalProbeResults(size_t hits, size_t probe_rows)
        {
            if (action == Action::Probe)
            {
                sampled_hits += hits;
                sampled_rows += probe_rows;
            }
        }

        [[nodiscard]] Action finishProbeWindow(const AggregatedDataVariants & table, bool can_relearn);
        [[nodiscard]] size_t windowRecords() const { return staged_records - records_before_window; }
        [[nodiscard]] bool stagingIsExpensive() const;
        void startWindow()
        {
            sampled_hits = 0;
            sampled_rows = 0;
            rows_before_window = rows;
            records_before_window = staged_records;
        }

        using KeySample = HyperLogLogCounter<12, UInt64, TrivialHash, UInt64>;

        /// After bypass, only new records can tell us whether a fresh table would find frequent keys.
        /// Keep their sample separate from the whole frozen phase's estimate for thawing.
        struct BypassWindow
        {
            BypassWindow(const PartitionedRecordBuffer & buffer, size_t num_partitions);
            void accountSpill(const PartitionedRecordBuffer & buffer);

            /// A window counts net records after combining. A hot partition can confirm quickly.
            /// Repeats spread over many keys need another full window so each key has time to recur.
            static constexpr size_t full_window_records = 65'536;
            static constexpr size_t hot_partition_confirmation_records = 16'384;

            [[nodiscard]] size_t minRecords() const
            {
                return previous_hot_partition ? hot_partition_confirmation_records : full_window_records;
            }

            /// Returns whether to start a new table. Otherwise starts the next sample.
            bool finish(
                const PartitionedRecordBuffer & buffer,
                size_t window_records,
                bool staging_is_expensive,
                IAdaptivePartitionTails * partition_tails);

            KeySample sampled_hashes;

        private:
            /// Counts at the start of the window relative to the current buffer. A negative count
            /// represents records already written to disk in this window.
            VectorWithMemoryTracking<Int64> partition_baseline;
            std::optional<size_t> previous_hot_partition;
            std::optional<KeySample> previous_sample;
        };

        std::unique_ptr<BypassWindow> bypass_window;

        /// Rows and net records since the freeze measure how much the table reduced the input.
        /// Thawing also weighs the cost of these records and estimates how often their keys repeat
        /// from a sparse sample of distinct hashes (see `Aggregator::adaptiveStagingRepeats`).
        size_t rows = 0;
        size_t staged_records = 0;
        size_t staged_bytes = 0;

        /// The staged records at which a lone `count()` under the top-K pruning weighs the pruning again (see
        /// `Aggregator::adaptiveTopKPruningFreesStaging`).
        size_t next_pruning_check = 0;

        [[nodiscard]] size_t getEstimatedStagedKeyCount() const { return estimatedKeys(distinct_sampled_hashes); }

        /// Sampled hashes share their low bits (the sample mask) and may be 32-bit, so they are mixed before
        /// the sketch.
        void addSampledHash(UInt64 hash, bool may_thaw)
        {
            const auto mixed = intHash64(hash);
            if (may_thaw)
                distinct_sampled_hashes.insert(mixed);
            if (bypass_window)
                bypass_window->sampled_hashes.insert(mixed);
        }

        [[nodiscard]] UInt128 estimatedStateGrowth(size_t bytes_per_distinct_input) const
        {
            if (!distinct_sampled_inputs)
                return 0;
            return static_cast<UInt128>(bytes_per_distinct_input) * distinct_sampled_inputs->size() * (adaptive_key_sample_mask + 1);
        }

        /// Adds the hash of a sampled group key together with its aggregate argument tuple.
        void addSampledInputHash(UInt64 hash)
        {
            if (!distinct_sampled_inputs)
                distinct_sampled_inputs = std::make_unique<KeySample>();
            distinct_sampled_inputs->insert(hash);
        }

    private:
        size_t sampled_hits = 0;
        size_t sampled_rows = 0;
        size_t rows_before_window = 0;
        size_t records_before_window = 0;

        [[nodiscard]] static size_t estimatedKeys(const KeySample & sample)
        {
            /// A small set of keys can miss the sample entirely. Count an empty sample as one key.
            return std::max<size_t>(sample.size(), 1) * (adaptive_key_sample_mask + 1);
        }

        KeySample distinct_sampled_hashes;

        /// Distinct argument tuples of the sampled keys estimate the payload a growing set state would retain.
        /// The sketch stays bounded even when a sampled key has arbitrarily many distinct arguments.
        std::unique_ptr<KeySample> distinct_sampled_inputs;
    };

    /// Terminal: the thread aggregates exactly as with the feature off, except that its table goes to disk
    /// through the partitions of the session. It stands down at its thaw, once its own staged stream proves
    /// to repeat its misses (see `Aggregator::adaptiveStagingRepeats`), or at its start, once a prior run
    /// proved it for the query (see `AdaptiveAggregationSession::starts_thawed`).
    struct BaselineState
    {
    };

    using Phase = std::variant<LearningState, FrozenState, BaselineState>;
    Phase phase = LearningState{};

    [[nodiscard]] bool isLearning() const { return std::holds_alternative<LearningState>(phase); }
    [[nodiscard]] bool isFrozen() const { return std::holds_alternative<FrozenState>(phase); }
    [[nodiscard]] bool isBaseline() const { return std::holds_alternative<BaselineState>(phase); }

    [[nodiscard]] bool relearningPending() const
    {
        const auto * frozen = std::get_if<FrozenState>(&phase);
        return frozen && frozen->action == FrozenState::Action::Relearn;
    }

    /// Starts a frozen phase. The tails of an earlier phase go, so a record of this phase replaces only
    /// records whose bytes this phase's thaw evidence counted.
    void freeze(size_t used_arena_bytes_at_freeze, size_t memory_usage_at_freeze)
    {
        const size_t learning_rows = std::get<LearningState>(phase).rows;
        phase.emplace<FrozenState>(learning_rows, used_arena_bytes_at_freeze, memory_usage_at_freeze);
        tails.reset();
    }

    /// Decides what to do on the next block after all misses of this frozen block have been staged.
    void finishFrozenBlock(const AggregatedDataVariants & table, bool can_relearn);

    void learnAgain() { phase = LearningState{}; }
    void standDown() { phase = BaselineState{}; }

    AdaptiveAggregationSessionPtr session;

    /// The number of the producer among the producers of the session, from 0.
    const size_t index;

    /// The keys of the thread under a throw-mode `max_rows_to_group_by`, from its start: the keys that its
    /// tables insert and those that it stages (see `Aggregator::checkEstimatedGroupLimit`). A thawed producer
    /// drops the counter once its table holds nearly all of them (see `Aggregator::advanceAdaptiveProducer`).
    std::unique_ptr<AdaptiveDistinctKeyCounter> distinct_key_counter;

    /// Keep the keys and states in their original arenas until a spill or the bucket merge.
    VectorWithMemoryTracking<std::shared_ptr<AggregatedDataVariants>> completed_tables;
    size_t completed_table_bytes = 0;

    [[nodiscard]] bool completedTablesWorthSpilling(size_t min_bytes) const
    {
        return !completed_tables.empty() && completed_table_bytes >= min_bytes;
    }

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
    AdaptiveKeyRange record_key_range;

    /// The groups the producer wrote to disk and their bytes (see `Aggregator::spillAdaptiveTable`).
    size_t spilled_groups = 0;
    size_t spilled_group_bytes = 0;

    /// `Aggregator::accountAdaptiveTable` estimates the work of merging the states of every table, including
    /// those written to disk. For a top-K it also takes the best floor (see
    /// `AdaptiveAggregationSession::top_k_floor`) and ranks the NULL key (see `AdaptiveTopKNullKey`).
    size_t estimated_merge_work = 0;
    UInt64 top_k_floor = 0;
    AdaptiveTopKAvg top_k_avg;
    AdaptiveTopKNullKey::TableRanks null_key_ranks;

    /// The tracked memory of the producer's table just after a write to disk emptied it. The buffers of an
    /// empty two-level table take megabytes, which another write would not free (see
    /// `Aggregator::adaptiveTableWorthSpilling`).
    size_t emptied_table_bytes = 0;

    /// The current block's misses.
    AdaptiveMissBatch misses;
    /// The ranks of the current block's rows in each ordering column of the aggregation's row selection,
    /// filled as far as the kernel asks for them (see `AdaptiveRowSelectionRanks`).
    std::array<AdaptiveRowSelectionRanks, adaptive_max_ordering_groups> ordering_ranks;
    /// The compared arguments of the current block's rows under the aggregation's row selection (see
    /// `AdaptiveRowArguments`). The tails keep a pointer to them, so they come first.
    AdaptiveRowArguments row_arguments;

    /// The tails of the producer's partitions, into which the misses of a key-only, count or row-selection
    /// aggregation combine (see `AdaptivePartitionTails`). The first frozen block of a phase creates them
    /// (see `getOrCreateTails`). They are reset when the producer retains a completed table, freezes a table,
    /// spills the staged records or hands over `partitions`.
    std::unique_ptr<IAdaptivePartitionTails> tails;

    /// The tails, typed by `RecordKey`, the record key of the aggregation, which the first call of a frozen
    /// phase creates. `compares_arguments` tells that a miss combines only into a record whose rows it
    /// repeats in `row_arguments`, and `ordering_groups` is the number of ordering groups of the row selection
    /// (see `AdaptivePartitionTails`). The caller guarantees that the producer is frozen.
    template <typename RecordKey>
    AdaptivePartitionTails<RecordKey> & getOrCreateTails(bool compares_arguments, size_t ordering_groups)
    {
        if (!tails)
            tails = std::make_unique<AdaptivePartitionTails<RecordKey>>(
                session->layout, *partitions, compares_arguments ? &row_arguments : nullptr, ordering_groups);
        return assert_cast<AdaptivePartitionTails<RecordKey> &>(*tails);
    }

    /// The tails, typed by `RecordKey`, or null when the producer has none.
    template <typename RecordKey>
    AdaptivePartitionTails<RecordKey> * tryGetTails()
    {
        return tails ? &assert_cast<AdaptivePartitionTails<RecordKey> &>(*tails) : nullptr;
    }

    /// The first freeze or table spill allocates the bins. A producer that starts thawed may need them
    /// only at finish. The bins cover all of the producer's tables, so a spill never resets them.
    void ensureTopKBins()
    {
        if (!session->top_k_pruning || top_k_bins.isAllocated() || session->skipCountBins())
            return;
        top_k_bins.allocate(session->top_k_pruning->bound());
    }

    AdaptiveTopKBins top_k_bins;
    BucketTopK::Scratch top_k_scratch;
};

}
