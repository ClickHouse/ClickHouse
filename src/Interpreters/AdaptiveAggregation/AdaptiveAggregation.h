#pragma once

#include <cstddef>
#include <memory>
#include <string_view>
#include <vector>

namespace DB
{

/// The staged records route by the two-level bucket of their key's hash, and their partitions nest in those
/// buckets, so the staging and the merge come in the same 256 buckets as the two-level hash tables.
inline constexpr size_t ADAPTIVE_AGGREGATION_NUM_BUCKETS = 256;

/// Shared state of the adaptive aggregation.
/// One instance per aggregation, created by `AggregatingStep` through `Aggregator::createAdaptiveSession`
/// when the query qualifies, owned by `ManyAggregatedData` and shared by all its transforms.
///
/// Production phase: every thread aggregates into its own local hash table as usual, until the table holds
/// `adaptive_aggregator_freeze_threshold` keys and freezes. From that point a row whose key the table already
/// holds (a frequent key, learned for free from the first rows) keeps aggregating in place with zero
/// coordination, while a miss (a rare key) is not inserted anywhere: it becomes a delayed record, appended to
/// the thread's own buffer of the partition its key's hash falls in. A partition is a slice of a two-level
/// bucket. A record carries the key's bytes, plus the number of its rows when the only aggregate is `count`,
/// or the row's aggregate-argument values otherwise. A miss of the key of the last record in its partition
/// combines into that record (see `AdaptivePartitionTails`): a count record counts it, a key-only record
/// takes it for free, and when every aggregate depends on only some rows of its group, the record keeps the
/// rows they need and the number of rows for a `count` (see `AdaptiveRowSelection`). Variable-length records
/// also carry the hash; fixed-stride records omit it because rehashing a fixed-width key costs less than
/// storing and reading the extra bytes. Records never point into the source block, so the block is released.
///
/// The byte bound of the freeze measures the table's hash-table buffer, the cells that every probe
/// walks, so wide cells freeze the table before its key count would. The memory of the states is no
/// bound: it grows through the keys that the table already holds, which a freeze does not stop, so a
/// few groups with growing states, such as `uniqExact` per region, keep learning. Each table freezes
/// on its own bounds alone: a bound on the memory of the whole aggregation would let the growth of
/// some tables freeze the others. A table that reaches no bound is small and keeps learning, like a
/// small baseline table.
///
/// One guard hands the work back to the baseline path when freezing cannot pay: when a thread's
/// staged stream proves to repeat the same keys over and over, the thread thaws its table. A key's
/// first staged record is the price of storing it once; every repeat is bytes the baseline would
/// have absorbed as a cheap in-place update. The thaw therefore fires once the wasted staged bytes
/// per distinct key exceed a bound, which stands repetitive streams down early in proportion to how
/// heavy their keys and arguments are. Unless the aggregation has a single input stream, it fires
/// only while the staged records are a fair share of the thread's rows: a table that absorbs nearly
/// every row in place loses little to a sliver of repeated misses. Once at least half of the frozen
/// threads of a run thaw, the hash-table statistics keep that verdict, and the threads of the later
/// runs of the query start thawed.
///
/// Over the external-aggregation threshold a thread writes its staged records to disk, and its local
/// table as well once that frees enough memory: a frozen table takes no new keys, so only the growth
/// of its states counts. A table goes to disk group by group. Each group becomes a record of its key
/// and its serialized aggregate states, and joins the staged records of the partition that its key's
/// hash falls in. The thread then goes on with an empty table: a thawed thread aggregates into it as
/// before, and any other learns its keys again.
///
/// At the end of input each thread hands its partitions to the session and indexes its local table's cells
/// by partition. Each merge task takes a few partitions of its bucket at a time to keep the merge table in
/// cache. It merges the records from disk and memory with the local cells in those partitions, converts the
/// table into chunks and frees the staged records as it goes.
///
/// For a top-K by `count`, `uniqExact`, `uniqExactIf`, `max` or `min`, the tasks share a threshold (see
/// `AdaptiveTopKThreshold`). Each conversion drops groups ranked worse than the threshold. The merge skips
/// partitions, records and cells whose groups cannot reach the top (see `AdaptiveTopKPruning`). For
/// ascending counts it skips the remaining units once the top is settled.
///
/// The net effect: frequent keys stay in small cache-resident tables, and a rare key is stored
/// and emplaced exactly once, by one thread, instead of once per thread that saw it.
struct AdaptiveAggregationSession;
using AdaptiveAggregationSessionPtr = std::shared_ptr<AdaptiveAggregationSession>;

/// Per-transform context of the adaptive aggregation: the thread's lifecycle phase, its staged records, and the
/// per-block staging of the missed rows.
struct AdaptiveAggregationProducer;

/// The distinct-key estimate of an adaptive aggregation thread under a throw-mode `max_rows_to_group_by`.
class AdaptiveDistinctKeyCounter;

/// The record layout of the aggregate arguments that general payloads stage.
struct AdaptiveArgumentLayout;

/// The rows of their groups on which the aggregate functions of an aggregation depend, which let the misses
/// of a key combine into one record.
struct AdaptiveRowSelection;

/// What the record writer staged beyond the fixed parts of a batch's records, for the accounting of the batch.
struct AdaptiveStagedBytes;

/// How a frozen local table took the rows of a block: the hits, and the rows of the NULL key.
struct AdaptiveLocalProbes;

/// An adaptive merge task: the bucket it merged last and the working memory it keeps across its buckets.
struct AdaptiveMergeTask;

/// Pruning by upper bounds on group ranks and the bins each producer fills for it.
class AdaptiveTopKPruning;
class AdaptiveTopKCountBins;

/// How a session divides the buckets into partitions, for its staged records and the producers' cell indexes.
class AdaptivePartitionLayout;

/// The threshold of a top-K by `count`, `uniqExact`, `uniqExactIf`, `max` or `min` that the merge threads share.
class AdaptiveTopKThreshold;

/// A spilled group stores its key in `KeyFormat` followed by its aggregate states.
template <typename KeyFormat>
struct SpilledGroupRecord;

/// The states of a group that went to disk with its table, as the merge reads them from the group's record.
struct SpilledGroupStates;

/// The records of one partition as contiguous byte ranges of whole records: a producer's chunk of staged records, or
/// a block read back from a spill stream.
using AdaptiveRecordRanges = std::vector<std::string_view>;

}
