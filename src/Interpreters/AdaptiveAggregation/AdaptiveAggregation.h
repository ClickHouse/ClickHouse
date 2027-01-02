#pragma once

#include <cstddef>
#include <memory>
#include <span>
#include <string_view>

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
/// rows they need and the number of rows for a `count` (see `AdaptiveRowSelection`). A variable-length key
/// also carries the hash, except for the byte that selects its bucket. Rehashing a fixed-width key costs
/// less than storing and reading the extra bytes. Records never point into the source block, so the block
/// is released.
///
/// The byte bound of the freeze measures the table's hash-table buffer, the cells that every probe
/// walks, so wide cells freeze the table before its key count would. The memory of the states is no
/// bound: it grows through the keys that the table already holds, which a freeze does not stop, so a
/// few groups with growing states, such as `uniqExact` per region, keep learning. Each table freezes
/// on its own bounds alone: a bound on the memory of the whole aggregation would let the growth of
/// some tables freeze the others. A table that reaches no bound is small and keeps learning, like a
/// small baseline table.
///
/// When a useful table stops getting hits and combining misses leaves too many records, a thread
/// can keep the table for the merge and start learning in a new one on the next block.
/// While bypassing lookups, the thread watches for a partition receiving at least a quarter of
/// the records or for keys repeating across partitions. It checks the next window and retries
/// combining misses when possible before starting a new table. When that table freezes, the
/// thread probes it as usual.
///
/// If the thread keeps its table and the staged stream repeats the same keys over and over, it
/// can thaw the table and return to the baseline path. A key's first staged record is the price
/// of storing it once. The baseline would absorb each repeat as a cheap in-place update.
/// The thread thaws when those extra bytes per distinct key exceed a bound, so heavier keys and
/// arguments make it thaw sooner. With several input streams, the staged records must also account
/// for a substantial share of the thread's rows. A table that absorbs nearly every row in place
/// loses little to a few repeated misses. Once at least half of the threads that froze thawed on that
/// evidence, a frozen thread whose staged records repeat their keys more than twice thaws as well, with
/// neither the bound nor the share: its stream is cut from the same scan. If at least half the threads
/// that froze a table thaw it, the hash-table statistics remember that verdict so later runs of the
/// query start thawed.
///
/// Over the external-aggregation threshold a thread writes staged records, completed tables and its
/// current table to disk when each write frees enough memory. A frozen current table takes no new keys,
/// so only the growth of its states counts. Each group becomes a record of its key and serialized states
/// in the partition of its hash. Only a spill of the current table leaves the thread with an empty one.
/// A thawed thread aggregates into it as before, and any other learns its keys again.
///
/// At the end of input each thread hands its partitions and completed tables to the session and indexes
/// the cells of its single-level tables by partition. Each merge task takes a few partitions of its bucket
/// at a time to keep the merge table in cache. It merges the records from disk and memory with the local
/// cells in those partitions, converts the table into chunks and frees the staged records as it goes.
///
/// For a top-K with bounds on the ranks of partial groups, the tasks share a threshold (see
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
class AdaptiveTopKBins;

/// How a session divides the buckets into partitions, for its staged records and the producers' cell indexes.
class AdaptivePartitionLayout;

/// The top-K threshold that the merge threads share.
class AdaptiveTopKThreshold;

/// A spilled group stores its key in `KeyFormat` followed by its aggregate states.
template <typename KeyFormat>
struct SpilledGroupRecord;

/// The states of a group that went to disk with its table, as the merge reads them from the group's record.
struct SpilledGroupStates;

/// The merge reads whole records from one partition at a time. Its bucket supplies a byte of each
/// stored hash, both for the producers' chunks in memory and for a block read back from disk.
struct AdaptiveRecordRanges
{
    std::span<const std::string_view> chunks;
    size_t bucket;
};

}
