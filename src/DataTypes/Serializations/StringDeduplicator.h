#pragma once

#include <Common/PODArray.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/types.h>

#include <atomic>
#include <limits>
#include <memory>
#include <mutex>

namespace DB
{

class ColumnReplicated;
class ReadBuffer;

/** How well the values of one `String` column deduplicate, see `StringDeduplicator`.
  *
  * A single object is shared by all readers of the column within one query. When too few of the
  * values read so far repeated an earlier value, the deduplication is disabled for the rest of the
  * query: the readers then read the column as an ordinary `ColumnString`, and the rest of a block
  * that is being read at that moment is stored without looking for repetitions.
  */
class StringDeduplicationStats
{
public:
    /// Returns false when the values turned out to repeat too rarely for the deduplication to pay off.
    [[nodiscard]] bool isEnabled() const { return !disabled.load(std::memory_order_relaxed); }

    /// Account a batch of values that went through the match finder: `stored` of them were not found
    /// and were copied into the column, the rest repeated an earlier value. `deduplicated_bytes` is
    /// the total size of the values that were not copied.
    void update(size_t values, size_t stored, size_t deduplicated_bytes) const;

private:
    /// After this many values went through the match finder, it is disabled if more than
    /// `MAX_STORED_VALUES_PERCENT` of them had to be stored.
    static constexpr size_t MIN_VALUES_TO_EVALUATE = 65536;
    static constexpr size_t MAX_STORED_VALUES_PERCENT = 50;

    mutable std::atomic<size_t> values_read{0};
    mutable std::atomic<size_t> values_stored{0};
    mutable std::atomic<bool> disabled{false};
};

using StringDeduplicationStatsPtr = std::shared_ptr<const StringDeduplicationStats>;

/// The part of the deduplication of `String` columns that is shared by all readers of a query:
/// the conditions under which a column is tried and the statistics of the columns that were tried.
class StringDeduplicationController
{
public:
    explicit StringDeduplicationController(double min_compression_ratio_) : min_compression_ratio(min_compression_ratio_) {}

    /// Only a column whose data in the part is compressed at least this many times is tried:
    /// a low compression ratio means that there are few repetitions of any kind.
    /// A value not greater than one means that every column is tried.
    [[nodiscard]] double getMinCompressionRatio() const { return min_compression_ratio; }

    StringDeduplicationStatsPtr getStats(const String & column_name);

private:
    const double min_compression_ratio;

    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, StringDeduplicationStatsPtr> stats_by_column;
};

/** Finds repeated values of a `String` column while the column is deserialized, so that a repeated
  * value is not copied: the column is read into a `ColumnReplicated`, whose nested `ColumnString`
  * holds every distinct value once (almost, see below) and whose indexes say which of them every row is.
  *
  * This is a match finder of the kind an LZ77 compressor has, only simpler, because it looks for
  * whole values rather than for arbitrary substrings: a small hash table maps a hash of a value
  * (calculated from its first bytes, its last bytes and its size) to the row of the nested column
  * that holds the most recent value with that hash. A value read from the stream is compared with
  * that single candidate; if they are equal, only the row number is recorded. Otherwise the value
  * is appended to the nested column and replaces the candidate. So a value may still be stored
  * more than once, when it was evicted from the table between its occurrences.
  *
  * A cell of the table also keeps more bits of the hash and the place of the value in the nested column,
  * so that a different value is rejected without looking at the column, which would be a cache miss,
  * and an equal one is compared without first loading its place from the offsets.
  *
  * The object is owned by a reader of one column of one part and is not thread-safe.
  */
class StringDeduplicator
{
public:
    explicit StringDeduplicator(StringDeduplicationStatsPtr stats_);

    /// Whether the next block of the column should be read with deduplication.
    [[nodiscard]] bool isEnabled() const { return stats->isEnabled(); }

    /// Reads up to `limit` values (stops at the end of the stream), each one as a size in the
    /// `VarUInt` format followed by the bytes, and appends them to the column.
    void deserializeWithInlineSizes(ColumnReplicated & column, ReadBuffer & istr, size_t limit);

    /// Reads `num_values` values, whose bytes are concatenated in the stream and whose sizes are
    /// already known, and appends them to the column.
    void deserializeWithKnownSizes(ColumnReplicated & column, ReadBuffer & istr, const UInt64 * sizes, size_t num_values);

private:
    static constexpr size_t TABLE_BITS = 12;
    static constexpr size_t TABLE_SIZE = 1ULL << TABLE_BITS;
    static constexpr UInt32 NO_ROW = std::numeric_limits<UInt32>::max();

    /// The values are read in batches of at most this many: it bounds the buffer of indexes.
    static constexpr size_t MAX_BATCH_SIZE = 65536;

    template <typename SizeReader>
    void deserializeImpl(ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader && read_size);

    /// Returns the number of values read, which is less than the limit only at the end of the stream.
    template <typename SizeReader>
    size_t deserializeBatch(ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader & read_size);

    struct Cell
    {
        /// The row of the nested column.
        UInt32 row;
        /// The bits of the hash that are not used for the number of the cell.
        UInt32 tag;
        /// Where the value of the row is in the characters of the nested column.
        UInt32 begin;
        UInt32 size;
    };

    StringDeduplicationStatsPtr stats;

    /// Rows of the nested column by the hash of their values. A cell is only a hint: it may be stale
    /// (left from another column), so a candidate is checked against the offsets of the column
    /// and is always compared with the value.
    PODArray<Cell> table;

    /// Indexes of the values read by one call.
    PODArray<UInt32> indexes_buffer;
};

}
