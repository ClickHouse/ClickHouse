#pragma once

#include <Common/PODArray.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/types.h>

#include <atomic>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

class ColumnReplicated;
class IColumn;
class ReadBuffer;

/** What in a query can profit from a `String` column that is read with its repeated values stored once
  * (see `StringDeduplicator`). Finding the repeated values costs about as much as hashing and comparing
  * every value, so it is done only for a column that something takes an advantage of, and the more that
  * advantage is, the fewer repeated values are enough to pay for it.
  */
enum class StringDeduplicationUse : uint8_t
{
    /// Nothing: the repeated values would be found only to be copied back, e.g. to be sent to the client.
    None = 0,
    /// Something that takes every distinct value of a block once, but does about as much work on it
    /// as finding it took: e.g. a `GROUP BY` with the column as its only key.
    RepeatedValuesAreSkipped,
    /// A function that does much more work on a value than that, see `IFunctionBase::isCostlyPerValue`.
    CostlyFunction,
    /// The query asks for every column, whatever uses it (`deduplicate_strings_on_read_unconditionally`).
    Unconditional,
};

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
    explicit StringDeduplicationStats(StringDeduplicationUse use_);

    [[nodiscard]] StringDeduplicationUse getUse() const { return use; }

    /// Returns false when the values turned out to repeat too rarely for the deduplication to pay off.
    [[nodiscard]] bool isEnabled() const { return !disabled.load(std::memory_order_relaxed); }

    /// Whether enough values were read to tell if the deduplication pays off. Until then the values
    /// are read in small batches, so that a column that does not deduplicate is given up soon
    /// by every reader of it.
    [[nodiscard]] bool isEvaluated() const { return values_read.load(std::memory_order_relaxed) >= MIN_VALUES_TO_EVALUATE; }

    /// Account a batch of values that went through the match finder: `stored` of them were not found
    /// and were copied into the column, the rest repeated an earlier value. `stored_bytes` and
    /// `deduplicated_bytes` are the total sizes of the values that were and were not copied.
    void update(size_t values, size_t stored, size_t stored_bytes, size_t deduplicated_bytes) const;

    /// How many values and bytes `values` more values are expected to add to the column,
    /// by what the values read so far added. Zeros if nothing is known yet.
    struct Expectation
    {
        size_t values = 0;
        size_t bytes = 0;
    };

    [[nodiscard]] Expectation getExpectedToBeStored(size_t values) const;

private:
    /// After this many values went through the match finder, it is disabled if more than
    /// `max_stored_values_percent` of them had to be stored.
    static constexpr size_t MIN_VALUES_TO_EVALUATE = 16384;
    /// The expected bytes are used to reserve memory for a batch. Above this, the column grows by doubling as usual.
    static constexpr size_t MAX_EXPECTED_BYTES = 16 * 1024 * 1024;
    const StringDeduplicationUse use;
    const size_t max_stored_values_percent;

    mutable std::atomic<size_t> values_read{0};
    mutable std::atomic<size_t> values_stored{0};
    mutable std::atomic<size_t> bytes_stored{0};
    mutable std::atomic<bool> disabled{false};
};

using StringDeduplicationStatsPtr = std::shared_ptr<const StringDeduplicationStats>;

/// The part of the deduplication of `String` columns that is shared by all readers of a query:
/// the conditions under which a column is tried and the statistics of the columns that were tried.
class StringDeduplicationController
{
public:
    using Uses = UnorderedMapWithMemoryTracking<String, StringDeduplicationUse>;

    /// `uses_` says what the query does with the columns, by their names. If it is not given, every column is tried.
    explicit StringDeduplicationController(double min_compression_ratio_, std::optional<Uses> uses_ = {});

    /// What the query does with the column. A column with no use is not tried.
    [[nodiscard]] StringDeduplicationUse getUse(const String & column_name) const;

    /// Only a column whose data in the part is compressed at least this many times is tried:
    /// a low compression ratio means that there are few repetitions of any kind.
    /// A value not greater than one means that every column is tried.
    [[nodiscard]] double getMinCompressionRatio() const { return min_compression_ratio; }

    StringDeduplicationStatsPtr getStats(const String & column_name);

private:
    const double min_compression_ratio;
    const std::optional<Uses> uses;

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
    [[nodiscard]] bool isEnabled() const;

    /** Which of the rows that the column is going to get are needed by the caller.
      *
      * The reader of a part may know that a row is going to be removed from the column right after
      * it is read: an earlier step of `PREWHERE` has filtered it out. Its value is not looked up,
      * compared or copied then: it is skipped in the stream, and the row refers to an arbitrary
      * value of the column.
      */
    struct RowsFilter
    {
        /// One byte per row of the column, counted from its first row: zero if the value is not needed.
        /// The rows past `size` are needed. No filter if nullptr.
        const UInt8 * data = nullptr;
        size_t size = 0;
        /// How many of the `size` rows are needed.
        size_t num_needed = 0;
        /// No value is needed at all: the rows are read only to be skipped.
        bool skip_all = false;
    };

    /// The filter applies to every column that is read until it is set again, so the caller
    /// has to set an empty one as soon as the rows it described are read.
    void setRowsFilter(const RowsFilter & rows_filter_) { rows_filter = rows_filter_; }

    /// The total size of the values of all rows of the column, the repeated and the skipped ones too:
    /// what was read from the stream to fill it. Known only for the column that this object filled last,
    /// and only while nothing else has changed it.
    [[nodiscard]] std::optional<size_t> tryGetBytesOfValues(const IColumn & column) const;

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
    /// The same while it is not known yet if the column deduplicates well, see `StringDeduplicationStats::isEvaluated`.
    static constexpr size_t MAX_BATCH_SIZE_BEFORE_EVALUATION = 4096;

    /// A column that is used only for skipping its repeated values is read as usual when less than
    /// one in this many rows of the block are needed, see `isEnabled`.
    static constexpr size_t MIN_NEEDED_ROWS_DIVISOR = 4;

    /// `sizes_are_inline` tells that `read_size` reads the size of a value from the stream, where it is
    /// in front of the value: then the values cannot be skipped several at once.
    template <typename SizeReader>
    void deserializeImpl(ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader && read_size, bool sizes_are_inline);

    /// Returns the number of values read, which is less than the limit only at the end of the stream.
    /// `needed` has a byte for each of the `limit` values (zero if the value is to be skipped), or is nullptr
    /// if all of them are needed. With `skip_all` none is.
    template <typename SizeReader>
    size_t deserializeBatch(
        ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader & read_size, bool sizes_are_inline,
        const UInt8 * needed, bool skip_all);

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

    RowsFilter rows_filter;

    /// The column that is being filled, see `tryGetBytesOfValues`.
    const IColumn * current_column = nullptr;
    size_t current_column_rows = 0;
    size_t current_column_bytes = 0;

    /// Rows of the nested column by the hash of their values. A cell is only a hint: it may be stale
    /// (left from another column), so a candidate is checked against the offsets of the column
    /// and is always compared with the value.
    PODArray<Cell> table;

    /// Indexes of the values read by one call.
    PODArray<UInt32> indexes_buffer;
};

}
