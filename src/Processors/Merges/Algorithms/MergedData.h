#pragma once

#include <array>

#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Chunk.h>
#include <Processors/Merges/Algorithms/IMergingAlgorithm.h>

namespace DB
{

class Block;

/// Class which represents current merging chunk of data.
/// Also it calculates the number of merged rows and other profile info.
class MergedData
{
public:
    explicit MergedData(bool use_average_block_size_, UInt64 max_block_size_, UInt64 max_block_size_bytes_, std::optional<size_t> max_dynamic_subcolumns_)
        : max_block_size(max_block_size_), max_block_size_bytes(max_block_size_bytes_), use_average_block_size(use_average_block_size_), max_dynamic_subcolumns(max_dynamic_subcolumns_)
    {
    }

    virtual void initialize(const Block & header, const IMergingAlgorithm::Inputs & inputs);

    /// Pull will be called at next prepare call.
    void flush() { need_flush = true; }

    void insertRow(const ColumnRawPtrs & raw_columns, size_t row, size_t block_size);

    /// The same as `insertRows` for the columns of the current chunk of a source, but the rows can be inserted
    /// later, with the next ones, by `flushRows`: then each column inserts them with one call. The columns of the source
    /// must not change until then: call `flushRows` before the chunk of a source is replaced.
    void insertRowsDeferred(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size);

    /// Inserts the rows of `insertRowsDeferred` into the columns. Inline: `insertRow` and `insertRows` call it for every row.
    void flushRows()
    {
        if (num_deferred_ranges)
            flushDeferredRows();
    }

    void insertRows(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size);

    void insertChunk(Chunk && chunk, size_t rows_size);

    Chunk pull();

    [[nodiscard]] bool hasEnoughRows() const;
    /// `hasEnoughRows` that uses the count enabled by `enableFixedSizeByteCount`.
    [[nodiscard]] bool hasEnoughRowsWithFixedSizeByteCount() const;

    [[nodiscard]] size_t rowsToInsertBeforeFlush(
        const ColumnRawPtrs & raw_columns,
        size_t start_index,
        size_t max_rows,
        size_t block_size) const;

    [[nodiscard]] UInt64 mergedRows() const { return merged_rows; }
    [[nodiscard]] UInt64 totalMergedRows() const { return total_merged_rows; }
    [[nodiscard]] UInt64 totalChunks() const { return total_chunks; }
    [[nodiscard]] UInt64 totalAllocatedBytes() const { return total_allocated_bytes; }
    [[nodiscard]] UInt64 maxBlockSize() const { return max_block_size; }

    [[nodiscard]] IMergingAlgorithm::MergedStats getMergedStats() const { return {.bytes = total_allocated_bytes, .rows = total_merged_rows, .blocks = total_chunks}; }

    /// Hint for the row-by-row insertion fast path. When the merge cannot receive any
    /// `ColumnReplicated` input (no source column is replicated, e.g. a plain sort with no JOIN),
    /// `insertRow` / `insertRows` skip the per-row `isReplicated()` wrapping check. Defaults to
    /// `true`, so every algorithm keeps the wrapping behavior unless it explicitly opts out. An
    /// algorithm that lowers this to `false` MUST raise it back to `true` before any replicated
    /// column can reach `insertRow` (e.g. from a late-arriving chunk in `consume`).
    void setMayHaveReplicatedColumns(bool value) { may_have_replicated_columns = value; }
    [[nodiscard]] bool mayHaveReplicatedColumns() const { return may_have_replicated_columns; }

    /// Whether some column of the chunk, or of the chunk of some input, is a `ColumnReplicated`.
    [[nodiscard]] static bool hasReplicatedColumns(const Chunk & chunk);
    [[nodiscard]] static bool hasReplicatedColumns(const IMergingAlgorithm::Inputs & inputs);

    /// Count the columns whose values have a fixed size (`ColumnPlanes::Shape::Fixed`) in `hasEnoughRowsWithFixedSizeByteCount`
    /// and `rowsToInsertBeforeFlush` from `merged_rows`. Applies only while `mayHaveReplicatedColumns() == false`.
    void enableFixedSizeByteCount();

    virtual ~MergedData() = default;

protected:
    MutableColumns columns;

    UInt64 sum_blocks_granularity = 0;
    UInt64 merged_rows = 0;
    UInt64 total_merged_rows = 0;
    UInt64 total_chunks = 0;
    UInt64 total_allocated_bytes = 0;

    const UInt64 max_block_size = 0;
    const UInt64 max_block_size_bytes = 0;
    const bool use_average_block_size = false;
    const std::optional<size_t> max_dynamic_subcolumns;

    bool need_flush = false;

    /// See `setMayHaveReplicatedColumns`. Conservative default keeps the wrapping check.
    bool may_have_replicated_columns = true;

    /// See `enableFixedSizeByteCount`.
    bool fixed_size_byte_count_enabled = false;
    /// Enabled and at least one of `columns` has fixed-size values.
    bool count_fixed_size_bytes = false;
    size_t fixed_size_bytes_per_row = 0;
    size_t fixed_size_base_bytes = 0;
    /// Positions of the columns without fixed-size values.
    VectorWithMemoryTracking<size_t> other_columns;

    void classifyFixedSizeColumns();
    /// Out of line, so that `hasEnoughRowsWithFixedSizeByteCount` stays small enough to be inlined into the merge loops.
    [[nodiscard]] bool hasEnoughFixedSizeBytes() const;
    template <bool with_fixed_size_byte_count>
    [[nodiscard]] bool hasEnoughRowsImpl() const;

private:
    static constexpr size_t max_deferred_ranges = 256;

    /// A range of `insertRowsDeferred` that is not inserted yet.
    struct DeferredRange
    {
        const ColumnRawPtrs * columns = nullptr;
        size_t start = 0;
        size_t length = 0;
    };
    std::array<DeferredRange, max_deferred_ranges> deferred_ranges;
    size_t num_deferred_ranges = 0;
    /// The ranges of `deferred_ranges` in one column, for `flushRows`.
    std::array<IColumn::SourceRange, max_deferred_ranges> column_ranges;

    /// A column with more bytes per row than this inserts the rows of `insertRowsDeferred` at once, see `initialize`.
    static constexpr size_t max_deferred_bytes_per_row = 192;

    VectorWithMemoryTracking<size_t> immediate_columns;
    VectorWithMemoryTracking<size_t> deferred_columns;

    void insertRowsDeferredSlow(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size);
    void flushDeferredRows();
    void deferRows(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size);
};

}
