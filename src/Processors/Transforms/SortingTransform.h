#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <limits>
#include <memory>

#include <Processors/IProcessor.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/SortDescription.h>
#include <Core/SortCursor.h>
#include <Processors/ISource.h>


namespace DB
{

/// Merges an array of sorted chunks into a stream bounded by `max_merged_block_size` and `limit`.
class MergeSorter
{
public:
    enum class Mode
    {
        PreserveRows,
        /// Rows with equal sort keys form a group. Each input chunk holds at most `group_limit` rows of a
        /// group. The merge keeps the first `group_limit` rows of each group, taking equal keys in chunk order.
        LimitGroupRows,
        /// after limit rows, keep the rows with the key of the last of them
        WithTies,
    };

    /// A block sized by a byte target keeps at least this many rows unless the row limit is smaller, because
    /// smaller blocks cost more in per-block overhead than they save in memory.
    static constexpr size_t MIN_BYTE_SIZED_BLOCK_ROWS = 128;

    /// A nonzero `preferred_block_bytes` reduces the row limit using the average allocated row size.
    /// The byte target is approximate and keeps at least `MIN_BYTE_SIZED_BLOCK_ROWS` rows. Zero disables
    /// byte-based sizing. `group_limit` applies to `Mode::LimitGroupRows` and must be positive.
    /// `max_reserved_rows` caps the rows the merged columns reserve; 0 leaves them to grow as they are filled.
    /// The sparse columns of the keys are materialized; of a payload, with a `limit`, only as its rows are copied.
    MergeSorter(
        SharedHeader header, Chunks chunks_, const PositionalSortDescription & description,
        size_t max_merged_block_size_, UInt64 limit_, Mode mode_ = Mode::PreserveRows, size_t preferred_block_bytes = 0,
        size_t group_limit_ = 1, size_t max_reserved_rows_ = std::numeric_limits<size_t>::max());

    /// Consumes at most `max_merged_block_size` rows. Duplicate-only progress returns columns with zero
    /// rows; an empty chunk marks completion. A nonzero `limit` counts emitted rows.
    Chunk read();

    /// Derives the output row limit from the row and byte targets and the input's average allocation.
    static size_t calculateMaxMergedBlockSize(
        size_t max_block_rows, size_t preferred_block_bytes, size_t input_rows, size_t input_bytes);

    /// Returns the row limit, reduced by the optional byte target using the input's average row size.
    [[nodiscard]] size_t getMaxMergedBlockSize() const { return max_merged_block_size; }

    /// Totals of the inputs after sparse columns and replicated sort columns are materialized.
    [[nodiscard]] size_t getInputRows() const { return input_rows; }
    [[nodiscard]] size_t getInputBytes() const { return input_bytes; }

    /// Whether the bytes of the rows of every column can be counted without `IColumn::byteSizeAt` of an `Array`.
    static bool canCountRowBytes(const Block & header);

    /// The bytes the first `rows` rows of the merge would occupy, found without copying them and stopping once past
    /// `max_bytes`; `size_t(-1)` for a column that cannot be counted, or a sort key a merge materializes.
    static size_t byteSizeOfMergedRows(
        const Block & header,
        const Chunks & chunks,
        const PositionalSortDescription & description,
        size_t rows,
        size_t max_bytes);

    /// The bytes of the rows of the chunks as a merge copies them out, into full columns: of a sparse payload, as
    /// full, whether plain, in a `Tuple`, or under `Replicated`, whose nested column is read as full.
    static size_t materializedBytesOf(const Chunks & chunks);

private:
    Chunks chunks;
    size_t max_merged_block_size;
    size_t input_rows = 0;
    size_t input_bytes = 0;
    UInt64 limit;
    const Mode mode;
    const size_t group_limit;
    const size_t max_reserved_rows;
    SortQueueVariants queue_variants;
    size_t total_merged_rows = 0;
    size_t total_input_rows = 0;

    SortCursorImpls cursors;

    /// The last row whose key decides whether the next row repeats it: the last emitted row with a group
    /// limit of one, the last consumed row otherwise. Input columns remain owned by `chunks` until merging
    /// finishes. The row position is saved separately because the source cursor advances after its rows
    /// are consumed.
    SortCursorImpl * last_key_cursor = nullptr;
    size_t last_key_row = 0;
    /// Rows of the last group consumed so far, counted with a group limit above one.
    size_t last_key_rows = 0;

    /// A column that has the same fixed-size type in every input chunk; `mergeBatchImpl` writes its values in place.
    struct FixedSizeColumn
    {
        size_t position = 0;
        size_t value_size = 0;
        /// Data of the column in every input chunk, in the order of `cursors`.
        VectorWithMemoryTracking<const char *> chunk_data;
    };

    VectorWithMemoryTracking<FixedSizeColumn> fixed_size_columns;
    /// Positions of the remaining columns, and for each the index of its sources, `NO_SOURCES` when no chunk holds a
    /// sparse column there: such a column is copied without a source.
    VectorWithMemoryTracking<size_t> other_columns;
    VectorWithMemoryTracking<size_t> source_column_index;
    static constexpr size_t NO_SOURCES = std::numeric_limits<size_t>::max();
    /// The number of the columns that have sources.
    size_t source_columns = 0;
    /// Output data of `fixed_size_columns` in the current call of `mergeBatchImpl`.
    VectorWithMemoryTracking<char *> fixed_size_output;

    /// Where the copying from a sparse column stands: its offsets, its values and the first offset that no run has passed
    /// yet. The rows of a source only advance, so a run goes on from there instead of searching for its start.
    struct SparseCursor
    {
        const UInt64 * offsets = nullptr;
        const IColumn * values = nullptr;
        size_t num_offsets = 0;
        size_t next = 0;
    };

    /// What a source needs beyond the cursor of a sparse column.
    struct SparseState
    {
        /// One for every sparse column of the `Tuple` that the source holds, in the order they are met.
        VectorWithMemoryTracking<SparseCursor> tuple_cursors;
        /// The column converted once, its indexes kept, when it holds a sparse one under `Replicated`.
        ColumnPtr converted;
    };

    /// A column of a cursor as the merge inserts from it, found once. Only a column that has sources has them.
    struct Source
    {
        const IColumn * column = nullptr;
        bool holds_sparse = false;
        /// `column` is a sparse column itself, not a `Tuple` holding sparse ones.
        bool plain_sparse = false;
        /// Where the previous run stopped in the sparse column.
        SparseCursor cursor;
        /// For a `Tuple` holding sparse ones, or for a column holding one under `Replicated`.
        std::unique_ptr<SparseState> state;
    };

    /// For every cursor and column that has sources, made by the first `sourceOf`.
    VectorWithMemoryTracking<Source> sources;
    /// Whether every chunk holds the column as a `Replicated` one with a sparse nested one of the same structure:
    /// the merged column keeps the structure, and its rows are inserted as they are, without a source.
    VectorWithMemoryTracking<bool> nested_stays_sparse;

    Source & sourceOf(size_t cursor, size_t position);

    /// Appends the rows [start, start + length) of a source to `merged`, a full column: the default rows of a sparse
    /// column are counted up in `defaults`, the other rows are copied as they come.
    static void insertRowsFromSource(IColumn & merged, Source & source, size_t start, size_t length, size_t & defaults);
    static void insertRowsMaterializing(IColumn & merged, Source & source, size_t start, size_t length);
    static void insertRowsFromSparseColumn(
        IColumn & merged,
        const IColumn & column,
        size_t start,
        size_t length,
        size_t & defaults,
        VectorWithMemoryTracking<SparseCursor> & cursors,
        size_t & next_cursor);
    static ALWAYS_INLINE void insertRowsFromPlainSparse(
        IColumn & merged, SparseCursor & cursor, size_t start, size_t length, size_t & defaults);

    void initFixedSizeColumns();

    template <Mode merge_mode, typename TSortingQueue>
    Chunk mergeBatchImpl(TSortingQueue & queue);

    struct GroupLimitedRows
    {
        size_t consumed_rows = 0;
        size_t inserted_rows = 0;
    };

    /// Consumes rows of a batch in order, inserting those that keep their key within `group_limit`.
    /// Stops early once `max_rows` rows are inserted.
    template <typename Cursor>
    GroupLimitedRows insertRowsWithinGroupLimit(
        Cursor & current, size_t first_row, size_t batch_size, size_t max_rows, MutableColumns & merged_columns);

    [[nodiscard]] MutableColumns createMergedColumns() const;

};


class MergeSorterSource final : public ISource
{
public:
    MergeSorterSource(
        SharedHeader header, Chunks chunks, const PositionalSortDescription & description, size_t max_merged_block_size,
        UInt64 limit, MergeSorter::Mode mode = MergeSorter::Mode::PreserveRows, size_t preferred_block_bytes = 0,
        size_t group_limit = 1)
        : ISource(header)
        , merge_sorter(header, std::move(chunks), description, max_merged_block_size, limit, mode, preferred_block_bytes, group_limit)
    {
    }

    String getName() const override { return "MergeSorterSource"; }

    void cancel(CancelReason reason) noexcept override;
    using ISource::cancel;

    /// These rows were already counted when they were read from the original source.
    std::optional<ReadProgress> getReadProgress() override { return std::nullopt; }

protected:
    Chunk generate() override { return merge_sorter.read(); }

private:
    MergeSorter merge_sorter;
};

/// Provides the sorting processor lifecycle shared by `MergeSortingTransform` and `FinishSortingTransform`.
class SortingTransform : public IProcessor
{
public:
    /// A nonzero `limit_` allows returning only that many rows from the beginning of the sorted result.
    SortingTransform(SharedHeader header,
        const PositionalSortDescription & description_,
        size_t max_merged_block_size_,
        UInt64 limit_,
        bool increase_sort_description_compile_attempts);

    ~SortingTransform() override;

protected:
    Status prepare() final;
    void work() final;

    virtual void consume(Chunk chunk) = 0;
    virtual void generate() = 0;
    virtual void serialize();
    virtual Status prepareSerialize();

    PositionalSortDescription description;
    size_t max_merged_block_size;
    const UInt64 limit;

    /// Holds the header without constant columns. Removing constants avoids excessive virtual calls
    /// during sorting and lets temporary files use the `Native` format, which cannot serialize
    /// `ColumnConst`. The original input header supplies their values when output chunks are restored.
    Block header_without_constants;

    /// Marks columns that are constant in the input header and must be removed from incoming chunks.
    VectorWithMemoryTracking<bool> const_columns_to_remove;
    /// The position in `header_without_constants` of each column of the input header that is not constant.
    ColumnNumbers positions_without_constants;

    /// Drops the constant columns and moves the others to their positions in `header_without_constants`.
    [[nodiscard]] PositionalSortDescription removeConstantsFromDescription(PositionalSortDescription sort_description) const;

    void removeConstColumns(Chunk & chunk);
    void enrichChunkWithConstants(Chunk & chunk);

    enum class Stage : uint8_t
    {
        Consume = 0,
        Generate,
        Serialize,
    };

    Stage stage = Stage::Consume;

    bool generated_prefix = false;
    Chunk current_chunk;
    Chunk generated_chunk;
    Chunks chunks;

    std::unique_ptr<MergeSorter> merge_sorter;
    Processors processors;

private:
    Status prepareConsume();
    Status prepareGenerate();
};

}
