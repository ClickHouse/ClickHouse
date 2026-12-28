#pragma once
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>

namespace DB
{

using RangeReaders = std::vector<MergeTreeRangeReader>;

/// A column of the block that a patch part updates.
struct ColumnToPatch
{
    String name;
    DataTypePtr type_in_patch;
    /// The column of the patch with the new values: another column if the patch lacks the subcolumn `name`.
    String source_name;
};

using ColumnsToPatch = VectorWithMemoryTracking<ColumnToPatch>;
/// The patches that are not applied to the block yet: the columns to update for each patch reader.
using PendingPatches = VectorWithMemoryTracking<ColumnsToPatch>;

/// The values that patches wrote to a column in another type than the block has it, and the rows where they are the latest.
struct PatchedColumn
{
    ColumnWithTypeAndName column;
    IColumn::Filter rows;
};

using PatchedColumns = VectorWithMemoryTracking<PatchedColumn>;

/// How the steps of the chain use the columns (by names in storage), starting from some reader.
struct ColumnsUsage
{
    /// An on-fly mutation overwrites these columns before anything reads them.
    NameSet overwritten;
    /// The data versions as of which the columns are read or overwritten next. The other columns are needed with all patches.
    UnorderedMapWithMemoryTracking<String, UInt64> versions;

    void addRead(const String & name, std::optional<UInt64> version);
    void addOverwrite(const String & name, std::optional<UInt64> version);
};

/// Cached for the same reason as `getMergeTreeRangeReaderLogger`: a readers chain is built for every
/// read task, and `getLogger` would take a process-global mutex each time.
LoggerPtr getMergeTreeReadersChainLogger();

class MergeTreeReadersChain
{
public:
    MergeTreeReadersChain() = default;
    MergeTreeReadersChain(RangeReaders range_readers_, MergeTreePatchReaders patch_readers_);
    [[nodiscard]] bool isInitialized() const { return is_initialized; }

    using ReadResult = MergeTreeRangeReader::ReadResult;

    ReadResult
    read(size_t max_rows, MarkRanges & ranges, std::vector<MarkRanges> & patch_ranges, size_t max_stripe_block_rows = 0);

    [[nodiscard]] size_t numReadRowsInCurrentGranule() const;
    [[nodiscard]] size_t numPendingRowsInCurrentGranule() const;
    [[nodiscard]] size_t numRowsInCurrentGranule() const;
    [[nodiscard]] size_t currentMark() const;

    [[nodiscard]] const Block & getSampleBlock() const;
    [[nodiscard]] bool isCurrentRangeFinished() const;
    /// Whether a PREWHERE step threw while evaluating its actions, rather than while reading or filtering.
    [[nodiscard]] bool prewhereEvaluationFailed() const { return prewhere_evaluation_failed; }

    /// Marks of the granules counted in `GranulesSkippedByPrewhereReaders` since the previous call.
    [[nodiscard]] MarkRanges takePrewhereDroppedMarks() { return std::exchange(prewhere_dropped_marks, {}); }

private:
    /// Executes actions required before PREWHERE, such as alter conversions and filling defaults.
    void executeActionsBeforePrewhere(
        ReadResult & result,
        Columns & read_columns,
        size_t reader_index,
        const Block & previous_header,
        size_t num_read_rows) const;

    /// Evaluates default expressions for columns that are absent in part, and for `rows_to_fill` of the other columns.
    void evaluateMissingDefaults(
        const MergeTreeRangeReader & range_reader,
        const ReadResult & result,
        const Block & previous_header,
        const Block & rows_to_fill,
        Columns & columns) const;

    /// Whether the later readers may need the columns that the step of the reader projects out.
    [[nodiscard]] bool keepsProjectedColumns(size_t reader_index) const;

    void executePrewhereActions(
        MergeTreeRangeReader & reader,
        ReadResult & result,
        const Block & previous_header,
        bool is_last_reader,
        bool keep_additional_columns);

    void readPatches(const Block & result_header, std::vector<MarkRanges> & patch_ranges, ReadResult & read_result);

    /// Materializes the sort-key result columns of MergeOnKey patches.
    /// Returns the main block used for key comparisons.
    Block executeSortingKeyExpressions(const Block & result_header, ReadResult & read_result);

    void addPatchVirtuals(Block & to, const Block & from) const;
    void addPatchVirtuals(ReadResult & result, const Block & header) const;
    void applyPatchesAfterReader(ReadResult & result, size_t reader_index);

    /// The patches that bring the columns of the block to the versions of their next usage. If the columns were already used
    /// by a previous step, they have the patches up to the versions of `previous_usage`, otherwise it is null.
    [[nodiscard]] PendingPatches getPendingPatches(
        const Block & block, const ColumnsUsage * previous_usage, const ColumnsUsage & usage) const;

    /// Applies the pending patches to the columns that the block has in the same type as the patch.
    void applyPatchesInPlace(
        Block & block, Block & versions_block, const Block & key_columns, UInt64 source_data_version, PendingPatches & pending_patches) const;

    /// Applies all pending patches. The values written in other types than the block has are returned: only the latest value
    /// of a row may be converted, so `mergePatchedColumns` adds them to the block after the columns of the part are converted.
    /// The updated rows are removed from `rows_to_fill`, which have to be filled from the `DEFAULT` of the column.
    [[nodiscard]] PatchedColumns applyPatches(
        Block & block, Block & versions_block, const Block & key_columns, UInt64 source_data_version,
        size_t num_rows, PendingPatches & pending_patches, Block & rows_to_fill) const;

    /// Adds the columns that patches update and the part does not have. All their rows are added to `rows_to_fill`.
    /// Returns their positions.
    static VectorWithMemoryTracking<size_t> addMissingColumnsToPatch(
        Block & block, const PendingPatches & pending_patches, size_t num_rows, Block & rows_to_fill);

    /// The rows of each column whose values in the block are replaced by `patched_columns`, see `setRowsOfColumn`.
    static Block getOverwrittenRows(const PatchedColumns & patched_columns);

    /// Converts the values to the types of the block. A NULL written before `ALTER MODIFY COLUMN` to a type without NULLs
    /// is not a value of the column, so its row is added to `rows_to_fill`.
    static void mergePatchedColumns(Block & block, const PatchedColumns & patched_columns, Block & rows_to_fill);

    RangeReaders range_readers;
    /// The readers of `range_readers` that read columns, not only a filter: see `MergeTreeRangeReader::startReadingChain`.
    std::vector<IMergeTreeReader *> columns_cache_readers;
    MergeTreePatchReaders patch_readers;
    std::vector<std::deque<PatchReadResultPtr>> patches_results;

    /// For every reader, the names of the columns produced by the previous steps of the chain.
    /// They don't change between blocks, so they are collected once.
    std::vector<NameSet> previous_steps_columns;

    /// The last reader that may evaluate defaults of columns missing in the part, 0 if none.
    /// Only the steps before it keep the columns they project out.
    size_t last_reader_evaluating_defaults = 0;

    /// For every reader, see `collectColumnsUsage`.
    VectorWithMemoryTracking<ColumnsUsage> columns_usage;

    NameSet columns_computed_by_mutation_steps;

    /// Data version of the part, the same for all patches.
    UInt64 source_data_version = 0;

    /// PREWHERE granule ProfileEvents (GranulesReadByPrewhereReaders / GranulesSkippedByPrewhereReaders).
    /// Each granule is fed in mark order from each block with three flags: `was_read` (rows reached the user
    /// predicate), `survived` (a row survived the user predicate), and `contaminated` (a synthesized dynamic
    /// filter removed rows from it). `GranulesReadByPrewhereReaders` is incremented as soon as a granule is
    /// first seen read, so a query that stops early (e.g. a LIMIT) still counts the granules it read. The
    /// granule is kept pending until a higher mark (or the end of the task) proves it was read in full; only
    /// then, if it was read, nothing survived and no dynamic filter contaminated it, is it counted in
    /// `GranulesSkippedByPrewhereReaders` -- the unread remainder of a granule cut off by early termination is
    /// never declared dropped. A granule split across blocks repeats with the same mark; its flags are OR-ed, so
    /// a fragment a dynamic filter emptied before the user step still contaminates the mark even though no row
    /// of that fragment reached the user predicate, and the granule is counted once.
    void feedPrewhereGranuleMark(size_t mark, bool was_read, bool survived, bool contaminated);
    void finalizeCompletedPrewhereGranule();

    bool prewhere_granule_stats_enabled = false;
    /// Index in `range_readers` of the first reader whose step is the query `PREWHERE`. Granules are counted
    /// as entering PREWHERE from the survivors at this reader's input, so filtering done by earlier readers
    /// (on-fly mutations, row-level policies) is not attributed to PREWHERE. Valid only when stats enabled.
    size_t first_query_prewhere_reader_index = 0;
    /// Index in `range_readers` of the last reader whose step is the query `PREWHERE`. Per-granule drop
    /// attribution walks every reader up to this one and stops here: a granule still non-empty at this point is
    /// never dropped by PREWHERE, whatever a later synthesized dynamic filter (a join runtime filter
    /// `optimizePrewhere` appends after the user predicate) does to it. Valid only when stats enabled.
    size_t last_query_prewhere_reader_index = 0;
    std::optional<size_t> prewhere_pending_mark;
    bool prewhere_pending_read = false;
    bool prewhere_pending_survived = false;
    bool prewhere_pending_contaminated = false;
    bool collect_prewhere_dropped_marks = false;
    MarkRanges prewhere_dropped_marks;

    bool is_initialized = false;
    bool prewhere_evaluation_failed = false;
    LoggerPtr log = getMergeTreeReadersChainLogger();
};

};
