#pragma once
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>

namespace DB
{

using RangeReaders = std::vector<MergeTreeRangeReader>;

struct ColumnForPatch
{
    /// When the patch is applied to the column, see `MergeTreeReadersChain::getColumnsForPatches`.
    enum class Stage
    {
        /// Before the conversions: the patch is older than a pending `MODIFY COLUMN` and has the type of the column in the part.
        Direct,
        /// Before the conversions, to the column alone converted to `applied_type`: the patch is older than a pending
        /// `MODIFY COLUMN` and has another type than the column in the part.
        Normalized,
        /// After the conversions: the patch is not older than a pending `MODIFY COLUMN` and has the requested type.
        AfterConversions,
        /// After the defaults of the column, which the part does not store, are evaluated.
        AfterDefaults,
    };

    String column_name;
    Stage stage;
    /// The type of the column in the blocks of the patch reader.
    DataTypePtr type_in_patch;
    /// The type of the column when the patch is applied.
    DataTypePtr applied_type;
    /// The column is not stored in the part, and a `NULL` the patch writes becomes the default of the column, as the
    /// conversion of a stored column does: the patch is older than a pending `MODIFY COLUMN` to a type without `NULL`.
    bool nulls_to_default = false;
    /// For such a subcolumn, its column in the patch, whose `NULL`s are the ones the patch writes into the subcolumn.
    std::optional<NameAndTypePair> column_of_subcolumn_in_patch = {};
};

using ColumnsForPatch = std::vector<ColumnForPatch>;
using ColumnsForPatches = std::vector<ColumnsForPatch>;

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

    /// Marks of the granules counted in `GranulesSkippedByPrewhereReaders` since the previous call.
    [[nodiscard]] MarkRanges takePrewhereDroppedMarks() { return std::exchange(prewhere_dropped_marks, {}); }

private:
    /// Executes actions required before PREWHERE, such as alter conversions and filling defaults.
    void executeActionsBeforePrewhere(
        ReadResult & result,
        Columns & read_columns,
        MergeTreeRangeReader & range_reader,
        const Block & previous_header,
        const NameSet & previous_step_columns,
        size_t num_read_rows) const;

    /// Evaluates default expressions for columns that are absent in part.
    /// `types`: the types the non-null `columns` have, empty for the requested types.
    /// `positions`: of the null `columns`, the ones to evaluate, null for all.
    /// `rows`: the rows to evaluate `positions` in, the others get the defaults of the types; null for all.
    void evaluateMissingDefaults(
        MergeTreeRangeReader & range_reader,
        const ReadResult & result,
        const Block & previous_header,
        Columns & columns,
        const DataTypes & types = {},
        const VectorWithMemoryTracking<size_t> * positions = nullptr,
        const IColumn::Filter * rows = nullptr) const;

    /// Evaluates the `DEFAULT` columns: the positions of `header`, null in `columns`, of every wave in turn. The `AfterDefaults`
    /// patches of a wave's columns are applied first, and a patched column is evaluated only in the rows no patch wrote.
    /// `evaluate(columns, positions, rows)` evaluates `positions` of `columns`, in `rows` if set.
    using EvaluateDefaults = std::function<void(Columns &, const VectorWithMemoryTracking<size_t> &, const IColumn::Filter *)>;
    void evaluateWavesWithPatches(
        const Block & header,
        Columns & columns,
        const VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> & waves,
        const ColumnsForPatches & columns_for_patches,
        Block & versions_block,
        std::optional<UInt64> max_version,
        const Block & additional_columns,
        size_t num_rows,
        const EvaluateDefaults & evaluate) const;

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

    /// The derived columns an on-fly mutation step outputs are no longer derived after it.
    void forgetDerivedColumnsChangedByStep(ReadResult & result, size_t reader_index) const;

    String getNameInStorage(const String & name) const;

    /// Sets `nulls_to_default` for the `AfterDefaults` patches of `reader` older than a pending `MODIFY COLUMN` that may write
    /// a NULL into a column of `columns`, the description of the columns of `header`.
    void markPatchesKeepingDefaults(
        size_t reader, ColumnsForPatch & columns_for_patch, const Block & header, const VectorWithMemoryTracking<NameAndTypePair> & columns) const;

    /// Applies the patches with versions in (`min_version`, `max_version`] to `columns` of `header` at the boundary after
    /// `reader_index`. Adds the storage names of the patched columns to `patched_columns_in_storage`.
    void applyWindowPatches(
        const Block & header,
        Columns & columns,
        ReadResult & result,
        size_t reader_index,
        std::optional<UInt64> min_version,
        std::optional<UInt64> max_version,
        NameSet & patched_columns_in_storage) const;

    /// Builds the derived columns of `result` again, with the patches up to `max_version`.
    void rebuildDerivedColumns(ReadResult & result, size_t reader_index, std::optional<UInt64> max_version) const;

    void addPatchVirtuals(Block & to, const Block & from) const;
    void addPatchVirtuals(ReadResult & result, const Block & header) const;
    void applyPatchesAfterReader(ReadResult & result, size_t reader_index);

    /// `header_before_conversions` has the types of `columns` before the alter conversions, `header` the requested types.
    [[nodiscard]] ColumnsForPatches getColumnsForPatches(
        const Block & header_before_conversions, const Block & header, const Columns & columns) const;

    /// Applies the patches of `columns_for_patches` of `suitable_stages`, except the ones with `nulls_to_default`.
    /// `result_header` has the types `result_columns` have.
    void applyPatches(
        const Block & result_header,
        Columns & result_columns,
        Block & versions_block,
        std::optional<UInt64> min_version,
        std::optional<UInt64> max_version,
        const ColumnsForPatches & columns_for_patches,
        const SetWithMemoryTracking<ColumnForPatch::Stage> & suitable_stages,
        const Block & additional_columns) const;

    /// Applies the patches of `columns_for_patches` of `stage` with `nulls_to_default`: a `NULL` a patch writes becomes the
    /// row of `defaults`, the values the columns had before any patch was applied to them. `header` has the types of `columns`.
    /// `rows_with_defaults`, if set, gets for each patched column the rows that hold a row of `defaults` after the patches.
    void applyPatchesKeepingDefaults(
        const Block & header,
        Columns & columns,
        const Columns & defaults,
        Block & versions_block,
        std::optional<UInt64> max_version,
        const ColumnsForPatches & columns_for_patches,
        ColumnForPatch::Stage stage,
        const Block & additional_columns,
        MapWithMemoryTracking<String, IColumn::Filter> * rows_with_defaults = nullptr) const;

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

    /// Storage names of overwritten columns that an on-fly MUTATION step genuinely consumes
    /// as a function input before any step overwrites them. They must still be converted to
    /// the post-`MODIFY` metadata type, otherwise the consuming action sees a type/storage
    /// mismatch. The keep-old fallback of an `UPDATE` (`if(cond, expr, col)`'s third argument)
    /// counts as a genuine consume too; it is ignored ONLY when `cond` is a compile-time
    /// constant-true, because then `FunctionIf` never reads the on-disk `col`. A real same-step
    /// read such as `UPDATE col = f(col)` always forces conversion. Columns whose sole reference
    /// is a constant-true fallback stay skipped; query PREWHERE steps are excluded (they convert
    /// at their own turn).
    /// See `collectColumnsConsumedByChainActions` and `executeActionsBeforePrewhere`.
    NameSet columns_consumed_by_chain_actions;

    /// For every reader, the read names of the columns whose patches are discarded after its step.
    VectorWithMemoryTracking<NameSet> columns_without_patches_after_step;

    /// For every reader, the storage names of the columns its on-fly mutation step overwrites or recomputes.
    VectorWithMemoryTracking<NameSet> columns_changed_by_step;

    /// The names in storage of the columns the readers read, by their names. Filled only in a chain with a mutation step.
    UnorderedMapWithMemoryTracking<String, String> name_in_storage_by_read_name;

    /// A step of the chain is an on-fly mutation.
    bool has_mutation_steps = false;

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
    LoggerPtr log = getMergeTreeReadersChainLogger();
};

};
