#pragma once
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>

#include <functional>

namespace DB
{

using RangeReaders = std::vector<MergeTreeRangeReader>;

struct ColumnForPatch
{
    enum class Order
    {
        /// Apply patch before converting the column to actual type.
        BeforeConversions,
        /// Apply patch after converting the column to actual type.
        AfterConversions,
        /// Apply patch after evaluating missing defaults for the column.
        AfterEvaluatingDefaults,
    };

    ColumnForPatch(const String & column_name_, Order order_) : column_name(column_name_), order(order_) {}

    String column_name;
    Order order;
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
    /// Whether a PREWHERE step threw while evaluating its actions, rather than while reading or filtering.
    [[nodiscard]] bool prewhereEvaluationFailed() const { return prewhere_evaluation_failed; }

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
    /// The columns of `result.default_intermediates` are read as they are; the ones that hold a value only in some rows
    /// are evaluated in the other rows first, if they are read. With `keep_intermediates`, the missing
    /// columns evaluated here are added to it, so that the next evaluations give or read the same values.
    /// The columns of `result.values_before_patches` are read with those values instead of the current ones, and the columns
    /// evaluated from them are returned in `columns_evaluated_before_patches`.
    void evaluateMissingDefaults(
        MergeTreeRangeReader & range_reader,
        ReadResult & result,
        const Block & previous_header,
        Columns & columns,
        bool keep_intermediates,
        NameSet * columns_evaluated_before_patches = nullptr) const;

    /// Fills with placeholders the missing `DEFAULT` columns of `read_columns` that a patch applied after the `DEFAULT` pass
    /// may overwrite, and the missing columns reading them, so that the pass does not evaluate them. Returns their names.
    /// `reevaluateDefaultsOfStep` evaluates them in the rows the patches did not overwrite.
    static NameSet deferDefaultsOverwrittenByPatches(
        const IMergeTreeReader & reader,
        const ReadResult & result,
        const Block & result_header,
        const Block & previous_header,
        const ColumnsForPatches & columns_for_patches,
        Columns & read_columns);

    /// Evaluates again, after the patches applied by the step `range_reader` once its defaults were evaluated, the `DEFAULT`
    /// columns of the step that read a column patched there (`columns_patched_after_defaults`), and the ones the first
    /// evaluation evaluated from values of the previous steps before patches (`columns_evaluated_before_patches`).
    void reevaluateDefaultsOfStep(
        MergeTreeRangeReader & range_reader,
        ReadResult & result,
        const Block & previous_header,
        Columns & read_columns,
        const std::vector<size_t> & positions_filled_by_defaults,
        const NameSet & columns_patched_after_defaults,
        const NameSet & columns_evaluated_before_patches) const;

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
    /// `previous_step_columns` are the columns produced by earlier steps. The columns of `columns_filled_with_type_defaults`
    /// are patched after the missing defaults are evaluated, as if they were produced by that pass, see `executeActionsBeforePrewhere`.
    [[nodiscard]] ColumnsForPatches getColumnsForPatches(
        const Block & header,
        const Columns & columns,
        const NameSet & previous_step_columns,
        const NameSet & columns_filled_with_type_defaults = {}) const;

    /// Removes the columns the step's action recomputes from `result.columns_filled_by_defaults`:
    /// their value is the action's, not their `DEFAULT`'s, and must not be evaluated again.
    static void forgetColumnsOverwrittenByStep(ReadResult & result, const MergeTreeRangeReader & range_reader);

    /// Removes from `result.default_intermediates` the columns whose `DEFAULT` reads one of `changed_columns`,
    /// directly or not, and `changed_columns` themselves: their values are stale.
    static void forgetDefaultIntermediatesDependingOn(ReadResult & result, const IMergeTreeReader & reader, const NameSet & changed_columns);

    /// Takes the rows of `patched_rows` (see `applyPatches`) out of `result.rows_filled_by_defaults`:
    /// a patched row keeps its patched value. A column none of whose rows holds its `DEFAULT` any more
    /// leaves `result.columns_filled_by_defaults`.
    static void forgetPatchedRows(ReadResult & result, const Block & patched_rows);

    /// Evaluates the `DEFAULT` expressions of `columns_to_evaluate`, present in `block`, once more and replaces
    /// their values in `block`; the other columns of `block` are the inputs. The expression of a column is executed
    /// only in its rows of `result.rows_filled_by_defaults` (in every row if it has none there); the patched rows keep
    /// their values. A column is evaluated after the others of `columns_to_evaluate` its expression reads.
    /// Adds to `columns_to_evaluate` the columns of `candidates` (the `DEFAULT` columns in `block` that may be evaluated
    /// again) that read a missing column through which the expressions of `columns_to_evaluate` read, as that column
    /// is evaluated anew.
    /// The missing columns the expressions read through that are evaluated here are kept in `result.default_intermediates`,
    /// with the rows they were evaluated in (`result.default_intermediates_rows`): a column evaluated by a later step
    /// reads the same values.
    static void evaluateDefaultsInRowsFilledByDefaults(
        const IMergeTreeReader & reader,
        ReadResult & result,
        Block & block,
        const NamesAndTypesList & candidates,
        NamesAndTypesList & columns_to_evaluate);

    /// Evaluates the `DEFAULT` expressions of the columns `batch`, present in `block`, in the rows of `filter_column`
    /// (a `UInt8` column; in every row if it is null). The other rows keep their values, and the expressions are not
    /// executed on them. The other columns of `block` are the inputs.
    static void evaluateDefaultsInRows(
        const IMergeTreeReader & reader,
        Block & block,
        const NamesAndTypesList & batch,
        const ColumnPtr & filter_column);

    /// Evaluates the columns of `result.default_intermediates` that hold a value only in some rows
    /// (see `ReadResult::default_intermediates_rows`) in their other rows, if the `DEFAULT` expressions of `missing_columns`
    /// read them or they are among `missing_columns`, and adds them to `block`, which holds the inputs.
    /// The columns of `read_before_patches` in `block` hold their values before the patches: the columns evaluated
    /// from them are not kept in `result.default_intermediates` with the rows evaluated here, and are returned.
    static NameSet completeDefaultIntermediates(
        const IMergeTreeReader & reader,
        ReadResult & result,
        Block & block,
        const NamesAndTypesList & missing_columns,
        const NameSet & read_before_patches);

    /// Evaluates the `DEFAULT` expressions of the columns in `result.columns_filled_by_defaults`
    /// once more, after patches were applied to `patched_columns` of the result accumulated up to
    /// the reader `reader_index`. The rows a patch overwrote, already taken out by `forgetPatchedRows`,
    /// keep their patched value.
    void reevaluateDefaultsAfterPatches(ReadResult & result, size_t reader_index, const NameSet & patched_columns) const;

    /// Returns the names of the columns to which a patch was applied. For those of them in `columns_to_track`,
    /// adds to `patched_rows` a `UInt8` column with the same name and 1 in the rows a patch overwrote.
    NameSet applyPatches(
        const Block & result_header,
        Columns & result_columns,
        Block & versions_block,
        std::optional<UInt64> min_version,
        std::optional<UInt64> max_version,
        const ColumnsForPatches & columns_for_patches,
        const std::set<ColumnForPatch::Order> & suitable_orders,
        const Block & additional_columns,
        const NameSet & columns_to_track,
        Block & patched_rows) const;

    /// Whether a patch part may overwrite a column that the `DEFAULT` expression of a column the part does not store
    /// reads. Only then a `DEFAULT` column may have to be evaluated again after the patches are applied, and only then
    /// the state needed for that is kept in `ReadResult`: `columns_filled_by_defaults`, `rows_filled_by_defaults`,
    /// `default_intermediates` and the columns projected out by the last step. Otherwise the patches are applied
    /// as if the part had no `DEFAULT` columns to evaluate, and that state is not filtered along with the result.
    /// The exception is `default_intermediates` of a block for which `executeSortingKeyExpressions` evaluated
    /// the defaults early: those are kept regardless of this, as the ordinary pass evaluates the defaults again.
    bool mayReevaluateDefaultsAfterPatches() const;

    RangeReaders range_readers;
    /// The readers of `range_readers` that read columns, not only a filter: see `MergeTreeRangeReader::startReadingChain`.
    std::vector<IMergeTreeReader *> columns_cache_readers;
    MergeTreePatchReaders patch_readers;
    std::vector<std::deque<PatchReadResultPtr>> patches_results;

    /// For every reader, the names of the columns produced by the previous steps of the chain.
    /// They don't change between blocks, so they are collected once.
    std::vector<NameSet> previous_steps_columns;

    /// See `mayReevaluateDefaultsAfterPatches`. Computed when the part turns out to lack a `DEFAULT` column,
    /// as it requires analyzing the `DEFAULT` expressions of the table.
    mutable std::optional<bool> may_reevaluate_defaults_after_patches;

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

    NameSet columns_computed_by_mutation_steps;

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
