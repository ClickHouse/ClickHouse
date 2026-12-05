#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MergeTreeReadersChain.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/PatchParts/applyPatches.h>
#include <Storages/KeyDescription.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/IFunction.h>

#include <algorithm>
#include <unordered_set>

namespace ProfileEvents
{
    extern const Event GranulesReadByPrewhereReaders;
    extern const Event GranulesSkippedByPrewhereReaders;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

LoggerPtr getMergeTreeReadersChainLogger()
{
    static LoggerPtr log = getLogger("MergeTreeReadersChain");
    return log;
}

namespace
{

/// Storage names of the columns an on-fly mutation step genuinely consumes as a function input, of the `UPDATE`
/// targets it overwrites, and of the other columns it recomputes (`MATERIALIZED` dependents of those targets).
struct ChainStepColumns
{
    NameSet consumed;
    NameSet overwritten;
    NameSet recomputed;
};

}

static VectorWithMemoryTracking<ChainStepColumns> collectChainStepColumns(const RangeReaders & range_readers);
static NameSet collectColumnsConsumedByChainActions(const VectorWithMemoryTracking<ChainStepColumns> & chain_step_columns);
static VectorWithMemoryTracking<NameSet> collectColumnsWithoutPatchesAfterStep(
    const RangeReaders & range_readers, const VectorWithMemoryTracking<ChainStepColumns> & chain_step_columns, const NameSet & consumed);

MergeTreeReadersChain::MergeTreeReadersChain(RangeReaders range_readers_, MergeTreePatchReaders patch_readers_)
    : range_readers(std::move(range_readers_))
    , patch_readers(std::move(patch_readers_))
    , patches_results(patch_readers.size())
    , is_initialized(true)
{
    const auto chain_step_columns = collectChainStepColumns(range_readers);
    columns_consumed_by_chain_actions = collectColumnsConsumedByChainActions(chain_step_columns);

    /// Only a chain with a step before a pending `MODIFY COLUMN` discards patches between the steps.
    const bool has_step_before_modify = std::ranges::any_of(range_readers, [](const MergeTreeRangeReader & reader)
    {
        const auto * prewhere_info = reader.getPrewhereInfo();
        return prewhere_info && prewhere_info->mutation_version && !prewhere_info->perform_alter_conversions;
    });

    if (!patch_readers.empty() && has_step_before_modify)
        columns_without_patches_after_step
            = collectColumnsWithoutPatchesAfterStep(range_readers, chain_step_columns, columns_consumed_by_chain_actions);

    /// The derived columns are tracked only in a chain with an on-fly mutation step: only there a boundary between the steps
    /// changes the columns they read.
    has_mutation_steps = std::ranges::any_of(range_readers, [](const MergeTreeRangeReader & reader)
    {
        const auto * prewhere_info = reader.getPrewhereInfo();
        return prewhere_info && prewhere_info->mutation_version;
    });

    if (has_mutation_steps)
    {
        for (const auto & range_reader : range_readers)
        {
            for (const auto & column : range_reader.getReader()->getOriginalRequestedColumns())
                name_in_storage_by_read_name.emplace(column.name, column.getNameInStorage());
        }
    }

    columns_changed_by_step.resize(range_readers.size());
    for (size_t i = 0; i < chain_step_columns.size(); ++i)
    {
        columns_changed_by_step[i].insert(chain_step_columns[i].overwritten.begin(), chain_step_columns[i].overwritten.end());
        columns_changed_by_step[i].insert(chain_step_columns[i].recomputed.begin(), chain_step_columns[i].recomputed.end());
    }

    for (const auto & range_reader : range_readers)
    {
        if (!range_reader.getReader()->producesFilterOnly())
            columns_cache_readers.push_back(range_reader.getReader());
    }
    previous_steps_columns.resize(range_readers.size());
    for (size_t i = 1; i < range_readers.size(); ++i)
        for (const auto & column : range_readers[i - 1].getSampleBlock())
            previous_steps_columns[i].insert(column.name);

    for (size_t i = range_readers.size(); i > 1; --i)
    {
        if (range_readers[i - 1].getReader()->mayEvaluateMissingDefaults())
        {
            last_reader_evaluating_defaults = i - 1;
            break;
        }
    }

    /// The PREWHERE granule ProfileEvents are only meaningful when the chain evaluates the query's PREWHERE
    /// predicate. A `Filter` step may instead be a row-level-security filter, a lightweight-delete mask, or
    /// an on-fly mutation filter, none of which is PREWHERE; `is_query_prewhere` marks the real one. A chain
    /// without such a step (e.g. a query with no PREWHERE, only an on-fly DELETE) counts nothing.
    for (size_t i = 0; i < range_readers.size(); ++i)
    {
        const auto * step = range_readers[i].getPrewhereInfo();
        if (step && step->type == PrewhereExprStep::Filter && step->is_query_prewhere)
        {
            if (!prewhere_granule_stats_enabled)
            {
                prewhere_granule_stats_enabled = true;
                first_query_prewhere_reader_index = i;
            }
            last_query_prewhere_reader_index = i;
        }
    }

    if (!range_readers.empty())
    {
        const auto & reader_settings = range_readers.front().getReader()->getMergeTreeReaderSettings();
        collect_prewhere_dropped_marks = reader_settings.use_query_condition_cache
            && reader_settings.query_condition_cache_key_for_runtime_filtered_prewhere.has_value();
    }
}

size_t MergeTreeReadersChain::numReadRowsInCurrentGranule() const
{
    return range_readers.empty() ? 0 : range_readers.front().numReadRowsInCurrentGranule();
}

size_t MergeTreeReadersChain::numPendingRowsInCurrentGranule() const
{
    return range_readers.empty() ? 0 : range_readers.front().numPendingRowsInCurrentGranule();
}

size_t MergeTreeReadersChain::numRowsInCurrentGranule() const
{
    return range_readers.empty() ? 0 : range_readers.back().numRowsInCurrentGranule();
}

size_t MergeTreeReadersChain::currentMark() const
{
    /// The first reader drives the reading of the chain: take its mark, as `numReadRowsInCurrentGranule` takes its offset.
    /// The stream of a later reader may not move at all: a PREWHERE step that reads no columns stays at mark 0.
    return range_readers.empty() ? 0 : range_readers.front().currentMark();
}

const Block & MergeTreeReadersChain::getSampleBlock() const
{
    static const Block empty_block;
    return range_readers.empty() ? empty_block : range_readers.back().getSampleBlock();
}

bool MergeTreeReadersChain::isCurrentRangeFinished() const
{
    return range_readers.empty() ? true : range_readers.front().isCurrentRangeFinished();
}

static std::optional<UInt64> getMaxPatchVersionForStep(const MergeTreeRangeReader & reader)
{
    const auto * prewhere_info = reader.getPrewhereInfo();
    return prewhere_info ? prewhere_info->mutation_version : std::nullopt;
}

/// Name of the internal `_CAST` function (`CastOverloadResolver`); the outer/inner casts an
/// on-fly `UPDATE` wraps its assignment in are emitted under this name. `CAST` is the
/// user-facing alias of the same resolver, accepted here for robustness.
static bool isCastFunctionNode(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base)
        return false;
    const auto & name = node.function_base->getName();
    return name == "_CAST" || name == "CAST";
}

/// Whether an `if` condition selects the THEN branch for every row at runtime, i.e. it is a
/// constant that is neither NULL nor false. Then `FunctionIf` returns the THEN branch and never
/// reads the keep-old fallback, so that fallback's on-disk value need not be converted. Prefers
/// the node's own propagated constant and descends the `_CAST(..., UInt8)` the mutation builder
/// may wrap the condition in (the cast preserves the 0/non-0 truthiness).
static bool ifConditionIsConstantTrue(const ActionsDAG::Node * node)
{
    while (true)
    {
        if (node->column)
            return !node->column->isNullAt(0) && node->column->getBool(0);
        if (isCastFunctionNode(*node) && !node->children.empty())
            node = node->children.front();
        else
            return false;
    }
}

/// For every reader, the `ChainStepColumns` of its on-fly mutation step. An on-disk value consumed before any step
/// overwrites it must STILL be converted to the post-`MODIFY` metadata type (`collectColumnsConsumedByChainActions`).
///
/// Background: a column the on-fly chain overwrites is normally exempt from
/// `performRequiredConversions` (its on-disk value is about to be discarded, and pre-casting
/// could fail on a value the UPDATE replaces, e.g. `CAST('x', UInt64)` before
/// `UPDATE v = '100'`). But conversion happens once, in the reader that first reads the column
/// from disk. A step that consumes the column as a function input expects it in the
/// post-`MODIFY` type its DAG was built against; if that consumption is reached before the
/// column is overwritten, the on-disk value the consumer reads is the real one and must be
/// converted.
///
/// `MutationsInterpreter` lowers `UPDATE col = expr WHERE cond` to
/// `_CAST(if(cond, _CAST(expr, type), col), type)`. The bare `col` argument of that `if` is a
/// keep-old-value fallback: it is the value for unmatched rows. The `if` node is declared at the
/// post-`MODIFY` `type`, so whenever `FunctionIf` actually reads that fallback at runtime the
/// on-disk `col` must already be in `type`, or the executor aborts with
/// `Unexpected return type from if`. `FunctionIf` skips the fallback only when `cond` is a
/// constant that selects the THEN branch for every row; only then is the fallback edge safe to
/// ignore (its on-disk value, possibly unconvertible like `'x'` before `UPDATE v = '100'`, is
/// never materialized). For a non-constant or constant-false `cond` the fallback IS read, so it
/// counts as a genuine consume and forces conversion. Any OTHER reference to the column (inside
/// `cond`, or inside `expr`, e.g. `UPDATE col = materialize(col)`) is always a genuine read.
///
/// The decision is per column and order-sensitive. Walk the on-fly mutation steps in chain
/// (== mutation version) order; the FIRST step that references a column decides it:
///   - the step GENUINELY CONSUMES it as a function input -> force its conversion (this wins
///     over a self-overwrite in the same step: `UPDATE col = f(col)` reads the old `col` and
///     needs it in the post-`MODIFY` type the DAG was built against);
///   - the step only OVERWRITES it (its sole reference is the synthetic fallback) -> its
///     on-disk value is discarded there, leave it skipped.
/// A later step never overrides an earlier decision: it reads the value the earlier step
/// produced, not the on-disk one.
///
/// Only on-fly mutation steps are scanned; `columns_overwritten_by_chain` is set on pre-`MODIFY` steps only.
///
/// Keys are `NameAndTypePair::getNameInStorage`, matching the skip set in
/// `executeActionsBeforePrewhere`. A physical column whose name contains dots (`info.name`)
/// keeps its exact name; a real subcolumn (`info.name` of a Tuple/Nested `info`) maps to its
/// parent `info`. Splitting on the first dot unconditionally would key a physical `info.name`
/// as `info` and miss it in the skip set, reintroducing the type mismatch.
static VectorWithMemoryTracking<ChainStepColumns> collectChainStepColumns(const RangeReaders & range_readers)
{
    VectorWithMemoryTracking<ChainStepColumns> result(range_readers.size());

    if (std::ranges::none_of(range_readers, [](const MergeTreeRangeReader & reader)
        {
            const auto * prewhere_info = reader.getPrewhereInfo();
            return prewhere_info && prewhere_info->mutation_version;
        }))
        return result;

    const NameSet * overwritten_by_chain = nullptr;
    for (const auto & reader : range_readers)
    {
        const auto * prewhere_info = reader.getPrewhereInfo();
        if (prewhere_info && prewhere_info->mutation_version && !prewhere_info->perform_alter_conversions)
        {
            overwritten_by_chain = &prewhere_info->columns_overwritten_by_chain;
            break;
        }
    }
    /// Without a step before a pending `MODIFY COLUMN`, the targets of `UPDATE` are not told from the other outputs: all
    /// of them are recomputed.
    static const NameSet no_overwritten_columns;
    if (!overwritten_by_chain)
        overwritten_by_chain = &no_overwritten_columns;

    /// Map each column's read name to its storage-name key, so a name from an action DAG
    /// resolves to the same key the skip set uses.
    std::unordered_map<String, String> name_in_storage_by_read_name;
    for (const auto & reader : range_readers)
    {
        if (const auto * merge_tree_reader = reader.getReader())
            for (const auto & name_and_type : merge_tree_reader->getColumns())
                name_in_storage_by_read_name.emplace(name_and_type.name, name_and_type.getNameInStorage());
    }
    auto to_storage_key = [&](const String & read_name) -> String
    {
        auto it = name_in_storage_by_read_name.find(read_name);
        return it != name_in_storage_by_read_name.end() ? it->second : read_name;
    };

    for (size_t step = 0; step < range_readers.size(); ++step)
    {
        const auto * prewhere_info = range_readers[step].getPrewhereInfo();
        if (!prewhere_info || !prewhere_info->actions)
            continue;

        /// Query PREWHERE / row-level-filter steps convert at their own turn; never force here.
        if (!prewhere_info->mutation_version)
            continue;

        const auto & dag = prewhere_info->actions->getActionsDAG();

        /// Columns this step overwrites: an assignment target the step produces (a DAG output
        /// that is not a plain passthrough INPUT node). For each, locate the keep-old fallback
        /// `(INPUT col)` edge of an `if(cond, _CAST(expr, type), col)` WHOSE CONDITION IS
        /// CONSTANT-TRUE, so the consume scan can ignore exactly that one (never-read) edge while
        /// still counting genuine reads of the column.
        NameSet & overwritten_here = result[step].overwritten;
        std::unordered_set<const ActionsDAG::Node *> synthetic_fallback_if_nodes;
        for (const auto * output : dag.getOutputs())
        {
            if (output->type == ActionsDAG::ActionType::INPUT)
                continue;
            auto key = to_storage_key(output->result_name);
            if (!overwritten_by_chain->contains(key))
            {
                const auto * node = output;
                while (node->type == ActionsDAG::ActionType::ALIAS && node->children.size() == 1)
                    node = node->children.front();
                if (node->type != ActionsDAG::ActionType::INPUT)
                    result[step].recomputed.insert(key);
                continue;
            }
            overwritten_here.insert(key);

            /// Descend the assignment output to its `if`: strip the named ALIAS, then any
            /// outer `_CAST(..., type)` wrappers (their first child is the wrapped value).
            const auto * node = output;
            while (node->type == ActionsDAG::ActionType::ALIAS && node->children.size() == 1)
                node = node->children.front();
            while (isCastFunctionNode(*node) && !node->children.empty())
                node = node->children.front();

            /// Recognize the keep-old fallback shape: `if(cond, then, INPUT col)` whose third
            /// argument is the bare on-disk input of this very column. Ignore the fallback edge
            /// ONLY when `cond` is constant-true: then `FunctionIf` returns the then-branch and
            /// never reads the on-disk `col`, so its (possibly unconvertible) value is safely
            /// left unconverted. For a non-constant or constant-false `cond` the fallback is read
            /// with the post-`MODIFY`-declared type, so it must count as a genuine consume.
            /// A user `if` nested elsewhere in the expression is reached through the then-branch
            /// and is always counted as a genuine consume.
            if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base
                && node->function_base->getName() == "if" && node->children.size() == 3
                && ifConditionIsConstantTrue(node->children[0]))
            {
                const auto * fallback = node->children[2];
                if (fallback->type == ActionsDAG::ActionType::INPUT && to_storage_key(fallback->result_name) == key)
                    synthetic_fallback_if_nodes.insert(node);
            }
        }

        /// Columns this step genuinely consumes as a function input, ignoring the synthetic
        /// keep-old fallback edge identified above.
        NameSet & consumed_here = result[step].consumed;
        for (const auto & node : dag.getNodes())
        {
            /// `arrayJoin` is rejected for mutations in `MutationsInterpreter` (it changes the
            /// row count), so a mutation step's DAG never contains an ARRAY_JOIN node.
            chassert(node.type != ActionsDAG::ActionType::ARRAY_JOIN);

            if (node.type != ActionsDAG::ActionType::FUNCTION)
                continue;

            const bool is_synthetic_fallback_if = synthetic_fallback_if_nodes.contains(&node);
            for (size_t i = 0; i < node.children.size(); ++i)
            {
                /// Skip the `if`'s third argument: it is the keep-old fallback, not a read.
                if (is_synthetic_fallback_if && i == 2)
                    continue;

                const auto * arg = node.children[i];

                /// A mutation step's DAG binds a function argument directly to its source node
                /// (INPUT, another FUNCTION, or COLUMN); ALIAS nodes only appear as a step's
                /// named output, never as a function argument.
                chassert(arg->type != ActionsDAG::ActionType::ALIAS);

                if (arg->type == ActionsDAG::ActionType::INPUT)
                    consumed_here.insert(to_storage_key(arg->result_name));
            }
        }
    }
    return result;
}

static NameSet collectColumnsConsumedByChainActions(const VectorWithMemoryTracking<ChainStepColumns> & chain_step_columns)
{
    NameSet must_convert;
    NameSet decided;
    for (const auto & step : chain_step_columns)
    {
        /// First reference wins across steps; within a step a genuine consume wins over the
        /// overwrite, so `UPDATE col = f(col)` forces `col` to its post-`MODIFY` type.
        for (const auto & col : step.consumed)
            if (decided.insert(col).second)
                must_convert.insert(col);
        for (const auto & col : step.overwritten)
            decided.insert(col);
    }
    return must_convert;
}

/// For every reader, the read names of the columns whose patches are discarded after its step: those still in their
/// on-disk type, and those the next on-fly step that references them overwrites or recomputes without reading them.
static VectorWithMemoryTracking<NameSet> collectColumnsWithoutPatchesAfterStep(
    const RangeReaders & range_readers, const VectorWithMemoryTracking<ChainStepColumns> & chain_step_columns, const NameSet & consumed)
{
    VectorWithMemoryTracking<NameSet> result(range_readers.size());

    NameSet overwritten_next;
    for (size_t step = range_readers.size(); step > 0; --step)
    {
        const size_t i = step - 1;
        result[i] = overwritten_next;
        for (const auto & column : chain_step_columns[i].overwritten)
            overwritten_next.insert(column);
        for (const auto & column : chain_step_columns[i].recomputed)
            overwritten_next.insert(column);
        for (const auto & column : chain_step_columns[i].consumed)
            overwritten_next.erase(column);
    }

    NameSet unconverted;

    for (size_t i = 0; i < range_readers.size(); ++i)
    {
        const auto * prewhere_info = range_readers[i].getPrewhereInfo();

        if (prewhere_info && !prewhere_info->perform_alter_conversions)
        {
            if (const auto * merge_tree_reader = range_readers[i].getReader())
            {
                for (const auto & name_and_type : merge_tree_reader->getColumns())
                {
                    const auto name_in_storage = name_and_type.getNameInStorage();
                    if (prewhere_info->columns_overwritten_by_chain.contains(name_in_storage) && !consumed.contains(name_in_storage))
                        unconverted.insert(name_and_type.name);
                }
            }
        }

        if (prewhere_info && prewhere_info->actions && prewhere_info->mutation_version && !unconverted.empty())
        {
            for (const auto * output : prewhere_info->actions->getActionsDAG().getOutputs())
            {
                const auto * node = output;
                while (node->type == ActionsDAG::ActionType::ALIAS && node->children.size() == 1)
                    node = node->children.front();

                if (node->type != ActionsDAG::ActionType::INPUT)
                    unconverted.erase(output->result_name);
            }
        }

        result[i].insert(unconverted.begin(), unconverted.end());
    }

    return result;
}

MergeTreeReadersChain::ReadResult MergeTreeReadersChain::read(
    size_t max_rows,
    MarkRanges & ranges,
    std::vector<MarkRanges> & patch_ranges,
    size_t max_stripe_block_rows)
{
    if (max_rows == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected at least 1 row to read, got 0.");

    ReadResult read_result{log};

    if (range_readers.empty())
        return read_result;

    auto & first_reader = range_readers.front();

    try
    {
        read_result = first_reader.startReadingChain(max_rows, ranges, max_stripe_block_rows, columns_cache_readers);
        LOG_TEST(log, "First reader returned: {}, requested columns: {}", read_result.dumpInfo(), first_reader.getSampleBlock().dumpNames());
    }
    catch (Exception & e)
    {
        e.addMessage("While reading part {}", first_reader.getReader()->data_part_info_for_read->getPartName());
        throw;
    }

    /// Survivors per granule entering the first query-PREWHERE step, captured only when an earlier reader
    /// (on-fly mutation, row-level policy) filtered rows before PREWHERE. When PREWHERE is the first reader it
    /// stays unset and the raw rows read are used instead. Lets the granule stats count only what PREWHERE saw.
    std::optional<std::vector<size_t>> rows_entering_prewhere;

    /// Per-granule PREWHERE drop attribution. A granule counts as dropped by PREWHERE only when the user
    /// predicate alone empties it. We can assert that only if no synthesized dynamic filter (a top-K threshold
    /// filter, a join runtime filter) removed any of its rows: once a dynamic filter has thinned a granule, a
    /// user step that empties the remnant is not emptying the granule -- most of it was already gone -- so the
    /// drop cannot be attributed to PREWHERE (fail-closed). `dynamic_touched[g]` records that a dynamic filter
    /// reduced g's survivors anywhere in the chain, including a top-K filter that runs before the first user
    /// step; the final verdict also requires g to be empty after the last user step. Row-level policies, on-fly
    /// mutations and lightweight deletes are not dynamic filters and do not contaminate: they run before PREWHERE
    /// and are excluded via the `entering` snapshot instead.
    std::vector<size_t> prewhere_prev_surviving; /// survivors per granule after the previously tracked step
    std::vector<char> prewhere_dynamic_touched;  /// a synthesized dynamic filter removed rows from this granule
    bool prewhere_tracking_started = false;

    /// Fold one chain step into the per-granule attribution above. Called for every reader up to the last
    /// query-PREWHERE reader; later readers cannot change PREWHERE's verdict. Tracking starts at the first
    /// reader so a dynamic filter preceding the first user step (a leading top-K) is caught.
    auto track_prewhere_granules = [&](size_t step_index)
    {
        if (!prewhere_granule_stats_enabled || step_index > last_query_prewhere_reader_index)
            return;

        auto surviving = read_result.survivingRowsPerGranule();
        if (!prewhere_tracking_started)
        {
            /// Survivors before the first reader are the raw rows read.
            prewhere_prev_surviving = read_result.raw_rows_per_granule;
            prewhere_dynamic_touched.assign(surviving.size(), 0);
            prewhere_tracking_started = true;
        }

        const auto * step = range_readers[step_index].getPrewhereInfo();
        const bool is_dynamic_filter_step = step && step->type == PrewhereExprStep::Filter && step->is_synthesized_dynamic_filter;
        /// A synthesized dynamic filter that removes any row of a granule contaminates it: the user predicate
        /// alone can no longer be shown to empty that granule. User predicates, and the mutation/row-policy
        /// readers, only reduce the honest survivor count and do not contaminate.
        if (is_dynamic_filter_step)
            for (size_t granule = 0; granule < surviving.size(); ++granule)
                if (surviving[granule] < prewhere_prev_surviving[granule])
                    prewhere_dynamic_touched[granule] = 1;

        prewhere_prev_surviving = std::move(surviving);
    };

    /// Flushed after every step, whether it returned rows or not: what a reader loaded is read all the same.
    first_reader.getReader()->registerReadRanges();

    if (read_result.num_rows != 0)
    {
        first_reader.getReader()->fillVirtualColumns(read_result.columns, read_result.num_rows);

        readPatches(first_reader.getReadSampleBlock(), patch_ranges, read_result);
        executeActionsBeforePrewhere(read_result, read_result.columns, first_reader, {}, previous_steps_columns.front(), read_result.num_rows);

        executePrewhereActions(
            first_reader, read_result, {}, range_readers.size() == 1,
            last_reader_evaluating_defaults > 0 || !read_result.derived_columns.empty());
        forgetDerivedColumnsChangedByStep(read_result, 0);
        addPatchVirtuals(read_result, first_reader.getSampleBlock());

        track_prewhere_granules(0);
    }

    for (size_t i = 1; i < range_readers.size(); ++i)
    {
        if (prewhere_granule_stats_enabled && i == first_query_prewhere_reader_index)
            rows_entering_prewhere = read_result.survivingRowsPerGranule();

        size_t num_read_rows = 0;
        auto columns = range_readers[i].continueReadingChain(read_result, num_read_rows);
        range_readers[i].getReader()->registerReadRanges();

        /// Even if number of read rows is 0 we need to apply all steps to produce a block with correct structure.
        /// It's also needed to properly advancing streams in later steps.
        if (read_result.num_rows == 0)
            continue;

        const auto & previous_header = range_readers[i - 1].getSampleBlock();
        applyPatchesAfterReader(read_result, i - 1);

        if (!columns.empty())
        {
            /// If all requested columns are absent in part num_read_rows will be 0.
            /// In this case we need to use number of rows in the result to fill the default values and don't filter block.
            if (num_read_rows == 0)
                num_read_rows = read_result.num_rows;

            executeActionsBeforePrewhere(read_result, columns, range_readers[i], previous_header, previous_steps_columns[i], num_read_rows);
            read_result.columns.insert(read_result.columns.end(), columns.begin(), columns.end());
        }

        executePrewhereActions(
            range_readers[i], read_result, previous_header, i + 1 == range_readers.size(),
            i < last_reader_evaluating_defaults || !read_result.derived_columns.empty());
        forgetDerivedColumnsChangedByStep(read_result, i);

        track_prewhere_granules(i);
    }

    applyPatchesAfterReader(read_result, range_readers.size() - 1);

    /// Account the granules this block read and dropped by PREWHERE. For each granule, feed three flags to the
    /// mark combiner: whether rows reached the user predicate (`read`), whether any survived it (`survived`),
    /// and whether a synthesized dynamic filter removed rows from it (`contaminated`). `read` is `entering > 0`
    /// -- the survivors reaching the first query-PREWHERE reader, or the raw rows read when PREWHERE is first --
    /// so marks pruned before PREWHERE and granules emptied by an earlier mutation/row-policy filter are not
    /// read. A granule is counted as dropped only when it was read, nothing survived the last user step
    /// (`prewhere_prev_surviving == 0`, measured before any later dynamic filter), and no dynamic filter
    /// contaminated it. We also feed granules that a dynamic filter emptied before the user step (`read` false
    /// but `contaminated` true): they carry the contamination to the mark without being counted as read, which
    /// matters when another fragment of the same granule was cleanly emptied by the user predicate. Feeding is
    /// in mark order; `feedPrewhereGranuleMark` OR-s the flags of a granule split across blocks.
    /// A granule whose rest was skipped unread (see below) is `contaminated` too.
    if (prewhere_granule_stats_enabled)
    {
        /// The rest of the pending granule was skipped unread (`canSkipMark`, e.g. by the top-K threshold), so the
        /// user predicate did not reject the whole granule. This block may read no rows at all, so check it here.
        if (prewhere_pending_mark && read_result.in_progress_start_mark == prewhere_pending_mark
            && !read_result.raw_rows_per_granule.empty() && read_result.raw_rows_per_granule.front() == 0)
            prewhere_pending_contaminated = true;

        /// Feed this block's granules only when tracking ran (it does whenever any row reached PREWHERE in this
        /// block). When it did not, the per-granule vectors are empty; a pending mark from an earlier block is
        /// still finalized below once the cursor passes it.
        if (prewhere_tracking_started)
        {
            const auto & entering = rows_entering_prewhere.has_value() ? *rows_entering_prewhere : read_result.raw_rows_per_granule;

            /// Visit a granule if it was read, or if a dynamic filter touched it (so its contamination reaches
            /// the mark even when no row of this fragment reached the user predicate).
            std::vector<size_t> visit(entering.size(), 0);
            for (size_t granule = 0; granule < visit.size(); ++granule)
                if (entering[granule] > 0 || prewhere_dynamic_touched[granule])
                    visit[granule] = 1;

            read_result.forEachGranuleMark(visit, [&](size_t mark, size_t granule)
            {
                const bool read = entering[granule] > 0;
                const bool survived = read && prewhere_prev_surviving[granule] > 0;
                const bool contaminated = prewhere_dynamic_touched[granule] != 0;
                feedPrewhereGranuleMark(mark, read, survived, contaminated);
            });
        }

        /// Finalize the pending granule once the first reader's cursor has advanced past its mark, which
        /// proves it was read in full. Comparing the mark (not `numReadRowsInCurrentGranule() == 0`) is needed
        /// because the cursor may stop partway through a *later* granule that an earlier filter emptied, so it
        /// was not fed here; the pending, earlier granule is still complete. It stays pending only while the
        /// cursor is still inside it: a genuine split across blocks, or a granule cut short by early
        /// termination. This also finalizes it on early termination (LIMIT), which the task-end path would miss.
        if (prewhere_pending_mark && range_readers.front().currentMark() > *prewhere_pending_mark)
            finalizeCompletedPrewhereGranule();
    }

    return read_result;
}

void MergeTreeReadersChain::feedPrewhereGranuleMark(size_t mark, bool was_read, bool survived, bool contaminated)
{
    /// Marks arrive in non-decreasing order across the whole part read. The only repeat is the trailing
    /// granule of one block continuing as the leading granule of the next, so an equal mark means the same
    /// granule split across blocks: combine the flags instead of counting it twice.
    if (prewhere_pending_mark && *prewhere_pending_mark == mark)
    {
        /// Count the granule as read the first time a fragment of it reached the user predicate.
        if (was_read && !prewhere_pending_read)
            ProfileEvents::increment(ProfileEvents::GranulesReadByPrewhereReaders);
        prewhere_pending_read |= was_read;
        prewhere_pending_survived |= survived;
        prewhere_pending_contaminated |= contaminated;
        return;
    }

    /// A higher mark means the pending granule was read in full.
    if (prewhere_pending_mark)
        finalizeCompletedPrewhereGranule();

    prewhere_pending_mark = mark;
    prewhere_pending_read = was_read;
    prewhere_pending_survived = survived;
    prewhere_pending_contaminated = contaminated;

    /// Count the granule as read as soon as PREWHERE touches it, so an early-terminating query still reports
    /// the granules it read; whether it is also dropped is decided once the granule is complete. A fragment a
    /// dynamic filter emptied before the user step (`was_read` false) does not count as read.
    if (was_read)
        ProfileEvents::increment(ProfileEvents::GranulesReadByPrewhereReaders);
}

void MergeTreeReadersChain::finalizeCompletedPrewhereGranule()
{
    /// The pending granule has been read in full. It was dropped by PREWHERE only if the user predicate read
    /// it, rejected every surviving row, and no synthesized dynamic filter contaminated it (which would mean
    /// the user predicate alone cannot be shown to empty the granule).
    if (prewhere_pending_read && !prewhere_pending_survived && !prewhere_pending_contaminated)
    {
        ProfileEvents::increment(ProfileEvents::GranulesSkippedByPrewhereReaders);
        if (collect_prewhere_dropped_marks)
        {
            const size_t mark = *prewhere_pending_mark;
            if (!prewhere_dropped_marks.empty() && prewhere_dropped_marks.back().end == mark)
                ++prewhere_dropped_marks.back().end;
            else
                prewhere_dropped_marks.emplace_back(mark, mark + 1);
        }
    }

    prewhere_pending_mark.reset();
    prewhere_pending_read = false;
    prewhere_pending_survived = false;
    prewhere_pending_contaminated = false;
}

namespace
{

/// Whether `column` is stored in the column class of `type`, at the top level and inside the containers.
[[maybe_unused]] bool haveSameColumnClass(const IColumn & column, const IColumn & column_of_type)
{
    if (typeid(column) != typeid(column_of_type))
        return false;

    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
    {
        const auto & low_cardinality_of_type = assert_cast<const ColumnLowCardinality &>(column_of_type);
        return low_cardinality->nestedIsNullable() == low_cardinality_of_type.nestedIsNullable()
            && haveSameColumnClass(
                *low_cardinality->getDictionary().getNestedNotNullableColumn(),
                *low_cardinality_of_type.getDictionary().getNestedNotNullableColumn());
    }

    const bool is_container = typeid_cast<const ColumnNullable *>(&column) || typeid_cast<const ColumnArray *>(&column)
        || typeid_cast<const ColumnTuple *>(&column) || typeid_cast<const ColumnMap *>(&column);
    if (!is_container)
        return true;

    VectorWithMemoryTracking<const IColumn *> subcolumns;
    VectorWithMemoryTracking<const IColumn *> subcolumns_of_type;
    column.forEachSubcolumn([&](const auto & subcolumn) { subcolumns.push_back(subcolumn.get()); });
    column_of_type.forEachSubcolumn([&](const auto & subcolumn) { subcolumns_of_type.push_back(subcolumn.get()); });

    if (subcolumns.size() != subcolumns_of_type.size())
        return false;

    for (size_t i = 0; i < subcolumns.size(); ++i)
    {
        if (!haveSameColumnClass(*subcolumns[i], *subcolumns_of_type[i]))
            return false;
    }

    return true;
}

[[maybe_unused]] bool columnHasClassOfType(const IColumn & column, const IDataType & type)
{
    auto full_column = removeSpecialRepresentations(column.convertToFullColumnIfConst());
    return haveSameColumnClass(*full_column, *type.createColumn());
}

/// The rows a patch wrote into a column whose versions rose from `versions_before` to `versions` take the value of `patched`,
/// cast to `type`, or the row of `defaults` where the patch wrote a NULL: of `null_map` if it is set, else of `patched`.
/// `rows_with_defaults` marks the rows that hold a row of `defaults` after the patch.
ColumnPtr mergePatchedRows(
    const ColumnPtr & column,
    const ColumnPtr & patched,
    const DataTypePtr & patched_type,
    const ColumnPtr & null_map,
    const ColumnPtr & defaults,
    const DataTypePtr & type,
    const IColumn::Versions & versions_before,
    const IColumn::Versions & versions,
    IColumn::Filter & rows_with_defaults)
{
    size_t num_rows = column->size();
    auto full_patched = removeSpecialRepresentations(patched->convertToFullColumnIfConst());

    IColumn::Filter has_value(num_rows);
    ColumnPtr values;

    if (null_map)
    {
        const auto & is_null = assert_cast<const ColumnUInt8 &>(*null_map).getData();
        for (size_t row = 0; row < num_rows; ++row)
            has_value[row] = versions[row] > versions_before[row] && !is_null[row];

        values = castColumn({full_patched->filter(has_value, -1), patched_type, ""}, type);
    }
    else
    {
        full_patched = full_patched->convertToFullColumnIfLowCardinality();
        const auto & nullable = assert_cast<const ColumnNullable &>(*full_patched);
        for (size_t row = 0; row < num_rows; ++row)
            has_value[row] = versions[row] > versions_before[row] && !nullable.isNullAt(row);

        auto nested_type = removeNullable(removeLowCardinality(patched_type));
        values = castColumn({nullable.getNestedColumnPtr()->filter(has_value, -1), nested_type, ""}, type);
    }

    auto full_column = removeSpecialRepresentations(column->convertToFullColumnIfConst());
    auto full_defaults = removeSpecialRepresentations(defaults->convertToFullColumnIfConst());

    auto res = full_column->cloneEmpty();
    res->reserve(num_rows);

    for (size_t row = 0, value = 0; row < num_rows; ++row)
    {
        if (has_value[row])
        {
            res->insertFrom(*values, value++);
            rows_with_defaults[row] = 0;
        }
        else if (versions[row] > versions_before[row])
        {
            res->insertFrom(*full_defaults, row);
            rows_with_defaults[row] = 1;
        }
        else
        {
            res->insertFrom(*full_column, row);
        }
    }

    return res;
}

/// For each row of `written`, the value of `patched`, else the value of `evaluated`.
ColumnPtr combinePatchedAndEvaluatedRows(const ColumnPtr & patched, const ColumnPtr & evaluated, const IColumn::Filter & written)
{
    size_t num_rows = evaluated->size();
    size_t num_written = countBytesInFilter(written);

    if (num_written == 0)
        return evaluated;
    if (num_written == num_rows)
        return patched;

    auto full_patched = recursiveRemoveSparse(patched->convertToFullColumnIfConst());
    auto full_evaluated = recursiveRemoveSparse(evaluated->convertToFullColumnIfConst());

    auto res = full_evaluated->cloneEmpty();
    res->reserve(num_rows);

    for (size_t row = 0; row < num_rows; ++row)
        res->insertFrom(written[row] ? *full_patched : *full_evaluated, row);

    return res;
}

}

void MergeTreeReadersChain::executeActionsBeforePrewhere(
    ReadResult & result,
    Columns & read_columns,
    MergeTreeRangeReader & range_reader,
    const Block & previous_header,
    const NameSet & previous_step_columns,
    size_t num_read_rows) const
{
    auto * merge_tree_reader = range_reader.getReader();
    const auto * prewhere_info = range_reader.getPrewhereInfo();

    merge_tree_reader->fillVirtualColumns(read_columns, num_read_rows);

    /// fillMissingColumns() must be called after reading but before any filterings because
    /// some columns (e.g. arrays) might be only partially filled and thus not be valid and
    /// fillMissingColumns() fixes this.
    /// Names of columns produced by earlier chain steps (advertised in `previous_header`), so a
    /// subcolumn whose parent is among them is deferred to evaluateMissingDefaults, not default-filled.
    bool should_evaluate_missing_defaults = false;
    merge_tree_reader->fillMissingColumns(read_columns, should_evaluate_missing_defaults, num_read_rows, previous_step_columns);

    if (result.total_rows_per_granule != num_read_rows)
    {
        /// This can only happen when all columns are missing during the current read step,
        /// and num_read_rows is inferred from a previous read.
        if (result.num_rows != num_read_rows)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Mismatch in expected row count: total_rows_per_granule={}, num_rows={}, num_read_rows={}. "
                "This indicates an inconsistency in row filling logic when all columns are missing",
                result.total_rows_per_granule,
                result.num_rows,
                num_read_rows);
    }
    else if (result.num_rows != num_read_rows)
    {
        /// We have filter applied from the previous step
        /// So we need to apply it to the newly read rows
        if (!result.final_filter.present() || result.final_filter.countBytesInFilter() != result.num_rows)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Final filter is missing or has mistaching size, read_result: {}", result.dumpInfo());

        MergeTreeRangeReader::filterColumns(read_columns, result.final_filter);
    }

    auto patch_max_version = getMaxPatchVersionForStep(range_reader);
    const auto & result_header = range_reader.getReadSampleBlock();
    const auto & reader_columns = merge_tree_reader->getColumns();

    /// A column read in this step is a new instance of its data, just read from the disk. A column with the same name
    /// may have been read and patched in an earlier step and then projected out of the block by an on-fly mutation step,
    /// e.g. a subcolumn `b.x` read to evaluate `z DEFAULT b.x + 1` while the mutation outputs only its parent `b`. The
    /// versions of that earlier instance would make the patches skip the rows they updated there.
    if (!result.patch_versions_block.empty())
    {
        for (const auto & column : result_header)
        {
            auto version_name = PartDataVersionColumn::name + "_" + column.name;
            if (result.patch_versions_block.has(version_name))
                result.patch_versions_block.erase(version_name);
        }
    }

    const bool has_skip_set = prewhere_info && !prewhere_info->perform_alter_conversions;

    std::vector<bool> left_unconverted;
    if (has_skip_set)
    {
        const auto & skip = prewhere_info->columns_overwritten_by_chain;
        left_unconverted.reserve(reader_columns.size());

        for (const auto & name_and_type : reader_columns)
        {
            const auto name_in_storage = name_and_type.getNameInStorage();
            left_unconverted.push_back(skip.contains(name_in_storage) && !columns_consumed_by_chain_actions.contains(name_in_storage));
        }
    }

    /// The headers with the types the read columns have before and after the alter conversions.
    Block header_before_conversions;
    Block header_after_conversions;
    ColumnsForPatches columns_for_patches;

    /// The types the columns with `Normalized` patches are converted to alone before their patches,
    /// and the ones of them whose NULLs become the DEFAULT when they are converted to the requested type.
    DataTypes types_of_normalized_columns;
    NameSet columns_with_nulls_to_default;

    /// The values of the columns the part does not store before the patches that turn NULLs into them are applied.
    Columns defaults;
    bool has_patches_keeping_defaults = false;

    using enum ColumnForPatch::Stage;

    if (!patch_readers.empty())
    {
        VectorWithMemoryTracking<const NameAndTypePair *> requested_columns;
        requested_columns.reserve(reader_columns.size());

        header_before_conversions = result_header;
        header_after_conversions = result_header;

        for (const auto & name_and_type : reader_columns)
        {
            size_t pos = requested_columns.size();
            requested_columns.push_back(&name_and_type);

            auto type_before_conversions = merge_tree_reader->getColumnTypeBeforeConversions(pos, name_and_type.type);
            if (has_skip_set && left_unconverted[pos])
                header_after_conversions.getByPosition(pos).type = type_before_conversions;
            header_before_conversions.getByPosition(pos).type = std::move(type_before_conversions);
        }

        columns_for_patches = getColumnsForPatches(header_before_conversions, result_header, read_columns);

        for (size_t i = 0; i < patch_readers.size(); ++i)
        {
            auto & columns_for_patch = columns_for_patches[i];

            /// The chain overwrites such a column before reading it: only a patch in the type of the column in the part,
            /// applied before anything else, is harmless.
            if (has_skip_set)
            {
                std::erase_if(columns_for_patch, [&](const ColumnForPatch & column_for_patch)
                {
                    return column_for_patch.stage != Direct && left_unconverted[result_header.getPositionByName(column_for_patch.column_name)];
                });
            }

            if (patch_readers[i]->getPatchPart().perform_alter_conversions)
                continue;

            for (auto & column_for_patch : columns_for_patch)
            {
                size_t pos = result_header.getPositionByName(column_for_patch.column_name);
                const auto & requested = *requested_columns[pos];

                /// A column the part does not store (not even as a frozen default) holds its default: filled in place or
                /// evaluated from the DEFAULT expression. An old patch may write a NULL into it, which a stored column
                /// would turn into the DEFAULT when it is converted. Such patches are applied in their own type and their
                /// NULLs become the default the column holds.
                if (column_for_patch.stage != AfterDefaults && !merge_tree_reader->isColumnMissingInPart(pos))
                    continue;

                /// A subcolumn takes the NULLs of its column in the patch, see `addPatchPartsColumns`.
                if (requested.isSubcolumn())
                {
                    auto type_of_column_in_patch = patch_readers[i]->getColumnTypeInPatch(requested.getNameInStorage());
                    if (type_of_column_in_patch && type_of_column_in_patch->isNullable()
                        && !isNullableOrLowCardinalityNullable(requested.getTypeInStorage()))
                    {
                        column_for_patch.column_of_subcolumn_in_patch.emplace(requested.getNameInStorage(), type_of_column_in_patch);
                    }
                }

                if (!column_for_patch.column_of_subcolumn_in_patch
                    && (!isNullableOrLowCardinalityNullable(column_for_patch.type_in_patch)
                        || isNullableOrLowCardinalityNullable(requested.type)))
                    continue;

                column_for_patch.nulls_to_default = true;
                if (column_for_patch.stage != AfterDefaults)
                    column_for_patch.stage = Normalized;
                has_patches_keeping_defaults = true;
            }
        }

        /// The columns with `Normalized` patches stored in the part.
        for (const auto & columns_for_patch : columns_for_patches)
        {
            for (const auto & column_for_patch : columns_for_patch)
            {
                if (column_for_patch.stage != Normalized || column_for_patch.nulls_to_default)
                    continue;

                size_t pos = result_header.getPositionByName(column_for_patch.column_name);
                types_of_normalized_columns.resize(reader_columns.size());
                types_of_normalized_columns[pos] = column_for_patch.applied_type;

                const auto & type = result_header.getByPosition(pos).type;
                if (canContainNull(*column_for_patch.applied_type) && !isNullableOrLowCardinalityNullable(type))
                    columns_with_nulls_to_default.insert(column_for_patch.column_name);
            }
        }
    }

    auto apply_patches = [&](const Block & header, ColumnForPatch::Stage stage, const ColumnsForPatches & patches)
    {
        /// Apply patches without min version for new columns because
        /// if column is read on this step, it is not used by previous steps.
        applyPatches(
            header,
            read_columns,
            result.patch_versions_block,
            /*min_version=*/ {},
            patch_max_version,
            patches,
            {stage},
            result.columns_for_patches);
    };

    auto apply_patches_keeping_defaults = [&](const Block & header, ColumnForPatch::Stage stage, const ColumnsForPatches & patches)
    {
        if (!has_patches_keeping_defaults)
            return;

        defaults.resize(read_columns.size());
        for (const auto & columns_for_patch : patches)
        {
            for (const auto & column_for_patch : columns_for_patch)
            {
                if (column_for_patch.stage == stage && column_for_patch.nulls_to_default)
                {
                    size_t pos = result_header.getPositionByName(column_for_patch.column_name);
                    defaults[pos] = read_columns[pos];
                }
            }
        }

        applyPatchesKeepingDefaults(
            header,
            read_columns,
            defaults,
            result.patch_versions_block,
            patch_max_version,
            patches,
            stage,
            result.columns_for_patches);
    };

    /// The defaults are saved before any patch of the step is applied: another patch may write the row before.
    apply_patches_keeping_defaults(header_before_conversions, Normalized, columns_for_patches);
    apply_patches(header_before_conversions, Direct, columns_for_patches);

    if (!types_of_normalized_columns.empty())
    {
        Block block;
        NamesAndTypesList types;
        for (size_t pos = 0; pos < types_of_normalized_columns.size(); ++pos)
        {
            if (types_of_normalized_columns[pos])
            {
                const auto & column = header_before_conversions.getByPosition(pos);
                block.insert({read_columns[pos], column.type, column.name});
                types.emplace_back(column.name, types_of_normalized_columns[pos]);
            }
        }

        /// Without the DEFAULTs, so the NULLs are kept.
        DB::performRequiredConversions(block, types, merge_tree_reader->data_part_info_for_read->getContext(), /*column_defaults=*/ {});

        for (size_t pos = 0; pos < types_of_normalized_columns.size(); ++pos)
        {
            if (types_of_normalized_columns[pos])
            {
                auto & column = header_before_conversions.getByPosition(pos);
                read_columns[pos] = std::move(block.getByName(column.name).column);
                column.type = types_of_normalized_columns[pos];
            }
        }

        apply_patches(header_before_conversions, Normalized, columns_for_patches);
    }

    /// Apply alter conversions for columns read by this step.
    ///
    /// On-fly UPDATE/DELETE steps that precede a pending `ALTER MODIFY COLUMN` are built
    /// by `AlterConversions::getMutationSteps` with `perform_alter_conversions = false`,
    /// because the on-fly action's DAG embeds its own CAST for the columns the mutation
    /// overwrites. Pre-casting the on-disk value would fail on values the UPDATE is
    /// about to replace (e.g. `CAST('x' AS UInt64)` before `UPDATE v = '100'`).
    ///
    /// The same step also produces pass-through columns the mutation never touches.
    /// Skipping conversion for those leaves the block advertising the post-MODIFY
    /// metadata type over the on-disk column class, and downstream operators
    /// (`MergingSortedTransform`'s `ColumnLowCardinality::insertFrom`, `NativeWriter`'s
    /// `typeid_cast<ColumnLowCardinality>`, etc.) trip on the type vs. storage mismatch.
    ///
    /// `prewhere_info->columns_overwritten_by_chain` is the set of columns the chain
    /// will overwrite. Null those out around `performRequiredConversions` so they are
    /// skipped, then restore them so the step's action sees them in their on-disk form.
    /// When the skip set is empty (e.g. a metadata-only / lazy `ALTER MODIFY COLUMN` with no
    /// chained UPDATE/DELETE) the loop below is a pass-through and every read column is
    /// converted. Not converting here would leave an on-disk column (e.g. a lazy JSON
    /// type-hint path still stored as `Dynamic`) advertising the post-`MODIFY` metadata type,
    /// which later trips `materialize` in `evaluateMissingDefaults` when the column is read
    /// through the text-index paths (exact-equals direct read or the LIKE fallback).
    ///
    /// A column is exempt from conversion ONLY when its on-disk value is about to be
    /// discarded and replaced before anything genuinely reads it. If a mutation step consumes
    /// the column as a function input first (e.g. `materialize(a)` from
    /// `UPDATE b = isNotNull(materialize(a))` before `UPDATE a = ...`, or a self-read like
    /// `UPDATE a = materialize(a)`), that action expects it in the post-`MODIFY` type, so it
    /// must still be converted. `columns_consumed_by_chain_actions` holds exactly those
    /// columns; keep them out of the skip set so the conversion still runs.
    if (!has_skip_set)
    {
        merge_tree_reader->performRequiredConversions(read_columns, types_of_normalized_columns, columns_with_nulls_to_default);
    }
    else
    {
        /// Skip conversion for overwritten columns, EXCEPT those a mutation step consumes
        /// before any step overwrites them (`columns_consumed_by_chain_actions`): those must
        /// arrive in the post-`MODIFY` type their consuming action was built against.
        Columns saved(read_columns.size());
        for (size_t pos = 0; pos < left_unconverted.size(); ++pos)
        {
            if (left_unconverted[pos])
            {
                saved[pos] = read_columns[pos];
                read_columns[pos] = nullptr;
            }
        }

        merge_tree_reader->performRequiredConversions(read_columns, types_of_normalized_columns, columns_with_nulls_to_default);

        for (size_t pos = 0; pos < left_unconverted.size(); ++pos)
        {
            if (left_unconverted[pos])
                read_columns[pos] = std::move(saved[pos]);
        }
    }

    apply_patches(header_after_conversions, AfterConversions, columns_for_patches);

    /// If some columns absent in part, then evaluate default values
    if (should_evaluate_missing_defaults)
    {
        /// The columns built here from their `DEFAULT` are built again at a later boundary that changes a column they read.
        /// The sort-key columns are not: they keep the values their `DEFAULT` gave, the rows of the part are sorted by them.
        if (has_mutation_steps)
        {
            size_t pos = 0;
            for (const auto & name_and_type : merge_tree_reader->getOriginalRequestedColumns())
            {
                if (!read_columns[pos] && !merge_tree_reader->isColumnOfSortingKey(name_and_type.getNameInStorage())
                    && std::ranges::none_of(result.derived_columns, [&](const auto & column) { return column.name == name_and_type.name; }))
                    result.derived_columns.push_back(name_and_type);
                ++pos;
            }
        }

        /// The columns the chain overwrites keep their types in the part.
        DataTypes types_after_conversions;
        if (has_skip_set && std::ranges::find(left_unconverted, true) != left_unconverted.end())
        {
            size_t pos = 0;
            for (const auto & name_and_type : reader_columns)
            {
                types_after_conversions.push_back(left_unconverted[pos]
                    ? merge_tree_reader->getColumnTypeBeforeConversions(pos, name_and_type.type)
                    : name_and_type.type);
                ++pos;
            }
        }

        /// A column the part does not store is evaluated after the patches of the columns its `DEFAULT` reads, so that it
        /// reads the updated values, as the columns stored in the part are patched before.
        NameSet patched_columns;
        for (const auto & columns_for_patch : columns_for_patches)
        {
            for (const auto & column_for_patch : columns_for_patch)
            {
                if (column_for_patch.stage == AfterDefaults)
                    patched_columns.insert(column_for_patch.column_name);
            }
        }

        if (patched_columns.empty())
        {
            evaluateMissingDefaults(range_reader, result, previous_header, read_columns, types_after_conversions);
        }
        else
        {
            auto waves = merge_tree_reader->getWavesOfMissingDefaults(read_columns, patched_columns);
            evaluateWavesWithPatches(
                header_after_conversions,
                read_columns,
                waves,
                columns_for_patches,
                result.patch_versions_block,
                patch_max_version,
                result.columns_for_patches,
                result.num_rows,
                [&](Columns & columns, const VectorWithMemoryTracking<size_t> & positions, const IColumn::Filter * rows)
                {
                    evaluateMissingDefaults(range_reader, result, previous_header, columns, types_after_conversions, &positions, rows);
                });

            return;
        }
    }

    apply_patches_keeping_defaults(header_after_conversions, AfterDefaults, columns_for_patches);
    apply_patches(header_after_conversions, AfterDefaults, columns_for_patches);
}

void MergeTreeReadersChain::evaluateWavesWithPatches(
    const Block & header,
    Columns & columns,
    const VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> & waves,
    const ColumnsForPatches & columns_for_patches,
    Block & versions_block,
    std::optional<UInt64> max_version,
    const Block & additional_columns,
    size_t num_rows,
    const EvaluateDefaults & evaluate) const
{
    using enum ColumnForPatch::Stage;
    UInt64 source_data_version = patch_readers.front()->getPatchPart().source_data_version;

    for (const auto & wave : waves)
    {
        NameSet wave_columns;
        for (size_t pos : wave)
            wave_columns.insert(header.getByPosition(pos).name);

        ColumnsForPatches wave_patches(columns_for_patches.size());
        MapWithMemoryTracking<String, IColumn::Versions> versions_before;
        bool has_patches_keeping_defaults = false;

        for (size_t i = 0; i < columns_for_patches.size(); ++i)
        {
            for (const auto & column_for_patch : columns_for_patches[i])
            {
                if (column_for_patch.stage != AfterDefaults || !wave_columns.contains(column_for_patch.column_name))
                    continue;

                wave_patches[i].push_back(column_for_patch);
                has_patches_keeping_defaults |= column_for_patch.nulls_to_default;

                if (!versions_before.contains(column_for_patch.column_name))
                {
                    const auto & versions = addDataVersionForColumn(versions_block, column_for_patch.column_name, num_rows, source_data_version);
                    versions_before.emplace(column_for_patch.column_name, IColumn::Versions(versions.begin(), versions.end()));
                }
            }
        }

        if (versions_before.empty())
        {
            evaluate(columns, wave, nullptr);
            continue;
        }

        /// The patches are applied first, to placeholders of the patched columns, which are evaluated after only in the
        /// rows a patch did not write: a `DEFAULT` is not executed in a row whose value it would not give. The other
        /// columns of the wave are evaluated in all rows.
        VectorWithMemoryTracking<size_t> positions_with_patches;
        VectorWithMemoryTracking<size_t> positions_without_patches;
        for (size_t pos : wave)
        {
            if (versions_before.contains(header.getByPosition(pos).name))
                positions_with_patches.push_back(pos);
            else
                positions_without_patches.push_back(pos);
        }

        for (size_t pos : positions_with_patches)
            columns[pos] = header.getByPosition(pos).type->createColumnConstWithDefaultValue(num_rows)->convertToFullColumnIfConst();

        /// A row where an old patch wrote a NULL holds the default, unless a newer patch writes it after: it is evaluated
        /// as a row no patch wrote.
        MapWithMemoryTracking<String, IColumn::Filter> rows_with_defaults;
        MapWithMemoryTracking<String, IColumn::Versions> versions_after_defaults;

        if (has_patches_keeping_defaults)
        {
            applyPatchesKeepingDefaults(
                header, columns, /*defaults=*/ Columns(columns), versions_block, max_version, wave_patches, AfterDefaults,
                additional_columns, &rows_with_defaults);

            for (const auto & [name, _] : rows_with_defaults)
            {
                const auto & versions = addDataVersionForColumn(versions_block, name, num_rows, source_data_version);
                versions_after_defaults.emplace(name, IColumn::Versions(versions.begin(), versions.end()));
            }
        }

        applyPatches(header, columns, versions_block, /*min_version=*/ {}, max_version, wave_patches, {AfterDefaults}, additional_columns);

        MapWithMemoryTracking<String, IColumn::Filter> written_rows;
        IColumn::Filter needed_rows(num_rows, 0);
        for (size_t pos : positions_with_patches)
        {
            const auto & name = header.getByPosition(pos).name;
            const auto & before = versions_before.at(name);
            const auto & versions = addDataVersionForColumn(versions_block, name, num_rows, source_data_version);
            const auto * with_defaults = rows_with_defaults.contains(name) ? &rows_with_defaults.at(name) : nullptr;
            const auto * after_defaults = versions_after_defaults.contains(name) ? &versions_after_defaults.at(name) : nullptr;

            auto & written = written_rows[name];
            written.resize(num_rows);
            for (size_t row = 0; row < num_rows; ++row)
            {
                bool holds_default = with_defaults && (*with_defaults)[row] && versions[row] <= (*after_defaults)[row];
                written[row] = versions[row] > before[row] && !holds_default;
                needed_rows[row] |= !written[row];
            }
        }

        Columns patched(columns.size());
        for (size_t pos : positions_with_patches)
            patched[pos] = std::exchange(columns[pos], nullptr);

        if (!positions_without_patches.empty())
            evaluate(columns, positions_without_patches, nullptr);

        size_t num_needed_rows = countBytesInFilter(needed_rows);
        if (num_needed_rows == 0)
        {
            for (size_t pos : positions_with_patches)
                columns[pos] = std::move(patched[pos]);
            continue;
        }

        evaluate(columns, positions_with_patches, num_needed_rows == num_rows ? nullptr : &needed_rows);

        for (size_t pos : positions_with_patches)
            columns[pos] = combinePatchedAndEvaluatedRows(patched[pos], columns[pos], written_rows.at(header.getByPosition(pos).name));
    }
}

void MergeTreeReadersChain::evaluateMissingDefaults(
    MergeTreeRangeReader & range_reader,
    const ReadResult & result,
    const Block & previous_header,
    Columns & columns,
    const DataTypes & types,
    const VectorWithMemoryTracking<size_t> * positions,
    const IColumn::Filter * rows) const
{
    chassert(range_reader.getReader()->mayEvaluateMissingDefaults());
    chassert(!rows || positions);

    Block additional_columns;
    if (!previous_header.empty())
        additional_columns = previous_header.cloneWithColumns(result.columns);

    for (const auto & col : result.additional_columns)
        additional_columns.insert(col);

    if (!rows)
    {
        addDummyColumnWithRowCount(additional_columns, result.num_rows);
        range_reader.getReader()->evaluateMissingDefaults(additional_columns, columns, types, positions);
        return;
    }

    /// Evaluated on the selected rows only, and the other rows are filled with the defaults of the types.
    size_t num_selected_rows = countBytesInFilter(*rows);
    for (auto & column : additional_columns)
        column.column = column.column->filter(*rows, num_selected_rows);

    addDummyColumnWithRowCount(additional_columns, num_selected_rows);

    Columns selected_columns(columns.size());
    for (size_t pos = 0; pos < columns.size(); ++pos)
    {
        if (columns[pos])
            selected_columns[pos] = columns[pos]->filter(*rows, num_selected_rows);
    }

    range_reader.getReader()->evaluateMissingDefaults(additional_columns, selected_columns, types, positions);

    for (size_t pos : *positions)
    {
        auto column = IColumn::mutate(recursiveRemoveSparse(selected_columns[pos]->convertToFullColumnIfConst()));
        column->expand(*rows, /*inverted=*/ false);
        columns[pos] = std::move(column);
    }
}

void MergeTreeReadersChain::executePrewhereActions(
    MergeTreeRangeReader & reader, ReadResult & result, const Block & previous_header, bool is_last_reader, bool keep_additional_columns)
{
    reader.executePrewhereActionsAndFilterColumns(result, previous_header, keep_additional_columns);
    result.checkInternalConsistency();

    if (!result.can_return_prewhere_column_without_filtering && is_last_reader)
    {
        if (!result.filterWasApplied())
        {
            /// TODO: another solution might be to set all 0s from final filter into the prewhere column
            /// and not filter all the columns here but rely on filtering in WHERE.
            result.applyFilter(result.final_filter);
            result.checkInternalConsistency();
        }

        result.can_return_prewhere_column_without_filtering = true;
    }

    const auto & sample_block = reader.getSampleBlock();
    if (result.num_rows != 0 && result.columns.size() != sample_block.columns())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Number of columns in result doesn't match number of columns in sample block, read_result: {}, sample block: {}",
            result.dumpInfo(), sample_block.dumpStructure());
}

void MergeTreeReadersChain::addPatchVirtuals(ReadResult & result, const Block & header) const
{
    if (patch_readers.empty() || result.num_rows == 0)
        return;

    auto result_block = header.cloneWithColumns(result.columns);
    addPatchVirtuals(result.columns_for_patches, result_block);
}

void MergeTreeReadersChain::addPatchVirtuals(Block & to, const Block & from) const
{
    const auto & system_columns = getAllPatchPartSystemColumns();
    for (const auto & column : system_columns)
    {
        /// All system columns must be read on previous steps.
        if (!to.has(column.name) && from.has(column.name))
            to.insert(from.getByName(column.name));
    }

    /// Save sorting key columns required for applying MergeOnKey patches.
    for (const auto & patch_reader : patch_readers)
    {
        const auto & patch = patch_reader->getPatchPart();

        if (patch.mode == PatchMode::MergeOnKey && patch.sorting_key)
        {
            for (const auto & name : patch.sorting_key->column_names)
            {
                if (!to.has(name) && from.has(name))
                    to.insert(from.getByName(name));
            }
        }
    }
}

Block MergeTreeReadersChain::executeSortingKeyExpressions(const Block & result_header, ReadResult & read_result)
{
    /// Sort-key columns of MergeOnKey patches are required for key comparisons but may be missing on disk.
    auto & first_reader = range_readers.front();
    auto * merge_tree_reader = first_reader.getReader();

    bool should_evaluate_missing_defaults = false;
    merge_tree_reader->fillMissingColumns(read_result.columns, should_evaluate_missing_defaults, read_result.num_rows);

    /// The alter conversions are performed later, so the columns still have their types in the part.
    Block header_before_conversions = result_header;
    DataTypes types_before_conversions;
    types_before_conversions.reserve(result_header.columns());

    for (const auto & name_and_type : merge_tree_reader->getColumns())
    {
        size_t pos = types_before_conversions.size();
        types_before_conversions.push_back(merge_tree_reader->getColumnTypeBeforeConversions(pos, name_and_type.type));
        header_before_conversions.getByPosition(pos).type = types_before_conversions.back();
    }

    if (should_evaluate_missing_defaults)
    {
        NameSet required_key_columns;
        for (const auto & patch_reader : patch_readers)
        {
            const auto & patch = patch_reader->getPatchPart();

            if (patch.mode == PatchMode::MergeOnKey && patch.sorting_key)
            {
                auto key_columns = getKeyColumnsRequiredForPatch(patch);
                required_key_columns.insert(key_columns.begin(), key_columns.end());
            }
        }

        auto is_missing_key_column = [&](size_t pos)
        {
            const auto & column_name = result_header.getByPosition(pos).name;
            return !read_result.columns[pos] && required_key_columns.contains(column_name);
        };

        size_t num_columns = result_header.columns();
        bool has_missing_key_columns = false;

        for (size_t pos = 0; pos < num_columns; ++pos)
        {
            if (is_missing_key_column(pos))
            {
                has_missing_key_columns = true;
                break;
            }
        }

        if (has_missing_key_columns)
        {
            auto columns_with_defaults = read_result.columns;
            evaluateMissingDefaults(first_reader, read_result, /*previous_header=*/ {}, columns_with_defaults, types_before_conversions);

            for (size_t pos = 0; pos < num_columns; ++pos)
            {
                if (is_missing_key_column(pos))
                    read_result.columns[pos] = columns_with_defaults[pos];
            }
        }
    }

    auto main_block = header_before_conversions.cloneWithColumns(read_result.columns);

    /// Materialize the sort-key result columns of MergeOnKey patches on `main_block` once per main block.
    for (const auto & patch_reader : patch_readers)
    {
        const auto & patch = patch_reader->getPatchPart();
        if (patch.mode != PatchMode::MergeOnKey || !patch.sorting_key)
            continue;

        auto is_missing = [&](const String & name)
        {
            const auto * column = main_block.findByName(name);
            return !column || !column->column;
        };

        if (patch.sorting_key->expression && std::ranges::any_of(patch.sorting_key->column_names, is_missing))
        {
            auto block_for_key = header_before_conversions.cloneWithColumns(read_result.columns);
            patch.sorting_key->expression->execute(block_for_key);

            for (const auto & name : patch.sorting_key->column_names)
            {
                if (!main_block.has(name))
                    main_block.insert(block_for_key.getByName(name));
            }
        }

        for (const auto & name : patch.sorting_key->column_names)
        {
            /// Key comparisons require the same column class on all sides.
            auto & key_column = main_block.getByName(name);

            chassert(key_column.column);
            key_column.column = recursiveRemoveLowCardinality(removeSpecialRepresentations(key_column.column->convertToFullColumnIfConst()));
            key_column.type = recursiveRemoveLowCardinality(key_column.type);

            if (!read_result.columns_for_patches.has(name))
                read_result.columns_for_patches.insert(key_column);
        }
    }

    return main_block;
}

void MergeTreeReadersChain::readPatches(const Block & result_header, std::vector<MarkRanges> & patch_ranges, ReadResult & read_result)
{
    if (patch_readers.empty())
        return;

    auto main_block = executeSortingKeyExpressions(result_header, read_result);

    for (size_t i = 0; i < patches_results.size(); ++i)
    {
        auto & patch_results = patches_results[i];

        /// Remove patches that are not needed for current block anymore.
        while (!patch_results.empty() && !patch_readers[i]->needOldPatch(read_result, *patch_results.front(), main_block))
        {
            patch_results.pop_front();
        }

        const auto * last_read_patch = patch_results.empty() ? nullptr : patch_results.back().get();
        auto new_patches = patch_readers[i]->readPatches(patch_ranges[i], read_result, main_block, last_read_patch);
        patch_results.insert(patch_results.end(), new_patches.begin(), new_patches.end());
    }
}

ColumnsForPatches MergeTreeReadersChain::getColumnsForPatches(
    const Block & header_before_conversions, const Block & header, const Columns & columns) const
{
    ColumnsForPatches res;
    if (patch_readers.empty())
        return res;

    using enum ColumnForPatch::Stage;

    for (const auto & patch_reader : patch_readers)
    {
        const auto & patch = patch_reader->getPatchPart();
        const auto & patch_columns = patch.part->getColumnsDescription();
        const auto & alter_conversions = patch.part->getAlterConversions();

        const auto & sorting_key_columns = patch.stored_sorting_key_columns;
        auto & columns_for_patch = res.emplace_back();

        for (size_t pos = 0; pos < header.columns(); ++pos)
        {
            const auto & column = header.getByPosition(pos);
            if (isPatchPartSystemColumn(column.name))
                continue;

            String column_name_in_patch = column.name;
            if (alter_conversions && alter_conversions->isColumnRenamed(column.name))
                column_name_in_patch = alter_conversions->getColumnOldName(column.name);

            /// Sorting key columns are never updated.
            if (sorting_key_columns.contains(column_name_in_patch))
                continue;

            if (!patch_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, column_name_in_patch))
                continue;

            const auto & type_before_conversions = header_before_conversions.getByPosition(pos).type;
            auto type_in_patch = patch_reader->getColumnTypeInPatch(column.name);
            if (!type_in_patch)
                type_in_patch = patch.perform_alter_conversions ? column.type : type_before_conversions;

            /// Add requested column name, not the column name in patch, for correct applying patches.
            /// This column name is translated to the column name in patch in MergeTree reader.
            /// If columns is not created at this stage, it will be filled with defaults at the latest stage of reading.
            ///
            /// A patch older than a pending `MODIFY COLUMN` is applied before the conversions, so that the conversion reads
            /// the result of the update, as the mutation of `MODIFY COLUMN` does. A newer patch has the requested type.
            if (!columns[pos])
                columns_for_patch.push_back({column.name, AfterDefaults, type_in_patch, column.type});
            else if (patch.perform_alter_conversions)
                columns_for_patch.push_back({column.name, AfterConversions, type_in_patch, column.type});
            else if (type_in_patch->equals(*type_before_conversions))
                columns_for_patch.push_back({column.name, Direct, type_in_patch, type_before_conversions});
            else
                columns_for_patch.push_back({column.name, Normalized, type_in_patch, column.type});
        }
    }

    /// A column with `Normalized` patches is converted alone to one type, in which all of them are applied: the requested
    /// type, holding NULLs if the column or one of the patches has them and the requested type does not, so that the
    /// conversion to the requested type replaces them by the DEFAULT.
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<ColumnForPatch *>> normalized_patches;
    for (auto & columns_for_patch : res)
    {
        for (auto & column_for_patch : columns_for_patch)
        {
            if (column_for_patch.stage == Normalized)
                normalized_patches[column_for_patch.column_name].push_back(&column_for_patch);
        }
    }

    for (const auto & [column_name, patches_of_column] : normalized_patches)
    {
        size_t pos = header.getPositionByName(column_name);
        const auto & type = header.getByPosition(pos).type;
        const auto & type_before_conversions = header_before_conversions.getByPosition(pos).type;

        bool has_nulls = isNullableOrLowCardinalityNullable(type_before_conversions);
        for (const auto * column_for_patch : patches_of_column)
            has_nulls |= isNullableOrLowCardinalityNullable(column_for_patch->type_in_patch);

        auto applied_type = type;
        auto stage = Normalized;
        if (has_nulls && !isNullableOrLowCardinalityNullable(type))
        {
            auto type_with_nulls = makeNullableOrLowCardinalityNullableSafe(type);
            if (canContainNull(*type_with_nulls))
                applied_type = std::move(type_with_nulls);
            /// The NULLs of the column cannot be kept until the conversion: the patches are applied after it.
            else if (isNullableOrLowCardinalityNullable(type_before_conversions))
                stage = AfterConversions;
        }

        for (auto * column_for_patch : patches_of_column)
        {
            column_for_patch->stage = stage;
            column_for_patch->applied_type = applied_type;
        }
    }

    return res;
}

void MergeTreeReadersChain::forgetDerivedColumnsChangedByStep(ReadResult & result, size_t reader_index) const
{
    if (result.derived_columns.empty() || reader_index >= columns_changed_by_step.size() || columns_changed_by_step[reader_index].empty())
        return;

    const auto & changed = columns_changed_by_step[reader_index];
    result.derived_columns.remove_if([&](const NameAndTypePair & column) { return changed.contains(column.getNameInStorage()); });
}

String MergeTreeReadersChain::getNameInStorage(const String & name) const
{
    auto it = name_in_storage_by_read_name.find(name);
    return it != name_in_storage_by_read_name.end() ? it->second : name;
}

void MergeTreeReadersChain::markPatchesKeepingDefaults(
    size_t reader, ColumnsForPatch & columns_for_patch, const Block & header, const VectorWithMemoryTracking<NameAndTypePair> & columns) const
{
    using enum ColumnForPatch::Stage;
    if (patch_readers[reader]->getPatchPart().perform_alter_conversions)
        return;

    /// See `executeActionsBeforePrewhere`.
    for (auto & column_for_patch : columns_for_patch)
    {
        if (column_for_patch.stage != AfterDefaults)
            continue;

        const auto & requested = columns.at(header.getPositionByName(column_for_patch.column_name));
        if (requested.isSubcolumn())
        {
            auto type_of_column_in_patch = patch_readers[reader]->getColumnTypeInPatch(requested.getNameInStorage());
            if (type_of_column_in_patch && type_of_column_in_patch->isNullable()
                && !isNullableOrLowCardinalityNullable(requested.getTypeInStorage()))
            {
                column_for_patch.column_of_subcolumn_in_patch.emplace(requested.getNameInStorage(), type_of_column_in_patch);
            }
        }

        if (!column_for_patch.column_of_subcolumn_in_patch
            && (!isNullableOrLowCardinalityNullable(column_for_patch.type_in_patch) || isNullableOrLowCardinalityNullable(requested.type)))
            continue;

        column_for_patch.nulls_to_default = true;
    }
}

void MergeTreeReadersChain::applyWindowPatches(
    const Block & header,
    Columns & columns,
    ReadResult & result,
    size_t reader_index,
    std::optional<UInt64> min_version,
    std::optional<UInt64> max_version,
    NameSet & patched_columns_in_storage) const
{
    using enum ColumnForPatch::Stage;
    auto columns_for_patches = getColumnsForPatches(header, header, columns);

    /// A later step overwrites these columns before reading them, so their patches are discarded and a pre-`MODIFY` one
    /// may not convert to the column's type.
    if (reader_index < columns_without_patches_after_step.size() && !columns_without_patches_after_step[reader_index].empty())
    {
        const auto & without_patches = columns_without_patches_after_step[reader_index];
        for (auto & columns_for_patch : columns_for_patches)
            std::erase_if(columns_for_patch, [&](const ColumnForPatch & column) { return without_patches.contains(column.column_name); });
    }

    bool has_normalized = false;
    for (const auto & columns_for_patch : columns_for_patches)
    {
        for (const auto & column_for_patch : columns_for_patch)
        {
            patched_columns_in_storage.insert(getNameInStorage(column_for_patch.column_name));
            has_normalized |= column_for_patch.stage == Normalized;
        }
    }

    /// A patch older than a pending `MODIFY COLUMN` in the type of the column is applied as it is.
    applyPatches(
        header, columns, result.patch_versions_block, min_version, max_version, columns_for_patches,
        {Direct, AfterConversions, AfterDefaults}, result.columns_for_patches);

    if (!has_normalized)
        return;

    /// A patch older than a pending `MODIFY COLUMN` in another type: the column is converted to the type the patch is applied
    /// in, which may keep its NULLs, patched, and converted back, a NULL becoming the `DEFAULT`, which may read the other
    /// columns, as the conversion of a stored column does.
    Block normalized_header = header;
    NamesAndTypesList types_to_convert_back;
    NameSet columns_with_nulls_to_default;

    for (const auto & columns_for_patch : columns_for_patches)
    {
        for (const auto & column_for_patch : columns_for_patch)
        {
            if (column_for_patch.stage != Normalized)
                continue;

            size_t pos = header.getPositionByName(column_for_patch.column_name);
            auto & column = normalized_header.getByPosition(pos);
            if (column.type->equals(*column_for_patch.applied_type))
                continue;

            const auto & type = header.getByPosition(pos).type;
            columns[pos] = castColumn({columns[pos], type, column.name}, column_for_patch.applied_type);
            column.type = column_for_patch.applied_type;
            types_to_convert_back.emplace_back(column.name, type);

            if (canContainNull(*column_for_patch.applied_type) && !isNullableOrLowCardinalityNullable(type))
                columns_with_nulls_to_default.insert(column.name);
        }
    }

    applyPatches(
        normalized_header, columns, result.patch_versions_block, min_version, max_version, columns_for_patches,
        {Normalized}, result.columns_for_patches);

    if (types_to_convert_back.empty())
        return;

    /// The `DEFAULT` may read any column of the block, and the ones a step projected out.
    Block block = normalized_header.cloneWithColumns(columns);
    const auto & result_header = range_readers[reader_index].getSampleBlock();
    for (size_t pos = 0; pos < result_header.columns() && pos < result.columns.size(); ++pos)
    {
        const auto & column = result_header.getByPosition(pos);
        if (!block.has(column.name) && result.columns[pos])
            block.insert({result.columns[pos], column.type, column.name});
    }
    for (const auto & column : result.additional_columns)
    {
        if (!block.has(column.name))
            block.insert(column);
    }

    range_readers[reader_index].getReader()->performConversionsWithDefaults(block, types_to_convert_back, columns_with_nulls_to_default);

    for (const auto & column : types_to_convert_back)
        columns[header.getPositionByName(column.name)] = block.getByName(column.name).column;
}

void MergeTreeReadersChain::rebuildDerivedColumns(ReadResult & result, size_t reader_index, std::optional<UInt64> max_version) const
{
    const auto & result_header = range_readers[reader_index].getSampleBlock();

    /// The derived columns are built again from a block of all the columns: they may read each other and the ones a step
    /// projected out into `additional_columns`.
    Block block = result_header.cloneWithColumns(result.columns);
    size_t num_result_columns = block.columns();
    for (const auto & column : result.additional_columns)
    {
        if (!block.has(column.name))
            block.insert(column);
    }

    NameSet derived_names;
    for (const auto & column : result.derived_columns)
    {
        if (block.has(column.name))
            derived_names.insert(column.name);
    }

    if (derived_names.empty())
        return;

    NamesAndTypesList columns_list;
    VectorWithMemoryTracking<size_t> positions;
    Columns columns = block.getColumns();

    for (size_t pos = 0; pos < block.columns(); ++pos)
    {
        const auto & column = block.getByPosition(pos);
        auto derived = std::ranges::find_if(result.derived_columns, [&](const auto & d) { return d.name == column.name; });
        if (derived != result.derived_columns.end())
        {
            columns_list.push_back(*derived);
            positions.push_back(pos);
            columns[pos] = nullptr;

            auto version_name = PartDataVersionColumn::name + "_" + column.name;
            if (result.patch_versions_block.has(version_name))
                result.patch_versions_block.erase(version_name);
        }
        else
        {
            columns_list.emplace_back(column.name, column.type);
        }
    }

    const auto * reader = range_readers[reader_index].getReader();
    Block header = block.cloneEmpty();

    ColumnsForPatches columns_for_patches;
    NameSet patched_columns;

    if (!patch_readers.empty())
    {
        columns_for_patches = getColumnsForPatches(header, header, columns);
        VectorWithMemoryTracking<NameAndTypePair> columns_vector(columns_list.begin(), columns_list.end());

        for (size_t i = 0; i < columns_for_patches.size(); ++i)
        {
            std::erase_if(columns_for_patches[i], [&](const ColumnForPatch & column) { return !derived_names.contains(column.column_name); });
            markPatchesKeepingDefaults(i, columns_for_patches[i], header, columns_vector);

            for (const auto & column_for_patch : columns_for_patches[i])
                patched_columns.insert(column_for_patch.column_name);
        }
    }

    auto waves = reader->getWavesOfDefaults(columns_list, positions, patched_columns);
    VectorWithMemoryTracking<NameAndTypePair> columns_vector(columns_list.begin(), columns_list.end());

    auto evaluate = [&](Columns & evaluated_columns, const VectorWithMemoryTracking<size_t> & evaluated_positions, const IColumn::Filter * rows)
    {
        size_t num_rows = rows ? countBytesInFilter(*rows) : result.num_rows;

        Block inputs;
        for (size_t pos = 0; pos < evaluated_columns.size(); ++pos)
        {
            if (!evaluated_columns[pos])
                continue;

            const auto & column = header.getByPosition(pos);
            inputs.insert({rows ? evaluated_columns[pos]->filter(*rows, num_rows) : evaluated_columns[pos], column.type, column.name});
        }

        NamesAndTypesList to_evaluate;
        for (size_t pos : evaluated_positions)
        {
            const auto & column = header.getByPosition(pos);
            inputs.insert({column.type->createColumnConstWithDefaultValue(num_rows), column.type, column.name});
            to_evaluate.push_back(columns_vector[pos]);
        }

        reader->evaluateDefaults(inputs, to_evaluate);

        for (size_t pos : evaluated_positions)
        {
            auto column = inputs.getByName(header.getByPosition(pos).name).column;
            if (rows)
            {
                auto expanded = IColumn::mutate(recursiveRemoveSparse(column->convertToFullColumnIfConst()));
                expanded->expand(*rows, /*inverted=*/ false);
                column = std::move(expanded);
            }
            evaluated_columns[pos] = std::move(column);
        }
    };

    if (patched_columns.empty())
    {
        for (const auto & wave : waves)
            evaluate(columns, wave, nullptr);
    }
    else
    {
        evaluateWavesWithPatches(
            header, columns, waves, columns_for_patches, result.patch_versions_block, max_version, result.columns_for_patches,
            result.num_rows, evaluate);
    }

    for (size_t pos = 0; pos < num_result_columns; ++pos)
        result.columns[pos] = columns[pos];

    for (size_t pos = num_result_columns; pos < columns.size(); ++pos)
        result.additional_columns.getByName(header.getByPosition(pos).name).column = columns[pos];
}

void MergeTreeReadersChain::applyPatchesAfterReader(ReadResult & result, size_t reader_index)
{
    if (result.num_rows == 0 || result.columns.empty())
        return;

    auto & current_reader = range_readers.at(reader_index);
    const auto & result_header = current_reader.getSampleBlock();

    std::optional<UInt64> min_version;
    std::optional<UInt64> max_version;
    NameSet changed_columns;

    if (!patch_readers.empty())
    {
        min_version = getMaxPatchVersionForStep(current_reader);
        if (reader_index + 1 != range_readers.size())
            max_version = getMaxPatchVersionForStep(range_readers[reader_index + 1]);
    }

    if (!patch_readers.empty() && min_version != max_version)
    {
        if (min_version.has_value())
        {
            for (auto & column : result.patch_versions_block)
                column.column = ColumnUInt64::create(result.patch_versions_block.rows(), *min_version);
        }

        applyWindowPatches(result_header, result.columns, result, reader_index, min_version, max_version, changed_columns);

        /// A step's action may have projected a column out of the result into `additional_columns`, where it is kept for
        /// the `DEFAULT` expressions of later steps. The patches apply to it there as well.
        if (!result.derived_columns.empty() && !result.additional_columns.empty())
        {
            auto additional_header = result.additional_columns.cloneEmpty();
            auto additional_columns = result.additional_columns.getColumns();
            applyWindowPatches(additional_header, additional_columns, result, reader_index, min_version, max_version, changed_columns);
            result.additional_columns.setColumns(additional_columns);
        }
    }

    if (result.derived_columns.empty())
        return;

    if (reader_index < columns_changed_by_step.size())
        changed_columns.insert(columns_changed_by_step[reader_index].begin(), columns_changed_by_step[reader_index].end());

    /// A derived column built from a column changed here would hold a stale value: all the derived columns are built again,
    /// so that they still agree with each other.
    if (!changed_columns.empty() && current_reader.getReader()->defaultsReadAnyOf(result.derived_columns, changed_columns))
        rebuildDerivedColumns(result, reader_index, max_version);
}

void MergeTreeReadersChain::applyPatches(
    const Block & result_header,
    Columns & result_columns,
    Block & versions_block,
    std::optional<UInt64> min_version,
    std::optional<UInt64> max_version,
    const ColumnsForPatches & columns_for_patches,
    const SetWithMemoryTracking<ColumnForPatch::Stage> & suitable_stages,
    const Block & additional_columns) const
{
    if (patch_readers.empty() || result_columns.empty())
        return;

    auto result_block = result_header.cloneWithColumns(result_columns);
    addPatchVirtuals(result_block, additional_columns);

    /// Release the second references to columns so that updateInplaceFrom doesn't have to clone the updated columns.
    result_columns.clear();

    UInt64 source_data_version = patch_readers.front()->getPatchPart().source_data_version;
    std::vector<PatchReadResultToApply> patch_read_results;

    for (size_t i = 0; i < patch_readers.size(); ++i)
    {
        const auto & patch = patch_readers[i]->getPatchPart();
        const auto & patch_results = patches_results[i];

        if (static_cast<UInt64>(patch.source_data_version) != source_data_version)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Patches for one reader must have the same source data version. Got: {}, expected: {}",
                patch.source_data_version, source_data_version);
        }

        if (min_version.has_value() && !patchHasHigherDataVersion(*patch.part, *min_version))
            continue;

        if (max_version.has_value() && patchHasHigherDataVersion(*patch.part, *max_version))
            continue;

        Names updated_columns;
        for (const auto & column_for_patch : columns_for_patches[i])
        {
            if (suitable_stages.contains(column_for_patch.stage) && !column_for_patch.nulls_to_default)
            {
                /// The header tells the types the patched columns have: the patch is cast to that type.
                chassert(!result_block.getByName(column_for_patch.column_name).column || columnHasClassOfType(
                    *result_block.getByName(column_for_patch.column_name).column,
                    *result_block.getByName(column_for_patch.column_name).type));

                updated_columns.push_back(column_for_patch.column_name);
            }
        }

        if (!updated_columns.empty())
        {
            std::sort(updated_columns.begin(), updated_columns.end());

            for (const auto & patch_result : patch_results)
                patch_read_results.push_back(PatchReadResultToApply{patch, patch_result, updated_columns});
        }
    }

    /// Prevent patch rows with versions <= min_version from re-applying stale updates.
    if (min_version.has_value())
        source_data_version = std::max(source_data_version, *min_version);

    applyPatchesToBlock(result_block, versions_block, additional_columns, patch_read_results, source_data_version);

    result_columns = result_block.getColumns();
    result_columns.resize(result_header.columns());
}


void MergeTreeReadersChain::applyPatchesKeepingDefaults(
    const Block & header,
    Columns & columns,
    const Columns & defaults,
    Block & versions_block,
    std::optional<UInt64> max_version,
    const ColumnsForPatches & columns_for_patches,
    ColumnForPatch::Stage stage,
    const Block & additional_columns,
    MapWithMemoryTracking<String, IColumn::Filter> * rows_with_defaults) const
{
    UInt64 source_data_version = patch_readers.front()->getPatchPart().source_data_version;

    /// One patch reader at a time, because each one writes the column in its own type: the patch is applied to a scratch
    /// column of that type, which keeps its NULLs, and the rows it wrote are merged into the column.
    for (size_t i = 0; i < patch_readers.size(); ++i)
    {
        ColumnsForPatches selected(patch_readers.size());
        for (const auto & column_for_patch : columns_for_patches[i])
        {
            if (column_for_patch.stage == stage && column_for_patch.nulls_to_default)
            {
                auto & column = selected[i].emplace_back(column_for_patch);
                column.nulls_to_default = false;
                column.applied_type = column.type_in_patch;
            }
        }

        if (selected[i].empty())
            continue;

        Block scratch_header = header;
        Columns current(columns.size());
        VectorWithMemoryTracking<IColumn::Versions> versions_before;

        for (const auto & column_for_patch : selected[i])
        {
            size_t pos = header.getPositionByName(column_for_patch.column_name);
            size_t num_rows = columns[pos]->size();

            const auto & versions = addDataVersionForColumn(versions_block, column_for_patch.column_name, num_rows, source_data_version);
            versions_before.emplace_back(versions.begin(), versions.end());

            current[pos] = columns[pos];
            columns[pos] = column_for_patch.type_in_patch->createColumnConstWithDefaultValue(num_rows)->convertToFullColumnIfConst();
            scratch_header.getByPosition(pos).type = column_for_patch.type_in_patch;
        }

        applyPatches(scratch_header, columns, versions_block, /*min_version=*/ {}, max_version, selected, {stage}, additional_columns);

        /// A subcolumn takes the NULLs of its column in the patch, which is patched on a scratch column too.
        MapWithMemoryTracking<String, ColumnPtr> null_maps;
        std::optional<Block> virtuals_for_columns_of_subcolumns;

        for (const auto & column_for_patch : selected[i])
        {
            if (!column_for_patch.column_of_subcolumn_in_patch)
                continue;

            const auto & column_in_patch = *column_for_patch.column_of_subcolumn_in_patch;
            if (null_maps.contains(column_in_patch.name))
                continue;

            if (!virtuals_for_columns_of_subcolumns)
            {
                virtuals_for_columns_of_subcolumns = additional_columns;
                addPatchVirtuals(*virtuals_for_columns_of_subcolumns, scratch_header.cloneWithColumns(columns));
            }

            size_t num_rows = columns[header.getPositionByName(column_for_patch.column_name)]->size();
            Block header_of_column{ColumnWithTypeAndName{column_in_patch.type, column_in_patch.name}};
            Columns column_of_subcolumn{column_in_patch.type->createColumnConstWithDefaultValue(num_rows)->convertToFullColumnIfConst()};

            ColumnsForPatches selected_column(patch_readers.size());
            selected_column[i].push_back({column_in_patch.name, stage, column_in_patch.type, column_in_patch.type});

            Block versions_of_column;
            applyPatches(header_of_column, column_of_subcolumn, versions_of_column, /*min_version=*/ {}, max_version,
                selected_column, {stage}, *virtuals_for_columns_of_subcolumns);

            auto full_column = removeSpecialRepresentations(column_of_subcolumn.front()->convertToFullColumnIfConst());
            null_maps.emplace(column_in_patch.name, assert_cast<const ColumnNullable &>(*full_column).getNullMapColumnPtr());
        }

        for (size_t j = 0; j < selected[i].size(); ++j)
        {
            const auto & column_for_patch = selected[i][j];
            size_t pos = header.getPositionByName(column_for_patch.column_name);
            const auto & versions = addDataVersionForColumn(
                versions_block, column_for_patch.column_name, versions_before[j].size(), source_data_version);

            ColumnPtr null_map;
            if (column_for_patch.column_of_subcolumn_in_patch)
                null_map = null_maps.at(column_for_patch.column_of_subcolumn_in_patch->name);

            IColumn::Filter unused_rows_with_defaults;
            auto & rows_with_defaults_of_column = rows_with_defaults ? (*rows_with_defaults)[column_for_patch.column_name] : unused_rows_with_defaults;
            rows_with_defaults_of_column.resize_fill(versions.size(), 0);

            columns[pos] = mergePatchedRows(
                current[pos], columns[pos], column_for_patch.type_in_patch, null_map, defaults[pos],
                header.getByPosition(pos).type, versions_before[j], versions, rows_with_defaults_of_column);
        }
    }
}

}
