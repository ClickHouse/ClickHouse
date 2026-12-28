#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MergeTreeReadersChain.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Storages/KeyDescription.h>
#include <Storages/StorageSnapshot.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/getColumnFromBlock.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Functions/IFunction.h>

#include <algorithm>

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

static VectorWithMemoryTracking<ColumnsUsage> collectColumnsUsage(const RangeReaders & range_readers, bool has_patches);
static NameSet collectColumnsComputedByMutationSteps(const RangeReaders & range_readers);

MergeTreeReadersChain::MergeTreeReadersChain(RangeReaders range_readers_, MergeTreePatchReaders patch_readers_)
    : range_readers(std::move(range_readers_))
    , patch_readers(std::move(patch_readers_))
    , patches_results(patch_readers.size())
    , columns_usage(collectColumnsUsage(range_readers, !patch_readers.empty()))
    , columns_computed_by_mutation_steps(collectColumnsComputedByMutationSteps(range_readers))
    , is_initialized(true)
{
    for (const auto & patch_reader : patch_readers)
    {
        const auto & patch = patch_reader->getPatchPart();
        const UInt64 version = patch.source_data_version;

        if (patch_reader == patch_readers.front())
            source_data_version = version;
        else if (version != source_data_version)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Patches for one reader must have the same source data version. Got: {}, expected: {}",
                version, source_data_version);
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

    /// Patch parts in Merge mode locate the rows they update by `_part_offset`.
    if (!range_readers.empty() && std::ranges::any_of(patch_readers, [](const auto & patch_reader) { return patch_reader->getPatchPart().mode == PatchMode::Merge; }))
        range_readers.front().setNeedPartOffsetsForPatches();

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

bool MergeTreeReadersChain::keepsProjectedColumns(size_t reader_index) const
{
    /// The columns that a mutation step does not return are read again when they are needed, see `getReadTaskColumns`.
    const auto * step = range_readers[reader_index].getPrewhereInfo();
    return reader_index < last_reader_evaluating_defaults && !(step && step->is_mutation_step);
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

/// The data version of the columns after the step is read and before its actions are executed: the version of this
/// or of the next on-fly mutation, because a step without a version may read columns for that mutation.
static std::optional<UInt64> getMaxPatchVersionForStep(const RangeReaders & range_readers, size_t reader_index)
{
    for (size_t i = reader_index; i < range_readers.size(); ++i)
        if (const auto * step = range_readers[i].getPrewhereInfo(); step && step->mutation_version)
            return step->mutation_version;
    return std::nullopt;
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

/// `MutationsInterpreter` lowers `UPDATE col = expr WHERE cond` to `_CAST(if(cond, _CAST(expr, type), col), type)`.
/// Returns the `if` whose last argument, the old value of `col`, is not read because `cond` is always true.
static const ActionsDAG::Node * tryGetUpdateOfAllRows(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS || (isCastFunctionNode(*node) && !node->children.empty()))
        node = node->children.front();

    const bool is_update_of_all_rows = node->type == ActionsDAG::ActionType::FUNCTION
        && node->function_base && node->function_base->getName() == "if"
        && node->children.size() == 3 && node->children[2]->type == ActionsDAG::ActionType::INPUT
        && ifConditionIsConstantTrue(node->children[0]);

    return is_update_of_all_rows ? node : nullptr;
}

/// Whether a mutation step returns the column as it was read, see `AlterConversions::getMutationSteps`.
static bool isPassedOn(const ActionsDAG::Node & node)
{
    return node.type == ActionsDAG::ActionType::INPUT
        || (node.type == ActionsDAG::ActionType::ALIAS && node.children[0]->type == ActionsDAG::ActionType::INPUT
            && node.children[0]->result_name == node.result_name);
}

void ColumnsUsage::addRead(const String & name, std::optional<UInt64> version)
{
    overwritten.erase(name);
    if (version)
        versions[name] = *version;
    else
        versions.erase(name);
}

void ColumnsUsage::addOverwrite(const String & name, std::optional<UInt64> version)
{
    addRead(name, version);
    overwritten.insert(name);
}

/// For every reader, the usage of the columns in this and in the later steps. The chain is walked backwards: a step
/// overwrites its outputs and reads its inputs, so a column that is both read and overwritten by one step
/// (`UPDATE col = f(col)`) is needed before that step. A column that a step only returns is not used by the step.
/// Nothing is used after the last reader, and all columns must have the latest values there.
static VectorWithMemoryTracking<ColumnsUsage> collectColumnsUsage(const RangeReaders & range_readers, bool has_patches)
{
    NameSet all_columns;
    UnorderedMapWithMemoryTracking<String, String> names_in_storage;
    for (const auto & reader : range_readers)
    {
        for (const auto & column : reader.getReader()->getColumnsOfTable())
        {
            names_in_storage.emplace(column.name, column.getNameInStorage());
            all_columns.insert(column.getNameInStorage());
        }
    }

    auto get_name_in_storage = [&](const String & name) -> const String &
    {
        auto it = names_in_storage.find(name);
        return it == names_in_storage.end() ? name : it->second;
    };

    auto process_step = [&](const PrewhereExprStep & step, std::optional<UInt64> version, ColumnsUsage & usage)
    {
        usage.addRead(get_name_in_storage(step.filter_column_name), version);
        if (!step.actions)
            return;

        const auto & dag = step.actions->getActionsDAG();
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> updates_of_all_rows;

        if (step.is_mutation_step)
        {
            for (const auto * output : dag.getOutputs())
            {
                if (isPassedOn(*output))
                    continue;

                const auto & name = get_name_in_storage(output->result_name);
                all_columns.insert(name);
                usage.addOverwrite(name, version);
                if (const auto * update = tryGetUpdateOfAllRows(output); update && update->children[2]->result_name == output->result_name)
                    updates_of_all_rows.insert(update);
            }
        }

        for (const auto & node : dag.getNodes())
        {
            if (isPassedOn(node))
                continue;

            const size_t num_read_arguments = updates_of_all_rows.contains(&node) ? 2 : node.children.size();
            for (size_t arg = 0; arg < num_read_arguments; ++arg)
                if (isPassedOn(*node.children[arg]))
                    usage.addRead(get_name_in_storage(node.children[arg]->result_name), version);
        }
    };

    VectorWithMemoryTracking<ColumnsUsage> columns_usage(range_readers.size() + 1);
    for (size_t i = range_readers.size(); i > 0; --i)
    {
        auto & usage = columns_usage[i - 1];
        usage = columns_usage[i];

        const auto version = has_patches ? getMaxPatchVersionForStep(range_readers, i - 1) : std::nullopt;
        if (const auto * step = range_readers[i - 1].getPrewhereInfo())
            process_step(*step, version, usage);

        /// Before the actions of the step, the `DEFAULT` expressions are evaluated for the columns of its reader, and for
        /// the NULLs that patches wrote to the columns of the previous readers.
        for (size_t j = 0; j < i && (version || !usage.overwritten.empty()); ++j)
        {
            const auto read_columns = range_readers[j].getReader()->getColumnsReadByDefaults(usage.overwritten, /*are_columns_read=*/ j + 1 < i);
            if (read_columns.empty())
                continue;

            /// The analyzer builds `n` from the members `n.*` of a flattened `Nested`.
            for (const auto & name : all_columns)
                if (read_columns.contains(name) || read_columns.contains(Nested::extractTableName(name)))
                    usage.addRead(name, version);
        }
    }

    return columns_usage;
}

static NameSet collectColumnsComputedByMutationSteps(const RangeReaders & range_readers)
{
    NameSet computed;
    for (const auto & reader : range_readers)
    {
        const auto * prewhere_info = reader.getPrewhereInfo();
        if (!prewhere_info || !prewhere_info->actions || !prewhere_info->is_mutation_step)
            continue;

        for (const auto * output : prewhere_info->actions->getActionsDAG().getOutputs())
        {
            if (output->type == ActionsDAG::ActionType::INPUT)
                continue;
            computed.insert(output->result_name);
        }
    }
    return computed;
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
        executeActionsBeforePrewhere(read_result, read_result.columns, 0, {}, read_result.num_rows);

        /// The actions of the first step may project out the columns that the patches are matched by.
        addPatchVirtuals(read_result, first_reader.getReadSampleBlock());
        executePrewhereActions(first_reader, read_result, {}, range_readers.size() == 1, keepsProjectedColumns(0));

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

            executeActionsBeforePrewhere(read_result, columns, i, previous_header, num_read_rows);
            read_result.columns.insert(read_result.columns.end(), columns.begin(), columns.end());
        }

        executePrewhereActions(range_readers[i], read_result, previous_header, i + 1 == range_readers.size(), keepsProjectedColumns(i));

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

void MergeTreeReadersChain::executeActionsBeforePrewhere(
    ReadResult & result,
    Columns & read_columns,
    size_t reader_index,
    const Block & previous_header,
    size_t num_read_rows) const
{
    const auto & range_reader = range_readers[reader_index];
    const auto & previous_step_columns = previous_steps_columns[reader_index];
    auto * merge_tree_reader = range_reader.getReader();

    merge_tree_reader->fillVirtualColumns(read_columns, num_read_rows);

    /// A subcolumn's own stream in the part is stale when an on-fly mutation step recomputed its parent.
    /// It is also taken from the parent if the rows of the parent are filled from its `DEFAULT`, see `isPatchedInAnotherType`.
    std::optional<NameSet> previous_step_columns_with_derived_parents;
    const bool may_have_computed_parents = !columns_computed_by_mutation_steps.empty() && !(previous_header.empty() && result.additional_columns.empty());
    if (may_have_computed_parents || !patch_readers.empty())
    {
        const auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();
        const auto & storage_snapshot = merge_tree_reader->getStorageSnapshot();
        size_t pos = 0;
        for (const auto & name_and_type : merge_tree_reader->getColumns())
        {
            auto column_in_storage = name_and_type.isSubcolumn() ? storage_snapshot->tryGetColumn(options, name_and_type.name) : std::nullopt;
            if (column_in_storage && column_in_storage->isSubcolumn())
            {
                const auto & name_in_storage = column_in_storage->getNameInStorage();
                const bool parent_available
                    = previous_header.has(name_in_storage) || result.additional_columns.has(name_in_storage);

                if (merge_tree_reader->isPatchedInAnotherType(name_in_storage))
                {
                    read_columns[pos] = nullptr;
                }
                else if (parent_available && columns_computed_by_mutation_steps.contains(name_in_storage))
                {
                    read_columns[pos] = nullptr;
                    /// A parent projected out by a PREWHERE step is only in `result.additional_columns`, not in `previous_step_columns`.
                    if (!previous_step_columns.contains(name_in_storage))
                    {
                        if (!previous_step_columns_with_derived_parents)
                            previous_step_columns_with_derived_parents.emplace(previous_step_columns);
                        previous_step_columns_with_derived_parents->insert(name_in_storage);
                    }
                }
            }
            ++pos;
        }
    }

    /// fillMissingColumns() must be called after reading but before any filterings because
    /// some columns (e.g. arrays) might be only partially filled and thus not be valid and
    /// fillMissingColumns() fixes this.
    /// Names of columns produced by earlier chain steps (advertised in `previous_header`), so a
    /// subcolumn whose parent is among them is deferred to evaluateMissingDefaults, not default-filled.
    bool should_evaluate_missing_defaults = false;
    merge_tree_reader->fillMissingColumns(
        read_columns,
        should_evaluate_missing_defaults,
        num_read_rows,
        previous_step_columns_with_derived_parents ? *previous_step_columns_with_derived_parents : previous_step_columns);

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

    if (result.part_offsets_for_patches)
    {
        Columns part_offsets{std::move(result.part_offsets_for_patches)};
        result.part_offsets_for_patches = nullptr;

        if (part_offsets.front()->size() != result.num_rows)
            MergeTreeRangeReader::filterColumns(part_offsets, result.final_filter);

        if (!result.columns_for_patches.has("_part_offset"))
            result.columns_for_patches.insert({part_offsets.front(), make_intrusive<DataTypeUInt64>(), "_part_offset"});
    }

    const auto & result_header = range_reader.getReadSampleBlock();
    PatchedColumns patched_columns;
    VectorWithMemoryTracking<size_t> missing_positions;
    Block rows_to_fill;

    DataTypes types_before_conversions;
    const auto & usage = columns_usage[reader_index];
    if (!patch_readers.empty() || !usage.overwritten.empty())
        types_before_conversions = merge_tree_reader->getTypesBeforeConversions();

    /// The values that an on-fly mutation is about to overwrite may be not convertible (e.g. `CAST('x' AS UInt64)` before
    /// `UPDATE v = '100'`), so they are replaced by any values of the new type, unless something reads them before that.
    /// They need neither patches nor defaults.
    VectorWithMemoryTracking<size_t> overwritten_positions;
    if (!usage.overwritten.empty())
    {
        size_t pos = 0;
        for (const auto & column : merge_tree_reader->getColumnsOfTable())
        {
            if (usage.overwritten.contains(column.getNameInStorage())
                && (!read_columns[pos] || !column.type->equals(*types_before_conversions[pos])))
            {
                read_columns[pos] = nullptr;
                overwritten_positions.push_back(pos);
            }
            ++pos;
        }
    }

    if (!patch_readers.empty())
    {
        /// The columns have the types of the part here. All patches are applied before the conversions, because
        /// an overwritten value may be not convertible.
        auto block = result_header.cloneWithColumns(std::exchange(read_columns, {}));
        for (size_t i = 0; i < types_before_conversions.size(); ++i)
            if (block.getByPosition(i).column)
                block.getByPosition(i).type = types_before_conversions[i];

        /// The columns are read on this step, so the versions of the same columns read by the previous steps are obsolete,
        /// and the patches are applied from the version of the part.
        for (const auto & column : result_header)
            if (auto name = getDataVersionColumnName(column.name); result.patch_versions_block.has(name))
                result.patch_versions_block.erase(name);

        /// A column that this step only returns gets later patches as well, because the values that they replace may be not convertible.
        auto pending_patches = getPendingPatches(block, /*previous_usage=*/ nullptr, usage);

        missing_positions = addMissingColumnsToPatch(block, pending_patches, result.num_rows, rows_to_fill);
        patched_columns = applyPatches(
            block, result.patch_versions_block, result.columns_for_patches, source_data_version,
            result.num_rows, pending_patches, rows_to_fill);
        read_columns = block.getColumns();
    }

    /// The columns missing in the part have only the values from patches, which are already in the types of the table.
    Columns missing_columns(read_columns.size());
    for (size_t pos : missing_positions)
        missing_columns[pos] = std::exchange(read_columns[pos], nullptr);

    merge_tree_reader->performRequiredConversions(read_columns, getOverwrittenRows(patched_columns), rows_to_fill);

    for (size_t pos : missing_positions)
        read_columns[pos] = std::move(missing_columns[pos]);

    for (size_t pos : overwritten_positions)
        read_columns[pos] = result_header.getByPosition(pos).type->createColumnConstWithDefaultValue(result.num_rows)->convertToFullColumnIfConst();

    if (!patched_columns.empty() || !missing_positions.empty())
    {
        auto block = result_header.cloneWithColumns(std::exchange(read_columns, {}));
        mergePatchedColumns(block, patched_columns, rows_to_fill);

        /// Do not mix the values with the defaults if there is nothing to mix.
        for (size_t pos : missing_positions)
        {
            auto & column = block.getByPosition(pos);
            const auto * rows = rows_to_fill.findByName(column.name);
            if (rows && countBytesInFilter(assert_cast<const ColumnUInt8 &>(*rows->column).getData()) == result.num_rows)
            {
                rows_to_fill.erase(column.name);
                column.column = nullptr;
            }
        }
        read_columns = block.getColumns();
    }

    if (!rows_to_fill.empty() || std::ranges::any_of(read_columns, [](const auto & column) { return !column; }))
        evaluateMissingDefaults(range_reader, result, previous_header, rows_to_fill, read_columns);

    /// Every column of the step is filled here: a null is a bug of a step above, not a missing column.
    size_t pos = 0;
    for (const auto & column : merge_tree_reader->getColumns())
    {
        if (pos < read_columns.size() && !read_columns[pos])
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column '{}' of part '{}' has no data after filling missing columns and evaluating defaults",
                column.name, merge_tree_reader->data_part_info_for_read->getPartName());
        ++pos;
    }
}

void MergeTreeReadersChain::evaluateMissingDefaults(
    const MergeTreeRangeReader & range_reader,
    const ReadResult & result,
    const Block & previous_header,
    const Block & rows_to_fill,
    Columns & columns) const
{
    chassert(range_reader.getReader()->mayEvaluateMissingDefaults() || !rows_to_fill.empty());

    Block additional_columns;
    if (!previous_header.empty())
        additional_columns = previous_header.cloneWithColumns(result.columns);

    for (const auto & col : result.additional_columns)
        additional_columns.insert(col);

    range_reader.getReader()->evaluateMissingDefaults(additional_columns, rows_to_fill, columns, result.num_rows);
}

void MergeTreeReadersChain::executePrewhereActions(
    MergeTreeRangeReader & reader, ReadResult & result, const Block & previous_header, bool is_last_reader, bool keep_additional_columns)
{
    reader.executePrewhereActionsAndFilterColumns(result, previous_header, keep_additional_columns, prewhere_evaluation_failed);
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
    bool should_evaluate_missing_defaults = false;
    auto * merge_tree_reader = range_readers.front().getReader();
    merge_tree_reader->fillMissingColumns(read_result.columns, should_evaluate_missing_defaults, read_result.num_rows);

    /// The conversions are not performed yet.
    auto header = result_header.cloneWithoutColumns();
    auto types_before_conversions = merge_tree_reader->getTypesBeforeConversions();
    for (size_t i = 0; i < types_before_conversions.size(); ++i)
        header.getByPosition(i).type = types_before_conversions[i];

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

        Block block;
        NamesAndTypesList missing_key_columns;
        for (size_t pos = 0; pos < header.columns(); ++pos)
        {
            const auto & column = header.getByPosition(pos);
            if (read_result.columns[pos])
                block.insert({read_result.columns[pos], column.type, column.name});
            else if (required_key_columns.contains(column.name))
                missing_key_columns.emplace_back(column.name, column.type);
        }

        /// The block keeps the keys that patches are matched by. Evaluated after patches are applied,
        /// they could get other values, and the rows would not be sorted by them.
        if (!missing_key_columns.empty())
        {
            merge_tree_reader->evaluateMissingDefaults(block, /*rows_to_fill=*/ {}, missing_key_columns, read_result.num_rows);
            for (const auto & column : missing_key_columns)
                read_result.columns[header.getPositionByName(column.name)] = block.getByName(column.name).column;
        }
    }

    auto main_block = header.cloneWithColumns(read_result.columns);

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
            auto block_for_key = header.cloneWithColumns(read_result.columns);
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

            if (!key_column.column)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Sorting key column '{}' of patch part '{}' has no data in part '{}'",
                    name, patch.part->getPartName(), merge_tree_reader->data_part_info_for_read->getPartName());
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

PendingPatches MergeTreeReadersChain::getPendingPatches(
    const Block & block, const ColumnsUsage * previous_usage, const ColumnsUsage & usage) const
{
    /// Whether the column in the block already has the patch or does not need it yet.
    auto is_out_of_range = [&](const IMergeTreeDataPartInfoForReader & patch_part, const String & name_in_storage)
    {
        if (previous_usage)
        {
            auto it = previous_usage->versions.find(name_in_storage);
            if (it == previous_usage->versions.end() || !patchHasHigherDataVersion(patch_part, it->second))
                return true;
        }

        /// A deleted row does not appear again, so it is not needed for the older versions as well.
        if (name_in_storage == RowExistsColumn::name)
            return false;

        auto it = usage.versions.find(name_in_storage);
        return it != usage.versions.end() && patchHasHigherDataVersion(patch_part, it->second);
    };

    PendingPatches pending_patches;

    for (const auto & patch_reader : patch_readers)
    {
        auto & columns_to_patch = pending_patches.emplace_back();
        const auto & patch = patch_reader->getPatchPart();

        const auto & patch_columns = patch.part->getColumnsDescription();
        const auto & alter_conversions = patch.part->getAlterConversions();
        const auto & sorting_key_columns = patch.stored_sorting_key_columns;

        for (const auto & column : block)
        {
            if (isPatchPartSystemColumn(column.name))
                continue;

            std::optional<NameAndTypePair> subcolumn;
            if (column.name.contains('.'))
            {
                auto options = GetColumnsOptions(GetColumnsOptions::All).withSubcolumns();
                subcolumn = patch_reader->getReader()->getStorageSnapshot()->tryGetColumn(options, column.name);
                if (subcolumn && !subcolumn->isSubcolumn())
                    subcolumn.reset();
            }

            /// A subcolumn without data is extracted later from its column, to which the patch is applied.
            if (subcolumn && !column.column)
                continue;

            /// A rename is recorded for the column, not for its subcolumns.
            const String & name_in_storage = subcolumn ? subcolumn->getNameInStorage() : column.name;
            if (usage.overwritten.contains(name_in_storage) || is_out_of_range(*patch.part, name_in_storage))
                continue;

            const bool is_renamed = alter_conversions && alter_conversions->isColumnRenamed(name_in_storage);
            const String storage_name_in_patch = is_renamed ? alter_conversions->getColumnOldName(name_in_storage) : name_in_storage;
            const String column_name_in_patch
                = subcolumn ? Nested::concatenateName(storage_name_in_patch, subcolumn->getSubcolumnName()) : storage_name_in_patch;

            /// Sorting key columns are never updated.
            if (sorting_key_columns.contains(column_name_in_patch))
                continue;

            /// Add requested column name, not the column name in patch, for correct applying patches.
            /// This column name is translated to the column name in patch in MergeTree reader.
            if (auto column_in_patch = patch_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, column_name_in_patch))
                columns_to_patch.emplace_back(column.name, column_in_patch->type, column.name);
            /// The type in the patch may lack the subcolumn (the codes of a `Quantized` codec).
            else if (auto source = subcolumn ? patch_columns.tryGetPhysical(storage_name_in_patch) : std::nullopt)
                columns_to_patch.emplace_back(column.name, source->type, name_in_storage);
        }
    }

    if (std::ranges::all_of(pending_patches, &ColumnsToPatch::empty))
        return {};
    return pending_patches;
}

void MergeTreeReadersChain::applyPatchesAfterReader(ReadResult & result, size_t reader_index)
{
    if (patch_readers.empty() || result.num_rows == 0 || result.columns.empty())
        return;

    auto & current_reader = range_readers.at(reader_index);

    /// The columns used by the previous step have the data version of the step. The others already have the patches that they need.
    const auto version = getMaxPatchVersionForStep(range_readers, reader_index);
    if (!version)
        return;

    auto block = current_reader.getSampleBlock().cloneWithColumns(std::exchange(result.columns, {}));
    auto pending_patches = getPendingPatches(block, &columns_usage[reader_index], columns_usage[reader_index + 1]);

    if (!pending_patches.empty())
    {
        for (auto & column : result.patch_versions_block)
            column.column = ColumnUInt64::create(result.patch_versions_block.rows(), *version);

        /// Prevent patch rows that are not newer than the step from re-applying stale updates.
        const UInt64 current_data_version = std::max(source_data_version, *version);
        Block rows_to_fill;
        auto patched_columns = applyPatches(
            block, result.patch_versions_block, result.columns_for_patches, current_data_version,
            result.num_rows, pending_patches, rows_to_fill);
        mergePatchedColumns(block, patched_columns, rows_to_fill);

        NamesAndTypesList columns_to_fill;
        for (const auto & column : block)
            if (rows_to_fill.has(column.name))
                columns_to_fill.emplace_back(column.name, column.type);

        if (!columns_to_fill.empty())
        {
            Block filled_block = block;
            current_reader.getReader()->evaluateMissingDefaults(filled_block, rows_to_fill, columns_to_fill, result.num_rows);
            for (const auto & column : columns_to_fill)
                block.getByName(column.name).column = filled_block.getByName(column.name).column;
        }
    }

    result.columns = block.getColumns();
}

void MergeTreeReadersChain::applyPatchesInPlace(
    Block & block, Block & versions_block, const Block & key_columns, UInt64 data_version, PendingPatches & pending_patches) const
{
    std::vector<PatchReadResultToApply> patches_to_apply;

    for (size_t i = 0; i < pending_patches.size(); ++i)
    {
        Names updated_columns;
        std::erase_if(pending_patches[i], [&](const ColumnToPatch & column)
        {
            const auto & current = block.getByName(column.name);
            if (!current.column || column.source_name != column.name || !current.type->equals(*column.type_in_patch))
                return false;

            updated_columns.push_back(column.name);
            return true;
        });

        if (!updated_columns.empty())
        {
            std::sort(updated_columns.begin(), updated_columns.end());

            for (const auto & patch_result : patches_results[i])
                patches_to_apply.push_back(PatchReadResultToApply{patch_readers[i]->getPatchPart(), patch_result, updated_columns});
        }
    }

    if (patches_to_apply.empty())
        return;

    const size_t num_columns = block.columns();
    addPatchVirtuals(block, key_columns);

    applyPatchesToBlock(
        block,
        versions_block,
        key_columns,
        patches_to_apply,
        data_version,
        range_readers.front().getReader()->data_part_info_for_read->getPartName());

    while (block.columns() > num_columns)
        block.erase(block.columns() - 1);
}

/// The values of `subcolumn` in `rows`, computed from its column. Returns null if that needs more than the column
/// (the codes of `product` need the codebook of the part): the subcolumn is not patched then.
static ColumnPtr tryGetSubcolumnInRows(ColumnWithTypeAndName column, const NameAndTypePair & subcolumn, const IColumn::Filter & rows)
{
    column.column = column.column->filter(rows, countBytesInFilter(rows));
    auto values = tryGetSubcolumnFromBlock(Block{column}, subcolumn.getTypeInStorage(), subcolumn);
    if (!values)
        return nullptr;

    auto result = IColumn::mutate(values->convertToFullColumnIfConst());
    result->expand(rows, /*inverted=*/ false);
    return result;
}

PatchedColumns MergeTreeReadersChain::applyPatches(
    Block & block, Block & versions_block, const Block & key_columns, UInt64 data_version,
    size_t num_rows, PendingPatches & pending_patches, Block & rows_to_fill) const
{
    if (pending_patches.empty())
        return {};

    for (const auto & rows : rows_to_fill)
        addDataVersionForColumn(versions_block, rows.name, num_rows, data_version);

    applyPatchesInPlace(block, versions_block, key_columns, data_version, pending_patches);

    /// A row that gets a value from a patch does not have to be filled any more.
    for (const auto & name : rows_to_fill.getNames())
    {
        const auto & versions = assert_cast<const ColumnUInt64 &>(*versions_block.getByName(getDataVersionColumnName(name)).column).getData();
        IColumn::Filter rows(num_rows);
        for (size_t row = 0; row < num_rows; ++row)
            rows[row] = versions[row] == data_version;
        setRowsOfColumn(rows_to_fill, name, std::move(rows));
    }

    /// The other patches are written in another type, or they lack a subcolumn. They are applied to separate columns.
    PatchedColumns patched_columns;
    Block key_columns_for_patches = key_columns;
    addPatchVirtuals(key_columns_for_patches, block);

    const auto & storage_snapshot = range_readers.front().getReader()->getStorageSnapshot();
    const auto options = GetColumnsOptions(GetColumnsOptions::All).withSubcolumns();

    while (std::ranges::any_of(pending_patches, [](const auto & columns_to_patch) { return !columns_to_patch.empty(); }))
    {
        Block patched_block;
        Block patched_versions;
        PendingPatches patches_of_block(pending_patches.size());
        UnorderedMapWithMemoryTracking<String, String> updated_names;

        for (size_t i = 0; i < pending_patches.size(); ++i)
        {
            std::erase_if(pending_patches[i], [&](const ColumnToPatch & column)
            {
                const auto & [name, type, source_name] = column;
                if (updated_names.emplace(source_name, name).second)
                {
                    patched_block.insert({type->createColumnConstWithDefaultValue(num_rows)->convertToFullColumnIfConst(), type, source_name});
                    addDataVersionForColumn(versions_block, name, num_rows, data_version);
                    auto versions = versions_block.getByName(getDataVersionColumnName(name));
                    versions.name = getDataVersionColumnName(source_name);
                    patched_versions.insert(std::move(versions));
                }

                if (updated_names.at(source_name) != name || !patched_block.getByName(source_name).type->equals(*type))
                    return false;

                patches_of_block[i].emplace_back(source_name, type, source_name);
                return true;
            });
        }

        applyPatchesInPlace(patched_block, patched_versions, key_columns_for_patches, data_version, patches_of_block);

        for (const auto & source : patched_block)
        {
            auto patched = source;
            const auto & name = updated_names.at(source.name);
            auto & versions = versions_block.getByName(getDataVersionColumnName(name));
            const auto & new_versions = patched_versions.getByName(getDataVersionColumnName(source.name));

            const auto & versions_data = assert_cast<const ColumnUInt64 &>(*versions.column).getData();
            const auto & new_versions_data = assert_cast<const ColumnUInt64 &>(*new_versions.column).getData();

            IColumn::Filter updated_rows(num_rows);
            for (size_t row = 0; row < num_rows; ++row)
                updated_rows[row] = versions_data[row] != new_versions_data[row];

            if (memoryIsZero(updated_rows.data(), 0, num_rows))
                continue;

            if (name != source.name)
            {
                auto subcolumn = storage_snapshot->getColumn(options, name);
                patched = {tryGetSubcolumnInRows(source, subcolumn, updated_rows), subcolumn.type, name};

                if (!patched.column)
                    continue;
            }

            for (auto & previous : patched_columns)
                if (previous.column.name == name)
                    for (size_t row = 0; row < num_rows; ++row)
                        previous.rows[row] = previous.rows[row] && !updated_rows[row];

            versions.column = new_versions.column;
            patched_columns.emplace_back(std::move(patched), std::move(updated_rows));
        }
    }

    return patched_columns;
}

VectorWithMemoryTracking<size_t> MergeTreeReadersChain::addMissingColumnsToPatch(
    Block & block, const PendingPatches & pending_patches, size_t num_rows, Block & rows_to_fill)
{
    VectorWithMemoryTracking<size_t> missing_positions;
    for (const auto & columns_to_patch : pending_patches)
    {
        for (const auto & column : columns_to_patch)
        {
            const size_t pos = block.getPositionByName(column.name);
            auto & current = block.getByPosition(pos);
            if (!current.column)
            {
                current.column = current.type->createColumnConstWithDefaultValue(num_rows)->convertToFullColumnIfConst();
                missing_positions.push_back(pos);
                setRowsOfColumn(rows_to_fill, column.name, IColumn::Filter(num_rows, 1));
            }
        }
    }
    return missing_positions;
}

Block MergeTreeReadersChain::getOverwrittenRows(const PatchedColumns & patched_columns)
{
    Block overwritten_rows;
    for (const auto & [column, rows] : patched_columns)
    {
        IColumn::Filter overwritten(rows.begin(), rows.end());
        if (const auto * previous = overwritten_rows.findByName(column.name))
        {
            const auto & previous_rows = assert_cast<const ColumnUInt8 &>(*previous->column).getData();
            for (size_t row = 0; row < overwritten.size(); ++row)
                overwritten[row] = overwritten[row] || previous_rows[row];
        }
        setRowsOfColumn(overwritten_rows, column.name, std::move(overwritten));
    }
    return overwritten_rows;
}

void MergeTreeReadersChain::mergePatchedColumns(Block & block, const PatchedColumns & patched_columns, Block & rows_to_fill)
{
    for (const auto & [patched, rows] : patched_columns)
    {
        if (memoryIsZero(rows.data(), 0, rows.size()))
            continue;

        auto & current = block.getByName(patched.name);
        IColumn::Filter rows_with_values(rows.begin(), rows.end());
        auto values = convertColumnInRows(patched, current.type, rows_with_values);

        auto result_column = current.type->createColumn();
        result_column->insertFromEither(
            *removeSpecialRepresentations(values->convertToFullColumnIfConst()), /*src_true_is_const=*/ false,
            *removeSpecialRepresentations(current.column->convertToFullColumnIfConst()), /*src_false_is_const=*/ false,
            rows_with_values);
        current.column = std::move(result_column);

        const auto * previous = rows_to_fill.findByName(patched.name);
        IColumn::Filter new_rows_to_fill(rows.size());
        for (size_t row = 0; row < rows.size(); ++row)
            new_rows_to_fill[row] = rows[row] ? !rows_with_values[row] : (previous && previous->column->getBool(row));
        setRowsOfColumn(rows_to_fill, patched.name, std::move(new_rows_to_fill));
    }
}

}
