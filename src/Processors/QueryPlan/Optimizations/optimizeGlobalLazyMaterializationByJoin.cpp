#include <Processors/QueryPlan/Optimizations/GlobalLazyMaterializationByJoin.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <base/arithmeticOverflow.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <unordered_set>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

namespace DB::Setting
{
extern const SettingsBool force_index_by_date;
extern const SettingsBool force_primary_key;
extern const SettingsString force_data_skipping_indexes;
}

namespace DB::QueryPlanOptimizations
{

namespace
{

constexpr auto part_starting_offset_column = "_part_starting_offset";
constexpr auto part_offset_column = "_part_offset";
/// The global row index of a row the subquery selected, the build side key.
constexpr auto global_row_index_column = global_row_index_column_name;
/// The global row index of a row of the query, the probe side key.
constexpr auto probe_global_row_index_column = "__probe_global_row_index";

/// `LIMIT` over the full sorting of the expressions and filters of a read.
struct Chain
{
    QueryPlan::Node * limit = nullptr;
    QueryPlan::Node * sorting = nullptr;
    VectorWithMemoryTracking<QueryPlan::Node *> steps; /// From the top down.
    QueryPlan::Node * read = nullptr;
    /// The query evaluates the filters again, see `matchChain`.
    bool keep_filters = false;
};

LoggerPtr getLog()
{
    return getLogger("optimizeGlobalLazyMaterializationByJoin");
}

bool isDeterministic(const ActionsDAG & dag)
{
    return !dag.hasNonDeterministicOrStatefulFunctions();
}

std::optional<Chain> matchChain(QueryPlan::Node & limit_node, const QueryPlanOptimizationSettings & settings)
{
    const auto * limit_step = typeid_cast<const LimitStep *>(limit_node.step.get());
    if (!limit_step || limit_node.children.size() != 1)
        return std::nullopt;

    auto reject = [](std::string_view reason) -> std::optional<Chain>
    {
        LOG_TRACE(getLog(), "Not applied to a LIMIT: {}", reason);
        return std::nullopt;
    };

    const size_t max_limit = settings.max_limit_for_lazy_materialization;
    size_t limit_with_offset = 0;
    const bool overflows = common::addOverflow(limit_step->getLimit(), limit_step->getOffset(), limit_with_offset);
    if (limit_step->withTies() || limit_step->alwaysReadTillEnd() || limit_step->getLimit() == 0
        || overflows || (max_limit && limit_with_offset > max_limit))
        return reject("WITH TIES, a read till the end, or above the limit for lazy materialization");

    Chain chain;
    chain.limit = &limit_node;
    chain.sorting = limit_node.children.front();
    const auto * sorting_step = typeid_cast<const SortingStep *>(chain.sorting->step.get());
    if (!sorting_step || sorting_step->getType() != SortingStep::Type::Full || chain.sorting->children.size() != 1)
        return reject("no full sorting below");

    QueryPlan::Node * node = chain.sorting->children.front();
    while (true)
    {
        const ActionsDAG * dag = nullptr;
        if (const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get()))
            dag = &expression->getExpression();
        else if (const auto * filter = typeid_cast<const FilterStep *>(node->step.get()))
            dag = &filter->getExpression();
        else
            break;

        if (!isDeterministic(*dag))
            return reject("non-deterministic expression");
        /// The query runs the steps again on the selected rows: `arrayJoin` would produce rows the `OFFSET` skipped.
        if (!canRunExpressionAgainOnSelectedRows(*dag))
            return reject("arrayJoin, or a computed column that shadows an input");

        if (node->children.size() != 1)
            return reject("a step with several inputs");
        chain.steps.push_back(node);
        node = node->children.front();
    }

    auto * read = typeid_cast<ReadFromMergeTree *>(node->step.get());
    if (!read || !node->children.empty())
        return reject(fmt::format("{} below the sorting", node->step->getName()));

    /// `STREAM`, sampling, patch parts, columns that shadow the part offset virtual columns, `GraphiteMergeTree`, and a read
    /// that computes columns again with a non-deterministic expression, as a data mutation applied on the fly does.
    if (!canReadMergeTreeLazily(read))
        return reject("the read cannot be read lazily");

    /// A non-deterministic virtual column, such as `_disk_name`, can have another value for the same row on the node of the
    /// second read, which no longer evaluates the filters. `_part_starting_offset` is the same on every node, see below.
    {
        const auto & metadata = *read->getStorageMetadata();
        const NameSet read_columns(read->getAllColumnNames().begin(), read->getAllColumnNames().end());
        for (const auto & virtual_column : metadata.virtuals)
            if (!virtual_column.deterministic && virtual_column.name != part_starting_offset_column
                && read_columns.contains(virtual_column.name) && !metadata.getColumns().has(virtual_column.name))
                return reject(fmt::format("non-deterministic virtual column {}", virtual_column.name));
    }

    /// The bucket of a `FINAL` read is a primary key range, and the read is not pruned by the runtime filter.
    if (read->isQueryWithFinal())
        return reject("FINAL");

    if (const auto & prewhere = read->getPrewhereInfo(); prewhere && !isDeterministic(prewhere->prewhere_actions))
        return reject("non-deterministic PREWHERE");
    if (const auto & row_level = read->getRowLevelFilter(); row_level && !isDeterministic(row_level->actions))
        return reject("non-deterministic row policy");

    /// Every node numbers the rows of the read like the initiator (`ReadFromMergeTree::sendsPartStartingOffsets`), so the
    /// global row indexes the build side selects are those of the same rows on the probe side, wherever the two run.
    if (auto reason = getReasonReadCannotBeDistributed(read, settings))
        return reject(reason->text);

    /// The read of the second pass has no filters, so a task that analyzes it again finds no condition on the indexes and
    /// throws for these settings, although the read of the query passed their checks.
    /// TODO: keep the conditions of the filters on the read of the second pass for the index analysis only.
    if (const auto & query_settings = read->getContext()->getSettingsRef(); query_settings[Setting::force_primary_key]
        || query_settings[Setting::force_index_by_date] || !query_settings[Setting::force_data_skipping_indexes].value.empty())
        return reject("force_primary_key, force_index_by_date or force_data_skipping_indices");

    /// The names of the keys of the join.
    auto has_key_name = [](const Block & header)
    { return header.has(global_row_index_column) || header.has(probe_global_row_index_column); };
    if (has_key_name(*read->getOutputHeader()) || has_key_name(*chain.sorting->step->getOutputHeader())
        || std::ranges::any_of(chain.steps, [&](const auto * step_node) { return has_key_name(*step_node->step->getOutputHeader()); }))
        return reject("a column has the name of a key of the join");

    /// The two reads must give a row the same values: no column of the read may be filled from a non-deterministic default
    /// in some part.
    if (const auto non_deterministic = read->getColumnsFilledFromNonDeterministicDefaults(read->getAllColumnNames()); !non_deterministic.empty())
        return reject(fmt::format("column {} is filled from a non-deterministic default", *non_deterministic.begin()));

    /// Without the filters, the query would compute for the rows they drop what the read with them does not: the default of
    /// a column a part lacks, the conversion of one it has with another type, a mutation applied on the fly. Each can throw.
    /// A pending metadata mutation, such as `CLEAR COLUMN`, fills a column from its default even in a part that has it.
    const auto & columns = read->getStorageMetadata()->getColumns();
    if (const auto mutations = read->getMutationsSnapshot();
        mutations && (mutations->hasDataMutations() || mutations->hasAlterMutations() || mutations->hasMetadataMutations()))
        chain.keep_filters = true;
    for (const auto & name : read->getAllColumnNames())
    {
        if (chain.keep_filters)
            break;
        const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name);
        if (!column)
            continue;
        const auto column_in_table = columns.getPhysical(column->getNameInStorage());
        chain.keep_filters = std::ranges::any_of(read->getParts(), [&](const RangesInDataPart & part)
        {
            const auto column_in_part = part.data_part->tryGetColumn(column_in_table.name);
            return !column_in_part || !column_in_part->type->equals(*column_in_table.type);
        });
    }

    /// Analyzed here, before the copy for the subquery, which then has the same parts and ranges.
    const auto analysis = read->getOrCreateAnalyzedResult();
    if (!analysis || analysis->parts_with_ranges.empty())
        return reject("nothing to read");

    chain.read = node;
    return chain;
}

ActionsDAG & getExpression(QueryPlan::Node & node)
{
    if (auto * expression = typeid_cast<ExpressionStep *>(node.step.get()))
        return expression->getExpression();
    return typeid_cast<FilterStep *>(node.step.get())->getExpression();
}

/// Lets the steps of a chain pass the offset columns of the read through.
void passOffsetColumnsThrough(const Chain & chain)
{
    const auto uint64_type = make_intrusive<DataTypeUInt64>();
    for (auto it = chain.steps.rbegin(); it != chain.steps.rend(); ++it)
    {
        auto & node = **it;
        auto & dag = getExpression(node);
        for (const auto * name : {part_starting_offset_column, part_offset_column})
        {
            const ActionsDAG::Node * input = nullptr;
            for (const auto * dag_input : dag.getInputs())
                if (dag_input->result_name == name)
                    input = dag_input;
            if (!input)
                input = &dag.addInput(name, uint64_type);

            auto & outputs = dag.getOutputs();
            if (!std::ranges::any_of(outputs, [&](const auto * output) { return output->result_name == name; }))
                outputs.push_back(input);
        }
        node.step->updateInputHeader(node.children.front()->step->getOutputHeader());
    }
}

/// The steps and the read of a copy of the steps below a sorting.
Chain followCopy(QueryPlan::Node & root)
{
    Chain chain;
    QueryPlan::Node * node = &root;
    while (!node->children.empty())
    {
        chain.steps.push_back(node);
        node = node->children.front();
    }
    chain.read = node;
    return chain;
}

ReadFromMergeTree & getRead(const Chain & chain)
{
    return *typeid_cast<ReadFromMergeTree *>(chain.read->step.get());
}

/// The global row index of the offset columns of the read, which the DAG outputs.
const ActionsDAG::Node & addGlobalRowIndexOfRead(ActionsDAG & dag, const String & name)
{
    return addGlobalRowIndex(dag, dag.findInOutputs(part_starting_offset_column), dag.findInOutputs(part_offset_column), name);
}

/// The build side: a copy of the chain that sorts only the columns of the sorting key and outputs the global row indexes
/// of the selected rows. Null if it reads every column the chain reads: nothing would be read lazily.
std::unique_ptr<QueryPlan> makeSubquery(const Chain & chain)
{
    const auto * limit_step = typeid_cast<const LimitStep *>(chain.limit->step.get());
    const auto * sorting_step = typeid_cast<const SortingStep *>(chain.sorting->step.get());

    auto subquery = std::make_unique<QueryPlan>(QueryPlan::cloneSubtree(chain.sorting->children.front()));
    const auto copy = followCopy(*subquery->getRootNode());

    getRead(copy).addStartingPartOffsetAndPartOffset();
    passOffsetColumnsThrough(copy);

    /// Below the sorting, which keeps all the columns it gets.
    ActionsDAG projection(subquery->getCurrentHeader()->getColumnsWithTypeAndName());
    ActionsDAG::NodeRawConstPtrs outputs;
    for (const auto & column : sorting_step->getSortDescription())
        outputs.push_back(&projection.findInOutputs(column.column_name));
    outputs.push_back(&addGlobalRowIndexOfRead(projection, global_row_index_column));
    projection.getOutputs() = std::move(outputs);
    auto projection_step = std::make_unique<ExpressionStep>(subquery->getCurrentHeader(), std::move(projection));
    projection_step->setStepDescription("Sorting key and global row index");
    subquery->addStep(std::move(projection_step));

    auto sorting = sorting_step->clone();
    sorting->updateInputHeader(subquery->getCurrentHeader());
    subquery->addStep(std::move(sorting));

    subquery->addStep(std::make_unique<LimitStep>(subquery->getCurrentHeader(), limit_step->getLimit(), limit_step->getOffset()));

    ActionsDAG key(subquery->getCurrentHeader()->getColumnsWithTypeAndName());
    key.getOutputs() = {&key.findInOutputs(global_row_index_column)};
    auto key_step = std::make_unique<ExpressionStep>(subquery->getCurrentHeader(), std::move(key));
    key_step->setStepDescription("Global row indexes of the global lazy materialization");
    subquery->addStep(std::move(key_step));

    removeUnusedColumns(*subquery->getRootNode(), RemoveUnusedColumnsMode::Global);

    /// The columns only the query reads. Without them the query would read everything the subquery did.
    const auto & subquery_columns = getRead(copy).getAllColumnNames();
    const UnorderedSetWithMemoryTracking<String> subquery_column_set(subquery_columns.begin(), subquery_columns.end());
    const bool has_lazy_columns = std::ranges::any_of(
        getRead(chain).getAllColumnNames(), [&](const String & name) { return !subquery_column_set.contains(name); });
    if (!has_lazy_columns)
    {
        LOG_TRACE(getLog(), "Not applied to a LIMIT: no column to read lazily");
        return nullptr;
    }
    return subquery;
}

/// The steps of the query do not filter again: the rows of the subquery passed their filters.
void removeFilters(const Chain & chain)
{
    for (auto * node : chain.steps)
    {
        const auto * filter = typeid_cast<const FilterStep *>(node->step.get());
        /// A filter column the query outputs is still computed.
        if (!filter || !filter->removesFilterColumn())
            continue;

        auto dag = filter->getExpression().clone();
        auto & outputs = dag.getOutputs();
        const auto it = std::ranges::find_if(outputs, [&](const auto * output) { return output->result_name == filter->getFilterColumnName(); });
        chassert(it != outputs.end());
        outputs.erase(it);
        /// Inputs stay, so that the step consumes the same columns of its input header.
        dag.removeUnusedActions(/*allow_remove_inputs=*/false);

        auto expression = std::make_unique<ExpressionStep>(filter->getInputHeaders().front(), std::move(dag));
        expression->setStepDescription(*filter);
        node->step = std::move(expression);
    }
}

/// Takes `PREWHERE` off the read: the rows of the subquery passed it. Returns the computations of `PREWHERE` other than its
/// filter, to run above the read, or nothing if `PREWHERE` stays because the query outputs its filter column. The row
/// policy stays.
std::optional<ActionsDAG> removePrewhere(ReadFromMergeTree & read)
{
    const auto prewhere = read.getPrewhereInfo();
    if (!prewhere)
        return std::nullopt;
    if (!prewhere->remove_prewhere_column)
    {
        LOG_TRACE(getLog(), "PREWHERE stays: the query outputs its filter column");
        return std::nullopt;
    }

    auto dag = prewhere->prewhere_actions.clone();
    auto & outputs = dag.getOutputs();
    const auto it = std::ranges::find_if(outputs, [&](const auto * output) { return output->result_name == prewhere->prewhere_column_name; });
    chassert(it != outputs.end());
    outputs.erase(it);
    dag.removeUnusedActions(/*allow_remove_inputs=*/false);

    read.updatePrewhereInfo(nullptr);
    return dag;
}

/// Joins the read with the subquery on the global row index, below the steps of the chain, which then see the columns they
/// saw before.
void joinReadWithSubquery(const Chain & chain, std::unique_ptr<QueryPlan> subquery, QueryPlan::Nodes & nodes)
{
    auto & read = getRead(chain);
    std::optional<ActionsDAG> prewhere_computations;
    if (chain.keep_filters)
    {
        LOG_TRACE(getLog(), "The query evaluates its filters again: it reads a column with a default expression");
    }
    else
    {
        prewhere_computations = removePrewhere(read);
        removeFilters(chain);
    }
    const auto read_header = read.getOutputHeader();
    const auto offsets = read.addStartingPartOffsetAndPartOffset();

    /// The probe side: the columns of the read and its global row index.
    ActionsDAG probe_key(read.getOutputHeader()->getColumnsWithTypeAndName());
    const auto & probe_global_row_index = addGlobalRowIndexOfRead(probe_key, probe_global_row_index_column);
    ActionsDAG::NodeRawConstPtrs probe_outputs{&probe_global_row_index};
    for (const auto * output : probe_key.getOutputs())
    {
        if ((offsets.added_part_starting_offset && output->result_name == part_starting_offset_column)
            || (offsets.added_part_offset && output->result_name == part_offset_column))
            continue;
        probe_outputs.push_back(output);
    }
    probe_key.getOutputs() = std::move(probe_outputs);
    auto & probe = nodes.emplace_back(QueryPlan::Node{std::make_unique<ExpressionStep>(read.getOutputHeader(), std::move(probe_key)), {chain.read}});
    probe.step->setStepDescription("Global row index of the global lazy materialization");

    /// The build side.
    auto * build = subquery->getRootNode();
    auto [subquery_nodes, subquery_resources] = QueryPlan::detachNodesAndResources(std::move(*subquery));
    nodes.splice(nodes.end(), subquery_nodes);

    const auto & left_header = probe.step->getOutputHeader();
    const auto & right_header = build->step->getOutputHeader();
    JoinExpressionActions join_expression_actions(*left_header, *right_header);
    VectorWithMemoryTracking<JoinActionRef> predicates;
    predicates.push_back(JoinActionRef::transform(
        {join_expression_actions.findNode(probe_global_row_index.result_name, /*is_input=*/true),
         join_expression_actions.findNode(global_row_index_column, /*is_input=*/true)},
        JoinActionRef::AddFunction(JoinConditionOperator::Equals)));

    NameSet output_columns;
    for (const auto & column : *read_header)
        output_columns.insert(column.name);

    const auto & context_settings = read.getContext()->getSettingsRef();
    /// The build side has at most `limit + offset` rows. Not the algorithms of `join_algorithm`: some cannot execute a
    /// `LEFT SEMI JOIN`.
    JoinSettings join_settings(context_settings, read.getContext()->getJoinAnalyzeMode());
    join_settings.join_algorithms = {JoinAlgorithm::HASH};
    /// The limits of the user's joins: they would drop rows of the result (`break`) or fail a query without a join (`throw`).
    join_settings.max_rows_in_join = 0;
    join_settings.max_bytes_in_join = 0;
    join_settings.join_overflow_mode = OverflowMode::THROW;
    auto join = std::make_unique<JoinStepLogical>(
        left_header,
        right_header,
        JoinOperator(JoinKind::Left, JoinStrictness::Semi, JoinLocality::Unspecified, std::move(predicates)),
        std::move(join_expression_actions),
        output_columns,
        UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *>{},
        /*use_nulls_=*/false,
        std::move(join_settings),
        SortingStep::Settings(context_settings));
    join->setStepDescription("Rows of the global lazy materialization");
    /// The build side is the subquery of at most `limit + offset` rows: no reordering, and broadcast to the probe side.
    join->setOptimized();
    join->forceBroadcastOfRightSide();
    /// The left side is the read of the query, in the stage of the join: every task builds the filter it prunes the read with.
    join->buildRuntimeFiltersInEveryJoinTask();
    auto & join_node = nodes.emplace_back(QueryPlan::Node{std::move(join), {&probe, build}});

    /// The columns of the read in their order.
    ActionsDAG reorder(join_node.step->getOutputHeader()->getColumnsWithTypeAndName());
    ActionsDAG::NodeRawConstPtrs reordered;
    for (const auto & column : *read_header)
        reordered.push_back(&reorder.findInOutputs(column.name));
    reorder.getOutputs() = std::move(reordered);
    auto & reorder_node = nodes.emplace_back(
        QueryPlan::Node{std::make_unique<ExpressionStep>(join_node.step->getOutputHeader(), std::move(reorder)), {&join_node}});
    reorder_node.step->setStepDescription("Columns of the read");

    QueryPlan::Node * top = &reorder_node;
    if (prewhere_computations)
    {
        auto & expression_node = nodes.emplace_back(
            QueryPlan::Node{std::make_unique<ExpressionStep>(top->step->getOutputHeader(), std::move(*prewhere_computations)), {top}});
        expression_node.step->setStepDescription("PREWHERE without its filter");
        top = &expression_node;
    }

    QueryPlan::Node * parent = chain.steps.empty() ? chain.sorting : chain.steps.back();
    parent->children = {top};

    /// The columns only the filters needed are not read.
    removeUnusedColumns(*chain.sorting, RemoveUnusedColumnsMode::Global);
}

void tryApply(QueryPlan::Node & limit_node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    auto chain = matchChain(limit_node, settings);
    if (!chain)
        return;

    auto subquery = makeSubquery(*chain);
    if (!subquery)
        return;

    joinReadWithSubquery(*chain, std::move(subquery), nodes);

    /// The query reads only the rows the subquery selected, which already skipped the offset.
    const auto * limit_step = typeid_cast<const LimitStep *>(chain->limit->step.get());
    const size_t limit = limit_step->getLimit();
    if (limit_step->getOffset())
        chain->limit->step = std::make_unique<LimitStep>(limit_step->getInputHeaders().front(), limit, 0);

    LOG_DEBUG(getLog(), "Global lazy materialization of the first {} rows of {} by a JOIN",
        limit, getRead(*chain).getMergeTreeData().getStorageID().getNameForLogs());
}

}

void optimizeGlobalLazyMaterializationByJoin(QueryPlan::Node & root, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    /// Collected first: applying it adds nodes, among them the limit of the subquery.
    VectorWithMemoryTracking<QueryPlan::Node *> limits;
    VectorWithMemoryTracking<QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        if (typeid_cast<const LimitStep *>(node->step.get()))
            limits.push_back(node);
        stack.insert(stack.end(), node->children.begin(), node->children.end());
    }

    for (auto * limit : limits)
        tryApply(*limit, nodes, settings);
}

}
