#include <Interpreters/PlanDocumentImporter.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Joins.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/PlanDocument.h>
#include <Interpreters/PlanDocumentRuntimeFilters.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/parseQuery.h>
#include <Planner/Planner.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/StorageDummy.h>

#include <Poco/String.h>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace Setting
{
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace
{

/// The analyzer needs a database name for every table. No database with this name exists.
constexpr auto INPUT_TABLES_DATABASE = "__plan_document";

/// The name that the `SELECT` of a node gives to its input at this position.
String inputTableName(size_t position)
{
    return "__plan_input_" + std::to_string(position);
}

/// The name of the table that stands for the plan of the set of a node at this position.
String setTableName(size_t position)
{
    return "__plan_set_" + std::to_string(position);
}

/// The name of the function that applies a runtime filter to a column.
constexpr auto APPLY_RUNTIME_FILTER_FUNCTION = "__applyFilter";

/// The key by which the two ends of a runtime filter of a document find the filter while the plan runs. A query builds
/// the plan of its document one time, so the id that the document gives to the filter is enough to tell it apart.
String runtimeFilterLookupKey(const String & filter_id)
{
    return "_plan_document_rf_" + filter_id;
}

PlanShape::ReadMode toShapeReadMode(PlanDocument::ReadMode mode)
{
    switch (mode)
    {
        case PlanDocument::ReadMode::Single: return PlanShape::ReadMode::Single;
        case PlanDocument::ReadMode::Parallel: return PlanShape::ReadMode::Parallel;
        case PlanDocument::ReadMode::Replicated: return PlanShape::ReadMode::Replicated;
    }
    UNREACHABLE();
}

PlanShape::ExchangeKind toShapeExchangeKind(PlanDocument::ExchangeKind kind)
{
    switch (kind)
    {
        case PlanDocument::ExchangeKind::Gather: return PlanShape::ExchangeKind::Gather;
        case PlanDocument::ExchangeKind::Shuffle: return PlanShape::ExchangeKind::Shuffle;
        case PlanDocument::ExchangeKind::Broadcast: return PlanShape::ExchangeKind::Broadcast;
        case PlanDocument::ExchangeKind::Scatter: return PlanShape::ExchangeKind::Scatter;
    }
    UNREACHABLE();
}

bool hasSubquery(const ASTPtr & ast)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>())
        return true;
    for (const auto & child : ast->children)
        if (hasSubquery(child))
            return true;
    return false;
}

String commaSeparated(const Names & texts)
{
    String result;
    for (const auto & text : texts)
        result += (result.empty() ? "" : ", ") + text;
    return result;
}

String backQuotedColumns(const Names & names)
{
    Names quoted;
    for (const auto & name : names)
        quoted.push_back(backQuote(name));
    return commaSeparated(quoted);
}

void replaceInputTables(
    QueryTreeNodePtr & node, const VectorWithMemoryTracking<StoragePtr> & input_storages, const ContextPtr & context, size_t & replaced)
{
    if (const auto * identifier = node->as<IdentifierNode>())
    {
        for (size_t position = 0; position < input_storages.size(); ++position)
        {
            if (identifier->getIdentifier().getFullName() == inputTableName(position))
            {
                node = std::make_shared<TableNode>(input_storages[position], context);
                ++replaced;
                return;
            }
        }
        return;
    }

    for (auto & child : node->getChildren())
        if (child)
            replaceInputTables(child, input_storages, context, replaced);
}

/// Puts the table of a set in each place where the id of the root node of the set's plan is the right side of an `IN`.
void replaceSetNames(
    QueryTreeNodePtr & node,
    const Names & set_ids,
    const VectorWithMemoryTracking<StoragePtr> & set_storages,
    const ContextPtr & context,
    VectorWithMemoryTracking<size_t> & uses_of_set)
{
    auto * function = node->as<FunctionNode>();
    if (function && isNameOfInFunction(function->getFunctionName()) && function->getArguments().getNodes().size() == 2)
    {
        auto & right_side = function->getArguments().getNodes()[1];
        if (const auto * identifier = right_side->as<IdentifierNode>())
        {
            const auto position = std::ranges::find(set_ids, identifier->getIdentifier().getFullName()) - set_ids.begin();
            if (static_cast<size_t>(position) < set_ids.size())
            {
                right_side = std::make_shared<TableNode>(set_storages[position], context);
                ++uses_of_set[position];
            }
        }
    }

    for (auto & child : node->getChildren())
        if (child)
            replaceSetNames(child, set_ids, set_storages, context, uses_of_set);
}

/// A document reads tables only in its `read` nodes. A table, a table function or a subquery as the right side
/// of an `IN` would read rows in the middle of an expression, so the only table that can be there is a set of the node.
void checkRightSidesOfIn(
    const QueryTreeNodePtr & tree_node, const VectorWithMemoryTracking<StoragePtr> & set_storages, const PlanDocument::Node & node)
{
    const auto * function = tree_node->as<FunctionNode>();
    if (function && isNameOfInFunction(function->getFunctionName()) && function->getArguments().getNodes().size() == 2)
    {
        const auto & right_side = function->getArguments().getNodes()[1];
        const auto * table = right_side->as<TableNode>();
        const bool is_set_of_node = table && std::ranges::find(set_storages, table->getStorage()) != set_storages.end();

        const auto type = right_side->getNodeType();
        const bool reads_rows = type == QueryTreeNodeType::TABLE || type == QueryTreeNodeType::TABLE_FUNCTION
            || type == QueryTreeNodeType::QUERY || type == QueryTreeNodeType::UNION;
        if (reads_rows && !is_set_of_node)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the right side of an `IN` in the node '{}' reads a table. A plan document reads tables only in "
                "`read` nodes: make the rows with other nodes and name the last of them in the field `sets` of this node",
                node.id);
    }

    for (const auto & child : tree_node->getChildren())
        if (child)
            checkRightSidesOfIn(child, set_storages, node);
}

/// The keys of the runtime filters that the calls of `__applyFilter` in the query of a node name.
void collectAppliedRuntimeFilterKeys(const QueryTreeNodePtr & tree_node, const PlanDocument::Node & node, Names & keys)
{
    const auto * function = tree_node->as<FunctionNode>();
    if (function && function->getFunctionName() == APPLY_RUNTIME_FILTER_FUNCTION)
    {
        const auto & arguments = function->getArguments().getNodes();
        const auto * key = arguments.empty() ? nullptr : arguments.front()->as<ConstantNode>();
        if (!key || key->getValue().getType() != Field::Types::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: a text of the node '{}' calls the function `{}`. A plan document applies a runtime filter "
                "only with the field `apply_runtime_filters`", node.id, APPLY_RUNTIME_FILTER_FUNCTION);
        keys.push_back(key->getValue().safeGet<String>());
    }

    for (const auto & child : tree_node->getChildren())
        if (child)
            collectAppliedRuntimeFilterKeys(child, node, keys);
}

/// The importer writes one call of `__applyFilter` for each runtime filter that the node applies. A text of the
/// document cannot have such a call, also not through a user-defined function: it would apply a filter in a place
/// that `checkPlanDocumentRuntimeFilters` did not see. The query is checked after the analysis, which puts the body
/// of a user-defined function in the place of its call.
void checkAppliedRuntimeFilters(const QueryTreeNodePtr & query_tree, const PlanDocument::Node & node)
{
    Names found_keys;
    collectAppliedRuntimeFilterKeys(query_tree, node, found_keys);

    for (const auto & filter : node.apply_runtime_filters)
    {
        const auto found = std::ranges::find(found_keys, runtimeFilterLookupKey(filter.id));
        /// The analyzer can leave a condition out, for example when another condition is always false.
        if (found == found_keys.end())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the planner made a query for the node '{}' that does not apply its runtime filter '{}'",
                node.id, filter.id);
        found_keys.erase(found);
    }

    if (!found_keys.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: a text of the node '{}' calls the function `{}`. A plan document applies a runtime filter "
            "only with the field `apply_runtime_filters`", node.id, APPLY_RUNTIME_FILTER_FUNCTION);
}

/// What the step computes from more than one row, in a way that a node above a runtime filter cannot have: with rows
/// dropped below it, the step would return other values or other rows. Nothing for a step that has no such thing.
const char * findUseOfOtherRows(const IQueryPlanStep & step)
{
    if (typeid_cast<const WindowStep *>(&step))
        return "has a window function, whose result depends on the other rows of the window";
    if (typeid_cast<const FillingStep *>(&step))
        return "has `WITH FILL`, which adds rows between the rows that it gets";

    const ActionsDAG * dag = nullptr;
    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        dag = &expression->getExpression();
    else if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        dag = &filter->getExpression();
    else if (const auto * join = typeid_cast<const JoinStepLogical *>(&step))
        dag = &join->getActionsDAG();

    if (dag && QueryPlanOptimizations::hasRowDependentFunctions(*dag))
        return "calls a function whose result depends on the other rows that the function gets";
    return nullptr;
}

/// `plan_node` is in the plan of `node`, which gets rows from a node that applies a runtime filter. The result of the
/// query must not depend on the time when the filter is ready.
void checkStepsAboveAppliedRuntimeFilter(const QueryPlan::Node & plan_node, const PlanDocument::Node & node)
{
    if (const char * use_of_other_rows = findUseOfOtherRows(*plan_node.step))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the node '{}' gets rows from a node that applies a runtime filter, and it {}. With rows dropped "
            "below it, the node returns another result", node.id, use_of_other_rows);

    for (const auto * child : plan_node.children)
        checkStepsAboveAppliedRuntimeFilter(*child, node);
}

class PlanDocumentImporter
{
public:
    PlanDocumentImporter(const PlanDocument & document_, const ContextPtr & context_)
        : document(document_)
        , context(context_)
        , is_distributed(document_.hasExchange())
        , shape(std::make_shared<PlanShape>())
        , uses_as_input(document_.nodes.size(), 0)
    {
        for (const auto & node : document.nodes)
            for (const size_t input : node.inputs)
                ++uses_as_input[input];
    }

    ImportedPlanDocument import()
    {
        if (document.hasRuntimeFilters())
            runtime_filter_places = checkPlanDocumentRuntimeFilters(document, context);
        fillShapeNodes();

        ImportedPlanDocument result;
        result.plan = importNode(document.result);
        if (!sets_of_current_plan.empty())
        {
            const size_t owner_of_sets_step = addShapeNode(
                fmt::format("{} (with the sets of the plan)", document.nodes[document.result].id), document.result);
            addSetsStep(result.plan, std::move(sets_of_current_plan), owner_of_sets_step);
        }
        if (is_distributed)
            result.shape = shape;
        return result;
    }

private:
    using Node = PlanDocument::Node;
    using NodeKind = PlanDocument::NodeKind;

    /// The plan of a set that a node uses as the right side of an `IN`.
    struct SetOfNode
    {
        /// Position of the root node of the plan in the document.
        size_t root = 0;
        QueryPlan plan;
        /// The sets that the nodes of `plan` use.
        PreparedSets::Subqueries sets_of_plan;
        /// The table that stands for the plan while the node with the `IN` is planned.
        StoragePtr storage;
    };

    /// One step of the walk of the document: from a join into one of its inputs.
    struct JoinInput
    {
        size_t join = 0;
        size_t input = 0;

        bool operator==(const JoinInput & other) const = default;
    };
    using JoinPath = VectorWithMemoryTracking<JoinInput>;

    /// A node that is an input of more than one node.
    struct SharedNode
    {
        QueryPlan plan;
        size_t uses_left = 0;
        /// The plan that all uses of the node are in, see `plan_of_walk`.
        std::optional<size_t> plan_of_uses;
        /// For each use that reads the saved rows of the node: the joins from the root of that plan down to the use.
        VectorWithMemoryTracking<JoinPath> paths_of_readers;
    };

    void fillShapeNodes()
    {
        for (const auto & node : document.nodes)
        {
            auto & shape_node = shape->nodes.emplace_back();
            shape_node.id = node.id;
            shape_node.inputs = node.inputs;

            switch (node.kind)
            {
                case NodeKind::Read:
                    shape_node.kind = PlanShape::NodeKind::Read;
                    shape_node.read_mode = toShapeReadMode(node.read_mode);
                    break;
                case NodeKind::Project:
                    shape_node.kind = PlanShape::NodeKind::Project;
                    break;
                case NodeKind::Aggregate:
                    if (node.phase == PlanDocument::Phase::Partial)
                        shape_node.kind = PlanShape::NodeKind::PartialAggregate;
                    else if (node.phase == PlanDocument::Phase::Final)
                        shape_node.kind = PlanShape::NodeKind::FinalAggregate;
                    break;
                case NodeKind::Sort:
                    if (node.phase == PlanDocument::Phase::Partial)
                        shape_node.kind = PlanShape::NodeKind::PartialSort;
                    else if (node.phase == PlanDocument::Phase::Final)
                        shape_node.kind = PlanShape::NodeKind::FinalSort;
                    break;
                case NodeKind::Exchange:
                    shape_node.kind = PlanShape::NodeKind::Exchange;
                    shape_node.exchange_kind = toShapeExchangeKind(node.exchange_kind);
                    shape_node.exchange_keys = node.keys;
                    break;
                default:
                    break;
            }
        }
    }

    /// Parses a text of the document with `parser`, which must take the whole text, and returns it formatted
    /// again. The `SELECT` of a node is made of such texts, so a text cannot continue into the rest of the `SELECT`.
    String checkedText(IParser & parser, const String & text, const Node & node, const char * what) const
    {
        const auto & settings = context->getSettingsRef();
        const ASTPtr ast = parseQuery(
            parser, text, fmt::format("{} of the plan node '{}'", what, node.id),
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

        if (hasSubquery(ast))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: {} of the node '{}' has a subquery. A plan document reads tables only in `read` nodes", what, node.id);

        return ast->formatWithSecretsOneLine();
    }

    String checkedExpression(const String & text, const Node & node, const char * what) const
    {
        ParserExpression parser;
        return checkedText(parser, text, node, what);
    }

    Names checkedExpressionsWithAliases(const Names & texts, const Node & node, const char * what) const
    {
        Names result;
        for (const auto & text : texts)
        {
            ParserExpressionWithOptionalAlias parser(/*allow_alias_without_as_keyword=*/ false);
            result.push_back(checkedText(parser, text, node, what));
        }
        return result;
    }

    Names checkedExpressions(const Names & texts, const Node & node, const char * what) const
    {
        Names result;
        for (const auto & text : texts)
            result.push_back(checkedExpression(text, node, what));
        return result;
    }

    QueryPlan importNode(size_t index)
    {
        return uses_as_input[index] > 1 ? importSharedNode(index) : importNodeOnce(index);
    }

    /// Imports a plan whose joins are not on the join path of the walk: the plan of a set, or the plan of a node
    /// that is an input of more than one node. `root` is the position of the root node of that plan.
    template <typename Import>
    QueryPlan importSeparatePlan(size_t root, Import import)
    {
        const auto plan_of_consumer = std::exchange(plan_of_walk, root);
        auto path_of_consumer = std::exchange(join_path, {});
        auto plan = import();
        join_path = std::move(path_of_consumer);
        plan_of_walk = plan_of_consumer;
        return plan;
    }

    /// The rows of a node that is an input of more than one node are made one time. The last of the nodes that use
    /// it, in the order of the walk, gets the plan of the node, and that plan saves its rows on the way. Each other
    /// use reads the saved rows, so it must start after all rows are saved. Only a hash join gives this order: it
    /// reads its right input to the end before it starts its left input. The walk takes the left input of a join
    /// first, so the document always has such a join: the first join above both uses has the plan of the node below
    /// its right input.
    QueryPlan importSharedNode(size_t index)
    {
        const auto & node = document.nodes[index];
        if (is_distributed)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the node '{}' is an input of more than one node. A plan for a cluster has no form for "
                "such a node", node.id);

        auto [position, is_first_use] = shared_nodes.try_emplace(index);
        auto & shared = position->second;
        if (is_first_use)
        {
            shared.uses_left = uses_as_input[index];
            shared.plan_of_uses = plan_of_walk;
            shared.plan = importSeparatePlan(index, [&] { return importNodeOnce(index); });
        }

        /// The join paths of two uses are compared from the root of one plan.
        if (shared.plan_of_uses != plan_of_walk)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the node '{}' is an input of more than one node, and these nodes are not in one plan: "
                "one of them is in the plan of a set or of another such node, and one is not", node.id);

        --shared.uses_left;
        if (shared.uses_left == 0)
        {
            for (const auto & path_of_reader : shared.paths_of_readers)
                joins_that_wait_for_saved_rows.insert(firstJoinAboveBoth(path_of_reader, join_path, node));
            return std::move(shared.plan);
        }

        shared.paths_of_readers.push_back(join_path);

        const auto header = shared.plan.getCurrentHeader();
        shared.plan.addStep(std::make_unique<CommonSubplanStep>(header));

        auto reference = std::make_unique<CommonSubplanReferenceStep>(header, shared.plan.getRootNode(), header->getNames());
        reference_of_shared_root.emplace(shared.plan.getRootNode(), reference.get());

        QueryPlan reader;
        reader.addStep(std::move(reference));
        return reader;
    }

    /// The first join, from two uses of a shared node up, that has both of them below it.
    static size_t firstJoinAboveBoth(const JoinPath & path_of_reader, const JoinPath & path_of_writer, const Node & shared_node)
    {
        size_t depth = 0;
        while (depth < path_of_reader.size() && depth < path_of_writer.size() && path_of_reader[depth] == path_of_writer[depth])
            ++depth;

        /// The two uses are in one plan, and only a join has two inputs.
        const bool is_one_join = depth < path_of_reader.size() && depth < path_of_writer.size()
            && path_of_reader[depth].join == path_of_writer[depth].join;
        if (!is_one_join)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Two uses of the node '{}' of a plan document are not below one join", shared_node.id);
        return path_of_writer[depth].join;
    }

    /// The left input of the join reads rows that the plan of its right input saves, see `importSharedNode`. If the
    /// right input stopped at a size limit of the join, the left input would start before all rows are saved, so the
    /// limit throws.
    static void readRightInputToTheEndFirst(QueryPlan & plan, const Node & node)
    {
        if (!node.join_algorithm.empty() && node.join_algorithm != "hash")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' has the algorithm '{}'. A node below its left input reads the rows that "
                "the plan of its right input saves, and only the algorithm `hash` reads the right input to the end first",
                node.id, node.join_algorithm);

        auto & join = findJoinStep(plan, node);
        auto & join_settings = join.getJoinSettings();
        join_settings.join_algorithms = {JoinAlgorithm::HASH};
        join_settings.join_overflow_mode = OverflowMode::THROW;
        /// No pass exchanges the inputs of a join with this mark.
        join.setOptimized();
    }

    /// The join step that the planner made for a join node, from the root of the node's plan down the first inputs.
    static JoinStepLogical * tryFindJoinStep(QueryPlan & plan)
    {
        for (auto * plan_node = plan.getRootNode(); plan_node;
             plan_node = plan_node->children.empty() ? nullptr : plan_node->children.front())
            if (auto * join = typeid_cast<JoinStepLogical *>(plan_node->step.get()))
                return join;
        return nullptr;
    }

    static JoinStepLogical & findJoinStep(QueryPlan & plan, const Node & node)
    {
        if (auto * join = tryFindJoinStep(plan))
            return *join;

        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Plan document: the planner made a plan for the join node '{}' with a join step that cannot make a runtime "
            "filter and cannot be set to read its right input to the end first", node.id);
    }

    QueryPlan importNodeOnce(size_t index)
    {
        const auto & node = document.nodes[index];
        switch (node.kind)
        {
            case NodeKind::Exchange:
            {
                /// The plan has no step for an exchange: `shape` keeps its place.
                auto input = importNode(node.inputs.front());
                for (const auto & key : node.keys)
                    if (!input.getCurrentHeader()->has(key))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Plan document: the key '{}' of the exchange node '{}' is not a column of its input. The input has: {}",
                            key, node.id, fmt::join(input.getCurrentHeader()->getNames(), ", "));
                return input;
            }
            case NodeKind::Read:
                return importRead(index);
            case NodeKind::Filter:
                return importFilter(index);
            case NodeKind::Project:
                return importProject(index);
            case NodeKind::Join:
                return importJoin(index);
            case NodeKind::Aggregate:
                return importAggregate(index);
            case NodeKind::Sort:
                return importSort(index);
            case NodeKind::Limit:
                return importLimit(index);
            case NodeKind::Distinct:
                return importDistinct(index);
        }
        UNREACHABLE();
    }

    QueryPlan importRead(size_t index)
    {
        const auto & node = document.nodes[index];
        if (!is_distributed && node.read_mode != PlanDocument::ReadMode::Single)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the read node '{}' has a mode for a cluster, but the document has no exchange nodes, "
                "so it is a plan for one node", node.id);

        ParserCompoundIdentifier table_parser;
        const auto table = checkedText(table_parser, node.table, node, "the table name");

        String select = fmt::format("SELECT {} FROM {}", backQuotedColumns(node.columns), table);
        const auto condition = conditionWithRuntimeFilters(node, "the filter");
        if (!condition.empty())
            select += fmt::format(" WHERE {}", condition);

        auto plan = planSelect(index, select, {}, Context::createCopy(context));
        rememberTypesOfAppliedKeys(node, *plan.getCurrentHeader());
        return plan;
    }

    /// The condition of a `read` or `filter` node, and a call of `__applyFilter` for each runtime filter that the node
    /// applies. The calls are in the condition, so the planner and the read handle them as the ones that the server
    /// adds to a query: a read can move them to `PREWHERE` together with the rest of the condition.
    String conditionWithRuntimeFilters(const Node & node, const char * what) const
    {
        String condition = node.condition.empty() ? "" : checkedExpression(node.condition, node, what);
        for (const auto & filter : node.apply_runtime_filters)
        {
            const auto call = fmt::format("{}({}, {})",
                APPLY_RUNTIME_FILTER_FUNCTION, quoteString(runtimeFilterLookupKey(filter.id)), backQuote(filter.key));
            condition = condition.empty() ? call : fmt::format("({}) AND {}", condition, call);
        }
        return condition;
    }

    /// A filter is made from the values of one column and is applied to the values of other columns. This version
    /// has no conversion between them, so all these columns must have one type.
    void rememberTypesOfAppliedKeys(const Node & node, const Block & header)
    {
        for (const auto & filter : node.apply_runtime_filters)
        {
            const auto & type = header.getByName(filter.key).type;
            const auto [known_type, is_new] = key_type_of_runtime_filter.emplace(filter.id, type);
            if (!is_new && !known_type->second->equals(*type))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the node '{}' applies the runtime filter '{}' to a column of the type {}, and another "
                    "node applies it to a column of the type {}. A plan document has no form for a runtime filter over "
                    "columns of more than one type", node.id, filter.id, type->getName(), known_type->second->getName());
        }
    }

    QueryPlan importFilter(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importNode(node.inputs.front());
        const auto input_header = input.getCurrentHeader();
        for (const auto & filter : node.apply_runtime_filters)
            if (!input_header->has(filter.key))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the key '{}' of the runtime filter '{}' is not a column of the input of the filter node "
                    "'{}'. The input has: {}", filter.key, filter.id, node.id, fmt::join(input_header->getNames(), ", "));
        rememberTypesOfAppliedKeys(node, *input_header);

        const auto select = fmt::format("SELECT {} FROM {} WHERE {}",
            backQuotedColumns(input_header->getNames()), inputTableName(0), conditionWithRuntimeFilters(node, "the condition"));
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    QueryPlan importProject(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importNode(node.inputs.front());
        const auto select = fmt::format("SELECT {} FROM {}",
            commaSeparated(checkedExpressionsWithAliases(node.columns, node, "a column")), inputTableName(0));
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    QueryPlan importJoin(size_t index)
    {
        const auto & node = document.nodes[index];

        static const NameSet kinds{"inner", "left", "right", "full"};
        static const NameSet strictnesses{"all", "any", "semi", "anti"};
        if (!kinds.contains(node.join_kind))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: unknown kind '{}' of the join node '{}', expected one of: inner, left, right, full",
                node.join_kind, node.id);
        if (!strictnesses.contains(node.join_strictness))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: unknown strictness '{}' of the join node '{}', expected one of: all, any, semi, anti",
                node.join_strictness, node.id);

        join_path.push_back(JoinInput{.join = index, .input = 0});
        auto left = importNode(node.inputs[0]);
        join_path.back().input = 1;
        auto right = importNode(node.inputs[1]);
        join_path.pop_back();
        const auto left_names = left.getCurrentHeader()->getNames();
        const auto right_names = right.getCurrentHeader()->getNames();

        const NameSet left_name_set(left_names.begin(), left_names.end());
        for (const auto & name : right_names)
            if (left_name_set.contains(name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: both inputs of the join node '{}' have a column '{}'. "
                    "Give one of them another name in a `project` node",
                    node.id, name);

        checkEqualKeyColumnsHaveOneType(index, *left.getCurrentHeader(), *right.getCurrentHeader());
        for (const auto & filter : node.build_runtime_filters)
        {
            const size_t build_input = runtime_filter_places.build_input_of_filter.at(filter.id);
            addStepThatMakesRuntimeFilter(build_input == 0 ? left : right, build_input, node, filter);
        }

        const bool returns_rows_of_one_side = node.join_strictness == "semi" || node.join_strictness == "anti";
        if (returns_rows_of_one_side && node.join_kind != "left" && node.join_kind != "right")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' with the strictness '{}' must have the kind left or right",
                node.id, node.join_strictness);

        /// A join returns the columns of both inputs. A semi join returns rows of one side, and the columns of the
        /// other side have the values of one of the rows with a match. An anti join has default values in them.
        Names result_names = left_names;
        result_names.insert(result_names.end(), right_names.begin(), right_names.end());

        String join_keywords = Poco::toUpper(node.join_kind);
        if (node.join_strictness != "all")
            join_keywords += " " + Poco::toUpper(node.join_strictness);

        const auto select = fmt::format("SELECT {} FROM {} {} JOIN {} ON {}",
            backQuotedColumns(result_names), inputTableName(0), join_keywords, inputTableName(1),
            checkedExpression(node.condition, node, "the `on` expression"));

        auto node_context = Context::createCopy(context);
        if (!node.join_algorithm.empty())
            node_context->setSetting("join_algorithm", node.join_algorithm);

        auto plan = planSelect(index, select, makeInputs(std::move(left), std::move(right)), node_context);
        if (joins_that_wait_for_saved_rows.contains(index))
            readRightInputToTheEndFirst(plan, node);
        if (!node.build_runtime_filters.empty())
            markJoinThatMakesRuntimeFilters(plan, node);
        else if (auto * join = tryFindJoinStep(plan))
            /// The document gives this join no runtime filter. The mark says that the sender of the plan declined one,
            /// so a server that gets a part of the plan does not add its own.
            join->setRuntimeFilterDeclinedForSmallProbe();
        return plan;
    }

    /// The key values of a runtime filter pass through this join from one column to the other of an equality. This
    /// version has no conversion between the columns of a filter, so the two columns must have one type.
    void checkEqualKeyColumnsHaveOneType(size_t join_index, const Block & left_header, const Block & right_header) const
    {
        const auto equal_columns = runtime_filter_places.equal_key_columns_of_join.find(join_index);
        if (equal_columns == runtime_filter_places.equal_key_columns_of_join.end())
            return;

        const auto & join = document.nodes[join_index];
        const auto type_of = [&](const String & name) -> DataTypePtr
        {
            const auto * column = left_header.findByName(name);
            if (!column)
                column = right_header.findByName(name);
            if (!column)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the `on` expression of the join node '{}' has the column '{}', which no input of the "
                    "join has", join.id, name);
            return column->type;
        };

        for (const auto & [first, second] : equal_columns->second)
        {
            const auto first_type = type_of(first);
            const auto second_type = type_of(second);
            if (!first_type->equals(*second_type))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the key values of a runtime filter pass through the join node '{}' from the column '{}' "
                    "of the type {} to the column '{}' of the type {}. A plan document has no form for a runtime filter "
                    "over columns of more than one type",
                    join.id, first, first_type->getName(), second, second_type->getName());
        }
    }

    /// Puts the step that makes the filter above the plan of an input of the join. It passes the rows of the input on.
    /// The step belongs to the join node: `setStepOwners` finds it between the join step and the steps of the input.
    void addStepThatMakesRuntimeFilter(
        QueryPlan & input, size_t input_position, const Node & join, const PlanDocument::RuntimeFilterUse & filter) const
    {
        const auto & header = input.getCurrentHeader();
        if (!header->has(filter.key))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' makes the runtime filter '{}' from the column '{}'. The filter is applied "
                "below the other input of the join, so the column must be in its input {}, which has: {}",
                join.id, filter.id, filter.key, input_position, fmt::join(header->getNames(), ", "));

        const auto applied_type = key_type_of_runtime_filter.find(filter.id);
        if (applied_type == key_type_of_runtime_filter.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The runtime filter '{}' of a plan document is made before a node that applies it is imported", filter.id);

        const auto & key_type = header->getByName(filter.key).type;
        if (!key_type->equals(*applied_type->second))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the join node '{}' makes the runtime filter '{}' from a column of the type {}, and the filter "
                "is applied to a column of the type {}. A plan document has no form for a runtime filter over columns of "
                "more than one type", join.id, filter.id, key_type->getName(), applied_type->second->getName());

        auto step = std::make_unique<BuildRuntimeFilterStep>(
            header, filter.key, key_type, filter.id, runtimeFilterLookupKey(filter.id),
            RuntimeFilterBuildOptions{
                .geometry = QueryPlanOptimizations::makeJoinRuntimeFilterGeometry(QueryPlanOptimizationSettings(context)),
                .polarity = RuntimeFilterPolarity::Contains,
                .track_key_range = false,
                .distinct_keys_hint = std::nullopt,
                .distinct_keys_hint_matches_filter_key = false});
        step->setStepDescription(fmt::format("Build runtime join filter on {}", filter.key), 200);
        input.addStep(std::move(step));
    }

    /// A filter that is made from the right input is ready when the left input starts only if the join reads the
    /// right input to the end first, as the algorithm `hash` does.
    void markJoinThatMakesRuntimeFilters(QueryPlan & plan, const Node & node) const
    {
        auto & join = findJoinStep(plan, node);
        join.setHasRuntimeFilters();
        join.setRuntimeFilterKeepsMatchingRows();

        const auto is_made_from_right_input = [&](const PlanDocument::RuntimeFilterUse & filter)
        {
            return runtime_filter_places.build_input_of_filter.at(filter.id) == 1;
        };
        if (std::ranges::none_of(node.build_runtime_filters, is_made_from_right_input))
            return;

        if (!node.join_algorithm.empty() && node.join_algorithm != "hash")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' has the algorithm '{}' and makes a runtime filter from its right input. "
                "Only the algorithm `hash` reads the right input to the end before the left input starts",
                node.id, node.join_algorithm);
        join.getJoinSettings().join_algorithms = {JoinAlgorithm::HASH};
    }

    /// A partial node is imported together with its final node, so the walk of the document must not come to it.
    static void checkIsNotPartial(const Node & node, const char * operator_name)
    {
        if (node.phase == PlanDocument::Phase::Partial)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the partial {0} node '{1}' must be below a final {0} node, with only exchange "
                "nodes between them", operator_name, node.id);
    }

    /// The `partial` node below a `final` node of the same operator, with only exchanges between them.
    size_t findPartialNode(size_t final_index, const char * operator_name) const
    {
        const auto & final_node = document.nodes[final_index];
        if (!is_distributed)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the {} node '{}' has a phase, but the document has no exchange nodes, so it is a plan "
                "for one node, where an operator has one phase", operator_name, final_node.id);

        size_t index = final_node.inputs.front();
        while (document.nodes[index].kind == NodeKind::Exchange)
            index = document.nodes[index].inputs.front();

        const auto & partial_node = document.nodes[index];
        if (partial_node.kind != final_node.kind || partial_node.phase != PlanDocument::Phase::Partial)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the final {0} node '{1}' must have a partial {0} node below it, with only exchange "
                "nodes between them, but the node '{2}' is there", operator_name, final_node.id, partial_node.id);
        return index;
    }

    /// The first step of the type `Step` that `is_wanted` takes, from the root of the plan down the first inputs.
    template <typename Step, typename Predicate>
    static const Step * findStep(const QueryPlan & plan, Predicate is_wanted)
    {
        for (const auto * plan_node = plan.getRootNode(); plan_node;
             plan_node = plan_node->children.empty() ? nullptr : plan_node->children.front())
        {
            const auto * step = typeid_cast<const Step *>(plan_node->step.get());
            if (step && is_wanted(*step))
                return step;
        }
        return nullptr;
    }

    /// An exchange between a `final` node and its `partial` node is in the middle of the plan of one `SELECT`, where
    /// the columns have the names that the planner gives them, and not the names of the document. The keys of such an
    /// exchange get those names: `plan_name_of_key` has them for each key that the exchange can have.
    void nameKeysOfExchangesAbovePartial(size_t final_index, const MapWithMemoryTracking<String, String> & plan_name_of_key)
    {
        const auto & final_node = document.nodes[final_index];
        for (size_t exchange_index = final_node.inputs.front(); document.nodes[exchange_index].kind == NodeKind::Exchange;
             exchange_index = document.nodes[exchange_index].inputs.front())
        {
            const auto & exchange = document.nodes[exchange_index];
            Names exchange_keys;
            for (const auto & key : exchange.keys)
            {
                const auto plan_name = plan_name_of_key.find(key);
                if (plan_name == plan_name_of_key.end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Plan document: the key '{}' of the exchange node '{}' is not a key of the node '{}'. An exchange "
                        "between the two phases of an operator can have only keys of the operator", key, exchange.id, final_node.id);
                exchange_keys.push_back(plan_name->second);
            }
            shape->nodes[exchange_index].exchange_keys = std::move(exchange_keys);
        }
    }

    QueryPlan importAggregate(size_t index)
    {
        const auto & node = document.nodes[index];
        checkIsNotPartial(node, "aggregate");

        const auto keys = checkedExpressions(node.keys, node, "a key");
        const auto aggregates = checkedExpressionsWithAliases(node.aggregates, node, "an aggregate");

        size_t input_owner_index = index;
        if (node.phase == PlanDocument::Phase::Final)
        {
            /// Both nodes describe one aggregation, so they must name the same keys and aggregates.
            input_owner_index = findPartialNode(index, "aggregate");
            const auto & partial_node = document.nodes[input_owner_index];
            if (checkedExpressions(partial_node.keys, partial_node, "a key") != keys
                || checkedExpressionsWithAliases(partial_node.aggregates, partial_node, "an aggregate") != aggregates)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the final aggregate node '{}' and its partial aggregate node '{}' must have the same keys "
                    "and the same aggregates", node.id, partial_node.id);
        }

        auto input = importNode(document.nodes[input_owner_index].inputs.front());

        Names select_list = keys;
        select_list.insert(select_list.end(), aggregates.begin(), aggregates.end());
        String select = fmt::format("SELECT {} FROM {}", commaSeparated(select_list), inputTableName(0));
        if (!keys.empty())
            select += fmt::format(" GROUP BY {}", commaSeparated(keys));

        auto plan = planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context), input_owner_index);
        if (node.phase == PlanDocument::Phase::Final)
            nameKeysOfExchangesAbovePartial(index, planNamesOfAggregationKeys(node, keys, plan));
        return plan;
    }

    /// The names that the aggregation step of the plan has for the keys of the aggregate node. A key of the document
    /// is found by its text as the document has it, and by its text after the check.
    static MapWithMemoryTracking<String, String> planNamesOfAggregationKeys(
        const Node & node, const Names & checked_keys, const QueryPlan & plan)
    {
        const auto * aggregating_step = findStep<AggregatingStep>(plan, [](const AggregatingStep &) { return true; });
        if (!aggregating_step)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan of the aggregate node '{}' has no aggregation step", node.id);

        const auto & step_keys = aggregating_step->getParams().keys;
        if (step_keys.size() != checked_keys.size())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the planner made an aggregation with {} keys for the node '{}', which has {} keys",
                step_keys.size(), node.id, checked_keys.size());

        MapWithMemoryTracking<String, String> plan_name_of_key;
        for (size_t position = 0; position < step_keys.size(); ++position)
        {
            plan_name_of_key.emplace(node.keys[position], step_keys[position]);
            plan_name_of_key.emplace(checked_keys[position], step_keys[position]);
        }
        return plan_name_of_key;
    }

    Names checkedSortElements(const Node & node) const
    {
        Names sort_elements;
        for (const auto & text : node.sort_by)
        {
            ParserOrderByElement parser;
            sort_elements.push_back(checkedText(parser, text, node, "a sort element"));
        }
        return sort_elements;
    }

    /// The partial node of the final sort node at `index`. Checks that the two nodes describe one sort and that the
    /// exchanges between them keep the order of the rows.
    size_t findPartialSort(size_t index) const
    {
        const auto & node = document.nodes[index];
        const size_t partial_index = findPartialNode(index, "sort");
        const auto & partial_node = document.nodes[partial_index];
        if (checkedSortElements(partial_node) != checkedSortElements(node) || partial_node.limit != node.limit)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the final sort node '{}' and its partial sort node '{}' must have the same sort elements "
                "and the same limit", node.id, partial_node.id);

        for (size_t exchange_index = node.inputs.front(); document.nodes[exchange_index].kind == NodeKind::Exchange;
             exchange_index = document.nodes[exchange_index].inputs.front())
        {
            const auto & exchange = document.nodes[exchange_index];
            if (exchange.exchange_kind != PlanDocument::ExchangeKind::Gather)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the exchange node '{}' between the final sort node '{}' and its partial sort node must be "
                    "a gather: only a gather keeps the sort order of the rows", exchange.id, node.id);
        }
        return partial_index;
    }

    QueryPlan importSort(size_t index)
    {
        const auto & node = document.nodes[index];
        checkIsNotPartial(node, "sort");

        /// A sort in two phases is one sort over the input of its partial node. The optimizer has the two phases of it.
        const size_t input_owner_index = node.phase == PlanDocument::Phase::Final ? findPartialSort(index) : index;
        auto input = importNode(document.nodes[input_owner_index].inputs.front());

        String select = fmt::format("SELECT {} FROM {} ORDER BY {}",
            backQuotedColumns(input.getCurrentHeader()->getNames()), inputTableName(0), commaSeparated(checkedSortElements(node)));
        if (node.limit)
            select += fmt::format(" LIMIT {}", *node.limit);

        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context), input_owner_index);
    }

    /// `DISTINCT` by all columns of the input. The planner makes two steps for it: one removes a part of the equal rows
    /// in each stream, the other removes the rest. With two phases in the document, the first step is the partial node.
    QueryPlan importDistinct(size_t index)
    {
        const auto & node = document.nodes[index];
        checkIsNotPartial(node, "distinct");

        const size_t input_owner_index = node.phase == PlanDocument::Phase::Final ? findPartialNode(index, "distinct") : index;
        auto input = importNode(document.nodes[input_owner_index].inputs.front());
        const auto columns = input.getCurrentHeader()->getNames();

        const auto select = fmt::format("SELECT DISTINCT {} FROM {}", backQuotedColumns(columns), inputTableName(0));
        auto plan = planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context), input_owner_index);
        if (node.phase == PlanDocument::Phase::Final)
            nameKeysOfExchangesAbovePartial(index, planNamesOfDistinctColumns(node, columns, plan));
        return plan;
    }

    /// The names that the final `DISTINCT` step of the plan has for the columns of the distinct node.
    static MapWithMemoryTracking<String, String> planNamesOfDistinctColumns(
        const Node & node, const Names & columns, const QueryPlan & plan)
    {
        const auto * distinct_step = findStep<DistinctStep>(plan, [](const DistinctStep & step) { return !step.isPreliminary(); });
        if (!distinct_step)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan of the distinct node '{}' has no `DISTINCT` step", node.id);

        const auto & step_columns = distinct_step->getColumnNames();
        if (step_columns.size() != columns.size())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the planner made a `DISTINCT` by {} columns for the node '{}', which has {} columns",
                step_columns.size(), node.id, columns.size());

        MapWithMemoryTracking<String, String> plan_name_of_key;
        for (size_t position = 0; position < step_columns.size(); ++position)
            plan_name_of_key.emplace(columns[position], step_columns[position]);
        return plan_name_of_key;
    }

    QueryPlan importLimit(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importNode(node.inputs.front());
        const auto select = fmt::format("SELECT {} FROM {} LIMIT {} OFFSET {}",
            backQuotedColumns(input.getCurrentHeader()->getNames()), inputTableName(0), *node.limit, node.offset);
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    template <typename... Plans>
    static VectorWithMemoryTracking<QueryPlan> makeInputs(Plans &&... plans)
    {
        VectorWithMemoryTracking<QueryPlan> inputs;
        (inputs.push_back(std::move(plans)), ...);
        return inputs;
    }

    /// Plans the `SELECT` of the node at `index`, puts the plans of the inputs in the places of the reads from the
    /// input tables, and records which node each new step belongs to. The steps below the aggregation or the sort of
    /// the node belong to the node `owner_of_partial_steps`: for an operator in two phases this is the partial node.
    QueryPlan planSelect(
        size_t index,
        const String & select,
        VectorWithMemoryTracking<QueryPlan> inputs,
        const ContextMutablePtr & node_context,
        std::optional<size_t> owner_of_partial_steps = {})
    {
        const auto & node = document.nodes[index];
        const auto & settings = context->getSettingsRef();
        auto sets = importSets(node);

        /// An input gives whole columns. With this setting the analyzer would read a part of a column, such as an
        /// element of a tuple, from the input table as its own column, which the plan of the input does not have.
        if (!inputs.empty())
            node_context->setSetting("optimize_functions_to_subcolumns", false);

        ParserSelectWithUnionQuery parser;
        const ASTPtr ast = parseQuery(
            parser, select, fmt::format("the plan node '{}'", node.id),
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

        auto query_tree = buildQueryTree(ast, node_context);
        auto * query_node = query_tree->as<QueryNode>();
        if (!query_node)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan node '{}' is not planned as one query", node.id);

        /// Each input is a table with the columns of the input's plan. It only stands for the input while the
        /// node is planned, so it has no data.
        VectorWithMemoryTracking<StoragePtr> input_storages;
        for (size_t position = 0; position < inputs.size(); ++position)
            input_storages.push_back(std::make_shared<StorageDummy>(
                StorageID{INPUT_TABLES_DATABASE, inputTableName(position)},
                ColumnsDescription(inputs[position].getCurrentHeader()->getNamesAndTypesList())));

        size_t replaced = 0;
        replaceInputTables(query_node->getJoinTreeNode(), input_storages, node_context, replaced);
        if (replaced != inputs.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan node '{}' has {} inputs, but its query reads {} of them",
                node.id, inputs.size(), replaced);

        const auto set_storages = putSetTables(query_tree, node, sets, node_context);

        QueryPlan plan;
        try
        {
            QueryTreePassManager pass_manager(node_context);
            addQueryTreePasses(pass_manager);
            pass_manager.run(query_tree);
            checkRightSidesOfIn(query_tree, set_storages, node);
            checkAppliedRuntimeFilters(query_tree, node);

            SelectQueryOptions select_query_options;
            Planner planner(query_tree, select_query_options);
            planner.buildQueryPlanIfNeeded();
            plan = std::move(planner).extractQueryPlan();
            if (runtime_filter_places.nodes_above_apply_places.contains(index))
                checkStepsAboveAppliedRuntimeFilter(*plan.getRootNode(), node);
        }
        catch (Exception & exception)
        {
            /// The message has the `SELECT` of the node, which the client did not write.
            exception.addMessage("While planning the node '{}' of the plan document", node.id);
            throw;
        }

        putInputPlans(plan, node, input_storages, std::move(inputs));
        putSetPlans(plan, node, std::move(sets));
        setStepOwners(plan.getRootNode(), node.kind, index, owner_of_partial_steps.value_or(index));
        return plan;
    }

    /// Imports the plan of each set of the node. The sets that the nodes of such a plan use belong to that plan, and
    /// not to the plan that has the node.
    VectorWithMemoryTracking<SetOfNode> importSets(const Node & node)
    {
        VectorWithMemoryTracking<SetOfNode> sets;
        for (size_t position = 0; position < node.sets.size(); ++position)
        {
            auto sets_of_consumer = std::exchange(sets_of_current_plan, {});

            auto & set = sets.emplace_back();
            set.root = node.sets[position];
            set.plan = importSeparatePlan(set.root, [&] { return importNode(set.root); });
            set.sets_of_plan = std::exchange(sets_of_current_plan, std::move(sets_of_consumer));
            set.storage = std::make_shared<StorageDummy>(
                StorageID{INPUT_TABLES_DATABASE, setTableName(position)},
                ColumnsDescription(set.plan.getCurrentHeader()->getNamesAndTypesList()));
        }
        return sets;
    }

    /// In the query of the node, the right side of an `IN` is the id of the root node of a set's plan. Puts there a
    /// table with the columns of that plan: the planner then makes the set from the rows of the table.
    VectorWithMemoryTracking<StoragePtr> putSetTables(
        QueryTreeNodePtr & query_tree, const Node & node, const VectorWithMemoryTracking<SetOfNode> & sets, const ContextPtr & node_context)
    {
        Names set_ids;
        VectorWithMemoryTracking<StoragePtr> set_storages;
        for (const auto & set : sets)
        {
            set_ids.push_back(document.nodes[set.root].id);
            set_storages.push_back(set.storage);
        }

        VectorWithMemoryTracking<size_t> uses_of_set(sets.size(), 0);
        replaceSetNames(query_tree, set_ids, set_storages, node_context, uses_of_set);
        for (size_t position = 0; position < sets.size(); ++position)
            if (uses_of_set[position] == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the node '{}' names the set '{}', but its condition has no `IN {}`",
                    node.id, set_ids[position], set_ids[position]);
        return set_storages;
    }

    static QueryPlan::Node * findReadOfTable(QueryPlan::Node * plan_node, const IStorage & table)
    {
        const auto * read_step = typeid_cast<const ReadFromDummy *>(plan_node->step.get());
        if (read_step && &read_step->getStorage() == &table)
            return plan_node;

        for (auto * child : plan_node->children)
            if (auto * found = findReadOfTable(child, table))
                return found;
        return nullptr;
    }

    /// For each set of the node, the planner made the plan that reads the table of the set, and put all sets in a step
    /// at the root of the plan of the node. Puts the plan of each set in the place of the read from its table. The
    /// step at the root goes away: the sets go to one step at the root of the plan that has the node, see `addSetsStep`.
    void putSetPlans(QueryPlan & plan, const Node & node, VectorWithMemoryTracking<SetOfNode> sets)
    {
        PreparedSets::Subqueries sets_of_planner;
        if (auto * sets_step = typeid_cast<DelayedCreatingSetsStep *>(plan.getRootNode()->step.get()))
        {
            sets_of_planner = sets_step->detachSets();
            plan.replaceRootNode(plan.getRootNode()->children.front());
        }

        if (sets_of_planner.size() != sets.size())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the planner made a plan with {} sets for the node '{}', which has {} sets",
                sets_of_planner.size(), node.id, sets.size());

        for (auto & set : sets)
        {
            const auto & set_id = document.nodes[set.root].id;

            FutureSetFromSubqueryPtr set_of_planner;
            QueryPlan::Node * read_of_table = nullptr;
            for (const auto & candidate : sets_of_planner)
            {
                auto * source = candidate->getQueryPlan();
                read_of_table = source ? findReadOfTable(source->getRootNode(), *set.storage) : nullptr;
                if (read_of_table)
                {
                    set_of_planner = candidate;
                    break;
                }
            }
            if (!set_of_planner)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the planner made a plan for the node '{}' that does not use its set '{}'", node.id, set_id);
            /// The table of the set has no rows. A set that was filled from it would be empty.
            if (set_of_planner->get())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The set '{}' of the plan node '{}' was filled before it got the plan of the set", set_id, node.id);

            auto & source = *set_of_planner->getQueryPlan();
            source.replaceNodeWithPlan(read_of_table, std::move(set.plan));

            /// The steps above the plan of the set give its columns to the set. No node of the document has them.
            const size_t owner_of_set_steps = addShapeNode(fmt::format("{} (the rows for the set)", set_id), set.root);
            setStepOwners(source.getRootNode(), NodeKind::Project, owner_of_set_steps, owner_of_set_steps);
            addSetsStep(source, std::move(set.sets_of_plan), owner_of_set_steps);

            sets_of_current_plan.push_back(std::move(set_of_planner));
        }
    }

    /// Adds a node to the shape for steps that no node of the document has. Returns its position.
    size_t addShapeNode(String id, size_t input)
    {
        auto & shape_node = shape->nodes.emplace_back();
        shape_node.id = std::move(id);
        shape_node.inputs.push_back(input);
        return shape->nodes.size() - 1;
    }

    /// Adds the step that fills the sets to the root of the plan that uses them. In a distributed plan the sets are
    /// filled before the plan runs, so the step cannot be in the middle of the plan, where the planner puts it.
    void addSetsStep(QueryPlan & plan, PreparedSets::Subqueries sets, size_t owner)
    {
        if (sets.empty())
            return;

        addDelayedCreatingSetsStep(plan, std::move(sets), context);
        shape->owner_of_step.emplace(plan.getRootNode()->step.get(), owner);
    }

    static void collectPlanNodes(QueryPlan::Node * plan_node, VectorWithMemoryTracking<QueryPlan::Node *> & plan_nodes)
    {
        plan_nodes.push_back(plan_node);
        for (auto * child : plan_node->children)
            collectPlanNodes(child, plan_nodes);
    }

    void putInputPlans(
        QueryPlan & plan,
        const Node & node,
        const VectorWithMemoryTracking<StoragePtr> & input_storages,
        VectorWithMemoryTracking<QueryPlan> inputs)
    {
        VectorWithMemoryTracking<QueryPlan::Node *> plan_nodes;
        collectPlanNodes(plan.getRootNode(), plan_nodes);

        for (size_t position = 0; position < inputs.size(); ++position)
        {
            QueryPlan::Node * input_read = nullptr;
            for (auto * plan_node : plan_nodes)
            {
                const auto * read_step = typeid_cast<const ReadFromDummy *>(plan_node->step.get());
                if (!read_step || &read_step->getStorage() != input_storages[position].get())
                    continue;
                if (input_read)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan of the node '{}' reads the input {} twice", node.id, position);
                input_read = plan_node;
            }

            /// The planner can leave a read out, for example when it sees that no row passes a constant condition.
            /// Then the plan does not have the input that the document has, so it is not the plan of the document.
            if (!input_read)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the planner made a plan for the node '{}' that does not read its input {}", node.id, position);

            auto * root_of_input = inputs[position].getRootNode();
            plan.replaceNodeWithPlan(input_read, std::move(inputs[position]));
            followMovedRoot(root_of_input, input_read);
        }
    }

    /// `QueryPlan::replaceNodeWithPlan` moves the root step of the input's plan into the node that it replaces. The
    /// step that reads the saved rows of a shared node points at the node of the step that saves them, so it gets the
    /// new node.
    void followMovedRoot(QueryPlan::Node * old_root, QueryPlan::Node * new_root)
    {
        const bool is_moved = old_root->step == nullptr;
        const auto reference = reference_of_shared_root.find(old_root);
        if (!is_moved || reference == reference_of_shared_root.end())
            return;

        auto * reference_step = reference->second;
        reference_step->setSubplanReferenceRoot(new_root);
        reference_of_shared_root.erase(reference);
        reference_of_shared_root.emplace(new_root, reference_step);
    }

    /// Whether the step is the operator of a node of this kind that can have two phases. In a plan with two phases,
    /// this step is the final phase.
    static bool isOperatorWithPhases(NodeKind kind, const IQueryPlanStep & step)
    {
        switch (kind)
        {
            case NodeKind::Aggregate:
                return typeid_cast<const AggregatingStep *>(&step) != nullptr;
            case NodeKind::Sort:
                return typeid_cast<const SortingStep *>(&step) != nullptr;
            case NodeKind::Distinct:
            {
                const auto * distinct = typeid_cast<const DistinctStep *>(&step);
                return distinct && !distinct->isPreliminary();
            }
            default:
                return false;
        }
    }

    /// The steps of the inputs have their owners already, so the walk stops at them. The steps below the operator of
    /// a node that can have two phases belong to `owner_of_partial_steps`.
    void setStepOwners(QueryPlan::Node * plan_node, NodeKind kind, size_t owner, size_t owner_of_partial_steps)
    {
        if (!shape->owner_of_step.emplace(plan_node->step.get(), owner).second)
            return;

        if (isOperatorWithPhases(kind, *plan_node->step))
            owner = owner_of_partial_steps;

        for (auto * child : plan_node->children)
            setStepOwners(child, kind, owner, owner_of_partial_steps);
    }

    const PlanDocument & document;
    ContextPtr context;
    const bool is_distributed;
    std::shared_ptr<PlanShape> shape;
    /// The sets that the nodes imported so far use, for the plan that is imported now: the plan of the result or the
    /// plan of a set.
    PreparedSets::Subqueries sets_of_current_plan;

    /// For each node, the number of the nodes that have it as an input.
    VectorWithMemoryTracking<size_t> uses_as_input;
    MapWithMemoryTracking<size_t, SharedNode> shared_nodes;
    /// The plan that the walk is in: the plan of a set or of a shared node, by the position of its root node.
    /// Nothing for the plan of the result node.
    std::optional<size_t> plan_of_walk;
    /// The joins from the root of that plan down to the node that the walk is at.
    JoinPath join_path;
    SetWithMemoryTracking<size_t> joins_that_wait_for_saved_rows;

    PlanDocumentRuntimeFilterPlaces runtime_filter_places;
    /// The type of the columns that a runtime filter is applied to, by the id of the filter.
    MapWithMemoryTracking<String, DataTypePtr> key_type_of_runtime_filter;
    /// The step that reads the saved rows of a shared node, by the plan node of the step that saves them.
    MapWithMemoryTracking<const QueryPlan::Node *, CommonSubplanReferenceStep *> reference_of_shared_root;
};

}

ImportedPlanDocument importPlanDocument(const PlanDocument & document, const ContextPtr & context)
{
    return PlanDocumentImporter(document, context).import();
}

}
