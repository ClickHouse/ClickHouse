#include <Interpreters/PlanDocumentImporter.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Columns/Collator.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Core/SortDescription.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/PlanDocument.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Interpreters/misc.h>
#include <Interpreters/normalizeDivision.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserSampleRatio.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/parseQuery.h>
#include <Planner/Planner.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/CubeStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Processors/QueryPlan/Optimizations/JoinRuntimeFilterPlaces.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/checkExchangePlacement.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <Processors/QueryPlan/Optimizations/splitAggregation.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/RollupStep.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageSnapshot.h>

#include <limits>
#include <ranges>

#include <Poco/String.h>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsUInt64 max_ast_depth;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_rows_to_group_by;
    extern const SettingsBool query_plan_enable_multithreading_after_window_functions;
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
/// The name of the table that stands for the plan of a set. `root` is the position of the root node of that plan in
/// the document, so each set of the document has its own name. The planner makes the identity of a set from this
/// name: with one name for the sets of two nodes, a distributed plan would send only one of them to its nodes and
/// use it in both places.
String setTableName(size_t root)
{
    return "__plan_set_" + std::to_string(root);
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

/// The same, and also looks into the bodies of the user-defined SQL functions that the expression calls.
bool readsTable(const ASTPtr & ast, const ContextPtr & context)
{
    if (hasSubquery(ast))
        return true;

    auto with_bodies_of_functions = ast->clone();
    UserDefinedSQLFunctionVisitor::visit(with_bodies_of_functions, context);
    return hasSubquery(with_bodies_of_functions);
}

void collectAliases(const ASTPtr & ast, Names & aliases)
{
    if (const auto alias = ast->tryGetAlias(); !alias.empty())
        aliases.push_back(alias);
    for (const auto & child : ast->children)
        collectAliases(child, aliases);
}

String commaSeparated(const Names & texts)
{
    String result;
    for (const auto & text : texts)
        result += (result.empty() ? "" : ", ") + text;
    return result;
}

/// The `SELECT` list of a node that returns rows without columns, for example the input of `count()`. A query cannot
/// have an empty list, so the plan of such a node returns one constant.
constexpr auto SELECT_LIST_WITHOUT_COLUMNS = "1";

String backQuotedColumns(const Names & names)
{
    if (names.empty())
        return SELECT_LIST_WITHOUT_COLUMNS;

    Names quoted;
    for (const auto & name : names)
        quoted.push_back(backQuote(name));
    return commaSeparated(quoted);
}

/// `node` is a table expression of `FROM`. The expressions of a join and of `ARRAY JOIN` are not visited: a column can have
/// the name of an input table.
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

    if (auto * join = node->as<JoinNode>())
    {
        replaceInputTables(join->getLeftTableExpressionNode(), input_storages, context, replaced);
        replaceInputTables(join->getRightTableExpressionNode(), input_storages, context, replaced);
    }
    else if (auto * cross_join = node->as<CrossJoinNode>())
    {
        for (auto & table_expression : cross_join->getTableExpressions())
            replaceInputTables(table_expression, input_storages, context, replaced);
    }
    else if (auto * array_join = node->as<ArrayJoinNode>())
    {
        replaceInputTables(array_join->getTableExpressionNode(), input_storages, context, replaced);
    }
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

/// Puts a call of `__getScalar` in each place where an expression has the id of a scalar of the node. The function
/// returns the value that the query has under a name, as it does for the scalar subqueries of a query in SQL.
void replaceScalarNames(QueryTreeNodePtr & node, const Names & scalar_ids, VectorWithMemoryTracking<size_t> & uses_of_scalar)
{
    if (const auto * identifier = node->as<IdentifierNode>())
    {
        const size_t position = std::ranges::find(scalar_ids, identifier->getIdentifier().getFullName()) - scalar_ids.begin();
        if (position == scalar_ids.size())
            return;

        auto function = std::make_shared<FunctionNode>("__getScalar");
        function->getArguments().getNodes().push_back(
            std::make_shared<ConstantNode>(Field(planDocumentScalarName(scalar_ids[position]))));
        /// A column that is only the value has the id of the scalar as its name, if the expression gives no other.
        function->setAlias(node->hasAlias() ? node->getAlias() : scalar_ids[position]);
        node = std::move(function);
        ++uses_of_scalar[position];
        return;
    }

    for (auto & child : node->getChildren())
        if (child)
            replaceScalarNames(child, scalar_ids, uses_of_scalar);
}

[[noreturn]] void throwIdIsOtherName(const String & id, const String & node_id, const char * other_name)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Plan document: in the node '{}', '{}' is the id of a set or of a scalar, and also the name of {}. Give another id to the "
        "root node of the plan of the set or of the scalar", node_id, id, other_name);
}

/// In the expressions of a node, the id of a set or of a scalar stands for its rows or its value. If an expression could
/// give this name to something else, it would get the set or the scalar in the place of what it names.
void checkIdsAreNotNamesInExpressions(const QueryTreeNodePtr & tree_node, const Names & ids, const String & node_id)
{
    if (const auto * lambda = tree_node->as<LambdaNode>())
        for (const auto & argument : lambda->getArguments().getNames())
            if (std::ranges::contains(ids, argument))
                throwIdIsOtherName(argument, node_id, "an argument of a lambda");

    /// `total AS total` still names the scalar.
    const auto * identifier = tree_node->as<IdentifierNode>();
    const bool is_its_own_name = identifier && identifier->getIdentifier().getFullName() == tree_node->getAlias();
    if (tree_node->hasAlias() && !is_its_own_name && std::ranges::contains(ids, tree_node->getAlias()))
        throwIdIsOtherName(tree_node->getAlias(), node_id, "an expression");

    for (const auto & child : tree_node->getChildren())
        if (child)
            checkIdsAreNotNamesInExpressions(child, ids, node_id);
}

/// The first of `names` that is a column of the table or of the inputs of the node.
std::optional<String> tryFindNameOfColumn(const QueryNode & query_node, const Names & names)
{
    auto all_columns = GetColumnsOptions(GetColumnsOptions::All).withSubcolumns();
    all_columns.withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
    for (const auto & table_expression : extractTableExpressions(query_node.getJoinTreeNodeTyped()))
    {
        const auto * table = table_expression->as<TableNode>();
        if (!table)
            continue;

        for (const auto & name : names)
            if (table->getStorageSnapshot()->tryGetColumn(all_columns, name))
                return name;
    }
    return {};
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

class PlanDocumentImporter
{
public:
    PlanDocumentImporter(const PlanDocument & document_, const ContextPtr & context_)
        : document(document_)
        , context(context_)
        , is_distributed(document_.hasExchange())
        , cluster_nodes(is_distributed ? numberOfClusterNodes(context_) : 1)
        , uses_as_input(document_.nodes.size(), 0)
        , consumer_of_node(document_.nodes.size())
        , tasks_of_node(document_.nodes.size(), 1)
        , root_of_node(document_.nodes.size(), nullptr)
    {
        for (size_t index = 0; index < document.nodes.size(); ++index)
        {
            for (const size_t input : document.nodes[index].inputs)
            {
                ++uses_as_input[input];
                consumer_of_node[input] = index;
            }
        }
    }

    QueryPlan import(const PlanDocumentResultSettings & result_settings)
    {
        auto plan = importNode(document.result);
        checkPlacementOfExchanges(plan, document.nodes[document.result]);
        if (!result_settings.additional_result_filter.empty() || result_settings.extremes)
            plan = applyResultSettings(std::move(plan), result_settings);
        completePlan(plan, std::move(sets_of_current_plan));
        if (!joins_with_stated_filters.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A plan document states the places of a runtime filter of a join that no plan has");
        return plan;
    }

private:
    using Node = PlanDocument::Node;
    using NodeKind = PlanDocument::NodeKind;
    using Phase = PlanDocument::Phase;

    /// The plan of a set that a node uses as the right side of an `IN`.
    struct SetOfNode
    {
        /// Position of the root node of the plan in the document.
        size_t root = 0;
        /// Not set when another node got the plan before, see `ImportedSet`.
        std::optional<QueryPlan> plan;
        /// The sets that the nodes of `plan` use.
        PreparedSets::Subqueries sets_of_plan;
        /// The table that stands for the plan while the node with the `IN` is planned.
        StoragePtr storage;
    };

    /// A node can be the set of more than one node. The first of these nodes, in the order of the walk, gets the plan
    /// of the set. Each other node uses the set that this plan fills, so the rows of the set are made one time.
    struct ImportedSet
    {
        /// The set of the first node.
        FutureSetFromSubqueryPtr set;
        NamesAndTypesList columns;
        /// The plan that all nodes with this set are in, see `set_plan_of_walk`.
        std::optional<size_t> plan_of_uses;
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

    /// The part of an aggregation that its `final` node gets from the plan of its `partial` node.
    struct RestOfAggregation
    {
        /// The steps of the final node, from the lowest one. The first of them merges the states.
        VectorWithMemoryTracking<QueryPlanStepPtr> steps;
        /// The names that the rows between the two nodes have for the keys. The document has the texts of the keys.
        MapWithMemoryTracking<String, String> name_of_key;
    };

    static size_t numberOfClusterNodes(const ContextPtr & context)
    {
        size_t count = getCascadesClusterNodeCountParam(context);
        if (count == 0)
            count = getCascadesPlanningNodeCount(context);
        if (count == 0)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Plan document: the document has exchange nodes, and the server cannot find how many nodes of a cluster will "
                "run it. Configure a stateless worker cluster, or set `distributed_plan_workers_num`");
        return count;
    }
    [[nodiscard]] ASTPtr parsedText(IParser & parser, const String & text, const Node & node, const char * what) const
    {
        const auto & settings = context->getSettingsRef();
        return parseQuery(
            parser, text, fmt::format("{} of the plan node '{}'", what, node.id),
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
    }

    /// Parses a text of the document with `parser`, which must take the whole text, and returns it formatted
    /// again. The `SELECT` of a node is made of such texts, so a text cannot continue into the rest of the `SELECT`.
    String checkedText(IParser & parser, const String & text, const Node & node, const char * what) const
    {
        const ASTPtr ast = parsedText(parser, text, node, what);
        if (readsTable(ast, context))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: {} of the node '{}' has a subquery, or calls a user-defined function that has one. A plan document "
                "reads tables only in `read` nodes", what, node.id);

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
        auto nodes_of_consumer = std::exchange(nodes_of_walk, {});
        auto plan = import();
        nodes_of_walk = std::move(nodes_of_consumer);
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
            {
                const size_t join = firstJoinAboveBoth(path_of_reader, join_path, node);
                checkNodeIsRightInputOf(join, node);
                joins_that_wait_for_saved_rows.insert(join);
            }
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

    /// The walk is at the use of `shared_node` that saves its rows, below the right input of `join`. The join starts
    /// its left input, which reads the saved rows, when its right input ends. All rows must be saved at that time, so
    /// the node must be the right input of the join, with only `project` nodes between them, as in the plan that the
    /// planner makes for a correlated subquery. Another node between them can stop before the end of its input, as a
    /// `limit` does, and the left input would then read a part of the rows.
    void checkNodeIsRightInputOf(size_t join, const Node & shared_node) const
    {
        const auto position_of_join = std::ranges::find(nodes_of_walk, join);
        chassert(position_of_join != nodes_of_walk.end());
        for (auto position = std::next(position_of_join); position != nodes_of_walk.end(); ++position)
        {
            const auto & node_between = document.nodes[*position];
            if (node_between.kind != NodeKind::Project)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the node '{}' is an input of more than one node, and the node '{}' is between it and "
                    "the right input of the join node '{}'. Only `project` nodes can be there: a node below the left input "
                    "of the join reads the saved rows of '{}', and another node can stop before all of them are saved",
                    shared_node.id, node_between.id, document.nodes[join].id, shared_node.id);
        }
    }

    /// The first join, from two uses of a shared node up, that has both of them below it.
    static size_t firstJoinAboveBoth(const JoinPath & path_of_reader, const JoinPath & path_of_writer, const Node & shared_node)
    {
        size_t depth = 0;
        while (depth < path_of_reader.size() && depth < path_of_writer.size() && path_of_reader[depth] == path_of_writer[depth])
            ++depth;

        /// The two uses are in one plan. When no join has both of them below it, a `union`, `intersect` or `except`
        /// node does, and such a node does not read one input to the end before it starts another.
        const bool is_one_join = depth < path_of_reader.size() && depth < path_of_writer.size()
            && path_of_reader[depth].join == path_of_writer[depth].join;
        if (!is_one_join)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the node '{}' is an input of more than one node, and no join has these nodes below its two "
                "inputs. Only a join reads the saved rows of such a node after all of them are saved", shared_node.id);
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
            "filter or cannot be set to read its right input to the end first", node.id);
    }

    QueryPlan importNodeOnce(size_t index)
    {
        nodes_of_walk.push_back(index);
        auto plan = importNodeOfKind(index);
        nodes_of_walk.pop_back();
        root_of_node[index] = plan.getRootNode();
        return plan;
    }

    QueryPlan importNodeOfKind(size_t index)
    {
        const auto & node = document.nodes[index];
        switch (node.kind)
        {
            case NodeKind::Read:
                return importRead(index);
            case NodeKind::Exchange:
                return importExchange(index);
            case NodeKind::Filter:
                return importFilter(index);
            case NodeKind::Project:
                return importProject(index);
            case NodeKind::Join:
                return importJoin(index);
            case NodeKind::Aggregate:
                return node.phase == Phase::Final ? importFinalAggregate(index) : importAggregate(index);
            case NodeKind::Sort:
                return node.phase == Phase::Final ? importFinalSort(index) : importSort(index);
            case NodeKind::Limit:
                return importLimit(index);
            case NodeKind::LimitBy:
                return importLimitBy(index);
            case NodeKind::ArrayJoin:
                return importArrayJoin(index);
            case NodeKind::Distinct:
                return importDistinct(index);
            case NodeKind::Window:
                return importWindow(index);
            case NodeKind::Fill:
                return importFill(index);
            case NodeKind::Union:
            case NodeKind::Intersect:
            case NodeKind::Except:
                return importSetOperation(index);
        }
        UNREACHABLE();
    }

    /// Imports the only input of a node. The node runs in the same tasks as its input.
    QueryPlan importInput(size_t index)
    {
        const size_t input = document.nodes[index].inputs.front();
        auto plan = importNode(input);
        tasks_of_node[index] = tasks_of_node[input];
        return plan;
    }

    /// Refuses a plan whose exchanges do not bring together the rows that a step needs.
    void checkPlacementOfExchanges(const QueryPlan & plan, const Node & root) const
    {
        if (!is_distributed)
            return;
        if (const auto problem = QueryPlanOptimizations::findWrongExchangePlacement(*plan.getRootNode()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the exchanges of the plan of the node '{}' would give a wrong result. {}", root.id, *problem);
    }

    QueryPlan importExchange(size_t index)
    {
        using ExchangeKind = PlanDocument::ExchangeKind;

        const auto & node = document.nodes[index];
        auto plan = importInput(index);
        const auto header = plan.getCurrentHeader();
        const size_t source_tasks = tasks_of_node[index];

        Names keys;
        for (const auto & key : node.keys)
            keys.push_back(nameBelowFinalAggregate(index, key));
        checkAreColumnsOfInput(keys, node, "keys", *header);

        const bool takes_one_task = node.exchange_kind == ExchangeKind::Broadcast || node.exchange_kind == ExchangeKind::Scatter;
        if (takes_one_task != (source_tasks == 1) && cluster_nodes != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the exchange node '{}' of this kind takes rows from {}, but the rows of its input '{}' are in {}",
                node.id, takes_one_task ? "one node of the cluster" : "all nodes of the cluster", document.nodes[node.inputs.front()].id,
                source_tasks == 1 ? "one node" : "all nodes");

        QueryPlanStepPtr step;
        switch (node.exchange_kind)
        {
            case ExchangeKind::Gather:
            {
                std::optional<SortDescription> merged_order;
                if (!node.sort_by.empty())
                {
                    merged_order = orderOfColumns(node, *header);
                    checkOrderOfInput(
                        *plan.getRootNode(), *merged_order, nullptr, node, "in the order of 'sorted_by'", /*merges_streams=*/ true);
                }
                /// The final node of a sort in two phases takes the first rows, so a gather below it always keeps the order.
                else if (const auto & input_node = document.nodes[node.inputs.front()];
                    input_node.kind == NodeKind::Sort && input_node.phase == Phase::Partial)
                {
                    merged_order = orderOfColumns(input_node, *header);
                }
                step = std::make_unique<GatherExchangeStep>(header, source_tasks, std::move(merged_order));
                tasks_of_node[index] = 1;
                break;
            }
            case ExchangeKind::Shuffle:
                step = std::make_unique<ShuffleExchangeStep>(header, std::move(keys), source_tasks, cluster_nodes);
                tasks_of_node[index] = cluster_nodes;
                break;
            case ExchangeKind::Broadcast:
                step = std::make_unique<BroadcastExchangeStep>(header, cluster_nodes);
                tasks_of_node[index] = cluster_nodes;
                break;
            case ExchangeKind::Scatter:
                step = std::make_unique<ScatterExchangeStep>(header, std::move(keys), cluster_nodes);
                tasks_of_node[index] = cluster_nodes;
                break;
        }
        step->setStepDescription(node.id, 200);
        plan.addStep(std::move(step));
        return plan;
    }

    [[nodiscard]] size_t positionBelowExchanges(size_t index) const
    {
        while (document.nodes[index].kind == NodeKind::Exchange)
            index = document.nodes[index].inputs.front();
        return index;
    }

    /// The rows between a `partial` aggregate node and its `final` node have the names that the planner gives to the keys.
    [[nodiscard]] String nameBelowFinalAggregate(size_t exchange_index, const String & key) const
    {
        const size_t index = positionBelowExchanges(exchange_index);

        const auto rest = rest_of_aggregation.find(index);
        if (rest == rest_of_aggregation.end())
            return key;

        const auto name = rest->second.name_of_key.find(key);
        if (name == rest->second.name_of_key.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the key '{}' of the exchange node '{}' is not a key of the aggregate node '{}' below it",
                key, document.nodes[exchange_index].id, document.nodes[index].id);
        return name->second;
    }

    /// A `read` node is a query of one table, so the server optimizes it as such a query: it selects the parts and the marks
    /// by the primary key. The marks are split between the nodes of a cluster after that.
    QueryPlan importRead(size_t index)
    {
        const auto & node = document.nodes[index];
        if (!is_distributed && node.read_mode != PlanDocument::ReadMode::Single)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the read node '{}' has a mode for a cluster, but the document has no exchange nodes, "
                "so it is a plan for one node", node.id);

        ParserCompoundIdentifier table_parser;
        const auto table = checkedText(table_parser, node.table, node, "the table name");

        String select = fmt::format("SELECT {} FROM {}{}", backQuotedColumns(node.columns), table, node.is_final ? " FINAL" : "");
        if (!node.sample.empty())
        {
            ParserSampleRatio ratio_parser;
            select += fmt::format(" SAMPLE {}", checkedText(ratio_parser, node.sample, node, "the sample ratio"));
            if (!node.sample_offset.empty())
                select += fmt::format(" OFFSET {}", checkedText(ratio_parser, node.sample_offset, node, "the sample offset"));
        }
        if (!node.condition.empty())
            select += fmt::format(" WHERE {}", checkedExpression(node.condition, node, "the filter"));

        auto plan = planSelect(index, select, {}, Context::createCopy(context));
        optimizeRead(plan);
        if (node.read_mode != PlanDocument::ReadMode::Single)
            splitReadBetweenTasks(plan, index);
        return plan;
    }

    void optimizeRead(QueryPlan & plan) const
    {
        QueryPlanOptimizationSettings settings(context);
        settings.make_distributed_plan = false;
        /// The sets of the plan are filled after the whole plan is made.
        settings.build_sets = false;
        /// These make other operators than the ones of the document, or steps that cannot be sent to another server.
        settings.optimize_projection = false;
        settings.optimize_lazy_materialization = false;
        settings.optimize_lazy_final = false;
        settings.enable_parallel_replicas = false;
        /// The runtime filters of the joins above the read can go to `PREWHERE` too, so it is chosen after they are added.
        settings.optimize_prewhere = false;
        /// A direct read from a text index cannot be sent to another server.
        if (is_distributed)
            settings.direct_read_from_text_index = false;
        plan.optimize(settings);
    }

    void splitReadBetweenTasks(QueryPlan & plan, size_t index)
    {
        const auto & node = document.nodes[index];
        const bool is_replicated = node.read_mode == PlanDocument::ReadMode::Replicated;

        auto * plan_node = plan.getRootNode();
        while (plan_node->children.size() == 1)
            plan_node = plan_node->children.front();
        auto * read = typeid_cast<ReadFromMergeTree *>(plan_node->step.get());

        /// A replicated read has one bucket with all marks, so that each task reads the same parts.
        const size_t buckets = is_replicated ? 1 : cluster_nodes;
        if (read && read->setupDistributedReadBuckets(buckets, ReadFromMergeTree::max_distributed_read_buckets) == buckets)
        {
            /// A plan runs a replicated read in each task of the join above it. Until then it counts as one task.
            tasks_of_node[index] = is_replicated ? 1 : cluster_nodes;
            return;
        }

        /// Only marks can be split, so without marks an exchange after the read gives the rows to the tasks.
        const bool has_no_marks = plan_node->step->getName() == "ReadNothing"
            || (read && read->getAnalyzedResult() && read->getAnalyzedResult()->parts_with_ranges.empty());
        if (!has_no_marks)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the read node '{}' has the mode '{}', but the server cannot read this table in that way. "
                "Use a read without a mode and an exchange after it", node.id, is_replicated ? "replicated" : "parallel");

        const auto header = plan.getCurrentHeader();
        if (is_replicated)
            plan.addStep(std::make_unique<BroadcastExchangeStep>(header, cluster_nodes));
        else
            plan.addStep(std::make_unique<ScatterExchangeStep>(header, Names{}, cluster_nodes));
        tasks_of_node[index] = cluster_nodes;
    }

    /// The columns that the node returns: all columns of its inputs, or the ones that it names.
    [[nodiscard]] Names outputColumns(const Node & node, const Names & input_columns) const
    {
        if (node.columns.empty())
            return input_columns;
        for (const auto & column : node.columns)
            if (std::ranges::find(input_columns, column) == input_columns.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: '{}' in the field 'columns' of the node '{}' is not a column of its input. The input has: {}",
                    column, node.id, fmt::join(input_columns, ", "));
        return node.columns;
    }

    /// The names that the condition of a `read` node or of a `filter` node gives to its expressions, as in
    /// `(rand() AS r) % 2 = 0`. The node can return these values as columns.
    [[nodiscard]] Names namesInCondition(const Node & node) const
    {
        Names result;
        if ((node.kind == NodeKind::Read || node.kind == NodeKind::Filter) && !node.condition.empty())
        {
            ParserExpression parser;
            collectAliases(parsedText(parser, node.condition, node, "the condition"), result);
        }
        return result;
    }

    QueryPlan importFilter(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importInput(index);
        auto known_columns = input.getCurrentHeader()->getNames();
        if (!node.columns.empty())
            std::ranges::copy(namesInCondition(node), std::back_inserter(known_columns));
        const auto select = fmt::format("SELECT {} FROM {} WHERE {}",
            backQuotedColumns(outputColumns(node, known_columns)), inputTableName(0),
            checkedExpression(node.condition, node, "the condition"));
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    QueryPlan importProject(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importInput(index);
        const auto columns = node.columns.empty()
            ? String(SELECT_LIST_WITHOUT_COLUMNS)
            : commaSeparated(checkedExpressionsWithAliases(node.columns, node, "a column"));
        const auto select = fmt::format("SELECT {} FROM {}", columns, inputTableName(0));
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    QueryPlan importJoin(size_t index)
    {
        const auto & node = document.nodes[index];

        static const NameSet kinds{"inner", "left", "right", "full", "cross"};
        static const NameSet strictnesses{"all", "any", "semi", "anti", "asof"};
        if (!kinds.contains(node.join_kind))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: unknown kind '{}' of the join node '{}', expected one of: inner, left, right, full, cross",
                node.join_kind, node.id);
        const bool is_cross = node.join_kind == "cross";
        if (is_cross && node.join_strictness != "all")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the cross join node '{}' cannot have a strictness", node.id);
        if (!strictnesses.contains(node.join_strictness))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: unknown strictness '{}' of the join node '{}', expected one of: all, any, semi, anti, asof",
                node.join_strictness, node.id);
        const bool returns_rows_of_one_side = node.join_strictness == "semi" || node.join_strictness == "anti";
        if (returns_rows_of_one_side && node.join_kind != "left" && node.join_kind != "right")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' with the strictness '{}' must have the kind left or right",
                node.id, node.join_strictness);

        const auto set_operation = setOperationOfJoin(node);

        join_path.push_back(JoinInput{.join = index, .input = 0});
        auto left = importNode(node.inputs[0]);
        join_path.back().input = 1;
        auto right = importNode(node.inputs[1]);
        join_path.pop_back();
        /// An input that is in one task runs in each task of the other input.
        tasks_of_node[index] = std::max(tasks_of_node[node.inputs[0]], tasks_of_node[node.inputs[1]]);

        useOneHashTypeForJoinKeys(left, right);

        const auto left_names = left.getCurrentHeader()->getNames();
        const auto right_names = right.getCurrentHeader()->getNames();
        const NameSet left_name_set(left_names.begin(), left_names.end());
        for (const auto & name : right_names)
            if (left_name_set.contains(name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: both inputs of the join node '{}' have a column '{}'. "
                    "Give one of them another name in a `project` node",
                    node.id, name);

        /// A join returns the columns of both inputs. A semi join returns rows of one side, and the columns of the
        /// other side have the values of one of the rows with a match. An anti join has default values in them.
        Names input_names = left_names;
        input_names.insert(input_names.end(), right_names.begin(), right_names.end());

        String join_keywords = Poco::toUpper(node.join_kind);
        if (!is_cross)
            join_keywords += " " + Poco::toUpper(node.join_strictness);

        auto select = fmt::format("SELECT {} FROM {} {} JOIN {}",
            backQuotedColumns(outputColumns(node, input_names)), inputTableName(0), join_keywords, inputTableName(1));
        if (!is_cross)
            select += fmt::format(" ON {}", checkedExpression(node.condition, node, "the `on` expression"));

        auto node_context = Context::createCopy(context);
        /// The document names the strictness. With this setting an `any` join would become another join.
        node_context->setSetting("any_join_distinct_right_table_keys", false);
        /// A column that has `NULL` in the rows without a match is `Nullable` in the input of the join already.
        node_context->setSetting("join_use_nulls", false);
        if (!node.join_algorithm.empty())
            node_context->setSetting("join_algorithm", node.join_algorithm);
        if (set_operation != JoinSetOperation::None)
            node_context->setSetting("allow_dynamic_type_in_join_keys", true);

        auto plan = planSelect(index, select, makeInputs(std::move(left), std::move(right)), node_context);
        if (joins_that_wait_for_saved_rows.contains(index))
            readRightInputToTheEndFirst(plan, node);
        if (set_operation != JoinSetOperation::None)
            markSetOperation(findJoinStep(plan, node), set_operation, node, left_names.size(), right_names.size());
        if (!node.join_algorithm.empty())
            keepStatedAlgorithm(findJoinStep(plan, node));
        if (node.runtime_filters_at && node.runtime_filters_at->empty())
            findJoinStep(plan, node).setRuntimeFilterDeclined();
        else if (node.runtime_filters_at)
            joins_with_stated_filters.emplace(&findJoinStep(plan, node), index);
        return plan;
    }

    static JoinSetOperation setOperationOfJoin(const Node & node)
    {
        const auto & name = node.join_set_operation;
        if (name.empty())
            return JoinSetOperation::None;
        if (name != "intersect" && name != "except")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: unknown set operation '{}' of the join node '{}', expected one of: intersect, except", name, node.id);

        const bool is_intersect = name == "intersect";
        const bool can_execute = is_intersect
            ? node.join_kind == "inner" && node.join_strictness == "any"
            : node.join_strictness == "anti";
        if (!can_execute)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' with the set operation '{}' must have {}", node.id, name,
                is_intersect ? "the kind inner and the strictness any" : "the strictness anti");
        if (!node.join_algorithm.empty() && node.join_algorithm != "hash")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' has a set operation, so its algorithm can only be hash, and not '{}'",
                node.id, node.join_algorithm);
        return is_intersect ? JoinSetOperation::IntersectDistinct : JoinSetOperation::ExceptDistinct;
    }

    struct SetOperationKey
    {
        const ActionsDAG::Node * left = nullptr;
        const ActionsDAG::Node * right = nullptr;
    };

    /// The two columns that a condition such as `x <=> y` compares, or nothing for another condition.
    static std::optional<SetOperationKey> tryGetSetOperationKey(const JoinActionRef & condition)
    {
        const auto [comparison, first, second] = condition.asBinaryPredicate();
        if (comparison != JoinConditionOperator::NullSafeEquals)
            return {};
        const auto & left = first.fromLeft() ? first : second;
        const auto & right = first.fromLeft() ? second : first;
        if (!left.fromLeft() || !right.fromRight())
            return {};
        return SetOperationKey{.left = left.getNode()->getWithoutAlias(), .right = right.getNode()->getWithoutAlias()};
    }

    /// The result of such a join is a set of whole rows, so its condition must compare each column of the two inputs.
    static void markSetOperation(
        JoinStepLogical & join, JoinSetOperation set_operation, const Node & node, size_t left_columns, size_t right_columns)
    {
        auto & join_operator = join.getJoinOperator();
        SetWithMemoryTracking<const ActionsDAG::Node *> compared_left;
        SetWithMemoryTracking<const ActionsDAG::Node *> compared_right;
        for (const auto & condition : join_operator.expression)
        {
            if (const auto key = tryGetSetOperationKey(condition))
            {
                compared_left.insert(key->left);
                compared_right.insert(key->right);
            }
        }

        const size_t conditions = join_operator.expression.size();
        if (!join_operator.residual_filter.empty() || conditions != left_columns || conditions != right_columns
            || compared_left.size() != conditions || compared_right.size() != conditions)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the `on` expression of the join node '{}' with the set operation '{}' must compare each column of the "
                "first input with one column of the second input by `<=>`, and have no other conditions",
                node.id, node.join_set_operation);
        join_operator.set_operation = set_operation;
    }

    /// The set operation of the join below, when each of its rows comes to the root of `plan` with all columns of the set
    /// operation. Rows that the join made different are then still different.
    static JoinSetOperation setOperationWithWholeRows(const QueryPlan & plan)
    {
        const auto * plan_node = plan.getRootNode();
        const auto names = plan_node->step->getOutputHeader()->getNames();
        NameSet columns(names.begin(), names.end());
        while (true)
        {
            const auto * expression = typeid_cast<const ExpressionStep *>(plan_node->step.get());
            const auto * filter = typeid_cast<const FilterStep *>(plan_node->step.get());
            if (!expression && !filter)
                break;
            const auto & actions = expression ? expression->getExpression() : filter->getExpression();
            if (actions.hasArrayJoin())
                return JoinSetOperation::None;
            columns = columnsOfInputWithSameValues(actions, columns);
            plan_node = plan_node->children.front();
        }

        const auto * join = typeid_cast<const JoinStepLogical *>(plan_node->step.get());
        if (!join || join->getJoinOperator().set_operation == JoinSetOperation::None)
            return JoinSetOperation::None;

        SetWithMemoryTracking<const ActionsDAG::Node *> values;
        for (const auto * output : join->getActionsDAG().getOutputs())
            if (columns.contains(output->result_name))
                values.insert(output->getWithoutAlias());

        const auto & join_operator = join->getJoinOperator();
        const bool is_intersect = join_operator.set_operation == JoinSetOperation::IntersectDistinct;
        const bool returns_rows_of_left = is_intersect || join_operator.kind == JoinKind::Left;
        const bool returns_rows_of_right = is_intersect || join_operator.kind == JoinKind::Right;
        for (const auto & condition : join_operator.expression)
        {
            const auto key = tryGetSetOperationKey(condition);
            const bool has_value = key
                && ((returns_rows_of_left && values.contains(key->left)) || (returns_rows_of_right && values.contains(key->right)));
            if (!has_value)
                return JoinSetOperation::None;
        }
        return join_operator.set_operation;
    }

    /// The input columns whose values the expression returns without a change in one of `columns`.
    static NameSet columnsOfInputWithSameValues(const ActionsDAG & expression, const NameSet & columns)
    {
        NameSet result;
        for (const auto & column : columns)
        {
            const auto * output = expression.tryFindInOutputs(column);
            if (!output)
                result.insert(column);
            else if (const auto * value = output->getWithoutAlias(); value->type == ActionsDAG::ActionType::INPUT)
                result.insert(value->result_name);
        }
        return result;
    }

    /// A runtime filter removes the algorithms that do not read the right input to the end first. Without this the join could
    /// run with another algorithm than the document states, and find other matches for `NaN`.
    static void keepStatedAlgorithm(JoinStepLogical & join)
    {
        /// The server takes the first algorithm of the list that can run the join. `direct` needs a table with a key-value
        /// engine, which a document cannot have there, and `tryAddJoinRuntimeFilter` checks `inequality` on its own.
        const auto & algorithms = join.getJoinSettings().join_algorithms;
        const auto first = std::ranges::find_if(algorithms, [](JoinAlgorithm algorithm)
        {
            return algorithm != JoinAlgorithm::DIRECT && algorithm != JoinAlgorithm::INEQUALITY;
        });
        const bool is_hash_join = first == algorithms.end() || *first == JoinAlgorithm::HASH || *first == JoinAlgorithm::GRACE_HASH;
        if (!is_hash_join)
            join.setRuntimeFilterDeclined();
    }

    /// The exchanges that split the rows of the tasks of `plan_node` by keys. When another join is below, both of its
    /// inputs can have such an exchange, and the rows of the join are split by both.
    static void collectExchangesWithKeys(QueryPlan::Node & plan_node, VectorWithMemoryTracking<QueryPlan::Node *> & exchanges)
    {
        checkStackSize();
        if (dynamic_cast<const LogicalExchangeStep *>(plan_node.step.get()))
        {
            if (!keysOfExchange(*plan_node.step).empty())
                exchanges.push_back(&plan_node);
            return;
        }
        for (auto * child : plan_node.children)
            collectExchangesWithKeys(*child, exchanges);
    }

    static Names keysOfExchange(const IQueryPlanStep & step)
    {
        if (const auto * shuffle = typeid_cast<const ShuffleExchangeStep *>(&step))
            return shuffle->getKeys();
        if (const auto * scatter = typeid_cast<const ScatterExchangeStep *>(&step))
            return scatter->getKeys();
        return {};
    }

    /// The types of the values that the exchange hashes.
    static DataTypes hashTypesOfExchange(const IQueryPlanStep & step)
    {
        const auto * shuffle = typeid_cast<const ShuffleExchangeStep *>(&step);
        const auto & cast_types = shuffle ? shuffle->getHashCastTypes() : typeid_cast<const ScatterExchangeStep &>(step).getHashCastTypes();
        if (!cast_types.empty())
            return cast_types;

        DataTypes types;
        for (const auto & key : keysOfExchange(step))
            types.push_back(step.getInputHeaders().front()->getByName(key).type);
        return types;
    }

    static void setHashTypes(QueryPlan::Node & exchange, const DataTypes & types)
    {
        const auto & header = exchange.step->getInputHeaders().front();
        const auto keys = keysOfExchange(*exchange.step);
        const String description(exchange.step->getStepDescription());
        if (const auto * shuffle = typeid_cast<const ShuffleExchangeStep *>(exchange.step.get()))
            exchange.step = std::make_unique<ShuffleExchangeStep>(
                header, keys, shuffle->getSourceBucketCount(), shuffle->getResultBucketCount(), types);
        else
            exchange.step = std::make_unique<ScatterExchangeStep>(
                header, keys, typeid_cast<const ScatterExchangeStep &>(*exchange.step).getResultBucketCount(), types);
        exchange.step->setStepDescription(description, 200);
    }

    /// Equal values of two types, such as `UInt32` and `UInt64`, can have different hashes. When the exchanges that split
    /// the rows of a join hash the values of different types, all of them get the common type. This only takes the keys by
    /// their position: `findWrongExchangePlacement` checks that they are the keys of the join.
    static void useOneHashTypeForJoinKeys(QueryPlan & left, QueryPlan & right)
    {
        VectorWithMemoryTracking<QueryPlan::Node *> exchanges;
        collectExchangesWithKeys(*left.getRootNode(), exchanges);
        collectExchangesWithKeys(*right.getRootNode(), exchanges);
        if (exchanges.size() < 2)
            return;

        VectorWithMemoryTracking<DataTypes> types_of_keys(keysOfExchange(*exchanges.front()->step).size());
        for (const auto * exchange : exchanges)
        {
            const auto types = hashTypesOfExchange(*exchange->step);
            if (types.size() != types_of_keys.size())
                return;
            for (size_t position = 0; position < types.size(); ++position)
                types_of_keys[position].push_back(types[position]);
        }

        bool has_different_types = false;
        DataTypes common_types;
        for (const auto & types : types_of_keys)
        {
            has_different_types |= !std::ranges::all_of(types, [&](const auto & type) { return type->equals(*types.front()); });
            common_types.push_back(tryGetLeastSupertype(types));
            if (!common_types.back())
                return;
        }
        if (!has_different_types)
            return;
        for (auto * exchange : exchanges)
            setHashTypes(*exchange, common_types);
    }

    /// The `partial` node of the `final` node at `final_index`. Only exchanges can be between them.
    [[nodiscard]] size_t findPartialNode(size_t final_index) const
    {
        const auto & final_node = document.nodes[final_index];
        const size_t index = positionBelowExchanges(final_node.inputs.front());

        const auto & partial_node = document.nodes[index];
        if (partial_node.kind != final_node.kind || partial_node.phase != Phase::Partial)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' has the phase 'final', so it must have a node of the same kind with the phase "
                "'partial' below it, with only exchange nodes between them. The node '{}' is there", final_node.id, partial_node.id);
        return index;
    }

    /// The rows of a `partial` node are not the result of its operator, so only the `final` node can use them.
    void checkHasFinalNode(size_t partial_index) const
    {
        const auto & partial_node = document.nodes[partial_index];
        size_t index = partial_index;
        bool is_final = false;
        while (consumer_of_node[index] && uses_as_input[index] == 1)
        {
            index = *consumer_of_node[index];
            const auto & consumer = document.nodes[index];
            is_final = consumer.kind == partial_node.kind && consumer.phase == Phase::Final;
            if (is_final || consumer.kind != NodeKind::Exchange)
                break;
        }
        if (!is_final)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' has the phase 'partial', so it must have a node of the same kind with the phase "
                "'final' above it, with only exchange nodes between them", partial_node.id);
    }

    QueryPlan importAggregate(size_t index)
    {
        const auto & node = document.nodes[index];
        const bool is_partial = node.phase == Phase::Partial;
        if (is_partial)
            checkHasFinalNode(index);

        const auto keys = checkedExpressions(node.keys, node, "a key");
        const auto aggregates = checkedExpressionsWithAliases(node.aggregates, node, "an aggregate");
        auto input = importInput(index);

        Names select_list = keys;
        select_list.insert(select_list.end(), aggregates.begin(), aggregates.end());
        String select = fmt::format("SELECT {} FROM {}", commaSeparated(select_list), inputTableName(0));
        if (!node.grouping_sets.empty())
            select += fmt::format(" GROUP BY GROUPING SETS ({})", groupingSetsText(node, keys));
        else if (!keys.empty())
            select += fmt::format(" GROUP BY {}", commaSeparated(keys));
        if (!node.grouping.empty())
            select += node.grouping == "rollup" ? " WITH ROLLUP" : " WITH CUBE";

        /// The node says if a key that a row of a subtotal does not group by is `NULL`, so the session does not.
        auto node_context = Context::createCopy(context);
        node_context->setSetting("group_by_use_nulls", node.use_nulls);

        /// Each task would count only its own groups.
        if (is_partial && tasks_of_node[index] > 1 && context->getSettingsRef()[Setting::max_rows_to_group_by])
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the aggregate node '{}' has the phase 'partial' and runs in {} tasks. The setting `max_rows_to_group_by` "
                "limits the groups of all tasks, so it needs an aggregation in one task", node.id, tasks_of_node[index]);

        auto plan = planSelect(index, select, makeInputs(std::move(input)), node_context);
        if (is_partial)
            takeRestOfAggregation(plan, index, keys);
        return plan;
    }

    /// Whether an exchange between the `partial` node and its `final` node splits the rows by keys.
    [[nodiscard]] bool splitsRowsBetweenPhases(size_t partial_index) const
    {
        for (size_t index = *consumer_of_node[partial_index]; document.nodes[index].kind == NodeKind::Exchange; index = *consumer_of_node[index])
            if (!document.nodes[index].keys.empty())
                return true;
        return false;
    }

    /// Leaves the steps of `plan` up to the aggregation, which then returns its states. The steps above it are for the
    /// `final` node, with a step that merges the states.
    void takeRestOfAggregation(QueryPlan & plan, size_t index, const Names & checked_keys)
    {
        const auto & node = document.nodes[index];
        VectorWithMemoryTracking<QueryPlan::Node *> nodes_above;
        auto * plan_node = plan.getRootNode();
        while (!typeid_cast<const AggregatingStep *>(plan_node->step.get()))
        {
            if (plan_node->children.size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan of the aggregate node '{}' has no aggregation step", node.id);
            nodes_above.push_back(plan_node);
            plan_node = plan_node->children.front();
        }

        auto & aggregating = typeid_cast<AggregatingStep &>(*plan_node->step);
        auto & rest = rest_of_aggregation[index];
        rest.name_of_key = planNamesOfAggregationKeys(node, checked_keys, aggregating);

        /// With `ROLLUP` or `CUBE` the aggregation already returns states, and the step of the subtotals merges them.
        const bool has_step_of_subtotals = !node.grouping.empty();
        if (!has_step_of_subtotals)
        {
            /// A merge by one bucket at a time needs the buckets of each input in their order. A task that gets a part of the
            /// groups from each of the other tasks does not get them so.
            const bool can_merge_by_bucket = !splitsRowsBetweenPhases(index)
                && QueryPlanOptimizationSettings(context).distributed_aggregation_memory_efficient;
            auto [partial, merge] = QueryPlanOptimizations::splitAggregation(aggregating, can_merge_by_bucket);
            plan_node->step = std::move(partial);
            rest.steps.push_back(std::move(merge));
        }
        for (auto * node_above : nodes_above | std::views::reverse)
            rest.steps.push_back(std::move(node_above->step));
        plan.replaceRootNode(plan_node);
    }

    QueryPlan importFinalAggregate(size_t index)
    {
        const size_t partial_index = findPartialNode(index);
        auto plan = importInput(index);
        for (auto & step : rest_of_aggregation.at(partial_index).steps)
            plan.addStep(std::move(step));
        return plan;
    }

    /// The names that the aggregation step of the plan has for the keys of the aggregate node. A key of the document
    /// is found by its text as the document has it, and by its text after the check.
    static MapWithMemoryTracking<String, String> planNamesOfAggregationKeys(
        const Node & node, const Names & checked_keys, const AggregatingStep & aggregating)
    {
        const auto & step_keys = aggregating.getParams().keys;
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

    /// The order by columns of the input. An expression is made in a `project` node, and the order then has its name.
    [[nodiscard]] SortDescription orderOfColumns(const Node & node, const Block & input_header) const
    {
        SortDescription order;
        for (const auto & text : checkedSortElements(node))
        {
            ParserOrderByElement parser;
            const auto ast = parsedText(parser, text, node, "a sort element");
            const auto & element = ast->as<ASTOrderByElement &>();
            const auto * column = element.children.front()->as<ASTIdentifier>();
            if (!column)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the sort element '{}' of the node '{}' is not a column. Make the expression in a `project` "
                    "node below", text, node.id);
            checkAreColumnsOfInput({column->name()}, node, "by", input_header);

            std::shared_ptr<Collator> collator;
            if (const auto collation = element.getCollation())
                collator = std::make_shared<Collator>(collation->as<ASTLiteral &>().value.safeGet<String>());
            order.emplace_back(column->name(), element.direction, element.nulls_direction, collator);
        }
        return order;
    }

    QueryPlan importSort(size_t index)
    {
        const auto & node = document.nodes[index];
        const bool is_partial = node.phase == Phase::Partial;
        if (is_partial)
            checkHasFinalNode(index);

        auto plan = importInput(index);
        const auto header = plan.getCurrentHeader();
        const auto order = orderOfColumns(node, *header);
        /// The step keeps all rows for `0`, also when the sum is not a `UInt64`: otherwise it would drop rows of the result.
        const bool has_last_row = node.limit && *node.limit <= std::numeric_limits<UInt64>::max() - node.offset;
        const UInt64 rows_to_keep = has_last_row ? *node.limit + node.offset : 0;
        const SortingStep::Settings settings(context->getSettingsRef());

        std::unique_ptr<SortingStep> step;
        if (node.keys.empty())
            step = std::make_unique<SortingStep>(header, order, rows_to_keep, settings);
        else
            step = std::make_unique<SortingStep>(header, order, partitionsOfSort(node, order, *header), /*limit_=*/ 0, settings);
        if (is_partial)
            step->setPartialTopN();
        if (isSortOfWindow(index))
            step->setWindowSorting();
        step->setStepDescription(node.id, 200);
        plan.addStep(std::move(step));

        if (node.limit)
            plan.addStep(std::make_unique<LimitStep>(header, *node.limit, node.offset));
        return plan;
    }

    /// Selects the first rows of all tasks from the first rows of each task, which a gather has merged in their order.
    QueryPlan importFinalSort(size_t index)
    {
        const auto & partial_node = document.nodes[findPartialNode(index)];
        auto plan = importInput(index);
        /// An exchange between the two nodes, such as a `scatter`, can mix the sorted rows.
        checkOrderOfInput(
            *plan.getRootNode(), orderOfColumns(partial_node, *plan.getCurrentHeader()), nullptr, document.nodes[index],
            "in the order of its partial node");
        plan.addStep(std::make_unique<LimitStep>(plan.getCurrentHeader(), *partial_node.limit, /*offset_=*/ 0));
        return plan;
    }

    static SortDescription partitionsOfSort(const Node & node, const SortDescription & order, const Block & header)
    {
        SortDescription partition_by;
        for (size_t position = 0; position < node.keys.size(); ++position)
        {
            if (position >= order.size() || order[position].column_name != node.keys[position])
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the columns of 'partition_by' of the sort node '{}' must be the first columns of 'by', "
                    "in the same order", node.id);

            /// The hash of such a type can be different for two values that are equal, e.g. `-0.` and `0.`, so the
            /// rows of one group would go to more than one thread.
            const auto & type = header.getByName(node.keys[position]).type;
            if (QueryPlanOptimizations::keyTypeBreaksHashSharding(*type))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the column '{}' of 'partition_by' of the sort node '{}' has the type {}, by which the "
                    "rows cannot be given to threads", node.keys[position], node.id, type->getName());
            partition_by.push_back(order[position]);
        }
        return partition_by;
    }

    /// Whether a node keeps the order of the rows of its input.
    static bool keepsOrderOfInput(const Node & node)
    {
        switch (node.kind)
        {
            case NodeKind::Filter:
            case NodeKind::Project:
            case NodeKind::ArrayJoin:
            case NodeKind::Distinct:
            case NodeKind::Window:
            case NodeKind::Limit:
            case NodeKind::LimitBy:
            case NodeKind::Fill:
                return true;
            case NodeKind::Exchange:
                return !node.sort_by.empty();
            default:
                return false;
        }
    }

    /// Whether the sort node gives its order to a `window` node. The server reads a table in the order of such a sort
    /// with the rules that it has for windows.
    [[nodiscard]] bool isSortOfWindow(size_t sort_index) const
    {
        for (auto consumer = consumer_of_node[sort_index]; consumer; consumer = consumer_of_node[*consumer])
        {
            const auto & node = document.nodes[*consumer];
            if (node.kind == NodeKind::Window)
                return true;
            if (!keepsOrderOfInput(node))
                return false;
        }
        return false;
    }

    /// Whether a node above uses the order in which the node at `index` returns its rows. The result of the document
    /// also uses it: the user gets the rows in this order.
    [[nodiscard]] bool isOrderUsedAbove(size_t index) const
    {
        for (auto consumer = consumer_of_node[index]; consumer; consumer = consumer_of_node[*consumer])
        {
            const auto & node = document.nodes[*consumer];
            const bool uses_order = node.kind == NodeKind::Window || node.kind == NodeKind::Fill || node.kind == NodeKind::Limit
                || node.kind == NodeKind::LimitBy || (node.kind == NodeKind::Exchange && !node.sort_by.empty());
            if (uses_order)
                return true;
            if (!keepsOrderOfInput(node))
                return false;
        }
        return true;
    }

    /// Whether the step returns only rows of its input, and each column of the input unchanged under its name.
    static bool keepsValuesOfColumns(const IQueryPlanStep & step)
    {
        return typeid_cast<const LimitStep *>(&step) || typeid_cast<const OffsetStep *>(&step) || typeid_cast<const LimitByStep *>(&step)
            || typeid_cast<const DistinctStep *>(&step) || typeid_cast<const WindowStep *>(&step)
            || typeid_cast<const GatherExchangeStep *>(&step);
    }

    /// Gives the columns of `order` the names that they have in the input of the step. Returns false when the step
    /// calculates one of them.
    static bool renameToInputOfStep(SortDescription & order, const IQueryPlanStep & step)
    {
        const ActionsDAG * actions = nullptr;
        if (const auto * expression_step = typeid_cast<const ExpressionStep *>(&step))
            actions = &expression_step->getExpression();
        else if (const auto * filter_step = typeid_cast<const FilterStep *>(&step))
            actions = &filter_step->getExpression();
        else
            return keepsValuesOfColumns(step);

        for (auto & element : order)
        {
            const auto * column = actions->tryFindInOutputs(element.column_name);
            while (column && column->type == ActionsDAG::ActionType::ALIAS)
                column = column->children.front();
            if (!column || column->type != ActionsDAG::ActionType::INPUT)
                return false;
            element.column_name = column->result_name;
        }
        return true;
    }

    /// `property` is the one of the rows of `input`. It has one name for each sort column, but a `project` node can return
    /// the column under more names. So this also looks for `order` below the steps that only rename columns.
    static bool isSortedBy(QueryPlan::Node & input, const QueryPlanOptimizations::SortingProperty & property, SortDescription order)
    {
        if (property.sort_description.hasPrefix(order))
            return true;
        /// Otherwise a step above the sort lost a part of the order.
        if (property.sort_description.size() < order.size())
            return false;

        auto * plan_node = &input;
        while (plan_node->children.size() == 1 && renameToInputOfStep(order, *plan_node->step))
        {
            plan_node = plan_node->children.front();
            if (QueryPlanOptimizations::getSortingProperty(*plan_node).sort_description.hasPrefix(order))
                return true;
        }
        return false;
    }

    /// The rows of `input` must come sorted by `order`: in one stream, or, with `partition_columns`, with all rows
    /// of a group of these columns in one stream. The answer comes from the rules that the optimizer has for the
    /// plan of a query, so that the importer has no rules of its own about the order of rows.
    void checkOrderOfInput(
        QueryPlan::Node & input, const SortDescription & order, const Names * partition_columns, const Node & node,
        std::string_view needed_order, bool merges_streams = false) const
    {
        using Scope = QueryPlanOptimizations::SortingProperty::SortScope;
        const auto property = QueryPlanOptimizations::getSortingProperty(input);
        const bool is_sorted = isSortedBy(input, property, order);
        const bool is_one_stream = property.sort_scope == Scope::Global;
        const bool keeps_groups_together = is_one_stream || merges_streams
            || (partition_columns && QueryPlanOptimizations::hasWholeGroupsInEachStream(input, *partition_columns));
        if (is_sorted && keeps_groups_together)
            return;

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the node '{}' needs the rows of its input '{}' {}. The server cannot show that the rows "
            "come so: {}. A `sort` node below the node gives the order",
            node.id, document.nodes[node.inputs.front()].id, needed_order,
            is_sorted ? "they can be in more than one stream" : "it does not find this order for them");
    }

    static bool isSortedInOneStream(const QueryPlanOptimizations::SortingProperty & property)
    {
        return property.sort_scope == QueryPlanOptimizations::SortingProperty::SortScope::Global && !property.sort_description.empty();
    }

    /// `DISTINCT` by all columns of the input. The two steps of the plan are the same as the planner makes for
    /// `SELECT DISTINCT`: the first removes a part of the equal rows in each stream, the second removes the rest.
    /// A `partial` node is only the first of them. Above a join with a set operation the planner makes only the second step.
    QueryPlan importDistinct(size_t index)
    {
        auto plan = importInput(index);
        const auto & header = plan.getCurrentHeader();
        const DistinctStep::Settings settings(context->getSettingsRef());
        const bool is_partial = document.nodes[index].phase == Phase::Partial;
        const auto set_operation = is_partial ? JoinSetOperation::None : setOperationWithWholeRows(plan);

        if (set_operation == JoinSetOperation::None)
        {
            auto preliminary = std::make_unique<DistinctStep>(header, settings, /*limit_hint_=*/ 0, header->getNames(), /*pre_distinct_=*/ true);
            preliminary->setStepDescription("Preliminary DISTINCT");
            plan.addStep(std::move(preliminary));
            if (is_partial)
                return plan;
        }

        auto step = std::make_unique<DistinctStep>(header, settings, /*limit_hint_=*/ 0, header->getNames(), /*pre_distinct_=*/ false);
        step->setStepDescription("DISTINCT");
        if (set_operation == JoinSetOperation::IntersectDistinct)
            step->skipDeduplication();
        else if (set_operation == JoinSetOperation::ExceptDistinct)
            step->markDeduplicatesExceptJoin();
        /// After it saved rows on disk, the step puts them in the order of its input again.
        if (isOrderUsedAbove(index) && isSortedInOneStream(QueryPlanOptimizations::getSortingProperty(*plan.getRootNode())))
            step->preserveInputOrder();
        plan.addStep(std::move(step));
        return plan;
    }

    /// The first step of the type `Step` from the root of `plan` down, before the plans of the inputs of the node.
    template <typename Step>
    static QueryPlan::Node & findStepOfNode(QueryPlan & plan, const Node & node)
    {
        auto * plan_node = plan.getRootNode();
        while (!typeid_cast<const Step *>(plan_node->step.get()))
        {
            const bool is_step_of_expressions
                = typeid_cast<const ExpressionStep *>(plan_node->step.get()) || typeid_cast<const FilterStep *>(plan_node->step.get());
            if (!is_step_of_expressions || plan_node->children.size() != 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the planner made no step of this kind for the node '{}'. A `fill` node needs `WITH FILL` in "
                    "an element of 'by'", node.id);
            plan_node = plan_node->children.front();
        }
        return *plan_node;
    }

    /// The planner puts a sort below a step that needs an order, because it does not know the order of its input. In
    /// a document the order comes from the nodes below, so the plan of the node does not have that sort.
    static void removeSortBelow(QueryPlan::Node & plan_node, const Node & node)
    {
        auto * sort = plan_node.children.size() == 1 ? plan_node.children.front() : nullptr;
        if (!sort || !typeid_cast<const SortingStep *>(sort->step.get()))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan of the node '{}' has no sort below the step '{}'",
                node.id, plan_node.step->getName());
        plan_node.children.front() = sort->children.at(0);
    }

    /// The node returns the columns of its input and one column for each function. The planner makes the window step
    /// and a sort for it, and the sort goes away: the order of the rows is the one of the nodes below.
    QueryPlan importWindow(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importInput(index);

        Names select_list;
        for (const auto & column : input.getCurrentHeader()->getNames())
            select_list.push_back(backQuote(column));
        const auto functions = checkedWindowFunctions(node, checkedWindowDefinition(node), *input.getCurrentHeader());
        select_list.insert(select_list.end(), functions.begin(), functions.end());

        /// With this setting the window step gives its rows to all threads in turn, and they lose their order.
        const bool can_lose_order = tasks_of_node[index] == 1 && !isOrderUsedAbove(index);
        auto node_context = Context::createCopy(context);
        if (!can_lose_order)
            node_context->setSetting("query_plan_enable_multithreading_after_window_functions", false);

        const auto select = fmt::format("SELECT {} FROM {}", commaSeparated(select_list), inputTableName(0));
        auto plan = planSelect(index, select, makeInputs(std::move(input)), node_context);

        /// A window without partition keys and without an order takes the rows as they come, and the planner makes no
        /// sort for it.
        auto & window_node = findStepOfNode<WindowStep>(plan, node);
        const auto & window = typeid_cast<const WindowStep &>(*window_node.step).getWindowDescription();
        if (window.full_sort_description.empty())
            return plan;

        removeSortBelow(window_node, node);
        Names partition_columns;
        for (const auto & element : window.partition_by)
            partition_columns.push_back(element.column_name);
        checkOrderOfInput(
            *window_node.children.front(), window.full_sort_description, &partition_columns, node,
            "sorted by its partition keys and then by its order elements, with all rows of a partition in one stream");
        return plan;
    }

    /// The planner makes the sort of `ORDER BY` and the step that adds the rows from the elements of the node.
    QueryPlan importFill(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importInput(index);

        const String select = fmt::format("SELECT {} FROM {} ORDER BY {}",
            backQuotedColumns(input.getCurrentHeader()->getNames()), inputTableName(0), commaSeparated(checkedSortElements(node)));
        auto plan = planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));

        auto & filling_node = findStepOfNode<FillingStep>(plan, node);
        removeSortBelow(filling_node, node);
        const auto & filling = typeid_cast<const FillingStep &>(*filling_node.step);
        checkOrderOfInput(
            *filling_node.children.front(), filling.getSortDescription(), nullptr, node, "in the order of 'by', in one stream");
        return plan;
    }

    QueryPlan importLimit(size_t index)
    {
        const auto & node = document.nodes[index];
        auto plan = importInput(index);
        const auto header = plan.getCurrentHeader();
        if (!node.limit)
        {
            plan.addStep(std::make_unique<OffsetStep>(header, node.offset));
            return plan;
        }

        const bool with_ties = !node.sort_by.empty();
        SortDescription order;
        if (with_ties)
        {
            order = orderOfColumns(node, *header);
            checkOrderOfInput(*plan.getRootNode(), order, nullptr, node, "in the order of 'with_ties', in one stream");
        }
        plan.addStep(std::make_unique<LimitStep>(
            header, *node.limit, node.offset, /*always_read_till_end_=*/ false, with_ties, std::move(order)));
        return plan;
    }

    QueryPlan importLimitBy(size_t index)
    {
        const auto & node = document.nodes[index];
        auto plan = importInput(index);
        const auto & header = plan.getCurrentHeader();
        checkAreColumnsOfInput(node.keys, node, "by", *header);

        auto step = std::make_unique<LimitByStep>(
            header, LimitByStep::Settings(context->getSettingsRef()), node.limit.value_or(0), node.offset, node.keys);
        /// After it saved rows on disk, the step puts them in this order again.
        auto property = QueryPlanOptimizations::getSortingProperty(*plan.getRootNode());
        if (isSortedInOneStream(property))
            step->preserveInputOrder(std::move(property.sort_description));
        plan.addStep(std::move(step));
        return plan;
    }

    /// The sets of `GROUPING SETS` of the node. Each key of a set is one of the keys of the node, so the text of the
    /// key after the check is taken from `checked_keys`.
    static String groupingSetsText(const Node & node, const Names & checked_keys)
    {
        Names sets;
        for (const auto & set : node.grouping_sets)
        {
            Names keys_of_set;
            for (const auto & key : set)
                keys_of_set.push_back(checked_keys[std::ranges::find(node.keys, key) - node.keys.begin()]);
            sets.push_back(fmt::format("({})", commaSeparated(keys_of_set)));
        }
        return commaSeparated(sets);
    }

    [[nodiscard]] Names checkedSortElements(const Node & node) const
    {
        Names sort_elements;
        for (const auto & text : node.sort_by)
        {
            ParserOrderByElement parser;
            /// With the clause in another node, the planner would add a step that the document does not have.
            const bool adds_rows = parsedText(parser, text, node, "a sort element")->as<ASTOrderByElement &>().with_fill;
            if (adds_rows && node.kind != NodeKind::Fill)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the sort element '{}' of the node '{}' has `WITH FILL`, which only a `fill` node can have",
                    text, node.id);
            sort_elements.push_back(checkedText(parser, text, node, "a sort element"));
        }
        return sort_elements;
    }

    /// The text of the `OVER` clause of a window node. The frame is checked on its own: a text that also has
    /// `PARTITION BY` or `ORDER BY` is not a frame.
    [[nodiscard]] String checkedWindowDefinition(const Node & node) const
    {
        Names parts;
        if (!node.keys.empty())
            parts.push_back("PARTITION BY " + commaSeparated(checkedExpressions(node.keys, node, "a partition key")));
        if (!node.sort_by.empty())
            parts.push_back("ORDER BY " + commaSeparated(checkedSortElements(node)));

        if (!node.frame.empty())
        {
            const auto & settings = context->getSettingsRef();
            ParserWindowDefinition parser;
            /// The parser reads a window in brackets.
            const ASTPtr ast = parseQuery(
                parser, fmt::format("({})", node.frame), fmt::format("the frame of the plan node '{}'", node.id),
                settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

            const auto & definition = ast->as<ASTWindowDefinition &>();
            const bool is_only_frame = !definition.frame_is_default && !definition.partition_by && !definition.order_by
                && definition.parent_window_name.empty();
            if (!is_only_frame || hasSubquery(ast))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the field `frame` of the window node '{}' must be a frame, such as "
                    "`ROWS BETWEEN 1 PRECEDING AND CURRENT ROW`", node.id);
            parts.push_back(node.frame);
        }
        return fmt::format("{}", fmt::join(parts, " "));
    }

    /// The calls of the window functions of the node, each with the `OVER` clause and its alias.
    [[nodiscard]] Names checkedWindowFunctions(const Node & node, const String & window_definition, const Block & input_header) const
    {
        const auto & settings = context->getSettingsRef();
        Names functions;
        for (const auto & text : node.aggregates)
        {
            ParserExpressionWithOptionalAlias parser(/*allow_alias_without_as_keyword=*/ false);
            const ASTPtr ast = parseQuery(
                parser, text, fmt::format("a function of the plan node '{}'", node.id),
                settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

            auto * function = ast->as<ASTFunction>();
            const String alias = ast->tryGetAlias();
            if (!function || function->isWindowFunction() || alias.empty() || readsTable(ast, context))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the function '{}' of the window node '{}' must be one function call without `OVER` and "
                    "with an alias, such as `sum(x) AS total`", text, node.id);

            /// The node returns the columns of its input too, so the name would be the name of two columns.
            if (input_header.has(alias))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the function '{}' of the window node '{}' has the name of a column of the node's input",
                    text, node.id);

            function->setAlias({});
            functions.push_back(fmt::format("{} OVER ({}) AS {}",
                function->formatWithSecretsOneLine(), window_definition, backQuote(alias)));
        }
        return functions;
    }

    /// `UNION ALL`, `INTERSECT` or `EXCEPT` of the inputs. The planner converts the columns of each input to the types
    /// of the result.
    QueryPlan importSetOperation(size_t index)
    {
        const auto & node = document.nodes[index];
        VectorWithMemoryTracking<QueryPlan> inputs;
        Names selects;
        for (size_t position = 0; position < node.inputs.size(); ++position)
        {
            inputs.push_back(importNode(node.inputs[position]));
            tasks_of_node[index] = std::max(tasks_of_node[index], tasks_of_node[node.inputs[position]]);
            const size_t columns_of_first_input = inputs.front().getCurrentHeader()->columns();
            const auto columns = inputs.back().getCurrentHeader()->getNames();
            if (columns.size() != columns_of_first_input)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the input '{}' of the node '{}' has {} columns, and the first input of the node has {}",
                    document.nodes[node.inputs[position]].id, node.id, columns.size(), columns_of_first_input);
            selects.push_back(fmt::format("SELECT {} FROM {}", backQuotedColumns(columns), inputTableName(position)));
        }

        auto node_context = Context::createCopy(context);
        /// The node is the step of the set operation. A join that returns the same rows is a `join` node.
        node_context->setSetting("rewrite_intersect_except_distinct_to_join", false);
        const auto select = fmt::format("{}", fmt::join(selects, setOperationText(node)));
        return planSelect(index, select, std::move(inputs), node_context);
    }

    static const char * setOperationText(const Node & node)
    {
        if (node.kind == NodeKind::Union)
            return " UNION ALL ";
        if (node.kind == NodeKind::Intersect)
            return node.is_distinct ? " INTERSECT DISTINCT " : " INTERSECT ALL ";
        return node.is_distinct ? " EXCEPT DISTINCT " : " EXCEPT ALL ";
    }

    /// Without this check, a name that is not a column of the input would give an error about the step or the
    /// `SELECT` of the node, which the client did not write.
    static void checkAreColumnsOfInput(const Names & columns, const Node & node, const char * field, const Block & input_header)
    {
        for (const auto & column : columns)
            if (!input_header.has(column))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: '{}' in the field '{}' of the node '{}' is not a column of its input. The input has: {}",
                    column, field, node.id, fmt::join(input_header.getNames(), ", "));
    }

    /// In the `SELECT` of the node the name of a column with arrays is the name of their elements, as in
    /// `SELECT tags FROM t ARRAY JOIN tags`. So the node returns the columns of its input under the same names.
    QueryPlan importArrayJoin(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importInput(index);
        const auto & input_header = input.getCurrentHeader();
        checkAreColumnsOfInput(node.columns, node, "columns", *input_header);
        for (const auto & column : node.columns)
        {
            const auto & type = input_header->getByName(column).type;
            if (!isArray(type) && !isMap(type))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the array_join node '{}' names the column '{}' of the type {}. The node needs columns "
                    "with arrays or maps", node.id, column, type->getName());
        }

        const auto select = fmt::format("SELECT {} FROM {} {}ARRAY JOIN {}",
            backQuotedColumns(input_header->getNames()), inputTableName(0), node.is_left ? "LEFT " : "", backQuotedColumns(node.columns));
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    template <typename... Plans>
    static VectorWithMemoryTracking<QueryPlan> makeInputs(Plans &&... plans)
    {
        VectorWithMemoryTracking<QueryPlan> inputs;
        (inputs.push_back(std::move(plans)), ...);
        return inputs;
    }

    /// The queries of the `SELECT` of a node: one query, or the queries of the set operation of the node.
    static VectorWithMemoryTracking<QueryNode *> queriesOf(const QueryTreeNodePtr & query_tree, const Node & node)
    {
        VectorWithMemoryTracking<QueryNode *> queries;
        if (auto * union_node = query_tree->as<UnionNode>())
        {
            for (const auto & query : union_node->getQueries().getNodes())
                queries.push_back(query->as<QueryNode>());
        }
        else
        {
            queries.push_back(query_tree->as<QueryNode>());
        }

        if (std::ranges::find(queries, nullptr) != queries.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan node '{}' is not planned as one query or one union", node.id);
        return queries;
    }

    /// Plans the `SELECT` of the node at `index` and puts the plans of the inputs in the places of the reads from the
    /// input tables.
    QueryPlan planSelect(
        size_t index, const String & select, VectorWithMemoryTracking<QueryPlan> inputs, const ContextMutablePtr & node_context)
    {
        const auto & node = document.nodes[index];
        /// A name in an expression of a node is a column of the node's input. Without this, a column that the node
        /// returns under the same name would be used, as in the `SELECT` list of a query. It is not for a `read` node: it
        /// would also change the meaning of the row policies of its table and of the query of a view.
        if (!inputs.empty())
            node_context->setSetting("prefer_column_name_to_alias", true);
        return planSelect(node, select, std::move(inputs), importSets(node), node_context);
    }

    /// The result is on one node, so the steps for these settings are too. The planner adds them to a query that reads the
    /// result, so they are the same as for a query in SQL.
    QueryPlan applyResultSettings(QueryPlan plan, const PlanDocumentResultSettings & result_settings)
    {
        Node node;
        node.id = "result_settings";
        auto node_context = Context::createCopy(context);
        node_context->setSetting("additional_result_filter", result_settings.additional_result_filter);
        node_context->setSetting("extremes", result_settings.extremes);
        const auto select = fmt::format("SELECT {} FROM {}", backQuotedColumns(plan.getCurrentHeader()->getNames()), inputTableName(0));
        return planSelect(node, select, makeInputs(std::move(plan)), /*sets=*/ {}, node_context);
    }

    QueryPlan planSelect(
        const Node & node,
        const String & select,
        VectorWithMemoryTracking<QueryPlan> inputs,
        VectorWithMemoryTracking<SetOfNode> sets,
        const ContextMutablePtr & node_context)
    {
        const auto & settings = context->getSettingsRef();

        /// An input gives whole columns. With this setting the analyzer would read a part of a column, such as an
        /// element of a tuple, from the input table as its own column, which the plan of the input does not have.
        if (!inputs.empty())
            node_context->setSetting("optimize_functions_to_subcolumns", false);

        ParserSelectWithUnionQuery parser;
        ASTPtr ast = parseQuery(
            parser, select, fmt::format("the plan node '{}'", node.id),
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

        /// The same steps as for the text of a query, see `executeQuery`.
        if (settings[Setting::max_ast_depth])
            ast->checkDepth(settings[Setting::max_ast_depth]);
        if (settings[Setting::max_ast_elements])
            ast->checkSize(settings[Setting::max_ast_elements]);
        normalizeDivision(*ast, node_context);

        /// The next two steps are for the text of a query too: they give the set operation of the node its form in the
        /// query tree. The text of the node names `ALL` or `DISTINCT` each time, so no default mode is given.
        SelectIntersectExceptQueryVisitor::Data intersect_and_except_modes{SetOperationMode::Unspecified, SetOperationMode::Unspecified};
        SelectIntersectExceptQueryVisitor{intersect_and_except_modes}.visit(ast);
        NormalizeSelectWithUnionQueryVisitor::Data union_modes{SetOperationMode::Unspecified};
        NormalizeSelectWithUnionQueryVisitor{union_modes}.visit(ast);

        auto query_tree = buildQueryTree(ast, node_context);

        /// Each input is a table with the columns of the input's plan. It only stands for the input while the
        /// node is planned, so it has no data.
        VectorWithMemoryTracking<StoragePtr> input_storages;
        for (size_t position = 0; position < inputs.size(); ++position)
            input_storages.push_back(std::make_shared<StorageDummy>(
                StorageID{INPUT_TABLES_DATABASE, inputTableName(position)},
                ColumnsDescription(inputs[position].getCurrentHeader()->getNamesAndTypesList())));

        size_t replaced = 0;
        for (auto * query_node : queriesOf(query_tree, node))
            replaceInputTables(query_node->getJoinTreeNode(), input_storages, node_context, replaced);
        if (replaced != inputs.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan node '{}' has {} inputs, but its query reads {} of them",
                node.id, inputs.size(), replaced);

        Names ids_in_expressions = node.scalars;
        for (const auto & set : sets)
            ids_in_expressions.push_back(document.nodes[set.root].id);
        if (!ids_in_expressions.empty())
            checkIdsAreNotNamesInExpressions(query_tree, ids_in_expressions, node.id);

        const auto set_storages = putSetTables(query_tree, node, sets, node_context);
        putScalarValues(query_tree, node);

        QueryPlan plan;
        try
        {
            QueryTreePassManager pass_manager(node_context);
            addQueryTreePasses(pass_manager);
            pass_manager.run(query_tree);
            const auto names_in_condition = namesInCondition(node);
            for (const auto * query_node : queriesOf(query_tree, node))
            {
                if (const auto id = tryFindNameOfColumn(*query_node, ids_in_expressions))
                    throwIdIsOtherName(*id, node.id, "a column of the rows that the node reads");
                if (const auto name = tryFindNameOfColumn(*query_node, names_in_condition))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Plan document: the condition of the node '{}' gives the name '{}' to an expression, and the rows that the "
                        "node reads have a column with this name. Give another name to the expression", node.id, *name);
            }
            checkRightSidesOfIn(query_tree, set_storages, node);

            SelectQueryOptions select_query_options;
            Planner planner(query_tree, select_query_options);
            planner.buildQueryPlanIfNeeded();
            plan = std::move(planner).extractQueryPlan();
        }
        catch (Exception & exception)
        {
            /// The message has the `SELECT` of the node, which the client did not write.
            exception.addMessage("While planning the node '{}' of the plan document", node.id);
            throw;
        }
        putInputPlans(plan, node, input_storages, std::move(inputs));
        putSetPlans(plan, node, std::move(sets));
        return plan;
    }

    /// Imports the plan of each set of the node, if no other node got it before. The sets that the nodes of such a
    /// plan use belong to that plan, and not to the plan that has the node.
    VectorWithMemoryTracking<SetOfNode> importSets(const Node & node)
    {
        VectorWithMemoryTracking<SetOfNode> sets;
        for (const size_t root : node.sets)
        {
            auto & set = sets.emplace_back();
            set.root = root;

            const auto [position, is_first_use] = imported_sets.try_emplace(root);
            auto & imported = position->second;
            if (is_first_use)
            {
                imported.plan_of_uses = set_plan_of_walk;
                importPlanOfSet(set);
                imported.columns = set.plan->getCurrentHeader()->getNamesAndTypesList();
            }
            else if (imported.plan_of_uses != set_plan_of_walk)
            {
                /// A plan starts after its sets are filled. A node of another plan could run before that.
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the node '{}' is the set of more than one node, and these nodes are not in one plan: "
                    "one of them is in the plan of a set, and one is not in that plan", document.nodes[root].id);
            }

            set.storage = std::make_shared<StorageDummy>(
                StorageID{INPUT_TABLES_DATABASE, setTableName(set.root)}, ColumnsDescription(imported.columns));
        }
        return sets;
    }

    void importPlanOfSet(SetOfNode & set)
    {
        const auto set_plan_of_consumer = std::exchange(set_plan_of_walk, set.root);
        auto sets_of_consumer = std::exchange(sets_of_current_plan, {});
        set.plan = importSeparatePlan(set.root, [&] { return importNode(set.root); });
        set.sets_of_plan = std::exchange(sets_of_current_plan, std::move(sets_of_consumer));
        set_plan_of_walk = set_plan_of_consumer;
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
                    "Plan document: the node '{}' names the set '{}', but its expressions have no `IN {}`",
                    node.id, set_ids[position], set_ids[position]);
        return set_storages;
    }

    /// In the query of the node, the id of the root node of a scalar's plan is the name of the value of the scalar.
    static void putScalarValues(const QueryTreeNodePtr & query_tree, const Node & node)
    {
        if (node.scalars.empty())
            return;

        VectorWithMemoryTracking<size_t> uses_of_scalar(node.scalars.size(), 0);
        for (auto * query_node : queriesOf(query_tree, node))
            for (auto & part_of_query : query_node->getChildren())
                /// The name of a table of the query is not a name of a value.
                if (part_of_query && part_of_query != query_node->getJoinTreeNode())
                    replaceScalarNames(part_of_query, node.scalars, uses_of_scalar);

        for (size_t position = 0; position < node.scalars.size(); ++position)
            if (uses_of_scalar[position] == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the node '{}' names the scalar '{}', but its expressions do not use it",
                    node.id, node.scalars[position]);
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
    /// step at the root goes away: the sets go to one step at the root of the plan that has the node, see `completePlan`.
    /// A set whose plan another node got before only takes the set of that node.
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

            auto & imported = imported_sets.at(set.root);
            if (!set.plan)
            {
                if (!imported.set)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "The plan node '{}' uses the set '{}' before the node that has the plan of the set is imported",
                        node.id, set_id);

                /// This also drops the plan that reads the table of the set. With it, the analysis of an index could
                /// fill the set of both nodes from that table, which has no rows.
                set_of_planner->shareSetOf(*imported.set);
                continue;
            }

            auto & source = *set_of_planner->getQueryPlan();
            source.replaceNodeWithPlan(read_of_table, std::move(*set.plan));

            checkPlacementOfExchanges(source, document.nodes[set.root]);
            completePlan(source, std::move(set.sets_of_plan));

            imported.set = set_of_planner;
            sets_of_current_plan.push_back(std::move(set_of_planner));
        }
    }

    /// Completes the plan of the result or the plan of a set. After this the plan can run: the analysis of the index of a
    /// read can fill a set while the rest of the document is imported.
    void completePlan(QueryPlan & plan, PreparedSets::Subqueries sets)
    {
        /// In a distributed plan the sets are filled before the plan runs, so the step that fills them cannot be in the
        /// middle of the plan, where the planner puts it.
        if (!sets.empty())
            addDelayedCreatingSetsStep(plan, std::move(sets), context);

        /// The optimizer also adds the filters to a plan before the plan is cut into tasks.
        JoinRuntimeFilterPlaces places;
        for (const auto & [join, index] : joins_with_stated_filters)
            places.places_of_joins.emplace(join, placesOfRuntimeFilter(document.nodes[index]));
        const QueryPlanOptimizationSettings settings(context);
        plan.addJoinRuntimeFilters(settings, places);
        plan.optimizePrewhereOfReads(settings);
        std::erase_if(joins_with_stated_filters, [&](const auto & join) { return !places.places_of_joins.contains(join.first); });
    }

    [[nodiscard]] JoinRuntimeFilterPlaces::PlacesOfJoin placesOfRuntimeFilter(const Node & join) const
    {
        JoinRuntimeFilterPlaces::PlacesOfJoin result;
        result.join_name = join.id;
        for (const size_t index : *join.runtime_filters_at)
        {
            auto & place = result.places.emplace_back();
            place.name = document.nodes[index].id;
            place.root = root_of_node[index];
            if (document.nodes[index].kind == NodeKind::Read)
            {
                const auto * source = place.root;
                while (source->children.size() == 1)
                    source = source->children.front();
                place.source = source->step.get();
            }
        }
        return result;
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
        if (!is_moved)
            return;

        std::ranges::replace(root_of_node, old_root, new_root);
        const auto reference = reference_of_shared_root.find(old_root);
        if (reference == reference_of_shared_root.end())
            return;

        auto * reference_step = reference->second;
        reference_step->setSubplanReferenceRoot(new_root);
        reference_of_shared_root.erase(reference);
        reference_of_shared_root.emplace(new_root, reference_step);
    }

    const PlanDocument & document;
    ContextPtr context;
    const bool is_distributed;
    const size_t cluster_nodes;
    /// The sets that the nodes imported so far use, for the plan that is imported now: the plan of the result or the
    /// plan of a set.
    PreparedSets::Subqueries sets_of_current_plan;
    /// The root node of the plan of a set that the walk is in. Not set in the plan of the result.
    std::optional<size_t> set_plan_of_walk;
    /// By the position of the root node of the plan of the set.
    MapWithMemoryTracking<size_t, ImportedSet> imported_sets;

    /// For each node, the number of the nodes that have it as an input.
    VectorWithMemoryTracking<size_t> uses_as_input;
    /// For each node, the node that has it as an input. One of them, when there are more.
    VectorWithMemoryTracking<std::optional<size_t>> consumer_of_node;
    /// For each imported node, the number of the tasks that return its rows.
    VectorWithMemoryTracking<size_t> tasks_of_node;
    /// By the position of the `partial` node.
    MapWithMemoryTracking<size_t, RestOfAggregation> rest_of_aggregation;
    MapWithMemoryTracking<size_t, SharedNode> shared_nodes;
    /// The plan that the walk is in: the plan of a set or of a shared node, by the position of its root node.
    /// Nothing for the plan of the result node.
    std::optional<size_t> plan_of_walk;
    /// The joins from the root of that plan down to the node that the walk is at.
    JoinPath join_path;
    /// The nodes from the root of that plan down to the node that the walk is at.
    VectorWithMemoryTracking<size_t> nodes_of_walk;
    SetWithMemoryTracking<size_t> joins_that_wait_for_saved_rows;
    /// For each imported node, the plan node that returns its rows.
    VectorWithMemoryTracking<QueryPlan::Node *> root_of_node;
    /// The joins with the field `runtime_filters_at` that are not in a complete plan yet, by their steps.
    UnorderedMapWithMemoryTracking<const IQueryPlanStep *, size_t> joins_with_stated_filters;
    /// The step that reads the saved rows of a shared node, by the plan node of the step that saves them.
    MapWithMemoryTracking<const QueryPlan::Node *, CommonSubplanReferenceStep *> reference_of_shared_root;
};

}

String planDocumentScalarName(const String & id)
{
    return "__plan_document_scalar_" + id;
}

QueryPlan importPlanDocument(const PlanDocument & document, const ContextPtr & context, const PlanDocumentResultSettings & result_settings)
{
    return PlanDocumentImporter(document, context).import(result_settings);
}

}
