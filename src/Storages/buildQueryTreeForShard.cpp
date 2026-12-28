#include <Storages/buildQueryTreeForShard.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Analyzer/TableQualifiers.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/Passes/RemoveUnusedProjectionColumnsPass.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Core/Block.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerCorrelatedSubqueries.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/traverseQueryTree.h>
#include <Analyzer/Utils.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <IO/WriteHelpers.h>
#include <Planner/findQueryForParallelReplicas.h>
#include <Planner/PlannerContext.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <Analyzer/UnionNode.h>

#include <stack>


namespace DB
{

namespace Setting
{
    extern const SettingsBool analyzer_compatibility_join_using_top_level_identifier;
    extern const SettingsDistributedProductMode distributed_product_mode;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsBool join_use_nulls;
    extern const SettingsUInt64 max_bytes_to_transfer;
    extern const SettingsUInt64 max_rows_to_transfer;
    extern const SettingsUInt64 min_external_table_block_size_rows;
    extern const SettingsUInt64 min_external_table_block_size_bytes;
    extern const SettingsBool parallel_replicas_prefer_local_join;
    extern const SettingsBool prefer_global_in_and_join;
    extern const SettingsBool enable_add_distinct_to_in_subqueries;
    extern const SettingsInt64 optimize_const_name_size;
    extern const SettingsOverflowMode transfer_overflow_mode;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCOMPATIBLE_TYPE_OF_JOIN;
    extern const int DISTRIBUTED_IN_JOIN_SUBQUERY_DENIED;
    extern const int UNSUPPORTED_METHOD;
}

namespace
{

/// The side of a global join that is materialized into a temporary table on the initiator, the other
/// one being read by each replica: the right side, except for a RIGHT JOIN reached through a path
/// that allows the right table to be the one read with replicas.
QueryTreeNodePtr & getMaterializedTableExpressionNode(JoinNode & join_node, bool allow_global_join_for_right_table)
{
    if (allow_global_join_for_right_table && join_node.getKind() == JoinKind::Right)
        return join_node.getLeftTableExpressionNode();

    return join_node.getRightTableExpressionNode();
}

/// Return a clone of the defining expression of an inlineable `ALIAS` column node, or nullptr otherwise.
/// A JOIN / CROSS_JOIN / ARRAY_JOIN source puts a `ListNode` of the joined sides in the expression child,
/// which is not an alias body. The expression is cloned so each occurrence gets its own copy: that lets
/// one occurrence be aliased (a projection output) without mutating another (a reference in ORDER BY).
QueryTreeNodePtr getInlineableAliasColumnExpression(const QueryTreeNodePtr & node)
{
    const auto * column_node = node->as<ColumnNode>();
    if (!column_node || !column_node->hasExpression())
        return nullptr;

    const auto & column_source = column_node->getColumnSourceOrNull();
    if (!column_source || column_source->getNodeType() == QueryTreeNodeType::JOIN
                       || column_source->getNodeType() == QueryTreeNodeType::CROSS_JOIN
                       || column_source->getNodeType() == QueryTreeNodeType::ARRAY_JOIN)
        return nullptr;

    return column_node->getExpression()->clone();
}

void inlineAliasColumnsImpl(QueryTreeNodePtr & node);
void inlineAliasColumnsInExpression(QueryTreeNodePtr & node);

/// A `JOIN USING` key is a `ColumnNode` whose expression is a `ListNode` recording how the key resolves on
/// each side, and a side's entry can itself be an `ALIAS` column. Such an entry keeps the key's name as an
/// alias when inlined, because the shipped SQL renders the entry rather than the key: `USING (x AS a)` is
/// what lets a remote server resolve a key that exists only as an `ALIAS` column of the initiator's table.
/// The alias also tells `rejectUnshippableJoinUsingKeys` which keys no remote server can resolve, and it
/// reads the entry expecting exactly this shape.
void inlineJoinUsingKeys(QueryTreeNodePtr & join_expression)
{
    auto * using_list = join_expression->as<ListNode>();
    if (!using_list)
        return;

    for (auto & using_node : using_list->getNodes())
    {
        auto * using_column = using_node->as<ColumnNode>();
        if (!using_column || !using_column->hasExpression())
            continue;

        auto * key_sides = using_column->getExpression()->as<ListNode>();
        if (!key_sides)
            continue;

        for (auto & side : key_sides->getNodes())
        {
            const auto * side_column = side->as<ColumnNode>();
            auto expression = getInlineableAliasColumnExpression(side);
            if (!expression)
                continue;

            const String key_name = side_column->getColumnName();
            inlineAliasColumnsInExpression(expression);
            expression->setAlias(key_name);
            side = expression;
        }
    }
}

/// Inline `ALIAS` columns inside an expression subtree without assigning any alias. Nested subqueries are
/// handed back to `inlineAliasColumnsImpl` so their own projection columns keep their names.
void inlineAliasColumnsInExpression(QueryTreeNodePtr & node)
{
    if ((node->getNodeType() == QueryTreeNodeType::QUERY) || node->as<UnionNode>())
    {
        inlineAliasColumnsImpl(node);
        return;
    }

    /// An `ALIAS` column may be defined over another one, so keep unwrapping.
    while (auto expression = getInlineableAliasColumnExpression(node))
        node = expression;

    auto * join_node = node->as<JoinNode>();
    const bool using_join = join_node && join_node->isUsingJoinExpression();

    for (auto & child : node->getChildren())
    {
        if (!child)
            continue;

        if (using_join && child == join_node->getJoinExpression())
            inlineJoinUsingKeys(child);
        else
            inlineAliasColumnsInExpression(child);
    }
}

/// Inline `ALIAS` columns into their defining expressions, so the expression is evaluated on the
/// shard/replica reading the real table instead of the column being resolved there as if it were physical.
///
/// The defining expression keeps the column's logical name as an alias only when the `ALIAS` column is a
/// top-level projection item, so the mergeable-state output column keeps its name. Inside expression
/// clauses (`WHERE`/`GROUP BY`/`ORDER BY`/`HAVING`/`JOIN ON`) no alias is set; otherwise two same-named
/// `ALIAS` columns from different `JOIN` sources land in one scope with different bodies and the remote
/// side throws `MULTIPLE_EXPRESSIONS_FOR_ALIAS` (https://github.com/ClickHouse/ClickHouse/issues/107990).
void inlineAliasColumnsImpl(QueryTreeNodePtr & node)
{
    if (auto * union_node = node->as<UnionNode>())
    {
        for (auto & query : union_node->getQueries().getNodes())
            inlineAliasColumnsImpl(query);
        return;
    }

    auto * query_node = node->as<QueryNode>();
    if (!query_node)
    {
        inlineAliasColumnsInExpression(node);
        return;
    }

    for (auto & projection_item : query_node->getProjection().getNodes())
    {
        const auto * column_node = projection_item->as<ColumnNode>();
        if (auto expression = getInlineableAliasColumnExpression(projection_item))
        {
            const String output_alias = column_node->getColumnName();
            inlineAliasColumnsInExpression(expression);
            expression->setAlias(output_alias);
            projection_item = expression;
        }
        else
        {
            inlineAliasColumnsInExpression(projection_item);
        }
    }

    for (auto & child : query_node->getChildren())
        if (child && child != query_node->getProjectionNode())
            inlineAliasColumnsInExpression(child);
}

/// Tables that an outer JOIN fills with default values or NULLs for the rows without a match, with their places in the join tree.
using PaddedTables = UnorderedMapWithMemoryTracking<const IQueryTreeNode *, QueryTreeNodePtr *>;

void collectPaddedTables(QueryTreeNodePtr & join_tree_node, bool is_padded, bool join_use_nulls, PaddedTables & padded_tables)
{
    if (auto * join_node = join_tree_node->as<JoinNode>())
    {
        /// A SEMI JOIN returns only rows with a match, but with `join_use_nulls` it changes the column types too.
        const auto kind = join_node->getKind();
        const bool pads = join_use_nulls || join_node->getStrictness() != JoinStrictness::Semi;
        collectPaddedTables(join_node->getLeftTableExpressionNode(), is_padded || (pads && isRightOrFull(kind)), join_use_nulls, padded_tables);
        collectPaddedTables(join_node->getRightTableExpressionNode(), is_padded || (pads && isLeftOrFull(kind)), join_use_nulls, padded_tables);
    }
    else if (auto * cross_join_node = join_tree_node->as<CrossJoinNode>())
    {
        for (auto & table_expression : cross_join_node->getTableExpressions())
            collectPaddedTables(table_expression, is_padded, join_use_nulls, padded_tables);
    }
    else if (auto * array_join_node = join_tree_node->as<ArrayJoinNode>())
        collectPaddedTables(array_join_node->getTableExpressionNode(), is_padded, join_use_nulls, padded_tables);
    else if (is_padded && (join_tree_node->as<TableNode>() || join_tree_node->as<TableFunctionNode>()))
        padded_tables.emplace(join_tree_node.get(), &join_tree_node);
}

PaddedTables collectPaddedTables(QueryNode & query_node)
{
    PaddedTables padded_tables;
    const bool join_use_nulls = query_node.getContext()->getSettingsRef()[Setting::join_use_nulls];
    collectPaddedTables(query_node.getJoinTreeNode(), /*is_padded=*/ false, join_use_nulls, padded_tables);
    return padded_tables;
}

/// An `ALIAS` column that has to be computed below the JOIN. A constant body is a constant of the whole query instead.
bool isAliasColumnOfPaddedTable(const QueryTreeNodePtr & node, const PaddedTables & padded_tables)
{
    const auto * column_node = node->as<ColumnNode>();
    return column_node && column_node->hasExpression() && !column_node->getExpression()->as<ConstantNode>()
        && padded_tables.contains(column_node->getColumnSourceOrNull().get());
}

/// Replace `... LEFT JOIN t` with `... LEFT JOIN (SELECT id, price + 1 AS a FROM t)` if the query uses the `ALIAS` column `a`.
/// Returns true if a table was replaced. The new subqueries have no aliases.
bool computeAliasColumnsBelowOuterJoin(QueryNode & query_node, const QueryTreeNodePtr & query_tree)
{
    const auto padded_tables = collectPaddedTables(query_node);
    if (padded_tables.empty())
        return false;

    /// `PREWHERE` is evaluated below the JOIN. Without columns it belongs to the leftmost table, see `collectTableExpressionData`.
    auto prewhere = std::exchange(query_node.getPrewhere(), nullptr);
    auto prewhere_table_expression = getPrewhereTableExpression(prewhere);
    if (prewhere && !prewhere_table_expression)
        prewhere_table_expression = extractTableExpressions(query_node.getJoinTreeNodeTyped()).front();

    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, QueryTreeNodes> source_to_columns;
    traverseQueryTree(
        query_tree,
        [&](const QueryTreeNodePtr & parent, const QueryTreeNodePtr &) { return !isAliasColumnOfPaddedTable(parent, padded_tables); },
        [&](const QueryTreeNodePtr & node)
        {
            const auto * column_node = node->as<ColumnNode>();
            if (column_node && (!column_node->hasExpression() || isAliasColumnOfPaddedTable(node, padded_tables)))
                source_to_columns[column_node->getColumnSourceOrNull().get()].push_back(node);
        });

    const auto get_column_options = GetColumnsOptions(GetColumnsOptions::All)
        .withSubcolumns()
        .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);

    bool is_replaced = false;
    for (const auto & [table, join_tree_slot] : padded_tables)
    {
        const auto & column_nodes = source_to_columns[table];
        if (std::ranges::none_of(column_nodes, [](const QueryTreeNodePtr & node) { return node->as<ColumnNode &>().hasExpression(); }))
            continue;

        auto table_expression = static_pointer_cast<ITableExpressionNode>(*join_tree_slot);
        const auto * table_node = table_expression->as<TableNode>();
        const auto & storage_snapshot
            = table_node ? table_node->getStorageSnapshot() : table_expression->as<TableFunctionNode &>().getStorageSnapshot();

        NamesAndTypes columns;
        UnorderedMapWithMemoryTracking<String, QueryTreeNodePtr> name_to_alias_body;
        for (const auto & node : column_nodes)
        {
            const auto & column_node = node->as<ColumnNode &>();
            auto [it, inserted] = name_to_alias_body.emplace(column_node.getColumnName(), column_node.getExpression());
            if (!inserted)
                continue;

            /// Above the JOIN the type can be `Nullable` or the common type of a `USING` key, and the body is wrapped in a cast to it.
            auto column = storage_snapshot->tryGetColumn(get_column_options, column_node.getColumnName()).value_or(column_node.getColumn());
            if (auto & alias_body = it->second)
            {
                const auto * cast = alias_body->as<FunctionNode>();
                while (cast && cast->getFunctionName() == "_CAST" && !alias_body->getResultType()->equals(*column.type))
                {
                    alias_body = cast->getArguments().getNodes().front();
                    cast = alias_body->as<FunctionNode>();
                }
                column.type = alias_body->getResultType();
                /// A column in the body can be the same node as a column outside of it, which is changed below.
                alias_body = alias_body->clone();
            }
            columns.push_back(std::move(column));
        }

        auto subquery = buildSubqueryToReadColumnsFromTableExpression(columns, table_expression, query_node.getContext());
        auto & subquery_node = subquery->as<QueryNode &>();
        for (auto & node : subquery_node.getProjection().getNodes())
            node->as<ColumnNode &>().setExpression(name_to_alias_body.at(node->as<ColumnNode &>().getColumnName()));
        if (prewhere && prewhere_table_expression == table_expression)
            subquery_node.getPrewhere() = std::exchange(prewhere, nullptr)->clone();

        for (const auto & node : column_nodes)
        {
            node->as<ColumnNode &>().setColumnSource(subquery);
            node->as<ColumnNode &>().setExpression(nullptr);
        }
        *join_tree_slot = std::move(subquery);
        is_replaced = true;
    }

    query_node.getPrewhere() = std::move(prewhere);
    return is_replaced;
}

/// Visitor that collect column source to columns mapping from query and all subqueries
class CollectColumnSourceToColumnsVisitor : public InDepthQueryTreeVisitor<CollectColumnSourceToColumnsVisitor>
{
public:
    struct Columns
    {
        NameSet column_names;
        NamesAndTypes columns;
        TableExpressionNodePtr source;

        void addColumn(NameAndTypePair column)
        {
            if (column_names.contains(column.name))
                return;

            column_names.insert(column.name);
            columns.push_back(std::move(column));
        }
    };

    [[nodiscard]] const std::unordered_map<QueryTreeNodePtr, Columns> & getColumnSourceToColumns() const
    {
        return column_source_to_columns;
    }

    void visitImpl(QueryTreeNodePtr & node)
    {
        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
            return;

        auto it = column_source_to_columns.find(column_source);
        if (it == column_source_to_columns.end())
        {
            auto [insert_it, _] = column_source_to_columns.emplace(column_source, Columns());
            it = insert_it;
            it->second.source = column_source;
        }

        it->second.addColumn(column_node->getColumn());
    }

private:
    std::unordered_map<QueryTreeNodePtr, Columns> column_source_to_columns;
};

/** Visitor that rewrites IN and JOINs in query and all subqueries according to distributed_product_mode and
  * prefer_global_in_and_join settings.
  *
  * Additionally collects GLOBAL JOIN and GLOBAL IN query nodes.
  *
  * If distributed_product_mode = deny, then visitor throws exception if there are multiple distributed tables.
  * If distributed_product_mode = local, then visitor collects replacement map for tables that must be replaced
  * with local tables.
  * If distributed_product_mode = global or prefer_global_in_and_join setting is true, then visitor rewrites JOINs and IN functions that
  * contain distributed tables to GLOBAL JOINs and GLOBAL IN functions.
  * If distributed_product_mode = allow, then visitor does not rewrite query if there are multiple distributed tables.
  */
class DistributedProductModeRewriteInJoinVisitor : public InDepthQueryTreeVisitorWithContext<DistributedProductModeRewriteInJoinVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<DistributedProductModeRewriteInJoinVisitor>;
    using Base::Base;

    /// `enforce_distributed_product_mode` is false when the visitor is only asked what shipping would
    /// do, rather than driving it. `distributed_product_mode = 'deny'` - the default - makes a local
    /// IN/JOIN over a distributed table an error, which is a policy the real shipping path has to
    /// apply but a prediction must not: it would fail a query that the caller was only considering.
    /// A denied query ships nothing, so it also materializes nothing, which is the answer the
    /// prediction wants.
    explicit DistributedProductModeRewriteInJoinVisitor(
        const ContextPtr & context_, bool allow_global_join_for_right_table_, bool enforce_distributed_product_mode_ = true)
        : Base(context_)
        , allow_global_join_for_right_table(allow_global_join_for_right_table_)
        , enforce_distributed_product_mode(enforce_distributed_product_mode_)
    {}

    struct InFunctionOrJoin
    {
        QueryTreeNodePtr query_node;
        QueryTreeNodePtr parent_query_node;
        size_t subquery_depth = 0;
    };

    [[nodiscard]] const IQueryTreeNode::ReplacementMap & getReplacementMap() const
    {
        return replacement_map;
    }

    [[nodiscard]] const std::vector<InFunctionOrJoin> & getGlobalInOrJoinNodes() const
    {
        return global_in_or_join_nodes;
    }

    bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child) const
    {
        auto * function_node = parent->as<FunctionNode>();
        if (function_node && isNameOfGlobalInFunction(function_node->getFunctionName()))
            return false;

        auto * join_node = parent->as<JoinNode>();
        if (join_node && join_node->getLocality() == JoinLocality::Global
            && getMaterializedTableExpressionNode(*join_node, allow_global_join_for_right_table) == child)
            return false;

        return true;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
            query_node_stack.push_back(node);

        auto * function_node = node->as<FunctionNode>();
        auto * join_node = node->as<JoinNode>();

        if ((function_node && isNameOfGlobalInFunction(function_node->getFunctionName())) ||
            (join_node && join_node->getLocality() == JoinLocality::Global))
        {
            InFunctionOrJoin in_function_or_join_entry;
            in_function_or_join_entry.query_node = node;
            if (!query_node_stack.empty())
                in_function_or_join_entry.parent_query_node = query_node_stack.back();
            in_function_or_join_entry.subquery_depth = query_node_stack.size();
            global_in_or_join_nodes.push_back(std::move(in_function_or_join_entry));
            return;
        }

        if ((function_node && isNameOfLocalInFunction(function_node->getFunctionName())) ||
            (join_node && join_node->getLocality() != JoinLocality::Global))
        {
            InFunctionOrJoin in_function_or_join_entry;
            in_function_or_join_entry.query_node = node;
            if (!query_node_stack.empty())
                in_function_or_join_entry.parent_query_node = query_node_stack.back();
            in_function_or_join_entry.subquery_depth = query_node_stack.size();
            in_function_or_join_stack.push_back(in_function_or_join_entry);
            return;
        }

        if (node->getNodeType() == QueryTreeNodeType::TABLE)
            tryRewriteTableNodeIfNeeded(node);
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (!in_function_or_join_stack.empty() && node.get() == in_function_or_join_stack.back().query_node.get())
            in_function_or_join_stack.pop_back();

        if (node->getNodeType() == QueryTreeNodeType::QUERY)
            query_node_stack.pop_back();
    }

private:
    void tryRewriteTableNodeIfNeeded(const QueryTreeNodePtr & table_node)
    {
        const auto & table_node_typed = table_node->as<TableNode &>();
        const auto * distributed_storage = typeid_cast<const StorageDistributed *>(table_node_typed.getStorage().get());
        if (!distributed_storage)
            return;

        bool distributed_valid_for_rewrite = distributed_storage->getShardCount() >= 2;
        if (!distributed_valid_for_rewrite)
            return;

        auto distributed_product_mode = getSettings()[Setting::distributed_product_mode];

        if (distributed_product_mode == DistributedProductMode::LOCAL)
        {
            std::optional<StorageID> resolved_remote_storage_id;

            bool database_can_be_changed = distributed_storage->getCluster()->maybeCrossReplication();
            if (database_can_be_changed)
                resolved_remote_storage_id = StorageID{{}, distributed_storage->getRemoteTableName()};
            else
            {
                StorageID remote_storage_id = StorageID{distributed_storage->getRemoteDatabaseName(),
                    distributed_storage->getRemoteTableName()};
                resolved_remote_storage_id = getContext()->resolveStorageID(remote_storage_id);
            }

            const auto & distributed_storage_columns = table_node_typed.getStorageSnapshot()->metadata->getColumns();
            auto storage = std::make_shared<StorageDummy>(*resolved_remote_storage_id, distributed_storage_columns);
            auto replacement_table_expression = std::make_shared<TableNode>(std::move(storage), getContext());
            if (auto table_expression_modifiers = table_node_typed.getTableExpressionModifiers())
                replacement_table_expression->setTableExpressionModifiers(*table_expression_modifiers);
            replacement_map.emplace(&table_node_typed, std::move(replacement_table_expression));
        }
        else if ((distributed_product_mode == DistributedProductMode::GLOBAL || getSettings()[Setting::prefer_global_in_and_join]) &&
            !in_function_or_join_stack.empty())
        {
            auto * in_or_join_node_to_modify = in_function_or_join_stack.back().query_node.get();

            /** A single `IN` function or `JOIN` is reached once per distributed table inside of it.
              * For example, the right argument of an `IN` function can be a `UNION` of several
              * distributed tables. Only the first of them rewrites the node, and the node has to be
              * collected only once, otherwise the same subquery is prepared twice.
              * A node on the stack is `GLOBAL` only if we made it `GLOBAL` ourselves, because
              * `enterImpl` puts a node on the stack only while it is local.
              */
            if (auto * in_function_to_modify = in_or_join_node_to_modify->as<FunctionNode>())
            {
                if (isNameOfGlobalInFunction(in_function_to_modify->getFunctionName()))
                    return;

                auto global_in_function_name = getGlobalInFunctionNameForLocalInFunctionName(in_function_to_modify->getFunctionName());
                auto global_in_function_resolver = FunctionFactory::instance().get(global_in_function_name, getContext());
                in_function_to_modify->resolveAsFunction(global_in_function_resolver->build(in_function_to_modify->getArgumentColumns()));
            }
            else if (auto * join_node_to_modify = in_or_join_node_to_modify->as<JoinNode>())
            {
                if (join_node_to_modify->getLocality() == JoinLocality::Global)
                    return;

                join_node_to_modify->setLocality(JoinLocality::Global);
            }

            global_in_or_join_nodes.push_back(in_function_or_join_stack.back());
        }
        else if (distributed_product_mode == DistributedProductMode::ALLOW)
        {
            return;
        }
        else if (distributed_product_mode == DistributedProductMode::DENY)
        {
            if (!enforce_distributed_product_mode)
                return;

            throw Exception(ErrorCodes::DISTRIBUTED_IN_JOIN_SUBQUERY_DENIED,
                "Double-distributed IN/JOIN subqueries is denied (distributed_product_mode = 'deny'). "
                "You may rewrite query to use local tables "
                "in subqueries, or use GLOBAL keyword, or set distributed_product_mode to suitable value.");
        }
    }

    std::vector<InFunctionOrJoin> in_function_or_join_stack;
    std::vector<QueryTreeNodePtr> query_node_stack;
    IQueryTreeNode::ReplacementMap replacement_map;
    std::vector<InFunctionOrJoin> global_in_or_join_nodes;
    bool allow_global_join_for_right_table = false;
    bool enforce_distributed_product_mode = true;
};

/** Replaces large constant values with `__getScalar` function calls to avoid
  * serializing them directly in the query text sent to remote shards.
  *
  * When a query contains large constants (e.g., large arrays or strings),
  * sending them as literals in the query text is inefficient. Instead, we store
  * the constant in a scalar context and replace it with a `__getScalar('hash')`
  * function call. The remote shard will retrieve the actual value from the scalar context.
  *
  * The `optimize_const_name_size` setting controls the threshold for this optimization.
  */
class ReplaceLongConstWithScalarVisitor : public InDepthQueryTreeVisitorWithContext<ReplaceLongConstWithScalarVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<ReplaceLongConstWithScalarVisitor>;
    using Base::Base;

    explicit ReplaceLongConstWithScalarVisitor(const ContextPtr & context, Int64 max_size_)
        : Base(context)
        , max_size(max_size_)
    {}

    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        if (auto * function_node = parent->as<FunctionNode>())
        {
            /// Do not traverse into `__getScalar` - it's already been processed.
            if (function_node->getFunctionName() == "__getScalar")
                return false;

            /// Do not visit parameters node.
            if (function_node->getParametersNode() == child)
                return false;
        }

        if (auto * query_node = parent->as<QueryNode>())
        {
            /// Do not replace constants in LIMIT, OFFSET, LIMIT BY LIMIT, and LIMIT BY OFFSET clauses.
            /// These must remain as `ConstantNode` because the query planner accesses their values
            /// directly via `as<ConstantNode &>()`. Replacing them with `__getScalar` function nodes
            /// would cause a bad cast exception during query planning.
            if (query_node->hasLimit() && query_node->getLimit() == child)
                return false;
            if (query_node->hasOffset() && query_node->getOffset() == child)
                return false;
            if (query_node->hasLimitByLimit() && query_node->getLimitByLimit() == child)
                return false;
            if (query_node->hasLimitByOffset() && query_node->getLimitByOffset() == child)
                return false;
        }

        if (auto * sort_node = parent->as<SortNode>())
        {
            /// Do not replace WITH FILL FROM/TO/STEP/STALENESS constants. The planner reads them
            /// directly via `as<ConstantNode &>()` in extractWithFillValue (PlannerSorting.cpp),
            /// so a `__getScalar` FunctionNode there would cause a bad cast during planning.
            if (sort_node->hasFillFrom() && sort_node->getFillFrom() == child)
                return false;
            if (sort_node->hasFillTo() && sort_node->getFillTo() == child)
                return false;
            if (sort_node->hasFillStep() && sort_node->getFillStep() == child)
                return false;
            if (sort_node->hasFillStaleness() && sort_node->getFillStaleness() == child)
                return false;
        }

        return true;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        // Do not visit second argument of "in" functions
        if (!in_second_argument.empty() && in_second_argument.top() == node)
        {
            in_second_argument.pop();
            return;
        }

        if (auto * function_node = node->as<FunctionNode>(); function_node && isNameOfInFunction(function_node->getFunctionName()))
        {
            in_second_argument.push(function_node->getArguments().getNodes()[1]);
            return;
        }

        /// Do not replace the state arguments of an analyzer-built `grouping` specialization:
        /// `removeGroupingFunctionSpecializations` strips them from the query sent to the remote
        /// server only while they are constants, and the remote server rebuilds them itself.
        if (auto * function_node = node->as<FunctionNode>())
        {
            if (size_t num_state_arguments = getGroupingFunctionSpecializationStateArgumentsCount(*function_node))
            {
                const auto & arguments = function_node->getArguments().getNodes();
                for (size_t i = arguments.size() - num_state_arguments; i < arguments.size(); ++i)
                    grouping_state_arguments.insert(arguments[i].get());
            }
            return;
        }

        if (grouping_state_arguments.contains(node.get()))
            return;

        auto * constant_node = node->as<ConstantNode>();

        if (!constant_node)
            return;

        const auto * col_const = typeid_cast<const ColumnConst *>(constant_node->getColumn().get());

        if (max_size > 0)
        {
            WriteBufferFromOwnString name_buf;
            IColumn::Options options {.optimize_const_name_size = max_size};
            col_const->getValueNameImpl(name_buf, 0, options);
            if (options.notFull(name_buf))
                return;
        }

        const auto & context = getContext();

        auto node_without_alias = constant_node->clone();
        node_without_alias->removeAlias();

        QueryTreeNodePtrWithHash node_with_hash(node_without_alias);
        auto str_hash = DB::toString(node_with_hash.hash);

        Block scalar_block({{constant_node->getColumn(), constant_node->getResultType(), "_constant"}});

        context->getQueryContext()->addScalar(str_hash, scalar_block);

        auto scalar_query_hash_string = DB::toString(node_with_hash.hash);

        auto scalar_query_hash_constant_node = std::make_shared<ConstantNode>(std::move(scalar_query_hash_string), make_intrusive<DataTypeString>());

        auto get_scalar_function_node = std::make_shared<FunctionNode>("__getScalar");
        get_scalar_function_node->getArguments().getNodes().push_back(std::move(scalar_query_hash_constant_node));

        auto get_scalar_function = FunctionFactory::instance().get("__getScalar", context);
        get_scalar_function_node->resolveAsFunction(get_scalar_function->build(get_scalar_function_node->getArgumentColumns()));

        node = std::move(get_scalar_function_node);
    }

private:
    Int64 max_size = 0;
    std::stack<QueryTreeNodePtr> in_second_argument;
    std::unordered_set<const IQueryTreeNode *> grouping_state_arguments;
};

// Helper function to add DISTINCT to all QueryNode objects inside a query/union subtree
void addDistinctRecursively(const QueryTreeNodePtr & node)
{
    if (auto * query_node = node->as<QueryNode>())
    {
        if (!query_node->isDistinct())
            query_node->setIsDistinct(true);
    }
    else if (auto * union_node = node->as<UnionNode>())
    {
        auto union_mode = union_node->getUnionMode();
        // Only add DISTINCT recursively for UNION operations where it's beneficial
        // For UNION_DISTINCT, the union already ensures distinctness, so adding DISTINCT to subqueries is redundant
        // For EXCEPT and INTERSECT operations, adding DISTINCT can change the result set semantics
        if (union_mode == SelectUnionMode::UNION_DEFAULT ||
            union_mode == SelectUnionMode::UNION_ALL)
        {
            for (auto & child : union_node->getQueries().getNodes())
                addDistinctRecursively(child);
        }
    }
}

/// Returns true if the subquery reads the working table of a recursive CTE that is defined outside of the subquery.
/// The working table of a recursive CTE defined inside the subquery is read only by that CTE itself, so its contents
/// do not change between the steps of the enclosing recursion and do not make the subquery depend on them.
bool readsRecursiveCTETableOutside(const QueryTreeNodePtr & subquery_node)
{
    std::vector<const IStorage *> working_tables_inside;
    traverseQueryTree(subquery_node, Everything{}, [&](const QueryTreeNodePtr & node)
    {
        if (const auto * union_node = node->as<UnionNode>(); union_node && union_node->hasRecursiveCTETable())
        {
            const auto & recursive_cte_table = union_node->getRecursiveCTETable();
            working_tables_inside.push_back(recursive_cte_table->storage.get());
            if (recursive_cte_table->settled_storage)
                working_tables_inside.push_back(recursive_cte_table->settled_storage.get());
        }
    });

    bool reads_outside = false;
    traverseQueryTree(subquery_node, Everything{}, [&](const QueryTreeNodePtr & node)
    {
        const auto * table_node = node->as<TableNode>();
        if (!table_node || !table_node->isRecursiveCTETable())
            return;

        if (std::find(working_tables_inside.begin(), working_tables_inside.end(), table_node->getStorage().get()) == working_tables_inside.end())
            reads_outside = true;
    });

    return reads_outside;
}

/** Execute subquery node and put result in mutable context temporary table.
  * Returns table node that is initialized with temporary table storage.
  */
TableNodePtr executeSubqueryNode(const QueryTreeNodePtr & subquery_node,
    ContextMutablePtr & mutable_context,
    size_t subquery_depth)
{
    /// The subquery of `GLOBAL IN` in a query whose header must not change is left with the unused columns of its subqueries.
    /// The subquery without them is the one to execute, and it gives the name to the table.
    auto subquery_to_execute = RemoveUnusedProjectionColumnsPass::removeDeferred(subquery_node, mutable_context);

    const auto subquery_hash = subquery_to_execute->getTreeHash();
    const auto temporary_table_name = fmt::format("_data_{}", toString(subquery_hash));

    /// The result is reused by name, and the name only depends on the subquery. A subquery that
    /// reads a recursive CTE has the same tree on every step of the recursion, but its result
    /// changes with each step, so it is executed again instead of reusing an earlier result.
    const bool reads_recursive_cte_table = readsRecursiveCTETableOutside(subquery_node);

    const auto & external_tables = mutable_context->getExternalTables();
    auto external_table_it = external_tables.find(temporary_table_name);
    if (!reads_recursive_cte_table && external_table_it != external_tables.end())
    {
        auto temporary_table_expression_node = std::make_shared<TableNode>(external_table_it->second, mutable_context);
        temporary_table_expression_node->setTemporaryTableName(temporary_table_name);
        return temporary_table_expression_node;
    }

    auto subquery_options = SelectQueryOptions(QueryProcessingStage::Complete, subquery_depth, true /*is_subquery*/);
    /// Force materialization of CTEs in subqueries, if they used in the subquery.
    subquery_options.forceMaterializeCTE();
    auto context_copy = Context::createCopy(mutable_context);
    updateContextForSubqueryExecution(context_copy);

    InterpreterSelectQueryAnalyzer interpreter(subquery_to_execute, context_copy, subquery_options);
    auto & query_plan = interpreter.getQueryPlan();

    auto sample_block_with_unique_names = *query_plan.getCurrentHeader();
    makeUniqueColumnNamesInBlock(sample_block_with_unique_names);

    if (!blocksHaveEqualStructure(sample_block_with_unique_names, *query_plan.getCurrentHeader()))
    {
        auto actions_dag = ActionsDAG::makeConvertingActions(
            query_plan.getCurrentHeader()->getColumnsWithTypeAndName(),
            sample_block_with_unique_names.getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Position,
            context_copy);
        auto converting_step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(actions_dag));
        query_plan.addStep(std::move(converting_step));
    }

    auto sample = interpreter.getSampleBlock();
    NamesAndTypesList columns = sample->getNamesAndTypesList();

    auto external_storage_holder = TemporaryTableHolder(
        mutable_context,
        ColumnsDescription(columns),
        ConstraintsDescription{},
        nullptr /*query*/,
        true /*create_for_global_subquery*/);

    StoragePtr external_storage = external_storage_holder.getTable();
    auto temporary_table_expression_node = std::make_shared<TableNode>(external_storage, mutable_context);
    temporary_table_expression_node->setTemporaryTableName(temporary_table_name);

    QueryPlanOptimizationSettings optimization_settings(mutable_context);
    BuildQueryPipelineSettings build_pipeline_settings(mutable_context);
    auto builder = query_plan.buildQueryPipeline(optimization_settings, build_pipeline_settings);

    size_t min_block_size_rows = mutable_context->getSettingsRef()[Setting::min_external_table_block_size_rows];
    size_t min_block_size_bytes = mutable_context->getSettingsRef()[Setting::min_external_table_block_size_bytes];
    auto squashing = std::make_shared<SimpleSquashingChunksTransform>(builder->getSharedHeader(), min_block_size_rows, min_block_size_bytes);

    builder->resize(1);
    builder->addTransform(std::move(squashing));

    /// Fill the temporary table for the `GLOBAL IN` / `GLOBAL JOIN` subquery and at the
    /// same time enforce `max_rows_to_transfer` / `max_bytes_to_transfer` — see Issue
    /// #103333. We reuse `CreatingSetsTransform` (the same transform the old analyzer
    /// uses inside `DelayedCreatingSetsStep`): with `set_and_key->set` left null it
    /// only writes the materialized rows into `external_table` and applies
    /// `network_transfer_limits` after `materializeBlock`, raising
    /// `SET_SIZE_LIMIT_EXCEEDED` with the `"IN/JOIN external table"` reason on
    /// `THROW` and stopping the input on `BREAK`. This keeps the analyzer
    /// behaviour in lockstep with the old analyzer.
    const auto & subquery_settings = mutable_context->getSettingsRef();
    SizeLimits network_transfer_limits(
        subquery_settings[Setting::max_rows_to_transfer],
        subquery_settings[Setting::max_bytes_to_transfer],
        subquery_settings[Setting::transfer_overflow_mode]);

    auto set_and_key = std::make_shared<SetAndKey>();
    set_and_key->external_table = external_storage;

    builder->addCreatingSetsTransform(
        std::make_shared<const Block>(Block{}),
        std::move(set_and_key),
        network_transfer_limits,
        /* prepared_sets_cache = */ nullptr,
        /* spill_settings = */ {});

    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));

    pipeline.complete(std::make_shared<EmptySink>(pipeline.getSharedHeader()));
    CompletedPipelineExecutor executor(pipeline);
    if (mutable_context->hasQueryContext())
    {
        if (auto cancel_callback = mutable_context->getQueryContext()->getInteractiveCancelCallback())
            executor.setCancelCallback(std::move(cancel_callback), std::max(UInt64(100), mutable_context->getSettingsRef()[Setting::interactive_delay] / 1000));
    }
    executor.execute();
    if (reads_recursive_cte_table)
        mutable_context->addOrUpdateExternalTable(temporary_table_name, std::move(external_storage_holder));
    else
        mutable_context->addExternalTable(temporary_table_name, std::move(external_storage_holder));

    return temporary_table_expression_node;
}

QueryTreeNodePtr getSubqueryFromTableExpression(
    const TableExpressionNodePtr & join_table_expression,
    const std::unordered_map<QueryTreeNodePtr, CollectColumnSourceToColumnsVisitor::Columns> & column_source_to_columns,
    const ContextPtr & context)
{
    auto join_table_expression_node_type = join_table_expression->getNodeType();
    TableExpressionNodePtr subquery_node;

    if (join_table_expression_node_type == QueryTreeNodeType::QUERY || join_table_expression_node_type == QueryTreeNodeType::UNION)
    {
        subquery_node = join_table_expression;
    }
    else if (join_table_expression_node_type == QueryTreeNodeType::TABLE || join_table_expression_node_type == QueryTreeNodeType::TABLE_FUNCTION)
    {
        auto columns_it = column_source_to_columns.find(join_table_expression);
        const NamesAndTypes & columns = columns_it != column_source_to_columns.end() ? columns_it->second.columns : NamesAndTypes();
        subquery_node = buildSubqueryToReadColumnsFromTableExpression(columns, join_table_expression, context);
    }
    else if (join_table_expression_node_type == QueryTreeNodeType::ARRAY_JOIN)
    {
        /// ARRAY_JOIN columns have multiple sources: the ARRAY_JOIN itself provides
        /// the array-joined columns, while the inner table provides pass-through columns.
        /// We must preserve per-source attribution for correct resolution.
        QueryTreeNodes subquery_projection_nodes;
        NamesAndTypes projection_columns;
        NameSet seen_column_names;

        std::vector<QueryTreeNodePtr> nodes_to_visit = {join_table_expression};
        while (!nodes_to_visit.empty())
        {
            auto current = nodes_to_visit.back();
            nodes_to_visit.pop_back();

            auto columns_it = column_source_to_columns.find(current);
            if (columns_it != column_source_to_columns.end())
            {
                for (const auto & col : columns_it->second.columns)
                {
                    if (seen_column_names.insert(col.name).second)
                    {
                        subquery_projection_nodes.push_back(std::make_shared<ColumnNode>(col, columns_it->second.source));
                        projection_columns.push_back(col);
                    }
                }
            }

            if (current->as<QueryNode>() || current->as<UnionNode>())
                continue;

            for (const auto & child : current->getChildren())
                if (child)
                    nodes_to_visit.push_back(child);
        }

        if (subquery_projection_nodes.empty())
        {
            auto constant_data_type = make_intrusive<DataTypeUInt64>();
            subquery_projection_nodes.push_back(std::make_shared<ConstantNode>(1UL, constant_data_type));
            projection_columns.push_back({"1", std::move(constant_data_type)});
        }

        auto context_copy = Context::createCopy(context);
        updateContextForSubqueryExecution(context_copy);

        auto query_node = std::make_shared<QueryNode>(std::move(context_copy));
        query_node->getProjection().getNodes() = std::move(subquery_projection_nodes);
        query_node->resolveProjectionColumns(std::move(projection_columns));
        query_node->getJoinTreeNode() = join_table_expression;
        query_node->setIsSubquery(true);

        subquery_node = query_node;
    }
    else
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Expected JOIN table expression to be table, table function, query or union node. Actual {}",
            join_table_expression->formatASTForErrorMessage());
    }

    return subquery_node;
}

/// Does `query_node` expose `name` as a top-level projection column?
bool hasProjectionColumn(const QueryNode & query_node, const String & name)
{
    for (const auto & projection_column : query_node.getProjectionColumns())
        if (projection_column.name == name)
            return true;
    return false;
}

/// Does the JOIN's left table expression expose `name` as a real column the shard can resolve?
bool leftTableHasColumn(const QueryTreeNodePtr & node, const String & name)
{
    /// Flat worklist over the left table expression (same node-kind coverage as the join tree).
    QueryTreeNodes nodes_to_process{node};
    for (size_t i = 0; i < nodes_to_process.size(); ++i)
    {
        const auto current = nodes_to_process[i];
        if (!current)
            continue;

        if (const auto * table_node = current->as<TableNode>())
        {
            if (table_node->getStorageSnapshot()->tryGetColumn(GetColumnsOptions::All, name).has_value())
                return true;
        }
        else if (const auto * table_function_node = current->as<TableFunctionNode>())
        {
            if (table_function_node->getStorageSnapshot()->tryGetColumn(GetColumnsOptions::All, name).has_value())
                return true;
        }
        else if (const auto * query_node = current->as<QueryNode>())
        {
            if (hasProjectionColumn(*query_node, name))
                return true;
        }
        else if (const auto * union_node = current->as<UnionNode>())
        {
            for (const auto & projection_column : union_node->computeProjectionColumns())
                if (projection_column.name == name)
                    return true;
        }
        else if (const auto * join_node = current->as<JoinNode>())
        {
            nodes_to_process.push_back(join_node->getLeftTableExpressionNode());
            nodes_to_process.push_back(join_node->getRightTableExpressionNode());
        }
        else if (const auto * cross_join_node = current->as<CrossJoinNode>())
        {
            for (const auto & table_expression : cross_join_node->getTableExpressions())
                nodes_to_process.push_back(table_expression);
        }
        else if (const auto * array_join_node = current->as<ArrayJoinNode>())
        {
            nodes_to_process.push_back(array_join_node->getTableExpressionNode());
        }
    }
    return false;
}

/// Throw only when nothing on the remote server can resolve the `JOIN USING` key.
void checkJoin(const JoinNode & join_node, const QueryNode & enclosing_query)
{
    const auto & using_list = join_node.getJoinExpression()->as<ListNode &>();
    for (const auto & using_node : using_list.getNodes())
    {
        /// USING key `N`: a `ColumnNode` whose expression is a `ListNode{left, right}` (see `QueryAnalyzer::resolveJoin`).
        const auto * using_column = using_node->as<ColumnNode>();
        if (!using_column || !using_column->hasExpression())
            continue;

        const auto & using_elements = using_column->getExpression()->as<ListNode &>().getNodes();
        if (using_elements.empty())
            continue;

        const auto & name = using_column->getColumnName();
        const auto & left_element = using_elements.front();

        /// Marker: the left element carries a resolved alias body (a `ColumnNode` with an expression, or a non-`ColumnNode` with an alias); plain-column keys never reach the throw.
        const auto * left_column = left_element->as<ColumnNode>();
        if (left_column)
        {
            if (!left_column->hasExpression())
                continue;
        }
        else if (!left_element->hasAlias())
        {
            continue;
        }

        /// Top-level alias re-emitted as a projection name in the shipped SQL, re-resolves on the shard.
        if (hasProjectionColumn(enclosing_query, name))
            continue;

        /// A shadowed column resolves on the shard and may join differently than the initiator's alias; accepted.
        if (leftTableHasColumn(join_node.getLeftTableExpressionNode(), name))
            continue;

        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "JOIN {} using identifier '{}' is resolved from an alias that is not a top-level alias of the SELECT list, which is not "
            "supported for queries sent to remote servers. Move the alias to the top level of the SELECT list",
            join_node.formatASTForErrorMessage(), name);
    }
}

/// Reject `JOIN USING` keys that no remote server can resolve; keys the shard can re-resolve are shipped.
void rejectUnshippableJoinUsingKeys(const QueryTreeNodePtr & root)
{
    /// The enclosing query travels with the node so each `JOIN USING` is checked against its own projection.
    std::vector<std::pair<const IQueryTreeNode *, const QueryNode *>> nodes_to_process{{root.get(), nullptr}};
    while (!nodes_to_process.empty())
    {
        auto [node, enclosing_query] = nodes_to_process.back();
        nodes_to_process.pop_back();
        if (const auto * query_node = node->as<QueryNode>())
            enclosing_query = query_node;
        else if (const auto * join_node = node->as<JoinNode>(); join_node && join_node->isUsingJoinExpression() && enclosing_query)
            checkJoin(*join_node, *enclosing_query);
        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_process.emplace_back(child.get(), enclosing_query);
    }
}

}

void inlineAliasColumns(QueryTreeNodePtr & query_tree_to_modify)
{
    ContextPtr context;
    traverseQueryTree(query_tree_to_modify, Everything{}, NoOp{}, [&](const QueryTreeNodePtr & node)
    {
        if (auto * query_node = node->as<QueryNode>(); query_node && computeAliasColumnsBelowOuterJoin(*query_node, node))
            context = query_node->getContext();
    });

    /// The subqueries of `GLOBAL IN` and `GLOBAL JOIN` are planned with the aliases that the tree has at that point.
    if (context)
        createUniqueAliasesIfNecessary(query_tree_to_modify, context);

    inlineAliasColumnsImpl(query_tree_to_modify);
}

bool shippingQueryMaterializesSubqueries(const QueryTreeNodePtr & query_tree, const ContextPtr & context)
{
    /// Fixed rather than a parameter: this predicts the parallel-replicas path, and both of its
    /// `buildQueryTreeForShard` call sites - `findParallelReplicasQuery` and
    /// `ClusterProxy::executeQuery` - pass true. `StorageDistributed` passes false, but nothing here
    /// predicts that path, and letting a caller choose would let it predict the wrong one.
    static constexpr bool allow_global_join_for_right_table = true;

    /// Both rewrites below modify the tree as they walk it - `in` becomes `globalIn`, a join's
    /// locality becomes `Global` - so they get a clone. Handing them the caller's tree would convert
    /// the real query to its shipped form behind its back.
    auto query_tree_copy = query_tree->clone();

    /// `ClusterProxy::executeQuery` makes joins global before shipping, so predict that first:
    /// without it a plain `JOIN` that ships as a `GLOBAL JOIN` goes unnoticed. Then ask the visitor
    /// `buildQueryTreeForShard` itself uses to decide what to ship.
    rewriteJoinToGlobalJoin(query_tree_copy, context);
    DistributedProductModeRewriteInJoinVisitor visitor(context, allow_global_join_for_right_table, /*enforce_distributed_product_mode*/ false);
    visitor.visit(query_tree_copy);
    return !visitor.getGlobalInOrJoinNodes().empty();
}

QueryTreeNodePtr buildQueryTreeForShard(const PlannerContextPtr & planner_context, QueryTreeNodePtr query_tree_to_modify, bool allow_global_join_for_right_table)
{
    CollectColumnSourceToColumnsVisitor collect_column_source_to_columns_visitor;
    collect_column_source_to_columns_visitor.visit(query_tree_to_modify);

    const auto & column_source_to_columns = collect_column_source_to_columns_visitor.getColumnSourceToColumns();

    DistributedProductModeRewriteInJoinVisitor visitor(planner_context->getQueryContext(), allow_global_join_for_right_table);
    visitor.visit(query_tree_to_modify);

    auto replacement_map = visitor.getReplacementMap();
    const auto & global_in_or_join_nodes = visitor.getGlobalInOrJoinNodes();

    QueryTreeNodePtrWithHashIgnoreAliasesMap<TableNodePtr> global_in_temporary_tables;

    bool enable_add_distinct_to_in_subqueries = planner_context->getQueryContext()->getSettingsRef()[Setting::enable_add_distinct_to_in_subqueries];

    for (const auto & global_in_or_join_node : global_in_or_join_nodes)
    {
        /** `PREWHERE` is bound to the broadcast table and is moved into that subquery (below).
          * Nested `GLOBAL IN` / `GLOBAL JOIN` nodes collected from the original `PREWHERE` then
          * point at a tree that is no longer attached. Executing them here would materialize the
          * nested subquery a second time, after `executeSubqueryNode` already ran the moved copy.
          */
        if (!isNodePartOfTree(global_in_or_join_node.query_node.get(), query_tree_to_modify.get()))
            continue;

        if (auto * join_node = global_in_or_join_node.query_node->as<JoinNode>())
        {
            TableExpressionNodePtr join_table_expression;
            const auto join_kind = join_node->getKind();
            if (!allow_global_join_for_right_table || join_kind == JoinKind::Left || join_kind == JoinKind::Inner)
            {
                join_table_expression = join_node->getRightTableExpressionNodeTyped();
            }
            else if (join_kind == JoinKind::Right)
            {
                join_table_expression = join_node->getLeftTableExpressionNodeTyped();
            }
            else
            {
                throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN, "Unexpected global join kind: {}", toString(join_kind));
            }

            auto subquery_node = getSubqueryFromTableExpression(join_table_expression, column_source_to_columns, planner_context->getQueryContext());

            auto * parent_query_node = global_in_or_join_node.parent_query_node
                ? global_in_or_join_node.parent_query_node->as<QueryNode>()
                : nullptr;
            if (parent_query_node && parent_query_node->hasPrewhere())
            {
                auto prewhere_table_expression = getPrewhereTableExpression(parent_query_node->getPrewhere());

                if (prewhere_table_expression && isNodePartOfTree(prewhere_table_expression.get(), join_table_expression.get()))
                {
                    auto * subquery_query_node = subquery_node->as<QueryNode>();
                    if (!subquery_query_node || subquery_query_node->hasPrewhere())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot move PREWHERE into GLOBAL JOIN subquery");

                    subquery_query_node->getPrewhere() = parent_query_node->getPrewhere()->clone();
                    parent_query_node->getPrewhere() = {};
                }
            }

            auto temporary_table_expression_node = executeSubqueryNode(subquery_node,
                planner_context->getMutableQueryContext(),
                global_in_or_join_node.subquery_depth);
            temporary_table_expression_node->setAlias(join_table_expression->getAlias());

            /** When a compound node like ARRAY_JOIN is replaced, its descendants (e.g., the inner TABLE)
              * are not traversed by cloneAndReplace. Column nodes that reference these descendants
              * as their source would get dangling weak pointers when the original tree is released.
              * Map all descendants of the replaced node to the temporary table so that
              * weak pointer updates in cloneAndReplace can find them.
              */
            std::vector<const IQueryTreeNode *> descendants_to_map;
            for (const auto & child : join_table_expression->getChildren())
                if (child)
                    descendants_to_map.push_back(child.get());

            while (!descendants_to_map.empty())
            {
                const auto * descendant = descendants_to_map.back();
                descendants_to_map.pop_back();

                if (const auto * ptr = descendant->asTableExpression())
                    replacement_map.emplace(ptr, temporary_table_expression_node);

                for (const auto & child : descendant->getChildren())
                    if (child)
                        descendants_to_map.push_back(child.get());
            }

            replacement_map.emplace(join_table_expression.get(), std::move(temporary_table_expression_node));
            continue;
        }
        if (auto * in_function_node = global_in_or_join_node.query_node->as<FunctionNode>())
        {
            auto & in_function_subquery_node = in_function_node->getArguments().getNodes().at(1);
            auto in_function_node_type = in_function_subquery_node->getNodeType();
            if (in_function_node_type != QueryTreeNodeType::QUERY && in_function_node_type != QueryTreeNodeType::UNION
                && in_function_node_type != QueryTreeNodeType::TABLE)
                continue;

            TableExpressionNodePtr replacement_table_expression;
            auto & temporary_table_expression_node = global_in_temporary_tables[in_function_subquery_node];
            if (!temporary_table_expression_node)
            {
                auto subquery_to_execute = in_function_subquery_node;
                if (subquery_to_execute->as<TableNode>())
                    subquery_to_execute = buildSubqueryToReadColumnsFromTableExpression(
                        static_pointer_cast<TableNode>(subquery_to_execute),
                        planner_context->getQueryContext());

                // If DISTINCT optimization is enabled, add DISTINCT before executing the subquery
                if (enable_add_distinct_to_in_subqueries)
                    addDistinctRecursively(subquery_to_execute);

                temporary_table_expression_node = executeSubqueryNode(
                    subquery_to_execute,
                    planner_context->getMutableQueryContext(),
                    global_in_or_join_node.subquery_depth);
                replacement_table_expression = temporary_table_expression_node;
            }
            else
            {
                replacement_table_expression = static_pointer_cast<ITableExpressionNode>(temporary_table_expression_node->clone());
            }

            replacement_map.emplace(in_function_subquery_node->asTableExpression(), replacement_table_expression);
        }
        else
        {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected global IN or JOIN query node. Actual {}",
                global_in_or_join_node.query_node->formatASTForErrorMessage());
        }
    }

    if (!replacement_map.empty())
        query_tree_to_modify = query_tree_to_modify->cloneAndReplace(replacement_map);

    createUniqueAliasesIfNecessary(query_tree_to_modify, planner_context->getQueryContext());

    /// Reject `JOIN USING` keys that no remote server can resolve; keys the shard can re-resolve are shipped.
    /// Such keys can only be produced by the projection-alias resolution, so check only when it is enabled.
    if (planner_context->getQueryContext()->getSettingsRef()[Setting::analyzer_compatibility_join_using_top_level_identifier])
        rejectUnshippableJoinUsingKeys(query_tree_to_modify);

    // Get rid of the settings clause so we don't send them to remote. Thus newly non-important
    // settings won't break any remote parser. It's also more reasonable since the query settings
    // are written into the query context and will be sent by the query pipeline.
    if (auto * query_node = query_tree_to_modify->as<QueryNode>())
        query_node->clearSettingsChanges();
    else if (auto * union_node = query_tree_to_modify->as<UnionNode>())
    {
        union_node->clearSettingsChanges();
        /// `UnionNode::toASTImpl` does not serialize the union's query-level clause: it is carried by
        /// the last arm's `QueryNode` (where the parser leaves a trailing clause and `QueryTreeBuilder`
        /// reads it back from), so that arm's clause has to be dropped as well.
        auto & union_queries = union_node->getQueries().getNodes();
        if (!union_queries.empty())
        {
            if (auto * last_query_node = union_queries.back()->as<QueryNode>())
                last_query_node->clearSettingsChanges();
        }
    }

    auto max_const_name_size = planner_context->getQueryContext()->getSettingsRef()[Setting::optimize_const_name_size];
    if (max_const_name_size >= 0)
    {
        ReplaceLongConstWithScalarVisitor scalar_visitor(planner_context->getQueryContext(), max_const_name_size);
        scalar_visitor.visit(query_tree_to_modify);
    }

    return query_tree_to_modify;
}

class CollectStoragesVisitor : public InDepthQueryTreeVisitor<CollectStoragesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitor<CollectStoragesVisitor>;
    using Base::Base;

    void visitImpl(QueryTreeNodePtr & node)
    {
        if (auto * table_node = node->as<TableNode>())
        {
            storages.push_back(table_node->getStorage());
            table_nodes.push_back(table_node);
        }
        else if (auto * table_func_node = node->as<TableFunctionNode>())
        {
            /// See https://github.com/ClickHouse/ClickHouse/issues/77990
            /// Now that parallel replicas support TableFunctionRemote, GlobalJoin also needs to support TableFunctionRemote.
            const auto & name = table_func_node->getTableFunctionName();
            if (name == "cluster" || name == "clusterAllReplicas" || name == "remote" || name == "remoteSecure")
            {
                storages.push_back(table_func_node->getStorage());
                table_nodes.push_back(nullptr);
            }
            else
                has_uncollected_table_function = true;
        }
    }

    /// The materialized side of a GLOBAL join and the arguments of a GLOBAL IN are read on the
    /// initiator and shipped as temporary tables, so no replica reads the storages under them.
    /// Same two cases, in the same order, as the collector that does the materializing.
    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        auto * function_node = parent->as<FunctionNode>();
        if (function_node && isNameOfGlobalInFunction(function_node->getFunctionName()))
            return false;

        auto * join_node = parent->as<JoinNode>();
        return !(join_node && join_node->getLocality() == JoinLocality::Global
            && getMaterializedTableExpressionNode(*join_node, /*allow_global_join_for_right_table=*/true) == child);
    }

    std::vector<StoragePtr> storages;
    /// Parallel to `storages`; null where the storage came from a table function, which has no TableNode.
    std::vector<const TableNode *> table_nodes;
    /// Set when a table function was left out of `storages`, which on its own reads as "no storages".
    bool has_uncollected_table_function = false;
};

class RewriteJoinToGlobalJoinVisitor : public InDepthQueryTreeVisitorWithContext<RewriteJoinToGlobalJoinVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RewriteJoinToGlobalJoinVisitor>;
    using Base::Base;

    /// Whether the materialized side may be left for each replica to read on its own.
    bool materializedSideCanStayLocal(JoinNode & join_node)
    {
        CollectStoragesVisitor collect_storages;
        collect_storages.visit(getMaterializedTableExpressionNode(join_node, /*allow_global_join_for_right_table=*/true));

        const bool is_right_join = join_node.getKind() == JoinKind::Right;

        /// An uncollected table function leaves `storages` empty, which the loop below would read
        /// as all-MergeTree.
        if (is_right_join && collect_storages.has_uncollected_table_function)
            return false;

        for (size_t i = 0; i < collect_storages.storages.size(); ++i)
        {
            const auto & storage = collect_storages.storages[i];
            const auto * table_node = collect_storages.table_nodes[i];

            /// Nothing else checks eligibility on a RIGHT JOIN's materialized side: the candidate
            /// walk admits it by node type alone.
            if (is_right_join && table_node)
            {
                if (!canUseTableForParallelReplicas(*table_node, getContext()))
                    return false;
            }
            else if (!storage->isMergeTree())
                return false;
        }

        return true;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (auto * join_node = node->as<JoinNode>())
        {
            bool prefer_local_join = getContext()->getSettingsRef()[Setting::parallel_replicas_prefer_local_join];
            bool should_use_global_join = !prefer_local_join || !materializedSideCanStayLocal(*join_node);
            if (should_use_global_join)
                join_node->setLocality(JoinLocality::Global);
        }
    }

    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        auto * join_node = parent->as<JoinNode>();
        if (join_node && getMaterializedTableExpressionNode(*join_node, /*allow_global_join_for_right_table=*/true) == child)
            return false;

        return true;
    }
};

void rewriteJoinToGlobalJoin(QueryTreeNodePtr query_tree_to_modify, ContextPtr context)
{
    RewriteJoinToGlobalJoinVisitor visitor(context);
    visitor.visit(query_tree_to_modify);
}

namespace
{

String actionNameAfterAliasInlining(const QueryTreeNodePtr & node, const PlannerContext & planner_context, const PaddedTables & padded_tables)
{
    /// The action name computed afterwards then matches the name the shard's ActionsDAG assigns
    /// (the shard works on the inlined query tree). Action names come from the column identifier or the
    /// expression rather than the SQL alias, so inlining without aliasing is what this needs.
    auto node_clone = node->clone();
    traverseQueryTree(node_clone, Everything{}, [&](const QueryTreeNodePtr & child)
    {
        if (isAliasColumnOfPaddedTable(child, padded_tables))
            child->as<ColumnNode &>().setExpression(nullptr);
    });
    inlineAliasColumnsInExpression(node_clone);

    /// `buildQueryTreeForShard` performs one more naming-relevant rewrite after inlining ALIAS columns:
    /// `ReplaceLongConstWithScalarVisitor` turns over-threshold constants into `__getScalar('<hash>')` calls
    /// (controlled by `optimize_const_name_size`). Mirror it here with the same guard so the computed action
    /// name matches the shard header for duplicate constant ALIAS expressions that exceed the threshold.
    const auto max_const_name_size = planner_context.getQueryContext()->getSettingsRef()[Setting::optimize_const_name_size];
    if (max_const_name_size >= 0)
    {
        ReplaceLongConstWithScalarVisitor scalar_visitor(planner_context.getQueryContext(), max_const_name_size);
        scalar_visitor.visit(node_clone);
    }

    return calculateActionNodeName(node_clone, planner_context, /*use_column_identifier_as_action_node_name=*/true);
}

/// Build a map from every expression node's identifier-based action name (the name the initiator uses) to its action
/// name after inlining ALIAS columns (the name the shard uses). Nested subqueries are skipped: their columns live in a
/// different scope.
class CollectAliasNameTranslationVisitor : public InDepthQueryTreeVisitor<CollectAliasNameTranslationVisitor>
{
public:
    CollectAliasNameTranslationVisitor(
        const PlannerContext & planner_context_, const PaddedTables & padded_tables_, std::unordered_map<String, String> & translation_)
        : planner_context(planner_context_)
        , padded_tables(padded_tables_)
        , translation(translation_)
    {
    }

    void visitImpl(QueryTreeNodePtr & node)
    {
        auto node_type = node->getNodeType();
        if (node_type != QueryTreeNodeType::COLUMN && node_type != QueryTreeNodeType::FUNCTION && node_type != QueryTreeNodeType::CONSTANT)
            return;

        auto identifier_name = calculateActionNodeName(node, planner_context, /*use_column_identifier_as_action_node_name=*/true);
        if (translation.contains(identifier_name))
            return;

        translation.emplace(std::move(identifier_name), actionNameAfterAliasInlining(node, planner_context, padded_tables));
    }

    static bool needChildVisit(const QueryTreeNodePtr & /*parent*/, const QueryTreeNodePtr & child)
    {
        /// Table/table-function argument lists are not expression scopes whose names need translating, and they may
        /// contain unresolved identifiers (e.g. the `key = value` named-collection overrides of `s3`/`oss`/`url`) that
        /// `calculateActionNodeName` cannot name. Skip them, like the nested QUERY/UNION scopes above.
        auto child_type = child->getNodeType();
        return child_type != QueryTreeNodeType::QUERY && child_type != QueryTreeNodeType::UNION
            && child_type != QueryTreeNodeType::TABLE_FUNCTION && child_type != QueryTreeNodeType::TABLE;
    }

private:
    const PlannerContext & planner_context;
    const PaddedTables & padded_tables;
    std::unordered_map<String, String> & translation;
};

/// Collect, for every `ALIAS` column in the query tree, the inlined clone of its defining expression, keyed by the
/// column's identifier-based action name (the name `expected_header` uses). Nested `ALIAS` columns are inlined in the
/// clone as well, so its `COLUMN` leaves are named as the shard header names them and it can be built on that header.
class CollectInlinedAliasExpressionsVisitor : public InDepthQueryTreeVisitor<CollectInlinedAliasExpressionsVisitor>
{
public:
    CollectInlinedAliasExpressionsVisitor(
        const PlannerContext & planner_context_,
        const PaddedTables & padded_tables_,
        std::unordered_map<String, QueryTreeNodePtr> & alias_expressions_)
        : planner_context(planner_context_)
        , padded_tables(padded_tables_)
        , alias_expressions(alias_expressions_)
    {
    }

    void visitImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() != QueryTreeNodeType::COLUMN || isAliasColumnOfPaddedTable(node, padded_tables))
            return;

        auto inlined = getInlineableAliasColumnExpression(node);
        if (!inlined)
            return;

        auto identifier_name = calculateActionNodeName(node, planner_context, /*use_column_identifier_as_action_node_name=*/true);
        if (alias_expressions.contains(identifier_name))
            return;

        inlineAliasColumnsInExpression(inlined);
        alias_expressions.emplace(std::move(identifier_name), std::move(inlined));
    }

    static bool needChildVisit(const QueryTreeNodePtr & /*parent*/, const QueryTreeNodePtr & child)
    {
        auto child_type = child->getNodeType();
        return child_type != QueryTreeNodeType::QUERY && child_type != QueryTreeNodeType::UNION
            && child_type != QueryTreeNodeType::TABLE_FUNCTION && child_type != QueryTreeNodeType::TABLE;
    }

private:
    const PlannerContext & planner_context;
    const PaddedTables & padded_tables;
    std::unordered_map<String, QueryTreeNodePtr> & alias_expressions;
};

/// Collect the identifier-based action name of every `COLUMN` leaf of an already-inlined expression. These are the
/// names `PlannerActionsVisitor` will look up when it builds the expression, so they are what has to resolve to the
/// shard header's columns.
void collectLeafColumnActionNames(
    const QueryTreeNodePtr & node, const PlannerContext & planner_context, std::unordered_set<String> & leaf_names)
{
    if (node->getNodeType() == QueryTreeNodeType::COLUMN)
    {
        leaf_names.emplace(calculateActionNodeName(node, planner_context, /*use_column_identifier_as_action_node_name=*/true));
        return;
    }

    for (const auto & child : node->getChildren())
        if (child)
            collectLeafColumnActionNames(child, planner_context, leaf_names);
}

/// True if `node`'s value depends on which server evaluates it: a function that is not deterministic (`rand`, `now`,
/// ...), or a `ConstantNode` the analyzer produced by folding a server-local call (`hostName`, `tcpPort`, ...), which
/// the fold marks non-deterministic while a plain literal stays deterministic.
bool containsNonDeterministicFunction(const QueryTreeNodePtr & node)
{
    if (!node)
        return false;

    if (const auto * function_node = node->as<FunctionNode>())
        if (auto function = function_node->getFunction(); function && !function->isDeterministic())
            return true;

    if (const auto * constant_node = node->as<ConstantNode>())
        if (!constant_node->isDeterministic())
            return true;

    for (const auto & child : node->getChildren())
        if (containsNonDeterministicFunction(child))
            return true;

    return false;
}

/// Collect the set of genuine column-name tails of analyzer-generated table qualifiers in the query tree. A real
/// qualifier in a column identifier has the form `__tableN.<tail>`, where `__tableN` is the alias
/// `createUniqueAliasesIfNecessary` assigns to a table expression and `<tail>` is the rendered column name
/// (`backQuoteIfNeed(column)`, so a column whose name contains special characters such as a dot is backquoted, e.g.
/// `` `__table1.k` ``). We collect every such `<tail>` from the structured column identifiers via
/// `PlannerContext::getColumnNodeIdentifierOrNull`. This is the closed set of strings that may legitimately follow a
/// `__tableN.` qualifier; anything else that merely looks like a qualifier (a `'__table1.'` string constant, a lambda
/// argument named `__table1.`) is excluded because it is not a structured column identifier.
class CollectGenuineQualifierTailsVisitor : public InDepthQueryTreeVisitor<CollectGenuineQualifierTailsVisitor>
{
public:
    CollectGenuineQualifierTailsVisitor(const PlannerContext & planner_context_, std::unordered_set<String> & tails_)
        : planner_context(planner_context_)
        , tails(tails_)
    {
    }

    void visitImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() != QueryTreeNodeType::COLUMN)
            return;

        const auto * identifier = planner_context.getColumnNodeIdentifierOrNull(node);
        if (!identifier)
            return;

        /// `buildColumnIdentifier` renders a qualified identifier as `<source-alias>.<backQuoteIfNeed(column)>`, and
        /// the source alias is always the bare `__tableN` (`createUniqueAliasesIfNecessary` assigns a name that never
        /// needs backquoting). Match that `__tableN.` prefix and take the rest as the tail; an unqualified identifier
        /// (just the column name, no `__tableN.`) does not participate in the renumbering reconciliation and is
        /// skipped. Splitting at the FIRST dot after `__tableN` (not the last) keeps a backquoted column name that
        /// itself contains a dot, such as `` `__table1.k` ``, intact.
        static constexpr std::string_view prefix = "__table";
        if (!identifier->starts_with(prefix))
            return;
        size_t digit_end = prefix.size();
        while (digit_end < identifier->size() && isNumericASCII((*identifier)[digit_end]))
            ++digit_end;
        if (digit_end > prefix.size() && digit_end < identifier->size() && (*identifier)[digit_end] == '.')
            tails.insert(identifier->substr(digit_end + 1));
    }

private:
    const PlannerContext & planner_context;
    std::unordered_set<String> & tails;
};


}

std::optional<ActionsDAG> buildShardCollapseFanOut(
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    const Block & shard_header,
    const Block & expected_header,
    std::unordered_map<String, String> * duplicate_to_representative)
{
    if (duplicate_to_representative)
        duplicate_to_representative->clear();

    if (!planner_context || !query_tree)
        return {};

    /// A zero-column shard header carries no expression to map from, so nothing here can explain it.
    if (shard_header.columns() == 0)
        return {};

    std::unordered_map<String, String> identifier_to_inlined_name;
    std::unordered_map<String, QueryTreeNodePtr> identifier_to_alias_expression;
    std::unordered_set<String> genuine_qualifier_tails;
    {
        QueryTreeNodePtr query_tree_for_visit = query_tree;
        PaddedTables padded_tables;
        if (auto * query_node = query_tree->as<QueryNode>())
            padded_tables = collectPaddedTables(*query_node);

        CollectAliasNameTranslationVisitor visitor(*planner_context, padded_tables, identifier_to_inlined_name);
        visitor.visit(query_tree_for_visit);

        CollectInlinedAliasExpressionsVisitor alias_visitor(*planner_context, padded_tables, identifier_to_alias_expression);
        alias_visitor.visit(query_tree_for_visit);

        CollectGenuineQualifierTailsVisitor tails_visitor(*planner_context, genuine_qualifier_tails);
        tails_visitor.visit(query_tree_for_visit);
    }

    /// Index the shard columns by their normalized name (the genuine `__tableN.` qualifier numbering erased, see
    /// `normalizeGeneratedTableQualifiers`). The shard query tree is renumbered independently from the initiator's:
    /// `buildQueryTreeForShard` runs `createUniqueAliasesIfNecessary`, which restarts the `__tableN` aliases at 1, so
    /// when this distributed read is nested inside a subquery the same source column is named `__table1.x` on the
    /// shard but `__tableK.x` (K > 1) in the initiator's tree. Erasing the genuine qualifier number on both sides
    /// removes exactly that difference, so corresponding columns match while every other difference (including user
    /// text that merely looks like a qualifier) is preserved. Matching is by name, not position, so it tolerates the
    /// shard returning its columns in a different order than the initiator expects. Two shard columns sharing a
    /// normalized name make it undecidable which of them feeds an expected column resolving to that name, so such names
    /// are recorded and any expected column hitting one is rejected below.
    std::unordered_map<String, size_t> shard_normalized_to_index;
    std::unordered_set<String> ambiguous_shard_names;
    shard_normalized_to_index.reserve(shard_header.columns());
    for (size_t i = 0; i < shard_header.columns(); ++i)
    {
        auto normalized = normalizeGeneratedTableQualifiers(shard_header.getByPosition(i).name, &genuine_qualifier_tails);
        if (!shard_normalized_to_index.emplace(normalized, i).second)
            ambiguous_shard_names.emplace(std::move(normalized));
    }

    /// Sentinel in `shard_index_for_expected`: this expected column has no single shard column feeding it and is
    /// computed from the shard header by `expression_for_expected` instead.
    static constexpr size_t computed_from_expression = std::numeric_limits<size_t>::max();

    std::vector<size_t> shard_index_for_expected(expected_header.columns());
    std::vector<QueryTreeNodePtr> expression_for_expected(expected_header.columns());
    std::vector<bool> shard_column_used(shard_header.columns(), false);
    bool collapse_detected = false;

    for (size_t i = 0; i < expected_header.columns(); ++i)
    {
        const auto & expected_name = expected_header.getByPosition(i).name;

        String inlined_name = expected_name;
        if (auto it = identifier_to_inlined_name.find(expected_name); it != identifier_to_inlined_name.end())
            inlined_name = it->second;

        /// Match by normalized name so the independent shard/initiator qualifier numbering does not matter.
        auto normalized_inlined_name = normalizeGeneratedTableQualifiers(inlined_name, &genuine_qualifier_tails);
        if (ambiguous_shard_names.contains(normalized_inlined_name))
            return {}; /// Two shard columns share this name, so which one feeds this column is undecidable.

        auto shard_it = shard_normalized_to_index.find(normalized_inlined_name);
        if (shard_it != shard_normalized_to_index.end())
        {
            shard_index_for_expected[i] = shard_it->second;
            shard_column_used[shard_it->second] = true;
            /// The matched shard column carries a name different from the initiator-side `expected_name` (whether by
            /// the ALIAS inlining or only by the qualifier renumbering); that is the signature of an
            /// inlined/deduplicated ALIAS column the shard collapsed.
            if (shard_header.getByPosition(shard_it->second).name != expected_name)
                collapse_detected = true;
            continue;
        }

        /// An `ALIAS` whose declared type differs from its body's inlines to `_CAST(<body>, '<Type>')`, and one over an
        /// expression to that expression; neither is a column the shard emits at a mergeable-state boundary. The body's
        /// leaves are raw columns the shard does send, so evaluate the body here instead of looking the column up.
        auto alias_it = identifier_to_alias_expression.find(expected_name);
        if (alias_it == identifier_to_alias_expression.end())
            return {}; /// Cannot explain this column; let the caller fall back to its default reconciliation.

        /// Evaluating the body here reproduces what the shard would have computed only while the body is a function of
        /// the shard's columns alone. One whose value depends on the evaluating server would take this server's value.
        if (containsNonDeterministicFunction(alias_it->second))
            return {};

        shard_index_for_expected[i] = computed_from_expression;
        expression_for_expected[i] = alias_it->second;
        collapse_detected = true;
    }

    if (!collapse_detected)
        return {};

    /// Every expected column reads the shard column at its own position and nothing has to be computed, so the caller's
    /// positional reconciliation already produces exactly this mapping. Decline, to leave such plans untouched.
    if (shard_header.columns() == expected_header.columns())
    {
        bool identity_mapping = true;
        for (size_t i = 0; i < expected_header.columns() && identity_mapping; ++i)
            identity_mapping = shard_index_for_expected[i] == i;
        if (identity_mapping)
            return {};
    }

    ActionsDAG dag;
    std::vector<const ActionsDAG::Node *> shard_input_nodes;
    std::unordered_set<std::string_view> shard_column_names;
    shard_input_nodes.reserve(shard_header.columns());
    shard_column_names.reserve(shard_header.columns());
    for (size_t i = 0; i < shard_header.columns(); ++i)
    {
        const auto & column = shard_header.getByPosition(i);
        shard_input_nodes.push_back(&dag.addInput(column.name, column.type));
        shard_column_names.emplace(shard_input_nodes.back()->result_name);
    }
    /// Leaf names already aliased onto a shard column by an earlier computed expression, so the alias is added once.
    std::unordered_set<String> renamed_leaves;

    ActionsDAG::NodeRawConstPtrs outputs;
    outputs.reserve(expected_header.columns());
    /// The first expected column mapping onto a given shard column is its "representative"; any later expected column
    /// mapping onto the same shard column is a duplicate of that representative. Report those duplicates so a downstream
    /// aggregation merge can bucket by only the representative key columns (matching the shard's collapsed bucketing).
    std::unordered_map<size_t, String> representative_for_shard_index;
    /// Collected locally and published to `duplicate_to_representative` only on the successful return, so that a
    /// declining return always leaves the caller's map empty however many decline paths there are.
    std::unordered_map<String, String> duplicates;
    ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
    for (size_t i = 0; i < expected_header.columns(); ++i)
    {
        const auto & expected_column = expected_header.getByPosition(i);
        const auto & expected_name = expected_column.name;
        const size_t shard_index = shard_index_for_expected[i];

        if (shard_index == computed_from_expression)
        {
            /// The body's leaves are named by the initiator's column identifiers, while the shard header carries the
            /// shard's own independently renumbered qualifiers (see `normalizeGeneratedTableQualifiers`). Aliasing the shard
            /// column under the initiator's name resolves the expression onto an existing input instead of adding one.
            std::unordered_set<String> leaf_names;
            collectLeafColumnActionNames(expression_for_expected[i], *planner_context, leaf_names);
            for (const auto & leaf_name : leaf_names)
            {
                /// Two shard columns share this name, so which one the leaf reads is undecidable. An exact-name hit
                /// does not settle it either: the shard column of that exact name may belong to the other source.
                auto normalized_leaf_name = normalizeGeneratedTableQualifiers(leaf_name, &genuine_qualifier_tails);
                if (ambiguous_shard_names.contains(normalized_leaf_name))
                    return {};
                /// Already resolvable: the leaf names a shard column directly, or an earlier expression aliased it.
                if (shard_column_names.contains(leaf_name) || !renamed_leaves.emplace(leaf_name).second)
                    continue;
                auto leaf_it = shard_normalized_to_index.find(normalized_leaf_name);
                if (leaf_it == shard_normalized_to_index.end())
                    continue;
                dag.addAlias(*shard_input_nodes[leaf_it->second], leaf_name);
            }

            PlannerActionsVisitor actions_visitor(planner_context, empty_correlated_columns_set, /*use_column_identifier_as_action_node_name=*/true);
            auto [expression_outputs, correlated_subtrees] = actions_visitor.visit(dag, expression_for_expected[i]);
            if (correlated_subtrees.notEmpty() || expression_outputs.size() != 1)
                return {};

            const auto * computed_node = expression_outputs.front();
            if (!computed_node->result_type->equals(*expected_column.type))
                return {};

            outputs.push_back(&dag.addAlias(*computed_node, expected_name));
            continue;
        }

        const auto * source_node = shard_input_nodes[shard_index];
        outputs.push_back(&dag.addAlias(*source_node, expected_name));

        if (duplicate_to_representative)
        {
            auto [it, inserted] = representative_for_shard_index.emplace(shard_index, expected_name);
            if (!inserted && it->second != expected_name)
                duplicates.emplace(expected_name, it->second);
        }
    }

    /// The resulting DAG runs on the shard header, so every input it reads must be a column of that header. Building a
    /// computed expression adds an input for any leaf that did not resolve above, and such a DAG would throw
    /// `NOT_FOUND_COLUMN_IN_BLOCK` while the plan is built. Decline instead and let the caller reconcile.
    for (const auto * input : dag.getInputs())
        if (!shard_column_names.contains(input->result_name))
            return {};

    /// Every shard column must be accounted for: either it feeds an expected column directly, or a computed expression
    /// above reads it. A leftover column means the mapping does not explain this header, so fall back to be safe.
    {
        std::unordered_set<const ActionsDAG::Node *> reachable;
        std::vector<const ActionsDAG::Node *> to_visit = outputs;
        while (!to_visit.empty())
        {
            const auto * node = to_visit.back();
            to_visit.pop_back();
            if (!reachable.emplace(node).second)
                continue;
            for (const auto * child : node->children)
                to_visit.push_back(child);
        }

        for (size_t i = 0; i < shard_header.columns(); ++i)
            if (!shard_column_used[i] && !reachable.contains(shard_input_nodes[i]))
                return {};
    }

    if (duplicate_to_representative)
        *duplicate_to_representative = std::move(duplicates);

    dag.getOutputs() = std::move(outputs);
    return dag;
}

}
