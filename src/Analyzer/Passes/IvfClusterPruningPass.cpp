#include <Analyzer/Passes/IvfClusterPruningPass.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowFunctionsUtils.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>

#include <Core/Settings.h>

#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/executeQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/BlockIO.h>

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/IvfOrganization.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageProxy.h>

#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 ivf_nprobe;
    extern const SettingsFloat ivf_epsilon;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_TABLE;
}

namespace
{

/// True if the subtree of node reads a column of any table expression, including one of an outer query (a correlated reference).
/// Constants (including folded expressions, whose source expression is kept as a child) read nothing, and only columns whose source is
/// a table expression are read from a table (the arguments of a lambda, for example, are not). Uncorrelated subqueries are self-contained and are not looked into.
bool readsColumns(const QueryTreeNodePtr & node)
{
    if (node->as<ConstantNode>())
        return false;
    if (const auto * column = node->as<ColumnNode>())
    {
        const auto source = column->getColumnSourceOrNull();
        if (!source)
            return true;
        const auto source_type = source->getNodeType();
        return source_type == QueryTreeNodeType::TABLE || source_type == QueryTreeNodeType::TABLE_FUNCTION
            || source_type == QueryTreeNodeType::QUERY || source_type == QueryTreeNodeType::UNION
            || source_type == QueryTreeNodeType::JOIN || source_type == QueryTreeNodeType::CROSS_JOIN
            || source_type == QueryTreeNodeType::ARRAY_JOIN;
    }
    if (const auto * subquery = node->as<QueryNode>())
        return subquery->isCorrelated();
    if (const auto * union_node = node->as<UnionNode>())
        return union_node->isCorrelated();

    for (const auto & child : node->getChildren())
    {
        if (child && readsColumns(child))
            return true;
    }

    return false;
}

/// Replaces the constants in the subtree of node by their values, so that it can be executed in another query. A constant keeps the
/// expression it was computed from, and the result of a scalar subquery of a type which is not turned into a constant (e.g. an array)
/// is a reference to the scalars of this query, __getScalar('<hash>'): both are replaced by the value.
void replaceConstantsByValues(QueryTreeNodePtr & node, const ContextPtr & context)
{
    if (const auto * constant = node->as<ConstantNode>())
    {
        node = std::make_shared<ConstantNode>(constant->getValue(), constant->getResultType());
        return;
    }
    if (const auto * function = node->as<FunctionNode>(); function && function->getFunctionName() == "__getScalar")
    {
        const auto & arguments = function->getArguments().getNodes();
        const auto * name = arguments.size() == 1 ? arguments[0]->as<ConstantNode>() : nullptr;
        if (name && name->getValue().getType() == Field::Types::String && context->hasQueryContext())
        {
            const auto query_context = context->getQueryContext();
            const String & scalar_name = name->getValue().safeGet<String>();
            if (query_context->hasScalar(scalar_name))
            {
                const Block scalar = query_context->getScalar(scalar_name);
                const auto & column = scalar.safeGetByPosition(0);
                if (column.column && column.column->size() == 1)
                    node = std::make_shared<ConstantNode>((*column.column)[0], column.type);
            }
        }
        return;
    }
    for (auto & child : node->getChildren())
        if (child)
            replaceConstantsByValues(child, context);
}

/// True if the subtree of node calls a function which can not be executed in another query.
bool callsQueryLocalFunction(const QueryTreeNodePtr & node)
{
    if (const auto * function = node->as<FunctionNode>(); function && function->getFunctionName() == "__getScalar")
        return true;
    for (const auto & child : node->getChildren())
        if (child && callsQueryLocalFunction(child))
            return true;
    return false;
}

/// True if every function in the subtree of node returns the same result in any query (unlike rand or queryID, for example): the
/// reference vector is evaluated again by the query which finds the nearest clusters.
bool isDeterministic(const QueryTreeNodePtr & node)
{
    if (const auto * function_node = node->as<FunctionNode>())
    {
        if (!function_node->isOrdinaryCall() || !function_node->getFunctionOrThrow()->isDeterministic())
            return false;
    }

    for (const auto & child : node->getChildren())
    {
        if (child && !isDeterministic(child))
            return false;
    }

    return true;
}

std::optional<NameAndTypePair> findColumn(const NamesAndTypesList & columns, const String & name)
{
    for (const auto & column : columns)
    {
        if (column.name == name)
            return column;
    }
    return {};
}

/// Whether the node is a constant integer count of rows, which is positive (or zero, with allow_zero). A negative LIMIT or OFFSET
/// counts from the end of the result and a fractional one is a share of the rows: neither is a count of nearest rows.
bool isCountOfRows(const QueryTreeNodePtr & node, bool allow_zero)
{
    const auto * constant = node->as<ConstantNode>();
    if (!constant)
        return false;
    const Field & value = constant->getValue();
    if (value.getType() == Field::Types::UInt64)
        return allow_zero || value.safeGet<UInt64>() > 0;
    if (value.getType() == Field::Types::Int64)
    {
        const Int64 count = value.safeGet<Int64>();
        return count > 0 || (allow_zero && count == 0);
    }
    return false;
}

/// The rewrite reads only the rows of the nearest clusters, which approximates the first rows of the order. The query must therefore
/// return the first rows of the order and nothing that depends on the other rows: no aggregation, window functions, DISTINCT,
/// LIMIT BY, WITH FILL or INTERPOLATE, and a LIMIT (and OFFSET) which counts rows from the start, without AFTER or UNTIL.
bool isNearestRowsQuery(const QueryNode & query_node)
{
    if (!query_node.hasOrderBy() || !query_node.hasLimit() || query_node.isLimitWithTies() || query_node.hasLimitAfter()
        || query_node.hasLimitUntil())
        return false;
    for (const auto & sort_node : query_node.getOrderBy().getNodes())
        if (sort_node->as<const SortNode &>().withFill())
            return false;
    if (!isCountOfRows(query_node.getLimit(), /*allow_zero=*/ false))
        return false;
    if (query_node.hasOffset() && !isCountOfRows(query_node.getOffset(), /*allow_zero=*/ true))
        return false;
    if (query_node.hasGroupBy() || query_node.hasHaving() || query_node.hasWindow() || query_node.hasQualify() || query_node.isDistinct()
        || query_node.hasLimitBy() || query_node.hasInterpolate() || query_node.isGroupByWithTotals())
        return false;
    for (const auto & node : {query_node.getProjectionNode(), query_node.getOrderByNode()})
        if (hasAggregateFunctionNodes(node) || hasWindowFunctionNodes(node))
            return false;
    return true;
}

class IvfClusterPruningVisitor : public InDepthQueryTreeVisitorWithContext<IvfClusterPruningVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<IvfClusterPruningVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * query_node = node->as<QueryNode>();
        if (!query_node)
            return;

        if (!isNearestRowsQuery(*query_node))
            return;

        /// FROM must be a single physical table.
        auto & join_tree = query_node->getJoinTreeNode();
        auto * table_node = join_tree->as<TableNode>();
        if (!table_node)
            return;

        const auto & storage = table_node->getStorage();
        if (!castStorage<MergeTreeData>(storage, DeferredTable::Load))
            return;

        auto context = getContext();
        const auto & query_settings = context->getSettingsRef();
        const UInt64 nprobe = query_settings[Setting::ivf_nprobe];
        const Float64 epsilon = static_cast<Float64>(query_settings[Setting::ivf_epsilon].value);
        if (nprobe == 0)
            return;

        /// The table must be organized by IVF; CREATE has validated that cid is in the primary key, so cid IN (...) prunes.
        auto data_metadata = table_node->getStorageSnapshot()->metadata;
        if (!data_metadata->hasIvfOrganization())
            return;

        const IvfOrganization organization = parseIvfOrganization(data_metadata->getIvfOrganizationAST());
        const String & vec_column_name = organization.vector_column;
        const String & cid_column_name = organization.cluster_id_column;
        const String & metric_name = organization.distance_function;

        /// First ORDER BY expression must be metric(vec_column, q) ascending.
        const auto & order_by_nodes = query_node->getOrderBy().getNodes();
        if (order_by_nodes.empty())
            return;

        const auto * sort_node = order_by_nodes.front()->as<SortNode>();
        if (!sort_node || sort_node->getSortDirection() != SortDirection::ASCENDING)
            return;

        const auto * dist_function = sort_node->getExpression()->as<FunctionNode>();
        if (!dist_function || dist_function->getFunctionName() != metric_name)
            return;

        const auto & dist_arguments = dist_function->getArguments().getNodes();
        if (dist_arguments.size() != 2)
            return;

        /// arg0 = the data table's vector column; arg1 = the query vector. The query vector is copied into the centroids
        /// subquery, so it must not read columns (neither of the table nor of an outer query, which the centroids subquery can not
        /// see), and must be deterministic across queries: otherwise the clusters would be chosen for another vector than the one of
        /// the ORDER BY.
        auto data_table_expression = query_node->getJoinTreeNodeTyped();
        const auto * vec_column = dist_arguments[0]->as<ColumnNode>();
        if (!vec_column || vec_column->getColumnName() != vec_column_name
            || vec_column->getColumnSourceOrNull().get() != data_table_expression.get())
            return;

        QueryTreeNodePtr query_vector = dist_arguments[1]->clone();
        replaceConstantsByValues(query_vector, context);
        if (readsColumns(query_vector) || !isDeterministic(query_vector) || callsQueryLocalFunction(query_vector))
            return;

        /// Filters of the query (in WHERE or PREWHERE, from row policies or additional_table_filters, also on the cluster id
        /// column) apply to the rows of the probed clusters, like for any other query: a search of chosen clusters uses
        /// ivf_nprobe = 0.

        /// Resolve the data table's cid column (for the outer IN predicate).
        const auto data_columns = data_metadata->getColumns().getAllPhysical();
        auto data_cid = findColumn(data_columns, cid_column_name);
        if (!data_cid)
            return;

        /// The filter by cluster reads the cid column, which the query itself does not ask for: a user who may not read it is
        /// not refused, the query is just not rewritten.
        const StorageID data_table_id = table_node->getStorageID();
        if (!context->getAccess()->isGranted(AccessType::SELECT, data_table_id.database_name, data_table_id.table_name, cid_column_name))
            return;

        /// The centroids are in the hidden table owned by the table.
        const StorageID centroids_id = getIvfCentroidsTableID(table_node->getStorageID());
        auto centroids_storage = DatabaseCatalog::instance().tryGetTable(centroids_id, context);
        if (!centroids_storage)
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "Centroids table {} of IVF table {} does not exist", centroids_id.getNameForLogs(), table_node->getStorageID().getNameForLogs());

        /// Until the centroids are trained there are no clusters to prune by, and every row must be read.
        const auto centroids_rows = centroids_storage->totalRows(context);
        if (!centroids_rows || *centroids_rows == 0)
            return;

        auto centroids_table_node = std::make_shared<TableNode>(centroids_storage, context);
        auto centroids_columns = centroids_table_node->getStorageSnapshot()->metadata->getColumns().getAllPhysical();

        /// Structure of the centroids table: see getIvfCentroidsTableID.
        auto centroid_cid = findColumn(centroids_columns, "cid");
        auto centroid_vec = findColumn(centroids_columns, "vec");
        auto centroid_level = findColumn(centroids_columns, "level");
        chassert(centroid_cid && centroid_vec && centroid_level);

        /// Only the leaves (level 0) are clusters of the table. Upper levels are not used for search yet.
        auto make_leaf_filter = [&](const std::shared_ptr<TableNode> & centroids_table_expression)
        {
            auto level_node = std::make_shared<ColumnNode>(*centroid_level, centroids_table_expression);
            auto zero_node = std::make_shared<ConstantNode>(Field(UInt64(0)), std::make_shared<DataTypeUInt8>());
            auto equals_function = std::make_shared<FunctionNode>("equals");
            equals_function->getArguments().getNodes() = {level_node, zero_node};
            resolveOrdinaryFunctionNodeByName(*equals_function, "equals", context);
            return equals_function;
        };

        /// Build: SELECT cid, metric(vec, q) FROM centroids WHERE level = 0 ORDER BY metric(vec, q) ASC LIMIT nprobe
        /// A plain ORDER BY ... LIMIT over the centroids, so that the search can use the HNSW index of the centroids table.
        auto centroid_cid_node = std::make_shared<ColumnNode>(*centroid_cid, centroids_table_node);
        auto centroid_vec_node = std::make_shared<ColumnNode>(*centroid_vec, centroids_table_node);

        auto sub_dist_function = std::make_shared<FunctionNode>(metric_name);
        sub_dist_function->getArguments().getNodes() = {centroid_vec_node, query_vector->clone()};
        resolveOrdinaryFunctionNodeByName(*sub_dist_function, metric_name, context);

        auto sub_sort_node = std::make_shared<SortNode>(sub_dist_function->clone(), SortDirection::ASCENDING);

        auto subquery_node = std::make_shared<QueryNode>(Context::createCopy(context));
        subquery_node->getJoinTreeNode() = centroids_table_node;
        subquery_node->getProjection().getNodes() = {centroid_cid_node, sub_dist_function};
        subquery_node->resolveProjectionColumns({*centroid_cid, NameAndTypePair{"distance", sub_dist_function->getResultType()}});
        subquery_node->getOrderBy().getNodes().push_back(sub_sort_node);
        subquery_node->getLimit() = std::make_shared<ConstantNode>(Field(nprobe), std::make_shared<DataTypeUInt64>());
        subquery_node->getWhere() = make_leaf_filter(centroids_table_node);

        /// Find the nearest clusters now and filter by them as a constant. The centroids table is read with the grants of the user,
        /// who needs SELECT on it.
        auto internal_context = Context::createCopy(context);
        internal_context->makeQueryContext();
        internal_context->setCurrentQueryId({});
        /// The cluster ids are not the result of the user's query, whose limits must not cut them short or reject them.
        removeResultSettingsForIvfInternalQuery(internal_context);
        Array cluster_ids;
        {
            /// Executed in a thread group of its own query context, which parts of the execution find through the thread.
            auto thread_group = ThreadGroup::createForQuery(internal_context);
            ThreadGroupSwitcher switcher(thread_group, ThreadName::BACKGROUND_QUERY, /*allow_existing_group=*/ true);
            auto io = executeQuery(subquery_node->toAST()->formatWithSecretsOneLine(), internal_context, QueryFlags{.internal = true}).second;
            PullingPipelineExecutor executor(io.pipeline);
            /// The rows come nearest first. With epsilon > 0 only the centroids within (1 + epsilon) times the distance of the
            /// nearest one are kept.
            std::optional<Float64> max_distance;
            Block block;
            while (executor.pull(block))
            {
                const auto & cids = block.getByPosition(0).column;
                const auto & distances = block.getByPosition(1).column;
                for (size_t row = 0; row < cids->size(); ++row)
                {
                    const Float64 distance = distances->getFloat64(row);
                    if (!max_distance)
                        max_distance = epsilon > 0 ? (1 + epsilon) * distance : std::numeric_limits<Float64>::infinity();
                    if (distance > *max_distance)
                        break;
                    cluster_ids.push_back(cids->getUInt(row));
                }
            }
            io.onFinish();
        }
        if (cluster_ids.empty())
            return;

        /// Build: cid IN [cluster ids]
        auto in_function_name = getInFunctionNameForPassCreatedNode("in", data_cid->type, context);
        if (!in_function_name)
            return;

        auto data_cid_node = std::make_shared<ColumnNode>(*data_cid, data_table_expression);
        auto in_function_node = std::make_shared<FunctionNode>(*in_function_name);
        in_function_node->markAsOperator();
        QueryTreeNodePtr cluster_ids_node = std::make_shared<ConstantNode>(
            Field(std::move(cluster_ids)), std::make_shared<DataTypeArray>(data_cid->type));
        in_function_node->getArguments().getNodes() = {data_cid_node, cluster_ids_node};
        resolveOrdinaryFunctionNodeByName(*in_function_node, *in_function_name, context);

        /// AND it into the existing WHERE (or set it if there is none).
        QueryTreeNodePtr predicate = in_function_node;
        if (query_node->hasWhere())
        {
            auto and_function_node = std::make_shared<FunctionNode>("and");
            and_function_node->getArguments().getNodes() = {query_node->getWhere(), predicate};
            resolveOrdinaryFunctionNodeByName(*and_function_node, "and", context);
            query_node->getWhere() = and_function_node;
        }
        else
        {
            query_node->getWhere() = predicate;
        }
    }
};

}

void IvfClusterPruningPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    IvfClusterPruningVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
