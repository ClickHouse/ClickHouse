#include <Analyzer/Passes/IVFClusterPruningPass.h>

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
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>

#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>

#include <Core/Settings.h>

#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/IVFOrganization.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageProxy.h>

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
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_TABLE;
}

namespace
{

/// Replaces the constants in the subtree of node by their values. A constant keeps the expression it was computed from, and the result
/// of a scalar subquery of a type which is not turned into a constant (e.g. an array) is a reference to the scalars of this query,
/// __getScalar('<hash>'): both are replaced by the value.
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

class IVFClusterPruningVisitor : public InDepthQueryTreeVisitorWithContext<IVFClusterPruningVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<IVFClusterPruningVisitor>;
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
        if (!data_metadata->hasIVFOrganization())
            return;

        const IVFOrganization organization = parseIVFOrganization(data_metadata->getIVFOrganizationAST());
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

        /// arg0 = the data table's vector column; arg1 = the query vector, which must be a constant (a literal, a query parameter, the
        /// result of a scalar subquery or a constant expression), since the nearest clusters are found before the query runs.
        auto data_table_expression = query_node->getJoinTreeNodeTyped();
        const auto * vec_column = dist_arguments[0]->as<ColumnNode>();
        if (!vec_column || vec_column->getColumnName() != vec_column_name
            || vec_column->getColumnSourceOrNull().get() != data_table_expression.get())
            return;

        QueryTreeNodePtr query_vector = dist_arguments[1]->clone();
        replaceConstantsByValues(query_vector, context);
        /// A reference vector which is not an array (e.g. NULL) is left to the distance function.
        const auto * query_vector_constant = query_vector->as<ConstantNode>();
        if (!query_vector_constant || !typeid_cast<const DataTypeArray *>(query_vector_constant->getResultType().get()))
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

        /// Until the centroids are trained there are no clusters to prune by, and every row must be read.
        const StorageID centroids_id = getIVFCentroidsTableID(data_table_id);
        auto centroids_storage = DatabaseCatalog::instance().tryGetTable(centroids_id, context);
        if (!centroids_storage)
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "Centroids table {} of IVF table {} does not exist", centroids_id.getNameForLogs(), data_table_id.getNameForLogs());
        /// A table of a database with lazy loading is a proxy, which does not know its rows until it is loaded.
        const auto centroids_table = castStorage<MergeTreeData>(centroids_storage, DeferredTable::Load);
        if (!centroids_table)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Centroids table {} is not a MergeTree table", centroids_id.getNameForLogs());
        const auto centroids_rows = centroids_table->totalRows(context);
        if (!centroids_rows || *centroids_rows == 0)
            return;

        /// Find the nearest clusters now with the centroids of the table in memory, and filter by them as a constant.
        const DataTypePtr string_type = make_intrusive<DataTypeString>();
        const DataTypePtr uint64_type = make_intrusive<DataTypeUInt64>();
        const DataTypePtr float64_type = make_intrusive<DataTypeFloat64>();
        const auto & vector_type = query_vector_constant->getResultType();
        ColumnsWithTypeAndName arguments{
            {vector_type->createColumnConst(1, query_vector_constant->getValue()), vector_type, "vec"},
            {string_type->createColumnConst(1, toString(data_table_id.uuid)), string_type, "table_uuid"},
            {uint64_type->createColumnConst(1, nprobe), uint64_type, "nprobe"},
            {float64_type->createColumnConst(1, epsilon), float64_type, "epsilon"}};
        const auto probe = FunctionFactory::instance().get("__ivfProbe", context)->build(arguments);
        const ColumnPtr probed = probe->execute(arguments, probe->getResultType(), 1, /*dry_run=*/ false);
        Array cluster_ids = (*probed)[0].safeGet<Array>();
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
            Field(std::move(cluster_ids)), make_intrusive<DataTypeArray>(data_cid->type));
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

void IVFClusterPruningPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    IVFClusterPruningVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
