#include <Analyzer/Passes/SubcolumnPushdownPass.h>

#include <map>
#include <optional>
#include <unordered_map>
#include <unordered_set>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Utils.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/StorageFile.h>
#include <Storages/StorageURL.h>
#include <Storages/StorageSnapshot.h>

#include <boost/algorithm/string/predicate.hpp>

namespace DB
{

namespace Setting
{
    extern const SettingsBool apply_mutations_on_fly;
    extern const SettingsBool group_by_use_nulls;
    extern const SettingsUInt64 max_subquery_depth;
    extern const SettingsBool optimize_push_subcolumns_into_subqueries;
}

namespace
{

/// Information about a getSubcolumn call that can be optimized
struct SubcolumnAccess
{
    QueryTreeNodePtr * node_to_replace;       /// Pointer to the node location to replace
    ColumnNode * column_node;                 /// The column being accessed (first arg of getSubcolumn)
    String base_column_name;                  /// Name of the base column (e.g., "tup")
    String subcolumn_name;                    /// Name of the subcolumn (e.g., "a")
    String full_subcolumn_name;               /// Full name (e.g., "tup.a")
    DataTypePtr subcolumn_type;               /// Type of the subcolumn
    size_t projection_index;                  /// Index of base column in the source query's projection
};

/// A column source is either a `TableNode` (`FROM t`) or a `TableFunctionNode` (`FROM file(...)`).
/// Returns nullptr for anything else, and for an unresolved table function, which carries no storage.
StorageSnapshotPtr getStorageSnapshotForColumnSource(const QueryTreeNodePtr & column_source)
{
    if (const auto * table_node = column_source->as<TableNode>())
        return table_node->getStorageSnapshot();
    if (const auto * table_function_node = column_source->as<TableFunctionNode>(); table_function_node && table_function_node->isResolved())
        return table_function_node->getStorageSnapshot();
    return nullptr;
}

/// Whether a storage that serves only tuple elements (see `IStorage::supportsOptimizationToTupleElementSubcolumns`),
/// such as `file`, `url` or object storages, can serve `<column>.<subcolumn_name>` as the element `subcolumn_name`
/// of the tuple `column`. Such a storage matches the flattened name against the schema of the file by string, so
/// the same guards apply as for `tupleElement` in `FunctionToSubcolumnsPass`: the element has to be named
/// explicitly, the name must not be ambiguous after flattening, and no column of the storage may claim the
/// flattened name, not even up to case.
bool storageCanReadTupleElement(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column, const String & subcolumn_name)
{
    if (!storage_snapshot->storage.supportsOptimizationToTupleElementSubcolumns())
        return false;

    /// A `Nullable(Tuple(...))` is not accepted: the element of a NULL tuple is not the same in every reader.
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(column.type.get());
    if (!tuple_type || !tuple_type->hasExplicitNames())
        return false;

    /// A nested element (`tup.a.b`) or a dotted element name can be bound to a different path of the file schema.
    if (subcolumn_name.contains('.') || !tuple_type->tryGetPositionByName(subcolumn_name))
        return false;

    for (const auto & element_name : tuple_type->getElementNames())
    {
        if (element_name != subcolumn_name && boost::iequals(element_name, subcolumn_name))
            return false;
    }

    const String full_subcolumn_name = column.name + "." + subcolumn_name;
    for (const auto & storage_column : storage_snapshot->getColumns(GetColumnsOptions::All))
    {
        if (boost::iequals(storage_column.name, full_subcolumn_name))
            return false;
    }

    return true;
}

bool isSameSubstream(const ISerialization::Substream & lhs, const ISerialization::Substream & rhs)
{
    return lhs.type == rhs.type && lhs.name_of_substream == rhs.name_of_substream
        && lhs.variant_element_name == rhs.variant_element_name
        && lhs.object_path_name == rhs.object_path_name && lhs.bucket == rhs.bucket;
}

/// Subcolumn names are flat, so `<column>.<subcolumn_name>` is not necessarily the subcolumn `subcolumn_name` of
/// `column` in the storage: a declared column wins over a subcolumn with the same name (`n Nullable(Int32)` next to
/// `` `n.null` UInt8 ``), and a column whose name is a prefix can serve it as well. Resolve the name against the
/// storage and check that it is the same substream of the same column with the expected type, as
/// `FunctionToSubcolumnsPass` does.
bool storageResolvesToSubcolumn(
    const StorageSnapshotPtr & storage_snapshot,
    const NameAndTypePair & column_in_table,
    const String & subcolumn_name,
    const DataTypePtr & subcolumn_type)
{
    auto resolved = storage_snapshot->tryGetColumn(
        GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), column_in_table.name + "." + subcolumn_name);
    if (!resolved || !resolved->isSubcolumn() || resolved->getNameInStorage() != column_in_table.getNameInStorage())
        return false;

    if (!resolved->type->equals(*subcolumn_type))
        return false;

    auto resolved_info = resolved->getTypeInStorage()->tryGetSubcolumnInfo(resolved->getSubcolumnName());
    if (!resolved_info)
        return false;

    /// The expected path is the path of the column itself (empty if it is not a subcolumn) followed by the path
    /// of `subcolumn_name` inside of it.
    ISerialization::SubstreamPath expected_path;
    if (column_in_table.isSubcolumn())
    {
        auto column_info = column_in_table.getTypeInStorage()->tryGetSubcolumnInfo(column_in_table.getSubcolumnName());
        if (!column_info)
            return false;
        expected_path = column_info->substreams_path;
    }

    auto subcolumn_info = column_in_table.type->tryGetSubcolumnInfo(subcolumn_name);
    if (!subcolumn_info)
        return false;
    expected_path.insert(expected_path.end(), subcolumn_info->substreams_path.begin(), subcolumn_info->substreams_path.end());

    const auto & resolved_path = resolved_info->substreams_path;
    return resolved_path.size() == expected_path.size()
        && std::equal(resolved_path.begin(), resolved_path.end(), expected_path.begin(), isSameSubstream);
}

/// A subcolumn of a column with dynamic subcolumns (`JSON`, `Dynamic`) read from a part that stores the column under
/// a different type is not necessarily the subcolumn of the converted column: after a lazy `JSON` type hint change
/// (`enable_json_lazy_type_hints`) reading the whole column converts the old typed path to a dynamic path, while
/// reading the subcolumn exposes the old type. So the subcolumn is pushed down only if every part of a `MergeTree`
/// stores the column under exactly the type of the table metadata. Other storages that can hide such parts behind
/// them (`Distributed`, `Merge`, `Buffer`, ...) are not accepted.
bool storageReadsDynamicSubcolumnWithoutConversion(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column_in_table)
{
    const auto & type_in_storage = column_in_table.getTypeInStorage();
    if (!type_in_storage->hasDynamicSubcolumns())
        return true;

    const auto & storage = storage_snapshot->storage;
    /// NOLINT(storage-cast): a lazily loaded table is a proxy whose snapshot carries no parts, so it must fail this cast and be rejected.
    if (!dynamic_cast<const MergeTreeData *>(&storage))
    {
        const auto & name = storage.getName();
        return name == "Memory" || name == "Log" || name == "TinyLog" || name == "StripeLog";
    }

    const auto * snapshot_data = dynamic_cast<const MergeTreeData::SnapshotData *>(storage_snapshot->data.get());
    if (!snapshot_data || !snapshot_data->parts)
        return false;

    const auto & name_in_storage = column_in_table.getNameInStorage();
    for (const auto & part : *snapshot_data->parts)
    {
        auto column_in_part = part.data_part->getColumns().tryGetByName(name_in_storage);
        if (column_in_part && !column_in_part->type->equals(*type_in_storage))
            return false;
    }

    return true;
}

/// Whether the column may be changed on the fly while it is read, by the pending mutations applied with
/// `apply_mutations_on_fly`. The reader applies such a change to the whole column, but not to a subcolumn read
/// directly: after a pending `ALTER TABLE t UPDATE tup = tuple(42, 'z')` reading `tup.a` still exposes the old
/// value. The columns updated by patch parts are rejected as well, because the snapshot reports them together.
/// A `MATERIALIZED` column is recalculated by the reader when a column its expression depends on (directly or
/// through other `MATERIALIZED` columns) is changed on the fly, so such a column is rejected too.
/// Other storages that can read a `MergeTree` behind them (`Distributed`, `Merge`, `Buffer`, ...) are not accepted
/// when mutations are applied on the fly.
bool storageMayChangeColumnOnFly(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column_in_table, const ContextPtr & context)
{
    const auto & storage = storage_snapshot->storage;
    /// NOLINT(storage-cast): a lazily loaded table is a proxy whose snapshot carries no mutations, so it must fail this cast.
    if (!dynamic_cast<const MergeTreeData *>(&storage))
        return context->getSettingsRef()[Setting::apply_mutations_on_fly];

    const auto * snapshot_data = dynamic_cast<const MergeTreeData::SnapshotData *>(storage_snapshot->data.get());
    if (!snapshot_data || !snapshot_data->mutations_snapshot)
        return context->getSettingsRef()[Setting::apply_mutations_on_fly];

    const auto columns_changed_on_fly = snapshot_data->mutations_snapshot->getColumnsChangedOnFly();
    if (columns_changed_on_fly.empty())
        return false;

    const auto & name_in_storage = column_in_table.getNameInStorage();
    if (columns_changed_on_fly.contains(name_in_storage))
        return true;

    /// The same check `AlterConversions` uses to decide which `MATERIALIZED` columns to recalculate for a read.
    MaterializedColumnDependencies materialized_dependencies(storage_snapshot->metadata->getColumns(), context);
    return !materialized_dependencies.findColumnsToRecalculate(name_in_storage, columns_changed_on_fly).empty();
}

/// Whether the column is used by the primary key, the partition key, a secondary index or a projection of the storage.
/// Index analysis matches the key expressions against the expressions of the query, so a key defined over
/// `getSubcolumn(tup, 'a')` (or over `tup` itself) is not matched by a direct read of the column `tup.a`,
/// and the index would no longer prune anything. This is the same gate `FunctionToSubcolumnsPass` applies.
bool isKeyColumn(const StorageMetadataPtr & metadata, const NameAndTypePair & column_in_table)
{
    NameSet names{column_in_table.name, column_in_table.getNameInStorage()};
    auto contains_any = [&](const Names & key_columns)
    {
        for (const auto & key_column : key_columns)
            if (names.contains(key_column))
                return true;
        return false;
    };

    if (contains_any(metadata->getColumnsRequiredForPrimaryKey()) || contains_any(metadata->getColumnsRequiredForPartitionKey()))
        return true;

    for (const auto & index : metadata->getSecondaryIndices())
        if (contains_any(index.expression->getRequiredColumns()))
            return true;

    /// Projections are matched against the expressions of the query in the same way: a projection over
    /// `getSubcolumn(tup, 'a')` would not be selected for a query reading `tup.a` directly.
    for (const auto & projection : metadata->getProjections())
        if (contains_any(projection.getRequiredColumns()))
            return true;

    return false;
}

/// Whether the storage reads the data it stores itself, so that its own metadata describes what is read.
/// A forwarding storage (`Merge`, `Buffer`, `MaterializedView`, `Alias`, `Distributed`, a lazily loaded table,
/// ...) passes the flattened name `tup.a` to the underlying tables, where it can resolve to a different column
/// (a declared column `` `tup.a` ``), to a column of a different type that the forwarding storage would have
/// converted as a whole, or to a column used by a primary key or skip index that the metadata of the forwarding
/// storage does not have, so that the index would no longer be used. None of this can be checked from the
/// metadata of the forwarding storage, so such storages are not accepted.
bool storageReadsItsOwnData(const IStorage & storage)
{
    /// NOLINT(storage-cast): a lazily loaded table is a proxy that forwards the read, so it must fail this cast and be rejected.
    if (dynamic_cast<const MergeTreeData *>(&storage))
        return true;

    /// NOLINT(storage-cast): as above, a proxy in front of these storages forwards the read and must fail the cast.
    if (dynamic_cast<const StorageFile *>(&storage) || dynamic_cast<const IStorageURLBase *>(&storage)
        || dynamic_cast<const StorageObjectStorage *>(&storage)) /// NOLINT(storage-cast)
        return true;

    const auto & name = storage.getName();
    return name == "Memory" || name == "Log" || name == "TinyLog" || name == "StripeLog";
}

/// Whether the storage behind `proj_column` can serve its subcolumn `subcolumn_name` directly. This is the same
/// gate `FunctionToSubcolumnsPass` applies before reading a subcolumn instead of the whole column: some storages
/// (system tables, ...) report `supportsOptimizationToSubcolumns` = false, others (`file`, `url`, ...) can serve
/// only tuple elements, virtual columns and columns the storage does not know under that exact type cannot be
/// read as subcolumns either.
bool storageCanReadSubcolumn(
    const ColumnNode & proj_column,
    const String & subcolumn_name,
    const DataTypePtr & subcolumn_type,
    const QueryTreeNodePtr & proj_source,
    const ContextPtr & context)
{
    auto storage_snapshot = getStorageSnapshotForColumnSource(proj_source);
    if (!storage_snapshot)
        return false;

    const auto & storage = storage_snapshot->storage;

    if (!storageReadsItsOwnData(storage))
        return false;

    /// The storage is replaced with the view source only after the passes, see `FunctionToSubcolumnsPass`.
    auto view_source = context->getViewSource();
    if (view_source && view_source->getStorageID().getFullNameNotQuoted() == storage.getStorageID().getFullNameNotQuoted())
        return false;

    const auto & column = proj_column.getColumn();
    if (storage_snapshot->metadata->isVirtualColumn(column.name))
        return false;

    auto column_in_table = storage_snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), column.name);
    if (!column_in_table || !column_in_table->type->equals(*column.type))
        return false;

    if (storageMayChangeColumnOnFly(storage_snapshot, *column_in_table, context))
        return false;

    if (isKeyColumn(storage_snapshot->metadata, *column_in_table))
        return false;

    if (storage.supportsOptimizationToSubcolumns())
        return storageResolvesToSubcolumn(storage_snapshot, *column_in_table, subcolumn_name, subcolumn_type)
            && storageReadsDynamicSubcolumnWithoutConversion(storage_snapshot, *column_in_table);

    return storageCanReadTupleElement(storage_snapshot, column, subcolumn_name);
}

bool columnSourceHasFinal(const QueryTreeNodePtr & column_source)
{
    if (const auto * table_node = column_source->as<TableNode>())
        return table_node->hasTableExpressionModifiers() && table_node->getTableExpressionModifiers()->hasFinal();
    if (const auto * table_function_node = column_source->as<TableFunctionNode>())
        return table_function_node->hasTableExpressionModifiers() && table_function_node->getTableExpressionModifiers()->hasFinal();
    return false;
}

/// Check if a projection column can be optimized and return the new projection node.
/// Returns nullptr if optimization is not possible.
/// `context` must be the context of the source query the projection column belongs to: the table is read
/// with its settings (`apply_mutations_on_fly`, ...), which can differ from the settings of the outer query.
QueryTreeNodePtr tryCreateSubcolumnProjectionNode(
    const ColumnNode * proj_column,
    const String & subcolumn_name,
    DataTypePtr subcolumn_type,
    ContextPtr context)
{
    auto proj_source = proj_column->getColumnSourceOrNull();

    /// The projection column must have a valid source to determine how to create the subcolumn node
    if (!proj_source)
        return nullptr;

    auto proj_source_type = proj_source->getNodeType();

    /// Case 1: Projection column comes directly from a table or table function.
    /// We can create a direct ColumnNode for the subcolumn (e.g., tup.a) if the storage supports it.
    if (proj_source_type == QueryTreeNodeType::TABLE || proj_source_type == QueryTreeNodeType::TABLE_FUNCTION)
    {
        /// Some storage engines don't support subcolumn optimization (e.g., system tables), or support it only
        /// for tuple elements (e.g., `file`). Skip optimization for those to avoid errors.
        /// With `FINAL` the rows are merged by the engine, and the merge of a subcolumn is not necessarily that
        /// subcolumn of the merge of the column (`SimpleAggregateFunction(sumMap, ...)`, `CoalescingMergeTree`),
        /// see `FunctionToSubcolumnsPass`.
        if (proj_column->hasExpression() || columnSourceHasFinal(proj_source)
            || !storageCanReadSubcolumn(*proj_column, subcolumn_name, subcolumn_type, proj_source, context))
            return nullptr;

        /// The name has to be built from the name of the column in the table, which is not necessarily
        /// the name the subquery exposes it under (`SELECT v AS u FROM t` has to read `v.a`, not `u.a`).
        NameAndTypePair subcolumn_name_and_type{proj_column->getColumnName() + "." + subcolumn_name, subcolumn_type};
        return std::make_shared<ColumnNode>(subcolumn_name_and_type, proj_source);
    }
    /// Case 2: Projection column comes from a nested subquery or union.
    /// We need to create a getSubcolumn function call, which is pushed further down when the pass is run
    /// on the rewritten source query, see `SubcolumnPushdownPass::run`.
    else if (proj_source_type == QueryTreeNodeType::QUERY || proj_source_type == QueryTreeNodeType::UNION)
    {
        auto get_subcolumn_func = std::make_shared<FunctionNode>("getSubcolumn");
        auto & func_args = get_subcolumn_func->getArguments().getNodes();
        func_args.push_back(proj_column->clone());
        func_args.push_back(std::make_shared<ConstantNode>(subcolumn_name));

        auto func = FunctionFactory::instance().get("getSubcolumn", context);
        get_subcolumn_func->resolveAsFunction(func->build(get_subcolumn_func->getArgumentColumns()));
        return get_subcolumn_func;
    }

    return nullptr;
}

/// Whether the join tree contains an outer join. The columns of the side that can be unmatched get default
/// values (or NULLs with `join_use_nulls`) generated by the join, and a subcolumn of such a value is not
/// necessarily the default value of the subcolumn: the `null` subcolumn of a generated NULL is 1, while a
/// generated `UInt8` is 0, and `size0` of an `Array` stays non-Nullable while a generated `UInt64` would not.
/// So the subcolumn can't be read from the table below the join.
bool joinTreeHasOuterJoin(const QueryTreeNodePtr & join_tree)
{
    if (!join_tree)
        return false;

    if (const auto * join_node = join_tree->as<JoinNode>())
    {
        if (isLeftOrFull(join_node->getKind()) || isRightOrFull(join_node->getKind()))
            return true;
        return joinTreeHasOuterJoin(join_node->getLeftTableExpressionNode()) || joinTreeHasOuterJoin(join_node->getRightTableExpressionNode());
    }

    if (const auto * array_join_node = join_tree->as<ArrayJoinNode>())
        return joinTreeHasOuterJoin(array_join_node->getTableExpressionNode());

    if (const auto * cross_join_node = join_tree->as<CrossJoinNode>())
    {
        for (const auto & table_expression : cross_join_node->getTableExpressions())
        {
            if (joinTreeHasOuterJoin(table_expression))
                return true;
        }
        return false;
    }

    return false;
}

/// Check that rewriting the projection of `source_query` cannot change the rows it produces.
/// `DISTINCT`, `GROUP BY`, `LIMIT BY` and window functions all key off the projected expressions,
/// so replacing a column with one of its subcolumns there would silently change the result
/// (`SELECT DISTINCT tup` and `SELECT DISTINCT tup.a` are not the same query), or leave the
/// subcolumn outside of the grouping keys, which is not a valid query at all.
/// `INTERPOLATE` targets are projection columns as well, so dropping one from the projection
/// would leave a dangling target (`Missing column 'tup' as an INTERPOLATE expression target`).
/// `WITH FILL` generates rows with default values of the projected columns, and the default value of a subcolumn is
/// not necessarily that subcolumn of the default value of the column: a filled `Nullable` column is NULL, so its
/// `null` subcolumn is 1, while a filled `UInt8` column is 0.
bool isSourceQuerySafeToRewrite(const QueryNode & source_query)
{
    if (source_query.hasOrderBy())
    {
        for (const auto & sort_node : source_query.getOrderBy().getNodes())
        {
            if (sort_node->as<const SortNode &>().withFill())
                return false;
        }
    }

    if (joinTreeHasOuterJoin(source_query.getJoinTreeNode()))
        return false;

    return !source_query.isDistinct()
        && !source_query.hasGroupBy()
        && !source_query.isGroupByAll()
        && !source_query.isGroupByWithTotals()
        && !source_query.isGroupByWithRollup()
        && !source_query.isGroupByWithCube()
        && !source_query.isGroupByWithGroupingSets()
        && !source_query.hasLimitBy()
        && !source_query.isLimitByAll()
        && !source_query.hasWindow()
        && !source_query.hasQualify()
        && !source_query.hasInterpolate();
}

bool isRewritableUnion(const UnionNode & node)
{
    return node.getUnionMode() == SelectUnionMode::UNION_ALL
        && !node.isRecursiveCTE()
        && !node.isMaterialized()
        && !node.isCorrelated();
}

using NodeSet = std::unordered_set<const IQueryTreeNode *>;

void collectSubcolumnAccessesExposedToAggregation(const QueryTreeNodePtr & node, const QueryTreeNodes & group_by_keys, NodeSet & exposed)
{
    if (!node)
        return;

    /// An expression that is a grouping key is fine as it is, and so is everything below it.
    for (const auto & key : group_by_keys)
    {
        if (node->isEqual(*key))
            return;
    }

    if (const auto * function_node = node->as<FunctionNode>())
    {
        /// The arguments of an aggregate function are evaluated before the aggregation.
        if (function_node->isAggregationCall())
            return;

        /// The arguments are traversed as well: in `getSubcolumn(getSubcolumn(r, 'a'), 'b')` the outer call can't be
        /// rewritten, but the inner one could, and it is exposed to the aggregation just the same.
        if (function_node->getFunctionName() == "getSubcolumn")
            exposed.insert(node.get());
    }

    /// A nested query is its own scope.
    auto node_type = node->getNodeType();
    if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
        return;

    for (const auto & child : node->getChildren())
        collectSubcolumnAccessesExposedToAggregation(child, group_by_keys, exposed);
}

/// In an aggregating query, an expression that is evaluated after the aggregation (the projection, `HAVING`,
/// `ORDER BY`, `LIMIT AFTER`/`LIMIT UNTIL`, window definitions, ...) must be a grouping key, a function of grouping keys, or an aggregate.
/// `tup.a` is a function of the key `tup`, but the plain column `tup.a` that the rewrite would turn it into is
/// not, so such a query would fail to plan (`Not found column tup.a in block`). Collect the `getSubcolumn`
/// nodes of `query` that are in such a position and are neither a grouping key themselves nor an argument of
/// an aggregate function: those must be left alone.
NodeSet collectSubcolumnAccessesExposedToAggregation(const QueryNode & query)
{
    NodeSet exposed;

    if (!query.hasGroupBy() && !query.isGroupByAll())
        return exposed;

    /// With `GROUPING SETS` the keys are nested one level deeper.
    QueryTreeNodes group_by_keys;
    for (const auto & key : query.getGroupBy().getNodes())
    {
        if (const auto * key_list = key->as<ListNode>(); key_list && query.isGroupByWithGroupingSets())
            group_by_keys.insert(group_by_keys.end(), key_list->getNodes().begin(), key_list->getNodes().end());
        else
            group_by_keys.push_back(key);
    }

    for (const auto & section : {query.getProjectionNode(), query.getHaving(), query.getWindowNode(), query.getQualify(),
                                 query.getOrderByNode(), query.getInterpolate(), query.getLimitByNode(),
                                 query.getLimitAfter(), query.getLimitUntil()})
        collectSubcolumnAccessesExposedToAggregation(section, group_by_keys, exposed);

    /// With `group_by_use_nulls` and `ROLLUP`/`CUBE`/`GROUPING SETS` a reference to a grouping key after the
    /// aggregation is a separate Nullable copy of the key, which was collected as exposed above and stays as it is.
    /// The key itself must stay as it is too, otherwise the two would no longer refer to the same column.
    if ((query.isGroupByWithRollup() || query.isGroupByWithCube() || query.isGroupByWithGroupingSets())
        && query.getContext()->getSettingsRef()[Setting::group_by_use_nulls])
        collectSubcolumnAccessesExposedToAggregation(query.getGroupByNode(), {}, exposed);

    return exposed;
}

/// The same for every query in the tree. Only a source that is the join tree of the query the pass runs on is
/// rewritten, but a column of that source can also be read from a nested query (a correlated reference), so the
/// aggregation of every scope has to be taken into account.
void collectSubcolumnAccessesExposedToAggregationInAllScopes(const QueryTreeNodePtr & node, NodeSet & exposed)
{
    if (!node)
        return;

    if (const auto * query_node = node->as<QueryNode>())
        exposed.merge(collectSubcolumnAccessesExposedToAggregation(*query_node));

    for (const auto & child : node->getChildren())
        collectSubcolumnAccessesExposedToAggregationInAllScopes(child, exposed);
}

/// A column of an outer query that a subquery lists among its correlated columns must not be replaced by a
/// subcolumn inside that subquery: the list would keep naming the whole column, and decorrelation would then
/// look for the subcolumn in a join that carries only the whole column (`NOT_FOUND_COLUMN_IN_BLOCK`).
/// `FunctionToSubcolumnsPass` keeps away from such columns for the same reason. Collect the `getSubcolumn`
/// nodes whose column is a correlated column of one of the enclosing queries: those must be left alone.
using CorrelatedColumns = std::vector<std::pair<const IQueryTreeNode *, String>>;

void collectSubcolumnAccessesOfCorrelatedColumns(const QueryTreeNodePtr & node, CorrelatedColumns & correlated_columns, NodeSet & exposed)
{
    if (!node)
        return;

    const ListNode * node_correlated_columns = nullptr;
    if (const auto * query_node = node->as<QueryNode>())
        node_correlated_columns = &query_node->getCorrelatedColumns();
    else if (const auto * union_node = node->as<UnionNode>())
        node_correlated_columns = &union_node->getCorrelatedColumns();

    size_t correlated_columns_size_before = correlated_columns.size();
    if (node_correlated_columns)
    {
        for (const auto & correlated_column : node_correlated_columns->getNodes())
        {
            const auto * column_node = correlated_column->as<ColumnNode>();
            if (!column_node)
                continue;

            auto column_source = column_node->getColumnSourceOrNull();
            if (column_source)
                correlated_columns.emplace_back(column_source.get(), column_node->getColumnName());
        }
    }

    if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->getFunctionName() == "getSubcolumn")
    {
        const auto & args = function_node->getArguments().getNodes();
        if (!args.empty())
        {
            if (const auto * column_node = args[0]->as<ColumnNode>())
            {
                auto column_source = column_node->getColumnSourceOrNull();
                for (const auto & [correlated_column_source, correlated_column_name] : correlated_columns)
                {
                    if (column_source.get() == correlated_column_source && column_node->getColumnName() == correlated_column_name)
                    {
                        exposed.insert(node.get());
                        break;
                    }
                }
            }
        }
    }

    for (const auto & child : node->getChildren())
        collectSubcolumnAccessesOfCorrelatedColumns(child, correlated_columns, exposed);

    correlated_columns.resize(correlated_columns_size_before);
}

/// Collect all getSubcolumn calls that can be optimized, plus all columns referencing each source.
/// Groups by source node so we can clone each source only once and update all references.
class CollectSubcolumnAccessesVisitor : public InDepthQueryTreeVisitor<CollectSubcolumnAccessesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitor<CollectSubcolumnAccessesVisitor>;

    CollectSubcolumnAccessesVisitor(NodeSet nodes_to_skip_, const IQueryTreeNode * rewritable_source_)
        : nodes_to_skip(std::move(nodes_to_skip_))
        , rewritable_source(rewritable_source_)
    {}

    void visitImpl(QueryTreeNodePtr & node)
    {
        /// Track all columns that reference subquery sources (needed to update sources after cloning)
        if (auto * column_node = node->as<ColumnNode>())
        {
            auto column_source = column_node->getColumnSourceOrNull();
            if (column_source && isQueryOrUnionNode(column_source.get()))
                all_columns_by_source[column_source.get()].push_back(column_node);
        }

        auto * function_node = node->as<FunctionNode>();

        /// We only optimize getSubcolumn function calls (e.g., getSubcolumn(tup, 'a') from tup.a access)
        if (!function_node || function_node->getFunctionName() != "getSubcolumn")
            return;

        auto & args = function_node->getArguments().getNodes();

        /// getSubcolumn must have exactly 2 arguments: the column and the subcolumn name
        if (args.size() != 2)
            return;

        /// This access is evaluated after an aggregation and is not a grouping key, or reads a correlated column, see above.
        if (nodes_to_skip.contains(node.get()))
            return;

        auto * column_node = args[0]->as<ColumnNode>();
        auto * subcolumn_name_node = args[1]->as<ConstantNode>();

        /// First arg must be a column, second must be a constant (the subcolumn name)
        if (!column_node || !subcolumn_name_node)
            return;

        /// The subcolumn name must be a string constant
        if (subcolumn_name_node->getValue().getType() != Field::Types::String)
            return;

        auto column_source = column_node->getColumnSourceOrNull();

        /// The column must have a valid source to push the optimization into
        if (!column_source)
            return;

        /// Only the source that is the root of the join tree of the query can be rewritten, see `SubcolumnPushdownPass::run`.
        /// Accesses of any other source (a joined subquery, a subquery in a nested scope) are not even validated:
        /// the validation is expensive for wide types, and its result would be thrown away.
        if (column_source.get() != rewritable_source)
            return;

        const String & base_column_name = column_node->getColumnName();
        const String subcolumn_name = subcolumn_name_node->getValue().safeGet<String>();
        const auto & column_type = column_node->getResultType();

        /// The same subcolumn is often accessed many times (`WITH tup.a AS x SELECT x AS c1, x AS c2, ...`).
        /// The validation depends only on the base column and the subcolumn name, so it is shared between the accesses.
        auto [validation_it, inserted] = validated_subcolumns.try_emplace(std::make_pair(base_column_name, subcolumn_name));
        auto & validation = validation_it->second;
        if (inserted || !(validation.column_type == column_type || validation.column_type->equals(*column_type)))
            validation = validateSubcolumnAccess(base_column_name, subcolumn_name, column_type);

        if (!validation.subcolumn_type)
            return;

        /// Record this access grouped by source for batch processing
        subcolumn_accesses_by_source[column_source.get()].push_back({
            .node_to_replace = &node,
            .column_node = column_node,
            .base_column_name = base_column_name,
            .subcolumn_name = subcolumn_name,
            .full_subcolumn_name = base_column_name + "." + subcolumn_name,
            .subcolumn_type = validation.subcolumn_type,
            .projection_index = validation.projection_index
        });
    }

    std::unordered_map<IQueryTreeNode *, std::vector<SubcolumnAccess>> & getSubcolumnAccessesBySource()
    {
        return subcolumn_accesses_by_source;
    }

    std::unordered_map<IQueryTreeNode *, std::vector<ColumnNode *>> & getAllColumnsBySource()
    {
        return all_columns_by_source;
    }

private:
    /// The result of the validation of an access of a subcolumn of a column of the source query.
    /// `subcolumn_type` is nullptr if the access can't be pushed down.
    struct SubcolumnValidation
    {
        DataTypePtr column_type;
        DataTypePtr subcolumn_type;
        size_t projection_index = 0;
    };

    SubcolumnValidation validateSubcolumnAccess(
        const String & base_column_name, const String & subcolumn_name, const DataTypePtr & column_type)
    {
        SubcolumnValidation result{.column_type = column_type, .subcolumn_type = nullptr, .projection_index = 0};
        const String full_subcolumn_name = base_column_name + "." + subcolumn_name;

        const auto * query_source = rewritable_source->as<QueryNode>();
        if (!query_source && !union_columns)
            union_columns = rewritable_source->as<UnionNode &>().computeProjectionColumns();
        const auto & source_projection_columns = query_source ? query_source->getProjectionColumns() : *union_columns;

        /// Adding a projection column under a name the source query already exposes would shadow it.
        for (const auto & source_projection_column : source_projection_columns)
        {
            if (source_projection_column.name == full_subcolumn_name)
                return result;
        }

        /// Find the matching projection column in the source query. The match has to be done on the
        /// name the source query exposes the column under, which is what the outer query refers to -
        /// it is not necessarily the name of the underlying column (`SELECT v AS u FROM t`).
        for (size_t i = 0; i < source_projection_columns.size(); ++i)
        {
            if (source_projection_columns[i].name != base_column_name)
                continue;

            const ColumnNode * proj_column = nullptr;
            if (query_source)
            {
                const auto & projection_nodes = query_source->getProjection().getNodes();
                if (i >= projection_nodes.size())
                    return result;

                /// Only a plain column reference can be turned into a subcolumn reference
                proj_column = projection_nodes[i]->as<ColumnNode>();
                if (!proj_column)
                    return result;
            }
            else if (!source_projection_columns[i].type->equals(*column_type))
            {
                /// The replacement extracts from the union's type. A reference typed differently
                /// by the outer query must keep its original extraction.
                return result;
            }

            /// The column type must support this subcolumn (e.g., Tuple has .a, Map has .keys/.values).
            /// The type is computed only here, after the cheap checks above: for a wide `Tuple` it is expensive
            /// (it builds the serialization of the whole type).
            auto subcolumn_type = column_type->tryGetSubcolumnType(subcolumn_name);
            if (!subcolumn_type)
                return result;

            /// Verify this can actually be optimized
            if (query_source && !tryCreateSubcolumnProjectionNode(proj_column, subcolumn_name, subcolumn_type, query_source->getContext()))
                return result;

            result.subcolumn_type = std::move(subcolumn_type);
            result.projection_index = i;
            return result;
        }

        return result;
    }

    NodeSet nodes_to_skip;
    const IQueryTreeNode * rewritable_source;
    std::optional<NamesAndTypes> union_columns;
    std::map<std::pair<String, String>, SubcolumnValidation> validated_subcolumns;
    std::unordered_map<IQueryTreeNode *, std::vector<SubcolumnAccess>> subcolumn_accesses_by_source;
    std::unordered_map<IQueryTreeNode *, std::vector<ColumnNode *>> all_columns_by_source;
};

/// Count the references to the column `column_name` of `column_source` in the tree of `node`.
size_t countColumnReferences(const QueryTreeNodePtr & node, const IQueryTreeNode * column_source, const String & column_name)
{
    if (!node)
        return 0;

    size_t count = 0;
    if (const auto * column_node = node->as<ColumnNode>())
    {
        auto source = column_node->getColumnSourceOrNull();
        if (source.get() == column_source && column_node->getColumnName() == column_name)
            ++count;
    }

    for (const auto & child : node->getChildren())
        count += countColumnReferences(child, column_source, column_name);

    return count;
}

using SubcolumnsByName = std::unordered_map<String, SubcolumnAccess *>;

/// Extract after the arm has chosen its rows and after the UNION's positional type conversion.
std::shared_ptr<QueryNode> projectUnionArm(
    const QueryTreeNodePtr & arm, const NamesAndTypes & union_columns, const SubcolumnsByName & subcolumns,
    const ContextPtr & union_context)
{
    const auto * query = arm->as<QueryNode>();
    if (!query)
        return {};

    const auto & columns = query->getProjectionColumns();
    if (columns.size() != union_columns.size())
        return {};

    NameSet names;
    for (const auto & column : columns)
    {
        if (subcolumns.contains(column.name) || !names.insert(column.name).second)
            return {};
    }

    const auto & arm_context = query->getContext();
    auto projection = std::make_shared<QueryNode>(Context::createCopy(arm_context));
    projection->getJoinTreeNode() = arm;
    arm->as<QueryNode &>().setIsSubquery(true);

    const auto source = static_pointer_cast<ITableExpressionNode>(arm);
    auto & expressions = projection->getProjection().getNodes();
    NamesAndTypes output;
    std::unordered_set<size_t> replaced;
    for (const auto & [_, access] : subcolumns)
        replaced.insert(access->projection_index);

    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (replaced.contains(i))
            continue;
        expressions.push_back(std::make_shared<ColumnNode>(columns[i], source));
        output.push_back(columns[i]);
    }

    for (const auto & [name, access] : subcolumns)
    {
        size_t index = access->projection_index;
        const auto & type = union_columns[index].type;
        QueryTreeNodePtr value = std::make_shared<ColumnNode>(columns[index], source);
        if (!columns[index].type->equals(*type))
            value = createCastFunction(std::move(value), type, union_context);

        expressions.push_back(createResolvedFunction(
            arm_context, "getSubcolumn", {std::move(value), std::make_shared<ConstantNode>(access->subcolumn_name)}));
        output.emplace_back(name, access->subcolumn_type);
    }

    projection->resolveProjectionColumns(std::move(output));
    return projection;
}

/// Match the depth check in `Planner.cpp` (buildPlannerContext). Only FROM subqueries
/// add a level here. UNION arms share their parent's depth.
bool fitsSubqueryDepth(const IQueryTreeNode & node, size_t depth)
{
    const auto * query = node.as<QueryNode>();
    const auto * source = node.as<UnionNode>();
    if (!query && !source)
        return true;

    const auto & context = query ? query->getContext() : source->getContext();
    size_t limit = context->getSettingsRef()[Setting::max_subquery_depth];
    if (limit && depth > limit)
        return false;

    if (source)
        return std::ranges::all_of(source->getQueries().getNodes(),
            [&](const auto & arm) { return fitsSubqueryDepth(*arm, depth); });

    if (!query->getJoinTreeNode())
        return true;
    return std::ranges::all_of(extractTableExpressions(query->getJoinTreeNodeTyped()),
        [&](const auto & table) { return fitsSubqueryDepth(*table, depth + 1); });
}

bool pushSubcolumns(QueryTreeNodePtr & query_tree_node, const ContextPtr & context, size_t depth);

bool rewriteUnionArms(UnionNode & source, const SubcolumnsByName & subcolumns, size_t depth)
{
    if (subcolumns.empty())
        return false;

    const auto columns = source.computeProjectionColumns();
    auto & arms = source.getQueries().getNodes();
    bool pushed = false;
    for (auto & arm : arms)
    {
        /// The extra SELECT must fit within the depth limit. A correlated subquery can
        /// inherit that depth even when it appears outside FROM.
        if (containsCorrelatedSubquery(arm) || !fitsSubqueryDepth(*arm, depth + 1))
            return false;

        auto projection = projectUnionArm(arm, columns, subcolumns, source.getContext());
        if (!projection)
            return false;

        QueryTreeNodePtr new_arm = projection;
        pushed |= pushSubcolumns(new_arm, projection->getContext(), depth);
        arm = std::move(new_arm);
    }
    return pushed;
}

/// Try to clone the target subquery if it IS the join_tree root.
/// We must clone to avoid modifying shared nodes (e.g., CTEs referenced multiple times).
/// Returns nullptr if cloning is not possible or not needed.
TableExpressionNodePtr tryCloneTopLevelQueryNode(const QueryTreeNodePtr & join_tree, const TableExpressionNodePtr & target)
{
    /// join_tree must exist
    if (!join_tree)
        return nullptr;

    /// We can only clone if target is exactly the join_tree root.
    /// Nested sources inside JOINs cannot be safely cloned without breaking ON clause references.
    if (join_tree.get() != target.get())
        return nullptr;

    /// Don't clone JoinNode - modifying its children would invalidate column references in ON clause
    if (join_tree->as<JoinNode>())
        return nullptr;

    return static_pointer_cast<ITableExpressionNode>(join_tree->clone());
}

bool pushSubcolumns(QueryTreeNodePtr & query_tree_node, const ContextPtr & context, size_t depth)
{
    auto * root_query_node = query_tree_node->as<QueryNode>();

    /// This pass only works on query nodes (SELECT statements)
    if (!root_query_node)
        return false;

    if (!context->getSettingsRef()[Setting::optimize_push_subcolumns_into_subqueries])
        return false;

    /// Only the source that is the root of the join tree can be rewritten (see `tryCloneTopLevelQueryNode`):
    /// a subquery or a CTE, not a table, a table function or a `JOIN`.
    /// Tables are already handled by FunctionToSubcolumnsPass.
    auto & join_tree = root_query_node->getJoinTreeNode();
    if (!join_tree)
        return false;

    if (const auto * source_query = join_tree->as<QueryNode>())
    {
        /// Rewriting the projection must not change which rows the source query produces.
        if (!isSourceQuerySafeToRewrite(*source_query))
            return false;
    }
    else
    {
        /// Set operations beyond `UNION ALL` need the original row for comparison.
        /// Recursive, materialized and correlated unions have consumers outside this rewrite.
        const auto * source_union = join_tree->as<UnionNode>();
        if (!source_union || !isRewritableUnion(*source_union))
            return false;
    }

    /// Collect all subcolumn accesses of the rewritable source and all columns grouped by source, except
    /// the accesses evaluated after an aggregation and those of correlated columns.
    NodeSet nodes_to_skip;
    collectSubcolumnAccessesExposedToAggregationInAllScopes(query_tree_node, nodes_to_skip);
    CorrelatedColumns correlated_columns;
    collectSubcolumnAccessesOfCorrelatedColumns(query_tree_node, correlated_columns, nodes_to_skip);
    CollectSubcolumnAccessesVisitor collector(std::move(nodes_to_skip), join_tree.get());
    collector.visit(query_tree_node);

    auto & subcolumn_accesses_by_source = collector.getSubcolumnAccessesBySource();
    auto & all_columns_by_source = collector.getAllColumnsBySource();

    /// Nothing to optimize if no subcolumn accesses were found
    if (subcolumn_accesses_by_source.empty())
        return false;

    /// The collector records only the accesses of the root of the join tree, not those of sources in nested scopes,
    /// e.g. a scalar subquery inside the source's projection. Those must not be touched here: cloning the outer
    /// source replaces the subtree that contains them, and their `ColumnNode` / `QueryTreeNodePtr` pointers may
    /// dangle afterwards. Only the join tree of the cloned source is revisited by the recursive `run` below.
    auto source_it = subcolumn_accesses_by_source.find(join_tree.get());
    if (source_it == subcolumn_accesses_by_source.end())
        return false;

    IQueryTreeNode * original_source_ptr = source_it->first;
    auto & accesses = source_it->second;

    /// Skip empty access lists (shouldn't happen, but defensive check)
    if (accesses.empty())
        return false;

    /// Get the source from any access (they all reference the same source)
    auto column_source = accesses[0].column_node->getColumnSourceOrNull();

    /// Source must still be valid (weak pointer might have expired)
    if (!column_source)
        return false;

    /// Clone the source to avoid modifying shared nodes
    auto cloned_source = tryCloneTopLevelQueryNode(join_tree, column_source);

    /// Skip if cloning failed (e.g., the join tree is a JOIN)
    if (!cloned_source)
        return false;

    auto * cloned_query_source = cloned_source->as<QueryNode>();

    /// Get unique subcolumns to add (deduplicate by full_subcolumn_name).
    /// Multiple accesses to the same subcolumn (e.g., tup.a used twice) share one projection column.
    /// The flattened name is not injective: `getSubcolumn(p, 'a.b')` and `` getSubcolumn(`p.a`, 'b') `` are both `p.a.b`.
    /// Accesses of different subcolumns under the same name are left alone, they would all read one of them.
    SubcolumnsByName unique_subcolumns;
    std::unordered_set<String> ambiguous_subcolumns;
    for (auto & access : accesses)
    {
        auto [unique_it, inserted] = unique_subcolumns.try_emplace(access.full_subcolumn_name, &access);
        if (!inserted && (unique_it->second->projection_index != access.projection_index || unique_it->second->subcolumn_name != access.subcolumn_name))
            ambiguous_subcolumns.insert(access.full_subcolumn_name);
    }
    for (const auto & ambiguous_subcolumn : ambiguous_subcolumns)
        unique_subcolumns.erase(ambiguous_subcolumn);

    /// Count how many times each base column of this source is referenced anywhere in the query.
    /// A base column may only be dropped from the projection once every one of its references has
    /// been rewritten into a subcolumn reference - otherwise the outer query would still ask for a
    /// column that the source no longer produces (`SELECT tup, tup.a FROM (SELECT tup FROM t)`).
    std::unordered_map<String, size_t> total_references_by_base_column;
    auto it = all_columns_by_source.find(original_source_ptr);
    if (it != all_columns_by_source.end())
    {
        for (const auto * col : it->second)
            ++total_references_by_base_column[col->getColumnName()];
    }

    /// A subcolumn is pushed down only if the whole column is no longer needed afterwards. Otherwise the
    /// source would read the subcolumn in addition to the whole column, from which `getSubcolumn` extracts it
    /// anyway, and there is nothing to prune. The whole column stays needed if the outer query references it
    /// not only through the accesses that are pushed down (`SELECT tup, tup.a FROM (SELECT tup FROM t)`), or if
    /// the source query reads the same column elsewhere: in another projection column (`SELECT tup, tup AS u`),
    /// in `WHERE`, `ORDER BY`, ...
    std::unordered_map<String, size_t> pushable_references_by_base_column;
    for (const auto & access : accesses)
    {
        if (unique_subcolumns.contains(access.full_subcolumn_name))
            ++pushable_references_by_base_column[access.base_column_name];
    }

    std::unordered_set<String> base_columns_still_needed;
    for (const auto & [full_subcolumn_name, access_ptr] : unique_subcolumns)
    {
        const auto & access = *access_ptr;
        if (base_columns_still_needed.contains(access.base_column_name))
            continue;

        bool still_needed = total_references_by_base_column[access.base_column_name] != pushable_references_by_base_column[access.base_column_name];
        if (!still_needed && cloned_query_source)
        {
            const auto & projection_nodes = cloned_query_source->getProjection().getNodes();
            if (const auto * proj_column = projection_nodes[access.projection_index]->as<ColumnNode>())
            {
                auto proj_source = proj_column->getColumnSourceOrNull();
                still_needed = countColumnReferences(cloned_source, proj_source.get(), proj_column->getColumnName()) != 1;
            }
        }

        if (still_needed)
            base_columns_still_needed.insert(access.base_column_name);
    }

    std::erase_if(unique_subcolumns, [&](const auto & entry) { return base_columns_still_needed.contains(entry.second->base_column_name); });

    auto * cloned_union = cloned_source->as<UnionNode>();
    if (cloned_union && !rewriteUnionArms(*cloned_union, unique_subcolumns, depth + 1))
        return false;

    join_tree = cloned_source;
    /// Update all columns that reference the original source to point to the cloned source.
    /// This is necessary because columns not involved in subcolumn access (e.g., `id` in
    /// `SELECT id, data.a FROM view`) would otherwise be left with orphaned sources.
    if (it != all_columns_by_source.end())
    {
        for (auto * col : it->second)
            col->setColumnSource(cloned_source);
    }

    if (cloned_union)
    {
        for (auto & access : accesses)
        {
            if (unique_subcolumns.contains(access.full_subcolumn_name))
                *access.node_to_replace = std::make_shared<ColumnNode>(
                    NameAndTypePair{access.full_subcolumn_name, access.subcolumn_type}, cloned_source);
        }
        return true;
    }

    auto & cloned_projection_nodes = cloned_query_source->getProjection().getNodes();

    /// Candidate base columns to drop, mapped to their index in the source projection.
    std::unordered_map<String, size_t> removal_candidates;

    /// Add new subcolumn projections
    auto projection_columns = cloned_query_source->getProjectionColumns();

    /// Map from full_subcolumn_name to its new projection index
    std::unordered_map<String, size_t> subcolumn_to_new_index;

    for (auto & [full_subcolumn_name, access_ptr] : unique_subcolumns)
    {
        auto & access = *access_ptr;

        /// Projection index must be valid (defensive check against data corruption)
        if (access.projection_index >= cloned_projection_nodes.size())
            continue;

        auto * proj_column = cloned_projection_nodes[access.projection_index]->as<ColumnNode>();

        /// Projection node must be a ColumnNode to extract subcolumn from
        if (!proj_column)
            continue;

        /// Create the subcolumn projection node
        auto new_proj_node = tryCreateSubcolumnProjectionNode(
            proj_column, access.subcolumn_name, access.subcolumn_type, cloned_query_source->getContext());

        /// Skip if we couldn't create the projection node
        if (!new_proj_node)
            continue;

        /// Add to projection (at the end)
        size_t new_index = cloned_projection_nodes.size();
        cloned_projection_nodes.push_back(new_proj_node);
        projection_columns.push_back(NameAndTypePair{access.full_subcolumn_name, access.subcolumn_type});

        subcolumn_to_new_index[full_subcolumn_name] = new_index;
        removal_candidates.emplace(access.base_column_name, access.projection_index);
    }

    /// Replace all getSubcolumn calls with direct column references to the new projection columns
    std::unordered_map<String, size_t> rewritten_references_by_base_column;
    for (auto & access : accesses)
    {
        auto subcolumn_it = subcolumn_to_new_index.find(access.full_subcolumn_name);

        /// If we couldn't add this subcolumn to projection, just update the source reference
        if (subcolumn_it == subcolumn_to_new_index.end())
        {
            access.column_node->setColumnSource(cloned_source);
            continue;
        }

        /// Replace the getSubcolumn call with a direct column reference
        NameAndTypePair new_column_name_and_type{access.full_subcolumn_name, access.subcolumn_type};
        *access.node_to_replace = std::make_shared<ColumnNode>(new_column_name_and_type, cloned_source);
        ++rewritten_references_by_base_column[access.base_column_name];
    }

    /// Remove the base columns that are now completely unused, i.e. every reference to them was
    /// rewritten above. A base column that is still read directly stays in the projection.
    std::vector<size_t> indices_to_remove;
    for (const auto & [base_column_name, projection_index] : removal_candidates)
    {
        if (total_references_by_base_column[base_column_name] == rewritten_references_by_base_column[base_column_name])
            indices_to_remove.push_back(projection_index);
    }

    /// We need to remove from highest index to lowest to avoid invalidating indices.
    std::sort(indices_to_remove.begin(), indices_to_remove.end(), std::greater<>());

    for (size_t idx : indices_to_remove)
    {
        /// Defensive check to avoid out-of-bounds access
        if (idx < cloned_projection_nodes.size())
        {
            cloned_projection_nodes.erase(cloned_projection_nodes.begin() + idx);
            projection_columns.erase(projection_columns.begin() + idx);
        }
    }

    /// The source query may carry a column alias list (`FROM (...) t(r, x)`). Those aliases were already
    /// applied by name to the projection columns when the source was resolved, and `resolveProjectionColumns`
    /// re-applies them positionally, so with the projection grown or shrunk above it would either throw
    /// (`Number of aliases does not match number of projection columns`) or rename the wrong columns.
    /// The names in `projection_columns` are the final ones, so the alias list is no longer needed.
    cloned_query_source->setProjectionAliasesToOverride({});
    cloned_query_source->resolveProjectionColumns(std::move(projection_columns));

    /// If the source reads the column from a subquery itself, the projection got a `getSubcolumn` call
    /// (see `tryCreateSubcolumnProjectionNode`) that can be pushed one level further down:
    /// `SELECT tup.a FROM (SELECT tup FROM (SELECT tup FROM t))` has to read only `tup.a` from `t`.
    /// Each level clones its own source, so this terminates at the depth of the nested subqueries.
    QueryTreeNodePtr cloned_source_node = cloned_source;
    pushSubcolumns(cloned_source_node, context, depth + 1);
    return !subcolumn_to_new_index.empty();
}

}

void SubcolumnPushdownPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    pushSubcolumns(query_tree_node, context, subquery_depth);
}

}
