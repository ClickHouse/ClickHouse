#include <Analyzer/Passes/SubcolumnPushdownPass.h>

#include <map>
#include <unordered_map>
#include <tuple>
#include <unordered_set>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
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
#include <Functions/FunctionFactory.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageSnapshot.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool apply_mutations_on_fly;
    extern const SettingsBool group_by_use_nulls;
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

/// Resolves subcolumns of types. Resolving a subcolumn of a wide type (a `Tuple` with hundreds of elements) is
/// expensive: every lookup builds the serialization of the whole type and enumerates all of its substreams. A query
/// reading many distinct subcolumns of one column resolves all of them against the same few types, so from the second
/// lookup on, the subcolumns of a type are enumerated once and then looked up by name.
class SubcolumnResolver
{
public:
    std::optional<IDataType::SubcolumnInfo> tryGetSubcolumnInfo(const DataTypePtr & type, const String & subcolumn_name)
    {
        auto & entry = types[type.get()];
        if (!entry.type)
            entry.type = type;

        if (!entry.subcolumns)
        {
            ++entry.lookups;
            if (entry.lookups > 1 && !entry.has_dynamic_subcolumns)
                enumerateSubcolumns(entry);
        }

        if (!entry.subcolumns)
            return type->tryGetSubcolumnInfo(subcolumn_name);

        auto it = entry.subcolumns->find(subcolumn_name);
        if (it == entry.subcolumns->end())
            return {};
        return it->second;
    }

    DataTypePtr tryGetSubcolumnType(const DataTypePtr & type, const String & subcolumn_name)
    {
        auto info = tryGetSubcolumnInfo(type, subcolumn_name);
        return info ? info->data.type : nullptr;
    }

private:
    struct TypeSubcolumns
    {
        /// Keeps the type alive, so that its address is not reused by another type.
        DataTypePtr type;
        size_t lookups = 0;
        bool has_dynamic_subcolumns = false;
        std::optional<std::unordered_map<String, IDataType::SubcolumnInfo>> subcolumns;
    };

    /// The same enumeration `IDataType::getSubcolumnInfo` does, where the first subcolumn under a name wins. A type with
    /// dynamic subcolumns (`JSON`, `Dynamic`, ...) can resolve a name that is not enumerated, or resolve an enumerated
    /// name differently, so it is always resolved by `IDataType::tryGetSubcolumnInfo`.
    static void enumerateSubcolumns(TypeSubcolumns & entry)
    {
        if (entry.type->hasDynamicSubcolumnsData())
        {
            entry.has_dynamic_subcolumns = true;
            return;
        }

        std::unordered_map<String, IDataType::SubcolumnInfo> subcolumns;
        bool has_dynamic_subcolumns = false;
        auto data = ISerialization::SubstreamData(entry.type->getDefaultSerialization()).withType(entry.type);
        IDataType::forEachSubcolumn([&](const ISerialization::SubstreamPath & path, const String & name, const ISerialization::SubstreamData & subcolumn_data)
        {
            has_dynamic_subcolumns |= subcolumn_data.type && subcolumn_data.type->hasDynamicSubcolumnsData();
            subcolumns.try_emplace(name, IDataType::SubcolumnInfo{.data = subcolumn_data, .substreams_path = path});
        }, data);

        if (has_dynamic_subcolumns)
            entry.has_dynamic_subcolumns = true;
        else
            entry.subcolumns = std::move(subcolumns);
    }

    std::unordered_map<const IDataType *, TypeSubcolumns> types;
};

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
    const DataTypePtr & subcolumn_type,
    SubcolumnResolver & subcolumn_resolver)
{
    auto resolved = storage_snapshot->tryGetColumn(
        GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), column_in_table.name + "." + subcolumn_name);
    if (!resolved || !resolved->isSubcolumn() || resolved->getNameInStorage() != column_in_table.getNameInStorage())
        return false;

    if (!resolved->type->equals(*subcolumn_type))
        return false;

    auto resolved_info = subcolumn_resolver.tryGetSubcolumnInfo(resolved->getTypeInStorage(), resolved->getSubcolumnName());
    if (!resolved_info)
        return false;

    /// The expected path is the path of the column itself (empty if it is not a subcolumn) followed by the path
    /// of `subcolumn_name` inside of it.
    ISerialization::SubstreamPath expected_path;
    if (column_in_table.isSubcolumn())
    {
        auto column_info = subcolumn_resolver.tryGetSubcolumnInfo(column_in_table.getTypeInStorage(), column_in_table.getSubcolumnName());
        if (!column_info)
            return false;
        expected_path = column_info->substreams_path;
    }

    auto subcolumn_info = subcolumn_resolver.tryGetSubcolumnInfo(column_in_table.type, subcolumn_name);
    if (!subcolumn_info)
        return false;
    expected_path.insert(expected_path.end(), subcolumn_info->substreams_path.begin(), subcolumn_info->substreams_path.end());

    const auto & resolved_path = resolved_info->substreams_path;
    return resolved_path.size() == expected_path.size()
        && std::equal(resolved_path.begin(), resolved_path.end(), expected_path.begin(), isSameSubstream);
}

/// `storageResolvesToSubcolumn` resolves the flattened name against the current metadata, but a `MergeTree` reader
/// resolves it against the columns of each part (see `IMergeTreeReader::tryGetColumnInPart`), where a standalone
/// column under the same name wins over the subcolumn. A part can still have such a column while a rename or a drop
/// of it is pending (`ALTER TABLE t RENAME COLUMN` `` `n.null` `` `TO` `` `n.old` `` with merges stopped), and the
/// reader would then return its values instead of the subcolumn. So the subcolumn is pushed down only if there are
/// no pending renames or drops of columns, and no part has a column under the flattened name.
bool partsResolveToSubcolumn(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column_in_table, const String & subcolumn_name)
{
    /// NOLINT(storage-cast): a lazily loaded table is not a `MergeTreeData`, and it is rejected by `storageReadsItsOwnData`.
    if (!dynamic_cast<const MergeTreeData *>(&storage_snapshot->storage))
        return true;

    const auto * snapshot_data = dynamic_cast<const MergeTreeData::SnapshotData *>(storage_snapshot->data.get());
    if (!snapshot_data || !snapshot_data->parts || !snapshot_data->mutations_snapshot)
        return false;

    if (snapshot_data->mutations_snapshot->hasMetadataMutations())
        return false;

    const String name_in_part = column_in_table.getNameInStorage() + "."
        + (column_in_table.isSubcolumn() ? column_in_table.getSubcolumnName() + "." : "") + subcolumn_name;
    for (const auto & part : *snapshot_data->parts)
    {
        if (part.data_part->getColumnPosition(name_in_part))
            return false;
    }

    return true;
}

/// A subcolumn read from a part that stores the column under a different type is not necessarily the subcolumn of
/// the converted column: the reader converts the whole column to the type of the table metadata, but a subcolumn
/// read directly is extracted from the old column and only its own type is converted, which loses the conversion of
/// the parent. After a pending `ALTER TABLE t MODIFY COLUMN p MultiLineString` of a `LineString` column (with
/// `apply_mutations_on_fly` and `apply_patch_parts` disabled, so `storageMayChangeColumnOnFly` does not see it)
/// `p.size0` exposes the old sizes (see https://github.com/ClickHouse/ClickHouse/issues/127322), and after a lazy
/// `JSON` type hint change (`enable_json_lazy_type_hints`) reading the whole column converts the old typed path to a
/// dynamic path, while reading the subcolumn exposes the old type. So the subcolumn is pushed down only if every
/// part of a `MergeTree` stores the column under exactly the type of the table metadata. For a column with dynamic
/// subcolumns (`JSON`, `Dynamic`), other storages that can hide such parts behind them (`Distributed`, `Merge`,
/// `Buffer`, ...) are not accepted; they are rejected by `storageReadsItsOwnData` anyway.
/// A part that lacks the column (added by `ALTER TABLE t ADD COLUMN` after the part was written) is rejected too:
/// the reader fills a missing column from its default expression separately for each read step, so with a
/// nondeterministic default (`DEFAULT arrayMap(x -> tuple(x, x), [rand64()])[1]`) `tup.a` read in `PREWHERE` and
/// `tup.b` read later are computed from different values, while reading the whole tuple computes it once (see
/// https://github.com/ClickHouse/ClickHouse/issues/138768). This is the same rule as in
/// `ReadFromMergeTree::canReadColumnsAhead`.
bool storageReadsSubcolumnWithoutConversion(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column_in_table)
{
    const auto & type_in_storage = column_in_table.getTypeInStorage();
    const auto & storage = storage_snapshot->storage;
    /// NOLINT(storage-cast): a lazily loaded table is a proxy whose snapshot carries no parts, so it must fail this cast and be rejected.
    if (!dynamic_cast<const MergeTreeData *>(&storage))
    {
        if (!type_in_storage->hasDynamicSubcolumns())
            return true;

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
        if (!column_in_part || !column_in_part->type->equals(*type_in_storage))
            return false;
    }

    return true;
}

/// `ALTER TABLE t MODIFY COLUMN` of a `Memory` table changes only the metadata: the blocks stored before it keep the
/// column under its old type, and the reader converts the whole column to the new type. A subcolumn read directly
/// is extracted from the old column instead and only its own type is converted, which loses the conversion of the
/// parent (after `LineString` -> `MultiLineString` the sizes `p.size0` are the old ones, see
/// https://github.com/ClickHouse/ClickHouse/issues/127321). So the subcolumn is pushed down only if every block of a
/// `Memory` table stores the column under exactly the type of the table metadata. The other accepted storages
/// either rewrite the data on such a change (`MergeTree`, checked for the pending and lazy conversions in
/// `storageReadsSubcolumnWithoutConversion`) or do not support it (`Log`, `TinyLog`, `StripeLog`).
bool memoryStoresColumnUnderMetadataType(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column_in_table)
{
    if (storage_snapshot->storage.getName() != "Memory")
        return true;

    const auto * snapshot_data = dynamic_cast<const StorageMemory::SnapshotData *>(storage_snapshot->data.get());
    if (!snapshot_data || !snapshot_data->blocks)
        return false;

    const auto & name_in_storage = column_in_table.getNameInStorage();
    const auto & type_in_storage = column_in_table.getTypeInStorage();
    for (const auto & block : *snapshot_data->blocks)
    {
        const auto * column_in_block = block.findByName(name_in_storage);
        if (column_in_block && !column_in_block->type->equals(*type_in_storage))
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
/// A table with an enabled masking policy (Cloud only) is rejected for the same reason.
/// Other storages that can read a `MergeTree` behind them (`Distributed`, `Merge`, `Buffer`, ...) are not accepted
/// when mutations are applied on the fly.
bool storageMayChangeColumnOnFly(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column_in_table, const ContextPtr & context)
{
    const auto & storage = storage_snapshot->storage;
    /// NOLINT(storage-cast): a lazily loaded table is a proxy whose snapshot carries no mutations, so it must fail this cast.
    const auto * merge_tree_data = dynamic_cast<const MergeTreeData *>(&storage);
    if (!merge_tree_data)
        return context->getSettingsRef()[Setting::apply_mutations_on_fly];

    /// A masking policy rewrites the columns at read time in the same way as a pending `ALTER UPDATE`, but its
    /// commands are appended by `MergeTreeData::getAlterConversionsForPart` and are not reported by
    /// `getColumnsChangedOnFly`. A subcolumn read directly would expose the unmasked value, so nothing is pushed into
    /// a table with an enabled masking policy (as in `ReadFromMergeTree::canReadColumnsAhead`).
    if (merge_tree_data->hasEnabledMaskingPolicies(context))
        return true;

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

/// Whether the column is used by the primary key, the sorting key, the partition key, a secondary index or a
/// projection of the storage. Index analysis matches the key expressions against the expressions of the query, so a
/// key defined over `getSubcolumn(tup, 'a')` (or over `tup` itself) is not matched by a direct read of the column
/// `tup.a`, and the index would no longer prune anything. The sorting key is checked separately, because the primary
/// key can be its prefix: reading in order (`ORDER BY k, tup.a LIMIT 3` with `ORDER BY (k, getSubcolumn(tup, 'a'))`)
/// matches the expressions of the sorting key in the same way, and would read the whole range of `k` otherwise.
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

    if (contains_any(metadata->getColumnsRequiredForPrimaryKey()) || contains_any(metadata->getColumnsRequiredForSortingKey())
        || contains_any(metadata->getColumnsRequiredForPartitionKey()))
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
/// The storages that read files (`file`, `url`, object storages) are not accepted either: they serve a subcolumn by
/// matching its flattened name against the schema of the file, which can have more fields than the structure of the
/// table declares (a top-level field `` `tup.a` `` next to the tuple `tup`), so the name can be ambiguous in the file
/// even if it is not in the metadata.
bool storageReadsItsOwnData(const IStorage & storage)
{
    /// NOLINT(storage-cast): a lazily loaded table is a proxy that forwards the read, so it must fail this cast and be rejected.
    if (dynamic_cast<const MergeTreeData *>(&storage))
        return true;

    const auto & name = storage.getName();
    return name == "Memory" || name == "Log" || name == "TinyLog" || name == "StripeLog";
}

bool columnSourceHasFinal(const QueryTreeNodePtr & column_source)
{
    if (const auto * table_node = column_source->as<TableNode>())
        return table_node->hasTableExpressionModifiers() && table_node->getTableExpressionModifiers()->hasFinal();
    if (const auto * table_function_node = column_source->as<TableFunctionNode>())
        return table_function_node->hasTableExpressionModifiers() && table_function_node->getTableExpressionModifiers()->hasFinal();
    return false;
}

/// The column of a table that a projection column of the source query reads.
struct TableColumn
{
    StorageSnapshotPtr storage_snapshot;
    NameAndTypePair column_in_table;
};

/// The checks of `storageCanReadSubcolumn` that depend only on the column, not on the subcolumn: they are done once
/// per column, however many of its subcolumns are read. Returns the column of the table if its subcolumns can be
/// read directly at all. This is the same gate `FunctionToSubcolumnsPass` applies before reading a subcolumn instead
/// of the whole column: some storages (system tables, ...) report `supportsOptimizationToSubcolumns` = false, virtual
/// columns and columns the storage does not know under that exact type cannot be read as subcolumns either.
/// With `FINAL` the rows are merged by the engine, and the merge of a subcolumn is not necessarily that subcolumn of
/// the merge of the column (`SimpleAggregateFunction(sumMap, ...)`, `CoalescingMergeTree`), see `FunctionToSubcolumnsPass`.
/// `context` must be the context of the source query the projection column belongs to: the table is read with its
/// settings (`apply_mutations_on_fly`, ...), which can differ from the settings of the outer query.
std::optional<TableColumn> tryGetTableColumnWithReadableSubcolumns(
    const ColumnNode & proj_column, const QueryTreeNodePtr & proj_source, const ContextPtr & context)
{
    if (proj_column.hasExpression() || columnSourceHasFinal(proj_source))
        return {};

    auto storage_snapshot = getStorageSnapshotForColumnSource(proj_source);
    if (!storage_snapshot)
        return {};

    const auto & storage = storage_snapshot->storage;

    if (!storageReadsItsOwnData(storage) || !storage.supportsOptimizationToSubcolumns())
        return {};

    /// The storage is replaced with the view source only after the passes, see `FunctionToSubcolumnsPass`.
    auto view_source = context->getViewSource();
    if (view_source && view_source->getStorageID().getFullNameNotQuoted() == storage.getStorageID().getFullNameNotQuoted())
        return {};

    const auto & column = proj_column.getColumn();
    if (storage_snapshot->metadata->isVirtualColumn(column.name))
        return {};

    auto column_in_table = storage_snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), column.name);
    if (!column_in_table || !column_in_table->type->equals(*column.type))
        return {};

    if (storageMayChangeColumnOnFly(storage_snapshot, *column_in_table, context))
        return {};

    if (isKeyColumn(storage_snapshot->metadata, *column_in_table))
        return {};

    if (!storageReadsSubcolumnWithoutConversion(storage_snapshot, *column_in_table))
        return {};

    if (!memoryStoresColumnUnderMetadataType(storage_snapshot, *column_in_table))
        return {};

    return TableColumn{.storage_snapshot = std::move(storage_snapshot), .column_in_table = std::move(*column_in_table)};
}

/// Whether the table can serve the subcolumn `subcolumn_name` of a column accepted by `tryGetTableColumnWithReadableSubcolumns` directly.
bool storageCanReadSubcolumn(
    const TableColumn & table_column,
    const String & subcolumn_name,
    const DataTypePtr & subcolumn_type,
    SubcolumnResolver & subcolumn_resolver)
{
    return storageResolvesToSubcolumn(table_column.storage_snapshot, table_column.column_in_table, subcolumn_name, subcolumn_type, subcolumn_resolver)
        && partsResolveToSubcolumn(table_column.storage_snapshot, table_column.column_in_table, subcolumn_name);
}

/// Create the projection node that reads the subcolumn `subcolumn_name` of the projection column `proj_column`,
/// which has been validated by `CollectSubcolumnAccessesVisitor::validateAccesses`.
/// Returns nullptr if the source of the column is neither a table nor a subquery.
QueryTreeNodePtr createSubcolumnProjectionNode(
    const ColumnNode * proj_column,
    const String & subcolumn_name,
    const DataTypePtr & subcolumn_type,
    const ContextPtr & context)
{
    auto proj_source = proj_column->getColumnSourceOrNull();
    if (!proj_source)
        return nullptr;

    auto proj_source_type = proj_source->getNodeType();

    /// Case 1: Projection column comes directly from a table or table function.
    /// A direct ColumnNode for the subcolumn (e.g., tup.a) is created.
    if (proj_source_type == QueryTreeNodeType::TABLE || proj_source_type == QueryTreeNodeType::TABLE_FUNCTION)
    {
        /// The name has to be built from the name of the column in the table, which is not necessarily
        /// the name the subquery exposes it under (`SELECT v AS u FROM t` has to read `v.a`, not `u.a`).
        NameAndTypePair subcolumn_name_and_type{proj_column->getColumnName() + "." + subcolumn_name, subcolumn_type};
        return std::make_shared<ColumnNode>(subcolumn_name_and_type, proj_source);
    }
    /// Case 2: Projection column comes from a nested subquery or union.
    /// We need to create a getSubcolumn function call, which is pushed further down when the pass is run
    /// on the rewritten source query, see `SubcolumnPushdownPass::run`.
    if (proj_source_type == QueryTreeNodeType::QUERY || proj_source_type == QueryTreeNodeType::UNION)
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

using NodeSet = std::unordered_set<const IQueryTreeNode *>;

/// The grouping keys are looked up by a local hash: comparing every visited expression with every key would make
/// the pass quadratic in the number of keys, e.g. for `GROUP BY ALL` over a wide projection. The keys and the
/// expressions are parts of the same query, so the column sources are compared by identity.
using GroupByKeys = QueryTreeNodeConstRawPtrWithLocalHashSet;

void collectSubcolumnAccessesExposedToAggregation(const QueryTreeNodePtr & node, const GroupByKeys & group_by_keys, NodeSet & exposed)
{
    if (!node)
        return;

    /// An expression that is a grouping key is fine as it is, and so is everything below it.
    if (!group_by_keys.empty() && group_by_keys.contains(QueryTreeNodeConstRawPtrWithLocalHash(node.get())))
        return;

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
    GroupByKeys group_by_keys;
    for (const auto & key : query.getGroupBy().getNodes())
    {
        if (const auto * key_list = key->as<ListNode>(); key_list && query.isGroupByWithGroupingSets())
        {
            for (const auto & set_key : key_list->getNodes())
                group_by_keys.emplace(set_key.get());
        }
        else
            group_by_keys.emplace(key.get());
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

/// Whether there is a `getSubcolumn` call anywhere in the tree, including the nested queries.
bool hasSubcolumnAccess(const QueryTreeNodePtr & node)
{
    if (!node)
        return false;

    if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->getFunctionName() == "getSubcolumn")
        return true;

    for (const auto & child : node->getChildren())
    {
        if (hasSubcolumnAccess(child))
            return true;
    }

    return false;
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
        /// Track all columns that reference QueryNode sources (needed to update sources after cloning)
        if (auto * column_node = node->as<ColumnNode>())
        {
            auto column_source = column_node->getColumnSourceOrNull();
            if (column_source && column_source->as<QueryNode>())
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

        auto * query_source = column_source->as<QueryNode>();
        if (!query_source)
            return;

        /// The access is only recorded here. It is validated later by `validateAccesses`, and only if the whole column
        /// can be dropped from the source afterwards: the validation is expensive for wide types, and if the whole
        /// column has to be read anyway (`SELECT t, t.f0, t.f1 FROM (SELECT t FROM wide)`), its result is thrown away.
        pending_accesses.push_back({
            .node_to_replace = &node,
            .column_node = column_node,
            .query_source = query_source,
            .base_column_name = column_node->getColumnName(),
            .subcolumn_name = subcolumn_name_node->getValue().safeGet<String>(),
        });
    }

    /// The number of recorded accesses of each column of the source.
    [[nodiscard]] std::unordered_map<String, size_t> countPendingAccessesByBaseColumn() const
    {
        std::unordered_map<String, size_t> result;
        for (const auto & pending : pending_accesses)
            ++result[pending.base_column_name];
        return result;
    }

    /// Validate the recorded accesses of the columns for which `may_drop_base_column` returns true. If any access of
    /// a column can't be pushed down, the whole column stays needed, so none of its accesses is kept, and the rest
    /// of them are not validated.
    template <typename MayDropBaseColumn>
    void validateAccesses(MayDropBaseColumn && may_drop_base_column)
    {
        std::unordered_set<String> rejected_base_columns;
        for (const auto & pending : pending_accesses)
        {
            const auto & base_column_name = pending.base_column_name;
            if (rejected_base_columns.contains(base_column_name))
                continue;

            if (!may_drop_base_column(base_column_name))
            {
                rejected_base_columns.insert(base_column_name);
                continue;
            }

            const auto & column_type = pending.column_node->getResultType();

            /// The same subcolumn is often accessed many times (`WITH tup.a AS x SELECT x AS c1, x AS c2, ...`).
            /// The validation depends only on the base column and the subcolumn name, so it is shared between the accesses.
            auto [validation_it, inserted] = validated_subcolumns.try_emplace(std::make_pair(base_column_name, pending.subcolumn_name));
            auto & validation = validation_it->second;
            if (inserted || !(validation.column_type == column_type || validation.column_type->equals(*column_type)))
                validation = validateSubcolumnAccess(*pending.query_source, base_column_name, pending.subcolumn_name, column_type);

            if (!validation.subcolumn_type)
            {
                rejected_base_columns.insert(base_column_name);
                continue;
            }

            /// Record this access grouped by source for batch processing
            subcolumn_accesses_by_source[pending.query_source].push_back({
                .node_to_replace = pending.node_to_replace,
                .column_node = pending.column_node,
                .base_column_name = base_column_name,
                .subcolumn_name = pending.subcolumn_name,
                .full_subcolumn_name = base_column_name + "." + pending.subcolumn_name,
                .subcolumn_type = validation.subcolumn_type,
                .projection_index = validation.projection_index
            });
        }

        for (auto source_it = subcolumn_accesses_by_source.begin(); source_it != subcolumn_accesses_by_source.end();)
        {
            std::erase_if(source_it->second, [&](const SubcolumnAccess & access) { return rejected_base_columns.contains(access.base_column_name); });
            if (source_it->second.empty())
                source_it = subcolumn_accesses_by_source.erase(source_it);
            else
                ++source_it;
        }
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
    /// An access of a subcolumn of a column of the rewritable source that is not validated yet.
    struct PendingAccess
    {
        QueryTreeNodePtr * node_to_replace;
        ColumnNode * column_node;
        QueryNode * query_source;
        String base_column_name;
        String subcolumn_name;
    };

    /// The result of the validation of an access of a subcolumn of a column of the source query.
    /// `subcolumn_type` is nullptr if the access can't be pushed down.
    struct SubcolumnValidation
    {
        DataTypePtr column_type;
        DataTypePtr subcolumn_type;
        size_t projection_index = 0;
    };

    /// The result of the checks of a column of the source query that do not depend on the subcolumn.
    struct BaseColumnValidation
    {
        bool valid = false;
        size_t projection_index = 0;
        /// Set if the column is read directly from a table.
        std::optional<TableColumn> table_column;
    };

    /// The checks are done once per column: a query can read hundreds of distinct subcolumns of one wide column.
    const BaseColumnValidation & validateBaseColumn(const QueryNode & query_source, const String & base_column_name)
    {
        auto [validation_it, inserted] = validated_base_columns.try_emplace(base_column_name);
        auto & result = validation_it->second;
        if (!inserted)
            return result;

        /// Find the matching projection column in the source query. The match has to be done on the
        /// name the source query exposes the column under, which is what the outer query refers to -
        /// it is not necessarily the name of the underlying column (`SELECT v AS u FROM t`).
        const auto & source_projection_columns = query_source.getProjectionColumns();
        const auto & projection_nodes = query_source.getProjection().getNodes();
        for (size_t i = 0; i < projection_nodes.size() && i < source_projection_columns.size(); ++i)
        {
            if (source_projection_columns[i].name != base_column_name)
                continue;

            /// Only a plain column reference can be turned into a subcolumn reference
            const auto * proj_column = projection_nodes[i]->as<ColumnNode>();
            if (!proj_column)
                return result;

            auto proj_source = proj_column->getColumnSourceOrNull();
            if (!proj_source)
                return result;

            auto proj_source_type = proj_source->getNodeType();
            if (proj_source_type == QueryTreeNodeType::TABLE || proj_source_type == QueryTreeNodeType::TABLE_FUNCTION)
            {
                result.table_column = tryGetTableColumnWithReadableSubcolumns(*proj_column, proj_source, query_source.getContext());
                if (!result.table_column)
                    return result;
            }
            /// A column of a nested subquery is read through `getSubcolumn`, which is pushed further down
            /// when the pass is run on the rewritten source query, see `createSubcolumnProjectionNode`.
            else if (proj_source_type != QueryTreeNodeType::QUERY && proj_source_type != QueryTreeNodeType::UNION)
            {
                return result;
            }

            result.valid = true;
            result.projection_index = i;
            return result;
        }

        return result;
    }

    SubcolumnValidation validateSubcolumnAccess(
        const QueryNode & query_source, const String & base_column_name, const String & subcolumn_name, const DataTypePtr & column_type)
    {
        SubcolumnValidation result{.column_type = column_type, .subcolumn_type = nullptr, .projection_index = 0};

        /// Adding a projection column under a name the source query already exposes would shadow it.
        if (!source_projection_names)
        {
            source_projection_names.emplace();
            for (const auto & source_projection_column : query_source.getProjectionColumns())
                source_projection_names->insert(source_projection_column.name);
        }
        if (source_projection_names->contains(base_column_name + "." + subcolumn_name))
            return result;

        const auto & base_column_validation = validateBaseColumn(query_source, base_column_name);
        if (!base_column_validation.valid)
            return result;

        /// The column type must support this subcolumn (e.g., Tuple has .a, Map has .keys/.values).
        auto subcolumn_type = subcolumn_resolver.tryGetSubcolumnType(column_type, subcolumn_name);
        if (!subcolumn_type)
            return result;

        if (base_column_validation.table_column
            && !storageCanReadSubcolumn(*base_column_validation.table_column, subcolumn_name, subcolumn_type, subcolumn_resolver))
            return result;

        result.subcolumn_type = std::move(subcolumn_type);
        result.projection_index = base_column_validation.projection_index;
        return result;
    }

    NodeSet nodes_to_skip;
    const IQueryTreeNode * rewritable_source;
    std::vector<PendingAccess> pending_accesses;
    std::map<std::pair<String, String>, SubcolumnValidation> validated_subcolumns;
    std::unordered_map<String, BaseColumnValidation> validated_base_columns;
    std::optional<NameSet> source_projection_names;
    SubcolumnResolver subcolumn_resolver;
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

/// Collect all column nodes in the tree of `node`.
void collectColumnNodes(const QueryTreeNodePtr & node, std::vector<const ColumnNode *> & result)
{
    if (!node)
        return;

    if (const auto * column_node = node->as<ColumnNode>())
        result.push_back(column_node);

    for (const auto & child : node->getChildren())
        collectColumnNodes(child, result);
}

/// Try to clone the target QueryNode if it IS the join_tree root.
/// We must clone to avoid modifying shared nodes (e.g., CTEs referenced multiple times).
/// Returns nullptr if cloning is not possible or not needed.
TableExpressionNodePtr tryCloneTopLevelQueryNode(QueryTreeNodePtr & join_tree, const TableExpressionNodePtr & target)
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

    auto clone = static_pointer_cast<ITableExpressionNode>(join_tree->clone());
    join_tree = clone;
    return clone;
}

}

void SubcolumnPushdownPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    auto * root_query_node = query_tree_node->as<QueryNode>();

    /// This pass only works on query nodes (SELECT statements)
    if (!root_query_node)
        return;

    if (!context->getSettingsRef()[Setting::optimize_push_subcolumns_into_subqueries])
        return;

    /// Only the source that is the root of the join tree can be rewritten (see `tryCloneTopLevelQueryNode`):
    /// a subquery or a CTE, not a table, a table function or a `JOIN`.
    /// We can only push down into QueryNode sources (subqueries), not tables directly.
    /// Tables are already handled by FunctionToSubcolumnsPass.
    /// A `UnionNode` source is not supported: every branch would have to be rewritten in the same way.
    auto & join_tree = root_query_node->getJoinTreeNode();
    const auto * rewritable_source = join_tree ? join_tree->as<QueryNode>() : nullptr;
    if (!rewritable_source)
        return;

    /// Rewriting the projection must not change which rows the source query produces.
    if (!isSourceQuerySafeToRewrite(*rewritable_source))
        return;

    /// There is nothing to rewrite without subcolumn accesses. Checking it first spares the scans below,
    /// which are not free for wide queries.
    if (!hasSubcolumnAccess(query_tree_node))
        return;

    /// Collect all subcolumn accesses of the rewritable source and all columns grouped by source, except
    /// the accesses evaluated after an aggregation and those of correlated columns.
    NodeSet nodes_to_skip;
    collectSubcolumnAccessesExposedToAggregationInAllScopes(query_tree_node, nodes_to_skip);
    CorrelatedColumns correlated_columns;
    collectSubcolumnAccessesOfCorrelatedColumns(query_tree_node, correlated_columns, nodes_to_skip);
    CollectSubcolumnAccessesVisitor collector(std::move(nodes_to_skip), join_tree.get());
    collector.visit(query_tree_node);

    auto & all_columns_by_source = collector.getAllColumnsBySource();

    /// Count how many times each column of the source is referenced anywhere in the query.
    /// A column may only be dropped from the projection once every one of its references has
    /// been rewritten into a subcolumn reference - otherwise the outer query would still ask for a
    /// column that the source no longer produces (`SELECT tup, tup.a FROM (SELECT tup FROM t)`).
    std::unordered_map<String, size_t> total_references_by_base_column;
    if (auto columns_it = all_columns_by_source.find(join_tree.get()); columns_it != all_columns_by_source.end())
    {
        for (const auto * col : columns_it->second)
            ++total_references_by_base_column[col->getColumnName()];
    }

    /// The accesses are validated only for the columns that can be dropped from the source afterwards: every reference
    /// of the outer query is a recorded access, and the source query reads the column only in that projection column.
    /// The checks below repeat these conditions for the accesses that survive the validation.
    const auto pending_references_by_base_column = collector.countPendingAccessesByBaseColumn();
    std::unordered_map<String, bool> may_drop_base_columns;
    collector.validateAccesses([&](const String & base_column_name)
    {
        auto [may_drop_it, inserted] = may_drop_base_columns.try_emplace(base_column_name, false);
        if (!inserted)
            return may_drop_it->second;

        auto pending_it = pending_references_by_base_column.find(base_column_name);
        if (pending_it == pending_references_by_base_column.end() || pending_it->second != total_references_by_base_column[base_column_name])
            return false;

        const auto & projection_columns = rewritable_source->getProjectionColumns();
        const auto & projection_nodes = rewritable_source->getProjection().getNodes();
        for (size_t i = 0; i < projection_nodes.size() && i < projection_columns.size(); ++i)
        {
            if (projection_columns[i].name != base_column_name)
                continue;
            if (const auto * proj_column = projection_nodes[i]->as<ColumnNode>())
            {
                auto proj_source = proj_column->getColumnSourceOrNull();
                if (countColumnReferences(join_tree, proj_source.get(), proj_column->getColumnName()) != 1)
                    return false;
            }
            break;
        }

        may_drop_it->second = true;
        return true;
    });

    auto & subcolumn_accesses_by_source = collector.getSubcolumnAccessesBySource();

    /// Nothing to optimize if no subcolumn accesses were found
    if (subcolumn_accesses_by_source.empty())
        return;

    /// The collector records only the accesses of the root of the join tree, not those of sources in nested scopes,
    /// e.g. a scalar subquery inside the source's projection. Those must not be touched here: cloning the outer
    /// source replaces the subtree that contains them, and their `ColumnNode` / `QueryTreeNodePtr` pointers may
    /// dangle afterwards. Only the join tree of the cloned source is revisited by the recursive `run` below.
    auto source_it = subcolumn_accesses_by_source.find(join_tree.get());
    if (source_it == subcolumn_accesses_by_source.end())
        return;

    IQueryTreeNode * original_source_ptr = source_it->first;
    auto & accesses = source_it->second;

    /// Skip empty access lists (shouldn't happen, but defensive check)
    if (accesses.empty())
        return;

    /// Get the source from any access (they all reference the same source)
    auto column_source = accesses[0].column_node->getColumnSourceOrNull();

    /// Source must still be valid (weak pointer might have expired)
    if (!column_source)
        return;

    /// Clone the source to avoid modifying shared nodes
    auto cloned_source = tryCloneTopLevelQueryNode(join_tree, column_source);

    /// Skip if cloning failed (e.g., the join tree is a JOIN)
    if (!cloned_source)
        return;

    /// Update all columns that reference the original source to point to the cloned source.
    /// This is necessary because columns not involved in subcolumn access (e.g., `id` in
    /// `SELECT id, data.a FROM view`) would otherwise be left with orphaned sources.
    auto it = all_columns_by_source.find(original_source_ptr);
    if (it != all_columns_by_source.end())
    {
        for (auto * col : it->second)
            col->setColumnSource(cloned_source);
    }

    auto * cloned_query_source = cloned_source->as<QueryNode>();

    /// Cloned source must be a QueryNode to modify its projection
    if (!cloned_query_source)
        return;

    /// Get unique subcolumns to add (deduplicate by full_subcolumn_name).
    /// Multiple accesses to the same subcolumn (e.g., tup.a used twice) share one projection column.
    /// The flattened name is not injective: `getSubcolumn(p, 'a.b')` and `` getSubcolumn(`p.a`, 'b') `` are both `p.a.b`.
    /// Accesses of different subcolumns under the same name are left alone, they would all read one of them.
    std::unordered_map<String, SubcolumnAccess *> unique_subcolumns;
    std::unordered_set<String> ambiguous_subcolumns;
    for (auto & access : accesses)
    {
        auto [unique_it, inserted] = unique_subcolumns.try_emplace(access.full_subcolumn_name, &access);
        if (!inserted && (unique_it->second->projection_index != access.projection_index || unique_it->second->subcolumn_name != access.subcolumn_name))
            ambiguous_subcolumns.insert(access.full_subcolumn_name);
    }
    for (const auto & ambiguous_subcolumn : ambiguous_subcolumns)
        unique_subcolumns.erase(ambiguous_subcolumn);

    auto & cloned_projection_nodes = cloned_query_source->getProjection().getNodes();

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
        if (!still_needed && access.projection_index < cloned_projection_nodes.size())
        {
            if (const auto * proj_column = cloned_projection_nodes[access.projection_index]->as<ColumnNode>())
            {
                auto proj_source = proj_column->getColumnSourceOrNull();
                still_needed = countColumnReferences(cloned_source, proj_source.get(), proj_column->getColumnName()) != 1;
            }
        }

        if (still_needed)
            base_columns_still_needed.insert(access.base_column_name);
    }

    std::erase_if(unique_subcolumns, [&](const auto & entry) { return base_columns_still_needed.contains(entry.second->base_column_name); });

    /// The checks above compare columns by their exact names, but two different columns can overlap physically:
    /// `SELECT getSubcolumn(tt, 'x'), getSubcolumn(tt.x, 'a') FROM (SELECT tt, tt.x FROM t)` would read both `tt.x`
    /// (pushed down for `tt`) and `tt.x.a` (pushed down for `tt.x`), while `tt.x.a` can be extracted from `tt.x`.
    /// So a subcolumn is not pushed down if the source still reads a column it is a part of: a projection column that
    /// stays, a column referenced elsewhere in the source query, or another pushed down subcolumn. If one subcolumn of
    /// a column is not pushed down, the column stays in the projection, and that can cover other subcolumns in turn.
    {
        std::vector<const ColumnNode *> source_column_nodes;
        collectColumnNodes(cloned_source, source_column_nodes);

        while (true)
        {
            std::unordered_set<const IQueryTreeNode *> dropped_projection_nodes;
            /// (source, name, base column it is pushed down for, empty for the columns that are read anyway)
            std::vector<std::tuple<const IQueryTreeNode *, String, String>> read_columns;
            for (const auto & [full_subcolumn_name, access_ptr] : unique_subcolumns)
            {
                if (access_ptr->projection_index >= cloned_projection_nodes.size())
                    continue;
                const auto * proj_column = cloned_projection_nodes[access_ptr->projection_index]->as<ColumnNode>();
                if (!proj_column)
                    continue;
                dropped_projection_nodes.insert(proj_column);
                read_columns.emplace_back(
                    proj_column->getColumnSourceOrNull().get(), proj_column->getColumnName() + "." + access_ptr->subcolumn_name, access_ptr->base_column_name);
            }

            for (const auto * column_node : source_column_nodes)
            {
                if (!dropped_projection_nodes.contains(column_node))
                    read_columns.emplace_back(column_node->getColumnSourceOrNull().get(), column_node->getColumnName(), String{});
            }

            /// Subcolumns pushed down for the same column don't cover each other: the column is not read anyway.
            auto is_covered = [&](const IQueryTreeNode * source, const String & name, const String & base_column_name)
            {
                for (const auto & [read_source, read_name, read_base_column_name] : read_columns)
                {
                    if (read_source == source && (read_base_column_name.empty() || read_base_column_name != base_column_name) && name.size() > read_name.size() && name.starts_with(read_name) && name[read_name.size()] == '.')
                        return true;
                }
                return false;
            };

            bool changed = false;
            for (const auto & [full_subcolumn_name, access_ptr] : unique_subcolumns)
            {
                if (base_columns_still_needed.contains(access_ptr->base_column_name)
                    || access_ptr->projection_index >= cloned_projection_nodes.size())
                    continue;
                const auto * proj_column = cloned_projection_nodes[access_ptr->projection_index]->as<ColumnNode>();
                if (!proj_column)
                    continue;
                if (is_covered(proj_column->getColumnSourceOrNull().get(), proj_column->getColumnName() + "." + access_ptr->subcolumn_name, access_ptr->base_column_name))
                {
                    base_columns_still_needed.insert(access_ptr->base_column_name);
                    changed = true;
                }
            }

            if (!changed)
                break;

            std::erase_if(unique_subcolumns, [&](const auto & entry) { return base_columns_still_needed.contains(entry.second->base_column_name); });
        }
    }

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
        auto new_proj_node = createSubcolumnProjectionNode(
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
    /// (see `createSubcolumnProjectionNode`) that can be pushed one level further down:
    /// `SELECT tup.a FROM (SELECT tup FROM (SELECT tup FROM t))` has to read only `tup.a` from `t`.
    /// Each level clones its own source, so this terminates at the depth of the nested subqueries.
    QueryTreeNodePtr cloned_source_node = cloned_source;
    run(cloned_source_node, context);
}

}
