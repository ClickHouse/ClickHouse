#include <algorithm>
#include <cmath>
#include <functional>
#include <iterator>
#include <span>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <Access/ContextAccess.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/traverseQueryTree.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Common/Logger.h>
#include <Common/NaNUtils.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Columns/ColumnString.h>
#include <Columns/getLeastSuperColumn.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Utils.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/TreeRewriter.h>
#include <Planner/AnalyzeExpression.h>
#include <Interpreters/addTypeConversionToAST.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/replaceAliasColumnsInQuery.h>
#include <Interpreters/addMissingDefaults.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Planner/CollectSets.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/PrefetchingConcatProcessor.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/narrowPipe.h>
#include <Storages/AlterCommands.h>
#include <Storages/buildQueryTreeForShard.h>
#include <Storages/ColumnDefault.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageFile.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMerge.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageURL.h>
#include <Storages/StorageView.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <Core/NamesAndTypes.h>
#include <Functions/FunctionFactory.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool distributed_aggregation_memory_efficient;
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsFloat max_streams_multiplier_for_merge_tables;
    extern const SettingsUInt64 merge_table_max_tables_to_look_for_schema_inference;
    extern const SettingsBool parallel_replicas_allow_merge_tables;
    extern const SettingsBool parallel_replicas_plan_based;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace FailPoints
{
    extern const char storage_merge_create_children_plans_pause[];
}

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int BAD_ARGUMENTS;
extern const int NOT_IMPLEMENTED;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int SAMPLING_NOT_SUPPORTED;
extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
extern const int ACCESS_DENIED;
extern const int DATABASE_ACCESS_DENIED;
extern const int STORAGE_REQUIRES_PARAMETER;
extern const int UNKNOWN_DATABASE;
extern const int UNKNOWN_TABLE;
extern const int PARAMETER_OUT_OF_BOUND;
extern const int UNSUPPORTED_METHOD;
extern const int INCOMPATIBLE_COLUMNS;
extern const int ILLEGAL_PREWHERE;
extern const int TOO_DEEP_RECURSION;
}

namespace
{

/// Names no table: the walks also reach source tables that the user cannot see.
[[noreturn]] void throwMergeTableCycle()
{
    throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
        "A Merge table reads from itself through its source tables, for example through two Merge tables that match each other");
}

bool queryHasOrderBy(const SelectQueryInfo & query_info)
{
    if (query_info.query_tree)
    {
        /// The streams of `SHUFFLE` are sorted by its key and merged the same way.
        if (const auto * query_node = query_info.query_tree->as<QueryNode>())
            return query_node->hasOrderBy() || query_node->isShuffle();
    }

    if (query_info.query)
    {
        if (const auto * select = query_info.query->as<ASTSelectQuery>())
            return select->orderBy() != nullptr;
    }

    return false;
}

/// The storage a database enumerates is not always the storage a read must go through: a
/// `MaterializedPostgreSQL` database exposes the physical nested `ReplacingMergeTree` tables to
/// generic enumerators and hands out the `StorageMaterializedPostgreSQL` wrapper for reads. Reading
/// the nested table directly would bypass the wrapper's `_sign = 1` filter and forced `FINAL` and
/// return stale and deleted rows. See `IDatabase::getTableForRead`.
StoragePtr tableForRead(const DatabasePtr & database, const String & table_name, const StoragePtr & table, const ContextPtr & local_context)
{
    if (!database)
        return table;

    return database->getTableForRead(table_name, table, local_context);
}

NameAndTypePair getSmallestColumnToRead(const StorageSnapshotPtr & snapshot, const ContextPtr & context)
{
    return ExpressionActions::getSmallestColumn(
        snapshot->storage.removeUnreadableColumns(snapshot->metadata->getColumns().getAllPhysical(), context));
}

/// The planner bounds-checks only `max_streams * max_streams_to_max_threads_ratio`, so the product
/// of the requested number of streams and the (clamped) `max_streams_multiplier_for_merge_tables`
/// can still exceed the range of `size_t`, and casting such a `Float64` to `size_t` is undefined
/// behavior.
size_t applyStreamsMultiplier(size_t requested_num_streams, Float64 num_streams_multiplier)
{
    Float64 num_streams = static_cast<Float64>(requested_num_streams) * num_streams_multiplier;
    if (!canConvertTo<size_t>(num_streams))
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
            "Exceeded limit for the number of streams with `max_streams_multiplier_for_merge_tables`. "
            "Make sure that `max_streams * max_streams_multiplier_for_merge_tables` is in some reasonable boundaries, "
            "current value: {}",
            num_streams);
    return static_cast<size_t>(num_streams);
}

/// `ColumnsDescription` registers no subcolumns for an ALIAS column, so a name like `arr.size0`
/// never resolves through the subcolumn index even though the alias expression can produce it.
std::optional<std::pair<String, String>> tryGetSubcolumnOfAliasColumn(const ColumnsDescription & storage_columns, const String & name)
{
    for (auto [parent_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        const auto * parent = storage_columns.tryGet(String(parent_name));
        if (!parent || parent->default_desc.kind != ColumnDefaultKind::Alias)
            continue;

        if (parent->type->tryGetSubcolumnType(subcolumn_name))
            return std::pair{String(parent_name), String(subcolumn_name)};
    }

    return {};
}

bool isSubcolumnOfAliasColumn(const ColumnsDescription & storage_columns, const String & name)
{
    return tryGetSubcolumnOfAliasColumn(storage_columns, name).has_value();
}

/// Whether reading the `ALIAS` columns `alias_column_names` of `storage` needs any of its columns, once
/// the analyzer has expanded their expressions and folded the constant ones, as it does when the child
/// query is built. Neither `y ALIAS 1`, nor `y ALIAS c + c` over `c ALIAS 1`, nor `y ALIAS isNullable(p)`,
/// nor `y ALIAS arraySum(arrayMap(p -> p + 1, [1]))` reads a column.
bool aliasColumnsReadTableColumn(
    const StoragePtr & storage,
    const TableLockHolder & storage_lock,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & alias_column_names,
    const ContextPtr & context)
{
    auto table_node = std::make_shared<TableNode>(storage, storage_lock, storage_snapshot);

    auto identifiers_list = std::make_shared<ListNode>();
    identifiers_list->getNodes().reserve(alias_column_names.size());
    for (const auto & column_name : alias_column_names)
        identifiers_list->getNodes().push_back(std::make_shared<IdentifierNode>(Identifier{column_name}));

    QueryTreeNodePtr resolved_identifiers = std::move(identifiers_list);
    QueryAnalysisPass query_analysis_pass(table_node);
    query_analysis_pass.run(resolved_identifiers, context);

    /// A folded constant keeps no children, and a lambda argument has the lambda as its source.
    std::vector<const IQueryTreeNode *> nodes_to_visit{resolved_identifiers.get()};
    while (!nodes_to_visit.empty())
    {
        const auto * node = nodes_to_visit.back();
        nodes_to_visit.pop_back();

        if (const auto * column = node->as<ColumnNode>(); column && !column->hasExpression() && column->getColumnSourceOrNull() == table_node)
            return true;

        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_visit.push_back(child.get());
    }

    return false;
}

}

StorageMerge::DatabaseNameOrRegexp::DatabaseNameOrRegexp(
    const String & source_database_name_or_regexp_,
    bool database_is_regexp_,
    std::optional<OptimizedRegularExpression> source_database_regexp_,
    std::optional<OptimizedRegularExpression> source_table_regexp_,
    std::optional<DBToTableSetMap> source_databases_and_tables_)
    : source_database_name_or_regexp(source_database_name_or_regexp_)
    , database_is_regexp(database_is_regexp_)
    , source_database_regexp(std::move(source_database_regexp_))
    , source_table_regexp(std::move(source_table_regexp_))
    , source_databases_and_tables(std::move(source_databases_and_tables_))
{
}

StorageMerge::StorageMerge(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const String & comment,
    const String & source_database_name_or_regexp_,
    bool database_is_regexp_,
    const DBToTableSetMap & source_databases_and_tables_,
    ContextPtr context_)
    : IStorage(table_id_)
    , WithContext(context_->getGlobalContext())
    , database_name_or_regexp(
        source_database_name_or_regexp_,
        database_is_regexp_,
        source_database_name_or_regexp_, {},
        source_databases_and_tables_)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_.empty()
        ? getColumnsDescriptionFromSourceTables(context_, nullptr)
        : columns_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

StorageMerge::StorageMerge(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const String & comment,
    const String & source_database_name_or_regexp_,
    bool database_is_regexp_,
    const String & source_table_regexp_,
    ContextPtr context_,
    bool keep_inferred_source_metadata)
    : IStorage(table_id_)
    , WithContext(context_->getGlobalContext())
    , database_name_or_regexp(
        source_database_name_or_regexp_,
        database_is_regexp_,
        source_database_name_or_regexp_,
        source_table_regexp_, {})
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_.empty()
        ? getColumnsDescriptionFromSourceTables(context_, keep_inferred_source_metadata ? &inferred_source_metadata : nullptr)
        : columns_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

StorageMerge::DatabaseTablesIterators StorageMerge::getDatabaseIterators(ContextPtr context_) const
{
    return database_name_or_regexp.getDatabaseIterators(context_);
}

ColumnsDescription StorageMerge::getColumnsDescriptionFromSourceTables(
    const ContextPtr & query_context,
    const String & source_database_name_or_regexp,
    bool database_is_regexp,
    const String & source_table_regexp,
    size_t max_tables_to_look)
{
    DatabaseNameOrRegexp database_name_or_regexp(source_database_name_or_regexp, database_is_regexp, source_database_name_or_regexp, source_table_regexp, {});
    auto res = getColumnsDescriptionFromSourceTablesImpl(query_context, database_name_or_regexp, max_tables_to_look, nullptr, nullptr);
    /// Merge does not support TTL or subcolumn codecs.
    res.clearColumnTTLs();
    res.clearSubcolumnCodecs();
    return res;
}

ColumnsDescription StorageMerge::getColumnsDescriptionFromSourceTables(const ContextPtr & query_context, SourceMetadata * source_metadata) const
{
    auto max_tables_to_look = query_context->getSettingsRef()[Setting::merge_table_max_tables_to_look_for_schema_inference];
    auto res = getColumnsDescriptionFromSourceTablesImpl(query_context, database_name_or_regexp, max_tables_to_look, this, source_metadata);
    if (res.empty())
        throw Exception{DB::ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE, "There are no tables satisfied provided regexp, you must specify table structure manually"};
    return res;
}

ColumnsDescription StorageMerge::getColumnsDescriptionFromSourceTablesImpl(
    const ContextPtr & query_context,
    const DatabaseNameOrRegexp & database_name_or_regexp,
    size_t max_tables_to_look,
    const IStorage * ignore_self,
    SourceMetadata * source_metadata)
{
    auto access = query_context->getAccess();
    size_t table_num = 0;
    ColumnsDescription res;
    /// Each source table must be castable to the common type, so it is derived from all source types at once.
    UnorderedMapWithMemoryTracking<String, DataTypes> source_column_types;

    traverseTablesUntilImpl(query_context, ignore_self, database_name_or_regexp, [&table_num, &access, &res, &source_column_types, max_tables_to_look, &query_context, source_metadata](auto && t)
    {
        if (!t)
            return false;

        const auto storage_id = t->getStorageID();
        if (!access->isGranted(AccessType::SHOW_TABLES, storage_id.database_name, storage_id.table_name))
            return false;

        access->checkAccess(AccessType::SHOW_COLUMNS, storage_id.database_name, storage_id.table_name);

        /// An `Alias` reports its target's columns, so reading them needs the same privilege on the
        /// target that a `DESCRIBE` of the target requires.
        if (const auto * alias = t->template as<StorageAlias>();
            alias && !alias->isTargetTableGranted(query_context, AccessType::SHOW_COLUMNS, {}))
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Not enough privileges to access the table that {} points to",
                storage_id.getNameForLogs());

        /// Otherwise a data lake table reports the schema of the snapshot pinned by its last direct query,
        /// and a lazy stand-in that is not loaded yet reports the columns of its `CREATE` query.
        resolveStorageProxyLoading(t)->updateExternalDynamicMetadataIfExists(query_context);
        auto table_metadata = t->getInMemoryMetadataPtr(query_context, false);
        if (source_metadata && table_metadata->datalake_table_state)
            source_metadata->emplace(storage_id, InferredSourceMetadata{t, table_metadata});
        const auto & structure = table_metadata->getColumns();
        String prev_column_name;
        for (const ColumnDescription & column : structure)
        {
            source_column_types[column.name].push_back(column.type);
            if (!res.has(column.name))
            {
                res.add(column, prev_column_name);
            }
            else if (column != res.get(column.name))
            {
                res.modify(column.name, [&column](ColumnDescription & what)
                {
                    if (what.default_desc != column.default_desc)
                        what.default_desc = {};
                });
            }
            prev_column_name = column.name;
        }

        ++table_num;
        return table_num >= max_tables_to_look;
    });

    for (const auto & [name, types] : source_column_types)
    {
        if (types.size() > 1)
            res.modify(name, [&types](ColumnDescription & what) { what.type = getLeastSupertypeOrVariant(types); });
    }

    return res;
}

template <typename F>
StoragePtr StorageMerge::traverseTablesUntil(F && predicate) const
{
    return traverseTablesUntilImpl(getContext(), this, database_name_or_regexp, std::forward<F>(predicate));
}

template <typename F>
StoragePtr StorageMerge::traverseTablesUntilImpl(const ContextPtr & query_context, const IStorage * ignore_self, const DatabaseNameOrRegexp & database_name_or_regexp, F && predicate)
{
    /// One set per predicate type, i.e. per kind of walk: only the same walk on the same table is endless.
    static thread_local UnorderedSetWithMemoryTracking<const IStorage *> tables_in_walk;
    if (ignore_self && !tables_in_walk.insert(ignore_self).second)
        throwMergeTableCycle();
    SCOPE_EXIT({ if (ignore_self) tables_in_walk.erase(ignore_self); });

    auto database_table_iterators = database_name_or_regexp.getDatabaseIterators(query_context);

    for (auto & iterator : database_table_iterators)
    {
        auto database = DatabaseCatalog::instance().tryGetDatabase(iterator->databaseName());

        while (iterator->isValid())
        {
            const auto & nested = iterator->table();
            if (nested.get() != ignore_self)
            {
                if (auto table = tableForRead(database, iterator->name(), nested, query_context); table && predicate(table))
                    return table;
            }

            iterator->next();
        }
    }

    return {};
}

template <typename F>
StoragePtr StorageMerge::traverseVisibleTablesUntil(const ContextPtr & query_context, F && predicate) const
{
    auto access = query_context->getAccess();
    std::optional<String> last_database;
    bool granted_show_on_all_tables = false;
    return traverseTablesUntilImpl(query_context, this, database_name_or_regexp, [&](const StoragePtr & table)
    {
        auto id = table->getStorageID();
        if (id.database_name != last_database)
        {
            last_database = id.database_name;
            granted_show_on_all_tables = access->isGranted(AccessType::SHOW_TABLES, id.database_name);
        }
        return (granted_show_on_all_tables || access->isGranted(AccessType::SHOW_TABLES, id.database_name, id.table_name))
            && predicate(table);
    });
}

template <typename F>
void StorageMerge::forEachTable(F && func) const
{
    traverseTablesUntil([&func](const auto & table)
    {
        func(table);
        /// Always continue to the next table.
        return false;
    });
}

bool StorageMerge::isRemote() const
{
    auto first_remote_table = traverseTablesUntil([](const StoragePtr & table) { return table && table->isRemote(); });
    return first_remote_table != nullptr;
}

bool StorageMerge::hasChildTable(std::function<bool(const StoragePtr &)> predicate) const
{
    return traverseTablesUntil([&predicate](const StoragePtr & table)
    {
        return table && predicate(table);
    }) != nullptr;
}

bool StorageMerge::supportsPrewhere() const
{
    return traverseTablesUntil([](const auto & table) { return !table->supportsPrewhere(); }) == nullptr;
}

bool StorageMerge::supportsOptimizationToSubcolumns() const
{
    return traverseTablesUntil([](const auto & table) { return !table->supportsOptimizationToSubcolumns(); }) == nullptr;
}

bool StorageMerge::supportsOptimizationToTupleElementSubcolumns() const
{
    return traverseTablesUntil([](const auto & table) { return !table->supportsOptimizationToTupleElementSubcolumns(); }) == nullptr;
}

bool StorageMerge::hasBucketedMapSerialization() const
{
    /// The rewritten query is sent to every underlying table, so all of them must benefit from it.
    return traverseTablesUntil([](const auto & table) { return !table->hasBucketedMapSerialization(); }) == nullptr;
}

bool StorageMerge::canMoveConditionsToPrewhere() const
{
    /// NOTE: This check and the above check are used during query analysis as condition for applying
    /// "move to PREWHERE" optimization. However, it contains a logical race:
    /// If new table that matches regexp for current storage and doesn't support PREWHERE
    /// will appear after this check and before calling "read" method, the optimized query may fail.
    /// Since it's quite rare case, we just ignore this possibility.
    /// TODO: Store tables inside StorageSnapshot
    ///
    /// NOTE: Type can be different, and in this case, PREWHERE cannot be
    /// applied for those columns, but there a separate method to return
    /// supported columns for PREWHERE - supportedPrewhereColumns().
    return traverseTablesUntil([](const auto & table) { return !table->canMoveConditionsToPrewhere(); }) == nullptr;
}

std::optional<NameSet> StorageMerge::supportedPrewhereColumns() const
{
    bool supports_prewhere = true;

    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    const auto & columns = metadata_snapshot->getColumns();

    NameSet supported_columns;

    std::unordered_map<std::string, std::pair<const IDataType *, ColumnDefaultKind>> column_info;
    for (const auto & name_type : columns.getAll())
    {
        const auto & column_default = columns.getDefault(name_type.name).value_or(ColumnDefault{});
        column_info.emplace(name_type.name, std::make_pair(
            name_type.type.get(),
            column_default.kind));
        supported_columns.emplace(name_type.name);
    }

    forEachTable([&](const StoragePtr & table)
    {
        const auto table_metadata_ptr = table->getInMemoryMetadataPtr(getContext(), false);
        if (!table_metadata_ptr)
            supports_prewhere = false;
        if (!supports_prewhere)
            return;

        const auto & table_columns = table_metadata_ptr->getColumns();
        for (const auto & column : table_columns.getAll())
        {
            const auto & column_default = table_columns.getDefault(column.name).value_or(ColumnDefault{});
            const auto & [root_type, src_default_kind] = column_info[column.name];
            if ((root_type && !root_type->equals(*column.type)) ||
                !columnDefaultKindHasSameType(src_default_kind, column_default.kind))
            {
                supported_columns.erase(column.name);
            }
        }

        /// A column the child does not declare at all fails the same way: it is stripped from the
        /// child's read list and filled with defaults only after the read, so a filter pushed into
        /// that read has no input for it.
        std::erase_if(supported_columns, [&](const auto & name) { return !table_columns.has(name); });

        /// The loop above compares the root type against the child's *declared* columns. When the
        /// child aggregates other tables itself (a nested `Merge`, a `MaterializedView`, ...), its
        /// declared type can match while a leaf's differs. PREWHERE would then be built against the
        /// root type and re-derived against the leaf's, so `ActionsDAG` sees a return type that
        /// disagrees with the node it stored and throws `Unexpected return type from ...`.
        /// Intersect with what the child itself allows, so the constraint holds transitively.
        /// `supportsPrewhere` above is already transitive - it recurses through virtual dispatch.
        if (const auto nested_supported_columns = table->supportedPrewhereColumns())
            std::erase_if(supported_columns, [&](const auto & name) { return !nested_supported_columns->contains(name); });
    });

    return supported_columns;
}

namespace
{

/// The pairs of a column and its subcolumn that `column_name` may name in the `Merge` table. A name that the `Merge`
/// table resolves to a subcolumn has only the pair of that resolution: next to a `JSON` column `a` and a `Tuple`
/// column `a.x`, `a.x.y` is the element `y` of `a.x`, never the path `x.y` of `a` - also in a child that has `a`
/// but not `a.x`.
/// Whether `columns` has a readable column `column_name`. `EPHEMERAL` columns are not readable, so a name of one means
/// the subcolumn of the same name, if any.
bool hasReadableColumn(const ColumnsDescription & columns, const String & column_name)
{
    const auto * column = columns.tryGet(column_name);
    return column && column->default_desc.kind != ColumnDefaultKind::Ephemeral;
}

std::vector<std::pair<String, String>> getMergeColumnAndSubcolumnPairs(const String & column_name, const ColumnsDescription & merge_columns)
{
    std::vector<std::pair<String, String>> pairs;
    if (auto merge_column = merge_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, column_name); merge_column && merge_column->isSubcolumn())
    {
        pairs.emplace_back(merge_column->getNameInStorage(), merge_column->getSubcolumnName());
        return pairs;
    }

    for (auto [name_in_storage, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(column_name))
        pairs.emplace_back(String(name_in_storage), String(subcolumn_name));
    return pairs;
}

/// Whether the child resolves `column_name` to a subcolumn of another column than the `Merge` table does. Such a
/// subcolumn of the child is not the one the query asks for: a child with a `JSON` column `a` but without the
/// `Tuple` column `a.x` of the `Merge` table offers the path `x.y` of `a` under the name `a.x.y`, and a child with
/// an `Array` column `a` offers its sizes under the name `a.size0`, which may be a column of the `Merge` table next
/// to its own column `a`. A physical column `a.b` of a `Merge` table without a column `a` is served by the subcolumn
/// `a.b` of the child (a `Tuple` column `a`), as the child has nothing else to offer for it.
/// The same holds for a subcolumn of an `ALIAS` column of the child, which `ColumnsDescription` does not register.
/// The names that the child reads only for its own `ALIAS` columns or row policy are names of the child, not of the
/// `Merge` table, so they are not checked here.
bool childResolvesSubcolumnToAnotherColumn(
    const String & column_name, const ColumnsDescription & child_columns, const ColumnsDescription & merge_columns)
{
    /// `EPHEMERAL` columns are not readable, so a name of one means the subcolumn of the same name, if any.
    auto merge_column = merge_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, column_name);
    if (!merge_column)
        return false;

    String child_name_in_storage;
    if (auto child_column = child_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, column_name))
    {
        if (!child_column->isSubcolumn())
            return false;
        child_name_in_storage = child_column->getNameInStorage();
    }
    else if (auto alias_subcolumn = tryGetSubcolumnOfAliasColumn(child_columns, column_name))
    {
        child_name_in_storage = alias_subcolumn->first;
    }
    else
    {
        return false;
    }

    if (!merge_column->isSubcolumn())
        return hasReadableColumn(merge_columns, child_name_in_storage);

    return child_name_in_storage != merge_column->getNameInStorage();
}

/// The `ALIAS` column of the child that the `Merge` table gives `column_name` as a subcolumn of, when the child resolves
/// the name to a subcolumn of another column (see `childResolvesSubcolumnToAnotherColumn`). `ColumnsDescription` does not
/// register the subcolumns of an `ALIAS` column, so next to a `JSON` column `a` and an `ALIAS` column `a.x Tuple(y UInt64)`
/// the child resolves `a.x.y` to the path `x.y` of `a`, while the `Merge` table gives it as the element `y` of `a.x`. Such
/// a subcolumn is extracted from the whole `ALIAS` column, which the child evaluates.
std::optional<String> getChildAliasColumnOwningSubcolumn(
    const String & column_name, const ColumnsDescription & child_columns, const ColumnsDescription & merge_columns)
{
    auto merge_column = merge_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, column_name);
    if (!merge_column || !merge_column->isSubcolumn())
        return {};

    const auto & parent_name = merge_column->getNameInStorage();
    const auto * child_parent = child_columns.tryGet(parent_name);
    if (!child_parent || child_parent->default_desc.kind != ColumnDefaultKind::Alias)
        return {};

    if (!childResolvesSubcolumnToAnotherColumn(column_name, child_columns, merge_columns))
        return {};

    return parent_name;
}

/// The column a child table should be read through to serve `column_name`, a name the child cannot
/// resolve on its own. A subcolumn of a column whose type differs between the child and the `Merge`
/// table exists only in the `Merge` type: `Merge` derives `seed Variant(String, UInt8)` from children
/// declaring `seed Nullable(String)` and `seed Nullable(UInt8)`, and neither of them has `seed.UInt8`.
/// Reading the whole column instead lets `convertAndFilterSourceStream` extract the subcolumn after
/// the cast to the `Merge` type. Dropping the name, as a name no child declares at all is dropped,
/// would leave it to `addMissingDefaults`, which fills every row with the subcolumn's default value -
/// wrong results rather than an error. `optimize_functions_to_subcolumns` reaches this on its own by
/// rewriting `variantElement(seed, 'UInt8')` into `seed.UInt8`.
std::optional<String> getColumnToReadInsteadOfSubcolumn(
    const String & column_name, const ColumnsDescription & child_columns, const ColumnsDescription & merge_columns)
{
    /// A column of that exact name wins over any subcolumn of the same name - `Merge` resolves the
    /// name that way itself - so such a name is genuinely missing from the child and gets a default.
    if (hasReadableColumn(merge_columns, column_name))
        return {};

    for (const auto & [name_in_storage, subcolumn_name] : getMergeColumnAndSubcolumnPairs(column_name, merge_columns))
    {
        auto merge_column = merge_columns.tryGetColumn(GetColumnsOptions::AllPhysicalAndAliases, name_in_storage);
        if (merge_column && merge_column->type->tryGetSubcolumnType(subcolumn_name) && child_columns.has(name_in_storage))
            return name_in_storage;
    }

    return {};
}

/// The name a child table reads to serve `column_name`: the name itself if the child declares it as a column or a
/// subcolumn, otherwise the whole column it is derived from after the conversion to the `Merge` type (see
/// `getColumnToReadInsteadOfSubcolumn`). Empty if the child does not read anything for it, then it gets a default.
/// Both the read and the access check of a child use it, so the check authorizes exactly the column that is read.
std::optional<String> getChildColumnToRead(
    const String & column_name,
    const ColumnsDescription & child_columns,
    const ColumnsDescription & merge_columns,
    bool is_child_dependency = false)
{
    if (child_columns.has(column_name))
        return column_name;
    if (child_columns.hasSubcolumn(GetColumnsOptions::All, column_name)
        && (is_child_dependency || !childResolvesSubcolumnToAnotherColumn(column_name, child_columns, merge_columns)))
        return column_name;
    return getColumnToReadInsteadOfSubcolumn(column_name, child_columns, merge_columns);
}

/// Whether a subcolumn of a column a child does not have is taken from the column's default. A subcolumn that only a
/// custom serialization adds (the codes of the `Quantized` codec) is not part of the value and gets its own default.
bool isSubcolumnOfDefaultValue(const NameAndTypePair & column)
{
    const auto & type = column.getTypeInStorage();
    return !type->getCustomSerialization()
        || DataTypeFactory::instance().get(type->getName())->hasSubcolumn(column.getSubcolumnName());
}

std::pair<DataTypePtr, DataTypePtr> nameTupleElementsByPositionImpl(const DataTypePtr & from, const DataTypePtr & to, bool & renamed)
{
    if (from->equals(*to))
        return {from, to};

    const auto * from_nullable = typeid_cast<const DataTypeNullable *>(from.get());
    const auto * to_nullable = typeid_cast<const DataTypeNullable *>(to.get());
    if (from_nullable || to_nullable)
    {
        const auto & from_nested = from_nullable ? from_nullable->getNestedType() : from;
        const auto & to_nested = to_nullable ? to_nullable->getNestedType() : to;
        auto [new_from_nested, new_to_nested] = nameTupleElementsByPositionImpl(from_nested, to_nested, renamed);
        return {
            new_from_nested == from_nested ? from : (from_nullable ? make_intrusive<DataTypeNullable>(new_from_nested) : new_from_nested),
            new_to_nested == to_nested ? to : (to_nullable ? make_intrusive<DataTypeNullable>(new_to_nested) : new_to_nested)};
    }

    const auto * from_array = typeid_cast<const DataTypeArray *>(from.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to.get());
    if (from_array && to_array)
    {
        auto [from_nested, to_nested] = nameTupleElementsByPositionImpl(from_array->getNestedType(), to_array->getNestedType(), renamed);
        return {
            from_nested == from_array->getNestedType() ? from : make_intrusive<DataTypeArray>(from_nested),
            to_nested == to_array->getNestedType() ? to : make_intrusive<DataTypeArray>(to_nested)};
    }

    const auto * from_map = typeid_cast<const DataTypeMap *>(from.get());
    const auto * to_map = typeid_cast<const DataTypeMap *>(to.get());
    if (from_map && to_map)
    {
        auto [from_key, to_key] = nameTupleElementsByPositionImpl(from_map->getKeyType(), to_map->getKeyType(), renamed);
        auto [from_value, to_value] = nameTupleElementsByPositionImpl(from_map->getValueType(), to_map->getValueType(), renamed);
        return {
            from_key == from_map->getKeyType() && from_value == from_map->getValueType() ? from : make_intrusive<DataTypeMap>(from_key, from_value),
            to_key == to_map->getKeyType() && to_value == to_map->getValueType() ? to : make_intrusive<DataTypeMap>(to_key, to_value)};
    }

    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.get());
    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to.get());
    if (!from_tuple || !to_tuple || from_tuple->getElements().empty() || to_tuple->getElements().empty())
        return {from, to};

    DataTypes from_elements = from_tuple->getElements();
    DataTypes to_elements = to_tuple->getElements();
    const auto & to_names = to_tuple->getElementNames();

    std::unordered_map<std::string_view, size_t> from_positions;
    if (from_tuple->hasExplicitNames() && to_tuple->hasExplicitNames())
    {
        const auto & from_names = from_tuple->getElementNames();
        from_positions.reserve(from_names.size());
        for (size_t i = 0; i < from_names.size(); ++i)
            from_positions.emplace(from_names[i], i);
    }

    const bool by_name = std::ranges::any_of(to_names, [&](const auto & name) { return from_positions.contains(name); });
    const bool rename = !from_tuple->hasExplicitNames() && !to_tuple->hasExplicitNames() && from_elements.size() != to_elements.size();
    if (!by_name && !rename && from_elements.size() != to_elements.size())
        return {from, to};

    if (by_name)
    {
        for (size_t i = 0; i < to_elements.size(); ++i)
            if (auto it = from_positions.find(to_names[i]); it != from_positions.end())
                std::tie(from_elements[it->second], to_elements[i])
                    = nameTupleElementsByPositionImpl(from_elements[it->second], to_elements[i], renamed);
    }
    else
    {
        for (size_t i = 0; i < std::min(from_elements.size(), to_elements.size()); ++i)
            std::tie(from_elements[i], to_elements[i]) = nameTupleElementsByPositionImpl(from_elements[i], to_elements[i], renamed);
    }

    renamed |= rename;
    auto rebuild = [&](const DataTypePtr & type, const DataTypeTuple & tuple, const DataTypes & elements) -> DataTypePtr
    {
        if (rename)
            return make_intrusive<DataTypeTuple>(elements, tuple.getElementNames());
        if (elements == tuple.getElements())
            return type;
        if (tuple.hasExplicitNames())
            return make_intrusive<DataTypeTuple>(elements, tuple.getElementNames());
        return make_intrusive<DataTypeTuple>(elements);
    };
    return {rebuild(from, *from_tuple, from_elements), rebuild(to, *to_tuple, to_elements)};
}

/// Elements of two unnamed tuples are paired by position: missing trailing elements get default values and extra ones
/// are dropped, as for missing and extra columns. Returns copies of both types in which such tuples are named by position.
std::optional<std::pair<DataTypePtr, DataTypePtr>> nameTupleElementsByPosition(const DataTypePtr & from, const DataTypePtr & to)
{
    bool renamed = false;
    auto named = nameTupleElementsByPositionImpl(from, to, renamed);
    if (!renamed)
        return {};
    return named;
}

const ActionsDAG::Node & addCastWithTupleElementsByPosition(
    ActionsDAG & dag, const ActionsDAG::Node & node, const DataTypePtr & to, ContextPtr context)
{
    const auto named = nameTupleElementsByPosition(node.result_type, to);
    if (!named)
        return dag.addCast(node, to, {}, context);

    const auto & from_named = dag.addCast(node, named->first, {}, context);
    const auto & to_named = dag.addCast(from_named, named->second, {}, context);
    return dag.addCast(to_named, to, {}, context);
}

using MergeColumnTypes = UnorderedMapWithMemoryTracking<String, std::pair<DataTypePtr, DataTypePtr>>;

/// Wraps every reference to a column of `table_expression` named in `types` into a cast to its `Merge` type. Subqueries are other scopes.
void castColumnsToMergeTypes(
    QueryTreeNodePtr & node,
    const TableExpressionNodePtr & table_expression,
    const MergeColumnTypes & types,
    const ContextPtr & context,
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> & casts)
{
    if (casts.contains(node.get()))
        return;

    if (const auto * column = node->as<ColumnNode>())
    {
        auto it = column->getColumnSourceOrNull() == table_expression ? types.find(column->getColumnName()) : types.end();
        if (it != types.end())
        {
            auto child_column = std::make_shared<ColumnNode>(NameAndTypePair{it->first, it->second.first}, table_expression);
            node = buildCastFunction(child_column, it->second.second, context);
            casts.insert(node.get());
        }
        return;
    }

    for (auto & child : node->getChildren())
        if (child && child->getNodeType() != QueryTreeNodeType::QUERY && child->getNodeType() != QueryTreeNodeType::UNION)
            castColumnsToMergeTypes(child, table_expression, types, context, casts);
}

/// Whether the tree passes a column of `table_expression` named in `types` to `_CAST` with its `Merge` type as target.
bool castsColumnToMergeType(const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression, const MergeColumnTypes & types)
{
    if (const auto * function = node->as<FunctionNode>(); function && function->getFunctionName() == "_CAST")
    {
        const auto & arguments = function->getArguments().getNodes();
        if (!arguments.empty())
            if (const auto * column = arguments[0]->as<ColumnNode>(); column && column->getColumnSourceOrNull() == table_expression)
                if (auto it = types.find(column->getColumnName());
                    it != types.end() && function->getResultType()->equals(*it->second.second))
                    return true;
    }

    for (const auto & child : node->getChildren())
        if (child && child->getNodeType() != QueryTreeNodeType::QUERY && child->getNodeType() != QueryTreeNodeType::UNION
            && castsColumnToMergeType(child, table_expression, types))
            return true;
    return false;
}

/// Whether the tree reads a column of `table_expression` named in `types`. Subqueries are other scopes.
bool readsColumn(const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression, const MergeColumnTypes & types)
{
    checkStackSize();

    if (const auto * column = node->as<ColumnNode>())
        return column->getColumnSourceOrNull() == table_expression && types.contains(column->getColumnName());

    for (const auto & child : node->getChildren())
        if (child && child->getNodeType() != QueryTreeNodeType::QUERY && child->getNodeType() != QueryTreeNodeType::UNION
            && readsColumn(child, table_expression, types))
            return true;
    return false;
}

/// The type of `node` when the columns of `table_expression` named in `types` have their child types, as the child resolves it,
/// or nullptr when `node` is not built of columns of `table_expression`, constants and `FunctionFactory` functions.
DataTypePtr getChildResultType(
    const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression, const MergeColumnTypes & types, const ContextPtr & context)
{
    if (const auto * column = node->as<ColumnNode>())
    {
        if (column->getColumnSourceOrNull() != table_expression)
            return nullptr;
        auto it = types.find(column->getColumnName());
        return it != types.end() ? it->second.first : column->getColumnType();
    }
    if (const auto * constant = node->as<ConstantNode>())
        return constant->hasSourceExpression() && readsColumn(constant->getSourceExpression(), table_expression, types)
            ? nullptr : node->getResultType();

    const auto * function = node->as<FunctionNode>();
    if (!function || !function->isOrdinaryCall())
        return nullptr;
    const auto resolver = FunctionFactory::instance().tryGet(function->getFunctionName(), context);
    if (!resolver)
        return nullptr;
    auto arguments = function->getArgumentColumns();
    const auto & argument_nodes = function->getArguments().getNodes();
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        auto type = getChildResultType(argument_nodes[i], table_expression, types, context);
        if (!type)
            return nullptr;
        if (!argument_nodes[i]->as<ConstantNode>())
            arguments[i].type = std::move(type);
    }
    return resolver->build(arguments)->getResultType();
}

/// Whether an aggregate function over a column of `table_expression` named in `types` has no state over the child types, or one that
/// does not convert to its state over the `Merge` types (see `FunctionCast::createAggregateFunctionWrapper`). An aggregate with an
/// argument `getChildResultType` cannot resolve is not probed.
bool hasUnconvertibleAggregateState(
    const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression, const MergeColumnTypes & types, const ContextPtr & context)
{
    if (const auto * function = node->as<FunctionNode>();
        function && function->isAggregationCall() && readsColumn(function->getArgumentsNode(), table_expression, types))
    {
        try
        {
            DataTypes child_types;
            for (const auto & argument : function->getArguments().getNodes())
                if (auto type = getChildResultType(argument, table_expression, types, context))
                    child_types.push_back(std::move(type));
            if (child_types.size() == function->getArguments().getNodes().size())
            {
                const auto aggregate = function->getAggregateFunction();
                AggregateFunctionProperties properties;
                const auto child_aggregate = AggregateFunctionFactory::instance().get(
                    function->getFunctionName(), function->getNullsAction(), child_types, aggregate->getParameters(), properties);
                if (!child_aggregate->haveSameStateRepresentation(*aggregate))
                    return true;
            }
        }
        catch (const Exception &)
        {
            /// The child cannot build the aggregate or an argument over its own types, so it runs only with the casts.
            return true;
        }
    }

    for (const auto & child : node->getChildren())
        if (child && child->getNodeType() != QueryTreeNodeType::QUERY && child->getNodeType() != QueryTreeNodeType::UNION
            && hasUnconvertibleAggregateState(child, table_expression, types, context))
            return true;
    return false;
}

}

bool StorageMerge::supportedPrewhereColumnsIncludeSubcolumns() const
{
    /// The filter is re-derived against every child, so a subcolumn rides its origin column
    /// only if all of them resolve it.
    bool include_subcolumns = true;
    forEachTable([&](const StoragePtr & table)
    {
        include_subcolumns = include_subcolumns && table->supportedPrewhereColumnsIncludeSubcolumns();
    });
    return include_subcolumns;
}

QueryProcessingStage::Enum StorageMerge::getQueryProcessingStage(
    ContextPtr local_context,
    QueryProcessingStage::Enum to_stage,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info) const
{
    /// In case of JOIN or ARRAY JOIN the first stage (which includes JOIN/ARRAY JOIN)
    /// should be done on the initiator always.
    ///
    /// Since in case of JOIN query on shards will receive query without JOIN (and their columns).
    /// (see removeJoin())
    ///
    /// ARRAY JOIN also requires FetchColumns because `buildQueryPlanForArrayJoinNode` expects
    /// the child plan to be at FetchColumns stage. If we return a later stage here,
    /// the ARRAY JOIN processing is skipped entirely in `buildJoinTreeQueryPlan`
    /// (see the early return when stage != FetchColumns), leading to missing chunk info
    /// in MergingAggregatedTransform.
    ///
    /// And for this we need to return FetchColumns.
    if (const auto * select = query_info.query->as<ASTSelectQuery>(); select && (hasJoin(*select) || hasArrayJoin(*select)))
        return QueryProcessingStage::FetchColumns;

    static thread_local UnorderedSetWithMemoryTracking<const IStorage *> tables_in_walk;
    if (!tables_in_walk.insert(this).second)
        throwMergeTableCycle();
    SCOPE_EXIT({ tables_in_walk.erase(this); });

    auto stage_in_source_tables = QueryProcessingStage::FetchColumns;

    DatabaseTablesIterators database_table_iterators = database_name_or_regexp.getDatabaseIterators(local_context);

    size_t selected_table_size = 0;
    bool any_child_conversion_breaks_order = false;
    /// These are the types `convertAndFilterSourceStream` casts every child stream to, because the
    /// same snapshot builds the common header (see `read`). Aliases cross that boundary as well, so
    /// they are compared too; `Ephemeral` is not, since it is never read from a source table.
    const GetColumnsOptions order_relevant_columns(GetColumnsOptions::AllPhysicalAndAliases);
    const auto & declared_columns = storage_snapshot->metadata->getColumns();

    for (const auto & iterator : database_table_iterators)
    {
        auto database = DatabaseCatalog::instance().tryGetDatabase(iterator->databaseName());

        while (iterator->isValid())
        {
            const auto & nested = iterator->table();
            auto table = nested.get() == this ? nested : tableForRead(database, iterator->name(), nested, local_context);
            if (table && table.get() != this)
            {
                ++selected_table_size;
                const auto table_metadata = table->getInMemoryMetadataPtr(local_context, false);
                stage_in_source_tables = std::max(
                    stage_in_source_tables,
                    table->getQueryProcessingStage(local_context, to_stage,
                        table->getStorageSnapshot(table_metadata, local_context), query_info));

                for (const auto & child_column : table_metadata->getColumns().get(order_relevant_columns))
                {
                    auto declared_column = declared_columns.tryGetColumn(order_relevant_columns, child_column.name);
                    if (declared_column && !conversionPreservesOrder(*child_column.type, *declared_column->type))
                        any_child_conversion_breaks_order = true;
                }
            }

            iterator->next();
        }
    }

    auto stage = selected_table_size == 1 ? stage_in_source_tables : std::min(stage_in_source_tables, QueryProcessingStage::WithMergeableState);

    /// Caller asked for WithMergeableState but a child reported a higher stage
    /// (e.g. Distributed with `distributed_group_by_no_merge=1` reports Complete).
    /// Cap to WithMergeableState so we don't emit finalized values where the caller
    /// expects AggregateFunction states - otherwise `convertAndFilterSourceStream`
    /// throws CANNOT_CONVERT_TYPE. The multi-table branch above already caps at
    /// WithMergeableState for the same reason; this extends it to the single-table branch.
    ///
    /// Only when the caller asked for exactly WithMergeableState: for FetchColumns the
    /// caller wants raw columns, the child's higher stage (Complete from a single-shard
    /// Distributed) is fine, and raising it to WithMergeableState routes the child onto a
    /// path that keeps the analyzer-qualified `__table1.name` header (THERE_IS_NO_COLUMN
    /// under serialize_query_plan).
    if (to_stage == QueryProcessingStage::WithMergeableState && stage > to_stage)
        stage = QueryProcessingStage::WithMergeableState;

    /// Gated on the effective stage, not on `to_stage`: a single-node `Distributed` child returns
    /// `Complete` even for a `FetchColumns` request, and that is deliberately kept above.
    if (stage > QueryProcessingStage::FetchColumns && any_child_conversion_breaks_order)
        return QueryProcessingStage::FetchColumns;

    return stage;
}

VirtualColumnsDescription StorageMerge::createVirtuals()
{
    VirtualColumnsDescription desc;

    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);

    return desc;
}

StorageMetadataHandle StorageMerge::getInMemoryMetadataPtr(ContextPtr query_context, bool bypass_metadata_cache) const
{
    auto base_metadata = IStorage::getInMemoryMetadataPtr(query_context, bypass_metadata_cache);
    if (!query_context)
        return base_metadata;

    auto virtuals = createVirtuals();
    try
    {
        const auto & access = query_context->getAccess();
        if (auto first_table = traverseTablesUntil([&access, &query_context](auto && table)
        {
            if (!table)
                return false;

            /// An `Alias` reports its target's virtual columns, so inheriting them needs the
            /// privilege on the target that reading the target's columns requires.
            if (const auto * alias = table->template as<StorageAlias>();
                alias && !alias->isTargetTableGranted(query_context, AccessType::SHOW_COLUMNS, {}))
                return false;

            auto id = table->getStorageID();
            return access->isGranted(AccessType::SHOW_TABLES, id.database_name, id.table_name);
        }))
        {
            const auto source_table_metadata = first_table->getInMemoryMetadataPtr(query_context, bypass_metadata_cache);
            for (const auto & column : source_table_metadata->virtuals)
            {
                if (virtuals.has(column.name))
                    continue;

                virtuals.add(column);
            }
        }
    }
    catch (const Exception & e)
    {
        /// The source database may have been dropped (`UNKNOWN_DATABASE`), or it may be the internal
        /// database of temporary tables, which `getDatabaseIterator` refuses to enumerate
        /// (`DATABASE_ACCESS_DENIED`). Neither should prevent resolving the table's own metadata:
        /// the virtual columns of the source tables are a best-effort enrichment, and an actual read
        /// still throws in `getDatabaseIterators`. In particular, loading a stored table definition
        /// (`ATTACH`, backup `RESTORE`, replicated-database replay) validates the storage through here.
        if (e.code() != ErrorCodes::UNKNOWN_DATABASE && e.code() != ErrorCodes::DATABASE_ACCESS_DENIED)
            throw;
    }

    return std::make_shared<StorageInMemoryMetadata>(base_metadata->withVirtuals(std::move(virtuals)));
}

void StorageMerge::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    const size_t max_block_size,
    size_t num_streams)
{
    /// What will be result structure depending on query processed stage in source tables?
    auto common_header = getHeaderForProcessingStage(column_names, storage_snapshot, query_info, local_context, processed_stage);

    if (processed_stage != QueryProcessingStage::FetchColumns)
    {
        auto block = *common_header;
        /// Remove constants.
        /// For StorageDistributed some functions like `hostName` that are constants only for local queries.
        for (auto & column : block)
            column.column = column.column->convertToFullColumnIfConst();
        common_header = std::make_shared<const Block>(std::move(block));
    }

    auto step = std::make_unique<ReadFromMerge>(
        column_names,
        query_info,
        storage_snapshot,
        local_context,
        common_header,
        max_block_size,
        num_streams,
        shared_from_this(),
        processed_stage);

    query_plan.addStep(std::move(step));
}

ReadFromMerge::ReadFromMerge(
    const Names & column_names_,
    const SelectQueryInfo & query_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    SharedHeader common_header_,
    size_t max_block_size,
    size_t num_streams,
    StoragePtr storage,
    QueryProcessingStage::Enum processed_stage)
    : SourceStepWithFilter(common_header_, column_names_, query_info_, storage_snapshot_, context_)
    , required_max_block_size(max_block_size)
    , requested_num_streams(num_streams)
    , common_header(common_header_)
    , all_column_names(column_names_)
    , storage_merge(std::move(storage))
    , merge_storage_snapshot(storage_snapshot)
    , common_processed_stage(processed_stage)
{
}

/// True if the outer query has subquery sets (`IN (SELECT ...)`). Such a set is owned by the outer
/// plan: its `DelayedCreatingSetsStep` builds it, and a child plan only references it through the
/// filter pushed down from the outer `WHERE`. Worker tasks need a set with its values
/// (`QueryPlan::serializeForDistributedTask`), and only the plan that owns a set prepares it that way
/// in `convertToDistributed`, so a distributed child fragment referencing an outer set fails with
/// `Cannot ship an IN-subquery set to distributed-plan worker tasks`.
static bool queryHasSubquerySets(const SelectQueryInfo & query_info)
{
    if (query_info.planner_context && query_info.planner_context->getPreparedSets().hasSubqueries())
        return true;
    if (query_info.prepared_sets && query_info.prepared_sets->hasSubqueries())
        return true;
    return false;
}

/// Optimization settings for a child plan of a `Merge` table.
///
/// Parallel replicas must stay disabled here. The outer plan has decided its own
/// parallel-replicas strategy, and distributing the child read from here ships a fragment that
/// silently loses the filters pushed down into it.
///
/// `make_distributed_plan` is decided per child (see 04367_distributed_plan_merge_scatter_multishard;
/// the second, materializing run of the transforms in `ReadFromMerge::buildPipeline` is fenced by
/// `planContainsLogicalExchange`). The outer plan itself always falls back: `ReadFromMerge` cannot
/// execute remotely.
///
/// This function is called several times for the same child, and the context it gets differs between
/// the calls, which is why the recorded verdict is re-applied by hand below instead of calling
/// `QueryPlan::applyDistributedPlanFallbackToLocal` unconditionally:
///  1. `createChildrenPlans` passes the child's own copy of the context. The children are created
///     lazily from `getChildPlans` inside the outer plan's distributability walk, before the outer
///     verdict is recorded, so the copy still carries `make_distributed_plan = 1` and the child decides
///     for itself. `applyDistributedPlanFallbackToLocal` records the verdict on the child plan.
///  2. `addFilter` and `buildPipeline` pass the outer query context. By then the outer plan has fallen
///     back and written `make_distributed_plan = 0` into it. `applyDistributedPlanFallbackToLocal` only
///     ever lowers the flag and returns at once when the incoming settings already say 0, so calling it
///     here would build an accepted child with the flag off, and the logical exchanges inserted in
///     call 1 would be built as pass-throughs. The verdict has to be applied in both directions, and
///     that is what the branches below do.
static QueryPlanOptimizationSettings getChildPlanOptimizationSettings(
    const ContextPtr & context,
    const SelectQueryInfo & query_info,
    QueryPlan & child_plan,
    const std::shared_ptr<const DistributedPlanLocalObject> & child_local_object)
{
    QueryPlanOptimizationSettings optimization_settings(context);
    optimization_settings.enable_parallel_replicas = false;
    /// What this child resolved is in its own record, not in the one of the outer query.
    optimization_settings.distributed_plan_local_object = child_local_object;

    /// A child referencing an outer subquery set cannot ship it, so it is never asked to decide and
    /// runs locally. This must come first: a decision taken here would insert the logical exchanges
    /// into the child plan, and they would then be built as pass-throughs.
    if (queryHasSubquerySets(query_info))
    {
        optimization_settings.make_distributed_plan = false;
        return optimization_settings;
    }

    if (!child_plan.isInitialized())
        return optimization_settings;

    /// The child's verdict lives on the plan, not in the context these settings come from. An accepted
    /// child is built distributed even from the flipped outer context (call 2), a rejected one stays
    /// local, and an undecided child decides now on the setting of its own context (call 1).
    if (child_plan.staysDistributed())
        optimization_settings.make_distributed_plan = true;
    else if (child_plan.didFallBackToLocal())
        optimization_settings.make_distributed_plan = false;
    else
        child_plan.applyDistributedPlanFallbackToLocal(optimization_settings);
    return optimization_settings;
}

void ReadFromMerge::addFilter(FilterDAGInfo filter)
{
    output_header = std::make_shared<const Block>(FilterTransform::transformHeader(
            *output_header,
            &filter.actions,
            filter.column_name,
            filter.do_remove_column));

    if (child_plans)
    {
        /// Propagate new filter to all child plans if they are already present
        for (auto & child : *child_plans)
        {
            if (!child.plan.isInitialized())
                continue;

            auto filter_step = std::make_unique<FilterStep>(
                child.plan.getCurrentHeader(),
                filter.actions.clone(),
                filter.column_name,
                filter.do_remove_column);

            child.plan.addStep(std::move(filter_step));

            /// Push down this newly added filter if possible
            child.plan.optimize(getChildPlanOptimizationSettings(context, query_info, child.plan, child.distributed_plan_local_object));
        }
    }

    pushed_down_filters.push_back(std::move(filter));
}

namespace
{

/// Passes two-level partially aggregated chunks on as single-level, so the merging step re-buckets their keys itself.
class ForgetAggregationBucketsTransform final : public ISimpleTransform
{
public:
    explicit ForgetAggregationBucketsTransform(const SharedHeader & header_) : ISimpleTransform(header_, header_, false) {}
    String getName() const override { return "ForgetAggregationBucketsTransform"; }

protected:
    void transform(Chunk & chunk) override
    {
        auto info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
        if (!info || info->bucket_num < 0)
            return;

        auto single_level_info = std::make_shared<AggregatedChunkInfo>();
        single_level_info->is_overflows = info->is_overflows;
        chunk.getChunkInfos().extract<AggregatedChunkInfo>();
        chunk.getChunkInfos().add(std::move(single_level_info));
    }
};

bool haveSameColumnTypes(const Block & lhs, const Block & rhs)
{
    if (lhs.columns() != rhs.columns())
        return false;
    for (size_t i = 0; i < lhs.columns(); ++i)
        if (!lhs.getByPosition(i).type->equals(*rhs.getByPosition(i).type))
            return false;
    return true;
}

}

/// Converts the sibling pipelines `ReadFromMerge` is about to unite to one header with the declared columns.
static void reconcileSiblingPipelineHeaders(
    std::span<const std::unique_ptr<QueryPipelineBuilder>> pipelines, const Block & declared_header)
{
    if (pipelines.size() < 2)
        return;

    /// Children are converted to the common Merge header before being optimized, and are optimized
    /// independently afterwards, so a sibling can carry a column the step does not declare, and constant
    /// folding can leave a column Const in one sibling and not in another.
    /// Siblings are matched by name, which is the rule the conversion below resolves columns with.
    const auto & first = pipelines.front()->getHeader();
    ColumnsWithTypeAndName reference = declared_header.getColumnsWithTypeAndName();
    for (auto & column : reference)
        if (const auto * sibling_column = first.findByName(column.name))
            column = *sibling_column;

    ColumnsWithTypeAndName common = reconcileConstness(
        reference,
        pipelines.size(),
        [&](size_t sibling, size_t, const String & name) { return pipelines[sibling]->getHeader().findByName(name); });

    /// Every sibling needs comparing even when nothing was materialized above: a sibling may hold an
    /// undeclared column, or a Const exactly where the first holds a full column.
    auto target = std::make_shared<const Block>(std::move(common));
    for (const auto & cur_pipeline : pipelines)
    {
        if (blocksHaveEqualStructure(cur_pipeline->getHeader(), *target))
            continue;

        auto converting_dag = ActionsDAG::makeConvertingActions(
            cur_pipeline->getHeader().getColumnsWithTypeAndName(),
            target->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            nullptr);

        auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));
        cur_pipeline->addSimpleTransform([&](const SharedHeader & cur_header)
        {
            return std::make_shared<ExpressionTransform>(cur_header, converting_actions);
        });
    }
}

void ReadFromMerge::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    filterTablesAndCreateChildrenPlans();

    if (selected_tables.empty())
    {
        pipeline.init(Pipe(std::make_shared<NullSource>(output_header)));
        return;
    }

    QueryPlanResourceHolder resources;
    VectorWithMemoryTracking<std::unique_ptr<QueryPipelineBuilder>> pipelines;

    auto table_it = selected_tables.begin();
    auto modified_context = Context::createCopy(context);
    for (size_t i = 0; i < selected_tables.size(); ++i, ++table_it)
    {
        auto & child_plan = child_plans->at(i);
        const auto & table = *table_it;

        /// See `concatStreamsOfSinglePartReads`. The check is before the pipeline, which consumes the parts of the index analysis.
        const bool concat_streams = concat_max_bytes_to_prefetch && child_plan.plan.isInitialized()
            && QueryPlanOptimizations::givesConsecutiveRangesOfOnePart(*child_plan.plan.getRootNode());

        auto source_pipeline = buildPipeline(child_plan, common_processed_stage);

        if (source_pipeline && source_pipeline->initialized())
        {
            const size_t num_streams = source_pipeline->getNumStreams();
            if (concat_streams && num_streams > 1)
            {
                /// The merge above lets every stream buffer `concat_max_bytes_per_stream`. A smaller shared budget would read ahead less.
                const size_t max_buffered_bytes = std::max(concat_max_bytes_to_prefetch, num_streams * concat_max_bytes_per_stream);
                source_pipeline->addTransform(
                    std::make_shared<PrefetchingConcatProcessor>(source_pipeline->getSharedHeader(), num_streams, max_buffered_bytes));
            }

            resources.storage_holders.push_back(std::get<1>(table));
            resources.table_locks.push_back(std::get<2>(table));

            pipelines.emplace_back(std::move(source_pipeline));
        }
    }

    if (pipelines.empty())
    {
        pipeline.init(Pipe(std::make_shared<NullSource>(output_header)));
        return;
    }

    reconcileSiblingPipelineHeaders(pipelines, *output_header);

    pipeline = QueryPipelineBuilder::unitePipelines(std::move(pipelines));

    // It's possible to have many tables read from merge, resize(num_streams) might open too many files at the same time.
    // Using narrowPipe instead. But in case of reading in order of primary key, we cannot do it,
    // because narrowPipe doesn't preserve order. Also, if we are doing a memory efficient distributed agggregation, bucket
    // order must be preserved.
    //
    // Order must be preserved as well when the children were read at a stage where the query's `ORDER BY` has already
    // run remotely: every child then sorts on its own (a `Distributed` child sorts on the shards), so the step on top
    // of `ReadFromMerge` is `Sorting (Merge sorted streams ... for ORDER BY)`, which requires each input stream to be
    // sorted. Narrowing would feed it unsorted streams, silently producing a wrongly ordered - and, together with
    // `LIMIT`, incomplete - result.
    //
    // That happens at any stage above `WithMergeableState` (the remote side did the full `ORDER BY`), and at
    // `WithMergeableState` only for queries without aggregation and window functions - the same conditions under
    // which the remote part of a distributed query performs the preliminary sort (and the planner merges sorted
    // streams instead of doing a full sort on the initiator). For example, a window function query over `Distributed`
    // is processed only up to `WithMergeableState` with no remote sort, so narrowing remains allowed.
    const bool children_produce_sorted_streams = queryHasOrderBy(query_info)
        && (common_processed_stage > QueryProcessingStage::WithMergeableState
            || (common_processed_stage > QueryProcessingStage::FetchColumns && !query_info.need_aggregate
                && !query_info.has_window));

    // Memory efficient distributed aggregation delivers two-level blocks bucket by bucket, and that bucket order must be
    // preserved. It can only happen when the query aggregates: without aggregation there are no buckets at all, so the
    // setting alone - it is enabled by default - must not keep every shard's stream alive. Otherwise the very fan-out
    // this optimization guards against would come back for all the other queries stopping at `WithMergeableState`, such
    // as the window function queries above.
    const bool memory_efficient_aggregation = query_info.need_aggregate
        && context->getSettingsRef()[Setting::distributed_aggregation_memory_efficient]
        && common_processed_stage == QueryProcessingStage::Enum::WithMergeableState;

    const bool should_not_narrow = query_info.input_order_info
        || children_produce_sorted_streams
        || memory_efficient_aggregation;
    if (!should_not_narrow)
    {
        size_t tables_count = selected_tables.size();
        Float64 num_streams_multiplier = std::min(
            static_cast<Float64>(tables_count),
            std::floor(std::max(1.0, static_cast<Float64>(context->getSettingsRef()[Setting::max_streams_multiplier_for_merge_tables]))));
        size_t num_streams = applyStreamsMultiplier(requested_num_streams, num_streams_multiplier);

        pipeline.narrow(num_streams);
    }

    pipeline.addResources(resources);
}

/// Whether the query tree references the given column of the given table expression anywhere - in
/// the projection, in a filter, inside an alias expression, or in any subquery.
/// `ReadFromMerge::getModifiedQueryInfo` replaces every such reference with a constant carrying the
/// child's own name, so a query that references the column must never reuse another child's cached
/// rewritten query tree, even when the column is not among the columns the plan reads. A column of
/// the same name that comes from another table expression (e.g. another `Merge` table in a
/// subquery or a `JOIN`) is not rewritten, so it does not count.
static bool queryTreeReferencesColumn(const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression, const String & column_name)
{
    if (!node || !table_expression)
        return false;

    bool found = false;
    traverseQueryTree(node, Everything{},
        [&](const QueryTreeNodePtr & current_node)
        {
            if (const auto * column_node = current_node->as<ColumnNode>())
                found |= column_node->getColumnName() == column_name
                    && column_node->getColumnSourceOrNull() == table_expression;
        });

    return found;
}

void ReadFromMerge::filterTablesAndCreateChildrenPlans()
{
    if (child_plans)
        return;

    /// The Merge-level `_database`/`_table` virtual columns identify the child table a row came
    /// from, and `getSelectedTables` prunes children by evaluating a filter on them against the
    /// child's own name. So the Merge produces them itself with that same name, and never requests
    /// them from the child: a child that delegates its read (`Distributed`, a nested `Merge`,
    /// `Buffer`) would stamp the name of whatever storage eventually reads the rows, and the values
    /// would contradict the pruning, silently dropping rows (see `00717_merge_and_distributed`).
    has_database_virtual_column = false;
    has_table_virtual_column = false;
    column_names.clear();
    column_names.reserve(all_column_names.size());

    for (const auto & column_name : all_column_names)
    {
        if (column_name == "_database" && merge_storage_snapshot->metadata->isVirtualColumn(column_name))
            has_database_virtual_column = true;
        else if (column_name == "_table" && merge_storage_snapshot->metadata->isVirtualColumn(column_name))
            has_table_virtual_column = true;
        else
            column_names.push_back(column_name);
    }

    /// The `_table` substitution in `getModifiedQueryInfo` is not conditioned on the column being
    /// requested, so the query-info cache must look at every reference to it, not only at
    /// `has_table_virtual_column`.
    query_references_table_virtual_column = has_table_virtual_column
        || (merge_storage_snapshot->metadata->isVirtualColumn("_table")
            && queryTreeReferencesColumn(query_info.query_tree, query_info.table_expression, "_table"));

    selected_tables = getSelectedTables(context);
    child_plans = createChildrenPlans(query_info);

    /// A `'break'`-mode deadline stops that loop early, so drop the tables left unplanned to keep
    /// `selected_tables` aligned 1:1 with `child_plans` for every reader.
    if (child_plans->size() < selected_tables.size())
        selected_tables.resize(child_plans->size());
}

std::vector<ReadFromMerge::ChildPlan> ReadFromMerge::createChildrenPlans(SelectQueryInfo & query_info_) const
{
    if (selected_tables.empty())
        return {};

    std::vector<ChildPlan> res;

    /// Materialized CTEs the outer query references. Each child plan below is optimized
    /// on its own, and `resolveMaterializingCTEs` claims a CTE globally
    /// (`MaterializedCTE::is_materialization_planned`): the first child plan to be
    /// optimized would move the CTE's plan into *its* tree and leave every other
    /// `DelayedMaterializingCTEsStep` for that CTE - in the sibling children and in the
    /// outer plan - degenerate. The writer would then sit in one child's pipeline while
    /// the readers sit in another, with no `DelayedPortsProcessor` between them, and
    /// `ReadFromMemoryStorageStep` would (rightly) report a missing gate.
    ///
    /// So the children must not claim these: strip their steps and let the outer plan,
    /// whose `MaterializingCTEsStep` sits above the whole merge, own the materialization
    /// and gate every child. This mirrors what `DelayedCreatingSetsStep::makePlansForSets`
    /// does with pre-built IN-subquery plans. A CTE defined *inside* one child (a `View`
    /// with its own `WITH ... AS MATERIALIZED`) is not in this set, so that child keeps
    /// owning it - it is the only reader.
    const auto outer_materialized_ctes = collectMaterializedCTEsFromQueryTree(query_info.query_tree);

    size_t tables_count = selected_tables.size();
    Float64 num_streams_multiplier = std::min(
        static_cast<Float64>(tables_count),
        std::max(1.0, static_cast<double>(context->getSettingsRef()[Setting::max_streams_multiplier_for_merge_tables])));
    size_t num_streams = applyStreamsMultiplier(requested_num_streams, num_streams_multiplier);

    /// A trivial LIMIT bounds the rows that all child reads can produce. `GenerateRandom`
    /// creates blocks of `required_max_block_size` rows and limits its sources accordingly.
    /// Apply the same bound here, so the aggregate guard does not reject a safe limited read
    /// before the child storage gets the opportunity to apply its reduction.
    if (query_info_.trivial_limit)
    {
        const size_t streams_for_limit = static_cast<size_t>(query_info_.trivial_limit / required_max_block_size)
            + (query_info_.trivial_limit % required_max_block_size != 0);
        num_streams = std::min(num_streams, streams_for_limit);
    }

    /// Check the aggregate source count before building child plans: `Merge` fan-out can keep every
    /// child below the limit while exceeding it in total. Storages which know a tighter bound expose
    /// it through `IStorage::getMaxReadStreams`; proxies forward that capability to their nested storage.
    /// When there are fewer requested streams than tables, every table still gets one stream.
    /// Otherwise, the current distributor gives every table `num_streams / tables_count` streams
    /// and discards the remainder.
    static constexpr size_t max_streams_for_merge_read = 65536;
    const size_t streams_per_table = tables_count >= num_streams ? 1 : num_streams / tables_count;
    size_t total_streams = 0;
    for (const auto & table : selected_tables)
    {
        const size_t child_streams = std::get<1>(table)->getMaxReadStreams(streams_per_table, context);
        if (child_streams > max_streams_for_merge_read - total_streams)
            throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
                "Too many streams for a `Merge` table read (the maximum is {}). "
                "Lower `max_streams_to_max_threads_ratio`, `max_threads`, or `max_streams_multiplier_for_merge_tables`",
                max_streams_for_merge_read);
        total_streams += child_streams;
    }

    size_t remaining_streams = num_streams;

    if (order_info)
        query_info_.input_order_info = order_info;

    auto logger = getLogger("StorageMerge");

    /// A `FINAL` read is never distributed, so leave its children exactly as before.
    const auto & settings = context->getSettingsRef();
    const bool keep_parallel_replicas_for_children = settings[Setting::parallel_replicas_plan_based]
        && settings[Setting::parallel_replicas_allow_merge_tables] && !InterpreterSelectQuery::isQueryWithFinal(query_info);

    /** Cache getModifiedQueryInfo results per column structure.
      * For tables with identical columns, getModifiedQueryInfo produces functionally identical results
      * (same cloned query tree, same aliases, same column names). The only differences are the table
      * reference and storage pointer, which are handled separately by createPlanForTable.
      * This avoids O(N * query_tree_size) cloning for N tables with the same structure.
      */
    struct CachedModifiedQueryInfo
    {
        SelectQueryInfo query_info;
        Names column_names_as_aliases;
        bool is_smallest_column_requested = false;
        Aliases aliases;
    };
    std::unordered_map<String, CachedModifiedQueryInfo> query_info_cache;

    QueryStatusPtr query_status = context->getProcessListElementSafe();

    /// Decided per query: if any child would return an unconvertible aggregate state, every child casts all its drifted columns.
    bool cast_drifted_columns = false;
    if (common_processed_stage == QueryProcessingStage::WithMergeableState && query_info.query_tree && query_info.table_expression)
    {
        const auto & merge_columns = merge_storage_snapshot->metadata->getColumns();
        MergeColumnTypes all_drifted;
        for (const auto & table : selected_tables)
        {
            /// The metadata the stage was chosen from; the loop below takes the planning snapshot per child, after `checkTimeLimit`.
            StorageMetadataPtr metadata = std::get<StorageMetadataPtr>(table);
            if (!metadata)
            {
                const auto metadata_handle = std::get<1>(table)->getInMemoryMetadataPtr(context, false);
                metadata = metadata_handle;
            }
            MergeColumnTypes drifted;
            for (const auto & child_column : metadata->getColumns().getAllPhysical())
                if (auto merge_column = merge_columns.tryGetColumn(GetColumnsOptions::AllPhysical, child_column.name); merge_column
                    && !recursiveRemoveLowCardinality(child_column.type)->equals(*recursiveRemoveLowCardinality(merge_column->type)))
                    drifted.emplace(child_column.name, std::pair{child_column.type, merge_column->type});
            if (!cast_drifted_columns && !drifted.empty())
                cast_drifted_columns = hasUnconvertibleAggregateState(query_info.query_tree, query_info.table_expression, drifted, context);
            all_drifted.insert(drifted.begin(), drifted.end());
        }
        cast_drifted_columns = cast_drifted_columns
            && !castsColumnToMergeType(query_info.query_tree, query_info.table_expression, all_drifted);
    }

    /// Settings will be modified when planning children tables.
    for (const auto & table : selected_tables)
    {
        /// Building a plan (including query analysis) for every child table can take a long time when
        /// the Merge table matches many tables, so honor `KILL QUERY` and `max_execution_time` between tables.
        /// `checkTimeLimit` throws for `KILL QUERY` and `timeout_overflow_mode = 'throw'`; for `'break'` it
        /// returns false instead, and the caller then truncates `selected_tables` to the plans built here.
        if (query_status && !query_status->checkTimeLimit())
            break;

        FailPointInjection::pauseFailPoint(FailPoints::storage_merge_create_children_plans_pause);

        const auto & storage = std::get<1>(table);

        LOG_TRACE(logger, "Building plan for child table {}", storage->getStorageID().getNameForLogs());

        try
        {
            auto modified_context = Context::createCopy(context);
            /// The child decides `make_distributed_plan` for itself, see `getChildPlanOptimizationSettings`.
            modified_context->forkDistributedPlanLocalObject();
            /// A child is read by its bound identity: names generated for it and its stored definitions are read as written.
            modified_context->setAllowCompoundTableIdentifierQualification(false);
            if (modified_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
                modified_context->setSetting("enable_case_insensitive_syntax", false);
            /// See `getChildPlanOptimizationSettings`: a child plan must never use parallel
            /// replicas. The setting is cleared in the context as well, because the
            /// parallel-replicas conversion re-checks `canUseParallelReplicasOnInitiator` against
            /// the context captured by the reading step, not only the optimization settings, and
            /// nested interpreters (e.g. for a `View` child) derive their own settings from this
            /// context. `make_distributed_plan` is cleared under the same condition as in
            /// `getChildPlanOptimizationSettings`.
            ///
            /// The exception is a plain `MergeTree` child of a `Merge` read which is going to be expanded
            /// for the plan-based parallel replicas (see `expandForParallelReplicas`): its read becomes an
            /// ordinary read of the outer plan, which is distributed there, and that conversion needs the
            /// setting in the context this read captures. Such a child is read directly, without a nested
            /// interpreter, and its own plan is still never distributed - `getChildPlanOptimizationSettings`
            /// disables the transformation for it regardless of the context.
            if (!keep_parallel_replicas_for_children || !storage->isMergeTree())
                modified_context->setSetting("enable_parallel_replicas", Field(0));
            if (queryHasSubquerySets(query_info))
                modified_context->setSetting("make_distributed_plan", Field(0));

            size_t current_need_streams = tables_count >= num_streams ? 1 : (num_streams / tables_count);
            size_t current_streams = std::min(current_need_streams, remaining_streams);
            remaining_streams -= current_streams;
            current_streams = std::max(1uz, current_streams);

            /// Storages with a tighter source bound may otherwise recreate the raw stream request
            /// with their optional output resize, so preserve the reported bound here.
            if (storage->getMaxReadStreams(current_streams, context) < current_streams)
                modified_context->setSetting("parallelize_output_from_storages", Field(0));

            bool sampling_requested = query_info.getSampleSizeRatio().has_value();

            /// If sampling requested, then check that table supports it.
            if (sampling_requested && !storage->supportsSampling())
                throw Exception(ErrorCodes::SAMPLING_NOT_SUPPORTED, "Illegal SAMPLE: table {} doesn't support sampling", storage->getStorageID().getNameForLogs());

            Aliases aliases;
            RowPolicyDataOpt row_policy_data_opt;
            StorageMetadataPtr storage_metadata_snapshot = std::get<StorageMetadataPtr>(table);
            if (!storage_metadata_snapshot)
                storage_metadata_snapshot = getChildMetadataSnapshot(storage, modified_context);

            if (storage_metadata_snapshot->getColumns().empty())
            {
                /// An `Alias` reports its target's metadata, so the empty column list belongs to the target.
                const auto * alias = storage->as<StorageAlias>();
                const StoragePtr alias_target = alias ? alias->tryGetTargetTable() : nullptr;
                const IStorage * columns_owner = alias ? alias_target.get() : storage.get();

                /// (Assuming that view has empty list of columns if it's parameterized.)
                const auto * view = columns_owner ? columns_owner->as<StorageView>() : nullptr;
                if (view && view->isParameterizedView())
                    throw Exception(ErrorCodes::STORAGE_REQUIRES_PARAMETER, "Parameterized view can't be queried through a Merge table.");

                if (alias && !alias_target)
                    throw Exception(
                        ErrorCodes::UNKNOWN_TABLE,
                        "Table {} matched by the regexp of {} is an `Alias` whose target table is missing",
                        storage->getStorageID().getNameForLogs(),
                        storage_merge->getStorageID().getNameForLogs());

                throw Exception(
                    ErrorCodes::UNSUPPORTED_METHOD,
                    "Table {} matched by the regexp of {} has no columns to read",
                    storage->getStorageID().getNameForLogs(),
                    storage_merge->getStorageID().getNameForLogs());
            }

            /// `StorageMerge::getQueryProcessingStage` refuses a delegated stage when a child's type
            /// converts to the declared one without preserving the order, but it decides that from
            /// its own child enumeration and metadata snapshots. This loop reads a later, frozen
            /// set, so a concurrent `ALTER` of a child, or a table that starts matching the regexp
            /// in between, can present a child the refusal never saw. `common_processed_stage` is
            /// already baked into the plan above and cannot be lowered here, and
            /// `convertAndFilterSourceStream` would put the order-breaking cast above the child's
            /// own sort or aggregation, so this fails the query instead of returning wrong rows.
            if (common_processed_stage > QueryProcessingStage::FetchColumns)
            {
                const auto & declared_columns = merge_storage_snapshot->metadata->getColumns();
                const GetColumnsOptions order_relevant_columns(GetColumnsOptions::AllPhysicalAndAliases);
                for (const auto & child_column : storage_metadata_snapshot->getColumns().get(order_relevant_columns))
                {
                    auto declared_column = declared_columns.tryGetColumn(order_relevant_columns, child_column.name);
                    if (declared_column && !conversionPreservesOrder(*child_column.type, *declared_column->type))
                        throw Exception(
                            ErrorCodes::INCOMPATIBLE_COLUMNS,
                            "Column {} of table {} has type {}, which does not preserve the order when converted to "
                            "the type {} declared by {}. The query processing stage was chosen before this type was "
                            "visible, most likely because the table was altered, or started matching the regexp, "
                            "while the query was being planned. Retry the query",
                            backQuoteIfNeed(child_column.name),
                            storage->getStorageID().getNameForLogs(),
                            child_column.type->getName(),
                            declared_column->type->getName(),
                            storage_merge->getStorageID().getNameForLogs());
                }
            }

            auto nested_storage_snapshot = storage->getStorageSnapshot(storage_metadata_snapshot, modified_context);

            Names column_names_as_aliases;
            Names real_column_names = column_names;

            /// If there are no real columns requested from this table, we will read the smallest column.
            /// We should remember it to not include this column in the result.
            bool is_smallest_column_requested = false;

            /// The columns that only the row policy of the child reads, see `childResolvesSubcolumnToAnotherColumn`.
            NameSet child_dependency_names;

            auto row_policy_filter_ptr = getEffectiveRowPolicyFilter(*storage, modified_context);
            if (row_policy_filter_ptr)
            {
                /// The outer planner only sees this `Merge`, so a child's policy is recorded here or nowhere.
                if (modified_context->hasQueryContext())
                    for (const auto & row_policy : row_policy_filter_ptr->policies)
                        modified_context->getQueryContext()->addUsedRowPolicy(row_policy->getFullName().toString());

                row_policy_data_opt = RowPolicyData(row_policy_filter_ptr, storage_metadata_snapshot, modified_context);
                row_policy_data_opt->extendNames(real_column_names);
                for (auto & required_column : row_policy_data_opt->getRequiredColumnsNames())
                    child_dependency_names.insert(std::move(required_column));
            }

            /// A name the child declares neither as a column nor as a subcolumn is not read from it and
            /// is filled with the default value by `convertAndFilterSourceStream`. The exception is a
            /// subcolumn of a column the child does have under a different type: that one is read
            /// through the whole column - see `getColumnToReadInsteadOfSubcolumn`.
            const auto child_columns = nested_storage_snapshot->getAllColumnsDescription();
            const auto & merge_columns = merge_storage_snapshot->metadata->getColumns();

            /// Whether reading the requested columns from the child needs any column of the child. An
            /// `ALIAS` column whose expression reads no column of the child does not: once it is expanded,
            /// nothing is left to read, as for a column the child does not have at all. Whether it does is
            /// decided by the analyzer, see `aliasColumnsReadTableColumn`.
            bool reads_child_column = false;
            Names requested_child_aliases;
            for (const auto & column_name : real_column_names)
            {
                auto name_in_child = getChildColumnToRead(column_name, child_columns, merge_columns);
                if (!name_in_child)
                    continue;

                /// A subcolumn of an `ALIAS` column, such as `a.k` of `a Tuple(k UInt8) ALIAS tuple(1)`, has no
                /// default of its own: it is computed from the expression of its parent as well.
                const auto & child_storage_columns = storage_metadata_snapshot->getColumns();
                const auto column_default = child_storage_columns.getDefault(*name_in_child);
                const bool is_alias = column_default && column_default->kind == ColumnDefaultKind::Alias && column_default->expression;
                const bool is_alias_subcolumn = !child_storage_columns.has(*name_in_child)
                    && isSubcolumnOfAliasColumn(child_storage_columns, *name_in_child);
                if (!is_alias && !is_alias_subcolumn)
                {
                    reads_child_column = true;
                    break;
                }
                requested_child_aliases.push_back(*name_in_child);
            }
            if (!reads_child_column && !requested_child_aliases.empty())
                reads_child_column = aliasColumnsReadTableColumn(storage, std::get<2>(table), nested_storage_snapshot, requested_child_aliases, modified_context);

            /// Query-tree rewriting turns the Merge virtual columns into constants. Request a
            /// physical column before constructing a plan as well, otherwise a delegating child
            /// can receive `SELECT` with an empty projection after that rewriting. The same holds
            /// when none of the requested columns exists in the child, or when all of them are
            /// constant `ALIAS` columns: the substitute has to be known here to become part of the
            /// child's projection and of the snapshot the query tree is resolved against, e.g. of a
            /// joined read.
            if (!reads_child_column)
            {
                /// A child that reads its own rows at `FetchColumns` reports its own name as its `_table`
                /// virtual column, which is the value the Merge puts there anyway, so that column is the
                /// substitute, as it was when the Merge requested `_database`/`_table` from its children.
                /// It needs no data, which keeps the reads that only count rows cheap: a file-like child
                /// reads only the metadata of its files when no physical column is requested.
                const bool can_read_own_table_virtual_column = (has_database_virtual_column || has_table_virtual_column)
                    && common_processed_stage == QueryProcessingStage::FetchColumns
                    && !storage->readsFromOtherTables()
                    && !storage_metadata_snapshot->getColumns().has("_table")
                    && storage_metadata_snapshot->virtuals.has("_table");

                if (can_read_own_table_virtual_column)
                    real_column_names.push_back("_table");
                else
                {
                    /// Skip the columns the child cannot read faithfully, such as `_sign` of a
                    /// `MaterializedPostgreSQL` table, which disables the filtering of deleted rows.
                    real_column_names.push_back(getSmallestColumnToRead(nested_storage_snapshot, modified_context).name);
                }
                is_smallest_column_requested = true;
            }

            SelectQueryInfo modified_query_info;

            /// Try to reuse cached modified_query_info for tables with the same column structure.
            /// Skip caching for:
            ///  - the non-analyzer path: getModifiedQueryInfo rewrites _table and _database
            ///    directly into the cloned AST, so sharing it across tables is incorrect;
            ///  - tables with row policies (they extend real_column_names differently);
            ///  - storages whose read uses the query tree (`readRequiresAnalyzedQuery`: Merge,
            ///    remote storages and wrappers over either) and views (they interpret
            ///    table_expression for query routing and nested plan building, so sharing a
            ///    representative's table_expression would route reads to the wrong table);
            ///  - when processed_stage > FetchColumns, because createPlanForTable will
            ///    either convert query_tree->toAST() (analyzer path, referencing the wrong
            ///    table) or call replaceDatabaseAndTable on the shared AST (non-analyzer
            ///    path, corrupting the cache).
            /// The cache key includes the database name because getModifiedQueryInfo injects
            /// a _database constant into the query tree (analyzer path), so tables in
            /// different databases must not share cached entries.
            /// `query_references_table_virtual_column` also blocks caching: getModifiedQueryInfo
            /// then injects a `_table` constant carrying the table's own name into the query tree,
            /// and that name differs between the tables of one structure bucket. The flag covers
            /// every reference, not only the columns the plan reads, because the substitution is
            /// not conditioned on the column being requested. `_database` needs no such guard only
            /// because the cache key includes the database name.
            bool can_cache = query_info.table_expression
                && !row_policy_data_opt
                && !query_references_table_virtual_column
                && common_processed_stage == QueryProcessingStage::FetchColumns
                && !storage->readRequiresAnalyzedQuery()
                && !storage->isView();
            /// The substitute read for a query over nothing but virtual columns depends on the storage,
            /// not only on its columns, see above.
            auto structure_key = can_cache
                ? (std::get<0>(table) + "\n" + storage_metadata_snapshot->getColumns().toString(false)
                    + (is_smallest_column_requested ? "\nsubstitute: " + real_column_names.back() : String{}))
                : String{};
            auto cache_it = can_cache ? query_info_cache.find(structure_key) : query_info_cache.end();

            if (cache_it != query_info_cache.end())
            {
                /// Reuse cached query info. The shallow copy shares the query_tree
                /// (which references the representative table), but that is fine: all tables
                /// in the group have identical column structure, so filter/prewhere/key
                /// conditions built from the shared query tree apply equally to every table.
                auto & cached = cache_it->second;
                modified_query_info = cached.query_info;
                column_names_as_aliases = cached.column_names_as_aliases;
                is_smallest_column_requested = cached.is_smallest_column_requested;
                aliases = cached.aliases;

                /// Deep-clone the AST `query` because `createPlanForTable` may mutate it
                /// in-place via `modified_select.setFinal()` (e.g. when the underlying storage's
                /// `needRewriteQueryWithFinal` returns true). Without this clone, one table
                /// would flip `FINAL` on the shared AST for every subsequent table in this
                /// cache bucket, making semantics depend on table iteration order.
                if (modified_query_info.query)
                    modified_query_info.query = modified_query_info.query->clone();

                /// Rebind table_expression to the current table so that downstream code
                /// (e.g. storage->read, getQueryProcessingStage) sees the correct table identity,
                /// even though the shared query_tree internally still references the representative table.
                const auto & storage_lock = std::get<2>(table);
                auto replacement_table_expression = std::make_shared<TableNode>(storage, storage_lock, nested_storage_snapshot);
                replacement_table_expression->setAlias(modified_query_info.table_expression->getAlias());
                if (query_info.table_expression_modifiers)
                    replacement_table_expression->setTableExpressionModifiers(*query_info.table_expression_modifiers);
                modified_query_info.table_expression = replacement_table_expression;
                if (modified_query_info.planner_context)
                {
                    /// Create a fresh PlannerContext for this table (just like getModifiedQueryInfo does)
                    /// to avoid accumulating table expression data in the shared cached context.
                    modified_query_info.planner_context = std::make_shared<PlannerContext>(modified_context, modified_query_info.planner_context);
                    modified_query_info.planner_context->getOrCreateTableExpressionData(replacement_table_expression);
                }
            }
            else
            {
                modified_query_info
                    = getModifiedQueryInfo(
                        modified_context,
                        table,
                        nested_storage_snapshot,
                        real_column_names,
                        column_names_as_aliases,
                        is_smallest_column_requested,
                        aliases,
                        cast_drifted_columns,
                        child_dependency_names);

                if (can_cache && !is_smallest_column_requested)
                {
                    /// Store a deep clone of the AST in the cache so that subsequent in-place
                    /// mutation by `createPlanForTable` (e.g. `modified_select.setFinal`) on
                    /// the first table does not leak into the cached baseline. Otherwise, later
                    /// cache hits would clone an already-mutated AST and `FINAL` propagation
                    /// would depend on the first table's `needRewriteQueryWithFinal` result.
                    SelectQueryInfo cached_query_info = modified_query_info;
                    if (cached_query_info.query)
                        cached_query_info.query = cached_query_info.query->clone();
                    query_info_cache[structure_key] = {std::move(cached_query_info), column_names_as_aliases, is_smallest_column_requested, aliases};
                }
            }

            /// Filter DAGs can be modified by optimizations, so each child must own its own copy:
            /// otherwise optimizing one child's plan invalidates the sibling headers that were
            /// derived from the shared object.
            if (modified_query_info.prewhere_info)
                modified_query_info.prewhere_info = std::make_shared<PrewhereInfo>(modified_query_info.prewhere_info->clone());
            if (modified_query_info.row_level_filter)
            {
                auto row_level_filter_copy = std::make_shared<FilterDAGInfo>();
                row_level_filter_copy->actions = modified_query_info.row_level_filter->actions.clone();
                row_level_filter_copy->column_name = modified_query_info.row_level_filter->column_name;
                row_level_filter_copy->do_remove_column = modified_query_info.row_level_filter->do_remove_column;
                modified_query_info.row_level_filter = std::move(row_level_filter_copy);
            }

            /// The columns read for the `ALIAS` columns of the child are the inputs of their expressions, and the columns
            /// that the query reads from the `Merge` table that the child resolves (see `getModifiedQueryInfo`).
            const bool read_through_aliases = !column_names_as_aliases.empty();
            Names column_names_to_read = read_through_aliases ? std::move(column_names_as_aliases) : std::move(real_column_names);

            /// Drop the names the child does not have, see `getChildColumnToRead`.
            {
                Names resolved_column_names;
                NameSet resolved_column_names_set;
                resolved_column_names.reserve(column_names_to_read.size());

                const bool child_supports_subcolumns = storage->supportsSubcolumns();
                for (const auto & column_name : column_names_to_read)
                {
                    auto name_to_read = getChildColumnToRead(
                        column_name, child_columns, merge_columns, read_through_aliases || child_dependency_names.contains(column_name));
                    /// The subcolumn is extracted from the whole column in `convertAndFilterSourceStream`.
                    if (name_to_read && !child_supports_subcolumns && !child_columns.has(*name_to_read))
                        if (auto child_column = child_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, *name_to_read);
                            child_column && child_column->isSubcolumn())
                            name_to_read = child_column->getNameInStorage();
                    if (!name_to_read)
                        continue;

                    if (resolved_column_names_set.emplace(*name_to_read).second)
                        resolved_column_names.push_back(std::move(*name_to_read));
                }

                column_names_to_read = std::move(resolved_column_names);
            }

            auto child = createPlanForTable(
                nested_storage_snapshot,
                modified_query_info,
                common_processed_stage,
                required_max_block_size,
                table,
                column_names_to_read,
                is_smallest_column_requested,
                row_policy_data_opt,
                modified_context,
                current_streams);

            child.plan.addInterpreterContext(modified_context);
            child.distributed_plan_local_object = modified_context->getDistributedPlanLocalObject();

            /// Bucket numbers depend on the aggregation key types, and the merging step merges the children's buckets as they are.
            if (child.plan.isInitialized() && common_processed_stage == QueryProcessingStage::WithMergeableState && query_info.need_aggregate)
                child.forget_aggregation_buckets = !haveSameColumnTypes(*child.plan.getCurrentHeader(), *common_header);

            if (child.plan.isInitialized())
            {
                /// The `ALIAS` columns and the row policy of the child are analyzed in the query's context, but what they
                /// resolve is used by the child.
                auto conversion_context = Context::createCopy(context);
                conversion_context->shareDistributedPlanLocalObject(*modified_context);
                child.plan.addInterpreterContext(conversion_context);

                /// Source tables could have different but convertible types, like numeric types of different width.
                /// We must return streams with structure equals to structure of Merge table.
                /// This also produces the Merge-level `_database`/`_table` virtual columns, in the middle of the
                /// chain - see `addVirtualColumns` for why their place in it is fixed.
                convertAndFilterSourceStream(
                    *common_header,
                    query_info,
                    modified_query_info,
                    nested_storage_snapshot,
                    table,
                    merge_storage_snapshot->metadata->getColumns(),
                    aliases,
                    row_policy_data_opt,
                    conversion_context,
                    child,
                    is_smallest_column_requested,
                    column_names_to_read,
                    common_processed_stage);

                for (const auto & filter_info : pushed_down_filters)
                {
                    auto filter_step = std::make_unique<FilterStep>(
                        child.plan.getCurrentHeader(),
                        filter_info.actions.clone(),
                        filter_info.column_name,
                        filter_info.do_remove_column);

                    child.plan.addStep(std::move(filter_step));
                }

                removeDelayedMaterializingCTEsStepFor(child.plan, outer_materialized_ctes);

                child.plan.optimize(getChildPlanOptimizationSettings(modified_context, query_info, child.plan, child.distributed_plan_local_object));
            }

            res.emplace_back(std::move(child));
        }
        catch (Exception & e)
        {
            e.addMessage("Child table: " + storage->getStorageID().getNameForLogs());
            throw;
        }
    }

    return res;
}

namespace
{

class ApplyAliasColumnExpressionsVisitor : public InDepthQueryTreeVisitor<ApplyAliasColumnExpressionsVisitor>
{
public:
    explicit ApplyAliasColumnExpressionsVisitor(TableExpressionNodePtr replacement_table_expression_)
        : replacement_table_expression(replacement_table_expression_)
    {}

    void visitImpl(QueryTreeNodePtr & node)
    {
        if (auto * column = node->as<ColumnNode>())
        {
            if (column->hasExpression())
            {
                QueryTreeNodePtr column_expression = column->getExpressionOrThrow();
                column_expression->setAlias(column->getColumnName());
                node = std::move(column_expression);
            }
            else
            {
                /// Do not replace column source for lambda arguments.
                /// Lambda argument columns reference the lambda arguments node as their source,
                /// and replacing it with the table expression would cause toAST()
                /// to qualify them with the table alias (e.g. `__table1.x` instead of `x`),
                /// which is invalid for lambda argument identifiers.
                auto column_source = column->getColumnSourceOrNull();
                if (column_source && column_source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
                    return;

                column->setColumnSource(replacement_table_expression);
            }
        }
    }
private:
    TableExpressionNodePtr replacement_table_expression;
};

/// Replaces every reference to the given columns of the child table expression by a fixed node,
/// including the references inside subqueries.
///
/// `replaceColumns` deliberately stops at `QUERY`/`UNION` boundaries, so a correlated reference to
/// a Merge virtual column - which has to be qualified, e.g.
/// `WHERE EXISTS (SELECT 1 FROM numbers(1) WHERE m._table = 'child')` - would keep its
/// `ColumnNode` and be evaluated by the child itself. A delegating child evaluates it against the
/// storage that eventually reads the rows, which is exactly the name the Merge virtual columns must
/// not report.
class ReplaceColumnsEverywhereVisitor : public InDepthQueryTreeVisitor<ReplaceColumnsEverywhereVisitor>
{
public:
    ReplaceColumnsEverywhereVisitor(
        QueryTreeNodePtr table_expression_node_,
        std::unordered_map<std::string, QueryTreeNodePtr> column_name_to_node_)
        : table_expression_node(std::move(table_expression_node_))
        , column_name_to_node(std::move(column_name_to_node_))
    {}

    void visitImpl(QueryTreeNodePtr & node)
    {
        const auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        if (column_node->getColumnSourceOrNull() != table_expression_node)
            return;

        auto node_it = column_name_to_node.find(column_node->getColumnName());
        if (node_it == column_name_to_node.end())
            return;

        node = node_it->second;
    }

private:
    QueryTreeNodePtr table_expression_node;
    std::unordered_map<std::string, QueryTreeNodePtr> column_name_to_node;
};

/// The action name the outer plan gives the `Merge` virtual column.
String outerActionNameOfVirtualColumn(const String & column_name)
{
    return "__table1." + column_name;
}

/// The action name the constant replacing the `Merge` virtual column carries in a child that executes
/// the query above `FetchColumns`. It must differ from the column identifier the child's own planner
/// gives a physical column of the same name.
String childActionNameOfVirtualColumn(const String & column_name)
{
    return "__merge_virtual_column." + column_name;
}

/// The name the replacement of the `Merge` virtual column has in the output of such a child: the pinned
/// `String` constant is wrapped into `toLowCardinality`, see `getModifiedQueryInfo`.
String childOutputNameOfVirtualColumn(const String & column_name)
{
    return "toLowCardinality(" + childActionNameOfVirtualColumn(column_name) + ")";
}

/// The name of the column in a column identifier that the planner created for a table expression with a
/// generated alias (`__table1.x`), if the name is such an identifier. The name is returned as the planner
/// rendered it, i.e. quoted if needed, see `GlobalPlannerContext::createColumnIdentifier`.
std::optional<String> tryGetColumnNameFromColumnIdentifier(const String & name)
{
    static constexpr std::string_view prefix = "__table";
    if (!name.starts_with(prefix))
        return {};

    size_t pos = prefix.size();
    while (pos < name.size() && isNumericASCII(name[pos]))
        ++pos;

    if (pos == prefix.size() || pos + 1 >= name.size() || name[pos] != '.')
        return {};

    return name.substr(pos + 1);
}

bool isMergeNameVirtualColumn(const String & column_name)
{
    return column_name == "_database" || column_name == "_table";
}

/// Whether the expression reads the column of the table expression itself, not through an `ALIAS` column
/// and not from inside a subquery.
bool readsColumnOfTableExpression(const QueryTreeNodePtr & node, const String & column_name, const QueryTreeNodePtr & table_expression)
{
    if (!node)
        return false;

    const auto node_type = node->getNodeType();
    if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
        return false;

    if (const auto * column_node = node->as<ColumnNode>())
        return !column_node->hasExpression()
            && column_node->getColumnName() == column_name
            && column_node->getColumnSourceOrNull() == table_expression;

    return std::ranges::any_of(node->getChildren(), [&](const auto & child)
        { return readsColumnOfTableExpression(child, column_name, table_expression); });
}

QueryTreeNodePtr replaceTableExpressionAndRemoveJoin(
    QueryTreeNodePtr query,
    TableExpressionNodePtr original_table_expression,
    TableExpressionNodePtr replacement_table_expression,
    const ContextPtr & context,
    const Names & required_column_names,
    const NamesAndTypesList & child_only_columns,
    const std::optional<NameAndTypePair> & substitute_column,
    bool is_fetch_columns_stage,
    bool select_only_required_columns,
    std::vector<std::pair<size_t, QueryTreeNodePtr>> & child_only_projection)
{
    auto * query_node = query->as<QueryNode>();
    auto join_tree_type = query_node->getJoinTreeNode()->getNodeType();
    auto modified_query = query_node->cloneAndReplace(original_table_expression, replacement_table_expression);

    const bool is_single_table
        = join_tree_type == QueryTreeNodeType::TABLE || join_tree_type == QueryTreeNodeType::TABLE_FUNCTION;

    // For the case when join tree is just a table or a table function we don't need to do anything more,
    // unless only the required columns must be selected (a remote child at `FetchColumns`, which is reduced
    // to its reads below), and except for making the substitute read part of the projection at `FetchColumns`,
    // as below for a JOIN: a child that analyzes the query itself would otherwise pick the smallest column
    // of its own, while the tables under it pick theirs. This is the case of a `Merge` nested in another one, which
    // removed the JOIN already. The substitute is projected even when the `Merge` declares a column of
    // the same name: the references to the `Merge` virtual columns are replaced by constants below, which
    // would leave the child query without any read of the child's own. A column cannot be appended to the
    // projection of an aggregating query, so such a query is reduced to its reads below, as for a JOIN: it
    // is read at `FetchColumns`, and the aggregation is performed by the `Merge`.
    const bool has_columns_to_project = is_fetch_columns_stage && (!child_only_columns.empty() || substitute_column);
    const auto & original_query_node = *modified_query->as<QueryNode>();
    const bool is_aggregating_query = original_query_node.hasGroupBy()
        || original_query_node.hasHaving()
        || original_query_node.hasWindow()
        || original_query_node.hasQualify()
        || hasAggregateFunctionNodes(original_query_node.getProjectionNode())
        || hasWindowFunctionNodes(original_query_node.getProjectionNode())
        || (original_query_node.hasOrderBy()
            && (hasAggregateFunctionNodes(original_query_node.getOrderByNode()) || hasWindowFunctionNodes(original_query_node.getOrderByNode())));
    if (is_single_table && !select_only_required_columns && !(has_columns_to_project && is_aggregating_query))
    {
        if (has_columns_to_project)
        {
            auto & modified_query_node = modified_query->as<QueryNode &>();
            auto & projection = modified_query_node.getProjection().getNodes();
            auto projection_columns = modified_query_node.getProjectionColumns();
            /// The projection changes its size, so a list of aliases given to it from outside (the column
            /// list of a CTE or of a subquery, `WITH cte(v) AS (...)`) no longer corresponds to it. The names
            /// it gave to the original columns are in `projection_columns` already.
            modified_query_node.setProjectionAliasesToOverride({});
            auto add_to_projection = [&](const NameAndTypePair & child_column)
            {
                /// A column of the projection that merely has the name of the child column - an expression
                /// under an alias, `SELECT _table AS p` - is not a read of it.
                if (isMergeNameVirtualColumn(child_column.name)
                    ? std::ranges::any_of(projection_columns, [&](const auto & column) { return column.name == child_column.name; })
                    : readsColumnOfTableExpression(modified_query_node.getProjectionNode(), child_column.name, replacement_table_expression))
                    return;
                child_only_projection.emplace_back(projection.size(), std::make_shared<ColumnNode>(child_column, replacement_table_expression));
                projection.push_back(child_only_projection.back().second);
                projection_columns.push_back(child_column);
            };
            for (const auto & child_column : child_only_columns)
                add_to_projection(child_column);
            if (substitute_column)
                add_to_projection(*substitute_column);
            modified_query_node.resolveProjectionColumns(std::move(projection_columns));
        }
        return modified_query;
    }

    // JOIN needs to be removed because StorageMerge should produce not joined data.
    // GROUP BY should be removed as well.

    auto * modified_query_node = modified_query->as<QueryNode>();
    query_node = modified_query_node;

    /// An `ARRAY JOIN` result column is produced above the table, so a filter over it is not a filter
    /// over the table's own columns, and the child must not be asked to read it: `StorageMerge` reads
    /// its children with `FetchColumns` and performs the array join on the initiator, where the filter
    /// is applied. Replacing the join tree below rewires every column sourced from the `ARRAY JOIN`
    /// node onto the child table expression, which makes such a filter indistinguishable from a filter
    /// over the child's own columns, so drop those filters here, while the columns still point at the
    /// `ARRAY JOIN` node. Filters over the table's columns are unaffected: they were rewired onto the
    /// child table expression by the replacement above and are kept.
    if (join_tree_type == QueryTreeNodeType::ARRAY_JOIN)
    {
        if (modified_query_node->hasPrewhere())
            removeExpressionsThatDoNotDependOnTableIdentifiers(
                modified_query_node->getPrewhere(), replacement_table_expression, context);
        if (modified_query_node->hasWhere())
            removeExpressionsThatDoNotDependOnTableIdentifiers(
                modified_query_node->getWhere(), replacement_table_expression, context);
    }

    if (!is_single_table)
    {
        // Remove the JOIN statement. As a result query will have a form like: SELECT * FROM <table> ...
        modified_query = modified_query->cloneAndReplace(modified_query_node->getJoinTreeNodeTyped(), replacement_table_expression);
        modified_query_node = modified_query->as<QueryNode>();

        query_node = modified_query->as<QueryNode>();

        // For backward compatibility we need to leave all filters related to this table.
        // It may lead to some incorrect result.
        if (query_node->hasPrewhere())
            removeExpressionsThatDoNotDependOnTableIdentifiers(query_node->getPrewhere(), replacement_table_expression, context);
        if (query_node->hasWhere())
            removeExpressionsThatDoNotDependOnTableIdentifiers(query_node->getWhere(), replacement_table_expression, context);
    }

    query_node->getGroupBy().getNodes().clear();
    /// A GROUP BY modifier must not outlive its clause: with no GROUP BY keys and no aggregate
    /// functions in the replaced projection, the child query is aggregation-free, and the ALL forms
    /// would re-expand over that replaced projection instead of the original one.
    query_node->setIsGroupByAll(false);
    query_node->setIsGroupByWithTotals(false);
    query_node->setIsGroupByWithRollup(false);
    query_node->setIsGroupByWithCube(false);
    query_node->setIsGroupByWithGroupingSets(false);
    query_node->getHaving() = {};
    query_node->getWindow().getNodes().clear();
    query_node->getQualify() = {};
    query_node->getOrderBy().getNodes().clear();
    query_node->setIsOrderByAll(false);
    query_node->getInterpolate() = {};
    if (query_node->hasLimitByLimit())
        query_node->getLimitByLimit() = {};
    if (query_node->hasLimitByOffset())
        query_node->getLimitByOffset() = {};
    query_node->getLimitBy().getNodes().clear();
    query_node->setIsLimitByAll(false);
    /// LIMIT selects rows relative to the ORDER BY cleared just above, so it is stale here.
    query_node->setIsLimitWithTies(false);
    if (query_node->hasLimit())
        query_node->getLimit() = {};
    if (query_node->hasOffset())
        query_node->getOffset() = {};
    /// The `LIMIT AFTER`/`UNTIL` boundaries select rows relative to that ORDER BY as well, and may refer
    /// to columns of the removed joined table.
    query_node->setIsLimitAfterAll(false);
    if (query_node->hasLimitAfter())
        query_node->getLimitAfter() = {};
    if (query_node->hasLimitUntil())
        query_node->getLimitUntil() = {};

    auto & projection = modified_query_node->getProjection().getNodes();
    projection.clear();
    NamesAndTypes projection_columns;
    /// The aliases given to the original projection from outside (the column list of a CTE or of a
    /// subquery) do not correspond to the projection built below.
    modified_query_node->setProjectionAliasesToOverride({});

    // Select only required columns from the table, because projection list may contain:
    // 1. aggregate functions
    // 2. expressions referencing other tables of JOIN
    //
    // All the identifiers are resolved by a single `QueryAnalysisPass` run. Running the pass once per
    // identifier would rebuild `AnalysisTableExpressionData` for the whole `Merge` table every time,
    // which is quadratic in the number of columns. As this function is called once per source table,
    // the total cost becomes cubic, and a query joining `merge` over many wide tables (for example,
    // `merge('system', '')`) spends minutes in query planning.
    //
    // A column in `child_only_columns` is a physical column of the child that the `Merge` does not
    // declare (the substitute read for a query over nothing but the `Merge` virtual columns), so it
    // cannot be resolved against the `Merge` and is bound to the child table expression directly.
    if (!required_column_names.empty())
    {
        auto identifiers_list = std::make_shared<ListNode>();
        identifiers_list->getNodes().reserve(required_column_names.size());
        for (const auto & column_name : required_column_names)
            if (!child_only_columns.contains(column_name))
                identifiers_list->getNodes().push_back(std::make_shared<IdentifierNode>(Identifier{column_name}));

        const size_t expected_resolved_nodes = identifiers_list->getNodes().size();
        QueryTreeNodePtr resolved_identifiers = std::move(identifiers_list);

        if (expected_resolved_nodes != 0)
        {
            QueryAnalysisPass query_analysis_pass(original_table_expression);
            query_analysis_pass.run(resolved_identifiers, context);
        }

        auto & resolved_nodes = resolved_identifiers->as<ListNode &>().getNodes();
        if (resolved_nodes.size() != expected_resolved_nodes)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected {} resolved columns, got {}",
                expected_resolved_nodes,
                resolved_nodes.size());

        projection.reserve(required_column_names.size());
        projection_columns.reserve(required_column_names.size());

        size_t next_resolved_node = 0;
        for (const auto & column_name : required_column_names)
        {
            if (auto child_column = child_only_columns.tryGetByName(column_name))
            {
                child_only_projection.emplace_back(projection.size(), std::make_shared<ColumnNode>(*child_column, replacement_table_expression));
                projection.push_back(child_only_projection.back().second);
                projection_columns.push_back(*child_column);
                continue;
            }

            auto & fake_node = resolved_nodes[next_resolved_node];
            ++next_resolved_node;

            auto * resolved_column = fake_node->as<ColumnNode>();
            if (!resolved_column)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Required column '{}' is not resolved", column_name);
            auto fake_column = resolved_column->getColumn();

            // Identifier is resolved to ColumnNode, but we need to get rid of ALIAS columns
            // and also fix references to source expression (now column is referencing original table expression).
            ApplyAliasColumnExpressionsVisitor visitor(replacement_table_expression);
            visitor.visit(fake_node);

            projection.push_back(fake_node);
            projection_columns.push_back(fake_column);
        }
    }

    query_node->resolveProjectionColumns(std::move(projection_columns));

    return modified_query;
}

}

SelectQueryInfo ReadFromMerge::getModifiedQueryInfo(const ContextMutablePtr & modified_context,
    const StorageWithLockAndName & storage_with_lock_and_name,
    const StorageSnapshotPtr & storage_snapshot_,
    const Names & required_column_names,
    Names & column_names_as_aliases,
    bool & is_smallest_column_requested,
    Aliases & aliases,
    bool cast_drifted_columns,
    const NameSet & child_dependency_names) const
{
    const auto & [database_name, storage, storage_lock, table_name, _] = storage_with_lock_and_name;
    const StorageID current_storage_id = storage->getStorageID();

    SelectQueryInfo modified_query_info = query_info;

    modified_query_info.initial_storage_snapshot = merge_storage_snapshot;
    /// `convertAndFilterSourceStream` materializes the columns of the child reads.
    modified_query_info.trivial_count_without_arguments = false;

    if (modified_query_info.planner_context)
        modified_query_info.planner_context = std::make_shared<PlannerContext>(modified_context, modified_query_info.planner_context);

    if (modified_query_info.table_expression)
    {
        auto replacement_table_expression = std::make_shared<TableNode>(storage, storage_lock, storage_snapshot_);
        replacement_table_expression->setAlias(modified_query_info.table_expression->getAlias());
        if (query_info.table_expression_modifiers)
            replacement_table_expression->setTableExpressionModifiers(*query_info.table_expression_modifiers);

        /// A physical column of the child that the `Merge` does not declare can be requested only as the
        /// substitute read of a query over nothing but the `Merge` virtual columns. A substitute named like
        /// a `Merge` virtual column replaced by a constant below (`_database`, `_table`) is the child's
        /// column as well: the `Merge` never requests those virtual columns from a child. So is a substitute
        /// named like an `ALIAS` column of the `Merge`: resolving it against the `Merge` would expand that
        /// alias and lose the read.
        NamesAndTypesList child_only_columns;
        /// The substitute read itself, a physical column of the child, whether or not the `Merge` declares it.
        std::optional<NameAndTypePair> substitute_column;
        if (is_smallest_column_requested)
        {
            if (!required_column_names.empty())
                substitute_column = storage_snapshot_->metadata->getColumns().tryGetPhysical(required_column_names.back());

            const auto merge_column_options = GetColumnsOptions(GetColumnsOptions::All)
                .withSubcolumns(merge_storage_snapshot->storage.supportsSubcolumns())
                .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
            for (const auto & column_name : required_column_names)
            {
                const bool is_merge_name_column = (column_name == "_database" || column_name == "_table")
                    && merge_storage_snapshot->metadata->isVirtualColumn(column_name);
                const auto merge_column_default = merge_storage_snapshot->metadata->getColumns().getDefault(column_name);
                const bool is_merge_alias_column = merge_column_default && merge_column_default->kind == ColumnDefaultKind::Alias;
                if (!is_merge_name_column && !is_merge_alias_column && merge_storage_snapshot->tryGetColumn(merge_column_options, column_name))
                    continue;
                if (auto child_column = storage_snapshot_->metadata->getColumns().tryGetPhysical(column_name))
                    child_only_columns.push_back(*child_column);
            }
        }

        /// A `Distributed` child resolves the query tree against `initial_storage_snapshot`, the `Merge`
        /// columns, so a child-only column has to be declared there as well, in place of a `Merge` alias of
        /// the same name.
        if (!child_only_columns.empty())
        {
            auto metadata_with_child_only_columns = std::make_shared<StorageInMemoryMetadata>(*merge_storage_snapshot->metadata);
            ColumnsDescription columns = metadata_with_child_only_columns->getColumns();
            for (const auto & child_column : child_only_columns)
            {
                if (!columns.has(child_column.name))
                {
                    columns.add(ColumnDescription(child_column.name, child_column.type));
                }
                else if (columns.get(child_column.name).default_desc.kind == ColumnDefaultKind::Alias)
                {
                    columns.modify(child_column.name, [&](ColumnDescription & column)
                    {
                        column.type = child_column.type;
                        column.default_desc = {};
                    });
                }
            }
            metadata_with_child_only_columns->setColumns(std::move(columns));
            modified_query_info.initial_storage_snapshot
                = std::make_shared<StorageSnapshot>(merge_storage_snapshot->storage, std::move(metadata_with_child_only_columns));
        }

        /// A remote child (`isRemote`, also behind a wrapper or a `Merge`) builds the query it sends from this tree,
        /// so at `FetchColumns` it must ask for the columns to read and nothing else. A `Merge` with only local tables
        /// also reads this tree (`readRequiresAnalyzedQuery`) but sends no query, so it gets the tree as is.
        const bool select_only_required_columns
            = common_processed_stage == QueryProcessingStage::FetchColumns && storage->isRemote();
        std::vector<std::pair<size_t, QueryTreeNodePtr>> child_only_projection;
        modified_query_info.query_tree = replaceTableExpressionAndRemoveJoin(modified_query_info.query_tree, modified_query_info.table_expression, replacement_table_expression, modified_context, required_column_names, child_only_columns,
            substitute_column, common_processed_stage == QueryProcessingStage::FetchColumns, select_only_required_columns, child_only_projection);
        modified_query_info.table_expression = replacement_table_expression;
        modified_query_info.planner_context->getOrCreateTableExpressionData(replacement_table_expression);

        auto get_column_options = GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(storage_snapshot_->storage.supportsSubcolumns()).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);

        const auto & storage_columns = storage_snapshot_->metadata->getColumns();

        std::unordered_map<std::string, QueryTreeNodePtr> column_name_to_node;

        /// The Merge-level `_database`/`_table` virtual columns carry the child's own name - the
        /// name the child-pruning filter in `getSelectedTables` matches - so their references are
        /// replaced with constants right in the child query tree, and never left for the child to
        /// resolve: a child that delegates its read would stamp the name of whatever storage
        /// eventually reads the rows (a `Distributed` child stamps the remote table's name). At
        /// `FetchColumns` the constant-column step in `addVirtualColumns` covers the plan header,
        /// but at later stages the child executes the whole query - a `Distributed` child runs it
        /// on the shards - so any expression over these columns must already see the constant.
        /// `__actionName` pins the action name of this column in the child's plan. Above
        /// `FetchColumns` that name is not the one the outer plan expects (`__table1._table`):
        /// it is the column identifier the child's own planner gives a physical column of the
        /// same name, and a child that executes the query itself (`Distributed`) may read such a
        /// physical column - as the smallest column, or for one of its `ALIAS` columns - which would
        /// then shadow the constant. So a name of its own is pinned instead, and `addVirtualColumns`
        /// renames it back in the child's output.
        ///
        /// The substitution is not conditioned on the column being among the requested ones: a
        /// column referenced only by a filter is not requested at stages above `FetchColumns`,
        /// yet its references in the query tree are exactly the ones that must see the constant.
        /// `replaceColumns` does nothing when the query does not reference the column.
        ///
        /// A correlated reference from inside a subquery is replaced too, by a bare constant: it is
        /// not part of the child plan header, so it needs no pinned action name.
        ///
        /// The replacement runs right here, before the child's `ALIAS` columns are expanded below:
        /// an alias expression of the child is the child's own, so a `_database`/`_table` it reads
        /// is the child's column (e.g. a physical one), not the Merge virtual column, and once it is
        /// rebound to the child table expression it can no longer be told apart by name.
        std::unordered_map<std::string, QueryTreeNodePtr> virtual_column_name_to_node;
        std::unordered_map<std::string, QueryTreeNodePtr> virtual_column_name_to_constant;

        /// The constant keeps the type of the virtual column: a child that executes the query itself
        /// re-analyzes it, and an expression requiring `LowCardinality` must see that type there too.
        auto lc_string_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

        auto add_child_name_constant = [&](const String & column_name, const String & value)
        {
            if (!merge_storage_snapshot->metadata->isVirtualColumn(column_name))
                return;

            auto action_name_node = std::make_shared<ConstantNode>(common_processed_stage > QueryProcessingStage::FetchColumns
                ? childActionNameOfVirtualColumn(column_name)
                : outerActionNameOfVirtualColumn(column_name));

            /// `__actionName` gets a `String` value, and `toLowCardinality` restores the type outside of it:
            /// a child that executes the query itself sends this expression to the shards, and older
            /// servers reject an argument of `__actionName` of any type other than `String`.
            auto action_name_function_node = std::make_shared<FunctionNode>("__actionName");
            action_name_function_node->getArguments().getNodes().push_back(std::make_shared<ConstantNode>(value, make_intrusive<DataTypeString>()));
            action_name_function_node->getArguments().getNodes().push_back(std::move(action_name_node));
            action_name_function_node->resolveAsFunction(FunctionFactory::instance().get("__actionName", modified_context));

            auto function_node = std::make_shared<FunctionNode>("toLowCardinality");
            function_node->getArguments().getNodes().push_back(std::move(action_name_function_node));
            function_node->resolveAsFunction(FunctionFactory::instance().get("toLowCardinality", modified_context));

            virtual_column_name_to_node.emplace(column_name, std::move(function_node));
            virtual_column_name_to_constant.emplace(column_name, std::make_shared<ConstantNode>(value, lc_string_type));
        };

        add_child_name_constant("_database", database_name);
        add_child_name_constant("_table", table_name);

        if (!virtual_column_name_to_node.empty())
        {
            replaceColumns(modified_query_info.query_tree,
                replacement_table_expression,
                virtual_column_name_to_node);

            /// `replaceColumns` does not descend into subqueries, and a correlated reference to a
            /// Merge virtual column must see the child's name as well.
            ReplaceColumnsEverywhereVisitor visitor(replacement_table_expression, std::move(virtual_column_name_to_constant));
            visitor.visit(modified_query_info.query_tree);

            /// The substitute read of the child is the child's physical column even when it is named
            /// `_database` or `_table`, so it is not a reference to the Merge virtual column: restore it.
            auto & projection = modified_query_info.query_tree->as<QueryNode &>().getProjection().getNodes();
            for (const auto & [position, node] : child_only_projection)
                projection[position] = node;
        }

        /// Replace references to columns that don't exist in this child table with default values.
        /// This happens when merge() is used over tables with different schemas and the processing
        /// stage is above FetchColumns (e.g., for distributed/remote tables where the full query
        /// is sent to the child for processing).
        for (const auto & column_name : required_column_names)
        {
            if (column_name_to_node.contains(column_name) || virtual_column_name_to_node.contains(column_name))
                continue;

            /// A subcolumn of another column of the child (see `childResolvesSubcolumnToAnotherColumn`) is missing as well.
            const bool resolves_to_another_column
                = childResolvesSubcolumnToAnotherColumn(column_name, storage_columns, merge_storage_snapshot->metadata->getColumns());
            if (storage_snapshot_->tryGetColumn(get_column_options, column_name) && !resolves_to_another_column)
                continue;

            /// The child can produce this value, so it must not be replaced by a default.
            if (isSubcolumnOfAliasColumn(storage_columns, column_name) && !resolves_to_another_column)
                continue;

            /// The subcolumn is taken from the expression of the `ALIAS` column of the child that the `Merge` table
            /// gives it (see `getChildAliasColumnOwningSubcolumn`), which the loop over the `ALIAS` columns below builds.
            if (resolves_to_another_column
                && getChildAliasColumnOwningSubcolumn(column_name, storage_columns, merge_storage_snapshot->metadata->getColumns()))
                continue;

            auto merge_column = merge_storage_snapshot->tryGetColumn(
                GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All)
                    .withSubcolumns(merge_storage_snapshot->storage.supportsSubcolumns()),
                column_name);
            if (!merge_column)
                continue;

            /// A subcolumn of a column the child has under a different type is not missing: the child
            /// cannot resolve it only because its type lacks it (see `getColumnToReadInsteadOfSubcolumn`).
            /// A child that runs the query above `FetchColumns` (e.g. `Distributed`) evaluates this
            /// query tree itself, so the subcolumn is derived there from the whole column cast to the
            /// `Merge` type, as `convertAndFilterSourceStream` does for a child read at `FetchColumns`.
            if (auto column_to_read = getColumnToReadInsteadOfSubcolumn(column_name, storage_columns, merge_storage_snapshot->metadata->getColumns()))
            {
                auto child_column = storage_snapshot_->tryGetColumn(get_column_options, *column_to_read);
                auto merge_root_column = merge_storage_snapshot->metadata->getColumns().tryGetColumn(GetColumnsOptions::AllPhysicalAndAliases, *column_to_read);
                if (child_column && merge_root_column)
                {
                    auto column_node = std::make_shared<ColumnNode>(*child_column, modified_query_info.table_expression);
                    auto cast_node = buildCastFunction(column_node, merge_root_column->type, modified_context);

                    auto get_subcolumn_node = std::make_shared<FunctionNode>("getSubcolumn");
                    auto & arguments = get_subcolumn_node->getArguments().getNodes();
                    arguments.push_back(std::move(cast_node));
                    arguments.push_back(std::make_shared<ConstantNode>(column_name.substr(column_to_read->size() + 1)));
                    get_subcolumn_node->resolveAsFunction(
                        FunctionFactory::instance().get("getSubcolumn", modified_context)->build(get_subcolumn_node->getArgumentColumns()));

                    column_name_to_node.emplace(column_name, std::move(get_subcolumn_node));
                    continue;
                }
            }

            /// A subcolumn of a missing column is the subcolumn of the column's default: `x.null` of a NULL is 1.
            Field default_value = merge_column->type->getDefault();
            if (merge_column->isSubcolumn() && isSubcolumnOfDefaultValue(*merge_column))
            {
                const auto & type_in_storage = merge_column->getTypeInStorage();
                auto subcolumn = type_in_storage->getSubcolumn(
                    merge_column->getSubcolumnName(), type_in_storage->createColumnConstWithDefaultValue(1));
                default_value = (*subcolumn)[0];
            }

            /// The child re-analyzes the printed query, so the default must print as `_CAST` to keep its type and name.
            auto default_node = foldConstantCast(createCastFunction(
                std::make_shared<ConstantNode>(std::move(default_value), merge_column->type), merge_column->type, modified_context));
            column_name_to_node.emplace(column_name, std::move(default_node));
        }

        bool with_aliases = /* common_processed_stage == QueryProcessingStage::FetchColumns && */ !storage_columns.getAliases().empty();
        if (with_aliases)
        {
            auto filter_actions_dag = std::make_shared<ActionsDAG>();
            for (const auto & required_column_name : required_column_names)
            {
                String column = required_column_name;

                /// A column of the `Merge` table that the child resolves to a subcolumn of another column is filled from
                /// its default (see `childResolvesSubcolumnToAnotherColumn`). A column that the row policy of the child
                /// reads is a column of the child.
                /// A subcolumn of an `ALIAS` column of the child is extracted from the whole `ALIAS` column after the read
                /// (see `getChildAliasColumnOwningSubcolumn` and `convertAndFilterSourceStream`), so that column is read.
                bool is_subcolumn_of_owning_alias = false;
                if (!child_dependency_names.contains(column)
                    && childResolvesSubcolumnToAnotherColumn(column, storage_columns, merge_storage_snapshot->metadata->getColumns()))
                {
                    auto alias_column = getChildAliasColumnOwningSubcolumn(column, storage_columns, merge_storage_snapshot->metadata->getColumns());
                    if (!alias_column)
                        continue;
                    column = std::move(*alias_column);
                    is_subcolumn_of_owning_alias = true;
                }

                /// Try to resolve column, including subcolumns (e.g. JSON sub-paths like json.x).
                auto resolved_pair = storage_snapshot_->tryGetColumn(get_column_options, column);

                /// A subcolumn of a column the child has under a different type is served by reading
                /// the whole column and extracting the subcolumn from it after the cast to the `Merge`
                /// type (see `getColumnToReadInsteadOfSubcolumn`), so read that column instead.
                if (!resolved_pair && !isSubcolumnOfAliasColumn(storage_columns, column))
                {
                    if (auto column_to_read = getColumnToReadInsteadOfSubcolumn(
                            column, storage_columns, merge_storage_snapshot->metadata->getColumns()))
                    {
                        column = std::move(*column_to_read);
                        resolved_pair = storage_snapshot_->tryGetColumn(get_column_options, column);
                    }
                }

                const auto column_default = storage_columns.getDefault(column);
                bool is_alias = column_default && column_default->kind == ColumnDefaultKind::Alias;

                /// Such a name resolves through neither lookup above, and the analyzer turns it into
                /// `getSubcolumn` over the alias expression, so the alias branch handles it.
                bool is_subcolumn_of_alias = !resolved_pair && !is_alias && isSubcolumnOfAliasColumn(storage_columns, column);

                /// Skip columns that don't exist in this table. It may happen when we use merge over tables with different schemas.
                if (!resolved_pair && !is_subcolumn_of_alias)
                    continue;

                /// An `ALIAS` column is computed once, also when it is read both as itself and for its subcolumn.
                const bool is_alias_added = is_alias && column_name_to_node.contains(column)
                    && std::ranges::any_of(aliases, [&](const auto & alias) { return alias.name == column; });

                /// A child that runs the query above `FetchColumns` (e.g. `Distributed`) evaluates the query tree itself,
                /// where it would resolve the name of the subcolumn to the other column, so the subcolumn is extracted from
                /// the expression of the `ALIAS` column. The expression has no alias here: the name of the `ALIAS` column
                /// may be given to the expression of the column itself, if the query reads it too.
                auto add_subcolumn_of_owning_alias = [&]
                {
                    if (!is_subcolumn_of_owning_alias)
                        return;
                    QueryTreeNodePtr argument = column_name_to_node.at(column)->clone();
                    argument->removeAlias();
                    /// The `Merge` table gives the subcolumn of its own type of the column, which may have elements that
                    /// the type of the `ALIAS` column of the child lacks, so the column is converted to that type first,
                    /// as `convertAndFilterSourceStream` does for the columns that are read as a whole.
                    auto merge_parent = merge_storage_snapshot->metadata->getColumns().tryGetColumn(GetColumnsOptions::All, column);
                    if (!merge_parent)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} of the subcolumn {} is not found in the Merge table", column, required_column_name);
                    /// Unnamed tuples of different sizes are converted by position, as in `addCastWithTupleElementsByPosition`.
                    if (!argument->getResultType()->equals(*merge_parent->type))
                    {
                        if (const auto named = nameTupleElementsByPosition(argument->getResultType(), merge_parent->type))
                        {
                            argument = buildCastFunction(argument, named->first, modified_context);
                            argument = buildCastFunction(argument, named->second, modified_context);
                        }
                        argument = buildCastFunction(argument, merge_parent->type, modified_context);
                    }
                    auto get_subcolumn_node = std::make_shared<FunctionNode>("getSubcolumn");
                    auto & arguments = get_subcolumn_node->getArguments().getNodes();
                    arguments.push_back(std::move(argument));
                    arguments.push_back(std::make_shared<ConstantNode>(required_column_name.substr(column.size() + 1)));
                    get_subcolumn_node->resolveAsFunction(
                        FunctionFactory::instance().get("getSubcolumn", modified_context)->build(get_subcolumn_node->getArgumentColumns()));
                    column_name_to_node.emplace(required_column_name, std::move(get_subcolumn_node));
                };

                if (is_alias_added)
                {
                    add_subcolumn_of_owning_alias();
                    continue;
                }

                QueryTreeNodePtr column_node;

                // Replace all references to ALIAS columns in the query by expressions.
                if (is_alias || is_subcolumn_of_alias)
                {
                    QueryTreeNodePtr fake_node = std::make_shared<IdentifierNode>(Identifier{column});

                    QueryAnalysisPass query_analysis_pass(modified_query_info.table_expression);
                    query_analysis_pass.run(fake_node, modified_context);

                    /// An ALIAS column resolves to a ColumnNode carrying its expression, a subcolumn
                    /// of one to a FunctionNode that owns no expression of its own.
                    auto * resolved_column = fake_node->as<ColumnNode>();
                    if (is_subcolumn_of_alias ? !fake_node->as<FunctionNode>() : (!resolved_column || !resolved_column->getExpression()))
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Alias column {} is not resolved", column);

                    auto column_type = fake_node->getResultType();

                    column_node = fake_node;
                    ApplyAliasColumnExpressionsVisitor visitor(replacement_table_expression);
                    visitor.visit(column_node);

                    column_name_to_node.emplace(column, column_node);
                    aliases.push_back({ .name = column, .type = column_type, .expression = column_node->toAST() });
                    add_subcolumn_of_owning_alias();
                }
                else
                {
                    column_node = std::make_shared<ColumnNode>(*resolved_pair, modified_query_info.table_expression);
                }

                /// The set registry of the freshly derived planner context is empty, and
                /// `PlannerActionsVisitor` resolves `IN` through it.
                collectSets(column_node, *modified_query_info.planner_context);

                ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
                PlannerActionsVisitor actions_visitor(modified_query_info.planner_context, empty_correlated_columns_set, false /*use_column_identifier_as_action_node_name*/);
                actions_visitor.visit(*filter_actions_dag, column_node);
            }
            column_names_as_aliases = filter_actions_dag->getRequiredColumnsNames();
            if (column_names_as_aliases.empty())
            {
                column_names_as_aliases.push_back(getSmallestColumnToRead(storage_snapshot_, modified_context).name);
                is_smallest_column_requested = true;
            }
        }

        /// A query with an aggregate over a drifted column as is (see `createChildrenPlans`) is computed in the `Merge` types.
        if (cast_drifted_columns)
        {
            const auto & merge_columns = merge_storage_snapshot->metadata->getColumns();
            MergeColumnTypes types;
            for (const auto & column_name : required_column_names)
            {
                if (column_name_to_node.contains(column_name))
                    continue;
                auto child_column = storage_columns.tryGetColumn(GetColumnsOptions::AllPhysical, column_name);
                auto merge_column = merge_columns.tryGetColumn(GetColumnsOptions::AllPhysical, column_name);
                if (child_column && merge_column
                    && !recursiveRemoveLowCardinality(child_column->type)->equals(*recursiveRemoveLowCardinality(merge_column->type)))
                    types.emplace(column_name, std::pair{child_column->type, merge_column->type});
            }
            if (!types.empty())
            {
                UnorderedSetWithMemoryTracking<const IQueryTreeNode *> casts;
                castColumnsToMergeTypes(modified_query_info.query_tree, replacement_table_expression, types, modified_context, casts);
            }
        }

        if (!column_name_to_node.empty())
        {
            replaceColumns(modified_query_info.query_tree,
                replacement_table_expression,
                column_name_to_node);
        }

        modified_query_info.query = queryNodeToSelectQuery(modified_query_info.query_tree);
    }
    else
    {
        modified_query_info.query = query_info.query->clone();

        /// Original query could contain JOIN but we need only the first joined table and its columns.
        auto & modified_select = modified_query_info.query->as<ASTSelectQuery &>();
        TreeRewriterResult new_analyzer_res = *modified_query_info.syntax_analyzer_result;
        if (removeJoin(modified_select, new_analyzer_res, modified_context))
        {
            /// removeJoin cleared the ORDER BY, so the LIMIT it selected rows for is stale.
            /// Only when a JOIN was actually removed: a child without one may own its LIMIT.
            modified_select.limit_with_ties = false;
            modified_select.setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, {});
            modified_select.setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, {});
        }
        modified_query_info.syntax_analyzer_result = std::make_shared<TreeRewriterResult>(std::move(new_analyzer_res));
    }

    return modified_query_info;
}

static bool recursivelyApplyToReadingSteps(QueryPlan::Node * node, const std::function<bool(ReadFromMergeTree &)> & func)
{
    bool ok = true;
    /// Only the first child of a set-creating step is the main pipeline; the rest read unrelated
    /// tables to build the sets, and their sorting keys need not match this read's order prefix.
    if (typeid_cast<CreatingSetsStep *>(node->step.get()) || typeid_cast<DelayedCreatingSetsStep *>(node->step.get()))
    {
        if (!node->children.empty())
            ok &= recursivelyApplyToReadingSteps(node->children.front(), func);
    }
    else
    {
        for (auto * child : node->children)
            ok &= recursivelyApplyToReadingSteps(child, func);
    }

    // This code is mainly meant to be used to call `requestReadingInOrder` on child steps.
    // In this case it is ok if one child will read in order and other will not (though I don't know when it is possible),
    // the only important part is to acknowledge this at the parent and don't rely on any particular ordering of input data.
    if (!ok)
        return false;

    if (auto * read_from_merge_tree = typeid_cast<ReadFromMergeTree *>(node->step.get()))
        ok &= func(*read_from_merge_tree);
    else if (node->children.empty() && !typeid_cast<ReadNothingStep *>(node->step.get()))
        return false; /// Only a `ReadFromMergeTree` can be asked to read in order; any other read does not promise it.

    return ok;
}

void ReadFromMerge::addVirtualColumns(
    ChildPlan & child,
    QueryProcessingStage::Enum processed_stage,
    const StorageWithLockAndName & storage_with_lock) const
{
    /// At stages above `FetchColumns` the child executed the whole query, and the constants
    /// injected by `getModifiedQueryInfo` are already part of its output, under the action names
    /// of their own pinned there. Give them back the names the outer plan expects.
    if (processed_stage > QueryProcessingStage::FetchColumns)
    {
        const auto & header = child.plan.getCurrentHeader();
        ActionsDAG renaming_dag(header->getColumnsWithTypeAndName());
        bool renamed = false;
        for (auto & output : renaming_dag.getOutputs())
        {
            for (const auto * column_name : {"_database", "_table"})
            {
                if (output->result_name == childOutputNameOfVirtualColumn(column_name))
                {
                    output = &renaming_dag.addAlias(*output, outerActionNameOfVirtualColumn(column_name));
                    renamed = true;
                }
            }
        }

        if (renamed)
        {
            auto renaming_step = std::make_unique<ExpressionStep>(header, std::move(renaming_dag));
            renaming_step->setStepDescription("Rename the _database and _table virtual columns for Merge", 100);
            child.plan.addStep(std::move(renaming_step));
        }
        return;
    }

    if (!has_database_virtual_column && !has_table_virtual_column)
        return;

    const auto & database_name = std::get<0>(storage_with_lock);
    const auto & table_name = std::get<3>(storage_with_lock);

    /// The names are the ones the child was selected by, matching the pruning in
    /// `getSelectedTables`.
    ///
    /// A child column of the same name never reaches the result. The Merge never requests
    /// `_database`/`_table` from a child (see `filterTablesAndCreateChildrenPlans`), so a child
    /// column of that name is in the stream only because some other path asked for it:
    ///  - the substitute for a read of nothing but virtual columns, which
    ///    `ExpressionActions::getSmallestColumn` can pick a physical `_table` for;
    ///  - a column a row policy filter needs (`RowPolicyData::extendNames`);
    ///  - the child's own `_table` behind one of its `ALIAS` columns.
    /// All three are transient, and none of them holds the value the Merge must report, so the
    /// constant replaces such a column instead of yielding to it. This is why this step runs after
    /// the child's `ALIAS` expressions and its row policy filter - both are evaluated against the
    /// child's own columns, so the child's value has to survive until they have run - and before the
    /// conversion to the common header, which is where the value becomes visible.
    ///
    /// Each constant is inserted at the position its column has in `all_column_names`, not
    /// appended: a child column whose execution name differs from the common header (e.g. the
    /// analyzer-qualified names a `Distributed` child produces) is matched by POSITION in
    /// `convertAndFilterSourceStream`, so the other columns must keep the slots they have in
    /// the common header.
    const auto & header = child.plan.getCurrentHeader();
    ActionsDAG adding_columns_dag(header->getColumnsWithTypeAndName());
    const auto inputs = adding_columns_dag.getOutputs(); /// the inputs, in the header's order
    ActionsDAG::NodeRawConstPtrs new_outputs;
    new_outputs.reserve(inputs.size() + 2);

    size_t next_input = 0;
    /// The next column of the child that keeps its own name in the result.
    const auto take_child_column = [&]() -> const ActionsDAG::Node *
    {
        while (next_input < inputs.size() && producedByMerge(inputs[next_input]->result_name))
            ++next_input;
        if (next_input == inputs.size())
            return nullptr;
        const auto * input = inputs[next_input];
        ++next_input;
        return input;
    };

    auto lc_string_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    for (const auto & column_name : all_column_names)
    {
        if (producedByMerge(column_name))
        {
            const auto & value = column_name == "_database" ? database_name : table_name;
            new_outputs.push_back(&adding_columns_dag.addColumn(lc_string_type->createColumnConst(0, value), lc_string_type, column_name));
        }
        else if (const auto * child_column = take_child_column())
            new_outputs.push_back(child_column);
    }
    /// Anything beyond `all_column_names` (the substitute for an all-virtual read, the columns a
    /// row policy filter needs) stays behind the common columns, where the name-based matching
    /// handles it.
    while (const auto * child_column = take_child_column())
        new_outputs.push_back(child_column);
    adding_columns_dag.getOutputs() = std::move(new_outputs);

    auto expression_step = std::make_unique<ExpressionStep>(header, std::move(adding_columns_dag));
    expression_step->setStepDescription("Add the _database and _table virtual columns for Merge", 100);
    child.plan.addStep(std::move(expression_step));
}

/// Whether both keys start with the same `prefix_size` columns, sorted in the same directions.
static bool sortingKeysSharePrefix(const KeyDescription & lhs, const KeyDescription & rhs, size_t prefix_size)
{
    if (lhs.column_names.size() < prefix_size || rhs.column_names.size() < prefix_size)
        return false;

    auto is_reverse = [](const KeyDescription & key, size_t i) { return !key.reverse_flags.empty() && key.reverse_flags[i]; };
    for (size_t i = 0; i < prefix_size; ++i)
        if (lhs.column_names[i] != rhs.column_names[i] || is_reverse(lhs, i) != is_reverse(rhs, i))
            return false;

    return true;
}

QueryPipelineBuilderPtr ReadFromMerge::buildPipeline(
    ChildPlan & child,
    QueryProcessingStage::Enum processed_stage) const
{
    if (!child.plan.isInitialized())
        return nullptr;

    /// `buildQueryPipeline` honors `make_distributed_plan` even with `optimize_plan = false`:
    /// this is the run that materializes the logical exchanges inserted into the child plan when
    /// it was optimized at creation. See `getChildPlanOptimizationSettings` for why a child plan
    /// referencing a subquery set must not be distributed.
    auto optimization_settings = getChildPlanOptimizationSettings(context, query_info, child.plan, child.distributed_plan_local_object);
    /// All optimizations will be done at plans creation
    optimization_settings.optimize_plan = false;
    auto builder = child.plan.buildQueryPipeline(optimization_settings, BuildQueryPipelineSettings(context));

    if (!builder->initialized())
        return builder;

    if (processed_stage > child.stage || processed_stage != QueryProcessingStage::FetchColumns)
    {
        /** Materialization is needed, since from distributed storage the constants come materialized.
          * If you do not do this, different types (Const and non-Const) columns will be produced in different threads,
          * And this is not allowed, since all code is based on the assumption that in the block stream all types are the same.
          */
        builder->addSimpleTransform([](const SharedHeader & stream_header) { return std::make_shared<MaterializingTransform>(stream_header); });
    }

    if (child.forget_aggregation_buckets)
        builder->addSimpleTransform([](const SharedHeader & stream_header) { return std::make_shared<ForgetAggregationBucketsTransform>(stream_header); });

    return builder;
}

ReadFromMerge::ChildPlan ReadFromMerge::createPlanForTable(
    const StorageSnapshotPtr & storage_snapshot_,
    SelectQueryInfo & modified_query_info,
    QueryProcessingStage::Enum processed_stage,
    UInt64 max_block_size,
    const StorageWithLockAndName & storage_with_lock,
    const Names & real_column_names_read_from_the_source_table,
    bool & is_smallest_column_requested,
    const RowPolicyDataOpt & row_policy_data_opt,
    ContextMutablePtr modified_context,
    size_t streams_num) const
{
    const auto & [database_name, storage, _, table_name, metadata_snapshot] = storage_with_lock;
    auto & modified_select = modified_query_info.query->as<ASTSelectQuery &>();

    if (!InterpreterSelectQuery::isQueryWithFinal(modified_query_info) && storage->needRewriteQueryWithFinal(real_column_names_read_from_the_source_table))
    {
        /// NOTE: It may not work correctly in some cases, because query was analyzed without final.
        /// However, it's needed for Materialized...SQL and it's unlikely that someone will use it with Merge tables.
        modified_select.setFinal();

        if (modified_query_info.query_tree)
        {
            if (!modified_query_info.table_expression_modifiers)
                modified_query_info.table_expression_modifiers.emplace();
            modified_query_info.table_expression_modifiers->setHasFinal(true);
        }
    }

    auto storage_stage = storage->getQueryProcessingStage(modified_context,
        processed_stage,
        storage_snapshot_,
        modified_query_info);

    /// A child's row policy is applied above its read, too late for a child that processes the query itself.
    if (row_policy_data_opt && storage_stage > QueryProcessingStage::FetchColumns)
        throw Exception(
            ErrorCodes::ILLEGAL_PREWHERE,
            "Row policy filter for {} cannot be applied by {}, because the table processes the query remotely. "
            "Define the policy on the underlying tables instead",
            storage->getStorageID().getNameForLogs(),
            storage_merge->getStorageID().getNameForLogs());

    QueryPlan plan;
    bool applies_row_policy = false;

    bool must_return_interpreter_select_query_plan
        = processed_stage > QueryProcessingStage::FetchColumns && dynamic_cast<StorageMerge *>(storage.get());
    if (processed_stage <= storage_stage && !must_return_interpreter_select_query_plan)
    {
        /// If there are only virtual columns in query, we must request at least one other column.
        Names real_column_names = real_column_names_read_from_the_source_table;
        if (real_column_names.empty())
        {
            real_column_names.push_back(getSmallestColumnToRead(storage_snapshot_, modified_context).name);
            is_smallest_column_requested = true;
        }

        if (row_policy_data_opt)
        {
            if (auto row_level_filter = row_policy_data_opt->makeRowLevelFilter(*storage, modified_query_info.row_level_filter, modified_context))
            {
                modified_query_info.row_level_filter = std::move(row_level_filter);
                applies_row_policy = true;
            }
        }

        storage->read(plan,
            real_column_names,
            storage_snapshot_,
            modified_query_info,
            modified_context,
            processed_stage,
            max_block_size,
            streams_num);

        if (!plan.isInitialized())
            return {};

        if (row_policy_data_opt)
        {
            if (applies_row_policy)
                row_policy_data_opt->addCreatingSetsStep(plan, context);
            else if (auto * source_step_with_filter = dynamic_cast<SourceStepWithFilter *>((plan.getRootNode()->step.get())))
                row_policy_data_opt->addStorageFilter(source_step_with_filter);
        }
    }
    else
    {
        /// Maximum permissible parallelism is streams_num
        modified_context->setSetting("max_threads", streams_num);
        modified_context->setSetting("max_streams_to_max_threads_ratio", 1);

        /// The child plan is united into this pipeline in the same process, where nothing
        /// unmarshalls its blocks, so `BlocksMarshallingStep` must not be added to it.
        auto child_select_query_options = SelectQueryOptions(processed_stage).positionalArgumentsAlreadyResolved();
        child_select_query_options.is_local_plan_for_distributed_query = true;
        child_select_query_options.view_source_in_subqueries
            = modified_query_info.planner_context && modified_query_info.planner_context->isViewSourceInSubqueries();

        /// The query tree passes already ran on the whole query, and this child plan's header must
        /// stay convertible to the common header derived from it. Re-running the optimization passes
        /// on the child query could change its result shape. Run only the resolve passes, same as for
        /// queries sent to remote shards.
        child_select_query_options.ignore_ast_optimizations = true;

        /// Converting query to AST because types might be different in the source table.
        /// Need to resolve types again.
        /// The child's analyzer rebuilds the `grouping` specializations that do not resolve from the query text.
        auto query_tree_for_ast = modified_query_info.query_tree->clone();
        removeGroupingFunctionSpecializations(query_tree_for_ast, /*keep_ordinary=*/ true);
        auto ast = query_tree_for_ast->toAST();
        /// The analyzer substitutes the inserted block of a materialized view for its source table only when given it.
        /// A child that is the source table itself reads the table, as it does at `FetchColumns`.
        auto view_source = modified_context->isViewInnerQuery() ? nullptr : modified_context->getViewSource();
        if (view_source && view_source->getStorageID().getFullNameNotQuoted() == storage->getStorageID().getFullNameNotQuoted())
            view_source = nullptr;
        InterpreterSelectQueryAnalyzer interpreter(ast,
            modified_context,
            child_select_query_options,
            view_source);

        auto & planner = interpreter.getPlanner();
        planner.buildQueryPlanIfNeeded();
        plan = std::move(planner).extractQueryPlan();
        applies_row_policy = true;
    }

    return ChildPlan{.plan = std::move(plan), .stage = storage_stage, .applies_row_policy = applies_row_policy};
}

namespace
{

/// Unique against the DAG outputs and the table's columns: on SELECT * a table column named
/// `__row_policy_filter` lands in the same block as the filter column, and Block::insert throws.
String makeUniqueRowPolicyFilterColumnName(const ActionsDAG & dag, const NamesAndTypesList & table_columns, const NameSet & other_names = {})
{
    NameSet reserved_names = other_names;
    for (const auto & column : table_columns)
        reserved_names.insert(column.name);

    String name = "__row_policy_filter";
    for (size_t i = 0; dag.tryFindInOutputs(name) != nullptr || reserved_names.contains(name); ++i)
        name = "__row_policy_filter_" + std::to_string(i);
    return name;
}

/// Identifiers in subqueries and those rooted at a lambda argument are not this table's columns.
void replaceSubcolumnsOfAliasColumnsWithGetSubcolumn(ASTPtr & ast, const ColumnsDescription & columns, const NameSet & lambda_arguments)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (columns.has(identifier->name()) || lambda_arguments.contains(identifier->name()))
            return;

        for (auto [prefix, _] : Nested::getAllColumnAndSubcolumnPairs(identifier->name()))
            if (lambda_arguments.contains(String(prefix)))
                return;

        if (auto subcolumn = tryGetSubcolumnOfAliasColumn(columns, identifier->name()))
        {
            auto function = makeASTFunction(
                "getSubcolumn", make_intrusive<ASTIdentifier>(subcolumn->first), make_intrusive<ASTLiteral>(subcolumn->second));
            if (auto alias = identifier->tryGetAlias(); !alias.empty())
                function->setAlias(alias);
            ast = std::move(function);
        }
        return;
    }

    if (ast->as<ASTSubquery>())
        return;

    if (const auto * function = ast->as<ASTFunction>(); function && function->name == "lambda")
    {
        NameSet body_lambda_arguments = lambda_arguments;
        for (auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            body_lambda_arguments.insert(std::move(name));
        replaceSubcolumnsOfAliasColumnsWithGetSubcolumn(function->arguments->children[1], columns, body_lambda_arguments);
        return;
    }

    for (auto & child : ast->children)
        replaceSubcolumnsOfAliasColumnsWithGetSubcolumn(child, columns, lambda_arguments);
}

/// Whether `name` occurs in `ast` as an identifier that is not rooted at an argument of an enclosing lambda.
/// `RequiredSourceColumnsVisitor` masks only identifiers that are exactly a lambda argument, so it reports
/// a field of a lambda argument (`z.v` in `arrayExists(z -> z.v = 'a', arr)`) as a required column.
bool occursOutsideLambdaArguments(const ASTPtr & ast, const String & name, const NameSet & lambda_arguments)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (identifier->name() != name || lambda_arguments.contains(name))
            return false;

        for (auto [prefix, _] : Nested::getAllColumnAndSubcolumnPairs(name))
            if (lambda_arguments.contains(String(prefix)))
                return false;

        return true;
    }

    if (ast->as<ASTSubquery>())
        return false;

    if (const auto * function = ast->as<ASTFunction>(); function && function->name == "lambda")
    {
        NameSet body_lambda_arguments = lambda_arguments;
        for (auto & argument_name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            body_lambda_arguments.insert(std::move(argument_name));
        return occursOutsideLambdaArguments(function->arguments->children[1], name, body_lambda_arguments);
    }

    for (const auto & child : ast->children)
        if (occursOutsideLambdaArguments(child, name, lambda_arguments))
            return true;

    return false;
}

}

ReadFromMerge::RowPolicyData::RowPolicyData(RowPolicyFilterPtr row_policy_filter_ptr,
    StorageMetadataPtr storage_metadata,
    ContextPtr local_context)
    : storage_metadata_snapshot(std::move(storage_metadata))
{
    auto storage_columns = storage_metadata_snapshot->getColumns();
    auto needed_columns = storage_columns.getAll();

    /// `RowPolicyFilter::expression` is the parsed policy condition owned by `RowPolicyCache`. That AST is
    /// shared: every query of every user reading this table gets the same nodes, and a policy defined on a
    /// whole database is shared by all its tables. `TreeRewriter` and `ExpressionAnalyzer` rewrite the AST
    /// they are given in place - they normalize identifiers, substitute the results of scalar subqueries for
    /// the subqueries themselves, and record `ASTLiteral::unique_column_name` - so they must be handed a
    /// private copy. Analyzing the shared AST is both a data race against concurrent readers of the same
    /// policy and a correctness bug: a scalar subquery such as `USING x <= (SELECT max(v) FROM limits)` gets
    /// replaced by its value in the cache and is then frozen for the rest of the server's lifetime.
    /// `generateFilterActions` in `InterpreterSelectQuery` clones for the same reason.
    ASTPtr expr = row_policy_filter_ptr->expression->clone();

    /// A read cannot produce `ALIAS` columns or their subcolumns: expand them, unless the expansion reads a virtual column
    /// (an `ALIAS` such as `concat(_table, ':', tenant)`). Then the policy reads the `ALIAS` column and is applied above the read.
    if (!storage_columns.getAliases().empty())
    {
        ColumnsDescription columns_with_virtuals = storage_columns;
        for (const auto & virtual_column : storage_metadata_snapshot->virtuals)
            if (!columns_with_virtuals.has(virtual_column.name))
                columns_with_virtuals.add(ColumnDescription(virtual_column.name, virtual_column.type));

        ASTPtr expanded_expr = expr->clone();
        replaceSubcolumnsOfAliasColumnsWithGetSubcolumn(expanded_expr, storage_columns, {});
        replaceAliasColumnsInQuery(expanded_expr, columns_with_virtuals, {}, local_context);

        RequiredSourceColumnsVisitor::Data required_columns_data;
        RequiredSourceColumnsVisitor(required_columns_data).visit(expanded_expr);
        const auto required_columns = required_columns_data.requiredColumns();
        bool reads_only_storage_columns = std::ranges::all_of(required_columns, [&](const auto & column_name)
        {
            return storage_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, column_name)
                || !occursOutsideLambdaArguments(expanded_expr, column_name, {});
        });

        if (reads_only_storage_columns)
            expr = std::move(expanded_expr);
    }

    /// Leave the predicate's `IN (subquery)` sets unbuilt and keep them: `addFilterTransform` plants
    /// the step that builds them, and until then an unbuilt set is what lets the index analysis of
    /// `addStorageFilter` build it as an ordered set and prune granules.
    actions_dag = analyzeExpressionToActionsDAG(
        expr, needed_columns, local_context, /* add_aliases */ false, /* project_result */ true, /* build_subquery_sets */ false, &subquery_sets);

    /// The filter column is dropped from the stream after filtering, so it must be a dedicated
    /// column that does not coincide with a data column. Wrap the policy predicate in a
    /// uniquely-named alias and make the post-filter outputs exactly the source columns plus that
    /// alias. Dropping the alias then leaves the data columns intact, and no synthetic predicate
    /// output (e.g. greater(a, 1) for "USING a > 1") leaks downstream. See commit message.
    const auto & filter_node = actions_dag.findInOutputs(expr->getColumnName());

    filter_column_name = makeUniqueRowPolicyFilterColumnName(actions_dag, needed_columns);
    const auto & alias_node = actions_dag.addAlias(filter_node, filter_column_name);

    /// Keep only the source (input) columns and the alias as outputs. This drops the raw predicate
    /// output regardless of query_plan_enable_optimizations, so a single table does not leak it and
    /// a Merge over children with different policies keeps matching headers in Pipe::unitePipes.
    ///
    /// The source columns are listed in `needed_columns` (table) order: `PlannerActionsVisitor`
    /// registers DAG inputs in first-use order, so for a bare-column policy such as `USING b` over
    /// `[a, b, c]` the predicate input `b` comes first in the outputs. `ActionsDAG::updateHeader`
    /// materializes the result block in output order, so keeping that order would reorder the
    /// stream header behind the filter.
    ActionsDAG::NodeRawConstPtrs source_outputs;
    for (const auto * output : actions_dag.getOutputs())
        if (output->type == ActionsDAG::ActionType::INPUT)
            source_outputs.push_back(output);

    std::unordered_map<std::string_view, size_t> column_positions;
    for (const auto & column : needed_columns)
        column_positions.emplace(column.name, column_positions.size());

    ::sort(source_outputs.begin(), source_outputs.end(), [&](const auto * lhs, const auto * rhs)
    {
        auto position = [&](const auto * node)
        {
            auto it = column_positions.find(node->result_name);
            return it == column_positions.end() ? column_positions.size() : it->second;
        };
        return position(lhs) < position(rhs);
    });

    ActionsDAG::NodeRawConstPtrs new_outputs = std::move(source_outputs);
    new_outputs.push_back(&alias_node);
    actions_dag.getOutputs() = std::move(new_outputs);

    filter_actions = std::make_shared<ExpressionActions>(actions_dag.clone(), ExpressionActionsSettings(local_context, CompileExpressions::yes));
}

void ReadFromMerge::RowPolicyData::extendNames(Names & names) const
{
    boost::container::flat_set<std::string_view> names_set(names.begin(), names.end());
    NameSet added_names;

    for (const auto & req_column : filter_actions->getRequiredColumns())
    {
        if (!names_set.contains(req_column))
        {
            added_names.emplace(req_column);
        }
    }

    if (!added_names.empty())
    {
        std::copy(added_names.begin(), added_names.end(), std::back_inserter(names));
    }
}

Names ReadFromMerge::RowPolicyData::getRequiredColumnsNames() const
{
    return filter_actions->getRequiredColumns();
}

void ReadFromMerge::RowPolicyData::addStorageFilter(SourceStepWithFilter * step) const
{
    step->addFilter(actions_dag.clone(), filter_column_name);
}

void ReadFromMerge::RowPolicyData::addFilterTransform(QueryPlan & plan, ContextPtr local_context) const
{
    auto filter_step = std::make_unique<FilterStep>(plan.getCurrentHeader(), actions_dag.clone(), filter_column_name, true /* remove filter column */);
    plan.addStep(std::move(filter_step));

    addCreatingSetsStep(plan, local_context);
}

void ReadFromMerge::RowPolicyData::addCreatingSetsStep(QueryPlan & plan, ContextPtr local_context) const
{
    /// No other path builds these sets for every engine and for FINAL: addStorageFilter is only an
    /// additional pushdown. No subquery adds no step.
    addDelayedCreatingSetsStep(plan, subquery_sets, local_context);
}

StorageMetadataPtr ReadFromMerge::getChildMetadataSnapshot(const StoragePtr & storage, const ContextPtr & query_context) const
{
    const auto & inferred_source_metadata = assert_cast<const StorageMerge &>(*storage_merge).inferred_source_metadata;
    if (auto it = inferred_source_metadata.find(storage->getStorageID());
        it != inferred_source_metadata.end() && (it->first.hasUUID() || it->second.storage.lock() == storage))
    {
        return it->second.metadata;
    }

    /// The analyzer refreshes only the outer storage, so a data lake child would keep the snapshot of its last direct query.
    resolveStorageProxy(storage)->updateExternalDynamicMetadataIfExists(query_context);
    const auto metadata_handle = storage->getInMemoryMetadataPtr(query_context, false);
    /// Returning the handle itself would convert it as an rvalue, which `StorageMetadataHandle` forbids.
    StorageMetadataPtr child_metadata = metadata_handle;
    return child_metadata;
}

FilterDAGInfoPtr ReadFromMerge::RowPolicyData::makeRowLevelFilter(
    const IStorage & storage, const FilterDAGInfoPtr & forwarded, ContextPtr local_context) const
{
    const auto & columns = storage_metadata_snapshot->getColumns();
    const auto required_columns = filter_actions->getRequiredColumns();
    if (!canPushDownRowPolicyFilter(storage, columns, required_columns))
        return nullptr;

    /// The policy DAG does not compute `ALIAS` or `EPHEMERAL` columns, and the read cannot produce them.
    for (const auto & column_name : required_columns)
        if (!columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name))
            return nullptr;

    auto row_level_filter = std::make_shared<FilterDAGInfo>();
    row_level_filter->do_remove_column = true;

    if (!forwarded)
    {
        row_level_filter->actions = actions_dag.clone();
        row_level_filter->column_name = filter_column_name;
        return row_level_filter;
    }

    /// `forwarded` may be another `Merge`'s child policy filter, named like ours.
    NameSet forwarded_names;
    for (const auto * node : forwarded->actions.getInputs())
        forwarded_names.insert(node->result_name);
    for (const auto * node : forwarded->actions.getOutputs())
        forwarded_names.insert(node->result_name);

    auto policy_dag = actions_dag.clone();
    const auto & policy_filter = policy_dag.findInOutputs(filter_column_name);
    const auto & policy_alias = policy_dag.addAlias(
        policy_filter, makeUniqueRowPolicyFilterColumnName(policy_dag, columns.getAll(), forwarded_names));
    for (auto & output : policy_dag.getOutputs())
        if (output == &policy_filter)
            output = &policy_alias;
    const String policy_column_name = policy_alias.result_name;

    auto dag = ActionsDAG::merge(std::move(policy_dag), forwarded->actions.clone());
    const auto * policy_node = &dag.findInOutputs(policy_column_name);
    const auto * forwarded_node = &dag.findInOutputs(forwarded->column_name);
    const auto & conjunction_node = dag.addFunction(FunctionFactory::instance().get("and", local_context), {policy_node, forwarded_node}, {});

    row_level_filter->column_name = makeUniqueRowPolicyFilterColumnName(dag, columns.getAll());
    const auto & alias_node = dag.addAlias(conjunction_node, row_level_filter->column_name);

    ActionsDAG::NodeRawConstPtrs outputs;
    std::unordered_set<const ActionsDAG::Node *> output_set;
    for (const auto * output : dag.getOutputs())
    {
        if (output == policy_node || (forwarded->do_remove_column && output == forwarded_node))
            continue;
        outputs.push_back(output);
        output_set.insert(output);
    }
    for (const auto * input : dag.getInputs())
        if (!output_set.contains(input))
            outputs.push_back(input);
    outputs.push_back(&alias_node);
    dag.getOutputs() = std::move(outputs);

    row_level_filter->actions = std::move(dag);
    return row_level_filter;
}

StorageMerge::StorageListWithLocks ReadFromMerge::getSelectedTables(
    ContextPtr query_context) const
{
    const Settings & settings = query_context->getSettingsRef();
    StorageListWithLocks res;
    DatabaseTablesIterators database_table_iterators = assert_cast<StorageMerge &>(*storage_merge).getDatabaseIterators(query_context);

    /// Before `applyFilters`, the filters already pushed down to this step exclude tables too: every child applies them.
    std::optional<ActionsDAG> pushed_down_filters_dag;
    const ActionsDAG * filter_dag = filter_actions_dag.get();
    if (!filter_dag && !pushed_down_filters.empty())
    {
        ActionsDAG::NodeRawConstPtrs filter_nodes;
        for (const auto & filter_info : pushed_down_filters)
            filter_nodes.push_back(&filter_info.actions.findInOutputs(filter_info.column_name));
        pushed_down_filters_dag = ActionsDAG::buildFilterActionsDAG(filter_nodes);
        if (pushed_down_filters_dag)
            filter_dag = &*pushed_down_filters_dag;
    }

    std::function<bool(const String&,const String&)> table_filter;
    if (filter_dag && merge_storage_snapshot->metadata->isVirtualColumn("_database") && merge_storage_snapshot->metadata->isVirtualColumn("_table"))
    {
        auto lc_string_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
        Block sample_block = {
            ColumnWithTypeAndName(lc_string_type, "_database"),
            ColumnWithTypeAndName(lc_string_type, "_table")
        };
        // Extract predicate part, that could be evaluated only with _database and _table columns
        auto table_filter_dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_dag->getOutputs().at(0), &sample_block, query_context);
        if (table_filter_dag)
        {
            auto filter_expression = VirtualColumnUtils::buildFilterExpression(std::move(*table_filter_dag), query_context);
            auto filter_column_name = filter_expression->getActionsDAG().getOutputs().at(0)->result_name;
            table_filter = [filter=std::move(filter_expression), column_name=std::move(filter_column_name), lc_string_type] (const auto& database_name, const auto& table_name)
            {
                MutableColumnPtr database_column = lc_string_type->createColumn();
                MutableColumnPtr table_column = lc_string_type->createColumn();
                database_column->insert(database_name);
                table_column->insert(table_name);
                Block block{
                    ColumnWithTypeAndName(std::move(database_column), lc_string_type, "_database"),
                    ColumnWithTypeAndName(std::move(table_column), lc_string_type, "_table")
                };

                /// An `indexHint` argument contributes a second input for the same virtual column,
                /// so the expression can ask for `_table` (or `_database`) more than once while the
                /// block above holds it exactly once. Allow duplicate inputs to be bound to the same
                /// block column - the value is the same for all of them. This is what every other
                /// consumer of these split predicates does, see `filterBlockWithExpression`.
                ///
                /// The block must keep exactly one row, which the `getBool` below relies on. Deriving
                /// it from the expression's own inputs instead would produce an empty block for a
                /// predicate that needs no input at all, such as `indexHint(materialize(1))`, and a
                /// filter evaluated over zero rows would read as false and deselect every table.
                filter->execute(block, /*dry_run=*/false, /*allow_duplicates_in_input=*/true);
                // Valid only when block has exactly one row.
                return block.getByName(column_name).column->getBool(0);
            };
        }
    }

    auto access = query_context->getAccess();
    QueryStatusPtr query_status = query_context->getProcessListElementSafe();
    for (const auto & iterator : database_table_iterators)
    {
        auto database = DatabaseCatalog::instance().tryGetDatabase(iterator->databaseName());
        auto granted_show_on_all_tables = access->isGranted(AccessType::SHOW_TABLES, iterator->databaseName());
        auto granted_select_on_all_tables = access->isGranted(AccessType::SELECT, iterator->databaseName());
        while (iterator->isValid())
        {
            StoragePtr storage = tableForRead(database, iterator->name(), iterator->table(), query_context);
            if (!storage)
            {
                /// `next` must be called on every path, otherwise the loop never terminates.
                iterator->next();
                continue;
            }

            /// The `_table` and `_database` values of the rows always carry the name of the child
            /// (the `Merge` engine produces these columns itself, even if the child reads from
            /// other tables), so the child can be pruned by its own name.
            /// The query's condition must not run on the name of a table the user cannot see: it could throw and print the name.
            if (storage.get() != storage_merge.get())
                if (granted_show_on_all_tables || access->isGranted(AccessType::SHOW_TABLES, iterator->databaseName(), iterator->name()))
                    if (!table_filter || table_filter(iterator->databaseName(), iterator->name()))
                    {
                        StorageMetadataPtr child_metadata_snapshot;
                        if (!granted_select_on_all_tables)
                        {
                            const auto columns_to_check = VirtualColumnUtils::filterVirtualColumns(all_column_names, storage_snapshot->metadata, VirtualsKind::All, VirtualsMaterializationPlace::All);
                            /// Only a dotted name can be a subcolumn. Without one there is nothing to resolve, and taking the
                            /// snapshot here would refresh every data lake child before the time limit is checked between
                            /// the children in `createChildrenPlans`.
                            if (std::ranges::any_of(columns_to_check, [](const String & column_name) { return column_name.contains('.'); }))
                            {
                                /// A query referencing a subcolumn (e.g. `t.a` for a `Tuple` column `t`) keeps the
                                /// subcolumn name here, but column-level grants are stored against top-level storage
                                /// columns only. Map subcolumns back to their parent column so that `GRANT SELECT(t)`
                                /// implicitly covers `t.a`, `t.b`, etc. Resolve against the child table's schema,
                                /// not the merge table's: children may have different layouts, so the
                                /// same dotted identifier can be a subcolumn of a `Tuple` column in one child and a
                                /// real column named `a.b` in another, and the check is against the child table.
                                /// The read of this child uses this snapshot too (see `createChildrenPlans`), so a concurrent
                                /// `ALTER` cannot change how a dotted name resolves between the access check and the read.
                                /// Taking the snapshot may refresh a data lake child with remote metadata I/O, so honor
                                /// `KILL QUERY` and `max_execution_time` before each child, as `createChildrenPlans` does.
                                /// `checkTimeLimit` throws for `KILL QUERY` and `timeout_overflow_mode = 'throw'`; for
                                /// `'break'` it returns false, and the tables selected so far are read.
                                if (query_status && !query_status->checkTimeLimit())
                                    return res;
                                child_metadata_snapshot = getChildMetadataSnapshot(storage, query_context);
                                const auto & child_columns = child_metadata_snapshot->getColumns();
                                /// A subcolumn that exists only in the `Merge` type of a column (e.g. `s.x` of a `String`
                                /// child column `s` exposed as `JSON`) is read through the whole column, so authorize that
                                /// column, the same one `createChildrenPlans` reads. A name the child reads nothing for
                                /// is checked as is.
                                Names columns_to_read;
                                columns_to_read.reserve(columns_to_check.size());
                                for (const auto & column_name : columns_to_check)
                                {
                                    auto column_to_read = getChildColumnToRead(column_name, child_columns, merge_storage_snapshot->metadata->getColumns());
                                    if (column_to_read)
                                        columns_to_read.push_back(std::move(*column_to_read));
                                    else
                                        columns_to_read.push_back(column_name);
                                }
                                access->checkAccess(
                                    AccessType::SELECT,
                                    iterator->databaseName(),
                                    iterator->name(),
                                    child_columns.getColumnNamesForSelectAccessCheck(
                                        columns_to_read, query_context, StorageID(iterator->databaseName(), iterator->name())));
                            }
                            else
                            {
                                access->checkAccess(AccessType::SELECT, iterator->databaseName(), iterator->name(), columns_to_check);
                            }
                        }

                        auto table_lock = storage->lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
                        res.emplace_back(iterator->databaseName(), storage, std::move(table_lock), iterator->name(), std::move(child_metadata_snapshot));
                    }
            iterator->next();
        }
    }

    return res;
}

DatabaseTablesIteratorPtr StorageMerge::DatabaseNameOrRegexp::getDatabaseIterator(const String & database_name, ContextPtr local_context) const
{
    /// The internal database of temporary tables holds the temporary tables of all sessions and all users,
    /// and it is not covered by access control, so direct access to it is denied, see `DatabaseCatalog::tryGetDatabaseAndTable`.
    if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
        throw Exception(
            ErrorCodes::DATABASE_ACCESS_DENIED, "Direct access to `{}` database is not allowed", DatabaseCatalog::TEMPORARY_DATABASE);

    auto database = DatabaseCatalog::instance().getDatabase(database_name);

    auto table_name_match = [this, database_name](const String & table_name_) -> bool
    {
        if (source_databases_and_tables)
        {
            if (auto it = source_databases_and_tables->find(database_name); it != source_databases_and_tables->end())
                return it->second.contains(table_name_);
            return false;
        }
        return source_table_regexp->match(table_name_);
    };

    return database->getTablesIterator(local_context, table_name_match);
}

StorageMerge::DatabaseTablesIterators StorageMerge::DatabaseNameOrRegexp::getDatabaseIterators(ContextPtr local_context) const
{
    try
    {
        checkStackSize();
    }
    catch (Exception & e)
    {
        e.addMessage("while getting table iterator of Merge table. Maybe caused by two Merge tables that will endlessly try to read each other's data");
        throw;
    }

    DatabaseTablesIterators database_table_iterators;

    if (!database_is_regexp)
    {
        /// database_name argument is not a regexp
        database_table_iterators.emplace_back(getDatabaseIterator(source_database_name_or_regexp, local_context));
    }
    else
    {
        /// database_name argument is a regexp
        auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true});

        for (const auto & db : databases)
        {
            /// A regexp is not an explicit request for the internal database of temporary tables, so it is skipped silently.
            if (db.first == DatabaseCatalog::TEMPORARY_DATABASE)
                continue;

            if (source_database_regexp->match(db.first))
                database_table_iterators.emplace_back(getDatabaseIterator(db.first, local_context));
        }
    }

    return database_table_iterators;
}


void StorageMerge::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    std::optional<NameDependencies> name_deps{};
    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::Type::ADD_COLUMN && command.type != AlterCommand::Type::MODIFY_COLUMN
            && command.type != AlterCommand::Type::DROP_COLUMN && command.type != AlterCommand::Type::COMMENT_COLUMN
            && command.type != AlterCommand::Type::COMMENT_TABLE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                command.type, getName());

        if (command.type == AlterCommand::Type::DROP_COLUMN && !command.clear)
        {
            if (!name_deps)
                name_deps = getDependentViewsByColumn(local_context);
            const auto & deps_mv = name_deps.value()[command.column_name];
            if (!deps_mv.empty())
            {
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Trying to ALTER DROP column {} which is referenced by materialized view {}",
                    backQuoteIfNeed(command.column_name), toString(deps_mv));
            }
        }
    }
}

void StorageMerge::alter(
    const AlterCommands & params, ContextPtr local_context, AlterLockHolder &, DDLGuardPtr &)
{
    auto table_id = getStorageID();

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata storage_metadata = *metadata_snapshot;
    params.apply(storage_metadata, local_context);
    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, storage_metadata, /*validate_new_create_query=*/true);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

void ReadFromMerge::convertAndFilterSourceStream(
    const Block & header,
    const SelectQueryInfo & outer_query_info,
    SelectQueryInfo & modified_query_info,
    const StorageSnapshotPtr & snapshot,
    const StorageWithLockAndName & storage_with_lock,
    const ColumnsDescription & merge_columns,
    const Aliases & aliases,
    const RowPolicyDataOpt & row_policy_data_opt,
    ContextPtr local_context,
    ChildPlan & child,
    bool is_smallest_column_requested,
    const Names & column_names_read,
    QueryProcessingStage::Enum processed_stage) const
{
    auto before_block_header = child.plan.getCurrentHeader();

    auto pipe_columns = before_block_header->getNamesAndTypesList();

    /// Above `FetchColumns` the child executed the query tree in which `getModifiedQueryInfo` had
    /// already replaced the `ALIAS` columns by their expressions, so its output needs no alias
    /// evaluation, and it does not even carry the columns those expressions read. Evaluating them
    /// here would compute them over the child's output instead, e.g. over the constant that took the
    /// place of a `_database`/`_table` column of the child.
    if (common_processed_stage == QueryProcessingStage::FetchColumns)
    {
        /// A child that plans the read itself (`Distributed`) names the columns by the column identifiers of
        /// its own planner (`__table1.x`), even at `FetchColumns`. Give such columns the names they were
        /// requested under, so the expressions of the `ALIAS` columns find their inputs, and so the
        /// reconciliation with the common header below matches them by name: when the child lacks some
        /// other requested column, its header is narrower than the common one, matching by position is
        /// impossible, and an unmatched column would be filled with the default value of its type.
        {
            /// The column identifier contains the name of the column as the planner renders it, i.e. quoted
            /// if needed (`__table1.\`a.k\`` for a subcolumn `a.k`), so the names are matched in that form.
            std::unordered_map<String, String> requested_names_by_rendered_name;
            for (const auto & column_name : column_names_read)
                requested_names_by_rendered_name.emplace(backQuoteIfNeed(column_name), column_name);

            ActionsDAG rename_dag(before_block_header->getColumnsWithTypeAndName());
            auto & outputs = rename_dag.getOutputs();
            bool has_renamed_columns = false;
            for (auto & output : outputs)
            {
                auto rendered_name = tryGetColumnNameFromColumnIdentifier(output->result_name);
                if (!rendered_name)
                    continue;

                auto requested_name_it = requested_names_by_rendered_name.find(*rendered_name);
                if (requested_name_it == requested_names_by_rendered_name.end() || before_block_header->has(requested_name_it->second))
                    continue;

                output = &rename_dag.addAlias(*output, requested_name_it->second);
                has_renamed_columns = true;
            }

            if (has_renamed_columns)
            {
                auto rename_step = std::make_unique<ExpressionStep>(before_block_header, std::move(rename_dag));
                rename_step->setStepDescription("Rename the columns of the child to the names they were requested under");
                child.plan.addStep(std::move(rename_step));
                pipe_columns = child.plan.getCurrentHeader()->getNamesAndTypesList();
            }
        }

        for (const auto & alias : aliases)
        {
            ActionsDAG actions_dag(pipe_columns);

            QueryTreeNodePtr query_tree = buildQueryTree(alias.expression, local_context);
            query_tree->setAlias(alias.name);

            /// `ALIAS` expressions are stored SQL: read table names in them as written.
            QueryAnalysisPass query_analysis_pass(
                modified_query_info.table_expression,
                /*only_analyze_=*/ false,
                /*replaced_storage_=*/ nullptr,
                /*view_source_in_subqueries_=*/ false,
                /*allow_compound_table_identifier_qualification_=*/ false);
            query_analysis_pass.run(query_tree, local_context);

            /// On the query info cache path nothing registered this expression's sets.
            collectSets(query_tree, *modified_query_info.planner_context);

            ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
            PlannerActionsVisitor actions_visitor(modified_query_info.planner_context, empty_correlated_columns_set, false /*use_column_identifier_as_action_node_name*/);
            const auto & [nodes, _] = actions_visitor.visit(actions_dag, query_tree);

            if (nodes.size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected to have 1 output but got {}", nodes.size());

            actions_dag.addOrReplaceInOutputs(actions_dag.addAlias(*nodes.front(), alias.name));
            auto expression_step = std::make_unique<ExpressionStep>(child.plan.getCurrentHeader(), std::move(actions_dag));
            child.plan.addStep(std::move(expression_step));
        }
    }

    /// This is the filter for the individual source table, that's why filtering has to be done before all structure adaptations.
    if (row_policy_data_opt && !child.applies_row_policy)
        row_policy_data_opt->addFilterTransform(child.plan, local_context);

    /** A column that the child reads only for its `ALIAS` columns or its row policy (`a.size0` of its `Array` column `a`)
      * may have the name of a column of the `Merge` table that the child resolves to a subcolumn of another column
      * (`a.size0` next to the columns `a` of the `Merge` table, see `childResolvesSubcolumnToAnotherColumn`). It is not
      * that column, which is filled from its default below.
      */
    if (!aliases.empty() || row_policy_data_opt)
    {
        const auto child_columns = snapshot->getAllColumnsDescription();
        auto current_header_ptr = child.plan.getCurrentHeader();
        NameSet columns_to_drop;
        for (const auto & column : *current_header_ptr)
            if (header.has(column.name) && childResolvesSubcolumnToAnotherColumn(column.name, child_columns, merge_columns))
                columns_to_drop.insert(column.name);

        if (!columns_to_drop.empty())
        {
            ActionsDAG drop_columns_dag(current_header_ptr->getColumnsWithTypeAndName());
            std::erase_if(drop_columns_dag.getOutputs(), [&](const auto * output) { return columns_to_drop.contains(output->result_name); });
            auto drop_columns_step = std::make_unique<ExpressionStep>(current_header_ptr, std::move(drop_columns_dag));
            drop_columns_step->setStepDescription("Remove the columns read for the child that the Merge table resolves otherwise");
            child.plan.addStep(std::move(drop_columns_step));
        }
    }

    /// Everything that reads the child's own columns has run by now, so the Merge-level
    /// `_database`/`_table` virtual columns can take over a child column of the same name.
    addVirtualColumns(child, common_processed_stage, storage_with_lock);

    /** Output headers may differ from what StorageMerge expects in some cases.
      * When the child table engine produces a query plan for the stage after FetchColumns,
      * execution names in the output header may be different.
      * The same happens with StorageDistributed, even in the case of FetchColumns.
      */

    /** A child that computes the whole query can return fewer columns than expected: its `ActionsDAG`
      * deduplicates projection items that expand to the same expression, and `Distributed` inlines the
      * `ALIAS` columns of the child table before sending the query, so `b UInt64 ALIAS a` selected next
      * to `a` becomes one column. The names of the collapsed columns are gone from the child's header,
      * and the reconciliation below matches by name or by position, neither of which can rebuild them -
      * `addMissingDefaults` would then fill them with the default value of the type.
      * Fan the collapsed columns back out first, the same way a direct read of such a child does
      * (see `buildShardCollapseFanOut`, used by the planner for a `Distributed` table read).
      */
    if (child.plan.getCurrentHeader()->columns() < header.columns())
    {
        /// The translation between an `ALIAS` column's own name and its inlined expression is read from
        /// the outer query tree and its planner context: those are what the expected `header` is named
        /// after, and the child's derived planner context holds no column identifiers of its own.
        if (auto fan_out_actions_dag = buildShardCollapseFanOut(
                outer_query_info.query_tree, outer_query_info.planner_context, *child.plan.getCurrentHeader(), header))
        {
            auto fan_out_step = std::make_unique<ExpressionStep>(child.plan.getCurrentHeader(), std::move(*fan_out_actions_dag));
            fan_out_step->setStepDescription("Reconstruct deduplicated duplicate-ALIAS columns");
            child.plan.addStep(std::move(fan_out_step));
        }
    }

    /** A subcolumn of a column whose type differs between this child and the `Merge` table was
      * replaced by the whole column in the child's read list (see `getColumnToReadInsteadOfSubcolumn`),
      * because the child's type does not have that subcolumn. Cast the column to the `Merge` type
      * and extract the subcolumn from the result, so the stream carries the column the query asked
      * for. The cast is what makes the subcolumn exist: `seed Nullable(UInt8)` has no `UInt8`
      * subcolumn, `seed Variant(String, UInt8)` does.
      */
    {
        auto child_header_ptr = child.plan.getCurrentHeader();
        const auto & child_header = *child_header_ptr;

        ActionsDAG extract_subcolumns_dag(child_header.getColumnsWithTypeAndName());
        std::unordered_map<String, const ActionsDAG::Node *> converted_columns;
        ActionsDAG::NodeRawConstPtrs extracted_subcolumns;
        NameSet columns_to_drop;

        /// Above `FetchColumns` the header is named by column identifiers, `table_alias.column`, at `FetchColumns` by storage names.
        const TableExpressionData * outer_table_expression_data = processed_stage != QueryProcessingStage::FetchColumns
                && outer_query_info.planner_context && outer_query_info.table_expression
            ? outer_query_info.planner_context->getTableExpressionDataOrNull(outer_query_info.table_expression)
            : nullptr;
        const String outer_alias = outer_query_info.table_expression ? outer_query_info.table_expression->getAlias() : String{};

        for (const auto & required_column : header)
        {
            /// See `getColumnToReadInsteadOfSubcolumn`: the child either produces the name already,
            /// or it is a column of its own that the child does not have - and gets a default below.
            if (child_header.has(required_column.name))
                continue;

            /// A child that cannot read subcolumns returned the whole column (see `createChildrenPlans`).
            if (!snapshot->storage.supportsSubcolumns())
            {
                auto child_column = snapshot->tryGetColumn(
                    GetColumnsOptions(GetColumnsOptions::All).withSubcolumns().withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All),
                    required_column.name);
                if (child_column && child_column->isSubcolumn() && child_header.has(child_column->getNameInStorage())
                    && !childResolvesSubcolumnToAnotherColumn(required_column.name, snapshot->getAllColumnsDescription(), merge_columns))
                {
                    /// Extracted with the child's type; the converting actions below cast it to the `Merge` type.
                    const String parent_name = child_column->getNameInStorage();
                    const String subcolumn_name = child_column->getSubcolumnName();
                    auto subcolumn_name_type = make_intrusive<DataTypeString>();
                    auto subcolumn_name_column = subcolumn_name_type->createColumnConst(0, subcolumn_name);
                    const auto & subcolumn_name_node = extract_subcolumns_dag.addColumn(
                        std::move(subcolumn_name_column), std::move(subcolumn_name_type), "'" + subcolumn_name + "'");
                    const auto & get_subcolumn_node = extract_subcolumns_dag.addFunction(
                        FunctionFactory::instance().get("getSubcolumn", local_context),
                        {&extract_subcolumns_dag.findInOutputs(parent_name), &subcolumn_name_node}, {});
                    extracted_subcolumns.push_back(&extract_subcolumns_dag.addAlias(get_subcolumn_node, required_column.name));
                    if (!header.has(parent_name))
                        columns_to_drop.insert(parent_name);
                    continue;
                }
            }

            const String * merge_name
                = outer_table_expression_data ? outer_table_expression_data->getColumnNameOrNull(required_column.name) : nullptr;
            const String & required_name = merge_name ? *merge_name : required_column.name;
            if (hasReadableColumn(merge_columns, required_name))
                continue;

            for (const auto & [name_in_storage, subcolumn_name] : getMergeColumnAndSubcolumnPairs(required_name, merge_columns))
            {
                /// The parent under the header's name; a child that renumbered its table qualifiers has no such column.
                const String parent_name = merge_name && !outer_alias.empty()
                    ? backQuoteIfNeed(outer_alias) + "." + backQuoteIfNeed(name_in_storage)
                    : name_in_storage;
                if (!child_header.has(parent_name))
                    continue;

                auto merge_column = merge_columns.tryGetColumn(GetColumnsOptions::AllPhysicalAndAliases, name_in_storage);
                if (!merge_column || !merge_column->type->tryGetSubcolumnType(subcolumn_name))
                    continue;

                auto [it, inserted] = converted_columns.emplace(parent_name, nullptr);
                if (inserted)
                    it->second = &addCastWithTupleElementsByPosition(
                        extract_subcolumns_dag, extract_subcolumns_dag.findInOutputs(parent_name), merge_column->type, local_context);

                auto subcolumn_name_type = make_intrusive<DataTypeString>();
                auto subcolumn_name_column = subcolumn_name_type->createColumnConst(0, subcolumn_name);
                const auto & subcolumn_name_node = extract_subcolumns_dag.addColumn(
                    std::move(subcolumn_name_column), std::move(subcolumn_name_type), "'" + subcolumn_name + "'");

                const auto & get_subcolumn_node = extract_subcolumns_dag.addFunction(
                    FunctionFactory::instance().get("getSubcolumn", local_context), {it->second, &subcolumn_name_node}, {});

                extracted_subcolumns.push_back(&extract_subcolumns_dag.addAlias(get_subcolumn_node, required_column.name));

                /// The column itself is not in the result unless the query asked for it too.
                if (!header.has(parent_name))
                    columns_to_drop.insert(parent_name);

                break;
            }
        }

        if (!extracted_subcolumns.empty())
        {
            auto & outputs = extract_subcolumns_dag.getOutputs();
            std::erase_if(outputs, [&](const auto * output) { return columns_to_drop.contains(output->result_name); });
            outputs.insert(outputs.end(), extracted_subcolumns.begin(), extracted_subcolumns.end());

            auto extract_subcolumns_step = std::make_unique<ExpressionStep>(child_header_ptr, std::move(extract_subcolumns_dag));
            extract_subcolumns_step->setStepDescription("Extract subcolumns of the columns converted to the Merge table types");
            child.plan.addStep(std::move(extract_subcolumns_step));
        }
    }

    /** Convert types of columns according to the resulting Merge table.
      * And convert column names to the expected ones.
       */
    ColumnsWithTypeAndName current_step_columns = child.plan.getCurrentHeader()->getColumnsWithTypeAndName();
    ColumnsWithTypeAndName converted_columns;
    size_t size = current_step_columns.size();
    converted_columns.reserve(current_step_columns.size());
    auto materializeIfSourceIsNotConst = [](const ColumnWithTypeAndName & expected, const ColumnWithTypeAndName & source)
    {
        if (expected.column && isColumnConst(*expected.column) && (!source.column || !isColumnConst(*source.column)))
        {
            ColumnWithTypeAndName materialized = expected;
            materialized.column = expected.column->convertToFullColumnIfConst();
            return materialized;
        }
        return expected;
    };

    String smallest_column_name;
    if (is_smallest_column_requested)
        smallest_column_name = getSmallestColumnToRead(snapshot, local_context).name;

    /// A child read at `FetchColumns` through a substitute has none of the requested columns, so a column of
    /// it that is not in the common header is the substitute, even under another name: a `Distributed` child
    /// names it by its column identifier (`__table1.y`). It must not be matched by position to a column of
    /// the common header, which the child does not have and which is filled with the default value instead.
    const bool child_has_no_requested_columns = is_smallest_column_requested && common_processed_stage == QueryProcessingStage::FetchColumns;

    /// A column the child reads only for itself (its row policy or ALIAS columns) makes this a by-name read.
    const NameSet column_names_read_set(column_names_read.begin(), column_names_read.end());
    const bool has_columns_read_only_for_child = std::ranges::any_of(current_step_columns, [&](const auto & column)
        { return !header.has(column.name) && column_names_read_set.contains(column.name); });

    for (size_t i = 0; i < size; ++i)
    {
        const auto & source_elem = current_step_columns[i];
        if (header.has(source_elem.name))
        {
            converted_columns.push_back(materializeIfSourceIsNotConst(header.getByName(source_elem.name), source_elem));
        }
        else if (child_has_no_requested_columns || (is_smallest_column_requested && smallest_column_name == source_elem.name))
        {
            /// This column is unneeded in the result.
            converted_columns.push_back(source_elem);
        }
        else if (!has_columns_read_only_for_child && header.columns() == current_step_columns.size())
        {
            /// Virtual columns and columns read from Distributed tables (having different name but matched by position).
            converted_columns.push_back(materializeIfSourceIsNotConst(header.getByPosition(i), source_elem));
        }
        else
        {
            /// Matching by name, but some columns are unneeded.
            converted_columns.push_back(source_elem);
        }
    }

    {
        ActionsDAG tuple_elements_dag(current_step_columns);
        auto & outputs = tuple_elements_dag.getOutputs();
        bool has_tuple_elements_by_position = false;
        for (size_t i = 0; i < size; ++i)
        {
            if (!nameTupleElementsByPosition(current_step_columns[i].type, converted_columns[i].type))
                continue;

            const auto & cast_node = addCastWithTupleElementsByPosition(tuple_elements_dag, *outputs[i], converted_columns[i].type, local_context);
            outputs[i] = &tuple_elements_dag.addAlias(cast_node, current_step_columns[i].name);
            has_tuple_elements_by_position = true;
        }

        if (has_tuple_elements_by_position)
        {
            auto tuple_elements_step = std::make_unique<ExpressionStep>(child.plan.getCurrentHeader(), std::move(tuple_elements_dag));
            tuple_elements_step->setStepDescription("Convert tuples with different numbers of elements to the Merge table types");
            child.plan.addStep(std::move(tuple_elements_step));
            current_step_columns = child.plan.getCurrentHeader()->getColumnsWithTypeAndName();
        }
    }

    auto convert_actions_dag = ActionsDAG::makeConvertingActions(
        current_step_columns,
        converted_columns,
        ActionsDAG::MatchColumnsMode::Position,
        local_context);

    auto expression_step = std::make_unique<ExpressionStep>(child.plan.getCurrentHeader(), std::move(convert_actions_dag));
    child.plan.addStep(std::move(expression_step));

    /// Add missing columns for the resulting Merge table.
    {
        bool inner_share_nested_offsets = true;
        if (const auto * merge_tree = dynamic_cast<const MergeTreeData *>(&snapshot->storage))
            inner_share_nested_offsets = (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

        /// A subcolumn of a column the child does not have is extracted from that column once it is filled.
        const auto & current_header = *child.plan.getCurrentHeader();
        NamesAndTypesList columns_to_fill;
        NameSet columns_to_fill_names;
        bool has_subcolumns_of_missing_columns = false;
        for (const auto & column : header)
        {
            NameAndTypePair column_to_fill(column.name, column.type);
            if (!current_header.has(column.name) && !hasReadableColumn(merge_columns, column.name))
            {
                auto merge_column = merge_columns.tryGetColumn(GetColumnsOptions(GetColumnsOptions::AllPhysicalAndAliases).withSubcolumns(), column.name);
                if (merge_column && merge_column->isSubcolumn() && !current_header.has(merge_column->getNameInStorage())
                    && isSubcolumnOfDefaultValue(*merge_column))
                {
                    column_to_fill = NameAndTypePair(merge_column->getNameInStorage(), merge_column->getTypeInStorage());
                    has_subcolumns_of_missing_columns = true;
                }
            }

            if (columns_to_fill_names.insert(column_to_fill.name).second)
                columns_to_fill.push_back(std::move(column_to_fill));
        }

        auto adding_missing_defaults_dag = addMissingDefaults(
            current_header,
            columns_to_fill,
            snapshot->getAllColumnsDescription(),
            local_context,
            false,
            inner_share_nested_offsets);

        if (has_subcolumns_of_missing_columns)
        {
            auto extract_subcolumns_dag = createSubcolumnsExtractionActions(
                Block(adding_missing_defaults_dag.getResultColumns()), header.getNames(), local_context, &merge_columns,
                /*with_ephemeral=*/ false);
            adding_missing_defaults_dag = ActionsDAG::merge(std::move(adding_missing_defaults_dag), std::move(extract_subcolumns_dag));
        }

        /// `columns_to_fill` has each name once, but the header repeats a column the query selects twice.
        adding_missing_defaults_dag.removeUnusedActions(header.getNames(), false);

        auto adding_missing_defaults_step = std::make_unique<ExpressionStep>(child.plan.getCurrentHeader(), std::move(adding_missing_defaults_dag));
        child.plan.addStep(std::move(adding_missing_defaults_step));
    }
}

const ReadFromMerge::StorageListWithLocks & ReadFromMerge::getSelectedTables()
{
    filterTablesAndCreateChildrenPlans();
    return selected_tables;
}

bool ReadFromMerge::canReadInOrder(const InputOrderInfo & order_info_, bool allow_shorter_read_key)
{
    filterTablesAndCreateChildrenPlans();

    auto table_it = selected_tables.begin();
    for (const auto & child_plan : *child_plans)
    {
        /// A distributed child plan returns its result through one exchange stream, which does not keep the order
        /// of the streams it gathers.
        if (child_plan.plan.staysDistributed())
            return false;

        const auto table_metadata = std::get<StoragePtr>(*table_it)->getInMemoryMetadataPtr(context, false);
        ++table_it;
        auto can_read = [&](ReadFromMergeTree & read_from_merge_tree)
        {
            if (order_info_.direction != 1 && !read_from_merge_tree.canReadInReverseOrder())
                return false;

            /// The prefix counts columns of each table's sorting key, while a child read may be sorted by another key (a projection's).
            const auto read_metadata = read_from_merge_tree.getStorageMetadata();
            const auto & read_key = read_metadata->getSortingKey();
            size_t prefix_size = order_info_.used_prefix_of_sorting_key_size;
            if (allow_shorter_read_key)
                prefix_size = std::min(prefix_size, read_key.column_names.size());
            return sortingKeysSharePrefix(read_key, table_metadata->getSortingKey(), prefix_size);
        };
        if (child_plan.plan.isInitialized()
            && !recursivelyApplyToReadingSteps(child_plan.plan.getRootNode(), can_read))
            return false;
    }

    return true;
}

void ReadFromMerge::resetChildPlans()
{
    chassert(!order_info);
    child_plans.reset();
    selected_tables.clear();
    expandable_reads.reset();
}

bool ReadFromMerge::requestReadingInOrder(InputOrderInfoPtr order_info_, size_t query_limit)
{
    filterTablesAndCreateChildrenPlans();

    /// Ask every reading step first: the loop below switches the children one by one.
    if (!canReadInOrder(*order_info_, /*allow_shorter_read_key=*/ true))
        return false;

    /// The same for the prefix: it is computed from the tables the `Merge` selected, but it is handed to every
    /// reading step of the child plans, and a step whose sorting key is shorter refuses it.
    const size_t prefix_size = order_info_->used_prefix_of_sorting_key_size;
    auto can_read_in_order_with_prefix = [prefix_size](ReadFromMergeTree & read_from_merge_tree)
    {
        return read_from_merge_tree.canReadInOrderWithPrefix(prefix_size);
    };

    for (const auto & child_plan : *child_plans)
        if (child_plan.plan.isInitialized()
            && !recursivelyApplyToReadingSteps(child_plan.plan.getRootNode(), can_read_in_order_with_prefix))
            return false;

    auto request_read_in_order = [order_info_, query_limit](ReadFromMergeTree & read_from_merge_tree)
    {
        return read_from_merge_tree.requestReadingInOrder(
            order_info_->used_prefix_of_sorting_key_size, order_info_->direction, order_info_->limit, query_limit);
    };

    bool ok = true;
    for (const auto & child_plan : *child_plans)
        if (child_plan.plan.isInitialized())
            ok &= recursivelyApplyToReadingSteps(child_plan.plan.getRootNode(), request_read_in_order);

    if (!ok)
        return false;

    order_info = order_info_;
    query_info.input_order_info = order_info;
    return true;
}

void ReadFromMerge::updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value)
{
    if (common_processed_stage != QueryProcessingStage::FetchColumns)
        throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
            "PREWHERE cannot be moved to the tables of {}, because they process the query themselves",
            storage_merge->getStorageID().getNameForLogs());

    /// The tables are read with the `PREWHERE` of this step, see `createChildrenPlans`.
    SourceStepWithFilter::updatePrewhereInfo(prewhere_info_value);
    common_header = output_header;
    resetChildPlans();
}

void ReadFromMerge::applyFilters(ActionDAGNodes added_filter_nodes)
{
    for (const auto & filter_info : pushed_down_filters)
        added_filter_nodes.nodes.push_back(&filter_info.actions.findInOutputs(filter_info.column_name));

    SourceStepWithFilter::applyFilters(added_filter_nodes);

    filterTablesAndCreateChildrenPlans();
}

QueryPlanRawPtrs ReadFromMerge::getChildPlans(bool /*for_explain*/)
{
    filterTablesAndCreateChildrenPlans();

    QueryPlanRawPtrs plans;
    for (auto & child_plan : *child_plans)
        if (child_plan.plan.isInitialized())
            plans.push_back(&child_plan.plan);

    return plans;
}

QueryPlanRawPtrs ReadFromMerge::getBuiltChildPlans()
{
    /// Deliberately does not call `filterTablesAndCreateChildrenPlans`: planning the children here
    /// would be work done only because someone looked at the plan.
    if (!child_plans)
        return {};

    QueryPlanRawPtrs plans;
    for (auto & child_plan : *child_plans)
        if (child_plan.plan.isInitialized())
            plans.push_back(&child_plan.plan);

    return plans;
}

std::vector<QueryPlan *> ReadFromMerge::getAllChildPlans()
{
    filterTablesAndCreateChildrenPlans();

    std::vector<QueryPlan *> plans;
    plans.reserve(child_plans->size());
    for (auto & child_plan : *child_plans)
        plans.push_back(child_plan.plan.isInitialized() ? &child_plan.plan : nullptr);

    return plans;
}

std::vector<StorageID> ReadFromMerge::computeExpandableReads(
    const std::function<bool(const ReadFromMergeTree &)> & can_ship_read)
{
    /// The parallel-replicas plan transformation only understands `ReadFromMergeTree` reads and unions of
    /// them. This step is opaque to it: the per-table subplans are built lazily and their pipelines - not
    /// their plans - are united in `initializePipeline`, so the underlying reads are invisible while the
    /// plan is transformed. `expandForParallelReplicas` unites the very same subplans at plan level instead,
    /// turning the `Merge` into exactly the shape the transformation already distributes: a union of
    /// `MergeTree` reads. This tells the caller whether that is possible, and which tables the union would
    /// read, without touching the plan - so that the decision to distribute can be taken before anything is
    /// rewritten.
    filterTablesAndCreateChildrenPlans();

    if (selected_tables.empty() || child_plans->empty())
        return {};

    /// Every child must be a `MergeTree` table read by a plain read step, and none of them may be `FINAL`.
    /// A child read through an interpreter (a `View`, a nested `Merge`) or a table of another engine has no
    /// marks to coordinate, and a `FINAL` read is incompatible with parallel reading; either way the child
    /// would be read in full by every replica and its rows duplicated. One such child disables the expansion
    /// for the whole `Merge`: keeping the plan-level union for the remaining children would split the
    /// `Merge` between two different reading mechanisms.
    ///
    /// The engine is checked on the table and not only on the shape of its plan, because the plan of a
    /// `View` over a single `MergeTree` table has the same shape. Such a child was planned with parallel
    /// replicas cleared from its context (see `createChildrenPlans`), so distributing its read would be
    /// rejected later anyway, leaving an expanded `Merge` that is read by a single replica after all.
    ///
    /// The last word on whether a read can be distributed belongs to the caller, whose `can_ship_read` says
    /// no for a table which is not replicated while `parallel_replicas_for_non_replicated_merge_tree` is off,
    /// and for the target of a refreshable materialized view.
    std::vector<StorageID> storage_ids;
    storage_ids.reserve(child_plans->size());

    /// `filterTablesAndCreateChildrenPlans` keeps the two aligned one to one, truncating the tables to the
    /// plans it managed to build; walk them together, and expand nothing should they ever disagree.
    chassert(selected_tables.size() == child_plans->size());

    auto table_it = selected_tables.begin();
    for (const auto & child : *child_plans)
    {
        if (table_it == selected_tables.end())
            return {};

        const auto & storage = std::get<1>(*table_it);
        ++table_it;

        if (!storage->isMergeTree() || !child.plan.isInitialized())
            return {};

        const auto * node = child.plan.getRootNode();

        /// A row policy with an `IN (subquery)` predicate roots the child plan at a set-creating step
        /// (`RowPolicyData::addFilterTransform`). Its sets are built by the initiator and a fragment
        /// referencing them cannot be shipped to the replicas yet - `planHasSubquerySet` in
        /// `applyParallelReplicas.cpp` keeps such plans local for the same reason - so this child keeps the
        /// whole `Merge` on a single replica, deliberately and not through the shape check below.
        if (node
            && (typeid_cast<const CreatingSetsStep *>(node->step.get()) || typeid_cast<const DelayedCreatingSetsStep *>(node->step.get())))
            return {};

        /// Descend the steps the child plan puts on top of the read - the converting expressions and the
        /// row policy filter of `convertAndFilterSourceStream`. Anything else means the child is not read
        /// by a plain read, whatever its leaf turns out to be.
        while (node && node->children.size() == 1
               && (typeid_cast<const ExpressionStep *>(node->step.get()) || typeid_cast<const FilterStep *>(node->step.get())))
            node = node->children.front();

        const auto * reading = node ? typeid_cast<const ReadFromMergeTree *>(node->step.get()) : nullptr;
        if (!reading || reading->isQueryWithFinal() || !can_ship_read(*reading))
            return {};

        storage_ids.push_back(reading->getMergeTreeData().getStorageID());
    }

    return storage_ids;
}

const std::vector<StorageID> & ReadFromMerge::getExpandableReads(
    const std::function<bool(const ReadFromMergeTree &)> & can_ship_read)
{
    if (!expandable_reads)
        expandable_reads.emplace(computeExpandableReads(can_ship_read));
    return *expandable_reads;
}

bool ReadFromMerge::mayBeExpandedForParallelReplicas(const std::function<bool(const ReadFromMergeTree &)> & can_ship_read)
{
    /// A `FINAL` read is never expanded (`getExpandableReads` rejects a `FINAL` child), and neither is any
    /// `Merge` read with `parallel_replicas_allow_merge_tables = 0` (`expandMergeReadsForParallelReplicas`).
    /// Otherwise the verdict is the one of `getExpandableReads`, but computed afresh and not cached: the
    /// child plans may still change before `applyParallelReplicas` asks (a filter pushed down later is
    /// added to them and they are optimized again), and that later answer must not be pinned by this one.
    const auto & settings = context->getSettingsRef();
    return settings[Setting::parallel_replicas_plan_based]
        && settings[Setting::parallel_replicas_allow_merge_tables]
        && !InterpreterSelectQuery::isQueryWithFinal(query_info)
        && !computeExpandableReads(can_ship_read).empty();
}

QueryPlan ReadFromMerge::expandForParallelReplicas()
{
    /// Precondition: `getExpandableReads` returned a value, so the child plans exist and every one of them
    /// is a plain `MergeTree` read this union may distribute.
    chassert(child_plans && !child_plans->empty());

    SharedHeaders input_headers;
    VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> plans;
    input_headers.reserve(child_plans->size());
    plans.reserve(child_plans->size());
    for (auto & child : *child_plans)
    {
        input_headers.push_back(child.plan.getCurrentHeader());
        plans.push_back(std::make_unique<QueryPlan>(std::move(child.plan)));
    }

    /// Narrowing is allowed, as it is for the `UNION ALL` this union stands for. `initializePipeline` does
    /// the same thing by hand (`pipeline.narrow`) because it unites pipelines, where the step's own machinery
    /// is out of reach; here the union step caps the number of simultaneously reading children itself, by
    /// `max_streams_for_union_step` and `max_streams_for_union_step_to_max_threads_ratio`. Of the three cases
    /// in which `initializePipeline` skips narrowing, two cannot happen for an expanded `Merge` - every child
    /// is a plain `MergeTree` read, so no child produces sorted streams or partial aggregation states - and
    /// reading in order is handled generically: `optimizeReadInOrder` and `applyOrder` call `disableNarrowing`
    /// on a union whose streams have to stay individually sorted.
    QueryPlan union_plan;
    union_plan.unitePlans(
        std::make_unique<UnionStep>(std::move(input_headers), /*max_threads_=*/ 0, /*allow_narrowing_=*/ true),
        std::move(plans));

    /// This step is destroyed once it is replaced by the union, so the tables it holds must be kept alive by
    /// the plan instead - the same holders `initializePipeline` attaches to the pipeline.
    QueryPlanResourceHolder resources;
    for (const auto & table : selected_tables)
    {
        resources.storage_holders.push_back(std::get<1>(table));
        resources.table_locks.push_back(std::get<2>(table));
    }
    union_plan.addResources(std::move(resources));

    return union_plan;
}

IStorage::ColumnSizeByName StorageMerge::getColumnSizes() const
{
    ColumnSizeByName column_sizes;

    forEachTable([&](const auto & table)
    {
        for (const auto & [name, size] : table->getColumnSizes())
            column_sizes[name].add(size);
    });

    return column_sizes;
}

IStorage::ColumnSizeByName StorageMerge::getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const
{
    ColumnSizeByName column_sizes;

    forEachTable([&](const auto & table)
    {
        for (const auto & [name, size] : table->getColumnSizes(columns, calculate_subcolumn_sizes))
            column_sizes[name].add(size);
    });

    return column_sizes;
}

NameSet StorageMerge::getUnreadableColumns(const ContextPtr & query_context) const
{
    NameSet unreadable;

    traverseVisibleTablesUntil(query_context, [&](const StoragePtr & table)
    {
        auto table_unreadable = table->getUnreadableColumns(query_context);
        unreadable.insert(table_unreadable.begin(), table_unreadable.end());
        /// Always continue to the next table.
        return false;
    });

    return unreadable;
}

std::optional<IStorage::ColumnSizeByName> StorageMerge::tryGetColumnSizes(const ContextPtr & query_context) const
{
    try
    {
        auto access = query_context->getAccess();
        ColumnSizeByName column_sizes;
        auto first_table_without_sizes = traverseVisibleTablesUntil(query_context, [&](const auto & table)
        {
            auto sizes = table->tryGetColumnSizes(query_context);
            if (!sizes)
                return true;
            auto id = table->getStorageID();
            bool show_all_columns = access->isGranted(AccessType::SHOW_COLUMNS, id.database_name, id.table_name);
            for (const auto & [name, size] : *sizes)
                if (show_all_columns || access->isGranted(AccessType::SHOW_COLUMNS, id.database_name, id.table_name, name))
                    column_sizes[name].add(size);
            return false;
        });
        if (first_table_without_sizes)
            return std::nullopt;
        return column_sizes;
    }
    catch (const Exception & e)
    {
        /// The column sizes are a best-effort introspection (`system.columns`). The source database
        /// may have been dropped (`UNKNOWN_DATABASE`), or it may be the internal database of temporary
        /// tables, which `getDatabaseIterator` refuses to enumerate (`DATABASE_ACCESS_DENIED`) - such a
        /// table can no longer be created, but a pre-existing definition still loads (`ATTACH`, backup
        /// `RESTORE`, replicated-database replay) and must not break `system.columns`.
        if (e.code() == ErrorCodes::UNKNOWN_DATABASE || e.code() == ErrorCodes::DATABASE_ACCESS_DENIED)
            return std::nullopt;
        throw;
    }
}


std::tuple<bool /* is_regexp */, ASTPtr> StorageMerge::evaluateDatabaseName(const ASTPtr & node, ContextPtr context_)
{
    if (const auto * func = node->as<ASTFunction>(); func && func->name == "REGEXP")
    {
        if (func->arguments->children.size() != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "REGEXP in Merge ENGINE takes only one argument");

        auto * literal = func->arguments->children[0]->as<ASTLiteral>();
        if (!literal || literal->value.getType() != Field::Types::Which::String || literal->value.safeGet<String>().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument for REGEXP in Merge ENGINE should be a non empty String Literal");

        return {true, func->arguments->children[0]};
    }

    auto ast = evaluateConstantExpressionForDatabaseName(node, context_);
    return {false, ast};
}

bool StorageMerge::supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr ctx) const
{
    /// Here we actually need storage snapshot of all nested tables.
    /// But to avoid complexity pass nullptr to make more lightweight check in MergeTreeData.
    /// A child's row policy is only applied when its rows are actually read, so counting one from
    /// metadata would return rows the policy hides.
    auto access = ctx->getAccess();
    return traverseVisibleTablesUntil(ctx, [&](const auto & table)
    {
        /// Like a direct `SELECT count()`, counting a child needs `SELECT` on at least one of its columns.
        auto id = table->getStorageID();
        bool has_select_access = access->isGranted(AccessType::SELECT, id.database_name);
        if (!has_select_access)
        {
            const auto metadata = table->getInMemoryMetadataPtr(ctx, false);
            has_select_access = !getColumnsSelectableByTrivialQuery(table, id, metadata->getColumns(), ctx).empty();
        }

        return !has_select_access || !table->supportsTrivialCountOptimization(nullptr, ctx) || getEffectiveRowPolicyFilter(*table, ctx);
    }) == nullptr;
}

std::optional<UInt64> StorageMerge::totalRows(ContextPtr query_context) const
{
    return totalRowsOrBytes(query_context, [&](const auto & table) { return table->totalRows(query_context); });
}

std::optional<UInt64> StorageMerge::totalBytes(ContextPtr query_context) const
{
    return totalRowsOrBytes(query_context, [&](const auto & table) { return table->totalBytes(query_context); });
}

template <typename F>
std::optional<UInt64> StorageMerge::totalRowsOrBytes(const ContextPtr & query_context, F && func) const
{
    UInt64 total_rows_or_bytes = 0;
    auto first_table = traverseVisibleTablesUntil(query_context, [&](const auto & table)
    {
        if (auto rows_or_bytes = func(table))
        {
            total_rows_or_bytes += *rows_or_bytes;
            return false;
        }
        return true;
    });

    return first_table ? std::nullopt : std::make_optional(total_rows_or_bytes);
}

void registerStorageMerge(StorageFactory & factory);
void registerStorageMerge(StorageFactory & factory)
{
    factory.registerStorage("Merge", [](const StorageFactory::Arguments & args)
    {
        /** In query, the name of database is specified as table engine argument which contains source tables,
          *  as well as regex for source-table names.
          */

        ASTs & engine_args = args.engine_args;

        if (engine_args.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Storage Merge requires exactly 2 parameters - name "
                            "of source database and regexp for table names.");

        auto [is_regexp, database_ast] = StorageMerge::evaluateDatabaseName(engine_args[0], args.getLocalContext());

        if (!is_regexp)
            engine_args[0] = database_ast;

        String source_database_name_or_regexp = checkAndGetLiteralArgument<String>(database_ast, "database_name");

        /// With an explicit column list, `CREATE` (or a full-definition `ATTACH`, which is CREATE-like user input)
        /// does not need schema inference and would not read the source tables, so the unusable table definition
        /// would be stored; deny it right away, the same way as reading does, see `DatabaseNameOrRegexp::getDatabaseIterator`.
        /// Only fresh user-supplied definitions (including a backup `RESTORE`) are denied. Loads of previously stored
        /// metadata (server startup, short-syntax `ATTACH`) and replays of definitions that already exist elsewhere
        /// (`SECONDARY_CREATE`: replicated-database DDL replay) stay loadable, so a table created before this check
        /// existed can still be materialized on a new replica. Reading from such a table is denied anyway.
        bool fresh_user_definition = isFreshDefinition(args.mode);
        if (!is_regexp && source_database_name_or_regexp == DatabaseCatalog::TEMPORARY_DATABASE
            && fresh_user_definition)
            throw Exception(
                ErrorCodes::DATABASE_ACCESS_DENIED, "Direct access to `{}` database is not allowed", DatabaseCatalog::TEMPORARY_DATABASE);

        engine_args[1] = evaluateConstantExpressionAsLiteral(engine_args[1], args.getLocalContext());
        String table_name_regexp = checkAndGetLiteralArgument<String>(engine_args[1], "table_name_regexp");

        ColumnsDescription columns = args.columns;
        if (columns.empty())
        {
            columns = StorageMerge::getColumnsDescriptionFromSourceTables(
                args.getLocalContext(), source_database_name_or_regexp, is_regexp, table_name_regexp,
                args.getLocalContext()->getSettingsRef()[Setting::merge_table_max_tables_to_look_for_schema_inference]);
            if (columns.empty())
                throw Exception(ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                    "There are no tables satisfied provided regexp, you must specify table structure manually");
            columns = columns.cloneNamesTypesAndDefaults();
        }

        return std::make_shared<StorageMerge>(
            args.table_id, columns, args.comment, source_database_name_or_regexp, is_regexp, table_name_regexp, args.getLocalContext());
    },
    SecretArgumentsSpec{},
    {
        .supports_schema_inference = true,
        .stores_no_table_data = true,
        .supports_quantized_codec = true,
    },
    Documentation{
        .description = R"DOCS_MD(
The `Merge` engine (not to be confused with `MergeTree`) does not store data itself, but allows reading from any number of other tables simultaneously.

Reading is automatically parallelized. Writing to a table is not supported. When reading, the indexes of tables that are actually being read are used, if they exist.

## Creating a table {#creating-a-table}

```sql
CREATE TABLE ... Engine=Merge(db_name, tables_regexp)
```

## Engine parameters {#engine-parameters}

### `db_name` {#db_name}

`db_name` — Possible values:
    - database name,
    - constant expression that returns a string with a database name, for example, `currentDatabase()`,
    - `REGEXP(expression)`, where `expression` is a regular expression to match the DB names.

### `tables_regexp` {#tables_regexp}

`tables_regexp` — A regular expression to match the table names in the specified DB or DBs.

Regular expressions — [re2](https://github.com/google/re2) (supports a subset of PCRE), case-sensitive.
See the notes about escaping symbols in regular expressions in the "match" section.

## Usage {#usage}

When selecting tables to read, the `Merge` table itself is not selected, even if it matches the regex. This is to avoid loops.
It is possible to create two `Merge` tables that will endlessly try to read each others' data, but this is not a good idea.

The typical way to use the `Merge` engine is for working with a large number of `TinyLog` tables as if with a single table.

## Access rights {#access-rights}

Reading from a `Merge` table requires the [`SELECT`](/reference/statements/grant#select) privilege on the `Merge` table and, on each underlying table that is read, on the columns that the query reads.

Data is read only from the matched tables that the current user can see, that is, has the [`SHOW TABLES`](/reference/statements/grant#show) privilege on. Any privilege on a table implies `SHOW TABLES` on it. A matched table that the user cannot see is skipped without an error or a warning. A matched table that the user can see but has no `SELECT` privilege on makes the query fail with `ACCESS_DENIED`.

When a `Merge` table is created without a column list, its structure is derived only from the matched tables that the user who creates it can see, and the user needs the [`SHOW COLUMNS`](/reference/statements/grant#show) privilege on the tables it is derived from.

To read all matched tables, grant the `SELECT` privilege on each of them. To make a query fail instead of skipping a matched table that the user has no `SELECT` privilege on, grant the `SHOW TABLES` privilege on that table.

## Examples {#examples}

**Example 1**

Consider two databases `ABC_corporate_site` and `ABC_store`. The `all_visitors` table will contain IDs from the tables `visitors` in both databases.

```sql
CREATE TABLE all_visitors (id UInt32) ENGINE=Merge(REGEXP('ABC_*'), 'visitors');
```

**Example 2**

Let's say you have an old table `WatchLog_old` and decided to change partitioning without moving data to a new table `WatchLog_new`, and you need to see data from both tables.

```sql
CREATE TABLE WatchLog_old(
    date Date,
    UserId Int64,
    EventType String,
    Cnt UInt64
)
ENGINE=MergeTree
ORDER BY (date, UserId, EventType);

INSERT INTO WatchLog_old VALUES ('2018-01-01', 1, 'hit', 3);

CREATE TABLE WatchLog_new(
    date Date,
    UserId Int64,
    EventType String,
    Cnt UInt64
)
ENGINE=MergeTree
PARTITION BY date
ORDER BY (UserId, EventType)
SETTINGS index_granularity=8192;

INSERT INTO WatchLog_new VALUES ('2018-01-02', 2, 'hit', 3);

CREATE TABLE WatchLog AS WatchLog_old ENGINE=Merge(currentDatabase(), '^WatchLog');

SELECT * FROM WatchLog;
```

```text
┌───────date─┬─UserId─┬─EventType─┬─Cnt─┐
│ 2018-01-01 │      1 │ hit       │   3 │
└────────────┴────────┴───────────┴─────┘
┌───────date─┬─UserId─┬─EventType─┬─Cnt─┐
│ 2018-01-02 │      2 │ hit       │   3 │
└────────────┴────────┴───────────┴─────┘
```

## Virtual columns {#virtual-columns}

- `_table` — The name of the table the `Merge` table read the row from, i.e. one of the tables matched by `tables_regexp`. Type: [String](/reference/data-types/string).

    If you filter on `_table`, (for example `WHERE _table='xyz'`) only tables which satisfy the filter condition are read.

    When the matched table reads its data through another table (`Distributed`, `Merge`, `Buffer`, `Alias`), `_table` still contains the matched table's name, not the name of the underlying table, so such tables are pruned by the filter on `_table` the same way as any other matched table.

- `_database` — Contains the name of the database the matched table belongs to. Type: [String](/reference/data-types/string).

**See Also**

- [Virtual columns](/reference/engines/table-engines/index#table_engines-virtual_columns)
- [merge](/reference/functions/table-functions/merge) table function
)DOCS_MD",
        .syntax = "ENGINE = Merge(db_name, tables_regexp)",
        .related = {"Distributed"}});
}

}
