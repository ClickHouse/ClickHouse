#include <algorithm>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Identifier.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>

#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>

#include <Interpreters/MaterializedCTE.h>
#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageProxy.h>
#include <Storages/MaterializedView/RefreshSet.h>
#include <Storages/MaterializedView/RefreshTask.h>

#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/TableNameHints.h>

#include <Analyzer/Utils.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>

#include <Analyzer/Resolve/CaseInsensitiveResolution.h>
#include <Analyzer/Resolve/IdentifierResolver.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/ReplaceColumnsVisitor.h>
#include <Analyzer/Resolve/TypoCorrection.h>

#include <Core/Settings.h>
#include <fmt/ranges.h>
#include "config.h"
#if CLICKHOUSE_CLOUD
#include <Access/AccessControl.h>
#include <Interpreters/SharedSystemDatabase.h>
#endif
#include <Core/Joins.h>
#include <base/scope_guard.h>
#include <functional>
#include <ranges>
#include <Databases/IDatabase.h>


namespace DB
{
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool single_join_prefer_left_table;
    extern const SettingsBool joined_subquery_requires_alias;
    extern const SettingsBool analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested;
    extern const SettingsBool analyzer_compatibility_prefer_alias_over_subcolumn;
    extern const SettingsBool analyzer_alias_hides_table_name;
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsBool enable_table_namespaces;
    extern const SettingsBool prefer_column_name_to_alias;
    extern const SettingsBool semi_join_include_columns_from_both_sides;
    extern const SettingsBool anti_join_include_columns_from_both_sides;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_IDENTIFIER;
    extern const int AMBIGUOUS_IDENTIFIER;
    extern const int ALIAS_REQUIRED;
    extern const int INVALID_IDENTIFIER;
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_TABLE;
    extern const int TABLE_UUID_MISMATCH;
    extern const int SEMI_ANTI_JOIN_COLUMN_ACCESS_DENIED;
    extern const int QUERY_NOT_ALLOWED;
}

QueryTreeNodePtr IdentifierResolver::convertJoinedColumnTypeToNullIfNeeded(
    const QueryTreeNodePtr & resolved_identifier,
    DataTypePtr result_type,
    const JoinKind & join_kind,
    std::optional<JoinTableSide> resolved_side,
    IdentifierResolveScope & scope)
{
    bool need_nullable = scope.join_use_nulls
        && JoinCommon::canBecomeNullable(resolved_identifier->getResultType())
        && (isFull(join_kind)
            || (isLeft(join_kind) && resolved_side == JoinTableSide::Right)
            || (isRight(join_kind) && resolved_side == JoinTableSide::Left));

    if (resolved_identifier->getNodeType() == QueryTreeNodeType::FUNCTION)
    {
        if (!need_nullable)
            return resolved_identifier;

        /// For function nodes (e.g., `getSubcolumn` wrapping a column from a storage
        /// that doesn't support direct subcolumn access), we need to wrap inner column
        /// arguments in Nullable and re-resolve the function to get the correct result type.
        auto function_clone = resolved_identifier->clone();
        auto & function_node = function_clone->as<FunctionNode &>();
        auto & arguments = function_node.getArguments().getNodes();

        bool any_changed = false;
        for (auto & arg : arguments)
        {
            if (arg->getNodeType() == QueryTreeNodeType::COLUMN)
            {
                auto nullable_arg = convertJoinedColumnTypeToNullIfNeeded(
                    arg, arg->getResultType(), join_kind, resolved_side, scope);
                if (nullable_arg && !nullable_arg->isEqual(*arg))
                {
                    arg = nullable_arg;
                    any_changed = true;
                }
            }
        }

        if (any_changed)
        {
            auto function_resolver = FunctionFactory::instance().tryGet(function_node.getFunctionName(), scope.context);
            if (function_resolver)
                function_node.resolveAsFunction(function_resolver->build(function_node.getArgumentColumns()));
        }

        return function_clone;
    }

    if (resolved_identifier->getNodeType() != QueryTreeNodeType::COLUMN)
        return resolved_identifier;

    if (need_nullable)
        result_type = makeNullableOrLowCardinalityNullable(result_type);

    if (result_type)
    {
        auto nullable_resolved_identifier = resolved_identifier->clone();
        auto & resolved_column = nullable_resolved_identifier->as<ColumnNode &>();
        resolved_column.setColumnType(result_type);
        if (resolved_column.hasExpression())
        {
            auto & resolved_expression = resolved_column.getExpression();
            if (!resolved_expression->getResultType()->equals(*result_type))
                resolved_expression = buildCastFunction(resolved_expression, result_type, scope.context, true);
        }
        if (!nullable_resolved_identifier->isEqual(*resolved_identifier))
            scope.join_columns_with_changed_types[nullable_resolved_identifier] = resolved_identifier;
        return nullable_resolved_identifier;
    }
    return nullptr;
}

static FunctionNodePtr wrapExpressionNodeInFunctionWithSecondConstantStringArgument(
    QueryTreeNodePtr expression,
    std::string function_name,
    std::string second_argument,
    const ContextPtr & context)
{
    auto function_node = std::make_shared<FunctionNode>(std::move(function_name));

    auto constant_node_type = make_intrusive<DataTypeString>();
    auto constant_value = ConstantValue{second_argument, std::move(constant_node_type)};

    ColumnsWithTypeAndName argument_columns;
    argument_columns.push_back({nullptr, expression->getResultType(), {}});
    argument_columns.push_back({constant_value.getColumn(), constant_value.getType(), {}});

    auto function = FunctionFactory::instance().tryGet(function_node->getFunctionName(), context);
    auto function_base = function->build(argument_columns);

    auto constant_node = std::make_shared<ConstantNode>(std::move(constant_value));

    auto & get_subcolumn_function_arguments_nodes = function_node->getArguments().getNodes();

    get_subcolumn_function_arguments_nodes.reserve(2);
    get_subcolumn_function_arguments_nodes.push_back(std::move(expression));
    get_subcolumn_function_arguments_nodes.push_back(std::move(constant_node));

    function_node->resolveAsFunction(std::move(function_base));
    return function_node;
}

static FunctionNodePtr wrapExpressionNodeInSubcolumn(QueryTreeNodePtr expression, std::string subcolumn_name, const ContextPtr & context)
{
    return wrapExpressionNodeInFunctionWithSecondConstantStringArgument(expression, "getSubcolumn", std::move(subcolumn_name), context);
}

static FunctionNodePtr wrapExpressionNodeInTupleElement(QueryTreeNodePtr expression, std::string subcolumn_name, const ContextPtr & context)
{
    return wrapExpressionNodeInFunctionWithSecondConstantStringArgument(expression, "tupleElement", std::move(subcolumn_name), context);
}

QueryTreeNodePtr IdentifierResolver::tryResolveIdentifierAsNestedPrefix(
    const Identifier & identifier,
    const AnalysisTableExpressionData & table_expression_data,
    const ContextPtr & context)
{
    QueryTreeNodes nested_column_nodes;
    DataTypes nested_types;
    Array nested_names_array;

    bool allow_compound = context->getSettingsRef()[Setting::analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested];

    const bool lower_case_column_keys = table_expression_data.lower_case_column_keys;

    for (const auto & [column_name, column_name_type] : table_expression_data.column_names_and_types)
    {
        if (table_expression_data.subcolumn_names.contains(column_name))
            continue;

        Identifier column_identifier(column_name);
        IdentifierView suffix(column_identifier);
        size_t prefix_size = identifier.getPartsSize();

        for (const auto & part : identifier.getParts())
        {
            if (suffix.empty())
                break;

            /// With lower-cased keys the identifier is lower-cased, and the name of the column is not.
            if (part != suffix.front() && !(lower_case_column_keys && equalsCaseInsensitive(part, suffix.front())))
                break;

            suffix.popFirst();
        }

        if (suffix.empty() || prefix_size + suffix.getPartsSize() != column_identifier.getPartsSize())
            continue;

        /// Ignore compound identifiers because of the compatibility setting.
        if (!allow_compound && suffix.getPartsSize() > 1)
            continue;

        /// FIXME: we can resulve an identifier with a few components as well, e.g.
        /// for `x.b.first Array(Array(String))` and `x.b.second Array(Array(String))`
        /// identifier `x.b` can be resolved into `Array(Nested(first String), second String))`.
        /// But for now, nested functions does not support the inner nesting.
        /// So, we will get the incorrect result `Nested(first Array(String)), second Array(String))`.
        if (prefix_size != 1)
            continue;

        DataTypePtr column_type = column_name_type;

        for (size_t i = 0; i < prefix_size; ++i)
        {
            const auto * column_type_array = typeid_cast<const DataTypeArray *>(column_type.get());
            if (column_type_array)
                column_type = column_type_array->getNestedType();
            else
                column_type = nullptr;
        }

        if (!column_type)
            continue;

        auto column_node = table_expression_data.tryGetColumnNodeByRealName(column_name);
        if (!column_node)
            continue;

        nested_column_nodes.push_back(std::move(column_node));
        nested_types.push_back(column_type);
        nested_names_array.push_back(suffix.getFullName());
    }

    if (nested_types.empty())
        return nullptr;

    auto nested_function_node = std::make_shared<FunctionNode>("nested");
    auto & nested_function_node_arguments = nested_function_node->getArguments().getNodes();

    auto nested_function_names_array_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
    auto nested_function_names_constant_node = std::make_shared<ConstantNode>(std::move(nested_names_array),
        std::move(nested_function_names_array_type));
    nested_function_node_arguments.push_back(std::move(nested_function_names_constant_node));
    nested_function_node_arguments.insert(nested_function_node_arguments.end(),
        nested_column_nodes.begin(),
        nested_column_nodes.end());

    auto nested_function = FunctionFactory::instance().get(nested_function_node->getFunctionName(), context);
    nested_function_node->resolveAsFunction(nested_function->build(nested_function_node->getArgumentColumns()));

    return nested_function_node;
}

/// Resolve identifier functions implementation

/// `a.b` is also read as table `a.b` of the current database only if that database has table namespaces.
/// `system` always names the system database. The reading is also skipped when the context does not allow it
/// (stored definitions).
static bool canBeTablePathInCurrentDatabase(const Identifier & table_identifier, const ContextPtr & context)
{
    if (!context->isCompoundTableIdentifierQualificationAllowed())
        return false;

    if (table_identifier[0] == DatabaseCatalog::SYSTEM_DATABASE)
        return false;

    const String current_database = context->getCurrentDatabase();
    if (current_database.empty())
        return false;

    auto database = DatabaseCatalog::instance().tryGetDatabase(current_database);
    return database && database->isDatalakeCatalog();
}

/// Temporary tables of the current session are always accessible.
static bool isTableMetadataVisible(const TableNode & table_node, const ContextPtr & context)
{
    return !table_node.getTemporaryTableName().empty()
        || IdentifierResolver::hasAccessToTableMetadata(
            table_node.getStorage(), table_node.getStorageID(), table_node.getStorageSnapshot(), context);
}

/// Try resolve table identifier from database catalog
std::shared_ptr<TableNode> IdentifierResolver::tryResolveTableIdentifier(
    const Identifier & table_identifier,
    const ContextPtr & context,
    bool allow_compound_table_identifier_qualification,
    bool allow_case_insensitive_fallback,
    const StoragePtr & replaced_storage)
{
    const bool allow_table_namespaces = context->getSettingsRef()[Setting::enable_table_namespaces];
    size_t parts_size = table_identifier.getPartsSize();
    if (parts_size < 1
        || (parts_size > 2 && !allow_table_namespaces))
        throw Exception(ErrorCodes::INVALID_IDENTIFIER,
            "Expected table identifier to contain 1 or 2 parts. Actual '{}'",
            table_identifier.getFullName());

    std::shared_ptr<TableNode> result;
    /// Real names of the database, if it is not found as written.
    VectorWithMemoryTracking<String> database_names;
    if (!table_identifier.isCompound())
    {
        result = tryResolveTableIdentifier("", table_identifier[0], context, replaced_storage);
    }
    else if (!allow_table_namespaces)
    {
        /// The lookup as written throws `UNKNOWN_DATABASE` for a database that exists only in another case.
        if (allow_case_insensitive_fallback && !DatabaseCatalog::instance().isDatabaseExist(table_identifier[0]))
            database_names = DatabaseCatalog::instance().getDatabaseNamesCaseInsensitive(table_identifier[0]);
        if (database_names.empty())
            result = tryResolveTableIdentifier(table_identifier[0], table_identifier[1], context, replaced_storage);
    }
    else
    {
        std::shared_ptr<TableNode> current_database_result;
        if (allow_compound_table_identifier_qualification && canBeTablePathInCurrentDatabase(table_identifier, context))
            current_database_result = tryResolveTableIdentifier("", table_identifier.getFullName(), context, replaced_storage);

        IdentifierView table_identifier_view = table_identifier;
        table_identifier_view.popFirst();
        auto specified_database_result = tryResolveTableIdentifier(
            table_identifier[0], std::string(table_identifier_view.getFullName()), context, replaced_storage);

        if (current_database_result && specified_database_result)
        {
            const bool current_visible = isTableMetadataVisible(*current_database_result, context);
            const bool specified_visible = isTableMetadataVisible(*specified_database_result, context);

            /// A table the user cannot see does not make the name ambiguous.
            if (current_visible && specified_visible)
                throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                    "Ambiguous table identifier '{}'", table_identifier.getFullName());
            if (current_visible)
                return current_database_result;
            if (specified_visible)
                return specified_database_result;

            /// Neither is visible: deny the table the identifier means without table namespaces.
            context->checkAccess(AccessType::SELECT, specified_database_result->getStorageID());
            return specified_database_result;
        }

        result = current_database_result ? std::move(current_database_result) : std::move(specified_database_result);
    }

    /// Table paths (`enable_table_namespaces`) are looked up only as written.
    if (!result && allow_case_insensitive_fallback && !allow_table_namespaces)
        result = tryResolveTableIdentifierCaseInsensitive(table_identifier, std::move(database_names), context, replaced_storage);

    /// The standard check reports the table-level requirement without naming any column.
    if (result && !isTableMetadataVisible(*result, context))
        context->checkAccess(AccessType::SELECT, result->getStorageID());
    return result;
}

std::shared_ptr<TableNode> IdentifierResolver::tryResolveTableIdentifierCaseInsensitive(
    const Identifier & table_identifier,
    VectorWithMemoryTracking<String> database_names,
    const ContextPtr & context,
    const StoragePtr & replaced_storage)
{
    auto & catalog = DatabaseCatalog::instance();
    const size_t parts_size = table_identifier.getPartsSize();

    /// Candidate (database, table) pairs of real, stored names. An empty database means a temporary table.
    VectorWithMemoryTracking<std::pair<String, String>> candidates;

    if (parts_size == 1)
    {
        const String & table_name = table_identifier[0];

        /// Session temporary / external tables first, matching the precedence of the exact lookup.
        for (const auto & [name, _] : context->getExternalTables())
            if (equalsCaseInsensitive(name, table_name))
                candidates.emplace_back(String{}, name);

        /// Only when no temporary table matches, the current database.
        if (candidates.empty())
        {
            const String current_database = context->getCurrentDatabase();
            if (!current_database.empty())
                for (const auto & name : catalog.getTableNamesCaseInsensitive(current_database, table_name, context))
                    candidates.emplace_back(current_database, name);
        }
    }
    else if (parts_size == 2)
    {
        const String & database_part = table_identifier[0];
        const String & table_part = table_identifier[1];

        /// The database exists as written.
        if (database_names.empty())
            database_names.push_back(database_part);

        for (const auto & database_name : database_names)
            for (const auto & name : catalog.getTableNamesCaseInsensitive(database_name, table_part, context))
                candidates.emplace_back(database_name, name);
    }

    /// Resolve each candidate by its real name through the normal lookup and keep the ones the user may see.
    VectorWithMemoryTracking<std::shared_ptr<TableNode>> resolved;
    VectorWithMemoryTracking<std::shared_ptr<TableNode>> visible;
    for (const auto & [database_name, table_name] : candidates)
    {
        auto node = tryResolveTableIdentifier(database_name, table_name, context, replaced_storage);
        if (!node)
            continue;
        resolved.push_back(node);
        if (isTableMetadataVisible(*node, context))
            visible.push_back(std::move(node));
    }

    const auto display_name = [](const TableNode & node) -> String
    {
        if (!node.getTemporaryTableName().empty())
            return node.getTemporaryTableName();
        return node.getStorageID().getFullTableName();
    };

    if (visible.size() > 1)
    {
        VectorWithMemoryTracking<String> names;
        names.reserve(visible.size());
        for (const auto & node : visible)
            names.push_back(display_name(*node));
        std::sort(names.begin(), names.end());
        names.erase(std::unique(names.begin(), names.end()), names.end());
        if (names.size() > 1)
            throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                "Ambiguous table identifier '{}', it matches several tables ignoring case: {}",
                table_identifier.getFullName(), fmt::join(names, ", "));
        return visible.front();
    }

    if (visible.size() == 1)
        return visible.front();

    /// No visible candidate: a single resolved table goes through the normal access check and is denied there.
    if (!resolved.empty())
        return resolved.front();

    return {};
}

std::shared_ptr<TableNode> IdentifierResolver::tryResolveTableIdentifier(
    const std::string & database_name,
    const std::string & table_name,
    const ContextPtr & context,
    const StoragePtr & replaced_storage)
{
    StorageID storage_id(database_name, table_name);

    /// The destination of `INSERT INTO FUNCTION ... RETURNING` is not in the database catalog,
    /// and the RETURNING query reads the inserted data from the view source.
    if (auto view_source = context->getViewSource();
        view_source && !context->isViewInnerQuery()
        && view_source->getStorageID().database_name == database_name
        && view_source->getStorageID().table_name == table_name
        && !DatabaseCatalog::instance().isDatabaseExist(database_name))
        return std::make_shared<TableNode>(view_source, context);

    storage_id = context->resolveStorageID(storage_id);
    bool is_temporary_table = storage_id.getDatabaseName() == DatabaseCatalog::TEMPORARY_DATABASE;

    StoragePtr storage;
    TableLockHolder storage_lock;

    if (is_temporary_table)
        storage = DatabaseCatalog::instance().getTable(storage_id, context);
    else if (auto refresh_task = context->getRefreshSet().tryGetTaskForInnerTable(storage_id))
    {
        /// If table is the target of a refreshable materialized view, it needs additional
        /// synchronization to make sure we see all of the data (e.g. if refresh happened on another replica).
        try
        {
            std::tie(storage, storage_lock) = refresh_task->getAndLockTargetTable(storage_id, context);
        }
        catch (const Exception & e)
        {
            /// `EXCHANGE TABLES` + `DROP` during refresh can race with this resolution:
            /// `resolveStorageID` above stamps the original UUID onto `storage_id`, then the
            /// refresh swaps the target slot and drops the old table. Inside
            /// `getAndLockTargetTable`, `DatabaseCatalog::getTable` takes the UUID shortcut in
            /// `getTableImpl` and either throws `UNKNOWN_TABLE` (after the old UUID is fully
            /// removed) or `TABLE_UUID_MISMATCH` (post-EXCHANGE but pre-DROP, when the UUID
            /// still resolves to the now-renamed old storage). Either way, the retry loop
            /// inside `getAndLockTargetTable` never gets a chance to run.
            ///
            /// Mirror the established UUID -> name fallback at the if-block below: when the
            /// original UUID is unusable, retry against the current table at the same name.
            /// Re-entering `getAndLockTargetTable` (instead of plain `tryGetTable`) preserves
            /// the retry loop and the `SYSTEM SYNC REPLICA` call that this path needs.
            if ((e.code() != ErrorCodes::UNKNOWN_TABLE && e.code() != ErrorCodes::TABLE_UUID_MISMATCH)
                || !storage_id.hasUUID())
                throw;
            StorageID name_only_id(storage_id.database_name, storage_id.table_name);
            std::tie(storage, storage_lock) = refresh_task->getAndLockTargetTable(name_only_id, context);
        }
    }
    else
        storage = DatabaseCatalog::instance().tryGetTable(storage_id, context);

    if (!storage && storage_id.hasUUID())
    {
        // If `storage_id` has UUID, it is possible that the UUID is removed from `DatabaseCatalog` after `context->resolveStorageID(storage_id)`
        // We try to get the table with the database name and the table name.
        auto database = DatabaseCatalog::instance().tryGetDatabase(storage_id.getDatabaseName());
        if (database)
            storage = database->tryGetTable(storage_id.table_name, context);
        /// Adopt the replacement's identity so TableNode stays resolvable by UUID.
        /// Copy only uuid since table_name might be meanwhile replaced in very rare scenario by renameInMemory
        if (storage)
            storage_id.uuid = storage->getStorageID().uuid;
    }
    if (!storage)
        return {};

    if (!storage_lock)
        storage_lock = storage->lockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
    storage->updateExternalDynamicMetadataIfExists(context);
    const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);

    /// The view source holds the block pushed to a materialized view with the types it was
    /// converted to; the catalog table may have been altered since. Take the types from it, but
    /// keep the catalog storage so engine checks (FINAL, SAMPLE, `_shard_num`) see the real table.
    /// `replaceStorageInQueryTree` swaps the view source in for execution after the passes.
    /// An analysis that does not swap it in (`replaced_storage`), like the inner query of an ordinary view, reads the table itself.
    ///
    /// If this analysis swaps the view source in (`replaced_storage`), the real table is needed only
    /// for its metadata, so skip taking a snapshot of its data. For `MergeTree` tables that snapshot
    /// covers all active parts, and taking it for every block and every view is expensive on tables
    /// with many parts.
    ///
    /// A snapshot from `getStorageSnapshot` can be shared by every read of the table in the query,
    /// so only a copy gets the view source's types.
    StorageSnapshotPtr storage_snapshot;
    if (auto view_source = context->getViewSource();
        view_source && view_source == replaced_storage && !context->isViewInnerQuery()
        && view_source->getStorageID().getFullNameNotQuoted() == storage_id.getFullNameNotQuoted())
    {
        storage_snapshot = storage->getStorageSnapshotWithoutData(metadata_snapshot, context);
        auto view_source_metadata = view_source->getInMemoryMetadataPtr(context, false);
        storage_snapshot = storage_snapshot->clone(view_source_metadata, storage_snapshot->data);
    }
    else
        storage_snapshot = storage->getStorageSnapshot(metadata_snapshot, context);

    /// Pass the user-requested storage_id explicitly instead of letting the
    /// TableNode ctor read storage->getStorageID(), which can be mutated by
    /// a concurrent renameInMemory between tryGetTable and this point.
    auto result = std::make_shared<TableNode>(std::move(storage), storage_id, std::move(storage_lock), std::move(storage_snapshot));
    if (is_temporary_table)
        result->setTemporaryTableName(table_name);

    return result;
}

/// Resolving a table identifier through the database catalog binds it to a storage and makes the
/// table's metadata (column names and types) part of the resolved query tree. That metadata can
/// reach the user without the query ever being planned: for example, `EXPLAIN QUERY TREE` and
/// `EXPLAIN SYNTAX` dump the resolved tree without building a query plan, so the `SELECT` access
/// check the planner performs for the tables the query reads is never reached
/// (https://github.com/ClickHouse/ClickHouse/issues/78938). Check access at the moment the
/// metadata is obtained: the user must be allowed to see at least one column of the table, or a
/// subcolumn granted by its exact name.
/// Any grant on a column implies `SHOW_COLUMNS` on it, so this is weaker than every `SELECT`
/// check the planner performs later for the columns the query actually reads, and a query that
/// can be executed can always be analyzed. Table expressions constructed programmatically
/// (e.g. by `MutationsInterpreter`) do not pass through here and keep their own access semantics.
bool IdentifierResolver::hasAccessToTableMetadata(
    const StoragePtr & storage,
    const StorageID & storage_id,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context)
{
    if (!storage_id.hasDatabase())
        return true;

    if (isInsertedDataOfTableFunction(storage, storage_id, context))
        return true;

    /// Probe the raw rights so that probing does not pollute `used_privileges` of the query log.
    /// `SELECT` is checked in addition to `SHOW_COLUMNS` because the implicit `SELECT` on the
    /// `system` and `information_schema` databases is granted after implications are derived.
    auto access_rights = context->getAccess()->getAccessRightsWithImplicit();
    /// The names the rights are checked against.
    String access_database = storage_id.database_name;
    String access_table_name = storage_id.table_name;
#if CLICKHOUSE_CLOUD
    /// With the log pipeline the tables backing a system log are visible as the log table itself.
    if (context->getAccessControl().isSystemLogPipelineEnabled())
    {
        if (auto access_table = SharedSystemDatabase::getAccessTable(storage_id.database_name, storage_id.table_name); access_table && !access_table->second.empty())
        {
            access_database = String(access_table->first);
            access_table_name = String(access_table->second);
            /// The implicit grant of `system.user_query_log` is for the storage that filters the rows, not for a
            /// physical table of the name: only explicit rights make its columns visible, see ContextAccess::checkAccessImpl.
            if (access_table_name == "user_query_log" && context->getAccessControl().isUserQueryLogEnabled())
                access_rights = context->getAccess()->getAccessRights();
        }
    }
#endif
    auto is_visible = [&](const String & column_name)
    {
        return access_rights->isGranted(AccessType::SELECT, access_database, access_table_name, column_name)
            || access_rights->isGranted(AccessType::SHOW_COLUMNS, access_database, access_table_name, column_name);
    };
    const auto & metadata = *storage_snapshot->metadata;
    const auto & columns = metadata.getColumns();
    for (const auto & column : columns)
    {
        if (is_visible(column.name))
            return true;

        /// A grant on the exact name of a subcolumn (e.g. ``GRANT SELECT(`json.a`)``) takes precedence over its column
        /// in the `SELECT` check (see `ColumnsDescription::getColumnNamesForSelectAccessCheck`), so it makes the table
        /// visible too. Grants are matched by name only, so a granted name counts only if it resolves, by the same
        /// type-aware resolution as identifiers (including dynamic paths of `JSON` / `Dynamic` / `Map`), to a
        /// subcolumn of this column: a grant on `secret.no_such_subcolumn` of a scalar column `secret` reveals nothing.
        for (const auto access_type : {AccessType::SELECT, AccessType::SHOW_COLUMNS})
        {
            if (!columns.getSubcolumnsWithExplicitGrant(
                     *access_rights, access_type, access_database, access_table_name, column.name).empty())
                return true;
        }
    }
    /// A grant on a virtual column alone is enough to read it. An `Alias` reports its target's virtual columns, so there
    /// the grant must also hold through the whole chain.
    const auto * alias = storage->as<StorageAlias>();
    for (const auto & column : metadata.virtuals)
        if (is_visible(column.name)
            && (!alias || alias->isTargetTableGranted(context, AccessType::SELECT, column.name)
                || alias->isTargetTableGranted(context, AccessType::SHOW_COLUMNS, column.name)))
            return true;

    return false;
}

void IdentifierResolver::checkAccessToTableMetadata(
    const StoragePtr & storage,
    const StorageID & storage_id,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context)
{
    /// Report the denial through the standard check, so the message names the table, not a column.
    if (!hasAccessToTableMetadata(storage, storage_id, storage_snapshot, context))
        context->checkAccess(AccessType::SELECT, storage_id);
}

/// An expression executed later in the background must not read a stream-like table: each read consumes messages.
static void checkStreamLikeTableNotReadInBackground(const TableNode & table_node, const ContextPtr & context)
{
    if (!context->isAnalyzingBackgroundExpressions())
        return;

    /// A replica replaying a DDL entry that the initiator already committed does not repeat the check.
    if (isSecondaryDDLReplay(context))
        return;

    /// A table of a database with `lazy_load_tables` can still be a `StorageTableProxy`.
    auto storage = resolveStorageProxyLoading(table_node.getStorage());
    /// `FileLog` is read like a stream, but it is not an `IStreamingStorage`.
    if (storage->isStreamingStorage() || storage->getName() == "FileLog")
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
            "Table {} with engine {} cannot be read in an expression that is executed in the background, such as a mutation",
            table_node.getStorageID().getNameForLogs(), storage->getName());
}

IdentifierResolveResult IdentifierResolver::tryResolveTableIdentifierFromDatabaseCatalog(
    const Identifier & table_identifier,
    const ContextPtr & context,
    bool allow_compound_table_identifier_qualification,
    bool allow_case_insensitive_fallback,
    const StoragePtr & replaced_storage)
{
    if (auto result = tryResolveTableIdentifier(
            table_identifier, context, allow_compound_table_identifier_qualification, allow_case_insensitive_fallback, replaced_storage))
    {
        checkStreamLikeTableNotReadInBackground(*result, context);
        return { .resolved_identifier = std::move(result), .resolve_place = IdentifierResolvePlace::DATABASE_CATALOG };
    }

    return {};
}

std::pair<String, String> IdentifierResolver::tryGetTableNameHint(const Identifier & table_identifier, const ContextPtr & context)
{
    size_t parts_size = table_identifier.getPartsSize();
    if (parts_size < 1 || parts_size > 2)
        return {};

    String database_name;
    String table_name;
    if (table_identifier.isCompound())
    {
        database_name = table_identifier[0];
        table_name = table_identifier[1];
    }
    else
    {
        table_name = table_identifier[0];
    }

    /// Resolve the database the same way table resolution does, so the hint search starts from
    /// the right database (the current one for a bare name) and can fall back to other databases.
    if (database_name.empty())
        database_name = context->getCurrentDatabase();

    auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);
    TableNameHints hints(database, context);
    return hints.getHintForTable(table_name);
}

/// Resolve identifier from compound expression
/// If identifier cannot be resolved throw exception or return nullptr if can_be_not_found is true
QueryTreeNodePtr IdentifierResolver::tryResolveIdentifierFromCompoundExpression(const IdentifierLookup & identifier_lookup,
    size_t identifier_bind_size,
    const QueryTreeNodePtr & compound_expression,
    const String & compound_expression_source,
    IdentifierResolveScope & scope,
    bool can_be_not_found)
{
    const auto & expression_identifier = identifier_lookup.identifier;

    Identifier compound_expression_identifier;
    for (size_t i = 0; i < identifier_bind_size; ++i)
        compound_expression_identifier.push_back(expression_identifier[i]);

    IdentifierView nested_path(expression_identifier);
    nested_path.popFirst(identifier_bind_size);

    auto expression_type = compound_expression->getResultType();
    String nested_path_name(nested_path.getFullName());

    if (scope.isCaseInsensitiveSyntaxEnabled())
    {
        auto throw_if_ambiguous = [&](Names paths)
        {
            if (paths.size() < 2)
                return;
            for (auto & path : paths)
                path = compound_expression_identifier.getFullName() + "." + path;
            CaseInsensitiveResolution::throwAmbiguousIdentifier(expression_identifier.getFullName(), std::move(paths), scope);
        };

        if (auto dynamic_subcolumn = CaseInsensitiveResolution::respellDynamicSubcolumnPath(identifier_lookup, identifier_bind_size, expression_type))
        {
            throw_if_ambiguous(dynamic_subcolumn->ambiguous_spellings);
            nested_path_name = std::move(dynamic_subcolumn->name);
        }
        else
        {
            /// No exact-first shortcut: the lower-cased path collides with every static subcolumn equal to it ignoring case.
            auto nested_paths = CaseInsensitiveResolution::collectSubcolumnCandidates(expression_type, nested_path_name);
            throw_if_ambiguous(nested_paths);
            if (!nested_paths.empty())
                nested_path_name = std::move(nested_paths.front());
        }
    }

    if (!expression_type->hasSubcolumn(nested_path_name))
    {
        if (can_be_not_found)
            return {};

        std::unordered_set<Identifier> valid_identifiers;
        TypoCorrection::collectCompoundExpressionValidIdentifiers(
            expression_identifier,
            expression_type,
            compound_expression_identifier,
            valid_identifiers);

        auto hints = TypoCorrection::collectIdentifierTypoHints(expression_identifier, valid_identifiers);

        String compound_expression_from_error_message;
        if (!compound_expression_source.empty())
        {
            compound_expression_from_error_message += " from ";
            compound_expression_from_error_message += compound_expression_source;
        }

        /// The hint is the actionable part of the message, so it goes before the formatted query, which
        /// can be many kilobytes long.
        throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER,
            "Identifier {} nested path {} cannot be resolved from type {}{}{}. In scope {}",
            expression_identifier,
            nested_path,
            expression_type->getName(),
            compound_expression_from_error_message,
            getHintsErrorMessageSuffix(hints),
            scope.scope_node->formatASTForErrorMessage());
    }

    return wrapExpressionNodeInSubcolumn(compound_expression, nested_path_name, scope.context);
}

/** Resolve identifier from expression arguments.
  *
  * Expression arguments can be initialized during lambda analysis or they could be provided externally.
  * Expression arguments must be already resolved nodes. This is client responsibility to resolve them.
  *
  * Example: SELECT arrayMap(x -> x + 1, [1,2,3]);
  * For lambda x -> x + 1, `x` is lambda expression argument.
  *
  * Resolve strategy:
  * 1. Try to bind identifier to scope argument name to node map.
  * 2. If identifier is bound but expression context and node type are incompatible return nullptr.
  *
  * It is important to support edge cases, where we lookup for table or function node, but argument has same name.
  * Example: WITH (x -> x + 1) AS func, (func -> func(1) + func) AS lambda SELECT lambda(1);
  *
  * 3. If identifier is compound and identifier lookup is in expression context use `tryResolveIdentifierFromCompoundExpression`.
  */
IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromExpressionArguments(const IdentifierLookup & identifier_lookup, IdentifierResolveScope & scope)
{
    auto it = scope.expression_argument_name_to_node.find(identifier_lookup.identifier.getFullName());
    bool resolve_full_identifier = it != scope.expression_argument_name_to_node.end();

    if (!resolve_full_identifier)
    {
        const auto & identifier_bind_part = identifier_lookup.identifier.front();

        it = scope.expression_argument_name_to_node.find(identifier_bind_part);
        if (it == scope.expression_argument_name_to_node.end())
            return {};
    }

    /// The argument is invisible while an expression written outside of this lambda is resolved through it.
    if (scope.hidden_expression_arguments.contains(it->first))
        return {};

    auto node_type = it->second->getNodeType();
    if (identifier_lookup.isExpressionLookup() && !isExpressionNodeType(node_type))
        return {};
    if (identifier_lookup.isTableExpressionLookup() && !isTableExpressionNodeType(node_type))
        return {};
    if (identifier_lookup.isFunctionLookup() && !isFunctionExpressionNodeType(node_type))
        return {};

    if (!resolve_full_identifier && identifier_lookup.identifier.isCompound() && identifier_lookup.isExpressionLookup())
    {
        if (auto resolved_identifier = tryResolveIdentifierFromCompoundExpression(identifier_lookup, 1 /*identifier_bind_size*/, it->second, {}, scope))
            return { .resolved_identifier = resolved_identifier, .resolve_place = IdentifierResolvePlace::EXPRESSION_ARGUMENTS };
        return {};
    }

    return { .resolved_identifier = it->second, .resolve_place = IdentifierResolvePlace::EXPRESSION_ARGUMENTS };
}

bool IdentifierResolver::tryBindIdentifierToAliases(const IdentifierLookup & identifier_lookup, const IdentifierResolveScope & scope)
{
    return scope.aliases.find(identifier_lookup, ScopeAliases::FindOption::FIRST_NAME) != nullptr;
}

bool IdentifierResolver::tryBindIdentifierToJoinUsingColumn(const IdentifierLookup & identifier_lookup, const IdentifierResolveScope & scope)
{
    for (const auto * join_using : scope.join_using_columns)
    {
        for (const auto & [using_column_name, _] : *join_using)
        {
            // std::cerr << identifier_lookup.identifier.getFullName() << " <===========> " << using_column_name << std::endl;
            if (identifier_lookup.identifier.getFullName() == using_column_name)
                return true;
        }
    }

    return false;
}

namespace
{

struct ColumnOrSubcolumn
{
    QueryTreeNodePtr node;
    /// Several names of the table expression are equal to the looked up one ignoring case, and the lookup has `allow_ambiguous_join_tree_identifier`.
    bool ambiguous = false;
};

QueryTreeNodePtr makeSubcolumnNode(
    const ColumnNodePtr & column_node,
    std::string_view subcolumn_name,
    const DataTypePtr & subcolumn_type,
    const String & subcolumn_full_name,
    const AnalysisTableExpressionData & table_expression_data,
    const ContextPtr & context)
{
    /// Don't read subcolumn of aliases directly, only using getSubcolumn,
    /// because aliases don't have real subcolumns, they should be extracted
    /// after alias expression evaluation.
    if (table_expression_data.supports_subcolumns && !column_node->hasExpression())
        return std::make_shared<ColumnNode>(NameAndTypePair{subcolumn_full_name, subcolumn_type}, column_node->getColumnSource());

    return wrapExpressionNodeInSubcolumn(column_node, String(subcolumn_name), context);
}

/// The column or the subcolumn of the table expression that an identifier names as `name`.
/// The last `written_path_size` characters of `name` are a dynamic path, which is compared as the query spells it.
ColumnOrSubcolumn tryGetColumnOrSubcolumn(
    const String & name,
    const AnalysisTableExpressionData & table_expression_data,
    const IdentifierLookup & identifier_lookup,
    const IdentifierResolveScope & scope,
    size_t written_path_size = 0)
{
    auto make_exact_subcolumn = [&]() -> QueryTreeNodePtr
    {
        auto subcolumn_info = table_expression_data.tryGetSubcolumnInfo(name);
        if (!subcolumn_info)
            return {};

        if (!table_expression_data.lower_case_column_keys)
            return makeSubcolumnNode(
                subcolumn_info->column_node, subcolumn_info->subcolumn_name, subcolumn_info->subcolumn_type, name, table_expression_data, scope.context);

        /// The key of the column is lower-cased, and its node has the real name.
        auto real_name = subcolumn_info->column_node->getColumnName() + "." + String(subcolumn_info->subcolumn_name);
        return makeSubcolumnNode(
            subcolumn_info->column_node, subcolumn_info->subcolumn_name, subcolumn_info->subcolumn_type, real_name, table_expression_data, scope.context);
    };

    if (!table_expression_data.lower_case_column_keys)
    {
        if (auto column_node = table_expression_data.tryGetColumnNode(name))
            return {.node = std::move(column_node)};
        return {.node = make_exact_subcolumn()};
    }

    /// The keys are lower-cased, as `name` is, and the nodes have the real names.
    auto report_ambiguous = [&](Names spellings) -> ColumnOrSubcolumn
    {
        if (identifier_lookup.allow_ambiguous_join_tree_identifier)
            return {.node = nullptr, .ambiguous = true};
        CaseInsensitiveResolution::throwAmbiguousIdentifier(identifier_lookup.identifier.getFullName(), std::move(spellings), scope);
    };

    if (written_path_size)
    {
        /// A typed path is a column of the table: take it only if the query spells the path so.
        auto written_path = std::string_view(name).substr(name.size() - written_path_size);
        auto column_node = table_expression_data.tryGetColumnNode(toLowerCopyASCII(name));
        if (column_node && column_node->getColumnName().ends_with(written_path))
            return {.node = std::move(column_node)};

        if (auto subcolumn_node = make_exact_subcolumn())
            return {.node = std::move(subcolumn_node)};
    }
    else
    {
        if (const auto * ambiguous_columns = table_expression_data.tryGetAmbiguousColumns(name))
        {
            Names spellings;
            for (const auto & column_node : *ambiguous_columns)
                spellings.push_back(column_node->getColumnName());
            return report_ambiguous(std::move(spellings));
        }

        if (auto column_node = table_expression_data.tryGetColumnNode(name))
            return {.node = std::move(column_node)};
    }

    /// A static subcolumn is found ignoring case, with no preference for the lower-case one.
    auto subcolumn = CaseInsensitiveResolution::tryGetSubcolumn(name, table_expression_data);
    if (!subcolumn.ambiguous_spellings.empty())
        return report_ambiguous(std::move(subcolumn.ambiguous_spellings));

    if (subcolumn.column_node)
    {
        auto real_name = subcolumn.column_node->getColumnName() + "." + subcolumn.subcolumn_name;
        return {.node = makeSubcolumnNode(
            subcolumn.column_node, subcolumn.subcolumn_name, subcolumn.subcolumn_type, real_name, table_expression_data, scope.context)};
    }

    /// Not a static one: a path of a `JSON` or `Dynamic` column, which is read as it is spelled.
    return {.node = make_exact_subcolumn()};
}

/// The identifier has an upper-case ASCII letter.
bool hasUpperCaseASCII(const Identifier & identifier)
{
    for (const auto & part : identifier.getParts())
        for (char c : part)
            if (isUpperAlphaASCII(c))
                return true;
    return false;
}

/// The lookup for a table expression with lower-cased keys: its identifier can come from a scope that does not lower-case identifiers.
IdentifierLookup lowerCaseLookup(const IdentifierLookup & identifier_lookup)
{
    auto result = identifier_lookup;
    result.identifier.toLowerASCII();
    return result;
}

}

/** Resolve identifier from table columns.
  *
  * 1. If table column nodes are empty or identifier is not expression lookup return nullptr.
  * 2. If identifier full name match table column use column. Save information that we resolve identifier using full name.
  * 3. Else if identifier binds to table column, use column.
  * 4. Try to resolve column ALIAS expression if it exists.
  * 5. If identifier was compound and was not resolved using full name during step 1 use `tryResolveIdentifierFromCompoundExpression`.
  * This can be the case with compound ALIAS columns.
  *
  * Example:
  * CREATE TABLE test_table (id UInt64, value Tuple(id UInt64, value String), alias_value ALIAS value.id) ENGINE=TinyLog;
  */
QueryTreeNodePtr IdentifierResolver::tryResolveIdentifierFromTableColumns(const IdentifierLookup & identifier_lookup, IdentifierResolveScope & scope)
{
    if (!scope.table_expression_data_for_alias_resolution || !identifier_lookup.isExpressionLookup())
        return {};

    const auto & identifier = identifier_lookup.identifier;
    const auto & table_expression_data = *scope.table_expression_data_for_alias_resolution;

    auto column_or_subcolumn = tryGetColumnOrSubcolumn(identifier.getFullName(), table_expression_data, identifier_lookup, scope);
    if (column_or_subcolumn.node || column_or_subcolumn.ambiguous)
        return column_or_subcolumn.node;

    return tryResolveIdentifierAsNestedPrefix(identifier, table_expression_data, scope.context);
}

namespace
{

std::optional<size_t> getCompoundIdentifierPrefixSize(const Identifier & identifier, const String & name)
{
    IdentifierView identifier_view(identifier);
    while (identifier_view.getLength() > name.length())
    {
        identifier_view.popLast();
    }

    if (identifier_view.getLength() != name.length() || identifier_view.getFullName() != name)
        return std::nullopt;
    return identifier_view.getPartsSize();
}

/// Whether a qualified matcher can expand an expression of this type, as `QueryAnalyzer::resolveQualifiedMatcher` does:
/// a `Tuple`, possibly inside `Nullable`, `Array` or `Map`.
bool qualifiedMatcherCanExpandType(DataTypePtr type)
{
    while (true)
    {
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
            type = nullable_type->getNestedType();
        else if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
            type = array_type->getNestedType();
        else if (const auto * map_type = typeid_cast<const DataTypeMap *>(type.get()))
            type = map_type->getNestedType();
        else
            break;
    }

    return typeid_cast<const DataTypeTuple *>(type.get()) != nullptr;
}

/// Whether an expression of type `type` read under the name `identifier` gives that identifier a reading:
/// for a qualified column, any expression does; for the qualifier of a matcher, only one the matcher can expand.
bool readingIsUsableForLookup(const DataTypePtr & type, const IdentifierLookup & identifier_lookup)
{
    return type && (identifier_lookup.isExpressionLookup() || qualifiedMatcherCanExpandType(type));
}

/// How a carrier of an enclosing scope (an expression alias, a lambda argument, a column or an `ARRAY JOIN` output)
/// binds the identifier of a lookup.
enum class OuterReading : uint8_t
{
    /// The carrier does not bind the identifier: the lookup continues with other carriers and enclosing scopes.
    ABSENT,
    /// The carrier binds the identifier and provides it, see `readingIsUsableForLookup`.
    READABLE,
    /// The carrier binds the identifier but cannot provide it: a lambda argument without the rest of the identifier,
    /// or, for the qualifier of a matcher, an expression the matcher cannot expand. The lookup stops there - the
    /// expression lookup throws `UNKNOWN_IDENTIFIER`, or `resolveQualifiedMatcher` finds a non-compound expression -
    /// so the scopes farther out are not searched and cannot give the identifier a reading.
    BLOCKS,
};

/// How the join tree of an enclosing scope binds the identifier of a lookup: as `OuterReading`, or ambiguously, when
/// two of its table expressions bind it and the lookup cannot choose between them.
enum class JoinTreeReading : uint8_t
{
    ABSENT,
    READABLE,
    BLOCKS,
    AMBIGUOUS,
};

/// The reading that an expression of type `type`, or no expression if it is nullptr, gives the identifier of `identifier_lookup`.
OuterReading outerReadingOfType(const DataTypePtr & type, const IdentifierLookup & identifier_lookup)
{
    if (!type)
        return OuterReading::ABSENT;
    return readingIsUsableForLookup(type, identifier_lookup) ? OuterReading::READABLE : OuterReading::BLOCKS;
}

/// Returns the declared type of a column or a subcolumn of a column of the table expression named `full_name`,
/// or nullptr if there is none. Unlike `tryGetColumnNode` and `tryGetSubcolumnInfo`, it does not resolve the
/// expression of an `ALIAS` column: only checking whether a competing reading exists must not evaluate a
/// column the query does not use.
DataTypePtr tryGetDeclaredColumnOrSubcolumnType(const AnalysisTableExpressionData & table_expression_data, std::string_view full_name)
{
    table_expression_data.ensureColumnMembershipSetsArePopulated();
    const auto & column_nodes = table_expression_data.getColumnNodeMap();

    auto try_get_column_type = [&](std::string_view column_name) -> DataTypePtr
    {
        if (!table_expression_data.column_names.contains(column_name))
            return nullptr;
        auto it = column_nodes.find(column_name);
        if (it == column_nodes.end())
            return nullptr;
        return it->second->getColumnType();
    };

    if (auto column_type = try_get_column_type(full_name))
        return column_type;

    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(full_name))
    {
        if (auto column_type = try_get_column_type(column_name))
        {
            if (auto subcolumn_type = column_type->tryGetSubcolumnType(subcolumn_name))
                return subcolumn_type;
        }
    }

    return nullptr;
}

/// Returns true if `IdentifierResolver::tryResolveIdentifierAsNestedPrefix` reconstructs a `Nested` value named
/// `identifier_view` from the flattened `Array` columns of the table expression, e.g. `t` from `t.val`.
/// Such a value is an `Array(Tuple(...))`, so it is a reading for both an expression and a matcher qualifier.
/// The same conditions are checked against the declared types, without resolving `ALIAS` columns.
bool tableExpressionDataCanReconstructNestedPrefix(
    const AnalysisTableExpressionData & table_expression_data, IdentifierView identifier_view, const ContextPtr & context)
{
    /// `tryResolveIdentifierAsNestedPrefix` only reconstructs a prefix of one part.
    if (identifier_view.getPartsSize() != 1)
        return false;

    const bool allow_compound = context->getSettingsRef()[Setting::analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested];
    const auto & column_nodes = table_expression_data.getColumnNodeMap();

    for (const auto & [column_name, _] : table_expression_data.column_names_and_types)
    {
        if (table_expression_data.subcolumn_names.contains(column_name))
            continue;

        Identifier column_identifier(column_name);
        if (column_identifier.getPartsSize() < 2 || column_identifier.front() != identifier_view.front())
            continue;

        if (!allow_compound && column_identifier.getPartsSize() > 2)
            continue;

        auto it = column_nodes.find(column_name);
        if (it == column_nodes.end())
            continue;

        if (typeid_cast<const DataTypeArray *>(it->second->getColumnType().get()))
            return true;
    }

    return false;
}

/// Returns the reading that a column or a subcolumn of a column of the table expression named `identifier_view`,
/// or a `Nested` value reconstructed from its columns (only when there is no such column or subcolumn), gives the
/// identifier of `identifier_lookup`, see `outerReadingOfType`. Only declared types are inspected, so no `ALIAS`
/// column is resolved.
OuterReading tableExpressionDataReadingOfIdentifier(
    const AnalysisTableExpressionData & table_expression_data,
    IdentifierView identifier_view,
    const IdentifierLookup & identifier_lookup,
    const ContextPtr & context)
{
    /// As in `tryResolveIdentifierFromStorage`, a column or a subcolumn takes precedence over a reconstructed
    /// `Nested` prefix: if one exists, it alone decides whether there is a reading.
    if (auto type = tryGetDeclaredColumnOrSubcolumnType(table_expression_data, identifier_view.getFullName()))
        return outerReadingOfType(type, identifier_lookup);

    return tableExpressionDataCanReconstructNestedPrefix(table_expression_data, identifier_view, context)
        ? OuterReading::READABLE
        : OuterReading::ABSENT;
}

}

/// Returns how a visible expression argument of `scope` binds the identifier of `identifier_lookup`, matched the
/// same way `tryResolveIdentifierFromExpressionArguments` binds it.
static OuterReading expressionArgumentReadingOfIdentifier(const IdentifierLookup & identifier_lookup, const IdentifierResolveScope & scope)
{
    const auto & identifier = identifier_lookup.identifier;

    if (scope.expression_argument_name_to_node.empty())
        return OuterReading::ABSENT;

    auto it = scope.expression_argument_name_to_node.find(identifier.getFullName());
    bool full_identifier = it != scope.expression_argument_name_to_node.end();
    if (!full_identifier)
    {
        it = scope.expression_argument_name_to_node.find(identifier.front());
        if (it == scope.expression_argument_name_to_node.end())
            return OuterReading::ABSENT;
    }

    if (scope.hidden_expression_arguments.contains(it->first))
        return OuterReading::ABSENT;

    if (!isExpressionNodeType(it->second->getNodeType()))
        return OuterReading::ABSENT;

    DataTypePtr type = it->second->getResultType();
    if (!full_identifier && identifier.isCompound())
    {
        IdentifierView rest(identifier);
        rest.popFirst();
        type = type->tryGetSubcolumnType(rest.getFullName());
    }

    /// The argument is bound, so the lookup stops here whether or not it provides the identifier: the expression lookup
    /// throws when the rest is not a subcolumn of the argument (`tryResolveIdentifierFromCompoundExpression`), and the
    /// qualifier of a matcher resolved to an argument it cannot expand finds a non-compound expression.
    return readingIsUsableForLookup(type, identifier_lookup) ? OuterReading::READABLE : OuterReading::BLOCKS;
}

namespace
{

/// Parts of the identifier consumed by the table name at `start`, "ns.t" eats 2 parts of
/// ns.t.column, or 1 quoted dotted part. allow_multipart=0 keeps old single-part match
size_t numberOfPartsMatchingTableName(const Identifier & identifier, size_t start, const String & table_name, bool allow_multipart)
{
    if (table_name.empty())
        return 0;

    if (!allow_multipart)
        return (start < identifier.getPartsSize() && identifier[start] == table_name) ? 1 : 0;

    const auto & parts = identifier.getParts();
    size_t part = start;
    size_t offset = 0;

    while (part < parts.size())
    {
        const String & component = parts[part];
        if (table_name.compare(offset, component.size(), component) != 0)
            return 0;
        offset += component.size();
        ++part;
        if (offset == table_name.size())
            return part - start;
        if (table_name[offset] != '.')
            return 0;
        ++offset;
    }
    return 0;
}

}

/// Whether `path_start` is the name by which an enclosing query addresses the table expression. The name of an aliased
/// table expression is hidden there as well, so only its alias counts then. A materialized CTE is registered under an
/// internal temporary table name, but the enclosing query addresses it by the name of the CTE.
static bool pathStartAddressesTableExpression(
    const std::string & path_start,
    const TableExpressionNodePtr & table_expression_node,
    const AnalysisTableExpressionData & table_expression_data)
{
    if (table_expression_node->hasAlias())
        return path_start == table_expression_node->getAlias();

    if (!table_expression_data.table_name.empty() && path_start == table_expression_data.table_name)
        return true;

    if (const auto * table_node = table_expression_node->as<TableNode>(); table_node && table_node->isMaterializedCTE())
        return path_start == table_node->getMaterializedCTE()->cte_name;

    return false;
}

/// Returns true if `target` is `root` itself or is nested below `root` in a join tree.
static bool joinSubtreeContains(const IQueryTreeNode * root, const IQueryTreeNode * target)
{
    if (!root)
        return false;

    if (root == target)
        return true;

    if (const auto * join = root->as<JoinNode>())
        return joinSubtreeContains(join->getLeftTableExpressionNode().get(), target)
            || joinSubtreeContains(join->getRightTableExpressionNode().get(), target);

    if (const auto * cross_join = root->as<CrossJoinNode>())
    {
        for (const auto & table_expression : cross_join->getTableExpressions())
            if (joinSubtreeContains(table_expression.get(), target))
                return true;
        return false;
    }

    if (const auto * array_join = root->as<ArrayJoinNode>())
        return joinSubtreeContains(array_join->getTableExpressionNode().get(), target);

    return false;
}

/// Returns the `LATERAL JOIN` of the join tree `root` whose right side contains `target`, if any.
static const JoinNode * findLateralJoinWithRightSideContaining(const IQueryTreeNode * root, const IQueryTreeNode * target)
{
    if (!root)
        return nullptr;

    if (const auto * join = root->as<JoinNode>())
    {
        if (join->isLateral() && joinSubtreeContains(join->getRightTableExpressionNode().get(), target))
            return join;
        if (const auto * result = findLateralJoinWithRightSideContaining(join->getLeftTableExpressionNode().get(), target))
            return result;
        return findLateralJoinWithRightSideContaining(join->getRightTableExpressionNode().get(), target);
    }

    if (const auto * cross_join = root->as<CrossJoinNode>())
    {
        for (const auto & table_expression : cross_join->getTableExpressions())
            if (const auto * result = findLateralJoinWithRightSideContaining(table_expression.get(), target))
                return result;
        return nullptr;
    }

    if (const auto * array_join = root->as<ArrayJoinNode>())
        return findLateralJoinWithRightSideContaining(array_join->getTableExpressionNode().get(), target);

    return nullptr;
}

/// How `qualifierBindsToJoinSubtree` reads the leading parts of an identifier.
enum class QualifierBinding : UInt8
{
    /// The first part is an alias, or the first parts are a table name or a materialized CTE name.
    TableName,
    /// `db.table`; an expression needs a part left for the column.
    DatabaseAndTableName,
    /// `db.table` with or without a column part; only to retry a side that `TableName` pruned.
    DatabaseAndTableNameRescue,
};

static QueryTreeNodePtr getUnaliasedSubqueryOrTableFunctionTableExpression(const QueryTreeNodePtr & table_expression, const IdentifierResolveScope & scope);
static bool isPasteJoinOperand(const JoinNode * paste_join_node, const IQueryTreeNode * table_expression);

static bool qualifierBindsToJoinSubtree(
    const TableExpressionNodePtr & join_tree_node,
    const IdentifierLookup & identifier_lookup,
    const IdentifierResolveScope & scope,
    QualifierBinding binding);

/** SQL says an alias replaces the name of the table it stands for, so `t.x` does not refer to `t AS c`.
  * ClickHouse accepts both spellings, which is harmless while the name means nothing else in the query.
  * Inside a subquery it is not: an enclosing query that selects from `t` gives `t.x` a second reading,
  * and only one of the two makes the subquery correlated.
  *
  * SELECT count() FROM t WHERE EXISTS (SELECT 1 FROM t AS c WHERE c.grp = t.grp AND c.val > t.val)
  *
  * Binding `t.grp` to the aliased `t AS c` turns the correlated predicate into a comparison of the inner
  * row with itself - `c.grp = c.grp AND c.val > c.val` - which is never true, so the query answers 0
  * instead of the correlated count, with nothing to indicate it. Under
  * `analyzer_alias_hides_table_name` the alias hides the name from the qualifier there, as the standard
  * requires, and `t.grp` refers to the outer table.
  *
  * The setting is off by default: the previous resolution is what the `distributed_product_mode = 'local'`
  * rewrite of an `IN` subquery relies on, among others (see `00858_issue_4756`,
  * `01103_distributed_product_mode_local_column_renames` and `03148_asof_join_ddb_subquery`, all written
  * in this spelling), so flipping it is a compatibility decision rather than a bug fix.
  *
  * Either way the name is only hidden when an enclosing scope carries it: a qualifier that means nothing
  * outside the subquery keeps resolving to the aliased table expression. Besides a table name, the enclosing
  * scope can carry it as an `ARRAY JOIN` output, an expression alias, a lambda argument or a column the identifier
  * can be read from, and a qualifier that looks like `database.table` here can be `table.column` there. Only a
  * reading that resolves the identifier counts: an `ARRAY JOIN` output, a lambda argument, a constant alias or a
  * column without the named subcolumn does not hide the name.
  *
  * The same carriers give the qualifier of a matcher a reading: `resolveQualifiedMatcher` resolves the qualifier
  * as an expression first and expands an outer `Tuple` it finds, but with
  * `analyzer_compatibility_prefer_alias_over_subcolumn` it prefers a table expression of that name, so the inner name
  * must be hidden on the table expression lookup as well, or the matcher would expand the inner table instead.
  * There a carrier counts only when the matcher can expand it, i.e. when it is a `Tuple`; a constant alias, a lambda
  * argument, a column or an `ARRAY JOIN` output of another type does not hide the name. Such a carrier is still the
  * nearest expression binding of the qualifier, where `resolveQualifiedMatcher` stops, so it also keeps a table of that
  * name in the same scope or farther out from hiding it. Within a scope, the carriers are probed in the order in which
  * the lookup tries them, so the one the lookup actually binds decides. The columns of a join tree follow the join
  * resolution: the left side wins with `single_join_prefer_left_table` or for a `USING` column, and an identifier that
  * is ambiguous between the sides hides the name - the lookup reports `AMBIGUOUS_IDENTIFIER` - unless an expression
  * alias takes over with `prefer_column_name_to_alias`.
  *
  * The rule is about the qualifier, not about the shape of the lookup, so it applies to the qualifier of a
  * matcher (`t.*`, `t.COLUMNS(...)`, `db.t.*`) as well. That qualifier is resolved as an expression first
  * and as a table expression afterwards, and the whole identifier is the qualifier there, so a table
  * expression lookup passes its own size as `identifier_column_qualifier_parts`. Once the inner name is
  * hidden there is no other table to expand - a parent scope is not searched for table expressions of an
  * ordinary subquery - so the matcher reports `UNKNOWN_IDENTIFIER`, which is what the hidden name means.
  *
  * An enclosing scope counts only while it is not resolving its own join tree, except for its `JOIN ... ON`
  * expressions, where both sides are already resolved and a correlated subquery can read them; there only
  * the table expressions under that `JOIN` count, because the `ON` expression cannot read the others. A subquery
  * that sits in a `FROM` or `JOIN` of that query cannot read a column of its siblings - `validateFromClause` rejects such
  * a correlated column with `Lateral joins are not supported` - so there is no second reading to choose
  * from there, and the qualifier keeps addressing the aliased table expression. The exception is the right
  * side of a `LATERAL JOIN`, which does read the left side of that `JOIN` (and only it), so the table
  * expressions under the left side count there. This also keeps the
  * decision independent of the order of the enclosing `FROM`: `table_expression_node_to_data` is filled
  * one sibling at a time, so a query whose join tree is still being resolved carries only the part of the
  * name set that happens to precede the subquery.
  */
bool IdentifierResolver::tableNameIsHiddenByAlias(
    const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node,
    size_t identifier_column_qualifier_parts,
    const IdentifierResolveScope & scope)
{
    const auto & identifier = identifier_lookup.identifier;

    if (!table_expression_node->hasAlias())
        return false;

    if (identifier_lookup.isExpressionLookup())
    {
        /// A qualified column: the qualifier is a prefix of the identifier and the rest names the column.
        if (identifier.getPartsSize() <= identifier_column_qualifier_parts)
            return false;
    }
    else if (identifier_lookup.isTableExpressionLookup())
    {
        /// The qualifier of a matcher: the whole identifier is the qualifier.
        if (identifier.getPartsSize() != identifier_column_qualifier_parts)
            return false;
    }
    else
    {
        return false;
    }

    if (!scope.context->getSettingsRef()[Setting::analyzer_alias_hides_table_name])
        return false;
    if (identifier_column_qualifier_parts == 1 && identifier.getParts().front() == table_expression_node->getAlias())
        return false;

    /// Whether the parent lookup still searches expression aliases at `outer_scope`, see below.
    bool outer_aliases_are_visible = true;

    /** The lookup may have started below `scope`, e.g. in a subquery of a `WHERE` of the query that owns `scope`, and
      * `tryResolveIdentifierInParentScopes` stops searching aliases at every query boundary it crosses on the way up
      * when `enable_global_with_statement` is disabled there. Such a boundary between the scope where the lookup
      * started and `scope` hides the aliases of all scopes the walk below probes, so none of them gives a reading.
      */
    if (identifier_lookup.initial_scope && identifier_lookup.initial_scope != &scope)
    {
        bool crossed_query_boundary_without_aliases = false;
        const IdentifierResolveScope * lookup_scope = identifier_lookup.initial_scope;
        for (; lookup_scope && lookup_scope != &scope; lookup_scope = lookup_scope->parent_scope)
        {
            if (lookup_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY
                && !lookup_scope->context->getSettingsRef()[Setting::enable_global_with_statement])
                crossed_query_boundary_without_aliases = true;
        }

        /// `initial_scope` is below `scope` in the chain of scopes, otherwise there is no boundary between them.
        if (lookup_scope == &scope && crossed_query_boundary_without_aliases)
            outer_aliases_are_visible = false;
    }

    /// The scope directly below `outer_scope` in the chain, to locate the subquery in its join tree.
    const IdentifierResolveScope * inner_scope = &scope;
    for (auto * outer_scope = scope.parent_scope; outer_scope; inner_scope = outer_scope, outer_scope = outer_scope->parent_scope)
    {
        /** The carriers of this scope are probed in the order in which the parent lookup tries them, see
          * `QueryAnalyzer::tryResolveIdentifier`: lambda arguments, then expression aliases, then the join tree -
          * its columns and `ARRAY JOIN` outputs, in the order `tryResolveIdentifierFromJoinTreeNode` tries them -
          * and only then the names of the table expressions. With `prefer_column_name_to_alias`,
          * the expression aliases come after the columns of the join tree.
          *
          * The first group that binds the identifier decides: `READABLE` hides the name, `BLOCKS` keeps it visible,
          * because the lookup stops at that binding and never reaches a later carrier or a scope farther out. For
          * example, a scalar `WITH 1 AS t` stops the qualifier of `t.*` before a table `t` of the same query.
          * Within a group, a readable carrier takes precedence over a blocking one.
          */

        /** A lambda argument of an enclosing lambda gives the identifier a reading, by the rules of
          * `tryResolveIdentifierFromExpressionArguments`: the full name or the first part names a visible argument,
          * and the rest of the identifier is a subcolumn of it. Arguments are resolved before the lambda body, so
          * their type is known. They are visible regardless of `enable_global_with_statement`.
          *
          * An argument that binds the first part of the identifier but has no subcolumn for the rest stops the
          * parent lookup with `UNKNOWN_IDENTIFIER`, so the scopes farther out are not searched and give the
          * identifier no reading: the name stays visible to the qualifier.
          */
        switch (expressionArgumentReadingOfIdentifier(identifier_lookup, *outer_scope))
        {
            case OuterReading::READABLE:
                return true;
            case OuterReading::BLOCKS:
                return false;
            case OuterReading::ABSENT:
                break;
        }

        /** An expression alias of the enclosing query, such as `CAST(...) AS t` in its projection or
          * `WITH ... AS t`, gives the identifier a reading there too: the parent lookup searches the aliases
          * of the enclosing scopes by the first part of the identifier, as `tryResolveIdentifierFromAliases`
          * does. It stops doing so above a query boundary when `enable_global_with_statement` is disabled,
          * and it rejects an alias whose expression is being resolved right now, such as the subquery
          * itself in `(SELECT ...) AS t`, to break the alias cycle.
          *
          * Only an alias that can provide the rest of the identifier counts, as `tryResolveIdentifierFromCompoundExpression`
          * requires there: an alias without the rest of the identifier gives it no reading. The alias table keeps the
          * expressions as they were written - lookups resolve a clone - so only the type of a constant, such as
          * `1 AS t` or `WITH (1, 2) AS t`, is known there. Any other alias is resolved to learn its type, as the
          * parent lookup would resolve it once the name is hidden, so the answer does not depend on the order in
          * which the enclosing query resolves its expressions. It is resolved aside, in copies of the scopes, see
          * `QueryAnalyzer::tryGetTypeOfOuterExpressionAlias`: the query may not use the alias at all, so asking for
          * its type must not evaluate a scalar subquery, register a correlated column or count as a use of the alias.
          * Scalar subqueries are executed there only if the alias does not resolve without their values, e.g. because its
          * type depends on one of them. An alias that cannot be resolved gives the identifier no reading. An alias that
          * does not resolve to an expression counts regardless of whether it has the rest.
          */
        if (inner_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY
            && !inner_scope->context->getSettingsRef()[Setting::enable_global_with_statement])
            outer_aliases_are_visible = false;

        /** The lookup rejects an alias of `outer_scope` whose expression is being resolved, as
          * `tryResolveIdentifierFromAliases` does. It resolves the expression of an outer alias in the scope where the
          * lookup started, so the alias is pushed to the stack of expressions in resolve process of that scope, not of
          * `outer_scope`, and is recorded in its `outer_aliases_in_resolve_process`. An identifier inside its own
          * expression, such as `x.val` in `WITH CAST(tuple((SELECT x.val)), ...) AS x`, must see the alias as being
          * resolved in any scope between, or each probe of its type would resolve it once more and start another probe,
          * without end. An alias of the same name that belongs to a scope between, such as `(SELECT ...) AS t` in the
          * projection of an intermediate query, is a different alias and does not hide the one of `outer_scope`.
          */
        const auto alias_is_in_resolve_process = [&]
        {
            const auto & alias_name = identifier.front();
            if (outer_scope->expressions_in_resolve_process_stack.getExpressionWithAlias(alias_name))
                return true;

            const auto * outer_scope_node = outer_scope->scope_node.get();
            for (const auto * resolve_scope = identifier_lookup.initial_scope ? identifier_lookup.initial_scope : &scope;
                 resolve_scope;
                 resolve_scope = resolve_scope->parent_scope)
            {
                for (const auto & [owner_scope_node, name] : resolve_scope->outer_aliases_in_resolve_process)
                    if (owner_scope_node == outer_scope_node && name == alias_name)
                        return true;
                if (resolve_scope == outer_scope)
                    break;
            }
            return false;
        };

        auto alias_reading = [&]() -> OuterReading
        {
            if (!outer_aliases_are_visible || alias_is_in_resolve_process())
                return OuterReading::ABSENT;

            auto alias_it = outer_scope->aliases.alias_name_to_expression_node.find(identifier.front());
            if (alias_it == outer_scope->aliases.alias_name_to_expression_node.end())
                return OuterReading::ABSENT;

            DataTypePtr type;
            if (const auto * constant_node = alias_it->second->as<ConstantNode>())
            {
                type = constant_node->getResultType();
            }
            else
            {
                if (!scope.outer_expression_alias_type_resolver)
                    return OuterReading::READABLE;

                /// The alias is resolved as the lookup resolves it: in the scope where the lookup started, which can be
                /// nested in `scope`, so that the expression aliases and lambda arguments of that scope are visible.
                const auto & lookup_scope = identifier_lookup.initial_scope ? *identifier_lookup.initial_scope : scope;
                auto alias_type = (*scope.outer_expression_alias_type_resolver)(lookup_scope, *outer_scope, identifier.front());
                if (!alias_type)
                    return OuterReading::READABLE;
                if (!*alias_type)
                    return OuterReading::ABSENT;
                type = *alias_type;
            }

            IdentifierView rest(identifier);
            rest.popFirst();
            if (!rest.empty())
                type = type->tryGetSubcolumnType(rest.getFullName());
            return outerReadingOfType(type, identifier_lookup);
        };

        const bool prefer_column_name_to_alias = outer_scope->context->getSettingsRef()[Setting::prefer_column_name_to_alias];

        if (!prefer_column_name_to_alias)
        {
            switch (alias_reading())
            {
                case OuterReading::READABLE:
                    return true;
                case OuterReading::BLOCKS:
                    return false;
                case OuterReading::ABSENT:
                    break;
            }
        }

        /** The join tree of this query is still being resolved, so we are inside one of its table
          * expressions and cannot read a column of the others. Its name set is also only half filled at
          * this point, which is what would make the answer depend on the order of the `FROM`.
          *
          * The `ON` expression of a `JOIN` is resolved while the `JOIN` node is still in the resolve
          * process too, but it is not inside a table expression: both sides are already registered, and a
          * correlated subquery there does read their columns, so the table expressions under that `JOIN`
          * count, and only them.
          */
        bool join_tree_is_visible = true;
        const IQueryTreeNode * visible_join_subtree = nullptr;
        if (!outer_scope->table_expressions_in_resolve_process.empty())
        {
            /** `resolving_join_on_expression` is inherited by nested scopes, so it marks an `ON` expression of
              * this query only when it points into the join tree of this query.
              *
              * The `ON` expression sees only the tables under its own `JOIN`: in `t0, t1 JOIN t2 ON ...` it
              * cannot read `t0`, which is also registered only when it precedes the `JOIN`, so a table outside
              * that subtree must not hide anything.
              */
            const auto * outer_query_node = outer_scope->scope_node->as<QueryNode>();
            const auto * outer_join_tree = outer_query_node ? outer_query_node->getJoinTreeNode().get() : nullptr;
            if (!outer_query_node)
            {
                join_tree_is_visible = false;
            }
            else if (outer_scope->resolving_join_on_expression
                && joinSubtreeContains(outer_join_tree, outer_scope->resolving_join_on_expression))
            {
                visible_join_subtree = outer_scope->resolving_join_on_expression;
            }
            else if (const auto * lateral_join = findLateralJoinWithRightSideContaining(outer_join_tree, inner_scope->scope_node.get()))
            {
                /** The right side of a `LATERAL JOIN` is resolved after its left side and reads the columns of
                  * that left side, but not of the other table expressions of this query.
                  */
                visible_join_subtree = lateral_join->getLeftTableExpressionNode().get();
            }
            else
            {
                join_tree_is_visible = false;
            }
        }

        auto table_expression_is_visible = [&](const IQueryTreeNode * node)
        {
            if (visible_join_subtree && !joinSubtreeContains(visible_join_subtree, node))
                return false;

            /// A side that a SEMI/ANTI JOIN hides in the enclosing query has no columns to read there, so it
            /// gives the qualifier no second reading.
            return !isTableExpressionHiddenBySemiAntiJoin(node, *outer_scope);
        };

        if (join_tree_is_visible)
        {
            /** The whole identifier can name a column of the enclosing query, e.g. a `Tuple` column `t` with an
              * element `val` gives `t.val` a reading there. Only a column the identifier can be read from
              * counts, so an unrelated column with the same name as the table does not hide it.
              *
              * The join tree is walked the way `tryResolveIdentifierFromJoinTreeNode` walks it, so the column that
              * the lookup actually binds decides: when both sides of a `JOIN` bind the identifier, the left side
              * wins with `single_join_prefer_left_table` (for a single `JOIN`) or for a `USING` column, and
              * otherwise the identifier is ambiguous. As in `tryResolveIdentifierFromJoin` and
              * `tryResolveIdentifierFromCrossJoin`, the sides are not ambiguous when they bind equal columns:
              * the identifier names the same column of two equal table expressions (e.g. two references to one
              * table, or two equal subqueries), or, for an unqualified identifier, the columns are equated by a
              * top-level `equals` or `isNotDistinctFrom` conjunct of the `ON` condition of an `INNER JOIN`.
              *
              * An `ARRAY JOIN` expression gives the identifier a reading when its name is a prefix of the identifier
              * and the rest of the identifier is a subcolumn of it. The prefix is matched the same way
              * `tryResolveIdentifierFromArrayJoin` does, so a compound alias such as `t.val` counts too. As there,
              * the outputs of an `ARRAY JOIN` take precedence over the columns of the subtree it wraps, unless that
              * subtree is already ambiguous, and they take part in the `JOIN` above it like any other column.
              */
            const bool prefer_left_table = outer_scope->joins_count == 1
                && outer_scope->context->getSettingsRef()[Setting::single_join_prefer_left_table];
            const bool prefer_alias_over_subcolumn
                = outer_scope->context->getSettingsRef()[Setting::analyzer_compatibility_prefer_alias_over_subcolumn];

            /// The lookup of the identifier in the enclosing query, which reads it as an expression.
            IdentifierLookup outer_expression_lookup{identifier, IdentifierLookupContext::EXPRESSION};
            outer_expression_lookup.initial_scope = identifier_lookup.initial_scope ? identifier_lookup.initial_scope : &scope;

            /// The reading of a subtree of the join tree, and the table expression whose column binds the identifier
            /// there, if it is known and the identifier names the column of that table expression by its whole name.
            struct JoinTreeBinding
            {
                JoinTreeReading reading = JoinTreeReading::ABSENT;
                const IQueryTreeNode * source = nullptr;
                /// The table expression (or the `ARRAY JOIN`) whose column binds the identifier, by any reading.
                const IQueryTreeNode * column_source = nullptr;
                /// The subquery, union or table function without an alias that `column_source` is or wraps, as
                /// `getUnaliasedSubqueryOrTableFunctionTableExpression` finds it; nothing for the merged key of a `USING`.
                QueryTreeNodePtr unaliased_source = nullptr;
                /// The name of the column (or subcolumn) of `column_source` that the reading binds the identifier to,
                /// as the lookup resolves it: the identifier without the parts that address the table expression.
                String column_name = {};
            };

            const auto compare_options = IQueryTreeNode::CompareOptions{.compare_aliases = false};
            const bool joined_subquery_requires_alias = outer_scope->context->getSettingsRef()[Setting::joined_subquery_requires_alias];

            /** Whether a side binds the identifier to a column of a subquery, union or table function without an alias,
              * which no qualifier can pin, so the lookup reports the competing sides as ambiguous instead of picking one,
              * as `getUnaliasedTableExpressionOfAmbiguousIdentifier` decides. A subquery that is an operand of the
              * combining `PASTE JOIN` is exempt, as in `getUnaliasedTableExpressionRequiringAlias`.
              */
            auto sides_require_alias = [&](const JoinTreeBinding & left, const JoinTreeBinding & right, const JoinNode * combining_join_node)
            {
                if (!joined_subquery_requires_alias)
                    return false;

                const bool combined_by_paste_join = combining_join_node && combining_join_node->getKind() == JoinKind::Paste;
                for (const auto * side : {&left, &right})
                {
                    const auto & unaliased_source = side->unaliased_source;
                    if (!unaliased_source)
                        continue;

                    if (combined_by_paste_join
                        && unaliased_source->getNodeType() == QueryTreeNodeType::QUERY
                        && isPasteJoinOperand(combining_join_node, unaliased_source.get()))
                        continue;

                    return true;
                }

                return false;
            };

            /// Whether both sides bind the identifier to the same column of two equal table expressions.
            auto sides_bind_equal_columns = [&](const JoinTreeBinding & left, const JoinTreeBinding & right)
            {
                return left.source && right.source && left.source->isEqual(*right.source, compare_options);
            };

            /// Whether the column `identifier` of `left.source` and of `right.source` are equated by a top-level
            /// `equals` or `isNotDistinctFrom` conjunct of the `ON` condition of an `INNER JOIN`, see `innerJoinKeyColumnsAreEquated`.
            auto sides_are_equated_inner_join_keys = [&](const JoinNode & join_node, const JoinTreeBinding & left, const JoinTreeBinding & right)
            {
                if (!identifier.isShort() || !left.source || !right.source
                    || join_node.getKind() != JoinKind::Inner || !join_node.isOnJoinExpression())
                    return false;

                auto is_column_of = [&](const QueryTreeNodePtr & argument, const IQueryTreeNode * source)
                {
                    const auto * column = argument->as<ColumnNode>();
                    return column && column->getColumnName() == identifier.front() && column->getColumnSourceOrNull().get() == source;
                };

                QueryTreeNodes conjuncts{join_node.getJoinExpression()};
                while (!conjuncts.empty())
                {
                    auto conjunct = std::move(conjuncts.back());
                    conjuncts.pop_back();

                    const auto * function_node = conjunct->as<FunctionNode>();
                    if (!function_node)
                        continue;

                    const auto & arguments = function_node->getArguments().getNodes();
                    if (function_node->getFunctionName() == "and")
                    {
                        conjuncts.insert(conjuncts.end(), arguments.begin(), arguments.end());
                    }
                    else if ((function_node->getFunctionName() == "equals" || function_node->getFunctionName() == "isNotDistinctFrom")
                        && arguments.size() == 2)
                    {
                        if ((is_column_of(arguments[0], left.source) && is_column_of(arguments[1], right.source))
                            || (is_column_of(arguments[0], right.source) && is_column_of(arguments[1], left.source)))
                            return true;
                    }
                }

                return false;
            };

            /** The side whose table expression the qualifier addresses by its alias, when the other side addresses it by
              * a table name, as `choseSideByQualifierAliasFromJoin` decides for the lookup.
              */
            auto side_by_qualifier_alias = [&](const JoinTreeBinding & left, const JoinTreeBinding & right) -> std::optional<JoinTableSide>
            {
                if (identifier.isShort() || !left.column_source || !right.column_source)
                    return {};

                const auto & qualifier = identifier.front();
                const bool allow_table_paths = outer_scope->context->getSettingsRef()[Setting::enable_table_namespaces];

                auto addressed_by_alias = [&](const IQueryTreeNode * column_source)
                {
                    return column_source->hasAlias() && column_source->getAlias() == qualifier;
                };

                auto addressed_by_table_name = [&](const IQueryTreeNode * column_source)
                {
                    auto it = std::find_if(
                        outer_scope->table_expression_node_to_data.begin(),
                        outer_scope->table_expression_node_to_data.end(),
                        [&](const auto & entry) { return entry.first.get() == column_source; });
                    if (it == outer_scope->table_expression_node_to_data.end())
                        return false;

                    const size_t consumed = numberOfPartsMatchingTableName(identifier, 0, it->second.table_name, allow_table_paths);
                    if (consumed > 0 && consumed < identifier.getPartsSize())
                        return true;

                    if (const auto * table_node = column_source->as<TableNode>())
                        if (table_node->isMaterializedCTE() && table_node->getMaterializedCTE()->cte_name == qualifier)
                            return true;

                    return false;
                };

                if (addressed_by_alias(left.column_source) && addressed_by_table_name(right.column_source))
                    return JoinTableSide::Left;
                if (addressed_by_alias(right.column_source) && addressed_by_table_name(left.column_source))
                    return JoinTableSide::Right;
                return {};
            };

            std::function<JoinTreeBinding(const QueryTreeNodePtr &)> join_tree_reading = [&](const QueryTreeNodePtr & node) -> JoinTreeBinding
            {
                if (!node)
                    return {};

                /** Combines the readings of two sides of a `JOIN` (or of two consecutive tables of a `CROSS JOIN`), in the
                  * order of the tie-breaks of `tryResolveIdentifierFromJoin` and `tryResolveIdentifierFromCrossJoin`: a
                  * `USING` column, equal columns, the side the qualifier addresses by its alias rather than by a table name,
                  * equated keys of an `INNER JOIN` (`left_wins_by_keys`), then `left_wins` (`single_join_prefer_left_table`).
                  * Equal columns and the last tie-break do not apply when a side reads a subquery, union or table function
                  * without an alias: the identifier is ambiguous then, and a tolerant lookup lets an expression alias of
                  * the same name take it over.
                  */
                auto combine_sides = [&](const JoinTreeBinding & left, const JoinTreeBinding & right, bool left_wins,
                    bool left_wins_by_keys = false, bool using_column = false, const JoinNode * combining_join_node = nullptr) -> JoinTreeBinding
                {
                    if (left.reading == JoinTreeReading::AMBIGUOUS || right.reading == JoinTreeReading::AMBIGUOUS)
                        return {JoinTreeReading::AMBIGUOUS, nullptr};
                    if (left.reading == JoinTreeReading::ABSENT)
                        return right;
                    if (right.reading == JoinTreeReading::ABSENT)
                        return left;
                    if (using_column)
                    {
                        /// The merged key of a `USING` is owned by the join result, see `isJoinUsingKeyColumn`.
                        auto result = left;
                        result.unaliased_source = nullptr;
                        return result;
                    }
                    const bool require_alias = sides_require_alias(left, right, combining_join_node);
                    if (sides_bind_equal_columns(left, right))
                        return require_alias ? JoinTreeBinding{JoinTreeReading::AMBIGUOUS, nullptr} : left;
                    if (auto side = side_by_qualifier_alias(left, right))
                        return *side == JoinTableSide::Left ? left : right;
                    if (left_wins_by_keys)
                        return left;
                    if (require_alias)
                        return {JoinTreeReading::AMBIGUOUS, nullptr};
                    if (left_wins)
                        return left;
                    return {JoinTreeReading::AMBIGUOUS, nullptr};
                };

                if (const auto * join_node = node->as<JoinNode>())
                {
                    /** With `analyzer_compatibility_prefer_alias_over_subcolumn`, `tryResolveIdentifierFromJoin` restricts
                      * a compound identifier to the side whose alias or table name its first part is, and tries the other
                      * side only by a `database.table` reading when the restricted side does not resolve it. The probe
                      * prunes the sides the same way, or a column of the pruned side could decide the reading, e.g. the
                      * left side with `single_join_prefer_left_table`, while the lookup reads the other side.
                      * The enclosing query reads the qualifier as an expression, so the pruning is decided for an
                      * expression lookup even when the qualifier belongs to a matcher here.
                      */
                    const auto left_node = join_node->getLeftTableExpressionNodeTyped();
                    const auto right_node = join_node->getRightTableExpressionNodeTyped();
                    bool binds_left = true;
                    bool binds_right = true;
                    if (prefer_alias_over_subcolumn && identifier.getPartsSize() > 1)
                    {
                        binds_left = qualifierBindsToJoinSubtree(left_node, outer_expression_lookup, *outer_scope, QualifierBinding::TableName);
                        binds_right = qualifierBindsToJoinSubtree(right_node, outer_expression_lookup, *outer_scope, QualifierBinding::TableName);
                    }

                    JoinTreeBinding left;
                    JoinTreeBinding right;
                    if (binds_left || !binds_right)
                        left = join_tree_reading(left_node);
                    if (!binds_left || binds_right)
                        right = join_tree_reading(right_node);

                    if (binds_left != binds_right && left.reading == JoinTreeReading::ABSENT && right.reading == JoinTreeReading::ABSENT)
                    {
                        if (binds_left && qualifierBindsToJoinSubtree(right_node, outer_expression_lookup, *outer_scope, QualifierBinding::DatabaseAndTableNameRescue))
                            right = join_tree_reading(right_node);
                        else if (binds_right && qualifierBindsToJoinSubtree(left_node, outer_expression_lookup, *outer_scope, QualifierBinding::DatabaseAndTableNameRescue))
                            left = join_tree_reading(left_node);
                    }

                    const bool left_wins_by_keys = sides_are_equated_inner_join_keys(*join_node, left, right);
                    /** As in `tryResolveIdentifierFromJoin`, the identifier reads the merged key of a `USING` only when
                      * both sides resolve it to columns of the same name, and that name is a key. The name is the one the
                      * identifier resolves to, not its first part: `default.t` names the column `t` of a table expression
                      * addressed by `default`, not the key `default`.
                      */
                    bool binds_using_column = false;
                    if (join_node->isUsingJoinExpression() && !left.column_name.empty() && left.column_name == right.column_name)
                    {
                        if (const auto * using_list = join_node->getJoinExpression()->as<ListNode>())
                        {
                            for (const auto & using_node : using_list->getNodes())
                            {
                                const auto * using_column = using_node->as<ColumnNode>();
                                if (using_column && using_column->getColumnName() == left.column_name)
                                    binds_using_column = true;
                            }
                        }
                    }

                    return combine_sides(left, right, prefer_left_table, left_wins_by_keys, binds_using_column, join_node);
                }

                if (const auto * cross_join_node = node->as<CrossJoinNode>())
                {
                    JoinTreeBinding result;
                    for (const auto & table_expression : cross_join_node->getTableExpressions())
                        result = combine_sides(result, join_tree_reading(table_expression), prefer_left_table);
                    return result;
                }

                if (const auto * array_join_node = node->as<ArrayJoinNode>())
                {
                    auto inner = join_tree_reading(array_join_node->getTableExpressionNode());
                    if (inner.reading == JoinTreeReading::AMBIGUOUS
                        || !outer_scope->registered_table_expression_nodes.contains(node)
                        || !table_expression_is_visible(array_join_node))
                        return inner;

                    /// The first output that binds the identifier decides, as in `tryResolveIdentifierFromArrayJoin`.
                    /// An output that binds the identifier by its whole name is a column of the `ARRAY JOIN` node,
                    /// so it can be equal to, or equated with, a column of the other side of an enclosing `JOIN`.
                    for (const auto & array_join_expression : array_join_node->getJoinExpressions())
                    {
                        const auto * array_join_column = array_join_expression->as<ColumnNode>();
                        if (!array_join_column)
                            continue;

                        const auto & alias_or_name = array_join_column->hasAlias() ? array_join_column->getAlias() : array_join_column->getColumnName();
                        auto prefix_size = getCompoundIdentifierPrefixSize(identifier, alias_or_name);
                        if (!prefix_size)
                            continue;

                        IdentifierView rest(identifier);
                        rest.popFirst(*prefix_size);
                        DataTypePtr type = array_join_column->getResultType();
                        if (!rest.empty())
                            type = type->tryGetSubcolumnType(rest.getFullName());

                        const IQueryTreeNode * source = rest.empty() ? node.get() : nullptr;
                        String column_name = rest.empty() ? alias_or_name : alias_or_name + "." + String(rest.getFullName());
                        switch (outerReadingOfType(type, identifier_lookup))
                        {
                            case OuterReading::READABLE:
                                return {JoinTreeReading::READABLE, source, node.get(), getUnaliasedSubqueryOrTableFunctionTableExpression(node, *outer_scope), std::move(column_name)};
                            case OuterReading::BLOCKS:
                                return {JoinTreeReading::BLOCKS, source, node.get(), getUnaliasedSubqueryOrTableFunctionTableExpression(node, *outer_scope), std::move(column_name)};
                            case OuterReading::ABSENT:
                                break;
                        }
                    }

                    return inner;
                }

                if (!table_expression_is_visible(node.get()))
                    return {};

                auto data_it = std::find_if(
                    outer_scope->table_expression_node_to_data.begin(),
                    outer_scope->table_expression_node_to_data.end(),
                    [&](const auto & entry) { return entry.first.get() == node.get(); });
                if (data_it == outer_scope->table_expression_node_to_data.end())
                    return {};

                const auto & [outer_table_expression_node, outer_table_expression_data] = *data_it;

                /** The readings of one table expression are tried in the order of `tryResolveIdentifierFromTableExpression`,
                  * and the first one that binds the identifier decides, whether or not it provides it: the whole
                  * identifier as a column or a subcolumn first, and the identifier without the qualifier that addresses
                  * the table expression afterwards. With `analyzer_compatibility_prefer_alias_over_subcolumn` the alias
                  * and the table name are tried before the whole identifier.
                  *
                  * What looks like `database.table` in this scope can be `table.column` in the enclosing one, e.g.
                  * `FROM u AS default` with a `Tuple` column `t` gives `default.t.val` a reading there. The identifier
                  * names another column then, which an equal table expression does not bind the same way, so that
                  * reading has no source.
                  */
                const bool allow_table_paths = outer_scope->context->getSettingsRef()[Setting::enable_table_namespaces];

                /** The numbers of leading parts of the identifier that address the table expression in the enclosing query,
                  * in the order `tryResolveIdentifierFromTableExpression` strips them: its alias (or the name of a
                  * materialized CTE), a table name, which is a path of several parts with `enable_table_namespaces`, and,
                  * only after the whole identifier even with the compatibility setting, `database.table`. The name of
                  * an aliased table expression is hidden there, so only the alias counts then.
                  */
                const size_t identifier_parts = identifier.getPartsSize();
                std::vector<size_t> table_qualifier_part_counts;
                size_t database_qualifier_part_count = 0;
                if (identifier_column_qualifier_parts > 1)
                {
                    if (pathStartAddressesTableExpression(identifier.front(), outer_table_expression_node, outer_table_expression_data))
                        table_qualifier_part_counts.push_back(1);

                    if (!outer_table_expression_node->hasAlias())
                    {
                        const auto & outer_table_name = outer_table_expression_data.table_name;
                        const size_t table_name_parts = numberOfPartsMatchingTableName(identifier, 0, outer_table_name, allow_table_paths);
                        if (table_name_parts > 1 && table_name_parts < identifier_parts)
                            table_qualifier_part_counts.push_back(table_name_parts);

                        if (identifier_parts > 2 && !outer_table_expression_data.database_name.empty()
                            && identifier.front() == outer_table_expression_data.database_name)
                        {
                            const size_t consumed = numberOfPartsMatchingTableName(identifier, 1, outer_table_name, allow_table_paths);
                            if (consumed > 0 && consumed + 1 < identifier_parts)
                                database_qualifier_part_count = consumed + 1;
                        }
                    }
                }

                auto reading_without_qualifier = [&](size_t parts)
                {
                    IdentifierView rest(identifier);
                    rest.popFirst(parts);
                    return tableExpressionDataReadingOfIdentifier(outer_table_expression_data, rest, identifier_lookup, outer_scope->context);
                };

                /// The number of leading parts stripped by the reading that binds the identifier.
                size_t stripped_parts = 0;

                auto reading_without_table_qualifier = [&]
                {
                    OuterReading result = OuterReading::ABSENT;
                    for (size_t i = 0; i < table_qualifier_part_counts.size() && result == OuterReading::ABSENT; ++i)
                    {
                        result = reading_without_qualifier(table_qualifier_part_counts[i]);
                        if (result != OuterReading::ABSENT)
                            stripped_parts = table_qualifier_part_counts[i];
                    }
                    return result;
                };

                OuterReading reading = OuterReading::ABSENT;
                const IQueryTreeNode * source = nullptr;

                if (prefer_alias_over_subcolumn)
                    reading = reading_without_table_qualifier();

                if (reading == OuterReading::ABSENT)
                {
                    reading = tableExpressionDataReadingOfIdentifier(outer_table_expression_data, identifier, identifier_lookup, outer_scope->context);
                    if (reading != OuterReading::ABSENT)
                        source = node.get();
                }

                if (reading == OuterReading::ABSENT && !prefer_alias_over_subcolumn)
                    reading = reading_without_table_qualifier();

                if (reading == OuterReading::ABSENT && database_qualifier_part_count)
                {
                    reading = reading_without_qualifier(database_qualifier_part_count);
                    if (reading != OuterReading::ABSENT)
                        stripped_parts = database_qualifier_part_count;
                }

                IdentifierView column_identifier(identifier);
                column_identifier.popFirst(stripped_parts);
                String column_name(column_identifier.getFullName());

                switch (reading)
                {
                    case OuterReading::READABLE:
                        return {JoinTreeReading::READABLE, source, node.get(), getUnaliasedSubqueryOrTableFunctionTableExpression(node, *outer_scope), std::move(column_name)};
                    case OuterReading::BLOCKS:
                        return {JoinTreeReading::BLOCKS, source, node.get(), getUnaliasedSubqueryOrTableFunctionTableExpression(node, *outer_scope), std::move(column_name)};
                    case OuterReading::ABSENT:
                        return {};
                }
            };

            const auto * outer_query_node = outer_scope->scope_node->as<QueryNode>();
            switch (outer_query_node ? join_tree_reading(outer_query_node->getJoinTreeNode()).reading : JoinTreeReading::ABSENT)
            {
                case JoinTreeReading::READABLE:
                    return true;
                case JoinTreeReading::BLOCKS:
                    return false;
                case JoinTreeReading::AMBIGUOUS:
                {
                    /// The lookup reports `AMBIGUOUS_IDENTIFIER`, unless an expression alias of the full name takes
                    /// over, which `QueryAnalyzer::tryResolveIdentifier` allows with `prefer_column_name_to_alias`.
                    /// Either way the identifier does not silently read the aliased table expression of this scope.
                    const bool alias_can_take_over = prefer_column_name_to_alias
                        && outer_aliases_are_visible
                        && !outer_scope->expressions_in_resolve_process_stack.getExpressionWithAlias(identifier.getFullName())
                        && outer_scope->aliases.alias_name_to_expression_node.contains(identifier.getFullName());
                    if (!alias_can_take_over)
                        return true;
                    break;
                }
                case JoinTreeReading::ABSENT:
                    break;
            }
        }

        if (prefer_column_name_to_alias)
        {
            switch (alias_reading())
            {
                case OuterReading::READABLE:
                    return true;
                case OuterReading::BLOCKS:
                    return false;
                case OuterReading::ABSENT:
                    break;
            }
        }

        if (!join_tree_is_visible)
            continue;

        for (const auto & [outer_table_expression_node, outer_table_expression_data] : outer_scope->table_expression_node_to_data)
        {
            if (!table_expression_is_visible(outer_table_expression_node.get()))
                continue;

            const auto & path_start = identifier.getParts().front();
            const bool path_start_addresses_outer_table_expression
                = pathStartAddressesTableExpression(path_start, outer_table_expression_node, outer_table_expression_data);

            if (identifier_column_qualifier_parts == 1)
            {
                /// A table expression addressed by the qualifier in the enclosing query is a second reading of it.
                /// A materialized CTE is registered under an internal temporary table name, but the enclosing
                /// query addresses it by the name of the CTE.
                if (path_start_addresses_outer_table_expression)
                    return true;
                continue;
            }

            /// A qualifier of several parts addresses a table expression only while it has no alias of its own: as `table`,
            /// when the name of the table is a path in a namespace, such as `ns.t` (`enable_table_namespaces`), or as
            /// `database.table`. The parts are matched against the name as the enclosing query matches them,
            /// see `tryResolveIdentifierFromTableExpression`.
            if (outer_table_expression_node->hasAlias())
                continue;

            const auto & outer_table_name = outer_table_expression_data.table_name;
            const bool allow_table_paths = outer_scope->context->getSettingsRef()[Setting::enable_table_namespaces];
            if (numberOfPartsMatchingTableName(identifier, 0, outer_table_name, allow_table_paths) == identifier_column_qualifier_parts)
                return true;
            if (!outer_table_expression_data.database_name.empty() && path_start == outer_table_expression_data.database_name
                && numberOfPartsMatchingTableName(identifier, 1, outer_table_name, allow_table_paths) + 1 == identifier_column_qualifier_parts)
                return true;
        }
    }

    return false;
}

bool IdentifierResolver::tryBindIdentifierToTableExpression(const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node,
    const IdentifierResolveScope & scope)
{
    auto table_expression_node_type = table_expression_node->getNodeType();

    if (table_expression_node_type != QueryTreeNodeType::TABLE &&
        table_expression_node_type != QueryTreeNodeType::TABLE_FUNCTION &&
        table_expression_node_type != QueryTreeNodeType::QUERY &&
        table_expression_node_type != QueryTreeNodeType::UNION)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
        "Unexpected table expression. Expected table, table function, query or union node. Actual {}. In scope {}",
        table_expression_node->formatASTForErrorMessage(),
        scope.scope_node->formatASTForErrorMessage());

    const auto & table_expression_data = scope.getTableExpressionDataOrThrow(table_expression_node);

    /// The names of this table expression are lower-cased: so is an identifier written in a scope that does not lower-case them.
    if (table_expression_data.lower_case_column_keys && hasUpperCaseASCII(identifier_lookup.identifier))
        return tryBindIdentifierToTableExpression(lowerCaseLookup(identifier_lookup), table_expression_node, scope);

    const auto & identifier = identifier_lookup.identifier;
    const auto & path_start = identifier.getParts().front();

    const auto & table_name = table_expression_data.table_name;
    const auto & database_name = table_expression_data.database_name;

    /** A materialized CTE is registered under an internal temporary table name, but queries refer to it
      * by its CTE name, which is visible in the same way as a table name. Every place that decides whether
      * an identifier binds to a table expression has to know that name, otherwise a column of another table
      * expression is not qualified enough to be distinguished from the CTE columns, and a qualifier that
      * matches both the CTE and a table is not reported as ambiguous.
      */
    std::string_view materialized_cte_name;
    if (const auto * table_node = table_expression_node->as<TableNode>())
        if (table_node->isMaterializedCTE())
            materialized_cte_name = table_node->getMaterializedCTE()->cte_name;

    const bool allow_table_paths = scope.context->getSettingsRef()[Setting::enable_table_namespaces];

    if (identifier_lookup.isTableExpressionLookup())
    {
        size_t parts_size = identifier_lookup.identifier.getPartsSize();
        if (parts_size != 1 && parts_size != 2 && !allow_table_paths)
            throw Exception(ErrorCodes::INVALID_IDENTIFIER,
                "Expected identifier '{}' to contain 1 or 2 parts to be resolved as table expression. In scope {}",
                identifier_lookup.identifier.getFullName(),
                table_expression_node->formatASTForErrorMessage());

        bool name_matches = false;
        if (parts_size == 1 && path_start == table_name)
            name_matches = true;
        else if (parts_size == 1 && !materialized_cte_name.empty() && path_start == materialized_cte_name)
            name_matches = true;
        else if (parts_size > 1)
        {
            IdentifierView identifier_view = identifier;
            identifier_view.popFirst();
            name_matches = identifier[0] == database_name && identifier_view.getFullName() == table_name;
        }

        /// Binding has to agree with resolution, which hides the name of an aliased table expression
        /// from the qualifier of a matcher as well, see `tableNameIsHiddenByAlias`. It may resolve outer aliases,
        /// so it is asked only once the name matches.
        return name_matches && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, parts_size, scope);
    }

    if (table_expression_data.hasFullIdentifierName(IdentifierView(identifier)) || table_expression_data.canBindIdentifier(IdentifierView(identifier)))
        return true;

    if (identifier.getPartsSize() == 1)
        return false;

    if (size_t consumed = numberOfPartsMatchingTableName(identifier, 0, table_name, allow_table_paths);
        consumed > 0 && consumed < identifier.getPartsSize()
        && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, consumed /*identifier_column_qualifier_parts*/, scope))
        return true;

    if (table_expression_node->hasAlias() && path_start == table_expression_node->getAlias())
        return true;

    /// `tableNameIsHiddenByAlias` may resolve outer aliases, so it is asked only once the name matches.
    if (!materialized_cte_name.empty() && path_start == materialized_cte_name
        && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, 1 /*identifier_column_qualifier_parts*/, scope))
        return true;

    if (identifier.getPartsSize() == 2)
        return false;

    if (!database_name.empty() && identifier[0] == database_name)
    {
        size_t consumed = numberOfPartsMatchingTableName(identifier, 1, table_name, allow_table_paths);
        if (consumed > 0 && 1 + consumed < identifier.getPartsSize()
            && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, 1 + consumed /*identifier_column_qualifier_parts*/, scope))
            return true;
    }

    return false;
}

bool IdentifierResolver::tryBindIdentifierToTableExpressions(const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node_to_ignore,
    const IdentifierResolveScope & scope)
{
    bool can_bind_identifier_to_table_expression = false;

    for (const auto & [table_expression_node, _] : scope.table_expression_node_to_data)
    {
        if (table_expression_node.get() == table_expression_node_to_ignore.get())
            continue;

        /// The columns of a hidden SEMI/ANTI JOIN side are not visible here, so they must not make a
        /// name of the preserved side ambiguous: otherwise `SELECT *` over `t1 LEFT SEMI JOIN t2` with
        /// a column `a` on both sides would keep the only surviving column named `t1.a`, and an outer
        /// query could no longer refer to it as `a` although `t2` is not part of the result at all.
        if (isTableExpressionHiddenBySemiAntiJoin(table_expression_node.get(), scope))
            continue;

        can_bind_identifier_to_table_expression = tryBindIdentifierToTableExpression(identifier_lookup, table_expression_node, scope);
        if (can_bind_identifier_to_table_expression)
            break;
    }

    return can_bind_identifier_to_table_expression;
}

bool IdentifierResolver::tryBindIdentifierToArrayJoinExpressions(const IdentifierLookup & identifier_lookup, const IdentifierResolveScope & scope)
{
    bool result = false;

    for (const auto & table_expression : scope.registered_table_expression_nodes)
    {
        auto * array_join_node = table_expression->as<ArrayJoinNode>();
        if (!array_join_node)
            continue;

        /// The aliases of an ARRAY JOIN on a hidden SEMI/ANTI JOIN side are not visible here either,
        /// so they must not make a name of the preserved side ambiguous (see `tryBindIdentifierToTableExpressions`).
        if (isTableExpressionHiddenBySemiAntiJoin(table_expression.get(), scope))
            continue;

        for (const auto & array_join_expression : array_join_node->getJoinExpressions())
        {
            auto array_join_expression_alias = array_join_expression->getAlias();
            if (identifier_lookup.identifier.front() == array_join_expression_alias)
                return true;
        }
    }

    return result;
}

IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromStorage(
    const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node,
    const AnalysisTableExpressionData & table_expression_data,
    IdentifierResolveScope & scope,
    size_t identifier_column_qualifier_parts)
{
    const auto & identifier = identifier_lookup.identifier;

    auto identifier_without_column_qualifier = identifier;
    identifier_without_column_qualifier.popFirst(identifier_column_qualifier_parts);

    /** Compound identifier cannot be resolved directly from storage if storage is not table.
        *
        * Example: SELECT test_table.id.value1.value2 FROM test_table;
        * In table storage column test_table.id.value1.value2 will exists.
        *
        * Example: SELECT test_subquery.compound_expression.value FROM (SELECT compound_expression AS value) AS test_subquery;
        * Here there is no column with name test_subquery.compound_expression.value, and additional wrap in tuple element is required.
        */

    QueryTreeNodePtr result_expression;
    std::optional<CaseInsensitiveResolution::DynamicSubcolumn> dynamic_subcolumn;

    const auto & identifier_full_name = identifier_without_column_qualifier.getFullName();

    /// A dynamic path is read as the query spells it, and the identifier is lower-cased. The path can arrive as
    /// several parts (`j`, `Abc`) or, from a shard, inside one quoted part (`j.Abc`), so look for the separator.
    if (identifier_full_name.contains('.') && table_expression_data.lower_case_column_keys)
        dynamic_subcolumn = CaseInsensitiveResolution::tryGetDynamicSubcolumn(
            identifier_lookup, identifier_column_qualifier_parts, table_expression_data);

    if (dynamic_subcolumn && !dynamic_subcolumn->ambiguous_spellings.empty())
    {
        if (identifier_lookup.allow_ambiguous_join_tree_identifier)
            return IdentifierResolveResult::ambiguousInJoinTree();
        CaseInsensitiveResolution::throwAmbiguousIdentifier(identifier.getFullName(), std::move(dynamic_subcolumn->ambiguous_spellings), scope);
    }

    const auto & subcolumn_full_name = dynamic_subcolumn ? dynamic_subcolumn->name : identifier_full_name;

    auto column_or_subcolumn = tryGetColumnOrSubcolumn(
        subcolumn_full_name, table_expression_data, identifier_lookup, scope, dynamic_subcolumn ? dynamic_subcolumn->dynamic_path_size : 0);
    if (column_or_subcolumn.ambiguous)
        return IdentifierResolveResult::ambiguousInJoinTree();

    result_expression = std::move(column_or_subcolumn.node);

    bool clone_is_needed = true;

    if (!result_expression)
    {
        /// Here we try to create Nested from Array columns with the `identifier` prefix.
        /// For the identifier `x` and columns `x.a Array(String)` and `x.b Array(String)`
        /// we resolve `x` into Nested(a String, b String).
        if (auto nested_function_node = tryResolveIdentifierAsNestedPrefix(
                identifier_without_column_qualifier, table_expression_data, scope.context))
        {
            clone_is_needed = false;
            result_expression = std::move(nested_function_node);
        }
    }

    if (!result_expression)
        return {};

    if (clone_is_needed)
    {
        result_expression = result_expression->clone();
        if (!result_expression->hasOriginalAST() && identifier_lookup.original_ast_node)
            result_expression->setOriginalAST(identifier_lookup.original_ast_node);
    }

    auto qualified_identifier = identifier;

    for (size_t i = 0; i < identifier_column_qualifier_parts; ++i)
    {
        auto qualified_identifier_with_removed_part = qualified_identifier;
        qualified_identifier_with_removed_part.popFirst();

        if (qualified_identifier_with_removed_part.empty())
            break;

        IdentifierLookup column_identifier_lookup = {qualified_identifier_with_removed_part, IdentifierLookupContext::EXPRESSION};
        if (tryBindIdentifierToAliases(column_identifier_lookup, scope))
            break;

        if (table_expression_data.should_qualify_columns &&
            tryBindIdentifierToTableExpressions(column_identifier_lookup, table_expression_node, scope))
            break;

        if (tryBindIdentifierToJoinUsingColumn(column_identifier_lookup, scope))
            break;

        qualified_identifier = std::move(qualified_identifier_with_removed_part);
    }

    auto qualified_identifier_full_name = qualified_identifier.getFullName();

    /// A dynamic path is named as the query spells it.
    if (dynamic_subcolumn)
    {
        size_t path_size = dynamic_subcolumn->dynamic_path_size;
        qualified_identifier_full_name.replace(
            qualified_identifier_full_name.size() - path_size, path_size, dynamic_subcolumn->name, dynamic_subcolumn->name.size() - path_size, path_size);
    }

    node_to_projection_name.emplace(result_expression, std::move(qualified_identifier_full_name));
    // std::cerr << "resolved from storage : " << qualified_identifier.getFullName() << " as " << result_expression->dumpTree() << std::endl;

    return { .resolved_identifier = result_expression, .resolve_place = IdentifierResolvePlace::JOIN_TREE };
}

IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromTableExpression(const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node,
    IdentifierResolveScope & scope)
{
    auto table_expression_node_type = table_expression_node->getNodeType();

    if (table_expression_node_type != QueryTreeNodeType::TABLE &&
        table_expression_node_type != QueryTreeNodeType::TABLE_FUNCTION &&
        table_expression_node_type != QueryTreeNodeType::QUERY &&
        table_expression_node_type != QueryTreeNodeType::UNION)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Unexpected table expression. Expected table, table function, query or union node. Actual {}. In scope {}",
            table_expression_node->formatASTForErrorMessage(),
            scope.scope_node->formatASTForErrorMessage());

    auto & table_expression_data = scope.getTableExpressionDataOrThrow(table_expression_node);

    /// The names of this table expression are lower-cased: so is an identifier written in a scope that does not lower-case them.
    if (table_expression_data.lower_case_column_keys && hasUpperCaseASCII(identifier_lookup.identifier))
        return tryResolveIdentifierFromTableExpression(lowerCaseLookup(identifier_lookup), table_expression_node, scope);

    const auto & identifier = identifier_lookup.identifier;
    const auto & path_start = identifier.getParts().front();

    const bool allow_table_paths = scope.context->getSettingsRef()[Setting::enable_table_namespaces];

    if (identifier_lookup.isTableExpressionLookup())
    {
        size_t parts_size = identifier_lookup.identifier.getPartsSize();
        if (parts_size != 1 && parts_size != 2 && !allow_table_paths)
            throw Exception(ErrorCodes::INVALID_IDENTIFIER,
                "Expected identifier '{}' to contain 1 or 2 parts to be resolved as table expression. In scope {}",
                identifier_lookup.identifier.getFullName(),
                table_expression_node->formatASTForErrorMessage());

        const auto & table_name = table_expression_data.table_name;
        const auto & database_name = table_expression_data.database_name;

        /** The qualifier of a matcher (`t.*`) is looked up here after the expression lookup misses, so the
          * name of an aliased table expression has to be hidden on this path as well; otherwise the setting
          * would change `t.col` but keep the old meaning of `t.*` in the very same query.
          */
        /// It may resolve outer aliases, so it is asked only once the name matches.
        const auto name_is_hidden_by_alias = [&]
        {
            return tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, parts_size, scope);
        };

        if (numberOfPartsMatchingTableName(identifier, 0, table_name, allow_table_paths) == parts_size && !name_is_hidden_by_alias())
            return { .resolved_identifier = table_expression_node, .resolve_place = IdentifierResolvePlace::JOIN_TREE };
        if (parts_size > 1 && !database_name.empty() && path_start == database_name
            && numberOfPartsMatchingTableName(identifier, 1, table_name, allow_table_paths) + 1 == parts_size
            && !name_is_hidden_by_alias())
            return { .resolved_identifier = table_expression_node, .resolve_place = IdentifierResolvePlace::JOIN_TREE };

        /** A materialized CTE is stored under an internal temporary table name, but it has to be addressable
          * by its CTE name in the same way as by a table name. The qualifier of a qualified matcher is looked
          * up as a table expression after the expression lookup misses, so without this the matcher variant
          * of a materialized CTE reference is not resolved.
          * Example: WITH cte AS MATERIALIZED (SELECT 42 AS id) SELECT cte.* FROM cte;
          */
        if (parts_size == 1 && table_expression_node_type == QueryTreeNodeType::TABLE)
        {
            const auto * table_node = table_expression_node->as<TableNode>();
            if (table_node->isMaterializedCTE() && path_start == table_node->getMaterializedCTE()->cte_name
                && !name_is_hidden_by_alias())
                return { .resolved_identifier = table_expression_node, .resolve_place = IdentifierResolvePlace::JOIN_TREE };
        }

        /// longer identifiers fall through to CTE/parent-scope/catalog resolution, which handle table paths
        return {};
    }

    /** Compatibility setting: when enabled, multi-part identifiers prefer the alias-prefix
      * strip path over `hasFullIdentifierName` / subcolumn lookup. This restores the
      * old-analyzer convention where `b.id` against a table aliased `b` resolves to the
      * `id` column even when the table also has a same-named subcolumn or when a
      * sibling subquery exposes an asterisk-renamed `b.id` column.
      */
    if (scope.context->getSettingsRef()[Setting::analyzer_compatibility_prefer_alias_over_subcolumn]
        && identifier.getPartsSize() > 1)
    {
        const auto & table_name_compat = table_expression_data.table_name;
        const size_t table_name_parts = numberOfPartsMatchingTableName(identifier, 0, table_name_compat, allow_table_paths);
        const bool prefix_matches_table_name = table_name_parts > 0 && table_name_parts < identifier.getPartsSize()
            && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, table_name_parts /*identifier_column_qualifier_parts*/, scope);
        const bool prefix_matches_alias
            = table_expression_node->hasAlias() && path_start == table_expression_node->getAlias();
        /** A materialized CTE is stored under an internal temporary table name, so its `table_name` never
          * matches the qualifier the user wrote. Its visible CTE name is a qualifier carrier just like a
          * table name or an alias, and it has to take part in this compatibility path as well, otherwise
          * `cte.id` prefers a same-named subcolumn of the CTE while the equivalent shape with a regular CTE
          * or a table alias prefers the qualified column.
          */
        bool prefix_matches_cte_name = false;
        if (table_expression_node_type == QueryTreeNodeType::TABLE)
        {
            const auto * table_node = table_expression_node->as<TableNode>();
            prefix_matches_cte_name = table_node->isMaterializedCTE()
                && path_start == table_node->getMaterializedCTE()->cte_name
                && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, 1 /*identifier_column_qualifier_parts*/, scope);
        }
        /// An alias or a CTE name is a single qualifier part and takes priority over a table path (`ns.t`)
        if (prefix_matches_alias || prefix_matches_cte_name)
        {
            auto alias_prefix_result = tryResolveIdentifierFromStorage(
                identifier_lookup, table_expression_node, table_expression_data, scope,
                1 /*identifier_column_qualifier_parts*/);
            if (alias_prefix_result.resolved_identifier || alias_prefix_result.ambiguous_in_join_tree)
                return alias_prefix_result;
        }

        if (prefix_matches_table_name)
        {
            auto table_prefix_result = tryResolveIdentifierFromStorage(
                identifier_lookup, table_expression_node, table_expression_data, scope,
                table_name_parts /*identifier_column_qualifier_parts*/);
            if (table_prefix_result.resolved_identifier || table_prefix_result.ambiguous_in_join_tree)
                return table_prefix_result;
        }
    }

     /** If identifier first part binds to some column start or table has full identifier name. Then we can try to find whole identifier in table.
       * 1. Try to bind identifier first part to column in table, if true get full identifier from table or return nothing.
       * 2. Try to bind identifier first part to storage alias, then identifier first parts to table name (a table path takes as many parts as it has components), if true remove them and try to get the rest of the identifier from table or return nothing.
       * Storage alias works for subquery, table function as well.
       * 3. Try to bind identifier first parts to database name and table name, if true remove them and try to get the rest of the identifier from table or return nothing.
       */
    if (table_expression_data.hasFullIdentifierName(IdentifierView(identifier)))
        return tryResolveIdentifierFromStorage(identifier_lookup, table_expression_node, table_expression_data, scope, 0 /*identifier_column_qualifier_parts*/);

    if (table_expression_data.canBindIdentifier(IdentifierView(identifier)))
    {
        /** This check is insufficient to determine whether and identifier can be resolved from table expression.
          * A further check will be performed in `tryResolveIdentifierFromStorage` to see if we have such a subcolumn.
          * When the subcolumn cannot be found, the lookup returns nothing, so another table expression is tried.
          * Example: `SELECT t.t from (SELECT 1 as t) AS a FULL JOIN (SELECT 1 as t) as t ON a.t = t.t;`
          * Initially, we will try to resolve t.t from `a` because `t.` is bound to `1 as t`. However, as it is not a nested column, we will need to resolve it from the second table expression.
          */
        auto lookup_result = tryResolveIdentifierFromStorage(identifier_lookup, table_expression_node, table_expression_data, scope, 0 /*identifier_column_qualifier_parts*/);
        if (lookup_result.resolved_identifier || lookup_result.ambiguous_in_join_tree)
            return lookup_result;
    }

    if (identifier.getPartsSize() == 1)
        return {};

    const auto & table_name = table_expression_data.table_name;
    const auto & database_name = table_expression_data.database_name;

    /** A qualifier that matches this table expression does not own the identifier: a miss returns nothing, so that
      * a database-qualified reading, another table expression, or a parent scope is tried.
      * Example: SELECT db1.db1.id FROM db1.db1;
      * Example: SELECT (SELECT db1.tbl.id FROM db2.db1 LIMIT 1) FROM db1.tbl;
      */
    /// An alias is a single qualifier part; a table path ("ns.t") consumes as many parts as it has components.
    const bool prefix_matches_alias = table_expression_node->hasAlias() && path_start == table_expression_node->getAlias();
    const size_t table_name_parts = numberOfPartsMatchingTableName(identifier, 0, table_name, allow_table_paths);
    const bool prefix_matches_table_name = table_name_parts > 0 && table_name_parts < identifier.getPartsSize()
        && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, table_name_parts /*identifier_column_qualifier_parts*/, scope);

    /// The alias is tried first, the table path only if the alias lookup finds nothing.
    if (prefix_matches_alias)
    {
        auto lookup_result = tryResolveIdentifierFromStorage(
            identifier_lookup, table_expression_node, table_expression_data, scope, 1 /*identifier_column_qualifier_parts*/);

        if (lookup_result.resolved_identifier || lookup_result.ambiguous_in_join_tree)
            return lookup_result;
    }

    /// A one-part table name equal to the alias is the lookup above.
    if (prefix_matches_table_name && !(prefix_matches_alias && table_name_parts == 1))
    {
        auto lookup_result = tryResolveIdentifierFromStorage(
            identifier_lookup, table_expression_node, table_expression_data, scope, table_name_parts /*identifier_column_qualifier_parts*/);

        if (lookup_result.resolved_identifier || lookup_result.ambiguous_in_join_tree)
            return lookup_result;
    }

    if (table_expression_node_type == QueryTreeNodeType::TABLE)
    {
        auto * table_node = table_expression_node->as<TableNode>();
        if (table_node->isMaterializedCTE() && path_start == table_node->getMaterializedCTE()->cte_name
            && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, 1 /*identifier_column_qualifier_parts*/, scope))
        {
            auto lookup_result = tryResolveIdentifierFromStorage(
                identifier_lookup,
                table_expression_node,
                table_expression_data,
                scope,
                1 /*identifier_column_qualifier_parts*/);

            if (lookup_result.resolved_identifier || lookup_result.ambiguous_in_join_tree)
                return lookup_result;
        }
    }

    if (identifier.getPartsSize() == 2)
        return {};

    if (!database_name.empty() && path_start == database_name)
    {
        if (size_t consumed = numberOfPartsMatchingTableName(identifier, 1, table_name, allow_table_paths);
            consumed > 0 && consumed + 1 < identifier.getPartsSize()
            && !tableNameIsHiddenByAlias(identifier_lookup, table_expression_node, consumed + 1 /*identifier_column_qualifier_parts*/, scope))
            return tryResolveIdentifierFromStorage(identifier_lookup, table_expression_node, table_expression_data, scope, consumed + 1 /*identifier_column_qualifier_parts*/);
    }

    return {};
}

String IdentifierResolver::describeTableExpressionForErrorMessage(
    const TableExpressionNodePtr & table_expression_node,
    const AnalysisTableExpressionData & table_expression_data)
{
    /// Name the table an alias refers to, so that a lost comma in `FROM date_dim AS dt, store_sales item`
    /// is visible from "cannot be resolved from table with name item (an alias of store_sales)".
    String table_expression_source = table_expression_data.table_expression_description;
    if (table_expression_data.table_expression_name.empty())
        return table_expression_source;

    table_expression_source += " with name " + table_expression_data.table_expression_name;

    /// Use the CTE name instead of the generated `_materialized_cte_<name>_<rng>` of a materialized CTE.
    String underlying_name = table_expression_data.table_name;
    if (const auto * table_node = table_expression_node->as<TableNode>())
        if (table_node->isMaterializedCTE())
            underlying_name = table_node->getMaterializedCTE()->cte_name;

    const bool name_is_an_alias = !underlying_name.empty()
        && table_expression_data.table_expression_name != underlying_name
        && table_expression_data.table_expression_name != table_expression_data.database_name + "." + underlying_name;

    if (name_is_an_alias)
        table_expression_source += " (an alias of " + underlying_name + ")";

    return table_expression_source;
}

IdentifierResolver::QualifyingTableExpression IdentifierResolver::tryFindTableExpressionByQualifier(
    const Identifier & identifier,
    const IdentifierResolveScope & scope)
{
    const size_t parts_size = identifier.getPartsSize();
    if (parts_size < 2)
        return {};

    const auto & path_start = identifier[0];

    /// The longest qualifier wins: database and table over the whole scope chain first, then an alias, table path or materialized CTE name.
    for (const bool database_and_table : {true, false})
    {
        if (database_and_table && parts_size < 3)
            continue;

        for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
        {
            TableExpressionNodePtr join_tree_node = current_scope->expression_join_tree_node;
            if (!join_tree_node)
                if (const auto * query_node = current_scope->scope_node->as<QueryNode>(); query_node && query_node->getJoinTreeNode())
                    join_tree_node = query_node->getJoinTreeNodeTyped();
            if (!join_tree_node)
                continue;

            const bool allow_table_paths = current_scope->context->getSettingsRef()[Setting::enable_table_namespaces];

            for (const auto & table_expression_node : extractTableExpressions(join_tree_node))
            {
                auto it = current_scope->table_expression_node_to_data.find(table_expression_node);
                if (it == current_scope->table_expression_node_to_data.end())
                    continue;

                const auto & data = it->second;

                bool matches = false;
                if (database_and_table)
                {
                    if (!data.database_name.empty() && path_start == data.database_name)
                    {
                        const size_t consumed = numberOfPartsMatchingTableName(identifier, 1, data.table_name, allow_table_paths);
                        matches = consumed > 0 && consumed + 1 < parts_size;
                    }
                }
                else
                {
                    matches = table_expression_node->hasAlias() && path_start == table_expression_node->getAlias();

                    if (!matches)
                    {
                        const size_t consumed = numberOfPartsMatchingTableName(identifier, 0, data.table_name, allow_table_paths);
                        matches = consumed > 0 && consumed < parts_size;
                    }

                    if (!matches)
                        if (const auto * table_node = table_expression_node->as<TableNode>())
                            matches = table_node->isMaterializedCTE() && path_start == table_node->getMaterializedCTE()->cte_name;
                }

                if (matches)
                    return {table_expression_node, &data};
            }
        }
    }

    return {};
}

static QueryTreeNodePtr checkIsMissedObjectJSONSubcolumn(const QueryTreeNodePtr & left_resolved_identifier,
                                                  const QueryTreeNodePtr & right_resolved_identifier)
{
    if (left_resolved_identifier && right_resolved_identifier && left_resolved_identifier->getNodeType() == QueryTreeNodeType::CONSTANT
        && right_resolved_identifier->getNodeType() == QueryTreeNodeType::CONSTANT)
    {
        auto & left_resolved_column = left_resolved_identifier->as<ConstantNode &>();
        auto & right_resolved_column = right_resolved_identifier->as<ConstantNode &>();
        if (left_resolved_column.getValueStringRepresentation() == "NULL" && right_resolved_column.getValueStringRepresentation() == "NULL")
            return left_resolved_identifier;
    }
    else if (left_resolved_identifier && left_resolved_identifier->getNodeType() == QueryTreeNodeType::CONSTANT)
    {
        auto & left_resolved_column = left_resolved_identifier->as<ConstantNode &>();
        if (left_resolved_column.getValueStringRepresentation() == "NULL")
            return left_resolved_identifier;
    }
    else if (right_resolved_identifier && right_resolved_identifier->getNodeType() == QueryTreeNodeType::CONSTANT)
    {
        auto & right_resolved_column = right_resolved_identifier->as<ConstantNode &>();
        if (right_resolved_column.getValueStringRepresentation() == "NULL")
            return right_resolved_identifier;
    }
    return {};
}

static JoinTableSide choseSideForEqualIdenfifiersFromJoin(
    const ColumnNode & left_resolved_identifier_column,
    const ColumnNode & right_resolved_identifier_column,
    const std::string & identifier_path_part)
{
    const auto & left_column_source_alias = left_resolved_identifier_column.getColumnSource()->getAlias();
    const auto & right_column_source_alias = right_resolved_identifier_column.getColumnSource()->getAlias();

    /** If column from right table was resolved using alias, we prefer column from right table.
        *
        * Example: SELECT dummy FROM system.one JOIN system.one AS A ON A.dummy = system.one.dummy;
        *
        * If alias is specified for left table, and alias is not specified for right table and identifier was resolved
        * without using left table alias, we prefer column from right table.
        *
        * Example: SELECT dummy FROM system.one AS A JOIN system.one ON A.dummy = system.one.dummy;
        *
        * Otherwise we prefer column from left table.
        */
    bool column_resolved_using_right_alias = identifier_path_part == right_column_source_alias;
    bool column_resolved_without_using_left_alias = !left_column_source_alias.empty()
                                                    && right_column_source_alias.empty()
                                                    && identifier_path_part != left_column_source_alias;

    if (column_resolved_using_right_alias || column_resolved_without_using_left_alias)
        return JoinTableSide::Right;

    return JoinTableSide::Left;
}

/** A subquery, union or table function without an alias cannot be referenced by name.
  *
  * Exceptions are the table expressions that have a name of their own: a CTE, a parameterized view, and a view that was
  * inlined as a subquery (its name is kept in the table expression data, see `QueryAnalyzer::inlineViewSubqueryIfNeeded`).
  *
  * `ARRAY JOIN` is transparent for this purpose: it keeps the columns of the table expression it wraps, and an
  * array-joined column is a column of that table expression, so it is qualifiable only if the wrapped table
  * expression is. The column source of an array-joined column is the `ArrayJoinNode` itself, hence the unwrapping.
  */
static QueryTreeNodePtr getUnaliasedSubqueryOrTableFunctionTableExpression(const QueryTreeNodePtr & table_expression, const IdentifierResolveScope & scope)
{
    if (!table_expression || table_expression->hasAlias())
        return nullptr;

    switch (table_expression->getNodeType())
    {
        case QueryTreeNodeType::QUERY:
            if (!table_expression->as<QueryNode &>().getCTEName().empty())
                return nullptr;
            break;
        case QueryTreeNodeType::UNION:
            if (!table_expression->as<UnionNode &>().getCTEName().empty())
                return nullptr;
            break;
        case QueryTreeNodeType::TABLE_FUNCTION:
            if (table_expression->as<TableFunctionNode &>().isParameterizedView())
                return nullptr;
            break;
        case QueryTreeNodeType::ARRAY_JOIN:
            return getUnaliasedSubqueryOrTableFunctionTableExpression(table_expression->as<ArrayJoinNode &>().getTableExpressionNode(), scope);
        default:
            return nullptr;
    }

    /// An inlined view is a subquery named by the view. The table expression data is kept in the query scope that owns
    /// the table expression, while the active scope can be a nested one (e.g. a lambda scope), so look through the
    /// enclosing scopes.
    const auto table_expression_key = static_pointer_cast<ITableExpressionNode>(table_expression);
    for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
    {
        if (auto it = current_scope->table_expression_node_to_data.find(table_expression_key);
            it != current_scope->table_expression_node_to_data.end())
        {
            if (!it->second.table_name.empty())
                return nullptr;
            break;
        }
    }

    return table_expression;
}

/** Returns true if the column is a key of a `JOIN ... USING` in the join tree: one of the columns the `USING` key is
  * merged from. Such a column is owned by the join result, which exposes the merged key under its bare name. Qualifying
  * the table expression the column comes from does not make the merged key qualifiable, so an alias of that table
  * expression would not resolve an ambiguity of the key either.
  *
  * Example: SELECT k FROM (SELECT 1 AS k) INNER JOIN (SELECT 1 AS k) AS r USING (k), (SELECT 2 AS k) AS o;
  */
static bool isJoinUsingKeyColumn(const IQueryTreeNode * join_tree_node, const ColumnNode & column_node, const IdentifierResolveScope & scope)
{
    if (!join_tree_node)
        return false;

    if (const auto * join_node = join_tree_node->as<JoinNode>())
    {
        if (join_node->isUsingJoinExpression())
        {
            const String name_key = CaseInsensitiveResolution::getNameKey(column_node.getColumnName(), scope);

            for (const auto & using_node : join_node->getJoinExpression()->as<const ListNode &>().getNodes())
            {
                const auto * using_column_node = using_node->as<ColumnNode>();
                if (!using_column_node || CaseInsensitiveResolution::getNameKey(using_column_node->getColumnName(), scope) != name_key)
                    continue;

                const auto & using_expression = using_column_node->getExpression();
                if (!using_expression)
                    continue;

                for (const auto & argument : using_expression->as<const ListNode &>().getNodes())
                {
                    const auto * argument_column_node = argument->as<ColumnNode>();
                    if (argument_column_node
                        && argument_column_node->getColumnName() == column_node.getColumnName()
                        && argument_column_node->getColumnSourceOrNull() == column_node.getColumnSourceOrNull())
                        return true;
                }
            }
        }

        return isJoinUsingKeyColumn(join_node->getLeftTableExpressionNode().get(), column_node, scope)
            || isJoinUsingKeyColumn(join_node->getRightTableExpressionNode().get(), column_node, scope);
    }

    if (const auto * cross_join_node = join_tree_node->as<CrossJoinNode>())
    {
        for (const auto & table_expression : cross_join_node->getTableExpressions())
            if (isJoinUsingKeyColumn(table_expression.get(), column_node, scope))
                return true;
        return false;
    }

    if (const auto * array_join_node = join_tree_node->as<ArrayJoinNode>())
        return isJoinUsingKeyColumn(array_join_node->getTableExpressionNode().get(), column_node, scope);

    return false;
}

QueryTreeNodePtr IdentifierResolver::getUnaliasedSubqueryOrTableFunctionSource(const QueryTreeNodePtr & resolved_expression, const IdentifierResolveScope & scope)
{
    if (const auto * column_node = resolved_expression->as<ColumnNode>())
    {
        const auto * nearest_query_scope = scope.getNearestQueryScope();
        const auto * nearest_query_node = nearest_query_scope ? nearest_query_scope->scope_node->as<QueryNode>() : nullptr;
        if (nearest_query_node && isJoinUsingKeyColumn(nearest_query_node->getJoinTreeNode().get(), *column_node, *nearest_query_scope))
            return nullptr;

        return getUnaliasedSubqueryOrTableFunctionTableExpression(column_node->getColumnSourceOrNull(), scope);
    }

    /// Subcolumns and `Nested` columns are resolved into functions (`getSubcolumn`, `nested`) over the actual columns.
    if (const auto * function_node = resolved_expression->as<FunctionNode>())
    {
        for (const auto & argument : function_node->getArguments().getNodes())
        {
            if (auto column_source = getUnaliasedSubqueryOrTableFunctionSource(argument, scope))
                return column_source;
        }
    }

    return nullptr;
}

/** Returns true if the table expression is an operand of the `PASTE JOIN`, directly or through nested `PASTE JOIN`s.
  * Equally named columns of such operands are rejected by `QueryAnalyzer::checkDuplicateTableNamesOrAliasForPasteJoin`
  * or reported as ambiguous, while a subquery behind `ARRAY JOIN` or another kind of join escapes that validation and
  * would let `single_join_prefer_left_table` silently pick a side.
  *
  * Example: SELECT x FROM (SELECT [1] AS arr) ARRAY JOIN arr AS x PASTE JOIN (SELECT 0 AS x);
  */
static bool isPasteJoinOperand(const JoinNode * paste_join_node, const IQueryTreeNode * table_expression)
{
    for (const auto & operand : {paste_join_node->getLeftTableExpressionNode(), paste_join_node->getRightTableExpressionNode()})
    {
        if (operand.get() == table_expression)
            return true;

        if (const auto * operand_join_node = operand->as<JoinNode>();
            operand_join_node && operand_join_node->getKind() == JoinKind::Paste && isPasteJoinOperand(operand_join_node, table_expression))
            return true;
    }

    return false;
}

QueryTreeNodePtr IdentifierResolver::getUnaliasedTableExpressionRequiringAlias(
    const QueryTreeNodePtr & first_resolved_expression,
    const QueryTreeNodePtr & second_resolved_expression,
    const JoinNode * combining_join_node,
    const IdentifierResolveScope & scope)
{
    bool combined_by_paste_join = combining_join_node && combining_join_node->getKind() == JoinKind::Paste;
    for (const auto * resolved_expression : {&first_resolved_expression, &second_resolved_expression})
    {
        auto unaliased_table_expression = getUnaliasedSubqueryOrTableFunctionSource(*resolved_expression, scope);
        if (!unaliased_table_expression)
            continue;

        if (combined_by_paste_join
            && unaliased_table_expression->getNodeType() == QueryTreeNodeType::QUERY
            && isPasteJoinOperand(combining_join_node, unaliased_table_expression.get()))
            continue;

        return unaliased_table_expression;
    }

    return nullptr;
}

/** An identifier that resolves to a column of several table expressions of a join can be pinned to one of them only by
  * qualifying it with the name or alias of that table expression. A subquery, union or table function without an alias
  * has no such name, so with `joined_subquery_requires_alias` enabled the ambiguity is reported as a missing alias
  * instead of being reported as a plain ambiguity or silently resolved by `single_join_prefer_left_table` or by
  * `choseSideForEqualIdenfifiersFromJoin`.
  *
  * This is the only situation where the missing alias matters: an identifier that resolves from a single table
  * expression does not need to be qualified, so no alias is required for it.
  *
  * Returns the unaliased table expression that makes the identifier unqualifiable, or `nullptr` when no alias is required.
  */
static QueryTreeNodePtr getUnaliasedTableExpressionOfAmbiguousIdentifier(
    const QueryTreeNodePtr & join_node,
    const QueryTreeNodePtr & first_resolved_identifier,
    const QueryTreeNodePtr & second_resolved_identifier,
    const IdentifierResolveScope & scope)
{
    if (!scope.context->getSettingsRef()[Setting::joined_subquery_requires_alias])
        return nullptr;

    return IdentifierResolver::getUnaliasedTableExpressionRequiringAlias(
        first_resolved_identifier, second_resolved_identifier, join_node->as<const JoinNode>(), scope);
}

[[noreturn]] static void throwAliasRequiredForAmbiguousIdentifier(
    const IdentifierLookup & identifier_lookup,
    const QueryTreeNodePtr & join_node,
    const QueryTreeNodePtr & unaliased_table_expression,
    const IdentifierResolveScope & scope)
{
    throw Exception(ErrorCodes::ALIAS_REQUIRED,
        "{} ambiguous identifier '{}' cannot be qualified: no alias for subquery or table function {}. "
        "In scope {} (set joined_subquery_requires_alias = 0 to disable restriction)",
        join_node->formatASTForErrorMessage(),
        identifier_lookup.identifier.getFullName(),
        unaliased_table_expression->formatASTForErrorMessage(),
        scope.scope_node->formatASTForErrorMessage());
}

/** A qualifier that is the alias of one table expression and the table name of another refers to the
  * alias: an alias replaces the table name of the table expression it is given to, which is how the old
  * analyzer and other SQL implementations read it. Returns the side the qualifier is an alias of, or
  * nothing unless exactly one side is qualified by an alias and the other by a table name.
  *
  * Example: `SELECT t1.rev FROM t0 AS t1 INNER JOIN t2 ON ... INNER JOIN t1 AS right_1 ON ...`, where
  * `t1` is at once the alias of `t0` and the name of the third table of the query. Without the
  * precedence the two readings are equally good and the identifier is reported as ambiguous.
  *
  * A table name is whatever the table expression is visible as in the query, the same set of carriers
  * `tryBindIdentifierToTableExpression` and `qualifierBindsToJoinSubtree` bind a qualifier to: the name
  * of a table or of a temporary table, the name of a CTE a subquery or union stands for, and the name of
  * a materialized CTE, which is registered under an internal temporary table name.
  *
  * The resolved identifiers are the columns themselves or, for a subcolumn of a subquery projection or of
  * an `ALIAS` column and for a nested path of a compound expression, `getSubcolumn` / `tupleElement`
  * wrappers around them, and for a `Nested` prefix a `nested` function of the columns under the prefix;
  * the wrappers are peeled, so that `SELECT t1.x.y ...` is treated like `t1.x`.
  *
  * Any other pair of readings - a column of a subquery that is literally named `b.id`, two tables of the
  * same name in different databases, ... - is left alone, ambiguous as before.
  */
static std::optional<JoinTableSide> choseSideByQualifierAliasFromJoin(
    const QueryTreeNodePtr & left_resolved_identifier,
    const QueryTreeNodePtr & right_resolved_identifier,
    const Identifier & identifier,
    const IdentifierResolveScope & scope)
{
    const auto & qualifier = identifier.front();
    const bool allow_table_paths = scope.context->getSettingsRef()[Setting::enable_table_namespaces];

    auto get_column_source = [](QueryTreeNodePtr resolved_identifier) -> TableExpressionNodePtr
    {
        while (const auto * function = resolved_identifier->as<FunctionNode>())
        {
            const auto & function_name = function->getFunctionName();
            const auto & arguments = function->getArguments().getNodes();

            /// `nested(names, column_1, ..., column_n)` over the columns of a `Nested` prefix of one table expression.
            if (function_name == "nested")
            {
                if (arguments.size() < 2)
                    return nullptr;

                resolved_identifier = arguments[1];
                continue;
            }

            if ((function_name != "getSubcolumn" && function_name != "tupleElement") || arguments.empty())
                return nullptr;

            resolved_identifier = arguments.front();
        }

        const auto * column = resolved_identifier->as<ColumnNode>();
        return column ? column->getColumnSourceOrNull() : nullptr;
    };

    auto resolved_by_alias = [&](const TableExpressionNodePtr & source)
    {
        return source && source->hasAlias() && source->getAlias() == qualifier;
    };

    auto resolved_by_table_name = [&](const TableExpressionNodePtr & source)
    {
        if (!source)
            return false;

        auto it = scope.table_expression_node_to_data.find(source);
        if (it == scope.table_expression_node_to_data.end())
            return false;

        /// A table name that consumes the whole identifier leaves no part for a column.
        const size_t consumed = numberOfPartsMatchingTableName(identifier, 0, it->second.table_name, allow_table_paths);
        if (consumed > 0 && consumed < identifier.getPartsSize())
            return true;

        if (const auto * table_node = source->as<TableNode>())
            if (table_node->isMaterializedCTE() && table_node->getMaterializedCTE()->cte_name == qualifier)
                return true;

        return false;
    };

    auto left_source = get_column_source(left_resolved_identifier);
    auto right_source = get_column_source(right_resolved_identifier);

    if (resolved_by_alias(left_source) && resolved_by_table_name(right_source))
        return JoinTableSide::Left;

    if (resolved_by_alias(right_source) && resolved_by_table_name(left_source))
        return JoinTableSide::Right;

    return {};
}

IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromCrossJoin(const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node,
    IdentifierResolveScope & scope)
{
    const auto & from_cross_join_node = table_expression_node->as<const CrossJoinNode &>();
    bool prefer_left_table = scope.joins_count == 1 && scope.context->getSettingsRef()[Setting::single_join_prefer_left_table];

    IdentifierResolveResult resolve_result;
    size_t num_tables = from_cross_join_node.getChildren().size();
    for (size_t i = 0; i < num_tables; ++i)
    {
        auto expr = from_cross_join_node.getTableExpressionTypedAt(i);
        auto identifier = tryResolveIdentifierFromJoinTreeNode(identifier_lookup, expr, scope);
        if (identifier.ambiguous_in_join_tree)
            return identifier;
        if (!identifier)
            continue;

        if (!resolve_result)
        {
            resolve_result = std::move(identifier);
            continue;
        }

        if (!identifier_lookup.isExpressionLookup())
            throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                "{} ambiguous identifier {}. In scope {}",
                table_expression_node->formatASTForErrorMessage(),
                identifier_lookup.dump(),
                scope.scope_node->formatASTForErrorMessage());

        if (resolve_result.resolved_identifier->isEqual(*identifier.resolved_identifier, IQueryTreeNode::CompareOptions{.compare_aliases = false}))
        {
            /** Two structurally equal table expressions still hold different rows of the result: a cross join pairs
              * every row of one operand with every row of the other, so which operand the identifier binds to is
              * observable. `choseSideForEqualIdenfifiersFromJoin` below picks that operand by which of the two carries
              * an alias, so for an unaliased subquery or table function the result would depend on an alias that
              * cannot be written for it. Require the alias, exactly as for the plainly ambiguous case below.
              */
            if (auto unaliased_table_expression = getUnaliasedTableExpressionOfAmbiguousIdentifier(table_expression_node, resolve_result.resolved_identifier, identifier.resolved_identifier, scope))
            {
                /// A tolerant lookup lets an alias of the same name take over the ambiguous identifier instead.
                if (identifier_lookup.allow_ambiguous_join_tree_identifier)
                    return IdentifierResolveResult::ambiguousInJoinTree();
                throwAliasRequiredForAmbiguousIdentifier(identifier_lookup, table_expression_node, unaliased_table_expression, scope);
            }

            const auto & identifier_path_part = identifier_lookup.identifier.front();
            auto * left_resolved_identifier_column = resolve_result.resolved_identifier->as<ColumnNode>();
            auto * right_resolved_identifier_column = identifier.resolved_identifier->as<ColumnNode>();

            if (left_resolved_identifier_column && right_resolved_identifier_column)
            {
                auto resolved_side = choseSideForEqualIdenfifiersFromJoin(*left_resolved_identifier_column, *right_resolved_identifier_column, identifier_path_part);
                if (resolved_side == JoinTableSide::Right)
                    resolve_result = identifier;
            }
        }
        else if (auto qualifier_alias_side = identifier_lookup.identifier.isShort()
                     ? std::optional<JoinTableSide>{}
                     : choseSideByQualifierAliasFromJoin(
                         resolve_result.resolved_identifier, identifier.resolved_identifier, identifier_lookup.identifier, scope))
        {
            if (*qualifier_alias_side == JoinTableSide::Right)
                resolve_result = identifier;
        }
        else
        {
            if (auto unaliased_table_expression = getUnaliasedTableExpressionOfAmbiguousIdentifier(table_expression_node, resolve_result.resolved_identifier, identifier.resolved_identifier, scope))
            {
                /// A tolerant lookup lets an alias of the same name take over the ambiguous identifier instead.
                if (identifier_lookup.allow_ambiguous_join_tree_identifier)
                    return IdentifierResolveResult::ambiguousInJoinTree();
                throwAliasRequiredForAmbiguousIdentifier(identifier_lookup, table_expression_node, unaliased_table_expression, scope);
            }

            if (!prefer_left_table)
            {
                if (identifier_lookup.allow_ambiguous_join_tree_identifier)
                    return IdentifierResolveResult::ambiguousInJoinTree();

                throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                    "{} ambiguous identifier '{}'. In scope {}",
                    table_expression_node->formatASTForErrorMessage(),
                    identifier_lookup.identifier.getFullName(),
                    scope.scope_node->formatASTForErrorMessage());
            }
        }
    }

    return resolve_result;
}

/// Compare resolved identifiers considering columns that become nullable after JOIN
static bool resolvedIdenfiersFromJoinAreEquals(
    const QueryTreeNodePtr & left_resolved_identifier,
    const QueryTreeNodePtr & right_resolved_identifier,
    const IdentifierResolveScope & scope)
{
    auto left_original_node = ReplaceColumnsVisitor::findTransitiveReplacement(left_resolved_identifier, scope.join_columns_with_changed_types);
    const auto & left_resolved_to_compare = left_original_node ? left_original_node : left_resolved_identifier;

    auto right_original_node = ReplaceColumnsVisitor::findTransitiveReplacement(right_resolved_identifier, scope.join_columns_with_changed_types);
    const auto & right_resolved_to_compare = right_original_node ? right_original_node : right_resolved_identifier;

    return left_resolved_to_compare->isEqual(*right_resolved_to_compare, IQueryTreeNode::CompareOptions{.compare_aliases = false});
}

/** For an INNER JOIN with an ON expression, an unqualified identifier that resolves to a column on
  * both sides is not truly ambiguous when the two columns are equated by a top-level `equals` conjunct
  * of the ON condition: every joined row then has equal values on both sides, so resolving to either
  * side yields the same result.
  *
  * This holds only for INNER joins (for OUTER joins the non-preserved side becomes default/NULL on
  * unmatched rows) and only when the equality is reachable through a chain of `and` (an equality under
  * `or` does not guarantee equal values), so we recurse through `and` and require a direct `equals` of
  * the two resolved columns.
  *
  * Example: SELECT id FROM a INNER JOIN b ON a.id = b.id;
  */
static bool innerJoinKeyColumnsAreEquated(
    const JoinNode & join_node,
    const QueryTreeNodePtr & left_resolved_identifier,
    const QueryTreeNodePtr & right_resolved_identifier)
{
    if (join_node.getKind() != JoinKind::Inner || !join_node.isOnJoinExpression())
        return false;

    if (left_resolved_identifier->getNodeType() != QueryTreeNodeType::COLUMN
        || right_resolved_identifier->getNodeType() != QueryTreeNodeType::COLUMN)
        return false;

    const auto compare_options = IQueryTreeNode::CompareOptions{.compare_aliases = false};

    /// `ColumnNode::isEqual` compares the column source too, so this distinguishes `a.id` from `b.id`.
    const auto is_equi_key = [&](const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
    {
        return (lhs->isEqual(*left_resolved_identifier, compare_options) && rhs->isEqual(*right_resolved_identifier, compare_options))
            || (lhs->isEqual(*right_resolved_identifier, compare_options) && rhs->isEqual(*left_resolved_identifier, compare_options));
    };

    QueryTreeNodes conjuncts;
    conjuncts.push_back(join_node.getJoinExpression());

    while (!conjuncts.empty())
    {
        auto node = conjuncts.back();
        conjuncts.pop_back();

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            continue;

        const auto & function_name = function_node->getFunctionName();
        const auto & arguments = function_node->getArguments().getNodes();

        if (function_name == "and")
            conjuncts.insert(conjuncts.end(), arguments.begin(), arguments.end());
        /// `isNotDistinctFrom` (`<=>`) is a join-key carrier for the planner just like `equals`
        /// (see `PlannerJoins.cpp`), and it is even stronger here: a surviving row either has the
        /// same non-NULL value on both sides, or `NULL` on both sides.
        else if ((function_name == "equals" || function_name == "isNotDistinctFrom") && arguments.size() == 2
            && is_equi_key(arguments[0], arguments[1]))
            return true;
    }

    return false;
}

/* Creates a projection expression for columns specified in JOIN USING clause.
 *
 * In SQL, when joining tables with USING(column_name), the result should contain only one
 * column with that name, not separate columns from each table. This function creates the
 * appropriate expression to merge/select the correct column value based on the join type.
 *
 * The USING column node contains a list of expressions - one from each joined table that
 * matches the USING column name. This function determines which expression(s) to use:
 *
 * - For RIGHT JOIN: Uses only the column from the right table (last in the list)
 * - For LEFT JOIN/INNER JOIN: Uses column(s) from the left table(s), ignoring the right
 * - For FULL JOIN: Combines all columns using firstNonDefault() to get the first non-NULL value
 *
 * Example, for "SELECT id FROM t1 FULL JOIN t2 USING (id)"
 * this creates "SELECT firstNonDefault(t1.id, t2.id) AS id FROM ..." to coalesce the values appropriately.
 */
QueryTreeNodePtr createProjectionForUsing(const ColumnNode & using_column_node, JoinKind join_kind, IdentifierResolveScope & scope, std::optional<JoinTableSide> preserved_side);

QueryTreeNodePtr createProjectionForUsing(const ColumnNode & using_column_node, JoinKind join_kind, IdentifierResolveScope & scope, std::optional<JoinTableSide> preserved_side)
{
    const auto & using_expression = using_column_node.getExpression();
    if (!using_expression)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected list of expressions for USING column {}, but got nullptr", using_column_node.getColumnName());

    auto arguments = using_expression->as<const ListNode &>().getNodes();

    if (arguments.size() < 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected at least 2 arguments for USING projection, but got {}", arguments.size());

    /** When a disabled `semi_join_include_columns_from_both_sides` / `anti_join_include_columns_from_both_sides` hides one side of the JOIN, the
      * visible `USING` key must keep the preserved side's own type: widening it to the `USING`
      * supertype would expose the type of a table that is not part of the result at all.
      * The preserved side never needs `join_use_nulls` either - a `SEMI`/`ANTI` JOIN only preserves
      * rows of that side, so nothing of it can become NULL - so the conversion is skipped entirely.
      */
    if (!preserved_side)
    {
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            auto resolved_side = (i + 1 == arguments.size()) ? JoinTableSide::Right : JoinTableSide::Left;
            auto converted_argument = IdentifierResolver::convertJoinedColumnTypeToNullIfNeeded(arguments[i], using_column_node.getResultType(), join_kind, resolved_side, scope);
            if (converted_argument)
                arguments[i] = converted_argument;
        }
    }

    if (preserved_side == JoinTableSide::Right)
        return arguments.back();

    if (join_kind == JoinKind::Right)
        return arguments.back();

    if (join_kind != JoinKind::Full)
        arguments.pop_back();

    if (arguments.size() == 1)
        return arguments.front();

    String function_name("firstNonDefault");

    auto function_node = std::make_shared<FunctionNode>(function_name);
    function_node->getArguments().getNodes() = std::move(arguments);

    auto merge_function = FunctionFactory::instance().get(function_name, scope.context);
    function_node->resolveAsFunction(merge_function->build(function_node->getArgumentColumns()));
    function_node->setAlias(using_column_node.getColumnName());

    return function_node;
}

SemiAntiJoinSideChecker::SemiAntiJoinSideChecker(
    const JoinNode & join_node,
    JoinStrictness strictness,
    JoinKind kind,
    const ContextPtr & context,
    const IQueryTreeNode * resolving_join_on_expression)
{
    is_semi = strictness == JoinStrictness::Semi;
    is_anti = strictness == JoinStrictness::Anti;
    if (!is_semi && !is_anti)
        return;

    const auto & settings = context->getSettingsRef();
    const bool skip_non_preserved_side = (is_semi && !settings[Setting::semi_join_include_columns_from_both_sides])
        || (is_anti && !settings[Setting::anti_join_include_columns_from_both_sides]);
    skip_left = skip_non_preserved_side && isRight(kind);
    skip_right = skip_non_preserved_side && isLeft(kind);

    /// An inner JOIN's ON expression needs both sides of that inner join. An ancestor may only
    /// relax the restriction for the ancestor side which contains that inner JOIN; relaxing the
    /// other side would expose a sibling table outside the current ON expression.
    if (resolving_join_on_expression)
    {
        if (resolving_join_on_expression == &join_node)
        {
            skip_left = false;
            skip_right = false;
            return;
        }

        if (skip_left && joinSubtreeContains(join_node.getLeftTableExpressionNode().get(), resolving_join_on_expression))
            skip_left = false;
        if (skip_right && joinSubtreeContains(join_node.getRightTableExpressionNode().get(), resolving_join_on_expression))
            skip_right = false;
    }
}

bool SemiAntiJoinSideChecker::shouldSkipSide(JoinTableSide side) const
{
    return (skip_left && side == JoinTableSide::Left) || (skip_right && side == JoinTableSide::Right);
}

std::optional<JoinTableSide> SemiAntiJoinSideChecker::preservedSideOrNone() const
{
    if (skip_left)
        return JoinTableSide::Right;
    if (skip_right)
        return JoinTableSide::Left;
    return {};
}

bool IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(
    const IQueryTreeNode * table_expression_node,
    const IdentifierResolveScope & scope)
{
    const auto & settings = scope.context->getSettingsRef();
    if (settings[Setting::semi_join_include_columns_from_both_sides] && settings[Setting::anti_join_include_columns_from_both_sides])
        return false;

    const auto * nearest_query_scope = scope.getNearestQueryScope();
    if (!nearest_query_scope)
        return false;

    const auto * query_node = nearest_query_scope->scope_node->as<QueryNode>();
    if (!query_node || !query_node->getJoinTreeNode())
        return false;

    /// Follow the path from the root of the join tree down to the table expression. Every SEMI/ANTI
    /// JOIN on that path hides the side which contains the table expression if the compatibility
    /// setting says so, unless its own ON expression is being resolved (`SemiAntiJoinSideChecker`).
    const IQueryTreeNode * current = query_node->getJoinTreeNode().get();
    while (current && current != table_expression_node)
    {
        if (const auto * join_node = current->as<JoinNode>())
        {
            const auto * left = join_node->getLeftTableExpressionNode().get();
            const auto * right = join_node->getRightTableExpressionNode().get();
            const bool is_from_left = joinSubtreeContains(left, table_expression_node);
            const bool is_from_right = !is_from_left && joinSubtreeContains(right, table_expression_node);
            if (!is_from_left && !is_from_right)
                return false;

            SemiAntiJoinSideChecker checker(*join_node, join_node->getStrictness(), join_node->getKind(), scope.context, scope.resolving_join_on_expression);
            if (checker.shouldSkipSide(is_from_left ? JoinTableSide::Left : JoinTableSide::Right))
                return true;

            current = is_from_left ? left : right;
        }
        else if (const auto * cross_join_node = current->as<CrossJoinNode>())
        {
            const IQueryTreeNode * next = nullptr;
            for (const auto & table_expression : cross_join_node->getTableExpressions())
            {
                if (joinSubtreeContains(table_expression.get(), table_expression_node))
                {
                    next = table_expression.get();
                    break;
                }
            }
            current = next;
        }
        else if (const auto * array_join_node = current->as<ArrayJoinNode>())
        {
            current = array_join_node->getTableExpressionNode().get();
        }
        else
        {
            return false;
        }
    }

    return false;
}

void SemiAntiJoinSideChecker::throwIfTableAccessDenied(
    JoinTableSide side,
    const IQueryTreeNode & node_for_error_message,
    const IQueryTreeNode & scope_node) const
{
    if (!shouldSkipSide(side))
        return;

    const char * join_type_str = is_semi ? "SEMI" : "ANTI";
    const char * side_str = side == JoinTableSide::Left ? "left" : "right";
    throw Exception(ErrorCodes::SEMI_ANTI_JOIN_COLUMN_ACCESS_DENIED,
        "Cannot access columns from the {} side of {} JOIN in this context. Expression {} is not available. In scope {}",
        side_str,
        join_type_str,
        node_for_error_message.formatASTForErrorMessage(),
        scope_node.formatASTForErrorMessage());
}


/// Whether the leading parts of the identifier name a table expression of the subtree, read as `binding` says.
/// The database-qualified readings are weaker and must not compete with a successful alias / table-name resolution.
///
/// The name of a table expression that carries an alias can be hidden from the qualifier
/// (`analyzer_alias_hides_table_name`, see `tableNameIsHiddenByAlias`). A hidden name is not a qualifier
/// here either: pruning the other side of the JOIN on the strength of a name that cannot resolve anything
/// would leave the identifier without a match in this scope and hand it to an enclosing one, so a valid
/// same-scope column of the pruned side would lose to a correlated reference. The new setting only removes
/// the inner-table interpretation; it never promotes a parent scope over the current one.
static bool qualifierBindsToJoinSubtree(
    const TableExpressionNodePtr & join_tree_node,
    const IdentifierLookup & identifier_lookup,
    const IdentifierResolveScope & scope,
    QualifierBinding binding)
{
    if (!join_tree_node)
        return false;

    const auto & identifier = identifier_lookup.identifier;
    const auto & qualifier = identifier.front();

    if (qualifier.empty())
        return false;

    if (binding == QualifierBinding::TableName && join_tree_node->hasAlias() && join_tree_node->getAlias() == qualifier)
        return true;

    switch (join_tree_node->getNodeType())
    {
        case QueryTreeNodeType::JOIN:
        {
            const auto & join = join_tree_node->as<JoinNode &>();
            return qualifierBindsToJoinSubtree(join.getLeftTableExpressionNodeTyped(), identifier_lookup, scope, binding)
                || qualifierBindsToJoinSubtree(join.getRightTableExpressionNodeTyped(), identifier_lookup, scope, binding);
        }
        case QueryTreeNodeType::CROSS_JOIN:
        {
            const auto & cross = join_tree_node->as<CrossJoinNode &>();
            size_t num_tables = cross.getChildren().size();
            for (size_t i = 0; i < num_tables; ++i)
            {
                auto expr = cross.getTableExpressionTypedAt(i);
                if (qualifierBindsToJoinSubtree(expr, identifier_lookup, scope, binding))
                    return true;
            }
            return false;
        }
        case QueryTreeNodeType::ARRAY_JOIN:
        {
            const auto & arr = join_tree_node->as<ArrayJoinNode &>();
            return qualifierBindsToJoinSubtree(arr.getTableExpressionNodeTyped(), identifier_lookup, scope, binding);
        }
        default:
            break;
    }

    auto it = scope.table_expression_node_to_data.find(join_tree_node);
    if (it == scope.table_expression_node_to_data.end())
        return false;
    const bool allow_table_paths = scope.context->getSettingsRef()[Setting::enable_table_namespaces];
    if (binding != QualifierBinding::TableName)
    {
        if (it->second.database_name.empty() || it->second.database_name != qualifier)
            return false;

        const size_t consumed = numberOfPartsMatchingTableName(identifier, 1, it->second.table_name, allow_table_paths);
        const bool binds = (binding == QualifierBinding::DatabaseAndTableNameRescue || identifier_lookup.isTableExpressionLookup())
            ? consumed > 0
            : consumed > 0 && 1 + consumed < identifier.getPartsSize();
        return binds
            && !IdentifierResolver::tableNameIsHiddenByAlias(
                identifier_lookup, join_tree_node, 1 + consumed /*identifier_column_qualifier_parts*/, scope);
    }

    /// Neither the table name nor the visible name of a materialized CTE is a qualifier while the alias
    /// of this table expression hides it.
    /// An expression needs a part left for the column; a table lookup is the whole qualifier.
    const size_t consumed = numberOfPartsMatchingTableName(identifier, 0, it->second.table_name, allow_table_paths);
    if (consumed > 0 && (identifier_lookup.isTableExpressionLookup() || consumed < identifier.getPartsSize())
        && !IdentifierResolver::tableNameIsHiddenByAlias(
            identifier_lookup, join_tree_node, consumed /*identifier_column_qualifier_parts*/, scope))
        return true;

    /// A materialized CTE is registered under its internal temporary table name;
    /// the name visible to queries is the CTE name, and it qualifies like a table name.
    if (const auto * table_node = join_tree_node->as<TableNode>())
        if (table_node->isMaterializedCTE() && table_node->getMaterializedCTE()->cte_name == qualifier
            && !IdentifierResolver::tableNameIsHiddenByAlias(
                identifier_lookup, join_tree_node, 1 /*identifier_column_qualifier_parts*/, scope))
            return true;

    return false;
}

IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromJoin(const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node,
    IdentifierResolveScope & scope)
{
    const auto & from_join_node = table_expression_node->as<const JoinNode &>();
    JoinKind join_kind = from_join_node.getKind();
    JoinStrictness join_strictness = from_join_node.getStrictness();

    bool join_node_in_resolve_process = scope.table_expressions_in_resolve_process.contains(table_expression_node.get());
    /// The names are compared as `CaseInsensitiveResolution::getNameKey` returns them.
    std::unordered_map<std::string, ColumnNodePtr> join_using_column_name_to_column_node;

    if (scope.allow_resolve_from_using && !join_node_in_resolve_process && from_join_node.isUsingJoinExpression())
    {
        auto & join_using_list = from_join_node.getJoinExpression()->as<ListNode &>();
        for (auto & join_using_node : join_using_list.getNodes())
        {
            auto & column_node = join_using_node->as<ColumnNode &>();
            join_using_column_name_to_column_node.emplace(
                CaseInsensitiveResolution::getNameKey(column_node.getColumnName(), scope), std::static_pointer_cast<ColumnNode>(join_using_node));
        }
    }

    SemiAntiJoinSideChecker side_checker(from_join_node, join_strictness, join_kind, scope.context, scope.resolving_join_on_expression);
    /// Set when one side of this JOIN is hidden because `semi_join_include_columns_from_both_sides` / `anti_join_include_columns_from_both_sides` is disabled.
    const auto using_preserved_side = side_checker.preservedSideOrNone();
    std::optional<JoinTableSide> denied_qualified_access;

    bool ambiguous_in_join_tree = false;
    auto try_resolve_identifier_from_join_tree_node = [&](const TableExpressionNodePtr & join_tree_node, bool may_be_override_by_using_column, JoinTableSide side)
    {
        if (side_checker.shouldSkipSide(side))
        {
            const bool is_table_lookup = identifier_lookup.isTableExpressionLookup();
            const bool is_qualified_expr = identifier_lookup.isExpressionLookup()
                && identifier_lookup.identifier.getPartsSize() > 1;
            /// A fully qualified reference names the skipped table just as well as an alias or a bare
            /// table name does, so it must be attributed to the skipped side too. Otherwise the
            /// reference degrades to `UNKNOWN_IDENTIFIER`, which a statically-dead `if(false, ...)`
            /// branch silently folds away instead of reporting the access violation.
            /// The `db.table` prefix takes two parts, so it is the whole identifier of a table
            /// expression lookup (`db.table.*` is looked up by its qualifier `db.table`), while an
            /// expression lookup needs a third part for the column name (`db.table.column`).
            const size_t min_database_qualified_parts = is_table_lookup ? 2 : 3;
            const bool binds_qualifier = qualifierBindsToJoinSubtree(join_tree_node, identifier_lookup, scope, QualifierBinding::TableName)
                || (identifier_lookup.identifier.getPartsSize() >= min_database_qualified_parts
                    && qualifierBindsToJoinSubtree(join_tree_node, identifier_lookup, scope, QualifierBinding::DatabaseAndTableName));
            if ((is_table_lookup || is_qualified_expr) && binds_qualifier)
                denied_qualified_access = side;
            return QueryTreeNodePtr{};
        }
        /// scope.join_using_columns holds raw pointers to this stack-local map. The pop must run
        /// even if tryResolveIdentifierFromJoinTreeNode throws: an UNKNOWN_IDENTIFIER from a
        /// statically-dead if/multiIf branch is caught and swallowed during resolution, and a
        /// leftover pointer would dangle once this frame unwinds.
        bool pushed = false;
        if (may_be_override_by_using_column && !join_using_column_name_to_column_node.empty())
        {
            scope.join_using_columns.push_back(&join_using_column_name_to_column_node);
            pushed = true;
        }
        SCOPE_EXIT({ if (pushed) scope.join_using_columns.pop_back(); });

        auto res = tryResolveIdentifierFromJoinTreeNode(identifier_lookup, join_tree_node, scope);
        ambiguous_in_join_tree |= res.ambiguous_in_join_tree;

        return std::move(res.resolved_identifier);
    };

    /** When analyzer_compatibility_resolve_alias_prefix_over_subcolumn is enabled,
      * if the leading part of a compound identifier binds as a qualifier (alias / table name)
      * to exactly one side of the JOIN, restrict resolution to that side, otherwise try both.
      *
      * For example (table `t2` has columns `id Int, b Tuple(id Int)`):
      * `SELECT * FROM t2 a LEFT JOIN (SELECT * FROM t2 a) b ON a.id = b.id;`
      *
      * Here `b.id` in the ON condition is ambiguous:
      * it can be the `id` column of the right subquery aliased as `b`,
      * or it can be the Tuple subcolumn `b.id` of column `b` from the left table `t2 a`.
      *
      * Without this check both sides resolve successfully and the query fails with `AMBIGUOUS_IDENTIFIER`.
      * With setting enabled we prefer alias prefix, so try resolve `b.id` only from the right side.
      */
    bool prefer_alias = scope.context->getSettingsRef()[Setting::analyzer_compatibility_prefer_alias_over_subcolumn];
    bool binds_left = true;
    bool binds_right = true;
    if (prefer_alias && identifier_lookup.isExpressionLookup() && identifier_lookup.identifier.getPartsSize() > 1)
    {
        binds_left = qualifierBindsToJoinSubtree(from_join_node.getLeftTableExpressionNodeTyped(), identifier_lookup, scope, QualifierBinding::TableName);
        binds_right = qualifierBindsToJoinSubtree(from_join_node.getRightTableExpressionNodeTyped(), identifier_lookup, scope, QualifierBinding::TableName);
    }

    QueryTreeNodePtr left_resolved_identifier = nullptr;
    QueryTreeNodePtr right_resolved_identifier = nullptr;
    if (binds_left || !binds_right)
        left_resolved_identifier = try_resolve_identifier_from_join_tree_node(from_join_node.getLeftTableExpressionNodeTyped(), join_kind == JoinKind::Right, JoinTableSide::Left);
    if (!binds_left || binds_right)
        right_resolved_identifier = try_resolve_identifier_from_join_tree_node(from_join_node.getRightTableExpressionNodeTyped(), join_kind != JoinKind::Right, JoinTableSide::Right);

    if (ambiguous_in_join_tree)
        return IdentifierResolveResult::ambiguousInJoinTree();

    /** The alias / table-name qualifier can restrict resolution to one side while the identifier is
      * actually a database-qualified reference (`db.table.column`) to the pruned side (the same token
      * is the table name of one side and the database name of the other). The database-qualified
      * interpretation must not compete with a successful alias / table-name resolution — that would
      * turn the precedence the setting establishes into `AMBIGUOUS_IDENTIFIER` — so it is attempted
      * only when the restricted side produced no result.
      */
    if (binds_left != binds_right && !left_resolved_identifier && !right_resolved_identifier)
    {
        if (binds_left && qualifierBindsToJoinSubtree(from_join_node.getRightTableExpressionNodeTyped(), identifier_lookup, scope, QualifierBinding::DatabaseAndTableNameRescue))
            right_resolved_identifier = try_resolve_identifier_from_join_tree_node(from_join_node.getRightTableExpressionNodeTyped(), join_kind != JoinKind::Right, JoinTableSide::Right);
        else if (binds_right && qualifierBindsToJoinSubtree(from_join_node.getLeftTableExpressionNodeTyped(), identifier_lookup, scope, QualifierBinding::DatabaseAndTableNameRescue))
            left_resolved_identifier = try_resolve_identifier_from_join_tree_node(from_join_node.getLeftTableExpressionNodeTyped(), join_kind == JoinKind::Right, JoinTableSide::Left);

        if (ambiguous_in_join_tree)
            return IdentifierResolveResult::ambiguousInJoinTree();
    }

    /// Report the access violation only after every remaining preserved-side interpretation has
    /// failed: a skipped-side alias or table name equal to the database part of a fully qualified
    /// `db.table.column` reference must not deny the reference while the database-qualified
    /// fallback above can still resolve it from the preserved side.
    if (!left_resolved_identifier && !right_resolved_identifier && denied_qualified_access)
    {
        side_checker.throwIfTableAccessDenied(*denied_qualified_access, *table_expression_node, *scope.scope_node);
    }

    if (!identifier_lookup.isExpressionLookup())
    {
        if (left_resolved_identifier && right_resolved_identifier)
            throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                "{} ambiguous identifier {}. In scope {}",
                table_expression_node->formatASTForErrorMessage(),
                identifier_lookup.dump(),
                scope.scope_node->formatASTForErrorMessage());

        if (!left_resolved_identifier && !right_resolved_identifier)
            return {};

        return {
                .resolved_identifier = left_resolved_identifier ? left_resolved_identifier : right_resolved_identifier,
                .resolve_place = IdentifierResolvePlace::JOIN_TREE
            };
    }

    auto check_nested_column_not_in_using = [&](const QueryTreeNodePtr & node)
    {
        /** tldr: When an identifier is resolved into the function `nested` or `getSubcolumn`, and
          * some column in its argument is in the USING list and its type has to be updated, we throw an error to avoid overcomplication.
          *
          * Identifiers can be resolved into functions in case of nested or subcolumns.
          * For example `t.t.t` can be resolved into `getSubcolumn(t, 't.t')` function in case of `t` is `Tuple`.
          * So, `t` in USING list is resolved from JOIN itself and has supertype of columns from left and right table.
          * But `t` in `getSubcolumn` argument is still resolved from table and we need to update its type.
          *
          * Example:
          *
          * SELECT t.t FROM (
          *     SELECT ((1, 's'), 's') :: Tuple(t Tuple(t UInt32, s1 String), s1 String) as t
          * ) AS a FULL JOIN (
          *     SELECT ((1, 's'), 's') :: Tuple(t Tuple(t Int32, s2 String), s2 String) as t
          * ) AS b USING t;
          *
          * Result type of `t` is `Tuple(Tuple(Int64, String), String)` (different type and no names for subcolumns),
          * so it may be tricky to have a correct type for `t.t` that is resolved into getSubcolumn(t, 't').
          *
          * It can be more complicated in case of Nested subcolumns, in that case in query:
          *     SELECT t FROM ... JOIN ... USING (t.t)
          * Here, `t` is resolved into function `nested(['t', 's'], t.t, t.s) so, `t.t` should be from JOIN and `t.s` should be from table.
          *
          * Updating type accordingly is pretty complicated, so just forbid such cases.
          *
          * While it still may work for storages that support selecting subcolumns directly without `getSubcolumn` function:
          *     SELECT t, t.t, toTypeName(t), toTypeName(t.t) FROM t1 AS a FULL JOIN t2 AS b USING t.t;
          * We just support it as a best-effort: `t` will have original type from table, but `t.t` will have super-type from JOIN.
          * Probably it's good to prohibit such cases as well, but it's not clear how to check it in general case.
          */
        if (node->getNodeType() != QueryTreeNodeType::FUNCTION)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected node type {}, expected function node", node->getNodeType());

        const auto & function_node = node->as<FunctionNode &>();
        auto is_column_node = [](const auto & argument) { return argument->getNodeType() == QueryTreeNodeType::COLUMN; };
        if (function_node.getFunctionName() == "firstNonDefault" && std::ranges::all_of(function_node.getArguments().getNodes(), is_column_node))
            return;

        const auto & function_argument_nodes = function_node.getArguments().getNodes();
        for (const auto & argument_node : function_argument_nodes)
        {
            if (argument_node->getNodeType() == QueryTreeNodeType::COLUMN)
            {
                const auto & column_name = argument_node->as<ColumnNode &>().getColumnName();
                if (join_using_column_name_to_column_node.contains(CaseInsensitiveResolution::getNameKey(column_name, scope)))
                    throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                        "Cannot select subcolumn for identifier '{}' while joining using column '{}'",
                            identifier_lookup.identifier, column_name);
            }
            else if (argument_node->getNodeType() == QueryTreeNodeType::CONSTANT)
            {
                continue;
            }
            else
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected node type {} for argument node in {}",
                    argument_node->getNodeType(), node->formatASTForErrorMessage());
            }
        }
    };

    std::optional<JoinTableSide> resolved_side;
    QueryTreeNodePtr resolved_identifier;

    auto convert_resolved_result_type_if_needed = [](
        const QueryTreeNodePtr & resolved_identifier_candidate,
        const std::unordered_map<std::string, ColumnNodePtr> & using_column_name_to_column_node,
        QueryTreeNodePtr & resolve_result,
        IdentifierResolveScope & current_scope,
        std::unordered_map<QueryTreeNodePtr, ProjectionName> & projection_name_mapping)
    {
        auto & resolved_column = resolved_identifier_candidate->as<ColumnNode &>();
        auto using_column_node_it = using_column_name_to_column_node.find(
            CaseInsensitiveResolution::getNameKey(resolved_column.getColumnName(), current_scope));
        if (using_column_node_it == using_column_name_to_column_node.end())
            return;

        const auto & using_column_list = using_column_node_it->second->as<ColumnNode &>().getExpressionOrThrow()->as<const ListNode &>();
        auto matches_using_column = [&](const auto & node) { return node->isEqual(*resolved_identifier_candidate); };
        if (std::ranges::none_of(using_column_list.getNodes(), matches_using_column))
            return;

        auto current_type = resolved_column.getColumnType();
        auto result_type = using_column_node_it->second->getColumnType();

        /// Current column is Nullable from a previous OUTER JOIN but the USING supertype is not:
        /// keep the supertype's value type and re-apply nullability. Safe variant leaves a type
        /// that cannot be inside Nullable (e.g. Dynamic) as-is instead of throwing.
        if (isNullableOrLowCardinalityNullable(current_type) && !isNullableOrLowCardinalityNullable(result_type))
            result_type = makeNullableOrLowCardinalityNullableSafe(result_type);

        if (!result_type->equals(*current_type))
        {
            auto resolved_column_clone = std::static_pointer_cast<ColumnNode>(resolved_column.clone());

            resolved_column_clone->setColumnType(result_type);

            auto projection_name_it = projection_name_mapping.find(resolved_identifier_candidate);
            if (projection_name_it != projection_name_mapping.end())
            {
                projection_name_mapping[resolved_column_clone] = projection_name_it->second;
            }

            resolve_result = std::move(resolved_column_clone);

            if (!resolve_result->isEqual(*using_column_node_it->second))
                current_scope.join_columns_with_changed_types[resolve_result] = using_column_node_it->second;
        }
    };

    /// If columns from left or right table were missed Object(Nullable('json')) subcolumns, they will be replaced
    /// to ConstantNode(NULL), which can't be cast to ColumnNode, so we resolve it here.
    if (auto missed_subcolumn_identifier = checkIsMissedObjectJSONSubcolumn(left_resolved_identifier, right_resolved_identifier))
        return { .resolved_identifier = missed_subcolumn_identifier, .resolve_place = IdentifierResolvePlace::JOIN_TREE };

    if (left_resolved_identifier && right_resolved_identifier)
    {
        auto using_column_node_it = join_using_column_name_to_column_node.end();
        if (left_resolved_identifier->getNodeType() == QueryTreeNodeType::COLUMN && right_resolved_identifier->getNodeType() == QueryTreeNodeType::COLUMN)
        {
            auto & left_resolved_column = left_resolved_identifier->as<ColumnNode &>();
            auto & right_resolved_column = right_resolved_identifier->as<ColumnNode &>();
            const String left_name_key = CaseInsensitiveResolution::getNameKey(left_resolved_column.getColumnName(), scope);
            if (left_name_key == CaseInsensitiveResolution::getNameKey(right_resolved_column.getColumnName(), scope))
                using_column_node_it = join_using_column_name_to_column_node.find(left_name_key);
        }
        else
        {
            if (left_resolved_identifier->getNodeType() != QueryTreeNodeType::COLUMN)
                check_nested_column_not_in_using(left_resolved_identifier);
            if (right_resolved_identifier->getNodeType() != QueryTreeNodeType::COLUMN)
                check_nested_column_not_in_using(right_resolved_identifier);

            if (left_resolved_identifier->hasAlias())
                using_column_node_it = join_using_column_name_to_column_node.find(
                    CaseInsensitiveResolution::getNameKey(left_resolved_identifier->getAlias(), scope));

        }

        if (using_column_node_it != join_using_column_name_to_column_node.end())
        {
            const auto & using_column_node = using_column_node_it->second->as<const ColumnNode &>();
            resolved_identifier = createProjectionForUsing(using_column_node, join_kind, scope, using_preserved_side);
        }
        else if (resolvedIdenfiersFromJoinAreEquals(left_resolved_identifier, right_resolved_identifier, scope))
        {
            /** Equal lineage is not equal values: an OUTER JOIN default-fills the side that did not match, so the side
              * chosen below is observable. `choseSideForEqualIdenfifiersFromJoin` picks it by which side carries an
              * alias, so for an unaliased subquery or table function the result would depend on an alias that cannot
              * be written for it. Require the alias, exactly as for the plainly ambiguous case below.
              */
            if (auto unaliased_table_expression = getUnaliasedTableExpressionOfAmbiguousIdentifier(table_expression_node, left_resolved_identifier, right_resolved_identifier, scope))
            {
                /// A tolerant lookup lets an alias of the same name take over the ambiguous identifier instead.
                if (identifier_lookup.allow_ambiguous_join_tree_identifier)
                    return IdentifierResolveResult::ambiguousInJoinTree();
                throwAliasRequiredForAmbiguousIdentifier(identifier_lookup, table_expression_node, unaliased_table_expression, scope);
            }

            const auto & identifier_path_part = identifier_lookup.identifier.front();
            auto * left_resolved_identifier_column = left_resolved_identifier->as<ColumnNode>();
            auto * right_resolved_identifier_column = right_resolved_identifier->as<ColumnNode>();

            if (left_resolved_identifier_column && right_resolved_identifier_column)
            {
                resolved_side = choseSideForEqualIdenfifiersFromJoin(*left_resolved_identifier_column, *right_resolved_identifier_column, identifier_path_part);
                resolved_identifier = (resolved_side == JoinTableSide::Left) ? left_resolved_identifier : right_resolved_identifier;
            }
            else
            {
                resolved_side = JoinTableSide::Left;
                resolved_identifier = left_resolved_identifier;
            }
        }
        else if (auto qualifier_alias_side = identifier_lookup.identifier.isShort()
                     ? std::optional<JoinTableSide>{}
                     : choseSideByQualifierAliasFromJoin(
                         left_resolved_identifier, right_resolved_identifier, identifier_lookup.identifier, scope))
        {
            resolved_side = qualifier_alias_side;
            resolved_identifier = (resolved_side == JoinTableSide::Left) ? left_resolved_identifier : right_resolved_identifier;
        }
        else if (identifier_lookup.identifier.isShort()
            && innerJoinKeyColumnsAreEquated(from_join_node, left_resolved_identifier, right_resolved_identifier))
        {
            /// The column is an equated key of an INNER JOIN, so both sides carry the same value.
            /// Resolve to the left side, exactly as `single_join_prefer_left_table` would, so that this
            /// only turns a previously-thrown ambiguity into the same result the default already gives.
            ///
            /// Restricted to unqualified (one-part) identifiers: this is a relaxation for a bare column
            /// name that binds to both sides, and it must not change how qualified or subcolumn paths
            /// (e.g. `SELECT p.q FROM t INNER JOIN u AS p ON t.p.q = p.q`, where `p.q` is both a left
            /// subcolumn and a right column) resolve.
            resolved_side = JoinTableSide::Left;
            resolved_identifier = left_resolved_identifier;
        }
        else
        {
            if (auto unaliased_table_expression = getUnaliasedTableExpressionOfAmbiguousIdentifier(table_expression_node, left_resolved_identifier, right_resolved_identifier, scope))
            {
                /// A tolerant lookup lets an alias of the same name take over the ambiguous identifier instead.
                if (identifier_lookup.allow_ambiguous_join_tree_identifier)
                    return IdentifierResolveResult::ambiguousInJoinTree();
                throwAliasRequiredForAmbiguousIdentifier(identifier_lookup, table_expression_node, unaliased_table_expression, scope);
            }

            if (scope.joins_count == 1 && scope.context->getSettingsRef()[Setting::single_join_prefer_left_table])
            {
                resolved_side = JoinTableSide::Left;
                resolved_identifier = left_resolved_identifier;
            }
            else if (identifier_lookup.allow_ambiguous_join_tree_identifier)
            {
                return IdentifierResolveResult::ambiguousInJoinTree();
            }
            else
            {
                throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                    "{} ambiguous identifier '{}'. In scope {}",
                    table_expression_node->formatASTForErrorMessage(),
                    identifier_lookup.identifier.getFullName(),
                    scope.scope_node->formatASTForErrorMessage());
            }
        }
    }
    else if (left_resolved_identifier)
    {
        resolved_side = JoinTableSide::Left;
        resolved_identifier = left_resolved_identifier;

        if (left_resolved_identifier->getNodeType() != QueryTreeNodeType::COLUMN)
        {
            check_nested_column_not_in_using(left_resolved_identifier);
        }
        else
        {
            /// The right side is hidden by the compatibility settings, so the `USING` key must keep
            /// the preserved left side's type instead of the `USING` supertype.
            if (using_preserved_side != JoinTableSide::Left)
                convert_resolved_result_type_if_needed(left_resolved_identifier, join_using_column_name_to_column_node, resolved_identifier, scope, node_to_projection_name);
        }
    }
    else if (right_resolved_identifier)
    {
        resolved_side = JoinTableSide::Right;
        resolved_identifier = right_resolved_identifier;

        if (right_resolved_identifier->getNodeType() != QueryTreeNodeType::COLUMN)
        {
            check_nested_column_not_in_using(right_resolved_identifier);
        }
        else
        {
            /// Same as above, with the left side hidden and the right side preserved.
            if (using_preserved_side != JoinTableSide::Right)
                convert_resolved_result_type_if_needed(right_resolved_identifier, join_using_column_name_to_column_node, resolved_identifier, scope, node_to_projection_name);
        }
    }

    if (!resolved_identifier)
        return {};

    if (join_node_in_resolve_process)
        return { .resolved_identifier = resolved_identifier, .resolve_place = IdentifierResolvePlace::JOIN_TREE };

    if (scope.join_use_nulls)
    {
        auto projection_name_it = node_to_projection_name.find(resolved_identifier);
        auto nullable_resolved_identifier = convertJoinedColumnTypeToNullIfNeeded(
            resolved_identifier, resolved_identifier->getResultType(), join_kind, resolved_side, scope);
        if (nullable_resolved_identifier)
        {
            // std::cerr << ".. convert to null " << nullable_resolved_identifier->dumpTree() << std::endl;
            resolved_identifier = nullable_resolved_identifier;
            /// Set the same projection name for new nullable node
            if (projection_name_it != node_to_projection_name.end())
            {
                // std::cerr << "... upd name for null " << projection_name_it->second << " -> " << resolved_identifier->dumpTree() << std::endl;
                node_to_projection_name.emplace(resolved_identifier, projection_name_it->second);
            }
        }
    }

    return { .resolved_identifier = resolved_identifier, .resolve_place = IdentifierResolvePlace::JOIN_TREE };
}

QueryTreeNodePtr IdentifierResolver::matchArrayJoinSubcolumns(
    const QueryTreeNodePtr & array_join_column_inner_expression,
    const ColumnNode & array_join_column_expression_typed,
    const QueryTreeNodePtr & resolved_expression,
    IdentifierResolveScope & scope)
{
    const auto * resolved_function = resolved_expression->as<FunctionNode>();
    if (!resolved_function || resolved_function->getFunctionName() != "getSubcolumn")
        return {};

    const auto * array_join_parent_column = array_join_column_inner_expression.get();

    /** If both resolved and array-joined expressions are subcolumns, try to match them:
      * For example, in `SELECT t.map.values FROM (SELECT * FROM tbl) ARRAY JOIN t.map`
      * Identifier `t.map.values` is resolved into `getSubcolumn(t, 'map.values')` and t.map is resolved into `getSubcolumn(t, 'map')`
      * Since we need to perform array join on `getSubcolumn(t, 'map')`, `t.map.values` should become `getSubcolumn(getSubcolumn(t, 'map'), 'values')`
      *
      * Note: It doesn't work when subcolumn in ARRAY JOIN is transformed by another expression, for example
      * SELECT c.map, c.map.values FROM (SELECT * FROM tbl) ARRAY JOIN mapApply(x -> x, t.map);
      */
    String array_join_subcolumn_prefix;
    auto * array_join_column_inner_expression_function = array_join_column_inner_expression->as<FunctionNode>();
    if (array_join_column_inner_expression_function &&
        array_join_column_inner_expression_function->getFunctionName() == "getSubcolumn")
    {
        const auto & argument_nodes = array_join_column_inner_expression_function->getArguments().getNodes();
        if (argument_nodes.size() == 2 && argument_nodes.at(1)->getNodeType() == QueryTreeNodeType::CONSTANT)
        {
            const auto & constant_node = argument_nodes.at(1)->as<ConstantNode &>();
            const auto & constant_node_value = constant_node.getValue();
            if (constant_node_value.getType() == Field::Types::String)
            {
                array_join_subcolumn_prefix = constant_node_value.safeGet<String>() + ".";
                array_join_parent_column = argument_nodes.at(0).get();
            }
        }
    }

    const auto & argument_nodes = resolved_function->getArguments().getNodes();
    if (argument_nodes.size() != 2 || !array_join_parent_column->isEqual(*argument_nodes.at(0)))
        return {};

    const auto * second_argument = argument_nodes.at(1)->as<ConstantNode>();
    if (!second_argument || second_argument->getValue().getType() != Field::Types::String)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected constant string as second argument of getSubcolumn function {}", resolved_function->dumpTree());

    auto resolved_subcolumn_path = second_argument->getValue().safeGet<String>();
    if (!startsWith(resolved_subcolumn_path, array_join_subcolumn_prefix))
        return {};

    auto column_node = std::make_shared<ColumnNode>(array_join_column_expression_typed.getColumn(), array_join_column_expression_typed.getColumnSource());

    return wrapExpressionNodeInSubcolumn(std::move(column_node), resolved_subcolumn_path.substr(array_join_subcolumn_prefix.size()), scope.context);
}

QueryTreeNodePtr IdentifierResolver::tryResolveExpressionFromArrayJoinNestedExpression(
    const QueryTreeNodePtr & resolved_expression,
    IdentifierResolveScope & scope,
    ColumnNode & array_join_column_expression_typed,
    QueryTreeNodePtr & array_join_column_inner_expression)
{
    auto * array_join_column_inner_expression_function = array_join_column_inner_expression->as<FunctionNode>();

    if (array_join_column_inner_expression_function
        && array_join_column_inner_expression_function->getFunctionName() == "nested"
        && array_join_column_inner_expression_function->getArguments().getNodes().size() > 1
        && isTuple(array_join_column_expression_typed.getResultType()))
    {
        const auto & nested_function_arguments = array_join_column_inner_expression_function->getArguments().getNodes();
        size_t nested_function_arguments_size = nested_function_arguments.size();

        const auto & nested_keys_names_constant_node = nested_function_arguments[0]->as<ConstantNode &>();
        const auto & nested_keys_names = nested_keys_names_constant_node.getValue().safeGet<Array>();
        size_t nested_keys_names_size = nested_keys_names.size();

        if (nested_keys_names_size == nested_function_arguments_size - 1)
        {
            for (size_t i = 1; i < nested_function_arguments_size; ++i)
            {
                if (!nested_function_arguments[i]->isEqual(*resolved_expression))
                    continue;

                auto array_join_column = std::make_shared<ColumnNode>(
                    array_join_column_expression_typed.getColumn(), array_join_column_expression_typed.getColumnSource());

                const auto & nested_key_name = nested_keys_names[i - 1].safeGet<String>();
                return DB::wrapExpressionNodeInTupleElement(array_join_column, nested_key_name, scope.context);
            }
        }
    }

    return {};
}

QueryTreeNodePtr IdentifierResolver::tryResolveExpressionFromArrayJoinExpressions(
    const QueryTreeNodePtr & resolved_expression,
    const QueryTreeNodePtr & table_expression_node,
    IdentifierResolveScope & scope)
{
    const auto & array_join_node = table_expression_node->as<const ArrayJoinNode &>();
    const auto & array_join_column_expressions_list = array_join_node.getJoinExpressions();
    const auto & array_join_column_expressions_nodes = array_join_column_expressions_list.getNodes();

    QueryTreeNodePtr array_join_resolved_expression;

    /** Special case when qualified or unqualified identifier point to array join expression without alias.
      *
      * CREATE TABLE test_table (id UInt64, value String, value_array Array(UInt8)) ENGINE=TinyLog;
      * SELECT id, value, value_array, test_table.value_array, default.test_table.value_array FROM test_table ARRAY JOIN value_array;
      *
      * value_array, test_table.value_array, default.test_table.value_array must be resolved into array join expression.
      */
    for (const auto & array_join_column_expression : array_join_column_expressions_nodes)
    {
        auto & array_join_column_expression_typed = array_join_column_expression->as<ColumnNode &>();
        if (array_join_column_expression_typed.hasAlias())
            continue;

        auto & array_join_column_inner_expression = array_join_column_expression_typed.getExpressionOrThrow();
        array_join_resolved_expression = tryResolveExpressionFromArrayJoinNestedExpression(resolved_expression, scope, array_join_column_expression_typed, array_join_column_inner_expression);
        if (array_join_resolved_expression)
            break;

        if (array_join_column_inner_expression->isEqual(*resolved_expression))
        {
            array_join_resolved_expression = std::make_shared<ColumnNode>(array_join_column_expression_typed.getColumn(),
                array_join_column_expression_typed.getColumnSource());
            break;
        }

        /// When we select subcolumn of array joined column it also should be array joined
        array_join_resolved_expression = matchArrayJoinSubcolumns(array_join_column_inner_expression, array_join_column_expression_typed, resolved_expression, scope);
        if (array_join_resolved_expression)
            break;
    }
    return array_join_resolved_expression;
}

IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromArrayJoin(const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & table_expression_node,
    IdentifierResolveScope & scope)
{
    const auto & from_array_join_node = table_expression_node->as<const ArrayJoinNode &>();

    /// The alias of an ARRAY JOIN expression takes the name of columns that differ only in case, as it takes the name of a column.
    if (scope.isCaseInsensitiveSyntaxEnabled() && identifier_lookup.isExpressionLookup()
        && !scope.table_expressions_in_resolve_process.contains(table_expression_node.get()))
    {
        for (const auto & [_, table_expression_data] : scope.table_expression_node_to_data)
        {
            if (!table_expression_data.lower_case_column_keys)
                continue;

            for (const auto & array_join_expression : from_array_join_node.getJoinExpressions().getNodes())
            {
                const auto & array_join_column = array_join_expression->as<ColumnNode &>();
                const auto & alias_or_name = array_join_column.hasAlias() ? array_join_column.getAlias() : array_join_column.getColumnName();
                if (identifier_lookup.identifier.getFullName() == alias_or_name && table_expression_data.tryGetAmbiguousColumns(alias_or_name))
                    return {
                        .resolved_identifier = std::make_shared<ColumnNode>(array_join_column.getColumn(), array_join_column.getColumnSource()),
                        .resolve_place = IdentifierResolvePlace::JOIN_TREE};
            }
        }
    }

    auto resolve_result = tryResolveIdentifierFromJoinTreeNode(identifier_lookup, from_array_join_node.getTableExpressionNodeTyped(), scope);
    if (resolve_result.ambiguous_in_join_tree)
        return resolve_result;

    if (scope.table_expressions_in_resolve_process.contains(table_expression_node.get()) || !identifier_lookup.isExpressionLookup())
        return resolve_result;

    const auto & array_join_column_expressions = from_array_join_node.getJoinExpressions();
    const auto & array_join_column_expressions_nodes = array_join_column_expressions.getNodes();

    /** Allow JOIN with USING with ARRAY JOIN.
      *
      * SELECT * FROM test_table_1 AS t1 ARRAY JOIN [1,2,3] AS id INNER JOIN test_table_2 AS t2 USING (id);
      * SELECT * FROM test_table_1 AS t1 ARRAY JOIN t1.id AS id INNER JOIN test_table_2 AS t2 USING (id);
      */
    for (const auto & array_join_column_expression : array_join_column_expressions_nodes)
    {
        auto & array_join_column_expression_typed = array_join_column_expression->as<ColumnNode &>();

        IdentifierView identifier_view(identifier_lookup.identifier);

        const auto & alias_or_name = array_join_column_expression_typed.hasAlias()
            ? array_join_column_expression_typed.getAlias()
            : array_join_column_expression_typed.getColumnName();

        if (auto prefix_size = getCompoundIdentifierPrefixSize(identifier_lookup.identifier, alias_or_name))
            identifier_view.popFirst(*prefix_size);
        else
            continue;

        auto array_join_column = std::make_shared<ColumnNode>(array_join_column_expression_typed.getColumn(),
            array_join_column_expression_typed.getColumnSource());
        if (identifier_view.empty())
            return { .resolved_identifier = array_join_column, .resolve_place = IdentifierResolvePlace::JOIN_TREE };

        if (resolve_result.resolved_identifier)
        {
            auto resolved_nested_subcolumn = tryResolveExpressionFromArrayJoinNestedExpression(
                    resolve_result.resolved_identifier, scope, array_join_column_expression_typed, array_join_column_expression_typed.getExpressionOrThrow());
            if (resolved_nested_subcolumn)
                return { .resolved_identifier = resolved_nested_subcolumn, .resolve_place = IdentifierResolvePlace::JOIN_TREE };
        }

        /// Resolve subcolumns. Example : SELECT x.y.z FROM tab ARRAY JOIN arr AS x
        auto compound_expr = tryResolveIdentifierFromCompoundExpression(
            identifier_lookup,
            identifier_lookup.identifier.getPartsSize() - identifier_view.getPartsSize() /*identifier_bind_size*/,
            array_join_column,
            {} /* compound_expression_source */,
            scope,
            true /* can_be_not_found */);

        if (compound_expr)
            return { .resolved_identifier = compound_expr, .resolve_place = IdentifierResolvePlace::JOIN_TREE };
    }

    if (!resolve_result.resolved_identifier)
        return {};

    auto array_join_resolved_expression = tryResolveExpressionFromArrayJoinExpressions(resolve_result.resolved_identifier, table_expression_node, scope);
    if (array_join_resolved_expression)
        resolve_result = { .resolved_identifier = std::move(array_join_resolved_expression), .resolve_place = IdentifierResolvePlace::JOIN_TREE };

    return resolve_result;
}

IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromJoinTreeNode(const IdentifierLookup & identifier_lookup,
    const TableExpressionNodePtr & join_tree_node,
    IdentifierResolveScope & scope)
{
    auto join_tree_node_type = join_tree_node->getNodeType();

    switch (join_tree_node_type)
    {
        case QueryTreeNodeType::JOIN:
            return tryResolveIdentifierFromJoin(identifier_lookup, join_tree_node, scope);
        case DB::QueryTreeNodeType::CROSS_JOIN:
            return tryResolveIdentifierFromCrossJoin(identifier_lookup, join_tree_node, scope);
        case QueryTreeNodeType::ARRAY_JOIN:
            return tryResolveIdentifierFromArrayJoin(identifier_lookup, join_tree_node, scope);
        case QueryTreeNodeType::QUERY:
            [[fallthrough]];
        case QueryTreeNodeType::UNION:
            [[fallthrough]];
        case QueryTreeNodeType::TABLE:
            [[fallthrough]];
        case QueryTreeNodeType::TABLE_FUNCTION:
        {
            /** Edge case scenario when subquery in FROM node try to resolve identifier from parent scopes, when FROM is not resolved.
              * SELECT subquery.b AS value FROM (SELECT value, 1 AS b) AS subquery;
              * TODO: This can be supported
              */
            if (scope.table_expressions_in_resolve_process.contains(join_tree_node.get()))
                return {};

            return tryResolveIdentifierFromTableExpression(identifier_lookup, join_tree_node, scope);
        }
        default:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Scope FROM section expected table, table function, query, union, join or array join. Actual {}: {}. In scope {}",
                join_tree_node->getNodeTypeName(),
                join_tree_node->formatASTForErrorMessage(),
                scope.scope_node->formatASTForErrorMessage());
        }
    }
}

/** Resolve identifier from scope join tree.
  *
  * 1. If identifier is in function lookup context return nullptr.
  * 2. Try to resolve identifier from table columns.
  * 3. If there is no FROM section return nullptr.
  * 4. If identifier is in table lookup context, check if it has 1 or 2 parts, otherwise throw exception.
  * If identifier has 2 parts try to match it with database_name and table_name.
  * If identifier has 1 part try to match it with table_name, then try to match it with table alias.
  * 5. If identifier is in expression lookup context, we first need to bind identifier to some table column using identifier first part.
  * Start with identifier first part, if it match some column name in table try to get column with full identifier name.
  * TODO: Need to check if it is okay to throw exception if compound identifier first part bind to column but column is not valid.
  */
IdentifierResolveResult IdentifierResolver::tryResolveIdentifierFromJoinTree(const IdentifierLookup & identifier_lookup,
    IdentifierResolveScope & scope)
{
    if (identifier_lookup.isFunctionLookup())
        return {};

    /// Try to resolve identifier from table columns
    if (auto resolved_identifier = tryResolveIdentifierFromTableColumns(identifier_lookup, scope))
        return { .resolved_identifier = resolved_identifier, .resolve_place = IdentifierResolvePlace::JOIN_TREE };

    /// A stored `ALIAS` expression can name its own table (`t.x`, `db.t.x`, `t.*`), but not by the alias that the reading query gives it.
    if (const auto * table_data = scope.table_expression_data_for_alias_resolution)
    {
        const bool allow_table_paths = scope.context->getSettingsRef()[Setting::enable_table_namespaces];
        for (size_t database_parts = 0; database_parts < 2; ++database_parts)
        {
            if (database_parts && (table_data->database_name.empty() || identifier_lookup.identifier.front() != table_data->database_name))
                continue;

            const size_t table_parts
                = numberOfPartsMatchingTableName(identifier_lookup.identifier, database_parts, table_data->table_name, allow_table_paths);
            if (!table_parts)
                continue;

            auto lookup_in_table = identifier_lookup;
            lookup_in_table.identifier.popFirst(database_parts + table_parts);

            QueryTreeNodePtr resolved_node;
            if (!lookup_in_table.identifier.empty())
                resolved_node = tryResolveIdentifierFromTableColumns(lookup_in_table, scope);
            else if (identifier_lookup.isTableExpressionLookup())
                resolved_node = scope.scope_node->as<ColumnNode &>().getColumnSource();

            if (resolved_node)
                return { .resolved_identifier = resolved_node, .resolve_place = IdentifierResolvePlace::JOIN_TREE };
        }
    }

    if (scope.expression_join_tree_node)
        return tryResolveIdentifierFromJoinTreeNode(identifier_lookup, scope.expression_join_tree_node, scope);

    auto * query_scope_node = scope.scope_node->as<QueryNode>();
    if (!query_scope_node || !query_scope_node->getJoinTreeNode())
        return {};

    const auto & join_tree_node = query_scope_node->getJoinTreeNodeTyped();
    return tryResolveIdentifierFromJoinTreeNode(identifier_lookup, join_tree_node, scope);
}

}
