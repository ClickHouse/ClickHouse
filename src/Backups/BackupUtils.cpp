#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Backups/BackupUtils.h>
#include <Backups/IBackup.h>
#include <Backups/DDLAdjustingForBackupVisitor.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <Databases/DatabaseBackup.h>
#include <Databases/DDLRenamingVisitor.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Disks/IStoragePolicy.h>
#include <Interpreters/Context.h>
#include <Interpreters/CreateQueryUUIDs.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTProjectionSelectQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/Prometheus/CreateQueryTimeSeriesSettings.h>
#include <Core/Names.h>
#include <Core/SettingsEnums.h>
#include <Storages/StorageFactory.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/normalizeTimeSeriesDefinition.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <ranges>


namespace DB::ErrorCodes
{
    extern const int BACKUP_DAMAGED;
}

namespace DB::BackupUtils
{

DDLRenamingMap makeRenamingMap(const ASTBackupQuery::Elements & elements)
{
    DDLRenamingMap map;

    for (const auto & element : elements)
    {
        switch (element.type)
        {
            case ASTBackupQuery::TABLE:
            {
                const String & table_name = element.table_name;
                const String & database_name = element.database_name;
                const String & new_table_name = element.new_table_name;
                const String & new_database_name = element.new_database_name;
                chassert(!table_name.empty());
                chassert(!new_table_name.empty());
                chassert(!database_name.empty());
                chassert(!new_database_name.empty());
                map.setNewTableName({database_name, table_name}, {new_database_name, new_table_name});
                break;
            }

            case ASTBackupQuery::TEMPORARY_TABLE:
            {
                const String & table_name = element.table_name;
                const String & new_table_name = element.new_table_name;
                chassert(!table_name.empty());
                chassert(!new_table_name.empty());
                map.setNewTableName({DatabaseCatalog::TEMPORARY_DATABASE, table_name}, {DatabaseCatalog::TEMPORARY_DATABASE, new_table_name});
                break;
            }

            case ASTBackupQuery::DATABASE:
            {
                const String & database_name = element.database_name;
                const String & new_database_name = element.new_database_name;
                chassert(!database_name.empty());
                chassert(!new_database_name.empty());
                map.setNewDatabaseName(database_name, new_database_name);
                break;
            }

            case ASTBackupQuery::ALL: break;
        }
    }
    return map;
}


namespace
{
    /// Whether a DATABASE or ALL element selects the data of `system.named_collections`: the element
    /// must select the table and must not exclude its data. A table whose data is excluded (`EXCEPT
    /// DATA FROM TABLES`) keeps only its definition in the backup, which exports no collection.
    bool wildcardElementExportsSystemNamedCollections(const ASTBackupQuery::Element & element)
    {
        static const DatabaseAndTableName system_named_collections{DatabaseCatalog::SYSTEM_DATABASE, "named_collections"};

        if (element.except_data_tables.contains(system_named_collections))
            return false;

        if (element.type == ASTBackupQuery::DATABASE)
            return (element.database_name == system_named_collections.first)
                && !element.except_tables.contains(system_named_collections);

        if (element.type == ASTBackupQuery::ALL)
            return !element.except_databases.contains(system_named_collections.first)
                && !element.except_tables.contains(system_named_collections);

        return false;
    }
}

bool isSystemNamedCollectionsTable(const QualifiedTableName & table_name)
{
    return (table_name.database == DatabaseCatalog::SYSTEM_DATABASE) && (table_name.table == "named_collections");
}

bool wildcardSelectionExportsSystemNamedCollections(const ASTBackupQuery::Elements & elements)
{
    return std::ranges::any_of(elements, wildcardElementExportsSystemNamedCollections);
}

void excludeSystemNamedCollectionsFromWildcardSelection(ASTBackupQuery::Elements & elements)
{
    for (auto & element : elements)
        if (wildcardElementExportsSystemNamedCollections(element))
            element.except_tables.emplace(DatabaseCatalog::SYSTEM_DATABASE, "named_collections");
}

bool explicitSelectionExportsSystemNamedCollections(const ASTBackupQuery::Elements & elements)
{
    return std::ranges::any_of(
        elements,
        [](const ASTBackupQuery::Element & element)
        {
            /// `EXCEPT DATA FROM TABLE` on the element keeps only the table's definition in the
            /// backup, which exports no collection.
            return (element.type == ASTBackupQuery::TABLE) && (element.database_name == DatabaseCatalog::SYSTEM_DATABASE)
                && (element.table_name == "named_collections") && !element.except_data;
        });
}

/// Returns access required to execute BACKUP query.
AccessRightsElements getRequiredAccessToBackup(
    const ASTBackupQuery::Elements & elements,
    std::optional<bool> backup_named_collections,
    bool backup_create_database_for_tables)
{
    AccessRightsElements required_access;
    bool exports_named_collections = false;
    for (const auto & element : elements)
    {
        switch (element.type)
        {
            case ASTBackupQuery::TABLE:
            {
                required_access.emplace_back(AccessType::BACKUP, element.database_name, element.table_name);
                /// This setting also stores the database's CREATE query, which can carry engine
                /// credentials, so require BACKUP on the whole database, as `BACKUP DATABASE` does.
                if (backup_create_database_for_tables)
                    required_access.emplace_back(AccessType::BACKUP, element.database_name);
                /// Naming the table explicitly exports the collections unless `backup_named_collections`
                /// turns the export off (see `backupNamedCollections`) or `EXCEPT DATA FROM TABLE` keeps
                /// only the table's definition in the backup.
                exports_named_collections |= (backup_named_collections != false)
                    && (element.database_name == DatabaseCatalog::SYSTEM_DATABASE)
                    && (element.table_name == "named_collections")
                    && !element.except_data;
                break;
            }

            case ASTBackupQuery::TEMPORARY_TABLE:
            {
                /// It's always allowed to backup temporary tables.
                break;
            }

            case ASTBackupQuery::DATABASE:
            {
                /// TODO: It's better to process `element.except_tables` somehow.
                required_access.emplace_back(AccessType::BACKUP, element.database_name);
                /// A DATABASE or ALL element selecting the table's data requires the rights only with
                /// `backup_named_collections = true`: with the setting unset such an element exports
                /// the collections only if the user holds the rights (see `backupNamedCollections`),
                /// so nothing is required.
                exports_named_collections |= (backup_named_collections == true) && wildcardElementExportsSystemNamedCollections(element);
                break;
            }

            case ASTBackupQuery::ALL:
            {
                /// TODO: It's better to process `element.except_databases` & `element.except_tables` somehow.
                required_access.emplace_back(AccessType::BACKUP);
                exports_named_collections |= (backup_named_collections == true) && wildcardElementExportsSystemNamedCollections(element);
                break;
            }
        }
    }

    /// Exporting `system.named_collections` writes the values of all SQL-created named collections into
    /// the backup, so it requires the same rights as reading the values (see `backupNamedCollections`,
    /// which re-checks them on every host collecting the entries). The initiating host of a
    /// `BACKUP ON CLUSTER` query never runs the collector, and with the default
    /// `distributed_ddl_use_initial_user_and_roles = false` the other hosts execute the query with full
    /// access, so this list is the only check made against the initiating user before the query is
    /// sent to them.
    if (exports_named_collections)
    {
        required_access.emplace_back(AccessFlags{AccessType::SHOW_NAMED_COLLECTIONS} | AccessFlags{AccessType::SHOW_NAMED_COLLECTIONS_SECRETS});
        /// `SHOW NAMED COLLECTIONS SECRETS` alone does not allow reading the values back, reading them
        /// requires `displaySecretsInShowAndSelect` with it (see `StorageSystemNamedCollections`).
        required_access.emplace_back(AccessType::displaySecretsInShowAndSelect);
    }

    return required_access;
}

/// Whether normalizing the function names renames a column of a `SELECT` of a view or a projection: an expression without
/// an alias, such as `ST_PointFromWKB(wkb)`, is named after its text, and the stored columns keep the old names.
/// Every `SELECT` in the query is checked, since the columns of a subquery can reach the view through `*` or by name.
/// The keys of an aggregate projection are stored as columns too, also when they are not selected.
/// The columns of a projection are stored under the name of the expression even when it has an alias, also when the
/// expression is defined in `WITH`, so in a projection an alias does not help.
/// The whole text of an expression is compared, since the name of a matcher such as
/// `COLUMNS('wkb') APPLY (x -> ST_PointFromWKB(x))` leaves out its transformers, while the columns it expands to are named after them.
static bool normalizationRenamesSelectColumns(const IAST & ast)
{
    ASTs column_lists;
    bool skip_aliased_columns = true;
    if (const auto * select_query = ast.as<ASTSelectQuery>())
        column_lists = {select_query->select()};
    else if (const auto * projection_query = ast.as<ASTProjectionSelectQuery>())
    {
        column_lists = {projection_query->with(), projection_query->select(), projection_query->groupBy()};
        skip_aliased_columns = false;
    }

    for (const auto & column_list : column_lists)
    {
        if (!column_list)
            continue;

        for (const auto & expression : column_list->children)
        {
            if (skip_aliased_columns && !expression->tryGetAlias().empty())
                continue;

            auto normalized_expression = expression->clone();
            FunctionNameNormalizer::visit(normalized_expression.get());
            if (normalized_expression->formatWithSecretsOneLine() != expression->formatWithSecretsOneLine())
                return true;
        }
    }

    return std::ranges::any_of(ast.children, [](const auto & child) { return normalizationRenamesSelectColumns(*child); });
}

static void collectCallsAndAliases(const IAST & ast, std::unordered_map<String, size_t> & calls, NameSet & aliases)
{
    if (const auto * function = ast.as<ASTFunction>())
    {
        ++calls[function->name];
        if (isASTLambdaFunction(*function))
            for (const auto & argument : function->arguments->children[0]->as<const ASTFunction &>().arguments->children)
                aliases.insert(argument->getColumnName());
    }

    if (auto alias = ast.tryGetAlias(); !alias.empty())
        aliases.insert(alias);

    for (const auto & child : ast.children)
        collectCallsAndAliases(*child, calls, aliases);
}

/// Whether normalizing the function names renames a call to or from an alias or a lambda argument, such as `readWKBPoint(wkb)`
/// in `WITH x -> x AS readWKBPoint` or in `readWKBPoint -> readWKBPoint(wkb)`: a call is resolved, before a function, to a lambda
/// with an alias of its name or to a lambda passed as an argument of that name.
/// A call is renamed only from a name that is not canonical to a canonical one, so the number of calls of the alias changes.
static bool normalizationRenamesCallOfAlias(const IAST & ast)
{
    std::unordered_map<String, size_t> calls;
    NameSet aliases;
    collectCallsAndAliases(ast, calls, aliases);

    auto normalized_ast = ast.clone();
    FunctionNameNormalizer::visit(normalized_ast.get());
    std::unordered_map<String, size_t> normalized_calls;
    collectCallsAndAliases(*normalized_ast, normalized_calls, aliases);

    return std::ranges::any_of(aliases, [&](const String & alias) { return calls[alias] != normalized_calls[alias]; });
}

bool compareRestoredTableDef(const IAST & restored_table_create_query, const IAST & create_query_from_backup, const ContextPtr & global_context, const String & restoring_user_name)
{
    auto adjust_before_comparison = [&](const IAST & query) -> boost::intrusive_ptr<ASTCreateQuery>
    {
        auto new_query = boost::static_pointer_cast<ASTCreateQuery>(query.clone());
        adjustCreateQueryForBackup(new_query, global_context);
        resetUUIDs(*new_query);
        new_query->if_not_exists = false;
        /// A backup made by an older version can have a type that is rewritten on restore, see `getStoredDataType`.
        if (new_query->columns_list && new_query->columns_list->columns)
            for (const auto & column : new_query->columns_list->columns->children)
                if (auto * declaration = column->as<ASTColumnDeclaration>(); declaration && declaration->getType())
                    declaration->setType(getStoredDataTypeAST(declaration->getType()));
        return new_query;
    };

    auto query1 = adjust_before_comparison(restored_table_create_query);
    auto query2 = adjust_before_comparison(create_query_from_backup);
    if (query1->formatWithSecretsOneLine() == query2->formatWithSecretsOneLine())
        return true;

    /// A backup of an older version can keep a function name that `RESTORE` now normalizes when it creates the table.
    /// It is not when that renames a column of a view or a projection, which then would not match the stored columns,
    /// or a call to or from an alias or a lambda argument, which then would call another function.
    if (!normalizationRenamesSelectColumns(create_query_from_backup) && !normalizationRenamesCallOfAlias(create_query_from_backup))
    {
        FunctionNameNormalizer::visit(query1.get());
        FunctionNameNormalizer::visit(query2.get());
        if (query1->formatWithSecretsOneLine() == query2->formatWithSecretsOneLine())
            return true;
    }

    /// A dictionary that reads from this server without credentials gets the default SQL security when it is created,
    /// and so when it is restored, if `access_control_improvements.dictionaries_without_credentials_use_sql_security`
    /// is enabled (see `InterpreterCreateQuery`): the user who restores it becomes its definer. The backup can be older
    /// than that, or made with the setting disabled. Only the clause that this `RESTORE` writes is ignored: an existing
    /// dictionary with another definer, or with `SQL SECURITY NONE`, reads its source as somebody else.
    if (query1->is_dictionary && query2->is_dictionary && query1->sql_security && !query2->sql_security
        && !restoring_user_name.empty()
        && global_context->getAccessControl().doDictionariesWithoutCredentialsUseSQLSecurity())
    {
        const auto & sql_security = query1->sql_security->as<const ASTSQLSecurity &>();
        if (sql_security.type == SQLSecurityType::DEFINER && sql_security.definer
            && sql_security.definer->toString() == restoring_user_name)
        {
            query1->reset(query1->sql_security);
            if (query1->formatWithSecretsOneLine() == query2->formatWithSecretsOneLine())
                return true;
        }
    }

    if (query1->is_time_series_table && query2->is_time_series_table)
    {
        /// Normally queries are stored already normalized in a backup,
        /// but in case there was an upgrade we may need to normalize the queries explicitly here.
        auto normalize_time_series = [&](ASTCreateQuery & query)
        {
            /// Use the same mode as InterpreterCreateQuery uses during RESTORE.
            normalizeTimeSeriesDefinition(query, global_context, LoadingStrictnessLevel::RESTORE, /*is_restore_from_backup=*/true);
            /// Compare as stored: a definition of version 0 is stored without `version`, which the normalization appends.
            removeTimeSeriesVersionIfZero(query);
        };
        normalize_time_series(*query1);
        normalize_time_series(*query2);
        if (query1->formatWithSecretsOneLine() == query2->formatWithSecretsOneLine())
            return true;
    }

    return false;
}

bool removeDiskOfBigLakeCatalogWithGoogleCredentials(ASTCreateQuery & create)
{
    if (!create.storage || !create.storage->engine || !create.storage->settings)
        return false;
    if (create.storage->engine->name != "DataLakeCatalog" && create.storage->engine->name != "Iceberg")
        return false;

    auto & changes = create.storage->settings->as<ASTSetQuery &>().changes;
    /// A repeated setting takes its last value, as when the database is loaded.
    auto last_value = [&](std::string_view name) -> const Field *
    {
        const auto it = std::ranges::find(changes | std::views::reverse, name, &SettingChange::name);
        return it == (changes | std::views::reverse).end() ? nullptr : &it->value;
    };
    const Field * catalog_type = last_value("catalog_type");
    /// Compared as a string: a catalog type this server does not know must not fail the restore here.
    if (!catalog_type || catalog_type->getType() != Field::Types::String
        || catalog_type->safeGet<String>() != SettingFieldDatabaseDataLakeCatalogType(DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE).toString())
        return false;

    const bool has_google_credentials = std::ranges::any_of(
        std::array{"google_service_account_key", "google_adc_client_id", "google_adc_client_secret", "google_adc_refresh_token"},
        [&](const char * name)
        {
            const Field * value = last_value(name);
            return value && value->getType() == Field::Types::String && !value->safeGet<String>().empty();
        });

    return has_google_credentials && std::erase_if(changes, [](const SettingChange & change) { return change.name == "disk"; }) > 0;
}

bool compareRestoredDatabaseDef(
    const IAST & restored_database_create_query,
    const IAST & create_query_from_backup,
    const IAST * create_query_from_backup_with_disk,
    const ContextPtr & global_context)
{
    /// A legacy BigLake database still has the `disk` that its restored definition does not, so it must have the same one.
    if (compareRestoredTableDef(restored_database_create_query, create_query_from_backup, global_context)
        || (create_query_from_backup_with_disk
            && compareRestoredTableDef(restored_database_create_query, *create_query_from_backup_with_disk, global_context)))
        return true;

    /// A `Backup` database pins the backups it was authorized for when it is created, and a definition backed up
    /// before the pin existed has none, so the database restored from it has a pin the backed-up one lacks. Only this
    /// difference is ignored. A pinned definition does not match an existing database without a pin, which can read
    /// other backups.
    auto restored = boost::static_pointer_cast<ASTCreateQuery>(restored_database_create_query.clone());
    auto from_backup = boost::static_pointer_cast<ASTCreateQuery>(create_query_from_backup.clone());
    const bool restored_had_pin = DatabaseBackup::tryRemovePinnedBackupChain(*restored);
    const bool from_backup_had_pin = DatabaseBackup::tryRemovePinnedBackupChain(*from_backup);
    if (!restored_had_pin || from_backup_had_pin)
        return false;
    return compareRestoredTableDef(*restored, *from_backup, global_context);
}

bool isInnerTable(const QualifiedTableName & table_name)
{
    return isInnerTable(table_name.database, table_name.table);
}

bool isInnerTable(const String & /* database_name */, const String & table_name)
{
    /// We skip inner tables of materialized views. They're backed up by StorageMaterializedView.
    return table_name.starts_with(".inner.") || table_name.starts_with(".inner_id.") || table_name.starts_with(".tmp.inner.") || table_name.starts_with(".tmp.inner_id.");
}

namespace
{

/// The `MergeTreeData` behind `storage` if it is on a storage policy marked `backup_metadata_only`. Only a `MergeTreeData`
/// keeps its data on a storage policy: `Alias`, `Distributed` and `StorageProxy` report one but keep no data of their own.
/// Loads a lazily loaded table, whose `StorageTableProxy` reports no storage policy, but never runs the table function
/// behind a `StorageTableFunctionProxy`, which is checked for every table backed up or restored.
std::shared_ptr<MergeTreeData> getMergeTreeOnBackupMetadataOnlyStoragePolicy(const StoragePtr & storage)
{
    auto merge_tree = castStorage<MergeTreeData>(resolveStorageProxyLoading(storage), DeferredTable::Skip);
    if (!merge_tree)
        return nullptr;
    auto policy = merge_tree->getStoragePolicy();
    if (!policy || !policy->isBackupMetadataOnly())
        return nullptr;
    return merge_tree;
}

void warnBackupMetadataOnlyIgnored(const StoragePtr & storage, const String & reason)
{
    LOG_WARNING(
        getLogger("BackupUtils"),
        "{} is on a storage policy marked backup_metadata_only, which BACKUP and RESTORE support only for tables of the MergeTree "
        "family that are neither replicated nor shared, but {}: its data is backed up and restored as usual",
        storage->getStorageID().getNameForLogs(),
        reason);
}

}

bool isDataOnBackupMetadataOnlyStoragePolicy(const StoragePtr & storage, const ContextPtr & context)
{
    /// Only a table of the plain `MergeTree` family reopens the parts it finds on the storage. `RESTORE` creates a
    /// `ReplicatedMergeTree` table in a mode that refuses them, a `SharedMergeTree` table sees only the parts in Keeper,
    /// and a view looks for the data of its inner tables in the backup. For the others the flag is ignored.
    if (const auto * materialized_view = typeid_cast<const StorageMaterializedView *>(storage.get()))
    {
        if (materialized_view->hasInnerTable())
        {
            auto target = materialized_view->tryGetTargetTable();
            if (target && getMergeTreeOnBackupMetadataOnlyStoragePolicy(target))
                warnBackupMetadataOnlyIgnored(storage, fmt::format("it is a materialized view with the inner table {}", target->getStorageID().getNameForLogs()));
        }
        return false;
    }

    if (const auto * time_series = typeid_cast<const StorageTimeSeries *>(storage.get()))
    {
        for (auto target_kind : StorageTimeSeries::getTargetKinds())
        {
            if (!time_series->isInnerTable(target_kind))
                continue;
            auto target = time_series->tryGetTargetTable(target_kind, context);
            if (target && getMergeTreeOnBackupMetadataOnlyStoragePolicy(target))
                warnBackupMetadataOnlyIgnored(storage, fmt::format("it is a TimeSeries table with the inner table {}", target->getStorageID().getNameForLogs()));
        }
        return false;
    }

    auto merge_tree = getMergeTreeOnBackupMetadataOnlyStoragePolicy(storage);
    if (!merge_tree)
        return false;

    if (!castStorage<StorageMergeTree>(merge_tree, DeferredTable::Skip))
    {
        warnBackupMetadataOnlyIgnored(storage, fmt::format("it is a {} table", merge_tree->getName()));
        return false;
    }
    return true;
}

bool isDataOnBackupMetadataOnlyStoragePolicy(const StoragePtr & storage, const ASTPtr & create_table_query, const ContextPtr & context)
{
    if (storage)
        return isDataOnBackupMetadataOnlyStoragePolicy(storage, context);

    const auto * create_query = create_table_query ? create_table_query->as<ASTCreateQuery>() : nullptr;
    return create_query && isCreatedOnBackupMetadataOnlyStoragePolicy(*create_query, context);
}

bool isCreatedOnBackupMetadataOnlyStoragePolicy(const ASTCreateQuery & create_query, const ContextPtr & context)
{
    const auto * storage = create_query.storage;
    if (!storage || !storage->engine || !storage->settings)
        return false;

    /// Only an explicit `storage_policy` matters: a read-only policy can't be the default one.
    const auto * policy_name = storage->settings->changes.tryGet("storage_policy");
    if (!policy_name)
        return false;

    /// Only an engine of the `MergeTree` family keeps its data on a storage policy, see
    /// `isDataOnBackupMetadataOnlyStoragePolicy`. `storage_policy` is a builtin setting of the `Log` family too, so what
    /// identifies the family is the settings the engine declares, not that it declares this one. An unknown engine is
    /// reported by `CREATE`.
    const auto & storages = StorageFactory::instance().getAllStorages();
    auto it = storages.find(storage->engine->name);
    if (it == storages.end() || it->second.features.has_builtin_setting_fn != MergeTreeSettings::hasBuiltin)
        return false;

    /// Only the plain family reopens the parts it finds on the storage: the replicated and shared engines are
    /// registered with `supports_replication`.
    if (it->second.features.supports_replication)
        return false;

    auto policy = context->tryGetStoragePolicy(policy_name->safeGet<String>());
    return policy && policy->isBackupMetadataOnly();
}

void openBaseBackups(const IBackup & backup)
{
    UnorderedSetWithMemoryTracking<UUID> opened{backup.getUUID()};
    for (auto base_backup = backup.getBaseBackup(); base_backup; base_backup = base_backup->getBaseBackup())
    {
        if (!opened.insert(base_backup->getUUID()).second)
            throw Exception(ErrorCodes::BACKUP_DAMAGED, "Backup {}: Its base backups form a cycle", backup.getNameForLogging());
    }
}

static constexpr size_t check_memory_limit_interval = 1000;

void checkMemoryLimitPeriodically(size_t num_files)
{
    if (num_files % check_memory_limit_interval == 0)
        CurrentMemoryTracker::check();
}

void checkMemoryLimitPeriodically(size_t num_files_before, size_t num_files_after)
{
    if (num_files_before / check_memory_limit_interval != num_files_after / check_memory_limit_interval)
        CurrentMemoryTracker::check();
}

}
