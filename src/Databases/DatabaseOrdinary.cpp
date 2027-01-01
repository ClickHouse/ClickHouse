#include <base/pathToString.h>
#include <filesystem>
#include <thread>
#include <memory>

#include <Access/ContextAccess.h>
#include <Core/Defines.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseMetadataDiskSettings.h>
#include <Databases/DatabaseOnDisk.h>
#include <Core/SettingsFields.h>
#include <Databases/DatabaseOrdinary.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/TablesLoader.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Interpreters/TemporaryReplaceTableName.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/isDiskFunction.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageTableProxy.h>
#include <Storages/TableZnodeInfo.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/PoolId.h>
#include <Common/ThreadPool.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/AsyncLoader.h>
#include <Interpreters/TransactionManager.h>

namespace fs = std::filesystem;

namespace CurrentMetrics
{
    extern const Metric DatabaseOnDiskThreads;
    extern const Metric DatabaseOnDiskThreadsActive;
    extern const Metric DatabaseOnDiskThreadsScheduled;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_deprecated_database_ordinary;
    extern const SettingsBool fsync_metadata;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode union_default_mode;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsString storage_policy;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsBool table_readonly;
}

namespace ServerSetting
{
    extern const ServerSettingsString default_replica_name;
    extern const ServerSettingsString default_replica_path;
}

namespace ErrorCodes
{
    extern const int ASYNC_LOAD_CANCELED;
    extern const int ASYNC_LOAD_WAIT_FAILED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int SYNTAX_ERROR;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int UNFINISHED;
    extern const int UNKNOWN_DATABASE_ENGINE;
    extern const int UNEXPECTED_NODE_IN_ZOOKEEPER;
    extern const int UNKNOWN_TABLE;
    extern const int QUERY_IS_TOO_LARGE;
}

namespace DatabaseMetadataDiskSetting
{
extern const DatabaseMetadataDiskSettingsBool lazy_load_tables;
extern const DatabaseMetadataDiskSettingsString disk;
extern const DatabaseMetadataDiskSettingsUInt64 max_tables;
}


static constexpr const char * const CONVERT_TO_REPLICATED_FLAG_NAME = "convert_to_replicated";

DatabaseOrdinary::DatabaseOrdinary(
    const String & name_, const String & metadata_path_, ContextPtr context_, DatabaseMetadataDiskSettings database_metadata_disk_settings_)
    : DatabaseOrdinary(
          name_,
          metadata_path_,
          pathToGenericString(DatabaseCatalog::getDataDirPath(name_) / ""),
          "DatabaseOrdinary (" + name_ + ")",
          context_,
          std::move(database_metadata_disk_settings_))
{
}

DatabaseOrdinary::DatabaseOrdinary(
    const String & name_,
    const String & metadata_path_,
    const String & data_path_,
    const String & logger,
    ContextPtr context_,
    DatabaseMetadataDiskSettings database_metadata_disk_settings_)
    : DatabaseOnDisk(name_, metadata_path_, data_path_, logger, context_)
    , database_metadata_disk_settings(std::move(database_metadata_disk_settings_))
{
    if (!database_metadata_disk_settings[DatabaseMetadataDiskSetting::disk].value.empty())
        metadata_disk_ptr = getContext()->getDisk(database_metadata_disk_settings[DatabaseMetadataDiskSetting::disk].value);
    else
        metadata_disk_ptr = getContext()->getDatabaseDisk();

    max_tables = database_metadata_disk_settings[DatabaseMetadataDiskSetting::max_tables].value;

    LOG_INFO(log, "Metadata disk {}, path {}", metadata_disk_ptr->getName(), metadata_disk_ptr->getPath());
}

void DatabaseOrdinary::loadStoredObjects(ContextMutablePtr, LoadingStrictnessLevel)
{
    // Because it supportsLoadingInTopologicalOrder, we don't need this loading method.
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented");
}

/// The template may address an auxiliary Keeper ("<auxiliary_zookeeper_name>:/path"), so the probe goes to the
/// cluster the resolved path names and asks about the raw path, the same way the table itself will later.
static void checkReplicaPathExists(const TableZnodeInfo & znode_info, const StorageID & table_id, ContextPtr local_context)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseOrdinary::checkReplicaPathExists");
    if (local_context->getDefaultOrAuxiliaryZooKeeper(znode_info.zookeeper_name)->exists(znode_info.path))
        throw Exception(
            ErrorCodes::UNEXPECTED_NODE_IN_ZOOKEEPER,
            "Found existing ZooKeeper path {} while trying to convert table {} to replicated. Table will not be converted.",
            znode_info.full_path, backQuote(table_id.getFullTableName())
        );
}

/// The definition's own `SETTINGS` if they state the setting, otherwise `default_value`.
/// A setting may be repeated in the definition; the settings loader applies the changes in order, so the last one wins.
static bool isBoolSettingEnabledInDefinition(const ASTCreateQuery & create_query, std::string_view name, bool default_value)
{
    if (create_query.storage && create_query.storage->settings)
    {
        const auto & changes = create_query.storage->settings->changes;
        for (auto it = changes.rbegin(); it != changes.rend(); ++it)
        {
            if (it->name == name)
                return SettingFieldBool{it->value}.value;
        }
    }

    return default_value;
}

/// Resolved the way `registerStorageMergeTree` resolves the settings of a `ReplicatedMergeTree`:
/// the definition's own `SETTINGS` over the `merge_tree` and `replicated_merge_tree` config defaults.
static bool isBoolSettingEnabledAsReplicated(
    const ASTCreateQuery & create_query, ContextPtr local_context, std::string_view name, MergeTreeSettingsBool setting)
{
    return isBoolSettingEnabledInDefinition(create_query, name, local_context->getReplicatedMergeTreeSettings()[setting]);
}

bool DatabaseOrdinary::isTableReadonlyAsReplicated(const ASTCreateQuery & create_query, ContextPtr local_context)
{
    return isBoolSettingEnabledAsReplicated(create_query, local_context, "table_readonly", MergeTreeSetting::table_readonly);
}

bool DatabaseOrdinary::hasLeaderElectionAsReplicated(const ASTCreateQuery & create_query, ContextPtr local_context)
{
    return isBoolSettingEnabledAsReplicated(create_query, local_context, "leader_election", MergeTreeSetting::leader_election);
}

bool DatabaseOrdinary::hasLeaderElectionAsNotReplicated(const ASTCreateQuery & create_query, ContextPtr local_context)
{
    /// Resolved the way the `MergeTree` loader resolves it: the definition's own `SETTINGS` over the `merge_tree` defaults.
    return isBoolSettingEnabledInDefinition(
        create_query, "leader_election", local_context->getMergeTreeSettings()[MergeTreeSetting::leader_election]);
}

TableZnodeInfo DatabaseOrdinary::checkReplicaPathIsSafe(const ASTCreateQuery & create_query, ContextPtr local_context, bool stores_path_literally)
{
    /// A conversion mints a path the table never had, so the substituted name is validated as strictly
    /// as a CREATE validates it -- but one level below CREATE, because the requirement that a path start
    /// with '/' applies to a genuinely new table, not to a template this server has long been expanding.
    const auto & server_settings = local_context->getServerSettings();
    auto znode_info = TableZnodeInfo::resolve(
        server_settings[ServerSetting::default_replica_path],
        server_settings[ServerSetting::default_replica_name],
        StorageID(create_query.getDatabase(), create_query.getTable(), create_query.uuid),
        create_query,
        LoadingStrictnessLevel::SECONDARY_CREATE,
        local_context,
        /*validate_substitutions=*/true);

    /// The replica name is resolved with a Nil UUID above, so a {uuid} in `default_replica_name` has already
    /// been rejected here: the literal path is the only thing that outlives the temporary UUID of the conversion.
    if (stores_path_literally)
        znode_info.checkPrefixForDropRecoverableFromPath(
            StorageID(create_query.getDatabase(), create_query.getTable(), create_query.uuid), local_context);

    return znode_info;
}

String DatabaseOrdinary::getConvertedMergeTreeEngineName(const String & engine_name, bool replicated)
{
    if (replicated)
        return "Replicated" + engine_name;
    chassert(engine_name.starts_with("Replicated"));
    return engine_name.substr(strlen("Replicated"));
}

void DatabaseOrdinary::setMergeTreeEngine(ASTCreateQuery & create_query, ContextPtr local_context, bool replicated, const TableZnodeInfo * ordinary_znode_info)
{
    auto * storage = create_query.storage;
    auto args = make_intrusive<ASTExpressionList>();
    auto engine = make_intrusive<ASTFunction>();
    const String engine_name = getConvertedMergeTreeEngineName(storage->engine->name, replicated);

    if (replicated)
    {
        const auto & server_settings = local_context->getServerSettings();
        String replica_path = server_settings[ServerSetting::default_replica_path];
        String replica_name = server_settings[ServerSetting::default_replica_name];
        if (ordinary_znode_info)
        {
            Macros::MacroExpansionInfo info;
            info.table_id = StorageID(create_query.getDatabase(), create_query.getTable(), create_query.uuid);
            info.expand_special_macros_only = false;
            replica_path = local_context->getMacros()->expand(replica_path, info);
            replica_name = ordinary_znode_info->replica_name_for_metadata;
        }

        args->children.push_back(make_intrusive<ASTLiteral>(replica_path));
        args->children.push_back(make_intrusive<ASTLiteral>(replica_name));

        /// Add old engine's arguments
        if (storage->engine->arguments)
        {
            for (size_t i = 0; i < storage->engine->arguments->children.size(); ++i)
                args->children.push_back(storage->engine->arguments->children[i]->clone());
        }
    }
    else
    {
        /// Add old engine's arguments without first two
        if (storage->engine->arguments)
        {
            for (size_t i = 2; i < storage->engine->arguments->children.size(); ++i)
                args->children.push_back(storage->engine->arguments->children[i]->clone());
        }
    }

    /// Set new engine for the old query
    engine->name = engine_name;
    engine->arguments = args;
    engine->setNoEmptyArgs(true);
    create_query.storage->set(create_query.storage->engine, engine->clone());
}

StoragePolicyPtr DatabaseOrdinary::getStoragePolicyFromCreateQuery(const ASTCreateQuery & create_query, bool create_custom_disk) const
{
    /// The `convert_to_replicated` flag is looked up on the first disk of the table's storage policy, and
    /// both phases of the conversion have to resolve it identically. The policy is taken from the CREATE
    /// query rather than from the storage object, because a lazily loaded table has no storage object yet.
    /// The resolution mirrors `MergeTreeData::getStoragePolicy`: a `disk` setting takes precedence over
    /// `storage_policy`.
    ///
    /// An inline `disk(...)` definition is resolved only with `create_custom_disk`, because resolving it
    /// instantiates the custom disk. Without `lazy_load_tables` the table is loaded right after the metadata
    /// scan, which creates the same disk anyway, so it costs nothing. With `lazy_load_tables` it would create
    /// the disk (and read the substitutions file for an `include`) for a table that is otherwise deferred
    /// until first access, so nullptr is returned instead and the flag is not looked for.
    if (create_query.storage)
    {
        if (auto * query_settings = create_query.storage->settings)
        {
            if (const Field * disk_setting = query_settings->changes.tryGet("disk"))
            {
                CustomType custom;
                if (disk_setting->tryGet<CustomType>(custom) && 0 == strcmp(custom.getTypeName(), "AST")
                    && isDiskFunction(dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast))
                {
                    if (!create_custom_disk)
                        return nullptr;

                    /// The disk is cached by its definition and reused when the table is loaded, so it has to be
                    /// created exactly as `registerStorageMergeTree` creates it, with the exemption of `system` tables.
                    SettingChange change{"disk", *disk_setting};
                    MergeTreeSettings::resolveDiskSetting(
                        change,
                        getContext(),
                        /* is_loading_from_existing_metadata = */ true,
                        /* for_system_database = */ getDatabaseName() == DatabaseCatalog::SYSTEM_DATABASE);
                    return getContext()->getStoragePolicyFromDisk(change.value.safeGet<String>());
                }
                return getContext()->getStoragePolicyFromDisk(disk_setting->safeGet<String>());
            }

            if (const Field * policy_setting = query_settings->changes.tryGet("storage_policy"))
                return getContext()->getStoragePolicy(policy_setting->safeGet<String>());
        }
    }

    MergeTreeSettings default_settings = getContext()->getMergeTreeSettings();
    return getContext()->getStoragePolicy(default_settings[MergeTreeSetting::storage_policy]);
}

String DatabaseOrdinary::getConvertToReplicatedFlagPath(const ASTCreateQuery & create_query)
{
    return pathToGenericString(fs::path(getTableDataPath(create_query)) / CONVERT_TO_REPLICATED_FLAG_NAME);
}

String DatabaseOrdinary::getConvertToReplicatedFlagPath(const String & table_name)
{
    return pathToGenericString(fs::path(getTableDataPath(table_name)) / CONVERT_TO_REPLICATED_FLAG_NAME);
}

void DatabaseOrdinary::convertMergeTreeToReplicatedIfNeeded(ASTPtr ast, const QualifiedTableName & qualified_name, const String & file_name)
{
    auto db_disk = getDisk();

    fs::path path(getMetadataPath());
    fs::path file_path(file_name);
    fs::path full_path = path / file_path;

    auto & create_query = ast->as<ASTCreateQuery &>();

    if (!create_query.storage || !create_query.storage->engine->name.ends_with("MergeTree") || create_query.storage->engine->name.starts_with("Replicated") || create_query.storage->engine->name.starts_with("Shared"))
        return;

    /// Get table's storage policy
    /// A table on an inline `disk(...)` definition in a database with `lazy_load_tables` is not looked at:
    /// the second phase reports the flag if the table is ever loaded eagerly with it.
    auto policy = getStoragePolicyFromCreateQuery(
        create_query, /* create_custom_disk = */ !database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables]);
    if (!policy)
        return;

    auto convert_to_replicated_flag_path = getConvertToReplicatedFlagPath(create_query);

    auto storage_disks = policy->getDisks();
    auto checking_disk = storage_disks.empty() ? getDisk() : storage_disks[0];
    if (!checking_disk->existsFile(convert_to_replicated_flag_path))
        return;

    LOG_INFO(log, "Found {} flag for table {}. Will try to change it's engine in metadata to replicated.", CONVERT_TO_REPLICATED_FLAG_NAME, backQuote(qualified_name.getFullName()));

    /** `table_readonly` is not supported for `ReplicatedMergeTree`, and a converted table keeps the
      * settings of the table it was converted from, so converting would produce a replicated table
      * in the state the checks around it exist to make unrepresentable. Leave the table alone and
      * say so: it keeps loading and serving as it is, `MODIFY SETTING table_readonly = 0` is allowed
      * on it, and the flag stays in place, so the conversion happens on the next start once the
      * setting is off. Throwing here would take the table down with the whole database load, and
      * the setting could then not be changed at all. The setting can also come from the server's
      * config defaults rather than the definition; an explicit `0` in the definition overrides them.
      */
    if (isTableReadonlyAsReplicated(create_query, getContext()))
    {
        LOG_ERROR(
            log,
            "Not converting table {} to replicated: it would have `table_readonly = 1` (from its definition or the server's "
            "`merge_tree` / `replicated_merge_tree` defaults), which is not supported for "
            "ReplicatedMergeTree. Turn it off with `ALTER TABLE ... MODIFY SETTING table_readonly = 0`; the {} flag is kept, "
            "so the conversion runs on the next start.",
            backQuote(qualified_name.getFullName()),
            CONVERT_TO_REPLICATED_FLAG_NAME);
        return;
    }

    /// `leader_election` is supported only for `MergeTree`, and `StorageReplicatedMergeTree` refuses
    /// to attach with it. Converting would persist a definition that can no longer be loaded at all,
    /// so the table is left alone the same way. The table is also left alone when its own effective
    /// value (its definition, or the `merge_tree` defaults) enables `leader_election`, even if the
    /// `replicated_merge_tree` defaults turn it off: the shared data of such a table may be owned
    /// through the lease by other nodes, and the conversion would take it out of that coordination.
    if (hasLeaderElectionAsReplicated(create_query, getContext()) || hasLeaderElectionAsNotReplicated(create_query, getContext()))
    {
        LOG_ERROR(
            log,
            "Not converting table {} to replicated: it has or would have `leader_election = 1` (from its definition or the "
            "server's `merge_tree` / `replicated_merge_tree` defaults), which is not supported for "
            "ReplicatedMergeTree. The {} flag is kept, so the conversion runs on the next start once the setting is off.",
            backQuote(qualified_name.getFullName()),
            CONVERT_TO_REPLICATED_FLAG_NAME);
        return;
    }

    const bool ordinary_database = getUUID() == UUIDHelpers::Nil;
    if (ordinary_database)
    {
        create_query.uuid = UUIDHelpers::generateV4();
        create_query.has_uuid = true;
    }
    const auto znode_info = checkReplicaPathIsSafe(create_query, getContext(), /*stores_path_literally=*/ordinary_database);
    checkReplicaPathExists(znode_info, StorageID(create_query.getDatabase(), create_query.getTable(), create_query.uuid), getContext());
    setMergeTreeEngine(create_query, getContext(), /*replicated*/ true, ordinary_database ? &znode_info : nullptr);
    if (ordinary_database)
    {
        create_query.uuid = UUIDHelpers::Nil;
        create_query.has_uuid = false;
    }

    /// The same normalization `ATTACH TABLE ... AS REPLICATED` does: a part that still carries `txn_version.txt`
    /// makes the loaded `ReplicatedMergeTree` set `transactions_enabled`, and every replicated merge, which runs
    /// without a transaction, is then cancelled in `renameMergedTemporaryPart`. Nothing holds the table at this
    /// point -- it has not been loaded yet -- so the files can go away right here.
    InterpreterCreateQuery::clearTransactionMetadata(getTableDataPath(create_query), getContext());

    /// Write changes to metadata
    String table_metadata_path = pathToGenericString(full_path);
    String table_metadata_tmp_path = table_metadata_path + ".tmp";
    String statement = getObjectDefinitionFromCreateQuery(ast);
    writeMetadataFile(
        db_disk,
        /*file_path=*/table_metadata_tmp_path,
        /*content=*/statement,
        /*fsync_metadata=*/getContext()->getSettingsRef()[Setting::fsync_metadata]);

    db_disk->replaceFile(table_metadata_tmp_path, table_metadata_path);

    LOG_INFO(
        log,
        "Engine of table {} is set to replicated in metadata. Not removing {} flag until table is loaded and metadata in zookeeper is restored.",
        backQuote(qualified_name.getFullName()),
        CONVERT_TO_REPLICATED_FLAG_NAME
    );
}

bool DatabaseOrdinary::readsDefinitionsOnDemand() const
{
    std::lock_guard lock(mutex);
    return on_demand_loading_mode.has_value();
}

void DatabaseOrdinary::beforeLoadingMetadata(ContextMutablePtr /*context*/, LoadingStrictnessLevel mode)
{
    if (!loadsTablesLazily() || !metadata_disk_ptr->isReadOnly() || mode == LoadingStrictnessLevel::FORCE_RESTORE)
        return;

    std::lock_guard lock(mutex);
    on_demand_loading_mode = mode;
}

void DatabaseOrdinary::parseTableMetadata(
    const String & file_name,
    ContextPtr local_context,
    ParsedTablesMetadata & metadata,
    bool is_startup)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseOrdinary::parseTableMetadata");
    auto db_disk = getDisk();
    const String current_database_name = getDatabaseName();
    fs::path path(getMetadataPath());
    fs::path file_path(file_name);
    fs::path full_path = path / file_path;

    try
    {
        auto ast
            = parseQueryFromMetadata(log, local_context, db_disk, full_path.string(), /*throw_on_error*/ true, /*remove_empty*/ false);
        if (ast)
        {
            FunctionNameNormalizer::visit(ast.get());
            auto * create_query = ast->as<ASTCreateQuery>();
            create_query->setDatabase(current_database_name);

            /// Even if we don't load the table we can still mark the uuid of it as taken.
            if (create_query->uuid != UUIDHelpers::Nil)
            {
                /// A bit tricky way to distinguish ATTACH DATABASE and server startup (actually it's "force_attach" flag).
                /// When attaching a database with a read-only disk, the UUIDs do not exist, we add them manually.
                if (is_startup
                    || ((db_disk->isReadOnly() || readsDefinitionsOnDemand())
                        && !DatabaseCatalog::instance().hasUUIDMapping(create_query->uuid)))
                {
                    /// Server is starting up. Lock UUID used by permanently detached table.
                    DatabaseCatalog::instance().addUUIDMapping(create_query->uuid);
                }
                else if (!DatabaseCatalog::instance().hasUUIDMapping(create_query->uuid))
                {
                    /// It's ATTACH DATABASE. UUID for permanently detached table must be already locked.
                    /// FIXME MaterializedPostgreSQL works with UUIDs incorrectly and breaks invariants
                    if (getEngineName() != "MaterializedPostgreSQL")
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find UUID mapping for {}, it's a bug", create_query->uuid);
                }
            }

            if (db_disk->existsFile(full_path.string() + detached_suffix))
            {
                const std::string table_name = unescapeForFileName(file_name.substr(0, file_name.size() - 4));
                LOG_DEBUG(log, "Skipping permanently detached table {}.", backQuote(table_name));

                std::lock_guard lock(mutex);
                permanently_detached_tables.push_back(table_name);

                const auto detached_table_name = create_query->getTable();

                snapshot_detached_tables.emplace(
                    detached_table_name,
                    SnapshotDetachedTable{
                        .database = create_query->getDatabase(),
                        .table = detached_table_name,
                        .uuid = create_query->uuid,
                        .metadata_path = getObjectMetadataPath(detached_table_name),
                        .is_permanently = true});

                LOG_TRACE(log, "Add permanently detached table {} to system.detached_tables", detached_table_name);
                return;
            }

            QualifiedTableName qualified_name{current_database_name, create_query->getTable()};

            convertMergeTreeToReplicatedIfNeeded(ast, qualified_name, file_name);

            /// A lazily loaded table has no storage policy until it is materialized, so remember the definition
            /// of every table that may still have to finish the conversion, for `restoreMetadataAfterConvertingToReplicated`.
            /// Other tables are skipped there without reading their metadata again.
            if (database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables] && create_query->storage
                && create_query->storage->engine && create_query->storage->engine->name.starts_with("Replicated")
                && create_query->storage->engine->name.ends_with("MergeTree"))
            {
                std::lock_guard lock(mutex);
                lazy_replicated_create_queries[qualified_name.table] = ast;
            }

            {
                SelectIntersectExceptQueryVisitor::Data data{local_context->getSettingsRef()[Setting::intersect_default_mode], local_context->getSettingsRef()[Setting::except_default_mode]};
                SelectIntersectExceptQueryVisitor{data}.visit(ast);
            }
            {
                NormalizeSelectWithUnionQueryVisitor::Data data{local_context->getSettingsRef()[Setting::union_default_mode]};
                NormalizeSelectWithUnionQueryVisitor{data}.visit(ast);
            }
            std::lock_guard lock{metadata.mutex};
            metadata.parsed_tables[qualified_name] = ParsedTableMetadata{full_path.string(), ast};
            metadata.total_dictionaries += create_query->is_dictionary;
            metadata.total_materialized_views += create_query->is_materialized_view;
        }
    }
    catch (Exception & e)
    {
        /// A syntax error quotes the file without hiding secrets, and any query can start a load on demand.
        if (e.code() == ErrorCodes::SYNTAX_ERROR && readsDefinitionsOnDemand())
        {
            tryLogCurrentException(log);
            throw Exception(ErrorCodes::SYNTAX_ERROR, "Cannot parse definition from metadata file {}", full_path.string());
        }
        e.addMessage("Cannot parse definition from metadata file " + full_path.string());
        throw;
    }
}

void DatabaseOrdinary::listTablesToLoadOnDemand()
{
    auto db_disk = getDisk();
    const String current_database_name = getDatabaseName();

    std::unordered_set<String> detached_flags;
    if (db_disk->existsDirectory(getMetadataPath()))
        for (const auto it = db_disk->iterateDirectory(getMetadataPath()); it->isValid(); it->next())
            if (it->name().ends_with(detached_suffix))
                detached_flags.insert(it->name());

    iterateMetadataFiles([&](const String & file_name)
    {
        const String table_name = unescapeForFileName(file_name.substr(0, file_name.size() - strlen(".sql")));

        std::lock_guard lock(mutex);
        if (!detached_flags.contains(file_name + detached_suffix))
        {
            startup_table.emplace(table_name, nullptr);
            return;
        }

        permanently_detached_tables.push_back(table_name);
        snapshot_detached_tables.emplace(
            table_name,
            SnapshotDetachedTable{
                .database = current_database_name,
                .table = table_name,
                .metadata_path = getObjectMetadataPath(table_name),
                .is_permanently = true});
    });

    std::lock_guard lock(mutex);
    LOG_INFO(log, "Database {} has {} tables and {} permanently detached tables, their definitions will be read on demand",
        current_database_name, startup_table.size(), permanently_detached_tables.size());
}

void DatabaseOrdinary::loadTablesMetadata(ContextPtr local_context, ParsedTablesMetadata & metadata, bool is_startup)
{
    if (readsDefinitionsOnDemand())
    {
        listTablesToLoadOnDemand();
        return;
    }

    auto db_disk = getDisk();

    size_t prev_tables_count = metadata.parsed_tables.size();
    size_t prev_total_dictionaries = metadata.total_dictionaries;
    size_t prev_total_materialized_views = metadata.total_materialized_views;

    /// The metadata files of the temporary tables of `CREATE OR REPLACE` are processed after all other files,
    /// because they may duplicate the metadata of another table. On a disk without atomic renames (such as
    /// `plain_rewritable` object storage), a rename copies the file and then removes the source, so if the
    /// server is killed in between, both the temporary name and the final name refer to the same table
    /// (with the same UUID).
    std::mutex tmp_replace_files_mutex;
    std::vector<String> tmp_replace_files;

    iterateMetadataFiles([&](const String & file_name)
    {
        if (endsWith(file_name, ".sql")
            && TemporaryReplaceTableName::fromString(unescapeForFileName(file_name.substr(0, file_name.size() - strlen(".sql")))))
        {
            std::lock_guard lock(tmp_replace_files_mutex);
            tmp_replace_files.push_back(file_name);
            return;
        }
        parseTableMetadata(file_name, local_context, metadata, is_startup);
    });

    for (const auto & file_name : tmp_replace_files)
    {
        String full_path = (fs::path(getMetadataPath()) / file_name).string();
        auto ast = parseQueryFromMetadata(log, local_context, db_disk, full_path, /*throw_on_error*/ true, /*remove_empty*/ false);
        const auto * create_query = ast ? ast->as<ASTCreateQuery>() : nullptr;

        std::optional<String> duplicate_of_path;
        if (create_query && create_query->uuid != UUIDHelpers::Nil)
        {
            std::lock_guard lock{metadata.mutex};
            for (const auto & [name, parsed] : metadata.parsed_tables)
            {
                if (name.database == TSA_SUPPRESS_WARNING_FOR_READ(database_name)
                    && parsed.ast->as<const ASTCreateQuery &>().uuid == create_query->uuid)
                {
                    duplicate_of_path = parsed.path;
                    break;
                }
            }
        }

        if (!duplicate_of_path)
        {
            parseTableMetadata(file_name, local_context, metadata, is_startup);
            continue;
        }

        /// The data of an `Atomic` table is addressed by its UUID, so only the metadata file is removed.
        LOG_WARNING(log, "Metadata file {} refers to the same table (UUID {}) as {}, which is a leftover of an interrupted rename"
            " of a temporary table of `CREATE OR REPLACE`. Removing it.",
            full_path, create_query->uuid, *duplicate_of_path);
        if (!db_disk->isReadOnly())
            db_disk->removeFile(full_path);
    }

    size_t objects_in_database = metadata.parsed_tables.size() - prev_tables_count;
    size_t dictionaries_in_database = metadata.total_dictionaries - prev_total_dictionaries;
    size_t materialized_views_in_database = metadata.total_materialized_views - prev_total_materialized_views;
    size_t tables_in_database = objects_in_database - dictionaries_in_database;

    LOG_INFO(log, "Metadata processed, database {} has {} tables, {} dictionaries and {} materialized views in total.",
             TSA_SUPPRESS_WARNING_FOR_READ(database_name), tables_in_database, dictionaries_in_database, materialized_views_in_database);
}

void DatabaseOrdinary::loadTableFromMetadata(
    ContextMutablePtr local_context,
    const String & file_path,
    const QualifiedTableName & name,
    const ASTPtr & ast,
    LoadingStrictnessLevel mode)
{
    chassert(name.database == TSA_SUPPRESS_WARNING_FOR_READ(database_name));
    const auto & query = ast->as<const ASTCreateQuery &>();

    if (shouldLazyLoad(query, name, mode))
    {
        loadTableLazy(local_context, name, ast, mode);
        return;
    }

    LOG_TRACE(log, "Loading table {}", name.getFullName());

    constexpr size_t max_tries = 3;
    size_t tries = 0;
    time_t sleep_time = 1;

    while (true)
    {
        try
        {
            auto [table_name, table] = createTableFromAST(
                query,
                name.database,
                getTableDataPath(query),
                local_context,
                mode);

            attachTable(local_context, table_name, table, getTableDataPath(query));
            return;
        }
        catch (Coordination::Exception & e)
        {
            e.addMessage(
                "Cannot attach table " + backQuote(name.database) + "." + backQuote(query.getTable()) + " from metadata file " + file_path
                + " from query " + query.formatForErrorMessage());

            if (!Coordination::isHardwareError(e.code))
                throw;
            tryLogCurrentException(log);
            sleepForSeconds(sleep_time);
            sleep_time *= 2;
            ++tries;
            if (tries > max_tries)
                throw;
        }
        catch (Exception & e)
        {
            e.addMessage(
                "Cannot attach table " + backQuote(name.database) + "." + backQuote(query.getTable()) + " from metadata file " + file_path
                + " from query " + query.formatForErrorMessage());
            throw;
        }
    }
}

/// These engines run their ingestion in a background job that only `startup` starts.
static bool isPushSourceEngine(const String & engine_name)
{
    static const std::unordered_set<std::string_view> push_source_engines
        = {"Kafka", "RabbitMQ", "NATS", "Pulsar", "FileLog", "S3Queue", "AzureQueue"};

    return push_source_engines.contains(engine_name);
}

/// Background work that deferring would cancel, or nothing to load, so these are never deferred.
static bool isEagerEngine(const String & engine_name)
{
    static const std::unordered_set<std::string_view> eager_engines
        = {"Distributed", "Buffer", "MaterializedPostgreSQL", "Merge", "Memory"};

    return eager_engines.contains(engine_name);
}

bool DatabaseOrdinary::loadsTablesLazily() const
{
    return database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables];
}

bool DatabaseOrdinary::shouldLazyLoad(const ASTCreateQuery & query, const QualifiedTableName & name, LoadingStrictnessLevel mode) const
{
    if (!database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables])
        return false;

    if (query.is_ordinary_view || query.is_materialized_view || query.is_dictionary
        || query.isParameterizedView())
        return false;

    /// A lazy proxy would hide the TimeSeries type from the cross-database rename guard, so its
    /// inner tables could be orphaned by a cross-database move. Load it eagerly, as for views.
    if (query.is_time_series_table)
        return false;

    /// A lazy proxy would hide the `Alias` type from the target-table access checks, so the alias's
    /// metadata could be read without a grant on the target. Load it eagerly, as for views.
    if (query.storage && query.storage->engine && query.storage->engine->name == "Alias")
        return false;

    /// A lazy proxy would hide the dictionary kind from the access checks of `DROP` and `RENAME`.
    if (query.storage && query.storage->engine && query.storage->engine->name == "Dictionary")
        return false;

    if (query.storage && query.storage->engine && isEagerEngine(query.storage->engine->name))
        return false;

    /// Already handled by `StorageTableFunctionProxy`.
    if (query.as_table_function)
        return false;

    /// A push source starts the background job that feeds its materialized views in its own `startup`,
    /// which the lazy stand-in never calls: nothing reads such a table directly, so the consumer would
    /// never start and the ingestion would stall silently until the table is read by hand. Load it
    /// eagerly, as views are - but only when it really has a materialized view to feed, so that an
    /// unused source table still costs nothing to load.
    ///
    /// `TablesLoader` publishes the view dependencies of everything it is about to load into
    /// `DatabaseCatalog` before it creates the loading jobs, so the graph is already complete here,
    /// and it also holds the views of the databases that were loaded earlier. A view created later
    /// resolves its source table, and that materializes and starts up the stand-in on the spot,
    /// through `StorageTableProxy::getStorageSnapshot`.
    /// The graph is not complete if definitions are read on demand.
    if (query.storage && query.storage->engine && isPushSourceEngine(query.storage->engine->name)
        && (readsDefinitionsOnDemand() || !DatabaseCatalog::instance().getDependentViews(StorageID{name}).empty()))
        return false;

    if (mode == LoadingStrictnessLevel::FORCE_RESTORE)
        return false;

    return true;
}

void DatabaseOrdinary::loadTableLazy(
    ContextMutablePtr local_context,
    const QualifiedTableName & name,
    const ASTPtr & ast,
    LoadingStrictnessLevel mode)
{
    const auto & query = ast->as<const ASTCreateQuery &>();

    LOG_TRACE(log, "Lazy-loading table {}", name.getFullName());

    ColumnsDescription columns;
    if (query.columns_list && query.columns_list->columns)
        columns = InterpreterCreateQuery::getColumnsDescription(
            *query.columns_list, local_context, mode);

    StorageID table_id(name.database, query.getTable(), query.uuid);
    String table_data_path = getTableDataPath(query);

    auto get_nested = [query_str = ast->formatWithSecretsMultiLine(),
                        db_name = name.database,
                        table_data_path,
                        global_context = local_context->getGlobalContext(),
                        mode]() -> StoragePtr
    {
        auto load_context = Context::createCopy(global_context);
        ParserCreateQuery parser;
        ASTPtr parsed_ast = parseQuery(
            parser,
            query_str.data(),
            query_str.data() + query_str.size(),
            "lazy load",
            0,
            load_context->getSettingsRef()[Setting::max_parser_depth],
            load_context->getSettingsRef()[Setting::max_parser_backtracks]);
        const auto & create_query = parsed_ast->as<const ASTCreateQuery &>();
        auto [_, table] = createTableFromAST(
            create_query, db_name, table_data_path, load_context, mode);

        /// The database keeps a `StorageTableProxy` in place of a lazily loaded table, and the proxy does not pass
        /// `dropSkipsDataDirectoryCleanup` and `checkTableCanBeRenamed` to the table: `DROP TABLE` would remove
        /// the shared data of a table with `leader_election`, and `RENAME TABLE` would not be refused.
        if (table->dropSkipsDataDirectoryCleanup())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Table {} has `leader_election` enabled, which is not supported for a lazily loaded table "
                "(the `lazy_load_tables` setting of the database)",
                table->getStorageID().getNameForLogs());

        return table;
    };

    auto proxy = std::make_shared<StorageTableProxy>(
        table_id, std::move(get_nested), std::move(columns));

    attachTable(local_context, query.getTable(), proxy, table_data_path);
}

LoadTaskPtr DatabaseOrdinary::loadTableFromMetadataAsync(
    AsyncLoader & async_loader,
    LoadJobSet load_after,
    ContextMutablePtr local_context,
    const String & file_path,
    const QualifiedTableName & name,
    const ASTPtr & ast,
    LoadingStrictnessLevel mode)
{
    TransactionManager::increaseAsyncTablesLoadingJobNumber();
    std::scoped_lock lock(mutex);
    auto job = makeLoadJob(
        std::move(load_after),
        TablesLoaderBackgroundLoadPoolId,
        fmt::format("load table {}", name.getFullName()),
        [this, local_context, file_path, name, ast, mode](AsyncLoader &, const LoadJobPtr &)
        {
            SCOPE_EXIT(TransactionManager::decreaseAsyncTablesLoadingJobNumber(););
            loadTableFromMetadata(local_context, file_path, name, ast, mode);
        });

    return load_table[name.table] = makeLoadTask(async_loader, {job});
}

void DatabaseOrdinary::restoreMetadataAfterConvertingToReplicated(StoragePtr table, const QualifiedTableName & name)
{
    /// With `lazy_load_tables` the catalog holds a stand-in whose `startup` did nothing, so a cast would not see
    /// the real engine and the whole restore would be skipped - the table would stay replicated with no metadata
    /// in ZooKeeper, i.e. read-only, and the flag would never be removed, so no restart could ever heal it.
    /// So look for the flag before touching the storage, and materialize the stand-in only when it is there.
    ///
    /// A stand-in has no storage policy of its own, and materializing every deferred table just to ask it for its
    /// disks would defeat `lazy_load_tables`. Resolve the policy from the CREATE query remembered by the metadata
    /// scan instead - the way `convertMergeTreeToReplicatedIfNeeded` did when it found the flag - so that both
    /// phases look at the same disk even when the table is on a non-default `storage_policy`. A stand-in that is
    /// not remembered is not a `Replicated*MergeTree` table and cannot have the conversion pending.
    StoragePolicyPtr storage_policy;
    const auto * proxy = dynamic_cast<const StorageProxy *>(table.get());
    if (proxy && proxy->isLazyStandIn())
    {
        ASTPtr create_query;
        {
            std::lock_guard lock(mutex);
            auto it = lazy_replicated_create_queries.find(name.table);
            if (it == lazy_replicated_create_queries.end())
                return;
            create_query = std::move(it->second);
            lazy_replicated_create_queries.erase(it);
        }

        /// The first phase does not resolve an inline `disk(...)` definition with `lazy_load_tables`, so it never
        /// converts such a table.
        storage_policy = getStoragePolicyFromCreateQuery(create_query->as<const ASTCreateQuery &>(), /* create_custom_disk = */ false);
        if (!storage_policy)
            return;
    }
    else
    {
        auto loaded_rmt = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Skip);
        if (!loaded_rmt)
            return;
        storage_policy = loaded_rmt->getStoragePolicy();
    }

    auto convert_to_replicated_flag_path = getConvertToReplicatedFlagPath(name.table);

    auto storage_disks = storage_policy->getDisks();
    auto checking_disk = storage_disks.empty() ? getDisk() : storage_disks[0];
    if (!checking_disk->existsFile(convert_to_replicated_flag_path))
        return;

    auto rmt = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Load);
    if (!rmt)
    {
        /// Say so instead of ignoring the flag silently; it is kept, so the conversion runs on a later start.
        LOG_WARNING(
            log,
            "Table {} has the {} flag, but it was not converted to ReplicatedMergeTree. The flag is kept.",
            backQuote(name.getFullName()),
            CONVERT_TO_REPLICATED_FLAG_NAME);
        return;
    }

    checking_disk->removeFileIfExists(convert_to_replicated_flag_path);
    LOG_INFO
    (
        log,
        "Removing convert to replicated flag for {}.",
        backQuote(name.getFullName())
    );

    auto has_metadata = rmt->hasMetadataInZooKeeper();
    if (!has_metadata.has_value())
    {
        LOG_WARNING
        (
            log,
            "No connection to ZooKeeper, can't restore metadata for {} in ZooKeeper after conversion. Run SYSTEM RESTORE REPLICA while connected to ZooKeeper.",
            backQuote(name.getFullName())
        );
    }
    else if (*has_metadata)
    {
        LOG_INFO
        (
            log,
            "Table {} already has metatada in ZooKeeper.",
            backQuote(name.getFullName())
        );
    }
    else
    {
        rmt->restoreMetadataInZooKeeper(/* zookeeper_retries_info = */ {}, false);
        LOG_INFO
        (
            log,
            "Metadata in ZooKeeper for {} is restored.",
            backQuote(name.getFullName())
        );
    }
}

LoadTaskPtr DatabaseOrdinary::getStartupTaskUnlocked(const String & table_name, LoadTaskPtr & task) const
{
    if (on_demand_loading_mode && (!task || (*task->goals().begin())->status() == LoadStatus::FAILED))
    {
        auto job = makeLoadJob(
            LoadJobSet{},
            TablesLoaderBackgroundLoadPoolId,
            fmt::format("load table {}.{}", database_name, table_name),
            [this, table_name, mode = *on_demand_loading_mode] (AsyncLoader &, const LoadJobPtr &)
            {
                const_cast<DatabaseOrdinary *>(this)->loadTableOnDemand(table_name, mode);
            });
        task = makeLoadTask(getContext()->getAsyncLoader(), {job});
    }
    return task;
}

LoadTaskPtr DatabaseOrdinary::tryGetOnDemandTaskUnlocked(const String & table_name) const
{
    auto it = startup_table.find(table_name);
    if (!on_demand_loading_mode || it == startup_table.end())
        return nullptr;
    return it->second ? it->second : getStartupTaskUnlocked(table_name, it->second);
}

void DatabaseOrdinary::loadTableOnDemand(const String & table_name, LoadingStrictnessLevel mode)
{
    {
        std::lock_guard lock(mutex);
        if (!startup_table.contains(table_name))
            throw Exception(ErrorCodes::ASYNC_LOAD_CANCELED, "Table {} is not loaded, because its database is being detached", backQuote(table_name));
    }

    const QualifiedTableName name{getDatabaseName(), table_name};

    /// The table is attached already if only its startup failed the last time.
    if (!tryGetTableNoWait(table_name))
    {
        auto global_context = getContext();
        /// The same as in `TablesLoader`.
        auto load_context = Context::createCopy(global_context);
        load_context->setSetting("cast_ipv4_ipv6_default_on_conversion_error", 1);

        ParsedTablesMetadata metadata;
        parseTableMetadata(escapeForFileName(table_name) + ".sql", load_context, metadata, /*is_startup=*/ false);

        /// It was permanently detached after the tables were listed.
        if (metadata.parsed_tables.empty())
            return;

        const auto & [path, ast] = metadata.parsed_tables.begin()->second;
        auto & create = ast->as<ASTCreateQuery &>();
        create.setTable(table_name);

        /// Two tables with the same UUID would use the same data. An interrupted rename can leave such definitions.
        if (create.uuid != UUIDHelpers::Nil)
        {
            std::lock_guard lock(mutex);
            const auto & owner = on_demand_table_uuids.try_emplace(create.uuid, table_name).first->second;
            if (owner != table_name || DatabaseCatalog::instance().tryGetByUUID(create.uuid).first)
                throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Cannot load table {}: its UUID {} is already in use",
                    name.getFullName(), create.uuid);
        }

        const auto ref_dependencies = getDependenciesFromCreateQuery(
            global_context, name, ast, global_context->getCurrentDatabase(), /*can_throw=*/ false, /*validate_current_database=*/ false);
        const auto loading_dependencies = getLoadingDependenciesFromCreateQuery(global_context, name, ast);
        DatabaseCatalog::instance().checkTableCanBeAddedWithNoCyclicDependencies(name, {}, loading_dependencies);
        DatabaseCatalog::instance().updateDependencies(
            StorageID{name},
            ref_dependencies.dependencies,
            loading_dependencies,
            ref_dependencies.mv_from_dependency ? TableNamesSet{ref_dependencies.mv_from_dependency->getQualifiedName()} : TableNamesSet{});

        /// Views and `TimeSeries` tables find their inner tables by UUID, and such a lookup does not wait until a table is loaded.
        if (create.targets && create.uuid != UUIDHelpers::Nil)
        {
            const String suffix = "." + toString(create.uuid);
            getTablesIterator(
                load_context,
                [&](const String & inner_name) { return inner_name.starts_with(".inner_id.") && inner_name.ends_with(suffix); },
                /*skip_not_loaded=*/ false);
        }

        loadTableFromMetadata(load_context, path, name, ast, mode);
    }

    startupTable(name);
}

void DatabaseOrdinary::loadTableByUUIDOnDemand(const UUID & uuid) const
{
    Strings not_loaded_tables;
    {
        std::lock_guard lock(mutex);
        if (!on_demand_loading_mode)
            return;
        for (const auto & [table_name, _] : startup_table)
            if (!tables.contains(table_name))
                not_loaded_tables.push_back(table_name);
    }
    if (not_loaded_tables.empty())
        return;

    std::mutex found_table_mutex;
    std::optional<String> found_table;
    {
        /// The log lines name tables that the user may not see.
        CurrentThread::HideLogsFromClientScope hide_logs_from_client;
        ThreadPool pool(CurrentMetrics::DatabaseOnDiskThreads, CurrentMetrics::DatabaseOnDiskThreadsActive, CurrentMetrics::DatabaseOnDiskThreadsScheduled);
        ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::DATABASE_ON_DISK);
        for (const auto & table_name : not_loaded_tables)
        {
            runner.enqueueAndKeepTrack([&]
            {
                try
                {
                    auto create_query = getCreateQueryFromMetadata(table_name, /*throw_on_error=*/ true);
                    if (create_query->as<const ASTCreateQuery &>().uuid == uuid)
                    {
                        std::lock_guard lock(found_table_mutex);
                        found_table = table_name;
                    }
                }
                catch (...)
                {
                    /// Most likely it is not the table that the query needs.
                    tryLogCurrentException(log);
                }
            });
        }
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    if (found_table)
        waitTableStarted(*found_table);
}

void DatabaseOrdinary::startupTable(const QualifiedTableName & name)
{
    auto table = tryGetTableNoWait(name.table);
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {}.{} doesn't exist during startup",
            backQuote(name.database), backQuote(name.table));

    /// Since startup() method can use physical paths on disk we don't allow any exclusive actions (rename, drop so on)
    /// until startup finished.
    auto table_lock_holder = table->lockForShare(RWLockImpl::NO_QUERY, getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
    table->startup();

    /// If table is ReplicatedMergeTree after conversion from MergeTree,
    /// it is in readonly mode due to metadata in zookeeper missing.
    restoreMetadataAfterConvertingToReplicated(table, name);
}

LoadTaskPtr DatabaseOrdinary::startupTableAsync(
    AsyncLoader & async_loader,
    LoadJobSet startup_after,
    const QualifiedTableName & name,
    LoadingStrictnessLevel /*mode*/)
{
    std::scoped_lock lock(mutex);

    /// Initialize progress indication on the first call
    if (total_tables_to_startup == 0)
    {
        total_tables_to_startup = tables.size();
        startup_watch.restart();
    }

    auto job = makeLoadJob(
        std::move(startup_after),
        TablesLoaderBackgroundStartupPoolId,
        fmt::format("startup table {}", name.getFullName()),
        [this, name] (AsyncLoader &, const LoadJobPtr &)
        {
            startupTable(name);
            logAboutProgress(log, ++tables_started, total_tables_to_startup, startup_watch);
        });

    return startup_table[name.table] = makeLoadTask(async_loader, {job});
}

LoadTaskPtr DatabaseOrdinary::startupDatabaseAsync(
    AsyncLoader & async_loader,
    LoadJobSet startup_after,
    LoadingStrictnessLevel /*mode*/)
{
    auto job = makeLoadJob(
        std::move(startup_after),
        TablesLoaderBackgroundStartupPoolId,
        fmt::format("startup Ordinary database {}", getDatabaseName()),
        ignoreDependencyFailure,
        [] (AsyncLoader &, const LoadJobPtr &)
        {
            // NOTE: this job is no-op, but it is required for correct dependency handling
            // 1) startup should be done after tables loading
            // 2) load or startup errors for tables should not lead to not starting up the whole database
        });
    std::scoped_lock lock(mutex);
    return startup_database_task = makeLoadTask(async_loader, {job});
}

/// Always false for a query from another server: it can run as the user from the configuration of the cluster,
/// not as the user who gets the error.
static bool isGrantedToUserOfCurrentQuery(AccessType type, const String & database_name, const String & table_name)
{
    auto query_context = CurrentThread::tryGetQueryContext();
    return query_context && query_context->getUserID()
        && query_context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY
        && query_context->getAccess()->isGranted(type, database_name, table_name);
}

void DatabaseOrdinary::throwIfLoadOnDemandFailed(const String & table_name, const LoadTaskPtr & task) const
{
    const auto status = (*task->goals().begin())->status();
    if (status != LoadStatus::FAILED && status != LoadStatus::CANCELED)
        return;

    /// The reason can contain parts of a definition that the user of the query may not see.
    /// The error of a load job is checked again when it gets to a query.
    const String current_database_name = getDatabaseName();
    if (!isGrantedToUserOfCurrentQuery(AccessType::SHOW_COLUMNS, current_database_name, table_name))
    {
        if (isExecutingLoadJob() || isGrantedToUserOfCurrentQuery(AccessType::SHOW_TABLES, current_database_name, table_name))
            throw Exception(ErrorCodes::ASYNC_LOAD_WAIT_FAILED, "Cannot load table {}.{}. The reason is in the server log",
                backQuote(current_database_name), backQuote(table_name));
        throw Exception(ErrorCodes::ASYNC_LOAD_WAIT_FAILED,
            "Cannot load a table that the query needs. Its name and the reason are in the server log");
    }

    waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task);
}

void DatabaseOrdinary::waitTableStarted(const String & name) const
{
    /// Prioritize jobs (load and startup the table) to be executed in foreground pool and wait for them synchronously
    LoadTaskPtr task;
    bool on_demand = false;
    {
        std::scoped_lock lock(mutex);
        on_demand = on_demand_loading_mode.has_value();
        if (auto it = startup_table.find(name); it != startup_table.end())
            task = getStartupTaskUnlocked(name, it->second);
    }

    if (!task)
        return;

    {
        /// The log lines about the load can name tables that the user may not see.
        std::optional<CurrentThread::HideLogsFromClientScope> hide_logs_from_client;
        if (on_demand)
            hide_logs_from_client.emplace();
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task, /*no_throw=*/ on_demand);
    }
    if (on_demand)
        throwIfLoadOnDemandFailed(name, task);
}

void DatabaseOrdinary::waitDatabaseStarted() const
{
    /// Prioritize load and startup of all tables and database itself and wait for them synchronously
    LoadTaskPtr task;
    {
        std::scoped_lock lock(mutex);
        task = startup_database_task;
    }
    if (task)
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task);
}

void DatabaseOrdinary::stopLoading()
{
    std::unordered_map<String, LoadTaskPtr> stop_load_table;
    std::unordered_map<String, LoadTaskPtr> stop_startup_table;
    LoadTaskPtr stop_startup_database;
    LoadJobSet on_demand_jobs;
    {
        std::scoped_lock lock(mutex);
        if (on_demand_loading_mode)
            for (const auto & [_, task] : startup_table)
                if (task)
                    on_demand_jobs.insert(task->goals().begin(), task->goals().end());
        stop_load_table.swap(load_table);
        stop_startup_table.swap(startup_table);
        stop_startup_database.swap(startup_database_task);
    }

    /// The query that waits for such a job also holds its task, so forgetting the task is not enough to stop the job.
    if (!on_demand_jobs.empty())
        getContext()->getAsyncLoader().remove(on_demand_jobs);

    // Cancel pending tasks and wait for currently running tasks
    // Note that order must be backward of how it was created to make sure no dependent task is run after waiting for current task
    stop_startup_database.reset();
    stop_startup_table.clear();
    stop_load_table.clear();
}

DatabaseTablesIteratorPtr DatabaseOrdinary::getTablesIterator(ContextPtr local_context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    if (!skip_not_loaded)
    {
        // Wait for every table (matching the filter) to be loaded and started up before we make the snapshot.
        // It is important, because otherwise table might be:
        //  - not attached and thus will be missed in the snapshot;
        //  - not started, which is not good for DDL operations.
        LoadTaskPtrs tasks_to_wait;
        Strings on_demand_tables;
        bool on_demand = false;
        {
            std::lock_guard lock(mutex);
            on_demand = on_demand_loading_mode.has_value();
            if (!filter_by_table_name)
                tasks_to_wait.reserve(startup_table.size());
            for (auto & [table_name, task] : startup_table)
            {
                if (filter_by_table_name && !filter_by_table_name(table_name))
                    continue;
                tasks_to_wait.emplace_back(getStartupTaskUnlocked(table_name, task));
                if (on_demand)
                    on_demand_tables.push_back(table_name);
            }
        }
        {
            std::optional<CurrentThread::HideLogsFromClientScope> hide_logs_from_client;
            if (on_demand)
                hide_logs_from_client.emplace();
            waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), tasks_to_wait, /*no_throw=*/ on_demand);
        }
        for (size_t i = 0; i < on_demand_tables.size(); ++i)
            throwIfLoadOnDemandFailed(on_demand_tables[i], tasks_to_wait[i]);
    }
    return DatabaseWithOwnTablesBase::getTablesIterator(local_context, filter_by_table_name, skip_not_loaded);
}

DatabaseDetachedTablesSnapshotIteratorPtr DatabaseOrdinary::getDetachedTablesIterator(
    ContextPtr local_context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    if (readsDefinitionsOnDemand())
    {
        Strings tables_without_uuid;
        {
            std::lock_guard lock(mutex);
            for (const auto & [table_name, snapshot] : snapshot_detached_tables)
                if (snapshot.is_permanently && snapshot.uuid == UUIDHelpers::Nil && (!filter_by_table_name || filter_by_table_name(table_name)))
                    tables_without_uuid.push_back(table_name);
        }
        CurrentThread::HideLogsFromClientScope hide_logs_from_client;
        for (const auto & table_name : tables_without_uuid)
        {
            auto ast = getCreateQueryFromMetadata(table_name, /*throw_on_error=*/ false);
            std::lock_guard lock(mutex);
            if (auto it = snapshot_detached_tables.find(table_name); ast && it != snapshot_detached_tables.end())
                it->second.uuid = ast->as<ASTCreateQuery &>().uuid;
        }
    }
    return DatabaseWithOwnTablesBase::getDetachedTablesIterator(local_context, filter_by_table_name, skip_not_loaded);
}

bool DatabaseOrdinary::isTableExist(const String & table_name, ContextPtr local_context) const
{
    if (DatabaseOnDisk::isTableExist(table_name, local_context))
        return true;
    std::lock_guard lock(mutex);
    return on_demand_loading_mode && startup_table.contains(table_name);
}

std::vector<LightWeightTableDetails> DatabaseOrdinary::getLightweightTablesIterator(
    ContextPtr local_context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    if (skip_not_loaded || !readsDefinitionsOnDemand())
        return DatabaseOnDisk::getLightweightTablesIterator(local_context, filter_by_table_name, skip_not_loaded);

    std::vector<LightWeightTableDetails> result;
    for (const auto & table_name : getAllTableNames(local_context))
        if (!filter_by_table_name || filter_by_table_name(table_name))
            result.emplace_back(table_name);
    return result;
}

VectorWithMemoryTracking<String> DatabaseOrdinary::getAllTableNames(ContextPtr) const
{
    ensurePopulated();
    std::set<String> unique_names;
    {
        std::lock_guard lock(mutex);
        for (const auto & [table_name, _] : tables)
            unique_names.emplace(table_name);
        // Not yet loaded table are not listed in `tables`, so we have to add table names from tasks
        for (const auto & [table_name, _] : startup_table)
            unique_names.emplace(table_name);
    }
    return {unique_names.begin(), unique_names.end()};
}

void DatabaseOrdinary::eraseAsyncLoadState(const String & table_name)
{
    /// Drop pending async load/startup task references so that `getAllTableNames`
    /// (and the hints derived from it) do not still suggest a no-longer-present name.
    startup_table.erase(table_name);
    load_table.erase(table_name);
}

StoragePtr DatabaseOrdinary::detachTableUnlocked(const String & table_name)
{
    /// Detach first: if the base throws (e.g. UNKNOWN_TABLE) the table is not
    /// detached, so its async-load state must stay intact. Erase only on success.
    auto table = DatabaseWithOwnTablesBase::detachTableUnlocked(table_name);
    eraseAsyncLoadState(table_name);
    return table;
}

StoragePtr DatabaseOrdinary::detachTable(ContextPtr /* context_ */, const String & table_name)
{
    ensurePopulated();
    /// Outlives the lock below: the strong references taken by the sweep must die after `mutex` is released.
    std::vector<StoragePtr> keep_alive;
    StoragePtr table;
    {
        std::lock_guard lock(mutex);
        table = detachTableUnlocked(table_name);
        /// Never overwrite: a previous detached instance of this name may still be alive (see the member comment).
        /// Expired entries are dropped here as well, so the container does not grow with tables nobody re-attaches.
        forgetExpiredDetachedTablesByName(keep_alive);
        detached_tables_by_name.emplace(table_name, table);
    }
    return table;
}

void DatabaseOrdinary::forgetExpiredDetachedTablesByName(std::vector<StoragePtr> & keep_alive)
{
    for (auto it = detached_tables_by_name.begin(); it != detached_tables_by_name.end();)
    {
        auto storage = it->second.lock();
        /// A storage that was renamed after being detached (`RENAME TABLE` detaches, renames in memory and
        /// attaches under the new name) is not this table anymore, so it must not block a re-attach by the old name.
        if (!storage || storage->getStorageID().database_name != database_name || storage->getStorageID().table_name != it->first)
            it = detached_tables_by_name.erase(it);
        else
            ++it;

        /// Another thread may drop the last external reference at any moment, which would make this `storage`
        /// the final owner; the caller destroys it after unlocking `mutex`.
        if (storage)
            keep_alive.push_back(std::move(storage));
    }
}

bool DatabaseOrdinary::isDetachedTableByNameInUse(const String & table_name, std::vector<StoragePtr> & keep_alive)
{
    forgetExpiredDetachedTablesByName(keep_alive);
    return detached_tables_by_name.contains(table_name);
}

void DatabaseOrdinary::checkDetachedTableByNameNotInUse(const String & table_name)
{
    /// Declared before the lock, so it is destroyed after the lock is released.
    std::vector<StoragePtr> keep_alive;
    std::lock_guard lock(mutex);
    if (isDetachedTableByNameInUse(table_name, keep_alive))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Cannot attach table {}.{}, "
                        "because it was detached but still used by some query. Retry later.",
                        backQuote(database_name), backQuote(table_name));
}

void DatabaseOrdinary::waitDetachedTableByNameNotInUse(const String & table_name, std::function<void()> throw_if_cancelled)
{
    /// The table is in use while some other owner holds its shared_ptr. There is no way to be notified about the
    /// last owner going away, so the wait polls, the same way `DatabaseAtomic::waitDetachedTableNotInUse` does.
    LOG_DEBUG(log, "Waiting for detached table {} to be no longer in use", backQuote(table_name));

    /// The references taken while polling are released outside the lock, once per iteration.
    auto is_in_use = [&]()
    {
        std::vector<StoragePtr> keep_alive;
        std::lock_guard lock(mutex);
        return isDetachedTableByNameInUse(table_name, keep_alive);
    };

    unsigned iterations = 0;
    while (!DatabaseCatalog::instance().isShuttingDown())
    {
        if (!is_in_use())
        {
            LOG_DEBUG(log, "Detached table {} is no longer in use", backQuote(table_name));
            return;
        }

        /// Checked after the liveness test, so that a wait that has already succeeded does not throw.
        if (throw_if_cancelled)
            throw_if_cancelled();

        if (iterations > 0 && iterations % 100 == 0)
            LOG_INFO(log, "Still waiting for detached table {} to be no longer in use (elapsed ~{}s)", backQuote(table_name), iterations / 10);

        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        ++iterations;
    }

    if (!is_in_use())
    {
        LOG_DEBUG(log, "Detached table {} is no longer in use (resolved during shutdown)", backQuote(table_name));
        return;
    }

    throw Exception(ErrorCodes::UNFINISHED,
        "Did not finish waiting for detached table {}.{} to be no longer in use because the server is shutting down",
        backQuote(getDatabaseName()), backQuote(table_name));
}

void DatabaseOrdinary::alterTable(ContextPtr local_context, const StorageID & table_id, const StorageInMemoryMetadata & metadata, const bool validate_new_create_query)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseOrdinary::alterTable");
    auto db_disk = getDisk();
    waitDatabaseStarted();

    String table_name = table_id.table_name;

    /// Read the definition of the table and replace the necessary parts with new ones.
    String table_metadata_path = getObjectMetadataPath(table_name);
    String table_metadata_tmp_path = table_metadata_path + ".tmp";
    String statement = readMetadataFile(db_disk, table_metadata_path);

    ParserCreateQuery parser;
    ASTPtr ast = parseQuery(
        parser,
        statement.data(),
        statement.data() + statement.size(),
        "in file " + table_metadata_path,
        0,
        local_context->getSettingsRef()[Setting::max_parser_depth],
        local_context->getSettingsRef()[Setting::max_parser_backtracks]);

    auto & create_query = ast->as<ASTCreateQuery &>();
    if (table_id.uuid != UUIDHelpers::Nil && create_query.uuid != table_id.uuid)
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot alter table {}: metadata file {} has different UUID", table_id.getNameForLogs(), table_metadata_path);

    applyMetadataChangesToCreateQuery(ast, metadata, local_context, validate_new_create_query);

    statement = getObjectDefinitionFromCreateQuery(ast);

    if (validate_new_create_query)
    {
        size_t max_query_size = local_context->getSettingsRef()[Setting::max_query_size];
        if (max_query_size && statement.size() > max_query_size)
            throw Exception(
                ErrorCodes::QUERY_IS_TOO_LARGE,
                "The resulting metadata of table {} ({} bytes) would exceed max_query_size ({}), "
                "which would make the table unloadable. Reduce the number of columns or increase max_query_size.",
                table_id.getNameForLogs(),
                statement.size(),
                max_query_size);
    }

    auto ref_dependencies = getDependenciesFromCreateQuery(local_context->getGlobalContext(), table_id.getQualifiedName(), ast, local_context->getCurrentDatabase());
    auto loading_dependencies = getLoadingDependenciesFromCreateQuery(local_context->getGlobalContext(), table_id.getQualifiedName(), ast);
    DatabaseCatalog::instance().checkTableCanBeAddedWithNoCyclicDependencies(table_id.getQualifiedName(), ref_dependencies.dependencies, loading_dependencies);
    writeMetadataFile(
        db_disk,
        /*file_path=*/table_metadata_tmp_path,
        /*content=*/statement,
        /*fsync_metadata=*/getContext()->getSettingsRef()[Setting::fsync_metadata]);

    /// The create query of the table has been just changed, we need to update dependencies too.
    DatabaseCatalog::instance().updateDependencies(table_id, ref_dependencies.dependencies, loading_dependencies, ref_dependencies.mv_from_dependency ? TableNamesSet{ref_dependencies.mv_from_dependency->getQualifiedName()} : TableNamesSet{});

    commitAlterTable(table_id, table_metadata_tmp_path, table_metadata_path, statement, local_context);
}

void DatabaseOrdinary::commitAlterTable(const StorageID &, const String & table_metadata_tmp_path, const String & table_metadata_path, const String & /*statement*/, ContextPtr /*query_context*/)
{
    auto db_disk = getDisk();
    try
    {
        /// rename atomically replaces the old file with the new one.
        db_disk->replaceFile(table_metadata_tmp_path, table_metadata_path);
    }
    catch (...)
    {
        db_disk->removeFileIfExists(table_metadata_tmp_path);
        throw;
    }
}

void registerDatabaseOrdinary(DatabaseFactory & factory);
void registerDatabaseOrdinary(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        if (isFreshDefinition(args.mode) && !args.context->getSettingsRef()[Setting::allow_deprecated_database_ordinary])
            throw Exception(
                ErrorCodes::UNKNOWN_DATABASE_ENGINE,
                "Ordinary database engine is deprecated (see also allow_deprecated_database_ordinary setting)");

        // Do not warn about ordinary databases that is most likely created by recovering replicas
        if (!args.database_name.ends_with(DatabaseReplicated::BROKEN_TABLES_SUFFIX))
            args.context->addWarningMessageAboutDatabaseOrdinary(args.database_name);
        else
            args.context->addOrUpdateWarningMessage(
                Context::WarningType::MAYBE_BROKEN_TABLES,
                PreformattedMessage::create(
                    "The database {} is probably created during recovering a lost replica. If it has no tables, it can be deleted. If it "
                    "has tables, it worth to check why they were considered broken.",
                    backQuoteIfNeed(args.database_name)));

        DatabaseMetadataDiskSettings database_metadata_disk_settings;
        auto * engine_define = args.create_query.storage;
        chassert(engine_define);
        database_metadata_disk_settings.loadFromQuery(
            *engine_define, args.context, args.isLoadingFromExistingMetadata(), /* stored_definition */ args.create_query.attach_short_syntax);

        return make_shared<DatabaseOrdinary>(args.database_name, args.metadata_path, args.context, database_metadata_disk_settings);
    };
    factory.registerDatabase("Ordinary", create_fn, SecretArgumentsSpec{}, /*features=*/{.supports_settings = true, .has_builtin_setting_fn = DatabaseMetadataDiskSettings::hasBuiltin}, Documentation{
        .description = R"DOCS_MD(
The `Ordinary` database engine is the legacy database engine. It stores each table's metadata in a separate file and has been superseded by [`Atomic`](/reference/engines/database-engines/atomic).

<Warning>
`Ordinary` is deprecated. Do not use it for new databases.
</Warning>

## Creating a database {#creating-a-database}

Creating an `Ordinary` database requires enabling [`allow_deprecated_database_ordinary`](/reference/settings/session-settings/allow-deprecated#allow_deprecated_database_ordinary):

```sql
SET allow_deprecated_database_ordinary = 1;

CREATE DATABASE legacy
ENGINE = Ordinary;
```

## Migration {#migration}

Use `Atomic` for new databases. It is the default database engine in open-source ClickHouse and supports atomic metadata operations, including non-blocking `DROP TABLE` and `RENAME TABLE`.

## See also {#see-also}

- [Atomic database engine](/reference/engines/database-engines/atomic)
- [`allow_deprecated_database_ordinary`](/reference/settings/session-settings/allow-deprecated#allow_deprecated_database_ordinary)
)DOCS_MD",
        .syntax = "ENGINE = Ordinary",
        .related = {"Atomic"}});
}
}
