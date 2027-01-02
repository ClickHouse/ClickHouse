#include <base/pathToString.h>
#include <filesystem>
#include <thread>
#include <memory>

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
#include <Disks/DiskFromAST.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/StoragePolicy.h>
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
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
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
#include <Common/PoolId.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/AsyncLoader.h>
#include <Interpreters/TransactionManager.h>

namespace fs = std::filesystem;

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
    extern const MergeTreeSettingsString disk;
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
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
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

namespace
{

/// Collects the names of the disks defined by the `disk(...)` functions in `ast` and the names of the disks they
/// refer to (a `disk` argument with a name instead of a nested `disk(...)` function, as the disk wrapped by a `cache`
/// or `encrypted` disk). The names are resolved as in `DiskFromAST::createCustomDisk` (a numeric value, or a name
/// generated from the definition of a disk without a `name` argument), so `ast` must be a copy:
/// its nested `disk(...)` functions are replaced with the names of the disks they describe.
void collectCustomDiskNames(ASTPtr & ast, const ContextPtr & context, NameSet & defined, NameSet & referenced)
{
    checkStackSize();

    /// A disk wrapped by a nested `disk(...)` function is defined in the same definition, so it is not a reference.
    bool wraps_nested_definition = false;
    if (isDiskFunction(ast))
    {
        const auto & function = ast->as<const ASTFunction &>();
        if (function.arguments)
        {
            for (const auto & argument : function.arguments->children)
            {
                const auto * equals = argument->as<ASTFunction>();
                if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                    continue;

                const auto * key = equals->arguments->children[0]->as<ASTIdentifier>();
                if (key && key->name() == "disk" && isDiskFunction(equals->arguments->children[1]))
                    wraps_nested_definition = true;
            }
        }
    }

    for (auto & child : ast->children)
        collectCustomDiskNames(child, context, defined, referenced);

    if (!isDiskFunction(ast))
        return;

    auto names = DiskFromAST::resolveCustomDiskNames(ast, context);
    if (!wraps_nested_definition && !names.wrapped_disk_name.empty())
        referenced.insert(names.wrapped_disk_name);
    defined.insert(names.name);
    ast = make_intrusive<ASTLiteral>(names.name);
}

/// A table whose inline disk definition refers to other disks by name, see `DatabaseOrdinary::loadTablesMetadata`.
struct TableWithNamedDiskReferences
{
    ASTPtr ast;
    String file_name;
    NameSet defined_disks;
    NameSet referenced_disks;
};

/// The storage policy of a `Distributed` table, its fifth engine argument, if it is a string literal.
std::optional<String> tryGetDistributedStoragePolicyName(const ASTCreateQuery & create_query)
{
    if (!create_query.storage || !create_query.storage->engine || create_query.storage->engine->name != "Distributed")
        return {};

    const auto & arguments = create_query.storage->engine->arguments;
    if (!arguments || arguments->children.size() < 5)
        return {};

    const auto * literal = arguments->children[4]->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        return {};
    return literal->value.safeGet<String>();
}

/// The server's `merge_tree` (or `replicated_merge_tree`) defaults that a `MergeTree` table naming neither `disk` nor
/// `storage_policy` takes, as in `registerStorageMergeTree`.
const MergeTreeSettings & getDefaultMergeTreeSettings(const ASTCreateQuery & create_query, const ContextPtr & context)
{
    const bool replicated = create_query.storage && create_query.storage->engine
        && create_query.storage->engine->name.starts_with("Replicated");
    return replicated ? context->getReplicatedMergeTreeSettings() : context->getMergeTreeSettings();
}

/// The disk that a `MergeTree` table uses without naming it, because it comes from the server's configuration: the default
/// `disk`, or the disk whose implicit storage policy (`__<disk>`) is the default `storage_policy` (`by_implicit_storage_policy`).
/// The default `disk` takes precedence over an explicit `storage_policy` of the table, as in `MergeTreeData::getStoragePolicy`.
/// See `MergeTreeSettings::getRegistrationOfDefaultDisk`.
struct DefaultDisk
{
    String name;
    bool by_implicit_storage_policy = false;
};

std::optional<DefaultDisk> tryGetDefaultDisk(const ASTCreateQuery & create_query, const ContextPtr & context)
{
    if (!create_query.storage || !create_query.storage->engine || !create_query.storage->engine->name.ends_with("MergeTree"))
        return {};

    const SettingsChanges * changes = create_query.storage->settings ? &create_query.storage->settings->changes : nullptr;
    if (changes && changes->tryGet("disk"))
        return {};

    const auto & default_settings = getDefaultMergeTreeSettings(create_query, context);
    /// A `disk` takes precedence over `storage_policy`, even an explicit one, as in `MergeTreeData::getStoragePolicy`.
    if (default_settings[MergeTreeSetting::disk].changed)
        return DefaultDisk{default_settings[MergeTreeSetting::disk].value, false};

    if (changes && changes->tryGet("storage_policy"))
        return {};

    String policy_name = default_settings[MergeTreeSetting::storage_policy];
    if (!policy_name.starts_with(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX))
        return {};
    return DefaultDisk{policy_name.substr(strlen(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX)), true};
}

/// Fills `defined` and `referenced` from the storage settings of the table: the inline `disk(...)` definition,
/// a `disk` setting with the name of a disk, and the implicit storage policy of a disk (`storage_policy = '__<disk>'`),
/// which may belong to a disk defined inline by another table. The same policy may be the storage policy of a `Distributed` table.
void collectCustomDiskNames(const ASTCreateQuery & create_query, const ContextPtr & context, NameSet & defined, NameSet & referenced)
{
    if (auto policy_name = tryGetDistributedStoragePolicyName(create_query);
        policy_name && policy_name->starts_with(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX))
        referenced.insert(policy_name->substr(strlen(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX)));

    if (auto default_disk = tryGetDefaultDisk(create_query, context))
        referenced.insert(default_disk->name);

    if (!create_query.storage || !create_query.storage->settings)
        return;

    const auto & changes = create_query.storage->settings->changes;

    if (const Field * policy_setting = changes.tryGet("storage_policy"); policy_setting && policy_setting->getType() == Field::Types::String)
    {
        const auto & policy_name = policy_setting->safeGet<String>();
        if (policy_name.starts_with(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX))
            referenced.insert(policy_name.substr(strlen(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX)));
    }

    const Field * disk_setting = changes.tryGet("disk");
    if (!disk_setting)
        return;

    if (disk_setting->getType() == Field::Types::String)
    {
        referenced.insert(disk_setting->safeGet<String>());
        return;
    }

    CustomType custom;
    if (!disk_setting->tryGet<CustomType>(custom) || 0 != strcmp(custom.getTypeName(), "AST"))
        return;

    auto ast = dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast->clone();
    collectCustomDiskNames(ast, context, defined, referenced);
}

/// Whether the storage settings of the table define a disk inline with `disk = disk(...)`.
bool hasInlineDiskDefinition(const ASTCreateQuery & create_query)
{
    if (!create_query.storage || !create_query.storage->settings)
        return false;

    const Field * disk_setting = create_query.storage->settings->changes.tryGet("disk");
    CustomType custom;
    return disk_setting && disk_setting->tryGet<CustomType>(custom) && 0 == strcmp(custom.getTypeName(), "AST")
        && isDiskFunction(dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast);
}

/// The disks that the storage settings of the table refer to by name and that do not exist now: with the `disk` setting
/// or with the implicit storage policy of the disk (`storage_policy = '__<disk>'`). Unlike `collectCustomDiskNames`,
/// it resolves nothing. The same is done for the storage policy of a `Distributed` table.
NameSet getMissingDisksReferencedByName(const ASTCreateQuery & create_query, const ContextPtr & context)
{
    NameSet missing;
    if (auto policy_name = tryGetDistributedStoragePolicyName(create_query);
        policy_name && policy_name->starts_with(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX) && !context->tryGetStoragePolicy(*policy_name))
        missing.insert(policy_name->substr(strlen(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX)));

    /// As for the `disk` and `storage_policy` settings below.
    if (auto default_disk = tryGetDefaultDisk(create_query, context))
    {
        if (default_disk->by_implicit_storage_policy
                ? !context->tryGetStoragePolicy(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX + default_disk->name)
                : !context->getDisksMap().contains(default_disk->name))
            missing.insert(default_disk->name);
    }

    if (!create_query.storage || !create_query.storage->settings)
        return missing;

    const auto & changes = create_query.storage->settings->changes;
    /// The implicit storage policy is created by the table defining the disk after the disk itself, and the table
    /// requires the policy to exist (see `MergeTreeSettings::resolveDiskSetting`). So the disk counts as missing until
    /// its policy exists: while the defining table is being loaded by another query, the disk may exist already.
    if (const Field * policy_setting = changes.tryGet("storage_policy"); policy_setting && policy_setting->getType() == Field::Types::String)
    {
        const auto & policy_name = policy_setting->safeGet<String>();
        if (policy_name.starts_with(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX) && !context->tryGetStoragePolicy(policy_name))
            missing.insert(policy_name.substr(strlen(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX)));
    }
    if (const Field * disk_setting = changes.tryGet("disk"); disk_setting && disk_setting->getType() == Field::Types::String)
    {
        const auto & disk_name = disk_setting->safeGet<String>();
        if (!context->getDisksMap().contains(disk_name))
            missing.insert(disk_name);
    }
    return missing;
}

/// Calls `process` for the tables defining the disks `missing_disks` inline with `disk(...)`, and for the tables defining the
/// disks those refer to by name (e.g. a disk wrapped by a `cache` disk) and that are not in `disks`, so that an unrelated
/// table that cannot be loaded does not affect others. A table is processed after the tables defining the disks it refers to.
/// `Table` has the fields `defined_disks`, `referenced_disks` (see `collectCustomDiskNames`) and `selected` (initially false).
template <typename Table, typename Process>
void forEachTableDefiningDisks(std::vector<Table> & tables, const NameSet & missing_disks, const DisksMap & disks, Process && process)
{
    NameSet needed = missing_disks;
    bool changed = true;
    while (changed)
    {
        changed = false;
        for (auto & table : tables)
        {
            if (table.selected
                || !std::any_of(table.defined_disks.begin(), table.defined_disks.end(), [&](const String & name) { return needed.contains(name); }))
                continue;

            table.selected = true;
            changed = true;
            for (const auto & name : table.referenced_disks)
            {
                if (!disks.contains(name))
                    needed.insert(name);
            }
        }
    }
    std::erase_if(tables, [](const Table & table) { return !table.selected; });

    while (!tables.empty())
    {
        auto is_defined_by_other_table = [&](const Table & table, const String & name)
        {
            return std::any_of(tables.begin(), tables.end(), [&](const Table & other)
            {
                return &other != &table && other.defined_disks.contains(name);
            });
        };
        auto ready = std::find_if(tables.begin(), tables.end(), [&](const Table & table)
        {
            return std::none_of(table.referenced_disks.begin(), table.referenced_disks.end(),
                [&](const String & name) { return is_defined_by_other_table(table, name); });
        });
        /// With a cycle of references, processing the table reports the missing disk.
        if (ready == tables.end())
            ready = tables.begin();

        auto table = std::move(*ready);
        tables.erase(ready);
        process(table);
    }
}

/// With `lazy_load_tables`, a table defining a disk inline with `disk(...)` creates the disk only when it is loaded on first
/// access, see `DatabaseOrdinary::loadTablesMetadata`. So before a table referring by name to disks that do not exist is
/// loaded, the tables of its database defining these disks inline that are not loaded yet are loaded, as without
/// `lazy_load_tables` a table defining a disk is loaded before the tables referring to it. Such a table does not load other
/// tables itself (see the caller), so this cannot recurse.
void loadLazyTablesDefiningDisksOfDatabase(const StorageID & table_id, const NameSet & missing_disks)
{
    /// Looked up in the catalog, without the mutex of the database.
    DatabasePtr database;
    if (table_id.hasUUID())
        database = DatabaseCatalog::instance().tryGetByUUID(table_id.uuid).first;
    else
        database = DatabaseCatalog::instance().tryGetDatabase(table_id.database_name);
    if (const auto * ordinary = dynamic_cast<const DatabaseOrdinary *>(database.get()))
        ordinary->loadLazyTablesDefiningDisks(missing_disks);
}

}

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

StoragePolicyPtr DatabaseOrdinary::getStoragePolicyFromCreateQuery(
    const ASTCreateQuery & create_query, bool create_custom_disk, CustomDiskRegistrationPtr & custom_disk_registration) const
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
    /// until first access, so nullptr is returned instead and
    /// the flag is not looked for. The same is done for
    /// a reference by name to a custom disk (with the `disk` setting or the implicit storage policy of the disk):
    /// the disk may be defined inline by another table, which is deferred too, so it does not exist yet.
    auto is_configured_disk = [&](const String & disk_name)
    {
        auto disks = getContext()->getDisksMap();
        auto it = disks.find(disk_name);
        return it != disks.end() && !it->second->isCustomDisk();
    };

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
                    /// The registration keeps the disk registered until the caller is done with the policy.
                    SettingChange change{"disk", *disk_setting};
                    custom_disk_registration = MergeTreeSettings::resolveDiskSetting(
                        change,
                        getContext(),
                        /* is_loading_from_existing_metadata = */ true,
                        /* for_system_database = */ getDatabaseName() == DatabaseCatalog::SYSTEM_DATABASE);
                    return getContext()->getStoragePolicyFromDisk(change.value.safeGet<String>());
                }
                const auto & disk_name = disk_setting->safeGet<String>();
                if (!create_custom_disk && !is_configured_disk(disk_name))
                    return nullptr;
                return getContext()->getStoragePolicyFromDisk(disk_name);
            }

            /// An explicit `storage_policy` is ignored if the server's `merge_tree` defaults set `disk`, see below.
            const Field * policy_setting = query_settings->changes.tryGet("storage_policy");
            if (policy_setting && !tryGetDefaultDisk(create_query, getContext()))
            {
                const auto & policy_name = policy_setting->safeGet<String>();
                if (!create_custom_disk && policy_name.starts_with(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX)
                    && !is_configured_disk(policy_name.substr(strlen(StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX))))
                    return nullptr;
                return getContext()->getStoragePolicy(policy_name);
            }
        }
    }

    /// The default disk or storage policy from the server's configuration can be a custom disk or its implicit storage policy too.
    auto default_disk = tryGetDefaultDisk(create_query, getContext());
    if (default_disk && !create_custom_disk && !is_configured_disk(default_disk->name))
        return nullptr;
    if (default_disk && !default_disk->by_implicit_storage_policy)
        return getContext()->getStoragePolicyFromDisk(default_disk->name);
    return getContext()->getStoragePolicy(getDefaultMergeTreeSettings(create_query, getContext())[MergeTreeSetting::storage_policy]);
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

    if (!create_query.storage || !create_query.storage->engine->name.ends_with("MergeTree"))
        return;

    /// A table that is already replicated is not converted, but the disk it defines inline with `disk(...)` is
    /// still created here, as for any other table: another table may refer to that disk by name, and is
    /// processed after this one (see `loadTablesMetadata`).
    const bool can_be_converted = !create_query.storage->engine->name.starts_with("Replicated") && !create_query.storage->engine->name.starts_with("Shared");
    if (!can_be_converted && !hasInlineDiskDefinition(create_query))
        return;

    /// Get table's storage policy
    /// A table on an inline `disk(...)` definition or on a custom disk referenced by name in a database with
    /// `lazy_load_tables` is not looked at:
    /// the second phase reports the flag if the table is ever loaded eagerly with it.
    CustomDiskRegistrationPtr custom_disk_registration;
    auto policy = getStoragePolicyFromCreateQuery(
        create_query,
        /* create_custom_disk = */ !database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables],
        custom_disk_registration);
    if (custom_disk_registration)
    {
        std::lock_guard lock(mutex);
        custom_disk_registrations_of_metadata_scan.push_back(std::move(custom_disk_registration));
    }
    if (!policy || !can_be_converted)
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

void DatabaseOrdinary::loadTablesMetadata(ContextPtr local_context, ParsedTablesMetadata & metadata, bool is_startup)
{
    auto db_disk = getDisk();

    size_t prev_tables_count = metadata.parsed_tables.size();
    size_t prev_total_dictionaries = metadata.total_dictionaries;
    size_t prev_total_materialized_views = metadata.total_materialized_views;

    std::mutex tables_with_named_disk_references_mutex;
    std::vector<TableWithNamedDiskReferences> tables_with_named_disk_references;

    auto finish_processing = [&metadata, local_context, this](ASTPtr ast, const String & file_name)
    {
        auto * create_query = ast->as<ASTCreateQuery>();
        fs::path full_path = fs::path(getMetadataPath()) / file_name;
        QualifiedTableName qualified_name{TSA_SUPPRESS_WARNING_FOR_READ(database_name), create_query->getTable()};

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

        if (database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables] && hasInlineDiskDefinition(*create_query))
        {
            std::lock_guard lock(mutex);
            lazy_create_queries_defining_disks_of_metadata_scan.push_back(ast);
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
    };

    auto process_metadata = [&, is_startup, local_context, db_disk, this](const String & file_name)
    {
        auto component_guard = Coordination::setCurrentComponent("DatabaseOrdinary::loadTablesMetadata");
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
                /// NOTE No concurrent writes are possible during database loading
                create_query->setDatabase(TSA_SUPPRESS_WARNING_FOR_READ(database_name));

                /// Even if we don't load the table we can still mark the uuid of it as taken.
                if (create_query->uuid != UUIDHelpers::Nil)
                {
                    /// A bit tricky way to distinguish ATTACH DATABASE and server startup (actually it's "force_attach" flag).
                    /// When attaching a database with a read-only disk, the UUIDs do not exist, we add them manually.
                    if (is_startup || (db_disk->isReadOnly() && !DatabaseCatalog::instance().hasUUIDMapping(create_query->uuid)))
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

                /// The disks defined inline with `disk(...)` are created by `convertMergeTreeToReplicatedIfNeeded`, and the
                /// metadata files are processed in parallel. A table may refer by name to a disk defined by another table
                /// (as the disk wrapped by a `cache` disk, with the `disk` setting, or with the implicit storage policy
                /// of the disk), so such a table is processed after all others, see below.
                /// With `lazy_load_tables`, the scan creates no custom disks and does not look up the disks referenced
                /// by name (see `getStoragePolicyFromCreateQuery`), so the order does not matter here: a table referring
                /// by name to a disk that does not exist loads the tables defining disks inline before it is loaded itself
                /// (see `loadLazyTablesDefiningDisks`). The names are not resolved then either, so that attaching the
                /// database does not fail on a definition that cannot be resolved before any table is accessed.
                TableWithNamedDiskReferences table_with_references{.ast = ast, .file_name = file_name, .defined_disks = {}, .referenced_disks = {}};
                if (!database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables])
                    collectCustomDiskNames(*create_query, local_context, table_with_references.defined_disks, table_with_references.referenced_disks);
                if (!table_with_references.referenced_disks.empty())
                {
                    /// The disks defined in the server configuration are always there, so only references to other disks are waited for.
                    auto disks = local_context->getDisksMap();
                    std::erase_if(table_with_references.referenced_disks, [&](const String & name)
                    {
                        auto it = disks.find(name);
                        return it != disks.end() && !it->second->isCustomDisk();
                    });
                }
                if (!table_with_references.referenced_disks.empty())
                {
                    std::lock_guard lock(tables_with_named_disk_references_mutex);
                    tables_with_named_disk_references.push_back(std::move(table_with_references));
                    return;
                }

                finish_processing(ast, file_name);
            }
        }
        catch (Exception & e)
        {
            e.addMessage("Cannot parse definition from metadata file " + full_path.string());
            throw;
        }
    };

    /// Processes the tables with an inline disk definition referring to other disks by name, which were put aside
    /// by `process_metadata`. All other tables are processed by now, and the disks they defined stay registered until
    /// the tables are loaded (see `custom_disk_registrations_of_metadata_scan`). A table defining a disk is processed
    /// before the tables that refer to it, so the result does not depend on the names of the metadata files.
    auto process_tables_with_named_disk_references = [&]
    {
        auto component_guard = Coordination::setCurrentComponent("DatabaseOrdinary::loadTablesMetadata");
        std::vector<TableWithNamedDiskReferences> pending;
        {
            std::lock_guard lock(tables_with_named_disk_references_mutex);
            pending.swap(tables_with_named_disk_references);
        }

        std::sort(pending.begin(), pending.end(), [](const auto & lhs, const auto & rhs) { return lhs.file_name < rhs.file_name; });

        /// The number of the tables not processed yet that define a disk.
        UnorderedMapWithMemoryTracking<String, size_t> pending_definitions;
        for (const auto & table : pending)
            for (const auto & name : table.defined_disks)
                ++pending_definitions[name];

        /// Whether no other table that is not processed yet defines a disk the table refers to.
        auto is_ready = [&](const TableWithNamedDiskReferences & table)
        {
            return std::none_of(table.referenced_disks.begin(), table.referenced_disks.end(), [&](const String & name)
            {
                auto it = pending_definitions.find(name);
                return it != pending_definitions.end() && it->second > (table.defined_disks.contains(name) ? 1 : 0);
            });
        };

        auto process = [&](const TableWithNamedDiskReferences & table)
        {
            try
            {
                finish_processing(table.ast, table.file_name);
            }
            catch (Exception & e)
            {
                e.addMessage("Cannot parse definition from metadata file " + (fs::path(getMetadataPath()) / table.file_name).string());
                throw;
            }

            for (const auto & name : table.defined_disks)
                --pending_definitions[name];
        };

        /// Every pass processes the tables that are ready, in the order of their file names. The number of passes is
        /// the depth of the references, so the whole thing is linear in the number of tables unless they form a long chain.
        while (!pending.empty())
        {
            std::vector<TableWithNamedDiskReferences> remaining;
            for (auto & table : pending)
            {
                if (is_ready(table))
                    process(table);
                else
                    remaining.push_back(std::move(table));
            }

            /// The references form a cycle, which cannot be resolved in any order: processing the table reports the missing disk.
            if (remaining.size() == pending.size())
            {
                process(remaining.front());
                remaining.erase(remaining.begin());
            }

            pending = std::move(remaining);
        }
    };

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
        process_metadata(file_name);
    });

    process_tables_with_named_disk_references();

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
            process_metadata(file_name);
            continue;
        }

        /// The data of an `Atomic` table is addressed by its UUID, so only the metadata file is removed.
        LOG_WARNING(log, "Metadata file {} refers to the same table (UUID {}) as {}, which is a leftover of an interrupted rename"
            " of a temporary table of `CREATE OR REPLACE`. Removing it.",
            full_path, create_query->uuid, *duplicate_of_path);
        if (!db_disk->isReadOnly())
            db_disk->removeFile(full_path);
    }

    process_tables_with_named_disk_references();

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

    /// With `lazy_load_tables`, a table defining a disk inline is loaded only on first access, and creates the disk only then.
    /// A table loaded eagerly (e.g. `Distributed`) that refers to such a disk by name needs the disk now. Destroyed after the
    /// table is created, which holds registrations of its own then.
    CustomDiskRegistrations disk_registrations_of_lazy_tables;
    if (database_metadata_disk_settings[DatabaseMetadataDiskSetting::lazy_load_tables] && !hasInlineDiskDefinition(query))
    {
        if (auto missing_disks = getMissingDisksReferencedByName(query, local_context); !missing_disks.empty())
            disk_registrations_of_lazy_tables = createDisksDefinedByLazyTables(missing_disks);
    }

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
    if (query.storage && query.storage->engine && isPushSourceEngine(query.storage->engine->name)
        && !DatabaseCatalog::instance().getDependentViews(StorageID{name}).empty())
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
                        table_id,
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
        /// A table defining a disk inline does not load other tables: two such tables could wait for each other otherwise.
        if (!hasInlineDiskDefinition(create_query))
        {
            if (auto missing_disks = getMissingDisksReferencedByName(create_query, load_context); !missing_disks.empty())
                loadLazyTablesDefiningDisksOfDatabase(table_id, missing_disks);
        }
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

    if (hasInlineDiskDefinition(query))
    {
        std::lock_guard lock(lazy_tables_defining_disks_mutex);
        std::erase_if(lazy_tables_defining_disks, [](const auto & entry) { return entry.table.expired(); });
        lazy_tables_defining_disks.push_back({.table = proxy, .create_query = ast});
    }

    attachTable(local_context, query.getTable(), proxy, table_data_path);
}

void DatabaseOrdinary::loadLazyTablesDefiningDisks(const NameSet & missing_disks) const
{
    struct TableDefiningDisks
    {
        std::shared_ptr<StorageTableProxy> table;
        NameSet defined_disks;
        NameSet referenced_disks;
        bool selected = false;
    };

    std::vector<std::pair<std::shared_ptr<StorageTableProxy>, ASTPtr>> unloaded_tables;
    {
        std::lock_guard lock(lazy_tables_defining_disks_mutex);
        for (const auto & entry : lazy_tables_defining_disks)
        {
            auto table = entry.table.lock();
            if (table && !table->is_dropped && !table->is_detached && !table->getLoadedTable())
                unloaded_tables.emplace_back(std::move(table), entry.create_query);
        }
    }

    std::vector<TableDefiningDisks> tables;
    tables.reserve(unloaded_tables.size());
    for (auto & [table, create_query] : unloaded_tables)
    {
        TableDefiningDisks table_defining_disks{.table = std::move(table), .defined_disks = {}, .referenced_disks = {}};
        collectCustomDiskNames(
            create_query->as<const ASTCreateQuery &>(), getContext(), table_defining_disks.defined_disks, table_defining_disks.referenced_disks);
        tables.push_back(std::move(table_defining_disks));
    }

    forEachTableDefiningDisks(tables, missing_disks, getContext()->getDisksMap(), [](const TableDefiningDisks & table)
    {
        if (!table.table->is_dropped && !table.table->is_detached && !table.table->getLoadedTable())
            table.table->getNested();
    });
}

CustomDiskRegistrations DatabaseOrdinary::createDisksDefinedByLazyTables(const NameSet & missing_disks) const
{
    struct TableDefiningDisks
    {
        ASTPtr create_query;
        NameSet defined_disks;
        NameSet referenced_disks;
        bool selected = false;
    };

    std::vector<ASTPtr> create_queries;
    {
        std::lock_guard lock(mutex);
        create_queries = lazy_create_queries_defining_disks_of_metadata_scan;
    }

    std::vector<TableDefiningDisks> tables;
    tables.reserve(create_queries.size());
    for (auto & create_query : create_queries)
    {
        TableDefiningDisks table_defining_disks{.create_query = std::move(create_query), .defined_disks = {}, .referenced_disks = {}};
        collectCustomDiskNames(
            table_defining_disks.create_query->as<const ASTCreateQuery &>(), getContext(),
            table_defining_disks.defined_disks, table_defining_disks.referenced_disks);
        tables.push_back(std::move(table_defining_disks));
    }

    /// The disks are created as the metadata scan creates them without `lazy_load_tables`, see `convertMergeTreeToReplicatedIfNeeded`.
    /// A table loaded later reuses the disk of the same definition.
    CustomDiskRegistrations registrations;
    forEachTableDefiningDisks(tables, missing_disks, getContext()->getDisksMap(), [&](const TableDefiningDisks & table)
    {
        CustomDiskRegistrationPtr registration;
        getStoragePolicyFromCreateQuery(table.create_query->as<const ASTCreateQuery &>(), /* create_custom_disk = */ true, registration);
        if (registration)
            registrations.push_back(std::move(registration));
    });
    return registrations;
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

        /// The first phase does not resolve an inline `disk(...)` definition or a reference to a custom disk with
        /// `lazy_load_tables`, so it never converts such a table.
        CustomDiskRegistrationPtr custom_disk_registration;
        storage_policy = getStoragePolicyFromCreateQuery(
            create_query->as<const ASTCreateQuery &>(), /* create_custom_disk = */ false, custom_disk_registration);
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
            if (auto table = tryGetTableNoWait(name.table))
            {
                /// Since startup() method can use physical paths on disk we don't allow any exclusive actions (rename, drop so on)
                /// until startup finished.
                auto table_lock_holder = table->lockForShare(RWLockImpl::NO_QUERY, getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
                table->startup();

                /// If table is ReplicatedMergeTree after conversion from MergeTree,
                /// it is in readonly mode due to metadata in zookeeper missing.
                restoreMetadataAfterConvertingToReplicated(table, name);

                logAboutProgress(log, ++tables_started, total_tables_to_startup, startup_watch);
            }
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {}.{} doesn't exist during startup",
                    backQuote(name.database), backQuote(name.table));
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
        [this] (AsyncLoader &, const LoadJobPtr &)
        {
            // NOTE: this job is required for correct dependency handling
            // 1) startup should be done after tables loading
            // 2) load or startup errors for tables should not lead to not starting up the whole database

            /// The tables are loaded, so they hold the registrations of their disks themselves.
            releaseCustomDiskRegistrationsOfMetadataScan();
        });
    std::scoped_lock lock(mutex);
    return startup_database_task = makeLoadTask(async_loader, {job});
}

void DatabaseOrdinary::waitTableStarted(const String & name) const
{
    /// Prioritize jobs (load and startup the table) to be executed in foreground pool and wait for them synchronously
    LoadTaskPtr task;
    {
        std::scoped_lock lock(mutex);
        if (auto it = startup_table.find(name); it != startup_table.end())
            task = it->second;
    }

    if (task)
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task);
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
    {
        std::scoped_lock lock(mutex);
        stop_load_table.swap(load_table);
        stop_startup_table.swap(startup_table);
        stop_startup_database.swap(startup_database_task);
    }

    // Cancel pending tasks and wait for currently running tasks
    // Note that order must be backward of how it was created to make sure no dependent task is run after waiting for current task
    stop_startup_database.reset();
    stop_startup_table.clear();
    stop_load_table.clear();

    releaseCustomDiskRegistrationsOfMetadataScan();
}

void DatabaseOrdinary::releaseCustomDiskRegistrationsOfMetadataScan()
{
    CustomDiskRegistrations registrations;
    {
        std::lock_guard lock(mutex);
        registrations.swap(custom_disk_registrations_of_metadata_scan);
        lazy_create_queries_defining_disks_of_metadata_scan.clear();
    }
    /// Destroying a registration may release a disk, which must not be done under `mutex`.
    registrations.clear();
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
        {
            std::lock_guard lock(mutex);
            if (!filter_by_table_name)
                tasks_to_wait.reserve(startup_table.size());
            for (const auto & [table_name, task] : startup_table)
                if (!filter_by_table_name || filter_by_table_name(table_name))
                    tasks_to_wait.emplace_back(task);
        }
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), tasks_to_wait);
    }
    return DatabaseWithOwnTablesBase::getTablesIterator(local_context, filter_by_table_name, skip_not_loaded);
}

DatabaseDetachedTablesSnapshotIteratorPtr DatabaseOrdinary::getDetachedTablesIterator(
    ContextPtr local_context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    return DatabaseWithOwnTablesBase::getDetachedTablesIterator(local_context, filter_by_table_name, skip_not_loaded);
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
