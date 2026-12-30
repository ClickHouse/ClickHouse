#pragma once

#include <Common/Documentation.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Common/NamePrompter.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/SettingDescription.h>
#include <Storages/registerStorages.h>
#include <Access/Common/AccessType.h>
#include <unordered_map>


namespace DB
{

class Context;
class ASTCreateQuery;
class ASTFunction;
class ASTStorage;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;
class IStoragePolicy;
using StoragePolicyPtr = std::shared_ptr<const IStoragePolicy>;
class AccessRightsElements;
class SettingsChanges;
struct StorageID;
struct ConstraintsDescription;
class VirtualColumnsDescription;

/** Allows to create a table by the name and parameters of the engine.
  * In 'columns' Nested data structures must be flattened.
  * You should subsequently call IStorage::startup method to work with table.
  */
class StorageFactory : private boost::noncopyable, public IHints<>
{
public:

    static StorageFactory & instance();

    /// Helper function to validate if a specific storage supports a setting
    /// Used to validate if table settings belong to the engine or the query before the start of the query interpretation
    using HasBuiltinSettingFn = bool(std::string_view);

    /// Describes the settings of an engine for `system.engine_settings`, with `changes` applied as a table's `SETTINGS`
    /// clause would be; `system.engine_settings` passes none.
    using EnumerateEngineSettingsFn = SettingDescriptions(ContextPtr, const SettingsChanges & changes);

    /// Whether a table of the engine takes a setting from elsewhere (the query context, the server configuration)
    /// when its definition does not state it, which `system.engine_settings` shows as `inherited`. The format settings
    /// always are, see `isInheritedSetting`; this names the others.
    using IsInheritedSettingFn = bool(std::string_view);

    /// The settings a table's engine arguments give, for an engine whose creator takes settings from them: the
    /// changes the stored arguments make, which apply before the `SETTINGS` clause.
    using SettingsFromEngineArgumentsFn = SettingsChanges(const ASTs & engine_args);
    /// Normalizes the stored definition of an existing table as the engine's creator does when the table is attached, for an
    /// engine that converts definitions of older versions then, so that `system.table_settings` reads the settings the table
    /// uses. It reads nothing outside the definition.
    using NormalizeStoredDefinitionFn = void(ASTCreateQuery & create, const ContextPtr & context);
    /// The grants needed by settings that make a table send its data to another place, e.g. the move destination of a queue.
    /// Returns nothing if `changes` set no such place. It reads only the changes, so the table need not exist on this host.
    /// If `own_engine`, also the grants for settings that modify the source files, e.g. `after_processing` of a queue.
    using GetExportAccessFn = AccessRightsElements(const SettingsChanges & changes, bool own_engine);

    /// The grants that settings of a new table require of the user who creates it. They are checked before a distributed or
    /// replicated `CREATE` is queued, because the hosts that run it may not have the user's grants.
    using GetCreateAccessFn = AccessRightsElements(const SettingsChanges & changes);

    /// Whether the engine argument at `position` is evaluated on every insert or read, like the `Distributed` sharding key.
    using IsExpressionArgumentFn = bool(const ASTs & arguments, size_t position);

    struct Arguments
    {
        const String & engine_name;
        /// Mutable to allow replacing constant expressions with literals, and other transformations.
        ASTs & engine_args;
        ASTStorage * storage_def;
        const ASTCreateQuery & query;
        /// Path to table data.
        /// Relative to <path> from server config (possibly <path> of some <disk> of some <volume> for *MergeTree)
        const String & relative_data_path;
        const StorageID & table_id;
        ContextWeakMutablePtr local_context;
        ContextWeakMutablePtr context;
        const ColumnsDescription & columns;
        const ConstraintsDescription & constraints;
        LoadingStrictnessLevel mode;
        const String & comment;
        bool is_restore_from_backup = false;

        [[nodiscard]] ContextMutablePtr getContext() const;
        [[nodiscard]] ContextMutablePtr getLocalContext() const;

        /// A disk or a storage policy the table definition names. Refused, unless loading from existing metadata, when the
        /// query may not use it (see `DiskFromAST::ensureDiskIsAllowed`).
        [[nodiscard]] DiskPtr getDisk(const String & name) const;
        [[nodiscard]] StoragePolicyPtr getStoragePolicy(const String & name) const;
    };

    /// Analog of the IStorage::supports*() helpers
    /// (But the former cannot be replaced with StorageFeatures due to nesting)
    struct StorageFeatures
    {
        bool supports_settings = false;
        bool supports_skipping_indices = false;
        bool supports_projections = false;
        bool supports_sort_order = false;
        /// See also IStorage::supportsTTL()
        bool supports_ttl = false;
        /// See also IStorage::supportsReplication()
        bool supports_replication = false;
        /// See also IStorage::supportsDeduplication()
        bool supports_deduplication = false;
        /// See also IStorage::supportsParallelInsert()
        bool supports_parallel_insert = false;
        bool supports_schema_inference = false;
        /// Whether `UNIQUE KEY` is accepted at CREATE time. Currently set only on
        /// non-replicated MergeTree variants — replicated metadata does not yet
        /// serialize `unique_key`, which would allow replicas to diverge silently.
        bool supports_unique_key = false;
        bool supports_sql_security = false;
        /// The engine consumes data in the background and parses it as the `DEFINER` of the table, see `StreamingSQLSecurity`.
        /// `StorageFactory::get` stores the `SQL SECURITY` clause in the metadata of the table. Implies `supports_sql_security`.
        bool parses_background_data_as_definer = false;
        std::optional<AccessTypeObjects::Source> source_access_type = std::nullopt;
        /// The first argument of the engine, if it is an identifier, names a named collection.
        /// The hosts of a replay may use it, see `getNamedCollectionsOfQuery`.
        bool named_collection_argument = false;

        HasBuiltinSettingFn * has_builtin_setting_fn = nullptr;
        EnumerateEngineSettingsFn * enumerate_engine_settings_fn = nullptr;
        IsInheritedSettingFn * is_inherited_setting_fn = nullptr;
        SettingsFromEngineArgumentsFn * settings_from_engine_arguments_fn = nullptr;
        NormalizeStoredDefinitionFn * normalize_stored_definition_fn = nullptr;
        GetExportAccessFn * get_export_access_fn = nullptr;
        GetCreateAccessFn * get_create_access_fn = nullptr;

        /// Static over-approximation of IStorage::storesDataOnDisk(): set if the engine can ever store data locally.
        bool stores_data_on_disk = false;
        /// Whether the engine compresses the data it stores with the column codecs.
        bool applies_column_codecs = false;
        /// Whether the engine stores no table data of its own, e.g. it reads other tables or keeps data only in memory.
        /// Other engines that don't apply column codecs refuse them.
        bool stores_no_table_data = false;
        /// Whether the engine may back a temporary table (opt-in).
        bool supports_temporary = false;
        /// Whether a column may have the `Quantized` codec. Checked before construction, so a table function and
        /// `Alias` (which has no columns of its own) are answered after it by IStorage::supportsQuantizedCodec().
        bool supports_quantized_codec = false;
        /// A table of this engine that failed to load can be dropped by its metadata: its DROP involves only its data directory (opt-in).
        bool supports_drop_without_loading = false;
        IsExpressionArgumentFn * is_expression_argument_fn = nullptr;
    };

    using CreatorFn = std::function<StoragePtr(const Arguments & arguments)>;
    struct Creator
    {
        CreatorFn creator_fn;
        StorageFeatures features;
        Documentation documentation;
        SecretArgumentsSpec secret_arguments;
    };

    using Storages = std::unordered_map<std::string, Creator>;

    [[nodiscard]] StoragePtr get(
        const ASTCreateQuery & query,
        const String & relative_data_path,
        ContextMutablePtr local_context,
        ContextMutablePtr context,
        const ColumnsDescription & columns,
        const ConstraintsDescription & constraints,
        LoadingStrictnessLevel mode,
        bool is_restore_from_backup = false) const;

    /// Throw if the CREATE query uses a clause that the table engine does not support. `get` runs the same checks.
    void checkEngineFeatures(
        const ASTCreateQuery & query, const ColumnsDescription & columns, LoadingStrictnessLevel mode, const ContextPtr & local_context) const;

    /// Whether the engine stores table data without applying column codecs, so it refuses them.
    [[nodiscard]] bool refusesColumnCodecs(const String & engine_name) const;

    /// Whether `engine_name` is a registered engine that compresses the data it stores with the column codecs.
    [[nodiscard]] bool appliesColumnCodecs(const String & engine_name) const;

    /// Throw if a stored column has a codec and the engine refuses column codecs.
    void checkColumnCodecsAreApplied(const String & engine_name, const ColumnsDescription & columns) const;

    /// The same for a fresh definition: a replayed one is not checked, a restored one is refused only for an encryption codec.
    void checkColumnCodecsAreApplied(const String & engine_name, const ColumnsDescription & columns, LoadingStrictnessLevel mode,
        const ASTCreateQuery & query, const ContextPtr & local_context) const;

    /// Register a table engine by its name.
    /// No locking, you must register all engines before usage of get.
    void registerStorage(const std::string & name, CreatorFn creator_fn, SecretArgumentsSpec secret_arguments, StorageFeatures features = StorageFeatures{
        .supports_settings = false,
        .supports_skipping_indices = false,
        .supports_projections = false,
        .supports_sort_order = false,
        .supports_ttl = false,
        .supports_replication = false,
        .supports_deduplication = false,
        .supports_parallel_insert = false,
        .supports_schema_inference = false,
        .supports_unique_key = false,
        .supports_sql_security = false,
        .parses_background_data_as_definer = false,
        .source_access_type = std::nullopt,
        .named_collection_argument = false,
        .has_builtin_setting_fn = nullptr,
        .enumerate_engine_settings_fn = nullptr,
        .is_inherited_setting_fn = nullptr,
        .settings_from_engine_arguments_fn = nullptr,
        .normalize_stored_definition_fn = nullptr,
        .get_export_access_fn = nullptr,
        .get_create_access_fn = nullptr,
        .stores_data_on_disk = false,
        .applies_column_codecs = false,
        .stores_no_table_data = false,
        .supports_temporary = false,
        .supports_quantized_codec = false,
        .supports_drop_without_loading = false,
        .is_expression_argument_fn = nullptr,
    }, Documentation documentation = {});

    /// Whether a table of the engine takes the setting from elsewhere when its definition does not state it: a format
    /// setting, which every engine accepting one takes from the query or server settings, or one the engine names.
    static bool isInheritedSetting(const StorageFeatures & features, std::string_view name);

    [[nodiscard]] const Storages & getAllStorages() const
    {
        return storages;
    }

    [[nodiscard]] const SecretArgumentsSpec * tryGetSecretArgumentsSpec(const String & name) const
    {
        auto it = storages.find(name);
        return it == storages.end() ? nullptr : &it->second.secret_arguments;
    }

    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override
    {
        VectorWithMemoryTracking<String> result;
        auto getter = [](const auto & pair) { return pair.first; };
        std::transform(storages.begin(), storages.end(), std::back_inserter(result), getter);
        return result;
    }

    using FeatureMatcherFn = std::function<bool(StorageFeatures)>;
    [[nodiscard]] std::vector<String> getAllRegisteredNamesByFeatureMatcherFn(FeatureMatcherFn feature_matcher_fn) const
    {
        std::vector<String> result;
        for (const auto& pair : storages)
            if (feature_matcher_fn(pair.second.features))
                result.push_back(pair.first);
        return result;
    }

    [[nodiscard]] std::optional<AccessTypeObjects::Source> getSourceAccessObject(const String & table_engine) const;

    [[nodiscard]] const StorageFeatures & getStorageFeatures(const String & storage_name) const;

    /// Whether `storage_name` is a registered engine with `parses_background_data_as_definer`. Unlike
    /// `getStorageFeatures`, an unknown name is not an error: it is, for example, the storage of a view.
    [[nodiscard]] bool parsesBackgroundDataAsDefiner(const String & storage_name) const;

    /// Throws if storage cannot be temporary
    void checkTemporaryTableEngine(const String & storage_name, const ContextPtr & context) const;

    /// See `GetExportAccessFn`. For the engine of the table and the inner engines of a materialized view or a `TimeSeries`
    /// table. An unknown engine needs nothing here: creating it fails later.
    [[nodiscard]] AccessRightsElements getExportAccess(const ASTCreateQuery & create) const;
    /// See `GetCreateAccessFn`. For the same engines as `getExportAccess`.
    [[nodiscard]] AccessRightsElements getCreateAccess(const ASTCreateQuery & create) const;
    /// For the engine of the table and the inner engines of a materialized view or a `TimeSeries` table.
    void checkEngineArgumentsAreDeterministic(const ASTCreateQuery & create, const ContextPtr & context) const;
    /// For `changes` of a table with `engine`: the destinations of every engine, as below, and the source files of `engine` only.
    [[nodiscard]] AccessRightsElements getExportAccess(const SettingsChanges & changes, const String & engine) const;
    /// The grants of every engine for which `changes` send the data elsewhere. It does not depend on the engine of the table,
    /// so `ALTER ... ON CLUSTER` can be authorized on an initiator that does not have the table or has another engine.
    [[nodiscard]] AccessRightsElements getExportAccessOfAnyEngine(const SettingsChanges & changes) const;

private:
    [[nodiscard]] AccessRightsElements collectAccess(
        const ASTCreateQuery & create, const std::function<AccessRightsElements(const StorageFeatures &, const SettingsChanges &)> & access_of) const;

    Storages storages;
};

void checkAllTypesAreAllowedInTable(const NamesAndTypesList & names_and_types);

/// Throws if an argument of `engine`, a table engine, a database engine or a table function as told by `kind`, calls a
/// non-deterministic function other than `currentDatabase`, unless `allow_nondeterministic_engine_arguments` is set. Skips
/// the arguments for which `is_expression_argument` returns true. `object` is what the definition creates.
void checkEngineArgumentsAreDeterministic(
    const ASTFunction & engine, std::string_view kind, std::string_view object,
    StorageFactory::IsExpressionArgumentFn * is_expression_argument, const ContextPtr & context);

/// Rejects a `SETTINGS` name that is neither a setting of this engine nor a query setting. Judges only a fresh definition.
void checkStorageSettingNames(const StorageFactory::Arguments & args);

/// Whether the definition is replayed (attach, DDL replay, Keeper recovery, Shared Catalog replay)
/// rather than written by the user now. Refusing a replayed definition would block loading or retry forever.
bool isReplayedTableDefinition(LoadingStrictnessLevel mode, const ASTCreateQuery & query, const ContextPtr & local_context);

/// Whether a secondary replica replays a new definition: it retries the query until it makes the table its initiator made.
/// `ATTACH TABLE t` and the recovery from Keeper only load a definition that is already stored.
bool isReplayedNewTableDefinition(const ASTCreateQuery & query, const ContextPtr & local_context);

/// Rejects columns that conflict with the virtual columns of the storage. Engines that know their virtual columns
/// from the definition call it before construction, so that a rejected definition leaves no state behind.
void validateColumnsAgainstVirtuals(
    const ColumnsDescription & columns, const VirtualColumnsDescription & virtuals, bool reject_reserved_names, const String & engine_name);

/// Rejects a definition of a table with its own unreplicated data on disk when `database_replicated_allow_only_replicated_engine`
/// restricts the `Replicated` database it is created in. The same restriction as in `InterpreterCreateQuery::doCreateTable`
/// (see `IStorage::hasUnreplicatedTableDataOnDisk`), for engines that must check it before the storage is constructed, because
/// the construction itself has effects or can fail for an unrelated reason (e.g. schema inference opens the source).
void throwIfUnreplicatedTableDataNotAllowed(const StorageFactory::Arguments & args);

}
