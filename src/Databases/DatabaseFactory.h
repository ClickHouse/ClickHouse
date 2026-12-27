#pragma once

#include <Access/Common/AccessType.h>
#include <Common/Documentation.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Common/NamePrompter.h>
#include <Common/NamedCollections/NamedCollections_fwd.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/Context_fwd.h>
#include <Databases/IDatabase.h>
#include <Parsers/ASTLiteral.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

class ASTCreateQuery;
class ASTStorage;

template <typename ValueType>
static inline ValueType safeGetLiteralValue(const ASTPtr &ast, const String &engine_name)
{
    if (!ast || !ast->as<ASTLiteral>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database engine {} requested literal argument.", engine_name);

    return static_cast<ValueType>(ast->as<ASTLiteral>()->value.safeGet<ValueType>());
}

class DatabaseFactory : private boost::noncopyable, public IHints<>
{
public:

    static DatabaseFactory & instance();

    /// Helper function to validate if a specific database engine supports a setting.
    /// Used to tell whether a setting from the `SETTINGS` clause of `CREATE DATABASE` belongs to the
    /// engine or to the query, before the start of the query interpretation.
    using HasBuiltinSettingFn = bool(std::string_view);
    using CheckDefinitionFn = void(
        ASTStorage & engine_define,
        const ContextPtr & context,
        const GetNamedCollectionFn & get_named_collection,
        const GetNamedCollectionFn & get_named_collection_with_keys);

    struct Arguments
    {
        const String & engine_name;
        ASTs & engine_args;
        ASTStorage * storage = nullptr;
        const ASTCreateQuery & create_query;
        const String & database_name;
        const String & metadata_path;
        const UUID & uuid;
        ContextPtr & context;
        LoadingStrictnessLevel mode = LoadingStrictnessLevel::CREATE;
        /// True when the database is created by the server itself (e.g. loading metadata on startup) rather
        /// than by a user query. Lets an engine distinguish an internal reload from a user `ATTACH DATABASE`.
        bool internal = false;
        /// True only when the server replays a definition it stored itself, during startup metadata loading.
        /// `internal` does not imply it: wrappers such as `PARALLEL WITH` run user statements as internal ones.
        bool is_metadata_replay = false;
        /// True when the definition comes from a backup being restored. Weaker than `is_metadata_replay`:
        /// a backup may be crafted by the user, so it must not skip safety checks.
        bool is_restore_from_backup = false;

        /// The server replays a definition it stored itself: startup metadata loading (`is_metadata_replay`,
        /// which runs with mode `ATTACH`), `FORCE_ATTACH` or `FORCE_RESTORE`. Not a user `ATTACH DATABASE`.
        [[nodiscard]] bool isLoadingFromExistingMetadata() const;
    };

    struct EngineFeatures
    {
        bool supports_arguments = false;
        bool supports_settings = false;
        bool supports_table_overrides = false;
        /// Whether this database engine accesses external data sources
        /// (e.g. MySQL, PostgreSQL, S3, DataLakeCatalog).
        /// Used by restore to skip external databases when
        /// restore_replace_external_engines_to_null is set.
        bool is_external = false;
        /// Source access type used by `addImplicitAccessRights` to bridge
        /// `READ`/`WRITE ON <SOURCE>` grants to implicit `TABLE_ENGINE` grants.
        /// Defaults to `std::nullopt` for non-source engines.
        std::optional<AccessTypeObjects::Source> source_access_type = std::nullopt;
        /// The first argument of the engine, if it is an identifier, names a named collection.
        /// The hosts of a replay may use it, see `getNamedCollectionsOfQuery`.
        bool named_collection_argument = false;

        /// Must be provided whenever `supports_settings` is set; `registerDatabase` enforces it.
        HasBuiltinSettingFn * has_builtin_setting_fn = nullptr;

        /// Checks a definition that a user gives with the access and the settings constraints of the user, if the engine needs
        /// that. Called before `CREATE DATABASE ... ON CLUSTER` is dispatched, because its workers run without the user by
        /// default; the creator checks a definition of a local query itself. It replaces what the workers could evaluate otherwise
        /// in the definition that is dispatched with what it has checked. `RESTORE` calls it too for a database that it creates,
        /// see `RestorerFromBackup::checkDefinitionsOfDatabasesToCreate`, with `get_named_collection` that resolves the name of a
        /// named collection that the restore installs before it creates the database. If that one resolves it without its keys,
        /// `get_named_collection_with_keys` resolves it with them. It may fail, so it is called only if the check needs them.
        CheckDefinitionFn * check_definition_fn = nullptr;
    };

    using CreatorFn = std::function<DatabasePtr(const Arguments & arguments)>;

    struct Creator
    {
        CreatorFn creator_fn;
        EngineFeatures features;
        Documentation documentation;
        SecretArgumentsSpec secret_arguments;
    };

    DatabasePtr get(const ASTCreateQuery & create, const String & metadata_path, ContextPtr context, LoadingStrictnessLevel mode = LoadingStrictnessLevel::CREATE, bool internal = false, bool is_metadata_replay = false, bool is_restore_from_backup = false);

    using DatabaseEngines = std::unordered_map<std::string, Creator>;

    void registerDatabase(const std::string & name, CreatorFn creator_fn, SecretArgumentsSpec secret_arguments, EngineFeatures features = EngineFeatures{
        .supports_arguments = false,
        .supports_settings = false,
        .supports_table_overrides = false,
        .is_external = false,
        .source_access_type = std::nullopt,
        .named_collection_argument = false,
        .has_builtin_setting_fn = nullptr,
        .check_definition_fn = nullptr,
    }, Documentation documentation = {});

    [[nodiscard]] const DatabaseEngines & getDatabaseEngines() const { return database_engines; }

    /// Features of a registered database engine, or nullptr if the engine is not registered.
    [[nodiscard]] const EngineFeatures * tryGetDatabaseEngineFeatures(const String & engine_name) const;

    [[nodiscard]] const SecretArgumentsSpec * tryGetSecretArgumentsSpec(const String & engine_name) const;

    /// Returns true if the given database engine accesses external data sources.
    [[nodiscard]] bool isDatabaseExternal(const String & engine_name) const;

    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override
    {
        VectorWithMemoryTracking<String> result;
        auto getter = [](const auto & pair) { return pair.first; };
        std::transform(database_engines.begin(), database_engines.end(), std::back_inserter(result), getter);
        return result;
    }

private:
    DatabaseEngines database_engines;

    DatabasePtr getImpl(const ASTCreateQuery & create, const String & metadata_path, ContextPtr context, LoadingStrictnessLevel mode, bool internal, bool is_metadata_replay, bool is_restore_from_backup);

    /// validate validates the database engine that's specified in the create query for
    /// engine arguments, settings and table overrides.
    void validate(const ASTCreateQuery & create_query) const;
};

}
