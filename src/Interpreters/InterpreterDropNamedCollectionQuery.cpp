#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterDropNamedCollectionQuery.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Parsers/ASTDropNamedCollectionQuery.h>
#include <Access/ContextAccess.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Storages/IStorage.h>
#include <Storages/NamedCollectionsHelpers.h>

#include <algorithm>


namespace DB
{

namespace
{

/// The table the dependency was registered for, looked up by its UUID. Only a table that is in the
/// catalog is returned: while a `CREATE` is in flight, the UUID is already reserved, but no table
/// belongs to it yet.
StoragePtr tryGetLiveTableByUUID(const StorageID & dependency)
{
    if (!dependency.hasUUID())
        return nullptr;

    auto [database, table] = DatabaseCatalog::instance().tryGetByUUID(dependency.uuid);
    if (!database || !table)
        return nullptr;

    /// The UUID identifies the table the entry was registered for, with one exception:
    /// `CREATE TABLE ... UUID` can reuse the UUID of a failed create under a different table name. The
    /// two cases are told apart by the name the live table's own dependencies are recorded under - the
    /// name is set at the registration and follows the table across `RENAME` (`renameDependencies`):
    /// - an entry that carries another name while the live table has entries under its current name
    ///   belongs to a create that failed - it is left to the stale-entry cleanup;
    /// - when the live table has no entry under its current name (its names went stale without being
    ///   re-keyed - an `EXCHANGE` - or it registered no dependency at all), the
    ///   entries under the UUID are treated as its own, which can only refuse the drop, never allow it.
    const auto live_table_id = table->getStorageID();
    if (live_table_id.database_name != dependency.database_name || live_table_id.table_name != dependency.table_name)
    {
        if (NamedCollectionFactory::instance().hasDependencyRegisteredFor(live_table_id))
            return nullptr;
    }

    return table;
}

/// Dictionaries whose source references the collection by its `name` key. A dictionary registers its
/// dependency only when it is loaded, which may never have happened: it stays unloaded under
/// `dictionaries_lazy_load` / `dictionary_lazy_load` until its first access, and after a restart that
/// followed a drop with `check_named_collection_dependencies = 0`, its last load could not resolve the
/// collection. Its next (re)load resolves the collection again, so it is found from the definition the
/// loader holds, independently of whether it has ever been loaded. This covers both the dictionaries
/// defined in the configuration files and the ones created with DDL: the loader holds the definition of
/// the latter, built from the `CREATE DICTIONARY` query, for as long as the dictionary is attached.
bool dictionaryConfigReferencesCollection(const ExternalLoader::ObjectConfig & object_config, const String & collection_name)
{
    const auto referenced_collections = getNamedCollectionsReferencedByDictionaryConfig(*object_config.config, object_config.key_in_config);
    return std::find(referenced_collections.begin(), referenced_collections.end(), collection_name) != referenced_collections.end();
}

std::vector<String> getDictionariesReferencingCollection(const ContextPtr & context, const String & collection_name)
{
    std::vector<String> dictionary_names;
    for (const auto & load_result : context->getExternalDictionariesLoader().getLoadResults())
    {
        if (!load_result.config)
            continue;

        if (!dictionaryConfigReferencesCollection(*load_result.config, collection_name))
            continue;

        const auto & config = *load_result.config->config;

        /// The loader keys a dictionary created with DDL by its UUID, if any, so name it by the
        /// identifier from the definition instead.
        const auto dictionary_id = StorageID::fromDictionaryConfig(config, load_result.config->key_in_config);
        const auto dictionary_name = dictionary_id.database_name.empty()
            ? dictionary_id.table_name
            : dictionary_id.database_name + "." + dictionary_id.table_name;
        dictionary_names.push_back(fmt::format("dictionary `{}`", dictionary_name));
    }
    return dictionary_names;
}

}


namespace Setting
{
    extern const SettingsBool check_named_collection_dependencies;
}

namespace ErrorCodes
{
    extern const int NAMED_COLLECTION_IS_USED;
}

BlockIO InterpreterDropNamedCollectionQuery::execute()
{
    auto current_context = getContext();

    const auto updated_query = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    const auto & query = updated_query->as<const ASTDropNamedCollectionQuery &>();

    current_context->checkAccess(AccessType::DROP_NAMED_COLLECTION, query.collection_name);

    if (!query.cluster.empty())
    {
        DDLQueryOnClusterParams params;
        return executeDDLQueryOnCluster(updated_query, current_context, params);
    }

    if (current_context->getSettingsRef()[Setting::check_named_collection_dependencies])
    {
        /// `IF EXISTS` of a collection that is already gone is a no-op: there is nothing to drop, so
        /// the leftover dependencies (e.g. of a detached table after a drop with the check disabled)
        /// must not make it fail. A concurrent drop after this check is handled the same way by
        /// `removeFromSQLIfNoDependencies`.
        if (query.if_exists && !NamedCollectionFactory::instance().existsInStorage(query.collection_name))
            return {};

        /// With `async_load_databases`, the server accepts queries while the tables are still being
        /// loaded, and a table registers its named collection dependencies only in its load job (a lazily
        /// loaded table from its metadata in `DatabaseOrdinary::loadTableLazy`, any other one while its
        /// storage resolves the engine arguments). Until then its persisted metadata references the
        /// collection without any recorded dependency, so wait for the pending loads before taking the
        /// snapshot of the dependents. A database that failed to start makes the drop fail: the
        /// dependencies of its tables are unknown.
        for (const auto & [_, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false, .with_remote_databases = false}))
            database->waitDatabaseStarted();

        auto dependents = NamedCollectionFactory::instance().getDependents(query.collection_name);
        if (!dependents.empty())
        {
            /// Filter out tables that no longer exist (e.g. from failed CREATE TABLE).
            /// Dependencies are registered during table configuration parsing, before the table
            /// is fully created. If CREATE TABLE fails after that point, a stale dependency remains.
            std::vector<String> dependent_names;
            dependent_names.reserve(dependents.size());
            for (const auto & dep : dependents)
            {
                /// A dependency with an empty table name belongs to a database engine. Its metadata
                /// is replayed on every server start just like table metadata, so it must keep the
                /// collection alive while that database exists. The entry is keyed by the database name
                /// only, which suffices: a `CREATE DATABASE` that fails after the engine registered the
                /// entry removes it again (`InterpreterCreateQuery::createDatabase`), so a database that
                /// exists under the recorded name is the one the entry was registered for.
                if (dep.table_name.empty())
                {
                    if (DatabaseCatalog::instance().tryGetDatabase(dep.database_name))
                    {
                        dependent_names.push_back(fmt::format("database `{}`", dep.database_name));
                        continue;
                    }

                    /// `CREATE DATABASE` holds the `DDLGuard` of the database name (with an empty table
                    /// name) for its whole duration, from before the engine resolves the collection and
                    /// registers the entry until the database is published or the entry is removed on
                    /// failure. The exclusive database guard is taken by the creator only after the
                    /// registration, so it does not cover that window by itself. Acquire the same guards
                    /// in the same order as the creator: once both are held, no create of this name is in
                    /// flight, and an absent database dependency can only be a failed create.
                    auto database_name_guard = DatabaseCatalog::instance().getDDLGuard(dep.database_name, "", nullptr);
                    auto ddl_guard = DatabaseCatalog::instance().getExclusiveDDLGuardForDatabase(dep.database_name);
                    if (DatabaseCatalog::instance().tryGetDatabase(dep.database_name))
                    {
                        dependent_names.push_back(fmt::format("database `{}`", dep.database_name));
                        continue;
                    }

                    NamedCollectionFactory::instance().removeDependency(query.collection_name, dep);
                    continue;
                }

                /// A dictionary defined in the configuration files is not created through DDL and
                /// never appears in `DatabaseCatalog`: it lives in `ExternalDictionariesLoader` for
                /// as long as its definition stays in the configuration, and every (re)load of it
                /// resolves the collection again. Its dependency is recorded under the identifier
                /// from the definition (`StorageID::fromDictionaryConfig`), which is also how the
                /// loader keys it: `db.name` when the definition sets a `<database>` and the bare
                /// name otherwise. Consult the loader before the catalog, and, for an entry that can
                /// belong to nothing else (no table has an empty database name), prune it only when
                /// the definition is gone.
                const auto dictionary_name
                    = dep.database_name.empty() ? dep.table_name : dep.database_name + "." + dep.table_name;
                const auto & dictionaries_loader = current_context->getExternalDictionariesLoader();
                bool obsolete_dictionary_entry = false;
                if (dictionaries_loader.has(dictionary_name))
                {
                    /// The definition may have changed since the dependency was registered: a reload
                    /// of the configuration replaces the definition under the same name, and the load
                    /// with the new source registers its own collection without retiring the old one.
                    /// The entry protects the collection only while the current definition still
                    /// references it - any later (re)load resolves the collections of that definition.
                    const auto load_result = dictionaries_loader.getLoadResult(dictionary_name);
                    if (!load_result.config || dictionaryConfigReferencesCollection(*load_result.config, query.collection_name))
                    {
                        dependent_names.push_back(fmt::format("dictionary `{}`", dictionary_name));
                        continue;
                    }

                    if (dep.database_name.empty())
                    {
                        NamedCollectionFactory::instance().removeDependency(query.collection_name, dep);
                        continue;
                    }

                    /// An entry with a database name can also belong to a table of the same name:
                    /// resolve it through the catalog below.
                    obsolete_dictionary_entry = true;
                }

                if (dep.database_name.empty())
                {
                    NamedCollectionFactory::instance().removeDependency(query.collection_name, dep);
                    continue;
                }

                /// Whether the table found under the recorded name is the one the entry was registered for.
                /// An entry with a UUID belongs only to the table with that UUID. An entry without a UUID
                /// is taken for the dependency of any table under that name, with one exception: when the
                /// entry is the obsolete registration of a configuration dictionary of the same name (its
                /// current definition does not reference the collection), a table with a UUID cannot have
                /// registered it - such a table records its dependencies under its UUID, and those entries
                /// are checked on their own. A table without a UUID (e.g. of an `Ordinary` database) records
                /// the same entry as the dictionary, so the two cannot be told apart, and the entry is kept.
                const auto table_matches_entry = [&](const StoragePtr & candidate_table)
                {
                    if (!candidate_table)
                        return false;
                    const auto candidate_uuid = candidate_table->getStorageID().uuid;
                    if (dep.hasUUID())
                        return candidate_uuid == dep.uuid;
                    return !obsolete_dictionary_entry || candidate_uuid == UUIDHelpers::Nil;
                };

                /// A table of an `Atomic` database is identified by its UUID: `RENAME` and
                /// `EXCHANGE` change its name but keep the UUID recorded in the dependency, so the
                /// name of the entry goes stale while the table is still there and still uses the
                /// collection. Resolve such an entry by its UUID, and fall back to the name only
                /// when no table has that UUID any more (a failed `CREATE`, or a `DROP` of a table
                /// whose name was taken by another one afterwards).
                if (const auto table_by_uuid = tryGetLiveTableByUUID(dep))
                {
                    dependent_names.push_back(table_by_uuid->getStorageID().getFullTableName());
                    continue;
                }

                const auto table = DatabaseCatalog::instance().tryGetTable(
                    StorageID{dep.database_name, dep.table_name}, current_context);
                if (table_matches_entry(table))
                {
                    dependent_names.push_back(dep.getFullTableName());
                    continue;
                }

                /// The table is also absent while the `CREATE`/`ATTACH` that registered the dependency
                /// is still in flight: the registration happens while the engine arguments are resolved,
                /// before the table is committed to the catalog. Classifying such an entry as stale would
                /// let the drop proceed while the create later succeeds, leaving metadata that references
                /// a collection that no longer exists. The creating query holds the `DDLGuard` of the
                /// table name for the whole window between the registration and the commit, so re-check
                /// under that guard: once it is acquired, no create is in flight, and the table's absence
                /// proves the earlier create failed and left a stale entry.
                auto ddl_guard = DatabaseCatalog::instance().getDDLGuard(dep.database_name, dep.table_name, nullptr);
                if (const auto table_by_uuid = tryGetLiveTableByUUID(dep))
                {
                    dependent_names.push_back(table_by_uuid->getStorageID().getFullTableName());
                    continue;
                }

                const auto updated_table = DatabaseCatalog::instance().tryGetTable(
                    StorageID{dep.database_name, dep.table_name}, current_context);
                if (table_matches_entry(updated_table))
                {
                    dependent_names.push_back(dep.getFullTableName());
                    continue;
                }

                /// A failed CREATE of an Atomic table can leave an entry with the old UUID. Before
                /// this guard was acquired, another CREATE of the same table name may have completed
                /// with a new UUID and a dependency on this collection. The old StorageID cannot find
                /// that table, so check the current dependencies by name before pruning the stale one.
                /// The DDLGuard keeps a new CREATE of this name from registering between this check and
                /// the removal below.
                const auto updated_dependents = NamedCollectionFactory::instance().getDependents(query.collection_name);
                const auto same_name_live_dependency = std::any_of(
                    updated_dependents.begin(),
                    updated_dependents.end(),
                    [&](const auto & candidate)
                    {
                        return candidate.database_name == dep.database_name
                            && candidate.table_name == dep.table_name
                            && candidate.uuid != dep.uuid
                            && DatabaseCatalog::instance().isTableExist(candidate, current_context);
                    });
                if (same_name_live_dependency)
                {
                    dependent_names.push_back(dep.getFullTableName());
                    continue;
                }

                /// Only this exact entry: the guard proves that no create is in flight for the recorded
                /// table name, but `CREATE TABLE ... UUID` can reuse the UUID of the failed create under
                /// a different name, and erasing everything under the UUID would remove the live
                /// dependency of such an in-flight create.
                NamedCollectionFactory::instance().removeDependency(query.collection_name, dep);
            }

            if (!dependent_names.empty())
            {
                throw Exception(
                    ErrorCodes::NAMED_COLLECTION_IS_USED,
                    "Named collection `{}` is used by tables: {}",
                    query.collection_name,
                    fmt::join(dependent_names, ", "));
            }
        }

        /// A detached table is not in `DatabaseCatalog`, but the metadata it is attached from still
        /// references the collection: if the collection is dropped, the `ATTACH` replayed at the next
        /// server start throws `NAMED_COLLECTION_DOESNT_EXIST` and the server does not start.
        /// Every entry blocks the drop, even when a table with that name exists in `DatabaseCatalog`
        /// again. The entry cannot be pruned here based on the table's existence: a concurrent `ATTACH`
        /// registers its live dependency after the check above already ran, and a concurrent `DETACH`
        /// records the entry while the table is still in the catalog - in both windows the table exists,
        /// yet nothing in this query has validated the live dependency. Entries are removed only by the
        /// events that prove the metadata under the recorded name is gone or harmless: `DROP TABLE`,
        /// `DETACH TABLE ... PERMANENTLY`, `RENAME` of the table, and `DROP DATABASE`.
        auto detached_dependents = NamedCollectionFactory::instance().getDetachedDependents(query.collection_name);
        if (!detached_dependents.empty())
        {
            std::vector<String> detached_names;
            detached_names.reserve(detached_dependents.size());
            for (const auto & dep : detached_dependents)
            {
                /// An entry of a database engine has no table name.
                if (dep.table_name.empty())
                    detached_names.push_back(fmt::format("database `{}`", dep.database_name));
                else
                    detached_names.push_back(dep.getFullTableName());
            }

            throw Exception(
                ErrorCodes::NAMED_COLLECTION_IS_USED,
                "Named collection `{}` may still be used by detached tables: {}",
                query.collection_name,
                fmt::join(detached_names, ", "));
        }

        /// A collection that does not exist is left to `removeFromSQLIfNoDependencies`, which honors `IF EXISTS`.
        if (NamedCollectionFactory::instance().existsInStorage(query.collection_name))
        {
            auto dictionaries = getDictionariesReferencingCollection(current_context, query.collection_name);
            if (!dictionaries.empty())
                throw Exception(
                    ErrorCodes::NAMED_COLLECTION_IS_USED,
                    "Named collection `{}` is used by dictionaries: {}",
                    query.collection_name,
                    fmt::join(dictionaries, ", "));
        }

        if (!NamedCollectionFactory::instance().removeFromSQLIfNoDependencies(query))
            throw Exception(ErrorCodes::NAMED_COLLECTION_IS_USED, "Named collection `{}` is used by a table", query.collection_name);
    }
    else
    {
        NamedCollectionFactory::instance().removeFromSQL(query);
    }

    return {};
}

void registerInterpreterDropNamedCollectionQuery(InterpreterFactory & factory);
void registerInterpreterDropNamedCollectionQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterDropNamedCollectionQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterDropNamedCollectionQuery", create_fn);
}

}
