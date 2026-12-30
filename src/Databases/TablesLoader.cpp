#include <Databases/TablesLoader.h>
#include <Databases/IDatabase.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabasesCommon.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Parsers/ASTCreateQuery.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/logger_useful.h>
#include <Common/CurrentMetrics.h>
#include <numeric>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

TablesLoader::TablesLoader(ContextMutablePtr global_context_, Databases databases_, LoadingStrictnessLevel strictness_mode_)
    : global_context(global_context_)
    , databases(std::move(databases_))
    , strictness_mode(strictness_mode_)
    , referential_dependencies("ReferentialDeps")
    , loading_dependencies("LoadingDeps")
    , mv_to_dependencies("MaterializedViewToDeps")
    , mv_from_dependencies("MaterializedViewFromDeps")
    , all_loading_dependencies("LoadingDeps")
    , async_loader(global_context->getAsyncLoader())
{
    metadata.default_database = global_context->getCurrentDatabase();
    log = getLogger("TablesLoader");
}

LoadTaskPtrs TablesLoader::loadTablesAsync(const LoadJobSet & load_after)
{
    bool need_resolve_dependencies = !global_context->getConfigRefSlow().has("ignore_table_dependencies_on_metadata_loading");

    /// Load all Lazy, MySQL, PostgreSQL, SQLite, etc databases first.
    /// Note that this loading is NOT async because it should be fast and it cannot have any dependencies
    for (auto & database : databases)
    {
        if (need_resolve_dependencies && database.second->supportsLoadingInTopologicalOrder())
            databases_to_load.push_back(database.first);
        else
            database.second->loadStoredObjects(global_context, strictness_mode);
    }

    if (databases_to_load.empty())
        return {};

    LoadTaskPtrs result;

    /// Read and parse metadata from Ordinary, Atomic, Materialized*, Replicated, etc databases. Build dependency graph.
    for (auto & database_name : databases_to_load)
    {
        databases[database_name]->beforeLoadingMetadata(global_context, strictness_mode);
        databases[database_name]->loadTablesMetadata(global_context, metadata, isLoadingFromExistingMetadata(strictness_mode));
    }

    LOG_INFO(log, "Parsed metadata of {} tables in {} databases in {:.3f} sec",
             metadata.parsed_tables.size(), databases_to_load.size(), stopwatch.elapsedSeconds());

    stopwatch.restart();

    buildDependencyGraph();

    /// Update existing info (it's important for ATTACH DATABASE)
    DatabaseCatalog::instance().addDependencies(referential_dependencies, loading_dependencies, mv_from_dependencies);

    /// Remove tables that do not exist
    removeUnresolvableDependencies();

    /// Compatibility setting which should be enabled by default on attach
    /// Otherwise server will be unable to start for some old-format of IPv6/IPv4 types of columns
    ContextMutablePtr load_context = Context::createCopy(global_context);
    load_context->setSetting("cast_ipv4_ipv6_default_on_conversion_error", 1);

    for (const auto & table_id : all_loading_dependencies.getTablesSortedByDependency())
    {
        /// Gather tasks to load before this table
        LoadTaskPtrs load_dependency_tasks;
        for (const StorageID & dependency_id : all_loading_dependencies.getDependencies(table_id))
            load_dependency_tasks.push_back(load_table[dependency_id.getFullTableName()]);

        // Make load table task
        auto table_name = table_id.getQualifiedName();
        const auto & path_and_query = metadata.parsed_tables[table_name];
        auto task = databases[table_name.database]->loadTableFromMetadataAsync(
            async_loader,
            getGoals(load_dependency_tasks, load_after),
            load_context,
            path_and_query.path,
            table_name,
            path_and_query.ast,
            strictness_mode);
        load_table[table_id.getFullTableName()] = task;
        result.push_back(task);
    }

    return result;
}

LoadTaskPtrs TablesLoader::startupTablesAsync(const LoadJobSet & startup_after)
{
    LoadTaskPtrs result;
    std::unordered_map<String, LoadTaskPtrs> startup_database; /// database name -> all its tables startup tasks
    TablesDependencyGraph all_startup_dependencies("AllStartupMvDependencies");
    all_startup_dependencies = all_loading_dependencies;

    /// CREATE MATERIALIZED VIEW mv TO tgt AS SELECT ... FROM src
    /// introduces two dependencies:  mv depends on tgt (mv_to_dependencies), src depends on mv (mv_from_dependencies)
    /// src table must be started up when mv is ready, otherwise we lose data inserted in src
    for (const auto & table_id : mv_to_dependencies.getTables())
    {
        auto storage_id_vector = mv_to_dependencies.getDependencies(table_id);
        for (const auto & storage_id : storage_id_vector)
            all_startup_dependencies.addDependency(table_id, storage_id);
    }
    for (const auto & table_id : mv_from_dependencies.getTables())
    {
        auto storage_id_vector = mv_from_dependencies.getDependencies(table_id);
        for (const auto & storage_id : storage_id_vector)
            all_startup_dependencies.addDependency(table_id, storage_id);
    }

    for (const auto & table_id : all_startup_dependencies.getTablesSortedByDependency())
    {
        /// Gather tasks to startup before this table
        LoadTaskPtrs startup_mv_dependency_tasks;
        for (const StorageID & dependency_id : all_startup_dependencies.getDependencies(table_id))
            if (startup_table.contains(dependency_id.getFullTableName()))
                startup_mv_dependency_tasks.push_back(startup_table[dependency_id.getFullTableName()]);

        /// Make startup table task
        auto table_name = table_id.getQualifiedName();
        if (!databases.contains(table_name.database) || !load_table.contains(table_id.getFullTableName()))
            // Materialized view target does not necessary exist
            continue;

        auto task = databases[table_name.database]->startupTableAsync(
            async_loader,
            joinJobs(load_table[table_id.getFullTableName()]->goals(),
                getGoals(startup_mv_dependency_tasks, startup_after)),
            table_name,
            strictness_mode);
        startup_table[table_id.getFullTableName()] = task;
        startup_database[table_name.database].push_back(task);
        result.push_back(task);
    }

    /// Make startup database tasks
    for (auto & database_name : databases_to_load)
    {
        auto task = databases[database_name]->startupDatabaseAsync(
            async_loader,
            getGoals(startup_database[database_name], startup_after),
            strictness_mode);
        result.push_back(task);
    }

    return result;
}

void TablesLoader::buildDependencyGraph()
{
    std::unordered_multimap<UUID, StorageID> time_series_by_inner_uuid;

    for (const auto & [table_name, table_metadata] : metadata.parsed_tables)
    {
        /// An unqualified name in the query of a view is resolved against the database owning the view, as on the `ALTER` path
        /// and in the graph of the plain views (`DatabaseOrdinary::loadTableFromMetadataAsync`). The column expressions and
        /// the arguments of the table engine are evaluated in the context of a query, which is unknown here, so they are
        /// resolved against the default database of the server, as are the names in the definition of a dictionary.
        const String default_database = global_context->getCurrentDatabase();
        const bool is_dictionary = table_metadata.ast->as<const ASTCreateQuery &>().is_dictionary;
        auto new_ref_dependencies = getDependenciesFromCreateQuery(
            global_context, table_name, table_metadata.ast, is_dictionary ? default_database : table_name.database, /*can_throw*/ false,
            /*validate_current_database*/ false, /*max_expanded_ast_elements*/ 0, /*execution_database*/ default_database);
        auto new_loading_dependencies = getLoadingDependenciesFromCreateQuery(global_context, table_name, table_metadata.ast, default_database);

        if (!new_ref_dependencies.dependencies.empty())
            referential_dependencies.addDependencies(table_name, new_ref_dependencies.dependencies);

        if (new_ref_dependencies.mv_to_dependency)
            mv_to_dependencies.addDependency(StorageID{table_name}, new_ref_dependencies.mv_to_dependency.value());
        if (new_ref_dependencies.mv_from_dependency)
            mv_from_dependencies.addDependency(new_ref_dependencies.mv_from_dependency.value(), StorageID{table_name});

        if (!new_loading_dependencies.empty())
            loading_dependencies.addDependencies(table_name, new_loading_dependencies);

        /// We're adding `new_loading_dependencies` to the graph here even if they're empty because
        /// we need to have all tables from `metadata.parsed_tables` in the graph.
        all_loading_dependencies.addDependencies(table_name, new_loading_dependencies);

        const auto & create_query = table_metadata.ast->as<const ASTCreateQuery &>();
        if (create_query.is_time_series_table && create_query.targets)
        {
            for (const auto & target : create_query.targets->targets)
                if (target.table_id.empty() && target.inner_uuid != UUIDHelpers::Nil)
                    time_series_by_inner_uuid.emplace(target.inner_uuid, StorageID{table_name});
        }
    }

    /// A `TimeSeries` table finds its inner tables by UUID, and such a lookup doesn't wait until a table is loaded.
    /// So it must be started up after them, like a materialized view after its target.
    if (!time_series_by_inner_uuid.empty())
    {
        for (const auto & [table_name, table_metadata] : metadata.parsed_tables)
        {
            auto [begin, end] = time_series_by_inner_uuid.equal_range(table_metadata.ast->as<const ASTCreateQuery &>().uuid);
            for (auto it = begin; it != end; ++it)
                mv_to_dependencies.addDependency(it->second, StorageID{table_name});
        }
    }

    referential_dependencies.log();
    all_loading_dependencies.log();
    mv_from_dependencies.log();
    mv_to_dependencies.log();
}

void TablesLoader::removeUnresolvableDependencies()
{
    auto need_exclude_dependency = [this](const StorageID & table_id)
    {
        /// Table exists and will be loaded
        if (metadata.parsed_tables.contains(table_id.getQualifiedName()))
            return false;

        /// Only a database with its own tables has loaded ones, and it answers from memory. Any other database resolves
        /// a name on access, and checking it reaches the data (a path, a remote server), which can be unavailable.
        /// Dependencies parsed from metadata are database-qualified names without a UUID, so a lookup by name is enough.
        auto database = DatabaseCatalog::instance().tryGetDatabase(table_id.database_name);
        const auto * database_with_own_tables = dynamic_cast<const DatabaseWithOwnTablesBase *>(database.get());

        if (database_with_own_tables && database_with_own_tables->isTableExist(table_id.table_name, global_context))
        {
            /// Table exists and it's already loaded
        }
        else if (table_id.database_name == metadata.default_database &&
            global_context->getExternalDictionariesLoader().has(table_id.table_name))
        {
            /// Tables depend on a XML dictionary.
            LOG_WARNING(
                log,
                "Tables {} depend on XML dictionary {}, but XML dictionaries are loaded independently. "
                "Consider converting it to DDL dictionary.",
                fmt::join(all_loading_dependencies.getDependents(table_id), ", "),
                table_id);
        }
        else if (database && !database_with_own_tables)
        {
            /// The table is resolved on access, there is nothing to load.
        }
        else
        {
            /// Some tables depend on table "table_id", but there is no such table in DatabaseCatalog and we don't have its metadata.
            /// We will ignore it and try to load dependent tables without "table_id"
            /// (but most likely dependent tables will fail to load).
            LOG_WARNING(
                log,
                "Tables {} depend on {}, but seems like that does not exist. Will ignore it and try to load existing tables",
                fmt::join(all_loading_dependencies.getDependents(table_id), ", "),
                table_id);
        }

        size_t num_dependencies = 0;
        size_t num_dependents = 0;
        all_loading_dependencies.getNumberOfAdjacents(table_id, num_dependencies, num_dependents);
        if (num_dependencies || !num_dependents)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} does not have dependencies and dependent tables as it expected to. "
                                                       "It's a bug", table_id);

        return true; /// Exclude this dependency.
    };

    all_loading_dependencies.removeTablesIf(need_exclude_dependency); // NOLINT

    if (all_loading_dependencies.getNumberOfTables() != metadata.parsed_tables.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of tables to be loaded is not as expected. It's a bug");

    /// Cannot load tables with cyclic dependencies.
    all_loading_dependencies.checkNoCyclicDependencies();
}

}
