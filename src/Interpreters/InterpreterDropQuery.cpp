#include <Databases/IDatabase.h>
#include <Databases/TablesDependencyGraph.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageAlias.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/QueryLog.h>
#include <IO/SharedThreadPools.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/ContextAccess.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/IStorage.h>
#include <Storages/MaterializedView/RefreshSet.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeSettingsDisks.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTableFunction.h>
#include <Storages/StorageTableProxy.h>
#include <Storages/StorageTimeSeries.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/escapeForFileName.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Common/thread_local_rng.h>
#include <Common/likePatternToRegexp.h>
#include <Common/FailPoint.h>
#include <Common/re2.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Databases/DatabaseReplicated.h>

#include "config.h"

#if USE_LIBPQXX
#   include <Databases/PostgreSQL/DatabaseMaterializedPostgreSQL.h>
#endif

namespace DB
{
namespace FailPoints
{
    extern const char drop_database_before_exclusive_ddl_lock[];
    extern const char detach_permanently_pause_before_remove_dependencies[];
    extern const char drop_table_fail_before_metadata_drop[];
    extern const char drop_table_fail_after_metadata_drop[];
}

namespace Setting
{
    extern const SettingsBool check_referential_table_dependencies;
    extern const SettingsBool check_table_dependencies;
    extern const SettingsBool database_atomic_wait_for_drop_and_detach_synchronously;
    extern const SettingsFloat ignore_drop_queries_probability;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_table_size_to_drop;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool table_disk;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SYNTAX_ERROR;
    extern const int UNKNOWN_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_QUERY;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_NOT_EMPTY;
    extern const int FAULT_INJECTED;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
    extern const int ASYNC_LOAD_CANCELED;
    extern const int TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT;
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
}

namespace FailPoints
{
    extern const char truncate_database_tables_pause[];
}

static DatabasePtr tryGetDatabase(const String & database_name, bool if_exists)
{
    return if_exists ? DatabaseCatalog::instance().tryGetDatabase(database_name) : DatabaseCatalog::instance().getDatabase(database_name);
}

static bool isTableWithEngine(const ASTCreateQuery & create)
{
    return !create.isView() && !create.is_dictionary && !create.as_table_function && create.storage && create.storage->engine;
}

/// Whether a table that failed to load can be dropped by its definition, i.e. its DROP involves only its own data directory.
static bool canBeDroppedWithoutLoading(const ASTCreateQuery & create, const ContextPtr & context)
{
    if (!isTableWithEngine(create))
        return false;

    const auto & storages = StorageFactory::instance().getAllStorages();
    auto it = storages.find(create.storage->engine->name);
    if (it == storages.end() || !it->second.features.supports_drop_without_loading)
        return false;

    /// A `table_disk` table lives at the root of its disk, not under `store/<uuid>`.
    if (create.storage->engine->name.ends_with("MergeTree"))
    {
        auto table_disk = create.storage->settings ? getTableDiskSetting(create.storage->settings->changes) : std::nullopt;
        if (table_disk.value_or(context->getMergeTreeSettings()[MergeTreeSetting::table_disk]))
            return false;

        /// The disk of an inline `disk(...)` definition can be unregistered while the table is not loaded, and the cleanup would miss its data.
        if (create.storage->settings)
        {
            for (const auto & change : create.storage->settings->changes)
            {
                if (change.name == "disk" && change.value.getType() != Field::Types::String)
                    return false;
            }
        }
    }

    return true;
}

/// Whether the database still has the table among those that failed to load, i.e. a failed DROP left it in place.
static bool hasTableFailedToLoad(const IDatabase & database, const String & table_name)
{
    try
    {
        return database.tryGetCreateQueryOfTableFailedToLoad(table_name) != nullptr;
    }
    catch (...)
    {
        /// It throws only after finding the table, when its metadata cannot be read.
        tryLogCurrentException(getLogger("InterpreterDropQuery"));
        return true;
    }
}


InterpreterDropQuery::InterpreterDropQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_) : WithMutableContext(context_), query_ptr(query_ptr_)
{
}

BlockIO InterpreterDropQuery::execute()
{
    BlockIO res;
    auto & drop = query_ptr->as<ASTDropQuery &>();
    ASTs drops = drop.getRewrittenASTsOfSingleTable(query_ptr);
    for (const auto & drop_query_ptr : drops)
    {
        current_query_ptr = drop_query_ptr;
        res = executeSingleDropQuery(drop_query_ptr);
    }
    return res;
}

BlockIO InterpreterDropQuery::executeSingleDropQuery(const ASTPtr & drop_query_ptr)
{
    auto & drop = drop_query_ptr->as<ASTDropQuery &>();
    if (!drop.cluster.empty() && drop.is_dictionary && drop.kind == ASTDropQuery::Kind::Truncate)
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Cannot TRUNCATE dictionary");

    /// `IF EMPTY` is checked locally before the statement is queued, but a temporary object is never queued.
    if (!drop.cluster.empty() && drop.table && (!drop.if_empty || drop.isTemporary())
        && !maybeRemoveOnCluster(current_query_ptr, getContext()))
    {
        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccessForDDLOnCluster();
        return executeDDLQueryOnCluster(current_query_ptr, getContext(), params);
    }

    if (getContext()->getSettingsRef()[Setting::database_atomic_wait_for_drop_and_detach_synchronously])
        drop.sync = true;

    if (drop.table)
        return executeToTable(drop);
    if (drop.database && !drop.cluster.empty() && !maybeRemoveOnCluster(current_query_ptr, getContext()))
    {
        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccessForDDLOnCluster();
        return executeDDLQueryOnCluster(current_query_ptr, getContext(), params);
    }
    if (drop.database)
        return executeToDatabase(drop);
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Nothing to drop, both names are empty");
}

void InterpreterDropQuery::waitForTableToBeActuallyDroppedOrDetached(const ASTDropQuery & query, const DatabasePtr & db, const UUID & uuid_to_wait, ContextPtr context_)
{
    if (uuid_to_wait == UUIDHelpers::Nil)
        return;

    QueryStatusPtr query_status = context_->getProcessListElementSafe();
    auto throw_if_cancelled = [&]()
    {
        if (query_status)
            query_status->throwIfKilled();
    };

    if (query.kind == ASTDropQuery::Kind::Drop)
    {
        DatabaseCatalog::instance().waitTableFinallyDropped(uuid_to_wait, throw_if_cancelled);
    }
    else if (query.kind == ASTDropQuery::Kind::Detach)
    {
        db->waitDetachedTableNotInUse(uuid_to_wait, throw_if_cancelled);
    }
}

BlockIO InterpreterDropQuery::executeToTable(ASTDropQuery & query)
{
    DatabasePtr database;
    UUID table_to_wait_on = UUIDHelpers::Nil;
    auto res = executeToTableImpl(getContext(), query, database, table_to_wait_on);
    if (query.sync)
        waitForTableToBeActuallyDroppedOrDetached(query, database, table_to_wait_on, getContext());
    return res;
}

static AccessType getDropAccessType(const IStorage & table)
{
    if (table.isView())
        return AccessType::DROP_VIEW;
    if (table.isDictionary())
        return AccessType::DROP_DICTIONARY;
    return AccessType::DROP_TABLE;
}

static void checkTableIsEmpty(const StoragePtr & table, const String & table_name, bool truncate, const ContextPtr & context)
{
    auto rows = table->totalRows(context);
    if (rows > 0)
        throw Exception(ErrorCodes::TABLE_NOT_EMPTY, "Table {} is not empty", backQuoteIfNeed(table_name));

    /// `totalRows` is only an optional count: for example, a nonempty `TinyLog` or `File` table does not report it.
    /// If such a table keeps its own data on disk, `DROP` would delete rows we could not count, so refuse.
    /// A proxy that stores nothing itself (e.g. a never resolved table function) may still be dropped.
    /// `TRUNCATE` deletes the data even when the table does not own it (e.g. `File` with an explicit path), so it always refuses.
    if (!rows && (truncate || table->storesDataOnDisk()))
        throw Exception(ErrorCodes::TABLE_NOT_EMPTY,
            "Cannot check whether table {} is empty: its engine {} does not report the number of rows",
            backQuoteIfNeed(table_name), table->getName());
}

/// The dependents are checked before the table is shut down. A dependent registered after that check cannot stop the removal
/// any more: the table would stay attached, but shut down. So the removal is finished, and such dependents are reported here.
///
/// `tables_left_to_drop` is set for a query on a whole database. It does not check the dependents from the same database,
/// because it drops them as well, except for those created after the list of tables was taken.
static void reportRemainingDependents(
    const StorageID & removed_table,
    bool check_ref_deps,
    bool check_loading_deps,
    const IDatabase & database,
    const std::unordered_set<String> * tables_left_to_drop,
    const ContextPtr & context)
{
    std::vector<StorageID> dependents;
    if (check_ref_deps)
        dependents = DatabaseCatalog::instance().getReferentialDependents(removed_table);
    else if (check_loading_deps)
        dependents = DatabaseCatalog::instance().getLoadingDependents(removed_table);

    if (tables_left_to_drop)
    {
        std::erase_if(dependents, [&](const StorageID & dependent)
        {
            /// A detached table keeps its dependencies registered, but `DROP DATABASE` removes its metadata with the database.
            return dependent.database_name == removed_table.database_name
                && (tables_left_to_drop->contains(dependent.getFullTableName()) || !database.isTableExist(dependent.table_name, context));
        });
    }

    if (!dependents.empty())
        LOG_WARNING(getLogger("InterpreterDropQuery"),
            "Removed {} while some tables still depend on it: {}. "
            "These dependents were registered concurrently, after the dependency check, and are left referencing a removed object.",
            removed_table, fmt::join(dependents, ", "));
}

BlockIO InterpreterDropQuery::executeToTableImpl(
    const ContextPtr & context_, ASTDropQuery & query, DatabasePtr & db, UUID & uuid_to_wait,
    const std::unordered_set<String> * tables_left_to_drop)
{
    if (query.kind == ASTDropQuery::Kind::Detach && query.isTemporary())
        throw Exception(ErrorCodes::SYNTAX_ERROR, "DETACH of TEMPORARY tables are not supported");

    /// NOTE: it does not contain UUID, we will resolve it with locked DDLGuard
    auto table_id = StorageID(query);
    if (query.isTemporary() || table_id.database_name.empty())
    {
        if (context_->tryResolveStorageID(table_id, Context::ResolveExternal))
            return executeToTemporaryTable(table_id.getTableName(), query);
        query.setDatabase(table_id.database_name = context_->getCurrentDatabase());
    }

    if (query.isTemporary())
    {
        if (query.if_exists)
            return {};
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Temporary table {} doesn't exist", backQuoteIfNeed(table_id.table_name));
    }

    auto ddl_guard = (!query.no_ddl_lock ? DatabaseCatalog::instance().getDDLGuard(table_id.database_name, table_id.table_name, nullptr) : nullptr);

    bool is_drop = query.kind == ASTDropQuery::Kind::Drop && !query.if_empty;
    if ((is_drop || query.kind == ASTDropQuery::Kind::Detach) && !context_->getCurrentTransaction())
    {
        if (auto database = DatabaseCatalog::instance().tryGetDatabase(table_id.database_name))
        {
            auto create_query = database->tryGetCreateQueryOfTableFailedToLoad(table_id.table_name);
            if (create_query)
            {
                const auto & create = create_query->as<const ASTCreateQuery &>();
                /// DETACH does not touch the data, so it needs no support from the engine.
                if (is_drop ? canBeDroppedWithoutLoading(create, getContext()) : isTableWithEngine(create))
                    return executeToTableFailedToLoad(context_, query, database, create, db, uuid_to_wait);
            }
        }
    }

    /// If table was already dropped by anyone, an exception will be thrown
    auto [database, table] = query.if_exists ? DatabaseCatalog::instance().tryGetDatabaseAndTable(table_id, context_)
                                             : DatabaseCatalog::instance().getDatabaseAndTable(table_id, context_);

    if (database && table)
    {
        AccessFlags drop_storage = getDropAccessType(*table);

        /// `TRUNCATE` of an `Alias` goes on to its target, and the alias answers the questions asked below
        /// (whether it supports transactions, whether it is a `MergeTree`) from the target, which loads a target
        /// that a database with `lazy_load_tables` has not loaded yet. The right to truncate the target is checked
        /// only by `StorageAlias::truncate`, after that, so it is required here before the target is loaded.
        /// With `no_access_check` (the alias stands in for the inner table of a materialized view) the caller has
        /// authorized the operation on the alias itself, but not on its target.
        if (query.kind == ASTDropQuery::Kind::Truncate && table->as<StorageAlias>())
        {
            if (!query.no_access_check)
                context_->checkAccess(AccessType::TRUNCATE, table_id);
            checkAccessBeforeLoadingLazyTable(table, table_id, context_, {AccessType::TRUNCATE});
        }

        if (query.if_empty)
        {
            /// The stand-in of a lazily loaded table (see the `lazy_load_tables` database setting) does not know
            /// its row count, so the table is loaded to check it. Authorize first: a user without the right
            /// to drop the table must not be able to load it.
            const auto check_access_before_loading = [&]
            {
                if (query.no_access_check)
                    return;
                if (query.kind == ASTDropQuery::Kind::Truncate)
                    context_->checkAccess(AccessType::TRUNCATE, table_id);
                else
                    context_->checkAccess(drop_storage, table_id);
            };
            const StoragePtr storage_to_count = [&]
            {
                const auto * proxy = dynamic_cast<const StorageProxy *>(table.get());
                if (!proxy || !proxy->isLazyStandIn())
                    return table;
                check_access_before_loading();
                return proxy->getNested();
            }();
            /// A materialized view or a `TimeSeries` table reports the row count of the inner tables it owns,
            /// which can be such stand-ins as well, so they are loaded too: an inner table that is not loaded
            /// makes the row count unknown, which would pass the check. The operation removes or truncates
            /// the data of those inner tables, so the right to do it on the owner is required to load them.
            /// An inner table can own inner tables too (a materialized view with a `TimeSeries` inner table),
            /// so the whole ownership chain is walked.
            const auto load_inner_table_of_view = [&](const StoragePtr & root, const std::function<bool()> & may_load)
            {
                bool allowed = false;
                bool asked = false;
                std::vector<StoragePtr> pending{root};
                while (!pending.empty())
                {
                    StoragePtr storage = pending.back();
                    pending.pop_back();
                    std::vector<StoragePtr> inner_tables;
                    if (const auto * view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
                    {
                        if (view->hasInnerTable())
                            inner_tables.push_back(view->tryGetTargetTable());
                    }
                    else if (const auto * time_series = dynamic_cast<const StorageTimeSeries *>(storage.get()))
                    {
                        if (time_series->hasInnerTables())
                        {
                            for (auto target_kind : StorageTimeSeries::getTargetKinds())
                            {
                                if (time_series->isInnerTable(target_kind))
                                    inner_tables.push_back(time_series->tryGetTargetTable(target_kind, context_));
                            }
                        }
                    }

                    for (const auto & inner_table : inner_tables)
                    {
                        if (!inner_table)
                            continue;
                        const auto * inner_proxy = dynamic_cast<const StorageProxy *>(inner_table.get());
                        if (!inner_proxy || !inner_proxy->isLazyStandIn())
                        {
                            pending.push_back(inner_table);
                            continue;
                        }
                        if (auto nested = inner_proxy->tryGetNested())
                        {
                            pending.push_back(nested);
                            continue;
                        }
                        if (!asked)
                        {
                            allowed = may_load();
                            asked = true;
                        }
                        if (!allowed)
                            return;
                        pending.push_back(inner_proxy->getNested());
                    }
                }
            };
            load_inner_table_of_view(storage_to_count, [&]
            {
                check_access_before_loading();
                return true;
            });
            /// An `Alias` reports the row count of its target, which can be such a stand-in as well.
            /// `TRUNCATE` goes on to the target, so the right to truncate it is required to load it,
            /// which was checked above. `DROP` and `DETACH` remove only the alias, so the target is loaded
            /// for a user who can see it, which is what the alias requires to report the count of a loaded target.
            if (const auto * alias = table->as<StorageAlias>())
            {
                const bool is_truncate = query.kind == ASTDropQuery::Kind::Truncate;
                loadTableIfLazy(table_id, context_, is_truncate ? AccessType::TRUNCATE : AccessType::SHOW_TABLES);

                /// The target can be a materialized view, which reports the row count of its inner table,
                /// so that inner table is loaded as well. `TRUNCATE` truncates the inner table, which requires
                /// the right to truncate the view. For `DROP` and `DETACH` the alias reports the count only to a user
                /// who may see every table of its chain, so the inner table is loaded only for such a user.
                const auto chain = alias->getTargetChain();
                if (!chain.empty())
                {
                    const StorageID last_id(chain.back().first, chain.back().second);
                    if (auto last = DatabaseCatalog::instance().tryGetTable(last_id, context_))
                    {
                        load_inner_table_of_view(last, [&]
                        {
                            if (is_truncate)
                            {
                                context_->checkAccess(AccessType::TRUNCATE, last_id);
                                return true;
                            }
                            const auto access = context_->getAccess();
                            return std::ranges::all_of(chain, [&](const auto & hop)
                            {
                                return access->isGranted(AccessType::SHOW_TABLES, hop.first, hop.second);
                            });
                        });
                    }
                }
            }
            checkTableIsEmpty(storage_to_count, table_id.table_name, query.kind == ASTDropQuery::Kind::Truncate, getContext());
        }

        /// Authorize before asking whether the table supports transactions: for a lazily loaded table
        /// (see the `lazy_load_tables` database setting) that loads the table and reveals its engine.
        /// An internal query with `no_access_check` (e.g. the cleanup of `CREATE OR REPLACE`, or the `DROP` or `TRUNCATE`
        /// of an inner table of a materialized view) was authorized by its caller.
        if (context_->getCurrentTransaction() && !query.no_access_check)
        {
            if (query.kind == ASTDropQuery::Kind::Truncate)
                context_->checkAccess(AccessType::TRUNCATE, table_id);
            else
                context_->checkAccess(drop_storage, table_id);
        }
        checkStorageSupportsTransactionsIfNeeded(table, context_);

        auto & ast_drop_query = query.as<ASTDropQuery &>();

        if (ast_drop_query.is_view && !table->isView())
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Table {} is not a View",
                table_id.getNameForLogs());

        if (ast_drop_query.is_dictionary && !table->isDictionary())
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Table {} is not a Dictionary",
                table_id.getNameForLogs());

        /// Don't ignore DROP for refreshable materialized views: TRUNCATE doesn't stop
        /// the periodic refresh task, so the orphaned view would keep refreshing indefinitely,
        /// consuming background pool threads and potentially overwhelming the server.
        auto * materialized_view = dynamic_cast<StorageMaterializedView *>(table.get());
        bool is_refreshable_view = materialized_view && materialized_view->isRefreshable();

        /// Prevents recursive drop from drop database query. The original query must specify a table.
        bool is_drop_or_detach_database = !current_query_ptr->as<ASTDropQuery>()->table;

        if (!is_refreshable_view && isDropIgnoredRandomly(ast_drop_query, is_drop_or_detach_database))
        {
            /// Authorize before classifying the table below: for a lazily loaded table that loads it, which must not be
            /// possible for a user without the right to drop it.
            if (!query.no_access_check)
                context_->checkAccess(drop_storage, table_id);

            ast_drop_query.sync = false;
            /// A real DROP of an object storage, table function or non-truncatable table does not delete its data, so do not TRUNCATE it.
            /// The proxy is checked first: its `supportsTruncate` resolves the table function.
            auto keeps_data_on_drop = [](const IStorage & storage)
            {
                return storage.isObjectStorage() || typeid_cast<const StorageTableFunctionProxy *>(&storage) || !storage.supportsTruncate();
            };
            /// The TRUNCATE of a materialized view truncates its inner table.
            StoragePtr inner_table;
            if (materialized_view && materialized_view->hasInnerTable())
                inner_table = materialized_view->tryGetTargetTable();
            if (inner_table)
                inner_table = resolveStorageProxyLoading(inner_table);

            /// The stand-in of a deferred table answers `storesDataOnDisk` and `isObjectStorage` without loading it,
            /// e.g. both are false for an `S3` table, so the decision is made on the real storage.
            const StoragePtr storage_to_classify = resolveStorageProxyLoading(table);
            if (storage_to_classify->storesDataOnDisk() || keeps_data_on_drop(*storage_to_classify)
                || (inner_table && keeps_data_on_drop(*inner_table)))
            {
                LOG_TEST(getLogger("InterpreterDropQuery"), "Ignore DROP TABLE query for table {}.{}", table_id.database_name, table_id.table_name);
                return {};
            }

            LOG_TEST(getLogger("InterpreterDropQuery"), "Replace DROP TABLE query to TRUNCATE TABLE for table {}.{}", table_id.database_name, table_id.table_name);
            ast_drop_query.kind = ASTDropQuery::Truncate;
        }

        /// Now get UUID, so we can wait for table data to be finally dropped
        table_id.uuid = database->tryGetTableUUID(table_id.table_name);

        auto new_query_ptr = query.clone();
        auto & query_to_send = new_query_ptr->as<ASTDropQuery &>();

        if (!query.cluster.empty() && !maybeRemoveOnCluster(new_query_ptr, getContext()))
        {
            query_to_send.if_empty = false;

            DDLQueryOnClusterParams params;
            params.access_to_check = getRequiredAccessForDDLOnCluster();
            return executeDDLQueryOnCluster(new_query_ptr, getContext(), params);
        }

        if (database->shouldReplicateQuery(getContext(), current_query_ptr))
        {
            if (query.no_access_check)
            {
                /// Authorized by the caller.
            }
            else if (query.kind == ASTDropQuery::Kind::Detach)
                context_->checkAccess(drop_storage, table_id);
            else if (query.kind == ASTDropQuery::Kind::Truncate)
                context_->checkAccess(AccessType::TRUNCATE, table_id);
            else if (query.kind == ASTDropQuery::Kind::Drop)
                context_->checkAccess(drop_storage, table_id);

            if (ddl_guard)
                ddl_guard->releaseTableLock();
            table.reset();

            query_to_send.if_empty = false;

            /// A table may forward `TRUNCATE` to another table (an `Alias` truncates its target), and that table is
            /// authorized when the query runs. `DROP` of a materialized view or a `TimeSeries` table drops its inner
            /// tables, which run further with the access rights of the query. The DDL worker runs the entry without
            /// the user, so the initiator runs its copy of the entry as the user, as it would run the query in a
            /// database that is not replicated. Not for an internal query with `no_access_check`: the flag is not
            /// serialized into the entry, and the user may have no grant on the table itself.
            const bool run_as_submitting_user = !query.no_access_check
                && (query.kind == ASTDropQuery::Kind::Truncate || query.kind == ASTDropQuery::Kind::Drop);
            return database->tryEnqueueReplicatedDDL(
                new_query_ptr, context_, QueryFlags{ .internal = internal, .run_as_submitting_user = run_as_submitting_user }, std::move(ddl_guard));
        }

        if (query.kind == ASTDropQuery::Kind::Detach)
        {
            context_->checkAccess(drop_storage, table_id);

            if (table->isDictionary())
            {
                /// If DROP DICTIONARY query is not used, check if Dictionary can be dropped with DROP TABLE query
                if (!query.is_dictionary)
                    table->checkTableCanBeDetached();
            }
            else
                table->checkTableCanBeDetached();

            bool check_ref_deps = false;
            bool check_loading_deps = false;
            if (query.permanently)
            {
                /// Check dependencies before `flushAndShutdown` so a failed check leaves the storage untouched.
                check_ref_deps = getContext()->getSettingsRef()[Setting::check_referential_table_dependencies];
                check_loading_deps = !check_ref_deps && getContext()->getSettingsRef()[Setting::check_table_dependencies];
                DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed(table_id, check_ref_deps, check_loading_deps, is_drop_or_detach_database);
                StorageMaterializedView::checkTableIsNotIncrementalRefreshSource(table_id, context_, is_drop_or_detach_database);
            }

            context_->onQueryExecutionStarted();
            table->flushAndShutdown();
            TableExclusiveLockHolder table_lock;

            if (database->getUUID() == UUIDHelpers::Nil)
                table_lock = table->lockExclusively(context_->getCurrentQueryId(), context_->getSettingsRef()[Setting::lock_acquire_timeout]);

            if (query.permanently)
            {
                FailPointInjection::pauseFailPoint(FailPoints::detach_permanently_pause_before_remove_dependencies);

                /// The dependents are not checked again: the table is already shut down, see `reportRemainingDependents`.
                DatabaseCatalog::instance().removeDependencies(
                    table_id, /*check_referential_dependencies=*/ false, /*check_loading_dependencies=*/ false);
                NamedCollectionFactory::instance().removeDependencies(table_id);
                /// Drop table from memory, don't touch data, metadata file renamed and will be skipped during server restart
                database->detachTablePermanently(context_, table_id.table_name);
                reportRemainingDependents(table_id, check_ref_deps, check_loading_deps, *database, tables_left_to_drop, context_);
            }
            else
            {
                /// Drop table from memory, don't touch data and metadata
                database->detachTable(context_, table_id.table_name);
            }
        }
        else if (query.kind == ASTDropQuery::Kind::Truncate)
        {
            if (table->isDictionary())
                throw Exception(ErrorCodes::SYNTAX_ERROR, "Cannot TRUNCATE dictionary");

            if (!query.no_access_check)
                context_->checkAccess(AccessType::TRUNCATE, table_id);
            if (table->isStaticStorage())
                throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is read-only");

            table->checkTableCanBeDropped(context_);

            /// A `lazy_load_tables` database hands out a `StorageTableProxy`, which forwards `truncate` to
            /// the nested storage, so the lock choice below has to be decided on that storage. `nested` is
            /// already materialized: `checkTableCanBeDropped` above resolves it unconditionally.
            StoragePtr table_to_classify = table;
            if (const auto lazy_proxy = std::dynamic_pointer_cast<StorageTableProxy>(table))
                table_to_classify = lazy_proxy->getNested();

            TableExclusiveLockHolder table_excl_lock;
            TableLockHolder table_shared_lock;
            /// MergeTree removes its data under its own locks, but the storage still must not be
            /// dropped or moved to another database meanwhile, the same as for ALTER TABLE ... DROP PARTITION.
            /// For the rest of tables types exclusive lock is needed
            /// An `Alias` runs the truncate on its target, so the exemption follows the target:
            /// `isMergeTree()` resolves it, and is false for a missing or non-MergeTree target.
            if (table_to_classify->isMergeTree())
                table_shared_lock = table->lockForShare(context_->getCurrentQueryId(), context_->getSettingsRef()[Setting::lock_acquire_timeout]);
            else
                table_excl_lock = table->lockExclusively(context_->getCurrentQueryId(), context_->getSettingsRef()[Setting::lock_acquire_timeout]);

            auto metadata_snapshot = table->getInMemoryMetadataPtr(context_, false);

            /// Only a replicated truncate is safe to run concurrently, and it may wait long enough to stall other DDL.
            /// The share lock is what replaces the guard, so the guard is dropped only while holding it.
            if (database->getUUID() != UUIDHelpers::Nil && table_shared_lock && table->supportsReplication())
                ddl_guard.reset();

            context_->onQueryExecutionStarted();

            /// A `TimeSeries` table remembers the rows it has written to its target tables, and skips them in the next inserts.
            /// The rows of this table are going away, so the `TimeSeries` tables writing to it must forget them. The caches are
            /// cleared before the truncation, so that a truncation failed in the middle leaves no removed rows in them, and
            /// again after it, because an insert running at the same time could cache a row which was removed after that.
            StorageTimeSeries::clearCachesOfTablesWritingTo(table_id, context_);
            /// Drop table data, don't touch metadata
            table->truncate(current_query_ptr, metadata_snapshot, context_, table_excl_lock);
            StorageTimeSeries::clearCachesOfTablesWritingTo(table_id, context_);
        }
        else if (query.kind == ASTDropQuery::Kind::Drop)
        {
            if (!query.no_access_check)
                context_->checkAccess(drop_storage, table_id);

            if (table->isDictionary())
            {
                /// If DROP DICTIONARY query is not used, check if Dictionary can be dropped with DROP TABLE query
                if (!query.is_dictionary)
                    table->checkTableCanBeDropped(context_);
            }
            else if (!tables_with_checked_size.contains(resolveStorageProxy(table)))
                table->checkTableCanBeDropped(context_);

            /// Check dependencies before shutting table down
            bool check_ref_deps = getContext()->getSettingsRef()[Setting::check_referential_table_dependencies];
            bool check_loading_deps = !check_ref_deps && getContext()->getSettingsRef()[Setting::check_table_dependencies];
            DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed(table_id, check_ref_deps, check_loading_deps, is_drop_or_detach_database);
            StorageMaterializedView::checkTableIsNotIncrementalRefreshSource(table_id, context_, is_drop_or_detach_database);

            context_->onQueryExecutionStarted();
            table->flushAndShutdown(true);

            TableExclusiveLockHolder table_lock;
            if (database->getUUID() == UUIDHelpers::Nil)
                table_lock = table->lockExclusively(context_->getCurrentQueryId(), context_->getSettingsRef()[Setting::lock_acquire_timeout]);

            FailPointInjection::pauseFailPoint(FailPoints::detach_permanently_pause_before_remove_dependencies);

            /// The dependents are not checked again: the table is already shut down, see `reportRemainingDependents`.
            auto [removed_ref_deps, removed_loading_deps, removed_view_deps] = DatabaseCatalog::instance().removeDependencies(
                table_id, /*check_referential_dependencies=*/ false, /*check_loading_dependencies=*/ false);

            /// What has to be done as soon as the table is gone, also when `dropTable` reports an error after that.
            auto on_table_gone = [&]
            {
                /// Only once the table is gone: a `dropTable` that throws before that leaves the table on disk, and
                /// it is attached again at the next start, so it must keep blocking `DROP NAMED COLLECTION`.
                NamedCollectionFactory::instance().removeDependencies(table_id);

                /// We have to clear mmapio cache when dropping table from Ordinary database
                /// to avoid reading old data if new table with the same name is created
                if (database->getUUID() == UUIDHelpers::Nil)
                    context_->clearMMappedFileCache();

                reportRemainingDependents(table_id, check_ref_deps, check_loading_deps, *database, tables_left_to_drop, context_);
            };

            try
            {
                if (!DatabaseCatalog::isPredefinedDatabase(table_id.database_name))
                    fiu_do_on(FailPoints::drop_table_fail_before_metadata_drop,
                    {
                        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault before dropping the metadata of table {}", table_id.getNameForLogs());
                    });
                database->dropTable(context_, table_id.table_name, query.sync);
                if (!DatabaseCatalog::isPredefinedDatabase(table_id.database_name))
                    fiu_do_on(FailPoints::drop_table_fail_after_metadata_drop,
                    {
                        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault after dropping the metadata of table {}", table_id.getNameForLogs());
                    });
            }
            catch (...)
            {
                /// An exception does not tell whether the table survived: `dropTable` can also throw once the
                /// table is irreversibly gone, while cleaning up after it (`DatabaseOnDisk::dropTable` removes
                /// the data directories only after the metadata is renamed away and the table is detached).
                /// So look at the table itself: a database marks a table as detached when it takes the table out,
                /// and clears the mark when it puts the table back to undo a failed drop. The mark is used
                /// instead of a lookup in the database, because a lookup may have to ask a remote service.
                if (!table->is_detached)
                {
                    /// The table keeps its metadata and is attached again at the next start, so it must keep its
                    /// dependencies: without them a table it depends on can be dropped while it still needs it.
                    /// Its named-collection dependencies are still registered.
                    DatabaseCatalog::instance().addDependencies(table_id, removed_ref_deps, removed_loading_deps, removed_view_deps);
                }
                else
                {
                    /// The table is gone, so restoring its dependencies would make a table that does not exist
                    /// block the drop of the tables it depended on. The same for the named collections:
                    /// a dependency that is not keyed by UUID would be inherited by the next table with this name.
                    on_table_gone();
                }
                throw;
            }
            on_table_gone();
        }

        db = database;
        /// Truncate does not enqueue the table for dropping.
        if (query.kind != ASTDropQuery::Kind::Truncate)
            uuid_to_wait = table_id.uuid;
    }

    return {};
}

bool InterpreterDropQuery::isDropIgnoredRandomly(const ASTDropQuery & query, bool is_drop_or_detach_database) const
{
    const auto & settings = getContext()->getSettingsRef();
    bool secondary_query = getContext()->isDDLOrOnClusterInternal();

    /// Don't ignore DROP when it's part of DROP DATABASE: selectively ignoring individual
    /// table drops can break dependency invariants (e.g., a dependent table's drop is ignored
    /// while the table it depends on is dropped, since DROP DATABASE skips same-database
    /// dependency checks), leaving orphaned tables that prevent server restart.
    return !secondary_query && !internal && !is_drop_or_detach_database
        && settings[Setting::ignore_drop_queries_probability] != 0 && query.kind == ASTDropQuery::Kind::Drop
        && std::uniform_real_distribution<>(0.0, 1.0)(thread_local_rng) <= static_cast<double>(settings[Setting::ignore_drop_queries_probability]);
}

BlockIO InterpreterDropQuery::executeToTableFailedToLoad(
    const ContextPtr & context_,
    const ASTDropQuery & query,
    const DatabasePtr & database,
    const ASTCreateQuery & create,
    DatabasePtr & db,
    UUID & uuid_to_wait)
{
    StorageID table_id(database->getDatabaseName(), query.getTable(), create.uuid);

    if (query.is_view)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Table {} is not a View", table_id.getNameForLogs());

    if (query.is_dictionary)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Table {} is not a Dictionary", table_id.getNameForLogs());

    if (!query.no_access_check)
        context_->checkAccess(AccessType::DROP_TABLE, table_id);

    bool is_drop_or_detach_database = !current_query_ptr->as<ASTDropQuery>()->table;
    if (isDropIgnoredRandomly(query, is_drop_or_detach_database))
    {
        LOG_TEST(getLogger("InterpreterDropQuery"), "Ignore DROP TABLE query for table {} that failed to load", table_id.getNameForLogs());
        return {};
    }

    const auto & settings = getContext()->getSettingsRef();

    if (query.kind == ASTDropQuery::Kind::Drop && create.storage->engine->name.ends_with("MergeTree"))
    {
        size_t max_table_size_to_drop = settings[Setting::max_table_size_to_drop].changed ? settings[Setting::max_table_size_to_drop].value
                                                                                            : getContext()->getMaxTableSizeToDrop();
        if (max_table_size_to_drop)
            throw Exception(
                ErrorCodes::TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT,
                "The size of table {} cannot be checked against max_table_size_to_drop ({}) because the table failed to load. "
                "To drop it, set max_table_size_to_drop = 0 for this query",
                table_id.getNameForLogs(),
                max_table_size_to_drop);
    }

    bool removes_table = query.kind == ASTDropQuery::Kind::Drop || query.permanently;
    bool check_ref_deps = removes_table && settings[Setting::check_referential_table_dependencies];
    bool check_loading_deps = removes_table && !check_ref_deps && settings[Setting::check_table_dependencies];
    if (removes_table)
    {
        DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed(table_id, check_ref_deps, check_loading_deps, is_drop_or_detach_database);
        StorageMaterializedView::checkTableIsNotIncrementalRefreshSource(table_id, context_, is_drop_or_detach_database);
    }

    context_->onQueryExecutionStarted();
    std::vector<StorageID> removed_ref_deps;
    std::vector<StorageID> removed_loading_deps;
    std::vector<StorageID> removed_view_deps;
    if (removes_table)
        std::tie(removed_ref_deps, removed_loading_deps, removed_view_deps)
            = DatabaseCatalog::instance().removeDependencies(table_id, check_ref_deps, check_loading_deps, is_drop_or_detach_database);

    try
    {
        if (query.kind == ASTDropQuery::Kind::Detach)
        {
            database->detachTableFailedToLoad(context_, table_id.table_name, query.permanently);
        }
        else
        {
            if (!DatabaseCatalog::isPredefinedDatabase(table_id.database_name))
                fiu_do_on(FailPoints::drop_table_fail_before_metadata_drop,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault before dropping the metadata of table {}", table_id.getNameForLogs());
                });
            database->dropTableFailedToLoad(context_, table_id.table_name, query.sync);
            if (!DatabaseCatalog::isPredefinedDatabase(table_id.database_name))
                fiu_do_on(FailPoints::drop_table_fail_after_metadata_drop,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault after dropping the metadata of table {}", table_id.getNameForLogs());
                });
        }
    }
    catch (...)
    {
        if (removes_table)
        {
            /// A table that keeps its metadata is loaded again at the next start, so it keeps its dependencies.
            /// A failed DETACH PERMANENTLY never leaves the `.detached` flag, so it always keeps them.
            if (query.kind == ASTDropQuery::Kind::Detach || hasTableFailedToLoad(*database, table_id.table_name))
                DatabaseCatalog::instance().addDependencies(
                    StorageID{table_id.getQualifiedName()}, removed_ref_deps, removed_loading_deps, removed_view_deps);
            else
                NamedCollectionFactory::instance().removeDependencies(table_id);
        }
        throw;
    }

    if (removes_table)
        NamedCollectionFactory::instance().removeDependencies(table_id);

    if (query.kind == ASTDropQuery::Kind::Detach)
        return {};

    db = database;
    uuid_to_wait = table_id.uuid;
    return {};
}

BlockIO InterpreterDropQuery::executeToTemporaryTable(const String & table_name, const ASTDropQuery & query)
{
    /// The guard in `executeToTableImpl` only catches the explicit
    /// `DETACH TEMPORARY TABLE` form (`query.isTemporary()` is true). When a user
    /// writes `DETACH TABLE tmp` without the `TEMPORARY` keyword and `tmp`
    /// resolves to a temporary table via `Context::ResolveExternal`, we end up
    /// here and must reject the operation the same way. See issue #103475.
    if (query.kind == ASTDropQuery::Kind::Detach)
        throw Exception(ErrorCodes::SYNTAX_ERROR, "DETACH of TEMPORARY tables are not supported");

    auto context_handle = getContext()->hasSessionContext() ? getContext()->getSessionContext() : getContext();
    auto resolved_id = context_handle->tryResolveStorageID(StorageID("", table_name), Context::ResolveExternal);
    if (resolved_id)
    {
        StoragePtr table = DatabaseCatalog::instance().getTable(resolved_id, getContext());

        if (query.if_empty)
            checkTableIsEmpty(table, table_name, query.kind == ASTDropQuery::Kind::Truncate, getContext());

        if (query.is_view && !table->isView())
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Table {} is not a View", backQuoteIfNeed(table_name));

        if (query.is_dictionary && !table->isDictionary())
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Table {} is not a Dictionary", backQuoteIfNeed(table_name));

        if (query.kind == ASTDropQuery::Kind::Truncate)
        {
            auto table_lock
                = table->lockExclusively(getContext()->getCurrentQueryId(), getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
            /// Drop table data, don't touch metadata
            auto metadata_snapshot = table->getInMemoryMetadataPtr(getContext(), false);
            table->truncate(current_query_ptr, metadata_snapshot, getContext(), table_lock);
        }
        else if (query.kind == ASTDropQuery::Kind::Drop)
        {
            context_handle->removeExternalTable(table_name);
        }
    }

    return {};
}


BlockIO InterpreterDropQuery::executeToDatabase(const ASTDropQuery & query)
{
    DatabasePtr database;
    std::vector<UUID> tables_to_wait;
    BlockIO res;
    try
    {
        res = executeToDatabaseImpl(query, database, tables_to_wait);
    }
    catch (...)
    {
        if (query.sync)
        {
            for (const auto & table_uuid : tables_to_wait)
                waitForTableToBeActuallyDroppedOrDetached(query, database, table_uuid, getContext());
        }
        throw;
    }

    if (query.sync)
    {
        for (const auto & table_uuid : tables_to_wait)
            waitForTableToBeActuallyDroppedOrDetached(query, database, table_uuid, getContext());
    }
    return res;
}

static bool matchesLikePattern(const String & haystack,
                        const String & like_pattern,
                        bool case_insensitive)
{
    /// Converts LIKE pattern (with % and _) to a RE2 pattern
    String regex_str = likePatternToRegexp(like_pattern);

    /// Sets up RE2 with case insensitivity if needed
    RE2::Options options;
    options.set_log_errors(false);
    if (case_insensitive)
        options.set_case_sensitive(false);

    /// Builds the RE2 regex
    RE2 re(regex_str, options);
    if (!re.ok())
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Invalid regex: {}", regex_str);

    /// Returns true if the entire string matches
    return RE2::PartialMatch(haystack, re);
}

BlockIO InterpreterDropQuery::executeToDatabaseImpl(const ASTDropQuery & query, DatabasePtr & database, std::vector<UUID> & uuids_to_wait)
{
    if (query.kind != ASTDropQuery::Kind::Detach && query.kind != ASTDropQuery::Kind::Drop && query.kind != ASTDropQuery::Kind::Truncate)
        return {};

    const auto & database_name = query.getDatabase();
    auto ddl_guard = DatabaseCatalog::instance().getDDLGuard(database_name, "", nullptr);

    database = tryGetDatabase(database_name, query.if_exists);
    /// Only the server sets the UUID, to drop exactly that database and not a later one with the same name.
    if (database && query.uuid != UUIDHelpers::Nil && database->getUUID() != query.uuid)
        return {};
    if (!database)
        return {};

    bool drop = query.kind == ASTDropQuery::Kind::Drop;
    bool truncate = query.kind == ASTDropQuery::Kind::Truncate;
    /// Stopped below after `check_tables`, so that a refused drop leaves the replication running.
    bool stop_replication = false;

    getContext()->checkAccess(AccessType::DROP_DATABASE, database_name);

    auto * const db_replicated = dynamic_cast<DatabaseReplicated *>(database.get());
    if (truncate && db_replicated)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "TRUNCATE DATABASE is not implemented for replicated databases");

    if (query.kind == ASTDropQuery::Kind::Detach && query.permanently)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DETACH PERMANENTLY is not implemented for databases");

    if (query.if_empty)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DROP IF EMPTY is not implemented for databases");

    /// The later waits for the database to start cannot be refused: the last of them runs in the
    /// noexcept `~LoadTask`. A startup that failed for another reason must still leave it droppable.
    try
    {
        database->waitDatabaseStarted();
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES)
            throw;
        if (e.code() != ErrorCodes::ASYNC_LOAD_CANCELED)
            tryLogCurrentException("InterpreterDropQuery", "Async loading failed", LogsLevel::warning);
    }

    /// Check before `stopReplication` and `flushAndPrepareForShutdown`, so a rejected drop leaves the tables running.
    if (database->shouldBeEmptyOnDetach() && (drop || (truncate && !query.has_tables)))
        StorageMaterializedView::checkDatabaseHasNoIncrementalRefreshSources(*database, database_name, getContext(), /*is_drop_database*/ true);

    getContext()->onQueryExecutionStarted();
    /// Before `stopReplication` below, so that a refused `DETACH DATABASE` leaves the replication running.
    if (!drop && !truncate)
        database->assertCanBeDetached(true);

    if (!truncate && database->hasReplicationThread())
        stop_replication = true;

    if (database->shouldBeEmptyOnDetach())
    {
        /// Cancel restarting replicas in that database, wait for remaining RESTART queries to finish.
        /// So it will not startup tables concurrently with the flushAndPrepareForShutdown call below.
        auto restart_replica_lock = DatabaseCatalog::instance().getLockForDropDatabase(database_name);

        ASTDropQuery query_for_table;
        query_for_table.kind = query.kind;
        // For truncate operation on database, drop the tables
        if (truncate)
            query_for_table.kind = query.has_tables ? ASTDropQuery::Kind::Truncate : ASTDropQuery::Kind::Drop;
        if (database->getDisk()->isReadOnly())
            query_for_table.kind = ASTDropQuery::Detach;
        query_for_table.if_exists = true;
        query_for_table.if_empty = false;
        query_for_table.setDatabase(database_name);
        query_for_table.sync = query.sync;

        /// `TRUNCATE TABLES` keeps storages alive and is handled below without preparing them for shutdown.
        if (!truncate || !query.has_tables)
        {
            /// Flush should not be done if shouldBeEmptyOnDetach() == false,
            /// since in this case getTablesIterator() may do some additional work,
            /// see DatabaseMaterialized...SQL::getTablesIterator()
            auto table_context = Context::createCopy(getContext());
            table_context->setInternalQuery(true);

            /// List the tables, then call flushAndPrepareForShutdown() on them in parallel, then call
            /// executeToTableImpl on them in sequence.
            ///
            /// Complication: if some tables (refreshable materialized views) have background tasks that
            /// create/drop other tables, we have to stop those tasks first (using flushAndPrepareForShutdown()),
            /// then list tables again.

            std::unordered_set<UUID> prepared_tables;
            std::vector<std::pair<StorageID, bool>> tables_to_drop;
            std::vector<StoragePtr> tables_to_prepare;

            auto collect_tables = [&] {
                // NOTE: This means we wait for all tables to be loaded inside getTablesIterator() call in case of `async_load_databases = true`.
                for (auto iterator = database->getTablesIterator(table_context); iterator->isValid(); iterator->next())
                {
                    auto table_ptr = iterator->table();
                    /// Storage object could not be resolved (e.g. unresolvable DataLakeCatalog
                    /// metadata); nothing to drop/truncate for it here.
                    if (!table_ptr)
                        continue;

                    /// Skip tables that don't support truncation (e.g. views)
                    /// when doing TRUNCATE ALL TABLES.
                    if (truncate && query.has_tables && !table_ptr->supportsTruncate())
                        continue;

                    StorageID storage_id = table_ptr->getStorageID();
                    tables_to_drop.push_back({storage_id, table_ptr->isDictionary()});
                    /// If the database doesn't support table UUIDs, we might call
                    /// IStorage::flushAndPrepareForShutdown() twice. That's ok.
                    /// (And shouldn't normally happen because refreshable materialized views don't work
                    ///  in such DBs.)
                    if (!storage_id.hasUUID() || !prepared_tables.contains(storage_id.uuid))
                        tables_to_prepare.push_back(table_ptr);
                }
            };

            auto prepare_tables = [&](std::vector<StoragePtr> & tables)
            {
                /// Prepare tables for shutdown in parallel.
                ThreadPoolCallbackRunnerLocal<void> runner(getDatabaseCatalogDropTablesThreadPool().get(), ThreadName::DROP_TABLES);
                for (StoragePtr & table_ptr : tables)
                {
                    StorageID storage_id = table_ptr->getStorageID();
                    if (storage_id.hasUUID())
                        prepared_tables.insert(storage_id.uuid);
                    runner.enqueueAndKeepTrack([my_table_ptr = std::move(table_ptr)]()
                    {
                        my_table_ptr->flushAndPrepareForShutdown();
                    });
                }
                runner.waitForAllToFinishAndRethrowFirstError();
                tables.clear(); // don't hold extra shared pointers
            };

            /// Preparing a table for shutdown cannot be undone, so every check that can refuse the drop runs for all tables first.
            auto check_tables = [&](const UnorderedSetWithMemoryTracking<String> & skip_size_check)
            {
                const auto & settings = getContext()->getSettingsRef();
                bool check_ref_deps = settings[Setting::check_referential_table_dependencies];
                bool check_loading_deps = !check_ref_deps && settings[Setting::check_table_dependencies];
                VectorWithMemoryTracking<StoragePtr> tables_to_check_size;
                for (const auto & [table_id, _] : tables_to_drop)
                {
                    /// Not `DatabaseCatalog::tryGetTable`: it would pin the name to this storage for the rest of the query.
                    auto table = database->tryGetTable(table_id.table_name, table_context);
                    if (!table)
                        continue;
                    /// The checks below reveal the table's engine, dependents and size, so authorize first, as `executeToTableImpl` does.
                    table_context->checkAccess(getDropAccessType(*table), table_id);
                    checkStorageSupportsTransactionsIfNeeded(table, table_context);
                    if (query_for_table.kind != ASTDropQuery::Kind::Drop)
                    {
                        /// Also refuse a `DETACH DATABASE` before the replication is stopped and the tables are prepared.
                        if (query_for_table.kind == ASTDropQuery::Kind::Detach && !table->isDictionary())
                            table->checkTableCanBeDetached();
                        continue;
                    }
                    DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed(table_id, check_ref_deps, check_loading_deps, /*is_drop_database=*/ true);
                    if (!table->isDictionary() && !tables_with_checked_size.contains(resolveStorageProxy(table))
                        && !skip_size_check.contains(table_id.table_name))
                        tables_to_check_size.push_back(std::move(table));
                }
                /// Last, because it may consume the `force_drop_table` flag.
                for (const auto & table : tables_to_check_size)
                {
                    size_t flag_consumptions_before = Context::getForceDropFlagConsumptionsInCurrentThread();
                    table->checkTableCanBeDropped(table_context);
                    /// A table under the limit is checked again in `executeToTableImpl`, after `prepare_tables`, so that
                    /// an `INSERT` in between cannot make it exceed the limit unnoticed. A table that consumed the flag
                    /// cannot be checked again, because the flag is gone. The check runs on this thread and reports
                    /// its own consumption, so a flag consumed by a concurrent query is not attributed to this table.
                    if (Context::getForceDropFlagConsumptionsInCurrentThread() != flag_consumptions_before)
                        tables_with_checked_size.insert(resolveStorageProxy(table));
                }
            };

            /// If there are refreshable materialized views, we need to stop them before getting the
            /// final list of tables to drop.
            std::vector<StoragePtr> tables_to_prepare_early;
            UnorderedSetWithMemoryTracking<String> running_refresh_tables;
            auto collect_and_check_tables = [&]
            {
                collect_tables();

                tables_to_prepare_early.clear();
                for (const StoragePtr & table_ptr : tables_to_prepare)
                {
                    if (const auto * materialized_view = typeid_cast<const StorageMaterializedView *>(table_ptr.get()))
                    {
                        if (materialized_view->canCreateOrDropOtherTables())
                            tables_to_prepare_early.push_back(table_ptr);
                    }
                }

                /// Stopping a refreshable view drops, without a size check, the temporary table its refresh has created.
                running_refresh_tables.clear();
                for (const StoragePtr & view : tables_to_prepare_early)
                {
                    StorageID view_id = view->getStorageID();
                    for (const auto & task : getContext()->getRefreshSet().findTasks(view_id))
                        if (task->hasRefreshTemporaryTable())
                            running_refresh_tables.insert(".tmp" + StorageMaterializedView::generateInnerTableName(view_id));
                }
                check_tables(running_refresh_tables);
            };

            collect_and_check_tables();

            if (stop_replication)
            {
                /// The replication can create, drop and rename tables until it is stopped, and its
                /// `DROP TABLE ... SYNC` waits for the last reference to the table, so none is held here.
                tables_to_prepare.clear();
                tables_to_prepare_early.clear();
                tables_to_drop.clear();
                try
                {
                    database->stopReplication();
                }
                catch (Coordination::Exception & e)
                {
                    /// A DROP does not need replication stopped cleanly: the database is going away, and the
                    /// ephemeral nodes it holds are released when the Keeper session expires. A DETACH keeps
                    /// the database on disk to be reattached, so there the error still matters.
                    if (!drop || !Coordination::isHardwareError(e.code))
                        throw;
                    tryLogCurrentException(
                        getLogger("InterpreterDropQuery"),
                        fmt::format("Failed to stop replication of database {} before dropping it", backQuoteIfNeed(database_name)));
                }
                collect_and_check_tables();
            }

            if (!tables_to_prepare_early.empty())
            {
                tables_to_prepare.clear();
                tables_to_drop.clear();

                prepare_tables(tables_to_prepare_early);

                collect_tables();
                check_tables({});
            }

            prepare_tables(tables_to_prepare);

            /// Sort tables in reverse dependency order (dependents first, then their dependencies).
            /// This way, if the server crashes mid-drop, the remaining tables will still have their
            /// dependencies intact and can be loaded on restart.
            /// Both loading and referential dependencies are taken into account, so a dependent
            /// is always dropped before the tables it depends on.
            {
                TablesDependencyGraph local_graph("drop_database");
                std::unordered_set<String> table_names_in_drop;
                for (const auto & [id, _] : tables_to_drop)
                    table_names_in_drop.insert(id.getFullTableName());

                for (const auto & [id, _] : tables_to_drop)
                {
                    /// Loading dependencies are mostly a subset of referential dependencies,
                    /// but that is not enforced anywhere, so we take the union of both.
                    /// (`TablesDependencyGraph` stores dependencies as a set, so duplicates are fine.)
                    auto deps = DatabaseCatalog::instance().getLoadingDependencies(id);
                    auto referential_deps = DatabaseCatalog::instance().getReferentialDependencies(id);
                    deps.insert(deps.end(), referential_deps.begin(), referential_deps.end());

                    std::vector<StorageID> relevant_deps;
                    for (const auto & dep : deps)
                        if (table_names_in_drop.contains(dep.getFullTableName()))
                            relevant_deps.push_back(dep);
                    local_graph.addDependencies(id, relevant_deps);
                }

                /// A `TimeSeries` table drops its inner tables in `dropInnerTableIfAny`, so they go first.
                for (const auto & [id, _] : tables_to_drop)
                {
                    auto time_series
                        = castStorage<StorageTimeSeries>(database->tryGetTable(id.getTableName(), table_context), DeferredTable::Skip);
                    if (!time_series || !time_series->hasInnerTables())
                        continue;
                    for (auto target_kind : StorageTimeSeries::getTargetKinds())
                    {
                        if (!time_series->isInnerTable(target_kind))
                            continue;
                        auto inner_id = time_series->tryGetTargetTableID(target_kind, table_context);
                        if (inner_id && table_names_in_drop.contains(inner_id.getFullTableName()))
                            local_graph.addDependency(inner_id, id);
                    }
                }

                auto sorted = local_graph.getTablesSortedByDependency();

                /// Build a position map: tables sorted by dependency order (dependencies first).
                /// For dropping, we reverse: higher position (more dependencies) should be dropped first.
                std::unordered_map<String, size_t> position;
                for (size_t i = 0; i < sorted.size(); ++i)
                    position[sorted[i].getFullTableName()] = i;

                std::sort(tables_to_drop.begin(), tables_to_drop.end(), [&](const auto & a, const auto & b)
                {
                    /// Inner tables (e.g. `.inner_id.*` for MVs) must be dropped before their parent views.
                    /// In Replicated databases, if we drop an MV first, its dropInnerTableIfAny() tries to
                    /// drop the inner table via executeDropQuery which fails because the replicated DDL path
                    /// rejects secondary queries. Dropping inner tables first makes dropInnerTableIfAny() a no-op.
                    /// Note: refreshable MVs also create `.tmp.inner_id.*` temporary tables during refresh,
                    /// and `dropInnerTableIfAny` drops those too, so they must also be classified as inner.
                    auto is_inner_table_name = [](const String & name)
                    {
                        return name.starts_with(".inner_id.") || name.starts_with(".inner.")
                            || name.starts_with(".tmp.inner_id.") || name.starts_with(".tmp.inner.");
                    };
                    bool a_is_inner = is_inner_table_name(a.first.table_name);
                    bool b_is_inner = is_inner_table_name(b.first.table_name);
                    if (a_is_inner != b_is_inner)
                        return a_is_inner;

                    size_t pos_a = 0;
                    size_t pos_b = 0;
                    if (auto it = position.find(a.first.getFullTableName()); it != position.end())
                        pos_a = it->second;
                    if (auto it = position.find(b.first.getFullTableName()); it != position.end())
                        pos_b = it->second;
                    return pos_a > pos_b;
                });
            }

            /// Save original values that may be modified by ignore_drop_queries_probability
            /// inside executeToTableImpl (it may set sync=false and kind=Truncate via non-const reference).
            const auto original_kind = query_for_table.kind;
            const auto original_sync = query_for_table.sync;

            std::unordered_set<String> tables_left_to_drop;
            for (const auto & [id, _] : tables_to_drop)
                tables_left_to_drop.insert(id.getFullTableName());

            for (const auto & table : tables_to_drop)
            {
                if (auto query_status = getContext()->getProcessListElementSafe())
                    query_status->throwIfKilled();

                query_for_table.setTable(table.first.getTableName());
                query_for_table.is_dictionary = table.second;
                query_for_table.kind = original_kind;
                query_for_table.sync = original_sync;
                DatabasePtr db;
                UUID table_to_wait = UUIDHelpers::Nil;
                /// A failure here (`KILL QUERY`, a dependent created after `check_tables`, a table that has grown over
                /// `max_table_size_to_drop` since then, a Keeper error) leaves the remaining tables prepared for shutdown
                /// but not shut down.
                executeToTableImpl(table_context, query_for_table, db, table_to_wait, &tables_left_to_drop);
                uuids_to_wait.push_back(table_to_wait);
                tables_left_to_drop.erase(table.first.getFullTableName());
            }
        }
    }

    /// Truncate all tables or only those matching the optional `LIKE` pattern.
    if (truncate && query.has_tables)
    {
        auto table_context = Context::createCopy(getContext());
        table_context->setInternalQuery(true);

        std::vector<StorageID> tables_to_truncate;
        for (auto it = database->getTablesIterator(table_context); it->isValid(); it->next())
        {
            const auto & table_ptr = it->table();
            /// Storage object could not be resolved (e.g. unresolvable DataLakeCatalog metadata).
            if (!table_ptr)
                continue;

            /// Skip tables that don't support truncation (e.g. views).
            if (!table_ptr->supportsTruncate())
                continue;

            const auto & storage_id = table_ptr->getStorageID();
            const auto & tname = storage_id.table_name;

            if (query.has_like)
            {
                bool match = matchesLikePattern(tname, query.like, query.case_insensitive_like);
                if (query.not_like)
                    match = !match;
                if (!match)
                    continue;
            }
            tables_to_truncate.push_back(storage_id);
        }

        /// Pre-cancel merges for all matching tables simultaneously.
        /// This ensures all merges start stopping at time 0, so that by the time
        /// a thread-pool thread reaches stopMergesAndWait() for each table,
        /// the merge is already stopping or done.
        std::vector<ActionLock> pre_merge_blockers;
        pre_merge_blockers.reserve(tables_to_truncate.size());
        for (const auto & table_id : tables_to_truncate)
        {
            if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, table_context))
            {
                auto lock = table->getActionLock(ActionLocks::PartsMerge);
                if (!lock.expired())
                    pre_merge_blockers.push_back(std::move(lock));
            }
        }

        std::mutex mutex_for_uuids;
        ThreadPoolCallbackRunnerLocal<void> runner(
            getDatabaseCatalogDropTablesThreadPool().get(),
            ThreadName::TRUNCATE_TABLE);

        for (const auto & table_id : tables_to_truncate)
        {
            /// Passing by references here is fine:
            /// query: Outlives runner
            /// table_context: Outlives runner
            /// mutex_for_uuids: Outlives runner
            /// uuids_to_wait: Outlives runner
            runner.enqueueAndKeepTrack([this, table_id, &query, &table_context, &mutex_for_uuids, &uuids_to_wait]()
            {
                // Pause here (for testing) BEFORE the kill check, so `SYSTEM WAIT FAILPOINT ... PAUSE`
                // synchronises the test: the kill flag is set while we are paused, then
                // `SYSTEM DISABLE FAILPOINT` wakes us up and `throwIfKilled` fires deterministically.
                FailPointInjection::pauseFailPoint(FailPoints::truncate_database_tables_pause);

                if (auto query_status = getContext()->getProcessListElementSafe())
                    query_status->throwIfKilled();

                // Create a proper AST for a single-table TRUNCATE query.
                auto sub_query_ptr = make_intrusive<ASTDropQuery>();
                auto & sub_query = sub_query_ptr->as<ASTDropQuery &>();
                sub_query.kind = ASTDropQuery::Kind::Truncate;
                sub_query.if_exists = true;
                sub_query.sync = query.sync;
                // Set the target database and table:
                sub_query.setDatabase(table_id.database_name);
                sub_query.setTable(table_id.table_name);
                // Optionally, add these nodes to sub_query->children if needed:
                sub_query.children.push_back(make_intrusive<ASTIdentifier>(table_id.database_name));
                sub_query.children.push_back(make_intrusive<ASTIdentifier>(table_id.table_name));

                DatabasePtr dummy_db;
                UUID table_uuid = UUIDHelpers::Nil;
                executeToTableImpl(table_context, sub_query, dummy_db, table_uuid);

                if (query.sync)
                {
                    std::lock_guard<std::mutex> lock(mutex_for_uuids);
                    uuids_to_wait.push_back(table_uuid);
                }
            });
        }
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    // only if operation is DETACH
    if (!drop && !truncate && query.sync)
    {
        /// Avoid "some tables are still in use" when sync mode is enabled
        QueryStatusPtr query_status = getContext()->getProcessListElementSafe();
        for (const auto & table_uuid : uuids_to_wait)
            database->waitDetachedTableNotInUse(table_uuid, [&]()
            {
                if (query_status)
                    query_status->throwIfKilled();
            });
    }

    /// Allow tests to pause here: all tables have been processed but the database has not yet
    /// been detached. A concurrent DROP TABLE can add table UUIDs to tables_marked_dropped_ids
    /// while this query's implicit transaction still holds StoragePtrs, reproducing RC2a.
    FailPointInjection::pauseFailPoint(FailPoints::drop_database_before_exclusive_ddl_lock);

    /// Protects from concurrent CREATE TABLE queries
    auto db_guard = DatabaseCatalog::instance().getExclusiveDDLGuardForDatabase(database_name);
    // only if operation is DETACH
    if (!drop && !truncate)
        database->assertCanBeDetached(true);

    /// DETACH or DROP database itself. If TRUNCATE skip dropping/erasing the database.
    if (!truncate)
        DatabaseCatalog::instance().detachDatabase(getContext(), database_name, drop, database->shouldBeEmptyOnDetach());

    return {};
}

void InterpreterDropQuery::extendQueryLogElemImpl(DB::QueryLogElement & elem, const DB::ASTPtr & ast, DB::ContextPtr context_) const
{
    auto & drop = ast->as<ASTDropQuery &>();
    if (drop.database_and_tables)
    {
        auto & list = drop.database_and_tables->as<ASTExpressionList &>();
        for (auto & child : list.children)
        {
            auto identifier = dynamic_pointer_cast<ASTTableIdentifier>(child);
            if (!identifier)
                throw Exception(ErrorCodes::SYNTAX_ERROR, "Unexpected type for list of table names.");

            String query_database = identifier->getDatabaseName();
            String query_table = identifier->getTableName();
            if (!query_database.empty() && query_table.empty())
            {
                elem.query_databases.insert(backQuoteIfNeed(query_database));
            }
            else if (!query_table.empty())
            {
                auto quoted_database = query_database.empty() ? backQuoteIfNeed(context_->getCurrentDatabase())
                                                              : backQuoteIfNeed(query_database);
                elem.query_databases.insert(quoted_database);
                elem.query_tables.insert(quoted_database + "." + backQuoteIfNeed(query_table));
            }
        }
    }
}

AccessRightsElements InterpreterDropQuery::getRequiredAccessForDDLOnCluster() const
{
    AccessRightsElements required_access;
    const auto & drop = current_query_ptr->as<const ASTDropQuery &>();

    if (drop.isTemporary())
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Temporary objects (tables/views) exist only in the current session and cannot be dropped, detached or truncated ON CLUSTER");

    if (!drop.table)
    {
        /// `DROP`, `DETACH` and `TRUNCATE` of a database are all authorized by `DROP DATABASE`,
        /// which is the single privilege `executeToDatabaseImpl` requires for each of them.
        required_access.emplace_back(AccessType::DROP_DATABASE, drop.getDatabase());
    }
    else if (drop.is_dictionary)
    {
        required_access.emplace_back(AccessType::DROP_DICTIONARY, drop.getDatabase(), drop.getTable());
    }
    else if (!drop.isTemporary())
    {
        /// `DROP VIEW` and `DETACH VIEW` are refused by every host unless the object is a view, so `DROP VIEW` is enough,
        /// as in `executeToTableImpl`. Without `VIEW` the object can be either a table or a view, so both are required.
        const AccessFlags drop_storage = drop.is_view ? AccessFlags(AccessType::DROP_VIEW) : (AccessType::DROP_TABLE | AccessType::DROP_VIEW);
        if (drop.kind == ASTDropQuery::Kind::Drop)
            required_access.emplace_back(drop_storage, drop.getDatabase(), drop.getTable());
        else if (drop.kind == ASTDropQuery::Kind::Truncate)
            required_access.emplace_back(AccessType::TRUNCATE, drop.getDatabase(), drop.getTable());
        else if (drop.kind == ASTDropQuery::Kind::Detach)
            required_access.emplace_back(drop_storage, drop.getDatabase(), drop.getTable());
    }

    return required_access;
}

void InterpreterDropQuery::executeDropQuery(ASTDropQuery::Kind kind, ContextPtr current_context,
                                            const StorageID & target_table_id, bool sync, bool ignore_sync_setting, bool need_ddl_guard,
                                            bool propagate_metadata_transaction)
{
    auto & catalog = DatabaseCatalog::instance();
    DDLGuardPtr ddl_guard;
    if (need_ddl_guard)
    {
        /// The caller holds the guard of its own table, which can sort after this one, and `RENAME` takes guards in the
        /// order of names: so the wait is bounded, unless lock timeouts are disabled. The table is dropped only if it
        /// still has the name it is dropped by.
        auto table = catalog.tryGetTable(target_table_id, current_context);
        if (!table)
            return;
        const auto & lock_acquire_timeout = current_context->getSettingsRef()[Setting::lock_acquire_timeout];
        if (lock_acquire_timeout.totalMilliseconds() == 0)
            ddl_guard = catalog.getDDLGuard(target_table_id.database_name, target_table_id.table_name, nullptr);
        else
            ddl_guard = catalog.getDDLGuardForStorage(table, lock_acquire_timeout);
        auto guarded_id = table->getStorageID();
        if (guarded_id.database_name != target_table_id.database_name || guarded_id.table_name != target_table_id.table_name)
            return;
    }
    if (catalog.tryGetTable(target_table_id, current_context))
    {
        /// We create and execute `drop` query for internal table.
        auto drop_query = make_intrusive<ASTDropQuery>();
        drop_query->setDatabase(target_table_id.database_name);
        drop_query->setTable(target_table_id.table_name);
        drop_query->kind = kind;
        drop_query->sync = sync;
        drop_query->if_exists = true;
        /// The DDLGuard for this exact name is already held above, and it is not recursive.
        drop_query->no_ddl_lock = need_ddl_guard;
        /// The table belongs to the table the caller operates on, and the caller has authorized the operation on that one.
        /// A user with only `DROP VIEW` on a materialized view drops it together with its inner table, and no grant on
        /// the inner table is required. So the check of the grant on this one table is skipped.
        drop_query->no_access_check = true;
        ASTPtr ast_drop_query = drop_query;

        /// Everything else is authorized for the caller: the query runs in a copy of the caller's context, and not in
        /// a context without a user, which is allowed everything. This matters when the table forwards the operation
        /// to another table: `TRUNCATE` of an `Alias` table truncates its target and requires the grant on the target.
        auto drop_context = Context::createCopy(current_context);
        /// The caller has already reported that the query started.
        drop_context->setQueryExecutionStartedCallback({});
        /// The owned table is dropped outside of the caller's transaction, as it was when the query ran in a context
        /// without a user: e.g. an inner `ReplicatedMergeTree` table, which does not support transactions, of a
        /// materialized view dropped with `implicit_transaction`.
        drop_context->resetCurrentTransactionOfCopy();

        if (ignore_sync_setting)
            drop_context->setSetting("database_atomic_wait_for_drop_and_detach_synchronously", false);
        drop_context->setDDLOrOnClusterInternal(true);
        if (current_context->getZooKeeperMetadataTransaction())
        {
            /// For Replicated database
            drop_context->setQueryKindReplicatedDatabaseInternal();
            if (!propagate_metadata_transaction)
                drop_context->resetZooKeeperMetadataTransaction();
        }
        InterpreterDropQuery drop_interpreter(ast_drop_query, drop_context);
        drop_interpreter.execute();
    }
}

bool InterpreterDropQuery::supportsTransactions() const
{
    /// Enable only for truncate table with MergeTreeData engine

    auto & drop = query_ptr->as<ASTDropQuery &>();

    return drop.cluster.empty()
            && !drop.isTemporary()
            && drop.kind == ASTDropQuery::Kind::Truncate
            && drop.table;
}

void registerInterpreterDropQuery(InterpreterFactory & factory);
void registerInterpreterDropQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterDropQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterDropQuery", create_fn);
}
}
