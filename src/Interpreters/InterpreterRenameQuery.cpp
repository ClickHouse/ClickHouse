#include <Parsers/ASTRenameQuery.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageMaterializedView.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/QueryLog.h>
#include <Access/Common/AccessRightsElement.h>
#include <Common/FailPoint.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool check_table_dependencies;
    extern const SettingsBool check_referential_table_dependencies;
    extern const SettingsNameMatchMode database_and_table_name_matching;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
    extern const int UNFINISHED;
}

namespace FailPoints
{
    extern const char rename_table_pause_after_locks[];
}

InterpreterRenameQuery::InterpreterRenameQuery(const ASTPtr & query_ptr_, ContextPtr context_)
    : WithContext(context_), query_ptr(query_ptr_)
{
}

namespace
{

void writeCanonicalNameBack(const ASTPtr & node, const String & canonical)
{
    auto * identifier = node ? node->as<ASTIdentifier>() : nullptr;
    if (!identifier || canonical.empty())
        return;
    identifier->setShortName(canonical);
    identifier->name_parts.front().quote = IdentifierPartQuote::DoubleQuoted;
}

/// An implicit database taken from the session context is canonical already.
IdentifierPartQuote quoteForDatabaseNode(const ASTPtr & node)
{
    return node ? identifierPartQuoteFromAST(node) : IdentifierPartQuote::DoubleQuoted;
}

/// Under `standard` matching an unquoted new name must not be a case sibling of an existing object, the
/// same as for `CREATE`. The renamed object itself does not count: `RENAME TABLE foo TO FOO` changes its case.
void throwIfCaseSiblingDestination(const RenameDescription & description, const ASTPtr & to_node, bool is_database, ContextPtr context)
{
    if (context->isInternalQuery()
        || context->getSettingsRef()[Setting::database_and_table_name_matching] != NameMatchMode::Standard
        || identifierPartQuoteFromAST(to_node) == IdentifierPartQuote::DoubleQuoted)
        return;

    if (is_database)
    {
        String folded_match = DatabaseCatalog::instance().resolveDatabaseNameSpelling(
            description.to_database_name, IdentifierPartQuote::Unquoted, context);
        if (folded_match != description.to_database_name && folded_match != description.from_database_name)
            throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS,
                "Database cannot be renamed to {}: the name differs only in character case from existing database {}. "
                "Double-quote the new name to rename it anyway",
                backQuoteIfNeed(description.to_database_name), backQuoteIfNeed(folded_match));
        return;
    }

    auto database = DatabaseCatalog::instance().tryGetDatabase(description.to_database_name);
    if (!database)
        return;

    auto is_sibling = [&](const String & name)
    {
        bool is_source = description.to_database_name == description.from_database_name && name == description.from_table_name;
        return name != description.to_table_name && !is_source;
    };

    try
    {
        auto folded = database->resolveTableName({description.to_table_name, IdentifierPartQuote::Unquoted}, context);
        const String * sibling = nullptr;
        if (folded.outcome == FoldedNameIndex::Outcome::Matched && is_sibling(folded.canonical))
            sibling = &folded.canonical;
        else if (folded.outcome == FoldedNameIndex::Outcome::Ambiguous)
        {
            for (const auto & candidate : folded.candidates)
            {
                if (is_sibling(candidate))
                {
                    sibling = &candidate;
                    break;
                }
            }
        }
        if (sibling)
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS,
                "Table cannot be renamed to {}: the name differs only in character case from existing table {}. "
                "Double-quote the new name to rename it anyway",
                backQuoteIfNeed(description.to_table_name), backQuoteIfNeed(*sibling));
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::NOT_IMPLEMENTED)
            throw;
    }
}

/// `throwIfCaseSiblingDestination` checks every new name against the existing objects before any of them is
/// renamed, so also check the new names of one statement against each other, in order: a later unquoted
/// new name must not differ only in character case from an earlier one.
void throwIfCaseSiblingDestinationsInQuery(const ASTRenameQuery & rename, const RenameDescriptions & descriptions, ContextPtr context)
{
    if (rename.exchange || rename.rename_if_cannot_exchange || context->isInternalQuery()
        || context->getSettingsRef()[Setting::database_and_table_name_matching] != NameMatchMode::Standard)
        return;

    const auto & elements = rename.getElements();
    chassert(elements.size() == descriptions.size());
    auto new_name = [&](const RenameDescription & description) -> const String &
    {
        return rename.database ? description.to_database_name : description.to_table_name;
    };

    for (size_t i = 1; i < descriptions.size(); ++i)
    {
        const auto & to_node = rename.database ? elements[i].to.database : elements[i].to.table;
        if (identifierPartQuoteFromAST(to_node) == IdentifierPartQuote::DoubleQuoted)
            continue;

        const auto & current = descriptions[i];
        const String folded_name = foldIdentifierCaseASCII(new_name(current));
        for (size_t j = 0; j < i; ++j)
        {
            const auto & previous = descriptions[j];
            if (!rename.database && previous.to_database_name != current.to_database_name)
                continue;
            if (new_name(previous) == new_name(current) || foldIdentifierCaseASCII(new_name(previous)) != folded_name)
                continue;

            if (rename.database)
                throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS,
                    "Database cannot be renamed to {}: the name differs only in character case from {}, the new name of another "
                    "database in the same query. Double-quote the new name to rename it anyway",
                    backQuoteIfNeed(new_name(current)), backQuoteIfNeed(new_name(previous)));
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS,
                "Table cannot be renamed to {}: the name differs only in character case from {}, the new name of another "
                "table in the same query. Double-quote the new name to rename it anyway",
                backQuoteIfNeed(new_name(current)), backQuoteIfNeed(new_name(previous)));
        }
    }
}

}

BlockIO InterpreterRenameQuery::execute()
{
    const auto & rename = query_ptr->as<const ASTRenameQuery &>();

    String current_database = getContext()->getCurrentDatabase();

    /** In case of error while renaming, it is possible that only part of tables was renamed
      *  or we will be in inconsistent state. (It is worth to be fixed.)
      */

    RenameDescriptions descriptions;
    descriptions.reserve(rename.getElements().size());

    /// Don't allow to drop tables (that we are renaming); don't allow to create tables in places where tables will be renamed.
    TableGuards table_guards;

    auto & database_catalog = DatabaseCatalog::instance();

    for (const auto & elem : rename.getElements())
    {
        descriptions.emplace_back(elem, current_database);
        auto & description = descriptions.back();

        /// Canonicalize references to existing objects and write them back, so access checks,
        /// ON CLUSTER dispatch, DDL guards and the rename agree. A new name stays as written.
        if (rename.database)
        {
            description.from_database_name = database_catalog.resolveDatabaseNameSpelling(
                description.from_database_name, identifierPartQuoteFromAST(elem.from.database), getContext());
            writeCanonicalNameBack(elem.from.database, description.from_database_name);
            throwIfCaseSiblingDestination(description, elem.to.database, /*is_database=*/ true, getContext());
        }
        else
        {
            StorageID from_id{description.from_database_name, description.from_table_name};
            from_id.database_name_quote = quoteForDatabaseNode(elem.from.database);
            from_id.table_name_quote = identifierPartQuoteFromAST(elem.from.table);
            from_id = database_catalog.resolveStorageIDNames(std::move(from_id), getContext());
            description.from_database_name = from_id.database_name;
            description.from_table_name = from_id.table_name;
            writeCanonicalNameBack(elem.from.database, description.from_database_name);
            writeCanonicalNameBack(elem.from.table, description.from_table_name);

            if (rename.exchange || rename.rename_if_cannot_exchange)
            {
                /// An exchange destination is an existing object too: a unique match selects it,
                /// an ambiguous one throws, and an absent one keeps the new name as written.
                StorageID to_id{description.to_database_name, description.to_table_name};
                to_id.database_name_quote = quoteForDatabaseNode(elem.to.database);
                to_id.table_name_quote = identifierPartQuoteFromAST(elem.to.table);
                to_id = database_catalog.resolveStorageIDNames(std::move(to_id), getContext());
                description.to_database_name = to_id.database_name;
                description.to_table_name = to_id.table_name;
                writeCanonicalNameBack(elem.to.database, description.to_database_name);
                writeCanonicalNameBack(elem.to.table, description.to_table_name);
            }
            else
            {
                description.to_database_name = database_catalog.resolveDatabaseNameSpelling(
                    description.to_database_name, quoteForDatabaseNode(elem.to.database), getContext());
                writeCanonicalNameBack(elem.to.database, description.to_database_name);
                throwIfCaseSiblingDestination(description, elem.to.table, /*is_database=*/ false, getContext());
            }
        }

        UniqueTableName from(description.from_database_name, description.from_table_name);
        UniqueTableName to(description.to_database_name, description.to_table_name);

        table_guards[from];
        table_guards[to];
    }

    throwIfCaseSiblingDestinationsInQuery(rename, descriptions, getContext());

    if (!rename.cluster.empty() && !maybeRemoveOnCluster(query_ptr, getContext()))
    {
        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccess(rename.database ? RenameType::RenameDatabase : RenameType::RenameTable);
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    /// Check access against the resolved names, so the check covers the object the query acts on.
    if (!skip_access_check)
        getContext()->checkAccess(getRequiredAccess(rename.database ? RenameType::RenameDatabase : RenameType::RenameTable, descriptions));

    /// Must do it in consistent order.
    for (auto & table_guard : table_guards)
        table_guard.second = database_catalog.getDDLGuard(table_guard.first.database_name, table_guard.first.table_name, nullptr);

    if (rename.database)
        return executeToDatabase(rename, descriptions);
    return executeToTables(rename, descriptions, table_guards);
}

BlockIO InterpreterRenameQuery::executeToTables(const ASTRenameQuery & rename, const RenameDescriptions & descriptions, TableGuards & ddl_guards)
{
    chassert(!rename.rename_if_cannot_exchange || descriptions.size() == 1);
    chassert(!(rename.rename_if_cannot_exchange && rename.exchange));
    auto & database_catalog = DatabaseCatalog::instance();

    /// `DROP`, `DETACH` and `TRUNCATE DATABASE` hold this lock exclusively from listing the tables of the database
    /// until they have dropped them by name, so none of these tables may be renamed or exchanged meanwhile.
    std::vector<std::shared_lock<SharedMutex>> database_locks;
    if (!skip_database_locks)
    {
        std::set<String> database_names;
        for (const auto & elem : descriptions)
            database_names.insert({elem.from_database_name, elem.to_database_name});
        for (const auto & database_name : database_names)
        {
            auto lock = database_catalog.tryGetLockForRestartReplica(database_name);
            if (!lock)
                throw Exception(ErrorCodes::UNFINISHED, "Database {} is being dropped, detached or truncated, cannot rename or exchange its tables",
                    backQuoteIfNeed(database_name));
            database_locks.push_back(std::move(*lock));
        }
    }

    FailPointInjection::pauseFailPoint(FailPoints::rename_table_pause_after_locks);

    for (const auto & elem : descriptions)
    {
        /// With the asynchronous loading of tables, a table is attached only by its load job, so wait
        /// for the source and the destination before the existence checks below, the same way
        /// `tryGetTable` does: otherwise a table that is still loading is treated as nonexistent.
        auto wait_table_started = [&](const String & database_name, const String & table_name)
        {
            if (auto database = database_catalog.tryGetDatabase(database_name))
                database->waitTableStarted(table_name);
        };
        wait_table_started(elem.from_database_name, elem.from_table_name);
        wait_table_started(elem.to_database_name, elem.to_table_name);

        if (elem.if_exists)
        {
            chassert(!rename.exchange);
            if (!database_catalog.isTableExist(StorageID(elem.from_database_name, elem.from_table_name), getContext()))
                continue;
        }

        bool exchange_tables = false;
        if (rename.exchange)
        {
            exchange_tables = true;
        }
        else if (rename.rename_if_cannot_exchange)
        {
            exchange_tables = database_catalog.isTableExist(StorageID(elem.to_database_name, elem.to_table_name), getContext());
            renamed_instead_of_exchange = !exchange_tables;
        }
        else
        {
            exchange_tables = false;
            database_catalog.assertTableDoesntExist(StorageID(elem.to_database_name, elem.to_table_name), getContext());
        }

        StorageMaterializedView::checkTableIsNotIncrementalRefreshSource(StorageID(elem.from_database_name, elem.from_table_name), getContext(), /*is_drop_database*/ false);
        if (exchange_tables)
            StorageMaterializedView::checkTableIsNotIncrementalRefreshSource(StorageID(elem.to_database_name, elem.to_table_name), getContext(), /*is_drop_database*/ false);

        /// Run the caller's pre-swap check while still holding `ddl_guards`. If it
        /// throws, the guards release via RAII, no rename happens, and the caller's
        /// catch path runs. Skip when the destination doesn't exist — there is no
        /// storage to check (this is a plain `RENAME TO new_name`, not an exchange).
        if (pre_swap_check && exchange_tables)
            pre_swap_check(StorageID(elem.to_database_name, elem.to_table_name));

        DatabasePtr database = database_catalog.getDatabase(elem.from_database_name);
        if (database->shouldReplicateQuery(getContext(), query_ptr))
        {
            if (1 < descriptions.size())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Database {} is Replicated, "
                    "it does not support renaming of multiple tables in single query.",
                    elem.from_database_name);

            UniqueTableName from(elem.from_database_name, elem.from_table_name);
            UniqueTableName to(elem.to_database_name, elem.to_table_name);
            ddl_guards[from]->releaseTableLock();
            ddl_guards[to]->releaseTableLock();
            database_locks.clear();
            return database->tryEnqueueReplicatedDDL(query_ptr->clone(), getContext(), {}, std::move(ddl_guards[from]));
        }

        StorageID from_table_id{elem.from_database_name, elem.from_table_name};
        StorageID to_table_id{elem.to_database_name, elem.to_table_name};
        std::vector<StorageID> from_ref_dependencies;
        std::vector<StorageID> from_loading_dependencies;
        std::vector<StorageID> from_mv_dependencies;
        std::vector<StorageID> from_dependent_views;
        std::vector<StorageID> to_ref_dependencies;
        std::vector<StorageID> to_loading_dependencies;
        std::vector<StorageID> to_mv_dependencies;

        if (exchange_tables)
        {
            DatabaseCatalog::instance().checkTablesCanBeExchangedWithNoCyclicDependencies(from_table_id, to_table_id);
            std::tie(from_ref_dependencies, from_loading_dependencies, from_mv_dependencies) = database_catalog.removeDependencies(from_table_id, false, false, false, /*is_mv*/ true);
            std::tie(to_ref_dependencies, to_loading_dependencies, to_mv_dependencies) = database_catalog.removeDependencies(to_table_id, false, false, false, /*is_mv*/ true);
        }
        else
        {
            /// The limit is derived from the receiver's own name, so the destination database
            /// is the one that has to be able to hold the new name.
            DatabasePtr to_database = database_catalog.getDatabase(elem.to_database_name);
            to_database->checkTableNameLength(to_table_id.table_name);

            DatabaseCatalog::instance().checkTableCanBeRenamedWithNoCyclicDependencies(from_table_id, to_table_id);
            bool check_ref_deps = getContext()->getSettingsRef()[Setting::check_referential_table_dependencies];
            bool check_loading_deps = !check_ref_deps && getContext()->getSettingsRef()[Setting::check_table_dependencies];
            std::tie(from_ref_dependencies, from_loading_dependencies, from_mv_dependencies) = database_catalog.removeDependencies(from_table_id, check_ref_deps, check_loading_deps, false, /*is_mv*/ true);
            if (!keep_source_view_dependencies)
                from_dependent_views = database_catalog.takeSourceViewDependencies(from_table_id);
        }
        try
        {
            database->renameTable(
                getContext(),
                elem.from_table_name,
                *database_catalog.getDatabase(elem.to_database_name),
                elem.to_table_name,
                exchange_tables,
                rename.dictionary);

            DatabaseCatalog::instance().addDependencies(to_table_id, from_ref_dependencies, from_loading_dependencies, from_mv_dependencies);
            if (!to_ref_dependencies.empty() || !to_loading_dependencies.empty() || !to_mv_dependencies.empty())
                DatabaseCatalog::instance().addDependencies(from_table_id, to_ref_dependencies, to_loading_dependencies, to_mv_dependencies);

            /// An exchange leaves source-view edges on the names: an `MV`'s `select_table_id` is not rewritten by a rename.
            /// A plain `RENAME` re-keys them (needed for a move across databases, see `01155_rename_move_materialized_view`).
            if (!exchange_tables)
                DatabaseCatalog::instance().addSourceViewDependencies(to_table_id, from_dependent_views);

            NamedCollectionFactory::instance().renameDependencies(from_table_id, to_table_id);
            if (exchange_tables)
                NamedCollectionFactory::instance().renameDependencies(to_table_id, from_table_id);

            /// The name -> storage mapping just changed. Drop the affected names from this query's
            /// per-query storage cache so the query's own subsequent lookups resolve to the current
            /// tables rather than the version pinned before the swap. In particular this lets the
            /// internal DROP in `CREATE OR REPLACE ... POPULATE` target the old table by the
            /// temporary name after the internal EXCHANGE (see #108726). Concurrent queries keep
            /// their own per-query caches and remain isolated from this rename, so a running SELECT
            /// still reads the version it was planned against (see 03915_exchange_tables_race).
            if (getContext()->hasQueryContext())
            {
                auto query_context = getContext()->getQueryContext();
                query_context->dropStorageCacheEntry(from_table_id);
                query_context->dropStorageCacheEntry(to_table_id);
            }
        }
        catch (...)
        {
            /// Restore dependencies if RENAME fails
            DatabaseCatalog::instance().addDependencies(from_table_id, from_ref_dependencies, from_loading_dependencies, from_mv_dependencies);
            DatabaseCatalog::instance().addSourceViewDependencies(from_table_id, from_dependent_views);
            if (!to_ref_dependencies.empty() || !to_loading_dependencies.empty() || !to_mv_dependencies.empty())
                DatabaseCatalog::instance().addDependencies(to_table_id, to_ref_dependencies, to_loading_dependencies, to_mv_dependencies);
            throw;
        }
    }

    return {};
}

BlockIO InterpreterRenameQuery::executeToDatabase(const ASTRenameQuery &, const RenameDescriptions & descriptions)
{
    chassert(descriptions.size() == 1);
    chassert(descriptions.front().from_table_name.empty());
    chassert(descriptions.front().to_table_name.empty());

    const auto & old_name = descriptions.front().from_database_name;
    const auto & new_name = descriptions.back().to_database_name;
    auto & catalog = DatabaseCatalog::instance();

    auto db = descriptions.front().if_exists ? catalog.tryGetDatabase(old_name) : catalog.getDatabase(old_name);

    if (db)
    {
        /// The database-level `DDLGuard` taken above only serializes this query against other
        /// database-level DDL (`CREATE`, `DROP`, `RENAME DATABASE`). Table-level DDL takes the shared
        /// side of `database_ddl_mutex`, so the exclusive side is what excludes a concurrent
        /// `CREATE TABLE` / `ATTACH TABLE`: the rename re-keys every table of the database, and
        /// `renameDatabase` validates and rewrites the exact set of tables it sees under this lock.
        /// The same lock is held by `CREATE DATABASE` and `DROP DATABASE`.
        auto db_guard = catalog.getExclusiveDDLGuardForDatabase(old_name);

        catalog.assertDatabaseDoesntExist(new_name);

        /// Views from the same database are checked too: their stored query keeps the old database name.
        StorageMaterializedView::checkDatabaseHasNoIncrementalRefreshSources(*db, old_name, getContext(), /*is_drop_database*/ false);

        db->renameDatabase(getContext(), new_name);
    }

    return {};
}

AccessRightsElements InterpreterRenameQuery::getRequiredAccess(InterpreterRenameQuery::RenameType type, const RenameDescriptions & descriptions) const
{
    AccessRightsElements required_access;
    const auto & rename = query_ptr->as<const ASTRenameQuery &>();
    for (const auto & elem : descriptions)
    {
        if (type == RenameType::RenameTable)
        {
            required_access.emplace_back(AccessType::SELECT | AccessType::DROP_TABLE, elem.from_database_name, elem.from_table_name);
            required_access.emplace_back(AccessType::CREATE_TABLE | AccessType::INSERT, elem.to_database_name, elem.to_table_name);
            if (rename.exchange)
            {
                required_access.emplace_back(AccessType::CREATE_TABLE | AccessType::INSERT, elem.from_database_name, elem.from_table_name);
                required_access.emplace_back(AccessType::SELECT | AccessType::DROP_TABLE, elem.to_database_name, elem.to_table_name);
            }
        }
        else if (type == RenameType::RenameDatabase)
        {
            required_access.emplace_back(AccessType::SELECT | AccessType::DROP_DATABASE, elem.from_database_name);
            required_access.emplace_back(AccessType::CREATE_DATABASE | AccessType::INSERT, elem.to_database_name);
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type of rename query");
        }
    }
    return required_access;
}

AccessRightsElements InterpreterRenameQuery::getRequiredAccess(InterpreterRenameQuery::RenameType type) const
{
    AccessRightsElements required_access;
    const auto & rename = query_ptr->as<const ASTRenameQuery &>();
    for (const auto & elem : rename.getElements())
    {
        if (type == RenameType::RenameTable)
        {
            required_access.emplace_back(AccessType::SELECT | AccessType::DROP_TABLE, elem.from.getDatabase(), elem.from.getTable());
            required_access.emplace_back(AccessType::CREATE_TABLE | AccessType::INSERT, elem.to.getDatabase(), elem.to.getTable());
            if (rename.exchange)
            {
                required_access.emplace_back(AccessType::CREATE_TABLE | AccessType::INSERT, elem.from.getDatabase(), elem.from.getTable());
                required_access.emplace_back(AccessType::SELECT | AccessType::DROP_TABLE, elem.to.getDatabase(), elem.to.getTable());
            }
        }
        else if (type == RenameType::RenameDatabase)
        {
            required_access.emplace_back(AccessType::SELECT | AccessType::DROP_DATABASE, elem.from.getDatabase());
            required_access.emplace_back(AccessType::CREATE_DATABASE | AccessType::INSERT, elem.to.getDatabase());
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type of rename query");
        }
    }
    return required_access;
}

void InterpreterRenameQuery::extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr & ast, ContextPtr) const
{
    const auto & rename = ast->as<const ASTRenameQuery &>();
    for (const auto & element : rename.getElements())
    {
        {
            String database = backQuoteIfNeed(!element.from.database ? getContext()->getCurrentDatabase() : element.from.getDatabase());
            elem.query_databases.insert(database);
            elem.query_tables.insert(database + "." + backQuoteIfNeed(element.from.getTable()));
        }
        {
            String database = backQuoteIfNeed(!element.to.database ? getContext()->getCurrentDatabase() : element.to.getDatabase());
            elem.query_databases.insert(database);
            elem.query_tables.insert(database + "." + backQuoteIfNeed(element.to.getTable()));
        }
    }
}

void registerInterpreterRenameQuery(InterpreterFactory & factory);
void registerInterpreterRenameQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterRenameQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterRenameQuery", create_fn);
}

}
