#include <Backups/BackupUtils.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DDLRenamingVisitor.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/QueryLog.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/AccessControl.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/RowPolicy.h>
#include <Common/FailPoint.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/logger_useful.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>

#include <algorithm>
#include <map>
#include <set>


namespace DB
{
namespace Setting
{
    extern const SettingsBool check_table_dependencies;
    extern const SettingsBool check_referential_table_dependencies;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_query_size;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_IS_TOO_LARGE;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNFINISHED;
    extern const int TABLE_UUID_MISMATCH;
}

namespace FailPoints
{
    extern const char rename_table_pause_after_locks[];
}

namespace
{

/// The inner tables of a materialized view or of a `TimeSeries` table, where it keeps its rows.
VectorWithMemoryTracking<StorageID> getInnerTables(const IStorage & table, const ContextPtr & context)
{
    VectorWithMemoryTracking<StorageID> inner_tables;

    if (const auto * view = table.as<StorageMaterializedView>())
    {
        if (view->hasInnerTable())
            inner_tables.push_back(view->getTargetTableId());
    }
    else if (const auto * time_series = table.as<StorageTimeSeries>())
    {
        for (auto target_kind : StorageTimeSeries::getTargetKinds())
        {
            if (!time_series->isInnerTable(target_kind))
                continue;
            if (auto inner_table_id = time_series->tryGetTargetTableID(target_kind, context))
                inner_tables.push_back(std::move(inner_table_id));
        }
    }

    return inner_tables;
}

/// The inner tables that the server renames along with a table: those whose names are made of the name of the table
/// and not of its UUID. That is if the table has no UUID (a database without UUIDs), or if it moves to another database
/// (see `StorageMaterializedView::renameInMemory`, `StorageTimeSeries::renameInMemory`).
///
/// An inner table is renamed by the same code, so its own inner tables are renamed in turn: the inner table of
/// a materialized view with `ENGINE = TimeSeries` is a `TimeSeries` table, which keeps its rows in inner tables as well.
/// So the inner tables of every level are collected.
VectorWithMemoryTracking<StorageID> getInnerTablesRenamedAlong(const StoragePtr & table, bool stays_in_database, const ContextPtr & context)
{
    VectorWithMemoryTracking<StorageID> inner_tables;
    VectorWithMemoryTracking<StoragePtr> tables_to_visit{table};

    while (!tables_to_visit.empty())
    {
        const auto current_table = std::move(tables_to_visit.back());
        tables_to_visit.pop_back();

        /// The names of the inner tables are made of the UUID of the table, which it keeps.
        if (stays_in_database && current_table->getStorageID().hasUUID())
            continue;

        for (auto & inner_table_id : getInnerTables(*current_table, context))
        {
            if (auto inner_table = DatabaseCatalog::instance().tryGetTable(inner_table_id, context))
                tables_to_visit.push_back(std::move(inner_table));
            inner_tables.push_back(std::move(inner_table_id));
        }
    }

    return inner_tables;
}

/// Whether a table with the name `name` can be an inner table, of any level, that is renamed along with a table
/// with the name `table_name`. This is for a table that this server does not see, so it is told by the names alone.
///
/// The name of an inner table of a table without a UUID is made of the name of the table: `.inner.<name>` for
/// a materialized view and `.inner.<kind>.<name>` for a `TimeSeries` table, and the inner tables of an inner table
/// are named the same way over its name. So every such name starts with `.inner.` and ends with the name of the table
/// after a dot. (The inner table of a view with the name `x.<name>` matches as well: the names do not tell them apart.)
///
/// The name of an inner table of a table with a UUID is made of the UUID, which is not known for a table of another
/// host. Such an inner table keeps its name while the table stays in its database, and is renamed along only if
/// the table moves to another database.
bool canBeInnerTableRenamedAlong(std::string_view name, std::string_view table_name, bool stays_in_database)
{
    if (name.starts_with(".inner_id."))
        return !stays_in_database;

    static constexpr std::string_view prefix = ".inner.";
    return name.starts_with(prefix)
        && name.size() >= prefix.size() + table_name.size()
        && name.ends_with(table_name)
        && name[name.size() - table_name.size() - 1] == '.';
}

/// A row policy belongs to the name of a table. A table that gets another name is left without the row policies of
/// the old name, so a user for whom a row policy restricts the rows of a table would read all of them after renaming
/// the table. So such a user is not allowed to rename the table.
///
/// A user who is allowed to alter the row policies of the table is not held by them: such a user can lift every one
/// of them, so the rename gives nothing that the user could not take. This is also how a table whose row policies
/// are for other users is renamed with `throw_on_unmatched_row_policies`, which refuses to tell the filter of a user
/// that no row policy of the table is for. The row policies of a table are the ones for its name and the ones for
/// all the tables of its database (`ON db.*`), and the grant for the name of the table is not a grant for the latter.
///
/// The inner tables of a materialized view and of a `TimeSeries` table are renamed along with it, by the server itself,
/// if their names are made of its name and not of its UUID (see `getInnerTablesRenamedAlong`). The row policies of
/// the inner tables stay with the old names too, so they are checked along with the table.
///
/// `tables_are_of_other_hosts` is for the initiator of an `ON CLUSTER` query whose hosts run it without the user,
/// and so without this check: what the hosts have under the names of the query is not known here.
void checkNoRowPolicyForRenamedTables(
    const ASTRenameQuery & rename, const String & default_database, const ContextPtr & context, bool tables_are_of_other_hosts)
{
    /// Row policies are for the rows of tables. `RENAME DICTIONARY` and `EXCHANGE DICTIONARIES` rename only
    /// dictionaries: for a table they are refused, see `DatabaseAtomic::renameTable` and `DatabaseOnDisk::renameTable`.
    if (rename.dictionary)
        return;

    const auto access = context->getAccess();

    /// Whether the database has a row policy for all its tables (`ON db.*`).
    const auto has_row_policy_for_all_tables = [&](const String & database_name)
    {
        const auto & access_control = context->getAccessControl();
        for (const auto & id : access_control.findAll<RowPolicy>())
        {
            auto policy = access_control.tryRead<RowPolicy>(id);
            if (policy && policy->isForDatabase() && policy->getDatabase() == database_name)
                return true;
        }
        return false;
    };

    /// Whether the user is allowed to alter every row policy that applies to the table.
    const auto may_alter_row_policies = [&](const String & database_name, const String & table_name)
    {
        const bool may_alter_policies_for_all_tables = access->isGranted(AccessType::ALTER_ROW_POLICY, database_name);
        if (table_name == RowPolicyName::ANY_TABLE_MARK)
            return may_alter_policies_for_all_tables;

        /// The grant for the database may be without this table (a partial revoke), so the table is asked about as well.
        return access->isGranted(AccessType::ALTER_ROW_POLICY, database_name, table_name)
            && (may_alter_policies_for_all_tables || !has_row_policy_for_all_tables(database_name));
    };

    const auto check = [&](const String & database_name, const String & table_name)
    {
        if (may_alter_row_policies(database_name, table_name))
            return;

        auto row_policy_filter = context->getRowPolicyFilter(database_name, table_name, RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot rename {} because a row policy applies to it. "
                "A row policy belongs to the name of the table, so the rows of the renamed table would not be filtered",
                table_name == RowPolicyName::ANY_TABLE_MARK
                    ? fmt::format("the tables of database {}", backQuoteIfNeed(database_name))
                    : fmt::format("table {}.{}", backQuoteIfNeed(database_name), backQuoteIfNeed(table_name)));
    };

    const auto check_with_inner_tables = [&](const String & database_name, const String & table_name, bool stays_in_database)
    {
        check(database_name, table_name);

        StoragePtr table;
        if (!tables_are_of_other_hosts)
        {
            const auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);

            /// A database of another system has no inner tables, and looking for a table there is a request to that system.
            if (database && database->isExternal())
                return;

            if (database)
                table = database->tryGetTable(table_name, context);
        }

        if (!table)
        {
            /// The hosts of an `ON CLUSTER` query rename what they have under this name, which may be not what
            /// the initiator has: a table of another kind, or a table where the initiator has none. So the initiator
            /// cannot tell which inner tables are renamed along, and every row policy of the database for a name
            /// that an inner table of this table can have counts. The same if this server has no such table for
            /// its own query (the query fails then).
            const auto & access_control = context->getAccessControl();
            for (const auto & id : access_control.findAll<RowPolicy>())
            {
                auto policy = access_control.tryRead<RowPolicy>(id);
                if (!policy || policy->getDatabase() != database_name)
                    continue;
                const String & policy_table_name = policy->getTableName();
                if (canBeInnerTableRenamedAlong(policy_table_name, table_name, stays_in_database))
                    check(database_name, policy_table_name);
            }
            return;
        }

        for (const auto & inner_table_id : getInnerTablesRenamedAlong(table, stays_in_database, context))
            check(inner_table_id.database_name, inner_table_id.table_name);
    };

    for (const auto & elem : rename.getElements())
    {
        if (rename.database)
        {
            /// All the tables of the database get other names. The names to check are taken from the row policies,
            /// not from the tables: the initiator of an `ON CLUSTER` query may have no such database.
            /// `EXCHANGE DATABASES` gives other names to the tables of both databases.
            Strings database_names{elem.from.getDatabase()};
            if (rename.exchange)
                database_names.push_back(elem.to.getDatabase());

            const auto & access_control = context->getAccessControl();
            for (const auto & id : access_control.findAll<RowPolicy>())
            {
                auto policy = access_control.tryRead<RowPolicy>(id);
                if (policy && std::ranges::contains(database_names, policy->getDatabase()))
                    check(policy->getDatabase(), policy->getTableName());
            }
            continue;
        }

        const String from_database_name = elem.from.database ? elem.from.getDatabase() : default_database;
        const String to_database_name = elem.to.database ? elem.to.getDatabase() : default_database;
        const bool stays_in_database = from_database_name == to_database_name;

        check_with_inner_tables(from_database_name, elem.from.getTable(), stays_in_database);
        /// The two tables get the names of each other.
        if (rename.exchange)
            check_with_inner_tables(to_database_name, elem.to.getTable(), stays_in_database);
    }
}

std::vector<StoragePtr> getAttachedInnerTables(const IStorage & table, const ContextPtr & context)
{
    std::vector<StoragePtr> res;
    for (const auto & inner_table_id : getInnerTables(table, context))
        if (auto inner_table = DatabaseCatalog::instance().tryGetTable(inner_table_id, context))
            res.push_back(std::move(inner_table));
    return res;
}

/// `definition` with the query `table` runs. Loading qualifies table names that the stored query can leave without a database.
ASTPtr withLoadedQuery(ASTPtr definition, const IStorage & table, const ContextPtr & context)
{
    auto metadata = table.getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true);
    const auto & query = metadata->getSelectQuery();
    /// A view that is not materialized keeps only `inner_query`.
    auto & create = definition->as<ASTCreateQuery &>();
    if (const auto & select = query.select_query ? query.select_query : query.inner_query; create.select && select)
        create.set(create.select, select->clone());
    return definition;
}

/// A stored definition is parsed without limits: a session with higher parser limits than the server's can create one.
ContextPtr withoutParserLimits(const ContextPtr & context)
{
    auto res = Context::createCopy(context);
    res->setSetting("max_parser_depth", UInt64(0));
    res->setSetting("max_parser_backtracks", UInt64(0));
    return res;
}

/// Temporary views belong to their sessions and keep their definitions.
Databases getDatabasesWithViewsToRename()
{
    auto databases = DatabaseCatalog::instance().getDatabases({.with_datalake_catalogs = false, .with_remote_databases = false});
    databases.erase(DatabaseCatalog::TEMPORARY_DATABASE);
    return databases;
}

/// Rewrites the definitions of the views and TimeSeries tables of all databases that refer to tables of a renamed
/// database by its name. Every refusal happens in `prepare`, before anything is changed.
class ViewDefinitionsRenaming
{
public:
    ViewDefinitionsRenaming(String old_database_name_, String new_database_name_, const ContextPtr & context_)
        : old_database_name(std::move(old_database_name_)), new_database_name(std::move(new_database_name_)), context(withoutParserLimits(context_))
    {
    }

    /// Takes the locks and stages the new definitions. Called before the database is renamed,
    /// with the old database name held by `getExclusiveDDLGuardForDatabase`.
    void prepare();

    /// Publishes the new definitions in memory, then persists them. Called after the database is renamed.
    void commit();

private:
    struct View
    {
        DatabasePtr owner;
        /// The name before the rename.
        QualifiedTableName name;
        StoragePtr table;
        ASTPtr definition;
    };

    /// Returns the renamed copy of `definition`, or null if the rename does not change it.
    ASTPtr rename(const ASTPtr & definition, const QualifiedTableName & name, std::set<QualifiedTableName> * tables_to_check) const;

    /// Both return null if the table is gone.
    [[nodiscard]] ASTPtr readDefinition(const IDatabase & database, const String & metadata_path) const;
    [[nodiscard]] ASTPtr tryGetDefinition(const IDatabase & database, const String & table_name) const;

    std::vector<View> scan(std::set<QualifiedTableName> & tables_to_check) const;
    void checkDetachedTables() const;
    void stage();

    const String old_database_name;
    const String new_database_name;
    const ContextPtr context;

    std::unique_lock<SharedMutex> new_database_guard;
    std::map<QualifiedTableName, DDLGuardPtr> table_guards;
    std::vector<IStorage::AlterLockHolder> alter_locks;
    std::vector<View> views;
};

ASTPtr ViewDefinitionsRenaming::rename(
    const ASTPtr & definition, const QualifiedTableName & name, std::set<QualifiedTableName> * tables_to_check) const
{
    auto renamed = definition->clone();
    DatabaseRenamingInViewDefinition renaming(renamed, old_database_name, new_database_name, name);
    renaming.apply(context->getGlobalContext());
    renaming.checkTableFunctions();
    if (getObjectDefinitionFromCreateQuery(renamed) == getObjectDefinitionFromCreateQuery(definition))
        return nullptr;
    if (tables_to_check)
    {
        auto tables = renaming.getTablesToCheck();
        tables_to_check->insert(tables.begin(), tables.end());
    }
    return renamed;
}

ASTPtr ViewDefinitionsRenaming::readDefinition(const IDatabase & database, const String & metadata_path) const
{
    auto disk = database.getDisk();
    try
    {
        return DatabaseOnDisk::parseQueryFromMetadata(
            getLogger("InterpreterRenameQuery"), context, disk, metadata_path, /*throw_on_error=*/ false);
    }
    catch (const Exception & e)
    {
        /// A concurrent RENAME or DROP of the table removes its metadata file.
        if (!disk->existsFile(metadata_path))
            return nullptr;
        /// The user may have no right to know that the table exists.
        throw Exception(e.code(), "Cannot rename database {} to {}, because the definition of a table cannot be read",
            backQuoteIfNeed(old_database_name), backQuoteIfNeed(new_database_name));
    }
}

ASTPtr ViewDefinitionsRenaming::tryGetDefinition(const IDatabase & database, const String & table_name) const
{
    if (auto definition = database.tryGetCreateTableQuery(table_name, context))
        return definition;
    /// The database gives no definition that exceeds the parser limits of the server.
    auto metadata_path = database.getObjectMetadataPath(table_name);
    return metadata_path.empty() ? nullptr : readDefinition(database, metadata_path);
}

std::vector<ViewDefinitionsRenaming::View> ViewDefinitionsRenaming::scan(std::set<QualifiedTableName> & tables_to_check) const
{
    std::vector<View> res;
    for (const auto & [database_name, database] : getDatabasesWithViewsToRename())
    {
        for (auto it = database->getTablesIterator(context); it->isValid(); it->next())
        {
            const auto & table = it->table();
            if (!table || !(table->isView() || table->getName() == "TimeSeries"))
                continue;

            QualifiedTableName name{database_name, it->name()};
            auto definition = tryGetDefinition(*database, name.table);
            if (definition && rename(withLoadedQuery(definition, *table, context), name, &tables_to_check))
                res.push_back({database, name, table, nullptr});
        }
    }
    return res;
}

void ViewDefinitionsRenaming::checkDetachedTables() const
{
    auto & catalog = DatabaseCatalog::instance();
    const auto timeout = std::chrono::milliseconds(context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds());
    for (const auto & [database_name, database] : getDatabasesWithViewsToRename())
    {
        DatabaseDetachedTablesSnapshotIteratorPtr it;
        try
        {
            it = database->getDetachedTablesIterator(context, {}, false);
        }
        catch (const Exception & e)
        {
            /// The engine has no detached tables.
            if (e.code() == ErrorCodes::NOT_IMPLEMENTED)
                continue;
            throw;
        }
        for (; it->isValid(); it->next())
        {
            /// ATTACH rewrites the metadata of a detached table under its DDL guard.
            DDLGuardPtr guard;
            if (database_name != old_database_name && database_name != new_database_name)
            {
                guard = catalog.tryGetDDLGuard(database_name, it->table(), nullptr, timeout);
                /// The database is being dropped, detached or renamed.
                if (guard->databaseLockBusy())
                    break;
                /// The user may have no right to know that the table exists.
                if (!guard->ownsTableLock())
                    throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                        "Cannot rename database {} to {}, because another DDL query holds a detached table, lock_acquire_timeout is {} ms",
                        backQuoteIfNeed(old_database_name), backQuoteIfNeed(new_database_name), timeout.count());
            }

            const auto metadata_path = it->metadataPath();
            auto definition = metadata_path.empty() ? database->tryGetCreateTableQuery(it->table(), context)
                                                    : readDefinition(*database, metadata_path);
            if (!definition)
                continue;

            const auto & create = definition->as<ASTCreateQuery &>();
            if ((create.isView() || create.is_time_series_table || BackupUtils::isInnerTable(database_name, it->table()))
                && rename(definition, {database_name, it->table()}, nullptr))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot rename database {} to {}, because the detached table {}.{} refers to it. Attach or drop it before renaming",
                    backQuoteIfNeed(old_database_name), backQuoteIfNeed(new_database_name), backQuoteIfNeed(database_name), backQuoteIfNeed(it->table()));
        }
    }
}

void ViewDefinitionsRenaming::prepare()
{
    auto & catalog = DatabaseCatalog::instance();
    const auto & settings = context->getSettingsRef();

    /// Guards are keyed by name, so the new name is guarded until the end too.
    new_database_guard = catalog.getExclusiveDDLGuardForDatabase(new_database_name);

    checkDetachedTables();

    /// The tables of other databases are guarded one by one, so scan again until no new table is found.
    while (true)
    {
        std::set<QualifiedTableName> tables_to_check;
        views = scan(tables_to_check);

        bool guarded_new_table = false;
        auto guard = [&](const StoragePtr & table)
        {
            auto name = table->getStorageID().getQualifiedName();
            if (name.database == old_database_name || table_guards.contains(name))
                return;
            const Poco::Timespan & timeout = settings[Setting::lock_acquire_timeout];
            auto table_guard = catalog.tryGetDDLGuardForStorage(table, timeout);
            /// The user may have no right to know which tables a view uses.
            if (!table_guard)
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                    "Cannot rename database {} to {}, because another DDL query holds a view that refers to it or a table of such a view, "
                    "lock_acquire_timeout is {} ms",
                    backQuoteIfNeed(old_database_name), backQuoteIfNeed(new_database_name), timeout.totalMilliseconds());
            table_guards.emplace(name, std::move(table_guard));
            guarded_new_table = true;
        };

        for (const auto & view : views)
        {
            guard(view.table);
            for (const auto & inner_table : getAttachedInnerTables(*view.table, context))
                guard(inner_table);
        }
        for (const auto & name : tables_to_check)
            if (auto table = catalog.tryGetTable(StorageID{name.database, name.table}, context))
                guard(table);

        if (!guarded_new_table)
            break;
    }

    checkDetachedTables();

    std::sort(views.begin(), views.end(), [](const View & lhs, const View & rhs) { return lhs.name < rhs.name; });
    for (const auto & view : views)
        alter_locks.push_back(view.table->lockForAlter(settings[Setting::lock_acquire_timeout]));

    stage();
}

void ViewDefinitionsRenaming::stage()
{
    std::vector<View> staged;
    for (auto & view : views)
    {
        /// Read again: the scan may have read it before it was guarded.
        auto stored = tryGetDefinition(*view.owner, view.name.table);
        if (!stored)
            continue;
        auto definition = withLoadedQuery(stored->clone(), *view.table, context);
        view.definition = rename(definition, view.name, nullptr);
        if (!view.definition)
            continue;

        if (const auto * time_series = typeid_cast<const StorageTimeSeries *>(view.table.get()))
            checkTimeSeriesVersionIsSupported(*time_series);

        auto metadata = view.table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true);
        DatabaseRenamingInViewDefinition(definition->clone(), old_database_name, new_database_name, view.name)
            .check(metadata->getColumns(), context);

        size_t max_query_size = context->getSettingsRef()[Setting::max_query_size];
        auto renamed_stored = rename(stored, view.name, nullptr);
        size_t statement_size = getObjectDefinitionFromCreateQuery(renamed_stored ? renamed_stored : stored).size();
        if (max_query_size && statement_size > max_query_size)
            throw Exception(ErrorCodes::QUERY_IS_TOO_LARGE,
                "Cannot rename database {} to {}, because the definition of {} would exceed max_query_size ({} > {})",
                backQuoteIfNeed(old_database_name), backQuoteIfNeed(new_database_name), view.name.getFullName(), statement_size, max_query_size);

        if (!view.owner->canAlterTableDefinition())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot rename database {} to {}, because {} refers to it and database engine {} cannot rewrite its definition. "
                "Drop it or rewrite it before renaming",
                backQuoteIfNeed(old_database_name), backQuoteIfNeed(new_database_name), view.name.getFullName(), view.owner->getEngineName());

        for (const auto & inner_table : getAttachedInnerTables(*view.table, context))
        {
            auto inner_table_name = inner_table->getStorageID().table_name;
            auto inner_definition = tryGetDefinition(*view.owner, inner_table_name);
            if (inner_definition && rename(inner_definition, {view.name.database, inner_table_name}, nullptr))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot rename database {} to {}, because the inner table {} of {} refers to it. Drop or rewrite it before renaming",
                    backQuoteIfNeed(old_database_name), backQuoteIfNeed(new_database_name), backQuoteIfNeed(inner_table_name),
                    view.name.getFullName());
        }

        staged.push_back(view);
    }
    views = std::move(staged);
}

void ViewDefinitionsRenaming::commit()
{
    for (const auto & view : views)
        view.table->updateReferencedTables(view.definition->as<ASTCreateQuery &>(), context);

    for (const auto & view : views)
    {
        auto modifier = [&](const ASTPtr & create_query)
        {
            DatabaseRenamingInViewDefinition(create_query, old_database_name, new_database_name, view.name).apply(context->getGlobalContext());
        };
        /// The dependencies of the definition are resolved against the database of the view, not the current one.
        auto view_context = Context::createCopy(context);
        view_context->setCurrentDatabase(view.owner->getDatabaseName());
        view.owner->alterTableDefinition(view_context, view.table->getStorageID(), modifier, view.definition);
    }
}

}

InterpreterRenameQuery::InterpreterRenameQuery(const ASTPtr & query_ptr_, ContextPtr context_)
    : WithContext(context_), query_ptr(query_ptr_)
{
}


BlockIO InterpreterRenameQuery::execute()
{
    const auto & rename = query_ptr->as<const ASTRenameQuery &>();

    if (!rename.cluster.empty() && !maybeRemoveOnCluster(query_ptr, getContext()))
    {
        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccess(rename.database ? RenameType::RenameDatabase : RenameType::RenameTable);
        /// The hosts run the entry without the user, so the row policies are checked here before the entry is enqueued.
        /// If the hosts run it as the user (`hosts_do_not_check` is false), every host repeats the check for its own tables.
        params.additional_access_check = [this, query = query_ptr, context = getContext()](const String & default_database, bool hosts_do_not_check)
        {
            if (!query->as<const ASTRenameQuery &>().database)
                context->checkAccess(getRequiredAccessForDictionaries(default_database, /* assume_dictionary_if_missing = */ hosts_do_not_check));
            checkNoRowPolicyForRenamedTables(
                query->as<const ASTRenameQuery &>(), default_database, context, /* tables_are_of_other_hosts = */ hosts_do_not_check);
        };
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    if (!skip_access_check)
    {
        getContext()->checkAccess(getRequiredAccess(rename.database ? RenameType::RenameDatabase : RenameType::RenameTable));
        /// A refresh skips it (see `StorageMaterializedView::exchangeTargetTable`), and so do the replays of its rename.
        if (!skip_row_policy_check && !getContext()->getParentTable())
            checkNoRowPolicyForRenamedTables(
                rename, getContext()->getCurrentDatabase(), getContext(), /* tables_are_of_other_hosts = */ false);
    }

    String current_database = getContext()->getCurrentDatabase();

    /** In case of error while renaming, it is possible that only part of tables was renamed
      *  or we will be in inconsistent state. (It is worth to be fixed.)
      */

    RenameDescriptions descriptions;
    descriptions.reserve(rename.getElements().size());

    /// Don't allow to drop tables (that we are renaming); don't allow to create tables in places where tables will be renamed.
    TableGuards table_guards;

    for (const auto & elem : rename.getElements())
    {
        descriptions.emplace_back(elem, current_database);
        const auto & description = descriptions.back();

        UniqueTableName from(description.from_database_name, description.from_table_name);
        UniqueTableName to(description.to_database_name, description.to_table_name);

        table_guards[from];
        table_guards[to];
    }

    auto & database_catalog = DatabaseCatalog::instance();

    /// Must do it in consistent order.
    for (auto & table_guard : table_guards)
        table_guard.second = database_catalog.getDDLGuard(table_guard.first.database_name, table_guard.first.table_name, nullptr);

    /// Under the guards, so that no other query changes what the names hold before the rename.
    if (!skip_access_check && !rename.database)
        getContext()->checkAccess(getRequiredAccessForDictionaries(current_database, /*assume_dictionary_if_missing=*/ false));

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
            return database->tryEnqueueReplicatedDDL(query_ptr->clone(), getContext(), {.run_as_submitting_user = true}, std::move(ddl_guards[from]));
        }

        /// Moves only a table created on behalf of the same parent; a replaying replica may have lost `parent_table_uuid` in a restart.
        if (auto parent_table = getContext()->getParentTable(); parent_table && !isSecondaryDDLReplay(getContext()))
        {
            auto table = database->tryGetTable(elem.from_table_name, getContext());
            if (table && (*parent_table == UUIDHelpers::Nil || table->parent_table_uuid != *parent_table))
                throw Exception(ErrorCodes::TABLE_UUID_MISMATCH, "Table {}.{} was not created on behalf of the table with UUID {}",
                    backQuoteIfNeed(elem.from_database_name), backQuoteIfNeed(elem.from_table_name), *parent_table);
        }
        else if (!parent_table)
        {
            /// A table moved by anyone else stops being a table created on behalf of its parent, so it cannot be moved back in its place.
            if (auto table = database->tryGetTable(elem.from_table_name, getContext()))
                table->parent_table_uuid = UUIDHelpers::Nil;
            if (auto table = database_catalog.getDatabase(elem.to_database_name)->tryGetTable(elem.to_table_name, getContext()))
                table->parent_table_uuid = UUIDHelpers::Nil;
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

BlockIO InterpreterRenameQuery::executeToDatabase(const ASTRenameQuery & rename, const RenameDescriptions & descriptions)
{
    chassert(descriptions.size() == 1);
    chassert(descriptions.front().from_table_name.empty());
    chassert(descriptions.front().to_table_name.empty());

    const auto & old_name = descriptions.front().from_database_name;
    const auto & new_name = descriptions.back().to_database_name;
    auto & catalog = DatabaseCatalog::instance();

    if (rename.exchange)
    {
        if (old_name == new_name)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot exchange database {} with itself", backQuoteIfNeed(old_name));

        auto db = catalog.getDatabase(old_name);
        auto other_db = catalog.getDatabase(new_name);

        /// Excludes table-level DDL in both databases.
        auto db_guards = catalog.getExclusiveDDLGuardsForDatabases(old_name, new_name);

        StorageMaterializedView::checkDatabaseHasNoIncrementalRefreshSources(*db, old_name, getContext(), /*is_drop_database*/ false);
        StorageMaterializedView::checkDatabaseHasNoIncrementalRefreshSources(*other_db, new_name, getContext(), /*is_drop_database*/ false);

        db->exchangeDatabase(getContext(), *other_db);
        return {};
    }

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

        /// Views from the same database are checked too.
        StorageMaterializedView::checkDatabaseHasNoIncrementalRefreshSources(*db, old_name, getContext(), /*is_drop_database*/ false);

        ViewDefinitionsRenaming view_definitions(old_name, new_name, getContext());
        view_definitions.prepare();
        catalog.assertDatabaseDoesntExist(new_name);
        db->renameDatabase(getContext(), new_name);
        view_definitions.commit();
    }

    return {};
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
            if (rename.exchange)
            {
                required_access.emplace_back(AccessType::CREATE_DATABASE | AccessType::INSERT, elem.from.getDatabase());
                required_access.emplace_back(AccessType::SELECT | AccessType::DROP_DATABASE, elem.to.getDatabase());
            }
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type of rename query");
        }
    }
    return required_access;
}

AccessRightsElements InterpreterRenameQuery::getRequiredAccessForDictionaries(const String & default_database, bool assume_dictionary_if_missing) const
{
    AccessRightsElements required_access;
    const auto & rename = query_ptr->as<const ASTRenameQuery &>();

    /// The table privileges imply the view ones but not the dictionary ones, and `RENAME TABLE` moves a dictionary too.
    std::map<UniqueTableName, std::optional<bool>> moved;
    auto may_be_dictionary = [&](const UniqueTableName & name) -> std::optional<bool>
    {
        if (auto it = moved.find(name); it != moved.end())
            return it->second;
        auto database = DatabaseCatalog::instance().tryGetDatabase(name.database_name);
        auto table = database ? database->tryGetTable(name.table_name, getContext()) : nullptr;
        if (!table)
            return std::nullopt;
        return table->isDictionary();
    };

    for (const auto & elem : rename.getElements())
    {
        RenameDescription description(elem, default_database);
        UniqueTableName from(description.from_database_name, description.from_table_name);
        UniqueTableName to(description.to_database_name, description.to_table_name);

        /// Nothing moves: an exchange of a name with itself is a no-op, a rename of it fails.
        if (!(from < to) && !(to < from))
            continue;

        auto from_kind = may_be_dictionary(from);
        if (!from_kind && !assume_dictionary_if_missing)
            continue; /// Nothing moves: `IF EXISTS` skips the element, otherwise the rename fails on it.

        bool from_is_dictionary = from_kind.value_or(true);
        std::optional<bool> to_kind;
        if (rename.exchange)
            to_kind = may_be_dictionary(to).value_or(assume_dictionary_if_missing);

        if (from_is_dictionary)
        {
            required_access.emplace_back(AccessType::DROP_DICTIONARY, from.database_name, from.table_name);
            required_access.emplace_back(AccessType::CREATE_DICTIONARY, to.database_name, to.table_name);
        }
        if (to_kind.value_or(false))
        {
            required_access.emplace_back(AccessType::DROP_DICTIONARY, to.database_name, to.table_name);
            required_access.emplace_back(AccessType::CREATE_DICTIONARY, from.database_name, from.table_name);
        }
        moved[to] = from_is_dictionary;
        moved[from] = to_kind; /// nullopt after a rename: the name is empty now.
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
