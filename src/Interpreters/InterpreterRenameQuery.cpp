#include <Parsers/ASTRenameQuery.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTimeSeries.h>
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
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>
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
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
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
            if (rename.exchange)
            {
                /// `EXCHANGE DATABASES` names two existing databases.
                description.to_database_name = database_catalog.resolveDatabaseNameSpelling(
                    description.to_database_name, identifierPartQuoteFromAST(elem.to.database), getContext());
                writeCanonicalNameBack(elem.to.database, description.to_database_name);
            }
            else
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

    /// Check access against the resolved names, so the check covers the object the query acts on.
    if (!skip_access_check)
    {
        getContext()->checkAccess(getRequiredAccess(rename.database ? RenameType::RenameDatabase : RenameType::RenameTable, descriptions));
        /// A refresh skips it (see `StorageMaterializedView::exchangeTargetTable`), and so do the replays of its rename.
        if (!skip_row_policy_check && !getContext()->getParentTable())
            checkNoRowPolicyForRenamedTables(
                rename, getContext()->getCurrentDatabase(), getContext(), /* tables_are_of_other_hosts = */ false);
    }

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
            if (rename.exchange)
            {
                required_access.emplace_back(AccessType::CREATE_DATABASE | AccessType::INSERT, elem.from_database_name);
                required_access.emplace_back(AccessType::SELECT | AccessType::DROP_DATABASE, elem.to_database_name);
            }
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
