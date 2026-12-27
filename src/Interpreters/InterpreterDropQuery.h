#pragma once

#include <Common/SetWithMemoryTracking.h>
#include <Databases/IDatabase.h>
#include <Interpreters/DDLGuard.h>
#include <Interpreters/IInterpreter.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/IAST_fwd.h>

#include <memory>
#include <unordered_set>

namespace DB
{
class Context;
using DatabaseAndTable = std::pair<DatabasePtr, StoragePtr>;
class AccessRightsElements;
class ASTCreateQuery;

/** Allow to either drop table with all its data (DROP),
  * or remove information about table (just forget) from server (DETACH),
  * or just clear all data in table (TRUNCATE).
  */
class InterpreterDropQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterDropQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_);

    /// Drop table or database.
    BlockIO execute() override;

    /// Runs `kind` on a table owned by another table, such as an inner table of a materialized view.
    ///
    /// The caller has authorized the operation on the owner, so the grant on the owned table itself is not required.
    /// Apart from that, the query runs with the access rights of `current_context`: pass the context of the query
    /// that asked for the operation, so that whatever the owned table does further is authorized for its user.
    ///
    /// A `Replicated` database has one ZooKeeper transaction per query and it can be consumed only once. Set
    /// `propagate_metadata_transaction` to false when one query touches several owned tables: `TRUNCATE` of a `TimeSeries`
    /// table truncates all its inner tables, and the second one would fail. `DDLWorker` commits the transaction after the
    /// query instead.
    static void executeDropQuery(ASTDropQuery::Kind kind, ContextPtr current_context,
                                 const StorageID & target_table_id, bool sync, bool ignore_sync_setting = false, bool need_ddl_guard = false,
                                 bool propagate_metadata_transaction = true);

    [[nodiscard]] bool supportsTransactions() const override;

    void extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr & ast, ContextPtr context_) const override;

    void setInternal(bool internal_)
    {
        internal = internal_;
    }

private:
    [[nodiscard]] AccessRightsElements getRequiredAccessForDDLOnCluster() const;
    ASTPtr query_ptr;
    ASTPtr current_query_ptr;
    /// Is this a step of another statement rather than a DROP the user issued.
    bool internal = false;
    /// Storages whose size check in `executeToDatabaseImpl` consumed `force_drop_table`; a second check would fail without the flag.
    /// Keyed by `resolveStorageProxy`: the database replaces a loaded lazy proxy by its storage.
    SetWithMemoryTracking<std::weak_ptr<IStorage>, std::owner_less<>> tables_with_checked_size;

    BlockIO executeSingleDropQuery(const ASTPtr & drop_query_ptr);
    BlockIO executeToDatabase(const ASTDropQuery & query);
    BlockIO executeToDatabaseImpl(const ASTDropQuery & query, DatabasePtr & database, std::vector<UUID> & uuids_to_wait, DDLGuardPtr & ddl_guard);

    BlockIO executeToTable(ASTDropQuery & query);
    /// `tables_left_to_drop`: for a query on a whole database, the tables it has not dropped yet, including this one.
    BlockIO executeToTableImpl(
        const ContextPtr & context_, ASTDropQuery & query, DatabasePtr & db, UUID & uuid_to_wait,
        const std::unordered_set<String> * tables_left_to_drop = nullptr);
    BlockIO executeToTableFailedToLoad(
        const ContextPtr & context_,
        const ASTDropQuery & query,
        const DatabasePtr & database,
        const ASTCreateQuery & create,
        DatabasePtr & db,
        UUID & uuid_to_wait);

    /// The `ignore_drop_queries_probability` testing knob.
    [[nodiscard]] bool isDropIgnoredRandomly(const ASTDropQuery & query, bool is_drop_or_detach_database) const;

    static void waitForTableToBeActuallyDroppedOrDetached(const ASTDropQuery & query, const DatabasePtr & db, const UUID & uuid_to_wait, ContextPtr context_);

    BlockIO executeToDictionary(const String & database_name, const String & dictionary_name, ASTDropQuery::Kind kind, bool if_exists, bool is_temporary, bool no_ddl_lock);

    BlockIO executeToTemporaryTable(const String & table_name, const ASTDropQuery & query);
};
}
