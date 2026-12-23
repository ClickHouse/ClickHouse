#pragma once

#include <Interpreters/IInterpreter.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>


namespace DB
{

class AccessRightsElements;
class ASTAlterCommand;
class ASTAlterQuery;


/** Allows you add or remove a column in the table.
  * It also allows you to manipulate the partitions of the MergeTree family tables.
  */
class InterpreterAlterQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterAlterQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_);

    BlockIO execute() override;

    /// `row_exists_is_lightweight_marker` is true only when `_row_exists` is the hidden virtual
    /// lightweight-delete marker of the target table (not an ordinary physical column with that name);
    /// it gates the `_row_exists = 0` -> ALTER DELETE shortcut in the UPDATE command. Pass false to fail
    /// closed (e.g. a non-local ON CLUSTER target, or ALTER DATABASE).
    /// `engine` is the engine of the table, empty for `ON CLUSTER`.
    static AccessRightsElements getRequiredAccessForCommand(
        const ASTAlterCommand & command,
        const String & database,
        const String & table,
        bool row_exists_is_lightweight_marker,
        const String & engine = {});

    /// True when `_row_exists` is the hidden virtual lightweight-delete marker of `storage`, i.e. not
    /// an ordinary physical column with that name (as is possible on engines like `Memory`). Null
    /// storage returns false (fail closed). Used to decide whether `_row_exists = 0` is a delete.
    static bool isRowExistsLightweightDeleteMarker(const StoragePtr & storage, const ContextPtr & context_);

    /// The parts of an `UPDATE` that are evaluated over the table: the assigned values, except the
    /// `_row_exists = 0` delete marker, and the `WHERE` condition.
    static ASTs getExpressionsEvaluatedByUpdate(
        const ASTs & assignments, const ASTPtr & predicate, bool row_exists_is_lightweight_marker);

    void extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr & ast, ContextPtr context) const override;

    bool supportsTransactions() const override { return true; }

private:
    AccessRightsElements getRequiredAccess(const StoragePtr & storage) const;

    /// Adds the grants `processSQLSecurityOption` demands for the view's stored SQL security, so replacing the
    /// body of a `DEFINER` or `NONE` view takes the same authority as declaring that security in the first place.
    void addRequiredAccessForModifyQuerySQLSecurity(AccessRightsElements & required_access, const StoragePtr & storage) const;

    /// The expressions that `command` evaluates over the table: the `DEFAULT` / `ALIAS` / `MATERIALIZED` / `TTL`
    /// expressions of a column, the assigned values and the condition of `UPDATE`, the condition of `DELETE`,
    /// and the parts of `MODIFY TTL`. They need `SELECT` on the columns they read.
    static ASTs getExpressionsEvaluatedByCommand(const ASTAlterCommand & command, bool row_exists_is_lightweight_marker);

    BlockIO executeToTable(const ASTAlterQuery & alter);

    BlockIO executeToDatabase(const ASTAlterQuery & alter);

    ASTPtr query_ptr;
};

}
