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

    /// `engine` is the engine of the table, empty for `ON CLUSTER`.
    static AccessRightsElements getRequiredAccessForCommand(
        const ASTAlterCommand & command, const String & database, const String & table, const String & engine = {});

    /// The parts of an `UPDATE` that are evaluated over the table: the assigned values and the `WHERE` condition.
    static ASTs getExpressionsEvaluatedByUpdate(const ASTs & assignments, const ASTPtr & predicate);

    void extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr & ast, ContextPtr context) const override;

    bool supportsTransactions() const override { return true; }

private:
    /// `storage` is the table, null if the table is not known or for `ON CLUSTER`.
    AccessRightsElements getRequiredAccess(const StoragePtr & storage = nullptr) const;

    /// The expressions that `command` evaluates over the table: the `DEFAULT` / `ALIAS` / `MATERIALIZED` / `TTL`
    /// expressions of a column, the assigned values and the condition of `UPDATE`, the condition of `DELETE`,
    /// and the parts of `MODIFY TTL`. They need `SELECT` on the columns they read.
    static ASTs getExpressionsEvaluatedByCommand(const ASTAlterCommand & command);

    BlockIO executeToTable(const ASTAlterQuery & alter);

    BlockIO executeToDatabase(const ASTAlterQuery & alter);

    ASTPtr query_ptr;
};

}
