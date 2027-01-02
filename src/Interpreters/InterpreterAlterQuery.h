#pragma once

#include <Interpreters/IInterpreter.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <optional>


namespace DB
{

class AccessRightsElements;
class ASTAlterCommand;
class ASTAlterQuery;
class StorageMetadataHandle;


/** Allows you add or remove a column in the table.
  * It also allows you to manipulate the partitions of the MergeTree family tables.
  */
class InterpreterAlterQuery : public IInterpreter, WithMutableContext
{
public:
    enum class RowExistsColumnKind
    {
        Regular,
        LightweightDeleteMarker,
        Unknown,
    };

    InterpreterAlterQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_);

    BlockIO execute() override;

    /// `row_exists_column_kind` distinguishes the hidden lightweight-delete marker from an ordinary
    /// physical column. An unknown kind requires both `ALTER DELETE` and `ALTER UPDATE` for `_row_exists = 0`.
    /// `context_` resolves the source table of `ATTACH`/`REPLACE PARTITION ... FROM`, so that a session
    /// temporary table is checked under `TEMPORARY_DATABASE` rather than the current database. Pass null
    /// to keep the source as written (e.g. for `ON CLUSTER`, where temporary tables are not visible).
    /// `engine` is the engine of the table, empty for `ON CLUSTER`.
    static AccessRightsElements getRequiredAccessForCommand(
        const ASTAlterCommand & command,
        const String & database,
        const String & table,
        RowExistsColumnKind row_exists_column_kind,
        const ContextPtr & context_,
        const String & engine = {});

    /// Returns unknown when the target storage is not available on the submitting host.
    static RowExistsColumnKind getRowExistsColumnKind(const StoragePtr & storage, const ContextPtr & context_);

    /// The parts of an `UPDATE` that are evaluated over the table: the assigned values, except the
    /// `_row_exists = 0` delete marker, and the `WHERE` condition.
    static ASTs getExpressionsEvaluatedByUpdate(
        const ASTs & assignments, const ASTPtr & predicate, RowExistsColumnKind row_exists_column_kind);

    void extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr & ast, ContextPtr context) const override;

    [[nodiscard]] bool supportsTransactions() const override { return true; }

    /// Skip this query's own access check. Set only for the internal `ATTACH PARTITION` that fills the
    /// temporary table of a `CREATE OR REPLACE TABLE ... CLONE AS` (see `fillTableIfNeeded`): the query
    /// addresses a random `_tmp_replace_*` name that no grant can cover, and the caller has already
    /// authorized the very same access -- `getRequiredAccessForCommand` -- against the user-visible name
    /// the table is published under. Never set this for a user-visible target table.
    void setSkipAccessCheck(bool skip) { skip_access_check = skip; }

private:
    /// `row_exists_column_kind` overrides the kind derived from `storage`. Without `storage`, `stand_in_metadata`
    /// (the metadata of an unloaded lazily loaded table) binds the column names the access depends on, and
    /// `stand_in_engine` (its engine) selects the engine-specific grants of the settings.
    [[nodiscard]] AccessRightsElements getRequiredAccess(
        const StoragePtr & storage, std::optional<RowExistsColumnKind> row_exists_column_kind = {},
        const StorageMetadataHandle * stand_in_metadata = nullptr, const String & stand_in_engine = {}) const;

    /// Adds the grants `processSQLSecurityOption` demands for the view's stored SQL security, so replacing the
    /// body of a `DEFINER` or `NONE` view takes the same authority as declaring that security in the first place.
    void addRequiredAccessForModifyQuerySQLSecurity(AccessRightsElements & required_access, const StoragePtr & storage) const;

    /// The expressions that `command` evaluates over the table: the `DEFAULT` / `ALIAS` / `MATERIALIZED` / `TTL`
    /// expressions of a column, the assigned values and the condition of `UPDATE`, the condition of `DELETE`,
    /// and the parts of `MODIFY TTL`. They need `SELECT` on the columns they read.
    static ASTs getExpressionsEvaluatedByCommand(const ASTAlterCommand & command, RowExistsColumnKind row_exists_column_kind);

    BlockIO executeToTable(const ASTAlterQuery & alter);

    BlockIO executeToDatabase(const ASTAlterQuery & alter);

    ASTPtr query_ptr;
    bool skip_access_check = false;
};

}
