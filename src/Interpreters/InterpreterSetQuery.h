#pragma once

#include <Interpreters/IInterpreter.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

class ASTSetQuery;

/** Change one or several settings for the session or just for the current context.
  */
class InterpreterSetQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterSetQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_) : WithMutableContext(context_), query_ptr(query_ptr_) {}

    /** Usual SET query. Set setting for the session.
      */
    BlockIO execute() override;

    /** Set setting for current context (query context).
      * It is used for interpretation of SETTINGS clause in SELECT query.
      */
    void executeForCurrentContext(bool ignore_setting_constraints);

    [[nodiscard]] bool supportsTransactions() const override { return true; }

    /// To apply SETTINGS clauses from query as early as possible
    static ASTPtr getCreateInsertSettings(const ASTPtr & ast);
    static void applySettingsFromQuery(
        const ASTPtr & ast, ContextMutablePtr context_, const ASTPtr * create_insert_settings = nullptr,
        bool apply_create_storage_settings_for_client = false);

    /// Whether `applySettingsFromQuery` adds query parameters to the context: the `param_x` of `INSERT ... SETTINGS`, also under `EXPLAIN`.
    static bool queryAddsQueryParameters(const ASTPtr & ast);

    /// Whether the `SET` can change `http_response_headers`. Over HTTP, `execute` then validates the new value.
    static bool changesHTTPResponseHeaders(const ASTSetQuery & ast);

private:
    ASTPtr query_ptr;
};

}
