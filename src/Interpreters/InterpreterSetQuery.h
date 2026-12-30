#pragma once

#include <Interpreters/IInterpreter.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

class ASTSetQuery;
class ASTCreateQuery;
class SettingsChanges;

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
    static void applySettingsFromQuery(const ASTPtr & ast, ContextMutablePtr context_);

    /// The changes and resets of query settings that `applySettingsFromQuery` hoists into the context from the
    /// engine `SETTINGS` of `create` (a `CREATE` without a separate query-level clause): those that are not settings
    /// of the engine. Does not modify `create`. Used to know the effective settings before they are applied.
    static void getQuerySettingsFromEngineSettings(
        const ASTCreateQuery & create, ContextMutablePtr context_, SettingsChanges & changes, std::vector<String> & default_settings);

    /// Whether `applySettingsFromQuery` adds query parameters to the context: the `param_x` of `INSERT ... SETTINGS`, also under `EXPLAIN`.
    static bool queryAddsQueryParameters(const ASTPtr & ast);

    /// Whether the `SET` can change `http_response_headers`. Over HTTP, `execute` then validates the new value.
    static bool changesHTTPResponseHeaders(const ASTSetQuery & ast);

private:
    ASTPtr query_ptr;
};

}
