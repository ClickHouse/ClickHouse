#pragma once

#include <Interpreters/IInterpreter.h>
#include <Parsers/IAST_fwd.h>

#include <optional>


namespace DB
{

class ASTExecuteAsQuery;

class InterpreterExecuteAsQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterExecuteAsQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_) : WithMutableContext(context_), query_ptr(query_ptr_) {}
    BlockIO execute() override;

    /// The `workload` of the statement of `EXECUTE AS <user> <statement>`, if it differs from the one of `outer_context`
    /// and the user can be impersonated.
    static std::optional<String> getImpersonatedWorkload(const ASTExecuteAsQuery & query, ContextPtr outer_context);

private:
    ASTPtr query_ptr;
};

}
