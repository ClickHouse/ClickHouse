#pragma once

#include <Interpreters/IInterpreter.h>
#include <Common/SettingsChanges.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

class ASTExecuteAsQuery;

class InterpreterExecuteAsQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterExecuteAsQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_) : WithMutableContext(context_), query_ptr(query_ptr_) {}
    BlockIO execute() override;

    /// The workload scheduling settings of the statement of `EXECUTE AS <user> <statement>` that differ from the ones
    /// of `outer_context`. Empty if the user cannot be impersonated.
    static SettingsChanges getImpersonatedSchedulingSettings(const ASTExecuteAsQuery & query, ContextPtr outer_context);

private:
    ASTPtr query_ptr;
};

}
