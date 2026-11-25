#pragma once

#include <Databases/IDatabase.h>
#include <Interpreters/IInterpreter.h>

namespace DB
{

class ASTUndropQuery;

}


namespace DB
{

class Context;
using DatabaseAndTable = std::pair<DatabasePtr, StoragePtr>;
class AccessRightsElements;


class InterpreterUndropQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterUndropQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_);

    /// Undrop table.
    BlockIO execute() override;

private:
    [[nodiscard]] AccessRightsElements getRequiredAccessForDDLOnCluster() const;
    ASTPtr query_ptr;

    BlockIO executeToTable(ASTUndropQuery & query);
};
}
