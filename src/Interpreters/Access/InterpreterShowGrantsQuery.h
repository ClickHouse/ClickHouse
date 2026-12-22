#pragma once

#include <Core/UUID.h>
#include <Interpreters/IInterpreter.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

class AccessControl;
class AccessRights;
class ASTShowGrantsQuery;
struct IAccessEntity;
using AccessEntityPtr = std::shared_ptr<const IAccessEntity>;

class InterpreterShowGrantsQuery : public IInterpreter, WithContext
{
public:
    InterpreterShowGrantsQuery(const ASTPtr & query_ptr_, ContextPtr context_) : WithContext(context_), query_ptr(query_ptr_) {}

    BlockIO execute() override;

    static ASTs getGrantQueries(const IAccessEntity & user_or_role, const AccessControl & access_control, bool with_implicit = false, bool final = false);
    static ASTs getAttachGrantQueries(const IAccessEntity & user_or_role);

    [[nodiscard]] bool ignoreQuota() const override;
    [[nodiscard]] bool ignoreLimits() const override { return true; }

private:
    QueryPipeline executeImpl();
    [[nodiscard]] ASTs getGrantQueries() const;
    [[nodiscard]] AccessRights getAccessCheckedByQuery() const;
    [[nodiscard]] std::vector<AccessEntityPtr> getEntities() const;

    ASTPtr query_ptr;
};

}
