#include <Interpreters/checkFunctionAccess.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessType.h>
#include <Functions/FunctionAccessCheck.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>


namespace DB
{

void requireFunctionGrantIfListed(IFunctionOverloadResolver & resolver, const ContextPtr & context, const String & function_name)
{
    if (!AccessControl::hasFunctionsRequiringGrant() || !context)
        return;

    String registered_name = FunctionFactory::instance().resolveNameOrAlias(function_name);
    if (AccessControl::functionRequiresGrant(registered_name))
        resolver.requireFunctionGrantOnBuild(std::make_shared<FunctionAccessCheck>(context), std::move(registered_name));
}

void checkFunctionAccess(const ContextPtr & context, const String & function_name)
{
    if (!AccessControl::hasFunctionsRequiringGrant() || !context)
        return;

    const String registered_name = FunctionFactory::instance().resolveNameOrAlias(function_name);
    if (AccessControl::functionRequiresGrant(registered_name))
        context->checkAccess(AccessType::FUNCTION, registered_name);
}

}
