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
    if (!AccessControl::hasFunctionsRequiringGrant())
        return;

    String registered_name = FunctionFactory::instance().resolveNameOrAlias(function_name);
    if (AccessControl::functionRequiresGrant(registered_name))
    {
        auto access_check = context && !context->isGlobalContext() ? std::make_shared<FunctionAccessCheck>(context) : nullptr;
        resolver.requireFunctionGrantOnBuild(std::move(access_check), std::move(registered_name));
    }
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
