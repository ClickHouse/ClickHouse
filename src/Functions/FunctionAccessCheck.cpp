#include <Functions/FunctionAccessCheck.h>
#include <Access/EnabledRowPolicies.h>
#include <Common/quoteString.h>
#include <Interpreters/Context.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
}

FunctionAccessCheck::FunctionAccessCheck(const ContextPtr & context)
    : access(ContextAccess::fromContext(context))
    , privileges_info(context->getQueryPrivilegesInfoPtr())
{
}

void FunctionAccessCheck::checkNoRowPolicy(std::string_view function_name, const String & database, const String & table) const
{
    auto row_policy_filter = access->getRowPolicyFilter(database, table, RowPolicyFilterType::SELECT_FILTER);
    if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot call function '{}' because a row policy is applied on table {}.{}", function_name, backQuoteIfNeed(database), backQuoteIfNeed(table));
}

}
