#include <Storages/getContextToAnalyzeKeyOfUser.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>


namespace DB
{

ContextPtr getContextToAnalyzeKeyOfUser(const ContextPtr & global_context, const ContextPtr & query_context)
{
    auto user_id = query_context->getUserID();
    if (!user_id)
        return global_context;

    auto context = Context::createCopy(global_context);
    context->setUser(
        *user_id,
        query_context->getExternalRoles(),
        query_context->getAuthenticationGrants(),
        query_context->getAuthenticationValidUntil());
    /// The current roles include the external roles, which are not granted locally, so they are set without the grant check.
    context->setCurrentRoles(query_context->getCurrentRoles(), /* check_grants = */ false);
    /// The limits of the query apply to the subqueries of the key.
    context->setSettings(query_context->getSettingsRef());
    /// `setUser` switches the context to the default database of the user, if the user has one.
    /// Names are looked up as in the stored expression: in the current database of the global context.
    context->setCurrentDatabaseUnchecked(global_context->getCurrentDatabase(), /* allow_empty = */ true);
    return context;
}

}
