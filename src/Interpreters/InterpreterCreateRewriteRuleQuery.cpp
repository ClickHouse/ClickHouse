#include <Interpreters/InterpreterCreateRewriteRuleQuery.h>
#include <Interpreters/InterpreterFactory.h>
#include <Parsers/ASTCreateRewriteRuleQuery.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Common/RewriteRules/RewriteRules.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>

#include <Common/logger_useful.h>
#include <Poco/Logger.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_settings_after_format_in_insert;
}

BlockIO InterpreterCreateRewriteRuleQuery::execute()
{
    auto current_context = getContext();
    current_context->checkAccess(AccessType::CREATE_RULE);

    const auto & query = query_ptr->as<const ASTCreateRewriteRuleQuery &>();

    /// `max_ast_depth` / `max_ast_elements` for the rule templates are enforced earlier, as
    /// part of the generic `checkASTSizeLimits` pre-execution gate in `executeQuery` (before
    /// the access check above), so they cannot be bypassed via wrappers such as `EXPLAIN AST`.
    ///
    /// The statement was parsed with `allow_settings_after_format_in_insert` of this session, and its
    /// text is going to be read back without it.
    RewriteRules::instance().createRule(
        query, current_context->getSettingsRef()[Setting::allow_settings_after_format_in_insert]);
    return {};
}

void registerInterpreterCreateRewriteRuleQuery(InterpreterFactory & factory);
void registerInterpreterCreateRewriteRuleQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateRewriteRuleQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateRewriteRuleQuery", create_fn);
}

}
