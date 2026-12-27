#include <Interpreters/RewriteCountVariantsVisitor.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Poco/String.h>
#include <Common/checkStackSize.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool aggregate_functions_null_for_empty;
}

void RewriteCountVariantsVisitor::visit(ASTPtr & node)
{
    checkStackSize();

    if (node->as<ASTSubquery>() || node->as<ASTTableExpression>() || node->as<ASTArrayJoin>())
        return;

    auto & ast = node->assumeMutableRef();
    for (auto & child : ast.children)
        visit(child);

    if (auto * func = ast.as<ASTFunction>())
        visit(*func);
}

void RewriteCountVariantsVisitor::visit(ASTFunction & func)
{
    if (!func.arguments || func.arguments->children.empty() || func.arguments->children.size() > 1 || !func.arguments->children[0])
        return;

    auto name = Poco::toLower(func.name);

    if (name != "sum" && name != "count")
        return;

    const auto & func_arguments = func.arguments->children;

    const auto * first_arg_literal = func_arguments[0]->as<ASTLiteral>();
    if (!first_arg_literal)
        return;

    bool transform = false;
    if (name == "count")
    {
        if (first_arg_literal->value.getType() != Field::Types::Null)
            transform = true;
    }
    else if (name == "sum")
    {
        if (first_arg_literal->value.getType() == Field::Types::UInt64)
        {
            auto constant = first_arg_literal->value.safeGet<UInt64>();
            if (constant == 1 && !context->getSettingsRef()[Setting::aggregate_functions_null_for_empty])
                transform = true;
        }
    }
    if (!transform)
        return;

    func.name = "count";
    func.arguments->assumeMutableRef().children.clear();
}

}
