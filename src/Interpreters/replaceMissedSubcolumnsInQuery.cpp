#include <Interpreters/replaceMissedSubcolumnsInQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

namespace DB
{

bool replaceMissedSubcolumnsInFunction(ASTPtr & ast, const String & column_name)
{
    bool is_replaced = false;

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (column_name == identifier->getColumnName())
        {
            ast = make_intrusive<ASTLiteral>(Field());
            return true;
        }
    }
    else if (const auto * node = ast->as<ASTFunction>())
    {
        if (node->arguments)
        {
            auto & arguments = node->arguments->assumeMutableRef().children;
            size_t num_arguments = arguments.size();
            for (size_t arg = 0; arg < num_arguments; ++arg)
            {
                auto & child = arguments[arg];
                if (replaceMissedSubcolumnsInFunction(child, column_name))
                    is_replaced = true;
            }
        }
    }
    else
    {
        for (auto & child : ast->assumeMutableRef().children)
        {
            if (replaceMissedSubcolumnsInFunction(child, column_name))
                is_replaced = true;
        }
    }

    return is_replaced;
}

void replaceMissedSubcolumnsInQuery(ASTPtr & ast, const String & column_name)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (column_name == identifier->getColumnName())
        {
            auto literal = make_intrusive<ASTLiteral>(Field());
            literal->setAlias(identifier->getAliasOrColumnName());
            ast = literal;
        }
    }
    else if (const auto * node = ast->as<ASTFunction>())
    {
        String function_alias = node->getAliasOrColumnName();
        if (replaceMissedSubcolumnsInFunction(ast, column_name))
            ast->assumeMutableRef().setAlias(function_alias);
    }
    else
    {
        for (auto & child : ast->assumeMutableRef().children)
            replaceMissedSubcolumnsInQuery(child, column_name);
    }
}

}
