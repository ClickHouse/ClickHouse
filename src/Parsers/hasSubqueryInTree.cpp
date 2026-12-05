#include <Parsers/hasSubqueryInTree.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>

namespace DB
{

bool hasSubqueryInTree(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSubquery>())
        return true;
    for (const auto & child : ast->children)
        if (hasSubqueryInTree(child))
            return true;
    return false;
}

}
