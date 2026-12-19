#include <Parsers/hasSubqueryInTree.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Common/checkStackSize.h>

namespace DB
{

bool hasSubqueryInTree(const ASTPtr & ast)
{
    checkStackSize();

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
