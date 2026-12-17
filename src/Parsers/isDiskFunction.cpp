#include <Parsers/isDiskFunction.h>
#include <Parsers/ASTFunction.h>

namespace DB
{

bool isDiskFunction(ASTPtr ast)
{
    if (!ast)
        return false;

    const auto * function = ast->as<ASTFunction>();
    /// A parameterless function, like the index type `disk`, has no arguments.
    return function && function->name.starts_with("disk") && function->arguments && function->arguments->as<ASTExpressionList>();
}

}
