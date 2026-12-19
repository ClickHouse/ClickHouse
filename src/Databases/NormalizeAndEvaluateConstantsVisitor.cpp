#include <Databases/NormalizeAndEvaluateConstantsVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>


namespace DB
{

void NormalizeAndEvaluateConstants::visit(const ASTPtr & ast, Data & data)
{
    chassert(data.create_query_context->hasQueryContext());

    /// The expressions are replaced with their values in place: whoever runs the visitor owns the tree as a whole.
    auto & node = ast->assumeMutableRef();

    /// Looking for functions in column default expressions and dictionary source definition
    if (auto * function = node.as<ASTFunction>())
        visit(*function, data);
    else if (auto * dict_source = node.as<ASTFunctionWithKeyValueArguments>())
        visit(*dict_source, data);
}

void NormalizeAndEvaluateConstants::visit(ASTFunction & function, Data & data)
{
    /// Replace expressions like "dictGet(currentDatabase() || '.dict', 'value', toUInt32(1))"
    /// with "dictGet('db_name.dict', 'value', toUInt32(1))"
    ssize_t table_name_arg_idx = getPositionOfTableNameArgumentToEvaluate(function);
    if (table_name_arg_idx < 0)
        return;

    if (!function.arguments || function.arguments->children.size() <= static_cast<size_t>(table_name_arg_idx))
        return;

    if (function.arguments->children[table_name_arg_idx]->as<ASTFunction>())
    {
        auto & arg = function.mutableChild<ASTExpressionList>(function.arguments).children[table_name_arg_idx];
        arg = evaluateConstantExpressionAsLiteral(arg, data.create_query_context);
    }
}


void NormalizeAndEvaluateConstants::visit(ASTFunctionWithKeyValueArguments & dict_source, Data & data)
{
    if (!dict_source.elements)
        return;

    auto & expr_list = dict_source.mutableChild<ASTExpressionList>(dict_source.elements);
    for (size_t i = 0; i < expr_list.children.size(); ++i)
    {
        const ASTPair * pair = expr_list.children[i]->as<ASTPair>();
        if (pair->second->as<ASTFunction>())
        {
            auto & mutable_pair = expr_list.mutableChild(i).as<ASTPair &>();
            auto ast_literal = evaluateConstantExpressionAsLiteral(mutable_pair.children[0], data.create_query_context);
            mutable_pair.replace(mutable_pair.second, ast_literal);
        }
    }
}

}
