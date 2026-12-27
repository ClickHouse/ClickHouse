#include <Interpreters/addTypeConversionToAST.h>

#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTWithAlias.h>
#include <Storages/ColumnsDescription.h>
#include <Interpreters/ExpressionActions.h>
#include <Planner/AnalyzeExpression.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int THERE_IS_NO_DEFAULT_VALUE;
}

ASTPtr addTypeConversionToAST(ASTPtr && ast, const String & type_name)
{
    String alias;
    bool prefer_alias_to_column_name = false;

    const auto * ast_with_alias = dynamic_cast<const ASTWithAlias *>(ast.get());
    if (ast_with_alias)
    {
        alias = ast_with_alias->alias;
        prefer_alias_to_column_name = ast_with_alias->preferAliasToColumnName();

        /// The alias moves from the expression to the conversion. If the expression is shared, it is copied.
        if (!alias.empty())
            dynamic_cast<ASTWithAlias &>(IAST::mutateInPlace(ast)).alias.clear();
    }

    auto func = makeASTFunction("_CAST", ast, make_intrusive<ASTLiteral>(type_name));

    if (ast_with_alias)
    {
        func->alias = std::move(alias);
        func->setPreferAliasToColumnName(prefer_alias_to_column_name);
    }

    return func;
}

ASTPtr addTypeConversionToAST(ASTPtr && ast, const String & type_name, const NamesAndTypesList & all_columns, ContextPtr context)
{
    const auto actions = analyzeExpressionToActions(ast, all_columns, context, /* add_aliases */ true);

    for (const auto & action : actions->getActions())
        if (action.node->type == ActionsDAG::ActionType::ARRAY_JOIN)
            throw Exception(ErrorCodes::THERE_IS_NO_DEFAULT_VALUE, "Unsupported default value that requires ARRAY JOIN action");

    auto block = actions->getSampleBlock();

    auto desc_type =  block.getByName(ast->getAliasOrColumnName()).type;
    if (desc_type->getName() != type_name)
        return addTypeConversionToAST(std::move(ast), type_name);

    return std::move(ast);
}


}
