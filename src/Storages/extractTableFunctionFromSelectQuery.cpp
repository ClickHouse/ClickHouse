#include <Storages/extractTableFunctionFromSelectQuery.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>


namespace DB
{

ASTFunction * extractTableFunctionFromSelectQuery(ASTPtr & query)
{
    const auto * select_query = query->as<ASTSelectQuery>();
    if (!select_query || !select_query->tables())
        return nullptr;

    const auto * tables = select_query->tables()->as<ASTTablesInSelectQuery>();
    const auto * table_expression = tables->children[0]->as<ASTTablesInSelectQueryElement>()->table_expression->as<ASTTableExpression>();
    if (!table_expression->table_function)
        return nullptr;

    /// The table function is returned for modification, so the nodes on the way to it are copied if they are shared.
    auto & mutable_select_query = IAST::mutateInPlace(query).as<ASTSelectQuery &>();
    auto & mutable_tables = mutable_select_query.mutableChild<ASTTablesInSelectQuery>(mutable_select_query.refTables());
    auto & mutable_tables_element = mutable_tables.mutableChild(0).as<ASTTablesInSelectQueryElement &>();
    auto & mutable_table_expression = mutable_tables_element.mutableChild<ASTTableExpression>(mutable_tables_element.table_expression);

    return mutable_table_expression.mutableChild(mutable_table_expression.table_function).as<ASTFunction>();
}

}
