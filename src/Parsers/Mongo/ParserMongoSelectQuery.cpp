#include <Parsers/Mongo/ParserMongoSelectQuery.h>

#include <rapidjson/document.h>

#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/IParserBase.h>

#include <Parsers/Mongo/ParserMongoFilter.h>
#include <Parsers/Mongo/ParserMongoOrderBy.h>
#include <Parsers/Mongo/ParserMongoProjection.h>
#include <Parsers/Mongo/Utils.h>

namespace DB
{

namespace Mongo
{

bool ParserMongoSelectQuery::parseImpl(ASTPtr & node)
{
    auto select_query = make_intrusive<ASTSelectQuery>();

    auto projection = findField(data, "$projection", metadata->getAllocator());
    /// Equals to SELECT * ...
    if (!projection)
    {
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, make_intrusive<ASTExpressionList>());
        select_query->select()->children.push_back(make_intrusive<ASTAsterisk>());
    }
    else
    {
        /// Otherwise traverse projection tree to parse projection
        data.EraseMember("$projection");
        ASTPtr projection_node;

        auto parser = ParserMongoProjection(std::move(*projection), metadata, "$projection");
        if (!parser.parseImpl(projection_node))
        {
            return false;
        }
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(projection_node));
    }

    /// Attach collection to AST.
    node = select_query;
    ASTPtr tables = make_intrusive<ASTTablesInSelectQuery>();

    auto table_expression_ast = make_intrusive<ASTTableExpression>();
    if (metadata->getDatabaseName().empty())
        table_expression_ast->children.push_back(make_intrusive<ASTTableIdentifier>(metadata->getCollectionName()));
    else
        table_expression_ast->children.push_back(
            make_intrusive<ASTTableIdentifier>(metadata->getDatabaseName(), metadata->getCollectionName()));
    table_expression_ast->database_and_table_name = table_expression_ast->children.back();

    auto tables_in_select_query_element_ast = make_intrusive<ASTTablesInSelectQueryElement>();
    tables_in_select_query_element_ast->children.push_back(std::move(table_expression_ast));
    tables_in_select_query_element_ast->table_expression = tables_in_select_query_element_ast->children.back();

    tables->children.push_back(std::move(tables_in_select_query_element_ast));

    select_query->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));

    /// `limit(0)` means no limit in Mongo, so it must not become `LIMIT 0`, which would return
    /// an empty cursor instead of every matching row.
    if (metadata->getLimit() && *metadata->getLimit() != 0)
    {
        UInt64 limit_value = *metadata->getLimit();
        auto literal = make_intrusive<ASTLiteral>(Field(limit_value));
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, std::move(literal));
    }

    if (metadata->getOffset())
    {
        UInt64 offset_value = *metadata->getOffset();
        auto literal = make_intrusive<ASTLiteral>(Field(offset_value));
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, std::move(literal));
    }

    if (metadata->getOrderBy())
    {
        ASTPtr order_by_node;
        auto order_by = *metadata->getOrderBy();
        auto order_by_tree = parseData(
            order_by.data(), order_by.data() + order_by.size(), metadata->getAllocator(), metadata->max_parser_depth, false);
        if (!ParserMongoOrderBy(std::move(order_by_tree), metadata, "").parseImpl(order_by_node))
        {
            return false;
        }
        select_query->setExpression(ASTSelectQuery::Expression::ORDER_BY, std::move(order_by_node));
    }

    /** The filter, the sort and the fields a projection computes from always name the fields of the
      * stored document, while a computed field of the projection is an alias in the same select:
      * `{"a": {"$literal": 99}, "original": "$a"}` would read `original` from the alias instead of
      * the column, and a filter on `a` would compare the literal.
      */
    auto settings = make_intrusive<ASTSetQuery>();
    settings->is_standalone = false;
    settings->changes.emplace_back("prefer_column_name_to_alias", Field(UInt64(1)));
    /// A sort on a `JSON`, `Dynamic` or `Variant` field is a sort on a suspicious type, as in an aggregation.
    settings->changes.emplace_back("allow_suspicious_types_in_order_by", Field(UInt64(1)));
    select_query->setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings));

    /// Traverse data tree for WHERE operator
    ASTPtr where_condition;
    if (ParserMongoFilter(std::move(data), metadata, "").parseImpl(where_condition))
    {
        select_query->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where_condition));
        return true;
    }
    else
    {
        return false;
    }
}

}

}
