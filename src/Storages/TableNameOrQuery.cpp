#include <Storages/TableNameOrQuery.h>

#include <Core/Field.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/IAST.h>
#include <Storages/transformQueryForExternalDatabase.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

const String & TableNameOrQuery::getTableName() const
{
    if (type != Type::TABLE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to get table name from TableNameOrQuery: {}", format());
    return target;
}

const String & TableNameOrQuery::getQuery() const
{
    if (type != Type::QUERY)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to get query string from TableNameOrQuery: {}", format());
    return target;
}

String TableNameOrQuery::format() const
{
    String prefix;
    switch (type)
    {
        case Type::TABLE:
            prefix = "Table: ";
            break;
        case Type::QUERY:
            prefix = "Query: ";
            break;
    }
    return prefix + target;
}

std::optional<String> tryGetExternalDatabaseQuery(
    const ASTPtr & argument,
    const ContextPtr & context,
    IdentifierQuotingStyle identifier_quoting_style,
    LiteralEscapingStyle literal_escaping_style,
    IdentifierQuotingRule identifier_quoting_rule)
{
    if (const auto * subquery = argument->as<ASTSubquery>())
    {
        /// The subquery is formatted back to SQL text in the dialect of the external database, so that
        /// identifiers that require quoting (e.g. mixed case or containing spaces) and string literals are
        /// emitted using the external database's quoting/escaping style rather than the ClickHouse one (which
        /// would, for example, produce backtick-quoted identifiers that PostgreSQL rejects).
        WriteBufferFromOwnString out;
        IAST::FormatSettings settings(
            /*one_line=*/true,
            /*identifier_quoting_rule=*/identifier_quoting_rule,
            /*identifier_quoting_style=*/identifier_quoting_style,
            /*show_secrets_=*/true,
            /*literal_escaping_style=*/literal_escaping_style);
        /// Clone before normalizing so the user's parsed AST is left untouched. A single-row
        /// multi-column `IN` set (`(a, b) IN ((1, 'x'))`) would otherwise re-serialize as
        /// `IN (1, 'x')` and change the query's meaning for the external database, and an explicit
        /// `tuple(a, b)` call would be emitted in ClickHouse-only syntax the external database
        /// cannot parse.
        ASTPtr query_ast = subquery->children.at(0)->clone();
        normalizeSubqueryForExternalDatabase(query_ast, literal_escaping_style);
        query_ast->format(out, settings);
        return out.str();
    }

    return tryGetQueryFunctionArgument(argument, context);
}

std::optional<String> tryGetQueryFunctionArgument(const ASTPtr & argument, const ContextPtr & context)
{
    const auto * function = argument->as<ASTFunction>();
    if (!function || function->name != "query")
        return {};

    if (!function->arguments || function->arguments->children.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function 'query' expects exactly one argument");

    auto evaluated = evaluateConstantExpressionOrIdentifierAsLiteral(function->arguments->children[0], context);
    const auto * literal = evaluated->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function 'query' expects a string literal argument");

    return literal->value.safeGet<String>();
}

void storeQueryFunctionArgument(ASTPtr & argument, const String & query)
{
    const auto * function = argument->as<ASTFunction>();
    if (!function || function->name != "query" || !function->arguments || function->arguments->children.size() != 1)
        return;

    const auto & value = function->arguments->children[0];
    if (value->as<ASTLiteral>() || value->as<ASTIdentifier>())
        return;

    argument = makeASTFunction("query", make_intrusive<ASTLiteral>(query));
}

static String quoteExternalIdentifier(const String & name, IdentifierQuotingStyle identifier_quoting_style)
{
    if (identifier_quoting_style == IdentifierQuotingStyle::BackticksMySQL || identifier_quoting_style == IdentifierQuotingStyle::BackticksMySQLRemote)
        return backQuoteMySQL(name);
    if (identifier_quoting_style == IdentifierQuotingStyle::DoubleQuotes)
        return doubleQuoteString(name);
    if (identifier_quoting_style == IdentifierQuotingStyle::DoubleQuotesPostgreSQL)
        return doubleQuoteStringPostgreSQL(name);
    if (identifier_quoting_style == IdentifierQuotingStyle::BackticksSQLite)
        return backQuoteSQLite(name);
    return backQuote(name);
}

String buildQueryForExternalDatabaseSubquery(
    const String & query, const Names & columns, IdentifierQuotingStyle identifier_quoting_style)
{
    WriteBufferFromOwnString out;
    out << "SELECT ";
    if (columns.empty())
    {
        out << "*";
    }
    else
    {
        bool first = true;
        for (const auto & column : columns)
        {
            if (!first)
                out << ", ";
            first = false;
            out << quoteExternalIdentifier(column, identifier_quoting_style);
        }
    }
    out << " FROM (" << query << ") AS __subquery";
    return out.str();
}

}
