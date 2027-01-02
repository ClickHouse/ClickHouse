#include <Parsers/ASTStatisticsDeclaration.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>

#include <Common/quoteString.h>
#include <IO/Operators.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

ASTPtr ASTStatisticsDeclaration::clone() const
{
    auto res = make_intrusive<ASTStatisticsDeclaration>();

    res->set(res->columns, columns->clone());
    if (types)
        res->set(res->types, types->clone());

    return res;
}

Strings ASTStatisticsDeclaration::getColumnNames() const
{
    Strings result;
    result.reserve(columns->children.size());
    for (const ASTPtr & column_ast : columns->children)
    {
        result.push_back(column_ast->as<ASTIdentifier &>().name());
    }
    return result;

}

Strings ASTStatisticsDeclaration::getTypeNames() const
{
    chassert(types != nullptr);
    Strings result;
    result.reserve(types->children.size());
    for (const ASTPtr & column_ast : types->children)
    {
        result.push_back(column_ast->as<ASTFunction &>().name);
    }
    return result;

}

void ASTStatisticsDeclaration::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "StatisticsDeclaration");
    w.writeChild("columns", columns);
    w.writeChild("types", types);
}

void ASTStatisticsDeclaration::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    /// `columns` is an `ASTExpressionList` of `ASTIdentifier` and `types` (when present) an
    /// `ASTExpressionList` of `ASTFunction`: `getColumnNames` does `column_ast->as<ASTIdentifier &>()`
    /// and `getTypeNames` does `column_ast->as<ASTFunction &>()`. Validate both layers so malformed
    /// `clickhouse_json` fails with `BAD_ARGUMENTS` instead of reaching those internal casts.
    auto child = r.readChildOfType<ASTExpressionList>("columns");
    if (!child)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'columns' field in `StatisticsDeclaration` during AST JSON deserialization");
    for (const auto & column : child->children)
        if (!column || !column->as<ASTIdentifier>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`StatisticsDeclaration` 'columns' must contain only identifiers during AST JSON deserialization");
    set(columns, child);

    child = r.readChildOfType<ASTExpressionList>("types");
    if (child)
    {
        if (child->children.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`StatisticsDeclaration` 'types' must not be empty during AST JSON deserialization");
        for (const auto & type : child->children)
            if (!type || !type->as<ASTFunction>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "`StatisticsDeclaration` 'types' must contain only statistic-type functions during AST JSON deserialization");
        set(types, child);
    }
}

void ASTStatisticsDeclaration::formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const
{
    columns->format(ostr, s, state, frame);
    if (types)
    {
        ostr << " TYPE ";
        types->format(ostr, s, state, frame);
    }
}

}
