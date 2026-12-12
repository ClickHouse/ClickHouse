#include <Parsers/ASTShowColumnsQuery.h>
#include <Common/SipHash.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/ASTLiteral.h>

#include <iomanip>
#include <Common/quoteString.h>
#include <IO/Operators.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

ASTPtr ASTShowColumnsQuery::clone() const
{
    auto res = make_intrusive<ASTShowColumnsQuery>(*this);
    res->children.clear();
    res->where_expression.reset();
    res->limit_length.reset();
    /// In the order of `ParserShowColumnsQuery`, so that the clone has the same tree hash.
    if (where_expression)
        res->set(res->where_expression, where_expression->clone());
    if (limit_length)
        res->set(res->limit_length, limit_length->clone());
    cloneOutputOptions(*res);
    return res;
}

void ASTShowColumnsQuery::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    f(nullptr, &where_expression);
    f(nullptr, &limit_length);
}

void ASTShowColumnsQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(extended);
    hash_state.update(full);
    hash_state.update(has_like);
    hash_state.update(not_like);
    hash_state.update(case_insensitive_like);
    const auto update_string = [&hash_state](const String & value)
    {
        hash_state.update(value.size());
        hash_state.update(value);
    };

    update_string(database);
    update_string(table);
    update_string(like);
    /// The expressions are children and are hashed as such; their presence tells which child is which.
    hash_state.update(where_expression != nullptr);
    hash_state.update(limit_length != nullptr);
    ASTQueryWithOutput::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTShowColumnsQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr
                  << "SHOW "
                  << (extended ? "EXTENDED " : "")
                  << (full ? "FULL " : "")
                  << "COLUMNS"
                 ;

    ostr << " FROM " << backQuoteIfNeed(table);
    if (!database.empty())
        ostr << " FROM " << backQuoteIfNeed(database);


    if (has_like)
    {
        ostr

            << (not_like ? " NOT" : "")
            << (case_insensitive_like ? " ILIKE " : " LIKE ")
            << quoteString(like);
    }

    if (where_expression)
    {
        ostr << " WHERE ";
        where_expression->format(ostr, settings, state, frame);
    }

    if (limit_length)
    {
        ostr << " LIMIT ";
        limit_length->format(ostr, settings, state, frame);
    }
}

void ASTShowColumnsQuery::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "ShowColumnsQuery");
    if (extended)
        w.writeBool("extended", true);
    if (full)
        w.writeBool("full", true);
    if (!database.empty())
        w.writeString("database", database);
    w.writeString("table", table);
    w.writeQuote("database_quote", database_quote);
    w.writeQuote("table_quote", table_quote);
    if (has_like)
        w.writeString("like", like);
    if (not_like)
        w.writeBool("not_like", true);
    if (case_insensitive_like)
        w.writeBool("case_insensitive_like", true);
    w.writeChild("where_expression", where_expression);
    w.writeChild("limit_length", limit_length);
    writeOutputOptionsJSON(w);
}

void ASTShowColumnsQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    extended = r.getBool("extended");
    full = r.getBool("full");
    database = r.getString("database");
    table = r.getString("table");
    database_quote = r.readQuote("database_quote");
    table_quote = r.readQuote("table_quote");
    if (table.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SHOW COLUMNS requires a non-empty 'table' field during AST JSON deserialization");
    like = r.getString("like");
    has_like = r.has("like");
    not_like = r.getBool("not_like");
    case_insensitive_like = r.getBool("case_insensitive_like");
    set(where_expression, r.readChild("where_expression"));
    set(limit_length, r.readChild("limit_length"));

    /// `ParserShowColumnsQuery` consumes `NOT` and `ILIKE` only as part of a LIKE clause, so these
    /// flags cannot exist without a pattern; `formatQueryImpl` silently drops them when 'like' is empty.
    if (!has_like && (not_like || case_insensitive_like))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'not_like' and 'case_insensitive_like' require a non-empty 'like' during AST JSON deserialization");

    /// The parser accepts either a LIKE clause or a WHERE clause, never both, and
    /// `InterpreterShowColumnsQuery` ignores 'where_expression' whenever 'like' is set, so the
    /// formatted SQL and the executed query would diverge.
    if (where_expression && has_like)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'like' and 'where_expression' are mutually exclusive in `ShowColumnsQuery` "
            "during AST JSON deserialization");

    readOutputOptionsJSON(r);
}

}
