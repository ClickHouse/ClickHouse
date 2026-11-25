#include <Parsers/ASTShowFunctionsQuery.h>
#include <IO/Operators.h>
#include <Common/quoteString.h>


namespace DB
{

ASTPtr ASTShowFunctionsQuery::clone() const
{
    auto res = make_intrusive<ASTShowFunctionsQuery>(*this);
    res->children.clear();
    cloneOutputOptions(*res);
    return res;
}

void ASTShowFunctionsQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings &, FormatState &, FormatStateStacked) const
{
    ostr << "SHOW FUNCTIONS";
    if (has_like)
        ostr << (case_insensitive_like ? " ILIKE " : " LIKE ") << quoteString(like);
}

}
