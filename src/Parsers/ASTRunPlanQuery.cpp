#include <Parsers/ASTRunPlanQuery.h>

#include <IO/Operators.h>
#include <Common/quoteString.h>

namespace DB
{

ASTPtr ASTRunPlanQuery::clone() const
{
    auto res = make_intrusive<ASTRunPlanQuery>(*this);
    res->children.clear();
    cloneOutputOptions(*res);
    return res;
}

void ASTRunPlanQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings &, FormatState &, FormatStateStacked) const
{
    ostr << "RUN PLAN " << quoteString(plan_document);
}

}
