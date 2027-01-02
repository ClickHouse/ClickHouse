#include <Parsers/ASTRunPlanQuery.h>

#include <Common/quoteString.h>
#include <IO/Operators.h>

namespace DB
{

ASTPtr ASTRunPlanQuery::clone() const
{
    auto res = make_intrusive<ASTRunPlanQuery>(*this);
    res->children.clear();
    cloneOutputOptions(*res);
    return res;
}

void ASTRunPlanQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    ostr << "RUN PLAN ";
    if (settings.show_secrets || !document_for_logs)
    {
        ostr << quoteString(plan_document);
        return;
    }

    if (settings.hidden_secrets)
        settings.hidden_secrets->addAll(document_for_logs->hidden_secrets);
    ostr << quoteString(document_for_logs->text);
}

}
