#include <Parsers/ASTRunPlanQuery.h>

#include <Common/quoteString.h>
#include <IO/Operators.h>
#include <Parsers/HiddenSecretsCollector.h>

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
    {
        for (const auto & value : document_for_logs->hidden_values)
            settings.hidden_secrets->addText(value);
    }
    ostr << quoteString(document_for_logs->text);
}

}
