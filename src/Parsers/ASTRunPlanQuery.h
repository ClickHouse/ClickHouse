#pragma once

#include <Parsers/ASTQueryWithOutput.h>

namespace DB
{

/// Query RUN PLAN '<plan document>'.
/// The plan document is a JSON text that describes a query plan as a list of operator nodes (see `PlanDocument`).
class ASTRunPlanQuery : public ASTQueryWithOutput
{
public:
    explicit ASTRunPlanQuery(String plan_document_)
        : plan_document(std::move(plan_document_))
    {
    }

    const String & getPlanDocument() const { return plan_document; }

    String getID(char) const override { return "RunPlanQuery"; }
    ASTPtr clone() const override;
    QueryKind getQueryKind() const override { return QueryKind::Select; }

protected:
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;

private:
    String plan_document;
};

}
