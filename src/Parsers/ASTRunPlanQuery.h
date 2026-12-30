#pragma once

#include <Core/Types.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/HiddenSecretsCollector.h>

#include <optional>

namespace DB
{

/// Query RUN PLAN '<plan document>'.
/// The plan document is a JSON text that describes a query plan as a list of operator nodes (see `PlanDocument`).
/// The SQL texts of the document are strings of this JSON text, and they can have secrets, such as the key of
/// `encrypt`. The parser of the query finds them, so the logs show the document without them.
class ASTRunPlanQuery : public ASTQueryWithOutput
{
public:
    /// What the logs show in place of a document that has secrets, or has characters written as escapes that could hide
    /// a secret from the rules for logged texts.
    struct DocumentForLogs
    {
        /// The document with its secrets hidden.
        String text;
        /// What is hidden in it. The messages and the `SETTINGS` of the query hide it too.
        HiddenSecretsCollector hidden_secrets;
    };

    /// `document_for_logs_` is empty when the logs can show the document as it is.
    ASTRunPlanQuery(String plan_document_, std::optional<DocumentForLogs> document_for_logs_)
        : plan_document(std::move(plan_document_))
        , document_for_logs(std::move(document_for_logs_))
    {
    }

    const String & getPlanDocument() const { return plan_document; }

    String getID(char) const override { return "RunPlanQuery"; }
    ASTPtr clone() const override;
    QueryKind getQueryKind() const override { return QueryKind::Select; }
    bool hasSecretParts() const override { return document_for_logs.has_value() || childrenHaveSecretParts(); }

protected:
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;

private:
    String plan_document;
    std::optional<DocumentForLogs> document_for_logs;
};

}
