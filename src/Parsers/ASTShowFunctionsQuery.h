#pragma once

#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

class ASTShowFunctionsQuery : public ASTQueryWithOutput
{
public:
    bool case_insensitive_like = false;
    String like;

    /// `LIKE ''` is distinct from omitting the filter altogether.
    bool has_like = false;

    String getID(char) const override { return "ShowFunctions"; }
    MutableASTPtr clone() const override;
    QueryKind getQueryKind() const override { return QueryKind::Show; }

protected:
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

}
