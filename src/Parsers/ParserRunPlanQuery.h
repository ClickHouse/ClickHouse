#pragma once

#include <Parsers/IParserBase.h>

namespace DB
{

/** Parses queries of the form:
  * RUN PLAN '<plan document>'
  * The document is a string literal, so a heredoc works too: RUN PLAN $plan$ {...} $plan$
  */
class ParserRunPlanQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "RUN PLAN query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
