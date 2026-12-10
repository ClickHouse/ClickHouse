#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

class ParserDropRewriteRuleQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "DROP RULE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;
};
}
