#pragma once

#include <Parsers/IParserBase.h>

namespace DB
{

class ParserDropTypeQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "DROP TYPE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
