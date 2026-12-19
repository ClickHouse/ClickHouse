#pragma once

#include <Parsers/IParserBase.h>


namespace DB
{


class ParserUnionQueryElement : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "SELECT query, subquery, possibly with UNION"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    [[nodiscard]] UInt64 memoKey() const override { return 0x500; }
};

}
