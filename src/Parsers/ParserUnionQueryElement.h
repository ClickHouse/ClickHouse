#pragma once

#include <Parsers/IParserBase.h>


namespace DB
{


class ParserUnionQueryElement : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "SELECT query, subquery, possibly with UNION"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    [[nodiscard]] std::optional<UInt64> getMemoParameters() const override { return 0; }
};

}
