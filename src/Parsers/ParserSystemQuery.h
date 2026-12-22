#pragma once
#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{


class ParserSystemQuery : public IParserBase
{
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "SYSTEM query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
