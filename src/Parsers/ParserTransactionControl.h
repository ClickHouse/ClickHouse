#pragma once
#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

class ParserTransactionControl : public IParserBase
{
public:
    [[nodiscard]] const char * getName() const override { return "TCL query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;
};

}
