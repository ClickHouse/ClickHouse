#pragma once

#include <Parsers/IParserBase.h>
#include <Parsers/ExpressionElementParsers.h>

namespace DB
{

/// Parses the `STREAM` modifier of a table expression and produces an `ASTStreamSettings`.
class ParserStreamSettings : public IParserBase
{
public:
    [[nodiscard]] const char * getName() const override { return "STREAM Settings"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;
};

}
