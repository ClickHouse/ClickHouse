#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{
/** Parses queries like :
  * EXECUTE AS <user> [SETTINGS name = value, ...]
  *   or
  * EXECUTE AS <user> [SETTINGS name = value, ...] <subquery>
  */
class ParserExecuteAsQuery : public IParserBase
{
public:
    explicit ParserExecuteAsQuery(IParser & subquery_parser_);
    [[nodiscard]] const char * getName() const override { return "EXECUTE AS query"; }

    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

private:
    IParser & subquery_parser;
};

}
