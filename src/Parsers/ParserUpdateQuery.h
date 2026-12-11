#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

/** Query like this:
  * UPDATE [db.]name SET ... WHERE ...
  */
class ParserUpdateQuery : public IParserBase
{
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "Update query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
