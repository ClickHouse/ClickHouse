#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{
/** Parses queries like
  * CREATE TOKEN
  *     [{VALID UNTIL datetime | VALID FOR interval}]
  *     [GRANTS (privilege ON object [,...])]
  */
class ParserCreateTokenQuery : public IParserBase
{
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "CREATE TOKEN query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};
}
