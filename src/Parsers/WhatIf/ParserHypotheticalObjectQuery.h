#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

/** Parses:
  *   CREATE HYPOTHETICAL INDEX [IF NOT EXISTS] name ON [db.]table (expr) TYPE type(args) GRANULARITY n
  *   DROP HYPOTHETICAL INDEX [IF EXISTS] name ON [db.]table
  *   DROP ALL HYPOTHETICAL INDEXES
  */
class ParserHypotheticalObjectQuery : public IParserBase
{
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "HYPOTHETICAL INDEX query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
