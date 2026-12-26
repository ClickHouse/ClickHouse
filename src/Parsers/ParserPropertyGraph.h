#pragma once

#include <Parsers/IParserBase.h>

namespace DB
{

/// `CREATE PROPERTY GRAPH` is stored as a table with the `PropertyGraph` engine.
class ParserCreatePropertyGraph : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "CREATE PROPERTY GRAPH"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// Parse the SQL/PGQ table primary, including its `MATCH` and `COLUMNS` clauses.
class ParserGraphTable : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "GRAPH_TABLE"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
