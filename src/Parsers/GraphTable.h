#pragma once

#include <Parsers/IAST.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ASTFunction;

/// The parser stores `GRAPH_TABLE` as a table function so visitors, cloning and AST serialization
/// see the expressions in `WHERE` and `COLUMNS`. Decode the same representation for formatting and analysis.
struct GraphTable
{
    struct Term
    {
        String variable;
        String label;
        String kind;
        bool reversed = false;

        [[nodiscard]] bool isEdge() const { return kind != "vertex"; }
    };

    using Pattern = VectorWithMemoryTracking<Term>;

    struct Traversal
    {
        String path;
        bool include_zero;
        ASTPtr seeds;
    };

    String database;
    String graph;
    Pattern pattern;
    std::optional<Traversal> traversal;
    ASTPtr columns;
    ASTPtr filter;

    static std::optional<GraphTable> tryRead(const ASTFunction & function);
    void format(WriteBuffer & out, const IAST::FormatSettings & settings, IAST::FormatState & state, IAST::FormatStateStacked frame) const;
};

}
