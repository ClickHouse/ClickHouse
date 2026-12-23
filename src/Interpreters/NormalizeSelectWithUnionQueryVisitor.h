#pragma once

#include <Core/SettingsEnums.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Parsers/IAST_fwd.h>

#include <unordered_set>

namespace DB
{

class ASTFunction;
class ASTSelectWithUnionQuery;

class NormalizeSelectWithUnionQueryMatcher
{
public:
    struct Data
    {
        const SetOperationMode union_default_mode;
        /// The unions that define a recursive CTE: their operands are kept as written.
        std::unordered_set<const IAST *> recursive_cte_unions = {};
    };

    static void getSelectsFromUnionListNode(ASTPtr ast_select, ASTs & selects);

    static void visit(ASTPtr & ast, Data &);
    static void visit(ASTSelectWithUnionQuery &, Data &);
    static bool needChildVisit(const ASTPtr & node, const ASTPtr & child, Data & data);
};

/// We need normalize children first, so we should visit AST tree bottom up
using NormalizeSelectWithUnionQueryVisitor
    = InDepthNodeVisitor<NormalizeSelectWithUnionQueryMatcher, false, true>;
}
