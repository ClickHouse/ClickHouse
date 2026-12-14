#pragma once

#include <Interpreters/Aliases.h>
#include <Interpreters/InDepthNodeVisitor.h>

namespace DB
{
struct OptimizeIfWithConstantConditionVisitorData
{
    using TypeToVisit = ASTFunction;

    explicit OptimizeIfWithConstantConditionVisitorData(Aliases & aliases_, bool keep_if_dropping_aliases_ = false)
        : aliases(aliases_)
        , keep_if_dropping_aliases(keep_if_dropping_aliases_)
    {}

    void visit(ASTFunction & function_node, ASTPtr & ast);
private:
    Aliases & aliases;
    /// Do not replace an `if` if its condition or the branch that is not taken defines an alias. It is needed when
    /// the aliases were not substituted before, because the alias may be used elsewhere in the expression.
    bool keep_if_dropping_aliases;
};

/// It removes Function_if node from AST if condition is constant.
using OptimizeIfWithConstantConditionVisitor = InDepthNodeVisitor<OneTypeMatcher<OptimizeIfWithConstantConditionVisitorData>, false>;

}
