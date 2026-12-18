#pragma once

#include <Interpreters/Aliases.h>
#include <Interpreters/InDepthNodeVisitor.h>

#include <unordered_set>

namespace DB
{
struct OptimizeIfWithConstantConditionVisitorData
{
    using TypeToVisit = ASTFunction;

    /// If `referenced_names_` is set, an `if` is not replaced if the replacement would drop the definition of an alias with
    /// one of these names. It is needed when the aliases were not substituted before, because the alias may be used elsewhere
    /// in the expression: `referenced_names_` are the names of the identifiers of the whole expression.
    explicit OptimizeIfWithConstantConditionVisitorData(Aliases & aliases_, const std::unordered_set<String> * referenced_names_ = nullptr)
        : aliases(aliases_)
        , referenced_names(referenced_names_)
    {}

    void visit(ASTFunction & function_node, ASTPtr & ast);
private:
    Aliases & aliases;
    const std::unordered_set<String> * referenced_names;
};

/// It removes Function_if node from AST if condition is constant.
using OptimizeIfWithConstantConditionVisitor = InDepthNodeVisitor<OneTypeMatcher<OptimizeIfWithConstantConditionVisitorData>, false>;

}
