#pragma once

#include <map>

#include <base/types.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{
class ASTFunction;
class ASTSelectQuery;
class ASTSelectWithUnionQuery;
struct ASTTableExpression;
class ExpandedASTBudget;

class ApplyWithSubqueryVisitor
{
public:
    struct Data
    {
        std::map<String, ASTPtr> subqueries;
        std::map<String, ASTPtr> literals;
        /// Expression aliases declared with `enable_scopes_for_with_statement` disabled. They reach every
        /// nested select, including through one that does not resolve them itself, so they are kept apart
        /// from the aliases visible in the current scope.
        std::map<String, ASTPtr> exported_literals;
        /// When set, each subquery's own settings are applied while descending, so that an inherited
        /// element is not substituted into a subquery whose settings hide it.
        ContextPtr context;
        ExpandedASTBudget * budget = nullptr;
        /// Set on the way from a `WITH` element with `USING KEY` down to the operands of its body. The
        /// recursive members, which are the operands after the first one, read the accumulated state as
        /// a table with this name, so a common table expression of the same name is not substituted there.
        String settled_table_name;
    };

    /// Each overload throws `TOO_BIG_AST` when the substituted copies exceed `max_expanded_ast_elements`
    /// (zero means no limit). The overloads with a budget charge it instead, so that the sibling fragments
    /// of one query, such as the predicate and the assignments of an `UPDATE`, share a single limit.
    static void visit(ASTPtr & ast, size_t max_expanded_ast_elements);
    static void visit(ASTPtr & ast, ContextPtr context, ExpandedASTBudget & budget);
    static void visit(ASTSelectQuery & select, size_t max_expanded_ast_elements);
    static void visit(ASTSelectWithUnionQuery & select, size_t max_expanded_ast_elements);
    static void visit(ASTSelectWithUnionQuery & select, ExpandedASTBudget & budget);

private:
    static void visit(ASTPtr & ast, const Data & data);
    static void visit(ASTSelectQuery & ast, const Data & data);
    static void visit(ASTSelectWithUnionQuery & ast, const Data & data);
    static void visitSetOperationOperands(ASTs & operands, const Data & data);
    static void visit(ASTTableExpression & table, const Data & data);
    static void visit(ASTFunction & func, const Data & data);
};

}
