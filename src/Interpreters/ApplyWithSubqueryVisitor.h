#pragma once

#include <map>

#include <base/types.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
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
    /// Keep `WITH` references in `FROM` and `IN` for the analyzer. Record the subquery settings
    /// that control which declarations the qualifier can see.
    struct UnexpandedWith
    {
        struct Scope
        {
            bool isolated;
            bool copy_with_aliases;
            bool include_alias_columns;
            bool include_materialized_columns;
            bool include_virtual_columns;
        };
        UnorderedMapWithMemoryTracking<const ASTSelectQuery *, Scope> scopes;
    };

    struct Data
    {
        /// A CTE body together with whether its copies are marked `recursive_with`, kept in one entry so that
        /// re-declaring the name in a nested list replaces both at once.
        struct Subquery
        {
            ASTPtr ast;
            bool recursive_with = false;
        };

        std::map<String, Subquery> subqueries;
        std::map<String, ASTPtr> literals;
        /// Expression aliases declared with `enable_scopes_for_with_statement` disabled. They reach every
        /// nested select, including through one that does not resolve them itself, so they are kept apart
        /// from the aliases visible in the current scope.
        std::map<String, ASTPtr> exported_literals;
        /// When set, each subquery's own settings are applied while descending, so that an inherited
        /// element is not substituted into a subquery whose settings hide it.
        ContextPtr context;
        ExpandedASTBudget * budget = nullptr;
        UnexpandedWith * unexpanded_with = nullptr;
        /// The name of a recursive common table expression with `USING KEY`, set on the way from its
        /// `WITH` element down to the operands of its body. Its recursive members, which are the operands
        /// after the first one, read two tables that the analyzer puts into their scopes: the working
        /// table under this name and the accumulated state under `<name>_settled`. A common table
        /// expression with one of these names is not substituted there.
        String keyed_body_of;
        /// The same name, set for the select query of such a recursive member. In its scope the two
        /// tables also have priority over the common table expressions that the select query declares
        /// itself. A subquery has a scope of its own, where what it declares has priority.
        String keyed_recursive_member_of;
    };

    /// Each overload throws `TOO_BIG_AST` when the substituted copies exceed `max_expanded_ast_elements`
    /// (zero means no limit). The overloads with a budget charge it instead, so that the sibling fragments
    /// of one query, such as the predicate and the assignments of an `UPDATE`, share a single limit.
    static void visit(ASTPtr & ast, size_t max_expanded_ast_elements);
    static void visit(ASTPtr & ast, ContextPtr context, ExpandedASTBudget & budget, UnexpandedWith * unexpanded_with = nullptr);
    static void visit(ASTSelectQuery & select, size_t max_expanded_ast_elements);
    static void visit(ASTSelectWithUnionQuery & select, size_t max_expanded_ast_elements);
    static void visit(ASTSelectWithUnionQuery & select, ExpandedASTBudget & budget);

    static ContextPtr getSubqueryContext(const ASTPtr & settings_ast, const ContextPtr & context);
    static ContextPtr getSetOperationContext(const ASTs & operands, const ASTPtr & settings_ast, const ContextPtr & context);

private:
    static void visit(ASTPtr & ast, const Data & data);
    static void visit(ASTSelectQuery & ast, const Data & data);
    static void visitSelectQuery(ASTSelectQuery & ast, const Data & data, const String & keyed_recursive_member_of);
    static void visit(ASTSelectWithUnionQuery & ast, const Data & data);
    static void visitSetOperationOperands(ASTs & operands, const Data & data);
    static void visit(ASTTableExpression & table, const Data & data);
    static void visit(ASTFunction & func, const Data & data);
};

}
