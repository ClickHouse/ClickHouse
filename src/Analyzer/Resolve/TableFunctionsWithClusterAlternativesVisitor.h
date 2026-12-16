#pragma once

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Resolve/ScopeAliases.h>

#include <memory>
#include <unordered_set>
#include <vector>

namespace DB
{

struct IdentifierResolveScope;
class QueryNode;

class TableFunctionsWithClusterAlternativesVisitor : public InDepthQueryTreeVisitor<TableFunctionsWithClusterAlternativesVisitor, /*const_visitor=*/true>
{
public:
    /// `scope` is the scope of the visited query, its aliases are already collected.
    explicit TableFunctionsWithClusterAlternativesVisitor(const IdentifierResolveScope & scope);

    void visitImpl(const QueryTreeNodePtr & node);

    bool needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child);

    /// Whether the query may have `IN` with a subquery (`x IN (SELECT ...)`, `x IN t`, `x IN cte`), which a cluster engine would
    /// execute on every replica. `EXISTS (subquery)` counts where it is rewritten to `IN` (`execute_exists_as_scalar_subquery = 0`).
    [[nodiscard]] bool mayHaveInWithSubquery() const { return has_in_with_subquery; }

    [[nodiscard]] bool shouldReplaceWithClusterAlternatives() const
    {
        return subquery_count <= 1 && !has_join && ((table_count + table_function_count) == 1 || (table_function_count == 0));
    }

private:
    /// The aliases of a scope, as the analyzer resolves identifiers through them.
    struct AliasScope
    {
        const ScopeAliases * aliases = nullptr;
        bool exists_is_rewritten_to_in = false;
    };

    using NodeSet = std::unordered_set<const IQueryTreeNode *>;

    /// A visitor of `subquery`, a scope of its own, inside the scopes of `parent`.
    TableFunctionsWithClusterAlternativesVisitor(const TableFunctionsWithClusterAlternativesVisitor & parent, const QueryNode & subquery);

    /// A visitor of an expression bound to an alias of `parent.alias_scopes[first_scope]`, which is resolved in that scope.
    TableFunctionsWithClusterAlternativesVisitor(const TableFunctionsWithClusterAlternativesVisitor & parent, size_t first_scope);

    /// Visit the expression bound to the alias `name`, if any, for the `IN` that it may bring in.
    void visitAliasedExpression(const String & name);

    [[nodiscard]] bool mayBeSubquery(const QueryTreeNodePtr & set_node) const;
    [[nodiscard]] bool aliasMayBeSubquery(String name) const;

    void visitSQLUserDefinedFunction(const String & function_name, std::unordered_set<String> & functions_in_expansion);
    void visitSQLUserDefinedFunctionBody(
        const ASTPtr & ast, const std::unordered_set<String> & parameter_names, std::unordered_set<String> & functions_in_expansion);
    [[nodiscard]] bool astMayBeSubquery(const ASTPtr & ast, const std::unordered_set<String> & parameter_names) const;

    /// `with_in`: take the `IN` found by `other`, `with_counts`: its tables, subqueries and joins.
    void merge(const TableFunctionsWithClusterAlternativesVisitor & other, bool with_in, bool with_counts = true);

    [[nodiscard]] bool existsIsRewrittenToIn() const { return alias_scopes.front().exists_is_rewritten_to_in; }

    /// The aliases of the scope of the visited query, then of the parent scopes visible from it.
    std::vector<AliasScope> alias_scopes;
    /// The aliases of the `WITH` section inherited by subqueries with `enable_scopes_for_with_statement = 0`.
    const ScopeAliases * global_with_aliases = nullptr;
    std::shared_ptr<ScopeAliases> own_aliases;
    std::shared_ptr<ScopeAliases> own_global_with_aliases;
    /// The aliased expressions already visited, shared by all the visitors of the query.
    std::shared_ptr<NodeSet> visited_aliased_expressions;

    size_t table_count = 0;
    size_t table_function_count = 0;
    // Number of subqueries that appear
    size_t subquery_count = 0;

    bool has_join = false;
    bool has_in_with_subquery = false;
};

}
