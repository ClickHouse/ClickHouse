#pragma once

#include <Analyzer/Identifier.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Resolve/ScopeAliases.h>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>

#include <memory>
#include <optional>
#include <unordered_set>
#include <vector>

namespace DB
{

struct IdentifierResolveScope;
class LambdaNode;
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
    /// `x IN t` counts only if there is a table, a CTE or a table expression `t`, as otherwise `t` is a column. Computed only
    /// with `parallel_replicas_allow_in_with_subquery = 0` and `parallel_replicas_for_cluster_engines = 1`.
    [[nodiscard]] bool mayHaveInWithSubquery() const;

    [[nodiscard]] bool shouldReplaceWithClusterAlternatives() const
    {
        return subquery_count <= 1 && !has_join && ((table_count + table_function_count) == 1 || (table_function_count == 0));
    }

private:
    /// The aliases of a scope, as the analyzer resolves identifiers through them, and the arguments of a lambda scope.
    struct AliasScope
    {
        const ScopeAliases * aliases = nullptr;
        const NameSet * lambda_arguments = nullptr;
        bool exists_is_rewritten_to_in = false;
    };

    /// The same as `IdentifierLookupContext`: an identifier is an expression or a lambda, a function name is a lambda.
    enum class AliasLookup : uint8_t
    {
        Expression,
        Function,
    };

    using NodeSet = std::unordered_set<const IQueryTreeNode *>;

    /// A visitor of `subquery`, a scope of its own, inside the scopes of `parent`.
    TableFunctionsWithClusterAlternativesVisitor(const TableFunctionsWithClusterAlternativesVisitor & parent, const QueryNode & subquery);

    /// A visitor of an expression bound to an alias of `parent.alias_scopes[first_scope]`, which is resolved in that scope.
    TableFunctionsWithClusterAlternativesVisitor(const TableFunctionsWithClusterAlternativesVisitor & parent, size_t first_scope);

    /// A visitor of the body of `lambda`, a scope of its own, inside the scopes of `parent`.
    TableFunctionsWithClusterAlternativesVisitor(const TableFunctionsWithClusterAlternativesVisitor & parent, const LambdaNode & lambda);

    /// Visit the expression bound to the alias `name`, if any, for the `IN` that it may bring in. Returns whether `name` is
    /// bound to an alias or to a lambda argument.
    bool visitAliasedExpression(const String & name, AliasLookup lookup);

    /// The SQL user-defined function that `argument` names where the analyzer turns the name of a function into a call to it.
    [[nodiscard]] String getSQLUserDefinedFunctionReference(const QueryTreeNodePtr & argument) const;
    [[nodiscard]] String getSQLUserDefinedFunctionReference(const ASTPtr & argument, const NameSet & parameter_names) const;
    /// Whether `name` is bound to an alias or to a lambda argument.
    [[nodiscard]] bool isBound(const String & name) const;
    [[nodiscard]] bool isHigherOrderFunction(const String & function_name) const;

    void visitSetOfIn(const QueryTreeNodePtr & set_node);
    void visitSetOfIn(const ASTPtr & ast, const NameSet & parameter_names);
    [[nodiscard]] std::optional<Identifier> getPossibleTable(Identifier identifier) const;
    [[nodiscard]] bool mayBeTable(const Identifier & identifier, const ContextPtr & identifier_context) const;

    void visitSQLUserDefinedFunction(const String & function_name, const NameSet & enclosing_parameter_names = {});
    void visitSQLUserDefinedFunctionBody(const ASTPtr & ast, const NameSet & parameter_names);

    /// `with_in`: take the `IN` found by `other`, `with_counts`: its tables, subqueries and joins.
    void merge(const TableFunctionsWithClusterAlternativesVisitor & other, bool with_in, bool with_counts = true);

    [[nodiscard]] bool existsIsRewrittenToIn() const { return alias_scopes.front().exists_is_rewritten_to_in; }

    /// The aliases of the scope of the visited query, then of the parent scopes visible from it.
    std::vector<AliasScope> alias_scopes;
    /// The aliases of the `WITH` section inherited by subqueries with `enable_scopes_for_with_statement = 0`.
    const ScopeAliases * global_with_aliases = nullptr;
    std::shared_ptr<ScopeAliases> own_aliases;
    std::shared_ptr<ScopeAliases> own_global_with_aliases;
    std::shared_ptr<NameSet> own_lambda_arguments;
    /// The context of the innermost query scope.
    ContextPtr context;
    /// The aliased expressions already visited, shared by all the visitors of the query.
    std::shared_ptr<NodeSet> visited_aliased_expressions;
    /// The names of the CTEs and the aliases of the table expressions of the query and of its parent scopes, shared by all
    /// the visitors of the query.
    std::shared_ptr<NameSet> table_expression_names;
    /// Whether to look for `IN` with a subquery, or only count the tables, subqueries and joins.
    bool analyze_in = false;
    /// The SQL user-defined functions whose bodies this visitor has visited, with the parameters of the enclosing functions.
    NameSet visited_sql_user_defined_functions;

    size_t table_count = 0;
    size_t table_function_count = 0;
    // Number of subqueries that appear
    size_t subquery_count = 0;

    bool has_join = false;
    bool has_in_with_subquery = false;
    /// The identifiers on the right side of `IN` that are a subquery if they name a table, with the context they are resolved in.
    std::vector<std::pair<Identifier, ContextPtr>> possible_tables_of_in;
};

}
