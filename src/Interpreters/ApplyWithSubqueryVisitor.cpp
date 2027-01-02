#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Parsers/StorageID.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ASTLiteral.h>
#include <Common/SettingSource.h>
#include <Common/checkStackSize.h>
#include <Core/Settings.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool asterisk_include_alias_columns;
    extern const SettingsBool asterisk_include_materialized_columns;
    extern const SettingsBool asterisk_include_virtual_columns;
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsBool enable_scopes_for_with_statement;
    extern const SettingsUInt64 max_expanded_ast_elements;
}

/// A name is looked up in an enclosing scope only while `enable_global_with_statement` holds in the
/// subquery's own context, so a CTE name that a subquery does not see is a table name there.
/// The clause is clamped rather than rejected, so a subquery cannot widen the reader's constraints,
/// and it is applied to a copy, so the AST keeps the clause as written. This mirrors
/// `applyQueryLevelSettings` in `QueryTreeBuilder`, including `SETTINGS name = DEFAULT`, which is
/// parsed into `default_settings` rather than `changes`.
ContextPtr ApplyWithSubqueryVisitor::getSubqueryContext(const ASTPtr & settings_ast, const ContextPtr & context)
{
    if (!settings_ast)
        return context;

    const auto & set_query = settings_ast->as<const ASTSetQuery &>();
    auto subquery_context = Context::createCopy(context);
    subquery_context->applyNestedQuerySettingsClamped(set_query.changes, set_query.default_settings);
    return subquery_context;
}

/// A trailing `SETTINGS` clause of a set operation with several operands is query-level: it applies
/// to every operand, not only to the last one, where `ParserSelectQuery` leaves it. This mirrors
/// `QueryTreeBuilder::buildSelectWithUnionExpression`, so an element is substituted into an operand
/// exactly when the analyzer resolves the name there as that element.
ContextPtr ApplyWithSubqueryVisitor::getSetOperationContext(const ASTs & operands, const ASTPtr & settings_ast, const ContextPtr & context)
{
    ContextPtr result = getSubqueryContext(settings_ast, context);
    /// The clause may be nested into `INTERSECT` / `EXCEPT` nodes as the last operand of each, but not into
    /// a parenthesized operand, which keeps its clause to itself.
    if (operands.size() > 1)
        result = getSubqueryContext(ASTSelectIntersectExceptQuery::getTrailingSettings(operands.back()), result);
    return result;
}

namespace
{

/// Whether `name` is one of the two tables that the recursive members of the common table expression
/// `keyed_cte_name` with `USING KEY` read: the working table and the accumulated state.
bool isTableOfKeyedRecursiveCTE(const String & keyed_cte_name, const String & name)
{
    return !keyed_cte_name.empty() && (name == keyed_cte_name || name == keyed_cte_name + "_settled");
}

}

void ApplyWithSubqueryVisitor::visit(ASTPtr & ast, size_t max_expanded_ast_elements)
{
    ExpandedASTBudget budget(max_expanded_ast_elements, *ast);
    Data data;
    data.budget = &budget;
    visit(ast, data);
}

void ApplyWithSubqueryVisitor::visit(ASTPtr & ast, ContextPtr context, ExpandedASTBudget & budget, UnexpandedWith * unexpanded_with)
{
    Data data;
    data.context = std::move(context);
    data.budget = &budget;
    data.unexpanded_with = unexpanded_with;
    visit(ast, data);
}

void ApplyWithSubqueryVisitor::visit(ASTSelectQuery & select, size_t max_expanded_ast_elements)
{
    ExpandedASTBudget budget(max_expanded_ast_elements, select);
    Data data;
    data.budget = &budget;
    visit(select, data);
}

void ApplyWithSubqueryVisitor::visit(ASTSelectWithUnionQuery & select, size_t max_expanded_ast_elements)
{
    ExpandedASTBudget budget(max_expanded_ast_elements, select);
    visit(select, budget);
}

void ApplyWithSubqueryVisitor::visit(ASTSelectWithUnionQuery & select, ExpandedASTBudget & budget)
{
    Data data;
    data.budget = &budget;
    visit(select, data);
}

void ApplyWithSubqueryVisitor::visit(ASTPtr & ast, const Data & data)
{
    checkStackSize();

    if (auto * node_select = ast->as<ASTSelectQuery>())
        visit(*node_select, data);
    else if (auto * node_union = ast->as<ASTSelectWithUnionQuery>())
        visit(*node_union, data);
    else if (auto * node_intersect_except = ast->as<ASTSelectIntersectExceptQuery>())
    {
        Data operand_data = data;
        if (data.context)
            operand_data.context = getSetOperationContext(node_intersect_except->getListOfSelects(), nullptr, data.context);
        visitSetOperationOperands(ast->children, operand_data);
    }
    else
    {
        for (auto & child : ast->children)
            visit(child, data);
        if (data.unexpanded_with)
            return;
        if (auto * node_func = ast->as<ASTFunction>())
            visit(*node_func, data);
        else if (auto * node_table = ast->as<ASTTableExpression>())
            visit(*node_table, data);
    }
}

void ApplyWithSubqueryVisitor::visit(ASTSelectQuery & ast, const Data & data)
{
    /// Both marks are about this select query, not about the ones inside it. A body that is a single
    /// select query is not recursive, so nothing in it reads the tables of a recursive member.
    if (!data.keyed_body_of.empty() || !data.keyed_recursive_member_of.empty())
    {
        Data select_data = data;
        select_data.keyed_body_of.clear();
        select_data.keyed_recursive_member_of.clear();
        visitSelectQuery(ast, select_data, data.keyed_recursive_member_of);
    }
    else
        visitSelectQuery(ast, data, {});
}

void ApplyWithSubqueryVisitor::visitSelectQuery(ASTSelectQuery & ast, const Data & data, const String & keyed_recursive_member_of)
{
    /// The elements this select declares itself are registered below either way: only the inherited
    /// ones are out of scope here.
    std::optional<Data> scope_data;
    if (data.context)
    {
        scope_data = data;
        scope_data->context = getSubqueryContext(ast.settings(), data.context);
        const auto & scope_settings = scope_data->context->getSettingsRef();
        if (data.unexpanded_with)
        {
            /// Collect only the settings. `AddDefaultDatabaseVisitor` resolves names after
            /// seeing the complete scope, including later aliases that hide outer declarations.
            data.unexpanded_with->scopes.emplace(&ast, UnexpandedWith::Scope{
                .isolated = !scope_settings[Setting::enable_global_with_statement],
                .copy_with_aliases = !scope_settings[Setting::enable_scopes_for_with_statement],
                .include_alias_columns = scope_settings[Setting::asterisk_include_alias_columns],
                .include_materialized_columns = scope_settings[Setting::asterisk_include_materialized_columns],
                .include_virtual_columns = scope_settings[Setting::asterisk_include_virtual_columns],
            });
            for (auto & child : ast.children)
                visit(child, *scope_data);
            return;
        }
        /// A common table expression is reached by looking into an enclosing scope, so a select that does
        /// not look there cannot name one. An expression alias declared with scopes disabled is instead
        /// copied down, and a select reads that copy when it disables them too.
        if (!scope_settings[Setting::enable_global_with_statement])
        {
            scope_data->subqueries.clear();
            scope_data->literals.clear();
        }
        if (!scope_settings[Setting::enable_scopes_for_with_statement])
        {
            for (const auto & [name, node] : scope_data->exported_literals)
                scope_data->literals[name] = node;
        }
    }
    const Data & scope = scope_data ? *scope_data : data;

    std::optional<Data> new_data;
    if (auto with = ast.with())
    {
        for (auto & child : with->children)
        {
            auto * ast_with_elem = child->as<ASTWithElement>();
            if (ast_with_elem && ast_with_elem->key_columns)
            {
                /// The recursive members of the body read the working table and the accumulated state.
                Data keyed_body_data = new_data ? *new_data : scope;
                keyed_body_data.keyed_body_of = ast_with_elem->name;
                visit(child, keyed_body_data);
            }
            else
                visit(child, new_data ? *new_data : scope);

            auto child_alias = child->tryGetAlias();
            if (ast_with_elem || !child_alias.empty())
            {
                if (!new_data)
                    new_data = scope;
                /// A copy of the body of a recursive common table expression with `USING KEY` would lose the key:
                /// it is declared by the `WITH` element, not by the body, so the copy would be evaluated as an
                /// ordinary recursive common table expression. Keep the references to it as they are, but still let
                /// the name hide a common table expression of the same name of an enclosing query.
                if (ast_with_elem)
                {
                    /// In the scope of a recursive member the two tables it reads have priority over what the
                    /// member declares itself, so such a declaration is not reachable by its name.
                    if (!isTableOfKeyedRecursiveCTE(keyed_recursive_member_of, ast_with_elem->name))
                    {
                        /// A copy does not carry MATERIALIZED, so marking the copy of a materialized element would bypass
                        /// the refusal of a materialized recursive CTE: such a copy is left unmarked.
                        bool recursive_with = ast.recursive_with && !ast_with_elem->is_materialized;
                        new_data->subqueries[ast_with_elem->name]
                            = {ast_with_elem->key_columns ? nullptr : ast_with_elem->subquery, recursive_with};
                    }
                }
                else
                {
                    new_data->literals[child_alias] = child;
                    if (new_data->context && !new_data->context->getSettingsRef()[Setting::enable_scopes_for_with_statement])
                        new_data->exported_literals[child_alias] = child;
                }
            }
        }
    }

    for (auto & child : ast.children)
    {
        if (child != ast.with())
            visit(child, new_data ? *new_data : scope);
    }
}

void ApplyWithSubqueryVisitor::visit(ASTSelectWithUnionQuery & ast, const Data & data)
{
    Data operand_data = data;
    if (data.context && ast.list_of_selects)
        operand_data.context = getSetOperationContext(ast.list_of_selects->children, ast.settings_ast, data.context);
    for (auto & child : ast.children)
    {
        if (child == ast.list_of_selects)
            visitSetOperationOperands(child->children, operand_data);
        else
            visit(child, operand_data);
    }
}

/// The operands of a set operation are visited alike, unless it is the body of a common table expression with
/// `USING KEY`. Then, by the rule of `QueryTreeBuilder`, the first operand is the seed and the others are the
/// recursive members. Only the recursive members read the working table as `<name>` and the accumulated state
/// as `<name>_settled`, which hide the common table expressions of the same names there, like the analyzer
/// resolves them.
void ApplyWithSubqueryVisitor::visitSetOperationOperands(ASTs & operands, const Data & data)
{
    /// A single operand is a query in parentheses: the marks are about what is inside it.
    if (operands.size() == 1 || (data.keyed_body_of.empty() && data.keyed_recursive_member_of.empty()))
    {
        for (auto & operand : operands)
            visit(operand, data);
        return;
    }

    /// A recursive member that is a set operation itself: each of its operands has a scope of its own.
    Data operand_data = data;
    operand_data.keyed_recursive_member_of.clear();
    if (data.keyed_body_of.empty())
    {
        for (auto & operand : operands)
            visit(operand, operand_data);
        return;
    }

    operand_data.keyed_body_of.clear();
    visit(operands.front(), operand_data);

    operand_data.subqueries[data.keyed_body_of] = {};
    operand_data.subqueries[data.keyed_body_of + "_settled"] = {};
    operand_data.keyed_recursive_member_of = data.keyed_body_of;
    for (size_t i = 1; i < operands.size(); ++i)
        visit(operands[i], operand_data);
}

void ApplyWithSubqueryVisitor::visit(ASTTableExpression & table, const Data & data)
{
    if (table.database_and_table_name)
    {
        auto table_id = table.database_and_table_name->as<ASTTableIdentifier>()->getTableId();
        if (table_id.database_name.empty())
        {
            auto subquery_it = data.subqueries.find(table_id.table_name);
            if (subquery_it != data.subqueries.end() && subquery_it->second.ast)
            {
                auto old_alias = table.database_and_table_name->tryGetAlias();
                /// The table name is still part of the query here, as `replace` expects: it may count the query
                /// for the first time and then refund the table name, which must not be refunded if it was never counted.
                auto new_subquery = data.budget->replace(table.database_and_table_name, subquery_it->second.ast);
                table.children.clear();
                table.database_and_table_name.reset();
                table.subquery = new_subquery;
                auto & subquery = table.subquery->as<ASTSubquery &>();
                subquery.cte_name = table_id.table_name;
                subquery.recursive_with = subquery_it->second.recursive_with;
                if (!old_alias.empty())
                    table.subquery->setAlias(old_alias);
                table.children.emplace_back(table.subquery);
            }
        }
    }
}

void ApplyWithSubqueryVisitor::visit(ASTFunction & func, const Data & data)
{
    /// Special CTE case, where the right argument of IN is alias (ASTIdentifier) from WITH clause.
    if (checkFunctionIsInOrGlobalInOperator(func))
    {
        auto & ast = func.arguments->children.at(1);
        if (const auto * identifier = ast->as<ASTIdentifier>())
        {
            if (identifier->isShort())
            {
                /// Clang-tidy is wrong on this line, because `func.arguments->children.at(1)` gets replaced before last use of `name`.
                auto name = identifier->shortName();  // NOLINT

                auto subquery_it = data.subqueries.find(name);
                if (subquery_it != data.subqueries.end())
                {
                    /// A null body is a recursive common table expression with `USING KEY`, which is not expanded.
                    if (!subquery_it->second.ast)
                        return;
                    auto old_alias = func.arguments->children[1]->tryGetAlias();
                    func.arguments->children[1] = data.budget->replace(func.arguments->children[1], subquery_it->second.ast);
                    auto & subquery = func.arguments->children[1]->as<ASTSubquery &>();
                    subquery.cte_name = name;
                    subquery.recursive_with = subquery_it->second.recursive_with;
                    if (!old_alias.empty())
                        func.arguments->children[1]->setAlias(old_alias);
                }
                else
                {
                    auto literal_it = data.literals.find(name);
                    if (literal_it != data.literals.end())
                    {
                        auto old_alias = func.arguments->children[1]->tryGetAlias();
                        func.arguments->children[1] = data.budget->replace(func.arguments->children[1], literal_it->second);
                        if (!old_alias.empty())
                            func.arguments->children[1]->setAlias(old_alias);
                    }
                }
            }
        }
    }
    /// Rewrite dictionary name in dictGet*()
    else if (functionIsDictGet(func.name) && !func.arguments->children.empty())
    {
        auto & dict_name_arg = func.arguments->children.at(0);
        if (const auto * identifier = dict_name_arg->as<ASTIdentifier>(); identifier && identifier->isShort())
        {
            auto name = identifier->shortName();

            auto literal_it = data.literals.find(name);
            if (literal_it != data.literals.end())
            {
                auto old_alias = dict_name_arg->tryGetAlias();
                dict_name_arg = data.budget->replace(dict_name_arg, literal_it->second);
                /// Always reset the alias name, otherwise the aliases will not match after AddDefaultDatabaseVisitor
                dict_name_arg->setAlias(old_alias);
            }
        }
    }
}

}
