#include <Interpreters/ApplyWithGlobalVisitor.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Common/checkStackSize.h>


namespace DB
{

void ApplyWithGlobalVisitor::visit(
    ASTSelectQuery & select,
    const std::map<String, ASTPtr> & exprs,
    const ASTPtr & with_expression_list,
    bool recursive_with,
    ExpandedASTBudget & budget)
{
    auto with = select.with();
    if (with)
    {
        std::set<String> current_names;
        for (const auto & child : with->children)
        {
            if (const auto * ast_with_alias = dynamic_cast<const ASTWithAlias *>(child.get()))
                current_names.insert(ast_with_alias->alias);
        }
        for (const auto & with_alias : exprs)
        {
            if (!current_names.contains(with_alias.first))
                with->assumeMutableRef().children.push_back(budget.clone(with_alias.second));
        }
    }
    else
    {
        select.setExpression(ASTSelectQuery::Expression::WITH, budget.clone(with_expression_list));
        /// `recursive_with` describes the WITH list, not the SELECT that holds it, so a branch receiving a copy of
        /// the list receives the flag too. Setting it only here keeps `recursive_with` implying `with() != nullptr`.
        select.recursive_with = recursive_with;
    }
}

void ApplyWithGlobalVisitor::visit(
    ASTSelectWithUnionQuery & selects,
    const std::map<String, ASTPtr> & exprs,
    const ASTPtr & with_expression_list,
    bool recursive_with,
    ExpandedASTBudget & budget)
{
    for (const auto & select : selects.list_of_selects->children)
    {
        if (ASTSelectWithUnionQuery * node_union = select->assumeMutableRef().as<ASTSelectWithUnionQuery>())
        {
            visit(*node_union, exprs, with_expression_list, recursive_with, budget);
        }
        else if (ASTSelectQuery * node_select = select->assumeMutableRef().as<ASTSelectQuery>())
        {
            visit(*node_select, exprs, with_expression_list, recursive_with, budget);
        }
        else if (ASTSelectIntersectExceptQuery * node_intersect_except = select->assumeMutableRef().as<ASTSelectIntersectExceptQuery>())
        {
            visit(*node_intersect_except, exprs, with_expression_list, recursive_with, budget);
        }
    }
}

void ApplyWithGlobalVisitor::visit(
    ASTSelectIntersectExceptQuery & selects,
    const std::map<String, ASTPtr> & exprs,
    const ASTPtr & with_expression_list,
    bool recursive_with,
    ExpandedASTBudget & budget)
{
    auto selects_list = selects.getListOfSelects();
    for (auto & select : selects_list)
    {
        if (ASTSelectWithUnionQuery * node_union = select->assumeMutableRef().as<ASTSelectWithUnionQuery>())
        {
            visit(*node_union, exprs, with_expression_list, recursive_with, budget);
        }
        else if (ASTSelectQuery * node_select = select->assumeMutableRef().as<ASTSelectQuery>())
        {
            visit(*node_select, exprs, with_expression_list, recursive_with, budget);
        }
        else if (ASTSelectIntersectExceptQuery * node_intersect_except = select->assumeMutableRef().as<ASTSelectIntersectExceptQuery>())
        {
            visit(*node_intersect_except, exprs, with_expression_list, recursive_with, budget);
        }
    }
}

void ApplyWithGlobalVisitor::visit(ASTPtr & ast, size_t max_expanded_ast_elements)
{
    ExpandedASTBudget budget(max_expanded_ast_elements, *ast);
    visit(ast, budget);
}

void ApplyWithGlobalVisitor::visit(ASTPtr & ast, ExpandedASTBudget & budget)
{
    checkStackSize();

    if (ASTSelectWithUnionQuery * node_union = ast->assumeMutableRef().as<ASTSelectWithUnionQuery>())
    {
        /// A parenthesized first operand with its own `SETTINGS` clause keeps its single-SELECT
        /// `ASTSelectWithUnionQuery` wrapper (see `ParserUnionQueryElement`), so look through such wrappers:
        /// the wrapper is only the boundary of that clause and must not stop `WITH` propagation.
        const IAST * first_operand = node_union->list_of_selects->children[0].get();
        while (const auto * wrapper = typeid_cast<const ASTSelectWithUnionQuery *>(first_operand))
        {
            if (wrapper->list_of_selects->children.size() != 1)
                break;
            first_operand = wrapper->list_of_selects->children[0].get();
        }

        if (const auto * first_select = typeid_cast<const ASTSelectQuery *>(first_operand))
        {
            ASTPtr with_expression_list = first_select->with();
            if (with_expression_list)
            {
                const bool recursive_with = first_select->recursive_with;
                std::map<String, ASTPtr> exprs;
                for (const auto & child : with_expression_list->children)
                {
                    if (const auto * ast_with_alias = dynamic_cast<const ASTWithAlias *>(child.get()))
                        exprs[ast_with_alias->alias] = child;
                }
                for (auto it = node_union->list_of_selects->children.begin() + 1; it != node_union->list_of_selects->children.end(); ++it)
                {
                    if (auto * union_child = (*it)->assumeMutableRef().as<ASTSelectWithUnionQuery>())
                        visit(*union_child, exprs, with_expression_list, recursive_with, budget);
                    else if (auto * select_child = (*it)->assumeMutableRef().as<ASTSelectQuery>())
                        visit(*select_child, exprs, with_expression_list, recursive_with, budget);
                    else if (auto * intersect_except_child = (*it)->assumeMutableRef().as<ASTSelectIntersectExceptQuery>())
                        visit(*intersect_except_child, exprs, with_expression_list, recursive_with, budget);
                }
            }
        }

        /*
         * We need to visit all children recursively because the WITH statement may appear in the subquery at the nested level.
         * Behavior of `WITH ... UNION ALL ...` should be the same at the top level and inside the subquery.
         *
         * For example:
         * SELECT * FROM (WITH (SELECT ... ) AS t SELECT ... UNION ALL SELECT ...)
         *                ^^^^^^^^^^^^     should be visited     ^^^^^^^^^^^^^^^^
         * or inside `WHERE .. IN` clause:
         * SELECT * FROM ... WHERE x IN (WITH (SELECT ... ) AS t SELECT ... UNION ALL SELECT ...)
         */
        for (auto & child : node_union->list_of_selects->assumeMutableRef().children)
            visit(child, budget);
    }
    else
    {
        // Other non-SELECT queries that contains SELECT children, such as EXPLAIN or INSERT
        for (auto & child : ast->assumeMutableRef().children)
            visit(child, budget);
    }
}

}
