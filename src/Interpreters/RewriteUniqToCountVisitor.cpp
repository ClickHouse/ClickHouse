#include <Interpreters/RewriteUniqToCountVisitor.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/parseQuery.h>


namespace DB
{

using Aliases = std::unordered_map<String, ASTPtr>;

namespace
{

bool matchFnUniq(const String & name)
{
    return name == "uniq" || name == "uniqHLL12" || name == "uniqExact" || name == "uniqTheta" || name == "uniqCombined"
        || name == "uniqCombined64";
}

bool expressionEquals(const ASTPtr & lhs, const ASTPtr & rhs, const Aliases & alias)
{
    if (lhs->getTreeHash(/*ignore_aliases=*/ true) == rhs->getTreeHash(/*ignore_aliases=*/ true))
        return true;

    const auto * lhs_idf = lhs->as<ASTIdentifier>();
    const auto * rhs_idf = rhs->as<ASTIdentifier>();
    if (lhs_idf && rhs_idf)
    {
        /// compound identifiers, such as: <t.name, name>
        if (lhs_idf->shortName() == rhs_idf->shortName())
            return true;

        /// translate alias
        if (alias.contains(lhs_idf->shortName()))
            lhs_idf = alias.find(lhs_idf->shortName())->second->as<ASTIdentifier>();

        if (alias.contains(rhs_idf->shortName()))
            rhs_idf = alias.find(rhs_idf->shortName())->second->as<ASTIdentifier>();

        if (lhs_idf && rhs_idf && lhs_idf->shortName() == rhs_idf->shortName())
            return true;
    }

    return false;
}

bool expressionListEquals(const ASTExpressionList * lhs, const ASTExpressionList * rhs, const Aliases & alias)
{
    if (!lhs || !rhs)
        return false;
    if (lhs->children.size() != rhs->children.size())
        return false;
    for (size_t i = 0; i < lhs->children.size(); i++)
    {
        if (!expressionEquals(lhs->children[i], rhs->children[i], alias))
            return false;
    }
    return true;
}

/// Test whether lhs contains all expressions in rhs.
bool expressionListContainsAll(const ASTExpressionList * lhs, const ASTExpressionList * rhs, const Aliases & alias)
{
    if (!lhs || !rhs)
        return false;
    if (lhs->children.size() < rhs->children.size())
        return false;
    for (const auto & re : rhs->children)
    {
        auto predicate = [&re, &alias](const ASTPtr & le) { return expressionEquals(le, re, alias); };
        if (std::find_if(lhs->children.begin(), lhs->children.end(), predicate) == lhs->children.end())
            return false;
    }
    return true;
}

}

void RewriteUniqToCountMatcher::visit(ASTPtr & ast, Data & /*data*/)
{
    const auto * selectq = ast->as<ASTSelectQuery>();
    if (!selectq || !selectq->tables() || selectq->tables()->children.size() != 1)
        return;
    auto expr_list = selectq->select();
    if (!expr_list || expr_list->children.size() != 1)
        return;
    const auto * func = expr_list->children[0]->as<ASTFunction>();
    if (!func || !matchFnUniq(func->name))
        return;
    const auto * uniq_arguments = func->arguments ? func->arguments->as<ASTExpressionList>() : nullptr;
    /// `uniq` does not count a NULL, but an argument-less `count()` counts the row that
    /// `SELECT DISTINCT` or `GROUP BY` emits for it, so `uniq(x)` becomes `count(x)`, which skips a
    /// NULL exactly like `uniq` does. A multi-argument `uniq(x, y)` has no such counterpart - it
    /// skips a row where any of the arguments is NULL - and this visitor runs before the tables are
    /// resolved, so it cannot tell whether an argument is NULL-able and has to decline.
    if (!uniq_arguments || uniq_arguments->children.size() != 1)
        return;
    if (selectq->tables()->as<ASTTablesInSelectQuery>()->children[0]->as<ASTTablesInSelectQueryElement>()->children.size() != 1)
        return;
    const auto * table_expr = selectq->tables()
                            ->as<ASTTablesInSelectQuery>()
                            ->children[0]
                            ->as<ASTTablesInSelectQueryElement>()
                            ->children[0]
                            ->as<ASTTableExpression>();
    if (!table_expr || table_expr->children.size() != 1 || !table_expr->subquery)
        return;
    const auto * subquery = table_expr->subquery->as<ASTSubquery>();
    if (!subquery)
        return;
    const auto * sub_selectq = subquery->children[0]
                             ->as<ASTSelectWithUnionQuery>()->children[0]
                             ->as<ASTExpressionList>()->children[0]
                             ->as<ASTSelectQuery>();
    if (!sub_selectq)
        return;
    auto sub_expr_list = sub_selectq->select();
    if (!sub_expr_list)
        return;

    /// collect subquery select expressions alias
    Aliases alias;
    for (const auto & expr : sub_expr_list->children)
    {
        if (!expr->tryGetAlias().empty())
            alias.insert({expr->tryGetAlias(), expr});
    }

    /// Whether query matches 'SELECT uniq(x ...) FROM (SELECT DISTINCT x ...)'
    auto match_subquery_with_distinct = [&]() -> bool
    {
        if (!sub_selectq->distinct)
            return false;
        /// uniq expression list == subquery group by expression list
        if (!expressionListEquals(uniq_arguments, sub_expr_list->as<ASTExpressionList>(), alias))
            return false;
        return true;
    };

    /// Whether query matches 'SELECT uniq(x ...) FROM (SELECT x ... GROUP BY x ...)'
    auto match_subquery_with_group_by = [&]() -> bool
    {
        auto group_by = sub_selectq->groupBy();
        if (!group_by)
            return false;
        /// These modifiers emit rows beyond one per group - the super-aggregate "total" rows -
        /// which `count()` would count as additional distinct values.
        if (sub_selectq->group_by_with_rollup || sub_selectq->group_by_with_cube
            || sub_selectq->group_by_with_totals || sub_selectq->group_by_with_grouping_sets)
            return false;
        /// uniq expression list == subquery group by expression list
        if (!expressionListEquals(uniq_arguments, group_by->as<ASTExpressionList>(), alias))
            return false;
        /// subquery select expression list must contain all columns in uniq expression list
        if (!expressionListContainsAll(sub_expr_list->as<ASTExpressionList>(), uniq_arguments, alias))
            return false;
        return true;
    };

    if (match_subquery_with_distinct() || match_subquery_with_group_by())
    {
        auto main_alias = expr_list->children[0]->tryGetAlias();
        auto count_function = makeASTFunction("count", uniq_arguments->children[0]->clone());
        count_function->setAlias(main_alias);
        expr_list->assumeMutableRef().children[0] = std::move(count_function);
    }
}

}
