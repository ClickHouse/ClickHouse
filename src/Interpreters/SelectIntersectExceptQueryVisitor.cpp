#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Common/typeid_cast.h>
#include <Core/SettingsEnums.h>
#include <Parsers/SelectUnionMode.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int EXPECTED_ALL_OR_DISTINCT;
}

/*
 * Note: there is a difference between intersect and except behaviour.
 * `intersect` is supposed to be a part of the last SelectQuery, i.e. the sequence with no parenthesis:
 * select 1 union all select 2 except select 1 intersect 2 except select 2 union distinct select 5;
 * is interpreted as:
 * select 1 union all select 2 except (select 1 intersect 2) except select 2 union distinct select 5;
 * Whereas `except` is applied to all left union part like:
 * (((select 1 union all select 2) except (select 1 intersect 2)) except select 2) union distinct select 5;
**/

void SelectIntersectExceptQueryMatcher::visit(ASTPtr & ast, Data & data)
{
    /// Skip already-normalized union queries: `NormalizeSelectWithUnionQueryMatcher`
    /// flattens inner `UNION ALL` / `UNION DISTINCT` children into the parent's
    /// `list_of_selects` without updating `list_of_modes`, so on a normalized AST
    /// `list_of_modes.size() + 1 == list_of_selects->children.size()` no longer
    /// holds. A normalized AST also cannot contain `INTERSECT` or `EXCEPT` modes
    /// (`NormalizeSelectWithUnionQueryMatcher` only sets `union_mode` to
    /// `UNION_ALL` or `UNION_DISTINCT`), so this matcher has nothing to do.
    /// Mirrors the early-return check in `NormalizeSelectWithUnionQueryMatcher::visit`.
    if (auto * select_union = ast->assumeMutableRef().as<ASTSelectWithUnionQuery>(); select_union && !select_union->is_normalized)
        visit(*select_union, data);
}

void SelectIntersectExceptQueryMatcher::visit(ASTSelectWithUnionQuery & ast, Data & data)
{
    auto union_modes = ast.list_of_modes;

    if (union_modes.empty())
        return;

    auto selects = ast.list_of_selects->children;

    if (union_modes.size() + 1 != selects.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incorrect ASTSelectWithUnionQuery (modes: {}, selects: {})",
                        union_modes.size(), selects.size());

    std::reverse(selects.begin(), selects.end());

    ASTs children = {selects.back()};
    selects.pop_back();
    SelectUnionModes modes;

    for (auto & mode : union_modes)
    {
        /// Rewrite intersect / except mode
        if (mode == SelectUnionMode::EXCEPT_DEFAULT)
        {
            if (data.except_default_mode == SetOperationMode::ALL)
                mode = SelectUnionMode::EXCEPT_ALL;
            else if (data.except_default_mode == SetOperationMode::DISTINCT)
                mode = SelectUnionMode::EXCEPT_DISTINCT;
            else
                throw Exception(ErrorCodes::EXPECTED_ALL_OR_DISTINCT,
                    "Expected ALL or DISTINCT after EXCEPT. Write `EXCEPT ALL` to keep duplicate rows or "
                    "`EXCEPT DISTINCT` to remove them, or set `except_default_mode` to choose what a bare "
                    "EXCEPT means");
        }
        else if (mode == SelectUnionMode::INTERSECT_DEFAULT)
        {
            if (data.intersect_default_mode == SetOperationMode::ALL)
                mode = SelectUnionMode::INTERSECT_ALL;
            else if (data.intersect_default_mode == SetOperationMode::DISTINCT)
                mode = SelectUnionMode::INTERSECT_DISTINCT;
            else
                throw Exception(ErrorCodes::EXPECTED_ALL_OR_DISTINCT,
                    "Expected ALL or DISTINCT after INTERSECT. Write `INTERSECT ALL` to keep duplicate rows "
                    "or `INTERSECT DISTINCT` to remove them, or set `intersect_default_mode` to choose what "
                    "a bare INTERSECT means");
        }

        switch (mode)
        {
            case SelectUnionMode::EXCEPT_ALL:
            case SelectUnionMode::EXCEPT_DISTINCT:
            {
                auto left = make_intrusive<ASTSelectWithUnionQuery>();
                left->union_mode = mode == SelectUnionMode::EXCEPT_ALL ? SelectUnionMode::UNION_ALL : SelectUnionMode::UNION_DISTINCT;

                /// The last operand on the left is followed by the right one, so its `SETTINGS` clause is not the
                /// trailing clause of the query: keep it from applying to the whole left side.
                ASTSelectIntersectExceptQuery::scopeNonTrailingSettings(children.back());

                auto left_selects = make_intrusive<ASTExpressionList>();
                left->list_of_selects = left_selects;
                left->children.push_back(left_selects);
                left_selects->children = std::move(children);

                left->list_of_modes = std::move(modes);
                modes = {};

                auto right = selects.back();
                selects.pop_back();

                auto except_node = make_intrusive<ASTSelectIntersectExceptQuery>();
                except_node->final_operator = mode == SelectUnionMode::EXCEPT_ALL
                    ? ASTSelectIntersectExceptQuery::Operator::EXCEPT_ALL
                    : ASTSelectIntersectExceptQuery::Operator::EXCEPT_DISTINCT;
                except_node->children = {left, right};

                children = {except_node};
                break;
            }
            case SelectUnionMode::INTERSECT_ALL:
            case SelectUnionMode::INTERSECT_DISTINCT:
            {
                bool from_except = false;
                const auto * except_ast = typeid_cast<const ASTSelectIntersectExceptQuery *>(children.back().get());
                if (except_ast
                    && (except_ast->final_operator == ASTSelectIntersectExceptQuery::Operator::EXCEPT_ALL
                        || except_ast->final_operator == ASTSelectIntersectExceptQuery::Operator::EXCEPT_DISTINCT))
                    from_except = true;

                ASTPtr left;
                if (from_except)
                {
                    left = std::move(children.back()->assumeMutableRef().children[1]);
                }
                else
                {
                    left = children.back();
                    children.pop_back();
                }

                auto right = selects.back();
                selects.pop_back();

                auto intersect_node = make_intrusive<ASTSelectIntersectExceptQuery>();
                intersect_node->final_operator = mode == SelectUnionMode::INTERSECT_ALL
                    ? ASTSelectIntersectExceptQuery::Operator::INTERSECT_ALL
                    : ASTSelectIntersectExceptQuery::Operator::INTERSECT_DISTINCT;
                intersect_node->children = {left, right};

                if (from_except)
                    children.back()->assumeMutableRef().children[1] = std::move(intersect_node);
                else
                    children.push_back(std::move(intersect_node));

                break;
            }
            default:
            {
                auto right = selects.back();
                selects.pop_back();
                children.emplace_back(std::move(right));
                modes.push_back(mode);
                break;
            }
        }
    }

    if (!selects.empty())
    {
        auto right = selects.back();
        selects.pop_back();
        children.emplace_back(std::move(right));
    }

    /// Only the last operand ends the query. A `SETTINGS` clause ending an `INTERSECT` / `EXCEPT` that is followed by
    /// other operands applies to the innermost such node it ends, as before the nesting: it must not be found by
    /// `ASTSelectIntersectExceptQuery::getTrailingSettings` from an enclosing node, as from `A EXCEPT ALL B INTERSECT ALL C`
    /// in `A EXCEPT ALL B INTERSECT ALL C SETTINGS x = 1 UNION ALL D`, or from the union that
    /// `NormalizeSelectWithUnionQueryVisitor` may end with such an operand. A bare SELECT keeps its clause to itself
    /// in the middle of a union, and `NormalizeSelectWithUnionQueryVisitor` takes care of it.
    for (size_t i = 0; i + 1 < children.size(); ++i)
        if (children[i]->as<ASTSelectIntersectExceptQuery>())
            ASTSelectIntersectExceptQuery::scopeNonTrailingSettings(children[i]);

    ast.list_of_selects->assumeMutableRef().children = std::move(children);
    ast.list_of_modes = std::move(modes);
}

}
