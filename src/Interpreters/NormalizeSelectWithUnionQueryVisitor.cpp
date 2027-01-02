#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int EXPECTED_ALL_OR_DISTINCT;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Whether the `UNION ALL` list `inner_union`, an operand of an enclosing union, can be lifted into it.
/// Not if its last operand carries a trailing `SETTINGS` clause: the clause belongs to the inner union
/// (`(SELECT ... UNION ALL SELECT ... SETTINGS x = 1)`), and once lifted it would be indistinguishable
/// from a clause of the enclosing union - the trailing clause of the last operand is query-level for the
/// union holding it (see `QueryTreeBuilder::buildSelectWithUnionExpression`), so lifting would either
/// apply it to the arms of the enclosing union or narrow it down to the last arm of the inner one.
bool hasTrailingSettings(const ASTSelectWithUnionQuery & inner_union)
{
    return ASTSelectIntersectExceptQuery::getTrailingSettings(inner_union.list_of_selects->children.back()) != nullptr;
}

/// Whether `inner_union` is a list of `UNION` operands, so its selects can become operands of an enclosing
/// `UNION DISTINCT` list. A normalized node can also hold a binary `INTERSECT` / `EXCEPT` (the form
/// `UnionNode::toAST` writes, which the AST JSON reader accepts): its operands are not operands of the
/// enclosing union, and lifting them would silently replace the set operation with `UNION DISTINCT`.
bool isUnionList(const ASTSelectWithUnionQuery & inner_union)
{
    return inner_union.union_mode == SelectUnionMode::UNION_DEFAULT
        || inner_union.union_mode == SelectUnionMode::UNION_ALL
        || inner_union.union_mode == SelectUnionMode::UNION_DISTINCT;
}

bool canLiftUnionAll(const ASTSelectWithUnionQuery * inner_union)
{
    return inner_union && inner_union->union_mode == SelectUnionMode::UNION_ALL && !hasTrailingSettings(*inner_union);
}

}

void NormalizeSelectWithUnionQueryMatcher::getSelectsFromUnionListNode(ASTPtr ast_select, ASTs & selects)
{
    /// Same as in `canLiftUnionAll`: a union whose last operand carries a trailing `SETTINGS` clause stays
    /// a separate operand of the `UNION DISTINCT` list, so that the clause keeps applying to it alone.
    /// An `INTERSECT` / `EXCEPT` node stays a separate operand as well, see `isUnionList`.
    if (const auto * inner_union = ast_select->as<ASTSelectWithUnionQuery>();
        inner_union && isUnionList(*inner_union) && !hasTrailingSettings(*inner_union))
    {
        for (const auto & child : inner_union->list_of_selects->children)
            getSelectsFromUnionListNode(child, selects);

        return;
    }

    selects.push_back(ast_select);
}

bool NormalizeSelectWithUnionQueryMatcher::needChildVisit(const ASTPtr & node, const ASTPtr & child, Data & data)
{
    /// Same places where `QueryTreeBuilder` marks a union as a recursive CTE.
    if (const auto * select = node->as<ASTSelectQuery>(); select && select->recursive_with && child == select->with())
    {
        for (const auto & element : child->children)
            if (const auto * with_element = element->as<ASTWithElement>();
                with_element && with_element->subquery && !with_element->subquery->children.empty())
                data.recursive_cte_unions.insert(with_element->subquery->children[0].get());
    }
    else if (const auto * table_expression = node->as<ASTTableExpression>(); table_expression && child == table_expression->subquery)
    {
        if (const auto & subquery = child->as<ASTSubquery &>(); subquery.recursive_with && !subquery.children.empty())
            data.recursive_cte_unions.insert(subquery.children[0].get());
    }
    return true;
}

void NormalizeSelectWithUnionQueryMatcher::visit(ASTPtr & ast, Data & data)
{
    if (auto * select_union = ast->assumeMutableRef().as<ASTSelectWithUnionQuery>(); select_union && !select_union->is_normalized)
    {
        /// The rewrite of ASTSelectWithUnionQuery may strip the output options
        /// (INTO OUTFILE, FORMAT, SETTINGS), so we need to keep and restore them.
        const auto & members = ASTQueryWithOutput::output_option_members;
        std::array<ASTPtr, members.size()> output_options;
        for (size_t i = 0; i < members.size(); ++i)
            output_options[i] = select_union->*members[i];
        const bool outfile_with_stdout = select_union->isIntoOutfileWithStdout();
        const bool outfile_append = select_union->isOutfileAppend();
        const bool outfile_truncate = select_union->isOutfileTruncate();

        visit(*select_union, data);

        /// Re-attach in the canonical order, as the parser does.
        for (size_t i = 0; i < members.size(); ++i)
        {
            select_union->reset(select_union->*members[i]);
            select_union->set(select_union->*members[i], std::move(output_options[i]));
        }
        select_union->setIsIntoOutfileWithStdout(outfile_with_stdout);
        select_union->setIsOutfileAppend(outfile_append);
        select_union->setIsOutfileTruncate(outfile_truncate);
    }
}

void NormalizeSelectWithUnionQueryMatcher::visit(ASTSelectWithUnionQuery & ast, Data & data)
{
    auto & union_modes = ast.list_of_modes;
    ASTs selects;
    const auto & select_list = ast.list_of_selects->children;

    if (select_list.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got empty list of selects for ASTSelectWithUnionQuery");

    /// Since nodes are traversed from bottom to top, we can also collect union modes from children up to parents.
    SelectUnionModesSet current_set_of_modes;
    bool distinct_found = false;

    /// A recursive CTE's union classifies each operand as a whole (run once, or at every step), so a later operand
    /// that is a `UNION ALL` is not lifted. The first operand is lifted: its queries are classified one by one.
    const bool keep_operands = data.recursive_cte_unions.contains(&ast);

    for (Int64 i = static_cast<Int64>(union_modes.size()) - 1; i >= 0; --i)
    {
        current_set_of_modes.insert(union_modes[i]);
        if (const auto * union_ast = typeid_cast<const ASTSelectWithUnionQuery *>(select_list[i + 1].get()))
        {
            const auto & current_select_modes = union_ast->set_of_modes;
            current_set_of_modes.insert(current_select_modes.begin(), current_select_modes.end());
        }

        if (distinct_found)
            continue;

        /// Rewrite UNION Mode
        if (union_modes[i] == SelectUnionMode::UNION_DEFAULT)
        {
            if (data.union_default_mode == SetOperationMode::ALL)
                union_modes[i] = SelectUnionMode::UNION_ALL;
            else if (data.union_default_mode == SetOperationMode::DISTINCT)
                union_modes[i] = SelectUnionMode::UNION_DISTINCT;
            else
                /// Say what to write: this is the wall that everyone coming from a database where a bare
                /// UNION means UNION DISTINCT runs into, and `SelectWithUnion` is the name of an AST class
                /// rather than of anything the query says.
                throw Exception(DB::ErrorCodes::EXPECTED_ALL_OR_DISTINCT,
                    "Expected ALL or DISTINCT after UNION. Write `UNION ALL` to keep duplicate rows or "
                    "`UNION DISTINCT` to remove them, or set `union_default_mode` to choose what a bare "
                    "UNION means");
        }

        if (union_modes[i] == SelectUnionMode::UNION_ALL)
        {
            if (const auto * inner_union = select_list[i + 1]->as<ASTSelectWithUnionQuery>(); !keep_operands && canLiftUnionAll(inner_union))
            {
                /// Inner_union is an UNION ALL list, just lift up
                for (auto child = inner_union->list_of_selects->children.rbegin(); child != inner_union->list_of_selects->children.rend();
                     ++child)
                    selects.push_back(*child);
            }
            else
                selects.push_back(select_list[i + 1]);
        }
        /// flatten all left nodes and current node to a UNION DISTINCT list
        else if (union_modes[i] == SelectUnionMode::UNION_DISTINCT)
        {
            auto distinct_list = make_intrusive<ASTSelectWithUnionQuery>();
            auto distinct_selects = make_intrusive<ASTExpressionList>();
            distinct_list->list_of_selects = distinct_selects;
            distinct_list->children.push_back(distinct_selects);

            for (int j = 0; j <= i; ++j)
            {
                getSelectsFromUnionListNode(select_list[j], distinct_selects->children);
            }

            /// The last operand of the `UNION DISTINCT` list ends it, but not the query if other operands follow:
            /// then its `SETTINGS` clause must keep applying to it alone, not to the whole list.
            ASTPtr last_distinct_operand = select_list[i + 1];
            if (static_cast<size_t>(i + 2) < select_list.size())
                ASTSelectIntersectExceptQuery::scopeNonTrailingSettings(last_distinct_operand);
            getSelectsFromUnionListNode(last_distinct_operand, distinct_selects->children);

            distinct_list->union_mode = SelectUnionMode::UNION_DISTINCT;
            distinct_list->is_normalized = true;
            selects.push_back(std::move(distinct_list));
            distinct_found = true;
        }
    }

    if (const auto * union_ast = typeid_cast<const ASTSelectWithUnionQuery *>(select_list[0].get()))
    {
        const auto & current_select_modes = union_ast->set_of_modes;
        current_set_of_modes.insert(current_select_modes.begin(), current_select_modes.end());
    }

    /// No UNION DISTINCT or only one child in select_list
    if (!distinct_found)
    {
        if (const auto * inner_union = select_list[0]->as<ASTSelectWithUnionQuery>(); canLiftUnionAll(inner_union))
        {
            /// Inner_union is an UNION ALL list, just lift it up
            for (auto child = inner_union->list_of_selects->children.rbegin(); child != inner_union->list_of_selects->children.rend();
                 ++child)
                selects.push_back(*child);
        }
        else
            selects.push_back(select_list[0]);
    }

    /// Just one union type child, lift it up
    if (selects.size() == 1 && selects[0]->as<ASTSelectWithUnionQuery>())
    {
        ast = *(selects[0]->as<ASTSelectWithUnionQuery>());
        ast.set_of_modes = std::move(current_set_of_modes);
        return;
    }

    // reverse children list
    std::reverse(selects.begin(), selects.end());

    ast.is_normalized = true;
    ast.union_mode = SelectUnionMode::UNION_ALL;
    ast.set_of_modes = std::move(current_set_of_modes);

    ast.list_of_selects->assumeMutableRef().children = std::move(selects);
}
}
