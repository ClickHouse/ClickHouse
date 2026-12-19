#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/SelectUnionMode.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <IO/Operators.h>
#include <Parsers/ASTSelectQuery.h>
#include <Common/SipHash.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/QueryParameterVisitor.h>


namespace DB
{

namespace
{

void restoreSetOfModes(ASTSelectWithUnionQuery & ast)
{
    ast.set_of_modes.clear();

    if (ast.is_normalized)
    {
        /// A normalized union stores one mode for all of its separators. A single select has no
        /// separator, so its `union_mode` is not semantically relevant.
        if (ast.list_of_selects->children.size() > 1)
            ast.set_of_modes.insert(ast.union_mode);
    }
    else
    {
        ast.set_of_modes.insert(ast.list_of_modes.begin(), ast.list_of_modes.end());
    }

    /// The normalizer accumulates modes from nested unions as well. `readJSON` visits child ASTs
    /// before their parent, so their reconstructed sets are available here.
    for (const auto & select_child : ast.list_of_selects->children)
    {
        if (const auto * nested_union = select_child->as<ASTSelectWithUnionQuery>())
            ast.set_of_modes.insert(nested_union->set_of_modes.begin(), nested_union->set_of_modes.end());
    }
}

}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// `as<ASTSelectQuery>()` is an exact typeid check, so a derived or nested child of
/// `list_of_selects` (interpreter passes substitute both) would be skipped and its query
/// parameters lost. The last branch is the general answer; the first two only keep the memo.

bool childHasQueryParameters(const ASTPtr & child)
{
    if (const auto * select_node = child->as<ASTSelectQuery>())
        return select_node->hasQueryParameters();
    if (const auto * union_node = child->as<ASTSelectWithUnionQuery>())
        return union_node->hasQueryParameters();
    return !analyzeReceiveQueryParams(child).empty();
}

NameToNameMap childQueryParameters(const ASTPtr & child)
{
    if (const auto * select_node = child->as<ASTSelectQuery>())
        return select_node->getQueryParameters();
    if (const auto * union_node = child->as<ASTSelectWithUnionQuery>())
        return union_node->getQueryParameters();
    return analyzeReceiveQueryParamsWithType(child);
}

}

MutableASTPtr ASTSelectWithUnionQuery::clone() const
{
    auto res = make_intrusive<ASTSelectWithUnionQuery>(*this);
    res->children.clear();

    res->list_of_selects = list_of_selects->clone();
    res->children.push_back(res->list_of_selects);

    res->union_mode = union_mode;
    res->is_normalized = is_normalized;
    res->list_of_modes = list_of_modes;
    res->set_of_modes = set_of_modes;

    cloneOutputOptions(*res);
    return res;
}

void ASTSelectWithUnionQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// The set operation joining the selects is not a child, so the default implementation does not
    /// see it: without hashing the modes, `a UNION ALL b` and `a UNION DISTINCT b` hash equally.
    /// A normalized union with a single select has no separator, so its `union_mode` is dead state
    /// (see `restoreSetOfModes`) and must not separate two queries that format to the same SQL.
    const bool union_mode_is_relevant = !is_normalized || list_of_selects->children.size() > 1;
    if (union_mode_is_relevant)
        hash_state.update(union_mode);

    /// Mirror `formatQueryImpl`'s `get_mode`, which reads `list_of_modes` only while the query is
    /// not normalized and repeats `union_mode` once it is. Hashing the vector unconditionally would
    /// separate two normalized queries that format to the same SQL.
    hash_state.update(is_normalized);
    if (!is_normalized)
    {
        hash_state.update(list_of_modes.size());
        for (auto mode : list_of_modes)
            hash_state.update(mode);
    }
    ASTQueryWithOutput::updateTreeHashImpl(hash_state, ignore_aliases);
}


void ASTSelectWithUnionQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    std::string indent_str = settings.one_line ? "" : std::string(4 * frame.indent, ' ');

    auto mode_to_str = [&](SelectUnionMode mode)
    {
        if (mode == SelectUnionMode::UNION_DEFAULT)
            return "UNION";
        if (mode == SelectUnionMode::UNION_ALL)
            return "UNION ALL";
        if (mode == SelectUnionMode::UNION_DISTINCT)
            return "UNION DISTINCT";
        if (mode == SelectUnionMode::EXCEPT_DEFAULT)
            return "EXCEPT";
        if (mode == SelectUnionMode::EXCEPT_ALL)
            return "EXCEPT ALL";
        if (mode == SelectUnionMode::EXCEPT_DISTINCT)
            return "EXCEPT DISTINCT";
        if (mode == SelectUnionMode::INTERSECT_DEFAULT)
            return "INTERSECT";
        if (mode == SelectUnionMode::INTERSECT_ALL)
            return "INTERSECT ALL";
        if (mode == SelectUnionMode::INTERSECT_DISTINCT)
            return "INTERSECT DISTINCT";
        return "";
    };

    auto is_except = [](SelectUnionMode mode)
    {
        return mode == SelectUnionMode::EXCEPT_DEFAULT
            || mode == SelectUnionMode::EXCEPT_ALL
            || mode == SelectUnionMode::EXCEPT_DISTINCT;
    };

    auto get_mode = [&](ASTs::const_iterator it) -> SelectUnionMode
    {
        if (is_normalized)
            return union_mode;
        auto index = static_cast<size_t>(it - list_of_selects->children.begin()) - 1;
        if (index >= list_of_modes.size())
            return union_mode;
        return list_of_modes[index];
    };

    for (ASTs::const_iterator it = list_of_selects->children.begin(); it != list_of_selects->children.end(); ++it)
    {
        if (it != list_of_selects->children.begin())
        {
            ostr << settings.nl_or_ws << indent_str
                << mode_to_str(get_mode(it))

                << settings.nl_or_ws;
        }

        bool need_parens = false;

        /// EXCEPT can be confused with the asterisk modifier:
        /// SELECT * EXCEPT SELECT 1 -- two queries
        /// SELECT * EXCEPT col      -- a modifier for asterisk
        /// For this reason, add parentheses when formatting any side of EXCEPT.
        ASTs::const_iterator next = it;
        ++next;
        if ((it != list_of_selects->children.begin() && is_except(get_mode(it)))
            || (next != list_of_selects->children.end() && is_except(get_mode(next))))
            need_parens = true;

        /// If this is a subtree with another chain of selects, we also need parens.
        const auto * union_node = (*it)->as<ASTSelectWithUnionQuery>();
        if (union_node)
            need_parens = true;

        /// Same for an INTERSECT/EXCEPT subtree: `SelectIntersectExceptQueryVisitor` moves that mode out
        /// of `list_of_modes`, so `is_except` above cannot see it, and the check above only matches
        /// `ASTSelectWithUnionQuery`. Only a chain can be misread: a lone child has no sibling to rebind to.
        if (list_of_selects->children.size() > 1 && (*it)->as<ASTSelectIntersectExceptQuery>())
            need_parens = true;

        /// When `settings_ast` is set on the whole SelectWithUnionQuery (inherited
        /// from ASTQueryWithOutput), or a parent query (e.g. EXPLAIN) will append
        /// SETTINGS after this node (signalled via `frame.parent_has_trailing_settings`),
        /// and no `out_file` or `format_ast` precedes it in the formatted output,
        /// the base class formats `SETTINGS ...` immediately after the UNION chain.
        /// Without parentheses around individual SELECTs, the re-parser's
        /// `ParserSelectQuery` would consume SETTINGS as part of the last individual
        /// SELECT, moving it from the outer query to the last SelectQuery and breaking
        /// the formatting roundtrip.
        /// When `out_file` or `format_ast` is present, they are formatted before
        /// SETTINGS, and `ParserSelectQuery` stops before them (it doesn't handle
        /// INTO OUTFILE or FORMAT), so SETTINGS remains on the outer query.
        /// Wrapping each SELECT in parentheses prevents this: the parser treats
        /// each `(SELECT ...)` as a self-contained subquery, and SETTINGS stays on
        /// the outer query. `ParserUnionQueryElement` flattens single-child
        /// subqueries back to `SelectQuery`, preserving the AST structure.
        if ((settings_ast || frame.parent_has_trailing_settings) && !out_file && !format_ast && (*it)->as<ASTSelectQuery>())
            need_parens = true;

        /// A bare SELECT with its own `SETTINGS` clause needs none of the parentheses above: the clause ends it,
        /// so neither `EXCEPT` nor the `SETTINGS` of the whole query can be consumed by it. And it must not get
        /// them: `ParserUnionQueryElement` keeps a parenthesized SELECT with a `SETTINGS` clause wrapped into
        /// `ASTSelectWithUnionQuery`, so that the clause does not apply to the other operands.
        if (const auto * select = (*it)->as<ASTSelectQuery>(); select && select->settings())
            need_parens = false;

        /// Likewise for an `INTERSECT` ending the query with the trailing `SETTINGS` clause of its last operand, as in
        /// `A UNION ALL B INTERSECT ALL C SETTINGS ...`: `INTERSECT` binds tighter than `UNION` and `EXCEPT`, and
        /// parentheses would make the clause apply to the `INTERSECT` alone. A parenthesized `INTERSECT` is wrapped
        /// into `ASTSelectWithUnionQuery`, so it is not matched here.
        if (const auto * intersect = (*it)->as<ASTSelectIntersectExceptQuery>(); intersect && next == list_of_selects->children.end()
            && (intersect->final_operator == ASTSelectIntersectExceptQuery::Operator::INTERSECT_ALL
                || intersect->final_operator == ASTSelectIntersectExceptQuery::Operator::INTERSECT_DISTINCT)
            && ASTSelectIntersectExceptQuery::getTrailingSettings(*it))
            need_parens = false;

        if (need_parens)
        {
            ostr << indent_str;
            auto subquery = make_intrusive<ASTSubquery>(*it);
            subquery->format(ostr, settings, state, frame);
        }
        else
        {
            (*it)->format(ostr, settings, state, frame);
        }
    }
}


bool ASTSelectWithUnionQuery::hasNonDefaultUnionMode() const
{
    return set_of_modes.contains(SelectUnionMode::UNION_DISTINCT) || set_of_modes.contains(SelectUnionMode::INTERSECT_DISTINCT)
        || set_of_modes.contains(SelectUnionMode::EXCEPT_DISTINCT);
}

bool ASTSelectWithUnionQuery::hasQueryParameters() const
{
    if (!has_query_parameters.has_value())
    {
        for (const auto & child : list_of_selects->children)
        {
            if (childHasQueryParameters(child))
            {
                has_query_parameters = true;
                return has_query_parameters.value();
            }
        }
        has_query_parameters = false;
    }

    return  has_query_parameters.value();
}

NameToNameMap ASTSelectWithUnionQuery::getQueryParameters() const
{
    NameToNameMap query_params;

    if (!hasQueryParameters())
        return {};

    for (const auto & child : list_of_selects->children)
    {
        NameToNameMap child_params = childQueryParameters(child);
        query_params.insert(child_params.begin(), child_params.end());
    }

    return query_params;
}

void ASTSelectWithUnionQuery::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "SelectWithUnionQuery");

    w.writeString("union_mode", toString(union_mode));
    w.writeBool("is_normalized", is_normalized);

    /// A normalized union uses `union_mode` for every separator. Its old `list_of_modes` can
    /// describe the pre-normalized tree and need not have one entry per flattened select, so do
    /// not serialize it as though it were part of the normalized representation.
    if (!is_normalized && !list_of_modes.empty())
    {
        w.writeKey("list_of_modes");
        auto & o = w.getOut();
        o << '[';
        for (size_t i = 0; i < list_of_modes.size(); ++i)
        {
            if (i > 0) o << ',';
            writeJSONString(toString(list_of_modes[i]), o, w.getFormatSettings());
        }
        o << ']';
    }

    w.writeChild("list_of_selects", list_of_selects);
    w.writeChild("out_file", out_file);
    w.writeChild("format_ast", format_ast);
    w.writeChild("settings_ast", settings_ast);
    w.writeChild("compression", compression);
    w.writeChild("compression_level", compression_level);

    /// Output-option flags from `ASTQueryWithOutput`: without these, `INTO OUTFILE ... APPEND`,
    /// `INTO OUTFILE ... TRUNCATE`, and `INTO OUTFILE ... AND STDOUT` would be silently lost on round-trip.
    w.writeBool("is_outfile_append", isOutfileAppend());
    w.writeBool("is_outfile_truncate", isOutfileTruncate());
    w.writeBool("is_into_outfile_with_stdout", isIntoOutfileWithStdout());
}

void ASTSelectWithUnionQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    union_mode = parseSelectUnionMode(r.getString("union_mode", "UNION_DEFAULT"));
    is_normalized = r.getBool("is_normalized");

    auto modes_arr = r.readStringArray("list_of_modes");
    if (!is_normalized)
        for (const auto & mode_str : modes_arr)
            list_of_modes.push_back(parseSelectUnionMode(mode_str));

    /// `list_of_selects` is a required invariant: `clone`, `formatQueryImpl`, and the interpreters
    /// dereference it unconditionally. Reject malformed JSON that omits it instead of producing an
    /// AST that crashes later. It must be a non-empty `ASTExpressionList`, because `formatQueryImpl`
    /// iterates its children and dereferences each element.
    list_of_selects = r.readChild("list_of_selects");
    if (!list_of_selects)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`SelectWithUnionQuery` AST requires 'list_of_selects' during AST JSON deserialization");
    if (!list_of_selects->as<ASTExpressionList>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`SelectWithUnionQuery` AST requires 'list_of_selects' to be an `ASTExpressionList` during AST JSON deserialization");
    if (list_of_selects->children.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`SelectWithUnionQuery` AST requires a non-empty 'list_of_selects' during AST JSON deserialization");
    /// Each element must itself be a select-form node: analyzer paths call `buildSelectOrUnionExpression`
    /// per child and only support `ASTSelectQuery`, `ASTSelectWithUnionQuery`, or
    /// `ASTSelectIntersectExceptQuery`. Reject any other child type here instead of letting it reach that
    /// code as an internal AST-invariant violation.
    for (const auto & select_child : list_of_selects->children)
    {
        if (!select_child
            || !(select_child->as<ASTSelectQuery>()
                 || select_child->as<ASTSelectWithUnionQuery>()
                 || select_child->as<ASTSelectIntersectExceptQuery>()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`SelectWithUnionQuery` 'list_of_selects' must contain only select queries during AST JSON deserialization");
        /// `ParserQueryWithOutput` attaches output options to the outermost query only.
        if (hasQueryOutputOptions(select_child.get()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A set operation element cannot carry query output options during AST JSON deserialization");
    }
    /// `ParserSelectWithUnionQuery` lifts a one-element chain, so a union of one union is parser-impossible.
    if (list_of_selects->children.size() == 1 && list_of_selects->children[0]->as<ASTSelectWithUnionQuery>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A single-element 'list_of_selects' cannot hold a nested `SelectWithUnionQuery` during AST JSON deserialization");
    children.push_back(list_of_selects);

    /// `list_of_modes` describes the separators between adjacent selects, so its cardinality must be
    /// exactly one less than the number of selects. `formatQueryImpl` indexes `list_of_modes` by
    /// `(position - 1)`, so a mismatch would either read stale modes or leave gaps; reject it.
    if (!is_normalized && list_of_modes.size() != list_of_selects->children.size() - 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`SelectWithUnionQuery` AST has {} entries in 'list_of_modes' but expected {} for {} selects "
            "during AST JSON deserialization",
            list_of_modes.size(), list_of_selects->children.size() - 1, list_of_selects->children.size());

    /// The normalizing visitors skip a normalized node, so nothing lowers its `INTERSECT` / `EXCEPT`
    /// to binary `ASTSelectIntersectExceptQuery` nodes any more, and `union_mode` reaches the planner
    /// as is. The only normalized form with such a mode is the one `UnionNode::toAST` writes for a
    /// binary set operation: the planner builds an `IntersectOrExceptStep` for it, which takes
    /// exactly two inputs. More operands would be an internal invariant violation there.
    const bool is_union = union_mode == SelectUnionMode::UNION_DEFAULT
        || union_mode == SelectUnionMode::UNION_ALL
        || union_mode == SelectUnionMode::UNION_DISTINCT;
    if (is_normalized && !is_union && list_of_selects->children.size() > 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A normalized `SelectWithUnionQuery` AST with 'union_mode' {} requires exactly 2 selects, got {}, "
            "during AST JSON deserialization",
            toString(union_mode), list_of_selects->children.size());

    restoreSetOfModes(*this);

    /// Restore output options (`INTO OUTFILE` / `FORMAT` / `SETTINGS` / compression and flags)
    /// through the shared helper so the validation of their interdependencies stays in one place
    /// instead of diverging from `ASTQueryWithOutput::readOutputOptionsJSON`.
    readOutputOptionsJSON(r);
}

ASTPtr makeASTUnionAll(ASTs && selects)
{
    chassert(!selects.empty());

    auto list_of_selects = make_intrusive<ASTExpressionList>();
    list_of_selects->children.reserve(selects.size());

    for (auto & select : selects)
    {
        const auto * select_with_union = select->as<ASTSelectWithUnionQuery>();
        if (select_with_union && (select_with_union->list_of_selects->children.size() == 1))
            list_of_selects->children.push_back(select_with_union->list_of_selects->children.front());
        else
            list_of_selects->children.push_back(std::move(select));
    }

    auto union_query = make_intrusive<ASTSelectWithUnionQuery>();
    union_query->union_mode = SelectUnionMode::UNION_ALL;
    union_query->is_normalized = true;
    union_query->list_of_selects = list_of_selects;
    union_query->children.push_back(std::move(list_of_selects));

    return union_query;
}

}
