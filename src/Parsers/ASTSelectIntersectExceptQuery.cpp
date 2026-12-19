#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Common/SipHash.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

MutableASTPtr ASTSelectIntersectExceptQuery::clone() const
{
    auto res = make_intrusive<ASTSelectIntersectExceptQuery>(*this);

    res->children.clear();
    for (const auto & child : children)
        res->children.push_back(child->clone());

    res->final_operator = final_operator;
    return res;
}

void ASTSelectIntersectExceptQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// The operator joining the selects is not a child either, so `a EXCEPT b` and `a INTERSECT b`
    /// would otherwise hash equally.
    hash_state.update(final_operator);
    ASTSelectQuery::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTSelectIntersectExceptQuery::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    std::string indent_str = settings.one_line ? "" : std::string(4 * frame.indent, ' ');

    for (ASTs::const_iterator it = children.begin(); it != children.end(); ++it)
    {
        if (it != children.begin())
        {
            ostr << settings.nl_or_ws << indent_str
                          << fromOperator(final_operator)

                          << settings.nl_or_ws;
        }

        /// Wrap compound children in parentheses: `UNION` has lower precedence than
        /// `INTERSECT`/`EXCEPT`, and we also keep nested `INTERSECT`/`EXCEPT` explicit.
        bool need_parens = (*it)->as<ASTSelectWithUnionQuery>() != nullptr
            || (*it)->as<ASTSelectIntersectExceptQuery>() != nullptr;

        /// Except for an `INTERSECT` on the right of `EXCEPT` carrying the trailing `SETTINGS` clause, as in
        /// `A EXCEPT ALL B INTERSECT ALL C SETTINGS ...`: the clause applies to the whole query, and parentheses would
        /// keep it to the `INTERSECT`. `INTERSECT` binds tighter than `EXCEPT`, so they are not needed. A parenthesized
        /// `INTERSECT` is wrapped into `ASTSelectWithUnionQuery`, so it is not matched here.
        if (const auto * intersect = (*it)->as<ASTSelectIntersectExceptQuery>(); intersect && std::next(it) == children.end()
            && (final_operator == Operator::EXCEPT_ALL || final_operator == Operator::EXCEPT_DISTINCT)
            && (intersect->final_operator == Operator::INTERSECT_ALL || intersect->final_operator == Operator::INTERSECT_DISTINCT)
            && getTrailingSettings(*it))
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

ASTPtr ASTSelectIntersectExceptQuery::getTrailingSettings(const ASTPtr & last_operand)
{
    ASTPtr operand = last_operand;
    while (const auto * intersect_except = operand ? operand->as<ASTSelectIntersectExceptQuery>() : nullptr)
    {
        if (intersect_except->children.empty())
            return nullptr;
        operand = intersect_except->children.back();
    }

    if (const auto * select = operand ? operand->as<ASTSelectQuery>() : nullptr)
        return select->settings();
    return nullptr;
}

void ASTSelectIntersectExceptQuery::scopeNonTrailingSettings(ASTPtr & operand)
{
    auto wrap = [](ASTPtr & node)
    {
        auto list_of_selects = make_intrusive<ASTExpressionList>();
        list_of_selects->children.push_back(node);

        auto wrapper = make_intrusive<ASTSelectWithUnionQuery>();
        wrapper->union_mode = SelectUnionMode::UNION_ALL;
        wrapper->is_normalized = true;
        wrapper->list_of_selects = list_of_selects;
        wrapper->children.push_back(std::move(list_of_selects));
        node = std::move(wrapper);
    };

    if (const auto * select = operand->as<ASTSelectQuery>())
    {
        if (select->settings())
            wrap(operand);
        return;
    }

    /// Find the innermost `INTERSECT` / `EXCEPT` on the way through the last operands
    /// whose last operand is a `SELECT`: it is the one to wrap if that `SELECT` has settings.
    size_t depth = 0;
    const IAST * current = operand.get();
    while (true)
    {
        const auto * intersect_except = current->as<ASTSelectIntersectExceptQuery>();
        if (!intersect_except || intersect_except->children.empty())
            return;

        const auto & last = intersect_except->children.back();
        if (const auto * select = last->as<ASTSelectQuery>())
        {
            if (!select->settings())
                return;
            break;
        }
        current = last.get();
        ++depth;
    }

    if (depth == 0)
    {
        wrap(operand);
        return;
    }

    /// The node to wrap is the last operand of its parent, so the parent is modified.
    /// The nodes on the way to it are copied if they are shared.
    IAST * parent = &IAST::mutateInPlace(operand);
    for (size_t i = 1; i < depth; ++i)
        parent = &parent->mutableChild(parent->children.size() - 1);
    wrap(parent->children.back());
}

ASTs ASTSelectIntersectExceptQuery::getListOfSelects() const
{
    /**
     * Because of normalization actual number of selects is 2.
     * But this is checked in InterpreterSelectIntersectExceptQuery.
     */
    ASTs selects;
    for (const auto & child : children)
    {
        if (typeid_cast<const ASTSelectQuery *>(child.get())
            || typeid_cast<const ASTSelectWithUnionQuery *>(child.get())
            || typeid_cast<const ASTSelectIntersectExceptQuery *>(child.get()))
            selects.push_back(child);
    }
    return selects;
}

const char * ASTSelectIntersectExceptQuery::fromOperator(Operator op)
{
    switch (op)
    {
        case Operator::EXCEPT_ALL:
            return "EXCEPT ALL";
        case Operator::EXCEPT_DISTINCT:
            return "EXCEPT DISTINCT";
        case Operator::INTERSECT_ALL:
            return "INTERSECT ALL";
        case Operator::INTERSECT_DISTINCT:
            return "INTERSECT DISTINCT";
        default:
            return "";
    }
}

void ASTSelectIntersectExceptQuery::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "SelectIntersectExceptQuery");
    w.writeString("final_operator", fromOperator(final_operator));
    w.writeChildren(children);
}

static ASTSelectIntersectExceptQuery::Operator parseOperator(const String & str)
{
    if (str == "EXCEPT ALL")
        return ASTSelectIntersectExceptQuery::Operator::EXCEPT_ALL;
    if (str == "EXCEPT DISTINCT")
        return ASTSelectIntersectExceptQuery::Operator::EXCEPT_DISTINCT;
    if (str == "INTERSECT ALL")
        return ASTSelectIntersectExceptQuery::Operator::INTERSECT_ALL;
    if (str == "INTERSECT DISTINCT")
        return ASTSelectIntersectExceptQuery::Operator::INTERSECT_DISTINCT;
    return ASTSelectIntersectExceptQuery::Operator::UNKNOWN;
}

void ASTSelectIntersectExceptQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    if (!r.has("final_operator"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'final_operator' field in `SelectIntersectExceptQuery` during AST JSON deserialization");

    const String final_operator_str = r.getString("final_operator");
    final_operator = parseOperator(final_operator_str);
    if (final_operator == Operator::UNKNOWN)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown 'final_operator' value '{}' in `SelectIntersectExceptQuery` during AST JSON deserialization", final_operator_str);

    children = r.readChildren();

    /// An `INTERSECT`/`EXCEPT` query is binary: the plan of a set operation takes exactly two inputs.
    if (children.size() != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Expected two select operands in `SelectIntersectExceptQuery`, got {}, during AST JSON deserialization", children.size());

    /// Every child must be a select operand: `getListOfSelects` (and the interpreter built on
    /// top of it) only recognizes these three node types and silently drops any other, while
    /// `formatImpl` would still print it with the operator separator. Reject foreign children
    /// from malformed `clickhouse_json` so the AST cannot format as different SQL than it means.
    for (const auto & child : children)
    {
        if (!child
            || !(child->as<ASTSelectQuery>()
                 || child->as<ASTSelectWithUnionQuery>()
                 || child->as<ASTSelectIntersectExceptQuery>()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Expected only select operands in `SelectIntersectExceptQuery` during AST JSON deserialization");
        /// `ParserQueryWithOutput` attaches output options to the outermost query only.
        if (hasQueryOutputOptions(child.get()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A set operation element cannot carry query output options during AST JSON deserialization");
    }
}
}
