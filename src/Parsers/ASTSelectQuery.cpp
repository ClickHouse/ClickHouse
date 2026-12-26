#include <Common/typeid_cast.h>
#include <Common/SipHash.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/StorageID.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/QueryParameterVisitor.h>
#include <Common/StringUtils.h>

#include <boost/algorithm/string/predicate.hpp>

#include <span>

#include <base/EnumReflection.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}


namespace
{

/// Formats an expression of a `LIMIT` clause. An expression whose text starts with one of `words` is enclosed in
/// parentheses, with an alias outside them, as a parenthesized expression is printed. The expression is formatted
/// only once: formatting it again would be exponential in the nesting of such expressions.
void formatLimitExpression(const IAST & expression, std::span<const std::string_view> words, WriteBuffer & ostr, const IAST::FormatSettings & s, IAST::FormatState & state, IAST::FormatStateStacked frame)
{
    WriteBufferFromOwnString buf;
    expression.format(buf, s, state, frame);
    std::string_view text = buf.stringView();

    size_t word_end = 0;
    while (word_end < text.size() && isWordCharASCII(text[word_end]))
        ++word_end;
    std::string_view first_word = text.substr(0, word_end);

    bool need_parens = false;
    for (auto word : words)
    {
        if (boost::iequals(first_word, word))
        {
            need_parens = true;
            break;
        }
    }

    if (!need_parens)
    {
        ostr << text;
        return;
    }

    /// `(expr) AS alias`, not `(expr AS alias)`: that is how the parenthesized expression is printed after parsing it back.
    std::string_view alias_text;
    if (const auto * with_alias = dynamic_cast<const ASTWithAlias *>(&expression); with_alias && with_alias->hasAlias())
    {
        WriteBufferFromOwnString alias_buf;
        alias_buf << " AS ";
        if (with_alias->parametrised_alias)
            with_alias->parametrised_alias->format(alias_buf, s);
        else
            s.writeIdentifier(alias_buf, with_alias->alias, /*ambiguous=*/false);
        if (text.ends_with(alias_buf.stringView()))
        {
            alias_text = text.substr(text.size() - alias_buf.stringView().size());
            text.remove_suffix(alias_text.size());
        }
    }

    ostr << "(" << text << ")" << alias_text;
}

/// Formats a boundary of a `LIMIT` range (after `AFTER` or `UNTIL`). `parseLimitRange` reads these words
/// as contextual keywords and falls back to the row count reading when the next word is one that may
/// follow a count. A boundary whose text starts with such a word (for example the identifier `settings`,
/// which is printed without quotes) would not parse back.
void formatLimitRangeBoundary(const IAST & boundary, WriteBuffer & ostr, const IAST::FormatSettings & s, IAST::FormatState & state, IAST::FormatStateStacked frame)
{
    /// The first words of the keywords in `count_followers` of `parseLimitRange`.
    static constexpr std::string_view count_follower_words[] = {
        "AS", "BY", "OFFSET", "WITH", "AFTER", "UNTIL", "FETCH", "SETTINGS", "FORMAT", "INTO",
        "UNION", "EXCEPT", "INTERSECT", "PARALLEL",
    };
    formatLimitExpression(boundary, count_follower_words, ostr, s, state, frame);
}

/// `parseLimitRange` reads a leading `after` or `until` word as the keyword of a range when an expression follows it.
void formatLimitFirstExpression(const IAST & expression, WriteBuffer & ostr, const IAST::FormatSettings & s, IAST::FormatState & state, IAST::FormatStateStacked frame)
{
    static constexpr std::string_view range_keywords[] = {"AFTER", "UNTIL"};
    if (expression.as<ASTIdentifier>())
        expression.format(ostr, s, state, frame);
    else
        formatLimitExpression(expression, range_keywords, ostr, s, state, frame);
}

bool lastTableEndsWithSampleRatio(const ASTSelectQuery & select)
{
    if (!select.tables() || select.tables()->children.empty())
        return false;
    const auto & element = select.tables()->children.back()->as<ASTTablesInSelectQueryElement &>();
    if (!element.table_expression)
        return false;
    if (const auto * join = element.table_join ? element.table_join->as<ASTTableJoin>() : nullptr;
        join && (join->on_expression || join->using_expression_list))
        return false;
    const auto & table_expression = element.table_expression->as<ASTTableExpression &>();
    return table_expression.sample_size && !table_expression.sample_offset && !table_expression.stream_settings;
}

/// Whether the SELECT-first form prints a standalone `OFFSET` right after the FROM clause.
bool standaloneOffsetFollowsTables(const ASTSelectQuery & select)
{
    return select.limitOffset() && !select.limitLength() && !select.limitAfter() && !select.limitUntil()
        && !select.aliases() && !select.prewhere() && !select.where() && !select.groupBy() && !select.group_by_all
        && !select.group_by_with_rollup && !select.group_by_with_cube && !select.group_by_with_totals
        && !select.having() && !select.window() && !select.qualify() && !select.orderBy() && !select.order_by_all
        && !select.shuffle && !select.limitByLength();
}

}


ASTPtr ASTSelectQuery::clone() const
{
    auto res = make_intrusive<ASTSelectQuery>(*this);

    /** NOTE Members must clone exactly in the same order in which they were inserted into `children` in ParserSelectQuery.
     * This is important because the AST hash depends on the children order and this hash is used for multiple things,
     * like the column identifiers in the case of subqueries in the IN statement or caching scalar queries (reused in CTEs so it's
     * important for them to have the same hash).
     * For distributed query processing, in case one of the servers is localhost and the other one is not, localhost query is executed
     * within the process and is cloned, and the request is sent to the remote server in text form via TCP.
     * And if the cloning order does not match the parsing order then different servers will get different identifiers.
     *
     * Since the positions map uses <key, position> we can copy it as is and ensure the new children array is created / pushed
     * in the same order as the existing one */
    res->children.clear();
    for (const auto & child : children)
        res->children.push_back(child->clone());

    return res;
}


void ASTSelectQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// The children carry different roles (SELECT list, WHERE, HAVING, ...) recorded only in
    /// `positions`. Without hashing the roles, `SELECT a WHERE b` and `SELECT a HAVING b` would
    /// hash equally. Iterate over all enumerators so that a newly added one is hashed without
    /// changing this code.
    for (auto expr : magic_enum::enum_values<Expression>())
    {
        auto it = positions.find(expr);
        if (it != positions.end())
        {
            hash_state.update(expr);
            hash_state.update(it->second);
        }
    }
    hash_state.update(recursive_with);
    hash_state.update(distinct);
    hash_state.update(group_by_with_totals);
    hash_state.update(group_by_with_rollup);
    hash_state.update(group_by_with_cube);
    hash_state.update(group_by_with_grouping_sets);
    hash_state.update(limit_with_ties);
    hash_state.update(group_by_all);
    hash_state.update(order_by_all);
    hash_state.update(limit_by_all);
    hash_state.update(limit_after_all);
    hash_state.update(shuffle);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}


void ASTSelectQuery::formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const
{
    frame.current_select = this;
    frame.expression_list_prepend_whitespace = true;

    std::string indent_str = s.one_line ? "" : std::string(4 * frame.indent, ' ');

    if (with())
    {
        ostr << indent_str << "WITH";

        if (recursive_with)
            ostr << " RECURSIVE";

        if (s.one_line)
            with()->format(ostr, s, state, frame);
        else
        {
            /// Put every CTE on its own indented line, even a single one, for consistent formatting.
            FormatStateStacked with_frame = frame;
            with_frame.expression_list_always_start_on_new_line = true;
            with()->as<ASTExpressionList &>().formatImplMultiline(ostr, s, state, with_frame);
        }
        ostr << s.nl_or_ws;
    }

    /// Use FROM-first syntax when the SELECT-first form would print the standalone `OFFSET` right after a `SAMPLE` ratio:
    /// the parser would read it as the sample offset.
    bool format_from_first = lastTableEndsWithSampleRatio(*this) && standaloneOffsetFollowsTables(*this);

    if (format_from_first && tables())
    {
        ostr << indent_str << "FROM";
        tables()->format(ostr, s, state, frame);
        ostr << s.nl_or_ws << indent_str << "SELECT" << (distinct ? " DISTINCT" : "");
    }
    else
    {
        ostr << indent_str << "SELECT" << (distinct ? " DISTINCT" : "");
    }

    s.one_line
        ? select()->format(ostr, s, state, frame)
        : select()->as<ASTExpressionList &>().formatImplMultiline(ostr, s, state, frame);

    if (!format_from_first && tables())
    {
        ostr << s.nl_or_ws << indent_str << "FROM";
        tables()->format(ostr, s, state, frame);
    }

    if (aliases())
    {
        const bool prep_whitespace = frame.expression_list_prepend_whitespace;
        frame.expression_list_prepend_whitespace = false;

        ostr << indent_str << " (";
        aliases()->format(ostr, s, state, frame);
        ostr << indent_str << ")";

        frame.expression_list_prepend_whitespace = prep_whitespace;
    }

    if (prewhere())
    {
        ostr << s.nl_or_ws << indent_str << "PREWHERE ";
        prewhere()->format(ostr, s, state, frame);
    }

    if (where())
    {
        ostr << s.nl_or_ws << indent_str << "WHERE ";
        where()->format(ostr, s, state, frame);
    }

    if (!group_by_all && groupBy())
    {
        ostr << s.nl_or_ws << indent_str << "GROUP BY";
        if (!group_by_with_grouping_sets)
        {
            s.one_line
            ? groupBy()->format(ostr, s, state, frame)
            : groupBy()->as<ASTExpressionList &>().formatImplMultiline(ostr, s, state, frame);
        }
    }

    if (group_by_all)
        ostr << s.nl_or_ws << indent_str << "GROUP BY ALL";

    if (group_by_with_grouping_sets && groupBy())
    {
        auto nested_frame = frame;
        nested_frame.surround_each_list_element_with_parens = true;
        nested_frame.expression_list_prepend_whitespace = false;
        nested_frame.indent++;
        ostr << s.nl_or_ws << indent_str << (s.one_line ? "" : "    ") << "GROUPING SETS";
        ostr << " (";
        s.one_line
        ? groupBy()->format(ostr, s, state, nested_frame)
        : groupBy()->as<ASTExpressionList &>().formatImplMultiline(ostr, s, state, nested_frame);
        ostr << ")";
    }

    if (group_by_with_rollup)
        ostr << s.nl_or_ws << indent_str << (s.one_line ? "" : "    ") << "WITH ROLLUP";

    if (group_by_with_cube)
        ostr << s.nl_or_ws << indent_str << (s.one_line ? "" : "    ") << "WITH CUBE";

    if (group_by_with_totals)
        ostr << s.nl_or_ws << indent_str << (s.one_line ? "" : "    ") << "WITH TOTALS";

    if (having())
    {
        ostr << s.nl_or_ws << indent_str << "HAVING ";
        having()->format(ostr, s, state, frame);
    }

    if (window())
    {
        ostr << s.nl_or_ws << indent_str <<
            "WINDOW";
        s.one_line
            ? window()->format(ostr, s, state, frame)
            : window()->as<ASTExpressionList &>().formatImplMultiline(ostr, s, state, frame);
    }

    if (qualify())
    {
        ostr << s.nl_or_ws << indent_str << "QUALIFY ";
        qualify()->format(ostr, s, state, frame);
    }

    if (!order_by_all && orderBy())
    {
        ostr << s.nl_or_ws << indent_str << "ORDER BY";
        s.one_line
            ? orderBy()->format(ostr, s, state, frame)
            : orderBy()->as<ASTExpressionList &>().formatImplMultiline(ostr, s, state, frame);

        if (interpolate())
        {
            ostr << s.nl_or_ws << indent_str << "INTERPOLATE";
            if (!interpolate()->children.empty())
            {
                auto nested_frame = frame;
                nested_frame.expression_list_prepend_whitespace = false;

                ostr << " (";
                interpolate()->format(ostr, s, state, nested_frame);
                ostr << ")";
            }
        }
    }

    if (order_by_all)
    {
        ostr << s.nl_or_ws << indent_str << "ORDER BY ALL";

        auto * elem = orderBy()->children[0]->as<ASTOrderByElement>();
        ostr << (elem->direction == -1 ? " DESC" : " ASC");

        if (elem->nulls_direction_was_explicitly_specified)
        {
            ostr << " NULLS " << (elem->nulls_direction == elem->direction ? "LAST" : "FIRST");
        }
    }

    if (shuffle)
        ostr << s.nl_or_ws << indent_str << "SHUFFLE";

    if (limitByLength())
    {
        ostr << s.nl_or_ws << indent_str << "LIMIT ";
        if (limitByOffset())
        {
            formatLimitFirstExpression(*limitByOffset(), ostr, s, state, frame);
            ostr << ", ";
            limitByLength()->format(ostr, s, state, frame);
        }
        else
            formatLimitFirstExpression(*limitByLength(), ostr, s, state, frame);
        ostr << " BY";
        if (limit_by_all)
        {
            ostr << " ALL";
        }
        else if (limitBy())
        {
            s.one_line ? limitBy()->format(ostr, s, state, frame)
                       : limitBy()->as<ASTExpressionList &>().formatImplMultiline(ostr, s, state, frame);
        }
    }

    if (limitLength() || limitAfter() || limitUntil())
    {
        ostr << s.nl_or_ws << indent_str << "LIMIT";
        if (limitOffset())
        {
            ostr << " ";
            formatLimitFirstExpression(*limitOffset(), ostr, s, state, frame);
            ostr << ", ";
        }
        else if (limitLength())
        {
            ostr << " ";
        }
        if (limitLength())
        {
            if (limitOffset())
                limitLength()->format(ostr, s, state, frame);
            else
                formatLimitFirstExpression(*limitLength(), ostr, s, state, frame);
        }
        if (limit_with_ties)
            ostr << s.nl_or_ws << indent_str << " WITH TIES";
        if (limitAfter())
        {
            ostr << s.nl_or_ws << indent_str << "AFTER ";
            formatLimitRangeBoundary(*limitAfter(), ostr, s, state, frame);
            if (limit_after_all)
                ostr << " ALL";
            if (limitUntil())
            {
                ostr << s.nl_or_ws << indent_str << "UNTIL ";
                formatLimitRangeBoundary(*limitUntil(), ostr, s, state, frame);
            }
        }
        else if (limitUntil())
        {
            ostr << s.nl_or_ws << indent_str << "UNTIL ";
            formatLimitRangeBoundary(*limitUntil(), ostr, s, state, frame);
        }
    }
    else if (limitOffset())
    {
        ostr << s.nl_or_ws << indent_str << "OFFSET ";
        limitOffset()->format(ostr, s, state, frame);
    }

    if (settings())
    {
        ostr << s.nl_or_ws << indent_str << "SETTINGS ";
        settings()->format(ostr, s, state, frame);
    }
}


/// Compatibility functions. TODO Remove.


static const ASTTableExpression * getFirstTableExpression(const ASTSelectQuery & select)
{
    if (!select.tables())
        return {};

    const auto & tables_in_select_query = select.tables()->as<ASTTablesInSelectQuery &>();
    if (tables_in_select_query.children.empty())
        return {};

    const auto & tables_element = tables_in_select_query.children[0]->as<ASTTablesInSelectQueryElement &>();
    if (!tables_element.table_expression)
        return {};

    return tables_element.table_expression->as<ASTTableExpression>();
}

static ASTTableExpression * getFirstTableExpression(ASTSelectQuery & select)
{
    if (!select.tables())
        return {};

    auto & tables_in_select_query = select.tables()->as<ASTTablesInSelectQuery &>();
    if (tables_in_select_query.children.empty())
        return {};

    auto & tables_element = tables_in_select_query.children[0]->as<ASTTablesInSelectQueryElement &>();
    if (!tables_element.table_expression)
        return {};

    return tables_element.table_expression->as<ASTTableExpression>();
}

static const ASTArrayJoin * getFirstArrayJoin(const ASTSelectQuery & select)
{
    if (!select.tables())
        return {};

    const auto & tables_in_select_query = select.tables()->as<ASTTablesInSelectQuery &>();
    if (tables_in_select_query.children.empty())
        return {};

    const ASTArrayJoin * array_join = nullptr;
    for (const auto & child : tables_in_select_query.children)
    {
        const auto & tables_element = child->as<ASTTablesInSelectQueryElement &>();
        if (tables_element.array_join)
        {
            if (!array_join)
                array_join = tables_element.array_join->as<ASTArrayJoin>();
            else
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Support for more than one ARRAY JOIN in query is not implemented");
        }
    }

    return array_join;
}

static const ASTTablesInSelectQueryElement * getFirstTableJoin(const ASTSelectQuery & select)
{
    if (!select.tables())
        return nullptr;

    const auto & tables_in_select_query = select.tables()->as<ASTTablesInSelectQuery &>();
    if (tables_in_select_query.children.empty())
        return nullptr;

    const ASTTablesInSelectQueryElement * joined_table = nullptr;
    for (const auto & child : tables_in_select_query.children)
    {
        const auto & tables_element = child->as<ASTTablesInSelectQueryElement &>();
        if (tables_element.table_join)
        {
            if (!joined_table)
                joined_table = &tables_element;
            else
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Multiple JOIN does not support the query.");
        }
    }

    return joined_table;
}


ASTPtr ASTSelectQuery::sampleSize() const
{
    const ASTTableExpression * table_expression = getFirstTableExpression(*this);
    if (!table_expression)
        return {};

    return table_expression->sample_size;
}


ASTPtr ASTSelectQuery::sampleOffset() const
{
    const ASTTableExpression * table_expression = getFirstTableExpression(*this);
    if (!table_expression)
        return {};

    return table_expression->sample_offset;
}


bool ASTSelectQuery::final() const
{
    const ASTTableExpression * table_expression = getFirstTableExpression(*this);
    if (!table_expression)
        return {};

    return table_expression->final;
}

bool ASTSelectQuery::withFill() const
{
    const ASTPtr order_by = orderBy();
    if (!order_by)
        return false;

    for (const auto & order_expression_element : order_by->children)
        if (order_expression_element->as<ASTOrderByElement &>().with_fill)
            return true;

    return false;
}


std::pair<ASTPtr, bool> ASTSelectQuery::arrayJoinExpressionList() const
{
    const ASTArrayJoin * array_join = getFirstArrayJoin(*this);
    if (!array_join)
        return {};

    bool is_left = (array_join->kind == ASTArrayJoin::Kind::Left);
    return {array_join->expression_list, is_left};
}

const ASTTablesInSelectQueryElement * ASTSelectQuery::join() const
{
    return getFirstTableJoin(*this);
}

bool ASTSelectQuery::hasJoin() const
{
    if (!tables())
        return false;

    const auto & tables_in_select_query = tables()->as<ASTTablesInSelectQuery &>();
    if (tables_in_select_query.children.empty())
        return false;

    for (const auto & child : tables_in_select_query.children)
    {
        const auto & tables_element = child->as<ASTTablesInSelectQueryElement &>();
        if (tables_element.table_join)
            return true;
    }

    return false;
}

static String getTableExpressionAlias(const ASTTableExpression * table_expression)
{
    if (table_expression->subquery)
        return table_expression->subquery->tryGetAlias();
    if (table_expression->table_function)
        return table_expression->table_function->tryGetAlias();
    if (table_expression->database_and_table_name)
        return table_expression->database_and_table_name->tryGetAlias();

    return String();
}

void ASTSelectQuery::replaceDatabaseAndTable(const String & database_name, const String & table_name)
{
    chassert(database_name != "_temporary_and_external_tables");
    replaceDatabaseAndTable(StorageID(database_name, table_name));
}

void ASTSelectQuery::replaceDatabaseAndTable(const StorageID & table_id)
{
    ASTTableExpression * table_expression = getFirstTableExpression(*this);

    if (!table_expression)
    {
        setExpression(Expression::TABLES, make_intrusive<ASTTablesInSelectQuery>());
        auto element = make_intrusive<ASTTablesInSelectQueryElement>();
        auto table_expr = make_intrusive<ASTTableExpression>();
        element->table_expression = table_expr;
        element->children.emplace_back(table_expr);
        tables()->children.emplace_back(element);
        table_expression = table_expr.get();
    }

    String table_alias = getTableExpressionAlias(table_expression);
    table_expression->setOrReplace(table_expression->database_and_table_name, make_intrusive<ASTTableIdentifier>(table_id));

    if (!table_alias.empty())
        table_expression->database_and_table_name->setAlias(table_alias);
}


void ASTSelectQuery::addTableFunction(const ASTPtr & table_function_ptr)
{
    ASTTableExpression * table_expression = getFirstTableExpression(*this);

    if (!table_expression)
    {
        setExpression(Expression::TABLES, make_intrusive<ASTTablesInSelectQuery>());
        auto element = make_intrusive<ASTTablesInSelectQueryElement>();
        auto table_expr = make_intrusive<ASTTableExpression>();
        element->table_expression = table_expr;
        element->children.emplace_back(table_expr);
        tables()->children.emplace_back(element);
        table_expression = table_expr.get();
    }

    String table_alias = getTableExpressionAlias(table_expression);
    /// Maybe need to modify the alias, so we should clone new table_function node
    table_expression->setOrReplace(table_expression->table_function, table_function_ptr->clone());
    table_expression->reset(table_expression->database_and_table_name);

    if (!table_alias.empty())
        table_expression->table_function->setAlias(table_alias);
}

void ASTSelectQuery::setExpression(Expression expr, ASTPtr && ast)
{
    if (ast)
    {
        auto it = positions.find(expr);
        if (it == positions.end())
        {
            positions[expr] = children.size();
            children.emplace_back(ast);
        }
        else
            children[it->second] = ast;
    }
    else
    {
        /// Removing the ORDER BY clause must also reset the `order_by_all` flag, because the flag
        /// without the clause is a malformed state: a later (re-)analysis of such a query would try
        /// to expand ALL over the missing clause. This cannot be done for `group_by_all`: unlike
        /// ORDER BY ALL, which is always parsed into a one-element ORDER BY list, GROUP BY ALL is
        /// legitimately represented as the flag with no GROUP BY expression until `expandGroupByAll`
        /// materializes the list (and the parser itself ends with `setExpression(GROUP_BY, nullptr)`
        /// for such queries), so the code that removes GROUP BY resets that flag explicitly.
        if (expr == Expression::ORDER_BY)
            order_by_all = false;

        if (positions.contains(expr))
        {
            size_t pos = positions[expr];
            children.erase(children.begin() + pos);
            positions.erase(expr);
            for (auto & pr : positions)
                if (pr.second > pos)
                    --pr.second;
        }
    }
}

ASTPtr & ASTSelectQuery::getExpression(Expression expr)
{
    if (!positions.contains(expr))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Get expression before set");
    return children[positions[expr]];
}

void ASTSelectQuery::normalizeChildrenOrder()
{
    /// Canonical order must match the order in which ParserSelectQuery calls setExpression.
    static constexpr Expression canonical_order[] =
    {
        Expression::WITH,
        Expression::SELECT,
        Expression::TABLES,
        Expression::ALIASES,
        Expression::CTE_ALIASES,
        Expression::PREWHERE,
        Expression::WHERE,
        Expression::GROUP_BY,
        Expression::HAVING,
        Expression::WINDOW,
        Expression::QUALIFY,
        Expression::ORDER_BY,
        Expression::LIMIT_BY_OFFSET,
        Expression::LIMIT_BY_LENGTH,
        Expression::LIMIT_BY,
        Expression::LIMIT_OFFSET,
        Expression::LIMIT_LENGTH,
        Expression::LIMIT_AFTER,
        Expression::LIMIT_UNTIL,
        Expression::SETTINGS,
        Expression::INTERPOLATE,
    };

    ASTs new_children;
    new_children.reserve(children.size());
    UnorderedMapWithMemoryTracking<Expression, size_t> new_positions;

    for (auto expr : canonical_order)
    {
        auto it = positions.find(expr);
        if (it != positions.end())
        {
            new_positions[expr] = new_children.size();
            new_children.push_back(children[it->second]);
        }
    }

    children = std::move(new_children);
    positions = std::move(new_positions);
}

void ASTSelectQuery::setFinal() // NOLINT method can be made const
{
    auto & tables_in_select_query = tables()->as<ASTTablesInSelectQuery &>();

    if (tables_in_select_query.children.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Tables list is empty, it's a bug");

    auto & tables_element = tables_in_select_query.children[0]->as<ASTTablesInSelectQueryElement &>();

    if (!tables_element.table_expression)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no table expression, it's a bug");

    tables_element.table_expression->as<ASTTableExpression &>().final = true;
}

bool ASTSelectQuery::hasQueryParameters() const
{
    if (!has_query_parameters.has_value())
    {
        /// A query parameter alias does not make a view parameterized: it is substituted at `CREATE VIEW`.
        has_query_parameters
            = !analyzeReceiveQueryParams(make_intrusive<ASTSelectQuery>(*this), /*include_deferred_expressions=*/ true, /*include_parametrised_aliases=*/ false)
                   .empty();
    }

    return  has_query_parameters.value();
}

NameToNameMap ASTSelectQuery::getQueryParameters() const
{
    if (!hasQueryParameters())
        return {};

    return analyzeReceiveQueryParamsWithType(make_intrusive<ASTSelectQuery>(*this));
}

void ASTSelectQuery::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "SelectQuery");

    if (recursive_with)
        w.writeBool("recursive_with", true);
    if (distinct)
        w.writeBool("distinct", true);
    if (group_by_all)
        w.writeBool("group_by_all", true);
    if (group_by_with_totals)
        w.writeBool("group_by_with_totals", true);
    if (group_by_with_rollup)
        w.writeBool("group_by_with_rollup", true);
    if (group_by_with_cube)
        w.writeBool("group_by_with_cube", true);
    /// `group_by_with_constant_keys` is not SQL syntax: `ExpressionAnalyzer` derives it after
    /// inspecting/optimizing constant `GROUP BY` keys, so a parsed AST never legitimately carries it.
    /// It is intentionally not serialized (and not read back) so `clickhouse_json` cannot lie about
    /// analysis state.
    if (group_by_with_grouping_sets)
        w.writeBool("group_by_with_grouping_sets", true);
    if (order_by_all)
        w.writeBool("order_by_all", true);
    if (shuffle)
        w.writeBool("shuffle", true);
    if (limit_with_ties)
        w.writeBool("limit_with_ties", true);
    if (limit_by_all)
        w.writeBool("limit_by_all", true);
    if (limit_after_all)
        w.writeBool("limit_after_all", true);

    w.writeChild("with", with());
    w.writeChild("select", select());
    w.writeChild("tables", tables());
    w.writeChild("aliases", aliases());
    w.writeChild("cte_aliases", cteAliases());
    w.writeChild("prewhere", prewhere());
    w.writeChild("where", where());
    w.writeChild("group_by", groupBy());
    w.writeChild("having", having());
    w.writeChild("window", window());
    w.writeChild("qualify", qualify());
    w.writeChild("order_by", orderBy());
    w.writeChild("limit_by_offset", limitByOffset());
    w.writeChild("limit_by_length", limitByLength());
    w.writeChild("limit_by", limitBy());
    w.writeChild("limit_offset", limitOffset());
    w.writeChild("limit_length", limitLength());
    w.writeChild("limit_after", limitAfter());
    w.writeChild("limit_until", limitUntil());
    w.writeChild("settings", settings());
    w.writeChild("interpolate", interpolate());
}

void ASTSelectQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    recursive_with = r.getBool("recursive_with");
    distinct = r.getBool("distinct");
    group_by_all = r.getBool("group_by_all");
    group_by_with_totals = r.getBool("group_by_with_totals");
    group_by_with_rollup = r.getBool("group_by_with_rollup");
    group_by_with_cube = r.getBool("group_by_with_cube");
    /// `group_by_with_constant_keys` is analysis-derived, not parser-produced, so it is intentionally
    /// not read from JSON (see `writeJSON`): accepting it would let `clickhouse_json` lie about analysis
    /// state (e.g. drive the constant-key empty-result path with no constant `GROUP BY` in the SQL).
    group_by_with_grouping_sets = r.getBool("group_by_with_grouping_sets");
    order_by_all = r.getBool("order_by_all");
    limit_with_ties = r.getBool("limit_with_ties");
    limit_by_all = r.getBool("limit_by_all");
    limit_after_all = r.getBool("limit_after_all");

    auto setExpr = [&](const char * key, ASTSelectQuery::Expression expr)
    {
        auto child = r.readExpressionChild(key);
        if (child)
            this->setExpression(expr, std::move(child));
    };

    /// These clauses are parser-owned `ASTExpressionList`s that `formatImpl` formats via
    /// `as<ASTExpressionList &>()` (the multiline paths) and analysis iterates as lists, so a scalar
    /// node from malformed `clickhouse_json` would reach an internal cast. Restore them with a typed read.
    auto setExprList = [&](const char * key, ASTSelectQuery::Expression expr)
    {
        if (auto child = r.readScreenedChildOfType<ASTExpressionList>(key))
            this->setExpression(expr, std::move(child));
    };

    setExprList("with", Expression::WITH);
    setExpr("select", Expression::SELECT);

    /// `tables` is a parser-owned `ASTTablesInSelectQuery`. SELECT analysis and helpers
    /// (`QueryTreeBuilder`, `getFirstTableExpression`, INSERT ... SELECT handling, etc.) downcast
    /// `tables()` unconditionally, so a different node type from malformed `clickhouse_json` must be
    /// rejected here with `BAD_ARGUMENTS` instead of reaching an internal downcast path later.
    if (auto tables_child = r.readScreenedChildOfType<ASTTablesInSelectQuery>("tables"))
        this->setExpression(Expression::TABLES, std::move(tables_child));

    /// Both column `aliases` (`SELECT ... (a, b)`) and `cte_aliases` (`WITH (a, b) AS (...)`) are
    /// parser-produced as an `ASTExpressionList` of `ASTIdentifier` (`ParserAliasesExpressionList`).
    /// `QueryTreeBuilder::buildSelectWithUnionExpression` does `aliases->as<ASTExpressionList &>()`
    /// then `column_alias->as<ASTIdentifier &>()`, so validate both layers here for either list.
    auto setIdentifierList = [&](const char * key, ASTSelectQuery::Expression expr, const char * what)
    {
        if (auto list_child = r.readChildOfType<ASTExpressionList>(key))
        {
            for (const auto & alias : list_child->children)
                if (!alias || !alias->as<ASTIdentifier>())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} must be identifiers during AST JSON deserialization", what);
            this->setExpression(expr, std::move(list_child));
        }
    };

    setIdentifierList("aliases", Expression::ALIASES, "SELECT column aliases");
    setIdentifierList("cte_aliases", Expression::CTE_ALIASES, "CTE column aliases");
    setExpr("prewhere", Expression::PREWHERE);
    setExpr("where", Expression::WHERE);
    setExprList("group_by", Expression::GROUP_BY);
    setExpr("having", Expression::HAVING);
    setExprList("window", Expression::WINDOW);
    setExpr("qualify", Expression::QUALIFY);
    setExprList("order_by", Expression::ORDER_BY);
    setExpr("limit_by_offset", Expression::LIMIT_BY_OFFSET);
    setExpr("limit_by_length", Expression::LIMIT_BY_LENGTH);
    setExprList("limit_by", Expression::LIMIT_BY);
    setExpr("limit_offset", Expression::LIMIT_OFFSET);
    setExpr("limit_length", Expression::LIMIT_LENGTH);
    setExpr("limit_after", Expression::LIMIT_AFTER);
    setExpr("limit_until", Expression::LIMIT_UNTIL);
    /// `settings` (`SELECT ... SETTINGS`) is parser-produced as an `ASTSetQuery`; `QueryTreeBuilder`
    /// does `select_settings->as<ASTSetQuery &>()`, so reject any other node type here.
    if (auto settings_child = r.readChildOfType<ASTSetQuery>("settings"))
        this->setExpression(Expression::SETTINGS, std::move(settings_child));

    /// A SELECT query must always have a SELECT list, and `formatImpl` relies on it
    /// being an `ASTExpressionList` (it is unconditionally cast and formatted).
    ASTPtr select_list = select();
    if (!select_list)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing SELECT list during AST JSON deserialization");
    if (!select_list->as<ASTExpressionList>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SELECT list must be an expression list during AST JSON deserialization");

    /// Every ORDER BY element is parser-produced as an `ASTOrderByElement`; `formatImpl` and sort-key
    /// extraction downcast them. Reject any other child type from malformed `clickhouse_json`.
    if (auto order_by_list = orderBy())
        for (const auto & order_by_element : order_by_list->children)
            if (!order_by_element || !order_by_element->as<ASTOrderByElement>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ORDER BY elements must be order-by elements during AST JSON deserialization");

    /// `INTERPOLATE` is parser-produced only as an `ASTExpressionList` of `ASTInterpolateElement`s
    /// under an `ORDER BY ... WITH FILL` clause. `formatImpl`/analysis do `interpolate()->children`
    /// then `elem->as<ASTInterpolateElement &>()`, and the clause is formatted only inside the
    /// `orderBy()` branch. Restore it with a typed read, validate every child, and reject it unless the
    /// ORDER BY list carries a `WITH FILL` element (the parser cannot produce it otherwise, and
    /// `formatImpl` would silently drop it). An empty list is the valid `INTERPOLATE`-all form.
    if (auto interpolate_child = r.readScreenedChildOfType<ASTExpressionList>("interpolate"))
    {
        for (const auto & elem : interpolate_child->children)
            if (!elem || !elem->as<ASTInterpolateElement>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "INTERPOLATE elements must be interpolate elements during AST JSON deserialization");
        this->setExpression(Expression::INTERPOLATE, std::move(interpolate_child));
    }
    if (interpolate())
    {
        bool has_with_fill = false;
        if (auto order_by_list = orderBy())
            for (const auto & e : order_by_list->children)
                if (const auto * obe = e->as<ASTOrderByElement>(); obe && obe->with_fill)
                {
                    has_with_fill = true;
                    break;
                }
        if (!has_with_fill)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "INTERPOLATE requires an ORDER BY ... WITH FILL element during AST JSON deserialization");
    }

    if (r.getBool("shuffle"))
    {
        if (orderBy() || order_by_all)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use SHUFFLE together with ORDER BY during AST JSON deserialization");
        shuffle = true;
    }

    /// `order_by_all` is only meaningful together with an ORDER BY clause, because
    /// `formatImpl` recovers the sort direction and null ordering from the first
    /// element of the ORDER BY list (which must be an `ASTOrderByElement`).
    if (order_by_all)
    {
        ASTPtr order_by_list = orderBy();
        if (!order_by_list || order_by_list->children.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "order_by_all requires a non-empty ORDER BY clause during AST JSON deserialization");
        if (!order_by_list->children[0]->as<ASTOrderByElement>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The first ORDER BY element must be an order-by element when order_by_all is set during AST JSON deserialization");
    }

    /// `GROUP BY ALL` and an explicit `GROUP BY` list are mutually exclusive: `formatImpl`
    /// emits `GROUP BY ALL` and drops the list, so the SQL parser can never produce both.
    if (group_by_all && groupBy())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "group_by_all cannot be set together with a GROUP BY list during AST JSON deserialization");

    /// `recursive_with` is set by the parser only after parsing `WITH`, so it always has a `with` list.
    /// `formatImpl` emits `recursive_with` only inside the `with()` branch, but analysis trusts the flag
    /// regardless (e.g. `AddDefaultDatabaseVisitor` does `select.with()->children` when it is set), so a
    /// flag without a `with` child would reach a null dereference. Reject it.
    if (recursive_with && !with())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "recursive_with requires a WITH clause during AST JSON deserialization");

    /// `group_by_with_grouping_sets` is produced only by `GROUP BY GROUPING SETS (...)`, where
    /// `ParserGroupingSetsExpressionListElements` wraps every grouping set as a nested `ASTExpressionList`.
    /// The analyzer relies on that shape (`group_asts[i]->as<const ASTExpressionList>()->children`), so
    /// require a non-empty `GROUP BY` whose every child is an `ASTExpressionList` when the flag is set.
    if (group_by_with_grouping_sets)
    {
        auto group_by_list = groupBy();
        if (!group_by_list || group_by_list->children.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "group_by_with_grouping_sets requires a non-empty GROUP BY clause during AST JSON deserialization");
        for (const auto & grouping_set : group_by_list->children)
            if (!grouping_set || !grouping_set->as<ASTExpressionList>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "GROUP BY GROUPING SETS elements must be expression lists during AST JSON deserialization");
    }

    /// `LIMIT BY ALL` is parser-produced with an *empty* `limit_by` `ASTExpressionList` (which
    /// `writeJSON` serializes), so reading the writer's own output must keep working — only a
    /// *non-empty* explicit `LIMIT BY` list is mutually exclusive with `LIMIT BY ALL`.
    if (limit_by_all && limitBy() && !limitBy()->children.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "limit_by_all cannot be set together with a non-empty LIMIT BY list during AST JSON deserialization");

    /// `WITH TIES` is a modifier of `LIMIT length`; `formatImpl` only emits it inside the
    /// `LIMIT length` branch, so it is meaningless without a LIMIT length child.
    if (limit_with_ties && !limitLength())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "limit_with_ties requires a LIMIT length clause during AST JSON deserialization");

    /// `ParserSelectQuery` rejects `LIMIT ... WITH TIES` without an `ORDER BY` clause, and
    /// `InterpreterSelectQuery` otherwise hits a `LOGICAL_ERROR` (`LIMIT WITH TIES without ORDER BY`).
    /// Reject the parser-impossible shape at the JSON boundary.
    if (limit_with_ties && !orderBy())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "limit_with_ties requires an ORDER BY clause during AST JSON deserialization");

    /// `ALL` is a modifier of `LIMIT AFTER`; `formatImpl` only emits it after the `AFTER` expression.
    if (limit_after_all && !limitAfter())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "limit_after_all requires a LIMIT AFTER expression during AST JSON deserialization");

    /// `ParserSelectQuery` never produces an offset without a length next to a range, and `formatImpl`
    /// has no syntax for that shape.
    if (limitOffset() && !limitLength() && (limitAfter() || limitUntil()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "limit_offset requires a LIMIT length clause together with LIMIT AFTER/UNTIL during AST JSON deserialization");
}

}
