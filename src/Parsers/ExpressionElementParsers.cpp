#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <span>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <Poco/String.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Common/BinStringDecodeHelper.h>
#include <Common/Hex.h>
#include <Common/PODArray.h>
#include <Common/StringUtils.h>
#include <Common/likePatternToRegexp.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Common/FieldVisitorToString.h>

#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ParserDataType.h>
#include <Parsers/LiteralTokenInfo.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/DumpASTNode.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTCollation.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserExplainQuery.h>

#include <Parsers/StorageID.h>

#include <algorithm>
#include <Core/UUID.h>
#include <base/sanitizer_defs.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SYNTAX_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace
{
/// Helper to record literal token positions in the map stored in Expected.
/// The char* pointers reference the original query string buffer.
///
/// The only place `has_token_info` is set, which is what lets a consumer tell a recorded
/// literal from a synthesized one sitting at a recorded literal's freed address.
///
/// Why insert_or_assign: When parsing nested literals like tuples `(1, 2)`,
/// the parser may reuse memory addresses due to make_shared's small object optimization.
/// The final composite literal may get the same address as an earlier element.
/// We want the token info for the final literal, so insert_or_assign overwrites earlier entries.
inline void recordLiteralTokens(ASTLiteral * literal, IParser::Pos begin, IParser::Pos end, Expected & expected)
{
    if (expected.literal_token_map)
    {
        --end;
        expected.literal_token_map->insert_or_assign(literal, LiteralTokenInfo{begin->begin, end->end});
        literal->setHasTokenInfo(true);
    }
}

/// Forget the token positions of the literals in `ast`, which is about to be discarded - see
/// `LiteralTokenMap::forget`. Recording positions and discarding subtrees are both ordinary things
/// for a parser to do, so whoever does the second has to undo the first.
void forgetLiteralTokens(const IAST & ast, Expected & expected)
{
    if (!expected.literal_token_map)
        return;

    if (const auto * literal = ast.as<ASTLiteral>())
        expected.literal_token_map->forget(literal);

    for (const auto & child : ast.children)
        forgetLiteralTokens(*child, expected);
}

String ilikePatternToRegexp(const String & pattern)
{
    return "(?i)" + likePatternToRegexp(pattern);
}

bool parseColumnsMatcherFromLikePattern(IParser::Pos & pos, Expected & expected, bool qualified, ASTPtr & node)
{
    bool case_insensitive = false;
    if (ParserKeyword(Keyword::ILIKE).ignore(pos, expected))
        case_insensitive = true;
    else if (!ParserKeyword(Keyword::LIKE).ignore(pos, expected))
        return false;

    ParserStringLiteral string_literal;
    ASTPtr like_pattern;
    if (!string_literal.parse(pos, like_pattern, expected))
        return true;

    const auto & like_pattern_str = like_pattern->as<ASTLiteral &>().value.safeGet<String>();
    const auto pattern = case_insensitive ? ilikePatternToRegexp(like_pattern_str) : likePatternToRegexp(like_pattern_str);
    if (qualified)
    {
        auto columns_matcher = make_intrusive<ASTQualifiedColumnsRegexpMatcher>();
        columns_matcher->setPattern(pattern);
        node = std::move(columns_matcher);
        return true;
    }

    auto columns_matcher = make_intrusive<ASTColumnsRegexpMatcher>();
    columns_matcher->setPattern(pattern);
    node = std::move(columns_matcher);
    return true;
}

void attachColumnTransformers(ASTPtr & matcher, ASTPtr transformers)
{
    if (!transformers || transformers->children.empty())
        return;

    ASTPtr * matcher_transformers = nullptr;

    if (auto * asterisk = matcher->as<ASTAsterisk>())
    {
        matcher_transformers = &asterisk->transformers;
    }
    else if (auto * qualified_asterisk = matcher->as<ASTQualifiedAsterisk>())
    {
        matcher_transformers = &qualified_asterisk->transformers;
    }
    else if (auto * columns_matcher = matcher->as<ASTColumnsRegexpMatcher>())
    {
        matcher_transformers = &columns_matcher->transformers;
    }
    else
    {
        auto & qualified_columns_matcher = matcher->as<ASTQualifiedColumnsRegexpMatcher &>();
        matcher_transformers = &qualified_columns_matcher.transformers;
    }

    *matcher_transformers = std::move(transformers);
    matcher->children.push_back(*matcher_transformers);
}

}

/*
 * Build an AST with the following structure:
 *
 * ```
 * SelectWithUnionQuery (children 1)
 *  ExpressionList (children 1)
 *   SelectQuery (children 2)
 *    ExpressionList (children 1)
 *     Asterisk
 *    TablesInSelectQuery (children 1)
 *     TablesInSelectQueryElement (children 1)
 *      TableExpression (children 1)
 *       Function <...>
 * ```
 */
static ASTPtr buildSelectFromTableFunction(const boost::intrusive_ptr<ASTFunction> & ast_function)
{
    auto result_select_query = make_intrusive<ASTSelectWithUnionQuery>();

    {
        auto select_ast = make_intrusive<ASTSelectQuery>();
        select_ast->setExpression(ASTSelectQuery::Expression::SELECT, make_intrusive<ASTExpressionList>());
        select_ast->select()->children.push_back(make_intrusive<ASTAsterisk>());

        auto list_of_selects = make_intrusive<ASTExpressionList>();
        list_of_selects->children.push_back(select_ast);

        result_select_query->children.push_back(std::move(list_of_selects));
        result_select_query->list_of_selects = result_select_query->children.back();

        {
            auto tables = make_intrusive<ASTTablesInSelectQuery>();
            select_ast->setExpression(ASTSelectQuery::Expression::TABLES, tables);
            auto tables_elem = make_intrusive<ASTTablesInSelectQueryElement>();
            auto table_expr = make_intrusive<ASTTableExpression>();
            tables->children.push_back(tables_elem);
            tables_elem->table_expression = table_expr;
            tables_elem->children.push_back(table_expr);

            table_expr->table_function = ast_function;
            table_expr->children.push_back(table_expr->table_function);
        }
    }

    return result_select_query;
}

struct FailedSubqueryReadings
{
    /// The value of `starts_with_valid_select_or_explain` of each failed reading.
    UnorderedMapWithMemoryTracking<const char *, bool> starts_with_valid_select_or_explain;
};

bool ParserSubquery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    starts_with_valid_select_or_explain = false;

    if (pos->type != TokenType::OpeningRoundBracket)
        return false;
    const char * const opening_bracket = pos->begin;

    /// The reading of a subquery depends only on where it starts, but a failed one is retried at the same
    /// position by every enclosing alternative (a parenthesized expression, a tuple, a function argument,
    /// a quantified comparison, a union element), and these alternatives nest. Without remembering the
    /// failures, the parse time is exponential in the nesting depth of such brackets.
    if (expected.failed_subquery_readings)
    {
        const auto & failed = expected.failed_subquery_readings->starts_with_valid_select_or_explain;
        if (auto it = failed.find(opening_bracket); it != failed.end())
        {
            starts_with_valid_select_or_explain = it->second;
            return false;
        }
    }

    bool parsed = parseSubquery(pos, node, expected);
    if (!parsed)
    {
        if (!expected.failed_subquery_readings)
            expected.failed_subquery_readings = std::make_shared<FailedSubqueryReadings>();
        expected.failed_subquery_readings->starts_with_valid_select_or_explain[opening_bracket] = starts_with_valid_select_or_explain;
    }
    return parsed;
}

bool ParserSubquery::parseSubquery(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserWithOptionalAlias select(std::make_unique<ParserSelectWithUnionQuery>(), false);
    ParserExplainQuery explain;

    /// A subquery in the FROM-first form, where the SELECT clause is omitted (`(FROM t)` means
    /// `(SELECT * FROM t)`), starts with a word that is also a valid unquoted column name: `from`.
    /// Unlike a leading `SELECT`, `EXPLAIN` or `VALUES`, that word is therefore not evidence that the
    /// parentheses hold a subquery at all. Where the contents read as an expression over a column
    /// named `from`, that older reading wins and these are not a subquery.
    if (parenthesesHoldExpressionOverColumnNamedFrom(pos))
        return false;
    ++pos;

    /// Lookahead for inner subquery
    const bool possible_inner_subquery = pos->type == TokenType::OpeningRoundBracket;

    const bool starts_with_from_clause
        = pos->type == TokenType::BareWord && equalsCaseInsensitive(std::string_view(pos->begin, pos->size()), "from");

    ASTPtr result_node = nullptr;

    if (ASTPtr select_node; select.parse(pos, select_node, expected))
    {
        result_node = std::move(select_node);
    }
    else if (ASTPtr explain_node; explain.parse(pos, explain_node, expected))
    {
        const auto & explain_query = explain_node->as<const ASTExplainQuery &>();

        if (explain_query.getTableFunction() || explain_query.getTableOverride())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "EXPLAIN in a subquery cannot have a table function or table override");

        if (ASTPtr explained_query = explain_query.getExplainedQuery())
            if (const auto * explained_query_with_output = dynamic_cast<const ASTQueryWithOutput *>(explained_query.get()))
                if (explained_query_with_output->hasOutputOptions())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "EXPLAIN in a subquery cannot have output options, such as FORMAT or INTO OUTFILE");

        /// Replace subquery `(EXPLAIN <kind> <explain_settings> SELECT ...)`
        /// with `(SELECT * FROM viewExplain('<kind>', '<explain_settings>', (SELECT ...)))`

        String kind_str = ASTExplainQuery::toString(explain_query.getKind());

        String settings_str;
        if (ASTPtr settings_ast = explain_query.getSettings())
        {
            if (!settings_ast->as<ASTSetQuery>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "EXPLAIN settings must be a SET query");
            if (explain_query.getSettingsText().empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "EXPLAIN settings have no source text");
            settings_str = astText(*settings_ast, explain_query.getSettingsText());
        }

        const ASTPtr & explained_ast = explain_query.getExplainedQuery();
        if (explained_ast)
        {
            if (!explained_ast->as<ASTSelectWithUnionQuery>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "EXPLAIN inside subquery supports only SELECT queries");

            auto view_explain = makeASTFunction("viewExplain",
                make_intrusive<ASTLiteral>(kind_str),
                make_intrusive<ASTLiteral>(settings_str),
                make_intrusive<ASTSubquery>(explained_ast));
            result_node = buildSelectFromTableFunction(view_explain);
        }
        else
        {
            auto view_explain = makeASTFunction("viewExplain",
                make_intrusive<ASTLiteral>(kind_str),
                make_intrusive<ASTLiteral>(settings_str));
            result_node = buildSelectFromTableFunction(view_explain);
        }
    }
    else if (ParserKeyword(Keyword::VALUES).ignore(pos, expected))
    {
        /// SQL standard VALUES clause: (VALUES (1, 'a'), (2, 'b'))
        /// Rewrite as SELECT * FROM SQLStandardValues((1, 'a'), (2, 'b'))
        if (pos->type != TokenType::OpeningRoundBracket)
            return false;

        auto args = make_intrusive<ASTExpressionList>();
        ParserExpression expr_parser;

        ASTPtr value_expr;
        if (!expr_parser.parse(pos, value_expr, expected))
            return false;
        args->children.push_back(std::move(value_expr));

        while (pos->type == TokenType::Comma)
        {
            ++pos;
            if (!expr_parser.parse(pos, value_expr, expected))
                return false;
            args->children.push_back(std::move(value_expr));
        }

        auto values_func = make_intrusive<ASTFunction>();
        values_func->name = "SQLStandardValues";
        values_func->arguments = args;
        values_func->children.push_back(values_func->arguments);

        result_node = buildSelectFromTableFunction(values_func);
    }
    else
    {
        return false;
    }

    /// Inner subquery should be handled separately
    starts_with_valid_select_or_explain = !possible_inner_subquery && !starts_with_from_clause && result_node != nullptr;

    if (pos->type != TokenType::ClosingRoundBracket)
        return false;
    ++pos;

    node = make_intrusive<ASTSubquery>(std::move(result_node));
    return true;
}


bool ParserIdentifier::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    /// Identifier in backquotes or in double quotes or in English-style Unicode double quotes
    if (pos->type == TokenType::QuotedIdentifier)
    {
        /// The case of Unicode quotes. No escaping is supported. Assuming UTF-8.
        if (*pos->begin == '\xE2' && pos->size() >= 6)
        {
            if (pos->size() == 6) /// Empty Unicode-quoted identifiers are not allowed.
                return false;
            node = make_intrusive<ASTIdentifier>(String(pos->begin + 3, pos->end - 3));
            ++pos;
            return true;
        }

        ReadBufferFromMemory buf(pos->begin, pos->size());
        String s;

        if (*pos->begin == '`')
            readBackQuotedStringWithSQLStyle(s, buf);
        else
            readDoubleQuotedStringWithSQLStyle(s, buf);

        if (s.empty())    /// Identifiers "empty string" are not allowed.
            return false;

        node = make_intrusive<ASTIdentifier>(s);
        ++pos;
        return true;
    }
    if (pos->type == TokenType::BareWord)
    {
        node = make_intrusive<ASTIdentifier>(String(pos->begin, pos->end));
        ++pos;
        return true;
    }
    if (allow_query_parameter && pos->type == TokenType::OpeningCurlyBrace)
    {
        ++pos;
        if (pos->type != TokenType::BareWord)
        {
            expected.add(pos, "substitution name (identifier)");
            return false;
        }

        String name(pos->begin, pos->end);
        ++pos;

        if (pos->type != TokenType::Colon)
        {
            expected.add(pos, "colon between name and type");
            return false;
        }

        ++pos;

        if (pos->type != TokenType::BareWord)
        {
            expected.add(pos, "substitution type (identifier)");
            return false;
        }

        String type(pos->begin, pos->end);
        ++pos;

        if (type != "Identifier")
        {
            expected.add(pos, "substitution type (identifier)");
            return false;
        }

        if (pos->type != TokenType::ClosingCurlyBrace)
        {
            expected.add(pos, "closing curly brace");
            return false;
        }
        ++pos;

        node = make_intrusive<ASTIdentifier>("", make_intrusive<ASTQueryParameter>(name, type));
        return true;
    }
    return false;
}


bool ParserTableAsStringLiteralIdentifier::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (pos->type != TokenType::StringLiteral)
        return false;

    ReadBufferFromMemory in(pos->begin, pos->size());
    String s;

    if (!tryReadQuotedString(s, in))
    {
        expected.add(pos, "string literal");
        return false;
    }

    if (in.count() != pos->size())
    {
        expected.add(pos, "string literal");
        return false;
    }

    if (s.empty())
    {
        expected.add(pos, "non-empty string literal");
        return false;
    }

    node = make_intrusive<ASTTableIdentifier>(s);
    ++pos;
    return true;
}

namespace
{

/// Parser of syntax sugar for reading JSON subcolumns of type Array(JSON):
/// json.a.b[][].c -> json.a.b.:Array(Array(JSON)).c
class ParserArrayOfJSONIdentifierAddition : public IParserBase
{
public:
    [[nodiscard]] String getLastArrayOfJSONSubcolumnIdentifier() const
    {
        String subcolumn = ":`";
        for (size_t i = 0; i != last_array_level; ++i)
            subcolumn += "Array(";
        subcolumn += "JSON";
        for (size_t i = 0; i != last_array_level; ++i)
            subcolumn += ")";
        return subcolumn + "`";
    }

protected:
    [[nodiscard]] const char * getName() const override { return "ParserArrayOfJSONIdentifierDelimiter"; }

    bool parseImpl(Pos & pos, ASTPtr & /*node*/, Expected & expected) override
    {
        last_array_level = 0;
        ParserTokenSequence brackets_parser(TokenType::OpeningSquareBracket, TokenType::ClosingSquareBracket);
        if (!brackets_parser.check(pos, expected))
            return false;
        ++last_array_level;
        while (brackets_parser.check(pos, expected))
            ++last_array_level;
        return true;
    }

private:
    size_t last_array_level{};
};

}

bool ParserCompoundIdentifier::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserIdentifier element_parser(options.allow_query_parameter, options.highlight);
    ParserTokenSequence json_dynamic_type_delimiter(TokenType::Dot, TokenType::Colon);
    ParserTokenSequence json_prefix_delimiter(TokenType::Dot, TokenType::Caret);
    ParserTokenSequence json_combined_delimiter(TokenType::Dot, TokenType::At);
    ParserToken dot_delimiter(TokenType::Dot);
    const std::array<std::pair<IParser *, SpecialDelimiter>, 4> all_delimiter_parsers{{
        {&json_dynamic_type_delimiter, SpecialDelimiter::JSON_PATH_DYNAMIC_TYPE},
        {&json_prefix_delimiter, SpecialDelimiter::JSON_PATH_PREFIX},
        {&json_combined_delimiter, SpecialDelimiter::JSON_PATH_COMBINED},
        {&dot_delimiter, SpecialDelimiter::NONE},
    }};
    /// `allow_json_subcolumns` enables the `.:Type`, `.^path` and `.@path` delimiters; otherwise they stay unconsumed
    const std::span<const std::pair<IParser *, SpecialDelimiter>> delimiter_parsers
        = options.allow_json_subcolumns ? std::span(all_delimiter_parsers) : std::span(all_delimiter_parsers).last(1);
    ParserArrayOfJSONIdentifierAddition array_of_json_identifier_addition;

    Strings parts;
    SpecialDelimiter last_special_delimiter = SpecialDelimiter::NONE;
    ASTs params;

    bool is_first = true;
    Pos begin = pos;
    while (true)
    {
        ASTPtr element;
        if (!element_parser.parse(pos, element, expected)
            || (last_special_delimiter != SpecialDelimiter::NONE && element->as<ASTIdentifier>()->isParam()))
        {
            if (is_first)
                return false;
            pos = begin;
            break;
        }

        if (last_special_delimiter != SpecialDelimiter::NONE)
        {
            parts.push_back(static_cast<char>(last_special_delimiter) + backQuote(getIdentifierName(element)));
        }
        else
        {
            parts.push_back(getIdentifierName(element));
            if (parts.back().empty())
                params.push_back(element->as<ASTIdentifier>()->getParam());

            /// Check if we have Array of JSON subcolumn additioon after identifier
            /// and replace it with corresponding type subcolumn.
            if (!is_first && options.allow_json_subcolumns && array_of_json_identifier_addition.check(pos, expected))
                parts.push_back(array_of_json_identifier_addition.getLastArrayOfJSONSubcolumnIdentifier());
        }

        is_first = false;
        begin = pos;
        bool parsed_delimiter = false;
        for (const auto & [parser, special_delimiter] : delimiter_parsers)
        {
            if (parser->check(pos, expected))
            {
                parsed_delimiter = true;
                last_special_delimiter = special_delimiter;
                break;
            }
        }

        if (!parsed_delimiter)
        {
            pos = begin;
            break;
        }
    }

    ParserKeyword s_uuid(Keyword::UUID);
    UUID uuid = UUIDHelpers::Nil;
    bool has_uuid_clause = false;

    if (options.allow_uuid_clause && s_uuid.ignore(pos, expected))
    {
        ParserStringLiteral uuid_p;
        ASTPtr ast_uuid;
        if (!uuid_p.parse(pos, ast_uuid, expected))
            return false;
        uuid = parseFromString<UUID>(ast_uuid->as<ASTLiteral>()->value.safeGet<String>());
        has_uuid_clause = true;
    }

    if (options.table_name)
    {
        if (parts.size() > 2)
        {
            /// the parts are kept, `ASTTableIdentifier` folds them; a parameter is allowed only as the first part
            for (size_t i = 1; i < parts.size(); ++i)
                if (parts[i].empty())
                    return false;
            node = make_intrusive<ASTTableIdentifier>(std::move(parts), std::move(params));
        }
        else if (parts.size() == 1)
            node = make_intrusive<ASTTableIdentifier>(parts[0], std::move(params));
        else
            node = make_intrusive<ASTTableIdentifier>(parts[0], parts[1], std::move(params));
        node->as<ASTTableIdentifier>()->uuid = uuid;
        node->as<ASTTableIdentifier>()->has_uuid = has_uuid_clause;
    }
    else
        node = make_intrusive<ASTIdentifier>(std::move(parts), false, std::move(params));

    return true;
}

std::optional<std::pair<char, String>> ParserCompoundIdentifier::splitSpecialDelimiterAndIdentifierIfAny(const String & name)
{
    /// Identifier with special delimiter looks like this: <special_delimiter>`<identifier>`.
    if (name.size() < 3
        || (name[0] != char(SpecialDelimiter::JSON_PATH_DYNAMIC_TYPE) && name[0] != char(SpecialDelimiter::JSON_PATH_PREFIX) && name[0] != char(SpecialDelimiter::JSON_PATH_COMBINED))
        || name[1] != '`' || name.back() != '`')
        return std::nullopt;

    String identifier;
    ReadBufferFromMemory buf(std::string_view{name}.substr(1));
    readBackQuotedString(identifier, buf);
    return std::make_pair(name[0], identifier);
}


struct FailedDataTypeReadings
{
    UnorderedSetWithMemoryTracking<const char *> positions;
};

std::optional<String> parseDataTypeAsText(IParser::Pos & pos, Expected & expected)
{
    /// A reading of a type depends only on where it starts, and the `::` operator repeats the failed one of
    /// `ParserCastOperator`. Types hold casts in the parameters of aggregate functions, so a repeated failure would nest.
    if (expected.failed_data_type_readings && expected.failed_data_type_readings->positions.contains(pos->begin))
        return {};

    ASTPtr type_ast;
    IParser::Pos type_begin = pos;
    if (!ParserDataType().parse(pos, type_ast, expected))
    {
        if (!expected.failed_data_type_readings)
            expected.failed_data_type_readings = std::make_shared<FailedDataTypeReadings>();
        expected.failed_data_type_readings->positions.insert(type_begin->begin);
        return {};
    }

    String text = astText(*type_ast, textBetween(type_begin, pos));

    /// The type AST does not outlive this function, and the literals in it - the arguments of the
    /// type, such as the scale of a `Decimal32(3)` - are recorded in the literal token map. Their
    /// addresses become available for reuse the moment the AST goes, and the very next literal the
    /// caller creates is likely to land on one of them: `CAST` keeps its type as a string, so
    /// `36610.111::Decimal32(3)` builds two literals right here. One inheriting the token range of
    /// the scale would make `ValuesBlockInputFormat` build a template that replaces the `3`.
    forgetLiteralTokens(*type_ast, expected);

    return text;
}

ASTPtr createFunctionCast(const ASTPtr & expr_ast, String type_text)
{
    /// Convert to canonical representation in functional form: CAST(expr, 'type')
    auto type_literal = make_intrusive<ASTLiteral>(std::move(type_text));
    return makeASTFunction("CAST", expr_ast, std::move(type_literal));
}


bool ParserFilterClause::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    chassert(node);
    ASTFunction & function = dynamic_cast<ASTFunction &>(*node);

    ParserToken parser_opening_bracket(TokenType::OpeningRoundBracket);
    if (!parser_opening_bracket.ignore(pos, expected))
    {
        return false;
    }

    ParserKeyword parser_where(Keyword::WHERE);
    if (!parser_where.ignore(pos, expected))
    {
        return false;
    }
    ParserExpressionList parser_condition(false);
    ASTPtr condition;
    if (!parser_condition.parse(pos, condition, expected) || condition->children.size() != 1)
    {
        return false;
    }

    ParserToken parser_closing_bracket(TokenType::ClosingRoundBracket);
    if (!parser_closing_bracket.ignore(pos, expected))
    {
        return false;
    }

    if (function.name == "count")
    {
        /// Remove child from function.arguments if it's '*' because countIf(*) is not supported.
        /// See https://github.com/ClickHouse/ClickHouse/issues/61004
        auto & children = function.arguments->children;
        children.erase(std::remove_if(children.begin(), children.end(), [] (const ASTPtr & child)
        {
            return typeid_cast<const ASTAsterisk *>(child.get()) || typeid_cast<const ASTQualifiedAsterisk *>(child.get());
        }), children.end());
    }

    function.name += "If";
    function.arguments->children.push_back(condition->children[0]);
    return true;
}

bool ParserWindowReference::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    chassert(node);
    ASTFunction & function = dynamic_cast<ASTFunction &>(*node);

    // Variant 1:
    // function_name ( * ) OVER window_name
    if (pos->type != TokenType::OpeningRoundBracket)
    {
        ASTPtr window_name_ast;
        ParserIdentifier window_name_parser;
        if (window_name_parser.parse(pos, window_name_ast, expected))
        {
            function.window_name = getIdentifierName(window_name_ast);
            return true;
        }

        return false;
    }

    // Variant 2:
    // function_name ( * ) OVER ( window_definition )
    ParserWindowDefinition parser_definition;
    auto res = parser_definition.parse(pos, function.window_definition, expected);
    if (function.window_definition)
        function.children.push_back(function.window_definition);
    return res;
}

static bool tryParseFrameDefinition(ASTWindowDefinition * node, IParser::Pos & pos,
    Expected & expected)
{
    ParserKeyword keyword_rows(Keyword::ROWS);
    ParserKeyword keyword_groups(Keyword::GROUPS);
    ParserKeyword keyword_range(Keyword::RANGE);

    node->frame_is_default = false;
    if (keyword_rows.ignore(pos, expected))
    {
        node->frame_type = WindowFrameType::ROWS;
    }
    else if (keyword_groups.ignore(pos, expected))
    {
        node->frame_type = WindowFrameType::GROUPS;
    }
    else if (keyword_range.ignore(pos, expected))
    {
        node->frame_type = WindowFrameType::RANGE;
    }
    else
    {
        /* No frame clause. */
        node->frame_is_default = true;
        return true;
    }

    ParserKeyword keyword_between(Keyword::BETWEEN);
    ParserKeyword keyword_unbounded(Keyword::UNBOUNDED);
    ParserKeyword keyword_preceding(Keyword::PRECEDING);
    ParserKeyword keyword_following(Keyword::FOLLOWING);
    ParserKeyword keyword_and(Keyword::AND);
    ParserKeyword keyword_current_row(Keyword::CURRENT_ROW);

    // There are two variants of grammar for the frame:
    // 1) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    // 2) ROWS UNBOUNDED PRECEDING
    // When the frame end is not specified (2), it defaults to CURRENT ROW.
    const bool has_frame_end = keyword_between.ignore(pos, expected);

    if (keyword_current_row.ignore(pos, expected))
    {
        node->frame_begin_type = WindowFrameBoundaryType::Current;
    }
    else
    {
        ParserExpression parser_expression;
        if (keyword_unbounded.ignore(pos, expected))
        {
            node->frame_begin_type = WindowFrameBoundaryType::Unbounded;
        }
        else if (parser_expression.parse(pos, node->frame_begin_offset, expected))
        {
            node->children.push_back(node->frame_begin_offset);
            // We will evaluate the expression for offset expression later.
            node->frame_begin_type = WindowFrameBoundaryType::Offset;
        }
        else
        {
            return false;
        }

        if (keyword_preceding.ignore(pos, expected))
        {
            node->frame_begin_preceding = true;
        }
        else if (keyword_following.ignore(pos, expected))
        {
            node->frame_begin_preceding = false;
            if (node->frame_begin_type == WindowFrameBoundaryType::Unbounded)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Frame start cannot be UNBOUNDED FOLLOWING");
            }
        }
        else
        {
            return false;
        }
    }

    if (has_frame_end)
    {
        if (!keyword_and.ignore(pos, expected))
        {
            return false;
        }

        if (keyword_current_row.ignore(pos, expected))
        {
            node->frame_end_type = WindowFrameBoundaryType::Current;
        }
        else
        {
            ParserExpression parser_expression;
            if (keyword_unbounded.ignore(pos, expected))
            {
                node->frame_end_type = WindowFrameBoundaryType::Unbounded;
            }
            else if (parser_expression.parse(pos, node->frame_end_offset, expected))
            {
                node->children.push_back(node->frame_end_offset);
                // We will evaluate the expression for offset expression later.
                node->frame_end_type = WindowFrameBoundaryType::Offset;
            }
            else
            {
                return false;
            }

            if (keyword_preceding.ignore(pos, expected))
            {
                node->frame_end_preceding = true;
                if (node->frame_end_type == WindowFrameBoundaryType::Unbounded)
                {
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Frame end cannot be UNBOUNDED PRECEDING");
                }
            }
            else if (keyword_following.ignore(pos, expected))
            {
                // Positive offset or UNBOUNDED FOLLOWING.
                node->frame_end_preceding = false;
            }
            else
            {
                return false;
            }
        }
    }

    return true;
}

// All except parent window name.
static bool parseWindowDefinitionParts(IParser::Pos & pos,
    ASTWindowDefinition & node, Expected & expected)
{
    ParserKeyword keyword_partition_by(Keyword::PARTITION_BY);
    ParserNotEmptyExpressionList columns_partition_by(
        false /* we don't allow declaring aliases here*/);
    ParserKeyword keyword_order_by(Keyword::ORDER_BY);
    ParserOrderByExpressionList columns_order_by;

    if (keyword_partition_by.ignore(pos, expected))
    {
        ASTPtr partition_by_ast;
        if (columns_partition_by.parse(pos, partition_by_ast, expected))
        {
            node.children.push_back(partition_by_ast);
            node.partition_by = partition_by_ast;
        }
        else
        {
            return false;
        }
    }

    if (keyword_order_by.ignore(pos, expected))
    {
        ASTPtr order_by_ast;
        if (columns_order_by.parse(pos, order_by_ast, expected))
        {
            node.children.push_back(order_by_ast);
            node.order_by = order_by_ast;
        }
        else
        {
            return false;
        }
    }

    return tryParseFrameDefinition(&node, pos, expected);
}

bool ParserWindowDefinition::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserToken parser_opening_bracket(TokenType::OpeningRoundBracket);
    if (!parser_opening_bracket.ignore(pos, expected))
    {
        return false;
    }

    ParserToken parser_closing_bracket(TokenType::ClosingRoundBracket);

    /// A parent window name comes first and is not cheaply distinguishable from the keyword that
    /// starts the rest, so both readings are tried - each into its OWN node, since the parts parser
    /// writes the frame before it can know the brackets close and `formatImpl` then cannot print it.
    const auto body_begin = pos;

    auto without_parent_window = make_intrusive<ASTWindowDefinition>();
    if (parseWindowDefinitionParts(pos, *without_parent_window, expected)
        && parser_closing_bracket.ignore(pos, expected))
    {
        node = without_parent_window;
        return true;
    }

    /// The abandoned subtree's literals must leave the token map with it.
    forgetLiteralTokens(*without_parent_window, expected);
    pos = body_begin;

    auto with_parent_window = make_intrusive<ASTWindowDefinition>();
    ASTPtr window_name_identifier;
    if (!ParserIdentifier().parse(pos, window_name_identifier, expected))
    {
        return false;
    }
    with_parent_window->parent_window_name = window_name_identifier->as<const ASTIdentifier &>().name();

    if (!parseWindowDefinitionParts(pos, *with_parent_window, expected))
    {
        return false;
    }

    if (!parser_closing_bracket.ignore(pos, expected))
    {
        return false;
    }

    node = with_parent_window;
    return true;
}

bool ParserWindowList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    auto result = make_intrusive<ASTExpressionList>();

    for (;;)
    {
        auto elem = make_intrusive<ASTWindowListElement>();

        ParserIdentifier parser_window_name;
        ASTPtr window_name_identifier;
        if (!parser_window_name.parse(pos, window_name_identifier, expected))
        {
            return false;
        }
        elem->name = getIdentifierName(window_name_identifier);

        ParserKeyword keyword_as(Keyword::AS);
        if (!keyword_as.ignore(pos, expected))
        {
            return false;
        }

        ParserWindowDefinition parser_window_definition;
        if (!parser_window_definition.parse(pos, elem->definition, expected))
        {
            return false;
        }
        /// The definition must be a child of the element, otherwise AST visitors
        /// (e.g. the query parameter substitution) will not see it.
        elem->children.push_back(elem->definition);

        result->children.push_back(elem);

        // If the list countinues, there should be a comma.
        ParserToken parser_comma(TokenType::Comma);
        if (!parser_comma.ignore(pos))
        {
            break;
        }
    }

    node = result;
    return true;
}

bool ParserCodecDeclarationList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return ParserList(std::make_unique<ParserIdentifierWithOptionalParameters>(),
        std::make_unique<ParserToken>(TokenType::Comma), false).parse(pos, node, expected);
}

bool ParserCodec::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserCodecDeclarationList codecs;
    ASTPtr expr_list_args;

    if (pos->type != TokenType::OpeningRoundBracket)
        return false;

    ++pos;
    if (!codecs.parse(pos, expr_list_args, expected))
        return false;

    if (pos->type != TokenType::ClosingRoundBracket)
        return false;
    ++pos;

    auto function_node = make_intrusive<ASTFunction>();
    function_node->name = "CODEC";
    function_node->setKind(ASTFunction::Kind::CODEC);
    function_node->arguments = expr_list_args;
    function_node->children.push_back(function_node->arguments);

    node = function_node;
    return true;
}

bool ParserStatisticsType::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserList stat_type_parser(std::make_unique<ParserIdentifierWithOptionalParameters>(),
        std::make_unique<ParserToken>(TokenType::Comma), false);

    if (pos->type != TokenType::OpeningRoundBracket)
        return false;
    ASTPtr stat_type;

    ++pos;

    if (!stat_type_parser.parse(pos, stat_type, expected))
        return false;

    if (pos->type != TokenType::ClosingRoundBracket)
        return false;
    ++pos;

    auto function_node = make_intrusive<ASTFunction>();
    function_node->name = "STATISTICS";
    function_node->setKind(ASTFunction::Kind::STATISTICS);
    function_node->arguments = stat_type;
    function_node->children.push_back(function_node->arguments);
    node = function_node;
    return true;
}

bool ParserCollation::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ASTPtr collation;

    if (!ParserIdentifier(true).parse(pos, collation, expected))
        return false;

    // check the collation name is valid
    const String name = getIdentifierName(collation);

    bool valid_collation = name == "binary" ||
                           endsWith(name, "_bin") ||
                           endsWith(name, "_ci") ||
                           endsWith(name, "_cs") ||
                           endsWith(name, "_ks");

    if (!valid_collation)
        return false;

    auto collation_node = make_intrusive<ASTCollation>();
    collation_node->collation = collation;
    node = collation_node;
    return true;
}


template <TokenType ...tokens>
static bool isOneOf(TokenType token)
{
    return ((token == tokens) || ...);
}

/// True if the text of a `Number` token is a plain decimal numeral: decimal digits, at most one
/// decimal point, and an optional decimal exponent. Only for these is the text of the number
/// interchangeable with the number itself, because the text parsers of the numeric types read
/// nothing else. The forms they do not read are hexadecimal (`0xff`) and binary (`0b101`) numbers,
/// including their base-2 exponent (`0x1p3`), and digit separators (`1_000_000`).
static bool isPlainDecimalNumeral(std::string_view text)
{
    size_t pos = 0;
    size_t digits = 0;

    while (pos < text.size() && isNumericASCII(text[pos]))
    {
        ++pos;
        ++digits;
    }

    if (pos < text.size() && text[pos] == '.')
    {
        ++pos;
        while (pos < text.size() && isNumericASCII(text[pos]))
        {
            ++pos;
            ++digits;
        }
    }

    if (digits == 0)
        return false;

    if (pos < text.size() && (text[pos] == 'e' || text[pos] == 'E'))
    {
        ++pos;
        if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
            ++pos;

        size_t exponent_digits = 0;
        while (pos < text.size() && isNumericASCII(text[pos]))
        {
            ++pos;
            ++exponent_digits;
        }

        if (exponent_digits == 0)
            return false;
    }

    return pos == text.size();
}

static String binaryToHexadecimal(const char * digits, size_t size)
{
    String hex = "0x";
    size_t nibble = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (digits[i] != '0' && digits[i] != '1')
            return {};
        nibble = nibble * 2 + (digits[i] == '1');
        if ((size - i) % 4 == 1)
        {
            hex += "0123456789abcdef"[nibble];
            nibble = 0;
        }
    }
    return hex;
}

/// The number as a plain decimal numeral, or nothing for a form such as a hexadecimal float or an integer wider than 512 bits.
static std::optional<String> rewriteAsPlainDecimalNumeral(std::string_view token)
{
    String text;
    for (char c : token)
        if (c != '_')
            text += c;

    String binary_as_hex;
    std::string_view hex;
    if (text.starts_with("0b"))
    {
        binary_as_hex = binaryToHexadecimal(text.data() + 2, text.size() - 2);
        if (binary_as_hex.empty())
            return {};
        hex = std::string_view(binary_as_hex).substr(2);
    }
    else if (text.starts_with("0x") || text.starts_with("0X"))
        hex = std::string_view(text).substr(2);
    else if (isPlainDecimalNumeral(text))
        return text;
    else
        return {};

    if (hex.empty())
        return {};

    UInt512 value = 0;
    for (char c : hex)
    {
        if (!isHexDigit(c) || (value >> 508) != 0)
            return {};
        value = (value << 4) | UInt512(unhex(c));
    }
    return toString(value);
}

/// True if a plain decimal numeral is written without a fractional part and without an exponent.
/// That is the only form an integer type reads: `1e3` stands for an integer, but `readIntText` stops
/// at the `e`.
static bool isIntegerNumeral(std::string_view text)
{
    return text.find_first_of(".eE") == std::string_view::npos;
}

/// True if a plain decimal numeral is an integer zero: `0`, `00`. A minus in front of it is dropped
/// from the text: it does not make the value negative - `-0` is the integer `0`, and is written back
/// as `0` - and an unsigned type does not read the sign. A fractional zero such as `-0.0` or `-0e0`
/// keeps its minus: it is the floating-point negative zero, written back as `-0.`, and a
/// floating-point type reads it as such.
static bool isIntegerZeroNumeral(std::string_view text)
{
    return isIntegerNumeral(text) && text.find_first_not_of('0') == std::string_view::npos;
}

static std::string_view tokenText(IParser::Pos pos)
{
    return std::string_view(pos->begin, pos->end - pos->begin);
}

static std::optional<String> numeralText(IParser::Pos pos, LiteralAsText & literal)
{
    if (pos->type != TokenType::Number)
        return {};
    const std::string_view token = tokenText(pos);
    if (isPlainDecimalNumeral(token))
        return String(token);
    auto text = rewriteAsPlainDecimalNumeral(token);
    literal.rewritten |= text.has_value();
    return text;
}

/// The `NULL` keyword in any case, which the lexer leaves as a bare word.
static bool isNullKeyword(std::string_view text)
{
    return text.size() == 4
        && (text[0] == 'N' || text[0] == 'n')
        && (text[1] == 'U' || text[1] == 'u')
        && (text[2] == 'L' || text[2] == 'l')
        && (text[3] == 'L' || text[3] == 'l');
}

struct FailedLiteralReadings
{
    /// Opening brackets from which `parseLiteralAsText` reads nothing, mapped to nothing, and those from which it reads a
    /// literal not followed by `::`, mapped to the token after the literal.
    UnorderedMapWithMemoryTracking<const char *, std::optional<TokenIterator>> cast_operands;

    /// Opening brackets where `ParserCollectionOfLiterals` failed.
    UnorderedSetWithMemoryTracking<const char *> collections;
};

/// A reading that ended this close to its bracket costs less to repeat than to remember.
static constexpr ptrdiff_t min_remembered_reading_size = 64;

static FailedLiteralReadings & getFailedLiteralReadings(Expected & expected)
{
    if (!expected.failed_literal_readings)
        expected.failed_literal_readings = std::make_shared<FailedLiteralReadings>();
    return *expected.failed_literal_readings;
}

/// Scans an array or a tuple of numbers, strings and `NULL`s, and of nested arrays and tuples of them,
/// leaving `pos` right after it, and appends its text to `literal.text` token by token: without
/// whatever the query holds between the tokens - a comment, or a space between a minus and its
/// digits - which the text readers of the types do not skip, except for a single space after a
/// comma when the query has one, which they do. Returns false if there is no such collection ahead,
/// in which case `pos` is left somewhere inside what was scanned.
///
/// Without `build_text` it only checks, and remembers in `remember_in` what a scan from each bracket
/// it passes would find, so that the scans from them are not repeated. It also tells in `verbatim`
/// whether the text it would build is the query text of the collection as it is.
template <bool build_text>
static bool scanCollectionOfLiteralsAsText(IParser::Pos & pos, LiteralAsText & literal, Expected * remember_in, bool * verbatim)
{
    using enum TokenType;

    struct Bracket
    {
        TokenType type{};
        const char * begin = nullptr;
        /// Whether a comma, and a number, string or `NULL`, sit directly inside it.
        bool holds_comma = false;
        bool holds_scalar = false;
    };

    /// A round bracket holding a single number or string is a parenthesized expression rather than a
    /// one-element tuple: `(1)` is the value `1`, and only a tuple type reads `(1)` as text. Whatever
    /// else a round bracket can hold - a comma, nothing at all, a nested collection - is a tuple, so
    /// its text is read as one.
    auto is_collection = [](const Bracket & bracket)
    {
        return bracket.type != OpeningRoundBracket || bracket.holds_comma || !bracket.holds_scalar;
    };

    TokenType last_token = OpeningSquareBracket;
    [[maybe_unused]] const char * last_token_end = pos->begin;
    VectorWithMemoryTracking<Bracket> stack;

    /// What a scan from the bracket at `begin` finds, when it stops at the current token.
    auto remember = [&](const char * begin, std::optional<TokenIterator> after_literal)
    {
        if (remember_in && pos->begin - begin >= min_remembered_reading_size)
            getFailedLiteralReadings(*remember_in).cast_operands.emplace(begin, after_literal);
    };

    /// The nested bracket closed by the previous token. A scan from it would stop at the current token.
    std::optional<Bracket> closed;
    auto remember_closed = [&]
    {
        if (closed && pos->type != DoubleColon)
            remember(closed->begin, is_collection(*closed) ? std::optional<TokenIterator>(pos) : std::nullopt);
        closed.reset();
    };

    /// A scan from any bracket still open fails at the same token.
    auto fail = [&]
    {
        for (const auto & bracket : stack)
            remember(bracket.begin, std::nullopt);
        return false;
    };

    while (pos.isValid())
    {
        remember_closed();

        if constexpr (build_text)
        {
            if (last_token == Comma && pos->begin != last_token_end)
                literal.text += ' ';
        }

        if (isOneOf<OpeningSquareBracket, OpeningRoundBracket>(pos->type))
        {
            if (!isOneOf<OpeningSquareBracket, OpeningRoundBracket, Comma>(last_token))
                return fail();
            stack.push_back({pos->type, pos->begin});
            literal.has_round_bracket |= pos->type == OpeningRoundBracket;
            if constexpr (build_text)
                literal.text += tokenText(pos);
        }
        else if (pos->type == ClosingSquareBracket)
        {
            if (isOneOf<Comma, OpeningRoundBracket, Minus>(last_token))
                return fail();
            if (stack.empty() || stack.back().type != OpeningSquareBracket)
                return fail();
            closed = stack.back();
            stack.pop_back();
            if constexpr (build_text)
                literal.text += tokenText(pos);
        }
        else if (pos->type == ClosingRoundBracket)
        {
            if (isOneOf<Comma, OpeningSquareBracket, Minus>(last_token))
                return fail();
            if (stack.empty() || stack.back().type != OpeningRoundBracket)
                return fail();
            closed = stack.back();
            stack.pop_back();
            if constexpr (build_text)
                literal.text += tokenText(pos);
        }
        else if (pos->type == Comma)
        {
            if (isOneOf<OpeningSquareBracket, OpeningRoundBracket, Comma, Minus>(last_token))
                return fail();
            stack.back().holds_comma = true;
            if constexpr (build_text)
                literal.text += ',';
        }
        else if (pos->type == Number)
        {
            if (!isOneOf<OpeningSquareBracket, OpeningRoundBracket, Comma, Minus>(last_token))
                return fail();
            const auto text = numeralText(pos, literal);
            if (!text)
                return fail();
            literal.all_integers &= isIntegerNumeral(*text);
            stack.back().holds_scalar = true;
            /// A number written in another form is rewritten as a plain decimal numeral.
            if (verbatim && *text != tokenText(pos))
                *verbatim = false;
            if (last_token == Minus && !isIntegerZeroNumeral(*text))
            {
                literal.all_non_negative = false;
                if constexpr (build_text)
                    literal.text += '-';
            }
            else if (last_token == Minus && verbatim)
            {
                /// The minus of a zero is not written.
                *verbatim = false;
            }
            if constexpr (build_text)
                literal.text += *text;
        }
        else if (isOneOf<StringLiteral, Minus>(pos->type))
        {
            if (!isOneOf<OpeningSquareBracket, OpeningRoundBracket, Comma>(last_token))
                return fail();
            if (pos->type == StringLiteral)
            {
                literal.all_numbers = false;
                stack.back().holds_scalar = true;
                if constexpr (build_text)
                    literal.text += tokenText(pos);
            }
            /// A minus is written together with the number that follows it.
        }
        else if (pos->type == BareWord && isNullKeyword(tokenText(pos)))
        {
            if (!isOneOf<OpeningSquareBracket, OpeningRoundBracket, Comma>(last_token))
                return fail();
            literal.has_null = true;
            stack.back().holds_scalar = true;
            if (verbatim && tokenText(pos) != "NULL")
                *verbatim = false;
            if constexpr (build_text)
                literal.text += "NULL";
        }
        else
        {
            break;
        }

        const Token & token = *pos;

        /// Only a single space after a comma is kept of what separates the tokens.
        if (verbatim && token.begin != last_token_end
            && !(last_token == Comma && token.begin == last_token_end + 1 && *last_token_end == ' '))
            *verbatim = false;

        last_token = token.type;
        last_token_end = token.end;
        ++pos;

        if (stack.empty())
            break;
    }

    if (!stack.empty())
    {
        remember_closed();
        return fail();
    }

    /// The outermost bracket, closed by the last token.
    if (!is_collection(*closed))
    {
        remember(closed->begin, std::nullopt);
        return false;
    }

    return true;
}

bool parseLiteralAsText(IParser::Pos & pos, LiteralAsText & literal)
{
    using enum TokenType;

    /// Numbers (including decimals), and arrays and tuples of numbers and strings.

    IParser::Pos begin = pos;
    LiteralAsText result;

    if (pos->type == Minus)
    {
        ++pos;
        const auto text = numeralText(pos, result);
        if (!text)
        {
            pos = begin;
            return false;
        }

        result.all_integers = isIntegerNumeral(*text);
        if (!isIntegerZeroNumeral(*text))
        {
            result.all_non_negative = false;
            result.text += '-';
        }
        result.text += *text;
        ++pos;
    }
    else if (pos->type == Number)
    {
        const auto text = numeralText(pos, result);
        if (!text)
            return false;

        result.all_integers = isIntegerNumeral(*text);
        result.text += *text;
        ++pos;
    }
    else if (isOneOf<OpeningSquareBracket, OpeningRoundBracket>(pos->type))
    {
        if (!scanCollectionOfLiteralsAsText</*build_text*/ true>(pos, result, /*remember_in*/ nullptr, /*verbatim*/ nullptr))
        {
            pos = begin;
            return false;
        }
    }
    else
        return false;

    literal = std::move(result);
    return true;
}

std::optional<LiteralAsText> literalAsText(const ASTLiteral & literal, const IParser::Pos & outer_pos)
{
    /// The formatted literal is what a query holding this AST is written back as, so what is read
    /// off its tokens is exactly what `parseLiteralAsText` reads off that query: this is what keeps
    /// the AST the same after being formatted and parsed back. The formatted number is the value
    /// rather than its spelling in the query - `255` for `0xFF`, and the nearest `Float64` of a
    /// fractional number - which is why the spelling is kept when it is a plain literal.
    const String formatted = applyVisitor(FieldVisitorToString(), literal.value);

    Tokens tokens(formatted.data(), formatted.data() + formatted.size());
    IParser::Pos pos(tokens, outer_pos);

    LiteralAsText result;
    if (!parseLiteralAsText(pos, result) || !pos->isEnd())
        return {};
    return result;
}

/// How a target type reads a numeral written as text, for the types that read it more precisely than
/// a numeric literal carries it. `Decimal` reads the text digit by digit instead of taking the
/// nearest `Float64`, and the integers wider than 64 bits are only reachable through `Float64` for a
/// literal of more than 19 digits. Everything narrower is already carried exactly, and the types
/// whose text means something other than the number - `1` is one second for `DateTime` and one octet
/// for `IPv4` - would read the text differently, not more precisely.
enum class NumeralReader : uint8_t
{
    None,
    /// Reads a numeral in any form `isPlainDecimalNumeral` accepts, sign and exponent included.
    Decimal,
    /// Reads only an integer numeral.
    SignedInteger,
    /// Reads only a non-negative integer numeral.
    UnsignedInteger,
};

/// `nullable` is set when a `Nullable` is passed on the way, which is what reads a `NULL` back.
static NumeralReader numeralReaderOf(const IAST & type, bool & nullable)
{
    const auto * data_type = type.as<ASTDataType>();
    if (!data_type)
        return NumeralReader::None;

    const String name = Poco::toUpper(data_type->name);

    /// These hand the text over to the type they wrap. `LowCardinality` belongs here because the
    /// conversion of a field strips it before looking at the value - see `convertFieldToType` - so
    /// a numeral would take the same lossy path as with the wrapped type alone.
    if (name == "NULLABLE" || name == "ARRAY" || name == "LOWCARDINALITY")
    {
        const auto arguments = data_type->getArguments();
        if (!arguments || arguments->children.size() != 1)
            return NumeralReader::None;
        nullable |= name == "NULLABLE";
        return numeralReaderOf(*arguments->children[0], nullable);
    }

    static const UnorderedSetWithMemoryTracking<std::string_view> decimal_names
    {
        "DECIMAL", "DECIMAL32", "DECIMAL64", "DECIMAL128", "DECIMAL256", "DECIMAL512",
        /// Aliases registered by `DataTypesDecimal`.
        "DEC", "NUMERIC", "FIXED",
    };

    if (decimal_names.contains(name))
        return NumeralReader::Decimal;
    if (name == "INT128" || name == "INT256" || name == "INT512")
        return NumeralReader::SignedInteger;
    if (name == "UINT128" || name == "UINT256" || name == "UINT512")
        return NumeralReader::UnsignedInteger;

    return NumeralReader::None;
}

bool typeReadsLiteralExactly(const String & type_text, const LiteralAsText & literal, const IParser::Pos & outer_pos)
{
    Tokens tokens(type_text.data(), type_text.data() + type_text.size());
    IParser::Pos pos(tokens, outer_pos);

    /// A local `Expected`: what is found here is not what the query is expected to hold, and the
    /// positions point into `type_text` rather than into the query, so neither belongs in the error
    /// message of the query being parsed. It also keeps the literals of the type - the `76` of
    /// `Decimal256(76)` - out of the literal token map, which the type AST being thrown away right
    /// after would otherwise leave holding freed addresses. See `parseDataTypeAsText`.
    Expected expected;

    ASTPtr type;
    if (!ParserDataType().parse(pos, type, expected) || !pos->isEnd())
        return false;

    bool nullable = false;
    const NumeralReader reader = numeralReaderOf(*type, nullable);

    /// A `NULL` element is only read back by a `Nullable` target.
    if (literal.has_null && !nullable)
        return false;

    switch (reader)
    {
        case NumeralReader::None:
            return false;
        case NumeralReader::Decimal:
            return literal.all_numbers;
        case NumeralReader::SignedInteger:
            return literal.all_numbers && literal.all_integers;
        case NumeralReader::UnsignedInteger:
            return literal.all_numbers && literal.all_integers && literal.all_non_negative;
    }
}

ASTPtr exactCastArgument(
    const ASTPtr & argument, const std::optional<LiteralAsText> & spelled, const String & type_text, const IParser::Pos & pos)
{
    const auto * literal_ast = argument->as<ASTLiteral>();
    if (!literal_ast)
        return argument;

    std::optional<LiteralAsText> literal = spelled;
    if (!literal)
        literal = literalAsText(*literal_ast, pos);

    if (!literal || !typeReadsLiteralExactly(type_text, *literal, pos))
        return argument;

    /// The text is a literal only together with the type that reads it, so it is not recorded in the
    /// literal token map - it is not a literal of the query on its own.
    auto result = make_intrusive<ASTLiteral>(std::move(literal->text));
    result->setAlias(argument->tryGetAlias());
    result->parametrised_alias = literal_ast->parametrised_alias;
    return result;
}

/// Reads at `pos` a collection of literals the way `parseLiteralAsText` does, but only when `::` follows it. That is
/// checked first, without building the text of the literal, and what a check finds about the brackets it passes is
/// remembered, so that the operand of every enclosing expression is not scanned again. On success `pos` is left at `::`.
static bool readCollectionOfLiteralsBeforeCast(IParser::Pos & pos, LiteralAsText & literal, Expected & expected)
{
    std::optional<TokenIterator> after_literal;
    bool remembered = false;
    if (const auto * readings = expected.failed_literal_readings.get())
    {
        if (auto it = readings->cast_operands.find(pos->begin); it != readings->cast_operands.end())
        {
            after_literal = it->second;
            remembered = true;
        }
    }

    if (!remembered)
    {
        IParser::Pos end = pos;
        LiteralAsText checked;
        bool verbatim = true;
        if (!scanCollectionOfLiteralsAsText</*build_text*/ false>(end, checked, &expected, &verbatim))
            return false;

        if (end->type == TokenType::DoubleColon)
        {
            if (!verbatim)
                return parseLiteralAsText(pos, literal);

            IParser::Pos last = end;
            --last;
            checked.text.assign(pos->begin, last->end);
            literal = std::move(checked);
            pos = end;
            return true;
        }

        after_literal = end;
        if (end->begin - pos->begin >= min_remembered_reading_size)
            getFailedLiteralReadings(expected).cast_operands.emplace(pos->begin, after_literal);
    }

    if (!after_literal)
        return false;

    /// Expect `::` after the literal, as reading it would.
    IParser::Pos after(*after_literal, pos.max_depth, pos.max_backtracks);
    after.depth = pos.depth;
    ParserToken(TokenType::DoubleColon).ignore(after, expected);
    return false;
}

bool ParserCastOperator::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    LiteralAsText literal;
    if (isOneOf<TokenType::OpeningSquareBracket, TokenType::OpeningRoundBracket>(pos->type))
    {
        if (!readCollectionOfLiteralsBeforeCast(pos, literal, expected))
            return false;
    }
    else if (!parseLiteralAsText(pos, literal))
        return false;

    if (!ParserToken(TokenType::DoubleColon).ignore(pos, expected))
        return false;

    std::optional<String> type_text = parseDataTypeAsText(pos, expected);
    if (!type_text)
        return false;

    /// A literal holding a `NULL` or a rewritten number goes as text only when the target type provably reads it back -
    /// see `typeReadsLiteralExactly`. Everything else falls back to the ordinary expression path,
    /// where a `NULL` converts, or fails to, the way it always did: the text parsers of some types
    /// would silently turn it into a default value instead.
    if ((literal.has_null || literal.rewritten) && !typeReadsLiteralExactly(*type_text, literal, pos))
        return false;

    /// None of those types reads the round bracket of `[(0x1)]`, which is the array `[1]` in an expression.
    if (literal.rewritten && literal.has_round_bracket)
        return false;

    /// The text is a literal only together with the type that reads it, so it is not recorded in the
    /// literal token map - it is not a literal of the query on its own.
    node = createFunctionCast(make_intrusive<ASTLiteral>(std::move(literal.text)), std::move(*type_text));
    return true;
}


const char * ParserNull::getName() const
{
    return toStringView(Keyword::NULL_KEYWORD).data();
}

bool ParserNull::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword nested_parser(Keyword::NULL_KEYWORD);
    if (nested_parser.parse(pos, node, expected))
    {
        node = make_intrusive<ASTLiteral>(Null());
        return true;
    }
    return false;
}


bool ParserBool::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (ParserKeyword(Keyword::TRUE_KEYWORD).parse(pos, node, expected))
    {
        node = make_intrusive<ASTLiteral>(true);
        return true;
    }
    if (ParserKeyword(Keyword::FALSE_KEYWORD).parse(pos, node, expected))
    {
        node = make_intrusive<ASTLiteral>(false);
        return true;
    }
    return false;
}

NO_SANITIZE_UNSIGNED_OVERFLOW
static bool parseNumber(char * buffer, size_t size, bool negative, int base, Field & res)
{
    errno = 0;    /// Functions strto* don't clear errno.

    char * pos_integer = buffer;
    UInt64 uint_value = std::strtoull(buffer, &pos_integer, base);

    if (pos_integer == buffer + size && errno != ERANGE && (!negative || uint_value <= (1ULL << 63)))
    {
        /// -0 should be still parsed as UInt instead of Int,
        /// because otherwise it is not preserved during formatting-parsing roundtrip
        /// (the signedness is lost during formatting)

        if (negative && uint_value != 0)
            res = static_cast<Int64>(-uint_value);
        else
            res = uint_value;

        return true;
    }

    return false;
}

bool ParserNumber::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    Pos literal_begin = pos;
    bool negative = false;

    if (pos->type == TokenType::Minus)
    {
        ++pos;
        negative = true;
    }
    else if (pos->type == TokenType::Plus)  /// Leading plus is simply ignored.
        ++pos;

    Field res;

    if (!pos.isValid())
        return false;

    auto try_read_float = [&](const char * it, const char * end)
    {
        std::string buf(it, end); /// Copying is needed to ensure the string is 0-terminated.
        char * str_end = nullptr;
        /// The usage of strtod is needed, because we parse hex floating point literals as well.
        Float64 float_value = std::strtod(buf.c_str(), &str_end);
        /// musl does not set errno when a hexadecimal number rounds to infinity.
        bool overflow = pos->type == TokenType::Number && !std::isfinite(float_value);
        if (str_end == buf.c_str() + buf.size() && !overflow)
        {
            if (float_value < 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Token number cannot begin with minus, "
                                "but parsed float number is less than zero.");

            if (negative)
                float_value = -float_value;

            /// Canonicalize NaN to a single representation, because negative NaN has
            /// a different bit pattern but formats identically to positive NaN ("nan"),
            /// breaking the AST formatting roundtrip consistency check.
            if (std::isnan(float_value))
                float_value = std::numeric_limits<Float64>::quiet_NaN();

            res = float_value;

            auto literal = make_intrusive<ASTLiteral>(res);
            ++pos;
            recordLiteralTokens(literal.get(), literal_begin, pos, expected);
            node = literal;

            return true;
        }

        expected.add(pos, name);
        return false;
    };

    /// NaN and Inf
    if (pos->type == TokenType::BareWord)
    {
        /// `strtod` reads no other word than `inf`, `infinity` and `nan`.
        if (const char c = *pos->begin; c != 'i' && c != 'I' && c != 'n' && c != 'N')
        {
            expected.add(pos, name);
            return false;
        }
        return try_read_float(pos->begin, pos->end);
    }

    if (pos->type != TokenType::Number)
    {
        expected.add(pos, name);
        return false;
    }

    /** Maximum length of number. 319 symbols is enough to write maximum double in decimal form,
      * and 1026 symbols with the `0b` prefix in binary form.
      * Copy is needed to use strto* functions, which require 0-terminated string.
      */
    static constexpr size_t MAX_LENGTH_OF_NUMBER = 319;
    static constexpr size_t MAX_LENGTH_OF_BINARY_NUMBER = 1026;

    const size_t max_length = tokenText(pos).starts_with("0b") ? MAX_LENGTH_OF_BINARY_NUMBER : MAX_LENGTH_OF_NUMBER;
    char buf[MAX_LENGTH_OF_BINARY_NUMBER + 1];

    size_t buf_size = 0;
    for (const auto * it = pos->begin; it != pos->end; ++it)
    {
        if (*it != '_')
        {
            buf[buf_size] = *it;
            ++buf_size;
        }
        if (unlikely(buf_size > max_length))
        {
            expected.add(pos, name);
            return false;
        }
    }

    size_t size = buf_size;
    buf[size] = 0;
    char * start_pos = buf;

    if (*start_pos == '0')
    {
        ++start_pos;
        --size;

        /// binary
        if (*start_pos == 'b')
        {
            ++start_pos;
            --size;
            if (parseNumber(start_pos, size, negative, 2, res))
            {
                auto literal = make_intrusive<ASTLiteral>(res);
                ++pos;
                recordLiteralTokens(literal.get(), literal_begin, pos, expected);
                node = literal;

                return true;
            }
            String hex = binaryToHexadecimal(start_pos, size);
            if (hex.empty())
                return false;
            return try_read_float(hex.data(), hex.data() + hex.size());
        }

        /// hexadecimal
        if (*start_pos == 'x' || *start_pos == 'X')
        {
            ++start_pos;
            --size;
            if (parseNumber(start_pos, size, negative, 16, res))
            {
                auto literal = make_intrusive<ASTLiteral>(res);
                ++pos;
                recordLiteralTokens(literal.get(), literal_begin, pos, expected);
                node = literal;

                return true;
            }
        }
        else
        {
            /// possible leading zeroes in integer
            while (*start_pos == '0')
            {
                ++start_pos;
                --size;
            }
            if (parseNumber(start_pos, size, negative, 10, res))
            {
                auto literal = make_intrusive<ASTLiteral>(res);
                ++pos;
                recordLiteralTokens(literal.get(), literal_begin, pos, expected);
                node = literal;

                return true;
            }
        }
    }
    else if (parseNumber(start_pos, size, negative, 10, res))
    {
        auto literal = make_intrusive<ASTLiteral>(res);
        ++pos;
        recordLiteralTokens(literal.get(), literal_begin, pos, expected);
        node = literal;

        return true;
    }

    return try_read_float(buf, buf + buf_size);
}


bool ParserUnsignedInteger::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    Field res;

    if (!pos.isValid())
        return false;

    auto literal_begin = pos;
    UInt64 x = 0;
    ReadBufferFromMemory in(pos->begin, pos->size());
    if (!tryReadIntText(x, in) || in.count() != pos->size())
    {
        expected.add(pos, "unsigned integer");
        return false;
    }

    res = x;
    auto literal = make_intrusive<ASTLiteral>(res);
    ++pos;
    recordLiteralTokens(literal.get(), literal_begin, pos, expected);
    node = literal;
    return true;
}

inline static bool makeStringLiteral(IParser::Pos & pos, ASTPtr & node, const String & str, Expected & expected)
{
    auto literal_begin = pos;
    auto literal = make_intrusive<ASTLiteral>(str);
    ++pos;
    recordLiteralTokens(literal.get(), literal_begin, pos, expected);
    node = literal;
    return true;
}

inline static bool makeHexOrBinStringLiteral(IParser::Pos & pos, ASTPtr & node, bool hex, size_t word_size, Expected & expected)
{
    const char * str_begin = pos->begin + 2;
    const char * str_end = pos->end - 1;
    if (str_begin == str_end)
        return makeStringLiteral(pos, node, "", expected);

    PODArray<UInt8> res;
    res.resize((str_end - str_begin + word_size - 1) / word_size);
    char * res_begin = reinterpret_cast<char *>(res.data());
    char * res_pos = res_begin;

    if (hex)
    {
        hexStringDecode(str_begin, str_end, res_pos, word_size);
    }
    else
    {
        binStringDecode(str_begin, str_end, res_pos, word_size);
    }

    /// The buffer is sized for the worst case; a binary literal whose length is not a multiple of
    /// eight can write fewer bytes than that, and the unwritten tail is uninitialized memory.
    return makeStringLiteral(pos, node, String(res_begin, res_pos - res_begin), expected);
}

bool ParserStringLiteral::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (pos->type != TokenType::StringLiteral && pos->type != TokenType::HereDoc)
        return false;

    String s;

    if (pos->type == TokenType::StringLiteral)
    {
        char first_char = *pos->begin;

        if (first_char == 'x' || first_char == 'X')
        {
            constexpr size_t word_size = 2;
            return makeHexOrBinStringLiteral(pos, node, true, word_size, expected);
        }

        if (first_char == 'b' || first_char == 'B')
        {
            constexpr size_t word_size = 8;
            return makeHexOrBinStringLiteral(pos, node, false, word_size, expected);
        }

        /// The case of Unicode quotes. No escaping is supported. Assuming UTF-8.
        if (first_char == '\xE2' && pos->size() >= 6)
        {
            return makeStringLiteral(pos, node, String(pos->begin + 3, pos->end - 3), expected);
        }

        ReadBufferFromMemory in(pos->begin, pos->size());

        if (!tryReadQuotedStringWithSQLStyle(s, in))
        {
            expected.add(pos, "string literal");
            return false;
        }

        if (in.count() != pos->size())
        {
            expected.add(pos, "string literal");
            return false;
        }
    }
    else if (pos->type == TokenType::HereDoc)
    {
        std::string_view here_doc(pos->begin, pos->size());
        size_t heredoc_size = here_doc.find('$', 1) + 1;
        chassert(heredoc_size != std::string_view::npos);
        s = String(pos->begin + heredoc_size, pos->size() - heredoc_size * 2);
    }

    return makeStringLiteral(pos, node, s, expected);
}

template <typename Collection>
struct CollectionOfLiteralsLayer
{
    explicit CollectionOfLiteralsLayer(IParser::Pos & pos) : literal_begin(pos)
    {
        ++pos;
    }

    IParser::Pos literal_begin;
    Collection arr;
};

template <typename Collection>
bool ParserCollectionOfLiterals<Collection>::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (pos->type != opening_bracket)
        return false;

    /// A reading from a bracket fails at the same token as a reading from any bracket that holds it, so remember where
    /// it failed: each enclosing expression would try again from its own bracket.
    if (expected.failed_literal_readings && expected.failed_literal_readings->collections.contains(pos->begin))
        return false;

    VectorWithMemoryTracking<CollectionOfLiteralsLayer<Collection>> layers;
    layers.emplace_back(pos);
    pos.increaseDepth();

    auto fail = [&]
    {
        for (auto & layer : layers)
        {
            if (pos->begin - layer.literal_begin->begin >= min_remembered_reading_size)
                getFailedLiteralReadings(expected).collections.insert(layer.literal_begin->begin);
        }
        return false;
    };

    ParserLiteral literal_p;

    while (pos.isValid())
    {
        if (!layers.back().arr.empty())
        {
            if (pos->type == closing_bracket)
            {
                /// Parse one-element tuples (e.g. (1)) later as single values for backward compatibility.
                if (std::is_same_v<Collection, Tuple> && layers.back().arr.size() == 1)
                    return fail();

                boost::intrusive_ptr<ASTLiteral> literal = make_intrusive<ASTLiteral>(std::move(layers.back().arr));
                auto layer_begin = layers.back().literal_begin;
                ++pos;
                recordLiteralTokens(literal.get(), layer_begin, pos, expected);

                layers.pop_back();
                pos.decreaseDepth();

                if (layers.empty())
                {
                    node = literal;
                    return true;
                }

                /// Move the just-finished nested collection into its parent instead of copying it.
                /// `literal` is a local that is discarded right after (only the outermost layer is
                /// kept as `node`), so moving its value out is safe. Copying here made parsing a
                /// deeply nested literal such as `[[[ ... ]]]` quadratic in its depth.
                layers.back().arr.push_back(std::move(literal->value));
                continue;
            }
            if (pos->type == TokenType::Comma)
            {
                ++pos;
            }
            else if (pos->type == TokenType::Colon && std::is_same_v<Collection, Map> && layers.back().arr.size() % 2 == 1)
            {
                ++pos;
            }
            else
            {
                expected.add(pos, "comma or closing bracket");
                return fail();
            }
        }

        ASTPtr literal_node;
        if (literal_p.parse(pos, literal_node, expected))
        {
            layers.back().arr.push_back(literal_node->as<ASTLiteral &>().value);
        }
        else if (pos->type == opening_bracket)
        {
            layers.emplace_back(pos);
            pos.increaseDepth();
        }
        else
            return fail();
    }

    expected.add(pos, getTokenName(closing_bracket));
    return fail();
}

template bool ParserCollectionOfLiterals<Array>::parseImpl(Pos & pos, ASTPtr & node, Expected & expected);
template bool ParserCollectionOfLiterals<Tuple>::parseImpl(Pos & pos, ASTPtr & node, Expected & expected);


namespace
{

class ICollection;
using Collections = VectorWithMemoryTracking<std::unique_ptr<ICollection>>;

class ICollection
{
public:
    virtual ~ICollection() = default;
    virtual bool parse(IParser::Pos & pos, Collections & collections, ASTPtr & node, Expected & expected, bool allow_map) = 0;
};

template <class Container, TokenType end_token>
class CommonCollection : public ICollection
{
public:
    explicit CommonCollection(const IParser::Pos & pos) : begin(pos) {}

    bool parse(IParser::Pos & pos, Collections & collections, ASTPtr & node, Expected & expected, bool allow_map) override;

private:
    Container container;
    IParser::Pos begin;
};

class MapCollection : public ICollection
{
public:
    explicit MapCollection(const IParser::Pos & pos) : begin(pos) {}

    bool parse(IParser::Pos & pos, Collections & collections, ASTPtr & node, Expected & expected, bool allow_map) override;

private:
    Map container;
    IParser::Pos begin;
};

bool parseAllCollectionsStart(IParser::Pos & pos, Collections & collections, Expected & /*expected*/, bool allow_map)
{
    if (allow_map && pos->type == TokenType::OpeningCurlyBrace)
        collections.push_back(std::make_unique<MapCollection>(pos));
    else if (pos->type == TokenType::OpeningRoundBracket)
        collections.push_back(std::make_unique<CommonCollection<Tuple, TokenType::ClosingRoundBracket>>(pos));
    else if (pos->type == TokenType::OpeningSquareBracket)
        collections.push_back(std::make_unique<CommonCollection<Array, TokenType::ClosingSquareBracket>>(pos));
    else
        return false;

    ++pos;
    /// Nested collections do not go through `IParserBase::parse`, so their depth is counted here.
    pos.increaseDepth();
    return true;
}

template <class Container, TokenType end_token>
bool CommonCollection<Container, end_token>::parse(IParser::Pos & pos, Collections & collections, ASTPtr & node, Expected & expected, bool allow_map)
{
    if (node)
    {
        container.push_back(std::move(node->as<ASTLiteral &>().value));
        node.reset();
    }

    ASTPtr literal;
    ParserLiteral literal_p;
    ParserToken comma_p(TokenType::Comma);
    ParserToken end_p(end_token);

    while (true)
    {
        if (end_p.ignore(pos, expected))
        {
            auto result = make_intrusive<ASTLiteral>(std::move(container));
            recordLiteralTokens(result.get(), begin, pos, expected);

            node = std::move(result);
            break;
        }

        if (!container.empty() && !comma_p.ignore(pos, expected))
            return false;

        if (literal_p.parse(pos, literal, expected))
            container.push_back(std::move(literal->as<ASTLiteral &>().value));
        else
            return parseAllCollectionsStart(pos, collections, expected, allow_map);
    }

    return true;
}

bool MapCollection::parse(IParser::Pos & pos, Collections & collections, ASTPtr & node, Expected & expected, bool allow_map)
{
    if (node)
    {
        container.push_back(std::move(node->as<ASTLiteral &>().value));
        node.reset();
    }

    ASTPtr literal;
    ParserLiteral literal_p;
    ParserToken comma_p(TokenType::Comma);
    ParserToken colon_p(TokenType::Colon);
    ParserToken end_p(TokenType::ClosingCurlyBrace);

    while (true)
    {
        if (end_p.ignore(pos, expected))
        {
            auto result = make_intrusive<ASTLiteral>(std::move(container));
            recordLiteralTokens(result.get(), begin, pos, expected);

            node = std::move(result);
            break;
        }

        if (!container.empty() && !comma_p.ignore(pos, expected))
            return false;

        if (!literal_p.parse(pos, literal, expected))
            return false;

        if (!colon_p.parse(pos, literal, expected))
            return false;

        container.push_back(std::move(literal->as<ASTLiteral &>().value));

        if (literal_p.parse(pos, literal, expected))
            container.push_back(std::move(literal->as<ASTLiteral &>().value));
        else
            return parseAllCollectionsStart(pos, collections, expected, allow_map);
    }

    return true;
}

}


bool ParserAllCollectionsOfLiterals::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    Collections collections;

    if (!parseAllCollectionsStart(pos, collections, expected, allow_map))
        return false;

    while (!collections.empty())
    {
        if (!collections.back()->parse(pos, collections, node, expected, allow_map))
            return false;

        if (node)
        {
            collections.pop_back();
            pos.decreaseDepth();
        }
    }

    return true;
}


bool ParserLiteral::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserNull null_p;
    ParserNumber num_p;
    ParserBool bool_p;
    ParserStringLiteral str_p;

    /// A string or a number is not `NULL` nor a `Bool`: the parsers of those would only add what they expect, which
    /// is added here in the same order, for the message of a syntax error.
    const bool is_string = pos->type == TokenType::StringLiteral || pos->type == TokenType::HereDoc;
    if (is_string || pos->type == TokenType::Number)
    {
        expected.add(pos, ParserKeyword(Keyword::NULL_KEYWORD).getName());
    }
    if (is_string)
    {
        expected.add(pos, ParserNumber::name);
        expected.add(pos, ParserBool::name);
        expected.add(pos, ParserKeyword(Keyword::TRUE_KEYWORD).getName());
        expected.add(pos, ParserKeyword(Keyword::FALSE_KEYWORD).getName());
        return str_p.parse(pos, node, expected);
    }

    if (pos->type != TokenType::Number && null_p.parse(pos, node, expected))
        return true;

    if (num_p.parse(pos, node, expected))
        return true;

    if (bool_p.parse(pos, node, expected))
        return true;

    if (str_p.parse(pos, node, expected))
        return true;

    return false;
}


const char * ParserAlias::restricted_keywords[] =
{
    "ALL",
    "ANTI",
    "ANY",
    "ARRAY",
    "ASOF",
    "BETWEEN",
    "CROSS",
    "PASTE",
    "FETCH",
    "FINAL",
    "FORMAT",
    "FROM",
    "FULL",
    "GLOBAL",
    "GROUP",
    "HAVING",
    "ILIKE",
    "INNER",
    "INTO",
    "JOIN",
    "LEFT",
    "LIKE",
    "LIMIT",
    "NATURAL",
    "NOT",
    "OFFSET",
    "ON",
    "ONLY", /// YQL's synonym for ANTI. Note: YQL is the name of one of proprietary languages, completely unrelated to ClickHouse.
    "ORDER",
    "PARALLEL",
    "PREWHERE",
    "RIGHT",
    "SAMPLE",
    "SEMI",
    "SETTINGS",
    "SHUFFLE",
    "SIMILAR",
    "STREAM",
    "UNION",
    "USING",
    "WHERE",
    "WINDOW",
    "QUALIFY",
    "WITH",
    "INTERSECT",
    "EXCEPT",
    "ELSE",
    nullptr
};

bool ParserAlias::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_as(Keyword::AS);
    ParserIdentifier id_p{true, Highlight::alias};

    bool has_as_word = s_as.ignore(pos, expected);
    if (!allow_alias_without_as_keyword && !has_as_word)
        return false;

    bool is_quoted = pos->type == TokenType::QuotedIdentifier;

    if (!id_p.parse(pos, node, expected))
        return false;

    if (!has_as_word && !is_quoted)
    {
        /** In this case, the alias can not match the keyword -
          *  so that in the query "SELECT x FROM t", the word FROM was not considered an alias,
          *  and in the query "SELECT x FR FROM t", the word FR was considered an alias.
          */

        const String name = getIdentifierName(node);

        for (const char ** keyword = restricted_keywords; *keyword != nullptr; ++keyword)
            if (0 == strcasecmp(name.data(), *keyword))
                return false;

        /// `LOCAL` before a join clause is the join-locality qualifier, not an alias: the join grammar
        /// admits only these keywords between the qualifier and `JOIN`, so one of them following proves
        /// the token belongs to the join. `GLOBAL` needs no check, it is a restricted keyword above.
        if (0 == strcasecmp(name.data(), "LOCAL"))
        {
            static constexpr Keyword join_continuations[]
                = {Keyword::NATURAL, Keyword::ANY,   Keyword::ALL,   Keyword::ASOF,  Keyword::SEMI,
                   Keyword::ANTI,    Keyword::ONLY,  Keyword::INNER, Keyword::LEFT,  Keyword::RIGHT,
                   Keyword::FULL,    Keyword::CROSS, Keyword::PASTE, Keyword::JOIN};

            Expected peek_expected;

            /// `LEFT` and `INNER` also introduce `ARRAY JOIN`, which is a sibling of the join clause
            /// and carries no locality, so the alias stands in front of it.
            Pos after_inner = pos;
            ParserKeyword(Keyword::INNER).ignore(after_inner, peek_expected);
            const bool array_join_follows
                = ParserKeyword(Keyword::LEFT_ARRAY_JOIN).checkWithoutMoving(pos, peek_expected)
                || ParserKeyword(Keyword::ARRAY_JOIN).checkWithoutMoving(after_inner, peek_expected);

            if (!array_join_follows)
                for (Keyword keyword : join_continuations)
                    if (ParserKeyword(keyword).checkWithoutMoving(pos, peek_expected))
                        return false;
        }

        /// Special case: an implicit alias literally named COMMENT is only ambiguous
        /// when it is immediately followed by a string literal at the very end of the
        /// query (e.g. "... FROM t COMMENT 'x'"), which is the trailing view/table
        /// comment syntax. In that specific situation, reject it as an alias so the
        /// caller backtracks and the caller-level comment parser can consume it
        /// instead. Everywhere else (e.g. "SELECT 1 comment", "FROM t comment,"),
        /// COMMENT remains a perfectly valid implicit alias.
        if (0 == strcasecmp(name.data(), "COMMENT"))
        {
            Pos peek = pos;
            Expected peek_expected;
            ASTPtr comment_literal;
            if (ParserStringLiteral().parse(peek, comment_literal, peek_expected))
            {
                if (peek->type == TokenType::EndOfStream || peek->type == TokenType::Semicolon)
                    return false;
            }
        }
    }

    return true;
}

void setParsedAlias(ASTWithAlias & node, const ASTPtr & alias)
{
    tryGetIdentifierNameInto(alias, node.alias);
    node.parametrised_alias.reset();
    if (!alias->children.empty())
        node.parametrised_alias = boost::dynamic_pointer_cast<ASTQueryParameter>(alias->children.front());
}

bool ParserColumnsTransformers::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword apply(Keyword::APPLY);
    ParserKeyword except(Keyword::EXCEPT);
    ParserKeyword replace(Keyword::REPLACE);
    ParserKeyword as(Keyword::AS);
    ParserKeyword strict(Keyword::STRICT);

    if (allowed_transformers.isSet(ColumnTransformer::APPLY) && apply.ignore(pos, expected))
    {
        bool with_open_round_bracket = false;

        if (pos->type == TokenType::OpeningRoundBracket)
        {
            ++pos;
            with_open_round_bracket = true;
        }

        ASTPtr lambda;
        ASTPtr func_name;
        ASTPtr expr_list_args;
        auto opos = pos;
        if (ParserExpression().parse(pos, lambda, expected))
        {
            auto * func = lambda->as<ASTFunction>();
            if (!func || func->name != "lambda")
            {
                /// ParserExpression also takes an operator after `lambda(...)`, as in `APPLY lambda(tuple(x), f(x)) > 1`.
                func = nullptr;
                pos = opos;
                ASTPtr name;
                auto after_name = pos;
                if (ParserIdentifier().parse(after_name, name, expected) && getIdentifierName(name) == "lambda"
                    && after_name->type == TokenType::OpeningRoundBracket && ParserFunction().parse(pos, lambda, expected))
                    func = lambda->as<ASTFunction>();

                /// Only the plain call: a lambda drops parameters, `RESPECT NULLS`/`IGNORE NULLS` and `OVER`.
                if (func && (func->parameters || func->getNullsAction() != NullsAction::EMPTY || func->isWindowFunction()))
                    func = nullptr;
            }

            if (func && func->name == "lambda")
            {
                if (!isASTLambdaFunction(*func))
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "Lambda function definition expects two arguments, first argument must be a tuple of arguments");

                const auto * lambda_args_tuple = func->arguments->children.at(0)->as<ASTFunction>();
                if (!lambda_args_tuple || lambda_args_tuple->name != "tuple")
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "First argument of lambda must be a tuple");

                const ASTs & lambda_arg_asts = lambda_args_tuple->arguments->children;
                if (lambda_arg_asts.size() != 1)
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "APPLY column transformer can only accept lambda with one argument");

                if (!tryGetIdentifierName(lambda_arg_asts[0]))
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "lambda argument declarations must be identifiers");

                func->setIsLambdaFunction(true);
            }
            else
            {
                lambda = nullptr;
                pos = opos;
            }
        }

        if (!lambda)
        {
            if (!ParserIdentifier().parse(pos, func_name, expected))
                return false;

            if (pos->type == TokenType::OpeningRoundBracket)
            {
                ++pos;
                if (!ParserExpressionList(false).parse(pos, expr_list_args, expected))
                    return false;

                if (pos->type != TokenType::ClosingRoundBracket)
                    return false;
                ++pos;
            }
        }

        String column_name_prefix;
        if (with_open_round_bracket && pos->type == TokenType::Comma)
        {
            ++pos;

            ParserStringLiteral parser_string_literal;
            ASTPtr ast_prefix_name;
            if (!parser_string_literal.parse(pos, ast_prefix_name, expected))
                return false;

            column_name_prefix = ast_prefix_name->as<ASTLiteral &>().value.safeGet<String>();
        }

        if (with_open_round_bracket)
        {
            if (pos->type != TokenType::ClosingRoundBracket)
                return false;
            ++pos;
        }

        auto res = make_intrusive<ASTColumnsApplyTransformer>();
        if (lambda)
        {
            res->set(res->lambda, lambda);
        }
        else
        {
            res->func_name = getIdentifierName(func_name);
            res->set(res->parameters, expr_list_args);
        }
        res->column_name_prefix = column_name_prefix;
        node = std::move(res);
        return true;
    }
    if (allowed_transformers.isSet(ColumnTransformer::EXCEPT) && except.ignore(pos, expected))
    {
        if (strict.ignore(pos, expected))
            is_strict = true;

        ASTs identifiers;
        ASTPtr regexp_node;
        ParserStringLiteral regex;
        auto parse_id = [&identifiers, &pos, &expected]
        {
            ASTPtr identifier;
            if (!ParserIdentifier(true).parse(pos, identifier, expected))
                return false;

            identifiers.emplace_back(std::move(identifier));
            return true;
        };

        if (pos->type == TokenType::OpeningRoundBracket)
        {
            // support one or more parameter
            ++pos;
            if (!ParserList::parseUtil(pos, expected, parse_id, false) && !regex.parse(pos, regexp_node, expected))
                return false;

            if (pos->type != TokenType::ClosingRoundBracket)
                return false;
            ++pos;
        }
        else
        {
            // only one parameter
            if (!parse_id() && !regex.parse(pos, regexp_node, expected))
                return false;
        }

        auto res = make_intrusive<ASTColumnsExceptTransformer>();
        if (regexp_node)
            res->setPattern(regexp_node->as<ASTLiteral &>().value.safeGet<String>());
        else
            res->children = std::move(identifiers);
        res->is_strict = is_strict;
        node = std::move(res);
        return true;
    }
    if (allowed_transformers.isSet(ColumnTransformer::REPLACE) && replace.ignore(pos, expected))
    {
        if (strict.ignore(pos, expected))
            is_strict = true;

        ASTs replacements;
        ParserExpression element_p;
        ParserIdentifier ident_p;
        auto parse_id = [&]
        {
            ASTPtr expr;

            if (!element_p.parse(pos, expr, expected))
                return false;
            if (!as.ignore(pos, expected))
                return false;

            ASTPtr ident;
            if (!ident_p.parse(pos, ident, expected))
                return false;

            auto replacement = make_intrusive<ASTColumnsReplaceTransformer::Replacement>();
            replacement->name = getIdentifierName(ident);
            replacement->children.push_back(std::move(expr));
            replacements.emplace_back(std::move(replacement));
            return true;
        };

        if (pos->type == TokenType::OpeningRoundBracket)
        {
            ++pos;

            if (!ParserList::parseUtil(pos, expected, parse_id, false))
                return false;

            if (pos->type != TokenType::ClosingRoundBracket)
                return false;
            ++pos;
        }
        else
        {
            // only one parameter
            if (!parse_id())
                return false;
        }

        auto res = make_intrusive<ASTColumnsReplaceTransformer>();
        res->children = std::move(replacements);
        res->is_strict = is_strict;
        node = std::move(res);
        return true;
    }

    return false;
}


bool ParserAsterisk::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (pos->type == TokenType::Asterisk)
    {
        ++pos;

        ASTPtr res;
        if (parseColumnsMatcherFromLikePattern(pos, expected, false /*qualified*/, res) && !res)
            return false;
        if (!res)
            res = make_intrusive<ASTAsterisk>();

        auto transformers = make_intrusive<ASTColumnsTransformerList>();
        ParserColumnsTransformers transformers_p(allowed_transformers);
        ASTPtr transformer;
        while (transformers_p.parse(pos, transformer, expected))
        {
            transformers->children.push_back(transformer);
        }

        attachColumnTransformers(res, std::move(transformers));

        node = std::move(res);
        return true;
    }
    return false;
}


bool ParserQualifiedAsterisk::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!ParserCompoundIdentifier(false, true).parse(pos, node, expected))
        return false;

    if (pos->type != TokenType::Dot)
        return false;
    ++pos;

    if (pos->type != TokenType::Asterisk)
        return false;
    ++pos;

    ASTPtr res;
    if (parseColumnsMatcherFromLikePattern(pos, expected, true /*qualified*/, res) && !res)
        return false;
    if (!res)
        res = make_intrusive<ASTQualifiedAsterisk>();

    auto transformers = make_intrusive<ASTColumnsTransformerList>();
    ParserColumnsTransformers transformers_p;
    ASTPtr transformer;
    while (transformers_p.parse(pos, transformer, expected))
    {
        transformers->children.push_back(transformer);
    }

    ASTPtr * matcher_qualifier = nullptr;
    if (auto * qualified_asterisk = res->as<ASTQualifiedAsterisk>())
    {
        matcher_qualifier = &qualified_asterisk->qualifier;
    }
    else
    {
        auto & columns_matcher = res->as<ASTQualifiedColumnsRegexpMatcher &>();
        matcher_qualifier = &columns_matcher.qualifier;
    }

    *matcher_qualifier = std::move(node);
    res->children.push_back(*matcher_qualifier);

    attachColumnTransformers(res, std::move(transformers));

    node = std::move(res);
    return true;
}

/// Parse (columns_list) or ('REGEXP').
static bool parseColumnsMatcherBody(IParser::Pos & pos, ASTPtr & node, Expected & expected, ParserColumnsTransformers::ColumnTransformers allowed_transformers)
{
    if (pos->type != TokenType::OpeningRoundBracket)
        return false;
    ++pos;

    ParserList columns_p(std::make_unique<ParserCompoundIdentifier>(false, true), std::make_unique<ParserToken>(TokenType::Comma), false);
    ParserStringLiteral regexp;

    ASTPtr column_list;
    ASTPtr regexp_node;
    if (!columns_p.parse(pos, column_list, expected) && !regexp.parse(pos, regexp_node, expected))
        return false;

    if (pos->type != TokenType::ClosingRoundBracket)
        return false;
    ++pos;

    auto transformers = make_intrusive<ASTColumnsTransformerList>();
    ParserColumnsTransformers transformers_p(allowed_transformers);
    ASTPtr transformer;
    while (transformers_p.parse(pos, transformer, expected))
    {
        transformers->children.push_back(transformer);
    }

    ASTPtr res;
    if (column_list)
    {
        auto list_matcher = make_intrusive<ASTColumnsListMatcher>();

        list_matcher->column_list = std::move(column_list);
        list_matcher->children.push_back(list_matcher->column_list);

        if (!transformers->children.empty())
        {
            list_matcher->transformers = std::move(transformers);
            list_matcher->children.push_back(list_matcher->transformers);
        }

        node = std::move(list_matcher);
    }
    else
    {
        auto regexp_matcher = make_intrusive<ASTColumnsRegexpMatcher>();
        regexp_matcher->setPattern(regexp_node->as<ASTLiteral &>().value.safeGet<String>());

        if (!transformers->children.empty())
        {
            regexp_matcher->transformers = std::move(transformers);
            regexp_matcher->children.push_back(regexp_matcher->transformers);
        }

        node = std::move(regexp_matcher);
    }

    return true;
}

bool ParserColumnsMatcher::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword columns(Keyword::COLUMNS);

    if (!columns.ignore(pos, expected))
        return false;

    return parseColumnsMatcherBody(pos, node, expected, allowed_transformers);
}

bool ParserQualifiedColumnsMatcher::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!ParserCompoundIdentifier(false, true).parse(pos, node, expected))
        return false;

    auto identifier_node = node;
    auto & identifier_node_typed = identifier_node->as<ASTIdentifier &>();
    auto & name_parts = identifier_node_typed.name_parts;

    /// ParserCompoundIdentifier parse identifier.COLUMNS
    if (name_parts.size() == 1 || name_parts.back() != "COLUMNS")
        return false;

    name_parts.pop_back();
    identifier_node = make_intrusive<ASTIdentifier>(std::move(name_parts), false, std::move(node->children));

    if (!parseColumnsMatcherBody(pos, node, expected, allowed_transformers))
        return false;

    if (auto * columns_list_matcher = node->as<ASTColumnsListMatcher>())
    {
        auto result = make_intrusive<ASTQualifiedColumnsListMatcher>();
        result->qualifier = std::move(identifier_node);
        result->column_list = std::move(columns_list_matcher->column_list);

        result->children.push_back(result->qualifier);
        result->children.push_back(result->column_list);

        if (columns_list_matcher->transformers)
        {
            result->transformers = std::move(columns_list_matcher->transformers);
            result->children.push_back(result->transformers);
        }

        node = std::move(result);
    }
    else if (auto * column_regexp_matcher = node->as<ASTColumnsRegexpMatcher>())
    {
        auto result = make_intrusive<ASTQualifiedColumnsRegexpMatcher>();
        result->setPattern(column_regexp_matcher->getPattern());

        result->qualifier = std::move(identifier_node);
        result->children.push_back(result->qualifier);

        if (column_regexp_matcher->transformers)
        {
            result->transformers = std::move(column_regexp_matcher->transformers);
            result->children.push_back(result->transformers);
        }

        node = std::move(result);
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Qualified COLUMNS matcher expected to be list or regexp");
    }

    return true;
}

bool ParserSubstitution::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (pos->type != TokenType::OpeningCurlyBrace)
        return false;

    ++pos;

    if (pos->type != TokenType::BareWord)
    {
        expected.add(pos, "substitution name (identifier)");
        return false;
    }

    String name(pos->begin, pos->end);
    ++pos;

    if (pos->type != TokenType::Colon)
    {
        expected.add(pos, "colon between name and type");
        return false;
    }

    ++pos;

    auto old_pos = pos;
    ParserDataType type_parser;
    if (!type_parser.ignore(pos, expected))
    {
        expected.add(pos, "substitution type");
        return false;
    }

    String type(old_pos->begin, pos->begin);

    if (pos->type != TokenType::ClosingCurlyBrace)
    {
        expected.add(pos, "closing curly brace");
        return false;
    }

    ++pos;
    node = make_intrusive<ASTQueryParameter>(name, type);
    return true;
}


bool ParserMySQLGlobalVariable::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (pos->type != TokenType::DoubleAt)
        return false;

    ++pos;

    if (pos->type != TokenType::BareWord)
    {
        expected.add(pos, "variable name");
        return false;
    }

    String name(pos->begin, pos->end);
    ++pos;

    /// SELECT @@session|global.variable style
    if (pos->type == TokenType::Dot)
    {
        ++pos;

        if (pos->type != TokenType::BareWord)
        {
            expected.add(pos, "variable name");
            return false;
        }
        name = String(pos->begin, pos->end);
        ++pos;
    }

    auto name_literal = make_intrusive<ASTLiteral>(name);
    node = makeASTFunction("globalVariable", name_literal);
    node->setAlias("@@" + name);

    return true;
}


bool ParserWithOptionalAlias::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!elem_parser->parse(pos, node, expected))
        return false;

    /** Little hack.
      *
      * In the SELECT section, we allow parsing aliases without specifying the AS keyword.
      * These aliases can not be the same as the query keywords.
      * And the expression itself can be an identifier that matches the keyword.
      * For example, a column may be called where. And in the query it can be written `SELECT where AS x FROM table` or even `SELECT where x FROM table`.
      * Even can be written `SELECT where AS from FROM table`, but it can not be written `SELECT where from FROM table`.
      * See the ParserAlias implementation for details.
      *
      * But there is a small problem - an inconvenient error message if there is an extra comma in the SELECT section at the end.
      * Although this error is very common. Example: `SELECT x, y, z, FROM tbl`
      * If you do nothing, it's parsed as a column with the name FROM and alias tbl.
      * To avoid this situation, we do not allow the parsing of the alias without the AS keyword for the identifier with the name FROM.
      *
      * Note: this also filters the case when the identifier is quoted.
      * Example: SELECT x, y, z, `FROM` tbl. But such a case could be solved.
      *
      * In the future it would be easier to disallow unquoted identifiers that match the keywords.
      */
    bool allow_alias_without_as_keyword_now = allow_alias_without_as_keyword;
    if (allow_alias_without_as_keyword)
        if (auto opt_id = tryGetIdentifierName(node))
            if (0 == strcasecmp(opt_id->data(), "FROM"))
                allow_alias_without_as_keyword_now = false;

    ASTPtr alias_node;
    if (ParserAlias(allow_alias_without_as_keyword_now).parse(pos, alias_node, expected))
    {
        /// FIXME: try to prettify this cast using `as<>()`
        if (auto * ast_with_alias = dynamic_cast<ASTWithAlias *>(node.get()))
        {
            setParsedAlias(*ast_with_alias, alias_node);
        }
        else
        {
            expected.add(pos, "alias cannot be here");
            return false;
        }
    }

    return true;
}

bool ParserStorageOrderByElement::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserExpression elem_p;
    ParserKeyword ascending(Keyword::ASCENDING);
    ParserKeyword descending(Keyword::DESCENDING);
    ParserKeyword asc(Keyword::ASC);
    ParserKeyword desc(Keyword::DESC);

    ASTPtr expr_elem;
    if (!elem_p.parse(pos, expr_elem, expected))
        return false;

    /// ParserExpression, in contrast to ParserExpressionWithOptionalAlias,
    /// does not expect an alias after the expression. However, in certain cases,
    /// it uses ParserExpressionWithOptionalAlias recursively, and use its result.
    /// This is the case when it parses a single expression in parentheses, e.g.,
    /// it does not allow
    /// 1 AS x
    /// but it can parse
    /// (1 AS x)
    /// which we should not allow as well.
    if (expr_elem->hasAlias())
        return false;

    if (!allow_order)
    {
        node = std::move(expr_elem);
        return true;
    }

    int direction = 1;

    if (descending.ignore(pos, expected) || desc.ignore(pos, expected))
        direction = -1;
    else
        ascending.ignore(pos, expected) || asc.ignore(pos, expected);

    auto storage_elem = make_intrusive<ASTStorageOrderByElement>();
    storage_elem->children.push_back(std::move(expr_elem));
    storage_elem->direction = direction;

    node = std::move(storage_elem);
    return true;
}


bool ParserOrderByElement::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserExpressionWithOptionalAlias elem_p(false);
    ParserKeyword ascending(Keyword::ASCENDING);
    ParserKeyword descending(Keyword::DESCENDING);
    ParserKeyword asc(Keyword::ASC);
    ParserKeyword desc(Keyword::DESC);
    ParserKeyword nulls(Keyword::NULLS);
    ParserKeyword first(Keyword::FIRST);
    ParserKeyword last(Keyword::LAST);
    ParserKeyword collate(Keyword::COLLATE);
    ParserKeyword with_fill(Keyword::WITH_FILL);
    ParserKeyword from(Keyword::FROM);
    ParserKeyword to(Keyword::TO);
    ParserKeyword step(Keyword::STEP);
    ParserKeyword staleness(Keyword::STALENESS);
    ParserStringLiteral collate_locale_parser;
    ParserExpressionWithOptionalAlias exp_parser(false);

    ASTPtr expr_elem;
    if (!elem_p.parse(pos, expr_elem, expected))
        return false;

    int direction = 1;

    if (descending.ignore(pos, expected) || desc.ignore(pos, expected))
        direction = -1;
    else
        ascending.ignore(pos, expected) || asc.ignore(pos, expected);

    int nulls_direction = direction;
    bool nulls_direction_was_explicitly_specified = false;

    if (nulls.ignore(pos, expected))
    {
        nulls_direction_was_explicitly_specified = true;

        if (first.ignore(pos, expected))
            nulls_direction = -direction;
        else if (last.ignore(pos, expected))
            ;
        else
            return false;
    }

    ASTPtr locale_node;
    if (collate.ignore(pos, expected))
    {
        if (!collate_locale_parser.parse(pos, locale_node, expected))
            return false;
    }

    /// WITH FILL [FROM x] [TO y] [STEP z]
    bool has_with_fill = false;
    ASTPtr fill_from;
    ASTPtr fill_to;
    ASTPtr fill_step;
    ASTPtr fill_staleness;
    if (with_fill.ignore(pos, expected))
    {
        has_with_fill = true;
        if (from.ignore(pos, expected) && !exp_parser.parse(pos, fill_from, expected))
            return false;

        if (to.ignore(pos, expected) && !exp_parser.parse(pos, fill_to, expected))
            return false;

        if (step.ignore(pos, expected) && !exp_parser.parse(pos, fill_step, expected))
            return false;

        if (staleness.ignore(pos, expected) && !exp_parser.parse(pos, fill_staleness, expected))
            return false;
    }

    auto elem = make_intrusive<ASTOrderByElement>();

    elem->children.push_back(expr_elem);

    elem->direction = direction;
    elem->nulls_direction = nulls_direction;
    elem->nulls_direction_was_explicitly_specified = nulls_direction_was_explicitly_specified;
    elem->setCollation(locale_node);
    elem->with_fill = has_with_fill;
    elem->setFillFrom(fill_from);
    elem->setFillTo(fill_to);
    elem->setFillStep(fill_step);
    elem->setFillStaleness(fill_staleness);

    node = elem;

    return true;
}

bool ParserInterpolateElement::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword as(Keyword::AS);
    ParserExpression element_p;
    ParserIdentifier ident_p;

    ASTPtr ident;
    if (!ident_p.parse(pos, ident, expected))
        return false;

    ASTPtr expr;
    if (as.ignore(pos, expected))
    {
        if (!element_p.parse(pos, expr, expected))
            return false;
    }
    else
        expr = ident;

    auto elem = make_intrusive<ASTInterpolateElement>();
    elem->column = getIdentifierName(ident);
    elem->expr = expr;
    elem->children.push_back(expr);

    node = elem;

    return true;
}

bool ParserFunctionWithKeyValueArguments::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserIdentifier id_parser;
    ParserKeyValuePairsList pairs_list_parser;

    ASTPtr identifier;
    ASTPtr expr_list_args;
    if (!id_parser.parse(pos, identifier, expected))
        return false;


    bool left_bracket_found = false;
    if (pos.get().type != TokenType::OpeningRoundBracket)
    {
        if (!brackets_can_be_omitted)
             return false;
    }
    else
    {
        ++pos;
        left_bracket_found = true;
    }

    if (!pairs_list_parser.parse(pos, expr_list_args, expected))
        return false;

    if (left_bracket_found)
    {
        if (pos.get().type != TokenType::ClosingRoundBracket)
            return false;
        ++pos;
    }

    auto function = make_intrusive<ASTFunctionWithKeyValueArguments>(left_bracket_found);
    function->name = Poco::toLower(identifier->as<ASTIdentifier>()->name());
    function->elements = expr_list_args;
    function->children.push_back(function->elements);
    node = function;

    return true;
}

bool ParserTTLElement::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_to_disk(Keyword::TO_DISK);
    ParserKeyword s_to_volume(Keyword::TO_VOLUME);
    ParserKeyword s_if_exists(Keyword::IF_EXISTS);
    ParserKeyword s_delete(Keyword::DELETE);
    ParserKeyword s_where(Keyword::WHERE);
    ParserKeyword s_group_by(Keyword::GROUP_BY);
    ParserKeyword s_set(Keyword::SET);
    ParserKeyword s_recompress(Keyword::RECOMPRESS);
    ParserKeyword s_codec(Keyword::CODEC);
    ParserKeyword s_materialize_ttl(Keyword::MATERIALIZE_TTL);
    ParserKeyword s_remove_ttl(Keyword::REMOVE_TTL);
    ParserKeyword s_modify_ttl(Keyword::MODIFY_TTL);

    ParserIdentifier parser_identifier;
    ParserStringLiteral parser_string_literal;
    ParserExpression parser_exp;
    ParserExpressionList parser_keys_list(false);
    ParserCodec parser_codec;

    /// Disambiguation for the parser between
    /// 1: MODIFY TTL timestamp + 123, materialize(c) + 1
    /// and
    /// 2: MODIFY TTL timestamp + 123, MATERIALIZE TTL
    /// In the first case, materialize belongs to the list of TTL expressions, so it is the part of TTLElement.
    /// In the second case, MATERIALIZE TTL is a separate element of the alter, so it can't be parsed as a TTLElement.
    if (s_materialize_ttl.checkWithoutMoving(pos, expected)
        || s_remove_ttl.checkWithoutMoving(pos, expected)
        || s_modify_ttl.checkWithoutMoving(pos, expected))
        return false;

    ASTPtr ttl_expr;
    if (!parser_exp.parse(pos, ttl_expr, expected))
        return false;

    TTLMode mode = {};
    DataDestinationType destination_type = DataDestinationType::DELETE;
    String destination_name;

    if (s_to_disk.ignore(pos, expected))
    {
        mode = TTLMode::MOVE;
        destination_type = DataDestinationType::DISK;
    }
    else if (s_to_volume.ignore(pos, expected))
    {
        mode = TTLMode::MOVE;
        destination_type = DataDestinationType::VOLUME;
    }
    else if (s_group_by.ignore(pos, expected))
    {
        mode = TTLMode::GROUP_BY;
    }
    else if (s_recompress.ignore(pos, expected))
    {
        mode = TTLMode::RECOMPRESS;
    }
    else
    {
        /// DELETE is the default mode.
        s_delete.ignore(pos, expected);
        mode = TTLMode::DELETE;
    }

    ASTPtr where_expr;
    ASTPtr group_by_key;
    ASTPtr recompression_codec;
    ASTPtr group_by_assignments;
    bool if_exists = false;

    if (mode == TTLMode::MOVE)
    {
        if (s_if_exists.ignore(pos, expected))
            if_exists = true;

        ASTPtr ast_space_name;
        if (!parser_string_literal.parse(pos, ast_space_name, expected))
            return false;

        destination_name = ast_space_name->as<ASTLiteral &>().value.safeGet<String>();
    }
    else if (mode == TTLMode::GROUP_BY)
    {
        if (!parser_keys_list.parse(pos, group_by_key, expected))
            return false;

        if (s_set.ignore(pos, expected))
        {
            ParserList parser_assignment_list(
                std::make_unique<ParserAssignment>(), std::make_unique<ParserToken>(TokenType::Comma));

            if (!parser_assignment_list.parse(pos, group_by_assignments, expected))
                return false;
        }
    }
    else if (mode == TTLMode::DELETE && s_where.ignore(pos, expected))
    {
        if (!parser_exp.parse(pos, where_expr, expected))
            return false;
    }
    else if (mode == TTLMode::RECOMPRESS)
    {
        if (!s_codec.ignore(pos, expected))
            return false;

        if (!parser_codec.parse(pos, recompression_codec, expected))
            return false;
    }

    auto ttl_element = make_intrusive<ASTTTLElement>(mode, destination_type, destination_name, if_exists);
    ttl_element->setTTL(std::move(ttl_expr));
    if (where_expr)
        ttl_element->setWhere(std::move(where_expr));

    if (mode == TTLMode::GROUP_BY)
        ttl_element->setGroupBy(std::move(group_by_key->children), group_by_assignments ? std::move(group_by_assignments->children) : ASTs{});

    if (mode == TTLMode::RECOMPRESS)
        ttl_element->setRecompressionCodec(recompression_codec);

    node = ttl_element;
    return true;
}

bool ParserIdentifierWithOptionalParameters::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserIdentifier non_parametric;
    ParserIdentifierWithParameters parametric;

    if (parametric.parse(pos, node, expected))
    {
        auto * func = node->as<ASTFunction>();
        func->setNoEmptyArgs(true);
        return true;
    }

    ASTPtr ident;
    if (non_parametric.parse(pos, ident, expected))
    {
        auto func = make_intrusive<ASTFunction>();
        tryGetIdentifierNameInto(ident, func->name);
        func->setNoEmptyArgs(true);
        node = func;
        return true;
    }

    return false;
}

bool ParserAssignment::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    auto assignment = make_intrusive<ASTAssignment>();
    node = assignment;

    ParserIdentifier p_identifier;
    ParserToken s_equals(TokenType::Equals);
    ParserExpression p_expression;

    ASTPtr column;
    if (!p_identifier.parse(pos, column, expected))
        return false;

    if (!s_equals.ignore(pos, expected))
        return false;

    ASTPtr expression;
    if (!p_expression.parse(pos, expression, expected))
        return false;

    tryGetIdentifierNameInto(column, assignment->column_name);
    if (expression)
        assignment->children.push_back(expression);

    return true;
}

MapWithMemoryTracking<String, Documentation> ParserColumnsTransformers::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["APPLY modifier"] =
    {
        .description = R"DOCS_MD(
> Allows you to invoke some function for each row returned by an outer table expression of a query.

## Syntax {#syntax}

```sql
SELECT <expr> APPLY( <func> ) FROM [db.]table_name
```

## Example {#example}

```sql
CREATE TABLE columns_transformers (i Int64, j Int16, k Int64) ENGINE = MergeTree ORDER by (i);
INSERT INTO columns_transformers VALUES (100, 10, 324), (120, 8, 23);
SELECT * APPLY(sum) FROM columns_transformers;
```

```response
┌─sum(i)─┬─sum(j)─┬─sum(k)─┐
│    220 │     18 │    347 │
└────────┴────────┴────────┘
```
)DOCS_MD",
        .syntax = R"(
SELECT <expr> APPLY(<func>) FROM [db.]table_name
)",
        .parent = "SELECT",
        .related = {"SELECT", "EXCEPT modifier", "REPLACE modifier"},
    };

    documentation["EXCEPT modifier"] =
    {
        .description = R"DOCS_MD(
> Specifies the names of one or more columns to exclude from the result. All matching column names are omitted from the output.

## Syntax {#syntax}

```sql
SELECT <expr> EXCEPT ( col_name1 [, col_name2, col_name3, ...] ) FROM [db.]table_name
```

Parentheses are optional when excluding a single column.

## Examples {#examples}

```sql title="Query"
SELECT * EXCEPT i FROM columns_transformers;
```

```response title="Response"
┌──j─┬───k─┐
│ 10 │ 324 │
│  8 │  23 │
└────┴─────┘
```
)DOCS_MD",
        .syntax = R"(
SELECT <expr> EXCEPT (col_name1 [, col_name2, col_name3, ...]) FROM [db.]table_name
)",
        .parent = "SELECT",
        .related = {"SELECT", "APPLY modifier", "REPLACE modifier", "EXCEPT"},
    };

    documentation["REPLACE modifier"] =
    {
        .description = R"DOCS_MD(
> Allows you to specify one or more [expression aliases](/reference/syntax#expression-aliases).

Each alias must match a column name from the `SELECT *` statement. In the output column list, the column that matches
the alias is replaced by the expression in that `REPLACE`.

This modifier does not change the names or order of columns. However, it can change the value and the value type.

**Syntax:**

```sql
SELECT <expr> REPLACE( <expr> AS col_name) from [db.]table_name
```

**Example:**

```sql
SELECT * REPLACE(i + 1 AS i) from columns_transformers;
```

```response
┌───i─┬──j─┬───k─┐
│ 101 │ 10 │ 324 │
│ 121 │  8 │  23 │
└─────┴────┴─────┘
```
)DOCS_MD",
        .syntax = R"(
SELECT <expr> REPLACE(<expr> AS col_name) FROM [db.]table_name
)",
        .parent = "SELECT",
        .related = {"SELECT", "APPLY modifier", "EXCEPT modifier"},
    };

    return documentation;
}

}
