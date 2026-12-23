#include <Parsers/ASTIdentifier_fwd.h>
#include <Common/StringUtils.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>

#include <Parsers/CommonParsers.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/FieldFromAST.h>

#include <Core/Names.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/Operators.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SettingsChanges.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}


class ParameterFieldVisitorToString : public StaticVisitor<String>
{
public:
    template <class T>
    String operator() (const T & x) const
    {
        FieldVisitorToString visitor;
        return visitor(x);
    }

    String operator() (const Array & x) const
    {
        checkStackSize();
        WriteBufferFromOwnString wb;

        wb << '[';
        for (Array::const_iterator it = x.begin(); it != x.end(); ++it)
        {
            if (it != x.begin())
                wb.write(", ", 2);
            wb << applyVisitor(*this, *it);
        }
        wb << ']';

        return wb.str();
    }

    String operator() (const Map & x) const
    {
        checkStackSize();
        WriteBufferFromOwnString wb;

        wb << '{';

        auto it = x.begin();
        while (it != x.end())
        {
            if (it != x.begin())
                wb << ", ";
            wb << applyVisitor(*this, *it);
            ++it;

            if (it != x.end())
            {
                wb << ':';
                wb << applyVisitor(*this, *it);
                ++it;
            }
        }
        wb << '}';

        return wb.str();
    }

    String operator() (const Tuple & x) const
    {
        checkStackSize();
        WriteBufferFromOwnString wb;

        wb << '(';
        for (auto it = x.begin(); it != x.end(); ++it)
        {
            if (it != x.begin())
                wb << ", ";
            wb << applyVisitor(*this, *it);
        }
        wb << ')';

        return wb.str();
    }
};


/// Whether the value is written as a call of the function `map`, e.g. `map('key', 'value')`.
/// The name is case-sensitive, the same as the name of the function.
static bool isMapFunction(IParser::Pos pos)
{
    if (pos->type != TokenType::BareWord || std::string_view(pos->begin, pos->end) != "map")
        return false;

    ++pos;
    return pos->type == TokenType::OpeningRoundBracket;
}

class ParserLiteralOrMap : public IParserBase
{
public:
protected:
    [[nodiscard]] const char * getName() const override { return "literal or map"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override
    {
        {
            ParserLiteral literal;
            if (literal.parse(pos, node, expected))
                return true;
        }

        /// A map is written either as `{'key': 'value', ...}`
        /// or as a call of the function `map` with string literals as arguments: `map('key', 'value', ...)`.
        TokenType closing_bracket = TokenType::ClosingCurlyBrace;
        TokenType key_value_separator = TokenType::Colon;

        if (isMapFunction(pos))
        {
            expected.highlight({pos->begin, pos->end, Highlight::function});
            ++pos;
            ++pos;

            closing_bracket = TokenType::ClosingRoundBracket;
            key_value_separator = TokenType::Comma;
        }
        else if (!ParserToken(TokenType::OpeningCurlyBrace).ignore(pos, expected))
            return false;

        ParserToken r_br(closing_bracket);
        ParserToken comma(TokenType::Comma);
        ParserToken separator(key_value_separator);
        ParserStringLiteral literal;

        Map map;

        while (!r_br.ignore(pos, expected))
        {
            if (!map.empty() && !comma.ignore(pos, expected))
                return false;

            ASTPtr key;
            ASTPtr val;

            if (!literal.parse(pos, key, expected))
                return false;

            if (!separator.ignore(pos, expected))
                return false;

            if (!literal.parse(pos, val, expected))
                return false;

            Tuple tuple;
            tuple.push_back(std::move(key->as<ASTLiteral>()->value));
            tuple.push_back(std::move(val->as<ASTLiteral>()->value));
            map.push_back(std::move(tuple));
        }

        node = make_intrusive<ASTLiteral>(std::move(map));
        return true;
    }
};

/// Parse Identifier, Literal, Array/Tuple/Map of literals into the escaped format of `--param_<name>`,
/// or, with `whole_text`, into the text of the value itself.
static bool parseParameterValueIntoString(IParser::Pos & pos, String & value, Expected & expected, bool whole_text)
{
    ASTPtr node;

    /// 1. Identifier, and the keyword NULL
    ParserCompoundIdentifier identifier_p;
    IParser::Pos begin = pos;

    if (identifier_p.parse(pos, node, expected))
    {
        String name;
        tryGetIdentifierNameInto(node, name);
        if (!whole_text && begin->type == TokenType::BareWord && equalsCaseInsensitive(name, "NULL"))
            value = "\\N";
        else
            value = whole_text ? name : escapeQueryParameterString(name);
        return true;
    }

    /// 2. Literal
    ParserLiteral literal_p;
    if (literal_p.parse(pos, node, expected))
    {
        const Field & field = node->as<ASTLiteral>()->value;
        if (field.getType() == Field::Types::String)
        {
            const String & string_value = field.safeGet<String>();
            value = whole_text ? string_value : escapeQueryParameterString(string_value);
            return true;
        }

        value = applyVisitor(FieldVisitorToString(), field);

        /// writeQuoted is not always quoted in line with SQL standard https://github.com/ClickHouse/ClickHouse/blob/master/src/IO/WriteHelpers.h
        if (value.starts_with('\''))
        {
            ReadBufferFromOwnString buf(value);
            readQuoted(value, buf);
        }

        return true;
    }

    /// 3. Map, Array, Tuple of literals and their combination
    ParserAllCollectionsOfLiterals all_collections_p;

    if (all_collections_p.parse(pos, node, expected))
    {
        value = applyVisitor(ParameterFieldVisitorToString(), node->as<ASTLiteral>()->value);
        return true;
    }

    return false;
}

bool readsBackAsQueryParameterValue(std::string_view text, uint32_t max_parser_depth, uint32_t max_parser_backtracks)
{
    Tokens tokens(text.data(), text.data() + text.size());
    IParser::Pos pos(tokens, max_parser_depth, max_parser_backtracks);
    Expected expected;
    String value;
    return parseParameterValueIntoString(pos, value, expected, /* whole_text = */ false) && pos->isEnd() && value == text;
}

/// Parse a value written as a call of the function `disk`: SETTINGS disk = disk(type = 's3', path = '', ...)
static bool parseDiskFunction(IParser::Pos & pos, Field & value, Expected & expected)
{
    /// `map(...)` is read by `ParserLiteralOrMap`. It is not tried as a function here,
    /// so that a mistake inside of it is reported where it is, and not at the end of the function call.
    if (isMapFunction(pos))
        return false;

    auto pos_before_func = pos;
    ASTPtr function_ast;
    if (ParserFunction().parse(pos, function_ast, expected) && function_ast->as<ASTFunction>()->name == "disk")
    {
        value = createFieldFromAST(function_ast);
        return true;
    }

    pos = pos_before_func;
    return false;
}

/// Parse `name = value`.
bool ParserSetQuery::parseNameValuePair(SettingChange & change, IParser::Pos & pos, Expected & expected)
{
    ParserCompoundIdentifier name_p;
    ParserLiteralOrMap literal_or_map_p;
    ParserToken s_eq(TokenType::Equals);
    ParserSetQuery set_p(true);

    ASTPtr name;
    ASTPtr value;

    if (!name_p.parse(pos, name, expected))
        return false;

    if (!s_eq.ignore(pos, expected))
        return false;

    if (parseDiskFunction(pos, change.value, expected))
    {
        tryGetIdentifierNameInto(name, change.name);
        return true;
    }

    if (!literal_or_map_p.parse(pos, value, expected))
        return false;

    tryGetIdentifierNameInto(name, change.name);
    change.value = value->as<ASTLiteral &>().value;

    return true;
}

bool ParserSetQuery::parseNameValuePairWithParameterOrDefault(
    SettingChange & change, String & default_settings, ParserSetQuery::Parameter & parameter, IParser::Pos & pos, Expected & expected, bool enable_shorthand_syntax)
{
    ParserCompoundIdentifier name_p;
    ParserLiteralOrMap value_p;
    ParserToken s_eq(TokenType::Equals);

    ASTPtr node;
    String name;
    bool have_eq = false;

    if (!name_p.parse(pos, node, expected))
        return false;

    have_eq = s_eq.ignore(pos, expected);

    if (!enable_shorthand_syntax && !have_eq)
        return false;

    tryGetIdentifierNameInto(node, name);

    /// Parameter
    if (name.starts_with(QUERY_PARAMETER_NAME_PREFIX))
    {
        if (!have_eq)
            return false;

        name = name.substr(strlen(QUERY_PARAMETER_NAME_PREFIX));

        if (name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter name cannot be empty");

        String value;

        if (!parseParameterValueIntoString(pos, value, expected, /* whole_text = */ name == REQUEST_BODY_QUERY_PARAMETER))
            return false;

        parameter = {std::move(name), std::move(value)};
        return true;
    }

    if (have_eq)
    {
        /// Default
        if (ParserKeyword(Keyword::DEFAULT).ignore(pos, expected))
        {
            default_settings = name;
            return true;
        }

        /// Setting
        if (parseDiskFunction(pos, change.value, expected))
        {
            change.name = name;
            return true;
        }

        /// Query parameter as a setting value, e.g. `SET max_threads = {threads:UInt64}`
        /// or `SELECT ... SETTINGS max_threads = {threads:UInt64}`.
        /// Keep it as an ASTQueryParameter wrapped into a Field (same mechanism as disk(...) above);
        /// it is resolved later by ReplaceQueryParameterVisitor once parameter values are known.
        {
            ParserSubstitution substitution_p;
            ASTPtr substitution;
            if (substitution_p.parse(pos, substitution, expected))
            {
                change.name = name;
                change.value = createFieldFromAST(substitution);

                return true;
            }
        }

        if (!value_p.parse(pos, node, expected))
            return false;
    }
    else
    {
        /// A setting name with no value is shorthand for `= true`. Only a Bool setting can be
        /// written this way, but the parser does not know the settings schema, so it records that
        /// the value was omitted and leaves the check to `BaseSettings::applyChange`.
        node = make_intrusive<ASTLiteral>(Field(true));
    }

    change.name = name;
    change.value = node->as<ASTLiteral &>().value;
    change.shorthand = !have_eq;

    return true;
}


bool ParserSetQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserToken s_comma(TokenType::Comma);

    if (!parse_only_internals)
    {
        ParserKeyword s_set(Keyword::SET);

        if (!s_set.ignore(pos, expected))
            return false;

        /// Parse SET TRANSACTION ... queries using ParserTransactionControl
        if (ParserKeyword{Keyword::TRANSACTION}.check(pos, expected))
            return false;

        /// Parse SET TIME ZONE 'tz' as an alias for SET session_timezone = 'tz'
        if (ParserKeyword{Keyword::TIME_ZONE}.ignore(pos, expected))
        {
            ParserToken eq(TokenType::Equals);
            eq.ignore(pos, expected); // optional, for PostgreSQL compatibility
            ASTPtr value_node;
            ParserLiteralOrMap literal_parser;

            if (!literal_parser.parse(pos, value_node, expected))
                return false;

            auto query = make_intrusive<ASTSetQuery>();
            node = query;

            query->is_standalone = !parse_only_internals;

            SettingChange change;
            change.name = "session_timezone";
            change.value = value_node->as<ASTLiteral &>().value;
            query->changes.push_back(std::move(change));

            return true;
        }
    }

    SettingsChanges changes;
    NameToNameVector query_parameters;
    Strings default_settings;

    while (true)
    {
        if ((!changes.empty() || !query_parameters.empty() || !default_settings.empty()) && !s_comma.ignore(pos))
            break;

        SettingChange setting;
        String name_of_default_setting;
        Parameter parameter;

        if (!parseNameValuePairWithParameterOrDefault(setting, name_of_default_setting, parameter, pos, expected, shorthand_syntax))
            return false;

        if (!parameter.first.empty())
            query_parameters.emplace_back(std::move(parameter));
        else if (!name_of_default_setting.empty())
            default_settings.emplace_back(std::move(name_of_default_setting));
        else
            changes.push_back(std::move(setting));
    }

    auto query = make_intrusive<ASTSetQuery>();
    node = query;

    query->is_standalone = !parse_only_internals;
    query->changes = std::move(changes);
    query->query_parameters = std::move(query_parameters);
    query->default_settings = std::move(default_settings);

    return true;
}

bool isCommittedToSetQuery(IParser::Pos pos)
{
    /// Committed to SET once the input starts with a genuine SET statement structure:
    /// 1. `SET <setting> = ...` (assignment, even if the value is malformed)
    /// 2. `SET <setting>` where <setting> is not a PromQL keyword/operator: no valid dialect
    ///    query continues a metric named `set` with a bareword, while the shorthand syntax
    ///    accepts `SET <setting>` as `<setting> = true` even when the following token is junk.
    /// 3. `SET <PromQL keyword>` only when followed by `,`, `;` or end of stream, so that
    ///    e.g. `set or up` and `set offset 0s` stay PromQL while a bare `SET or` is a SET.
    auto is_promql_keyword = [](std::string_view name) -> bool
    {
        static constexpr std::string_view keywords[]
            = {"and", "or", "unless", "atan2", "by", "without", "on", "ignoring", "group_left", "group_right", "offset", "bool"};
        for (const auto & kw : keywords)
        {
            if (equalsCaseInsensitive(name, kw))
                return true;
        }
        return false;
    };

    Expected probe_expected;
    if (!ParserKeyword(Keyword::SET).ignore(pos, probe_expected))
        return false;

    ASTPtr identifier_node;
    if (!ParserCompoundIdentifier().parse(pos, identifier_node, probe_expected))
        return false;

    String identifier_name;
    tryGetIdentifierNameInto(identifier_node, identifier_name);

    if (pos->type == TokenType::Equals)
        return true;

    if (!is_promql_keyword(identifier_name))
        return true;

    return pos->type == TokenType::Comma || pos->type == TokenType::Semicolon || pos->type == TokenType::EndOfStream;
}

MapWithMemoryTracking<String, Documentation> ParserSetQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["SET"] =
    {
        .description = R"DOCS_MD(
```sql
SET param = value
```

Assigns `value` to the `param` [setting](/concepts/features/configuration/settings/overview) for the current session. You cannot change [server settings](/reference/settings/server-settings/settings) this way.

You can also set all the values from the specified settings profile in a single query.

```sql
SET profile = 'profile-name-from-the-settings-file'
```

For boolean settings set to true, you can use a shorthand syntax by omitting the value assignment. When only the setting name is specified, it is automatically set to `1` (true).

```sql
-- These are equivalent:
SET force_index_by_date = 1
SET force_index_by_date
```

The value of a setting of type `Map`, such as [additional_table_filters](/reference/settings/session-settings/additional#additional_table_filters), is written either in curly braces or as a call of the [map](/reference/functions/regular-functions/tuple-map-functions#map) function. In both forms, the keys and the values are string literals.

```sql
-- These are equivalent:
SET additional_table_filters = {'table_1': 'x != 2'}
SET additional_table_filters = map('table_1', 'x != 2')
```

## SET TIME ZONE {#set-time-zone}

```sql
SET TIME ZONE [=] 'timezone'
```

Sets the session time zone. This is an alias for `SET session_timezone = 'timezone'`, provided for compatibility with PostgreSQL and other SQL databases.

Many SQL clients, ORMs, and JDBC drivers automatically issue `SET TIME ZONE` when connecting. This syntax allows such tools to work with ClickHouse without custom workarounds.

```sql
SET TIME ZONE 'UTC';
SET TIME ZONE 'Europe/Amsterdam';
SET TIME ZONE 'America/New_York';

-- Verify the current session time zone
SELECT getSetting('session_timezone');
```

The time zone value must be a name that `system.time_zones` lists - the [IANA Time Zone Database](https://www.iana.org/time-zones) that is shipped with the server - an offset from UTC such as `+03:00`, or an abbreviation such as `PST`; see [Time zone names](/reference/data-types/datetime#time-zone-names). Any other value, including a name that only the operating system's time zone database has, results in an error.

<Note>
A positive offset is east of Greenwich, as in ISO 8601: `SET TIME ZONE '+03:00'` and `SET TIME ZONE 'UTC+3'` select the time three hours ahead of UTC. PostgreSQL reads such a text as a POSIX time zone specification, which counts the offset in the opposite direction.
</Note>

For more information about the `session_timezone` setting, see [session_timezone](/reference/settings/session-settings/other#session_timezone).

## Setting query parameters {#setting-query-parameters}

The `SET` statement can also be used to define query parameters by prefixing the parameter name with `param_`.
Query parameters allow you to write generic queries with placeholders that are replaced with actual values at execution time.

```sql
SET param_name = value
```

To use a query parameter in your query, reference it with the syntax `{name: datatype}`:

```sql
SET param_id = 42;
SET param_name = 'John';

SELECT * FROM users
WHERE id = {id: UInt32}
AND name = {name: String};
```

Query parameters are particularly useful when the same query needs to be executed multiple times with different values.

Since version 27.1, the value is taken as written: `SET param_x = '\n'` sets a newline, `SET param_x = NULL` sets NULL, and `SET param_x = 'NULL'` sets the string `NULL`.
Write an array, map or tuple as a collection literal (`SET param_x = ['a\nb']`): in a string literal, its backslashes are kept.
A value given with `--param_<name>` or the URL parameter `param_<name>` is in the escaped format instead, where `\N` is NULL and `\t`, `\n` and `\\` are escape sequences.

For more detailed information about query parameters, including usage with the `Identifier` type, see [Defining and Using Query Parameters](/reference/syntax#defining-and-using-query-parameters).

For more information, see [Settings](/reference/settings/session-settings).
)DOCS_MD",
        .syntax = R"(
SET param = value
SET profile = 'profile-name-from-the-settings-file'
)",
        .related = {"SET ROLE", "CREATE SETTINGS PROFILE", "SHOW", "ALTER TABLE ... MODIFY SETTING"},
    };

    return documentation;
}

}
