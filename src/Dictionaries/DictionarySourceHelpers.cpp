#include <Dictionaries/DictionarySourceHelpers.h>
#include <Columns/ColumnsNumber.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteHelpers.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Interpreters/Context.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/Defines.h>
#include <Databases/removeWhereConditionPlaceholder.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/SettingsChanges.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Poco/String.h>

#include <boost/algorithm/string/predicate.hpp>

#include <algorithm>

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsBool dictionaries_external_source_queries_select_only;
}

namespace ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int INCORRECT_QUERY;
    extern const int SYNTAX_ERROR;
}

namespace
{

/// The errors of the checks below do not contain the text of the query: the query can come from a named collection, whose values
/// are hidden from a user without `SHOW NAMED COLLECTIONS SECRETS`, and the error reaches the caller of `dictGet` and
/// `system.dictionaries`.
size_t positionInQuery(const String & query, const char * pos)
{
    return pos - query.data() + 1;
}

ASTPtr parseDictionaryQueryAsSelect(const String & query, const String & description, const char * error_message)
{
    const char * pos = query.data();
    const char * query_end = query.data() + query.size();
    ParserQuery parser(query_end);
    String parser_error_message; /// Contains the text of the query from the error, so it is not shown.
    ASTPtr ast = tryParseQuery(
        parser, pos, query_end, parser_error_message, /* hilite = */ false, description, /* allow_multi_statements = */ false,
        /* max_query_size = */ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, /* skip_insignificant = */ true);
    if (!ast)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Syntax error ({}): the query is not a SELECT that the ClickHouse parser reads. "
            "The query is not shown, because it can come from a named collection",
            description);

    if (!ast || ast->getQueryKind() != IAST::QueryKind::Select)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "{}", error_message);

    return ast;
}

/// The number of times each name is an alias in the query.
void countAliases(const IAST & ast, UnorderedMapWithMemoryTracking<String, size_t> & aliases)
{
    if (const String alias = ast.tryGetAlias(); !alias.empty())
        ++aliases[alias];
    for (const auto & child : ast.children)
        countAliases(*child, aliases);
}

/// The number of times each name is written in the query: the parts of identifiers, the names of `WITH` elements and windows,
/// and separately the names of functions, which are case-insensitive. The names of functions made from operators are skipped.
void countNames(
    const IAST & ast, UnorderedMapWithMemoryTracking<String, size_t> & names, UnorderedMapWithMemoryTracking<String, size_t> & function_names)
{
    /// `dynamic_cast`, because `as` does not match `ASTTableIdentifier`.
    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&ast))
    {
        for (const auto & part : identifier->name_parts)
            ++names[part];
    }
    else if (const auto * with_element = ast.as<ASTWithElement>())
    {
        ++names[with_element->name];
    }
    else if (const auto * function = ast.as<ASTFunction>())
    {
        if (!function->isOperator())
            ++function_names[Poco::toLower(function->name)];
        if (!function->window_name.empty())
            ++names[function->window_name];
    }

    for (const auto & child : ast.children)
        countNames(*child, names, function_names);
}

/// Standard SQL keywords that SQL Server reserves, so it never reads them as an alias. Keywords that SQL Server does not reserve,
/// such as `LIMIT`, `OFFSET` or `PARTITION`, are not here: `FROM t LIMIT EXEC('...')` is a `SELECT` with a `LIMIT` for
/// ClickHouse, and a table with the alias `LIMIT` and another statement for SQL Server.
bool isKeywordReservedBySQLServer(std::string_view word)
{
    static constexpr std::string_view keywords[] = {
        "ALL", "AND", "ANY", "AS", "ASC", "BETWEEN", "BY", "CASE", "CROSS", "DESC", "DISTINCT", "ELSE", "END", "ESCAPE",
        "EXCEPT", "EXISTS", "FROM", "FULL", "GROUP", "HAVING", "IN", "INNER", "INTERSECT", "IS", "JOIN", "LEFT", "LIKE",
        "NOT", "NULL", "ON", "OR", "ORDER", "OUTER", "OVER", "RIGHT", "SELECT", "SOME", "THEN", "TOP", "UNION", "WHEN",
        "WHERE", "WITH"};
    for (const auto keyword : keywords)
        if (boost::iequals(word, keyword))
            return true;
    return false;
}

/// Whether the word is a ClickHouse keyword or a word of a keyword of several words, such as `BY` in `ORDER BY`. The parser reads a
/// word as a clause or an operator only with `ParserKeyword`, which takes a keyword from this list.
bool isWordOfClickHouseKeyword(std::string_view word)
{
    static const UnorderedSetWithMemoryTracking<String> words = []
    {
        UnorderedSetWithMemoryTracking<String> res;
        for (const auto & keyword : getAllKeyWords())
        {
            size_t begin = 0;
            while (begin < keyword.size())
            {
                size_t end = keyword.find(' ', begin);
                if (end == String::npos)
                    end = keyword.size();
                if (end > begin)
                    res.emplace(Poco::toUpper(keyword.substr(begin, end - begin)));
                begin = end + 1;
            }
        }
        return res;
    }();
    return words.contains(Poco::toUpper(String(word)));
}

/// The functions whose first argument is a unit written as a bare word, as in `DATEADD(day, 1, d)` or `EXTRACT(YEAR FROM d)`.
/// The parser reads the unit as a part of the function, so it is not a name of the query.
bool isFunctionWithUnitArgument(std::string_view name)
{
    static constexpr std::string_view functions[] = {
        "dateadd", "date_add", "timestampadd", "timestamp_add", "datesub", "date_sub", "timestampsub", "timestamp_sub",
        "datediff", "date_diff", "timestampdiff", "timestamp_diff", "datepart", "date_part", "extract"};
    for (const auto function : functions)
        if (boost::iequals(name, function))
            return true;
    return false;
}

bool hasSettings(const IAST & ast)
{
    if (ast.as<ASTSetQuery>())
        return true;
    for (const auto & child : ast.children)
        if (hasSettings(*child))
            return true;
    return false;
}

}

void checkDictionaryQueryIsSelect(const String & query, const String & description, const char * error_message)
{
    parseDictionaryQueryAsSelect(query, description, error_message);
}

void checkExternalDictionaryQueryIsSelect(const String & query, const String & source_description, const char * error_message)
{
    /// A query valid for the database can be rejected by the ClickHouse parser, so the errors say which check rejected it.
    const String description = source_description
        + " (checked as a ClickHouse SELECT query, see the server setting `dictionaries_external_source_queries_select_only`)";

    Lexer lexer(query.data(), query.data() + query.size());
    for (Token token = lexer.nextToken(); !token.isEnd() && !token.isError(); token = lexer.nextToken())
    {
        const std::string_view text(token.begin, token.size());
        const bool is_quoted = token.type == TokenType::StringLiteral || token.type == TokenType::QuotedIdentifier;
        const bool is_ascii_quoted = is_quoted && (text.starts_with('\'') || text.starts_with('"') || text.starts_with('`'));
        const char * kind = nullptr;
        if (token.type == TokenType::Comment)
            kind = "a comment";
        else if (token.type == TokenType::HereDoc)
            kind = "a heredoc";
        else if (is_quoted && !is_ascii_quoted)
            kind = "a typographic quote";
        else if (is_quoted && text.contains('\\'))
            kind = "a backslash in a quoted token";

        if (kind)
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} cannot contain comments, heredocs, typographic quotes or backslashes, because the database may read them differently: "
                "{} at position {}",
                description,
                kind,
                positionInQuery(query, token.begin));
    }

    ASTPtr ast = parseDictionaryQueryAsSelect(query, description, error_message);
    const auto * query_with_output = dynamic_cast<const ASTQueryWithOutput *>(ast.get());
    if (hasSettings(*ast) || (query_with_output && (query_with_output->out_file || query_with_output->format_ast)))
        throw Exception(ErrorCodes::INCORRECT_QUERY, "{}", error_message);
}

bool shouldCheckExternalDictionaryQueries(const ContextPtr & context, bool created_from_ddl)
{
    return created_from_ddl && context->getServerSettings()[ServerSetting::dictionaries_external_source_queries_select_only];
}

void checkExternalDictionaryQueryConditionPlaceholder(const String & query, const String & source_name)
{
    const String description = "Query for " + source_name + " dictionary";

    Lexer lexer(query.data(), query.data() + query.size());
    for (Token token = lexer.nextToken(); !token.isEnd() && !token.isError(); token = lexer.nextToken())
    {
        if ((token.type == TokenType::StringLiteral || token.type == TokenType::QuotedIdentifier)
            && std::string_view(token.begin, token.size()).contains(CONDITION_PLACEHOLDER_TO_REPLACE_VALUE))
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} cannot contain {} in a string literal or a quoted identifier, because it is replaced by a condition with quotes",
                description,
                CONDITION_PLACEHOLDER_TO_REPLACE_VALUE);
    }
}

void checkExternalDictionaryLoadQueryIsSelect(const String & load_all_query, const String & source_name)
{
    checkExternalDictionaryQueryIsSelect(
        load_all_query, "Query for " + source_name + " dictionary", "Only SELECT query can be used as a dictionary source");
}

void checkExternalDictionaryODBCQueryIsUnambiguous(const String & query, const String & source_description)
{
    const String description = source_description
        + " (checked as a ClickHouse SELECT query, see the server setting `dictionaries_external_source_queries_select_only`)";

    /// The significant tokens. A bare word followed by `(` is the name of a function for ClickHouse.
    VectorWithMemoryTracking<Token> tokens;
    Lexer lexer(query.data(), query.data() + query.size());
    for (Token token = lexer.nextToken(); !token.isEnd() && !token.isError(); token = lexer.nextToken())
    {
        if (token.type == TokenType::OpeningSquareBracket || token.type == TokenType::ClosingSquareBracket)
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} cannot contain square brackets, because the database may read them as quoted identifiers: at position {}",
                description,
                positionInQuery(query, token.begin));

        if (token.type == TokenType::OpeningCurlyBrace || token.type == TokenType::ClosingCurlyBrace)
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} cannot contain curly braces, because the ODBC driver may read them as an escape sequence: at position {}",
                description,
                positionInQuery(query, token.begin));

        /// ClickHouse reads Unicode spaces, such as U+00A0, as whitespace, and the database may read them as a part of a word.
        if (token.type == TokenType::Whitespace
            && std::ranges::any_of(std::string_view(token.begin, token.size()), [](char c) { return static_cast<unsigned char>(c) >= 0x80; }))
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} cannot contain whitespace other than ASCII, because the database may read it differently: at position {}",
                description,
                positionInQuery(query, token.begin));

        if (token.isSignificant())
            tokens.push_back(token);
    }

    /// The names written after `AS`, how many times each. Both ClickHouse and the database read a word after `AS` as a name:
    /// an alias, or a type in `CAST(x AS T)`.
    UnorderedMapWithMemoryTracking<String, size_t> names_written_after_as;
    /// The other bare words and quoted identifiers, how many times each, separately for the names of functions.
    UnorderedMapWithMemoryTracking<String, size_t> written_words;
    UnorderedMapWithMemoryTracking<String, size_t> written_function_names;
    /// The words written as a unit, such as `day` in `DATEADD(day, 1, d)`, how many times each. They are counted in `written_words` too.
    UnorderedMapWithMemoryTracking<String, size_t> written_units;
    for (size_t i = 0; i < tokens.size(); ++i)
    {
        const Token & token = tokens[i];
        if (token.type != TokenType::BareWord && token.type != TokenType::QuotedIdentifier)
            continue;

        std::string_view text(token.begin, token.size());
        if (token.type == TokenType::QuotedIdentifier)
        {
            if (text.size() < 2)
                continue;
            text = text.substr(1, text.size() - 2);
        }

        const bool after_as = i > 0 && tokens[i - 1].type == TokenType::BareWord
            && boost::iequals(std::string_view(tokens[i - 1].begin, tokens[i - 1].size()), "AS");
        const bool function_name = token.type == TokenType::BareWord && i + 1 < tokens.size()
            && tokens[i + 1].type == TokenType::OpeningRoundBracket;
        /// A unit, such as `day` in `DATEADD(day, 1, d)`: the first argument of such a function, followed by `,` or `FROM`.
        /// Both ClickHouse and the database read it as an argument, which is never an alias, because no expression is before it.
        const bool unit = token.type == TokenType::BareWord && i >= 2
            && tokens[i - 1].type == TokenType::OpeningRoundBracket && tokens[i - 2].type == TokenType::BareWord
            && isFunctionWithUnitArgument(std::string_view(tokens[i - 2].begin, tokens[i - 2].size())) && i + 1 < tokens.size()
            && (tokens[i + 1].type == TokenType::Comma
                || (tokens[i + 1].type == TokenType::BareWord
                    && boost::iequals(std::string_view(tokens[i + 1].begin, tokens[i + 1].size()), "FROM")));

        if (after_as)
            ++names_written_after_as[String(text)];
        else if (function_name)
            ++written_function_names[Poco::toLower(String(text))];
        else
        {
            ++written_words[String(text)];
            if (unit)
                ++written_units[String(text)];
        }
    }

    const ASTPtr ast = parseDictionaryQueryAsSelect(query, description, "Only SELECT query can be used as a dictionary source");

    /// ClickHouse reads a word after an expression as its alias, and SQL Server reads it as an alias and the rest as another
    /// statement. So every alias must be written after `AS`. It is a best effort, counted on the tokens: `AS` in
    /// `CAST(x AS T)` counts too. The alias is not shown, because the query can come from a named collection.
    UnorderedMapWithMemoryTracking<String, size_t> aliases;
    countAliases(*ast, aliases);
    for (const auto & [alias, count] : aliases)
    {
        const auto it = names_written_after_as.find(alias);
        if (it == names_written_after_as.end() || it->second < count)
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} must write every alias with AS, because the database may read an alias without AS as another statement",
                description);
    }

    /// A word that ClickHouse reads as a keyword can be an alias for SQL Server, which then reads the rest as another statement:
    /// `FROM t QUALIFY EXEC('...')`, `SELECT 1 AS id, 2 DIV EXEC('...')`. So the words that are not names of the query must
    /// be keywords reserved by SQL Server, which it never reads as an alias. The names of the query are counted with how
    /// many times each is written, so a column named as a keyword does not hide the keyword. The names of functions made
    /// from operators are not counted: `ilike` in `x ilike y` is the name of the function and a keyword. A word before `(` that is
    /// not a ClickHouse keyword is the name of a function for ClickHouse, even if the parser renames the function, such as `TRIM`
    /// to `trimBoth`, so it is not an alias for the database either. A word written only as a unit is accepted if it is not a name:
    /// the parser reads a unit as a part of the function, but reads a word that is not a unit as an identifier, which would
    /// otherwise hide the same word written as a keyword elsewhere, as in `DATEDIFF(QUALIFY, x, x) ... QUALIFY EXEC('...')`.
    UnorderedMapWithMemoryTracking<String, size_t> names;
    UnorderedMapWithMemoryTracking<String, size_t> function_names;
    countNames(*ast, names, function_names);

    const auto check_words = [&](const UnorderedMapWithMemoryTracking<String, size_t> & words,
                                 const UnorderedMapWithMemoryTracking<String, size_t> & query_names,
                                 bool are_function_names)
    {
        for (const auto & [word, count] : words)
        {
            const auto it = query_names.find(word);
            if (it != query_names.end() && it->second >= count)
                continue;
            if (are_function_names && !isWordOfClickHouseKeyword(word))
                continue;
            if (!are_function_names && it == query_names.end())
            {
                const auto unit_it = written_units.find(word);
                if (unit_it != written_units.end() && unit_it->second == count)
                    continue;
            }
            if (!isKeywordReservedBySQLServer(word))
                throw Exception(
                    ErrorCodes::INCORRECT_QUERY,
                    "{} can contain only standard SQL keywords that SQL Server reserves, because the database may read another keyword "
                    "as an alias and the rest as another statement",
                    description);
        }
    };
    check_words(written_words, names, /* are_function_names = */ false);
    check_words(written_function_names, function_names, /* are_function_names = */ true);
}

/// For simple key

Block blockForIds(
    const DictionaryStructure & dict_struct,
    const VectorWithMemoryTracking<UInt64> & ids)
{
    auto column = ColumnUInt64::create(ids.size());
    memcpy(column->getData().data(), ids.data(), ids.size() * sizeof(ids.front()));

    Block block{{std::move(column), std::make_shared<DataTypeUInt64>(), (*dict_struct.id).name}};

    return block;
}

/// For composite key

Block blockForKeys(
    const DictionaryStructure & dict_struct,
    const Columns & key_columns,
    const VectorWithMemoryTracking<size_t> & requested_rows)
{
    Block block;

    for (size_t i = 0, size = key_columns.size(); i < size; ++i)
    {
        const ColumnPtr & source_column = key_columns[i];
        size_t column_rows_size = source_column->size();

        PaddedPODArray<UInt8> filter(column_rows_size, false);

        for (size_t idx : requested_rows)
            filter[idx] = true;

        auto filtered_column = source_column->filter(filter, requested_rows.size());

        block.insert({filtered_column, (*dict_struct.key)[i].type, (*dict_struct.key)[i].name});
    }

    return block;
}


SettingsChanges readSettingsFromDictionaryConfig(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    if (!config.has(config_prefix + ".settings"))
        return {};

    const auto prefix = config_prefix + ".settings";

    Poco::Util::AbstractConfiguration::Keys config_keys;
    config.keys(prefix, config_keys);

    SettingsChanges changes;

    for (const std::string & key : config_keys)
    {
        const auto value = config.getString(prefix + "." + key);
        changes.emplace_back(key, value);
    }

    return changes;
}


ContextMutablePtr copyContextAndApplySettingsFromDictionaryConfig(
    const ContextPtr & context, const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    auto context_copy = Context::createCopy(context);
    auto changes = readSettingsFromDictionaryConfig(config, config_prefix);
    context_copy->applySettingsChanges(changes);
    return context_copy;
}

static Block transformHeader(Block header, Block block_to_add)
{
    for (Int64 i = static_cast<Int64>(block_to_add.columns() - 1); i >= 0; --i)
        header.insert(0, block_to_add.getByPosition(i).cloneEmpty());

    return header;
}

TransformWithAdditionalColumns::TransformWithAdditionalColumns(
    SharedHeader block_to_add_, SharedHeader header)
    : ISimpleTransform(header, std::make_shared<const Block>(transformHeader(*header, *block_to_add_)), true)
    , block_to_add(std::move(block_to_add_))
{
}

void TransformWithAdditionalColumns::transform(Chunk & chunk)
{
    if (chunk)
    {
        auto num_rows = chunk.getNumRows();
        auto columns = chunk.detachColumns();

        auto cut_block = block_to_add->cloneWithCutColumns(current_range_index, num_rows);

        if (cut_block.rows() != num_rows)
            throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
                "Number of rows in block to add after cut must equal to number of rows in block from inner stream");

        for (Int64 i = static_cast<Int64>(cut_block.columns() - 1); i >= 0; --i)
            columns.insert(columns.begin(), cut_block.getByPosition(i).column);

        current_range_index += num_rows;
        chunk.setColumns(std::move(columns), num_rows);
    }
}

String TransformWithAdditionalColumns::getName() const
{
    return "TransformWithAdditionalColumns";
}

}
