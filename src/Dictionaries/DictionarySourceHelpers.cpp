#include <Dictionaries/DictionarySourceHelpers.h>
#include <Columns/ColumnsNumber.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Interpreters/Context.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/Defines.h>
#include <Databases/removeWhereConditionPlaceholder.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserDataType.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Poco/String.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/SettingsChanges.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/filesystemHelpers.h>

#include <Common/StringUtils.h>

#include <algorithm>

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsBool dictionaries_external_source_queries_select_only;
}

namespace ErrorCodes
{
    extern const int PATH_ACCESS_DENIED;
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

/// The number of times each name is an alias in the query. A node that the parser puts in several places, such as the operand
/// of `BETWEEN` in both of its comparisons, is written once in the query, so it is counted once.
/// `@@name` is parsed as `globalVariable('name')` with the alias `@@name`, which is not written in the query. Inside an
/// expression, such as `CAST(@@VERSION AS VARCHAR(100))`, nothing replaces that alias.
bool isAliasOfGlobalVariable(const IAST & ast, const String & alias)
{
    const auto * function = ast.as<ASTFunction>();
    if (!function || function->name != "globalVariable" || !function->arguments || function->arguments->children.size() != 1)
        return false;
    const auto * name = function->arguments->children[0]->as<ASTLiteral>();
    return name && name->value.getType() == Field::Types::String && alias == "@@" + name->value.safeGet<String>();
}

void countAliases(const IAST & ast, UnorderedMapWithMemoryTracking<String, size_t> & aliases, UnorderedSetWithMemoryTracking<const IAST *> & visited)
{
    if (!visited.insert(&ast).second)
        return;
    if (const String alias = ast.tryGetAlias(); !alias.empty() && !isAliasOfGlobalVariable(ast, alias))
        ++aliases[alias];
    for (const auto & child : ast.children)
        countAliases(*child, aliases, visited);
}

/// The number of tokens from `begin` that continue a type name of several words whose first word is `tokens[begin - 1]`,
/// as `ParserDataType` reads them: `DOUBLE PRECISION`, `CHAR VARYING`, `NATIONAL CHARACTER VARYING`, `BINARY LARGE OBJECT`,
/// `INT(11) UNSIGNED`. None of these words starts a statement.
size_t continuationOfTypeName(const VectorWithMemoryTracking<Token> & tokens, size_t begin)
{
    const auto is_word = [&](size_t i, std::string_view word)
    {
        return i < tokens.size() && tokens[i].type == TokenType::BareWord
            && equalsCaseInsensitive(std::string_view(tokens[i].begin, tokens[i].size()), word);
    };
    /// `VARYING` or `LARGE OBJECT` at `i`: the number of its tokens.
    const auto varying_or_large_object = [&](size_t i) -> size_t
    {
        if (is_word(i, "VARYING"))
            return 1;
        if (is_word(i, "LARGE") && is_word(i + 1, "OBJECT"))
            return 2;
        return 0;
    };

    if (begin == 0)
        return 0;
    const size_t first = begin - 1;
    if (is_word(first, "NATIONAL"))
    {
        if (is_word(begin, "CHAR") || is_word(begin, "CHARACTER"))
            return 1 + varying_or_large_object(begin + 1);
        return 0;
    }
    if (is_word(first, "BINARY") || is_word(first, "CHAR") || is_word(first, "CHARACTER") || is_word(first, "NCHAR"))
        return varying_or_large_object(begin);
    if (is_word(first, "DOUBLE"))
        return is_word(begin, "PRECISION") ? 1 : 0;
    if (tokens[first].type == TokenType::BareWord && isIntegerTypeName(Poco::toUpper(String(tokens[first].begin, tokens[first].size()))))
    {
        size_t i = begin;
        /// The display width of MySQL: `INT(11) UNSIGNED`.
        if (i + 2 < tokens.size() && tokens[i].type == TokenType::OpeningRoundBracket && tokens[i + 1].type == TokenType::Number
            && tokens[i + 2].type == TokenType::ClosingRoundBracket)
            i += 3;
        if (is_word(i, "SIGNED") || is_word(i, "UNSIGNED"))
            return i + 1 - begin;
        return 0;
    }
    return 0;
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
        if (equalsCaseInsensitive(word, keyword))
            return true;
    return false;
}

bool isWordAS(const Token & token)
{
    return token.type == TokenType::BareWord && equalsCaseInsensitive(std::string_view(token.begin, token.size()), "AS");
}

/// Whether SQL Server can read a bare word after the token as an alias: the token ends an expression, a table or an item of
/// `ORDER BY`. A bare word that SQL Server does not reserve is a name for it, so it ends an expression too.
bool endsExpression(const Token & token)
{
    switch (token.type)
    {
        case TokenType::Number:
        case TokenType::StringLiteral:
        case TokenType::QuotedIdentifier:
        case TokenType::ClosingRoundBracket:
            return true;
        case TokenType::BareWord:
        {
            const std::string_view word(token.begin, token.size());
            return !isKeywordReservedBySQLServer(word) || equalsCaseInsensitive(word, "NULL") || equalsCaseInsensitive(word, "END")
                || equalsCaseInsensitive(word, "ASC") || equalsCaseInsensitive(word, "DESC");
        }
        default:
            return false;
    }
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

    /// The significant tokens.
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
    for (size_t i = 1; i < tokens.size(); ++i)
    {
        if ((tokens[i].type == TokenType::BareWord || tokens[i].type == TokenType::QuotedIdentifier) && isWordAS(tokens[i - 1]))
        {
            String name;
            if (tokens[i].type == TokenType::QuotedIdentifier)
            {
                /// Decoded as `ParserIdentifier` does, so that `"a""b"` is the alias `a"b`. Typographic quotes are rejected before.
                ReadBufferFromMemory buf(tokens[i].begin, tokens[i].size());
                if (*tokens[i].begin == '`')
                    readBackQuotedStringWithSQLStyle(name, buf);
                else
                    readDoubleQuotedStringWithSQLStyle(name, buf);
            }
            else
                name.assign(tokens[i].begin, tokens[i].size());
            ++names_written_after_as[name];
        }
    }

    const ASTPtr ast = parseDictionaryQueryAsSelect(query, description, "Only SELECT query can be used as a dictionary source");

    /// ClickHouse reads a word after an expression as its alias, and SQL Server reads it as an alias and the rest as another
    /// statement. So every alias must be written after `AS`. It is a best effort, counted on the tokens: `AS` in
    /// `CAST(x AS T)` counts too. The alias is not shown, because the query can come from a named collection.
    UnorderedMapWithMemoryTracking<String, size_t> aliases;
    UnorderedSetWithMemoryTracking<const IAST *> visited;
    countAliases(*ast, aliases, visited);
    for (const auto & [alias, count] : aliases)
    {
        const auto it = names_written_after_as.find(alias);
        if (it == names_written_after_as.end() || it->second < count)
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} must write every alias with AS, because the database may read an alias without AS as another statement",
                description);
    }

    /// SQL Server reads a bare word right after an expression or a table as its alias, and the rest as another statement,
    /// unless it reserves the word: `FROM t QUALIFY EXEC('...')`, `SELECT 1 AS id, 2 DIV EXEC('...')`. ClickHouse can read
    /// such a word as a keyword. So a bare word there must be a keyword that SQL Server reserves (`AS` is one of them).
    /// It is decided on the tokens only, so the parser cannot hide a keyword behind a name it reads elsewhere.
    /// The number in `TOP n` or `TOP (n)` is not an expression after which SQL Server reads an alias: `SELECT TOP 1 x`.
    /// The later words of a type name after `AS` or `::`, as in `CAST(x AS DOUBLE PRECISION)` or `x::DOUBLE PRECISION`, are a
    /// part of the type: the query is parsed by ClickHouse above, and none of these words starts a statement. The word after
    /// the type is checked.
    const auto is_word = [&](size_t i, std::string_view word)
    { return tokens[i].type == TokenType::BareWord && equalsCaseInsensitive(std::string_view(tokens[i].begin, tokens[i].size()), word); };
    const auto ends_top = [&](size_t i)
    {
        return (i >= 1 && tokens[i].type == TokenType::Number && is_word(i - 1, "TOP"))
            || (i >= 3 && tokens[i].type == TokenType::ClosingRoundBracket && tokens[i - 1].type == TokenType::Number
                && tokens[i - 2].type == TokenType::OpeningRoundBracket && is_word(i - 3, "TOP"));
    };
    for (size_t i = 1; i < tokens.size(); ++i)
    {
        if (i >= 2 && (isWordAS(tokens[i - 2]) || tokens[i - 2].type == TokenType::DoubleColon))
        {
            /// `tokens[i - 1]` is the first word of a type or an alias, skip the words that continue a type.
            if (const size_t continuation = continuationOfTypeName(tokens, i))
            {
                i += continuation - 1;
                continue;
            }
        }
        if (tokens[i].type == TokenType::BareWord && endsExpression(tokens[i - 1]) && !ends_top(i - 1)
            && !isKeywordReservedBySQLServer(std::string_view(tokens[i].begin, tokens[i].size())))
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "{} can contain only standard SQL keywords that SQL Server reserves after an expression, because the database "
                "may read another word there as an alias and the rest as another statement",
                description);
    }
}

/// For simple key

Block blockForIds(
    const DictionaryStructure & dict_struct,
    const VectorWithMemoryTracking<UInt64> & ids)
{
    auto column = ColumnUInt64::create(ids.size());
    memcpy(column->getData().data(), ids.data(), ids.size() * sizeof(ids.front()));

    Block block{{std::move(column), make_intrusive<DataTypeUInt64>(), (*dict_struct.id).name}};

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

void checkDictionarySourcePathIsInsideUserFiles(const String & path, const String & user_files_path)
{
    std::error_code ec;
    const bool is_inside = fileOrSymlinkPathStartsWithResolvingDotDot(path, user_files_path, ec);
    if (ec)
        throw Exception(ErrorCodes::PATH_ACCESS_DENIED, "Cannot check whether file {} is inside {}: {}",
            path, user_files_path, ec.message());

    if (!is_inside)
        throw Exception(ErrorCodes::PATH_ACCESS_DENIED, "File {} is not inside {}", path, user_files_path);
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
