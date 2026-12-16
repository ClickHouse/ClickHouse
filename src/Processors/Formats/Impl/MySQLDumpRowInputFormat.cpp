#include <Processors/Formats/Impl/MySQLDumpRowInputFormat.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Common/assert_cast.h>
#include <Core/Names.h>
#include <Processors/Formats/Impl/ValuesBlockInputFormat.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/PeekableReadBuffer.h>
#include <DataTypes/Serializations/SerializationFixedString.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Formats/FormatFactory.h>
#include <Formats/EscapingRuleUtils.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Parsers/MySQL/ASTCreateQuery.h>
#include <Parsers/MySQL/ASTCreateDefines.h>
#include <Parsers/MySQL/ASTDeclareColumn.h>
#include <Parsers/MySQL/ASTDeclareOption.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTDropQuery.h>
#include <Storages/IStorage.h>

#include <Common/isValidUTF8.h>
#include <Poco/String.h>
#include <Poco/UTF8String.h>
#include <boost/algorithm/string.hpp>
#include <span>
#include <base/find_symbols.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int EMPTY_DATA_PASSED;
    extern const int UNKNOWN_TYPE;
    extern const int CANNOT_PARSE_QUOTED_STRING;
}

namespace
{
    enum MySQLQueryType
    {
        NONE,
        INSERT,
        CREATE,
    };
}

MySQLDumpRowInputFormat::MySQLDumpRowInputFormat(ReadBuffer & in_, SharedHeader header_, Params params_, const FormatSettings & format_settings_)
    : IRowInputFormat(header_, in_, params_)
    , table_name(format_settings_.mysql_dump.table_name)
    , types(header_->getDataTypes())
    , format_settings(format_settings_)
{
    column_indexes_by_names = getNamesToIndexesMap(getPort().getHeader());

    string_column_sizes.reserve(types.size());
    for (const auto & type : types)
    {
        const DataTypePtr nested_type = removeLowCardinalityAndNullable(type);
        if (isString(nested_type))
            string_column_sizes.emplace_back(0);
        else if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(nested_type.get()))
            string_column_sizes.emplace_back(fixed_string_type->getN());
        else
            string_column_sizes.emplace_back(std::nullopt);
    }
}


static String readTableName(ReadBuffer & in)
{
    skipWhitespaceIfAny(in);
    if (in.eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF while parsing MySQLDump format: expected table name");

    String table_name;
    if (*in.position() == '`')
        readBackQuotedStringWithSQLStyle(table_name, in);
    else if (*in.position() == '"')
        readDoubleQuotedStringWithSQLStyle(table_name, in);
    else
        readStringUntilWhitespace(table_name, in);
    return table_name;
}


/// Skip all data until '*/' and all data after it until '\n'. The data before '*/' is appended to `text` if it is set.
static void skipMultilineComment(ReadBuffer & in, String * text = nullptr)
{
    while (!in.eof())
    {
        auto * pos = find_first_symbols<'*'>(in.position(), in.buffer().end());
        if (text)
            text->append(in.position(), pos);
        in.position() = pos;
        if (pos == in.buffer().end())
            continue;

        ++in.position();
        if (in.eof())
            break;

        if (*in.position() == '/')
        {
            ++in.position();
            break;
        }
        if (text)
            text->push_back('*');
    }

    skipToNextLineOrEOF(in);
}

/// Read all data until ';' into a string.
/// Skip all quoted strings because they can contain symbol ';'.
static String readUntilEndOfQuery(ReadBuffer & in)
{
    String result;

    while (!in.eof())
    {
        auto * pos = find_first_symbols<'\'', '"', '`', ';'>(in.position(), in.buffer().end());
        result.append(in.position(), pos - in.position());
        in.position() = pos;
        if (pos == in.buffer().end())
            continue;

        result.push_back(*in.position());

        if (*in.position() == ';')
        {
            ++in.position();
            break;
        }

        if (*in.position() == '\'')
        {
            readQuotedStringInto<false>(result, in);
            result.push_back('\'');
        }
        else if (*in.position() == '"')
        {
            readDoubleQuotedStringInto<false>(result, in);
            result.push_back('"');
        }
        else
        {
            readBackQuotedStringInto<false>(result, in);
            result.push_back('`');
        }
    }

    skipWhitespaceIfAny(in);
    return result;
}

static void skipQuery(ReadBuffer & in)
{
    readUntilEndOfQuery(in);
}

namespace
{

/// A token of a `SET` statement. Words and strings are in lower case.
struct SetToken
{
    enum Kind : uint8_t
    {
        Word,
        Quoted,
        Symbol,
    };

    Kind kind;
    String text;

    bool isWord(std::string_view word) const { return kind == Word && text == word; }
    bool isSymbol(char symbol) const { return kind == Symbol && text.size() == 1 && text[0] == symbol; }
};

using SetTokens = VectorWithMemoryTracking<SetToken>;

bool isSetWordChar(char c)
{
    return isWordCharASCII(c) || c == '$' || static_cast<UInt8>(c) >= 0x80;
}

/// Splits the text of a `SET` statement after `SET` into tokens. Comments are skipped, and the text of a versioned comment is read.
SetTokens tokenizeSetStatement(std::string_view text)
{
    SetTokens tokens;
    size_t pos = 0;
    while (pos < text.size())
    {
        const char c = text[pos];
        const std::string_view rest = text.substr(pos);
        if (isWhitespaceASCII(c))
            ++pos;
        else if (rest.starts_with("/*!"))
        {
            pos += 3;
            while (pos < text.size() && isNumericASCII(text[pos]))
                ++pos;
        }
        else if (rest.starts_with("*/"))
            pos += 2;
        else if (rest.starts_with("/*"))
        {
            const size_t comment_end = text.find("*/", pos + 2);
            pos = comment_end == std::string_view::npos ? text.size() : comment_end + 2;
        }
        else if (c == '#' || (rest.starts_with("--") && (rest.size() == 2 || isWhitespaceASCII(rest[2]))))
            pos = std::min(text.size(), text.find('\n', pos));
        else if (c == '\'' || c == '"' || c == '`')
        {
            String value;
            for (++pos; pos < text.size() && text[pos] != c; ++pos)
            {
                if (text[pos] == '\\' && c != '`' && pos + 1 < text.size())
                    ++pos;
                value.push_back(toLowerASCII(text[pos]));
            }
            ++pos;
            tokens.push_back({c == '`' ? SetToken::Word : SetToken::Quoted, std::move(value)});
        }
        else if (isSetWordChar(c))
        {
            String word;
            for (; pos < text.size() && isSetWordChar(text[pos]); ++pos)
                word.push_back(toLowerASCII(text[pos]));
            tokens.push_back({SetToken::Word, std::move(word)});
        }
        else
        {
            /// `:=` is the same as `=`.
            const bool is_assignment = rest.starts_with(":=");
            tokens.push_back({SetToken::Symbol, String(1, is_assignment ? '=' : c)});
            pos += is_assignment ? 2 : 1;
        }
    }
    return tokens;
}

std::optional<MySQLDumpCharset> getCharsetByName(std::string_view name)
{
    if (name == "sjis" || name == "cp932")
        return MySQLDumpCharset::SJIS;
    if (name == "big5")
        return MySQLDumpCharset::Big5;
    if (name == "gbk" || name == "gb18030")
        return MySQLDumpCharset::GBK;

    /// The other character sets that MySQL accepts for `character_set_client`.
    static constexpr std::string_view other_charsets[] = {
        "armscii8", "ascii", "binary", "cp1250", "cp1251", "cp1256", "cp1257", "cp850", "cp852", "cp866", "dec8",
        "eucjpms", "euckr", "gb2312", "geostd8", "greek", "hebrew", "hp8", "keybcs2", "koi8r", "koi8u", "latin1",
        "latin2", "latin5", "latin7", "macce", "macroman", "swe7", "tis620", "ujis", "utf8", "utf8mb3", "utf8mb4"};
    if (std::ranges::find(other_charsets, name) != std::end(other_charsets))
        return MySQLDumpCharset::Other;
    return {};
}

/// The value of a `SET` assignment, e.g. `'sjis'`, `@saved_cs_client` or `@@session.sql_mode`.
MySQLDumpSessionState resolveSetValue(std::span<const SetToken> value, const MySQLDumpSession & session)
{
    if (value.size() == 1 && value[0].kind != SetToken::Symbol && !value[0].isWord("default"))
    {
        const auto & text = value[0].text;
        std::optional<bool> backslash_escapes;
        if (text.empty() || !std::ranges::all_of(text, isNumericASCII))
            backslash_escapes = !text.contains("no_backslash_escapes");
        return {getCharsetByName(text), backslash_escapes};
    }

    if (value.size() == 2 && value[0].isSymbol('@') && value[1].kind != SetToken::Symbol)
    {
        auto it = session.variables.find(value[1].text);
        if (it != session.variables.end())
            return it->second;
    }

    if (value.size() >= 3 && value[0].isSymbol('@') && value[1].isSymbol('@'))
    {
        size_t name = 2;
        if (value.size() == 5 && (value[2].isWord("session") || value[2].isWord("local")) && value[3].isSymbol('.'))
            name = 4;
        if (value.size() == name + 1 && value[name].isWord("character_set_client"))
            return {session.state.charset, {}};
        if (value.size() == name + 1 && value[name].isWord("sql_mode"))
            return {{}, session.state.backslash_escapes};
    }

    return {{}, {}};
}

/// Apply the assignments of a `SET` statement to `character_set_client`, `sql_mode` and user variables. MySQL runs none of them
/// if one does not parse, and so the values that such a statement can change become unknown.
void applySetStatement(std::string_view text, MySQLDumpSession & session)
{
    const SetTokens tokens = tokenizeSetStatement(text);
    size_t end = tokens.size();
    if (end && tokens[end - 1].isSymbol(';'))
        --end;

    enum class Target : uint8_t
    {
        None,
        Charset,
        SQLMode,
        Variable,
    };

    struct Assignment
    {
        Target target;
        String variable;
        MySQLDumpSessionState value;
    };

    VectorWithMemoryTracking<Assignment> assignments;
    auto is_word = [&](size_t i, std::string_view word) { return i < end && tokens[i].isWord(word); };
    auto is_symbol = [&](size_t i, char symbol) { return i < end && tokens[i].isSymbol(symbol); };
    auto read_value = [&](size_t & pos)
    {
        const size_t begin = pos;
        for (size_t depth = 0; pos < end && (depth > 0 || !tokens[pos].isSymbol(',')); ++pos)
        {
            if (tokens[pos].isSymbol('('))
                ++depth;
            else if (tokens[pos].isSymbol(')') && depth > 0)
                --depth;
        }
        return std::span<const SetToken>(tokens.data() + begin, pos - begin);
    };

    bool parsed = true;
    bool global = false;
    for (size_t pos = 0; parsed;)
    {
        /// A modifier holds for the next assignments of the statement.
        if (is_word(pos, "session") || is_word(pos, "local"))
        {
            global = false;
            ++pos;
        }
        else if (is_word(pos, "global") || is_word(pos, "persist") || is_word(pos, "persist_only"))
        {
            global = true;
            ++pos;
        }

        Assignment assignment{Target::None, {}, {}};
        if (is_word(pos, "names") || is_word(pos, "charset") || (is_word(pos, "character") && is_word(pos + 1, "set")))
        {
            pos += is_word(pos, "character") ? 2 : 1;
            auto value = read_value(pos);
            if (value.size() == 3 && value[1].isWord("collate"))
                value = value.first(1);
            assignment = {Target::Charset, {}, resolveSetValue(value, session)};
            parsed = !value.empty();
        }
        else
        {
            bool is_global = global;
            bool is_user_variable = false;
            if (is_symbol(pos, '@') && is_symbol(pos + 1, '@'))
            {
                pos += 2;
                if (is_symbol(pos + 1, '.'))
                {
                    is_global = !is_word(pos, "session") && !is_word(pos, "local");
                    pos += 2;
                }
            }
            else if (is_symbol(pos, '@'))
            {
                ++pos;
                is_user_variable = true;
            }

            if (pos >= end || tokens[pos].kind == SetToken::Symbol || !is_symbol(pos + 1, '='))
            {
                parsed = false;
                break;
            }
            const String & name = tokens[pos].text;
            pos += 2;
            auto value = read_value(pos);
            if (is_user_variable)
                assignment = {Target::Variable, name, resolveSetValue(value, session)};
            else if (!is_global && name == "character_set_client")
                assignment = {Target::Charset, {}, resolveSetValue(value, session)};
            else if (!is_global && name == "sql_mode")
                assignment = {Target::SQLMode, {}, resolveSetValue(value, session)};
            parsed = !value.empty();
        }

        assignments.push_back(std::move(assignment));
        if (pos == end)
            break;
        parsed = parsed && is_symbol(pos++, ',');
    }

    if (!parsed)
    {
        for (size_t i = 0; i < tokens.size(); ++i)
        {
            const auto & token = tokens[i];
            if (token.isWord("names") || token.isWord("charset") || token.isWord("character") || token.isWord("character_set_client"))
                session.state.charset.reset();
            else if (token.isWord("sql_mode"))
                session.state.backslash_escapes.reset();
            else if (token.isSymbol('@') && i + 1 < tokens.size() && tokens[i + 1].kind != SetToken::Symbol && (i == 0 || !tokens[i - 1].isSymbol('@')))
                session.variables.erase(tokens[i + 1].text);
        }
        return;
    }

    for (const auto & assignment : assignments)
    {
        if (assignment.target == Target::Charset)
            session.state.charset = assignment.value.charset;
        else if (assignment.target == Target::SQLMode)
            session.state.backslash_escapes = assignment.value.backslash_escapes;
        else if (assignment.target == Target::Variable)
        {
            static constexpr size_t max_variables = 1024;
            if (!assignment.value.charset && !assignment.value.backslash_escapes)
                session.variables.erase(assignment.variable);
            else if (session.variables.size() < max_variables || session.variables.contains(assignment.variable))
                session.variables[assignment.variable] = assignment.value;
        }
    }
}

}

static bool skipUntilRowStartedWithOneOfKeywords(
    const UnorderedSetWithMemoryTracking<String> & keywords, ReadBuffer & in, String * keyword_out = nullptr, MySQLDumpSession * session = nullptr)
{
    while (true)
    {
        skipWhitespaceIfAny(in);

        if (in.eof())
            return false;

        if (checkString("/*", in))
        {
            /// MySQL runs the statement in a versioned comment, e.g. `/*!40101 SET NAMES utf8mb4 */`.
            if (session && checkChar('!', in))
            {
                while (!in.eof() && isNumericASCII(*in.position()))
                    ++in.position();
                skipWhitespaceIfAny(in);
                if (checkStringCaseInsensitive("set", in) && (in.eof() || !isSetWordChar(*in.position())))
                {
                    String statement;
                    skipMultilineComment(in, &statement);
                    applySetStatement(statement, *session);
                    continue;
                }
            }
            skipMultilineComment(in);
        }
        else if (checkString("--", in))
            skipToNextLineOrEOF(in);
        else
        {
            String keyword;
            readStringUntilWhitespace(keyword, in);
            boost::to_lower(keyword);
            if (keywords.contains(keyword))
            {
                if (keyword_out)
                    *keyword_out = keyword;

                /// Note that position in the buffer is located after keyword.
                return true;
            }
            if (session && keyword == "set")
                applySetStatement(readUntilEndOfQuery(in), *session);
            else
                skipQuery(in);
        }
    }
}

static NamesAndTypesList getColumnsList(const ASTExpressionList * columns_definition, NameSet * bit_columns = nullptr)
{
    NamesAndTypesList columns_name_and_type;
    for (const auto & declare_column_ast : columns_definition->children)
    {
        const auto & declare_column = declare_column_ast->as<MySQLParser::ASTDeclareColumn>();

        if (!declare_column || !declare_column->data_type)
            throw Exception(ErrorCodes::UNKNOWN_TYPE, "Missing type in definition of column.");

        bool is_nullable = true;
        bool is_unsigned = false;
        if (declare_column->column_options)
        {
            if (const auto * options = declare_column->column_options->as<MySQLParser::ASTDeclareOptions>())
            {
                if (options->changes.contains("is_null"))
                    is_nullable = options->changes.at("is_null")->as<ASTLiteral>()->value.safeGet<UInt64>();

                if (options->changes.contains("is_unsigned"))
                    is_unsigned = options->changes.at("is_unsigned")->as<ASTLiteral>()->value.safeGet<UInt64>();
            }
        }

        ASTPtr data_type = declare_column->data_type;
        auto * data_type_node = data_type->as<ASTDataType>();

        if (data_type_node)
        {
            String type_name_upper = Poco::toUpper(data_type_node->name);

            if (bit_columns && type_name_upper == "BIT")
                bit_columns->insert(declare_column->name);

            if (is_unsigned)
            {
                /// For example(in MySQL): CREATE TABLE test(column_name INT NOT NULL ... UNSIGNED)
                if (type_name_upper.contains("INT") && !endsWith(type_name_upper, "SIGNED")
                    && !endsWith(type_name_upper, "UNSIGNED"))
                    data_type_node->name = type_name_upper + " UNSIGNED";
            }

            /// A dump writes `SET` values as strings of comma-separated members, e.g. 'a,b'. `SET` is also a ClickHouse
            /// alias of `UInt64`, so name the type explicitly, as the `mysql` table engine reads it.
            if (type_name_upper == "SET")
            {
                data_type_node->name = "String";
                data_type_node->resetArguments();
            }

            /// Transforms MySQL ENUM's list of strings to ClickHouse string-integer pairs
            /// For example ENUM('a', 'b', 'c') -> ENUM('a'=1, 'b'=2, 'c'=3)
            /// Elements on a position further than 32767 are assigned negative values, starting with -32768.
            /// Note: Enum would be transformed to Enum8 if number of elements is less then 128, otherwise it would be transformed to Enum16.
            if (type_name_upper.contains("ENUM"))
            {
                ASTPtr arguments = data_type_node->getArguments();
                if (!arguments)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Type {} in MySQL dump requires a list of values", data_type_node->name);

                UInt16 i = 0;
                for (ASTPtr & child : arguments->children)
                {
                    auto new_child = make_intrusive<ASTFunction>();
                    new_child->name = "equals";
                    auto * literal = child->as<ASTLiteral>();
                    if (!literal || literal->value.getType() != Field::Types::String)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Values of type {} in MySQL dump must be string literals", data_type_node->name);

                    new_child->arguments = make_intrusive<ASTExpressionList>();
                    new_child->arguments->children.push_back(make_intrusive<ASTLiteral>(literal->value.safeGet<String>()));
                    new_child->arguments->children.push_back(make_intrusive<ASTLiteral>(Int16(++i)));
                    child = new_child;
                }
            }

            if (type_name_upper == "DATE")
                data_type_node->name = "Date32";
        }
        DataTypePtr type = DataTypeFactory::instance().get(data_type);
        if (is_nullable)
        {
            /// Same fallback as convertMySQLDataType: `Geometry` cannot be inside `Nullable`.
            if (!type->canBeInsideNullable())
                type = make_intrusive<DataTypeString>();
            type = make_intrusive<DataTypeNullable>(type);
        }

        columns_name_and_type.emplace_back(declare_column->name, type);
    }

    return columns_name_and_type;
}

static void readUnquotedColumnName(String & name, ReadBuffer & in)
{
    name.clear();
    while (!in.eof())
    {
        char * pos = find_first_symbols<',', ')', ' ', '\t', '\n', '\r', '\f', '\v'>(in.position(), in.buffer().end());
        name.append(in.position(), pos - in.position());
        in.position() = pos;

        if (in.hasPendingData())
            return;
    }
}

/// Try to read column names from a list in INSERT query.
/// Like '(x, `column name`, z)'
static void tryReadColumnNames(ReadBuffer & in, Names * column_names)
{
    skipWhitespaceIfAny(in);
    /// Check that we have the list of columns.
    if (in.eof() || *in.position() != '(')
        return;

    ++in.position();
    skipWhitespaceIfAny(in);
    bool first = true;
    while (!in.eof() && *in.position() != ')')
    {
        if (!first)
        {
            assertChar(',', in);
            skipWhitespaceIfAny(in);
        }

        first = false;

        String name;
        if (!in.eof() && *in.position() == '`')
            readBackQuotedStringWithSQLStyle(name, in);
        else if (!in.eof() && *in.position() == '"')
            readDoubleQuotedStringWithSQLStyle(name, in);
        else
            readUnquotedColumnName(name, in);

        skipWhitespaceIfAny(in);

        if (column_names)
            column_names->push_back(name);
    }

    assertChar(')', in);
}

static MySQLQueryType skipToInsertOrCreateQuery(
    String & table_name, ReadBuffer & in, bool skip_create_query = false, MySQLDumpSession * session = nullptr)
{
    String current_table_name;
    String keyword;
    MySQLQueryType type = MySQLQueryType::NONE;
    /// In MySQL dumps INSERT queries might be replaced with REPLACE queries.
    UnorderedSetWithMemoryTracking<String> keywords = {"insert", "replace"};
    if (!skip_create_query)
        keywords.insert("create");

    do
    {
        if (!skipUntilRowStartedWithOneOfKeywords(keywords, in, &keyword, session))
            return MySQLQueryType::NONE;

        skipWhitespaceIfAny(in);
        if (keyword != "create")
        {
            assertStringCaseInsensitive("into", in);
            type = MySQLQueryType::INSERT;
        }
        else
        {
            /// Check that it's CREATE TABLE query.
            if (!checkStringCaseInsensitive("table", in))
                continue;
            type = MySQLQueryType::CREATE;
        }

        current_table_name = readTableName(in);
        if (table_name.empty())
            table_name = current_table_name;
        else if (current_table_name != table_name)
        {
            /// The keyword scan splits at spaces, so it must start at a statement: skip the rest of this one.
            skipQuery(in);
        }
    } while (current_table_name != table_name);

    /// Note that now position in the buffer is located in CREATE/INSERT query after table name.
    return type;
}

static bool skipToInsertQuery(String & table_name, ReadBuffer & in, MySQLDumpSession * session = nullptr)
{
    return skipToInsertOrCreateQuery(table_name, in, true, session) != MySQLQueryType::NONE;
}

static void skipToDataInInsertQuery(ReadBuffer & in, Names * column_names = nullptr)
{
    tryReadColumnNames(in, column_names);
    skipWhitespaceIfAny(in);
    assertStringCaseInsensitive("values", in);
    skipWhitespaceIfAny(in);
}

static bool tryToExtractStructureFromCreateQuery(ReadBuffer & in, NamesAndTypesList & structure, NameSet * bit_columns)
{
    /// To extract structure from CREATE query we read it all into a string and parse using MySQLParser
    /// and then extract columns names and types from MySQLParser::ASTCreateDefines

    /// Now position is located in CREATE query after table name and we need to write the beginning of CREATE query.
    String create_query_str = "CREATE TABLE _dummy " + readUntilEndOfQuery(in);
    MySQLParser::ParserCreateQuery parser;
    String error;
    const char * start = create_query_str.data();
    const char * end = create_query_str.data() + create_query_str.size();
    ASTPtr query = tryParseQuery(parser, start, end, error, false, "MySQL create query", false,
        DBMS_DEFAULT_MAX_QUERY_SIZE, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, true);
    if (!query)
        return false;

    const auto * create_query = assert_cast<MySQLParser::ASTCreateQuery *>(query.get());
    if (!create_query)
        return false;

    /// `CREATE TABLE ... LIKE` has no column list, and a column list with only indexes or constraints has no columns.
    if (!create_query->columns_list)
        return false;

    const auto * create_defines = create_query->columns_list->as<MySQLParser::ASTCreateDefines>();
    if (!create_defines || !create_defines->columns)
        return false;

    structure = getColumnsList(create_defines->columns, bit_columns);
    return true;
}

static void skipStartOfRow(ReadBuffer & in)
{
    skipWhitespaceIfAny(in);
    assertChar('(', in);
    skipWhitespaceIfAny(in);
}

static void skipFieldDelimiter(ReadBuffer & in)
{
    skipWhitespaceIfAny(in);
    assertChar(',', in);
    skipWhitespaceIfAny(in);
}

static void skipBinaryIntroducerIfAny(ReadBuffer & in)
{
    if (checkStringCaseInsensitive("_binary", in))
        skipWhitespaceIfAny(in);
}

/// The byte ranges of MySQL's `ismbchar` for a two-byte character.
static bool isLeadByte(MySQLDumpCharset charset, UInt8 c)
{
    switch (charset)
    {
        case MySQLDumpCharset::SJIS: return (c >= 0x81 && c <= 0x9F) || (c >= 0xE0 && c <= 0xFC);
        case MySQLDumpCharset::Big5: return c >= 0xA1 && c <= 0xF9;
        case MySQLDumpCharset::GBK: return c >= 0x81 && c <= 0xFE;
        case MySQLDumpCharset::Other: break;
    }
    return false;
}

static bool isTrailByte(MySQLDumpCharset charset, UInt8 c)
{
    switch (charset)
    {
        case MySQLDumpCharset::SJIS: return (c >= 0x40 && c <= 0x7E) || (c >= 0x80 && c <= 0xFC);
        case MySQLDumpCharset::Big5: return (c >= 0x40 && c <= 0x7E) || (c >= 0xA1 && c <= 0xFE);
        case MySQLDumpCharset::GBK: return (c >= 0x40 && c <= 0x7E) || (c >= 0x80 && c <= 0xFE);
        case MySQLDumpCharset::Other: break;
    }
    return false;
}

/// How MySQL reads the next byte of a quoted string.
enum class NextByte : uint8_t
{
    StartsCharacter,
    AfterLeadByte,
    Escaped,
};

static NextByte nextByteAfter(MySQLDumpCharset charset, NextByte next, UInt8 c)
{
    if (next == NextByte::Escaped || (next == NextByte::AfterLeadByte && isTrailByte(charset, c)))
        return NextByte::StartsCharacter;
    if (isLeadByte(charset, c))
        return NextByte::AfterLeadByte;
    return c == '\\' ? NextByte::Escaped : NextByte::StartsCharacter;
}

/// Read a quoted string as raw bytes. The escapes are those of ClickHouse's quoted strings, except `\Z` for the byte 0x1A, which
/// mysqldump writes, where MySQL reads the `\` in `z_escape_charset` as the start of an escape, and except in a BIT value, where an
/// escape is one character and an unknown one is that character, as in MySQL.
static void readQuotedBytes(
    ReadBuffer & in, PaddedPODArray<UInt8> & bytes, bool is_bit_value, std::optional<MySQLDumpCharset> z_escape_charset = {})
{
    const size_t start = bytes.size();
    auto check_size = [&](size_t size)
    {
        if (is_bit_value && size - start > sizeof(UInt64))
            throw Exception(ErrorCodes::INCORRECT_DATA, "A BIT value has more than {} bytes", sizeof(UInt64));
    };

    const MySQLDumpCharset charset = z_escape_charset.value_or(MySQLDumpCharset::Other);
    NextByte next = NextByte::StartsCharacter;
    assertChar('\'', in);
    while (!in.eof())
    {
        char * pos = find_first_symbols<'\\', '\''>(in.position(), in.buffer().end());
        check_size(bytes.size() + (pos - in.position()));
        if (z_escape_charset && (charset != MySQLDumpCharset::Other || next != NextByte::StartsCharacter))
        {
            for (const char * byte = in.position(); byte != pos; ++byte)
                next = nextByteAfter(charset, next, static_cast<UInt8>(*byte));
        }
        bytes.insert(in.position(), pos);
        in.position() = pos;
        if (pos == in.buffer().end())
            continue;

        if (*in.position() == '\'')
        {
            ++in.position();
            if (in.eof() || *in.position() != '\'')
                return;
            bytes.push_back('\'');
            ++in.position();
            next = NextByte::StartsCharacter;
        }
        else if (is_bit_value)
        {
            ++in.position();
            if (in.eof())
                break;
            bytes.push_back(*in.position() == 'Z' ? '\x1A' : parseEscapeSequence(*in.position()));
            ++in.position();
        }
        else
        {
            const bool starts_escape = z_escape_charset && nextByteAfter(charset, next, '\\') == NextByte::Escaped;
            next = nextByteAfter(charset, next, '\\');

            /// ClickHouse's escape sequence is `\xHH` or `\` and one character. MySQL reads the bytes after `\` as characters.
            const char * escape = in.position();
            size_t escape_size = 2;
            char escape_copy[4] = {'\\'};
            std::optional<ReadBufferFromMemory> escape_copy_in;
            if (in.buffer().end() - in.position() >= 4)
            {
                if (escape[1] == 'x')
                    escape_size = 4;
            }
            else
            {
                /// The sequence can end in the next buffer.
                escape_size = 1;
                ++in.position();
                if (!in.eof())
                {
                    escape_copy[escape_size++] = *in.position();
                    ++in.position();
                    if (escape_copy[1] == 'x')
                        escape_size += in.read(escape_copy + 2, 2);
                }
                escape = escape_copy;
                escape_copy_in.emplace(escape_copy, escape_size);
            }

            ReadBuffer & escape_in = escape_copy_in ? *escape_copy_in : in;
            if (starts_escape && escape_size == 2 && escape[1] == 'Z')
            {
                bytes.push_back('\x1A');
                escape_in.position() += 2;
            }
            else
                parseComplexEscapeSequenceInto(bytes, escape_in);

            for (size_t i = 1; i < escape_size; ++i)
                next = nextByteAfter(charset, next, static_cast<UInt8>(escape[i]));
        }
        check_size(bytes.size());
    }
    if (is_bit_value)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF while parsing a quoted BIT value in MySQLDump format");
    throw Exception(ErrorCodes::CANNOT_PARSE_QUOTED_STRING, "Cannot parse quoted string: expected closing quote");
}

static void skipEndOfInsertQueryIfNeeded(ReadBuffer & in, String & table_name, MySQLDumpSession * session = nullptr)
{
    skipWhitespaceIfAny(in);
    if (!in.eof() && *in.position() == ';')
    {
        /// ';' means end of INSERT query, skip until data from
        /// next INSERT query into the same table or until EOF.
        ++in.position();
        if (skipToInsertQuery(table_name, in, session))
            skipToDataInInsertQuery(in);
    }
}

static void skipEndOfRow(ReadBuffer & in, String & table_name, MySQLDumpSession * session = nullptr)
{
    skipWhitespaceIfAny(in);
    assertChar(')', in);

    skipWhitespaceIfAny(in);
    if (!in.eof() && *in.position() == ',')
        ++in.position();

    skipEndOfInsertQueryIfNeeded(in, table_name, session);
}

/// Poco decodes every invalid UTF-8 sequence to the same code point, so a name that is not valid UTF-8 is compared ignoring ASCII case only.
static bool namesEqualCaseInsensitive(const String & lhs, const String & rhs)
{
    auto is_valid_utf8 = [](const String & s) { return UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(s.data()), s.size()); };
    if (is_valid_utf8(lhs) && is_valid_utf8(rhs))
        return Poco::UTF8::icompare(lhs, rhs) == 0;
    return Poco::icompare(lhs, rhs) == 0;
}

static void readFirstCreateAndInsertQueries(
    ReadBuffer & in,
    String & table_name,
    NamesAndTypesList & structure_from_create,
    Names & column_names,
    const BlockNameMap * header_names = nullptr,
    NameSet * bit_columns = nullptr,
    MySQLDumpSession * session = nullptr)
{
    auto type = skipToInsertOrCreateQuery(table_name, in, false, session);
    bool insert_query_present = type == MySQLQueryType::INSERT;
    if (type == MySQLQueryType::CREATE)
    {
        /// If we have CREATE query, we can extract columns names and types from it.
        /// `tryToExtractStructureFromCreateQuery` reads the CREATE query up to and including its `;`,
        /// so the next query must not be skipped: it can be the first INSERT query.
        if (tryToExtractStructureFromCreateQuery(in, structure_from_create, bit_columns))
            column_names = structure_from_create.getNames();
        insert_query_present = skipToInsertQuery(table_name, in, session);
    }

    if (!insert_query_present)
        throw Exception(ErrorCodes::EMPTY_DATA_PASSED, "There is no INSERT queries{} in MySQL dump file",
                        table_name.empty() ? "" : " for table " + table_name);

    /// The values are in the order of the INSERT column list, which can differ from CREATE (mysqldump omits generated columns).
    Names insert_column_names;
    skipToDataInInsertQuery(in, &insert_column_names);
    if (insert_column_names.empty())
        return;

    /// MySQL column names are case-insensitive, so take the spelling from CREATE. A name in the header or not in CREATE stays as is.
    if (!structure_from_create.empty())
    {
        for (auto & name : insert_column_names)
        {
            if (std::ranges::find(column_names, name) != column_names.end())
                continue;
            if (header_names && header_names->find(name) != header_names->end())
                continue;
            auto it = std::ranges::find_if(column_names, [&](const String & create_name) { return namesEqualCaseInsensitive(create_name, name); });
            if (it != column_names.end())
                name = *it;
        }
    }

    column_names = std::move(insert_column_names);
}

void MySQLDumpRowInputFormat::readPrefix()
{
    NamesAndTypesList structure_from_create;
    Names column_names;
    NameSet bit_columns;
    readFirstCreateAndInsertQueries(*in, table_name, structure_from_create, column_names, &column_indexes_by_names, &bit_columns, &session);

    if (!column_names.empty() && format_settings.mysql_dump.map_column_names)
        column_mapping->addColumns(column_names, column_indexes_by_names, format_settings);
    else
        column_mapping->setupByHeader(getPort().getHeader());

    is_bit_column.assign(types.size(), false);
    for (size_t file_column = 0; file_column < column_mapping->column_indexes_for_input_fields.size() && file_column < column_names.size(); ++file_column)
    {
        const auto & column_index = column_mapping->column_indexes_for_input_fields[file_column];
        if (column_index
            && std::ranges::any_of(bit_columns, [&](const String & bit_column) { return namesEqualCaseInsensitive(bit_column, column_names[file_column]); })
            && isUInt64(removeLowCardinalityAndNullable(types[*column_index])))
            is_bit_column[*column_index] = true;
    }
}

bool MySQLDumpRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & ext)
{
    if (in->eof())
        return false;

    ext.read_columns.resize(types.size());

    skipStartOfRow(*in);
    for (size_t file_column = 0; file_column < column_mapping->column_indexes_for_input_fields.size(); ++file_column)
    {
        if (file_column != 0)
            skipFieldDelimiter(*in);

        const auto & column_index = column_mapping->column_indexes_for_input_fields[file_column];
        if (column_index)
            ext.read_columns[*column_index] = readField(*columns[*column_index], *column_index);
        else
            skipField();
    }
    skipEndOfRow(*in, table_name, &session);

    column_mapping->insertDefaultsForNotSeenColumns(columns, types, ext.read_columns);

    /// If defaults_for_omitted_fields is set to 0, we should leave already inserted defaults.
    if (!format_settings.defaults_for_omitted_fields)
        ext.read_columns.assign(ext.read_columns.size(), true);

    return true;
}

size_t MySQLDumpRowInputFormat::countRows(size_t max_block_size)
{
    size_t num_rows = 0;
    while (!in->eof() && num_rows < max_block_size)
    {
        ValuesBlockInputFormat::skipToNextRow(in, 1, 0);
        skipEndOfInsertQueryIfNeeded(*in, table_name, &session);
        ++num_rows;
    }

    return num_rows;
}

bool MySQLDumpRowInputFormat::readField(IColumn & column, size_t column_idx)
{
    const auto & type = types[column_idx];
    const auto & serialization = serializations[column_idx];
    skipBinaryIntroducerIfAny(*in);

    /// mysqldump writes a `BIT` value as the bytes of a big-endian number, e.g. `_binary 'A'` for 65.
    if (!in->eof() && *in->position() == '\'' && is_bit_column[column_idx])
    {
        quoted_value.clear();
        readQuotedBytes(*in, quoted_value, /*is_bit_value=*/ true);
        UInt64 value = 0;
        for (UInt8 byte : quoted_value)
            value = (value << 8) | byte;
        column.insert(value);
        return true;
    }

    if (!in->eof() && *in->position() == '\'' && string_column_sizes[column_idx])
    {
        readQuotedString(column, *string_column_sizes[column_idx]);
        return true;
    }

    if (format_settings.null_as_default && !isNullableOrLowCardinalityNullable(type))
        return SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(column, *in, format_settings, serialization, type.get());

    serialization->deserializeTextQuoted(column, *in, format_settings);
    return true;
}

void MySQLDumpRowInputFormat::readQuotedString(IColumn & column, size_t fixed_string_size)
{
    const auto z_escape_charset = session.state.backslash_escapes.value_or(false) ? session.state.charset : std::nullopt;
    if (auto * low_cardinality_column = typeid_cast<ColumnLowCardinality *>(&column))
    {
        PaddedPODArray<UInt8> value;
        readQuotedBytes(*in, value, /*is_bit_value=*/ false, z_escape_charset);
        if (fixed_string_size)
            SerializationFixedString::alignStringLength(fixed_string_size, value, 0);
        low_cardinality_column->insertData(reinterpret_cast<const char *>(value.data()), value.size());
        return;
    }

    auto * nullable_column = typeid_cast<ColumnNullable *>(&column);
    IColumn & nested_column = nullable_column ? nullable_column->getNestedColumnNoMaterialize() : column;
    auto & chars = fixed_string_size ? assert_cast<ColumnFixedString &>(nested_column).getChars()
                                     : assert_cast<ColumnString &>(nested_column).getChars();
    const size_t old_size = chars.size();
    try
    {
        readQuotedBytes(*in, chars, /*is_bit_value=*/ false, z_escape_charset);
        if (fixed_string_size)
            SerializationFixedString::alignStringLength(fixed_string_size, chars, old_size);
    }
    catch (...)
    {
        chars.resize_assume_reserved(old_size);
        throw;
    }

    if (!fixed_string_size)
        assert_cast<ColumnString &>(nested_column).getOffsets().push_back(chars.size());
    /// A Nullable column without a null map has no NULLs, so a non-NULL value needs no entry in it.
    if (nullable_column && nullable_column->hasNullMap())
        nullable_column->getNullMapData().push_back(false);
}

void MySQLDumpRowInputFormat::skipField()
{
    NullOutput out;
    skipBinaryIntroducerIfAny(*in);
    readQuotedFieldInto(out, *in);
}

MySQLDumpSchemaReader::MySQLDumpSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : IRowSchemaReader(in_, format_settings_), table_name(format_settings_.mysql_dump.table_name)
{
}

NamesAndTypesList MySQLDumpSchemaReader::readSchema()
{
    NamesAndTypesList structure_from_create;
    Names names;
    readFirstCreateAndInsertQueries(in, table_name, structure_from_create, names);

    if (!structure_from_create.empty())
        return structure_from_create;

    if (!names.empty())
        setColumnNames(names);

    return IRowSchemaReader::readSchema();
}

std::optional<DataTypes> MySQLDumpSchemaReader::readRowAndGetDataTypes()
{
    if (in.eof())
        return {};

    skipStartOfRow(in);
    DataTypes data_types;
    String value;
    while (!in.eof() && *in.position() != ')')
    {
        if (!data_types.empty())
            skipFieldDelimiter(in);

        skipBinaryIntroducerIfAny(in);
        readQuotedField(value, in);
        auto type = tryInferDataTypeByEscapingRule(value, format_settings, FormatSettings::EscapingRule::Quoted);
        data_types.push_back(std::move(type));
    }
    skipEndOfRow(in, table_name);
    return data_types;
}

void MySQLDumpSchemaReader::transformTypesIfNeeded(DB::DataTypePtr & type, DB::DataTypePtr & new_type)
{
    transformInferredTypesIfNeeded(type, new_type, format_settings);
}

void registerInputFormatMySQLDump(FormatFactory & factory);
void registerInputFormatMySQLDump(FormatFactory & factory)
{
    factory.registerInputFormat("MySQLDump", [](
        ReadBuffer & buf,
        const Block & header,
        const RowInputFormatParams & params,
        const FormatSettings & settings)
    {
        return std::make_shared<MySQLDumpRowInputFormat>(buf, std::make_shared<const Block>(header), params, settings);
    });

    factory.setDocumentation("MySQLDump", Documentation{
        .description = R"DOCS_MD(
| Input | Output  | Alias |
|-------|---------|-------|
| ✔     | ✗       |       |

## Description {#description}

ClickHouse supports reading MySQL [dumps](https://dev.mysql.com/doc/refman/8.0/en/mysqldump.html).

It reads all the data from `INSERT` queries belonging to a single table in the dump. 
If there is more than one table, by default it reads data from the first one.

<Note>
This format supports schema inference: if the dump contains a `CREATE` query for the specified table, the structure is inferred from it, otherwise the schema is inferred from the data of `INSERT` queries.
</Note>

## Example usage {#example-usage}

Given the following SQL dump file:

```sql title="dump.sql"
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `test` (
  `x` int DEFAULT NULL,
  `y` int DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
/*!40101 SET character_set_client = @saved_cs_client */;
INSERT INTO `test` VALUES (1,NULL),(2,NULL),(3,NULL),(3,NULL),(4,NULL),(5,NULL),(6,7);
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `test 3` (
  `y` int DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
/*!40101 SET character_set_client = @saved_cs_client */;
INSERT INTO `test 3` VALUES (1);
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `test2` (
  `x` int DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
/*!40101 SET character_set_client = @saved_cs_client */;
INSERT INTO `test2` VALUES (1),(2),(3);
```

We can run the following queries:

```sql title="Query"
DESCRIBE TABLE file(dump.sql, MySQLDump) 
SETTINGS input_format_mysql_dump_table_name = 'test2'
```

```response title="Response"
┌─name─┬─type────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ x    │ Nullable(Int32) │              │                    │         │                  │                │
└──────┴─────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql title="Query"
SELECT *
FROM file(dump.sql, MySQLDump)
SETTINGS input_format_mysql_dump_table_name = 'test2'
```

```response title="Response"
┌─x─┐
│ 1 │
│ 2 │
│ 3 │
└───┘
```

## Format settings {#format-settings}

You can specify the name of the table from which to read data from using the [`input_format_mysql_dump_table_name`](/reference/settings/formats/input-format#input_format_mysql_dump_table_name) setting.
If setting `input_format_mysql_dump_map_columns` is set to `1` and the dump contains a `CREATE` query for specified table or column names in the `INSERT` query, the columns from the input data will map to the columns from the table by name.
Columns with unknown names will be skipped if setting [`input_format_skip_unknown_fields`](/reference/settings/formats/input-format#input_format_skip_unknown_fields) is set to `1`.
)DOCS_MD"});
}

void registerMySQLSchemaReader(FormatFactory & factory);
void registerMySQLSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader("MySQLDump", [](ReadBuffer & buf, const FormatSettings & settings)
    {
        return std::make_shared<MySQLDumpSchemaReader>(buf, settings);
    });

    factory.registerAdditionalInfoForSchemaCacheGetter("MySQLDump", [](const FormatSettings & settings)
    {
        auto result = getAdditionalFormatInfoByEscapingRule(settings, FormatSettings::EscapingRule::Quoted);
        return result + fmt::format(", table_name={}", settings.mysql_dump.table_name);
    });
}


}
