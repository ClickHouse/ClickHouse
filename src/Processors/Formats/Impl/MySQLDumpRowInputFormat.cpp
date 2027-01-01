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
#include <Common/quoteString.h>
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
    : IRowInputFormat(header_, in_, std::move(params_))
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


/// Copy the rest of a comment after its `/*`, up to and including the first `*/`.
static void copyComment(ReadBuffer & in, String * text)
{
    while (!in.eof())
    {
        char * pos = find_first_symbols<'*'>(in.position(), in.buffer().end());
        if (text)
            text->append(in.position(), pos);
        in.position() = pos;
        if (!in.hasPendingData())
            continue;

        ++in.position();
        if (text)
            text->push_back('*');
        if (checkChar('/', in))
        {
            if (text)
                text->push_back('/');
            return;
        }
    }
}

static void copyUntilEndOfLine(ReadBuffer & in, String * text)
{
    while (!in.eof())
    {
        char * pos = find_first_symbols<'\n'>(in.position(), in.buffer().end());
        if (text)
            text->append(in.position(), pos);
        in.position() = pos;
        if (in.hasPendingData())
            return;
    }
}

static bool isLeadByte(MySQLDumpCharset charset, UInt8 c);
static bool isTrailByte(MySQLDumpCharset charset, UInt8 c);

/// Copy the rest of a quoted string after its opening quote, up to and including its closing quote. As in MySQL, a `\` or a backtick
/// that is the second byte of a character in `charset` is only that byte.
template <char quote>
static void copyQuotedString(ReadBuffer & in, String * text, bool backslash_escapes, MySQLDumpCharset charset)
{
    bool after_lead_byte = false;
    while (!in.eof())
    {
        char * pos = backslash_escapes ? find_first_symbols<quote, '\\'>(in.position(), in.buffer().end())
                                       : find_first_symbols<quote>(in.position(), in.buffer().end());
        if (text)
            text->append(in.position(), pos);
        if (charset != MySQLDumpCharset::Other)
        {
            for (const char * byte = in.position(); byte != pos; ++byte)
            {
                const UInt8 c = static_cast<UInt8>(*byte);
                after_lead_byte = !(after_lead_byte && isTrailByte(charset, c)) && isLeadByte(charset, c);
            }
        }
        in.position() = pos;
        if (!in.hasPendingData())
            continue;

        const char c = *in.position();
        ++in.position();
        if (text)
            text->push_back(c);
        if (std::exchange(after_lead_byte, false) && isTrailByte(charset, static_cast<UInt8>(c)))
            continue;
        if (c == quote)
            return;
        if (!in.eof())
        {
            if (text)
                text->push_back(*in.position());
            ++in.position();
        }
    }
}

enum class StatementEnd : uint8_t
{
    Semicolon,
    /// `DELIMITER` of the `mysql` client after its first word.
    DelimiterCommand,
    /// Any other end.
    Other,
};

/// Copy the code of a statement up to its `;`, or of a versioned comment up to its `*/`, without them. As in MySQL, a quoted string
/// or a comment can contain them, and a versioned comment is code in a statement but a comment in a versioned comment.
/// `names_variable` is set if the code has a `@` outside quoted strings and comments.
/// If `delimiter` is not empty, it ends the statement too, and in a stored program instead of `;`.
static StatementEnd copyStatement(
    ReadBuffer & in, String * text, bool until_end_of_comment, const MySQLDumpSessionState & state, bool * names_variable = nullptr,
    std::string_view delimiter = {}, bool is_program = false)
{
    const bool backslash_escapes = state.backslash_escapes != false;
    const MySQLDumpCharset charset = state.charsetOrOther();
    auto append = [&](char c)
    {
        if (text)
            text->push_back(c);
    };

    while (!in.eof())
    {
        char * pos = delimiter.empty()
            ? find_first_symbols<';', '*', '\'', '"', '`', '/', '#', '-', '@'>(in.position(), in.buffer().end()) : in.position();
        if (text)
            text->append(in.position(), pos);
        in.position() = pos;
        if (!in.hasPendingData())
            continue;

        const char c = *in.position();
        ++in.position();
        if (c == ';' && !until_end_of_comment && !is_program)
            return StatementEnd::Semicolon;
        if (c == '*' && until_end_of_comment && checkChar('/', in))
            return StatementEnd::Other;

        append(c);
        if (!delimiter.empty())
        {
            if (text->ends_with(delimiter))
            {
                text->resize(text->size() - delimiter.size());
                return StatementEnd::Other;
            }
            if (isWhitespaceASCII(c) && boost::iends_with(std::string_view(*text).substr(0, text->size() - 1), "\ndelimiter"))
                return StatementEnd::DelimiterCommand;
        }

        if (c == '@' && names_variable)
            *names_variable = true;
        else if (c == '\'')
            copyQuotedString<'\''>(in, text, backslash_escapes, charset);
        else if (c == '"')
            copyQuotedString<'"'>(in, text, backslash_escapes, charset);
        else if (c == '`')
            copyQuotedString<'`'>(in, text, false, charset);
        else if (c == '/' && checkChar('*', in))
        {
            append('*');
            if (!until_end_of_comment && checkChar('!', in))
                append('!');
            else
                copyComment(in, text);
        }
        else if (c == '#')
            copyUntilEndOfLine(in, text);
        else if (c == '-' && checkChar('-', in))
        {
            append('-');
            if (in.eof() || isWhitespaceASCII(*in.position()) || isControlASCII(*in.position()))
                copyUntilEndOfLine(in, text);
        }
    }
    return StatementEnd::Other;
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

namespace
{

/// A token of a statement. Words and quoted strings are in lower case, and a quoted string keeps its escapes.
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

    [[nodiscard]] bool isWord(std::string_view word) const { return kind == Word && text == word; }
    [[nodiscard]] bool isSymbol(char symbol) const { return kind == Symbol && text.size() == 1 && text[0] == symbol; }
};

using SetTokens = VectorWithMemoryTracking<SetToken>;

struct SetStatement
{
    SetTokens tokens;
    /// False if MySQL can read the code otherwise, e.g. a versioned comment that runs only on some server versions.
    bool certain = true;
};

bool isSetWordChar(char c)
{
    return isWordCharASCII(c) || c == '$' || static_cast<UInt8>(c) >= 0x80;
}

/// MySQL runs the code of a versioned comment, e.g. `/*!40101 ... */`, on a server of that version or newer. The reader follows
/// MySQL 8.4, so it does not know whether the code of a newer version runs.
constexpr UInt64 mysql_version = 80400;

/// The length of the version at the start of `text`, after `/*!`: six digits before a whitespace, else five, else none.
/// Also returns whether the code of the comment surely runs.
std::pair<size_t, bool> readCommentVersion(std::string_view text)
{
    size_t digits = 0;
    while (digits < text.size() && digits < 6 && isNumericASCII(text[digits]))
        ++digits;

    size_t length = 0;
    if (digits == 6 && text.size() > 6 && isWhitespaceASCII(text[6]))
        length = 6;
    else if (digits >= 5)
        length = 5;

    UInt64 version = 0;
    for (size_t i = 0; i < length; ++i)
        version = version * 10 + (text[i] - '0');
    return {length, version <= mysql_version};
}

/// Splits the code of a statement into tokens as MySQL reads it: comments are skipped, and outside a versioned comment
/// the code of a versioned comment is read. A part of `state` is empty if the reader does not know it.
SetStatement tokenizeSetStatement(std::string_view text, bool inside_versioned_comment, const MySQLDumpSessionState & state)
{
    const std::optional<bool> backslash_escapes = state.backslash_escapes;
    const MySQLDumpCharset charset = state.charsetOrOther();
    SetStatement statement;
    bool in_versioned_comment = inside_versioned_comment;
    auto skip_after = [&](size_t & pos, std::string_view end)
    {
        const size_t found = text.find(end, pos);
        pos = found == std::string_view::npos ? text.size() : found + end.size();
        return found != std::string_view::npos;
    };

    size_t pos = 0;
    while (pos < text.size())
    {
        const char c = text[pos];
        const std::string_view rest = text.substr(pos);
        if (isWhitespaceASCII(c))
            ++pos;
        else if (rest.starts_with("/*!") && !in_versioned_comment)
        {
            const auto [length, runs] = readCommentVersion(rest.substr(3));
            pos += 3 + length;
            statement.certain = statement.certain && runs;
            in_versioned_comment = true;
        }
        else if (rest.starts_with("*/") && in_versioned_comment && !inside_versioned_comment)
        {
            pos += 2;
            in_versioned_comment = false;
        }
        else if (rest.starts_with("/*"))
        {
            pos += 2;
            statement.certain = skip_after(pos, "*/") && statement.certain;
        }
        else if (c == '#' || (rest.starts_with("--") && (rest.size() == 2 || isWhitespaceASCII(rest[2]) || isControlASCII(rest[2]))))
            skip_after(pos, "\n");
        else if (c == '\'' || c == '"' || c == '`')
        {
            String value;
            bool closed = false;
            size_t i = pos + 1;
            for (; i < text.size(); ++i)
            {
                if (text[i] == c)
                {
                    closed = i + 1 == text.size() || text[i + 1] != c;
                    if (closed)
                        break;
                    value.push_back(c);
                    ++i;
                }
                else if (i + 1 < text.size() && isLeadByte(charset, static_cast<UInt8>(text[i]))
                         && isTrailByte(charset, static_cast<UInt8>(text[i + 1])))
                {
                    value.push_back(text[i]);
                    ++i;
                }
                else if (text[i] == '\\' && c != '`' && backslash_escapes != false)
                {
                    /// Without `ANSI_QUOTES` in `sql_mode` a double quote starts a string, else an identifier, where `\` is a byte.
                    statement.certain = statement.certain && backslash_escapes == true && c == '\'';
                    value.push_back('\\');
                    ++i;
                    if (i == text.size())
                        break;
                }
                value.push_back(toLowerASCII(text[i]));
            }
            statement.certain = statement.certain && closed;
            pos = closed ? i + 1 : text.size();
            statement.tokens.push_back({c == '`' ? SetToken::Word : SetToken::Quoted, std::move(value)});
        }
        else if (isSetWordChar(c))
        {
            String word;
            for (; pos < text.size() && isSetWordChar(text[pos]); ++pos)
                word.push_back(toLowerASCII(text[pos]));
            statement.tokens.push_back({SetToken::Word, std::move(word)});
        }
        else
        {
            /// `:=` is the same as `=`.
            const bool is_assignment = rest.starts_with(":=");
            statement.tokens.push_back({SetToken::Symbol, String(1, is_assignment ? '=' : c)});
            pos += is_assignment ? 2 : 1;
        }
    }
    statement.certain = statement.certain && (!in_versioned_comment || inside_versioned_comment);
    return statement;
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

/// Whether a value of `sql_mode` keeps backslash escapes, e.g. `'no_auto_value_on_zero'`. Empty if MySQL 8.4 rejects it.
std::optional<bool> getBackslashEscapesBySQLMode(std::string_view value)
{
    static constexpr std::string_view modes[] = {
        "allow_invalid_dates", "ansi", "ansi_quotes", "error_for_division_by_zero", "high_not_precedence", "ignore_space",
        "no_auto_value_on_zero", "no_backslash_escapes", "no_dir_in_create", "no_engine_substitution", "no_unsigned_subtraction",
        "no_zero_date", "no_zero_in_date", "only_full_group_by", "pad_char_to_full_length", "pipes_as_concat", "real_as_float",
        "strict_all_tables", "strict_trans_tables", "time_truncate_fractional", "traditional"};

    bool backslash_escapes = true;
    for (size_t begin = 0; !value.empty();)
    {
        const size_t comma = value.find(',', begin);
        const std::string_view mode = value.substr(begin, comma == std::string_view::npos ? std::string_view::npos : comma - begin);
        if (std::ranges::find(modes, mode) == std::end(modes))
            return {};
        backslash_escapes = backslash_escapes && mode != "no_backslash_escapes";
        if (comma == std::string_view::npos)
            break;
        begin = comma + 1;
    }
    return backslash_escapes;
}

/// The value of a `SET` assignment if it is a literal, e.g. `'sjis'` or `0`, or a variable, e.g. `@saved_cs_client` or
/// `@@session.sql_mode`. A part of it is empty if the value is not such a setting or the reader does not know it. Empty if
/// MySQL can reject the value, e.g. an expression or a word that is a column name, unless `word_is_string`.
std::optional<MySQLDumpSessionState> evaluateSetValue(std::span<const SetToken> value, bool word_is_string, const MySQLDumpSession & session)
{
    static constexpr MySQLDumpSessionState unknown{std::nullopt, std::nullopt};
    if (value.size() == 1 && value[0].kind != SetToken::Symbol)
    {
        const String & text = value[0].text;
        if (value[0].kind == SetToken::Word && !text.empty())
        {
            /// The id of a character set, or the bits of `sql_mode`, where 0 is the empty mode.
            if (std::ranges::all_of(text, isNumericASCII))
                return MySQLDumpSessionState{std::nullopt, text == "0" ? std::optional<bool>(true) : std::nullopt};
            if (text == "default")
                return word_is_string ? std::optional(unknown) : std::nullopt;
            if (text == "null" || text == "true" || text == "false")
                return unknown;
            if (!word_is_string)
                return {};
        }
        return MySQLDumpSessionState{getCharsetByName(text), getBackslashEscapesBySQLMode(text)};
    }

    /// An unset user variable is NULL.
    if (value.size() == 2 && value[0].isSymbol('@') && value[1].kind != SetToken::Symbol)
    {
        auto it = session.variables.find(value[1].text);
        return it == session.variables.end() ? unknown : it->second;
    }

    if (value.size() >= 3 && value[0].isSymbol('@') && value[1].isSymbol('@'))
    {
        size_t name = 2;
        bool is_session = true;
        if (value.size() == 5 && value[3].isSymbol('.'))
        {
            if (!value[2].isWord("session") && !value[2].isWord("local") && !value[2].isWord("global"))
                return {};
            is_session = !value[2].isWord("global");
            name = 4;
        }
        if (value.size() == name + 1 && value[name].isWord("character_set_client"))
            return MySQLDumpSessionState{is_session ? session.state.charset : std::nullopt, std::nullopt};
        if (value.size() == name + 1 && value[name].isWord("sql_mode"))
            return MySQLDumpSessionState{std::nullopt, is_session ? session.state.backslash_escapes : std::nullopt};
    }

    return {};
}

void forgetSession(MySQLDumpSession & session)
{
    session.state = MySQLDumpSessionState{std::nullopt, std::nullopt};
    session.variables.clear();
}

/// Forget the settings that a statement names, and all user variables, if the reader cannot tell what the statement assigns.
void forgetNamedSettings(const SetTokens & tokens, MySQLDumpSession & session)
{
    auto names = [&](std::string_view part)
    {
        return std::ranges::any_of(tokens, [&](const SetToken & token) { return token.text.contains(part); });
    };
    if (names("names") || names("charset") || names("character"))
        session.state.charset.reset();
    if (names("sql_mode"))
        session.state.backslash_escapes.reset();
    session.variables.clear();
}

/// Apply a `SET` statement to `character_set_client`, `sql_mode` and user variables. MySQL changes nothing if one assignment fails,
/// so the values that the statement assigns become unknown, unless the reader knows each assignment.
void applySetStatement(const SetStatement & statement, MySQLDumpSession & session)
{
    const SetTokens & tokens = statement.tokens;
    size_t end = tokens.size();
    if (end > 1 && tokens[end - 1].isSymbol(';'))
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
    bool certain = statement.certain;
    bool global = false;
    for (size_t pos = 1; parsed;)
    {
        /// A modifier holds for the next assignments of the statement, and is followed by a variable name.
        bool has_modifier = true;
        if (is_word(pos, "session") || is_word(pos, "local"))
            global = false;
        else if (is_word(pos, "global") || is_word(pos, "persist") || is_word(pos, "persist_only"))
            global = true;
        else
            has_modifier = false;
        if (has_modifier)
            ++pos;

        Assignment assignment{Target::None, {}, {std::nullopt, std::nullopt}};
        const bool is_names = is_word(pos, "names");
        if (is_names || is_word(pos, "charset") || (is_word(pos, "character") && is_word(pos + 1, "set")))
        {
            pos += is_word(pos, "character") ? 2 : 1;
            auto value = read_value(pos);
            if (is_names && value.size() == 3 && value[1].isWord("collate") && value[2].kind != SetToken::Symbol)
            {
                /// The name of a collation starts with the name of its character set, e.g. `sjis_japanese_ci`.
                certain = certain && (value[2].text == value[0].text || value[2].text.starts_with(value[0].text + "_"));
                value = value.first(1);
            }
            if (has_modifier || value.size() != 1 || value[0].kind == SetToken::Symbol)
            {
                parsed = false;
                break;
            }
            const auto charset = value[0].isWord("default") ? std::nullopt : getCharsetByName(value[0].text);
            certain = certain && charset;
            assignment = {Target::Charset, {}, {charset, std::nullopt}};
        }
        else
        {
            const bool has_prefix = is_symbol(pos, '@');
            bool is_global = global;
            bool is_user_variable = false;
            if (is_symbol(pos, '@') && is_symbol(pos + 1, '@'))
            {
                /// `@@name` is the session variable, whatever the modifier before it.
                is_global = false;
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

            if ((has_modifier && has_prefix) || pos >= end || tokens[pos].kind == SetToken::Symbol || !is_symbol(pos + 1, '='))
            {
                parsed = false;
                break;
            }
            const String & name = tokens[pos].text;
            pos += 2;
            const auto value = read_value(pos);
            if (value.empty())
            {
                parsed = false;
                break;
            }

            /// An expression can assign a user variable, e.g. `(@mode := '')`, or call a stored function that does.
            if (std::ranges::any_of(value, [](const SetToken & token) { return token.isSymbol('(') || token.isSymbol('='); }))
                session.variables.clear();

            const auto result = evaluateSetValue(value, /*word_is_string=*/ !is_user_variable, session);
            if (is_user_variable)
            {
                certain = certain && result;
                assignment = {Target::Variable, name, result.value_or(assignment.value)};
            }
            else if (!is_global && name == "character_set_client")
            {
                certain = certain && result && result->charset;
                assignment = {Target::Charset, {}, {result ? result->charset : std::nullopt, std::nullopt}};
            }
            else if (!is_global && name == "sql_mode")
            {
                certain = certain && result && result->backslash_escapes;
                assignment = {Target::SQLMode, {}, {std::nullopt, result ? result->backslash_escapes : std::nullopt}};
            }
            else
            {
                /// MySQL can reject the assignment to another variable, and so the whole statement.
                certain = false;
            }
        }

        assignments.push_back(std::move(assignment));
        if (pos == end)
            break;
        parsed = is_symbol(pos, ',');
        ++pos;
    }

    if (!parsed || !statement.certain)
    {
        forgetNamedSettings(tokens, session);
        return;
    }

    for (const auto & assignment : assignments)
    {
        if (assignment.target == Target::Charset)
            session.state.charset = certain ? assignment.value.charset : std::nullopt;
        else if (assignment.target == Target::SQLMode)
            session.state.backslash_escapes = certain ? assignment.value.backslash_escapes : std::nullopt;
        else if (assignment.target == Target::Variable)
        {
            static constexpr size_t max_variables = 1024;
            /// MySQL compares the names by `utf8mb3_general_ci`, so a name with an escape, a non-ASCII character or a space at its
            /// end can be another spelling of any name, e.g. `@'m\ode'` and `@'mode '` are `@mode`.
            if (assignment.variable.ends_with(' ')
                || std::ranges::any_of(assignment.variable, [](char c) { return c == '\\' || !isASCII(c); }))
                session.variables.clear();
            session.variables.erase(assignment.variable);
            /// The tokenizer splits an unquoted name with a dot, e.g. `@a.b`, so an assignment to such a variable can be missed.
            if (certain && (assignment.value.charset || assignment.value.backslash_escapes) && session.variables.size() < max_variables
                && std::ranges::all_of(assignment.variable, isWordCharASCII))
                session.variables[assignment.variable] = assignment.value;
        }
    }
}

/// Whether the text defines a stored program, e.g. a trigger, which can have a `;` in its body.
bool isProgramDefinition(const SetTokens & tokens, bool starts_statement)
{
    if (tokens.empty())
        return false;
    /// The text can be only the body, after `/*!50003 CREATE TRIGGER ... */`.
    if (!starts_statement)
        return !tokens[0].isWord("table") && !tokens[0].isWord("view");
    if (!tokens[0].isWord("create") && !tokens[0].isWord("alter"))
        return false;

    for (const auto & token : tokens)
    {
        if (token.isWord("table") || token.isWord("view"))
            return false;
        if (token.isWord("procedure") || token.isWord("function") || token.isWord("trigger") || token.isWord("event"))
            return true;
    }
    return false;
}

/// Whether nothing follows the outer block of a stored program, which is `BEGIN` ... `END` or a statement such as `IF` ... `END IF`.
bool isOneProgram(const SetTokens & tokens)
{
    auto is_word = [&](size_t i, std::initializer_list<std::string_view> words)
    {
        return i < tokens.size() && std::ranges::any_of(words, [&](std::string_view word) { return tokens[i].isWord(word); });
    };

    Int64 depth = 0;
    bool is_complete = true;
    for (size_t i = 0; i < tokens.size(); ++i)
    {
        if (is_word(i, {"end"}))
        {
            /// `IF` can also be a function, so only its end is known.
            if (!is_word(i + 1, {"if", "loop", "repeat", "while"}))
                --depth;
            else if (depth == 0)
                is_complete = true;
        }
        else if (is_word(i, {"begin", "case"}) && (i == 0 || !is_word(i - 1, {"end"})))
            ++depth;
        else if (depth == 0 && tokens[i].isSymbol(';') && i + 1 < tokens.size() && !tokens[i + 1].isSymbol(';'))
            is_complete = false;
        else if (depth == 0 && i > 0 && is_word(i, {"create", "alter"}))
            return false;
    }
    return is_complete && depth == 0;
}

/// Whether the statement fills the table that it creates by a query.
bool isCreateTableFromQuery(const SetTokens & tokens)
{
    size_t pos = 0;
    while (pos < tokens.size() && !tokens[pos].isWord("table"))
        ++pos;
    if (pos >= 5)
        return false;

    for (++pos; pos < tokens.size(); ++pos)
    {
        if (tokens[pos].isWord("select") || tokens[pos].isWord("table"))
            return true;
        /// Not `VALUES LESS THAN` or `VALUES IN` of a partition.
        if (tokens[pos].isWord("values") && pos + 1 < tokens.size() && !tokens[pos + 1].isWord("less") && !tokens[pos + 1].isWord("in"))
            return true;
    }
    return false;
}

/// Apply a statement, or a part of it if `starts_statement` is false.
void applyStatement(const SetStatement & statement, bool starts_statement, MySQLDumpSession & session)
{
    const SetTokens & tokens = statement.tokens;
    if (tokens.empty())
        return;

    const SetToken & first = tokens[0];
    const bool is_definition = !starts_statement || first.isWord("create") || first.isWord("alter") || first.isWord("drop");
    for (size_t i = 0; is_definition && i < tokens.size(); ++i)
    {
        /// Not the `@` of `DEFINER = user@host`.
        if (tokens[i].isSymbol('@') && (i < 3 || !tokens[i - 3].isWord("definer")))
            session.has_program_with_variables = true;
    }

    /// MySQL restores `sql_mode` and `character_set_client` at the end of a stored program, so of the other statements only a prepared
    /// one can change them. Any query can assign user variables, also by a stored program that it runs.
    if (first.isWord("set") && starts_statement)
        applySetStatement(statement, session);
    else if (first.isWord("set"))
        forgetNamedSettings(tokens, session);
    else if (first.isWord("execute"))
        forgetSession(session);
    else if (is_definition ? isCreateTableFromQuery(tokens)
                           : !first.isWord("lock") && !first.isWord("unlock") && !first.isWord("use") && !first.isWord("commit"))
        session.variables.clear();
}

}

/// Read a versioned comment after its `/*!`, e.g. `/*!40101 SET NAMES utf8mb4 */`, and apply it.
/// `starts_statement` is false if its statement starts before it. Returns whether the text after it starts a statement.
static bool readVersionedComment(ReadBuffer & in, bool starts_statement, MySQLDumpSession & session)
{
    String code;
    while (code.size() < 6 && !in.eof() && isNumericASCII(*in.position()))
    {
        code.push_back(*in.position());
        ++in.position();
    }
    if (code.size() == 6 && !in.eof() && isWhitespaceASCII(*in.position()))
    {
        code.push_back(*in.position());
        ++in.position();
    }
    const auto [version_length, runs] = readCommentVersion(code);
    code.erase(0, version_length);

    copyStatement(in, &code, /*until_end_of_comment=*/ true, session.state);

    SetStatement statement = tokenizeSetStatement(code, /*inside_versioned_comment=*/ true, session.state);
    if (statement.tokens.empty())
        return starts_statement;

    skipWhitespaceIfAny(in);
    const bool ends_statement = in.eof() || checkChar(';', in);
    if (statement.tokens[0].isWord("set") && !ends_statement)
    {
        /// The statement goes on after the comment, e.g. `/*!40101 SET */ sql_mode = ''`, so the reader cannot tell what it does.
        forgetSession(session);
    }
    else
    {
        statement.certain = statement.certain && runs;
        applyStatement(statement, starts_statement, session);
    }
    return ends_statement || (starts_statement && !runs);
}

/// Read a `DELIMITER` command of the `mysql` client after its first word.
static void readDelimiter(ReadBuffer & in, MySQLDumpSession & session)
{
    String line;
    copyUntilEndOfLine(in, &line);
    boost::trim(line);
    line.resize(std::min(line.size(), line.find_first_of(" \t")));
    session.delimiter = line == ";" ? "" : line;
}

/// Read the rest of a statement after its first characters `text`, and apply it. Returns its text.
static String readStatement(ReadBuffer & in, String text, bool starts_statement, MySQLDumpSession & session)
{
    auto copy = [&](bool is_program)
    {
        return copyStatement(in, &text, /*until_end_of_comment=*/ false, session.state, nullptr, session.delimiter, is_program);
    };
    auto tokenize = [&] { return tokenizeSetStatement(text, /*inside_versioned_comment=*/ false, session.state); };

    StatementEnd end = copy(/*is_program=*/ false);
    SetStatement statement = tokenize();
    if (end == StatementEnd::Semicolon && !session.delimiter.empty() && isProgramDefinition(statement.tokens, starts_statement))
    {
        text.push_back(';');
        end = copy(/*is_program=*/ true);
        statement = tokenize();
        if (!isOneProgram(statement.tokens))
            forgetSession(session);
    }

    applyStatement(statement, starts_statement, session);
    if (end == StatementEnd::DelimiterCommand)
        readDelimiter(in, session);
    return text;
}

static String readWord(ReadBuffer & in)
{
    String word;
    while (!in.eof() && (isAlphaASCII(*in.position()) || *in.position() == '_'))
    {
        word += *in.position();
        ++in.position();
    }
    return word;
}

static bool skipUntilRowStartedWithOneOfKeywords(
    const UnorderedSetWithMemoryTracking<String> & keywords, ReadBuffer & in, String & keyword_out, MySQLDumpSession & session)
{
    bool starts_statement = true;
    while (true)
    {
        skipWhitespaceIfAny(in);

        if (in.eof())
            return false;

        /// A comment or a `SET` statement can be followed by another statement on the same line.
        if (checkChar('/', in))
        {
            if (!checkChar('*', in))
                readStatement(in, "/", starts_statement, session);
            else if (checkChar('!', in))
                starts_statement = readVersionedComment(in, starts_statement, session);
            else
                copyComment(in, nullptr);
        }
        else if (checkString("--", in) || checkChar('#', in))
            skipToNextLineOrEOF(in);
        else if (checkString("\\d", in))
            readDelimiter(in, session);
        else if (checkChar(';', in))
            starts_statement = true;
        else
        {
            const String keyword = boost::to_lower_copy(readWord(in));
            if ((in.eof() || isWhitespaceASCII(*in.position())) && keywords.contains(keyword))
            {
                keyword_out = keyword;

                /// Note that position in the buffer is located after keyword.
                return true;
            }

            if (keyword == "delimiter")
                readDelimiter(in, session);
            else
                readStatement(in, keyword, starts_statement, session);
            starts_statement = true;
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
                    ++i;
                    new_child->arguments->children.push_back(make_intrusive<ASTLiteral>(Int16(i)));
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

/// Skips modifiers between `INSERT`/`REPLACE` and `INTO` (e.g. `INSERT IGNORE INTO` from `mysqldump --insert-ignore`), and `INTO` itself.
static void skipInsertModifiersAndInto(ReadBuffer & in)
{
    while (true)
    {
        const String word = readWord(in);
        if (boost::iequals(word, "into"))
            return;

        if (!boost::iequals(word, "low_priority") && !boost::iequals(word, "delayed")
            && !boost::iequals(word, "high_priority") && !boost::iequals(word, "ignore"))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Unexpected word '{}' in INSERT/REPLACE query in MySQL dump: expected INTO or one of the modifiers "
                "LOW_PRIORITY, DELAYED, HIGH_PRIORITY, IGNORE", word);

        skipWhitespaceIfAny(in);
    }
}

static MySQLQueryType skipToInsertOrCreateQuery(
    String & table_name, ReadBuffer & in, bool skip_create_query, MySQLDumpSession & session)
{
    String current_table_name;
    String keyword;
    MySQLQueryType type = MySQLQueryType::NONE;
    /// In MySQL dumps INSERT queries might be replaced with REPLACE queries.
    UnorderedSetWithMemoryTracking<String> keywords = {"insert", "replace"};
    if (!skip_create_query)
        keywords.insert("create");

    while (true)
    {
        if (!skipUntilRowStartedWithOneOfKeywords(keywords, in, keyword, session))
            return MySQLQueryType::NONE;

        skipWhitespaceIfAny(in);
        if (keyword != "create")
        {
            skipInsertModifiersAndInto(in);
            type = MySQLQueryType::INSERT;
            if (session.has_program_with_variables)
                session.variables.clear();
        }
        else
        {
            /// Check that it's CREATE TABLE query.
            const String word = readWord(in);
            if (!boost::iequals(word, "table"))
            {
                readStatement(in, "create " + word, /*starts_statement=*/ true, session);
                continue;
            }
            type = MySQLQueryType::CREATE;
        }

        current_table_name = readTableName(in);
        if (table_name.empty())
            table_name = current_table_name;

        /// Note that now position in the buffer is located in CREATE/INSERT query after table name.
        if (current_table_name == table_name)
            return type;

        /// The keyword scan splits at spaces, so it must start at a statement: skip the rest of this one.
        if (type == MySQLQueryType::CREATE || !session.delimiter.empty())
        {
            readStatement(in, type == MySQLQueryType::CREATE ? "create table " : "insert ", /*starts_statement=*/ true, session);
            continue;
        }

        /// An `INSERT` can be large, so it is not copied.
        bool names_variable = false;
        copyStatement(in, nullptr, /*until_end_of_comment=*/ false, session.state, &names_variable);
        if (names_variable)
            session.variables.clear();
    }
}

static bool skipToInsertQuery(String & table_name, ReadBuffer & in, MySQLDumpSession & session)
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

static bool tryToExtractStructureFromCreateQuery(
    ReadBuffer & in, NamesAndTypesList & structure, NameSet * bit_columns, MySQLDumpSession & session)
{
    /// To extract structure from CREATE query we read it all into a string and parse using MySQLParser
    /// and then extract columns names and types from MySQLParser::ASTCreateDefines

    /// Now position is located in CREATE query after table name and we need to write the beginning of CREATE query.
    String create_query_str = "CREATE TABLE _dummy ";
    if (session.delimiter.empty())
        create_query_str += readUntilEndOfQuery(in);
    else
        create_query_str = readStatement(in, create_query_str, /*starts_statement=*/ true, session);
    MySQLParser::ParserCreateQuery parser;
    String error;
    const char * start = create_query_str.data();
    const char * end = create_query_str.data() + create_query_str.size();
    ASTPtr query = tryParseQuery(parser, start, end, error, false, "MySQL create query", false,
        DBMS_DEFAULT_MAX_QUERY_SIZE, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, true);
    if (!query)
    {
        /// `CREATE TABLE ... SELECT` can assign any user variable.
        if (Poco::toLower(create_query_str).contains("select"))
            session.variables.clear();
        return false;
    }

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

/// Read a quoted string as raw bytes. A `\` that is the second byte of a character is that byte, as in MySQL. The escapes are those of
/// ClickHouse's quoted strings, except `\Z` for the byte 0x1A, which mysqldump writes, where MySQL reads the `\` as the start of an
/// escape, and except in a BIT value, where an escape is one character and an unknown one is that character, as in MySQL.
static void readQuotedBytes(ReadBuffer & in, PaddedPODArray<UInt8> & bytes, bool is_bit_value, const MySQLDumpSessionState & state)
{
    const size_t start = bytes.size();
    auto check_size = [&](size_t size)
    {
        if (is_bit_value && size - start > sizeof(UInt64))
            throw Exception(ErrorCodes::INCORRECT_DATA, "A BIT value has more than {} bytes", sizeof(UInt64));
    };

    const bool decode_z = state.charset && state.backslash_escapes.value_or(false);
    const MySQLDumpCharset charset = state.charsetOrOther();
    NextByte next = NextByte::StartsCharacter;
    assertChar('\'', in);
    while (!in.eof())
    {
        char * pos = find_first_symbols<'\\', '\''>(in.position(), in.buffer().end());
        check_size(bytes.size() + (pos - in.position()));
        if (charset != MySQLDumpCharset::Other || next != NextByte::StartsCharacter)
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
        else if (next == NextByte::AfterLeadByte)
        {
            bytes.push_back('\\');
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
            const bool starts_escape = decode_z && nextByteAfter(charset, next, '\\') == NextByte::Escaped;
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
                    escape_copy[escape_size] = *in.position();
                    ++escape_size;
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

/// Skip a '...' string of a row.
static void skipQuotedString(ReadBuffer & in, const MySQLDumpSessionState & state)
{
    assertChar('\'', in);
    do
        copyQuotedString<'\''>(in, nullptr, state.backslash_escapes != false, state.charsetOrOther());
    while (checkChar('\'', in));
}

/// Skip the values of a row up to its closing `)`, which is not consumed. Parentheses inside quoted strings do not count.
static void skipRowValues(ReadBuffer & in, const MySQLDumpSessionState & state)
{
    size_t depth = 0;
    while (!in.eof())
    {
        char * pos = find_first_symbols<'\'', '(', ')'>(in.position(), in.buffer().end());
        in.position() = pos;
        if (pos == in.buffer().end())
            continue;

        if (*pos == '\'')
            skipQuotedString(in, state);
        else if (*pos == '(')
        {
            ++depth;
            ++in.position();
        }
        else if (depth == 0)
            return;
        else
        {
            --depth;
            ++in.position();
        }
    }
}

static void skipEndOfInsertQueryIfNeeded(ReadBuffer & in, String & table_name, MySQLDumpSession & session)
{
    skipWhitespaceIfAny(in);
    if (checkChar(';', in) || (!session.delimiter.empty() && checkString(session.delimiter, in)))
    {
        /// It means end of INSERT query, skip until data from
        /// next INSERT query into the same table or until EOF.
        if (skipToInsertQuery(table_name, in, session))
            skipToDataInInsertQuery(in);
    }
}

static void skipEndOfRow(ReadBuffer & in, String & table_name, MySQLDumpSession & session)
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
    MySQLDumpSession & session,
    const BlockNameMap * header_names = nullptr,
    NameSet * bit_columns = nullptr)
{
    auto type = skipToInsertOrCreateQuery(table_name, in, false, session);
    bool insert_query_present = type == MySQLQueryType::INSERT;
    if (type == MySQLQueryType::CREATE)
    {
        /// If we have CREATE query, we can extract columns names and types from it.
        /// `tryToExtractStructureFromCreateQuery` reads the CREATE query up to and including its `;`,
        /// so the next query must not be skipped: it can be the first INSERT query.
        if (tryToExtractStructureFromCreateQuery(in, structure_from_create, bit_columns, session))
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
    readFirstCreateAndInsertQueries(*in, table_name, structure_from_create, column_names, session, &column_indexes_by_names, &bit_columns);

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
    skipEndOfRow(*in, table_name, session);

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
        if (session.state.charsetOrOther() == MySQLDumpCharset::Other)
        {
            ValuesBlockInputFormat::skipToNextRow(in, 1, 0);
            skipEndOfInsertQueryIfNeeded(*in, table_name, session);
        }
        else
        {
            skipStartOfRow(*in);
            skipRowValues(*in, session.state);
            skipEndOfRow(*in, table_name, session);
        }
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
        readQuotedBytes(*in, quoted_value, /*is_bit_value=*/ true, session.state);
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

    if (format_settings.null_as_default && !canContainNull(*type))
        return SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(column, *in, format_settings, serialization, type.get());

    serialization->deserializeTextQuoted(column, *in, format_settings);
    return true;
}

void MySQLDumpRowInputFormat::readQuotedString(IColumn & column, size_t fixed_string_size)
{
    if (auto * low_cardinality_column = typeid_cast<ColumnLowCardinality *>(&column))
    {
        PaddedPODArray<UInt8> value;
        readQuotedBytes(*in, value, /*is_bit_value=*/ false, session.state);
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
        readQuotedBytes(*in, chars, /*is_bit_value=*/ false, session.state);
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
    skipBinaryIntroducerIfAny(*in);
    if (session.state.charsetOrOther() != MySQLDumpCharset::Other && !in->eof() && *in->position() == '\'')
    {
        skipQuotedString(*in, session.state);
        return;
    }
    NullOutput out;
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
    readFirstCreateAndInsertQueries(in, table_name, structure_from_create, names, session);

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
        if (session.state.charsetOrOther() != MySQLDumpCharset::Other && !in.eof() && *in.position() == '\'')
        {
            /// The inference reads the value with ClickHouse's escapes, so quote the bytes again.
            PaddedPODArray<UInt8> bytes;
            readQuotedBytes(in, bytes, /*is_bit_value=*/ false, session.state);
            value = quoteString(std::string_view(reinterpret_cast<const char *>(bytes.data()), bytes.size()));
        }
        else
            readQuotedField(value, in);
        auto type = tryInferDataTypeByEscapingRule(value, format_settings, FormatSettings::EscapingRule::Quoted);
        data_types.push_back(std::move(type));
    }
    skipEndOfRow(in, table_name, session);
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
    factory.markInputFormatIsText("MySQLDump");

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
