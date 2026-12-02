#include <Databases/MySQL/MySQLDDLParser.h>

#include <algorithm>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Core/MySQL/MySQLBinlogEvents.h>
#include <Poco/String.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_SYNTAX_ERROR;
}

namespace MySQLReplication
{

namespace
{

struct Token
{
    enum class Type : UInt8
    {
        End,
        /// A keyword or an identifier without quotes.
        Word,
        QuotedIdentifier,
        String,
        Number,
        Symbol,
    };

    Type type = Type::End;
    /// The value of an identifier or of a string literal without the quotes and the escapes; the text of the others.
    String value;
    /// A string with a character set before it (`_latin1'text'`): its bytes are of that character set, so it is not
    /// the text which `value` has.
    bool has_charset_introducer = false;
};

bool isIdentifierChar(char c)
{
    return isWordCharASCII(c) || c == '$' || static_cast<unsigned char>(c) >= 0x80;
}

/// Reads what is between the quotes; `pos` is after the opening quote and is left after the closing one.
String readQuoted(const char *& pos, const char * end, char quote, bool backslash_escapes)
{
    String res;
    while (pos < end)
    {
        const char c = *pos;
        if (c == quote)
        {
            /// A doubled quote is the quote itself.
            if (pos + 1 < end && pos[1] == quote)
            {
                res += quote;
                pos += 2;
                continue;
            }
            ++pos;
            return res;
        }

        if (c == '\\' && backslash_escapes && pos + 1 < end)
        {
            const char escaped = pos[1];
            switch (escaped)
            {
                case '0': res += '\0'; break;
                case 'b': res += '\b'; break;
                case 'n': res += '\n'; break;
                case 'r': res += '\r'; break;
                case 't': res += '\t'; break;
                case 'Z': res += '\x1a'; break;
                default: res += escaped; break;
            }
            pos += 2;
            continue;
        }

        res += c;
        ++pos;
    }

    throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Unterminated quoted string in a statement of MySQL");
}

VectorWithMemoryTracking<Token> tokenize(std::string_view query, UInt64 sql_mode, const StatementSource & source)
{
    const bool ansi_quotes = sql_mode & sql_mode_ansi_quotes;
    const bool backslash_escapes = !(sql_mode & sql_mode_no_backslash_escapes);
    /// The version of a comment whose content is executed has five digits, or six in MariaDB and in MySQL since 8.1
    /// (8.0 takes five digits and leaves the sixth one to the content).
    const bool version_of_six_digits = source.is_mariadb || source.version == 0 || source.version >= 80100;

    VectorWithMemoryTracking<Token> tokens;
    const char * pos = query.data();
    const char * end = pos + query.size();
    /// The strings which follow each other are one string: `'ab' 'cd'` is `'abcd'`.
    bool next_string_has_introducer = false;
    auto push_string = [&](String value, bool has_introducer)
    {
        if (!tokens.empty() && tokens.back().type == Token::Type::String)
        {
            tokens.back().value += value;
            tokens.back().has_charset_introducer |= has_introducer;
        }
        else
        {
            tokens.push_back({Token::Type::String, std::move(value), has_introducer});
        }
    };

    /// Inside of a comment whose content is executed: `/*! ... */`, `/*!50100 ... */` (with the version of the server
    /// since which it is executed), and `/*M! ... */` and `/*M!100100 ... */`, which is a comment for MySQL and
    /// is executed by MariaDB.
    ///
    /// The version is not compared with the one of the server. A server which does not execute the content replaces
    /// `!` with a space in the statement and writes the statement to the binary log so: `/*!999999 ... */` is there as
    /// `/* 999999 ... */`, and `/*M!999999 ... */` as `/*M 999999 ... */`. So what has `!` in the binary log
    /// has been executed (MySQL 5.7, 8.0, 8.4 and 9.7 and MariaDB 10.4 and 13.0 do so).
    bool in_executable_comment = false;

    while (pos < end)
    {
        const char c = *pos;

        if (isWhitespaceASCII(c) || c == '\0')
        {
            ++pos;
            continue;
        }

        if (c == '#')
        {
            while (pos < end && *pos != '\n')
                ++pos;
            continue;
        }

        if (c == '-' && pos + 1 < end && pos[1] == '-' && (pos + 2 == end || isWhitespaceASCII(pos[2]) || isControlASCII(pos[2])))
        {
            while (pos < end && *pos != '\n')
                ++pos;
            continue;
        }

        if (c == '/' && pos + 1 < end && pos[1] == '*')
        {
            const char * content = pos + 2;
            if (source.is_mariadb && content < end && *content == 'M')
                ++content;
            if (content < end && *content == '!')
            {
                ++content;
                size_t digits = 0;
                while (digits < 6 && content + digits < end && isNumericASCII(content[digits]))
                    ++digits;
                if (digits == 6 && !version_of_six_digits)
                    digits = 5;
                /// Less than five digits are not a version: they belong to the content.
                if (digits >= 5)
                    content += digits;
                pos = content;
                in_executable_comment = true;
                continue;
            }

            const char * close = pos + 2;
            while (close + 1 < end && !(close[0] == '*' && close[1] == '/'))
                ++close;
            pos = close + 1 < end ? close + 2 : end;
            continue;
        }

        if (in_executable_comment && c == '*' && pos + 1 < end && pos[1] == '/')
        {
            in_executable_comment = false;
            pos += 2;
            continue;
        }

        if (c == '`')
        {
            ++pos;
            tokens.push_back({Token::Type::QuotedIdentifier, readQuoted(pos, end, '`', false)});
            continue;
        }

        if (c == '"' && ansi_quotes)
        {
            ++pos;
            tokens.push_back({Token::Type::QuotedIdentifier, readQuoted(pos, end, '"', false)});
            continue;
        }

        if (c == '\'' || c == '"')
        {
            ++pos;
            push_string(readQuoted(pos, end, c, backslash_escapes), next_string_has_introducer);
            next_string_has_introducer = false;
            continue;
        }

        if (isIdentifierChar(c))
        {
            const char * word_end = pos;
            while (word_end < end && isIdentifierChar(*word_end))
                ++word_end;
            std::string_view word(pos, word_end - pos);

            /// Literals with a prefix: a hexadecimal one, a bit one, a national one and one with a character set.
            if (word_end < end && *word_end == '\'')
            {
                const bool is_hex = word == "x" || word == "X";
                const bool is_bit = word == "b" || word == "B";
                if (is_hex || is_bit || word == "n" || word == "N" || word.front() == '_')
                {
                    pos = word_end + 1;
                    String value = readQuoted(pos, end, '\'', backslash_escapes && !is_hex && !is_bit);
                    if (is_hex)
                    {
                        if (value.size() % 2 != 0 || !std::ranges::all_of(value, isHexDigit))
                            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Invalid hexadecimal literal in a statement of MySQL");
                        String bytes;
                        for (size_t i = 0; i < value.size(); i += 2)
                            bytes += static_cast<char>(unhex2(value.data() + i));
                        tokens.push_back({Token::Type::String, std::move(bytes)});
                    }
                    else if (is_bit)
                    {
                        /// The value of a bit literal as a number.
                        UInt64 number = 0;
                        for (char bit : value)
                        {
                            if (bit != '0' && bit != '1')
                                throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Invalid bit literal in a statement of MySQL");
                            number = (number << 1) | (bit - '0');
                        }
                        tokens.push_back({Token::Type::Number, std::to_string(number)});
                    }
                    else
                    {
                        push_string(std::move(value), word.front() == '_');
                    }
                    continue;
                }
            }

            pos = word_end;

            /// A character set before a string literal which is separated by a space: `_utf8mb4 'text'`.
            if (word.front() == '_' && word.size() > 1)
            {
                const char * next = pos;
                while (next < end && isWhitespaceASCII(*next))
                    ++next;
                if (next < end && *next == '\'')
                {
                    next_string_has_introducer = true;
                    continue;
                }
            }

            const bool all_digits = std::ranges::all_of(word, isNumericASCII);
            if (all_digits)
            {
                /// The fraction and the exponent of a number.
                const char * number_end = pos;
                if (number_end < end && *number_end == '.' && number_end + 1 < end && isNumericASCII(number_end[1]))
                {
                    ++number_end;
                    while (number_end < end && isNumericASCII(*number_end))
                        ++number_end;
                }
                String value(word);
                value.append(pos, number_end - pos);
                pos = number_end;
                tokens.push_back({Token::Type::Number, std::move(value)});
            }
            else if (word.size() > 2 && word[0] == '0' && (word[1] == 'x' || word[1] == 'X')
                && std::all_of(word.begin() + 2, word.end(), isHexDigit))
            {
                tokens.push_back({Token::Type::Number, String(word)});
            }
            else
            {
                tokens.push_back({Token::Type::Word, String(word)});
            }
            continue;
        }

        tokens.push_back({Token::Type::Symbol, String(1, c)});
        ++pos;
    }

    return tokens;
}


class TokenStream
{
public:
    explicit TokenStream(VectorWithMemoryTracking<Token> tokens_, UInt64 sql_mode_ = 0) : sql_mode(sql_mode_), tokens(std::move(tokens_)) {}

    /// The mode of the session which has executed the statement.
    UInt64 sql_mode = 0;
    /// `explicit_defaults_for_timestamp` of that session, if it is known.
    std::optional<bool> explicit_defaults_for_timestamp;

    [[nodiscard]] bool eof() const { return pos >= tokens.size(); }

    [[nodiscard]] const Token & peek(size_t offset = 0) const
    {
        static const Token end_token;
        return pos + offset < tokens.size() ? tokens[pos + offset] : end_token;
    }

    const Token & next()
    {
        const Token & res = peek();
        if (pos < tokens.size())
            ++pos;
        return res;
    }

    /// The names which stand where a table stands in a statement which reads or changes several tables: after `UPDATE`,
    /// `FROM`, `JOIN`, `INTO`, `TABLE`, `USING`, and after a comma in such a list. The aliases, the columns
    /// and the names of the common table expressions of the statement are not among them.
    [[nodiscard]] VectorWithMemoryTracking<TableName> getTableNames() const
    {
        auto is_name = [](const Token & token) { return token.type == Token::Type::Word || token.type == Token::Type::QuotedIdentifier; };
        auto is_symbol = [](const Token & token, char symbol)
        {
            return token.type == Token::Type::Symbol && token.value.size() == 1 && token.value[0] == symbol;
        };
        auto is_one_of = [](const Token & token, std::initializer_list<std::string_view> keywords)
        {
            return token.type == Token::Type::Word
                && std::ranges::any_of(keywords, [&](std::string_view keyword) { return equalsCaseInsensitive(token.value, keyword); });
        };

        /// `WITH name AS (...)` and `WITH name (columns) AS (...)`: the name is not a table in the rest of the statement.
        /// Such a name is after `WITH`, after `RECURSIVE` or after the comma which ends the previous expression.
        Strings expressions;
        for (size_t i = 1; i + 2 < tokens.size(); ++i)
        {
            if (!is_name(tokens[i]) || !(is_one_of(tokens[i - 1], {"WITH", "RECURSIVE"}) || is_symbol(tokens[i - 1], ',')))
                continue;

            size_t next = i + 1;
            if (is_symbol(tokens[next], '('))
            {
                /// The list of the columns: names and commas up to the closing parenthesis.
                ++next;
                while (next < tokens.size() && (is_name(tokens[next]) || is_symbol(tokens[next], ',')))
                    ++next;
                if (next >= tokens.size() || !is_symbol(tokens[next], ')'))
                    continue;
                ++next;
            }

            if (next + 1 < tokens.size() && is_one_of(tokens[next], {"AS"}) && is_symbol(tokens[next + 1], '('))
                expressions.push_back(tokens[i].value);
        }

        VectorWithMemoryTracking<TableName> names;
        /// Whether a comma is followed by one more table, here and outside of every open parenthesis.
        bool in_list = false;
        VectorWithMemoryTracking<bool> outer_lists;
        bool expect_table = false;

        for (size_t i = 0; i < tokens.size(); ++i)
        {
            const Token & token = tokens[i];

            if (is_symbol(token, '('))
            {
                outer_lists.push_back(in_list);
                in_list = false;
                expect_table = false;
            }
            else if (is_symbol(token, ')'))
            {
                if (!outer_lists.empty())
                {
                    in_list = outer_lists.back();
                    outer_lists.pop_back();
                }
                expect_table = false;
            }
            else if (is_symbol(token, ','))
            {
                expect_table = in_list;
            }
            else if (is_one_of(token, {"UPDATE", "FROM", "JOIN", "STRAIGHT_JOIN", "INTO", "TABLE", "USING"}))
            {
                in_list = true;
                expect_table = true;
            }
            else if (expect_table && is_one_of(token, {"LOW_PRIORITY", "IGNORE", "QUICK", "LATERAL", "ONLY"}))
            {
                /// A modifier before the table.
            }
            else if (expect_table && is_name(token))
            {
                TableName name;
                name.table = token.value;
                if (i + 2 < tokens.size() && is_symbol(tokens[i + 1], '.') && is_name(tokens[i + 2]))
                {
                    name.database = token.value;
                    name.table = tokens[i + 2].value;
                    i += 2;
                }

                /// A call of a function which gives a table (`JSON_TABLE(...)`) is not a table.
                const bool is_function = i + 1 < tokens.size() && is_symbol(tokens[i + 1], '(');
                const bool is_expression = name.database.empty() && std::ranges::find(expressions, name.table) != expressions.end();
                if (!is_function && !is_expression)
                    names.push_back(std::move(name));
                expect_table = false;
            }
            else
            {
                /// An alias, or a clause which ends the list of the tables.
                if (is_one_of(token, {"SET", "WHERE", "ON", "GROUP", "ORDER", "HAVING", "LIMIT", "VALUES", "VALUE", "SELECT", "WINDOW", "UNION"}))
                    in_list = false;
                expect_table = false;
            }
        }
        return names;
    }

    [[nodiscard]] bool isWord(std::string_view keyword, size_t offset = 0) const
    {
        const Token & token = peek(offset);
        return token.type == Token::Type::Word && equalsCaseInsensitive(token.value, keyword);
    }

    [[nodiscard]] bool isSymbol(char symbol, size_t offset = 0) const
    {
        const Token & token = peek(offset);
        return token.type == Token::Type::Symbol && token.value[0] == symbol;
    }

    bool accept(std::string_view keyword)
    {
        if (!isWord(keyword))
            return false;
        ++pos;
        return true;
    }

    bool acceptSymbol(char symbol)
    {
        if (!isSymbol(symbol))
            return false;
        ++pos;
        return true;
    }

    void expect(std::string_view keyword)
    {
        if (!accept(keyword))
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected {} before {}", keyword, describeCurrent());
    }

    void expectSymbol(char symbol)
    {
        if (!acceptSymbol(symbol))
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected '{}' before {}", symbol, describeCurrent());
    }

    String parseIdentifier(std::string_view what)
    {
        const Token & token = peek();
        if (token.type != Token::Type::Word && token.type != Token::Type::QuotedIdentifier)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected the name of {} before {}", what, describeCurrent());
        ++pos;
        return token.value;
    }

    /// The name of a character set or of a collation can be written as an identifier and as a string.
    String parseName(std::string_view what)
    {
        const Token & token = peek();
        if (token.type != Token::Type::Word && token.type != Token::Type::QuotedIdentifier && token.type != Token::Type::String)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected the name of {} before {}", what, describeCurrent());
        ++pos;
        return Poco::toLower(token.value);
    }

    TableName parseTableName()
    {
        TableName res;
        /// The deprecated form with a dot before the name of the table.
        acceptSymbol('.');
        res.table = parseTableNamePart();
        if (acceptSymbol('.'))
        {
            res.database = std::move(res.table);
            res.table = parseTableNamePart();
        }
        return res;
    }

    /// Skips a group in parentheses with everything inside. The current token must be the opening parenthesis.
    void skipParentheses()
    {
        expectSymbol('(');
        size_t depth = 1;
        while (depth > 0)
        {
            if (eof())
                throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Unbalanced parentheses in a statement of MySQL");
            if (isSymbol('('))
                ++depth;
            else if (isSymbol(')'))
                --depth;
            ++pos;
        }
    }

    /// Skips up to a comma or a closing parenthesis which is not inside of parentheses, or up to the end.
    void skipToSeparator()
    {
        while (!eof() && !isSymbol(',') && !isSymbol(')'))
        {
            if (isSymbol('('))
                skipParentheses();
            else
                ++pos;
        }
    }

    [[nodiscard]] String describeCurrent() const
    {
        const Token & token = peek();
        if (token.type == Token::Type::End)
            return "the end of the statement";
        return fmt::format("'{}'", token.value);
    }

private:
    String parseTableNamePart()
    {
        const Token & token = peek();
        /// After a dot a name can begin with a digit and look like a number.
        if (token.type != Token::Type::Word && token.type != Token::Type::QuotedIdentifier && token.type != Token::Type::Number)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected the name of a table before {}", describeCurrent());
        ++pos;
        return token.value;
    }

    VectorWithMemoryTracking<Token> tokens;
    size_t pos = 0;
};


String normalizeCharset(String charset)
{
    charset = Poco::toLower(charset);
    if (charset == "utf8")
        return "utf8mb3";
    return charset;
}

UInt32 parseUInt32(const Token & token, std::string_view what)
{
    if (token.type != Token::Type::Number || token.value.empty() || token.value.size() > 10
        || !std::ranges::all_of(token.value, isNumericASCII))
        throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected {} instead of '{}'", what, token.value);

    UInt64 res = 0;
    for (char c : token.value)
        res = res * 10 + static_cast<UInt64>(c - '0');
    if (res > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected {} instead of '{}'", what, token.value);
    return static_cast<UInt32>(res);
}

/// Reads the optional parameters of a type: up to two numbers in parentheses.
VectorWithMemoryTracking<UInt32> parseTypeParameters(TokenStream & tokens)
{
    VectorWithMemoryTracking<UInt32> res;
    if (!tokens.acceptSymbol('('))
        return res;

    while (true)
    {
        res.push_back(parseUInt32(tokens.next(), "a parameter of a data type"));
        if (tokens.acceptSymbol(','))
            continue;
        tokens.expectSymbol(')');
        break;
    }
    return res;
}

/// The modifiers of a numeric type.
void parseNumericModifiers(TokenStream & tokens, ColumnDataType & type)
{
    while (true)
    {
        if (tokens.accept("UNSIGNED") || tokens.accept("ZEROFILL"))
            type.is_unsigned = true;
        else if (!tokens.accept("SIGNED"))
            break;
    }
}

/// The modifiers of a character type. A binary character set turns the type into its binary counterpart.
void parseCharacterModifiers(TokenStream & tokens, ColumnDefinition & column)
{
    while (true)
    {
        if (tokens.accept("BINARY"))
        {
            /// A binary collation of the character set, not a binary type.
        }
        else if (tokens.accept("ASCII"))
        {
            column.charset = "latin1";
        }
        else if (tokens.accept("UNICODE"))
        {
            column.charset = "ucs2";
        }
        else if (tokens.accept("BYTE"))
        {
            column.charset = "binary";
        }
        else if (tokens.isWord("CHARACTER") && tokens.isWord("SET", 1))
        {
            tokens.next();
            tokens.next();
            column.charset = normalizeCharset(tokens.parseName("a character set"));
        }
        else if (tokens.isWord("CHAR") && tokens.isWord("SET", 1))
        {
            tokens.next();
            tokens.next();
            column.charset = normalizeCharset(tokens.parseName("a character set"));
        }
        else if (tokens.accept("CHARSET"))
        {
            column.charset = normalizeCharset(tokens.parseName("a character set"));
        }
        else if (tokens.accept("COLLATE"))
        {
            const String collation = tokens.parseName("a collation");
            if (column.charset.empty())
                column.charset = getCharsetOfCollation(collation);
        }
        else
        {
            break;
        }
    }
}

/// MySQL removes the spaces at the end of the values of `ENUM` and `SET` when a table is created or altered,
/// unless the character set of the column is binary: `ENUM('x ')` is `ENUM('x')`. A statement has them as they
/// are written. It is done when the character set of the column is known.
void removeTrailingSpacesOfValues(ColumnDefinition & column)
{
    if ((column.type.kind != ColumnDataType::Kind::Enum && column.type.kind != ColumnDataType::Kind::Set) || column.charset == "binary")
        return;

    for (auto & value : column.type.values)
        while (!value.empty() && value.back() == ' ')
            value.pop_back();
}

void makeBinaryIfCharsetIsBinary(ColumnDefinition & column)
{
    if (column.charset != "binary")
        return;

    switch (column.type.kind)
    {
        case ColumnDataType::Kind::Char:
            column.type.kind = ColumnDataType::Kind::Binary;
            break;
        case ColumnDataType::Kind::VarChar:
            column.type.kind = ColumnDataType::Kind::VarBinary;
            break;
        case ColumnDataType::Kind::Text:
            column.type.kind = ColumnDataType::Kind::Blob;
            break;
        default:
            return;
    }
    column.charset.clear();
}

Strings parseValueList(TokenStream & tokens)
{
    Strings values;
    tokens.expectSymbol('(');
    while (true)
    {
        const Token & token = tokens.next();
        if (token.type != Token::Type::String)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected a string in the list of the values of an ENUM or SET type");
        if (token.has_charset_introducer)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR,
                "A value of an ENUM or SET type is a string with a character set before it: what its text is, is not known here");
        values.push_back(token.value);
        if (tokens.acceptSymbol(','))
            continue;
        tokens.expectSymbol(')');
        break;
    }
    return values;
}

/// Parses a data type with its modifiers. `serial` is set for the `SERIAL` type, which is also a definition of a key.
void parseDataType(TokenStream & tokens, ColumnDefinition & column, bool & serial)
{
    using Kind = ColumnDataType::Kind;
    ColumnDataType & type = column.type;

    const Token & token = tokens.next();
    if (token.type != Token::Type::Word)
        throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected a data type instead of '{}'", token.value);

    const String name = Poco::toUpper(token.value);
    bool national = false;

    auto parse_integer = [&](Kind kind)
    {
        type.kind = kind;
        parseTypeParameters(tokens);
        parseNumericModifiers(tokens, type);
    };

    /// The largest size of a value of a `TEXT` or a `BLOB` type in bytes: this is what tells these types apart.
    /// `TEXT(n)` and `BLOB(n)` are the smallest types for `n` characters (taken as 4 bytes each) or bytes.
    auto get_capacity = [](std::string_view type_name, UInt64 requested_bytes) -> UInt32
    {
        if (type_name.starts_with("TINY"))
            return 255;
        if (type_name.starts_with("MEDIUM"))
            return 16777215;
        if (type_name.starts_with("LONG"))
            return 4294967295;
        if (requested_bytes == 0 || (requested_bytes > 255 && requested_bytes <= 65535))
            return 65535;
        if (requested_bytes <= 255)
            return 255;
        return requested_bytes <= 16777215 ? 16777215 : 4294967295;
    };

    auto parse_character = [&](Kind kind, UInt32 default_length)
    {
        type.kind = kind;
        auto parameters = parseTypeParameters(tokens);
        type.length = parameters.empty() ? default_length : parameters[0];
        if (national)
            column.charset = "utf8mb3";
        parseCharacterModifiers(tokens, column);
        makeBinaryIfCharsetIsBinary(column);
    };

    auto parse_temporal = [&](Kind kind)
    {
        type.kind = kind;
        auto parameters = parseTypeParameters(tokens);
        type.scale = parameters.empty() ? 0 : parameters[0];
        if (type.scale > 6)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Too large precision {} of a temporal type", type.scale);
    };

    if (name == "BOOL" || name == "BOOLEAN")
    {
        type.kind = Kind::TinyInt;
    }
    else if (name == "TINYINT" || name == "INT1")
    {
        parse_integer(Kind::TinyInt);
    }
    else if (name == "SMALLINT" || name == "INT2")
    {
        parse_integer(Kind::SmallInt);
    }
    else if (name == "MEDIUMINT" || name == "INT3" || name == "MIDDLEINT")
    {
        parse_integer(Kind::MediumInt);
    }
    else if (name == "INT" || name == "INTEGER" || name == "INT4")
    {
        parse_integer(Kind::Int);
    }
    else if (name == "BIGINT" || name == "INT8")
    {
        parse_integer(Kind::BigInt);
    }
    else if (name == "SERIAL")
    {
        type.kind = Kind::BigInt;
        type.is_unsigned = true;
        serial = true;
    }
    else if (name == "FLOAT" || name == "FLOAT4")
    {
        /// `FLOAT(p)` with a precision of more than 24 bits is `DOUBLE`; `FLOAT(M, D)` is `FLOAT`.
        auto parameters = parseTypeParameters(tokens);
        type.kind = (parameters.size() == 1 && parameters[0] > 24) ? Kind::Double : Kind::Float;
        /// With `(M, D)` the values are rounded to `D` digits after the point.
        if (parameters.size() == 2)
        {
            type.precision = parameters[0];
            type.scale = parameters[1];
        }
        parseNumericModifiers(tokens, type);
    }
    else if (name == "DOUBLE" || name == "REAL" || name == "FLOAT8")
    {
        /// `REAL` is `FLOAT` for a session with the `REAL_AS_FLOAT` mode.
        type.kind = name == "REAL" && (tokens.sql_mode & sql_mode_real_as_float) ? Kind::Float : Kind::Double;
        tokens.accept("PRECISION");
        auto parameters = parseTypeParameters(tokens);
        if (parameters.size() == 2)
        {
            type.precision = parameters[0];
            type.scale = parameters[1];
        }
        parseNumericModifiers(tokens, type);
    }
    else if (name == "DECIMAL" || name == "DEC" || name == "NUMERIC" || name == "FIXED")
    {
        type.kind = Kind::Decimal;
        auto parameters = parseTypeParameters(tokens);
        type.precision = parameters.empty() ? 10 : parameters[0];
        type.scale = parameters.size() < 2 ? 0 : parameters[1];
        if (type.precision == 0)
            type.precision = 10;
        if (type.precision > 65 || type.scale > 30 || type.scale > type.precision)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Invalid parameters of the type DECIMAL({}, {})", type.precision, type.scale);
        parseNumericModifiers(tokens, type);
    }
    else if (name == "DATE")
    {
        type.kind = Kind::Date;
    }
    else if (name == "DATETIME")
    {
        parse_temporal(Kind::DateTime);
    }
    else if (name == "TIMESTAMP")
    {
        parse_temporal(Kind::Timestamp);
    }
    else if (name == "TIME")
    {
        parse_temporal(Kind::Time);
    }
    else if (name == "YEAR")
    {
        type.kind = Kind::Year;
        parseTypeParameters(tokens);
    }
    else if (name == "CHAR" || name == "CHARACTER" || name == "NCHAR" || name == "NATIONAL" || name == "VARCHAR"
        || name == "VARCHARACTER" || name == "NVARCHAR")
    {
        national = name == "NCHAR" || name == "NATIONAL" || name == "NVARCHAR";
        bool varying = name == "VARCHAR" || name == "VARCHARACTER" || name == "NVARCHAR";

        if (name == "NATIONAL")
        {
            if (tokens.accept("VARCHAR") || tokens.accept("VARCHARACTER"))
                varying = true;
            else if (!tokens.accept("CHAR") && !tokens.accept("CHARACTER"))
                throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected a character type after NATIONAL");
        }
        else if (name == "NCHAR" && (tokens.accept("VARCHAR") || tokens.accept("VARCHARACTER")))
        {
            varying = true;
        }

        if (tokens.accept("VARYING"))
            varying = true;

        if (!varying && tokens.accept("BYTE"))
        {
            type.kind = Kind::Binary;
            auto parameters = parseTypeParameters(tokens);
            type.length = parameters.empty() ? 1 : parameters[0];
        }
        else
        {
            parse_character(varying ? Kind::VarChar : Kind::Char, 1);
        }
    }
    else if (name == "TINYTEXT" || name == "TEXT" || name == "MEDIUMTEXT" || name == "LONGTEXT")
    {
        parse_character(Kind::Text, 0);
        type.length = get_capacity(name, static_cast<UInt64>(type.length) * 4);
    }
    else if (name == "LONG")
    {
        /// `LONG`, `LONG VARCHAR` and `LONG CHAR VARYING` are `MEDIUMTEXT`; `LONG VARBINARY` is `MEDIUMBLOB`.
        if (tokens.accept("VARBINARY"))
        {
            type.kind = Kind::Blob;
            type.length = get_capacity("MEDIUM", 0);
        }
        else
        {
            if (!tokens.accept("VARCHAR") && !tokens.accept("VARCHARACTER") && (tokens.accept("CHAR") || tokens.accept("CHARACTER")))
                tokens.accept("VARYING");
            parse_character(Kind::Text, 0);
            type.length = get_capacity("MEDIUM", 0);
        }
    }
    else if (name == "BINARY")
    {
        type.kind = Kind::Binary;
        auto parameters = parseTypeParameters(tokens);
        type.length = parameters.empty() ? 1 : parameters[0];
    }
    else if (name == "VARBINARY")
    {
        type.kind = Kind::VarBinary;
        auto parameters = parseTypeParameters(tokens);
        type.length = parameters.empty() ? 0 : parameters[0];
    }
    else if (name == "TINYBLOB" || name == "BLOB" || name == "MEDIUMBLOB" || name == "LONGBLOB")
    {
        type.kind = Kind::Blob;
        auto parameters = parseTypeParameters(tokens);
        type.length = get_capacity(name, parameters.empty() ? 0 : parameters[0]);
    }
    else if (name == "BIT")
    {
        type.kind = Kind::Bit;
        auto parameters = parseTypeParameters(tokens);
        type.length = parameters.empty() ? 1 : parameters[0];
        if (type.length == 0 || type.length > 64)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Invalid length {} of the type BIT", type.length);
    }
    else if (name == "ENUM" || name == "SET")
    {
        type.kind = name == "ENUM" ? Kind::Enum : Kind::Set;
        type.values = parseValueList(tokens);
        if (type.kind == Kind::Set && type.values.size() > 64)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Too many values ({}) of the type SET", type.values.size());
        parseCharacterModifiers(tokens, column);
    }
    else if (name == "JSON")
    {
        type.kind = Kind::JSON;
    }
    else if (name == "GEOMETRY" || name == "POINT" || name == "LINESTRING" || name == "POLYGON" || name == "MULTIPOINT"
        || name == "MULTILINESTRING" || name == "MULTIPOLYGON" || name == "GEOMETRYCOLLECTION" || name == "GEOMCOLLECTION")
    {
        type.kind = Kind::Geometry;
    }
    else if (name == "VECTOR")
    {
        type.kind = Kind::Vector;
        auto parameters = parseTypeParameters(tokens);
        type.length = parameters.empty() ? 2048 : parameters[0];
    }
    else if (name == "UUID")
    {
        type.kind = Kind::UUID;
    }
    else if (name == "INET4")
    {
        type.kind = Kind::Inet4;
    }
    else if (name == "INET6")
    {
        type.kind = Kind::Inet6;
    }
    else
    {
        throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Unknown data type {} of MySQL", token.value);
    }
}

struct ParsedColumn
{
    ColumnDefinition definition;
    ColumnDefaultValue column_default;
    bool has_null_attribute = false;
    /// A `TIMESTAMP` column without `NULL` and without `NOT NULL`, of a session whose `explicit_defaults_for_timestamp`
    /// is not known.
    bool nullability_is_unknown = false;
    bool primary_key = false;
    bool unique = false;
};

/// Parses the value of a `DEFAULT` or `ON UPDATE` clause.
ColumnDefaultValue parseDefaultValue(TokenStream & tokens)
{
    ColumnDefaultValue res;

    if (tokens.isSymbol('('))
    {
        tokens.skipParentheses();
        res.kind = ColumnDefaultValue::Kind::Expression;
        return res;
    }

    String sign;
    if (tokens.isSymbol('-'))
        sign = "-";
    if (tokens.isSymbol('-') || tokens.isSymbol('+'))
        tokens.next();

    const Token & token = tokens.next();
    switch (token.type)
    {
        case Token::Type::String:
            if (token.has_charset_introducer)
            {
                /// The bytes of the string are of another character set than the text of the statement.
                res.kind = ColumnDefaultValue::Kind::Expression;
            }
            else
            {
                res.kind = ColumnDefaultValue::Kind::Literal;
                res.value = token.value;
                res.is_string = true;
            }
            break;
        case Token::Type::Number:
            /// A hexadecimal number is a string of bytes or a number depending on the context: leave it to MySQL.
            if (token.value.size() > 1 && (token.value[1] == 'x' || token.value[1] == 'X'))
            {
                res.kind = ColumnDefaultValue::Kind::Expression;
            }
            else
            {
                res.kind = ColumnDefaultValue::Kind::Literal;
                res.value = sign + token.value;
            }
            break;
        case Token::Type::Word:
            if (equalsCaseInsensitive(token.value, "NULL"))
            {
                res.kind = ColumnDefaultValue::Kind::Null;
            }
            else if (equalsCaseInsensitive(token.value, "TRUE") || equalsCaseInsensitive(token.value, "FALSE"))
            {
                res.kind = ColumnDefaultValue::Kind::Literal;
                res.value = equalsCaseInsensitive(token.value, "TRUE") ? "1" : "0";
            }
            else if (equalsCaseInsensitive(token.value, "CURRENT_TIMESTAMP") || equalsCaseInsensitive(token.value, "NOW")
                || equalsCaseInsensitive(token.value, "LOCALTIME") || equalsCaseInsensitive(token.value, "LOCALTIMESTAMP"))
            {
                res.kind = ColumnDefaultValue::Kind::CurrentTimestamp;
            }
            else
            {
                res.kind = ColumnDefaultValue::Kind::Expression;
            }
            break;
        default:
            res.kind = ColumnDefaultValue::Kind::Expression;
            break;
    }

    /// A call of a function, such as `CURRENT_TIMESTAMP(6)`.
    if (tokens.isSymbol('('))
        tokens.skipParentheses();

    return res;
}

/// Parses the definition of a column after its name: the type and the attributes, up to a comma or a closing
/// parenthesis which is not inside of parentheses, or up to the position of the column in an `ALTER` statement.
ParsedColumn parseColumnDefinition(TokenStream & tokens, String name, bool in_alter)
{
    ParsedColumn res;
    res.definition.name = std::move(name);

    bool serial = false;
    bool has_not_null_attribute = false;
    parseDataType(tokens, res.definition, serial);
    if (serial)
    {
        res.definition.nullable = false;
        res.unique = true;
        res.column_default.is_auto_increment = true;
    }

    while (!tokens.eof() && !tokens.isSymbol(',') && !tokens.isSymbol(')'))
    {
        if (in_alter && (tokens.isWord("FIRST") || tokens.isWord("AFTER")))
            break;

        if (tokens.isSymbol('('))
        {
            tokens.skipParentheses();
        }
        else if (tokens.accept("NOT"))
        {
            if (tokens.accept("NULL"))
            {
                res.definition.nullable = false;
                has_not_null_attribute = true;
            }
        }
        else if (tokens.accept("NULL"))
        {
            res.definition.nullable = true;
            res.has_null_attribute = true;
        }
        else if (tokens.accept("DEFAULT"))
        {
            res.column_default = parseDefaultValue(tokens);
        }
        else if (tokens.isWord("ON") && tokens.isWord("UPDATE", 1))
        {
            tokens.next();
            tokens.next();
            parseDefaultValue(tokens);
        }
        else if (tokens.accept("GENERATED") || (tokens.isWord("AS") && tokens.isSymbol('(', 1)))
        {
            /// `[GENERATED ALWAYS] AS (expression)`: the values of the column are calculated by MySQL.
            tokens.accept("ALWAYS");
            tokens.accept("AS");
            if (tokens.isSymbol('('))
                tokens.skipParentheses();
            res.column_default.kind = ColumnDefaultValue::Kind::Expression;
        }
        else if (tokens.accept("AUTO_INCREMENT"))
        {
            res.definition.nullable = false;
            res.column_default.is_auto_increment = true;
        }
        else if (tokens.accept("PRIMARY"))
        {
            tokens.accept("KEY");
            res.primary_key = true;
        }
        else if (tokens.accept("KEY"))
        {
            res.primary_key = true;
        }
        else if (tokens.accept("UNIQUE"))
        {
            tokens.accept("KEY");
            res.unique = true;
        }
        else if (tokens.accept("COMMENT"))
        {
            tokens.next();
        }
        else if (((tokens.isWord("CHARACTER") || tokens.isWord("CHAR")) && tokens.isWord("SET", 1)) || tokens.isWord("CHARSET")
            || tokens.isWord("COLLATE"))
        {
            parseCharacterModifiers(tokens, res.definition);
            makeBinaryIfCharsetIsBinary(res.definition);
        }
        else if (tokens.accept("SERIAL"))
        {
            /// `SERIAL DEFAULT VALUE` is `NOT NULL AUTO_INCREMENT UNIQUE`.
            tokens.accept("DEFAULT");
            tokens.accept("VALUE");
            res.definition.nullable = false;
            res.unique = true;
            res.column_default.is_auto_increment = true;
        }
        else if (tokens.accept("REFERENCES"))
        {
            tokens.parseTableName();
            if (tokens.isSymbol('('))
                tokens.skipParentheses();

            while (true)
            {
                if (tokens.accept("MATCH"))
                {
                    tokens.next();
                }
                else if (tokens.isWord("ON") && (tokens.isWord("DELETE", 1) || tokens.isWord("UPDATE", 1)))
                {
                    tokens.next();
                    tokens.next();
                    /// `RESTRICT`, `CASCADE`, `SET NULL`, `SET DEFAULT`, `NO ACTION`.
                    if (tokens.accept("SET") || tokens.accept("NO"))
                        tokens.next();
                    else
                        tokens.next();
                }
                else
                {
                    break;
                }
            }
        }
        else
        {
            /// The attributes which do not matter, and the values of them.
            tokens.next();
        }
    }

    if (res.primary_key)
        res.definition.nullable = false;

    /// A `TIMESTAMP` column without `NULL` is not nullable for a session without `explicit_defaults_for_timestamp`.
    if (res.definition.type.kind == ColumnDataType::Kind::Timestamp && res.definition.nullable
        && !res.has_null_attribute && !has_not_null_attribute)
    {
        if (!tokens.explicit_defaults_for_timestamp)
            res.nullability_is_unknown = true;
        else if (!*tokens.explicit_defaults_for_timestamp)
            res.definition.nullable = false;
    }

    return res;
}

/// Parses the list of the columns of a key. Returns false if some part of the key is an expression
/// (such a key does not identify the rows by the values of the columns).
bool parseKeyColumns(TokenStream & tokens, Strings & columns)
{
    bool only_columns = true;
    tokens.expectSymbol('(');
    while (true)
    {
        if (tokens.isSymbol('('))
        {
            tokens.skipParentheses();
            only_columns = false;
        }
        else
        {
            columns.push_back(tokens.parseIdentifier("a column of a key"));
            /// The length of the prefix.
            if (tokens.isSymbol('('))
                tokens.skipParentheses();
        }

        if (!tokens.accept("ASC"))
            tokens.accept("DESC");

        if (tokens.acceptSymbol(','))
            continue;
        tokens.expectSymbol(')');
        break;
    }
    return only_columns;
}

/// Skips the optional name of an index and its type (`USING BTREE`), up to the list of the columns.
String parseIndexNameAndType(TokenStream & tokens)
{
    String name;
    if (!tokens.isSymbol('(') && !tokens.isWord("USING"))
        name = tokens.parseIdentifier("an index");
    if (tokens.accept("USING"))
        tokens.next();
    return name;
}

struct UniqueKey
{
    String name;
    Strings columns;
};

void parseCreateDefinitions(TokenStream & tokens, Statement & statement)
{
    Strings primary_key;
    bool has_primary_key = false;
    VectorWithMemoryTracking<UniqueKey> unique_keys;

    tokens.expectSymbol('(');
    while (true)
    {
        if (tokens.accept("CONSTRAINT"))
        {
            /// The optional name of the constraint.
            if (!tokens.isWord("PRIMARY") && !tokens.isWord("UNIQUE") && !tokens.isWord("FOREIGN") && !tokens.isWord("CHECK"))
                tokens.parseIdentifier("a constraint");
        }

        if (tokens.isWord("PRIMARY") && tokens.isWord("KEY", 1))
        {
            tokens.next();
            tokens.next();
            parseIndexNameAndType(tokens);
            if (!parseKeyColumns(tokens, primary_key))
                throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "A primary key cannot have an expression as its part");
            has_primary_key = true;
            tokens.skipToSeparator();
        }
        else if (tokens.isWord("UNIQUE") && tokens.peek(1).type != Token::Type::End)
        {
            tokens.next();
            if (!tokens.accept("KEY"))
                tokens.accept("INDEX");
            UniqueKey key;
            key.name = parseIndexNameAndType(tokens);
            const bool only_columns = parseKeyColumns(tokens, key.columns);
            if (key.name.empty() && !key.columns.empty())
                key.name = key.columns.front();
            if (only_columns)
                unique_keys.push_back(std::move(key));
            tokens.skipToSeparator();
        }
        else if (tokens.isWord("INDEX") || tokens.isWord("KEY") || tokens.isWord("FULLTEXT") || tokens.isWord("SPATIAL")
            || tokens.isWord("FOREIGN") || tokens.isWord("CHECK") || (tokens.isWord("PERIOD") && tokens.isWord("FOR", 1)))
        {
            tokens.skipToSeparator();
        }
        else
        {
            String name = tokens.parseIdentifier("a column");
            ParsedColumn column = parseColumnDefinition(tokens, std::move(name), false);
            if (column.primary_key)
            {
                primary_key = {column.definition.name};
                has_primary_key = true;
            }
            if (column.unique)
                unique_keys.push_back(UniqueKey{.name = column.definition.name, .columns = {column.definition.name}});
            statement.has_timestamp_with_unknown_nullability |= column.nullability_is_unknown;
            statement.columns.push_back(std::move(column.definition));
        }

        if (tokens.acceptSymbol(','))
            continue;
        tokens.expectSymbol(')');
        break;
    }

    auto find_column = [&](const String & name) -> ColumnDefinition *
    {
        for (auto & column : statement.columns)
            if (equalsCaseInsensitive(column.name, name))
                return &column;
        return nullptr;
    };

    if (has_primary_key)
    {
        for (auto & name : primary_key)
        {
            auto * column = find_column(name);
            if (!column)
                throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "The column {} of the primary key is not in the table", name);
            /// The columns of the primary key are not nullable even if they are not declared so.
            column->nullable = false;
            name = column->name;
        }
        statement.key_columns = std::move(primary_key);
        statement.key_name = "PRIMARY";
        return;
    }

    for (auto & key : unique_keys)
    {
        bool usable = !key.columns.empty();
        for (auto & name : key.columns)
        {
            auto * column = find_column(name);
            if (!column || column->nullable)
            {
                usable = false;
                break;
            }
            name = column->name;
        }

        if (usable)
        {
            statement.key_columns = std::move(key.columns);
            statement.key_name = std::move(key.name);
            return;
        }
    }
}

/// Parses `[DEFAULT] CHARACTER SET [=] name` and `[DEFAULT] COLLATE [=] name`. Returns false if it is something else.
bool tryParseDefaultCharset(TokenStream & tokens, String & charset)
{
    size_t offset = tokens.isWord("DEFAULT") ? 1 : 0;

    if ((tokens.isWord("CHARACTER", offset) || tokens.isWord("CHAR", offset)) && tokens.isWord("SET", offset + 1))
    {
        for (size_t i = 0; i < offset + 2; ++i)
            tokens.next();
        tokens.acceptSymbol('=');
        charset = normalizeCharset(tokens.parseName("a character set"));
        return true;
    }

    if (tokens.isWord("CHARSET", offset))
    {
        for (size_t i = 0; i < offset + 1; ++i)
            tokens.next();
        tokens.acceptSymbol('=');
        charset = normalizeCharset(tokens.parseName("a character set"));
        return true;
    }

    if (tokens.isWord("COLLATE", offset))
    {
        for (size_t i = 0; i < offset + 1; ++i)
            tokens.next();
        tokens.acceptSymbol('=');
        const String collation = tokens.parseName("a collation");
        /// A character set which is specified explicitly wins.
        if (charset.empty())
            charset = getCharsetOfCollation(collation);
        return true;
    }

    return false;
}

void parseCreateTable(TokenStream & tokens, Statement & statement)
{
    if (tokens.accept("IF"))
    {
        tokens.expect("NOT");
        tokens.expect("EXISTS");
        statement.if_not_exists = true;
    }

    statement.table = tokens.parseTableName();
    statement.kind = Statement::Kind::CreateTable;

    if (tokens.accept("LIKE"))
    {
        statement.like_table = tokens.parseTableName();
        return;
    }

    if (tokens.isSymbol('('))
    {
        if (tokens.isWord("LIKE", 1))
        {
            tokens.next();
            tokens.next();
            statement.like_table = tokens.parseTableName();
            return;
        }

        if (tokens.isWord("SELECT", 1) || tokens.isWord("WITH", 1) || tokens.isSymbol('(', 1))
        {
            statement.as_select = true;
            return;
        }

        parseCreateDefinitions(tokens, statement);
    }

    /// The options of the table, the partitioning and the query for the data.
    while (!tokens.eof())
    {
        if (tryParseDefaultCharset(tokens, statement.charset))
            continue;

        if (tokens.isSymbol('('))
        {
            tokens.skipParentheses();
            continue;
        }

        /// `CREATE TABLE ... SELECT` and `CREATE TABLE ... AS SELECT`, with the optional `IGNORE` and `REPLACE`.
        /// `REPLACE` and `IGNORE` are not options of a table; `AS` is not either.
        if (tokens.isWord("SELECT") || tokens.isWord("AS") || tokens.isWord("WITH") || tokens.isWord("TABLE")
            || tokens.isWord("VALUES"))
        {
            /// `WITH SYSTEM VERSIONING` of MariaDB is an option of the table.
            if (tokens.isWord("WITH") && tokens.isWord("SYSTEM", 1))
            {
                tokens.next();
                continue;
            }
            statement.as_select = true;
            break;
        }

        /// Since MySQL 8.0.21 a `CREATE TABLE ... SELECT` is written to the binary log as the definition of the table
        /// with this ending, and the rows follow as events.
        if (tokens.isWord("START") && tokens.isWord("TRANSACTION", 1))
            break;

        tokens.next();
    }

    /// Without a list of columns the structure is the result of the query.
    if (statement.columns.empty() && !statement.like_table)
        statement.as_select = true;
}

/// Parses the identifier of an XA transaction and returns it in the form of `XAPrepareEvent::xid`.
String parseXID(TokenStream & tokens)
{
    auto parse_part = [&]() -> String
    {
        const Token & token = tokens.next();
        if (token.type == Token::Type::String)
            return token.value;

        /// A hexadecimal number: 0x...
        if (token.type == Token::Type::Number && token.value.size() > 2 && token.value.size() % 2 == 0
            && token.value[0] == '0' && (token.value[1] == 'x' || token.value[1] == 'X'))
        {
            String bytes;
            for (size_t i = 2; i < token.value.size(); i += 2)
                bytes += static_cast<char>(unhex2(token.value.data() + i));
            return bytes;
        }

        throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Invalid identifier of an XA transaction: '{}'", token.value);
    };

    String gtrid = parse_part();
    String bqual;
    UInt32 format_id = 1;
    if (tokens.acceptSymbol(','))
    {
        bqual = parse_part();
        if (tokens.acceptSymbol(','))
            format_id = parseUInt32(tokens.next(), "the format of an identifier of an XA transaction");
    }

    return formatXID(gtrid, bqual, format_id);
}

/// The beginnings of the clauses of `ALTER TABLE` which do not change what matters for the replication.
const UnorderedSetWithMemoryTracking<std::string_view> & getIgnoredAlterClauses()
{
    static const UnorderedSetWithMemoryTracking<std::string_view> clauses
    {
        "ALGORITHM", "LOCK", "FORCE", "ORDER", "ENABLE", "DISABLE", "WITH", "WITHOUT", "VALIDATION", "NOWAIT", "WAIT",
        /// Operations with partitions which keep the rows.
        "COALESCE", "REORGANIZE", "ANALYZE", "CHECK", "OPTIMIZE", "REBUILD", "REPAIR", "REMOVE", "PARTITION", "PARTITIONS",
        "UPGRADE", "SECONDARY_LOAD", "SECONDARY_UNLOAD",
        /// Options of the table.
        "ENGINE", "AUTO_INCREMENT", "AVG_ROW_LENGTH", "CHECKSUM", "COMMENT", "COMPRESSION", "CONNECTION", "DATA", "INDEX",
        "DELAY_KEY_WRITE", "ENCRYPTION", "ENGINE_ATTRIBUTE", "INSERT_METHOD", "KEY_BLOCK_SIZE", "MAX_ROWS", "MIN_ROWS",
        "PACK_KEYS", "PASSWORD", "ROW_FORMAT", "SECONDARY_ENGINE", "SECONDARY_ENGINE_ATTRIBUTE", "STATS_AUTO_RECALC",
        "STATS_PERSISTENT", "STATS_SAMPLE_PAGES", "TABLESPACE", "STORAGE", "UNION", "AUTOEXTEND_SIZE", "START",
        /// Options of the table of MariaDB.
        "PAGE_CHECKSUM", "PAGE_COMPRESSED", "PAGE_COMPRESSION_LEVEL", "TRANSACTIONAL", "IETF_QUOTES", "SEQUENCE",
        "ENCRYPTED", "ENCRYPTION_KEY_ID", "TABLE_CHECKSUM",
    };
    return clauses;
}

AlterAction makeKeyChange(String description, String dropped_key = {})
{
    AlterAction action;
    action.kind = AlterAction::Kind::ChangeKey;
    action.description = std::move(description);
    action.dropped_key = std::move(dropped_key);
    return action;
}

AlterAction makeDataChange(String description)
{
    AlterAction action;
    action.kind = AlterAction::Kind::ChangeData;
    action.description = std::move(description);
    return action;
}

void parseColumnPosition(TokenStream & tokens, AlterAction & action)
{
    if (tokens.accept("FIRST"))
    {
        action.position = AlterAction::Position::First;
    }
    else if (tokens.accept("AFTER"))
    {
        action.position = AlterAction::Position::After;
        action.after_column = tokens.parseIdentifier("a column");
    }
}

bool acceptIfExists(TokenStream & tokens)
{
    if (tokens.isWord("IF") && tokens.isWord("EXISTS", 1))
    {
        tokens.next();
        tokens.next();
        return true;
    }
    return false;
}

bool acceptIfNotExists(TokenStream & tokens)
{
    if (tokens.isWord("IF") && tokens.isWord("NOT", 1) && tokens.isWord("EXISTS", 2))
    {
        tokens.next();
        tokens.next();
        tokens.next();
        return true;
    }
    return false;
}

/// Skips the rest of a clause of `ALTER TABLE`: up to a comma which is not inside of parentheses.
void skipAlterClause(TokenStream & tokens)
{
    while (!tokens.eof() && !tokens.isSymbol(','))
    {
        if (tokens.isSymbol('('))
            tokens.skipParentheses();
        else
            tokens.next();
    }
}

void parseAlterClause(TokenStream & tokens, Statement & statement)
{
    auto & actions = statement.actions;

    if (tokens.accept("ADD"))
    {
        const bool is_column = tokens.accept("COLUMN");

        if (!is_column)
        {
            /// A column can be named as one of these words only in quotes,
            /// so that such a word without quotes begins a definition of something else.
            bool has_constraint = false;
            if (tokens.accept("CONSTRAINT"))
            {
                has_constraint = true;
                /// The optional name of the constraint.
                if (!tokens.isWord("PRIMARY") && !tokens.isWord("UNIQUE") && !tokens.isWord("FOREIGN") && !tokens.isWord("CHECK"))
                    tokens.parseIdentifier("a constraint");
            }

            if (tokens.isWord("PRIMARY") && tokens.isWord("KEY", 1))
            {
                actions.push_back(makeKeyChange("ADD PRIMARY KEY"));
                skipAlterClause(tokens);
                return;
            }

            if (tokens.isWord("UNIQUE"))
            {
                actions.push_back(makeKeyChange("ADD UNIQUE KEY"));
                skipAlterClause(tokens);
                return;
            }

            if (has_constraint || tokens.isWord("INDEX") || tokens.isWord("KEY") || tokens.isWord("FULLTEXT") || tokens.isWord("SPATIAL")
                || tokens.isWord("FOREIGN") || tokens.isWord("CHECK") || tokens.isWord("PARTITION")
                || (tokens.isWord("PERIOD") && tokens.isWord("FOR", 1)) || (tokens.isWord("SYSTEM") && tokens.isWord("VERSIONING", 1)))
            {
                skipAlterClause(tokens);
                return;
            }
        }

        const bool if_not_exists = acceptIfNotExists(tokens);

        if (tokens.acceptSymbol('('))
        {
            /// Several columns: they are added at the end.
            while (true)
            {
                /// An index can be defined in the list too.
                if (tokens.isWord("INDEX") || tokens.isWord("KEY") || tokens.isWord("UNIQUE") || tokens.isWord("PRIMARY")
                    || tokens.isWord("FULLTEXT") || tokens.isWord("SPATIAL") || tokens.isWord("CONSTRAINT") || tokens.isWord("FOREIGN")
                    || tokens.isWord("CHECK"))
                {
                    if (tokens.isWord("PRIMARY") || tokens.isWord("UNIQUE") || tokens.isWord("CONSTRAINT"))
                        actions.push_back(makeKeyChange("ADD KEY"));
                    tokens.skipToSeparator();
                }
                else
                {
                    String name = tokens.parseIdentifier("a column");
                    ParsedColumn column = parseColumnDefinition(tokens, std::move(name), false);
                    if (column.primary_key || column.unique)
                        actions.push_back(makeKeyChange("ADD KEY"));
                    AlterAction action;
        action.kind = AlterAction::Kind::AddColumn;
                    action.column_name = column.definition.name;
                    action.column = std::move(column.definition);
                    action.column_default = std::move(column.column_default);
                    action.column_has_null_attribute = column.has_null_attribute;
                    action.if_exists = if_not_exists;
                    actions.push_back(std::move(action));
                }

                if (tokens.acceptSymbol(','))
                    continue;
                tokens.expectSymbol(')');
                break;
            }
            return;
        }

        String name = tokens.parseIdentifier("a column");
        ParsedColumn column = parseColumnDefinition(tokens, std::move(name), true);
        if (column.primary_key || column.unique)
            actions.push_back(makeKeyChange("ADD KEY"));

        AlterAction action;
        action.kind = AlterAction::Kind::AddColumn;
        action.column_name = column.definition.name;
        action.column = std::move(column.definition);
        action.column_default = std::move(column.column_default);
        action.column_has_null_attribute = column.has_null_attribute;
        action.if_exists = if_not_exists;
        parseColumnPosition(tokens, action);
        actions.push_back(std::move(action));
        return;
    }

    if (tokens.accept("DROP"))
    {
        if (tokens.accept("PRIMARY"))
        {
            tokens.expect("KEY");
            actions.push_back(makeKeyChange("DROP PRIMARY KEY", "PRIMARY"));
            return;
        }

        if (tokens.accept("INDEX") || tokens.accept("KEY") || tokens.accept("CONSTRAINT"))
        {
            acceptIfExists(tokens);
            String name = tokens.parseIdentifier("an index");
            actions.push_back(makeKeyChange("DROP INDEX", std::move(name)));
            return;
        }

        if (tokens.accept("PARTITION"))
        {
            actions.push_back(makeDataChange("DROP PARTITION"));
            skipAlterClause(tokens);
            return;
        }

        if (tokens.isWord("FOREIGN") || tokens.isWord("CHECK") || (tokens.isWord("SYSTEM") && tokens.isWord("VERSIONING", 1))
            || (tokens.isWord("PERIOD") && tokens.isWord("FOR", 1)))
        {
            skipAlterClause(tokens);
            return;
        }

        tokens.accept("COLUMN");
        AlterAction action;
        action.kind = AlterAction::Kind::DropColumn;
        action.if_exists = acceptIfExists(tokens);
        action.column_name = tokens.parseIdentifier("a column");
        if (!tokens.accept("RESTRICT"))
            tokens.accept("CASCADE");
        actions.push_back(std::move(action));
        return;
    }

    if (tokens.isWord("MODIFY") || tokens.isWord("CHANGE"))
    {
        const bool change = tokens.isWord("CHANGE");
        tokens.next();
        tokens.accept("COLUMN");

        AlterAction action;
        action.kind = AlterAction::Kind::ModifyColumn;
        action.if_exists = acceptIfExists(tokens);
        action.column_name = tokens.parseIdentifier("a column");
        String new_name = change ? tokens.parseIdentifier("a column") : action.column_name;

        ParsedColumn column = parseColumnDefinition(tokens, std::move(new_name), true);
        if (column.primary_key || column.unique)
            actions.push_back(makeKeyChange("ADD KEY"));

        action.column = std::move(column.definition);
        action.column_default = std::move(column.column_default);
        action.column_has_null_attribute = column.has_null_attribute;
        parseColumnPosition(tokens, action);
        actions.push_back(std::move(action));
        return;
    }

    if (tokens.accept("RENAME"))
    {
        if (tokens.accept("COLUMN"))
        {
            AlterAction action;
        action.kind = AlterAction::Kind::RenameColumn;
            action.if_exists = acceptIfExists(tokens);
            action.column_name = tokens.parseIdentifier("a column");
            tokens.expect("TO");
            action.new_column_name = tokens.parseIdentifier("a column");
            actions.push_back(std::move(action));
            return;
        }

        if (tokens.accept("INDEX") || tokens.accept("KEY"))
        {
            /// The key which identifies the rows keeps its columns, but it is tracked by its name.
            String old_name = tokens.parseIdentifier("an index");
            tokens.expect("TO");
            tokens.parseIdentifier("an index");
            actions.push_back(makeKeyChange("RENAME INDEX", std::move(old_name)));
            return;
        }

        if (!tokens.accept("TO") && !tokens.accept("AS"))
            tokens.acceptSymbol('=');

        AlterAction action;
        action.kind = AlterAction::Kind::RenameTable;
        action.new_table = tokens.parseTableName();
        actions.push_back(std::move(action));
        return;
    }

    if (tokens.accept("CONVERT"))
    {
        tokens.expect("TO");
        AlterAction action;
        action.kind = AlterAction::Kind::ConvertCharset;
        if (!tryParseDefaultCharset(tokens, action.charset))
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Expected a character set after CONVERT TO");
        /// The optional collation.
        String ignored = action.charset;
        tryParseDefaultCharset(tokens, ignored);
        actions.push_back(std::move(action));
        return;
    }

    {
        AlterAction action;
        action.kind = AlterAction::Kind::SetDefaultCharset;
        if (tryParseDefaultCharset(tokens, action.charset))
        {
            /// The character set and the collation can be specified together without a comma.
            while (tryParseDefaultCharset(tokens, action.charset))
                ;
            actions.push_back(std::move(action));
            return;
        }
    }

    if (tokens.isWord("TRUNCATE") || tokens.isWord("EXCHANGE") || tokens.isWord("IMPORT") || tokens.isWord("DISCARD"))
    {
        AlterAction action;
        action.kind = AlterAction::Kind::ChangeData;
        action.description = Poco::toUpper(tokens.next().value) + " " + Poco::toUpper(tokens.peek().value);

        /// `EXCHANGE PARTITION name WITH TABLE other` changes the rows of the other table too.
        if (tokens.isWord("PARTITION") && tokens.isWord("WITH", 2) && tokens.isWord("TABLE", 3))
        {
            for (size_t i = 0; i < 4; ++i)
                tokens.next();
            action.new_table = tokens.parseTableName();
        }

        actions.push_back(std::move(action));
        skipAlterClause(tokens);
        return;
    }

    /// `ALTER [COLUMN] name SET DEFAULT ...`, `ALTER INDEX name VISIBLE` and so on.
    if (tokens.accept("ALTER"))
    {
        skipAlterClause(tokens);
        return;
    }

    /// `ORDER BY column [ASC | DESC], ...` is the last clause of a statement: MySQL takes every comma after it
    /// for a comma of the list of the columns (only the definition of the partitioning can follow, without a comma).
    if (tokens.isWord("ORDER") && tokens.isWord("BY", 1))
    {
        while (!tokens.eof() && !tokens.isSymbol(';'))
            tokens.next();
        return;
    }

    if (tokens.peek().type == Token::Type::Word && getIgnoredAlterClauses().contains(Poco::toUpper(tokens.peek().value)))
    {
        skipAlterClause(tokens);
        return;
    }

    throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "Unknown clause of ALTER TABLE which begins with {}", tokens.describeCurrent());
}

/// The table whose rows a statement changes, if the statement names exactly one such table:
/// `INSERT` and `REPLACE`, `UPDATE` and `DELETE` of one table, `LOAD DATA` and `LOAD XML`.
/// The forms with several tables are left without a table.
void parseChangedTable(TokenStream & tokens, Statement & statement)
{
    auto skip_modifiers = [&](std::initializer_list<std::string_view> modifiers)
    {
        while (std::ranges::any_of(modifiers, [&](std::string_view modifier) { return tokens.accept(modifier); }))
            ;
    };

    /// After the name of the only table of an `UPDATE` or of a `DELETE` there is an alias or nothing, and then
    /// one of the given words or the end of the statement. Anything else is a list or a join of several tables.
    auto skip_alias_before = [&](std::initializer_list<std::string_view> next_words)
    {
        auto is_end_of_table = [&]
        {
            return tokens.eof() || tokens.isSymbol(';')
                || std::ranges::any_of(next_words, [&](std::string_view word) { return tokens.isWord(word); });
        };

        if (is_end_of_table())
            return true;

        const bool has_as = tokens.accept("AS");
        const auto type = tokens.peek().type;
        if (type != Token::Type::Word && type != Token::Type::QuotedIdentifier)
            return false;

        static constexpr std::string_view join_words[] = {"JOIN", "INNER", "LEFT", "RIGHT", "CROSS", "NATURAL", "STRAIGHT_JOIN", "USING"};
        if (!has_as && std::ranges::any_of(join_words, [&](std::string_view word) { return tokens.isWord(word); }))
            return false;

        tokens.next();
        return is_end_of_table();
    };

    if (tokens.accept("INSERT") || tokens.accept("REPLACE"))
    {
        skip_modifiers({"LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY", "IGNORE"});
        tokens.accept("INTO");
        statement.tables.push_back(tokens.parseTableName());
    }
    else if (tokens.accept("UPDATE"))
    {
        skip_modifiers({"LOW_PRIORITY", "IGNORE"});
        TableName table = tokens.parseTableName();

        /// `UPDATE t PARTITION (p0, p1) AS alias USE INDEX (i) SET ...`: the partitions are before the alias,
        /// the hints of the indices are after it.
        auto skip_list_in_parentheses = [&]
        {
            if (!tokens.acceptSymbol('('))
                return false;
            size_t depth = 1;
            while (depth && !tokens.eof())
            {
                if (tokens.acceptSymbol('('))
                    ++depth;
                else if (tokens.acceptSymbol(')'))
                    --depth;
                else
                    tokens.next();
            }
            return depth == 0;
        };

        if (tokens.accept("PARTITION") && !skip_list_in_parentheses())
            return;

        static constexpr std::string_view hint_words[] = {"USE", "IGNORE", "FORCE"};
        auto is_hint = [&] { return std::ranges::any_of(hint_words, [&](std::string_view word) { return tokens.isWord(word); }); };

        if (!is_hint() && !skip_alias_before({"SET", "USE", "IGNORE", "FORCE"}))
            return;

        while (is_hint())
        {
            tokens.next();
            if (!tokens.accept("INDEX") && !tokens.accept("KEY"))
                return;
            if (tokens.accept("FOR"))
            {
                /// `FOR JOIN`, `FOR ORDER BY`, `FOR GROUP BY`.
                while (!tokens.eof() && !tokens.isSymbol('('))
                    tokens.next();
            }
            if (!skip_list_in_parentheses())
                return;
            tokens.acceptSymbol(',');
        }

        if (tokens.isWord("SET"))
            statement.tables.push_back(std::move(table));
    }
    else if (tokens.accept("DELETE"))
    {
        skip_modifiers({"LOW_PRIORITY", "QUICK", "IGNORE"});
        if (!tokens.accept("FROM"))
            return;
        TableName table = tokens.parseTableName();
        if (skip_alias_before({"WHERE", "ORDER", "LIMIT", "PARTITION"}))
            statement.tables.push_back(std::move(table));
    }
    else if (tokens.accept("LOAD"))
    {
        /// `LOAD DATA [LOW_PRIORITY | CONCURRENT] [LOCAL] INFILE 'file' [REPLACE | IGNORE] INTO TABLE t ...`,
        /// and the same with `XML`.
        if (!tokens.accept("DATA") && !tokens.accept("XML"))
            return;
        skip_modifiers({"LOW_PRIORITY", "CONCURRENT", "LOCAL"});
        if (!tokens.accept("INFILE") || tokens.eof())
            return;
        tokens.next();
        skip_modifiers({"REPLACE", "IGNORE"});
        if (tokens.accept("INTO") && tokens.accept("TABLE"))
            statement.tables.push_back(tokens.parseTableName());
    }
}

void parseAlterTable(TokenStream & tokens, Statement & statement)
{
    acceptIfExists(tokens);
    statement.table = tokens.parseTableName();
    statement.kind = Statement::Kind::AlterTable;

    while (!tokens.eof())
    {
        /// The end of the statement.
        if (tokens.acceptSymbol(';'))
            break;

        /// An operation with partitions (`DROP PARTITION p0, p1`) is a whole statement in MySQL:
        /// the commas after it are the commas of the list of the partitions.
        static constexpr std::string_view partition_operations[]
            = {"ADD", "DROP", "TRUNCATE", "ANALYZE", "CHECK", "OPTIMIZE", "REBUILD", "REPAIR", "DISCARD", "IMPORT", "REORGANIZE", "COALESCE", "EXCHANGE"};
        const bool is_partition_operation = tokens.isWord("PARTITION", 1)
            && std::ranges::any_of(partition_operations, [&](std::string_view operation) { return tokens.isWord(operation); });

        parseAlterClause(tokens, statement);

        if (is_partition_operation)
        {
            while (!tokens.eof() && !tokens.isSymbol(';'))
                tokens.next();
            continue;
        }

        if (!tokens.eof() && !tokens.acceptSymbol(','))
        {
            /// What follows the last clause without a comma is the definition of the partitioning.
            skipAlterClause(tokens);
            tokens.acceptSymbol(',');
        }
    }
}

}

bool equalsCaseInsensitive(std::string_view left, std::string_view right)
{
    return left.size() == right.size()
        && std::equal(left.begin(), left.end(), right.begin(), [](char a, char b) { return toLowerIfAlphaASCII(a) == toLowerIfAlphaASCII(b); });
}

String getCharsetOfCollation(std::string_view collation)
{
    return normalizeCharset(String(collation.substr(0, collation.find('_'))));
}

ColumnDataType parseColumnDataType(std::string_view text)
{
    TokenStream tokens(tokenize(text, 0, {}));
    ColumnDefinition column;
    bool serial = false;
    parseDataType(tokens, column, serial);
    return column.type;
}

Statement parseStatement(std::string_view query, UInt64 sql_mode, const StatementSource & source)
{
    TokenStream tokens(tokenize(query, sql_mode, source), sql_mode);
    tokens.explicit_defaults_for_timestamp = source.explicit_defaults_for_timestamp;
    Statement res;

    if (tokens.eof())
        return res;

    if (tokens.accept("BEGIN") || (tokens.isWord("START") && tokens.isWord("TRANSACTION", 1)))
    {
        res.kind = Statement::Kind::Begin;
    }
    else if (tokens.accept("COMMIT"))
    {
        res.kind = Statement::Kind::Commit;
    }
    else if (tokens.accept("ROLLBACK"))
    {
        tokens.accept("WORK");
        if (tokens.accept("TO"))
        {
            tokens.accept("SAVEPOINT");
            res.savepoint = tokens.parseIdentifier("a savepoint");
            res.kind = Statement::Kind::RollbackToSavepoint;
        }
        else
        {
            res.kind = Statement::Kind::Rollback;
        }
    }
    else if (tokens.accept("SAVEPOINT"))
    {
        res.savepoint = tokens.parseIdentifier("a savepoint");
        res.kind = Statement::Kind::Savepoint;
    }
    else if (tokens.accept("RELEASE"))
    {
        tokens.accept("SAVEPOINT");
        res.savepoint = tokens.parseIdentifier("a savepoint");
        res.kind = Statement::Kind::ReleaseSavepoint;
    }
    else if (tokens.accept("XA"))
    {
        if (tokens.accept("START") || tokens.accept("BEGIN"))
            res.kind = Statement::Kind::XAStart;
        else if (tokens.accept("END"))
            res.kind = Statement::Kind::XAEnd;
        else if (tokens.accept("PREPARE"))
            res.kind = Statement::Kind::XAPrepare;
        else if (tokens.accept("COMMIT"))
            res.kind = Statement::Kind::XACommit;
        else if (tokens.accept("ROLLBACK"))
            res.kind = Statement::Kind::XARollback;
        else
            return res;

        res.xid = parseXID(tokens);
        res.xa_one_phase = tokens.isWord("ONE") && tokens.isWord("PHASE", 1);
    }
    else if (tokens.accept("CREATE"))
    {
        if (tokens.accept("OR"))
        {
            tokens.expect("REPLACE");
            res.or_replace = true;
        }
        res.temporary = tokens.accept("TEMPORARY");

        if (tokens.accept("DATABASE") || tokens.accept("SCHEMA"))
        {
            res.kind = Statement::Kind::CreateDatabase;
            res.if_not_exists = acceptIfNotExists(tokens);
            res.database = tokens.parseIdentifier("a database");
            while (!tokens.eof())
            {
                if (!tryParseDefaultCharset(tokens, res.charset))
                    tokens.next();
            }
        }
        else if (tokens.accept("TABLE"))
        {
            try
            {
                parseCreateTable(tokens, res);
            }
            catch (const Exception & e)
            {
                /// It is known which table the statement is about, and it is for the caller to decide what to do with the table.
                if (res.kind != Statement::Kind::CreateTable)
                    throw;
                res.parse_error = e.message();
            }
        }
        else
        {
            /// `CREATE [UNIQUE] INDEX name ON table` is `ALTER TABLE table ADD [UNIQUE] INDEX name`.
            const bool unique = tokens.accept("UNIQUE");
            if (unique && tokens.accept("INDEX"))
            {
                while (!tokens.eof() && !tokens.isWord("ON"))
                    tokens.next();
                if (tokens.accept("ON"))
                {
                    res.table = tokens.parseTableName();
                    res.kind = Statement::Kind::AlterTable;
                    res.actions.push_back(makeKeyChange("CREATE UNIQUE INDEX"));
                }
            }
        }
    }
    else if (tokens.accept("ALTER"))
    {
        if (!tokens.accept("ONLINE"))
            tokens.accept("OFFLINE");
        tokens.accept("IGNORE");

        if (tokens.accept("TABLE"))
        {
            try
            {
                parseAlterTable(tokens, res);
            }
            catch (const Exception & e)
            {
                if (res.kind != Statement::Kind::AlterTable)
                    throw;
                res.parse_error = e.message();
            }
        }
        else if (tokens.accept("DATABASE") || tokens.accept("SCHEMA"))
        {
            res.kind = Statement::Kind::AlterDatabase;
            /// The name is optional: without it the statement is about the default database.
            if (!tokens.eof() && !tokens.isWord("DEFAULT") && !tokens.isWord("CHARACTER") && !tokens.isWord("CHARSET")
                && !tokens.isWord("COLLATE") && !tokens.isWord("ENCRYPTION") && !tokens.isWord("READ") && !tokens.isWord("UPGRADE")
                && !tokens.isWord("COMMENT"))
                res.database = tokens.parseIdentifier("a database");

            while (!tokens.eof())
            {
                if (!tryParseDefaultCharset(tokens, res.charset))
                    tokens.next();
            }
        }
    }
    else if (tokens.accept("DROP"))
    {
        res.temporary = tokens.accept("TEMPORARY");

        if (tokens.accept("TABLE") || tokens.accept("TABLES"))
        {
            res.kind = Statement::Kind::DropTable;
            res.if_exists = acceptIfExists(tokens);
            while (true)
            {
                res.tables.push_back(tokens.parseTableName());
                if (!tokens.acceptSymbol(','))
                    break;
            }
        }
        else if (tokens.accept("DATABASE") || tokens.accept("SCHEMA"))
        {
            res.kind = Statement::Kind::DropDatabase;
            res.if_exists = acceptIfExists(tokens);
            res.database = tokens.parseIdentifier("a database");
        }
        else if (tokens.accept("INDEX"))
        {
            /// `DROP INDEX name ON table` is `ALTER TABLE table DROP INDEX name`.
            acceptIfExists(tokens);
            String name = tokens.parseIdentifier("an index");
            tokens.expect("ON");
            res.table = tokens.parseTableName();
            res.kind = Statement::Kind::AlterTable;
            res.actions.push_back(makeKeyChange("DROP INDEX", std::move(name)));
        }
    }
    else if (tokens.accept("RENAME"))
    {
        if (tokens.accept("TABLE") || tokens.accept("TABLES"))
        {
            res.kind = Statement::Kind::RenameTable;
            acceptIfExists(tokens);
            while (true)
            {
                TableName from = tokens.parseTableName();
                tokens.expect("TO");
                TableName to = tokens.parseTableName();
                res.renames.emplace_back(std::move(from), std::move(to));
                if (!tokens.acceptSymbol(','))
                    break;
            }
        }
    }
    else if (tokens.accept("TRUNCATE"))
    {
        tokens.accept("TABLE");
        res.table = tokens.parseTableName();
        res.kind = Statement::Kind::TruncateTable;
    }
    else if (tokens.isWord("INSERT") || tokens.isWord("UPDATE") || tokens.isWord("DELETE") || tokens.isWord("REPLACE")
        || tokens.isWord("LOAD") || tokens.isWord("WITH"))
    {
        /// A statement which begins with `WITH` is an `UPDATE` or a `DELETE` with a common table expression:
        /// a query which reads is not written to the binary log.
        res.kind = Statement::Kind::ChangeData;
        try
        {
            parseChangedTable(tokens, res);
        }
        catch (const Exception &)
        {
            /// The statement is not one which names its table in a way which is understood here.
            res.tables.clear();
        }

        /// The forms with several tables, with a common table expression, with the table after `DELETE`:
        /// it is not told here which tables are changed. They are among the tables which the statement names.
        if (res.tables.empty())
        {
            res.tables = tokens.getTableNames();
            res.tables_are_candidates = true;
        }
    }

    return res;
}

AlterResult applyAlterActions(TableSchema & schema, const VectorWithMemoryTracking<AlterAction> & actions)
{
    AlterResult result;

    auto add_resync_reason = [&](String reason)
    {
        if (result.resync_reason.empty())
            result.resync_reason = std::move(reason);
    };

    auto find_action = [&](const String & column_name, AlterAction::Kind kind) -> const AlterAction *
    {
        for (const auto & action : actions)
            if (action.kind == kind && equalsCaseInsensitive(action.column_name, column_name))
                return &action;
        return nullptr;
    };

    /// The character sets come first: a new definition of a column without a character set gets the one of the table.
    String default_charset = schema.default_charset;
    String convert_charset;
    for (const auto & action : actions)
    {
        if (action.kind == AlterAction::Kind::SetDefaultCharset)
        {
            default_charset = action.charset;
        }
        else if (action.kind == AlterAction::Kind::ConvertCharset)
        {
            default_charset = action.charset;
            convert_charset = action.charset;
        }
    }

    auto resolve_definition = [&](ColumnDefinition definition)
    {
        if (definition.type.isCharacter() && definition.charset.empty())
        {
            definition.charset = default_charset;
            /// `CHAR` with the binary character set is `BINARY`, also when the character set is the one of the table.
            makeBinaryIfCharsetIsBinary(definition);
        }
        if (!definition.type.isCharacter())
            definition.charset.clear();
        removeTrailingSpacesOfValues(definition);
        return definition;
    };

    /// The actions which refer to a column must refer to an existing one.
    for (const auto & action : actions)
    {
        if (action.kind != AlterAction::Kind::DropColumn && action.kind != AlterAction::Kind::ModifyColumn
            && action.kind != AlterAction::Kind::RenameColumn)
            continue;
        if (!schema.tryGetColumn(action.column_name) && !action.if_exists)
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR,
                "The statement refers to the column {} which the table does not have", action.column_name);
    }

    /// The same order of the steps as in MySQL: first the existing columns are passed in their order
    /// with the drops, the renames and the new definitions without a position applied to them;
    /// then the new columns and the redefined columns with a position are put to their places in the order
    /// of the statement. The names after `AFTER` are the new names.
    VectorWithMemoryTracking<ColumnDefinition> new_columns;
    new_columns.reserve(schema.columns.size() + actions.size());

    for (const auto & column : schema.columns)
    {
        const bool is_key = schema.isKeyColumn(column.name);

        if (find_action(column.name, AlterAction::Kind::DropColumn))
        {
            if (is_key)
                add_resync_reason(fmt::format("the column {} of the key of the table is dropped", column.name));
            continue;
        }

        if (const auto * modify = find_action(column.name, AlterAction::Kind::ModifyColumn))
        {
            ColumnDefinition definition = resolve_definition(modify->column);

            if (definition.name != column.name)
                result.renamed_columns.emplace_back(column.name, definition.name);

            if (is_key && (definition.name != column.name || definition.type != column.type || definition.nullable != column.nullable))
                add_resync_reason(fmt::format("the column {} of the key of the table is redefined", column.name));

            if (modify->position == AlterAction::Position::Default)
                new_columns.push_back(std::move(definition));
            continue;
        }

        ColumnDefinition definition = column;
        if (const auto * rename = find_action(column.name, AlterAction::Kind::RenameColumn))
        {
            result.renamed_columns.emplace_back(column.name, rename->new_column_name);
            definition.name = rename->new_column_name;
            if (is_key)
                add_resync_reason(fmt::format("the column {} of the key of the table is renamed", column.name));
        }

        /// MySQL leaves the columns with the binary character set as they are (an `ENUM` or a `SET` with it
        /// keeps its character set and its values, with the spaces at their ends).
        if (!convert_charset.empty() && definition.type.isCharacter() && definition.charset != "binary")
        {
            definition.charset = convert_charset;
            makeBinaryIfCharsetIsBinary(definition);
            removeTrailingSpacesOfValues(definition);
        }

        new_columns.push_back(std::move(definition));
    }

    auto find_new_column = [&](const String & name)
    {
        return std::ranges::find_if(new_columns, [&](const auto & column) { return equalsCaseInsensitive(column.name, name); });
    };

    for (const auto & action : actions)
    {
        const bool is_add = action.kind == AlterAction::Kind::AddColumn;
        const bool is_positioned_modify = action.kind == AlterAction::Kind::ModifyColumn && action.position != AlterAction::Position::Default;
        if (!is_add && !is_positioned_modify)
            continue;

        /// A column which does not exist with `IF EXISTS`.
        if (is_positioned_modify && !schema.tryGetColumn(action.column_name))
            continue;

        ColumnDefinition definition = resolve_definition(action.column);

        if (find_new_column(definition.name) != new_columns.end())
        {
            if (is_add && action.if_exists)
                continue;
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "The statement adds the column {} which the table already has", definition.name);
        }

        switch (action.position)
        {
            case AlterAction::Position::Default:
                new_columns.push_back(std::move(definition));
                break;
            case AlterAction::Position::First:
                new_columns.insert(new_columns.begin(), std::move(definition));
                break;
            case AlterAction::Position::After:
            {
                auto it = find_new_column(action.after_column);
                if (it == new_columns.end())
                    throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR,
                        "The statement puts the column {} after the column {} which the table does not have",
                        definition.name, action.after_column);
                new_columns.insert(it + 1, std::move(definition));
                break;
            }
        }
    }

    if (new_columns.empty())
        throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "The statement drops all the columns of the table");

    /// A column which gets the name which another column of the table had (two columns which exchange their names,
    /// for one): MySQL does all the renames at once, and they cannot be repeated one by one.
    for (const auto & [old_name, new_name] : result.renamed_columns)
        if (!equalsCaseInsensitive(old_name, new_name) && schema.tryGetColumn(new_name))
            add_resync_reason(fmt::format("the column {} is renamed to {}, which was the name of another column", old_name, new_name));

    for (const auto & action : actions)
    {
        if (action.kind == AlterAction::Kind::ChangeKey)
        {
            if (action.dropped_key.empty())
            {
                /// A unique key is of interest only if the table has no key yet.
                if (action.description == "ADD PRIMARY KEY" || schema.key_columns.empty())
                    add_resync_reason(fmt::format("the keys of the table are changed ({})", action.description));
            }
            else if (equalsCaseInsensitive(action.dropped_key, schema.key_name))
            {
                add_resync_reason(fmt::format("the key {} which identifies the rows is changed ({})", schema.key_name, action.description));
            }
        }
        else if (action.kind == AlterAction::Kind::ChangeData)
        {
            add_resync_reason(fmt::format("the rows of the table are changed by {}", action.description));
        }
        else if (action.kind == AlterAction::Kind::RenameTable)
        {
            result.new_table = action.new_table;
        }
    }

    schema.columns = std::move(new_columns);
    schema.default_charset = default_charset;
    return result;
}

TableSchema createTableSchema(const Statement & statement, const String & database_charset)
{
    TableSchema schema;
    schema.default_charset = statement.charset.empty() ? database_charset : statement.charset;

    for (const auto & column : statement.columns)
    {
        if (schema.tryGetColumn(column.name))
            throw Exception(ErrorCodes::MYSQL_SYNTAX_ERROR, "The column {} is defined twice", column.name);

        ColumnDefinition definition = column;
        if (definition.type.isCharacter() && definition.charset.empty())
        {
            definition.charset = schema.default_charset;
            /// `CHAR` with the binary character set is `BINARY`, also when the character set is the one of the table
            /// or of the database.
            makeBinaryIfCharsetIsBinary(definition);
        }
        if (!definition.type.isCharacter())
            definition.charset.clear();
        removeTrailingSpacesOfValues(definition);
        schema.columns.push_back(std::move(definition));
    }

    schema.key_columns = statement.key_columns;
    schema.key_name = statement.key_name;
    return schema;
}

}

}
