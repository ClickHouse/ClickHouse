#include <Server/PostgreSQLQuoting.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>

#include <algorithm>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
}

namespace
{

/// `ident_cont` of the PostgreSQL lexer.
bool isIdentifierChar(char c)
{
    return isWordCharASCII(c) || c == '$' || static_cast<unsigned char>(c) >= 0x80;
}

/// `dolq_start` of the PostgreSQL lexer: the first character of a dollar-quote tag.
bool isDollarTagStart(char c)
{
    return isAlphaASCII(c) || c == '_' || static_cast<unsigned char>(c) >= 0x80;
}

/// `‘` or `“`, which the ClickHouse lexer reads as the start of a quoted token (with the same length check).
bool isUnicodeOpeningQuote(std::string_view query, size_t pos)
{
    return pos + 5 < query.size() && query[pos] == '\xE2' && query[pos + 1] == '\x80'
        && (query[pos + 2] == '\x98' || query[pos + 2] == '\x9C');
}

/// The end of a run of PostgreSQL identifier characters that starts at `pos`. The ClickHouse lexer reads an
/// opening Unicode quote inside such a run as a quoted token, so the run stops there.
size_t identifierRunEnd(std::string_view query, size_t pos)
{
    while (pos < query.size() && isIdentifierChar(query[pos]) && !isUnicodeOpeningQuote(query, pos))
        ++pos;
    return pos;
}

UInt32 hexValue(char c)
{
    if (isNumericASCII(c))
        return c - '0';
    return (c | 0x20) - 'a' + 10;
}

[[noreturn]] void throwSyntaxError(std::string_view what, size_t position)
{
    throw Exception(ErrorCodes::SYNTAX_ERROR, "{} at position {} of the query", what, position + 1);
}

/// Appends `value` as a ClickHouse quoted token. A quote is escaped by doubling it, and every other escape starts
/// with a backslash that is not a part of the value. So scanners with PostgreSQL rules and with ClickHouse rules
/// find the same end of the token. A newline never appears raw: a `--` comment ends at a carriage return for
/// PostgreSQL but only at a newline for ClickHouse, which then skips the token as a part of the comment.
void appendQuoted(std::string_view value, char quote, String & out)
{
    static constexpr char hex_digits[] = "0123456789ABCDEF";
    const auto append_hex_byte = [&](unsigned char byte)
    {
        out += "\\x";
        out += hex_digits[byte >> 4];
        out += hex_digits[byte & 0xF];
    };

    out += quote;
    for (const char c : value)
    {
        const auto byte = static_cast<unsigned char>(c);
        if (c == quote)
        {
            out += quote;
            out += quote;
        }
        else if (c == '\\')
            out += "\\\\";
        else if (c == '\n')
            out += "\\n";
        else if (c == '\r')
            out += "\\r";
        else if (c == '\t')
            out += "\\t";
        else if (byte < 0x20 || byte == 0x7F)
            append_hex_byte(byte);
        else
            out += c;
    }
    out += quote;
}

/// Reads a token that escapes its quote only by doubling it: a string constant '...' or a quoted identifier "...".
/// `begin` is the position of the opening quote. Returns the position after the closing quote.
size_t readDoubledQuoteToken(std::string_view query, size_t begin, String & value)
{
    const char quote = query[begin];
    size_t pos = begin + 1;
    while (true)
    {
        const size_t next = query.find(quote, pos);
        if (next == std::string_view::npos)
            throwSyntaxError(quote == '\'' ? "Unterminated quoted string" : "Unterminated quoted identifier", begin);
        value.append(query.substr(pos, next - pos));
        if (next + 1 < query.size() && query[next + 1] == quote)
        {
            value += quote;
            pos = next + 2;
            continue;
        }
        return next + 1;
    }
}

/// The position of the quote that continues a string constant ending at `pos`, or `npos`. PostgreSQL joins two
/// constants that are separated only by whitespace with a newline in it and by `--` comments (`quotecontinue`).
size_t findContinuationQuote(std::string_view query, size_t pos)
{
    bool newline_seen = false;
    while (pos < query.size())
    {
        const char c = query[pos];
        if (c == '\n' || c == '\r')
        {
            newline_seen = true;
            ++pos;
        }
        else if (c == ' ' || c == '\t' || c == '\f' || c == '\v')
            ++pos;
        else if (c == '-' && pos + 1 < query.size() && query[pos + 1] == '-')
            pos = std::min(query.find_first_of("\r\n", pos), query.size());
        else
            return c == '\'' && newline_seen ? pos : std::string_view::npos;
    }
    return std::string_view::npos;
}

/// Reads a string constant whose first part opens at `begin`, and the parts that continue it.
/// `read_part` takes the position of an opening quote and returns the position after the closing quote.
template <typename ReadPart>
size_t readWithContinuations(std::string_view query, size_t begin, ReadPart && read_part)
{
    size_t end = read_part(begin);
    for (size_t part = findContinuationQuote(query, end); part != std::string_view::npos; part = findContinuationQuote(query, end))
        end = read_part(part);
    return end;
}

/// Reads the digits of a bit-string constant `B'...'` or `X'...'`, which has no escapes. `begin` is the position of the
/// opening quote. Returns the position after the closing quote.
size_t readBitString(std::string_view query, size_t begin, bool binary, String & digits)
{
    const size_t closing = query.find('\'', begin + 1);
    if (closing == std::string_view::npos)
        throwSyntaxError("Unterminated bit-string constant", begin);
    for (size_t k = begin + 1; k < closing; ++k)
        if (binary ? (query[k] != '0' && query[k] != '1') : !isHexDigit(query[k]))
            throwSyntaxError("Invalid digit in a bit-string constant", k);
    digits.append(query.substr(begin + 1, closing - begin - 1));
    return closing + 1;
}

std::optional<UInt32> readHexDigits(std::string_view query, size_t pos, size_t count)
{
    if (pos + count > query.size())
        return {};
    UInt32 result = 0;
    for (size_t k = 0; k < count; ++k)
    {
        if (!isHexDigit(query[pos + k]))
            return {};
        result = (result << 4) | hexValue(query[pos + k]);
    }
    return result;
}

/// Reads the escape-string constant `E'...'` and decodes its escapes as PostgreSQL does: `\b`, `\f`, `\n`, `\r`, `\t`,
/// octal `\o[o[o]]`, hex `\xh[h]`, Unicode `\uXXXX` and `\UXXXXXXXX` (with surrogate pairs); any other escaped
/// character stands for itself. `begin` is the position of the opening quote. Returns the position after the closing quote.
size_t readEscapeString(std::string_view query, size_t begin, String & value)
{
    size_t pos = begin + 1;
    while (true)
    {
        if (pos >= query.size())
            throwSyntaxError("Unterminated quoted string", begin);
        const char c = query[pos];
        if (c == '\'')
        {
            if (pos + 1 < query.size() && query[pos + 1] == '\'')
            {
                value += '\'';
                pos += 2;
                continue;
            }
            return pos + 1;
        }
        if (c != '\\')
        {
            value += c;
            ++pos;
            continue;
        }
        if (pos + 1 >= query.size())
            throwSyntaxError("Unterminated quoted string", begin);

        const size_t escape_begin = pos;
        const char escaped = query[pos + 1];
        pos += 2;
        switch (escaped)
        {
            case 'b': value += '\b'; break;
            case 'f': value += '\f'; break;
            case 'n': value += '\n'; break;
            case 'r': value += '\r'; break;
            case 't': value += '\t'; break;
            case 'x':
            {
                if (pos < query.size() && isHexDigit(query[pos]))
                {
                    UInt32 code = hexValue(query[pos]);
                    ++pos;
                    if (pos < query.size() && isHexDigit(query[pos]))
                    {
                        code = (code << 4) | hexValue(query[pos]);
                        ++pos;
                    }
                    value += static_cast<char>(code);
                }
                else
                    value += 'x';
                break;
            }
            case 'u':
            case 'U':
            {
                const auto read_code_point = [&](char kind) -> std::optional<UInt32>
                {
                    const size_t digits = kind == 'u' ? 4 : 8;
                    auto code_point = readHexDigits(query, pos, digits);
                    if (code_point)
                        pos += digits;
                    return code_point;
                };
                auto code_point = read_code_point(escaped);
                if (!code_point)
                    throwSyntaxError("Invalid Unicode escape", escape_begin);
                if (*code_point >= 0xD800 && *code_point <= 0xDBFF)
                {
                    /// A high surrogate must be followed by an escaped low surrogate.
                    std::optional<UInt32> low;
                    if (pos + 1 < query.size() && query[pos] == '\\' && (query[pos + 1] == 'u' || query[pos + 1] == 'U'))
                    {
                        const char low_kind = query[pos + 1];
                        pos += 2;
                        low = read_code_point(low_kind);
                    }
                    if (!low || *low < 0xDC00 || *low > 0xDFFF)
                        throwSyntaxError("Invalid Unicode surrogate pair", escape_begin);
                    code_point = 0x10000 + ((*code_point - 0xD800) << 10) + (*low - 0xDC00);
                }
                else if (UTF8::isSurrogateCodePoint(*code_point))
                    throwSyntaxError("Invalid Unicode surrogate pair", escape_begin);
                if (*code_point == 0 || *code_point > 0x10FFFF)
                    throwSyntaxError("Invalid Unicode escape value", escape_begin);
                char utf8[4];
                const size_t length = UTF8::convertCodePointToUTF8(static_cast<int>(*code_point), utf8, sizeof(utf8));
                value.append(utf8, length);
                break;
            }
            default:
            {
                if (escaped >= '0' && escaped <= '7')
                {
                    UInt32 code = escaped - '0';
                    for (size_t k = 0; k < 2 && pos < query.size() && query[pos] >= '0' && query[pos] <= '7'; ++k)
                    {
                        code = (code << 3) | (query[pos] - '0');
                        ++pos;
                    }
                    value += static_cast<char>(code & 0xFF);
                }
                else
                    value += escaped;
            }
        }
    }
}

}

String convertPostgreSQLQuoting(std::string_view query)
{
    String result;
    result.reserve(query.size() + query.size() / 8);

    size_t pos = 0;
    while (pos < query.size())
    {
        const char c = query[pos];
        const char next = pos + 1 < query.size() ? query[pos + 1] : '\0';

        if (c == '\'' || c == '"')
        {
            String value;
            const auto read_part = [&](size_t begin) { return readDoubledQuoteToken(query, begin, value); };
            const size_t end = c == '\'' ? readWithContinuations(query, pos, read_part) : read_part(pos);
            if (c == '"' && value.empty())
                throwSyntaxError("Zero-length quoted identifier", pos);
            appendQuoted(value, c, result);
            pos = end;
        }
        else if (c == '-' && next == '-')
        {
            /// A carriage return ends the comment as well.
            const size_t end = std::min(query.find_first_of("\r\n", pos), query.size());
            result.append(query.substr(pos, end - pos));
            pos = end;
        }
        else if (c == '/' && next == '*')
        {
            /// Block comments nest.
            size_t depth = 0;
            size_t end = pos;
            do
            {
                if (end + 1 >= query.size())
                    throwSyntaxError("Unterminated /* comment", pos);
                if (query[end] == '/' && query[end + 1] == '*')
                {
                    ++depth;
                    end += 2;
                }
                else if (query[end] == '*' && query[end + 1] == '/')
                {
                    --depth;
                    end += 2;
                }
                else
                    ++end;
            } while (depth > 0);
            result.append(query.substr(pos, end - pos));
            pos = end;
        }
        else if (c == '/' && next == '/')
        {
            /// PostgreSQL has no `//` operator, so the ClickHouse comment stays. It runs to the next newline.
            const size_t end = std::min(query.find('\n', pos), query.size());
            result.append(query.substr(pos, end - pos));
            pos = end;
        }
        else if (c == '#' && (next == ' ' || next == '!'))
        {
            throwSyntaxError("`#` is an operator in PostgreSQL but starts a comment in ClickHouse, so `# ` is not supported", pos);
        }
        else if (c == '`')
        {
            /// PostgreSQL has no backtick quoting, so the ClickHouse quoted identifier stays, with ClickHouse rules.
            size_t end = pos + 1;
            while (true)
            {
                if (end >= query.size())
                    throwSyntaxError("Unterminated quoted identifier", pos);
                if (query[end] == '\\')
                    end += 2;
                else if (query[end] != '`')
                    ++end;
                else if (end + 1 < query.size() && query[end + 1] == '`')
                    end += 2;
                else
                    break;
            }
            result.append(query.substr(pos, end + 1 - pos));
            pos = end + 1;
        }
        else if (isUnicodeOpeningQuote(query, pos))
        {
            /// The same for the Unicode quotes `‘...’` and `“...”`, which have no escapes. For PostgreSQL their bytes
            /// are identifier characters, so an identifier run right after the closing quote is not a token start.
            const auto closing_byte = static_cast<char>(static_cast<unsigned char>(query[pos + 2]) + 1);
            size_t end = pos + 3;
            while (true)
            {
                end = query.find('\xE2', end);
                if (end == std::string_view::npos || end + 2 >= query.size())
                    throwSyntaxError("Unterminated quoted string", pos);
                if (query[end + 1] == '\x80' && query[end + 2] == closing_byte)
                    break;
                ++end;
            }
            const size_t run_end = identifierRunEnd(query, end + 3);
            result.append(query.substr(pos, run_end - pos));
            pos = run_end;
        }
        else if (c == '$')
        {
            /// A dollar-quoted string `$tag$...$tag$` with a possibly empty tag. Otherwise the `$` is a separate
            /// token, as in PostgreSQL: a parameter `$1` keeps its digits in the identifier run that follows.
            size_t tag_end = pos + 1;
            while (tag_end < query.size() && isIdentifierChar(query[tag_end]) && query[tag_end] != '$')
                ++tag_end;
            if (tag_end < query.size() && query[tag_end] == '$')
            {
                /// ClickHouse reads `$1$` as the start of a heredoc, PostgreSQL as a parameter followed by `$`.
                if (tag_end > pos + 1 && !isDollarTagStart(query[pos + 1]))
                    throwSyntaxError("Unsupported `$` after a parameter", pos);
                const std::string_view delimiter = query.substr(pos, tag_end + 1 - pos);
                const size_t closing = query.find(delimiter, tag_end + 1);
                if (closing == std::string_view::npos)
                    throwSyntaxError("Unterminated dollar-quoted string", pos);
                appendQuoted(query.substr(tag_end + 1, closing - tag_end - 1), '\'', result);
                pos = closing + delimiter.size();
            }
            else
            {
                result += c;
                ++pos;
            }
        }
        else if (isIdentifierChar(c))
        {
            /// The start of a keyword, an identifier or a number: a whole run of identifier characters is consumed
            /// below, so the previous character is not one of them.
            const char lower = static_cast<char>(c | 0x20);
            if (lower == 'e' && next == '\'')
            {
                String value;
                pos = readWithContinuations(query, pos + 1, [&](size_t begin) { return readEscapeString(query, begin, value); });
                appendQuoted(value, '\'', result);
            }
            else if ((lower == 'b' || lower == 'x') && next == '\'')
            {
                String digits;
                pos = readWithContinuations(query, pos + 1, [&](size_t begin) { return readBitString(query, begin, lower == 'b', digits); });
                result += c;
                result += '\'';
                result += digits;
                result += '\'';
            }
            else if (lower == 'u' && next == '&' && pos + 2 < query.size() && (query[pos + 2] == '\'' || query[pos + 2] == '"'))
            {
                throwSyntaxError("Unicode escapes `U&'...'` and `U&\"...\"` are not supported", pos);
            }
            else
            {
                const size_t end = identifierRunEnd(query, pos + 1);
                result.append(query.substr(pos, end - pos));
                pos = end;
            }
        }
        else
        {
            result += c;
            ++pos;
        }
    }

    return result;
}

}
