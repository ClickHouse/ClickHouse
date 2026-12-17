#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/Lexer.h>
#include <Parsers/queryNormalization.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>


namespace DB
{

UInt64 normalizedQueryHash(const char * begin, const char * end, bool keep_names)
{
    SipHash hash;
    Lexer lexer(begin, end);

    /// Coalesce a list of comma separated literals.
    size_t num_literals_in_sequence = 0;
    bool prev_comma = false;

    while (true)
    {
        Token token = lexer.nextToken();

        if (!token.isSignificant())
            continue;

        /// Literals.
        if (token.type == TokenType::Number || token.type == TokenType::StringLiteral || token.type == TokenType::HereDoc)
        {
            if (0 == num_literals_in_sequence)
                hash.update("\x00", 1);
            ++num_literals_in_sequence;
            prev_comma = false;
            continue;
        }
        if (token.type == TokenType::Comma)
        {
            if (num_literals_in_sequence)
            {
                prev_comma = true;
                continue;
            }
        }
        else
        {
            if (num_literals_in_sequence > 1)
                hash.update("\x00", 1);

            if (prev_comma)
                hash.update(",", 1);

            num_literals_in_sequence = 0;
            prev_comma = false;
        }

        /// Slightly normalize something that look like aliases - if they are complex, replace them to `?` placeholders.
        if (token.type == TokenType::QuotedIdentifier
            /// Differentiate identifier from function (example: SHA224(x)).
            /// However, it does not account for whitespaces and comments between the function name and the parentheses.
            || (token.type == TokenType::BareWord && (token.end == end || *token.end != '(')))
        {
            /// Explicitly ask to keep identifier names
            if (keep_names)
            {
                hash.update(token.begin, token.size());
            }
            else
            {
                /// Identifier is complex if it contains whitespace or more than two digits
                /// or it's at least 36 bytes long (UUID for example).
                size_t num_digits = 0;

                const char * pos = token.begin;
                if (token.size() < 36)
                {
                    for (; pos != token.end; ++pos)
                    {
                        if (isWhitespaceASCII(*pos))
                            break;

                        if (isNumericASCII(*pos))
                        {
                            ++num_digits;
                            if (num_digits > 2)
                                break;
                        }
                    }
                }

                if (pos == token.end)
                    hash.update(token.begin, token.size());
                else
                    hash.update("\x01", 1);
            }

            continue;
        }

        if (token.isEnd() || token.isError())
            break;

        hash.update(token.begin, token.size());
    }

    return hash.get64();
}

UInt64 normalizedQueryHash(const String & query, bool keep_names)
{
    return normalizedQueryHash(query.data(), query.data() + query.size(), keep_names);
}

/// same token rules as normalizedQueryHash, but the token hashes are summed, so their order does not matter;
/// a sum rather than xor, so that a repeated token does not cancel out
UInt64 normalizedQueryHashUnordered(const char * begin, const char * end)
{
    UInt64 sum = 0;
    Lexer lexer(begin, end);

    /// Coalesce a list of comma separated literals.
    size_t num_literals_in_sequence = 0;
    bool prev_comma = false;

    while (true)
    {
        Token token = lexer.nextToken();

        if (!token.isSignificant())
            continue;

        /// Literals.
        if (token.type == TokenType::Number || token.type == TokenType::StringLiteral || token.type == TokenType::HereDoc)
        {
            if (0 == num_literals_in_sequence)
                sum += sipHash64("\x00", 1);
            ++num_literals_in_sequence;
            prev_comma = false;
            continue;
        }
        if (token.type == TokenType::Comma)
        {
            if (num_literals_in_sequence)
            {
                prev_comma = true;
                continue;
            }
        }
        else
        {
            if (num_literals_in_sequence > 1)
                sum += sipHash64("\x00", 1);

            if (prev_comma)
                sum += sipHash64(",", 1);

            num_literals_in_sequence = 0;
            prev_comma = false;
        }

        /// Slightly normalize something that look like aliases - if they are complex, replace them to `?` placeholders.
        if (token.type == TokenType::QuotedIdentifier
            /// Differentiate identifier from function (example: SHA224(x)).
            || (token.type == TokenType::BareWord && (token.end == end || *token.end != '(')))
        {
            /// Identifier is complex if it contains whitespace or more than two digits
            /// or it's at least 36 bytes long (UUID for example).
            size_t num_digits = 0;

            const char * pos = token.begin;
            if (token.size() < 36)
            {
                for (; pos != token.end; ++pos)
                {
                    if (isWhitespaceASCII(*pos))
                        break;

                    if (isNumericASCII(*pos))
                    {
                        ++num_digits;
                        if (num_digits > 2)
                            break;
                    }
                }
            }

            if (pos == token.end)
                sum += sipHash64(token.begin, token.size());
            else
                sum += sipHash64("\x01", 1);

            continue;
        }

        /// unlike normalizedQueryHash, an error token is hashed as well, and the lexer moves on past it
        if (token.isEnd())
            break;

        sum += sipHash64(token.begin, token.size());
    }

    return sum;
}


/// Returns false if the lexer stopped on an error before the end of the text.
static bool normalizeQueryImpl(
    const char * begin, const char * end, PaddedPODArray<UInt8> & res_data, bool keep_names, bool for_logging, size_t depth);

/// The lexer also closes some quoted identifiers that the reader rejects, as `\x` before the closing quote.
static bool tryReadQuotedIdentifierName(const Token & token, String & name)
{
    if (*token.begin == '\xE2' && token.size() >= 6)
    {
        name.assign(token.begin + 3, token.end - 3);
        return true;
    }
    ReadBufferFromMemory buf(token.begin, token.size());
    return (*token.begin == '`' ? tryReadBackQuotedStringWithSQLStyle(name, buf) : tryReadDoubleQuotedStringWithSQLStyle(name, buf))
        && buf.eof();
}

static bool isQueryParameterName(const Token & token)
{
    if (token.type == TokenType::BareWord)
        return std::string_view(token.begin, token.end).starts_with(QUERY_PARAMETER_NAME_PREFIX);
    String name;
    return token.type == TokenType::QuotedIdentifier && tryReadQuotedIdentifierName(token, name)
        && name.starts_with(QUERY_PARAMETER_NAME_PREFIX);
}

/// The text of a quoted identifier can hold literals: the analyzer names the expressions of a remote query
/// with their text, as in `concat(x, 'abc')`.
static void normalizeQuotedIdentifier(const Token & token, PaddedPODArray<UInt8> & res_data, size_t depth)
{
    String name;
    PaddedPODArray<UInt8> normalized_name;
    /// A name that the reader rejects, that is not lexed to its end or that holds a comment is replaced with `?`.
    bool readable = depth < 8 && tryReadQuotedIdentifierName(token, name)
        && normalizeQueryImpl(
            name.data(), name.data() + name.size(), normalized_name, /*keep_names=*/ true, /*for_logging=*/ true, depth + 1);

    std::string_view normalized(reinterpret_cast<const char *>(normalized_name.data()), normalized_name.size());
    if (!readable)
    {
        res_data.push_back('`');
        res_data.push_back('?');
        res_data.push_back('`');
    }
    else if (normalized == name)
    {
        res_data.insert(token.begin, token.end);
    }
    else
    {
        String quoted = backQuote(normalized);
        res_data.insert(quoted.data(), quoted.data() + quoted.size());
    }
}

void normalizeQueryToPODArray(
    const char * begin, const char * end, PaddedPODArray<UInt8> & res_data, bool keep_names, bool for_logging)
{
    normalizeQueryImpl(begin, end, res_data, keep_names, for_logging, /*depth=*/ 0);
}

static bool normalizeQueryImpl(
    const char * begin, const char * end, PaddedPODArray<UInt8> & res_data, bool keep_names, bool for_logging, size_t depth)
{
    Lexer lexer(begin, end);
    /// Coalesce whitespace characters and comments to a single whitespace.
    bool prev_insignificant = false;

    /// Coalesce a list of comma separated literals to a single '?..' sequence.
    size_t num_literals_in_sequence = 0;
    bool prev_comma = false;
    bool prev_whitespace = false;

    /// In `param_<name> = <compound identifier>` the parser reads the identifier as the value of the query parameter.
    enum class ParameterValue : uint8_t { None, Name, NameDot, Expected, Value, ValueDot };
    ParameterValue parameter_value = ParameterValue::None;

    while (true)
    {
        Token token = lexer.nextToken();

        if (!token.isSignificant())
        {
            /// Inside a quoted identifier the spaces belong to the name, and a comment can hold anything.
            if (depth > 0 && token.type == TokenType::Comment)
                return false;
            if (depth > 0 && 0 == num_literals_in_sequence)
            {
                res_data.insert(token.begin, token.end);
            }
            /// Replace a sequence of insignificant tokens with single whitespace.
            else if (!prev_insignificant)
            {
                if (0 == num_literals_in_sequence)
                {
                    // If it's leading whitespace, ignore it altogether.
                    if (token.begin != begin)
                    {
                        res_data.push_back(' ');
                    }
                }
                else
                {
                    prev_whitespace = true;
                }
            }
            prev_insignificant = true;
            continue;
        }

        prev_insignificant = false;
        const ParameterValue prev_parameter_value = std::exchange(parameter_value, ParameterValue::None);

        /// Literals.
        if (token.type == TokenType::Number || token.type == TokenType::StringLiteral || token.type == TokenType::HereDoc)
        {
            if (0 == num_literals_in_sequence)
                res_data.push_back('?');
            ++num_literals_in_sequence;
            prev_whitespace = false;
            prev_comma = false;
            continue;
        }
        if (token.type == TokenType::Comma)
        {
            if (num_literals_in_sequence)
            {
                prev_comma = true;
                continue;
            }
        }
        else if (prev_comma && (token.type == TokenType::Plus || token.type == TokenType::Minus))
            continue;
        else
        {
            if (num_literals_in_sequence > 1)
            {
                res_data.push_back('.');
                res_data.push_back('.');
            }

            if (prev_comma)
                res_data.push_back(',');

            if (prev_whitespace)
                res_data.push_back(' ');

            num_literals_in_sequence = 0;
            prev_comma = false;
            prev_whitespace = false;
        }

        if (for_logging)
        {
            bool is_identifier = token.type == TokenType::BareWord || token.type == TokenType::QuotedIdentifier;
            /// A compound identifier goes on after `.`, `.:`, `.^`, `.@` and `[]`.
            bool is_joint = token.type == TokenType::Dot || token.type == TokenType::Colon || token.type == TokenType::Caret
                || token.type == TokenType::At || token.type == TokenType::OpeningSquareBracket
                || token.type == TokenType::ClosingSquareBracket;
            bool closes_joint = token.type == TokenType::ClosingSquareBracket;
            if (is_identifier && (prev_parameter_value == ParameterValue::Expected || prev_parameter_value == ParameterValue::ValueDot))
            {
                if (prev_parameter_value == ParameterValue::Expected)
                    res_data.push_back('?');
                parameter_value = ParameterValue::Value;
                continue;
            }
            if (is_joint && (prev_parameter_value == ParameterValue::Value || prev_parameter_value == ParameterValue::ValueDot))
            {
                parameter_value = closes_joint ? ParameterValue::Value : ParameterValue::ValueDot;
                continue;
            }
            if (token.type == TokenType::Equals && prev_parameter_value == ParameterValue::Name)
                parameter_value = ParameterValue::Expected;
            else if (is_joint && (prev_parameter_value == ParameterValue::Name || prev_parameter_value == ParameterValue::NameDot))
                parameter_value = closes_joint ? ParameterValue::Name : ParameterValue::NameDot;
            else if (is_identifier && (prev_parameter_value == ParameterValue::NameDot || isQueryParameterName(token)))
                parameter_value = ParameterValue::Name;
        }

        /// Slightly normalize something that look like aliases - if they are complex, replace them to `?` placeholders.
        if (token.type == TokenType::QuotedIdentifier
            /// Differentiate identifier from function (example: SHA224(x)).
            /// However, it does not account for whitespaces and comments between the function name and the parentheses.
            || (token.type == TokenType::BareWord && (token.end == end || *token.end != '(')))
        {
            /// Explicitly ask to normalize with identifier names
            if (keep_names && for_logging && token.type == TokenType::QuotedIdentifier)
            {
                normalizeQuotedIdentifier(token, res_data, depth);
            }
            else if (keep_names)
            {
                res_data.insert(token.begin, token.end);
            }
            else
            {
                /// Identifier is complex if it contains whitespace or more than two digits
                /// or it's at least 36 bytes long (UUID for example).
                size_t num_digits = 0;

                const char * pos = token.begin;
                if (token.size() < 36)
                {
                    for (; pos != token.end; ++pos)
                    {
                        if (isWhitespaceASCII(*pos))
                            break;

                        if (isNumericASCII(*pos))
                        {
                            ++num_digits;
                            if (num_digits > 2)
                                break;
                        }
                    }
                }

                if (pos == token.end)
                {
                    res_data.insert(token.begin, token.end);
                }
                else
                {
                    res_data.push_back('`');
                    res_data.push_back('?');
                    res_data.push_back('`');
                }
            }

            continue;
        }

        if (token.isEnd())
            return true;
        if (token.isError())
            return false;

        res_data.insert(token.begin, token.end);
    }
}

}
