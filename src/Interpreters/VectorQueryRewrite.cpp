#include <Interpreters/VectorQueryRewrite.h>

#include <Core/Settings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Parsers/Lexer.h>
#include <Common/StringUtils.h>

#include <cctype>
#include <string_view>

namespace DB
{

namespace
{

/// Vector distance functions whose second argument is the reference vector. Kept in sync with
/// `VectorQueryParameters`, which parameterizes exactly these names (lowercase, because it matches
/// against `Poco::toLower(ASTFunction::name)`).
constexpr std::string_view VECTOR_DISTANCE_FUNCTIONS[] =
{
    "l2distance",
    "cosinedistance",
    "dotProduct",
};

constexpr std::string_view ARRAY_FLOAT32_TYPE = "Array(Float32)";

bool tokenEqualsNoCase(const Token & token, std::string_view word)
{
    return token.type == TokenType::BareWord
        && token.size() == word.size()
        && equalsCaseInsensitive(std::string_view(token.begin, token.size()), word);
}

bool isVectorDistanceFunctionToken(const Token & token)
{
    for (auto name : VECTOR_DISTANCE_FUNCTIONS)
        if (tokenEqualsNoCase(token, name))
            return true;
    return false;
}

Token nextSignificantToken(Lexer & lexer)
{
    Token token = lexer.nextToken();
    while (!token.isSignificant() && !token.isEnd() && !token.isError())
        token = lexer.nextToken();
    return token;
}

/// True only for a top-level `SELECT`, optionally wrapped by the EXPLAIN forms whose output depends
/// on the parsed query (AST / SYNTAX / QUERY TREE). Other EXPLAIN kinds (PLAN, PIPELINE, ...) and
/// non-SELECT statements are left untouched.
bool isSelectLike(Lexer & lexer)
{
    Token token = nextSignificantToken(lexer);

    if (tokenEqualsNoCase(token, "EXPLAIN"))
    {
        token = nextSignificantToken(lexer);
        if (tokenEqualsNoCase(token, "AST") || tokenEqualsNoCase(token, "SYNTAX"))
        {
            token = nextSignificantToken(lexer);
        }
        else if (tokenEqualsNoCase(token, "QUERY"))
        {
            /// EXPLAIN QUERY TREE <statement>
            if (!tokenEqualsNoCase(nextSignificantToken(lexer), "TREE"))
                return false;
            token = nextSignificantToken(lexer);
        }
    }

    return tokenEqualsNoCase(token, "SELECT");
}


/// Cheap plausibility check for a type name written in the SQL: letters/digits/dots, balanced
/// parentheses, commas and spaces only. It replaces a `DataTypeFactory::get` per rewritten array,
/// which walks the type registry and recursively parses the type arguments, on the path every
/// vector query takes. A name that passes here but is still unknown fails during analysis with the
/// usual `UNKNOWN_TYPE`, just as the same unwrapped `CAST` would.
bool isPlausibleTypeName(std::string_view text)
{
    int depth = 0;
    bool has_identifier = false;
    for (size_t i = 0; i < text.size(); ++i)
    {
        const char c = text[i];
        if (std::isalpha(static_cast<unsigned char>(c)) || c == '_')
            has_identifier = true;
        else if (std::isdigit(static_cast<unsigned char>(c)))
        {
            /// Digits are ordinary inside a type name (`Float32`, `Int8`, `Decimal32`); only a
            /// leading digit is impossible.
            if (i == 0)
                return false;
        }
        else if (c == '(')
            ++depth;
        else if (c == ')')
        {
            if (--depth < 0)
                return false;
        }
        else if (c != ',' && c != '.' && !std::isspace(static_cast<unsigned char>(c)))
            return false;
    }
    return has_identifier && depth == 0;
}

/// Trim trailing ASCII whitespace from a token span.
void trimTrailingSpaces(const char * & begin, size_t & length)
{
    while (length > 0 && std::isspace(static_cast<unsigned char>(begin[length - 1])))
        --length;
}

/// Check if a lexer token matches a given bare word name (case-insensitive).
/// Used to recognize SQL keywords (`SELECT`, `FROM`, `SETTINGS`) during the light pre-parse scan.
bool tokenMatchesBareWord(const Token & token, std::string_view bare_word_name)
{
    if (token.type != TokenType::BareWord || token.size() != bare_word_name.size())
        return false;
    return equalsCaseInsensitive(std::string_view(token.begin, token.size()), bare_word_name);
}



}

bool VectorQueryRewrite::isVectorDistanceFunctionName(std::string_view name)
{
    for (auto candidate : VECTOR_DISTANCE_FUNCTIONS)
        if (equalsCaseInsensitive(name, candidate))
            return true;
    return false;
}

String VectorQueryRewrite::rewriteVectorLiteralsToCasts(const char * begin, const char * end)
{
    if (begin >= end)
        return {};

    /// A single lexer serves both the statement check and the rewrite pass (no token copies).
    Lexer lexer(begin, end);
    if (!isSelectLike(lexer))
        return {};
    lexer.setPosition(begin);

    String new_sql;
    new_sql.reserve(static_cast<size_t>(end - begin));
    /// Set only when an array literal was actually replaced.
    bool rewrote_any = false;

    bool in_vector_function = false;
    bool is_comma = false;
    size_t function_depth = 0;
    /// Deferred decisions, resolved on the next significant token:
    bool pending_vector_function = false;  ///< saw a distance function name; awaiting `(` to confirm a call
    bool pending_group_closed = false;     ///< just closed a top-level group; awaiting next token to decide param-list vs end

    /// Raw-scan a `[...]` array starting at the opening bracket. This avoids per-element
    /// tokenization, which costs ~1500 tokens for a 768-dimensional vector.
    /// Returns a pointer past the matching `]`, or nullptr. Sets `has_identifier` when a bare
    /// identifier appears at depth 1, i.e. the array is not a pure literal.
    auto scan_array = [end](const char * open, bool & has_identifier) -> const char *
    {
        const char * p = open + 1;
        size_t depth = 1;
        bool in_string = false;
        char string_quote = '\0';
        has_identifier = false;

        while (p < end && depth > 0)
        {
            const char c = *p;
            if (in_string)
            {
                if (c == '\\')
                    ++p;
                else if (c == string_quote)
                    in_string = false;
            }
            else if (c == '\'' || c == '"')
            {
                in_string = true;
                string_quote = c;
            }
            else if (c == '[')
                ++depth;
            else if (c == ']')
            {
                if (--depth == 0)
                    return p + 1;
            }
            else if (depth == 1 && ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'))
            {
                /// `2.9802322e-7` is still a number literal: an exponent letter directly after a
                /// digit does not make the array a column reference.
                const bool is_exponent = (c == 'e' || c == 'E') && p > open + 1 && p[-1] >= '0' && p[-1] <= '9';
                if (!is_exponent)
                    has_identifier = true;
            }
            ++p;
        }
        return nullptr;
    };

    /// Rewrite `cast([...] AS Type)` -> `cast('[...]', 'Type')`. Scans forward and rewinds the lexer
    /// on any mismatch, so the caller can emit the original text.
    auto try_rewrite_cast = [&]() -> bool
    {
        const char * saved = lexer.getPosition();
        auto rewind_fail = [&]() { lexer.setPosition(saved); return false; };

        if (nextSignificantToken(lexer).type != TokenType::OpeningRoundBracket)
            return rewind_fail();
        Token open_bracket = nextSignificantToken(lexer);
        if (open_bracket.type != TokenType::OpeningSquareBracket)
            return rewind_fail();

        bool has_identifier = false;
        const char * array_end = scan_array(open_bracket.begin, has_identifier);
        if (!array_end || has_identifier)
            return rewind_fail();

        lexer.setPosition(array_end);
        if (!tokenMatchesBareWord(nextSignificantToken(lexer), "as"))
            return rewind_fail();

        Token type_token = nextSignificantToken(lexer);
        if (type_token.isEnd() || type_token.isError())
            return rewind_fail();

        /// Collect the type span: everything up to the comma or the `cast(...)` closing bracket.
        const char * type_begin = type_token.begin;
        const char * type_end = nullptr;
        const char * cast_end = nullptr;
        int type_depth = 0;
        while (!type_token.isEnd() && !type_token.isError())
        {
            if (type_token.type == TokenType::OpeningRoundBracket)
                ++type_depth;
            else if (type_token.type == TokenType::ClosingRoundBracket)
            {
                if (type_depth == 0)
                {
                    type_end = type_token.begin;
                    cast_end = type_token.end;
                    break;
                }
                --type_depth;
            }
            else if (type_token.type == TokenType::Comma && type_depth == 0)
                break;
            type_token = lexer.nextToken();
        }
        if (!type_end || !cast_end)
            return rewind_fail();

        size_t type_length = static_cast<size_t>(type_end - type_begin);
        trimTrailingSpaces(type_begin, type_length);
        if (type_length == 0)
            return rewind_fail();

        String type_text(type_begin, type_length);
        if (type_text.find('\'') != String::npos || type_text.find('\\') != String::npos)
            return rewind_fail();
        if (!isPlausibleTypeName(type_text))
            return rewind_fail();

        /// `Array(Float)` is the legacy alias of `Array(Float32)`; the key must not depend on which
        /// one the user wrote, so both normalize to the canonical form.
        String normalized;
        normalized.reserve(type_text.size());
        for (char c : type_text)
            if (!std::isspace(static_cast<unsigned char>(c)))
                normalized.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
        std::string_view type_literal = type_text;
        if (normalized == "array(float32)" || normalized == "array(float)")
            type_literal = ARRAY_FLOAT32_TYPE;

        new_sql += "cast('";
        new_sql.append(open_bracket.begin, static_cast<size_t>(array_end - open_bracket.begin));
        new_sql += "','";
        new_sql.append(type_literal.data(), type_literal.size());
        new_sql += "')";

        lexer.setPosition(cast_end);
        return true;
    };

    /// Rewrite a bare `[...]` array (optionally with a `::Type` postfix) as `cast('[...]', 'Type')`.
    /// `[...]::Array(Float32)` uses the given type; a plain `[...]` defaults to `Array(Float32)`.
    auto try_rewrite_bare_array = [&](const Token & bracket_token) -> bool
    {
        bool has_identifier = false;
        const char * array_end = scan_array(bracket_token.begin, has_identifier);
        if (!array_end || has_identifier)
            return false;

        std::string_view type_literal = ARRAY_FLOAT32_TYPE;
        const char * consume_end = array_end;
        String suffix_type;

        /// Optional `::Type` suffix.
        lexer.setPosition(array_end);
        if (nextSignificantToken(lexer).type == TokenType::DoubleColon)
        {
            Token type_token = nextSignificantToken(lexer);
            if (!type_token.isEnd() && !type_token.isError())
            {
                const char * type_begin = type_token.begin;
                const char * type_end = type_token.begin;
                int type_depth = 0;
                while (true)
                {
                    if (type_token.isEnd() || type_token.isError())
                        break;
                    /// A closing `)` at depth 0 belongs to the enclosing call, not to the type
                    /// (`x::Type` is not parenthesized), so stop BEFORE it and leave it in place.
                    if ((type_token.type == TokenType::ClosingRoundBracket || type_token.type == TokenType::Comma)
                        && type_depth == 0)
                    {
                        type_end = type_token.begin;
                        break;
                    }
                    if (type_token.type == TokenType::OpeningRoundBracket)
                        ++type_depth;
                    else if (type_token.type == TokenType::ClosingRoundBracket)
                        --type_depth;
                    type_end = type_token.end;
                    type_token = lexer.nextToken();
                }

                size_t type_length = static_cast<size_t>(type_end - type_begin);
                trimTrailingSpaces(type_begin, type_length);
                if (type_length > 0)
                {
                    String text(type_begin, type_length);
                    if (isPlausibleTypeName(text))
                    {
                        suffix_type = std::move(text);
                        type_literal = suffix_type;
                        consume_end = type_end;
                    }
                }
            }
        }
        if (consume_end == array_end)
            lexer.setPosition(array_end);

        new_sql += "cast('";
        new_sql.append(bracket_token.begin, static_cast<size_t>(array_end - bracket_token.begin));
        new_sql += "','";
        new_sql.append(type_literal.data(), type_literal.size());
        new_sql += "')";

        lexer.setPosition(consume_end);
        return true;
    };

    while (true)
    {
        Token token = lexer.nextToken();
        if (token.isEnd() || token.isError())
        {
            new_sql.append(token.begin, token.size());
            break;
        }

        const bool significant = token.isSignificant();

        /// Resolve the deferred decisions on the first significant token (no lexer copies).
        if (significant)
        {
            if (pending_vector_function)
            {
                pending_vector_function = false;
                if (token.type == TokenType::OpeningRoundBracket)
                {
                    in_vector_function = true;
                    function_depth = 0;
                    is_comma = false;
                }
            }
            if (pending_group_closed)
            {
                pending_group_closed = false;
                if (token.type == TokenType::OpeningRoundBracket)
                    /// The group just closed was a parameter list (e.g. `LpDistance(2)` style
                    /// suffixes); the next group is the argument list, so stay in the function.
                    is_comma = false;
                else
                {
                    in_vector_function = false;
                    is_comma = false;
                }
            }
        }

        /// Detect a distance function name; confirm the call on the next significant `(`.
        if (!in_vector_function && significant && isVectorDistanceFunctionToken(token))
        {
            pending_vector_function = true;
            new_sql.append(token.begin, token.size());
            continue;
        }

        if (in_vector_function && significant)
        {
            if (token.type == TokenType::OpeningRoundBracket)
                ++function_depth;
            else if (token.type == TokenType::ClosingRoundBracket)
            {
                if (function_depth > 0 && --function_depth == 0)
                    pending_group_closed = true;
            }
            /// The reference vector is the argument after the first comma at the call's own
            /// parenthesis level (the call's opening paren is what turned the context on, so that
            /// level is depth 1). The latch matters: the array itself comes *after* the comma, so
            /// the decision has to survive from the comma to the token that starts the argument.
            else if (token.type == TokenType::Comma && function_depth == 1)
                is_comma = true;
        }
        const bool is_argument_position = is_comma;

        /// Reference-vector argument, `cast([...] AS T)` form.
        if (in_vector_function && is_argument_position && tokenMatchesBareWord(token, "cast"))
        {
            if (try_rewrite_cast())
            {
                is_comma = true;
                rewrote_any = true;
                continue;
            }
        }

        /// Reference-vector argument, bare array form.
        if (in_vector_function && is_argument_position && token.type == TokenType::OpeningSquareBracket)
        {
            if (try_rewrite_bare_array(token))
            {
                is_comma = true;
                rewrote_any = true;
                continue;
            }
        }

        new_sql.append(token.begin, token.size());
    }

    return rewrote_any ? new_sql : String{};
}


}
