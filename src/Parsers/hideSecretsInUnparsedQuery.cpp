#include <Parsers/hideSecretsInUnparsedQuery.h>

#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/IAST.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace
{

/// A token that begins with a quote or with the opening of a multiline comment
/// and runs to the end of the text, because it is not closed.
bool isNotClosed(TokenType type)
{
    return type == TokenType::ErrorSingleQuoteIsNotClosed
        || type == TokenType::ErrorDoubleQuoteIsNotClosed
        || type == TokenType::ErrorBackQuoteIsNotClosed
        || type == TokenType::ErrorMultilineCommentIsNotClosed;
}

/// Whether a token is what the lexer makes of the opening of a heredoc that is not closed: a dollar sign by itself
/// for `$$qwerty` (it has no other meaning in a query: only `JSONPath`, which is written inside a string literal,
/// uses it), and a word for `$tag$qwerty`.
bool opensHeredoc(const Token & token)
{
    if (token.type == TokenType::DollarSign)
        return true;

    return token.type == TokenType::BareWord && *token.begin == '$' && std::find(token.begin + 1, token.end, '$') != token.end;
}

bool isQuoted(TokenType type)
{
    return type == TokenType::StringLiteral || type == TokenType::HereDoc || type == TokenType::QuotedIdentifier;
}

/// A word, a number or something in quotes, as opposed to punctuation.
bool isWordOrQuoted(TokenType type)
{
    return type == TokenType::BareWord || type == TokenType::Number || type == TokenType::ErrorWrongNumber
        || type == TokenType::Error || isQuoted(type);
}

/// Tells, from the tokens of a text one after another, if the quotes of the text do not pair the way
/// the author of the text meant them to, so that what the lexer takes for string literals is not what
/// the author wrote as string literals:
///
/// - a quote, a heredoc or a multiline comment is not closed;
/// - a word touches a quote: `'Alice, 'qwerty') -- it's` has a quote missing after `Alice` and an even number of quotes,
///   and the lexer makes of it the string literal `'Alice, '`, the word `qwerty` and the string literal `') -- it'`.
///   A query has punctuation or whitespace next to a quote.
class QuotePairing
{
public:
    bool isBrokenAt(const Token & token)
    {
        const bool word_touches_quote = (isQuoted(prev_type) && isWordOrQuoted(token.type)) || (isWordOrQuoted(prev_type) && isQuoted(token.type));
        prev_type = token.type;
        return word_touches_quote || isNotClosed(token.type) || opensHeredoc(token);
    }

private:
    TokenType prev_type = TokenType::Whitespace;
};

/// The size of the quote of a quoted name: the Unicode quotes take three bytes.
size_t quoteSize(const Token & token)
{
    return static_cast<unsigned char>(*token.begin) == 0xE2 && token.size() >= 6 ? 3 : 1;
}

/// Whether a name speaks of a secret: `password`, `secret_access_key`, `sas_token`, `account_key`, `ssl_key_passphrase`,
/// `ssl_key_pem`, `AccountKey`, and the names that the engines and the dictionary sources declare secret
/// (`secret_keys` of `SecretArgumentsSpec`): `connection_string`, `datasource`, `headers`.
bool isNameOfSecret(std::string_view name)
{
    String lower(name);
    for (char & c : lower)
        c = toLowerASCII(c);

    static constexpr std::string_view words[] =
    {
        "password", "passwd", "passphrase", "secret", "token", "credential", "signature",
        "accountkey", "connection_string", "datasource", "header",
    };

    for (const std::string_view word : words)
        if (lower.contains(word))
            return true;

    return lower.ends_with("_key") || lower.ends_with("_pem");
}

/// Whether a token can begin a value that is written after its name without `=`: `password qwerty` in the source
/// of a dictionary. Not the punctuation that tells it is something else: `password = ...`, `headers(...)`, `password, ...`.
bool beginsValueAfterName(TokenType type)
{
    switch (type)
    {
        case TokenType::Whitespace:
        case TokenType::Comment:
        case TokenType::Equals:
        case TokenType::OpeningRoundBracket:
        case TokenType::ClosingRoundBracket:
        case TokenType::OpeningSquareBracket:
        case TokenType::ClosingSquareBracket:
        case TokenType::OpeningCurlyBrace:
        case TokenType::ClosingCurlyBrace:
        case TokenType::Comma:
        case TokenType::Semicolon:
        case TokenType::Dot:
            return false;
        default:
            return true;
    }
}

bool equalsCaseInsensitive(std::string_view lhs, std::string_view rhs)
{
    return lhs.size() == rhs.size()
        && std::equal(lhs.begin(), lhs.end(), rhs.begin(), [](char a, char b) { return toUpperIfAlphaASCII(a) == toUpperIfAlphaASCII(b); });
}

}


String hideSecretsInUnparsedQuery(
    const char * begin,
    const char * end,
    const char * from,
    const char * to,
    bool hide_quoted_identifiers,
    bool * hidden_parts,
    size_t max_size)
{
    String res;
    bool hidden = false;

    /// The first token with a quote, and the size of `res` when the lexer gets to it.
    const char * first_quote = nullptr;
    size_t size_before_first_quote = 0;
    bool first_quote_is_in_hidden_value = false;

    /// The context of the values that are not string literals.
    bool has_identified = false;                    /// IDENTIFIED is somewhere before in the statement.
    bool after_identified_by = false;
    bool after_name_of_secret = false;              /// password "qwerty"
    bool after_name_of_secret_and_equals = false;   /// password = qwerty

    /// A value that is not in quotes has no end of its own, and it is not necessarily one token:
    /// `IDENTIFIED BY abc-qwerty`, `password = @qwerty`. So it is hidden as a whole, up to the next whitespace.
    /// A comment does not end it: it is what the lexer makes of the rest of `abc--qwerty`.
    bool in_value_without_quotes = false;
    bool value_without_quotes_is_in_result = false;

    QuotePairing quote_pairing;

    Lexer lexer(begin, end);
    while (true)
    {
        const Token token = lexer.nextToken();
        if (token.isEnd())
            break;

        const bool in_result = from <= token.begin && token.begin < to;
        const bool quotes_are_not_paired = quote_pairing.isBrokenAt(token);

        if ((isQuoted(token.type) || quotes_are_not_paired) && !first_quote)
        {
            first_quote = token.begin;
            size_before_first_quote = res.size();
            first_quote_is_in_hidden_value = in_value_without_quotes && value_without_quotes_is_in_result;
        }

        if (quotes_are_not_paired)
        {
            /// The quotes do not pair the way the author of the query meant them to, and this starts at some quote
            /// before, so what the lexer takes for string literals up to here, and after that, is not necessarily what
            /// the author wrote as string literals.
            /// There is nothing to hide though if the text ends with the very quote that is not closed.
            const size_t size_of_opening = token.type == TokenType::ErrorMultilineCommentIsNotClosed ? 2 : 1;
            if (first_quote == token.begin && token.size() <= size_of_opening && token.end == end)
            {
                if (in_result)
                    res.append(token.begin, token.end);
            }
            else if (first_quote < to && from < to)
            {
                /// Everything from the first quote is hidden.
                /// If that quote is before the returned part, nothing of the part is returned yet.
                res.resize(size_before_first_quote);
                /// If that quote continues a value that is hidden already, the placeholder of the value stands for it too.
                if (!first_quote_is_in_hidden_value)
                    res += HIDDEN_SECRET;
                hidden = true;
            }
            break;
        }

        if (token.type == TokenType::Whitespace)
            in_value_without_quotes = false;

        bool hide = false;
        if (in_value_without_quotes)
        {
            hide = true;
        }
        else
        {
            const bool is_value = after_identified_by || after_name_of_secret_and_equals;
            switch (token.type)
            {
                case TokenType::StringLiteral:
                case TokenType::HereDoc:
                    hide = true;
                    break;
                case TokenType::QuotedIdentifier:
                    hide = hide_quoted_identifiers || is_value || after_name_of_secret;
                    break;
                default:
                    /// Whatever the value begins with: a word, a number, punctuation, or what the lexer takes for a comment.
                    if ((is_value && token.type != TokenType::Whitespace) || (after_name_of_secret && beginsValueAfterName(token.type)))
                    {
                        hide = true;
                        in_value_without_quotes = true;
                        value_without_quotes_is_in_result = false;
                    }
                    break;
            }
        }

        if (in_result && (!max_size || res.size() < max_size))
        {
            if (!hide)
            {
                res.append(token.begin, token.end);
            }
            else if (in_value_without_quotes)
            {
                /// All the tokens of the value are replaced with one placeholder.
                if (!value_without_quotes_is_in_result)
                    res += HIDDEN_SECRET;
                value_without_quotes_is_in_result = true;
            }
            else if (token.type == TokenType::QuotedIdentifier)
            {
                /// The quotes are kept: in the dialects that quote string literals this way it stays a string literal.
                const size_t quote_size = quoteSize(token);
                res.append(token.begin, quote_size);
                res += HIDDEN_SECRET;
                res.append(token.end - quote_size, quote_size);
            }
            else
            {
                res += HIDDEN_SECRET_LITERAL;
            }

            hidden |= hide;
        }

        if (!token.isSignificant())
            continue;

        const bool was_after_name_of_secret = after_name_of_secret;
        after_identified_by = false;
        after_name_of_secret = false;
        after_name_of_secret_and_equals = false;

        /// The next statement, even if the semicolon is taken for a part of a value.
        if (token.type == TokenType::Semicolon)
            has_identified = false;

        /// A hidden token is recognized as well: it can be `BY` of `IDENTIFIED WITH sha256_password BY qwerty`,
        /// or the name of a secret that a value without quotes runs into: `password = a,secret_access_key = b`.
        /// It can only make more tokens hidden.
        switch (token.type)
        {
            case TokenType::BareWord:
            {
                const std::string_view word(token.begin, token.size());
                if (equalsCaseInsensitive(word, "IDENTIFIED"))
                    has_identified = true;
                else if (has_identified && equalsCaseInsensitive(word, "BY"))
                    after_identified_by = true;
                else
                    after_name_of_secret = isNameOfSecret(word);
                break;
            }
            case TokenType::QuotedIdentifier:
            {
                const size_t quote_size = quoteSize(token);
                after_name_of_secret = isNameOfSecret({token.begin + quote_size, token.size() - 2 * quote_size});
                break;
            }
            case TokenType::Equals:
                after_name_of_secret_and_equals = was_after_name_of_secret;
                break;
            default:
                break;
        }
    }

    if (hidden_parts)
        *hidden_parts = hidden;
    return res;
}

String hideSecretsInUnparsedQuery(std::string_view query, bool hide_quoted_identifiers, bool * hidden_parts)
{
    const char * begin = query.data();
    const char * end = begin + query.size();
    return hideSecretsInUnparsedQuery(begin, end, begin, end, hide_quoted_identifiers, hidden_parts);
}


namespace
{

/// The tokens that a value is written with: a secret is one of them, or an expression made of them.
/// A word is a value in the text of a query, and it is a keyword in the text that a query is formatted to
/// with all the names quoted.
bool carriesValue(TokenType type, bool is_formatted_query)
{
    return type == TokenType::StringLiteral || type == TokenType::HereDoc || type == TokenType::Number
        || type == TokenType::QuotedIdentifier || (type == TokenType::BareWord && !is_formatted_query);
}

/// What a token means, regardless of how it is written, so that a token of the query can be compared with a token
/// of the text that the query is formatted to: `'a''b'`, `'a\'b'` and `$$a'b$$` are the same string,
/// `0x10` and `16` are the same number.
///
/// A name is the same as a string literal with this text. A value can be written as a name in some places
/// (`PASSWORD qwerty` in the source of a dictionary), and it is formatted with quotes then, as every name is here.
String valueOfToken(const Token & token)
{
    if (token.type != TokenType::BareWord)
    {
        Tokens tokens(token.begin, token.end);
        IParser::Pos pos(tokens, /*max_depth=*/ 0, /*max_backtracks=*/ 0);
        Expected expected;
        ASTPtr node;

        if (token.type == TokenType::QuotedIdentifier)
        {
            if (ParserIdentifier().parse(pos, node, expected))
                if (const auto * identifier = node->as<ASTIdentifier>())
                    return "string " + identifier->name();
        }
        else if (ParserLiteral().parse(pos, node, expected))
        {
            if (const auto * literal = node->as<ASTLiteral>())
            {
                if (literal->value.getType() == Field::Types::String)
                    return "string " + literal->value.safeGet<String>();
                return "literal " + applyVisitor(FieldVisitorToString(), literal->value);
            }
        }
    }

    return "string " + String(token.begin, token.end);
}

/// What a query with secrets shows and what it hides when it is formatted for logging.
///
/// The AST does not tell which of its nodes are secret: every node hides its own secrets while it is formatted
/// (`ASTFunction` asks the engine about its arguments, `ASTAuthenticationData` hides a password, and so on).
/// So the AST is formatted with the secrets and without them, and the values that are in the first text
/// and are not in the second one are the secrets. It does not depend on what kinds of secrets there are.
///
/// Only the values are compared, not the keywords: a query that sets a password is formatted without
/// the whole `BY 'qwerty'`, and it is not `BY` that is secret there.
struct ValuesOfFormattedQuery
{
    /// The values that are hidden, and whether a token of the query has this value.
    UnorderedMapWithMemoryTracking<String, bool> hidden;
    /// The values that the text without the secrets has, and how many times: it is what the log of such a query has.
    /// A value can be shown in one place and be a secret in another one that the AST does not have:
    /// `TO File('x') SETTINGS base_backup = S3('url', 'key', 'x'), base_backup = DEFAULT`. So a token of the query
    /// is shown only while the formatted text has more occurrences of its value than the tokens before it take.
    UnorderedMapWithMemoryTracking<String, size_t> shown;
};

ValuesOfFormattedQuery findValuesOfFormattedQuery(const IAST & ast)
{
    ValuesOfFormattedQuery res;
    UnorderedMapWithMemoryTracking<String, Int64> counts;

    auto read_values = [&](bool show_secrets)
    {
        WriteBufferFromOwnString buf;
        /// Every name is quoted, so that a name is told from a keyword.
        IAST::FormatSettings settings(/*one_line=*/ true, IdentifierQuotingRule::Always, IdentifierQuotingStyle::Backticks, show_secrets);
        ast.format(buf, settings);

        const String & text = buf.str();
        Lexer lexer(text.data(), text.data() + text.size());
        for (Token token = lexer.nextToken(); !token.isEnd(); token = lexer.nextToken())
        {
            /// A keyword is not a value: a string literal of the query with the text of a keyword is not shown by it.
            /// Otherwise a literal that the AST does not have would be shown in `backup TABLE ... 'BACKUP'`:
            /// the keyword is formatted as `BACKUP`, and the word `backup` of the query does not take it.
            if (!carriesValue(token.type, /*is_formatted_query=*/ true))
                continue;

            String value = valueOfToken(token);
            counts[value] += show_secrets ? 1 : -1;
            if (!show_secrets)
                ++res.shown[std::move(value)];
        }
    };

    read_values(/*show_secrets=*/ true);
    read_values(/*show_secrets=*/ false);

    for (const auto & [value, count] : counts)
        if (count > 0)
            res.hidden.emplace(value, false);
    return res;
}

/// Closes the brackets that the first `num_tokens` tokens leave open.
void appendClosingBrackets(String & text, const VectorWithMemoryTracking<Token> & tokens, size_t num_tokens)
{
    String closing_brackets;
    for (size_t i = 0; i < num_tokens; ++i)
    {
        switch (tokens[i].type)
        {
            case TokenType::OpeningRoundBracket:
                closing_brackets += ')';
                break;
            case TokenType::OpeningSquareBracket:
                closing_brackets += ']';
                break;
            case TokenType::OpeningCurlyBrace:
                closing_brackets += '}';
                break;
            case TokenType::ClosingRoundBracket:
            case TokenType::ClosingSquareBracket:
            case TokenType::ClosingCurlyBrace:
                /// If it does not match, the parser rejects the query.
                if (!closing_brackets.empty())
                    closing_brackets.pop_back();
                break;
            default:
                break;
        }
    }

    text.append(closing_brackets.rbegin(), closing_brackets.rend());
}

/// Whether the parser has stopped for the keyword `VALUES`: an `INSERT` query is complete with it, its data is not parsed.
bool isWaitingForValues(const Expected & expected)
{
    return std::any_of(expected.variants.begin(), expected.variants.end(),
        [](const char * variant) { return std::string_view("VALUES") == variant; });
}

/// How many times the query is parsed, at most, to find the part of it that can be parsed.
constexpr size_t MAX_PARSE_ATTEMPTS = 16;

}


String hideSecretsInQueryWithSyntaxError(
    std::string_view query,
    bool allow_settings_after_format_in_insert,
    bool implicit_select,
    size_t max_parser_depth,
    size_t max_parser_backtracks)
{
    const char * const begin = query.data();
    const char * const end = begin + query.size();

    VectorWithMemoryTracking<Token> tokens;
    {
        QuotePairing quote_pairing;
        Lexer lexer(begin, end);
        for (Token token = lexer.nextToken(); !token.isEnd(); token = lexer.nextToken())
        {
            /// It is unknown where the string literals are, so no part of the query is to be trusted.
            if (quote_pairing.isBrokenAt(token))
                return hideSecretsInUnparsedQuery(query);

            if (token.isSignificant())
                tokens.push_back(token);
        }
    }

    /// The part of the query that is parsed: the first `num_parsed_tokens` tokens of it,
    /// and the AST of what this part is completed to.
    size_t num_parsed_tokens = tokens.size();
    ASTPtr ast;
    String completed_query;

    /// All the attempts share one budget of backtracks, so that a query with a syntax error is not parsed
    /// with many times the budget of one query. If it is spent, no part of the query is taken as parsed.
    /// Zero means no limit.
    /// The parser takes the limit as `uint32_t`, and zero is no limit for it, so the budget must stay in this range:
    /// otherwise what is left of it can be narrowed to zero.
    size_t remaining_backtracks = std::min<size_t>(max_parser_backtracks, std::numeric_limits<uint32_t>::max());
    auto has_backtracks = [&] { return !max_parser_backtracks || remaining_backtracks; };

    for (size_t attempt = 0; attempt < MAX_PARSE_ATTEMPTS && num_parsed_tokens && !ast && has_backtracks();)
    {
        const size_t parsed_size = tokens[num_parsed_tokens - 1].end - begin;
        completed_query.assign(begin, parsed_size);
        appendClosingBrackets(completed_query, tokens, num_parsed_tokens);

        /// Where the parser stops in `completed_query`.
        size_t stop = 0;
        bool has_values = false;

        while (attempt < MAX_PARSE_ATTEMPTS && has_backtracks())
        {
            ++attempt;

            const char * pos = completed_query.data();
            const char * completed_query_end = pos + completed_query.size();
            ParserQuery parser(completed_query_end, allow_settings_after_format_in_insert, implicit_select);
            ParserDiagnostics diagnostics;
            String error_message;

            ast = tryParseQuery(
                parser,
                pos,
                completed_query_end,
                error_message,
                /*hilite=*/ false,
                /*description=*/ "",
                /*allow_multi_statements=*/ false,
                /*max_query_size=*/ 0,
                max_parser_depth,
                remaining_backtracks,
                /*skip_insignificant=*/ true,
                &diagnostics);

            remaining_backtracks -= std::min(remaining_backtracks, diagnostics.backtracks);

            if (ast)
                break;

            /// The token of the error message is not always where the parser stops:
            /// for a bracket that is not closed it is the bracket.
            const char * stop_pos = diagnostics.error_token.begin;
            if (diagnostics.expected.max_parsed_pos && (!stop_pos || stop_pos < diagnostics.expected.max_parsed_pos))
                stop_pos = diagnostics.expected.max_parsed_pos;
            stop = stop_pos ? stop_pos - completed_query.data() : parsed_size;

            /// If the parser reads the whole part and needs the keyword to finish, give it the keyword, once.
            if (stop < parsed_size || has_values || !isWaitingForValues(diagnostics.expected))
                break;

            completed_query.insert(stop, " VALUES ");
            has_values = true;
        }

        if (ast)
        {
            /// The data of INSERT is not parsed.
            if (const char * data = getInsertData(ast); data && static_cast<size_t>(data - completed_query.data()) < parsed_size)
                num_parsed_tokens = std::lower_bound(
                    tokens.begin(), tokens.begin() + num_parsed_tokens, begin + (data - completed_query.data()),
                    [](const Token & token, const char * pos) { return token.begin < pos; }) - tokens.begin();
            break;
        }

        /// Cut the query where the parser stops. If it stops at the end, drop the last token.
        size_t next_num_parsed_tokens = num_parsed_tokens - 1;
        if (stop < parsed_size)
            next_num_parsed_tokens = std::min<size_t>(
                next_num_parsed_tokens,
                std::lower_bound(
                    tokens.begin(), tokens.begin() + num_parsed_tokens, begin + stop,
                    [](const Token & token, const char * pos) { return token.begin < pos; }) - tokens.begin());
        num_parsed_tokens = next_num_parsed_tokens;
    }

    if (!ast)
        num_parsed_tokens = 0;

    VectorWithMemoryTracking<UInt8> hidden_tokens(num_parsed_tokens);
    if (ast)
    {
        /// It is done for an AST without secrets as well: the secrets can be in what the AST does not have.
        auto values = findValuesOfFormattedQuery(*ast);

        for (size_t i = 0; i < num_parsed_tokens; ++i)
        {
            const TokenType type = tokens[i].type;
            if (!carriesValue(type, /*is_formatted_query=*/ false))
                continue;

            const String value = valueOfToken(tokens[i]);
            if (auto it = values.hidden.find(value); it != values.hidden.end())
            {
                hidden_tokens[i] = true;
                it->second = true;
                continue;
            }

            /// Every token of the query that is shown takes one occurrence of its value in the formatted text.
            auto shown_it = values.shown.find(value);
            if (shown_it != values.shown.end() && shown_it->second)
            {
                --shown_it->second;
            }
            else if (type == TokenType::StringLiteral || type == TokenType::HereDoc)
            {
                /// A string literal that the query is formatted without, or with fewer occurrences of it. The parser
                /// has read it, and the AST does not have it, or has it in another form. It can be a secret that
                /// the AST tells nothing about: `SETTINGS base_backup = S3('url', 'key', 'qwerty'), base_backup = DEFAULT`
                /// of a `BACKUP` query leaves no `S3` in the AST.
                hidden_tokens[i] = true;
            }
        }

        /// A secret that no token of the query is found for: the parser has changed the value on the way to the AST.
        /// It is in the query in some other form, so no part of the query is to be trusted.
        if (std::any_of(values.hidden.begin(), values.hidden.end(), [](const auto & value) { return !value.second; }))
            num_parsed_tokens = 0;
    }

    String res;
    const char * pos = begin;
    for (size_t i = 0; i < num_parsed_tokens; ++i)
    {
        res.append(pos, tokens[i].begin);
        if (hidden_tokens[i])
            res += HIDDEN_SECRET_LITERAL;
        else
            res.append(tokens[i].begin, tokens[i].end);
        pos = tokens[i].end;
    }

    res += hideSecretsInUnparsedQuery(begin, end, pos, end);
    return res;
}

}
