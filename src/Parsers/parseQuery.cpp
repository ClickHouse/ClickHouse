#include <Parsers/parseQuery.h>

#include <Parsers/ParserQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/Lexer.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/hideSecretsInUnparsedQuery.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/StringUtils.h>
#include <Common/levenshteinDistance.h>
#include <Common/typeid_cast.h>
#include <Common/UTF8Helpers.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <algorithm>
#include <Parsers/ASTCreateQuery.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
}

namespace
{

/** From position in (possible multiline) query, get line number and column number in line.
  * Used in syntax error message.
  */
std::pair<size_t, size_t> getLineAndCol(const char * begin, const char * pos)
{
    size_t line = 0;

    const char * nl = nullptr;
    while ((nl = find_first_symbols<'\n'>(begin, pos)) < pos)
    {
        ++line;
        begin = nl + 1;
    }

    /// Lines numbered from 1.
    return { line + 1, pos - begin + 1 };
}


WriteBuffer & operator<< (WriteBuffer & out, const Expected & expected)
{
    if (expected.variants.empty())
        return out;

    if (expected.variants.size() == 1)
        return out << *expected.variants.begin();

    out << "one of: ";
    bool first = true;
    for (const auto & variant : expected.variants)
    {
        if (!first)
            out << ", ";
        first = false;

        out << variant;
    }
    return out;
}


/// Highlight the place of syntax error.
void writeQueryWithHighlightedErrorPositions(
    WriteBuffer & out,
    const char * begin,
    const char * end,
    const Token * positions_to_hilite,   /// must go in ascending order
    size_t num_positions_to_hilite)
{
    const char * pos = begin;
    for (size_t position_to_hilite_idx = 0; position_to_hilite_idx < num_positions_to_hilite; ++position_to_hilite_idx)
    {
        const char * current_position_to_hilite = positions_to_hilite[position_to_hilite_idx].begin;

        chassert(current_position_to_hilite <= end);
        chassert(current_position_to_hilite >= begin);

        out.write(pos, current_position_to_hilite - pos);

        if (current_position_to_hilite == end)
        {
            out << "\033[41;1m \033[0m";
            return;
        }

        ssize_t bytes_to_hilite = std::min<ssize_t>(UTF8::seqLength(*current_position_to_hilite), end - current_position_to_hilite);

        /// Bright on red background.
        out << "\033[41;1m";
        out.write(current_position_to_hilite, bytes_to_hilite);
        out << "\033[0m";
        pos = current_position_to_hilite + bytes_to_hilite;
    }
    out.write(pos, end - pos);
}


/// The query is quoted in the error message in two ways.
///
/// With `hilite`, the message is for the terminal of the user who has typed the query,
/// and the whole query is shown as it is, with the place of the error highlighted.
///
/// Without it, the message is for anyone: it is written to the server log, to `system.query_log`, to `system.errors`,
/// and whatever has sent the query writes it down as well. A part of the query that begins at the place of the error
/// is shown in it, and this part was not parsed, so it is unknown what is secret there: a query with a typo before
/// `IDENTIFIED BY 'password'` is no less likely than any other. So what is likely to be a secret is hidden,
/// see `hideSecretsInUnparsedQuery`. The position of the error is still in the message.
struct QuotedQuery
{
    const char * begin;
    /// The end of the query: no more than that is shown.
    const char * end;
    /// The end of the text that is looked at to tell if the quotes are paired in it.
    const char * text_end;
    bool hilite;
    /// The parser reads the text in a dialect that quotes string literals the way SQL quotes names.
    bool hide_quoted_identifiers;

    /// No more than this is shown of what the query has starting from some token, so no more is needed.
    static constexpr size_t max_size = 4 * SHOW_CHARS_ON_SYNTAX_ERROR;

    /// The part of the query that begins at the token `from`, to be shown without highlighting.
    [[nodiscard]] String textFrom(const Token & from) const
    {
        const char * shown_end = std::max(end, from.end);
        const char * looked_at_end = std::max(text_end, from.end);

        /// `query_masking_rules` are applied to the error message, but they are written for the text of the query
        /// as it is, and a rule can stop matching it after the secrets are hidden here: in
        /// `remote('h', 'db', 't', 'user', password)` the rule `'user', \w+` would no longer find the password.
        /// So the rules are applied first, to the part of the query that the message can show. It is not known
        /// in advance how much of it is shown: a long string literal is shown as a short placeholder.
        if (auto masker = SensitiveDataMasker::getInstance())
        {
            const std::string_view shown_part(from.begin, shown_end - from.begin);
            if (masker->hasSensitiveData(shown_part))
            {
                String masked_part(shown_part);
                masker->wipeSensitiveData(masked_part);

                /// The text before and after is kept, to tell whether the quotes are paired.
                String text;
                text.reserve((from.begin - begin) + masked_part.size() + (looked_at_end - shown_end));
                text.append(begin, from.begin);
                text += masked_part;
                const size_t to = text.size();
                text.append(shown_end, looked_at_end);

                const char * text_begin = text.data();
                return hideSecretsInUnparsedQuery(
                    text_begin, text_begin + text.size(), text_begin + (from.begin - begin), text_begin + to,
                    hide_quoted_identifiers, nullptr, max_size);
            }
        }

        return hideSecretsInUnparsedQuery(begin, looked_at_end, from.begin, shown_end, hide_quoted_identifiers, nullptr, max_size);
    }

    /// A token, to be shown by itself.
    [[nodiscard]] String token(const Token & token) const
    {
        if (hilite)
            return String(token.begin, token.end);

        return hideSecretsInUnparsedQuery(begin, std::max(text_end, token.end), token.begin, token.end, hide_quoted_identifiers);
    }
};


void writeQueryAroundTheError(
    WriteBuffer & out,
    const QuotedQuery & query,
    const Token * positions_to_hilite,
    size_t num_positions_to_hilite)
{
    if (query.hilite)
    {
        out << ":\n\n";
        writeQueryWithHighlightedErrorPositions(out, query.begin, query.end, positions_to_hilite, num_positions_to_hilite);
        out << "\n\n";
    }
    else
    {
        if (num_positions_to_hilite)
        {
            const String example = query.textFrom(positions_to_hilite[0]);
            size_t show_bytes = UTF8::computeBytesBeforeWidth(
                reinterpret_cast<const UInt8 *>(example.data()), example.size(), 0, SHOW_CHARS_ON_SYNTAX_ERROR);
            out << ": " << std::string_view(example.data(), show_bytes) << (show_bytes < example.size() ? "... " : ". ");
        }
    }
}


void writeCommonErrorMessage(
    WriteBuffer & out,
    const QuotedQuery & query,
    Token last_token,
    const std::string & query_description)
{
    const char * begin = query.begin;
    const char * end = query.end;

    out << "Syntax error";

    if (!query_description.empty())
        out << " (" << query_description << ")";

    out << ": failed at position " << (last_token.begin - begin + 1);

    if (last_token.type == TokenType::EndOfStream || last_token.type == TokenType::Semicolon)
    {
        out << " (end of query)";
    }
    else
    {
        /// Do not print too long tokens.
        const String token = query.token(last_token);
        size_t token_preview_size_bytes = UTF8::computeBytesBeforeWidth(
            reinterpret_cast<const UInt8 *>(token.data()), token.size(), 0, SHOW_CHARS_ON_SYNTAX_ERROR);

        out << " (" << std::string_view(token.data(), token_preview_size_bytes)
            << (token_preview_size_bytes < token.size() ? "..." : "") << ")";
    }

    /// If query is multiline.
    const char * nl = find_first_symbols<'\n'>(begin, end);
    if (end - nl > 1)
    {
        size_t line = 0;
        size_t col = 0;
        std::tie(line, col) = getLineAndCol(begin, last_token.begin);

        out << " (line " << line << ", col " << col << ")";
    }
}


/** A typo in a keyword is the most common syntax mistake, and the parser answers it with a list of every
  * alternative it could accept at that place - dozens of them, with the keyword the user meant being just
  * one item somewhere in the middle. Find that item by the edit distance and name it explicitly.
  *
  * Returns an empty string if there is no close enough keyword. The thresholds are deliberately tighter
  * than in `NamePrompter`: here the candidates are keywords of the language rather than names from the
  * query, so almost every short word is within a small distance of some keyword (`hits` is two edits away
  * from `WITH`), and a wrong guess is worse than no guess.
  */
std::string_view getKeywordTypoHint(const Token & last_token, const Expected & expected)
{
    if (last_token.type != TokenType::BareWord)
        return {};

    const String token(last_token.begin, last_token.end - last_token.begin);
    if (token.size() < 3)
        return {};

    /// Keywords consist of letters only, so a word with a digit in it is a name, not a mistyped keyword.
    /// Without this, aliases such as `an1` in a query with many joined tables get matched against `ANY`.
    if (std::any_of(token.begin(), token.end(), isNumericASCII))
        return {};

    /// One mistaken character, plus one more for longer words, where a transposition of two letters
    /// (`ESLECT`) already costs two edits.
    const size_t max_distance = token.size() < 6 ? 1 : 2;

    size_t best_distance = max_distance + 1;
    std::string_view best_variant;

    for (const char * variant : expected.variants)
    {
        /// Only a description that is a keyword itself can be meant literally: the parser also adds prose
        /// such as `SELECT query, possibly with UNION`. A single word cannot be a typo of a multi-word
        /// keyword either, so anything with a space is not a candidate.
        const std::string_view variant_view(variant);
        if (variant_view.size() + max_distance < token.size() || token.size() + max_distance < variant_view.size())
            continue;
        if (!std::all_of(variant_view.begin(), variant_view.end(), [](char c) { return isUpperAlphaASCII(c) || c == '_'; }))
            continue;

        const size_t distance = levenshteinDistanceCaseInsensitive(token, String(variant_view));
        /// Zero distance means the token is that keyword, so it cannot be the reason of the failure.
        if (distance > 0 && distance < best_distance)
        {
            best_distance = distance;
            best_variant = variant_view;
        }
    }

    return best_variant;
}


std::string getSyntaxErrorMessage(
    const QuotedQuery & query,
    Token last_token,
    const Expected & expected,
    const std::string & query_description)
{
    WriteBufferFromOwnString out;
    writeCommonErrorMessage(out, query, last_token, query_description);
    writeQueryAroundTheError(out, query, &last_token, 1);

    if (!expected.variants.empty())
    {
        if (const std::string_view hint = getKeywordTypoHint(last_token, expected); !hint.empty())
            out << "Maybe you meant: " << hint << ". ";

        out << "Expected " << expected;
    }

    return out.str();
}


std::string getLexicalErrorMessage(
    const QuotedQuery & query,
    Token last_token,
    const std::string & query_description)
{
    WriteBufferFromOwnString out;
    out << getErrorTokenDescription(last_token.type) << ": ";
    writeCommonErrorMessage(out, query, last_token, query_description);
    writeQueryAroundTheError(out, query, &last_token, 1);
    return out.str();
}


/// Describe a bracket as `'(' at position 42 (line 3, col 5)`.
void writeBracketPosition(WriteBuffer & out, const char * begin, const char * end, const Token & bracket)
{
    out << "'" << std::string_view(bracket.begin, bracket.end - bracket.begin)
        << "' at position " << (bracket.begin - begin + 1);

    /// If query is multiline.
    const char * nl = find_first_symbols<'\n'>(begin, end);
    if (end - nl > 1)
    {
        const auto [line, col] = getLineAndCol(begin, bracket.begin);
        out << " (line " << line << ", col " << col << ")";
    }
}


std::string getUnmatchedParenthesesErrorMessage(
    const QuotedQuery & query,
    const UnmatchedParentheses & unmatched_parens,
    Token last_token,
    const std::string & query_description)
{
    const char * begin = query.begin;
    const char * end = query.end;

    /** `checkUnmatchedParentheses` reports either a closing bracket that has nothing to close, or the whole
      * stack of brackets that are never closed - and in the latter case the first element of that stack is
      * the outermost bracket, which is a poor place to point at. In
      *   SELECT a FROM (SELECT count(* FROM t) x
      * the bracket of `count(` gets matched with the `)` that was meant to close the subquery, so the
      * leftover bracket is the one of the subquery: bracket counting alone cannot tell which of the nested
      * brackets the user forgot to close, and in a large query the outermost one is thousands of characters
      * away from the mistake.
      *
      * The token where the parser stopped does not have that problem - it is right next to the mistake
      * (`FROM` in the example above) - so report it as the error position, and list the leftover brackets
      * with their own positions separately.
      */

    const bool closing_bracket_is_unmatched
        = unmatched_parens.back().type == TokenType::ClosingRoundBracket
        || unmatched_parens.back().type == TokenType::ClosingSquareBracket;

    /** The bracket to fall back to when the parser position is of no use: the closing bracket that closes
      * nothing, or the outermost bracket that is never closed.
      *
      * A closing bracket that closes nothing has the mirror image of the problem described above. It can be
      * excessive, and then it is itself the mistake, but it can just as well be the *opening* bracket that
      * is missing - `CREATE TABLE t a UInt32, b UInt32)` - and then the closing bracket is as far from the
      * mistake as the whole column list is long. The parser stops right where the opening bracket belongs,
      * so prefer its position whenever it is before the bracket.
      */
    const Token & fallback_bracket = closing_bracket_is_unmatched ? unmatched_parens.back() : unmatched_parens.front();

    const bool point_at_parser_position = closing_bracket_is_unmatched
        ? last_token.begin < fallback_bracket.begin
        : last_token.begin > fallback_bracket.begin;

    const Token error_token = point_at_parser_position ? last_token : fallback_bracket;

    WriteBufferFromOwnString out;
    writeCommonErrorMessage(out, query, error_token, query_description);

    if (query.hilite)
    {
        /// Highlight both the brackets and the place where the parser stopped. The positions must be
        /// passed in ascending order, and the parser can stop before some of the brackets.
        UnmatchedParentheses positions_to_hilite(unmatched_parens);
        if (point_at_parser_position)
            positions_to_hilite.push_back(error_token);
        std::sort(positions_to_hilite.begin(), positions_to_hilite.end(),
            [](const Token & lhs, const Token & rhs) { return lhs.begin < rhs.begin; });

        /// The parser can stop exactly at one of the unmatched brackets, as in
        ///   CREATE TABLE t [a UInt32) ENGINE = Memory
        /// where it stops at `[` while the brackets in question are `[` and `)`. The highlighting
        /// requires strictly ascending positions, so the duplicate has to be removed.
        positions_to_hilite.erase(
            std::unique(positions_to_hilite.begin(), positions_to_hilite.end(),
                [](const Token & lhs, const Token & rhs) { return lhs.begin == rhs.begin; }),
            positions_to_hilite.end());

        writeQueryAroundTheError(out, query, positions_to_hilite.data(), positions_to_hilite.size());
    }
    else
    {
        /// Without highlighting only a fragment of the query is printed, starting from the first passed
        /// position. Show the text around the mistake rather than around the outermost bracket.
        ///
        /// When the parser stopped at the end of the query (or at the `;` that ends the statement), as in
        ///   SELECT (1, 2
        /// there is nothing after the error position to show, so the excerpt would be empty. In that case
        /// start it at the innermost bracket that is never closed: it is the one nearest to the mistake,
        /// and the excerpt then covers everything from that bracket to the end of the statement.
        const bool nothing_after_error_position
            = error_token.type == TokenType::EndOfStream || error_token.type == TokenType::Semicolon;

        const Token & excerpt_begin = nothing_after_error_position && !closing_bracket_is_unmatched
            ? unmatched_parens.back()
            : error_token;

        writeQueryAroundTheError(out, query, &excerpt_begin, 1);
    }

    out << "Unmatched parentheses: ";

    if (closing_bracket_is_unmatched && unmatched_parens.size() >= 2)
    {
        writeBracketPosition(out, begin, end, unmatched_parens.back());
        out << " does not match ";
        writeBracketPosition(out, begin, end, unmatched_parens[unmatched_parens.size() - 2]);
        out << ".";
    }
    else if (closing_bracket_is_unmatched)
    {
        writeBracketPosition(out, begin, end, unmatched_parens.back());
        out << " has no matching opening bracket.";
    }
    else
    {
        for (size_t i = 0; i < unmatched_parens.size(); ++i)
        {
            if (i != 0)
                out << ", ";
            writeBracketPosition(out, begin, end, unmatched_parens[i]);
        }
        out << (unmatched_parens.size() == 1 ? " is never closed." : " are never closed.");
    }

    return out.str();
}

}


static ASTInsertQuery * getInsertAST(const ASTPtr & ast)
{
    if (auto * explain = ast->as<ASTExplainQuery>())
    {
        if (auto explained_query = explain->getExplainedQuery())
            return explained_query->as<ASTInsertQuery>();
    }
    else
        return ast->as<ASTInsertQuery>();

    return nullptr;
}

static ASTCreateQuery * getCreateAST(const ASTPtr & ast)
{
    if (auto * explain = ast->as<ASTExplainQuery>())
    {
        if (auto explained_query = explain->getExplainedQuery())
            return explained_query->as<ASTCreateQuery>();
    }
    else
        return ast->as<ASTCreateQuery>();

    return nullptr;
}

const char * getInsertData(const ASTPtr & ast)
{
    if (const auto * insert = getInsertAST(ast))
        return insert->data;
    if (const auto * create = getCreateAST(ast))
        return create->insert_data;
    return nullptr;
}

ASTPtr tryParseQuery(
    IParser & parser,
    const char * & _out_query_end, /* also query begin as input parameter */
    const char * all_queries_end,
    std::string & out_error_message,
    bool hilite,
    const std::string & query_description,
    bool allow_multi_statements,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks,
    bool skip_insignificant,
    ParserDiagnostics * diagnostics)
{
    /// The caller owns `diagnostics` and may reuse it across queries, so start from a clean slate:
    /// everything the parse fills in is an output, and only the knobs the caller set - highlighting
    /// and the literal token map - are kept.
    if (diagnostics)
    {
        diagnostics->expected.variants.clear();
        diagnostics->expected.max_parsed_pos = nullptr;
        diagnostics->expected.highlights.clear();
        diagnostics->expected.failed_keyword_readings.reset();
        diagnostics->expected.failed_subquery_readings.reset();
        diagnostics->expected.failed_literal_readings.reset();
        diagnostics->expected.failed_data_type_readings.reset();
        diagnostics->error_token = Token{};
        diagnostics->backtracks = 0;
    }

    const char * query_begin = _out_query_end;
    Tokens tokens(query_begin, all_queries_end, max_query_size, skip_insignificant);
    /// NOTE: consider use UInt32 for max_parser_depth setting.
    IParser::Pos token_iterator(tokens, static_cast<uint32_t>(max_parser_depth), static_cast<uint32_t>(max_parser_backtracks));

    if (token_iterator->isEnd()
        || token_iterator->type == TokenType::Semicolon)
    {
        // Token iterator skips over comments, so we'll get this error for queries
        // like this:
        // "
        // -- just a comment
        // ;
        //"
        out_error_message = "Empty query";

        /// Name what was empty, the same way the syntax errors below do. The text is not always a query
        /// the user has sent: it can be a fragment parsed on its own, such as the value of a setting
        /// (`parallel_replicas_custom_key`, `additional_result_filter`) or a stored expression, and a
        /// bare `Empty query` gives nothing to look for in that case.
        if (!query_description.empty())
            out_error_message += " (" + query_description + ")";

        if (diagnostics)
            diagnostics->error_token = *token_iterator;

        // Advance the position, so that we can use this parser for stream parsing
        // even in presence of such queries.
        _out_query_end = token_iterator->begin;
        return nullptr;
    }

    /// End of the current statement (next `;` or end of input), used to scope error
    /// messages in multi-statement input (issue #101509). Walks a fresh iterator
    /// (the parser's may have backtracked). `ErrorMaxQuerySizeExceeded` is terminal:
    /// once `pos` is past `max_query_size`, `nextToken` forces that type on every
    /// call (including the natural `EndOfStream`), so we must stop on it or loop
    /// forever. Other lexer errors are recoverable - `pos` keeps advancing.
    /// `min_end` clamps against `size_t` underflow in `writeQueryAroundTheError`.
    auto current_statement_end = [&](const char * min_end) -> const char *
    {
        IParser::Pos iter(tokens, static_cast<uint32_t>(max_parser_depth), static_cast<uint32_t>(max_parser_backtracks));
        while (!iter->isEnd()
            && iter->type != TokenType::ErrorMaxQuerySizeExceeded
            && iter->type != TokenType::Semicolon)
            ++iter;
        return std::max(iter->end, min_end);
    };

    /// The parse reports into the caller's `Expected` when one is supplied (it may have
    /// highlighting enabled, and it carries the expected-token variants back to the caller).
    Expected local_expected;
    Expected & expected = diagnostics ? diagnostics->expected : local_expected;

    /** A shortcut - if Lexer found invalid tokens, fail early without full parsing.
      * But there are certain cases when invalid tokens are permitted:
      * 1. INSERT queries can have arbitrary data after the FORMAT clause, that is parsed by a different parser.
      * 2. It can also be the case when there are multiple queries separated by semicolons, and the first queries are ok
      * while subsequent queries have syntax errors.
      *
      * This shortcut is needed to avoid complex backtracking in case of obviously erroneous queries.
      */
    /// 3. A dialect parser's raw text may contain tokens the SQL lexer rejects (e.g. PromQL's `=~`)
    /// to find the statement end. It also skips case 1's carve-out: raw text has no FORMAT clause.
    IParser::Pos lookahead(token_iterator);
    IParser::Pos set_lookahead(token_iterator);
    const bool committed_to_set = parser.consumesRawText() && isCommittedToSetQuery(set_lookahead);
    const bool consumes_raw_text = parser.consumesRawText() && !committed_to_set;

    /// The query as an error message quotes it. The dialects whose parsers read the raw text
    /// quote string literals with double quotes and backticks, which the lexer takes for names.
    auto quoted_query = [&](const char * statement_end)
    {
        /// A text that is one query is looked at as a whole: a quote that is not closed after a `;` tells that the `;`
        /// is inside a string literal. A text of many queries is not: to look through the rest of it
        /// for every query with an error is quadratic.
        const char * text_end = allow_multi_statements ? statement_end : std::max(statement_end, all_queries_end);
        return QuotedQuery{query_begin, statement_end, text_end, hilite, /*hide_quoted_identifiers=*/ consumes_raw_text};
    };
    /// The walk below also matches the brackets. If they match up to the first `;` or the end, and the parse does not
    /// look past it, `checkUnmatchedParentheses` would find nothing in this statement, so it is skipped.
    const char * brackets_match_until = nullptr;
    if (consumes_raw_text || (!ParserKeyword(Keyword::INSERT_INTO).ignore(lookahead) && !ParserKeyword(Keyword::CREATE).ignore(lookahead)))
    {
        /// A closing bracket that matches nothing stays on the stack, so the stack never gets empty again.
        VectorWithMemoryTracking<TokenType> open_brackets;
        while (lookahead->type != TokenType::Semicolon && lookahead->type != TokenType::EndOfStream)
        {
            const TokenType type = lookahead->type;
            if (type == TokenType::OpeningRoundBracket || type == TokenType::OpeningSquareBracket)
            {
                open_brackets.push_back(type);
            }
            else if (type == TokenType::ClosingRoundBracket || type == TokenType::ClosingSquareBracket)
            {
                const TokenType opening
                    = type == TokenType::ClosingRoundBracket ? TokenType::OpeningRoundBracket : TokenType::OpeningSquareBracket;
                if (!open_brackets.empty() && open_brackets.back() == opening)
                    open_brackets.pop_back();
                else
                    open_brackets.push_back(type);
            }

            if (lookahead->isError() && (!consumes_raw_text || lookahead->type == TokenType::ErrorMaxQuerySizeExceeded))
            {
                // Advance the position for further processing of possible test hint.
                // Capture max() BEFORE current_statement_end, which walks fresh tokens
                // and would otherwise inflate the max-visited position.
                _out_query_end = token_iterator.max().end;
                if (diagnostics)
                    diagnostics->error_token = *lookahead;

                /// A caller that asked for highlighting expects them for the prefix that is fine even
                /// when the query as a whole is not - an editor keeps coloring while the user types -
                /// and only a parse produces them, so the shortcut cannot skip it. The result of that
                /// parse is thrown away: the lexical error below is the better message, and it is the
                /// one this position has always reported. What the shortcut existed to avoid is paid
                /// here instead, which is why only a caller that asked for highlighting pays it: the
                /// parse of an obviously erroneous query can backtrack up to `max_parser_backtracks`
                /// and, on reaching it, report by throwing rather than by returning.
                if (diagnostics && diagnostics->expected.enable_highlighting)
                {
                    ASTPtr discarded;
                    IParser::Pos highlighting_iterator(token_iterator);
                    parser.parse(highlighting_iterator, discarded, expected);
                }

                out_error_message = getLexicalErrorMessage(
                    quoted_query(current_statement_end(lookahead->end)), *lookahead, query_description);
                return nullptr;
            }

            ++lookahead;
        }

        if (open_brackets.empty())
            brackets_match_until = lookahead->begin;

        /// We should not spoil the info about maximum parsed position in the original iterator.
        tokens.reset();
    }

    ASTPtr res;
    const bool parse_res = parser.parse(token_iterator, res, expected);
    if (diagnostics)
        diagnostics->backtracks = token_iterator.backtracks;
    const auto last_token = token_iterator.max();
    _out_query_end = last_token.end;

    /// Also check on the AST level, because the generated AST depth can be greater than the recursion depth of the parser.
    if (res && max_parser_depth)
        res->checkDepth(max_parser_depth);

    /// If parsed query ends at data for insertion. Data for insertion could be
    /// in any format and not necessary be lexical correct, so we can't perform
    /// most of the checks.
    if (res && getInsertData(res))
    {
        return res;
    }

    // More granular checks for queries other than INSERT w/inline data.
    /// Lexical error, unless the parser read the raw text itself and only used the tokens
    /// to delimit the statement (see IParser::consumesRawText). An input committed to SET
    /// is ordinary SQL even under a raw-text dialect, so it keeps the lexical error.
    /// Exceeding `max_query_size` is an error for any parser.
    if (last_token.isError() && (!consumes_raw_text || last_token.type == TokenType::ErrorMaxQuerySizeExceeded))
    {
        if (diagnostics)
            diagnostics->error_token = last_token;
        out_error_message = getLexicalErrorMessage(
            quoted_query(current_statement_end(last_token.end)), last_token, query_description);
        return nullptr;
    }

    /// Unmatched parentheses. Skipped for raw-text parsers: `TokenIterator::isValid()` stops at
    /// the first error token, so a lexer-rejected token before a later `)` reads as unmatched.
    /// Only the parens inside the current statement are reported, so the walk stops after it once every
    /// bracket is closed: walking the rest of a multi-statement input for each statement is quadratic.
    UnmatchedParentheses unmatched_parens;
    if (!consumes_raw_text && !(brackets_match_until && last_token.begin <= brackets_match_until))
        unmatched_parens = checkUnmatchedParentheses(TokenIterator(tokens), last_token.end);
    if (!unmatched_parens.empty())
    {
        /// `checkUnmatchedParentheses` can walk past the current statement, so it can
        /// report parens that live in later statements. Restrict to parens inside
        /// the current statement; otherwise the highlight loop in
        /// `writeQueryWithHighlightedErrorPositions` asserts on positions past `end`.
        const char * statement_end = current_statement_end(last_token.end);
        UnmatchedParentheses scoped_parens;
        for (const auto & paren : unmatched_parens)
        {
            if (paren.begin >= query_begin && paren.begin < statement_end)
            {
                scoped_parens.push_back(paren);
                /// Extend `statement_end` to cover the paren itself: a multi-byte token
                /// at the very boundary must not underflow `size_t` in the formatter.
                statement_end = std::max(paren.end, statement_end);
            }
        }

        if (!scoped_parens.empty())
        {
            if (diagnostics)
                diagnostics->error_token = scoped_parens[0];
            out_error_message = getUnmatchedParenthesesErrorMessage(
                quoted_query(statement_end), scoped_parens, last_token, query_description);
            return nullptr;
        }
    }

    IParser::Pos this_query_end_pos = token_iterator;
    while (!this_query_end_pos->isEnd() && !this_query_end_pos->isError()
        && this_query_end_pos->type != TokenType::Semicolon)
        ++this_query_end_pos;

    if (!parse_res)
    {
        /// Generic parse error.
        if (diagnostics)
            diagnostics->error_token = last_token;
        out_error_message = getSyntaxErrorMessage(quoted_query(this_query_end_pos->end),
            last_token, expected, query_description);
        return nullptr;
    }

    /// Excessive input after query. Parsed query must end with end of data or semicolon or data for INSERT.
    if (!token_iterator->isEnd()
        && token_iterator->type != TokenType::Semicolon)
    {
        if (diagnostics)
            diagnostics->error_token = last_token;
        expected.add(last_token.begin, "end of query");
        out_error_message = getSyntaxErrorMessage(quoted_query(this_query_end_pos->end),
            last_token, expected, query_description);
        return nullptr;
    }

    // Skip the semicolon that might be left after parsing the VALUES format.
    while (token_iterator->type == TokenType::Semicolon)
    {
        ++token_iterator;
    }

    // If multi-statements are not allowed, then after semicolon, there must
    // be no non-space characters.
    if (!allow_multi_statements
        && !token_iterator->isEnd())
    {
        if (diagnostics)
            diagnostics->error_token = last_token;
        out_error_message = getSyntaxErrorMessage(quoted_query(all_queries_end),
            last_token, {},
            (query_description.empty() ? std::string() : std::string(". "))
                + "Multi-statements are not allowed");
        return nullptr;
    }

    return res;
}


ASTPtr parseQueryAndMovePosition(
    IParser & parser,
    const char * & pos,
    const char * end,
    const std::string & query_description,
    bool allow_multi_statements,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks)
{
    std::string error_message;
    ASTPtr res = tryParseQuery(
        parser, pos, end, error_message, false, query_description, allow_multi_statements,
        max_query_size, max_parser_depth, max_parser_backtracks, true);

    if (res)
        return res;

    throw Exception::createDeprecated(error_message, ErrorCodes::SYNTAX_ERROR);
}


ASTPtr parseQuery(
    IParser & parser,
    const char * begin,
    const char * end,
    const std::string & query_description,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks)
{
    return parseQueryAndMovePosition(parser, begin, end, query_description, false, max_query_size, max_parser_depth, max_parser_backtracks);
}


ASTPtr parseQuery(
    IParser & parser,
    const std::string & query,
    const std::string & query_description,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks)
{
    return parseQuery(parser, query.data(), query.data() + query.size(), query_description, max_query_size, max_parser_depth, max_parser_backtracks);
}


ASTPtr parseQuery(
    IParser & parser,
    const std::string & query,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks)
{
    return parseQuery(parser, query.data(), query.data() + query.size(), parser.getName(), max_query_size, max_parser_depth, max_parser_backtracks);
}


ASTPtr parseQueryFromText(IParser & parser, std::string_view query)
{
    return parseQuery(parser, query.data(), query.data() + query.size(), "", 0, 0, 0);
}


std::pair<const char *, bool> splitMultipartQuery(
    const std::string & queries,
    Strings & queries_list,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks,
    bool allow_settings_after_format_in_insert,
    bool implicit_select)
{
    ASTPtr ast;

    const char * begin = queries.data(); /// begin of current query
    const char * pos = begin; /// parser moves pos from begin to the end of current query
    const char * end = begin + queries.size();

    ParserQuery parser(end, allow_settings_after_format_in_insert, implicit_select);

    queries_list.clear();

    while (pos < end)
    {
        begin = pos;

        ast = parseQueryAndMovePosition(parser, pos, end, "", true, max_query_size, max_parser_depth, max_parser_backtracks);

        bool is_insert_with_data = false;
        if (ASTInsertQuery * insert = getInsertAST(ast); insert && insert->data)
        {
            /// Data for INSERT is broken on the new line
            pos = insert->data;
            while (*pos && *pos != '\n')
                ++pos;
            insert->end = pos;
            is_insert_with_data = true;
        }
        else if (ASTCreateQuery * create = getCreateAST(ast); create && create->insert_data)
        {
            pos = create->insert_data;
            while (*pos && *pos != '\n')
                ++pos;
            create->insert_data_end = pos;
            is_insert_with_data = true;
        }

        /// `pos` now points at the end of the current query. For an INSERT with inline data this is the
        /// boundary of the data line and must not be extended further, otherwise a trailing comment would
        /// be handed to the format reader as input data.
        const char * query_end = pos;

        /// Skip trailing whitespace and semicolons before the next query.
        while (isWhitespaceASCII(*pos) || *pos == ';')
            ++pos;

        /// If only whitespace and/or comments remain, there is no further query to parse. Consume the rest
        /// so the trailing comment is not handed to the parser as a separate, comment-only `Empty query`.
        Tokens tokens(pos, end, max_query_size, true);
        IParser::Pos token_iterator(tokens, static_cast<uint32_t>(max_parser_depth), static_cast<uint32_t>(max_parser_backtracks));

        if (token_iterator->isEnd())
        {
            pos = end;
            /// For a non-INSERT query fold the trailing comment into the returned fragment (it is harmless);
            /// for an INSERT keep the boundary at the data line so the tail is dropped rather than parsed as data.
            if (!is_insert_with_data)
                query_end = end;
        }

        queries_list.emplace_back(queries.substr(begin - queries.data(), query_end - begin));
    }

    return std::make_pair(begin, pos == end);
}


}
