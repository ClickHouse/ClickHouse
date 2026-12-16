#pragma once

#include <base/types.h>

#include <string_view>
#include <vector>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Lexer for LogsQL - the query language of VictoriaLogs.
/// https://docs.victoriametrics.com/victorialogs/logsql/
///
/// It closely follows the lexer of the reference implementation
/// (lib/logstorage/parser.go in the VictoriaLogs repository, Apache 2.0):
///   - a token is a maximal run of "word" characters (ASCII alphanumeric, '_', and non-ASCII characters);
///   - strings are quoted with double quotes or backticks (Go syntax) or with single quotes;
///   - "=~", "!=", "!~" are two-character tokens, any other special character is a single-character token;
///   - '#' starts a comment which spans to the end of the line;
///   - adjacent (not separated by whitespace) tokens are glued into "compound tokens"
///     with the glue characters '+', '-', '/', ':', '.', '$' (see nextCompoundToken),
///     so that things like `foo-bar.com:1234/path` or `2025-07-20T10:20:30+03:00` are single tokens.
///
/// The only deviation from the reference implementation: any non-ASCII character is treated
/// as a word character, while VictoriaLogs treats only Unicode letters and digits as word characters.
class LogsQLLexer
{
public:
    /// `truncated` means that `end` was clipped by `max_query_size`, so running into it
    /// is reported as an exceeded query size rather than as an end of input.
    LogsQLLexer(const char * begin_, const char * end_, bool truncated_ = false);

    /// Advances to the next token.
    void nextToken();

    /// The decoded text of the current token (for quoted tokens - the unquoted and unescaped content).
    [[nodiscard]] const String & getToken() const { return token; }

    /// The raw text of the current token as it appears in the query.
    [[nodiscard]] std::string_view getRawToken() const { return raw_token; }

    /// The raw text of the previous token.
    [[nodiscard]] const String & getPrevRawToken() const { return prev_raw_token; }

    /// Whether the current token was quoted. Quoted tokens are never keywords.
    [[nodiscard]] bool isQuoted() const { return quoted; }

    /// Whether there was whitespace (or a comment) between the previous and the current token.
    [[nodiscard]] bool skippedSpace() const { return skipped_space; }

    /// True if there are no more tokens.
    [[nodiscard]] bool isEnd() const { return raw_token.empty() && current == end; }

    /// Case-insensitive comparison of the current token with the given keywords.
    /// Quoted tokens never match keywords.
    [[nodiscard]] bool isKeyword(std::string_view keyword) const;
    [[nodiscard]] bool isKeywordAny(const VectorWithMemoryTracking<std::string_view> & keywords) const;

    /// True if the current token finishes a query part: "|", ")", ";" or end of input.
    [[nodiscard]] bool isQueryPartTrailer() const;

    /// Reads a compound token: the current token glued with the following adjacent tokens.
    /// Tokens from `stop_tokens` are not glued. Throws if the current token cannot start a compound token.
    String nextCompoundToken(const VectorWithMemoryTracking<std::string_view> & stop_tokens = {});

    /// The start of the raw text of the current token. Used to determine the consumed part of the query.
    [[nodiscard]] const char * getTokenBegin() const { return token_begin; }

    /// Last characters of the query before the current position, for error messages.
    [[nodiscard]] String context() const;

    /// Throws SYNTAX_ERROR with the current context appended to the message.
    [[noreturn]] void throwSyntaxError(const String & message) const;

    struct State
    {
        const char * current;
        const char * token_begin;
        String token;
        std::string_view raw_token;
        String prev_raw_token;
        bool quoted;
        bool skipped_space;
    };

    [[nodiscard]] State backupState() const;
    void restoreState(const State & state);

    /// Checks that if the previous token is adjacent (no whitespace in between), it is one of the allowed ones.
    /// Otherwise throws a "missing whitespace" error. Mirrors lexer.checkPrevAdjacentToken from VictoriaLogs.
    void checkPrevAdjacentToken(const VectorWithMemoryTracking<std::string_view> & allowed) const;

    static bool isWord(std::string_view text);

    /// Throws if the (possibly clipped) end of input was reached because of `max_query_size`.
    void checkTruncation(const char * pos) const;

private:
    const char * begin;
    const char * end;
    bool truncated;

    /// Position right after the current token.
    const char * current;
    const char * token_begin;

    String token;
    std::string_view raw_token;
    String prev_raw_token;
    bool quoted = false;
    bool skipped_space = false;

    [[nodiscard]] bool isAllowedCompoundToken(const VectorWithMemoryTracking<std::string_view> & stop_tokens) const;

    String decodeDoubleQuoted(const char *& pos) const;
    String decodeBacktickQuoted(const char *& pos) const;
    String decodeSingleQuoted(const char *& pos) const;
};

}
