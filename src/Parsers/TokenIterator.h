#pragma once

#include <Core/Defines.h>
#include <Parsers/Lexer.h>
#include <base/defines.h>

#include <functional>
#include <string_view>
#include <vector>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

/** Parser operates on lazy stream of tokens.
  * It could do lookaheads of any depth.
  */

/** Used as an input for parsers.
  * All whitespace and comment tokens are transparently skipped if `skip_insignificant`.
  */
class Tokens
{
private:
    VectorWithMemoryTracking<Token> data;
    size_t max_pos = 0;
    Lexer lexer;
    bool skip_insignificant;
    /// See `markUniquePredicateParseFailed`.
    UnorderedSetWithMemoryTracking<size_t> failed_unique_predicate_positions;
    std::function<void(const Token &)> on_token_lexed;

public:
    Tokens(const char * begin, const char * end, size_t max_query_size = 0, bool skip_insignificant_ = true)
        : lexer(begin, end, max_query_size), skip_insignificant(skip_insignificant_)
    {
    }

    ALWAYS_INLINE const Token & operator[] (size_t index)
    {
        if (index < data.size()) [[likely]]
        {
            max_pos = std::max(max_pos, index);
            return data[index];
        }
        return lexUntil(index);
    }

    const Token & max()
    {
        if (data.empty())
            return (*this)[0];
        return data[max_pos];
    }

    void reset()
    {
        max_pos = 0;
    }

    /// The argument of `unique(...)` is first tried as the `UNIQUE` predicate over a subquery, and parsed as
    /// an ordinary expression if that fails. The outcome depends only on the tokens, so a failure is remembered
    /// by the index of the first token of the argument: when an enclosing expression is parsed again after
    /// backtracking, the failed attempt is not repeated. Otherwise every nesting level would double the work.
    void markUniquePredicateParseFailed(size_t index) { failed_unique_predicate_positions.insert(index); }
    [[nodiscard]] bool isUniquePredicateParseFailed(size_t index) const { return failed_unique_predicate_positions.contains(index); }

    /// Called for every token as it is lexed, insignificant ones included. The parser can only advance over
    /// an input by lexing it, so a caller parsing a long text can observe the progress here, e.g. to check
    /// whether the query was cancelled. The callback may throw.
    void setOnTokenLexed(std::function<void(const Token &)> callback)
    {
        on_token_lexed = std::move(callback);
    }

private:
    /// Lexes the tokens up to `index`, out of line: the parser looks at tokens already lexed far more often.
    NO_INLINE const Token & lexUntil(size_t index);
};


/// To represent position in a token stream.
class TokenIterator
{
private:
    Tokens * tokens;
    size_t index = 0;

public:
    explicit TokenIterator(Tokens & tokens_) : tokens(&tokens_) {}

    ALWAYS_INLINE const Token & get() { return (*tokens)[index]; }
    ALWAYS_INLINE const Token & operator*() { return get(); }
    ALWAYS_INLINE const Token * operator->() { return &get(); }

    ALWAYS_INLINE TokenIterator & operator++()
    {
        ++index;
        return *this;
    }
    ALWAYS_INLINE TokenIterator & operator--()
    {
        --index;
        return *this;
    }

    ALWAYS_INLINE bool operator<(const TokenIterator & rhs) const { return index < rhs.index; }
    ALWAYS_INLINE bool operator<=(const TokenIterator & rhs) const { return index <= rhs.index; }
    ALWAYS_INLINE bool operator==(const TokenIterator & rhs) const { return index == rhs.index; }
    ALWAYS_INLINE bool operator!=(const TokenIterator & rhs) const { return index != rhs.index; }

    ALWAYS_INLINE bool isValid() { return get().type < TokenType::EndOfStream; }

    /// Whether this iterator points at the first token of the stream (decrementing further would underflow).
    [[nodiscard]] ALWAYS_INLINE bool atBegin() const { return index == 0; }

    /// Rightmost token we had looked.
    ALWAYS_INLINE const Token & max() { return tokens->max(); }

    /// See `Tokens::markUniquePredicateParseFailed`.
    void markUniquePredicateParseFailed() { tokens->markUniquePredicateParseFailed(index); }
    [[nodiscard]] bool isUniquePredicateParseFailed() const { return tokens->isUniquePredicateParseFailed(index); }
};


/** The query text spanned by the tokens `[begin, end)`, exactly as the user wrote it.
  *
  * Whitespace and comments are part of the result when they fall inside the range, and are never
  * part of it at the edges, because the iterator does not stop on them.
  *
  * Parsers use this for error messages, and to hand `astText` something to fall back on when the
  * build has no formatter to ask.
  */
inline std::string_view textBetween(TokenIterator begin, TokenIterator end)
{
    chassert(begin < end);
    --end;
    return {begin->begin, static_cast<size_t>(end->end - begin->begin)};
}

/// Returns positions of unmatched parentheses. The walk stops at the first semicolon at or after `statement_end`
/// where every bracket is closed: what follows can only add brackets of later statements.
using UnmatchedParentheses = VectorWithMemoryTracking<Token>;
UnmatchedParentheses checkUnmatchedParentheses(TokenIterator begin, const char * statement_end);

}
