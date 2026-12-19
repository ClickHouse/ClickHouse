#pragma once

#include <Core/Defines.h>
#include <Parsers/Lexer.h>
#include <base/defines.h>

#include <functional>
#include <string_view>
#include <vector>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class ParseMemo;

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
    std::function<void(const Token &)> on_token_lexed;
    const char * text_begin;
    ParseMemo * memo = nullptr;

public:
    Tokens(const char * begin, const char * end, size_t max_query_size = 0, bool skip_insignificant_ = true)
        : lexer(begin, end, max_query_size), skip_insignificant(skip_insignificant_), text_begin(begin)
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

    /// The index of the rightmost token that was looked at.
    [[nodiscard]] size_t getMaxPos() const { return max_pos; }

    /// For a parser whose result is remembered: how far it looks is counted from the token that it starts at, and
    /// what the parsers before it have looked at is put back afterwards (see `ParseMemo`). And for a parser that
    /// does not read something again, because it remembers how the reading has ended: the tokens that the reading
    /// has looked at are looked at by this parser as well.
    void setMaxPos(size_t value) { max_pos = value; }

    /// The number of the tokens that are lexed so far.
    [[nodiscard]] size_t size() const { return data.size(); }

    /// The results of the parsers of these tokens are remembered there and taken from there (see `ParseMemo`).
    /// The memo is not owned.
    void setMemo(ParseMemo * memo_) { memo = memo_; }
    [[nodiscard]] ParseMemo * getMemo() const { return memo; }

    /// Forgets the tokens from the index `count` on, and which tokens were looked at. The text after the last token
    /// that is kept will be lexed again, up to `new_end`: it is for a text whose end is changed in the same buffer.
    void truncate(size_t count, const char * new_end);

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

    /// Rightmost token we had looked.
    ALWAYS_INLINE const Token & max() { return tokens->max(); }

    /// The index of the token in the stream.
    [[nodiscard]] size_t getIndex() const { return index; }
    void setIndex(size_t value) { index = value; }

    [[nodiscard]] Tokens & getTokens() { return *tokens; }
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
