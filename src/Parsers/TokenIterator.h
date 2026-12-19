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

struct ParseMemo;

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

public:
    Tokens(const char * begin, const char * end, size_t max_query_size = 0, bool skip_insignificant_ = true)
        : lexer(begin, end, max_query_size), skip_insignificant(skip_insignificant_), text_begin(begin)
    {
    }

    /// --- An experiment: what an incremental parser needs from the tokens. ---

    /// The results of the parsers that can be used again when the end of the text changes (see `ParseMemo`).
    ParseMemo * memo = nullptr;

    /// Called when the lexer gets to the end of the text. If it returns true, more text was written after the
    /// end (see `extendEnd`), and the lexing goes on: the parser does not see the end of the stream.
    std::function<bool()> on_end_of_text;

    void extendEnd(const char * new_end) { lexer.extendEnd(new_end); }

    /// The index of the rightmost token that was looked at: how far the parsers have looked.
    [[nodiscard]] size_t getMaxPos() const { return max_pos; }
    void setMaxPos(size_t value) { max_pos = value; }

    /// The number of the tokens that are lexed.
    [[nodiscard]] size_t size() const { return data.size(); }

    /// Forgets the tokens from `count` on: the text after the last token that is kept is lexed again, up to `new_end`.
    void truncate(size_t count, const char * new_end);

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

    const char * text_begin;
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

    /// An experiment with an incremental parser (see `Tokens`).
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
