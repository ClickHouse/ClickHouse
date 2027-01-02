#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/TokenIterator.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <optional>
#include <typeindex>


namespace DB
{

/** The results of the parsers of a text, to be used again in the texts that begin the same way.
  *
  * A text is parsed many times with different ends: the client checks what its predictive autocomplete suggests
  * by parsing the text that is typed with every suggested token after it. The parser does not have to read the
  * whole text again every time: most of its parts are read the same way whatever is at the end.
  *
  * The result of a parser is determined by the class of the parser and its parameters, by the token that it
  * starts at, and by the tokens after it that it has looked at, up to the rightmost one (its extent). The tokens
  * before the one it starts at do not change in the texts with the same beginning. So if the tokens up to the
  * extent of a result are the same in another text, the parser gives the same result there, and it is taken from
  * here instead: the node, and the token that the parser has stopped at. When a token is added to a text, these
  * are the results of the parsers that have not looked at the end of the text.
  *
  * Only the results of the first text are remembered, for all the next ones, and only of the parsers that have
  * not looked at its end: the other ones cannot be used in a text with another end.
  *
  * A parser also depends on the tokens that it does not look at itself, if it does not read something because
  * a reading from that place has failed before, in the same parse (see `Expected::failed_subquery_readings` and
  * the other ones there). Such a failure is remembered together with the rightmost token that was looked at by
  * then, and a parser that relies on it counts as having looked at that token.
  *
  * A node is copied when it is put here and when it is taken from here: the caller of a parser changes the node
  * that it gets (it writes an alias or the `FORMAT` into it), and such a change must not get to another caller.
  * This is why the results of the next texts are not remembered for the time they are parsed, although a parser
  * is tried at the same place more than once when it is one of several alternatives: a copy of every result of
  * every text costs more than what is parsed again.
  *
  * What a parser writes to `Expected` is not remembered: what was expected at the place where the parser has
  * stopped, the highlighting, the map of the literal tokens. The memo is for the callers that need what the text
  * is parsed to and how far, and not what to tell the user about a text that is not parsed.
  *
  * The depth and the backtracks of a parser whose result is taken from here are not counted, so a text can be
  * within `max_parser_depth` and `max_parser_backtracks` with the memo and exceed them without it, and not the
  * other way around. A parser that throws is not remembered.
  *
  * The memo belongs to the tokens (see `Tokens::setMemo`), and the parsers find it there (see `IParserBase::parse`).
  * `TokensWithMemo` is the way to use it.
  */
class ParseMemo
{
public:
    struct Key
    {
        /// The class of the parser, and what its parameters are (see `IParserBase::getMemoParameters`).
        std::type_index parser = typeid(void);
        UInt64 parameters = 0;
        /// The index of the token that the parser starts at.
        UInt32 begin = 0;
        /// The parsers look at this flag of the position, so their results depend on it.
        bool in_column_named_from_lookahead = false;

        bool operator==(const Key & other) const = default;
    };

    struct Result
    {
        bool parsed = false;
        /// What the text is parsed to, if it is.
        ASTPtr node;
        /// The index of the token after the last one that the parser has read, if the text is parsed.
        UInt32 end = 0;
        /// The index of the rightmost token that the parser has looked at.
        UInt32 extent = 0;
    };

    /// The result for the text that is parsed now, if it is known.
    [[nodiscard]] const Result * find(const Key & key) const;

    /// Whether the results of the text that is parsed now are remembered: it is the first text.
    [[nodiscard]] bool remembersResults() const { return is_first_text; }

    /// Remembers a result of the first text. The parser must not have looked at the end of the text.
    void insert(const Key & key, Result result);

    /// The first text is parsed, and now another one will be, in which the first `unchanged_tokens_` tokens are the
    /// same. Only the results that have not looked further are used for it.
    void startNextText(size_t unchanged_tokens_);

private:
    struct KeyHash
    {
        size_t operator()(const Key & key) const;
    };

    using Results = UnorderedMapWithMemoryTracking<Key, Result, KeyHash>;

    Results results_of_first_text;
    bool is_first_text = true;
    UInt32 unchanged_tokens = 0;
};


/** The tokens of a text that is parsed first as it is, and then with its end replaced, several times,
  * together with the memo of its parsers (see `ParseMemo`).
  *
  *     String text = "SELECT a, b FROM t WHERE ";
  *     const size_t size = text.size();
  *     text.reserve(size + 100);                     /// The text stays at the same place in memory.
  *     TokensWithMemo tokens(text.data(), text.data() + size);
  *     parse(tokens.get());                          /// The first text.
  *     for (const auto & continuation : continuations)
  *     {
  *         text.resize(size);
  *         text += continuation;
  *         if (tokens.replaceEnd(text.data() + text.size()))
  *             parse(tokens.get());                  /// Reads only what it has to.
  *     }
  */
class TokensWithMemo : boost::noncopyable
{
public:
    /// The first text is in `[begin, end)`.
    TokensWithMemo(const char * begin_, const char * end);

    /// The tokens to give to the parser: of the first text, or of the text after the last `replaceEnd`.
    [[nodiscard]] Tokens & get() { return *tokens; }

    /** The first text is parsed, and what was after it in the buffer is another text now, up to `new_end`,
      * or there is nothing after it. The tokens are of this text from now on, to parse it from its beginning.
      *
      * The text is lexed again from its beginning, and its tokens are compared with the tokens of the first text
      * that the parser has looked at. The lexer looks ahead of what it reads, so with other text after it, a token
      * can be another token, and not only the last one of the text: `1e`, `+` and `3` are one number, `x`, `'` and
      * `1'` are one string, and `$tag$` is the beginning of a heredoc if there is `$tag$` anywhere after it.
      * The results of the first text are used up to the first token that is not the same.
      *
      * Returns false if there is no need to parse: all the tokens that the parser of the first text has looked at
      * are the same here, so it does the same here. It stops at the same token with the same result, or throws
      * the same exception.
      */
    [[nodiscard]] bool replaceEnd(const char * new_end);

private:
    const char * const begin;

    /// Of the first text, or of the text after the last `replaceEnd`.
    std::optional<Tokens> tokens;
    ParseMemo memo;

    /// Whether the first text is parsed, and these are known: its tokens up to the rightmost one that its parser
    /// has looked at. The ones after it do not matter to the parser.
    bool first_text_is_parsed = false;
    VectorWithMemoryTracking<Token> tokens_of_first_text;
};

}
