#pragma once

#include <Common/Documentation.h>
#include <Parsers/IParser.h>

#include <map>
#include <optional>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

/** Base class for most parsers
  */
class IParserBase : public IParser
{
public:
    template <typename F>
    ALWAYS_INLINE static bool wrapParseImpl(Pos & pos, const F & func)
    {
        Pos begin = pos;
        bool res = func();
        if (!res)
            pos = begin;
        return res;
    }

    struct IncreaseDepthTag {};

    template <typename F>
    ALWAYS_INLINE static bool wrapParseImpl(Pos & pos, IncreaseDepthTag, const F & func)
    {
        Pos begin = pos;
        pos.increaseDepth();
        bool res = func();
        pos.decreaseDepth();
        if (!res)
            pos = begin;
        return res;
    }

    bool parse(Pos & pos, ASTPtr & node, Expected & expected) override;

    /** The results of a parser can be remembered and used again in a text that begins the same way (see `ParseMemo`).
      * A parser that allows it returns its parameters here: a number that is different for the parsers of its class
      * that can give different results on the same tokens.
      *
      * The parser has to be a function of its parameters and of the tokens:
      *  - it gives nothing to its caller besides the result, the node, and the position
      *    (not a field of the parser that the caller reads afterwards);
      *  - it depends on nothing else, like a parameter that is not in the number, or a field of `Pos`
      *    other than its limits and `in_column_named_from_lookahead`, which is taken into account;
      *  - the parsers that it calls are such functions as well.
      * It can look at any tokens: what it has looked at is found out as it runs. If it does not read something
      * because it knows from an earlier call how the reading ends, it has to tell which tokens that reading
      * has looked at (see `Tokens::setMaxPos`), like the failed readings that are remembered in `Expected` do.
      */
    [[nodiscard]] virtual std::optional<UInt64> getMemoParameters() const { return {}; }

    /// The embedded documentation of the SQL statements (or clauses) parsed by this parser.
    /// A parser can document more than one statement.
    /// Example: `ParserDropQuery` documents `DROP`, `DETACH` and `TRUNCATE`.
    [[nodiscard]] virtual MapWithMemoryTracking<String, Documentation> getDocumentation() const { return {}; }

protected:
    virtual bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) = 0;

private:
    /// It is inlined into `parse`: a call would be one more frame at every level of the recursion of the parsers,
    /// and how deep a query can be nested on a small stack depends on it (see `utils/wasm-parser`).
    ALWAYS_INLINE bool parseWithoutMemo(Pos & pos, ASTPtr & node, Expected & expected);

    /// And it is not, so that what it needs takes no place in the frames of `parse` without a memo.
    NO_INLINE bool parseWithMemo(UInt64 parameters, Pos & pos, ASTPtr & node, Expected & expected);
};

}
