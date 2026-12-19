#pragma once

#include <Common/Documentation.h>
#include <Parsers/IParser.h>

#include <map>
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

    /// An experiment with an incremental parser. A parser whose result is determined by the tokens it looks at
    /// and by its parameters returns a key that is unique for the class with these parameters, and its results
    /// are remembered (see `ParseMemo`). Zero: the results are not remembered. A parser that tells something
    /// to its caller besides the result (a field that is read after `parse`) must not have a key.
    [[nodiscard]] virtual UInt64 memoKey() const { return 0; }

    /// The embedded documentation of the SQL statements (or clauses) parsed by this parser.
    /// A parser can document more than one statement.
    /// Example: `ParserDropQuery` documents `DROP`, `DETACH` and `TRUNCATE`.
    [[nodiscard]] virtual MapWithMemoryTracking<String, Documentation> getDocumentation() const { return {}; }

protected:
    virtual bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) = 0;

private:
    bool parseWithoutMemo(Pos & pos, ASTPtr & node, Expected & expected);
};

}
