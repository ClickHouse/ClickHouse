#include <Parsers/IParserBase.h>
#include <Parsers/parseWithMemo.h>


namespace DB
{

bool IParserBase::parse(Pos & pos, ASTPtr & node, Expected & expected)
{
    expected.add(pos, getName());

    /// An experiment with an incremental parser: the result is taken from the memo, or put there.
    if (pos.getTokens().memo)
        if (const UInt64 key = memoKey())
            return parseWithMemo(key, pos, node, [&] { return parseWithoutMemo(pos, node, expected); });

    return parseWithoutMemo(pos, node, expected);
}

bool IParserBase::parseWithoutMemo(Pos & pos, ASTPtr & node, Expected & expected)
{
    return wrapParseImpl(pos, IncreaseDepthTag{}, [&]
    {
        const char * begin = pos->begin;
        bool res = parseImpl(pos, node, expected);
        if (res)
        {
            Highlight type = highlight();
            if (pos->begin > begin && type != Highlight::none)
            {
                Pos prev_token = pos;
                --prev_token;

                HighlightedRange range{};
                range.begin = begin;
                range.end = prev_token->end;
                range.highlight = type;

                expected.highlight(range);
            }
        }
        else
            node = nullptr;
        return res;
    });
}

}
