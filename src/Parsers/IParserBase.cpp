#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>
#include <Parsers/ParseMemo.h>

#include <base/scope_guard.h>


namespace DB
{

bool IParserBase::parse(Pos & pos, ASTPtr & node, Expected & expected)
{
    expected.add(pos, getName());

    if (ParseMemo * memo = pos.getTokens().getMemo()) [[unlikely]]
    {
        if (const auto parameters = getMemoParameters())
            return parseWithMemo(*memo, *parameters, pos, node, expected);
    }

    return parseWithoutMemo(pos, node, expected);
}

bool IParserBase::parseWithMemo(ParseMemo & memo, UInt64 parameters, Pos & pos, ASTPtr & node, Expected & expected)
{
    /// What the parser writes there is not remembered.
    chassert(!expected.enable_highlighting && !expected.literal_token_map);

    Tokens & tokens = pos.getTokens();
    const ParseMemo::Key key{
        .parser = typeid(*this),
        .parameters = parameters,
        .begin = static_cast<UInt32>(pos.getIndex()),
        .in_column_named_from_lookahead = pos.in_column_named_from_lookahead};

    if (const ParseMemo::Result * result = memo.find(key))
    {
        /// The parser has looked at these tokens, although it is not run now.
        tokens.setMaxPos(std::max<size_t>(tokens.getMaxPos(), result->extent));
        if (result->parsed)
        {
            pos.setIndex(result->end);
            /// The caller can change the node.
            node = result->node ? result->node->clone() : nullptr;
        }
        else
            node = nullptr;
        return result->parsed;
    }

    if (!memo.remembersResults())
        return parseWithoutMemo(pos, node, expected);

    /// How far this parser looks is counted from the token that it starts at. What the parsers before it have
    /// looked at is put back afterwards, also if this one throws: the caller of the parser of the whole text
    /// has to know how far it has looked in that case as well (see `TokensWithMemo::replaceEnd`).
    const size_t max_pos_before = tokens.getMaxPos();
    tokens.setMaxPos(key.begin);
    SCOPE_EXIT({ tokens.setMaxPos(std::max(max_pos_before, tokens.getMaxPos())); });

    const bool parsed = parseWithoutMemo(pos, node, expected);
    const size_t extent = tokens.getMaxPos();

    /// A result that depends on where the text ends is of no use in a text with another end.
    if (!tokens.max().isEnd())
    {
        memo.insert(key, ParseMemo::Result{
            .parsed = parsed,
            .node = parsed ? node : nullptr,
            .end = static_cast<UInt32>(pos.getIndex()),
            .extent = static_cast<UInt32>(extent)});
    }
    return parsed;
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
