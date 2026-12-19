#pragma once

#include <Parsers/IAST.h>
#include <Parsers/IParser.h>
#include <Parsers/ParseMemo.h>


namespace DB
{

/// An experiment with an incremental parser: runs `parse`, a parser at the position, or takes its result from the
/// memo of the tokens (see `ParseMemo`). `key` tells what is run: a parser with its parameters, or a place in the
/// code of a parser where an alternative is tried.
///
/// With `only_failures`, a success is not remembered. The caller of a parser changes the node that it gets (the
/// parser of a query with output writes `FORMAT` into the query), so a node that is taken from the memo twice has
/// what the first caller wrote. Where the callers do that, only the failures are safe to remember without copying
/// the nodes (see `ParseMemo::clone_nodes`).
template <typename F>
bool parseWithMemo(UInt64 key, IParser::Pos & pos, ASTPtr & node, F && parse, bool only_failures = false)
{
    Tokens & tokens = pos.getTokens();
    ParseMemo * memo = tokens.memo;
    if (!memo)
        return parse();

    /// The parsers look at this flag of the position, so their results depend on it.
    key = key * 2 + pos.in_column_named_from_lookahead;
    const uint32_t begin = static_cast<uint32_t>(pos.getIndex());

    if (const ParseMemo::Entry * entry = memo->find(key, begin))
    {
        tokens.setMaxPos(std::max<size_t>(tokens.getMaxPos(), entry->extent));
        if (entry->result)
        {
            pos.setIndex(entry->end);
            node = memo->clone_nodes && entry->node ? entry->node->clone() : entry->node;
        }
        else
            node = nullptr;
        return entry->result;
    }

    /// How far the parser looks is measured from the token it starts at.
    const size_t outer_max_pos = tokens.getMaxPos();
    tokens.setMaxPos(begin);
    const bool res = parse();
    const size_t extent = tokens.getMaxPos();
    tokens.setMaxPos(std::max(outer_max_pos, extent));
    if (res && only_failures)
        return res;
    memo->insert(key, begin, ParseMemo::Entry{
        .node = res ? node : nullptr, .end = static_cast<uint32_t>(pos.getIndex()), .extent = static_cast<uint32_t>(extent), .result = res,
        .payload = 0, .state = nullptr});
    return res;
}

}
