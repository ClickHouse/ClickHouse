#include <Parsers/ParseMemo.h>

#include <Common/HashTable/Hash.h>
#include <Parsers/IAST.h>


namespace DB
{

size_t ParseMemo::KeyHash::operator()(const Key & key) const
{
    UInt64 hash = intHash64(key.parser.hash_code());
    hash = intHash64(hash ^ key.parameters);
    hash = intHash64(hash ^ ((static_cast<UInt64>(key.begin) << 1) | static_cast<UInt64>(key.in_column_named_from_lookahead)));
    return hash;
}

const ParseMemo::Result * ParseMemo::find(const Key & key) const
{
    if (auto it = results_of_first_text.find(key); it != results_of_first_text.end())
    {
        /// A parser that has looked at a token that is another one in this text could do something else here.
        if (is_first_text || it->second.extent < unchanged_tokens)
            return &it->second;
    }

    return nullptr;
}

void ParseMemo::insert(const Key & key, Result result)
{
    chassert(is_first_text);
    /// The caller of the parser keeps the node, and it can change it.
    if (result.node)
        result.node = result.node->clone();
    results_of_first_text.insert_or_assign(key, std::move(result));
}

void ParseMemo::startNextText(size_t unchanged_tokens_)
{
    is_first_text = false;
    unchanged_tokens = static_cast<UInt32>(unchanged_tokens_);
}


TokensWithMemo::TokensWithMemo(const char * begin, const char * end)
    : tokens(begin, end)
{
    tokens.setMemo(&memo);
}

bool TokensWithMemo::replaceEnd(const char * new_end)
{
    if (!first_text_is_parsed)
    {
        first_text_is_parsed = true;
        max_pos_of_first_text = tokens.getMaxPos();

        /// The parser may have stopped before the end of the text: the rest of it is lexed to know its tokens.
        size_t index = tokens.size() ? tokens.size() - 1 : 0;
        while (!tokens[index].isEnd())
            ++index;
        tokens_of_first_text = index;
        if (tokens_of_first_text)
            last_token_of_first_text = tokens[tokens_of_first_text - 1];
    }

    const size_t kept_tokens = tokens_of_first_text ? tokens_of_first_text - 1 : 0;
    tokens.truncate(kept_tokens, new_end);

    size_t unchanged_tokens = kept_tokens;
    if (tokens_of_first_text)
    {
        const Token & token = tokens[kept_tokens];
        if (token.type == last_token_of_first_text.type && token.begin == last_token_of_first_text.begin && token.end == last_token_of_first_text.end)
            unchanged_tokens = tokens_of_first_text;
    }
    /// The parser has not looked at anything yet.
    tokens.setMaxPos(0);

    memo.startNextText(unchanged_tokens);
    return max_pos_of_first_text >= unchanged_tokens;
}

}
