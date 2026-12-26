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


TokensWithMemo::TokensWithMemo(const char * begin_, const char * end)
    : begin(begin_)
{
    tokens.emplace(begin, end);
    tokens->setMemo(&memo);
}

bool TokensWithMemo::replaceEnd(const char * new_end)
{
    if (!first_text_is_parsed)
    {
        first_text_is_parsed = true;

        const size_t max_pos = tokens->getMaxPos();
        tokens_of_first_text.reserve(max_pos + 1);
        for (size_t index = 0; index <= max_pos; ++index)
            tokens_of_first_text.push_back((*tokens)[index]);
    }

    tokens.emplace(begin, new_end);
    tokens->setMemo(&memo);

    size_t unchanged_tokens = 0;
    for (; unchanged_tokens < tokens_of_first_text.size(); ++unchanged_tokens)
    {
        const Token & token = (*tokens)[unchanged_tokens];
        const Token & token_of_first_text = tokens_of_first_text[unchanged_tokens];
        if (token.type != token_of_first_text.type || token.begin != token_of_first_text.begin || token.end != token_of_first_text.end)
            break;
    }
    /// The parser has not looked at anything yet.
    tokens->setMaxPos(0);

    memo.startNextText(unchanged_tokens);
    return unchanged_tokens < tokens_of_first_text.size();
}

}
