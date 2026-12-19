#pragma once

#include <Parsers/IAST_fwd.h>
#include <base/types.h>

#include <absl/container/flat_hash_map.h>

#include <memory>
#include <utility>


namespace DB
{

/// An experiment with an incremental parser: the results of the parsers of a text, to be used again when the text
/// is parsed once more with another end.
///
/// The result of a parser depends on its parameters (they are in its key, see `IParserBase::memoKey`), on the
/// token it starts at, and on the tokens after it that it has looked at, up to its extent. If the tokens up to the
/// extent are the same in another text, the parser does the same there, so its result is taken from here.
/// When a token is appended to a text, the results that have not looked at the end of the text are kept.
struct ParseMemo
{
    struct Entry
    {
        ASTPtr node;
        /// The index of the token after the last one that the parser has read, if it has succeeded.
        uint32_t end = 0;
        /// The index of the rightmost token that the parser has looked at.
        uint32_t extent = 0;
        bool result = false;
        /// What a result that is not a node is: e.g. the number of an operator in the table of the operators.
        uint32_t payload = 0;
        /// The state of a parser that has not finished, to go on from (see `expression_checkpoint_key`).
        std::shared_ptr<void> state;
    };

    /// The key of the state of the expression parser. It has an explicit state: the stack of its layers and
    /// what it expects next, an operand or an operator. The state as it was a few tokens before the end of the
    /// text is saved, if nothing has looked at the end of the text by then, and a parser of the same kind that
    /// starts at the same token goes on from there instead of reading the expression from its beginning.
    static constexpr UInt64 expression_checkpoint_key = 0x20000;

    /// The index of the end of the text, if the state of the parsers is to be saved near it.
    uint32_t end_index = 0;
    bool save_checkpoints = false;
    /// How many tokens before the end of the text the states are saved at.
    static constexpr uint32_t checkpoint_distance = 4;

    /// The key of what is not the result of a parser with a key of its own: which operator is at a position.
    static constexpr UInt64 operator_at_position_key = 0x10000;

    /// A parser that gets a node from its child may change it (it sets an alias), so a node that is taken from
    /// here more than once has to be a copy. Sharing the nodes is faster, and it is enough to tell whether the
    /// text is parsed.
    bool clone_nodes = false;

    /// The key of the parser and the index of the token that it starts at.
    using Key = std::pair<UInt64, uint32_t>;
    using Map = absl::flat_hash_map<Key, Entry>;

    /// The results that are kept for the next texts.
    Map base;
    /// The results of the text that is being parsed now, if it is a trial: they are dropped after it.
    Map trial;
    bool is_trial = false;

    size_t hits = 0;
    size_t misses = 0;

    [[nodiscard]] const Entry * find(UInt64 key, uint32_t begin)
    {
        const Key full_key{key, begin};
        if (is_trial)
        {
            if (auto it = trial.find(full_key); it != trial.end())
            {
                ++hits;
                return &it->second;
            }
        }
        if (auto it = base.find(full_key); it != base.end())
        {
            ++hits;
            return &it->second;
        }
        ++misses;
        return nullptr;
    }

    void insert(UInt64 key, uint32_t begin, Entry entry)
    {
        (is_trial ? trial : base).insert_or_assign(Key{key, begin}, std::move(entry));
    }

    /// Forgets the results that depend on the tokens from `index` on.
    void invalidateFrom(uint32_t index)
    {
        absl::erase_if(base, [&](const auto & element) { return element.second.extent >= index; });
        trial.clear();
    }
};

}
