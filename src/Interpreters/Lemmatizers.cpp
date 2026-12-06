#include "config.h"

#if USE_NLP

#include <Common/Exception.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Lemmatizers.h>
#include <base/unaligned.h>

#include <Poco/Util/AbstractConfiguration.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_ELEMENT_IN_CONFIG;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int INCORRECT_DATA;
}

/** The model is a tree of nodes, the root node is at offset 0. Each node starts with a byte of flags:
  *
  *  - a node without `FLAG_SUFFIX` and `FLAG_INTERNAL` is a rule:
  *    1 byte: the length of the suffix to remove from the word,
  *    1 byte: the length of the suffix to append, then the characters of that suffix;
  *
  *  - any other node continues with the 4-byte address of its rule (used when no child matches), and then
  *    if `FLAG_SUFFIX` is set: 1 byte length and the characters that must precede the already matched part of the word,
  *    if `FLAG_INTERNAL` is set: a hash table of children, keyed by the previous character of the word:
  *    1 byte: the number of slots `N`, then `N` slots of 1 byte character and 4 bytes address.
  *    The slot of the character `c` is `c % N`; the zero character in slot 0 links to the entire-word child.
  *
  *  - `FLAG_ENTIRE_WORD` marks the nodes that apply only if the entire word is matched.
  *
  * All addresses are little-endian offsets from the start of the tree.
  */

namespace
{

/// The English model of LemmaGen, see LemmatizerModels/README.md for the source and the license (CC BY-SA 4.0).
constexpr unsigned char embedded_english_model[] =
{
#embed "LemmatizerModels/en.bin"
};

constexpr UInt8 FLAG_SUFFIX = 0x01;
constexpr UInt8 FLAG_INTERNAL = 0x02;
constexpr UInt8 FLAG_ENTIRE_WORD = 0x04;

constexpr size_t ADDRESS_SIZE = 4;
constexpr size_t SLOT_SIZE = 1 + ADDRESS_SIZE;

bool isRule(UInt8 flags)
{
    return (flags & (FLAG_SUFFIX | FLAG_INTERNAL)) == 0;
}

}


Lemmatizer::Lemmatizer(String model_)
{
    /// The file starts with the 4-byte length of the tree.
    if (model_.size() < ADDRESS_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Lemmatizer model is too short: {} bytes", model_.size());

    size_t length = unalignedLoadLittleEndian<UInt32>(model_.data());
    if (length == 0 || length > model_.size() - ADDRESS_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Lemmatizer model is corrupted: the tree length {} does not match the file size {}", length, model_.size());

    model_.erase(0, ADDRESS_SIZE);
    model_.resize(length);
    model = std::move(model_);
}


UInt8 Lemmatizer::readByte(size_t pos) const
{
    if (pos >= model.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Lemmatizer model is corrupted: offset {} is out of bounds", pos);
    return static_cast<UInt8>(model[pos]);
}


size_t Lemmatizer::readAddress(size_t pos) const
{
    if (pos > model.size() || model.size() - pos < ADDRESS_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Lemmatizer model is corrupted: offset {} is out of bounds", pos);
    return unalignedLoadLittleEndian<UInt32>(model.data() + pos);
}


Lemmatizer::Lemma Lemmatizer::lemmatize(std::string_view word) const
{
    const std::string_view tree = model;

    auto read_bytes = [&](size_t pos, size_t length)
    {
        if (pos > tree.size() || tree.size() - pos < length)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Lemmatizer model is corrupted: offset {} is out of bounds", pos);
        return tree.substr(pos, length);
    };

    size_t node = 0;
    size_t parent = 0;
    UInt8 flags = readByte(node);

    /// The word is matched from its end. `pos` is the number of characters not matched yet,
    /// it becomes negative when all the characters are matched.
    ssize_t pos = static_cast<ssize_t>(word.size());

    while (true)
    {
        size_t cur = node + 1 + ADDRESS_SIZE;

        if (flags & FLAG_SUFFIX)
        {
            /// The length is at most 255, keep the arithmetic signed: `pos` may become negative here.
            ssize_t suffix_length = readByte(cur);
            ++cur;

            pos -= suffix_length;
            if (pos < 0
                || read_bytes(cur, static_cast<size_t>(suffix_length)) != word.substr(static_cast<size_t>(pos), static_cast<size_t>(suffix_length)))
            {
                node = parent;
                break;
            }

            if (!(flags & FLAG_INTERNAL))
                break;

            cur += static_cast<size_t>(suffix_length);
        }

        if (!(flags & FLAG_INTERNAL))
        {
            pos = -1;
            break;
        }

        /// `cur` points to the hash table.
        --pos;
        if (pos < 0)
        {
            /// The entire word is matched, check for an entire-word child.
            size_t slot = cur + 1;
            size_t child = readAddress(slot + 1);
            if (readByte(slot) == 0 && child != 0)
            {
                parent = node;
                node = child;
                flags = readByte(node);
                pos = 0;
            }
            break;
        }

        size_t num_slots = readByte(cur);
        if (num_slots == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Lemmatizer model is corrupted: empty hash table at offset {}", cur);

        UInt8 c = static_cast<UInt8>(word[static_cast<size_t>(pos)]);
        size_t slot = cur + 1 + (c % num_slots) * SLOT_SIZE;

        parent = node;
        node = readAddress(readByte(slot) == c ? slot + 1 : node + 1);
        flags = readByte(node);

        if (isRule(flags))
            break;
    }

    /// An entire-word node does not apply to a part of the word.
    if ((flags & FLAG_ENTIRE_WORD) && pos != 0)
    {
        node = parent;
        flags = readByte(node);
    }

    if (!isRule(flags))
        node = readAddress(node + 1);

    size_t remove_length = readByte(node + 1);
    size_t append_length = readByte(node + 2);

    if (remove_length > word.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Lemmatizer model is corrupted: the rule at offset {} removes {} characters from a word of length {}",
            node, remove_length, word.size());

    return {word.substr(0, word.size() - remove_length), read_bytes(node + 3, append_length)};
}


Lemmatizers::Lemmatizers(const Poco::Util::AbstractConfiguration & config)
{
    const String prefix = "lemmatizers";

    if (!config.has(prefix))
        return;

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(prefix, keys);

    for (const auto & key : keys)
    {
        if (key.starts_with("lemmatizer"))
        {
            const auto & lemm_name = config.getString(prefix + "." + key + ".lang", "");
            const auto & lemm_path = config.getString(prefix + "." + key + ".path", "");

            if (lemm_name.empty())
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Lemmatizer language in config is not specified here: "
                    "{}.{}.lang", prefix, key);
            if (lemm_path.empty())
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Path to lemmatizer in config is not specified here: {}.{}.path",
                    prefix, key);

            paths[lemm_name] = lemm_path;
        }
        else
            throw Exception(ErrorCodes::UNKNOWN_ELEMENT_IN_CONFIG, "Unknown element in config: {}.{}, must be 'lemmatizer'",
                prefix, key);
    }
}


Lemmatizers::LemmPtr Lemmatizers::getLemmatizer(const String & name)
{
    std::lock_guard guard(mutex);

    if (auto it = lemmatizers.find(name); it != lemmatizers.end())
        return it->second;

    String model;
    if (auto path_it = paths.find(name); path_it != paths.end())
    {
        ReadBufferFromFile in(path_it->second);
        readStringUntilEOF(model, in);
    }
    else if (name == "en")
    {
        model.assign(reinterpret_cast<const char *>(embedded_english_model), sizeof(embedded_english_model));
    }
    else
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "Lemmatizer for the language '{}' is not built in and was not found in the configuration", name);

    auto lemmatizer = std::make_shared<const Lemmatizer>(std::move(model));
    lemmatizers.emplace(name, lemmatizer);
    return lemmatizer;
}

}

#endif
