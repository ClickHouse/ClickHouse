#pragma once

#include <Interpreters/HashJoin/LookupMethod.h>

namespace DB::JoinProbe
{

template <typename KeyGetter>
concept BuildsKeys = detail::PacksKeysIntoBlob<KeyGetter> || PreparedKeyGetter<KeyGetter>;

/// Builds the keys of `args.rows` as an array of the map's key type, valid until the next call on `args.disjunct`. `skip`
/// is the skip bytes of the block (`skipBytesOf`), or null when no row is skipped. The key of a skipped row is unspecified.
template <HashJoin::Type TYPE, typename Maps>
NO_INLINE const typename JoinMapOf<TYPE, Maps>::key_type * prepareKeys(const FindKeysArgs & args, const UInt8 * skip)
{
    using Map = JoinMapOf<TYPE, Maps>;
    using Key = typename Map::key_type;
    using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
    static_assert(BuildsKeys<KeyGetter>);
    static_assert(std::is_trivially_copyable_v<Key> && alignof(Key) <= alignof(UInt64));

    KeyGetter & key_getter = keptKeyGetter<KeyGetter, is_asof_join>(args);
    const size_t size = args.rows.size;
    const size_t first = args.rows.first;

    if constexpr (detail::PacksKeysIntoBlob<KeyGetter>)
    {
        if (!key_getter.prepared_keys.empty())
            return key_getter.prepared_keys.data() + first;
    }

    auto & buffer = args.disjunct.ready_keys_buffer;
    if (const size_t words = (size * sizeof(Key) + sizeof(UInt64) - 1) / sizeof(UInt64); buffer.size() < words)
        buffer.resize(words);
    Key * const keys = reinterpret_cast<Key *>(buffer.data());
    if constexpr (detail::PacksKeysIntoBlob<KeyGetter>)
    {
        Arena pool;
        for (size_t i = 0; i < size; ++i)
        {
            auto key_holder = key_getter.getKeyHolder(first + i, pool);
            keys[i] = keyHolderGetKey(key_holder);
        }
    }
    else
        key_getter.buildKeys(first, first + size, keys, key_getter.skipOrAllSelected(skip));
    return keys;
}

}
