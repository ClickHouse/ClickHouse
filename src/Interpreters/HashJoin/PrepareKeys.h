#pragma once

#include <Interpreters/HashJoin/LookupMethod.h>

namespace DB::JoinProbe
{

template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list>
NO_INLINE void prepareKeys(const FindKeysArgs & args)
{
    using Map = JoinMapOf<TYPE, Maps>;
    using Key = typename Map::key_type;
    using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
    static_assert(BuildsKeys<KeyGetter>);
    static_assert(std::is_trivially_copyable_v<Key> && alignof(Key) <= alignof(UInt64));

    chassert(row_list == (args.rows.rows != nullptr));
    KeyGetter & key_getter = keptKeyGetter<KeyGetter, is_asof_join>(args);
    const size_t size = args.rows.size;
    const size_t first [[maybe_unused]] = args.rows.first;
    const UInt64 * const list [[maybe_unused]] = args.rows.rows;
    const auto row_of = [&](size_t i) ALWAYS_INLINE -> size_t
    {
        if constexpr (row_list)
            return list[i];
        else
            return first + i;
    };

    if constexpr (detail::PacksKeysIntoBlob<KeyGetter> && !row_list)
    {
        if (!key_getter.prepared_keys.empty())
        {
            args.disjunct.ready_keys = key_getter.prepared_keys.data() + first;
            return;
        }
    }

    auto & buffer = args.disjunct.ready_keys_buffer;
    if (const size_t words = (size * sizeof(Key) + sizeof(UInt64) - 1) / sizeof(UInt64); buffer.size() < words)
        buffer.resize(words);
    Key * const keys = reinterpret_cast<Key *>(buffer.data());
    args.disjunct.ready_keys = keys;
    if constexpr (detail::PacksKeysIntoBlob<KeyGetter>)
    {
        Arena pool;
        for (size_t i = 0; i < size; ++i)
        {
            auto key_holder = key_getter.getKeyHolder(row_of(i), pool);
            keys[i] = keyHolderGetKey(key_holder);
        }
    }
    else
    {
        const UInt8 * skip = nullptr;
        if constexpr (!fast_path)
        {
            if (size)
                skip = skipBytesOf(args);
        }
        skip = key_getter.skipOrAllSelected(skip);

        if constexpr (row_list)
        {
            Arena pool;
            key_getter.prepareAscendingRows({list, size}, skip);
            for (size_t i = 0; i < size; ++i)
            {
                const size_t row = list[i];
                if (!skip[row])
                    keys[i] = key_getter.getKeyHolder(row, pool);
            }
        }
        else
            key_getter.buildKeys(first, first + size, keys, skip);
    }
}

template <typename Maps>
PrepareKeysFn selectPrepareKeys(HashJoin::Type key_type, bool row_list, bool fast_path)
{
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

    const auto of_type = [&]<HashJoin::Type TYPE>() -> PrepareKeysFn
    {
        if constexpr (!BuildsKeys<typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type>)
            return nullptr;
        else
        {
            if (!row_list)
                return fast_path ? &prepareKeys<TYPE, Maps, true, false> : &prepareKeys<TYPE, Maps, false, false>;
            /// Only a join with several disjuncts visits a row list, and such a join never has an `ASOF` map.
            if constexpr (!is_asof_join)
                return fast_path ? &prepareKeys<TYPE, Maps, true, true> : &prepareKeys<TYPE, Maps, false, true>;
            UNREACHABLE();
        }
    };

    switch (key_type)
    {
#define M(TYPE) \
    case HashJoin::Type::TYPE: \
        return of_type.template operator()<HashJoin::Type::TYPE>();
        APPLY_FOR_JOIN_VARIANTS(M)
#undef M
    }
    UNREACHABLE();
}

extern template PrepareKeysFn selectPrepareKeys<HashJoin::MapsOne>(HashJoin::Type, bool, bool);
extern template PrepareKeysFn selectPrepareKeys<HashJoin::MapsAll>(HashJoin::Type, bool, bool);
extern template PrepareKeysFn selectPrepareKeys<HashJoin::MapsAsof>(HashJoin::Type, bool, bool);
extern template PrepareKeysFn selectPrepareKeys<HashJoin::MapsSet>(HashJoin::Type, bool, bool);

}
