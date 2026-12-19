#include <Interpreters/HashJoin/AmacLookup.h>
#include <Interpreters/HashJoin/FindKeys.h>
#include <Common/ProfileEvents.h>

namespace ProfileEvents
{
extern const Event JoinProbeAmacRows;
}

namespace DB::JoinProbe
{
template FindKeysFn selectFindKeys<HashJoin::MapsAll, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);

namespace
{

template <HashJoin::Type TYPE, bool robin_hood, bool fast_path, bool records_key_offsets>
void findMixedKeys(const FindKeysArgs & args)
{
    using Maps = HashJoin::MapsAll;
    MatchWord * const words = args.words;
    size_t * const key_offsets = args.key_offsets;
    const auto on_row = [&](size_t i, size_t, const auto & result) ALWAYS_INLINE
    {
        words[i] = matchWordOf<Maps>(result);
        if constexpr (records_key_offsets)
            key_offsets[i] = result.getOffset();
    };

    AmacLookup<robin_hood>::template run<TYPE, Maps, fast_path>(args, on_row);
}

using SearchBatch = void (*)(const FindKeysArgs &);

NO_INLINE size_t searchMixedBatches(const FindKeysArgs & args, size_t max_batch_rows, SearchBatch search_range)
{
    size_t done = 0;
    size_t remaining = args.max_output_rows;
    while (done < args.rows.size)
    {
        const size_t size = std::min({args.rows.size - done, max_batch_rows, std::max(remaining, amac_ring_size)});
        const size_t first = args.rows.first + done;
        FindKeysArgs batch = args;
        batch.rows = {.first = first, .rows = nullptr, .size = size};
        batch.words += done;
        if (batch.key_offsets)
            batch.key_offsets += done;
        search_range(batch);
        done += size;
        if (done == args.rows.size)
            break;
        if (args.max_output_rows != std::numeric_limits<size_t>::max())
        {
            for (size_t i = 0; i < size && remaining; ++i)
                remaining -= std::min(remaining, refWordRows(batch.words[i]));
            if (!remaining)
                break;
        }
    }
    ProfileEvents::increment(ProfileEvents::JoinProbeAmacRows, done);
    return done;
}

template <HashJoin::Type TYPE, bool robin_hood, bool fast_path, bool records_key_offsets>
size_t findMixedKeysUpToRowLimit(const FindKeysArgs & args)
{
    using Map = JoinMapOf<TYPE, HashJoin::MapsAll>;
    using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
    size_t max_batch_rows = max_amac_batch_rows;
    if constexpr (requires { requires KeyGetter::packs_in_chunks; })
        max_batch_rows = std::min(max_amac_batch_rows, ColumnsHashing::maxBytesInKeyChunk() / sizeof(typename Map::key_type));
    return searchMixedBatches(args, max_batch_rows, &findMixedKeys<TYPE, robin_hood, fast_path, records_key_offsets>);
}

}

FindKeysFn selectMixedAmacKeys(HashJoin::Type key_type, bool robin_hood, bool fast_path, bool records_key_offsets)
{
    const auto select = [&]<HashJoin::Type TYPE, bool robin>() -> FindKeysFn
    {
        if constexpr (AmacLookup<robin>::template supports<TYPE, HashJoin::MapsAll>)
        {
            if (fast_path)
                return records_key_offsets ? &findMixedKeysUpToRowLimit<TYPE, robin, true, true>
                                           : &findMixedKeysUpToRowLimit<TYPE, robin, true, false>;
            return records_key_offsets ? &findMixedKeysUpToRowLimit<TYPE, robin, false, true>
                                       : &findMixedKeysUpToRowLimit<TYPE, robin, false, false>;
        }
        return nullptr;
    };
    switch (key_type)
    {
#define M(TYPE) \
    case HashJoin::Type::TYPE: \
        return robin_hood ? select.template operator()<HashJoin::Type::TYPE, true>() \
                          : select.template operator()<HashJoin::Type::TYPE, false>();
        APPLY_FOR_JOIN_VARIANTS(M)
#undef M
    }
    UNREACHABLE();
}
}
