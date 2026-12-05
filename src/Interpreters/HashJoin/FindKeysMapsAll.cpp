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

template <HashJoin::Type TYPE, bool robin_hood, bool fast_path, bool key_offsets>
void findMixedKeys(const FindKeysArgs & args)
{
    using Maps = HashJoin::MapsAll;
    MatchWord * const words = args.words;
    size_t * const offsets = args.key_offsets;
    const auto on_row = [&](size_t i, size_t, const auto & result) ALWAYS_INLINE
    {
        words[i] = matchWordOf<Maps>(result);
        if constexpr (key_offsets)
            offsets[i] = result.isFound() ? result.getOffset() : 0;
    };

    AmacLookup<robin_hood>::template run<TYPE, Maps, fast_path>(args, on_row);
}

using SearchBatch = void (*)(const FindKeysArgs &);

/// Counts candidates once each ring batch fills `batch.words`. `runProbe` reuses any words past the limit.
/// Loops at `max_amac_batch_rows` here so the ring's size cap does not split filter evaluation.
NO_INLINE size_t searchMixedBatches(const FindKeysArgs & args, SearchBatch search_range)
{
    size_t done = 0;
    size_t remaining = args.max_output_rows;
    while (done < args.rows.size)
    {
        const size_t size = std::min({args.rows.size - done, max_amac_batch_rows, std::max(remaining, amac_ring_size)});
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
        for (size_t i = 0; i < size && remaining; ++i)
            remaining -= std::min(remaining, refWordRows(batch.words[i]));
        if (!remaining)
            break;
    }
    ProfileEvents::increment(ProfileEvents::JoinProbeAmacRows, done);
    return done;
}

template <HashJoin::Type TYPE, bool robin_hood, bool fast_path, bool key_offsets>
size_t findMixedKeysUpToRowLimit(const FindKeysArgs & args)
{
    return searchMixedBatches(args, &findMixedKeys<TYPE, robin_hood, fast_path, key_offsets>);
}

}

FindKeysFn selectMixedAmacKeys(HashJoin::Type key_type, bool robin_hood, bool fast_path, bool key_offsets)
{
    const auto select = [&]<HashJoin::Type TYPE, bool robin>() -> FindKeysFn
    {
        if constexpr (AmacLookup<robin>::template supports<TYPE, HashJoin::MapsAll>)
        {
            if (fast_path)
                return key_offsets ? &findMixedKeysUpToRowLimit<TYPE, robin, true, true>
                                   : &findMixedKeysUpToRowLimit<TYPE, robin, true, false>;
            return key_offsets ? &findMixedKeysUpToRowLimit<TYPE, robin, false, true>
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
