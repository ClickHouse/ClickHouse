#include <Columns/ColumnsCommon.h>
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

template <HashJoin::Type TYPE, bool robin_hood, bool row_list, bool key_offsets>
void findMixedKeys(const FindKeysArgs & args)
{
    using Maps = HashJoin::MapsAll;
    MatchWord * const words = args.words;
    size_t * const offsets = args.key_offsets;
    const size_t base = args.base;
    const auto on_row = [&](size_t, size_t row, const auto & result) ALWAYS_INLINE
    {
        words[row - base] = matchWordOf<Maps>(result);
        if constexpr (key_offsets)
            offsets[row - base] = result.isFound() ? result.getOffset() : 0;
    };

    AmacLookup<robin_hood>::template run<TYPE, Maps, !row_list, row_list>(args, on_row);
}

using SearchBatch = void (*)(const FindKeysArgs &);

/// Count candidates after draining a ring batch. The words are then in left-row order, and `runProbe` reuses
/// any words beyond the limit. Splitting a key search at `max_amac_batch_rows` must not split the filter evaluation.
NO_INLINE size_t searchMixedBatches(const FindKeysArgs & args, SearchBatch search_range, SearchBatch search_list)
{
    size_t done = 0;
    size_t looked_up = 0;
    size_t remaining = args.max_output_rows;
    const UInt8 * skip = args.rows.size ? skipBytesOf(args) : nullptr;
    PODArray<UInt64> selected;
    while (done < args.rows.size)
    {
        const size_t size = std::min({args.rows.size - done, max_amac_batch_rows, std::max(remaining, amac_ring_size)});
        const size_t first = args.rows.first + done;
        FindKeysArgs batch = args;
        batch.rows = {.first = first, .rows = nullptr, .size = size};
        batch.base = first;
        batch.words += done;
        if (batch.key_offsets)
            batch.key_offsets += done;
        if (skip && !memoryIsZero(skip, first, first + size))
        {
            selected.resize(size);
            size_t kept = 0;
            for (size_t i = 0; i < size; ++i)
            {
                if (!skip[first + i])
                    selected[kept++] = first + i;
                else
                {
                    batch.words[i] = 0;
                    if (batch.key_offsets)
                        batch.key_offsets[i] = 0;
                }
            }
            batch.rows = {.first = first, .rows = selected.data(), .size = kept};
            if (kept)
                search_list(batch);
        }
        else
            search_range(batch);
        looked_up += batch.rows.size;
        done += size;
        if (done == args.rows.size)
            break;
        for (size_t i = 0; i < size && remaining; ++i)
            remaining -= std::min(remaining, refWordRows(batch.words[i]));
        if (!remaining)
            break;
    }
    ProfileEvents::increment(ProfileEvents::JoinProbeAmacRows, looked_up);
    return done;
}

template <HashJoin::Type TYPE, bool robin_hood, bool key_offsets>
size_t findMixedKeysUpToRowLimit(const FindKeysArgs & args)
{
    return searchMixedBatches(
        args, findMixedKeys<TYPE, robin_hood, false, key_offsets>, findMixedKeys<TYPE, robin_hood, true, key_offsets>);
}

}

FindKeysFn selectMixedAmacKeys(HashJoin::Type key_type, bool robin_hood, bool key_offsets)
{
    const auto select = [&]<HashJoin::Type TYPE, bool robin>() -> FindKeysFn
    {
        if constexpr (AmacLookup<robin>::template supports<TYPE, HashJoin::MapsAll>)
            return key_offsets ? &findMixedKeysUpToRowLimit<TYPE, robin, true> : &findMixedKeysUpToRowLimit<TYPE, robin, false>;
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
