#include <Interpreters/HashJoin/FindKeys.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::JoinProbe
{

template <typename Maps, bool fast_path, bool row_list>
void findFingerprintHits(
    const FindKeysArgs & args, bool may_stop, absl::FunctionRef<bool(std::span<const FingerprintHit<Maps>>, size_t)> consume)
{
    /// An exhausted row limit stops on the first row, even on a miss. Probe that row so the caller can resume after it.
    const size_t size = may_stop && args.max_output_rows == 0 ? std::min<size_t>(1, args.rows.size) : args.rows.size;
    constexpr size_t hits_per_batch = 64;
    std::array<FingerprintHit<Maps>, hits_per_batch> hits;
    size_t count = 0;
    size_t delivered = 0;
    bool stopped = false;

    const auto on_row = [&](size_t i, size_t, const NumericFindResult<Maps> & result) ALWAYS_INLINE
    {
        if (result.isFound())
        {
            hits[count++] = {i, result};
            /// Only a hit changes the row-limit budget. Do not look ahead to another hit if this one can stop the search.
            if (count == hits_per_batch || may_stop)
            {
                delivered = i + 1;
                stopped = !consume(std::span(hits).first(count), delivered);
                count = 0;
                return !stopped;
            }
        }
        return true;
    };

    const auto scan = [&]<HashJoin::Type TYPE>()
    {
        const auto & map = args.table.mapOf<TYPE, Maps>();
        if constexpr (std::remove_cvref_t<decltype(map)>::NUM_BUCKETS == 1)
        {
            /// The original cell storage stays owned by the map. A block that starts before publication or after retirement uses the original cells.
            if (!map.fingerprintsEnabled())
            {
                PrefetchingLookup::runOnMap<TYPE, Maps, fast_path, row_list>(args, size, map.serialCells(), on_row);
                return;
            }
        }
        PrefetchingLookup::runOnMap<TYPE, Maps, fast_path, row_list>(args, size, map, on_row);
    };
    switch (args.table.type())
    {
#define M(TYPE) case HashJoin::Type::TYPE: scan.template operator()<HashJoin::Type::TYPE>(); break;
        APPLY_FOR_JOIN_FINGERPRINT_VARIANTS(M)
#undef M
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a prepared numeric fingerprint table");
    }
    if (!stopped && delivered < size)
        consume(std::span(hits).first(count), size);
}

#define INSTANTIATE_FINGERPRINT_SEARCH(MAPS, FAST, LIST) \
    template void findFingerprintHits<HashJoin::MAPS, FAST, LIST>( \
        const FindKeysArgs &, bool, absl::FunctionRef<bool(std::span<const FingerprintHit<HashJoin::MAPS>>, size_t)>);

#define INSTANTIATE_FINGERPRINT_MAP(MAPS) \
    INSTANTIATE_FINGERPRINT_SEARCH(MAPS, false, false) \
    INSTANTIATE_FINGERPRINT_SEARCH(MAPS, false, true) \
    INSTANTIATE_FINGERPRINT_SEARCH(MAPS, true, false) \
    INSTANTIATE_FINGERPRINT_SEARCH(MAPS, true, true)

INSTANTIATE_FINGERPRINT_MAP(MapsAll)
INSTANTIATE_FINGERPRINT_MAP(MapsOne)
INSTANTIATE_FINGERPRINT_MAP(MapsSet)
#undef INSTANTIATE_FINGERPRINT_MAP
#undef INSTANTIATE_FINGERPRINT_SEARCH

}
