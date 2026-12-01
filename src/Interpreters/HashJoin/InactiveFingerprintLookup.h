#pragma once

#include <Common/ProfileEvents.h>
#include <Interpreters/HashJoin/FindKeys.h>

namespace ProfileEvents
{
extern const Event HashJoinAutoFingerprintOrdinaryProbeDispatches;
}

namespace DB::JoinProbe
{

/// Search the original cells of a serial fingerprint map for this probe block.
struct InactiveSerialLookup
{
    static constexpr bool retires_rows_in_order = true;
    template <HashJoin::Type TYPE, typename>
    static constexpr bool supports = TYPE == HashJoin::Type::key32 || TYPE == HashJoin::Type::key64;

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        static_assert(TYPE == HashJoin::Type::key32 || TYPE == HashJoin::Type::key64);
        constexpr auto simd = TYPE == HashJoin::Type::key32 ? HashJoin::Type::fingerprint_key32 : HashJoin::Type::fingerprint_key64;
        constexpr auto scalar = TYPE == HashJoin::Type::key32 ? HashJoin::Type::scalar_fingerprint_key32 : HashJoin::Type::scalar_fingerprint_key64;
        const auto & cells = args.table.type() == simd ? args.table.mapOf<simd, Maps>().serialCells() : args.table.mapOf<scalar, Maps>().serialCells();
        return PrefetchingLookup::runOnMap<TYPE, Maps, fast_path, row_list>(args, args.rows.size, cells, std::forward<OnRow>(on_row));
    }
};

/// Indexed buckets have a different stride from an array of ordinary buckets. Probe the ordinary base of each real
/// bucket and use the owning map's original global offsets for right-side match flags.
template <typename Map, typename Bucket>
struct InactivePartitionedCells
{
    using key_type = typename Map::key_type;
    using value_type = typename Map::value_type;
    using mapped_type = typename Map::mapped_type;

    const Map & map;

    [[nodiscard]] auto find(const key_type & key) const { return map.findInBase(key); }
    [[nodiscard]] size_t offsetInternal(typename Map::ConstLookupResult cell) const { return map.offsetInternal(cell); }
    [[nodiscard]] size_t getBufferSizeInBytes() const { return map.getBufferSizeInCells() * sizeof(typename Map::cell_type); }
    void prefetch(const key_type & key) const
    {
        const size_t hash = map.hash(key);
        const Bucket & bucket = map.impls[Map::getBucketFromHash(hash)];
        bucket.prefetchByHash(hash);
    }
};

struct InactivePartitionedLookup
{
    static constexpr bool retires_rows_in_order = true;
    template <HashJoin::Type TYPE, typename>
    static constexpr bool supports = TYPE == HashJoin::Type::two_level_fingerprint_key32 || TYPE == HashJoin::Type::two_level_fingerprint_key64;

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        using enum HashJoin::Type;
        constexpr auto ordinary = TYPE == two_level_fingerprint_key32 ? two_level_key32 : two_level_key64;
        using Bucket = typename JoinMapOf<ordinary, Maps>::Impl;
        const InactivePartitionedCells<JoinMapOf<TYPE, Maps>, Bucket> cells{args.table.mapOf<TYPE, Maps>()};
        return PrefetchingLookup::runOnMap<TYPE, Maps, fast_path, row_list>(args, args.rows.size, cells, std::forward<OnRow>(on_row));
    }
};

/// Select the cell search for this probe block. Only automatic SIMD selection retires individual buckets in a partitioned table.
template <typename Select>
auto selectFingerprintLookup(const HashJoinTable & table, bool use_ordinary, Select select)
{
    using enum HashJoin::Type;
    const auto type = table.type();
    const size_t active = table.activeFingerprintBuckets();
    if ((use_ordinary || !active) && type != two_level_scalar_fingerprint_key32 && type != two_level_scalar_fingerprint_key64)
    {
        if (active)
            ProfileEvents::increment(ProfileEvents::HashJoinAutoFingerprintOrdinaryProbeDispatches);
        if (type == fingerprint_key32 || type == scalar_fingerprint_key32)
            return select.template operator()<key32, InactiveSerialLookup>();
        if (type == fingerprint_key64 || type == scalar_fingerprint_key64)
            return select.template operator()<key64, InactiveSerialLookup>();
        if (type == two_level_fingerprint_key32)
            return select.template operator()<two_level_fingerprint_key32, InactivePartitionedLookup>();
        if (type == two_level_fingerprint_key64)
            return select.template operator()<two_level_fingerprint_key64, InactivePartitionedLookup>();
    }
    return select.template operator()<HashJoin::shared_fingerprint_probe, FingerprintLookup>();
}

FindKeysFn selectFilterFindKeys(const HashJoinTable & table, FindKeysMode mode, bool fast_path, bool use_ordinary);

}
