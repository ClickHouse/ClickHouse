#pragma once

#include <Columns/ColumnIndex.h>
#include <Interpreters/HashJoin/FindKeys.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <type_traits>

namespace ProfileEvents
{
extern const Event ReplicatedColumnsRepeatedRowsSkipped;
}

namespace DB::JoinProbe
{

/// Probe the referenced positions once per left block, then deliver the results in row order.
///
///     stored keys  = [Paris, Rome]
///     indexes      = [1, 0, 1, 1]
///     probe result = [miss, hit]
///     row results  = [hit, miss, hit, hit]
///
/// `PrefetchingLookup` fills `DisjunctState::value_results` on the first call.
/// A row can still be skipped by its `ON` condition. The table stays unchanged
/// during the probe, so cached matches remain valid across output batches.
struct ValuesLookup
{
    template <typename Maps>
    using Result = ColumnsHashing::columns_hashing_impl::FindResultImpl<
        std::conditional_t<Maps::has_mapped, const typename Maps::MappedType, void>, use_offset>;

    template <typename Maps, bool fast_path, typename OnRow>
    ALWAYS_INLINE static void run(const FindKeysArgs & args, OnRow && on_row)
    {
        using FindResult = Result<Maps>;
        const size_t size = args.rows.size;
        const size_t first = args.rows.first;
        std::shared_ptr<void> & kept = args.disjunct.value_results;
        if (!kept)
            kept = findValues<Maps>(args);
        const FindResult * const results = static_cast<const VectorWithMemoryTracking<FindResult> *>(kept.get())->data();
        const ColumnIndexView value_of(*args.keys().key_value_indexes);

        /// The probe handled `NULL` keys. Rows sharing a key can still have different `ON` masks.
        const UInt8 * skip_data = nullptr;
        if constexpr (!fast_path)
            skip_data = skipBytesOf(args);

        const FindResult not_found;
        for (size_t i = 0; i < size; ++i)
        {
            const size_t ind = first + i;
            const FindResult & result = skip_data && skip_data[ind] ? not_found : results[value_of[ind]];
            on_row(i, ind, result);
        }
    }

private:
    template <typename Maps>
    static NO_INLINE std::shared_ptr<void> findValues(const FindKeysArgs & args)
    {
        switch (args.table.type())
        {
#define M(TYPE) \
            case HashJoin::Type::TYPE: \
                return findValues<HashJoin::Type::TYPE, Maps>(args);
            APPLY_FOR_JOIN_VARIANTS(M)
#undef M
        }
        UNREACHABLE();
    }

    template <HashJoin::Type TYPE, typename Maps>
    static NO_INLINE std::shared_ptr<VectorWithMemoryTracking<Result<Maps>>> findValues(const FindKeysArgs & args)
    {
        using FindResult = Result<Maps>;
        static_assert(std::is_same_v<FindResult, typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type::FindResult>);

        /// Probe the compact keys as ordinary rows using their own null map.
        DisjunctState values(args.keys().ofValues());
        const size_t num_values = values.columns.key_columns.front()->size();
        auto results = std::make_shared<VectorWithMemoryTracking<FindResult>>(num_values);
        const FindKeysArgs values_args{
            .table = args.table,
            .disjunct = values,
            .rows = {.first = 0, .rows = nullptr, .size = num_values},
            .enable_prefetch = args.enable_prefetch};

        /// A skipped `NULL` key has no initialized mapped pointer. Its slot already represents a miss.
        const auto store = [&](size_t, size_t value, const FindResult & result) ALWAYS_INLINE
        {
            if (result.isFound())
                (*results)[value] = result;
        };
        if (values.columns.null_map)
            PrefetchingLookup::run<TYPE, Maps, /*fast_path=*/false, /*row_list=*/false>(values_args, store);
        else
            PrefetchingLookup::run<TYPE, Maps, /*fast_path=*/true, /*row_list=*/false>(values_args, store);

        const size_t num_rows = args.keys().key_value_indexes->size();
        chassert(num_rows >= num_values);
        ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, num_rows - num_values);
        return results;
    }
};

}
