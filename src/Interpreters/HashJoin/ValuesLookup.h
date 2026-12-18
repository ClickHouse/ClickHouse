#pragma once

#include <Columns/ColumnIndex.h>
#include <Interpreters/HashJoin/FindKeys.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <type_traits>
#include <utility>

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
    static constexpr bool retires_rows_in_order = true;
    template <HashJoin::Type, typename>
    static constexpr bool supports = true;

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        using FindResult = typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type::FindResult;

        /// Locals, so that the stores in `on_row` do not make the loop reload them.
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
        if (!size)
            return 0;

        std::shared_ptr<void> & kept = args.disjunct.value_results;
        if (!kept)
            kept = findValues<TYPE, Maps>(args);
        const FindResult * const results = static_cast<const VectorWithMemoryTracking<FindResult> *>(kept.get())->data();
        const ColumnIndexView value_of(*args.keys().key_value_indexes);

        /// The probe handled `NULL` keys. Rows sharing a key can still have different `ON` masks.
        const UInt8 * skip_data = nullptr;
        if constexpr (!fast_path)
            skip_data = skipBytesOf(args);

        /// `on_row` can stop the search, at the row limit, only if it returns `bool`.
        constexpr bool can_stop_early = std::is_same_v<decltype(on_row(size_t{}, size_t{}, std::declval<const FindResult &>())), bool>;

        const FindResult not_found;
        for (size_t i = 0; i < size; ++i)
        {
            const size_t ind = row_of(i);

            bool skip_row = false;
            if constexpr (!fast_path)
                skip_row = skip_data && skip_data[ind];

            const FindResult & result = skip_row ? not_found : results[value_of[ind]];
            if constexpr (can_stop_early)
            {
                if (!on_row(i, ind, result))
                    return i + 1;
            }
            else
                on_row(i, ind, result);
        }
        return size;
    }

private:
    /// Build one result per stored position. The concrete result type depends on
    /// the join method, so `DisjunctState` keeps the vector behind a type-erased pointer.
    template <HashJoin::Type TYPE, typename Maps>
    static NO_INLINE std::shared_ptr<void> findValues(const FindKeysArgs & args)
    {
        using FindResult = typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type::FindResult;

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
