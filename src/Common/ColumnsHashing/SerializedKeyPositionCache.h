#pragma once

#include <Columns/ColumnIndex.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Common/ColumnsHashingImpl.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <optional>
#include <ranges>

namespace DB::ColumnsHashing
{

/// Caches aggregate states by the tuple of positions in one block of indexed keys. For dictionaries
/// of sizes 3 and 5, positions `(1, 2)` give `1 * 5 + 2`. Different positions can hold equal values,
/// so the caller still looks up the serialized key on a miss. The index buffers must outlive the cache.
template <typename Mapped, bool for_sub_range>
class SerializedKeyPositionCache
{
public:
    /// A whole block uses a dense array for small dictionaries. A sub-range can omit keys that
    /// are constant within the range and use a bounded hash table for a large product of sizes.
    static std::optional<SerializedKeyPositionCache> tryCreate(const ColumnRawPtrs & keys, RowRange rows)
    {
        if (keys.size() < 2)
            return std::nullopt;

        SerializedKeyPositionCache cache;
        if constexpr (for_sub_range)
        {
            cache.end = std::min(rows.end, keys.front()->size());
            cache.begin = std::min(rows.begin, cache.end);

            /// The first occurrence inserts a new key, the second caches it and the third can hit.
            if (cache.end - cache.begin < 3)
                return std::nullopt;
        }

        /// The last key has stride one. Each preceding key has the product of the sizes to its right.
        size_t product = 1;
        constexpr size_t max_product = for_sub_range ? std::numeric_limits<size_t>::max() : max_slots;
        for (const auto * key : keys | std::views::reverse)
        {
            const ColumnIndex * indexes = nullptr;
            size_t dict_size = 0;
            if (const auto * replicated = typeid_cast<const ColumnReplicated *>(key))
            {
                indexes = &replicated->getIndexes();
                dict_size = replicated->getNestedColumn()->size();
            }
            else if (const auto * lc = typeid_cast<const ColumnLowCardinality *>(key);
                     lc && !lc->getDictionary().nestedColumnIsNullable())
            {
                indexes = &lc->getColumnIndex();
                dict_size = lc->getDictionary().size();
            }
            else
                return std::nullopt;

            const ColumnIndexView positions(*indexes);
            if constexpr (for_sub_range)
            {
                if (positions.isConstantOnRange(cache.begin, cache.end))
                    continue;
            }

            if (!dict_size || product > max_product / dict_size)
                return std::nullopt;

            cache.components.push_back({positions, product});
            product *= dict_size;
        }

        if constexpr (for_sub_range)
        {
            const size_t slots = std::min(std::bit_ceil(2 * (cache.end - cache.begin)), max_slots);
            if (product > slots)
            {
                cache.hashed.resize(slots);
                cache.hash_shift = 64 - std::countr_zero(slots);
                return cache;
            }
        }
        cache.dense.resize(product, nullptr);
        return cache;
    }

    /// Returns a slot for this row's tuple, clearing a hashed slot if another tuple occupied it.
    ALWAYS_INLINE Mapped & operator[](size_t row)
    {
        if constexpr (for_sub_range)
            chassert(row >= begin && row < end);

        size_t position = 0;
        for (const auto & component : components)
            position += component.indexes[row] * component.stride;

        if constexpr (for_sub_range)
        {
            if (hash_shift)
            {
                const size_t hash = common::mulIgnoreOverflow(position, 0x9E3779B97F4A7C15ULL);
                auto & slot = hashed[hash >> hash_shift];
                if (slot.position != position)
                    slot = {.position = position};
                return slot.value;
            }
        }
        return dense[position];
    }

private:
    static constexpr size_t max_slots = 1 << 16;

    struct Component
    {
        ColumnIndexView indexes;
        size_t stride = 1;
    };

    struct Slot
    {
        size_t position = 0;
        Mapped value = nullptr;
    };

    VectorWithMemoryTracking<Component> components;
    VectorWithMemoryTracking<Mapped> dense;
    VectorWithMemoryTracking<Slot> hashed;
    size_t hash_shift = 0;
    size_t begin = 0;
    size_t end = 0;
};

}
