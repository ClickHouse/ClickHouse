#pragma once

#include <Common/HashTable/FixedHashTable.h>

#include <span>

template <
    typename Key,
    typename Allocator = HashTableAllocator,
    size_t size_bits = sizeof(Key) * 8,
    typename Size = FixedHashTableStoredSize<FixedHashTableCell<Key>>>
class FixedHashSet : public FixedHashTable<Key, FixedHashTableCell<Key>, Size, Allocator, size_bits>
{
public:
    using Cell = FixedHashTableCell<Key>;
    using Base = FixedHashTable<Key, Cell, Size, Allocator, size_bits>;
    using Self = FixedHashSet;

    void merge(const Self & rhs)
    {
        for (size_t i = 0; i < Base::BUFFER_SIZE; ++i)
            if (Base::buf[i].isZero(*this) && !rhs.buf[i].isZero(*this))
                new (&Base::buf[i]) Cell(rhs.buf[i]);
    }

    /// Call func(const Key &) for each set element.
    template <typename Func>
    void forEachValue(Func && func) const
    {
        for (const auto & cell : *this)
            func(cell.getValue());
    }

    /// Sets `found[i]` to whether the set has `keys[i]`.
    void containsBatch(std::span<const Key> keys, std::span<UInt8> found) const
    {
        chassert(found.size() == keys.size());
        UInt8 * __restrict result = found.data();
        for (size_t i = 0; i < keys.size(); ++i)
            result[i] = this->has(keys[i]);
    }
};

/// Set counterpart of `FixedHashMapWithSizeBits`: the key range is narrowed to `size_bits` by the
/// caller, and the cell only records presence.
template <typename Key, size_t size_bits>
using FixedHashSetWithSizeBits = FixedHashSet<Key, HashTableAllocator, size_bits>;

/// Set counterpart of `FixedHashMapWithSizeBitsAndCalculatedSize`: no element counter.
template <typename Key, size_t size_bits>
using FixedHashSetWithSizeBitsAndCalculatedSize
    = FixedHashSet<Key, HashTableAllocator, size_bits, FixedHashTableCalculatedSize<FixedHashTableCell<Key>>>;
