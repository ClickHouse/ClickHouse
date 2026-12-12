#pragma once

#include <Common/HashTable/FixedHashTable.h>
#include <Common/PODArray.h>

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

    /// Adds the keys of the sets `others` by ORing their cells, one byte each, into the cells of this set,
    /// and then counts the keys and derives their bounds once. A pass over the cells costs less than
    /// inserting the keys one by one when the sets hold many of the values of the type. The caller
    /// guarantees that no other thread uses the sets meanwhile.
    void mergeCells(std::span<const Self * const> others)
    {
        static_assert(sizeof(Cell) == 1);
        const size_t num_cells = this->getBufferSizeInCells();
        UInt8 * __restrict cells = reinterpret_cast<UInt8 *>(Base::buf);
        for (const Self * other : others)
        {
            const UInt8 * __restrict other_cells = reinterpret_cast<const UInt8 *>(other->buf);
            for (size_t i = 0; i < num_cells; ++i)
                cells[i] |= other_cells[i];
        }
        size_t count = 0;
        for (size_t i = 0; i < num_cells; ++i)
            count += cells[i];
        this->setSize(count);
        this->restoreMinMaxOptimization();
    }

    /// Call func(const Key &) for each set element.
    template <typename Func>
    void forEachValue(Func && func) const
    {
        for (const auto & cell : *this)
            func(cell.getValue());
    }

    /// Appends every key to `keys`, each once, in ascending order. The cells are compacted without a branch
    /// per cell, as in `HashSetTable::appendKeysTo`: every value is stored at the end of `keys`, and the end
    /// moves on only past a key.
    void appendKeysTo(DB::PaddedPODArray<Key> & keys) const
    {
        static_assert(sizeof(Cell) == 1);
        const size_t old_size = keys.size();

        /// One element more than the keys, for the store of an empty cell after the last key.
        keys.resize(old_size + this->size() + 1);
        Key * end = keys.data() + old_size;
        const UInt8 * cells = reinterpret_cast<const UInt8 *>(Base::buf);
        const size_t num_cells = this->getBufferSizeInCells();
        for (size_t i = 0; i < num_cells; ++i)
        {
            *end = static_cast<Key>(i);
            end += cells[i];
        }
        keys.resize_assume_reserved(end - keys.data());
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
