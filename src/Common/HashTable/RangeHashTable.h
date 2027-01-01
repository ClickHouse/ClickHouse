#pragma once

#include <base/arithmeticOverflow.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashTable.h>
#include <Common/PODArray.h>

#include <algorithm>
#include <bit>
#include <concepts>
#include <type_traits>


template <typename Key>
struct RangeHashTableIndex
{
    Key first;

    /// A range can cross zero. The distance from `INT32_MIN` to zero fits in `size_t` but exceeds `INT32_MAX`.
    [[nodiscard]] size_t operator()(Key key) const
    {
        return common::subIgnoreOverflow(static_cast<size_t>(key), static_cast<size_t>(first));
    }

    [[nodiscard]] Key keyAt(size_t index) const { return static_cast<Key>(common::addIgnoreOverflow(first, index)); }
};

/// A fixed table for a range known at construction. The caller supplies a bijection from the possible
/// keys to [0, slots). The default maps consecutive integers to their offsets from the first key.
/// A set needs just a bitmap. The caller initializes each new mapped value after `emplace`.
/// Its address stays stable until `clear`. An occupied slot can hold any value, including zero.
template <typename Key, typename Mapped, typename Hash, typename Index>
class RangeHashTable
{
    using Word = UInt64;
    static constexpr size_t word_bits = 8 * sizeof(Word);
    static constexpr bool is_map = !std::same_as<Mapped, VoidMapped>;

public:
    using key_type = Key;
    using mapped_type = Mapped;

    /// The table stores no keys, so the lookup result pairs the supplied key with its slot.
    struct LookupResult
    {
        Key key{};
        Mapped * mapped = nullptr;

        [[nodiscard]] Key getKey() const { return key; }
        [[nodiscard]] Mapped & getMapped() const requires is_map { return *mapped; }
        LookupResult * operator->() { return this; }
    };
    using cell_type = LookupResult;

    /// Returns the number of slots that fit in the budget, rounded down to whole bitmap words.
    [[nodiscard]] static constexpr size_t maxSlots(size_t bytes)
    {
        constexpr size_t bytes_per_word = sizeof(Word) + (is_map ? word_bits * sizeof(Mapped) : 0);
        return bytes / bytes_per_word * word_bits;
    }

    RangeHashTable(Index index_, size_t slots_)
        : index(index_)
        , slots(slots_)
        , occupied(slots / word_bits + (slots % word_bits != 0), 0)
    {
        static_assert(std::is_trivially_copyable_v<Mapped>);
        if constexpr (is_map)
            values = DB::PODArray<Mapped>(slots);
    }

    [[nodiscard]] size_t hash(Key key) const { return Hash{}(key); }

    [[nodiscard]] size_t size() const
    {
        size_t count = 0;
        for (auto word : occupied)
            count += std::popcount(word);
        return count;
    }

    [[nodiscard]] bool empty() const { return std::ranges::all_of(occupied, [](Word word) { return !word; }); }
    [[nodiscard]] size_t getBufferSizeInBytes() const { return occupied.allocated_bytes() + values.allocated_bytes(); }

    /// A caller can pass the routing hash as in `HashTable`. Only the key determines the slot.
    void ALWAYS_INLINE emplace(Key key, LookupResult & it, bool & inserted, size_t /* hash */ = 0)
    {
        const size_t slot = index(key);
        chassert(slot < slots);
        chassert(index.keyAt(slot) == key);
        auto & word = occupied[slot / word_bits];
        const Word mask = Word{1} << (slot % word_bits);
        inserted = !(word & mask);
        word |= mask;
        it.key = key;
        if constexpr (is_map)
            it.mapped = &values[slot];
    }

    void ALWAYS_INLINE emplaceIteratedKey(Key key, LookupResult & it, bool & inserted, size_t hash_value)
    {
        emplace(key, it, inserted, hash_value);
    }

    template <typename F>
    void forEachValue(F && f)
    {
        forEachSlot([&](size_t slot)
        {
            if constexpr (is_map)
                f(index.keyAt(slot), values[slot]);
            else
                f(index.keyAt(slot));
            return true;
        });
    }

    /// Spreads the first visits across the range while keeping the slots of each bitmap word together.
    template <typename F>
    void forEachValueInterleaved(F && f) requires is_map
    {
        forEachSlot</*interleave=*/true>([&](size_t slot)
        {
            f(index.keyAt(slot), values[slot]);
            return true;
        });
    }

    template <typename F>
    void forEachMapped(F && f)
    {
        if constexpr (is_map)
            forEachSlot([&](size_t slot)
            {
                if constexpr (std::same_as<decltype(f(values[slot])), bool>)
                    return f(values[slot]);
                else
                {
                    f(values[slot]);
                    return true;
                }
            });
    }

    template <typename F>
    void forEachValueWithHash(F && f)
    {
        forEachValue([&](Key key, auto &... mapped) { f(key, mapped..., hash(key)); });
    }

    void clear()
    {
        std::fill(occupied.begin(), occupied.end(), 0);
    }

    void clearAndShrink()
    {
        occupied = DB::PODArray<Word>();
        values = DB::PODArray<Mapped>();
        slots = 0;
    }

private:
    template <bool interleave = false, typename F>
    void forEachSlot(F && f)
    {
        /// Reversing the bits of a word index visits the two halves in turn, then the quarters,
        /// and so on. Skip indices past the last word. At least one bit keeps the shift in range.
        const size_t words = interleave ? std::bit_ceil(std::max<size_t>(2, occupied.size())) : occupied.size();
        for (size_t i = 0; i < words; ++i)
        {
            size_t word_index = i;
            if constexpr (interleave)
            {
                word_index = __builtin_bitreverse64(i) >> std::countl_zero(words - 1);
                if (word_index >= occupied.size())
                    continue;
            }
            for (Word word = occupied[word_index]; word; word &= word - 1)
                if (!f(word_index * word_bits + std::countr_zero(word)))
                    return;
        }
    }

    Index index;
    size_t slots;
    DB::PODArray<Word> occupied;
    DB::PODArray<Mapped> values;
};

template <typename Key, typename Mapped, typename Hash = DefaultHash<Key>, typename Index = RangeHashTableIndex<Key>>
using RangeHashMap = RangeHashTable<Key, Mapped, Hash, Index>;

template <typename Key, typename Hash = DefaultHash<Key>, typename Index = RangeHashTableIndex<Key>>
using RangeHashSet = RangeHashTable<Key, VoidMapped, Hash, Index>;
