#pragma once

#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/HashTableAllocator.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/HashTable/TwoLevelHashTable.h>

#include <IO/WriteBuffer.h>
#include <IO/VarInt.h>

#include <base/scope_guard.h>

#include <span>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}
}

/** NOTE HashSet could only be used for memmoveable (position independent) types.
  * Example: std::string is not position independent in libstdc++ with C++11 ABI or in libc++.
  * Also, key must be of a type, such as that zero bytes is compared equals to zero key.
  */


template <
    typename Key,
    typename TCell,
    typename Hash = DefaultHash<Key>,
    typename Grower = HashTableGrowerWithPrecalculation<>,
    typename Allocator = HashTableAllocator>
/// Not `final`: `AggregationDataWithNullKey` derives from it for nullable set-mode GROUP BY (mirrors how
/// the non-final `HashMapTable` is wrapped by `HashTableWithNullKey`).
class HashSetTable : public HashTable<Key, TCell, Hash, Grower, Allocator>
{
public:
    using Self = HashSetTable;
    using Cell = TCell;

    using Base = HashTable<Key, TCell, Hash, Grower, Allocator>;
    using typename Base::LookupResult;

    using Base::Base;

    void merge(const Self & rhs)
    {
        if (rhs.empty())
            return;

        if (Base::empty())
        {
            *this = rhs;
            return;
        }

        /// We know 100% we will need to resize so let's do it preemtively and add enough to hold all elements even in the case
        /// there are no duplicates (might use more memory than needed in case of many duplicates between the 2 tables).
        if (rhs.grower.bufSize() > Base::grower.bufSize())
            Base::resize(rhs.size() + Base::size());
        else if constexpr (GrowerWithRobinHood<Grower>)
        {
            /// The cells of `rhs` are inserted in position order, so they sweep each `rhs.bufSize()`-cell segment of this table from left
            /// to right, and the keys that outnumber the cells of a segment pile up right after the insertion point until the table grows.
            if (Base::size() + rhs.size() > Base::grower.bufSize())
            {
                constexpr size_t max_cells_to_estimate_new_keys = 256;
                size_t sampled = 0;
                size_t new_keys = 0;
                for (size_t i = 0; i < rhs.grower.bufSize() && sampled < max_cells_to_estimate_new_keys; ++i)
                {
                    if (rhs.buf[i].isZero(*this))
                        continue;
                    ++sampled;
                    new_keys += !this->has(rhs.buf[i].getKey(), rhs.buf[i].getHash(*this));
                }
                const size_t expected_size = Base::size() + (sampled ? rhs.size() * new_keys / sampled : 0);
                if (expected_size > Base::grower.bufSize())
                    Base::resize(expected_size);
            }
        }

        if (!this->hasZero() && rhs.hasZero())
        {
            this->setHasZero();
            ++this->m_size;
        }

        for (size_t i = 0; i < rhs.grower.bufSize(); ++i)
            if (!rhs.buf[i].isZero(*this))
                this->insert(rhs.buf[i]);
    }

    /// Call func(const Key &) for each set element. `HashMapTable::forEachValue` passes the mapped value
    /// too; a set has none, so a caller that works over both takes it as a parameter pack.
    template <typename Func>
    void forEachValue(Func && func) const
    {
        for (const auto & cell : *this)
            func(cell.getKey());
    }

    /// Sets `found[i]` to whether the set has `keys[i]`. How full the table is decides the loop:
    /// - At most a quarter full, as a table with several cells per key is: almost every lookup ends at the home
    ///   cell, whether it finds the key or not, so the branch of `has` predicts well, and each key gets `has`.
    /// - Fuller: chains are longer and miss the cache more often. While a key is looked up, the cell of the key
    ///   `prefetch_distance` places ahead is prefetched, so the cache misses of that many lookups overlap. One
    ///   branch tests the home cell and the next one, and the answer is the comparison with the key: no branch
    ///   guesses whether the key is found, which is mispredicted when found and absent keys mix.
    void containsBatch(std::span<const Key> keys, std::span<UInt8> found) const
    {
        chassert(found.size() == keys.size());
        if (this->size() * 4 <= this->getBufferSizeInCells())
        {
            UInt8 * __restrict result = found.data();
            for (size_t i = 0; i < keys.size(); ++i)
                result[i] = this->has(keys[i]);
            return;
        }

        constexpr size_t prefetch_distance = 16;
        const size_t num_keys = keys.size();
        const Key * __restrict data = keys.data();
        UInt8 * __restrict result = found.data();
        const Cell * cells = this->buf;
        const Grower local_grower = this->grower;
        const bool has_zero = this->hasZero();

        const auto look_up = [&](size_t i, size_t hash_value) ALWAYS_INLINE
        {
            const Key key = data[i];
            if (Cell::isZero(key, *this)) [[unlikely]]
            {
                result[i] = has_zero;
                return;
            }

            /// A key is never stored behind an empty cell of its chain, so an empty home cell, or an empty next
            /// cell without the key in the home cell, ends the lookup.
            const size_t place = local_grower.place(hash_value);
            const Cell & first = cells[place];
            const Cell & second = cells[local_grower.next(place)];
            const UInt8 in_first_two = UInt8(first.keyEquals(key, hash_value, *this)) | UInt8(second.keyEquals(key, hash_value, *this));
            if (__builtin_unpredictable(in_first_two | UInt8(first.isZero(*this)) | UInt8(second.isZero(*this))))
            {
                result[i] = in_first_two;
                return;
            }

            result[i] = !cells[this->findCell(key, hash_value, local_grower.next(local_grower.next(place)))].isZero(*this);
        };

        DB::forEachWithPrefetch<prefetch_distance>(
            num_keys,
            [&](size_t i) ALWAYS_INLINE { return this->hash(data[i]); },
            [&](size_t hash_value) ALWAYS_INLINE { DB::prefetchAddress(&cells[local_grower.place(hash_value)]); },
            look_up);
    }

    /// Appends the keys of the set to `keys`, each once. The cells are compacted without a branch per cell:
    /// every cell is stored at the end of `keys`, and the end moves on only past a key. A branch on the empty
    /// cells, as an iterator takes, is mispredicted for a large share of the cells of a table that is about
    /// half full, which makes a pass over such a table several times slower.
    void appendKeysTo(DB::PaddedPODArray<Key> & keys) const
    {
        const size_t old_size = keys.size();

        /// One element more than the keys, for the store of an empty cell after the last key.
        keys.resize(old_size + this->size() + 1);
        Key * end = keys.data() + old_size;
        if (this->hasZero())
            *end++ = this->zeroValue()->getKey();
        const Cell * cells = this->buf;
        const size_t num_cells = this->grower.bufSize();
        for (size_t i = 0; i < num_cells; ++i)
        {
            *end = cells[i].getKey();
            end += !cells[i].isZero(*this);
        }
        keys.resize_assume_reserved(end - keys.data());
    }

    /// A set has no mapped values, so this visits nothing and `func` is never called. "Iterate the mapped
    /// values" over a table that has none is an empty loop whatever the caller is doing, which is why this
    /// one is safe to answer generically - the other mapped-value operations are not, and the methods that
    /// need them are specialized on `SetAggregationMethod` instead.
    template <typename Func>
    void forEachMapped(Func &&)
    {
    }

    /// Does nothing: the default of the `on_inserted` argument of `insertManyWithoutResize` and `insertMany`.
    struct IgnoreInserted
    {
        void operator()(size_t) const {}
    };

    /// Inserts the keys without a resize, and calls `on_inserted(i)` for each key `keys[i]` that was not in
    /// the set before. The caller guarantees that a cell stays empty even if every key is new. The table may
    /// end above its maximum load factor, and then the caller resizes it (see `insertMany`).
    /// - It prefetches the cell of the key `prefetch_distance` ahead, if that is not zero.
    /// - In the Robin Hood mode a key takes its place in the order of its chain, as `emplace` does.
    /// - If `on_inserted` throws, the table holds and counts the keys inserted so far.
    /// The buffer, the grower and the size are kept in local variables, because the stores into the cells
    /// could alias them. The search of the Robin Hood mode reads the fields, which do not change during the
    /// call.
    template <size_t prefetch_distance, typename OnInserted = IgnoreInserted>
    void ALWAYS_INLINE insertManyWithoutResize(const Key * __restrict keys, size_t num_keys, OnInserted && on_inserted = {})
    {
        Cell * cells = this->buf;
        const Grower local_grower = this->grower;
        size_t local_size = this->m_size;
        bool has_zero = this->hasZero();
        SCOPE_EXIT({
            if (has_zero && !this->hasZero())
            {
                this->setHasZero();
                ++local_size;
            }
            this->m_size = local_size;
        });

        for (size_t i = 0; i < num_keys; ++i)
        {
            if constexpr (prefetch_distance != 0)
            {
                if (i + prefetch_distance < num_keys)
                    DB::prefetchAddress(&cells[local_grower.place(this->hash(keys[i + prefetch_distance]))]);
            }

            const Key key = keys[i];
            if (Cell::isZero(key, *this))
            {
                if (!has_zero)
                {
                    has_zero = true;
                    on_inserted(i);
                }
                continue;
            }

            const size_t hash_value = this->hash(key);
            size_t place = local_grower.place(hash_value);
            if constexpr (GrowerWithRobinHood<Grower>)
            {
                if (local_grower.isRobinHood())
                {
                    /// The key takes its place in the order of its chain now: a pass that ordered the chains
                    /// after the batch, as `orderCollisionResolutionChains` does after a resize, would read
                    /// every cell again.
                    bool found = false;
                    place = this->findCellRobinHood(key, hash_value, place, found);
                    if (found)
                        continue;
                    /// The key takes the cell, and the keys of the chain from there on move one cell further.
                    /// Inline, unlike `shiftCellsRight` of `emplace`, because a batch spends its time in this
                    /// loop, and the chains are short.
                    Cell moving(key, *this);
                    moving.setHash(hash_value);
                    for (; !moving.isZero(*this); place = local_grower.next(place))
                        std::swap(moving, cells[place]);
                    ++local_size;
                    on_inserted(i);
                    continue;
                }
            }
            while (true)
            {
                Cell & cell = cells[place];
                if (cell.keyEquals(key, hash_value, *this))
                    break;
                if (cell.isZero(*this))
                {
                    new (&cell) Cell(key, *this);
                    cell.setHash(hash_value);
                    ++local_size;
                    on_inserted(i);
                    break;
                }
                place = local_grower.next(place);
            }
        }
    }

    /// Inserts the keys as `insertManyWithoutResize` does, and grows the table when it gets too full. The
    /// keys go in parts that fit the free cells whatever their repeats, so a run of repeated keys never grows
    /// the table.
    template <size_t prefetch_distance, typename OnInserted = IgnoreInserted>
    void insertMany(const Key * keys, size_t num_keys, OnInserted && on_inserted = {})
    {
        size_t offset = 0;
        while (offset < num_keys)
        {
            if (this->grower.overflow(this->m_size))
                this->resize();
            /// A quarter of the free cells: the table stays far from full even if every key of the part is
            /// new.
            const size_t free_cells = this->grower.bufSize() - this->m_size;
            const size_t count = std::min(num_keys - offset, std::max<size_t>(1, free_cells / 4));
            insertManyWithoutResize<prefetch_distance>(
                keys + offset, count, [&](size_t i) ALWAYS_INLINE { on_inserted(offset + i); });
            offset += count;
        }
        if (this->grower.overflow(this->m_size))
            this->resize();
    }

    /// Merge every key of *this into `that`, growing `that` incrementally (with optional prefetch), reusing
    /// each source cell's stored hash. Unlike `merge`, it does NOT preemptively resize to dst+src - that
    /// over-allocates and triggers a full rehash for high-overlap aggregation merges. The set analogue of
    /// HashMapTable::mergeToViaEmplace (there is simply no mapped value to combine).
    template <bool prefetch = false>
    void ALWAYS_INLINE mergeToViaEmplace(Self & that)
    {
        DB::PrefetchingHelper prefetching;
        size_t prefetch_look_ahead = DB::PrefetchingHelper::getInitialLookAheadValue();

        size_t i = 0;
        auto prefetch_it = advanceIterator(this->begin(), prefetch_look_ahead);

        for (auto it = this->begin(), end = this->end(); it != end; ++it, ++i)
        {
            if constexpr (prefetch)
            {
                if (i == DB::PrefetchingHelper::iterationsToMeasure())
                {
                    prefetch_look_ahead = prefetching.calcPrefetchLookAhead();
                    prefetch_it = advanceIterator(prefetch_it, prefetch_look_ahead - DB::PrefetchingHelper::getInitialLookAheadValue());
                }

                if (prefetch_it != end)
                {
                    that.prefetchByHash(prefetch_it.getHash());
                    ++prefetch_it;
                }
            }

            typename Self::LookupResult res_it;
            bool inserted = false;
            that.emplace(Cell::getKey(it->getValue()), res_it, inserted, it.getHash());
        }
    }

private:
    using Iterator = typename Base::iterator;
    Iterator advanceIterator(Iterator it, size_t n)
    {
        size_t i = 0;
        while (i < n && it != this->end())
        {
            ++i;
            ++it;
        }
        return it;
    }
};


template <
    typename Key,
    typename TCell, /// Supposed to have no state (HashTableNoState)
    typename Hash = DefaultHash<Key>,
    typename Grower = TwoLevelHashTableGrower<>,
    typename Allocator = HashTableAllocator,
    size_t BITS_FOR_BUCKET = DEFAULT_BITS_FOR_BUCKET>
class TwoLevelHashSetTable
    : public TwoLevelHashTable<Key, TCell, Hash, Grower, Allocator, HashSetTable<Key, TCell, Hash, Grower, Allocator>, BITS_FOR_BUCKET>
{
public:
    using Self = TwoLevelHashSetTable;
    using Base = TwoLevelHashTable<Key, TCell, Hash, Grower, Allocator, HashSetTable<Key, TCell, Hash, Grower, Allocator>, BITS_FOR_BUCKET>;

    using Base::Base;

    template <typename... Args>
    void merge(const HashSetTable<Key, Args...> & rhs)
    {
        for (auto it = rhs.begin(), end = rhs.end(); it != end; ++it)
            this->insert(*it);
    }

    void merge(const Self & rhs)
    {
        if (rhs.empty())
            return;

        for (size_t i = 0; i < Base::NUM_BUCKETS; ++i)
            this->impls[i].merge(rhs.impls[i]);
    }

    /// A set has no mapped values - see `HashSetTable::forEachMapped`.
    template <typename Func>
    void forEachMapped(Func &&)
    {
    }

    /// Writes its content in a way that it will be correctly read by HashSetTable.
    /// Used by uniqExact to preserve backward compatibility.
    void writeAsSingleLevel(DB::WriteBuffer & wb) const
    {
        DB::writeVarUInt(this->size(), wb);

        bool zero_written = false;
        for (size_t i = 0; i < Base::NUM_BUCKETS; ++i)
        {
            if (this->impls[i].hasZero())
            {
                if (zero_written)
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "No more than one zero value expected");
                this->impls[i].zeroValue()->write(wb);
                zero_written = true;
            }
        }

        static constexpr HashTableNoState state;
        for (auto ptr = this->begin(); ptr != this->end(); ++ptr)
            if (!ptr.getPtr()->isZero(state))
                ptr.getPtr()->write(wb);
    }
};


template <typename Key, typename Hash, typename TState = HashTableNoState>
struct HashSetCellWithSavedHash : public HashTableCell<Key, Hash, TState>
{
    using Base = HashTableCell<Key, Hash, TState>;

    size_t saved_hash;

    HashSetCellWithSavedHash() : Base() {} // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - `saved_hash` is set by `setHash` immediately after placement construction on insert; on the hot aggregation/join path we must avoid the redundant store
    HashSetCellWithSavedHash(const Key & key_, const typename Base::State & state) : Base(key_, state) {} // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - see the note on the default constructor above

    [[nodiscard]] bool keyEquals(const Key & key_) const { return bitEquals(this->key, key_); }
    [[nodiscard]] bool keyEquals(const Key & key_, size_t hash_) const { return saved_hash == hash_ && bitEquals(this->key, key_); }
    [[nodiscard]] bool keyEquals(const Key & key_, size_t hash_, const typename Base::State &) const { return keyEquals(key_, hash_); }

    void setHash(size_t hash_value) { saved_hash = hash_value; }
    [[nodiscard]] size_t getHash(const Hash & /*hash_function*/) const { return saved_hash; }
};

template <
    typename Key,
    typename Hash = DefaultHash<Key>,
    typename Grower = HashTableGrowerWithPrecalculation<>,
    typename Allocator = HashTableAllocator>
using HashSet = HashSetTable<Key, HashTableCell<Key, Hash>, Hash, Grower, Allocator>;

template <
    typename Key,
    typename Hash = DefaultHash<Key>,
    typename Grower = TwoLevelHashTableGrower<>,
    typename Allocator = HashTableAllocator,
    size_t BITS_FOR_BUCKET = DEFAULT_BITS_FOR_BUCKET>
using TwoLevelHashSet = TwoLevelHashSetTable<Key, HashTableCell<Key, Hash>, Hash, Grower, Allocator, BITS_FOR_BUCKET>;

template <typename Key, typename Hash, size_t initial_size_degree>
using HashSetWithStackMemory = HashSet<
    Key,
    Hash,
    HashTableGrower<initial_size_degree>,
    HashTableAllocatorWithStackMemory<
        (1ULL << initial_size_degree)
        * sizeof(HashTableCell<Key, Hash>)>>;

template <
    typename Key,
    typename Hash = DefaultHash<Key>,
    typename Grower = HashTableGrowerWithPrecalculation<>,
    typename Allocator = HashTableAllocator>
using HashSetWithSavedHash = HashSetTable<Key, HashSetCellWithSavedHash<Key, Hash>, Hash, Grower, Allocator>;

template <
    typename Key,
    typename Hash = DefaultHash<Key>,
    typename Grower = TwoLevelHashTableGrower<>,
    typename Allocator = HashTableAllocator,
    size_t BITS_FOR_BUCKET = DEFAULT_BITS_FOR_BUCKET>
using TwoLevelHashSetWithSavedHash
    = TwoLevelHashSetTable<Key, HashSetCellWithSavedHash<Key, Hash>, Hash, Grower, Allocator, BITS_FOR_BUCKET>;

template <typename Key, typename Hash, size_t initial_size_degree>
using HashSetWithSavedHashWithStackMemory = HashSetWithSavedHash<
    Key,
    Hash,
    HashTableGrower<initial_size_degree>,
    HashTableAllocatorWithStackMemory<
        (1ULL << initial_size_degree)
        * sizeof(HashSetCellWithSavedHash<Key, Hash>)>>;
