#pragma once

#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <memory>
#include <utility>

namespace DB
{

template <typename Cell>
struct JoinPartitionDesc
{
    const Cell * cells = nullptr;
    size_t mask = 0;
};

template <typename Map>
class JoinSingleView : public Map
{
public:
    using cell_type = typename Map::cell_type;
    using Desc = JoinPartitionDesc<cell_type>;

    [[nodiscard]] const Desc & desc(size_t) const { return frozen_desc; }
    void freeze()
    {
        frozen_desc = {this->buf, this->getBufferSizeInCells() - 1};
        frozen = true;
    }
    [[nodiscard]] bool isFrozen() const { return frozen; }

private:
    Desc frozen_desc;
    bool frozen = false;
};

namespace detail
{
template <typename Key, typename Cell, typename Hash, typename Grower, typename Allocator>
Hash joinMapHashOf(const HashTable<Key, Cell, Hash, Grower, Allocator> &);
}

template <typename Map>
using JoinMapHashOf = decltype(detail::joinMapHashOf(std::declval<const Map &>()));

/// The number of nonzero keys at which a partition of `cells` cells grows. All partitions share one capacity, so the first
/// one to grow grows them all. The threshold sits above the load that a plan sizes for, so that a partition that gets more
/// than its share does not grow the others.
inline size_t partitionGrowthThreshold(size_t cells, bool robin_hood)
{
    return robin_hood ? cells / 10 * 9 : cells / 2 + cells / 4;
}

/// `2^k` (`1 <= k <= 15`) equal-capacity hash tables; partition `UInt32(h) >> (32 - k)`, cell by the low bits of `h`.
template <typename Map>
class JoinPartitionedView
{
public:
    using map_type = Map;
    using key_type = typename Map::key_type;
    using mapped_type = typename Map::mapped_type;
    using value_type = typename Map::value_type;
    using cell_type = typename Map::cell_type;
    using LookupResult = typename Map::LookupResult;
    using ConstLookupResult = typename Map::ConstLookupResult;
    using Desc = JoinPartitionDesc<cell_type>;

    JoinPartitionedView(size_t partition_bits, bool robin_hood_allowed_)
        : shift(32 - partition_bits)
        , robin_hood_allowed(robin_hood_allowed_)
        , maps(1uz << partition_bits)
    {
        chassert(partition_bits >= 1 && partition_bits <= max_partition_bits);
    }

    [[nodiscard]] size_t numPartitions() const { return maps.size(); }

    Map * partitionOrNull(size_t p) { return maps[p].get(); }
    [[nodiscard]] const Map * partitionOrNull(size_t p) const { return maps[p].get(); }
    Map & partition(size_t p) { return *maps[p]; }
    [[nodiscard]] const Map & partition(size_t p) const { return *maps[p]; }

    void setReserveOnCreate(size_t keys)
    {
        if (!keys)
            return;
        typename Map::grower_type grower;
        grower.setRobinHoodAllowed(robin_hood_allowed);
        grower.set(keys);
        configureCommonCapacity(std::min(grower.bufSize(), 1uz << shift), grower.isRobinHood());
    }

    void configureCommonCapacity(size_t cells, bool robin_hood)
    {
        chassert(!frozen && std::ranges::none_of(maps, [](const auto & map) { return map != nullptr; }));
        checkCapacity(cells);
        setCommonCapacity(cells);
        partition_robin_hood = robin_hood;
    }

    [[nodiscard]] size_t commonCapacity() const { return cell_mask + 1; }

    bool createPartition(size_t p)
    {
        chassert(!frozen);
        if (maps[p])
            return false;
        typename Map::grower_type grower;
        grower.setExactCapacity(commonCapacity(), partition_robin_hood);
        maps[p] = std::make_unique<Map>(grower);
        return true;
    }

    size_t ensureCommonCapacity(size_t cells)
    {
        if (cells <= commonCapacity())
            return 0;
        checkCapacity(cells);
        size_t added_bytes = 0;
        for (auto & map : maps)
        {
            if (!map || map->getBufferSizeInCells() == cells)
                continue;
            const size_t old_bytes = map->getBufferSizeInBytes();
            map->resize(0, cells);
            added_bytes += map->getBufferSizeInBytes() - old_bytes;
        }
        setCommonCapacity(cells);
        return added_bytes;
    }

    /// The other partitions must get the same capacity before `freeze`.
    void ensurePartitionCapacity(Map & map, size_t cells) const
    {
        if (map.getBufferSizeInCells() >= cells)
            return;
        checkCapacity(cells);
        map.resize(0, cells);
    }

    /// `robin_hood` is the mode of the partitions, a template parameter so that the insert does not test it per key.
    template <bool robin_hood, typename KeyHolder>
    ALWAYS_INLINE void emplaceInPartition(Map & map, KeyHolder && key_holder, LookupResult & it, bool & inserted, size_t hash_value) const
    {
        chassert(map.isRobinHood() == robin_hood);
        if (size_t cells = growthForInsert(map); unlikely(cells))
            map.resize(0, cells);
        const auto & key = keyHolderGetKey(key_holder);
        if (map.emplaceIfZero(key, it, inserted, hash_value))
            return;
        if constexpr (robin_hood)
        {
            map.emplaceNonZeroRobinHood(key_holder, it, inserted, hash_value);
        }
        else
        {
            it = &map.buf[map.findCell(key, hash_value, map.grower.place(hash_value))];
            if (!it->isZero(no_state))
            {
                keyHolderDiscardKey(key_holder);
                inserted = false;
                return;
            }
            claimEmptyCell(map, it, key_holder, hash_value);
            inserted = true;
        }
    }

    [[nodiscard]] static cell_type * partitionCells(Map & map) { return map.buf; }

    /// What `HashTable::emplaceNonZeroImpl` does with an empty cell, except the `overflow` check: the callers grow the map
    /// before a new key could fill its last empty cell, so the check cannot fire.
    template <typename KeyHolder>
    static ALWAYS_INLINE void claimEmptyCell(Map & map, cell_type * cell, KeyHolder & key_holder, size_t hash_value)
    {
        keyHolderPersistKey(key_holder);
        new (cell) cell_type(keyHolderGetKey(key_holder), no_state);
        cell->setHash(hash_value);
        ++map.m_size;
    }

    [[nodiscard]] ALWAYS_INLINE size_t hash(const key_type & key) const { return hasher(key); }

    [[nodiscard]] ALWAYS_INLINE ConstLookupResult find(const key_type & key) const
    {
        if (partition_robin_hood)
            return Finder<true>(*this).findWithOffset(key).first;
        return Finder<false>(*this).findWithOffset(key).first;
    }

    /// The fields that a lookup reads, copied out of the frozen view so that a probe loop keeps them in registers.
    /// `robin_hood` must be `isRobinHood`.
    template <bool robin_hood>
    class Finder
    {
    public:
        explicit Finder(const JoinPartitionedView & view_)
            : view(view_)
            , bases(view_.cell_bases.data())
            , shift(view_.shift)
            , mask(view_.cell_mask)
            , cell_bits(view_.cell_bits)
            , hasher(view_.hasher)
        {
            chassert(view.frozen && view.partition_robin_hood == robin_hood);
        }

        template <typename KeyHolder>
        ALWAYS_INLINE void prefetch(KeyHolder && key_holder) const
        {
            const auto & key = keyHolderGetKey(key_holder);
            const size_t hash_value = hasher(key);
            __builtin_prefetch(bases[partitionOfHash(hash_value)] + (hash_value & mask));
            keyHolderDiscardKey(key_holder);
        }

        /// The cell of `key` and its offset, see `offsetInternal`; nullptr and 0 if there is no such key.
        [[nodiscard]] ALWAYS_INLINE std::pair<ConstLookupResult, size_t> findWithOffset(const key_type & key) const
        {
            const size_t hash_value = hasher(key);
            const size_t p = partitionOfHash(hash_value);
            if (cell_type::isZero(key, no_state)) [[unlikely]]
                return {std::as_const(*view.maps[p]).find(key, hash_value), 0};
            const cell_type * cells = bases[p];
            const cell_type * cell = findNonZero(cells, key, hash_value);
            if (!cell)
                return {nullptr, 0};
            return {cell, (p << cell_bits) + static_cast<size_t>(cell - cells) + 1};
        }

    private:
        [[nodiscard]] ALWAYS_INLINE size_t partitionOfHash(size_t hash_value) const { return static_cast<UInt32>(hash_value) >> shift; }

        [[nodiscard]] ALWAYS_INLINE const cell_type * findNonZero(const cell_type * cells, const key_type & key, size_t hash_value) const
        {
            if constexpr (!robin_hood)
            {
                const cell_type * cell = cells + (hash_value & mask);
                while (!cell->isZero(no_state))
                {
                    if (cell->keyEquals(key, hash_value, no_state))
                        return cell;
                    cell = cells + ((cell - cells + 1) & mask);
                }
                return nullptr;
            }
            else
            {
                size_t place = hash_value & mask;
                for (size_t distance = 0;; ++distance)
                {
                    const cell_type * cell = cells + place;
                    if (cell->isZero(no_state))
                        return nullptr;
                    if (cell->keyEquals(key, hash_value, no_state))
                        return cell;
                    if (distance && (common::subIgnoreOverflow(place, cell->getHash(hasher)) & mask) < distance)
                        return nullptr;
                    place = (place + 1) & mask;
                }
            }
        }

        const JoinPartitionedView & view;
        const cell_type * const * bases;
        size_t shift;
        size_t mask;
        size_t cell_bits;
        [[no_unique_address]] JoinMapHashOf<Map> hasher;
    };

    template <typename KeyHolder>
    ALWAYS_INLINE void prefetch(KeyHolder && key_holder) const
    {
        const auto & key = keyHolderGetKey(key_holder);
        const size_t hash_value = hash(key);
        if (const Map * map = maps[partitionOfHash(hash_value)].get())
            map->prefetchByHash(hash_value);
        keyHolderDiscardKey(key_holder);
    }

    /// 0 for the zero key; otherwise the one-based cell index across all partitions.
    size_t offsetInternal(ConstLookupResult cell) const
    {
        if (cell->isZero(no_state))
            return 0;
        return offsetOf(cell, partitionOfHash(cell->getHash(hasher)));
    }
    ALWAYS_INLINE size_t offsetOf(const cell_type * cell, size_t p) const
    {
        chassert(p < cell_bases.size());
        return prefixOf(p) + (cell - cell_bases.data()[p]) + 1;
    }

    template <typename KeyHolder>
    ALWAYS_INLINE void emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted)
    {
        chassert(!frozen, "An insert after `freeze` would leave the published pointers stale");
        const size_t hash_value = hash(keyHolderGetKey(key_holder));
        const size_t p = partitionOfHash(hash_value);
        if (unlikely(!maps[p]))
            createPartition(p);
        Map & map = *maps[p];
        if (size_t cells = growthForInsert(map); unlikely(cells))
            ensureCommonCapacity(cells);
        map.emplace(std::forward<KeyHolder>(key_holder), it, inserted, hash_value);
    }

    void freeze()
    {
        chassert(!frozen);
        cell_bases.resize(numPartitions());
        for (size_t p = 0; p < numPartitions(); ++p)
        {
            createPartition(p);
            const Map & map = *maps[p];
            if (map.getBufferSizeInCells() != commonCapacity())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Hash join partition {} has {} cells, expected {}",
                    p, map.getBufferSizeInCells(), commonCapacity());
            cell_bases[p] = map.buf;
        }
        frozen = true;
    }
    [[nodiscard]] bool isFrozen() const { return frozen; }

    [[nodiscard]] Desc desc(size_t p) const
    {
        chassert(p < cell_bases.size());
        return {cell_bases.data()[p], cell_mask};
    }
    [[nodiscard]] const cell_type * const * cellBases() const { return cell_bases.data(); }
    [[nodiscard]] size_t cellBits() const { return cell_bits; }
    [[nodiscard]] size_t prefixOf(size_t p) const { return p << cell_bits; }
    [[nodiscard]] size_t partitionShift() const { return shift; }

    [[nodiscard]] bool isRobinHood() const { return partition_robin_hood; }

    [[nodiscard]] size_t getBufferSizeInBytes() const
    {
        if (frozen)
            return (numPartitions() << cell_bits) * sizeof(cell_type);
        size_t res = 0;
        for (const auto & map : maps)
            if (map)
                res += map->getBufferSizeInBytes();
        return res;
    }
    [[nodiscard]] size_t getBufferSizeInCells() const
    {
        chassert(frozen);
        return numPartitions() << cell_bits;
    }
    [[nodiscard]] size_t size() const
    {
        size_t res = 0;
        for (const auto & map : maps)
            if (map)
                res += map->size();
        return res;
    }

    template <typename Func>
    void forEachMapped(Func && func)
    {
        for (auto & map : maps)
            if (map)
                map->forEachMapped(func);
    }

private:
    static constexpr size_t max_partition_bits = 15;
    static constexpr HashTableNoState no_state{};

    [[nodiscard]] ALWAYS_INLINE size_t partitionOfHash(size_t hash_value) const { return static_cast<UInt32>(hash_value) >> shift; }

    /// A partition at the threshold grows before any insert, also of a duplicate or of the separately stored zero key.
    [[nodiscard]] ALWAYS_INLINE size_t growthForInsert(const Map & map) const
    {
        const size_t cells = map.getBufferSizeInCells();
        if (likely(map.size() - map.hasZero() < partitionGrowthThreshold(cells, partition_robin_hood)))
            return 0;
        checkCapacity(2 * cells);
        return 2 * cells;
    }

    void checkCapacity(size_t cells) const
    {
        if (!std::has_single_bit(cells) || cells < Map::grower_type::initial_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid hash join partition size of {} cells", cells);
        if (cells > (1uz << shift) || cells > std::numeric_limits<size_t>::max() / numPartitions() / sizeof(cell_type))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Hash join with {} partitions of {} cells is too large", numPartitions(), cells);
    }

    void setCommonCapacity(size_t cells)
    {
        cell_mask = cells - 1;
        cell_bits = std::countr_zero(cells);
    }

    size_t shift;
    bool robin_hood_allowed;
    bool partition_robin_hood = false;
    size_t cell_mask = Map::grower_type::initial_count - 1;
    size_t cell_bits = std::countr_zero(Map::grower_type::initial_count);
    [[no_unique_address]] JoinMapHashOf<Map> hasher;
    VectorWithMemoryTracking<std::unique_ptr<Map>> maps;
    /// Read through `data()`: the hardened `operator[]` would check the bounds on every lookup.
    VectorWithMemoryTracking<const cell_type *> cell_bases;
    bool frozen = false;
};

template <typename Single, typename Partitioned>
struct JoinMapForms
{
    using single_type = Single;
    using partitioned_type = Partitioned;
    using key_type = typename Single::key_type;
    using cell_type = typename Single::cell_type;

    std::unique_ptr<Single> single = std::make_unique<Single>();
    std::unique_ptr<Partitioned> partitioned;

    [[nodiscard]] bool isPartitioned() const { return partitioned != nullptr; }

    template <typename Self, typename F>
    ALWAYS_INLINE decltype(auto) visit(this Self && self, F && f)
    {
        if (self.partitioned)
            return std::forward<F>(f)(*self.partitioned);
        return std::forward<F>(f)(*self.single);
    }

    [[nodiscard]] size_t getBufferSizeInBytes() const
    {
        return visit([](const auto & form) { return form.getBufferSizeInBytes(); });
    }
    [[nodiscard]] size_t getBufferSizeInCells() const
    {
        return visit([](const auto & form) { return form.getBufferSizeInCells(); });
    }
    template <typename Func>
    void forEachMapped(Func && func)
    {
        visit([&](auto & form) { form.forEachMapped(func); });
    }
};

template <typename T>
constexpr bool is_join_partitioned_view = false;
template <typename Map>
constexpr bool is_join_partitioned_view<JoinPartitionedView<Map>> = true;

template <typename T>
constexpr bool is_join_map_forms = false;
template <typename Single, typename Partitioned>
constexpr bool is_join_map_forms<JoinMapForms<Single, Partitioned>> = true;

}
