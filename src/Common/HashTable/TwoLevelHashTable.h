#pragma once

#include <optional>
#include <tuple>
#include <type_traits>
#include <vector>
#include <base/defines.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/TwoLevelHashTableBucketAllocator.h>
#include <Common/MemoryTrackerUtils.h>
#include <base/arithmeticOverflow.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
}
}

/** Two-level hash table.
  * Represents 256 (or 1ULL << BITS_FOR_BUCKET) small hash tables (buckets of the first level).
  * To determine which one to use, one of the bytes of the hash function is taken.
  *
  * Usually works a little slower than a simple hash table.
  * However, it has advantages in some cases:
  * - if you need to merge two hash tables together, then you can easily parallelize it by buckets;
  * - delay during resizes is amortized, since the small hash tables will be resized separately;
  * - in theory, resizes are cache-local in a larger range of sizes.
  *
  * With `BITS_FOR_BUCKET = 0` there is a single bucket: routing folds to a constant.
  * Lookups and inserts compile down to what the single-level table does.
  *
  * Buckets share no state.
  * Threads may fill different buckets at the same time when every bucket is written under its own lock.
  *
  * Experiment: a table opts in to the grouped growth by using `TwoLevelHashTableGroupedAllocator` as its allocator
  * (the two-level maps of `Aggregator` do it). The default allocator leaves the buckets and their code as they were.
  * The buckets of a table that opted in are placed in one memory area and grow together, see `growAllBuckets`.
  * Then the area is backed by transparent huge pages (see `HugePageAllocator`), but the resizes are not amortized
  * anymore, and an insert through the table (`emplace`, `insert`, `operator[]`) can move every bucket.
  * So nobody may touch such a table while another thread inserts through it. Threads may still fill different buckets
  * at the same time by writing to `impls[bucket]` directly (the merge of aggregation states does it): a bucket
  * that grows this way moves to a private buffer. A table whose buckets are filled by several threads through
  * the table itself must not opt in, or it must call `disableGroupedGrowth` first.
  */

/// The allocator of a two-level hash table whose buckets can grow together.
using TwoLevelHashTableGroupedAllocator = TwoLevelHashTableBucketAllocator<HashTableAllocator>;

/// The buckets grow by 4 times while they are small, and switch to the Robin Hood mode when they become large,
/// see `HashTableGrowerWithPrecalculationAndRobinHood`.
template <size_t initial_size_degree = 8, size_t robin_hood_size_degree = 16>
using TwoLevelHashTableGrower = HashTableGrowerWithPrecalculationAndRobinHood<initial_size_degree, 15, robin_hood_size_degree>;

constexpr size_t DEFAULT_BITS_FOR_BUCKET = 8;

template
<
    typename Key,
    typename Cell,
    typename Hash,
    typename Grower,
    typename Allocator,
    typename ImplTable = HashTable<Key, Cell, Hash, Grower, Allocator>,
    size_t BITS_FOR_BUCKET = DEFAULT_BITS_FOR_BUCKET
>
class TwoLevelHashTable :
    private boost::noncopyable,
    protected Hash            /// empty base optimization
{
    static_assert(BITS_FOR_BUCKET < 32, "the bucket is taken from the low 32 bits of the hash");

protected:
    friend class const_iterator;
    friend class iterator;

    using HashValue = size_t;
    using Self = TwoLevelHashTable;
public:
    using Impl = ImplTable;

    static constexpr UInt32 NUM_BUCKETS = 1ULL << BITS_FOR_BUCKET;
    static constexpr UInt32 MAX_BUCKET = NUM_BUCKETS - 1;

    [[nodiscard]] size_t hash(const Key & x) const { return Hash::operator()(x); }

    /// NOTE Bad for hash tables with more than 2^32 cells.
    static size_t getBucketFromHash(size_t hash_value) { return (hash_value >> (32 - BITS_FOR_BUCKET)) & MAX_BUCKET; }

protected:
    typename Impl::iterator beginOfNextNonEmptyBucket(size_t & bucket)
    {
        while (bucket != NUM_BUCKETS && impls[bucket].empty())
            ++bucket;

        if (bucket != NUM_BUCKETS)
            return impls[bucket].begin();

        --bucket;
        return impls[MAX_BUCKET].end();
    }

    typename Impl::const_iterator beginOfNextNonEmptyBucket(size_t & bucket) const
    {
        while (bucket != NUM_BUCKETS && impls[bucket].empty())
            ++bucket;

        if (bucket != NUM_BUCKETS)
            return impls[bucket].begin();

        --bucket;
        return impls[MAX_BUCKET].end();
    }

public:
    using key_type = typename Impl::key_type;
    using mapped_type = typename Impl::mapped_type;
    using value_type = typename Impl::value_type;
    using cell_type = typename Impl::cell_type;

    using LookupResult = typename Impl::LookupResult;
    using ConstLookupResult = typename Impl::ConstLookupResult;

    Impl impls[NUM_BUCKETS];

    /// When the buckets may switch to the Robin Hood mode. Call it before inserting.
    /// The buckets share the `budget`, so threads that fill different buckets can ask it at the same time.
    void setRobinHoodMode(RobinHoodMode mode, HashTableGrowthBudget * budget)
    requires GrowerWithRobinHood<Grower>
    {
        for (auto & impl : impls)
            impl.grower.setRobinHoodMode(mode, budget);
    }

    /// `bucket_cells_prefix[b]` is the number of cells in the buckets before `b`. See `computeBucketPrefix`.
    std::vector<size_t> bucket_cells_prefix;

    /// Align each bucket's lookup data so it fits in one cache line.
    struct alignas(32) BucketCells
    {
        const Cell * cells;
        const Cell * cells_end;
        size_t mask; /// home cell is `cells[hash & mask]`
        size_t prefix; /// `bucket_cells_prefix` of the bucket
    };

    DB::VectorWithMemoryTracking<BucketCells> bucket_cells;

protected:
    using BucketAllocator = typename Impl::allocator_type;
    using BucketGrower = typename Impl::grower_type;
    static constexpr bool supports_grouped_growth = NUM_BUCKETS > 1 && is_two_level_hash_table_bucket_allocator<BucketAllocator>;

    /// Whether the buckets grow together, see `growAllBuckets`.
    bool grouped_growth = supports_grouped_growth;

    bool isBucketInArena(size_t bucket) { return impls[bucket].getAllocator().inArena(); }

    /// Whether one more element in `bucket` would make it grow.
    [[nodiscard]] bool ALWAYS_INLINE isBucketAtFillLimit(size_t bucket) const { return impls[bucket].grower.overflow(impls[bucket].m_size + 1); }

    /// Called before an insert into `bucket`. Grows all buckets at once if the table as a whole is full,
    /// so that `bucket` does not grow on its own, see `growAllBuckets`.
    void ALWAYS_INLINE prepareInsertIntoBucket(size_t bucket)
    {
        if constexpr (supports_grouped_growth)
        {
            if (grouped_growth && unlikely(isBucketAtFillLimit(bucket)))
                std::ignore = growAllBuckets(bucket);
        }
    }

    /// Move every bucket into one new memory area with the same size of every bucket, large enough for
    /// one more element in `bucket` (or `NUM_BUCKETS` if it is called not for an insert).
    /// The memory area is allocated at once, so it is large enough for huge pages, see `HugePageAllocator`.
    ///
    /// The new area holds all buckets at once and is allocated before the old buffers are released,
    /// while independent growth needs memory only for the one bucket that grows. So if the area does not fit
    /// comfortably into the memory limits, the grouped growth is disabled, the buckets are left as they are,
    /// and the table continues as a table with independent buckets: they leave the shared area one by one as they grow,
    /// and each gives its part of the area back (see `TwoLevelHashTableBucketAllocator`). Otherwise a query that worked under
    /// a memory limit (for example, with external aggregation that spills at a smaller threshold) could fail
    /// with `MEMORY_LIMIT_EXCEEDED`. It is the same for the room below the threshold of external aggregation, which
    /// `Aggregator` sets with `TwoLevelHashTableGroupedGrowthMemoryThreshold`: otherwise a table that stays in memory
    /// with independent growth would be spilled. The grouped growth is also disabled without transparent huge pages.
    ///
    /// For an insert, the buckets grow together only when the table as a whole is at its fill limit: when the average
    /// number of elements in a bucket reaches the fill limit of `bucket`. Before that, `bucket` grows on its own
    /// (and leaves the shared area), as with independent growth. The number of elements in the buckets varies, and when
    /// it is a bit below the fill limit on average, a few buckets reach it first. Growing all buckets for them would
    /// multiply the memory of the whole table (by 4 times while the buckets are small), while independent growth
    /// grows only these few buckets. That is enough to cross the threshold of external aggregation
    /// (`max_bytes_before_external_group_by`) and to spill a table that otherwise stays in memory.
    /// Returns whether the buckets were moved.
    [[nodiscard]] NO_INLINE bool growAllBuckets(size_t bucket, std::optional<BucketGrower> min_grower = {})
    {
        if (bucket < NUM_BUCKETS && !min_grower)
        {
            size_t total_size = 1;
            for (size_t i = 0; i < NUM_BUCKETS; ++i)
                total_size += impls[i].m_size;
            if (!impls[bucket].grower.overflow((total_size + NUM_BUCKETS - 1) / NUM_BUCKETS))
                return false;
        }

        BucketGrower new_grower = min_grower ? *min_grower : impls[bucket < NUM_BUCKETS ? bucket : 0].grower;
        if (!min_grower)
            new_grower.increaseSize();

        auto fits = [&]
        {
            for (size_t i = 0; i < NUM_BUCKETS; ++i)
                if (new_grower.bufSize() < impls[i].grower.bufSize() || new_grower.overflow(impls[i].m_size + (i == bucket)))
                    return false;
            return true;
        };
        while (!fits())
            new_grower.increaseSize();

        const size_t cells_per_bucket = new_grower.bufSize();
        const size_t bytes_per_bucket = Impl::allocCheckOverflow(cells_per_bucket);
        size_t total_bytes = 0;
        if (common::mulOverflow(bytes_per_bucket, static_cast<size_t>(NUM_BUCKETS), total_bytes))
            throw DB::Exception(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Integer overflow trying to allocate memory for TwoLevelHashTable");

        /// Leave at least half of the remaining memory for everything else, including the old buffers.
        /// The same for the room below the threshold of external aggregation: the buckets that grow together take
        /// more memory than the buckets that grow on their own, and crossing the threshold spills the table.
        /// Without transparent huge pages the shared area brings nothing, see `HugePageAllocator`.
        auto exceeds_half_of = [&](Int64 room) { return total_bytes > static_cast<size_t>(std::max<Int64>(room, 0)) / 2; };
        const size_t spill_threshold = TwoLevelHashTableGroupedGrowthMemoryThreshold::get();
        if (HugePageAllocator::hugePageSize() == 0
            || exceeds_half_of(CurrentMemoryTracker::getHeadroom())
            || (spill_threshold && exceeds_half_of(static_cast<Int64>(spill_threshold) - getCurrentQueryMemoryUsage())))
        {
            grouped_growth = false;
            return false;
        }

        TwoLevelHashTableArena * arena = BucketAllocator::createArena(total_bytes);
        Cell * arena_cells = reinterpret_cast<Cell *>(arena->data);

        /// Nothing below throws.
        for (size_t i = 0; i < NUM_BUCKETS; ++i)
        {
            Impl & impl = impls[i];
            Cell * old_buf = impl.buf;
            /// A bucket that gave its buffer away (`clearAndShrink`, a move) is not expected in a table that is inserted into.
            chassert(old_buf);
            const size_t old_cells = impl.grower.bufSize();
            const size_t old_bytes = impl.getBufferSizeInBytes();

            impl.buf = arena_cells + i * cells_per_bucket;
            impl.grower = new_grower;
            impl.m_size = impl.hasZero() ? 1 : 0;

            for (size_t j = 0; j < old_cells; ++j)
                if (!old_buf[j].isZero(impl))
                    impl.insertUniqueNonZero(&old_buf[j], old_buf[j].getHash(impl));

            /// `fits` guarantees that the bucket did not grow on its own while it was being moved.
            chassert(impl.buf == arena_cells + i * cells_per_bucket);

            /// The old buffer is either private or the bucket's share of the previous arena. Every bucket leaves
            /// the previous arena in this loop, so it is unmapped as a whole after the last one, without releasing
            /// the share of each bucket separately. (If some buckets of that arena were moved to another table,
            /// the arena stays until they leave it, and it is still accounted for in the memory tracker.)
            impl.getAllocator().freeLeavingArenaTogether(old_buf, old_bytes);
            impl.getAllocator().adoptArena(arena);
        }
        return true;
    }

public:
    /// Lets the buckets grow on their own, as in a table with the default allocator. Must be called before
    /// threads start to fill different buckets of a table with `TwoLevelHashTableGroupedAllocator` at the same time
    /// through the table itself (not through `impls[bucket]`): `growAllBuckets` moves every bucket,
    /// including the ones that other threads are writing.
    void disableGroupedGrowth() { grouped_growth = false; }

    TwoLevelHashTable() = default;

    explicit TwoLevelHashTable(size_t size_hint)
    {
        if constexpr (supports_grouped_growth)
        {
            if (grouped_growth)
            {
                BucketGrower grower = impls[0].grower;
                grower.set(size_hint / NUM_BUCKETS);
                if (grower.bufSize() <= impls[0].grower.bufSize() || growAllBuckets(NUM_BUCKETS, grower))
                    return;
            }
        }

        for (auto & impl : impls)
            impl.reserve(size_hint / NUM_BUCKETS);
    }

    /// Copy the data from another (normal) hash table. It should have the same hash function.
    /// The constraint keeps an integer size hint from choosing this overload over the one above.
    template <typename Source>
    requires(!std::is_arithmetic_v<Source>)
    explicit TwoLevelHashTable(const Source & src)
    {
        typename Source::const_iterator it = src.begin();

        /// It is assumed that the zero key (stored separately) is first in iteration order.
        if (it != src.end() && it.getPtr()->isZero(src))
        {
            insert(it->getValue());
            ++it;
        }

        for (; it != src.end(); ++it)
        {
            const Cell * cell = it.getPtr();
            size_t hash_value = cell->getHash(src);
            size_t buck = getBucketFromHash(hash_value);
            prepareInsertIntoBucket(buck);
            impls[buck].insertUniqueNonZero(cell, hash_value);
        }
    }


    class iterator /// NOLINT
    {
        Self * container{};
        size_t bucket{};
        typename Impl::iterator current_it{};

        friend class TwoLevelHashTable;

        iterator(Self * container_, size_t bucket_, typename Impl::iterator current_it_)
            : container(container_), bucket(bucket_), current_it(current_it_) {}

    public:
        iterator() = default;

        bool operator== (const iterator & rhs) const { return bucket == rhs.bucket && current_it == rhs.current_it; }
        bool operator!= (const iterator & rhs) const { return !(*this == rhs); }

        iterator & operator++()
        {
            ++current_it;
            if (current_it == container->impls[bucket].end())
            {
                ++bucket;
                current_it = container->beginOfNextNonEmptyBucket(bucket);
            }

            return *this;
        }

        Cell & operator* () const { return *current_it; }
        Cell * operator->() const { return current_it.getPtr(); }

        [[nodiscard]] Cell * getPtr() const { return current_it.getPtr(); }
        [[nodiscard]] size_t getHash() const { return current_it.getHash(); }
        [[nodiscard]] size_t getBucket() const { return bucket; }
    };


    class const_iterator /// NOLINT
    {
        const Self * container{};
        size_t bucket{};
        typename Impl::const_iterator current_it{};

        friend class TwoLevelHashTable;

        const_iterator(const Self * container_, size_t bucket_, typename Impl::const_iterator current_it_)
            : container(container_), bucket(bucket_), current_it(current_it_)
        {
        }

    public:
        const_iterator() = default;
        const_iterator(const iterator & rhs) : container(rhs.container), bucket(rhs.bucket), current_it(rhs.current_it) {} /// NOLINT

        bool operator== (const const_iterator & rhs) const { return bucket == rhs.bucket && current_it == rhs.current_it; }
        bool operator!= (const const_iterator & rhs) const { return !(*this == rhs); }

        const_iterator & operator++()
        {
            ++current_it;
            if (current_it == container->impls[bucket].end())
            {
                ++bucket;
                current_it = container->beginOfNextNonEmptyBucket(bucket);
            }

            return *this;
        }

        const Cell & operator* () const { return *current_it; }
        const Cell * operator->() const { return current_it.getPtr(); }

        [[nodiscard]] const Cell * getPtr() const { return current_it.getPtr(); }
        [[nodiscard]] size_t getHash() const { return current_it.getHash(); }
        [[nodiscard]] size_t getBucket() const { return bucket; }
    };


    [[nodiscard]] const_iterator begin() const
    {
        size_t buck = 0;
        typename Impl::const_iterator impl_it = beginOfNextNonEmptyBucket(buck);
        return { this, buck, impl_it };
    }

    iterator begin()
    {
        size_t buck = 0;
        typename Impl::iterator impl_it = beginOfNextNonEmptyBucket(buck);
        return { this, buck, impl_it };
    }

    [[nodiscard]] const_iterator end() const         { return { this, MAX_BUCKET, impls[MAX_BUCKET].end() }; }
    iterator end()                     { return { this, MAX_BUCKET, impls[MAX_BUCKET].end() }; }

    [[nodiscard]] const_iterator iteratorAt(size_t bucket) const
    {
        if (bucket >= NUM_BUCKETS)
            return end();
        auto impl_it = beginOfNextNonEmptyBucket(bucket);
        return { this, bucket, impl_it };
    }

    iterator iteratorAt(size_t bucket)
    {
        if (bucket >= NUM_BUCKETS)
            return end();
        auto impl_it = beginOfNextNonEmptyBucket(bucket);
        return { this, bucket, impl_it };
    }


    /// Insert a value. In the case of any more complex values, it is better to use the `emplace` function.
    std::pair<LookupResult, bool> ALWAYS_INLINE insert(const value_type & x)
    {
        size_t hash_value = hash(Cell::getKey(x));

        std::pair<LookupResult, bool> res;
        emplace(Cell::getKey(x), res.first, res.second, hash_value);

        if (res.second)
            res.first->setMapped(x);

        return res;
    }

    std::pair<LookupResult, bool> ALWAYS_INLINE insert(const Cell & cell)
    {
        auto hash_value = cell.getHash(*this);

        std::pair<LookupResult, bool> res;
        emplace(cell.getKey(), res.first, res.second, hash_value);

        if (res.second)
            res.first->setMapped(cell.getValue());

        return res;
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE prefetch(KeyHolder && key_holder) const
    {
        const auto & key = keyHolderGetKey(key_holder);
        const auto key_hash = hash(key);
        prefetchByHash(key_hash);
        /// Release any temporary key memory held by the holder (e.g. `SerializedKeyHolder` rolls back the Arena allocation).
        keyHolderDiscardKey(key_holder);
    }

    void ALWAYS_INLINE prefetchByHash(size_t key_hash) const
    {
        const auto bucket = getBucketFromHash(key_hash);
        impls[bucket].prefetchByHash(key_hash);
    }

    [[nodiscard]] bool ALWAYS_INLINE isEmptyCell(size_t key_hash) const
    {
        const auto bucket = getBucketFromHash(key_hash);
        return impls[bucket].isEmptyCell(key_hash);
    }

    /** Insert the key,
      * return an iterator to a position that can be used for `placement new` of value,
      * as well as the flag - whether a new key was inserted.
      *
      * You have to make `placement new` values if you inserted a new key,
      * since when destroying a hash table, the destructor will be invoked for it!
      *
      * Example usage:
      *
      * Map::iterator it;
      * bool inserted;
      * map.emplace(key, it, inserted);
      * if (inserted)
      *     new(&it->second) Mapped(value);
      */
    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted)
    {
        size_t hash_value = hash(keyHolderGetKey(key_holder));
        emplace(key_holder, it, inserted, hash_value);
    }


    /// Same, but with a precalculated values of hash function.
    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it,
                                  bool & inserted, size_t hash_value)
    {
        size_t buck = getBucketFromHash(hash_value);
        if constexpr (supports_grouped_growth)
        {
            if (grouped_growth && unlikely(isBucketAtFillLimit(buck)))
            {
                /// Grow all buckets only for a new key: an existing key does not need more space.
                if (auto existing = impls[buck].find(keyHolderGetKey(key_holder), hash_value))
                {
                    keyHolderDiscardKey(key_holder);
                    it = existing;
                    inserted = false;
                    return;
                }
                std::ignore = growAllBuckets(buck);
            }
        }
        impls[buck].emplace(key_holder, it, inserted, hash_value);
    }

    LookupResult ALWAYS_INLINE find(Key x, size_t hash_value)
    {
        size_t buck = getBucketFromHash(hash_value);
        return impls[buck].find(x, hash_value);
    }

    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(Key x, size_t hash_value) const
    {
        return const_cast<std::decay_t<decltype(*this)> *>(this)->find(x, hash_value);
    }

    LookupResult ALWAYS_INLINE find(Key x) { return find(x, hash(x)); }

    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(Key x) const { return find(x, hash(x)); }

    bool ALWAYS_INLINE erase(Key x, size_t hash_value)
    {
        size_t buck = getBucketFromHash(hash_value);
        return impls[buck].erase(x, hash_value);
    }

    bool ALWAYS_INLINE erase(Key x) { return erase(x, hash(x)); }


    void write(DB::WriteBuffer & wb) const
    {
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
            impls[i].write(wb);
    }

    void writeText(DB::WriteBuffer & wb) const
    {
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
        {
            if (i != 0)
                DB::writeChar(',', wb);
            impls[i].writeText(wb);
        }
    }

    void read(DB::ReadBuffer & rb)
    {
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
            impls[i].read(rb);
    }

    void readText(DB::ReadBuffer & rb)
    {
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
        {
            if (i != 0)
                DB::assertChar(',', rb);
            impls[i].readText(rb);
        }
    }


    [[nodiscard]] size_t size() const
    {
        size_t res = 0;
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
            res += impls[i].size();

        return res;
    }

    /// Walk the mapped values of every bucket. `TwoLevelHashMapTable` shadows this with its own; defined
    /// here so that a two-level table over set buckets - which have no mapped values, so this visits
    /// nothing - also satisfies generic code that iterates mapped values.
    template <typename Func>
    void ALWAYS_INLINE forEachMapped(Func && func)
    {
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
            impls[i].forEachMapped(func);
    }

    [[nodiscard]] bool empty() const
    {
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
            if (!impls[i].empty())
                return false;

        return true;
    }

    [[nodiscard]] size_t getBufferSizeInBytes() const
    {
        size_t res = 0;
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
            res += impls[i].getBufferSizeInBytes();

        return res;
    }

    [[nodiscard]] size_t getBufferSizeInCells() const
    {
        size_t res = 0;
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
            res += impls[i].getBufferSizeInCells();
        return res;
    }

    /// Call after the last insert, before any thread reads `bucket_cells_prefix` or `bucket_cells`.
    void computeBucketPrefix()
    {
        bucket_cells_prefix.assign(NUM_BUCKETS, 0);
        bucket_cells.resize(NUM_BUCKETS);
        size_t run = 0;
        for (UInt32 i = 0; i < NUM_BUCKETS; ++i)
        {
            const size_t cells = impls[i].getBufferSizeInCells();
            bucket_cells_prefix[i] = run;
            bucket_cells[i] = {.cells = impls[i].buf, .cells_end = impls[i].buf + cells, .mask = cells - 1, .prefix = run};
            run += cells;
        }
    }

    [[nodiscard]] bool isRobinHood(size_t bucket) const { return impls[bucket].isRobinHood(); }

    /// Number of the cell over all buckets. The zero cell gets 0. Any other cell gets its position in the
    /// concatenated bucket buffers plus one. So the number fits an array of `getBufferSizeInCells() + 1`.
    size_t offsetInternal(ConstLookupResult ptr) const
    {
        if constexpr (NUM_BUCKETS == 1)
            return impls[0].offsetInternal(ptr);

        const size_t buck = getBucketFromHash(ptr->getHash(*this));
        if (ptr->isZero(impls[buck]))
            return 0;

        chassert(!bucket_cells_prefix.empty(), "computeBucketPrefix must run before an offset is read");
        return bucket_cells_prefix[buck] + (ptr - impls[buck].buf) + 1;
    }
};
