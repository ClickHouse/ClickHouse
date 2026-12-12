#pragma once

#include <atomic>
#include <cstring>
#include <memory>
#include <utility>
#include <base/defines.h>
#include <Common/Allocator.h>


/** Experiment: the buckets of a `TwoLevelHashTable` can live in one shared memory area and grow together,
  * so that the area is large enough to be backed by transparent huge pages.
  * See `TwoLevelHashTable::growAllBuckets`.
  *
  * The area is allocated by `HugePageAllocator`. It is reference-counted by the buckets that have their buffers in it:
  * a bucket can be moved to another table, or it can grow on its own when somebody inserts into it directly
  * (the merge of two-level aggregation states does it). In the latter case the bucket moves to a private buffer
  * of the `Base` allocator.
  *
  * It is opt-in: only a table whose allocator is `TwoLevelHashTableBucketAllocator` has this code,
  * see `TwoLevelHashTableGroupedAllocator`. Such a table grows its buckets together by default.
  */
struct TwoLevelHashTableArena
{
    void * data = nullptr;
    size_t size = 0;
    std::atomic<size_t> refs = 0;
    /// The bytes given back with `HugePageAllocator::releasePart` by the buckets that left the arena.
    std::atomic<size_t> released = 0;
};

/// The allocator of a bucket of a `TwoLevelHashTable`. Without an arena it is the same as `Base`.
template <typename Base>
class TwoLevelHashTableBucketAllocator : private Base
{
    static_assert(allocatorInitialBytes<Base> == 0, "allocators with stack memory are not supported");

    TwoLevelHashTableArena * arena = nullptr;

    /// `buf` and `size` are the buffer of this bucket inside the arena.
    /// `give_back_part` is false when the other buckets of the arena are about to leave it as well.
    void release(void * buf, size_t size, bool give_back_part = true)
    {
        chassert(arena);

        /// Give the memory of this bucket back right away instead of keeping it until the last bucket leaves the arena:
        /// when the grouped growth stops, the buckets leave one by one as they grow, and the arena must not stay
        /// in memory along with all of their new buffers. Two buckets may both see that they are not the last one;
        /// then both release their parts, and that is fine, because the parts do not overlap.
        if (give_back_part && arena->refs.load(std::memory_order_relaxed) > 1)
            arena->released.fetch_add(HugePageAllocator::releasePart(arena->data, arena->size, buf, size), std::memory_order_relaxed);

        if (arena->refs.fetch_sub(1, std::memory_order_acq_rel) == 1)
        {
            HugePageAllocator::free(arena->data, arena->size, 0, arena->released.load(std::memory_order_relaxed));
            delete arena;
        }
        arena = nullptr;
    }

public:
    TwoLevelHashTableBucketAllocator() = default;
    TwoLevelHashTableBucketAllocator(const TwoLevelHashTableBucketAllocator &) = delete;
    TwoLevelHashTableBucketAllocator & operator=(const TwoLevelHashTableBucketAllocator &) = delete;

    TwoLevelHashTableBucketAllocator(TwoLevelHashTableBucketAllocator && rhs) noexcept
        : arena(std::exchange(rhs.arena, nullptr))
    {
    }

    /// `HashTable` frees its buffer before it takes the buffer of `rhs`, so there is no arena to release here.
    TwoLevelHashTableBucketAllocator & operator=(TwoLevelHashTableBucketAllocator && rhs) noexcept
    {
        chassert(!arena);
        arena = std::exchange(rhs.arena, nullptr);
        return *this;
    }

    ~TwoLevelHashTableBucketAllocator()
    {
        chassert(!arena);
    }

    void * alloc(size_t size, size_t alignment = 0)
    {
        chassert(!arena);
        return Base::alloc(size, alignment);
    }

    void free(void * buf, size_t size, size_t alignment = 0)
    {
        if (arena)
            release(buf, size);
        else
            Base::free(buf, size, alignment);
    }

    /// The same as `free`, but for the case when all buckets of the table leave their arenas at once
    /// (`TwoLevelHashTable::growAllBuckets`): the arena will be unmapped as a whole right after that,
    /// so giving back the part of each bucket separately with `madvise` is only a waste of time.
    void freeLeavingArenaTogether(void * buf, size_t size, size_t alignment = 0)
    {
        if (arena)
            release(buf, size, /*give_back_part=*/ false);
        else
            Base::free(buf, size, alignment);
    }

    /// A bucket that grows on its own leaves the arena.
    void * realloc(void * buf, size_t old_size, size_t new_size, size_t alignment = 0)
    {
        if (!arena)
            return Base::realloc(buf, old_size, new_size, alignment);

        void * new_buf = Base::alloc(new_size, alignment);
        memcpy(new_buf, buf, std::min(old_size, new_size));
        release(buf, old_size);
        return new_buf;
    }

    [[nodiscard]] bool inArena() const { return arena != nullptr; }

    /// The memory is zero-filled. Every bucket that is placed into the arena takes one reference with `adoptArena`.
    static TwoLevelHashTableArena * createArena(size_t size)
    {
        auto arena = std::make_unique<TwoLevelHashTableArena>();
        arena->data = HugePageAllocator::alloc(size);
        arena->size = size;
        return arena.release();
    }

    /// For the case when no bucket has adopted the arena.
    static void destroyArena(TwoLevelHashTableArena * arena_)
    {
        chassert(arena_->refs == 0);
        HugePageAllocator::free(arena_->data, arena_->size);
        delete arena_;
    }

    void adoptArena(TwoLevelHashTableArena * arena_)
    {
        chassert(!arena);
        arena_->refs.fetch_add(1, std::memory_order_relaxed);
        arena = arena_;
    }
};

/// The threshold of the memory usage of the query above which the current thread spills its hash tables to disk
/// (`max_bytes_before_external_group_by` of `Aggregator`), or 0 if there is none. It is set for the scope in which
/// the thread inserts into its tables, see `TwoLevelHashTable::growAllBuckets`.
class TwoLevelHashTableGroupedGrowthMemoryThreshold
{
    static inline thread_local size_t current = 0;
    size_t previous;

public:
    explicit TwoLevelHashTableGroupedGrowthMemoryThreshold(size_t threshold)
        : previous(std::exchange(current, threshold))
    {
    }

    ~TwoLevelHashTableGroupedGrowthMemoryThreshold() { current = previous; }

    TwoLevelHashTableGroupedGrowthMemoryThreshold(const TwoLevelHashTableGroupedGrowthMemoryThreshold &) = delete;
    TwoLevelHashTableGroupedGrowthMemoryThreshold & operator=(const TwoLevelHashTableGroupedGrowthMemoryThreshold &) = delete;

    static size_t get() { return current; }
};

template <typename T>
constexpr bool is_two_level_hash_table_bucket_allocator = false;

template <typename Base>
constexpr bool is_two_level_hash_table_bucket_allocator<TwoLevelHashTableBucketAllocator<Base>> = true;
