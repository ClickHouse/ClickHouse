#pragma once

#include <cstring>

#ifdef NDEBUG
    #define ALLOCATOR_ASLR 0
#else
    #define ALLOCATOR_ASLR 1
#endif

#if !defined(OS_DARWIN) && !defined(OS_FREEBSD)
#include <malloc.h>
#endif

#include <Core/Defines.h>
#include <Common/Allocator_fwd.h>
#include <cstdlib>


extern const size_t POPULATE_THRESHOLD;

static constexpr size_t MALLOC_MIN_ALIGNMENT = alignof(std::max_align_t);

/// The number of bytes that `HugePageAllocator` currently holds in anonymous mappings created directly with `mmap`,
/// bypassing jemalloc. They are not included in the jemalloc statistics, so `MemoryWorker` adds them to its measurements.
size_t getAllocatorDirectlyMappedBytes();

/// The allocators refuse anything of this size or larger: such an allocation can never succeed,
/// and a size that large is a sign of an overflow in the computation of the size.
static constexpr size_t MAX_ALLOCATION_SIZE = 0x8000000000000000ULL;

/** Previously there was a code which tried to use manual mmap and mremap (clickhouse_mremap.h) for large allocations/reallocations (64MB+).
  * Most modern allocators (including jemalloc) don't use mremap, so the idea was to take advantage from mremap system call for large reallocs.
  * Actually jemalloc had support for mremap, but it was intentionally removed from codebase https://github.com/jemalloc/jemalloc/commit/e2deab7a751c8080c2b2cdcfd7b11887332be1bb.
  * Our performance tests also shows that without manual mmap/mremap/munmap clickhouse is overall faster for about 1-2% and up to 5-7x for some types of queries.
  * That is why we don't do manual mmap/mremap/munmap here and completely rely on jemalloc for allocations of any size.
  *
  * Responsible for allocating / freeing memory. Used, for example, in PODArray, Arena.
  * Also used in hash tables.
  * The interface is different from std::allocator
  * - the presence of the method realloc, which for large chunks of memory uses mremap;
  * - passing the size into the `free` method;
  * - by the presence of the `alignment` argument;
  * - the possibility of zeroing memory (used in hash tables);
  *
  * Functions __real_malloc and __real_free are used to call the MemoryTracker explicitly, so
  * it works even with sanitizers which has its own mechanism for intercepting malloc and free.
  */
/// The part of `Allocator` that does not depend on its parameters.
struct AllocatorCommon
{
    /// Frees a memory range and reports it to the memory tracker.
    /// All instances of `Allocator` do it the same way, so this code is not in the class template:
    /// there is one copy of it, and the callers of `Allocator::free` call it directly.
    static void free(void * buf, size_t size);
};

template <bool clear_memory_, bool populate>
class Allocator
{
public:
    /// Allocate memory range.
    void * alloc(size_t size, size_t alignment = 0);

    /// Free memory range.
    void free(void * buf, size_t size, size_t /* alignment */ = 0)
    {
        AllocatorCommon::free(buf, size);
    }

    /** Enlarge memory range.
      * Data from old range is moved to the beginning of new range.
      * Address of memory range could change.
      */
    void * realloc(void * buf, size_t old_size, size_t new_size, size_t alignment = 0);

protected:
    static constexpr size_t getStackThreshold()
    {
        return 0;
    }

    static constexpr bool clear_memory = clear_memory_;

private:
};


/** Allocates zero-filled memory areas that are accessed at random and are worth backing by transparent huge pages,
  * such as the shared memory area of the buckets of a two-level hash table (see `TwoLevelHashTableBucketAllocator`).
  *
  * With 4 KiB pages almost every probe of a hash table that is much larger than the TLB reach also misses the TLB
  * and needs a page walk. On distributions that ship with `transparent_hugepage/enabled = madvise`, the memory gets
  * transparent huge pages only if we ask for them. So an area of at least one huge page is mapped directly with `mmap`,
  * aligned to the huge page size, and advised with `MADV_HUGEPAGE` before it is populated.
  *
  * This is an exception from the rule above: every such area is a fresh mapping instead of memory reused by jemalloc,
  * and that is slow for workloads that create and drop many large buffers. So `Allocator` does not do it,
  * and this allocator is meant only for the few large areas whose random access pattern pays for it.
  *
  * Smaller areas, and all areas when transparent huge pages are not available, are allocated by `Allocator<true, true>`.
  */
class HugePageAllocator
{
public:
    static void * alloc(size_t size, size_t alignment = 0);

    /// `released` is the sum of the results of `releasePart` for this area.
    static void free(void * buf, size_t size, size_t alignment = 0, size_t released = 0);

    /// Gives the memory of the whole pages inside the part `[part, part + part_size)` of the area `[area, area + area_size)`
    /// back to the operating system and stops tracking it, while the rest of the area stays in use.
    /// The part must not be accessed after that. Returns the number of released bytes, to be passed to `free`.
    /// Returns 0 and does nothing for an area that is not mapped directly.
    static size_t releasePart(void * area, size_t area_size, void * part, size_t part_size);

    /// The size of a transparent huge page, or 0 if this allocator does not map anything directly on this system.
    static size_t hugePageSize();
};


/** Allocator with optimization to place small memory ranges in automatic memory.
  */
template <typename Base, size_t _initial_bytes, size_t Alignment>
class AllocatorWithStackMemory : private Base /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - stack_memory is cleared in alloc() when needed
{
private:
    alignas(Alignment) char stack_memory[_initial_bytes];

public:
    static constexpr size_t initial_bytes = _initial_bytes;

    /// Do not use boost::noncopyable to avoid the warning about direct base
    /// being inaccessible due to ambiguity, when derived classes are also
    /// noncopiable (-Winaccessible-base).
    AllocatorWithStackMemory(const AllocatorWithStackMemory&) = delete;
    AllocatorWithStackMemory & operator = (const AllocatorWithStackMemory&) = delete;
    AllocatorWithStackMemory() = default;
    ~AllocatorWithStackMemory() = default;

    void * alloc(size_t size)
    {
        if (size <= initial_bytes)
        {
            if constexpr (Base::clear_memory)
                memset(stack_memory, 0, initial_bytes);
            return stack_memory;
        }

        return Base::alloc(size, Alignment);
    }

    void free(void * buf, size_t size, size_t alignment = 0)
    {
        if (size > initial_bytes)
            Base::free(buf, size, alignment);
    }

    void * realloc(void * buf, size_t old_size, size_t new_size)
    {
        if (new_size <= initial_bytes)
        {
            /// Was in stack_memory, will remain there.
            if (old_size <= initial_bytes)
                return buf;

            /// Was on the heap, will move to stack_memory: `free` would not free the heap memory for this size.
            memcpy(stack_memory, buf, new_size);
            Base::free(buf, old_size, Alignment);
            return stack_memory;
        }

        /// Already was big enough to not fit in stack_memory.
        if (old_size > initial_bytes)
            return Base::realloc(buf, old_size, new_size, Alignment);

        /// Was in stack memory, but now will not fit there.
        void * new_buf = Base::alloc(new_size, Alignment);
        memcpy(new_buf, buf, old_size);
        return new_buf;
    }

protected:
    static constexpr size_t getStackThreshold()
    {
        return initial_bytes;
    }
};

// A constant that gives the number of initially available bytes in
// the allocator. Used to check that this number is in sync with the
// initial size of array or hash table that uses the allocator.
template<typename TAllocator>
constexpr size_t allocatorInitialBytes = 0;

template<typename Base, size_t initial_bytes, size_t Alignment>
constexpr size_t allocatorInitialBytes<AllocatorWithStackMemory<
    Base, initial_bytes, Alignment>> = initial_bytes;

/// Prevent implicit template instantiation of Allocator

extern template class Allocator<false, false>;
extern template class Allocator<true, false>;
extern template class Allocator<false, true>;
extern template class Allocator<true, true>;
