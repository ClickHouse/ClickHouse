#include <gtest/gtest.h>

#include <Common/Arena.h>
#include <Common/Exception.h>

#include <atomic>
#include <cstring>
#include <limits>
#include <numeric>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#if defined(ADDRESS_SANITIZER)
#    include <sanitizer/asan_interface.h>
#endif

namespace DB::ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
}

/// The size of an allocation can come from the data, and the arena adds the alignment, the padding
/// and the rounding on top of it before allocating a chunk. These additions would wrap around for a
/// size close to the maximum, and the chunk would be allocated smaller than the requested size.
TEST(Arena, TooLargeAllocationIsRejected)
{
    DB::Arena arena;

    auto expect_rejected = [](auto && allocate)
    {
        try
        {
            allocate();
            FAIL() << "The allocation was expected to be rejected";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY);
        }
    };

    static constexpr size_t max_size = std::numeric_limits<size_t>::max();

    expect_rejected([&]{ arena.alloc(max_size); });
    expect_rejected([&]{ arena.alloc(max_size - 1024); });
    expect_rejected([&]{ arena.alignedAlloc(max_size - 1024, 64); });

    /// A size that the allocator refuses outright is reported as a data error rather than as the
    /// logical error the allocator would report.
    expect_rejected([&]{ arena.alignedAlloc(MAX_ALLOCATION_SIZE, 8); });

    /// Ordinary allocations are not affected.
    EXPECT_NE(arena.alloc(1024), nullptr);
    EXPECT_NE(arena.alignedAlloc(1024, 64), nullptr);
}

TEST(Arena, GrowthEstimationBoundsAllocations)
{
    std::vector<std::vector<size_t>> sequences{
        {}, {0}, {0, 0, 0}, {0, 1, 0, 64}, {3000, 3000, 3000},
        {4000, 4000}, {5000, 3000}, {1, 4033, 4097}, {4096, 8192, 16384},
        {50000, 40000, 65536, 1}, {200000, 1000, 200000}};
    /// A fixed seed keeps the allocation sequences reproducible.
    // NOLINTNEXTLINE(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    std::mt19937 random(0);
    for (size_t i = 0; i < 500; ++i)
    {
        std::vector<size_t> sizes(random() % 32);
        for (auto & size : sizes)
            size = random() % 32768;
        sequences.push_back(std::move(sizes));
    }

    for (const size_t growth_factor : {1, 2, 3})
    {
        for (const size_t linear_growth_threshold : {5000, 32768, 134217728})
        {
            for (const size_t initial_allocation : {0, 3000, 40000})
            {
                for (const auto & sizes : sequences)
                {
                    SCOPED_TRACE(::testing::Message() << "growth_factor=" << growth_factor
                        << ", linear_growth_threshold=" << linear_growth_threshold
                        << ", initial_allocation=" << initial_allocation
                        << ", sizes=" << ::testing::PrintToString(sizes));
                    DB::Arena arena(4096, growth_factor, linear_growth_threshold);
                    if (initial_allocation)
                        arena.alloc(initial_allocation);
                    const size_t before_allocated = arena.allocatedBytes();
                    const size_t before_used = arena.usedBytes();
                    const size_t total_bytes = std::accumulate(sizes.begin(), sizes.end(), size_t(0));
                    const size_t estimate = arena.estimateGrowthMemory(sizes.size(), total_bytes);
                    EXPECT_EQ(arena.allocatedBytes(), before_allocated);
                    EXPECT_EQ(arena.usedBytes(), before_used);
                    for (const auto size : sizes)
                        arena.alloc(size);

                    const size_t buffer_growth = arena.allocatedBytes() - before_allocated;
                    EXPECT_GE(estimate, buffer_growth);
                    if (buffer_growth == 0)
                        EXPECT_EQ(estimate, 0);
                }
            }
        }
    }
}

TEST(Arena, GrowthEstimationSaturatesAtRepresentableSize)
{
    constexpr size_t max_size = std::numeric_limits<size_t>::max();
    for (const size_t linear_growth_threshold : {5000, 32768, 134217728})
    {
        for (const size_t initial_allocation : {0, 3000, 40000})
        {
            DB::Arena arena(4096, 2, linear_growth_threshold);
            if (initial_allocation)
                arena.alloc(initial_allocation);
            const size_t before_allocated = arena.allocatedBytes();
            const size_t before_used = arena.usedBytes();
            for (const auto & [allocations, bytes] : {
                     std::pair{size_t(1), max_size}, std::pair{size_t(2), max_size},
                     std::pair{size_t(2), max_size / 2}, std::pair{max_size, max_size}})
                EXPECT_EQ(arena.estimateGrowthMemory(allocations, bytes), max_size);

            /// Estimates can exceed the single-allocation limit while still fitting in `size_t`.
            const size_t large_estimate = arena.estimateGrowthMemory(1, MAX_ALLOCATION_SIZE);
            EXPECT_GT(large_estimate, MAX_ALLOCATION_SIZE);
            EXPECT_LT(large_estimate, max_size);
            EXPECT_EQ(arena.allocatedBytes(), before_allocated);
            EXPECT_EQ(arena.usedBytes(), before_used);
        }
    }
}

TEST(Arena, GrowthEstimationSaturatesBufferSizing)
{
    constexpr size_t max_size = std::numeric_limits<size_t>::max();
    DB::Arena large_initial_buffer(max_size);
    EXPECT_EQ(large_initial_buffer.estimateGrowthMemory(1, 1), max_size);
    EXPECT_EQ(large_initial_buffer.allocatedBytes(), 0);

    DB::Arena large_growth_factor(4096, max_size);
    large_growth_factor.alloc(1);
    const size_t before_allocated = large_growth_factor.allocatedBytes();
    const size_t before_used = large_growth_factor.usedBytes();
    EXPECT_EQ(large_growth_factor.estimateGrowthMemory(1, before_allocated), max_size);
    EXPECT_EQ(large_growth_factor.allocatedBytes(), before_allocated);
    EXPECT_EQ(large_growth_factor.usedBytes(), before_used);
}

#if defined(ADDRESS_SANITIZER)

/// A reallocated region is poisoned only in its whole granules: a granule it shares with a neighbour is left as it is.
TEST(Arena, ReallocPoisonsOnlyWholeGranules)
{
    for (bool aligned : {false, true})
    {
        DB::Arena source;
        DB::Arena destination;
        auto realloc_to_destination = [&](char * old_data, size_t old_size)
        {
            return aligned ? destination.alignedRealloc(old_data, old_size, 32, 1) : destination.realloc(old_data, old_size, 32);
        };

        /// `left` takes bytes 0..5 of a granule, `right` starts at its byte 6, `whole` takes two whole granules.
        /// `spanning` starts at byte 2 of a granule, covers the next granule and ends at byte 4 of the one after.
        char * left = source.alignedAlloc(6, 8);
        char * right = source.alloc(4);
        char * whole = source.alignedAlloc(16, 8);
        char * spanning_head = source.alignedAlloc(2, 8);
        char * spanning = source.alloc(18);
        ASSERT_EQ(right, left + 6);
        ASSERT_EQ(spanning, spanning_head + 2);

        realloc_to_destination(right, 4);
        EXPECT_FALSE(__asan_address_is_poisoned(right)) << "aligned = " << aligned;

        realloc_to_destination(whole, 16);
        EXPECT_TRUE(__asan_address_is_poisoned(whole)) << "aligned = " << aligned;
        EXPECT_TRUE(__asan_address_is_poisoned(whole + 15)) << "aligned = " << aligned;

        realloc_to_destination(spanning, 18);
        EXPECT_FALSE(__asan_address_is_poisoned(spanning)) << "aligned = " << aligned;
        EXPECT_TRUE(__asan_address_is_poisoned(spanning + 6)) << "aligned = " << aligned;
        EXPECT_TRUE(__asan_address_is_poisoned(spanning + 13)) << "aligned = " << aligned;
        EXPECT_FALSE(__asan_address_is_poisoned(spanning + 14)) << "aligned = " << aligned;
    }
}

/// A region can be reallocated into another arena while other threads reallocate its neighbours. Neighbours with
/// alignment 1 share an 8-byte ASan shadow granule, and ASan does not allow two threads to poison one granule at once.
TEST(Arena, ConcurrentReallocOfNeighbours)
{
    static constexpr size_t pairs = 4096;
    static constexpr size_t iterations = 200;
    static constexpr size_t left_size = 6;
    static constexpr size_t right_size = 4;
    static constexpr size_t new_size = 32;

    for (size_t iteration = 0; iteration < iterations; ++iteration)
    {
        /// Each pair shares one granule: `left` takes its bytes 0..5 and `right` starts at its byte 6.
        DB::Arena source;
        std::vector<char *> left(pairs);
        std::vector<char *> right(pairs);
        for (size_t i = 0; i < pairs; ++i)
        {
            left[i] = source.alignedAlloc(left_size, 8);
            memset(left[i], 'L', left_size);
            right[i] = source.alloc(right_size);
            memset(right[i], 'R', right_size);
        }

        DB::Arena left_destination;
        DB::Arena right_destination;
        std::vector<char *> new_left(pairs);
        std::vector<char *> new_right(pairs);
        std::atomic<size_t> started = 0;
        auto start_together = [&]
        {
            started.fetch_add(1);
            while (started.load() < 2)
            {
            }
        };

        /// The threads go in opposite directions, so they meet at the same granule once per iteration.
        std::thread left_thread([&]
        {
            start_together();
            for (size_t i = 0; i < pairs; ++i)
                new_left[i] = left_destination.alignedRealloc(left[i], left_size, new_size, 1);
        });
        std::thread right_thread([&]
        {
            start_together();
            for (size_t i = pairs; i > 0; --i)
                new_right[i - 1] = right_destination.alignedRealloc(right[i - 1], right_size, new_size, 1);
        });
        left_thread.join();
        right_thread.join();

        for (size_t i = 0; i < pairs; ++i)
        {
            ASSERT_EQ(std::string_view(new_left[i], left_size), std::string(left_size, 'L'));
            ASSERT_EQ(std::string_view(new_right[i], right_size), std::string(right_size, 'R'));
        }
    }
}

#endif
