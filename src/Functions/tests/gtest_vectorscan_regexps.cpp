#include "config.h"

#if USE_VECTORSCAN

#include <cstdlib>
#include <optional>

#include <gtest/gtest.h>
#include <hs.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Functions/Regexps.h>
#include <base/scope_guard.h>

namespace
{

size_t live_databases = 0;
size_t total_databases = 0;

void * allocateDatabase(size_t size)
{
    ++live_databases;
    ++total_databases;
    return malloc(size);
}

void freeDatabase(void * ptr)
{
    if (ptr)
        --live_databases;
    free(ptr);
}

void * failToAllocate(size_t)
{
    return nullptr;
}

}

/// The compiled database must be freed when the allocation of the scratch space for it fails.
TEST(VectorscanRegexps, DatabaseIsFreedWhenScratchAllocationFails)
{
    /// The allocators are global in Vectorscan. A null pointer restores the default one.
    SCOPE_EXIT({
        hs_set_database_allocator(nullptr, nullptr);
        hs_set_scratch_allocator(nullptr, nullptr);
    });

    live_databases = 0;
    total_databases = 0;
    ASSERT_EQ(hs_set_database_allocator(allocateDatabase, freeDatabase), HS_SUCCESS);

    const DB::VectorWithMemoryTracking<String> patterns{"^a", "^b"};
    auto construct = [&] { return DB::MultiRegexps::constructRegexps<false, false>(patterns, std::nullopt); };

    {
        auto regexps = construct();
        EXPECT_EQ(live_databases, 1);
    }
    EXPECT_EQ(live_databases, 0);

    ASSERT_EQ(hs_set_scratch_allocator(failToAllocate, free), HS_SUCCESS);
    EXPECT_THROW(construct(), DB::Exception);
    EXPECT_EQ(total_databases, 2);
    EXPECT_EQ(live_databases, 0);
}

#endif
