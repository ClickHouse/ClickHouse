#include <config.h>

#if USE_PARQUET

#include <Common/MemoryTracker.h>

/// `DENY_ALLOCATIONS_IN_SCOPE` enforces only with `MEMORY_TRACKER_DEBUG_CHECKS` (debug builds).
#ifdef MEMORY_TRACKER_DEBUG_CHECKS

#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Processors/Formats/Impl/Parquet/Decoding.h>

using namespace DB;
using namespace DB::Parquet;

/// `Dictionary::reset` runs on cleanup paths, including a `catch` block, so it must free without allocating.
TEST(ParquetDictionary, ResetDoesNotAllocate)
{
    Dictionary dictionary;
    {
        DENY_ALLOCATIONS_IN_SCOPE;
        dictionary.reset();
    }

    dictionary.offsets.resize(100);
    dictionary.decompressed_buf.resize(1000);
    dictionary.string_value_filter_mask.resize(100);
    dictionary.col = ColumnUInt32::create(100);
    {
        DENY_ALLOCATIONS_IN_SCOPE;
        dictionary.reset();
    }

    EXPECT_TRUE(dictionary.offsets.empty());
    EXPECT_TRUE(dictionary.decompressed_buf.empty());
    EXPECT_TRUE(dictionary.string_value_filter_mask.empty());
    EXPECT_FALSE(dictionary.col);
}

#endif
#endif
