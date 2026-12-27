#include <gtest/gtest.h>

#include <zlib.h>

#include <cstdlib>

namespace
{

struct FailingAllocator
{
    unsigned count = 0;
    unsigned fail_at = 0;
};

void * failingAlloc(void * opaque, unsigned items, unsigned size)
{
    auto & allocator = *static_cast<FailingAllocator *>(opaque);
    ++allocator.count;
    if (allocator.count == allocator.fail_at)
        return nullptr;
    return malloc(static_cast<size_t>(items) * size);
}

void failingFree(void *, void * ptr)
{
    free(ptr);
}

}

/// Failing any single allocation made by `deflateInit2` must return `Z_MEM_ERROR`.
TEST(ZlibDeflate, InitReturnsMemErrorOnEveryFailedAllocation)
{
    for (int window_bits : {-15, 15, 31})
    {
        unsigned failed_cases = 0;
        unsigned allocations = 0;
        for (unsigned fail_at = 1;; ++fail_at)
        {
            ASSERT_LT(fail_at, 64u);

            FailingAllocator allocator{.count = 0, .fail_at = fail_at};
            z_stream stream{};
            stream.zalloc = failingAlloc;
            stream.zfree = failingFree;
            stream.opaque = &allocator;

            int rc = deflateInit2(&stream, Z_DEFAULT_COMPRESSION, Z_DEFLATED, window_bits, 8, Z_DEFAULT_STRATEGY);
            if (rc == Z_OK)
            {
                deflateEnd(&stream);
                allocations = allocator.count;
                break;
            }

            ASSERT_EQ(rc, Z_MEM_ERROR) << "window_bits " << window_bits << ", fail_at " << fail_at;
            ++failed_cases;
        }

        EXPECT_EQ(failed_cases, allocations) << "window_bits " << window_bits;
        /// The state of the stream and the buffers of the compressor are separate allocations.
        EXPECT_GE(allocations, 2u) << "window_bits " << window_bits;
    }
}
