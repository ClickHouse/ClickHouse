#include <gtest/gtest.h>

#include <Common/Allocator.h>
#include <base/getPageSize.h>
#include <base/types.h>

#include <cstdint>
#include <fstream>
#include <string>

/// `HugePageAllocator` maps the areas of at least one huge page directly with `mmap`, bypassing jemalloc,
/// and gives the smaller ones to `Allocator`.

namespace
{

/// The transparent huge page size if the kernel supports them and `HugePageAllocator` would use them, otherwise 0.
/// Mirrors the conditions of `readTransparentHugePageSize`.
size_t expectedHugePageSize()
{
    std::string enabled;
    if (!std::getline(std::ifstream("/sys/kernel/mm/transparent_hugepage/enabled"), enabled) || enabled.contains("[never]"))
        return 0;
    size_t size = 0;
    if (!(std::ifstream("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size") >> size))
        return 0;
    if (size > 32 * 1024 * 1024 || (size & (size - 1)) != 0 || size <= static_cast<size_t>(::getPageSize()))
        return 0;
    return size;
}

size_t roundUpToPageSize(size_t size)
{
    const size_t page_size = static_cast<size_t>(::getPageSize());
    return (size + page_size - 1) / page_size * page_size;
}

UInt8 pattern(size_t i)
{
    return static_cast<UInt8>(i * 131 + 7) | 1;
}

void fill(void * buf, size_t size)
{
    auto * bytes = static_cast<UInt8 *>(buf);
    for (size_t i = 0; i < size; ++i)
        bytes[i] = pattern(i);
}

bool isFilled(const void * buf, size_t size)
{
    const auto * bytes = static_cast<const UInt8 *>(buf);
    for (size_t i = 0; i < size; ++i)
        if (bytes[i] != pattern(i))
            return false;
    return true;
}

bool isZero(const void * buf, size_t size)
{
    const auto * bytes = static_cast<const UInt8 *>(buf);
    for (size_t i = 0; i < size; ++i)
        if (bytes[i] != 0)
            return false;
    return true;
}

}

TEST(HugePageAllocator, DirectlyMappedAreaLifecycle)
{
    const size_t huge_page_size = HugePageAllocator::hugePageSize();
    ASSERT_EQ(huge_page_size, expectedHugePageSize());
    if (!huge_page_size)
        GTEST_SKIP() << "transparent huge pages are not available";

    const size_t initial = getAllocatorDirectlyMappedBytes();
    auto mapped = [&] { return getAllocatorDirectlyMappedBytes() - initial; };

    /// Not a multiple of the page size, to check the rounding of the mapping length.
    const size_t size1 = 2 * huge_page_size + 100;
    void * buf1 = HugePageAllocator::alloc(size1);
    ASSERT_EQ(mapped(), roundUpToPageSize(size1)) << "an area of a few huge pages is mapped directly";
    ASSERT_EQ(reinterpret_cast<uintptr_t>(buf1) % huge_page_size, 0) << "the mapping is aligned to the huge page size";
    ASSERT_TRUE(isZero(buf1, size1)) << "a new mapping is zero-filled";
    fill(buf1, size1);

    /// One huge page exactly is the smallest area that is mapped directly.
    const size_t size2 = huge_page_size;
    void * buf2 = HugePageAllocator::alloc(size2);
    ASSERT_EQ(mapped(), roundUpToPageSize(size1) + size2);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(buf2) % huge_page_size, 0);
    ASSERT_TRUE(isZero(buf2, size2));
    fill(buf2, size2);

    /// A smaller area goes to `Allocator`.
    const size_t size3 = huge_page_size / 4;
    void * buf3 = HugePageAllocator::alloc(size3);
    ASSERT_EQ(mapped(), roundUpToPageSize(size1) + size2) << "a small area is not mapped directly";
    ASSERT_TRUE(isZero(buf3, size3)) << "a small area is zero-filled";
    fill(buf3, size3);

    /// The areas do not overlap.
    ASSERT_TRUE(isFilled(buf1, size1));
    ASSERT_TRUE(isFilled(buf2, size2));
    ASSERT_TRUE(isFilled(buf3, size3));

    HugePageAllocator::free(buf1, size1);
    ASSERT_EQ(mapped(), size2) << "free releases the mapping";
    ASSERT_TRUE(isFilled(buf2, size2));

    HugePageAllocator::free(buf3, size3);
    HugePageAllocator::free(buf2, size2);
    ASSERT_EQ(getAllocatorDirectlyMappedBytes(), initial);
}

/// Without transparent huge pages every area is allocated by `Allocator`, and it is zero-filled as well.
TEST(HugePageAllocator, ZeroFilledAtAnySize)
{
    for (size_t size : {1ULL, 4096ULL, 1ULL << 20, (1ULL << 21) + 1, 3ULL << 22})
    {
        void * buf = HugePageAllocator::alloc(size);
        ASSERT_TRUE(isZero(buf, size)) << size;
        fill(buf, size);
        HugePageAllocator::free(buf, size);
    }
}

/// A part of a directly mapped area can be given back while the rest of it stays in use,
/// as a bucket of a two-level hash table does when it leaves the shared area of the buckets.
TEST(HugePageAllocator, ReleasePart)
{
    const size_t huge_page_size = HugePageAllocator::hugePageSize();
    if (!huge_page_size)
        GTEST_SKIP() << "transparent huge pages are not available";

    const size_t initial = getAllocatorDirectlyMappedBytes();
    auto mapped = [&] { return getAllocatorDirectlyMappedBytes() - initial; };

    const size_t page_size = static_cast<size_t>(::getPageSize());
    const size_t size = 2 * huge_page_size;
    auto * buf = static_cast<UInt8 *>(HugePageAllocator::alloc(size));
    fill(buf, size);

    /// Only the whole pages inside the part are released.
    const size_t part_offset = page_size / 2;
    const size_t part_size = 4 * page_size;
    const size_t released = HugePageAllocator::releasePart(buf, size, buf + part_offset, part_size);
    ASSERT_EQ(released, 3 * page_size);
    ASSERT_EQ(mapped(), size - released);

    /// The rest of the area, including the partial pages around the part, keeps its contents.
    ASSERT_TRUE(isFilled(buf, page_size));
    for (size_t i = part_offset + part_size; i < size; ++i)
        ASSERT_EQ(buf[i], pattern(i)) << i;

    /// A part smaller than a page releases nothing.
    ASSERT_EQ(HugePageAllocator::releasePart(buf, size, buf + size - page_size / 2, page_size / 4), 0);

    HugePageAllocator::free(buf, size, 0, released);
    ASSERT_EQ(getAllocatorDirectlyMappedBytes(), initial);

    /// An area that is not mapped directly is left as it is.
    const size_t small_size = huge_page_size / 4;
    auto * small = static_cast<UInt8 *>(HugePageAllocator::alloc(small_size));
    ASSERT_EQ(HugePageAllocator::releasePart(small, small_size, small, small_size / 2), 0);
    HugePageAllocator::free(small, small_size);
}
