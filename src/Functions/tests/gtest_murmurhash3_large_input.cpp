#include <gtest/gtest.h>

#include <base/defines.h>
#include <base/extended_types.h>
#include <base/scope_guard.h>
#include <base/types.h>

#include <MurmurHash3.h>

#include <sys/mman.h>

#include <cstring>

TEST(MurmurHash3, InputLongerThan2GiB)
{
#if defined(THREAD_SANITIZER) || defined(MEMORY_SANITIZER)
    GTEST_SKIP() << "Under this sanitizer the shadow of the 2 GiB input takes gigabytes of memory.";
#else
    constexpr size_t size = (1ULL << 31) + 3;
    void * data = mmap(nullptr, size, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(data, MAP_FAILED);
    SCOPE_EXIT(munmap(data, size));

    UInt32 x86_32 = 0;
    MurmurHash3_x86_32(data, size, 0, &x86_32);
    EXPECT_EQ(x86_32, 2124627358U);

    UInt32 x86_128[4] = {};
    MurmurHash3_x86_128(data, size, 0, x86_128);
    EXPECT_EQ(x86_128[0], 0xdb4b68d3U);
    EXPECT_EQ(x86_128[1], 0xff427d10U);
    EXPECT_EQ(x86_128[2], 0x3822efccU);
    EXPECT_EQ(x86_128[3], 0xb868428cU);

    char x64_128_bytes[16];
    MurmurHash3_x64_128(data, size, 0, x64_128_bytes);
    UInt128 x64_128;
    memcpy(&x64_128, x64_128_bytes, sizeof(x64_128));
    EXPECT_EQ(x64_128, (UInt128(0x33a35d2745550174ULL) << 64) | UInt128(0xf40eb8538b5a04bdULL));
#endif
}
