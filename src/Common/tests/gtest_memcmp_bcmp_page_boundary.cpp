#include <gtest/gtest.h>

#include <Common/CPUID.h>

#include <cstdint>
#include <cstring>
#include <ostream>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include <strings.h>
#include <sys/mman.h>
#include <unistd.h>

/// `memcmp` and `bcmp` are overridden process-wide on x86_64 (see `contrib/libllvmlibc-cmake/string/x86_64_cmp_impl.h`).
/// The tests run against the libc functions the binary links and, on x86_64, against the SSE2, AVX2 and AVX-512
/// bodies under their own names (`str_functions_test_candidates.cpp`): sanitizer builds, which run the unit tests in CI, keep the libc
/// functions. Beyond the ISO C contract, they check that the functions read nothing outside the buffers' pages:
/// the vector paths read past the end of short buffers, but never into the next page.

#if defined(__x86_64__)
extern "C"
{
int ch_test_memcmp_sse2(const void * a, const void * b, size_t n) noexcept;
int ch_test_bcmp_sse2(const void * a, const void * b, size_t n) noexcept;
int ch_test_memcmp_avx2(const void * a, const void * b, size_t n) noexcept;
int ch_test_bcmp_avx2(const void * a, const void * b, size_t n) noexcept;
int ch_test_memcmp_avx512(const void * a, const void * b, size_t n) noexcept;
int ch_test_bcmp_avx512(const void * a, const void * b, size_t n) noexcept;
}
#endif

namespace
{

using CompareFunction = int (*)(const void *, const void *, size_t);

/// Called through volatile pointers so that the compiler cannot replace the calls with its builtins.
int (* volatile libc_memcmp)(const void *, const void *, size_t) = &memcmp;
/// NOLINTNEXTLINE(bugprone-unsafe-functions,cert-msc24-c,cert-msc33-c) `bcmp` itself is under test
int (* volatile libc_bcmp)(const void *, const void *, size_t) = &bcmp;

struct Implementation
{
    const char * name;
    CompareFunction memcmp_function;
    CompareFunction bcmp_function;
    bool (*supported)();
};

void PrintTo(const Implementation & implementation, std::ostream * os)
{
    *os << implementation.name;
}

std::vector<Implementation> implementations()
{
    std::vector<Implementation> result{
        {"libc",
         [](const void * a, const void * b, size_t n) { return libc_memcmp(a, b, n); },
         [](const void * a, const void * b, size_t n) { return libc_bcmp(a, b, n); },
         [] { return true; }},
    };
#if defined(__x86_64__)
    result.push_back(
        {"sse2",
         [](const void * a, const void * b, size_t n) { return ch_test_memcmp_sse2(a, b, n); },
         [](const void * a, const void * b, size_t n) { return ch_test_bcmp_sse2(a, b, n); },
         [] { return true; }});
    result.push_back(
        {"avx2",
         [](const void * a, const void * b, size_t n) { return ch_test_memcmp_avx2(a, b, n); },
         [](const void * a, const void * b, size_t n) { return ch_test_bcmp_avx2(a, b, n); },
         [] { return DB::CPU::haveAVX2(); }});
    /// The same features as `detect_cpu_level` in `x86_cpu_dispatch.h` checks, plus BMI2 and MOVBE, which every
    /// AVX-512 CPU has.
    result.push_back(
        {"avx512",
         [](const void * a, const void * b, size_t n) { return ch_test_memcmp_avx512(a, b, n); },
         [](const void * a, const void * b, size_t n) { return ch_test_bcmp_avx512(a, b, n); },
         []
         {
             using namespace DB::CPU;
             return haveAVX512F() && haveAVX512DQ() && haveAVX512CD() && haveAVX512BW() && haveAVX512VL() && haveBMI2()
                 && haveMOVBE();
         }});
#endif
    return result;
}

/// One readable page surrounded by two `PROT_NONE` pages: any access outside it faults.
class GuardedPage
{
public:
    GuardedPage()
        : page_size(static_cast<size_t>(sysconf(_SC_PAGESIZE)))
    {
        void * mapping = mmap(nullptr, 3 * page_size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (mapping == MAP_FAILED)
            throw std::runtime_error("mmap failed");
        base = static_cast<unsigned char *>(mapping);
        if (0 != mprotect(begin(), page_size, PROT_READ | PROT_WRITE))
            throw std::runtime_error("mprotect failed");
    }

    ~GuardedPage() { munmap(base, 3 * page_size); }

    [[nodiscard]] unsigned char * begin() const { return base + page_size; }
    [[nodiscard]] unsigned char * end() const { return base + 2 * page_size; }

    const size_t page_size;

private:
    unsigned char * base;
};

/// Longer than the 128-byte loop stride of the AVX2 tier plus its 128-byte tail, so every straight-line, loop
/// and tail path of every tier is crossed.
constexpr size_t max_len = 600;

int sign(int x)
{
    return (x > 0) - (x < 0);
}

int reference_memcmp(const unsigned char * a, const unsigned char * b, size_t n)
{
    for (size_t i = 0; i < n; ++i)
        if (a[i] != b[i])
            return a[i] < b[i] ? -1 : 1;
    return 0;
}

}

class MemcmpBcmpPageBoundary : public ::testing::TestWithParam<Implementation>
{
protected:
    void SetUp() override
    {
        if (!GetParam().supported())
            GTEST_SKIP() << "the CPU does not support " << GetParam().name;
    }

    /// Checks both functions on a and b against the byte-by-byte reference.
    void check(const unsigned char * a, const unsigned char * b, size_t n, const char * where) const
    {
        const int expected = reference_memcmp(a, b, n);
        ASSERT_EQ(expected, sign(GetParam().memcmp_function(a, b, n))) << where << ", n " << n;
        ASSERT_EQ(expected != 0, GetParam().bcmp_function(a, b, n) != 0) << where << ", n " << n;
        ASSERT_EQ(-expected, sign(GetParam().memcmp_function(b, a, n))) << where << ", n " << n;
    }
};

/// Equal buffers, then a single difference at every position, with byte pairs that differ only in the sign bit
/// or in the lowest bit, so that a signed comparison or a wrong byte order shows up.
TEST_P(MemcmpBcmpPageBoundary, DifferenceAtEveryPosition)
{
    GuardedPage page_a;
    GuardedPage page_b;
    const unsigned char pairs[][2] = {{0x00, 0x01}, {0x7f, 0x80}, {0x00, 0xff}, {0xfe, 0xff}, {0x41, 0x61}};
    for (size_t n = 0; n <= max_len; ++n)
    {
        for (size_t misalignment : {size_t{0}, size_t{1}, size_t{31}})
        {
            unsigned char * a = page_a.begin() + misalignment;
            unsigned char * b = page_b.begin() + 64 + (n % 7);
            memset(a, 0x5a, n);
            memset(b, 0x5a, n);
            check(a, b, n, "equal");
            for (size_t i = 0; i < n; ++i)
            {
                for (const auto & pair : pairs)
                {
                    a[i] = pair[0];
                    b[i] = pair[1];
                    check(a, b, n, "one difference");
                }
                a[i] = 0x5a;
                b[i] = 0x5a;
            }
        }
    }
}

/// The first difference decides, not the largest one: a later difference in the other direction must not
/// change the sign, in the same vector and in a later one.
TEST_P(MemcmpBcmpPageBoundary, FirstDifferenceWins)
{
    GuardedPage page_a;
    GuardedPage page_b;
    /// NOLINTNEXTLINE(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp) a fixed seed keeps failures reproducible
    std::mt19937_64 rng(42);
    for (size_t n = 2; n <= max_len; ++n)
    {
        unsigned char * a = page_a.begin();
        unsigned char * b = page_b.begin();
        for (size_t i = 0; i < n; ++i)
            a[i] = b[i] = static_cast<unsigned char>(rng());
        for (int trial = 0; trial < 20; ++trial)
        {
            const size_t first = rng() % (n - 1);
            const size_t second = first + 1 + rng() % (n - 1 - first);
            a[first] = 0x10;
            b[first] = 0x20;
            a[second] = 0xf0;
            b[second] = 0x00;
            check(a, b, n, "two differences");
            a[first] = b[first];
            a[second] = b[second];
        }
    }
}

/// Buffers that end at the last byte of a page and buffers that start at its first byte, in every
/// combination, at every length: nothing may be read from the neighbouring `PROT_NONE` pages.
TEST_P(MemcmpBcmpPageBoundary, BuffersAtPageEdges)
{
    GuardedPage page_a;
    GuardedPage page_b;
    memset(page_a.begin(), 0x33, page_a.page_size);
    memset(page_b.begin(), 0x33, page_b.page_size);
    for (size_t n = 0; n <= max_len; ++n)
    {
        unsigned char * a_end = page_a.end() - n;
        unsigned char * b_end = page_b.end() - n;
        unsigned char * a_begin = page_a.begin();
        unsigned char * b_begin = page_b.begin();
        check(a_end, b_end, n, "both at page end");
        check(a_end, b_begin, n, "first at page end");
        check(a_begin, b_end, n, "second at page end");
        if (n == 0)
            continue;
        /// A difference in the last byte, right before the guard page.
        a_end[n - 1] = 0x34;
        check(a_end, b_end, n, "last byte differs at page end");
        check(a_end, b_begin, n, "last byte differs, first at page end");
        a_end[n - 1] = 0x33;
    }
}

/// `memcmp(p, q, 0)` and `bcmp(p, q, 0)` must not read: the pointers may point anywhere.
TEST_P(MemcmpBcmpPageBoundary, ZeroLengthReadsNothing)
{
    GuardedPage page;
    const unsigned char * after = page.end();
    const unsigned char * before = page.begin() - 1;
    EXPECT_EQ(0, GetParam().memcmp_function(after, before, 0));
    EXPECT_EQ(0, GetParam().bcmp_function(after, before, 0));
}

INSTANTIATE_TEST_SUITE_P(
    Implementations,
    MemcmpBcmpPageBoundary,
    ::testing::ValuesIn(implementations()),
    [](const ::testing::TestParamInfo<Implementation> & param_info) { return std::string(param_info.param.name); });
