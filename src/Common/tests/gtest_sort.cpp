#include <algorithm>
#include <cstdint>
#include <exception>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <Columns/RadixSortHelper.h>
#include <Common/RadixSort.h>
#include <base/sort.h>

/// Regression coverage for the vendored sort engines wired into `base/base/sort.h`:
/// `::sort` (ipnsort) and `::stableSort` (driftsort). The element headers are validated by
/// comparing against `std::sort` / `std::stable_sort` over a range of sizes and input patterns,
/// for trivially-copyable, non-default-constructible trivially-copyable, over-aligned and
/// non-trivially-copyable element types. Stability of `::stableSort` is checked explicitly.

namespace
{

/// Sizes that exercise the small-sort networks, the stack-scratch path and the heap-scratch path.
const std::vector<size_t> test_sizes = {0, 1, 2, 3, 7, 16, 17, 31, 32, 33, 64, 127, 128, 300, 1000, 5000, 40000};

enum class Pattern
{
    Random,
    Sorted,
    Reverse,
    FewUnique,
    OrganPipe,
    AllEqual,
};

const std::vector<Pattern> test_patterns
    = {Pattern::Random, Pattern::Sorted, Pattern::Reverse, Pattern::FewUnique, Pattern::OrganPipe, Pattern::AllEqual};

std::vector<int> makeKeys(size_t n, Pattern pattern, std::mt19937_64 & rng)
{
    std::vector<int> keys(n);
    switch (pattern)
    {
        case Pattern::Random:
            for (auto & k : keys)
                k = static_cast<int>(rng() % 1000000);
            break;
        case Pattern::Sorted:
            for (size_t i = 0; i < n; ++i)
                keys[i] = static_cast<int>(i);
            break;
        case Pattern::Reverse:
            for (size_t i = 0; i < n; ++i)
                keys[i] = static_cast<int>(n - i);
            break;
        case Pattern::FewUnique:
            for (auto & k : keys)
                k = static_cast<int>(rng() % 8);
            break;
        case Pattern::OrganPipe:
            for (size_t i = 0; i < n; ++i)
                keys[i] = static_cast<int>(i < n / 2 ? i : n - i);
            break;
        case Pattern::AllEqual:
            for (auto & k : keys)
                k = 42;
            break;
    }
    return keys;
}

}

TEST(Sort, MatchesStdSortTriviallyCopyable)
{
    std::mt19937_64 rng(12345); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    for (size_t n : test_sizes)
    {
        for (Pattern pattern : test_patterns)
        {
            std::vector<int> keys = makeKeys(n, pattern, rng);

            std::vector<int> a = keys;
            std::vector<int> b = keys;
            ::sort(a.begin(), a.end());
            std::sort(b.begin(), b.end());
            ASSERT_EQ(a, b) << "size=" << n << " pattern=" << static_cast<int>(pattern);

            /// Custom (reverse) comparator.
            std::vector<int> c = keys;
            std::vector<int> d = keys;
            auto greater = [](int x, int y) { return x > y; };
            ::sort(c.begin(), c.end(), greater);
            std::sort(d.begin(), d.end(), greater);
            ASSERT_EQ(c, d) << "size=" << n << " pattern=" << static_cast<int>(pattern) << " (reverse comparator)";
        }
    }
}

TEST(Sort, StableSortMatchesStdAndIsStable)
{
    /// A value carrying a sort key and its original position; equal keys must keep original order.
    struct Item
    {
        int key;
        int original_index;
    };
    static_assert(std::is_trivially_copyable_v<Item>);

    auto less = [](const Item & x, const Item & y) { return x.key < y.key; };

    std::mt19937_64 rng(67890); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    for (size_t n : test_sizes)
    {
        for (Pattern pattern : test_patterns)
        {
            std::vector<int> keys = makeKeys(n, pattern, rng);

            std::vector<Item> a(n);
            std::vector<Item> b(n);
            for (size_t i = 0; i < n; ++i)
            {
                a[i] = Item{keys[i], static_cast<int>(i)};
                b[i] = Item{keys[i], static_cast<int>(i)};
            }

            ::stableSort(a.begin(), a.end(), less);
            std::stable_sort(b.begin(), b.end(), less);

            ASSERT_EQ(a.size(), b.size());
            for (size_t i = 0; i < n; ++i)
            {
                ASSERT_EQ(a[i].key, b[i].key) << "size=" << n << " pattern=" << static_cast<int>(pattern) << " i=" << i;
                /// Stability: identical to the reference stable sort, including equal-key order.
                ASSERT_EQ(a[i].original_index, b[i].original_index)
                    << "size=" << n << " pattern=" << static_cast<int>(pattern) << " i=" << i << " (not stable)";
            }
        }
    }
}

TEST(Sort, NonDefaultConstructibleTriviallyCopyable)
{
    /// Exercises the path that stores scratch elements in uninitialized storage: the element type
    /// is trivially copyable but cannot be default-constructed.
    struct NoDefault
    {
        int key;
        int payload;
        NoDefault() = delete;
        NoDefault(int k, int p) : key(k), payload(p) {}
    };
    static_assert(std::is_trivially_copyable_v<NoDefault>);

    auto less = [](const NoDefault & x, const NoDefault & y) { return x.key < y.key; };

    std::mt19937_64 rng(11111); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    for (size_t n : test_sizes)
    {
        std::vector<int> keys = makeKeys(n, Pattern::Random, rng);

        std::vector<NoDefault> a;
        a.reserve(n);
        for (size_t i = 0; i < n; ++i)
            a.emplace_back(keys[i], static_cast<int>(i));
        std::vector<NoDefault> b = a;

        ::sort(a.begin(), a.end(), less);
        ::stableSort(b.begin(), b.end(), less);

        for (size_t i = 1; i < n; ++i)
        {
            ASSERT_FALSE(less(a[i], a[i - 1])) << "size=" << n << " (::sort not ordered)";
            ASSERT_FALSE(less(b[i], b[i - 1])) << "size=" << n << " (::stableSort not ordered)";
        }
    }
}

TEST(Sort, OverAlignedType)
{
    /// The driftsort heap scratch must honor `alignof(T)`. With a 64-byte element the stack scratch
    /// (4 KiB) only holds 64 elements, so larger inputs take the heap path; the comparator asserts
    /// that it never observes an under-aligned reference.
    struct alignas(64) Aligned
    {
        uint64_t key;
        char padding[56];
    };
    static_assert(std::is_trivially_copyable_v<Aligned>);
    static_assert(alignof(Aligned) == 64);

    auto less = [](const Aligned & x, const Aligned & y)
    {
        EXPECT_EQ(reinterpret_cast<uintptr_t>(&x) % alignof(Aligned), 0u);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(&y) % alignof(Aligned), 0u);
        return x.key < y.key;
    };

    std::mt19937_64 rng(22222); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    for (size_t n : {65u, 128u, 300u, 5000u})
    {
        std::vector<Aligned> a(n);
        for (size_t i = 0; i < n; ++i)
            a[i] = Aligned{rng() % 100000, {}};
        std::vector<Aligned> b = a;

        ::sort(a.begin(), a.end(), less);
        ::stableSort(b.begin(), b.end(), less);

        for (size_t i = 1; i < n; ++i)
        {
            ASSERT_LE(a[i - 1].key, a[i].key) << "size=" << n << " (::sort)";
            ASSERT_LE(b[i - 1].key, b[i].key) << "size=" << n << " (::stableSort)";
        }
    }
}

TEST(Sort, NonTriviallyCopyableFallback)
{
    /// Non-trivially-copyable element type: `::sort` uses the move-based path and `::stableSort`
    /// falls back to `std::stable_sort`.
    struct Item
    {
        std::string key;
        int original_index = 0;
    };

    auto less = [](const Item & x, const Item & y) { return x.key < y.key; };

    std::mt19937_64 rng(33333); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    for (size_t n : test_sizes)
    {
        std::vector<Item> a(n);
        for (size_t i = 0; i < n; ++i)
            a[i] = Item{std::to_string(rng() % 1000), static_cast<int>(i)};
        std::vector<Item> b = a;
        std::vector<Item> ref = a;

        ::sort(a.begin(), a.end(), less);
        std::sort(ref.begin(), ref.end(), less);
        for (size_t i = 0; i < n; ++i)
            ASSERT_EQ(a[i].key, ref[i].key) << "size=" << n << " i=" << i << " (::sort)";

        ::stableSort(b.begin(), b.end(), less);
        for (size_t i = 1; i < n; ++i)
            ASSERT_FALSE(less(b[i], b[i - 1])) << "size=" << n << " i=" << i << " (::stableSort not ordered)";
    }
}

namespace
{

/// A non-trivially-copyable element whose live instances are counted, so a leaked element (one that
/// was constructed but never destroyed) is detectable after the owning container is gone.
struct Tracked
{
    int value = 0;
    static inline int live = 0;

    explicit Tracked(int v) : value(v) { ++live; }
    Tracked(const Tracked & o) : value(o.value) { ++live; }
    Tracked(Tracked && o) noexcept : value(o.value) { ++live; }
    Tracked & operator=(const Tracked &) = default;
    Tracked & operator=(Tracked &&) noexcept = default;
    ~Tracked() { --live; }
};

struct ComparisonLimitReached : std::exception
{
};

}

TEST(Sort, MoveBasedPartitionExceptionSafety)
{
    /// `::sort` on a non-trivially-copyable type uses the move-based Hoare partition, which saves an
    /// in-transit element in uninitialized storage while shuffling. If the comparator throws while
    /// that storage is engaged, the saved element must still be destroyed on unwind — otherwise it
    /// leaks. Throw at every comparison index in turn and verify nothing is left alive once the
    /// vector is destroyed.
    const size_t n = 512;

    std::mt19937_64 rng(44444); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures

    for (size_t limit = 1; limit <= 400; ++limit)
    {
        size_t calls = 0;
        auto less = [&](const Tracked & x, const Tracked & y)
        {
            ++calls;
            if (calls > limit)
                throw ComparisonLimitReached{};
            return x.value < y.value;
        };

        {
            std::vector<Tracked> v;
            v.reserve(n);
            for (size_t i = 0; i < n; ++i)
                v.emplace_back(static_cast<int>(rng() % 1000000));

            bool threw = false;
            try
            {
                ::sort(v.begin(), v.end(), less);
            }
            catch (const ComparisonLimitReached &)
            {
                threw = true;
            }
            /// n = 512 unsorted elements always require more than `limit` (<= 400) comparisons.
            ASSERT_TRUE(threw) << "comparator did not throw at comparison " << limit;
        }

        ASSERT_EQ(Tracked::live, 0) << "element leaked when the comparator threw at comparison " << limit;
    }
}

namespace
{

const std::vector<size_t> radix_test_sizes = {
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 16, 17, 23, 24, 25, 31, 32, 33, 40, 48, 63, 64, 65, 128, 256, 512, 1024, 4096, 8192,
};

template <typename T>
std::vector<T> makeRadixKeys(size_t n, Pattern pattern, std::mt19937_64 & rng)
{
    std::vector<T> keys(n);
    auto fromU64 = [](uint64_t v) -> T
    {
        if constexpr (std::is_same_v<T, Int8>)
            return static_cast<Int8>(static_cast<int8_t>(v & 0xFF));
        else if constexpr (std::is_same_v<T, UInt8>)
            return static_cast<UInt8>(v & 0xFF);
        else
            return static_cast<T>(v);
    };

    switch (pattern)
    {
        case Pattern::Random:
            for (auto & k : keys)
                k = fromU64(rng());
            break;
        case Pattern::Sorted:
            for (auto & k : keys)
                k = fromU64(rng());
            std::sort(keys.begin(), keys.end());
            break;
        case Pattern::Reverse:
            for (auto & k : keys)
                k = fromU64(rng());
            std::sort(keys.begin(), keys.end(), std::greater<T>{});
            break;
        case Pattern::FewUnique:
            for (auto & k : keys)
                k = fromU64(rng() % 8);
            break;
        case Pattern::OrganPipe:
            for (size_t i = 0; i < n; ++i)
                keys[i] = fromU64(i < n / 2 ? i : n - i);
            break;
        case Pattern::AllEqual:
            std::fill(keys.begin(), keys.end(), fromU64(42));
            break;
    }
    return keys;
}

template <typename T>
void checkRadixNumericInt(std::mt19937_64 & rng)
{
    using Traits = RadixSortNumTraits<T>;
    for (size_t n : radix_test_sizes)
    {
        for (Pattern pattern : test_patterns)
        {
            std::vector<T> input = makeRadixKeys<T>(n, pattern, rng);
            std::vector<T> expected_asc = input;
            std::sort(expected_asc.begin(), expected_asc.end());
            std::vector<T> expected_desc(expected_asc.rbegin(), expected_asc.rend());

            std::vector<T> lsd_asc = input;
            RadixSort<Traits>::executeLSD(lsd_asc.data(), lsd_asc.size());
            ASSERT_TRUE(lsd_asc == expected_asc) << "LSD asc size=" << n << " pattern=" << static_cast<int>(pattern);

            std::vector<T> lsd_desc = input;
            RadixSort<Traits>::executeLSD(lsd_desc.data(), lsd_desc.size(), /*reverse=*/true);
            ASSERT_TRUE(lsd_desc == expected_desc) << "LSD desc size=" << n << " pattern=" << static_cast<int>(pattern);

            std::vector<T> lsd_src = input;
            std::vector<T> lsd_dst(n);
            RadixSort<Traits>::executeLSD(lsd_src.data(), lsd_src.size(), /*reverse=*/false, lsd_dst.data());
            ASSERT_TRUE(lsd_dst == expected_asc) << "LSD direct size=" << n << " pattern=" << static_cast<int>(pattern);

            std::vector<T> msd_full = input;
            RadixSort<Traits>::executeMSD(msd_full.data(), msd_full.size(), msd_full.size());
            ASSERT_TRUE(msd_full == expected_asc) << "MSD full size=" << n << " pattern=" << static_cast<int>(pattern);

            const size_t limit = n / 3;
            std::vector<T> msd_partial = input;
            RadixSort<Traits>::executeMSD(msd_partial.data(), msd_partial.size(), limit);
            for (size_t i = 0; i < limit; ++i)
                ASSERT_TRUE(msd_partial[i] == expected_asc[i]) << "MSD partial size=" << n << " limit=" << limit << " i=" << i;
            std::sort(msd_partial.begin(), msd_partial.end());
            ASSERT_TRUE(msd_partial == expected_asc) << "MSD partial permutation size=" << n;
        }
    }
}

template <typename F>
void checkRadixFloat(std::mt19937_64 & rng)
{
    using Traits = RadixSortNumTraits<F>;
    using Bits = typename Traits::KeyBits;

    std::vector<F> specials;
    if constexpr (sizeof(F) == 4)
    {
        static constexpr uint32_t bit_patterns[] = {
            0xFFFFFFFFu, 0xFFC00001u, 0xFF800001u, 0xFF800000u,
            0xFF7FFFFFu, 0xBF800000u, 0x80000001u, 0x80000000u,
            0x00000000u, 0x00000001u, 0x3F800000u, 0x7F7FFFFFu,
            0x7F800000u, 0x7F800001u, 0x7FC00001u, 0x7FFFFFFFu,
        };
        for (uint32_t bits : bit_patterns)
            specials.push_back(bit_cast<F>(bits));
    }
    else
    {
        static constexpr uint64_t bit_patterns[] = {
            0xFFFFFFFFFFFFFFFFULL, 0xFFF8000000000001ULL, 0xFFF0000000000001ULL, 0xFFF0000000000000ULL,
            0xFFEFFFFFFFFFFFFFULL, 0xBFF0000000000000ULL, 0x8000000000000001ULL, 0x8000000000000000ULL,
            0x0000000000000000ULL, 0x0000000000000001ULL, 0x3FF0000000000000ULL, 0x7FEFFFFFFFFFFFFFULL,
            0x7FF0000000000000ULL, 0x7FF0000000000001ULL, 0x7FF8000000000001ULL, 0x7FFFFFFFFFFFFFFFULL,
        };
        for (uint64_t bits : bit_patterns)
            specials.push_back(bit_cast<F>(bits));
    }

    for (size_t n : {0uz, 1uz, 2uz, 3uz, 4uz, 7uz, 8uz, 16uz, 23uz, 32uz, 48uz, 64uz, 65uz, 256uz, 4096uz, 8192uz})
    {
        std::vector<F> input(n);
        for (size_t i = 0; i < n; ++i)
            input[i] = (i % 4 == 0) ? specials[rng() % specials.size()]
                                    : static_cast<F>(static_cast<int64_t>(rng())) * static_cast<F>(1e-6);

        std::vector<F> expected = input;
        std::stable_sort(expected.begin(), expected.end(), [](F a, F b)
        {
            return Traits::Transform::forward(bit_cast<Bits>(a)) < Traits::Transform::forward(bit_cast<Bits>(b));
        });

        std::vector<F> actual = input;
        RadixSort<Traits>::executeLSD(actual.data(), actual.size());
        for (size_t i = 0; i < n; ++i)
            ASSERT_EQ(bit_cast<Bits>(actual[i]), bit_cast<Bits>(expected[i])) << "Float LSD asc size=" << n << " i=" << i;

        std::vector<F> actual_desc = input;
        RadixSort<Traits>::executeLSD(actual_desc.data(), actual_desc.size(), /*reverse=*/true);
        for (size_t i = 0; i < n; ++i)
            ASSERT_EQ(bit_cast<Bits>(actual_desc[i]), bit_cast<Bits>(expected[n - 1 - i])) << "Float LSD desc size=" << n << " i=" << i;
    }
}

template <typename T>
void checkRadixValueWithIndex(std::mt19937_64 & rng)
{
    using Pair = DB::ValueWithIndex<T>;
    using Traits = DB::RadixSortTraits<T>;
    using Bits = typename Traits::KeyBits;

    for (size_t n : {0uz, 1uz, 2uz, 7uz, 16uz, 32uz, 33uz, 64uz, 256uz, 4096uz, 8192uz})
    {
        std::vector<Pair> input(n);
        for (size_t i = 0; i < n; ++i)
        {
            T v;
            if constexpr (std::is_floating_point_v<T>)
                v = static_cast<T>(static_cast<int64_t>(rng() % 16) - 8);
            else if constexpr (std::is_same_v<T, UInt8>)
                v = static_cast<UInt8>(rng() % 16);
            else
                v = static_cast<T>(rng() % 16);
            input[i] = Pair{v, static_cast<UInt32>(i)};
        }

        std::vector<Pair> expected = input;
        std::stable_sort(expected.begin(), expected.end(), [](const Pair & a, const Pair & b)
        {
            return Traits::Transform::forward(bit_cast<Bits>(a.value)) < Traits::Transform::forward(bit_cast<Bits>(b.value));
        });

        std::vector<Pair> inplace = input;
        RadixSort<Traits>::executeLSD(inplace.data(), inplace.size());
        for (size_t i = 0; i < n; ++i)
        {
            ASSERT_EQ(bit_cast<Bits>(inplace[i].value), bit_cast<Bits>(expected[i].value));
            ASSERT_EQ(inplace[i].index, expected[i].index) << "not stable size=" << n << " i=" << i;
        }

        for (bool reverse : {false, true})
        {
            std::vector<Pair> work = input;
            std::vector<size_t> perm(n);
            RadixSort<Traits>::executeLSD(work.data(), work.size(), reverse, perm.data());
            for (size_t i = 0; i < n; ++i)
            {
                const size_t expected_idx = reverse ? expected[n - 1 - i].index : expected[i].index;
                ASSERT_EQ(perm[i], expected_idx) << "direct size=" << n << " reverse=" << reverse << " i=" << i;
            }
        }
    }
}

struct RadixTestCentroid
{
    float mean;
    float weight;
};

struct RadixTestCentroidTraits
{
    using Element = RadixTestCentroid;
    using Result = Element;
    using Key = float;
    using CountType = UInt32;
    using KeyBits = UInt32;

    static constexpr size_t PART_SIZE_BITS = 8;
    using Transform = RadixSortFloatTransform<KeyBits>;

    static Key & extractKey(Element & elem) { return elem.mean; }
    static Result & extractResult(Element & elem) { return elem; }
};

struct RadixTestReverseLessTraits : RadixSortUIntTraits<UInt32>
{
    static bool less(Key x, Key y) { return x > y; }
};

template <size_t BITS>
struct RadixTestCustomBitsTraits : RadixSortNumTraits<UInt64>
{
    static constexpr size_t PART_SIZE_BITS = BITS;
};

}

TEST(RadixSort, NumericLSDAndMSDMatchesStdSort)
{
    std::mt19937_64 rng(55555); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    checkRadixNumericInt<UInt8>(rng);
    checkRadixNumericInt<Int8>(rng);
    checkRadixNumericInt<UInt16>(rng);
    checkRadixNumericInt<Int16>(rng);
    checkRadixNumericInt<UInt32>(rng);
    checkRadixNumericInt<Int32>(rng);
    checkRadixNumericInt<UInt64>(rng);
    checkRadixNumericInt<Int64>(rng);
}

TEST(RadixSort, FloatLSDPreservesTotalBitOrder)
{
    std::mt19937_64 rng(66666); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    checkRadixFloat<Float32>(rng);
    checkRadixFloat<Float64>(rng);
}

TEST(RadixSort, ValueWithIndexLSDIsStableAndMatchesStd)
{
    std::mt19937_64 rng(77777); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures
    checkRadixValueWithIndex<UInt8>(rng);
    checkRadixValueWithIndex<Int16>(rng);
    checkRadixValueWithIndex<Int32>(rng);
    checkRadixValueWithIndex<UInt64>(rng);
    checkRadixValueWithIndex<Float64>(rng);
}

TEST(RadixSort, CustomTraitsAndPartSizes)
{
    std::mt19937_64 rng(88888); // NOLINT(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c): deterministic seed for reproducible test failures

    /// Traits without `less`/`greater` (such as `QuantileTDigest::RadixSortTraits`).
    for (size_t n : {0uz, 1uz, 8uz, 32uz, 33uz, 256uz, 4096uz})
    {
        std::vector<RadixTestCentroid> a(n);
        for (size_t i = 0; i < n; ++i)
            a[i] = RadixTestCentroid{static_cast<float>(static_cast<int>(rng() % 32) - 16), static_cast<float>(i)};
        std::vector<RadixTestCentroid> b = a;
        std::stable_sort(b.begin(), b.end(), [](const RadixTestCentroid & x, const RadixTestCentroid & y)
        {
            return RadixSortFloatTransform<UInt32>::forward(bit_cast<UInt32>(x.mean))
                < RadixSortFloatTransform<UInt32>::forward(bit_cast<UInt32>(y.mean));
        });
        RadixSort<RadixTestCentroidTraits>::executeLSD(a.data(), a.size());
        for (size_t i = 0; i < n; ++i)
        {
            ASSERT_EQ(a[i].mean, b[i].mean);
            ASSERT_EQ(a[i].weight, b[i].weight);
        }
    }

    /// Custom `less` on `Element == Key` must not be bypassed by the SIMD small-sort path in `executeMSD`.
    for (size_t n : {0uz, 1uz, 4uz, 16uz, 32uz, 64uz})
    {
        std::vector<UInt32> a = makeRadixKeys<UInt32>(n, Pattern::Random, rng);
        std::vector<UInt32> b = a;
        std::sort(b.begin(), b.end(), std::greater<UInt32>{});
        RadixSort<RadixTestReverseLessTraits>::executeMSD(a.data(), a.size(), a.size());
        ASSERT_EQ(a, b) << "custom less size=" << n;
    }

    /// Mismatched signed/unsigned traits must preserve the traits' transform bit order.
    for (size_t n : {0uz, 1uz, 4uz, 16uz, 32uz, 64uz})
    {
        std::vector<Int32> a = makeRadixKeys<Int32>(n, Pattern::Random, rng);
        std::vector<Int32> b = a;
        std::sort(b.begin(), b.end(), [](Int32 x, Int32 y) { return static_cast<UInt32>(x) < static_cast<UInt32>(y); });
        RadixSort<RadixSortUIntTraits<Int32>>::executeLSD(a.data(), a.size());
        ASSERT_EQ(a, b) << "mismatched UIntTraits<Int32> size=" << n;

        std::vector<UInt32> c = makeRadixKeys<UInt32>(n, Pattern::Random, rng);
        std::vector<UInt32> d = c;
        std::sort(d.begin(), d.end(), [](UInt32 x, UInt32 y) { return static_cast<Int32>(x) < static_cast<Int32>(y); });
        RadixSort<RadixSortIntTraits<UInt32>>::executeLSD(c.data(), c.size());
        ASSERT_EQ(c, d) << "mismatched IntTraits<UInt32> size=" << n;
    }

    /// Custom `PART_SIZE_BITS = 11` (`HISTOGRAM_SIZE = 2048 > 256`) uses the heap-histogram fallback cleanly.
    for (size_t n : {0uz, 1uz, 64uz, 65uz, 512uz, 4096uz})
    {
        std::vector<UInt64> input = makeRadixKeys<UInt64>(n, Pattern::Random, rng);
        std::vector<UInt64> expected = input;
        std::sort(expected.begin(), expected.end());

        std::vector<UInt64> lsd = input;
        RadixSort<RadixTestCustomBitsTraits<11>>::executeLSD(lsd.data(), lsd.size());
        ASSERT_EQ(lsd, expected);

        std::vector<UInt64> msd = input;
        RadixSort<RadixTestCustomBitsTraits<11>>::executeMSD(msd.data(), msd.size(), msd.size());
        ASSERT_EQ(msd, expected);
    }
}
