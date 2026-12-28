#include <gtest/gtest.h>

#include <Common/PODArray.h>
#include <Common/PaddedSpan.h>

#include <type_traits>

#include <unistd.h>

using namespace DB;


TEST(Common, PODArrayBasicMove)
{
    using namespace DB;

    static constexpr size_t initial_bytes = 32;
    using Array = PODArray<UInt64, initial_bytes,
        AllocatorWithStackMemory<Allocator<false>, initial_bytes>>;

    {
        Array arr;
        Array arr2;
        arr2 = std::move(arr);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);

        Array arr2;

        arr2 = std::move(arr);

        ASSERT_EQ(arr2.size(), 3);
        ASSERT_EQ(arr2[0], 1);
        ASSERT_EQ(arr2[1], 2);
        ASSERT_EQ(arr2[2], 3);

        arr = std::move(arr2);

        ASSERT_EQ(arr.size(), 3);
        ASSERT_EQ(arr[0], 1);
        ASSERT_EQ(arr[1], 2);
        ASSERT_EQ(arr[2], 3);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);
        arr.push_back(4);
        arr.push_back(5);

        Array arr2;

        arr2 = std::move(arr);

        ASSERT_EQ(arr2.size(), 5);
        ASSERT_EQ(arr2[0], 1);
        ASSERT_EQ(arr2[1], 2);
        ASSERT_EQ(arr2[2], 3);
        ASSERT_EQ(arr2[3], 4);
        ASSERT_EQ(arr2[4], 5);

        arr = std::move(arr2);

        ASSERT_EQ(arr.size(), 5);
        ASSERT_EQ(arr[0], 1);
        ASSERT_EQ(arr[1], 2);
        ASSERT_EQ(arr[2], 3);
        ASSERT_EQ(arr[3], 4);
        ASSERT_EQ(arr[4], 5);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);

        Array arr2;

        arr2.push_back(4);
        arr2.push_back(5);
        arr2.push_back(6);
        arr2.push_back(7);

        arr2 = std::move(arr);

        ASSERT_EQ(arr2.size(), 3);
        ASSERT_EQ(arr2[0], 1);
        ASSERT_EQ(arr2[1], 2);
        ASSERT_EQ(arr2[2], 3);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);

        Array arr2;

        arr2.push_back(4);
        arr2.push_back(5);
        arr2.push_back(6);
        arr2.push_back(7);
        arr2.push_back(8);

        arr = std::move(arr2);

        ASSERT_EQ(arr.size(), 5);
        ASSERT_EQ(arr[0], 4);
        ASSERT_EQ(arr[1], 5);
        ASSERT_EQ(arr[2], 6);
        ASSERT_EQ(arr[3], 7);
        ASSERT_EQ(arr[4], 8);
    }
}


TEST(Common, PODArrayBasicSwap)
{
    using namespace DB;

    static constexpr size_t initial_bytes = 32;
    using Array = PODArray<UInt64, initial_bytes,
        AllocatorWithStackMemory<Allocator<false>, initial_bytes>>;

    {
        Array arr;
        Array arr2;
        arr.swap(arr2);
        arr2.swap(arr);
    }

    {
        Array arr;

        Array arr2;

        arr2.push_back(1);
        arr2.push_back(2);
        arr2.push_back(3);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 3);
        ASSERT_TRUE(arr[0] == 1);
        ASSERT_TRUE(arr[1] == 2);
        ASSERT_TRUE(arr[2] == 3);

        ASSERT_TRUE(arr2.empty());

        arr.swap(arr2);

        ASSERT_TRUE(arr.empty());

        ASSERT_TRUE(arr2.size() == 3);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);
        ASSERT_TRUE(arr2[2] == 3);
    }

    {
        Array arr;

        Array arr2;

        arr2.push_back(1);
        arr2.push_back(2);
        arr2.push_back(3);
        arr2.push_back(4);
        arr2.push_back(5);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 5);
        ASSERT_TRUE(arr[0] == 1);
        ASSERT_TRUE(arr[1] == 2);
        ASSERT_TRUE(arr[2] == 3);
        ASSERT_TRUE(arr[3] == 4);
        ASSERT_TRUE(arr[4] == 5);

        ASSERT_TRUE(arr2.empty());

        arr.swap(arr2);

        ASSERT_TRUE(arr.empty());

        ASSERT_TRUE(arr2.size() == 5);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);
        ASSERT_TRUE(arr2[2] == 3);
        ASSERT_TRUE(arr2[3] == 4);
        ASSERT_TRUE(arr2[4] == 5);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);

        Array arr2;

        arr2.push_back(4);
        arr2.push_back(5);
        arr2.push_back(6);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 3);
        ASSERT_TRUE(arr[0] == 4);
        ASSERT_TRUE(arr[1] == 5);
        ASSERT_TRUE(arr[2] == 6);

        ASSERT_TRUE(arr2.size() == 3);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);
        ASSERT_TRUE(arr2[2] == 3);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 3);
        ASSERT_TRUE(arr[0] == 1);
        ASSERT_TRUE(arr[1] == 2);
        ASSERT_TRUE(arr[2] == 3);

        ASSERT_TRUE(arr2.size() == 3);
        ASSERT_TRUE(arr2[0] == 4);
        ASSERT_TRUE(arr2[1] == 5);
        ASSERT_TRUE(arr2[2] == 6);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);

        Array arr2;

        arr2.push_back(3);
        arr2.push_back(4);
        arr2.push_back(5);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 3);
        ASSERT_TRUE(arr[0] == 3);
        ASSERT_TRUE(arr[1] == 4);
        ASSERT_TRUE(arr[2] == 5);

        ASSERT_TRUE(arr2.size() == 2);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 2);
        ASSERT_TRUE(arr[0] == 1);
        ASSERT_TRUE(arr[1] == 2);

        ASSERT_TRUE(arr2.size() == 3);
        ASSERT_TRUE(arr2[0] == 3);
        ASSERT_TRUE(arr2[1] == 4);
        ASSERT_TRUE(arr2[2] == 5);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);

        Array arr2;

        arr2.push_back(4);
        arr2.push_back(5);
        arr2.push_back(6);
        arr2.push_back(7);
        arr2.push_back(8);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 5);
        ASSERT_TRUE(arr[0] == 4);
        ASSERT_TRUE(arr[1] == 5);
        ASSERT_TRUE(arr[2] == 6);
        ASSERT_TRUE(arr[3] == 7);
        ASSERT_TRUE(arr[4] == 8);

        ASSERT_TRUE(arr2.size() == 3);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);
        ASSERT_TRUE(arr2[2] == 3);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 3);
        ASSERT_TRUE(arr[0] == 1);
        ASSERT_TRUE(arr[1] == 2);
        ASSERT_TRUE(arr[2] == 3);

        ASSERT_TRUE(arr2.size() == 5);
        ASSERT_TRUE(arr2[0] == 4);
        ASSERT_TRUE(arr2[1] == 5);
        ASSERT_TRUE(arr2[2] == 6);
        ASSERT_TRUE(arr2[3] == 7);
        ASSERT_TRUE(arr2[4] == 8);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);
        arr.push_back(4);
        arr.push_back(5);

        Array arr2;

        arr2.push_back(6);
        arr2.push_back(7);
        arr2.push_back(8);
        arr2.push_back(9);
        arr2.push_back(10);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 5);
        ASSERT_TRUE(arr[0] == 6);
        ASSERT_TRUE(arr[1] == 7);
        ASSERT_TRUE(arr[2] == 8);
        ASSERT_TRUE(arr[3] == 9);
        ASSERT_TRUE(arr[4] == 10);

        ASSERT_TRUE(arr2.size() == 5);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);
        ASSERT_TRUE(arr2[2] == 3);
        ASSERT_TRUE(arr2[3] == 4);
        ASSERT_TRUE(arr2[4] == 5);

        arr.swap(arr2);

        ASSERT_TRUE(arr.size() == 5);
        ASSERT_TRUE(arr[0] == 1);
        ASSERT_TRUE(arr[1] == 2);
        ASSERT_TRUE(arr[2] == 3);
        ASSERT_TRUE(arr[3] == 4);
        ASSERT_TRUE(arr[4] == 5);

        ASSERT_TRUE(arr2.size() == 5);
        ASSERT_TRUE(arr2[0] == 6);
        ASSERT_TRUE(arr2[1] == 7);
        ASSERT_TRUE(arr2[2] == 8);
        ASSERT_TRUE(arr2[3] == 9);
        ASSERT_TRUE(arr2[4] == 10);
    }
}

TEST(Common, PODArrayBasicSwapMoveConstructor)
{
    static constexpr size_t initial_bytes = 32;
    using Array = PODArray<UInt64, initial_bytes,
        AllocatorWithStackMemory<Allocator<false>, initial_bytes>>;

    {
        Array arr;
        Array arr2{std::move(arr)};
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);

        Array arr2{std::move(arr)};

        ASSERT_TRUE(arr.empty()); // NOLINT

        ASSERT_TRUE(arr2.size() == 3);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);
        ASSERT_TRUE(arr2[2] == 3);
    }

    {
        Array arr;

        arr.push_back(1);
        arr.push_back(2);
        arr.push_back(3);
        arr.push_back(4);
        arr.push_back(5);

        Array arr2{std::move(arr)};

        ASSERT_TRUE(arr.empty()); // NOLINT

        ASSERT_TRUE(arr2.size() == 5);
        ASSERT_TRUE(arr2[0] == 1);
        ASSERT_TRUE(arr2[1] == 2);
        ASSERT_TRUE(arr2[2] == 3);
        ASSERT_TRUE(arr2[3] == 4);
        ASSERT_TRUE(arr2[4] == 5);
    }
}

TEST(Common, PODArrayInsert)
{
    {
        std::string str = "test_string_abacaba";
        PODArray<char> chars;
        chars.insert(chars.end(), str.begin(), str.end());
        EXPECT_EQ(str, std::string(chars.data(), chars.size()));

        std::string insert_in_the_middle = "insert_in_the_middle";
        auto pos = str.size() / 2;
        str.insert(str.begin() + pos, insert_in_the_middle.begin(), insert_in_the_middle.end());
        chars.insert(chars.begin() + pos, insert_in_the_middle.begin(), insert_in_the_middle.end());
        EXPECT_EQ(str, std::string(chars.data(), chars.size()));

        std::string insert_with_resize;
        insert_with_resize.reserve(chars.capacity() * 2);
        char cur_char = 'a';
        while (insert_with_resize.size() < insert_with_resize.capacity())
        {
            insert_with_resize += cur_char;
            if (cur_char == 'z')
                cur_char = 'a';
            else
                ++cur_char;
        }
        str.insert(str.begin(), insert_with_resize.begin(), insert_with_resize.end());
        chars.insert(chars.begin(), insert_with_resize.begin(), insert_with_resize.end());
        EXPECT_EQ(str, std::string(chars.data(), chars.size()));
    }
    {
        PODArray<UInt64> values;
        PODArray<UInt64> values_to_insert;

        for (size_t i = 0; i < 120; ++i)
            values.emplace_back(i);

        values.insert(values.begin() + 1, values_to_insert.begin(), values_to_insert.end());
        ASSERT_EQ(values.size(), 120);

        values_to_insert.emplace_back(0);
        values_to_insert.emplace_back(1);

        values.insert(values.begin() + 1, values_to_insert.begin(), values_to_insert.end());
        ASSERT_EQ(values.size(), 122);

        values_to_insert.clear();
        for (size_t i = 0; i < 240; ++i)
            values_to_insert.emplace_back(i);

        values.insert(values.begin() + 1, values_to_insert.begin(), values_to_insert.end());
        ASSERT_EQ(values.size(), 362);
    }
}

TEST(Common, PODArrayInsertFromItself)
{
    {
        PaddedPODArray<UInt64> array { 1 };

        for (size_t i = 0; i < 3; ++i)
            array.insertFromItself(array.begin(), array.end());

        PaddedPODArray<UInt64> expected {1,1,1,1,1,1,1,1};
        ASSERT_EQ(array,expected);
    }
}

TEST(Common, PODArrayAssign)
{
    {
        PaddedPODArray<UInt64> array;
        array.push_back(1);
        array.push_back(2);

        array.assign({1, 2, 3});

        ASSERT_EQ(array.size(), 3);
        ASSERT_EQ(array, PaddedPODArray<UInt64>({1, 2, 3}));
    }
    {
        PaddedPODArray<UInt64> array;
        array.push_back(1);
        array.push_back(2);

        array.assign({});

        ASSERT_TRUE(array.empty());
    }
    {
        PaddedPODArray<UInt64> array;
        array.assign({});

        ASSERT_TRUE(array.empty());
    }
}

TEST(Common, PODNoOverallocation)
{
    /// Check that PaddedPODArray allocates for smaller number of elements than the power of two due to padding.
    /// NOTE: It's Ok to change these numbers if you will modify initial size or padding.

    PaddedPODArray<char> chars;
    std::vector<size_t> capacities;

    size_t prev_capacity = 0;
    for (size_t i = 0; i < 1000000; ++i)
    {
        chars.emplace_back();
        if (chars.capacity() != prev_capacity)
        {
            prev_capacity = chars.capacity();
            capacities.emplace_back(prev_capacity);
        }
    }

    EXPECT_EQ(capacities, (std::vector<size_t>{3961, 8057, 16249, 32633, 65401, 130937, 262009, 524153, 1048441}));
}

template <size_t size>
struct ItemWithSize
{
    char v[size] {};
};

TEST(Common, PODInsertElementSizeNotMultipleOfLeftPadding)
{
    using ItemWith24Size = ItemWithSize<24>;
    PaddedPODArray<ItemWith24Size> arr1_initially_empty;

    size_t items_to_insert_size = 120000;

    for (size_t test = 0; test < items_to_insert_size; ++test)
        arr1_initially_empty.emplace_back();

    EXPECT_EQ(arr1_initially_empty.size(), items_to_insert_size);

    PaddedPODArray<ItemWith24Size> arr2_initially_nonempty;

    for (size_t test = 0; test < items_to_insert_size; ++test)
        arr2_initially_nonempty.emplace_back();

    EXPECT_EQ(arr1_initially_empty.size(), items_to_insert_size);
}

TEST(Common, PODErase)
{
    {
        PaddedPODArray<UInt64> items {0,1,2,3,4,5,6,7,8,9};
        PaddedPODArray<UInt64> expected;
        expected = {0,1,2,3,4,5,6,7,8,9};

        items.erase(items.begin(), items.begin());
        EXPECT_EQ(items, expected);

        items.erase(items.end(), items.end());
        EXPECT_EQ(items, expected);
    }
    {
        PaddedPODArray<UInt64> actual {0,1,2,3,4,5,6,7,8,9};
        PaddedPODArray<UInt64> expected;

        expected = {0,1,4,5,6,7,8,9};
        actual.erase(actual.begin() + 2, actual.begin() + 4);
        EXPECT_EQ(actual, expected);

        expected = {0,1,4};
        actual.erase(actual.begin() + 3, actual.end());
        EXPECT_EQ(actual, expected);

        expected = {};
        actual.erase(actual.begin(), actual.end());
        EXPECT_EQ(actual, expected);

        for (size_t i = 0; i < 10; ++i)
            actual.emplace_back(static_cast<UInt64>(i));

        expected = {0,1,4,5,6,7,8,9};
        actual.erase(actual.begin() + 2, actual.begin() + 4);
        EXPECT_EQ(actual, expected);

        expected = {0,1,4};
        actual.erase(actual.begin() + 3, actual.end());
        EXPECT_EQ(actual, expected);

        expected = {};
        actual.erase(actual.begin(), actual.end());
        EXPECT_EQ(actual, expected);
    }
    {
        PaddedPODArray<UInt64> actual {0,1,2,3,4,5,6,7,8,9};
        PaddedPODArray<UInt64> expected;

        expected = {1,2,3,4,5,6,7,8,9};
        actual.erase(actual.begin());
        EXPECT_EQ(actual, expected);
    }
}

namespace
{

UInt64 sumOfSizes(PaddedSpan<const UInt64> offsets)
{
    UInt64 res = 0;
    for (ssize_t i = 0; i < static_cast<ssize_t>(offsets.size()); ++i)
        res += offsets[i] - offsets[i - 1];
    return res;
}

template <typename T>
size_t sizeOfDeducedElement(PaddedSpan<const T>)
{
    return sizeof(T);
}

/// A span of mutable elements cannot be created from a constant array, and a span cannot be created from an array without padding.
static_assert(std::is_convertible_v<const PaddedPODArray<UInt64> &, PaddedSpan<const UInt64>>);
static_assert(std::is_convertible_v<PaddedPODArray<UInt64> &, PaddedSpan<const UInt64>>);
static_assert(std::is_convertible_v<PaddedPODArray<UInt64> &, PaddedSpan<UInt64>>);
static_assert(std::is_convertible_v<PaddedSpan<UInt64>, PaddedSpan<const UInt64>>);
static_assert(!std::is_convertible_v<const PaddedPODArray<UInt64> &, PaddedSpan<UInt64>>);
static_assert(!std::is_convertible_v<PaddedSpan<const UInt64>, PaddedSpan<UInt64>>);
static_assert(!std::is_convertible_v<const PODArray<UInt64> &, PaddedSpan<const UInt64>>);
static_assert(!std::is_convertible_v<const PaddedPODArray<UInt32> &, PaddedSpan<const UInt64>>);

/// It is passed in two registers.
static_assert(std::is_trivially_copyable_v<PaddedSpan<const UInt64>>);
static_assert(sizeof(PaddedSpan<const UInt64>) == 2 * sizeof(void *));

}

TEST(Common, PaddedSpan)
{
    {
        /// An empty array has the padding as well: the -1th element can be read, and it is zero.
        PaddedPODArray<UInt64> arr;
        PaddedSpan<const UInt64> span = arr;

        EXPECT_TRUE(span.empty());
        EXPECT_EQ(span.size(), 0);
        EXPECT_EQ(span.data(), arr.data());
        EXPECT_EQ(span.begin(), span.end());
        EXPECT_EQ(span[-1], 0);
        /// Same as in the array, `back` of an empty span is the -1th element.
        EXPECT_EQ(arr.back(), 0);
        EXPECT_EQ(&span.back(), &arr.back());
        EXPECT_EQ(sumOfSizes(arr), 0);
    }

    {
        PaddedPODArray<UInt64> arr{3, 5, 10};
        const PaddedPODArray<UInt64> & const_arr = arr;

        PaddedSpan<const UInt64> span = const_arr;

        EXPECT_FALSE(span.empty());
        EXPECT_EQ(span.size(), 3);
        EXPECT_EQ(span.data(), arr.data());
        EXPECT_EQ(span.begin(), arr.begin());
        EXPECT_EQ(span.end(), arr.end());
        EXPECT_EQ(span.cbegin(), arr.cbegin());
        EXPECT_EQ(span.cend(), arr.cend());
        EXPECT_EQ(span.front(), 3);
        EXPECT_EQ(span.back(), 10);
        EXPECT_EQ(span[-1], 0);
        EXPECT_EQ(span[1], 5);
        EXPECT_EQ(&span[3], arr.end());

        UInt64 sum = 0;
        for (auto x : span)
            sum += x;
        EXPECT_EQ(sum, 18);

        /// An array is passed where a span is expected.
        EXPECT_EQ(sumOfSizes(arr), 10);
        EXPECT_EQ(sumOfSizes(const_arr), 10);
        EXPECT_EQ(sumOfSizes(span), 10);

        /// The type of elements is deduced from a span, and `PaddedSpan(array)` is a span of constant elements.
        EXPECT_EQ(sizeOfDeducedElement(span), sizeof(UInt64));
        EXPECT_EQ(sizeOfDeducedElement(PaddedSpan(arr)), sizeof(UInt64));
        EXPECT_EQ(sizeOfDeducedElement(PaddedSpan(const_arr)), sizeof(UInt64));
        static_assert(std::is_same_v<decltype(PaddedSpan(arr)), PaddedSpan<const UInt64>>);
        static_assert(std::is_same_v<decltype(PaddedSpan(span)), PaddedSpan<const UInt64>>);

        /// The data can be copied from a span into an array.
        PaddedPODArray<UInt64> copy;
        copy.insert(span.begin(), span.end());
        EXPECT_EQ(copy, arr);
    }

    {
        /// A span of mutable elements allows changing the elements, but not the size of the array.
        PaddedPODArray<UInt8> arr{1, 2, 3};
        PaddedSpan<UInt8> span = arr;

        span[0] = 10;
        span.back() = 30;
        for (auto & x : span)
            ++x;

        EXPECT_EQ(arr, (PaddedPODArray<UInt8>{11, 3, 31}));

        PaddedSpan<const UInt8> const_span = span;
        EXPECT_EQ(const_span.data(), arr.data());
        EXPECT_EQ(const_span.size(), 3);
    }

    {
        /// The allocator and the initial size of the array do not matter.
        PaddedPODArray<UInt64, 64, Allocator<true>> arr{1, 3};
        EXPECT_EQ(sumOfSizes(arr), 3);
    }
}

TEST(Common, PODArrayGuards)
{
    /// The guards do not change the padding that is available to the callers.
    EXPECT_EQ(PaddedPODArray<UInt8>::pad_right, 63);
    EXPECT_EQ(PaddedPODArray<UInt64>::pad_right, 64);
    EXPECT_EQ(PaddedPODArray<UInt8>::left_guard_size, 8);
    EXPECT_EQ(PaddedPODArray<ItemWithSize<16>>::left_guard_size, 8);
    EXPECT_EQ(PaddedPODArray<UInt8>::right_guard_size, 8);
    EXPECT_EQ(PaddedPODArray<ItemWithSize<16>>::right_guard_size, 16);
    EXPECT_EQ(PODArray<UInt8>::left_guard_size, 0);
    EXPECT_EQ(PODArray<UInt8>::right_guard_size, 0);

    /// Writing to the whole right padding is allowed, also when the array is full, and across reallocations.
    PaddedPODArray<UInt8> arr;
    for (size_t i = 0; i < 100000; ++i)
    {
        arr.push_back(UInt8{1});
        if (arr.size() == arr.capacity())
            memset(arr.data() + arr.size(), 0xFF, PaddedPODArray<UInt8>::pad_right);
    }
    arr.shrink_to_fit();
    memset(arr.data() + arr.size(), 0xFF, PaddedPODArray<UInt8>::pad_right);

    PaddedPODArray<UInt8> other(size_t{10}, UInt8{2});
    arr.swap(other);
    EXPECT_EQ(arr.size(), 10);
    EXPECT_EQ(other.size(), 100000);
}

TEST(Common, PODArrayElementMinusOneZeroedOnGrowth)
{
    /// Only the word of the element -1 next to the elements is checked. A damaged byte before it is not found,
    /// but it does not stay in the element -1 when the array grows.
    using Array = PaddedPODArray<ItemWithSize<16>>;
    Array arr(size_t{1});
    reinterpret_cast<volatile char *>(arr.data())[-16] = 1;
    arr.reserve_exact(arr.capacity() + 1);

    const char * element_minus_one = reinterpret_cast<const char *>(arr.data()) - sizeof(ItemWithSize<16>);
    for (size_t i = 0; i < sizeof(ItemWithSize<16>); ++i)
        EXPECT_EQ(element_minus_one[i], 0) << "byte " << i;
}

TEST(CommonDeathTest, PODArrayLeftGuard)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";

    /// A write to the element -1, which is zero.
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt64> arr(size_t{10}, UInt64{1});
            volatile UInt64 * data = arr.data();
            data[-1] = 1;
        },
        "the guard before the beginning of a PODArray is damaged");

    /// A write before the element -1. ASan cannot poison these bytes, because they share its 8-byte granule with the element -1.
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt8> arr(size_t{10}, UInt8{1});
            volatile UInt8 * data = arr.data();
            data[-3] = 1;
        },
        "the guard before the beginning of a PODArray is damaged");

    /// The guard is not zero, so that a write of zeros is found as well.
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt8> arr(size_t{10}, UInt8{1});
            volatile UInt8 * data = arr.data();
            data[-3] = 0;
        },
        "the guard before the beginning of a PODArray is damaged");

    /// The guard of an array of words is a whole granule of ASan, which reports the write itself.
#if defined(ADDRESS_SANITIZER)
    const char * message = "container-overflow";
#else
    const char * message = "the guard before the beginning of a PODArray is damaged";
#endif
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt64> arr(size_t{10}, UInt64{1});
            volatile UInt64 * data = arr.data();
            data[-2] = 0;
        },
        message);

    /// The guard is checked when the array grows as well.
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt8> arr(size_t{10}, UInt8{1});
            volatile UInt8 * data = arr.data();
            data[-2] = 1;
            arr.resize(100000);
            /// `_exit` skips the destructor, which would find the guard too.
            _exit(0);
        },
        "the guard before the beginning of a PODArray is damaged");
}

TEST(CommonDeathTest, PODArrayRightGuard)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";

    /// The first byte after the right padding of a full array. ASan reports the write itself.
#if defined(ADDRESS_SANITIZER)
    const char * message = "container-overflow";
#else
    const char * message = "the guard after the end of a PODArray is damaged";
#endif
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt8> arr;
            arr.resize(100);
            arr.resize(arr.capacity());
            volatile UInt8 * data = arr.data();
            data[arr.size() + PaddedPODArray<UInt8>::pad_right] = 1;
        },
        message);

    /// The capacity is a whole number of elements, and the guard follows the padding of the last one,
    /// also when the elements do not fill the storage.
    EXPECT_DEATH(
        {
            using Array = PaddedPODArray<ItemWithSize<24>>;
            Array arr;
            arr.reserve(1);
            arr.resize(arr.capacity());
            volatile char * data = reinterpret_cast<char *>(arr.data());
            data[arr.size() * sizeof(ItemWithSize<24>) + Array::pad_right] = 1;
        },
        message);
}

TEST(CommonDeathTest, PODArrayGuardsOfInlineArray)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";

    using Array = PODArray<UInt64, 256, AllocatorWithStackMemory<Allocator<false>, 256, alignof(UInt64)>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;

#if defined(ADDRESS_SANITIZER)
    const char * left_message = "container-overflow";
    const char * right_message = "container-overflow";
#else
    const char * left_message = "the guard before the beginning of a PODArray is damaged";
    const char * right_message = "the guard after the end of a PODArray is damaged";
#endif

    /// The inline storage is left behind when the array is moved or swapped, so its guards are checked then.
    /// `_exit` skips the destructors, which would find the guard too.
    EXPECT_DEATH(
        {
            Array arr;
            arr.push_back(1);
            volatile UInt64 * data = arr.data();
            data[-2] = 1;
            Array moved(std::move(arr));
            _exit(0);
        },
        left_message);

    EXPECT_DEATH(
        {
            Array arr;
            arr.push_back(1);
            Array on_heap;
            on_heap.resize(1000);
            volatile UInt64 * data = arr.data();
            data[-2] = 1;
            arr.swap(on_heap);
            _exit(0);
        },
        left_message);

    /// The right guards of two inline arrays are written anew by a swap.
    EXPECT_DEATH(
        {
            Array lhs;
            lhs.push_back(1);
            Array rhs;
            rhs.push_back(2);
            volatile char * data = reinterpret_cast<char *>(lhs.data());
            data[lhs.capacity() * sizeof(UInt64) + Array::pad_right] = 1;
            lhs.swap(rhs);
            _exit(0);
        },
        right_message);
}

TEST(Common, PODArrayGuardsWithZeroingAllocator)
{
    /// The elements that a zeroing allocator adds are zero: the guard of the smaller storage does not stay among them.
    PaddedPODArray<UInt64, 4096, Allocator<true>> arr;
    arr.resize(1);
    arr[0] = 1;

    for (size_t size : {64, 1000, 100000})
    {
        arr.resize(size);
        for (size_t i = 1; i < size; ++i)
            ASSERT_EQ(arr[i], 0) << "element " << i << " of " << size;
    }

    /// A swap of two inline arrays exchanges their capacities without a reallocation.
    using InlineArray = PODArray<UInt64, 512, AllocatorWithStackMemory<Allocator<true>, 512, alignof(UInt64)>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
    InlineArray small;
    InlineArray large;
    small.reserve_exact(1);
    large.reserve_exact(16);
    small.swap(large);
    ASSERT_EQ(small.capacity(), 16);

    small.resize(16);
    for (size_t i = 0; i < 16; ++i)
        ASSERT_EQ(small[i], 0) << "element " << i;
}

TEST(Common, PODArrayWithStackMemoryShrinkFromHeap)
{
    using Array = PODArrayWithStackMemory<UInt64, 64>;
    auto in_stack_memory = [](const Array & arr)
    {
        const char * data = reinterpret_cast<const char *>(arr.data());
        const char * object = reinterpret_cast<const char *>(&arr);
        return data >= object && data < object + sizeof(arr);
    };

    Array arr;
    for (UInt64 i = 0; i < 100; ++i)
        arr.push_back(i);
    ASSERT_FALSE(in_stack_memory(arr));

    /// The heap memory is freed when the elements move back to the stack memory, rather than leaked.
    arr.resize(3);
    arr.shrink_to_fit();
    ASSERT_TRUE(in_stack_memory(arr));
    EXPECT_EQ(arr, (Array{0, 1, 2}));

    for (UInt64 i = 3; i < 100; ++i)
        arr.push_back(i);
    ASSERT_FALSE(in_stack_memory(arr));
    for (UInt64 i = 0; i < 100; ++i)
        ASSERT_EQ(arr[i], i);
}
