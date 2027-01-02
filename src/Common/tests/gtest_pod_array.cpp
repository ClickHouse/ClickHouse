#include <gtest/gtest.h>

#include <Common/PODArray.h>
#include <Common/PaddedSpan.h>

#include <type_traits>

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

    EXPECT_EQ(capacities, (std::vector<size_t>{3969, 8065, 16257, 32641, 65409, 130945, 262017, 524161, 1048449}));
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

namespace
{

/// Owns the memory that the arrays of the test borrow, and tells when it is released.
struct TestMemoryHolder final : public IBorrowedMemoryHolder
{
    TestMemoryHolder(PaddedPODArray<UInt64> && array_, bool & released_) : array(std::move(array_)), released(released_) {}
    ~TestMemoryHolder() override { released = true; }

    PaddedPODArray<UInt64> array;
    bool & released;
};

/// The holder of borrowed memory is the only thing that an array that can borrow has more than another one.
static_assert(sizeof(PaddedPODArray<UInt64>) == sizeof(PODArray<UInt64>) + sizeof(void *));
static_assert(sizeof(PaddedPODArray<UInt64, 4096, Allocator<true>>) == sizeof(PODArray<UInt64>));

}

TEST(Common, PODArrayBorrow)
{
    static constexpr size_t source_size = 1000;
    static constexpr size_t start = 100;
    static constexpr size_t length = 200;

    bool released = false;
    const UInt64 * source_data = nullptr;
    BorrowedMemoryHolderPtr holder;
    {
        PaddedPODArray<UInt64> source;
        for (size_t i = 0; i < source_size; ++i)
            source.push_back(i);
        source_data = source.data();
        holder = new TestMemoryHolder(std::move(source), released);
    }

    auto borrow = [&]
    {
        PaddedPODArray<UInt64> arr{1, 2, 3};
        arr.borrow(source_data + start, length, holder);
        return arr;
    };

    /// The elements [0, `size`) of the array are the borrowed ones, and whatever the test did to the array, the source is intact.
    auto check = [&](const PaddedPODArray<UInt64> & arr, size_t size)
    {
        ASSERT_GE(arr.size(), size);
        for (size_t i = 0; i < size; ++i)
            ASSERT_EQ(arr[i], start + i);
        for (size_t i = 0; i < source_size; ++i)
            ASSERT_EQ(source_data[i], i);
    };

    {
        /// The array refers to the memory instead of copying it, and it has no capacity.
        auto arr = borrow();
        EXPECT_TRUE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length);
        EXPECT_EQ(arr.capacity(), 0);
        EXPECT_EQ(arr.data(), source_data + start);
        EXPECT_EQ(arr.getBorrowedMemoryHolder(), holder);
        check(arr, length);

        /// It counts the memory of the elements that it refers to as allocated: whoever holds the array
        /// keeps that memory in use. It has no capacity and no paddings of its own.
        EXPECT_EQ(arr.allocated_bytes(), length * sizeof(UInt64));

        /// A span of it is like a span of any other array.
        PaddedSpan<const UInt64> span = arr;
        EXPECT_EQ(span.data(), source_data + start);
        EXPECT_EQ(span.size(), length);

        /// Nothing to give back.
        arr.shrink_to_fit();
        EXPECT_TRUE(arr.isBorrowed());
        EXPECT_EQ(arr.data(), source_data + start);
    }

    {
        /// Appending copies the elements to memory of the array's own.
        auto arr = borrow();
        arr.push_back(7);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.getBorrowedMemoryHolder(), nullptr);
        EXPECT_NE(arr.data(), source_data + start);
        EXPECT_EQ(arr.size(), length + 1);
        EXPECT_EQ(arr[length], 7);
        /// The element before the first one is zero, as in any array, not what precedes the borrowed memory.
        EXPECT_EQ(arr[-1], 0);
        check(arr, length);

        /// And then it is an ordinary array.
        for (size_t i = 0; i < 10000; ++i)
            arr.push_back(i);
        arr[0] = 1;
        EXPECT_EQ(arr.size(), length + 10001);
        check(arr, 0);
    }

    {
        /// So does `emplace_back`.
        auto arr = borrow();
        arr.emplace_back(7);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_NE(arr.data(), source_data + start);
        EXPECT_EQ(arr.size(), length + 1);
        EXPECT_EQ(arr[length], 7);
        check(arr, length);
    }

    {
        /// An array that has shrunk still refers to the memory, and has no capacity for what it has lost.
        auto arr = borrow();
        arr.pop_back();
        EXPECT_TRUE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length - 1);
        EXPECT_EQ(arr.allocated_bytes(), (length - 1) * sizeof(UInt64));
        arr.resize_assume_reserved(10);
        EXPECT_TRUE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), 10);
        EXPECT_EQ(arr.capacity(), 0);
        EXPECT_EQ(arr.data(), source_data + start);

        arr.push_back(7);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), 11);
        EXPECT_EQ(arr[10], 7);
        check(arr, 10);
    }

    {
        /// `resize` reserves, so it copies the elements even if the array shrinks.
        auto arr = borrow();
        arr.resize(10);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), 10);
        check(arr, 10);
    }

    {
        auto arr = borrow();
        arr.clear();
        EXPECT_TRUE(arr.empty());
        arr.push_back(7);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr, (PaddedPODArray<UInt64>{7}));
        check(arr, 0);
    }

    {
        auto arr = borrow();
        arr.reserve(1);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length);
        EXPECT_GE(arr.capacity(), length);
        /// The memory of an array that owns it is counted by its capacity, as before.
        EXPECT_EQ(arr.allocated_bytes(), arr.capacity() * sizeof(UInt64) + PaddedPODArray<UInt64>::pad_left + PaddedPODArray<UInt64>::pad_right);
        check(arr, length);
    }

    {
        auto arr = borrow();
        arr.resize(length + 100);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length + 100);
        check(arr, length);
    }

    {
        auto arr = borrow();
        arr.resize_fill(length + 100, 7);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr[length], 7);
        EXPECT_EQ(arr.back(), 7);
        check(arr, length);
    }

    {
        /// What has to be called before the elements are modified in place.
        auto arr = borrow();
        arr.makeOwned();
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length);
        check(arr, length);
        for (auto & x : arr)
            x = 0;
        check(arr, 0);

        /// Nothing to do for an array that owns its memory.
        const UInt64 * data = arr.data();
        arr.makeOwned();
        EXPECT_EQ(arr.data(), data);
    }

    {
        /// `erase` moves the elements, so it copies them first.
        auto arr = borrow();
        arr.erase(arr.begin() + 1, arr.begin() + 3);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length - 2);
        EXPECT_EQ(arr[0], start);
        EXPECT_EQ(arr[1], start + 3);
        EXPECT_EQ(arr.back(), start + length - 1);
        check(arr, 1);
    }

    {
        const UInt64 values[] = {1, 2, 3};

        auto arr = borrow();
        arr.insert(std::begin(values), std::end(values));
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length + 3);
        EXPECT_EQ(arr.back(), 3);
        check(arr, length);

        arr = borrow();
        arr.insert(arr.begin() + 1, std::begin(values), std::end(values));
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length + 3);
        EXPECT_EQ(arr[1], 1);
        EXPECT_EQ(arr[4], start + 1);
        EXPECT_EQ(arr.back(), start + length - 1);
        check(arr, 1);

        arr = borrow();
        arr.insertFromItself(arr.begin() + 1, arr.begin() + 3);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr.size(), length + 2);
        EXPECT_EQ(arr[length], start + 1);
        EXPECT_EQ(arr[length + 1], start + 2);
        check(arr, length);

        arr = borrow();
        arr.assign(std::begin(values), std::end(values));
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr, (PaddedPODArray<UInt64>{1, 2, 3}));
        check(arr, 0);

        arr = borrow();
        arr.assign(static_cast<size_t>(5), static_cast<UInt64>(7));
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr, (PaddedPODArray<UInt64>{7, 7, 7, 7, 7}));
        check(arr, 0);
    }

    {
        /// `swap` and the move exchange what keeps the memory alive together with the memory.
        auto arr = borrow();
        PaddedPODArray<UInt64> other{1, 2, 3};
        arr.swap(other);
        EXPECT_FALSE(arr.isBorrowed());
        EXPECT_EQ(arr, (PaddedPODArray<UInt64>{1, 2, 3}));
        EXPECT_TRUE(other.isBorrowed());
        check(other, length);

        PaddedPODArray<UInt64> moved(std::move(other));
        EXPECT_TRUE(moved.isBorrowed());
        check(moved, length);

        PaddedPODArray<UInt64> empty;
        moved.swap(empty);
        EXPECT_TRUE(moved.empty());
        EXPECT_FALSE(moved.isBorrowed());
        EXPECT_TRUE(empty.isBorrowed());
        check(empty, length);
    }

    {
        /// An array can refer to a part of what another array refers to, with the same holder.
        auto arr = borrow();
        PaddedPODArray<UInt64> part;
        part.borrow(arr.data() + 10, 20, arr.getBorrowedMemoryHolder());
        arr.push_back(7);
        EXPECT_TRUE(part.isBorrowed());
        EXPECT_EQ(part.size(), 20);
        EXPECT_EQ(part.data(), source_data + start + 10);
        EXPECT_EQ(part[0], start + 10);

        /// An empty range is not borrowed: the array is an ordinary empty one.
        part.borrow(arr.data(), 0, holder);
        EXPECT_FALSE(part.isBorrowed());
        EXPECT_TRUE(part.empty());
        part.push_back(7);
        EXPECT_EQ(part, (PaddedPODArray<UInt64>{7}));
        check(arr, length);
    }

    {
        /// The memory is released when the last array is done with it: destroyed, or has a copy of its own.
        auto first = borrow();
        auto second = borrow();
        holder.reset();
        EXPECT_FALSE(released);
        first.push_back(7);
        EXPECT_FALSE(released);
        EXPECT_EQ(second[0], start);
        second = PaddedPODArray<UInt64>();
        EXPECT_TRUE(released);
        EXPECT_EQ(first[0], start);
        EXPECT_EQ(first[length], 7);
    }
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
