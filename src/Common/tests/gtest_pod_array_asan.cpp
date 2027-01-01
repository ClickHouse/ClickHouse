#include <base/defines.h> // ADDRESS_SANITIZER

#ifdef ADDRESS_SANITIZER

#include <Common/PODArray.h>
#include <IO/WriteBufferFromVector.h>

#include <gtest/gtest.h>
#include <algorithm>
#include <new>
#include <sanitizer/asan_interface.h>
#include <sanitizer/common_interface_defs.h>
#include <string>
#include <string_view>

using namespace DB;

namespace
{

/// Check that exactly `[data - element, end + pad_right)` of the storage is accessible, or `[data, end + pad_right)`
/// without left padding.
template <typename Array>
void checkAnnotations(const Array & arr)
{
    if (arr.capacity() == 0)
        return;

    using T = typename Array::value_type;
    const char * begin = reinterpret_cast<const char *>(arr.data());
    const char * storage_begin = begin - Array::pad_left;
    const char * used_begin = Array::pad_left ? begin - sizeof(T) : begin;
    const char * used_end = begin + arr.size() * sizeof(T) + Array::pad_right;
    const char * storage_end = begin + arr.capacity() * sizeof(T) + Array::pad_right;
    EXPECT_EQ(__sanitizer_double_ended_contiguous_container_find_bad_address(storage_begin, used_begin, used_end, storage_end), nullptr)
        << "size " << arr.size() << ", capacity " << arr.capacity();
}

template <typename Array>
void checkOperations()
{
    Array arr;
    checkAnnotations(arr);

    for (size_t i = 0; i < 1000; ++i)
    {
        arr.push_back(static_cast<typename Array::value_type>(i));
        checkAnnotations(arr);
    }

    arr.resize(10);
    checkAnnotations(arr);
    arr.resize_fill(20);
    checkAnnotations(arr);
    arr.resize_fill(30, 1);
    checkAnnotations(arr);
    arr.pop_back();
    checkAnnotations(arr);
    arr.erase(arr.begin() + 5, arr.begin() + 10);
    checkAnnotations(arr);

    Array other(size_t{100}, typename Array::value_type{2});
    checkAnnotations(other);
    arr.insert(other.begin(), other.end());
    checkAnnotations(arr);
    arr.insert(arr.begin() + 3, other.begin(), other.begin() + 10);
    checkAnnotations(arr);
    arr.insertFromItself(arr.begin(), arr.begin() + 50);
    checkAnnotations(arr);
    arr.insertByOffsets(other, 0, 10);
    checkAnnotations(arr);
    arr.insert_assume_reserved(other.begin(), other.begin());
    checkAnnotations(arr);

    arr.assign(other.begin(), other.begin() + 7);
    checkAnnotations(arr);
    arr.assign(size_t{3}, typename Array::value_type{4});
    checkAnnotations(arr);

    /// Large enough for the shrunk array to stay on the heap, also with stack memory.
    arr.resize_fill(500);
    arr.reserve(10000);
    checkAnnotations(arr);
    arr.shrink_to_fit();
    checkAnnotations(arr);
    arr.resize_exact(5000);
    checkAnnotations(arr);

    arr.clear();
    checkAnnotations(arr);

    arr.swap(other);
    checkAnnotations(arr);
    checkAnnotations(other);
}

/// Throws from `realloc` on demand.
struct FailingAllocator : Allocator<false>
{
    static inline bool fail = false;

    void * realloc(void * buf, size_t old_size, size_t new_size, size_t alignment = 0)
    {
        if (fail)
            throw std::bad_alloc();
        return Allocator<false>::realloc(buf, old_size, new_size, alignment);
    }
};

}

TEST(PODArrayASan, FailedReallocation)
{
    using Array = PODArray<UInt64, 4096, FailingAllocator, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;

    Array arr;
    arr.reserve(128);
    arr.resize(1);
    checkAnnotations(arr);

    FailingAllocator::fail = true;
    EXPECT_THROW(arr.reserve(4096), std::bad_alloc);
    FailingAllocator::fail = false;

    /// The array keeps its storage, which stays annotated.
    EXPECT_EQ(arr.size(), 1);
    EXPECT_GE(arr.capacity(), 128);
    checkAnnotations(arr);

    arr.push_back(1);
    checkAnnotations(arr);
}

TEST(PODArrayASan, Padded)
{
    checkOperations<PaddedPODArray<UInt8>>();
    checkOperations<PaddedPODArray<UInt64>>();
}

TEST(PODArrayASan, NotPadded)
{
    checkOperations<PODArray<UInt8>>();
    checkOperations<PODArray<UInt64>>();
}

TEST(PODArrayASan, StackMemory)
{
    using Array = PODArrayWithStackMemory<UInt64, 64>;

    checkOperations<Array>();

    auto make = [](size_t size)
    {
        Array arr;
        for (size_t i = 0; i < size; ++i)
            arr.push_back(i);
        return arr;
    };

    /// Swaps of arrays on stack and on heap, in all combinations.
    for (size_t lhs_size : {0, 1, 3, 100})
    {
        for (size_t rhs_size : {0, 2, 5, 200})
        {
            Array lhs = make(lhs_size);
            Array rhs = make(rhs_size);
            lhs.swap(rhs);
            checkAnnotations(lhs);
            checkAnnotations(rhs);
            EXPECT_EQ(lhs.size(), rhs_size);
            EXPECT_EQ(rhs.size(), lhs_size);

            Array moved(std::move(lhs));
            checkAnnotations(moved);
            checkAnnotations(lhs);
        }
    }
}

TEST(PODArrayASan, ReuseStackMemoryAfterDestruction)
{
    using Array = PODArrayWithStackMemory<UInt64, 64>;
    alignas(Array) unsigned char storage[sizeof(Array)];
    auto * arr = new (storage) Array;
    arr->push_back(1);
    checkAnnotations(*arr);
    arr->~Array();

    /// The next object in this storage can use the whole inline buffer.
    EXPECT_EQ(__asan_region_is_poisoned(storage, sizeof(storage)), nullptr);
}

/// Resizing within the capacity is linear in the size change under ASan, so appending a value must not take all of
/// the spare capacity.
TEST(PODArrayASan, AppendWithWriteBuffer)
{
    for (size_t max_growth_step : {0, 65536})
    {
        PaddedPODArray<UInt8> arr;
        arr.reserve_exact(1 << 20);
        arr.resize_fill(100, 'a');
        std::string expected(100, 'a');

        for (size_t length : {1, 4095, 4096, 4097, 20000, 100000, 1000000, 10})
        {
            SCOPED_TRACE(testing::Message() << "length " << length << ", max_growth_step " << max_growth_step);

            std::string value(length, 0);
            for (size_t i = 0; i < length; ++i)
                value[i] = static_cast<char>('a' + (length + i) % 23);
            expected += value;

            const auto * old_data = arr.data();
            const size_t old_size = arr.size();
            const size_t old_capacity = arr.capacity();
            const bool fits = old_size + length <= old_capacity;
            ASSERT_LT(old_size, old_capacity);

            {
                WriteBufferFromVector<PaddedPODArray<UInt8>> out(arr, AppendModeTag{}, max_growth_step);
                EXPECT_LE(arr.size(), old_size + 4096);

                out.write(value.data(), value.size());
                if (fits)
                {
                    EXPECT_EQ(arr.data(), old_data);
                    EXPECT_LE(arr.size(), old_size + std::max<size_t>(8192, 2 * length));
                }
            }

            /// Only the longest value does not fit.
            EXPECT_EQ(fits, length != 1000000);
            EXPECT_EQ(arr.capacity() == old_capacity, fits);
            EXPECT_TRUE(std::string_view(reinterpret_cast<const char *>(arr.data()), arr.size()) == expected);
            checkAnnotations(arr);
        }
    }
}

TEST(PODArrayASanDeathTest, ReadPastPadding)
{
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt8> arr;
            arr.reserve(1000);
            arr.resize(10);
            volatile UInt8 value = arr.data()[10 + PaddedPODArray<UInt8>::pad_right];
            (void)value;
        },
        "container-overflow");
}

TEST(PODArrayASanDeathTest, ReadBeforeElementMinusOne)
{
    EXPECT_DEATH(
        {
            PaddedPODArray<UInt64> arr;
            arr.push_back(1);
            volatile UInt64 value = arr.data()[-2];
            (void)value;
        },
        "container-overflow");
}

TEST(PODArrayASanDeathTest, WritePastSize)
{
    EXPECT_DEATH(
        {
            PODArray<UInt64> arr;
            arr.reserve(100);
            arr.resize(1);
            volatile UInt64 * data = arr.data();
            data[1] = 1;
        },
        "container-overflow");
}

#endif
