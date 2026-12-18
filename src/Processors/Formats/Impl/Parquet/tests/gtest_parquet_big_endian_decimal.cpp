#include <gtest/gtest.h>
#include <config.h>
#if USE_PARQUET

#include <Processors/Formats/Impl/Parquet/Decoding.h>

#include <Columns/ColumnDecimal.h>
#include <Common/PODArray.h>

#include <pcg_random.hpp>

#include <memory>

using namespace DB;
using namespace DB::Parquet;

namespace
{

/// The value of `size` big-endian bytes, sign-extended.
template <typename T>
T referenceValue(const char * data, size_t size)
{
    T res = (static_cast<UInt8>(data[0]) & 0x80) ? T(-1) : T(0);
    for (size_t i = 0; i < size; ++i)
        res = (res << 8) | T(static_cast<UInt8>(data[i]));
    return res;
}

/// A buffer of exactly `size` bytes, so that ASan reports a read past its end.
std::unique_ptr<char[]> randomBytes(size_t size, pcg64 & rng)
{
    auto res = std::make_unique<char[]>(size);
    for (size_t i = 0; i < size; ++i)
        res[i] = static_cast<char>(rng());
    return res;
}

template <typename T>
void checkFixedSize()
{
    pcg64 rng(42);
    for (size_t input_size = 1; input_size <= sizeof(T); ++input_size)
    {
        for (size_t num_values : {1, 2, 100})
        {
            auto data = randomBytes(num_values * input_size, rng);

            auto col = ColumnDecimal<Decimal<T>>::create(0, 0);
            BigEndianDecimalFixedSizeConverter<T>(input_size, 0).convertColumn(std::span<const char>(data.get(), num_values * input_size), num_values, *col);

            ASSERT_EQ(col->size(), num_values);
            for (size_t i = 0; i < num_values; ++i)
                ASSERT_TRUE(col->getData()[i].value == referenceValue<T>(data.get() + i * input_size, input_size))
                    << "input size " << input_size << ", value " << i << " of " << num_values;
        }
    }
}

/// `separator_bytes` is 0 for a page of values without separators, and 4 for a PLAIN page, where each value
/// follows its length. In the latter case the input is passed as `PlainStringDecoder` does it: `chars` starts
/// after the first length and has the size of the whole page, so its last 4 bytes are past the end of the page.
template <typename T>
void checkString(size_t separator_bytes)
{
    pcg64 rng(42);
    for (size_t num_values : {1, 2, 300})
    {
        /// Values of all sizes, the last ones are shorter than `T`.
        PaddedPODArray<UInt64> offsets;
        size_t total_size = 0;
        for (size_t i = 0; i < num_values; ++i)
        {
            total_size += separator_bytes + 1 + (num_values - 1 - i) % sizeof(T);
            offsets.push_back(total_size);
        }
        auto page = randomBytes(total_size, rng);
        const char * chars = page.get() + separator_bytes;

        auto col = ColumnDecimal<Decimal<T>>::create(0, 0);
        BigEndianDecimalStringConverter<T>(0).convertColumn(std::span<const char>(chars, total_size), offsets.data(), separator_bytes, num_values, *col);

        ASSERT_EQ(col->size(), num_values);
        for (size_t i = 0; i < num_values; ++i)
        {
            size_t begin = offsets[static_cast<ssize_t>(i) - 1];
            ASSERT_TRUE(col->getData()[i].value == referenceValue<T>(chars + begin, offsets[i] - begin - separator_bytes))
                << "separator bytes " << separator_bytes << ", value " << i << " of " << num_values;
        }
    }
}

}

/// The input is not followed by padding, like a page that is served from a cell of the page cache.

TEST(ParquetBigEndianDecimal, FixedSizeInputWithoutPadding)
{
    checkFixedSize<Int32>();
    checkFixedSize<Int64>();
    checkFixedSize<Int128>();
    checkFixedSize<Int256>();
    checkFixedSize<Int512>();
}

TEST(ParquetBigEndianDecimal, StringInputWithoutPadding)
{
    for (size_t separator_bytes : {0, 4})
    {
        checkString<Int32>(separator_bytes);
        checkString<Int64>(separator_bytes);
        checkString<Int128>(separator_bytes);
        checkString<Int256>(separator_bytes);
        checkString<Int512>(separator_bytes);
    }
}

/// One value 42 in a PLAIN page: the length, then one byte.
TEST(ParquetBigEndianDecimal, PlainPageWithOneShortValue)
{
    auto page = std::make_unique<char[]>(5);
    memcpy(page.get(), "\x01\x00\x00\x00\x2a", 5);
    PaddedPODArray<UInt64> offsets;
    offsets.push_back(5);

    auto col = ColumnDecimal<Decimal32>::create(0, 0);
    BigEndianDecimalStringConverter<Int32>(0).convertColumn(std::span<const char>(page.get() + 4, 5), offsets.data(), 4, 1, *col);

    ASSERT_EQ(col->size(), 1);
    EXPECT_EQ(col->getData()[0].value, 42);
}

#endif
