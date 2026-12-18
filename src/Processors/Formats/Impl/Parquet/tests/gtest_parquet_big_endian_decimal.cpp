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

template <typename T>
void checkString()
{
    pcg64 rng(42);
    for (size_t num_values : {1, 2, 300})
    {
        /// Values of all sizes, the last ones are shorter than `T`.
        PaddedPODArray<UInt64> offsets;
        size_t total_size = 0;
        for (size_t i = 0; i < num_values; ++i)
        {
            total_size += 1 + (num_values - 1 - i) % sizeof(T);
            offsets.push_back(total_size);
        }
        auto chars = randomBytes(total_size, rng);

        auto col = ColumnDecimal<Decimal<T>>::create(0, 0);
        BigEndianDecimalStringConverter<T>(0).convertColumn(std::span<const char>(chars.get(), total_size), offsets.data(), 0, num_values, *col);

        ASSERT_EQ(col->size(), num_values);
        for (size_t i = 0; i < num_values; ++i)
        {
            size_t begin = offsets[static_cast<ssize_t>(i) - 1];
            ASSERT_TRUE(col->getData()[i].value == referenceValue<T>(chars.get() + begin, offsets[i] - begin))
                << "value " << i << " of " << num_values;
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
    checkString<Int32>();
    checkString<Int64>();
    checkString<Int128>();
    checkString<Int256>();
    checkString<Int512>();
}

#endif
