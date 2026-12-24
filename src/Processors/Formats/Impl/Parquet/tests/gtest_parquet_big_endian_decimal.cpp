#include <gtest/gtest.h>
#include <config.h>
#if USE_PARQUET

#include <Processors/Formats/Impl/Parquet/Decoding.h>

#include <Columns/ColumnDecimal.h>
#include <Common/PODArray.h>

#include <pcg_random.hpp>

#include <cstring>
#include <memory>
#include <vector>

using namespace DB;
using namespace DB::Parquet;

/// Decimals shorter than their type are decoded from pages that are not followed by padding,
/// like a page that is served from a cell of the page cache. The pages are in buffers of
/// the exact size, so that ASan reports a read past their end.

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

std::unique_ptr<char[]> randomBytes(size_t size, pcg64 & rng)
{
    auto res = std::make_unique<char[]>(size);
    for (size_t i = 0; i < size; ++i)
        res[i] = static_cast<char>(rng());
    return res;
}

/// A PLAIN page of FIXED_LEN_BYTE_ARRAY.
template <typename T>
void checkFixedSize()
{
    pcg64 rng(42);
    for (size_t input_size = 1; input_size <= sizeof(T); ++input_size)
    {
        for (size_t num_values : {1, 2, 100})
        {
            size_t page_size = num_values * input_size;
            auto page = randomBytes(page_size, rng);

            PageDecoderInfo info;
            info.physical_type = parq::Type::FIXED_LEN_BYTE_ARRAY;
            info.fixed_size_converter = std::make_shared<BigEndianDecimalFixedSizeConverter<T>>(input_size, 0);
            auto decoder = info.makeDecoder(parq::Encoding::PLAIN, std::span<const char>(page.get(), page_size), num_values);

            auto col = ColumnDecimal<Decimal<T>>::create(0, 0);
            decoder->decode(num_values, *col, nullptr, 0);

            ASSERT_EQ(col->size(), num_values);
            for (size_t i = 0; i < num_values; ++i)
                ASSERT_TRUE(col->getData()[i].value == referenceValue<T>(page.get() + i * input_size, input_size))
                    << "input size " << input_size << ", value " << i << " of " << num_values;
        }
    }
}

/// A PLAIN page of BYTE_ARRAY: each value follows its 4-byte length.
template <typename T>
void checkPlainStrings()
{
    pcg64 rng(42);
    for (size_t num_values : {1, 2, 300})
    {
        /// Values of all sizes, the last ones are shorter than `T`.
        std::vector<size_t> sizes;
        size_t page_size = 0;
        for (size_t i = 0; i < num_values; ++i)
        {
            sizes.push_back(1 + (num_values - 1 - i) % sizeof(T));
            page_size += 4 + sizes.back();
        }

        auto page = randomBytes(page_size, rng);
        std::vector<size_t> positions;
        size_t pos = 0;
        for (size_t size : sizes)
        {
            UInt32 length = static_cast<UInt32>(size);
            memcpy(page.get() + pos, &length, 4);
            positions.push_back(pos + 4);
            pos += 4 + size;
        }

        PageDecoderInfo info;
        info.physical_type = parq::Type::BYTE_ARRAY;
        info.string_converter = std::make_shared<BigEndianDecimalStringConverter<T>>(0);
        auto decoder = info.makeDecoder(parq::Encoding::PLAIN, std::span<const char>(page.get(), page_size), num_values);

        auto col = ColumnDecimal<Decimal<T>>::create(0, 0);
        decoder->decode(num_values, *col, nullptr, 0);

        ASSERT_EQ(col->size(), num_values);
        for (size_t i = 0; i < num_values; ++i)
            ASSERT_TRUE(col->getData()[i].value == referenceValue<T>(page.get() + positions[i], sizes[i]))
                << "value " << i << " of " << num_values;
    }
}

/// Values without separators, as in a DELTA_LENGTH_BYTE_ARRAY page.
template <typename T>
void checkStringsWithoutSeparators()
{
    pcg64 rng(42);
    for (size_t num_values : {1, 2, 300})
    {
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

TEST(ParquetBigEndianDecimal, PlainFixedSizePageWithoutPadding)
{
    checkFixedSize<Int32>();
    checkFixedSize<Int64>();
    checkFixedSize<Int128>();
    checkFixedSize<Int256>();
    checkFixedSize<Int512>();
}

TEST(ParquetBigEndianDecimal, PlainStringPageWithoutPadding)
{
    checkPlainStrings<Int32>();
    checkPlainStrings<Int64>();
    checkPlainStrings<Int128>();
    checkPlainStrings<Int256>();
    checkPlainStrings<Int512>();
}

TEST(ParquetBigEndianDecimal, StringsWithoutSeparatorsAndPadding)
{
    checkStringsWithoutSeparators<Int32>();
    checkStringsWithoutSeparators<Int64>();
    checkStringsWithoutSeparators<Int128>();
    checkStringsWithoutSeparators<Int256>();
    checkStringsWithoutSeparators<Int512>();
}

/// One value 42 in a PLAIN page of BYTE_ARRAY: the length, then one byte.
TEST(ParquetBigEndianDecimal, PlainStringPageWithOneShortValue)
{
    auto page = std::make_unique<char[]>(5);
    memcpy(page.get(), "\x01\x00\x00\x00\x2a", 5);

    PageDecoderInfo info;
    info.physical_type = parq::Type::BYTE_ARRAY;
    info.string_converter = std::make_shared<BigEndianDecimalStringConverter<Int32>>(0);
    auto decoder = info.makeDecoder(parq::Encoding::PLAIN, std::span<const char>(page.get(), 5), 1);

    auto col = ColumnDecimal<Decimal32>::create(0, 0);
    decoder->decode(1, *col, nullptr, 0);

    ASSERT_EQ(col->size(), 1);
    EXPECT_EQ(col->getData()[0].value, 42);
}

#endif
