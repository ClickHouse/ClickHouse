#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/PositionImpl.h>
#include <Interpreters/Context_fwd.h>
#include <base/find_symbols.h>
#include <base/simd.h>
#include <base/simd_intrinsics.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/register_objects.h>

#include <bit>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int BAD_ARGUMENTS;
}

namespace
{

#if CH_SIMD_X86 || CH_SIMD_ARM
    /// Compares bytes with one byte, 16 or 64 at once.
    struct EqualBytes
    {
        /// `mask` has `bits_per_byte` bits per equal byte, byte 0 lowest, so the n-th equal byte is found with bit operations
        /// rather than a loop over the bytes.
#    if CH_SIMD_X86
        static constexpr size_t bits_per_byte = 1;
#    else
        /// NEON has no instruction that gathers a bit per byte: take a nibble per byte, and one bit of each nibble.
        static constexpr size_t bits_per_byte = 4;
#    endif

        UInt8x16 byte;
#    if CH_SIMD_ARM
        UInt8x64 byte64;
#    endif

        explicit EqualBytes(char c)
            : byte(UInt8x16{} + static_cast<uint8_t>(c))
#    if CH_SIMD_ARM
            , byte64(UInt8x64{} + static_cast<uint8_t>(c))
#    endif
        {
        }

        /// The equal bytes among the 16 from `p`.
        UInt64 mask(const char * p) const
        {
            UInt8x16 bytes;
            SIMD::load(bytes, p);
#    if CH_SIMD_X86
            return SIMD::bitMask<16>(SIMD::equal(bytes, byte));
#    else
            UInt8x16 equal;
            SIMD::equal(bytes, byte, equal);
            return getNibbleMask(equal) & 0x1111111111111111ULL;
#    endif
        }

        /// Whether any of the 64 bytes from `p` is equal. On x86, one bit mask of four 16-byte compares: 64-byte vectors
        /// would make every return of the caller, short strings included, run `vzeroupper`. On AArch64, one minimum across
        /// the lanes.
        bool any64(const char * p) const
        {
#    if CH_SIMD_X86
            UInt8x16 any_equal{};
            for (size_t i = 0; i < 64; i += 16)
            {
                UInt8x16 bytes;
                UInt8x16 equal;
                SIMD::load(bytes, p + i);
                SIMD::equal(bytes, byte, equal);
                any_equal |= equal;
            }
            return SIMD::bitMask16(any_equal) != 0;
#    else
            UInt8x64 bytes;
            SIMD::load(bytes, p);
            return SIMD::anyZero(UInt8x64(bytes ^ byte64));
#    endif
        }
    };

    /// The byte index of the `n`-th lowest set bit of `mask`, counting from 1. `mask` has at least `n` set bits.
    size_t nthEqualByte(UInt64 mask, UInt64 n)
    {
        for (; n > 1; --n)
            mask &= mask - 1;
        return static_cast<size_t>(std::countr_zero(mask)) / EqualBytes::bits_per_byte;
    }
#endif

    /// The `n`-th occurrence of `c` in [begin, end), counting from 1, or nullptr if there are fewer.
    const char * findNthByte(const char * begin, const char * end, char c, UInt64 n)
    {
#if CH_SIMD_X86 || CH_SIMD_ARM
        if (end - begin >= 16)
        {
            const EqualBytes equal_bytes(c);
            const char * pos = begin;
            while (end - pos >= 16)
            {
                /// After the first 64 bytes, skip the next 64 at once while they do not contain the byte: a long span without
                /// it costs one test per 64 bytes.
                if (pos != begin && (pos - begin) % 64 == 0)
                {
                    while (end - pos >= 64 && !equal_bytes.any64(pos))
                        pos += 64;
                    if (end - pos < 16)
                        break;
                }
                if (const UInt64 mask = equal_bytes.mask(pos))
                {
                    const auto matches = static_cast<UInt64>(std::popcount(mask));
                    if (matches >= n)
                        return pos + nthEqualByte(mask, n);
                    n -= matches;
                }
                pos += 16;
            }
            /// The last block overlaps the previous one, and its bytes before `pos` are dropped: nothing outside [begin, end) is read.
            if (pos < end)
            {
                const UInt64 mask = equal_bytes.mask(end - 16) >> ((16 - (end - pos)) * EqualBytes::bits_per_byte);
                if (static_cast<UInt64>(std::popcount(mask)) >= n)
                    return pos + nthEqualByte(mask, n);
            }
            return nullptr;
        }
#endif
        for (const char * pos = begin; pos < end; ++pos)
            if (*pos == c && --n == 0)
                return pos;
        return nullptr;
    }

    /// The `n`-th occurrence of `c` in [begin, end), counting from 1 from the end, or nullptr if there are fewer.
    const char * findNthByteFromEnd(const char * begin, const char * end, char c, UInt64 n)
    {
#if CH_SIMD_X86 || CH_SIMD_ARM
        if (end - begin >= 16)
        {
            const EqualBytes equal_bytes(c);
            const char * pos = end;
            while (pos - begin >= 16)
            {
                /// After the last 64 bytes, skip the previous 64 at once while they do not contain the byte.
                if (pos != end && (end - pos) % 64 == 0)
                {
                    while (pos - begin >= 64 && !equal_bytes.any64(pos - 64))
                        pos -= 64;
                    if (pos - begin < 16)
                        break;
                }
                pos -= 16;
                if (const UInt64 mask = equal_bytes.mask(pos))
                {
                    const auto matches = static_cast<UInt64>(std::popcount(mask));
                    if (matches >= n)
                        return pos + nthEqualByte(mask, matches - n + 1);
                    n -= matches;
                }
            }
            /// The first block overlaps the next one, and its bytes from `pos` on are dropped: nothing outside [begin, end) is read.
            if (pos > begin)
            {
                const UInt64 mask = equal_bytes.mask(begin) & ((UInt64(1) << ((pos - begin) * EqualBytes::bits_per_byte)) - 1);
                const auto matches = static_cast<UInt64>(std::popcount(mask));
                if (matches >= n)
                    return begin + nthEqualByte(mask, matches - n + 1);
            }
            return nullptr;
        }
#endif
        for (const char * pos = end; pos > begin;)
            if (*--pos == c && --n == 0)
                return pos;
        return nullptr;
    }

    class FunctionSubstringIndex final : public IFunction
    {
    public:
        FunctionSubstringIndex(const char * name_, bool is_utf8_)
            : function_name(name_), is_utf8(is_utf8_) {}

        static FunctionPtr create(const char * name, bool is_utf8)
        {
            return std::make_shared<FunctionSubstringIndex>(name, is_utf8);
        }

        [[nodiscard]] String getName() const override { return function_name; }

        [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }

        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
        [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

        /// A row whose result is NULL, or an unused dictionary entry of a `LowCardinality` argument, may hold a UInt64 that
        /// does not fit Int64, and `executeImpl` would throw for it
        [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
        {
            return !integerArgumentMayHoldUnusedValuesOutsideInt64(arguments);
        }

        [[nodiscard]] String getSignatureString() const override
        {
            return "(String, const String, NativeInteger) -> String";
        }

        [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
        {
            return make_intrusive<DataTypeString>();
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
        {
            ColumnPtr column_string = arguments[0].column;
            ColumnPtr column_delim = arguments[1].column;
            ColumnPtr column_count = arguments[2].column;

            const ColumnConst * column_delim_const = checkAndGetColumnConst<ColumnString>(column_delim.get());
            if (!column_delim_const)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Second argument to {} must be a constant String", getName());

            String delim = column_delim_const->getValue<String>();
            if (!is_utf8)
            {
                if (delim.size() != 1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Second argument to {} must be a single character", getName());
            }
            else
            {
                if (UTF8::countCodePoints(reinterpret_cast<const UInt8 *>(delim.data()), delim.size()) != 1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Second argument to {} must be a single UTF-8 character", getName());
            }

            /// The count is read with IColumn::getInt() below, so a UInt64 value that does not fit
            /// Int64 must be rejected here rather than read as a negative count.
            checkIntegerArgumentFitsInt64(*column_count, getName(), "count");

            auto column_res = ColumnString::create();
            ColumnString::Chars & vec_res = column_res->getChars();
            ColumnString::Offsets & offsets_res = column_res->getOffsets();

            const ColumnConst * column_string_const = checkAndGetColumnConst<ColumnString>(column_string.get());
            if (column_string_const)
            {
                String str = column_string_const->getValue<String>();
                constantVector(str, delim, column_count.get(), vec_res, offsets_res);
            }
            else
            {
                const auto * col_str = checkAndGetColumn<ColumnString>(column_string.get());
                if (!col_str)
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "First argument to {} must be a String", getName());

                bool is_count_const = isColumnConst(*column_count);
                if (is_count_const)
                {
                    Int64 count = column_count->getInt(0);
                    vectorConstant(col_str, delim, count, vec_res, offsets_res, input_rows_count);
                }
                else
                    vectorVector(col_str, delim, column_count.get(), vec_res, offsets_res, input_rows_count);
            }
            return column_res;
        }

    protected:
        /// The delimiter is one code point. Both searches compare bytes, so a one-byte delimiter is found at the same positions
        /// by the byte search; a delimiter of several bytes is not ASCII, and needs the searcher.
        [[nodiscard]] bool needsUTF8Searcher(const String & delim) const { return is_utf8 && delim.size() > 1; }

        void vectorVector(
            const ColumnString * str_column,
            const String & delim,
            const IColumn * count_column,
            ColumnString::Chars & res_data,
            ColumnString::Offsets & res_offsets,
            size_t input_rows_count) const
        {
            res_data.reserve(str_column->getChars().size() / 2);
            res_offsets.reserve(input_rows_count);

            const bool is_actually_utf8 = needsUTF8Searcher(delim);
            std::unique_ptr<PositionCaseSensitiveUTF8::SearcherInBigHaystack> searcher
                = is_actually_utf8 ? std::make_unique<PositionCaseSensitiveUTF8::SearcherInBigHaystack>(delim.data(), delim.size()) : nullptr;

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                std::string_view str_ref = str_column->getDataAt(i);
                Int64 count = count_column->getInt(i);

                std::string_view res_ref;
                if (is_actually_utf8)
                    res_ref = substringIndexUTF8(searcher.get(), str_ref, delim, count);
                else
                    res_ref = substringIndex(str_ref, delim[0], count);

                appendToResultColumn<true>(res_ref, res_data, res_offsets);
            }
        }

        void vectorConstant(
            const ColumnString * str_column,
            const String & delim,
            Int64 count,
            ColumnString::Chars & res_data,
            ColumnString::Offsets & res_offsets,
            size_t input_rows_count) const
        {
            res_data.reserve(str_column->getChars().size() / 2);
            res_offsets.reserve(input_rows_count);

            const bool is_actually_utf8 = needsUTF8Searcher(delim);
            std::unique_ptr<PositionCaseSensitiveUTF8::SearcherInBigHaystack> searcher
                = is_actually_utf8 ? std::make_unique<PositionCaseSensitiveUTF8::SearcherInBigHaystack>(delim.data(), delim.size()) : nullptr;

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                std::string_view str_ref = str_column->getDataAt(i);

                std::string_view res_ref;
                if (is_actually_utf8)
                    res_ref = substringIndexUTF8(searcher.get(), str_ref, delim, count);
                else
                    res_ref = substringIndex(str_ref, delim[0], count);

                appendToResultColumn<true>(res_ref, res_data, res_offsets);
            }
        }

        void constantVector(
            const String & str,
            const String & delim,
            const IColumn * count_column,
            ColumnString::Chars & res_data,
            ColumnString::Offsets & res_offsets) const
        {
            size_t rows = count_column->size();
            res_data.reserve(str.size() * rows / 2);
            res_offsets.reserve(rows);

            const bool is_actually_utf8 = needsUTF8Searcher(delim);
            std::unique_ptr<PositionCaseSensitiveUTF8::SearcherInBigHaystack> searcher
                = is_actually_utf8 ? std::make_unique<PositionCaseSensitiveUTF8::SearcherInBigHaystack>(delim.data(), delim.size()) : nullptr;

            std::string_view str_ref{str};
            for (size_t i = 0; i < rows; ++i)
            {
                Int64 count = count_column->getInt(i);

                std::string_view res_ref;
                if (is_actually_utf8)
                    res_ref = substringIndexUTF8(searcher.get(), str_ref, delim, count);
                else
                    res_ref = substringIndex(str_ref, delim[0], count);

                appendToResultColumn<false>(res_ref, res_data, res_offsets);
            }
        }

        template <bool padded>
        static void appendToResultColumn(std::string_view res_ref, ColumnString::Chars & res_data, ColumnString::Offsets & res_offsets)
        {
            size_t res_offset = res_data.size();
            if (!res_ref.empty())
            {
                res_data.resize(res_offset + res_ref.size());
                if constexpr (padded)
                    memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], res_ref.data(), res_ref.size());
                else
                    memcpy(&res_data[res_offset], res_ref.data(), res_ref.size());

                res_offset += res_ref.size();
            }

            res_offsets.emplace_back(res_offset);
        }

        static std::string_view substringIndexUTF8(
            const PositionCaseSensitiveUTF8::SearcherInBigHaystack * searcher, std::string_view str_ref, const String & delim, Int64 count)
        {
            if (count == 0)
                return {};

            const auto * begin = reinterpret_cast<const UInt8 *>(str_ref.data());
            const auto * end = reinterpret_cast<const UInt8 *>(str_ref.data() + str_ref.size());
            const auto * pos = begin;
            if (count > 0)
            {
                Int64 i = 0;
                while (i < count)
                {
                    pos = searcher->search(pos, end - pos);

                    if (pos != end)
                    {
                        pos += delim.size();
                        ++i;
                    }
                    else
                        return str_ref;
                }
                return {reinterpret_cast<const char *>(begin), static_cast<size_t>(pos - begin - delim.size())};
            }

            Int64 total = 0;
            while (pos < end && end != (pos = searcher->search(pos, end - pos)))
            {
                pos += delim.size();
                ++total;
            }

            if (total + count < 0)
                return str_ref;

            pos = begin;
            Int64 i = 0;
            Int64 count_from_left = total + 1 + count;
            while (i < count_from_left && pos < end && end != (pos = searcher->search(pos, end - pos)))
            {
                pos += delim.size();
                ++i;
            }
            return {reinterpret_cast<const char *>(pos), static_cast<size_t>(end - pos)};
        }

        static std::string_view substringIndex(std::string_view str_ref, char delim, Int64 count)
        {
            if (count == 0)
                return {};

            const char * begin = str_ref.data();
            const char * end = begin + str_ref.size();
            if (count > 0)
            {
                const char * pos = findNthByte(begin, end, delim, static_cast<UInt64>(count));
                return pos ? std::string_view(begin, static_cast<size_t>(pos - begin)) : str_ref;
            }

            /// Correct for the minimum Int64 as well.
            const UInt64 count_from_end = 0 - static_cast<UInt64>(count);
            const char * pos = findNthByteFromEnd(begin, end, delim, count_from_end);
            return pos ? std::string_view(pos + 1, static_cast<size_t>(end - pos - 1)) : str_ref;
        }

    private:
        const char * function_name;
        bool is_utf8;
    };
}


REGISTER_FUNCTION(SubstringIndex)
{
    FunctionDocumentation::Description description = R"(
Returns the substring of `s` before `count` occurrences of the delimiter `delim`, as in Spark or MySQL.
)";
    FunctionDocumentation::Syntax syntax = "substringIndex(s, delim, count)";
    FunctionDocumentation::Arguments arguments = {
        {"s", "The string to extract substring from.", {"String"}},
        {"delim", "The character to split.", {"String"}},
        {"count", "The number of occurrences of the delimiter to count before extracting the substring. If count is positive, everything to the left of the final delimiter (counting from the left) is returned. If count is negative, everything to the right of the final delimiter (counting from the right) is returned.", {"UInt", "Int"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a substring of `s` before `count` occurrences of `delim`.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        "SELECT substringIndex('www.clickhouse.com', '.', 2)",
        R"(
┌─substringIndex('www.clickhouse.com', '.', 2)─┐
│ www.clickhouse                               │
└──────────────────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 7};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    FunctionDocumentation::Description description_utf8 = R"(
Returns the substring of `s` before `count` occurrences of the delimiter `delim`, specifically for Unicode code points.
Assumes that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined.
)";
    FunctionDocumentation::Syntax syntax_utf8 = "substringIndexUTF8(s, delim, count)";
    FunctionDocumentation::Arguments arguments_utf8 = {
        {"s", "The string to extract substring from.", {"String"}},
        {"delim", "The character to split.", {"String"}},
        {"count", "The number of occurrences of the delimiter to count before extracting the substring. If count is positive, everything to the left of the final delimiter (counting from the left) is returned. If count is negative, everything to the right of the final delimiter (counting from the right) is returned.", {"UInt", "Int"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_utf8 = {"Returns a substring of `s` before `count` occurrences of `delim`.", {"String"}};
    FunctionDocumentation::Examples examples_utf8 = {
    {
        "UTF8 example",
        "SELECT substringIndexUTF8('www.straßen-in-europa.de', '.', 2)",
        "www.straßen-in-europa"
    }
    };
    FunctionDocumentation documentation_utf8 = {description_utf8, syntax_utf8, arguments_utf8, {}, returned_value_utf8, examples_utf8, introduced_in, category};

    factory.registerFunction("substringIndex", [](ContextPtr){ return FunctionSubstringIndex::create("substringIndex", false); }, documentation);
    factory.registerFunction("substringIndexUTF8", [](ContextPtr){ return FunctionSubstringIndex::create("substringIndexUTF8", true); }, documentation_utf8);

    factory.registerAlias("SUBSTRING_INDEX", "substringIndex", FunctionFactory::Case::Insensitive);
}


}
