#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <pcg_random.hpp>
#include <Common/randomSeed.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/simd.h>

#include <cstring>


namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

/** Generate random string of specified length with printable ASCII characters, almost uniformly distributed.
  * First argument is length, other optional arguments are ignored and used to prevent common subexpression elimination to get different values.
  */
class FunctionRandomPrintableASCII final : public IFunction
{
public:
    static constexpr auto name = "randomPrintableASCII";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionRandomPrintableASCII>(); }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Number, [Any]) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_to = ColumnString::create();
        ColumnString::Chars & data_to = col_to->getChars();
        ColumnString::Offsets & offsets_to = col_to->getOffsets();
        offsets_to.resize(input_rows_count);

        pcg64_fast rng(randomSeed());

        const IColumn & length_column = *arguments[0].column;
        if (input_rows_count && isColumnConst(length_column))
        {
            /// All rows have the same length, so the strings are one block of `length * input_rows_count` characters.
            const size_t length = length_column.getUInt(0);
            checkLength(length);
            size_t total_size = 0;
            if (common::mulOverflow(length, input_rows_count, total_size))
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size in function {}", name);

            data_to.resize(total_size);
            IColumn::Offset offset = 0;
            for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
            {
                offset += length;
                offsets_to[row_num] = offset;
            }
            generateChars(rng, data_to.data(), 0, total_size);
        }
        else
        {
            IColumn::Offset offset = 0;
            for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
            {
                const size_t length = length_column.getUInt(row_num);
                checkLength(length);

                const IColumn::Offset next_offset = offset + length;
                data_to.resize(next_offset);
                offsets_to[row_num] = next_offset;
                generateChars(rng, data_to.data(), offset, next_offset);
                offset = next_offset;
            }
        }

        return col_to;
    }

private:
    static void checkLength(size_t length)
    {
        if (length > (1 << 30))
            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size in function {}", name);
    }

    /// Fills `data[begin, end)` with random characters.
    ALWAYS_INLINE static void generateChars(pcg64_fast & rng, UInt8 * data, size_t begin, size_t end)
    {
        size_t pos = begin;
        /// Eight characters per iteration from two 64-bit random values, 16 bits each, scaled with a vector
        /// multiply-high and packed to bytes: one `pmulhuw` plus `packuswb` on x86. We have padding in column
        /// buffers that we can overwrite, so the tail of up to four characters is produced the same way.
        for (; pos + 4 < end; pos += 8)
            generate(data + pos, rng(), rng());
        if (pos < end)
            generate(data + pos, rng(), 0);
    }

    ALWAYS_INLINE static void generate(UInt8 * out, UInt64 rand0, UInt64 rand1)
    {
        const UInt64 rand[2] = {rand0, rand1};
        UInt16x8 words;
        SIMD::load(words, rand);
        /// Printable characters are from range [32; 126].
        /// https://lemire.me/blog/2016/06/27/a-fast-alternative-to-the-modulo-reduction/
        const UInt16x8 scaled = __builtin_convertvector((__builtin_convertvector(words, UInt32x8) * 95u) >> 16, UInt16x8) + 32;
        SIMD::store(out, __builtin_convertvector(scaled, UInt8x8));
    }
};

}

REGISTER_FUNCTION(RandomPrintableASCII)
{
    FunctionDocumentation::Description description = R"(
Generates a random [ASCII](https://en.wikipedia.org/wiki/ASCII#Printable_characters) string with the specified number of characters.

If you pass `length < 0`, the behavior of the function is undefined.
    )";
    FunctionDocumentation::Syntax syntax = "randomPrintableASCII(length[, x])";
    FunctionDocumentation::Arguments arguments = {
        {"length", "String length in bytes.", {"(U)Int*"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a string with a random set of ASCII printable characters.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT number, randomPrintableASCII(30) AS str, length(str) FROM system.numbers LIMIT 3", R"(
┌─number─┬─str────────────────────────────┬─length(randomPrintableASCII(30))─┐
│      0 │ SuiCOSTvC0csfABSw=UcSzp2.`rv8x │                               30 │
│      1 │ 1Ag NlJ &RCN:*>HVPG;PE-nO"SUFD │                               30 │
│      2 │ /"+<"with:=LjJ Vm!c&hI*m#XTfzz │                               30 │
└────────┴────────────────────────────────┴──────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionRandomPrintableASCII>(documentation);
}

}
