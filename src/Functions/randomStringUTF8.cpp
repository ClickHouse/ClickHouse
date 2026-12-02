#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <pcg_random.hpp>
#include <Common/UTF8Helpers.h>
#include <Common/randomSeed.h>
#include <Core/ColumnsWithTypeAndName.h>

#include <base/defines.h>
#include <base/unaligned.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

/* Generate string with a UTF-8 encoded text.
 * Take a single argument - length of result string in Unicode code points.
 * ATTENTION: Method generate only assignable code points (excluded 4-13 planes).
 * See https://en.wikipedia.org/wiki/Plane_(Unicode) */

class FunctionRandomStringUTF8 final : public IFunction
{
public:
    static constexpr auto name = "randomStringUTF8";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionRandomStringUTF8>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return false; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Number) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return std::make_shared<DataTypeString>();
    }

    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_to = ColumnString::create();
        ColumnString::Chars & data_to = col_to->getChars();
        ColumnString::Offsets & offsets_to = col_to->getOffsets();

        if (input_rows_count == 0)
            return col_to;

        offsets_to.resize(input_rows_count);

        const IColumn & col_length = *arguments[0].column;
        size_t total_codepoints = 0;
        const size_t max_total_codepoints = 1ULL << 29;
        for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
        {
            size_t codepoints = col_length.getUInt(row_num);

            if (codepoints > max_total_codepoints - total_codepoints)
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size in function {}", getName());

            total_codepoints += codepoints;
        }

        /* As we generate only assigned planes, the mathematical expectation of the number of bytes
         * per generated code point ~= 3.85. So, reserving for coefficient 4 will not be an overhead
         */

        size_t max_byte_size = total_codepoints * 4 + input_rows_count;
        data_to.resize(max_byte_size);

        const auto generate_code_point = [](UInt32 rand)
        {
            /// We want to generate number in [0x0, 0x70000) and shift it if need

            /// Generate highest byte in [0, 6]
            /// https://lemire.me/blog/2016/06/27/a-fast-alternative-to-the-modulo-reduction/
            UInt32 code_point = (rand >> 16) * 7u;
            code_point &= ~0xFFFF;
            code_point |= rand & 0xFFFF; // and other bytes obtaining in a simple way

            if (code_point >= 0x40000)
            {
                code_point += 0xa0000; // shift if it is in 14-16 plane
                return code_point;
            }

            if (UTF8::isSurrogateCodePoint(code_point))
            {
                /// The distribution will be slightly non-uniform but we don't care.
                return 0u;
            }

            return code_point;
        };

        /// Writes a code point of 0x800 or above with one 4-byte store and no branch on its length, which is 3 or 4 bytes at
        /// random. 4 bytes per code point are reserved above, so the store stays inside the buffer.
        const auto write_code_point = [](UInt32 code_point, UInt8 * pos) -> size_t
        {
            if (code_point < 0x800) [[unlikely]]
                return UTF8::convertCodePointToUTF8(code_point, reinterpret_cast<char *>(pos), 4);

            UInt32 four_bytes = 0x808080F0
                | (code_point >> 18)
                | ((code_point >> 12) & 0x3F) << 8
                | ((code_point >> 6) & 0x3F) << 16
                | (code_point & 0x3F) << 24;

            /// A 3-byte encoding is the 4-byte one without its first byte, and its new first byte 0x80 | x becomes 0xE0 | x.
            UInt32 shift = code_point < 0x10000 ? 8 : 0;
            unalignedStoreLittleEndian<UInt32>(pos, (four_bytes >> shift) ^ (shift * 12)); /// 8 * 12 = 0x60
            return 4 - shift / 8;
        };

        pcg64_fast rng(randomSeed());
        IColumn::Offset offset = 0;

        for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
        {
            size_t codepoints = col_length.getUInt(row_num);
            auto * pos = data_to.data() + offset;

            for (size_t i = 0; i < codepoints; i += 2)
            {
                UInt64 rand = rng(); /// that's the bottleneck

                pos += write_code_point(generate_code_point(static_cast<UInt32>(rand)), pos);

                if (i + 1 != codepoints)
                    pos += write_code_point(generate_code_point(static_cast<UInt32>(rand >> 32u)), pos);
            }

            offset = pos - data_to.data();
            offsets_to[row_num] = offset;
        }

        data_to.resize(offset);

        return col_to;
    }
};

}

REGISTER_FUNCTION(RandomStringUTF8)
{
    FunctionDocumentation::Description description = R"(
Generates a random [UTF-8](https://en.wikipedia.org/wiki/UTF-8) string with the specified number of codepoints.
No codepoints from unassigned [planes](https://en.wikipedia.org/wiki/Plane_(Unicode)) (planes 4 to 13) are returned.
It is still possible that the client interacting with ClickHouse server is not able to display the produced UTF-8 string correctly.
    )";
    FunctionDocumentation::Syntax syntax = "randomStringUTF8(length)";
    FunctionDocumentation::Arguments arguments = {
        {"length", "Length of the string in code points.", {"(U)Int*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a string filled with random UTF-8 codepoints.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT randomStringUTF8(13)", R"(
┌─randomStringUTF8(13)─┐
│ 󶡕𲉗𩍄ԍ╃𑄅󦨁󷌁󬾣𹼫󤓆󺜘󩶧         │
└──────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 5};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionRandomStringUTF8>(documentation);
}
}
