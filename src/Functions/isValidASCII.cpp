#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/isValidUTF8.h>
#include <base/types.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

class FunctionIsValidASCII final : public IFunction
{
public:
    static constexpr auto name = "isValidASCII";

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<DB::FunctionIsValidASCII>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(StringOrFixedString) -> UInt8";
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & column = arguments[0];

        if (const auto * col_str = checkAndGetColumn<ColumnString>(column.column.get()))
        {
            return executeString(col_str, input_rows_count);
        }
        else if (const auto * col_fixed_str = checkAndGetColumn<ColumnFixedString>(column.column.get()))
        {
            return executeFixedString(col_fixed_str, input_rows_count);
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Cannot apply function {} to column {}, expected String or FixedString",
                getName(), column.column->getName());
        }
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override
    {
        return true;
    }

private:
    static ColumnPtr executeString(const ColumnString * col_str, size_t input_rows_count)
    {
        auto result = ColumnUInt8::create(input_rows_count);
        UTF8::isASCIIRows(col_str->getChars().data(), col_str->getOffsets().data(), 0, input_rows_count, result->getData().data());
        return result;
    }

    static ColumnPtr executeFixedString(const ColumnFixedString * col_fixed_str, size_t input_rows_count)
    {
        auto result = ColumnUInt8::create(input_rows_count);
        UTF8::isASCIIRows(col_fixed_str->getChars().data(), nullptr, col_fixed_str->getN(), input_rows_count, result->getData().data());
        return result;
    }
};

}

REGISTER_FUNCTION(IsValidASCII)
{
    factory.registerFunction<DB::FunctionIsValidASCII>(DB::FunctionDocumentation{
        .description = R"(Returns 1 if the input String or FixedString contains only ASCII bytes (0x00–0x7F), otherwise 0. Optimized for the positive case (the input _is_ valid ASCII).)",
        .syntax = "isValidASCII(str)",
        .examples = {
            {"isValidASCII",
             "SELECT isValidASCII('hello') AS is_ascii, isValidASCII('你好') AS is_not_ascii",
             R"(
┌─is_ascii─┬─is_not_ascii─┐
│        1 │            0 │
└──────────┴──────────────┘
)"}},
        .introduced_in = {25, 9},
        .category = DB::FunctionDocumentation::Category::String,
    });
    factory.registerAlias("isASCII", "isValidASCII", DB::FunctionFactory::Case::Sensitive);
}
