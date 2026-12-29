#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalFunctions.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>

#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

/** errorCodeToName() - returns the variable name for the error code.
  */
class FunctionErrorCodeToName final : public IFunction
{
public:
    static constexpr auto name = "errorCodeToName";
    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionErrorCodeToName>();
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Number) -> LowCardinality(String)";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & res_type, size_t input_rows_count) const override
    {
        ColumnPtr col_full = arguments[0].column->convertToFullColumnIfConst();
        const auto & input_column = *col_full;
        auto col_res = res_type->createColumn();

        auto insert_by_code = [&](ErrorCodes::ErrorCode error_code)
        {
            std::string_view error_name = ErrorCodes::getName(error_code);
            col_res->insertData(error_name.data(), error_name.size());
        };

        bool executed = callOnBasicType<void, true, true, true, false>(
            arguments[0].type->getTypeId(),
            [&](const auto & types) -> bool
            {
                using Types = std::decay_t<decltype(types)>;
                using T = typename Types::RightType;

                if constexpr (is_decimal<T>)
                {
                    const auto & col = assert_cast<const ColumnDecimal<T> &>(input_column);
                    const auto & data = col.getData();
                    const UInt32 scale = col.getScale();
                    for (size_t i = 0; i < input_rows_count; ++i)
                    {
                        const auto whole = DecimalUtils::getWholePart(data[i], scale);
                        ErrorCodes::ErrorCode error_code = 0;
                        if (accurate::convertNumeric(whole, error_code))
                            insert_by_code(error_code);
                        else
                            col_res->insertData("", 0);
                    }
                }
                else if constexpr (is_floating_point<T>)
                {
                    const auto & col = assert_cast<const ColumnVector<T> &>(input_column);
                    const auto & data = col.getData();
                    for (size_t i = 0; i < input_rows_count; ++i)
                    {
                        const Float64 val = static_cast<Float64>(data[i]);
                        if (std::isfinite(val)
                            && val >= static_cast<Float64>(std::numeric_limits<ErrorCodes::ErrorCode>::min())
                            && val <= static_cast<Float64>(std::numeric_limits<ErrorCodes::ErrorCode>::max()))
                        {
                            insert_by_code(static_cast<ErrorCodes::ErrorCode>(val));
                        }
                        else
                        {
                            col_res->insertData("", 0);
                        }
                    }
                }
                else
                {
                    const auto & col = assert_cast<const ColumnVector<T> &>(input_column);
                    const auto & data = col.getData();
                    for (size_t i = 0; i < input_rows_count; ++i)
                    {
                        ErrorCodes::ErrorCode error_code = 0;
                        if (accurate::convertNumeric(data[i], error_code))
                            insert_by_code(error_code);
                        else
                            col_res->insertData("", 0);
                    }
                }
                return true;
            });

        if (!executed)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of function {}",
                arguments[0].type->getName(),
                getName());

        return col_res;
    }
};


REGISTER_FUNCTION(ErrorCodeToName)
{
    FunctionDocumentation::Description description = R"(
Returns the textual name of a numeric ClickHouse error code.
The mapping from numeric error codes to error names is available [here](https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/ErrorCodes.cpp).
)";
    FunctionDocumentation::Syntax syntax = "errorCodeToName(error_code)";
    FunctionDocumentation::Arguments arguments = {
        {"error_code", "ClickHouse error code.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the textual name of `error_code`.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT errorCodeToName(252);
        )",
        R"(
┌─errorCodeToName(252)─┐
│ TOO_MANY_PARTS       │
└──────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionErrorCodeToName>(documentation);
}

}
