#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <IO/WriteBufferFromString.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Common/UTF8Helpers.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <base/defines.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 function_visible_width_behavior;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/** visibleWidth(x) - calculates the approximate width when outputting the value in a text form to the console.
  * In fact it calculate the number of Unicode code points.
  * It does not support zero width and full width characters, combining characters, etc.
  */
class FunctionVisibleWidth final : public IFunction
{
private:
    UInt64 behavior;

public:
    static constexpr FunctionResultSetting result_settings[] = {Setting::function_visible_width_behavior};
    static constexpr auto name = "visibleWidth";
    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionVisibleWidth>(context);
    }

    explicit FunctionVisibleWidth(ContextPtr context) { behavior = context->getSettingsRef()[Setting::function_visible_width_behavior]; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t /*number_of_arguments*/) const override { return {0}; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Get the name of the function.
    [[nodiscard]] String getName() const override
    {
        return name;
    }

    /// The setting decides the width for the same arguments, see `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const override { hash.update(behavior); }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any) -> UInt64";
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// Execute the function on the columns.
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & src = arguments[0];
        auto serialization = src.type->getDefaultSerialization();

        /// The text form of a `String` is the value itself.
        if (const auto * col_string = typeid_cast<const ColumnString *>(src.column.get());
            col_string && typeid_cast<const SerializationString *>(serialization.get()))
        {
            if (behavior == 0)
                return executeString<false>(*col_string, input_rows_count);
            if (behavior == 1)
                return executeString<true>(*col_string, input_rows_count);
        }

        auto res_col = ColumnUInt64::create(input_rows_count);
        auto & res_data = assert_cast<ColumnUInt64 &>(*res_col).getData();

        /// For simplicity reasons, the function is implemented by serializing into temporary buffer.

        WriteBufferFromOwnString out;
        FormatSettings format_settings;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            out.restart();
            serialization->serializeText(*src.column, i, out, format_settings);
            const std::string_view text = out.stringView();

            switch (behavior)
            {
                case 0:
                    res_data[i] = UTF8::countCodePoints(reinterpret_cast<const UInt8 *>(text.data()), text.size());
                    break;
                case 1:
                    res_data[i] = UTF8::computeWidth(reinterpret_cast<const UInt8 *>(text.data()), text.size());
                    break;
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported value {} of the `function_visible_width_behavior` setting", behavior);
            }
        }
        out.finalize();

        return res_col;
    }

private:
    template <bool compute_width>
    [[nodiscard]] static NO_INLINE ColumnPtr executeString(const ColumnString & column, size_t input_rows_count)
    {
        auto res_col = ColumnUInt64::create(input_rows_count);
        auto & res_data = res_col->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            std::string_view value = column.getDataAt(i);
            const auto * data = reinterpret_cast<const UInt8 *>(value.data());
            if constexpr (compute_width)
                res_data[i] = UTF8::computeWidth(data, value.size());
            else
                res_data[i] = UTF8::countCodePoints(data, value.size());
        }
        return res_col;
    }
};


REGISTER_FUNCTION(VisibleWidth)
{
    FunctionDocumentation::Description description = R"(
Calculates the approximate width when outputting values to the console in text format (tab-separated).
This function is used by the system to implement Pretty formats.
`NULL` is represented as a string corresponding to `NULL` in Pretty formats.
    )";
    FunctionDocumentation::Syntax syntax = "visibleWidth(x)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "A value of any data type.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the approximate width of the value when displayed in text format.", {"UInt64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Calculate visible width of NULL",
        R"(
SELECT visibleWidth(NULL)
        )",
        R"(
┌─visibleWidth(NULL)─┐
│                  4 │
└────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionVisibleWidth>(documentation);
}

}
