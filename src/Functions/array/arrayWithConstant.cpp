#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/array/arrayWithConstant.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnArray.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_ARRAY_SIZE;
}

/// Reasonable thresholds.
static constexpr Int64 max_array_size_in_columns_bytes = 1000000000;
static constexpr size_t max_arrays_size_in_columns = 1000000000;


/* arrayWithConstant(num, const) - make array of constants with length num.
 * arrayWithConstant(3, 'hello') = ['hello', 'hello', 'hello']
 * arrayWithConstant(1, 'hello') = ['hello']
 * arrayWithConstant(0, 'hello') = []
 */

class FunctionArrayWithConstant final : public IFunction
{
public:
    static constexpr auto name = "arrayWithConstant";

    explicit FunctionArrayWithConstant(bool limit_zero_byte_values_) : limit_zero_byte_values(limit_zero_byte_values_) {}

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionArrayWithConstant>(true); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override { return "(NativeNumber, T) -> Array(T)"; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t num_rows) const override
    {
        const auto * col_num = arguments[0].column.get();
        const auto * col_value = arguments[1].column.get();

        auto offsets_col = ColumnArray::ColumnOffsets::create();
        ColumnArray::Offsets & offsets = offsets_col->getData();
        if (num_rows == 0)
            return ColumnArray::create(col_value->replicate(offsets)->convertToFullColumnIfConst(), std::move(offsets_col));

        offsets.reserve(num_rows);
        ColumnArray::Offset offset = 0;
        for (size_t i = 0; i < num_rows; ++i)
        {
            auto array_size = col_num->getInt(i);

            if (unlikely(array_size < 0))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Array size {} cannot be negative: while executing function {}", array_size, getName());

            auto element_size = col_value->byteSizeAt(i);
            Int64 estimated_size = 0;
            if (unlikely(common::mulOverflow(array_size, element_size, estimated_size)))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Array size {} with element size {} bytes is too large: while executing function {}", array_size, element_size, getName());

            if (unlikely(estimated_size > max_array_size_in_columns_bytes))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Array size {} with element size {} bytes is too large: while executing function {}", array_size, element_size, getName());

            if (unlikely(common::addOverflow(offset, static_cast<ColumnArray::Offset>(array_size), offset)))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size {} while executing function {}", array_size, getName());

            if (unlikely((limit_zero_byte_values || element_size != 0) && offset > max_arrays_size_in_columns))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size {} (will generate at least {} elements) while executing function {}", array_size, offset, getName());

            offsets.push_back(offset);
        }

        return ColumnArray::create(col_value->replicate(offsets)->convertToFullColumnIfConst(), std::move(offsets_col));
    }

private:
    friend bool isInternalFunctionArrayWithConstantOfSizes(const IFunctionBase & function);

    /// other functions add the sizes of arrays without a check of overflow
    const bool limit_zero_byte_values;
};

FunctionOverloadResolverPtr createInternalFunctionArrayWithConstantOfSizes()
{
    return std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionArrayWithConstant>(false));
}

bool isInternalFunctionArrayWithConstantOfSizes(const IFunctionBase & function)
{
    const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(&function);
    const auto * impl = adaptor ? typeid_cast<const FunctionArrayWithConstant *>(adaptor->getFunction().get()) : nullptr;
    return impl && !impl->limit_zero_byte_values;
}

REGISTER_FUNCTION(ArrayWithConstant)
{
    FunctionDocumentation::Description description = R"(
Creates an array of length `length` filled with the constant `x`.
    )";
    FunctionDocumentation::Syntax syntax = "arrayWithConstant(N, x)";
    FunctionDocumentation::Arguments arguments = {
        {"length", "Number of elements in the array.", {"(U)Int*"}},
        {"x", "The value of the `N` elements in the array, of any type."},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an Array with `N` elements of value `x`.", {"Array(T)"}};
    FunctionDocumentation::Examples example = {{"Usage example", "SELECT arrayWithConstant(3, 1)", "[1,1,1]"}};
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

    factory.registerFunction<FunctionArrayWithConstant>(documentation);
}

}
