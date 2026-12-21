#include <Columns/ColumnArray.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

class FunctionArrayReplace final : public IFunction
{
public:
    static constexpr auto name = "arrayReplace";
    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionArrayReplace>(context); }

    explicit FunctionArrayReplace(ContextPtr context)
        : equals_resolver(FunctionFactory::instance().get("isNotDistinctFrom", context))
        , if_resolver(FunctionFactory::instance().get("if", context))
    {
    }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 3; }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool useDefaultImplementationForNulls() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments[0].type->onlyNull())
            return arguments[0].type;

        const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].type.get());
        if (!array_type)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be an array but it has type {}",
                getName(),
                arguments[0].type->getName());

        ColumnWithTypeAndName element{nullptr, array_type->getNestedType(), "element"};
        /// Validate the comparison independently of the replacement's type.
        equals_resolver->build({element, arguments[1]});

        auto selection = if_resolver->build({{nullptr, make_intrusive<DataTypeUInt8>(), "matches"}, arguments[2], element});
        return make_intrusive<DataTypeArray>(selection->getResultType());
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (result_type->onlyNull())
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        const auto array_column = arguments[0].column->convertToFullColumnIfConst();
        const auto & array = assert_cast<const ColumnArray &>(*array_column);
        const auto & element_type = assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType();
        const auto & result_element_type = assert_cast<const DataTypeArray &>(*result_type).getNestedType();
        const size_t elements_count = array.getData().size();

        /// Empty arrays can have element type `Nothing`; no comparison or selection is needed.
        if (elements_count == 0)
            return ColumnArray::create(result_element_type->createColumn(), array.getOffsetsPtr());

        ColumnsWithTypeAndName comparison_arguments{
            {array.getDataPtr(), element_type, "element"},
            {arguments[1].column->replicate(array.getOffsets()), arguments[1].type, "old_value"}};
        auto comparison = equals_resolver->build(comparison_arguments);
        auto matches = comparison->execute(comparison_arguments, comparison->getResultType(), elements_count, false);

        /// Compare the original elements before `if` converts the result to a common type.
        ColumnsWithTypeAndName selection_arguments{
            {matches, comparison->getResultType(), "matches"},
            {arguments[2].column->replicate(array.getOffsets()), arguments[2].type, "new_value"},
            {array.getDataPtr(), element_type, "element"}};
        auto selection = if_resolver->build(selection_arguments);
        auto result = selection->execute(selection_arguments, result_element_type, elements_count, false);

        return ColumnArray::create(result->convertToFullColumnIfConst(), array.getOffsetsPtr());
    }

private:
    FunctionOverloadResolverPtr equals_resolver;
    FunctionOverloadResolverPtr if_resolver;
};

}

REGISTER_FUNCTION(ArrayReplace)
{
    FunctionDocumentation::Description description = R"(
Replaces all elements equal to `old_value` with `new_value`, preserving the length and order of the array.
Comparison is null-safe: `NULL` matches `NULL`, including inside arrays and tuples.
The result element type is the common type of the original elements and `new_value`, as for the `if` function.
)";
    FunctionDocumentation::Syntax syntax = "arrayReplace(arr, old_value, new_value)";
    FunctionDocumentation::Arguments arguments
        = {{"arr", "Source array.", {"Array(T)"}},
           {"old_value", "Value to replace. Must be comparable with the array elements. Can be `NULL`.", {"Any"}},
           {"new_value", "Replacement value. Must have a common type with the array elements. Can be `NULL`.", {"Any"}}};
    FunctionDocumentation::ReturnedValue returned_value
        = {"Returns an array with all matching elements replaced by `new_value`.", {"Array(T)"}};
    FunctionDocumentation::Examples examples
        = {{"Replace matching elements", "SELECT arrayReplace([1, 2, 1, 3], 1, 9)", "[9,2,9,3]"},
           {"Replace NULL elements", "SELECT arrayReplace(['a', NULL, 'b', NULL], NULL, 'unknown')", "['a','unknown','b','unknown']"},
           {"Replace with NULL", "SELECT arrayReplace([1, 2, 1], 1, NULL)", "[NULL,2,NULL]"}};
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayReplace>(documentation);
}

}
