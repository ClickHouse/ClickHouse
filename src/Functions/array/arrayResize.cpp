#include <Functions/array/arrayResize.h>
#include <Interpreters/CancellationBudget.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionFactory.h>
#include <Functions/GatherUtils/GatherUtils.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Interpreters/castColumn.h>
#include <IO/WriteHelpers.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
ColumnPtr convertToStructure(const ColumnPtr & column, const IColumn & structure)
{
    if (column->structureEquals(structure))
        return column;

    auto result = structure.cloneEmpty();
    result->insertRangeFrom(*column, 0, column->size());
    return result;
}
}

DataTypePtr FunctionArrayResize::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{

    FunctionArgumentDescriptors mandatory_args{
        {"array", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), nullptr, "Array"},
        {"size", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isNumber), nullptr, "Number"}
    };

    FunctionArgumentDescriptors optional_args{
        {"extender", nullptr, nullptr, "Any type"}
    };

    validateFunctionArguments(*this, arguments, mandatory_args, optional_args);

    if (arguments[0].type->onlyNull())
        return arguments[0].type;

    /// Issue #48398
    if (arguments[1].type->isNullable())
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Second argument for function {} must not be Nullable.", getName());

    if (arguments.size() == 2)
        return arguments[0].type;
    else
    {
        const auto * array_type = typeid_cast<const DataTypeArray *>(arguments[0].type.get());
        auto data_types = {array_type->getNestedType(), arguments[2].type};
        return make_intrusive<DataTypeArray>(getLeastSupertype(data_types));
    }
}

ColumnPtr FunctionArrayResize::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type, size_t input_rows_count) const
{
    if (return_type->onlyNull())
        return return_type->createColumnConstWithDefaultValue(input_rows_count);

    auto array_column = arguments[0].column;
    auto size_column = arguments[1].column;

    /// `getInt` on a Decimal column returns the raw unscaled value, so without this conversion
    /// `arrayResize([1, 2, 3], 1.5::Decimal(2, 1))` would resize to 15 elements. Convert the size to a
    /// plain integer to use its real value (rounded towards zero), consistent with Float and integer sizes.
    if (isDecimal(arguments[1].type))
        size_column = castColumn(arguments[1], make_intrusive<DataTypeInt64>());
    else
        checkIntegerArgumentFitsInt64(*size_column, getName(), "size");

    if (!arguments[0].type->equals(*return_type))
        array_column = castColumn(arguments[0], return_type);

    const DataTypePtr & return_nested_type = typeid_cast<const DataTypeArray &>(*return_type).getNestedType();
    size_t size = array_column->size();

    std::unique_ptr<GatherUtils::IArraySource> array_source;
    std::unique_ptr<GatherUtils::IValueSource> value_source;

    bool is_const = false;

    if (const auto * const_array_column = typeid_cast<const ColumnConst *>(array_column.get()))
    {
        is_const = true;
        array_column = const_array_column->getDataColumnPtr();
    }

    if (const auto * argument_column_array = typeid_cast<const ColumnArray *>(array_column.get()))
        array_source = GatherUtils::createArraySource(*argument_column_array, is_const, size);
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "First arguments for function {} must be array.", getName());

    auto result_column = array_column->cloneEmpty();
    auto & result_array = typeid_cast<ColumnArray &>(*result_column);

    ColumnPtr appended_column;
    if (arguments.size() == 3)
    {
        appended_column = arguments[2].column;
        if (!arguments[2].type->equals(*return_nested_type))
            appended_column = castColumn(arguments[2], return_nested_type);
    }
    else
    {
        auto default_column = result_array.getData().cloneEmpty();
        /// `Nothing` has a trivial default, but its `insertDefaultInto` throws.
        if (return_nested_type->isDefaultInsertTrivial())
            default_column->insertDefault();
        else
            return_nested_type->insertDefaultInto(*default_column);
        appended_column = ColumnConst::create(std::move(default_column), size);
    }

    bool is_appended_const = false;
    if (const auto * const_appended_column = typeid_cast<const ColumnConst *>(appended_column.get()))
    {
        is_appended_const = true;
        appended_column = const_appended_column->getDataColumnPtr();
    }

    appended_column = convertToStructure(appended_column, result_array.getData());
    value_source = GatherUtils::createValueSource(*appended_column, is_appended_const, size);

    auto sink = GatherUtils::createArraySink(result_array, size);

    const auto check_cancellation = makeCancellationCheck(name);
    CancellationBudget budget(check_cancellation);

    if (isColumnConst(*size_column))
        GatherUtils::resizeConstantSize(*array_source, *value_source, *sink, size_column->getInt(0), budget);
    else
        GatherUtils::resizeDynamicSize(*array_source, *value_source, *sink, *size_column, budget);

    return result_column;
}

REGISTER_FUNCTION(ArrayResize)
{
    FunctionDocumentation::Description description = "Changes the length of the array.";
    FunctionDocumentation::Syntax syntax = "arrayResize(arr, size[, extender])";
    FunctionDocumentation::Arguments arguments = {
        {"arr", "Array to resize.", {"Array(T)"}},
        {"size", R"(
The absolute value of `size` is the new length of the array.
For a non-negative size, the array is truncated or extended on the right. For a negative size, the array is truncated or extended on the left.
When extending the array, new elements are set to `extender` or the default value for the array element type. A size of zero returns an empty array.
)"},
        {"extender", "Value to use for extending the array. Can be `NULL`."}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"An array of length `abs(size)`.", {"Array(T)"}};
    FunctionDocumentation::Examples examples = {
        {"Example 1", "SELECT arrayResize([1], 3);", "[1,0,0]"},
        {"Example 2", "SELECT arrayResize([1], 3, NULL);", "[1,NULL,NULL]"},
        {"Truncate on the left", "SELECT arrayResize([1, 2, 3], -2);", "[2,3]"},
        {"Extend on the left", "SELECT arrayResize([1, 2], -4, 0);", "[0,0,1,2]"},
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayResize>(documentation);
}

}
