#include <Functions/array/arrayConcat.h>
#include <Functions/FunctionFactory.h>
#include <Functions/GatherUtils/GatherUtils.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>
#include <Interpreters/castColumn.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

FunctionStability FunctionArrayConcat::getStability(const ColumnsWithTypeAndName & arguments) const
{
    /// For any arrays: the common type of the elements can be a `DateTime` for an element of type `Date`.
    if (arguments.empty())
        return FunctionStability::DependsOnDefaultTimeZone;

    /// The types as `executeImpl` receives them: a NULL argument makes the result NULL without a conversion,
    /// and `LowCardinality` is removed by the default implementation.
    DataTypes types;
    for (const auto & argument : arguments)
    {
        auto type = recursiveRemoveLowCardinality(argument.type);
        if (!type->onlyNull())
            types.push_back(removeNullable(type));
    }

    /// A `Dynamic` (or `Variant`) argument holds arrays of types that are not known here, so answer for any arguments.
    /// The adaptor of the function for `Dynamic` asks about the original arguments too, before it tries the types of values.
    if (!std::ranges::all_of(types, [](const DataTypePtr & type) { return isArray(type); }))
        return getStability({});

    if (types.size() < 2)
        return FunctionStability::Stable;

    const auto result_type = getReturnTypeImpl(types);
    FunctionStability res = FunctionStability::Stable;
    for (const auto & type : types)
        if (!type->equals(*result_type))
            res |= getStabilityOfConversion(type, result_type);
    return res;
}

ColumnPtr FunctionArrayConcat::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
{
    if (result_type->onlyNull())
        return result_type->createColumnConstWithDefaultValue(input_rows_count);

    if (arguments.size() == 1)
        return arguments[0].column;

    size_t num_args = arguments.size();

    Columns preprocessed_columns(num_args);

    for (size_t i = 0; i < num_args; ++i)
    {
        const ColumnWithTypeAndName & arg = arguments[i];
        ColumnPtr preprocessed_column = arg.column;

        if (!arg.type->equals(*result_type))
            preprocessed_column = castColumn(arg, result_type);

        preprocessed_columns[i] = std::move(preprocessed_column);
    }

    VectorWithMemoryTracking<std::unique_ptr<GatherUtils::IArraySource>> sources;

    for (auto & argument_column : preprocessed_columns)
    {
        bool is_const = false;

        if (const auto * argument_column_const = typeid_cast<const ColumnConst *>(argument_column.get()))
        {
            is_const = true;
            argument_column = argument_column_const->getDataColumnPtr();
        }

        if (const auto * argument_column_array = typeid_cast<const ColumnArray *>(argument_column.get()))
            sources.emplace_back(GatherUtils::createArraySource(*argument_column_array, is_const, input_rows_count));
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Arguments for function {} must be arrays.", getName());
    }

    auto sink = GatherUtils::concat(sources);

    return sink;
}

REGISTER_FUNCTION(ArrayConcat)
{
    FunctionDocumentation::Description description = "Combines arrays passed as arguments.";
    FunctionDocumentation::Syntax syntax = "arrayConcat(arr1 [, arr2, ... , arrN])";
    FunctionDocumentation::Arguments arguments = {
        {"arr1 [, arr2, ... , arrN]", "N number of arrays to concatenate.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a single combined array from the provided array arguments.", {"Array(T)"}};
    FunctionDocumentation::Examples example = {{"Usage example", "SELECT arrayConcat([1, 2], [3, 4], [5, 6]) AS res", "[1,2,3,4,5,6]"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

    factory.registerFunction<FunctionArrayConcat>(documentation);
}

}
