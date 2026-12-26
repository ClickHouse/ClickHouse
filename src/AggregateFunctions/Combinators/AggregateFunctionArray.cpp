#include <AggregateFunctions/Combinators/AggregateFunctionArray.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>

#include <DataTypes/DataTypeArray.h>
#include <Common/typeid_cast.h>

#include <Common/InlinedVectorWithMemoryTracking.h>

namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

void AggregateFunctionArray::addRowFromCopies(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const
{
    IColumn::OffsetsView offsets = assert_cast<const ColumnArray &>(*columns[0]).getOffsets();
    size_t size = offsets[row_num] - offsets[static_cast<ssize_t>(row_num) - 1];
    if (size == 0)
        return;

    InlinedVectorWithMemoryTracking<ColumnPtr, 5> copies(num_arguments);
    InlinedVectorWithMemoryTracking<const IColumn *, 5> nested(num_arguments);
    for (size_t i = 0; i < num_arguments; ++i)
    {
        const ColumnArray & array_column = assert_cast<const ColumnArray &>(*columns[i]);
        copies[i] = array_column.getData().cut(array_column.getOffsets()[static_cast<ssize_t>(row_num) - 1], size);
        nested[i] = copies[i].get();
    }

    for (size_t i = 0; i < size; ++i)
        nested_func->add(place, nested.data(), i, arena);
}

namespace
{

class AggregateFunctionCombinatorArray final : public IAggregateFunctionCombinator
{
public:
    [[nodiscard]] String getName() const override { return "Array"; }

    [[nodiscard]] bool supportsNesting() const override { return true; }

    [[nodiscard]] bool transformsArgumentTypes() const override { return true; }

    /// The rows of the arrays are passed to the nested function one by one, so the arrays are converted around.
    [[nodiscard]] VariantArgumentsOfNestedFunction getVariantArgumentsOfNestedFunction() const override { return VariantArgumentsOfNestedFunction::ConvertedAround; }

    void convertVariantArgumentsAround(
        DataTypes & arguments, const DataTypes & nested_arguments, const DataTypes & converted_nested_arguments) const override
    {
        for (size_t i = 0; i < nested_arguments.size(); ++i)
            if (!converted_nested_arguments[i]->equals(*nested_arguments[i]))
                arguments[i] = make_intrusive<DataTypeArray>(converted_nested_arguments[i]);
    }

    [[nodiscard]] DataTypes transformArguments(const DataTypes & arguments) const override
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Array aggregate functions require at least one argument");

        DataTypes nested_arguments;
        for (const auto & type : arguments)
        {
            if (const DataTypeArray * array = typeid_cast<const DataTypeArray *>(type.get()))
                nested_arguments.push_back(array->getNestedType());
            else
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument"
                                " for aggregate function with {} suffix. Must be array.", type->getName(), getName());
        }

        return nested_arguments;
    }

    [[nodiscard]] AggregateFunctionPtr transformAggregateFunction(
        const AggregateFunctionPtr & nested_function,
        const AggregateFunctionProperties &,
        const DataTypes & arguments,
        const Array & params) const override
    {
        return std::make_shared<AggregateFunctionArray>(nested_function, arguments, params);
    }
};

}

void registerAggregateFunctionCombinatorArray(AggregateFunctionCombinatorFactory & factory);
void registerAggregateFunctionCombinatorArray(AggregateFunctionCombinatorFactory & factory)
{
    factory.registerCombinator(std::make_shared<AggregateFunctionCombinatorArray>(), Documentation{
        .description = "Applied as a suffix to an aggregate function name (e.g. `sumArray`), it makes the function take array arguments and aggregate over all of their elements.",
        .syntax = "<aggregate_function>Array",
        .related = {"ForEach", "Map"}});
}

}
