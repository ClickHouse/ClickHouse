#include <Functions/array/FunctionArrayMapped.h>

#include <Columns/ColumnReplicated.h>
#include <Functions/FunctionsMiscellaneous.h>

#include <base/getL2CacheSize.h>

#include <algorithm>


namespace DB
{

namespace
{

/// The limits were measured on EPYC 9R14, which has 1 MiB of L2 per core.

/// Nested lambdas that search every element in several captured strings are the fastest with ranges of 16384 to 65536 elements, and
/// smaller ranges slow down lambdas over numbers.
constexpr size_t MAX_ELEMENTS_IN_RANGE = 16384;

/// The data of a range has to fit into the L2 of one core. Between these limits the time depends little on the size of the range, while
/// some lambdas were 35% slower with 256 KiB, which is also what `getL2CacheSize` returns if it does not know the size, and 11% slower
/// with 4 MiB.
constexpr size_t MIN_BYTES_LIMIT_OF_RANGE = 512 * 1024;
constexpr size_t MAX_BYTES_LIMIT_OF_RANGE = 2 * 1024 * 1024;

/// Blocks with 5 to 11 MiB of expanded data got about 15% slower in ranges.
constexpr double MIN_EXPANDED_BYTES = 16 * 1024 * 1024;

/// How many times the expanded data must be larger than what the ranges copy. Captures as wide as the elements did not get faster.
constexpr double MIN_EXPANDED_TO_COPIED_RATIO = 2;

/// The average size of a value once the column is expanded to one value per row. `byteSize` does not tell it for the columns below:
/// it has every repeated value once, and also the values that no row refers to.
double estimateExpandedBytesPerRow(const IColumn & column)
{
    /// A constant stays constant inside the lambda.
    if (column.empty() || isColumnConst(column))
        return 0;

    if (const auto * replicated = typeid_cast<const ColumnReplicated *>(&column))
        return estimateExpandedBytesPerRow(*replicated->getNestedColumn());

    if (const auto * array = typeid_cast<const ColumnArray *>(&column))
    {
        double elements_per_row = static_cast<double>(array->getData().size()) / static_cast<double>(array->size());
        return sizeof(ColumnArray::Offset) + elements_per_row * estimateExpandedBytesPerRow(array->getData());
    }

    if (const auto * function = typeid_cast<const ColumnFunction *>(&column))
    {
        double bytes = 0;
        for (const auto & captured : function->getCapturedColumns())
            bytes += estimateExpandedBytesPerRow(*captured.column);
        return bytes;
    }

    return static_cast<double>(column.byteSize()) / static_cast<double>(column.size());
}

/// What one element costs when a captured column is copied for it. Zero for what is not worth counting: numbers are always copied and
/// constants stay constant, except that a higher-order function makes a full column of a constant array.
double getExpandedBytes(const ColumnWithTypeAndName & captured)
{
    const IColumn & column = *captured.column;
    if (const auto * constant = typeid_cast<const ColumnConst *>(&column))
        return isArray(captured.type) ? estimateExpandedBytesPerRow(constant->getDataColumn()) : 0;
    return isLazyReplicationUseful(captured.column) || column.isReplicated() ? estimateExpandedBytesPerRow(column) : 0;
}

/// Whether the body materializes the captured column for every element: a function that gets it together with data of the element does.
/// The planner evaluates the functions of only captured columns outside the lambda.
bool isCopiedForEveryElement(const ActionsDAG & dag, const String & name, bool is_constant)
{
    for (const auto & node : dag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.size() < 2 || WhichDataType(node.result_type).isFunction()
            || std::ranges::none_of(node.children, [&](const auto * child)
                { return child->type == ActionsDAG::ActionType::INPUT && child->result_name == name; }))
            continue;

        if (is_constant)
        {
            /// Only higher-order functions make a full column of a constant array. The others, like `transform`, would only repeat
            /// the preparation of the constant in every range.
            if (std::ranges::any_of(node.children, [](const auto * child) { return WhichDataType(child->result_type).isFunction(); }))
                return true;
            continue;
        }

        /// These two read lazily replicated arrays without materializing them. They are the functions that do not use the default
        /// implementation for replicated columns, but that property is protected and `IFunctionBase` does not have it.
        const String function_name = node.function_base->getName();
        if (function_name != "arrayElement" && function_name != "arraySlice")
            return true;
    }
    return false;
}

/// `cut` keeps the whole dictionary, and the functions of the column would process it again in every range.
bool hasDictionary(const IColumn & column)
{
    if (isColumnConst(column))
        return false;

    bool result = column.lowCardinality();
    column.forEachSubcolumnRecursively([&](const IColumn & subcolumn) { result |= subcolumn.lowCardinality(); });
    return result;
}

/// Ranges cost a copy of the array elements, of the result and of the captured rows they use, and they pay off when the captured data
/// copied for every element does not fit into the cache for the whole block. Returns `elements` if they would not pay off.
size_t getMaxElementsInRange(const ColumnFunction & lambda, const ColumnsWithTypeAndName & arrays, size_t elements)
{
    const auto is_large = [&](double bytes_per_element) { return bytes_per_element * static_cast<double>(elements) >= MIN_EXPANDED_BYTES; };

    /// The checks go from cheap to expensive: this runs for every block, and a block can have a few rows.
    const auto & captured = lambda.getCapturedColumns();
    double expanded = 0;
    for (const auto & column : captured)
        expanded += getExpandedBytes(column);
    if (!is_large(expanded))
        return elements;

    /// The size of the result must be known in advance, because it can be as large as the expanded data.
    const auto * expression = typeid_cast<const FunctionExpression *>(lambda.getFunction().get());
    if (!expression || !expression->getResultType()->haveMaximumSizeOfValue())
        return elements;

    /// Without lazy replication the captured columns are copied for all elements before the ranges are cut. The lambda column does not
    /// tell it if all captured columns are constant.
    if (!expression->getSettings().enable_lazy_columns_replication)
        return elements;

    const auto & names = expression->getCapture().captured_names;
    if (names.size() != captured.size())
        return elements;

    /// The array elements are not `LowCardinality`: the default implementation for it converts them before the function is executed.
    if (std::ranges::any_of(captured, [](const auto & column) { return hasDictionary(*column.column); }))
        return elements;

    double copied = static_cast<double>(expression->getResultType()->getMaximumSizeOfValueInMemory());
    for (const auto & array : arrays)
        copied += estimateExpandedBytesPerRow(*array.column);

    const auto & dag = expression->getActionsDAGForSemanticAnalysis();
    expanded = 0;
    for (size_t i = 0; i < captured.size(); ++i)
    {
        const double bytes = getExpandedBytes(captured[i]);
        if (bytes > 0 && isCopiedForEveryElement(dag, names[i], isColumnConst(*captured[i].column)))
            expanded += bytes;
    }
    if (!is_large(expanded) || expanded < MIN_EXPANDED_TO_COPIED_RATIO * copied)
        return elements;

    const size_t max_bytes = std::clamp(getL2CacheSize(), MIN_BYTES_LIMIT_OF_RANGE, MAX_BYTES_LIMIT_OF_RANGE);
    return std::clamp<size_t>(static_cast<size_t>(static_cast<double>(max_bytes) / (expanded + copied)), 1, MAX_ELEMENTS_IN_RANGE);
}

}

ColumnWithTypeAndName reduceLambdaOnArrays(
    const ColumnFunction & lambda, IColumn::OffsetsView offsets, const ColumnsWithTypeAndName & arrays, bool dry_run)
{
    /// Not `IColumn::mutate`: it would copy the data of all captured columns.
    auto replicated = lambda.replicate(offsets)->assumeMutable();
    auto & replicated_lambda = assert_cast<ColumnFunction &>(*replicated);
    replicated_lambda.appendArguments(arrays);

    const size_t elements = replicated_lambda.size();
    const size_t max_elements = getMaxElementsInRange(lambda, arrays, elements);

    /// A lambda with a stateful or non-deterministic function gives a result that depends on which elements are evaluated together,
    /// and a function with observable side effects, like `sleep`, would run once per range instead of once per block.
    auto can_be_evaluated_in_ranges = [](const IFunctionBase & function)
    { return !function.isStateful() && function.isDeterministicInScopeOfQuery() && !function.hasObservableSideEffects(); };

    if (max_elements >= elements || !allColumnFunctions(lambda, can_be_evaluated_in_ranges))
        return replicated_lambda.reduce(dry_run);

    MutableColumnPtr result;
    ColumnWithTypeAndName range_result;

    for (size_t begin = 0; begin < elements; begin += max_elements)
    {
        const auto range = replicated_lambda.cut(begin, std::min(max_elements, elements - begin));
        range_result = assert_cast<const ColumnFunction &>(*range).reduce(dry_run);

        /// The result can be constant or sparse in one range and not in another one.
        range_result.column = range_result.column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        if (!result)
        {
            result = range_result.column->cloneEmpty();
            result->reserve(elements);
        }
        result->insertRangeFrom(*range_result.column, 0, range_result.column->size());
    }

    range_result.column = std::move(result);
    return range_result;
}

}
