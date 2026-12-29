#include <Functions/array/FunctionArrayMapped.h>

#include <Columns/ColumnReplicated.h>
#include <Functions/FunctionsMiscellaneous.h>

#include <algorithm>


namespace DB
{

namespace
{

/// The limits were measured on EPYC 9R14, which has 1 MiB of L2 per core.

/// The query of issue 56036 is the fastest with ranges of 16384 to 65536 elements, and smaller ranges slow down lambdas over numbers.
constexpr size_t MAX_ELEMENTS_IN_RANGE = 16384;

/// About the L2 of one core. 32 threads took 0.75 s with ranges of 1 MiB and 0.90 s with ranges of 4 MiB.
constexpr double MAX_BYTES_IN_RANGE = 1024 * 1024;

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

/// Ranges cost a copy of the array elements and of the result, and they pay off when the captured data copied for every element does not
/// fit into the cache for the whole block. Returns `elements` if they would not pay off.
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

    return std::clamp<size_t>(static_cast<size_t>(MAX_BYTES_IN_RANGE / (expanded + copied)), 1, MAX_ELEMENTS_IN_RANGE);
}

/// The end of the longest range of rows from `begin` with at most `max_elements` elements. An array above the limit gets a range of
/// its own. A range is never without elements, so there must be elements left after `begin`.
size_t findRangeEnd(IColumn::OffsetsView offsets, size_t begin, size_t max_elements)
{
    const size_t first_element = offsets[static_cast<ssize_t>(begin) - 1];
    const auto * end = std::upper_bound(offsets.begin() + begin, offsets.end(), first_element + max_elements);

    /// The first array that is not empty is above the limit. The empty arrays after it are in its range too.
    if (*(end - 1) == first_element)
        end = std::upper_bound(end, offsets.end(), *end);
    return end - offsets.begin();
}

ColumnWithTypeAndName reduceOnElements(
    const ColumnFunction & lambda, IColumn::OffsetsView offsets, const ColumnsWithTypeAndName & arrays, bool dry_run)
{
    auto replicated = IColumn::mutate(lambda.replicate(offsets));
    auto & replicated_lambda = assert_cast<ColumnFunction &>(*replicated);
    replicated_lambda.appendArguments(arrays);
    return replicated_lambda.reduce(dry_run);
}

}

ColumnWithTypeAndName reduceLambdaOnArrays(
    const ColumnFunction & lambda, IColumn::OffsetsView offsets, const ColumnsWithTypeAndName & arrays, bool dry_run)
{
    const size_t rows = offsets.size();
    if (rows <= 1)
        return reduceOnElements(lambda, offsets, arrays, dry_run);

    const size_t elements = offsets.back();
    const size_t max_elements = getMaxElementsInRange(lambda, arrays, elements);

    /// A lambda with a stateful or non-deterministic function gives a result that depends on which rows are evaluated together,
    /// and a function with observable side effects, like `sleep`, would run once per range instead of once per block.
    auto can_be_evaluated_in_ranges = [](const IFunctionBase & function)
    { return !function.isStateful() && function.isDeterministicInScopeOfQuery() && !function.hasObservableSideEffects(); };

    if (max_elements >= elements || findRangeEnd(offsets, 0, max_elements) == rows
        || !allColumnFunctions(lambda, can_be_evaluated_in_ranges))
        return reduceOnElements(lambda, offsets, arrays, dry_run);

    MutableColumnPtr result;
    ColumnWithTypeAndName range_result;
    IColumn::Offsets range_offsets;
    ColumnsWithTypeAndName range_arrays = arrays;

    for (size_t begin = 0, end = 0; begin < rows; begin = end)
    {
        end = findRangeEnd(offsets, begin, max_elements);

        const size_t first_element = offsets[static_cast<ssize_t>(begin) - 1];
        range_offsets.resize(end - begin);
        for (size_t i = begin; i < end; ++i)
            range_offsets[i - begin] = offsets[i] - first_element;

        for (size_t i = 0; i < arrays.size(); ++i)
            range_arrays[i].column = arrays[i].column->cut(first_element, range_offsets.back());

        /// Cut before `replicate`: with lazy replication, the functions of only captured columns run on all their rows, so with the whole
        /// columns every range would repeat that for the whole block.
        auto range_lambda = lambda.cut(begin, end - begin);
        range_result = reduceOnElements(assert_cast<const ColumnFunction &>(*range_lambda), range_offsets, range_arrays, dry_run);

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
