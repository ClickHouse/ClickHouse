#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>
#include <Common/FunctionDocumentation.h>
#include <Common/assert_cast.h>
#include <base/arithmeticOverflow.h>

#include <ranges>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

/// Comparators of the elements of the searched array with the needles, for elements and needles of the same type, with
/// the meaning of `less` and `lessOrEquals` for it. The indices are positions in the columns of the elements and of the
/// needles.

template <typename T>
struct VectorCompare
{
    const T * elems;
    const T * needles;

    [[nodiscard]] bool less(size_t i, size_t j) const { return elems[i] < needles[j]; }
    [[nodiscard]] bool lessOrEquals(size_t i, size_t j) const { return elems[i] <= needles[j]; }
    [[nodiscard]] bool needlesLessOrEquals(size_t j, size_t k) const { return needles[j] <= needles[k]; }
};

/// With a final column class, the calls of `compareAt` are not virtual.
template <typename Column>
struct ColumnCompare
{
    const Column & elems;
    const Column & needles;

    [[nodiscard]] bool less(size_t i, size_t j) const { return elems.compareAt(i, j, needles, 1) < 0; }
    [[nodiscard]] bool lessOrEquals(size_t i, size_t j) const { return elems.compareAt(i, j, needles, 1) <= 0; }
    [[nodiscard]] bool needlesLessOrEquals(size_t j, size_t k) const { return needles.compareAt(j, k, needles, 1) <= 0; }
};

/// A comparison with NULL is NULL, which is not true. A side without a null map is not nullable.
template <typename Compare>
struct NullableCompare
{
    Compare inner;
    const UInt8 * elem_nulls;
    const UInt8 * needle_nulls;

    [[nodiscard]] bool elemNull(size_t i) const { return elem_nulls && elem_nulls[i]; }
    [[nodiscard]] bool needleNull(size_t j) const { return needle_nulls && needle_nulls[j]; }

    [[nodiscard]] bool less(size_t i, size_t j) const { return !elemNull(i) && !needleNull(j) && inner.less(i, j); }
    [[nodiscard]] bool lessOrEquals(size_t i, size_t j) const { return !elemNull(i) && !needleNull(j) && inner.lessOrEquals(i, j); }
    [[nodiscard]] bool needlesLessOrEquals(size_t j, size_t k) const
    {
        return !needleNull(j) && !needleNull(k) && inner.needlesLessOrEquals(j, k);
    }
};

template <bool upper, typename Compare>
struct Bound
{
    const Compare & compare;

    /// Whether the element `i` is counted for the needle `j`.
    [[nodiscard]] bool before(size_t i, size_t j) const
    {
        if constexpr (upper)
            return compare.lessOrEquals(i, j);
        else
            return compare.less(i, j);
    }

    /// The first element in [lo, hi) that is not counted for the needle `j`, or `hi`.
    [[nodiscard]] size_t search(size_t lo, size_t hi, size_t j) const
    {
        size_t len = hi - lo;
        while (len > 0)
        {
            const size_t half = len / 2;
            if (before(lo + half, j))
            {
                lo += half + 1;
                len -= half + 1;
            }
            else
            {
                len = half;
            }
        }
        return lo;
    }

    /// The same as `search`, in O(log d) comparisons, where d is the distance of the answer from `lo`.
    [[nodiscard]] size_t gallop(size_t lo, size_t hi, size_t j) const
    {
        for (size_t step = 1;; step *= 2)
        {
            if (hi - lo < step)
                return search(lo, hi, j);

            const size_t probe = lo + step - 1;
            if (!before(probe, j))
                return search(lo, probe, j);

            lo = probe + 1;
        }
    }
};

/// The rows of an array column: either one row for every row of the result, or one constant row.
struct ArrayRows
{
    ColumnArray::OffsetsView offsets;
    bool is_const;

    [[nodiscard]] size_t begin(size_t row) const { return is_const || row == 0 ? 0 : offsets[row - 1]; }
    [[nodiscard]] size_t end(size_t row) const { return offsets[is_const ? 0 : row]; }
};

/// The arguments with the constant columns unwrapped: a constant array is not replicated to the number of rows.
struct Arguments
{
    const ColumnArray & arr;
    ArrayRows arr_rows;
    /// The needles: the column of `x`, or the elements of its arrays.
    const IColumn & needles;
    /// The arrays of needles if `x` is an array, otherwise nullptr.
    const ColumnArray * needle_arrays;
    bool x_is_const;

    static Arguments unwrap(const ColumnPtr & arr_column, const ColumnPtr & x_column, bool needles_are_array)
    {
        const bool arr_is_const = isColumnConst(*arr_column);
        const auto & arr = arr_is_const ? *checkAndGetColumnConstData<ColumnArray>(arr_column.get())
                                        : assert_cast<const ColumnArray &>(*arr_column);
        const bool x_is_const = isColumnConst(*x_column);
        const IColumn & x = x_is_const ? assert_cast<const ColumnConst &>(*x_column).getDataColumn() : *x_column;
        const ColumnArray * needle_arrays = needles_are_array ? &assert_cast<const ColumnArray &>(x) : nullptr;
        return {arr, {arr.getOffsets(), arr_is_const}, needle_arrays ? needle_arrays->getData() : x, needle_arrays, x_is_const};
    }

    /// Calls `callback(begin, end, needle)` for each result: the range of elements and the position of the needle.
    template <typename Callback>
    void forEachNeedle(size_t rows, Callback && callback) const
    {
        if (!needle_arrays)
        {
            for (size_t row = 0; row < rows; ++row)
                callback(arr_rows.begin(row), arr_rows.end(row), x_is_const ? 0 : row);
            return;
        }

        const ArrayRows needle_rows{needle_arrays->getOffsets(), x_is_const};
        for (size_t row = 0; row < rows; ++row)
            for (size_t j = needle_rows.begin(row); j < needle_rows.end(row); ++j)
                callback(arr_rows.begin(row), arr_rows.end(row), j);
    }
};

template <bool upper, typename Compare>
void searchWithCompare(const Compare & compare, const Arguments & args, size_t rows, PaddedPODArray<UInt64> & result)
{
    const Bound<upper, Compare> bound{compare};
    if (!args.needle_arrays)
    {
        size_t out = 0;
        args.forEachNeedle(rows, [&](size_t begin, size_t end, size_t j)
        {
            result[out] = bound.search(begin, end, j) - begin;
            ++out;
        });
        return;
    }

    const ArrayRows needles{args.needle_arrays->getOffsets(), args.x_is_const};
    const auto needles_are_sorted_in = [&](size_t row)
    {
        return std::ranges::is_sorted(
            std::views::iota(needles.begin(row), needles.end(row)),
            [&](size_t next, size_t prev) { return !compare.needlesLessOrEquals(prev, next); });
    };
    /// A constant array of needles is the same in every row.
    const bool const_needles_are_sorted = needles.is_const && rows > 0 && needles_are_sorted_in(0);

    size_t out = 0;
    for (size_t row = 0; row < rows; ++row)
    {
        const size_t begin = args.arr_rows.begin(row);
        const size_t end = args.arr_rows.end(row);
        const size_t needles_begin = needles.begin(row);
        const size_t needles_end = needles.end(row);

        if (needles.is_const ? const_needles_are_sorted : needles_are_sorted_in(row))
        {
            /// The position of each needle is not before the position of the previous one.
            size_t pos = begin;
            for (size_t j = needles_begin; j < needles_end; ++j)
            {
                pos = bound.gallop(pos, end, j);
                result[out] = pos - begin;
                ++out;
            }
        }
        else
        {
            for (size_t j = needles_begin; j < needles_end; ++j)
            {
                result[out] = bound.search(begin, end, j) - begin;
                ++out;
            }
        }
    }
}

/// Calls `callback` with the comparator for the elements and the needles, which are columns of the same type, and returns
/// false if there is none for this type.
template <typename Callback>
bool dispatchCompare(const IColumn & elems, const IColumn & needles, Callback && callback)
{
#define DISPATCH_VECTOR(COLUMN) \
    if (const auto * typed = checkAndGetColumn<COLUMN>(&elems)) \
    { \
        callback(VectorCompare<typename COLUMN::ValueType>{typed->getData().data(), assert_cast<const COLUMN &>(needles).getData().data()}); \
        return true; \
    }
#define DISPATCH_NUMERIC(TYPE) DISPATCH_VECTOR(ColumnVector<TYPE>)
#define DISPATCH_DECIMAL(TYPE) DISPATCH_VECTOR(ColumnDecimal<TYPE>)
#define DISPATCH_COLUMN(COLUMN) \
    if (const auto * typed = checkAndGetColumn<COLUMN>(&elems)) \
    { \
        callback(ColumnCompare<COLUMN>{*typed, assert_cast<const COLUMN &>(needles)}); \
        return true; \
    }

    FOR_NUMERIC_TYPES(DISPATCH_NUMERIC)
    DISPATCH_DECIMAL(Decimal32)
    DISPATCH_DECIMAL(Decimal64)
    DISPATCH_DECIMAL(Decimal128)
    DISPATCH_DECIMAL(Decimal256)
    DISPATCH_DECIMAL(Decimal512)
    DISPATCH_DECIMAL(DateTime64)
    DISPATCH_DECIMAL(Time64)
    DISPATCH_COLUMN(ColumnString)
    DISPATCH_COLUMN(ColumnFixedString)

#undef DISPATCH_COLUMN
#undef DISPATCH_DECIMAL
#undef DISPATCH_NUMERIC
#undef DISPATCH_VECTOR

    return false;
}

/// Replaces a `Nullable` column by the nested one and returns its null map, or nullptr if the column has no NULLs
/// because it is not `Nullable` or has no null map.
const UInt8 * unwrapNullable(const IColumn *& column)
{
    const auto * nullable = checkAndGetColumn<ColumnNullable>(column);
    if (!nullable)
        return nullptr;
    column = &nullable->getNestedColumn();
    const auto * null_map = nullable->tryGetNullMapColumn();
    return null_map ? null_map->getData().data() : nullptr;
}

/// The types of the elements of the searched array and of the needles.
struct SearchTypes
{
    DataTypePtr elem;
    DataTypePtr needle;
    bool needles_are_array = false;
};

SearchTypes getSearchTypes(const String & function_name, const DataTypePtr & arr_type, const DataTypePtr & x_type)
{
    const auto * array_type = typeid_cast<const DataTypeArray *>(arr_type.get());
    if (!array_type)
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "The first argument of function {} must be an array, got {}",
            function_name,
            arr_type->getName());

    /// The needle is a value of the type of the elements or an array of such values, by the number of dimensions, and
    /// NULL is a value of any type.
    const size_t elem_depth = array_type->getNumberOfDimensions() - 1;
    const DataTypePtr x_without_low_cardinality = recursiveRemoveLowCardinality(x_type);
    const auto * x_array_type = typeid_cast<const DataTypeArray *>(x_without_low_cardinality.get());
    const size_t x_depth = x_array_type ? x_array_type->getNumberOfDimensions() : 0;
    if (x_depth == elem_depth || isNothing(removeNullable(x_without_low_cardinality)))
        return {array_type->getNestedType(), x_type, false};
    if (x_depth == elem_depth + 1)
        return {array_type->getNestedType(), assert_cast<const DataTypeArray &>(*x_type).getNestedType(), true};

    throw Exception(
        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
        "The second argument of function {} must be a value of the type of the elements of the first argument, or an array of "
        "such values, got {} for an array of {}",
        function_name,
        x_type->getName(),
        array_type->getNestedType()->getName());
}

/// Searches without the comparison function if the elements and the needles are numbers or strings of the same type, apart
/// from `LowCardinality` and `Nullable`, or numbers that the type of the elements represents exactly, so that a conversion of
/// the needles to it does not change the comparison. Returns false otherwise.
template <bool upper>
bool searchDirectly(const ColumnsWithTypeAndName & arguments, const SearchTypes & types, size_t rows, PaddedPODArray<UInt64> & result)
{
    const DataTypePtr elem = recursiveRemoveLowCardinality(types.elem);
    const DataTypePtr needle = recursiveRemoveLowCardinality(types.needle);
    const DataTypePtr elem_value = removeNullable(elem);
    const DataTypePtr needle_value = removeNullable(needle);
    if (!elem_value->isValueRepresentedByNumber() && !isStringOrFixedString(elem_value))
        return false;
    /// Needles of the same type are not converted to the type of the elements, which can differ in the values, as `Bool`.
    DataTypePtr needle_target = needle;
    if (!elem_value->equals(*needle_value))
    {
        /// The common type of decimals has the larger scale, which does not always fit the values of the other one.
        const DataTypePtr common = isNumber(elem_value) && isNumber(needle_value) && !isDecimal(needle_value)
            ? tryGetLeastSupertype(DataTypes{elem_value, needle_value})
            : nullptr;
        if (!common || !common->equals(*elem_value))
            return false;
        needle_target = needle->isNullable() ? makeNullable(elem_value) : elem_value;
    }

    const ColumnPtr arr_column = castColumn(arguments[0], make_intrusive<DataTypeArray>(elem));
    const ColumnPtr x_column
        = castColumn(arguments[1], types.needles_are_array ? DataTypePtr(make_intrusive<DataTypeArray>(needle_target)) : needle_target);
    const auto args = Arguments::unwrap(arr_column, x_column, types.needles_are_array);

    const IColumn * elems = &args.arr.getData();
    const IColumn * needles = &args.needles;
    const UInt8 * elem_nulls = unwrapNullable(elems);
    const UInt8 * needle_nulls = unwrapNullable(needles);
    return dispatchCompare(*elems, *needles, [&](const auto & compare)
    {
        if (elem_nulls || needle_nulls)
            searchWithCompare<upper>(NullableCompare<std::decay_t<decltype(compare)>>{compare, elem_nulls, needle_nulls}, args, rows, result);
        else
            searchWithCompare<upper>(compare, args, rows, result);
    });
}

/// Searches with the comparison function, `less` or `lessOrEquals`, for any types of the elements and the needles. All
/// needles are searched at once: each round compares the middle elements of their remaining ranges with them in one call.
void searchWithFunction(
    const IFunctionBase & comparison, const SearchTypes & types, const Arguments & args, size_t rows, PaddedPODArray<UInt64> & result)
{
    PaddedPODArray<UInt64> begins(result.size());
    PaddedPODArray<UInt64> lo(result.size());
    PaddedPODArray<UInt64> hi(result.size());
    PaddedPODArray<UInt64> needle_positions(result.size());
    PaddedPODArray<UInt64> active;
    active.reserve(result.size());

    size_t k = 0;
    args.forEachNeedle(rows, [&](size_t begin, size_t end, size_t j)
    {
        begins[k] = begin;
        lo[k] = begin;
        hi[k] = end;
        needle_positions[k] = j;
        if (begin < end)
            active.push_back(k);
        ++k;
    });

    /// A constant needle stays constant, as the comparison was built for it.
    const bool needle_is_const = args.x_is_const && !args.needle_arrays;
    while (!active.empty())
    {
        auto middles = ColumnUInt64::create(active.size());
        auto needle_indices = ColumnUInt64::create(active.size());
        for (size_t a = 0; a < active.size(); ++a)
        {
            middles->getData()[a] = lo[active[a]] + (hi[active[a]] - lo[active[a]]) / 2;
            needle_indices->getData()[a] = needle_positions[active[a]];
        }

        const ColumnsWithTypeAndName comparison_arguments{
            {args.arr.getData().index(*middles, 0), types.elem, ""},
            {needle_is_const ? ColumnConst::create(args.needles.getPtr(), active.size()) : args.needles.index(*needle_indices, 0),
             types.needle,
             ""},
        };
        const ColumnPtr compared = comparison.execute(comparison_arguments, comparison.getResultType(), active.size(), /* dry_run = */ false);
        /// NULL is not true.
        const auto * flags = checkAndGetColumn<ColumnUInt8>(compared.get());

        size_t kept = 0;
        for (size_t a = 0; a < active.size(); ++a)
        {
            const size_t needle = active[a];
            const size_t middle = middles->getData()[a];
            if (flags ? flags->getData()[a] != 0 : compared->getBool(a))
                lo[needle] = middle + 1;
            else
                hi[needle] = middle;
            if (lo[needle] < hi[needle])
            {
                active[kept] = needle;
                ++kept;
            }
        }
        active.resize(kept);
    }

    for (size_t i = 0; i < result.size(); ++i)
        result[i] = lo[i] - begins[i];
}

template <bool upper>
class FunctionBoundAssumeSorted : public IFunction
{
public:
    static constexpr auto name = upper ? "upperBoundAssumeSorted" : "lowerBoundAssumeSorted";
    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionBoundAssumeSorted>(context); }

    explicit FunctionBoundAssumeSorted(ContextPtr context)
        : comparison_resolver(FunctionFactory::instance().get(upper ? "lessOrEquals" : "less", context))
    {
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    /// A constant needle is compared as a constant, as in `e < x`, which converts a constant string to the type of the elements.
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }
    /// The comparison with NULL decides, as for the other values.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// The comparison function handles `LowCardinality`, and the result is a count, not a value of the dictionary.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        const auto types = getSearchTypes(getName(), arguments[0].type, arguments[1].type);
        /// The same exception as from the comparison, if the elements and the needles cannot be compared.
        comparison_resolver->build(comparisonArguments(arguments, types));
        DataTypePtr result = make_intrusive<DataTypeUInt64>();
        if (types.needles_are_array)
            result = make_intrusive<DataTypeArray>(result);
        return result;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        /// The result for constant arguments is constant, as with `useDefaultImplementationForConstants`.
        if (isColumnConst(*arguments[0].column) && isColumnConst(*arguments[1].column))
            return ColumnConst::create(execute(arguments, 1), input_rows_count);
        return execute(arguments, input_rows_count);
    }

private:
    FunctionOverloadResolverPtr comparison_resolver;

    [[nodiscard]] ColumnPtr execute(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        const auto types = getSearchTypes(getName(), arguments[0].type, arguments[1].type);
        const auto args = Arguments::unwrap(arguments[0].column, arguments[1].column, types.needles_are_array);

        /// The results for arrays of needles have their offsets.
        ColumnPtr offsets;
        size_t result_size = input_rows_count;
        if (args.needle_arrays)
        {
            if (args.x_is_const)
            {
                const size_t needles_per_row = args.needle_arrays->getOffsets()[0];
                size_t total = 0;
                if (common::mulOverflow(needles_per_row, input_rows_count, total))
                    throw Exception(
                        ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                        "Too many results of function {}: {} needles in each of {} rows",
                        getName(),
                        needles_per_row,
                        input_rows_count);

                auto replicated = ColumnArray::ColumnOffsets::create(input_rows_count);
                for (size_t row = 0; row < input_rows_count; ++row)
                    replicated->getData()[row] = (row + 1) * needles_per_row;
                offsets = std::move(replicated);
            }
            else
            {
                offsets = args.needle_arrays->getOffsetsPtr();
            }
            result_size = input_rows_count ? assert_cast<const ColumnArray::ColumnOffsets &>(*offsets).getData().back() : 0;
        }

        auto result = ColumnUInt64::create(result_size);
        if (!searchDirectly<upper>(arguments, types, input_rows_count, result->getData()))
            searchWithFunction(*comparison_resolver->build(comparisonArguments(arguments, types)), types, args, input_rows_count, result->getData());

        if (!offsets)
            return result;
        return ColumnArray::create(std::move(result), offsets);
    }

    /// An element and a needle: a constant needle stays constant.
    static ColumnsWithTypeAndName comparisonArguments(const ColumnsWithTypeAndName & arguments, const SearchTypes & types)
    {
        const ColumnPtr & x = arguments[1].column;
        const bool needle_is_const = !types.needles_are_array && x && isColumnConst(*x);
        return {{nullptr, types.elem, ""}, {needle_is_const ? x : nullptr, types.needle, ""}};
    }
};

FunctionDocumentation makeDocumentation(
    const String & name, const String & comparison, const String & position, FunctionDocumentation::Examples examples)
{
    FunctionDocumentation::Description description = fmt::format(R"(
Returns the number of elements `e` of a sorted array `arr` for which `e {0} x` is true, the same as
`arrayCount(e -> e {0} x, arr)`, by binary search. This is the {1} position where `x` can be inserted while keeping the
array sorted, between `0` and `length(arr)`.

If `x` is an array, returns an array with the result for each of its elements. Sorted numbers or strings that are
compared with the elements of `arr` without a conversion of their values are all answered in one pass over `arr`.

The elements and `x` are compared as by the comparison operator `{0}`. A comparison with `NULL` or `NaN` is not true, so
`NULL` and `NaN` elements are never counted, and the result for a `NULL` or `NaN` needle is `0`.

<Note>
The function assumes that `e {0} x` is true for a prefix of `arr`, which holds when `arr` is sorted in ascending order, as
by `arraySort`, and its elements are compared with `x` in the same order as with each other. This is not the case, for
example, for `Dynamic` values of different types, which `arraySort` orders by their types. Otherwise, results are
undefined.
</Note>
    )", comparison, position);
    FunctionDocumentation::Syntax syntax = name + "(arr, x)";
    FunctionDocumentation::Arguments arguments = {
        {"arr", "A sorted array.", {"Array(T)"}},
        {"x", "The value to search for, or an array of values to search for.", {"Any", "Array(T)"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        fmt::format("The number of elements `e` of `arr` for which `e {} x`, or an array of such numbers if `x` is an array.", comparison),
        {"UInt64", "Array(UInt64)"}};
    const FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    return {description, syntax, arguments, {}, returned_value, std::move(examples), introduced_in, FunctionDocumentation::Category::Array};
}

}

REGISTER_FUNCTION(BoundAssumeSorted)
{
    factory.registerFunction<FunctionBoundAssumeSorted<false>>(makeDocumentation(
        "lowerBoundAssumeSorted",
        "<",
        "first",
        {
            {"Basic example", "SELECT lowerBoundAssumeSorted([1, 3, 3, 3, 4, 5], 3)", "1"},
            {"Array of values", "SELECT lowerBoundAssumeSorted([1, 3, 3, 3, 4, 5], [0, 3, 4, 10])", "[0,1,4,6]"},
            {"Values of another type", "SELECT lowerBoundAssumeSorted([1, 3, 3, 3, 4, 5], 3.5)", "4"},
        }));

    factory.registerFunction<FunctionBoundAssumeSorted<true>>(makeDocumentation(
        "upperBoundAssumeSorted",
        "<=",
        "last",
        {
            {"Basic example", "SELECT upperBoundAssumeSorted([1, 3, 3, 3, 4, 5], 3)", "4"},
            {"Array of values", "SELECT upperBoundAssumeSorted([1, 3, 3, 3, 4, 5], [0, 3, 4, 10])", "[0,4,5,6]"},
            {"Values of another type", "SELECT upperBoundAssumeSorted([1, 3, 3, 3, 4, 5], 3.5)", "4"},
        }));
}

}
