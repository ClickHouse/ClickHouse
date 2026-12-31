#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/hasNullable.h>
#include <Functions/FunctionFactory.h>
#include <Functions/array/arraySort.h>
#include <Functions/array/arraySortKeys.h>
#include <Functions/array/arraySortPrefixKeys.h>
#include <Common/NaNUtils.h>
#include <Common/iota.h>
#include <base/extended_types.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Compares rows by the values of a column of a concrete type, so `compareAt` is not a virtual call.
template <bool positive, typename ColumnType>
struct Less
{
    const ColumnType & column;

    explicit Less(const IColumn & column_)
        : column(assert_cast<const ColumnType &>(column_))
    {
    }

    bool operator()(size_t lhs, size_t rhs) const
    {
        if constexpr (positive)
            return column.compareAt(lhs, rhs, column, 1) < 0;
        else
            return column.compareAt(lhs, rhs, column, -1) > 0;
    }
};

template <bool positive, typename ColumnType>
struct NullableLess
{
    const ColumnType & nested_column;
    NullMapView null_map;

    explicit NullableLess(const IColumn & nested_column_, NullMapView null_map_)
        : nested_column(assert_cast<const ColumnType &>(nested_column_))
        , null_map(null_map_)
    {
    }

    bool operator()(size_t lhs, size_t rhs) const
    {
        bool lhs_is_null = null_map[lhs];
        bool rhs_is_null = null_map[rhs];

        if (lhs_is_null) [[unlikely]]
            return false;
        if (rhs_is_null) [[unlikely]]
            return true;

        if constexpr (positive)
            return nested_column.compareAt(lhs, rhs, nested_column, 1) < 0;
        else
            return nested_column.compareAt(lhs, rhs, nested_column, -1) > 0;
    }
};


template <bool positive>
struct GenericLess
{
    const IColumn & column;

    explicit GenericLess(const IColumn & column_) : column(column_) { }

    bool operator()(size_t lhs, size_t rhs) const
    {
        if constexpr (positive)
            return column.compareAt(lhs, rhs, column, 1) < 0;
        else
            return column.compareAt(lhs, rhs, column, -1) > 0;
    }
};

/// Compares rows by their keys, see `getSortKeys`. The keys are already in the order of the requested direction,
/// so there is one comparator, and one copy of the sorting algorithms, per size of the values of numeric columns.
template <typename Key>
struct KeyLess
{
    const Key * keys;

    bool operator()(size_t lhs, size_t rhs) const
    {
        return keys[lhs] < keys[rhs];
    }
};

/// NULLs are equal to each other and go after all other values in both directions.
template <typename Key>
struct NullableKeyLess
{
    const Key * keys;
    const UInt8 * null_map;

    bool operator()(size_t lhs, size_t rhs) const
    {
        bool lhs_is_null = null_map[lhs];
        bool rhs_is_null = null_map[rhs];

        if (lhs_is_null) [[unlikely]]
            return false;
        if (rhs_is_null) [[unlikely]]
            return true;

        return keys[lhs] < keys[rhs];
    }
};

/// Like `KeyLess`, but orders the rows with equal keys by their positions, so that the order is total.
template <typename Key>
struct KeyLessByPosition
{
    const Key * keys;

    bool operator()(size_t lhs, size_t rhs) const
    {
        Key lhs_key = keys[lhs];
        Key rhs_key = keys[rhs];
        return lhs_key < rhs_key || (lhs_key == rhs_key && lhs < rhs);
    }
};

/// Like `NullableKeyLess`, but orders the rows with equal keys, and NULLs, by their positions.
template <typename Key>
struct NullableKeyLessByPosition
{
    const Key * keys;
    const UInt8 * null_map;

    bool operator()(size_t lhs, size_t rhs) const
    {
        bool lhs_is_null = null_map[lhs];
        bool rhs_is_null = null_map[rhs];

        if (lhs_is_null || rhs_is_null) [[unlikely]]
            return lhs_is_null == rhs_is_null ? lhs < rhs : rhs_is_null;

        Key lhs_key = keys[lhs];
        Key rhs_key = keys[rhs];
        return lhs_key < rhs_key || (lhs_key == rhs_key && lhs < rhs);
    }
};

/// See `sortEqualByPosition`.
template <typename Index, typename Comparator>
void putRunsInPositionOrder(size_t * first, size_t size, size_t offset, const Comparator & less, PaddedPODArray<Index> & buffer)
{
    /// The place where the run of every element begins, and the next place of every run, indexed by where it begins.
    buffer.resize(2 * size);
    Index * run_of_element = buffer.data();
    Index * next_place = run_of_element + size;
    Index run_begin = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (i != 0 && less(first[i - 1], first[i]))
            run_begin = static_cast<Index>(i);
        next_place[i] = static_cast<Index>(i);
        run_of_element[first[i] - offset] = run_begin;
    }

    for (size_t element = 0; element < size; ++element)
    {
        Index & place = next_place[run_of_element[element]];
        first[place] = offset + element;
        ++place;
    }
}

/// In a range sorted by `less` that holds the positions `offset`, `offset + 1`, ... in some order,
/// puts every run of elements that `less` considers equal in the order of their positions.
template <typename Comparator>
void sortEqualByPosition(size_t * first, const size_t * last, size_t offset, const Comparator & less, PaddedPODArray<UInt32> & buffer)
{
    const size_t size = static_cast<size_t>(last - first);
    size_t pos = 1;
    while (pos < size && less(first[pos - 1], first[pos]))
        ++pos;
    if (pos >= size)
        return;

    if (size <= std::numeric_limits<UInt32>::max())
    {
        putRunsInPositionOrder(first, size, offset, less, buffer);
    }
    else
    {
        PaddedPODArray<size_t> wide_buffer;
        putRunsInPositionOrder(first, size, offset, less, wide_buffer);
    }
}

/// Sorts the range of every array in the permutation with `sort` (see `DefaultSort` and `PrefixKeySort`).
/// Without `limit_column`, and for a limit of zero, it is the full sort.
/// A full sort is stable if `stable` is set. `less_by_position`, if given, is `less` with the ties ordered by position:
/// the stable sort of small arrays uses it, which is faster than a separate pass over the ties.
template <typename Comparator, typename LessByPosition = std::nullptr_t, typename Sort = DefaultSort>
void sortRanges(
    ColumnArray::OffsetsView offsets,
    const IColumn * limit_column,
    IColumn::Permutation & permutation,
    Comparator less,
    bool stable,
    LessByPosition less_by_position = nullptr,
    Sort sort = {})
{
    /// With a total order, `pdqsort` does not use its fast path for many equal elements, so it is only good for small arrays.
    static constexpr size_t max_size_to_sort_by_position = 64;

    size_t * const indexes = permutation.data();
    const size_t size = offsets.size();
    PaddedPODArray<UInt32> buffer;

    ColumnArray::Offset current_offset = 0;
    for (size_t i = 0; i < size; ++i)
    {
        const auto next_offset = offsets[i];
        /// The limit may differ from row to row when it is passed as a non-constant column.
        const size_t limit = limit_column ? limit_column->getUInt(i) : 0;
        if (limit)
        {
            const auto effective_limit = std::min<size_t>(limit, next_offset - current_offset);
            sort(indexes + current_offset, indexes + current_offset + effective_limit, indexes + next_offset, less);
        }
        else if (!stable)
        {
            sort(indexes + current_offset, indexes + next_offset, less);
        }
        else
        {
            const size_t range_size = next_offset - current_offset;
            bool sorted_by_position = false;
            if constexpr (!std::is_same_v<LessByPosition, std::nullptr_t>)
            {
                if (range_size <= max_size_to_sort_by_position)
                {
                    ::sort(indexes + current_offset, indexes + next_offset, less_by_position);
                    sorted_by_position = true;
                }
            }

            if (!sorted_by_position)
            {
                sort(indexes + current_offset, indexes + next_offset, less);
                if (range_size > 1)
                    sortEqualByPosition(indexes + current_offset, indexes + next_offset, current_offset, less, buffer);
            }
        }
        current_offset = next_offset;
    }
}

/// Sorts by the rows of `mapped` if it is a column of numbers, possibly with NULLs. Returns false otherwise.
bool trySortRangesByKeys(
    ColumnArray::OffsetsView offsets,
    const IColumn & mapped,
    bool positive,
    const IColumn * limit_column,
    IColumn::Permutation & permutation,
    bool stable)
{
    const IColumn * values = &mapped;
    const UInt8 * null_map = nullptr;
    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&mapped))
    {
        values = &nullable->getNestedColumn();
        /// A column without a null map has no NULLs.
        if (auto nullable_null_map = nullable->tryGetNullMapData())
            null_map = nullable_null_map->data();
    }

    const size_t key_size = getSortKeySize(*values);
    if (!key_size)
        return false;

    callWithSortKeyType(key_size, [&]<typename Key>()
    {
        PaddedPODArray<Key> holder;
        const Key * keys = getSortKeys<Key>(*values, positive, holder);
        if (null_map)
            sortRanges(
                offsets,
                limit_column,
                permutation,
                NullableKeyLess<Key>{keys, null_map},
                stable,
                NullableKeyLessByPosition<Key>{keys, null_map});
        else
            sortRanges(offsets, limit_column, permutation, KeyLess<Key>{keys}, stable, KeyLessByPosition<Key>{keys});
    });
    return true;
}

/// Sorts by the rows of `mapped` with the comparison of the column.
/// Strings are sorted by their prefix keys first, see `PrefixKeySort`.
template <bool positive>
void sortRangesByColumn(
    ColumnArray::OffsetsView offsets, const IColumn & mapped, const IColumn * limit_column, IColumn::Permutation & permutation, bool stable)
{
    if (const auto * column_string = checkAndGetColumn<ColumnString>(&mapped))
    {
        sortRanges(
            offsets, limit_column, permutation, Less<positive, ColumnString>(mapped), stable, nullptr,
            makePrefixKeySort<positive>(prefixKeyGetter(*column_string)));
    }
    else if (const auto * column_fixed_string = checkAndGetColumn<ColumnFixedString>(&mapped))
    {
        sortRanges(
            offsets, limit_column, permutation, Less<positive, ColumnFixedString>(mapped), stable, nullptr,
            makePrefixKeySort<positive>(prefixKeyGetter(*column_fixed_string)));
    }
    else if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&mapped); nullable && !nullable->hasNullMap())
    {
        /// A column without a null map has no NULLs.
        sortRangesByColumn<positive>(offsets, nullable->getNestedColumn(), limit_column, permutation, stable);
    }
    else if (nullable)
    {
        const IColumn & nested_column = nullable->getNestedColumn();
        NullMapView null_map = *nullable->tryGetNullMapData();

        if (const auto * nested_string = checkAndGetColumn<ColumnString>(&nested_column))
            sortRanges(
                offsets, limit_column, permutation, NullableLess<positive, ColumnString>(nested_column, null_map), stable, nullptr,
                makePrefixKeySort<positive>(makeNullablePrefixKeyGetter<positive>(prefixKeyGetter(*nested_string), null_map)));
        else if (const auto * nested_fixed_string = checkAndGetColumn<ColumnFixedString>(&nested_column))
            sortRanges(
                offsets, limit_column, permutation, NullableLess<positive, ColumnFixedString>(nested_column, null_map), stable, nullptr,
                makePrefixKeySort<positive>(makeNullablePrefixKeyGetter<positive>(prefixKeyGetter(*nested_fixed_string), null_map)));
        else
            sortRanges(offsets, limit_column, permutation, GenericLess<positive>(mapped), stable);
    }
    else
    {
        GenericLess<positive> less(mapped);
        bool sorted_by_prefix_keys = callWithGenericStringPrefixKeyGetter(mapped, [&](auto get_key)
        {
            sortRanges(offsets, limit_column, permutation, less, stable, nullptr, makePrefixKeySort<positive>(get_key));
        });
        if (!sorted_by_prefix_keys)
            sortRanges(offsets, limit_column, permutation, less, stable);
    }
}

template <bool positive, typename ColumnType>
ColumnPtr sortNumericValues(const ColumnType & column, const ColumnArray & array)
{
    using T = typename ColumnType::ValueType;

    typename ColumnType::MutablePtr res_nested;
    if constexpr (is_decimal<T>)
        res_nested = ColumnType::create(0, column.getScale());
    else
        res_nested = ColumnType::create();
    typename ColumnType::Container & data = res_nested->getData();
    const auto & src_data = column.getData();
    data.assign(src_data.begin(), src_data.end());

    auto sort_range = [](T * from, T * to)
    {
        if constexpr (positive)
            ::sort(from, to);
        else
            ::sort(from, to, std::greater<T>());
    };

    ColumnArray::OffsetsView offsets = array.getOffsets();
    T * base = data.data();
    ColumnArray::Offset current_offset = 0;
    for (auto next_offset : offsets)
    {
        T * begin = base + current_offset;
        T * end = base + next_offset;
        if constexpr (is_floating_point<T>)
        {
            /// All NaNs go last in both directions, matching the `nan_direction_hint` that the
            /// generic path passes to `compareAt`.
            T * nan_begin = std::partition(begin, end, [](T x) { return !isNaN(x); });
            sort_range(begin, nan_begin);
        }
        else
        {
            sort_range(begin, end);
        }
        current_offset = next_offset;
    }

    return ColumnArray::create(std::move(res_nested), array.getOffsetsPtr());
}

template <bool positive>
ColumnPtr trySortNumericValues(const ColumnArray & array)
{
// NOLINTBEGIN(bugprone-macro-parentheses)
#define DISPATCH_FOR_NUMERIC_TYPE(TYPE) \
    if (const auto * column = checkAndGetColumn<ColumnVector<TYPE>>(&array.getData())) \
        return sortNumericValues<positive>(*column, array);
#define DISPATCH_FOR_DECIMAL_TYPE(TYPE) \
    if (const auto * column = checkAndGetColumn<ColumnDecimal<TYPE>>(&array.getData())) \
        return sortNumericValues<positive>(*column, array);
// NOLINTEND(bugprone-macro-parentheses)

    FOR_NUMERIC_TYPES(DISPATCH_FOR_NUMERIC_TYPE)
    DISPATCH_FOR_DECIMAL_TYPE(Decimal32)
    DISPATCH_FOR_DECIMAL_TYPE(Decimal64)
    DISPATCH_FOR_DECIMAL_TYPE(Decimal128)
    DISPATCH_FOR_DECIMAL_TYPE(Decimal256)
    DISPATCH_FOR_DECIMAL_TYPE(DateTime64)
#undef DISPATCH_FOR_NUMERIC_TYPE
#undef DISPATCH_FOR_DECIMAL_TYPE

    return nullptr;
}

}

template <bool positive, bool is_partial>
bool ArraySortImpl<positive, is_partial>::isIdempotent(const ColumnsWithTypeAndName & arguments)
{
    if (is_partial || arguments.size() != 1)
        return false;

    /// The sort is not stable, so the elements that compare equal must be the same value. It is not so for `0.` and `-0.`.
    const auto * array_type = typeid_cast<const DataTypeArray *>(arguments[0].type.get());
    if (!array_type)
        return false;

    const auto & element_type = array_type->getNestedType();
    return !element_type->lowCardinality() && element_type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion()
        && !hasTypeThatCanContainFloat(element_type);
}

template <bool positive, bool is_partial>
ColumnPtr ArraySortImpl<positive, is_partial>::execute(
    const ColumnArray & array,
    ColumnPtr mapped,
    const ColumnWithTypeAndName * fixed_arguments)
{
    const IColumn * limit_column = nullptr;
    if constexpr (is_partial)
    {
        if (!fixed_arguments)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected fixed arguments to get the limit for partial array sort");

        limit_column = fixed_arguments[0].column.get();
    }
    else
    {
        /// `mapped` is the array's own data when there is no lambda (and when an identity lambda
        /// returns its input column unchanged), so sorting a permutation by `mapped` and permuting
        /// the data is equivalent to sorting the values themselves.
        if (mapped.get() == &array.getData())
        {
            if (ColumnPtr res = trySortNumericValues<positive>(array))
                return res;
        }
    }

    size_t nested_size = array.getData().size();
    IColumn::Permutation permutation(nested_size);
    iota(permutation.data(), nested_size, IColumn::Permutation::value_type(0));

    /// Keys computed by a lambda can tie unequal elements, so a full sort by them orders the ties by position.
    const bool stable = !is_partial && mapped.get() != &array.getData();

    /// A `Nullable` column without a null map has no NULLs: sort by its nested column.
    const IColumn * sort_column = mapped.get();
    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(sort_column); nullable && !nullable->hasNullMap())
        sort_column = &nullable->getNestedColumn();

    ColumnArray::OffsetsView offsets = array.getOffsets();
    if (!trySortRangesByKeys(offsets, *sort_column, positive, limit_column, permutation, stable))
        sortRangesByColumn<positive>(offsets, *sort_column, limit_column, permutation, stable);

    return ColumnArray::create(array.getData().permute(permutation, 0), array.getOffsetsPtr());
}

/// `execute` is defined only here, and the functions over `Map` in another file call it as well.
template struct ArraySortImpl<true, false>;
template struct ArraySortImpl<false, false>;
template struct ArraySortImpl<true, true>;
template struct ArraySortImpl<false, true>;

REGISTER_FUNCTION(ArraySort)
{
    FunctionDocumentation::Description description = R"(
Sorts the elements of the provided array in ascending order.
If a lambda function `f` is specified, sorting order is determined by the result of
the lambda applied to each element of the array.
If the lambda accepts multiple arguments, the `arraySort` function is passed several
arrays that the arguments of `f` will correspond to.
If `f` returns equal values for unequal elements, they keep their order in the array.

If the array to sort contains `-Inf`, `NULL`, `NaN`, or `Inf` they will be sorted in the following order:

1. `-Inf`
2. `Inf`
3. `NaN`
4. `NULL`

`arraySort` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions).
)";
    FunctionDocumentation::Syntax syntax = "arraySort([f,] arr [, arr1, ... ,arrN])";
    FunctionDocumentation::Arguments arguments = {
        {"f(y1[, y2 ... yN])", "The lambda function to apply to elements of array `x`."},
        {"arr", "An array to be sorted. [`Array(T)`](/reference/data-types/array)"},
        {"arr1, ..., arrN", "Optional. N additional arrays, in the case when `f` accepts multiple arguments."}
    };
    FunctionDocumentation::ReturnedValue returned_value = {R"(
Returns the array `arr` sorted in ascending order if no lambda function is provided, otherwise
it returns an array sorted according to the logic of the provided lambda function. [`Array(T)`](/reference/data-types/array).
    )"};
    FunctionDocumentation::Examples examples = {
        {"Example 1", "SELECT arraySort([1, 3, 3, 0]);", "[0,1,3,3]"},
        {"Example 2", "SELECT arraySort(['hello', 'world', '!']);", "['!','hello','world']"},
        {"Example 3", "SELECT arraySort([1, nan, 2, NULL, 3, nan, -4, NULL, inf, -inf]);", "[-inf,-4,1,2,3,inf,nan,nan,NULL,NULL]"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArraySort>(documentation);

    description = R"(
Sorts the elements of an array in descending order.
If a function `f` is specified, the provided array is sorted in descending order of the result
of the function applied to the elements of the array.
If `f` accepts multiple arguments, the `arrayReverseSort` function is passed several arrays that
the arguments of `func` will correspond to.
If `f` returns equal values for unequal elements, they keep their order in the array.

If the array to sort contains `-Inf`, `NULL`, `NaN`, or `Inf` they will be sorted in the following order:

1. `Inf`
2. `-Inf`
3. `NaN`
4. `NULL`

`arrayReverseSort` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions).
    )";
    syntax = "arrayReverseSort([f,] arr [, arr1, ... ,arrN])";
    returned_value = {R"(
Returns the array `x` sorted in descending order if no lambda function is provided, otherwise
it returns an array sorted in descending order of the results of the provided lambda function. [`Array(T)`](/reference/data-types/array).
    )"};
    examples = {
        {"Example 1", "SELECT arrayReverseSort((x, y) -> y, [4, 3, 5], ['a', 'b', 'c']) AS res;", "[5,3,4]"},
        {"Example 2", "SELECT arrayReverseSort((x, y) -> -y, [4, 3, 5], [1, 2, 3]) AS res;", "[4,3,5]"},
    };
    documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayReverseSort>(documentation);

    description = R"(
This function is the same as `arraySort` but with an additional `limit` argument allowing partial sorting.

<Tip>
To retain only the sorted elements use `arrayResize`.
</Tip>
    )";
    syntax = "arrayPartialSort([f,] limit, arr [, arr1, ... ,arrN])";
    arguments = {
        {"f(arr[, arr1, ... ,arrN])", "The lambda function to apply to elements of array `x`.", {"Lambda function"}},
        {"limit", "Index value up until which sorting will occur.", {"(U)Int*"}},
        {"arr", "Array to be sorted.", {"Array(T)"}},
        {"arr1, ... ,arrN", "N additional arrays, in the case when `f` accepts multiple arguments.", {"Array(T)"}}
    };
    returned_value = {R"(
Returns an array of the same size as the original array where elements in the range `[1..limit]` are sorted
in ascending order. The remaining elements `(limit..N]` are in an unspecified order.
    )"};
    examples = {
        {"simple_int", "SELECT arrayPartialSort(2, [5, 9, 1, 3])", "[1,3,5,9]"},
        {"simple_string", "SELECT arrayPartialSort(2, ['expenses', 'lasso', 'embolism', 'gladly'])", "['embolism','expenses','gladly','lasso']"},
        {"retain_sorted", "SELECT arrayResize(arrayPartialSort(2, [5, 9, 1, 3]), 2)", "[1,3]"},
        {"lambda_simple", "SELECT arrayPartialSort((x) -> -x, 2, [5, 9, 1, 3])", "[9,5,1,3]"},
        {"lambda_complex", "SELECT arrayPartialSort((x, y) -> -y, 1, [0, 1, 2], [1, 2, 3]) as res", "[2,1,0]"}
    };
    introduced_in = {23, 2};
    documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayPartialSort>(documentation);

    description = R"(
This function is the same as `arrayReverseSort` but with an additional `limit` argument allowing partial sorting.

<Tip>
To retain only the sorted elements use `arrayResize`.
</Tip>
    )";
    syntax = "arrayPartialReverseSort([f,] limit, arr [, arr1, ... ,arrN])";
    returned_value = {R"(
Returns an array of the same size as the original array where elements in the range `[1..limit]` are sorted
in descending order. The remaining elements `(limit..N]` are in an unspecified order.
    )"};
    examples = {
        {"simple_int", "SELECT arrayPartialReverseSort(2, [5, 9, 1, 3])", "[9,5,1,3]"},
        {"simple_string", "SELECT arrayPartialReverseSort(2, ['expenses','lasso','embolism','gladly'])", "['lasso','gladly','expenses','embolism']"},
        {"retain_sorted", "SELECT arrayResize(arrayPartialReverseSort(2, [5, 9, 1, 3]), 2)", "[9,5]"},
        {"lambda_simple", "SELECT arrayPartialReverseSort((x) -> -x, 2, [5, 9, 1, 3])", "[1,3,5,9]"},
        {"lambda_complex", "SELECT arrayPartialReverseSort((x, y) -> -y, 1, [0, 1, 2], [1, 2, 3]) as res", "[0,1,2]"}
    };
    documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayPartialReverseSort>(documentation);
}

}
