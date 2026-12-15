#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/CompareHelper.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>
#include <Common/FunctionDocumentation.h>
#include <Common/assert_cast.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NO_COMMON_TYPE;
}

namespace
{

/// Comparators of the elements of the searched array with the needles. The indices are positions in the columns of the
/// elements and of the needles. All of them follow the order of `arraySort`: NaN and NULL are greater than any value.

template <typename T>
struct VectorCompare
{
    const T * elems;
    const T * needles;

    [[nodiscard]] bool elemLess(size_t i, size_t j) const { return CompareHelper<T>::less(elems[i], needles[j], 1); }
    [[nodiscard]] bool needleLess(size_t j, size_t i) const { return CompareHelper<T>::less(needles[j], elems[i], 1); }
    [[nodiscard]] bool needlesLess(size_t j, size_t k) const { return CompareHelper<T>::less(needles[j], needles[k], 1); }
};

/// With a final column class, the calls of `compareAt` are not virtual.
template <typename Column>
struct ColumnCompare
{
    const Column & elems;
    const Column & needles;

    [[nodiscard]] bool elemLess(size_t i, size_t j) const { return elems.compareAt(i, j, needles, 1) < 0; }
    [[nodiscard]] bool needleLess(size_t j, size_t i) const { return needles.compareAt(j, i, elems, 1) < 0; }
    [[nodiscard]] bool needlesLess(size_t j, size_t k) const { return needles.compareAt(j, k, needles, 1) < 0; }
};

/// Compares strings as if the shorter one was padded with zero bytes, which is how `FixedString` and `String` are compared.
int comparePadded(std::string_view lhs, std::string_view rhs)
{
    const size_t common_size = std::min(lhs.size(), rhs.size());
    if (const int res = lhs.substr(0, common_size).compare(rhs.substr(0, common_size)))
        return res;
    if (lhs.find_first_not_of('\0', common_size) != std::string_view::npos)
        return 1;
    if (rhs.find_first_not_of('\0', common_size) != std::string_view::npos)
        return -1;
    return 0;
}

/// A `FixedString` converted to `String` loses its trailing zero bytes, so it is compared with a `String` with padding.
struct PaddedStringCompare
{
    const ColumnString & elems;
    const ColumnString & needles;

    [[nodiscard]] bool elemLess(size_t i, size_t j) const { return comparePadded(elems.getDataAt(i), needles.getDataAt(j)) < 0; }
    [[nodiscard]] bool needleLess(size_t j, size_t i) const { return comparePadded(needles.getDataAt(j), elems.getDataAt(i)) < 0; }
    [[nodiscard]] bool needlesLess(size_t j, size_t k) const { return comparePadded(needles.getDataAt(j), needles.getDataAt(k)) < 0; }
};

/// `Nullable` elements or needles, compared as `ColumnNullable::compareAt` with `null_direction_hint = 1` does, but with a
/// comparator of the nested columns. A side without a null map is not nullable.
template <typename Compare>
struct NullableCompare
{
    Compare inner;
    const UInt8 * elem_nulls;
    const UInt8 * needle_nulls;

    [[nodiscard]] bool elemNull(size_t i) const { return elem_nulls && elem_nulls[i]; }
    [[nodiscard]] bool needleNull(size_t j) const { return needle_nulls && needle_nulls[j]; }

    [[nodiscard]] bool elemLess(size_t i, size_t j) const { return !elemNull(i) && (needleNull(j) || inner.elemLess(i, j)); }
    [[nodiscard]] bool needleLess(size_t j, size_t i) const { return !needleNull(j) && (elemNull(i) || inner.needleLess(j, i)); }
    [[nodiscard]] bool needlesLess(size_t j, size_t k) const { return !needleNull(j) && (needleNull(k) || inner.needlesLess(j, k)); }
};

template <bool upper, typename Compare>
struct Bound
{
    const Compare & compare;

    /// Whether the element `i` goes before the position of the needle `j`.
    [[nodiscard]] bool before(size_t i, size_t j) const
    {
        if constexpr (upper)
            return !compare.needleLess(j, i);
        else
            return compare.elemLess(i, j);
    }

    /// The first element in [lo, hi) that does not go before the needle `j`, or `hi`.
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

template <bool upper, typename Compare>
void searchScalars(const Compare & compare, ArrayRows arr, bool needle_is_const, PaddedPODArray<UInt64> & result)
{
    const Bound<upper, Compare> bound{compare};
    for (size_t row = 0; row < result.size(); ++row)
    {
        const size_t begin = arr.begin(row);
        result[row] = bound.search(begin, arr.end(row), needle_is_const ? 0 : row) - begin;
    }
}

template <bool upper, typename Compare>
void searchArrays(const Compare & compare, ArrayRows arr, ArrayRows needles, size_t rows, PaddedPODArray<UInt64> & result)
{
    const Bound<upper, Compare> bound{compare};
    size_t out = 0;
    for (size_t row = 0; row < rows; ++row)
    {
        const size_t begin = arr.begin(row);
        const size_t end = arr.end(row);
        const size_t needles_begin = needles.begin(row);
        const size_t needles_end = needles.end(row);

        bool needles_are_sorted = true;
        for (size_t j = needles_begin + 1; j < needles_end; ++j)
        {
            if (compare.needlesLess(j, j - 1))
            {
                needles_are_sorted = false;
                break;
            }
        }

        if (needles_are_sorted)
        {
            /// The position of each needle is not before the position of the previous one.
            size_t pos = begin;
            for (size_t j = needles_begin; j < needles_end; ++j)
            {
                pos = bound.gallop(pos, end, j);
                result[out++] = pos - begin;
            }
        }
        else
        {
            for (size_t j = needles_begin; j < needles_end; ++j)
                result[out++] = bound.search(begin, end, j) - begin;
        }
    }
}

/// Calls `callback` with the comparator for the elements and the needles, which are columns of the same type.
template <typename Callback>
void dispatchCompare(const IColumn & elems, const IColumn & needles, bool padded_strings, Callback && callback)
{
    if (padded_strings)
    {
        callback(PaddedStringCompare{assert_cast<const ColumnString &>(elems), assert_cast<const ColumnString &>(needles)});
        return;
    }

#define DISPATCH_VECTOR(COLUMN) \
    if (const auto * typed = checkAndGetColumn<COLUMN>(&elems)) \
    { \
        callback(VectorCompare<typename COLUMN::ValueType>{typed->getData().data(), assert_cast<const COLUMN &>(needles).getData().data()}); \
        return; \
    }
#define DISPATCH_NUMERIC(TYPE) DISPATCH_VECTOR(ColumnVector<TYPE>)
#define DISPATCH_DECIMAL(TYPE) DISPATCH_VECTOR(ColumnDecimal<TYPE>)
#define DISPATCH_COLUMN(COLUMN) \
    if (const auto * typed = checkAndGetColumn<COLUMN>(&elems)) \
    { \
        callback(ColumnCompare<COLUMN>{*typed, assert_cast<const COLUMN &>(needles)}); \
        return; \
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

    callback(ColumnCompare<IColumn>{elems, needles});
}

/// Returns the null map of a `Nullable` column and replaces the column by the nested one, or returns nullptr.
const UInt8 * unwrapNullable(const IColumn *& column)
{
    const auto * nullable = checkAndGetColumn<ColumnNullable>(column);
    if (!nullable)
        return nullptr;
    column = &nullable->getNestedColumn();
    return nullable->getNullMapData().data();
}

/// Whether the type or any of its nested types satisfies `predicate`.
template <typename Predicate>
bool containsType(const DataTypePtr & type, const Predicate & predicate)
{
    const DataTypePtr not_nullable = removeNullable(type);
    if (predicate(not_nullable))
        return true;

    const auto contains = [&](const DataTypePtr & nested) { return containsType(nested, predicate); };
    if (const auto * array = typeid_cast<const DataTypeArray *>(not_nullable.get()))
        return contains(array->getNestedType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(not_nullable.get()))
        return std::ranges::any_of(tuple->getElements(), contains);
    if (const auto * map = typeid_cast<const DataTypeMap *>(not_nullable.get()))
        return contains(map->getKeyType()) || contains(map->getValueType());
    return false;
}

/// The type of the values of an enum, or the type itself for other types.
DataTypePtr enumValuesType(const DataTypePtr & type)
{
    if (isEnum8(type))
        return make_intrusive<DataTypeInt8>();
    if (isEnum16(type))
        return make_intrusive<DataTypeInt16>();
    return type;
}

/// The common type of the elements and the needles, except for the `Enum` types of the elements at any depth: the array is
/// sorted by the values of the enum, and a conversion of the elements to `String` would not keep their order.
DataTypePtr getCommonType(const DataTypePtr & elem, const DataTypePtr & needle)
{
    if (!containsType(elem, [](const DataTypePtr & type) { return isEnum(type); }))
        return getLeastSupertype(DataTypes{elem, needle});

    const DataTypePtr elem_not_nullable = removeNullable(elem);
    const DataTypePtr needle_not_nullable = removeNullable(needle);
    const auto * elem_array = typeid_cast<const DataTypeArray *>(elem_not_nullable.get());
    const auto * elem_tuple = typeid_cast<const DataTypeTuple *>(elem_not_nullable.get());
    const auto * elem_map = typeid_cast<const DataTypeMap *>(elem_not_nullable.get());
    const auto * needle_array = typeid_cast<const DataTypeArray *>(needle_not_nullable.get());
    const auto * needle_tuple = typeid_cast<const DataTypeTuple *>(needle_not_nullable.get());
    const auto * needle_map = typeid_cast<const DataTypeMap *>(needle_not_nullable.get());

    DataTypePtr common;
    if (isNothing(needle_not_nullable))
    {
        common = elem_not_nullable;
    }
    else if (isEnum(elem_not_nullable))
    {
        /// A number or a value of another enum is compared with the values of the enum, and other needles, such as names,
        /// are converted to the enum.
        if (isNumber(needle_not_nullable) || (isEnum(needle_not_nullable) && !needle_not_nullable->equals(*elem_not_nullable)))
            common = getLeastSupertype(DataTypes{enumValuesType(elem_not_nullable), enumValuesType(needle_not_nullable)});
        else
            common = elem_not_nullable;
    }
    else if (elem_array && needle_array)
    {
        common = make_intrusive<DataTypeArray>(getCommonType(elem_array->getNestedType(), needle_array->getNestedType()));
    }
    else if (elem_tuple && needle_tuple && elem_tuple->getElements().size() == needle_tuple->getElements().size())
    {
        DataTypes elements;
        for (size_t i = 0; i < elem_tuple->getElements().size(); ++i)
            elements.push_back(getCommonType(elem_tuple->getElement(i), needle_tuple->getElement(i)));
        /// Tuples are compared by position, but a conversion to a tuple with names matches the elements by name.
        const bool same_names = !needle_tuple->hasExplicitNames() || needle_tuple->getElementNames() == elem_tuple->getElementNames();
        common = elem_tuple->hasExplicitNames() && same_names ? make_intrusive<DataTypeTuple>(elements, elem_tuple->getElementNames())
                                                              : make_intrusive<DataTypeTuple>(elements);
    }
    else if (elem_map && needle_map)
    {
        common = make_intrusive<DataTypeMap>(
            getCommonType(elem_map->getKeyType(), needle_map->getKeyType()),
            getCommonType(elem_map->getValueType(), needle_map->getValueType()));
    }
    else
    {
        throw Exception(ErrorCodes::NO_COMMON_TYPE, "There is no common type for {} and {}", elem->getName(), needle->getName());
    }

    return elem->isNullable() || needle->isNullable() ? makeNullableSafe(common) : common;
}

/// Types to which the elements of the searched array and the needles are converted.
struct SearchTypes
{
    DataTypePtr elem;
    DataTypePtr needle;
    bool needles_are_array = false;
    /// One of a `FixedString` and a `String`, converted to `String`.
    bool padded_strings = false;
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

    SearchTypes types;
    const DataTypePtr elem = recursiveRemoveLowCardinality(array_type->getNestedType());
    DataTypePtr needle = recursiveRemoveLowCardinality(x_type);

    const size_t elem_depth = array_type->getNumberOfDimensions() - 1;
    const auto * needle_array_type = typeid_cast<const DataTypeArray *>(needle.get());
    const size_t needle_depth = needle_array_type ? needle_array_type->getNumberOfDimensions() : 0;
    if (needle_depth == elem_depth + 1)
    {
        types.needles_are_array = true;
        needle = needle_array_type->getNestedType();
    }
    else if (needle_depth != elem_depth)
    {
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "The second argument of function {} must be a value of the type of the elements of the first argument, or an array of "
            "such values, got {} for an array of {}",
            function_name,
            x_type->getName(),
            array_type->getNestedType()->getName());
    }

    const DataTypePtr elem_not_nullable = removeNullable(elem);
    const DataTypePtr common = getCommonType(elem_not_nullable, removeNullable(needle));

    /// The values of a `Variant` or `Dynamic` are ordered by their types first, so a needle that brings such a type, at any
    /// depth, would not be compared with the elements by value.
    if (!common->equals(*elem_not_nullable) && containsType(common, [](const DataTypePtr & type) { return isVariant(type) || isDynamic(type); }))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Function {} cannot search for a value of type {} in an array of {}",
            function_name,
            x_type->getName(),
            array_type->getNestedType()->getName());

    if (!common->isComparable())
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} cannot compare values of type {}", function_name, common->getName());

    /// Each side keeps its own nullability, so that the other one is not converted to `Nullable`.
    types.elem = elem->isNullable() ? makeNullable(common) : common;
    types.needle = needle->isNullable() ? makeNullableSafe(common) : common;
    types.padded_strings = isString(common) && (isFixedString(elem_not_nullable) || isFixedString(removeNullable(needle)));
    return types;
}

template <bool upper>
class FunctionBoundAssumeSorted : public IFunction
{
public:
    static constexpr auto name = upper ? "upperBoundAssumeSorted" : "lowerBoundAssumeSorted";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionBoundAssumeSorted>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// Not on the dictionary of a `LowCardinality` needle: its default value is converted to the type of the elements as
    /// well, which can fail, and the result would be `LowCardinality`.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto types = getSearchTypes(getName(), arguments[0], arguments[1]);
        DataTypePtr result = make_intrusive<DataTypeUInt64>();
        if (types.needles_are_array)
            result = make_intrusive<DataTypeArray>(result);
        return result;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto types = getSearchTypes(getName(), arguments[0].type, arguments[1].type);

        /// A constant array stays constant, so it is converted once, and it is never replicated to the number of rows.
        const ColumnPtr arr_holder = castColumn(arguments[0], make_intrusive<DataTypeArray>(types.elem));
        const ColumnPtr x_holder
            = castColumn(arguments[1], types.needles_are_array ? DataTypePtr(make_intrusive<DataTypeArray>(types.needle)) : types.needle);

        const bool arr_is_const = isColumnConst(*arr_holder);
        const auto & arr = arr_is_const ? *checkAndGetColumnConstData<ColumnArray>(arr_holder.get())
                                        : assert_cast<const ColumnArray &>(*arr_holder);

        const bool x_is_const = isColumnConst(*x_holder);
        const IColumn & x = x_is_const ? assert_cast<const ColumnConst &>(*x_holder).getDataColumn() : *x_holder;
        const ColumnArray * needle_arrays = types.needles_are_array ? &assert_cast<const ColumnArray &>(x) : nullptr;

        const IColumn * elems = &arr.getData();
        const IColumn * needles = needle_arrays ? &needle_arrays->getData() : &x;
        const UInt8 * elem_nulls = unwrapNullable(elems);
        const UInt8 * needle_nulls = unwrapNullable(needles);

        const size_t needles_per_const_row = needle_arrays && x_is_const ? needle_arrays->getOffsets()[0] : 0;
        size_t result_size = input_rows_count;
        if (needle_arrays)
            result_size = x_is_const ? needles_per_const_row * input_rows_count : needles->size();

        auto result = ColumnUInt64::create(result_size);
        auto & result_data = result->getData();
        const ArrayRows arr_rows{arr.getOffsets(), arr_is_const};

        auto search = [&](const auto & compare)
        {
            if (needle_arrays)
                searchArrays<upper>(compare, arr_rows, ArrayRows{needle_arrays->getOffsets(), x_is_const}, input_rows_count, result_data);
            else
                searchScalars<upper>(compare, arr_rows, x_is_const, result_data);
        };

        dispatchCompare(*elems, *needles, types.padded_strings, [&](const auto & compare)
        {
            if (elem_nulls || needle_nulls)
                search(NullableCompare<std::decay_t<decltype(compare)>>{compare, elem_nulls, needle_nulls});
            else
                search(compare);
        });

        if (!needle_arrays)
            return result;

        if (!x_is_const)
            return ColumnArray::create(std::move(result), needle_arrays->getOffsetsPtr());

        auto offsets = ColumnArray::ColumnOffsets::create(input_rows_count);
        auto & offsets_data = offsets->getData();
        for (size_t row = 0; row < input_rows_count; ++row)
            offsets_data[row] = (row + 1) * needles_per_const_row;
        return ColumnArray::create(std::move(result), std::move(offsets));
    }
};

FunctionDocumentation makeDocumentation(
    const String & name, const String & relation, const String & position, FunctionDocumentation::Examples examples)
{
    FunctionDocumentation::Description description = fmt::format(R"(
Returns the number of elements of a sorted array that are {} `x`, which is the {} position where `x` can be
inserted while keeping the array sorted. The result is between `0` and `length(arr)`.

If `x` is an array, returns an array with the result for each of its elements. If the elements of `x` are sorted, they
are all answered in one pass over `arr`.

The order is the order of `arraySort`: `NaN` and `NULL` are greater than any value.

<Note>
The function assumes that `arr` is sorted in ascending order, as by `arraySort`. If it is not sorted, results are
undefined.
</Note>
    )", relation, position);
    FunctionDocumentation::Syntax syntax = name + "(arr, x)";
    FunctionDocumentation::Arguments arguments = {
        {"arr", "A sorted array.", {"Array(T)"}},
        {"x", "The value to search for, or an array of values to search for.", {"Any", "Array(T)"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        fmt::format("The number of elements of `arr` that are {} `x`, or an array of such numbers if `x` is an array.", relation),
        {"UInt64", "Array(UInt64)"}};
    const FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    return {description, syntax, arguments, {}, returned_value, std::move(examples), introduced_in, FunctionDocumentation::Category::Array};
}

}

REGISTER_FUNCTION(BoundAssumeSorted)
{
    factory.registerFunction<FunctionBoundAssumeSorted<false>>(makeDocumentation(
        "lowerBoundAssumeSorted",
        "less than",
        "first",
        {
            {"Basic example", "SELECT lowerBoundAssumeSorted([1, 3, 3, 3, 4, 5], 3)", "1"},
            {"Array of values", "SELECT lowerBoundAssumeSorted([1, 3, 3, 3, 4, 5], [0, 3, 4, 10])", "[0,1,4,6]"},
            {"NULL is greater than any value", "SELECT lowerBoundAssumeSorted([1, 2, NULL], NULL)", "2"},
        }));

    factory.registerFunction<FunctionBoundAssumeSorted<true>>(makeDocumentation(
        "upperBoundAssumeSorted",
        "less than or equal to",
        "last",
        {
            {"Basic example", "SELECT upperBoundAssumeSorted([1, 3, 3, 3, 4, 5], 3)", "4"},
            {"Array of values", "SELECT upperBoundAssumeSorted([1, 3, 3, 3, 4, 5], [0, 3, 4, 10])", "[0,4,5,6]"},
            {"NULL is greater than any value", "SELECT upperBoundAssumeSorted([1, 2, NULL], NULL)", "3"},
        }));
}

}
