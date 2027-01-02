#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/MaskOperations.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Common/Stopwatch.h>
#include <Common/assert_cast.h>
#include <Functions/IFunction.h>

#include <algorithm>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
}

template <typename T>
void expandDataByMask(PaddedPODArray<T> & data, PaddedSpan<const UInt8> mask, bool inverted, T default_value)
{
    if (mask.size() < data.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mask size should be no less than data size.");

    ssize_t from = static_cast<ssize_t>(data.size()) - 1;
    ssize_t index = static_cast<ssize_t>(mask.size()) - 1;
    data.resize_exact(mask.size());
    while (index >= 0)
    {
        if (!!mask[index] ^ inverted)
        {
            if (from < 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many bytes in mask");

            /// Copy only if it makes sense.
            if (index != from)
                data[index] = data[from];
            --from;
        }
        else
            data[index] = default_value;

        --index;
    }

    if (from != -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not enough bytes in mask");
}

/// Explicit instantiations - not to place the implementation of the function above in the header file.
#define INSTANTIATE(TYPE) \
template void expandDataByMask<TYPE>(PaddedPODArray<TYPE> &, PaddedSpan<const UInt8>, bool, TYPE);

INSTANTIATE(UInt8)
INSTANTIATE(UInt16)
INSTANTIATE(UInt32)
INSTANTIATE(UInt64)
INSTANTIATE(UInt128)
INSTANTIATE(UInt256)
INSTANTIATE(UInt512)
INSTANTIATE(Int8)
INSTANTIATE(Int16)
INSTANTIATE(Int32)
INSTANTIATE(Int64)
INSTANTIATE(Int128)
INSTANTIATE(Int256)
INSTANTIATE(Int512)
INSTANTIATE(BFloat16)
INSTANTIATE(Float32)
INSTANTIATE(Float64)
INSTANTIATE(Decimal32)
INSTANTIATE(Decimal64)
INSTANTIATE(Decimal128)
INSTANTIATE(Decimal256)
INSTANTIATE(Decimal512)
INSTANTIATE(DateTime64)
INSTANTIATE(Time64)
INSTANTIATE(char *)
INSTANTIATE(UUID)
INSTANTIATE(IPv4)
INSTANTIATE(IPv6)

#undef INSTANTIATE

template <bool inverted, bool compact, typename Container>
static size_t extractMaskNumericImpl(
    PaddedPODArray<UInt8> & mask,
    const Container & data,
    UInt8 null_value,
    std::optional<NullMapView> null_bytemap,
    PaddedPODArray<UInt8> * nulls)
{
    if constexpr (!compact)
    {
        if (data.size() != mask.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The size of a full data column is not equal to the size of a mask");
    }

    size_t data_index = 0;
    size_t ones_count = 0;
    size_t mask_size = mask.size();

    /// The mask changes only where it is 1.
    ///
    /// The compact case keeps `i` on such rows: it skips the rows with 0 before the loop and after every processed
    /// row, in a loop of its own that branches back to the processing of a row. With the test of the mask at the top
    /// of the loop, as in the other case, the compiler is free to end the processing of a row with an unconditional
    /// branch to the increment, and with that order of the code this loop takes 20% more time on AArch64 when most
    /// rows of the mask are 1.
    size_t i = 0;
    if constexpr (compact)
    {
        while (i != mask_size && !mask[i])
            ++i;
    }

    for (; i != mask_size; ++i)
    {
        if constexpr (!compact)
        {
            if (!mask[i])
                continue;
        }

        /// A compact result contains only the rows selected by the incoming mask.
        /// Keep `NULL` state in the original row positions while consuming selected values in order.
        size_t index = i;
        if constexpr (compact)
        {
            if (data_index == data.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The selected column has fewer rows than the mask");
            index = data_index;
            ++data_index;
        }

        UInt8 value = 0;
        if (null_bytemap && (*null_bytemap)[index])
        {
            value = null_value;
            if (nulls)
                (*nulls)[i] = 1;
        }
        else
            value = static_cast<bool>(data[index]);

        if constexpr (inverted)
            value = !value;

        if (value)
            ++ones_count;

        mask[i] = value;

        if constexpr (compact)
        {
            /// Stop right before the next row with 1, or at the last row. The attribute says nothing about the data:
            /// it makes the next row with 1 the fall-through path, so that the branch back to the processing of a row
            /// is a conditional one.
            while (i + 1 != mask_size && !mask[i + 1]) [[unlikely]]
                ++i;
        }
    }

    if constexpr (compact)
    {
        if (data_index != data.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The selected column has more rows than the mask");
    }

    return ones_count;
}

template <bool inverted, bool compact, typename NumericType>
static bool extractMaskNumeric(
    PaddedPODArray<UInt8> & mask,
    const ColumnPtr & column,
    UInt8 null_value,
    std::optional<NullMapView> null_bytemap,
    PaddedPODArray<UInt8> * nulls,
    MaskInfo & mask_info)
{
    const auto * numeric_column = checkAndGetColumn<ColumnVector<NumericType>>(column.get());
    if (!numeric_column)
        return false;

    const auto & data = numeric_column->getData();
    size_t ones_count = 0;
    ones_count = extractMaskNumericImpl<inverted, compact>(mask, data, null_value, null_bytemap, nulls);

    mask_info.has_ones = ones_count > 0;
    mask_info.has_zeros = ones_count != mask.size();
    mask_info.ones_count = ones_count;
    return true;
}

template <bool inverted>
static MaskInfo extractMaskFromConstOrNull(
    PaddedPODArray<UInt8> & mask,
    const ColumnPtr & column,
    UInt8 null_value,
    PaddedPODArray<UInt8> * nulls = nullptr)
{
    UInt8 value = 0;
    if (column->onlyNull())
    {
        value = null_value;
        if (nulls)
            std::fill(nulls->begin(), nulls->end(), 1);
    }
    else
        value = column->getBool(0);

    if constexpr (inverted)
        value = !value;

    size_t ones_count = 0;
    if (value)
        ones_count = countBytesInFilter(mask);
    else
        std::fill(mask.begin(), mask.end(), 0);

    return {.has_ones = ones_count > 0, .has_zeros = ones_count != mask.size()};
}

template <bool inverted, bool compact = false>
static MaskInfo extractMaskImpl(
    PaddedPODArray<UInt8> & mask,
    const ColumnPtr & col,
    UInt8 null_value,
    std::optional<NullMapView> null_bytemap,
    PaddedPODArray<UInt8> * nulls = nullptr)
{
    auto column = col->convertToFullColumnIfLowCardinality();

    /// Special implementation for Null and Const columns.
    if (column->onlyNull() || checkAndGetColumn<ColumnConst>(&*column))
        return extractMaskFromConstOrNull<inverted>(mask, column, null_value, nulls);

    if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&*column))
    {
        /// Empty if the column has no null map, which means it has no NULLs.
        return extractMaskImpl<inverted, compact>(mask, nullable_column->getNestedColumnPtr(), null_value, nullable_column->tryGetNullMapData(), nulls);
    }

    MaskInfo mask_info{};

    if (!(extractMaskNumeric<inverted, compact, UInt8>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, UInt16>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, UInt32>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, UInt64>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, Int8>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, Int16>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, Int32>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, Int64>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, BFloat16>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, Float32>(mask, column, null_value, null_bytemap, nulls, mask_info)
          || extractMaskNumeric<inverted, compact, Float64>(mask, column, null_value, null_bytemap, nulls, mask_info)))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot convert column {} to mask.", column->getName());

    return mask_info;
}

MaskInfo extractMask(
    PaddedPODArray<UInt8> & mask,
    const ColumnPtr & column,
    UInt8 null_value)
{
    return extractMaskImpl<false>(mask, column, null_value, std::nullopt);
}

MaskInfo extractInvertedMask(
    PaddedPODArray<UInt8> & mask,
    const ColumnPtr & column,
    UInt8 null_value)
{
    return extractMaskImpl<true>(mask, column, null_value, std::nullopt);
}

MaskInfo extractMask(
    PaddedPODArray<UInt8> & mask,
    const ColumnPtr & column,
    PaddedPODArray<UInt8> * nulls,
    UInt8 null_value)
{
    return extractMaskImpl<false>(mask, column, null_value, std::nullopt, nulls);
}

MaskInfo extractInvertedMask(
    PaddedPODArray<UInt8> & mask,
    const ColumnPtr & column,
    PaddedPODArray<UInt8> * nulls,
    UInt8 null_value)
{
    return extractMaskImpl<true>(mask, column, null_value, std::nullopt, nulls);
}


void inverseMask(PaddedPODArray<UInt8> & mask, MaskInfo & mask_info)
{
    for (auto & byte : mask)
        byte = !byte;
    std::swap(mask_info.has_ones, mask_info.has_zeros);
}

/// Whether the default value of a column of this type (the zero value, as inserted by `IColumn::insertDefault`
/// and `IColumn::expand`) can be not a valid value of the type. It is the case for `Enum` without an element
/// with the value 0, also nested in `Nullable`, `Tuple` or a typed path of `JSON`. Other types are not checked,
/// because their default value is either valid, or empty (`Array`, `Map`) or `NULL` (`Variant`, `Dynamic`).
static bool hasInvalidColumnDefault(const IDataType & type)
{
    if (const auto * enum8_type = typeid_cast<const DataTypeEnum8 *>(&type))
        return !enum8_type->hasValue(0);
    if (const auto * enum16_type = typeid_cast<const DataTypeEnum16 *>(&type))
        return !enum16_type->hasValue(0);
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
        return hasInvalidColumnDefault(*nullable_type->getNestedType());
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
        return std::ranges::any_of(tuple_type->getElements(), [](const auto & element) { return hasInvalidColumnDefault(*element); });
    if (const auto * object_type = typeid_cast<const DataTypeObject *>(&type))
        return std::ranges::any_of(object_type->getTypedPaths(), [](const auto & path) { return hasInvalidColumnDefault(*path.second); });
    return false;
}

template <typename EnumType>
static void fillUnusedEnumRows(IColumn & column, const EnumType & type, PaddedSpan<const UInt8> mask)
{
    auto & data = assert_cast<typename EnumType::ColumnType &>(column).getData();
    if (data.size() != mask.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mask size {} does not match the column size {}", mask.size(), data.size());

    const auto valid_value = type.getValues().front().second;
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = mask[i] ? data[i] : valid_value;
}

/// Replace the values in the rows outside of `mask` in the subcolumns of `column` where the default value
/// of the column is not a valid value of the type (see `hasInvalidColumnDefault`) with a valid value.
/// The unused rows are still converted together with the used rows, e.g. when `if` converts its branches
/// to the common type, so they must be valid values of the type. In `Nullable`, the rows can stay `NULL`,
/// but the nested column is fixed too, because the conversion of `Nullable` converts the nested column entirely.
static void fillUnusedRowsWithValidValues(IColumn & column, const IDataType & type, PaddedSpan<const UInt8> mask)
{
    if (!hasInvalidColumnDefault(type))
        return;

    /// A constant column has the same value in all rows, including the unused ones. The value is a result
    /// of the execution of the function on the used rows, so it is a valid value of the type.
    if (isColumnConst(column))
        return;

    if (const auto * enum8_type = typeid_cast<const DataTypeEnum8 *>(&type))
    {
        fillUnusedEnumRows(column, *enum8_type, mask);
    }
    else if (const auto * enum16_type = typeid_cast<const DataTypeEnum16 *>(&type))
    {
        fillUnusedEnumRows(column, *enum16_type, mask);
    }
    else if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        fillUnusedRowsWithValidValues(assert_cast<ColumnNullable &>(column).getNestedColumn(), *nullable_type->getNestedType(), mask);
    }
    else if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
    {
        auto & tuple_column = assert_cast<ColumnTuple &>(column);
        const auto & elements = tuple_type->getElements();
        for (size_t i = 0; i < elements.size(); ++i)
            fillUnusedRowsWithValidValues(tuple_column.getColumn(i), *elements[i], mask);
    }
    else if (const auto * object_type = typeid_cast<const DataTypeObject *>(&type))
    {
        auto & typed_paths = assert_cast<ColumnObject &>(column).getTypedPaths();
        for (const auto & [path, path_type] : object_type->getTypedPaths())
        {
            auto it = typed_paths.find(path);
            if (it != typed_paths.end())
                fillUnusedRowsWithValidValues(it->second->assumeMutableRef(), *path_type, mask);
        }
    }
}

/// Whether filtering the captured columns of a lazy argument copies non-numeric data (strings, arrays, `FixedString`, ...),
/// for which a negative size hint reserves all of it, however few rows are selected.
static bool capturesNonNumericData(const ColumnFunction & column_function)
{
    return std::ranges::any_of(column_function.getCapturedColumns(), [](const ColumnWithTypeAndName & captured)
    {
        const IColumn & column = *captured.column;
        if (const auto * nested = typeid_cast<const ColumnFunction *>(&column))
            return capturesNonNumericData(*nested);
        /// Filtering these copies no data: a constant keeps its value, the others filter only their indexes.
        if (isColumnConst(column) || column.lowCardinality() || column.isReplicated())
            return false;
        return !removeNullable(captured.type)->isValueRepresentedByNumber();
    });
}

static ssize_t filterSizeHint(const ColumnFunction & column_function, PaddedSpan<const UInt8> mask)
{
    return capturesNonNumericData(column_function) ? static_cast<ssize_t>(countBytesInFilter(mask)) : -1;
}

void maskedExecute(ColumnWithTypeAndName & column, PaddedSpan<const UInt8> mask, const MaskInfo & mask_info, FunctionExecutionProfile * profile)
{
    const auto * column_function = checkAndGetShortCircuitArgument(column.column);
    if (!column_function)
        return;

    size_t original_size = column.column->size();

    ColumnWithTypeAndName result;
    if (!mask_info.has_ones)
    {
        /// If mask contains only zeros, we can just create a column with default values as it will be ignored.
        /// But it is still converted together with other columns, so the values must be valid values of the type.
        auto result_type = column_function->getResultType();
        auto default_column = result_type->createColumnConstWithDefaultValue(original_size)->convertToFullColumnIfConst();
        if (hasInvalidColumnDefault(*result_type))
        {
            auto mut_default_column = IColumn::mutate(std::move(default_column));
            fillUnusedRowsWithValidValues(*mut_default_column, *result_type, mask);
            default_column = std::move(mut_default_column);
        }
        column = {default_column, result_type, ""};
    }
    else if (mask_info.has_zeros)
    {
        /// If it contains both zeros and ones, we need to execute the function only on the mask values
        /// First we filter the column, which creates a new column, then we apply the column, and finally we expand it
        /// Expanding is done to keep consistency in function calls (all columns the same size) and it's ok
        /// since the values won't be used by `if`. But they are still converted together with the used values,
        /// e.g. when `if` converts its branches to the common type, so they must be valid values of the type.
        if (profile)
        {
            Stopwatch watch;
            auto filtered = column_function->filter(mask, filterSizeHint(*column_function, mask));
            auto filter_after_execution = typeid_cast<const ColumnFunction *>(filtered.get())->reduce(/* dry_run = */ false, profile);
            auto mut_column = IColumn::mutate(std::move(filter_after_execution.column));
            mut_column->expand(mask, false);
            fillUnusedRowsWithValidValues(*mut_column, *filter_after_execution.type, mask);
            auto total_elapsed = watch.elapsed();
            profile->lazy_executed_additional_elapsed = total_elapsed - profile->execution_elapsed;
            profile->execution_elapsed = total_elapsed;
            column.column = std::move(mut_column);
        }
        else
        {
            auto filtered = column_function->filter(mask, filterSizeHint(*column_function, mask));
            auto filter_after_execution = typeid_cast<const ColumnFunction *>(filtered.get())->reduce(/* dry_run = */ false, profile);
            auto mut_column = IColumn::mutate(std::move(filter_after_execution.column));
            mut_column->expand(mask, false);
            fillUnusedRowsWithValidValues(*mut_column, *filter_after_execution.type, mask);
            column.column = std::move(mut_column);
        }
    }
    else
        column = column_function->reduce(/* dry_run = */ false, profile);

    chassert(column.column->size() == original_size);
}

template <bool inverted>
static MaskInfo maskedExecuteAndUpdateMaskImpl(
    const ColumnWithTypeAndName & column,
    PaddedPODArray<UInt8> & mask,
    const MaskInfo & mask_info,
    PaddedPODArray<UInt8> * nulls,
    UInt8 null_value,
    FunctionExecutionProfile * profile)
{
    if (!mask_info.has_ones)
        return mask_info;

    const auto * column_function = checkAndGetShortCircuitArgument(column.column);
    if (!column_function)
        return extractMaskImpl<inverted>(mask, column.column, null_value, std::nullopt, nulls);

    if (!mask_info.has_zeros)
    {
        auto result = column_function->reduce(/* dry_run = */ false, profile);
        return extractMaskImpl<inverted>(mask, result.column, null_value, std::nullopt, nulls);
    }

    /// Unlike `if`/`multiIf`, `and`/`or` only need to update the mask. Consume the selected
    /// result directly instead of expanding it to the full block and reading it again.
    /// Only this path accepts compact columns; the public `extractMask` functions keep
    /// requiring full-sized columns.
    if (profile)
    {
        /// Filtering is the only extra work of the lazy execution here: the mask is updated
        /// from the argument's result in either case, so it is not counted as an overhead.
        Stopwatch watch;
        auto filtered = column_function->filter(mask, filterSizeHint(*column_function, mask));
        auto result = assert_cast<const ColumnFunction &>(*filtered).reduce(/* dry_run = */ false, profile);
        auto total_elapsed = watch.elapsed();
        profile->lazy_executed_additional_elapsed = total_elapsed - profile->execution_elapsed;
        profile->execution_elapsed = total_elapsed;
        return extractMaskImpl<inverted, true>(mask, result.column, null_value, std::nullopt, nulls);
    }

    auto filtered = column_function->filter(mask, filterSizeHint(*column_function, mask));
    auto result = assert_cast<const ColumnFunction &>(*filtered).reduce();
    return extractMaskImpl<inverted, true>(mask, result.column, null_value, std::nullopt, nulls);
}

MaskInfo maskedExecuteAndUpdateMask(
    const ColumnWithTypeAndName & column,
    PaddedPODArray<UInt8> & mask,
    const MaskInfo & mask_info,
    bool inverted,
    PaddedPODArray<UInt8> * nulls,
    UInt8 null_value,
    FunctionExecutionProfile * profile)
{
    return inverted ? maskedExecuteAndUpdateMaskImpl<true>(column, mask, mask_info, nulls, null_value, profile)
                    : maskedExecuteAndUpdateMaskImpl<false>(column, mask, mask_info, nulls, null_value, profile);
}

void executeColumnIfNeeded(ColumnWithTypeAndName & column, bool empty, FunctionExecutionProfile * profile)
{
    const auto * column_function = checkAndGetShortCircuitArgument(column.column);
    if (!column_function)
        return;

    size_t original_size = column.column->size();

    if (!empty)
        column = column_function->reduce(/* dry_run = */ false, profile);
    else
        column.column = column_function->getResultType()->createColumnConstWithDefaultValue(original_size)->convertToFullColumnIfConst();

    chassert(column.column->size() == original_size);
}

int checkShortCircuitArguments(const ColumnsWithTypeAndName & arguments)
{
    int last_short_circuit_argument_index = -1;
    for (size_t i = 0; i != arguments.size(); ++i)
    {
        if (checkAndGetShortCircuitArgument(arguments[i].column))
            last_short_circuit_argument_index = static_cast<int>(i);
    }

    return last_short_circuit_argument_index;
}

void copyMask(PaddedSpan<const UInt8> from, PaddedPODArray<UInt8> & to)
{
    if (from.size() != to.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot copy mask, because source and destination have different size");

    if (from.empty())
        return;

    memcpy(to.data(), from.data(), from.size() * sizeof(*from.data()));
}

}
