#include <Columns/ColumnSparse.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Common/assert_cast.h>
#include <Common/findExtreme.h>
#include <Core/AccurateComparison.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>
#include <base/wide_integer_to_string.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
extern const int LOGICAL_ERROR;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int SIZES_OF_ARRAYS_DONT_MATCH;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

const ColumnConst * checkAndGetColumnConstStringOrFixedString(const IColumn * column)
{
    if (!isColumnConst(*column))
        return {};

    const ColumnConst * res = assert_cast<const ColumnConst *>(column);

    if (checkColumn<ColumnString>(&res->getDataColumn()) || checkColumn<ColumnFixedString>(&res->getDataColumn()))
        return res;

    return {};
}


Columns convertConstTupleToConstantElements(const ColumnConst & column)
{
    const ColumnTuple & src_tuple = assert_cast<const ColumnTuple &>(column.getDataColumn());
    const auto & src_tuple_columns = src_tuple.getColumns();
    size_t tuple_size = src_tuple_columns.size();
    size_t rows = column.size();

    Columns res(tuple_size);
    for (size_t i = 0; i < tuple_size; ++i)
        res[i] = ColumnConst::create(src_tuple_columns[i], rows);

    return res;
}

ColumnWithTypeAndName columnGetNested(const ColumnWithTypeAndName & col)
{
    if (col.type->isNullable())
    {
        const DataTypePtr & nested_type = static_cast<const DataTypeNullable &>(*col.type).getNestedType();

        if (!col.column)
        {
            return ColumnWithTypeAndName{nullptr, nested_type, col.name};
        }
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*col.column))
        {
            const auto & nested_col = nullable->getNestedColumnPtr();
            return ColumnWithTypeAndName{nested_col, nested_type, col.name};
        }
        if (const auto * const_column = checkAndGetColumn<ColumnConst>(&*col.column))
        {
            const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&const_column->getDataColumn());

            ColumnPtr nullable_res;
            if (nullable_column)
            {
                const auto & nested_col = nullable_column->getNestedColumnPtr();
                nullable_res = ColumnConst::create(nested_col, col.column->size());
            }
            else
            {
                nullable_res = makeNullable(col.column);
            }
            return ColumnWithTypeAndName{nullable_res, nested_type, col.name};
        }
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} for DataTypeNullable", col.dumpStructure());
    }
    return col;
}

ColumnsWithTypeAndName createBlockWithNestedColumns(const ColumnsWithTypeAndName & columns)
{
    ColumnsWithTypeAndName res;
    for (const auto & col : columns)
        res.emplace_back(columnGetNested(col));

    return res;
}

namespace
{

String withOrdinalEnding(size_t argument_index)
{
    /// `argument_index` is a zero-based argument index; produce the ordinal for the human-facing position `n = argument_index + 1`
    /// (1st, 2nd, 3rd, 4th, ...). The teens 11, 12, 13 use "th" despite ending in 1, 2, 3.
    const size_t n = argument_index + 1;
    const char * suffix = "th";
    if (n % 100 < 11 || n % 100 > 13)
    {
        switch (n % 10)
        {
            case 1:
                suffix = "st";
                break;
            case 2:
                suffix = "nd";
                break;
            case 3:
                suffix = "rd";
                break;
            default:
                break;
        }
    }
    return std::to_string(n) + suffix;
}

void validateArgumentsImpl(
    const String & function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t argument_offset,
    const FunctionArgumentDescriptors & descriptors)
{
    for (size_t i = 0; i < descriptors.size(); ++i)
    {
        const auto argument_index = i + argument_offset;
        if (argument_index >= arguments.size())
            break;

        const auto & arg = arguments[argument_index];
        const auto & descriptor = descriptors[i];
        if (int error_code = descriptor.isValid(arg.type, arg.column); error_code != 0)
            throw Exception(
                error_code,
                "A value of illegal type was provided as {} argument '{}' to function '{}'. Expected: {}, got: {}",
                withOrdinalEnding(argument_index),
                descriptor.name,
                function_name,
                descriptor.type_name,
                arg.type ? arg.type->getName() : "<?>");
    }
}

void validateVariadicArgumentsImpl(
    const String & function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t argument_offset,
    const FunctionArgumentDescriptor & variadic_descriptor)
{
    for (size_t argument_index = argument_offset; argument_index < arguments.size(); ++argument_index)
    {
        const auto & arg = arguments[argument_index];
        if (int error_code = variadic_descriptor.isValid(arg.type, arg.column); error_code != 0)
            throw Exception(
                error_code,
                "A value of illegal type was provided as {} argument '{}' to function '{}'. Expected: {}, got: {}",
                withOrdinalEnding(argument_index),
                variadic_descriptor.name,
                function_name,
                variadic_descriptor.type_name,
                arg.type ? arg.type->getName() : "<?>");
    }
}

}

int FunctionArgumentDescriptor::isValid(const DataTypePtr & data_type, const ColumnPtr & column) const
{
    if (name.empty() || type_name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "name or type_name are not set");

    if (type_validator && (data_type == nullptr || !type_validator(*data_type)))
        return ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT;

    if (column_validator && (column == nullptr || !column_validator(*column)))
        return ErrorCodes::ILLEGAL_COLUMN;

    return 0;
}

void validateFunctionArguments(
    const IFunction & func,
    const ColumnsWithTypeAndName & arguments,
    const FunctionArgumentDescriptors & mandatory_args,
    const FunctionArgumentDescriptors & optional_args)
{
    validateFunctionArguments(func.getName(), arguments, mandatory_args, optional_args);
}

std::string_view getArgumentSingularOrPlural(const auto & args)
{
    return args.size() == 1 ? "argument" : "arguments";
}

void validateFunctionArguments(
    const String & function_name,
    const ColumnsWithTypeAndName & arguments,
    const FunctionArgumentDescriptors & mandatory_args,
    const FunctionArgumentDescriptors & optional_args)
{
    if (arguments.size() < mandatory_args.size() || arguments.size() > mandatory_args.size() + optional_args.size())
    {
        String expected_args_string;
        if (!mandatory_args.empty() && !optional_args.empty())
            expected_args_string = fmt::format(
                "{} mandatory {} and {} optional {}",
                mandatory_args.size(),
                getArgumentSingularOrPlural(mandatory_args),
                optional_args.size(),
                getArgumentSingularOrPlural(optional_args));
        else if (!mandatory_args.empty() && optional_args.empty())
            expected_args_string = fmt::format(
                "{} {}", mandatory_args.size(), getArgumentSingularOrPlural(mandatory_args)); /// intentionally not "_mandatory_ arguments"
        else if (mandatory_args.empty() && !optional_args.empty())
            expected_args_string = fmt::format("{} optional {}", optional_args.size(), getArgumentSingularOrPlural(optional_args));
        else
            expected_args_string = "0 arguments";

        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "An incorrect number of arguments was specified for function '{}'. Expected {}, got {}",
            function_name,
            expected_args_string,
            fmt::format("{} {}", arguments.size(), getArgumentSingularOrPlural(arguments)));
    }

    validateArgumentsImpl(function_name, arguments, 0, mandatory_args);
    if (!optional_args.empty())
        validateArgumentsImpl(function_name, arguments, mandatory_args.size(), optional_args);
}

void validateFunctionArgumentsWithVariadics(
    const IFunction & func,
    const ColumnsWithTypeAndName & arguments,
    const FunctionArgumentDescriptors & mandatory_args,
    const FunctionArgumentDescriptor & variadic_args)
{
    if (arguments.size() < mandatory_args.size())
    {
        String expected_args_string;
        if (!mandatory_args.empty())
            expected_args_string = fmt::format(
                "{} {}",
                mandatory_args.size(),
                getArgumentSingularOrPlural(mandatory_args));
        else if (!mandatory_args.empty())
            expected_args_string = fmt::format(
                "{} {}", mandatory_args.size(), getArgumentSingularOrPlural(mandatory_args));
        else
            expected_args_string = "0 arguments";

        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "An incorrect number of arguments was specified for function '{}'. Expected at least {}, got {}",
            func.getName(),
            expected_args_string,
            fmt::format("{} {}", arguments.size(), getArgumentSingularOrPlural(arguments)));
    }

    validateArgumentsImpl(func.getName(), arguments, 0, mandatory_args);
    validateVariadicArgumentsImpl(func.getName(), arguments, mandatory_args.size(), variadic_args);
}

void validateNumberOfFunctionArguments(
    const IFunction & func,
    const ColumnsWithTypeAndName & arguments,
    size_t expected_min_args,
    size_t expected_max_args)
{
    if (arguments.size() < expected_min_args || arguments.size() > expected_max_args)
    {
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Incorrect number of arguments for function {}. Expected {} or {}, got {}",
            func.getName(),
            expected_min_args,
            expected_max_args,
            arguments.size());
        }
}

std::pair<VectorWithMemoryTracking<const IColumn *>, const ColumnArray::Offset *>
checkAndGetNestedArrayOffset(const IColumn ** columns, size_t num_arguments)
{
    chassert(num_arguments > 0);
    VectorWithMemoryTracking<const IColumn *> nested_columns(num_arguments);
    std::optional<ColumnArray::OffsetsView> offsets;
    for (size_t i = 0; i < num_arguments; ++i)
    {
        std::optional<ColumnArray::OffsetsView> offsets_i;
        if (const ColumnArray * arr = checkAndGetColumn<const ColumnArray>(columns[i]))
        {
            nested_columns[i] = &arr->getData();
            offsets_i = arr->getOffsets();
        }
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} as argument of function", columns[i]->getName());
        if (i == 0)
            offsets = offsets_i;
        else if (*offsets_i != *offsets)
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Lengths of all arrays passed to aggregate function must be equal.");
    }
    return {nested_columns, offsets->data()};  /// NOLINT(clang-analyzer-core.CallAndMessage)
}

ColumnPtr
wrapInNullable(const ColumnPtr & src, const ColumnsWithTypeAndName & args, const DataTypePtr & result_type, size_t input_rows_count)
{
    ColumnPtr result_null_map_column;

    /// If result is already nullable.
    ColumnPtr src_not_nullable = src;

    if (src->onlyNull())
        return src;
    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*src))
    {
        src_not_nullable = nullable->getNestedColumnPtr();
        result_null_map_column = nullable->tryGetNullMapColumnPtr();
    }

    for (const auto & elem : args)
    {
        if (!elem.type->isNullable())
            continue;

        /// Const Nullable that are NULL.
        if (elem.column->onlyNull())
        {
            chassert(result_type->isNullable());
            return result_type->createColumnConstWithDefaultValue(input_rows_count);
        }

        if (isColumnConst(*elem.column))
            continue;

        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*elem.column))
        {
            /// The arguments without a null map have no NULLs.
            ColumnPtr null_map_column = nullable->tryGetNullMapColumnPtr();
            if (!null_map_column)
                continue;

            if (!result_null_map_column)
            {
                result_null_map_column = null_map_column;
            }
            else
            {
                MutableColumnPtr mutable_result_null_map_column = IColumn::mutate(std::move(result_null_map_column));

                NullMap & result_null_map = assert_cast<ColumnUInt8 &>(*mutable_result_null_map_column).getData();
                NullMapView src_null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();

                for (size_t i = 0, size = result_null_map.size(); i < size; ++i)
                    result_null_map[i] |= src_null_map[i];

                result_null_map_column = std::move(mutable_result_null_map_column);
            }
        }
    }

    if (!result_null_map_column)
        return makeNullable(src);

    return ColumnNullable::create(src_not_nullable->convertToFullColumnIfConst(), result_null_map_column);
}

ColumnPtr wrapInNullable(const ColumnPtr & src, ColumnPtr null_map)
{
    if (src->onlyNull())
        return src;

    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(src.get()))
    {
        ColumnPtr src_not_nullable = nullable->getNestedColumnPtr();
        auto src_null_map_ptr = nullable->tryGetNullMapData();

        if (!src_null_map_ptr)
        {
            /// The source has no NULLs, only the given null map defines the NULLs.
        }
        else if (null_map)
        {
            const auto & src_null_map = *src_null_map_ptr;
            /// Reuse null_map as result_null_map if possible, thus avoiding unnecessary memory allocation.
            auto result_null_map_column = IColumn::mutate(std::move(null_map));
            auto & result_null_map = assert_cast<ColumnUInt8 &>(*result_null_map_column).getData();
            for (size_t i = 0; i < result_null_map.size(); ++i)
                result_null_map[i] |= src_null_map[i];
            null_map = std::move(result_null_map_column);
        }
        else
        {
            /// Share the null map between src and result.
            null_map = nullable->tryGetNullMapColumnPtr();
        }

        return ColumnNullable::create(src_not_nullable->convertToFullColumnIfConst(), null_map);
    }
    if (const auto * const_src = checkAndGetColumn<ColumnConst>(src.get()))
    {
        /// Only collapse the result to a single ColumnConst when the input null map is
        /// uniform (or absent). Per-row null maps cannot be folded onto a constant value
        /// without losing the not-null rows.
        bool uniform_null_map = true;
        UInt8 is_null = 0;
        if (null_map)
        {
            NullMapView null_map_data = assert_cast<const ColumnUInt8 &>(*null_map).getData();
            is_null = null_map_data.empty() ? 0 : null_map_data[0];
            for (size_t i = 1, size = null_map_data.size(); i < size; ++i)
            {
                if (null_map_data[i] != is_null)
                {
                    uniform_null_map = false;
                    break;
                }
            }
        }

        if (uniform_null_map)
        {
            ColumnPtr result_null_map_column = ColumnUInt8::create(1, is_null || const_src->isNullAt(0));
            const auto * nullable_data = checkAndGetColumn<ColumnNullable>(&const_src->getDataColumn());
            auto data_not_nullable = nullable_data ? nullable_data->getNestedColumnPtr() : const_src->getDataColumnPtr();
            return ColumnConst::create(ColumnNullable::create(data_not_nullable, result_null_map_column), const_src->size());
        }

        /// Heterogeneous null map: expand the constant and merge the inner null map (if any)
        /// into the caller's per-row null_map.
        const auto * nullable_data = checkAndGetColumn<ColumnNullable>(&const_src->getDataColumn());
        if (nullable_data && nullable_data->isNullAt(0))
        {
            auto result_null_map_column = IColumn::mutate(std::move(null_map));
            auto & result_null_map = assert_cast<ColumnUInt8 &>(*result_null_map_column).getData();
            std::fill(result_null_map.begin(), result_null_map.end(), UInt8(1));
            null_map = std::move(result_null_map_column);
        }
        ColumnPtr inner = nullable_data
            ? ColumnConst::create(nullable_data->getNestedColumnPtr(), const_src->size())
            : src;
        return ColumnNullable::create(inner->convertToFullColumnIfConst(), null_map);
    }
    /// Past the `Nullable` and `Const` branches, `src` is guaranteed to be neither, so
    /// `convertToFullColumnIfConst` would be a no-op that only adds a ref to the underlying
    /// column. Pass `src` directly so that `ColumnNullable::create(const ColumnPtr &, ...)`
    /// sees `use_count() == 1` when the caller is the unique owner.
    /// If `null_map` is nullptr, the result has no null map.
    return ColumnNullable::create(src, null_map);
}

NullPresence getNullPresense(const ColumnsWithTypeAndName & args)
{
    NullPresence res;

    for (const auto & elem : args)
    {
        res.has_nullable |= elem.type->isNullable();
        res.has_null_constant |= elem.type->onlyNull();
    }

    return res;
}

bool isDecimalOrNullableDecimal(const DataTypePtr & type)
{
    WhichDataType which(type);
    if (which.isDecimal())
        return true;
    if (!which.isNullable())
        return false;
    return isDecimal(assert_cast<const DataTypeNullable *>(type.get())->getNestedType());
}

bool isLowCardinalityType(const IDataType & type)
{
    return typeid_cast<const DataTypeLowCardinality *>(&type) != nullptr;
}

bool hasLowCardinalityTypes(const ColumnsWithTypeAndName & args)
{
    for (const auto & column : args)
    {
        /// recursiveRemoveLowCardinality returns the very same type object when nothing was removed.
        if (column.type && recursiveRemoveLowCardinality(column.type).get() != column.type.get())
            return true;
    }
    return false;
}

bool allArgumentColumnsAreConstant(const ColumnsWithTypeAndName & args)
{
    for (const auto & column : args)
    {
        if (!column.column || !isColumnConst(*column.column))
            return false;
    }
    return true;
}

bool plusMinusWithConstantsIsInjective(
    const ColumnWithTypeAndName & left, const ColumnWithTypeAndName & right, const DataTypePtr & return_type)
{
    /// Two varying operands are not injective (`x + y` maps many pairs to one sum), and with both
    /// fixed there is no varying argument to be injective in.
    const bool left_is_const = left.column && isColumnConst(*left.column);
    const bool right_is_const = right.column && isColumnConst(*right.column);
    if (left_is_const == right_is_const)
        return false;

    auto is_integer_type = [](const DataTypePtr & type)
    { return type && isInteger(*removeNullable(recursiveRemoveLowCardinality(type))); };

    if (!is_integer_type(left.type) || !is_integer_type(right.type) || !is_integer_type(return_type))
        return false;

    /// A NULL among the varying argument's values maps to NULL one-to-one, so only the fixed operand
    /// matters. Its `ColumnConst` nests a column of size 1, so the value is readable even when the
    /// constant itself was materialized with size 0, as query-plan constants are.
    const ColumnWithTypeAndName & constant = left_is_const ? left : right;
    return !constant.column->onlyNull();
}

bool convertLowCardinalityColumnsToFull(ColumnsWithTypeAndName & args)
{
    bool converted = false;
    for (auto & column : args)
    {
        auto column_without_low_cardinality = recursiveRemoveLowCardinality(column.column);
        auto type_without_low_cardinality = recursiveRemoveLowCardinality(column.type);

        converted |= type_without_low_cardinality.get() != column.type.get();

        column.column = std::move(column_without_low_cardinality);
        column.type = std::move(type_without_low_cardinality);
    }
    return converted;
}

/// Note that, for historical reasons, most of the functions use the first argument size to determine which is the
/// size of all the columns. When short circuit optimization was introduced, `input_rows_count` was also added for
/// all functions, but many have not been adjusted
void checkFunctionArgumentSizes(const ColumnsWithTypeAndName & arguments, size_t input_rows_count)
{
    for (size_t i = 0; i < arguments.size(); i++)
    {
        if (isColumnConst(*arguments[i].column))
            continue;

        size_t current_size = arguments[i].column->size();

        if (current_size != input_rows_count)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected the argument №{} ('{}' of type {}) to have {} rows, but it has {}",
                i + 1,
                arguments[i].name,
                arguments[i].type->getName(),
                input_rows_count,
                current_size);
    }
}

/// A cast to String trims FixedString padding. Copy these fields before casting the
/// enclosing nullable tuple so that Enum values under NULL still use the outer null map.
static ColumnWithTypeAndName preserveTuplePadding(const ColumnWithTypeAndName & argument, const DataTypePtr & target)
{
    const auto * from = typeid_cast<const DataTypeTuple *>(removeNullable(argument.type).get());
    const auto * to = typeid_cast<const DataTypeTuple *>(removeNullable(target).get());
    if (!from || !to || from->getElements().size() != to->getElements().size())
        return argument;

    auto types = from->getElements();
    const auto & targets = to->getElements();
    bool changed = false;
    for (size_t i = 0; i < types.size(); ++i)
    {
        if (isFixedString(types[i]) && isString(targets[i]))
        {
            types[i] = targets[i];
            changed = true;
        }
    }
    if (!changed)
        return argument;

    const auto column = recursiveRemoveSparse(argument.column);
    const auto * constant = typeid_cast<const ColumnConst *>(column.get());
    const auto & nullable = assert_cast<const ColumnNullable &>(constant ? constant->getDataColumn() : *column);
    auto fields = assert_cast<const ColumnTuple &>(nullable.getNestedColumn()).getColumnsCopy();
    for (size_t i = 0; i < types.size(); ++i)
    {
        if (types[i] == from->getElements()[i])
            continue;
        auto strings = ColumnString::create();
        strings->reserve(fields[i]->size());
        for (size_t row = 0; row < fields[i]->size(); ++row)
        {
            const auto bytes = fields[i]->getDataAt(row);
            strings->insertData(bytes.data(), bytes.size());
        }
        fields[i] = std::move(strings);
    }

    ColumnPtr result = ColumnNullable::create(ColumnTuple::create(fields), nullable.tryGetNullMapColumnPtr());
    if (constant)
        result = ColumnConst::create(result, column->size());
    auto type = from->hasExplicitNames() ? make_intrusive<DataTypeTuple>(types, from->getElementNames()) : make_intrusive<DataTypeTuple>(types);
    return {result, makeNullable(type), argument.name};
}

ColumnWithTypeAndName castNullableEnumToResultType(const ColumnWithTypeAndName & argument, const DataTypePtr & result_type)
{
    if (!argument.type->isNullable() || removeNullable(argument.type)->isDefaultInsertTrivial())
        return argument;

    /// Not computed earlier: `Nullable` cannot wrap a `SimpleAggregateFunction` result type.
    const auto target_type = makeNullableSafe(removeLowCardinality(result_type));
    if (!target_type->isNullable())
        return argument;

    return {castColumn(preserveTuplePadding(argument, target_type), target_type), target_type, argument.name};
}

static std::optional<UInt64> findValueAboveInt64(PaddedSpan<const UInt64> data)
{
    const auto max_value = findExtremeMax(data.data(), 0, data.size());
    if (max_value && *max_value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        return max_value;
    return {};
}

/// The values of an integer argument, looking through a constant, `LowCardinality` and `Nullable`,
/// and the null map of the `Nullable` (none if the column has no NULLs)
static const IColumn & getIntegerArgumentValues(const IColumn & column, std::optional<NullMapView> & null_map)
{
    const IColumn * values = &column;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(values))
        values = &column_const->getDataColumn();
    if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(values))
        values = column_low_cardinality->getDictionary().getNestedNotNullableColumn().get();
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(values))
    {
        null_map = column_nullable->tryGetNullMapData();
        values = &column_nullable->getNestedColumn();
    }
    return *values;
}

/// Includes the values under NULL
template <typename T>
static const ColumnVector<T> * getIntegerValues(const IColumn & column)
{
    std::optional<NullMapView> null_map;
    return typeid_cast<const ColumnVector<T> *>(&getIntegerArgumentValues(column, null_map));
}

/// The value of a row that is not NULL and lies outside the `Int64` range, to which `IColumn::getInt` narrows it.
template <typename T>
static std::optional<T> findValueOutsideInt64(PaddedSpan<const T> data, const std::optional<NullMapView> & null_map)
{
    if constexpr (std::is_same_v<T, UInt64>)
    {
        if (!null_map)
            return findValueAboveInt64(data);
    }

    for (size_t i = 0; i < data.size(); ++i)
    {
        if (null_map && (*null_map)[i])
            continue;
        if (data[i] > static_cast<T>(std::numeric_limits<Int64>::max()))
            return data[i];
        if constexpr (is_signed_v<T>)
        {
            if (data[i] < static_cast<T>(std::numeric_limits<Int64>::min()))
                return data[i];
        }
    }
    return {};
}

template <typename T>
static void checkValuesFitInt64(
    const IColumn & values, const std::optional<NullMapView> & null_map, std::string_view function_name, std::string_view argument_name)
{
    const auto * column = typeid_cast<const ColumnVector<T> *>(&values);
    if (!column)
        return;

    if (const auto value = findValueOutsideInt64<T>(column->getData(), null_map))
        throw Exception(
            ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
            "The {} argument of function {} is out of range for Int64: {}",
            argument_name,
            function_name,
            *value);
}

void checkIntegerArgumentFitsInt64(const IColumn & column, std::string_view function_name, std::string_view argument_name)
{
    /// A function that handles NULLs itself (`arraySlice`) gets a `Nullable` argument: the values under NULL are not inputs.
    std::optional<NullMapView> null_map;
    const IColumn & values = getIntegerArgumentValues(column, null_map);

    /// `IColumn::getInt` returns Int64: a UInt64 of 2^63 or more would be read as a negative number, and a wider
    /// integer, which `arraySlice` and `arrayResize` accept, would lose its upper bits
    checkValuesFitInt64<UInt64>(values, null_map, function_name, argument_name);
    checkValuesFitInt64<UInt128>(values, null_map, function_name, argument_name);
    checkValuesFitInt64<Int128>(values, null_map, function_name, argument_name);
    checkValuesFitInt64<UInt256>(values, null_map, function_name, argument_name);
    checkValuesFitInt64<Int256>(values, null_map, function_name, argument_name);
    checkValuesFitInt64<UInt512>(values, null_map, function_name, argument_name);
    checkValuesFitInt64<Int512>(values, null_map, function_name, argument_name);
}

static bool canHoldValueOutsideInt64(const DataTypePtr & type)
{
    const WhichDataType which(removeNullable(removeLowCardinality(type)));
    return which.isUInt64() || (which.isInteger() && !which.isNativeInteger());
}

template <typename T>
static bool isOutsideInt64(T value)
{
    return accurate::lessOp(value, std::numeric_limits<Int64>::min()) || accurate::greaterOp(value, std::numeric_limits<Int64>::max());
}

/// Empty if the values of `column` are not of type `T`.
template <typename T>
static std::optional<bool> holdsValueOutsideInt64(const IColumn & column)
{
    const auto * values = getIntegerValues<T>(column);
    if (!values)
        return {};
    if constexpr (std::is_same_v<T, UInt64>)
        return findValueAboveInt64(values->getData()).has_value();
    else
        return std::ranges::any_of(values->getData(), isOutsideInt64<T>);
}

template <typename... Ts>
static bool mayHoldValueOutsideInt64(const IColumn & column)
{
    std::optional<bool> holds;
    (void)((holds = holdsValueOutsideInt64<Ts>(column)).has_value() || ...);
    return holds.value_or(true);
}

bool integerArgumentMayHoldUnusedValuesOutsideInt64(const ColumnsWithTypeAndName & arguments)
{
    bool has_wide = false;
    bool has_nullable = false;
    bool has_low_cardinality_wide = false;
    for (const auto & argument : arguments)
    {
        if (canHoldValueOutsideInt64(argument.type))
        {
            /// The dictionary of a `LowCardinality` column may keep values that no row references, e.g. after a filter.
            has_low_cardinality_wide |= argument.type->lowCardinality();
            has_wide = true;
        }
        has_nullable |= isNullableOrLowCardinalityNullable(argument.type);
    }
    if (!has_low_cardinality_wide && !(has_wide && has_nullable))
        return false;

    for (const auto & argument : arguments)
    {
        if (!canHoldValueOutsideInt64(argument.type))
            continue;
        if (!argument.column
            || mayHoldValueOutsideInt64<UInt64, Int128, UInt128, Int256, UInt256, Int512, UInt512>(*argument.column))
            return true;
    }
    return false;
}

/// Empty if `column` is not a `ColumnVector<From>`.
template <typename To, typename From>
static ColumnPtr tryClampIntegerColumn(const ColumnPtr & column)
{
    const auto * column_from = typeid_cast<const ColumnVector<From> *>(column.get());
    if (!column_from)
        return nullptr;

    const auto & data = column_from->getData();
    if constexpr (std::is_same_v<To, Int64> && std::is_same_v<From, UInt64>)
    {
        if (!findValueAboveInt64(data))
            return column;
    }

    auto result = ColumnVector<To>::create(data.size());
    auto & result_data = result->getData();
    for (size_t i = 0; i < data.size(); ++i)
    {
        if (accurate::lessOp(data[i], std::numeric_limits<To>::min()))
            result_data[i] = std::numeric_limits<To>::min();
        else if (accurate::greaterOp(data[i], std::numeric_limits<To>::max()))
            result_data[i] = std::numeric_limits<To>::max();
        else
            result_data[i] = static_cast<To>(data[i]);
    }
    return result;
}

template <typename To, typename... Froms>
static ColumnPtr clampIntegerColumn(const ColumnPtr & column)
{
    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        const ColumnPtr & data = column_const->getDataColumnPtr();
        ColumnPtr clamped_data = clampIntegerColumn<To, Froms...>(data);
        return clamped_data == data ? column : ColumnConst::create(clamped_data, column_const->size());
    }

    ColumnPtr clamped;
    (void)((clamped = tryClampIntegerColumn<To, Froms>(column)) || ...);
    return clamped ? clamped : column;
}

ColumnPtr clampIntegerColumnToInt64(const ColumnPtr & column)
{
    return clampIntegerColumn<Int64, UInt64, Int128, UInt128, Int256, UInt256, Int512, UInt512>(column);
}

ColumnPtr clampUnsignedIntegerColumnToUInt64(const ColumnPtr & column)
{
    return clampIntegerColumn<UInt64, UInt128, UInt256, UInt512>(column);
}
}
