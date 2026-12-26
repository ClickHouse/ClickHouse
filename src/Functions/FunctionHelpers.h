#pragma once

#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/demangle.h>
#include <DataTypes/IDataType.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Core/ColumnsWithTypeAndName.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class IFunction;

/// Methods, that helps dispatching over real column types.

template <typename Type>
const Type * checkAndGetDataType(const IDataType * data_type)
{
    return typeid_cast<const Type *>(data_type);
}

/// Throws on mismatch.
template <typename Type>
const Type & checkAndGetDataType(const IDataType & data_type)
{
    return typeid_cast<const Type &>(data_type);
}

template <typename... Types>
bool checkDataTypes(const IDataType * data_type)
{
    return (... || typeid_cast<const Types *>(data_type));
}

template <typename Type>
const ColumnConst * checkAndGetColumnConst(const IColumn * column)
{
    if (!column)
        return {};

    const ColumnConst * res = checkAndGetColumn<ColumnConst>(column);
    if (!res)
        return {};

    if (!checkColumn<Type>(&res->getDataColumn()))
        return {};

    return res;
}

template <typename Type>
const ColumnConst & checkAndGetColumnConst(const IColumn & column)
{
    const ColumnConst & res = checkAndGetColumn<ColumnConst>(column);

    const auto & data_column = res.getDataColumn();
    if (!checkColumn<Type>(&data_column))
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected const column type: expected {}, got {}", demangle(typeid(Type).name()), demangle(typeid(data_column).name()));

    return res;
}

template <typename Type>
const Type * checkAndGetColumnConstData(const IColumn * column)
{
    const ColumnConst * res = checkAndGetColumnConst<Type>(column);

    if (!res)
        return {};

    return static_cast<const Type *>(&res->getDataColumn());
}

template <typename Type>
bool checkColumnConst(const IColumn * column)
{
    return checkAndGetColumnConst<Type>(column);
}

/// Returns non-nullptr if column is ColumnConst with ColumnString or ColumnFixedString inside.
const ColumnConst * checkAndGetColumnConstStringOrFixedString(const IColumn * column);


/// Transform anything to Field.
template <typename T>
Field toField(const T & x)
{
    return Field(NearestFieldType<T>(x));
}

template <is_decimal T>
Field toField(const T & x, UInt32 scale)
{
    return Field(NearestFieldType<T>(x, scale));
}


Columns convertConstTupleToConstantElements(const ColumnConst & column);

/// Returns nested column with corrected type if nullable
ColumnWithTypeAndName columnGetNested(const ColumnWithTypeAndName & col);

/// Returns the copy of a given columns in which each column is replaced with its respective nested
/// column if it is nullable.
ColumnsWithTypeAndName createBlockWithNestedColumns(const ColumnsWithTypeAndName & columns);

/// The column validator of a constant argument, for `FunctionArgumentDescriptor`. It wraps `isColumnConst` so that the address
/// of `isColumnConst` is not taken: with Clang CFI, a function whose address is taken is not inlined into other modules.
[[nodiscard]] inline bool isConstArgumentColumn(const IColumn & column)
{
    return isColumnConst(column);
}

/// Expected arguments for a function. Can be used in conjunction with validateFunctionArguments() to check that the user-provided
/// arguments match the expected arguments.
struct FunctionArgumentDescriptor
{
    /// The argument name, e.g. "longitude".
    /// Should not be empty.
    std::string_view name;

    /// A function which validates the argument data type.
    /// May be nullptr.
    using TypeValidator = bool (*)(const IDataType &);
    TypeValidator type_validator;

    /// A function which validates the argument column.
    /// May be nullptr.
    using ColumnValidator = bool (*)(const IColumn &);
    ColumnValidator column_validator;

    /// The expected argument type, e.g. "const String" or "UInt64".
    /// Should not be empty.
    std::string_view type_name;

    /// Validate argument type and column.
    [[nodiscard]] int isValid(const DataTypePtr & data_type, const ColumnPtr & column) const;
};

using FunctionArgumentDescriptors = VectorWithMemoryTracking<FunctionArgumentDescriptor>;

/// Validates that the user-provided arguments match the expected arguments.
///
/// Checks that
/// - the number of provided arguments matches the number of mandatory/optional arguments,
/// - all mandatory arguments are present and have the right type,
/// - optional arguments - if present - have the right type.
///
/// With multiple optional arguments, e.g. f([a, b, c]), provided arguments must match left-to-right. E.g. these calls are considered valid:
///     f(a)
///     f(a, b)
///     f(a, b, c)
/// but these are NOT:
///     f(a, c)
///     f(b, c)
void validateFunctionArguments(const IFunction & func, const ColumnsWithTypeAndName & arguments,
                               const FunctionArgumentDescriptors & mandatory_args,
                               const FunctionArgumentDescriptors & optional_args = {});

void validateFunctionArguments(const String & function_name, const ColumnsWithTypeAndName & arguments,
                               const FunctionArgumentDescriptors & mandatory_args,
                               const FunctionArgumentDescriptors & optional_args = {});

/// Validates that the user-provided arguments match the expected arguments and the variadic argument at the end of the argument list.
///
/// Checks that
/// - the number of provided arguments is at least the number of mandatory arguments,
/// - all mandatory arguments are present and have the right type,
/// - all arguments provided in excess of the mandatory arguments match the variadic argument type.
///
/// With multiple variadic arguments, e.g. f(a, b, ...[c]), provided arguments must match left-to-right. E.g. these calls are considered valid:
///     f(a, b)
///     f(a, b, c)
///     f(a, b, c, c)
/// but these are NOT:
///     f(a)
///     f(a, b, b)
///     f(a, c)
void validateFunctionArgumentsWithVariadics(const IFunction & func, const ColumnsWithTypeAndName & arguments,
                                            const FunctionArgumentDescriptors & mandatory_args,
                                            const FunctionArgumentDescriptor & variadic_args);

/// Validates that the number of provided arguments is within expected range.
void validateNumberOfFunctionArguments(const IFunction & func, const ColumnsWithTypeAndName & arguments,
                                       size_t expected_min_args,
                                       size_t expected_max_args);

/// Checks if a list of array columns have equal offsets. Return a pair of nested columns and offsets if true, otherwise throw.
std::pair<VectorWithMemoryTracking<const IColumn *>, const ColumnArray::Offset *>
checkAndGetNestedArrayOffset(const IColumn ** columns, size_t num_arguments);

/// Return ColumnNullable of src, with null map as OR-ed null maps of args columns.
/// Or ColumnConst(ColumnNullable) if the result is always NULL or if the result is constant and always not NULL.
ColumnPtr
wrapInNullable(const ColumnPtr & src, const ColumnsWithTypeAndName & args, const DataTypePtr & result_type, size_t input_rows_count);

/** Return ColumnNullable of src, with input null map
  * Or ColumnConst(ColumnNullable) if the result is always NULL or if the result is constant and always not NULL.
  * If null_map is nullptr, it's as if it's all 0.
  */
ColumnPtr wrapInNullable(const ColumnPtr & src, ColumnPtr null_map);

struct NullPresence
{
    bool has_nullable = false; /// Nullable(T)
    bool has_null_constant = false; /// Nullable(Nothing)
};

NullPresence getNullPresense(const ColumnsWithTypeAndName & args);

struct FunctionResultSetting;

/// For `resultDependsOnSetting` of a conversion from `from` to `to`: whether `setting` can change the converted value.
bool conversionResultDependsOnSetting(
    const FunctionResultSetting & setting, const DataTypePtr & from, const DataTypePtr & to, bool creates_result_type = true);

/// For `resultDependsOnSetting` of a comparison: text compared with text is not parsed, other sides convert to each other.
bool comparisonResultDependsOnSetting(const FunctionResultSetting & setting, const DataTypePtr & left, const DataTypePtr & right);

/// `comparisonResultDependsOnSetting` with the arguments of the call; only the constant ones have a column.
bool comparisonResultDependsOnSettingOfConstants(const FunctionResultSetting & setting, const ColumnsWithTypeAndName & arguments);

/// For `resultDependsOnSetting` of arithmetic, `least` and `greatest`: each setting applies only to the types it changes.
bool arithmeticResultDependsOnSetting(const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type);

/// For `resultDependsOnSetting` of a function returning `result_type`, a common type of `types`, e.g. `if` or `array`.
bool commonTypeResultDependsOnSetting(const FunctionResultSetting & setting, const DataTypes & types, const DataTypePtr & result_type);

/// For `resultDependsOnSetting` of a function of times: a `Date` has no time zone and is the midnight of the session.
bool dateResultDependsOnSetting(const FunctionResultSetting & setting, const DataTypes & arguments);

/// For `resultDependsOnSetting` of a function writing its arguments as text with the default format settings, e.g. `concat`.
bool defaultTextResultDependsOnSetting(const FunctionResultSetting & setting, const DataTypes & arguments);

/// Whether values of `type` are written and parsed as a `Bool`, also e.g. of `SimpleAggregateFunction(any, Bool)`.
bool isWrittenAsBool(const IDataType & type);

/// A time without an explicit time zone takes the time zone of the session.
bool hasImplicitTimeZone(const IDataType & type);

/// A `Dynamic`, `Variant` or `JSON` value can hold a value of any type at runtime.
bool mayHoldAnyType(const IDataType & type);

bool isDecimalOrNullableDecimal(const DataTypePtr & type);
bool isLowCardinalityType(const IDataType & type);
/// Returns true if any of the argument types is or contains LowCardinality
/// (e.g. LowCardinality(UInt8), Array(LowCardinality(String)) or Map(LowCardinality(String), String)).
bool hasLowCardinalityTypes(const ColumnsWithTypeAndName & args);
/// Returns true if all of the arguments have constant columns.
bool allArgumentColumnsAreConstant(const ColumnsWithTypeAndName & args);
/// Whether `plus`/`minus` is injective in its varying argument, given the other one fixed. Only
/// integer arithmetic qualifies: integer wrap-around is a bijection, while every other operand class
/// collapses distinct arguments somewhere - an `Interval` at end-of-month days and DST transitions, a
/// float or `Decimal` by rounding or rescaling, a narrower date constant, a NULL constant.
bool plusMinusWithConstantsIsInjective(
    const ColumnWithTypeAndName & left, const ColumnWithTypeAndName & right, const DataTypePtr & return_type);
bool convertLowCardinalityColumnsToFull(ColumnsWithTypeAndName & args);

void checkFunctionArgumentSizes(const ColumnsWithTypeAndName & arguments, size_t input_rows_count);

/// Casts a `Nullable(Enum)` column, or a `Nullable` column of a `Tuple`/`Object` containing an `Enum`, to the
/// `Nullable` form of `result_type`. A cast of its nested column instead would also convert the values under
/// `NULL`, which can be invalid, e.g. `0` for an `Enum` without such an element.
ColumnWithTypeAndName castNullableEnumToResultType(const ColumnWithTypeAndName & argument, const DataTypePtr & result_type);

/// Throws VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE if an integer argument holds a value outside the Int64 range, which
/// `IColumn::getInt` would narrow: a UInt64 of 2^63 or more would be read as negative, a wider integer would lose its
/// upper bits. Accepts a constant, an ordinary or a `Nullable` column (whose NULL rows it ignores).
void checkIntegerArgumentFitsInt64(const IColumn & column, std::string_view function_name, std::string_view argument_name);

/// Whether a UInt64 argument may hold values that are not the input of any row with a computed result, which
/// `checkIntegerArgumentFitsInt64` must not reject: the value of a row whose result is NULL, because some argument
/// (the same or another one) is Nullable, or a dictionary entry of a `LowCardinality` argument that no row references.
/// Only a value outside the Int64 range counts, so an argument that holds none, even behind a NULL, keeps the regular path.
/// A wider integer argument counts too: `clampIntegerColumnToInt64` turns such a value into a bound that a range check rejects.
/// A function returns the negation from `canBeExecutedOnDefaultArguments`, so that the framework drops such values.
bool integerArgumentMayHoldUnusedValuesOutsideInt64(const ColumnsWithTypeAndName & arguments);

/// Returns an integer argument column (or a constant of one) that `IColumn::getInt` reads without wrapping around: a
/// wider integer column, or a UInt64 column with a value of 2^63 or more, becomes an Int64 column, each value outside
/// the Int64 range replaced by the nearest bound. Any other column is returned as is.
ColumnPtr clampIntegerColumnToInt64(const ColumnPtr & column);

/// The same for `IColumn::getUInt`: an unsigned integer column wider than UInt64 becomes a UInt64 column, each value
/// above the UInt64 maximum replaced by it.
ColumnPtr clampUnsignedIntegerColumnToUInt64(const ColumnPtr & column);
}
