#pragma once

#include <DataTypes/IDataType.h>

#include <optional>

namespace DB
{

class Block;

/** Returns true if from_type can be safely cast to to_type.
  *
  * "Safely" means every value of from_type is representable in to_type, including NULL: a target that
  * cannot hold a NULL is not a safe destination for a source that can produce one.
  *
  * Examples:
  * From type UInt8 to type UInt16 returns true.
  * From type UInt16 to type UInt8 returns false.
  * From type String to type LowCardinality(String) returns true.
  * From type LowCardinality(String) to type String returns true.
  * From type String to type UInt8 returns false.
  * From type Decimal(38, 0) to type Decimal(38, 30) returns false: 10^9 does not fit at scale 30.
  */
bool canBeSafelyCast(const DataTypePtr & from_type, const DataTypePtr & to_type);

/** Returns true if converting a column from `from` to `to` keeps the order of its values AND maps distinct
  * values to distinct ones. A stream sorted by the `from` column is still sorted after the conversion, and
  * so are the runs of equal values that DISTINCT and LIMIT BY over a sorted stream rely on.
  *
  * Injectivity is required because the `Array` branch composes the check elementwise, and a collapsing
  * element conversion would reorder arrays. Unrecognised pairs are refused: a false "safe" gives wrong
  * results, a false "unsafe" costs a pushdown.
  *
  * Examples:
  * From type Int32 to type Int64 returns true.
  * From type UInt64 to type Int64 returns false (equal width, the sign bit flips the order).
  * From type String to type Int8 returns false ('10' sorts before '2' as a string and after it as a number).
  * From type Int64 to type Nullable(Int64) returns true.
  * From type LowCardinality(Int32) to type Int64 returns true.
  * From type Float32 to type Float64 returns true.
  * From type Decimal(9, 2) to type Decimal(18, 4) returns true; to type Decimal(18, 1) returns false (it rounds).
  * From type FixedString(3) to type String returns true.
  */
bool conversionPreservesOrder(const IDataType & from, const IDataType & to);

/// Whether `to` has `Bool` (or `SimpleAggregateFunction(f, Bool)` with `f` returning `Bool`) where `from` has another type, so
/// that the conversion maps nonzero to 1. This holds at any nesting level (`Array(UInt8)` to `Array(Bool)`) except inside a
/// `JSON` typed path, a `Variant` alternative or an `AggregateFunction` state.
bool convertsToBool(const IDataType & from, const IDataType & to);

/// `type` with `UInt8` in place of every `Bool` that `convertsToBool` counts.
DataTypePtr replaceBoolWithUInt8(const DataTypePtr & type);

/// Whether a conversion from `from` to `to` can be skipped: `from.equals(to)`, which compares only the representation
/// that `Bool` shares with `UInt8`, and not `convertsToBool(from, to)`.
bool isIdentityConversion(const IDataType & from, const IDataType & to);

/// The same for headers: `blocksHaveEqualStructure(from, to)` and an identity conversion at every position.
bool isIdentityConversion(const Block & from, const Block & to);

/** Returns the number type of the column that stores values of `type`,
  * or nullptr if that column is not a column of integers or floats.
  *
  * Examples:
  * For type Int32 returns Int32.
  * For type Date returns UInt16.
  * For type Date32 returns Int32.
  * For type DateTime returns UInt32.
  * For type Enum8 returns Int8.
  * For type DateTime64(3) returns nullptr (it is stored as a decimal).
  * For type Decimal(9, 2) returns nullptr.
  * For type String returns nullptr.
  */
DataTypePtr tryGetNumberTypeOfColumn(const IDataType & type);

/** Returns true if row `n` of `lhs` (of type `lhs_type`) and row `m` of `rhs` (of type `rhs_type`) are the same value.
  *
  * Unlike `Field::operator==` and `IColumn::compareAt`, it is exact: a function of the same value gives the same result.
  * - `Const`, `Sparse`, `LowCardinality` and `Nullable` do not change a value. A NULL is the same value only as another NULL.
  * - The integers of all types are compared by their values: `toUInt8(1)` and `toInt32(1)` are the same value.
  * - The floating point values are compared by their bits: `0.` and `-0.` are other values, and so are NaNs with other
  *   payloads. Values of other floating point types are the same if the conversion to `Float64` gives the same bits.
  * - `Array`, `Tuple` and `Map` are compared by their elements. `Variant` needs the same type, and `Dynamic` needs the same
  *   types of the values (`isSameTypeWithTimeZones`): `CAST(toDateTime(0), 'Dynamic')` and `CAST(toUInt32(0), 'Dynamic')` are
  *   other values, and so are `CAST(toDateTime(0), 'Dynamic')` with other values of `session_timezone`.
  * - The other types without floating point values (strings, dates, decimals, enums, ...) need equal types (`IDataType::equals`)
  *   and are compared with `compareAt`.
  * - `JSON` needs the same type (`isSameTypeWithTimeZones`) and is compared by its paths, which can be stored in other ways: the
  *   typed paths by their types, the other paths by their values and the types of their values, like `Dynamic`. A NULL is the
  *   same as no path.
  * - A value in the shared variant of `Dynamic` or in the shared data of `JSON` is decoded from its binary form. The binary form has
  *   no time zone of a `DateTime` type without an explicit time zone, so the result is false if such a type is in a decoded value:
  *   e.g. for `CAST(toDateTime(0), 'Dynamic(max_types=0)')`. Other values of such types are still known to be other values.
  * - `QBit` needs equal types and is compared with `compareAt`, which compares the bits of its floating point values.
  * - An aggregate function state needs the same type (`isSameTypeWithTimeZones`) and the same serialized state. The same state
  *   can be serialized in other ways, e.g. a hash table in another order, so the result is false for other serialized states.
  * In all other cases, e.g. for `Set` or `Function`, the result is false.
  *
  * The type is not a part of the value: e.g. `DateTime` with other time zones or `Bool` and `UInt8` can have the same value,
  * and the caller checks the types if a function depends on them, e.g. with `isSameTypeWithTimeZones`.
  *
  * A false result for the same value is allowed, mostly for values of other types, and must not give wrong results: the caller
  * only loses a match, e.g. the index analysis does not use the key. A true result for other values gives wrong results.
  */
bool isSameValue(const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m);

/** Like `isSameValue`, but empty if it is not known whether the values are the same, e.g. for `Set` or `Function`, for a
  * decoded value with a `DateTime` type without an explicit time zone that is not known to be another value, or for other
  * serialized aggregate function states.
  * False only if the values are known to be other values, e.g. `0.` and `-0.`,
  * or the values of other types in `Dynamic`. The result does not depend on how the columns store the values, e.g. on the other
  * variants of `Dynamic`. A caller for which a false result is an error, e.g. the analyzer when it finds the `GROUP BY` keys,
  * can decide by `compareAt` when the result is empty.
  */
std::optional<bool> tryIsSameValue(const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m);

/** Whether `lhs` and `rhs` are the same type (`isSameType`) with the same time zones of their `DateTime` and `DateTime64` types
  * without an explicit time zone. The name of such a type does not tell its time zone, which comes from `session_timezone` or
  * the server when the type is created, but functions such as `toString` write the values in it. Compare the types of constants
  * with it: a constant of the key and a constant of the query can be created with other time zones.
  */
bool isSameTypeWithTimeZones(const IDataType & lhs, const IDataType & rhs);

/// Whether the `DateTime` and `DateTime64` types without an explicit time zone in `lhs` and in `rhs` have the same time zones,
/// in the order of the type trees. Unlike `isSameTypeWithTimeZones`, the types can differ otherwise, e.g. in `Nullable` and
/// `LowCardinality`, which do not change the order of the `DateTime` types in the tree.
bool haveSameImplicitTimeZones(const IDataType & lhs, const IDataType & rhs);

/// Whether `type` has a `DateTime` or `DateTime64` type without an explicit time zone that is not in `time_zone`.
bool hasImplicitTimeZoneOtherThan(const IDataType & type, std::string_view time_zone);

}
