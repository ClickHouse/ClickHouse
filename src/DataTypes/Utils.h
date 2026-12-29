#pragma once

#include <DataTypes/IDataType.h>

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

/// Whether a conversion from `from` to `to` can be skipped: `from.equals(to)`, which compares only the representation
/// that `Bool` shares with `UInt8`, and not `convertsToBool(from, to)`.
bool isIdentityConversion(const IDataType & from, const IDataType & to);

/// The same for headers: `blocksHaveEqualStructure(from, to)` and an identity conversion at every position.
bool isIdentityConversion(const Block & from, const Block & to);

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
  * In all other cases, e.g. for `JSON` or an aggregate function state, the result is false.
  *
  * The type is not a part of the value: e.g. `DateTime` with other time zones or `Bool` and `UInt8` can have the same value,
  * and the caller checks the types if a function depends on them, e.g. with `isSameTypeWithTimeZones`.
  *
  * A false result for the same value is allowed, mostly for values of other types, and must not give wrong results: the caller
  * only loses a match, e.g. the index analysis does not use the key. A true result for other values gives wrong results.
  */
bool isSameValue(const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m);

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
