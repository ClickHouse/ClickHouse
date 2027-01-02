#pragma once

#include <DataTypes/IDataType.h>

#include <optional>

namespace DB
{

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

/** Returns true if `<`, `>`, `<=` or `>=` between `string_side` and `enum_side` can compare a `String` or a
  * `FixedString` in `string_side` with an `Enum` in `enum_side`, as a whole or in aligned elements of tuples.
  * Such a comparison converts the string to the `Enum` and compares the numbers, so it does not follow the
  * order of the strings. `Nullable` and `LowCardinality` are looked through. A `Dynamic` or a `Variant` in
  * `enum_side` counts as an `Enum`, and in `string_side` as a string, also in a tuple, because it can hold one.
  *
  * Examples:
  * `String` and `Enum8('b' = 1, 'a' = 2)` returns true.
  * `Enum8('b' = 1, 'a' = 2)` and `String` returns false.
  * `Tuple(Nullable(String), UInt8)` and `Tuple(Enum8('b' = 1, 'a' = 2), UInt8)` returns true.
  * `Tuple(String)` and `Tuple(Dynamic)` returns true.
  * `Tuple(Tuple(String))` and `Tuple(Dynamic)` returns true.
  * `Tuple(Dynamic)` and `Tuple(Enum8('b' = 1, 'a' = 2))` returns true.
  * `String` and `Tuple(Enum8('b' = 1, 'a' = 2))` returns false.
  */
bool comparesStringWithEnum(const DataTypePtr & string_side, const DataTypePtr & enum_side);

/** Returns true if a comparison of `left` with `right` can meet an `Enum` on one side and a `String` or
  * a `FixedString` on the other, as a whole or in aligned elements of arrays, maps and tuples. Such a pair
  * does not compare in the order of two `Enum`s or of two strings: a scalar pair compares by the `Enum` value,
  * an array pair by the name. `Nullable` and `LowCardinality` are looked through. A `Dynamic` or a `Variant`
  * counts as both, because it can hold either.
  *
  * Examples:
  * `Enum8('b' = 1, 'a' = 2)` and `String` returns true.
  * `Array(String)` and `Array(Enum8('b' = 1, 'a' = 2))` returns true.
  * `Map(String, Enum8('b' = 1, 'a' = 2))` and `Map(String, String)` returns true.
  * `Tuple(String, UInt8)` and `Tuple(String, Enum8('b' = 1, 'a' = 2))` returns false.
  * `Dynamic` and `Array(String)` returns true.
  */
bool mixesEnumAndString(const DataTypePtr & left, const DataTypePtr & right);

/** Returns true if `mixesEnumAndString` holds for the elements of aligned arrays or maps of `left` and `right`,
  * also in aligned elements of tuples. Such a pair compares by the name of the `Enum`.
  *
  * Examples:
  * `Array(Enum8('b' = 1, 'a' = 2))` and `Array(String)` returns true.
  * `Tuple(Array(String))` and `Tuple(Array(Enum8('b' = 1, 'a' = 2)))` returns true.
  * `Enum8('b' = 1, 'a' = 2)` and `String` returns false.
  * `Tuple(Enum8('b' = 1, 'a' = 2))` and `Tuple(String)` returns false.
  */
bool mixesEnumAndStringInArray(const DataTypePtr & left, const DataTypePtr & right);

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
