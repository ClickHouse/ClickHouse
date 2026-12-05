#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/Field.h>
#include <DataTypes/IDataType_fwd.h>
#include <Formats/FormatSettings.h>

#include <string_view>


namespace DB
{

class IDataType;

/** Used to interpret expressions in a set in IN,
  *  and also in the query of the form INSERT ... VALUES ...
  *
  * To work correctly with expressions of the form `1.0 IN (1)` or, for example, `1 IN (1, 2.0, 2.5, -1)` work the same way as `1 IN (1, 2)`.
  * Checks for the compatibility of types, checks values fall in the range of valid values of the type, makes type conversion.
  * If the value does not fall into the range - returns Null.
  *
  * When `strict` is false (default), Bool conversion clamps any non-zero integer to 1, and Decimal
  * conversions may silently round/truncate:
  *   convertFieldToType(Field(255), Bool)                 -> Field(true)   i.e. 1
  *   convertFieldToType(Field(256), Bool)                 -> Field(true)   i.e. 1
  *   convertFieldToType(Field(1),   Bool)                 -> Field(true)   i.e. 1
  *   convertFieldToType(Decimal64("33.33"), Decimal64(1)) -> Decimal64("33.3")  (truncated)
  *   convertFieldToType(DateTime64("12:00:00.5"), DateTime)  -> DateTime("12:00:00")  (truncated)
  *
  * Conversion to a floating-point type, however, stays exact by default: a value that is not exactly
  * representable in the target type returns Null, e.g. convertFieldToType(Field(0.1), Float32) -> Null.
  * This is what optimizer/pruning callers (`KeyCondition`, sharding-key rewrite, ...) rely on: rounding
  * the constant and then treating it as an exact comparison bound could prune a mark or a shard that
  * actually contains a matching row.
  *
  * `convert_inexact_floats` opts into lossy floating-point conversion: a value that is not exactly
  * representable is converted to the nearest representable value, like CAST. It is meant for paths that
  * materialize a value rather than build a comparison bound (the `values`/`VALUES` table function, the
  * `INSERT` VALUES section, `WITH FILL`, window frame offsets, ...). These callers pass
  * `convert_inexact_floats = true` explicitly (through `convertFieldToTypeOrThrow`, or directly for the
  * `INSERT` VALUES expression fallback in `ValuesBlockInputFormat`), while callers that resolve an exact
  * target - notably `ALTER ... PARTITION` resolution in `MergeTreeData::getPartitionIDFromQuery` - keep
  * the exact default, so a destructive statement never silently rounds an unrepresentable numeric literal
  * (a quoted string literal such as `'0.1'` is still parsed into the target type by string deserialization
  * first, which rounds - a pre-existing behavior shared with string-to-float value comparisons like
  * `WHERE f = '0.1'`, unchanged by this contract):
  *   convertFieldToType(Field(0.1), Float32, .., false, true) -> Field(0.1f)  (nearest Float32, not exactly 0.1)
  *   convertFieldToType(Field(0.5), Float32, .., false, true) -> Field(0.5f)  (exactly representable)
  *
  * When `strict` is true, conversions that lose precision return Null instead (`convert_inexact_floats`
  * is ignored - strict never rounds):
  *   - Bool: only 0 and 1 are representable; other values produce Null:
  *       convertFieldToType(Field(255), Bool, .., true) -> Field(Null)
  *       convertFieldToType(Field(256), Bool, .., true) -> Field(Null)
  *       convertFieldToType(Field(1),   Bool, .., true) -> Field(true)  i.e. 1
  *   - Float -> Float (narrowing): rejects values not exactly representable in the target type:
  *       convertFieldToType(Field(0.1), Float32, .., true) -> Field(Null)
  *       convertFieldToType(Field(0.5), Float32, .., true) -> Field(0.5f)
  *   - Decimal -> Decimal: rejects any lossy conversion by requiring exact equality after conversion.
  *   - Float64 -> Decimal: converts the Decimal back to Float64 and compares with the original.
  *   - Float64 -> DateTime64 / Time64: the same read-back rule against the ticks at the target scale, so
  *     `toDateTime64('1970-01-01 00:00:01.2', 1, 'UTC') IN (1.25)` is 0 while `IN (1.5)` at scale 1 is 1.
  *
  * Out-of-range values are always rejected (return Null) regardless of `strict`/`convert_inexact_floats`,
  * e.g. convertFieldToType(Field(1e300), Float32, .., false, true) -> Field(Null) (no silent overflow to inf).
  * The one exception is a numeric constant outside the calendar / clock window of `DateTime64` / `Time64`
  * under `convert_inexact_floats`: such a caller stores the value rather than comparing against it, so it
  * gets what `CAST` gives for the same constant under `format_settings.date_time_overflow_behavior` -
  * an exception for `throw`, the nearest representable tick for `saturate` and the default `ignore`.
  *
  * The strictness checks apply recursively inside composite types (Tuple, Array, Map), so e.g. a
  * Tuple(Decimal64(2)) element inside an Array is also checked for precision loss, and a Float32 element
  * is rounded only when `convert_inexact_floats` is set.
  *
  * This makes the IN operator use exact value semantics:
  *   CAST(1, 'Bool') IN (1)   -> 1  (1 is representable as Bool, matches true)
  *   CAST(1, 'Bool') IN (255) -> 0  (255 is not representable, excluded from set)
  *   CAST(1, 'Bool') IN (256) -> 0  (256 is not representable, excluded from set)
  *   toFloat32(0.1) IN (0.1)  -> 0  (0.1 is not representable as Float32, just like toFloat32(0.1) = 0.1)
  *   toFloat32(0.5) IN (0.5)  -> 1  (0.5 is representable as Float32)
  *   CAST('33.3', 'Decimal64(1)') IN (CAST('33.33', 'Decimal64(2)'))           -> 0
  *   CAST('33.3', 'Decimal64(1)') IN (33.33)                                   -> 0
  *   (CAST('33.3', 'Decimal64(1)'), 1) IN ((CAST('33.33', 'Decimal64(2)'), 1)) -> 0
  */
Field convertFieldToType(
    const Field & from_value,
    const IDataType & to_type,
    const IDataType * from_type_hint = nullptr,
    const FormatSettings & format_settings = {},
    bool strict = false,
    bool convert_inexact_floats = false);

/// Whether the type is, or contains in Array, Tuple, Map, Nullable or LowCardinality, a FixedString(N, 'representation').
/// A String value converted to such a type is parsed as the text representation, and a FixedString value keeps its bytes,
/// so the type of a value that already holds bytes must be passed as `from_type_hint`.
bool hasFixedStringWithTextRepresentation(const IDataType & type);

/// The type with every `FixedString(N, 'representation')` of it, also nested in `Nullable`, `LowCardinality`, `Array`, `Tuple` and `Map`, replaced by the
/// `FixedString(N)`. The columns of the two types are the same: a binary format that reads the bytes of a value as a `String` casts them to this type,
/// and uses the result as a column of the original type, so that the bytes are not parsed as a text representation.
DataTypePtr removeFixedStringTextRepresentation(const DataTypePtr & type);

/// Whether `type` holds a `Dynamic` or a `Variant`, also in the elements of an `Array`, a `Tuple`, a `Map`, a `Nullable` or a `LowCardinality`.
bool hasDynamicOrVariant(const IDataType & type);

/// The type of the value in `row` of `column_or_const`, where a `Dynamic` or a `Variant` is replaced by its active alternative, also as an element
/// of a `Tuple`. It is the type to give as the type of a `Field` that was read from the column. The elements of an `Array` or a `Map` stay as they are.
DataTypePtr getActiveValueType(const IColumn & column_or_const, size_t row, const DataTypePtr & type);

/// Whether a value of `column_or_const` is, or has in an element, a `FixedString(N, 'representation')`. The type of a `Dynamic` or a `Variant`
/// does not tell the type of its value, so the active alternative of each value is looked at, also in the elements of an `Array`, a `Tuple` or a `Map`.
/// A `Field` has no type, so such a value must be given as its text where it is read from a `Field` again.
bool columnHoldsRepresentedFixedString(const IColumn & column_or_const, const DataTypePtr & type);

/// Whether a `String` faces a `FixedString(N, 'representation')`, also nested in the elements of an `Array`, a `Tuple` or a `Map`.
/// The `String` is then parsed as a text representation, which throws on an empty string, so a function that does so must not run on the
/// default value of a NULL row or of the dictionary of a `LowCardinality`.
bool isStringFacingTextRepresentation(const DataTypePtr & left_type, const DataTypePtr & right_type);

/// Whether two of the arguments, as `DataTypesWithConstInfo` or `ColumnsWithTypeAndName`, are such a pair. A function that casts its arguments to a
/// common type parses the `String` of such a pair, so it can throw, and it must not run on the default values of its arguments.
template <typename Arguments>
bool hasPairStringFacingTextRepresentation(const Arguments & arguments)
{
    for (size_t i = 0; i < arguments.size(); ++i)
        for (size_t j = i + 1; j < arguments.size(); ++j)
            if (isStringFacingTextRepresentation(arguments[i].type, arguments[j].type))
                return true;
    return false;
}

/// Whether a value of `value_type` that is a `FixedString(N, 'representation')` faces a `String` of `string_type`, also nested in the elements of
/// an `Array`, a `Tuple` or a `Map`. Converting the value to the `String` gives one spelling of its bytes, so the result is not a bound of the `String`.
/// A `Dynamic` or a `Variant` is not looked into: see `mayRepresentedFixedStringFaceString`.
bool representedFixedStringFacesString(const DataTypePtr & value_type, const DataTypePtr & string_type);

/// The same for the rows of `values` of the type `value_type`. The type of a `Dynamic` or a `Variant` does not tell the type of its value, so the
/// active alternative of each row is looked at, also as an element of a `Tuple`. A value that is not known, such as an `Array` of `Dynamic`, can be one.
bool mayRepresentedFixedStringFaceString(const IColumn & values, const DataTypePtr & value_type, const DataTypePtr & string_type);

/// The type that a value of `lhs_type` is parsed to when it is compared with a value of `member_type`: a `String` that faces a
/// `FixedString(N, 'representation')`, also nested in an `Array`, a `Tuple` or a `Map`, is replaced by this `FixedString`, so that the values
/// are matched by their bytes and not by the canonical text of the bytes (`'ABCD'` and `'abcd'` in Hex). Returns `lhs_type` if there is none.
/// Throws if two `FixedString` types are not comparable.
DataTypePtr adaptStringToRepresentedFixedString(const DataTypePtr & lhs_type, const DataTypePtr & member_type);


/// Same as convertFieldToType but returns empty Field in case of an exception.
Field tryConvertFieldToType(const Field & from_value, const IDataType & to_type, const IDataType * from_type_hint = nullptr, const FormatSettings & format_settings = {}, bool strict = false, bool convert_inexact_floats = false);

/// Does the same, but throws ARGUMENT_OUT_OF_BOUND if value does not fall into the range.
/// `convert_inexact_floats` is off by default so that callers resolving an exact target (e.g.
/// `ALTER ... PARTITION` resolution) reject float literals that are not exactly representable instead
/// of silently rounding them. Value-materialization callers (the `values`/`VALUES` table function,
/// `WITH FILL`, window frame offsets, ...) pass it as true to convert to the nearest representable
/// floating-point value like CAST.
Field convertFieldToTypeOrThrow(const Field & from_value, const IDataType & to_type, const IDataType * from_type_hint = nullptr, const FormatSettings & format_settings = {}, bool convert_inexact_floats = false);

/// For a constant that becomes an exact bound or key: strict, and the result has to convert back to the
/// original value, because `strict` still truncates a `DateTime` to a `Date` and a `DateTime64` to a lower
/// scale. A string constant is parsed at the target's resolution and native numbers convert exactly, so
/// those skip the round trip. Returns Null when the value is not representable.
Field tryConvertFieldToTypeExact(const Field & from_value, const IDataType & to_type, const IDataType * from_type);

/// For a string `src` that `convertFieldToType` rejects because an integer element does not fit an `Array`, `Tuple`
/// or `Map` type: converts it with the integer elements widened to 256 bits and replaces `type` with the wider type.
/// Returns Null otherwise, and when the integers fit neither `Int256` nor `UInt256` elements.
Field convertFieldToTypeWithWiderIntegers(const Field & src, DataTypePtr & type, const IDataType * from_type_hint, const FormatSettings & format_settings);

/// Where a decimal integer literal falls relative to the range of an integer type. `NotApplicable` also covers
/// a non-integer type, a non-decimal literal, and `-0` against an unsigned type.
enum class IntegerLiteralRange : uint8_t
{
    NotApplicable,
    BelowMin,
    InRange,
    AboveMax,
};

IntegerLiteralRange classifyIntegerLiteralRange(std::string_view literal, const IDataType & to_type);

}
