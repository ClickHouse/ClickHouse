#pragma once

#include <Core/Field.h>
#include <DataTypes/IDataType_fwd.h>
#include <Formats/FormatSettings.h>

#include <string_view>


namespace DB
{

class IColumn;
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
  * An integer constant for `Date`, `Date32`, `DateTime` or `Time` under `convert_inexact_floats` follows the
  * setting as well, but only for `throw` (an exception) and `saturate` (what `CAST` gives); the default
  * `ignore` keeps rejecting it, so `values('x Date', toUInt64(65536))` is an `ARGUMENT_OUT_OF_BOUND` error.
  * A typed `Date32` or `DateTime` source is not read as such an integer: a `Date32` stored into `Date` follows
  * the setting the same way (with its day number), and a `DateTime` stored into `Time` is its time of day.
  * The integer of a `Dynamic` constant (or of a `Variant` with a typed alternative, or an element of a composite
  * wrapped in them) may be either, so under `throw` and `saturate` it is rejected (Null) when it is outside the
  * range of the target type, and keeps the conversion of the default `ignore` mode otherwise. A `Date` / `Date32` whose timestamp is outside the range of `DateTime` is rejected for
  * a `DateTime` target under the default `ignore` mode, also as an element of a composite.
  *
  * The strictness checks apply recursively inside composite types (Tuple, Array, Map), so e.g. a
  * Tuple(Decimal64(2)) element inside an Array is also checked for precision loss, and a Float32 element
  * is rounded only when `convert_inexact_floats` is set. An element that does not fit makes the whole
  * composite Null in both modes, also when the element type is `Nullable`.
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

/// A `Field` without a type, such as a parameter of a parametric function, keeps its `UUID` values in the historical
/// layout of the `UUID` data type, as `FieldVisitorToString` and `FieldToDataType` assume. Converts the `UUID2` values
/// of `value` of the type `type` to that layout.
Field convertUUID2LeavesToUUIDLayout(const Field & value, const IDataType & type);

/// The same in place. Cheap for a value that cannot have a `UUID` value, so it can be called for every value of a column.
void convertUUID2LeavesToUUIDLayoutInPlace(Field & value, const IDataType & type);

/// The value of the row `row` of `column` of the type `type` as a `Field` with its `UUID2` values in the `UUID` layout,
/// as `convertUUID2LeavesToUUIDLayout` makes it. Unlike a conversion of the `Field` of the row, it takes the active
/// alternative of a `Variant` from the column (also nested in a `Tuple`, an `Array`, a `Map`, a `Nullable`, a
/// `LowCardinality` or a typed path of a `JSON`), so it works for a `Variant` with both `UUID` and `UUID2`.
/// If `convert_leaves_to_type` is set, the `Field` of every value without `UUID2` and of every `UUID2` value is passed
/// through `convertFieldToType` to its type, as `ColumnDynamic::get` does for the `Field` of its value; except the typed
/// paths of a `JSON`, which `convertFieldToType` of an `Object` value keeps as they are.
Field getColumnFieldInUUIDLayout(const IColumn & column, size_t row, const IDataType & type, bool convert_leaves_to_type = false);

/// Converts a `Field` without a type, with `UUID` values in the layout described above, to `to_type`.
Field convertUntypedFieldToType(const Field & value, const IDataType & to_type);

/// A `Field` of a `Dynamic` value is such a `Field` without a type as well (see `ColumnDynamic::get`). The type that
/// describes the `Field` of a value of the active type `type` of a `Dynamic` value: `type` with `UUID2` replaced by `UUID`.
DataTypePtr getTypeOfDynamicValueField(const DataTypePtr & type);

/// Whether one of the types has `UUID` and the other has `UUID2` somewhere in it (e.g. `Tuple(UUID)` and
/// `Tuple(UUID2)`): a conversion between them keeps the values but changes their representation and their order.
bool typesHaveDifferentUUIDLayouts(const IDataType & lhs, const IDataType & rhs);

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
