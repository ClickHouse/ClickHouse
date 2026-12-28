#pragma once

#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType.h>


namespace DB
{

class ConstantValue;
struct FormatSettings;

/** Column-native counterpart of `convertFieldToType` (see `convertFieldToType.h` for the exact
  * semantics — `strict` / `convert_inexact_floats`, the "not representable -> Null" contract, etc.).
  *
  * Converts a single value — row 0 of the size-1 column `value` of type `from` — into type `to`, and
  * returns it as a size-1 column of type `to`. Returns a null `ColumnPtr{}` when the value is not
  * representable in `to` (the column twin of a Null `Field` returned by `convertFieldToType`). A
  * legitimate NULL result (a NULL input into a type that can hold NULL) is returned as a size-1
  * column holding NULL — NOT as `ColumnPtr{}`.
  *
  * The purpose is to convert constants WITHOUT materializing a `Field`. Cases that can be done
  * column-natively (currently: native and wide integers and floats to numeric, in every `strict` /
  * `convert_inexact_floats` mode, `Decimal` targets, native integers to `Date`/`Date32`/`DateTime`,
  * `Date`/`Date32` <-> `DateTime`, `String`/`FixedString` to numbers, `Bool`, `Decimal`, `Date`/`Date32`/`DateTime`,
  * `Enum`, `UUID`, `IPv4` and `IPv6` by the same parse step as `convertFieldToType`, and a `Variant`-carrying target,
  * which goes through `CAST`) read the value straight from the column; the rest still delegate to
  * `convertFieldToType` (same behavior, just not yet `Field`-free). The behavior is pinned by
  * `gtest_convert_column_to_type` against `convertFieldToType`, so more column-native fast paths can be
  * added without changing results.
  *
  * The equivalence holds for scalar `Bool` and for `Bool` nested under the structural carriers
  * `Array`/`Tuple`/`Map` (and under `Nullable`/`LowCardinality`), including tag-sensitive conversions
  * such as `Bool -> String`: `IColumn::get` does not round-trip the `Bool` `Field` tag (a `DataTypeBool`
  * column is a plain `ColumnUInt8`, so `get` yields `UInt64`), so the delegation path re-tags `Bool`
  * values before calling `convertFieldToType`. The differential test pins these cases.
  *
  * A `Variant`/`Dynamic` source is faithful too. `IColumn::get` returns the active alternative's value
  * without recording which alternative it came from, while the conversion is keyed on the source type, so
  * the alternative's type is read back from the column and used in place of the carrier's. An ambiguous
  * variant such as `Variant(Bool, UInt8)` is included, because the discriminator still distinguishes the
  * alternatives where the `Field` no longer can. This is the one thing the legacy `Field` path
  * (`convertFieldToType` on `(*column)[0]`) cannot do, the column being gone by then, so moving a caller
  * onto this helper corrects such conversions rather than preserving them.
  *
  * Known limitation: a conversion whose `from` is itself a composite over the carrier - e.g.
  * `Array(Dynamic)` to `Array(String)` - is NOT faithful, because `convertFieldToType` converts the
  * elements of a composite with no element type at hand, so a per-element alternative is never reached.
  *
  * A `Variant` target is the one deliberate divergence from `convertFieldToType`, which cannot express
  * such a result: it returns the value unchanged and the alternative is chosen only on insertion into a
  * `ColumnVariant`, by the first one that accepts it. `CAST` chooses it by type instead.
  */
ColumnPtr convertColumnToTypeOrNull(
    const IColumn & value,
    const DataTypePtr & from,
    const DataTypePtr & to,
    const FormatSettings & format_settings,
    bool strict = false,
    bool convert_inexact_floats = false);
ColumnPtr convertColumnToTypeOrNull(const IColumn & value, const DataTypePtr & from, const DataTypePtr & to);

/// Same, but also returns `ColumnPtr{}` if conversion throws (twin of `tryConvertFieldToType`).
ColumnPtr tryConvertColumnToTypeOrNull(
    const IColumn & value,
    const DataTypePtr & from,
    const DataTypePtr & to,
    const FormatSettings & format_settings,
    bool strict = false,
    bool convert_inexact_floats = false);
ColumnPtr tryConvertColumnToTypeOrNull(const IColumn & value, const DataTypePtr & from, const DataTypePtr & to);

/// Whether a `Field` can lose which `Variant` alternative (or `Dynamic` element type) a value of either
/// type occupies: a `Field` records the value and not the alternative, and `ColumnVariant::tryInsert`
/// then takes the first alternative that accepts it. A single-alternative `Variant` has no choice to lose.
bool fieldCanLoseVariantAlternative(const DataTypePtr & from, const DataTypePtr & to);

/// Twin of `convertFieldToTypeOrThrow`: throws `TYPE_MISMATCH` for a NULL value that `to` cannot hold,
/// and `ARGUMENT_OUT_OF_BOUND` for a non-NULL value that is not representable in `to`.
ColumnPtr convertColumnToTypeOrThrow(
    const IColumn & value,
    const DataTypePtr & from,
    const DataTypePtr & to,
    const FormatSettings & format_settings,
    bool convert_inexact_floats = false);
ColumnPtr convertColumnToTypeOrThrow(const IColumn & value, const DataTypePtr & from, const DataTypePtr & to);

/// For a non-`NULL` `Variant` or `Dynamic` constant, returns the value of its active alternative with that alternative's
/// type (`CAST(1000 AS Dynamic)` -> `1000` of type `UInt16`); any other constant, or `NULL`, is returned unchanged. Used by
/// consumers that dispatch on the type of a constant, since the container type alone does not say what the value is.
ConstantValue resolveActiveAlternative(const ConstantValue & value);

}
