#pragma once

#include <Core/BlockMissingValues.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/IDataType.h>
#include <Common/PODArray_fwd.h>
#include <Common/PaddedSpan.h>

namespace DB
{

struct FormatSettings;

struct RequestedTypeCastSettings
{
    bool null_as_default = false;
    /// The format's case-insensitive column matching, applied to tuple elements as well.
    bool case_insensitive = false;
    /// A NULL tuple requested as a non-Nullable tuple is its default also without `null_as_default`.
    bool null_tuple_as_default = false;
    /// Named tuples are matched by name even with no name in common; otherwise they are paired as `CAST` pairs them.
    bool tuple_elements_by_name = true;
    /// Otherwise no value is converted: the types may differ only by Nullable, removed with `null_as_default`, and LowCardinality.
    bool allow_types_conversion = true;
    bool check_conversion_from_numbers_to_enum = true;
    /// A `Date32` value that a requested `Date`, `DateTime` or `DateTime64` cannot hold throws. Otherwise it is clamped.
    bool check_date_range = false;
    /// For a `DateTime64` it is clamped to a midnight, as the format readers do it, and not to the last tick.
    bool clamp_date_to_midnight = false;
    /// The same for a `DateTime64` value that the requested `DateTime64` cannot hold; for a `Date` or `DateTime`, `DateTime64(9)`.
    bool check_timestamp_range = false;
    /// The format settings of the reader, to parse a `String` with, e.g. into a `JSON` column.
    const FormatSettings * format_settings = nullptr;
};

/// The settings with which the reader of the format converts a column to the requested type. They refer to `format_settings`.
RequestedTypeCastSettings getCastSettingsOfReader(
    const String & format_name, const FormatSettings & format_settings, bool match_names_in_any_case = false);

/// Convert a column produced by an input format to the type the caller requested in the header.
/// Formats with a fixed source schema decode into their own types, so a column has to be converted
/// before it leaves the format. Otherwise it contradicts the type it is declared with, and every
/// reader downstream interprets its memory as the wrong type.
/// Named tuples are matched by name, as a file is read by its schema: a missing element gets its type's default, others are dropped.
/// A NULL row's value is never converted: the row gets the requested type's default, at the top level marked in `block_missing_values`
/// unless the type holds NULL itself (`Dynamic`, `Variant`).
/// Does nothing when the types already match. On failure the column name and both types are added
/// to the message.
void castColumnToRequestedType(ColumnWithTypeAndName & column, const DataTypePtr & requested_type,
    const RequestedTypeCastSettings & settings = {}, size_t column_i = 0, BlockMissingValues * block_missing_values = nullptr);

/// Same, but only the rows that `null_map` leaves unset are converted; the others get the default of `requested_type`.
void castColumnToRequestedType(ColumnWithTypeAndName & column, const DataTypePtr & requested_type,
    PaddedSpan<const UInt8> null_map, const RequestedTypeCastSettings & settings = {});

/// Defaults of `header_column`'s type for a column the data lacks, marked as missing; THERE_IS_NO_COLUMN unless `allow_missing_columns`.
ColumnPtr createMissingColumn(const ColumnWithTypeAndName & header_column, size_t num_rows, bool allow_missing_columns, size_t column_i,
    BlockMissingValues * block_missing_values);

/// Gives the named tuple `column` the top-level elements of the named tuple `requested_type` (both possibly Nullable): those it has keep
/// their type, missing ones are filled with defaults, and the others are dropped. Does nothing unless both are named tuples.
void matchTupleElementsByName(ColumnWithTypeAndName & column, const DataTypePtr & requested_type);

}
