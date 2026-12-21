#pragma once

#include <Columns/ColumnNullable.h>
#include <Core/Types.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <optional>


namespace DB
{

/// Combine two `ColumnUInt8` null maps of equal size. A null pointer represents a map with no NULLs.
/// Reuse the first column when it is exclusively owned, or share the other column when one map is absent.
ColumnPtr mergeNullMaps(ColumnPtr lhs, const ColumnPtr & rhs);

/// The outer null map of a column that can hold NULLs (`ColumnUInt8`, 1 = the value is NULL), or a null
/// pointer for a column that cannot. A NULL inside a value, such as a NULL field of a tuple, is not an outer
/// NULL. `Variant` and `Dynamic` encode NULLs with the `NULL` discriminator, and `LowCardinality` with the
/// index of the NULL in its dictionary, rather than a separate null map, so theirs is reconstructed.
ColumnPtr getOuterNullMap(const IColumn & column);

/** Replace `Nullable` key columns with their nested columns and combine their outer null maps.
  * A NULL field inside a non-null tuple is part of the key value and does not make the key NULL.
  * Set `null_map` to the combined map and return the column that owns it.
  */
ColumnPtr extractNestedColumnsAndNullMap(ColumnRawPtrs & key_columns, std::optional<NullMapView> & null_map);

/** Returns whether `type` can be wrapped into `Nullable(...)` with current
  * `allow_nullable_tuple_in_extracted_subcolumns` setting value from global context.
  * Config changes for global context settings are applied after server restart.
  * For non-tuple types this matches `IDataType::canBeInsideNullable()`.
  */
bool canExtractedSubcolumnsBeInsideNullable(const DataTypePtr & type);

/** Same check as `canExtractedSubcolumnsBeInsideNullable()`, but for
  * `LowCardinality(T)` checks whether nested `T` can be nullable by
  * settings, i.e. whether wrapping into `LowCardinality(Nullable(T))` is
  * possible.
  */
bool canExtractedSubcolumnsBeInsideNullableOrLowCardinalityNullable(const DataTypePtr & type);

/** Wraps `type` into `Nullable(...)` or `LowCardinality(Nullable(...))` when
  * allowed by type capabilities and current
  * `allow_nullable_tuple_in_extracted_subcolumns` setting value from global context.
  * Config changes for global context settings are applied after server restart.
  * Returns `type` unchanged when wrapping is not allowed.
  */
DataTypePtr makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(const DataTypePtr & type);

/** This function marks rows of an extracted subcolumn as `NULL` in place, according to the null map of the
  * outer `Nullable` column. It processes the suffix of `column` that starts at `column_offset`, that is the
  * rows `[column_offset, column->size())`. For the `i`-th row of that suffix it marks the row as `NULL` when
  * `parent_null_map[parent_null_map_offset + i]` is set. The parent null map's offset is separate because
  * the suffix can sit at a different position in the parent null map than it does in the subcolumn. The
  * column must be able to represent `NULL` itself, so it must be a `ColumnNullable`, a `ColumnVariant`, a
  * `ColumnDynamic`, or a `ColumnLowCardinality` with a nullable dictionary, and it must be exclusively owned
  * by the caller.
  */
void applyParentNullMapToExtractedSubcolumn(
    IColumn & column,
    NullMapView parent_null_map,
    size_t column_offset,
    size_t parent_null_map_offset);

struct NullableSubcolumnCreator : public ISerialization::ISubcolumnCreator
{
    const ColumnPtr null_map;
    /// Set for the experimental `Nullable(Array)`: an array subcolumn below it becomes a `Nullable(Array)` too, so that it
    /// keeps the NULLs of the outer column. Below any other `Nullable`, such as `Nullable(Tuple(...))`, an array subcolumn
    /// stays an `Array`, as before the type existed.
    const bool allow_array;

    explicit NullableSubcolumnCreator(const ColumnPtr & null_map_, bool allow_array_ = false)
        : null_map(null_map_), allow_array(allow_array_) {}

    [[nodiscard]] DataTypePtr create(const DataTypePtr & prev) const override;
    [[nodiscard]] SerializationPtr create(const SerializationPtr & prev_serialization, const DataTypePtr & prev_type) const override;
    [[nodiscard]] ColumnPtr create(const ColumnPtr & prev, const DataTypePtr &) const override;
};

}
