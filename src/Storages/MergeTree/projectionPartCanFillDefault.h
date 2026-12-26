#pragma once

#include <base/types.h>

namespace DB
{

class IMergeTreeDataPart;
class ColumnsDescription;
struct ProjectionDescription;

/// Whether `part` stores `column_name`, or omitted it on insert with a missing-column marker. Either way its reader
/// returns the part's own values instead of filling the current default.
bool partStoresColumn(const IMergeTreeDataPart & part, const ColumnsDescription & table_columns, const String & column_name);

/// Whether the default of `column_name`, missing from `projection_part`, can be evaluated there with the
/// same result as on `parent_part`: every column or subcolumn it reads must be stored in the projection
/// part and still current, or itself a late-add (not stored by the parent part either) that is fillable in
/// turn. A Nested array without a default needs both parts or neither to store an array of its Nested
/// structure. Shared by the projection read and merge paths.
bool projectionPartCanFillDefault(
    const IMergeTreeDataPart & projection_part,
    const IMergeTreeDataPart & parent_part,
    const ProjectionDescription & projection,
    const ColumnsDescription & parent_table_columns,
    const String & column_name);

}
