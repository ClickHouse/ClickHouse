#pragma once

#include <Core/Names.h>
#include <base/types.h>

#include <optional>

namespace DB
{

class ColumnsDescription;
struct StorageSnapshot;

/// The column a child table should be read through to serve `column_name`, a name the child cannot
/// resolve on its own. A subcolumn of a column whose type differs between the child and the `Merge`
/// table exists only in the `Merge` type: `Merge` derives `seed Variant(String, UInt8)` from children
/// declaring `seed Nullable(String)` and `seed Nullable(UInt8)`, and neither of them has `seed.UInt8`.
/// Reading the whole column instead lets `convertAndFilterSourceStream` extract the subcolumn after
/// the cast to the `Merge` type. Dropping the name, as a name no child declares at all is dropped,
/// would leave it to `addMissingDefaults`, which fills every row with the subcolumn's default value -
/// wrong results rather than an error. `optimize_functions_to_subcolumns` reaches this on its own by
/// rewriting `variantElement(seed, 'UInt8')` into `seed.UInt8`.
std::optional<String> getColumnToReadInsteadOfSubcolumn(
    const String & column_name, const ColumnsDescription & child_columns, const ColumnsDescription & merge_columns);

/// The names that `Buffer` or a materialized view reads from its table to serve `column_names`: a subcolumn
/// that this table cannot resolve is replaced with its column (see `getColumnToReadInsteadOfSubcolumn`).
Names getColumnsToReadInsteadOfSubcolumns(
    const Names & column_names, const StorageSnapshot & child_snapshot, const ColumnsDescription & parent_columns);

}
