#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class Block;
class NamesAndTypesList;
class ColumnsDescription;

class ActionsDAG;

/** Adds three types of columns into a block:
  * 1. Columns, that are missed in the query, but present in the table without defaults (missed columns)
  * 2. Columns, that are missed in the query, but present in the table with defaults (columns with default values)
  * 3. Columns that are materialized from other columns (materialized columns)
  * Also can substitute NULL with DEFAULT value in case of INSERT SELECT query (null_as_default) if according setting is 1.
  * All three types of columns are materialized (not constants).
  * With `nested_sizes_from_defaults`, the members of a `Nested` structure absent from `header` take the sizes of the arrays
  * from a member with a default, see `getNestedSizesSources`. Only for an insert, where an absent column has no data.
  * With `nested_sizes_sources_in_header`, the members of a `Nested` that has an entry there take the sizes only from the arrays
  * of `header` with the names in this entry.
  */
ActionsDAG addMissingDefaults(
    const Block & header, const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns, ContextPtr context, bool null_as_default = false,
    bool share_nested_offsets = true, bool nested_sizes_from_defaults = false,
    const UnorderedMapWithMemoryTracking<String, NameSet> & nested_sizes_sources_in_header = {});
}
