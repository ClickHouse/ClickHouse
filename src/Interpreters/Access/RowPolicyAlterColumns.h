#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

class AlterCommands;
class ColumnsDescription;
struct StorageID;

/// throws if the prepared `commands` drop or rename a column that a row policy of the table reads
void checkRowPoliciesBeforeAlter(
    const StorageID & table_id,
    const ColumnsDescription & columns,
    const AlterCommands & commands,
    const ContextPtr & context,
    bool share_nested_offsets = true);

}
