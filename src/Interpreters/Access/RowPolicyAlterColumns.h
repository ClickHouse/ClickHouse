#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

class AlterCommands;
class ColumnsDescription;
struct StorageID;

/// throws if the alter drops or renames a column that a row policy of the table reads
void checkRowPoliciesBeforeAlter(const StorageID & table_id, const ColumnsDescription & columns, const AlterCommands & commands, const ContextPtr & context);

/// throws if the user may not read the values the alter gives another column or subcolumn name
void checkSelectBeforeAlter(const StorageID & table_id, const ColumnsDescription & columns, const AlterCommands & commands, const ContextPtr & context);

}
