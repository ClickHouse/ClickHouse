#pragma once

#include <Interpreters/Context_fwd.h>


namespace DB
{

class MergeTreeData;
struct PartitionCommand;

/// Stream a backup of the requested partition or active part from one server over the native protocol.
/// `ATTACH` adds the parts to the table with new block numbers. `FETCH` leaves them in `detached`.
/// The source user needs `BACKUP` on the source table.
void fetchPartitionFromRemote(MergeTreeData & storage, const PartitionCommand & command, ContextPtr query_context);

}
