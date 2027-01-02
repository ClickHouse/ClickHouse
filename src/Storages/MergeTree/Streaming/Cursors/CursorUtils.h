#pragma once

#include <Core/Block.h>
#include <Core/Streaming/CursorTree.h>

#include <Interpreters/Context_fwd.h>

#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/SelectQueryInfo.h>

#include <map>

namespace DB
{

class MergeTreeData;
struct StorageID;

struct PartitionCursor
{
    Int64 block_number = -1;
    Int64 block_offset = -1;

    auto operator<=>(const PartitionCursor & other) const = default;
};

/// The key of the cursor of a `MergeTree` table under which a bounded read for an incremental refresh records the
/// identity of the table, see `getStreamingCursorTableID`. It cannot be a partition ID, which has no underscores.
inline constexpr auto STREAMING_CURSOR_TABLE_ID_KEY = "_table_id";

/// Convert between the generic cursor tree (partition_id → {block_number, block_offset}) and the flat
/// per-partition map used while reading. The identity of the table (`STREAMING_CURSOR_TABLE_ID_KEY`) is skipped.
std::map<String, PartitionCursor> cursorTreeToMergeTreeCursor(const CursorTreeNodePtr & cursor);
/// A nonzero `table_id` is recorded under `STREAMING_CURSOR_TABLE_ID_KEY`.
CursorTreeNodePtr mergeTreeCursorToCursorTree(const std::map<String, PartitionCursor> & merge_tree_cursor, Int64 table_id = 0);

/// The identity of the table that the positions of its cursor belong to (the block numbers are allocated by the table),
/// or zero if the table has none (e.g. in an `Ordinary` database). It is the same on all the replicas of a
/// `ReplicatedMergeTree` table, as they share the block numbers, and differs for a table created again with the same
/// name. An incremental refresh records it in the cursor of the source, so that a source that is replaced (e.g. the
/// underlying table on a shard of a `Distributed` source, which the refresh cannot protect from being dropped) is not
/// read from the positions of another table, skipping its rows.
Int64 getStreamingCursorTableID(const MergeTreeData & storage);

/// Throws if the cursor records the identity of another table than `table_id`.
void checkStreamingCursorTableID(const CursorTreeNodePtr & cursor, Int64 table_id, const StorageID & storage_id);

/// The cursor positioned after all the rows of the given parts (a `TAIL` read starts from it).
CursorTreeNodePtr buildTailCursor(const RangesInDataParts & parts);

/// Build an ActionsDAG filter for a single partition's read round slice.
FilterDAGInfo buildPartitionFilter(
    const String & partition_id,
    const PartitionCursor & last_emitted_position,
    const Int64 & end_block_number,
    const Block & input_header,
    const ContextPtr & context);

}
