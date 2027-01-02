#pragma once

#include <Core/Block.h>
#include <Core/Streaming/CursorTree.h>

#include <Interpreters/Context_fwd.h>

#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/SelectQueryInfo.h>

#include <map>

namespace DB
{

struct MergeTreeBoundsSubscription;

struct PartitionCursor
{
    Int64 block_number = -1;
    Int64 block_offset = -1;

    auto operator<=>(const PartitionCursor & other) const = default;
};

/// Each subscription keeps the starting positions for the partitions it owns, including those that have no local parts yet.
std::map<String, PartitionCursor> cursorTreeToMergeTreeCursor(
    const CursorTreeNodePtr & cursor, const MergeTreeBoundsSubscription & subscription);
CursorTreeNodePtr mergeTreeCursorToCursorTree(const std::map<String, PartitionCursor> & merge_tree_cursor);
CursorTreeNodePtr buildTailCursor(const RangesInDataParts & parts);

/// Build an ActionsDAG filter for a single partition's read round slice.
FilterDAGInfo buildPartitionFilter(
    const String & partition_id,
    const PartitionCursor & last_emitted_position,
    const Int64 & end_block_number,
    const Block & input_header,
    const ContextPtr & context);

}
