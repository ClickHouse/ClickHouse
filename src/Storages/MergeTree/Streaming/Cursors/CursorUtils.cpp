#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>

#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>

#include <Core/Streaming/CursorTree.h>
#include <Core/UUID.h>

#include <Storages/MergeTree/MergeTreeData.h>
#include <Parsers/StorageID.h>

#include <Common/Exception.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_CURSOR_LOOKUP;
}

std::map<String, PartitionCursor> cursorTreeToMergeTreeCursor(const CursorTreeNodePtr & cursor)
{
    std::map<String, PartitionCursor> merge_tree_cursor;

    if (!cursor)
        return merge_tree_cursor;

    for (const auto & [partition_id, _] : *cursor)
    {
        if (partition_id == STREAMING_CURSOR_TABLE_ID_KEY)
            continue;

        const auto & partition_node = cursor->getSubtree(partition_id);
        const PartitionCursor position{
            .block_number = partition_node->getValue("block_number"),
            .block_offset = partition_node->getValue("block_offset", -1),
        };

        /// A position is a block number and an offset in it, or -1 for "before the first one". A smaller value cannot be
        /// reported by a read, and the arithmetic on the position (e.g. the end of a read with an exhausted budget is the
        /// block number minus 1) must not overflow.
        if (position.block_number < -1 || position.block_offset < -1)
            throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
                "The cursor of partition {} has an invalid position (block_number {}, block_offset {}): both must be at least -1",
                partition_id, position.block_number, position.block_offset);

        merge_tree_cursor[partition_id] = position;
    }

    return merge_tree_cursor;
}

CursorTreeNodePtr mergeTreeCursorToCursorTree(const std::map<String, PartitionCursor> & merge_tree_cursor, Int64 table_id)
{
    auto cursor = std::make_shared<CursorTreeNode>();
    if (table_id != 0)
        cursor->setValue(STREAMING_CURSOR_TABLE_ID_KEY, table_id);
    for (const auto & [partition_id, position] : merge_tree_cursor)
    {
        auto & subtree = cursor->getSubtreeOrCreate(partition_id);
        subtree->setValue("block_number", position.block_number);
        subtree->setValue("block_offset", position.block_offset);
    }
    return cursor;
}

Int64 getStreamingCursorTableID(const MergeTreeData & storage)
{
    /// The replicas of a `ReplicatedMergeTree` table share an ID, which is created along with the table in ZooKeeper.
    UUID uuid = storage.getStorageID().uuid;
    if (const String shared_id = storage.getTableSharedID(); !shared_id.empty())
        uuid = parseFromString<UUID>(shared_id);

    if (uuid == UUIDHelpers::Nil)
        return 0;

    /// A nonnegative number, as a cursor is formatted in a query (for a shard of a `Distributed` table) and parsed back.
    const UInt64 id = (UUIDHelpers::getHighBytes(uuid) ^ UUIDHelpers::getLowBytes(uuid)) & static_cast<UInt64>(std::numeric_limits<Int64>::max());
    return id == 0 ? 1 : static_cast<Int64>(id);
}

void checkStreamingCursorTableID(const CursorTreeNodePtr & cursor, Int64 table_id, const StorageID & storage_id)
{
    if (!cursor || !cursor->hasValue(STREAMING_CURSOR_TABLE_ID_KEY))
        return;

    const Int64 cursor_table_id = cursor->getValue(STREAMING_CURSOR_TABLE_ID_KEY);
    if (cursor_table_id != table_id)
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
            "The cursor of the streaming read from {} was reported by another table (ID {} instead of {}), e.g. the table was "
            "dropped and created again: the positions in it do not belong to this table, and the read cannot resume from them",
            storage_id.getNameForLogs(), cursor_table_id, table_id);
}

CursorTreeNodePtr buildTailCursor(const RangesInDataParts & parts)
{
    std::map<String, PartitionCursor> tail_cursor;
    for (const auto & part : parts)
    {
        const auto & info = part.data_part->info;
        auto & position = tail_cursor[info.getPartitionId()];
        position = std::max(position, PartitionCursor{info.max_block + 1, -1});
    }

    return mergeTreeCursorToCursorTree(tail_cursor);
}

FilterDAGInfo buildPartitionFilter(
    const String & partition_id,
    const PartitionCursor & last_emitted_position,
    const Int64 & end_block_number,
    const Block & input_header,
    const ContextPtr & context)
{
    /// Build the cursor filter:
    ///   _partition_id = '<partition_id>'
    ///   AND _block_number <= <end_block_number>
    ///   AND (_block_number > <last_bn> OR (_block_number = <last_bn> AND _block_offset > <last_bo>))
    ActionsDAG dag;

    /// All input-header columns are added as DAG inputs and outputs.
    const ActionsDAG::Node * partition_input = nullptr;
    const ActionsDAG::Node * bn_input = nullptr;
    const ActionsDAG::Node * bo_input = nullptr;
    for (const auto & col : input_header)
    {
        const auto * input = &dag.addInput(col.name, col.type);
        dag.getOutputs().push_back(input);

        if (col.name == "_partition_id")
            partition_input = input;
        else if (col.name == "_block_number")
            bn_input = input;
        else if (col.name == "_block_offset")
            bo_input = input;
    }

    chassert(partition_input && bn_input && bo_input);

    const auto string_type = make_intrusive<DataTypeString>();
    const auto int64_type = make_intrusive<DataTypeInt64>();
    const auto & partition_const = dag.addColumn(string_type->createColumnConst(1, partition_id), string_type, "_partition_id_const");
    const auto & end_const = dag.addColumn(int64_type->createColumnConst(1, end_block_number), int64_type, "_end_block_number_const");
    const auto & last_bn_const = dag.addColumn(int64_type->createColumnConst(1, last_emitted_position.block_number), int64_type, "_last_bn_const");
    const auto & last_bo_const = dag.addColumn(int64_type->createColumnConst(1, last_emitted_position.block_offset), int64_type, "_last_bo_const");

    const auto construct_function = [&context](const String & name) { return FunctionFactory::instance().get(name, context); };
    const auto & eq_partition = dag.addFunction(construct_function("equals"), {partition_input, &partition_const}, "");
    const auto & le_end       = dag.addFunction(construct_function("lessOrEquals"), {bn_input, &end_const}, "");
    const auto & gt_bn        = dag.addFunction(construct_function("greater"), {bn_input, &last_bn_const}, "");
    const auto & eq_bn        = dag.addFunction(construct_function("equals"), {bn_input, &last_bn_const}, "");
    const auto & gt_bo        = dag.addFunction(construct_function("greater"), {bo_input, &last_bo_const}, "");
    const auto & eq_and_gt    = dag.addFunction(construct_function("and"), {&eq_bn, &gt_bo}, "");
    const auto & gt_or_eq     = dag.addFunction(construct_function("or"), {&gt_bn, &eq_and_gt}, "");
    const auto & filter       = dag.addFunction(construct_function("and"), {&eq_partition, &le_end, &gt_or_eq}, "");

    /// Add filtering column to outputs.
    dag.getOutputs().push_back(&filter);

    return FilterDAGInfo{std::move(dag), filter.result_name, /*do_remove_column=*/true};
}

}
