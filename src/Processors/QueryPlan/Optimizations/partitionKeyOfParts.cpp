#include <Processors/QueryPlan/Optimizations/partitionKeyOfParts.h>

#include <Core/Block.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartMinMaxIndex.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <algorithm>

namespace DB::QueryPlanOptimizations
{

bool partsFollowPartitionKey(
    const ReadFromMergeTree & reading, const RangesInDataParts & parts, std::optional<size_t> key_element)
{
    const auto metadata = reading.getStorageMetadata();
    const auto minmax_columns = MergeTreeData::getMinMaxColumns(
        *metadata, reading.getMergeTreeData().getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);

    MutableColumns columns;
    for (const auto & column : minmax_columns)
        columns.push_back(column.type->createColumn());

    for (const auto & part : parts)
    {
        const auto minmax_index = part.data_part->getMinMaxIndex();
        if (!minmax_index->initialized || minmax_index->hyperrectangle.size() < columns.size())
            return false;

        for (bool is_largest : {false, true})
        {
            for (size_t i = 0; i < columns.size(); ++i)
            {
                const auto & range = minmax_index->hyperrectangle[i];
                if (!columns[i]->tryInsert(is_largest ? range.right : range.left))
                    return false;
            }
        }
    }

    Block block;
    size_t column_index = 0;
    for (const auto & column : minmax_columns)
    {
        block.insert({std::move(columns[column_index]), column.type, column.name});
        ++column_index;
    }

    /// The values of a row in `block` can be from different rows of the part. An element of several columns could
    /// throw for them (`intDiv(1, a + b)`), so the elements that are not checked must not be computed.
    const auto partition_columns
        = MergeTreePartition::executePartitionByExpression(metadata, block, reading.getContext(), key_element);

    Block partition_key_sample;
    for (const auto & column : partition_columns)
        partition_key_sample.insert({column.type->createColumn(), column.type, column.name});

    size_t row = 0;
    for (const auto & part : parts)
    {
        for (size_t i = 0; i < 2; ++i, ++row)
        {
            Row value(partition_columns.size());
            size_t position = 0;
            for (const auto & column : partition_columns)
            {
                block.getByName(column.name).column->get(row, value[position]);
                ++position;
            }

            if (key_element)
            {
                const auto & partition_value = part.data_part->partition.value;
                if (*key_element >= partition_value.size() || value.front() != partition_value[*key_element])
                    return false;
                continue;
            }

            if (MergeTreePartition(std::move(value)).getID(partition_key_sample) != part.data_part->info.getPartitionId())
                return false;
        }
    }

    return true;
}

bool mergesCanChangePartitionKeyColumns(const ReadFromMergeTree & reading, const Names & partition_key_columns)
{
    /// The rollup rounds the time and aggregates the value.
    if (reading.getMergeTreeData().merging_params.mode == MergeTreeData::MergingParams::Graphite)
        return true;

    const auto metadata = reading.getStorageMetadata();
    for (const auto & column_name : partition_key_columns)
    {
        const auto * column = metadata->getColumns().tryGet(column_name);
        if (!column || dynamic_cast<const DataTypeCustomSimpleAggregateFunction *>(column->type->getCustomName()))
            return true;
    }

    for (const auto & ttl : metadata->getGroupByTTLs())
    {
        for (const auto & assignment : ttl.set_parts)
        {
            if (std::ranges::find(partition_key_columns, assignment.column_name) != partition_key_columns.end())
                return true;
        }
    }
    return false;
}

bool partsHaveRemovedGroupByTTL(const ReadFromMergeTree & reading, const RangesInDataParts & parts)
{
    const auto metadata = reading.getStorageMetadata();
    const auto & current_ttls = metadata->getGroupByTTLs();
    return std::ranges::any_of(parts, [&](const auto & part)
    {
        return std::ranges::any_of(part.data_part->ttl_infos.group_by_ttl, [&](const auto & recorded_ttl)
        {
            return std::ranges::none_of(current_ttls, [&](const auto & ttl) { return ttl.result_column == recorded_ttl.first; });
        });
    });
}

}
