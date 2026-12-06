#include <Storages/MergeTree/Streaming/ReadManager.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeData.h>

#include <Interpreters/Context.h>
#include <Interpreters/Streaming/Utils.h>

#include <Processors/IProcessor.h>

#include <Core/Settings.h>

#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <tuple>
#include <utility>

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_calculating_subcolumns_sizes_for_merge_tree_reading;
}

namespace
{

struct ReadyPart
{
    String partition_id;
    MergeTreeData::DataPartPtr part;
    UInt64 rows = 0;
    UInt64 bytes = 0;
    time_t time = 0;
};

bool isReadyPart(const IMergeTreeDataPart & part, Int64 cursor_block_number, Int64 end_block_number)
{
    return part.info.max_block >= cursor_block_number && part.info.min_block <= end_block_number;
}

Names getColumnsReadFromPart(const MergeTreeData::DataPartPtr & part, const StorageSnapshotPtr & storage_snapshot, Names columns)
{
    const auto part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(part, std::make_shared<AlterConversions>());
    injectRequiredColumns(*part_info, storage_snapshot, /*with_subcolumns=*/true, columns);
    return columns;
}

UInt64 getUncompressedBytes(const IMergeTreeDataPart & part, const Names & columns, const Settings & settings)
{
    if (part.getType() == MergeTreeDataPartType::Compact)
        return part.getBytesUncompressedOnDisk();

    UInt64 bytes = 0;
    for (const auto & name : columns)
    {
        const auto column = part.tryGetColumn(name);
        if (!column)
            continue;

        if (column->isSubcolumn() && settings[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading])
            bytes += part.getSubcolumnSize(name).data_uncompressed;
        else
            bytes += part.getColumnSize(column->getNameInStorage()).data_uncompressed;
    }

    return bytes;
}

VectorWithMemoryTracking<ReadyPart> getReadyPartsOldestFirst(
    const ReadRoundContext & context,
    const ReadState & state,
    const std::set<String> & pending_partitions,
    const std::map<String, Int64> & safe_block_numbers)
{
    const auto storage_metadata = context.storage.getInMemoryMetadataPtr(context.context, /*bypass_metadata_cache=*/true);
    const auto streaming_metadata = extendMetadataWithStream(storage_metadata, context.stream_settings);
    const auto storage_snapshot = context.storage.getStorageSnapshotWithoutData(streaming_metadata, context.context);

    VectorWithMemoryTracking<ReadyPart> ready_parts;
    for (const auto & part : context.storage.getDataPartsVectorForInternalUsage())
    {
        const auto & partition_id = part->info.getPartitionId();
        if (!pending_partitions.contains(partition_id))
            continue;

        const auto cursor = state.getPartitionCursor(partition_id);
        if (!isReadyPart(*part, cursor.block_number, safe_block_numbers.at(partition_id)))
            continue;

        const auto columns = getColumnsReadFromPart(part, storage_snapshot, context.columns_to_read);
        const bool is_first_of_partition = ready_parts.empty() || ready_parts.back().partition_id != partition_id;
        const time_t previous_time = is_first_of_partition ? 0 : ready_parts.back().time;
        ready_parts.push_back(ReadyPart{
            .partition_id = partition_id,
            .part = part,
            .rows = part->rows_count,
            .bytes = getUncompressedBytes(*part, columns, context.context->getSettingsRef()),
            .time = std::max(previous_time, part->modification_time),
        });
    }

    std::ranges::sort(ready_parts, [](const ReadyPart & lhs, const ReadyPart & rhs)
    {
        return std::tie(lhs.time, lhs.part->info.min_block) < std::tie(rhs.time, rhs.part->info.min_block);
    });

    return ready_parts;
}

std::map<String, Int64> applyBudget(
    const ReadRoundContext & context,
    const ReadState & state,
    const std::set<String> & pending_partitions,
    const std::map<String, Int64> & safe_block_numbers,
    ReadBudget & budget)
{
    std::map<String, Int64> end_block_numbers;
    for (const auto & ready_part : getReadyPartsOldestFirst(context, state, pending_partitions, safe_block_numbers))
        if (budget.tryAccount(ready_part.rows, ready_part.bytes))
            end_block_numbers[ready_part.partition_id] = std::min(ready_part.part->info.max_block, safe_block_numbers.at(ready_part.partition_id));

    for (const auto & partition_id : pending_partitions)
    {
        if (budget.isExhausted())
            end_block_numbers.try_emplace(partition_id, state.getPartitionCursor(partition_id).block_number - 1);
        else
            end_block_numbers[partition_id] = safe_block_numbers.at(partition_id);
    }

    return end_block_numbers;
}

void dropReadEstimates(const Pipe & pipe)
{
    for (const auto & processor : pipe.getProcessors())
        std::ignore = processor->getReadProgress();
}

}

ReadManager::ReadManager(const ReadRoundContext & context_, ReadBudget & budget_)
    : context(context_)
    , budget(budget_)
{
}

ReadRound ReadManager::buildReadRound(const ReadState & state, const ClassifiedPartitions & partitions, const std::map<std::string, int64_t> & safe_block_numbers) const
{
    auto end_block_numbers = applyBudget(context, state, partitions.pending_partitions, safe_block_numbers, budget);
    auto pipeline = buildReadRoundPipeline(context, state, partitions, end_block_numbers);
    if (pipeline.has_value())
        dropReadEstimates(pipeline->pipe);

    return ReadRound{
        .pipeline = std::move(pipeline),
        .end_block_numbers = std::move(end_block_numbers),
        .partitions = partitions,
    };
}

}
