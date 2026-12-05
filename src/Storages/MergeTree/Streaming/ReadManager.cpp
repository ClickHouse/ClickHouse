#include <Storages/MergeTree/Streaming/ReadManager.h>
#include <Storages/MergeTree/MergeTreeData.h>

#include <Processors/ISource.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <tuple>
#include <utility>

namespace DB
{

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

VectorWithMemoryTracking<ReadyPart> getReadyPartsOldestFirst(
    const MergeTreeData & storage,
    const ReadState & state,
    const std::map<String, Int64> & end_block_numbers)
{
    VectorWithMemoryTracking<ReadyPart> ready_parts;

    for (const auto & part : storage.getDataPartsVectorForInternalUsage())
    {
        const auto & partition_id = part->info.getPartitionId();
        const auto end_block_number = end_block_numbers.find(partition_id);
        if (end_block_number == end_block_numbers.end())
            continue;

        const auto cursor = state.getPartitionCursor(partition_id);
        if (!isReadyPart(*part, cursor.block_number, end_block_number->second))
            continue;

        const bool is_first_of_partition = ready_parts.empty() || ready_parts.back().partition_id != partition_id;
        const time_t previous_time = is_first_of_partition ? 0 : ready_parts.back().time;
        ready_parts.push_back(ReadyPart{
            .partition_id = partition_id,
            .part = part,
            .rows = part->rows_count,
            .bytes = part->getBytesUncompressedOnDisk(),
            .time = std::max(previous_time, part->modification_time),
        });
    }

    std::ranges::sort(ready_parts, [](const ReadyPart & lhs, const ReadyPart & rhs)
    {
        return std::tie(lhs.time, lhs.part->info.min_block) < std::tie(rhs.time, rhs.part->info.min_block);
    });

    return ready_parts;
}

void applyBudget(
    const MergeTreeData & storage,
    const ReadBudgetPtr & budget,
    const ReadState & state,
    std::map<String, Int64> & end_block_numbers)
{
    MapWithMemoryTracking<String, Int64> allowed_block_numbers;
    SetWithMemoryTracking<String> exhausted_partitions;

    for (const auto & ready_part : getReadyPartsOldestFirst(storage, state, end_block_numbers))
    {
        if (budget->tryAccount(ready_part.rows, ready_part.bytes))
            allowed_block_numbers[ready_part.partition_id] = ready_part.part->info.max_block;
        else
            exhausted_partitions.insert(ready_part.partition_id);
    }

    for (const auto & partition_id : exhausted_partitions)
    {
        if (allowed_block_numbers.contains(partition_id))
            end_block_numbers[partition_id] = allowed_block_numbers.at(partition_id);
        else
            end_block_numbers.erase(partition_id);
    }
}

void disableProgressReport(const Pipe & pipe)
{
    for (const auto & processor : pipe.getProcessors())
        if (auto * source = dynamic_cast<ISource *>(processor.get()))
            source->setReportProgress(/*report_progress_=*/false);
}

}

ReadManager::ReadManager(ReadRoundContextPtr context_, ReadBudgetPtr budget_)
    : context(std::move(context_))
    , budget(std::move(budget_))
{
}

bool ReadManager::isReadExhausted() const
{
    return budget && budget->isExhausted();
}

ReadRound ReadManager::build(const ReadState & state, ClassifiedPartitions partitions, std::map<std::string, int64_t> safe_block_numbers) const
{
    auto end_block_numbers = std::move(safe_block_numbers);
    std::erase_if(end_block_numbers, [&](const auto & entry) { return !partitions.pending_partitions.contains(entry.first); });

    if (budget)
        applyBudget(context->storage, budget, state, end_block_numbers);

    auto pipeline = buildReadRoundPipeline(*context, state, partitions, end_block_numbers);
    if (budget && pipeline.has_value())
        disableProgressReport(pipeline->pipe);

    return ReadRound{
        .pipeline = std::move(pipeline),
        .end_block_numbers = std::move(end_block_numbers),
        .partitions = std::move(partitions),
    };
}

}
