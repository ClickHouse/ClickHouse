#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <base/getThreadId.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/MemoryTracker.h>

#include <Common/logger_useful.h>

namespace CurrentMetrics
{
    extern const Metric MergeParts;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

const MergeTreePartInfo MergeListElement::FAKE_RESULT_PART_FOR_PROJECTION = {"all", 0, 0, 0};

MergeListElement::MergeListElement(
    const StorageID & table_id_, FutureMergedMutatedPartPtr future_part, const ContextPtr & context, ThreadGroupPtr thread_group_)
    : table_id{table_id_}
    , partition_id{future_part->part_info.getPartitionId()}
    , result_part_name{future_part->name}
    , result_part_path{future_part->path}
    , result_part_info{future_part->part_info}
    , num_parts{future_part->parts.size()}
    , thread_id{getThreadId()}
    , merge_type{future_part->merge_type}
    , merge_algorithm{MergeAlgorithm::Undecided}
{
    auto format_version = MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING;
    if (result_part_name != result_part_info.getPartNameV1())
        format_version = MERGE_TREE_DATA_OLD_FORMAT_VERSION;

    /// FIXME why do we need a merge list element for projection parts at all?
    bool is_fake_projection_part = future_part->part_info == FAKE_RESULT_PART_FOR_PROJECTION;

    size_t normal_parts_count = 0;
    for (const auto & source_part : future_part->parts)
    {
        if (!is_fake_projection_part && !source_part->getParentPart())
        {
            ++normal_parts_count;
            if (!result_part_info.contains(MergeTreePartInfo::fromPartName(source_part->name, format_version)))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Source part {} is not covered by result part {}", source_part->name, result_part_info.getPartNameV1());
        }

        source_part_names.emplace_back(source_part->name);
        source_part_paths.emplace_back(source_part->getDataPartStorage().getFullPath());

        total_size_bytes_compressed += source_part->getBytesOnDisk();
        total_size_bytes_uncompressed += source_part->getTotalColumnsSize().data_uncompressed;
        total_size_marks += source_part->getMarksCount();
        total_rows_count += source_part->rows_count;
    }

    if (!future_part->parts.empty())
    {
        source_data_version = future_part->parts[0]->info.getDataVersion();
        is_mutation = (result_part_info.level == future_part->parts[0]->info.level) && !is_fake_projection_part;

        const auto & part = future_part->parts[0];
        partition = part->partition.serializeToString(*part);
    }

    if (!is_fake_projection_part && is_mutation && normal_parts_count != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got {} source parts for mutation {}: {}", future_part->parts.size(),
                        result_part_info.getPartNameV1(), fmt::join(source_part_names, ", "));

    thread_group = thread_group_ ? std::move(thread_group_) : ThreadGroup::createForMergeMutate(context);
}

MergeInfo MergeListElement::getInfo() const
{
    MergeInfo res;
    res.database = table_id.getDatabaseName();
    res.table = table_id.getTableName();
    res.result_part_name = result_part_name;
    res.result_part_path = result_part_path;
    res.partition_id = partition_id;
    res.partition = partition;
    res.is_mutation = is_mutation;
    res.elapsed = watch.elapsedSeconds();
    res.progress = progress.load(std::memory_order_relaxed);
    res.num_parts = num_parts;
    res.total_size_bytes_compressed = total_size_bytes_compressed;
    res.total_size_bytes_uncompressed = total_size_bytes_uncompressed;
    res.total_size_marks = total_size_marks;
    res.total_rows_count = total_rows_count;
    res.bytes_read_uncompressed = bytes_read_uncompressed.load(std::memory_order_relaxed);
    res.bytes_written_uncompressed = bytes_written_uncompressed.load(std::memory_order_relaxed);
    res.rows_read = rows_read.load(std::memory_order_relaxed);
    res.rows_written = rows_written.load(std::memory_order_relaxed);
    res.columns_written = columns_written.load(std::memory_order_relaxed);
    res.memory_usage = getMemoryTracker().get();
    res.thread_id = thread_id.load(std::memory_order_relaxed);
    res.is_waiting_for_pool_slot = is_waiting_for_pool_slot.load(std::memory_order_relaxed);
    res.is_execution_started = is_execution_started.load(std::memory_order_relaxed);
    res.merge_type = toString(merge_type);
    res.merge_algorithm = toString(merge_algorithm.load(std::memory_order_relaxed));

    for (const auto & source_part_name : source_part_names)
        res.source_part_names.emplace_back(source_part_name);

    for (const auto & source_part_path : source_part_paths)
        res.source_part_paths.emplace_back(source_part_path);

    {
        std::lock_guard lock(projection_introspection_mutex);
        res.current_projection = current_projection;
        for (const auto & name : projections_done)
            res.projections_completed.emplace_back(name);
        for (const auto & name : projections_pending)
            res.projections_remaining.emplace_back(name);
    }
    res.current_projection_progress = current_projection_progress.load(std::memory_order_relaxed);
    res.current_projection_parts_merging = current_projection_parts_merging.load(std::memory_order_relaxed);
    res.current_projection_parts_remaining = current_projection_parts_remaining.load(std::memory_order_relaxed);

    return res;
}

void MergeListElement::setWaitingForPoolSlot(bool waiting) noexcept
{
    thread_id.store(waiting ? 0 : getThreadId(), std::memory_order_relaxed);
    is_waiting_for_pool_slot.store(waiting, std::memory_order_relaxed);
}

void MergeListElement::setAssigned() noexcept
{
    thread_id.store(0, std::memory_order_relaxed);
    is_execution_started.store(false, std::memory_order_relaxed);
}

void MergeListElement::onExecutionStart() noexcept
{
    thread_id.store(getThreadId(), std::memory_order_relaxed);
    watch.restart();
    is_execution_started.store(true, std::memory_order_relaxed);
}

const MemoryTracker & MergeListElement::getMemoryTracker() const
{
    return thread_group->memory_tracker;
}

MergeListElement::~MergeListElement()
{
    /// The part produced goes to the table; also marks the caller for an `OPTIMIZE` merging inline.
    thread_group->memory_tracker.setDriftExpected();
    setCurrentQueryMemoryDriftExpected();
}

void MergeList::onEntryCreate(const Entry & entry)
{
    CurrentMetrics::add(CurrentMetrics::MergeParts, entry->num_parts);
}

void MergeList::onEntryDestroy(const Entry & entry)
{
    CurrentMetrics::sub(CurrentMetrics::MergeParts, entry->num_parts);
}

std::optional<MergeList::CancelledMergeInfo> MergeList::cancelLargest(Int64 min_memory_bytes)
{
    std::lock_guard lock{mutex};

    MergeListElement * largest = nullptr;
    Int64 largest_memory = 0;

    for (auto & merge_element : entries)
    {
        if (merge_element.is_cancelled)
            continue;

        const Int64 mem = merge_element.getMemoryTracker().get();
        if (mem < min_memory_bytes)
            continue;

        if (!largest || mem > largest_memory)
        {
            largest = &merge_element;
            largest_memory = mem;
        }
    }

    if (!largest)
        return std::nullopt;

    largest->is_cancelled = true;
    return CancelledMergeInfo{
        .table_name = largest->table_id.getNameForLogs(),
        .result_part_name = largest->result_part_name,
        .memory_usage = largest_memory,
    };
}

}
