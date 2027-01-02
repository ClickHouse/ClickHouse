#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>

#include <Common/MemoryTracker.h>

#include <base/interpolate.h>

#include <limits>

namespace CurrentMetrics
{
    extern const Metric BackgroundMergesAndMutationsPoolTask;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_bytes_to_merge_at_max_space_in_pool;
    extern const MergeTreeSettingsUInt64 max_bytes_to_merge_at_min_space_in_pool;
    extern const MergeTreeSettingsUInt64 max_number_of_mutations_for_replica;
    extern const MergeTreeSettingsUInt64 merge_memory_estimate_per_source_part_column;
    extern const MergeTreeSettingsUInt64 min_unreserved_disk_space_for_merge;
    extern const MergeTreeSettingsUInt64 number_of_free_entries_in_pool_to_execute_mutation;
    extern const MergeTreeSettingsUInt64 number_of_free_entries_in_pool_to_lower_max_size_of_merge;
}

/// Do not start to merge parts, if free space is less than sum size of parts times specified coefficient.
/// This value is chosen to not allow big merges to eat all free space. Thus allowing small merges to proceed.
constexpr static double DISK_USAGE_COEFFICIENT_TO_SELECT = 2;

/// To do merge, reserve amount of space equals to sum size of parts times specified coefficient.
/// Must be strictly less than DISK_USAGE_COEFFICIENT_TO_SELECT,
/// because between selecting parts to merge and doing merge, amount of free space could have decreased.
constexpr static double DISK_USAGE_COEFFICIENT_TO_RESERVE = 1.1;

namespace CompactionStatistics
{

UInt64 estimateNeededDiskSpaceForMerge(
    const MergeTreeDataPartsVector & source_parts, const bool & account_for_deleted, time_t current_time)
{
    size_t bytes_size = 0;
    if (!current_time)
        current_time = std::time(nullptr);

    for (const MergeTreeData::DataPartPtr & part : source_parts)
    {
        /// Exclude the parts that a merge drops entirely.
        /// A part that holds rows whose TTL evaluates to the epoch is not described by its bounds:
        /// such a timestamp means "no TTL" to the machinery and is left out of the bounds, so the
        /// part still holds rows a merge has to write out even though the bounds are entirely in the past.
        const auto metadata_snapshot = part->storage.getInMemoryMetadataPtr(part->storage.getContext(), false);
        const time_t drop_ttl = part->ttl_infos.getDropTTL(metadata_snapshot->hasRowsTTL());
        if (drop_ttl && drop_ttl <= current_time && !part->ttl_infos.table_ttl.has_epoch_timestamps)
            continue;

        if (account_for_deleted)
            bytes_size += part->getExistingBytesOnDisk();
        else
            bytes_size += part->getBytesOnDisk();
    }

    return static_cast<UInt64>(static_cast<double>(bytes_size) * DISK_USAGE_COEFFICIENT_TO_RESERVE);
}

UInt64 estimateNeededDiskSpaceForMutation(const MergeTreeDataPartPtr & source_part)
{
    return static_cast<UInt64>(static_cast<double>(source_part->getBytesOnDisk()) * DISK_USAGE_COEFFICIENT_TO_RESERVE);
}

UInt64 estimateAtLeastAvailableSpace(const PartsRange & range)
{
    size_t bytes_size = 0;

    for (const auto & part : range)
        bytes_size += part.size;

    return static_cast<UInt64>(static_cast<double>(bytes_size) * DISK_USAGE_COEFFICIENT_TO_SELECT);
}

UInt64 getMaxSourcePartsBytesForMerge(const MergeTreeData & data, bool respect_min_unreserved_space)
{
    size_t scheduled_tasks_count = CurrentMetrics::values[CurrentMetrics::BackgroundMergesAndMutationsPoolTask].load(std::memory_order_relaxed);

    auto max_tasks_count = data.getContext()->getMergeMutateExecutor()->getMaxTasksCount();
    return getMaxSourcePartsBytesForMerge(data, max_tasks_count, scheduled_tasks_count, respect_min_unreserved_space);
}

UInt64 getMaxSourcePartsBytesForMerge(
    const MergeTreeData & data, size_t max_count, size_t scheduled_tasks_count, bool respect_min_unreserved_space)
{
    const auto data_settings = data.getSettings();

    /// Keep some unreserved space out of merges' reach, so that they cannot starve inserts (see #80006).
    size_t max_unreserved_free_space = data.getStoragePolicy()->getMaxUnreservedFreeSpace();
    if (respect_min_unreserved_space)
    {
        size_t space_to_protect = (*data_settings)[MergeTreeSetting::min_unreserved_disk_space_for_merge];
        max_unreserved_free_space -= std::min(max_unreserved_free_space, space_to_protect);
    }

    return getMaxSourcePartsBytesForMerge(
        /*max_count=*/max_count,
        /*scheduled_tasks_count=*/scheduled_tasks_count,
        /*max_unreserved_free_space*/max_unreserved_free_space,
        /*size_lowering_threshold=*/(*data_settings)[MergeTreeSetting::number_of_free_entries_in_pool_to_lower_max_size_of_merge],
        /*size_limit_at_min_pool_space=*/(*data_settings)[MergeTreeSetting::max_bytes_to_merge_at_min_space_in_pool],
        /*size_limit_at_max_pool_space=*/(*data_settings)[MergeTreeSetting::max_bytes_to_merge_at_max_space_in_pool]);
}

UInt64 getMaxSourcePartsBytesForMerge(
    size_t max_count,
    size_t scheduled_tasks_count,
    size_t max_unreserved_free_space,
    size_t size_lowering_threshold,
    size_t size_limit_at_min_pool_space,
    size_t size_limit_at_max_pool_space)
{
    if (scheduled_tasks_count > max_count)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Invalid argument passed to getMaxSourcePartsSize: scheduled_tasks_count = {} > max_count = {}",
            scheduled_tasks_count, max_count);
    }

    if (size_limit_at_max_pool_space == 0)
        return 0;

    size_limit_at_min_pool_space = std::min(size_limit_at_min_pool_space, size_limit_at_max_pool_space);
    size_t free_entries = max_count - scheduled_tasks_count;

    /// Always allow maximum size if one or less pool entries is busy.
    /// One entry is probably the entry where this function is executed.
    /// This will protect from bad settings.
    UInt64 max_size = 0;
    if (scheduled_tasks_count <= 1 || free_entries >= size_lowering_threshold)
    {
        max_size = size_limit_at_max_pool_space;
    }
    else
    {
        /// interpolation only possible if 0 < min <= max.
        size_limit_at_min_pool_space = std::max<size_t>(1, size_limit_at_min_pool_space);

        max_size = static_cast<UInt64>(interpolateExponential(
            static_cast<double>(size_limit_at_min_pool_space),
            static_cast<double>(size_limit_at_max_pool_space),
            static_cast<double>(free_entries) / static_cast<double>(size_lowering_threshold)));
    }

    return std::min(max_size, static_cast<UInt64>(static_cast<double>(max_unreserved_free_space) / DISK_USAGE_COEFFICIENT_TO_SELECT));
}

size_t getMaxPartsToMergeAtOnceForMemory(const MergeTreeData & data)
{
    const size_t bytes_per_source_part_column = (*data.getSettings())[MergeTreeSetting::merge_memory_estimate_per_source_part_column];
    if (bytes_per_source_part_column == 0)
        return std::numeric_limits<size_t>::max();

    const Int64 memory_limit = total_memory_tracker.getHardLimit();
    if (memory_limit <= 0)
        return std::numeric_limits<size_t>::max();

    auto metadata_snapshot = data.getInMemoryMetadataPtr(data.getContext(), false);
    size_t num_columns = metadata_snapshot->getColumns().getAllPhysical().size();
    for (const auto & projection : metadata_snapshot->getProjections())
        num_columns = std::max(num_columns, projection.metadata->getColumns().getAllPhysical().size());

    return getMaxPartsToMergeAtOnceForMemory(memory_limit, num_columns, bytes_per_source_part_column);
}

size_t getMaxPartsToMergeAtOnceForMemory(Int64 memory_limit, size_t num_columns, size_t bytes_per_source_part_column)
{
    if (memory_limit <= 0 || bytes_per_source_part_column == 0)
        return std::numeric_limits<size_t>::max();

    num_columns = std::max<size_t>(1, num_columns);

    /// Merges are background work that runs next to the queries and inserts the server is there for.
    static constexpr size_t inverse_share_of_the_limit = 16;

    /// Divide by the factors one after another instead of by their product, which could overflow for an
    /// absurdly large estimate. A merge of fewer than two parts makes no progress, so never narrow below that.
    return std::max<size_t>(
        2, static_cast<size_t>(memory_limit) / inverse_share_of_the_limit / num_columns / bytes_per_source_part_column);
}

UInt64 getMaxSourcePartBytesForMutation(const MergeTreeData & data, String * out_log_comment)
{
    const auto data_settings = data.getSettings();
    Int64 occupied = CurrentMetrics::values[CurrentMetrics::BackgroundMergesAndMutationsPoolTask].load(std::memory_order_relaxed);

    Int64 max_number_of_mutations_for_replica = (*data_settings)[MergeTreeSetting::max_number_of_mutations_for_replica];
    if (max_number_of_mutations_for_replica > 0 && occupied >= max_number_of_mutations_for_replica)
    {
        if (out_log_comment)
            *out_log_comment = fmt::format("occupied ({}) >= max_number_of_mutations_for_replica ({})", occupied, max_number_of_mutations_for_replica);

        return 0;
    }

    /// A DataPart can be stored only at a single disk. Get the maximum reservable free space at all disks.
    UInt64 disk_space = data.getStoragePolicy()->getMaxUnreservedFreeSpace();
    Int64 max_tasks_count = data.getContext()->getMergeMutateExecutor()->getMaxTasksCount();

    /// Allow mutations only if there are enough threads, otherwise, leave free threads for merges.
    Int64 number_of_free_entries_in_pool_to_execute_mutation = (*data_settings)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_mutation];
    if (occupied <= 1 || max_tasks_count - occupied >= number_of_free_entries_in_pool_to_execute_mutation)
        return static_cast<UInt64>(static_cast<double>(disk_space) / DISK_USAGE_COEFFICIENT_TO_RESERVE);

    if (out_log_comment)
        *out_log_comment = fmt::format("max_tasks_count ({}) - occupied ({}) < number_of_free_entries_in_pool_to_execute_mutation ({})", max_tasks_count, occupied, number_of_free_entries_in_pool_to_execute_mutation);

    return 0;
}

UInt64 getMaxResultPartRowsCount(const MergeTreeData & data)
{
    auto metadata_snapshot = data.getInMemoryMetadataPtr(data.getContext(), false);
    /// TODO(unique-key): support UInt64 row numbers in the dense index.
    if (metadata_snapshot->hasUniqueKey())
        return std::numeric_limits<UInt32>::max();
    const auto & secondary_indices = metadata_snapshot->getSecondaryIndices();
    /// Text index and vector similarity indexes don't support UInt64 indexes of rows.
    bool has_index_with_limit_on_rows = secondary_indices.hasType("text") || secondary_indices.hasType("vector_similarity");
    return has_index_with_limit_on_rows ? std::numeric_limits<UInt32>::max() : std::numeric_limits<UInt64>::max();
}

UInt64 estimateResultPartRowsCount(const PartsRange & parts)
{
    size_t total_rows = 0;
    for (const auto & part : parts)
        total_rows += part.rows;
    return total_rows;
}

}

}
