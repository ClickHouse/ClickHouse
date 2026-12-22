#include <Storages/MergeTree/Streaming/ReadRound/ReadState.h>
#include <Storages/MergeTree/Streaming/ReadRound/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>
#include <Storages/MergeTree/Streaming/Subscription/SubscriptionEnrichment.h>

#include <Interpreters/Streaming/Utils.h>

#include <algorithm>
#include <optional>
#include <utility>

namespace DB
{

ReadState::ReadState(const StreamSettings & stream_settings)
    : partition_cursors(cursorTreeToMergeTreeCursor(stream_settings.cursor))
{
}

void ReadState::keepCursorsOfAbsentPartitions(size_t subscriptions_count, size_t subscription_index)
{
    keep_cursors_of_absent_partitions = true;

    /// The saved cursor has the positions in all partitions of the table, but this stream reads (and reports) only its own
    /// share of them. A position in a partition of another stream would be stale here: reported after the other stream has
    /// advanced it, it would roll the merged cursor back, and the next read would read the same rows again.
    std::erase_if(partition_cursors, [&](const auto & entry)
    {
        return !partitionBelongsToSubscription(entry.first, subscriptions_count, subscription_index);
    });
}

void ReadState::startReadRound(const ClassifiedPartitions & partitions)
{
    const auto now = std::chrono::steady_clock::now();

    emitted_source_idle = false;
    reported_idle_partitions = partitions.idle_partitions;

    for (const auto & partition_id : partitions.pending_partitions)
        partition_last_read_time[partition_id] = now;
}

void ReadState::finishReadRound(const ClassifiedPartitions & partitions, const std::map<std::string, int64_t> & end_block_numbers)
{
    for (const auto & partition_id : partitions.pending_partitions)
    {
        auto & position = partition_cursors[partition_id];
        position = std::max(position, PartitionCursor{end_block_numbers.at(partition_id) + 1, -1});
    }
}

void ReadState::updatePartitionCursor(const std::string & partition, PartitionCursor cursor)
{
    partition_last_read_time[partition] = std::chrono::steady_clock::now();
    partition_cursors[partition] = cursor;
}

void ReadState::updatePartitionWatermark(const std::string & partition, Field watermark)
{
    partition_last_read_time[partition] = std::chrono::steady_clock::now();
    partition_watermarks[partition] = std::move(watermark);
}

void ReadState::updateGlobalWatermark(const Field & watermark)
{
    last_emitted_watermark = watermark;
}

void ReadState::updatePartitionSet(const ClassifiedPartitions & partitions)
{
    std::set<std::string> table_partitions;
    table_partitions.insert_range(partitions.pending_partitions);
    table_partitions.insert_range(partitions.caught_up_partitions);
    table_partitions.insert_range(partitions.idle_partitions);

    if (!keep_cursors_of_absent_partitions)
        std::erase_if(partition_cursors, [&](const auto & entry) { return !table_partitions.contains(entry.first); });
    std::erase_if(partition_last_read_time, [&](const auto & entry) { return !table_partitions.contains(entry.first); });
    std::erase_if(partition_watermarks, [&](const auto & entry) { return !table_partitions.contains(entry.first); });
    std::erase_if(reported_idle_partitions, [&](const auto & partition_id) { return !table_partitions.contains(partition_id); });

    const auto now = std::chrono::steady_clock::now();
    for (const auto & partition_id : table_partitions)
    {
        const bool added_cursor = partition_cursors.try_emplace(partition_id, PartitionCursor{}).second;
        const bool added_read_time = partition_last_read_time.try_emplace(partition_id, now).second;
        const bool added_watermark = partition_watermarks.try_emplace(partition_id, last_emitted_watermark).second;

        if (added_cursor || added_read_time || added_watermark)
            emitted_source_idle = false;
    }
}

void ReadState::markSourceIdle()
{
    emitted_source_idle = true;
}

bool ReadState::hasWork(const ClassifiedPartitions & partitions) const
{
    if (!partitions.pending_partitions.empty())
        return true;

    /// An idle partition being excluded from the watermark calculation - so global watermark may be extended.
    for (const auto & idle_partition : partitions.idle_partitions)
        if (!reported_idle_partitions.contains(idle_partition))
            return true;

    return false;
}

int64_t ReadState::calculateTimeToNextIdle(const StreamSettings & stream_settings) const
{
    const auto & watermark = stream_settings.watermark;
    const auto now = std::chrono::steady_clock::now();

    if (!watermark || watermark->idle_timeout.count() == 0 || partition_last_read_time.empty())
        return -1;

    std::optional<std::chrono::steady_clock::time_point> next_idle_time;
    for (const auto & [partition_id, last_read_time] : partition_last_read_time)
    {
        if (reported_idle_partitions.contains(partition_id))
            continue;

        const auto deadline = last_read_time + watermark->idle_timeout;
        if (!next_idle_time || deadline < *next_idle_time)
            next_idle_time = deadline;
    }

    if (!next_idle_time)
        return -1;

    const auto time_to_idle = std::chrono::ceil<std::chrono::milliseconds>(*next_idle_time - now);
    return std::max<int64_t>(0, time_to_idle.count());
}

bool ReadState::isSourceMarkedIdle() const
{
    return emitted_source_idle;
}

PartitionCursor ReadState::getPartitionCursor(const std::string & partition) const
{
    auto it = partition_cursors.find(partition);
    return it == partition_cursors.end() ? PartitionCursor{} : it->second;
}

const std::map<std::string, PartitionCursor> & ReadState::getPartitionCursors() const
{
    return partition_cursors;
}

Field ReadState::getPartitionWatermark(const std::string & partition) const
{
    auto it = partition_watermarks.find(partition);
    return it == partition_watermarks.end() ? Field{} : it->second;
}

Field ReadState::getGlobalWatermark() const
{
    return last_emitted_watermark;
}

bool ReadState::isPartitionIdle(const std::string & partition, const StreamSettings & stream_settings) const
{
    const auto now = std::chrono::steady_clock::now();

    if (!stream_settings.watermark)
        return false;

    auto it = partition_last_read_time.find(partition);
    return it != partition_last_read_time.end() && isIdleExpired(now, it->second, stream_settings.watermark);
}

}
