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

ReadState::ReadState(const StreamSettings & stream_settings_)
    : stream_settings(stream_settings_)
    , partition_cursors(cursorTreeToMergeTreeCursor(stream_settings.cursor))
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

    last_round_start_time = now;
    last_round_active_partitions = partitions.pending_partitions;
    last_round_active_partitions->insert_range(partitions.caught_up_partitions);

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

    const auto now = std::chrono::steady_clock::now();
    for (const auto & partition_id : table_partitions)
    {
        partition_cursors.try_emplace(partition_id, PartitionCursor{});
        partition_last_read_time.try_emplace(partition_id, now);
        partition_watermarks.try_emplace(partition_id, last_emitted_watermark);
    }
}

bool ReadState::hasWork(const ClassifiedPartitions & partitions) const
{
    return !partitions.pending_partitions.empty()
        || partitions.caught_up_partitions != last_round_active_partitions
        || calculateTimeToNextProctimeWatermark() == 0;
}

int64_t ReadState::calculateTimeToNextIdle() const
{
    const auto & time_settings = stream_settings.time;
    const auto now = std::chrono::steady_clock::now();

    if (!time_settings || !time_settings->idle_timeout || !last_round_active_partitions)
        return -1;

    std::optional<std::chrono::steady_clock::time_point> next_idle_time;
    for (const auto & [partition_id, last_read_time] : partition_last_read_time)
    {
        if (!last_round_active_partitions->contains(partition_id))
            continue;

        const auto deadline = last_read_time + *time_settings->idle_timeout;
        if (!next_idle_time || deadline < *next_idle_time)
            next_idle_time = deadline;
    }

    if (!next_idle_time)
        return -1;

    const auto time_to_idle = std::chrono::ceil<std::chrono::milliseconds>(*next_idle_time - now);
    return std::max<int64_t>(0, time_to_idle.count());
}

int64_t ReadState::calculateTimeToNextProctimeWatermark() const
{
    const auto now = std::chrono::steady_clock::now();

    if (!isProcessingTimeStream(stream_settings) || !last_round_active_partitions)
        return -1;

    const auto idle_timeout = stream_settings.time->idle_timeout.value_or(std::chrono::milliseconds(1000));
    const auto time_to_watermark = std::chrono::ceil<std::chrono::milliseconds>(last_round_start_time + idle_timeout - now);
    return std::max<int64_t>(0, time_to_watermark.count());
}

bool ReadState::isSourceIdle() const
{
    return !isProcessingTimeStream(stream_settings) && last_round_active_partitions && last_round_active_partitions->empty();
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

bool ReadState::isPartitionIdle(const std::string & partition) const
{
    const auto now = std::chrono::steady_clock::now();

    if (!isEventTimeStream(stream_settings))
        return false;

    auto it = partition_last_read_time.find(partition);
    return it != partition_last_read_time.end() && isIdleExpired(now, it->second, stream_settings.time);
}

}
