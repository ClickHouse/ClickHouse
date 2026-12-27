#include <Storages/MergeTree/Streaming/ReadRound/ReadState.h>
#include <Storages/MergeTree/Streaming/ReadRound/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>

#include <Interpreters/Streaming/Utils.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

namespace DB
{

ReadState::ReadState(const StreamSettings & stream_settings_)
    : stream_settings(stream_settings_)
    , partition_cursors(cursorTreeToMergeTreeCursor(stream_settings.cursor))
{
}

void ReadState::startReadRound(const ClassifiedPartitions & partitions)
{
    const auto now = std::chrono::steady_clock::now();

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
    return !partitions.pending_partitions.empty() || partitions.caught_up_partitions != last_round_active_partitions;
}

int64_t ReadState::calculateTimeToNextIdle() const
{
    const auto & time_settings = stream_settings.time;
    const auto now = std::chrono::steady_clock::now();

    if (!time_settings || time_settings->idle_timeout.count() == 0 || !last_round_active_partitions)
        return -1;

    std::optional<std::chrono::steady_clock::time_point> oldest_read_time;
    for (const auto & [partition_id, last_read_time] : partition_last_read_time)
    {
        if (!last_round_active_partitions->contains(partition_id))
            continue;

        if (!oldest_read_time || last_read_time < *oldest_read_time)
            oldest_read_time = last_read_time;
    }

    if (!oldest_read_time)
        return -1;

    /// Rounding elapsed time down rounds the remaining wait up without forming an overflowing deadline.
    const auto elapsed = std::chrono::floor<std::chrono::milliseconds>(now - *oldest_read_time);
    const auto remaining = time_settings->idle_timeout - elapsed;
    /// Limit each poll to a representable millisecond timeout and recheck on wakeup.
    return std::clamp<int64_t>(remaining.count(), 0, std::numeric_limits<int>::max());
}

bool ReadState::isSourceIdle() const
{
    return last_round_active_partitions && last_round_active_partitions->empty();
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

    if (!stream_settings.time)
        return false;

    auto it = partition_last_read_time.find(partition);
    return it != partition_last_read_time.end() && isIdleExpired(now, it->second, stream_settings.time);
}

}
