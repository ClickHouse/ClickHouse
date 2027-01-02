#pragma once

#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>
#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>

#include <Core/Streaming/Settings.h>

#include <Processors/Chunk.h>

#include <chrono>
#include <map>
#include <optional>
#include <set>

namespace DB
{

struct ClassifiedPartitions;

/// Dynamically changed state of data reading from the read round loop.
class ReadState
{
public:
    explicit ReadState(const StreamSettings & stream_settings_);

    void startReadRound(const ClassifiedPartitions & partitions);
    void finishReadRound(const ClassifiedPartitions & partitions, const std::map<std::string, int64_t> & end_block_numbers);

    void updatePartitionCursor(const std::string & partition, PartitionCursor cursor);
    void updatePartitionWatermark(const std::string & partition, Field watermark);
    void updateGlobalWatermark(const Field & watermark);
    void updatePartitionSet(const ClassifiedPartitions & partitions);

    /// Keep the positions in the partitions that are absent from the table instead of retiring them (see `updatePartitionSet`).
    /// Only the partitions read by this stream (`subscription_index` out of `subscriptions_count` parallel streams) are kept:
    /// the positions in the partitions of other streams are reported by those streams.
    void keepCursorsOfAbsentPartitions(size_t subscriptions_count, size_t subscription_index);

    [[nodiscard]] bool hasWork(const ClassifiedPartitions & partitions) const;
    [[nodiscard]] int64_t calculateTimeToNextIdle() const;
    [[nodiscard]] int64_t calculateTimeToNextProctimeWatermark() const;
    [[nodiscard]] bool isSourceIdle() const;

    [[nodiscard]] PartitionCursor getPartitionCursor(const std::string & partition) const;
    [[nodiscard]] const std::map<std::string, PartitionCursor> & getPartitionCursors() const;
    [[nodiscard]] Field getPartitionWatermark(const std::string & partition) const;
    [[nodiscard]] Field getGlobalWatermark() const;
    [[nodiscard]] bool isPartitionIdle(const std::string & partition) const;

private:
    const StreamSettings stream_settings;

    /// Read position.
    std::map<std::string, PartitionCursor> partition_cursors;
    /// The read reports a cursor that must be valid for every replica of the table, and a partition absent from this
    /// replica may only be not fetched yet. Its position is kept: forgetting it would make the next read from another
    /// replica read the partition from the beginning again.
    /// Only the positions in the partitions of this stream are kept, see `keepCursorsOfAbsentPartitions`.
    bool keep_cursors_of_absent_partitions = false;

    /// Watermarks.
    std::map<std::string, Field> partition_watermarks;
    Field last_emitted_watermark;

    /// Time.
    std::map<std::string, std::chrono::steady_clock::time_point> partition_last_read_time;
    std::optional<std::set<std::string>> last_round_active_partitions;
    std::chrono::steady_clock::time_point last_round_start_time;
};

}
