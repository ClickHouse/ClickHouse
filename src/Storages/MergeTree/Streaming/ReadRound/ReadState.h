#pragma once

#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>
#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>

#include <Interpreters/Context_fwd.h>

#include <Core/Streaming/Settings.h>

#include <Processors/Chunk.h>

#include <Common/MonotonicClock.h>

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
    ReadState(const ContextPtr & context, const StreamSettings & stream_settings_, const MonotonicClock & clock_);

    void startReadRound(const ClassifiedPartitions & partitions);
    void finishReadRound(const ClassifiedPartitions & partitions, const std::map<std::string, int64_t> & end_block_numbers);

    void updatePartitionCursor(const std::string & partition, PartitionCursor cursor);
    void updatePartitionWatermark(const std::string & partition, Field watermark);
    void updateGlobalWatermark(const Field & watermark);
    void updatePartitionSet(const ClassifiedPartitions & partitions);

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
    const std::chrono::milliseconds proctime_watermark_interval;
    const MonotonicClock & clock;

    /// Read position.
    std::map<std::string, PartitionCursor> partition_cursors;

    /// Watermarks.
    std::map<std::string, Field> partition_watermarks;
    Field last_emitted_watermark;

    /// Time.
    std::map<std::string, std::chrono::system_clock::time_point> partition_last_read_time;
    std::optional<std::set<std::string>> last_round_active_partitions;
    std::chrono::system_clock::time_point last_round_start_time;
};

}
