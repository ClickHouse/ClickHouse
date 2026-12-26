#pragma once

#include <Storages/Kafka/Clients/Types.h>

namespace DB::Kafka
{

struct PartitionStatistics
{
    TopicPartition partition;
    /// Next offset after the last record returned to the caller.
    Int64 position = -1;
    /// Next offset to request from the broker.
    Int64 fetch_offset = -1;
    /// Offset in the consumer's offset store, or -1 if no commit is known.
    Int64 committed_offset = -1;
    Int64 high_watermark = -1;
    Int64 last_stable_offset = -1;
    Int64 log_start_offset = -1;
    Int32 leader = -1;
    UInt64 records_consumed = 0;
    UInt64 bytes_consumed = 0;
    size_t records_buffered = 0;
};

}
