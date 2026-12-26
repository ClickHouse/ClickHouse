#include <Storages/Kafka/Clients/PartitionReader.h>

#include <Storages/Kafka/Clients/Cluster.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>

#include <Common/logger_useful.h>

#include <algorithm>
#include <utility>

namespace DB::Kafka
{

PartitionReader::PartitionReader(Client & client_, TopicPartition tp_, Int64 start_offset_)
    : client(client_)
    , statistics{.partition = std::move(tp_), .position = start_offset_, .fetch_offset = start_offset_}
{
}

PartitionReader::PartitionReader(Client & client_, TopicPartition tp_, OffsetSpec start, std::chrono::milliseconds timeout)
    : client(client_)
    , statistics{.partition = std::move(tp_)}
{
    seek(client.listOffset(topicPartition(), start, timeout));
}

void PartitionReader::seek(Int64 offset)
{
    statistics.position = offset;
    statistics.fetch_offset = offset;
    statistics.records_buffered = 0;
    buffer.clear();
    buffer_pos = 0;
}

void PartitionReader::serve(std::vector<Record> & out, size_t max_records)
{
    while (buffer_pos < buffer.size() && out.size() < max_records)
    {
        out.push_back(std::move(buffer[buffer_pos]));
        ++buffer_pos;
        const auto & record = out.back();
        statistics.position = record.offset + 1;
        ++statistics.records_consumed;
        statistics.bytes_consumed += (record.key ? record.key->size() : 0) + (record.value ? record.value->size() : 0);
    }
    if (buffer_pos >= buffer.size())
    {
        buffer.clear();
        buffer_pos = 0;
        /// The last fetch may end past the last record (control batches,
        /// compaction gaps) — skip the dead range on the next fetch.
        statistics.position = std::max(statistics.position, statistics.fetch_offset);
    }
    statistics.records_buffered = buffer.size() - buffer_pos;
}

std::vector<Record> PartitionReader::poll(std::chrono::milliseconds max_wait, size_t max_records)
{
    std::vector<Record> out;
    if (max_records == 0)
        return out;
    serve(out, max_records);
    if (!out.empty())
        return out; // never block while data is already buffered

    /// The broker holds one fetch for `fetch_max_wait` at most and not for the time of the poll: it answers
    /// a fetch when it has `fetch_min_bytes` for it, and a partition that gets less than that during a long
    /// poll would be read only at the end of the poll. A fetch that brings nothing is sent again while
    /// the time of the poll lasts.
    /// With a `fetch_max_wait` of zero the broker does not hold a fetch at all, and the fetches would go
    /// one right after another for the whole time of the poll, every time: such a poll is one fetch.
    const auto deadline = Net::Deadline::after(max_wait);
    do
    {
        if (!fetchIntoBuffer(deadline.remainingClamped(fetch_max_wait)))
            break;
        serve(out, max_records);
    } while (out.empty() && fetch_max_wait > std::chrono::milliseconds::zero() && !deadline.expired());
    return out;
}

bool PartitionReader::hasMore() const
{
    if (buffer_pos < buffer.size())
        return true;

    /// A fetch returns the records below the high watermark, and when only the committed ones are read,
    /// below the last stable offset: the records after it belong to transactions that are not decided yet.
    Int64 end = statistics.high_watermark;
    if (statistics.last_stable_offset >= 0 && client.getCluster().getConfig().isolation_level == IsolationLevel::ReadCommitted)
        end = std::min(end, statistics.last_stable_offset);
    return position() < end;
}

bool PartitionReader::fetchIntoBuffer(std::chrono::milliseconds wait)
{
    FetchSpec spec;
    const auto & tp = topicPartition();
    spec.topic = tp.topic;
    spec.partition = tp.partition;
    spec.offset = position();
    spec.max_wait_ms = static_cast<Int32>(wait.count());
    spec.max_bytes = fetch_max_bytes;
    spec.min_bytes = fetch_min_bytes;

    /// The leader that names a replica to read from sends no records, so the fetch is repeated
    /// once, to that replica: a poll does not come back empty only because of the redirection.
    for (int attempt = 0; attempt < 2; ++attempt)
    {
        /// The choice of the replica is forgotten unless this fetch confirms it: after a fetch
        /// that throws (the replica is not reachable) the next one goes to the leader.
        const auto source = std::exchange(read_replica, std::nullopt);
        spec.read_replica = source && Clock::now() < source->expires_at ? source->node_id : -1;

        /// Margin on top of the broker-side long poll for the round trip itself.
        ++fetch_requests;
        FetchResult result;
        try
        {
            result = client.fetch(spec, wait + std::chrono::milliseconds{5'000});
        }
        catch (const Exception & e)
        {
            if (e.getKind() != ErrorKind::Wakeup)
                ++fetch_errors;
            throw;
        }

        if (result.read_replica_error != BrokerError::NONE)
        {
            ++fetch_errors;
            LOG_DEBUG(
                client.getCluster().getLogger(),
                "{}[{}]: the fetch from the replica {} was answered with {}, going back to the leader",
                tp.topic,
                tp.partition,
                spec.read_replica,
                brokerErrorName(result.read_replica_error));
            return false;
        }

        if (result.preferred_read_replica >= 0)
        {
            LOG_DEBUG(
                client.getCluster().getLogger(),
                "{}[{}]: the leader prefers the fetches to go to the replica {}",
                tp.topic,
                tp.partition,
                result.preferred_read_replica);
            read_replica
                = ReadReplica{result.preferred_read_replica, Clock::now() + client.getCluster().getConfig().metadata_max_age};
            if (result.records.empty() && attempt == 0)
                continue;
        }
        else if (spec.read_replica >= 0)
            read_replica = source;

        statistics.leader = result.leader;
        statistics.log_start_offset = result.log_start_offset;
        statistics.high_watermark = result.high_watermark;
        statistics.last_stable_offset = result.last_stable_offset;
        statistics.fetch_offset = result.next_offset;
        buffer = std::move(result.records);
        buffer_pos = 0;
        break;
    }
    return true;
}

}
