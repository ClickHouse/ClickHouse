#include <Storages/Kafka/Clients/TopicProducer.h>

#include <Storages/Kafka/Clients/Cluster.h>
#include <Storages/Kafka/Clients/PartitionProducer.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>

#include <Common/logger_useful.h>

#include <algorithm>
#include <iterator>
#include <map>
#include <optional>
#include <utility>

namespace DB::Kafka
{

using Net::Deadline;

namespace
{

/// Rough record payload size (key + value + headers) that drives the sticky
/// re-stick accounting; close enough to the wire size for a batching heuristic.
size_t approximateRecordSize(const Record & record)
{
    size_t size = 0;
    if (record.key)
        size += record.key->size();
    if (record.value)
        size += record.value->size();
    for (const auto & header : record.headers)
        size += header.key.size() + (header.value ? header.value->size() : 0);
    return size;
}

/// One partition does not wait longer than this while the other ones have work: a partition whose
/// leader is not available must not stall the rest of the topic.
constexpr std::chrono::milliseconds time_slice{100};

}

struct TopicProducer::Impl
{
    using Clock = std::chrono::steady_clock;

    Cluster & cluster;
    String topic;
    Options options;
    LoggerPtr log;
    /// Zero until the brokers have told how many partitions the topic has.
    Int32 partition_count = 0;
    /// When the brokers were asked about it for the last time, after they had told it once.
    Clock::time_point partition_count_checked_at{};
    /// The records that were accepted before that: they cannot be routed yet.
    std::vector<Record> unrouted;
    /// When the oldest of them was accepted.
    Clock::time_point unrouted_since{};
    /// When the brokers were asked about the topic for the first time.
    std::optional<Clock::time_point> topic_requested_at;
    /// The brokers are not asked about the topic again before this time.
    Clock::time_point retry_at{};
    /// Why the partitions of the topic are not known yet: what the last attempt to ask the brokers failed with.
    String last_error;
    /// Lazily created, one per partition that ever received a record.
    /// PartitionProducer is neither copyable nor movable; try_emplace
    /// constructs it in place inside the map node.
    std::map<Int32, PartitionProducer> producers;
    /// The partition that a round of `run` starts with: the one that the previous call did not get to.
    Int32 round_start = 0;
    StickyPartitioner sticky;
    size_t sticky_bytes_since_stick = 0;
    /// Acks drained from the per-partition producers and not returned yet;
    /// kept here so a throwing poll()/flush() loses nothing — the next call
    /// returns them.
    std::vector<Ack> collected;

    Impl(Cluster & cluster_, String topic_, Options options_)
        : cluster(cluster_)
        , topic(std::move(topic_))
        , options(options_)
        , log(cluster.getLogger())
    {
        /// Otherwise the records would wait for a topic that never appears, until they time out.
        if (cluster.isTopicExcluded(topic))
            throw Exception(
                ErrorKind::Config,
                "Topic '{}' is in the list of excluded topics (`topic.blacklist`), nothing can be written to it",
                topic);
    }

    /// The time for a step that works for the records that wait for the partitions of the topic (a request,
    /// a pause): not longer than the oldest of them can wait. Whether they are too old is checked between
    /// the steps, so a step that went on after that moment would keep the error from the caller for as
    /// long as its own timeout: 30 seconds for a broker that takes a connection and does not answer.
    [[nodiscard]] std::chrono::milliseconds withinDeliveryTimeout(std::chrono::milliseconds timeout) const
    {
        if (!options.delivery_timeout)
            return timeout;
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(unrouted_since + *options.delivery_timeout - Clock::now());
        return std::min(timeout, std::max(left, std::chrono::milliseconds::zero()));
    }

    /// Whether the records that wait for the partitions of the topic cannot wait any longer.
    [[nodiscard]] bool deliveryTimeIsOver() const
    {
        return options.delivery_timeout && Clock::now() - unrouted_since >= *options.delivery_timeout;
    }

    /// Asks the brokers how many partitions the topic has.
    [[nodiscard]] Int32 requestPartitionCount(const Deadline & deadline)
    {
        cluster.refreshMetadata({topic}, options.allow_auto_create_topics, /* tolerate_topic_errors = */ false, deadline);
        const auto metadata = cluster.cachedTopic(topic);
        /// A topic that is being created has no partitions in the first answers.
        if (!metadata || metadata->partitions.empty())
            throw Exception(BrokerCode{BrokerError::UNKNOWN_TOPIC_OR_PARTITION}, "Topic '{}' has no partitions", topic);
        return static_cast<Int32>(metadata->partitions.size());
    }

    /// A topic can get more partitions while its producer lives, and the new ones have to get their part
    /// of the records. So the brokers are asked about the partitions again when their answer is older than
    /// `metadata_max_age` (`topic.metadata.refresh.interval.ms` and `metadata.max.age.ms` of librdkafka).
    /// The records do not depend on the answer: while the brokers do not give it, the records go to the
    /// partitions that are known, and the brokers are asked once more after the same time.
    void refreshPartitionCount()
    {
        /// Nothing has been sent yet: the first records find out the partitions themselves.
        if (partition_count == 0)
            return;
        const auto now = Clock::now();
        if (now - partition_count_checked_at < cluster.getConfig().metadata_max_age)
            return;
        partition_count_checked_at = now;

        /// The request is not what the records wait for, so it gets the time of one connection, not more:
        /// a broker that does not answer in that time is not going to tell anything now.
        auto timeout = std::min(cluster.getConfig().connect_timeout, cluster.getConfig().request_timeout);
        if (options.delivery_timeout)
            timeout = std::min(timeout, *options.delivery_timeout);

        Int32 count = 0;
        try
        {
            count = requestPartitionCount(Deadline::after(timeout));
        }
        catch (const Exception & e)
        {
            /// An error that another attempt cannot fix is not about the new partitions only,
            /// and a cancelled query is not an error of the request.
            if (e.getKind() != ErrorKind::Timeout && !e.isRetriable())
                throw;
            LOG_DEBUG(
                log,
                "Topic '{}': cannot find out whether the topic has new partitions: {}; the records go to the {} partition(s) "
                "that are known",
                topic,
                e.message(),
                partition_count);
            return;
        }

        if (count != partition_count)
        {
            LOG_DEBUG(log, "Topic '{}' has {} partition(s) now, it had {}", topic, count, partition_count);
            partition_count = count;
        }
    }

    /// The records that wait for the partitions of the topic are given up.
    size_t dropUnrouted()
    {
        const size_t records = unrouted.size();
        unrouted.clear();
        return records;
    }

    [[noreturn]] void throwPartitionsNotKnown() const
    {
        throw Exception(
            ErrorKind::Timeout,
            "Producing to topic '{}' is not finished in time: its partitions are not known ({})",
            topic,
            last_error);
    }

    /// Finds out the partitions of the topic and routes the records that waited for them.
    /// While the brokers are not reachable or do not know the topic, the records wait, like the
    /// batches of a partition wait for its leader: not longer than `delivery_timeout`, and for a
    /// topic that the brokers do not know, not longer than `topic_propagation_timeout`.
    void resolve(const Deadline & deadline)
    {
        while (partition_count == 0)
        {
            const auto now = Clock::now();
            if (options.delivery_timeout && now - unrouted_since >= *options.delivery_timeout)
                throw Exception(
                    ErrorKind::Connection,
                    "Cannot deliver {} record(s) to topic '{}' in {} ms{}",
                    dropUnrouted(),
                    topic,
                    options.delivery_timeout->count(),
                    last_error.empty() ? String{} : ": " + last_error);

            if (now < retry_at)
            {
                const auto pause = withinDeliveryTimeout(std::chrono::ceil<std::chrono::milliseconds>(retry_at - now));
                cluster.backoff(deadline.remainingClamped(pause), Deadline::never());
                /// The pause ended before its time either because the time of the caller is over, or because
                /// the records cannot wait any longer: the next pass gives them up.
                if (Clock::now() < retry_at && deadline.expired())
                    throwPartitionsNotKnown();
                continue;
            }

            const auto attempt_started = Clock::now();
            try
            {
                if (!topic_requested_at)
                    topic_requested_at = attempt_started;
                partition_count
                    = requestPartitionCount(Deadline::after(withinDeliveryTimeout(cluster.getConfig().request_timeout)));
                partition_count_checked_at = Clock::now();
            }
            catch (const Exception & e)
            {
                if (e.getKind() == ErrorKind::Wakeup)
                    throw;

                const bool unknown_topic
                    = e.getKind() == ErrorKind::Broker && e.getBrokerCode() == BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
                if (unknown_topic && Clock::now() - *topic_requested_at >= options.topic_propagation_timeout)
                    throw Exception(
                        BrokerCode{BrokerError::UNKNOWN_TOPIC_OR_PARTITION},
                        "Cannot deliver {} record(s): topic '{}' does not exist",
                        dropUnrouted(),
                        topic);

                if (e.getKind() != ErrorKind::Timeout && !e.isRetriable())
                {
                    /// Another attempt cannot fix it.
                    dropUnrouted();
                    throw;
                }

                /// An attempt that ends by a timeout at the moment when the records cannot wait any longer was
                /// stopped by the producer, see `withinDeliveryTimeout` and `deliveryFailureReason`.
                last_error = deliveryFailureReason(
                    last_error, e, e.getKind() == ErrorKind::Timeout && deliveryTimeIsOver(), Clock::now() - attempt_started);
                retry_at = Clock::now() + options.retry_backoff;
                LOG_DEBUG(
                    log,
                    "Topic '{}': {}; {} record(s) wait for the partitions of the topic, the next attempt is in {} ms",
                    topic,
                    e.message(),
                    unrouted.size(),
                    options.retry_backoff.count());
                /// Not only the pause ends at the deadline of the caller: the attempts do as well.
                if (deadline.expired())
                    throwPartitionsNotKnown();
            }
        }

        route(std::exchange(unrouted, {}), unrouted_since);
    }

    [[nodiscard]] PartitionProducer::Options partitionOptions() const
    {
        PartitionProducer::Options mapped;
        mapped.acks = options.acks;
        mapped.max_in_flight = options.max_in_flight;
        mapped.max_batch_bytes = options.max_batch_bytes;
        mapped.compression = options.compression;
        mapped.compression_level = options.compression_level;
        mapped.delivery_timeout = options.delivery_timeout;
        mapped.retry_backoff = options.retry_backoff;
        mapped.max_retries = options.max_retries;
        mapped.ack_timeout = options.ack_timeout;
        mapped.collect_acks = options.collect_acks;
        return mapped;
    }

    PartitionProducer & producerFor(Int32 partition)
    {
        const auto it = producers.find(partition);
        if (it != producers.end())
            return it->second;
        return producers.try_emplace(partition, cluster, TopicPartition{topic, partition}, partitionOptions()).first->second;
    }

    void collect(Int32 partition, const std::vector<PartitionProducer::Ack> & acks)
    {
        for (const auto & ack : acks)
            collected.push_back({partition, ack.base_offset, ack.log_append_time_ms, ack.record_count});
    }

    static bool isDone(const PartitionProducer & producer, bool until_acknowledged)
    {
        return producer.queued() == 0 && (!until_acknowledged || producer.inFlight() == 0);
    }

    /// Lets every partition work until all of them are done or the deadline expires. A partition
    /// that cannot finish gets a slice of time in a round, so the other ones go on.
    void run(const Deadline & deadline, bool until_acknowledged)
    {
        if (!unrouted.empty())
            resolve(deadline);

        /// A call makes at least one step, also when it has no time at all.
        bool stepped = false;
        while (true)
        {
            size_t unfinished = 0;
            /// A partition that has nothing to do and cannot wait for it either: another round
            /// would not give it anything.
            bool cannot_wait = false;
            bool out_of_time = false;
            String last_timeout;

            /// The round starts where the previous call stopped, so that every partition gets its
            /// turn, also when one of them takes all the time of a call.
            auto it = producers.lower_bound(round_start);
            for (size_t visited = 0; visited < producers.size(); ++visited, ++it)
            {
                if (it == producers.end())
                    it = producers.begin();
                const Int32 partition = it->first;
                auto & producer = it->second;

                if (isDone(producer, until_acknowledged))
                {
                    if (until_acknowledged)
                        collect(partition, producer.poll());
                    continue;
                }

                /// The time of the call is over. A step is not cut short by it: connecting to a leader
                /// that does not answer takes as long as the connection timeout. So the partitions
                /// that are left wait for the next call, and the caller gets the control back after
                /// one such step, not after one for every partition: it has a query to cancel.
                if (stepped && deadline.expired())
                {
                    round_start = partition;
                    out_of_time = true;
                    break;
                }
                stepped = true;

                const auto slice = deadline.remainingClamped(time_slice);
                const auto started = std::chrono::steady_clock::now();
                try
                {
                    if (until_acknowledged)
                        collect(partition, producer.flush(slice));
                    else
                        producer.pump(slice);
                }
                catch (const Exception & e)
                {
                    /// The acknowledgements that the partition has collected are returned by its next call.
                    if (e.getKind() != ErrorKind::Timeout)
                        throw;
                    ++unfinished;
                    last_timeout = e.message();
                    if (std::chrono::steady_clock::now() - started < slice)
                        cannot_wait = true;
                }
            }

            if (out_of_time)
            {
                unfinished = static_cast<size_t>(
                    std::ranges::count_if(producers, [&](const auto & entry) { return !isDone(entry.second, until_acknowledged); }));
                if (last_timeout.empty())
                    last_timeout = "the time of the call is over";
            }

            if (!unfinished)
                return;
            if (out_of_time || cannot_wait || deadline.expired())
                throw Exception(
                    ErrorKind::Timeout,
                    "Producing to topic '{}' is not finished in time for {} partition(s): {}",
                    topic,
                    unfinished,
                    last_timeout);
        }
    }

    /// Gives the records to the producers of their partitions.
    void route(std::vector<Record> records, Clock::time_point accepted_at)
    {
        /// Re-stick only between the calls, so one call's records without
        /// a partition of their own stay on one partition (they batch
        /// together); once the accumulated data exceeds max_batch_bytes, the
        /// NEXT call picks a fresh sticky partition.
        if (sticky_bytes_since_stick > options.max_batch_bytes)
        {
            sticky.reset();
            sticky_bytes_since_stick = 0;
        }

        /// Group by target partition, preserving the record order per group.
        std::map<Int32, std::vector<Record>> groups;
        for (auto & record : records)
        {
            Int32 partition = 0;
            if (const auto chosen = choosePartition(options.partitioner, record.key, partition_count))
            {
                partition = *chosen;
            }
            else
            {
                partition = sticky.partition(partition_count);
                sticky_bytes_since_stick += approximateRecordSize(record);
            }
            groups[partition].push_back(std::move(record));
        }

        for (const auto & [partition, group] : groups)
            producerFor(partition).enqueue(group, accepted_at);
    }

    void send(std::vector<Record> records, std::chrono::milliseconds timeout)
    {
        if (records.empty())
            return;

        const auto deadline = Deadline::after(timeout);
        const auto accepted_at = Clock::now();

        /// All records are accepted before anything of the brokers can fail or time out: the caller never
        /// has to find out which part of them was taken. An exception that is not of the client (there is
        /// no memory for the batches) is another matter: it ends the work of the caller, an `INSERT`, in
        /// the middle, with a part of the records taken, and the producer is not used after it.
        if (partition_count == 0)
        {
            if (unrouted.empty())
            {
                unrouted_since = accepted_at;
                /// What the brokers failed with before, and the pause after it, are about the records that
                /// are not here anymore.
                last_error.clear();
                retry_at = {};
            }
            unrouted.insert(unrouted.end(), std::make_move_iterator(records.begin()), std::make_move_iterator(records.end()));
        }
        else
            route(std::move(records), accepted_at);

        pump(deadline);
    }

    /// Puts the records that the producer has taken on the wire.
    void pump(const Deadline & deadline)
    {
        run(deadline, /* until_acknowledged = */ false);
        /// It is the moment for a request that the records do not need: nothing waits to be sent,
        /// so the request does not take the time of the delivery from a record that has not had an attempt.
        refreshPartitionCount();
    }

    std::vector<Ack> poll()
    {
        for (auto & [partition, producer] : producers)
            collect(partition, producer.poll());
        return std::exchange(collected, {});
    }

    std::vector<Ack> flush(std::chrono::milliseconds timeout)
    {
        run(Deadline::after(timeout), /* until_acknowledged = */ true);
        return std::exchange(collected, {});
    }

    [[nodiscard]] size_t inFlight() const
    {
        size_t total = 0;
        for (const auto & [partition, producer] : producers)
            total += producer.inFlight();
        return total;
    }

    [[nodiscard]] size_t queued() const
    {
        /// The records that wait for the partitions of the topic are going to be at least one batch.
        size_t total = unrouted.empty() ? 0 : 1;
        for (const auto & [partition, producer] : producers)
            total += producer.queued();
        return total;
    }
};

TopicProducer::TopicProducer(Client & client, String topic) : TopicProducer(client, std::move(topic), Options{})
{
}

TopicProducer::TopicProducer(Client & client, String topic, Options options)
    : impl(std::make_unique<Impl>(client.getCluster(), std::move(topic), options))
{
}

TopicProducer::TopicProducer(Cluster & cluster, String topic, Options options)
    : impl(std::make_unique<Impl>(cluster, std::move(topic), options))
{
}

TopicProducer::~TopicProducer() = default;

void TopicProducer::send(std::vector<Record> records, std::chrono::milliseconds timeout)
{
    impl->send(std::move(records), timeout);
}

void TopicProducer::pump(std::chrono::milliseconds timeout)
{
    impl->pump(Deadline::after(timeout));
}

std::vector<TopicProducer::Ack> TopicProducer::poll()
{
    return impl->poll();
}

std::vector<TopicProducer::Ack> TopicProducer::flush(std::chrono::milliseconds timeout)
{
    return impl->flush(timeout);
}

size_t TopicProducer::inFlight() const
{
    return impl->inFlight();
}

size_t TopicProducer::queued() const
{
    return impl->queued();
}

}
