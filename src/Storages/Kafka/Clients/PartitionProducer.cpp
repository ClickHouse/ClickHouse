#include <Storages/Kafka/Clients/PartitionProducer.h>

#include <Storages/Kafka/Clients/Cluster.h>
#include <Storages/Kafka/Clients/Net/Transport.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>

#include <Common/logger_useful.h>

#include <algorithm>
#include <deque>
#include <limits>

namespace DB::Kafka
{

using Net::Deadline;

struct PartitionProducer::Impl
{
    using Clock = std::chrono::steady_clock;

    Impl(Cluster & cluster_, TopicPartition tp_, Options options_)
        : cluster(cluster_)
        , tp(std::move(tp_))
        , options(options_)
        , log(cluster.getLogger())
    {
        if (options.acks != -1 && options.acks != 0 && options.acks != 1)
            throw Exception(ErrorKind::Config, "Acks must be -1, 0 or 1");
        if (options.max_in_flight == 0)
            throw Exception(ErrorKind::Config, "Option max_in_flight must be at least 1");
        if (options.ack_timeout
            && (options.ack_timeout->count() <= 0 || options.ack_timeout->count() > std::numeric_limits<Int32>::max()))
            throw Exception(ErrorKind::Config, "Option ack_timeout must be a positive number of milliseconds that fits into Int32");
    }

    /// An accepted batch: the encoded records of one produce request.
    struct Batch
    {
        /// The order of acceptance.
        UInt64 sequence = 0;
        String blob;
        size_t record_count = 0;
        Clock::time_point accepted_at{};
        /// How many times the batch was on the wire and was not acknowledged.
        size_t failed_attempts = 0;
    };

    struct InFlight
    {
        Batch batch;
        BrokerConnection::PendingResponse response;
        Clock::time_point sent_at{};
    };

    Cluster & cluster;
    TopicPartition tp;
    Options options;
    LoggerPtr log;

    std::optional<Cluster::Lease> lease;
    /// The batches that are not on the wire, ordered by `sequence`: the ones that have to be sent
    /// again are in front of the ones that were never sent.
    std::deque<Batch> unsent;
    /// The batches that wait for an acknowledgement, in the order they were sent on the connection.
    std::deque<InFlight> in_flight;
    std::vector<Ack> acks;
    UInt64 next_sequence = 0;

    /// Nothing is sent before this time: a batch failed, and the next attempt waits.
    Clock::time_point retry_at{};
    /// The partition leader may have moved: the connection is replaced as soon as nothing is in flight on it.
    bool reconnect = false;
    /// What made the producer send a batch again the last time, and when: for the messages about the batches
    /// that are not delivered.
    String last_error;
    Clock::time_point last_error_at{};

    /// When the oldest batch was accepted, if there is a batch.
    [[nodiscard]] std::optional<Clock::time_point> oldestAcceptedAt() const
    {
        std::optional<Clock::time_point> oldest;
        if (!unsent.empty())
            oldest = unsent.front().accepted_at;
        for (const auto & entry : in_flight)
            if (!oldest || entry.batch.accepted_at < *oldest)
                oldest = entry.batch.accepted_at;
        return oldest;
    }

    /// The time for a step that works for the batches (a connection, a request, a wait): not longer than
    /// the oldest batch can wait. Whether a batch is too old is checked between the steps, so a step that
    /// went on after that moment would keep the error from the caller for as long as its own timeout:
    /// 30 seconds for a broker that takes a connection and does not answer.
    [[nodiscard]] std::chrono::milliseconds withinDeliveryTimeout(std::chrono::milliseconds timeout) const
    {
        const auto oldest = oldestAcceptedAt();
        if (!oldest || !options.delivery_timeout)
            return timeout;
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(*oldest + *options.delivery_timeout - Clock::now());
        return std::min(timeout, std::max(left, std::chrono::milliseconds::zero()));
    }

    /// Whether the oldest batch cannot wait any longer.
    [[nodiscard]] bool deliveryTimeIsOver() const
    {
        const auto oldest = oldestAcceptedAt();
        return oldest && options.delivery_timeout && Clock::now() - *oldest >= *options.delivery_timeout;
    }

    void rememberError(String message)
    {
        last_error = std::move(message);
        last_error_at = Clock::now();
    }

    /// The last error, if it is about the batches that wait now. An error from before the oldest of them was
    /// accepted is one that the producer got over: the batches of that time are delivered, and it does not
    /// tell what stops the ones that came later.
    [[nodiscard]] String errorOfTheBatches() const
    {
        const auto oldest = oldestAcceptedAt();
        if (!oldest || last_error_at < *oldest)
            return {};
        return last_error;
    }

    [[nodiscard]] Deadline connectDeadline() const { return Deadline::after(withinDeliveryTimeout(cluster.getConfig().connect_timeout)); }
    [[nodiscard]] Deadline requestDeadline() const { return Deadline::after(withinDeliveryTimeout(cluster.getConfig().request_timeout)); }

    /// The time to read an answer of the broker that has already arrived. It tells what happened to a batch
    /// while the batch could wait, however old the batches are by now, so the read has a moment also after
    /// that: the 100 ms that librdkafka gives to a message that has timed out.
    [[nodiscard]] Deadline arrivedAnswerDeadline() const
    {
        static constexpr std::chrono::milliseconds grace{100};
        return Deadline::after(std::max(withinDeliveryTimeout(cluster.getConfig().request_timeout), grace));
    }

    /// How long the broker may wait for the replicas before it answers with an error.
    [[nodiscard]] std::chrono::milliseconds brokerTimeout() const
    {
        if (options.ack_timeout)
            return *options.ack_timeout;
        return std::clamp(cluster.getConfig().request_timeout, std::chrono::milliseconds{1'000}, std::chrono::milliseconds{30'000});
    }

    BrokerConnection & connection()
    {
        if (!lease)
            throw Exception(ErrorKind::Connection, "Producer has no connection");
        return **lease;
    }

    /// Puts a batch that was on the wire back into the queue.
    void requeue(Batch && batch)
    {
        ++batch.failed_attempts;
        const auto it = std::lower_bound(
            unsent.begin(), unsent.end(), batch.sequence, [](const Batch & lhs, UInt64 sequence) { return lhs.sequence < sequence; });
        unsent.insert(it, std::move(batch));
    }

    /// The acknowledgements of the batches in flight are not going to be read: they are sent again.
    void dropConnection()
    {
        for (auto & entry : in_flight)
            requeue(std::move(entry.batch));
        in_flight.clear();
        lease.reset();
        reconnect = false;
    }

    void connect()
    {
        const auto leader = cluster.leaderFor(tp, requestDeadline());
        lease.emplace(cluster.acquire(leader.node_id, leader.address, connectDeadline()));
        if (options.compression == Compression::Zstd
            && connection().negotiateVersion(
                   Protocol::APIKey::Produce, Protocol::ProduceRequest::min_version, Protocol::ProduceRequest::max_version)
                < Protocol::produce_zstd_min_version)
            throw Exception(
                ErrorKind::NotSupported, "The broker is too old for the zstd compression (it requires Produce v7, Kafka 2.1)");
    }

    /// Waits for `time`, but not longer than the deadline, and not longer than the oldest batch can wait.
    void waitUntil(Clock::time_point time, const Deadline & deadline) const
    {
        const auto now = Clock::now();
        if (now >= time)
            return;
        const auto pause = withinDeliveryTimeout(
            std::chrono::duration_cast<std::chrono::milliseconds>(time - now) + std::chrono::milliseconds{1});
        cluster.backoff(deadline.remainingClamped(pause), Deadline::never());
    }

    /// Returns true when the error is final and has to be thrown to the caller. Otherwise the
    /// batches that were in flight are queued again, and the next attempt is scheduled.
    bool handleFailure(const Exception & e, Clock::duration lasted)
    {
        const bool retriable = e.getKind() == ErrorKind::Timeout || e.isRetriable();
        if (e.getKind() == ErrorKind::Wakeup || !retriable)
        {
            if (lease && connection().isPoisoned())
                dropConnection();
            return true;
        }

        /// A step that ends by a timeout at the moment when the oldest batch cannot wait any longer was stopped
        /// by the producer, see `withinDeliveryTimeout` and `deliveryFailureReason`.
        const bool stopped = e.getKind() == ErrorKind::Timeout && deliveryTimeIsOver();
        const String known = errorOfTheBatches();
        String reason = deliveryFailureReason(known, e, stopped, lasted);
        if (stopped && !known.empty())
            last_error = std::move(reason); /// It is the reason of the earlier attempt, and of its time.
        else
            rememberError(std::move(reason));
        const size_t was_in_flight = in_flight.size();
        dropConnection();
        cluster.invalidateTopic(tp.topic);
        retry_at = Clock::now() + options.retry_backoff;
        LOG_DEBUG(
            log,
            "Produce to {}[{}]: {}; {} batch(es) that were in flight and {} queued one(s) are going to be sent in {} ms",
            tp.topic,
            tp.partition,
            e.message(),
            was_in_flight,
            unsent.size() - was_in_flight,
            options.retry_backoff.count());
        return false;
    }

    /// Throws the final error if a batch cannot be delivered: it is too old, or it was sent too many times.
    void checkLimits()
    {
        String reason;
        if (deliveryTimeIsOver())
            reason = fmt::format("in {} ms", options.delivery_timeout->count());
        else if (std::ranges::any_of(unsent, [&](const Batch & batch) { return batch.failed_attempts > options.max_retries; }))
            reason = fmt::format("in {} attempt(s)", options.max_retries + 1);
        else
            return;

        size_t records = 0;
        for (const auto & batch : unsent)
            records += batch.record_count;
        for (const auto & entry : in_flight)
            records += entry.batch.record_count;
        const size_t batches = unsent.size() + in_flight.size();
        const String cause = errorOfTheBatches();

        /// The batches accepted later are given up as well: the caller is going to fail anyway,
        /// and it must not find them delivered behind its back afterwards.
        unsent.clear();
        in_flight.clear();
        lease.reset();
        reconnect = false;

        throw Exception(
            ErrorKind::Connection,
            "Cannot deliver {} record(s) in {} batch(es) to {}[{}] {}{}",
            records,
            batches,
            tp.topic,
            tp.partition,
            reason,
            cause.empty() ? String{} : ": " + cause);
    }

    /// Receive the oldest acknowledgement, waiting for it not longer than the deadline.
    /// Returns false if there is nothing to receive and the transport cannot wait for it.
    bool receiveOne(const Deadline & deadline)
    {
        auto & front = in_flight.front();

        /// The broker answers in `brokerTimeout` at the latest, with an error if it has to. Silence
        /// for much longer means that the connection is dead.
        const auto response_timeout = brokerTimeout() + cluster.getConfig().request_timeout;
        const auto response_deadline = front.sent_at + response_timeout;

        std::optional<Deadline> receive_deadline;
        if (!connection().responseAvailable())
        {
            const auto now = Clock::now();
            if (now >= response_deadline)
                throw Exception(
                    ErrorKind::Connection,
                    "The broker did not answer a produce request to {}[{}] in {} ms",
                    tp.topic,
                    tp.partition,
                    response_timeout.count());

            const auto wait = withinDeliveryTimeout(deadline.remainingClamped(
                std::chrono::duration_cast<std::chrono::milliseconds>(response_deadline - now) + std::chrono::milliseconds{1}));
            auto & transport = connection().getTransport();
            if (transport.getPollFD() >= 0)
            {
                if (!Net::waitAnyReadable({&transport}, Deadline::after(wait), &cluster.getWakeupSource()))
                    return true;
            }
            else
            {
                /// A transport that cannot be polled: the receive itself waits. A timeout before
                /// the first byte of the response leaves the connection intact.
                receive_deadline = Deadline::after(wait);
            }
        }

        Protocol::ProduceResponse response;
        try
        {
            response = connection().receiveResponse<Protocol::ProduceRequest>(
                front.response, receive_deadline ? *receive_deadline : arrivedAnswerDeadline());
        }
        catch (const Exception & e)
        {
            if (e.getKind() == ErrorKind::Timeout && !connection().isPoisoned())
                return false;
            throw;
        }

        Batch batch = std::move(front.batch);
        in_flight.pop_front();

        const Protocol::ProducePartitionResponse * partition_response = nullptr;
        for (const auto & topic : response.responses)
            if (topic.name == tp.topic)
                for (const auto & part : topic.partition_responses)
                    if (part.index == tp.partition)
                        partition_response = &part;
        if (!partition_response)
            Protocol::throwProtocol("Produce response misses the requested partition");

        const Int16 code = partition_response->error_code;
        if (code == BrokerError::NONE)
        {
            if (options.collect_acks)
                acks.push_back({partition_response->base_offset, partition_response->log_append_time_ms, batch.record_count});
            return true;
        }

        auto error = [&]
        {
            return Exception(
                BrokerCode{code},
                "Produce to {}[{}] failed for a batch of {} records{}",
                tp.topic,
                tp.partition,
                batch.record_count,
                partition_response->error_message ? ": " + partition_response->error_message.value() : String{});
        };

        /// The connection stays clean (the response was fully consumed); the later batches
        /// remain drainable.
        if (!isBrokerErrorRetriable(code))
            throw error();

        rememberError(error().message());
        LOG_DEBUG(log, "{}; the batch is going to be sent again in {} ms", last_error, options.retry_backoff.count());
        requeue(std::move(batch));
        cluster.invalidateTopic(tp.topic);
        retry_at = Clock::now() + options.retry_backoff;
        reconnect = true;
        return true;
    }

    void sendNext()
    {
        /// The batch leaves the queue only when it is on the wire.
        const auto & batch = unsent.front();

        Protocol::ProduceRequest request;
        request.acks = options.acks;
        request.timeout_ms = static_cast<Int32>(brokerTimeout().count());
        Protocol::ProducePartitionData partition;
        partition.index = tp.partition;
        partition.records = batch.blob;
        request.topic_data = {{tp.topic, {partition}}};

        if (options.acks == 0)
        {
            connection().callNoResponse(request, requestDeadline());
            unsent.pop_front();
            return;
        }

        const auto response = connection().sendRequest(request, requestDeadline());
        in_flight.push_back({std::move(unsent.front()), response, Clock::now()});
        unsent.pop_front();
    }

    /// One step of progress. Waits not longer than the deadline.
    /// Returns false if it could neither do anything nor wait (see `receiveOne`).
    bool step(const Deadline & deadline)
    {
        if (!lease)
        {
            if (Clock::now() < retry_at)
                waitUntil(retry_at, deadline);
            else
                connect();
            return true;
        }

        /// The acknowledgements that have already arrived cost nothing to collect.
        if (!in_flight.empty() && connection().responseAvailable())
            return receiveOne(deadline);

        if (reconnect)
        {
            if (!in_flight.empty())
                return receiveOne(deadline);
            lease.reset();
            reconnect = false;
            return true;
        }

        if (!unsent.empty() && in_flight.size() < options.max_in_flight)
        {
            /// A broker closes a connection when a request arrives after the SASL session of the connection
            /// has expired (KIP-368). The pool of the cluster replaces such a connection when it is taken
            /// or given back, and the producer does neither: it keeps its connection from one batch to
            /// another, for as long as an `INSERT` goes on, which can be longer than a session. So it looks
            /// at the session before every batch. The acknowledgements that are on the way are read first
            /// (the broker answers what has arrived in time), and the batch goes to another connection:
            /// one of the pool whose session lasts, or a new one, which is authenticated from the start.
            /// That connection is used at once, whatever its session is: a session that is shorter than
            /// a step of the producer must not keep it connecting forever.
            if (connection().isAuthSessionExpiring())
            {
                if (!in_flight.empty())
                    return receiveOne(deadline);
                lease.reset();
                connect();
            }
            sendNext();
            return true;
        }
        if (!in_flight.empty())
            return receiveOne(deadline);
        return true;
    }

    [[nodiscard]] bool isDone(bool until_acknowledged) const { return unsent.empty() && (!until_acknowledged || in_flight.empty()); }

    /// Reads the acknowledgements that have already arrived: it takes no waiting.
    void collectArrived()
    {
        const auto no_wait = Deadline::after(std::chrono::milliseconds::zero());
        while (lease && !in_flight.empty() && connection().responseAvailable())
            if (!receiveOne(no_wait))
                break;
    }

    void run(const Deadline & deadline, bool until_acknowledged)
    {
        while (!isDone(until_acknowledged))
        {
            /// First the acknowledgements that have arrived, and only then the age of the batches: the
            /// producer may have been called the last time long ago, and a batch that was acknowledged
            /// since is not one that waits.
            auto started = Clock::now();
            try
            {
                collectArrived();
            }
            catch (const Exception & e)
            {
                if (handleFailure(e, Clock::now() - started))
                    throw;
            }

            bool can_continue = true;
            if (!isDone(until_acknowledged))
            {
                checkLimits();
                started = Clock::now();
                try
                {
                    can_continue = step(deadline);
                }
                catch (const Exception & e)
                {
                    if (handleFailure(e, Clock::now() - started))
                        throw;
                }
            }

            if (isDone(until_acknowledged))
                break;
            if (!can_continue || deadline.expired())
            {
                const String cause = errorOfTheBatches();
                throw Exception(
                    ErrorKind::Timeout,
                    "Producing to {}[{}] is not finished in time: {} batch(es) are not sent, {} are not acknowledged{}",
                    tp.topic,
                    tp.partition,
                    unsent.size(),
                    in_flight.size(),
                    cause.empty() ? String{} : " (the last error: " + cause + ")");
            }
        }
    }

    /// Split records into wire batches under max_batch_bytes.
    [[nodiscard]] std::vector<std::pair<String, size_t>> buildBlobs(const std::vector<Record> & records) const
    {
        const Int64 now_ms
            = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

        std::vector<std::pair<String, size_t>> blobs;
        VectorWithMemoryTracking<Protocol::BatchRecord> batch_records;
        std::vector<Int64> timestamps;
        size_t batch_bytes = Protocol::record_batch_header_size;

        const auto finalize = [&]
        {
            if (batch_records.empty())
                return;
            const Int64 first_timestamp = timestamps.front();
            const Int64 max_timestamp = *std::max_element(timestamps.begin(), timestamps.end());
            const size_t count = batch_records.size();
            auto batch = Protocol::RecordBatch::make(0, std::move(batch_records));
            batch.first_timestamp = first_timestamp;
            batch.max_timestamp = max_timestamp;
            blobs.emplace_back(
                Protocol::encodeBatch(batch, static_cast<Protocol::CompressionType>(options.compression), options.compression_level),
                count);
            batch_records = {};
            timestamps.clear();
            batch_bytes = Protocol::record_batch_header_size;
        };

        for (const auto & record : records)
        {
            const Int64 timestamp = record.timestamp_ms >= 0 ? record.timestamp_ms : now_ms;
            Protocol::BatchRecord wire;
            wire.key = record.key;
            wire.value = record.value;
            wire.headers = record.headers;
            /// The record is sized as it is going to be written: its offset and its timestamp are written as
            /// the differences from the first record of the batch, of a variable length (up to ten bytes for
            /// the timestamp). There is no margin for them above `max_batch_bytes`: it is the limit of the
            /// broker when `batch.size` or `message.max.bytes` are set to it. It is the size of the records
            /// before the compression, and a batch with a codec is never larger than that: the records that
            /// a codec makes larger are written without it, see `RecordBatch::encode`.
            wire.offset_delta = static_cast<Int32>(batch_records.size());
            wire.timestamp_delta = batch_records.empty() ? 0 : timestamp - timestamps.front();
            size_t wire_size = Protocol::recordWireSize(wire);
            if (!batch_records.empty() && batch_bytes + wire_size > options.max_batch_bytes)
            {
                finalize();
                /// It is the first record of the next batch.
                wire.offset_delta = 0;
                wire.timestamp_delta = 0;
                wire_size = Protocol::recordWireSize(wire);
            }
            batch_bytes += wire_size;
            batch_records.push_back(std::move(wire));
            timestamps.push_back(timestamp);
        }
        finalize();
        return blobs;
    }

    void enqueue(const std::vector<Record> & records, Clock::time_point accepted_at)
    {
        if (records.empty())
            return;
        auto blobs = buildBlobs(records);
        for (auto & [blob, record_count] : blobs)
        {
            const UInt64 sequence = next_sequence;
            ++next_sequence;
            unsent.push_back({sequence, std::move(blob), record_count, accepted_at});
        }
    }

    std::vector<Ack> flush(const Deadline & deadline)
    {
        run(deadline, /* until_acknowledged = */ true);
        return std::exchange(acks, {});
    }

    std::vector<Ack> poll()
    {
        const auto started = Clock::now();
        try
        {
            collectArrived();
        }
        catch (const Exception & e)
        {
            if (handleFailure(e, Clock::now() - started))
                throw;
        }
        return std::exchange(acks, {});
    }
};

String deliveryFailureReason(const String & reason, const Exception & error, bool stopped, std::chrono::nanoseconds lasted)
{
    if (!stopped)
        return error.message();

    /// A broker that refuses a connection does it in less than a millisecond. An attempt that was stopped
    /// after this long is one that the broker did not answer.
    static constexpr std::chrono::milliseconds noticeable{100};

    /// The same as before: there is nothing to add.
    if (reason == error.message())
        return reason;

    auto last_attempt = fmt::format(
        "the last attempt did not finish in {} ms: {}",
        std::chrono::duration_cast<std::chrono::milliseconds>(lasted).count(),
        error.message());
    if (reason.empty())
        return last_attempt;
    if (lasted < noticeable)
        return reason;
    return reason + "; " + last_attempt;
}

PartitionProducer::PartitionProducer(Client & client, TopicPartition tp) : PartitionProducer(client, std::move(tp), Options{})
{
}

PartitionProducer::PartitionProducer(Client & client, TopicPartition tp, Options options)
    : impl(std::make_unique<Impl>(client.getCluster(), std::move(tp), options))
{
}

PartitionProducer::PartitionProducer(Cluster & cluster, TopicPartition tp, Options options)
    : impl(std::make_unique<Impl>(cluster, std::move(tp), options))
{
}

PartitionProducer::~PartitionProducer() = default;

void PartitionProducer::enqueue(const std::vector<Record> & records)
{
    impl->enqueue(records, Impl::Clock::now());
}

void PartitionProducer::enqueue(const std::vector<Record> & records, std::chrono::steady_clock::time_point accepted_at)
{
    impl->enqueue(records, accepted_at);
}

void PartitionProducer::pump(std::chrono::milliseconds timeout)
{
    impl->run(Deadline::after(timeout), /* until_acknowledged = */ false);
}

void PartitionProducer::send(const std::vector<Record> & records, std::chrono::milliseconds timeout)
{
    impl->enqueue(records, Impl::Clock::now());
    impl->run(Deadline::after(timeout), /* until_acknowledged = */ false);
}

std::vector<PartitionProducer::Ack> PartitionProducer::poll()
{
    return impl->poll();
}

std::vector<PartitionProducer::Ack> PartitionProducer::flush(std::chrono::milliseconds timeout)
{
    return impl->flush(Deadline::after(timeout));
}

size_t PartitionProducer::inFlight() const
{
    return impl->in_flight.size();
}

size_t PartitionProducer::queued() const
{
    return impl->unsent.size();
}

}
