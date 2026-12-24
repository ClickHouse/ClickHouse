#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Server/Kafka/KafkaProducerState.h>
#include <Server/Kafka/KafkaTable.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>

#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <span>
#include <tuple>

namespace DB
{
class KafkaLog;
class Session;

/// Stores producer batches with one insert at a time per bucket. The batches that arrive while it is running form the next
/// insert, so the size of inserts follows the load and an idle listener adds no delay.
///
/// Batches that wait for a quorum have their own inserts, so a replica that is behind does not hold up the others.
class KafkaWriter
{
public:
    struct Result
    {
        Int16 error = 0;
        /// Of the first record.
        Int64 offset = -1;
    };

    KafkaWriter(ContextPtr global_context_, KafkaLog & log_, const KafkaEndpoint & endpoint_);
    ~KafkaWriter();

    /// Stops the background work, not the inserts.
    void stop();

    /// The future returns once the batch is stored, on a quorum of replicas if requested. An exception does not mean that it is not.
    /// The batch must be valid, and outlive the future. The caller has checked that the user can insert.
    std::future<Result> append(Session & session, const KafkaKey & key, const Kafka::Protocol::RecordBatch & batch, bool quorum, Int32 timeout_ms);

private:
    using ProducerKey = std::pair<KafkaKey, Int64>;
    using ProducerStates = MapWithMemoryTracking<ProducerKey, KafkaProducerState>;

    /// Copies of the nodes in Keeper, which can be outdated. Never has batches that can still be withdrawn.
    struct ProducerCache
    {
        UUID table = UUIDHelpers::Nil;
        ProducerStates states;
        /// Entries must not outlive their nodes: a new node starts from version 0 again.
        std::chrono::steady_clock::time_point created;
    };

    KafkaDay getDay(const KafkaKeeper & keeper, Int64 unix_ms) const;

    struct Submission
    {
        ContextMutablePtr query_context;
        KafkaKey key;
        const Kafka::Protocol::RecordBatch * batch;
        size_t bytes;
        Int32 timeout_ms;
        std::promise<Result> promise;
        /// The answer, before it is sent.
        Result result;
        std::exception_ptr exception;
    };
    using Submissions = VectorWithMemoryTracking<Submission>;

    struct Queue
    {
        DequeWithMemoryTracking<Submission> submissions;
        /// An insert is running or about to.
        bool is_active = false;
        /// The producers that were just answered usually send the next batch at once. If the next insert started without them,
        /// they would wait for a whole insert. So it waits for `expected` batches, but not longer than until `deadline`.
        size_t expected = 0;
        std::chrono::steady_clock::time_point deadline;
        std::condition_variable arrived;
        /// Only the running insert uses it.
        ProducerCache producers;
    };
    struct QueueKey
    {
        String bucket;
        /// Whether to wait for a quorum.
        bool quorum;
        /// The settings, quotas and default expressions of an insert are those of its user.
        UUID user;

        bool operator<(const QueueKey & rhs) const { return std::tie(bucket, quorum, user) < std::tie(rhs.bucket, rhs.quorum, rhs.user); }
    };

    static constexpr size_t max_insert_records = kafka_offsets_per_block;
    static constexpr size_t max_insert_bytes = 64 << 20;
    /// Those that wait for a quorum have their own threads.
    static constexpr size_t max_inserts = 64;
    /// As a part of the duration of the previous insert.
    static constexpr Int64 max_wait_divisor = 10;
    static constexpr std::chrono::milliseconds max_wait{5};
    static constexpr size_t max_cached_producers = 10000;

    class Commit;

    /// Processes one group, then schedules itself again, so that all buckets get their turn.
    void run(const QueueKey & queue_key);
    void schedule(const QueueKey & queue_key);
    /// When nobody will process them. Requires the lock.
    static void failAll(Queue & queue);
    /// Empty if there is nothing to do, then the queue is not active anymore.
    Submissions takeGroup(Queue & queue);
    /// Sets the answers of all submissions.
    void insert(const QueueKey & queue_key, ProducerCache & cache, std::span<Submission> submissions) const;
    /// Returns false if another replica has changed the state of a producer. Then nothing was stored.
    /// Sets `can_be_stored` before anything is.
    bool tryInsert(const QueueKey & queue_key, ProducerCache & cache, std::span<Submission> submissions, bool & can_be_stored) const;

    /// Removes the states of producers that have not stored anything for `producer_expiration`.
    void removeExpiredProducers() const;

    const ContextPtr global_context;
    KafkaLog & log;
    const KafkaEndpoint & endpoint;

    mutable std::mutex day_mutex;
    mutable KafkaDay cached_day;
    mutable UUID day_table = UUIDHelpers::Nil;

    std::mutex mutex;
    MapWithMemoryTracking<QueueKey, Queue> queues;
    ThreadPool pool;
    ThreadPool quorum_pool;
    BackgroundSchedulePoolTaskHolder cleanup;
};
}
