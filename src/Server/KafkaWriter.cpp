#if !defined(OS_WINDOWS)
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/DeduplicateInsert.h>
#include <Core/Field.h>
#include <Core/UUID.h>
#include <Functions/UUIDv7Utils.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>
#include <Interpreters/executeQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <QueryPipeline/BlockIO.h>
#include <QueryPipeline/Pipe.h>
#include <Server/KafkaLog.h>
#include <Server/KafkaWriter.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/MergeTree/InsertCommitParticipant.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/QueryScope.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/assert_cast.h>
#include <Common/escapeForFileName.h>

#include <chrono>
#include <unordered_set>

namespace CurrentMetrics
{
extern const Metric LocalThread;
extern const Metric LocalThreadActive;
extern const Metric LocalThreadScheduled;
}

namespace ProfileEvents
{
    extern const Event KafkaBrokerDuplicateBatches;
    extern const Event KafkaBrokerExpiredProducers;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int VIOLATED_CONSTRAINT;
}

static std::chrono::milliseconds cleanupInterval(const KafkaEndpoint & endpoint)
{
    return std::clamp<std::chrono::milliseconds>(endpoint.producer_expiration / 10, std::chrono::seconds(1), std::chrono::hours(1));
}

KafkaWriter::KafkaWriter(ContextPtr global_context_, KafkaLog & log_, const KafkaEndpoint & endpoint_)
    : global_context(std::move(global_context_))
    , log(log_)
    , endpoint(endpoint_)
    , pool(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled, max_inserts, /*max_free_threads_=*/0, /*queue_size_=*/0)
    , quorum_pool(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled, max_inserts, /*max_free_threads_=*/0, /*queue_size_=*/0)
{
    cleanup = global_context->getSchedulePool()->createTask(endpoint.table, "KafkaWriter::cleanup", [this]
    {
        try
        {
            removeExpiredProducers();
        }
        catch (...)
        {
            tryLogCurrentException("KafkaWriter");
        }
        cleanup->scheduleAfter(cleanupInterval(endpoint).count());
    });
    cleanup->activate();
    cleanup->scheduleAfter(cleanupInterval(endpoint).count());
}

void KafkaWriter::stop()
{
    cleanup->deactivate();
}

void KafkaWriter::removeExpiredProducers() const
{
    auto component_guard = Coordination::setCurrentComponent("KafkaWriter::removeExpiredProducers");
    const auto keeper = getKafkaKeeper(global_context, endpoint);
    const auto directory = zkutil::joinZooKeeperPath(keeper.table_path, "kafka_producers");
    Strings names;
    if (keeper.client->tryGetChildren(directory, names) != Coordination::Error::ZOK)
        return;
    constexpr size_t batch_size = 1000;
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    for (size_t begin = 0; begin < names.size(); begin += batch_size)
    {
        std::vector<String> paths;
        for (size_t i = begin; i < std::min(names.size(), begin + batch_size); ++i)
            paths.push_back(zkutil::joinZooKeeperPath(directory, names[i]));
        auto nodes = keeper.client->tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
            /// Not if the producer has just come back.
            if (nodes[i].error == Coordination::Error::ZOK && now - nodes[i].stat.mtime > endpoint.producer_expiration.count()
                && keeper.client->tryRemove(paths[i], nodes[i].stat.version) == Coordination::Error::ZOK)
                ProfileEvents::increment(ProfileEvents::KafkaBrokerExpiredProducers);
    }
}

namespace
{
constexpr Int64 ms_per_day = 86400 * 1000;

String dayPath(const KafkaKeeper & keeper)
{
    return zkutil::joinZooKeeperPath(keeper.table_path, "kafka_day");
}
}

KafkaWriter::Day KafkaWriter::getDay(const KafkaKeeper & keeper, Int64 unix_ms) const
{
    const Int64 today = unix_ms / ms_per_day;
    const auto path = dayPath(keeper);
    std::lock_guard lock(day_mutex);
    while (true)
    {
        if (cached_day.table != keeper.table_uuid || cached_day.version < 0)
        {
            String data;
            Coordination::Stat stat;
            if (!keeper.client->tryGet(path, data, &stat))
            {
                keeper.client->createIfNotExists(path, toString(today));
                continue;
            }
            cached_day = {.table = keeper.table_uuid, .number = parse<Int64>(data), .version = stat.version};
        }
        if (cached_day.number >= today)
            return cached_day;

        /// From now on nobody can commit to the previous days.
        Coordination::Stat stat;
        const auto code = keeper.client->trySet(path, toString(today), cached_day.version, &stat);
        if (code == Coordination::Error::ZOK)
        {
            cached_day.number = today;
            cached_day.version = stat.version;
            return cached_day;
        }
        if (code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
            throw Coordination::Exception::fromPath(code, path);
        cached_day = {};
    }
}

KafkaWriter::~KafkaWriter()
{
    stop();
    pool.wait();
    quorum_pool.wait();
}

/// Stores the states of the producers together with their records, and learns the block number.
class KafkaWriter::Commit : public IInsertCommitParticipant
{
public:
    Commit(String day_path_, const Day & day_, String directory_, ProducerStates states_, size_t rows_)
        : day_path(std::move(day_path_))
        , day(day_)
        , directory(std::move(directory_))
        , states(std::move(states_))
        , expected_rows(rows_)
    {
    }

    static String nodeName(const ProducerKey & producer)
    {
        return fmt::format("{}:{}:{}", escapeForFileName(producer.first.first), producer.first.second, producer.second);
    }

    void addOperations(Int64 block_number, size_t rows, Coordination::Requests & ops) override
    {
        if (rows != expected_rows)
            throw Exception(ErrorCodes::INCORRECT_DATA, "A Kafka insert of {} records was changed to a part of {}", expected_rows, rows);
        if (block_number >= kafka_blocks_per_day)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Block number {} is too large for a Kafka offset", block_number);
        block_offset = (day.number * kafka_blocks_per_day + block_number) * kafka_offsets_per_block;
        ops.push_back(zkutil::makeCheckRequest(day_path, day.version));
        for (const auto & [producer, state] : states)
        {
            const auto path = zkutil::joinZooKeeperPath(directory, nodeName(producer));
            const auto data = state.serialize(block_offset);
            if (state.version < 0)
                ops.push_back(zkutil::makeCreateRequest(path, data, zkutil::CreateMode::Persistent));
            else
                ops.push_back(zkutil::makeSetRequest(path, data, state.version));
        }
    }

    void onConflict() override { is_conflict = true; }

    const String day_path;
    const Day day;
    const String directory;
    ProducerStates states;
    const size_t expected_rows;
    Int64 block_offset = -1;
    bool is_conflict = false;
};

std::future<KafkaWriter::Result>
KafkaWriter::append(Session & session, const KafkaKey & key, const Kafka::Protocol::RecordBatch & batch, bool quorum, Int32 timeout_ms)
{
    size_t bytes = 0;
    for (const auto & record : batch.records)
    {
        bytes += (record.key ? record.key->size() : 0) + (record.value ? record.value->size() : 0);
        for (const auto & header : record.headers)
            bytes += header.key.size() + (header.value ? header.value->size() : 0);
    }

    checkKafkaAccess(session.sessionContext(), endpoint, AccessType::INSERT);

    /// Make the context here, because a session cannot be used from several threads.
    Submission submission{session.makeQueryContext(), key, &batch, bytes, timeout_ms, {}, {}, {}};
    auto result = submission.promise.get_future();
    const QueueKey queue_key{log.bucketOf(key), quorum};
    std::lock_guard lock(mutex);
    auto & queue = queues[queue_key];
    queue.submissions.push_back(std::move(submission));
    if (queue.submissions.size() >= queue.expected)
        queue.arrived.notify_one();
    if (!queue.is_active)
    {
        try
        {
            schedule(queue_key);
        }
        catch (...)
        {
            /// The queue was empty, because nobody was processing it.
            queue.submissions.pop_back();
            throw;
        }
        queue.is_active = true;
    }
    return result;
}

void KafkaWriter::schedule(const QueueKey & queue_key)
{
    (queue_key.second ? quorum_pool : pool).scheduleOrThrowOnError([this, queue_key] { run(queue_key); });
}

void KafkaWriter::failAll(Queue & queue)
{
    for (auto & submission : queue.submissions)
        submission.promise.set_exception(std::current_exception());
    queue.submissions.clear();
    queue.is_active = false;
}

KafkaWriter::Submissions KafkaWriter::takeGroup(Queue & queue)
{
    std::unique_lock lock(mutex);
    queue.arrived.wait_until(lock, queue.deadline, [&] { return queue.submissions.size() >= queue.expected; });
    try
    {
        size_t count = 0;
        size_t records = 0;
        size_t bytes = 0;
        for (const auto & submission : queue.submissions)
        {
            records += submission.batch->records.size();
            bytes += submission.bytes;
            if (count && (records > max_insert_records || bytes > max_insert_bytes))
                break;
            ++count;
        }
        Submissions group;
        group.reserve(count);
        for (; count; --count)
        {
            group.push_back(std::move(queue.submissions.front()));
            queue.submissions.pop_front();
        }
        return group;
    }
    catch (...)
    {
        failAll(queue);
        return {};
    }
}

void KafkaWriter::run(const QueueKey & queue_key)
{
    Queue * queue;
    {
        std::lock_guard lock(mutex);
        queue = &queues.at(queue_key);
    }
    auto group = takeGroup(*queue);
    if (group.empty())
        return;

    const auto start = std::chrono::steady_clock::now();
    insert(queue_key, queue->producers, group);
    const auto end = std::chrono::steady_clock::now();
    {
        /// Before the producers get their answers, or their next batches would be counted twice.
        std::lock_guard lock(mutex);
        queue->expected = group.size() + queue->submissions.size();
        queue->deadline = end + std::min<std::chrono::steady_clock::duration>((end - start) / max_wait_divisor, max_wait);
    }
    for (auto & submission : group)
    {
        if (submission.exception)
            submission.promise.set_exception(submission.exception);
        else
            submission.promise.set_value(submission.result);
    }

    std::lock_guard lock(mutex);
    if (queue->submissions.empty())
    {
        queue->is_active = false;
        return;
    }
    try
    {
        schedule(queue_key);
    }
    catch (...)
    {
        failAll(*queue);
    }
}

void KafkaWriter::insert(const QueueKey & queue_key, ProducerCache & cache, std::span<Submission> submissions) const
{
    bool can_be_stored = false;
    try
    {
        constexpr size_t max_attempts = 10;
        for (size_t attempt = 0; attempt < max_attempts; ++attempt)
            if (tryInsert(queue_key, cache, submissions, can_be_stored))
                return;
        throw Exception(ErrorCodes::INCORRECT_DATA, "Other replicas keep changing the state of the same Kafka producers");
    }
    catch (...)
    {
        /// Some of the states may have changed.
        cache.states.clear();
        /// Find the batches that violate a constraint, the others are not to blame.
        /// If it is a constraint of another table, behind a materialized view, the batches are stored already.
        if (submissions.size() > 1 && !can_be_stored && getCurrentExceptionCode() == ErrorCodes::VIOLATED_CONSTRAINT)
        {
            insert(queue_key, cache, submissions.first(submissions.size() / 2));
            insert(queue_key, cache, submissions.subspan(submissions.size() / 2));
            return;
        }
        for (auto & submission : submissions)
            submission.exception = std::current_exception();
    }
}

bool KafkaWriter::tryInsert(
    const QueueKey & queue_key, ProducerCache & producer_cache, std::span<Submission> submissions, bool & can_be_stored) const
{
    auto component_guard = Coordination::setCurrentComponent("KafkaWriter::tryInsert");
    const auto & [bucket, quorum] = queue_key;
    const auto keeper = getKafkaKeeper(submissions.front().query_context, endpoint);
    const auto directory = zkutil::joinZooKeeperPath(keeper.table_path, "kafka_producers");
    const auto now = std::chrono::steady_clock::now();
    if (producer_cache.table != keeper.table_uuid || now - producer_cache.created > endpoint.producer_expiration / 2)
        producer_cache = {.table = keeper.table_uuid, .states = {}, .created = now};
    auto & cache = producer_cache.states;

    /// A batch that waits for its quorum can be withdrawn. Until that is known, nothing may be stored after it.
    SetWithMemoryTracking<ProducerKey> undecided;
    /// Read the states that are not in the cache.
    const auto load = [&](const VectorWithMemoryTracking<ProducerKey> & producers)
    {
        if (producers.empty())
            return;
        std::vector<String> paths;
        for (const auto & producer : producers)
            paths.push_back(zkutil::joinZooKeeperPath(directory, Commit::nodeName(producer)));
        /// The Keeper that this replica is connected to can be behind, and the producer may come from another replica.
        keeper.client->sync(directory);
        auto nodes = keeper.client->tryGet(paths);
        bool has_new = false;
        bool has_batches = false;
        for (size_t i = 0; i < producers.size(); ++i)
        {
            const bool exists = nodes[i].error == Coordination::Error::ZOK;
            has_new |= !exists;
            auto & state = cache[producers[i]];
            state = exists ? KafkaProducerState::parse(nodes[i].data, nodes[i].stat.version) : KafkaProducerState{};
            has_batches |= !state.batches.empty();
        }
        if (has_new)
            keeper.client->createIfNotExists(directory, "");
        if (!has_batches)
            return;

        /// After the states, and in this order, because a part moves from the first to the second.
        Strings pending;
        Strings failed;
        const auto quorum_path = zkutil::joinZooKeeperPath(keeper.table_path, "quorum");
        keeper.client->tryGetChildren(zkutil::joinZooKeeperPath(quorum_path, "parallel"), pending);
        keeper.client->tryGetChildren(zkutil::joinZooKeeperPath(quorum_path, "failed_parts"), failed);
        if (pending.empty() && failed.empty())
            return;
        const std::unordered_set<String> pending_set(pending.begin(), pending.end());
        const std::unordered_set<String> failed_set(failed.begin(), failed.end());
        for (const auto & producer : producers)
        {
            auto & state = cache[producer];
            for (size_t i = 0; i < state.batches.size(); ++i)
            {
                const Int64 position = state.batches[i].offset / kafka_offsets_per_block;
                const Int64 block = position % kafka_blocks_per_day;
                const auto partition_id = KafkaPartitionId{bucket, position / kafka_blocks_per_day}.toString();
                const auto part_name = MergeTreePartInfo(partition_id, block, block, 0).getPartNameV1();
                if (pending_set.contains(part_name))
                    undecided.insert(producer);
                else if (failed_set.contains(part_name))
                    state.withdrawFrom(i);
                else
                    continue;
                break;
            }
        }
    };

    if (cache.size() > max_cached_producers)
        cache.clear();
    SetWithMemoryTracking<ProducerKey> fresh;
    VectorWithMemoryTracking<ProducerKey> missing;
    for (const auto & submission : submissions)
    {
        ProducerKey producer{submission.key, submission.batch->producer_id};
        if (submission.batch->producer_id >= 0 && !cache.contains(producer) && fresh.insert(producer).second)
            missing.push_back(std::move(producer));
    }
    load(missing);

    VectorWithMemoryTracking<std::optional<Result>> results(submissions.size());
    VectorWithMemoryTracking<UInt32> first_ordinals(submissions.size());
    MapWithMemoryTracking<KafkaKey, UInt32> next_ordinals;
    ProducerStates changed;
    size_t rows = 0;
    for (size_t i = 0; i < submissions.size(); ++i)
    {
        const auto & batch = *submissions[i].batch;
        const auto count = static_cast<Int32>(batch.records.size());
        auto & ordinal = next_ordinals[submissions[i].key];
        if (batch.producer_id >= 0)
        {
            const ProducerKey producer{submissions[i].key, batch.producer_id};
            const auto current = [&]() -> KafkaProducerState &
            {
                auto it = changed.find(producer);
                return it == changed.end() ? cache.at(producer) : it->second;
            };
            auto verdict = current().check(batch.producer_epoch, batch.base_sequence, count);
            if (verdict.error && !changed.contains(producer) && fresh.insert(producer).second)
            {
                /// The producer may have used another replica in the meantime.
                load({producer});
                verdict = current().check(batch.producer_epoch, batch.base_sequence, count);
            }
            if (undecided.contains(producer) && !verdict.error)
                verdict = {verdict.stored ? Kafka::BrokerError::NOT_ENOUGH_REPLICAS_AFTER_APPEND : Kafka::BrokerError::NOT_ENOUGH_REPLICAS, {}};
            if (verdict.error)
            {
                results[i] = Result{.error = verdict.error};
                continue;
            }
            if (verdict.stored)
            {
                ProfileEvents::increment(ProfileEvents::KafkaBrokerDuplicateBatches);
                /// If the first attempt is in this group too, let the client repeat it once more.
                results[i] = verdict.stored->is_new ? Result{.error = Kafka::BrokerError::KAFKA_STORAGE_ERROR} : Result{.offset = verdict.stored->offset};
                continue;
            }
            changed.try_emplace(producer, current()).first->second.add(batch.producer_epoch, batch.base_sequence, count, ordinal);
        }
        first_ordinals[i] = ordinal;
        ordinal += count;
        rows += count;
    }

    for (const auto & producer : undecided)
        cache.erase(producer);

    Int64 block_offset = 0;
    if (rows)
    {
        auto query_context = Context::createCopy(submissions.front().query_context);
        query_context->makeQueryContext();
        query_context->setCurrentQueryId("");
        query_context->setSetting("async_insert", false);
        /// The batch id is unique, so this would only add nodes to Keeper.
        overrideDeduplicationSetting(false, query_context);
        query_context->setSetting("insert_deduplication_token", String{});
        /// Keep all rows in one block.
        query_context->setSetting("max_insert_block_size", UInt64{max_insert_records});
        query_context->setSetting("max_insert_block_size_bytes", UInt64{0});
        query_context->setSetting("insert_quorum_parallel", true);
        query_context->setSetting("insert_quorum", quorum ? Field("auto") : Field(UInt64{0}));
        Int32 timeout_ms = 1000;
        for (const auto & submission : submissions)
            timeout_ms = std::max(timeout_ms, std::min(submission.timeout_ms, 60000));
        query_context->setSetting("insert_quorum_timeout", UInt64(timeout_ms));
        /// The clients do not wait longer. Without Keeper their connections would pile up.
        query_context->setSetting("insert_keeper_retry_max_backoff_ms", UInt64{1000});
        query_context->setSetting("insert_keeper_max_retries", UInt64(timeout_ms / 1000 + 3));

        /// Version 7: the time prefix lets the sorting key keep neighboring blocks together, so a replay can skip granules.
        auto id = UUIDHelpers::generateV4();
        const Int64 now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        const auto day = getDay(keeper, now_ms);
        /// The clock of this server can be behind the one that has started the day.
        const Int64 unix_ms = std::max(now_ms, day.number * ms_per_day);
        UUIDv7Utils::setTimestampAndVersion(id, unix_ms);

        auto scope = QueryScope::create(query_context);
        auto io = executeQuery(
                      fmt::format(
                          "INSERT INTO {} (topic, partition_id, batch_id, ordinal, timestamp_ms, inserted_at, key, value, headers) FORMAT Native",
                          endpoint.table.getFullTableName()),
                      query_context)
                      .second;
        auto header = io.pipeline.getSharedHeader();
        checkKafkaColumns(header->getNamesAndTypesList());
        auto columns = header->cloneEmptyColumns();
        for (auto & column : columns)
            column->reserve(rows);
        const auto insert_nullable = [](IColumn & column, const std::optional<Kafka::RecordBytes> & value)
        {
            if (value)
                assert_cast<ColumnNullable &>(column).insertData(value->data(), value->size());
            else
                column.insertDefault();
        };
        auto & headers = assert_cast<ColumnArray &>(*columns[8]);
        auto & header_columns = assert_cast<ColumnTuple &>(headers.getData());
        for (size_t i = 0; i < submissions.size(); ++i)
        {
            if (results[i])
                continue;
            const auto & [topic, partition] = submissions[i].key;
            const auto & batch = *submissions[i].batch;
            UInt32 ordinal = first_ordinals[i];
            for (const auto & record : batch.records)
            {
                columns[0]->insertData(topic.data(), topic.size());
                assert_cast<ColumnInt32 &>(*columns[1]).insertValue(partition);
                assert_cast<ColumnUUID &>(*columns[2]).insertValue(id);
                assert_cast<ColumnUInt32 &>(*columns[3]).insertValue(ordinal++);
                assert_cast<ColumnInt64 &>(*columns[4]).insertValue(batch.first_timestamp + record.timestamp_delta);
                assert_cast<ColumnDecimal<DateTime64> &>(*columns[5]).insertValue(unix_ms);
                insert_nullable(*columns[6], record.key);
                insert_nullable(*columns[7], record.value);
                for (const auto & item : record.headers)
                {
                    header_columns.getColumn(0).insertData(item.key.data(), item.key.size());
                    insert_nullable(header_columns.getColumn(1), item.value);
                    header_columns.addSize(1);
                }
                headers.getOffsets().push_back(header_columns.size());
            }
        }

        auto commit = std::make_shared<Commit>(dayPath(keeper), day, directory, std::move(changed), rows);
        Chunk chunk(std::move(columns), rows);
        chunk.getChunkInfos().add(std::make_shared<InsertCommitParticipantInfo>(keeper.table_uuid, commit));
        try
        {
            io.pipeline.complete(Pipe(std::make_shared<SourceFromSingleChunk>(std::move(header), std::move(chunk))));
            CompletedPipelineExecutor(io.pipeline).execute();
            io.onFinish();
        }
        catch (...)
        {
            io.onException();
            if (commit->is_conflict)
            {
                cache.clear();
                std::lock_guard lock(day_mutex);
                cached_day = {};
                return false;
            }
            can_be_stored = commit->block_offset >= 0;
            throw;
        }
        block_offset = commit->block_offset;
        if (block_offset < 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A Kafka insert did not commit a part");
        for (auto & [producer, state] : commit->states)
        {
            state.commit(block_offset);
            cache[producer] = std::move(state);
        }
    }
    for (size_t i = 0; i < submissions.size(); ++i)
        submissions[i].result = results[i] ? *results[i] : Result{.offset = block_offset + first_ordinals[i]};
    return true;
}
}
#endif
