#include <Access/Common/AccessFlags.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Session.h>
#include <Server/Kafka/KafkaBlocks.h>
#include <Server/Kafka/KafkaLog.h>

#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/CurrentMemoryTracker.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <base/arithmeticOverflow.h>
#include <Common/ProfileEvents.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <algorithm>
#include <ranges>
#include <span>
#include <poll.h>

namespace ProfileEvents
{
    extern const Event KafkaProtocolFollowerResets;
    extern const Event KafkaProtocolRemovedRanges;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TABLE_IS_BEING_RESTARTED;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
}

namespace
{
/// Also the interval to notice a dropped table and a stopped server.
constexpr int follow_interval_ms = 200;
constexpr auto max_wait_for_state = std::chrono::seconds(5);
constexpr auto check_confirmed_interval = std::chrono::milliseconds(500);
/// Per bucket. History reads look each time.
constexpr auto start_check_interval = std::chrono::seconds(1);
constexpr auto max_wait_for_history_read = std::chrono::seconds(20);

String positionExpression()
{
    return fmt::format(
        "accurateCast((toInt128(toUInt16(toDate(inserted_at))) * {} + _block_number) * {} + ordinal, 'Int64')",
        kafka_blocks_per_day,
        kafka_offsets_per_block);
}

String keyCondition(const KafkaKey & key)
{
    return fmt::format("topic = {} AND partition_id = {}", quoteString(key.first), key.second);
}

std::optional<Kafka::RecordBytes> readNullable(ReadBuffer & in)
{
    bool is_null;
    readBinary(is_null, in);
    if (is_null)
        return {};
    Kafka::RecordBytes value;
    readStringBinary(value, in);
    return value;
}

void reportSkipped(const String & bucket, Int64 block)
{
    ProfileEvents::increment(ProfileEvents::KafkaProtocolRemovedRanges);
    LOG_WARNING(getLogger("KafkaLog"), "Blocks of {} from {} on were removed before newer ones, consumers skip them", bucket, block);
}
}

namespace
{
/// Consumers of many partitions must not hold up the others.
constexpr size_t max_keys_per_lock = 256;
}

KafkaLog::Waiter::~Waiter()
{
    for (auto it = keys.begin(); it != keys.end();)
    {
        std::lock_guard lock(log.mutex);
        for (size_t i = 0; i < max_keys_per_lock && it != keys.end(); ++i, ++it)
            if (const auto partition = log.partitions.find(*it); partition != log.partitions.end())
                std::erase(partition->second.waiters, this);
    }
}

void KafkaLog::Waiter::add(const VectorWithMemoryTracking<KafkaKey> & added)
{
    for (size_t begin = 0; begin < added.size(); begin += max_keys_per_lock)
    {
        const auto part = std::span(added).subspan(begin, std::min(max_keys_per_lock, added.size() - begin));
        VectorWithMemoryTracking<String> names;
        for (const auto & key : part)
            names.push_back(log.bucketOf(key));
        std::lock_guard lock(log.mutex);
        for (size_t i = 0; i < part.size(); ++i)
            if (keys.insert(part[i]).second)
                log.getPartition(part[i], names[i]).waiters.push_back(this);
    }
}

void KafkaLog::Waiter::remove(const KafkaKey & key)
{
    std::lock_guard lock(log.mutex);
    if (keys.erase(key))
        std::erase(log.partitions.at(key).waiters, this);
}

void KafkaLog::Waiter::signal(const KafkaKey * key)
{
    if (!key || changed.size() > keys.size())
    {
        any_changed = true;
        changed.clear();
    }
    else if (!any_changed)
        changed.push_back(*key);
    if (!std::exchange(signaled, true))
        condition.notify_one();
}

bool KafkaLog::Waiter::wait(Clock::time_point deadline)
{
    std::unique_lock lock(log.mutex);
    const bool result = condition.wait_until(lock, deadline, [&] { return signaled || log.stopped; });
    signaled = false;
    return result;
}

std::optional<VectorWithMemoryTracking<KafkaKey>> KafkaLog::Waiter::takeChanged()
{
    std::lock_guard lock(log.mutex);
    signaled = false;
    auto result = std::exchange(changed, {});
    if (std::exchange(any_changed, false))
        return {};
    return result;
}

KafkaLog::KafkaLog(ContextPtr global_context_, const KafkaEndpoint & endpoint_)
    : global_context(std::move(global_context_))
    , endpoint(endpoint_)
{
}

KafkaLog::~KafkaLog()
{
    stop();
}

void KafkaLog::stop()
{
    {
        std::lock_guard lock(mutex);
        stopped = true;
        wakeAll();
    }
    state_changed.notify_all();
    if (follower.joinable())
        follower.join();
}

void KafkaLog::start()
{
    std::lock_guard lock(mutex);
    if (!follower.joinable() && !stopped)
        follower = ThreadFromGlobalPool([this] { run(); });
}

void KafkaLog::wakeAll()
{
    for (auto & [_, partition] : partitions)
        for (auto * waiter : partition.waiters)
            waiter->signal(nullptr);
}

void KafkaLog::run()
{
    while (true)
    {
        try
        {
            follow();
        }
        catch (...)
        {
            tryLogCurrentException("KafkaLog");
        }
        ProfileEvents::increment(ProfileEvents::KafkaProtocolFollowerResets);
        reset();
        std::unique_lock lock(mutex);
        if (state_changed.wait_for(lock, std::chrono::milliseconds(follow_interval_ms), [this] { return stopped; }))
            return;
    }
}

void KafkaLog::reset()
{
    std::lock_guard lock(mutex);
    ++generation;
    highest_blocks.clear();
    highest_blocks_time = {};
    subscription.reset();
    buckets.clear();
    bucket_names.clear();
    eviction_order.clear();
    buffer_bytes = 0;
    /// Waiters point here, so keep the entries of partitions.
    for (auto & [_, partition] : partitions)
    {
        auto waiters = std::move(partition.waiters);
        partition = {};
        partition.waiters = std::move(waiters);
    }
    wakeAll();
}

void KafkaLog::follow()
{
    const auto resolve = [&] { return DatabaseCatalog::instance().getTable(endpoint.table, global_context); };

    validateKafkaTable(global_context, endpoint);
    UUID uuid;
    auto updates = std::make_shared<KafkaBlocks>();
    {
        /// Do not keep the storage: it would block `DROP TABLE ... SYNC`.
        auto storage = resolve();
        auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
        uuid = storage->getStorageID().uuid;
        /// The first column is the day, see `validateKafkaTable`. The partition key of a table never changes.
        const auto metadata = tree->getInMemoryMetadataPtr(global_context, false);
        has_single_bucket = metadata->getPartitionKey().column_names.size() == 1;
        {
            std::lock_guard lock(mutex);
            if (table_uuid != uuid)
            {
                seen_blocks.clear();
                /// A waiter can have derived a position from the block numbers of the previous table.
                for (auto & [_, partition] : partitions)
                {
                    partition.bucket.clear();
                    partition.history_end = 0;
                }
            }
            table_uuid = uuid;
        }
        tree->subscription_manager.registerSubscription(updates->subscription);
        tree->triggerStreamingSubscriptionEnrichment();
    }

    /// Only this thread changes them.
    MapWithMemoryTracking<String, Int64> done;
    /// Those that were reported.
    MapWithMemoryTracking<String, Int64> missing;
    bool is_ready = false;
    bool has_more = false;
    while (true)
    {
        pollfd event{updates->subscription->fd(), POLLIN, 0};
        poll(&event, 1, has_more ? 0 : follow_interval_ms);
        updates->subscription->drain();
        {
            std::lock_guard lock(mutex);
            if (stopped)
                return;
        }
        if (resolve()->getStorageID().uuid != uuid)
            return;

        const auto safe_blocks = updates->refresh(global_context, endpoint);
        if (!safe_blocks)
            continue;
        std::erase_if(done, [&](const auto & item)
        {
            if (safe_blocks->contains(item.first))
                return false;
            removeBucket(item.first);
            return true;
        });

        has_more = false;
        for (const auto & [name, safe] : *safe_blocks)
        {
            auto [position, is_new] = done.try_emplace(name, safe);
            if (is_new)
                position->second = addBucket(name, updates->beginning(name), updates->gaps(name), safe);
            if (position->second >= safe)
                continue;

            const auto gaps = updates->gaps(name);
            auto query_context = makeKafkaReadContext(global_context);
            const auto pin = pinCompleteBlocks(query_context, endpoint, name, gaps, position->second + 1, safe, max_read_bytes, /*one_day=*/true);
            if (pin.last <= position->second)
            {
                /// The other buckets go on. If the hole does not close, try again after the interval.
                if (closeHole(*updates, name, position->second + 1, safe))
                {
                    reportSkipped(name, position->second + 1);
                    has_more = true;
                }
                else if (std::exchange(missing[name], position->second + 1) != position->second + 1)
                    LOG_WARNING(getLogger("KafkaLog"), "Block {} of {} is missing on this replica, consumers wait for it", position->second + 1, name);
                continue;
            }
            append(
                name,
                pin.last,
                readBatches(query_context, pin, position->second + 1, "1", 0));
            position->second = pin.last;
            has_more |= pin.last < safe;
        }

        if (!is_ready)
        {
            is_ready = true;
            {
                std::lock_guard lock(mutex);
                subscription = updates;
                wakeAll();
            }
            state_changed.notify_all();
        }
    }
}

Int64 KafkaLog::nextBlock(const String & bucket) const
{
    const auto it = seen_blocks.find(bucket);
    return it == seen_blocks.end() ? 0 : it->second + 1;
}

Int64 KafkaLog::addBucket(const String & name, Int64 beginning, const BlockRanges & gaps, Int64 safe_block)
{
    std::lock_guard lock(mutex);
    if (subscription)
    {
        /// The first records of this bucket, or the first ones since all of them were removed. Consumers can already wait for them.
        const Int64 next = nextBlock(name);
        /// Or its only part was broken and has been fetched again, then the previous records are still there.
        if (next > 0 && (!gaps.contains(0) || gaps.at(0) < next - 1))
            throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "Records of {} were missing on this replica for some time", name);
        buckets[name] = {.beginning = beginning, .first = next, .first_part = {}, .start_checked = {}, .last_start_check = {}, .done = next - 1, .buffered_from = next * kafka_offsets_per_block};
        for (auto & [_, partition] : partitions)
            if (partition.bucket == name)
                partition.start = next - 1;
        return next - 1;
    }

    buckets[name] = {.beginning = beginning, .first = gaps.contains(0) ? gaps.at(0) + 1 : 0, .first_part = {}, .start_checked = {}, .last_start_check = {}, .done = safe_block, .buffered_from = (safe_block + 1) * kafka_offsets_per_block};
    seen_blocks[name] = std::max(nextBlock(name) - 1, safe_block);
    for (auto & [_, partition] : partitions)
        if (partition.bucket == name)
        {
            partition.start = safe_block;
            partition.history_end = (safe_block + 1) * kafka_offsets_per_block;
            partition.stored.reset();
        }
    return safe_block;
}

KafkaLog::Partition & KafkaLog::getPartition(const KafkaKey & key, const String & bucket)
{
    /// A client can ask for any number of partitions.
    if (partitions.size() > max_idle_partitions && !partitions.contains(key))
        forgetIdlePartitions();
    auto & partition = partitions[key];
    if (partition.bucket.empty())
    {
        partition.bucket = bucket;
        const auto it = buckets.find(bucket);
        partition.start = it == buckets.end() ? nextBlock(bucket) - 1 : it->second.done;
        partition.history_end = it == buckets.end() ? (partition.start + 1) * kafka_offsets_per_block : it->second.buffered_from;
    }
    return partition;
}

void KafkaLog::forgetIdlePartitions()
{
    /// For each new one, so the idle ones become fewer until most of the others have a waiter or batches in the buffer.
    auto it = partitions.lower_bound(next_to_forget);
    for (size_t count = 8; count && it != partitions.end(); --count)
    {
        if (it->second.batches.empty() && it->second.waiters.empty())
            it = partitions.erase(it);
        else
            ++it;
    }
    next_to_forget = it == partitions.end() ? KafkaKey{} : it->first;
}

void KafkaLog::append(const String & bucket, Int64 done, KeyedBatches batches)
{
    std::lock_guard lock(mutex);
    for (auto & [key, batch] : batches)
    {
        /// If it is new, it starts before these blocks.
        auto & partition = getPartition(key, bucket);
        const Int64 end = batch.last + 1;
        if (partition.followed)
            partition.followed->end = end;
        else
            partition.followed = Bounds{batch.base, end};
        buffer_bytes += batch.bytes->size();
        eviction_order.push_back(key);
        partition.batches.push_back(std::move(batch));
        for (auto * waiter : partition.waiters)
            waiter->signal(&key);
    }
    buckets.at(bucket).done = done;
    seen_blocks[bucket] = std::max(nextBlock(bucket) - 1, done);
    state_changed.notify_all();
    while (buffer_bytes > max_buffer_bytes)
    {
        auto & partition = partitions.at(eviction_order.front());
        const auto & batch = partition.batches.front();
        partition.history_end = batch.last + 1;
        /// Other batches of this block can still be here. Their partitions have their own `history_end`. The batches that came
        /// together are ordered by partition and not by block, so an earlier block can follow a later one.
        auto & buffered_from = buckets.at(partition.bucket).buffered_from;
        buffered_from = std::max(buffered_from, (batch.last / kafka_offsets_per_block + 1) * kafka_offsets_per_block);
        buffer_bytes -= batch.bytes->size();
        partition.batches.pop_front();
        eviction_order.pop_front();
    }
}

String KafkaLog::bucketOf(const KafkaKey & key)
{
    if (has_single_bucket.load(std::memory_order_relaxed))
        return "all";
    {
        std::lock_guard lock(mutex);
        if (auto it = bucket_names.find(key); it != bucket_names.end())
            return it->second;
    }
    auto name = getKafkaBucket(global_context, endpoint, key);
    std::lock_guard lock(mutex);
    /// The state may describe another table by now, then `reset` follows.
    if (bucket_names.size() >= max_idle_partitions)
        bucket_names.clear();
    if (subscription)
        bucket_names.emplace(key, name);
    return name;
}

UInt64 KafkaLog::checkReadable(Session & session, Clock::time_point since)
{
    const auto uuid = checkKafkaAccess(session.sessionContext(), endpoint, AccessType::SELECT);

    std::unique_lock lock(mutex);
    const auto is_ready = [&] { return subscription && table_uuid == uuid && !stopped; };
    if (!is_ready())
        state_changed.wait_until(lock, since + max_wait_for_state, [&] { return stopped || is_ready(); });
    if (!is_ready())
        throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "The replica has not established a safe position in {} yet", endpoint.table.getNameForLogs());
    return generation;
}

void KafkaLog::acquireHistoryRead()
{
    /// Less than the default timeout of clients, so that they get an answer.
    if (!history_reads.try_acquire_for(max_wait_for_history_read))
        throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES, "Too many consumers read old records of {}", endpoint.table.getNameForLogs());
}

void KafkaLog::checkGeneration(UInt64 expected) const
{
    if (generation != expected)
        throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "The replica is establishing its position in {} again", endpoint.table.getNameForLogs());
}

bool KafkaLog::closeHole(KafkaBlocks & updates, const String & bucket, Int64 block, Int64 last)
{
    const auto end = getEndOfRemovedBlocks(global_context, endpoint, bucket, block, last);
    return end && updates.addGap(bucket, block, *end);
}

void KafkaLog::resolveHole(UInt64 expected, const String & bucket, Int64 block)
{
    /// The usual case: the oldest records were removed, and consumers learn about it.
    advanceStart(expected, bucket);
    std::shared_ptr<KafkaBlocks> updates;
    Int64 last;
    {
        std::lock_guard lock(mutex);
        checkGeneration(expected);
        const auto it = buckets.find(bucket);
        if (it == buckets.end() || it->second.first > block)
            return;
        updates = subscription;
        last = it->second.done;
    }
    if (!closeHole(*updates, bucket, block, last))
        throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "Block {} of {} is missing on this replica", block, bucket);
    reportSkipped(bucket, block);
}

void KafkaLog::setStart(Bucket & position, const String & bucket, Int64 block)
{
    if (block <= position.first)
        return;
    position.first = block;
    for (auto & [_, partition] : partitions)
    {
        if (partition.bucket == bucket)
            partition.stored.reset();
    }
}

void KafkaLog::advanceStart(UInt64 expected, const String & bucket)
{
    while (true)
    {
        Int64 first;
        Int64 last;
        String part;
        BlockRanges gaps;
        std::shared_ptr<KafkaBlocks> updates;
        {
            std::lock_guard lock(mutex);
            checkGeneration(expected);
            const auto it = buckets.find(bucket);
            if (it == buckets.end())
                return;
            updates = subscription;
            first = it->second.first;
            last = it->second.done;
            part = it->second.first_part;
            gaps = gapsOf(bucket);
        }
        auto start = findKafkaLogStart(global_context, endpoint, bucket, gaps, first, last, part);
        if (start.is_missing)
        {
            /// It may come back. Whoever needs it gets an error.
            if (!closeHole(*updates, bucket, start.block, last))
                return;
            continue;
        }
        std::lock_guard lock(mutex);
        checkGeneration(expected);
        const auto it = buckets.find(bucket);
        if (it == buckets.end())
            return;
        it->second.first_part = std::move(start.part);
        setStart(it->second, bucket, start.block);
        return;
    }
}

BlockRanges KafkaLog::gapsOf(const String & bucket) const
{
    auto result = subscription->gaps(bucket);
    if (auto it = buckets.find(bucket); it != buckets.end() && it->second.first > 0)
        addBlockRange(result, 0, it->second.first - 1);
    return result;
}

void KafkaLog::removeBucket(const String & name)
{
    std::lock_guard lock(mutex);
    buckets.erase(name);
    for (auto & [_, partition] : partitions)
    {
        if (partition.bucket != name)
            continue;
        for (const auto & batch : partition.batches)
            buffer_bytes -= batch.bytes->size();
        partition.batches.clear();
        /// Who has read everything can go on.
        if (partition.followed)
            partition.history_end = partition.followed->end;
        partition.followed.reset();
        partition.stored.reset();
        partition.searched = {-1, -1};
    }
    std::erase_if(eviction_order, [&](const auto & key) { return partitions.at(key).bucket == name; });
    wakeAll();
}

Int64 KafkaLog::highestBlock(const String & bucket, Clock::time_point since)
{
    {
        std::lock_guard lock(mutex);
        if (highest_blocks_time >= since)
        {
            const auto it = highest_blocks.find(bucket);
            return it == highest_blocks.end() ? -1 : it->second;
        }
    }
    const auto now = Clock::now();
    /// This Keeper can be behind the one that has confirmed the insert.
    auto component_guard = Coordination::setCurrentComponent("KafkaLog::highestBlock");
    const auto keeper = getKafkaKeeper(global_context, endpoint);
    keeper.client->sync(keeper.table_path);
    auto blocks = KafkaPromoters(global_context, endpoint).highestBlocks();
    const auto it = blocks.find(bucket);
    const Int64 result = it == blocks.end() ? -1 : it->second;
    std::lock_guard lock(mutex);
    if (now > highest_blocks_time)
    {
        highest_blocks = std::move(blocks);
        highest_blocks_time = now;
    }
    return result;
}

void KafkaLog::waitForConfirmed(Session & session, const KafkaKey & key, Clock::time_point since)
{
    const auto expected = checkReadable(session, since);
    const auto bucket = bucketOf(key);
    const Int64 target = highestBlock(bucket, since);
    const auto deadline = since + max_wait_for_state;
    while (true)
    {
        Int64 done = -1;
        {
            std::unique_lock lock(mutex);
            const auto is_done = [&]
            {
                const auto it = buckets.find(bucket);
                done = it == buckets.end() ? -1 : it->second.done;
                return done >= target;
            };
            state_changed.wait_until(lock, std::min(deadline, Clock::now() + check_confirmed_interval), [&] { return stopped || generation != expected || is_done(); });
            checkGeneration(expected);
            if (is_done())
                return;
            if (stopped || Clock::now() >= deadline)
                throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "The replica has not fetched all confirmed records of {} yet", bucket);
        }
        /// The highest block can belong to an insert that has failed since then.
        if (KafkaPromoters(global_context, endpoint).isEmptyBetween(bucket, done, target + 1))
        {
            /// The other partitions of the request do not have to find that out again.
            std::lock_guard lock(mutex);
            if (const auto it = highest_blocks.find(bucket); it != highest_blocks.end() && it->second == target)
                it->second = done;
            return;
        }
    }
}

KafkaLog::Bounds KafkaLog::bounds(Session & session, const KafkaKey & key, Clock::time_point since)
{
    const auto expected = checkReadable(session, since);
    const auto bucket = bucketOf(key);
    /// The oldest records can be removed at any time.
    advanceStart(expected, bucket);
    Int64 start = -1;
    Int64 first_block = 0;
    bool has_bucket = false;
    Int64 empty_position = 0;
    std::optional<Bounds> known;
    BlockRanges gaps;
    {
        std::lock_guard lock(mutex);
        checkGeneration(expected);
        auto & partition = getPartition(key, bucket);
        auto it = buckets.find(bucket);
        has_bucket = it != buckets.end();
        /// An empty partition starts where its first record can appear. Its bucket may have lost earlier blocks to a `TRUNCATE`.
        empty_position = nextBlock(bucket) * kafka_offsets_per_block;
        if (has_bucket)
        {
            start = partition.start;
            first_block = it->second.first;
            gaps = gapsOf(bucket);
            if (first_block > start)
                partition.stored = Bounds{};
        }
        if (partition.stored)
        {
            const bool has_stored = partition.stored->end;
            if (!has_stored && !partition.followed)
                known = {empty_position, empty_position};
            else
                known = {
                    has_stored ? partition.stored->first : partition.followed->first,
                    partition.followed ? partition.followed->end : partition.stored->end};
            known->first = std::clamp(first_block * kafka_offsets_per_block, known->first, known->end);
        }
    }
    if (known)
        return *known;
    if (!has_bucket)
    {
        if (highestBlock(bucket, since) >= 0)
            throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "The replica has not fetched the first blocks of {} yet", bucket);
        return {empty_position, empty_position};
    }

    PODArray<char> result;
    std::optional<Int64> hole;
    {
        /// Not held during the recursion below, or all permits could be taken by those who need another one.
        acquireHistoryRead();
        SCOPE_EXIT({ history_reads.release(); });
        auto query_context = makeKafkaReadContext(global_context);
        const auto pin = pinCompleteBlocks(query_context, endpoint, bucket, gaps, 0, start, std::numeric_limits<size_t>::max(), /*one_day=*/false);
        if (pin.last < start)
            hole = pin.last + 1;
        else
            result = executeKafkaQuery(
                query_context,
                fmt::format(
                    "SELECT min({0}), max({0}) + 1 FROM {1} WHERE {2} AND (toDate(inserted_at) < toDate({3}) OR _block_number <= {4}) HAVING count() > 0 FORMAT RowBinary",
                    positionExpression(),
                    endpoint.table.getFullTableName(),
                    keyCondition(key),
                    start / kafka_blocks_per_day,
                    start % kafka_blocks_per_day));
    }
    if (hole)
    {
        resolveHole(expected, bucket, *hole);
        return bounds(session, key, since);
    }
    Bounds stored;
    if (!result.empty())
    {
        ReadBufferFromMemory in(result.data(), result.size());
        readBinaryLittleEndian(stored.first, in);
        readBinaryLittleEndian(stored.end, in);
    }
    {
        std::lock_guard lock(mutex);
        checkGeneration(expected);
        auto & partition = getPartition(key, bucket);
        const auto it = buckets.find(bucket);
        if (it != buckets.end() && it->second.first == first_block && partition.start == start)
        {
            partition.stored = stored;
            /// Unless an eviction has moved it.
            if (partition.history_end <= (start + 1) * kafka_offsets_per_block)
                partition.history_end = std::min(partition.history_end, std::max(stored.end, first_block * kafka_offsets_per_block));
        }
    }
    return bounds(session, key, since);
}

Int64 KafkaLog::currentStart(Session & session, const KafkaKey & key, Clock::time_point since)
{
    const auto expected = checkReadable(session, since);
    const auto bucket = bucketOf(key);
    {
        std::lock_guard lock(mutex);
        checkGeneration(expected);
        const auto it = buckets.find(bucket);
        if (it != buckets.end() && it->second.start_checked >= since)
            return it->second.first * kafka_offsets_per_block;
    }
    /// What is removed during the check can be missed.
    const auto now = Clock::now();
    advanceStart(expected, bucket);
    {
        std::lock_guard lock(mutex);
        checkGeneration(expected);
        if (const auto it = buckets.find(bucket); it != buckets.end())
        {
            it->second.start_checked = std::max(it->second.start_checked, now);
            return it->second.first * kafka_offsets_per_block;
        }
    }
    /// There are no records, or this replica has not fetched any.
    return bounds(session, key, since).first;
}

Int64 KafkaLog::currentEnd(Session & session, const KafkaKey & key, Clock::time_point since)
{
    const auto expected = checkReadable(session, since);
    const auto bucket = bucketOf(key);
    std::lock_guard lock(mutex);
    checkGeneration(expected);
    const auto it = buckets.find(bucket);
    return (it == buckets.end() ? nextBlock(bucket) : it->second.done + 1) * kafka_offsets_per_block;
}

bool KafkaLog::isRemoved(const Partition & partition, const Bucket & position, Int64 offset)
{
    const Int64 first = position.first * kafka_offsets_per_block;
    if (offset >= first || position.first <= position.beginning)
        return false;
    if (offset < partition.history_end)
        return true;
    const auto next = std::ranges::lower_bound(partition.batches, offset, {}, &Batch::last);
    return next != partition.batches.end() && next->base < first;
}

struct KafkaLog::Search
{
    KafkaKey key;
    Int64 offset;
    size_t budget;
    /// From here on it is not known what there is.
    Int64 next;
    Int64 last_block;
    KeyedBatches found = {};
    size_t found_bytes = 0;
    /// The ordinary read has to deal with it.
    bool has_hole = false;
    std::exception_ptr exception = {};

    Int64 nextBlock() const { return next / kafka_offsets_per_block; }
    bool isActive() const { return !has_hole && found_bytes < budget && nextBlock() <= last_block; }
};

class KafkaLog::History
{
public:
    UInt64 generation = 0;
    MapWithMemoryTracking<KafkaKey, Search> searches;
};

std::shared_ptr<KafkaLog::History>
KafkaLog::readHistory(Session & session, const VectorWithMemoryTracking<Position> & positions, size_t budget, Clock::time_point since)
{
    auto history = std::make_shared<History>();
    {
        /// The usual case is that all consumers are at the end. It has to stay cheap, so look before the checks.
        size_t count = 0;
        for (size_t begin = 0; begin < positions.size() && count < 2; begin += max_keys_per_lock)
        {
            std::lock_guard lock(mutex);
            for (const auto & position : std::span(positions).subspan(begin, std::min(max_keys_per_lock, positions.size() - begin)))
            {
                const auto it = partitions.find(position.key);
                count += it == partitions.end() || position.offset < it->second.history_end;
            }
        }
        if (count < 2)
            return history;
    }
    history->generation = checkReadable(session, since);
    MapWithMemoryTracking<String, std::pair<BlockRanges, VectorWithMemoryTracking<Search *>>> by_bucket;
    VectorWithMemoryTracking<String> names;
    names.reserve(positions.size());
    for (const auto & position : positions)
        names.push_back(bucketOf(position.key));
    for (size_t begin = 0; begin < positions.size(); begin += max_keys_per_lock)
    {
        std::lock_guard lock(mutex);
        checkGeneration(history->generation);
        for (size_t i = begin; i < std::min(begin + max_keys_per_lock, positions.size()); ++i)
        {
            const auto & [key, offset, partition_budget] = positions[i];
            /// Everything unusual is left to `read`.
            const auto position = buckets.find(names[i]);
            if (position == buckets.end() || !partition_budget)
                continue;
            const auto & partition = getPartition(key, names[i]);
            if (offset >= partition.history_end || isRemoved(partition, position->second, offset))
                continue;
            const Int64 next = partition.searched.first == offset ? std::max(offset, partition.searched.second * kafka_offsets_per_block) : offset;
            const auto [it, is_new] = history->searches.try_emplace(
                key, Search{.key = key, .offset = offset, .budget = partition_budget, .next = next, .last_block = (partition.history_end - 1) / kafka_offsets_per_block});
            if (is_new)
                by_bucket[names[i]].second.push_back(&it->second);
        }
    }
    if (history->searches.size() < 2)
    {
        history->searches.clear();
        return history;
    }
    {
        std::lock_guard lock(mutex);
        checkGeneration(history->generation);
        for (auto & [name, item] : by_bucket)
            item.first = gapsOf(name);
    }
    for (const auto & [name, item] : by_bucket)
    {
        try
        {
            searchBucket(history->generation, name, item.first, item.second, budget * item.second.size() / history->searches.size());
        }
        catch (...)
        {
            for (auto * search : item.second)
                search->exception = std::current_exception();
        }
    }
    return history;
}

void KafkaLog::searchBucket(
    UInt64 expected, const String & bucket, const BlockRanges & gaps, VectorWithMemoryTracking<Search *> searches, size_t budget)
{
    constexpr size_t max_rounds = 3;
    const auto all = searches;
    size_t window = std::clamp(budget, min_history_window, max_history_window);
    size_t total_bytes = 0;
    {
        acquireHistoryRead();
        SCOPE_EXIT({ history_reads.release(); });
        for (size_t round = 0;; ++round)
        {
            std::erase_if(searches, [](const auto * search) { return !search->isActive(); });
            if (searches.empty() || (total_bytes && (round >= max_rounds || total_bytes >= budget / 2)))
                break;

            /// Who is behind the most goes first.
            const Int64 begin = std::ranges::min(searches | std::views::transform(&Search::nextBlock));
            const Int64 end = std::ranges::max(searches | std::views::transform(&Search::last_block));
            auto query_context = makeKafkaReadContext(global_context);
            const auto pin = pinCompleteBlocks(query_context, endpoint, bucket, gaps, begin, end, window, /*one_day=*/true);
            if (pin.last < begin)
            {
                for (auto * search : searches)
                    search->has_hole |= search->nextBlock() == begin;
                continue;
            }

            MapWithMemoryTracking<String, std::pair<String, String>> by_topic;
            MapWithMemoryTracking<KafkaKey, Search *> covered;
            const Int64 day_begin = pin.day.value_or(0) * kafka_blocks_per_day * kafka_offsets_per_block;
            for (auto * search : searches)
            {
                if (search->nextBlock() > pin.last)
                    continue;
                covered.emplace(search->key, search);
                auto & [partition_ids, starts] = by_topic[search->key.first];
                const std::string_view separator = partition_ids.empty() ? "" : ", ";
                partition_ids += fmt::format("{}{}", separator, search->key.second);
                starts += fmt::format("{}{}", separator, std::max(search->next - day_begin, Int64{0}));
            }
            String condition;
            if (by_topic.size() <= max_history_topics)
            {
                for (const auto & [topic, lists] : by_topic)
                    condition += fmt::format(
                        "{}(topic = {} AND partition_id IN ({}) AND toInt64(_block_number) * {} + ordinal >= transform(partition_id, [{}], CAST([{}], 'Array(Int64)'), toInt64(0)))",
                        condition.empty() ? "(" : " OR ", quoteString(topic), lists.first, kafka_offsets_per_block, lists.first, lists.second);
                condition += ")";
            }
            else
            {
                String keys;
                String names;
                String starts;
                for (const auto & [key, search] : covered)
                {
                    const std::string_view separator = keys.empty() ? "" : ", ";
                    keys += fmt::format("{}({}, {})", separator, quoteString(key.first), key.second);
                    names += fmt::format("{}{}", separator, quoteString(fmt::format("{}:{}", key.first, key.second)));
                    starts += fmt::format("{}{}", separator, std::max(search->next - day_begin, Int64{0}));
                }
                condition = fmt::format(
                    "((topic, partition_id) IN ({}) AND toInt64(_block_number) * {} + ordinal >= transform(concat(topic, ':', toString(partition_id)), [{}], CAST([{}], 'Array(Int64)'), toInt64(0)))",
                    keys, kafka_offsets_per_block, names, starts);
            }

            /// The same share for each. Another round gives the rest to those that have more.
            const double affordable = static_cast<double>(budget - total_bytes) / std::max(1.0, pin.bytes_per_row) / static_cast<double>(covered.size());
            const size_t rows = std::min(max_history_rows, static_cast<size_t>(affordable) + 1);
            MapWithMemoryTracking<KafkaKey, size_t> found_rows;
            for (auto & [key, batch] : readBatches(query_context, pin, begin, condition, rows, /*limit_by_key=*/true))
            {
                auto & search = *covered.at(key);
                found_rows[key] += batch.last - batch.base + 1;
                search.next = batch.last + 1;
                search.found_bytes += batch.bytes->size();
                total_bytes += batch.bytes->size();
                search.found.emplace_back(key, std::move(batch));
            }
            for (const auto & [key, search] : covered)
                if (const auto it = found_rows.find(key); it == found_rows.end() || it->second < rows)
                    search->next = std::max(search->next, (pin.last + 1) * kafka_offsets_per_block);
            if (total_bytes < budget / 2)
                window = std::min(window * 4, max_history_window);
        }
    }

    /// Older records can have been removed before the queries. Look after them, or consumers would skip them silently.
    advanceStart(expected, bucket);
    std::lock_guard lock(mutex);
    checkGeneration(expected);
    for (const auto * search : all)
        if (search->found.empty() && !search->has_hole)
            getPartition(search->key, bucket).searched = {search->offset, search->nextBlock()};
}

KafkaLog::Slice KafkaLog::read(
    Session & session, const KafkaKey & key, Int64 offset, size_t budget, bool allow_oversized, Clock::time_point since, History * history)
{
    const auto expected = checkReadable(session, since);
    const auto bucket = bucketOf(key);

    Slice slice;
    size_t selected_bytes = 0;
    VectorWithMemoryTracking<std::shared_ptr<const String>> selected;
    /// Returns false when the budget is spent.
    auto take = [&](const Batch & batch)
    {
        const size_t size = batch.bytes->size();
        if (selected_bytes + size > budget && !(allow_oversized && selected.empty()))
            return false;
        selected.push_back(batch.bytes);
        selected_bytes += size;
        return selected_bytes < budget;
    };

    Int64 history_end = 0;
    size_t window = 0;
    BlockRanges gaps;
    bool check_start = false;
    const Int64 block = offset / kafka_offsets_per_block;
    std::optional<Int64> last_known;
    {
        std::lock_guard lock(mutex);
        checkGeneration(expected);
        auto & partition = getPartition(key, bucket);
        const auto position = buckets.find(bucket);
        if (position == buckets.end())
        {
            if (offset < partition.history_end || block > nextBlock(bucket))
                last_known = -1;
        }
        else if (isRemoved(partition, position->second, offset))
        {
            slice.out_of_range = true;
            return slice;
        }
        else if (block > position->second.done + 1)
            last_known = position->second.done;
        window = partition.history_window;
        slice.bounds.end = partition.followed ? partition.followed->end : partition.history_end;
        if (partition.stored && partition.stored->end)
            slice.bounds.first = partition.stored->first;
        /// The end of an empty partition moves with the block numbers, but a consumer that waits at a previous position is at the end.
        if (offset >= partition.history_end)
            slice.bounds.end = std::max(slice.bounds.end, offset);
        if (budget == 0)
            return slice;
        if (last_known)
            ; /// Checked below, without the lock.
        else if (offset < partition.history_end)
        {
            history_end = partition.history_end;
            gaps = gapsOf(bucket);
        }
        else
        {
            auto batch = std::ranges::lower_bound(partition.batches, offset, {}, &Batch::last);
            /// These records can have been removed from the table.
            if (batch != partition.batches.end() && Clock::now() - position->second.last_start_check > start_check_interval)
            {
                position->second.last_start_check = Clock::now();
                check_start = true;
            }
            slice.at_end = batch == partition.batches.end();
            while (!check_start && batch != partition.batches.end() && take(*batch))
                ++batch;
        }
    }

    if (check_start)
    {
        advanceStart(expected, bucket);
        {
            /// It can take longer than the interval.
            std::lock_guard lock(mutex);
            checkGeneration(expected);
            if (const auto position = buckets.find(bucket); position != buckets.end())
                position->second.last_start_check = Clock::now();
        }
        return read(session, key, offset, budget, allow_oversized, since);
    }

    if (last_known)
    {
        /// The table was created again or truncated, or this replica is behind the one that the consumer has read from.
        /// Do not mix them up: a client can lose its position after `OFFSET_OUT_OF_RANGE`.
        const Int64 highest = std::max(*last_known, highestBlock(bucket, since));
        slice.out_of_range = block > highest + 1 || highest < 0;
        return slice;
    }

    if (history_end)
    {
        KeyedBatches found;
        std::optional<Int64> hole;
        const Int64 last_block = (history_end - 1) / kafka_offsets_per_block;
        size_t next_window = window;
        Search * search = nullptr;
        if (history && history->generation == expected)
            if (const auto it = history->searches.find(key); it != history->searches.end() && it->second.offset == offset && !it->second.has_hole)
                search = &it->second;
        if (search)
        {
            if (search->exception)
                std::rethrow_exception(search->exception);
            found = search->found;
            if (found.empty() && search->nextBlock() <= last_block)
                return slice;
        }
        else
        {
            /// Not held during the recursion below, or all permits could be taken by those who need another one.
            acquireHistoryRead();
            SCOPE_EXIT({ history_reads.release(); });
            for (Int64 begin = offset / kafka_offsets_per_block; found.empty() && begin <= last_block; window = next_window)
            {
                auto query_context = makeKafkaReadContext(global_context);
                const auto pin = pinCompleteBlocks(query_context, endpoint, bucket, gaps, begin, last_block, window, /*one_day=*/true);
                if (pin.last < begin)
                {
                    hole = begin;
                    break;
                }
                const auto rows = std::min(max_history_rows, static_cast<size_t>(static_cast<double>(budget) / std::max(1.0, pin.bytes_per_row)) + 1);
                auto condition = keyCondition(key);
                if (pin.day == block / kafka_blocks_per_day)
                    condition += fmt::format(
                        " AND (_block_number > {} OR ordinal >= {})", block % kafka_blocks_per_day, offset % kafka_offsets_per_block);
                found = readBatches(query_context, pin, begin, condition, rows);
                size_t found_rows = 0;
                for (const auto & [_, batch] : found)
                    found_rows += batch.last - batch.base + 1;
                if (found_rows == rows)
                    next_window = std::max(window / 2, min_history_window);
                else if (found_rows < rows / 2 && pin.last < last_block)
                    next_window = std::min(window * 4, max_history_window);
                begin = pin.last + 1;
            }
        }
        if (hole)
        {
            resolveHole(expected, bucket, *hole);
            return read(session, key, offset, budget, allow_oversized, since);
        }
        /// Older records can have been removed before the query. Look after it, or the consumer would skip them silently.
        if (!search)
            advanceStart(expected, bucket);
        bool has_bucket = false;
        {
            std::lock_guard lock(mutex);
            checkGeneration(expected);
            const auto position = buckets.find(bucket);
            has_bucket = position != buckets.end();
            if (has_bucket && isRemoved(getPartition(key, bucket), position->second, offset))
            {
                slice.out_of_range = true;
                return slice;
            }
        }
        /// Find out whether the records were removed, or are only missing on this replica.
        if (!has_bucket)
            return read(session, key, offset, budget, allow_oversized, since);
        if (found.empty())
        {
            {
                std::lock_guard lock(mutex);
                checkGeneration(expected);
                auto & partition = getPartition(key, bucket);
                /// Unless an eviction has moved it.
                if (partition.history_end == history_end)
                    partition.history_end = offset;
            }
            return read(session, key, offset, budget, allow_oversized, since);
        }
        for (const auto & [_, batch] : found)
            if (!take(batch))
                break;
        std::lock_guard lock(mutex);
        if (generation == expected)
            getPartition(key, bucket).history_window = window;
    }

    slice.records.reserve(selected_bytes);
    for (const auto & bytes : selected)
        slice.records += *bytes;
    return slice;
}

KafkaLog::KeyedBatches KafkaLog::readBatches(
    ContextMutablePtr query_context, const KafkaPin & pin, Int64 first_block, const String & condition, size_t limit, bool limit_by_key) const
{
    if (!pin.day)
        return {};
    const Int64 day_begin = *pin.day * kafka_blocks_per_day;
    const auto rows = executeKafkaQuery(
        query_context,
        fmt::format(
            "SELECT topic, partition_id, _block_number, ordinal, timestamp_ms, key, value, headers FROM {}"
            " WHERE {} AND _block_number >= {} AND _block_number <= {}"
            " ORDER BY topic, partition_id, _block_number, ordinal{} FORMAT RowBinary SETTINGS max_threads = 1",
            endpoint.table.getFullTableName(),
            condition,
            std::max(first_block - day_begin, Int64{0}),
            pin.last - day_begin,
            limit ? fmt::format(" LIMIT {}{}", limit, limit_by_key ? " BY topic, partition_id" : "") : ""));

    KeyedBatches result;
    KafkaKey key;
    Kafka::Protocol::RecordBatch batch;
    size_t batch_bytes = 0;
    auto finish = [&]
    {
        if (batch.records.empty())
            return;
        batch.last_offset_delta = batch.records.back().offset_delta;
        Kafka::Protocol::Writer out;
        batch.encode(out, endpoint.compression);
        result.emplace_back(
            key, Batch{batch.base_offset, batch.base_offset + batch.last_offset_delta, std::make_shared<const String>(out.take())});
        batch = {};
        batch_bytes = 0;
        /// The encoder allocates without looking at the limit.
        CurrentMemoryTracker::check();
    };

    /// Batches of a grouped insert can be adjacent. Keep the unit that a consumer gets small.
    constexpr size_t max_batch_bytes = 256 << 10;
    ReadBufferFromMemory in(rows.data(), rows.size());
    KafkaKey row_key;
    while (!in.eof())
    {
        const size_t row_begin = in.count();
        UInt64 block;
        UInt32 ordinal;
        Int64 timestamp;
        readStringBinary(row_key.first, in);
        readBinaryLittleEndian(row_key.second, in);
        readBinaryLittleEndian(block, in);
        readBinaryLittleEndian(ordinal, in);
        const Int64 offset = (day_begin + static_cast<Int64>(block)) * kafka_offsets_per_block + ordinal;
        readBinaryLittleEndian(timestamp, in);
        if (row_key != key || batch.records.empty() || offset != batch.base_offset + static_cast<Int64>(batch.records.size())
            || batch_bytes >= max_batch_bytes)
        {
            finish();
            key = row_key;
            batch.base_offset = offset;
            batch.first_timestamp = timestamp;
            batch.max_timestamp = timestamp;
        }
        const auto offset_delta = static_cast<Int32>(batch.records.size());
        auto & record = batch.records.emplace_back();
        record.offset_delta = offset_delta;
        record.timestamp_delta = common::subIgnoreOverflow(timestamp, batch.first_timestamp);
        batch.max_timestamp = std::max(batch.max_timestamp, timestamp);
        record.key = readNullable(in);
        record.value = readNullable(in);
        UInt64 count;
        readVarUInt(count, in);
        for (UInt64 i = 0; i < count; ++i)
        {
            auto & header = record.headers.emplace_back();
            readStringBinary(header.key, in);
            header.value = readNullable(in);
        }
        batch_bytes += in.count() - row_begin;
    }
    finish();
    return result;
}
}
