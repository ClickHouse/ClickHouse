#include <Storages/ObjectStorageQueue/ObjectStorageQueueServerLockOwner.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Common/DNSResolver.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Interpreters/Context.h>
#include <Interpreters/StorageID.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>

namespace DB
{

namespace
{
    UInt64 getMonotonicTimeMS()
    {
        return clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
    }

    /// Zero if the owner did not declare a timeout, or if the node holds something unexpected.
    UInt64 getTimeoutSecondsFromOwnerData(const std::string & owner_data)
    {
        if (owner_data.empty())
            return 0;
        try
        {
            Poco::JSON::Parser parser;
            auto json = parser.parse(owner_data).extract<Poco::JSON::Object::Ptr>();
            return json ? json->optValue<UInt64>("timeout_seconds", 0) : 0;
        }
        catch (const Poco::Exception &)
        {
            return 0;
        }
    }
}

ObjectStorageQueueServerLockOwner::ObjectStorageQueueServerLockOwner(
    const std::string & id_, const std::string & path_, size_t generation_)
    : id(id_)
    , path(path_)
    , generation(generation_)
{
}

void ObjectStorageQueueServerLockOwner::addOwnerCheckRequest(Coordination::Requests & requests) const
{
    if (isEnabled())
        requests.push_back(zkutil::makeCheckRequest(path, -1));
}

bool ObjectStorageQueueServerLockOwner::isOwnerCheckFailed(
    Coordination::Error code,
    const Coordination::Requests & requests,
    const Coordination::Responses & responses) const
{
    if (!isEnabled() || code != Coordination::Error::ZNONODE || responses.empty())
        return false;
    return requests[zkutil::getFailedOpIndex(code, responses)]->getPath() == path;
}

bool ObjectStorageQueueServerLockOwner::existsInKeeper(std::shared_ptr<ZooKeeperWithFaultInjection> zk_client) const
{
    return !isEnabled() || zk_client->exists(path);
}

void ObjectStorageQueueHeartbeatHistory::add(bool success)
{
    std::lock_guard lock(mutex);
    if (!success)
    {
        ok_since_ms = 0;
        return;
    }

    const UInt64 now_ms = getMonotonicTimeMS();
    /// A long gap could hide a keeper outage, so start to count again.
    if (!ok_since_ms || now_ms - ok_last_ms > max_gap_ms)
        ok_since_ms = now_ms;
    ok_last_ms = now_ms;
}

bool ObjectStorageQueueHeartbeatHistory::coversLastMS(UInt64 period_ms) const
{
    std::lock_guard lock(mutex);
    if (!ok_since_ms)
        return false;

    const UInt64 now_ms = getMonotonicTimeMS();
    return now_ms - ok_last_ms <= max_gap_ms && now_ms - ok_since_ms >= period_ms;
}

ObjectStorageQueueServerLockOwnerHolder::ObjectStorageQueueServerLockOwnerHolder(
    const std::string & zookeeper_name_,
    const std::string & zookeeper_path_,
    size_t timeout_seconds_,
    size_t keeper_multiread_batch_size_,
    std::function<void()> on_owner_lost_,
    LoggerPtr log_)
    : zookeeper_name(zookeeper_name_)
    , owners_path(zkutil::joinZooKeeperPath(zookeeper_path_, "owners"))
    , timeout_seconds(timeout_seconds_)
    , keeper_multiread_batch_size(keeper_multiread_batch_size_)
    , on_owner_lost(std::move(on_owner_lost_))
    , log(log_)
    /// Two intervals: leaves time for keeper retries and for a late start of the task.
    , heartbeat_history(2 * getHeartbeatIntervalMS())
{
}

void ObjectStorageQueueServerLockOwnerHolder::startup()
{
    if (!timeout_seconds || heartbeat_task)
        return;

    heartbeat_task = Context::getGlobalContextInstance()->getSchedulePool()->createTask(
        StorageID::createEmpty(), "ObjectStorageQueueLockOwnerHeartbeat",
        [this] { heartbeatFunc(); });

    heartbeat_task->activate();
    heartbeat_task->scheduleAfter(getHeartbeatIntervalMS());
}

void ObjectStorageQueueServerLockOwnerHolder::shutdown()
{
    shutdown_called = true;
    if (heartbeat_task)
        heartbeat_task->deactivate();

    /// By this time the tables released the locks they held, so the owner is not needed.
    /// If the node stays because of an error, cleanup removes it after the timeout.
    std::string id;
    {
        std::lock_guard lock(mutex);
        id = std::exchange(owner_id, {});
    }
    if (id.empty())
        return;

    try
    {
        ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->tryRemove(getOwnerPath(id));
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

std::string ObjectStorageQueueServerLockOwnerHolder::getOwnerPath(const std::string & owner_id_) const
{
    return zkutil::joinZooKeeperPath(owners_path, owner_id_);
}

size_t ObjectStorageQueueServerLockOwnerHolder::getHeartbeatIntervalMS() const
{
    return std::max<size_t>(1, timeout_seconds / 4) * 1000;
}

std::string ObjectStorageQueueServerLockOwnerHolder::getOwnerData() const
{
    /// The timeout is stored in the node, so that cleanup on any server uses
    /// the timeout of the owner and not its own setting.
    Poco::JSON::Object json;
    json.set("hostname", DNSResolver::instance().getHostName());
    json.set("server_uuid", toString(ServerUUID::get()));
    json.set("timeout_seconds", static_cast<UInt64>(timeout_seconds));

    std::ostringstream oss; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    oss.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(json, oss);
    return oss.str();
}

ObjectStorageQueueServerLockOwner ObjectStorageQueueServerLockOwnerHolder::get()
{
    if (!timeout_seconds)
        return {};

    std::lock_guard lock(mutex);
    if (owner_id.empty())
        registerOwner();
    return {owner_id, getOwnerPath(owner_id), generation};
}

void ObjectStorageQueueServerLockOwnerHolder::registerOwner()
{
    /// The id is never used again, so a removed owner can never come back.
    const auto id = toString(UUIDHelpers::generateV4());
    const auto owner_path = getOwnerPath(id);
    const auto owner_data = getOwnerData();

    Coordination::Error code = {};
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        /// Ancestors are not created on purpose: the queue path does not exist
        /// if the table was dropped, and it must not appear again.
        code = zk_client->tryCreate(owners_path, "", zkutil::CreateMode::Persistent);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            return;
        code = zk_client->tryCreate(owner_path, owner_data, zkutil::CreateMode::Persistent);
    });

    /// ZNODEEXISTS: a retry after the node was created, but the response was lost.
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
        throw zkutil::KeeperException::fromPath(code, owner_path);

    owner_id = id;
    LOG_INFO(log, "Registered lock owner {} with timeout {} seconds", id, timeout_seconds);
}

bool ObjectStorageQueueServerLockOwnerHolder::update()
{
    std::string id;
    {
        std::lock_guard lock(mutex);
        id = owner_id;
    }
    if (id.empty())
        return false;

    const auto owner_path = getOwnerPath(id);
    const auto owner_data = getOwnerData();

    Coordination::Error code = {};
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        code = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->trySet(owner_path, owner_data);
    });

    if (code == Coordination::Error::ZOK)
        return true;

    if (code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(code, owner_path);

    /// Cleanup removed the node, because it was not updated in time. Cleanup also
    /// releases all the locks which point to it, so everything which this process
    /// holds is lost. The next lock is taken under a new owner.
    {
        std::lock_guard lock(mutex);
        if (owner_id != id)
            return false;
        owner_id.clear();
        /// Under the mutex, so that a new owner is always seen together with the new generation.
        /// Before the callback, so that whoever still works for the lost owner can notice it.
        ++generation;
        on_owner_lost();
    }

    LOG_WARNING(
        log, "Lock owner {} was removed as dead, because it was not updated for more than {} seconds. "
        "All the locks held by this server are lost and will be taken again",
        id, timeout_seconds);
    return false;
}

void ObjectStorageQueueServerLockOwnerHolder::heartbeatFunc()
{
    if (shutdown_called)
        return;

    auto component_guard = Coordination::setCurrentComponent("ObjectStorageQueueServerLockOwnerHolder::heartbeatFunc");
    try
    {
        /// Without an owner node there is nothing to update, but cleanup
        /// still has to know that this server can reach keeper.
        if (!update())
        {
            ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
            {
                ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->exists(owners_path);
            });
        }
        heartbeat_history.add(/* success */true);
    }
    catch (...)
    {
        heartbeat_history.add(/* success */false);
        LOG_ERROR(log, "Failed to update lock owner in keeper: {}", getCurrentExceptionMessage(true));
    }

    if (shutdown_called)
        return;

    heartbeat_task->scheduleAfter(getHeartbeatIntervalMS());
}

bool ObjectStorageQueueServerLockOwnerHolder::canRemoveSilentOwner(size_t owner_timeout_seconds) const
{
    /// The heartbeats of this server are too rare to judge an owner with a smaller timeout.
    if (!timeout_seconds || timeout_seconds > owner_timeout_seconds)
        return false;
    return heartbeat_history.coversLastMS(owner_timeout_seconds * 1000);
}

void ObjectStorageQueueServerLockOwnerHolder::addOwnerNotExistsCheckRequest(
    Coordination::Requests & requests,
    const ZooKeeperWithFaultInjection & zk_client,
    const std::string & owner_id_) const
{
    zkutil::addCheckNotExistsRequest(requests, zk_client, getOwnerPath(owner_id_));
}

NameSet ObjectStorageQueueServerLockOwnerHolder::removeDeadOwners(Int64 keeper_time_ms, const zkutil::ZooKeeper::Ptr & cleanup_session)
{
    auto zk_retries = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
    auto get_zookeeper = [&] { return ObjectStorageQueueMetadata::getCleanupZooKeeper(cleanup_session, log); };

    Strings owner_ids;
    Coordination::Error code = {};
    zk_retries.retryLoop([&]
    {
        code = get_zookeeper()->tryGetChildren(owners_path, owner_ids);
    });
    if (code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, owners_path);

    /// Zero means that batching is disabled.
    const size_t batch_size = keeper_multiread_batch_size ? keeper_multiread_batch_size : owner_ids.size();

    NameSet alive_owners;
    for (size_t batch_begin = 0; batch_begin < owner_ids.size(); batch_begin += batch_size)
    {
        const size_t batch_end = std::min(owner_ids.size(), batch_begin + batch_size);
        Strings owner_paths;
        for (size_t i = batch_begin; i < batch_end; ++i)
            owner_paths.push_back(getOwnerPath(owner_ids[i]));

        zkutil::ZooKeeper::MultiTryGetResponse responses;
        zk_retries.resetFailures();
        zk_retries.retryLoop([&]
        {
            responses = get_zookeeper()->tryGet(owner_paths);
        });

        for (size_t i = 0; i < responses.size(); ++i)
        {
            const auto & id = owner_ids[batch_begin + i];
            const auto & owner_path = owner_paths[i];
            const auto & response = responses[i];

            if (response.error == Coordination::Error::ZNONODE)
                continue;
            if (response.error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(response.error, owner_path);

            /// An owner is judged by the timeout which it declared itself,
            /// so that servers with different settings agree.
            const auto owner_timeout_seconds = getTimeoutSecondsFromOwnerData(response.data);
            const bool is_silent = owner_timeout_seconds
                && response.stat.mtime + static_cast<Int64>(owner_timeout_seconds) * 1000 < keeper_time_ms;
            if (!is_silent)
            {
                alive_owners.insert(id);
                continue;
            }

            if (!canRemoveSilentOwner(owner_timeout_seconds))
            {
                LOG_TRACE(
                    log, "Keeping silent lock owner {}: this server did not reach keeper for its whole timeout yet ({} seconds)",
                    id, owner_timeout_seconds);
                alive_owners.insert(id);
                continue;
            }

            /// The version check keeps an owner which updated its node after it was read.
            zk_retries.resetFailures();
            zk_retries.retryLoop([&]
            {
                code = get_zookeeper()->tryRemove(owner_path, response.stat.version);
            });

            if (code == Coordination::Error::ZBADVERSION)
            {
                alive_owners.insert(id);
            }
            else if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE)
            {
                LOG_INFO(
                    log, "Removed lock owner {} as dead: it was not updated for {} seconds (timeout: {} seconds, owner: {})",
                    id, (keeper_time_ms - response.stat.mtime) / 1000, owner_timeout_seconds, response.data);
            }
            else
                throw zkutil::KeeperException::fromPath(code, owner_path);
        }
    }
    return alive_owners;
}

}
