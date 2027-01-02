/// NOLINTBEGIN(clang-analyzer-optin.core.EnumCastOutOfRange)

#include <algorithm>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <boost/algorithm/string.hpp>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/Hex.h>
#include <Common/OpenSSLHelpers.h>
#include <base/scope_guard.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/SharedLockGuard.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/thread_local_rng.h>

#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperConstants.h>
#include <Coordination/KeeperDispatcher.h>
#include <Coordination/KeeperReconfiguration.h>
#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/KeeperStorage.h>
#include <Coordination/KeeperStorageImpl.h>
#include <Coordination/KeeperMemNodesStorage.h>
#include <Coordination/KeeperLSMTNodesStorage.h>

#include <limits>
#include <shared_mutex>
#include <base/defines.h>

namespace ProfileEvents
{
    extern const Event KeeperWatchesTriggered;
    extern const Event KeeperWatchTriggeredNodeCreated;
    extern const Event KeeperWatchTriggeredNodeDeleted;
    extern const Event KeeperWatchTriggeredNodeDataChanged;
    extern const Event KeeperWatchTriggeredNodeChildrenChanged;
}

namespace CurrentMetrics
{
    extern const Metric KeeperTTLNodes;
    extern const Metric KeeperContainerNodes;
}


namespace DB
{

namespace CoordinationSetting
{
    extern const CoordinationSettingsUInt64 log_slow_cpu_threshold_ms;
    extern const CoordinationSettingsBool check_node_acl_on_remove;
    extern const CoordinationSettingsBool use_lsmt_storage;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char keeper_leader_sets_invalid_digest[];
}

namespace
{
void incrementTriggeredWatchProfileEvent(Coordination::Event event_type, size_t count)
{
    if (count == 0)
        return;
    ProfileEvents::increment(ProfileEvents::KeeperWatchesTriggered, count);
    switch (event_type)
    {
        case Coordination::Event::CREATED:
            ProfileEvents::increment(ProfileEvents::KeeperWatchTriggeredNodeCreated, count);
            break;
        case Coordination::Event::DELETED:
            ProfileEvents::increment(ProfileEvents::KeeperWatchTriggeredNodeDeleted, count);
            break;
        case Coordination::Event::CHANGED:
            ProfileEvents::increment(ProfileEvents::KeeperWatchTriggeredNodeDataChanged, count);
            break;
        case Coordination::Event::CHILD:
            ProfileEvents::increment(ProfileEvents::KeeperWatchTriggeredNodeChildrenChanged, count);
            break;
        default:
            break;
    }
}

/// The children filter of a list request that returns children stats or data.
std::optional<Coordination::ListRequestType> getListWithDataFilter(const Coordination::ZooKeeperRequest & request)
{
    bool with_stat = false;
    bool with_data = false;
    auto filter = Coordination::ListRequestType::ALL;
    switch (request.getOpNum())
    {
        case Coordination::OpNum::FilteredListWithStatsAndData:
        {
            const auto & list_request = static_cast<const Coordination::ZooKeeperListRequest &>(request);
            with_stat = list_request.with_stat.value_or(false);
            with_data = list_request.with_data.value_or(false);
            filter = list_request.list_request_type.value_or(Coordination::ListRequestType::ALL);
            break;
        }
        case Coordination::OpNum::ListWithOptions:
        {
            const auto & list_request = static_cast<const Coordination::ZooKeeperListWithOptionsRequest &>(request);
            with_stat = list_request.options.with_stat;
            with_data = list_request.options.with_data;
            filter = list_request.options.filter;
            break;
        }
        default:
            break;
    }

    if (!with_stat && !with_data)
        return std::nullopt;
    return filter;
}

/// As the list requests do, leaves out only the children the two filters exclude.
bool passesFilter(Coordination::ListRequestType filter, bool is_ephemeral)
{
    return filter != (is_ephemeral ? Coordination::ListRequestType::PERSISTENT_ONLY : Coordination::ListRequestType::EPHEMERAL_ONLY);
}

/// A node removed by a later request of the same multi reads as persistent; its removal fires the watch anyway.
bool isCommittedEphemeral(KeeperNodesStorage & nodes, std::string_view path)
{
    SharedLockGuard storage_lock(*nodes.storage_mutex);
    KeeperNodeStats stats;
    return nodes.getCommittedNodeSimple(path, &stats, /*out_data=*/nullptr) && stats.isEphemeral();
}

bool hasWatch(const KeeperStorage::ListWithDataWatches & watch_map, std::string_view path, int64_t session_id)
{
    auto it = watch_map.find(path);
    return it != watch_map.end() && it->second.contains(session_id);
}

}

void unregisterEphemeralPath(KeeperStorage::Ephemerals & ephemerals, int64_t session_id, const std::string & path, bool throw_if_missing)
{
    auto ephemerals_it = ephemerals.find(session_id);
    if (ephemerals_it == ephemerals.end())
    {
        if (throw_if_missing)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Session {} is expected to have ephemeral paths but no path is registered", session_id);

        return;
    }

    if (auto erased = ephemerals_it->second.erase(path); !erased && throw_if_missing)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session {} is missing ephemeral path {}", session_id, path);

    if (ephemerals_it->second.empty())
        ephemerals.erase(ephemerals_it);
}

namespace
{

class WatchEvents
{
public:
    explicit WatchEvents(KeeperStorage::SessionAndWatcher & sessions_and_watchers_)
        : sessions_and_watchers(sessions_and_watchers_)
    {
    }

    void collect(const KeeperStorage::Watches & watch_map, std::string_view watch_path)
    {
        auto watch_it = watch_map.find(watch_path);
        if (watch_it != watch_map.end())
            sessions.insert(sessions.end(), watch_it->second.begin(), watch_it->second.end());
    }

    void collectIf(const KeeperStorage::Watches & watch_map, std::string_view watch_path, std::predicate<int64_t> auto && receives)
    {
        auto watch_it = watch_map.find(watch_path);
        if (watch_it != watch_map.end())
            std::ranges::copy_if(watch_it->second, std::back_inserter(sessions), receives);
    }

    void collectAndRemove(KeeperStorage::Watches & watch_map, std::string_view watch_path, KeeperStorage::WatchType watch_type)
    {
        auto watch_it = watch_map.find(watch_path);
        if (watch_it == watch_map.end())
            return;

        for (auto session_id : watch_it->second)
        {
            [[maybe_unused]] auto erased = sessions_and_watchers[session_id].erase(
                KeeperStorage::WatchInfo{.path = watch_path, .type = watch_type});
            chassert(erased);
            sessions.push_back(session_id);
        }
        removed_watches += watch_it->second.size();
        watch_map.erase(watch_it);
    }

    void collectAndRemoveIf(
        KeeperStorage::ListWithDataWatches & watch_map,
        std::string_view watch_path,
        std::invocable<Coordination::ListRequestType> auto && fires)
    {
        auto watch_it = watch_map.find(watch_path);
        if (watch_it == watch_map.end())
            return;

        auto & path_watches = watch_it->second;
        for (auto it = path_watches.begin(); it != path_watches.end();)
        {
            if (!fires(it->second))
            {
                ++it;
                continue;
            }

            [[maybe_unused]] auto erased = sessions_and_watchers[it->first].erase(
                KeeperStorage::WatchInfo{.path = watch_path, .type = KeeperStorage::WatchType::LIST_WITH_DATA_WATCH});
            chassert(erased);
            sessions.push_back(it->first);
            ++removed_watches;
            it = path_watches.erase(it);
        }

        if (path_watches.empty())
            watch_map.erase(watch_it);
    }

    void collectAndRemove(KeeperStorage::ListWithDataWatches & watch_map, std::string_view watch_path)
    {
        collectAndRemoveIf(watch_map, watch_path, [](Coordination::ListRequestType) { return true; });
    }

    /// As in ZooKeeper, a session gets each event once, however many of its watches match it.
    void notify(std::string_view event_path, Coordination::Event event)
    {
        if (sessions.empty())
            return;

        std::ranges::sort(sessions);
        auto [duplicates_begin, duplicates_end] = std::ranges::unique(sessions);
        sessions.erase(duplicates_begin, duplicates_end);

        auto watch_response = std::make_shared<Coordination::ZooKeeperWatchResponse>();
        watch_response->path = std::string{event_path};
        watch_response->xid = Coordination::WATCH_XID;
        watch_response->zxid = -1;
        watch_response->type = event;
        watch_response->state = Coordination::State::CONNECTED;
        for (auto session_id : sessions)
            result.push_back(KeeperResponseForSession{session_id, watch_response});

        incrementTriggeredWatchProfileEvent(event, sessions.size());
        sessions.clear();
    }

    std::pair<KeeperResponsesForSessions, Int64> finish() { return {std::move(result), removed_watches}; }

private:
    KeeperStorage::SessionAndWatcher & sessions_and_watchers;
    KeeperResponsesForSessions result;
    Int64 removed_watches = 0;
    std::vector<int64_t> sessions;
};

}

std::pair<KeeperResponsesForSessions, Int64> KeeperStorage::processWatchesImpl(
    std::string_view path,
    Coordination::Event event_type)
{
    WatchEvents events(sessions_and_watchers);

    events.collectAndRemove(watches, path, WatchType::WATCH);
    events.collect(persistent_watches, path);
    if (!persistent_recursive_watches.empty())
    {
        /// The event reveals the path of the node, so a session needs `Read` on every node from the watched one down to it.
        UnorderedMapWithMemoryTracking<int64_t, std::string_view> next_node_to_check;
        for (std::string_view current_path = path;; current_path = Coordination::parentNodePath(current_path))
        {
            events.collectIf(persistent_recursive_watches, current_path, [&](int64_t session_id)
            {
                auto & node_path = next_node_to_check.try_emplace(session_id, path).first->second;
                for (;; node_path = Coordination::parentNodePath(node_path))
                {
                    if (!canReadWatchedNode(node_path, session_id))
                        return false;
                    if (node_path == current_path)
                        return true;
                }
            });
            if (current_path == "/")
                break;
        }
    }

    /// The child watches of a removed node get the same `DELETED` event.
    if (event_type == Coordination::Event::DELETED)
    {
        events.collectAndRemove(list_watches, path, WatchType::LIST_WATCH);
        events.collectAndRemove(list_with_data_watches, path);
        events.collect(persistent_list_watches, path);
    }
    events.notify(path, event_type);

    if (path != "/")
    {
        auto parent_path = Coordination::parentNodePath(path);
        if (event_type == Coordination::Event::CREATED || event_type == Coordination::Event::DELETED)
        {
            events.collectAndRemove(list_watches, parent_path, WatchType::LIST_WATCH);
            events.collect(persistent_list_watches, parent_path);
            events.collectAndRemove(list_with_data_watches, parent_path);
        }
        else if (list_with_data_watches.contains(parent_path))
        {
            const bool is_ephemeral = isCommittedEphemeral(*nodes_storage, path);
            events.collectAndRemoveIf(
                list_with_data_watches,
                parent_path,
                [&](Coordination::ListRequestType filter) { return passesFilter(filter, is_ephemeral); });
        }
        events.notify(parent_path, Coordination::Event::CHILD);
    }

    return events.finish();
}

std::pair<KeeperResponsesForSessions, Int64> KeeperStorage::processACLChangeWatchesImpl(std::string_view path)
{
    WatchEvents events(sessions_and_watchers);
    if (path != "/")
    {
        auto parent_path = Coordination::parentNodePath(path);
        /// A list request with children stats or data checks the ACL of every child, whatever its filter,
        /// so a change of any child's ACL can alter its result.
        events.collectAndRemove(list_with_data_watches, parent_path);
        events.notify(parent_path, Coordination::Event::CHILD);
    }
    return events.finish();
}

bool KeeperStorage::canReadWatchedNode(std::string_view path, int64_t session_id)
{
    auto removed_it = removed_nodes_acls.find(path);
    if (removed_it != removed_nodes_acls.end())
    {
        auto & [acls, readable_by_session] = removed_it->second;
        auto [readable_it, inserted] = readable_by_session.try_emplace(session_id);
        if (inserted)
            readable_it->second = std::ranges::all_of(acls, [&](const auto & node_acls)
            {
                return checkACL(node_acls, Coordination::ACL::Read, session_id, /*committed=*/ true);
            });
        if (!readable_it->second)
            return false;
    }

    KeeperNodeStats stats;
    SharedLockGuard storage_lock(storage_mutex);
    if (nodes_storage->getCommittedNodeSimple(path, &stats, /*out_data=*/nullptr))
        return checkACL(stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true);
    return removed_it != removed_nodes_acls.end();
}

KeeperStorage::~KeeperStorage() = default;

KeeperStorage::KeeperStorage(
    int64_t tick_time_ms, const String & superdigest_, const KeeperContextPtr & keeper_context_)
    : keeper_context(keeper_context_), superdigest(superdigest_), session_expiry_queue(tick_time_ms)
{

}

std::shared_ptr<KeeperStorage> KeeperStorage::create(int64_t tick_time_ms, const String & superdigest_, const KeeperContextPtr & keeper_context_, bool initialize_system_nodes)
{
    std::shared_ptr<KeeperStorage> res;
    if (keeper_context_->getCoordinationSettings()[CoordinationSetting::use_lsmt_storage])
        res = std::make_shared<KeeperLSMTStorage>(tick_time_ms, superdigest_, keeper_context_);
    else
        res = std::make_shared<KeeperMemoryStorage>(tick_time_ms, superdigest_, keeper_context_);
    if (initialize_system_nodes)
        res->initializeSystemNodes();
    return res;
}

std::unique_ptr<KeeperNodesReadView> KeeperStorage::issueReadView()
{
    auto view = nodes_storage->issueReadView();
    view->storage_holder = shared_from_this();
    return view;
}

void KeeperStorage::initializeSystemNodes()
{
    if (initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "KeeperStorage system nodes initialized twice");

    std::lock_guard lock(storage_mutex);

    // insert root system path if it isn't already inserted
    nodes_storage->addCommittedNodeIfNotExists(
        "/", /*stats=*/{}, /*data=*/ "", /*update_parent_num_children=*/ false, &nodes_digest);
    nodes_storage->addCommittedNodeIfNotExists(
        keeper_system_path, /*stats=*/{}, /*data=*/ "", /*update_parent_num_children=*/ true, &nodes_digest);

    // insert child system nodes
    for (const auto & [path, data] : keeper_context->getSystemNodesWithData())
    {
        chassert(path.starts_with(keeper_system_path));

        /// Don't update digest and parent num_children (keep it at 0) to keep digest constant,
        /// independent of server version and configuration.
        nodes_storage->addCommittedNodeIfNotExists(
            path, /*stats=*/{}, data, /*update_parent_num_children=*/ false, /*out_digest=*/ nullptr);
    }

    initialized = true;
}

void KeeperStorage::loadFromSnapshot(KeeperSnapshotReader & reader)
{
    reader.readMetadata();
    reader.readACLMapAndNodeCount();

    bool recalculate_digest = reader.nodes_digest == 0 && keeper_context->digestEnabled();
    nodes_digest = reader.nodes_digest;
    nodes_storage->loadNodesFromSnapshot(reader, this, recalculate_digest ? &nodes_digest : nullptr);
    acl_map = std::move(reader.acl_map);
    zxid = reader.commit_zxid;
    old_snapshot_zxid = reader.old_snapshot_zxid;
    session_id_counter = reader.session_id_counter;

    reader.readSessionsAndClusterConfig(*this);

    initializeSystemNodes();
}

bool KeeperStorage::UncommittedState::hasACL(int64_t session_id, bool committed, std::function<bool(const AuthID &)> predicate) const
{
    const auto check_auth = [&](const auto & auth_ids)
    {
        for (const auto & auth : auth_ids)
        {
            using TAuth = std::remove_cvref_t<decltype(auth)>;

            const AuthID * auth_ptr = nullptr;
            if constexpr (std::same_as<TAuth, AuthID>)
                auth_ptr = &auth;
            else
                auth_ptr = auth.second.get();

            if (predicate(*auth_ptr))
                return true;
        }
        return false;
    };

    const auto check_session = [&](const auto & session_and_auth_map)
    {
        if (auto auth_it = session_and_auth_map.find(session_id); auth_it != session_and_auth_map.end())
            return check_auth(auth_it->second);
        return false;
    };

    if (!committed)
    {
        /// we want to close the session and with that we will remove all the auth related to the session
        if (closed_sessions_to_zxids.contains(session_id))
            return false;

        // check if there are uncommitted
        if (check_session(session_and_auth))
            return true;
    }

    std::shared_lock lock(storage.auth_mutex);
    return check_session(storage.committed_session_and_auth);
}

KeeperStorage::UncommittedState::UncommittedState(KeeperStorage & storage_) : storage(storage_) { }

KeeperStorage::UncommittedState::~UncommittedState() = default;

void KeeperStorage::UncommittedState::addDeltas(std::list<Delta> new_deltas)
{
    std::lock_guard lock(deltas_mutex);
    deltas.splice(deltas.end(), std::move(new_deltas));
}

void KeeperStorage::UncommittedState::cleanup(int64_t commit_zxid)
{
    storage.nodes_storage->cleanupUncommittedState(commit_zxid);

    for (auto it = session_and_auth.begin(); it != session_and_auth.end();)
    {
        auto & auths = it->second;
        std::erase_if(auths, [commit_zxid](const auto & auth_pair) { return auth_pair.first <= commit_zxid; });
        if (auths.empty())
            it = session_and_auth.erase(it);
        else
            ++it;
    }

    for (auto it = closed_sessions_to_zxids.begin(); it != closed_sessions_to_zxids.end();)
    {
        auto & zxids = it->second;
        std::erase_if(zxids, [commit_zxid](auto close_zxid) { return close_zxid <= commit_zxid; });
        if (zxids.empty())
            it = closed_sessions_to_zxids.erase(it);
        else
            ++it;
    }
}

void KeeperStorage::UncommittedState::rollback(int64_t rollback_zxid)
{
    // we can only rollback the last zxid (if there is any)
    std::list<Delta> rollback_deltas;
    {
        std::lock_guard lock(deltas_mutex);
        if (!deltas.empty() && deltas.back().zxid > rollback_zxid)
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Invalid state of deltas found while trying to rollback request. Last ZXID ({}) is larger than the requested ZXID ({})",
                deltas.back().zxid,
                rollback_zxid);

        auto delta_it = deltas.rbegin();
        for (; delta_it != deltas.rend(); ++delta_it)
        {
            if (delta_it->zxid != rollback_zxid)
                break;
        }

        if (delta_it == deltas.rend())
            rollback_deltas = std::move(deltas);
        else
            rollback_deltas.splice(rollback_deltas.end(), deltas, delta_it.base(), deltas.end());
    }

    rollback(std::move(rollback_deltas));
}

void KeeperStorage::UncommittedState::rollback(std::list<Delta> rollback_deltas)
{
    using NodeAction = Coordination::Storage::NodeAction;

    // we need to undo ephemeral mapping modifications
    // CreateNodeDelta added ephemeral for session id -> we need to remove it
    // RemoveNodeDelta removed ephemeral for session id -> we need to add it back
    std::vector<uint64_t> rollbacked_zxids;
    for (auto delta_it = rollback_deltas.rbegin(); delta_it != rollback_deltas.rend(); ++delta_it)
    {
        const auto & delta = *delta_it;
        if (rollbacked_zxids.empty() || rollbacked_zxids.back() != static_cast<uint64_t>(delta.zxid))
            rollbacked_zxids.push_back(delta.zxid);
        if (!delta.path.empty())
        {
            std::visit(
                [&]<typename DeltaType>(const DeltaType & operation)
                {
                    if constexpr (std::same_as<DeltaType, CreateNodeDelta>)
                    {
                        if (operation.stat.isEphemeral())
                            unregisterEphemeralPath(storage.uncommitted_state.ephemerals, operation.stat.getEphemeralOwner(), delta.path, /*throw_if_missing=*/false);
                        storage.acl_map.removeUsage(operation.stat.acl_id);
                    }
                    else if constexpr (std::same_as<DeltaType, UpdateNodeStatDelta>)
                    {
                        if (operation.old_stats.acl_id != operation.new_stats.acl_id)
                            storage.acl_map.removeUsage(operation.new_stats.acl_id);
                    }
                    else if constexpr (std::same_as<DeltaType, RemoveNodeDelta>)
                    {
                        if (operation.stat.isEphemeral())
                            storage.uncommitted_state.ephemerals[operation.stat.getEphemeralOwner()].emplace(delta.path);
                    }
                    else if constexpr (std::same_as<DeltaType, LSMTDelta>)
                    {
                        switch (operation.new_node.action)
                        {
                            case NodeAction::Create:
                                if (operation.ephemeral_owner != 0)
                                    unregisterEphemeralPath(storage.uncommitted_state.ephemerals, operation.ephemeral_owner, delta.path, /*throw_if_missing=*/false);
                                storage.acl_map.removeUsage(operation.new_node.stats.acl_id);
                                break;
                            case NodeAction::Update:
                                if (operation.old_acl_id != operation.new_node.stats.acl_id)
                                    storage.acl_map.removeUsage(operation.new_node.stats.acl_id);
                                break;
                            case NodeAction::Remove:
                                if (operation.ephemeral_owner != 0)
                                    storage.uncommitted_state.ephemerals[operation.ephemeral_owner].emplace(delta.path);
                                break;
                        }
                    }
                },
                delta.operation);

            storage.nodes_storage->rollbackUncommittedDelta(delta);
        }
        else if (const auto * add_auth = std::get_if<AddAuthDelta>(&delta.operation))
        {
            auto & uncommitted_auth = session_and_auth[add_auth->session_id];
            if (uncommitted_auth.back().second == add_auth->auth_id)
            {
                uncommitted_auth.pop_back();
                if (uncommitted_auth.empty())
                    session_and_auth.erase(add_auth->session_id);
            }
        }
        else if (const auto * close_session = std::get_if<CloseSessionDelta>(&delta.operation))
        {
            auto & close_zxids = closed_sessions_to_zxids[close_session->session_id];
            [[maybe_unused]] auto erased = close_zxids.erase(delta.zxid);
            chassert(erased == 1);
            if (close_zxids.empty())
                closed_sessions_to_zxids.erase(close_session->session_id);
        }
    }

    storage.nodes_storage->cleanupAfterRollback(std::move(rollbacked_zxids));
}

void KeeperStorage::UncommittedState::forEachAuthInSession(int64_t session_id, std::function<void(const AuthID &)> func) const
{
    /// we can have some duplicate auths between uncommitted and committed
    std::vector<const AuthID *> processed_auths;
    const auto call_for_each_auth = [&](const auto & auth_ids)
    {
        for (const auto & auth : auth_ids)
        {
            using TAuth = std::remove_cvref_t<decltype(auth)>;

            const AuthID * auth_ptr = nullptr;
            if constexpr (std::same_as<TAuth, AuthID>)
                auth_ptr = &auth;
            else
                auth_ptr = auth.second.get();

            if (std::ranges::find_if(processed_auths, [&](const auto * processed_auth) { return *processed_auth == *auth_ptr; })
                != processed_auths.end())
                continue;

            processed_auths.push_back(auth_ptr);
            if (!auth_ptr->scheme.empty())
                func(*auth_ptr);
        }
    };

    // for uncommitted
    if (auto auth_it = session_and_auth.find(session_id); auth_it != session_and_auth.end())
        call_for_each_auth(auth_it->second);

    std::shared_lock lock(storage.auth_mutex);
    // for committed
    if (auto auth_it = storage.committed_session_and_auth.find(session_id); auth_it != storage.committed_session_and_auth.end())
        call_for_each_auth(auth_it->second);
}

[[noreturn]] void onStorageInconsistency(std::string_view message)
{
    LOG_ERROR(
        getLogger("KeeperStorage"),
        "Inconsistency found between uncommitted and committed data ({}). Keeper will terminate to avoid undefined behaviour.", message);
    std::terminate();
}

/// Get current committed zxid
int64_t KeeperStorage::getZXID() const
{
    std::lock_guard lock(transaction_mutex);
    return zxid;
}

int64_t KeeperStorage::getNextZXIDLocked() const
{
    if (uncommitted_batches.empty())
        return zxid + 1;

    return uncommitted_batches.back().last_zxid + 1;
}

int64_t KeeperStorage::getNextZXID() const
{
    std::lock_guard lock(transaction_mutex);
    return getNextZXIDLocked();
}

uint64_t KeeperStorage::getLastUncommittedLogIdx() const
{
    std::lock_guard lock(transaction_mutex);
    return uncommitted_batches.empty() ? 0 : uncommitted_batches.back().log_idx;
}

KeeperDigest KeeperStorage::preprocessRequest(
    const Coordination::ZooKeeperRequestPtr & request,
    int64_t session_id,
    int64_t time,
    int64_t commit_zxid,
    bool check_acl,
    int64_t log_idx)
{
    KeeperRequestBatch batch;
    batch.requests.push_back(KeeperRequestForSession{.session_id = session_id, .time = time, .request = request});
    batch.first_zxid = commit_zxid;
    batch.log_idx = log_idx;

    auto digest = preprocessBatch(batch, check_acl);
    if (!digest)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot preprocess request in finalized storage");
    return *digest;
}

void KeeperStorage::endProcessBatch(const KeeperRequestBatch & batch)
{
    if (!batch.ownsZxids())
        return;

    uint64_t preprocessed_digest = 0;
    {
        std::lock_guard lock(transaction_mutex);

        if (batch.getLastZxid() < zxid)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Trying to commit ZXID {} while ZXID {} is already committed", batch.getLastZxid(), zxid);

        /// Advance committed zxid in case processOneRequest didn't do it (for SessionID requests
        /// processOneRequest is not called).
        zxid = batch.getLastZxid();

        if (uncommitted_batches.empty())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Trying to commit a batch (ZXIDs [{}, {}]) which was not preprocessed",
                batch.first_zxid, batch.getLastZxid());

        const auto & front_batch = uncommitted_batches.front();
        if (front_batch.first_zxid != batch.first_zxid || front_batch.last_zxid != batch.getLastZxid())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Trying to commit unexpected batch: ZXIDs [{}, {}], expected: [{}, {}]",
                batch.first_zxid, batch.getLastZxid(), front_batch.first_zxid, front_batch.last_zxid);

        if (keeper_context->digestEnabled())
            /// This is extra unexpected to fail as these two digests should already have been
            /// checked on current server when preprocessing this batch.
            assertDigest(batch, front_batch.nodes_digest, "committing (checking against preprocess result)");

        preprocessed_digest = front_batch.nodes_digest.value;
    }

    if (keeper_context->digestEnabled())
    {
        /// (If the log entry carries no digest, e.g. it came from a server with digests disabled,
        ///  fall back to the digest we calculated when preprocessing the batch ourselves.)
        uint64_t new_digest = batch.digest.version == KEEPER_CURRENT_DIGEST_VERSION ? batch.digest.value : preprocessed_digest;

        /// Publish the committed digest before popping the batch: preprocessing of the next batch
        /// (on another thread) seeds its digest from the uncommitted digest, which falls back to the
        /// committed one when the uncommitted batch list is empty.
        std::lock_guard lock(storage_mutex);

        if (keeper_context->digestEnabledOnCommit())
        {
            assertDigest(batch, {KEEPER_CURRENT_DIGEST_VERSION, nodes_digest}, "committing");
        }
        else
        {
            nodes_digest = new_digest;
        }
    }

    {
        std::lock_guard lock(transaction_mutex);
        uncommitted_batches.pop_front();
    }
}

KeeperResponsesForSessions KeeperStorage::processRequest(
    const Coordination::ZooKeeperRequestPtr & request, int64_t session_id, int64_t commit_zxid)
{
    KeeperRequestBatch batch;
    batch.requests.push_back(KeeperRequestForSession{.session_id = session_id, .request = request});
    batch.first_zxid = commit_zxid;

    auto responses = processOneRequest(request, session_id, commit_zxid, /*produce_response=*/true);
    endProcessBatch(batch);
    return responses;
}

Coordination::Error KeeperStorage::commit(KeeperStorage::DeltaRange deltas)
{
    using NodeAction = Coordination::Storage::NodeAction;

    auto digest_on_commit = keeper_context->digestEnabled() && keeper_context->digestEnabledOnCommit();
    uint64_t digest_change = 0;
    uint64_t * digest = digest_on_commit ? &digest_change : nullptr;
    for (auto & delta : deltas)
    {
        auto result = std::visit(
            [&, &path = delta.path]<typename DeltaType>(const DeltaType & operation) -> Coordination::Error
            {
                if constexpr (std::same_as<DeltaType, CreateNodeDelta>)
                {
                    if (operation.stat.isEphemeral())
                    {
                        ++committed_ephemeral_nodes;
                        std::lock_guard lock(ephemeral_mutex);
                        committed_ephemerals[operation.stat.getEphemeralOwner()].emplace(path);
                    }
                    if (operation.stat.isTTL())
                        ttl_paths.insert(path);
                    if (operation.stat.isContainer())
                        container_paths.insert(path);
                    return Coordination::Error::ZOK;
                }
                else if constexpr (std::same_as<DeltaType, UpdateNodeStatDelta>)
                {
                    if (operation.old_stats.acl_id != operation.new_stats.acl_id)
                        acl_map.removeUsage(operation.old_stats.acl_id);
                    return Coordination::Error::ZOK;
                }
                else if constexpr (std::same_as<DeltaType, RemoveNodeDelta>)
                {
                    if (!persistent_recursive_watches.empty())
                        removed_nodes_acls[path].acls.push_back(acl_map.convertNumber(operation.stat.acl_id));
                    acl_map.removeUsage(operation.stat.acl_id);
                    if (operation.stat.isEphemeral())
                    {
                        chassert(committed_ephemeral_nodes != 0);
                        --committed_ephemeral_nodes;
                        std::lock_guard lock(ephemeral_mutex);
                        unregisterEphemeralPath(committed_ephemerals, operation.stat.getEphemeralOwner(), path, /*throw_if_missing=*/true);
                    }
                    if (operation.stat.isTTL())
                        ttl_paths.erase(path);
                    if (operation.stat.isContainer())
                        container_paths.erase(path);
                    return Coordination::Error::ZOK;
                }
                else if constexpr (std::same_as<DeltaType, LSMTDelta>)
                {
                    switch (operation.new_node.action)
                    {
                        case NodeAction::Create:
                            if (operation.ephemeral_owner != 0)
                            {
                                ++committed_ephemeral_nodes;
                                std::lock_guard lock(ephemeral_mutex);
                                committed_ephemerals[operation.ephemeral_owner].emplace(path);
                            }
                            if (operation.has_ttl)
                                ttl_paths.insert(path);
                            if (operation.is_container)
                                container_paths.insert(path);
                            break;
                        case NodeAction::Update:
                            if (operation.old_acl_id != operation.new_node.stats.acl_id)
                                acl_map.removeUsage(operation.old_acl_id);
                            break;
                        case NodeAction::Remove:
                            if (!persistent_recursive_watches.empty())
                                removed_nodes_acls[path].acls.push_back(acl_map.convertNumber(operation.old_acl_id));
                            acl_map.removeUsage(operation.old_acl_id);
                            if (operation.ephemeral_owner != 0)
                            {
                                chassert(committed_ephemeral_nodes != 0);
                                --committed_ephemeral_nodes;
                                std::lock_guard lock(ephemeral_mutex);
                                unregisterEphemeralPath(committed_ephemerals, operation.ephemeral_owner, path, /*throw_if_missing=*/true);
                            }
                            if (operation.has_ttl)
                                ttl_paths.erase(path);
                            if (operation.is_container)
                                container_paths.erase(path);
                            break;
                    }
                    return Coordination::Error::ZOK;
                }
                else if constexpr (std::same_as<DeltaType, ErrorDelta>)
                {
                    return operation.error;
                }
                else if constexpr (std::same_as<DeltaType, AddAuthDelta>)
                {
                    std::lock_guard auth_lock{auth_mutex};
                    /// Copy instead of move because the uncommitted state may still hold
                    /// a shared_ptr to the same AuthID object, and a concurrent preprocess
                    /// call can read it without holding auth_mutex.
                    committed_session_and_auth[operation.session_id].emplace_back(*operation.auth_id);
                    return Coordination::Error::ZOK;
                }
                else
                {
                    return Coordination::Error::ZOK;
                }
            },
            delta.operation);

        if (!delta.path.empty())
            nodes_storage->commitDelta(delta, digest);

        if (result != Coordination::Error::ZOK)
        {
            /// Only ErrorDelta can produce error on commit.
            /// ErrorDelta should always be emitted alone (by `preprocess` on rejected request).
            /// If there could be any Deltas after an ErrorDelta, we'd have to do either commit
            /// or rollback on them here.
            chassert(std::distance(deltas.begin(), deltas.end()) == 1);

            return result;
        }
    }

    addToDigest(nodes_digest, digest_change);

    return Coordination::Error::ZOK;
}

bool KeeperStorage::checkACL(ACLId acl_id, int32_t permission, int64_t session_id, bool committed) const
{
    return acl_id == 0 || checkACL(acl_map.convertNumber(acl_id), permission, session_id, committed);
}

bool KeeperStorage::checkACL(const Coordination::ACLs & node_acls, int32_t permission, int64_t session_id, bool committed) const
{
    /// An empty ACL list means unrestricted. Keeper itself stores that as id 0, but a snapshot converted
    /// from ZooKeeper can map a nonzero id to an empty list.
    if (node_acls.empty())
        return true;

    if (uncommitted_state.hasACL(session_id, committed, [](const auto & auth_id) { return auth_id.scheme == "super"; }))
        return true;

    for (const auto & node_acl : node_acls)
    {
        if (node_acl.permissions & permission)
        {
            if (node_acl.scheme == "world" && node_acl.id == "anyone")
                return true;

            if (uncommitted_state.hasACL(
                    session_id,
                    committed,
                    [&](const auto & auth_id) { return auth_id.scheme == node_acl.scheme && auth_id.id == node_acl.id; }))
                return true;
        }
    }

    return false;
}

bool KeeperStorage::checkCommittedACL(std::string_view path, int32_t permission, int64_t session_id)
{
    ACLId acl_id = 0;
    {
        std::shared_lock lock(storage_mutex);
        KeeperNodeStats stats;
        if (nodes_storage->getCommittedNodeSimple(path, &stats, /*out_data=*/nullptr))
            acl_id = stats.acl_id;
    }

    return checkACL(acl_id, permission, session_id, /*committed=*/ true);
}

void KeeperStorage::finalize()
{
    if (finalized)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "KeeperStorage already finalized");

    finalized = true;

    committed_ephemerals.clear();

    watches.clear();
    list_watches.clear();
    list_with_data_watches.clear();
    sessions_and_watchers.clear();

    session_expiry_queue.clear();

    read_thread_pool.shutdown();

    nodes_storage->shutdown();
}

bool KeeperStorage::isFinalized() const
{
    return finalized;
}

void KeeperStorage::rollbackBatch(const KeeperRequestBatch & batch, bool allow_missing) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    if (!batch.ownsZxids())
        return;

    if (allow_missing && (uncommitted_batches.empty() || uncommitted_batches.back().last_zxid < batch.first_zxid))
        return;

    if (uncommitted_batches.empty())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Trying to rollback batch, but there are no preprocessed batches (rollback zxid [{}, {}]).", batch.first_zxid, batch.getLastZxid());
    }
    if (batch.first_zxid != uncommitted_batches.back().first_zxid
        || batch.getLastZxid() != uncommitted_batches.back().last_zxid)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Trying to rollback batch that doesn't match the last preprocessed batch (rollback zxid [{}, {}], preprocessed [{}, {}]).", batch.first_zxid, batch.getLastZxid(), uncommitted_batches.back().first_zxid, uncommitted_batches.back().last_zxid);
    }

    // if an exception occurs during rollback, the best option is to terminate because we can end up in an inconsistent state
    // we block memory tracking so we can avoid terminating if we're rolling back because of memory limit
    LockMemoryExceptionInThread blocker{VariableContext::Global};

    for (size_t i = batch.requests.size(); i > 0; --i)
    {
        const auto op_num = batch.requests[i - 1].request->getOpNum();
        /// These don't create storage transactions, nothing to roll back.
        if (op_num == Coordination::OpNum::SessionID || op_num == Coordination::OpNum::Reconfig)
            continue;

        try
        {
            uncommitted_state.rollback(batch.getZxid(i - 1));
        }
        catch (...)
        {
            LOG_FATAL(getLogger("KeeperStorage"), "Failed to rollback log. Terminating to avoid inconsistencies");
            std::terminate();
        }
    }

    uncommitted_batches.pop_back();
}

KeeperDigest KeeperStorage::getNodesDigest(bool committed, bool lock_transaction_mutex) const TSA_NO_THREAD_SAFETY_ANALYSIS
{
    if (!keeper_context->digestEnabled())
        return {.version = KeeperDigestVersion::NO_DIGEST};

    if (committed)
    {
        std::shared_lock storage_lock(storage_mutex);
        return {KEEPER_CURRENT_DIGEST_VERSION, nodes_digest};
    }

    std::unique_lock transaction_lock(transaction_mutex, std::defer_lock);
    if (lock_transaction_mutex)
        transaction_lock.lock();

    if (uncommitted_batches.empty())
    {
        if (lock_transaction_mutex)
            transaction_lock.unlock();
        std::shared_lock storage_lock(storage_mutex);
        return {KEEPER_CURRENT_DIGEST_VERSION, nodes_digest};
    }

    return uncommitted_batches.back().nodes_digest;
}

/// Allocate new session id with the specified timeouts
int64_t KeeperStorage::getSessionID(int64_t session_timeout_ms)
{
    auto result = session_id_counter;
    ++session_id_counter;
    session_and_timeout.insert_or_assign(result, session_timeout_ms);
    session_expiry_queue.addNewSessionOrUpdate(result, session_timeout_ms);
    return result;
}

/// Add session id. Used when restoring KeeperStorage from snapshot.
void KeeperStorage::addSessionID(int64_t session_id, int64_t session_timeout_ms)
{
    session_and_timeout.insert_or_assign(session_id, session_timeout_ms);
    session_expiry_queue.addNewSessionOrUpdate(session_id, session_timeout_ms);
}

std::vector<int64_t> KeeperStorage::getDeadSessions() const
{
    return session_expiry_queue.getExpiredSessions();
}

SessionAndTimeout KeeperStorage::getActiveSessions() const
{
    return session_and_timeout;
}

std::vector<std::pair<std::string, Int32>> KeeperStorage::collectExpiredTTLPaths(int64_t now_ms, size_t batch_size) const
{
    std::vector<std::pair<std::string, Int32>> result;

    SharedLockGuard storage_lock(storage_mutex);

    for (const auto & ttl_path : ttl_paths)
    {
        KeeperNodeStats stats;
        bool exists = nodes_storage->getCommittedNodeSimple(ttl_path, &stats, /*out_data=*/nullptr);
        if (!exists || !stats.isTTL())
        {
            LOG_ERROR(
                getLogger("KeeperStorage"),
                "Inconsistency: node {} is in ttl_paths but {}", ttl_path, exists ? "has no TTL in nodes storage" : "not in nodes storage");
            chassert(false, "inconsistent ttl_paths");
            continue;
        }
        if (now_ms >= stats.destroyTime())
        {
            result.emplace_back(ttl_path, stats.version);
            if (result.size() >= batch_size)
                break;
        }
    }

    return result;
}

std::vector<std::pair<std::string, Int32>> KeeperStorage::collectContainerCandidates(size_t batch_size, UInt64 max_never_used_interval_ms) const
{
    std::vector<std::pair<std::string, Int32>> result;

    const int64_t now_ms = max_never_used_interval_ms > 0
        ? std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count()
        : 0;

    {
        /// `container_paths` and `container` are mutated by commit under exclusive
        /// `storage_mutex`. Take it shared to read them consistently.
        SharedLockGuard storage_lock(storage_mutex);

        for (const auto & container_path : container_paths)
        {
            KeeperNodeStats stats;
            bool exists = nodes_storage->getCommittedNodeSimple(container_path, &stats, /*out_data=*/nullptr);
            if (!exists || !stats.isContainer() || stats.getNumChildren() != 0)
                continue;

            /// Standard case: had children at some point but now empty.
            if (stats.cversion > 0)
                result.emplace_back(container_path, stats.version);
            /// Never-used case: created empty and still empty after the configured grace period.
            else if (max_never_used_interval_ms > 0 && now_ms - stats.getCTime() > static_cast<int64_t>(max_never_used_interval_ms))
                result.emplace_back(container_path, stats.version);

            if (result.size() >= batch_size)
                break;
        }
    }

    return result;
}

bool KeeperStorage::containsTTLPath(const std::string & path) const
{
    SharedLockGuard storage_lock(storage_mutex);
    return ttl_paths.contains(path);
}

void KeeperStorage::nodeLoadedFromSnapshot(std::string_view path, const KeeperNodeStats & stats)
{
    if (stats.isEphemeral())
    {
        committed_ephemerals[stats.getEphemeralOwner()].insert(std::string{path});
        ++committed_ephemeral_nodes;
    }
    if (stats.isTTL())
        ttl_paths.insert(std::string{path});
    if (stats.isContainer())
        container_paths.insert(std::string{path});
}

void KeeperStorage::nodeRemovedFromSnapshot(std::string_view path, const KeeperNodeStats & stats)
{
    if (stats.isEphemeral())
    {
        auto ephemerals_it = committed_ephemerals.find(stats.getEphemeralOwner());
        if (ephemerals_it != committed_ephemerals.end())
        {
            if (ephemerals_it->second.erase(std::string{path}) > 0)
                --committed_ephemeral_nodes;
            if (ephemerals_it->second.empty())
                committed_ephemerals.erase(ephemerals_it);
        }
    }
    if (stats.isTTL())
    {
        if (auto ttl_it = ttl_paths.find(path); ttl_it != ttl_paths.end())
            ttl_paths.erase(ttl_it);
    }
    if (stats.isContainer())
    {
        if (auto container_it = container_paths.find(path); container_it != container_paths.end())
            container_paths.erase(container_it);
    }
}

void KeeperStorage::clearDeadWatches(int64_t session_id)
{
    /// Clear all watches for this session
    auto watches_it = sessions_and_watchers.find(session_id);
    if (watches_it == sessions_and_watchers.end())
        return;

    size_t erased_watches = 0;
    for (auto watch_it = watches_it->second.begin(); watch_it != watches_it->second.end();)
    {
        auto erase_session_from_map = [&](auto & watch_map, const auto watch_path)
        {
            auto it = watch_map.find(watch_path);
            chassert(it != watch_map.end());
            auto & watches_for_path = it->second;
            watches_for_path.erase(session_id);
            if (watches_for_path.empty())
                watch_map.erase(it);
            watch_it = watches_it->second.erase(watch_it);
            ++erased_watches;
        };

        const auto [watch_path, watch_type] = *watch_it;
        switch (watch_type)
        {
            case WatchType::LIST_WATCH:
                erase_session_from_map(list_watches, watch_path);
                break;
            case WatchType::WATCH:
                erase_session_from_map(watches, watch_path);
                break;
            case WatchType::PERSISTENT_WATCH:
                erase_session_from_map(persistent_watches, watch_path);
                break;
            case WatchType::PERSISTENT_LIST_WATCH:
                erase_session_from_map(persistent_list_watches, watch_path);
                break;
            case WatchType::PERSISTENT_RECURSIVE_WATCH:
                erase_session_from_map(persistent_recursive_watches, watch_path);
                break;
            case WatchType::LIST_WITH_DATA_WATCH:
                erase_session_from_map(list_with_data_watches, watch_path);
                break;
        }
    }

    total_watches_count -= erased_watches;
    if (watches_it->second.empty())
        sessions_and_watchers.erase(watches_it);
}

void KeeperStorage::dumpWatches(WriteBufferFromOwnString & buf) const
{
    for (const auto & [session_id, watches_paths] : sessions_and_watchers)
    {
        buf << "0x" << getHexUIntLowercase(session_id) << "\n";
        for (const auto [path, watch_type] : watches_paths)
            buf << "\t" << path << "\n";
    }
}

void KeeperStorage::dumpWatchesByPath(WriteBufferFromOwnString & buf) const
{
    auto write_watches = [&](const auto & watch_map)
    {
        for (const auto & [watch_path, sessions] : watch_map)
        {
            buf << watch_path << "\n";
            for (int64_t session_id : sessions)
                buf << "\t0x" << getHexUIntLowercase(session_id) << "\n";
        }
    };

    write_watches(watches);
    write_watches(list_watches);
    for (const auto & [watch_path, path_watches] : list_with_data_watches)
    {
        buf << watch_path << "\n";
        for (const auto & [session_id, _] : path_watches)
            buf << "\t0x" << getHexUIntLowercase(session_id) << "\n";
    }
    write_watches(persistent_watches);
    write_watches(persistent_list_watches);
    write_watches(persistent_recursive_watches);
}

void KeeperStorage::dumpSessionsAndEphemerals(WriteBufferFromOwnString & buf) const
{
    auto write_str_set = [&buf](const std::unordered_set<String> & ephemeral_paths)
    {
        for (const String & path : ephemeral_paths)
        {
            buf << "\t" << path << "\n";
        }
    };

    buf << "Sessions dump (" << session_and_timeout.size() << "):\n";

    for (const auto & [session_id, _] : session_and_timeout)
    {
        buf << "0x" << getHexUIntLowercase(session_id) << "\n";
    }

    buf << "Sessions with Ephemerals (" << committed_ephemerals.size() << "):\n";
    for (const auto & [session_id, ephemeral_paths] : committed_ephemerals)
    {
        buf << "0x" << getHexUIntLowercase(session_id) << "\n";
        write_str_set(ephemeral_paths);
    }
}

void KeeperStorage::updateWatches(
    const Coordination::ZooKeeperRequestPtr & zk_request,
    const Coordination::Response * response,
    int64_t session_id)
{
    const auto register_watch = [&](const Coordination::ZooKeeperRequestPtr & req, const Coordination::Response * resp)
    {
        if (resp->error == Coordination::Error::ZOK)
        {
            static constexpr std::array list_requests{
                Coordination::OpNum::List,
                Coordination::OpNum::SimpleList,
                Coordination::OpNum::FilteredList,
                Coordination::OpNum::FilteredListWithStatsAndData,
                Coordination::OpNum::ListWithOptions};

            std::optional<Coordination::ListRequestType> list_with_data_filter;
            auto watch_type = WatchType::WATCH;
            if (std::ranges::contains(list_requests, req->getOpNum()))
            {
                list_with_data_filter = getListWithDataFilter(*req);
                watch_type = list_with_data_filter ? WatchType::LIST_WITH_DATA_WATCH : WatchType::LIST_WATCH;
            }

            const String path = req->getPath();
            /// Clients keep both kinds of list watches of a path as one children watch, so a session has at most one of them.
            if (watch_type == WatchType::LIST_WATCH)
            {
                if (hasWatch(list_with_data_watches, path, session_id))
                    return;
            }
            else if (watch_type == WatchType::LIST_WITH_DATA_WATCH)
            {
                if (auto it = list_watches.find(path); it != list_watches.end() && it->second.erase(session_id))
                {
                    [[maybe_unused]] auto erased = sessions_and_watchers[session_id].erase(WatchInfo{.path = path, .type = WatchType::LIST_WATCH});
                    chassert(erased);
                    if (it->second.empty())
                        list_watches.erase(it);
                    --total_watches_count;
                }

                auto [watch_it, path_inserted] = list_with_data_watches.try_emplace(path);
                auto [session_it, session_inserted] = watch_it->second.try_emplace(session_id, *list_with_data_filter);
                if (session_inserted)
                {
                    ++total_watches_count;
                    sessions_and_watchers[session_id].emplace(WatchInfo{.path = watch_it->first, .type = watch_type});
                }
                else if (session_it->second != *list_with_data_filter)
                {
                    /// The watch covers the children any of the requests that set it returned.
                    session_it->second = Coordination::ListRequestType::ALL;
                }
                return;
            }

            auto & watches_type = watch_type == WatchType::WATCH ? watches : list_watches;
            auto [watch_it, path_inserted] = watches_type.try_emplace(path);
            auto [path_it, session_inserted] = watch_it->second.emplace(session_id);
            if (session_inserted)
            {
                ++total_watches_count;
                sessions_and_watchers[session_id].emplace(WatchInfo{.path = watch_it->first, .type = watch_type});
            }
        }
        else if (resp->error == Coordination::Error::ZNONODE && req->getOpNum() == Coordination::OpNum::Exists)
        {
            auto [watch_it, path_inserted] = watches.try_emplace(req->getPath());
            auto session_insert_info = watch_it->second.emplace(session_id);
            if (session_insert_info.second)
            {
                ++total_watches_count;
                sessions_and_watchers[session_id].emplace(WatchInfo{.path = watch_it->first, .type = WatchType::WATCH});
            }
        }
    };

    if (zk_request->getOpNum() == Coordination::OpNum::MultiRead)
    {
        const auto * multi_read_request = dynamic_cast<const Coordination::ZooKeeperMultiRequest *>(zk_request.get());
        const auto * multi_read_response = dynamic_cast<const Coordination::ZooKeeperMultiReadResponse *>(response);
        chassert(multi_read_request != nullptr);
        chassert(multi_read_response != nullptr);

        for (const auto [subrequest, subresponse] : std::views::zip(multi_read_request->requests, multi_read_response->responses))
        {
            if (subrequest->has_watch)
                register_watch(subrequest, subresponse.get());
        }
    }
    else if (zk_request->has_watch)
    {
        register_watch(zk_request, response);
    }
}

uint64_t KeeperStorage::getTotalWatchesCount() const
{
#ifndef NDEBUG
    size_t actual_watches_count = 0;
    for (const auto & [_, watches_for_session] : sessions_and_watchers)
        actual_watches_count += watches_for_session.size();

    chassert(actual_watches_count == total_watches_count, fmt::format("Actual watches count {} does not match total watches count {}", actual_watches_count, total_watches_count));
#endif

    return total_watches_count;
}

UInt64 KeeperStorage::WatchInfoHash::operator()(WatchInfo info) const
{
    SipHash hash;
    hash.update(info.path);
    hash.update(static_cast<uint8_t>(info.type));
    return hash.get64();
}

String KeeperStorage::generateDigest(const String & userdata)
{
    std::vector<String> user_password;
    boost::split(user_password, userdata, [](char character) { return character == ':'; });
    return user_password[0] + ":" + base64Encode(encodeSHA1(userdata));
}

bool KeeperStorage::containsWatch(const String & path, Coordination::CheckWatchRequest::CheckWatchType check_type, int64_t session_id) const
{
    using enum Coordination::CheckWatchRequest::CheckWatchType;

    const auto has_session = [&](const auto & watch_map)
    {
        auto it = watch_map.find(path);
        return it != watch_map.end() && it->second.contains(session_id);
    };

    switch (check_type)
    {
        case ANY:
            return containsWatch(path, DATA, session_id) || containsWatch(path, CHILDREN, session_id)
                || containsWatch(path, PERSISTENT, session_id) || containsWatch(path, PERSISTENT_RECURSIVE, session_id);
        case DATA:
            return has_session(watches);
        case CHILDREN:
            return has_session(list_watches) || has_session(list_with_data_watches);
        case PERSISTENT:
            return has_session(persistent_watches) || has_session(persistent_list_watches);
        case PERSISTENT_RECURSIVE:
            return has_session(persistent_recursive_watches);
    }
}

void KeeperStorage::addPersistentWatch(const String & path, Coordination::AddWatchRequest::AddWatchMode mode, int64_t session_id)
{
    const auto add_persistent_watch = [&](auto & watch_map, WatchType watch_type)
    {
        auto [watch_it, path_inserted] = watch_map.try_emplace(path);
        auto [path_it, session_inserted] = watch_it->second.emplace(session_id);
        if (!session_inserted)
            return;

        ++total_watches_count;
        sessions_and_watchers[session_id].emplace(WatchInfo{.path = watch_it->first, .type = watch_type});
    };

    switch (mode)
    {
        case Coordination::AddWatchRequest::AddWatchMode::PERSISTENT:
        {
            add_persistent_watch(persistent_watches, WatchType::PERSISTENT_WATCH);
            add_persistent_watch(persistent_list_watches, WatchType::PERSISTENT_LIST_WATCH);
            break;
        }
        case Coordination::AddWatchRequest::AddWatchMode::PERSISTENT_RECURSIVE:
        {
            add_persistent_watch(persistent_recursive_watches, WatchType::PERSISTENT_RECURSIVE_WATCH);
            break;
        }
    }
}

KeeperResponsesForSessions KeeperStorage::setWatches(
    int64_t last_zxid,
    const std::vector<String> & watches_paths,
    const std::vector<String> & list_watches_paths,
    const std::vector<String> & exist_watches_paths,
    const std::vector<String> & persistent_watches_paths,
    const std::vector<String> & persistent_recursive_watches_paths,
    int64_t session_id)
{
    const auto add_watch = [&](const auto & path,auto & watch_map, WatchType watch_type)
    {
        auto [watch_it, path_inserted] = watch_map.try_emplace(path);
        auto [path_it, session_inserted] = watch_it->second.emplace(session_id);
        if (!session_inserted)
            return;
        ++total_watches_count;
        sessions_and_watchers[session_id].emplace(WatchInfo{.path = watch_it->first, .type = watch_type});
    };

    KeeperResponsesForSessions responses;
    const auto add_watch_response = [&](const auto & path, Coordination::Event event_type)
    {
        std::shared_ptr<Coordination::ZooKeeperWatchResponse> watch_response = std::make_shared<Coordination::ZooKeeperWatchResponse>();
        watch_response->path = path;
        watch_response->xid = Coordination::WATCH_XID;
        watch_response->zxid = -1;
        watch_response->type = event_type;
        watch_response->state = Coordination::State::CONNECTED;
        responses.push_back(KeeperResponseForSession{.session_id = session_id, .response = std::move(watch_response)});
    };

    SharedLockGuard storage_lock(storage_mutex);

    for (const auto & path : watches_paths)
    {
        KeeperNodeStats stats;
        if (!nodes_storage->getCommittedNodeSimple(path, &stats, /*out_data=*/nullptr))
            add_watch_response(path, Coordination::Event::DELETED);
        else if (stats.mzxid <= last_zxid)
            add_watch(path, watches, WatchType::WATCH);
        else
            add_watch_response(path, Coordination::Event::CHANGED);
    }

    for (const auto & path : list_watches_paths)
    {
        KeeperNodeStats stats;
        if (!nodes_storage->getCommittedNodeSimple(path, &stats, /*out_data=*/nullptr))
            add_watch_response(path, Coordination::Event::DELETED);
        else if (stats.pzxid <= last_zxid)
        {
            if (!hasWatch(list_with_data_watches, path, session_id))
                add_watch(path, list_watches, WatchType::LIST_WATCH);
        }
        else
            add_watch_response(path, Coordination::Event::CHILD);
    }

    for (const auto & path : exist_watches_paths)
    {
        if (nodes_storage->getCommittedNodeSimple(path, /*out_stats=*/nullptr, /*out_data=*/nullptr))
            add_watch_response(path, Coordination::Event::CREATED);
        else
            add_watch(path, watches, WatchType::WATCH);
    }

    for (const auto & path : persistent_watches_paths)
    {
        add_watch(path, persistent_watches, WatchType::PERSISTENT_WATCH);
        add_watch(path, persistent_list_watches, WatchType::PERSISTENT_LIST_WATCH);
    }

    for (const auto & path : persistent_recursive_watches_paths)
        add_watch(path, persistent_recursive_watches, WatchType::PERSISTENT_RECURSIVE_WATCH);

    return responses;
}

bool KeeperStorage::removePersistentWatch(const String & path, Coordination::RemoveWatchRequest::WatchType type, int64_t session_id)
{
    auto erase_watch_for_session = [&](auto & watch_map, WatchType watch_type)
    {
        auto watches_it = sessions_and_watchers.find(session_id);
        if (watches_it == sessions_and_watchers.end())
            return false;

        auto erased = watches_it->second.erase(WatchInfo{.path = path, .type = watch_type});
        if (!erased)
            return false;

        if (watches_it->second.empty())
            sessions_and_watchers.erase(watches_it);

        auto watch_it = watch_map.find(path);
        chassert(watch_it != watch_map.end());
        auto & watches_for_path = watch_it->second;
        erased = watches_for_path.erase(session_id);
        chassert(erased);
        if (watches_for_path.empty())
            watch_map.erase(watch_it);

        --total_watches_count;
        return true;
    };

    bool removed = false;
    switch (type)
    {
        case Coordination::RemoveWatchRequest::WatchType::ANY:
        {
            removed |= removePersistentWatch(path, Coordination::RemoveWatchRequest::WatchType::DATA, session_id);
            removed |= removePersistentWatch(path, Coordination::RemoveWatchRequest::WatchType::CHILDREN, session_id);
            removed |= removePersistentWatch(path, Coordination::RemoveWatchRequest::WatchType::PERSISTENT, session_id);
            removed |= removePersistentWatch(path, Coordination::RemoveWatchRequest::WatchType::PERSISTENTRECURSIVE, session_id);
            break;
        }
        case Coordination::RemoveWatchRequest::WatchType::DATA:
        {
            removed = erase_watch_for_session(watches, WatchType::WATCH);
            break;
        }
        case Coordination::RemoveWatchRequest::WatchType::CHILDREN:
        {
            removed |= erase_watch_for_session(list_watches, WatchType::LIST_WATCH);
            removed |= erase_watch_for_session(list_with_data_watches, WatchType::LIST_WITH_DATA_WATCH);
            break;
        }
        case Coordination::RemoveWatchRequest::WatchType::PERSISTENT:
        {
            removed |= erase_watch_for_session(persistent_watches, WatchType::PERSISTENT_WATCH);
            removed |= erase_watch_for_session(persistent_list_watches, WatchType::PERSISTENT_LIST_WATCH);
            break;
        }
        case Coordination::RemoveWatchRequest::WatchType::PERSISTENTRECURSIVE:
        {
            removed = erase_watch_for_session(persistent_recursive_watches, WatchType::PERSISTENT_RECURSIVE_WATCH);
            break;
        }
    }

    return removed;
}

void KeeperStorage::prepareAddAuth(std::shared_ptr<KeeperStorage::AuthID> new_auth, int64_t session_id)
{
    auto & uncommitted_auth = uncommitted_state.session_and_auth[session_id];
    uncommitted_auth.push_back(std::pair{staging.zxid, new_auth});
    staging.deltas.emplace_back(staging.zxid, AddAuthDelta{session_id, std::move(new_auth)});
}

KeeperStorageStats KeeperStorage::getStorageStats() const
{
    std::shared_lock lock(storage_mutex);
    KeeperStorageStats res
    {
        .total_watches_count = getTotalWatchesCount(),
        .watched_paths_count = watches.size() + list_watches.size() + list_with_data_watches.size() + persistent_watches.size()
        + persistent_list_watches.size() + persistent_recursive_watches.size(),
        .sessions_with_watches_count = sessions_and_watchers.size(),
        .session_with_ephemeral_nodes_count = committed_ephemerals.size(),
        .total_emphemeral_nodes_count = committed_ephemeral_nodes,
        .last_committed_zxid = getZXID(),
    };
    nodes_storage->getNodeStorageStats(res);
    CurrentMetrics::set(CurrentMetrics::KeeperTTLNodes, ttl_paths.size());
    CurrentMetrics::set(CurrentMetrics::KeeperContainerNodes, container_paths.size());
    return res;
}

}

// NOLINTEND(clang-analyzer-optin.core.EnumCastOutOfRange)
