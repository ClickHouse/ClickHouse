#include <Coordination/KeeperStorage.h>
#include <Coordination/KeeperStorageImpl.h>
#include <Coordination/KeeperMemNodesStorage.h>
#include <Coordination/KeeperLSMTNodesStorage.h>
#include <Coordination/KeeperStorage_fwd.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <iterator>
#include <limits>
#include <ranges>
#include <shared_mutex>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ProfiledLocks.h>
#include <Common/Stopwatch.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/logger_useful.h>
#include <Common/shuffle.h>
#include <Common/thread_local_rng.h>

#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperConstants.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/KeeperDispatcher.h>
#include <Coordination/KeeperReconfiguration.h>
#include <Coordination/KeeperSnapshotManager.h>

#include <base/defines.h>
#include <fmt/format.h>

namespace ProfileEvents
{
    extern const Event KeeperCreateRequest;
    extern const Event KeeperRemoveRequest;
    extern const Event KeeperSetRequest;
    extern const Event KeeperIncrementRequest;
    extern const Event KeeperCheckRequest;
    extern const Event KeeperMultiRequest;
    extern const Event KeeperMultiReadRequest;
    extern const Event KeeperGetRequest;
    extern const Event KeeperListRequest;
    extern const Event KeeperListRecursiveRequest;
    extern const Event KeeperListWithOptionsRequest;
    extern const Event KeeperExistsRequest;
    extern const Event KeeperPreprocessElapsedMicroseconds;
    extern const Event KeeperProcessElapsedMicroseconds;
    extern const Event KeeperSetWatchesRequest;
    extern const Event KeeperCheckWatchRequest;
    extern const Event KeeperRemoveWatchRequest;
    extern const Event KeeperAddWatchRequest;
    extern const Event KeeperNodesStorageCommitLockWaitMicroseconds;
    extern const Event KeeperNodesStorageReadLockWaitMicroseconds;
}

namespace DB
{

namespace CoordinationSetting
{
    extern const CoordinationSettingsUInt64 log_slow_cpu_threshold_ms;
    extern const CoordinationSettingsBool check_node_acl_on_remove;
    extern const CoordinationSettingsUInt64 max_request_size;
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

bool fixupACL(
    const std::vector<Coordination::ACL> & request_acls,
    int64_t session_id,
    const KeeperStorage::UncommittedState & uncommitted_state,
    bool block_acl,
    std::vector<Coordination::ACL> & result_acls)
{
    if (block_acl || request_acls.empty())
        return true;

    /// The usual ACL, open to everyone. The code below would add it to `result_acls` and then clear them.
    if (request_acls.size() == 1 && request_acls[0].permissions == Coordination::ACL::All && request_acls[0].scheme == "world"
        && request_acls[0].id == "anyone")
        return true;

    bool valid_found = false;
    for (const auto & request_acl : request_acls)
    {
        if (request_acl.scheme == "auth")
        {
            uncommitted_state.forEachAuthInSession(
                session_id,
                [&](const KeeperStorage::AuthID & auth_id)
                {
                    valid_found = true;
                    Coordination::ACL new_acl = request_acl;

                    new_acl.scheme = auth_id.scheme;
                    new_acl.id = auth_id.id;

                    result_acls.push_back(new_acl);
                });
        }
        else if (request_acl.scheme == "world" && request_acl.id == "anyone")
        {
            result_acls.push_back(request_acl);
            valid_found = true;
        }
        else if (request_acl.scheme == "digest")
        {
            Coordination::ACL new_acl = request_acl;

            /// Bad auth
            if (std::count(new_acl.id.begin(), new_acl.id.end(), ':') != 1)
                return false;

            valid_found = true;
            result_acls.push_back(new_acl);
        }
    }

    /// ZooKeeper ORs the entries of an ACL list, so dropping one can only narrow the result. A list
    /// consisting only of world:anyone with all permissions grants everyone everything, which is
    /// exactly what the empty list (ACL id 0) means here, so it is the one list that can be dropped.
    if (std::ranges::all_of(result_acls, [](const Coordination::ACL & acl)
            { return acl.scheme == "world" && acl.id == "anyone" && acl.permissions == Coordination::ACL::All; }))
        result_acls.clear();

    return valid_found;
}

template <typename F>
auto callOnConcreteRequestType(Coordination::ZooKeeperRequest & zk_request, F function)
{
    switch (zk_request.getOpNum())
    {
        case Coordination::OpNum::Heartbeat:
            return function(static_cast<Coordination::ZooKeeperHeartbeatRequest &>(zk_request));
        case Coordination::OpNum::Sync:
            return function(static_cast<Coordination::ZooKeeperSyncRequest &>(zk_request));
        case Coordination::OpNum::Get:
            return function(static_cast<Coordination::ZooKeeperGetRequest &>(zk_request));
        case Coordination::OpNum::Create:
        case Coordination::OpNum::Create2:
        case Coordination::OpNum::CreateContainer:
        case Coordination::OpNum::CreateIfNotExists:
        case Coordination::OpNum::CreateTTL:
            return function(static_cast<Coordination::ZooKeeperCreateRequest &>(zk_request));
        case Coordination::OpNum::Remove:
            return function(static_cast<Coordination::ZooKeeperRemoveRequest &>(zk_request));
        case Coordination::OpNum::TryRemove:
            return function(static_cast<Coordination::ZooKeeperRemoveRequest &>(zk_request));
        case Coordination::OpNum::RemoveRecursive:
            return function(static_cast<Coordination::ZooKeeperRemoveRecursiveRequest &>(zk_request));
        case Coordination::OpNum::ListRecursive:
            return function(static_cast<Coordination::ZooKeeperListRecursiveRequest &>(zk_request));
        case Coordination::OpNum::ListWithOptions:
            return function(static_cast<Coordination::ZooKeeperListWithOptionsRequest &>(zk_request));
        case Coordination::OpNum::Exists:
            return function(static_cast<Coordination::ZooKeeperExistsRequest &>(zk_request));
        case Coordination::OpNum::Set:
            return function(static_cast<Coordination::ZooKeeperSetRequest &>(zk_request));
        case Coordination::OpNum::Increment:
            return function(static_cast<Coordination::ZooKeeperIncrementRequest &>(zk_request));
        case Coordination::OpNum::List:
        case Coordination::OpNum::FilteredList:
        case Coordination::OpNum::FilteredListWithStatsAndData:
        case Coordination::OpNum::SimpleList:
            return function(static_cast<Coordination::ZooKeeperListRequest &>(zk_request));
        case Coordination::OpNum::Check:
        case Coordination::OpNum::CheckNotExists:
        case Coordination::OpNum::CheckStat:
            return function(static_cast<Coordination::ZooKeeperCheckRequest &>(zk_request));
        case Coordination::OpNum::Multi:
        case Coordination::OpNum::MultiRead:
            return function(static_cast<Coordination::ZooKeeperMultiRequest &>(zk_request));
        case Coordination::OpNum::Auth:
            return function(static_cast<Coordination::ZooKeeperAuthRequest &>(zk_request));
        case Coordination::OpNum::Close:
            return function(static_cast<Coordination::ZooKeeperCloseRequest &>(zk_request));
        case Coordination::OpNum::SetACL:
            return function(static_cast<Coordination::ZooKeeperSetACLRequest &>(zk_request));
        case Coordination::OpNum::GetACL:
            return function(static_cast<Coordination::ZooKeeperGetACLRequest &>(zk_request));
        case Coordination::OpNum::AddWatch:
            return function(static_cast<Coordination::ZooKeeperAddWatchRequest &>(zk_request));
        case Coordination::OpNum::SetWatch:
            return function(static_cast<Coordination::ZooKeeperSetWatchesRequest &>(zk_request));
        case Coordination::OpNum::SetWatch2:
            return function(static_cast<Coordination::ZooKeeperSetWatches2Request &>(zk_request));
        case Coordination::OpNum::CheckWatch:
            return function(static_cast<Coordination::ZooKeeperCheckWatchRequest &>(zk_request));
        case Coordination::OpNum::RemoveWatch:
            return function(static_cast<Coordination::ZooKeeperRemoveWatchRequest &>(zk_request));
        default:
            throw Exception{DB::ErrorCodes::LOGICAL_ERROR, "Unexpected request type: {}", zk_request.getOpNum()};
    }
}

bool isRemoveNodeDelta(const KeeperDelta & delta)
{
    if (const auto * op = std::get_if<LSMTDelta>(&delta.operation))
        return op->new_node.action == Coordination::Storage::NodeAction::Remove;
    else
        return std::holds_alternative<RemoveNodeDelta>(delta.operation);
}

bool isCreateNodeDelta(const KeeperDelta & delta)
{
    if (const auto * op = std::get_if<LSMTDelta>(&delta.operation))
        return op->new_node.action == Coordination::Storage::NodeAction::Create;
    else
        return std::holds_alternative<CreateNodeDelta>(delta.operation);
}

bool takeNodeStatsFromUpdateDelta(std::string_view path, const KeeperStorage::DeltaRange & deltas, Coordination::Stat & out_stat)
{
    for (auto it = deltas.end(); it != deltas.begin();)
    {
        --it;
        if (it->path != path)
            continue;
        if (const auto * update_delta = std::get_if<UpdateNodeStatDelta>(&it->operation))
        {
            update_delta->new_stats.setResponseStat(out_stat);
            return true;
        }
        if (const auto * lsmt_delta = std::get_if<LSMTDelta>(&it->operation))
        {
            if (lsmt_delta->new_node.action == Coordination::Storage::NodeAction::Update)
            {
                lsmt_delta->new_node.stats.setResponseStat(out_stat);
                return true;
            }
        }
    }
    return false;
}

/// The new value of the node of an `Increment` request, if the request was preprocessed successfully.
std::optional<Int64> getIncrementedValue(const KeeperStorage::DeltaRange & deltas)
{
    for (const auto & delta : deltas)
    {
        if (const auto * incremented_value = std::get_if<IncrementedValueDelta>(&delta.operation))
            return incremented_value->value;
    }
    return std::nullopt;
}

/// The value of the node of an `Increment` request is a decimal number, and there is nothing else in the data of the node.
/// All replicas must parse it in the same way, whatever their versions are, so it is `std::from_chars`, which is not going to become more permissive.
bool tryParseValueToIncrement(std::string_view data, Int64 & value)
{
    const auto [parsed_end, error] = std::from_chars(data.data(), data.data() + data.size(), value);
    return error == std::errc() && parsed_end == data.data() + data.size();
}

/// The requests of a multi request that follow an `Increment` request with a placeholder get the new value instead of the placeholder,
/// see `Coordination::IncrementRequest`.
///
/// A multi request is walked three times: when it is preprocessed, when it is processed, and when its watches are processed.
/// The requests must be the same every time, so the value is always taken from the deltas of the `Increment` request,
/// and the requests of the multi request itself are not changed: a request with a placeholder is copied.
class IncrementedValueSubstitution
{
public:
    /// Remembers the placeholder and the value of the request, if it is an `Increment` request with a placeholder.
    /// `deltas` are the deltas of the request.
    void update(const Coordination::ZooKeeperRequest & request, const KeeperStorage::DeltaRange & deltas)
    {
        if (request.getOpNum() != Coordination::OpNum::Increment)
            return;

        const auto & increment_request = static_cast<const Coordination::ZooKeeperIncrementRequest &>(request);
        if (increment_request.placeholder.empty())
            return;

        const auto incremented_value = getIncrementedValue(deltas);
        if (!incremented_value)
            onStorageInconsistency("Missing value of an Increment request in its deltas");

        placeholder = increment_request.placeholder;
        value = std::to_string(*incremented_value);

        /// For every prefix of the placeholder, the length of its longest proper prefix that is also its suffix.
        /// The length of the placeholder is checked when the request is preprocessed.
        chassert(placeholder.size() <= placeholder_borders.size());
        placeholder_borders[0] = 0;
        for (size_t i = 1, border = 0; i < placeholder.size(); ++i)
        {
            while (border > 0 && placeholder[i] != placeholder[border])
                border = placeholder_borders[border - 1];
            if (placeholder[i] == placeholder[border])
                ++border;
            placeholder_borders[i] = static_cast<UInt16>(border);
        }
    }

    /// Returns the request itself if there is nothing to replace in it.
    [[nodiscard]] Coordination::ZooKeeperRequestPtr apply(const Coordination::ZooKeeperRequestPtr & request) const
    {
        if (placeholder.empty())
            return request;

        switch (request->getOpNum())
        {
            case Coordination::OpNum::Create:
            case Coordination::OpNum::Create2:
            case Coordination::OpNum::CreateContainer:
            case Coordination::OpNum::CreateIfNotExists:
            case Coordination::OpNum::CreateTTL:
            {
                const auto & original = static_cast<const Coordination::ZooKeeperCreateRequest &>(*request);
                if (!hasPlaceholder(original.path) && !hasPlaceholder(original.data))
                    return request;
                auto result = std::make_shared<Coordination::ZooKeeperCreateRequest>(original);
                replace(result->path);
                replace(result->data);
                return result;
            }
            case Coordination::OpNum::Set:
            {
                const auto & original = static_cast<const Coordination::ZooKeeperSetRequest &>(*request);
                if (!hasPlaceholder(original.path) && !hasPlaceholder(original.data))
                    return request;
                auto result = std::make_shared<Coordination::ZooKeeperSetRequest>(original);
                replace(result->path);
                replace(result->data);
                return result;
            }
            case Coordination::OpNum::Remove:
            case Coordination::OpNum::TryRemove:
                return applyToPath<Coordination::ZooKeeperRemoveRequest>(request);
            case Coordination::OpNum::RemoveRecursive:
                return applyToPath<Coordination::ZooKeeperRemoveRecursiveRequest>(request);
            case Coordination::OpNum::Check:
            case Coordination::OpNum::CheckNotExists:
            case Coordination::OpNum::CheckStat:
                return applyToPath<Coordination::ZooKeeperCheckRequest>(request);
            case Coordination::OpNum::Increment:
                return applyToPath<Coordination::ZooKeeperIncrementRequest>(request);
            default:
                return request;
        }
    }

private:
    template <typename Request>
    [[nodiscard]] Coordination::ZooKeeperRequestPtr applyToPath(const Coordination::ZooKeeperRequestPtr & request) const
    {
        const auto & original = static_cast<const Request &>(*request);
        if (!hasPlaceholder(original.path))
            return request;
        auto result = std::make_shared<Request>(original);
        replace(result->path);
        return result;
    }

    /// The position of the first occurrence of the placeholder in the text at or after `from`, or `npos`.
    /// It is the search of Knuth, Morris and Pratt: the time is linear in the size of the text, whatever the text and the placeholder are.
    /// `std::string::find` does not promise that, and the text and the placeholder are chosen by the client.
    [[nodiscard]] size_t findPlaceholder(std::string_view text, size_t from) const
    {
        size_t matched = 0;
        for (size_t i = from; i < text.size(); ++i)
        {
            while (matched > 0 && text[i] != placeholder[matched])
                matched = placeholder_borders[matched - 1];
            if (text[i] == placeholder[matched])
                ++matched;
            if (matched == placeholder.size())
                return i + 1 - placeholder.size();
        }
        return String::npos;
    }

    [[nodiscard]] bool hasPlaceholder(const String & text) const { return findPlaceholder(text, 0) != String::npos; }

    /// The occurrences are taken from left to right, and the value is not looked at again.
    /// The value is not longer than the placeholder, so the text does not become longer.
    /// The text is written once, so the time is linear in its size, however many occurrences it has.
    void replace(String & text) const
    {
        size_t pos = findPlaceholder(text, 0);
        if (pos == String::npos)
            return;

        String result;
        result.reserve(text.size());
        size_t copied = 0;
        while (pos != String::npos)
        {
            result.append(text, copied, pos - copied);
            result += value;
            copied = pos + placeholder.size();
            pos = findPlaceholder(text, copied);
        }
        result.append(text, copied);
        text = std::move(result);
    }

    String placeholder;
    String value;
    std::array<UInt16, Coordination::IncrementRequest::MAX_PLACEHOLDER_SIZE> placeholder_borders{};
};

}

/// ========== Request implementations ==========

/// Default implementations ///

/// For most read requests, processLocal can be called for multiple consecutive read requests in
/// parallel. So it must be thread-safe and shouldn't depend on the order of requests.
/// In particular, it shouldn't read or write watches.
/// Requests that need to access watches are excluded from parallel execution in processLocalRequests.
/// processLocal is not allowed to lock storage_mutex as the caller is already holding it
/// (trying to lock it recursively may deadlock if another thread is trying to lock it exclusively).
template <std::derived_from<Coordination::ZooKeeperRequest> T>
Coordination::ZooKeeperResponsePtr
processLocal(const T & zk_request, KeeperStorage & /*storage*/, int64_t /*session_id*/, bool /*check_acl*/)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Local processing not supported for request with type {}", zk_request.getOpNum());
}

/// Applies changes to UncommittedState and staging.{deltas,digest}.
/// If returns non-ZOK, the caller rolls back all added deltas and adds an ErrorDelta instead.
template <std::derived_from<Coordination::ZooKeeperRequest> T>
Coordination::Error preprocess(
    const T & /*zk_request*/,
    KeeperStorage & /*storage*/,
    int64_t /*session_id*/,
    bool /*check_acl*/,
    int64_t /*time*/,
    const KeeperContext & /*keeper_context*/)
{
    return {};
}

template <std::derived_from<Coordination::ZooKeeperRequest> T>
std::pair<KeeperResponsesForSessions, Int64>
processWatches(const T & /*zk_request*/, KeeperStorage::DeltaRange /*deltas*/, KeeperStorage & /*storage*/, int64_t /*session_id*/)
{
    return {};
}

/// Default implementations ///

/// HEARTBEAT Request ///
static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperHeartbeatRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    Coordination::ZooKeeperResponsePtr response_ptr = zk_request.makeResponse();
    response_ptr->error = storage.commit(deltas);
    return response_ptr;
}
/// HEARTBEAT Request ///

/// SYNC Request ///
static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperSyncRequest & zk_request, KeeperStorage & /* storage */, KeeperStorage::DeltaRange /* deltas */, int64_t /*session_id*/)
{
    auto response = std::make_shared<Coordination::ZooKeeperSyncResponse>();
    response->path = zk_request.path;
    return response;
}
/// SYNC Request ///

/// CREATE Request ///
static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperCreateRequest & /*zk_request*/,
    KeeperStorage::DeltaRange deltas,
    KeeperStorage & storage,
    int64_t /*session_id*/)
{
    for (const auto & delta : deltas)
    {
        if (isCreateNodeDelta(delta))
            return storage.processWatchesImpl(delta.path, Coordination::Event::CREATED);
    }

    return {};
}

template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperCreateRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t time,
    const KeeperContext & keeper_context)
{
    auto parent_path = Coordination::parentNodePath(zk_request.path);
    auto parent_node_ref = storage.nodes.getUncommittedNode(parent_path);
    const auto * parent_node = parent_node_ref.get();
    if (parent_node == nullptr)
        return Coordination::Error::ZNONODE;

    if (check_acl && !storage.checkACL(parent_node->stats.acl_id, Coordination::ACL::Create, session_id, /*committed=*/ false))
        return Coordination::Error::ZNOAUTH;

    if (parent_node->stats.isEphemeral())
        return Coordination::Error::ZNOCHILDRENFOREPHEMERALS;

    if (parent_node->stats.isTTL())
        return Coordination::Error::ZBADARGUMENTS;

    std::string path_created = zk_request.path;
    if (zk_request.is_sequential)
    {
        if (zk_request.not_exists)
            return Coordination::Error::ZBADARGUMENTS;

        auto seq_num = parent_node->stats.getSeqNum();

        fmt::format_to(std::back_inserter(path_created), "{:0>10}", seq_num);
    }

    if (Coordination::matchPath(path_created, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH)
    {
        LOG_ERROR(getLogger("KeeperStorage"), "Trying to create a node inside the internal Keeper path ({}) which is not allowed. Path: {}", keeper_system_path, path_created);
        return Coordination::Error::ZBADARGUMENTS;
    }

    auto child_node_ref = storage.nodes.getUncommittedNode(path_created);
    if (child_node_ref.get() != nullptr)
    {
        if (zk_request.getOpNum() == Coordination::OpNum::CreateIfNotExists)
            return Coordination::Error::ZOK;

        return Coordination::Error::ZNODEEXISTS;
    }

    if (Coordination::getBaseNodeName(path_created).empty())
        return Coordination::Error::ZBADARGUMENTS;

    if (zk_request.include_ttl)
    {
        if (zk_request.is_ephemeral)
            return Coordination::Error::ZBADARGUMENTS;
        /// Reject non-positive or unbounded TTL — matches ZK's MAX_TTL bound and
        /// prevents `time + ttl` overflow when computing destroy_time.
        if (zk_request.ttl <= 0 || zk_request.ttl > MAX_KEEPER_TTL_MS)
            return Coordination::Error::ZBADARGUMENTS;
    }

    Coordination::ACLs node_acls;
    if (!fixupACL(zk_request.acls, session_id, storage.uncommitted_state, keeper_context.shouldBlockACL(), node_acls))
        return Coordination::Error::ZINVALIDACL;

    if (zk_request.is_ephemeral)
        storage.uncommitted_state.ephemerals[session_id].emplace(path_created);

    int32_t parent_cversion = zk_request.parent_cversion;

    KeeperNodeStats new_parent_stats = parent_node->stats;
    new_parent_stats.increaseSeqNum();

    if (parent_cversion == -1)
        ++new_parent_stats.cversion;
    else if (parent_cversion > new_parent_stats.cversion)
        new_parent_stats.cversion = parent_cversion;

    new_parent_stats.pzxid = std::max(storage.staging.zxid, new_parent_stats.pzxid);

    new_parent_stats.increaseNumChildren();

    KeeperNodeStats stats;
    stats.czxid = storage.staging.zxid;
    stats.mzxid = storage.staging.zxid;
    stats.pzxid = storage.staging.zxid;
    stats.setCTime(time);
    stats.mtime = time;
    stats.acl_id = storage.acl_map.convertACLs(node_acls);
    stats.data_size = static_cast<int32_t>(zk_request.data.size());
    if (zk_request.is_ephemeral)
        stats.makeEphemeral(session_id);
    else if (zk_request.include_ttl)
        stats.makeTTL(zk_request.ttl);
    else if (zk_request.is_container)
        stats.makeContainer();

    storage.nodes.prepareCreateNode(
        parent_path, std::move(parent_node_ref), new_parent_stats,
        path_created, std::move(child_node_ref), stats, zk_request.data, storage.staging);

    return Coordination::Error::ZOK;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperCreateRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperCreateRequest);

    auto response = std::static_pointer_cast<Coordination::ZooKeeperCreateResponse>(zk_request.makeResponse());

    if (deltas.empty())
    {
        chassert(zk_request.not_exists);
        response->path_created = zk_request.getPath();
        response->error = Coordination::Error::ZOK;
        return response;
    }

    /// Extract information from the Delta that creates the node.
    bool found_delta = false;
    std::string created_path;
    Coordination::Stat * response_stat = nullptr;
    if (response->getOpNum() == Coordination::OpNum::Create2 ||
        response->getOpNum() == Coordination::OpNum::CreateTTL ||
        response->getOpNum() == Coordination::OpNum::CreateContainer)
        response_stat = &static_cast<Coordination::ZooKeeperCreate2Response &>(*response).zstat;
    for (const KeeperDelta & delta : deltas)
    {
        if (const auto * lsmt_op = std::get_if<LSMTDelta>(&delta.operation))
        {
            if (lsmt_op->new_node.action == Coordination::Storage::NodeAction::Create)
            {
                found_delta = true;
                if (response_stat)
                    lsmt_op->new_node.stats.setResponseStat(*response_stat);
            }
        }
        else if (const auto * create_op = std::get_if<CreateNodeDelta>(&delta.operation))
        {
            found_delta = true;
            if (response_stat)
                create_op->stat.setResponseStat(*response_stat);
        }
        if (found_delta)
        {
            created_path = delta.path;
            break;
        }
    }

    if (const auto result = storage.commit(std::move(deltas)); result != Coordination::Error::ZOK)
    {
        response->error = result;
        return response;
    }
    if (!found_delta)
        onStorageInconsistency("Unexpected deltas for Create request");

    response->path_created = std::move(created_path);
    response->error = Coordination::Error::ZOK;
    return response;
}
/// CREATE Request ///

/// GET Request ///
template <typename Storage>
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperGetRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    ProfileEvents::increment(ProfileEvents::KeeperGetRequest);
    auto response = std::make_shared<Coordination::ZooKeeperGetResponse>();

    if (zk_request.path == Coordination::keeper_config_path)
    {
        response->data = serializeClusterConfig(
            storage.keeper_context->getDispatcher()->getStateMachine().getClusterConfig());
        response->error = Coordination::Error::ZOK;
        return response;
    }

    if (zk_request.path == Coordination::keeper_max_request_size_path)
    {
        // Served from the live setting so hot-reloads are reflected; 0 == unlimited.
        const size_t max_request_size
            = storage.keeper_context->getCoordinationSettings()[CoordinationSetting::max_request_size];
        response->data = std::to_string(max_request_size);
        response->error = Coordination::Error::ZOK;
        return response;
    }

    auto node_holder = storage.nodes.getCommittedNode(zk_request.path);
    const auto * node = node_holder.get();
    if (node == nullptr)
    {
        response->error = Coordination::Error::ZNONODE;
    }
    else
    {
        if (check_acl && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
        {
            response->error = Coordination::Error::ZNOAUTH;
            return response;
        }

        node->stats.setResponseStat(response->stat);
        auto data = node->getData();
        response->data = std::string(data);
        response->error = Coordination::Error::ZOK;
    }

    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperGetRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// GET Request ///

/// REMOVE Request ///
static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperRemoveRequest & zk_request,
    KeeperStorage::DeltaRange deltas,
    KeeperStorage & storage,
    int64_t /*session_id*/)
{
    for (const auto & delta : deltas)
    {
        if (isRemoveNodeDelta(delta))
            return storage.processWatchesImpl(zk_request.getPath(), Coordination::Event::DELETED);
    }
    return {};
}

template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperRemoveRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t time,
    const KeeperContext & /*keeper_context*/)
{
    if (Coordination::matchPath(zk_request.path, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH)
    {
        LOG_ERROR(getLogger("KeeperStorage"), "Trying to delete an internal Keeper path ({}) which is not allowed", zk_request.path);
        return Coordination::Error::ZBADARGUMENTS;
    }

    /// The internal TTL/container garbage collector sessions have no ACLs and are server-issued;
    /// they must be allowed to remove a node regardless of user-level Delete ACLs.
    const bool is_ttl_gc_remove = zk_request.try_remove && session_id == keeper_internal_ttl_garbage_collector_session_id;
    const bool is_container_gc_remove = zk_request.try_remove && session_id == keeper_internal_container_garbage_collector_session_id;

    auto parent_path = Coordination::parentNodePath(zk_request.path);
    auto parent_node_ref = storage.nodes.getUncommittedNode(parent_path);
    const auto * parent_node = parent_node_ref.get();

    if (!parent_node)
        return zk_request.try_remove ? Coordination::Error::ZOK : Coordination::Error::ZNONODE;

    const bool is_internal_gc_remove = is_ttl_gc_remove || is_container_gc_remove;
    if (check_acl && !is_internal_gc_remove &&
        !storage.checkACL(parent_node->stats.acl_id, Coordination::ACL::Delete, session_id, /*committed=*/ false))
        return Coordination::Error::ZNOAUTH;

    KeeperNodeStats new_parent_stats = parent_node->stats;

    if (zk_request.restored_from_zookeeper_log && new_parent_stats.pzxid < storage.staging.zxid)
        new_parent_stats.pzxid = storage.staging.zxid;

    auto node_ref = storage.nodes.getUncommittedNode(zk_request.path);
    const auto * node = node_ref.get();

    if (!node)
    {
        if (zk_request.try_remove)
            return Coordination::Error::ZOK;

        if (zk_request.restored_from_zookeeper_log)
        {
            storage.nodes.prepareUpdateNodeStat(parent_path, std::move(parent_node_ref), new_parent_stats, storage.staging);
            return Coordination::Error::ZOK;
        }

        return Coordination::Error::ZNONODE;
    }

    if (check_acl && !is_internal_gc_remove &&
        storage.keeper_context->getCoordinationSettings()[CoordinationSetting::check_node_acl_on_remove] &&
        !storage.checkACL(node->stats.acl_id, Coordination::ACL::Delete, session_id, /*committed=*/ false))
        return Coordination::Error::ZNOAUTH;

    if (zk_request.version != -1 && zk_request.version != node->stats.version)
    {
        if (zk_request.try_remove)
            return {};

        return Coordination::Error::ZBADVERSION;
    }

    if (is_ttl_gc_remove)
    {
        /// Re-check TTL expiration, in case user requests bumped modification time or re-created the
        /// node after garbage collector decided to delete it.
        if (!node->stats.isTTL() || time < node->stats.destroyTime())
            return {};
    }
    /// Similarly re-check container deletions. This has ABA problem: the container could be removed
    /// and re-created since the GC request was issued. In this case we may delete a newly created
    /// node too early, before container_gc_max_never_used_interval_ms elapsed. This is ok and
    /// not worth fixing, and ZooKeeper behaves the same way.
    if (is_container_gc_remove)
    {
        if (!node->stats.isContainer() || node->stats.getNumChildren() != 0)
            return {};
    }

    if (node->stats.getNumChildren() != 0)
    {
        if (zk_request.try_remove)
            return {};

        return Coordination::Error::ZNOTEMPTY;
    }

    ++new_parent_stats.cversion;
    new_parent_stats.decreaseNumChildren();

    if (node->stats.isEphemeral())
    {
        /// try deleting the ephemeral node from the uncommitted state
        unregisterEphemeralPath(storage.uncommitted_state.ephemerals, node->stats.getEphemeralOwner(), zk_request.path, /*throw_if_missing=*/false);
    }

    storage.nodes.prepareUpdateNodeStat(parent_path, std::move(parent_node_ref), new_parent_stats, storage.staging);
    storage.nodes.prepareRemoveNodeWithoutUpdatingParent(zk_request.path, std::move(node_ref), storage.staging);

    return Coordination::Error::ZOK;
}

static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperRemoveRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperRemoveRequest);

    auto response = zk_request.makeResponse();

    if (deltas.empty())
    {
        chassert(zk_request.try_remove);
        response->error = Coordination::Error::ZOK;
        return response;
    }

    response->error = storage.commit(std::move(deltas));
    return response;
}

/// REMOVE Request ///

/// REMOVERECURSIVE Request ///

static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperRemoveRecursiveRequest & /*zk_request*/,
    KeeperStorage::DeltaRange deltas,
    KeeperStorage & storage,
    int64_t /*session_id*/)
{
    KeeperResponsesForSessions responses;
    Int64 total_removed_watches = 0;
    for (const auto & delta : deltas)
    {
        if (isRemoveNodeDelta(delta))
        {
            auto [new_responses, removed_watches] = storage.processWatchesImpl(delta.path, Coordination::Event::DELETED);
            responses.insert(responses.end(), std::make_move_iterator(new_responses.begin()), std::make_move_iterator(new_responses.end()));
            total_removed_watches += removed_watches;
        }
    }

    return {responses, total_removed_watches};
}

template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperRemoveRecursiveRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t /* time */,
    const KeeperContext & /*keeper_context*/)
{
    if (Coordination::matchPath(zk_request.path, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH)
    {
        LOG_ERROR(getLogger("KeeperStorage"), "Trying to delete (recursive) an internal Keeper path ({}) which is not allowed", zk_request.path);
        return Coordination::Error::ZBADARGUMENTS;
    }

    if (zk_request.path == "/")
        /// Refuse to removeRecursive the root node.
        /// Alternatively, we could allow it but skip removing system nodes and the "/" itself.
        return Coordination::Error::ZBADARGUMENTS;

    auto parent_path = Coordination::parentNodePath(zk_request.path);
    auto parent_node_ref = storage.nodes.getUncommittedNode(parent_path);
    const auto * parent_node = parent_node_ref.get();

    if (!parent_node)
        return Coordination::Error::ZOK;

    if (check_acl && !storage.checkACL(parent_node->stats.acl_id, Coordination::ACL::Delete, session_id, /*committed=*/ false))
        return Coordination::Error::ZNOAUTH;

    KeeperNodeStats new_parent_stats = parent_node->stats;

    /// The visit order differs between replicas, so the result must depend only on the subtree size and its set of nodes.
    bool has_node_without_delete_permission = false;
    std::deque<std::pair<std::string, typename Storage::UncommittedNodeRef>> nodes_to_remove;
    bool visited_all = storage.nodes.visitUncommittedRecursive(zk_request.path, zk_request.remove_nodes_limit,
            [&](std::string_view path, typename Storage::UncommittedNodeRef && uncommitted_ref)
            {
                /// Note: this might be called with storage_mutex locked, make sure to not try to
                /// lock it again or we'll deadlock.
                /// (If needed, we could change KeeperLSMTNodesStorage::visitUncommittedRecursive
                ///  to defer these calls until after unlocking the mutex.)

                if (check_acl && !storage.checkACL(uncommitted_ref.get()->stats.acl_id, Coordination::ACL::Delete, session_id, /*committed=*/false))
                    has_node_without_delete_permission = true;
                else
                    nodes_to_remove.emplace_back(std::string{path}, std::move(uncommitted_ref));
                return true;
            });

    if (!visited_all)
        return Coordination::Error::ZNOTEMPTY;

    if (has_node_without_delete_permission)
        return Coordination::Error::ZNOAUTH;

    if (nodes_to_remove.empty())
        /// The node doesn't exist. Don't update parent.
        return Coordination::Error::ZOK;

    ++new_parent_stats.cversion;
    new_parent_stats.decreaseNumChildren();

    for (const auto & [path, uncommitted_ref] : nodes_to_remove)
    {
        if (uncommitted_ref.get()->stats.isEphemeral())
        {
            unregisterEphemeralPath(
                storage.uncommitted_state.ephemerals, uncommitted_ref.get()->stats.getEphemeralOwner(), path, /*throw_if_missing=*/false);
        }
    }

    storage.nodes.prepareUpdateNodeStat(parent_path, std::move(parent_node_ref), new_parent_stats, storage.staging);

    /// Remove children before parents (the traversal above is pre-order).
    for (auto it = nodes_to_remove.rbegin(); it != nodes_to_remove.rend(); ++it)
        storage.nodes.prepareRemoveNodeWithoutUpdatingParent(it->first, std::move(it->second), storage.staging);

    return Coordination::Error::ZOK;
}

static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperRemoveRecursiveRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperRemoveRequest);

    Coordination::ZooKeeperResponsePtr response_ptr = zk_request.makeResponse();
    response_ptr->error = storage.commit(std::move(deltas));
    return response_ptr;
}

/// REMOVERECURSIVE Request ///

/// LISTRECURSIVE Request ///
template <typename Storage>
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperListRecursiveRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    ProfileEvents::increment(ProfileEvents::KeeperListRecursiveRequest);
    auto response = std::make_shared<Coordination::ZooKeeperListRecursiveResponse>();

    auto root_node_holder = storage.nodes.getCommittedNode(zk_request.path);
    const auto * root_node = root_node_holder.get();
    if (root_node == nullptr)
    {
        response->error = Coordination::Error::ZNONODE;
        return response;
    }

    if (check_acl && !storage.checkACL(root_node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
    {
        response->error = Coordination::Error::ZNOAUTH;
        return response;
    }

    response->children.push_back(std::string{zk_request.path});
    bool reached_limit = false;
    for (size_t frontier = 0; frontier < response->children.size(); ++frontier)
    {
        const std::string & current_path = response->children[frontier];
        std::filesystem::path current_path_fs(current_path);

        std::vector<std::string> children_names = storage.nodes.listCommittedChildrenNames(current_path);
        for (const std::string & child_name : children_names)
        {
            std::string child_path = (current_path_fs / child_name).generic_string();

            if (check_acl)
            {
                const auto child_node_holder = storage.nodes.getCommittedNode(child_path);
                const auto * child_node = child_node_holder.get();
                chassert(child_node != nullptr);
                if (!storage.checkACL(child_node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
                    continue;
            }

            if (response->children.size() - 1 >= zk_request.children_nodes_limit)
            {
                reached_limit = true;
                break;
            }
            response->children.emplace_back(child_path);
        }

        if (reached_limit)
            break;
    }

    /// Remove the root path
    response->children.erase(response->children.begin());

    response->error = Coordination::Error::ZOK;
    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperListRecursiveRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// LISTRECURSIVE Request ///

/// EXISTS Request ///
template <typename Storage>
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperExistsRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    ProfileEvents::increment(ProfileEvents::KeeperExistsRequest);
    auto response = std::make_shared<Coordination::ZooKeeperExistsResponse>();

    auto node_holder = storage.nodes.getCommittedNode(zk_request.path);
    const auto * node = node_holder.get();
    if (node == nullptr)
    {
        response->error = Coordination::Error::ZNONODE;
    }
    else
    {
        if (check_acl && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
        {
            response->error = Coordination::Error::ZNOAUTH;
            return response;
        }

        node->stats.setResponseStat(response->stat);
        response->error = Coordination::Error::ZOK;
    }

    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperExistsRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// EXISTS Request ///

/// SET Request ///
static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperSetRequest & zk_request,
    KeeperStorage::DeltaRange /*deltas*/,
    KeeperStorage & storage,
    int64_t /*session_id*/)
{
    return storage.processWatchesImpl(zk_request.getPath(), Coordination::Event::CHANGED);
}

template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperSetRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t time,
    const KeeperContext & /*keeper_context*/)
{
    if (Coordination::matchPath(zk_request.path, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH)
    {
        LOG_ERROR(getLogger("KeeperStorage"), "Trying to update an internal Keeper path ({}) which is not allowed", zk_request.path);
        return Coordination::Error::ZBADARGUMENTS;
    }

    auto node_ref = storage.nodes.getUncommittedNode(zk_request.path);
    const auto * node = node_ref.get();

    if (!node)
        return Coordination::Error::ZNONODE;

    if (check_acl && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Write, session_id, /*committed=*/ false))
        return Coordination::Error::ZNOAUTH;

    if (zk_request.version != -1 && zk_request.version != node->stats.version)
        return Coordination::Error::ZBADVERSION;

    KeeperNodeStats new_stats = node->stats;
    new_stats.version++;
    new_stats.mzxid = storage.staging.zxid;
    new_stats.mtime = time;
    new_stats.data_size = static_cast<uint32_t>(zk_request.data.size());
    storage.nodes.prepareUpdateNodeDataAndStat(zk_request.path, std::move(node_ref), new_stats, zk_request.data, storage.staging);

    if (zk_request.path != "/")
    {
        auto parent_path = Coordination::parentNodePath(zk_request.path);
        auto parent_node_ref = storage.nodes.getUncommittedNode(parent_path);
        const auto * parent_node = parent_node_ref.get();
        KeeperNodeStats new_parent_stats = parent_node->stats;
        ++new_parent_stats.cversion;
        storage.nodes.prepareUpdateNodeStat(parent_path, std::move(parent_node_ref), new_parent_stats, storage.staging);
    }

    return Coordination::Error::ZOK;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperSetRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperSetRequest);

    auto response = std::make_shared<Coordination::ZooKeeperSetResponse>();

    bool found_delta = takeNodeStatsFromUpdateDelta(zk_request.path, deltas, response->stat);
    if (const auto result = storage.commit(std::move(deltas)); result != Coordination::Error::ZOK)
    {
        response->error = result;
        return response;
    }
    if (!found_delta)
        onStorageInconsistency("Unexpected deltas for Set request");

    response->error = Coordination::Error::ZOK;
    return response;
}
/// SET Request ///

/// INCREMENT Request ///
static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperIncrementRequest & zk_request,
    KeeperStorage::DeltaRange deltas,
    KeeperStorage & storage,
    int64_t /*session_id*/)
{
    for (const auto & delta : deltas)
    {
        if (isCreateNodeDelta(delta))
            return storage.processWatchesImpl(delta.path, Coordination::Event::CREATED);
    }

    return storage.processWatchesImpl(zk_request.getPath(), Coordination::Event::CHANGED);
}

template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperIncrementRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t time,
    const KeeperContext & keeper_context)
{
    /// A replacement must not make a request longer, see `IncrementedValueSubstitution`.
    if (!zk_request.placeholder.empty()
        && (zk_request.placeholder.size() < Coordination::IncrementRequest::MIN_PLACEHOLDER_SIZE
            || zk_request.placeholder.size() > Coordination::IncrementRequest::MAX_PLACEHOLDER_SIZE))
        return Coordination::Error::ZBADARGUMENTS;

    if (zk_request.delta < 1)
        return Coordination::Error::ZBADARGUMENTS;

    if (Coordination::matchPath(zk_request.path, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH)
    {
        LOG_ERROR(getLogger("KeeperStorage"), "Trying to increment an internal Keeper path ({}) which is not allowed", zk_request.path);
        return Coordination::Error::ZBADARGUMENTS;
    }

    /// The value of the existing node, if it is a number.
    bool node_exists = false;
    std::optional<Int64> old_value;
    {
        auto node_ref = storage.nodes.getUncommittedNode(zk_request.path);
        if (const auto * node = node_ref.get())
        {
            node_exists = true;

            /// The check is before the data is looked at, so the error does not tell anything about the data.
            if (check_acl && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Write, session_id, /*committed=*/ false))
                return Coordination::Error::ZNOAUTH;

            Int64 parsed_value = 0;
            if (tryParseValueToIncrement(node->getData(), parsed_value))
                old_value = parsed_value;
        }
    }

    /// The node is changed in the same way as by a `Set` request, or it is created in the same way as by a `Create` request,
    /// with all the checks of these requests. A new node gets the value as if it was 0 before.
    Int64 new_value = zk_request.delta;
    Coordination::Error error = Coordination::Error::ZOK;
    if (node_exists)
    {
        if (!old_value || *old_value > std::numeric_limits<Int64>::max() - zk_request.delta)
            return Coordination::Error::ZBADARGUMENTS;

        new_value = *old_value + zk_request.delta;

        Coordination::ZooKeeperSetRequest set_request;
        set_request.path = zk_request.path;
        set_request.data = std::to_string(new_value);
        error = preprocess(set_request, storage, session_id, check_acl, time, keeper_context);
    }
    else
    {
        Coordination::ZooKeeperCreateRequest create_request;
        create_request.path = zk_request.path;
        create_request.data = std::to_string(new_value);
        create_request.acls = zk_request.acls;
        error = preprocess(create_request, storage, session_id, check_acl, time, keeper_context);
    }

    if (error != Coordination::Error::ZOK)
        return error;

    storage.staging.deltas.emplace_back(storage.staging.zxid, IncrementedValueDelta{new_value});
    return Coordination::Error::ZOK;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperIncrementRequest & /*zk_request*/, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperIncrementRequest);

    auto response = std::make_shared<Coordination::ZooKeeperIncrementResponse>();

    const auto incremented_value = getIncrementedValue(deltas);
    if (const auto result = storage.commit(std::move(deltas)); result != Coordination::Error::ZOK)
    {
        response->error = result;
        return response;
    }
    if (!incremented_value)
        onStorageInconsistency("Unexpected deltas for Increment request");

    response->value = *incremented_value;
    response->error = Coordination::Error::ZOK;
    return response;
}
/// INCREMENT Request ///

/// CHECK WATCHES Request ///
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperCheckWatchRequest & zk_request, KeeperStorage & storage, int64_t session_id, bool /*check_acl*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperCheckWatchRequest);
    auto response = zk_request.makeResponse();

    if (!magic_enum::enum_contains(zk_request.type))
        response->error = Coordination::Error::ZBADARGUMENTS;
    else if (!storage.containsWatch(zk_request.getPath(), zk_request.type, session_id))
        response->error = Coordination::Error::ZNOWATCHER;
    return response;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperCheckWatchRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// CHECK WATCHES Request ///

/// REMOVE WATCHES Request ///
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperRemoveWatchRequest & zk_request, KeeperStorage & storage, int64_t session_id, bool /*check_acl*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperRemoveWatchRequest);
    auto response = zk_request.makeResponse();

    if (!magic_enum::enum_contains(zk_request.type))
        response->error = Coordination::Error::ZBADARGUMENTS;
    else if (!storage.removePersistentWatch(zk_request.path, zk_request.type, session_id))
        response->error = Coordination::Error::ZNOWATCHER;

    return response;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperRemoveWatchRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// REMOVE WATCHES Request ///

/// ADD WATCHES Request ///
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperAddWatchRequest & zk_request, KeeperStorage & storage, int64_t session_id, bool /*check_acl*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperAddWatchRequest);
    auto response = zk_request.makeResponse();

    if (!magic_enum::enum_contains(zk_request.mode))
        response->error = Coordination::Error::ZBADARGUMENTS;
    else
        storage.addPersistentWatch(zk_request.path, zk_request.mode, session_id);
    return response;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperAddWatchRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// ADD WATCHES Request ///

/// SET WATCHES Request ///
static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperSetWatchesRequest & zk_request,
    KeeperStorage::DeltaRange /*deltas*/,
    KeeperStorage & storage,
    int64_t session_id)
{
    auto watch_responses = storage.setWatches(
        zk_request.zxid, zk_request.data_watches, zk_request.child_watches, zk_request.exist_watches, {}, {}, session_id);
    return {std::move(watch_responses), 0};
}

static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperSetWatchesRequest & zk_request, KeeperStorage & /*storage*/, int64_t /*session_id*/, bool /*check_acl*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperSetWatchesRequest);
    auto response_ptr = zk_request.makeResponse();
    response_ptr->error = Coordination::Error::ZOK;
    return response_ptr;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperSetWatchesRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// SET WATCHES Request ///

/// SET WATCHES 2 Request ///
static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperSetWatches2Request & zk_request,
    KeeperStorage::DeltaRange /*deltas*/,
    KeeperStorage & storage,
    int64_t session_id)
{
    auto watch_responses = storage.setWatches(
        zk_request.zxid,
        zk_request.data_watches,
        zk_request.child_watches,
        zk_request.exist_watches,
        zk_request.persistent_watches,
        zk_request.persistent_recursive_watches,
        session_id);
    return {std::move(watch_responses), 0};
}

static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperSetWatches2Request & zk_request, KeeperStorage & /*storage*/, int64_t /*session_id*/, bool /*check_acl*/)
{
    ProfileEvents::increment(ProfileEvents::KeeperSetWatchesRequest);
    auto response_ptr = zk_request.makeResponse();
    response_ptr->error = Coordination::Error::ZOK;
    return response_ptr;
}

static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperSetWatches2Request & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// SET WATCHES 2 Request ///

/// LIST Request ///
template <typename Storage>
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperListRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    ProfileEvents::increment(ProfileEvents::KeeperListRequest);
    auto response = std::static_pointer_cast<Coordination::ZooKeeperListResponse>(zk_request.makeResponse());

    auto node_holder = storage.nodes.getCommittedNode(zk_request.path);
    const auto * node = node_holder.get();
    if (node == nullptr)
    {
        response->error = Coordination::Error::ZNONODE;
        return response;
    }

    auto auth_error = [&]() -> Coordination::ZooKeeperResponsePtr
    {
        response->names.clear();
        response->stats.clear();
        response->data.clear();
        response->error = Coordination::Error::ZNOAUTH;
        return std::move(response);
    };

    if (check_acl && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
        return auth_error();

    bool is_system_node = zk_request.path.starts_with(keeper_system_path);

    const auto list_request_type = zk_request.list_request_type.value_or(Coordination::ListRequestType::ALL);
    const bool with_stat = zk_request.with_stat.value_or(false);
    const bool with_data = zk_request.with_data.value_or(false);

    std::vector<std::string> children_names;

    /// (Save NodeStorage the trouble of looking for children if we know there are none.)
    if (is_system_node || node->stats.getNumChildren() != 0)
    {
        if constexpr (std::is_same_v<Storage, KeeperMemoryStorage>)
            /// Pass additional `nodes` argument, as an optimization.
            children_names = storage.nodes.listCommittedChildrenNames(zk_request.path, node);
        else
            children_names = storage.nodes.listCommittedChildrenNames(zk_request.path);
    }

    if (!with_stat && !with_data && Coordination::ListRequestType::ALL == list_request_type)
    {
        /// Only need children names, no stats or data.
        /// We don't check children ACLs here because existence of znodes is not secret in zookeeper.
        response->names = std::move(children_names);
    }
    else
    {
        std::string child_path = zk_request.path;
        if (!child_path.ends_with("/"))
            child_path += "/";
        size_t child_path_prefix = child_path.size();
        for (const std::string & child_name : children_names)
        {
            /// (Reuse a string for a little bit of speed.)
            child_path.resize(child_path_prefix);
            child_path += child_name;

            const auto child_node_holder = storage.nodes.getCommittedNode(child_path);
            const auto * child_node = child_node_holder.get();
            chassert(child_node != nullptr);

            /// Check child's ACLs because we're going to report its data or stats - this
            /// information should not be accessible without Read permission.
            /// (Even if only list_request_type filtering is enabled, we'll expose the
            ///  is_ephemeral flag, which is also secret.)
            if (check_acl && !storage.checkACL(child_node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
                return auth_error();

            using enum Coordination::ListRequestType;
            if (Coordination::ListRequestType::ALL != list_request_type)
            {
                bool is_ephemeral = child_node->stats.isEphemeral();
                if ((is_ephemeral && list_request_type == PERSISTENT_ONLY) ||
                    (!is_ephemeral && list_request_type == EPHEMERAL_ONLY))
                    continue;
            }

            response->names.emplace_back(child_name);

            if (with_stat)
            {
                Coordination::Stat child_stat;
                child_node->stats.setResponseStat(child_stat);
                response->stats.emplace_back(child_stat);
            }
            if (with_data)
                response->data.emplace_back(child_node->getData());
        }
    }

#ifdef DEBUG_OR_SANITIZER_BUILD
    if (!is_system_node &&
        Coordination::ListRequestType::ALL == list_request_type &&
        static_cast<size_t>(node->stats.getNumChildren()) != response->names.size())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Difference between numChildren ({}) and actual children size ({}) for '{}'",
            node->stats.getNumChildren(),
            response->names.size(),
            zk_request.path);
    }
#endif

    node->stats.setResponseStat(response->stat);
    response->error = Coordination::Error::ZOK;
    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperListRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// LIST Request ///

template <typename Storage>
static Coordination::ZooKeeperResponsePtr processLocal(
    const Coordination::ZooKeeperListWithOptionsRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl)
{
    ProfileEvents::increment(ProfileEvents::KeeperListWithOptionsRequest);
    auto response = std::static_pointer_cast<Coordination::ZooKeeperListWithOptionsResponse>(zk_request.makeResponse());

    if (zk_request.options_version != Coordination::ListOptionsVersion::V1)
    {
        response->error = Coordination::Error::ZUNIMPLEMENTED;
        return response;
    }

    if (zk_request.options.recursive && zk_request.has_watch)
    {
        response->error = Coordination::Error::ZBADARGUMENTS;
        return response;
    }

    const auto root_holder = storage.nodes.getCommittedNode(zk_request.path);
    const auto * root = root_holder.get();
    if (root == nullptr)
    {
        response->error = Coordination::Error::ZNONODE;
        return response;
    }
    if (check_acl && !storage.checkACL(root->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
    {
        response->error = Coordination::Error::ZNOAUTH;
        return response;
    }
    root->stats.setResponseStat(response->stat);

    const size_t relative_path_offset = zk_request.path == "/" ? 1 : zk_request.path.size() + 1;
    const auto auth_error = [&]() -> Coordination::ZooKeeperResponsePtr
    {
        response->names.clear();
        response->stats.clear();
        response->data.clear();
        response->error = Coordination::Error::ZNOAUTH;
        return response;
    };
    const bool materialize_shuffled_subtree = zk_request.options.recursive && zk_request.options.shuffle;
    std::vector<String> shuffled_subtree_candidates;

    const auto append_result = [&](std::string_view relative, const auto * child)
    {
        if (zk_request.options.max_results != 0 && response->names.size() >= zk_request.options.max_results)
        {
            response->truncated = true;
            return false;
        }

        response->names.emplace_back(relative);
        if (zk_request.options.with_stat)
        {
            Coordination::Stat stat;
            child->stats.setResponseStat(stat);
            response->stats.emplace_back(stat);
        }
        if (zk_request.options.with_data)
            response->data.emplace_back(child->getData());
        return true;
    };

    if (!zk_request.options.recursive && zk_request.options.filter == Coordination::ListRequestType::ALL
        && !zk_request.options.with_stat && !zk_request.options.with_data)
    {
        std::vector<String> children = storage.nodes.listCommittedChildrenNames(zk_request.path);
        if (zk_request.options.shuffle)
            shuffle_with_limit(children.begin(), children.end(), zk_request.options.max_results, thread_local_rng);

        if (zk_request.options.max_results != 0 && children.size() > zk_request.options.max_results)
        {
            response->names.assign(children.begin(), children.begin() + zk_request.options.max_results);
            response->truncated = true;
        }
        else
        {
            response->names = std::move(children);
        }

        response->error = Coordination::Error::ZOK;
        return response;
    }

    std::vector<String> frontier{zk_request.path};
    for (size_t current = 0; current < frontier.size(); ++current)
    {
        const String parent_path = frontier[current];
        std::vector<String> children = storage.nodes.listCommittedChildrenNames(parent_path);
        if (zk_request.options.shuffle && !materialize_shuffled_subtree)
            std::shuffle(children.begin(), children.end(), thread_local_rng);

        for (const String & child_name : children)
        {
            const String child_path = parent_path == "/" ? "/" + child_name : parent_path + "/" + child_name;
            const std::string_view relative{child_path.data() + relative_path_offset, child_path.size() - relative_path_offset};
            const auto child_holder = storage.nodes.getCommittedNode(child_path);
            const auto * child = child_holder.get();
            chassert(child != nullptr);

            const bool child_is_inspected = zk_request.options.recursive || zk_request.options.filter != Coordination::ListRequestType::ALL
                || zk_request.options.with_stat || zk_request.options.with_data;
            if (child_is_inspected && check_acl && !storage.checkACL(child->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
            {
                if (zk_request.options.recursive)
                    continue;
                return auth_error();
            }

            if (zk_request.options.recursive)
                frontier.emplace_back(child_path);

            bool matches = true;
            if (zk_request.options.filter == Coordination::ListRequestType::PERSISTENT_ONLY)
                matches = !child->stats.isEphemeral();
            else if (zk_request.options.filter == Coordination::ListRequestType::EPHEMERAL_ONLY)
                matches = child->stats.isEphemeral();
            if (!matches)
                continue;

            if (materialize_shuffled_subtree)
            {
                shuffled_subtree_candidates.emplace_back(relative);
                continue;
            }

            if (!append_result(relative, child))
            {
                response->error = Coordination::Error::ZOK;
                return response;
            }
        }

        if (!zk_request.options.recursive)
            break;
    }

    if (materialize_shuffled_subtree)
    {
        shuffle_with_limit(
            shuffled_subtree_candidates.begin(), shuffled_subtree_candidates.end(), zk_request.options.max_results, thread_local_rng);

        for (const String & relative : shuffled_subtree_candidates)
        {
            const String child_path = zk_request.path == "/" ? "/" + relative : zk_request.path + "/" + relative;
            const auto child_holder = storage.nodes.getCommittedNode(child_path);
            const auto * child = child_holder.get();
            chassert(child != nullptr);
            if (!append_result(relative, child))
                break;
        }
    }

    response->error = Coordination::Error::ZOK;
    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperListWithOptionsRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/true);
}

/// CHECK Request ///
namespace
{

bool checkNodeStat(const KeeperNodeStats & verifiable, const Coordination::Stat & validator)
{
    if (validator.czxid != -1 && validator.czxid != verifiable.czxid)
        return false;
    else if (validator.mzxid != -1 && validator.mzxid != verifiable.mzxid)
        return false;
    else if (validator.ctime != -1 && validator.ctime != verifiable.getCTime())
        return false;
    else if (validator.mtime != -1 && validator.mtime != verifiable.mtime)
        return false;
    else if (validator.version != -1 && validator.version != verifiable.version)
        return false;
    else if (validator.cversion != -1 && validator.cversion != verifiable.cversion)
        return false;
    else if (validator.aversion != -1 && validator.aversion != verifiable.aversion)
        return false;
    else if (validator.ephemeralOwner != -1 && validator.ephemeralOwner != verifiable.getEphemeralOwner())
        return false;
    else if (validator.dataLength != -1 && validator.dataLength != static_cast<int32_t>(verifiable.data_size))
        return false;
    else if (validator.numChildren != -1 && validator.numChildren != verifiable.getNumChildren())
        return false;
    else if (validator.pzxid != -1 && validator.pzxid != verifiable.pzxid)
        return false;

    return true;
}

/// Unlike other read requests, Check request must check all conditions in `preprocess`, because
/// it can be used inside Multi request. If we defer checking until `process`, failed Check wouldn't
/// fail the whole Multi.
template <typename Storage>
Coordination::Error preprocess(
    const Coordination::ZooKeeperCheckRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t /*time*/,
    const KeeperContext & /*keeper_context*/)
{
    if (Coordination::matchPath(zk_request.path, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH)
    {
        LOG_ERROR(getLogger("KeeperStorage"), "Trying to Check a node inside the internal Keeper path ({}) which is not allowed (because Check is allowed inside Multi requests, which must be deterministic; but internal nodes may depend on Keeper version and configuration). Path: {}", keeper_system_path, zk_request.path);
        return Coordination::Error::ZBADARGUMENTS;
    }

    /// Check only reads the node, so the in-memory storage does not have to copy it into the uncommitted state.
    std::optional<typename std::decay_t<decltype(storage.nodes)>::UncommittedNodeRef> node_ref;
    const typename std::decay_t<decltype(storage.nodes)>::Node * node = nullptr;
    if constexpr (std::is_same_v<std::decay_t<decltype(storage.nodes)>, KeeperMemNodesStorage>)
        node = storage.nodes.peekUncommittedNode(zk_request.path);
    else
        node = node_ref.emplace(storage.nodes.getUncommittedNode(zk_request.path)).get();

    /// Make sure to not leak `version` or `stats` information without Read permission.
    /// Revealing the existence of znode is ok; zookeeper already exposes it without permissions,
    /// e.g. through Get or Exists, which return ZNOAUTH if node exists but ZNONODE if it doesn't.
    if (check_acl && node && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ false))
        return Coordination::Error::ZNOAUTH;

    if (zk_request.getOpNum() == Coordination::OpNum::CheckNotExists)
    {
        if (node && (zk_request.version == -1 || zk_request.version == node->stats.version))
            return Coordination::Error::ZNODEEXISTS;
    }
    else
    {
        if (!node)
            return Coordination::Error::ZNONODE;

        if (zk_request.version != -1 && zk_request.version != node->stats.version)
            return Coordination::Error::ZBADVERSION;

        if (zk_request.getOpNum() == Coordination::OpNum::CheckStat && !checkNodeStat(node->stats, zk_request.stat_to_check.value()))
            return Coordination::Error::ZBADVERSION;
    }

    return {};
}

}

template <bool local, typename Storage>
Coordination::ZooKeeperResponsePtr processCheckRequestImpl(const Coordination::ZooKeeperCheckRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    auto response = std::static_pointer_cast<Coordination::ZooKeeperCheckResponse>(zk_request.makeResponse());

    const auto on_error = [&]([[maybe_unused]] const auto error_code)
    {
        if constexpr (local)
            response->error = error_code;
        else
            onStorageInconsistency("Node to check is unexpectedly missing");
    };

    auto node_holder = storage.nodes.getCommittedNode(zk_request.path);
    const auto * node = node_holder.get();

    if constexpr (local)
    {
        if (check_acl && node != nullptr &&
            !storage.checkACL(node->stats.acl_id, Coordination::ACL::Read, session_id, /*committed=*/ true))
        {
            response->error = Coordination::Error::ZNOAUTH;
            return response;
        }
    }

    if (zk_request.getOpNum() == Coordination::OpNum::CheckNotExists)
    {
        if (node != nullptr && (zk_request.version == -1 || zk_request.version == node->stats.version))
            on_error(Coordination::Error::ZNODEEXISTS);
        else
            response->error = Coordination::Error::ZOK;
    }
    else
    {
        if (node == nullptr)
            on_error(Coordination::Error::ZNONODE);
        else if (zk_request.version != -1 && zk_request.version != node->stats.version)
            on_error(Coordination::Error::ZBADVERSION);
        else if (zk_request.getOpNum() == Coordination::OpNum::CheckStat && !checkNodeStat(node->stats, zk_request.stat_to_check.value()))
            on_error(Coordination::Error::ZBADVERSION);
        else
            response->error = Coordination::Error::ZOK;
    }

    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperCheckRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    ProfileEvents::increment(ProfileEvents::KeeperCheckRequest);

    if (const auto result = storage.commit(std::move(deltas)); result != Coordination::Error::ZOK)
    {
        auto response = std::static_pointer_cast<Coordination::ZooKeeperCheckResponse>(zk_request.makeResponse());
        response->error = result;
        return response;
    }
    return processCheckRequestImpl<false>(zk_request, storage, session_id, /*check_acl=*/ true);
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr
processLocal(const Coordination::ZooKeeperCheckRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    ProfileEvents::increment(ProfileEvents::KeeperCheckRequest);
    return processCheckRequestImpl<true>(zk_request, storage, session_id, check_acl);
}
/// CHECK Request ///


/// AUTH Request ///
template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperAuthRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool /*check_acl*/,
    int64_t /*time*/,
    const KeeperContext & /*keeper_context*/)
{
    if (zk_request.scheme != "digest" || std::count(zk_request.data.begin(), zk_request.data.end(), ':') != 1)
        return Coordination::Error::ZAUTHFAILED;

    auto new_auth = std::make_shared<KeeperStorage::AuthID>();
    auto auth_digest = KeeperStorage::generateDigest(zk_request.data);
    if (auth_digest == storage.superdigest)
    {
        new_auth->scheme = "super";
    }
    else
    {
        new_auth->scheme = zk_request.scheme;
        new_auth->id = std::move(auth_digest);
        if (storage.uncommitted_state.hasACL(session_id, false, [&](const auto & auth_id) { return *new_auth == auth_id; }))
            return Coordination::Error::ZOK;
    }

    storage.prepareAddAuth(new_auth, session_id);

    return Coordination::Error::ZOK;
}

static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperAuthRequest & /*zk_request*/, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    auto response = std::make_shared<Coordination::ZooKeeperAuthResponse>();

    if (const auto result = storage.commit(std::move(deltas)); result != Coordination::Error::ZOK)
        response->error = result;

    return response;
}
/// AUTH Request ///

/// CLOSE Request ///
static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperCloseRequest & /* zk_request */, KeeperStorage &, KeeperStorage::DeltaRange /* deltas */, int64_t /*session_id*/)
{
    throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Called process on close request");
}
/// CLOSE Request ///

/// SETACL Request ///
static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperSetACLRequest & zk_request,
    KeeperStorage::DeltaRange /*deltas*/,
    KeeperStorage & storage,
    int64_t /*session_id*/)
{
    return storage.processACLChangeWatchesImpl(zk_request.getPath());
}

template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperSetACLRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t /*time*/,
    const KeeperContext & keeper_context)
{
    if (Coordination::matchPath(zk_request.path, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH)
    {
        LOG_ERROR(getLogger("KeeperStorage"), "Trying to update (ACL) an internal Keeper path ({}) which is not allowed", zk_request.path);
        return Coordination::Error::ZBADARGUMENTS;
    }

    auto & uncommitted_state = storage.uncommitted_state;
    auto node_ref = storage.nodes.getUncommittedNode(zk_request.path);
    const auto * node = node_ref.get();
    if (!node)
        return Coordination::Error::ZNONODE;

    if (check_acl && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Admin, session_id, /*committed=*/ false))
        return Coordination::Error::ZNOAUTH;

    if (zk_request.version != -1 && zk_request.version != node->stats.aversion)
        return Coordination::Error::ZBADVERSION;

    Coordination::ACLs node_acls;
    if (!fixupACL(zk_request.acls, session_id, uncommitted_state, keeper_context.shouldBlockACL(), node_acls))
        return Coordination::Error::ZINVALIDACL;

    KeeperNodeStats new_stats = node->stats;
    ++new_stats.aversion;
    new_stats.acl_id = storage.acl_map.convertACLs(node_acls);
    if (new_stats.acl_id == node->stats.acl_id)
        /// Undo the usage increment done by convertACLs. Delta that doesn't change acl_id doesn't
        /// call removeUsage on commit or rollback.
        storage.acl_map.removeUsage(new_stats.acl_id);
    storage.nodes.prepareUpdateNodeStat(zk_request.path, std::move(node_ref), new_stats, storage.staging);

    return Coordination::Error::ZOK;
}

static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperSetACLRequest & zk_request, KeeperStorage & storage, KeeperStorage::DeltaRange deltas, int64_t /*session_id*/)
{
    auto response = std::make_shared<Coordination::ZooKeeperSetACLResponse>();

    bool found_delta = takeNodeStatsFromUpdateDelta(zk_request.path, deltas, response->stat);
    if (const auto result = storage.commit(std::move(deltas)); result != Coordination::Error::ZOK)
    {
        response->error = result;
        return response;
    }
    if (!found_delta)
        onStorageInconsistency("Unexpected deltas for SetACL request");
    response->error = Coordination::Error::ZOK;

    return response;
}
/// SETACL Request ///

/// GETACL Request ///
template <typename Storage>
static Coordination::ZooKeeperResponsePtr processLocal(const Coordination::ZooKeeperGetACLRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    auto response = std::make_shared<Coordination::ZooKeeperGetACLResponse>();

    auto node_holder = storage.nodes.getCommittedNode(zk_request.path);
    const auto * node = node_holder.get();
    if (node == nullptr)
    {
        response->error = Coordination::Error::ZNONODE;
    }
    else
    {
        if (check_acl && !storage.checkACL(node->stats.acl_id, Coordination::ACL::Admin | Coordination::ACL::Read, session_id, /*committed=*/ true))
        {
            response->error = Coordination::Error::ZNOAUTH;
            return response;
        }

        node->stats.setResponseStat(response->stat);
        response->acl = storage.acl_map.convertNumber(node->stats.acl_id);
    }

    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr process(const Coordination::ZooKeeperGetACLRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    chassert(deltas.empty());
    return processLocal(zk_request, storage, session_id, /*check_acl=*/ true);
}
/// GETACL Request ///

/// MULTI Request ///
template <typename Storage>
static Coordination::Error preprocess(
    const Coordination::ZooKeeperMultiRequest & zk_request,
    Storage & storage,
    int64_t session_id,
    bool check_acl,
    int64_t time,
    const KeeperContext & keeper_context)
{
    const auto & subrequests = zk_request.requests;

    IncrementedValueSubstitution incremented_value_substitution;

    for (size_t i = 0; i < subrequests.size(); ++i)
    {
        const auto subrequest_ptr = incremented_value_substitution.apply(subrequests[i]);

        /// The deltas of the subrequest are appended to the list.
        auto & staging_deltas = storage.staging.deltas;
        const bool had_deltas = !staging_deltas.empty();
        const auto last_delta_before = had_deltas ? std::prev(staging_deltas.end()) : staging_deltas.end();

        Coordination::Error error = callOnConcreteRequestType(
            *subrequest_ptr,
            [&](const auto & subrequest)
            { return preprocess(subrequest, storage, session_id, check_acl, time, keeper_context); });

        if (error != Coordination::Error::ZOK && zk_request.getOpNum() == Coordination::OpNum::Multi)
        {
            /// Failed multi-write. Caller will roll back any changes we've made.
            /// (Caller has special case to preserve FailedMultiDelta but roll back everything before it.)
            storage.staging.deltas.emplace_back(storage.staging.zxid, FailedMultiDelta{ .failed_pos = i, .failed_pos_error = error });
            return error;
        }

        if (error == Coordination::Error::ZOK)
            incremented_value_substitution.update(
                *subrequest_ptr,
                KeeperStorage::DeltaRange{had_deltas ? std::next(last_delta_before) : staging_deltas.begin(), staging_deltas.end()});

        storage.staging.deltas.emplace_back(storage.staging.zxid, SubDeltaEnd{});
    }

    return Coordination::Error::ZOK;
}

/// Cuts the deltas of the next subrequest, up to its `SubDeltaEnd` marker, off the front of `deltas`
/// and drops the marker. `preprocess` appends the marker after every subrequest, so a range without
/// it does not match the request that is being processed: the markers were lost, and stepping past
/// the end of the range to look for them is undefined behavior. This runs on the raft commit and
/// replay threads, so treat it like every other mismatch between a request and its deltas.
///
/// `FailedMultiDelta` is the other marker `preprocess` emits, and the callers handle it before they
/// get here: it is the sole delta of a failed multi request. Inside a subrequest slice it is out of
/// place, and `commit` would ignore it and report the subrequest as successful, so the walk stops on
/// both markers and rejects the failure marker instead of passing it on as an ordinary delta.
static KeeperStorage::DeltaRange extractSubdeltas(KeeperStorage::DeltaRange & deltas)
{
    auto it = std::ranges::find_if(
        deltas,
        [](const auto & delta)
        { return std::holds_alternative<SubDeltaEnd>(delta.operation) || std::holds_alternative<FailedMultiDelta>(delta.operation); });
    if (it == deltas.end())
        onStorageInconsistency("Missing SubDeltaEnd marker for a Multi subrequest");
    if (std::holds_alternative<FailedMultiDelta>(it->operation))
        onStorageInconsistency("Unexpected failure marker inside a subrequest of a Multi request");

    KeeperStorage::DeltaRange result{deltas.begin(), it};
    ++it;
    deltas = KeeperStorage::DeltaRange{it, deltas.end()};
    return result;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr
process(const Coordination::ZooKeeperMultiRequest & zk_request, Storage & storage, KeeperStorage::DeltaRange deltas, int64_t session_id)
{
    ProfileEvents::increment(ProfileEvents::KeeperMultiRequest);

    std::shared_ptr<Coordination::ZooKeeperMultiResponse> response;
    if (zk_request.getOpNum() == Coordination::OpNum::Multi)
        response = std::make_shared<Coordination::ZooKeeperMultiWriteResponse>();
    else
        response = std::make_shared<Coordination::ZooKeeperMultiReadResponse>();

    response->responses.reserve(zk_request.requests.size());

    const auto & subrequests = zk_request.requests;

    /// `preprocess` appends at least `SubDeltaEnd` or `FailedMultiDelta` for every subrequest, so the
    /// range is empty only for a multi request that has no subrequests. Such a request is accepted -
    /// ZooKeeper answers it with an empty successful response, and a client that builds a transaction
    /// from a list that turns out to be empty sends exactly that - so answer it the same way here.
    /// `processWatches` below already handles the empty range, and this runs on the raft commit
    /// thread, where an exception terminates the process.
    ///
    /// The success return is reserved for the true zero-subrequest case: a multi request with
    /// subrequests but without deltas means that the markers of the preprocessing were lost, and
    /// answering it with an empty success would silently drop every suboperation, so it goes through
    /// the storage inconsistency path like every other request whose deltas do not match.
    if (deltas.empty())
    {
        if (!subrequests.empty())
            onStorageInconsistency("Unexpected empty deltas for Multi request with subrequests");

        response->error = Coordination::Error::ZOK;
        return response;
    }

    if (const auto * failed_multi = std::get_if<FailedMultiDelta>(&deltas.front().operation))
    {
        /// `preprocess` puts the failure marker last and the caller rolls back everything before it,
        /// so the marker is the only delta of a failed multi request. Anything else in the range is
        /// a delta that no subrequest response would account for, so it cannot be dropped silently.
        if (std::next(deltas.begin()) != deltas.end())
            onStorageInconsistency("Unexpected deltas after the failure marker of a Multi request");

        const size_t subrequests_count = subrequests.size();

        for (size_t i = 0; i < subrequests_count; ++i)
            response->responses.push_back(std::make_shared<Coordination::ZooKeeperErrorResponse>());

        if (failed_multi->failed_pos < subrequests_count)
        {
            response->responses[failed_multi->failed_pos]->error = failed_multi->failed_pos_error;
            for (size_t i = failed_multi->failed_pos + 1; i < subrequests_count; ++i)
                response->responses[i]->error = Coordination::Error::ZRUNTIMEINCONSISTENCY;
        }

        response->error = failed_multi->global_error;
        return response;
    }

    IncrementedValueSubstitution incremented_value_substitution;

    for (const auto & multi_subrequest : subrequests)
    {
        auto subdeltas = extractSubdeltas(deltas);
        const auto subrequest_ptr = incremented_value_substitution.apply(multi_subrequest);
        incremented_value_substitution.update(*subrequest_ptr, subdeltas);
        response->responses.push_back(callOnConcreteRequestType(
            *subrequest_ptr, [&](const auto & subrequest) { return process(subrequest, storage, std::move(subdeltas), session_id); }));
    }

    /// Every delta of the transaction belongs to one of the subrequests above. Deltas left after the
    /// last marker belong to no subrequest: they are already applied to the storage, and no response
    /// would account for them, so they cannot be silently ignored either.
    if (!deltas.empty())
        onStorageInconsistency("Unexpected deltas after the last subrequest of a Multi request");

    response->error = Coordination::Error::ZOK;
    return response;
}

template <typename Storage>
static Coordination::ZooKeeperResponsePtr processLocal(const Coordination::ZooKeeperMultiRequest & zk_request, Storage & storage, int64_t session_id, bool check_acl)
{
    ProfileEvents::increment(ProfileEvents::KeeperMultiReadRequest);
    auto response = std::make_shared<Coordination::ZooKeeperMultiReadResponse>();
    response->responses.reserve(zk_request.requests.size());

    for (const auto & multi_subrequest : zk_request.requests)
    {
        response->responses.push_back(callOnConcreteRequestType(
            *multi_subrequest, [&](const auto & subrequest) { return processLocal(subrequest, storage, session_id, check_acl); }));
    }

    response->error = Coordination::Error::ZOK;
    return response;
}

static std::pair<KeeperResponsesForSessions, Int64> processWatches(
    const Coordination::ZooKeeperMultiRequest & zk_request,
    KeeperStorage::DeltaRange deltas,
    KeeperStorage & storage,
    int64_t session_id)
{
    KeeperResponsesForSessions result;

    if (deltas.empty() || std::get_if<FailedMultiDelta>(&deltas.front().operation))
        return {result, 0};

    const auto & subrequests = zk_request.requests;
    Int64 total_removed_watches = 0;
    IncrementedValueSubstitution incremented_value_substitution;
    for (const auto & generic_request : subrequests)
    {
        auto subdeltas = extractSubdeltas(deltas);
        const auto subrequest_ptr = incremented_value_substitution.apply(generic_request);
        incremented_value_substitution.update(*subrequest_ptr, subdeltas);
        auto responses = callOnConcreteRequestType(
            *subrequest_ptr,
            [&](const auto & subrequest)
            {
                auto [rsp, removed_watches] = processWatches(subrequest, subdeltas, storage, session_id);
                total_removed_watches += removed_watches;
                return rsp;
            });
        result.insert(result.end(), responses.begin(), responses.end());
    }
    return {result, total_removed_watches};
}
/// MULTI Request ///

/// ========== End of request implementations ==========

/// Appends the paths whose nodes the `preprocess` of `request` looks up. Paths that `preprocess` computes (the name of
/// a sequential node) and requests that look up many nodes (RemoveRecursive) are left out; `preprocess` looks them up.
static void collectPrefetchPaths(const Coordination::ZooKeeperRequest & request, std::vector<KeeperMemNodesStorage::PrefetchPath> & out)
{
    switch (request.getOpNum())
    {
        case Coordination::OpNum::Create:
        case Coordination::OpNum::Create2:
        case Coordination::OpNum::CreateContainer:
        case Coordination::OpNum::CreateIfNotExists:
        case Coordination::OpNum::CreateTTL:
        {
            const auto & create_request = static_cast<const Coordination::ZooKeeperCreateRequest &>(request);
            out.push_back({Coordination::parentNodePath(create_request.path)});
            if (!create_request.is_sequential)
                out.push_back({create_request.path});
            break;
        }
        case Coordination::OpNum::Remove:
        case Coordination::OpNum::TryRemove:
        {
            const auto & remove_request = static_cast<const Coordination::ZooKeeperRemoveRequest &>(request);
            out.push_back({Coordination::parentNodePath(remove_request.path)});
            out.push_back({remove_request.path});
            break;
        }
        case Coordination::OpNum::Set:
        {
            const auto & set_request = static_cast<const Coordination::ZooKeeperSetRequest &>(request);
            out.push_back({set_request.path});
            if (set_request.path != "/")
                out.push_back({Coordination::parentNodePath(set_request.path)});
            break;
        }
        case Coordination::OpNum::Check:
        case Coordination::OpNum::CheckNotExists:
        case Coordination::OpNum::CheckStat:
            out.push_back({static_cast<const Coordination::ZooKeeperCheckRequest &>(request).path, /*read_only=*/true});
            break;
        case Coordination::OpNum::Multi:
            for (const auto & subrequest : static_cast<const Coordination::ZooKeeperMultiRequest &>(request).requests)
                collectPrefetchPaths(*subrequest, out);
            break;
        default:
            break;
    }
}

template <typename NS>
std::optional<KeeperDigest> KeeperStorageImpl<NS>::preprocessBatch(const KeeperRequestBatch & batch, bool check_acl)
{
    chassert(!batch.requests.empty());
    chassert(batch.first_zxid != 0);

    if (isFinalized())
        return std::nullopt;

    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "KeeperStorage system nodes are not initialized");

    if (!staging.deltas.empty() || staging.zxid != -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "State left over from previous transaction");

    if (!batch.ownsZxids())
        return getNodesDigest(false, /*lock_transaction_mutex=*/true);

    UncommittedBatchInfo * transaction = nullptr;
    KeeperStagingTransaction batch_staging;
    int64_t commit_zxid = 0; // (for cleanup, not related to the current batch preprocessing)
    {
        std::lock_guard lock(transaction_mutex);

        /// On the leader preprocessBatch is called twice: in the PreAppendLogLeader callback
        /// (before the entry is written to the changelog and before the log idx is known) and in
        /// pre_commit. Detect the second call and don't run the request logic a second time.
        if (!uncommitted_batches.empty())
        {
            auto & last_batch = uncommitted_batches.back();
            if (last_batch.first_zxid == batch.first_zxid && last_batch.last_zxid == batch.getLastZxid()
                && checkDigest(batch.digest, last_batch.nodes_digest))
            {
                /// The batch was preprocessed in the PreAppendLogLeader callback, before the
                /// log idx was known; stamp it now.
                chassert(last_batch.log_idx == 0);
                last_batch.log_idx = batch.log_idx;
                return batch.digest;
            }
        }

        int64_t last_zxid = getNextZXIDLocked() - 1;
        auto current_digest = getNodesDigest(false, /*lock_transaction_mutex=*/false);

        if (batch.first_zxid <= last_zxid && (!uncommitted_batches.empty() || last_zxid != old_snapshot_zxid))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Got new ZXID ({}) smaller or equal to current ZXID ({}). It's a bug",
                            batch.first_zxid, last_zxid);

        batch_staging.digest = current_digest;
        KeeperDigestVersion version = keeper_context->digestEnabled() ? KEEPER_CURRENT_DIGEST_VERSION : KeeperDigestVersion::NO_DIGEST;
        chassert(batch_staging.digest.version == version);

        transaction = &uncommitted_batches.emplace_back(UncommittedBatchInfo{
            .first_zxid = batch.first_zxid, .last_zxid = batch.getLastZxid(), .nodes_digest = current_digest, .log_idx = batch.log_idx});
        commit_zxid = zxid;
    }

    /// Backpressure: sleep if the nodes storage's background work fell behind. Done here rather
    /// than inside the storage's prepare methods to make sure storage_mutex is not held: sleeping
    /// under storage_mutex would stall the background work that the throttling is waiting for.
    nodes.throttleWrite();

    auto preprocess_requests = [&]
    {
        for (size_t i = 0; i < batch.requests.size(); ++i)
        {
            const auto & request_for_session = batch.requests[i];
            const auto op_num = request_for_session.request->getOpNum();

            if (op_num == Coordination::OpNum::SessionID || op_num == Coordination::OpNum::Reconfig)
                continue;

            chassert(staging.deltas.empty());
            staging.zxid = batch.getZxid(i);
            staging.digest = batch_staging.digest;

            bool ok = preprocessOneRequest(
                request_for_session.request,
                request_for_session.session_id,
                request_for_session.time,
                check_acl);

            if (ok)
            {
                if (staging.digest.version != KeeperDigestVersion::NO_DIGEST)
                    nodes.updateNodesDigest(staging.digest.value, staging.zxid);
                batch_staging.digest = staging.digest;
            }

            batch_staging.deltas.splice(batch_staging.deltas.end(), std::move(staging.deltas));
            staging.deltas.clear();
        }
    };

    preprocess_requests();

#ifndef NDEBUG
    /// In debug build, sometimes do a little consistency test: roll back the transaction,
    /// prepare it again, and assert that the result is the same.
    /// This shouldn't have any externally observable effects.
    /// Good for finding bugs in rollback.
    if (batch_staging.digest.version != KeeperDigestVersion::NO_DIGEST && thread_local_rng() % 4 == 0)
    {
        const UInt64 first_digest = batch_staging.digest.value;
        const size_t first_delta_count = batch_staging.deltas.size();

        uncommitted_state.rollback(std::move(batch_staging.deltas));
        batch_staging.deltas.clear();
        batch_staging.digest = transaction->nodes_digest;

        preprocess_requests();

        chassert(
            first_digest == batch_staging.digest.value && first_delta_count == batch_staging.deltas.size(),
            "Re-preprocessing after rollback produced a different result. Preprocessing is non-deterministic or rollback is incorrect.");
    }
#endif

    uncommitted_state.addDeltas(std::move(batch_staging.deltas));

    // It's ok to assign this without locking transaction_mutex, even though `transaction`
    // is inside `uncommitted_batches`. Because it just so happens that no code path
    // reads nodes_digest from uncommitted_batches without holding nuraft's main lock_,
    // which we're also holding. (Except for commit callback, which reads
    // `uncommitted_batches.front()`, but only after the batch is committed,
    // which can't happen before we return from here.)
    transaction->nodes_digest = batch_staging.digest;

    uncommitted_state.cleanup(commit_zxid);
    staging.zxid = -1;

    return batch_staging.digest;
}

template <typename NS>
bool KeeperStorageImpl<NS>::preprocessOneRequest(
    const Coordination::ZooKeeperRequestPtr & zk_request,
    int64_t session_id,
    int64_t time,
    bool check_acl)
{
    Stopwatch watch;
    SCOPE_EXIT({
        watch.stop();

        UInt64 elapsed_us = watch.elapsedMicroseconds();
        UInt64 elapsed_ms = elapsed_us / 1000;

        if (elapsed_ms > keeper_context->getCoordinationSettings()[CoordinationSetting::log_slow_cpu_threshold_ms])
        {
            LOG_INFO(
                getLogger("KeeperStorage"),
                "Preprocessing a request took too long ({}ms).\nRequest info: {}",
                elapsed_ms,
                zk_request->toString(/*short_format=*/true));
        }

        ProfileEvents::increment(ProfileEvents::KeeperPreprocessElapsedMicroseconds, elapsed_us);
    });

    if (zk_request->getOpNum() == Coordination::OpNum::Close) /// Close request is special
    {
        std::unordered_set<std::string> ephemeral_paths;
        auto it = uncommitted_state.ephemerals.find(session_id);
        if (it != uncommitted_state.ephemerals.end())
        {
            ephemeral_paths = std::move(it->second);
            uncommitted_state.ephemerals.erase(it);
        }
        {
            std::lock_guard ephemeral_lock(ephemeral_mutex);
            it = committed_ephemerals.find(session_id);
            if (it != committed_ephemerals.end())
                ephemeral_paths.insert(it->second.begin(), it->second.end());
        }

        prepareRemoveEphemeralNodes(ephemeral_paths, session_id);

        staging.deltas.emplace_back(staging.zxid, CloseSessionDelta{session_id});
        uncommitted_state.closed_sessions_to_zxids[session_id].insert(staging.zxid);

        return true;
    }

    SCOPE_EXIT({
        if constexpr (std::is_same_v<NS, KeeperMemNodesStorage>)
            nodes.clearPrefetched();
    });
    if constexpr (std::is_same_v<NS, KeeperMemNodesStorage>)
    {
        collectPrefetchPaths(*zk_request, nodes.prefetch_paths);
        nodes.prefetchCommittedNodes();
    }

    Coordination::Error error = Coordination::Error::ZOK;
    const auto preprocess_request = [&]<std::derived_from<Coordination::ZooKeeperRequest> T>(const T & concrete_zk_request)
    {
        error = preprocess(concrete_zk_request, *this, session_id, check_acl, time, *keeper_context);
    };

    callOnConcreteRequestType(*zk_request, preprocess_request);

    if (zk_request->getOpNum() == Coordination::OpNum::Create
        || zk_request->getOpNum() == Coordination::OpNum::CreateContainer)
    {
        fiu_do_on(FailPoints::keeper_leader_sets_invalid_digest, staging.digest.value = 42);
    }

    if (error == Coordination::Error::ZOK)
        return true;

    /// Request failed, do rollback.

    /// Hack: Multi request needs a FailedMultiDelta instead of ErrorDelta. We pass it from
    /// `preprocess` to here through staging.deltas.
    std::optional<Delta> custom_error_delta;
    if (!staging.deltas.empty() && std::get_if<FailedMultiDelta>(&staging.deltas.back().operation))
    {
        custom_error_delta = std::move(staging.deltas.back());
        staging.deltas.pop_back();
    }

    uncommitted_state.rollback(std::move(staging.deltas));
    staging.deltas.clear();
    if (custom_error_delta.has_value())
        staging.deltas.push_back(std::move(*custom_error_delta));
    else
        staging.deltas.emplace_back(staging.zxid, error);

    return false;
}

template <typename NS>
KeeperResponsesForSessions KeeperStorageImpl<NS>::processOneRequest(
    const Coordination::ZooKeeperRequestPtr & zk_request,
    int64_t session_id,
    int64_t commit_zxid,
    bool produce_response)
{
    Stopwatch watch;
    SCOPE_EXIT({
        watch.stop();

        UInt64 elapsed_us = watch.elapsedMicroseconds();
        UInt64 elapsed_ms = elapsed_us / 1000;

        if (elapsed_ms > keeper_context->getCoordinationSettings()[CoordinationSetting::log_slow_cpu_threshold_ms])
        {
            LOG_INFO(
                getLogger("KeeperStorage"),
                "Processing a request took too long ({}ms).\nRequest info: {}",
                elapsed_ms,
                zk_request->toString(/*short_format=*/true));
        }

        ProfileEvents::increment(ProfileEvents::KeeperProcessElapsedMicroseconds, elapsed_us);
    });

    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "KeeperStorage system nodes are not initialized");

    std::list<Delta> deltas;
    {
        std::lock_guard lock(uncommitted_state.deltas_mutex);
        auto it = uncommitted_state.deltas.begin();
        for (; it != uncommitted_state.deltas.end() && it->zxid == commit_zxid; ++it)
            ;

        chassert(it == uncommitted_state.deltas.end() || it->zxid > commit_zxid);
        deltas.splice(deltas.end(), uncommitted_state.deltas, uncommitted_state.deltas.begin(), it);
    }

    KeeperStorage::DeltaRange deltas_range{deltas.begin(), deltas.end()};

    KeeperResponsesForSessions results;

    /// Do not use `operator[]` here: it would insert the session with zero timeout if it is unknown
    /// (e.g. already closed), resurrecting a ghost session that is immediately expired.
    if (session_id >= 0)
    {
        if (auto session_it = session_and_timeout.find(session_id); session_it != session_and_timeout.end())
            session_expiry_queue.addNewSessionOrUpdate(session_id, session_it->second);
    }

    if (zk_request->getOpNum() == Coordination::OpNum::Close) /// Close request is special
    {
        for (const auto & delta : deltas)
        {
            if (isRemoveNodeDelta(delta))
            {
                auto [responses, cnt_removed_watches] = processWatchesImpl(delta.path, Coordination::Event::DELETED);
                total_watches_count -= cnt_removed_watches;
                results.insert(results.end(), responses.begin(), responses.end());
            }
        }

        {
            ProfiledExclusiveLock lock(storage_mutex, ProfileEvents::KeeperNodesStorageCommitLockWaitMicroseconds);
            commit(deltas_range);
        }
        {
            std::lock_guard lock(auth_mutex);
            auto auth_it = committed_session_and_auth.find(session_id);
            if (auth_it != committed_session_and_auth.end())
                committed_session_and_auth.erase(auth_it);
        }

        clearDeadWatches(session_id);

        /// Finish connection
        session_expiry_queue.remove(session_id);
        session_and_timeout.erase(session_id);
        /// Always produce the `Close` response, regardless of `produce_response`: it is needed on the server
        /// that has the session's connection, which is not always the server whose dispatcher sent the `Close`
        /// (`sessionCleanerTask` on the leader closes sessions of clients connected to followers).
        auto response = std::make_shared<Coordination::ZooKeeperCloseResponse>();
        response->xid = zk_request->xid;
        response->zxid = commit_zxid;
        results.push_back(KeeperResponseForSession{session_id, response});
    }
    else if (zk_request->getOpNum() == Coordination::OpNum::Heartbeat) /// Heartbeat request is also special
    {
        Coordination::ZooKeeperResponsePtr response = nullptr;
        {
            ProfiledExclusiveLock lock(storage_mutex, ProfileEvents::KeeperNodesStorageCommitLockWaitMicroseconds);
            response = process(dynamic_cast<const Coordination::ZooKeeperHeartbeatRequest &>(*zk_request), *this, deltas_range, session_id);
        }
        if (produce_response)
        {
            response->xid = zk_request->xid;
            response->zxid = commit_zxid;
            results.push_back(KeeperResponseForSession{session_id, response});
        }
    }
    else /// normal requests processing
    {
        const auto process_request = [&]<std::derived_from<Coordination::ZooKeeperRequest> T>(T & concrete_zk_request)
        {
            Coordination::ZooKeeperResponsePtr response;

            {
                ProfiledExclusiveLock lock(storage_mutex, ProfileEvents::KeeperNodesStorageCommitLockWaitMicroseconds);
                response = process(concrete_zk_request, *this, deltas_range, session_id);
            }

            /// Watches for this request are added to the watches lists
            updateWatches(zk_request, response.get(), session_id);

            /// If this request was processed successfully we need to check watches
            if (response->error == Coordination::Error::ZOK)
            {
                auto [watch_responses, total_removed_watches] = processWatches(concrete_zk_request, deltas_range, *this, session_id);
                total_watches_count -= total_removed_watches;
                results.insert(results.end(), watch_responses.begin(), watch_responses.end());
            }

            if (produce_response)
            {
                response->xid = zk_request->xid;
                response->zxid = commit_zxid;
                results.push_back(KeeperResponseForSession{session_id, response});
            }
        };

        callOnConcreteRequestType(*zk_request, process_request);
    }

    /// Update committed zxid after each request in a batch, not after the whole batch.
    /// Because there may be read requests in the middle of the batch, and they use `zxid` to tell
    /// the client what version of the data was read.
    {
        std::lock_guard lock(transaction_mutex);

        if (commit_zxid <= zxid)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Trying to commit ZXID {} while ZXID {} is already committed", commit_zxid, zxid);

        zxid = commit_zxid;
    }

    return results;
}

template <typename NS>
KeeperResponsesForSessions KeeperStorageImpl<NS>::processLocalRequests(
    const KeeperRequestsForSessions & requests,
    bool check_acl)
{
    const UInt64 start_time_us = ZooKeeperOpentelemetrySpans::now();
    Stopwatch watch;
    SCOPE_EXIT({
        watch.stop();

        UInt64 elapsed_us = watch.elapsedMicroseconds();
        UInt64 elapsed_ms = elapsed_us / 1000;

        if (elapsed_ms > keeper_context->getCoordinationSettings()[CoordinationSetting::log_slow_cpu_threshold_ms])
        {
            LOG_INFO(
                getLogger("KeeperStorage"),
                "Processing a batch of local read requests took too long ({}ms for {} requests).\nFirst request info: {}",
                elapsed_ms,
                requests.size(),
                requests.at(0).request->toString(/*short_format=*/true));
        }

        ProfileEvents::increment(ProfileEvents::KeeperProcessElapsedMicroseconds, elapsed_us);
    });

    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "KeeperStorage system nodes are not initialized");

    int64_t current_zxid = getZXID();

    std::list<Delta> empty_deltas;
    KeeperStorage::DeltaRange deltas_range{empty_deltas.begin(), empty_deltas.end()};

    /// Which processLocal overloads can be run in parallel. Excludes things like AddWatch and SetWatches.
    auto is_request_thread_safe = [](Coordination::OpNum op) -> bool
    {
        switch (op)
        {
            case Coordination::OpNum::Exists:
            case Coordination::OpNum::Get:
            case Coordination::OpNum::GetACL:
            case Coordination::OpNum::SimpleList:
            case Coordination::OpNum::List:
            case Coordination::OpNum::ListWithOptions:
            case Coordination::OpNum::Check:
            case Coordination::OpNum::MultiRead:
            case Coordination::OpNum::FilteredList:
            case Coordination::OpNum::CheckNotExists:
            case Coordination::OpNum::CheckStat:
            case Coordination::OpNum::FilteredListWithStatsAndData:
                return true;
            /// (Note: CheckWatch is not on this list because it needs to be ordered correctly with
            ///  other RemoveWatch/AddWatch requests in the same batch.)
            default:
                return false;
        }
    };

    /// Read requests usually have exactly one response each (unlike write requests, which can
    /// trigger watch notifications). So we preallocate the responses array here and write to it
    /// lock-free from worker threads.
    /// Exception: SetWatches/SetWatches2 can produce more responses; we insert them separately below.
    KeeperResponsesForSessions results(requests.size());

    /// Unbundle MultiRead requests so that their subrequests can be processed in parallel.
    /// Useful only if there's a huge MultiRead.
    struct Task
    {
        size_t request_idx;
        int64_t session_id;
        Coordination::XID outer_xid;
        size_t subrequest_index;
        const Coordination::ZooKeeperRequestPtr * request;
        void * response;
        bool is_base_response_type;
        bool thread_safe;

        /// Workaround for historical nonsense: KeeperResponseForSession.response is ZooKeeperResponsePtr,
        /// but MultiResponse.responses[i] is ResponsePtr. They're compatible but slightly different types.
        void setResponse(Coordination::ZooKeeperResponsePtr r) const
        {
            if (is_base_response_type)
                *static_cast<Coordination::ResponsePtr *>(response) = std::move(r);
            else
                *static_cast<Coordination::ZooKeeperResponsePtr *>(response) = std::move(r);
        }
        [[nodiscard]] const Coordination::Response * getResponse() const
        {
            if (is_base_response_type)
                return static_cast<Coordination::ResponsePtr *>(response)->get();
            else
                return static_cast<Coordination::ZooKeeperResponsePtr *>(response)->get();
        }
    };
    std::vector<Task> tasks;
    tasks.reserve(requests.size());

    int64_t prev_session_id = -1;
    for (size_t request_idx = 0; request_idx < requests.size(); ++request_idx)
    {
        const auto & request_for_session = requests[request_idx];
        int64_t session_id = request_for_session.session_id;
        const Coordination::ZooKeeperRequestPtr & zk_request = request_for_session.request;
        results[request_idx] = KeeperResponseForSession{session_id, nullptr, zk_request};

        /// Bump session expiry times along the way.
        /// Only known sessions are bumped: local requests do not go through Raft, so they must not
        /// add entries to `session_and_timeout` (e.g. for a session that is not yet committed on a
        /// lagging follower, or one that is already closed).
        if (session_id != prev_session_id)
        {
            if (session_id >= 0)
            {
                if (auto session_it = session_and_timeout.find(session_id); session_it != session_and_timeout.end())
                    session_expiry_queue.addNewSessionOrUpdate(session_id, session_it->second);
            }
            prev_session_id = session_id;
        }

        auto op = zk_request->getOpNum();
        if (op == Coordination::OpNum::MultiRead)
        {
            ProfileEvents::increment(ProfileEvents::KeeperMultiReadRequest);
            const auto & multi = static_cast<const Coordination::ZooKeeperMultiRequest &>(*zk_request);
            auto response = std::make_shared<Coordination::ZooKeeperMultiReadResponse>();
            response->responses.resize(multi.requests.size());
            response->xid = zk_request->xid;
            response->zxid = current_zxid;
            for (size_t i = 0; i < multi.requests.size(); ++i)
            {
                const Coordination::ZooKeeperRequestPtr & subrequest = multi.requests[i];
                auto * resp = &response->responses[i];
                static_assert(std::is_same_v<decltype(resp), Coordination::ResponsePtr *>);
                tasks.push_back(Task {
                    .request_idx = request_idx,
                    .session_id = session_id,
                    .outer_xid = zk_request->xid,
                    .subrequest_index = i,
                    .request = &subrequest,
                    .response = static_cast<void*>(resp), .is_base_response_type = true,
                    .thread_safe = is_request_thread_safe(subrequest->getOpNum())});
            }
            results[request_idx].response = std::move(response);
        }
        else
        {
            auto * resp = &results[request_idx].response;
            static_assert(std::is_same_v<decltype(resp), Coordination::ZooKeeperResponsePtr *>);
            tasks.push_back(Task {
                .request_idx = request_idx,
                .session_id = session_id,
                .outer_xid = zk_request->xid,
                .subrequest_index = 0,
                .request = &zk_request,
                .response = static_cast<void*>(resp), .is_base_response_type = false,
                .thread_safe = is_request_thread_safe(op)});
        }
    }

    /// One `keeper.read.process` span and one `keeper_read_process_time_milliseconds` sample per client
    /// request (a `MultiRead` counts once, not once per subrequest). They are recorded on this thread
    /// after the batch is processed or fails, not on the pool threads: there `Metric::observe` would contend on shared
    /// atomics.
    /// All requests of the batch get the same interval: from the batch start to the end of its processing.
    /// Iterate over `requests` and not over `tasks`: a `MultiRead` without subrequests has no task.
    const auto record_read_process_spans = [&](OpenTelemetry::SpanStatus status, const std::string & error_message)
    {
        const UInt64 finish_time_us = ZooKeeperOpentelemetrySpans::now();
        for (const auto & request_for_session : requests)
        {
            const Coordination::ZooKeeperRequestPtr & zk_request = request_for_session.request;
            ZooKeeperOpentelemetrySpans::record(
                KeeperSpan::ReadProcess,
                zk_request->tracing_context.get(),
                start_time_us,
                [&]
                {
                    return std::vector<OpenTelemetry::SpanAttribute>{
                        {"keeper.operation", Coordination::opNumToString(zk_request->getOpNum())},
                        {"keeper.xid", std::to_string(zk_request->xid)},
                    };
                },
                status,
                error_message,
                finish_time_us);
        }
    };

    /// Phase 1: Execute reads.
    /// This is the parallelizable part — each request reads committed storage state
    /// under shared_lock(storage_mutex) and writes to its own slot in `results`.
    const auto run_task = [&](size_t task_idx)
    {
        Task & task = tasks[task_idx];
        const Coordination::ZooKeeperRequestPtr & zk_request = *task.request;
        chassert(zk_request->isReadRequest());
        Coordination::ZooKeeperResponsePtr response;

        const auto process_request = [&]<std::derived_from<Coordination::ZooKeeperRequest> T>(T & concrete_zk_request)
        {
            if constexpr (std::same_as<T, Coordination::ZooKeeperListWithOptionsRequest>)
                response = processLocal(concrete_zk_request, *this, task.session_id, check_acl);
            else
                response = processLocal(concrete_zk_request, *this, task.session_id, check_acl);
        };

        callOnConcreteRequestType(*zk_request, process_request);

        response->xid = zk_request->xid;
        response->zxid = current_zxid;
        task.setResponse(std::move(response));
    };

    std::vector<std::pair</*request_idx*/ size_t, KeeperResponsesForSessions>> additional_responses;
    try
    {
        {
            ProfiledSharedLock lock(storage_mutex, ProfileEvents::KeeperNodesStorageReadLockWaitMicroseconds);
            read_thread_pool.execute(tasks.size(), keeper_context->getCoordinationSettings(),
                [&](size_t begin, size_t end)
                {
                    for (size_t task_idx = begin; task_idx < end; ++task_idx)
                    {
                        if (tasks[task_idx].thread_safe)
                            run_task(task_idx);
                    }
                });
        }

        /// Phase 2 (sequential): session expiry, watch registration, processWatches.
        /// These mutate shared state (watches, sessions_and_watchers, total_watches_count)
        /// and must run single-threaded.
        for (size_t task_idx = 0; task_idx < tasks.size(); ++task_idx)
        {
            Task & task = tasks[task_idx];
            const Coordination::ZooKeeperRequestPtr & zk_request = *task.request;

            /// If we didn't process the request above, process it now.
            if (!task.thread_safe)
            {
                ProfiledSharedLock lock(storage_mutex, ProfileEvents::KeeperNodesStorageReadLockWaitMicroseconds);
                run_task(task_idx);
            }

            updateWatches(zk_request, task.getResponse(), task.session_id);

            /// SetWatches/SetWatches2 have specialized processWatches that call storage.setWatches.
            /// Other read requests return {} from the default processWatches template.
            const auto op = zk_request->getOpNum();
            if (op == Coordination::OpNum::SetWatch || op == Coordination::OpNum::SetWatch2)
            {
                const auto run_process_watches = [&]<std::derived_from<Coordination::ZooKeeperRequest> T>(T & concrete_zk_request)
                {
                    auto [watch_responses, removed_count] = processWatches(concrete_zk_request, deltas_range, *this, task.session_id);
                    total_watches_count -= removed_count;
                    if (!watch_responses.empty())
                        additional_responses.emplace_back(task.request_idx, std::move(watch_responses));
                };
                callOnConcreteRequestType(*zk_request, run_process_watches);
            }
        }
    }
    catch (...)
    {
        /// No request of the batch gets a response.
        record_read_process_spans(OpenTelemetry::SpanStatus::ERROR, getCurrentExceptionMessage(true));
        throw;
    }

    record_read_process_spans(OpenTelemetry::SpanStatus::OK, "");

    if (!additional_responses.empty())
    {
        /// Rare case where responses are not 1:1 matched to requests, because of SetWatches/SetWatches2.
        /// We have to insert some responses into the middle of the list.
        KeeperResponsesForSessions merged;
        size_t j = 0;
        for (size_t request_idx = 0; request_idx < requests.size(); ++request_idx)
        {
            merged.push_back(std::move(results[request_idx]));
            while (j < additional_responses.size() && additional_responses[j].first == request_idx)
            {
                auto & to_insert = additional_responses[j].second;
                merged.insert(merged.end(), std::move_iterator(to_insert.begin()), std::move_iterator(to_insert.end()));
                ++j;
            }
        }
        chassert(j == additional_responses.size());
        results = std::move(merged);
    }

    return results;
}

template <typename NS>
void KeeperStorageImpl<NS>::prepareRemoveEphemeralNodes(const std::unordered_set<std::string> & paths, int64_t session_id)
{
    struct ParentUpdate
    {
        UncommittedNodeRef node;
        KeeperNodeStats new_stats;
    };

    std::unordered_map<
        std::string,
        ParentUpdate,
        StringHashForHeterogeneousLookup,
        StringHashForHeterogeneousLookup::transparent_key_equal>
        parent_updates;

    for (const auto & ephemeral_path : paths)
    {
        auto node = nodes.getUncommittedNode(ephemeral_path);
        const auto * node_ptr = node.get();

        /// maybe the node is deleted or recreated with different session_id in the uncommitted state
        if (!node_ptr || node_ptr->stats.getEphemeralOwner() != session_id)
            continue;

        auto parent_node_path = Coordination::parentNodePath(ephemeral_path);

        auto parent_update_it = parent_updates.find(parent_node_path);
        if (parent_update_it == parent_updates.end())
        {
            auto parent_node = nodes.getUncommittedNode(parent_node_path);
            std::tie(parent_update_it, std::ignore) = parent_updates.emplace(parent_node_path, ParentUpdate{parent_node, parent_node.get()->stats});
        }

        auto & parent_update = parent_update_it->second;
        ++parent_update.new_stats.cversion;
        parent_update.new_stats.decreaseNumChildren();

        nodes.prepareRemoveNodeWithoutUpdatingParent(ephemeral_path, std::move(node), staging);
    }

    /// Note: we rely on the fact that ephemeral nodes can't have children. Otherwise we'd need to
    ///       check to make sure we're not updating a node we already removed, and that we're not
    ///       removing a node that still has children.
    for (auto & [path, update] : parent_updates)
        nodes.prepareUpdateNodeStat(path, std::move(update.node), update.new_stats, staging);
}

template <typename NS>
KeeperStorageImpl<NS>::KeeperStorageImpl(int64_t tick_time_ms, const String & superdigest_, const KeeperContextPtr & keeper_context_)
    : KeeperStorage(tick_time_ms, superdigest_, keeper_context_), nodes(keeper_context_, &storage_mutex)
{
    nodes_storage = &nodes;
}

template <typename NS>
KeeperStorageImpl<NS>::~KeeperStorageImpl()
{
    nodes_storage = nullptr; // make sure base dtor doesn't access destroyed `nodes`
}

template class KeeperStorageImpl<KeeperMemNodesStorage>;
template class KeeperStorageImpl<KeeperLSMTNodesStorage>;

}
