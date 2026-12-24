#include <Server/Kafka/KafkaGroups.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/FindCoordinator.h>
#include <Storages/Kafka/Clients/Protocol/Messages/GroupMembership.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetCommit.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetFetch.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <base/scope_guard.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <condition_variable>
#include <filesystem>

namespace DB
{
using namespace Kafka::Protocol;
namespace BrokerError = Kafka::BrokerError;

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int INVALID_CONFIG_PARAMETER;
}

namespace
{
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr Int16 describe_groups = 15;
constexpr Int16 list_groups = 16;
constexpr Int16 delete_groups = 42;
constexpr Int16 non_empty_group = 68;

constexpr milliseconds maintenance_interval{1000};
/// Consumers often start together, so wait for more of them.
constexpr milliseconds initial_rebalance_delay{500};
constexpr milliseconds min_session_timeout{100};
constexpr milliseconds max_session_timeout{1800 * 1000};
constexpr size_t max_group_name = 255;
constexpr size_t max_metadata_bytes = 4096;

Int64 unixMilliseconds()
{
    return std::chrono::duration_cast<milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

String join(const auto &... parts)
{
    return (std::filesystem::path{} / ... / parts).string();
}

String groupPath(const KafkaKeeper & keeper, const String & name)
{
    return join(keeper.table_path, "kafka_groups/groups", escapeForFileName(name));
}

String offsetNode(const String & topic, Int32 partition)
{
    return fmt::format("{}:{}", escapeForFileName(topic), partition);
}

/// The clients repeat the request, and look for the coordinator again.
template <typename F>
Int16 guarded(F && call)
{
    try
    {
        return call();
    }
    catch (...)
    {
        tryLogCurrentException("KafkaGroups");
        return getCurrentExceptionCode() == ErrorCodes::ACCESS_DENIED ? BrokerError::GROUP_AUTHORIZATION_FAILED : BrokerError::COORDINATOR_NOT_AVAILABLE;
    }
}
}

struct KafkaGroups::Member
{
    std::optional<String> instance_id;
    String client_id;
    milliseconds session_timeout;
    milliseconds rebalance_timeout;
    VectorWithMemoryTracking<JoinGroupProtocol> protocols;
    String assignment = {};
    /// Without a sign of life. Does not count while requests wait here.
    Clock::time_point deadline = {};
    size_t waiting = 0;
    /// Takes part in the current rebalance.
    bool joined = false;

    const JoinGroupProtocol * find(const String & protocol) const
    {
        const auto it = std::ranges::find(protocols, protocol, &JoinGroupProtocol::name);
        return it == protocols.end() ? nullptr : &*it;
    }
};

struct KafkaGroups::Group
{
    enum State
    {
        Empty,
        Joining, /// Waits for `JoinGroup` of all members.
        Syncing, /// Waits for the assignment from the leader.
        Stable,
    };

    explicit Group(const String & name_)
        : name(name_)
    {
    }

    const String name;
    std::mutex mutex;
    std::condition_variable changed;

    /// The Keeper session in which this server has become the coordinator, 0 if it is not.
    Int64 session = 0;
    Int32 version = -1;
    Int64 empty_since = 0;
    SetWithMemoryTracking<String> offset_nodes;

    State state = Empty;
    Int32 generation = 0;
    String protocol_type;
    String protocol;
    String leader;
    MapWithMemoryTracking<String, Member> members;
    Clock::time_point join_not_before;
    /// Also for the assignment.
    Clock::time_point join_deadline;
    /// When somebody has committed without being a member, as far as this server has looked.
    Int64 last_commit = 0;
    /// Goes to another server after the members have joined, because they commit before that.
    bool moving = false;

    void reset()
    {
        session = 0;
        state = Empty;
        members.clear();
        leader.clear();
        protocol.clear();
        moving = false;
        changed.notify_all();
    }

    void rebalance()
    {
        const auto now = Clock::now();
        join_not_before = now + (state == Empty ? initial_rebalance_delay : milliseconds(0));
        join_deadline = now;
        state = Joining;
        for (auto & [_, member] : members)
        {
            member.joined = false;
            join_deadline = std::max(join_deadline, now + member.rebalance_timeout);
        }
        changed.notify_all();
    }

    auto findInstance(const std::optional<String> & instance)
    {
        return std::ranges::find_if(members, [&](const auto & item) { return instance && item.second.instance_id == instance; });
    }

    Int16 check(const String & id, const std::optional<String> & instance, Int32 generation_)
    {
        if (const auto it = findInstance(instance); it != members.end() && it->first != id)
            return BrokerError::FENCED_INSTANCE_ID;
        const auto it = members.find(id);
        if (it == members.end())
            return BrokerError::UNKNOWN_MEMBER_ID;
        it->second.deadline = Clock::now() + it->second.session_timeout;
        return generation_ == generation ? BrokerError::NONE : BrokerError::ILLEGAL_GENERATION;
    }

    /// Requires that all members support it.
    bool supports(const String & protocol_) const
    {
        return std::ranges::all_of(members, [&](const auto & item) { return item.second.find(protocol_); });
    }

    void describe(const String & id, JoinGroupResponse & response) const
    {
        response.generation_id = generation;
        response.protocol_type = protocol_type;
        response.protocol_name = protocol;
        response.leader = leader;
        response.member_id = id;
        if (id == leader)
            for (const auto & [member_id, member] : members)
                response.members.push_back({member_id, member.instance_id, member.find(protocol)->metadata});
    }
};

struct KafkaGroups::Call
{
    const KafkaEndpoint & endpoint;
    const RequestHeader & header;
};

struct KafkaGroups::Access
{
    GroupPtr group;
    std::unique_lock<std::mutex> lock;
    KafkaKeeper keeper;
    Int16 error;

    /// Lets others work with the group until `done`, or until the member or the group is gone.
    template <typename F>
    Int16 wait(const KafkaGroups & parent, const String & id, F && done)
    {
        ++group->members.at(id).waiting;
        SCOPE_EXIT({
            if (const auto it = group->members.find(id); it != group->members.end())
            {
                /// The member can have left and joined again meanwhile.
                it->second.waiting -= it->second.waiting != 0;
                it->second.deadline = Clock::now() + it->second.session_timeout;
            }
        });
        auto member = group->members.end();
        while (true)
        {
            if (group->session)
                parent.advance(*group, keeper);
            member = group->members.find(id);
            if (!group->session || member == group->members.end() || done())
                break;
            const auto now = Clock::now();
            const auto next = group->join_not_before > now ? group->join_not_before : std::max(now, group->join_deadline);
            group->changed.wait_until(lock, group->state == Group::Joining ? std::min(next, now + maintenance_interval) : now + maintenance_interval);
        }
        if (!group->session)
            return BrokerError::NOT_COORDINATOR;
        return member == group->members.end() ? BrokerError::UNKNOWN_MEMBER_ID : BrokerError::NONE;
    }
};

const VectorWithMemoryTracking<APIVersionRange> & KafkaGroups::supportedAPIs()
{
    /// The versions before the flexible encoding.
    static const VectorWithMemoryTracking<APIVersionRange> result{
        {toWire(APIKey::OffsetCommit), 2, 7},
        {toWire(APIKey::OffsetFetch), 1, 5},
        {toWire(APIKey::FindCoordinator), 1, 2},
        {toWire(APIKey::JoinGroup), 1, 5},
        {toWire(APIKey::Heartbeat), 0, 3},
        {toWire(APIKey::LeaveGroup), 0, 3},
        {toWire(APIKey::SyncGroup), 0, 3},
        {describe_groups, 0, 4},
        {list_groups, 0, 2},
        {delete_groups, 0, 1},
    };
    return result;
}

std::shared_ptr<KafkaGroups::Listener> KafkaGroups::listen(ContextPtr global_context, const KafkaEndpoint & endpoint)
{
    static std::mutex listeners_mutex;
    static VectorWithMemoryTracking<std::weak_ptr<Listener>> listeners;
    std::lock_guard lock(listeners_mutex);
    std::erase_if(listeners, [](const auto & item) { return item.expired(); });
    for (const auto & item : listeners)
        if (auto listener = item.lock(); listener && listener->groups->own.table == endpoint.table
            && listener->groups->own.broker_id == endpoint.broker_id)
            return listener;
    auto listener = std::make_shared<Listener>(std::make_shared<KafkaGroups>(global_context, endpoint));
    listeners.push_back(listener);
    return listener;
}

KafkaGroups::KafkaGroups(ContextPtr global_context_, const KafkaEndpoint & endpoint_)
    : global_context(std::move(global_context_))
    , own(endpoint_)
{
    maintenance = global_context->getSchedulePool()->createTask(own.table, "KafkaGroups::maintain", [this]
    {
        try
        {
            maintain();
        }
        catch (...)
        {
            tryLogCurrentException("KafkaGroups");
        }
        maintenance->scheduleAfter(maintenance_interval.count());
    });
    maintenance->activateAndSchedule();
}

KafkaGroups::~KafkaGroups()
{
    maintenance->deactivate();
}

void KafkaGroups::stop()
{
    maintenance->deactivate();
    MapWithMemoryTracking<String, GroupPtr> stopping;
    {
        std::lock_guard lock(mutex);
        stopped = true;
        stopping.swap(groups);
    }
    guarded([&]
    {
        auto component_guard = Coordination::setCurrentComponent("KafkaGroups::stop");
        const auto keeper = getKeeper();
        keeper.client->tryRemove(join(keeper.table_path, "kafka_groups/servers", toString(own.broker_id)));
        for (const auto & [_, group] : stopping)
        {
            std::lock_guard lock(group->mutex);
            release(*group, keeper);
        }
        return BrokerError::NONE;
    });
    for (const auto & [_, group] : stopping)
    {
        std::lock_guard lock(group->mutex);
        group->reset();
    }
}

KafkaKeeper KafkaGroups::getKeeper() const
{
    return getKafkaKeeper(global_context, own);
}

Int32 KafkaGroups::choose(const Strings & servers, const String & name) const
{
    std::pair<UInt64, Int32> best{0, -1};
    for (const auto & server : servers)
    {
        SipHash hash;
        hash.update(name);
        hash.update(server);
        best = std::max(best, {hash.get64(), parse<Int32>(server)});
    }
    return best.second;
}

KafkaGroups::Access KafkaGroups::acquire(const String & name, bool create)
{
    if (name.empty() || name.size() > max_group_name)
        return {{}, {}, {}, BrokerError::INVALID_GROUP_ID};
    auto keeper = getKeeper();
    GroupPtr group;
    {
        std::lock_guard lock(mutex);
        if (stopped)
            return {{}, {}, {}, BrokerError::NOT_COORDINATOR};
        auto & place = groups[name];
        if (!place)
            place = std::make_shared<Group>(name);
        group = place;
    }
    std::unique_lock lock(group->mutex);
    const auto error = claim(*group, keeper, create);
    return {std::move(group), std::move(lock), std::move(keeper), error};
}

Int16 KafkaGroups::claim(Group & group, const KafkaKeeper & keeper, bool create) const
{
    auto & client = *keeper.client;
    const Int64 session = client.getClientID();
    if (group.session == session)
        return BrokerError::NONE;

    /// The members stay, usually this server gets the group back.
    if (registered != session)
        return BrokerError::NOT_COORDINATOR;
    const auto path = groupPath(keeper, group.name);
    const auto owner = join(path, "owner");
    const auto offsets = join(path, "offsets");
    const auto self = toString(own.broker_id);
    /// This Keeper can be behind. If the group or its offsets seemed to be missing, consumers would lose their position.
    client.sync(join(keeper.table_path, "kafka_groups"));

    Strings servers;
    client.tryGetChildren(join(keeper.table_path, "kafka_groups/servers"), servers);
    String data;
    String owner_data;
    Coordination::Stat stat;
    Coordination::Stat owner_stat;
    const bool has_owner = client.tryGet(owner, owner_data, &owner_stat);
    /// With the same session it belongs to a previous instance in this process, which is about to stop.
    if ((has_owner && (owner_data != self || owner_stat.ephemeralOwner == session)) || (!has_owner && choose(servers, group.name) != own.broker_id))
    {
        group.reset();
        return BrokerError::NOT_COORDINATOR;
    }
    if (!client.tryGet(path, data, &stat))
    {
        group.reset();
        if (!create)
            return BrokerError::GROUP_ID_NOT_FOUND;
        Coordination::Requests ops;
        ops.push_back(zkutil::makeCreateRequest(path, toString(unixMilliseconds()), zkutil::CreateMode::Persistent));
        ops.push_back(zkutil::makeCreateRequest(offsets, "", zkutil::CreateMode::Persistent));
        client.multi(ops);
        data = client.get(path, &stat);
    }

    Coordination::Requests ops;
    /// Of an earlier session of this server.
    if (has_owner)
        ops.push_back(zkutil::makeRemoveRequest(owner, owner_stat.version));
    ops.push_back(zkutil::makeCreateRequest(owner, self, zkutil::CreateMode::Ephemeral));
    ops.push_back(zkutil::makeSetRequest(path, data, stat.version));
    Coordination::Responses responses;
    if (const auto code = client.tryMulti(ops, responses); code != Coordination::Error::ZOK)
    {
        group.reset();
        if (Coordination::isUserError(code))
            return BrokerError::NOT_COORDINATOR;
        throw Coordination::Exception::fromPath(code, path);
    }

    try
    {
        /// After a short loss of the connection nobody else was the coordinator, so the members can go on.
        if (group.version != stat.version)
            group.reset();
        for (auto & [_, member] : group.members)
            member.deadline = Clock::now() + member.session_timeout;
        group.version = stat.version + 1;
        group.empty_since = parse<Int64>(data);
        const auto nodes = client.getChildren(offsets);
        group.offset_nodes = {nodes.begin(), nodes.end()};
        group.session = session;
    }
    catch (...)
    {
        /// Otherwise nobody could become the coordinator until the session ends.
        group.reset();
        client.tryRemove(owner);
        throw;
    }
    LOG_DEBUG(getLogger("KafkaGroups"), "Became the coordinator of group {}, epoch {}", group.name, group.version);
    return BrokerError::NONE;
}

void KafkaGroups::release(Group & group, const KafkaKeeper & keeper) const
{
    /// Otherwise the node can be the one of another server already.
    const bool is_owner = group.session == keeper.client->getClientID();
    group.reset();
    LOG_DEBUG(getLogger("KafkaGroups"), "Is no longer the coordinator of group {}", group.name);
    if (is_owner)
        keeper.client->tryRemove(join(groupPath(keeper, group.name), "owner"));
}

void KafkaGroups::remove(Group & group, const KafkaKeeper & keeper) const
{
    keeper.client->tryRemoveRecursive(groupPath(keeper, group.name));
    group.reset();
}

void KafkaGroups::advance(Group & group, const KafkaKeeper & keeper) const
{
    const auto now = Clock::now();
    const bool is_silent = std::erase_if(group.members, [&](const auto & item) { return !item.second.waiting && item.second.deadline < now; });
    const bool has_no_assignment = group.state == Group::Syncing && now >= group.join_deadline;
    if (has_no_assignment)
        group.members.erase(group.leader);
    if ((is_silent || has_no_assignment) && group.state != Group::Joining)
        group.rebalance();
    if (group.state != Group::Joining || (!group.members.empty() && now < group.join_not_before))
        return;

    if (now >= group.join_deadline)
        std::erase_if(group.members, [](const auto & item) { return !item.second.joined && !item.second.instance_id; });
    else if (!std::ranges::all_of(group.members, [](const auto & item) { return item.second.joined; }))
        return;

    if (group.moving)
        return release(group, keeper);
    ++group.generation;
    group.state = group.members.empty() ? Group::Empty : Group::Syncing;
    if (!group.members.empty())
    {
        /// Static members can be absent.
        const auto is_joined = [](const auto & item) { return item.second.joined; };
        if (const auto it = group.members.find(group.leader); it == group.members.end() || !is_joined(*it))
        {
            const auto first = std::ranges::find_if(group.members, is_joined);
            group.leader = (first == group.members.end() ? group.members.begin() : first)->first;
        }
        const auto & candidates = group.members.at(group.leader).protocols;
        group.protocol = std::ranges::find_if(candidates, [&](const auto & candidate) { return group.supports(candidate.name); })->name;
    }
    for (auto & [_, member] : group.members)
    {
        group.join_deadline = std::max(group.join_deadline, now + member.rebalance_timeout);
        member.joined = false;
        member.assignment.clear();
        member.deadline = now + member.session_timeout;
    }
    group.changed.notify_all();
}

template <>
Int16 KafkaGroups::process(const JoinGroupRequest & request, const Call & call, JoinGroupResponse & response)
{
    response.member_id = request.member_id;
    const milliseconds session_timeout(request.session_timeout_ms);
    if (session_timeout < min_session_timeout || session_timeout > max_session_timeout)
        return BrokerError::INVALID_SESSION_TIMEOUT;
    auto access = acquire(request.group_id, /*create=*/true);
    if (access.error)
        return access.error;
    auto & group = *access.group;
    advance(group, access.keeper);
    if (!group.session)
        return BrokerError::NOT_COORDINATOR;

    auto id = request.member_id;
    auto existing = group.findInstance(request.group_instance_id);
    if (existing != group.members.end() && !id.empty() && existing->first != id)
        return BrokerError::FENCED_INSTANCE_ID;
    const bool is_new = id.empty();
    if (is_new)
    {
        id = fmt::format("{}-{}", call.header.client_id.value_or(""), toString(UUIDHelpers::generateV4()));
        response.member_id = id;
        /// If the answer to the first request got lost, a member would remain that nobody knows.
        if (!request.group_instance_id && call.header.api_version >= 4)
            return BrokerError::MEMBER_ID_REQUIRED;
    }
    else
        existing = group.members.find(id);

    const bool has_others = group.members.size() > (existing == group.members.end() ? 0 : 1);
    const auto is_supported = [&](const auto & protocol)
    {
        return std::ranges::all_of(group.members, [&](const auto & item)
        {
            return (existing != group.members.end() && item.first == existing->first) || item.second.find(protocol.name);
        });
    };
    if (request.protocols.empty() || request.protocol_type.empty() || (has_others && group.protocol_type != request.protocol_type)
        || std::ranges::none_of(request.protocols, is_supported))
        return BrokerError::INCONSISTENT_GROUP_PROTOCOL;

    const bool is_unchanged = existing != group.members.end() && existing->second.protocols == request.protocols;
    const bool is_leader = existing != group.members.end() && existing->first == group.leader;
    if (is_new && existing != group.members.end())
    {
        /// A static member has restarted. The previous one is fenced from now on.
        auto node = group.members.extract(existing);
        node.key() = id;
        node.mapped().waiting = 0;
        group.members.insert(std::move(node));
        if (is_leader)
            group.leader = id;
        group.changed.notify_all();
    }
    auto & member = group.members[id];
    member.instance_id = request.group_instance_id;
    member.client_id = call.header.client_id.value_or("");
    member.session_timeout = session_timeout;
    member.rebalance_timeout = milliseconds(std::max(request.rebalance_timeout_ms, 0));
    member.protocols = request.protocols;
    member.deadline = Clock::now() + session_timeout;
    group.protocol_type = request.protocol_type;

    /// It has not got the previous answer, or is a static member that has restarted.
    if (is_unchanged && ((group.state == Group::Syncing && !is_new) || (group.state == Group::Stable && !is_leader)))
    {
        group.describe(id, response);
        return BrokerError::NONE;
    }

    if (group.state != Group::Joining)
        group.rebalance();
    member.joined = true;
    group.join_deadline = std::max(group.join_deadline, Clock::now() + member.rebalance_timeout);
    const auto generation = group.generation;
    if (const auto error = access.wait(*this, id, [&] { return group.generation != generation; }))
        return error;
    if (group.state == Group::Joining)
        return BrokerError::REBALANCE_IN_PROGRESS;
    group.describe(id, response);
    return BrokerError::NONE;
}

template <>
Int16 KafkaGroups::process(const SyncGroupRequest & request, const Call &, SyncGroupResponse & response)
{
    auto access = acquire(request.group_id, /*create=*/false);
    if (access.error)
        return access.error == BrokerError::GROUP_ID_NOT_FOUND ? BrokerError::UNKNOWN_MEMBER_ID : access.error;
    auto & group = *access.group;
    if (const auto error = group.check(request.member_id, request.group_instance_id, request.generation_id))
        return error;
    if (group.state == Group::Syncing && request.member_id == group.leader)
    {
        for (const auto & item : request.assignments)
            if (const auto it = group.members.find(item.member_id); it != group.members.end())
                it->second.assignment = item.assignment;
        group.state = Group::Stable;
        group.changed.notify_all();
    }
    if (const auto error = access.wait(*this, request.member_id, [&] { return group.state != Group::Syncing || group.generation != request.generation_id; }))
        return error;
    if (group.state != Group::Stable || group.generation != request.generation_id)
        return BrokerError::REBALANCE_IN_PROGRESS;
    response.assignment = group.members.at(request.member_id).assignment;
    return BrokerError::NONE;
}

template <>
Int16 KafkaGroups::process(const HeartbeatRequest & request, const Call &, HeartbeatResponse &)
{
    auto access = acquire(request.group_id, /*create=*/false);
    if (access.error)
        return access.error == BrokerError::GROUP_ID_NOT_FOUND ? BrokerError::UNKNOWN_MEMBER_ID : access.error;
    if (const auto error = access.group->check(request.member_id, request.group_instance_id, request.generation_id))
        return error;
    return access.group->state == Group::Joining ? BrokerError::REBALANCE_IN_PROGRESS : BrokerError::NONE;
}

template <>
Int16 KafkaGroups::process(const LeaveGroupRequest & request, const Call & call, LeaveGroupResponse & response)
{
    const auto leave = [&]
    {
        auto access = acquire(request.group_id, /*create=*/false);
        if (access.error)
            return access.error == BrokerError::GROUP_ID_NOT_FOUND ? BrokerError::UNKNOWN_MEMBER_ID : access.error;
        auto & group = *access.group;
        /// An administrator can remove a static member without knowing its id.
        auto it = request.member_id.empty() ? group.findInstance(request.group_instance_id) : group.members.find(request.member_id);
        if (it == group.members.end())
            return BrokerError::UNKNOWN_MEMBER_ID;
        group.members.erase(it);
        if (group.state != Group::Joining)
            group.rebalance();
        advance(group, access.keeper);
        group.changed.notify_all();
        return BrokerError::NONE;
    };
    const auto error = leave();
    if (call.header.api_version < 3 || (error != BrokerError::NONE && error != BrokerError::UNKNOWN_MEMBER_ID))
        return error;
    response.members.push_back({request.member_id, request.group_instance_id, error});
    return BrokerError::NONE;
}

template <>
Int16 KafkaGroups::process(const OffsetCommitRequest & request, const Call & call, OffsetCommitResponse & response)
{
    auto access = acquire(request.group_id, /*create=*/request.generation_id_or_member_epoch < 0);
    if (access.error)
        return access.error == BrokerError::GROUP_ID_NOT_FOUND ? BrokerError::ILLEGAL_GENERATION : access.error;
    auto & group = *access.group;
    if (request.generation_id_or_member_epoch < 0 && request.member_id.empty())
    {
        /// From a consumer that has chosen its partitions itself.
        if (!group.members.empty())
            return BrokerError::UNKNOWN_MEMBER_ID;
    }
    else if (const auto error = group.check(request.member_id, request.group_instance_id, request.generation_id_or_member_epoch))
        return error;
    else if (group.state == Group::Syncing)
        return BrokerError::REBALANCE_IN_PROGRESS;

    auto & client = *access.keeper.client;
    const auto path = groupPath(access.keeper, group.name);
    Coordination::Requests ops;
    ops.push_back(zkutil::makeCheckRequest(path, group.version));
    for (size_t t = 0; t < request.topics.size(); ++t)
    {
        const auto & topic = request.topics[t];
        for (size_t p = 0; p < topic.partitions.size(); ++p)
        {
            const auto & partition = topic.partitions[p];
            auto & error = response.topics[t].partitions[p].error_code;
            const auto metadata = partition.committed_metadata.value_or("");
            if (!call.endpoint.hasTopic(topic.name) || partition.partition_index < 0 || partition.partition_index >= call.endpoint.partitions)
                error = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
            else if (metadata.size() > max_metadata_bytes)
                error = BrokerError::OFFSET_METADATA_TOO_LARGE;
            if (error)
                continue;
            const auto node = offsetNode(topic.name, partition.partition_index);
            const auto node_path = join(path, "offsets", node);
            const auto value = fmt::format("{} {}\n{}", partition.committed_offset, partition.committed_leader_epoch, metadata);
            if (group.offset_nodes.insert(node).second)
                ops.push_back(zkutil::makeCreateRequest(node_path, value, zkutil::CreateMode::Persistent));
            else
                ops.push_back(zkutil::makeSetRequest(node_path, value, -1));
        }
    }
    if (ops.size() == 1)
        return BrokerError::NONE;

    /// The session keeps the order, so commits of the members can overlap.
    auto future = client.asyncTryMultiNoThrow(ops);
    const auto version = group.version;
    access.lock.unlock();
    const auto code = future.get().error;
    if (code == Coordination::Error::ZOK)
        return BrokerError::NONE;
    if (!Coordination::isUserError(code))
        throw Coordination::Exception::fromPath(code, path);
    /// Another server has taken over, or the group was deleted.
    access.lock.lock();
    /// This server can be the coordinator again already.
    if (group.version == version)
        release(group, access.keeper);
    return BrokerError::NOT_COORDINATOR;
}

template <>
Int16 KafkaGroups::process(const OffsetFetchRequest & request, const Call & call, OffsetFetchResponse & response)
{
    /// These versions have exactly one group.
    const auto & requested = request.groups.at(0);
    auto & result = response.groups.at(0);
    auto access = acquire(requested.group_id, /*create=*/false);
    if (access.error && access.error != BrokerError::GROUP_ID_NOT_FOUND)
        return access.error;

    if (!requested.topics && !access.error)
    {
        /// They are sorted by the topic.
        for (const auto & node : access.group->offset_nodes)
        {
            const auto separator = node.rfind(':');
            const auto topic = unescapeForFileName(node.substr(0, separator));
            const auto partition = parse<Int32>(node.substr(separator + 1));
            if (!call.endpoint.hasTopic(topic) || partition >= call.endpoint.partitions)
                continue;
            if (result.topics.empty() || result.topics.back().name != topic)
                result.topics.push_back({topic, {}});
            result.topics.back().partitions.push_back({partition, -1, -1, "", BrokerError::NONE});
        }
    }
    if (access.error)
        return BrokerError::NONE;

    std::vector<String> paths;
    VectorWithMemoryTracking<OffsetFetchPartitionResponse *> partitions;
    for (auto & topic : result.topics)
        for (auto & partition : topic.partitions)
            if (const auto node = offsetNode(topic.name, partition.partition_index); access.group->offset_nodes.contains(node))
            {
                paths.push_back(join(groupPath(access.keeper, requested.group_id), "offsets", node));
                partitions.push_back(&partition);
            }
    /// An error must not look like a missing offset, so `get` and not `tryGet`.
    auto nodes = access.keeper.client->get(paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        ReadBufferFromString in(nodes[i].data);
        readText(partitions[i]->committed_offset, in);
        assertChar(' ', in);
        readText(partitions[i]->committed_leader_epoch, in);
        assertChar('\n', in);
        readStringUntilEOF(partitions[i]->metadata.emplace(), in);
    }
    return BrokerError::NONE;
}

Int16 KafkaGroups::findCoordinator(const String & name, const KafkaEndpoint & endpoint, KafkaBrokerAddress & result) const
{
    if (name.empty() || name.size() > max_group_name)
        return BrokerError::INVALID_GROUP_ID;
    const auto keeper = getKeeper();
    String owner;
    Int32 id = -1;
    if (keeper.client->tryGet(join(groupPath(keeper, name), "owner"), owner))
        id = parse<Int32>(owner);
    else
    {
        Strings servers;
        keeper.client->tryGetChildren(join(keeper.table_path, "kafka_groups/servers"), servers);
        id = choose(servers, name);
    }
    const auto it = std::ranges::find(endpoint.brokers, id, &KafkaBrokerAddress::id);
    if (it == endpoint.brokers.end())
        return BrokerError::COORDINATOR_NOT_AVAILABLE;
    result = *it;
    return BrokerError::NONE;
}

void KafkaGroups::listGroups(Int16 version, Writer & writer)
{
    VectorWithMemoryTracking<GroupPtr> found;
    {
        std::lock_guard lock(mutex);
        for (const auto & [_, group] : groups)
            found.push_back(group);
    }
    VectorWithMemoryTracking<std::pair<String, String>> result;
    for (const auto & group : found)
    {
        std::lock_guard lock(group->mutex);
        if (group->session)
            result.emplace_back(group->name, group->protocol_type);
    }
    if (version >= 1)
        writer.writeInt32(0); /// Throttle time.
    writer.writeInt16(BrokerError::NONE);
    writer.writeArray(result, [](Writer & w, const auto & item)
    {
        w.writeString(item.first);
        w.writeString(item.second);
    });
}

void KafkaGroups::describeGroup(const String & name, Int16 version, Writer & writer)
{
    static constexpr const char * states[] = {"Empty", "PreparingRebalance", "CompletingRebalance", "Stable"};
    Access access{};
    const auto error = guarded([&]
    {
        access = acquire(name, /*create=*/false);
        return access.error;
    });
    const bool is_missing = error == BrokerError::GROUP_ID_NOT_FOUND;
    writer.writeInt16(is_missing ? BrokerError::NONE : error);
    writer.writeString(name);
    writer.writeString(is_missing ? "Dead" : error ? "" : states[access.group->state]);
    writer.writeString(error ? "" : access.group->protocol_type);
    writer.writeString(error ? "" : access.group->protocol);
    writer.writeInt32(error ? 0 : static_cast<Int32>(access.group->members.size()));
    if (!error)
        for (const auto & [id, member] : access.group->members)
        {
            const auto * protocol = member.find(access.group->protocol);
            writer.writeString(id);
            if (version >= 4)
                writer.writeNullableString(member.instance_id);
            writer.writeString(member.client_id);
            writer.writeString(""); /// The host.
            writer.writeBytes(protocol ? std::string_view(protocol->metadata) : "");
            writer.writeBytes(member.assignment);
        }
    if (version >= 3)
        writer.writeInt32(std::numeric_limits<Int32>::min()); /// Allowed operations.
}

Int16 KafkaGroups::deleteGroup(const String & name)
{
    auto access = acquire(name, /*create=*/false);
    if (access.error)
        return access.error;
    if (!access.group->members.empty())
        return non_empty_group;
    remove(*access.group, access.keeper);
    return BrokerError::NONE;
}

void KafkaGroups::handle(Session & session, const KafkaEndpoint & endpoint, const RequestHeader & header, Reader & reader, Writer & writer)
{
    auto component_guard = Coordination::setCurrentComponent("KafkaGroups::handle");
    const auto version = header.api_version;
    const auto check_access = [&] { checkKafkaAccess(session.sessionContext(), endpoint, AccessType::SELECT); };
    const auto check_end = [&]
    {
        if (!reader.empty())
            throwProtocol("Trailing bytes in request");
    };
    const auto answer = [&]<typename Request>(const Request & request, typename Request::Response & response)
    {
        return guarded([&]
        {
            check_access();
            return process(request, Call{endpoint, header}, response);
        });
    };
    const auto simple = [&]<typename Request>(std::type_identity<Request>)
    {
        const auto request = Request::decode(reader, version);
        check_end();
        typename Request::Response response;
        response.error_code = answer(request, response);
        response.encode(writer, version);
    };
    const auto read_names = [&]
    {
        VectorWithMemoryTracking<String> names;
        const Int32 count = reader.readInt32();
        for (Int32 i = 0; i < count; ++i)
            names.push_back(reader.readString());
        return names;
    };

    switch (header.api_key)
    {
        case toWire(APIKey::JoinGroup): return simple(std::type_identity<JoinGroupRequest>{});
        case toWire(APIKey::SyncGroup): return simple(std::type_identity<SyncGroupRequest>{});
        case toWire(APIKey::Heartbeat): return simple(std::type_identity<HeartbeatRequest>{});
        case toWire(APIKey::LeaveGroup): return simple(std::type_identity<LeaveGroupRequest>{});
        case toWire(APIKey::OffsetCommit):
        {
            const auto request = OffsetCommitRequest::decode(reader, version);
            check_end();
            OffsetCommitResponse response;
            for (const auto & topic : request.topics)
            {
                auto & item = response.topics.emplace_back();
                item.name = topic.name;
                for (const auto & partition : topic.partitions)
                    item.partitions.push_back({partition.partition_index, BrokerError::NONE});
            }
            if (const auto error = answer(request, response))
                for (auto & topic : response.topics)
                    for (auto & partition : topic.partitions)
                        partition.error_code = error;
            return response.encode(writer, version);
        }
        case toWire(APIKey::OffsetFetch):
        {
            const auto request = OffsetFetchRequest::decode(reader, version);
            check_end();
            OffsetFetchResponse response;
            auto & group = response.groups.emplace_back();
            if (const auto & topics = request.groups.at(0).topics)
                for (const auto & topic : *topics)
                {
                    auto & item = group.topics.emplace_back();
                    item.name = topic.name;
                    for (const auto partition : topic.partition_indexes)
                        item.partitions.push_back({partition, -1, -1, "", BrokerError::NONE});
                }
            group.error_code = answer(request, response);
            if (group.error_code)
                for (auto & topic : group.topics)
                    for (auto & partition : topic.partitions)
                        partition = {partition.partition_index, -1, -1, "", group.error_code};
            return response.encode(writer, version);
        }
        case toWire(APIKey::FindCoordinator):
        {
            const auto request = FindCoordinatorRequest::decode(reader, version);
            check_end();
            FindCoordinatorResponse response;
            auto & coordinator = response.coordinators.emplace_back();
            KafkaBrokerAddress address{-1, "", -1};
            coordinator.error_code = guarded([&]
            {
                check_access();
                /// There are no transactions.
                return request.key_type == coordinator_type_group ? findCoordinator(request.coordinator_keys.at(0), endpoint, address)
                                                                  : BrokerError::COORDINATOR_NOT_AVAILABLE;
            });
            coordinator.node_id = address.id;
            coordinator.host = address.host;
            coordinator.port = address.port;
            return response.encode(writer, version);
        }
        case list_groups:
            check_end();
            check_access();
            return listGroups(version, writer);
        case describe_groups:
        {
            const auto names = read_names();
            if (version >= 3)
                reader.readBool();
            check_end();
            check_access();
            if (version >= 1)
                writer.writeInt32(0); /// Throttle time.
            return writer.writeArray(names, [&](Writer &, const auto & name) { describeGroup(name, version, writer); });
        }
        case delete_groups:
        {
            const auto names = read_names();
            check_end();
            check_access();
            writer.writeInt32(0); /// Throttle time.
            return writer.writeArray(names, [&](Writer & w, const auto & name)
            {
                w.writeString(name);
                w.writeInt16(guarded([&]
                {
                    /// The group can belong to others.
                    checkKafkaAccess(session.sessionContext(), endpoint, AccessType::ALTER_DELETE);
                    return deleteGroup(name);
                }));
            });
        }
        default: throwProtocol(fmt::format("Unsupported Kafka API {}", header.api_key));
    }
}

void KafkaGroups::maintain()
{
    auto component_guard = Coordination::setCurrentComponent("KafkaGroups::maintain");
    /// The table can be created later.
    if (!DatabaseCatalog::instance().isTableExist(own.table, global_context))
        return;
    const auto keeper = getKeeper();
    auto & client = *keeper.client;
    const auto root = join(keeper.table_path, "kafka_groups");
    const auto self = join(root, "servers", toString(own.broker_id));
    Coordination::Stat stat;
    String data;
    const bool is_registered = client.tryGet(self, data, &stat);
    if (!is_registered || stat.ephemeralOwner != client.getClientID())
    {
        registered = 0;
        const auto uuid = toString(ServerUUID::get());
        if (is_registered && data != uuid)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Another server has the Kafka broker_id {} too, there are no consumer groups here", own.broker_id);
        /// From an earlier session.
        if (is_registered)
            client.tryRemove(self, stat.version);
        /// Not the ancestors: the table can be being dropped.
        for (const auto & path : {root, join(root, "servers"), join(root, "groups")})
            client.createIfNotExists(path, "");
        client.create(self, uuid, zkutil::CreateMode::Ephemeral);
    }
    registered = client.getClientID();

    const auto servers = client.getChildren(join(root, "servers"));
    Strings names;
    client.tryGetChildren(join(root, "groups"), names);
    MapWithMemoryTracking<String, GroupPtr> known;
    {
        std::lock_guard lock(mutex);
        known = groups;
    }
    /// Take over what nobody has.
    std::erase_if(names, [&](auto & name)
    {
        name = unescapeForFileName(name);
        return choose(servers, name) != own.broker_id || known.contains(name);
    });
    std::vector<String> owners;
    for (const auto & name : names)
        owners.push_back(join(groupPath(keeper, name), "owner"));
    auto found = client.tryGet(owners);
    for (size_t i = 0; i < names.size(); ++i)
        if (found[i].error == Coordination::Error::ZNONODE || found[i].data == toString(own.broker_id))
            if (auto access = acquire(names[i], /*create=*/false); access.group)
                known.emplace(names[i], access.group);

    size_t to_move = 1 + known.size() / 30;
    for (auto & [name, group] : known)
    {
        std::lock_guard lock(group->mutex);
        if (!group->session || claim(*group, keeper, /*create=*/false))
            continue;
        advance(*group, keeper);
        maintain(*group, keeper);
        /// A better server has come back.
        if (group->session && !group->moving && to_move && choose(servers, name) != own.broker_id)
        {
            --to_move;
            if (group->members.empty())
                release(*group, keeper);
            else
            {
                LOG_DEBUG(getLogger("KafkaGroups"), "Group {} moves to another server", name);
                group->moving = true;
                if (group->state != Group::Joining)
                    group->rebalance();
            }
        }
    }
    known.clear();

    std::lock_guard lock(mutex);
    std::erase_if(groups, [](const auto & item)
    {
        /// Nobody else can get it now.
        if (item.second.use_count() != 1)
            return false;
        std::lock_guard group_lock(item.second->mutex);
        return !item.second->session;
    });
}

void KafkaGroups::maintain(Group & group, const KafkaKeeper & keeper) const
{
    if (!group.session)
        return;
    auto & client = *keeper.client;
    const auto path = groupPath(keeper, group.name);
    const auto now = unixMilliseconds();
    const Int64 empty_since = group.members.empty() ? (group.empty_since ? group.empty_since : now) : 0;
    if (empty_since != group.empty_since)
    {
        Coordination::Stat stat;
        if (const auto code = client.trySet(path, toString(empty_since), group.version, &stat); code != Coordination::Error::ZOK)
        {
            LOG_WARNING(getLogger("KafkaGroups"), "Lost the group {}: {}", group.name, Coordination::errorMessage(code));
            return release(group, keeper);
        }
        group.empty_since = empty_since;
        group.version = stat.version;
    }

    const auto expiration = own.offset_expiration.count();
    if (!empty_since || now - std::max(empty_since, group.last_commit) <= expiration)
        return;
    /// Consumers that choose their partitions themselves commit without being members.
    std::vector<String> paths;
    for (const auto & node : group.offset_nodes)
        paths.push_back(join(path, "offsets", node));
    auto nodes = client.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
        if (nodes[i].error == Coordination::Error::ZOK)
            group.last_commit = std::max(group.last_commit, nodes[i].stat.mtime);
    if (now - group.last_commit > expiration)
        remove(group, keeper);
}
}
