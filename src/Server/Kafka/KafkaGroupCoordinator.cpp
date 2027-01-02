#include <Server/Kafka/KafkaGroupCoordinator.h>
#include <Server/Kafka/KafkaError.h>

#include <Columns/IColumn.h>
#include <Common/quoteString.h>
#include <Common/thread_local_rng.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/UUID.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <atomic>
#include <chrono>


namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int INCORRECT_DATA;
}

namespace DB::KafkaBroker
{

namespace
{

/// The waits are split into slices to notice the shutdown of the server.
constexpr auto max_wait_slice = std::chrono::milliseconds(1000);

/// The prefix of a generated member id is limited, so that the member id fits into a non-flexible Kafka string (at most 32767 bytes),
/// even if the client id or the group instance id from the request is that long.
constexpr size_t max_member_id_prefix_size = 1000;

String makeMemberId(std::string_view prefix)
{
    if (prefix.size() > max_member_id_prefix_size)
    {
        prefix = prefix.substr(0, max_member_id_prefix_size);
        /// Do not cut a UTF-8 sequence in the middle.
        size_t continuation_bytes = 0;
        while (continuation_bytes < 3 && continuation_bytes < prefix.size()
            && (static_cast<UInt8>(prefix[prefix.size() - 1 - continuation_bytes]) & 0xC0) == 0x80)
            ++continuation_bytes;
        if (continuation_bytes < prefix.size() && (static_cast<UInt8>(prefix[prefix.size() - 1 - continuation_bytes]) & 0xC0) == 0xC0)
            prefix.remove_suffix(continuation_bytes + 1);
    }
    return fmt::format("{}-{}", prefix, toString(UUIDHelpers::generateV4()));
}

/// The upper bound of the size of a member id made by `makeMemberId`.
constexpr size_t max_generated_member_id_size = max_member_id_prefix_size + 1 + 36;

size_t retainedBytesOf(
    size_t group_id_size,
    size_t protocol_type_size,
    size_t member_id_size,
    const std::optional<String> & group_instance_id,
    const String & client_id,
    const String & client_host,
    const std::vector<std::pair<String, String>> & protocols,
    size_t assignment_size)
{
    /// The fixed part is an estimate of the overhead of the structures of a member and of its group.
    size_t res = 1024 + group_id_size + protocol_type_size + member_id_size + (group_instance_id ? group_instance_id->size() : 0)
        + client_id.size() + client_host.size() + assignment_size;
    for (const auto & [name, metadata] : protocols)
        res += 64 + name.size() + metadata.size();
    return res;
}

}

GroupCoordinator & GroupCoordinator::instance()
{
    static GroupCoordinator coordinator;
    return coordinator;
}

GroupCoordinator::GroupCoordinator() = default;

Int64 GroupCoordinator::allocateProducerId()
{
    /// 63 random bits: the probability that two of a million producers get the same id is about 5e-8.
    /// The producer ids are not negative in the Kafka protocol.
    return static_cast<Int64>(thread_local_rng() >> 1);
}

ProducerEpochs & ProducerEpochs::instance()
{
    static ProducerEpochs producer_epochs;
    return producer_epochs;
}

void ProducerEpochs::expire(Clock::time_point now)
{
    while (!order.empty())
    {
        auto it = producers.find(order.front());
        chassert(it != producers.end());
        if (now - it->second.last_bump < retention)
            break;
        producers.erase(it);
        order.pop_front();
    }
}

ProducerEpochs::BumpResult ProducerEpochs::bump(Int64 producer_id, Int16 epoch)
{
    const auto now = Clock::now();
    const auto new_epoch = static_cast<Int16>(epoch + 1);

    std::lock_guard lock(mutex);
    expire(now);

    auto it = producers.find(producer_id);
    if (it != producers.end())
    {
        Producer & producer = it->second;
        if (producer.epoch > new_epoch)
            return {ErrorCode::INVALID_PRODUCER_EPOCH, -1};
        producer.epoch = new_epoch;
        producer.last_bump = now;
        /// Does not allocate.
        order.splice(order.end(), order, producer.position);
        return {ErrorCode::NONE, new_epoch};
    }

    /// All the tracked producers have bumped their epochs recently, so their delayed requests can still arrive:
    /// forgetting one of them would let such a request insert the records again. The client retries later.
    if (producers.size() >= max_producers)
        return {ErrorCode::COORDINATOR_NOT_AVAILABLE, -1};

    /// Allocate before inserting, so that an exception does not leave the containers inconsistent.
    order.push_back(producer_id);
    try
    {
        producers.emplace(producer_id, Producer{new_epoch, now, std::prev(order.end())});
    }
    catch (...)
    {
        order.pop_back();
        throw;
    }
    return {ErrorCode::NONE, new_epoch};
}

void ProducerEpochs::check(Int64 producer_id, Int16 epoch)
{
    std::lock_guard lock(mutex);
    auto it = producers.find(producer_id);
    if (it == producers.end())
        return;
    Producer & producer = it->second;
    if (epoch < producer.epoch)
        throw Error(ErrorCode::INVALID_PRODUCER_EPOCH, ErrorCodes::BAD_ARGUMENTS,
            "The epoch {} of the producer {} is fenced by its newer epoch {}", epoch, producer_id, producer.epoch);
    /// A batch of a newer epoch, e.g. bumped through another server, fences the older ones too.
    producer.epoch = epoch;
}

const char * GroupCoordinator::stateName(State state)
{
    switch (state)
    {
        case State::Empty: return "Empty";
        case State::PreparingRebalance: return "PreparingRebalance";
        case State::CompletingRebalance: return "CompletingRebalance";
        case State::Stable: return "Stable";
    }
}

String GroupCoordinator::metadataForProtocol(const Member & member, const String & protocol)
{
    for (const auto & [name, metadata] : member.protocols)
        if (name == protocol)
            return metadata;
    return {};
}

GroupCoordinator::RetainedBytesCharge::~RetainedBytesCharge()
{
    if (total)
        *total -= charged;
}

void GroupCoordinator::RetainedBytesCharge::set(size_t & total_, size_t bytes_)
{
    chassert(!total || total == &total_);
    total = &total_;
    *total = *total - charged + bytes_;
    charged = bytes_;
}

size_t GroupCoordinator::retainedBytes(const Member & member)
{
    return retainedBytesOf(member.group_id_size, member.protocol_type_size, member.member_id.size(), member.group_instance_id, member.client_id,
        member.client_host, member.protocols, member.assignment.size());
}

bool GroupCoordinator::canRetain(size_t old_bytes, size_t new_bytes) const
{
    return new_bytes <= old_bytes || retained_bytes - old_bytes + new_bytes <= max_retained_bytes;
}

GroupCoordinator::Members::iterator GroupCoordinator::findStaticMember(Group & group, const std::optional<String> & group_instance_id)
{
    if (!group_instance_id)
        return group.members.end();
    return std::find_if(group.members.begin(), group.members.end(),
        [&](const auto & member) { return member.second.group_instance_id == group_instance_id; });
}

ErrorCode GroupCoordinator::checkMember(Group & group, const String & member_id, const std::optional<String> & group_instance_id)
{
    /// The instance id of a static member belongs to its latest member id: the previous one is fenced.
    if (auto it = findStaticMember(group, group_instance_id); it != group.members.end() && it->first != member_id)
        return ErrorCode::FENCED_INSTANCE_ID;
    if (!group.members.contains(member_id))
        return ErrorCode::UNKNOWN_MEMBER_ID;
    return ErrorCode::NONE;
}

void GroupCoordinator::removeGroupIfUnused(Groups::iterator it)
{
    if (it->second.members.empty() && it->second.waiters == 0)
        groups.erase(it);
}

void GroupCoordinator::removeExpired(Clock::time_point now)
{
    for (auto it = groups.begin(); it != groups.end();)
    {
        auto next = std::next(it);
        expireMembers(it->second, now);
        removeGroupIfUnused(it);
        it = next;
    }
}

void GroupCoordinator::prepareRebalance(Group & group, Clock::time_point now, std::chrono::milliseconds initial_delay)
{
    const bool initial = group.state == State::Empty;
    group.state = State::PreparingRebalance;

    Int32 rebalance_timeout_ms = 0;
    for (auto & [_, member] : group.members)
    {
        member.joined = member.awaiting == Member::Awaiting::Join;
        rebalance_timeout_ms = std::max(rebalance_timeout_ms, member.rebalance_timeout_ms);
    }

    group.rebalance_deadline = now + std::chrono::milliseconds(rebalance_timeout_ms);
    group.initial_delay_deadline = initial ? now + initial_delay : now;
    group.rebalance_deadline = std::max(group.rebalance_deadline, group.initial_delay_deadline);
    cv.notify_all();
}

void GroupCoordinator::tryCompleteJoin(Group & group, Clock::time_point now)
{
    if (group.state != State::PreparingRebalance || now < group.initial_delay_deadline)
        return;

    bool all_joined = std::all_of(group.members.begin(), group.members.end(), [](const auto & member) { return member.second.joined; });
    if (!all_joined && now < group.rebalance_deadline)
        return;

    /// The members that did not rejoin in time are removed.
    std::erase_if(group.members, [](const auto & member) { return !member.second.joined; });

    ++group.generation;
    if (group.members.empty())
    {
        group.state = State::Empty;
        group.leader.clear();
        group.protocol_name.clear();
        cv.notify_all();
        return;
    }

    /// The first protocol of the leader supported by all members.
    if (!group.members.contains(group.leader))
        group.leader = group.members.begin()->first;

    group.protocol_name.clear();
    for (const auto & [name, _] : group.members.at(group.leader).protocols)
    {
        bool supported = std::all_of(group.members.begin(), group.members.end(), [&](const auto & member)
        {
            const auto & protocols = member.second.protocols;
            return std::any_of(protocols.begin(), protocols.end(), [&](const auto & protocol) { return protocol.first == name; });
        });
        if (supported)
        {
            group.protocol_name = name;
            break;
        }
    }

    for (auto & [_, member] : group.members)
    {
        /// Free the memory of the assignment, not only its size, because the charge is released.
        String().swap(member.assignment);
        member.charge.set(retained_bytes, retainedBytes(member));
    }

    group.state = State::CompletingRebalance;
    cv.notify_all();
}

void GroupCoordinator::expireMembers(Group & group, Clock::time_point now)
{
    size_t removed = std::erase_if(group.members, [&](const auto & member)
    {
        return member.second.awaiting == Member::Awaiting::None && now - member.second.last_heartbeat > std::chrono::milliseconds(member.second.session_timeout_ms);
    });

    if (!removed)
        return;

    if (group.members.empty() && group.state != State::PreparingRebalance)
    {
        group.state = State::Empty;
        ++group.generation;
        cv.notify_all();
    }
    else if (group.state == State::Stable || group.state == State::CompletingRebalance)
    {
        prepareRebalance(group, now, std::chrono::milliseconds(0));
    }
}

GroupCoordinator::JoinResult GroupCoordinator::joinGroup(const JoinRequest & request, UInt64 initial_rebalance_delay_ms, const IsCancelled & is_cancelled)
{
    JoinResult result;

    if (request.group_id.empty())
    {
        result.error = ErrorCode::INVALID_GROUP_ID;
        return result;
    }

    if (request.session_timeout_ms <= 0 || request.session_timeout_ms > 3600 * 1000 || request.protocols.empty())
    {
        result.error = ErrorCode::INVALID_SESSION_TIMEOUT;
        return result;
    }

    std::unique_lock lock(mutex);
    auto now = Clock::now();

    auto group_it = groups.find(request.group_id);
    if (group_it == groups.end())
    {
        /// The groups that are not used anymore are removed when a new group is created, so their number is bounded.
        removeExpired(now);
        group_it = groups.emplace(request.group_id, Group{}).first;
    }

    Group & group = group_it->second;
    ++group.waiters;
    SCOPE_EXIT({
        --group.waiters;
        removeGroupIfUnused(group_it);
    });

    expireMembers(group, now);

    /// A static member (with `group.instance.id`) that joins without a member id has restarted:
    /// it takes the place of the member with the same instance id, see below.
    String replaced_member_id;
    if (request.member_id.empty())
    {
        if (auto it = findStaticMember(group, request.group_instance_id); it != group.members.end())
            replaced_member_id = it->first;
    }
    else if (ErrorCode error = checkMember(group, request.member_id, request.group_instance_id); error != ErrorCode::NONE)
    {
        result.error = error;
        return result;
    }

    if (!group.members.empty())
    {
        if (group.protocol_type != request.protocol_type)
        {
            result.error = ErrorCode::INCONSISTENT_GROUP_PROTOCOL;
            return result;
        }

        /// At least one protocol must be supported by all members.
        bool has_common_protocol = false;
        for (const auto & [name, _] : request.protocols)
        {
            bool supported = std::all_of(group.members.begin(), group.members.end(), [&](const auto & member)
            {
                if (member.first == request.member_id || member.first == replaced_member_id)
                    return true;
                const auto & protocols = member.second.protocols;
                return std::any_of(protocols.begin(), protocols.end(), [&](const auto & protocol) { return protocol.first == name; });
            });
            if (supported)
            {
                has_common_protocol = true;
                break;
            }
        }
        if (!has_common_protocol)
        {
            result.error = ErrorCode::INCONSISTENT_GROUP_PROTOCOL;
            return result;
        }
    }

    /// The data of the member is retained until it leaves or its session times out, also after the client disconnects.
    {
        const Member * existing = nullptr;
        if (!replaced_member_id.empty())
            existing = &group.members.at(replaced_member_id);
        else if (!request.member_id.empty())
            existing = &group.members.at(request.member_id);

        const size_t old_bytes = existing ? existing->charge.bytes() : 0;
        const size_t new_bytes = retainedBytesOf(
            request.group_id.size(),
            request.protocol_type.size(),
            request.member_id.empty() ? max_generated_member_id_size : request.member_id.size(),
            request.group_instance_id, request.client_id, request.client_host, request.protocols,
            existing ? existing->assignment.size() : 0);
        if (!canRetain(old_bytes, new_bytes))
        {
            result.error = ErrorCode::COORDINATOR_NOT_AVAILABLE;
            return result;
        }
    }

    String member_id = request.member_id;
    bool keeps_assignment = false;
    if (!replaced_member_id.empty())
    {
        /// The restarted static member gets a new member id and keeps the state of the previous one, including its assignment.
        /// The requests with the previous member id are fenced from now on, see `checkMember`.
        member_id = makeMemberId(*request.group_instance_id);
        auto node = group.members.extract(replaced_member_id);
        node.key() = member_id;
        node.mapped().member_id = member_id;
        /// The group does not have to rebalance if it is stable and the member supports the same protocols as before.
        keeps_assignment = group.state == State::Stable && node.mapped().protocols == request.protocols;
        group.members.insert(std::move(node));
        if (group.leader == replaced_member_id)
            group.leader = member_id;
        /// The requests of the previous member that are waiting.
        cv.notify_all();
    }
    else if (member_id.empty())
    {
        member_id = makeMemberId(request.client_id.empty() ? "member" : request.client_id);
        group.members[member_id].member_id = member_id;
    }

    /// The strings are assigned by new copies rather than by copy assignment, which could keep a larger allocation
    /// of the previous value, while only the new sizes are charged.
    group.protocol_type = String(request.protocol_type);

    {
        Member & member = group.members.at(member_id);
        member.group_instance_id = std::optional<String>(request.group_instance_id);
        member.client_id = String(request.client_id);
        member.client_host = String(request.client_host);
        member.session_timeout_ms = request.session_timeout_ms;
        member.rebalance_timeout_ms = request.rebalance_timeout_ms > 0 ? request.rebalance_timeout_ms : request.session_timeout_ms;
        member.protocols = std::vector<std::pair<String, String>>(request.protocols);
        member.last_heartbeat = now;
        member.awaiting = keeps_assignment ? Member::Awaiting::None : Member::Awaiting::Join;
        member.group_id_size = request.group_id.size();
        member.protocol_type_size = group.protocol_type.size();
        member.charge.set(retained_bytes, retainedBytes(member));
    }

    auto fill_result = [&]
    {
        result.generation_id = group.generation;
        result.protocol_type = group.protocol_type;
        result.protocol_name = group.protocol_name;
        result.leader = group.leader;
        result.member_id = member_id;

        if (member_id == group.leader)
            for (const auto & [id, other] : group.members)
                result.members.push_back({id, other.group_instance_id, metadataForProtocol(other, group.protocol_name)});
    };

    if (keeps_assignment)
    {
        /// The member continues in the current generation: its SyncGroup request returns the assignment it had.
        fill_result();
        return result;
    }

    if (group.state != State::PreparingRebalance)
        prepareRebalance(group, now, std::chrono::milliseconds(initial_rebalance_delay_ms));

    group.members.at(member_id).joined = true;
    const Int32 target_generation = group.generation + 1;

    while (true)
    {
        now = Clock::now();
        expireMembers(group, now);
        tryCompleteJoin(group, now);

        auto it = group.members.find(member_id);
        if (it == group.members.end())
        {
            result.error = checkMember(group, member_id, request.group_instance_id);
            return result;
        }

        if (group.generation >= target_generation && group.state != State::PreparingRebalance)
            break;

        if (is_cancelled())
        {
            it->second.awaiting = Member::Awaiting::None;
            result.error = ErrorCode::COORDINATOR_NOT_AVAILABLE;
            return result;
        }

        auto deadline = std::min({now + max_wait_slice, std::max(group.initial_delay_deadline, now), group.rebalance_deadline});
        if (deadline <= now)
            deadline = now + max_wait_slice;
        cv.wait_until(lock, deadline);
    }

    Member & member = group.members.at(member_id);
    member.awaiting = Member::Awaiting::None;
    member.last_heartbeat = Clock::now();

    fill_result();
    return result;
}

GroupCoordinator::SyncResult GroupCoordinator::syncGroup(
    const String & group_id,
    Int32 generation_id,
    const String & member_id,
    const std::optional<String> & group_instance_id,
    const std::vector<std::pair<String, String>> & assignments,
    const IsCancelled & is_cancelled)
{
    SyncResult result;

    std::unique_lock lock(mutex);
    auto group_it = groups.find(group_id);
    if (group_it == groups.end())
    {
        result.error = ErrorCode::UNKNOWN_MEMBER_ID;
        return result;
    }

    Group & group = group_it->second;
    ++group.waiters;
    SCOPE_EXIT({
        --group.waiters;
        removeGroupIfUnused(group_it);
    });

    auto now = Clock::now();
    expireMembers(group, now);

    if (ErrorCode error = checkMember(group, member_id, group_instance_id); error != ErrorCode::NONE)
    {
        result.error = error;
        return result;
    }
    auto it = group.members.find(member_id);

    if (generation_id != group.generation)
    {
        result.error = ErrorCode::ILLEGAL_GENERATION;
        return result;
    }

    it->second.last_heartbeat = now;
    result.protocol_type = group.protocol_type;
    result.protocol_name = group.protocol_name;

    if (group.state == State::PreparingRebalance || group.state == State::Empty)
    {
        result.error = ErrorCode::REBALANCE_IN_PROGRESS;
        return result;
    }

    if (group.state == State::CompletingRebalance && member_id == group.leader)
    {
        /// The assignments are retained as long as the members, see `max_retained_bytes`.
        /// If an assignment is repeated for a member, the last one is stored.
        size_t old_bytes = 0;
        size_t new_bytes = 0;
        {
            std::map<std::string_view, size_t> assignment_sizes;
            for (const auto & [assigned_member, assignment] : assignments)
                if (group.members.contains(assigned_member))
                    assignment_sizes[assigned_member] = assignment.size();
            for (const auto & [assigned_member, size] : assignment_sizes)
            {
                old_bytes += group.members.at(String(assigned_member)).assignment.size();
                new_bytes += size;
            }
        }
        if (!canRetain(old_bytes, new_bytes))
        {
            result.error = ErrorCode::COORDINATOR_NOT_AVAILABLE;
            return result;
        }

        for (const auto & [assigned_member, assignment] : assignments)
            if (auto assigned_it = group.members.find(assigned_member); assigned_it != group.members.end())
            {
                assigned_it->second.assignment = String(assignment);
                assigned_it->second.charge.set(retained_bytes, retainedBytes(assigned_it->second));
            }

        group.state = State::Stable;
        cv.notify_all();
    }

    /// As in Kafka, the leader has the rebalance timeout to send the assignments, which can be much longer than the session
    /// timeout. The members that are not waiting here are still expired after the session timeout, which ends the wait.
    const auto deadline = now + std::chrono::milliseconds(std::max(it->second.session_timeout_ms, it->second.rebalance_timeout_ms));
    it->second.awaiting = Member::Awaiting::Sync;

    while (group.state == State::CompletingRebalance && group.generation == generation_id)
    {
        now = Clock::now();
        if (now >= deadline || is_cancelled())
            break;

        cv.wait_until(lock, std::min(deadline, now + max_wait_slice));
        expireMembers(group, Clock::now());
        if (ErrorCode error = checkMember(group, member_id, group_instance_id); error != ErrorCode::NONE)
        {
            result.error = error;
            return result;
        }
    }

    Member & member = group.members.at(member_id);
    member.awaiting = Member::Awaiting::None;
    member.last_heartbeat = Clock::now();

    if (group.state != State::Stable || group.generation != generation_id)
    {
        result.error = ErrorCode::REBALANCE_IN_PROGRESS;
        return result;
    }

    result.assignment = member.assignment;
    return result;
}

ErrorCode GroupCoordinator::heartbeat(const String & group_id, Int32 generation_id, const String & member_id, const std::optional<String> & group_instance_id)
{
    std::lock_guard lock(mutex);
    auto group_it = groups.find(group_id);
    if (group_it == groups.end())
        return ErrorCode::UNKNOWN_MEMBER_ID;

    Group & group = group_it->second;
    auto now = Clock::now();
    expireMembers(group, now);

    if (ErrorCode error = checkMember(group, member_id, group_instance_id); error != ErrorCode::NONE)
    {
        removeGroupIfUnused(group_it);
        return error;
    }

    group.members.at(member_id).last_heartbeat = now;
    if (generation_id != group.generation)
        return ErrorCode::ILLEGAL_GENERATION;
    if (group.state == State::PreparingRebalance)
        return ErrorCode::REBALANCE_IN_PROGRESS;
    return ErrorCode::NONE;
}

ErrorCode GroupCoordinator::leaveGroup(const String & group_id, const String & member_id, const std::optional<String> & group_instance_id)
{
    std::lock_guard lock(mutex);
    auto group_it = groups.find(group_id);
    if (group_it == groups.end())
        return ErrorCode::UNKNOWN_MEMBER_ID;

    Group & group = group_it->second;
    if (member_id.empty() && group_instance_id)
    {
        /// A static member is removed by its instance id, e.g. by an admin client: it does not leave the group when it stops.
        auto it = findStaticMember(group, group_instance_id);
        if (it == group.members.end())
            return ErrorCode::UNKNOWN_MEMBER_ID;
        group.members.erase(it);
    }
    else
    {
        if (ErrorCode error = checkMember(group, member_id, group_instance_id); error != ErrorCode::NONE)
            return error;
        group.members.erase(member_id);
    }

    auto now = Clock::now();
    if (group.members.empty())
    {
        if (group.state != State::PreparingRebalance)
        {
            group.state = State::Empty;
            ++group.generation;
        }
        cv.notify_all();
    }
    else if (group.state != State::PreparingRebalance)
    {
        prepareRebalance(group, now, std::chrono::milliseconds(0));
    }
    else
    {
        tryCompleteJoin(group, now);
    }

    removeGroupIfUnused(group_it);
    return ErrorCode::NONE;
}

ErrorCode GroupCoordinator::validateOffsetCommit(const String & group_id, Int32 generation_id, const String & member_id, const std::optional<String> & group_instance_id)
{
    if (group_id.empty())
        return ErrorCode::INVALID_GROUP_ID;

    std::lock_guard lock(mutex);
    auto group_it = groups.find(group_id);

    /// The members whose sessions have timed out are removed first: nothing else removes the last member
    /// of a group that died without leaving it, and it must not block the commits below forever.
    if (group_it != groups.end())
    {
        expireMembers(group_it->second, Clock::now());
        removeGroupIfUnused(group_it);
        group_it = groups.find(group_id);
    }

    /// A commit outside of group membership, e.g. by a consumer with manually assigned partitions.
    if (generation_id < 0 && member_id.empty())
    {
        if (group_it == groups.end() || group_it->second.members.empty())
            return ErrorCode::NONE;
        return ErrorCode::UNKNOWN_MEMBER_ID;
    }

    if (group_it == groups.end())
        return ErrorCode::UNKNOWN_MEMBER_ID;

    Group & group = group_it->second;

    if (ErrorCode error = checkMember(group, member_id, group_instance_id); error != ErrorCode::NONE)
        return error;
    auto it = group.members.find(member_id);
    if (generation_id != group.generation)
        return ErrorCode::ILLEGAL_GENERATION;
    /// The members commit their offsets before rejoining, while the group is preparing a rebalance,
    /// but the assignment of the new generation is not known yet while it is completing.
    if (group.state == State::CompletingRebalance)
        return ErrorCode::REBALANCE_IN_PROGRESS;

    it->second.last_heartbeat = Clock::now();
    return ErrorCode::NONE;
}

std::vector<GroupCoordinator::GroupListing> GroupCoordinator::listGroups()
{
    std::lock_guard lock(mutex);
    std::vector<GroupListing> res;
    removeExpired(Clock::now());
    for (const auto & [group_id, group] : groups)
    {
        if (group.members.empty() && group.state == State::Empty)
            continue;
        res.push_back({group_id, group.protocol_type, stateName(group.state)});
    }
    return res;
}

GroupCoordinator::GroupDescription GroupCoordinator::describeGroup(const String & group_id)
{
    std::lock_guard lock(mutex);
    GroupDescription res;
    res.group_id = group_id;

    auto it = groups.find(group_id);
    if (it != groups.end())
    {
        expireMembers(it->second, Clock::now());
        removeGroupIfUnused(it);
        it = groups.find(group_id);
    }

    if (it == groups.end())
    {
        res.state = "Dead";
        return res;
    }

    Group & group = it->second;
    res.state = stateName(group.state);
    res.protocol_type = group.protocol_type;
    if (group.state == State::Stable || group.state == State::CompletingRebalance)
        res.protocol_name = group.protocol_name;

    for (const auto & [member_id, member] : group.members)
        res.members.push_back({member_id, member.group_instance_id, member.client_id, member.client_host,
            metadataForProtocol(member, group.protocol_name), member.assignment});

    return res;
}


namespace
{

String offsetsTableName(const BrokerSettings & settings)
{
    return backQuoteIfNeed(settings.database) + "." + backQuoteIfNeed(settings.offsets_table);
}

bool offsetsTableExists(const BrokerSettings & settings, ContextPtr context)
{
    return DatabaseCatalog::instance().isTableExist(StorageID(settings.database, settings.offsets_table), context);
}

/// A stored version of a committed offset may be ahead of the clock of this server by at most this much (e.g. it was written
/// by another server with a clock ahead of this one). A version further in the future (the table is writable by the users who
/// commit offsets) is rejected, so that the versions stay far from the overflow of `Int64` and the counter of the versions
/// of this server, which is shared by all groups, does not jump into the far future.
constexpr Int64 max_commit_time_ahead_us = 24LL * 3600 * 1000 * 1000;

Int64 nowMicroseconds()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

/// Returns the version of a committed offset: the current time in microseconds, strictly increasing within the server,
/// so that two commits of the same partition in the same microsecond are still ordered as they were made.
/// The version is also greater than `max_stored_commit_time`, the latest version already stored for the group, which may come
/// from another server (with a clock ahead of this one) if the table is shared, e.g. `ReplicatedReplacingMergeTree`.
/// `max_stored_commit_time` is validated by `maxStoredCommitTime`, so neither it nor the counter can be close to the overflow.
Int64 nextCommitTime(Int64 max_stored_commit_time)
{
    static std::atomic<Int64> last_commit_time{0};
    Int64 now = nowMicroseconds();
    Int64 prev = last_commit_time.load(std::memory_order_relaxed);
    Int64 next = 0;
    do
    {
        next = std::max({now, prev + 1, max_stored_commit_time + 1});
    } while (!last_commit_time.compare_exchange_weak(prev, next, std::memory_order_relaxed));
    return next;
}

/// Returns the latest version of the committed offsets of the group in the table.
/// It is read by the server rather than by the user, who needs only `INSERT` on the table to commit.
/// Throws if the version is too far in the future, see `max_commit_time_ahead_us`.
Int64 maxStoredCommitTime(const String & group_id, const BrokerSettings & settings, ContextPtr context)
{
    auto internal_context = Context::createCopy(context->getGlobalContext());
    internal_context->makeQueryContext();
    internal_context->setCurrentQueryId({});

    Int64 res = 0;
    runSelect(
        fmt::format(
            "SELECT toUnixTimestamp64Micro(max(commit_time)) FROM {} WHERE group_id = {}",
            offsetsTableName(settings), quoteString(group_id)),
        internal_context,
        [&](const Block & block)
        {
            res = block.getByPosition(0).column->getInt(0);
            return false;
        },
        /* internal = */ true);

    const Int64 now = nowMicroseconds();
    if (res > now + max_commit_time_ahead_us)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The latest version (`commit_time`) of the committed offsets of the group {} in {} is {} microseconds since the epoch, "
            "which is more than a day ahead of the current time ({}), so no newer version can be assigned to a commit",
            group_id, offsetsTableName(settings), res, now);
    return res;
}

}

void commitOffsets(const String & group_id, const std::vector<CommittedOffset> & offsets, const BrokerSettings & settings, const QueryContextFactory & make_context)
{
    if (offsets.empty())
        return;

    auto context = make_context();
    /// The grants of the user on the table of committed offsets are checked before (`INSERT` is needed to commit),
    /// so the table is created by the server rather than by the user, who does not need the right to create tables.
    if (!offsetsTableExists(settings, context))
    {
        auto internal_context = Context::createCopy(context->getGlobalContext());
        internal_context->makeQueryContext();
        internal_context->setCurrentQueryId({});
        runQuery(fmt::format(
            "CREATE TABLE IF NOT EXISTS {} (group_id String, topic String, partition Int32, committed_offset Int64, metadata String, commit_time DateTime64(6)) "
            "ENGINE = ReplacingMergeTree(commit_time) ORDER BY (group_id, topic, partition)",
            offsetsTableName(settings)), internal_context);
    }

    /// The previous commits of the group may have been made through another server sharing the table, so the new versions
    /// must be greater than the stored ones, whatever the clocks of the servers are.
    Int64 max_stored_commit_time = maxStoredCommitTime(group_id, settings, context);

    String query = fmt::format("INSERT INTO {} (group_id, topic, partition, committed_offset, metadata, commit_time) VALUES ", offsetsTableName(settings));
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        const auto & offset = offsets[i];
        query += fmt::format("{}({}, {}, {}, {}, {}, fromUnixTimestamp64Micro({}))",
            i ? ", " : "", quoteString(group_id), quoteString(offset.topic), offset.partition, offset.offset, quoteString(offset.metadata),
            nextCommitTime(max_stored_commit_time));
    }

    /// The insert is made with the settings of the user (e.g. `insert_quorum` for a replicated table), except that it is
    /// never asynchronous: a successful `OffsetCommit` must mean that the offsets are stored and visible to the next fetch,
    /// while with `async_insert = 1, wait_for_async_insert = 0` the insert returns before the data is written (or fails).
    auto insert_context = make_context();
    insert_context->setSetting("async_insert", Field(false));
    runQueryWithData(query, insert_context);
}

std::vector<CommittedOffset> fetchCommittedOffsets(const String & group_id, const BrokerSettings & settings, const QueryContextFactory & make_context)
{
    std::vector<CommittedOffset> res;
    auto context = make_context();
    if (!offsetsTableExists(settings, context))
        return res;

    runSelect(
        fmt::format(
            "SELECT topic, partition, tupleElement(latest, 1), tupleElement(latest, 2) FROM "
            "(SELECT topic, partition, argMax((committed_offset, metadata), commit_time) AS latest FROM {} WHERE group_id = {} GROUP BY topic, partition)",
            offsetsTableName(settings), quoteString(group_id)),
        context,
        [&](const Block & block)
        {
            for (size_t row = 0; row < block.rows(); ++row)
                res.push_back({
                    String(block.getByPosition(0).column->getDataAt(row)),
                    static_cast<Int32>(block.getByPosition(1).column->getInt(row)),
                    block.getByPosition(2).column->getInt(row),
                    String(block.getByPosition(3).column->getDataAt(row))});
            return true;
        });

    return res;
}

}
