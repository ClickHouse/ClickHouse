#include <Interpreters/QuerySchedulingGroup.h>

#include <Interpreters/QuerySlot.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/defines.h>

#include <algorithm>
#include <vector>

namespace ProfileEvents
{
    extern const Event ConcurrentQuerySlotsJoined;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int QUERY_SLOT_ACQUISITION_TIMEOUT;
}

namespace
{

struct DistributedQueryIDHash
{
    size_t operator()(const QuerySchedulingGroup::DistributedQueryID & id) const
    {
        SipHash hash;
        hash.update(id.initial_query_id);
        hash.update(id.initial_query_start_time_microseconds);
        return hash.get64();
    }
};

struct RegisteredGroup
{
    std::weak_ptr<QuerySchedulingGroup> group;
    std::optional<UUID> user_id;
    bool is_initial_query = false;
    std::vector<String> remote_users;
};

struct Registry
{
    std::mutex mutex;

    /// Several groups have the same id only if a client made up the id of a secondary query.
    UnorderedMapWithMemoryTracking<QuerySchedulingGroup::DistributedQueryID, std::vector<RegisteredGroup>, DistributedQueryIDHash> groups
        TSA_GUARDED_BY(mutex);
};

Registry & getRegistry()
{
    /// Never destroyed: a group may outlive the static objects.
    static Registry * instance = new Registry;
    return *instance;
}

}

QuerySchedulingGroup::~QuerySchedulingGroup()
{
    if (registered_id.initial_query_id.empty())
        return;

    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    auto it = registry.groups.find(registered_id);
    if (it == registry.groups.end())
        return;
    std::erase_if(it->second, [](const RegisteredGroup & registered) { return registered.group.expired(); });
    if (it->second.empty())
        registry.groups.erase(it);
}

QuerySchedulingGroupPtr QuerySchedulingGroup::registerGroup(
    const DistributedQueryID & id, const std::optional<UUID> & user_id, const QuerySchedulingGroupPtr & group, bool is_initial_query)
{
    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    group->registered_id = id; /// Before the insertion, so that the destructor cleans up after an exception
    auto & registered_groups = registry.groups[id];
    for (const auto & registered : registered_groups)
    {
        if (registered.user_id == user_id)
        {
            if (auto other = registered.group.lock())
                return other;
        }
    }

    registered_groups.push_back({.group = group, .user_id = user_id, .is_initial_query = is_initial_query, .remote_users = {}});
    return group;
}

QuerySchedulingGroupPtr QuerySchedulingGroup::find(
    const DistributedQueryID & id, const std::optional<UUID> & user_id, const String & user_name)
{
    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    auto it = registry.groups.find(id);
    if (it == registry.groups.end())
        return nullptr;

    for (const auto & registered : it->second)
    {
        if (registered.user_id == user_id)
        {
            if (auto group = registered.group.lock())
                return group;
        }
    }
    for (const auto & registered : it->second)
    {
        if (std::ranges::contains(registered.remote_users, user_name))
        {
            if (auto group = registered.group.lock())
                return group;
        }
    }
    return nullptr;
}

void QuerySchedulingGroup::addRemoteUser(const DistributedQueryID & id, const String & remote_user)
{
    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    auto it = registry.groups.find(id);
    if (it == registry.groups.end())
        return;

    for (auto & registered : it->second)
    {
        if (registered.is_initial_query && !registered.group.expired())
        {
            if (!std::ranges::contains(registered.remote_users, remote_user))
                registered.remote_users.push_back(remote_user);
            return;
        }
    }
}

std::shared_ptr<QuerySlot> QuerySchedulingGroup::acquireQuerySlot(
    const String & resource_name, std::chrono::steady_clock::time_point admission_deadline, const String & query_id)
{
    // A link of another unit comes from a resource being recreated with another cost unit: run without a slot
    ResourceLink link = classifier->get(resource_name);
    if (link.unit != CostUnit::QuerySlot)
        return nullptr;

    // Admit one part at a time, so the group never holds two slots.
    std::unique_lock lock{admission_mutex, std::defer_lock};
    if (admission_deadline == std::chrono::steady_clock::time_point::max())
        lock.lock();
    else if (!lock.try_lock_until(admission_deadline))
        throw Exception(ErrorCodes::QUERY_SLOT_ACQUISITION_TIMEOUT,
            "Timed out waiting to acquire a query slot for workload scheduling (exceeded workload_admission_timeout_ms)");

    if (auto slot = query_slot.lock())
    {
        ProfileEvents::increment(ProfileEvents::ConcurrentQuerySlotsJoined);
        return slot;
    }

    auto slot = std::make_shared<QuerySlot>(link, admission_deadline, query_id);
    query_slot = slot;
    return slot;
}

}
