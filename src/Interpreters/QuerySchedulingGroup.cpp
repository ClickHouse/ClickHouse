#include <Interpreters/QuerySchedulingGroup.h>

#include <Interpreters/QuerySlot.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/defines.h>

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

struct RegistryKey
{
    QuerySchedulingGroup::DistributedQueryID id;
    String user;

    bool operator==(const RegistryKey &) const = default;
};

struct RegistryKeyHash
{
    size_t operator()(const RegistryKey & key) const
    {
        SipHash hash;
        hash.update(key.id.initial_query_id);
        hash.update(key.id.initial_query_start_time_microseconds);
        hash.update(key.user);
        return hash.get64();
    }
};

struct Registry
{
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<RegistryKey, std::weak_ptr<QuerySchedulingGroup>, RegistryKeyHash> groups TSA_GUARDED_BY(mutex);

    QuerySchedulingGroupPtr find(const RegistryKey & key) TSA_REQUIRES(mutex)
    {
        auto it = groups.find(key);
        return it == groups.end() ? nullptr : it->second.lock();
    }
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
    if (registered_users.empty())
        return;

    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    for (auto & user : registered_users)
    {
        /// Another group may have taken the place of this one after its last reference was dropped.
        auto it = registry.groups.find({registered_id, std::move(user)});
        if (it != registry.groups.end() && it->second.expired())
            registry.groups.erase(it);
    }
}

QuerySchedulingGroupPtr QuerySchedulingGroup::registerGroup(
    const DistributedQueryID & id, const String & user, const QuerySchedulingGroupPtr & group, bool is_initial_query)
{
    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    if (auto other = registry.find({id, user}))
        return other;

    group->registered_id = id;
    group->registered_users.push_back(user);
    group->is_initial_query = is_initial_query;
    registry.groups[{id, user}] = group;
    return group;
}

QuerySchedulingGroupPtr QuerySchedulingGroup::find(const DistributedQueryID & id, const String & user)
{
    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    return registry.find({id, user});
}

void QuerySchedulingGroup::addRemoteUser(const DistributedQueryID & id, const String & user, const String & remote_user)
{
    if (user == remote_user)
        return;

    /// Declared before the lock: the destructor of a group locks the registry too.
    QuerySchedulingGroupPtr group;
    QuerySchedulingGroupPtr other;

    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    group = registry.find({id, user});
    /// A remote user finds the group too, but only the user of the query can add another one.
    if (!group || !group->is_initial_query || group->registered_users.front() != user)
        return;
    other = registry.find({id, remote_user});
    if (other)
        return;

    group->registered_users.push_back(remote_user);
    registry.groups[{id, remote_user}] = group;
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
