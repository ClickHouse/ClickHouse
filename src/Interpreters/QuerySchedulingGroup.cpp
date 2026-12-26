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

struct Registry
{
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<
        QuerySchedulingGroup::DistributedQueryID, std::weak_ptr<QuerySchedulingGroup>, DistributedQueryIDHash> groups TSA_GUARDED_BY(mutex);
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
    if (!registered_id)
        return;

    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    /// Another group may have taken the place of this one after its last reference was dropped.
    if (auto it = registry.groups.find(*registered_id); it != registry.groups.end() && it->second.expired())
        registry.groups.erase(it);
}

QuerySchedulingGroupPtr QuerySchedulingGroup::registerGroup(const DistributedQueryID & id, const QuerySchedulingGroupPtr & group)
{
    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    if (auto it = registry.groups.find(id); it != registry.groups.end())
    {
        if (auto other = it->second.lock())
            return other;
    }
    group->registered_id = id;
    registry.groups[id] = group;
    return group;
}

QuerySchedulingGroupPtr QuerySchedulingGroup::find(const DistributedQueryID & id)
{
    auto & registry = getRegistry();
    std::lock_guard lock{registry.mutex};
    auto it = registry.groups.find(id);
    return it == registry.groups.end() ? nullptr : it->second.lock();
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
