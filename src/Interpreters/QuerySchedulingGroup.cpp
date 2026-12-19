#include <Interpreters/QuerySchedulingGroup.h>

#include <Interpreters/Context.h>
#include <Interpreters/QuerySlot.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Core/UUID.h>
#include <base/defines.h>

#include <algorithm>
#include <unordered_map>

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

QuerySchedulingGroup::QuerySchedulingGroup(ClassifierPtr classifier_, const UUID & id_)
    : id(id_)
    , classifier(std::move(classifier_))
{
}

std::shared_ptr<QuerySlot> QuerySchedulingGroup::acquireQuerySlot(
    ResourceLink link, std::chrono::steady_clock::time_point admission_deadline, const String & query_id)
{
    // Admit one member at a time, so the group never holds two slots.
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

namespace
{

/// Groups of the queries whose tasks run on this server, by group id.
struct Registry
{
    std::mutex mutex;
    std::unordered_map<UUID, std::weak_ptr<QuerySchedulingGroup>> groups TSA_GUARDED_BY(mutex);

    QuerySchedulingGroupPtr find(const UUID & id) TSA_REQUIRES(mutex)
    {
        auto it = groups.find(id);
        return it == groups.end() ? nullptr : it->second.lock();
    }

    void add(const QuerySchedulingGroupPtr & group) TSA_REQUIRES(mutex)
    {
        // Drop the entries of finished queries.
        std::erase_if(groups, [](const auto & entry) { return entry.second.expired(); });
        groups[group->getId()] = group;
    }
};

Registry & registry()
{
    static Registry instance;
    return instance;
}

}

void QuerySchedulingGroup::registerGroup(const QuerySchedulingGroupPtr & group)
{
    auto & groups = registry();
    std::lock_guard lock{groups.mutex};
    groups.add(group);
}

QuerySchedulingGroupPtr QuerySchedulingGroup::getOrCreate(const UUID & id, const String & workload, const ClassifierSettings & settings)
{
    auto & groups = registry();
    {
        std::lock_guard lock{groups.mutex};
        if (auto group = groups.find(id))
            return group;
    }

    // Acquiring a classifier waits for the scheduler threads: do it without the lock.
    auto created = std::make_shared<QuerySchedulingGroup>(
        Context::getGlobalContextInstance()->getResourceManager()->acquire(workload, settings), id);

    std::lock_guard lock{groups.mutex};
    // Another task of the query may have created the group meanwhile.
    if (auto group = groups.find(id))
        return group;
    groups.add(created);
    return created;
}

}
