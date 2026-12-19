#pragma once

#include <Common/Scheduler/IResourceManager.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Core/UUID.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <chrono>
#include <memory>
#include <mutex>


namespace DB
{

class QuerySlot;
class QuerySchedulingGroup;
using QuerySchedulingGroupPtr = std::shared_ptr<QuerySchedulingGroup>;

/// The scheduling identity of one query on a server, shared by its query context, the copies of it and the
/// tasks of its distributed plans. They share one classifier (one weight, priority and attained service) and
/// one query slot. Tasks that come from another server find the group by its id.
class QuerySchedulingGroup : private boost::noncopyable
{
public:
    explicit QuerySchedulingGroup(ClassifierPtr classifier_, const UUID & id_ = UUIDHelpers::generateV4());

    /// Lets the tasks that come through the stateless-worker endpoint find `group` by its id, without keeping it alive.
    static void registerGroup(const QuerySchedulingGroupPtr & group);

    /// Returns the registered group with id `id`, or creates and registers one under `workload` and `settings`.
    static QuerySchedulingGroupPtr getOrCreate(const UUID & id, const String & workload, const ClassifierSettings & settings);

    /// Sent to the stateless workers that run tasks of the query.
    const UUID & getId() const { return id; }


    [[nodiscard]] const ClassifierPtr & getClassifier() const { return classifier; }

    /// Returns the query slot of the group, acquiring one through `link` if no member holds it.
    std::shared_ptr<QuerySlot> acquireQuerySlot(
        ResourceLink link, std::chrono::steady_clock::time_point admission_deadline, const String & query_id);

private:
    const UUID id;
    const ClassifierPtr classifier;

    std::timed_mutex admission_mutex;
    std::weak_ptr<QuerySlot> query_slot; /// Guarded by `admission_mutex`
};

}
