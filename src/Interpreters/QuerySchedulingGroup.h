#pragma once

#include <Common/Scheduler/IResourceManager.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Core/UUID.h>
#include <base/defines.h>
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

/// The scheduling identity of one query on this server, shared by its query context, the copies of it and
/// the tasks of its distributed plans, in this process or on a stateless worker. They share one classifier,
/// so the schedulers see one flow with one weight, priority and attained service. They also share one query
/// slot (`CREATE RESOURCE ... (QUERY)`): the first task to need a slot acquires it and the others join it, so
/// a task of an admitted query never waits for admission behind other queries. The tasks of all distributed
/// plans of a query carry the id of the initiator's group, so they join one group per query on every server.
class QuerySchedulingGroup : private boost::noncopyable
{
public:
    QuerySchedulingGroup(String workload_, const ClassifierSettings & settings_, ClassifierPtr classifier_, const UUID & id_ = UUIDHelpers::generateV4());

    /// Lets the tasks of the query that come to this server through the stateless-worker endpoint find
    /// `group` by its id. Registering does not keep the group alive.
    static void registerGroup(const QuerySchedulingGroupPtr & group);

    /// Returns the registered group with id `id`. If there is none, creates one under `workload` and
    /// `settings` and registers it, so the tasks of one query get one group on this server.
    static QuerySchedulingGroupPtr getOrCreate(const UUID & id, const String & workload, const ClassifierSettings & settings);

    /// Unique id of the group, sent to the servers that run tasks of the query's distributed plans.
    const UUID & getId() const { return id; }

    /// The workload and scheduling settings of the query; sent with the id, so a server where the
    /// initiator does not run creates the group under them.
    const String & getWorkload() const { return workload; }
    const ClassifierSettings & getSettings() const { return settings; }

    [[nodiscard]] const ClassifierPtr & getClassifier() const { return classifier; }

    /// Returns the query slot of the group, acquiring one through `link` if no member holds it.
    /// Waits while another member is being admitted. The slot is released when the last member
    /// holding it releases it.
    std::shared_ptr<QuerySlot> acquireQuerySlot(
        ResourceLink link, std::chrono::steady_clock::time_point admission_deadline, const String & query_id);

private:
    const UUID id;
    const String workload;
    const ClassifierSettings settings;
    const ClassifierPtr classifier;

    std::timed_mutex admission_mutex;
    std::weak_ptr<QuerySlot> query_slot; /// Guarded by `admission_mutex`
};

}
