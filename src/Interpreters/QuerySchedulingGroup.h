#pragma once

#include <Common/Scheduler/IResourceManager.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Core/UUID.h>
#include <base/defines.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>


namespace DB
{

class QuerySlot;

/// The scheduling identity of one query on this server, shared by its query context, the copies of it and
/// the tasks of its distributed plans, in this process or on a stateless worker. They share one classifier,
/// so the schedulers see one flow with one weight, priority and attained service. They also share one query
/// slot (`CREATE RESOURCE ... (QUERY)`): the first task to need a slot acquires it and the others join it, so
/// a task of an admitted query never waits for admission behind other queries. The tasks of all distributed
/// plans of a query carry the id of the initiator's group, so they join one group per query on every server.
class QuerySchedulingGroup : private boost::noncopyable
{
public:
    QuerySchedulingGroup(String workload_, const ClassifierSettings & settings_, ClassifierPtr classifier_);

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

using QuerySchedulingGroupPtr = std::shared_ptr<QuerySchedulingGroup>;

/// Groups of the queries whose distributed plans run on this server, by the id of the initiator's
/// group. The initiator registers the group of its query, and the tasks of the query that run on
/// this server join it here (the first task registers its own group if the initiator runs elsewhere).
/// An entry does not keep a group alive: on a server where the initiator does not run, the group lives
/// while a task of the query runs, and tasks that come after all of them finished get a new group.
class DistributedQuerySchedulingGroups : private boost::noncopyable
{
public:
    static DistributedQuerySchedulingGroups & instance();

    /// Registers `group` under `group_id`, replacing a previous group with that id.
    void add(const String & group_id, const QuerySchedulingGroupPtr & group);

    /// Returns the group of a part of the query whose group has id `group_id`. `make_group` gets the
    /// live group registered under `group_id` (or `nullptr`) and returns the group of the part. If no
    /// live group is registered, the returned group is registered, so concurrent parts of one query
    /// get one group. A registered group is never replaced.
    /// `make_group` is called under the lock of the registry.
    QuerySchedulingGroupPtr join(const String & group_id, const std::function<QuerySchedulingGroupPtr(const QuerySchedulingGroupPtr &)> & make_group);

private:
    void addLocked(const String & group_id, const QuerySchedulingGroupPtr & group) TSA_REQUIRES(mutex);

    std::mutex mutex;
    std::unordered_map<String, std::weak_ptr<QuerySchedulingGroup>> groups TSA_GUARDED_BY(mutex);
};

}
