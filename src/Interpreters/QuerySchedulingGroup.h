#pragma once

#include <Common/Scheduler/IResourceManager.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <chrono>
#include <memory>
#include <mutex>
#include <vector>


namespace DB
{

class QuerySlot;
class QuerySchedulingGroup;
using QuerySchedulingGroupPtr = std::shared_ptr<QuerySchedulingGroup>;

/// The scheduling identity of one query on a server, shared by its query context, the copies of it and the parts
/// of the query that run in this process. They share one classifier, so the schedulers see one flow with one
/// weight, priority and attained service, and one query slot.
class QuerySchedulingGroup : private boost::noncopyable
{
public:
    /// Identifies a distributed query on every server that runs a part of it. The query id alone is unique only on
    /// the server that runs the initial query.
    struct DistributedQueryID
    {
        String initial_query_id;
        Int64 initial_query_start_time_microseconds = 0;

        bool operator==(const DistributedQueryID &) const = default;
    };

    explicit QuerySchedulingGroup(ClassifierPtr classifier_) : classifier(std::move(classifier_)) {}
    ~QuerySchedulingGroup();

    /// Lets the secondary queries of the distributed query `id` that arrive as `user` find `group`, without keeping
    /// it alive. Returns the group that is registered for them: another one if it is already there.
    /// `is_initial_query` tells that `group` belongs to the initial query, so this server made `id` itself.
    static QuerySchedulingGroupPtr registerGroup(
        const DistributedQueryID & id, const String & user, const QuerySchedulingGroupPtr & group, bool is_initial_query);

    /// Returns the group of the distributed query `id` for a secondary query that arrived as `user`, or `nullptr`.
    /// A client chooses the `id` that it sends, so `user` has to be the authenticated one: it keeps the queries of
    /// other users out of the group.
    static QuerySchedulingGroupPtr find(const DistributedQueryID & id, const String & user);

    /// The initial query `id` of `user` sends a secondary query as `remote_user`. If it arrives at this server, it
    /// joins the group too. Does nothing for the group of a secondary query: a client could have made up its `id`,
    /// and would open a group for the queries of another user.
    static void addRemoteUser(const DistributedQueryID & id, const String & user, const String & remote_user);

    [[nodiscard]] const ClassifierPtr & getClassifier() const { return classifier; }

    /// Returns the query slot of the group. Waits for admission until `admission_deadline` if no part holds the slot.
    /// The slot is released when the last part drops it. Returns `nullptr` if `resource_name` has no query slots.
    std::shared_ptr<QuerySlot> acquireQuerySlot(
        const String & resource_name, std::chrono::steady_clock::time_point admission_deadline, const String & query_id);

private:
    const ClassifierPtr classifier;

    /// Where the registry has this group. Guarded by the mutex of the registry.
    DistributedQueryID registered_id;
    std::vector<String> registered_users; /// The user of the query, then the remote users
    bool is_initial_query = false;

    std::timed_mutex admission_mutex;
    std::weak_ptr<QuerySlot> query_slot; /// Guarded by `admission_mutex`
};

}
