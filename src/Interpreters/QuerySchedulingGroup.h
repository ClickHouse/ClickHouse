#pragma once

#include <Common/Scheduler/IResourceManager.h>

#include <boost/noncopyable.hpp>

#include <memory>


namespace DB
{

/// The scheduling identity of one query, shared by all parts of the query that run on this server: the
/// query itself, its subqueries, its `PARALLEL WITH` subqueries and the tasks of its distributed plans
/// that run in this process.
///
/// Members share one workload classifier and therefore one `ResourceSchedulingContext`: the
/// query-aware schedulers see the query as a single flow with one weight, one priority and one
/// attained service, no matter how many parts it is split into. Requests of one flow are served in
/// arrival order by every scheduler, so a member is never starved by its siblings.
///
/// A part of the query always joins the query's group, under the query's `workload` and scheduling
/// settings, so that the query is never split. If a part sets its own values of them, they are not used
/// for scheduling.
class QuerySchedulingGroup : private boost::noncopyable
{
public:
    explicit QuerySchedulingGroup(ClassifierPtr classifier_) : classifier(std::move(classifier_)) {}

    const ClassifierPtr & getClassifier() const { return classifier; }

private:
    const ClassifierPtr classifier;
};

using QuerySchedulingGroupPtr = std::shared_ptr<QuerySchedulingGroup>;

}
