#pragma once

#include <Common/Scheduler/IResourceManager.h>

#include <boost/noncopyable.hpp>

#include <memory>


namespace DB
{

/// The scheduling identity of one query, shared by its parts in this process: subqueries, `PARALLEL WITH`
/// subqueries and in-process distributed tasks. They share one classifier, so the schedulers see one flow with
/// one weight, priority and attained service, served in arrival order. A part's own scheduling settings are not used.
class QuerySchedulingGroup : private boost::noncopyable
{
public:
    explicit QuerySchedulingGroup(ClassifierPtr classifier_) : classifier(std::move(classifier_)) {}

    [[nodiscard]] const ClassifierPtr & getClassifier() const { return classifier; }

private:
    const ClassifierPtr classifier;
};

using QuerySchedulingGroupPtr = std::shared_ptr<QuerySchedulingGroup>;

}
