#pragma once

#include <Common/Scheduler/IResourceManager.h>

#include <base/noncopyable.h>

#include <memory>


namespace DB
{

/// The scheduling identity of one query, shared by its query context, the copies of it and the tasks of its
/// distributed plans that run in this process. They share one classifier, so the schedulers see one flow with
/// one weight, priority and attained service.
class QuerySchedulingGroup : private noncopyable
{
public:
    explicit QuerySchedulingGroup(ClassifierPtr classifier_) : classifier(std::move(classifier_)) {}

    [[nodiscard]] const ClassifierPtr & getClassifier() const { return classifier; }

private:
    const ClassifierPtr classifier;
};

using QuerySchedulingGroupPtr = std::shared_ptr<QuerySchedulingGroup>;

}
