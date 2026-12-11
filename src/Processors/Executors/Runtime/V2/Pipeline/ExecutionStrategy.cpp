#include <Processors/Executors/Runtime/V2/Pipeline/ExecutionStrategy.h>

#include <algorithm>

namespace DB
{

namespace Runtime::V2
{

void ExecutionStrategy::remember(ExecutingProcessor & processor)
{
    auto position = std::ranges::find(recent, &processor);
    if (position == recent.end())
        position = recent.end() - 1;

    std::rotate(recent.begin(), position, position + 1);
    recent.front() = &processor;
}

bool ExecutionStrategy::isWarm(const ExecutingProcessor & processor) const
{
    return std::ranges::contains(recent, &processor);
}

void ExecutionStrategy::startRun(ExecutingProcessor & picked_)
{
    picked = &picked_;
    picked_is_source = picked->processor->getInputs().empty();
    picked_is_runnable = false;
    upstream.clear();
    downstream.clear();
    warm.clear();

    if (!picked_is_source)
        remember(*picked);
}

void ExecutionStrategy::addRunnable(ExecutingProcessor & processor, Origin origin)
{
    if (&processor == picked)
        picked_is_runnable = true;
    else if (isWarm(processor))
        warm.push_back(&processor);
    else if (origin == Origin::Upstream)
        upstream.push_back(&processor);
    else
        downstream.push_back(&processor);
}

void ExecutionStrategy::chooseRunOrder(VectorWithMemoryTracking<ExecutingProcessor *> & runnable)
{
    runnable.assign(upstream.begin(), upstream.end());
    if (picked_is_runnable && picked_is_source)
        runnable.push_back(picked);

    runnable.insert(runnable.end(), downstream.begin(), downstream.end());
    runnable.insert(runnable.end(), warm.begin(), warm.end());
    if (picked_is_runnable && !picked_is_source)
        runnable.push_back(picked);
}

}

}
