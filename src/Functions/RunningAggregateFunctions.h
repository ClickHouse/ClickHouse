#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/ListWithMemoryTracking.h>

#include <mutex>


namespace DB
{

/// The aggregate functions that a function calls at this moment, for `IFunction::cancelExecution`.
/// Take the function object from the column of states. The column can hold another object than
/// the argument type: an identity `CAST` changes only the type.
class RunningAggregateFunctions
{
public:
    class Scope
    {
    public:
        Scope(RunningAggregateFunctions & running_, AggregateFunctionPtr function)
            : running(running_)
        {
            std::lock_guard lock(running.mutex);
            position = running.functions.insert(running.functions.end(), std::move(function));
        }

        ~Scope()
        {
            std::lock_guard lock(running.mutex);
            running.functions.erase(position);
        }

    private:
        RunningAggregateFunctions & running;
        ListWithMemoryTracking<AggregateFunctionPtr>::iterator position;
    };

    void cancel()
    {
        std::lock_guard lock(mutex);
        for (const auto & function : functions)
            function->cancelExecution();
    }

private:
    std::mutex mutex;
    ListWithMemoryTracking<AggregateFunctionPtr> functions;
};

}
