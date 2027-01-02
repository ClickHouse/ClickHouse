#include <Processors/Executors/Runtime/V2/Engine/TaskSources/GlobalTasks.h>

#include <algorithm>
#include <mutex>

namespace DB
{

namespace Runtime::V2
{

GlobalTasks::GlobalTasks(size_t capacity)
{
    entries.reserve(capacity);
    Wyrd::setName(mutex, "global_tasks.mutex");
    Wyrd::setName(count, "global_tasks.count");
}

void GlobalTasks::pushMany(std::span<ExecutingProcessor * const> tasks)
{
    if (tasks.empty())
        return;

    std::lock_guard lock(mutex);
    entries.insert(entries.end(), tasks.begin(), tasks.end());
    count.store(entries.size());
}

size_t GlobalTasks::popMany(std::span<ExecutingProcessor *> out, size_t sharers)
{
    if (count.load() == 0)
        return 0;

    std::lock_guard lock(mutex);
    const size_t taken = std::min({out.size(), entries.size(), entries.size() / sharers + 1});
    std::copy_n(entries.begin(), taken, out.begin());
    entries.erase(entries.begin(), entries.begin() + taken);
    count.store(entries.size());
    return taken;
}

size_t GlobalTasks::size() const
{
    return count.load();
}

}

}
