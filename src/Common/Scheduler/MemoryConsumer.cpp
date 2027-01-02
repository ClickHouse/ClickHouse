#include <Common/Scheduler/MemoryConsumer.h>

namespace DB
{

MemoryConsumer::MemoryConsumer(Group & group_) : group(group_)
{
    std::lock_guard lock(group.mutex);
    group.consumers.push_back(*this);
}

MemoryConsumer::~MemoryConsumer()
{
    std::lock_guard lock(group.mutex);
    group.consumers.erase(group.consumers.iterator_to(*this));
}

MemoryConsumer::Group & MemoryConsumer::system()
{
    static Group system_consumers;
    return system_consumers;
}

Int64 MemoryConsumer::Group::getUsage() const
{
    std::lock_guard lock(mutex);
    Int64 total = 0;
    for (const auto & consumer : consumers)
        total += consumer.usage.load(std::memory_order_relaxed);
    return total;
}

}
