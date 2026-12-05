#include <Storages/MemoryTableStreaming.h>

namespace DB
{

void MemoryTableWakeup::notify()
{
    std::lock_guard lock(mutex);
    if (signaled)
        return;
    signaled = true;
#if defined(OS_LINUX) || defined(OS_DARWIN)
    event.write();
#endif
}

void MemoryTableWakeup::reset()
{
    std::lock_guard lock(mutex);
    if (!signaled)
        return;
#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Resets the counter of the eventfd. It was written, so it does not block.
    event.read();
#endif
    signaled = false;
}

MemoryTableWakeupPtr MemoryTableSubscribers::subscribe()
{
    auto wakeup = std::make_shared<MemoryTableWakeup>();
    std::lock_guard lock(mutex);
    /// The subscriptions of the finished queries are removed here as well as in `notify`, so that they do not
    /// accumulate in a table that is read (e.g. by an incremental refresh) but not written.
    std::erase_if(wakeups, [](const auto & weak) { return weak.expired(); });
    wakeups.push_back(wakeup);
    return wakeup;
}

void MemoryTableSubscribers::notify()
{
    /// The mutex is always taken, without a fast path on the number of subscribers: a source subscribes and then looks
    /// at the data, and a writer changes the data and then notifies, so if the writer did not see the subscription,
    /// its change happened before the subscription (they are ordered by the mutex) and the source sees it.
    /// A relaxed (or even acquire/release) counter checked without the mutex could miss a live subscriber.
    std::lock_guard lock(mutex);
    for (auto it = wakeups.begin(); it != wakeups.end();)
    {
        if (auto wakeup = it->lock())
        {
            wakeup->notify();
            ++it;
        }
        else
            it = wakeups.erase(it);
    }
}

}
