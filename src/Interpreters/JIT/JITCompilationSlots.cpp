#include <Interpreters/JIT/JITCompilationSlots.h>

#include <base/scope_guard.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>


namespace ProfileEvents
{
    extern const Event CompileWaitMicroseconds;
}

namespace DB
{

JITCompilationSlots & JITCompilationSlots::instance()
{
    static JITCompilationSlots slots;
    return slots;
}

void JITCompilationSlots::setMaxConcurrent(size_t max_concurrent_)
{
    {
        std::lock_guard lock(mutex);
        max_concurrent = max_concurrent_;
    }
    /// A higher limit, or none, frees slots for the compilations that wait.
    slot_released.notify_all();
}

JITCompilationSlots::Slot JITCompilationSlots::acquire(const std::function<void()> & check_cancelled, std::chrono::milliseconds check_period)
{
    std::unique_lock lock(mutex);
    if (!hasFreeSlot())
    {
        Stopwatch watch;
        SCOPE_EXIT(ProfileEvents::increment(ProfileEvents::CompileWaitMicroseconds, watch.elapsedMicroseconds()));

        do
        {
            /// Outside the lock: it can throw, log and allocate.
            lock.unlock();
            check_cancelled();
            lock.lock();

            /// A slot freed and taken by another compilation before this one wakes up leaves this one waiting until the
            /// timeout, so it checks for cancellation at least once per `check_period`.
            slot_released.wait_for(lock, check_period, [this] { return hasFreeSlot(); });
        } while (!hasFreeSlot());
    }

    ++running;
    return Slot(this);
}

JITCompilationSlots::Slot JITCompilationSlots::acquireForCurrentQuery()
{
    return acquire([]
    {
        auto query_context = CurrentThread::tryGetQueryContext();
        if (!query_context)
            return;
        /// Throws when the query is killed, or when its time is over and `timeout_overflow_mode` is `throw`.
        if (auto process_list_element = query_context->getProcessListElementSafe())
            process_list_element->checkTimeLimit();
    });
}

size_t JITCompilationSlots::getMaxConcurrent() const
{
    std::lock_guard lock(mutex);
    return max_concurrent;
}

size_t JITCompilationSlots::getRunning() const
{
    std::lock_guard lock(mutex);
    return running;
}

void JITCompilationSlots::release() noexcept
{
    {
        std::lock_guard lock(mutex);
        --running;
    }
    slot_released.notify_one();
}

JITCompilationSlots::Slot::Slot(Slot && other) noexcept
    : slots(other.slots)
{
    other.slots = nullptr;
}

JITCompilationSlots::Slot::~Slot()
{
    if (slots)
        slots->release();
}

}
