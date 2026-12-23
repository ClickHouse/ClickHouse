#pragma once

#include <StdMutex.h>

#include <silk/fibers/future.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>

_LIBCPP_BEGIN_NAMESPACE_STD

struct __clickhouse_condvar_waiter
{
    /// For Silk-aware waiting.
    silk::FiberFuture future;

    /// For futex waiting.
    /// Needs acquire-release:
    /// 1. Notifier thread reads from the waiter object and sets notified = 1.
    /// 2. Waiter thread reads notified == 1 and destroys the object.
    /// 3. Reading from the object must happen-before destroying it.
    uint32_t notified = 0;

    /// Indicates whether to wait using futex or via silk.
    bool silk_aware_wait = false;

    /// The WaiterList (intrusive list) pointers.
    __clickhouse_condvar_waiter * prev = nullptr;
    __clickhouse_condvar_waiter * next = nullptr;

    /// In ConditionVariable::wait, when the wait times out, another thread may concurrently call notify_all and destroy the storage.
    /// To avoid UAF on the storage:
    /// (a) We keep the storage alive while the waiter list is non-empty.
    /// (b) Removing a waiter list node requires claiming the node first (an exchange on the node itself, which does not touch the storage).
    bool claimed = false;
};

_LIBCPP_END_NAMESPACE_STD

namespace ExternalThreading
{

using Waiter = std::__clickhouse_condvar_waiter;

inline bool tryClaim(Waiter & waiter)
{
    return !std::atomic_ref(waiter.claimed).exchange(true, std::memory_order_relaxed);
}

class WaiterList
{
public:
    explicit WaiterList(std::__libcpp_condvar_t & storage_)
        : storage(storage_)
    {
    }

    void push(Waiter & waiter)
    {
        SpinLock lock(storage);
        waiter.prev = storage.__tail;
        if (storage.__tail)
            storage.__tail->next = &waiter;
        else
            setHead(&waiter);
        storage.__tail = &waiter;
    }

    void remove(Waiter & waiter)
    {
        SpinLock lock(storage);
        unlink(waiter);
    }

    Waiter * popFront()
    {
        if (empty())
            return nullptr;
        SpinLock lock(storage);
        for (Waiter * waiter = getHead(); waiter; waiter = waiter->next)
        {
            if (tryClaim(*waiter))
            {
                unlink(*waiter);
                return waiter;
            }
        }
        return nullptr;
    }

    Waiter * popAll()
    {
        if (empty())
            return nullptr;
        SpinLock lock(storage);
        Waiter * popped = nullptr;
        for (Waiter * waiter = getHead(); waiter;)
        {
            Waiter * next = waiter->next;
            if (tryClaim(*waiter))
            {
                unlink(*waiter);
                waiter->next = popped;
                popped = waiter;
            }
            waiter = next;
        }
        return popped;
    }

    void waitUntilEmpty()
    {
        while (true)
        {
            {
                SpinLock lock(storage);
                if (empty())
                    return;
            }
            if (!silk::spinWait([&] { return empty(); }))
                silk::schedYield();
        }
    }

private:
    class SpinLock
    {
    public:
        explicit SpinLock(std::__libcpp_condvar_t & storage_)
            : storage(storage_)
        {
            std::atomic_ref lock(storage.__lock);
            while (lock.exchange(1, std::memory_order_acquire))
                if (!silk::spinWait([&] { return !lock.load(std::memory_order_relaxed); }))
                    silk::schedYield();
        }

        ~SpinLock() { std::atomic_ref(storage.__lock).store(0, std::memory_order_release); }

    private:
        std::__libcpp_condvar_t & storage;
    };

    [[nodiscard]] Waiter * getHead() const { return std::atomic_ref(storage.__head).load(std::memory_order_relaxed); }

    [[nodiscard]] bool empty() const { return !getHead(); }

    void setHead(Waiter * waiter) { std::atomic_ref(storage.__head).store(waiter, std::memory_order_relaxed); }

    void unlink(Waiter & claimed_waiter)
    {
        if (claimed_waiter.prev)
            claimed_waiter.prev->next = claimed_waiter.next;
        else
            setHead(claimed_waiter.next);
        if (claimed_waiter.next)
            claimed_waiter.next->prev = claimed_waiter.prev;
        else
            storage.__tail = claimed_waiter.prev;
    }

    std::__libcpp_condvar_t & storage;
};

class ConditionVariable
{
public:
    explicit ConditionVariable(std::__libcpp_condvar_t & storage_)
        : storage(storage_)
    {
    }

    int wait(Mutex mutex, uint64_t deadline)
    {
        Waiter waiter;
        waiter.silk_aware_wait = needSilkAwareWait();
        WaiterList(storage).push(waiter);
        mutex.unlock();
        int result = waitForNotify(waiter, deadline);
        if (result == ETIMEDOUT)
        {
            if (tryClaim(waiter))
                WaiterList(storage).remove(waiter);
            else
            {
                /// The notifier thread has already removed us from the wait list and is about to call notify(waiter).
                /// Wait for it before the waiter object is destroyed.
                waitForNotify(waiter, UINT64_MAX);
                result = 0;
            }
        }
        mutex.lock();
        return result; /// NOLINT(clang-analyzer-core.StackAddressEscape)
    }

    void notifyOne()
    {
        if (Waiter * waiter = WaiterList(storage).popFront())
            notify(*waiter);
    }

    void notifyAll()
    {
        Waiter * waiter = WaiterList(storage).popAll();
        while (waiter)
        {
            Waiter * next = waiter->next;
            notify(*waiter);
            waiter = next;
        }
    }

private:
    static int waitForNotify(Waiter & waiter, uint64_t deadline)
    {
        if (waiter.silk_aware_wait)
        {
            if (deadline == UINT64_MAX)
                return waiter.future.wait();

            /// Wait until the deadline according to CLOCK_MONOTONIC: Silk sleep counts TSC cycles and may end slightly earlier.
            int result = 0;
            do
            {
                result = silk::FiberFuture::waitWithTimeout(&waiter.future, std::min(nanosecondsUntil(deadline), MAX_FIBER_TIMEOUT));
            } while (result == ETIMEDOUT && silk::getTimeNanoseconds() < deadline);
            return result;
        }

        silk::spinWait([&] { return std::atomic_ref(waiter.notified).load(std::memory_order_acquire) != 0; });
        while (!std::atomic_ref(waiter.notified).load(std::memory_order_acquire))
            if (futexWait(waiter.notified, /*expected=*/0, deadline) == ETIMEDOUT)
                return ETIMEDOUT;
        return 0;
    }

    static void notify(Waiter & waiter)
    {
        if (waiter.silk_aware_wait)
        {
            waiter.future.set(/*err=*/0);
            return;
        }
        uint32_t * notified = &waiter.notified;
        std::atomic_ref(*notified).store(1, std::memory_order_release);
        futexWake(notified, 1);
    }

    std::__libcpp_condvar_t & storage;
};

}
