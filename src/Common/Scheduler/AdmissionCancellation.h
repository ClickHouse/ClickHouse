#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <mutex>

#include <base/defines.h>
#include <base/scope_guard.h>
#include <Common/Exception.h>
#include <boost/core/noncopyable.hpp>


namespace DB
{

/// Lets a query's workload admission wait (`QuerySlot`, `MemoryReservation`) be stopped before it is admitted:
/// by `KILL QUERY` or server shutdown from another thread (`cancel`), or by a check of the client connection that the
/// waiting thread runs periodically (`setPeriodicCheck`). A query owns one object and passes it to every allocation it
/// waits for. A stopped wait cancels its pending allocation the same way as on timeout and throws the reason.
///
/// `cancel` sets the flag and then notifies under the waiter's mutex, so a wait that has checked the flag cannot
/// miss the notification. Lock order: `AdmissionCancellation::mutex` -> the waiter's mutex.
class AdmissionCancellation : private boost::noncopyable
{
public:
    enum class WaitResult : uint8_t
    {
        Done,
        TimedOut,
        Cancelled,
    };

    /// Stops the current and every later wait. The first `reason` is kept.
    void cancel(std::exception_ptr reason)
    {
        std::lock_guard lock(mutex);
        if (!cancel_reason)
            cancel_reason = std::move(reason);
        cancelled.store(true, std::memory_order_release);
        if (waiter_mutex)
        {
            std::lock_guard waiter_lock(*waiter_mutex);
            waiter_cv->notify_all();
        }
    }

    bool isCancelled() const { return cancelled.load(std::memory_order_acquire); }

    /// For the periodic check: the wait is cancelled or its deadline has passed, so the check must not block any longer.
    bool isStopped() const { return isCancelled() || std::chrono::steady_clock::now() >= wait_deadline; }

    /// Throws the reason if cancelled.
    void throwIfCancelled() const
    {
        if (!isCancelled())
            return;
        std::exception_ptr reason;
        {
            std::lock_guard lock(mutex);
            reason = cancel_reason;
        }
        /// A private copy: `catch (Exception &)` handlers up the stack decorate what they catch.
        std::rethrow_exception(copyMutableException(reason));
    }

    /// `check` is run by the waiting thread every `period`, without any lock held. An exception it throws cancels
    /// the wait with that exception as the reason. Must be set before the first wait. `period_` must be positive.
    void setPeriodicCheck(std::function<void()> check_, std::chrono::microseconds period_)
    {
        check = std::move(check_);
        period = period_;
    }

    /// Waits on `cv` until `done` returns true, `deadline` passes or `cancellation` (may be null) is cancelled.
    /// `done` is evaluated with `mutex` locked. Must be called without holding `mutex`, and returns with it unlocked.
    template <typename Predicate>
    static WaitResult wait(
        AdmissionCancellation * cancellation,
        std::mutex & mutex_,
        std::condition_variable & cv,
        std::chrono::steady_clock::time_point deadline,
        Predicate && done)
    {
        if (!cancellation)
        {
            std::unique_lock lock(mutex_);
            /// An infinite deadline (`time_point::max()`) never fires, so this is an untimed wait.
            return cv.wait_until(lock, deadline, done) ? WaitResult::Done : WaitResult::TimedOut;
        }
        return cancellation->waitImpl(mutex_, cv, deadline, done);
    }

private:
    template <typename Predicate>
    WaitResult waitImpl(std::mutex & mutex_, std::condition_variable & cv, std::chrono::steady_clock::time_point deadline, Predicate & done)
    {
        attach(mutex_, cv);
        SCOPE_EXIT(detach());
        wait_deadline = deadline;

        auto next_check = std::chrono::steady_clock::now() + period;
        std::unique_lock lock(mutex_);
        while (!cv.wait_until(lock, check ? std::min(deadline, next_check) : deadline, [&] { return done() || isCancelled(); }))
        {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
                return WaitResult::TimedOut;

            next_check = now + period;
            lock.unlock();
            try
            {
                check();
            }
            catch (...)
            {
                /// Cancelled in any case: an allocation admitted at this moment must not be used after a failed check.
                cancel(std::current_exception());
                if (std::chrono::steady_clock::now() >= deadline)
                    return WaitResult::TimedOut;
            }
            lock.lock();
        }
        return done() ? WaitResult::Done : WaitResult::Cancelled;
    }

    void attach(std::mutex & mutex_, std::condition_variable & cv)
    {
        std::lock_guard lock(mutex);
        chassert(!waiter_mutex);
        waiter_mutex = &mutex_;
        waiter_cv = &cv;
    }

    void detach()
    {
        std::lock_guard lock(mutex);
        waiter_mutex = nullptr;
        waiter_cv = nullptr;
    }

    mutable std::mutex mutex;
    std::atomic<bool> cancelled = false;
    std::exception_ptr cancel_reason TSA_GUARDED_BY(mutex);
    std::mutex * waiter_mutex TSA_GUARDED_BY(mutex) = nullptr;
    std::condition_variable * waiter_cv TSA_GUARDED_BY(mutex) = nullptr;

    /// Used only by the waiting thread.
    std::function<void()> check;
    std::chrono::microseconds period{0};
    std::chrono::steady_clock::time_point wait_deadline = std::chrono::steady_clock::time_point::max();
};

}
