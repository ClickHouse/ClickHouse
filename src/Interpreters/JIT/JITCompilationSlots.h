#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>


namespace DB
{

/** How many JIT compilations run at the same time in the server: the server setting `max_concurrent_jit_compilations`,
  * 0 for no limit. All `CHJIT` instances share it. A compilation that finds every slot taken waits for one, and calls
  * `check_cancelled` while it waits, so that `KILL QUERY` and `max_execution_time` stop the wait.
  */
class JITCompilationSlots
{
public:
    static JITCompilationSlots & instance();

    /// Takes effect for the compilations that start after it; running ones keep their slots.
    void setMaxConcurrent(size_t max_concurrent_);

    /// Holds one slot, and gives it back when destroyed.
    class [[nodiscard]] Slot
    {
    public:
        Slot(Slot && other) noexcept;
        ~Slot();

        Slot(const Slot &) = delete;
        Slot & operator=(const Slot &) = delete;
        Slot & operator=(Slot &&) = delete;

    private:
        friend class JITCompilationSlots;
        explicit Slot(JITCompilationSlots * slots_) : slots(slots_) {}

        JITCompilationSlots * slots;
    };

    /// Waits until a slot is free. `check_cancelled` is called before each wait of at most `check_period`, outside the lock;
    /// it gives up the wait by throwing. The time spent waiting goes to the profile event `CompileWaitMicroseconds`.
    Slot acquire(const std::function<void()> & check_cancelled, std::chrono::milliseconds check_period = std::chrono::milliseconds(100));

    /// `acquire`, given up on `KILL QUERY` of the query of the thread, and when its `max_execution_time` is exceeded with
    /// `timeout_overflow_mode = 'throw'`.
    Slot acquireForCurrentQuery();

    size_t getMaxConcurrent() const;
    size_t getRunning() const;

private:
    void release() noexcept;

    bool hasFreeSlot() const { return max_concurrent == 0 || running < max_concurrent; }

    mutable std::mutex mutex;
    std::condition_variable slot_released;
    /// Guarded by `mutex`. Not annotated: `acquire` waits with a `std::unique_lock`, which the thread-safety analysis does not follow.
    size_t max_concurrent = 0;
    size_t running = 0;
};

}
