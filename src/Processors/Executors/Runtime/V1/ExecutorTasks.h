#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Common/QueueWithMemoryTracking.h>
#include <Processors/Executors/Runtime/V1/ExecutingGraph.h>
#include <Processors/Executors/Runtime/V1/ExecutionThreadContext.h>
#include <Processors/Executors/Runtime/V1/PollingQueue.h>
#include <Processors/Executors/Runtime/V1/ThreadsQueue.h>
#include <Processors/Executors/Runtime/V1/TasksQueue.h>
#include <Common/CacheLine.h>
#include <Common/ISlotControl.h>
#include <Common/Logger.h>
#include <Common/Scheduler/MemoryReservation.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <queue>
#include <vector>


namespace DB
{

class StepProfiler;

namespace Runtime::V1
{

/// Manage tasks which are ready for execution. Used in PipelineExecutor.
class ExecutorTasks : public ISpillRequestListener
{
    /// If query is finished (or cancelled).
    std::atomic_bool finished = false;

    /// Contexts for every executing thread.
    VectorWithMemoryTracking<std::unique_ptr<ExecutionThreadContext>> executor_contexts;
    /// This mutex protects only executor_contexts vector. Needed to avoid race between init() and finish().
    std::mutex executor_contexts_mutex;

    /// Common mutex for all the following fields.
    std::mutex mutex;

    /// Queue with pointers to tasks. Each thread will concurrently read from it until finished flag is set.
    /// Stores the nodes of the processors that have to be executed. The status of the node is already set for that.
    TaskQueue<ExecutingGraph::Node> task_queue;

    /// Async tasks should be processed with higher priority, but also require task stealing logic.
    /// So we have a separate queue specifically for them.
    TaskQueue<ExecutingGraph::Node> fast_task_queue;
    std::atomic_bool has_fast_tasks = false; // Required only to enable local task optimization
    /// Whether `async_task_queue` has tasks. Written under `mutex`; read without it by `pushTasks`.
    std::atomic_bool has_async_tasks = false;
    std::atomic_bool spill_requested = false;

    /// Queue which stores tasks where processors returned Async status after prepare.
    /// If multiple threads are used, main thread will wait for async tasks.
    /// For single thread, will wait for async tasks only when task_queue is empty.
    PollingQueue async_task_queue;

    /// Maximum amount of threads. Constant after initialization, based on `max_threads` setting.
    size_t num_threads = 0;

    /// Maximum slot_id of currently active slots + 1. Can change during execution in range from 1 to `num_threads`.
    size_t use_threads = 0;

    /// Reference counters for thread CPU slots to handle race conditions between upscale/downscale.
    VectorWithMemoryTracking<size_t> slot_count;

    /// Total number of non-preempted slots.
    size_t total_slots = 0;

    /// The most waiting threads that `tryWakeUpOtherThreadsWithTasks` wakes at once.
    static constexpr size_t max_threads_woken_at_once = 64;

    /// A set of currently waiting threads.
    ThreadsQueue threads_queue;

    /// CPU slots for each thread.
    SlotAllocationPtr cpu_slots;

    /// Requested threads (for queued tasks or in place of downscaled ones) that wait for a CPU slot.
    /// Changed under `mutex`, read without it after every task, so it has its own cache line.
    alignas(CH_CACHE_LINE_SIZE) std::atomic<size_t> threads_to_spawn = 0;

    /// Threshold found by rolling dice.
    const static size_t TOO_MANY_IDLE_THRESHOLD = 4;

    /// Pipeline width not taken by started threads. Requires `mutex`.
    size_t widthLeft() const;
    /// Add to `threads_to_spawn`, up to `widthLeft`. Requires `mutex`.
    void addThreadsToSpawn(size_t threads);

    /// Current `setMax` target of the CPU slots. Only grows. Changed under `mutex`.
    std::atomic<size_t> desired_threads = 1;

    /// Orders `setMax` calls. Not `mutex`: the allocation takes its own locks, and it calls `resume` under them.
    std::mutex set_max_mutex;

    /// Raise the `setMax` target by `threads`, up to `num_threads`. Returns whether it changed. Requires `mutex`.
    bool growDesiredThreads(size_t threads);
    /// Pass the current target to `setMax`. Must not be called under `mutex`.
    void applyDesiredThreads(ISlotAllocation & slots);

public:
    void notifySpillRequested() override;
    bool takeSpillNotification()
    {
        return spill_requested.load(std::memory_order_relaxed) && spill_requested.exchange(false, std::memory_order_acq_rel);
    }

    using Queue = ExecutingGraph::Queue;

    void pushSpillTasks(Queue & queue, size_t thread_number);

    void finish();
    bool isFinished() const { return finished; }

    void logLogicalErrors(const LoggerPtr & log);

    void tryWakeUpAnyOtherThreadWithTasks(ExecutionThreadContext & self, std::unique_lock<std::mutex> & lock);
    /// Wakes up to `count` idle threads while tasks are pending, at most `max_threads_woken_at_once` of them. A pipeline
    /// that grows during the query pushes many tasks at once, which a chain of single wake-ups would hand to the idle
    /// threads one at a time; the threads woken here take the tasks at once, and wake more if any are left.
    void tryWakeUpOtherThreadsWithTasks(ExecutionThreadContext & self, size_t count, std::unique_lock<std::mutex> & lock);

    void tryWakeUpAnyOtherThreadWithTasksInQueue(ExecutionThreadContext & self, TaskQueue<ExecutingGraph::Node> & queue, std::unique_lock<std::mutex> & lock);

    /// It sets the task for specified thread `context`.
    /// If task was succeessfully found, one thread is woken up to process the remaining tasks.
    /// If there is no ready task yet, it blocks.
    /// If there are no more tasks, it finishes execution.
    /// Task priorities:
    ///   0. For num_threads == 1 we check async_task_queue directly
    ///   1. Async tasks from fast_task_queue for specified thread
    ///   2. Async tasks from fast_task_queue for other threads
    ///   3. Regular tasks from task_queue for specified thread
    ///   4. Regular tasks from task_queue for other threads
    void tryGetTask(ExecutionThreadContext & context);

    // Adds regular tasks from `queue` and async tasks from `async_queue` into queues for specified thread `context`.
    // Local task optimization: the first regular task could be placed directly into thread to be executed next.
    // For async tasks proessor->schedule() is called.
    // If non-local tasks were added, wake up one thread to process them.
    // Requests a thread for every new task that idle threads can't cover, within the pipeline width not taken
    // by started threads: adds them to `threads_to_spawn` and raises the `setMax` target of the CPU slots by as much.
    void pushTasks(Queue & queue, Queue & async_queue, ExecutionThreadContext & context);

    /// Set the initial `setMax` target: the pipeline width for the eager allocation,
    /// enough threads for the `initial_parallel` initial tasks for the lazy one.
    void initDesiredThreads(bool lazy_allocation, size_t initial_parallel);

    void init(size_t num_threads_, size_t use_threads_, const SlotAllocationPtr & cpu_slots_, bool profile_processors,
        bool trace_processors, ReadProgressCallback * callback, StepProfiler * step_profiler, QueryStatus * process_list_element);

    /// Push initial tasks. Returns the count of tasks pushed (regular + async) — used by
    /// `PipelineExecutor::initializeExecution` to size the slot-allocation ceiling via
    /// `cpu_slots->setMax(...)` so the initial parallelism is admitted to the scheduler
    /// without waiting for a later `pushTasks` round to expand it.
    size_t fill(Queue & queue, Queue & async_queue);

    /// Release CPU slots
    void freeCPU();

    /// Upscale to include slot_id. Updates use_threads to max(use_threads, slot_id + 1).
    /// The new thread is one of `threads_to_spawn`.
    /// Returns the number of additional threads the caller may try to spawn next (0 means
    /// "stop spawning": either pipeline width is saturated, and the rest of `threads_to_spawn` is dropped,
    /// or enough idle threads can absorb the work). Callers should still spawn one at a time and
    /// re-call upscale after each.
    size_t upscale(size_t slot_id);

    /// Downscale by removing slot_id from active slots. Updates use_threads to highest active slot + 1
    void downscale(size_t slot_id);

    /// Request `threads` more threads (e.g. for the initial tasks), clamped to the pipeline width.
    void requestThreads(size_t threads);

    /// Whether requested threads wait for a CPU slot. Lock-free, so it is checked after every task.
    bool hasThreadsToSpawn() const { return threads_to_spawn.load(std::memory_order_relaxed) > 0; }

    /// Temporarily release slot_id without downscale. Later either downscale() or resume() is called.
    void preempt(size_t slot_id);

    /// Resume execution of a previously preempted slot.
    void resume(size_t slot_id);

    void processAsyncTasks();

    ExecutionThreadContext & getThreadContext(size_t thread_num) { return *executor_contexts[thread_num]; }

    String dump();

    size_t getNumThreads() const { return num_threads; }
};

}

}
