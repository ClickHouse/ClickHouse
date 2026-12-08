#include <Common/Silk/FiberScheduler.h>

#if USE_SILK

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FiberLocal.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ThreadStatus.h>

#include <Poco/Message.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>
#include <silk/util/init.h>
#include <silk/util/logger.h>
#include <silk/util/perf.h>
#include <silk/util/platform.h>

#include <cerrno>
#include <functional>
#include <memory>
#include <utility>

namespace DB::ErrorCodes
{
    extern const int IO_URING_INIT_FAILED;
}

namespace Silk
{

namespace
{

/// We need to formally guarantee that any Silk-initialization-related writes to memory
/// happen-before any reads that follow a isFiberSchedulerInitialized call that returns true.
/// Therefore, release-acquire is required.
std::atomic<bool> fiber_scheduler_initialized = false;

constexpr uint8_t CLICKHOUSE_FIBER_CATEGORY = 1;

bool isClickHouseFiber() noexcept
{
    return silk::FiberScheduler::getCurrentFiberId().category == CLICKHOUSE_FIBER_CATEGORY;
}

struct FiberContext
{
    FiberLocalStorage::Holder fiber_local_storage;
    std::function<int()> task;

    static int main(FiberContext * self) noexcept
    {
        try
        {
            DB::ThreadStatus thread_status(DB::ThreadStatus::NoOSThreadTag{});
            return self->task();
        }
        catch (...)
        {
            DB::tryLogCurrentException(__PRETTY_FUNCTION__);
            return EIO;
        }
    }
};

void onFiberResume(silk::Fiber * fiber) noexcept
{
    if (!isClickHouseFiber())
        return;

    auto * context = static_cast<FiberContext *>(silk::FiberScheduler::getFiberParameters(fiber));
    FiberLocalStorage::swap(*context->fiber_local_storage);

    /// Nothing runs in a parked fiber, so what onFiberSuspend published must still be published.
    chassert(!DB::current_thread
        || DB::current_thread->untracked_memory.load() == DB::current_thread->per_cpu_untracked_memory.contributed);
}

void onFiberSuspend(silk::Fiber * fiber) noexcept
{
    if (!isClickHouseFiber())
        return;

    /// There can be a practically unbounded number of fibers.
    /// Each fiber gets a small buffer of untracked memory which it does not publish
    /// (see ServerSetting::per_cpu_untracked_memory_thread_buffer).
    /// So to prevent tens of gigabytes of untracked memory, fibers should publish
    /// that memory buffer to per-CPU counters at suspend.
    if (DB::current_thread)
        DB::current_thread->publishUntrackedMemory();

    auto * context = static_cast<FiberContext *>(silk::FiberScheduler::getFiberParameters(fiber));
    FiberLocalStorage::swap(*context->fiber_local_storage);
}

void onMemoryMapped(void * ptr, size_t size) noexcept
{
    DB::MemoryTrackerSwitcher switcher{&total_memory_tracker};
    auto trace = CurrentMemoryTracker::allocNoThrow(static_cast<Int64>(size));
    trace.onAlloc(ptr, size);
}

void onMemoryUnmapped(void * ptr, size_t size) noexcept
{
    DB::MemoryTrackerSwitcher switcher{&total_memory_tracker};
    auto trace = CurrentMemoryTracker::free(static_cast<Int64>(size));
    trace.onFree(ptr, size);
}

}

void initialize(uint32_t fiber_stack_size, int log_level)
{
    silk::initialize();

    if (log_level >= Poco::Message::PRIO_DEBUG)
        silk::Logger::setLevel(silk::LogLevel::DEBUG);
    else if (log_level >= Poco::Message::PRIO_INFORMATION)
        silk::Logger::setLevel(silk::LogLevel::INFO);
    else if (log_level >= Poco::Message::PRIO_WARNING)
        silk::Logger::setLevel(silk::LogLevel::WARN);
    else
        silk::Logger::setLevel(silk::LogLevel::ERROR);

    const silk::FiberScheduler::Options options =
    {
        .fiberStackSize = fiber_stack_size,
        .fiberSuspend = &onFiberSuspend,
        .fiberResume = &onFiberResume,
        .accountMemoryMapped = &onMemoryMapped,
        .accountMemoryUnmapped = &onMemoryUnmapped,
    };
    const int error = silk::FiberScheduler::initialize(&options);
    if (error != 0)
        DB::ErrnoException::throwWithErrno(
            DB::ErrorCodes::IO_URING_INIT_FAILED,
            error,
            "Cannot initialize the silk fiber runtime (server setting `enable_silk_runtime`), which needs an eventfd "
            "and an io_uring ring for every CPU. Without the `CAP_IPC_LOCK` capability the kernel can charge the "
            "memory of the rings against `RLIMIT_MEMLOCK` (`ulimit -l`), which all processes of the user share; "
            "the eventfds and the rings also count against `RLIMIT_NOFILE`");

    fiber_scheduler_initialized.store(true, std::memory_order_release);
}

void destroyFiberScheduler()
{
    fiber_scheduler_initialized.store(false, std::memory_order_release);

    silk::FiberScheduler::destroy();
    silk::destroy();
}

/// TOCTOU is only possible if the function is run outside the global thread pool
/// because global thread pool shutdown explicitly preceeds Silk runtime destruction.
bool isFiberSchedulerInitialized()
{
    return fiber_scheduler_initialized.load(std::memory_order_acquire);
}

bool isInsideFiber()
{
    return silk::FiberScheduler::getCurrentFiberId().raw != 0;
}

RuntimeCounters getRuntimeCounters()
{
    RuntimeCounters result;

    if (!isFiberSchedulerInitialized())
        return result;

    const uint32_t count = silk::Perf::getSimpleCounterCount();
    if (count == 0)
        return result;

    /// No TOCTOU is possible:
    /// 1. Registration is append-only and confined to initialize.
    /// 2. Destruction presupposes quiesced readers as Silk runtime is explicitly destroyed after shutting down the global thread pool.
    /// 3. In between, the counter set is immutable.
    /// 4. In theory, if the current thread reads a stale counter count, getSimpleCounters respects the counterArraySize argument.
    auto accumulated = std::make_unique<silk::Perf::SimpleCounter[]>(count);
    const uint32_t written = silk::Perf::getSimpleCounters(0, accumulated.get(), count);

    result.reserve(written);
    for (uint32_t i = 0; i < written; ++i)
        result.emplace_back(silk::Perf::getSimpleCounterInfo(i).name, accumulated[i].value.load(std::memory_order_relaxed));

    return result;
}

/// 0 = success; ENOMEM = fiber allocation failed.
int spawn(std::function<int()> task, silk::FiberFuture & future)
{
    return silk::FiberScheduler::run(
        &FiberContext::main,
        FiberContext{ .fiber_local_storage = FiberLocalStorage::create(), .task = std::move(task) },
        CLICKHOUSE_FIBER_CATEGORY,
        &future);
}

int runBlocking(std::function<int()> task)
{
    silk::FiberFuture future;
    int r = spawn(std::move(task), future);
    return r ? r : future.wait();
}

}

#endif
