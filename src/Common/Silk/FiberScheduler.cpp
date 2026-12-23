#include <Common/Silk/FiberScheduler.h>

#if USE_SILK

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FiberLocal.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ThreadStatus.h>
#include <SilkExternalThreadingSuspensionBlocker.h>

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
#include <optional>
#include <utility>

namespace DB::ErrorCodes
{
extern const int SYSTEM_ERROR;
}

namespace Silk
{

namespace
{

/// We need to formally guarantee that any Silk-initialization-related writes to memory
/// happen-before any reads that follow a isFiberSchedulerInitialized call that returns true.
/// Therefore, release-acquire is required.
std::atomic<bool> fiber_scheduler_initialized = false;

constexpr uint8_t CLICKHOUSE_FIBER_CATEGORY = 'C';

silk::FiberSpecificKey fiber_local_storage_key;

void destroyFiberLocalStorage(void * storage) noexcept
{
    auto * fiber_local_storage = static_cast<FiberLocalStorage *>(storage);
    fiber_local_storage->destroySlots();
    delete fiber_local_storage;
}

FiberLocalStorage & getFiberLocalStorage(silk::Fiber * fiber) noexcept
{
    auto * storage = static_cast<FiberLocalStorage *>(silk::FiberScheduler::getFiberSpecific(fiber, fiber_local_storage_key));
    if (!storage)
    {
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
        storage = FiberLocalStorage::create().release();
        silk::FiberScheduler::setFiberSpecific(fiber, fiber_local_storage_key, storage);
    }
    return *storage;
}

struct FiberContext
{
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
    /// If we call silk::FiberScheduler::suspend inside this call, it's a bug.
    /// Therefore, make our std::mutex and std::condition_variable implementations treat this OS thread as a regular one
    /// and not as a silk fiber - and use futex instead of silk.
    ExternalThreadingSuspensionBlocker suspension_blocker;

    FiberLocalStorage::swap(getFiberLocalStorage(fiber));

    /// Nothing runs in a parked fiber, so what onFiberSuspend published must still be published.
    chassert(!DB::current_thread
        || DB::current_thread->untracked_memory.load() == DB::current_thread->per_cpu_untracked_memory.contributed);
}

void onFiberSuspend(silk::Fiber * fiber) noexcept
{
    /// If we call silk::FiberScheduler::suspend inside this call, it's a bug.
    /// Therefore, make our std::mutex and std::condition_variable implementations treat this OS thread as a regular one
    /// and not as a silk fiber - and use futex instead of silk.
    ExternalThreadingSuspensionBlocker suspension_blocker;

    /// There can be a practically unbounded number of fibers.
    /// Each fiber gets a small buffer of untracked memory which it does not publish
    /// (see ServerSetting::per_cpu_untracked_memory_thread_buffer).
    /// So to prevent tens of gigabytes of untracked memory, fibers should publish
    /// that memory buffer to per-CPU counters at suspend.
    if (DB::current_thread)
        DB::current_thread->publishUntrackedMemory();

    FiberLocalStorage::swap(getFiberLocalStorage(fiber));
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
    fiber_local_storage_key = silk::FiberScheduler::createFiberSpecificKey(&destroyFiberLocalStorage);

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
    if (const int r = silk::FiberScheduler::initialize(&options))
        DB::ErrnoException::throwWithErrno(DB::ErrorCodes::SYSTEM_ERROR, r, "Cannot initialize the silk fiber scheduler");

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

std::optional<uint64_t> getCurrentForeignFiberId() noexcept
{
    const auto id = silk::FiberScheduler::getCurrentFiberId();
    if (id.raw == 0 || id.category == CLICKHOUSE_FIBER_CATEGORY)
        return std::nullopt;
    return id.raw;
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
        FiberContext{ .task = std::move(task) },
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
