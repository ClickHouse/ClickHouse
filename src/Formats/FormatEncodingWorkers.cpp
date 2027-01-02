#include <Formats/FormatEncodingWorkers.h>

#include <Common/threadPoolCallbackRunner.h>
#include <Formats/FormatEncodingRunner.h>

#include <shared_mutex>

namespace DB
{

FormatEncodingWorkers::FormatEncodingWorkers(FormatEncodingRunner & runner_, size_t max_workers_, std::function<void()> work_)
    : runner(runner_)
    , max_workers(max_workers_)
    , work(std::move(work_))
    , alive(std::make_shared<ShutdownHelper>())
{
}

FormatEncodingWorkers::~FormatEncodingWorkers()
{
    stop();
}

bool FormatEncodingWorkers::tryAcquire() noexcept
{
    size_t count = running.load();
    while (count < max_workers)
    {
        if (running.compare_exchange_weak(count, count + 1))
            return true;
    }
    return false;
}

bool FormatEncodingWorkers::wake(size_t count) noexcept
{
    wakes.fetch_add(1);

    for (; count != 0 && tryAcquire(); --count)
    {
        bool scheduled = false;
        try
        {
            scheduled = runner.trySchedule([this, alive_ = alive]
            {
                std::shared_lock lock(*alive_, std::try_to_lock);
                if (lock.owns_lock())
                    run();
            });
        }
        catch (...)
        {
            setException(std::current_exception());
        }

        if (!scheduled)
        {
            running.fetch_sub(1);
            return false;
        }
    }
    return true;
}

void FormatEncodingWorkers::run() noexcept
{
    while (true)
    {
        const UInt64 wakes_before = wakes.load();

        try
        {
            work();
        }
        catch (...)
        {
            setException(std::current_exception());
        }

        /// Leave first and look again after. Work that came during the pass is seen here or by its own `wake`.
        running.fetch_sub(1);
        if (wakes.load() == wakes_before || !tryAcquire())
            return;
    }
}

void FormatEncodingWorkers::stop()
{
    alive->shutdown();
}

void FormatEncodingWorkers::setException(std::exception_ptr exception_) noexcept
{
    std::lock_guard lock(exception_mutex);
    if (!exception)
        exception = std::move(exception_);
}

void FormatEncodingWorkers::rethrowException()
{
    std::lock_guard lock(exception_mutex);
    if (exception)
        std::rethrow_exception(exception);
}

}
