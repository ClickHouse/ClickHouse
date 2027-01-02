#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>

namespace DB
{

class FormatEncodingRunner;
class ShutdownHelper;

/// The threads that one output format takes from the encoding runner.
/// `work` does what is ready and returns when nothing is left. It can run in several threads at once.
class FormatEncodingWorkers
{
public:
    /// `runner_` has to outlive this object.
    FormatEncodingWorkers(FormatEncodingRunner & runner_, size_t max_workers_, std::function<void()> work_);
    ~FormatEncodingWorkers();

    /// Call after new work appears. Starts up to `count` workers.
    /// Returns false if the runner has no thread, then the caller has to do the work.
    bool wake(size_t count = 1) noexcept;

    /// Waits for the running workers. The ones not started yet never run.
    void stop();

    /// Rethrow the first exception of `work` or of `wake`.
    void rethrowException();

private:
    bool tryAcquire() noexcept;
    void run() noexcept;
    void setException(std::exception_ptr exception_) noexcept;

    FormatEncodingRunner & runner;
    const size_t max_workers;
    const std::function<void()> work;
    /// Lets a scheduled worker see that this object is stopped.
    const std::shared_ptr<ShutdownHelper> alive;

    /// Workers inside `work`, the scheduled ones included.
    std::atomic<size_t> running{0};
    /// The number of `wake` calls. A worker that leaves compares it with the value before its last pass.
    std::atomic<UInt64> wakes{0};

    std::mutex exception_mutex;
    std::exception_ptr exception TSA_GUARDED_BY(exception_mutex);
};

}
