#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>
#include <base/types.h>

#include <optional>

namespace DB
{

namespace Runtime::V2
{

class WorkerPool;

/// Coordinates the workers: who looks for work, who sleeps, who is woken up, and when the execution is over.
class WorkersCoordinator
{
    [[nodiscard]] bool isFinished() const;
    std::optional<size_t> takeAnySleepingWorker();
    void stopLocked();

public:
    WorkersCoordinator(WorkerPool & pool_, size_t max_workers);

    void enter(size_t worker_id);
    void leave(size_t worker_id);
    [[nodiscard]] size_t registeredWorkers() const;

    bool startStealing();
    void stopStealing();
    [[nodiscard]] bool hasStealer() const;

    bool startParking(size_t worker_id);
    void stopParking(size_t worker_id);
    bool startPolling();
    void stopPolling();
    bool wakeOne();

    void stop();
    [[nodiscard]] bool isStopped() const;

private:
    WorkerPool & pool;

    mutable Wyrd::Mutex mutex;
    VectorWithMemoryTracking<bool> is_registered;
    VectorWithMemoryTracking<size_t> sleeping_workers;

    Wyrd::Atomic<Int32> registered_workers = 0;
    Wyrd::Atomic<Int32> sleepers_count = 0;
    Wyrd::Atomic<Int32> stealing_count = 0;
    Wyrd::Atomic<bool> has_poller = false;
    Wyrd::Atomic<bool> is_stopped = false;
};

}

}
