#include <cstdlib>
#include <future>
#include <mutex>
#include <utility>
#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/Scheduler/IAllocationQueue.h>
#include <Common/Scheduler/ISpaceSharedNode.h>
#include <Common/MemoryTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Logger.h>
#include <Common/Stopwatch.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/ISpillable.h>
#include <base/defines.h>
#include <base/scope_guard.h>


namespace ProfileEvents
{
    extern const Event MemoryReservationAdmitMicroseconds;
    extern const Event MemoryReservationIncreaseMicroseconds;
    extern const Event MemoryReservationIncreases;
    extern const Event MemoryReservationDecreases;
    extern const Event MemoryReservationKilled;
    extern const Event MemoryReservationFailed;
    extern const Event MemoryReservationReclaimableBytes;
    extern const Event MemoryReservationSpilledBytes;
    extern const Event MemoryReservationSpillingMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric MemoryReservationApproved;
    extern const Metric MemoryReservationDemand;
    extern const Metric MemoryReservationReclaimable;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int MEMORY_RESERVATION_KILLED;
    extern const int MEMORY_RESERVATION_FAILED;
    extern const int MEMORY_RESERVATION_ACQUISITION_TIMEOUT;
}

namespace
{
    /// Reclaimable total is not sent to the scheduler if it changed less than 1/RECLAIMABLE_REPORT_RATIO
    constexpr ResourceCost RECLAIMABLE_REPORT_RATIO = 8;
}

MemoryReservation::MemoryReservation(ResourceLink link, const String & id_, ResourceCost reserved_size_, ResourceCost min_bytes_to_spill_,
                                     std::chrono::steady_clock::time_point admission_deadline_)
    : ResourceAllocation(*link.allocation_queue, id_)
    , reserved_size(reserved_size_)
    , min_bytes_to_spill(min_bytes_to_spill_)
    , approved_increment(CurrentMetrics::MemoryReservationApproved, 0)
    , demand_increment(CurrentMetrics::MemoryReservationDemand, 0)
    , reclaimable_increment(CurrentMetrics::MemoryReservationReclaimable, 0)
{
    chassert(link.allocation_queue);
    actual_size = reserved_size;

    if (reserved_size > 0)
    {
        // Scheduler may call increaseApproved() immediately after insert, so set state beforehand
        enqueued_demand = reserved_size;
        demand_increment.add(enqueued_demand);
    }

    queue.insertAllocation(*this, reserved_size);

    if (reserved_size > 0)
    {
        bool admitted = false;
        bool timed_out = false;
        {
            std::unique_lock lock(mutex);
            auto admit_timer = CurrentThread::getProfileEvents().timer(ProfileEvents::MemoryReservationAdmitMicroseconds);
            auto admitted_pred = [this] { return kill_reason || fail_reason || actual_size <= allocated_size; };
            // An infinite deadline (`time_point::max()`) means no timeout: wait_until never fires on time
            // and blocks until the reservation is admitted, killed, or failed.
            timed_out = !cv.wait_until(lock, admission_deadline_, admitted_pred);
            // Flush deferred profile-event counters before potentially throwing,
            // so failure metrics (e.g. MemoryReservationFailed) are not lost.
            metrics.apply();
            admitted = !kill_reason && !fail_reason && actual_size <= allocated_size;
        }

        if (!admitted)
        {
            // `insertAllocation` above linked this object into the scheduler. Throwing straight
            // from the constructor would skip `~MemoryReservation`, so `removeAllocation` would
            // never run and the scheduler would keep a dangling pointer to a destroyed object
            // (the base `~ResourceAllocation` only has debug-only checks). Unlink first, then report
            // the failure.
            detachFromQueue();
            std::unique_lock lock(mutex);
            // A timeout takes precedence over the generic failure. Cancelling a still-pending
            // reservation in `detachFromQueue` routes through `AllocationQueue::processActivation`,
            // which fails it with a generic cancellation error; so when we stopped waiting because the
            // deadline passed, report that as the admission timeout instead of letting `throwIfNeeded`
            // surface the cancellation as `MEMORY_RESERVATION_FAILED`.
            if (timed_out)
                throw Exception(ErrorCodes::MEMORY_RESERVATION_ACQUISITION_TIMEOUT,
                    "Timed out waiting to acquire a memory reservation for workload scheduling (exceeded workload_admission_timeout_ms)");
            throwIfNeeded();
        }
    }
}

MemoryReservation::~MemoryReservation()
{
    detachFromQueue();
}

void MemoryReservation::detachFromQueue()
{
    {
        std::unique_lock lock(mutex);
        if (removed)
        {
            chassert(allocated_size == 0);
            metrics.apply();
            return;
        }
        if (fail_reason)
        {
            metrics.apply();
            return;
        }
        actual_size = 0;
    }

    // removeAllocation handles everything on the scheduler thread:
    // cancels any pending increase, prepares decrease to zero.
    queue.removeAllocation(*this);

    {
        std::unique_lock lock(mutex);
        cv.wait(lock, [this]() { return removed || fail_reason; });
        metrics.apply();
    }
}

void MemoryReservation::syncWithMemoryTracker(const MemoryTracker * memory_tracker)
{
    ResourceCost pending_increase = 0;
    ResourceCost pending_decrease = 0;
    {
        std::unique_lock lock(mutex);

        // Serialization: block all threads while an increase is pending.
        // Multiple query threads may call syncWithMemoryTracker concurrently
        // (the MemoryTracker reflects total memory across all threads).
        // By blocking here we ensure at most one increase is in flight at a time.
        if (enqueued_demand != 0)
            cv.wait(lock, [this] { return enqueued_demand == 0 || kill_reason || fail_reason; });

        throwIfNeeded();

        // Make sure reservation size is always respected
        ResourceCost new_actual_size = std::max({memory_tracker->get(), reserved_size, growth_floor});

        // Decreases are approved asynchronously: an increase sized against the current allocated
        // value would end short by the in-flight decrease, and the wait below would never finish.
        // Size requests against the value the allocation will hold once the decrease is approved.
        ResourceCost expected_allocated = allocated_size - enqueued_decrease;

        // An unchanged tracker value alone does not imply there is nothing to do: a shortfall or
        // excess may remain from an earlier sync, so skip only when fully in sync.
        if (new_actual_size == actual_size && new_actual_size == expected_allocated)
            return;

        actual_size = new_actual_size;

        if (actual_size > expected_allocated)
        {
            chassert(!removed);
            pending_increase = actual_size - expected_allocated;
            enqueued_demand = pending_increase;
            demand_increment.add(enqueued_demand);
        }
        else if (actual_size < expected_allocated && enqueued_decrease == 0)
        {
            chassert(!removed);
            pending_decrease = expected_allocated - actual_size;
            enqueued_decrease = pending_decrease;
        }
    }

    // Called outside mutex to respect lock ordering (AllocationQueue::mutex -> this mutex).
    if (pending_increase > 0)
        queue.increaseAllocation(*this, pending_increase, /*non_evicting=*/false);
    else if (pending_decrease > 0)
        queue.decreaseAllocation(*this, pending_decrease);

    {
        std::unique_lock lock(mutex);
        // Wait on increase to make sure memory is reserved when requested.
        // Decrease is not waited for, but counted as already gone: once approved,
        // its capacity may be granted to another workload.
        if (actual_size > allocated_size - enqueued_decrease)
        {
            auto increase_timer = CurrentThread::getProfileEvents().timer(ProfileEvents::MemoryReservationIncreaseMicroseconds);
            cv.wait(lock, [this] { return kill_reason || fail_reason || actual_size <= allocated_size - enqueued_decrease; });
        }

        metrics.apply();
        throwIfNeeded();
    }
}

bool MemoryReservation::tryReserveGrowth(const MemoryTracker * memory_tracker, ResourceCost bytes)
{
    if (bytes == 0)
        return true;
    std::lock_guard growth_lock(growth_mutex);
    std::unique_lock lock(mutex);
    /// At most one increase is in flight, as in `syncWithMemoryTracker`.
    cv.wait(lock, [this] { return enqueued_demand == 0 || kill_reason || fail_reason; });
    throwIfNeeded();
    /// `reserved_size` is a lower bound of the allocation, not memory the query holds, so a growth that fits in it asks for nothing.
    /// The growth already held counts in full: the tracker cannot tell its allocated part from other allocations.
    const ResourceCost floor = std::max<ResourceCost>(memory_tracker->get(), 0) + growth_bytes + bytes;
    if (const ResourceCost increase = floor - (allocated_size - enqueued_decrease); increase > 0)
    {
        enqueued_demand = increase;
        demand_increment.add(enqueued_demand);
        requested_growth_floor = floor;
        lock.unlock();
        queue.increaseAllocation(*this, increase, /*non_evicting=*/true);
        lock.lock();
        cv.wait(lock, [this] { return enqueued_demand == 0 || kill_reason || fail_reason; });
        metrics.apply();
        throwIfNeeded();
        if (std::exchange(growth_refused, false))
            return false;
    }
    else
        growth_floor = floor;
    growth_bytes += bytes;
    return true;
}

void MemoryReservation::releaseGrowth(const MemoryTracker * memory_tracker, ResourceCost bytes)
{
    std::lock_guard growth_lock(growth_mutex);
    std::lock_guard lock(mutex);
    growth_bytes -= bytes;
    /// The growth still held allocates at most `growth_bytes` more than the query holds now. A release only lowers the floor: the
    /// allocation may not cover a higher one.
    growth_floor = growth_bytes ? std::min(growth_floor, memory_tracker->get() + growth_bytes) : 0;
}

size_t MemoryReservation::getHardLimitRoom(Int64 current_query_bytes) const
{
    const ResourceCost used = std::max<ResourceCost>(0, current_query_bytes);
    return static_cast<size_t>(std::max<ResourceCost>(0, queue.published_hard_limit.load(std::memory_order_relaxed) - used));
}

void MemoryReservation::syncAndSpillBeforeSeal(ISpillable * spillable, const MemoryTracker * memory_tracker)
{
    /// The registration below keeps `spill_accounting.reservation == this` for the whole call.
    auto wait_in_progress = [&](std::unique_lock<std::mutex> & lock)
    {
        while (spillable->spill_accounting.in_progress)
        {
            lock.unlock();
            {
                CPULeaseParkGuard park_guard;
                std::unique_lock wait_lock(mutex);
                cv.wait(wait_lock, [&] { return !spillable->spill_accounting.in_progress; });
            }
            lock.lock();
        }
    };

    registerSpillable(spillable);
    SCOPE_EXIT({ unregisterSpillable(spillable, nullptr); });

    {
        std::unique_lock lock(mutex);
        wait_in_progress(lock);
    }

    CurrentThread::flushUntrackedMemory();
    syncWithMemoryTracker(memory_tracker);
    updateReclaimable(spillable, /*report=*/false);
    reportReclaimable(/*force=*/true);

    if (!queue.event_queue.isInSchedulerOrStopped())
    {
        std::promise<void> done;
        auto future = done.get_future();
        /// Parks before the event is queued: `park` can throw, and the event writes to `done`.
        CPULeaseParkGuard park_guard;
        queue.event_queue.enqueue(
            [q = &queue, &done]()
            {
                try
                {
                    if (q->parent)
                    {
                        ISchedulerNode * root = q;
                        while (root->parent)
                            root = root->parent;
                        auto * space_root = static_cast<ISpaceSharedNode *>(root);
                        /// The decreases go first: `AllocationLimit::checkSoftLimit` asks for no spill while one is pending,
                        /// and the scheduler thread would approve them only after this event.
                        while (space_root->decrease)
                            space_root->approveDecrease();
                    }
                    done.set_value();
                }
                catch (...)
                {
                    done.set_exception(std::current_exception());
                }
            });
        future.get();
    }

    std::unique_lock lock(mutex);
    wait_in_progress(lock);
    throwIfNeeded();
    const ResourceCost spillable_bytes = spillable->spill_accounting.reclaimable;
    const ResourceCost spill_request = takeSpillRequestLocked(spillable, spillable_bytes);
    lock.unlock();
    if (spill_request > 0)
        runSpill(spillable, spill_request, spillable_bytes, memory_tracker);
}

void MemoryReservation::runSpill(
    ISpillable * spillable, ResourceCost spill_request, ResourceCost spillable_bytes, const MemoryTracker * memory_tracker)
{
    SCOPE_EXIT({ if (spill_request) cancelSpill(spillable, spill_request); });
    const auto & logger = getLogger("Scheduler");

    /// Round up the spill target, but cancel or settle only the original scheduler claim.
    const auto spill_bytes = std::max(spill_request, min_bytes_to_spill);
    LOG_TRACE(logger, "Spilling {}, of {} (tracked {}, claimed {})",
        formatReadableSizeWithBinarySuffix(spill_bytes),
        formatReadableSizeWithBinarySuffix(spillable_bytes),
        formatReadableSizeWithBinarySuffix(memory_tracker->get()),
        formatReadableSizeWithBinarySuffix(spill_request));

    Stopwatch watch;
    const size_t spilled = spillable->spill(spill_bytes);
    syncWithMemoryTracker(memory_tracker);
    const auto new_spillable_memory_bytes = finishSpill(spillable, std::exchange(spill_request, 0));

    LOG_TRACE(logger, "Spilled {}, remaining {}, tracked {} (took {} ms)",
        formatReadableSizeWithBinarySuffix(spilled),
        formatReadableSizeWithBinarySuffix(new_spillable_memory_bytes),
        formatReadableSizeWithBinarySuffix(memory_tracker->get()),
        watch.elapsedMilliseconds());
    ProfileEvents::increment(ProfileEvents::MemoryReservationSpilledBytes, spilled);
    ProfileEvents::increment(ProfileEvents::MemoryReservationSpillingMicroseconds, watch.elapsedMicroseconds());
}

ResourceCost MemoryReservation::getTotalReclaimable()
{
    std::lock_guard lock(mutex);
    return reclaimable_total;
}

void MemoryReservation::registerSpillable(const ISpillable * spillable)
{
    std::lock_guard lock(mutex);
    auto & entry = spillable->spill_accounting;
    chassert(!entry.reservation || entry.reservation == this);
    entry.reservation = this;
    ++entry.owners;
}

void MemoryReservation::unregisterSpillable(const ISpillable * spillable, const IProcessor * owner)
{
    {
        std::lock_guard lock(mutex);
        auto & entry = spillable->spill_accounting;
        chassert(entry.reservation == this && entry.owners > 0);
        if (entry.scheduled_owner == owner)
            entry.scheduled_owner = nullptr;
        if (--entry.owners)
            return;
        chassert(!entry.in_progress);
        reclaimable_total -= std::exchange(entry.reclaimable, 0);
        entry.reservation = nullptr;
    }
    reportReclaimable(/*force=*/ true);
}

ResourceCost MemoryReservation::getSpillCandidateBytes(const ISpillable * spillable)
{
    std::lock_guard lock(mutex);
    const auto & entry = spillable->spill_accounting;
    if (kill_reason || fail_reason || removed || enqueued_spill <= 0 || entry.in_progress || entry.scheduled_owner)
        return 0;
    return entry.reclaimable;
}

bool MemoryReservation::scheduleSpill(const ISpillable * spillable, const IProcessor * owner)
{
    std::lock_guard lock(mutex);
    auto & entry = spillable->spill_accounting;
    if (kill_reason || fail_reason || removed || enqueued_spill <= 0
        || entry.reclaimable <= 0 || entry.in_progress || entry.scheduled_owner)
        return false;
    chassert(entry.reservation == this && entry.owners > 0 && owner);
    entry.scheduled_owner = owner;
    return true;
}

void MemoryReservation::addSpillListener(ISpillRequestListener & listener)
{
    std::lock_guard lock(spill_listeners_mutex);
    spill_listeners.push_front(listener);
}

void MemoryReservation::removeSpillListener(ISpillRequestListener & listener)
{
    std::lock_guard lock(spill_listeners_mutex);
    if (listener.spill_listener_hook.is_linked())
        spill_listeners.erase(spill_listeners.iterator_to(listener));
}

void MemoryReservation::notifySpillRequested()
{
    std::lock_guard lock(spill_listeners_mutex);
    for (auto & listener : spill_listeners)
        listener.notifySpillRequested();
}

ResourceCost MemoryReservation::updateReclaimable(const ISpillable * spillable, bool report)
{
    ResourceCost total_bytes = 0;
    {
        std::lock_guard report_lock(spillable->report_mutex);
        total_bytes = spillable->getMemoryStats().spillable_memory_bytes;
        if (total_bytes < min_bytes_to_spill)
            total_bytes = 0;

        std::lock_guard lock(mutex);
        auto & entry = spillable->spill_accounting;
        chassert(entry.reservation == this && entry.owners > 0);
        if (entry.in_progress)
            return entry.reclaimable;

        if (entry.reclaimable == total_bytes)
            return total_bytes;
        ProfileEvents::increment(ProfileEvents::MemoryReservationReclaimableBytes, std::max<ResourceCost>(total_bytes - entry.reclaimable, 0));
        reclaimable_total = reclaimable_total - entry.reclaimable + total_bytes;
        entry.reclaimable = total_bytes;
    }
    if (report)
        reportReclaimable();
    return total_bytes;
}

void MemoryReservation::reportReclaimable(bool force)
{
    std::lock_guard report_lock(reclaimable_report_mutex);
    struct SpillReport
    {
        ResourceCost reclaimable_total;
        ResourceCost settled_bytes;
    } report{};
    {
        std::lock_guard lock(mutex);
        const auto total = reclaimable_total;

        /// No processor can service the remaining demand. Claimed requests are settled by `finishSpill` instead.
        if (total == 0)
            pending_settled_bytes += std::exchange(enqueued_spill, 0);

        /// A completion must settle its claim even if the estimate is unchanged or below the reporting threshold.
        if (pending_settled_bytes == 0)
        {
            if (total == reported_reclaimable)
                return;
            if (!force && reported_reclaimable != 0 && total != 0
                && std::abs(total - reported_reclaimable) * RECLAIMABLE_REPORT_RATIO < reported_reclaimable)
                return;
        }
        report = {total, std::exchange(pending_settled_bytes, 0)};
        reported_reclaimable = total;
        reclaimable_increment.changeTo(total);
    }

    if (report.settled_bytes > 0)
        queue.finishSpill(*this, report.settled_bytes, report.reclaimable_total);
    else
        queue.setReclaimable(*this, report.reclaimable_total);
}

ResourceCost MemoryReservation::takeSpillRequestLocked(const ISpillable * spillable, ResourceCost spillable_bytes)
{
    auto & entry = spillable->spill_accounting;
    if (entry.reservation != this || entry.in_progress || kill_reason || fail_reason || removed || enqueued_spill <= 0
        || spillable_bytes <= 0 || spillable_bytes < min_bytes_to_spill)
        return 0;

    entry.scheduled_owner = nullptr;
    const ResourceCost claim = std::min(spillable_bytes, enqueued_spill);
    enqueued_spill -= claim;
    ++spills_in_flight;
    entry.in_progress = true;
    return claim;
}

ResourceCost
MemoryReservation::takeSpillRequest(const ISpillable * spillable, ResourceCost spillable_bytes, const IProcessor * scheduled_owner)
{
    std::lock_guard lock(mutex);
    auto & entry = spillable->spill_accounting;
    if (entry.scheduled_owner != scheduled_owner)
        return 0;
    entry.scheduled_owner = nullptr;
    return takeSpillRequestLocked(spillable, spillable_bytes);
}

void MemoryReservation::cancelSpill(const ISpillable * spillable, ResourceCost bytes)
{
    std::lock_guard lock(mutex);
    auto & entry = spillable->spill_accounting;
    chassert(entry.in_progress && spills_in_flight > 0);
    entry.in_progress = false;
    --spills_in_flight;
    enqueued_spill += bytes;
    cv.notify_all();
}

ResourceCost MemoryReservation::finishSpill(const ISpillable * spillable, ResourceCost settled_bytes)
{
    ResourceCost total_bytes = 0;
    {
        std::lock_guard report_lock(spillable->report_mutex);

        try
        {
            total_bytes = spillable->getMemoryStats().spillable_memory_bytes;
        }
        catch (...)
        {
            cancelSpill(spillable, settled_bytes);
            throw;
        }

        if (total_bytes < min_bytes_to_spill)
            total_bytes = 0;

        std::lock_guard lock(mutex);
        chassert(spills_in_flight > 0);
        --spills_in_flight;

        auto & entry = spillable->spill_accounting;
        chassert(entry.reservation == this && entry.owners > 0);
        chassert(entry.in_progress);
        entry.in_progress = false;
        cv.notify_all();

        if (entry.reclaimable != total_bytes)
        {
            ProfileEvents::increment(ProfileEvents::MemoryReservationReclaimableBytes, std::max<ResourceCost>(total_bytes - entry.reclaimable, 0));
            reclaimable_total = reclaimable_total - entry.reclaimable + total_bytes;
            entry.reclaimable = total_bytes;
        }
        /// Any concurrent reporter must publish the completion's estimate together with its settlement.
        pending_settled_bytes += settled_bytes;
    }

    reportReclaimable();

    return total_bytes;
}

void MemoryReservation::throwIfNeeded()
{
    if (kill_reason)
        throw Exception(ErrorCodes::MEMORY_RESERVATION_KILLED, "Kill reason: {}", getExceptionMessage(kill_reason, /* with_stacktrace = */ false));
    if (fail_reason)
        throw Exception(ErrorCodes::MEMORY_RESERVATION_FAILED, "Fail reason: {}", getExceptionMessage(fail_reason, /* with_stacktrace = */ false));
}

void MemoryReservation::Metrics::apply()
{
    if (increases)
        ProfileEvents::increment(ProfileEvents::MemoryReservationIncreases, increases);
    if (decreases)
        ProfileEvents::increment(ProfileEvents::MemoryReservationDecreases, decreases);
    if (failed)
        ProfileEvents::increment(ProfileEvents::MemoryReservationFailed, failed);
    if (killed)
        ProfileEvents::increment(ProfileEvents::MemoryReservationKilled, killed);
    increases = 0;
    decreases = 0;
    failed = 0;
    killed = 0;
}

void MemoryReservation::killAllocation(const std::exception_ptr & reason)
{
    std::unique_lock lock(mutex);
    metrics.killed++;
    kill_reason = reason;
    cv.notify_all(); // notify syncWithMemoryTracker
}

void MemoryReservation::spillAllocation(ResourceCost additional_bytes)
{
    {
        std::lock_guard lock(mutex);
        enqueued_spill += additional_bytes;
    }
    /// The last reclaimable estimate may have disappeared after the queue booked this request but before delivery.
    reportReclaimable();
    notifySpillRequested();
}

void MemoryReservation::increaseApproved(const IncreaseRequest & increase)
{
    std::unique_lock lock(mutex);
    metrics.increases++;
    allocated_size += increase.size;
    approved_increment.add(increase.size);
    demand_increment.sub(enqueued_demand);
    enqueued_demand = 0;
    if (requested_growth_floor)
        growth_floor = std::exchange(requested_growth_floor, 0);
    cv.notify_all();
}

void MemoryReservation::increaseRefused()
{
    std::unique_lock lock(mutex);
    demand_increment.sub(std::exchange(enqueued_demand, 0));
    requested_growth_floor = 0;
    growth_refused = true;
    cv.notify_all();
}

void MemoryReservation::decreaseApproved(const DecreaseRequest & decrease)
{
    std::unique_lock lock(mutex);
    metrics.decreases++;
    chassert(allocated_size >= decrease.size);
    allocated_size -= decrease.size;
    approved_increment.sub(decrease.size);
    enqueued_decrease = 0;
    if (decrease.removing_allocation)
    {
        // The queue cancels any pending increase as part of the removal path
        // (`processActivation` unlinks from `increasing_allocations` without calling
        // `increaseApproved`). Roll back the demand so threads blocked on the
        // serialization barrier in `syncWithMemoryTracker` are released.
        if (enqueued_demand != 0)
        {
            demand_increment.sub(enqueued_demand);
            enqueued_demand = 0;
        }
        removed = true;
    }
    cv.notify_all();
}

void MemoryReservation::allocationFailed(const std::exception_ptr & reason)
{
    std::unique_lock lock(mutex);
    metrics.failed++;
    fail_reason = reason;
    removed = true; // failed allocation are auto-removed by the scheduler
    if (enqueued_demand != 0)
        demand_increment.sub(enqueued_demand);
    approved_increment.sub(allocated_size);
    allocated_size = 0;
    cv.notify_all(); // notify dtor (e.g. for removal of pending allocation or queue purge) or syncWithMemoryTracker
}

void syncJoinBuildWaveBeforeSeal(ISpillable * spillable)
{
    const auto query_context = CurrentThread::tryGetQueryContext();
    const auto query_status = query_context ? query_context->getProcessListElement() : nullptr;
    if (MemoryReservation * reservation = query_status ? query_status->getMemoryReservation() : nullptr)
        reservation->syncAndSpillBeforeSeal(spillable, query_status->getMemoryTracker());
}
}
