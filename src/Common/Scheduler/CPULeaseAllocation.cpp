#include <Common/Scheduler/CPULeaseAllocation.h>
#include <Common/Scheduler/ISchedulerQueue.h>
#include <Common/Scheduler/Debug.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/Stopwatch.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <atomic>
#include <utility>

#ifdef SCHEDULER_DEBUG
#define LOG_EVENT(X) LOG_TRACE(log, "{}:{} ({}) allocated={} granted={} running={} L:{} P:{} <{}/{}> e:{}", \
    lease_id, settings.workload, #X, allocated, granted, threads.running_count, formatBitset(threads.leased), \
    formatBitset(threads.preempted), consumed_ns, requested_ns, requests.hasEnqueued())
namespace
{
    std::string formatBitset(const boost::dynamic_bitset<> & bits)
    {
        std::string result;
        result.reserve(bits.size());
        for (size_t i = 0; i < bits.size(); ++i)
            result += bits[i] ? '1' : '0';
        return result;
    }
}

#else
#define LOG_EVENT(X) void(0)
#endif

namespace ProfileEvents
{
    extern const Event ConcurrencyControlWaitMicroseconds;
    extern const Event ConcurrencyControlPreemptedMicroseconds;
    extern const Event ConcurrencyControlSlotsAcquired;
    extern const Event ConcurrencyControlSlotsAcquiredNonCompeting;
    extern const Event ConcurrencyControlPreemptions;
    extern const Event ConcurrencyControlUpscales;
    extern const Event ConcurrencyControlDownscales;
    extern const Event ConcurrencyControlParks;
    extern const Event ConcurrencyControlUnparks;
}

namespace CurrentMetrics
{
    extern const Metric ConcurrencyControlScheduled;
    extern const Metric ConcurrencyControlAcquired;
    extern const Metric ConcurrencyControlPreempted;
    extern const Metric ConcurrencyControlParked;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_SCHEDULER_NODE;
    extern const int RESOURCE_ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
}

std::atomic<size_t> CPULeaseAllocation::lease_counter{0};

CPULeaseAllocation::Lease::Lease(CPULeaseAllocationPtr && parent_, size_t slot_id_)
    : ISlotLease(slot_id_)
    , parent(std::move(parent_))
{}

CPULeaseAllocation::Lease::~Lease()
{
    if (parent)
    {
        std::optional<OpenTelemetry::SpanHolder> span;
        if (parent->settings.trace_cpu_scheduling)
        {
            span.emplace("CPU_LEASE_STOP");
            span->addAttribute("workload", parent->settings.workload);
            span->addAttribute("lease_id", parent->getLeaseId());
            span->addAttribute("thread_number", slot_id);
        }
        parent->release(*this);
    }
}

void CPULeaseAllocation::Lease::startConsumption()
{
    last_report_ns = clock_gettime_ns(CLOCK_THREAD_CPUTIME_ID);
    if (parent && parent->settings.trace_cpu_scheduling)
    {
        OpenTelemetry::SpanHolder span("CPU_LEASE_START");
        span.addAttribute("workload", parent->settings.workload);
        span.addAttribute("lease_id", parent->getLeaseId());
        span.addAttribute("thread_number", slot_id);
    }
}

bool CPULeaseAllocation::Lease::renew()
{
    if (parent)
        return parent->renew(*this);
    else
        return false;
}

bool CPULeaseAllocation::Lease::park()
{
    return parent ? parent->parkLease(*this) : false;
}

void CPULeaseAllocation::Lease::unpark()
{
    if (parent)
        parent->unparkLease(*this);
}

bool CPULeaseAllocation::Lease::isParkingEnabled() const
{
    return parent ? (parent->settings.parking_enabled && parent->parking_supported) : false;
}

void CPULeaseAllocation::Lease::reset()
{
    if (parent->settings.trace_cpu_scheduling)
    {
        OpenTelemetry::SpanHolder span("CPU_LEASE_DOWNSCALED");
        span.addAttribute("workload", parent->settings.workload);
        span.addAttribute("lease_id", parent->getLeaseId());
        span.addAttribute("thread_number", slot_id);
    }
    parent.reset();
}

CPULeaseAllocation::RequestChain::RequestChain(CPULeaseAllocation * lease, size_t max_threads_, ResourceLink master_link_, ResourceLink worker_link_)
    : lease_ptr(lease)
    , master_link(master_link_)
    , worker_link(worker_link_)
    , requests(max_threads_) // NOTE: it should not be reallocated after initialization because we use raw pointers and iterators
    , next_enqueue(requests.begin())
    , next_grant(requests.begin())
    , tail(requests.begin())
{
    chassert(max_threads_ > 0);
    for (Request & request : requests)
        request.lease = lease;
}

ResourceCost CPULeaseAllocation::RequestChain::getMaxConsumed() const
{
    auto it = tail;
    for (size_t i = 0; i < requests.size(); ++i)
    {
        if (it->state == RequestState::CONSUMING)
            return it->max_consumed;
        it = next(it);
    }
    return tail->max_consumed;
}

void CPULeaseAllocation::RequestChain::removeCredit(const Request & request, ResourceCost amount)
{
    chassert(amount >= 0 && amount <= request.cost);
    if (amount == 0)
        return;

    // Removing a quantum closes a gap in the cumulative CPU budget. Later requests
    // must expire earlier by the same amount; already consumed CPU remains a debt.
    lease_ptr->requested_ns -= amount;
    for (auto & later : requests)
    {
        if (later.state != RequestState::FREE && later.state != RequestState::FAILED && later.max_consumed > request.max_consumed)
            later.max_consumed -= amount;
    }
}

void CPULeaseAllocation::RequestChain::finish(bool return_unused)
{
    for (size_t i = 0; i < requests.size(); ++i)
    {
        if (tail->state == RequestState::CONSUMING)
            break;
        tail = next(tail);
    }

    chassert(tail->state == RequestState::CONSUMING);

    if (return_unused)
    {
        ResourceCost unused = std::clamp<ResourceCost>(tail->max_consumed - lease_ptr->consumed_ns, 0, tail->cost);
        removeCredit(*tail, unused);
    }

    if (lease_ptr && lease_ptr->settings.trace_cpu_scheduling)
    {
        OpenTelemetry::TracingContextGuard trace_guard(*lease_ptr->trace_context);
        OpenTelemetry::SpanHolder span("CPU_LEASE_REQUEST_FINISH");
        span.addAttribute("workload", lease_ptr->settings.workload);
        span.addAttribute("lease_id", lease_ptr->getLeaseId());
        span.addAttribute("request_seq", tail->request_seq);
    }

    tail->finish();
    if (tail->is_master_slot)
        request_master_slot = true;
    tail->state = RequestState::FREE;
    tail = next(tail);
}

void CPULeaseAllocation::RequestChain::markGranted(Request * request)
{
    chassert(request);
    chassert(request->state == RequestState::INFLIGHT);
    if (lease_ptr->settings.trace_cpu_scheduling)
        request->grant_time_ns = clock_gettime_ns(CLOCK_MONOTONIC);
    request->state = RequestState::GRANTED;
    chassert(enqueued_count > 0);
    --enqueued_count;

    if (cancelers > 0)
        cancel_cv.notify_all();
}

void CPULeaseAllocation::RequestChain::markFailed(Request * request)
{
    chassert(request);
    chassert(request->state == RequestState::INFLIGHT);
    request->state = RequestState::FAILED;
    chassert(enqueued_count > 0);
    --enqueued_count;

    if (cancelers > 0)
        cancel_cv.notify_all();
}

bool CPULeaseAllocation::RequestChain::enqueue(ResourceCost cost, ResourceCost requested_ns_)
{
    chassert(canEnqueue());

    next_enqueue->reset(cost);
    next_enqueue->is_master_slot = request_master_slot;
    next_enqueue->max_consumed = requested_ns_;  // Lease expires if we consume what we requested
    if (lease_ptr->settings.trace_cpu_scheduling)
        next_enqueue->enqueue_time_ns = clock_gettime_ns(CLOCK_MONOTONIC);
    next_enqueue->grant_time_ns = 0;
    next_enqueue->request_seq = ++request_seq_counter;

    // Preserve this resource's per-query scheduling context. Queue budgets must not redistribute
    // consumption between queries: the allocation tracks its own requested CPU time.
    const ResourceLink & link = next_enqueue->is_master_slot ? master_link : worker_link;
    if (link.enqueue(&*next_enqueue))
    {
        next_enqueue->is_noncompeting = false;
        next_enqueue->state = RequestState::INFLIGHT;
        master_pending |= next_enqueue->is_master_slot;
        request_master_slot = false;
        ++enqueued_count;
        ++pending_count;
        next_enqueue = next(next_enqueue);
        return true; // Request is enqueued to the scheduler queue, we will wait for it to be granted
    }
    else // noncompeting slot - provide immediately for free
    {
        next_enqueue->is_noncompeting = true;
        next_enqueue->state = RequestState::GRANTED;
        master_pending |= next_enqueue->is_master_slot;
        request_master_slot = false;
        next_enqueue->grant_time_ns = next_enqueue->enqueue_time_ns;
        ++pending_count;
        next_enqueue = next(next_enqueue);
        return false; // No need to enqueue, we will grant it immediately
    }
}

void CPULeaseAllocation::RequestChain::cancel(std::unique_lock<std::mutex> & lock)
{
    ++cancelers;
    SCOPE_EXIT({ --cancelers; });
    for (auto & request : requests)
    {
        if (request.state != RequestState::INFLIGHT)
            continue;

        auto * queue = request.is_master_slot ? master_link.queue : worker_link.queue;
        chassert(queue);
        bool canceled = queue->cancelRequest(&request);
        if (!canceled) // Request is currently processed by the scheduler thread, we have to wait
        {
            cancel_cv.wait(lock, [&request] { return request.state != RequestState::INFLIGHT; });
        }
        else
        {
            --enqueued_count;
            lease_ptr->scheduled_increment.sub();
            removeCredit(request, request.cost);
            request.state = RequestState::FAILED;
            if (request.is_master_slot)
                request_master_slot = true;
        }
    }
    chassert(enqueued_count == 0);
}

CPULeaseAllocation::CPULeaseAllocation(SlotCount max_threads_, ResourceLink master_link_, ResourceLink worker_link_, CPULeaseSettings settings_, SlotCount initial_max_slots_)
    : max_threads(max_threads_)
    , settings(std::move(settings_))
    , parking_supported(master_link_ && worker_link_ && master_link_ == worker_link_)
    , log(getLogger("CPULeaseAllocation"))
    , threads(max_threads)
    , requests(this, max_threads, master_link_, worker_link_)
    , acquired_increment(CurrentMetrics::ConcurrencyControlAcquired, 0)
    , scheduled_increment(CurrentMetrics::ConcurrencyControlScheduled, 0)
    , parked_increment(CurrentMetrics::ConcurrencyControlParked, 0)
    , lease_id(lease_counter.fetch_add(1, std::memory_order_relaxed))
{
    // initial_max_slots_ == 0 is the eager default: request all max_threads up front.
    // A lazy caller passes a smaller value (typically 1 for the master thread) and grows
    // the ceiling later via setMax.
    current_max_slots = (initial_max_slots_ == 0 || initial_max_slots_ > max_threads)
        ? max_threads
        : initial_max_slots_;

    // Capture query-level counters (ThreadGroup) that outlive all worker threads.
    // Cannot use CurrentThread::getProfileEvents() in schedule() — it returns the calling
    // thread's counters, which may be destroyed before the timer is flushed (UAF).
    wait_thread_group = CurrentThread::getGroup();
    if (wait_thread_group)
        wait_counters = &wait_thread_group->performance_counters;

    if (settings.trace_cpu_scheduling)
        trace_context = OpenTelemetry::CurrentContext();

    std::unique_lock lock{mutex};
    try
    {
        while (allocated + requests.getPendingCount() < effectiveMaxSlots() && requests.canEnqueue())
        {
            if (!schedule(lock))
                grantImpl(lock);
        }
    }
    catch (...)
    {
        // A later enqueue can fail after earlier requests have entered scheduler queues.
        // The allocation must detach them before its partially constructed members are destroyed.
        lock.unlock();
        free();
        throw;
    }
}

CPULeaseAllocation::~CPULeaseAllocation()
{
    free();
}

void CPULeaseAllocation::free()
{
    std::unique_lock lock{mutex};

    if (shutdown)
        return;

    shutdown = true;
    acquirable.store(false, std::memory_order_relaxed);
    wait_timer.reset();

    // Wake up all preempted threads
    while (true)
    {
        if (size_t thread_num = threads.preempted.find_first(); thread_num != boost::dynamic_bitset<>::npos)
            resetPreempted(thread_num);
        else
            break; // No preempted threads, we are done
    }

    // Properly cancel pending resource request (if any)
    requests.cancel(lock);

    // Process any buffered grants that arrived before or during cancellation
    while (requests.hasGrantReady())
    {
        Request & current = requests.peekNextGrant();
        if (current.state == RequestState::FAILED)
        {
            requests.advanceGrant(/* was_granted = */ false);
            continue;
        }

        chassert(current.state == RequestState::GRANTED);
        ++allocated;
        ++granted;

        requests.advanceGrant(/* was_granted = */ true);
    }

    // Finish all resource requests in consumption state
    while (allocated > 0)
    {
        --allocated;
        --granted;
        requests.finish();
        LOG_EVENT(S);
    }
}

[[nodiscard]] AcquiredSlotPtr CPULeaseAllocation::tryAcquire()
{
    if (!acquirable.load(std::memory_order_relaxed))
        return {}; // shortcut to avoid unnecessary mutex locking

    std::unique_lock lock{mutex};
    if (exception)
        throw Exception(ErrorCodes::RESOURCE_ACCESS_DENIED, "CPU Resource request failed: {}", getExceptionMessage(exception, /* with_stacktrace = */ false));
    // granted > 0 implies a free slot_id (see `granted`)
    if (granted > 0)
        return acquireImpl(lock);
    return {};
}

[[nodiscard]] AcquiredSlotPtr CPULeaseAllocation::acquire()
{
    std::unique_lock lock{mutex};
    if (exception)
        throw Exception(ErrorCodes::RESOURCE_ACCESS_DENIED, "CPU Resource request failed: {}", getExceptionMessage(exception, /* with_stacktrace = */ false));
    if (threads.leased.count() == max_threads)
        return {}; // Max number of threads already acquired
    return acquireImpl(lock);
}

AcquiredSlotPtr CPULeaseAllocation::acquireImpl(std::unique_lock<std::mutex> &)
{
    ProfileEvents::increment(ProfileEvents::ConcurrencyControlSlotsAcquired);
    acquired_increment.add();
    auto slot = AcquiredSlotPtr(new Lease(std::static_pointer_cast<CPULeaseAllocation>(shared_from_this()), upscale()));
    if (requests.isNonCompeting(slot->slot_id))
        ProfileEvents::increment(ProfileEvents::ConcurrencyControlSlotsAcquiredNonCompeting);
    return slot;
}

size_t CPULeaseAllocation::upscale()
{
    ProfileEvents::increment(ProfileEvents::ConcurrencyControlUpscales);

    // New thread take one granted slot
    --granted; // Might became negative, but it is ok because we are going to allocate a slot later
    if (granted <= 0 && !exception)
        acquirable.store(false, std::memory_order_relaxed);

    for (size_t thread_num = 0; thread_num < max_threads; ++thread_num)
    {
        if (!threads.leased[thread_num])
        {
            threads.leased.set(thread_num);
            chassert(!threads.preempted[thread_num]);
            threads.enterRunning(thread_num);
            LOG_EVENT(U);
            return thread_num;
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "CPULeaseAllocation::upscale(): no free slot while granted > 0 (accounting invariant violated)");
}

void CPULeaseAllocation::downscale(size_t thread_num, bool shutdown_)
{
    if (!shutdown_)
        ProfileEvents::increment(ProfileEvents::ConcurrencyControlDownscales);

    chassert(threads.leased[thread_num]);
    threads.leased.reset(thread_num);

    if (threads.preempted[thread_num])
        threads.preempted.reset(thread_num);
    else
    {
        threads.exitRunning(thread_num);

        // We have stopped a running thread that held an acquired slot, which becomes granted
        ++granted;
        if (granted > 0 && !shutdown)
            acquirable.store(true, std::memory_order_relaxed);
    }
    LOG_EVENT(D);
}

void CPULeaseAllocation::setPreempted(size_t thread_num)
{
    ProfileEvents::increment(ProfileEvents::ConcurrencyControlPreemptions);

    // Mark the thread as preempted
    chassert(threads.leased[thread_num]);
    chassert(!threads.preempted[thread_num]);
    threads.preempted.set(thread_num);

    threads.exitRunning(thread_num);

    // Preempted thread does not hold the slot, and it becomes granted
    // Note that at this point granted is almost always negative (see consume()), so it would not lead to acquiring more threads
    ++granted;
    if (granted > 0 && !shutdown)
        acquirable.store(true, std::memory_order_relaxed);
    LOG_EVENT(P);
}

void CPULeaseAllocation::resetPreempted(size_t thread_num)
{
    // When resumed thread acquires one granted slot
    --granted;
    if (granted <= 0 && !exception)
        acquirable.store(false, std::memory_order_relaxed);

    // Mark the thread as not preempted
    chassert(threads.leased[thread_num]);
    threads.preempted.reset(thread_num);

    threads.enterRunning(thread_num);

    // Wake the thread
    threads.wake[thread_num].notify_one();
    LOG_EVENT(R);
}

void CPULeaseAllocation::resumePreempted()
{
    // `granted + parked_count` equals `allocated - running`: slots not used by a running thread
    while (granted + static_cast<Int64>(threads.parked_count) > 0)
    {
        // We are trying to wake inactive thread with lowest thread number to increase utilization of lower threads
        if (size_t thread_num = threads.preempted.find_first(); thread_num != boost::dynamic_bitset<>::npos)
            resetPreempted(thread_num);
        else
            break; // No preempted threads, we are done
    }
}

void CPULeaseAllocation::setParked(size_t thread_num)
{
    // Unlike `setPreempted`, keeps `granted`: the parked thread still holds its leased slot
    chassert(threads.isRunning(thread_num));
    threads.parked.set(thread_num);
    ++threads.parked_count;

    threads.exitRunning(thread_num);
    LOG_EVENT(K);
}

void CPULeaseAllocation::resetParked(size_t thread_num)
{
    // Keeps `granted`, as `setParked` does
    chassert(threads.parked[thread_num]);
    threads.parked.reset(thread_num);
    --threads.parked_count;

    threads.enterRunning(thread_num);
    LOG_EVENT(W);
}

bool CPULeaseAllocation::parkLease(Lease & lease)
{
    std::unique_lock lock{mutex};

    // `free` has already finished all requests; the thread stops at its next `renew`
    if (shutdown)
        return false;

    if (!settings.parking_enabled || !parking_supported)
        return false;

    const size_t thread_num = lease.slot_id;
    ProfileEvents::increment(ProfileEvents::ConcurrencyControlParks);
    parked_increment.add(1);
    acquired_increment.sub(1); // no longer an acquired running slot (mirrors renew() preemption)

    setParked(thread_num);

    // Parking reduces the request ceiling, including capacity reserved by pending requests.
    if (requests.hasEnqueued() && allocated + requests.getPendingCount() > effectiveMaxSlots())
    {
        requests.cancel(lock);
        wait_timer.reset();
        grantImpl(lock);
    }

    // Return surplus quanta to the scheduler now instead of waiting for consume() of another thread.
    while (allocated > effectiveMaxSlots())
    {
        --allocated;
        --granted;
        if (granted == 0 && !exception) // only on the transition to non-acquirable, not every decrement
            acquirable.store(false, std::memory_order_relaxed);
        requests.finish(/* return_unused = */ true);
    }

    // A preempted thread can run on the parked thread's slot
    resumePreempted();

    // Unlike preemption, there is no `on_preempt` callback: the parked thread keeps its task
    if (settings.trace_cpu_scheduling)
    {
        OpenTelemetry::SpanHolder park_span("CPU_LEASE_PARK");
        park_span.addAttribute("workload", settings.workload);
        park_span.addAttribute("lease_id", lease_id);
        park_span.addAttribute("thread_number", thread_num);
        park_span.addAttribute("allocated", allocated);
        park_span.addAttribute("running", threads.running_count);
        park_span.addAttribute("parked", threads.parked_count);
    }
    return true;
}

void CPULeaseAllocation::unparkLease(Lease & lease)
{
    std::unique_lock lock{mutex};

    const size_t thread_num = lease.slot_id;
    ProfileEvents::increment(ProfileEvents::ConcurrencyControlUnparks);
    parked_increment.sub(1);
    acquired_increment.add(1);

    resetParked(thread_num);

    if (settings.trace_cpu_scheduling)
    {
        OpenTelemetry::SpanHolder unpark_span("CPU_LEASE_UNPARK");
        unpark_span.addAttribute("workload", settings.workload);
        unpark_span.addAttribute("lease_id", lease_id);
        unpark_span.addAttribute("thread_number", thread_num);
        unpark_span.addAttribute("allocated", allocated);
        unpark_span.addAttribute("running", threads.running_count);
        unpark_span.addAttribute("parked", threads.parked_count);
    }

    // Re-request the quantum that the park gave back
    if (!shutdown && !exception)
    {
        try
        {
            while (allocated + requests.getPendingCount() < effectiveMaxSlots() && requests.canEnqueue())
            {
                if (!schedule(lock))
                    grantImpl(lock);
            }
        }
        catch (...)
        {
            // `unpark` runs in a destructor and must not throw. An enqueue failure has no
            // scheduler callback, so record it here and wake the query threads.
            setException(std::current_exception());
        }
    }
}

void CPULeaseAllocation::setException(const std::exception_ptr & ptr) noexcept
{
    if (!exception)
        exception = ptr;
    if (!shutdown)
        acquirable.store(true, std::memory_order_relaxed);

    for (auto & cv : threads.wake)
        cv.notify_one();
}

void CPULeaseAllocation::failed(const std::exception_ptr & ptr, Request * request)
{
    // This code runs in the scheduler thread, so we have to keep it fast and simple
    std::unique_lock lock{mutex};
    requests.markFailed(request);
    scheduled_increment.sub();
    wait_timer.reset();
    if (requests.hasEnqueued() && !shutdown)
        wait_timer.emplace(wait_counters->timer(ProfileEvents::ConcurrencyControlWaitMicroseconds));
    setException(ptr);

    LOG_EVENT(F);
}

void CPULeaseAllocation::grant(Request * request)
{
    // This code runs in the scheduler thread, so we have to keep it fast and simple
    std::unique_lock lock{mutex};
    requests.markGranted(request);
    scheduled_increment.sub();
    wait_timer.reset();
    if (requests.hasEnqueued() && !shutdown)
        wait_timer.emplace(wait_counters->timer(ProfileEvents::ConcurrencyControlWaitMicroseconds));
    try
    {
        grantImpl(lock);
    }
    catch (...)
    {
        // Refilling the window can fail after this request was granted. Report the
        // error to the query without letting it escape the scheduler thread.
        setException(std::current_exception());
    }
}

void CPULeaseAllocation::grantImpl(std::unique_lock<std::mutex> & lock)
{
    while (true)
    {
        if (!requests.hasGrantReady())
        {
            // Refill after canceled requests too: a parked worker must not remove
            // the last renewal that can resume the master.
            while (allocated + requests.getPendingCount() < effectiveMaxSlots() && requests.canEnqueue() && !shutdown && !exception)
            {
                if (!schedule(lock))
                    break; // Process the immediately granted non-competing request.
            }
            if (!requests.hasGrantReady())
                break;
        }
        Request & current = requests.peekNextGrant();
        if (current.state == RequestState::FAILED)
        {
            requests.advanceGrant(/* was_granted = */ false);
            continue;
        }

        chassert(current.state == RequestState::GRANTED);
        ++allocated;
        ++granted;
        if (granted > 0 && !shutdown)
            acquirable.store(true, std::memory_order_relaxed);
        LOG_EVENT(G);

        requests.advanceGrant(/* was_granted = */ true);
    }

    resumePreempted();
}

void CPULeaseAllocation::RequestChain::traceGrant(const Request & request) const
{
    if (!lease_ptr->settings.trace_cpu_scheduling)
        return;

    // Both normal grants and grants drained by `free` pass through `advanceGrant`.
    OpenTelemetry::TracingContextGuard trace_guard(*lease_ptr->trace_context);
    OpenTelemetry::SpanHolder span("CPU_LEASE_REQUEST");
    span.addAttribute("workload", lease_ptr->settings.workload);
    span.addAttribute("lease_id", lease_ptr->getLeaseId());
    span.addAttribute("request_seq", request.request_seq);
    span.addAttribute("is_master", request.is_master_slot);
    span.addAttribute("is_noncompeting", request.is_noncompeting);
    if (request.grant_time_ns >= request.enqueue_time_ns && request.enqueue_time_ns > 0)
        span.addAttribute("wait_queue_us", (request.grant_time_ns - request.enqueue_time_ns) / 1000);
}

void CPULeaseAllocation::setMax(SlotCount new_max)
{
    chassert(new_max > 0);
    std::unique_lock lock{mutex};

    // Clamp to the hard cap that all internal vectors (`requests` chain, `threads` bitsets)
    // were sized for in the constructor. Growing beyond `max_threads` is not supported.
    new_max = std::min(new_max, max_threads);
    if (new_max == current_max_slots)
        return;

    const bool growing = new_max > current_max_slots;
    current_max_slots = new_max;

    // Growth fills the pending request window for the additional capacity.
    // Shrinking only caps future requests; existing requests keep their capacity reserved.
    if (growing && !shutdown && !exception)
    {
        while (allocated + requests.getPendingCount() < effectiveMaxSlots() && requests.canEnqueue())
        {
            if (!schedule(lock))
                grantImpl(lock); // Non-competing path: grant immediately and chain.
        }
    }
}

bool CPULeaseAllocation::renew(Lease & lease)
{
    UInt64 thread_time_ns = clock_gettime_ns(CLOCK_THREAD_CPUTIME_ID);
    chassert(thread_time_ns >= lease.last_report_ns); // This is guaranteed on Linux for thread clock
    ResourceCost delta_ns = thread_time_ns - lease.last_report_ns;
    if (delta_ns < settings.report_ns)
        return true; // Not enough time passed to report
    lease.last_report_ns = thread_time_ns;

    std::optional<OpenTelemetry::SpanHolder> report_span;
    if (settings.trace_cpu_scheduling)
    {
        report_span.emplace("CPU_LEASE_REPORT");
        report_span->addAttribute("workload", settings.workload);
        report_span->addAttribute("lease_id", lease_id);
        report_span->addAttribute("thread_number", lease.slot_id);
        report_span->addAttribute("delta_ns", delta_ns);
    }

    std::unique_lock lock{mutex};

    if (exception)
        throw Exception(ErrorCodes::RESOURCE_ACCESS_DENIED, "CPU Resource request failed: {}", getExceptionMessage(exception, /* with_stacktrace = */ false));

    consume(lock, delta_ns);

    report_span.reset();

    if (shutdown) // Allocation is being destroyed, worker thread should stop
    {
        downscale(lease.slot_id, /* shutdown = */ true);
        lease.reset();
        return false;
    }

    // Check if we need to decrease number of running threads (i.e. `acquired`).
    // We want number of `acquired` slots to be less than number of `allocated` slots.
    // `granted + parked_count` equals `allocated - running`. But we allow the result `== -1` for two reasons:
    //  1. To avoid preemption of master thread just after start.
    //     `acquire()` provides acquired slot "in credit" before it's granted to avoid delay.
    //  2. To avoid preemption of the last thread and allow 100% utilization with one "background" resource request.
    //     Otherwise every lease renewal leads to preemption of the last thread.
    // When requested, but not granted resource is consumed we have to do preemption (even for master thread).
    if (granted + static_cast<Int64>(threads.parked_count) + static_cast<Int64>(requests.hasEnqueued()) < 0 || consumed_ns >= requested_ns)
    {
        // Check if preemption is needed
        size_t thread_num = lease.slot_id;
        if (thread_num == threads.last_running)
        {
            // Preemption. If we run more thread than we have slots, the last thread should wait for the next slot to be granted.
            // We only preempt the last running thread to avoid running many threads with low utilization (e.g spread 2 CPU among 10 threads).
            // It is better to run less threads, but utilize CPU better to avoid frequent context switches. This is how down-scaling works.
            setPreempted(thread_num);

            // No thread is running now, so nothing reports consumption until a grant resumes one.
            // With no running thread, preemption implies `consumed_ns >= requested_ns`: every request
            // in consumption is fully consumed, but `consume` finishes only one per report. The rest
            // would hold their slots while we wait, and the grant we wait for may need one of them.
            if (threads.running_count == 0)
                finishConsumedRequests(lock);

            std::optional<OpenTelemetry::SpanHolder> preemption_span;
            if (settings.trace_cpu_scheduling)
            {
                preemption_span.emplace("CPU_LEASE_PREEMPTION");
                preemption_span->addAttribute("workload", settings.workload);
                preemption_span->addAttribute("lease_id", lease_id);
                preemption_span->addAttribute("thread_number", thread_num);
                preemption_span->addAttribute("consumed_ns", consumed_ns);
                preemption_span->addAttribute("requested_ns", requested_ns);
                preemption_span->addAttribute("enqueued", requests.hasEnqueued());
                preemption_span->addAttribute("allocated", allocated);
                preemption_span->addAttribute("running", threads.running_count);
            }

            auto preemption_timer = CurrentThread::getProfileEvents().timer(ProfileEvents::ConcurrencyControlPreemptedMicroseconds);
            CurrentMetrics::Increment preempted_increment(CurrentMetrics::ConcurrencyControlPreempted);
            acquired_increment.sub(1);

            bool wait_succeeded = waitForGrant(lock, thread_num);
            if (!wait_succeeded || shutdown)
            {
                // Timeout or exception or shutdown - worker thread should stop
                // Only count as downscale if actually timed out, not just shutdown
                downscale(thread_num, /* shutdown = */ wait_succeeded);
                lease.reset();
                return false;
            }

            if (settings.on_resume)
                settings.on_resume(thread_num);

            if (exception) // Stop the query
                throw Exception(ErrorCodes::RESOURCE_ACCESS_DENIED, "CPU Resource request failed: {}", getExceptionMessage(exception, /* with_stacktrace = */ false));

            acquired_increment.add(1);
            // There is no need in updating lease.last_report_ns because it counts only CPU time, not waiting time
        }
    }
    return true;
}

bool CPULeaseAllocation::waitForGrant(std::unique_lock<std::mutex> & lock, size_t thread_num)
{
    auto timeout = thread_num == 0
        ? std::chrono::milliseconds::max() // Never involuntary stop the master thread - only downscale worker threads
        : settings.preemption_timeout;

    auto predicate = [this, thread_num]
    {
        return !threads.preempted[thread_num] || exception || shutdown;
    };

    // It is important to call on_preempt w/o lock to avoid deadlock due to recursive locking:
    // renew() -> ExecutorTasks::preempt() -> ExecutorTasks::finish() -> free()
    if (settings.on_preempt)
    {
        lock.unlock();
        try
        {
            settings.on_preempt(thread_num);
        }
        catch (...)
        {
            lock.lock();
            throw;
        }
        lock.lock();
    }

    if (timeout == std::chrono::milliseconds::max())
    {
        threads.wake[thread_num].wait(lock, predicate);
        return true; // Granted
    }
    else
    {
        return threads.wake[thread_num].wait_for(lock, timeout, predicate);
    }
}

void CPULeaseAllocation::consume(std::unique_lock<std::mutex> & lock, ResourceCost delta_ns)
{
    consumed_ns += delta_ns;
    if (allocated > 0 && consumed_ns >= requests.getMaxConsumed())
    {
        --allocated;
        --granted;
        if (granted <= 0 && !exception)
            acquirable.store(false, std::memory_order_relaxed);
        requests.finish();
        LOG_EVENT(C);
        if (allocated + requests.getPendingCount() < effectiveMaxSlots() && requests.canEnqueue())
        {
            if (!schedule(lock))
                grantImpl(lock);
        }
        // NOTE: we do not finish more than one request per one report to avoid stalling the pipeline for reports larger than quantum
    }
}

void CPULeaseAllocation::finishConsumedRequests(std::unique_lock<std::mutex> & lock)
{
    if (allocated == 0)
        return;

    while (allocated > 0)
    {
        chassert(consumed_ns >= requests.getMaxConsumed());
        --allocated;
        --granted;
        requests.finish();
        LOG_EVENT(C);
    }
    if (granted <= 0 && !exception)
        acquirable.store(false, std::memory_order_relaxed);

    // Ask for a slot to resume a preempted thread
    if (!requests.hasEnqueued())
    {
        if (!schedule(lock))
            grantImpl(lock);
    }
}

bool CPULeaseAllocation::schedule(std::unique_lock<std::mutex> &)
{
    if (allocated + requests.getPendingCount() >= effectiveMaxSlots() || !requests.canEnqueue() || shutdown || exception)
        return true;

    ResourceCost cost = settings.quantum_ns + std::max<ResourceCost>(0, consumed_ns - requested_ns);
    bool enqueued = requests.enqueue(cost, requested_ns + cost);
    requested_ns += cost;
    if (enqueued)
    {
        scheduled_increment.add();
        if (!wait_timer.has_value())
            wait_timer.emplace(wait_counters->timer(ProfileEvents::ConcurrencyControlWaitMicroseconds));
        LOG_EVENT(E);
        return true;
    }
    return false; // Request is noncompeting and should be granted immediately
}

void CPULeaseAllocation::release(Lease & lease)
{
    UInt64 thread_time_ns = clock_gettime_ns(CLOCK_THREAD_CPUTIME_ID);
    chassert(thread_time_ns >= lease.last_report_ns); // This is guaranteed on Linux for thread clock
    ResourceCost delta_ns = thread_time_ns - lease.last_report_ns;
    lease.last_report_ns = thread_time_ns;

    // Report the last chunk of consumed resource
    std::unique_lock lock{mutex};
    try
    {
        consume(lock, delta_ns);
    }
    catch (const Exception & e)
    {
        // `consume` may call `schedule` which may call `enqueueRequest` on a scheduler queue
        // that is being destructed (e.g. when a workload is dropped while queries are still running).
        // Since `release` is called from Lease destructor, we must not throw.
        if (e.code() != ErrorCodes::INVALID_SCHEDULER_NODE)
            throw;
    }

    // Release the slot
    downscale(lease.slot_id);
}

bool CPULeaseAllocation::isRequesting() const
{
    std::lock_guard lock{mutex};
    return requests.hasEnqueued();
}

}
