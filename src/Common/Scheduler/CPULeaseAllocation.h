#pragma once

#include <base/types.h>
#include <boost/core/noncopyable.hpp>
#include <boost/dynamic_bitset.hpp>
#include <boost/dynamic_bitset/dynamic_bitset.hpp>

#include <Common/Scheduler/ResourceLink.h>
#include <Common/Scheduler/ResourceRequest.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/ISlotControl.h>
#include <Common/Logger.h>
#include <Common/OpenTelemetryTraceContext.h>

#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <chrono>
#include <functional>

namespace DB
{

class ThreadGroup;

struct CPULeaseSettings
{
    static constexpr ResourceCost default_quantum_ns = 10'000'000;
    static constexpr ResourceCost default_report_ns = default_quantum_ns / 10;
    static constexpr std::chrono::milliseconds default_preemption_timeout = std::chrono::milliseconds(1000);

    /// Estimated cost for requests, consumption limit without renewal
    ResourceCost quantum_ns = default_quantum_ns;

    /// Minimum CPU consumption to report
    ResourceCost report_ns = default_report_ns;

    /// Timeout after which preempted thread should exit
    std::chrono::milliseconds preemption_timeout = default_preemption_timeout;

    /// Callback to be invoked when a thread is preempted
    std::function<void(size_t slot_id)> on_preempt;

    /// Callback to be invoked when a thread is resumed
    std::function<void(size_t slot_id)> on_resume;

    /// For debugging purposes, not used in production
    String workload;

    /// Park the lease during non-CPU waits (`cpu_slot_parking` server setting)
    bool parking_enabled = true;

    /// Enable OpenTelemetry tracing for CPU scheduling
    bool trace_cpu_scheduling = false;
};

class CPULeaseAllocation;
using CPULeaseAllocationPtr = std::shared_ptr<CPULeaseAllocation>;

/**
 * CPULeaseAllocation provides an ISlotAllocation implementation that
 * grants CPU "lease" slots to threads (a master slot and worker slots)
 * up to a configurable maximum. Each slot is consumed in fixed‐size
 * quanta (configurable via CPULeaseSettings) and must be periodically
 * renewed by reporting actual CPU usage. If a lease cannot be renewed
 * in time, the thread is preempted and blocks until another slot is
 * granted or a timeout occurs, in which case the thread scales down.
 *
 * Rationale:
 * `CPULeaseAllocation` incapsulates logic of query threads cooperation to make decisions regarding preemption.
 * As a group of threads, they have to:
 *  - understand that there is not enough resource (CPU nanoseconds) for all thread and decide that preemption should be done;
 *  - choose one specific thread that should be preempted (and maybe later downscaled);
 *  - choose one specific preempted thread to be woken up when more resources become available.
 * `CPULeaseAllocation` keeps lowest possible number of active threads and avoids situations
 * when 10 threads are running with 10% CPU utilization each.
 *
 * Implementation details:
 *  - Tracks leased and preempted threads using dynamic bitsets.
 *  - Sends and re‐enqueues ResourceRequest objects to the scheduler
 *    for acquiring or renewing CPU quanta. Requests are preallocated
 *    in a circular buffer and reused according to lifecycle:
 *     not-used -> enqueued -> in consumption -> not-used.
 *  - A bounded window of requests may be pending, while multiple requests
 *    can be in consumption state. Grants are processed in enqueue order.
 *  - There is no one-to-one mapping between requests and threads,
 *    instead all consumed CPU goes to the oldest request and it finishes
 *    consumption when total consumed CPU exceeds quantum.
 *  - Ensures number of active threads correspond to the number of acquired slots.
 *    with some exceptions:
 *    - Master threads is never downscaled, but can be preempted.
 *    - When resource request is done for a renewal, the thread can still run for
 *      a while without an acquired slot to avoid unnecessary preemptions.
 *  - Although master thread is never downscaled, its request follows the same logic
 *    as worker requests and lives in the same circular buffer. It has a marker meaning
 *    that is should be enqueued into its own queue (which may be the same of different
 *    from queue for worker requests).
 *  - Thread acquired though acquire() call is granted immediately (master thread)
 *    to avoid delay, request is enqueued in the background.
 *  - If consumed CPU exceeds granted and requests (not yet granted) CPU,
 *    the thread is preempted and waits for a slot to be granted.
 *  - Upon destruction, a pending request (if any) is cancelled.
 */
class CPULeaseAllocation final : public ISlotAllocation
{
private:
    friend class CPULeaseAllocationTest;

    /// Controls a cpu slot of one specific thread.
    class Lease;
    friend class Lease; // for renew() and release()
    class Lease final : public ISlotLease
    {
    public:
        explicit Lease(CPULeaseAllocationPtr && parent_, size_t slot_id_);
        ~Lease() override;
        void startConsumption() override;
        bool renew() override;
        bool park() override;
        void unpark() override;
        bool isParkingEnabled() const override;
        void reset();

    private:
        friend class CPULeaseAllocation;
        CPULeaseAllocationPtr parent; // Hold allocation to enforce destruction order
        UInt64 last_report_ns = 0; // Last time when the slot was renewed or started
    };

    /// Represents a resource request for a cpu slot.
    /// Request is send to the scheduler every time lease requires to be renewed.
    /// Multiple requests may be in flight or in consumption state.
    class Request;
    friend class Request; // for failed() and grant()

    enum class RequestState : uint8_t
    {
        FREE,        /// Not currently in use
        INFLIGHT,    /// Enqueued to the scheduler queue, waiting for callback
        GRANTED,     /// Granted by scheduler (or noncompeting), waiting for in-order processing
        FAILED,      /// Failed by scheduler, waiting to be skipped in-order
        CONSUMING,   /// Granted and currently in consumption
    };

    class Request final : public ResourceRequest
    {
    public:
        Request() = default;
        ~Request() override = default;

        /// Callback to trigger resource consumption.
        void execute() override
        {
            chassert(lease);
            lease->grant(this);
        }

        /// Callback to trigger an error in case if resource is unavailable.
        void failed(const std::exception_ptr & ptr) override
        {
            chassert(lease);
            lease->failed(ptr, this);
        }

        CPULeaseAllocation * lease = nullptr;
        ResourceCost max_consumed = 0; /// Maximum consumption value for this request before it should be finished
        bool is_master_slot = false; /// (true) master or (false) worker slot
        bool is_noncompeting = false; /// Noncompeting slot has `ResourceLink::queue == nullptr` and is granted immediately w/o scheduling
        RequestState state = RequestState::FREE;
        UInt64 enqueue_time_ns = 0;
        UInt64 grant_time_ns = 0;
        size_t request_seq = 0;
    };

public:
    /// `initial_max_slots_` is the soft ceiling on the number of slots to request from the
    /// scheduler at startup. It must be <= `max_threads_`. Pass 0 (default) for the eager
    /// behaviour where all `max_threads_` slots are requested up front. Lazy callers pass
    /// the master thread count (typically 1) and grow the ceiling later via `setMax`.
    CPULeaseAllocation(
        SlotCount max_threads_,
        ResourceLink master_link_,
        ResourceLink worker_link_,
        CPULeaseSettings settings = {},
        SlotCount initial_max_slots_ = 0);
    ~CPULeaseAllocation() override;

    /// Free all resources held by this allocation.
    void free() override;

    /// Take one already granted slot if available. Never blocks or waits for slots.
    /// Should be used before spawning worker threads for a query.
    [[nodiscard]] AcquiredSlotPtr tryAcquire() override;

    /// It either (a) takes already granted slot or (b) burrows slot (which we expect later to be granted).
    /// It never blocks or waits for slots. Should be used to acquire the master thread for a query.
    [[nodiscard]] AcquiredSlotPtr acquire() override;

    /// Raise (or lower) the soft ceiling on the number of slots to request from the scheduler.
    /// Growing the ceiling fills the pending request window for the additional capacity.
    /// Shrinking does not reclaim granted slots — it only caps the next round of scheduling.
    /// Hard-capped by `max_threads`.
    void setMax(SlotCount new_max) override;

    // For tests only. Returns true iff resource request is enqueued in the scheduler
    bool isRequesting() const override;

    /// For tracing purposes, returns unique identifier for this lease allocation.
    size_t getLeaseId() const { return lease_id; }

private:
    /// Helper to make a lease
    AcquiredSlotPtr acquireImpl(std::unique_lock<std::mutex> & lock);

    /// Registers an additional leased thread and returns its thread_num
    size_t upscale();

    /// Unregisters specified thread from leased set.
    /// ConcurrencyControlDownscales counts only a thread stopped because its preemption wait timed out:
    /// a thread stopped by shutdown, or releasing its lease when it is done, is not resource contention.
    void downscale(size_t thread_num, bool preemption_timed_out);

    /// Preempted thread set management
    void setPreempted(size_t thread_num);
    void resetPreempted(size_t thread_num);

    /// Resume preempted threads while some allocated slot is not used by a running thread.
    void resumePreempted();

    /// Park/unpark a thread for a non-CPU wait (I/O or idle). `parkLease` returns false if it did not park.
    bool parkLease(Lease & lease);
    void unparkLease(Lease & lease);

    /// Parked thread set management (mirrors setPreempted/resetPreempted)
    void setParked(size_t thread_num);
    void resetParked(size_t thread_num);

    /// Slots to request: `current_max_slots` minus parked threads, clamped at 0
    SlotCount effectiveMaxSlots() const
    {
        return threads.parked_count >= current_max_slots ? 0 : current_max_slots - threads.parked_count;
    }

    /// Resource request failed.
    void failed(const std::exception_ptr & ptr, Request * request);

    /// Record a scheduler error and wake query threads. Requires `mutex` to be held.
    void setException(const std::exception_ptr & ptr) noexcept;

    /// Grant a slot and enqueue another resource request if necessary.
    void grant(Request * request);
    void grantImpl(std::unique_lock<std::mutex> & lock);

    /// Report real CPU consumption by a thread.
    /// Returns true if renewal has been successful,
    /// otherwise the thread should be stopped (timeout during lease renewal).
    bool renew(Lease & lease);

    /// Preemption. Block CPU consumption: waits for a slot to be granted to this thread.
    bool waitForGrant(std::unique_lock<std::mutex> & lock, size_t thread_num);

    /// Accounts consumed resource
    void consume(std::unique_lock<std::mutex> & lock, ResourceCost delta_ns);

    /// Finishes every request in consumption state. Used when the last running thread is preempted:
    /// the requests are fully consumed, and no thread would report consumption to finish them.
    void finishConsumedRequests(std::unique_lock<std::mutex> & lock);

    /// Enqueue a resource request to the scheduler if necessary.
    /// Returns true if request is enqueued, false if it is noncompeting and should be granted immediately.
    bool schedule(std::unique_lock<std::mutex> & lock);

    /// Thread stops and completely releases its lease.
    void release(Lease & lease);

    /// Configuration
    const SlotCount max_threads; /// Max number of threads (and allocated slots)
    const CPULeaseSettings settings;
    /// Parking gives back the oldest request, which may be a master or a worker one,
    /// so it requires the master and worker threads to use the same resource
    const bool parking_supported;
    LoggerPtr log;

    /// Protects all the fields below
    mutable std::mutex mutex;

    /// Concurrency control (for interaction with consuming threads)
    /// Every thread could be considered as a finite state machine w/states:
    ///  * released: lease object was not created or was destructed, has no CPU slot
    ///  * running: lease object owns a CPU slot
    ///  * preempted: lease object does not own a CPU slot
    ///  * parked: lease object does not own a CPU slot (thread voluntarily entered a non-CPU wait: I/O or idle)
    /// Possible transitions:
    ///  * released -> running: initial acquire() or tryAcquire() call
    ///    - thread starts execution
    ///  * running -> preempted: acquired slot was taken away during renew() and lease waits for another granted slot
    ///    - thread execution is blocked
    ///  * preempted -> running: newly granted slot was provided to lease
    ///    - thread execution is unblocked
    ///  * preempted -> released: timeout during renew() preemption wait - lease expired
    ///    - renew() returns false and thread should stop itself
    ///  * running -> released: lease destruction and release() of its acquired slot
    ///    - thread execution stop voluntary (query is done/aborted/canceled)
    ///  * running -> parked: thread enters a non-CPU wait via park() and releases its slot
    ///    - thread execution continues (doing I/O or waiting for a task), not blocked on the scheduler
    ///  * parked -> running: thread leaves the wait via unpark() and borrows a slot back
    ///    - thread execution resumes
    /// IMPORTANT: `CPULeaseAllocation` does not provide one-to-one a mapping between slots and threads because
    /// IMPORTANT: a thread does not have an associated slot during preemption. On resuming, it gets a new slot.
    struct Threads
    {
        explicit Threads(size_t max_threads_)
            : leased(max_threads_)
            , preempted(max_threads_)
            , parked(max_threads_)
            , wake(max_threads_)
        {}
        boost::dynamic_bitset<> leased; /// Thread lease object status bitmask (0=released; 1=preempted|parked|running)
        boost::dynamic_bitset<> preempted; /// Preempted threads bitmask (0=running|parked|released; 1=preempted)
        boost::dynamic_bitset<> parked; /// Parked threads bitmask (0=running|preempted|released; 1=parked)
        std::vector<std::condition_variable> wake; /// To wake specific preempted thread

        /// A thread is "running" (holds a slot and is on CPU) iff leased and neither preempted nor parked.
        [[nodiscard]] bool isRunning(size_t thread_num) const { return leased[thread_num] && !preempted[thread_num] && !parked[thread_num]; }

        /// Update running_count/last_running after the leased/preempted/parked bits are set
        void enterRunning(size_t thread_num)
        {
            if (++running_count == 1)
                last_running = thread_num;
            else
                last_running = std::max(last_running, thread_num);
        }
        void exitRunning(size_t thread_num)
        {
            --running_count;
            if (last_running == thread_num)
            {
                /// Scan down for the next running thread, `npos` if there is none.
                last_running = boost::dynamic_bitset<>::npos;
                for (size_t next = thread_num; next > 0;)
                {
                    --next;
                    if (isRunning(next))
                    {
                        last_running = next;
                        break;
                    }
                }
            }
        }

        // For optimization (could be computed based on leased, preempted and parked fields)
        size_t running_count = 0; /// Number of currently running threads (leased & !preempted & !parked)
        size_t last_running = boost::dynamic_bitset<>::npos; /// Highest thread num of a running threads
        size_t parked_count = 0; /// Number of currently parked threads (count of set bits in `parked`)
    } threads;

    /// Resource accounting
    std::atomic_bool acquirable{false}; // Tracks `(granted > 0 || exception) && !shutdown` value that could be read w/o locking mutex
    SlotCount allocated = 0; /// Current number of allocated (granted and acquired) slots
    /// Allocated but not acquired slots; the invariant is `granted == allocated - leased.count()`.
    /// May be negative (a thread borrows a slot before it is granted). Because `allocated <= max_threads`,
    /// `granted > 0` implies a free slot_id exists, which `upscale()` relies on.
    Int64 granted = 0;
    ResourceCost consumed_ns = 0; /// Real consumption accumulated from renew() calls
    ResourceCost requested_ns = 0; /// CPU credit requested from the scheduler, excluding canceled and returned credit

    /// Soft ceiling on the number of slots to request from the scheduler. Initialised
    /// from the constructor's `initial_max_slots_` argument (or `max_threads` for the
    /// eager default). Raised/lowered at runtime by `setMax`. `schedule()` stops issuing
    /// new requests once `allocated >= current_max_slots`.
    SlotCount current_max_slots = 0;

    /// Scheduling control (for interaction with resource scheduler)
    /// A size-limited cyclic buffer of requests that are sent to the scheduler.
    /// It may contain:
    ///  - from 0 up to `max_threads` requests in "consuming" state (i.e. allocated by the scheduler);
    ///  - a bounded window of pending requests, including out-of-order grants;
    /// RATIONALE:
    /// The scheduler works with is a ResourceRequest. Old non-preemptive `CPUSlotsAllocation` has one-to-one mapping with a CPU slot.
    /// But `CPULeaseAllocation` interact with the scheduler more intensively. Every consumed quantum (10ms) is reported to the scheduler.
    /// We want interaction to be as reactive as possible to minimize scheduling latencies.
    /// So instead of having one request for every thread, we have a chain (cyclic buffer) of requests.
    /// Newly granted requests are added to the `head`, while current consumption of ALL threads goes to the `tail` request.
    /// Whenever the tail request exhausts its quantum, it is immediately communicated to the scheduler.
    /// This allows unreported consumption to be limited by one quantum, which is important for scheduling latency and fairness.
    /// Also, the described logic is required to avoid "bursts" when all quanta for all threads are exhausted simultaneously, and the query is stuck because it no longer has preallocated resources.
    /// So, decoupling threads from resource requests is necessary to provide a stable, burst-less flow of requests from the query to the scheduler.
    /// NOTE: The number of running threads may not be equal to the number of requests in "consuming" state,
    /// because we allow a thread to run while corresponding request is enqueued, but not yet granted (see renew() method).
    class RequestChain
    {
    public:
        static constexpr size_t max_inflight_requests = 4;

        RequestChain(CPULeaseAllocation * lease, size_t max_threads_, ResourceLink master_link_, ResourceLink worker_link_);
        void finish(bool return_unused = false);
        bool enqueue(ResourceCost cost, ResourceCost requested_ns_);
        void cancel(std::unique_lock<std::mutex> & lock);
        void markGranted(Request * request);
        void markFailed(Request * request);
        [[nodiscard]] bool hasGrantReady() const { return next_grant->state == RequestState::GRANTED || next_grant->state == RequestState::FAILED; }
        Request & peekNextGrant() { return *next_grant; }
        void advanceGrant(bool was_granted)
        {
            chassert(pending_count > 0);
            if (next_grant->is_master_slot)
                master_pending = false;
            if (was_granted)
                traceGrant(*next_grant);
            --pending_count;
            next_grant->state = was_granted ? RequestState::CONSUMING : RequestState::FREE;
            next_grant = next(next_grant);
        }
        [[nodiscard]] ResourceCost getMaxConsumed() const;
        [[nodiscard]] bool hasEnqueued() const { return enqueued_count > 0; }
        [[nodiscard]] bool canEnqueue() const
        {
            return cancelers == 0 && pending_count < max_inflight_requests && next_enqueue->state == RequestState::FREE
                && (!master_pending || master_link == worker_link);
        }
        [[nodiscard]] size_t getPendingCount() const { return pending_count; }
        [[nodiscard]] bool isNonCompeting(size_t slot_id) const { return !(slot_id == 0 ? master_link.queue : worker_link.queue); }

    private:
        void traceGrant(const Request & request) const;
        void removeCredit(const Request & request, ResourceCost amount);

        using Requests = std::vector<Request>;
        template <typename It>
        [[nodiscard]] It next(It it) const
        {
            ++it;
            if (it == requests.end())
                it -= requests.size();
            return it;
        }

        CPULeaseAllocation * lease_ptr = nullptr;
        // Configuration
        const ResourceLink master_link; /// Resource link to use for master thread resource requests
        const ResourceLink worker_link; /// Resource link to use for worker threads resource requests

        // Current state
        Requests requests; /// Circular buffer of requests per every slot
        Requests::iterator next_enqueue; /// Next request to be enqueued
        Requests::iterator next_grant; /// Next request to be granted
        Requests::iterator tail; /// Next request to be finished
        size_t enqueued_count = 0; /// Number of requests currently enqueued to the scheduler
        size_t pending_count = 0; /// Enqueued requests plus callbacks waiting for in-order processing
        bool request_master_slot = true; /// The next request should use (true) master_link or (false) worker_link
        bool master_pending = false; /// Separate worker resources must wait for the master grant
        size_t request_seq_counter = 0;

        // Several parking threads may wait in `cancel` at once.
        std::condition_variable cancel_cv;
        size_t cancelers = 0; /// Blocks refilling while any cancellation releases the lease mutex
    } requests;

    std::exception_ptr exception; /// Exception from the scheduler
    bool shutdown = false; /// True if the destructor is called and we should stop scheduling

    /// Introspection
    CurrentMetrics::Increment acquired_increment;
    CurrentMetrics::Increment scheduled_increment;
    /// Current number of threads parked for a non-CPU wait
    CurrentMetrics::Increment parked_increment;
    /// Stable counters for wait_timer. We cannot use CurrentThread::getProfileEvents() in
    /// schedule() because it returns the calling thread's counters, which may be destroyed
    /// before the timer is flushed — storing a Timer with a dangling Counters& causes UAF.
    /// The ThreadGroupPtr keeps the ThreadGroup (and its performance_counters) alive.
    /// Declared before wait_timer so the owner outlives the timer during member destruction.
    std::shared_ptr<ThreadGroup> wait_thread_group;
    ProfileEvents::Counters * wait_counters = &ProfileEvents::global_counters;
    std::optional<ProfileEvents::Timer> wait_timer;
    std::optional<OpenTelemetry::TracingContextOnThread> trace_context; /// Query context for scheduler callbacks
    const size_t lease_id; /// Unique identifier for this lease allocation, used for tracing
    static std::atomic<size_t> lease_counter;
};

}
