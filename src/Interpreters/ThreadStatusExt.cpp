#include <memory>
#include <mutex>
#include <Common/OSThreadNiceValue.h>
#include <Common/Jemalloc.h>
#include <Common/ThreadStatus.h>
#include <Common/maskURIPassword.h>

#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/ProfileTraces.h>
#include <Interpreters/QueryThreadLog.h>
#include <Interpreters/QueryViewsLog.h>
#include <Interpreters/TraceCollector.h>
#include <Parsers/queryNormalization.h>
#include <base/errnoToString.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTracker.h>
#include <Common/formatReadable.h>
#include <Common/ProfileEvents.h>
#include <Common/QueryProfiler.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/SignalUnsafeMutationGuard.h>
#include <Common/ThreadProfileEvents.h>
#include <Common/VariableContext.h>
#include <Common/logger_useful.h>
#include <Common/noexcept_scope.h>
#include <Common/setThreadName.h>

#if defined(OS_LINUX)
#   include <sys/time.h>
#   include <sys/resource.h>
#endif


/// Implement some methods of ThreadStatus and CurrentThread here to avoid extra linking dependencies in clickhouse_common_io
/// TODO It doesn't make sense.

namespace DB
{
namespace FailPoints
{
    extern const char attach_to_group_failure[];
}

namespace Setting
{
    extern const SettingsBool calculate_text_stack_trace;
    extern const SettingsBool enable_job_stack_trace;
    extern const SettingsBool log_queries;
    extern const SettingsMilliseconds log_queries_min_query_duration_ms;
    extern const SettingsBool log_profile_events;
    extern const SettingsUInt64 log_queries_cut_to_length;
    extern const SettingsBool log_query_threads;
    extern const SettingsUInt64 max_untracked_memory;
    extern const SettingsUInt64 memory_overcommit_ratio_denominator;
    extern const SettingsFloat memory_profiler_sample_probability;
    extern const SettingsUInt64 memory_profiler_sample_min_allocation_size;
    extern const SettingsUInt64 memory_profiler_sample_max_allocation_size;
    extern const SettingsUInt64 memory_profiler_step;
    extern const SettingsFloat memory_tracker_fault_probability;
    extern const SettingsBool metrics_perf_events_enabled;
    extern const SettingsString metrics_perf_events_list;
    extern const SettingsUInt64 query_profiler_cpu_time_period_ns;
    extern const SettingsUInt64 query_profiler_real_time_period_ns;
    extern const SettingsBool jemalloc_enable_profiler;
    extern const SettingsBool jemalloc_collect_profile_samples_in_trace_log;
    extern const SettingsInt32 os_threads_nice_value_query;
    extern const SettingsInt32 os_threads_nice_value_materialized_view;
}

namespace ServerSetting
{
    extern const ServerSettingsInt32 os_threads_nice_value_merge_mutate;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
}

void configureMemoryTrackerFromSettings(bool has_trace_collector, MemoryTracker & memory_tracker, const Settings & settings)
{
    if (has_trace_collector)
    {
        memory_tracker.setProfilerStep(settings[Setting::memory_profiler_step]);
        /// Only push the query-level sample settings when the user actually changed them from the
        /// default; otherwise leave the group tracker at -1 so `getResolvedSampleConfig` falls
        /// through to `total_memory_tracker_sample_probability`.
        if (settings[Setting::memory_profiler_sample_probability].changed)
            memory_tracker.setSampleProbability(static_cast<double>(settings[Setting::memory_profiler_sample_probability]));
        if (settings[Setting::memory_profiler_sample_min_allocation_size].changed)
            memory_tracker.setSampleMinAllocationSize(settings[Setting::memory_profiler_sample_min_allocation_size]);
        if (settings[Setting::memory_profiler_sample_max_allocation_size].changed)
            memory_tracker.setSampleMaxAllocationSize(settings[Setting::memory_profiler_sample_max_allocation_size]);
    }

    if (settings[Setting::memory_tracker_fault_probability] > 0.0f)
        memory_tracker.setFaultProbability(static_cast<double>(settings[Setting::memory_tracker_fault_probability]));

    memory_tracker.setSoftLimit(static_cast<Int64>(
        std::min<UInt64>(settings[Setting::memory_overcommit_ratio_denominator], std::numeric_limits<Int64>::max())));
}

ThreadGroup::ThreadGroup(ContextPtr query_context_, Int32 os_threads_nice_value_, FatalErrorCallback fatal_error_callback_)
    : master_thread_id(CurrentThread::get().thread_id)
    , query_context(query_context_)
    , global_context(query_context_->getGlobalContext())
    , fatal_error_callback(fatal_error_callback_)
    , os_threads_nice_value(os_threads_nice_value_)
{
    shared_data.query_is_canceled_predicate = [this] () -> bool {
            if (auto context_locked = query_context.lock())
            {
                return context_locked->isCurrentQueryKilled();
            }
            return false;
    };
    shared_data.throw_if_query_canceled_predicate = [this] ()
    {
        if (auto context_locked = query_context.lock())
        {
            if (auto elem = context_locked->getProcessListElementSafe())
                elem->throwIfKilled();
        }
    };
}

ThreadGroup::ThreadGroup(const ContextWeakPtr & global_context_)
    : master_thread_id(CurrentThread::get().thread_id)
    , global_context(global_context_)
    , with_query_context(false)
    , os_threads_nice_value(0)
    , memory_tracker(&total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor*/ false)
{
}

// c-tor for methods createForMaterializedView, createForExplainAnalyze and createWithoutQueryMemoryTracker
ThreadGroup::ThreadGroup(ThreadGroupPtr parent_thread_group, bool charge_memory_to_parent)
    : parent(std::move(parent_thread_group))
    , master_thread_id(parent->master_thread_id)
    , query_context(parent->query_context)
    , global_context(parent->global_context)
    , with_query_context(parent->with_query_context)
    , fatal_error_callback(parent->fatal_error_callback)
    , os_threads_nice_value(parent->os_threads_nice_value)
    , performance_counters(VariableContext::Process, &parent->performance_counters)
    , memory_tracker(
          charge_memory_to_parent ? &parent->memory_tracker : &total_memory_tracker,
          VariableContext::Process,
          /*log_peak_memory_usage_in_destructor*/ false)
    , shared_data(parent->getSharedData())
{
    /// Mirror the memory-tracker parent so a nested group's monitor escalates against the outer query.
    memory_pressure_monitor.setParent(parent->memory_pressure_monitor);
}

ThreadGroup::ThreadGroup(ContextPtr query_context_, ThreadGroupPtr parent_thread_group)
    : parent(std::move(parent_thread_group))
    , master_thread_id(CurrentThread::get().thread_id)
    , query_context(query_context_)
    , global_context(query_context_->getGlobalContext())
    , fatal_error_callback(parent->fatal_error_callback)
    , os_threads_nice_value(parent->os_threads_nice_value)
    , performance_counters(VariableContext::Process, &parent->performance_counters)
    , memory_tracker(&parent->memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor*/ false)
{
    /// Mirror the memory-tracker parent so a nested group's monitor escalates against the outer query.
    memory_pressure_monitor.setParent(parent->memory_pressure_monitor);

    shared_data.query_is_canceled_predicate = [this] () -> bool {
        if (auto context_locked = query_context.lock())
        {
            return context_locked->isCurrentQueryKilled();
        }
        return false;
    };
    shared_data.throw_if_query_canceled_predicate = [this] ()
    {
        if (auto context_locked = query_context.lock())
        {
            if (auto elem = context_locked->getProcessListElementSafe())
                elem->throwIfKilled();
        }
    };
}

std::vector<UInt64> ThreadGroup::getInvolvedThreadIds() const
{
    std::vector<UInt64> res;

    {
        std::lock_guard lock(mutex);
        res.assign(thread_ids.begin(), thread_ids.end());
    }

    return res;
}

size_t ThreadGroup::getPeakThreadsUsage() const
{
    std::lock_guard lock(mutex);
    return peak_threads_usage;
}

UInt64 ThreadGroup::getGroupElapsedMs() const
{
    std::lock_guard lock(mutex);
    return elapsed_group_ms;
}

void ThreadGroup::setQueryCancellationPredicates(QueryIsCanceledPredicate is_canceled, ThrowIfQueryCanceledPredicate throw_if_canceled)
{
    std::lock_guard lock(mutex);
    shared_data.query_is_canceled_predicate = std::move(is_canceled);
    shared_data.throw_if_query_canceled_predicate = std::move(throw_if_canceled);
}

void ThreadGroup::linkThread(UInt64 thread_id)
{
    std::lock_guard lock(mutex);
    thread_ids.insert(thread_id);

    if (active_thread_count == 0)
        effective_group_stopwatch.restart();

    ++active_thread_count;
    peak_threads_usage = std::max(peak_threads_usage, active_thread_count);
}

void ThreadGroup::unlinkThread()
{
    std::lock_guard lock(mutex);
    chassert(active_thread_count > 0);
    --active_thread_count;

    if (active_thread_count == 0)
        elapsed_group_ms += effective_group_stopwatch.elapsedMilliseconds();
}

ThreadGroupPtr ThreadGroup::createForQuery(ContextPtr query_context_, std::function<void()> fatal_error_callback_)
{
    const Int32 os_threads_nice_value = query_context_->getSettingsRef()[Setting::os_threads_nice_value_query];
    auto group = std::make_shared<ThreadGroup>(query_context_, os_threads_nice_value, std::move(fatal_error_callback_));
    group->memory_tracker.setDescription("Query");
    return group;
}

ThreadGroup::~ThreadGroup()
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    if (Int64 drift = memory_tracker.unexpectedDrift())
    {
        /// Debug, not warning: some sites still drift (e.g. pooled connections) and must be fixed before raising it.
        LOG_DEBUG(
            getLogger("ThreadGroup"),
            "{} ended {} {} (`{}`): it allocated memory that outlives it, which should be accounted where it belongs, "
            "or memory it never allocated was freed against it. Mark it with `setDriftExpected` if it is intended.",
            memory_tracker.getDescription() ? memory_tracker.getDescription() : "A task",
            drift > 0 ? "still holding" : "over-credited by",
            ReadableSize(std::abs(drift)),
            shared_data.query_for_logs);
    }
#endif
}

ThreadGroupPtr ThreadGroup::create(ContextPtr context, Int32 os_threads_nice_value)
{
    auto group = std::make_shared<ThreadGroup>(context, os_threads_nice_value);

    /// However settings from storage context have to be applied
    const Settings & settings = context->getSettingsRef();
    configureMemoryTrackerFromSettings(context->hasTraceCollector(), group->memory_tracker, settings);
    return group;
}

ThreadGroupPtr ThreadGroup::createForMergeMutate(ContextPtr storage_context, ThreadGroupPtr query_thread_group)
{
    const Int32 os_threads_nice_value = storage_context->getServerSettings()[ServerSetting::os_threads_nice_value_merge_mutate];
    auto group = create(storage_context, os_threads_nice_value);
    group->memory_tracker.setDescription("Background process (mutate/merge)");
    group->memory_tracker.setParent(&background_memory_tracker);
    if (query_thread_group)
    {
        group->performance_counters.setParent(&query_thread_group->performance_counters);
        group->parent = std::move(query_thread_group);
    }
    return group;
}

ThreadGroupPtr ThreadGroup::createForMaterializedView(ContextPtr context)
{
    ThreadGroupPtr res_group;
    if (auto current_group = CurrentThread::getGroup())
    {
        res_group = ThreadGroupPtr(new ThreadGroup(current_group));
    }
    else
    {
        const Int32 os_threads_nice_value = context->getSettingsRef()[Setting::os_threads_nice_value_materialized_view];
        res_group = create(context, os_threads_nice_value);
    }
    res_group->memory_tracker.setDescription("MaterializeView");
    return res_group;
}

ThreadGroupPtr ThreadGroup::createWithoutQueryMemoryTracker(ThreadGroupPtr parent_thread_group)
{
    return ThreadGroupPtr(new ThreadGroup(std::move(parent_thread_group), /*charge_memory_to_parent=*/ false));
}

ThreadGroupPtr ThreadGroup::createWithoutQueryContext(ContextPtr global_context_)
{
    return ThreadGroupPtr(new ThreadGroup(ContextWeakPtr(global_context_->getGlobalContext())));
}

ThreadGroupPtr ThreadGroup::createForExplainAnalyze(ThreadGroupPtr parent_thread_group)
{
    return ThreadGroupPtr(new ThreadGroup(parent_thread_group));
}

ThreadGroupPtr ThreadGroup::createWithQueryContext(ContextPtr query_context_, ThreadGroupPtr parent_thread_group)
{
    return ThreadGroupPtr(new ThreadGroup(query_context_, std::move(parent_thread_group)));
}

ThreadGroupPtr ThreadGroup::createForFlushAsyncInsertQueue(ContextPtr context, ThreadGroupPtr parent_thread_group)
{
    auto res_group = ThreadGroupPtr(new ThreadGroup(context, parent_thread_group));
    res_group->memory_tracker.setDescription("FlushAsyncInsertQueue");
    return res_group;
}

void ThreadGroup::attachQueryForLog(const String & query_, UInt64 normalized_hash)
{
    auto hash = normalized_hash ? normalized_hash : normalizedQueryHash(query_, false);

    std::lock_guard lock(mutex);
    shared_data.query_for_logs = query_;
    shared_data.normalized_query_hash = hash;
}

void ThreadStatus::attachQueryForLog(const String & query_)
{
    local_data.query_for_logs = query_;
    local_data.normalized_query_hash = normalizedQueryHash(query_, false);

    if (!thread_group)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No thread group attached to the thread {}", thread_id);

    thread_group->attachQueryForLog(local_data.query_for_logs, local_data.normalized_query_hash);
}

void ThreadGroup::attachQuerySecrets(std::shared_ptr<const QuerySecrets> secrets)
{
    std::lock_guard lock(mutex);
    shared_data.query_secrets = std::move(secrets);
}

void ThreadStatus::attachQuerySecrets(const Strings & secrets)
{
    if (secrets.empty())
        return;

    /// A nested query adds to the values of the query it runs in, which its messages are part of.
    Strings all_values;
    if (local_data.query_secrets)
        all_values = local_data.query_secrets->getValues();
    all_values.insert(all_values.end(), secrets.begin(), secrets.end());
    auto all_secrets = std::make_shared<const QuerySecrets>(std::move(all_values));
    local_data.query_secrets = all_secrets;

    if (thread_group)
        thread_group->attachQuerySecrets(std::move(all_secrets));
}

void ThreadGroup::attachInternalProfileEventsQueue(const InternalProfileEventsQueuePtr & profile_queue)
{
    std::lock_guard lock(mutex);
    shared_data.profile_queue_ptr = profile_queue;
}

void ThreadStatus::attachInternalProfileEventsQueue(const InternalProfileEventsQueuePtr & profile_queue)
{
    if (!thread_group)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No thread group attached to the thread {}", thread_id);

    local_data.profile_queue_ptr = profile_queue;
    thread_group->attachInternalProfileEventsQueue(profile_queue);
}

void CurrentThread::attachInternalProfileEventsQueue(const InternalProfileEventsQueuePtr & queue)
{
    if (unlikely(!current_thread))
        return;
    current_thread->attachInternalProfileEventsQueue(queue);
}

void ThreadGroup::attachInternalProfileTracesQueue(const InternalProfileTracesQueuePtr & queue)
{
    std::lock_guard lock(mutex);
    shared_data.profile_traces_queue = queue;
    shared_data.profile_traces_id = queue ? queue->getId() : 0;
}

void ThreadStatus::attachInternalProfileTracesQueue(const InternalProfileTracesQueuePtr & queue)
{
    if (!thread_group)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No thread group attached to the thread {}", thread_id);

    local_data.profile_traces_queue = queue;
    local_data.profile_traces_id = queue ? queue->getId() : 0;
    profile_traces_id.store(local_data.profile_traces_id, std::memory_order_relaxed);
    thread_group->attachInternalProfileTracesQueue(queue);
}

InternalProfileTracesQueuePtr ThreadStatus::getInternalProfileTracesQueue() const
{
    return local_data.profile_traces_queue.lock();
}

void CurrentThread::attachInternalProfileTracesQueue(const InternalProfileTracesQueuePtr & queue)
{
    if (current_thread)
        current_thread->attachInternalProfileTracesQueue(queue);
}

InternalProfileTracesQueuePtr CurrentThread::getInternalProfileTracesQueue()
{
    return current_thread ? current_thread->getInternalProfileTracesQueue() : nullptr;
}

void CurrentThread::attachQuerySecrets(const Strings & secrets)
{
    if (unlikely(!current_thread))
        return;
    current_thread->attachQuerySecrets(secrets);
}

void CurrentThread::attachQueryForLog(const String & query_)
{
    if (unlikely(!current_thread))
        return;
    current_thread->attachQueryForLog(query_);
}

void ThreadStatus::applyGlobalSettings()
{
    /// Runs on every attach (after memory_tracker is parented to the group), so non-query threads
    /// still pick up total_memory_tracker_sample_probability; query threads refine it in applyQuerySettings.
    resolveMemorySampleConfig();

    auto global_context_ptr = global_context.lock();
    if (!global_context_ptr)
        return;

    const Settings & settings = global_context_ptr->getSettingsRef();

    DB::Exception::enable_job_stack_trace = settings[Setting::enable_job_stack_trace];
}

void ThreadStatus::applyQuerySettings()
{
    auto query_context_ptr = query_context.lock();
    if (!query_context_ptr)
        return;

    const Settings & settings = query_context_ptr->getSettingsRef();

    DB::Exception::enable_job_stack_trace = settings[Setting::enable_job_stack_trace];

#if !defined(OS_WINDOWS)
    if (boundToOSThread())
        initQueryProfiler();
#endif

    untracked_memory_limit = settings[Setting::max_untracked_memory];
    if (settings[Setting::memory_profiler_step] && settings[Setting::memory_profiler_step] < static_cast<UInt64>(untracked_memory_limit))
        untracked_memory_limit = settings[Setting::memory_profiler_step];

    /// Populate the cache from authoritative query settings; on the initiator this runs before ProcessList::insert, on workers after (idempotent)
    /// (we cannot do this for all threads, even though it is no-op, since it is a data-race)
    if (thread_group->master_thread_id == thread_id)
        configureMemoryTrackerFromSettings(query_context_ptr->hasTraceCollector(), thread_group->memory_tracker, settings);
    resolveMemorySampleConfig();

#if USE_JEMALLOC
    /// Both settings are state of the OS thread, which the fibers that run on it share and a fiber may leave
    /// for another thread. So fibers do not get them, as they do not get the query profiler above.
    if (boundToOSThread())
    {
        if (settings[Setting::jemalloc_enable_profiler])
        {
            jemalloc_profiler_enabled = true;
            Jemalloc::getThreadProfileActiveMib().setValue(true);
        }

        if (settings[Setting::jemalloc_collect_profile_samples_in_trace_log])
            Jemalloc::setCollectLocalProfileSamplesInTraceLog(true);
    }
#endif
}

void ThreadStatus::attachToGroupImpl(const ThreadGroupPtr & thread_group_)
{
    thread_attach_time.setUp();

    if (boundToOSThread())
        thread_group_->linkThread(thread_id);
    thread_group = thread_group_;
    try
    {
        /// Lives as long as the thread, not the query that happened to attach first, so it is created before the
        /// tracker is reparented. A blocker here would flush the bytes allocated since the reparent into the group.
        if (boundToOSThread() && !taskstats)
        {
            try
            {
                taskstats = TasksStatsCounters::create(thread_id);
            }
            catch (...)
            {
                tryLogCurrentException(log);
            }
        }

        /// Set before the tracker and the sample config below route the thread's traces to the query.
        if (auto query_context_ptr = thread_group->query_context.lock())
        {
            SignalUnsafeMutationGuard guard(is_query_id_usable);
            query_id = query_context_ptr->getCurrentQueryId();
        }

        /// Reparenting the memory tracker flushes the untracked balance the thread carried in, so the
        /// counters must be reparented after it, or those bytes are reported as this group's.
        memory_tracker.setParent(&thread_group->memory_tracker);
        performance_counters.setParent(&thread_group->performance_counters);

        query_context = thread_group->query_context;
        global_context = thread_group->global_context;

        fatal_error_callback = thread_group->fatal_error_callback;

        local_data = thread_group->getSharedData();
        profile_traces_id.store(local_data.profile_traces_id, std::memory_order_relaxed);

        applyGlobalSettings();
        applyQuerySettings();

        fiu_do_on(FailPoints::attach_to_group_failure,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in attachToGroupImpl");
        });

        if (boundToOSThread())
            initPerformanceCounters();

        if (boundToOSThread() && thread_group->os_threads_nice_value != 0)
        {
            OSThreadNiceValue::set(thread_group->os_threads_nice_value);
        }
    }
    catch (...)
    {
        detachFromGroup();
        throw;
    }
}

void ThreadStatus::detachFromGroup()
{
    if (!thread_group)
        return;

    profile_traces_id.store(0, std::memory_order_relaxed);

    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    /// flush untracked memory before resetting memory_tracker parent
    flushUntrackedMemory();

    if (boundToOSThread())
    {
#if !defined(OS_WINDOWS)
        if (thread_group->with_query_context)
            finalizeQueryProfiler();
#endif
        finalizePerformanceCounters();
    }

    performance_counters.setParent(&ProfileEvents::global_counters);

    /// Freed while the tracker still points at the query, so that e.g. the query text for logs is not left charged to it.
    query_context.reset();
    local_data = {};
    fatal_error_callback = {};

    memory_tracker.reset();
    /// Extract MemoryTracker out from query and user context
    memory_tracker.setParent(&total_memory_tracker);
    /// Refresh the cache for the new parent so the detached thread honors
    /// total_memory_tracker_sample_probability rather than the query's stale config.
    resolveMemorySampleConfig();

    if (boundToOSThread())
        thread_group->unlinkThread();

    if (boundToOSThread() && thread_group->os_threads_nice_value != 0)
    {
        OSThreadNiceValue::set(0);
    }

    thread_group.reset();

#if USE_JEMALLOC
    /// A fiber did not set them in `applyQuerySettings`, and must not reset them for the OS thread it runs on.
    if (boundToOSThread())
    {
        if (std::exchange(jemalloc_profiler_enabled, false))
        {
            /// `prof.thread_active_init` / `thread.prof.active` are only available on jemalloc builds
            /// with `JEMALLOC_PROF`. If either MIB is unavailable, the matching `setValue`/`getValue`
            /// in `MibCache` is a no-op / would assert, so route the read through `tryGetValue` and
            /// skip the per-thread reset entirely on builds without prof.
            if (bool thread_active_init = false; Jemalloc::getThreadProfileInitMib().tryGetValue(thread_active_init))
                Jemalloc::getThreadProfileActiveMib().setValue(thread_active_init);
        }
        Jemalloc::setCollectLocalProfileSamplesInTraceLog(false);
    }
#endif

    /// Last: memory and jemalloc samples taken above still belong to the query.
    clearQueryId();
}

void ThreadStatus::attachToGroup(const ThreadGroupPtr & thread_group_, bool check_detached)
{
    if (thread_group && check_detached)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't attach query to the thread, it is already attached");

    if (!thread_group_)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to attach to nullptr thread group");

    if (thread_group)
        return;

    deleter = [this] () { detachFromGroup(); };
    attachToGroupImpl(thread_group_);
}

ProfileEvents::Counters * ThreadStatus::attachProfileCountersScope(ProfileEvents::Counters * performance_counters_scope)
{
    ProfileEvents::Counters * prev_counters = current_performance_counters;

    if (current_performance_counters == performance_counters_scope)
        /// Allow to attach the same scope multiple times
        return prev_counters;

    /// Avoid cycles when exiting local scope and attaching back to current thread counters
    if (performance_counters_scope != &performance_counters)
        performance_counters_scope->setParent(&performance_counters);

    current_performance_counters = performance_counters_scope;

    return prev_counters;
}

void ThreadStatus::TimePoint::setUp()
{
    point = std::chrono::system_clock::now();
}

UInt64 ThreadStatus::TimePoint::nanoseconds() const
{
    return timeInNanoseconds(point);
}

UInt64 ThreadStatus::TimePoint::microseconds() const
{
    return timeInMicroseconds(point);
}

UInt64 ThreadStatus::TimePoint::seconds() const
{
    return timeInSeconds(point);
}

UInt64 ThreadStatus::TimePoint::elapsedMilliseconds() const
{
    TimePoint now;
    now.setUp();
    return elapsedMilliseconds(now);
}

UInt64 ThreadStatus::TimePoint::elapsedMilliseconds(const TimePoint & current) const
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(current.point - point).count();
}

void ThreadStatus::initPerformanceCounters()
{
    performance_counters_finalized = false;

    /// Clear stats from previous query if a new query is started
    /// TODO: make separate query_thread_performance_counters and thread_performance_counters
    performance_counters.resetCounters();
    memory_tracker.resetCounters();
    memory_tracker.setDescription("Thread");
    progress_in.reset();
    progress_out.reset();

    // query_start_time.nanoseconds cannot be used here since RUsageCounters expect CLOCK_MONOTONIC
    *last_rusage = RUsageCounters::current();

    if (auto query_context_ptr = query_context.lock())
    {
        const Settings & settings = query_context_ptr->getSettingsRef();
        if (settings[Setting::metrics_perf_events_enabled])
        {
            try
            {
                current_thread_counters.initializeProfileEvents(settings[Setting::metrics_perf_events_list]);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }

    if (taskstats)
    {
        try
        {
            (*taskstats).reset();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to reset taskstats counters, disabling for this thread", LogsLevel::warning);
            taskstats = nullptr;
        }
    }
}

void ThreadStatus::finalizePerformanceCounters()
{
    if (performance_counters_finalized)
        return;

    if (last_rusage->thread_id == 0)
        return; // Performance counters are not initialized

    performance_counters_finalized = true;
    updatePerformanceCounters();

    // We want to close perf file descriptors if the perf events were enabled for
    // one query.
    bool close_perf_descriptors = true;
    if (auto global_context_ptr = global_context.lock())
        close_perf_descriptors = !global_context_ptr->getSettingsRef()[Setting::metrics_perf_events_enabled];

    try
    {
        current_thread_counters.finalizeProfileEvents(performance_counters);
        if (close_perf_descriptors)
            current_thread_counters.closeEventDescriptors();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }

    try
    {
        auto global_context_ptr = global_context.lock();
        auto query_context_ptr = query_context.lock();
        if (global_context_ptr && query_context_ptr)
        {
            const auto & settings = query_context_ptr->getSettingsRef();
            if (settings[Setting::log_queries] && settings[Setting::log_query_threads])
            {
                Int64 query_duration_ms = thread_attach_time.elapsedMilliseconds();
                if (query_duration_ms >= settings[Setting::log_queries_min_query_duration_ms].totalMilliseconds())
                {
                    if (auto thread_log = global_context_ptr->getQueryThreadLog())
                        logToQueryThreadLog(*thread_log, query_context_ptr->getCurrentDatabase());
                }
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

void ThreadStatus::resetPerformanceCountersLastUsage()
{
    *last_rusage = RUsageCounters::current();
    if (taskstats)
    {
        try
        {
            (*taskstats).reset();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to reset taskstats counters, disabling for this thread", LogsLevel::warning);
            taskstats = nullptr;
        }
    }
}

void ThreadStatus::initGlobalProfiler(UInt64 global_profiler_real_time_period, UInt64 global_profiler_cpu_time_period)
{
#if defined(QUERY_PROFILER_SUPPORTED)
    /// profilers are useless without trace collector
    auto context = Context::getGlobalContextInstance();
    if (!context->hasTraceCollector())
        return;

    try
    {
        if (global_profiler_real_time_period > 0)
            query_profiler_real = std::make_unique<QueryProfilerReal>(thread_id,
                /* period= */ global_profiler_real_time_period);

        if (global_profiler_cpu_time_period > 0)
            query_profiler_cpu = std::make_unique<QueryProfilerCPU>(thread_id,
                /* period= */ global_profiler_cpu_time_period);
    }
    catch (...)
    {
        /// GlobalProfiler is optional.
        tryLogCurrentException(LogFrequencyLimiter(log, 10), "Cannot initialize GlobalProfiler. This usually happens when RLIMIT_SIGPENDING is too low. You may tune it via pending_signals in config.", LogsLevel::warning);
    }
#else
    UNUSED(global_profiler_real_time_period, global_profiler_cpu_time_period);
#endif
}

#if !defined(OS_WINDOWS)

void ThreadStatus::initQueryProfiler()
{
#if defined(QUERY_PROFILER_SUPPORTED)
    /// query profilers are useless without trace collector
    auto global_context_ptr = global_context.lock();
    if (!global_context_ptr || !global_context_ptr->hasTraceCollector())
        return;

    auto query_context_ptr = query_context.lock();
    chassert(query_context_ptr);
    const auto & settings = query_context_ptr->getSettingsRef();

    try
    {
        if (settings[Setting::query_profiler_real_time_period_ns] > 0)
        {
            if (!query_profiler_real)
                query_profiler_real = std::make_unique<QueryProfilerReal>(
                    thread_id,
                    /* period= */ settings[Setting::query_profiler_real_time_period_ns]);
            else
                query_profiler_real->setPeriod(settings[Setting::query_profiler_real_time_period_ns]);
        }

        if (settings[Setting::query_profiler_cpu_time_period_ns] > 0)
        {
            if (!query_profiler_cpu)
                query_profiler_cpu = std::make_unique<QueryProfilerCPU>(
                    thread_id,
                    /* period= */ settings[Setting::query_profiler_cpu_time_period_ns]);
            else
                query_profiler_cpu->setPeriod(settings[Setting::query_profiler_cpu_time_period_ns]);
        }
    }
    catch (...)
    {
        /// QueryProfiler is optional.
        tryLogCurrentException(LogFrequencyLimiter(log, 10), "Cannot initialize QueryProfiler. This usually happens when RLIMIT_SIGPENDING is too low. You may tune it via pending_signals in config.", LogsLevel::warning);
    }
#endif
}

void ThreadStatus::finalizeQueryProfiler()
{
    query_profiler_real.reset();
    query_profiler_cpu.reset();
}

#endif

void ThreadStatus::logToQueryThreadLog(QueryThreadLog & thread_log, const String & current_database)
{
    thread_log.add([&](QueryThreadLogElement & element)
    {
        // construct current_time and current_time_microseconds using the same time point
        // so that the two times will always be equal up to a precision of a second.
        TimePoint current_time;
        current_time.setUp();

        element.event_time = current_time.seconds();
        element.event_time_microseconds = current_time.microseconds();
        element.query_start_time = thread_attach_time.seconds();
        element.query_start_time_microseconds = thread_attach_time.microseconds();
        element.query_duration_ms = thread_attach_time.elapsedMilliseconds(current_time);

        element.read_rows = progress_in.read_rows.load(std::memory_order_relaxed);
        element.read_bytes = progress_in.read_bytes.load(std::memory_order_relaxed);

        element.written_rows = progress_out.written_rows.load(std::memory_order_relaxed);
        element.written_bytes = progress_out.written_bytes.load(std::memory_order_relaxed);
        element.memory_usage = memory_tracker.get();
        element.peak_memory_usage = memory_tracker.getPeak();

        element.thread_name = getThreadName();
        element.thread_id = thread_id;

        element.current_database = current_database;
        if (thread_group)
        {
            element.master_thread_id = thread_group->master_thread_id;
            element.query = local_data.query_for_logs;
            element.normalized_query_hash = local_data.normalized_query_hash;
        }

        auto query_context_ptr = query_context.lock();
        if (query_context_ptr)
        {
            element.client_info = query_context_ptr->getClientInfo();

            if (query_context_ptr->getSettingsRef()[Setting::log_profile_events] != 0)
            {
                element.profile_counters.emplace(performance_counters.getPartiallyAtomicSnapshot());
            }
        }
    });
}

void CurrentThread::attachToGroup(const ThreadGroupPtr & thread_group)
{
    if (unlikely(!current_thread))
        return;
    current_thread->attachToGroup(thread_group, true);
}

void CurrentThread::attachToGroupIfDetached(const ThreadGroupPtr & thread_group)
{
    if (unlikely(!current_thread))
        return;
    current_thread->attachToGroup(thread_group, false);
}

void CurrentThread::finalizePerformanceCounters()
{
    if (unlikely(!current_thread))
        return;
    current_thread->finalizePerformanceCounters();
}

void CurrentThread::detachFromGroupIfNotDetached()
{
    if (unlikely(!current_thread))
        return;
    current_thread->detachFromGroup();
}

}
