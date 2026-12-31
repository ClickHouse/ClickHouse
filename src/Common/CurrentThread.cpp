#include <memory>

#include <Common/CurrentThread.h>
#include <Common/logger_useful.h>
#include <Common/MemoryPressureMonitor.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/Context.h>
#include <base/getThreadId.h>
#include <Poco/Logger.h>


namespace DB
{

constinit FiberLocal<ThreadStatus *, FiberLocalSlot::CURRENT_THREAD> current_thread;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void CurrentThread::updatePerformanceCounters()
{
    if (unlikely(!current_thread))
        return;
    current_thread->updatePerformanceCounters();
}

void CurrentThread::updatePerformanceCountersIfNeeded()
{
    if (unlikely(!current_thread))
        return;
    current_thread->updatePerformanceCountersIfNeeded();
}

bool CurrentThread::isInitialized()
{
    return current_thread;
}

ThreadStatus & CurrentThread::get()
{
    if (unlikely(!current_thread))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} status was not initialized", std::to_string(getThreadId()));

    return *current_thread;
}

ProfileEvents::Counters & CurrentThread::getProfileEvents()
{
    return current_thread ? *current_thread->current_performance_counters : ProfileEvents::global_counters;
}

MemoryTracker * CurrentThread::getMemoryTracker()
{
    if (!current_thread) [[unlikely]]
        return nullptr;
    return &current_thread->memory_tracker;
}

void CurrentThread::updateProgressIn(const Progress & value)
{
    if (unlikely(!current_thread))
        return;
    current_thread->progress_in.incrementPiecewiseAtomically(value);
}

void CurrentThread::updateProgressOut(const Progress & value)
{
    if (unlikely(!current_thread))
        return;
    current_thread->progress_out.incrementPiecewiseAtomically(value);
}

std::shared_ptr<InternalTextLogsQueue> CurrentThread::getInternalTextLogsQueue()
{
    /// NOTE: this method could be called at early server startup stage
    if (unlikely(!current_thread))
        return nullptr;

    if (current_thread->client_log_forwarding_blocked)
        return nullptr;
    return current_thread->getInternalTextLogsQueue();
}

InternalProfileEventsQueuePtr CurrentThread::getInternalProfileEventsQueue()
{
    if (unlikely(!current_thread))
        return nullptr;

    return current_thread->getInternalProfileEventsQueue();
}

void CurrentThread::attachInternalTextLogsQueue(const std::shared_ptr<InternalTextLogsQueue> & logs_queue,
                                                LogsLevel client_logs_level)
{
    if (unlikely(!current_thread))
        return;
    current_thread->attachInternalTextLogsQueue(logs_queue, client_logs_level);
}

CurrentThread::BlockClientLogForwarding::BlockClientLogForwarding(bool block)
{
    if (block && current_thread && !current_thread->client_log_forwarding_blocked)
    {
        thread = current_thread;
        thread->client_log_forwarding_blocked = true;
    }
}

CurrentThread::BlockClientLogForwarding::~BlockClientLogForwarding()
{
    if (thread)
        thread->client_log_forwarding_blocked = false;
}

CurrentThread::HideLogsFromClientScope::HideLogsFromClientScope()
{
    if (unlikely(!current_thread))
        return;
    logs_queue_to_restore = current_thread->getInternalTextLogsQueue();
    if (!logs_queue_to_restore)
        return;
    client_logs_level_to_restore = current_thread->getClientLogsLevel();
    current_thread->attachInternalTextLogsQueue(nullptr, LogsLevel::none);
    restore = true;
}

CurrentThread::HideLogsFromClientScope::~HideLogsFromClientScope()
{
    if (restore)
        CurrentThread::attachInternalTextLogsQueue(logs_queue_to_restore, client_logs_level_to_restore);
}


ThreadGroupPtr CurrentThread::getGroup()
{
    if (unlikely(!current_thread))
        return nullptr;

    return current_thread->getThreadGroup();
}

bool CurrentThread::hasGroup()
{
    if (unlikely(!current_thread))
        return false;

    return current_thread->hasThreadGroup();
}

ContextPtr CurrentThread::tryGetQueryContext()
{
    if (unlikely(!current_thread))
        return {};

    return current_thread->tryGetQueryContext();
}

bool CurrentThread::isQueryContext(const ContextWeakPtr & context)
{
    if (unlikely(!current_thread))
    {
        const ContextWeakPtr no_context;
        return !context.owner_before(no_context) && !no_context.owner_before(context);
    }

    return current_thread->isQueryContext(context);
}

MemoryPressureMonitor & CurrentThread::getMemoryPressureMonitor()
{
    if (auto group = getGroup())
        return group->memory_pressure_monitor;
    return getGlobalMemoryPressureMonitor();
}

void CurrentThread::checkIfNotCancelled()
{
    if (unlikely(!current_thread))
        return;

    current_thread->throwIfQueryCanceled();
}

std::string_view CurrentThread::getQueryId()
{
    if (unlikely(!current_thread))
        return {};

    return current_thread->getQueryId();
}

void CurrentThread::attachReadResource(ResourceLink link)
{
    if (unlikely(!current_thread))
        return;
    if (current_thread->read_resource_link)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has been already attached to read resource", std::to_string(getThreadId()));
    current_thread->read_resource_link = link;
}

void CurrentThread::detachReadResource()
{
    if (unlikely(!current_thread))
        return;
    if (!current_thread->read_resource_link)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has not been attached to read resource", std::to_string(getThreadId()));
    current_thread->read_resource_link.reset();
}

ResourceLink CurrentThread::getReadResourceLink()
{
    if (unlikely(!current_thread))
        return {};
    return current_thread->read_resource_link;
}

void CurrentThread::attachWriteResource(ResourceLink link)
{
    if (unlikely(!current_thread))
        return;
    if (current_thread->write_resource_link)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has been already attached to write resource", std::to_string(getThreadId()));
    current_thread->write_resource_link = link;
}

void CurrentThread::detachWriteResource()
{
    if (unlikely(!current_thread))
        return;
    if (!current_thread->write_resource_link)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has not been attached to write resource", std::to_string(getThreadId()));
    current_thread->write_resource_link.reset();
}

ResourceLink CurrentThread::getWriteResourceLink()
{
    if (unlikely(!current_thread))
        return {};
    return current_thread->write_resource_link;
}

void CurrentThread::attachReadThrottler(const ThrottlerPtr & throttler)
{
    if (unlikely(!current_thread))
        return;
    if (current_thread->read_throttler)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has been already attached to read throttler", std::to_string(getThreadId()));
    current_thread->read_throttler = throttler;
}

void CurrentThread::detachReadThrottler()
{
    if (unlikely(!current_thread))
        return;
    if (!current_thread->read_throttler)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has not been attached to read throttler", std::to_string(getThreadId()));
    current_thread->read_throttler.reset();
}

ThrottlerPtr CurrentThread::getReadThrottler()
{
    if (unlikely(!current_thread))
        return {};
    return current_thread->read_throttler;
}

void CurrentThread::attachWriteThrottler(const ThrottlerPtr & throttler)
{
    if (unlikely(!current_thread))
        return;
    if (current_thread->write_throttler)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has been already attached to write throttler", std::to_string(getThreadId()));
    current_thread->write_throttler = throttler;
}

void CurrentThread::detachWriteThrottler()
{
    if (unlikely(!current_thread))
        return;
    if (!current_thread->write_throttler)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread #{} has not been attached to write throttler", std::to_string(getThreadId()));
    current_thread->write_throttler.reset();
}

ThrottlerPtr CurrentThread::getWriteThrottler()
{
    if (unlikely(!current_thread))
        return {};
    return current_thread->write_throttler;
}


void CurrentThread::flushUntrackedMemory()
{
    if (unlikely(!current_thread))
        return;
    current_thread->flushUntrackedMemory();
}

}
