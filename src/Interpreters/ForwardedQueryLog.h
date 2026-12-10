#pragma once

#include <Core/Block_fwd.h>
#include <Interpreters/QueryLogElement.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>

namespace DB
{

/// The `system.query_log` rows of one task of a distributed query plan that runs on a stateless worker. The worker
/// keeps them so that the coordinator, which asked for them, can write them into its own `system.query_log`.
class ForwardedQueryLogRows
{
public:
    /// A task logs at most two rows: its start, and its finish or exception. Reserving them here keeps `add`, which
    /// runs inside `logQueryFinish` and `logQueryException`, from throwing on a memory limit.
    ForwardedQueryLogRows();
    ~ForwardedQueryLogRows();

    /// The copy is server-owned memory: it is made on the task's thread, charged to the query, but released on the
    /// thread of a status request, after the query has ended.
    void add(const QueryLogElement & elem);

    /// The rows in this server's layout of `system.query_log`, rendered by `QueryLogElement::appendToBlock`, or null
    /// if there are none. Call it when the task has ended: the first call renders the rows and releases them, and
    /// rows added after it are ignored.
    ConstBlockPtr render();

private:
    std::mutex mutex;
    VectorWithMemoryTracking<QueryLogElement> rows TSA_GUARDED_BY(mutex);
    bool rendered TSA_GUARDED_BY(mutex) = false;
    ConstBlockPtr block TSA_GUARDED_BY(mutex);
};

using ForwardedQueryLogRowsPtr = std::shared_ptr<ForwardedQueryLogRows>;

/// Converts the rows of `system.query_log` a stateless worker sent for a task to this server's layout of
/// `system.query_log`. The worker may run another version, so the columns are matched by name: a column this server
/// does not have is ignored, a column the worker does not have gets its default, and a column of another type is cast.
/// Throws if a row's `query_id` is not `task_query_id` or its `initial_query_id` is not `initial_query_id`, so that a
/// row of another query never reaches this query's log, or if a column cannot be cast.
Block convertForwardedQueryLogRows(const Block & worker_rows, const String & task_query_id, const String & initial_query_id);

/// The tasks whose `system.query_log` rows are forwarded, by the query id of the task. `executeQuery` passes every row
/// it adds to `system.query_log` to `add`, which keeps it if its query id is registered. Keying by the query id keeps
/// the rows of other queries the task runs, such as a dictionary load, out of the task's rows.
class ForwardedQueryLogRegistry
{
public:
    static ForwardedQueryLogRegistry & instance();

    void registerTask(const String & query_id, ForwardedQueryLogRowsPtr rows);
    void unregisterTask(const String & query_id) noexcept;

    /// Costs one atomic load when no task is registered, which is always the case on a server that is not a
    /// stateless worker.
    void add(const QueryLogElement & elem);

private:
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, ForwardedQueryLogRowsPtr> tasks TSA_GUARDED_BY(mutex);
    std::atomic<size_t> num_tasks = 0;
};

}
