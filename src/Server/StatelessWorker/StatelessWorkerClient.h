#pragma once

#include <Interpreters/Context_fwd.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <base/types.h>

namespace DB
{

struct DistributedQueryTaskBatch;

/// The stateless worker endpoint of the worker at `host` and `port`, which the requests below go to.
String makeStatelessWorkerEndpointUri(const String & host, UInt16 port, const ContextPtr & context);

/// A query opened on a worker: the token its requests carry, and the lease in milliseconds (0: it does not expire).
struct OpenedQuery
{
    String token;
    UInt64 lease_ms = 0;
};

/// Opens the query `unique_query_id` on the worker. Retried: each try opens it under a new token, and the worker drops an unused
/// one, with its `max_queries` slot, when its lease ends, never with a lease of 0.
OpenedQuery openQuery(const String & endpoint_uri, const String & unique_query_id, const ContextPtr & context);

/// Sends `start_tasks` with the tasks of `batch`, all of the query `unique_query_id` open under `token` on this worker.
/// `collectors` names what the worker collects for them (the `collect` URL parameter); status replies carry only those payloads.
String sendTaskBatch(const String & endpoint_uri, const String & unique_query_id, const String & token, const DistributedQueryTaskBatch & batch,
    const String & unique_temp_file_path, const TaskCollectors & collectors, const ContextPtr & context);

/// Returns the statuses of `task_ids` of the query open under `token`, in order, once one of them ends or after `wait_for_ms`;
/// renews the query, and the statuses are `Query lost` when the worker no longer knows it. `for_cleanup`: short timeouts and
/// no retries.
std::vector<DistributedQueryTaskStatusEntry> getTaskStatuses(const String & endpoint_uri, const Strings & task_ids, UInt32 wait_for_ms,
    const ContextPtr & context, const String & unique_query_id, const String & token, bool for_cleanup = false);

/// Closes `token` to new starts and cancels its tasks on the worker.
void cancelQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context);

/// Closes `token` on the worker, cancels its tasks and drops them, a running one once it ends.
void cleanupQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context);

/// Extends the lease of the query open under `token`; false when the worker no longer knows it.
bool renewQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context);

}
