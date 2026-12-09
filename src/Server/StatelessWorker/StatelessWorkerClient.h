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
/// one when its lease ends, never with a lease of 0.
OpenedQuery openQuery(const String & endpoint_uri, const String & unique_query_id, const ContextPtr & context);

/// Sends `start_tasks` with the tasks of `batch`, all of the query `unique_query_id` open under `token` on this worker.
/// `collectors` names what the worker collects for them (the `collect` URL parameter); status replies carry only those payloads.
String sendTaskBatch(const String & endpoint_uri, const String & unique_query_id, const String & token, const DistributedQueryTaskBatch & batch,
    const String & unique_temp_file_path, const TaskCollectors & collectors, const ContextPtr & context);

/// Polls the statuses of the tasks of the query open under `token`, acknowledging the ended tasks `acknowledged`; the worker holds
/// the request up to `wait_for_ms`. One try. It can belong to the teardown of a killed query, so it skips the query cancellation check.
DistributedQueryTaskStatuses getTaskStatuses(const String & endpoint_uri, const String & unique_query_id, const String & token,
    UInt64 wait_for_ms, UInt64 receive_timeout_ms, const Strings & acknowledged, const ContextPtr & context);

/// Closes `token` to new starts and cancels its tasks on the worker.
void cancelQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context);

/// Closes `token` on the worker, cancels its tasks and drops them, a running one once it ends.
void cleanupQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context);

}
