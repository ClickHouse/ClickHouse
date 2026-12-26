#pragma once

#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <base/types.h>

#include <optional>

namespace DB
{

struct DistributedQueryTaskBatch;

/// The stateless worker endpoint of the worker at `host` and `port`, which the requests below go to.
String makeStatelessWorkerEndpointUri(const String & host, UInt16 port, UInt64 formats_version, const ContextPtr & context);

/// Opens the query `unique_query_id` on the worker with a lease of `lease_ms` and returns its token. Retried: each try opens it
/// under a new token, and the worker drops an unused one when its lease ends. The tasks of the query join the scheduling group
/// `scheduling_group_id` there; an older worker ignores it.
String openQuery(const String & endpoint_uri, const String & unique_query_id, UInt64 lease_ms, const ContextPtr & context,
    const std::optional<UUID> & scheduling_group_id = {});

/// Sends `start_tasks` with the tasks of `batch`, all of the query `unique_query_id` open under `token` on this worker.
/// `collectors` names what the worker collects for them (the `collect` URL parameter); status replies carry only those payloads.
void sendTaskBatch(const String & endpoint_uri, const String & unique_query_id, const String & token, const DistributedQueryTaskBatch & batch,
    const TaskCollectors & collectors, const ContextPtr & context);

/// Polls the statuses of the tasks of the query open under `token`, acknowledging the ended tasks `acknowledged`; the worker holds
/// the request up to `wait_for_ms`. One try. Skips the query cancellation check: the polls go on after a kill, for the final statuses.
/// The reply is read as written for this initiator's `formats_version`.
DistributedQueryTaskStatuses getTaskStatuses(const String & endpoint_uri, const String & unique_query_id, const String & token,
    UInt64 wait_for_ms, UInt64 receive_timeout_ms, const Strings & acknowledged, UInt64 formats_version, const ContextPtr & context);

/// Closes `token` to new starts and cancels its tasks on the worker.
void cancelQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context);

/// Closes `token` on the worker, cancels its tasks and drops them, a running one once it ends.
void cleanupQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context);

}
