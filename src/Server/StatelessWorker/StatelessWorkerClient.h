#pragma once

#include <Interpreters/Context_fwd.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <base/types.h>

namespace DB
{

struct DistributedQueryTaskDescription;

/// `collectors` names what the worker should collect for the task (the `collect` URL parameter of
/// the `start` request); the worker appends only their payloads to status replies.
String sendTask(const String & endpoint_uri, const String & unique_task_id, const DistributedQueryTaskDescription & task_description, const String & unique_temp_file_path, const TaskCollectors & collectors, const ContextPtr & context);

/// `for_cleanup` uses short HTTP timeouts and no retries so best-effort cleanup cannot block for the
/// normal multi-minute request budget when a worker is slow or unreachable.
DistributedQueryTaskStatus getTaskStatus(const String & endpoint_uri, const String & task_id, UInt32 wait_for_ms, const ContextPtr & context, bool for_cleanup = false);

void cancelTask(const String & endpoint_uri, const String & task_id, const ContextPtr & context);

void forgetTask(const String & endpoint_uri, const String & task_id, const ContextPtr & context);

/// Asks a worker for the versions it reads and writes, with a `get_status` request for no task. Empty when the worker is too
/// old to report them. Throws when the worker cannot be reached.
StatelessWorkerProtocolVersions getWorkerProtocolVersions(const String & endpoint_uri, const String & auth_token, const ContextPtr & context);

}
