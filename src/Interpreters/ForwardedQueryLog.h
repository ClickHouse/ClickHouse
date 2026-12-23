#pragma once

#include <Core/Block_fwd.h>
#include <Interpreters/QueryLogElement.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

namespace DB
{

/// Builds a block of the `system.query_log` rows of a task of a distributed query plan, run on a stateless worker, in
/// this server's layout of `system.query_log`, for the coordinator that asked for them. Returns null if there are no rows.
/// The block is server-owned memory: it is made on the task's thread but released on the thread of a status request.
ConstBlockPtr buildForwardedQueryLogBlock(const VectorWithMemoryTracking<QueryLogElement> & rows);

/// Converts the rows of `system.query_log` a stateless worker sent for a task to this server's layout of
/// `system.query_log`. The worker may run another version, so the columns are matched by name: a column this server
/// does not have is ignored, a column the worker does not have gets its default, and a column of another type is cast.
/// Throws if a row's `query_id` is not `task_query_id` or its `initial_query_id` is not `initial_query_id`, so that a
/// row of another query never reaches this query's log, or if a column cannot be cast.
Block convertForwardedQueryLogRows(const Block & worker_rows, const String & task_query_id, const String & initial_query_id);

}
