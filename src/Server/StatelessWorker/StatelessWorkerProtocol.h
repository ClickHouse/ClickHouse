#pragma once
#include <Interpreters/Cache/QueryConditionCacheDelta.h>
#include <IO/Progress.h>
#include <base/types.h>
#include <Core/Block.h>
#include <Core/UUID.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>
#include <string_view>
#include <vector>

namespace DB
{

class WriteBuffer;
class ReadBuffer;

/// Native revision of the payload blocks. Fixed, so there is nothing to negotiate. Revision 0 has no
/// `BlockInfo` and no custom serialization, and every build reads it.
constexpr UInt64 STATELESS_WORKER_PAYLOAD_NATIVE_REVISION = 0;

/// Every request about a query carries the initiator's `formats_version`, and the worker answers in what that version reads: a new
/// task status or payload goes only to an initiator whose version has it. An initiator that sends none reads what version 1 reads.
constexpr UInt64 STATELESS_WORKER_FORMATS_VERSION_OF_INITIATOR_WITHOUT_ONE = 1;

/// The range of the lease of a query on a worker (`open_query`): the coordinator renews it with status polls that return at
/// least three times per lease.
constexpr UInt64 MIN_QUERY_LEASE_MS = 1000;
constexpr UInt64 MAX_QUERY_LEASE_MS = 24 * 3600 * 1000;

/// Payload tags of a task status. A new payload shape gets a new tag; unknown tags are skipped by length.
constexpr UInt64 TASK_STATUS_PAYLOAD_END = 0;
constexpr UInt64 TASK_STATUS_PAYLOAD_LOGS = 1;
constexpr UInt64 TASK_STATUS_PAYLOAD_QUERY_CONDITION_CACHE = 2;
/// The `system.query_log` rows of an ended task: the worker's `ServerUUID`, then one Native block in the worker's layout of
/// `system.query_log`.
constexpr UInt64 TASK_STATUS_PAYLOAD_QUERY_LOG = 3;

/// A task logs at most two rows: its start, and its finish or exception.
constexpr size_t MAX_FORWARDED_QUERY_LOG_ROWS_PER_TASK = 2;

/// The `collect` parameter of `start_tasks`: which payloads the worker adds to status replies. Unknown names are ignored.
struct TaskCollectors
{
    bool logs = false;
    /// Skippable marks found by the scans, merged into the coordinator's query condition cache.
    bool query_condition_cache = false;
    /// The task's rows of `system.query_log`, sent with the status of the ended task.
    bool query_log = false;

    static TaskCollectors parse(std::string_view value);
    [[nodiscard]] String toString() const;
    [[nodiscard]] bool any() const { return logs || query_condition_cache || query_log; }
};

/// Forwarded worker text logs. Present on every status of a task that collects logs once its logs queue exists, also when empty.
struct TaskLogsPayload
{
    /// Lines this task put into earlier replies.
    UInt64 begin_offset = 0;
    /// Lines dropped on the worker because its forwarding buffer was full, cumulative.
    UInt64 dropped_total = 0;
    /// The batch, in the `InternalTextLogsQueue` block layout. May have zero rows.
    Block rows;
};

struct DistributedQueryTaskStatus
{
    /// `Running`, `Failing`, `Finished` or `Failed`. A `Failing` task has failed and still frees its resources.
    String status;
    String error_message;
    Progress progress;
    /// Error code of a failed or failing task, 0 otherwise.
    Int32 error_code = 0;

    std::optional<TaskLogsPayload> logs;

    /// Skippable marks of a finished task, to merge into the coordinator's query condition cache.
    /// Set only on the `Finished` status when the coordinator asked for them; null otherwise.
    QueryConditionCacheDelta::EntriesPtr query_condition_cache_entries;
    /// Size of the received payload carrying them, for logging. Not written.
    size_t query_condition_cache_payload_bytes = 0;

    /// The task's rows of `system.query_log`, in the worker's layout. The worker sets them only in the status of an
    /// ended task whose coordinator asked for them.
    ConstBlockPtr query_log;
    /// The `ServerUUID` of the worker that logged the rows of `query_log`. It tells the coordinator whether it was the
    /// task's worker itself and has the rows in its log already; a host name cannot, because several servers can share a host.
    UUID query_log_server_uuid = UUIDHelpers::Nil;
    /// Set instead of `query_log` when the coordinator could not read the payload. The rows are then not written,
    /// and the query goes on: they are observability data.
    String query_log_error;

    /// Writes the fixed part (status, error, progress, error code), a payload for each part that is set, and the end tag, in what
    /// the initiator's `formats_version` reads.
    void write(WriteBuffer & out, UInt64 formats_version) const;
    /// Reads the fixed part, then the payloads until the end tag, as written for `formats_version`.
    void read(ReadBuffer & in, UInt64 formats_version);

    void readPayload(UInt64 tag, ReadBuffer & payload);

    /// Reads payloads until the end tag. Unknown tags and unread bytes inside a payload are skipped by length.
    void forEachTaskStatusPayload(ReadBuffer & in);
};

/// Frames one already serialized payload: tag, byte length, bytes.
void writeTaskStatusPayloadFrame(WriteBuffer & out, UInt64 tag, std::string_view payload);

/// Serializes the logs payload and frames it under `TASK_STATUS_PAYLOAD_LOGS`.
void writeTaskLogsPayloadFrame(WriteBuffer & out, const TaskLogsPayload & logs);

/// The logs payload body: a one-row Native block with the counters as `UInt64` columns, then the
/// rows block. Both at `STATELESS_WORKER_PAYLOAD_NATIVE_REVISION`.
void writeTaskLogsPayload(const TaskLogsPayload & logs, WriteBuffer & out);

/// Reads the counters by column name; unknown columns are ignored, missing ones default to 0.
TaskLogsPayload readTaskLogsPayload(ReadBuffer & in);

/// Serializes the query condition cache entries and frames them under `TASK_STATUS_PAYLOAD_QUERY_CONDITION_CACHE`.
void writeQueryConditionCachePayloadFrame(WriteBuffer & out, const QueryConditionCacheDelta::Entries & entries);

QueryConditionCacheDelta::EntriesPtr readQueryConditionCachePayload(ReadBuffer & in);

/// The query log payload: the rows of `system.query_log` of a task and the server that logged them.
struct TaskQueryLogPayload
{
    UUID server_uuid = UUIDHelpers::Nil;
    Block rows;
};

/// Serializes `server_uuid` and the rows of `system.query_log` of a task, as one Native block, and frames them under
/// `TASK_STATUS_PAYLOAD_QUERY_LOG`.
void writeTaskQueryLogPayloadFrame(WriteBuffer & out, const UUID & server_uuid, const Block & rows);

/// Reads the query log payload. Throws if it has more than `MAX_FORWARDED_QUERY_LOG_ROWS_PER_TASK` rows.
TaskQueryLogPayload readTaskQueryLogPayload(ReadBuffer & in);

/// The body of a `get_statuses` request: the count, then the ids of the ended tasks whose final status the initiator has.
void writeTaskIds(const Strings & task_ids, WriteBuffer & out);
Strings readTaskIds(ReadBuffer & in);

/// One task of a `get_statuses` reply.
struct DistributedQueryTaskStatusEntry
{
    String task_id;
    DistributedQueryTaskStatus status;
};

/// A `get_statuses` reply: `Ok` or `Query lost`, the count, then per task its id and its status.
struct DistributedQueryTaskStatuses
{
    /// False when the worker does not know the query under the token: it restarted, or the query expired or was cleaned up.
    bool query_known = true;
    VectorWithMemoryTracking<DistributedQueryTaskStatusEntry> entries;

    void write(WriteBuffer & out, UInt64 formats_version) const;
    void read(ReadBuffer & in, UInt64 formats_version);
};

}
