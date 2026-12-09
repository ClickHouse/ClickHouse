#pragma once
#include <IO/Progress.h>
#include <base/types.h>
#include <Core/Block.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>
#include <string_view>

namespace DB
{

class WriteBuffer;
class ReadBuffer;

/// Native revision of the payload blocks. Fixed, so there is nothing to negotiate. Revision 0 has no
/// `BlockInfo` and no custom serialization, and every build reads it.
constexpr UInt64 STATELESS_WORKER_PAYLOAD_NATIVE_REVISION = 0;

/// Payload tags of a `get_status` reply. A new payload shape gets a new tag; unknown tags are skipped by length.
constexpr UInt64 TASK_STATUS_PAYLOAD_END = 0;
constexpr UInt64 TASK_STATUS_PAYLOAD_LOGS = 1;

/// The `collect` parameter of `start`: which payloads the worker adds to status replies. Unknown names are ignored.
struct TaskCollectors
{
    bool logs = false;

    static TaskCollectors parse(std::string_view value);
    [[nodiscard]] String toString() const;
    [[nodiscard]] bool any() const { return logs; }
};

/// Forwarded worker text logs. Present on every reply while logs are collected, also when empty.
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
    /// `Running`, `Failing`, `Finished`, `Cancelled`, `Failed` or `Unknown task`. A `Failing` task has
    /// failed and still frees its resources. An older coordinator takes it as `Failed` and forgets the
    /// task, which then ends on its own.
    String status;
    String error_message;
    Progress progress;
    /// Error code of a failed or failing task, 0 otherwise. Sent since task serialization version 3.
    Int32 error_code = 0;

    /// Set when the reply carried the logs payload, i.e. the coordinator asked for logs and the
    /// worker is new enough to collect them.
    std::optional<TaskLogsPayload> logs;

    /// The fixed part of the reply (status, error, progress, error code) is written exactly as it
    /// always was. Payloads follow only when `collectors` names at least one, so a coordinator that
    /// asked for nothing gets a reply it has always understood.
    void write(WriteBuffer & out, const TaskCollectors & collectors) const;
    /// Reads the fixed part, then payloads until the end tag if the body continues. A worker that
    /// appended nothing (older, or not asked) leaves `logs` unset.
    void read(ReadBuffer & in, UInt64 version);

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

/// The body of a `get_statuses` request: the count, then the ids of the ended tasks whose final status the initiator has.
void writeTaskIds(const Strings & task_ids, WriteBuffer & out);
Strings readTaskIds(ReadBuffer & in);

/// One task of a `get_statuses` reply.
struct DistributedQueryTaskStatusEntry
{
    String task_id;
    DistributedQueryTaskStatus status;
    /// What the task collects; decides the payloads written. Not sent.
    TaskCollectors collectors;
};

/// A `get_statuses` reply: `Ok` or `Query lost`, the count, then per task its id and its status, length-prefixed, since a status
/// reads until the end of its body.
struct DistributedQueryTaskStatuses
{
    /// False when the worker does not know the query under the token: it restarted, or the query expired or was cleaned up.
    bool query_known = true;
    VectorWithMemoryTracking<DistributedQueryTaskStatusEntry> entries;

    void write(WriteBuffer & out) const;
    void read(ReadBuffer & in);
};

}
