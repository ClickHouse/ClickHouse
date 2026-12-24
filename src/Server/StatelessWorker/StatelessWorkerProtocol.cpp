#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <IO/WriteBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/LimitReadBuffer.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnsNumber.h>
#include <Core/DistributedExecutionFormats.h>
#include <Core/ProtocolDefines.h>
#include <Common/Exception.h>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{


constexpr std::string_view COLLECTOR_LOGS = "logs";
constexpr std::string_view COLLECTOR_QUERY_CONDITION_CACHE = "query_condition_cache";
constexpr std::string_view COLLECTOR_QUERY_LOG = "query_log";

constexpr std::string_view META_BEGIN_OFFSET = "begin_offset";
constexpr std::string_view META_DROPPED_TOTAL = "dropped_total";

void writeNativeBlock(const Block & block, WriteBuffer & out)
{
    NativeWriter writer(out, STATELESS_WORKER_PAYLOAD_NATIVE_REVISION, std::make_shared<const Block>(block.cloneEmpty()));
    writer.write(block);
}

Block readNativeBlock(ReadBuffer & in)
{
    NativeReader reader(in, STATELESS_WORKER_PAYLOAD_NATIVE_REVISION);
    return reader.read();
}

void insertUInt64Column(Block & block, std::string_view name, UInt64 value)
{
    auto column = ColumnUInt64::create();
    column->insertValue(value);
    block.insert({std::move(column), make_intrusive<DataTypeUInt64>(), String(name)});
}

/// A one-row meta block is read by column name: absent means "the writer predates this field".
UInt64 getUInt64OrDefault(const Block & meta, std::string_view name, UInt64 default_value)
{
    if (meta.rows() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Expected exactly one row in the meta block of a stateless worker logs payload, got {}", meta.rows());

    String column_name(name);
    if (!meta.has(column_name))
        return default_value;
    return meta.getByName(column_name).column->getUInt(0);
}

}

TaskCollectors TaskCollectors::parse(std::string_view value)
{
    TaskCollectors result;
    std::vector<std::string_view> names;
    boost::split(names, value, boost::is_any_of(","));
    for (auto name : names)
    {
        if (name == COLLECTOR_LOGS)
            result.logs = true;
        else if (name == COLLECTOR_QUERY_CONDITION_CACHE)
            result.query_condition_cache = true;
        else if (name == COLLECTOR_QUERY_LOG)
            result.query_log = true;
        /// Any other name belongs to a collector this build does not have. A newer coordinator sent
        /// it; it learns from the missing payload that we did not collect it.
    }
    return result;
}

String TaskCollectors::toString() const
{
    String result;
    auto append = [&](std::string_view name)
    {
        if (!result.empty())
            result += ',';
        result += name;
    };
    if (logs)
        append(COLLECTOR_LOGS);
    if (query_condition_cache)
        append(COLLECTOR_QUERY_CONDITION_CACHE);
    if (query_log)
        append(COLLECTOR_QUERY_LOG);
    return result;
}

void DistributedQueryTaskStatus::write(WriteBuffer & out, UInt64 formats_version) const
{
    /// Throws `BAD_ARGUMENTS` for a version this server does not know.
    getDistributedExecutionFormats(formats_version);
    writeStringBinary(status, out);
    writeStringBinary(error_message, out);
    progress.write(out, DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS);
    writeIntBinary(error_code, out);
    if (logs)
        writeTaskLogsPayloadFrame(out, *logs);
    if (query_condition_cache_entries && !query_condition_cache_entries->empty())
        writeQueryConditionCachePayloadFrame(out, *query_condition_cache_entries);
    if (query_log)
        writeTaskQueryLogPayloadFrame(out, query_log_server_uuid, *query_log);
    writeVarUInt(TASK_STATUS_PAYLOAD_END, out);
}

void DistributedQueryTaskStatus::read(ReadBuffer & in, UInt64 formats_version)
{
    getDistributedExecutionFormats(formats_version);
    readStringBinary(status, in);
    readStringBinary(error_message, in);
    progress.read(in, DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS);
    readIntBinary(error_code, in);
    forEachTaskStatusPayload(in);
}

void DistributedQueryTaskStatus::readPayload(UInt64 tag, ReadBuffer & payload)
{
    if (tag == TASK_STATUS_PAYLOAD_LOGS)
    {
        logs = readTaskLogsPayload(payload);
    }
    else if (tag == TASK_STATUS_PAYLOAD_QUERY_CONDITION_CACHE)
    {
        query_condition_cache_entries = readQueryConditionCachePayload(payload);
        query_condition_cache_payload_bytes = payload.count();
    }
    else if (tag == TASK_STATUS_PAYLOAD_QUERY_LOG)
    {
        /// The rows are observability data: a payload this build cannot read, for example a column of a type it does
        /// not know, must not fail the query. The rows are not written, and the coordinator reports why.
        /// The rest of the frame is skipped by length.
        try
        {
            auto query_log_payload = readTaskQueryLogPayload(payload);
            query_log = std::make_shared<const Block>(std::move(query_log_payload.rows));
            query_log_server_uuid = query_log_payload.server_uuid;
        }
        catch (...)
        {
            query_log_error = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        }
    }
}

void DistributedQueryTaskStatus::forEachTaskStatusPayload(ReadBuffer & in)
{
    while (true)
    {
        UInt64 tag = 0;
        readVarUInt(tag, in);
        if (tag == TASK_STATUS_PAYLOAD_END)
            break;

        UInt64 length = 0;
        readVarUInt(length, in);
        /// Exactly `length` bytes belong to this payload; `read_no_less` makes a truncated body throw.
        LimitReadBuffer payload(in, {.read_no_less = length, .read_no_more = length});

        readPayload(tag, payload);

        /// A tag the handler does not know, or bytes a newer worker appended inside a known payload.
        payload.ignoreAll();
    }
}

void writeTaskStatusPayloadFrame(WriteBuffer & out, UInt64 tag, std::string_view payload)
{
    writeVarUInt(tag, out);
    /// Length-prefixed bytes: the same layout `forEachTaskStatusPayload` reads.
    writeStringBinary(payload, out);
}

void writeTaskLogsPayloadFrame(WriteBuffer & out, const TaskLogsPayload & logs)
{
    WriteBufferFromOwnString payload;
    writeTaskLogsPayload(logs, payload);
    payload.finalize();
    writeTaskStatusPayloadFrame(out, TASK_STATUS_PAYLOAD_LOGS, payload.stringView());
}

void writeTaskQueryLogPayloadFrame(WriteBuffer & out, const UUID & server_uuid, const Block & rows)
{
    WriteBufferFromOwnString payload;
    writeUUIDBinary(server_uuid, payload);
    writeNativeBlock(rows, payload);
    payload.finalize();
    writeTaskStatusPayloadFrame(out, TASK_STATUS_PAYLOAD_QUERY_LOG, payload.stringView());
}

TaskQueryLogPayload readTaskQueryLogPayload(ReadBuffer & in)
{
    TaskQueryLogPayload result;
    readUUIDBinary(result.server_uuid, in);
    result.rows = readNativeBlock(in);
    if (result.rows.rows() > MAX_FORWARDED_QUERY_LOG_ROWS_PER_TASK)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Expected at most {} rows of system.query_log for a stateless worker task, got {}",
            MAX_FORWARDED_QUERY_LOG_ROWS_PER_TASK, result.rows.rows());
    return result;
}

void writeTaskLogsPayload(const TaskLogsPayload & logs, WriteBuffer & out)
{
    Block meta;
    insertUInt64Column(meta, META_BEGIN_OFFSET, logs.begin_offset);
    insertUInt64Column(meta, META_DROPPED_TOTAL, logs.dropped_total);
    writeNativeBlock(meta, out);

    /// The rows block is always written, with its header even when there are no rows, so the reader
    /// finds the two blocks it expects.
    if (logs.rows.columns() != 0)
        writeNativeBlock(logs.rows, out);
    else
        writeNativeBlock(InternalTextLogsQueue::getSampleBlock(), out);
}

TaskLogsPayload readTaskLogsPayload(ReadBuffer & in)
{
    TaskLogsPayload result;

    Block meta = readNativeBlock(in);
    result.begin_offset = getUInt64OrDefault(meta, META_BEGIN_OFFSET, 0);
    result.dropped_total = getUInt64OrDefault(meta, META_DROPPED_TOTAL, 0);

    result.rows = readNativeBlock(in);
    return result;
}

namespace
{

/// More than any query has tasks on one worker; bounds what a malformed body makes the reader allocate.
constexpr UInt64 MAX_TASKS_IN_STATUSES_MESSAGE = 100000;

constexpr std::string_view STATUSES_QUERY_KNOWN = "Ok";
constexpr std::string_view STATUSES_QUERY_LOST = "Query lost";

UInt64 readTaskCount(ReadBuffer & in)
{
    UInt64 count = 0;
    readVarUInt(count, in);
    if (count > MAX_TASKS_IN_STATUSES_MESSAGE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many tasks in a stateless worker status message: {}", count);
    return count;
}

}

void writeTaskIds(const Strings & task_ids, WriteBuffer & out)
{
    writeVarUInt(task_ids.size(), out);
    for (const auto & task_id : task_ids)
        writeStringBinary(task_id, out);
}

Strings readTaskIds(ReadBuffer & in)
{
    Strings task_ids(readTaskCount(in));
    for (auto & task_id : task_ids)
        readStringBinary(task_id, in);
    return task_ids;
}

void DistributedQueryTaskStatuses::write(WriteBuffer & out, UInt64 formats_version) const
{
    writeStringBinary(query_known ? STATUSES_QUERY_KNOWN : STATUSES_QUERY_LOST, out);
    writeVarUInt(entries.size(), out);
    for (const auto & entry : entries)
    {
        writeStringBinary(entry.task_id, out);
        entry.status.write(out, formats_version);
    }
}

void DistributedQueryTaskStatuses::read(ReadBuffer & in, UInt64 formats_version)
{
    String state;
    readStringBinary(state, in);
    if (state != STATUSES_QUERY_KNOWN && state != STATUSES_QUERY_LOST)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown state of a stateless worker statuses reply: {}", state);
    query_known = state == STATUSES_QUERY_KNOWN;
    entries.resize(readTaskCount(in));
    for (auto & entry : entries)
    {
        readStringBinary(entry.task_id, in);
        entry.status.read(in, formats_version);
    }
}


namespace
{

void writeQueryConditionCacheEntry(const QueryConditionCacheDelta::Entry & entry, WriteBuffer & out)
{
    writeBinary(entry.table_id, out);
    writeStringBinary(entry.part_name, out);
    writeVarUInt(entry.condition_hash, out);
    writeStringBinary(entry.condition, out);
    /// The mark count precedes the ranges, so the reader checks each range before it keeps it.
    writeVarUInt(entry.marks_count, out);
    writeBinary(entry.has_final_mark, out);
    writeVarUInt(entry.unmatched_marks.size(), out);
    for (const auto & range : entry.unmatched_marks)
    {
        writeVarUInt(range.begin, out);
        writeVarUInt(range.end, out);
    }
}

void readQueryConditionCacheEntry(QueryConditionCacheDelta::Entry & entry, ReadBuffer & in)
{
    readBinary(entry.table_id, in);
    readStringBinary(entry.part_name, in);
    readVarUInt(entry.condition_hash, in);
    readStringBinary(entry.condition, in);
    readVarUInt(entry.marks_count, in);
    readBinary(entry.has_final_mark, in);

    /// `QueryConditionCache::write` indexes the marks of the entry without bounds checks.
    if (entry.has_final_mark && entry.marks_count == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Query condition cache entry for part {} has a final mark but no marks", entry.part_name);

    /// Disjoint ranges are never more than the marks.
    size_t num_ranges = 0;
    readVarUInt(num_ranges, in);
    if (num_ranges > entry.marks_count)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Query condition cache entry for part {} has {} mark ranges for {} marks", entry.part_name, num_ranges, entry.marks_count);
    for (size_t j = 0; j < num_ranges; ++j)
    {
        MarkRange range{};
        readVarUInt(range.begin, in);
        readVarUInt(range.end, in);
        if (range.begin > range.end || range.end > entry.marks_count)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Query condition cache entry for part {} has mark range [{}, {}) outside of {} marks",
                entry.part_name, range.begin, range.end, entry.marks_count);
        entry.unmatched_marks.push_back(range);
    }
}

}

void writeQueryConditionCachePayloadFrame(WriteBuffer & out, const QueryConditionCacheDelta::Entries & entries)
{
    WriteBufferFromOwnString payload;
    writeVarUInt(entries.size(), payload);
    for (const auto & entry : entries)
        writeQueryConditionCacheEntry(entry, payload);
    payload.finalize();
    writeTaskStatusPayloadFrame(out, TASK_STATUS_PAYLOAD_QUERY_CONDITION_CACHE, payload.stringView());
}

QueryConditionCacheDelta::EntriesPtr readQueryConditionCachePayload(ReadBuffer & in)
{
    /// The counts come from the wire, so nothing is sized from them up front: a truncated payload throws while reading.
    size_t num_entries = 0;
    readVarUInt(num_entries, in);
    auto entries = std::make_shared<QueryConditionCacheDelta::Entries>();
    for (size_t i = 0; i < num_entries; ++i)
        readQueryConditionCacheEntry(entries->emplace_back(), in);
    return entries;
}

}
