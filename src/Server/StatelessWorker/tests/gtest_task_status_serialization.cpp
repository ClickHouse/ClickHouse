#include <gtest/gtest.h>

#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <Interpreters/ForwardedQueryLog.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Interpreters/QueryLogElement.h>
#include <DataTypes/DataTypeEnum.h>
#include <Common/typeid_cast.h>
#include <Formats/NativeWriter.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Core/DistributedExecutionFormats.h>
#include <Core/ProtocolDefines.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Core/Block.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

using namespace DB;

namespace
{

void fillProgress(Progress & p)
{
    p.read_rows = 123;
    p.read_bytes = 456;
    p.total_rows_to_read = 789;
    p.written_rows = 7;
    p.written_bytes = 88;
    p.elapsed_ns = 999999;
}

void expectProgressEq(const Progress & out, const Progress & in)
{
    EXPECT_EQ(out.read_rows.load(), in.read_rows.load());
    EXPECT_EQ(out.read_bytes.load(), in.read_bytes.load());
    EXPECT_EQ(out.total_rows_to_read.load(), in.total_rows_to_read.load());
    EXPECT_EQ(out.written_rows.load(), in.written_rows.load());
    EXPECT_EQ(out.written_bytes.load(), in.written_bytes.load());
    EXPECT_EQ(out.elapsed_ns.load(), in.elapsed_ns.load());
}

Block makeLogRows(size_t num_rows)
{
    MutableColumns cols = InternalTextLogsQueue::getSampleColumns();
    for (size_t row = 0; row < num_rows; ++row)
    {
        size_t c = 0;
        cols[c]->insert(Field(UInt64(1000 + row)));      // event_time
        ++c;
        cols[c]->insert(Field(UInt64(2000 + row)));      // event_time_microseconds
        ++c;
        cols[c]->insert(Field(String("worker-host")));   // host_name
        ++c;
        cols[c]->insert(Field(String("q::stage_0_0")));  // query_id
        ++c;
        cols[c]->insert(Field(UInt64(42)));              // thread_id
        ++c;
        cols[c]->insert(Field(Int64(3)));                // priority
        ++c;
        cols[c]->insert(Field(String("Executor")));      // source
        ++c;
        cols[c]->insert(Field(String("some log line"))); // text
        ++c;
    }
    Block b = InternalTextLogsQueue::getSampleBlock();
    b.setColumns(std::move(cols));
    return b;
}

DistributedQueryTaskStatus makeStatus()
{
    DistributedQueryTaskStatus s;
    s.status = "Failed";
    s.error_message = "Code: 395. DB::Exception: boom on worker";
    s.error_code = 395;
    fillProgress(s.progress);
    return s;
}

/// The fixed part of a status, pinned here so a change to its bytes shows up as a test failure.
void writeFixedBody(const DistributedQueryTaskStatus & s, WriteBuffer & out)
{
    writeStringBinary(s.status, out);
    writeStringBinary(s.error_message, out);
    s.progress.write(out, DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS);
    writeIntBinary(s.error_code, out);
}

String serialize(const DistributedQueryTaskStatus & s)
{
    WriteBufferFromOwnString wb;
    s.write(wb, DistributedExecutionFormatsVersion::max);
    wb.finalize();
    return wb.str();
}

DistributedQueryTaskStatus deserialize(const String & bytes)
{
    ReadBufferFromString rb(bytes);
    DistributedQueryTaskStatus out;
    out.read(rb, DistributedExecutionFormatsVersion::max);
    EXPECT_TRUE(rb.eof()) << "reader left bytes unread";
    return out;
}

/// One-row block of UInt64 columns, used to hand-craft meta blocks of other schemas.
Block makeMetaBlock(const std::vector<std::pair<String, UInt64>> & fields)
{
    Block b;
    for (const auto & [name, value] : fields)
    {
        auto col = ColumnUInt64::create();
        col->insertValue(value);
        b.insert({std::move(col), DB::make_intrusive<DataTypeUInt64>(), name});
    }
    return b;
}

void writeNative(WriteBuffer & out, const Block & block)
{
    NativeWriter writer(out, STATELESS_WORKER_PAYLOAD_NATIVE_REVISION, std::make_shared<const Block>(block.cloneEmpty()));
    writer.write(block);
}

}

TEST(TaskCollectors, ParseAndFormat)
{
    EXPECT_FALSE(TaskCollectors::parse("").any());
    EXPECT_TRUE(TaskCollectors::parse("logs").logs);
    /// Unknown collector names are what a newer coordinator sends; an older worker ignores them.
    auto mixed = TaskCollectors::parse("logs,profile_events");
    EXPECT_TRUE(mixed.logs);
    EXPECT_TRUE(mixed.any());
    EXPECT_FALSE(TaskCollectors::parse("profile_events").any());

    TaskCollectors c;
    EXPECT_EQ(c.toString(), "");
    c.logs = true;
    EXPECT_EQ(c.toString(), "logs");
    c.query_condition_cache = true;
    EXPECT_EQ(c.toString(), "logs,query_condition_cache");
    auto both = TaskCollectors::parse(c.toString());
    EXPECT_TRUE(both.logs);
    EXPECT_TRUE(both.query_condition_cache);
}

/// Without logs a status is the fixed part and the end tag.
TEST(TaskStatusSerialization, WithoutLogsTheStatusEndsWithTheEndTag)
{
    auto in = makeStatus();
    WriteBufferFromOwnString expected;
    writeFixedBody(in, expected);
    writeVarUInt(TASK_STATUS_PAYLOAD_END, expected);
    expected.finalize();
    EXPECT_EQ(serialize(in), expected.str());

    auto out = deserialize(expected.str());
    EXPECT_EQ(out.status, in.status);
    EXPECT_EQ(out.error_message, in.error_message);
    EXPECT_EQ(out.error_code, in.error_code);
    expectProgressEq(out.progress, in.progress);
    EXPECT_FALSE(out.logs.has_value());
}

/// A status is written and read for the initiator's formats version: the same bytes for every version it can send today, and a
/// version this server does not know is refused by the writer and the reader.
TEST(TaskStatusSerialization, StatusFollowsTheInitiatorsFormatsVersion)
{
    auto in = makeStatus();
    WriteBufferFromOwnString expected;
    writeFixedBody(in, expected);
    writeVarUInt(TASK_STATUS_PAYLOAD_END, expected);
    expected.finalize();

    for (UInt64 version = 1; version <= DistributedExecutionFormatsVersion::max; ++version)
    {
        SCOPED_TRACE(version);
        DistributedQueryTaskStatuses statuses;
        /// `makeStatus` again: a status holds a `Progress`, which is not copyable.
        statuses.entries.push_back({.task_id = "task", .status = makeStatus()});
        WriteBufferFromOwnString written;
        statuses.write(written, version);
        written.finalize();
        EXPECT_TRUE(written.str().ends_with(expected.str()));

        ReadBufferFromString read_back(written.str());
        DistributedQueryTaskStatuses out;
        out.read(read_back, version);
        ASSERT_EQ(out.entries.size(), 1u);
        EXPECT_EQ(out.entries[0].status.status, in.status);
        EXPECT_TRUE(read_back.eof());
    }

    for (const UInt64 version : {UInt64{0}, DistributedExecutionFormatsVersion::max + 1})
    {
        SCOPED_TRACE(version);
        WriteBufferFromOwnString written;
        EXPECT_THROW(in.write(written, version), Exception);
        written.finalize();
        ReadBufferFromString read_back(expected.str());
        DistributedQueryTaskStatus out;
        EXPECT_THROW(out.read(read_back, version), Exception);
    }
}

TEST(TaskStatusSerialization, LogsPayloadRoundTrip)
{
    auto in = makeStatus();
    in.logs = TaskLogsPayload{.begin_offset = 250, .dropped_total = 17, .rows = makeLogRows(5)};

    auto out = deserialize(serialize(in));
    EXPECT_EQ(out.status, in.status);
    EXPECT_EQ(out.error_code, in.error_code);
    expectProgressEq(out.progress, in.progress);
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->begin_offset, 250u);
    EXPECT_EQ(out.logs->dropped_total, 17u);
    ASSERT_EQ(out.logs->rows.rows(), 5u);
    EXPECT_EQ(out.logs->rows.getByName("text").column->getDataAt(4), std::string_view("some log line"));
    EXPECT_EQ(out.logs->rows.getByName("query_id").column->getDataAt(0), std::string_view("q::stage_0_0"));
}

/// The query condition cache entries ride next to the logs payload, and a reader keeps both.
TEST(TaskStatusSerialization, QueryConditionCachePayloadRoundTrip)
{
    auto in = makeStatus();
    in.logs = TaskLogsPayload{.begin_offset = 0, .dropped_total = 0, .rows = makeLogRows(1)};
    in.query_condition_cache_entries = std::make_shared<QueryConditionCacheDelta::Entries>(QueryConditionCacheDelta::Entries{{
        .table_id = UUIDHelpers::generateV4(),
        .part_name = "all_1_1_0",
        .condition_hash = 0xDEADBEEFCAFEull,
        .condition = "equals(v, 42)",
        .unmatched_marks = MarkRanges{{0, 3}, {7, 9}},
        .marks_count = 10,
        .has_final_mark = true}});
    auto out = deserialize(serialize(in));
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->rows.rows(), 1u);
    ASSERT_TRUE(out.query_condition_cache_entries);
    ASSERT_EQ(out.query_condition_cache_entries->size(), 1u);
    const auto & expected = in.query_condition_cache_entries->front();
    const auto & entry = out.query_condition_cache_entries->front();
    EXPECT_EQ(entry.table_id, expected.table_id);
    EXPECT_EQ(entry.part_name, expected.part_name);
    EXPECT_EQ(entry.condition_hash, expected.condition_hash);
    EXPECT_EQ(entry.condition, expected.condition);
    EXPECT_EQ(entry.unmatched_marks, expected.unmatched_marks);
    EXPECT_EQ(entry.marks_count, expected.marks_count);
    EXPECT_EQ(entry.has_final_mark, expected.has_final_mark);
    /// Entry count 1, UUID 16, part name 10, hash 7, condition 14, marks count 1, flag 1, range count 1, ranges 4.
    EXPECT_EQ(out.query_condition_cache_payload_bytes, 55u);
}

/// The coordinator writes the entries into its cache, which indexes their marks without bounds checks.
TEST(TaskStatusSerialization, QueryConditionCachePayloadRejectsInconsistentMarks)
{
    auto make_entry = [](MarkRanges ranges, size_t marks_count, bool has_final_mark)
    {
        return QueryConditionCacheDelta::Entry{
            .table_id = UUIDHelpers::generateV4(),
            .part_name = "all_1_1_0",
            .condition_hash = 1,
            .condition = "equals(v, 42)",
            .unmatched_marks = std::move(ranges),
            .marks_count = marks_count,
            .has_final_mark = has_final_mark};
    };
    /// Not `MarkRange(5, 3)`: its constructor asserts the order, while the reader fills the fields directly.
    MarkRange reversed{};
    reversed.begin = 5;
    reversed.end = 3;

    for (const auto & bad : {
             make_entry({}, 0, true),         /// final mark without marks
             make_entry({{0, 11}}, 10, false), /// range past the last mark
             make_entry({reversed}, 10, false), /// reversed range
             make_entry({{0, 0}, {0, 0}, {0, 0}}, 2, false)}) /// more ranges than marks
    {
        auto in = makeStatus();
        in.query_condition_cache_entries = std::make_shared<QueryConditionCacheDelta::Entries>(QueryConditionCacheDelta::Entries{bad});
        try
        {
            deserialize(serialize(in));
            ADD_FAILURE() << "expected INCORRECT_DATA";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << e.message();
        }
    }

    /// The edges are valid: an empty range, and a range ending at the last mark.
    auto in = makeStatus();
    in.query_condition_cache_entries
        = std::make_shared<QueryConditionCacheDelta::Entries>(QueryConditionCacheDelta::Entries{make_entry({{4, 4}, {7, 10}}, 10, true)});
    EXPECT_EQ(deserialize(serialize(in)).query_condition_cache_entries->size(), 1u);
}

/// A logs payload without lines is still sent, so the coordinator sees the counters.
TEST(TaskStatusSerialization, EmptyLogsPayloadIsStillPresent)
{
    auto in = makeStatus();
    in.logs = TaskLogsPayload{};

    auto out = deserialize(serialize(in));
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->begin_offset, 0u);
    EXPECT_EQ(out.logs->dropped_total, 0u);
    EXPECT_EQ(out.logs->rows.rows(), 0u);
}

/// A payload tag this reader does not know is skipped by its length; what follows is still read.
TEST(TaskStatusSerialization, UnknownTagIsSkipped)
{
    auto in = makeStatus();
    in.logs = TaskLogsPayload{.begin_offset = 3, .dropped_total = 0, .rows = makeLogRows(2)};

    WriteBufferFromOwnString wb;
    writeFixedBody(in, wb);
    writeTaskStatusPayloadFrame(wb, /*tag=*/ 77, "junk!");
    writeTaskLogsPayloadFrame(wb, *in.logs);
    writeVarUInt(TASK_STATUS_PAYLOAD_END, wb);
    wb.finalize();

    auto out = deserialize(wb.str());
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->begin_offset, 3u);
    EXPECT_EQ(out.logs->rows.rows(), 2u);
}

/// A newer worker may add columns to the meta block. This reader takes the ones it knows by name.
TEST(TaskStatusSerialization, MetaBlockWithExtraColumnIsRead)
{
    auto in = makeStatus();
    WriteBufferFromOwnString wb;
    writeFixedBody(in, wb);
    WriteBufferFromOwnString payload;
    writeNative(payload, makeMetaBlock({{"begin_offset", 11}, {"dropped_total", 5}, {"bytes_dropped", 9999}}));
    writeNative(payload, makeLogRows(1));
    payload.finalize();
    writeTaskStatusPayloadFrame(wb, TASK_STATUS_PAYLOAD_LOGS, payload.stringView());
    writeVarUInt(TASK_STATUS_PAYLOAD_END, wb);
    wb.finalize();

    auto out = deserialize(wb.str());
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->begin_offset, 11u);
    EXPECT_EQ(out.logs->dropped_total, 5u);
    EXPECT_EQ(out.logs->rows.rows(), 1u);
}

/// Example of worker which may lack columns this reader knows. They read as their defaults.
TEST(TaskStatusSerialization, MetaBlockWithMissingColumnDefaults)
{
    auto in = makeStatus();
    WriteBufferFromOwnString wb;
    writeFixedBody(in, wb);
    WriteBufferFromOwnString payload;
    writeNative(payload, makeMetaBlock({{"begin_offset", 11}}));
    writeNative(payload, makeLogRows(0));
    payload.finalize();
    writeTaskStatusPayloadFrame(wb, TASK_STATUS_PAYLOAD_LOGS, payload.stringView());
    writeVarUInt(TASK_STATUS_PAYLOAD_END, wb);
    wb.finalize();

    auto out = deserialize(wb.str());
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->begin_offset, 11u);
    EXPECT_EQ(out.logs->dropped_total, 0u);
    EXPECT_EQ(out.logs->rows.rows(), 0u);
}

/// Bytes after the fields this reader knows inside a payload are skipped, so a payload can grow.
TEST(TaskStatusSerialization, TrailingBytesInsidePayloadAreSkipped)
{
    auto in = makeStatus();
    WriteBufferFromOwnString wb;
    writeFixedBody(in, wb);
    WriteBufferFromOwnString payload;
    writeNative(payload, makeMetaBlock({{"begin_offset", 1}, {"dropped_total", 2}}));
    writeNative(payload, makeLogRows(1));
    writeString("future third block", payload);
    payload.finalize();
    writeTaskStatusPayloadFrame(wb, TASK_STATUS_PAYLOAD_LOGS, payload.stringView());
    writeVarUInt(TASK_STATUS_PAYLOAD_END, wb);
    wb.finalize();

    auto out = deserialize(wb.str());
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->begin_offset, 1u);
    EXPECT_EQ(out.logs->rows.rows(), 1u);
}

namespace
{

const String task_query_id = "9f2c::stage_0_0";
const String initial_query_id = "q1";
const UUID worker_server_uuid = parseFromString<UUID>("6f4b4f2e-8a39-4b3c-9d6e-0d2b1f7a5c11");

QueryLogElement makeQueryLogElement(QueryLogElementType type, const String & query_id)
{
    QueryLogElement elem;
    elem.type = type;
    elem.event_time = 1765400000;
    elem.query_start_time = 1765400000;
    elem.query_duration_ms = type == QUERY_START ? 0 : 25;
    elem.read_rows = type == QUERY_START ? 0 : 65536;
    elem.query = "stage_0_0";
    elem.client_info.current_query_id = query_id;
    elem.client_info.initial_query_id = initial_query_id;
    elem.client_info.query_kind = ClientInfo::QueryKind::SECONDARY_QUERY;
    Settings settings;
    settings.set("max_threads", Field(UInt64(4)));
    elem.query_settings = settings.changedToPackedString();
    elem.profile_counters.emplace(ProfileEvents::global_counters.getPartiallyAtomicSnapshot());
    if (type == EXCEPTION_WHILE_PROCESSING)
    {
        elem.exception_code = 33;
        elem.exception = "Cannot read all data";
    }
    return elem;
}

/// The rows of one task as the worker builds them: a start and a finish.
Block buildTaskRows()
{
    VectorWithMemoryTracking<QueryLogElement> rows;
    rows.push_back(makeQueryLogElement(QUERY_START, task_query_id));
    rows.push_back(makeQueryLogElement(QUERY_FINISH, task_query_id));
    auto block = buildForwardedQueryLogBlock(rows);
    EXPECT_NE(block, nullptr);
    return *block;
}

void expectSameRows(const Block & expected, const Block & actual)
{
    ASSERT_EQ(expected.columns(), actual.columns());
    ASSERT_EQ(expected.rows(), actual.rows());
    for (size_t i = 0; i < expected.columns(); ++i)
    {
        const auto & e = expected.getByPosition(i);
        const auto & a = actual.getByPosition(i);
        EXPECT_EQ(e.name, a.name);
        EXPECT_TRUE(e.type->equals(*a.type)) << e.name;
        for (size_t row = 0; row < expected.rows(); ++row)
            EXPECT_EQ((*e.column)[row], (*a.column)[row]) << e.name << " row " << row;
    }
}

DistributedQueryTaskStatus makeEndedStatus(ConstBlockPtr query_log)
{
    DistributedQueryTaskStatus s;
    s.status = "Finished";
    s.query_log = std::move(query_log);
    s.query_log_server_uuid = worker_server_uuid;
    return s;
}

}

TEST(TaskCollectors, QueryLogParseAndFormat)
{
    auto parsed = TaskCollectors::parse("logs,query_log");
    EXPECT_TRUE(parsed.logs);
    EXPECT_TRUE(parsed.query_log);
    EXPECT_TRUE(TaskCollectors::parse("query_log").any());
    EXPECT_EQ(parsed.toString(), "logs,query_log");
    EXPECT_EQ(TaskCollectors::parse("query_log").toString(), "query_log");
}

/// Real rows of `system.query_log`, with `Settings`, `ProfileEvents` and `transaction_id`, through the payload and the
/// conversion to the coordinator's layout, come back unchanged.
TEST(ForwardedQueryLog, RealRowsRoundTrip)
{
    Block built = buildTaskRows();
    ASSERT_EQ(built.rows(), 2u);

    auto out = deserialize(serialize(makeEndedStatus(std::make_shared<const Block>(built))));
    EXPECT_TRUE(out.query_log_error.empty()) << out.query_log_error;
    ASSERT_NE(out.query_log, nullptr);
    /// The coordinator recognizes the rows it logged itself, as the task's worker, by the worker's `ServerUUID`.
    EXPECT_EQ(out.query_log_server_uuid, worker_server_uuid);

    Block converted = convertForwardedQueryLogRows(*out.query_log, task_query_id, initial_query_id);
    expectSameRows(built, converted);
    EXPECT_EQ(converted.getByName("query_id").column->getDataAt(1), std::string_view(task_query_id));
    EXPECT_EQ(converted.getByName("read_rows").column->getUInt(1), 65536u);

    /// The coordinator queues each row as the values of an element, and the flush appends them as they were.
    Block flushed = built.cloneEmpty();
    MutableColumns columns = flushed.mutateColumns();
    for (size_t row = 0; row < converted.rows(); ++row)
    {
        QueryLogElement elem;
        for (const auto & column : converted)
            elem.forwarded_row.push_back((*column.column)[row]);
        elem.appendToBlock(columns);
    }
    flushed.setColumns(std::move(columns));
    expectSameRows(built, flushed);
}

/// A payload the coordinator cannot read is reported, not thrown, and the payloads after it are still read.
TEST(ForwardedQueryLog, UnreadablePayloadIsRejectedNotThrown)
{
    auto in = makeStatus();
    in.logs = TaskLogsPayload{.begin_offset = 3, .dropped_total = 0, .rows = makeLogRows(2)};

    WriteBufferFromOwnString wb;
    writeFixedBody(in, wb);
    writeTaskStatusPayloadFrame(wb, TASK_STATUS_PAYLOAD_QUERY_LOG, "not a native block");
    writeTaskLogsPayloadFrame(wb, *in.logs);
    writeVarUInt(TASK_STATUS_PAYLOAD_END, wb);
    wb.finalize();

    auto out = deserialize(wb.str());
    EXPECT_EQ(out.query_log, nullptr);
    EXPECT_FALSE(out.query_log_error.empty());
    ASSERT_TRUE(out.logs.has_value());
    EXPECT_EQ(out.logs->rows.rows(), 2u);
}

TEST(ForwardedQueryLog, TooManyRowsAreRejected)
{
    auto column = ColumnUInt64::create();
    for (UInt64 i = 0; i <= MAX_FORWARDED_QUERY_LOG_ROWS_PER_TASK; ++i)
        column->insertValue(i);
    Block block;
    block.insert({std::move(column), DB::make_intrusive<DataTypeUInt64>(), "read_rows"});

    auto out = deserialize(serialize(makeEndedStatus(std::make_shared<const Block>(block))));
    EXPECT_EQ(out.query_log, nullptr);
    EXPECT_NE(out.query_log_error.find("at most"), String::npos) << out.query_log_error;
}

/// A worker of another version: a column the coordinator does not have is ignored, a missing one gets its default,
/// and a column of another type is cast.
TEST(ForwardedQueryLog, ConvertsByColumnName)
{
    Block worker = buildTaskRows();
    worker.erase("read_rows");

    auto extra = ColumnUInt64::create();
    extra->insertValue(1);
    extra->insertValue(2);
    worker.insert({std::move(extra), DB::make_intrusive<DataTypeUInt64>(), "column_of_a_newer_version"});

    /// An `Enum8` with a value this server does not have: the values the rows use still convert.
    auto & type_column = worker.getByName("type");
    auto values = typeid_cast<const DataTypeEnum8 &>(*type_column.type).getValues();
    values.emplace_back("TypeOfANewerVersion", 100);
    type_column.type = DB::make_intrusive<DataTypeEnum8>(values);

    Block converted = convertForwardedQueryLogRows(worker, task_query_id, initial_query_id);
    EXPECT_FALSE(converted.has("column_of_a_newer_version"));
    EXPECT_EQ(converted.getByName("read_rows").column->getUInt(1), 0u);
    EXPECT_EQ(converted.getByName("type").column->getInt(1), static_cast<Int64>(QUERY_FINISH));
    EXPECT_EQ(converted.columns(), QueryLogElement::getColumnsDescription().getAll().size());

    /// A value this server does not know cannot be written.
    auto type_values = IColumn::mutate(type_column.column);
    typeid_cast<ColumnInt8 &>(*type_values).getData()[1] = 100;
    type_column.column = std::move(type_values);
    EXPECT_ANY_THROW(convertForwardedQueryLogRows(worker, task_query_id, initial_query_id));
}

/// A column of the same enum type as this server's can still hold a value that is not in the enum.
TEST(ForwardedQueryLog, UnknownEnumValueOfTheSameTypeIsRejected)
{
    Block worker = buildTaskRows();
    auto & type_column = worker.getByName("type");
    auto type_values = IColumn::mutate(type_column.column);
    typeid_cast<ColumnInt8 &>(*type_values).getData()[1] = 100;
    type_column.column = std::move(type_values);
    EXPECT_ANY_THROW(convertForwardedQueryLogRows(worker, task_query_id, initial_query_id));
}

/// A row of another query never reaches this query's log.
TEST(ForwardedQueryLog, RowsOfAnotherQueryAreRejected)
{
    Block worker = buildTaskRows();
    EXPECT_ANY_THROW(convertForwardedQueryLogRows(worker, "9f2c::stage_0_1", initial_query_id));
    EXPECT_ANY_THROW(convertForwardedQueryLogRows(worker, task_query_id, "another_query"));
    EXPECT_NO_THROW(convertForwardedQueryLogRows(worker, task_query_id, initial_query_id));
}
