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
#include <Core/ProtocolDefines.h>
#include <Core/Field.h>
#include <Core/Block.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnsNumber.h>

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
        cols[c++]->insert(Field(UInt64(1000 + row)));      // event_time
        cols[c++]->insert(Field(UInt64(2000 + row)));      // event_time_microseconds
        cols[c++]->insert(Field(String("worker-host")));   // host_name
        cols[c++]->insert(Field(String("q::stage_0_0")));  // query_id
        cols[c++]->insert(Field(UInt64(42)));              // thread_id
        cols[c++]->insert(Field(Int64(3)));                // priority
        cols[c++]->insert(Field(String("Executor")));      // source
        cols[c++]->insert(Field(String("some log line"))); // text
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

/// The reply body exactly as a worker from before log forwarding writes it, and exactly as a
/// coordinator from before log forwarding reads it. Pinned here so a change to the fixed body
/// shows up as a test failure.
void writeFixedBodyAsOldWorker(const DistributedQueryTaskStatus & s, WriteBuffer & out)
{
    writeStringBinary(s.status, out);
    writeStringBinary(s.error_message, out);
    s.progress.write(out, DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS);
    writeIntBinary(s.error_code, out);
}

void readFixedBodyAsOldCoordinator(DistributedQueryTaskStatus & s, ReadBuffer & in)
{
    readStringBinary(s.status, in);
    readStringBinary(s.error_message, in);
    s.progress.read(in, DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS);
    readIntBinary(s.error_code, in);
}

String serialize(const DistributedQueryTaskStatus & s, const TaskCollectors & collectors)
{
    WriteBufferFromOwnString wb;
    s.write(wb, collectors);
    wb.finalize();
    return wb.str();
}

DistributedQueryTaskStatus deserialize(const String & bytes)
{
    ReadBufferFromString rb(bytes);
    DistributedQueryTaskStatus out;
    out.read(rb, DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS);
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
}

/// A worker that was not asked to collect anything writes the fixed body and nothing else, byte for
/// byte what a pre-logs worker writes. A pre-logs coordinator can read it.
TEST(TaskStatusSerialization, NoCollectorsWritesOnlyTheFixedBody)
{
    auto in = makeStatus();
    String bytes = serialize(in, TaskCollectors{});

    WriteBufferFromOwnString expected;
    writeFixedBodyAsOldWorker(in, expected);
    expected.finalize();
    EXPECT_EQ(bytes, expected.str());

    ReadBufferFromString rb(bytes);
    DistributedQueryTaskStatus out;
    readFixedBodyAsOldCoordinator(out, rb);
    EXPECT_TRUE(rb.eof());
    EXPECT_EQ(out.status, in.status);
    EXPECT_EQ(out.error_code, in.error_code);
}

/// A pre-logs worker never appends payloads. The new reader sees the body end and reports no logs.
TEST(TaskStatusSerialization, OldWorkerReplyReadsAsNoLogs)
{
    auto in = makeStatus();
    WriteBufferFromOwnString wb;
    writeFixedBodyAsOldWorker(in, wb);
    wb.finalize();

    auto out = deserialize(wb.str());
    EXPECT_EQ(out.status, in.status);
    EXPECT_EQ(out.error_message, in.error_message);
    EXPECT_EQ(out.error_code, in.error_code);
    expectProgressEq(out.progress, in.progress);
    EXPECT_FALSE(out.logs.has_value());
}

TEST(TaskStatusSerialization, LogsPayloadRoundTrip)
{
    auto in = makeStatus();
    in.logs = TaskLogsPayload{.begin_offset = 250, .dropped_total = 17, .rows = makeLogRows(5)};
    TaskCollectors collectors;
    collectors.logs = true;

    auto out = deserialize(serialize(in, collectors));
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

/// While logs are collected the payload is on every reply, also when the worker has nothing to send.
TEST(TaskStatusSerialization, EmptyLogsPayloadIsStillPresent)
{
    auto in = makeStatus();
    TaskCollectors collectors;
    collectors.logs = true;

    auto out = deserialize(serialize(in, collectors));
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
    writeFixedBodyAsOldWorker(in, wb);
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
    writeFixedBodyAsOldWorker(in, wb);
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
    writeFixedBodyAsOldWorker(in, wb);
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
    writeFixedBodyAsOldWorker(in, wb);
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
    elem.query_settings.emplace();
    elem.query_settings->add("max_threads", "4");
    elem.profile_counters = ProfileEvents::global_counters.getPartiallyAtomicSnapshot();
    if (type == EXCEPTION_WHILE_PROCESSING)
    {
        elem.exception_code = 33;
        elem.exception = "Cannot read all data";
    }
    return elem;
}

/// The rows of one task as the worker renders them: a start and a finish, through the registry as `executeQuery` adds them.
Block renderTaskRows()
{
    auto rows = std::make_shared<ForwardedQueryLogRows>();
    auto & registry = ForwardedQueryLogRegistry::instance();
    registry.registerTask(task_query_id, rows);
    registry.add(makeQueryLogElement(QUERY_START, task_query_id));
    /// A row of another query the task runs, such as a dictionary load, is not the task's.
    registry.add(makeQueryLogElement(QUERY_START, "dictionary_load"));
    registry.add(makeQueryLogElement(QUERY_FINISH, task_query_id));
    registry.unregisterTask(task_query_id);
    /// After the task has ended nothing is kept.
    registry.add(makeQueryLogElement(EXCEPTION_WHILE_PROCESSING, task_query_id));

    auto block = rows->render();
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
    return s;
}

TaskCollectors queryLogCollector()
{
    TaskCollectors collectors;
    collectors.query_log = true;
    return collectors;
}

}

TEST(TaskCollectors, QueryLogParseAndFormat)
{
    auto parsed = TaskCollectors::parse("logs,query_log");
    EXPECT_TRUE(parsed.logs);
    EXPECT_TRUE(parsed.query_log);
    EXPECT_TRUE(TaskCollectors::parse("query_log").any());
    EXPECT_EQ(parsed.toString(), "logs,query_log");
    EXPECT_EQ(queryLogCollector().toString(), "query_log");
}

/// Real rows of `system.query_log`, with `Settings`, `ProfileEvents` and `transaction_id`, through the payload and the
/// conversion to the coordinator's layout, come back unchanged.
TEST(ForwardedQueryLog, RealRowsRoundTrip)
{
    Block rendered = renderTaskRows();
    ASSERT_EQ(rendered.rows(), 2u);

    auto out = deserialize(serialize(makeEndedStatus(std::make_shared<const Block>(rendered)), queryLogCollector()));
    EXPECT_TRUE(out.query_log_error.empty()) << out.query_log_error;
    ASSERT_NE(out.query_log, nullptr);

    Block converted = convertForwardedQueryLogRows(*out.query_log, task_query_id, initial_query_id);
    expectSameRows(rendered, converted);
    EXPECT_EQ(converted.getByName("query_id").column->getDataAt(1), std::string_view(task_query_id));
    EXPECT_EQ(converted.getByName("read_rows").column->getUInt(1), 65536u);

    /// The coordinator queues each row as the values of an element, and the flush appends them as they were.
    Block flushed = rendered.cloneEmpty();
    MutableColumns columns = flushed.mutateColumns();
    for (size_t row = 0; row < converted.rows(); ++row)
    {
        QueryLogElement elem;
        for (const auto & column : converted)
            elem.forwarded_row.push_back((*column.column)[row]);
        elem.appendToBlock(columns);
    }
    flushed.setColumns(std::move(columns));
    expectSameRows(rendered, flushed);
}

/// The frame is written only when the coordinator asked for it and the task has rows, so a running task costs nothing.
TEST(ForwardedQueryLog, FrameOnlyWhenAskedAndPresent)
{
    auto rows = std::make_shared<const Block>(renderTaskRows());
    TaskCollectors logs_only;
    logs_only.logs = true;
    TaskCollectors both = logs_only;
    both.query_log = true;

    EXPECT_EQ(serialize(makeEndedStatus(rows), logs_only), serialize(makeEndedStatus(nullptr), logs_only));
    EXPECT_EQ(serialize(makeEndedStatus(nullptr), both), serialize(makeEndedStatus(nullptr), logs_only));
    EXPECT_NE(serialize(makeEndedStatus(rows), both), serialize(makeEndedStatus(nullptr), both));

    auto out = deserialize(serialize(makeEndedStatus(nullptr), both));
    EXPECT_EQ(out.query_log, nullptr);
    EXPECT_TRUE(out.query_log_error.empty());
}

/// A payload the coordinator cannot read is reported, not thrown, and the payloads after it are still read.
TEST(ForwardedQueryLog, UnreadablePayloadIsRejectedNotThrown)
{
    auto in = makeStatus();
    in.logs = TaskLogsPayload{.begin_offset = 3, .dropped_total = 0, .rows = makeLogRows(2)};

    WriteBufferFromOwnString wb;
    writeFixedBodyAsOldWorker(in, wb);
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
    block.insert({std::move(column), std::make_shared<DataTypeUInt64>(), "read_rows"});

    auto out = deserialize(serialize(makeEndedStatus(std::make_shared<const Block>(block)), queryLogCollector()));
    EXPECT_EQ(out.query_log, nullptr);
    EXPECT_NE(out.query_log_error.find("at most"), String::npos) << out.query_log_error;
}

/// A worker of another version: a column the coordinator does not have is ignored, a missing one gets its default,
/// and a column of another type is cast.
TEST(ForwardedQueryLog, ConvertsByColumnName)
{
    Block worker = renderTaskRows();
    worker.erase("read_rows");

    auto extra = ColumnUInt64::create();
    extra->insertValue(1);
    extra->insertValue(2);
    worker.insert({std::move(extra), std::make_shared<DataTypeUInt64>(), "column_of_a_newer_version"});

    /// An `Enum8` with a value this server does not have: the values the rows use still convert.
    auto & type_column = worker.getByName("type");
    auto values = typeid_cast<const DataTypeEnum8 &>(*type_column.type).getValues();
    values.emplace_back("TypeOfANewerVersion", 100);
    type_column.type = std::make_shared<DataTypeEnum8>(values);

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

/// A row of another query never reaches this query's log.
TEST(ForwardedQueryLog, RowsOfAnotherQueryAreRejected)
{
    Block worker = renderTaskRows();
    EXPECT_ANY_THROW(convertForwardedQueryLogRows(worker, "9f2c::stage_0_1", initial_query_id));
    EXPECT_ANY_THROW(convertForwardedQueryLogRows(worker, task_query_id, "another_query"));
    EXPECT_NO_THROW(convertForwardedQueryLogRows(worker, task_query_id, initial_query_id));
}
