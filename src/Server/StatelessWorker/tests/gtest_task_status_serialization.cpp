#include <gtest/gtest.h>

#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Formats/NativeWriter.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Core/ProtocolDefines.h>
#include <Core/Field.h>
#include <Core/Block.h>
#include <Core/UUID.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

using namespace DB;
using namespace std::literals;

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
    s.write(wb);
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

String serialize(const DistributedQueryTaskStatuses & reply)
{
    WriteBufferFromOwnString wb;
    reply.write(wb);
    wb.finalize();
    return wb.str();
}

/// The reply is written as `bytes`, and reading `bytes` loses no field.
void expectGoldenBytes(const DistributedQueryTaskStatuses & reply, std::string_view bytes)
{
    EXPECT_EQ(serialize(reply), bytes);

    ReadBufferFromString rb(bytes);
    DistributedQueryTaskStatuses out;
    out.read(rb);
    EXPECT_TRUE(rb.eof()) << "reader left bytes unread";
    EXPECT_EQ(serialize(out), bytes);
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

/// The bytes of a reply are fixed: a coordinator of another release reads them. Do not update them for a change of the
/// format, write the new layout only for a coordinator that reads it.
TEST(TaskStatusSerialization, GoldenBytesOfStatusesReply)
{
    DistributedQueryTaskStatuses reply;
    auto & running = reply.entries.emplace_back(DistributedQueryTaskStatusEntry{.task_id = "t1", .status = {}}).status;
    running.status = "Running";
    running.progress.read_rows = 1;
    running.progress.read_bytes = 2;
    running.progress.total_rows_to_read = 3;
    running.progress.total_bytes_to_read = 99;
    running.progress.written_rows = 4;
    running.progress.written_bytes = 5;
    running.progress.elapsed_ns = 300;
    auto & failed = reply.entries.emplace_back(DistributedQueryTaskStatusEntry{.task_id = "t2", .status = {}}).status;
    failed.status = "Failed";
    failed.error_message = "boom";
    failed.error_code = 395;

    expectGoldenBytes(reply,
        "\x02" "Ok"
        "\x02"                      /// number of tasks
        "\x02" "t1"
        "\x07" "Running"
        "\x00"                      /// error message
        "\x01\x02\x03"              /// progress: read rows, read bytes, total rows; the total bytes are not written
        "\x04\x05\xAC\x02"          /// progress: written rows, written bytes, elapsed nanoseconds
        "\x00\x00\x00\x00"          /// error code
        "\x00"                      /// end of the payloads
        "\x02" "t2"
        "\x06" "Failed"
        "\x04" "boom"
        "\x00\x00\x00\x00\x00\x00"  /// progress
        "\x8B\x01\x00\x00"          /// error code
        "\x00"sv);                  /// end of the payloads

    DistributedQueryTaskStatuses lost;
    lost.query_known = false;
    expectGoldenBytes(lost,
        "\x0A" "Query lost"
        "\x00"sv);                  /// number of tasks
}

/// As above, for the logs and the query condition cache entries that follow the fixed part of a status.
TEST(TaskStatusSerialization, GoldenBytesOfStatusPayloads)
{
    UUID table_id;
    UUIDHelpers::getHighBytes(table_id) = 0x0001020304050607ull;
    UUIDHelpers::getLowBytes(table_id) = 0x08090A0B0C0D0E0Full;

    DistributedQueryTaskStatuses reply;
    auto & finished = reply.entries.emplace_back(DistributedQueryTaskStatusEntry{.task_id = "t1", .status = {}}).status;
    finished.status = "Finished";
    finished.logs = TaskLogsPayload{.begin_offset = 7, .dropped_total = 2, .rows = makeLogRows(1)};
    finished.query_condition_cache_entries = std::make_shared<QueryConditionCacheDelta::Entries>(QueryConditionCacheDelta::Entries{{
        .table_id = table_id,
        .part_name = "all_1_1_0",
        .condition_hash = 300,
        .condition = "equals(v, 42)",
        .unmatched_marks = MarkRanges{{0, 3}, {7, 9}},
        .marks_count = 10,
        .has_final_mark = true}});

    expectGoldenBytes(reply,
        "\x02" "Ok"
        "\x01"                      /// number of tasks
        "\x02" "t1"
        "\x08" "Finished"
        "\x00"                      /// error message
        "\x00\x00\x00\x00\x00\x00"  /// progress
        "\x00\x00\x00\x00"          /// error code

        "\x01" "\x8B\x02"          /// logs: tag, length
        "\x02" "\x01"              /// counters: columns, rows
        "\x0C" "begin_offset" "\x06" "UInt64" "\x07\x00\x00\x00\x00\x00\x00\x00"
        "\x0D" "dropped_total" "\x06" "UInt64" "\x02\x00\x00\x00\x00\x00\x00\x00"
        "\x08" "\x01"              /// lines: columns, rows
        "\x0A" "event_time" "\x08" "DateTime" "\xE8\x03\x00\x00"
        "\x17" "event_time_microseconds" "\x06" "UInt32" "\xD0\x07\x00\x00"
        "\x09" "host_name" "\x06" "String" "\x0B" "worker-host"
        "\x08" "query_id" "\x06" "String" "\x0C" "q::stage_0_0"
        "\x09" "thread_id" "\x06" "UInt64" "\x2A\x00\x00\x00\x00\x00\x00\x00"
        "\x08" "priority" "\x04" "Int8" "\x03"
        "\x06" "source" "\x06" "String" "\x08" "Executor"
        "\x04" "text" "\x06" "String" "\x0D" "some log line"

        "\x02" "\x32"              /// query condition cache: tag, length
        "\x01"                      /// number of entries
        "\x07\x06\x05\x04\x03\x02\x01\x00\x0F\x0E\x0D\x0C\x0B\x0A\x09\x08"
        "\x09" "all_1_1_0"
        "\xAC\x02"                  /// condition hash
        "\x0D" "equals(v, 42)"
        "\x0A" "\x01"              /// number of marks, has the final mark
        "\x02" "\x00\x03" "\x07\x09" /// mark ranges
        "\x00"sv);                  /// end of the payloads
}
