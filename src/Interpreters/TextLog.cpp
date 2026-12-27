#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Interpreters/TextLog.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/ClickHouseRevision.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <array>

namespace DB
{

std::shared_ptr<TextLog::Queue> TextLog::getLogQueue(const SystemLogQueueSettings & settings)
{
    static std::shared_ptr<Queue> queue = std::make_shared<Queue>(settings);
    return queue;
}

ColumnsDescription TextLogElement::getColumnsDescription()
{
    auto priority_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
                {"Fatal",          static_cast<Int8>(Message::PRIO_FATAL)},
                {"Critical",       static_cast<Int8>(Message::PRIO_CRITICAL)},
                {"Error",          static_cast<Int8>(Message::PRIO_ERROR)},
                {"Warning",        static_cast<Int8>(Message::PRIO_WARNING)},
                {"Notice",         static_cast<Int8>(Message::PRIO_NOTICE)},
                {"Information",    static_cast<Int8>(Message::PRIO_INFORMATION)},
                {"Debug",          static_cast<Int8>(Message::PRIO_DEBUG)},
                {"Trace",          static_cast<Int8>(Message::PRIO_TRACE)},
                {"Test",           static_cast<Int8>(Message::PRIO_TEST)},
        });

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the entry."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Time of the entry."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Time of the entry with microseconds precision."},

        {"thread_name", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Name of the thread from which the logging was done."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "OS thread ID."},

        {"level", std::move(priority_datatype), "Entry level. Possible values: 1 or 'Fatal', 2 or 'Critical', 3 or 'Error', 4 or 'Warning', 5 or 'Notice', 6 or 'Information', 7 or 'Debug', 8 or 'Trace', 9 or 'Test'."},
        {"query_id", make_intrusive<DataTypeString>(), "ID of the query."},
        {"logger_name", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Name of the logger (e.g., DDLWorker)."},
        {"message", make_intrusive<DataTypeString>(), "The message itself."},

        {"revision", make_intrusive<DataTypeUInt32>(), "ClickHouse revision."},

        {"source_file", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Source file from which the logging was done."},
        {"source_line", make_intrusive<DataTypeUInt64>(), "Source line from which the logging was done."},

        {"message_format_string", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "A format string that was used to format the message."},
        {"value1", make_intrusive<DataTypeString>(), "Argument 1 that was used to format the message."},
        {"value2", make_intrusive<DataTypeString>(), "Argument 2 that was used to format the message."},
        {"value3", make_intrusive<DataTypeString>(), "Argument 3 that was used to format the message."},
        {"value4", make_intrusive<DataTypeString>(), "Argument 4 that was used to format the message."},
        {"value5", make_intrusive<DataTypeString>(), "Argument 5 that was used to format the message."},
        {"value6", make_intrusive<DataTypeString>(), "Argument 6 that was used to format the message."},
        {"value7", make_intrusive<DataTypeString>(), "Argument 7 that was used to format the message."},
        {"value8", make_intrusive<DataTypeString>(), "Argument 8 that was used to format the message."},
        {"value9", make_intrusive<DataTypeString>(), "Argument 9 that was used to format the message."},
        {"value10", make_intrusive<DataTypeString>(), "Argument 10 that was used to format the message."},
    };
}

void TextLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    /// Typed writes: `insert(Field)` on a `LowCardinality` column builds a temporary column per value.
    const auto & hostname = getFQDNOrHostName();
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(hostname.data(), hostname.size());
    ++i;
    const std::string_view clickhouse_version = VERSION_STRING;
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(clickhouse_version.data(), clickhouse_version.size());
    ++i;
    const std::string_view system_processor = SYSTEM_PROCESSOR;
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(system_processor.data(), system_processor.size());
    ++i;
    typeid_cast<ColumnUInt16 &>(*columns[i]).getData().push_back(static_cast<UInt16>(DateLUT::instance().toDayNum(event_time).toUnderType()));
    ++i;
    typeid_cast<ColumnUInt32 &>(*columns[i]).getData().push_back(static_cast<UInt32>(event_time));
    ++i;
    typeid_cast<ColumnDateTime64 &>(*columns[i]).getData().push_back(event_time_microseconds);
    ++i;

    auto thread_name_str = toString(thread_name);
    columns[i]->insertData(thread_name_str.data(), thread_name_str.size());
    ++i;
    typeid_cast<ColumnUInt64 &>(*columns[i]).getData().push_back(thread_id);
    ++i;

    typeid_cast<ColumnInt8 &>(*columns[i]).getData().push_back(static_cast<Int8>(level));
    ++i;
    typeid_cast<ColumnString &>(*columns[i]).insertData(query_id.data(), query_id.size());
    ++i;
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(logger_name.data(), logger_name.size());
    ++i;
    typeid_cast<ColumnString &>(*columns[i]).insertData(message.data(), message.size());
    ++i;

    typeid_cast<ColumnUInt32 &>(*columns[i]).getData().push_back(ClickHouseRevision::getVersionRevision());
    ++i;

    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(source_file.data(), source_file.size());
    ++i;
    typeid_cast<ColumnUInt64 &>(*columns[i]).getData().push_back(source_line);
    ++i;

    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(message_format_string.data(), message_format_string.size());
    ++i;
    for (const String * value : {&value1, &value2, &value3, &value4, &value5, &value6, &value7, &value8, &value9, &value10})
    {
        typeid_cast<ColumnString &>(*columns[i]).insertData(value->data(), value->size());
        ++i;
    }
}

TextLog::TextLog(ContextPtr context_,
                 const SystemLogSettings & settings)
    : SystemLog<TextLogElement>(context_, settings, getLogQueue(settings.queue_settings))
{
    /// The queue is process-wide (the logging channel has to reach it without a `Context`), so it outlives the
    /// `TextLog` that consumes it. `shutdown` marks it as shut down, so in a process that creates the global
    /// context more than once, every later `TextLog` would see a dead queue: its saving thread would exit at once,
    /// new messages would be dropped, and `SYSTEM FLUSH LOGS` would fail. This instance is a new consumer.
    queue->restart();
}

}
