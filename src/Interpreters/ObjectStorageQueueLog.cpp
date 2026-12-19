#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeMap.h>
#include <Interpreters/ProfileEventsExt.h>
#include <DataTypes/DataTypeEnum.h>
#include <Interpreters/ObjectStorageQueueLog.h>


namespace DB
{

ColumnsDescription ObjectStorageQueueLogElement::getColumnsDescription()
{
    auto status_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Processed", static_cast<Int8>(ObjectStorageQueueLogElement::ObjectStorageQueueStatus::Processed)},
            {"Failed", static_cast<Int8>(ObjectStorageQueueLogElement::ObjectStorageQueueStatus::Failed)},
        });

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname"},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Event date of writing this log row"},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Event time of writing this log row"},
        {"database", make_intrusive<DataTypeString>(), "The name of the database where the queue table (`S3Queue` or `AzureQueue`) lives."},
        {"table", make_intrusive<DataTypeString>(), "The name of the queue table (`S3Queue` or `AzureQueue`)."},
        {"uuid", make_intrusive<DataTypeString>(), "The UUID of the queue table (`S3Queue` or `AzureQueue`)."},
        {"file_name", make_intrusive<DataTypeString>(), "File name of the processing file."},
        {"rows_processed", make_intrusive<DataTypeUInt64>(), "Number of processed rows."},
        {"status", status_datatype, "Status of the processing file."},
        {"processing_start_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "Time of the start of processing the file."},
        {"processing_end_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "Time of the end of processing the file."},
        {"exception", make_intrusive<DataTypeString>(), "Exception message if happened."},
        {"commit_id", make_intrusive<DataTypeUInt64>(), "Id of the transaction in which this file was committed."},
        {"commit_time", make_intrusive<DataTypeDateTime>(), "Time of committing file in keeper (as either failed or processed)."},
        {"transaction_start_time", make_intrusive<DataTypeDateTime>(), "Time when the whole processing transaction started."},
        {"get_object_time_ms", make_intrusive<DataTypeUInt64>(), "Time which took us to find the object in object storage."},
    };
}

void ObjectStorageQueueLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;
    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(database);
    ++i;
    columns[i]->insert(table);
    ++i;
    columns[i]->insert(uuid);
    ++i;
    columns[i]->insert(file_name);
    ++i;
    columns[i]->insert(rows_processed);
    ++i;
    columns[i]->insert(status);
    ++i;

    if (processing_start_time)
    {
        columns[i]->insert(processing_start_time);
        ++i;
    }
    else
    {
        columns[i]->insertDefault();
        ++i;
    }

    if (processing_end_time)
    {
        columns[i]->insert(processing_end_time);
        ++i;
    }
    else
    {
        columns[i]->insertDefault();
        ++i;
    }

    columns[i]->insert(exception);
    ++i;

    columns[i]->insert(commit_id);
    ++i;
    columns[i]->insert(commit_time);
    ++i;
    columns[i]->insert(transaction_start_time);
    ++i;
    columns[i]->insert(get_object_time_ms);
    ++i;
}

}
