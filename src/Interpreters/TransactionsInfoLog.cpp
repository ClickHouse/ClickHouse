#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/TransactionsInfoLog.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <base/getThreadId.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUTImpl.h>
#include <Common/TransactionID.h>

namespace DB
{

ColumnsDescription TransactionsInfoLogElement::getColumnsDescription()
{
    auto type_enum = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Begin",           static_cast<Int8>(BEGIN)},
            {"Commit",          static_cast<Int8>(COMMIT)},
            {"Rollback",        static_cast<Int8>(ROLLBACK)},

            {"AddPart",         static_cast<Int8>(ADD_PART)},
            {"LockPart",        static_cast<Int8>(LOCK_PART)},
            {"UnlockPart",      static_cast<Int8>(UNLOCK_PART)},
        });

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "The hostname where transaction was executed."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"type", std::move(type_enum), "The type of the transaction. Possible values: Begin, Commit, Rollback, AddPart, LockPart, UnlockPart."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the entry."},
        {"event_time", make_intrusive<DataTypeDateTime64>(6), "Time of the entry"},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "The identifier of a thread."}, /// which thread?

        {"query_id", make_intrusive<DataTypeString>(), "The ID of a query executed in a scope of transaction."},
        {"tid", getTransactionIDDataType(), "The identifier of a transaction."},
        {"tid_hash", make_intrusive<DataTypeUInt64>(), "The hash of the identifier."},

        {"csn", make_intrusive<DataTypeUInt64>(), "The Commit Sequence Number"},

        {"database", make_intrusive<DataTypeString>(), "The name of the database the transaction was executed against."},
        {"table", make_intrusive<DataTypeString>(), "The name of the table the transaction was executed against."},
        {"uuid", make_intrusive<DataTypeUUID>(), "The uuid of the table the transaction was executed against."},
        {"part", make_intrusive<DataTypeString>(), "The name of the part participated in the transaction."}, // ?
    };
}

void TransactionsInfoLogElement::fillCommonFields(const TransactionInfoContext * context)
{
    event_time = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    thread_id = getThreadId();

    query_id = std::string(CurrentThread::getQueryId());

    if (!context)
        return;

    table = context->table;
    part_name = context->part_name;
}

void TransactionsInfoLogElement::appendToBlock(MutableColumns & columns) const
{
    chassert(type != UNKNOWN);
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(type);
    ++i;
    auto event_time_seconds = event_time / 1000000;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time_seconds).toUnderType());
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(thread_id);
    ++i;

    columns[i]->insert(query_id);
    ++i;
    columns[i]->insert(Tuple{tid.start_csn, tid.local_tid, tid.host_id, tid.session_node_version});
    ++i;
    columns[i]->insert(tid.getHash());
    ++i;

    columns[i]->insert(csn);
    ++i;

    columns[i]->insert(table.database_name);
    ++i;
    columns[i]->insert(table.table_name);
    ++i;
    columns[i]->insert(table.uuid);
    ++i;
    columns[i]->insert(part_name);
    ++i;
}


void tryWriteEventToSystemLog(LoggerPtr log,
                              TransactionsInfoLogElement::Type type, const TransactionID & tid,
                              const TransactionInfoContext & context)
try
{
    auto system_log =  Context::getGlobalContextInstance()->getTransactionsInfoLog();
    if (!system_log)
        return;

    system_log->add([&](TransactionsInfoLogElement & element)
    {
        element.type = type;
        element.tid = tid;
        element.fillCommonFields(&context);
    });
}
catch (...)
{
    tryLogCurrentException(log);
}

}
