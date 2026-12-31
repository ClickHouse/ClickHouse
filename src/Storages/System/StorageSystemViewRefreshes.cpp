#include <Core/ServerSettings.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemViewRefreshes.h>

#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Storages/MaterializedView/RefreshTask.h>


namespace DB
{

namespace ServerSetting
{
extern const ServerSettingsString default_replica_name;
}


ColumnsDescription StorageSystemViewRefreshes::getColumnsDescription()
{
    return ColumnsDescription{
        {"database", make_intrusive<DataTypeString>(), "The name of the database the table is in."},
        {"view", make_intrusive<DataTypeString>(), "Table name."},
        {"uuid", make_intrusive<DataTypeUUID>(), "Table uuid (Atomic database)."},
        {"status", make_intrusive<DataTypeString>(), "Current state of the refresh."},
        {"last_success_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()),
            "Time when the latest successful refresh started. NULL if no successful refresh is known: none has happened since the table was created, or the view did not restore its state across a server restart."},
        {"last_success_duration_ms", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "How long the latest refresh took."},
        {"last_refresh_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()),
            "Time when the latest refresh attempt finished (if known) or started (if unknown or still running). NULL if no refresh attempt is known: none has happened since the table was created, or the view did not restore its state across a server restart."},
        {"last_refresh_replica", make_intrusive<DataTypeString>(), "If coordination is enabled, name of the replica that made the current (if running) or previous (if not running) refresh attempt."},
        {"next_refresh_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "Time at which the next refresh is scheduled to start on this replica (unless another replica starts it first). NULL if the next refresh time is not currently known, e.g. when waiting for dependencies (status `WaitingForDependencies` or `MissingDependencies`)."},
        {"exception", make_intrusive<DataTypeString>(), "Error message from previous attempt if it failed."},
        {"retry", make_intrusive<DataTypeUInt64>(), "How many failed attempts there were so far, for the current refresh. Not available if status is `RunningOnAnotherReplica`."},
        {"progress", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>()), "Progress of the current running or most recently completed refresh at the given replica, between 0 and 1. NULL if status is `RunningOnAnotherReplica` or the refresh is not running."},
        {"read_rows", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Number of rows read by the current running or most recently completed refresh at the given replica. NULL if status is `RunningOnAnotherReplica`."},
        {"read_bytes", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Number of bytes read by the current running or most recently completed refresh at the given replica. NULL if status is `RunningOnAnotherReplica`"},
        {"total_rows", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Estimated total number of rows that need to be read by the current running or most recently completed refresh at the given replica. NULL if status is `RunningOnAnotherReplica`"},
        {"written_rows", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Number of rows written by the current running or most recently completed refresh at the given replica. NULL if status is `RunningOnAnotherReplica`"},
        {"written_bytes", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Number of bytes written by the current running or most recently completed refresh at the given replica. NULL if status is `RunningOnAnotherReplica`"},
    };
}

void StorageSystemViewRefreshes::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto access = context->getAccess();
    auto valid_access = AccessType::SHOW_TABLES;
    bool check_access_for_tables = !access->isGranted(valid_access);

    for (const RefreshTaskPtr & task : context->getRefreshSet().getTasks())
    {
        RefreshTask::Info refresh = task->getInfo();

        if (check_access_for_tables && !access->isGranted(valid_access, refresh.view_id.getDatabaseName(), refresh.view_id.getTableName()))
            continue;

        std::size_t i = 0;
        res_columns[i]->insert(refresh.view_id.getDatabaseName());
        ++i;
        res_columns[i]->insert(refresh.view_id.getTableName());
        ++i;
        res_columns[i]->insert(refresh.view_id.uuid);
        ++i;
        res_columns[i]->insert(toString(refresh.state));
        ++i;

        if (refresh.znode.last_success_time.time_since_epoch().count() == 0)
        {
            res_columns[i]->insertDefault(); // NULL
            ++i;
            res_columns[i]->insertDefault();
            ++i;
        }
        else
        {
            res_columns[i]->insert(refresh.znode.last_success_time.time_since_epoch().count());
            ++i;
            res_columns[i]->insert(refresh.znode.last_success_duration.count());
            ++i;
        }

        if (refresh.znode.last_attempt_time.time_since_epoch().count() == 0)
        {
            res_columns[i]->insertDefault();
            ++i;
        }
        else
        {
            res_columns[i]->insert(refresh.znode.last_attempt_time.time_since_epoch().count());
            ++i;
        }
        res_columns[i]->insert(refresh.znode.last_attempt_replica);
        ++i;

        if (refresh.next_refresh_time == std::chrono::system_clock::time_point::max())
        {
            res_columns[i]->insertDefault(); // NULL when waiting indefinitely (e.g. dependencies not satisfied)
            ++i;
        }
        else
        {
            res_columns[i]->insert(std::chrono::duration_cast<std::chrono::seconds>(refresh.next_refresh_time.time_since_epoch()).count());
            ++i;
        }

        if (refresh.unexpected_error.has_value())
        {
            res_columns[i]->insert(*refresh.unexpected_error);
            ++i;
        }
        else if (!refresh.znode.last_attempt_error.empty())
        {
            res_columns[i]->insert(refresh.znode.last_attempt_error);
            ++i;
        }
        else if (refresh.refresh_running)
        {
            res_columns[i]->insert(refresh.znode.previous_attempt_error);
            ++i;
        }
        else if (refresh.znode.last_attempt_succeeded || refresh.znode.last_attempt_time.time_since_epoch().count() == 0)
        {
            res_columns[i]->insertDefault();
            ++i;
        }
        else
        {
            res_columns[i]->insert("Replica went away");
            ++i;
        }

        Int64 retries = refresh.znode.attempt_number;
        if (refresh.refresh_running && retries)
            retries -= 1;
        res_columns[i]->insert(retries);
        ++i;
        if (refresh.znode.last_attempt_replica.empty() || refresh.replica_name == refresh.znode.last_attempt_replica)
        {
            res_columns[i]->insert(
                static_cast<double>(refresh.progress.read_rows)
                / static_cast<double>(std::max(refresh.progress.total_rows_to_read, UInt64(1))));
            ++i;
            res_columns[i]->insert(refresh.progress.read_rows);
            ++i;
            res_columns[i]->insert(refresh.progress.read_bytes);
            ++i;
            res_columns[i]->insert(refresh.progress.total_rows_to_read);
            ++i;
            res_columns[i]->insert(refresh.progress.written_rows);
            ++i;
            res_columns[i]->insert(refresh.progress.written_bytes);
            ++i;
        }
        else
        {
            res_columns[i]->insert(Field());
            ++i;
            res_columns[i]->insert(Field());
            ++i;
            res_columns[i]->insert(Field());
            ++i;
            res_columns[i]->insert(Field());
            ++i;
            res_columns[i]->insert(Field());
            ++i;
            res_columns[i]->insert(Field());
            ++i;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemViewRefreshes) }
