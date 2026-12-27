#include <Columns/ColumnArray.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Storages/System/StorageSystemUserProcesses.h>


namespace DB
{

ColumnsDescription StorageSystemUserProcesses::getColumnsDescription()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    auto description = ColumnsDescription
    {
        {"user", make_intrusive<DataTypeString>(), "User name."},
        {"memory_usage", make_intrusive<DataTypeInt64>(), "Sum of RAM used by all processes of the user. It might not include some types of dedicated memory. See the max_memory_usage setting."},
        {"peak_memory_usage", make_intrusive<DataTypeInt64>(), "The peak of memory usage of the user. It can be reset when no queries are run for the user."},
        {"ProfileEvents", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "Summary of ProfileEvents that measure different metrics for the user. The description of them could be found in the table system.events"},
    };

    description.setAliases({
        {"ProfileEvents.Names", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())}, "mapKeys(ProfileEvents)"},
        {"ProfileEvents.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>())}, "mapValues(ProfileEvents)"}
    });

    return description;
}

void StorageSystemUserProcesses::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto user_info = context->getProcessList().getUserInfo(true);

    for (const auto & [user, info] : user_info)
    {
        size_t i = 0;

        res_columns[i]->insert(user);
        ++i;
        res_columns[i]->insert(info.memory_usage);
        ++i;
        res_columns[i]->insert(info.peak_memory_usage);
        ++i;
        {
            IColumn * column = res_columns[i].get();
            ++i;

            if (info.profile_counters)
                ProfileEvents::dumpToMapColumn(*info.profile_counters, column, true);
            else
            {
                column->insertDefault();
            }
        }
    }
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemUserProcesses) }
