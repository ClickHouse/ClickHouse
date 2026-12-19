#include <Storages/System/StorageSystemQuotaLimits.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnNullable.h>
#include <Interpreters/Context.h>
#include <Access/AccessControl.h>
#include <Access/Quota.h>
#include <Access/Common/AccessFlags.h>
#include <base/range.h>
#include <boost/range/algorithm_ext/push_back.hpp>


namespace DB
{

namespace
{
    void addValue(IColumn & out_column, NullMap & out_column_null_map, QuotaValue value, const QuotaTypeInfo & type_info)
    {
        out_column_null_map.push_back(false);
        if (type_info.output_as_float)
            static_cast<ColumnFloat64 &>(out_column)
                .getData()
                .push_back(static_cast<double>(value) / static_cast<double>(type_info.output_denominator));
        else
            static_cast<ColumnUInt64 &>(out_column).getData().push_back(value / type_info.output_denominator);
    }

    void addValue(IColumn & out_column, NullMap & out_column_null_map, std::optional<QuotaValue> value, const QuotaTypeInfo & type_info)
    {
        if (value)
            addValue(out_column, out_column_null_map, *value, type_info);
        else
        {
            out_column_null_map.push_back(true);
            out_column.insertDefault();
        }
    }
}


ColumnsDescription StorageSystemQuotaLimits::getColumnsDescription()
{
    ColumnsDescription result
    {
        {"quota_name", make_intrusive<DataTypeString>(), "Quota name."},
        {"duration", make_intrusive<DataTypeUInt32>(), "Length of the time interval for calculating resource consumption, in seconds."},
        {"is_randomized_interval", make_intrusive<DataTypeUInt8>(),
            "Boolean value. It shows whether the interval is randomized. "
            "Interval always starts at the same time if it is not randomized. "
            "For example, an interval of 1 minute always starts at an integer number of minutes "
            "(i.e. it can start at 11:20:00, but it never starts at 11:20:01), "
            "an interval of one day always starts at midnight UTC. "
            "If interval is randomized, the very first interval starts at random time, "
            "and subsequent intervals starts one by one. Values: "
            "0 — Interval is not randomized, "
            "1 — Interval is randomized."
        },
    };

    for (auto quota_type : collections::range(QuotaType::MAX))
    {
        const auto & type_info = QuotaTypeInfo::get(quota_type);
        String column_name = "max_" + type_info.name;
        DataTypePtr data_type;
        if (type_info.output_as_float)
            data_type = make_intrusive<DataTypeFloat64>();
        else
            data_type = make_intrusive<DataTypeUInt64>();

        result.add({column_name, make_intrusive<DataTypeNullable>(data_type), type_info.max_allowed_usage_description});
    }

    result.add({"max_profile_events", make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeUInt64>()),
        "Maximum allowed consumption of each profile event the quota defines a limit over. A value of 0 means the event is only tracked, without a limit."});

    return result;
}


void StorageSystemQuotaLimits::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// If "select_from_system_db_requires_grant" is enabled the access rights were already checked in InterpreterSelectQuery.
    const auto & access_control = context->getAccessControl();
    if (!access_control.doesSelectFromSystemDatabaseRequireGrant())
        context->checkAccess(AccessType::SHOW_QUOTAS);

    std::vector<UUID> ids = access_control.findAll<Quota>();

    size_t column_index = 0;
    auto & column_quota_name = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_duration = assert_cast<ColumnUInt32 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_is_randomized_interval = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;

    IColumn * column_max[static_cast<size_t>(QuotaType::MAX)];
    NullMap * column_max_null_map[static_cast<size_t>(QuotaType::MAX)];
    for (auto quota_type : collections::range(QuotaType::MAX))
    {
        auto quota_type_i = static_cast<size_t>(quota_type);
        column_max[quota_type_i] = &assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn();
        column_max_null_map[quota_type_i] = &assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
        ++column_index;
    }

    auto & column_max_profile_events = assert_cast<ColumnMap &>(*res_columns[column_index]);
    ++column_index;

    auto add_row = [&](const String & quota_name, const Quota::Limits & limits)
    {
        column_quota_name.insertData(quota_name.data(), quota_name.length());
        column_duration.push_back(static_cast<UInt32>(limits.duration.count()));
        column_is_randomized_interval.push_back(limits.randomize_interval);

        for (auto quota_type : collections::range(QuotaType::MAX))
        {
            auto quota_type_i = static_cast<size_t>(quota_type);
            const auto & type_info = QuotaTypeInfo::get(quota_type);
            addValue(*column_max[quota_type_i], *column_max_null_map[quota_type_i], limits.max[quota_type_i], type_info);
        }

        Map max_profile_events_map;
        max_profile_events_map.reserve(limits.profile_events_max.size());
        for (const auto & [event_name, event_max] : limits.profile_events_max)
            max_profile_events_map.push_back(Tuple{event_name, event_max});
        column_max_profile_events.insert(max_profile_events_map);
    };

    auto add_rows = [&](const String & quota_name, const std::vector<Quota::Limits> & all_limits)
    {
        for (const auto & limits : all_limits)
            add_row(quota_name, limits);
    };

    for (const auto & id : ids)
    {
        auto quota = access_control.tryRead<Quota>(id);
        if (!quota)
            continue;

        add_rows(quota->getName(), quota->all_limits);
    }
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemQuotaLimits) }
