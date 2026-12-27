#include <Storages/System/StorageSystemQuotaUsage.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnNullable.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/Context.h>
#include <Access/AccessControl.h>
#include <Access/QuotaUsage.h>
#include <Access/Common/AccessFlags.h>
#include <base/range.h>
#include <algorithm>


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


ColumnsDescription StorageSystemQuotaUsage::getColumnsDescription()
{
    return getColumnsDescriptionImpl(/* add_column_is_current = */ false);
}

ColumnsDescription StorageSystemQuotaUsage::getColumnsDescriptionImpl(bool add_column_is_current)
{
    ColumnsDescription description
    {
        {"quota_name", make_intrusive<DataTypeString>(), "Quota name."},
        {"quota_key", make_intrusive<DataTypeString>(), "Key value."}
    };

    if (add_column_is_current)
        description.add({"is_current", make_intrusive<DataTypeUInt8>(), "Quota usage for current user."});

    description.add({
        "start_time",
        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()),
        "Start time for calculating resource consumption."
    });
    description.add({
        "end_time",
        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()),
        "End time for calculating resource consumption."
    });
    description.add({
        "duration",
        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt32>()),
        "Length of the time interval for calculating resource consumption, in seconds."
    });

    for (auto quota_type : collections::range(QuotaType::MAX))
    {
        const auto & type_info = QuotaTypeInfo::get(quota_type);
        String column_name = type_info.name;
        DataTypePtr data_type;
        if (type_info.output_as_float)
            data_type = make_intrusive<DataTypeFloat64>();
        else
            data_type = make_intrusive<DataTypeUInt64>();
        description.add({column_name, make_intrusive<DataTypeNullable>(data_type), type_info.current_usage_description});
        description.add({String("max_") + column_name, make_intrusive<DataTypeNullable>(data_type), type_info.max_allowed_usage_description});
    }

    description.add({"profile_events", make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeUInt64>()),
        "The current consumption of each profile event the quota defines a limit over."});
    description.add({"max_profile_events", make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeUInt64>()),
        "Maximum allowed consumption of each profile event the quota defines a limit over. A value of 0 means the event is only tracked, without a limit."});

    return description;
}


void StorageSystemQuotaUsage::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// If "select_from_system_db_requires_grant" is enabled the access rights were already checked by `checkAccessRights` in the planner.
    const auto & access_control = context->getAccessControl();
    if (!access_control.doesSelectFromSystemDatabaseRequireGrant())
        context->checkAccess(AccessType::SHOW_QUOTAS);

    auto usages = context->getQuotaUsages();
    if (usages.empty())
        return;

    fillDataImpl(res_columns, context, /* add_column_is_current = */ false, usages);
}


void StorageSystemQuotaUsage::fillDataImpl(
    MutableColumns & res_columns,
    ContextPtr context,
    bool add_column_is_current,
    const std::vector<QuotaUsage> & quotas_usage)
{
    size_t column_index = 0;
    auto & column_quota_name = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_quota_key = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;

    ColumnUInt8::Container * column_is_current = nullptr;
    if (add_column_is_current)
    {
        column_is_current = &assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
        ++column_index;
    }

    auto & column_start_time = assert_cast<ColumnUInt32 &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_start_time_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_end_time = assert_cast<ColumnUInt32 &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_end_time_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_duration = assert_cast<ColumnUInt32 &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_duration_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;

    IColumn * column_usage[static_cast<size_t>(QuotaType::MAX)];
    NullMap * column_usage_null_map[static_cast<size_t>(QuotaType::MAX)];
    IColumn * column_max[static_cast<size_t>(QuotaType::MAX)];
    NullMap * column_max_null_map[static_cast<size_t>(QuotaType::MAX)];
    for (auto quota_type : collections::range(QuotaType::MAX))
    {
        auto quota_type_i = static_cast<size_t>(quota_type);
        column_usage[quota_type_i] = &assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn();
        column_usage_null_map[quota_type_i] = &assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
        ++column_index;
        column_max[quota_type_i] = &assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn();
        column_max_null_map[quota_type_i] = &assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
        ++column_index;
    }

    auto & column_profile_events = assert_cast<ColumnMap &>(*res_columns[column_index]);
    ++column_index;
    auto & column_max_profile_events = assert_cast<ColumnMap &>(*res_columns[column_index]);
    ++column_index;

    /// A user may be governed by several quotas at once, so `is_current` is set for every
    /// quota enforced for the current user/context, not just one.
    std::vector<UUID> current_quota_ids;
    if (add_column_is_current)
    {
        for (const auto & current_usage : context->getQuotaUsages())
            current_quota_ids.push_back(current_usage.quota_id);
    }

    auto add_row = [&](const String & quota_name, const UUID & quota_id, const String & quota_key, const QuotaUsage::Interval * interval)
    {
        column_quota_name.insertData(quota_name.data(), quota_name.length());
        column_quota_key.insertData(quota_key.data(), quota_key.length());

        if (add_column_is_current)
            column_is_current->push_back(
                std::find(current_quota_ids.begin(), current_quota_ids.end(), quota_id) != current_quota_ids.end());

        if (!interval)
        {
            column_start_time.insertDefault();
            column_start_time_null_map.push_back(true);
            column_end_time.insertDefault();
            column_end_time_null_map.push_back(true);
            column_duration.insertDefault();
            column_duration_null_map.push_back(true);
            for (auto quota_type : collections::range(QuotaType::MAX))
            {
                auto quota_type_i = static_cast<size_t>(quota_type);
                column_usage[quota_type_i]->insertDefault();
                column_usage_null_map[quota_type_i]->push_back(true);
                column_max[quota_type_i]->insertDefault();
                column_max_null_map[quota_type_i]->push_back(true);
            }
            column_profile_events.insertDefault();
            column_max_profile_events.insertDefault();
            return;
        }

        time_t end_time = std::chrono::system_clock::to_time_t(interval->end_of_interval);
        UInt32 duration = static_cast<UInt32>(std::chrono::duration_cast<std::chrono::seconds>(interval->duration).count());
        time_t start_time = end_time - duration;
        column_start_time.getData().push_back(static_cast<UInt32>(start_time));
        column_end_time.getData().push_back(static_cast<UInt32>(end_time));
        column_duration.getData().push_back(duration);
        column_start_time_null_map.push_back(false);
        column_end_time_null_map.push_back(false);
        column_duration_null_map.push_back(false);

        for (auto quota_type : collections::range(QuotaType::MAX))
        {
            auto quota_type_i = static_cast<size_t>(quota_type);
            const auto & type_info = QuotaTypeInfo::get(quota_type);
            addValue(*column_max[quota_type_i], *column_max_null_map[quota_type_i], interval->max[quota_type_i], type_info);
            addValue(*column_usage[quota_type_i], *column_usage_null_map[quota_type_i], interval->used[quota_type_i], type_info);
        }

        Map used_profile_events_map;
        Map max_profile_events_map;
        used_profile_events_map.reserve(interval->profile_events.size());
        max_profile_events_map.reserve(interval->profile_events.size());
        for (const auto & event_usage : interval->profile_events)
        {
            String event_name{ProfileEvents::getName(event_usage.event)};
            used_profile_events_map.push_back(Tuple{event_name, event_usage.used});
            max_profile_events_map.push_back(Tuple{event_name, event_usage.max});
        }
        column_profile_events.insert(used_profile_events_map);
        column_max_profile_events.insert(max_profile_events_map);
    };

    auto add_rows = [&](const String & quota_name, const UUID & quota_id, const String & quota_key, const std::vector<QuotaUsage::Interval> & intervals)
    {
        if (intervals.empty())
        {
            add_row(quota_name, quota_id, quota_key, nullptr);
            return;
        }

        for (const auto & interval : intervals)
            add_row(quota_name, quota_id, quota_key, &interval);
    };

    for (const auto & usage : quotas_usage)
        add_rows(usage.quota_name, usage.quota_id, usage.quota_key, usage.intervals);
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemQuotaUsage) }
