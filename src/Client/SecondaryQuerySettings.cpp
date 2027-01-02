#include <Client/SecondaryQuerySettings.h>

#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Common/SettingsChanges.h>

#include <array>


namespace DB
{

namespace Setting
{
    extern const SettingsDialect dialect;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_packed_string_keys_in_aggregation;
}

namespace
{

/// The settings that choose the method of an aggregation key, whose hash numbers the two-level buckets.
std::array<SettingsBool, 2> aggregationMethodSettings()
{
    return {Setting::enable_packed_string_keys_in_aggregation, Setting::enable_fixed_and_packed_string_keys_in_aggregation};
}

}

SecondaryQueryInitiatorSettings::SecondaryQueryInitiatorSettings(const SettingsChanges & initiator_changes)
{
    for (const auto & change : initiator_changes)
    {
        if (change.name == "enable_packed_string_keys_in_aggregation")
            enable_packed_string_keys_in_aggregation = SettingFieldBool(change.value).value;
        else if (change.name == "enable_fixed_and_packed_string_keys_in_aggregation")
            enable_fixed_and_packed_string_keys_in_aggregation = SettingFieldBool(change.value).value;
        else if (change.name == "group_by_overflow_mode")
            group_by_overflow_mode = SettingFieldOverflowModeGroupBy(change.value).value;
    }
}

void prepareSecondaryQuerySettings(Settings & settings)
{
    settings.markSettingsChangedByCompatibilityAsUnchanged();
    settings[Setting::dialect] = Dialect::clickhouse;
}

void markAggregationMethodSettingsChanged(Settings & settings)
{
    for (const auto setting : aggregationMethodSettings())
        settings[setting] = static_cast<bool>(settings[setting]);
}

bool aggregationMethodSettingsDifferFromInitiator(const SecondaryQueryInitiatorSettings & initiator_settings, const Settings & settings)
{
    if (initiator_settings.enable_packed_string_keys_in_aggregation.has_value()
        && *initiator_settings.enable_packed_string_keys_in_aggregation != settings[Setting::enable_packed_string_keys_in_aggregation].value)
        return true;

    if (initiator_settings.enable_fixed_and_packed_string_keys_in_aggregation.has_value()
        && *initiator_settings.enable_fixed_and_packed_string_keys_in_aggregation != settings[Setting::enable_fixed_and_packed_string_keys_in_aggregation].value)
        return true;

    return false;
}

bool explicitGroupByOverflowModeIsLost(const SecondaryQueryInitiatorSettings & initiator_settings, const Settings & settings)
{
    return initiator_settings.group_by_overflow_mode.has_value() && !settings[Setting::group_by_overflow_mode].changed
        && *initiator_settings.group_by_overflow_mode == settings[Setting::group_by_overflow_mode].value;
}

}
