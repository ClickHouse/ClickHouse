#include <Client/SecondaryQuerySettings.h>

#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Interpreters/Context.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <array>


namespace DB
{

namespace ErrorCodes
{
    extern const int SETTING_CONSTRAINT_VIOLATION;
}

namespace Setting
{
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsDialect dialect;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_packed_string_keys_in_aggregation;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsUInt64 parallel_replica_offset;
    extern const SettingsUInt64 parallel_replicas_count;
    extern const SettingsString parallel_replicas_custom_key;
    extern const SettingsUInt64 parallel_replicas_custom_key_range_lower;
    extern const SettingsUInt64 parallel_replicas_custom_key_range_upper;
    extern const SettingsParallelReplicasMode parallel_replicas_mode;
}

namespace
{

/// The settings that choose the method of an aggregation key, whose hash numbers the two-level buckets.
std::array<SettingsBool, 2> aggregationMethodSettings()
{
    return {Setting::enable_packed_string_keys_in_aggregation, Setting::enable_fixed_and_packed_string_keys_in_aggregation};
}

bool modeReadsCustomKey(ParallelReplicasMode mode)
{
    return mode == ParallelReplicasMode::CUSTOM_KEY_SAMPLING || mode == ParallelReplicasMode::CUSTOM_KEY_RANGE;
}

bool modeReadsCustomKeyRange(ParallelReplicasMode mode)
{
    return mode == ParallelReplicasMode::CUSTOM_KEY_RANGE;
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

bool aggregationMethodSettingsDifferFromInitiator(const Settings & initiator_settings, const Settings & settings)
{
    return std::ranges::any_of(aggregationMethodSettings(), [&](const auto setting)
    {
        return initiator_settings[setting].changed && initiator_settings[setting].value != settings[setting].value;
    });
}

bool explicitGroupByOverflowModeIsLost(const Settings & initiator_settings, const Settings & settings)
{
    return initiator_settings[Setting::group_by_overflow_mode].changed && !settings[Setting::group_by_overflow_mode].changed
        && initiator_settings[Setting::group_by_overflow_mode].value == settings[Setting::group_by_overflow_mode].value;
}

void markParallelReplicasSliceSettingsChanged(Settings & settings)
{
    settings[Setting::allow_experimental_parallel_reading_from_replicas]
        = settings[Setting::allow_experimental_parallel_reading_from_replicas].value;
    settings[Setting::max_parallel_replicas] = settings[Setting::max_parallel_replicas].value;
    settings[Setting::parallel_replicas_mode] = settings[Setting::parallel_replicas_mode].value;

    const ParallelReplicasMode mode = settings[Setting::parallel_replicas_mode];
    if (modeReadsCustomKey(mode))
        settings[Setting::parallel_replicas_custom_key] = String(settings[Setting::parallel_replicas_custom_key].value);
    if (modeReadsCustomKeyRange(mode))
    {
        settings[Setting::parallel_replicas_custom_key_range_lower] = settings[Setting::parallel_replicas_custom_key_range_lower].value;
        settings[Setting::parallel_replicas_custom_key_range_upper] = settings[Setting::parallel_replicas_custom_key_range_upper].value;
    }
}

namespace
{

bool parallelReplicasSliceIsLost(const Settings & initiator_settings, const Settings & settings)
{
    return initiator_settings[Setting::parallel_replicas_count].changed && initiator_settings[Setting::parallel_replicas_count] > 1
        && (settings[Setting::parallel_replicas_count].value != initiator_settings[Setting::parallel_replicas_count].value
            || settings[Setting::parallel_replica_offset].value != initiator_settings[Setting::parallel_replica_offset].value);
}

std::vector<std::string_view> lostParallelReplicasSliceSettings(const Settings & initiator_settings, const Settings & settings)
{
    std::vector<std::string_view> lost;
    if (!initiator_settings[Setting::parallel_replicas_count].changed || initiator_settings[Setting::parallel_replicas_count] <= 1)
        return lost;

    const auto passed_and_differs = [&](const auto setting)
    {
        return initiator_settings[setting].changed && initiator_settings[setting].value != settings[setting].value;
    };

    /// The numeric settings count as lost only when they leave the working range, so a clamp that keeps them in it is no failure.
    if (initiator_settings[Setting::allow_experimental_parallel_reading_from_replicas].changed
        && initiator_settings[Setting::allow_experimental_parallel_reading_from_replicas] > 0
        && settings[Setting::allow_experimental_parallel_reading_from_replicas] == 0)
        lost.push_back("enable_parallel_replicas");

    if (initiator_settings[Setting::max_parallel_replicas].changed && initiator_settings[Setting::max_parallel_replicas] > 1
        && settings[Setting::max_parallel_replicas] <= 1)
        lost.push_back("max_parallel_replicas");

    if (passed_and_differs(Setting::parallel_replicas_mode))
        lost.push_back("parallel_replicas_mode");

    /// `Connection::sendQuery` does not pass a value equal to the one of the user on this server, which this server then holds.
    const ParallelReplicasMode mode = initiator_settings[Setting::parallel_replicas_mode].changed
        ? initiator_settings[Setting::parallel_replicas_mode].value
        : settings[Setting::parallel_replicas_mode].value;
    if (modeReadsCustomKey(mode) && passed_and_differs(Setting::parallel_replicas_custom_key))
        lost.push_back("parallel_replicas_custom_key");

    if (modeReadsCustomKeyRange(mode))
    {
        if (passed_and_differs(Setting::parallel_replicas_custom_key_range_lower))
            lost.push_back("parallel_replicas_custom_key_range_lower");
        if (passed_and_differs(Setting::parallel_replicas_custom_key_range_upper))
            lost.push_back("parallel_replicas_custom_key_range_upper");
    }

    return lost;
}

}

void keepParallelReplicasSlice(const Settings & initiator_settings, Context & context)
{
    /// A slice only narrows what this server reads, as `SAMPLE ... OFFSET` does, so restoring it does not get around the constraints.
    if (parallelReplicasSliceIsLost(initiator_settings, context.getSettingsRef()))
    {
        context.setSetting("parallel_replicas_count", initiator_settings.get("parallel_replicas_count"));
        context.setSetting("parallel_replica_offset", initiator_settings.get("parallel_replica_offset"));
    }
    if (auto lost = lostParallelReplicasSliceSettings(initiator_settings, context.getSettingsRef()); !lost.empty())
        throw Exception(
            ErrorCodes::SETTING_CONSTRAINT_VIOLATION,
            "The settings constraints of user '{}' on this server do not allow the parallel replicas settings {} that the "
            "initiator passed, so this server cannot read only its part of the data. Allow them for the user, for example "
            "with `changeable_in_readonly`, or disable parallel replicas for the query",
            context.getUserName(),
            fmt::join(lost, ", "));
}

}
