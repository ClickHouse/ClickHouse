#include <Client/SecondaryQuerySettings.h>

#include <Core/Field.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>

#include <algorithm>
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

/// How a replica's value of a setting of `parallel_replicas_follower_settings` is compared with the initiator's.
enum class FollowerSettingComparison : uint8_t
{
    ENABLED,
    MORE_THAN_ONE,
    VALUE,
};

struct ParallelReplicasFollowerSetting
{
    std::string_view name;
    FollowerSettingComparison comparison;
};

/// The settings with which a follower plans its part of a task-based parallel replicas read.
constexpr std::array<ParallelReplicasFollowerSetting, 12> parallel_replicas_follower_settings{{
    {"enable_parallel_replicas", FollowerSettingComparison::ENABLED},
    {"max_parallel_replicas", FollowerSettingComparison::MORE_THAN_ONE},
    {"parallel_replicas_mode", FollowerSettingComparison::VALUE},
    {"parallel_replicas_prefer_local_replica", FollowerSettingComparison::VALUE},
    {"parallel_replicas_for_non_replicated_merge_tree", FollowerSettingComparison::VALUE},
    {"parallel_replicas_for_queries_with_multiple_tables", FollowerSettingComparison::VALUE},
    {"parallel_replicas_allow_view_over_mergetree", FollowerSettingComparison::VALUE},
    {"parallel_replicas_allow_materialized_views", FollowerSettingComparison::VALUE},
    {"parallel_replicas_allow_in_with_subquery", FollowerSettingComparison::VALUE},
    {"parallel_replicas_local_plan", FollowerSettingComparison::VALUE},
    {"parallel_replicas_support_projection", FollowerSettingComparison::VALUE},
    {"parallel_replicas_index_analysis_only_on_coordinator", FollowerSettingComparison::VALUE},
}};

Field comparedFollowerSettingValue(FollowerSettingComparison comparison, const Field & value)
{
    if (comparison == FollowerSettingComparison::ENABLED)
        return value.safeGet<UInt64>() > 0;
    if (comparison == FollowerSettingComparison::MORE_THAN_ONE)
        return value.safeGet<UInt64>() > 1;
    return value;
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

void markParallelReplicasFollowerSettingsChanged(Settings & settings)
{
    for (const auto & setting : parallel_replicas_follower_settings)
        settings.set(setting.name, settings.get(setting.name));
}

std::vector<std::string_view> lostParallelReplicasFollowerSettings(const Settings & initiator_settings, const Settings & settings)
{
    std::vector<std::string_view> lost;
    /// The initiator passes all of them except a value equal to one this server sent in its Hello (`Connection::sendQuery`).
    for (const auto & [name, comparison] : parallel_replicas_follower_settings)
        if (initiator_settings.isChanged(name)
            && comparedFollowerSettingValue(comparison, initiator_settings.get(name)) != comparedFollowerSettingValue(comparison, settings.get(name)))
            lost.push_back(name);
    return lost;
}

}
