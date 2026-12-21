#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Storages/MaterializedView/RefreshSettings.h>

namespace DB
{

#define LIST_OF_REFRESH_SETTINGS(DECLARE, ALIAS) \
    DECLARE(Int64, refresh_retries, 2, "How many times to retry refresh query if it fails. If all attempts fail, wait for the next refresh time according to schedule. 0 to disable retries. -1 for infinite retries.", 0) \
    DECLARE(UInt64, refresh_retry_initial_backoff_ms, 100, "Delay before the first retry if refresh query fails (if refresh_retries setting is not zero). Each subsequent retry doubles the delay, up to refresh_retry_max_backoff_ms.", 0) \
    DECLARE(UInt64, refresh_retry_max_backoff_ms, 60'000, "Limit on the exponential growth of delay between refresh attempts, if they keep failing and refresh_retries is positive.", 0) \
    DECLARE(Bool, all_replicas, /* do not change or existing tables will break */ false, "If the materialized view is in a Replicated database, and APPEND is enabled, this flag controls whether all replicas or one replica will refresh.", 0) \
    DECLARE(UInt64, refresh_coordination_jitter_ms, 1000, "If refreshes are coordinated across replicas, each replica waits a random delay of up to this many milliseconds before starting a due refresh, so that refreshes are spread across replicas. 0 to disable.", 0) \
    DECLARE(Bool, prefer_dependency_replica, false, "Deprecated and ignored.", 0) \
    DECLARE(UInt64, prefer_dependency_replica_delay_ms, 2000, "Deprecated and ignored.", 0) \
    DECLARE(Bool, allow_refresh, true, "If false, this replica does not start refreshes of the view. A replica group overrides this with MODIFY SETTING allow_refresh ON LOCAL GROUP.", 0) \
    DECLARE(String, keeper_path, "", "Keeper path of the refresh coordination of a view in a Replicated database. Empty means the default_replica_path server setting. CREATE sets it when default_replica_path contains {database} or {table}, so that RENAME does not change the path. Cannot be changed after the view is created.", 0) \
    DECLARE(String, replica_name, "", "Replica name of the refresh coordination of a view in a Replicated database. Empty means the default_replica_name server setting. CREATE sets it when default_replica_name contains {database} or {table}. Cannot be changed after the view is created.", 0) \

DECLARE_SETTINGS_TRAITS(RefreshSettingsTraits, LIST_OF_REFRESH_SETTINGS, REFRESH_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(RefreshSettingsTraits, LIST_OF_REFRESH_SETTINGS, RefreshSettings, RefreshSetting)

RefreshSettings::RefreshSettings() : impl(std::make_unique<RefreshSettingsImpl>())
{
}

RefreshSettings::RefreshSettings(const RefreshSettings & settings) : impl(std::make_unique<RefreshSettingsImpl>(*settings.impl))
{
}

RefreshSettings::RefreshSettings(RefreshSettings && settings) noexcept = default;

RefreshSettings::~RefreshSettings() = default;

RefreshSettings & RefreshSettings::operator=(const RefreshSettings & other)
{
    if (&other == this)
        return *this;
    *impl = *other.impl;
    return *this;
}

REFRESH_SETTINGS_SUPPORTED_TYPES(RefreshSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

void RefreshSettings::applyChanges(const SettingsChanges & changes)
{
    impl->applyChanges(changes);
}

bool RefreshSettings::has(std::string_view name) const
{
    return impl->has(name);
}
}
