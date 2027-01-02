#include <Storages/MMDB/MMDBSettings.h>

#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Common/Exception.h>

namespace DB
{
namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace MMDBSetting
{
extern const MMDBSettingsString refresh_interval;
}

// clang-format off
#define LIST_OF_MMDB_SETTINGS(DECLARE, ALIAS) \
    DECLARE(String, refresh_interval, "5m", "Interval between checks for a new MMDB generation, using duration syntax such as `5m`, `10m`, or `20h`. `0` disables automatic refresh.", 0)
// clang-format on

DECLARE_SETTINGS_TRAITS(MMDBSettingsTraits, LIST_OF_MMDB_SETTINGS, MMDB_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(MMDBSettingsTraits, LIST_OF_MMDB_SETTINGS, MMDBSettings, MMDBSetting)

MMDBSettings::MMDBSettings()
    : impl(std::make_unique<MMDBSettingsImpl>())
{
}
MMDBSettings::~MMDBSettings() = default;

MMDB_SETTINGS_SUPPORTED_TYPES(MMDBSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

void MMDBSettings::loadFromQuery(ASTStorage & storage_def)
{
    if (storage_def.settings)
        impl->applyChanges(storage_def.settings->changes);
}

bool MMDBSettings::hasBuiltin(std::string_view name)
{
    return MMDBSettingsImpl::hasBuiltin(name);
}

UInt64 MMDBSettings::refreshIntervalMilliseconds() const
{
    auto milliseconds = parseTimeSeriesDuration((*this)[MMDBSetting::refresh_interval].value, 3).value;
    if (milliseconds < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "MMDB refresh_interval must be nonnegative");
    return milliseconds;
}
}
