#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/YTsaurus/YTsaurusSettings.h>
#include <Storages/enumerateSettingsFromImpl.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
    extern const int BAD_ARGUMENTS;
}

/// Only dictionaries use lookups and `select_page_size`. The `YTsaurus` table engine and the `ytsaurus`
/// table function ignore these settings. They are loaded for the dictionary source via the config / named collection,
/// so they are rejected only when they appear in a query `SETTINGS` clause (`loadFromQuery`).
static constexpr std::array<std::string_view, 3> dictionary_only_setting_names{
    "lookup_throttler_max_requests_per_second", "lookup_max_rows_per_query", "select_page_size"};

#define LIST_OF_YTSAURUS_SETTINGS(DECLARE, ALIAS) \
    DECLARE(Bool, check_table_schema, true, "Check the ClickHouse and YTsaurus table schema for compatibility.", 0) \
    DECLARE(Bool, skip_unknown_columns, true, "Skip columns with unknown type", 0) \
    DECLARE(Bool, force_read_table, false, "Force the use of read table instead of lookups for dynamic tables.", 0) \
    DECLARE(Bool, encode_utf8, false, "Enable the utf8 encoding in ytsaurus responses.", 0) \
    DECLARE(Bool, enable_heavy_proxy_redirection, true, "Enable redirection to heavy proxies for heavy queries. See: https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#hosts", 0) \
    DECLARE(Bool, use_lock, true, "Lock table to do request, to get consistent snapshot. See: https://ytsaurus.tech/docs/en/user-guide/storage/transactions#locks", 0) \
    DECLARE(Milliseconds, transaction_timeout_ms, 150000, "Timeout for YTSaurus transaction.", 0) \
    DECLARE(UInt64, min_rows_for_spawn_stream, 1000, "Min number of rows to spawn the new stream. To use 8 streams the table must hold at least 8 * `min_rows_for_spawn_stream` rows.", 0) \
    DECLARE(UInt64, max_streams, 4, "Max number of streams to read from static table.", 0) \
    DECLARE(UInt64Auto, input_row_limit, Field("auto"), "Maximum number of rows read per node per thread by `select_rows`. `0` sets a limit of zero rows. `auto` uses the YTsaurus cluster default.", 0) \
    DECLARE(UInt64Auto, output_row_limit, Field("auto"), "Maximum number of rows returned per node per thread by `select_rows`. `0` sets a limit of zero rows. `auto` uses the YTsaurus cluster default.", 0) \
    DECLARE(UInt64, select_page_size, 0, "Maximum rows per `select_rows` for full dictionary loads. `0` uses one request.", 0) \
    DECLARE(UInt64, lookup_throttler_max_requests_per_second, 200000, "Maximum number of lookup requests per second to YTsaurus. Set to 0 to disable throttling.", 0) \
    DECLARE(UInt64, lookup_max_rows_per_query, 0, "Maximum number of rows per YTsaurus lookup request. 0 (the default) is unlimited: a selective load is sent as a single request.", 0) \

DECLARE_SETTINGS_TRAITS(YTsaurusSettingsTraits, LIST_OF_YTSAURUS_SETTINGS, YTSAURUS_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(YTsaurusSettingsTraits, LIST_OF_YTSAURUS_SETTINGS, YTsaurusSettings, YTsaurusSetting)

YTsaurusSettings::YTsaurusSettings() : impl(std::make_unique<YTsaurusSettingsImpl>())
{
}

YTsaurusSettings::YTsaurusSettings(const YTsaurusSettings & settings) : impl(std::make_unique<YTsaurusSettingsImpl>(*settings.impl))
{
}

YTsaurusSettings::YTsaurusSettings(YTsaurusSettings && settings) noexcept = default;

YTsaurusSettings::~YTsaurusSettings() = default;

YTSAURUS_SETTINGS_SUPPORTED_TYPES(YTsaurusSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR);

void YTsaurusSettings::loadFromQuery(const ASTSetQuery & settings_def)
{
    /// Reject the setting whenever its name is present in the `SETTINGS` clause, even if the value equals the default:
    /// `isChanged` would only tell whether the final value differs from the default.
    for (const auto & change : settings_def.changes)
    {
        if (isDictionaryOnlySetting(YTsaurusSettingsTraits::resolveName(change.name)))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Setting `{}` is only applicable to YTsaurus dictionary sources; "
                "it has no effect on the YTsaurus table engine or the `ytsaurus` table function",
                change.name);
    }

    impl->applyChanges(settings_def.changes);
}


void YTsaurusSettings::loadFromQuery(ASTStorage & storage_def)
{
    if (storage_def.settings)
    {
        try
        {
            loadFromQuery(*storage_def.settings);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_SETTING)
                e.addMessage("for storage " + storage_def.engine->name);
            throw;
        }
    }
}


void YTsaurusSettings::loadFromConfig(const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        const auto & config_path = prefix + "." + setting_name;
        if (config.has(config_path))
        {
            set(setting_name, config.getString(config_path));
        }
    }
}

VectorWithMemoryTracking<std::string_view> YTsaurusSettings::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<std::string_view> all_settings;
    for (const auto & setting_field : impl->all())
        all_settings.push_back(setting_field.getName());
    return all_settings;
}

void YTsaurusSettings::loadFromNamedCollection(const NamedCollection & named_collection)
{
    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        if (named_collection.has(setting_name))
            impl->set(setting_name, named_collection.get<String>(setting_name));
    }
}

void YTsaurusSettings::set(const std::string & name, const std::string & value)
{
    impl->set(name, value);
}

bool YTsaurusSettings::hasBuiltin(std::string_view name)
{
    return YTsaurusSettingsImpl::hasBuiltin(name);
}

bool YTsaurusSettings::isDictionaryOnlySetting(std::string_view name)
{
    return std::ranges::find(dictionary_only_setting_names, name) != dictionary_only_setting_names.end();
}

IMPLEMENT_SETTINGS_ENUMERATION(YTsaurusSettings)


}
