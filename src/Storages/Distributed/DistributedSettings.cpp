#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Storages/enumerateSettingsFromImpl.h>
#include <Common/Exception.h>

#include <Poco/Util/AbstractConfiguration.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool distributed_background_insert_batch;
    extern const SettingsUInt64 distributed_background_insert_max_retries;
    extern const SettingsMilliseconds distributed_background_insert_max_sleep_time_ms;
    extern const SettingsMilliseconds distributed_background_insert_sleep_time_ms;
    extern const SettingsBool distributed_background_insert_split_batch_on_failure;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
}

#define LIST_OF_DISTRIBUTED_SETTINGS(DECLARE, DECLARE_WITH_ALIAS) \
    DECLARE(Bool, fsync_after_insert, false, "Do fsync for every inserted. Will decreases performance of inserts (only for background INSERT, i.e. distributed_foreground_insert=false)", 0) \
    DECLARE(Bool, fsync_directories, false, "Do fsync for temporary directory (that is used for background INSERT only) after all part operations (writes, renames, etc.).", 0) \
    /** This is the distributed version of the skip_unavailable_shards setting available in src/Core/Settings.cpp */ \
    DECLARE(Bool, skip_unavailable_shards, false, "If true, ClickHouse silently skips unavailable shards, unless a read skipped every shard before any of them returned data, in which case the query throws `ALL_CONNECTION_TRIES_FAILED`. Which errors count as unavailable is controlled by the `skip_unavailable_shards_mode` parameter.", 0) \
    /** This is the distributed version of the skip_unavailable_shards_mode setting available in src/Core/Settings.cpp */ \
    DECLARE(SkipUnavailableShardsMode, skip_unavailable_shards_mode, SkipUnavailableShardsMode::UNAVAILABLE_OR_TABLE_MISSING, "Controls which exceptions from a remote shard are ignored when `skip_unavailable_shards` is enabled: `unavailable` ignores only connection errors, `unavailable_or_table_missing` (the default, matching the historical behavior) also ignores a missing table or database, `unavailable_or_exception_before_processing` also ignores any exception received before the shard returned data.", 0) \
    /** Inserts settings. */ \
    DECLARE(UInt64, bytes_to_throw_insert, 0, "If more than this number of compressed bytes will be pending for background INSERT, an exception will be thrown. 0 - do not throw.", 0) \
    DECLARE(UInt64, bytes_to_delay_insert, 0, "If more than this number of compressed bytes will be pending for background INSERT, the query will be delayed. 0 - do not delay.", 0) \
    DECLARE(UInt64, max_delay_to_insert, 60, "Max delay of inserting data into Distributed table in seconds, if there are a lot of pending bytes for background send.", 0) \
    /** Async INSERT settings */ \
    DECLARE_WITH_ALIAS(UInt64, background_insert_batch, 0, "Default - distributed_background_insert_batch", 0, monitor_batch_inserts) \
    DECLARE_WITH_ALIAS(UInt64, background_insert_split_batch_on_failure, 0, "Default - distributed_background_insert_split_batch_on_failure", 0, monitor_split_batch_on_failure) \
    DECLARE_WITH_ALIAS(Milliseconds, background_insert_sleep_time_ms, 0, "Default - distributed_background_insert_sleep_time_ms", 0, monitor_sleep_time_ms) \
    DECLARE_WITH_ALIAS(Milliseconds, background_insert_max_sleep_time_ms, 0, "Default - distributed_background_insert_max_sleep_time_ms", 0, monitor_max_sleep_time_ms) \
    DECLARE_WITH_ALIAS(UInt64, background_insert_max_retries, 0, "Default - distributed_background_insert_max_retries", 0, monitor_max_retries) \
    DECLARE(Bool, flush_on_detach, true, "Flush data to remote nodes on DETACH/DROP/server shutdown", 0) \

DECLARE_SETTINGS_TRAITS(DistributedSettingsTraits, LIST_OF_DISTRIBUTED_SETTINGS, DISTRIBUTED_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(DistributedSettingsTraits, LIST_OF_DISTRIBUTED_SETTINGS, DistributedSettings, DistributedSetting)

DistributedSettings::DistributedSettings() : impl(std::make_unique<DistributedSettingsImpl>())
{
}

DistributedSettings::DistributedSettings(const DistributedSettings & settings)
    : impl(std::make_unique<DistributedSettingsImpl>(*settings.impl))
{
}

DistributedSettings::DistributedSettings(DistributedSettings && settings) noexcept = default;

DistributedSettings::~DistributedSettings() = default;

DISTRIBUTED_SETTINGS_SUPPORTED_TYPES(DistributedSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

void DistributedSettings::loadFromConfig(const String & config_elem, const Poco::Util::AbstractConfiguration & config)
{
    if (!config.has(config_elem))
        return;

    Poco::Util::AbstractConfiguration::Keys config_keys;
    config.keys(config_elem, config_keys);

    try
    {
        for (const String & key : config_keys)
            impl->set(key, config.getString(config_elem + "." + key));
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_SETTING)
            e.addMessage("in Distributed config");
        throw;
    }
}

void DistributedSettings::loadFromQuery(ASTStorage & storage_def)
{
    if (storage_def.settings)
    {
        try
        {
            impl->applyChanges(storage_def.settings->changes);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_SETTING)
                e.addMessage("for storage " + storage_def.engine->name);
            throw;
        }
    }
    else
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        storage_def.set(storage_def.settings, settings_ast);
    }
}

void DistributedSettings::applyChanges(const SettingsChanges & changes)
{
    impl->applyChanges(changes);
}

void DistributedSettings::applyBackgroundInsertDefaults(const Settings & query_settings)
{
    if (!(*this)[DistributedSetting::background_insert_batch].changed)
        (*this)[DistributedSetting::background_insert_batch] = query_settings[Setting::distributed_background_insert_batch];
    if (!(*this)[DistributedSetting::background_insert_split_batch_on_failure].changed)
        (*this)[DistributedSetting::background_insert_split_batch_on_failure]
            = query_settings[Setting::distributed_background_insert_split_batch_on_failure];
    if (!(*this)[DistributedSetting::background_insert_sleep_time_ms].changed)
        (*this)[DistributedSetting::background_insert_sleep_time_ms] = query_settings[Setting::distributed_background_insert_sleep_time_ms];
    if (!(*this)[DistributedSetting::background_insert_max_sleep_time_ms].changed)
        (*this)[DistributedSetting::background_insert_max_sleep_time_ms]
            = query_settings[Setting::distributed_background_insert_max_sleep_time_ms];
    if (!(*this)[DistributedSetting::background_insert_max_retries].changed)
        (*this)[DistributedSetting::background_insert_max_retries] = query_settings[Setting::distributed_background_insert_max_retries];
}

bool DistributedSettings::hasBuiltin(std::string_view name)
{
    return DistributedSettingsImpl::hasBuiltin(name);
}

SettingDescriptions DistributedSettings::enumerateEngineSettings(ContextPtr context)
{
    /// `changed` tells whether the server configuration sets a setting. The fill-in gives only the values: how it
    /// assigns them says nothing about that.
    const auto & configured = context->getDistributedSettings();
    auto result = configured.enumerateSettings();

    auto filled = configured;
    filled.applyBackgroundInsertDefaults(context->getGlobalContext()->getSettingsRef());
    const auto filled_settings = filled.enumerateSettings();
    chassert(filled_settings.size() == result.size());
    for (size_t i = 0; i < result.size(); ++i)
        result[i].value = filled_settings[i].value;
    return result;
}

IMPLEMENT_SETTINGS_ENUMERATION(DistributedSettings)
}

