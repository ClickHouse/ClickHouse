#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/SettingFieldASTFunction.h>
#include <Core/SettingFieldDataType.h>
#include <Core/SettingsFields.h>
#include <base/unit.h>


namespace DB
{
class ASTStorage;
class SettingsChanges;
struct TimeSeriesSettingsImpl;

static constexpr size_t DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES = 5_GiB;
static constexpr double DEFAULT_TAGS_DEDUPLICATION_CACHE_MEMORY_RATIO = 0.1;

/// Computes the default size in bytes of the tags deduplication cache for a given server working memory budget:
/// lowers `DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES` to `DEFAULT_TAGS_DEDUPLICATION_CACHE_MEMORY_RATIO`
/// of `working_memory_bytes` when `working_memory_bytes` is known.
size_t getDefaultTagsDeduplicationCacheSizeBytes(size_t working_memory_bytes);

/// List of available types supported in TimeSeriesSettings object
#define TIMESERIES_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, ASTFunction) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, DataType) \
    M(CLASS_NAME, Map) \
    M(CLASS_NAME, UInt64) \

TIMESERIES_SETTINGS_SUPPORTED_TYPES(TimeSeriesSettings, DECLARE_SETTING_TRAIT)

/// Settings for the TimeSeries table engine.
/// Could be loaded from a CREATE TABLE query (SETTINGS clause). For example:
/// CREATE TABLE mytable ENGINE = TimeSeries() SETTINGS tags_to_columns = {'job':'job', 'instance':'instance'} SAMPLES ENGINE = ReplicatedMergeTree('zkpath', 'replica'), ...
struct TimeSeriesSettings
{
    TimeSeriesSettings();
    TimeSeriesSettings(const TimeSeriesSettings & settings);
    TimeSeriesSettings(TimeSeriesSettings && settings) noexcept;
    TimeSeriesSettings & operator=(TimeSeriesSettings && settings) noexcept;
    ~TimeSeriesSettings();

    TIMESERIES_SETTINGS_SUPPORTED_TYPES(TimeSeriesSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    /// Loads the settings from a CREATE TABLE query (SETTINGS clause).
    void loadFromQuery(const ASTStorage & storage_def);

    /// Saves the settings to a CREATE TABLE query (SETTINGS clause), keeping any pre-existing entries.
    void copyToQuery(ASTStorage & storage_def) const;

    /// Returns only the settings that were explicitly changed from their defaults.
    [[nodiscard]] SettingsChanges changes() const;

    /// Applies a list of settings changes, overwriting any existing values.
    void applyChanges(const SettingsChanges & changes);

    static bool hasBuiltin(std::string_view name);

    /// Whether the setting was explicitly set, even if to its default value.
    [[nodiscard]] bool isChanged(std::string_view name) const;

    /// Whether the table has the "recent samples" target.
    [[nodiscard]] bool isRecentSamplesTargetEnabled() const;

    /// Whether the table has the "time ranges" target.
    [[nodiscard]] bool isTimeRangesTargetEnabled() const;

    /// Whether the "samples" and "recent samples" tables store buckets of samples: a row keeps the samples of one time series
    /// within one time bucket (tables of version MIN_WITH_BUCKETED_SAMPLES or later, see TimeSeriesVersion.h).
    /// The tables of earlier versions store one sample per row.
    [[nodiscard]] bool hasBucketedSamples() const;

    /// Whether the "samples" and "recent samples" tables store native histogram samples in the column `histograms` of the rows
    /// with buckets of samples (tables of version MIN_WITH_NATIVE_HISTOGRAMS or later, see TimeSeriesVersion.h).
    [[nodiscard]] bool hasHistogramsInSamples() const;

    /// Whether the "tags" table stores a row of a time series for each time bucket with samples of the series
    /// (tables of version MIN_WITH_BUCKETED_TAGS or later, see TimeSeriesVersion.h).
    /// The tables of earlier versions store one row per time series.
    [[nodiscard]] bool hasBucketedTags() const;

    /// Whether the "tags" table stores the columns `min_time` and `max_time`: tables of earlier versions
    /// with the `store_min_time_and_max_time` setting enabled (see TimeSeriesVersion.h).
    [[nodiscard]] bool hasMinTimeAndMaxTimeInTagsTable() const;

    /// Whether the generated sorting key of the inner "tags" table contains `min_time` and `max_time`:
    /// they are stored in that table but not aggregated.
    [[nodiscard]] bool hasMinTimeAndMaxTimeInTagsSortingKey() const;

    /// Effective maximum size in bytes of the tags deduplication cache: the explicit setting value when set,
    /// otherwise `DEFAULT_TAGS_DEDUPLICATION_CACHE_MAX_SIZE_BYTES` lowered to 10% of server working memory.
    [[nodiscard]] size_t getEffectiveTagsDeduplicationCacheSizeBytes() const;

private:
    std::unique_ptr<TimeSeriesSettingsImpl> impl;
};

/// Checks that the combination of settings is consistent.
void checkTimeSeriesSettings(const TimeSeriesSettings & settings);

}
