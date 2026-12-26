#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Storages/ObjectStorage/StorageObjectStorageSettings.h>
#include <Core/SettingsEnums.h>
#include <Core/SettingsFields.h>


namespace DB
{
class ASTStorage;
struct DatabaseDataLakeSettingsImpl;
class SettingsChanges;

/// List of available types supported in DatabaseDataLakeSettings object
#define DATABASE_ICEBERG_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, Timezone) \
    M(CLASS_NAME, UInt64) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, DatabaseDataLakeCatalogType) \
    M(CLASS_NAME, DatabaseDataLakeSnapshotLoadingMode) \
    M(CLASS_NAME, S3UriStyle) \
    M(CLASS_NAME, SecretString) \

/// Merged and deduplicated type list for DatabaseDataLake + StorageObjectStorage settings.
#define LIST_OF_DATABASE_ICEBERG_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, ArrowCompression) \
    M(CLASS_NAME, ArrowUnsupportedTypes) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, BoolAuto) \
    M(CLASS_NAME, CapnProtoEnumComparingMode) \
    M(CLASS_NAME, Char) \
    M(CLASS_NAME, ChartOutput) \
    M(CLASS_NAME, ChartType) \
    M(CLASS_NAME, DatabaseDataLakeCatalogType) \
    M(CLASS_NAME, DatabaseDataLakeSnapshotLoadingMode) \
    M(CLASS_NAME, DateTimeInputFormat) \
    M(CLASS_NAME, DateTimeOutputFormat) \
    M(CLASS_NAME, DateTimeOverflowBehavior) \
    M(CLASS_NAME, Double) \
    M(CLASS_NAME, EscapingRule) \
    M(CLASS_NAME, Float) \
    M(CLASS_NAME, GeoJSONUnsupportedGeometryHandling) \
    M(CLASS_NAME, IdentifierQuotingRule) \
    M(CLASS_NAME, IdentifierQuotingStyle) \
    M(CLASS_NAME, InputFormatColumnMatchingCaseSensitivity) \
    M(CLASS_NAME, Int64) \
    M(CLASS_NAME, IntervalOutputFormat) \
    M(CLASS_NAME, Map) \
    M(CLASS_NAME, MsgPackUUIDRepresentation) \
    M(CLASS_NAME, NonZeroUInt64) \
    M(CLASS_NAME, ObjectStorageQueueAction) \
    M(CLASS_NAME, ObjectStorageQueueMode) \
    M(CLASS_NAME, ORCCompression) \
    M(CLASS_NAME, ParquetCompression) \
    M(CLASS_NAME, ParquetVersion) \
    M(CLASS_NAME, S3UriStyle) \
    M(CLASS_NAME, SchemaInferenceMode) \
    M(CLASS_NAME, Seconds) \
    M(CLASS_NAME, SecretString) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, Timezone) \
    M(CLASS_NAME, UInt32) \
    M(CLASS_NAME, UInt64) \
    M(CLASS_NAME, UInt64Auto) \
    M(CLASS_NAME, URI) \
    M(CLASS_NAME, VortexCompression)

LIST_OF_DATABASE_ICEBERG_SETTINGS_SUPPORTED_TYPES(DatabaseDataLakeSettings, DECLARE_SETTING_TRAIT)

struct DatabaseDataLakeSettings
{
    DatabaseDataLakeSettings();
    DatabaseDataLakeSettings(const DatabaseDataLakeSettings & settings);
    DatabaseDataLakeSettings(DatabaseDataLakeSettings && settings) noexcept;
    ~DatabaseDataLakeSettings();

    DATABASE_ICEBERG_SETTINGS_SUPPORTED_TYPES(DatabaseDataLakeSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    /// `is_existing_definition` is for a definition that was accepted before, maybe by an older version: attached,
    /// recovered from the stored metadata or restored from a backup. The settings of such a definition are not checked.
    void loadFromQuery(const ASTStorage & storage_def, bool is_existing_definition);

    void applyChanges(const SettingsChanges & changes);

    [[nodiscard]] SettingsChanges allChanged() const;

    /// The changed settings that the tables of the database take. Without the old names of the static S3 credentials,
    /// which only the database uses, and the deprecated catalog settings, which the table engines reject.
    [[nodiscard]] SettingsChanges getTableSettingsChanges() const;

    /// Name of the setting referenced by its `DatabaseDataLakeSetting::*` index,
    /// so catalog code can match `SettingsChanges` entries without magic strings.
    static const String & getSettingName(DatabaseDataLakeSettingsString setting);
    static const String & getSettingName(DatabaseDataLakeSettingsSecretString setting);
    static const String & getSettingName(DatabaseDataLakeSettingsBool setting);

    static bool hasBuiltin(std::string_view name);

    /// Whether `name` is one of the settings of the Iceberg table engine that can be set for the database, which applies
    /// them to all its Iceberg tables: the ones marked with `DATABASE_AND_TABLE_SETTING` in
    /// `DATA_LAKE_STORAGE_RELATED_SETTINGS`.
    /// The database handles them itself, so `ALTER DATABASE ... MODIFY SETTING` can change them for any catalog type,
    /// except `disk`, see `DatabaseDataLake::applySettingsChanges`.
    static bool isDatabaseAndTableSetting(std::string_view name);

    /// Throws if `name` is a setting of the data lake table engines in `DATA_LAKE_STORAGE_RELATED_SETTINGS` that is not
    /// marked with `DATABASE_AND_TABLE_SETTING`, so it cannot be set for the database.
    static void checkCanBeSetForDatabase(std::string_view name);

private:
    std::unique_ptr<DatabaseDataLakeSettingsImpl> impl;
};
}
