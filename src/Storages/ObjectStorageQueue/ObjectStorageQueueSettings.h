#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/SettingsEnums.h>
#include <Core/SettingsFields.h>


namespace DB
{
class ASTStorage;
struct ObjectStorageQueueSettingsImpl;
struct MutableColumnsAndConstraints;
class StorageObjectStorageQueue;
class SettingsChanges;
struct Settings;
struct StorageID;

/// List of available types supported in ObjectStorageQueueSettings object
#define OBJECT_STORAGE_QUEUE_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, ArrowCompression) \
    M(CLASS_NAME, ArrowUnsupportedTypes) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, CapnProtoEnumComparingMode) \
    M(CLASS_NAME, Char) \
    M(CLASS_NAME, ChartOutput) \
    M(CLASS_NAME, ChartType) \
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
    M(CLASS_NAME, ObjectStorageQueueAction) \
    M(CLASS_NAME, ObjectStorageQueueBucketingMode) \
    M(CLASS_NAME, ObjectStorageQueueMode) \
    M(CLASS_NAME, ObjectStorageQueuePartitioningMode) \
    M(CLASS_NAME, ORCCompression) \
    M(CLASS_NAME, ParquetCompression) \
    M(CLASS_NAME, ParquetVersion) \
    M(CLASS_NAME, SchemaInferenceMode) \
    M(CLASS_NAME, SecretString) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, UInt32) \
    M(CLASS_NAME, UInt64) \
    M(CLASS_NAME, NonZeroUInt64) \
    M(CLASS_NAME, UInt64Auto) \
    M(CLASS_NAME, URI) \
    M(CLASS_NAME, VortexCompression)

OBJECT_STORAGE_QUEUE_SETTINGS_SUPPORTED_TYPES(ObjectStorageQueueSettings, DECLARE_SETTING_TRAIT)

struct ObjectStorageQueueSettings
{
    ObjectStorageQueueSettings();
    ObjectStorageQueueSettings(const ObjectStorageQueueSettings & settings);
    ObjectStorageQueueSettings(ObjectStorageQueueSettings && settings) noexcept;
    ~ObjectStorageQueueSettings();

    OBJECT_STORAGE_QUEUE_SETTINGS_SUPPORTED_TYPES(ObjectStorageQueueSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    void dumpToSystemEngineSettingsColumns(
        MutableColumnsAndConstraints & params,
        const std::string & table_name,
        const std::string & database_name,
        const StorageObjectStorageQueue & storage,
        bool display_secrets) const;

    void loadFromQuery(ASTStorage & storage_def, bool is_attach, const StorageID & storage_id);

    /// Returns a copy of `changes` with the legacy `s3queue_` prefix stripped
    /// (and `enable_logging_to_s3queue_log` renamed), for callers that derive
    /// other settings (e.g. format settings) from the SETTINGS clause.
    static SettingsChanges normalizeChanges(const SettingsChanges & changes);

    void applyChanges(const SettingsChanges & changes);

    Field get(const std::string & name);

    static bool hasBuiltin(std::string_view name);

    /// Strips the `s3queue_` prefix and maps an old setting name to the current one, as `loadFromQuery` does.
    static std::string resolveName(std::string_view name);

    static Field castValueUtil(std::string_view name, const Field & value);

    /// The format settings whose values in `settings` differ from the defaults.
    static SettingsChanges getFormatSettingsChanges(const Settings & settings);

private:
    std::unique_ptr<ObjectStorageQueueSettingsImpl> impl;
};
}
