#include <Backups/BackupInfo.h>
#include <Backups/BackupSettings.h>
#include <Backups/RestoreSettings.h>
#include <Core/SettingsFields.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTFunction.h>
#include <Common/StringUtils.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Backups/SettingsFieldOptionalBool.h>
#include <Backups/SettingsFieldOptionalUUID.h>
#include <Backups/SettingsFieldOptionalString.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_PARSE_BACKUP_SETTINGS;
    extern const int LOGICAL_ERROR;
}

namespace
{
    struct SettingFieldRestoreTableCreationMode
    {
        RestoreTableCreationMode value;

        explicit SettingFieldRestoreTableCreationMode(RestoreTableCreationMode value_) : value(value_) {}

        explicit SettingFieldRestoreTableCreationMode(const Field & field)
        {
            if (field.getType() == Field::Types::String)
            {
                const String & str = field.safeGet<String>();
                if (str == "1" || equalsCaseInsensitive(str, "true") || equalsCaseInsensitive(str, "create"))
                {
                    value = RestoreTableCreationMode::kCreate;
                    return;
                }

                if (str == "0" || equalsCaseInsensitive(str, "false") || equalsCaseInsensitive(str, "must exist") || equalsCaseInsensitive(str, "must-exist"))
                {
                    value = RestoreTableCreationMode::kMustExist;
                    return;
                }

                if (equalsCaseInsensitive(str, "if not exists") || equalsCaseInsensitive(str, "if-not-exists")
                    || equalsCaseInsensitive(str, "create if not exists") || equalsCaseInsensitive(str, "create-if-not-exists"))
                {
                    value = RestoreTableCreationMode::kCreateIfNotExists;
                    return;
                }
            }

            if (field.getType() == Field::Types::UInt64)
            {
                UInt64 number = field.safeGet<UInt64>();
                if (number == 1)
                {
                    value = RestoreTableCreationMode::kCreate;
                    return;
                }

                if (number == 0)
                {
                    value = RestoreTableCreationMode::kMustExist;
                    return;
                }
            }

            if (field.getType() == Field::Types::Bool)
            {
                value = field.safeGet<bool>() ? RestoreTableCreationMode::kCreate : RestoreTableCreationMode::kMustExist;
                return;
            }

            throw Exception(ErrorCodes::CANNOT_PARSE_BACKUP_SETTINGS, "Cannot parse creation mode from {}", field);
        }

        explicit operator Field() const
        {
            switch (value)
            {
                case RestoreTableCreationMode::kCreate: return Field{"create"};
                case RestoreTableCreationMode::kMustExist: return Field{"must-exist"};
                case RestoreTableCreationMode::kCreateIfNotExists: return Field{"if-not-exists"};
            }
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected value of enum RestoreTableCreationMode: {}", static_cast<int>(value));
        }

        [[nodiscard]] String toString() const
        {
            switch (value)
            {
                case RestoreTableCreationMode::kCreate: return "true";
                case RestoreTableCreationMode::kMustExist: return "false";
                case RestoreTableCreationMode::kCreateIfNotExists: return "if-not-exists";
            }
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected value of enum RestoreTableCreationMode: {}", static_cast<int>(value));
        }
    };

    using SettingFieldRestoreDatabaseCreationMode = SettingFieldRestoreTableCreationMode;

    struct SettingFieldRestoreAccessCreationMode
    {
        RestoreAccessCreationMode value;

        explicit SettingFieldRestoreAccessCreationMode(RestoreAccessCreationMode value_) : value(value_) {}

        explicit SettingFieldRestoreAccessCreationMode(const Field & field)
        {
            if (field.getType() == Field::Types::String)
            {
                const String & str = field.safeGet<String>();
                if (str == "1" || equalsCaseInsensitive(str, "true") || equalsCaseInsensitive(str, "create"))
                {
                    value = RestoreAccessCreationMode::kCreate;
                    return;
                }

                if (equalsCaseInsensitive(str, "if not exists") || equalsCaseInsensitive(str, "if-not-exists")
                    || equalsCaseInsensitive(str, "create if not exists") || equalsCaseInsensitive(str, "create-if-not-exists"))
                {
                    value = RestoreAccessCreationMode::kCreateIfNotExists;
                    return;
                }

                if (equalsCaseInsensitive(str, "replace") || equalsCaseInsensitive(str, "create or replace") || equalsCaseInsensitive(str, "create-or-replace"))
                {
                    value = RestoreAccessCreationMode::kReplace;
                    return;
                }
            }

            if (field.getType() == Field::Types::UInt64)
            {
                UInt64 number = field.safeGet<UInt64>();
                if (number == 1)
                {
                    value = RestoreAccessCreationMode::kCreate;
                    return;
                }
            }

            if (field.getType() == Field::Types::Bool && field.safeGet<bool>())
            {
                value = RestoreAccessCreationMode::kCreate;
                return;
            }

            throw Exception(ErrorCodes::CANNOT_PARSE_BACKUP_SETTINGS, "Cannot parse creation mode from {}", field);
        }

        explicit operator Field() const
        {
            switch (value)
            {
                case RestoreAccessCreationMode::kCreate: return Field{"create"};
                case RestoreAccessCreationMode::kCreateIfNotExists: return Field{"if-not-exists"};
                case RestoreAccessCreationMode::kReplace: return Field{"replace"};
            }
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected value of enum RestoreAccessCreationMode: {}", static_cast<int>(value));
        }

        [[nodiscard]] String toString() const
        {
            switch (value)
            {
                case RestoreAccessCreationMode::kCreate: return "true";
                case RestoreAccessCreationMode::kCreateIfNotExists: return "if-not-exists";
                case RestoreAccessCreationMode::kReplace: return "replace";
            }
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected value of enum RestoreAccessCreationMode: {}", static_cast<int>(value));
        }
    };

    using SettingFieldRestoreUDFCreationMode = SettingFieldRestoreAccessCreationMode;
    using SettingFieldRestoreNamedCollectionCreationMode = SettingFieldRestoreAccessCreationMode;
    using SettingFieldRestoreWorkloadsAndResourcesCreationMode = SettingFieldRestoreAccessCreationMode;
    using SettingFieldRestoreHandlerCreationMode = SettingFieldRestoreAccessCreationMode;
}

#if CLICKHOUSE_CLOUD
#define LIST_OF_CLOUD_RESTORE_SETTINGS(M) \
    M(Bool, allow_local_dictionary_source)
#else
#define LIST_OF_CLOUD_RESTORE_SETTINGS(M)
#endif

/// List of restore settings except base_backup_name and cluster_host_ids.
#define LIST_OF_RESTORE_SETTINGS(M) \
    M(String, id) \
    M(String, password) \
    M(Bool, structure_only) \
    M(OptionalBool, restore_table_data) \
    M(OptionalBool, restore_access_entities) \
    M(OptionalBool, restore_functions) \
    M(OptionalBool, restore_named_collections) \
    M(RestoreTableCreationMode, create_table) \
    M(RestoreDatabaseCreationMode, create_database) \
    M(Bool, allow_different_table_def) \
    M(Bool, allow_different_database_def) \
    M(Bool, async) \
    M(UInt64, shard_num) \
    M(UInt64, replica_num) \
    M(UInt64, shard_num_in_backup) \
    M(UInt64, replica_num_in_backup) \
    M(Bool, allow_non_empty_tables) \
    M(RestoreAccessCreationMode, create_access) \
    M(Bool, skip_unresolved_access_dependencies) \
    M(Bool, restore_access_entities_with_current_grants) \
    M(Bool, update_access_entities_dependents) \
    M(RestoreUDFCreationMode, create_function) \
    M(RestoreNamedCollectionCreationMode, create_named_collection) \
    M(RestoreWorkloadsAndResourcesCreationMode, create_workloads_and_resources) \
    M(RestoreHandlerCreationMode, create_handler) \
    M(Bool, allow_azure_native_copy) \
    M(Bool, allow_s3_native_copy) \
    M(Bool, use_same_s3_credentials_for_base_backup) \
    M(Bool, use_same_password_for_base_backup) \
    M(Bool, restore_broken_parts_as_detached) \
    LIST_OF_CLOUD_RESTORE_SETTINGS(M) \
    M(Bool, internal) \
    M(String, host_id) \
    M(OptionalString, storage_policy) \
    M(OptionalUUID, restore_uuid)

namespace
{
    /// `allow_unresolved_access_dependencies` is the obsolete name of `skip_unresolved_access_dependencies`:
    /// either sets the field, and a reset of either drops both.
    std::string_view canonicalRestoreSettingName(std::string_view name)
    {
        if (name == "allow_unresolved_access_dependencies")
            return "skip_unresolved_access_dependencies";
        return name;
    }

    /// The restore-specific names. The obsolete name above is kept out of the macro, so it is canonicalized
    /// rather than listed.
    constexpr std::string_view RESTORE_SPECIFIC_SETTING_NAMES[] = {
#define RESTORE_SETTING_NAME(TYPE, NAME) #NAME,
        LIST_OF_RESTORE_SETTINGS(RESTORE_SETTING_NAME)
#undef RESTORE_SETTING_NAME
    };
}

RestoreSettings RestoreSettings::fromRestoreQuery(const ASTBackupQuery & query)
{
    RestoreSettings res;

    {
        const auto & settings
            = resolveDefaultedSettings(query, RESTORE_SPECIFIC_SETTING_NAMES, canonicalRestoreSettingName).changes;
        for (const auto & setting : settings)
        {
            const std::string_view name = canonicalRestoreSettingName(setting.name);
#define GET_RESTORE_SETTINGS_FROM_QUERY(TYPE, NAME) \
            if (name == #NAME) \
                res.NAME = SettingField##TYPE{setting.value}.value; \
            else

            LIST_OF_RESTORE_SETTINGS(GET_RESTORE_SETTINGS_FROM_QUERY)
            /// else
            {
                /// (if `name` is not the name of a field of RestoreSettings)
                res.core_settings.emplace_back(setting);
            }
        }
    }

    if (query.base_backup_name)
        res.base_backup_info = BackupInfo::fromAST(*query.base_backup_name);

    if (query.cluster_host_ids)
        res.cluster_host_ids = BackupSettings::Util::clusterHostIDsFromAST(*query.cluster_host_ids);

    return res;
}

CoreSettingsFromQuery RestoreSettings::extractCoreSettingsFromQuery(const ASTBackupQuery & query)
{
    return extractCoreSettings(query, RESTORE_SPECIFIC_SETTING_NAMES, canonicalRestoreSettingName);
}

void RestoreSettings::copySettingsToQuery(ASTBackupQuery & query) const
{
    SettingsChanges changes;

    /// Copy the fields of the RestoreSettings to the query.
    static const RestoreSettings default_settings;

#define COPY_RESTORE_SETTINGS_TO_QUERY(TYPE, NAME) \
    if ((NAME) != default_settings.NAME) \
        changes.emplace_back(#NAME, static_cast<Field>(SettingField##TYPE{NAME})); \

    LIST_OF_RESTORE_SETTINGS(COPY_RESTORE_SETTINGS_TO_QUERY)

    /// Read from the incoming clause before it is replaced.
    const auto core_default_names = extractCoreSettingsFromQuery(query).default_names;
    query.setSettings(makeSettingsClauseForOtherHosts(std::move(changes), core_settings, core_default_names));

    auto base_backup_name = base_backup_info ? base_backup_info->toAST() : nullptr;
    if (base_backup_name)
        query.setOrReplace(query.base_backup_name, base_backup_name);
    else
        query.reset(query.base_backup_name);

    query.setClusterHostIDs(!cluster_host_ids.empty() ? BackupSettings::Util::clusterHostIDsToAST(cluster_host_ids) : nullptr);
}

std::map<String, String> RestoreSettings::getSerializedSettings() const
{
    std::map<String, String> res;

    /// Serialize via the setting field's own `toString` (the canonical representation, consistent with
    /// `system.query_log.Settings` and `engine_settings`) rather than going through `FieldVisitorToString`.
#define SERIALIZE_RESTORE_SETTING(TYPE, NAME) \
    res[#NAME] = SettingField##TYPE{NAME}.toString();

    LIST_OF_RESTORE_SETTINGS(SERIALIZE_RESTORE_SETTING)
#undef SERIALIZE_RESTORE_SETTING

    /// The three granular restore settings default to the effective inverse of `structure_only`.
    /// Log those effective values rather than the unset optional values so `system.backups` and
    /// `system.backup_log` accurately describe the behavior of a restore operation.
    res["restore_table_data"] = shouldRestoreTableData() ? "1" : "0";
    res["restore_access_entities"] = shouldRestoreAccessEntities() ? "1" : "0";
    res["restore_functions"] = shouldRestoreFunctions() ? "1" : "0";
    /// Named collections default to being restored even under `structure_only`, log the effective value too.
    res["restore_named_collections"] = shouldRestoreNamedCollections() ? "1" : "0";

    /// Never expose the password; drop purely internal fields that are not user-facing settings
    /// (`id` has its own column, the rest are internal plumbing for RESTORE ON CLUSTER).
    for (const auto * key : {"password", "id", "internal", "host_id", "restore_uuid", "allow_local_dictionary_source"})
        res.erase(key);

    return res;
}

}
