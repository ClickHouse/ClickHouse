#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/Field.h>
#include <Core/SettingsEnums.h>
#include <Core/SettingsFields.h>
#include <Core/SettingsTierType.h>
#include <base/types.h>
#include <Common/SettingsChanges.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/IColumn_fwd.h>
#include <Disks/CustomDiskRegistration.h>

#include <optional>

namespace boost
{
namespace program_options
{
class options_description;
}
}

namespace Poco
{
namespace Util
{
class AbstractConfiguration;
}
}

namespace DB
{
class ASTStorage;
class Context;
using ContextPtr = std::shared_ptr<const Context>;
struct MergeTreeSettingsImpl;
struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;
struct MutableColumnsAndConstraints;

/// List of available types supported in MergeTreeSettings object
#define MERGETREE_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, AlterColumnSecondaryIndexMode) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, BoolAuto) \
    M(CLASS_NAME, CleanDeletedRows) \
    M(CLASS_NAME, DeduplicateMergeProjectionMode) \
    M(CLASS_NAME, Float) \
    M(CLASS_NAME, Int64) \
    M(CLASS_NAME, LightweightMutationProjectionMode) \
    M(CLASS_NAME, MaxThreads) \
    M(CLASS_NAME, MergeCoordinatorDistributionAlgorithm) \
    M(CLASS_NAME, MergeSelectorAlgorithm) \
    M(CLASS_NAME, Milliseconds) \
    M(CLASS_NAME, NonZeroUInt64) \
    M(CLASS_NAME, Seconds) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, UniqueKeyConflictAction) \
    M(CLASS_NAME, UInt32) \
    M(CLASS_NAME, UInt64) \
    M(CLASS_NAME, UInt64Auto) \
    M(CLASS_NAME, MergeTreeSerializationInfoVersion) \
    M(CLASS_NAME, MergeTreeStringSerializationVersion) \
    M(CLASS_NAME, MergeTreeNullableSerializationVersion) \
    M(CLASS_NAME, MergeTreeObjectSerializationVersion) \
    M(CLASS_NAME, MergeTreeObjectSharedDataSerializationVersion) \
    M(CLASS_NAME, MergeTreeDynamicSerializationVersion) \
    M(CLASS_NAME, MergeTreeObjectTypedSharedDataSerializationVersion) \
    M(CLASS_NAME, MergeTreeSerializationSpillErrorMode) \
    M(CLASS_NAME, MergeTreePatchPartsVersion) \
    M(CLASS_NAME, MergeTreeMapBucketsStrategy) \
    M(CLASS_NAME, MergeTreeMapSerializationVersion) \
    M(CLASS_NAME, MergeTreePartMinMaxIndexColumns) \
    M(CLASS_NAME, SearchOrphanedPartsDisks) \
    M(CLASS_NAME, TextIndexPostingListCodec) \
    M(CLASS_NAME, MergeTreeTextIndexSerializationVersion)

MERGETREE_SETTINGS_SUPPORTED_TYPES(MergeTreeSettings, DECLARE_SETTING_TRAIT)

struct MergeTreeSettings
{
    MergeTreeSettings();
    MergeTreeSettings(const MergeTreeSettings & settings);
    MergeTreeSettings(MergeTreeSettings && settings) noexcept;
    ~MergeTreeSettings();

    MERGETREE_SETTINGS_SUPPORTED_TYPES(MergeTreeSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    [[nodiscard]] bool has(std::string_view name) const;
    [[nodiscard]] bool isChanged(std::string_view name) const;

    bool tryGet(std::string_view name, Field & value) const;
    [[nodiscard]] Field get(std::string_view name) const;

    void set(std::string_view name, const Field & value);

    [[nodiscard]] SettingsChanges changes() const;
    /// Every setting whose value differs from `base`, i.e. what changes when `base` is replaced by this.
    [[nodiscard]] SettingsChanges changesFrom(const MergeTreeSettings & base) const;
    void applyChanges(const SettingsChanges & changes, ContextPtr context, bool is_loading_from_existing_metadata);
    void applyChange(const SettingChange & change, ContextPtr context, bool is_loading_from_existing_metadata);
    /// For the computations that derive a value from the settings a statement would leave behind, and
    /// read scalar settings only. Resolving the `disk` setting creates and registers the disk its
    /// definition describes, and a computation that runs before the statement is known to be allowed
    /// must not do that: a rejected `ALTER TABLE ... MODIFY SETTING disk = disk(...)` would leave the
    /// disk, and the directory it created, behind. The settings update itself resolves it, see
    /// `MergeTreeData::changeSettings`.
    void applyChangesLeavingDiskUnresolved(const SettingsChanges & changes);
    [[nodiscard]] VectorWithMemoryTracking<std::string_view> getAllRegisteredNames() const;
    static std::vector<std::string_view> getAllAliasNames();
    [[nodiscard]] std::string_view getDescription(std::string_view name) const;
    [[nodiscard]] std::string_view getTypeName(std::string_view name) const;
    [[nodiscard]] String getDefaultValueString(std::string_view name) const;
    [[nodiscard]] SettingsTierType getTier(std::string_view name) const;
    void applyCompatibilitySetting(const String & compatibility_value);

    /// NOTE: will rewrite the AST to add immutable settings.
    /// Returns the registration of a disk defined inline with `disk = disk(...)`, see `resolveDiskSetting`.
    CustomDiskRegistrationPtr loadFromQuery(
        ASTStorage & storage_def, ContextPtr context, bool is_loading_from_existing_metadata, bool for_system_database = false,
        bool stored_definition = false);
    /// Adds the settings that are always stated in a table definition (`index_granularity`) with
    /// their current values, unless `changes` already has them.
    void addImmutableSettingsIfAbsent(SettingsChanges & changes) const;
    void loadFromConfig(const String & config_elem, const Poco::Util::AbstractConfiguration & config);

    [[nodiscard]] bool needSyncPart(size_t input_rows, size_t input_bytes) const;
    void sanityCheck(size_t background_pool_tasks, bool background_pool_auto_lowered) const;

    void dumpToSystemMergeTreeSettingsColumns(MutableColumnsAndConstraints & params) const;
    void dumpToSystemCompletionsColumns(MutableColumns & columns) const;

    void addToProgramOptionsIfNotPresent(boost::program_options::options_description & main_options, bool allow_repeated_settings);

    static Field castValueUtil(std::string_view name, const Field & value);
    static String valueToStringUtil(std::string_view name, const Field & value);
    static Field stringToValueUtil(std::string_view name, const String & str);
    static bool hasBuiltin(std::string_view name);
    static std::optional<SettingsTierType> tryGetTierOfBuiltin(std::string_view name);
    static std::string_view resolveName(std::string_view name);
    static bool isReadonlySetting(const String & name);
    static void checkCanSet(std::string_view name, const Field & value);
    static bool isPartFormatSetting(const String & name);

    static bool isDiskSettingChanged(const SettingsChanges & old_changes, const SettingsChanges & new_changes);
    /// Replaces an inline `disk(...)` definition with the name of the disk it describes, creating
    /// that disk if needed. The returned registration has to be kept for as long as the disk is
    /// used, which is done by the table (see `MergeTreeData::setCustomDiskRegistration`). A
    /// `storage_policy` naming the implicit storage policy of a custom disk yields a registration as well.
    static CustomDiskRegistrationPtr resolveDiskSetting(
        SettingsChanges & changes, ContextPtr context, bool is_loading_from_existing_metadata, bool for_system_database = false,
        bool stored_definition = false);
    static CustomDiskRegistrationPtr resolveDiskSetting(
        SettingChange & change, ContextPtr context, bool is_loading_from_existing_metadata, bool for_system_database = false,
        bool stored_definition = false);
    /// The registration of the custom disk that a table uses while `changes` (the settings of the table's definition) do not
    /// name `disk`, i.e. the disk comes from the server's `merge_tree` defaults: the custom disk `effective_disk` (the effective
    /// `disk` of the table if it is set, empty otherwise; it takes precedence even over an explicit `storage_policy`), or, if
    /// `changes` do not name `storage_policy` either, the custom disk whose implicit storage policy (`__<disk>`) is
    /// `effective_storage_policy`, the effective `storage_policy` of the table. nullptr otherwise. Throws if `effective_disk` or
    /// the policy does not exist.
    static CustomDiskRegistrationPtr getRegistrationOfDefaultDisk(
        const String & effective_disk, const String & effective_storage_policy, const SettingsChanges & changes, ContextPtr context);
    /// Whether the tables of the database are server-internal, see `s3_allow_server_credentials_for_system_table_disks`.
    static bool isSystemDatabaseForDisks(const String & database_name);

    /// Cloud only
    static bool isSMTReadonlySetting(const String & name);

private:
    std::unique_ptr<MergeTreeSettingsImpl> impl;
};

/// Column-level Merge-Tree settings which overwrite MergeTree settings
namespace MergeTreeColumnSettings
{
    void validate(const SettingsChanges & changes);
}
}
