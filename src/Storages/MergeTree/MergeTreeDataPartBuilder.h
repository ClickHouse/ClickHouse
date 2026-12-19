#pragma once

#include <IO/ReadSettings.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityInfo.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <Storages/MergeTree/PartDirIntent.h>
#include <optional>

namespace DB
{

class IDataPartStorage;
class IMergeTreeDataPart;
class IVolume;
class IDisk;
class MergeTreeData;
struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;

struct ProjectionDescription;
using ProjectionDescriptionRawPtr = const ProjectionDescription *;

using MutableDataPartStoragePtr = std::shared_ptr<IDataPartStorage>;
using VolumePtr = std::shared_ptr<IVolume>;

/// Class that helps to create a data part with different variations of arguments.
class MergeTreeDataPartBuilder
{
public:
    MergeTreeDataPartBuilder(
        const MergeTreeData & data_,
        String name_,
        VolumePtr volume_,
        String root_path_,
        String part_dir_,
        const ReadSettings & read_settings_,
        PartDirIntent intent_);

    MergeTreeDataPartBuilder(
        const MergeTreeData & data_,
        String name_,
        MutableDataPartStoragePtr part_storage_,
        const ReadSettings & read_settings_,
        PartDirIntent intent_);

    std::shared_ptr<IMergeTreeDataPart> build();

    using Self = MergeTreeDataPartBuilder;

    Self & withPartInfo(MergeTreePartInfo part_info_);
    Self & withParentPart(const IMergeTreeDataPart * parent_part_);
    Self & withProjection(ProjectionDescriptionRawPtr projection_);
    /// The effective settings of the part (with a projection's `WITH SETTINGS` already applied).
    /// A merge passes the snapshot it priced its memory reservation against, so the part it builds
    /// (e.g. its mark layout) cannot observe a concurrent `ALTER ... MODIFY SETTING`. If not set, the
    /// live table settings are used.
    Self & withSettings(MergeTreeSettingsPtr settings_);
    Self & withPartType(MergeTreeDataPartType part_type_);
    Self & withPartStorageType(MergeTreeDataPartStorageType storage_type_);
    Self & withPartFormat(MergeTreeDataPartFormat format_);
    Self & withPartFormatFromDisk();
    Self & withBytesAndRows(size_t bytes_uncompressed, size_t rows_count, UInt32 part_level);
    /// Do not persist the version metadata of the part, because its Keeper znode may not exist.
    /// Used only by `SharedMergeTree`.
    Self & withoutPersistedVersionMetadata();

    using PartStorageAndMarkType = std::pair<MutableDataPartStoragePtr, std::optional<MarkType>>;

    static PartStorageAndMarkType getPartStorageAndMarkType(
        const VolumePtr & volume_,
        const String & root_path_,
        const String & part_dir_,
        const ReadSettings & read_settings);

    /// The storage of an existing part directory for its removal. Loads only the manifests of a blob-list part and its projections.
    static MutableDataPartStoragePtr getPartStorageForRemoval(
        const VolumePtr & volume_,
        const String & root_path_,
        const String & part_dir_,
        const ReadSettings & read_settings);

private:
    Self & withPartFormatFromVolume();
    Self & withPartFormatFromStorage();

    static MutableDataPartStoragePtr getPartStorageByType(
        MergeTreeDataPartStorageType storage_type_,
        const VolumePtr & volume_,
        const String & root_path_,
        const String & part_dir_,
        bool initialize,
        const ReadSettings & read_settings);

    const MergeTreeData & data;
    const String name;
    const VolumePtr volume;
    const String root_path;
    const String part_dir;

    std::optional<MergeTreePartInfo> part_info;
    std::optional<MergeTreeDataPartType> part_type;
    MutableDataPartStoragePtr part_storage;
    const IMergeTreeDataPart * parent_part = nullptr;
    ProjectionDescriptionRawPtr projection = nullptr;
    MergeTreeSettingsPtr settings;

    const PartDirIntent intent;
    bool persist_version_metadata = true;
    const ReadSettings read_settings;
};

}
