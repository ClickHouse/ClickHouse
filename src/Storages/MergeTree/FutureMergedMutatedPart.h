#pragma once

#include <base/types.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/MergeType.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Core/UUID.h>


namespace DB
{

class MergeTreeData;

/// Auxiliary struct holding metainformation for the future merged or mutated part.
struct FutureMergedMutatedPart
{
    String name;
    UUID uuid = UUIDHelpers::Nil;
    String path;
    MergeTreeDataPartFormat part_format;
    MergeTreePartInfo part_info;
    MergeTreeData::DataPartsVector parts;
    MergeTreeData::DataPartsVector patch_parts;
    std::vector<std::string> blocking_parts_to_remove;
    MergeType merge_type = MergeType::Regular;
    bool final = false;

    [[nodiscard]] const MergeTreePartition & getPartition() const { return parts.front()->partition; }
    [[nodiscard]] bool isResultPatch() const { return !parts.empty() && parts.front()->info.isPatch();}

    /// `inherited_codec` is the codec that the result is written with if it does not come from the current settings
    /// of the table, see `MergeTreeData::choosePartFormat`.
    /// `parent_part_level` is the level of the parent part of the result and is required when `projection` is set:
    /// projection parts are always of level zero, so the level of the result (used by `min_level_for_parquet_part`)
    /// is the level of the parent part, as when a projection is materialized, see `MergeTreeDataWriter::writeProjectionPart`.
    void assign(
        MergeTreeData::DataPartsVector parts_,
        MergeTreeData::DataPartsVector patch_parts_,
        ProjectionDescriptionRawPtr projection,
        const CompressionCodecPtr & inherited_codec = nullptr,
        std::optional<UInt32> parent_part_level = {});
    void assign(MergeTreeData::DataPartsVector parts_, MergeTreeData::DataPartsVector patch_parts_, MergeTreeDataPartFormat future_part_format);

    /// The format of the result of a merge of `parts_`, which must not be empty.
    /// `projection`, `inherited_codec` and `parent_part_level` are as in `assign`.
    [[nodiscard]] static MergeTreeDataPartFormat chooseFormatOfMergedPart(
        const MergeTreeData::DataPartsVector & parts_,
        ProjectionDescriptionRawPtr projection,
        const CompressionCodecPtr & inherited_codec = nullptr,
        std::optional<UInt32> parent_part_level = {});

    /// Raise the mutation version of the result part above what `assign` derived from the sources.
    /// Used to record mutations that the operation materializes by itself, so that they are not
    /// applied a second time to the result part.
    void raiseMutationVersion(Int64 mutation_version);

    void updatePath(const MergeTreeData & storage, const IReservation * reservation);

private:
    /// Derives `name` from `part_info` and the source parts. Must be called after every change of
    /// `part_info`, because the name encodes it.
    void updateName();
};

using FutureMergedMutatedPartPtr = std::shared_ptr<FutureMergedMutatedPart>;

}
