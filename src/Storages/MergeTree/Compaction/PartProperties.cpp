#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
}

namespace
{

std::string astToString(ASTPtr ast_ptr)
{
    if (!ast_ptr)
        return "";

    return ast_ptr->formatWithSecretsOneLine();
}

std::optional<PartProperties::GeneralTTLInfo> buildGeneralTTLInfo(StorageMetadataPtr metadata_snapshot, MergeTreeDataPartPtr part)
{
    if (!metadata_snapshot->hasAnyTTL())
        return std::nullopt;

    return PartProperties::GeneralTTLInfo{
        .has_any_non_finished_ttls = part->ttl_infos.hasAnyNonFinishedTTLs(),
        .has_any_non_finished_row_ttls = part->ttl_infos.hasAnyNonFinishedRowTTLs(),
        .has_any_non_finished_column_ttls = part->ttl_infos.hasAnyNonFinishedColumnTTLs(),
        .part_min_ttl = part->ttl_infos.part_min_ttl,
        .part_max_ttl = part->ttl_infos.part_max_ttl,
        .column_min_ttl = part->ttl_infos.getMinimalNonFinishedColumnTTL(),
    };
}

std::optional<PartProperties::RecompressTTLInfo> buildRecompressTTLInfo(StorageMetadataPtr metadata_snapshot, MergeTreeDataPartPtr part, time_t current_time)
{
    if (!metadata_snapshot->hasAnyRecompressionTTL())
        return std::nullopt;

    const auto & recompression_ttls = metadata_snapshot->getRecompressionTTLs();
    const auto ttl_description = selectTTLDescriptionForTTLInfos(recompression_ttls, part->ttl_infos.recompression_ttl, current_time, true);

    if (ttl_description)
    {
        /// If the part's own default codec could not be recovered exactly (see
        /// `IMergeTreeDataPart::default_codec_is_approximate`), the comparison below cannot be trusted
        /// either way: treat the codec as unknown and always let the merge selector reconsider the
        /// part, rather than risk a wrong guess suppressing a recompression that is still needed.
        if (part->default_codec_is_approximate)
            return PartProperties::RecompressTTLInfo{
                .will_change_codec = true,
                .next_recompress_ttl = part->ttl_infos.getMinimalMaxRecompressionTTL(),
            };

        /// FIXME: Implement in other way -- not string comparison
        const std::string next_codec = astToString(ttl_description->recompression_codec);
        const std::string current_codec = astToString(part->default_codec->getFullCodecDescription());

        return PartProperties::RecompressTTLInfo{
            .will_change_codec = (next_codec != current_codec),
            .next_recompress_ttl = part->ttl_infos.getMinimalMaxRecompressionTTL(),
        };
    }

    return std::nullopt;
}

std::set<std::string> getCalculatedProjectionNames(const MergeTreeDataPartPtr & part)
{
    std::set<std::string> projection_names;

    /// A broken projection that may hold lightweight-deleted rows still counts: its part has `_row_exists`, so a merge rebuilds or drops it.
    for (auto && [name, projection_part] : part->getProjectionParts())
        if (!projection_part->is_broken || !part->getProjectionPartDeletedRowsReason(*projection_part).empty())
            projection_names.insert(name);

    return projection_names;
}

struct BlockColumnsPresence
{
    bool has_block_number = false;
    bool has_block_offset = false;
};

BlockColumnsPresence getBlockColumnsPresence(const MergeTreeDataPartPtr & part)
{
    BlockColumnsPresence stored{
        .has_block_number = part->getColumns().contains(BlockNumberColumn::name),
        .has_block_offset = part->getColumns().contains(BlockOffsetColumn::name),
    };

    if (stored.has_block_number || stored.has_block_offset)
        return stored;

    /// Only merges and mutations store the columns, so a part without them is merged with the parts that
    /// a merge in this table produces. If no column is enabled, a merge drops them, and only the parts
    /// that store one column without another stay apart.
    const auto data_settings = part->storage.getSettings();

    BlockColumnsPresence enabled{
        .has_block_number = (*data_settings)[MergeTreeSetting::enable_block_number_column],
        .has_block_offset = (*data_settings)[MergeTreeSetting::enable_block_offset_column],
    };

    if (enabled.has_block_number || enabled.has_block_offset)
        return enabled;

    return {.has_block_number = true, .has_block_offset = true};
}

}

PartProperties buildPartProperties(
    const MergeTreeDataPartPtr & part,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    time_t current_time)
{
    const auto block_columns = getBlockColumnsPresence(part);

    return PartProperties{
        .name = part->name,
        .info = part->info,
        .projection_names = getCalculatedProjectionNames(part),
        .has_block_number_column = block_columns.has_block_number,
        .has_block_offset_column = block_columns.has_block_offset,
        .all_ttl_calculated_if_any = part->checkAllTTLCalculated(metadata_snapshot),
        .is_in_volume_where_merges_avoid = !part->shallParticipateInMerges(storage_policy),
        .size = part->getExistingBytesOnDisk(),
        .age = current_time - part->modification_time,
        .rows = part->rows_count,
        .general_ttl_info = buildGeneralTTLInfo(metadata_snapshot, part),
        .recompression_ttl_info = buildRecompressTTLInfo(metadata_snapshot, part, current_time),
    };
}

}
