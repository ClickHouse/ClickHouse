#include <base/pathToString.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

MergeTreeDataPartFormat FutureMergedMutatedPart::chooseFormatOfMergedPart(
    const MergeTreeData::DataPartsVector & parts_,
    ProjectionDescriptionRawPtr projection,
    const CompressionCodecPtr & inherited_codec,
    std::optional<UInt32> parent_part_level)
{
    if (projection && !parent_part_level)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The level of the parent part is required to choose the format of a merged projection part");

    size_t sum_rows = 0;
    size_t sum_bytes_uncompressed = 0;
    MergeTreeDataPartType future_part_type;
    UInt32 max_level = 0;

    for (const auto & part : parts_)
    {
        sum_rows += part->rows_count;
        sum_bytes_uncompressed += part->getTotalColumnsSize().data_uncompressed;
        /// The order of `Wide` and `Compact` is not related to `Parquet`, so `Parquet` parts don't restrict the result.
        if (part->getType() != MergeTreeDataPartType::Parquet)
            future_part_type = std::min(future_part_type, part->getType());
        max_level = std::max(max_level, part->info.level);
    }

    /// Projection parts are always of level zero (`MergeListElement::FAKE_RESULT_PART_FOR_PROJECTION`), so the level
    /// of a merged projection part is the level of its parent part.
    const UInt32 result_level = projection ? *parent_part_level : max_level + 1;
    auto chosen_format = parts_.front()->storage.choosePartFormat(sum_bytes_uncompressed, sum_rows, result_level, projection, inherited_codec);
    if (chosen_format.part_type == MergeTreeDataPartType::Parquet)
        future_part_type = chosen_format.part_type;
    else
        future_part_type = std::min(future_part_type, chosen_format.part_type);

    /// The storage type needs no clamping to the sources: merges always rewrite the data, and a
    /// mutation whose result storage type differs from the source's is routed to a full rewrite
    /// (see `rewritesAllPartColumns`).
    return {future_part_type, chosen_format.storage_type};
}

void FutureMergedMutatedPart::assign(
    MergeTreeData::DataPartsVector parts_,
    MergeTreeData::DataPartsVector patch_parts_,
    ProjectionDescriptionRawPtr projection,
    const CompressionCodecPtr & inherited_codec,
    std::optional<UInt32> parent_part_level)
{
    if (parts_.empty())
        return;

    auto future_part_format = chooseFormatOfMergedPart(parts_, projection, inherited_codec, parent_part_level);
    assign(std::move(parts_), std::move(patch_parts_), future_part_format);
}

void FutureMergedMutatedPart::assign(MergeTreeData::DataPartsVector parts_, MergeTreeData::DataPartsVector patch_parts_, MergeTreeDataPartFormat future_part_format)
{
    if (parts_.empty())
        return;

    for (const MergeTreeData::DataPartPtr & part : parts_)
    {
        const MergeTreeData::DataPartPtr & first_part = parts_.front();

        if (part->partition.value != first_part->partition.value)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempting to merge parts {} and {} that are in different partitions",
                first_part->name, part->name);
    }

    parts = std::move(parts_);
    patch_parts = std::move(patch_parts_);

    UInt32 max_level = 0;
    Int64 max_mutation = 0;

    for (const auto & part : parts)
    {
        max_level = std::max(max_level, part->info.level);
        max_mutation = std::max(max_mutation, part->info.mutation);
    }

    for (const auto & patch : patch_parts)
    {
        Int64 max_patch_version = patch->getPatchPartIndex().getMaxDataVersion();
        max_mutation = std::max(max_mutation, max_patch_version);
    }

    part_format = future_part_format;
    part_info.setPartitionId(parts.front()->info.getPartitionId());
    part_info.min_block = parts.front()->info.min_block;
    part_info.max_block = parts.back()->info.max_block;
    part_info.level = max_level + 1;
    part_info.mutation = max_mutation;

    updateName();
}

void FutureMergedMutatedPart::raiseMutationVersion(Int64 mutation_version)
{
    if (mutation_version < part_info.mutation)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot lower the mutation version of the future part {} from {} to {}",
            name, part_info.mutation, mutation_version);

    part_info.mutation = mutation_version;
    updateName();
}

void FutureMergedMutatedPart::updateName()
{
    if (parts.front()->storage.format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        DayNum min_date = DayNum(std::numeric_limits<UInt16>::max());
        DayNum max_date = DayNum(std::numeric_limits<UInt16>::min());
        for (const auto & part : parts)
        {
            /// NOTE: getting min and max dates from part names (instead of part data) because we want
            /// the merged part name be determined only by source part names.
            /// It is simpler this way when the real min and max dates for the block range can change
            /// (e.g. after an ALTER DELETE command).
            DayNum part_min_date;
            DayNum part_max_date;
            MergeTreePartInfo::parseMinMaxDatesFromPartName(part->name, part_min_date, part_max_date);
            min_date = std::min(min_date, part_min_date);
            max_date = std::max(max_date, part_max_date);
        }

        name = part_info.getPartNameV0(min_date, max_date);
    }
    else
    {
        name = part_info.getPartNameV1();
    }
}

void FutureMergedMutatedPart::updatePath(const MergeTreeData & storage, const IReservation * reservation)
{
    path = pathToGenericString(fs::path(storage.getFullPathOnDisk(reservation->getDisk())) / name);
    path += "/";
}

}
