#include <base/pathToString.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityInfo.h>
#include <Storages/MergeTree/MergeTreeSettings.h>


namespace fs = std::filesystem;

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool compress_marks;
    extern const MergeTreeSettingsBool write_marks_for_substreams_in_compact_parts;
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsUInt64 parquet_row_group_granularity_rows;
    extern const MergeTreeSettingsUInt64 parquet_row_group_granularity_bytes;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_PART_TYPE;
    extern const int INCORRECT_FILE_NAME;
}


MarkType::MarkType(std::string_view extension)
{
    if (extension.starts_with('.'))
        extension = extension.substr(1);

    if (extension.starts_with('c'))
    {
        compressed = true;
        extension = extension.substr(1);
    }

    if (!extension.starts_with("mrk"))
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Mark file extension does not start with .mrk or .cmrk: {}", extension);

    extension = extension.substr(strlen("mrk"));

    if (extension.empty())
    {
        adaptive = false;
        part_type = MergeTreeDataPartType::Wide;
    }
    else if (extension == "2")
    {
        adaptive = true;
        part_type = MergeTreeDataPartType::Wide;
    }
    else if (extension == "3")
    {
        adaptive = true;
        part_type = MergeTreeDataPartType::Compact;
    }
    else if (extension == "4")
    {
        adaptive = true;
        with_substreams = true;
        part_type = MergeTreeDataPartType::Compact;
    }
    else if (extension == "5")
    {
        adaptive = true;
        part_type = MergeTreeDataPartType::Parquet;
    }
    else
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Unknown mark file extension: '{}'", extension);
}

MarkType::MarkType(bool adaptive_, bool compressed_, bool with_substreams_, MergeTreeDataPartType::Value part_type_)
    : adaptive(adaptive_), compressed(compressed_), with_substreams(with_substreams_), part_type(part_type_)
{
    if (!adaptive && part_type != MergeTreeDataPartType::Wide)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Non-Wide data part type with non-adaptive granularity");
    if (part_type == MergeTreeDataPartType::Unknown)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown data part type");
}

bool MarkType::isMarkFileExtension(std::string_view extension)
{
    return extension.contains("mrk");
}

std::string MarkType::getFileExtension() const
{
    std::string res = compressed ? ".cmrk" : ".mrk";

    if (!adaptive)
    {
        if (part_type != MergeTreeDataPartType::Wide)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Non-Wide data part type with non-adaptive granularity");
        return res;
    }

    switch (part_type)
    {
        case MergeTreeDataPartType::Wide:
            return res + "2";
        case MergeTreeDataPartType::Compact:
            return res + (with_substreams ? "4" : "3");
        case MergeTreeDataPartType::Parquet:
            return res + "5";
        case MergeTreeDataPartType::Unknown:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown data part type");
    }
}

std::string MarkType::describe() const
{
    return fmt::format("adaptive: {}, compressed: {}, with_substreams: {}, part_type: {}", adaptive, compressed, with_substreams, part_type);
}

std::optional<MarkType> MergeTreeIndexGranularityInfo::getMarksTypeFromFilesystem(const IDataPartStorage & data_part_storage)
{
    if (data_part_storage.exists())
        for (auto it = data_part_storage.iterate(); it->isValid(); it->next())
            if (std::string ext = pathToGenericString(fs::path(it->name()).extension()); MarkType::isMarkFileExtension(ext))
                return MarkType(ext);
    return {};
}

MergeTreeIndexGranularityInfo::MergeTreeIndexGranularityInfo(
    const MergeTreeData & storage, const MergeTreeSettings & storage_settings, MergeTreeDataPartType type_)
    : MergeTreeIndexGranularityInfo(
          storage_settings,
          {/// Only Wide parts can be non-adaptive; Compact and Parquet parts are always adaptive (MarkType ctor).
           storage.canUseAdaptiveGranularity() || type_ != MergeTreeDataPartType::Wide,
           storage_settings[MergeTreeSetting::compress_marks],
           type_ == MergeTreeDataPartType::Compact && storage_settings[MergeTreeSetting::write_marks_for_substreams_in_compact_parts],
           type_.getValue()})
{
}

MergeTreeIndexGranularityInfo::MergeTreeIndexGranularityInfo(const MergeTreeSettings & storage_settings, MarkType mark_type_)
    : mark_type(mark_type_)
{
    /// The granules of a Parquet part are the row groups of its Parquet file, which have their own size limits.
    if (mark_type.part_type == MergeTreeDataPartType::Parquet)
    {
        fixed_index_granularity = storage_settings[MergeTreeSetting::parquet_row_group_granularity_rows];
        index_granularity_bytes = storage_settings[MergeTreeSetting::parquet_row_group_granularity_bytes];
    }
    else
    {
        fixed_index_granularity = storage_settings[MergeTreeSetting::index_granularity];
        index_granularity_bytes = storage_settings[MergeTreeSetting::index_granularity_bytes];
    }
}

void MergeTreeIndexGranularityInfo::changeGranularityIfRequired(const IDataPartStorage & data_part_storage)
{
    auto mrk_type = getMarksTypeFromFilesystem(data_part_storage);
    if (mrk_type && !mrk_type->adaptive)
    {
        mark_type.adaptive = false;
        index_granularity_bytes = 0;
    }
}

size_t MergeTreeIndexGranularityInfo::getMarkSizeInBytes(size_t columns_num) const
{
    if (mark_type.part_type == MergeTreeDataPartType::Wide)
        return mark_type.adaptive ? getAdaptiveMrkSizeWide() : getNonAdaptiveMrkSizeWide();
    /// A mark of a Parquet part has the same layout as a mark of a Compact part.
    if (mark_type.part_type == MergeTreeDataPartType::Compact || mark_type.part_type == MergeTreeDataPartType::Parquet)
        return getAdaptiveMrkSizeCompact(columns_num);
    throw Exception(ErrorCodes::UNKNOWN_PART_TYPE, "Unknown part type");
}

std::string MergeTreeIndexGranularityInfo::describe() const
{
    return fmt::format(
        "mark_type: [{}], index_granularity_bytes: {}, fixed_index_granularity: {}",
        mark_type.describe(),
        index_granularity_bytes,
        fixed_index_granularity);
}

size_t getAdaptiveMrkSizeCompact(size_t columns_num)
{
    /// Each mark contains number of rows in granule and two offsets for every column.
    return sizeof(UInt64) * (columns_num * 2 + 1);
}
}
