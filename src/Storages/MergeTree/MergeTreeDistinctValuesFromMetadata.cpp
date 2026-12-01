#include <Storages/MergeTree/MergeTreeDistinctValuesFromMetadata.h>

#include <Compression/ICompressionCodec.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/Statistics/DistinctValuesFromCompressedSize.h>

#include <Poco/String.h>

#include <algorithm>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_adaptive_codec_selection;
}

namespace
{

/// The compressed size tells the number of distinct values only for the values themselves: not for `Array`, `Map` or
/// `Tuple`, whose sizes add up their elements, and not for JSON or `Dynamic` with their own streams.
///
/// Not for a `Nullable` column either. Its size takes the NULLs for one more value that repeats, while an equality
/// between join keys does not match a NULL with a NULL, and the size does not tell how many NULLs there are: a
/// column of NULLs would be a constant, and its self-join a cross product instead of no rows.
bool hasScalarValues(const DataTypePtr & type)
{
    const auto nested = removeLowCardinality(type);
    if (nested->isNullable())
        return false;
    return nested->isValueRepresentedByNumber() || isStringOrFixedString(nested) || isUUID(nested) || isIPv6(nested);
}

/// Whether every codec of `codec` (a `CODEC(...)` description) is a general purpose one. `Delta`, `DoubleDelta`,
/// `Gorilla`, `T64`, `GCD`, `FPC` and the like compress by the order of the values rather than by their repetition,
/// so the compressed size says nothing about the number of distinct values, and neither does the size of a column
/// that is not compressed at all (`NONE`). `Default` stands for the default codec
/// of the part, which can be a specialized one as well (`default_compression_codec`); `uses_default` tells whether it
/// is among the codecs.
bool hasOnlyGeneralPurposeCodecs(const ASTPtr & codec, bool & uses_default)
{
    const auto * function = codec ? codec->as<ASTFunction>() : nullptr;
    if (!function || !function->arguments)
        return false;

    for (const auto & child : function->arguments->children)
    {
        String name;
        if (const auto * identifier = child->as<ASTIdentifier>())
            name = identifier->name();
        else if (const auto * inner_function = child->as<ASTFunction>())
            name = inner_function->name;
        else
            return false;

        name = Poco::toUpper(name);
        if (name == "DEFAULT")
            uses_default = true;
        else if (name != "LZ4" && name != "LZ4HC" && name != "ZSTD")
            return false;
    }
    return true;
}

/// Whether the default codec of the part, that compresses the columns without a codec or with `CODEC(Default)`,
/// is known and a general purpose one.
bool hasGeneralPurposeDefaultCodec(const IMergeTreeDataPart & part)
{
    /// A codec recovered from the files of the part may be of another family than the one it was written with.
    if (!part.default_codec || part.default_codec_is_approximate)
        return false;

    bool uses_default = false;
    return hasOnlyGeneralPurposeCodecs(part.default_codec->getFullCodecDescription(), uses_default) && !uses_default;
}

/// The sizes of the columns of the part if they can tell the numbers of distinct values, nullptr if they cannot. A
/// Compact part does not keep the sizes of its columns. A projection part holds the rows of the projection in the
/// order of its own sorting key, which compresses the columns of that key by their runs of equal values (the sorting
/// key of the table is excluded for the same reason). The files of a part on a remote disk do not tell the codec
/// they were written with: reading it from them, as for a part on a local disk (see
/// `IMergeTreeDataPart::isColumnStoredWithGeneralPurposeCodecs`), is a request per file of every part, too much for
/// the planning of a query, and the declared codec is the current one, while a codec-only `ALTER` leaves the parts as
/// they were written. The metadata version of a part does not tell it either: a mutation of another column gives the
/// new part the current version and keeps the files of this column, and so does `ATTACH PARTITION FROM` a table with
/// other codecs.
IMergeTreeDataPart::ColumnSizeByNameConstPtr getColumnSizesIfUsable(const IMergeTreeDataPart & part)
{
    if (part.getType() != MergeTreeDataPartType::Wide || part.isProjectionPart() || part.isStoredOnRemoteDisk())
        return nullptr;
    return part.getColumnSizes();
}

/// The compressed size of the column in `part_sizes`, 0 if there is none: without `part_sizes`, or for a part without
/// the column (added by `ALTER` and not materialized).
UInt64 getCompressedSize(const IMergeTreeDataPart::ColumnSizeByNameConstPtr & part_sizes, const String & column_name)
{
    if (!part_sizes)
        return 0;
    const auto it = part_sizes->find(column_name);
    return it == part_sizes->end() ? 0 : it->second.data_compressed;
}

}

UnorderedMapWithMemoryTracking<String, UInt64> estimateDistinctValuesFromMetadata(
    const DataPartsVector & parts, const StorageMetadataPtr & metadata, const Names & column_names)
{
    const auto & columns = metadata->getColumns();

    if (parts.empty())
        return {};

    /// Adaptive codec selection compresses the columns with the default codec by a specialized codec where it is
    /// smaller, block by block, and the parts do not tell for which blocks it did. The declared codec of a column
    /// does not tell that it was not written so either: a codec-only `ALTER` leaves the parts as they were. So a
    /// table with the setting gets no estimate for any column.
    ///
    /// Only the current setting of the table is known, not the one each part was written with. A part written with
    /// it stays as it is after the setting is switched off. It is noticed by its first block, when that is stored by
    /// a specialized codec or without compression (see `IMergeTreeDataPart::isColumnStoredWithGeneralPurposeCodecs`),
    /// but not when the default codec was the smallest for that block: telling it apart from a part written without
    /// the setting would take the codec of every block of the file.
    if ((*parts.front()->storage.getSettings())[MergeTreeSetting::enable_adaptive_codec_selection])
        return {};

    /// The rows and the compressed bytes of a column in the parts whose size of the column tells its number of
    /// distinct values, and the rows of the other parts, which can hold any values.
    struct CompressedSize
    {
        UInt64 rows = 0;
        UInt64 compressed_bytes = 0;
        UInt64 rows_without_size = 0;
        /// The column is compressed by the default codec of each part (without a codec, or with `CODEC(Default)`).
        bool uses_default_codec = false;

        [[nodiscard]] std::optional<UInt64> estimateDistinctValues() const
        {
            return estimateDistinctValuesFromCompressedSize(rows, compressed_bytes, rows_without_size);
        }
    };
    /// The codec compresses the sequence of the values, so a column in the order of the sorting key compresses by
    /// its runs of equal values rather than by their number: 5000 values repeated 20 times each take less than a bit
    /// per row. Columns of the sorting key get no estimate.
    const Names sorting_key_columns = metadata->getColumnsRequiredForSortingKey();

    UnorderedMapWithMemoryTracking<String, CompressedSize> sizes;
    for (const auto & column_name : column_names)
    {
        const auto * column = columns.tryGet(column_name);
        if (!column || column->default_desc.kind == ColumnDefaultKind::Alias || column->default_desc.kind == ColumnDefaultKind::Ephemeral)
            continue;
        if (std::ranges::find(sorting_key_columns, column_name) != sorting_key_columns.end())
            continue;
        if (!hasScalarValues(column->type))
            continue;

        bool uses_default_codec = !column->codec;
        if (column->codec && !hasOnlyGeneralPurposeCodecs(column->codec, uses_default_codec))
            continue;
        sizes.emplace(column_name, CompressedSize{.uses_default_codec = uses_default_codec});
    }

    for (const auto & data_part : parts)
    {
        const auto part_sizes = getColumnSizesIfUsable(*data_part);

        /// The default codec of a part is the one of the table (`default_compression_codec`), of the `<compression>`
        /// configuration of the server, or of a `TTL ... RECOMPRESS`. When it is specialized or unknown in any part,
        /// the columns that it compresses get no estimate.
        if (part_sizes && !hasGeneralPurposeDefaultCodec(*data_part))
            std::erase_if(sizes, [](const auto & column) { return column.second.uses_default_codec; });

        if (sizes.empty())
            return {};

        for (auto & [column_name, size] : sizes)
        {
            if (const UInt64 compressed_bytes = getCompressedSize(part_sizes, column_name))
            {
                size.rows += data_part->rows_count;
                size.compressed_bytes += compressed_bytes;
            }
            else
            {
                size.rows_without_size += data_part->rows_count;
            }
        }
    }

    /// A part that stores the column by another codec than the declared one (after a codec-only `ALTER`) tells nothing
    /// by its size either, so its rows have no size. That is checked only for the columns with an estimate by their
    /// sizes, as it reads the beginning of each data file of the column in every part.
    std::erase_if(sizes, [](const auto & column) { return !column.second.estimateDistinctValues(); });
    for (const auto & data_part : parts)
    {
        if (sizes.empty())
            return {};

        const auto part_sizes = getColumnSizesIfUsable(*data_part);
        for (auto & [column_name, size] : sizes)
        {
            const UInt64 compressed_bytes = getCompressedSize(part_sizes, column_name);
            if (compressed_bytes == 0 || data_part->isColumnStoredWithGeneralPurposeCodecs(column_name))
                continue;

            size.rows -= data_part->rows_count;
            size.compressed_bytes -= compressed_bytes;
            size.rows_without_size += data_part->rows_count;
        }
    }

    UnorderedMapWithMemoryTracking<String, UInt64> result;
    for (const auto & [column_name, size] : sizes)
        if (auto distinct_values = size.estimateDistinctValues())
            result.emplace(column_name, *distinct_values);
    return result;
}

}
