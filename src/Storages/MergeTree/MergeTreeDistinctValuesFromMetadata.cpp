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

#include <Common/HashTable/Hash.h>
#include <Common/SipHash.h>

#include <Poco/String.h>

#include <algorithm>
#include <cmath>
#include <unordered_set>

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

/// The number of distinct values of the first column of the primary key from the values of the primary key index, the
/// first row of every granule, or `std::nullopt` without an estimate.
///
/// A part is sorted by the first column of the key, so its granules with a different value at the next mark tell
/// where the values change. If a fraction `p` of the granules has a change, and the lengths of the runs of equal
/// values are exponentially distributed, a granule has on average `-ln(1 - p)` values starting in it, so the part
/// has `granules * -ln(1 - p)` distinct values. This is the number of changes when the runs are long, and grows
/// without limit when every granule has a change: then the runs are shorter than granules and there is no estimate.
/// The parts mostly overlap in their values, so the sum over the parts is scaled by the ratio of the distinct values
/// of the marks of all parts to the sum of the distinct values of the marks of each part.
///
/// A part of a single granule has no next mark to compare with, so it adds nothing to the estimate, and a table
/// whose parts all have a single granule gets no estimate. Such a part can still have a distinct value in each of
/// its rows, while the estimate is taken for all rows of the table: when the rows of these parts outnumber the
/// estimate of the other parts, they could more than double it, and there is no estimate.
///
/// The final mark holds the last row of the part rather than the start of a granule: it equals the start of the last
/// granule when that one has a single row, so it is not used.
///
/// The other columns of the key are not estimated: the marks are not a random sample of their rows, as they are sorted
/// within the runs of the preceding columns, and the marks can take the same position in every run (e.g. the first
/// value of a sequence repeated for each value of the first column).
///
/// To bound the work of planning on large tables, at most `max_sampled_marks` marks are taken, each with its next
/// mark: one from every `stride` consecutive marks of a part, at a position that varies from one interval to the next
/// (see `sampledMark`). Only the index that is already in memory is used.
std::optional<UInt64> estimateDistinctValuesOfFirstKeyColumnFromPrimaryIndex(const DataPartsVector & parts);

/// The mark sampled from the `interval`-th `stride` consecutive marks. The position within the interval is a hash of
/// its number rather than a fixed one: with a fixed position, runs of a length that divides `stride` granules would
/// be sampled at the same place in every run, e.g. always inside a run, and no change would ever be seen. It is the
/// same in every planning of a query, so the estimate does not change between them.
size_t sampledMark(size_t interval, size_t stride)
{
    return interval * stride + intHash64(interval) % stride;
}

std::optional<UInt64> estimateDistinctValuesOfFirstKeyColumnFromPrimaryIndex(const DataPartsVector & parts)
{
    static constexpr size_t max_sampled_marks = 4096;

    /// The indexes are taken once, by a lookup that does not load them, and held until the end: an index evicted
    /// from the primary index cache in the meantime is neither read from disk nor freed while it is examined.
    std::vector<IMergeTreeDataPart::IndexPtr> indexes;
    indexes.reserve(parts.size());

    UInt64 total_rows = 0;
    size_t total_granules = 0;
    for (const auto & data_part : parts)
    {
        /// The index is not in memory: it is not worth reading from disk for an estimate.
        auto index = data_part->getIndexIfInMemory();
        if (!index)
            return std::nullopt;
        indexes.push_back(std::move(index));
        total_rows += data_part->rows_count;
        total_granules += data_part->index_granularity->getMarksCountWithoutFinal();
    }
    if (total_rows == 0 || total_granules == 0)
        return std::nullopt;

    const size_t stride = std::max<size_t>(1, (total_granules + max_sampled_marks - 1) / max_sampled_marks);

    struct PartIndex
    {
        IMergeTreeDataPart::IndexPtr index;
        size_t granules = 0;
    };
    std::vector<PartIndex> part_indexes;
    part_indexes.reserve(parts.size());

    /// First the changes, which tell whether there is an estimate, without hashing the values.
    Float64 sum_part_distinct_values = 0;
    /// The rows of the parts left out of the estimate, which have at most as many distinct values.
    UInt64 rows_without_estimate = 0;
    for (size_t part_index = 0; part_index < parts.size(); ++part_index)
    {
        const auto & data_part = parts[part_index];
        const size_t marks = data_part->index_granularity->getMarksCount();
        const size_t granules = data_part->index_granularity->getMarksCountWithoutFinal();
        const auto & index = indexes[part_index];
        /// The column is not kept in memory (see `primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`).
        if (index->empty() || (*index)[0]->size() != marks)
            return std::nullopt;
        if (granules == 0)
            continue;

        const auto & column = *(*index)[0];
        size_t pairs = 0;
        size_t changes = 0;
        for (size_t interval = 0; interval * stride + 1 < granules; ++interval)
        {
            /// The last interval can be shorter than `stride`: its pair is the last one of the part at most.
            const size_t i = std::min(sampledMark(interval, stride), granules - 2);
            ++pairs;
            changes += column.compareAt(i, i + 1, column, /*nan_direction_hint=*/ 1) != 0;
        }

        /// A part of a single granule has one mark, which tells nothing about the values of its rows: it is left out.
        if (pairs == 0)
        {
            rows_without_estimate += data_part->rows_count;
            continue;
        }

        if (changes == pairs)
            return std::nullopt;

        /// The value of the first mark and those starting in the granules.
        const size_t part_pairs = granules - 1;
        const Float64 changed_fraction = static_cast<Float64>(changes) / static_cast<Float64>(pairs);
        sum_part_distinct_values += 1 + static_cast<Float64>(part_pairs) * -std::log1p(-changed_fraction);
        part_indexes.push_back({index, granules});
    }

    /// Every part has a single granule, e.g. a small table: no estimate.
    if (part_indexes.empty())
        return std::nullopt;

    Float64 overlap = 1;
    if (part_indexes.size() > 1)
    {
        std::unordered_set<UInt128> all_hashes;
        UInt64 sum_part_mark_distinct_values = 0;
        for (const auto & [index, granules] : part_indexes)
        {
            const auto & column = *(*index)[0];
            std::unordered_set<UInt128> part_hashes;
            for (size_t interval = 0; interval * stride < granules; ++interval)
            {
                const size_t i = std::min(sampledMark(interval, stride), granules - 1);
                SipHash hash;
                column.updateHashWithValue(i, hash);
                const auto value_hash = hash.get128();
                part_hashes.insert(value_hash);
                all_hashes.insert(value_hash);
            }
            sum_part_mark_distinct_values += part_hashes.size();
        }
        overlap = static_cast<Float64>(all_hashes.size()) / static_cast<Float64>(sum_part_mark_distinct_values);
    }

    const UInt64 distinct_values = std::clamp<UInt64>(static_cast<UInt64>(std::llround(sum_part_distinct_values * overlap)), 1, total_rows);

    /// The parts left out could add a distinct value for each of their rows, e.g. one part of 128 rows with a single
    /// value and 128 parts of 64 rows with unique values: the estimate of 1 would describe the 8320 rows of the table.
    if (rows_without_estimate > distinct_values)
        return std::nullopt;

    return distinct_values;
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

    UnorderedMapWithMemoryTracking<String, UInt64> result;

    /// The first column of the primary key is sorted in every part, so the marks of the primary key index tell its
    /// number of distinct values. Its compressed size does not (see below). A `Nullable` column gets no estimate, as
    /// an equality between join keys does not match its NULLs, which the marks take for a value.
    if (metadata->hasPrimaryKey() && !metadata->getPrimaryKey().column_names.empty())
    {
        const String & first_key_column = metadata->getPrimaryKey().column_names.front();
        const auto * column = columns.tryGet(first_key_column);
        /// Only a column of the key itself, not an expression.
        if (std::ranges::find(column_names, first_key_column) != column_names.end() && columns.hasPhysical(first_key_column)
            && column && !removeLowCardinality(column->type)->isNullable())
            if (auto distinct_values = estimateDistinctValuesOfFirstKeyColumnFromPrimaryIndex(parts))
                result.emplace(first_key_column, *distinct_values);
    }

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
        return result;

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
        if (result.contains(column_name))
            continue;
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
            return result;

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
            return result;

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

    for (const auto & [column_name, size] : sizes)
        if (auto distinct_values = size.estimateDistinctValues())
            result.emplace(column_name, *distinct_values);
    return result;
}

}
