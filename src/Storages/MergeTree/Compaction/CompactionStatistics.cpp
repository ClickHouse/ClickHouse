#include <Interpreters/Context.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeWriterStream.h>
#include <Compression/CompressionFactory.h>
#include <Compression/Adaptive/CompressionCodecAdaptive.h>
#include <Formats/MarkInCompressedFile.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeProjectionPartsTask.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeIndexBloomFilter.h>
#include <Storages/MergeTree/MergeTreeIndexBloomFilterText.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/ColumnsSubstreams.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/SubcolumnCodecs.h>
#include <Storages/TTLDescription.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <DataTypes/TypeTree.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/Transforms/ColumnGathererTransform.h>
#include <Columns/ColumnConst.h>
#include <Common/BitHelpers.h>
#include <city.h>
#include <Common/BufferAllocationPolicy.h>
#include <Common/MemoryTracker.h>
#include <Common/StringUtils.h>
#include <Common/escapeForFileName.h>
#include <Common/typeid_cast.h>
#include <IO/PackedFilesWriter.h>
#include <IO/S3Defines.h>
#include <Core/Defines.h>
#include <Core/Settings.h>

#include <base/interpolate.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <vector>
#include <unordered_map>
#include <unordered_set>

namespace CurrentMetrics
{
    extern const Metric BackgroundMergesAndMutationsPoolTask;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsNonZeroUInt64 adaptive_write_buffer_initial_size;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsNonZeroUInt64 marks_compress_block_size;
    extern const MergeTreeSettingsBool allow_vertical_merges_from_compact_to_wide_parts;
    extern const MergeTreeSettingsBool compress_marks;
    extern const MergeTreeSettingsBool compress_primary_key;
    extern const MergeTreeSettingsBool enable_adaptive_codec_selection;
    extern const MergeTreeSettingsUInt64 enable_vertical_merge_algorithm;
    extern const MergeTreeSettingsUInt64 max_merge_delayed_streams_for_parallel_write;
    extern const MergeTreeSettingsUInt64 vertical_merge_algorithm_min_bytes_to_activate;
    extern const MergeTreeSettingsUInt64 vertical_merge_algorithm_min_columns_to_activate;
    extern const MergeTreeSettingsUInt64 vertical_merge_algorithm_min_rows_to_activate;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
    extern const MergeTreeSettingsBool force_read_through_cache_for_merges;
    extern const MergeTreeSettingsBool materialize_projections_on_merge;
    extern const MergeTreeSettingsBool materialize_skip_indexes_on_merge;
    extern const MergeTreeSettingsBool merge_text_indexes_and_projections_on_delete_only_merges;
    extern const MergeTreeSettingsString exclude_materialize_skip_indexes_on_merge;
    extern const MergeTreeSettingsString marks_compression_codec;
    extern const MergeTreeSettingsUInt64 max_bytes_to_buffer_for_packed_part;
    extern const MergeTreeSettingsUInt64 max_bytes_to_merge_at_max_space_in_pool;
    extern const MergeTreeSettingsUInt64 max_bytes_to_merge_at_min_space_in_pool;
    extern const MergeTreeSettingsUInt64 max_compress_block_size;
    extern const MergeTreeSettingsFloat max_memory_ratio_to_activate_adaptive_write_buffer;
    extern const MergeTreeSettingsUInt64 max_number_of_mutations_for_replica;
    extern const MergeTreeSettingsUInt64 merge_memory_estimate_per_source_part_column;
    extern const MergeTreeSettingsUInt64 min_columns_to_activate_adaptive_write_buffer;
    extern const MergeTreeSettingsUInt64 min_unreserved_disk_space_for_merge;
    extern const MergeTreeSettingsNonZeroUInt64 object_shared_data_buckets_for_wide_part;
    extern const MergeTreeSettingsBool use_adaptive_write_buffer_for_dynamic_subcolumns;
    extern const MergeTreeSettingsUInt64 number_of_free_entries_in_pool_to_execute_mutation;
    extern const MergeTreeSettingsUInt64 packed_skip_index_max_bytes;
    extern const MergeTreeSettingsNonZeroUInt64 primary_key_compress_block_size;
    extern const MergeTreeSettingsUInt64 number_of_free_entries_in_pool_to_lower_max_size_of_merge;
    extern const MergeTreeSettingsBool vertical_merge_optimize_ttl_delete;
    extern const MergeTreeSettingsBool write_marks_for_substreams_in_compact_parts;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace Setting
{
    extern const SettingsUInt64 max_compress_block_size;
    extern const SettingsUInt64 s3_max_single_part_upload_size;
    extern const SettingsUInt64 s3_min_upload_part_size;
    extern const SettingsUInt64 s3_max_upload_part_size;
    extern const SettingsUInt64 s3_strict_upload_part_size;
    extern const SettingsUInt64 s3_max_inflight_parts_for_one_file;
    extern const SettingsUInt64 azure_max_single_part_upload_size;
    extern const SettingsUInt64 azure_min_upload_part_size;
    extern const SettingsUInt64 azure_max_upload_part_size;
    extern const SettingsUInt64 azure_strict_upload_part_size;
    extern const SettingsUInt64 azure_max_inflight_parts_for_one_file;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsBool s3_allow_parallel_part_upload;
    extern const SettingsBool azure_allow_parallel_part_upload;
}

/// Do not start to merge parts, if free space is less than sum size of parts times specified coefficient.
/// This value is chosen to not allow big merges to eat all free space. Thus allowing small merges to proceed.
constexpr static double DISK_USAGE_COEFFICIENT_TO_SELECT = 2;

/// To do merge, reserve amount of space equals to sum size of parts times specified coefficient.
/// Must be strictly less than DISK_USAGE_COEFFICIENT_TO_SELECT,
/// because between selecting parts to merge and doing merge, amount of free space could have decreased.
constexpr static double DISK_USAGE_COEFFICIENT_TO_RESERVE = 1.1;

namespace CompactionStatistics
{

UInt64 estimateNeededDiskSpaceForMerge(
    const MergeTreeDataPartsVector & source_parts, const bool & account_for_deleted, time_t current_time)
{
    size_t bytes_size = 0;
    if (!current_time)
        current_time = std::time(nullptr);

    for (const MergeTreeData::DataPartPtr & part : source_parts)
    {
        /// Exclude the parts that a merge drops entirely.
        const auto metadata_snapshot = part->storage.getInMemoryMetadataPtr(part->storage.getContext(), false);
        const time_t drop_ttl = part->ttl_infos.getDropTTL(metadata_snapshot->hasRowsTTL());
        if (drop_ttl && drop_ttl <= current_time)
            continue;

        if (account_for_deleted)
            bytes_size += part->getExistingBytesOnDisk();
        else
            bytes_size += part->getBytesOnDisk();
    }

    return static_cast<UInt64>(static_cast<double>(bytes_size) * DISK_USAGE_COEFFICIENT_TO_RESERVE);
}

UInt64 estimateNeededDiskSpaceForMutation(const MergeTreeDataPartPtr & source_part)
{
    return static_cast<UInt64>(static_cast<double>(source_part->getBytesOnDisk()) * DISK_USAGE_COEFFICIENT_TO_RESERVE);
}

namespace
{

/// The per-stream write buffer ceiling can be unbounded (MultipartUploadMemory::UNLIMITED, for a disk that
/// allows unlimited in-flight upload parts), so pricing every stream at it must saturate instead of wrapping
/// around to a tiny number. Such a worst case is only ever the upper half of a std::min with a
/// data-volume bound, which then governs the estimate.
UInt64 saturatingStreamsTimesBuffer(UInt64 streams, UInt64 buffer_size)
{
    UInt64 result = 0;
    if (__builtin_mul_overflow(streams, buffer_size, &result))
        return std::numeric_limits<UInt64>::max();
    return result;
}

UInt64 saturatingAdd(UInt64 lhs, UInt64 rhs)
{
    UInt64 result = 0;
    if (__builtin_add_overflow(lhs, rhs, &result))
        return std::numeric_limits<UInt64>::max();
    return result;
}

/// The number of granules (marks) a merged part of `rows` rows and `uncompressed_bytes` bytes gets with the
/// granularity settings the merge runs with (`computeIndexGranularity`: `index_granularity` rows, or fewer when
/// `index_granularity_bytes` caps the granule's bytes), so the larger of the two quotients over the merged volume,
/// plus the trailing partial granule and the final mark.
UInt64 estimateOutputGranules(UInt64 rows, UInt64 uncompressed_bytes, const MergeTreeSettings & writer_settings)
{
    const UInt64 index_granularity_rows = std::max<UInt64>(1, writer_settings[MergeTreeSetting::index_granularity]);
    UInt64 granules = rows / index_granularity_rows;
    if (const UInt64 index_granularity_bytes = writer_settings[MergeTreeSetting::index_granularity_bytes]; index_granularity_bytes != 0)
        granules = std::max(granules, uncompressed_bytes / index_granularity_bytes);
    return saturatingAdd(granules, 2);
}

/// offset_in_compressed_file, offset_in_decompressed_block and, for adaptive granularity, the rows count.
constexpr UInt64 MARK_BYTES_ON_DISK = sizeof(MarkInCompressedFile) + sizeof(UInt64);

/// Calls `callback(index_description, index)` for every skip index a merge writes with `MergedBlockOutputStream`:
/// one writer per physical substream of every non-text skip index.
/// Text indexes are written by `MergeTextIndexesTask` instead and do not share this writer lifetime.
/// With `materialize_skip_indexes_on_merge = 0` the merge (`MergeTask::prepare`) and the projection
/// rebuild (`collectSkipIndicesToMaterialize`) write no skip indexes at all, so there is nothing to visit.
template <typename Callback>
void forEachMaterializedSkipIndex(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & settings,
    const ContextPtr & context,
    Callback && callback)
{
    if (!settings[MergeTreeSetting::materialize_skip_indexes_on_merge])
        return;

    std::unordered_set<String> excluded_index_names;
    const auto excluded_indexes = settings[MergeTreeSetting::exclude_materialize_skip_indexes_on_merge].toString();
    if (!excluded_indexes.empty())
        excluded_index_names = parseIdentifiersOrStringLiteralsToSet(excluded_indexes, context->getSettingsRef());

    for (const auto & index : metadata_snapshot->getSecondaryIndices())
    {
        if (index.type == "text" || excluded_index_names.contains(index.name))
            continue;

        const auto index_ptr = MergeTreeIndexFactory::instance().get(metadata_snapshot, index, settings);
        if (!index_ptr->isInert())
            callback(index, *index_ptr);
    }
}

size_t countMaterializedSkipIndexStreams(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & settings,
    const ContextPtr & context)
{
    size_t streams = 0;
    forEachMaterializedSkipIndex(metadata_snapshot, settings, context, [&](const IndexDescription &, const IMergeTreeIndex & index)
    {
        streams += index.getSubstreams().size();
    });
    return streams;
}

/// Whether the merged data of a skip index of this type depends on how the rows are grouped into granules, so the
/// source index files do not bound it. A `set` granule stores the distinct values of its rows: when every source
/// granule overflows `max_rows`, it is stored as an eight-byte marker, while the merged granules, which interleave
/// the rows of both parts, can each hold a full set. A `minmax` granule stores the extrema of its rows: the source
/// granules can have short extrema, while the merged granules get long values as their extrema. A `minmax` index
/// over fixed-size values only does not depend on the grouping: every granule has the same size. A `bloom_filter`
/// granule is sized by the number of distinct values of its rows (`MergeTreeIndexGranuleBloomFilter`): the source
/// granules can each have one distinct value, while the merged granules interleave the rows and get many.
bool isRegroupedSkipIndexDataUnbounded(const IndexDescription & index_description)
{
    if (index_description.type == "set" || index_description.type == "bloom_filter")
        return true;
    if (index_description.type == "minmax")
        return !std::ranges::all_of(index_description.data_types, [](const DataTypePtr & type)
        {
            return type->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion();
        });
    return false;
}

/// An upper bound of the data a merge writes into a `set`, `minmax` or `bloom_filter` skip index (see
/// `isRegroupedSkipIndexDataUnbounded`) of `output_granules` granules, or nullopt when it cannot be derived.
/// The values of a `set` granule are a subset of its rows, and the extrema of a `minmax` granule are two of its rows,
/// so the merged index data never exceeds the serialized values of the index expressions over all rows (twice that
/// for `minmax`), plus the row count of every `set` granule. A value of a fixed-size type has a known size. For an
/// index expression that is a plain `String` or `Nullable(String)` column, the uncompressed size of the column bounds
/// its values (a compact part does not track per-column sizes, so its whole uncompressed data is used); a sparse
/// column does not store its default values, but a granule holds at most one of them (one per side of a `minmax`
/// range), which takes at most two bytes (an empty string and its null flag). Other types are not bounded by their
/// columns: e.g. a `LowCardinality` column stores a value once in its dictionary, while every index granule
/// serializes its own copy of it.
/// A `bloom_filter` granule stores, for each of its columns, a filter of `bits_per_row` bits per distinct hash of
/// the granule (rounded up to a byte) and the varint count of the hashes. A value of a non-container type
/// contributes one hash per row, so the merged data is at most `bits_per_row / 8` bytes per row and column, plus
/// one byte per column and ten bytes per granule. An `Array` or a `Map` contributes one hash per element, which
/// the row count does not bound.
std::optional<UInt64> boundRegroupedSkipIndexData(
    const IndexDescription & index_description,
    const IMergeTreeIndex & index,
    const MergeTreeDataPartsVector & source_parts,
    UInt64 output_granules)
{
    const ASTs no_expressions;
    const ASTs & expressions = index_description.expression_list_ast ? index_description.expression_list_ast->children : no_expressions;
    if (expressions.size() != index_description.data_types.size() || expressions.size() != index_description.column_names.size())
        return std::nullopt;

    UInt64 rows = 0;
    for (const auto & part : source_parts)
        rows = saturatingAdd(rows, part->rows_count);
    const UInt64 granules = output_granules;

    if (index_description.type == "bloom_filter")
    {
        const auto * bloom_filter = typeid_cast<const MergeTreeIndexBloomFilter *>(&index);
        if (!bloom_filter)
            return std::nullopt;
        for (const auto & type : index_description.data_types)
        {
            const auto which = WhichDataType(removeLowCardinalityAndNullable(type));
            if (which.isArray() || which.isMap())
                return std::nullopt;
        }
        const UInt64 columns = index_description.data_types.size();
        const UInt64 filter_bytes = saturatingStreamsTimesBuffer(rows, bloom_filter->getBitsPerRow()) / 8;
        return saturatingAdd(
            saturatingStreamsTimesBuffer(columns, saturatingAdd(filter_bytes, granules)),
            saturatingStreamsTimesBuffer(granules, 10));
    }

    const bool is_set = index_description.type == "set";
    const UInt64 values_per_row = is_set ? 1 : 2;

    UInt64 bound = is_set ? saturatingStreamsTimesBuffer(granules, sizeof(UInt64)) : 0;
    for (size_t i = 0; i < expressions.size(); ++i)
    {
        const auto & type = index_description.data_types[i];
        if (type->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        {
            bound = saturatingAdd(bound, saturatingStreamsTimesBuffer(values_per_row, saturatingStreamsTimesBuffer(rows, type->getSizeOfValueInMemory())));
            continue;
        }

        const auto * identifier = expressions[i]->as<ASTIdentifier>();
        if (!identifier || !WhichDataType(removeNullable(type)).isString())
            return std::nullopt;

        const String & column_name = index_description.column_names[i];
        for (const auto & part : source_parts)
        {
            if (part->rows_count == 0)
                continue;
            const auto column = part->tryGetColumn(column_name);
            if (!column || !column->type->equals(*type))
                return std::nullopt;
            const UInt64 column_bytes = part->getType() == MergeTreeDataPartType::Wide
                ? part->getColumnSize(column_name).data_uncompressed
                : part->getTotalColumnsSize().data_uncompressed;
            if (column_bytes == 0)
                return std::nullopt;
            bound = saturatingAdd(bound, saturatingStreamsTimesBuffer(values_per_row, column_bytes));
        }
        bound = saturatingAdd(bound, saturatingStreamsTimesBuffer(values_per_row, saturatingStreamsTimesBuffer(granules, 2)));
    }
    return bound;
}

/// An upper bound of the data a merge writes into a skip index whose granules have a size fixed by the index
/// definition, over `output_granules` data granules, or nullopt for other index types. A `tokenbf_v1`, `ngrambf_v1`
/// or `sparse_grams` granule stores one filter of `filter_size` bytes per column, and a `minmax` granule over
/// fixed-size values stores two values per column. The bound is derived from the current definition, not from the
/// source index files: an index dropped and added again under the same name (e.g. with a pending `DROP INDEX`
/// mutation killed in between) leaves files of the previous definition in the source parts, which do not bound the
/// data of the current one.
std::optional<UInt64> boundFixedGranuleSkipIndexData(
    const IndexDescription & index_description,
    const IMergeTreeIndex & index,
    UInt64 output_granules)
{
    UInt64 granule_bytes = 0;
    if (const auto * bloom_filter_text = typeid_cast<const MergeTreeIndexBloomFilterText *>(&index))
    {
        granule_bytes = saturatingStreamsTimesBuffer(index_description.column_names.size(), bloom_filter_text->params.filter_size);
    }
    else if (index_description.type == "minmax" && !isRegroupedSkipIndexDataUnbounded(index_description))
    {
        for (const auto & type : index_description.data_types)
            granule_bytes = saturatingAdd(granule_bytes, saturatingStreamsTimesBuffer(2, type->getSizeOfValueInMemory()));
    }
    else
        return std::nullopt;

    /// An index granule spans `granularity` data granules, and the last one of the part can be shorter.
    const UInt64 granularity = std::max<UInt64>(index_description.granularity, 1);
    const UInt64 index_granules = output_granules / granularity + (output_granules % granularity != 0);
    return saturatingStreamsTimesBuffer(index_granules, granule_bytes);
}

/// With `packed_skip_index_max_bytes > 0` every substream of a non-text skip index is written through a
/// `SizeAdaptiveSpoolBuffer` for its data file and another one for its marks file (see
/// `MergeTreeDataPartWriterOnDisk::initSkipIndices`). Each of them keeps everything written into it in an
/// in-memory accumulator until the substream either crosses the threshold and spills to a standalone file
/// or is committed to `skp_idx.packed` at finalize, so it is held for the whole merge. An accumulator holds
/// at most the threshold plus the last working buffer appended to it (`compress_block_size` for the data
/// file, `MARKS_FILE_BUFFER_SIZE` for the marks file), and it grows as a `PODArray`, so its capacity stays
/// below twice that. This is the `2 * packed_skip_index_max_bytes * substreams` term of the setting's
/// documentation.
/// The accumulator never holds more than the substream's serialized (on-disk) bytes either. When every
/// source part already stores the index, the merged index is priced at the sum of the source parts' index
/// bytes (data and marks), doubled for the same capacity growth, which keeps a table with many small
/// skip indexes (`add_minmax_index_for_numeric_columns`) from reserving megabytes per index for a small
/// merge. A `set` index, a `minmax` index over a variable-size value and a `bloom_filter` index are not bounded by
/// their source files, so their data is also bounded by `boundRegroupedSkipIndexData`. The data files of the other
/// index types may have been written by a previous definition of an index with the same name, so their data is
/// bounded by `boundFixedGranuleSkipIndexData` instead, and an index type without such a bound is priced at the
/// worst case. When the merge writes more
/// granules than the source parts have (a finer granularity), the source data and marks are scaled to them.
/// An index some source part lacks is materialized by this merge with an unknown volume, and the sizes of a projection part are calculated
/// against the parent table's indexes, so both are priced at the worst case, and so is a merge that applies
/// patch parts (they carry no skip indexes, so passing them in `source_parts` disables the cap). Pass empty `source_parts` when no source part represents the
/// written index (a rebuilt projection). `output_uncompressed_bytes` is the uncompressed volume the merge writes,
/// which exceeds the source parts' columns when the merge synthesizes values (columns added by `ALTER ADD COLUMN`
/// that some source part lacks): the writer computes the adaptive granularity from the output block.
/// `estimated_output_granules` is the granule count of the written part when no source part gives it.
///
/// The same pass also estimates the serialized (encoded) data and marks of all the indexes, which a packed output
/// part keeps in its archive (`DataPartStorageOnDiskPacked::writeFile`), whatever `packed_skip_index_max_bytes` is:
/// the bound by the source files above when there is one, otherwise the bound of the current definition
/// (`boundFixedGranuleSkipIndexData`, or `boundRegroupedSkipIndexData` when source parts are known), otherwise twice
/// the uncompressed volume the merge writes (a `minmax` granule holds two of its rows) plus the marks - an estimate
/// rather than a bound, for the index types whose data no definition bounds.
struct SkipIndexWriteEstimate
{
    UInt64 packed_accumulators = 0;
    UInt64 serialized_bytes = 0;
};

SkipIndexWriteEstimate estimateSkipIndexWrites(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & settings,
    const ContextPtr & context,
    const MergeTreeDataPartsVector & source_parts,
    UInt64 output_uncompressed_bytes,
    UInt64 estimated_output_granules,
    UInt64 compress_block_size)
{
    const UInt64 spill_threshold = settings[MergeTreeSetting::packed_skip_index_max_bytes];

    const UInt64 per_substream_worst_case = saturatingAdd(
        saturatingStreamsTimesBuffer(2, saturatingAdd(spill_threshold, compress_block_size)),
        saturatingStreamsTimesBuffer(2, saturatingAdd(spill_threshold, MergeTreeWriterStream::MARKS_FILE_BUFFER_SIZE)));

    const bool source_sizes_known = !source_parts.empty()
        && std::ranges::all_of(source_parts, [](const auto & part) { return !part->isProjectionPart() && part->areChecksumsLoaded(); });

    /// The merged part is written with the granularity of the current settings, which can be finer than the one of
    /// the source parts: e.g. parts attached by `ATTACH PARTITION FROM` a table with a coarser `index_granularity`.
    /// Then the merged index has more granules (and marks) than the source parts together, and its data grows with
    /// them, so the source files are scaled by the ratio of the granule counts.
    UInt64 source_granules = 0;
    UInt64 output_granules = estimated_output_granules;
    if (source_sizes_known)
    {
        UInt64 rows = 0;
        UInt64 uncompressed_bytes = 0;
        for (const auto & part : source_parts)
        {
            source_granules = saturatingAdd(source_granules, part->getMarksCount());
            rows = saturatingAdd(rows, part->rows_count);
            uncompressed_bytes = saturatingAdd(uncompressed_bytes, part->getTotalColumnsSize().data_uncompressed);
        }
        output_granules = std::max(
            source_granules, estimateOutputGranules(rows, std::max(uncompressed_bytes, output_uncompressed_bytes), settings));
    }
    const auto scale_to_output_granules = [&](UInt64 source_bytes) -> UInt64
    {
        if (output_granules <= source_granules || source_granules == 0)
            return source_bytes;
        UInt64 quotient = source_bytes / source_granules;
        UInt64 remainder = source_bytes % source_granules;
        /// source_bytes * output_granules / source_granules, rounded up, without overflowing the product.
        return saturatingAdd(
            saturatingStreamsTimesBuffer(quotient, output_granules),
            static_cast<UInt64>((static_cast<unsigned __int128>(remainder) * output_granules + source_granules - 1) / source_granules));
    };

    /// The bound is of the uncompressed data; a codec can expand incompressible data a little (by less than 1/128
    /// for `LZ4` and `ZSTD`), and every compressed block adds its checksum and header.
    const auto encoded_index_data_bound = [&](UInt64 data_bound) -> UInt64
    {
        const UInt64 compressed_blocks = data_bound / std::max<UInt64>(compress_block_size, 1) + 1;
        return saturatingAdd(saturatingAdd(data_bound, data_bound / 128), saturatingStreamsTimesBuffer(compressed_blocks, 64));
    };

    SkipIndexWriteEstimate result;
    forEachMaterializedSkipIndex(metadata_snapshot, settings, context, [&](const IndexDescription & index_description, const IMergeTreeIndex & index)
    {
        const UInt64 worst_case = saturatingStreamsTimesBuffer(index.getSubstreams().size(), per_substream_worst_case);
        UInt64 estimate = worst_case;
        const UInt64 index_output_marks_bytes = saturatingStreamsTimesBuffer(
            index.getSubstreams().size(), saturatingStreamsTimesBuffer(output_granules, MARK_BYTES_ON_DISK));
        std::optional<UInt64> serialized_bytes;
        if (source_sizes_known)
        {
            UInt64 source_data_bytes = 0;
            UInt64 source_marks_bytes = 0;
            bool stored_in_every_part = true;
            for (const auto & part : source_parts)
            {
                const auto size = part->getSecondaryIndexSize(index_description.name);
                if (size.data_compressed == 0)
                {
                    stored_in_every_part = false;
                    break;
                }
                /// The merge re-encodes the index with the current codecs, which can expand it past the source
                /// files: e.g. `marks_compression_codec` changed from `ZSTD` to `NONE`. So bound each file by its
                /// unencoded volume as well - the uncompressed data, and one mark per granule of the part per
                /// substream for the marks (an index granule spans at least one data granule).
                const UInt64 data_bytes = std::max<UInt64>(size.data_compressed, size.data_uncompressed);
                const UInt64 unencoded_marks_bytes = saturatingStreamsTimesBuffer(
                    index.getSubstreams().size(),
                    saturatingStreamsTimesBuffer(part->getMarksCount(), part->index_granularity_info.getMarkSizeInBytes()));
                const UInt64 marks_bytes = std::max<UInt64>(size.marks, unencoded_marks_bytes);
                source_data_bytes = saturatingAdd(source_data_bytes, data_bytes);
                source_marks_bytes = saturatingAdd(source_marks_bytes, marks_bytes);
            }
            /// One mark per output granule per substream, and the source data scaled to the output granules.
            const UInt64 output_marks_bytes = saturatingStreamsTimesBuffer(
                index.getSubstreams().size(), saturatingStreamsTimesBuffer(output_granules, MARK_BYTES_ON_DISK));
            UInt64 source_index_bytes = saturatingAdd(
                scale_to_output_granules(source_data_bytes), std::max(source_marks_bytes, output_marks_bytes));
            if (stored_in_every_part && isRegroupedSkipIndexDataUnbounded(index_description))
            {
                /// The source files do not bound a regrouped `set`, `minmax` or `bloom_filter` index; add its own
                /// bound of the data.
                if (auto data_bound = boundRegroupedSkipIndexData(index_description, index, source_parts, output_granules))
                    source_index_bytes = saturatingAdd(source_index_bytes, *data_bound);
                else
                    stored_in_every_part = false;
            }
            else if (stored_in_every_part)
            {
                /// The source files of an index with the same name may have been written by a previous definition
                /// of it, so they do not bound the data. Use the bound of the current definition instead, and the
                /// worst case for an index type that has none.
                if (auto data_bound = boundFixedGranuleSkipIndexData(index_description, index, output_granules))
                    source_index_bytes = saturatingAdd(encoded_index_data_bound(*data_bound), std::max(source_marks_bytes, output_marks_bytes));
                else
                    stored_in_every_part = false;
            }
            if (stored_in_every_part)
            {
                estimate = std::min(worst_case, saturatingStreamsTimesBuffer(2, source_index_bytes));
                serialized_bytes = source_index_bytes;
            }
        }
        if (spill_threshold != 0)
            result.packed_accumulators = saturatingAdd(result.packed_accumulators, estimate);

        if (!serialized_bytes)
        {
            std::optional<UInt64> data_bound = boundFixedGranuleSkipIndexData(index_description, index, output_granules);
            if (!data_bound && source_sizes_known && isRegroupedSkipIndexDataUnbounded(index_description))
                data_bound = boundRegroupedSkipIndexData(index_description, index, source_parts, output_granules);
            if (data_bound)
                serialized_bytes = saturatingAdd(encoded_index_data_bound(*data_bound), index_output_marks_bytes);
            else
                serialized_bytes = saturatingAdd(saturatingStreamsTimesBuffer(2, output_uncompressed_bytes), index_output_marks_bytes);
        }
        result.serialized_bytes = saturatingAdd(result.serialized_bytes, *serialized_bytes);
    });
    return result;
}

/// Number of on-disk column streams for a set of columns: one per non-ephemeral serialization
/// substream. This mirrors how MergeTreeReaderWide / MergeTreeDataPartWriterWide open exactly one
/// IO buffer per substream (a plain column is one stream; Array/Nullable/Map/... add more).
/// Note: the default serialization does not know the dynamic substreams of JSON / Dynamic columns, so
/// this undercounts such columns; prefer countPartStreams below when an actual part is available.
size_t countColumnStreams(const NamesAndTypesList & columns)
{
    size_t streams = 0;
    for (const auto & column : columns)
    {
        auto serialization = column.type->getDefaultSerialization();
        serialization->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
        {
            if (!ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
                ++streams;
        }, column.type);
    }
    return streams;
}

/// The resolved codecs of the writer streams of `columns`, keyed like the compressors of a compact part writer
/// (their number is the number of compressors it keeps alive). `MergeTreeDataPartWriterCompact` shares one
/// `CompressedWriteBuffer` between all streams whose resolved codec has the same hash (`streams_by_codec`), and
/// creates every such compressor at the default `DBMS_DEFAULT_BUFFER_SIZE`, not at `max_compress_block_size`.
/// This mirrors its keying (`MergeTreeDataPartWriterCompact::addStreams`): the codec of every stream is resolved
/// the same way `MergeTreeDataPartWriterOnDisk::getSubstreamCodec` does - the codec declared for the stream (the codec
/// of the subcolumn it belongs to, see `getSubstreamCodecDescription`, otherwise the column's codec, otherwise the part's
/// default one) for a data substream, its generic codecs only for a structural substream, wrapped in
/// `CompressionCodecAdaptive` for a default-codec column under adaptive codec selection - and keyed by its hash,
/// salted with the stream name for a codec that needs the vector dimension up front, so such a codec is never
/// shared. Streams with the same file name (the shared offsets of `Nested`) are counted once. The dynamic
/// substreams of a JSON / Dynamic column can bring types the default serialization does not know; their
/// compressors are the residual left to the reactive `background_memory_tracker`.
std::unordered_map<UInt64, CompressionCodecPtr> collectWriterStreamCodecs(
    const NamesAndTypesList & columns,
    const StorageInMemoryMetadata & metadata,
    const MergeTreeData::PartCompressionCodec & part_codec,
    const MergeTreeSettings & settings)
{
    /// Like `MergeTreeWriterSettings::apply_adaptive_codec`: an explicit `RECOMPRESS` codec is never made adaptive.
    const bool adaptive_codec = settings[MergeTreeSetting::enable_adaptive_codec_selection] && !part_codec.is_explicit_recompression;
    const CompressionCodecPtr & default_codec = part_codec.codec;
    const ISerialization::StreamFileNameSettings stream_file_name_settings(settings);
    const ASTPtr default_codec_desc = default_codec->getFullCodecDescription();
    const auto & columns_description = metadata.getColumns();

    std::unordered_set<String> stream_names;
    std::unordered_map<UInt64, CompressionCodecPtr> codecs;
    for (const auto & column : columns)
    {
        const String name_in_storage = column.getNameInStorage();
        const ColumnDescription * column_desc = columns_description.tryGet(name_in_storage);
        if (!column_desc)
            column_desc = metadata.virtuals.tryGetDescription(name_in_storage, VirtualsKind::All, VirtualsMaterializationPlace::Reader);

        column.type->getDefaultSerialization()->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
        {
            if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
                return;
            String stream_name = ISerialization::getFileNameForStream(column, substream_path, stream_file_name_settings);
            if (!stream_names.insert(stream_name).second)
                return;

            /// The declaration of this stream, resolved like `getSubstreamCodec`: a codec declared for a subcolumn
            /// (`ColumnDescription::subcolumn_codecs`) overrides the column's one for the streams of that subcolumn.
            const ASTPtr declared_codec_desc = column_desc ? getSubstreamCodecDescription(substream_path, *column_desc) : nullptr;
            const bool column_uses_default_codec = CompressionCodecFactory::isDefaultCodec(declared_codec_desc);
            const ASTPtr & effective_codec_desc = declared_codec_desc ? declared_codec_desc : default_codec_desc;

            const auto & substream_type = substream_path.back().data.type;
            const bool is_data_substream = ISerialization::isSpecialCompressionAllowed(substream_path);
            CompressionCodecPtr codec = CompressionCodecFactory::instance().get(
                effective_codec_desc, is_data_substream ? substream_type.get() : nullptr, default_codec, /*only_generic=*/!is_data_substream);
            if (adaptive_codec && column_uses_default_codec && !codec->isEncryption())
                /// A compact part writer selects on every block (`MergeTreeWriterSettings::adaptive_codec_selection_period`
                /// is 1 for compact parts); the period does not take part in the codec hash anyway.
                codec = std::make_shared<CompressionCodecAdaptive>(substream_type, codec, /*selection_period_=*/1);

            UInt64 codec_id = codec->getHash();
            if (codec->needsVectorDimensionUpfront())
            {
                SipHash codec_hash;
                codec_hash.update(codec_id);
                codec_hash.update(stream_name.data(), stream_name.size());
                codec_id = codec_hash.get64();
            }
            codecs.emplace(codec_id, std::move(codec));
        }, column.type);
    }
    return codecs;
}

size_t countCompactWriterCompressors(
    const NamesAndTypesList & columns,
    const StorageInMemoryMetadata & metadata,
    const MergeTreeData::PartCompressionCodec & part_codec,
    const MergeTreeSettings & settings)
{
    return std::max<size_t>(collectWriterStreamCodecs(columns, metadata, part_codec, settings).size(), 1);
}

/// A count of writer streams together with the share of them the writer opens WITHOUT an adaptive write
/// buffer. MergeTreeDataPartWriterWide::addStreams decides adaptivity PER STREAM: a stream is adaptive when
/// the number of distinct streams the writer opens in the part (streams_to_open_in_part - the deduplicated
/// stream names of the writer's own columns list, NOT the number of columns, see initStreamsToOpenCount)
/// reaches min_columns_to_activate_adaptive_write_buffer (a per-writer, not per-table, condition - the
/// caller applies it to `total`, see estimateNeededMemoryForMerge) or when
/// use_adaptive_write_buffer_for_dynamic_subcolumns is on and the substream is dynamic
/// (ISerialization::isDynamicSubcolumn). An adaptive stream's compressor block and file buffer start at
/// adaptive_write_buffer_initial_size and only grow with the data written through them, while a non-adaptive
/// stream allocates both at the full max_compress_block_size up front, so pricing the two classes together
/// at the full size over-reserves a JSON / Dynamic merge - whose streams are almost all dynamic - by orders
/// of magnitude, the same starvation pattern the data-volume bounds exist to avoid.
struct WriterStreamCounts
{
    size_t total = 0;
    size_t non_adaptive = 0;
    /// The number of streams the writer is proven to open, when `total` is only an upper bound (a union of
    /// the source parts' streams). Unset when `total` is exact.
    std::optional<size_t> proven_total;
};

/// Streams of a column's default-serialization skeleton the writer does NOT treat as dynamic subcolumns:
/// ISerialization::isDynamicSubcolumn holds for every substream inside a Dynamic / Object subtree (any of
/// DynamicStructure / DynamicData / ObjectStructure / ObjectData on the path), so for a top-level JSON or
/// Dynamic column this is zero - even its structure and shared-data streams live inside that subtree - while
/// a composite keeps its non-dynamic skeleton (Array(JSON) offsets, the scalar elements of
/// Tuple(UInt64, JSON)) at the full write buffer.
size_t countNonAdaptiveColumnStreams(const NameAndTypePair & column)
{
    size_t streams = 0;
    auto serialization = column.type->getDefaultSerialization();
    serialization->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
    {
        if (!ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size())
            && !ISerialization::isDynamicSubcolumn(substream_path, substream_path.size()))
            ++streams;
    }, column.type);
    return streams;
}

/// The non-adaptive share of a column's counted streams, for a count produced by any of the per-column
/// arms below (a recorded-substream union, a recovered legacy layout, a capacity bound). A column without
/// dynamic structure cannot have dynamic substreams, so all of its streams are non-adaptive. For a column
/// WITH dynamic structure, everything counted beyond its static non-adaptive skeleton is a dynamic
/// substream (a dynamic path, a variant, shared data) that the writer opens adaptively - but a source part
/// may record a non-dynamic skeleton stream in its SPARSE form, which adds one extra recorded stream name
/// (the sparse offsets) next to the full one, and such a stream is NOT a dynamic subcolumn. Allow up to
/// twice the skeleton's non-adaptive count before classifying the remainder as adaptive: classifying a
/// sparse offsets stream as adaptive would under-price its eagerly allocated full-size buffers (the
/// admission-gate bug this estimate exists to close), while the doubled allowance can only over-price up to
/// one extra full-size buffer pair per non-dynamic substream - the safe direction, and exactly zero for the
/// common pure JSON / Dynamic column.
size_t nonAdaptiveStreamsShare(const NameAndTypePair & column, size_t column_streams)
{
    if (!column.type->hasDynamicStructure())
        return column_streams;
    return std::min(column_streams, 2 * countNonAdaptiveColumnStreams(column));
}

/// Number of on-disk column streams that a wide part actually reads/writes through. Prefer the exact
/// per-column substream layout recorded in columns_substreams.txt - the reliable source of truth for
/// types with a dynamic structure such as JSON and Dynamic, whose real substreams cannot be recovered
/// from the default serialization (this is exactly why MergeTreeDataPartWide::doCheckConsistency trusts
/// columns_substreams.txt over enumerateStreams). For an old wide part written before that file existed,
/// count the actual .bin files on disk, which is exact for dynamic columns too; only fall back to the
/// default serialization when neither source is available.
std::unordered_set<std::string> collectStaticStreamFileNames(const NamesAndTypesList & columns, const ISerialization::StreamFileNameSettings & settings);

/// The columns, recorded substreams and column data files of one part, indexed by the column name. The
/// estimate probes the same parts once per column in several places (the gathering columns of a vertical
/// merge, the substreams of a compact output part, the columns of a rebuilt projection), and a scan of the
/// part's column list, its `columns_substreams.txt` and its checksums on each probe would make the estimate
/// quadratic in the number of columns. The estimate runs while merges are selected, under
/// `currently_processing_in_background_mutex`, so each part is indexed once per estimate instead.
struct PartColumnsIndex
{
    using DataFile = std::pair<std::string_view, const MergeTreeDataPartChecksum *>;

    const IMergeTreeDataPart * part = nullptr;
    std::unordered_map<std::string_view, const NameAndTypePair *> columns;
    std::unordered_map<String, const std::vector<String> *> recorded_substreams;
    /// Wide parts only: the column data files (.bin) the part physically stores, one per non-ephemeral
    /// substream, with their checksums. This is the ground truth for the stream layout of an old part that
    /// predates columns_substreams.txt and, unlike the default serialization, it accounts for the dynamic
    /// substreams of JSON / Dynamic columns (which are written as separate files on disk but cannot be
    /// enumerated from the default serialization). The .bin extension is stripped, so the names compare equal
    /// to the stream names ISerialization::getFileNameForStream produces (collectStaticStreamFileNames) and
    /// that columns_substreams.txt records.
    std::unordered_map<String, const MergeTreeDataPartChecksum *> data_files;
    /// The data files of each column. Every stream is named escapeForFileName(column), optionally followed by
    /// a substream suffix starting with '.' or '%2E' (the ColumnsSubstreams substream-name invariant, see
    /// ColumnsSubstreams::findInvalidSubstreamName). Used to keep only the streams of columns the merged part
    /// still writes and to drop an old part's on-disk files for a column removed by a metadata-only ALTER DROP
    /// COLUMN. The offsets a Nested object's columns share (share_nested_offsets) are named after the Nested
    /// object, not after any of its columns, so they do not belong to any column here; callers that count a
    /// part's streams match them by their static name (collectStaticStreamFileNames) instead.
    std::unordered_map<std::string_view, std::vector<DataFile>> column_data_files;
    bool has_dynamic_structure_column = false;
    /// The static stream file names of all columns of the part (collectStaticStreamFileNames) for each
    /// combination of the file name settings, computed on first use.
    std::map<std::pair<bool, bool>, std::unordered_set<std::string>> static_files;

    [[nodiscard]] const NameAndTypePair * tryGetColumn(const String & name) const
    {
        const auto it = columns.find(name);
        return it == columns.end() ? nullptr : it->second;
    }

    [[nodiscard]] const std::vector<String> * tryGetRecordedSubstreams(const String & name) const
    {
        const auto it = recorded_substreams.find(name);
        return it == recorded_substreams.end() ? nullptr : it->second;
    }

    [[nodiscard]] const std::vector<DataFile> & getColumnDataFiles(const String & name) const
    {
        static const std::vector<DataFile> no_files;
        const auto it = column_data_files.find(name);
        return it == column_data_files.end() ? no_files : it->second;
    }

    const std::unordered_set<std::string> & getStaticFiles(const ISerialization::StreamFileNameSettings & settings)
    {
        auto [it, inserted] = static_files.try_emplace({settings.escape_variant_substreams, settings.share_nested_offsets});
        if (inserted)
            it->second = collectStaticStreamFileNames(part->getColumns(), settings);
        return it->second;
    }
};

/// Whether a stream file name has the form `replaceFileNameToHashIfNeeded` gives a hashed name: the 32 hex
/// digits of `sipHash128String`.
bool isHashedStreamFileName(std::string_view name)
{
    return name.size() == 32 && std::ranges::all_of(name, [](char c) { return isHexDigit(c); });
}

class PartsColumnsIndex
{
public:
    PartColumnsIndex & get(const IMergeTreeDataPart & part)
    {
        auto [it, inserted] = parts.try_emplace(&part);
        PartColumnsIndex & index = it->second;
        if (!inserted)
            return index;

        index.part = &part;
        std::unordered_map<std::string, std::string_view> column_by_escaped_name;
        for (const auto & column : part.getColumns())
        {
            index.columns.emplace(column.name, &column);
            index.has_dynamic_structure_column |= column.type->hasDynamicStructure();
            column_by_escaped_name.emplace(escapeForFileName(column.name), column.name);
        }

        const auto & columns_substreams = part.getColumnsSubstreams();
        const auto recorded_columns = columns_substreams.getColumnNames();
        for (size_t i = 0; i < recorded_columns.size(); ++i)
            index.recorded_substreams.emplace(recorded_columns[i], &columns_substreams.getColumnSubstreams(i));

        if (part.getType() != MergeTreeDataPartType::Wide)
            return index;

        /// A stream name longer than max_file_name_length (or any name on a case-insensitive disk) is stored under
        /// its hash (replaceFileNameToHashIfNeeded), which keeps no column prefix. Map the hashes of the static
        /// stream names back to the names, so those files are attributed like any other.
        /// Hold the settings snapshot: `getSettings` returns a temporary `shared_ptr`, and a concurrent
        /// `ALTER TABLE ... MODIFY SETTING` may release the last other reference to it while the loops below run.
        const auto storage_settings_ptr = part.storage.getSettings();
        const auto & storage_settings = *storage_settings_ptr;
        std::unordered_map<String, String> static_name_by_hash;
        for (const auto & name : collectStaticStreamFileNames(part.getColumns(), ISerialization::StreamFileNameSettings(storage_settings)))
            if (String file_name = replaceFileNameToHashIfNeeded(name, storage_settings, &part.getDataPartStorage()); file_name != name)
                static_name_by_hash.emplace(std::move(file_name), name);

        const std::string_view extension(IMergeTreeDataPart::DATA_FILE_EXTENSION);
        for (const auto & [file_name, checksum] : part.checksums.files)
        {
            if (!file_name.ends_with(extension))
                continue;
            String stream_name = file_name.substr(0, file_name.size() - extension.size());
            if (const auto hashed = static_name_by_hash.find(stream_name); hashed != static_name_by_hash.end())
                stream_name = hashed->second;
            index.data_files.emplace(std::move(stream_name), &checksum);
        }

        /// A stream belongs to every column whose escaped name is the whole stream name or its prefix followed
        /// by '.' or '%2E' (see column_data_files), so look the column up by each such prefix.
        for (const auto & [stream_name, checksum] : index.data_files)
        {
            const std::string_view stream(stream_name);
            bool has_owner = false;
            const auto add_to_owner = [&](std::string_view prefix)
            {
                if (const auto owner = column_by_escaped_name.find(std::string(prefix)); owner != column_by_escaped_name.end())
                {
                    index.column_data_files[owner->second].emplace_back(stream, checksum);
                    has_owner = true;
                }
            };
            add_to_owner(stream);
            for (size_t pos = 1; pos < stream.size(); ++pos)
                if (stream[pos] == '.' || stream.substr(pos).starts_with("%2E"))
                    add_to_owner(stream.substr(0, pos));

            /// A hashed name that is not a static stream is a dynamic substream (a long JSON path) whose column
            /// cannot be recovered. Attribute it to every dynamic-structure column of the part: that can only
            /// over-count, while dropping it would price the legacy part below its real streams and bytes.
            if (!has_owner && isHashedStreamFileName(stream))
                for (const auto & column : part.getColumns())
                    if (column.type->hasDynamicStructure())
                        index.column_data_files[column.name].emplace_back(stream, checksum);
        }
        return index;
    }

private:
    std::unordered_map<const IMergeTreeDataPart *, PartColumnsIndex> parts;
};

/// The distinct stream names recorded in columns_substreams.txt for the given columns of a part.
/// ColumnsSubstreams is a per-column list, not a part-wide deduplicated set: with share_nested_offsets
/// every column of one Nested object records the shared offsets stream (n.size0) under its own name, while
/// the wide-part writer opens that stream once for the whole part (MergeTreeDataPartWriterWide::addStreams
/// skips a stream name it already created), so the names must be deduplicated across columns before they
/// are counted, or every Nested layout is priced one extra full write buffer per sibling column.
std::unordered_set<std::string_view> collectRecordedStreamNames(const PartColumnsIndex & part_index, const NamesAndTypesList & columns)
{
    std::unordered_set<std::string_view> names;
    for (const auto & column : columns)
        if (const auto * substreams = part_index.tryGetRecordedSubstreams(column.name))
            for (const auto & substream : *substreams)
                names.insert(substream);
    return names;
}

/// Number of distinct on-disk stream files the default serialization of the given columns writes. Unlike
/// countColumnStreams this counts stream NAMES, so an offsets stream shared by the columns of one Nested
/// object (share_nested_offsets) is counted once, as the wide-part writer opens it.
size_t countDistinctColumnStreams(const NamesAndTypesList & columns, const ISerialization::StreamFileNameSettings & stream_file_name_settings)
{
    return collectStaticStreamFileNames(columns, stream_file_name_settings).size();
}

size_t countPartStreams(const IMergeTreeDataPart & part, const MergeTreeSettings & settings, PartsColumnsIndex & parts_index)
{
    const auto & columns_substreams = part.getColumnsSubstreams();
    if (!columns_substreams.empty())
        return collectRecordedStreamNames(parts_index.get(part), part.getColumns()).size();
    if (part.getType() == MergeTreeDataPartType::Wide)
        if (const size_t data_files = parts_index.get(part).data_files.size(); data_files != 0)
            return data_files;
    return countDistinctColumnStreams(part.getColumns(), ISerialization::StreamFileNameSettings(settings));
}

/// Like countPartStreams, but restricted to the columns the merged part will actually write (those present in
/// output_columns). IMergeTreeDataPart::loadColumns keeps a source part's original columns.txt, so an old part
/// can still carry - in columns_substreams.txt, or as .bin files on disk - a JSON / Dynamic column that a
/// metadata-only ALTER DROP COLUMN removed from the current metadata. The merge writes only the current
/// metadata's columns, so such a dead column must not raise the output-stream floor and reserve memory for a
/// column that is never written.
size_t countPartStreamsForColumns(
    const IMergeTreeDataPart & part, const NamesAndTypesList & output_columns, const MergeTreeSettings & settings,
    PartsColumnsIndex & parts_index)
{
    const auto & part_index = parts_index.get(part);
    NamesAndTypesList written_columns;
    std::unordered_set<std::string_view> written_names;
    for (const auto & output_column : output_columns)
        if (const auto * column = part_index.tryGetColumn(output_column.name); column && written_names.insert(column->name).second)
            written_columns.push_back(*column);

    if (!part.getColumnsSubstreams().empty())
        return collectRecordedStreamNames(part_index, written_columns).size();

    if (part.getType() == MergeTreeDataPartType::Wide)
    {
        /// The offsets shared by the columns of a Nested object (share_nested_offsets, e.g. n.size0) are named
        /// after the Nested object rather than any of its columns, so they are matched by their static name.
        const auto static_files = collectStaticStreamFileNames(written_columns, ISerialization::StreamFileNameSettings(settings));
        std::unordered_set<std::string_view> data_files;
        for (const auto & file_name : static_files)
            if (part_index.data_files.contains(file_name))
                data_files.insert(file_name);
        for (const auto & column : written_columns)
            for (const auto & [file_name, _] : part_index.getColumnDataFiles(column.name))
                data_files.insert(file_name);
        if (!data_files.empty())
            return data_files.size();
    }

    return countDistinctColumnStreams(written_columns, ISerialization::StreamFileNameSettings(settings));
}

/// On-disk bytes (compressed and uncompressed) of the data a merge actually reads from a source part:
/// the sizes of the part's columns that appear in read_columns. This is deliberately not the whole part:
/// a metadata-only ALTER DROP COLUMN leaves a dead column's files on disk (and in columns.txt) that the
/// merge never opens, and a parent part's bytes_on_disk / bytes_uncompressed_on_disk include its
/// projection parts, whose IO is priced separately (see projection_memory in
/// estimateNeededMemoryForMerge) - charging either would over-reserve on a table with dropped wide
/// JSON / Dynamic columns or large projections and needlessly serialize background merges. A compact
/// part does not track per-column sizes, and its single shared stream reads the whole data file anyway
/// (dead columns are interleaved with live ones), so its total columns size - the data file itself,
/// which likewise excludes projections - is the cap there.
/// The per-column sizes of a wide part (MergeTreeDataPartWide::calculateEachColumnSizes) attribute a stream
/// that several columns share - the offsets of a Nested object with share_nested_offsets, e.g. n.size0 - to
/// the first of those columns only. After ALTER DROP COLUMN of that first sibling, an old part still charges
/// the shared offsets to the dropped column, and the surviving siblings report none of them, although the
/// merge reads them. So the sizes of the distinct data files the read columns open (their own files plus the
/// shared ones, matched by their static names as in countPartStreamsForColumns) also bound the read volume
/// from below.
ColumnSize partReadBytes(const IMergeTreeDataPart & part, const NamesAndTypesList & read_columns, PartsColumnsIndex & parts_index)
{
    if (part.getType() != MergeTreeDataPartType::Wide)
        return part.getTotalColumnsSize();

    /// A legacy wide part predating columns_substreams.txt sizes a JSON / Dynamic column by its default
    /// serialization (MergeTreeDataPartWide::getColumnSizeImpl), which cannot enumerate the dynamic substreams,
    /// so the files of its JSON paths are missing from the column size. Recover them from the column's actual
    /// .bin files on disk, so the same data is priced the same whether the part records its substreams or not.
    const bool recover_dynamic_sizes = part.getColumnsSubstreams().empty();
    const auto & part_index = parts_index.get(part);
    ColumnSize read_size;
    std::unordered_set<std::string_view> read_names;
    NamesAndTypesList read_part_columns;
    std::unordered_set<std::string_view> read_files;
    ColumnSize read_files_size;
    const auto add_read_file = [&](std::string_view file_name, const MergeTreeDataPartChecksum & checksum)
    {
        if (read_files.insert(file_name).second)
        {
            read_files_size.data_compressed += checksum.file_size;
            read_files_size.data_uncompressed += checksum.uncompressed_size;
        }
    };
    for (const auto & read_column : read_columns)
    {
        const auto * column = part_index.tryGetColumn(read_column.name);
        if (!column || !read_names.insert(column->name).second)
            continue;
        read_part_columns.push_back(*column);
        for (const auto & [file_name, checksum] : part_index.getColumnDataFiles(column->name))
            add_read_file(file_name, *checksum);
        ColumnSize column_size = part.getColumnSize(column->name);
        if (recover_dynamic_sizes && column->type->hasDynamicStructure())
        {
            size_t data_compressed = 0;
            size_t data_uncompressed = 0;
            for (const auto & [_, checksum] : part_index.getColumnDataFiles(column->name))
            {
                data_compressed += checksum->file_size;
                data_uncompressed += checksum->uncompressed_size;
            }
            column_size.data_compressed = std::max(column_size.data_compressed, data_compressed);
            column_size.data_uncompressed = std::max(column_size.data_uncompressed, data_uncompressed);
        }
        read_size.add(column_size);
    }

    /// Hold the settings snapshot: `getSettings` returns a temporary `shared_ptr`.
    const auto storage_settings_ptr = part.storage.getSettings();
    for (const auto & file_name : collectStaticStreamFileNames(read_part_columns, ISerialization::StreamFileNameSettings(*storage_settings_ptr)))
        if (const auto it = part_index.data_files.find(file_name); it != part_index.data_files.end())
            add_read_file(it->first, *it->second);
    read_size.data_compressed = std::max(read_size.data_compressed, read_files_size.data_compressed);
    read_size.data_uncompressed = std::max(read_size.data_uncompressed, read_files_size.data_uncompressed);
    return read_size;
}

/// The .bin file names the default serialization can enumerate for a set of columns - the static skeleton
/// already fully accounted for by countColumnStreams / the per-column union in countOutputStreams below.
/// Named exactly the way MergeTreeDataPartWriterWide names them (ISerialization::getFileNameForStream), so
/// they can be subtracted, name for name, from a legacy part's actual on-disk file set to recover exactly
/// the invisible dynamic substreams (see countOutputStreams).
std::unordered_set<std::string> collectStaticStreamFileNames(const NamesAndTypesList & columns, const ISerialization::StreamFileNameSettings & settings)
{
    std::unordered_set<std::string> names;
    for (const auto & column : columns)
    {
        auto serialization = column.type->getDefaultSerialization();
        serialization->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
        {
            if (!ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
                names.insert(ISerialization::getFileNameForStream(column, substream_path, settings));
        }, column.type);
    }
    return names;
}

/// Union, by name, of a single column's recorded substream names across the source parts that physically
/// store it (for JSON / Dynamic the merged dynamic structure is chosen from all source columns -
/// ColumnObject::chooseDynamicStructureForMerge / ColumnDynamic::chooseDynamicStructureForMerge - so paths
/// that appear in only some parts all end up in the result; a plain max over the parts would undercount that
/// case). Returns nullopt when no part records the column's substreams (parts written before
/// columns_substreams.txt existed, or a column absent from every given part) so the caller can decide the
/// fallback. The union is an upper bound on the real count - the merge may collapse some dynamic substreams
/// via max_dynamic_paths / max_dynamic_types - which is the safe direction for a reservation.
bool tryCollectColumnSubstreamsFromParts(
    const String & column_name, const MergeTreeDataPartsVector & source_parts, std::unordered_set<std::string_view> & union_substreams,
    PartsColumnsIndex & parts_index)
{
    bool recorded = false;
    for (const auto & part : source_parts)
    {
        if (const auto * substreams = parts_index.get(*part).tryGetRecordedSubstreams(column_name))
        {
            recorded = true;
            for (const auto & substream : *substreams)
                union_substreams.insert(substream);
        }
    }
    return recorded;
}

/// Upper bound on the on-disk streams one shared-data bucket of a JSON column serializes. The ADVANCED
/// shared-data serialization writes, per bucket, a structure (prefix) stream, the data / paths-marks /
/// substreams / substreams-marks / paths-substreams-metadata streams, and a structure-suffix stream (see
/// SerializationObjectSharedData::enumerateStreams); MAP / MAP_WITH_BUCKETS emit fewer. Kept as a small
/// worst-case constant so a rebuilt JSON projection is never priced below its real shared-data footprint.
constexpr size_t MAX_OBJECT_SHARED_DATA_STREAMS_PER_BUCKET = 7;

/// The ADVANCED shared-data serialization also writes three global copy streams once per JSON column, after
/// the per-bucket loop: ObjectSharedDataCopySizes, ObjectSharedDataCopyPathsIndexes, ObjectSharedDataCopyValues
/// (SerializationObjectSharedData::enumerateStreams). A rebuilt projection temp part inherits the parent
/// part's non-zero level (MergeTreeDataWriter::writeTempProjectionPart), so its shared data always takes this
/// ADVANCED path and these streams are present whatever max_dynamic_paths is.
constexpr size_t OBJECT_SHARED_DATA_GLOBAL_COPY_STREAMS = 3;

/// Data-independent streams a Dynamic column writes around its variants, whatever the data: the
/// DynamicStructure stream, and the variant discriminators prefix + discriminators streams
/// (SerializationDynamic::enumerateStreams -> SerializationVariant::enumerateStreams). The prefix stream only
/// exists with specialized prefix/suffix substreams, so this over-counts by one when it does not - a safe
/// direction for an upper bound.
constexpr size_t DYNAMIC_BASE_STREAMS = 3;

/// The streams a Dynamic node's default serialization already enumerates without a column present: exactly the
/// DynamicStructure stream (SerializationDynamic::enumerateStreams emits it unconditionally, then stops - it
/// has no column and so no variants to walk). countColumnStreams therefore already charges this one stream for
/// every Dynamic node reachable through the static type skeleton - a top-level Dynamic column, or one nested in
/// a Tuple / Array / Map / a JSON typed path - and every caller of countDynamicCapacityStreams adds
/// countColumnStreams({column}) on top of it. Subtracting it from a real Dynamic node's capacity keeps the
/// DynamicStructure stream from being reserved twice (on object storage a doubly counted stream is another full
/// multipart ceiling per column). This is not subtracted from a JSON node's hypothetical dynamic paths below:
/// the default serialization cannot enumerate those without a real column, so it never counts them.
constexpr size_t DYNAMIC_STREAMS_VISIBLE_TO_DEFAULT_SERIALIZATION = 1;

/// Worst-case number of on-disk streams a single materialized variant of a Dynamic value writes. A variant's
/// concrete type is runtime data, invisible in the declared Dynamic / JSON type, so it cannot be enumerated
/// statically: a scalar variant is one data stream, and the nested wrappers a value commonly carries -
/// Nullable, Array, Map, a small Tuple - add a null-map / offsets / element stream each. An arbitrarily wide
/// composite variant (for example CAST(tuple(<many columns>) AS Dynamic), or a wide tuple stored in a
/// Dynamic column) can write more than this and has no bound derivable from the declared type. This constant
/// backs the type-capacity fallback used wherever a column's real streams are not visible at selection time:
/// a rebuilt-projection column that is not a bare identifier of same-type base columns (priced at
/// max(capacity, the streams visible under its name in the source parts), see countRebuiltProjectionStreams),
/// a type-widened output column (priced at max(capacity, the streams visible in the source parts), see
/// countOutputStreams), and a dynamic-structure column of a compact source part that records no substreams
/// (a single data.bin, nothing per-column to recover from disk). On those paths a wide composite variant can therefore still be
/// under-estimated; that residual is irreducible without reading the parts' data, and it is covered by the
/// reservation being a soft throttle: MergeMemoryReservation::tryReserve always admits a single merge, so an
/// under-estimate only weakens the throttling of CONCURRENT merges - the oversubscription master allows for
/// every merge today - and never skips or fails a merge.
constexpr size_t STREAMS_PER_DYNAMIC_VARIANT = 4;

/// Worst-case number of on-disk streams the dynamic structure of a type materializes when a column of it is
/// written, bounded by the type's own write-time capacity limits - the caps ColumnDynamic / ColumnObject
/// enforce whatever the data looks like (concrete types beyond max_dynamic_types go to the shared variant,
/// paths beyond max_dynamic_paths go to the shared data). A Dynamic of max_dynamic_types can materialize that
/// many typed variants plus one shared variant; each of them is a value serialized by its own type's
/// serialization (SerializationVariant enumerates one stream group per variant), which can itself span more
/// than one stream, so a variant is priced at STREAMS_PER_DYNAMIC_VARIANT rather than a single stream. A JSON
/// column stores each of its up to max_dynamic_paths dynamic paths as a full Dynamic value of the JSON's own
/// max_dynamic_types (SerializationObject routes every dynamic path through SerializationDynamic), so a path
/// costs a whole Dynamic capacity, not a couple of streams. A JSON column also ALWAYS writes its shared-data
/// streams, whatever its data or max_dynamic_paths is (with max_dynamic_paths = 0 every path goes to the
/// shared data), and the default serialization cannot enumerate them without a real column, so they are added
/// here: up to object_shared_data_buckets_for_wide_part buckets (the wide-part count is never below the
/// compact-part one), each up to MAX_OBJECT_SHARED_DATA_STREAMS_PER_BUCKET streams, plus the
/// OBJECT_SHARED_DATA_GLOBAL_COPY_STREAMS the ADVANCED serialization writes once per column. Composite types
/// are walked recursively (forEachChild is a full descent), so Tuple(UInt64, JSON) or Array(Dynamic) are
/// priced by their nested semi-structured components. Zero for types without dynamic structure. Every caller
/// adds countColumnStreams({column}) on top of this, so a real Dynamic node's capacity here excludes the
/// DynamicStructure stream that the default serialization already enumerates (see
/// DYNAMIC_STREAMS_VISIBLE_TO_DEFAULT_SERIALIZATION), to avoid reserving that stream twice.
size_t countDynamicCapacityStreams(const IDataType & type, const MergeTreeSettings & settings)
{
    const UInt64 shared_data_buckets = settings[MergeTreeSetting::object_shared_data_buckets_for_wide_part];

    /// Worst-case streams a Dynamic value of at most max_dynamic_types variants writes.
    const auto dynamic_capacity = [](size_t max_dynamic_types) -> size_t
    {
        /// The base streams plus one worst-case variant footprint for each typed variant and the shared variant.
        return DYNAMIC_BASE_STREAMS + (max_dynamic_types + 1) * STREAMS_PER_DYNAMIC_VARIANT;
    };

    const auto node_capacity = [&](const IDataType & node) -> size_t
    {
        if (const auto * dynamic = typeid_cast<const DataTypeDynamic *>(&node))
            /// A real Dynamic node's DynamicStructure stream is already counted by the countColumnStreams the
            /// callers add on top, so exclude it here to avoid reserving it twice.
            return dynamic_capacity(dynamic->getMaxDynamicTypes()) - DYNAMIC_STREAMS_VISIBLE_TO_DEFAULT_SERIALIZATION;
        if (const auto * object = typeid_cast<const DataTypeObject *>(&node))
        {
            const size_t shared_data_streams
                = shared_data_buckets * MAX_OBJECT_SHARED_DATA_STREAMS_PER_BUCKET + OBJECT_SHARED_DATA_GLOBAL_COPY_STREAMS;
            return shared_data_streams + object->getMaxDynamicPaths() * dynamic_capacity(object->getMaxDynamicTypes());
        }
        return 0;
    };

    size_t streams = 0;
    forEachInTypeTree(type, [&](const IDataType & node) { streams += node_capacity(node); });
    return streams;
}

/// Union, by name, of a projection output column's recorded substreams across the source parts - but only
/// over the parts that store a column of the SAME type under this name, i.e. where the projection output is
/// a bare identifier of that base column (SELECT json ORDER BY ...), so its written substreams are exactly
/// that base column's. A projection that reuses a base column's NAME for a different type through an
/// expression - SELECT CAST(s, 'JSON') AS s over a String base s, SELECT CAST(v, 'Dynamic') AS v over a
/// UInt64 base v - is a synthesized column, not a bare identifier: its write footprint is that of the
/// target type, so it must NOT be priced from the base column's (String / UInt64) stream count. Returns
/// nullopt when no source part records this name with a matching type, so the caller falls back to
/// max(the type's own write-time capacity, the streams visible under this name in the source parts). Also
/// returns nullopt as soon as any same-name source part stores a
/// DIFFERENT type than the projection output (a capacity-changing ALTER: an old JSON part merged with a
/// newer JSON(val UInt32) one, or Dynamic parts of different max_types): the old part is reserialized under
/// the current metadata during the rebuild, but its dynamic paths are named for its own type and so are
/// invisible to the union over the same-type parts - the caller's fallback covers them safely.
///
/// A matching source part that records no substreams for the column (a pre-columns_substreams.txt upgrade
/// path) does not bail out to the capacity fallback when it is a WIDE part: its real per-column layout is
/// recoverable from disk - the same recovery countOutputStreams performs for base parts - and the static
/// type-capacity bound can be LOWER than that real layout (a wide composite variant the legacy part already
/// materialized exceeds the fixed per-variant worst case, see STREAMS_PER_DYNAMIC_VARIANT), so dropping to
/// capacity would under-reserve both the rebuilt temp-part writer and the read-back merge. The column's
/// dynamic .bin files (its on-disk files minus its static skeleton) are unioned by name across such parts
/// and added on top of the recorded union; when NO part records the column, the static skeleton the
/// recovery subtracted is charged once via countColumnStreams instead, keeping the result a full footprint.
/// Only a COMPACT part with no recorded substreams still returns nullopt: everything sits in one data.bin,
/// so there is physically nothing to recover, and the type-capacity fallback is the only sound bound.
///
/// The same bailout applies to a base column the merge materializes from its DEFAULT expression
/// (default_filled_dynamic_columns, see estimateNeededMemoryForMerge): after ALTER ... ADD COLUMN d JSON(...)
/// DEFAULT ..., parts that predate the ALTER do not store d at all, yet the projection rebuild runs on the
/// merged base rows AFTER IMergeTreeReader has filled and evaluated the missing defaults, so a rebuilt
/// SELECT d ... projection can write dynamic substreams that come only from the old, default-filled rows.
/// The recorded union over the parts that do store d cannot see those, so it must not be treated as exact.
std::optional<size_t> tryCountBareIdentifierProjectionSubstreams(
    const NameAndTypePair & column,
    const MergeTreeDataPartsVector & source_parts,
    const NameSet & default_filled_dynamic_columns,
    const MergeTreeSettings & settings,
    PartsColumnsIndex & parts_index)
{
    if (default_filled_dynamic_columns.contains(column.name))
        return std::nullopt;

    std::unordered_set<std::string_view> union_substreams;
    std::unordered_set<std::string> legacy_dynamic_files;
    bool recorded = false;
    for (const auto & part : source_parts)
    {
        const auto & part_index = parts_index.get(*part);
        const auto * part_column = part_index.tryGetColumn(column.name);
        if (!part_column)
            continue;
        /// A same-name source part with a DIFFERENT type is still reserialized into this projection column
        /// under the current metadata during the rebuild - a supported path: a JSON part written before
        /// ALTER TABLE ... MODIFY COLUMN j JSON(val UInt32) merged with a newer hinted part, or Dynamic parts
        /// of different declared max_types. Its dynamic paths are invisible to the by-name union over the
        /// same-type parts (its recorded substreams are named for its own, different type), so trusting only
        /// the same-type parts would drop the old-part-only paths that writeTempProjectionPart still writes.
        /// Bail out to the type's write-time capacity, which no rebuilt column can exceed.
        if (!part_column->type->equals(*column.type))
            return std::nullopt;
        const auto * substreams = part_index.tryGetRecordedSubstreams(column.name);
        if (!substreams)
        {
            /// A legacy wide part predating columns_substreams.txt: its real per-column stream layout is on
            /// disk, and it can be wider than the static type capacity (a wide composite variant it already
            /// materialized), so recover the column's dynamic files instead of bailing out to capacity. The
            /// static skeleton is subtracted the same way countOutputStreams does, so the recorded union
            /// (which contains the skeleton) never double-counts it; the no-records case adds it back below.
            if (part->getType() != MergeTreeDataPartType::Wide)
                return std::nullopt;
            const ISerialization::StreamFileNameSettings stream_file_name_settings(settings);
            const auto static_files = collectStaticStreamFileNames({*part_column}, stream_file_name_settings);
            for (const auto & [file_name, _] : part_index.getColumnDataFiles(column.name))
                if (std::string name(file_name); !static_files.contains(name))
                    legacy_dynamic_files.insert(std::move(name));
            continue;
        }
        recorded = true;
        for (const auto & substream : *substreams)
            union_substreams.insert(substream);
    }

    if (!recorded && legacy_dynamic_files.empty())
        return std::nullopt;

    /// The recorded union carries the column's static skeleton; the recovered legacy files deliberately do
    /// not. When only legacy parts store the column, charge the skeleton once so the result stays a full
    /// per-column footprint (the rebuilt column writes its static streams too, not just the dynamic ones).
    /// A modern part may record the same dynamic stream a legacy part stores as a file (the same path resolved
    /// to the same type is named identically), and the rebuilt column writes it once: count only the recovered
    /// files the recorded union does not already contain.
    const size_t recorded_or_skeleton_streams = recorded ? union_substreams.size() : countColumnStreams({column});
    size_t unrecorded_legacy_files = 0;
    for (const auto & file_name : legacy_dynamic_files)
        if (!union_substreams.contains(file_name))
            ++unrecorded_legacy_files;
    return recorded_or_skeleton_streams + unrecorded_legacy_files;
}

/// The streams demonstrably visible in the source parts for a rebuilt projection output column, whatever
/// the parts' declared types: the recorded-substreams union by name (type-agnostic - a part written before
/// a capacity-changing ALTER records its substreams under its own, different type, yet they are real
/// on-disk streams the rebuild reads back and reserializes) plus the real dynamic .bin files of same-name
/// wide parts that record no substreams (the pre-columns_substreams.txt upgrade path). This is the visible
/// arm of the max(capacity, visible) pricing countRebuiltProjectionStreams applies when
/// tryCountBareIdentifierProjectionSubstreams bails out: the static type capacity prices a variant at a
/// fixed worst case (STREAMS_PER_DYNAMIC_VARIANT), which a wide composite variant a source part already
/// materialized - under ANY declared type for this name - can exceed, so the visible streams are the
/// ground truth for exactly that case, the same way countOutputStreams prices a type-widened base column.
/// Like there, each arm is a FULL per-column footprint: the recorded union carries the source skeleton,
/// and when no part records the column the output column's own skeleton is charged instead
/// (tryCollectColumnSubstreamsFromParts returns false), so legacy dynamic files - whose recovery
/// subtracted the static skeleton - stack on a skeleton either way.
size_t countVisibleProjectionColumnStreams(
    const NameAndTypePair & column,
    const MergeTreeDataPartsVector & source_parts,
    const MergeTreeSettings & settings,
    PartsColumnsIndex & parts_index)
{
    std::unordered_set<std::string_view> recorded_substreams;
    const size_t visible_streams = tryCollectColumnSubstreamsFromParts(column.name, source_parts, recorded_substreams, parts_index)
        ? recorded_substreams.size()
        : countColumnStreams({column});

    const ISerialization::StreamFileNameSettings stream_file_name_settings(settings);
    /// A recovered file that a modern part also records is the same stream, written once: skip it.
    std::unordered_set<std::string> legacy_dynamic_files;
    for (const auto & part : source_parts)
    {
        const auto & part_index = parts_index.get(*part);
        const auto * part_column = part_index.tryGetColumn(column.name);
        if (!part_column)
            continue;
        if (part_index.tryGetRecordedSubstreams(column.name))
            continue;
        if (part->getType() != MergeTreeDataPartType::Wide)
            continue;
        /// Subtract the static skeleton of the part's OWN column definition - its on-disk files are named
        /// for the type the part was written with, not for the current projection output type.
        const auto static_files = collectStaticStreamFileNames({*part_column}, stream_file_name_settings);
        for (const auto & [file_name, _] : part_index.getColumnDataFiles(column.name))
            if (std::string name(file_name); !static_files.contains(name) && !recorded_substreams.contains(file_name))
                legacy_dynamic_files.insert(std::move(name));
    }
    return visible_streams + legacy_dynamic_files.size();
}

/// Number of on-disk streams the temporary part of a REBUILT projection writes. A rebuild recalculates the
/// projection from the merged base rows, so a semi-structured (JSON / Dynamic) projection column carries
/// real dynamic substreams, and writeTempProjectionPart writes one stream per substream. When the
/// projection output column is a bare identifier of a base column - the same name AND the same type - it is
/// priced precisely from that column's recorded substreams. But a projection may materialize a
/// semi-structured value through an expression, either under a name no base part records
/// (SELECT identity(json) ...) or under a base column's name but with a different type
/// (SELECT CAST(s, 'JSON') AS s, SELECT number::Dynamic AS d); its real substream count cannot be
/// enumerated from the default serialization (SerializationDynamic / SerializationObject without data stop
/// at the structure streams) nor traced to a base column by name - and the value does not have to be
/// derived from semi-structured input at all (number::Dynamic synthesizes variants from a plain column),
/// so no bound taken from the source parts' dynamic substreams is sound. Bound such a column by the LARGER
/// of its type's own write-time capacity (countDynamicCapacityStreams) and the streams visible under its
/// name in the source parts (countVisibleProjectionColumnStreams) - the same max(capacity, visible)
/// pricing countOutputStreams applies to a type-widened base column, and for the same reason: the fixed
/// per-variant capacity (STREAMS_PER_DYNAMIC_VARIANT) is not an upper bound for a wide composite variant a
/// source part already materialized, e.g. a Dynamic(max_types = 1) wide part holding a fat tuple variant
/// later widened by ALTER MODIFY COLUMN to Dynamic(max_types = 2) and rebuilt by a row-reducing merge -
/// the old part's streams are recorded (or recoverable from its .bin files) and must not be dropped just
/// because its declared type differs. For simple projection columns and bare identifiers of same-type base
/// columns all of this is a no-op.
///
/// Two counts are returned, because the two writers of a rebuilt projection see different stream sets. The
/// wide writer opens every stream NAME once for the part (MergeTreeDataPartWriterWide::addStreams skips an
/// already created stream), so with share_nested_offsets the columns of one Nested object share a single
/// offsets stream (n.size0): `wide` deduplicates the static skeleton names shared across columns, the same
/// way countOutputStreams unions the base output. Every arm above charges a column's full static skeleton
/// (the capacity arm through countColumnStreams, the recorded union and the visible arm through the
/// skeleton the same-type sources record), so subtracting the skeleton names an earlier column already
/// contributed never goes below what the writer opens. The compact writer marks every column's substreams
/// separately (per-column ColumnsSubstreams), so `compact_marks_streams` keeps the per-column sum.
struct RebuiltProjectionStreamCounts
{
    WriterStreamCounts wide;
    size_t compact_marks_streams = 0;
};

RebuiltProjectionStreamCounts countRebuiltProjectionStreams(
    const NamesAndTypesList & projection_columns,
    const MergeTreeDataPartsVector & source_parts,
    const MergeTreeSettings & settings,
    const NameSet & default_filled_dynamic_columns,
    PartsColumnsIndex & parts_index)
{
    RebuiltProjectionStreamCounts counts;
    const ISerialization::StreamFileNameSettings stream_file_name_settings(settings);
    std::unordered_set<std::string> static_stream_names;
    for (const auto & column : projection_columns)
    {
        size_t column_streams = 0;
        if (auto recorded = tryCountBareIdentifierProjectionSubstreams(column, source_parts, default_filled_dynamic_columns, settings, parts_index))
            column_streams = *recorded;
        else
            column_streams = std::max(
                countColumnStreams({column}) + countDynamicCapacityStreams(*column.type, settings),
                countVisibleProjectionColumnStreams(column, source_parts, settings, parts_index));
        counts.compact_marks_streams += column_streams;

        size_t shared_streams = 0;
        for (const auto & file_name : collectStaticStreamFileNames({column}, stream_file_name_settings))
            if (!static_stream_names.insert(file_name).second)
                ++shared_streams;
        const size_t written_streams = column_streams - std::min(shared_streams, column_streams);
        counts.wide.total += written_streams;
        counts.wide.non_adaptive += nonAdaptiveStreamsShare(column, written_streams);
    }
    /// As for the base output (countOutputStreams), the visible arm unions the source parts' streams, which
    /// is only an upper bound: writeTempProjectionPart recomputes the serialization from the merged block,
    /// so a column that is sparse in one source part and dense in another may be written without
    /// `c.sparse.idx`. The streams of the default serialization are always written, so they are the proven count.
    counts.wide.proven_total = std::min(counts.wide.total, countDistinctColumnStreams(projection_columns, stream_file_name_settings));
    return counts;
}

/// Number of on-disk column streams the merged wide part will write. Its substream set is estimated per output
/// column as the union, by name, of the source parts' recorded substreams (tryCollectColumnSubstreamsFromParts),
/// falling back to the default serialization for a column no part records. A column that some source part
/// stores under a DIFFERENT type than the merged metadata cannot be priced from that union: a metadata-only
/// ALTER MODIFY COLUMN widening (plain JSON / Dynamic(max_types=0) later widened, then merged with newer parts
/// of the wider type - 03918_json_lazy_type_hints_merge) reserializes the old rows under the current, wider
/// type on merge, but the old part's recorded substreams are named for its own, narrower type, so the union
/// undercounts what the merged part writes. Such a widened column is bounded by the LARGER of the output
/// type's own write-time capacity (countDynamicCapacityStreams, the same conservative bound the
/// compact-source recovery below and a rebuilt projection use) and the streams actually visible in the source
/// parts for that name - the recorded substream union plus the real dynamic .bin files of unrecorded legacy
/// wide parts. The capacity constant prices a variant at a fixed worst case, which a wide composite variant
/// (a fat tuple inside Dynamic) already materialized in a source part can exceed; the visible streams are the
/// ground truth for exactly that case, so the max never prices a widened column below what its sources
/// demonstrably wrote. What stays invisible - a wide variant hidden in a shared-variant stream or inside a
/// compact part's data.bin - is the irreducible residual documented on STREAMS_PER_DYNAMIC_VARIANT.
///
/// The per-column union can still miss dynamic substreams that live only in a source part without
/// columns_substreams.txt (there the default serialization collapses JSON / Dynamic to a single stream, and
/// tryGetColumnSubstreams returns nothing): an old wide part written before that file existed, or a compact part
/// written with write_marks_for_substreams_in_compact_parts = 0. Those parts' dynamic streams are added back
/// explicitly below - by name for a wide part (its .bin files are the ground truth), by the output column type's
/// write-time capacity for a compact part (which stores every column in a single data.bin, so its per-column
/// stream layout is not recoverable from disk) - so a mixed old/new merge with disjoint dynamic paths is not
/// undercounted. The result is also floored at the widest source part's actual stream count
/// (countPartStreamsForColumns reads an old wide part's real .bin count), since the merged part is never
/// narrower than any single source part.
///
/// A column with dynamic structure that some source part will materialize from its DEFAULT expression
/// (default_filled_dynamic_columns: absent from a source part after ALTER ... ADD COLUMN ... DEFAULT ...,
/// see estimateNeededMemoryForMerge) is priced the same way as a widened column: MergeTask keeps such a
/// column live (it is not expired while a default exists) and IMergeTreeReader fills and evaluates the
/// default for the rows of the parts that predate the ALTER, so the merged part can write dynamic
/// (JSON / Dynamic) substreams that come only from the default-filled rows - substreams no source part
/// records, invisible to the per-column union and to the legacy .bin recovery alike.
///
/// Throughout, a source column absent from output_columns (removed by a metadata-only ALTER DROP COLUMN but
/// still carried on an old part's disk / columns.txt) is ignored - the merge never writes it, so it must not
/// inflate the estimate. For simple columns and modern parts of the current type all adjustments are no-ops.
WriterStreamCounts countOutputStreams(
    const NamesAndTypesList & output_columns,
    const MergeTreeDataPartsVector & source_parts,
    const MergeTreeSettings & settings,
    const NameSet & default_filled_dynamic_columns,
    PartsColumnsIndex & parts_index)
{
    /// Per-column union of the source parts' recorded substreams, matched by name, except for the columns
    /// whose real output substreams the union cannot see: a column any source part stores under a different
    /// type than the merged metadata - a metadata-only widening whose old rows are reserialized under the
    /// current, wider type - and a dynamic-structure column some source part default-fills. Those columns are
    /// remembered and priced after the legacy-part recovery below, once the streams visible for them in the
    /// source parts (recorded substreams and real .bin files alike) are known, so neither the recovery nor
    /// the floor prices them again. Alongside the count, track the share of the streams the writer opens
    /// without an adaptive write buffer (see nonAdaptiveStreamsShare) - each per-column arm contributes its
    /// own share, and the purely dynamic aggregates (recovered dynamic files, compact capacity) contribute
    /// none.
    /// The per-column arms are unioned BY NAME across columns, not summed: with share_nested_offsets the
    /// columns of one Nested object all record (and the default serialization all name) the same shared
    /// offsets stream (n.size0), which the wide-part writer opens once for the part
    /// (MergeTreeDataPartWriterWide::addStreams skips an already created stream name). Summing per-column
    /// counts would price that one stream once per sibling column - a full extra write buffer each - and
    /// could close merges_mutations_memory_usage_soft_limit on buffers the merge never opens. A column
    /// contributes the names it adds to the union; its non-adaptive share is taken over that contribution.
    const ISerialization::StreamFileNameSettings stream_file_name_settings(settings);
    std::unordered_set<std::string> output_stream_names;
    size_t streams = 0;
    size_t non_adaptive_streams = 0;
    std::unordered_set<std::string_view> capacity_priced_columns;
    for (const auto & column : output_columns)
    {
        const bool type_widened = std::any_of(
            source_parts.begin(), source_parts.end(),
            [&](const auto & part)
            {
                const auto * part_column = parts_index.get(*part).tryGetColumn(column.name);
                return part_column && !part_column->type->equals(*column.type);
            });

        if (type_widened || default_filled_dynamic_columns.contains(column.name))
        {
            capacity_priced_columns.insert(column.name);
        }
        else
        {
            size_t column_streams = 0;
            std::unordered_set<std::string_view> recorded_substreams;
            if (tryCollectColumnSubstreamsFromParts(column.name, source_parts, recorded_substreams, parts_index))
            {
                for (const auto & substream : recorded_substreams)
                    if (output_stream_names.emplace(substream).second)
                        ++column_streams;
            }
            else
            {
                /// The elements of the returned `std::unordered_set` are const, so there is
                /// nothing to move out of them.
                for (const auto & file_name : collectStaticStreamFileNames({column}, stream_file_name_settings))
                    if (output_stream_names.insert(file_name).second)
                        ++column_streams;
            }
            streams += column_streams;
            non_adaptive_streams += nonAdaptiveStreamsShare(column, column_streams);
        }
    }

    /// The per-column union above can only see substreams recorded in columns_substreams.txt. A source part
    /// written without that file records nothing, so the dynamic substreams of its JSON / Dynamic columns are
    /// invisible to the union. When such a part is merged with newer parts, its dynamic paths can be disjoint
    /// from theirs (old part has path 'a', new part has 'b', and the merged part writes both), so the union -
    /// which only saw the newer part's 'b' - undercounts the result. The whole-part max floor below does not
    /// close this: neither part is on its own as wide as their union.
    ///
    /// A WIDE part's real layout is recoverable from disk: its actual .bin file names minus the names
    /// accountable to its columns' static skeleton (collectStaticStreamFileNames; already covered by the union
    /// above) are exactly its unrecorded dynamic files. UNION them across parts, by name, rather than summing
    /// their counts - two old parts that both physically store the same dynamic file (e.g. the same JSON path
    /// resolved to the same type) name it identically (ISerialization::getFileNameForStream depends only on
    /// column, path and resolved type, not on which part wrote it), and the merged part writes that stream only
    /// once; summing per-part counts would charge it once per part instead. Treating genuinely distinct dynamic
    /// files as disjoint from every other part is still the safe direction for a reservation.
    ///
    /// A COMPACT part stores every column in a single data.bin, so it has no per-column .bin files to recover
    /// from and (when it also records no substreams, i.e. write_marks_for_substreams_in_compact_parts = 0 or an
    /// older .mrk3 part) collapses its JSON / Dynamic columns to the default one-stream count. Bound each of its
    /// dynamic-structure columns by the write-time capacity of the OUTPUT (merged, current-metadata) column
    /// instead (countDynamicCapacityStreams, the same conservative bound a rebuilt projection uses for a
    /// synthesized semi-structured column), which no merged column can exceed. Using the output type, not the
    /// source part's own type, matters after a capacity-changing ALTER (an old Dynamic(max_types=0) part merged
    /// into a Dynamic(max_types=5) column writes the wider output type's streams). Add each output column once -
    /// the capacity is the merged column's hard limit, not a per-part quantity - so many similar compact parts
    /// do not multiply it.
    ///
    /// For parts written after columns_substreams.txt exists, and for merges of only simple columns, all of
    /// this adds nothing.
    std::unordered_set<std::string> unrecorded_dynamic_files;
    std::unordered_set<std::string> unrecorded_non_adaptive_files;
    std::unordered_map<std::string, std::unordered_set<std::string>> capacity_priced_dynamic_files;
    std::unordered_set<std::string> compact_recovered_columns;
    size_t compact_dynamic_streams = 0;
    for (const auto & part : source_parts)
    {
        /// A part that records its substreams is already fully accounted for by the per-column union above.
        if (!part->getColumnsSubstreams().empty())
            continue;

        /// Only types with a dynamic structure (JSON, Dynamic, and composites containing them) have
        /// substreams that the default serialization cannot enumerate, so only such parts need the recovery
        /// at all. hasDynamicSubcolumns() would be too broad as the gate: a plain Map or Variant reports true
        /// there, yet its physical streams are fully enumerable from the default serialization.
        auto & part_index = parts_index.get(*part);
        if (!part_index.has_dynamic_structure_column)
            continue;

        if (part->getType() == MergeTreeDataPartType::Wide)
        {
            /// Subtract every file name the default serialization can enumerate from the part's actual on-disk
            /// file names. For a column without dynamic structure that is all of its files; for a column with
            /// dynamic structure it is the static skeleton of its layout - and composites keep a real one:
            /// Tuple(UInt64, JSON) still has the UInt64 element stream, Array(JSON) its offsets, JSON its
            /// shared-data streams. Both kinds are already counted once by the per-column union above, so
            /// subtracting only whole non-dynamic columns (as if a dynamic-structure column had no enumerable
            /// streams at all) would count that static skeleton twice and over-reserve upgrade-path merges.
            /// What remains after the subtraction is exactly the part's dynamic files - but only recover those
            /// of columns the merged part still writes: a column dropped by a metadata-only ALTER (absent from
            /// output_columns) is not written and must be excluded. A capacity-priced (widened / default-filled)
            /// column's dynamic files are collected separately, per column, and folded into the
            /// max(capacity, visible streams) pricing of such columns below rather than into the shared union,
            /// so they are not priced twice.
            const auto & static_files = part_index.getStaticFiles(stream_file_name_settings);
            /// A file whose stream a modern part already records is in the union above under the same name
            /// (the same JSON path resolved to the same type is named identically in every part), and the
            /// writer opens it once, so it must not be charged again as an unrecorded dynamic file.
            const auto is_accounted = [&](const std::string & file_name)
            {
                return static_files.contains(file_name) || output_stream_names.contains(file_name);
            };
            /// The recovered file's adaptivity class follows its owning column: a file of a column with
            /// dynamic structure that survived the skeleton subtraction is a dynamic substream the writer
            /// opens adaptively, while a file of a plain column that survived it is a non-dynamic extra (a
            /// sparse offsets stream the full skeleton does not name) that keeps the full write buffer.
            /// A file that belongs to a recoverable column is not attributed to a capacity-priced one.
            std::unordered_set<std::string_view> recovered_files;
            for (const auto & output_column : output_columns)
            {
                const auto * column = part_index.tryGetColumn(output_column.name);
                if (!column || capacity_priced_columns.contains(column->name))
                    continue;
                for (const auto & [file_view, _] : part_index.getColumnDataFiles(column->name))
                {
                    std::string file_name(file_view);
                    if (is_accounted(file_name))
                        continue;
                    if (!recovered_files.insert(file_view).second)
                        continue;
                    if (unrecorded_dynamic_files.insert(file_name).second && !column->type->hasDynamicStructure())
                        unrecorded_non_adaptive_files.insert(std::move(file_name));
                }
            }
            for (const auto & output_column : output_columns)
            {
                const auto * column = part_index.tryGetColumn(output_column.name);
                if (!column || !capacity_priced_columns.contains(column->name))
                    continue;
                for (const auto & [file_view, _] : part_index.getColumnDataFiles(column->name))
                {
                    std::string file_name(file_view);
                    if (is_accounted(file_name) || !recovered_files.insert(file_view).second)
                        continue;
                    capacity_priced_dynamic_files[column->name].insert(std::move(file_name));
                }
            }
        }
        else
        {
            /// A compact part cannot expose its per-column dynamic files; bound each of its dynamic-structure
            /// columns by the write-time capacity of the OUTPUT (merged, current-metadata) column, once per
            /// output column. The merged wide part reserializes the column under the current metadata, which a
            /// capacity-changing ALTER can make wider than the source part's own type - an old
            /// Dynamic(max_types=0) or unhinted JSON part merged into a Dynamic(max_types=5) / JSON(...) column
            /// writes the output type's streams, not the smaller source type's - so pricing the source type
            /// would under-reserve. A column absent from the merged part (dropped by ALTER) is not written and
            /// is skipped, and a capacity-priced (widened / default-filled) column is priced at no less than
            /// its output-type capacity below.
            for (const auto & output_column : output_columns)
            {
                const auto * column = part_index.tryGetColumn(output_column.name);
                if (!column || !column->type->hasDynamicStructure())
                    continue;
                if (capacity_priced_columns.contains(column->name))
                    continue;
                if (compact_recovered_columns.insert(column->name).second)
                    compact_dynamic_streams += countDynamicCapacityStreams(*output_column.type, settings);
            }
        }
    }
    /// The recovered dynamic files and the compact write-time capacity model streams inside Dynamic / Object
    /// subtrees, which the writer opens adaptively; only the sparse extras of plain columns keep the full
    /// write buffer.
    streams += unrecorded_dynamic_files.size() + compact_dynamic_streams;
    non_adaptive_streams += unrecorded_non_adaptive_files.size();

    /// Price the capacity-priced (widened / default-filled) columns now that every stream visible for them in
    /// the source parts is known: the recorded substream union by name (tryCollectColumnSubstreamsFromParts does
    /// not require type equality, so it sees the old, narrower type's recorded substreams too) plus the real
    /// dynamic .bin files recovered above from unrecorded legacy wide parts. Each arm of the max is a FULL
    /// per-column footprint: the output type's static skeleton plus its write-time dynamic capacity, or the
    /// streams the source parts demonstrably wrote (the recorded union already contains the source skeleton, so
    /// the skeleton must not be added on top of it - that would double-count every statically enumerable stream
    /// and price a metadata-only scalar widen such as Enum value addition at two streams instead of one). When
    /// NO source part records the column - only pre-columns_substreams.txt legacy parts store it - the visible
    /// arm has no recorded union to carry the skeleton, and the file recovery above deliberately subtracted the
    /// static skeleton names (they must not be double-counted where a recorded union exists); the column's
    /// static skeleton is charged once here instead, so the visible arm stays a full footprint on the pure
    /// legacy-wide upgrade path rather than just the dynamic remainder. The
    /// capacity arm covers what the sources cannot show (paths and variants the wider output type materializes
    /// beyond what the narrower source type could record, and the substreams a DEFAULT expression materializes
    /// for the rows of parts that predate an ADD COLUMN, which no source part records at all); the visible arm
    /// is the ground truth for a wide composite variant a source part already materialized, which the fixed
    /// per-variant capacity (STREAMS_PER_DYNAMIC_VARIANT) can exceed. Taking the max of the two footprints
    /// never prices such a column below either bound and stays proportional to real data, so it cannot
    /// re-introduce the saturating over-reservation.
    ///
    /// Both arms keep the union by name across columns, like the ordinary columns above: a static stream that an
    /// earlier column already put in the union (the shared offsets `n.size0` of `Nested` siblings with
    /// share_nested_offsets, all of them widened by one `ALTER`) is opened once by the writer, so it is not
    /// charged to this column again.
    for (const auto & column : output_columns)
    {
        if (!capacity_priced_columns.contains(column.name))
            continue;
        const auto static_names = collectStaticStreamFileNames({column}, stream_file_name_settings);
        size_t shared_static_streams = 0;
        for (const auto & name : static_names)
            if (output_stream_names.contains(name))
                ++shared_static_streams;
        const size_t own_static_streams = countColumnStreams({column}) - std::min(shared_static_streams, countColumnStreams({column}));

        std::unordered_set<std::string_view> recorded_substreams;
        size_t visible_streams = 0;
        if (tryCollectColumnSubstreamsFromParts(column.name, source_parts, recorded_substreams, parts_index))
        {
            for (const auto & substream : recorded_substreams)
                if (!output_stream_names.contains(std::string(substream)))
                    ++visible_streams;
        }
        else
        {
            visible_streams = own_static_streams;
        }
        /// Union the recovered legacy files with the recorded substreams by name: a stream both kinds of
        /// parts store is written once.
        if (const auto it = capacity_priced_dynamic_files.find(column.name); it != capacity_priced_dynamic_files.end())
            for (const auto & file_name : it->second)
                if (!recorded_substreams.contains(file_name) && !output_stream_names.contains(file_name))
                    ++visible_streams;
        const size_t column_streams
            = std::max(own_static_streams + countDynamicCapacityStreams(*column.type, settings), visible_streams);

        for (const auto & name : static_names)
            output_stream_names.insert(name);
        for (const auto & substream : recorded_substreams)
            output_stream_names.emplace(substream);
        streams += column_streams;
        non_adaptive_streams += nonAdaptiveStreamsShare(column, column_streams);
    }

    /// The merged wide part is never narrower than any single source part, so floor the estimate at the
    /// widest source part's actual stream count - but counting only the columns the merged part still writes,
    /// so a column an old part carries yet the current metadata dropped does not inflate the floor. For simple
    /// columns and modern parts this floor equals the per-column union, so it never raises the estimate above
    /// what the union already accounts for.
    size_t max_source_streams = 0;
    for (const auto & part : source_parts)
        max_source_streams = std::max(max_source_streams, countPartStreamsForColumns(*part, output_columns, settings, parts_index));

    /// When the floor wins, the excess streams cannot be attributed to a column, so classify them as
    /// non-adaptive - the direction that can only over-price, and only on the legacy upgrade path where the
    /// widest source part exceeds the per-column accounting above.
    if (max_source_streams > streams)
    {
        non_adaptive_streams += max_source_streams - streams;
        streams = max_source_streams;
    }

    /// The union above is an upper bound: a stream recorded by some source part need not be written by the
    /// merge (a column that is sparse in one part and dense in another unions `c` and `c.sparse.idx`, while
    /// the merged serialization can be the full one). The streams of the default serialization of every
    /// output column are always written, so they are the proven count.
    return {
        .total = streams,
        .non_adaptive = non_adaptive_streams,
        .proven_total = std::min(streams, countDistinctColumnStreams(output_columns, stream_file_name_settings))};
}

/// The rows a column has to be SYNTHESIZED for: only the rows of the source parts that do not physically
/// store it. The rows of the parts that do store the column are read by the merge, so the bytes written for
/// them are already covered by the input-volume bound; charging the whole merge's row count for such a
/// column would count those rows twice and almost double the writer-side bound on the upgrade path (one tiny
/// pre-ALTER part merged with many large post-ALTER ones), rejecting the merge for the very starvation
/// reason this estimate exists.
UInt64 countRowsMissingColumn(const MergeTreeDataPartsVector & parts, const String & column_name)
{
    UInt64 missing_rows = 0;
    for (const auto & part : parts)
        if (!part->tryGetColumn(column_name))
            missing_rows += part->rows_count;
    return missing_rows;
}

/// The bytes the merge writes for `column_name` beyond what the source parts store for it, when a part stores
/// the column under a different type than `output_type` (a metadata-only `ALTER`, such as adding an element to a
/// named `Tuple` with `allow_metadata_only_named_tuple_alter`, or widening a scalar type). The reader converts
/// such a part's rows to the output type (`IMergeTreeReader::performRequiredConversions`), and the conversion
/// can synthesize data no source part stores - the type default of a new `Tuple` element - so the stored bytes of
/// the part do not bound what the writer emits for its rows. For a fixed-size output type the growth is exactly
/// bounded: every row becomes one value of the output type, and the part already accounts for its own value size
/// when its type is fixed-size as well. A variable-size output type is not priced here: the bytes of its
/// synthesized defaults depend on the type (an empty `String` element is one length byte), and its streams stay
/// priced at their eager write buffers with the growth left to the reactive tracker, as for the variable-size
/// defaults of missing columns.
UInt64 countBytesGrownByTypeChange(const MergeTreeDataPartsVector & parts, const String & column_name, const IDataType & output_type)
{
    if (!output_type.haveMaximumSizeOfValue())
        return 0;
    const UInt64 output_value_size = output_type.getMaximumSizeOfValueInMemory();
    UInt64 grown_bytes = 0;
    for (const auto & part : parts)
    {
        const auto part_column = part->tryGetColumn(column_name);
        if (!part_column || part_column->type->equals(output_type))
            continue;
        const UInt64 part_value_size
            = part_column->type->haveMaximumSizeOfValue() ? part_column->type->getMaximumSizeOfValueInMemory() : 0;
        if (output_value_size > part_value_size)
            grown_bytes = saturatingAdd(grown_bytes, saturatingStreamsTimesBuffer(part->rows_count, output_value_size - part_value_size));
    }
    return grown_bytes;
}

/// The rows of the source parts that store `column_name` with sparse serialization, when the merged part
/// will store it densely. A sparse column stores only the offsets and the non-default values, so its
/// on-disk uncompressed size (which feeds the input-volume bounds) does not bound what a dense writer emits
/// for the same rows: every default is written as a full value. `MergeTask` decides the output kind from the
/// summed `SerializationInfo` data of the source parts with the current
/// `ratio_of_defaults_for_sparse_serialization` (see `SerializationInfo::chooseKindStack`), so do the same
/// here. A source part without the column contributes its rows as defaults, as
/// `addMissedColumnsToSerializationInfos` does for the merge. Only the top-level serialization kind of the
/// column is considered.
UInt64 countRowsDensifiedFromSparse(const MergeTreeDataPartsVector & parts, const String & column_name, double ratio_of_defaults_for_sparse)
{
    UInt64 sparse_rows = 0;
    SerializationInfo::Data merged;
    for (const auto & part : parts)
    {
        const auto info = part->getSerializationInfos().tryGet(column_name);
        if (!info)
        {
            merged.num_rows += part->rows_count;
            if (!part->tryGetColumn(column_name))
                merged.num_defaults += part->rows_count;
            continue;
        }
        merged.add(info->getData());
        if (ISerialization::hasKind(info->getKindStack(), ISerialization::Kind::SPARSE))
            sparse_rows += part->rows_count;
    }
    if (sparse_rows == 0)
        return 0;
    SerializationInfoSettings info_settings;
    info_settings.ratio_of_defaults_for_sparse = ratio_of_defaults_for_sparse;
    if (!info_settings.isAlwaysDefault()
        && ISerialization::hasKind(SerializationInfo::chooseKindStack(merged, info_settings), ISerialization::Kind::SPARSE))
        return 0;
    return sparse_rows;
}

/// The bytes a dense writer is fed for one default row of `type`: the size of a value for a fixed-size type,
/// otherwise the in-memory size of the type's default value (for `String` the offset plus the empty string).
/// It does not depend on any `DEFAULT` expression: a densified row is the type default, which a sparse column
/// does not store. The in-memory size bounds the serialized one: an empty `String` is one length byte with
/// `string_serialization_version = 'single_stream'` and one `UInt64` size with `'with_size_stream'`.
UInt64 densifiedDefaultValueSize(const IDataType & type)
{
    if (type.haveMaximumSizeOfValue())
        return type.getMaximumSizeOfValueInMemory();
    return type.createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst()->byteSize();
}

/// `MergeTreeDataPartWriterWide::addStreams` rounds the compress block size of a stream, and the initial size of
/// an adaptive one, to whole values of the substream type (`roundCompressBlockSizeToWholeValues`). The rounding
/// only raises a size when one value is larger than it - a `FixedString` wider than the block - and then the
/// stream's compressor block and file buffer are one value big. Returns the largest such value among the
/// substreams of the default serialization of `type`, or zero when no substream has values of a fixed size.
UInt64 largestFixedSizeSubstreamValue(const IDataType & type)
{
    UInt64 result = 0;
    const auto account = [&](const IDataType & substream_type)
    {
        if (substream_type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
            result = std::max<UInt64>(result, substream_type.getSizeOfValueInMemory());
    };
    account(type);
    type.getDefaultSerialization()->enumerateStreams(
        [&](const ISerialization::SubstreamPath & substream_path)
        {
            if (const auto & substream_type = substream_path.back().data.type)
                account(*substream_type);
        },
        type.getPtr());
    return result;
}

/// A compressed reader keeps a copy of a compressed block in `CompressedReadBufferBase::own_compressed_buffer`
/// whenever the whole framed block is not available in its file buffer - a block larger than the file buffer,
/// or simply one that straddles the end of the buffer. The copy stays allocated next to the file buffer and the
/// decompressed block for the life of the reader. The framed block is the checksum, the codec header and the
/// compressed payload (for incompressible data slightly more than the decompressed block: `n + n / 255 + 16`
/// for `LZ4`, and `CODEC(NONE)` stores it as is), plus the codec's additional size at the end of the buffer.
/// An expanding codec can produce a larger payload (`FPC` takes 17 bytes per pair of incompressible values,
/// `Gorilla` and `DoubleDelta` spend extra bits per value), so the payload is bounded by the largest reserve
/// of `codecs` - the codecs the read streams are resolved to - with the `LZ4` bound above as the floor for a
/// block written by a codec that is not among them.
/// It is a `PODArray`, so its capacity is rounded up to a power of two: a 1 MiB block keeps a 2 MiB copy.
UInt64 retainedCompressedBlockCapacity(UInt64 decompressed_block_size, const std::vector<CompressionCodecPtr> & codecs)
{
    if (decompressed_block_size == 0)
        return 0;
    UInt64 framed_block = decompressed_block_size + decompressed_block_size / 255 + 128;
    /// A compressed block is at most `MAX_COMPRESS_BLOCK_SIZE`, which fits the 32-bit codec interface.
    const auto block_size = static_cast<UInt32>(std::min<UInt64>(decompressed_block_size, std::numeric_limits<UInt32>::max() / 4));
    for (const auto & codec : codecs)
        framed_block = std::max<UInt64>(
            framed_block,
            UInt64{codec->getCompressedReserveSize(block_size)} + codec->getAdditionalSizeAtTheEndOfBuffer()
                + sizeof(CityHash_v1_0_2::uint128));
    return roundUpToPowerOfTwoOrZero(framed_block + PADDING_FOR_SIMD);
}

/// The codecs of the streams of `columns`, for `retainedCompressedBlockCapacity`: the default codec of the part
/// and every codec a stream resolves to (see `collectWriterStreamCodecs`).
std::vector<CompressionCodecPtr> collectStreamCodecs(
    const NamesAndTypesList & columns,
    const StorageInMemoryMetadata & metadata,
    const MergeTreeData::PartCompressionCodec & part_codec,
    const MergeTreeSettings & settings)
{
    std::vector<CompressionCodecPtr> codecs{part_codec.codec};
    for (auto & [_, codec] : collectWriterStreamCodecs(columns, metadata, part_codec, settings))
        codecs.push_back(std::move(codec));
    return codecs;
}

}

static UInt64 estimateNeededMemoryForMergeImpl(
    const FutureMergedMutatedPart & future_part,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context,
    const MergeTreeSettings & settings,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    time_t time_of_merge,
    bool output_on_remote_disk,
    const std::vector<DiskWriteBufferMemory> & remote_write_buffer_memories,
    bool deduplicate,
    bool cleanup,
    const MergeTreeData::MergingParams * merging_params_override = nullptr,
    const MergeTreeData::PartCompressionCodec * part_codec_override = nullptr)
{
    /// The merging params the merge runs with: those the caller passes for a nested projection merge, those
    /// of patch parts for a merge of patch parts (see MergeTreeDataMergerMutator::mergePartsToTemporaryPart),
    /// the table's otherwise.
    MergeTreeData::MergingParams merge_merging_params;
    if (merging_params_override)
        merge_merging_params = *merging_params_override;
    else if (future_part.isResultPatch())
        merge_merging_params = MergeTreeData::getMergingParamsForPatchParts();
    else if (!future_part.parts.empty())
        merge_merging_params = future_part.parts.front()->storage.merging_params;

    /// Per-stream read buffer size, from the effective server settings (merges read through the global
    /// context). A read buffer is later shrunk to the granule size, and it is smaller for the local
    /// filesystem than for remote (object storage).
    const auto read_settings = context->getReadSettings();
    const UInt64 local_read_buffer_size = read_settings.local_fs_settings.buffer_size;

    /// On a cache-backed object storage disk the reader does NOT use remote_fs_settings.buffer_size as it
    /// stands: to avoid cache fragmentation DiskObjectStorage::prepareReadPipeline promotes it to
    /// max(buffer_size, large_buffer_size = prefetch_buffer_size) whenever the filesystem cache is active
    /// for that disk, and the merge readers get that promoted size. Mirror the same rule, so a raised
    /// prefetch_buffer_size is not under-reserved. Whether a disk really has a cache is known per part
    /// (getCacheName), so the promotion is applied per part below; with default settings
    /// prefetch_buffer_size == max_read_buffer_size, so the promoted size equals the plain one and nothing
    /// changes.
    ///
    /// The promotion is skipped when the reader only reads from the cache if the data already exists there
    /// (read_if_exists_otherwise_bypass). MergeTreeSequentialSource does not take that flag from the context:
    /// it overwrites it with !force_read_through_cache_for_merges, which a merge takes from the same frozen
    /// settings snapshot this estimate receives as `settings` (MergeTask passes global_ctx->data_settings),
    /// not from the live storage settings, so a concurrent ALTER ... MODIFY SETTING cannot change the read
    /// buffer size after the reservation is fixed. The estimate derives it the same way.
    const UInt64 remote_read_buffer_size = read_settings.remote_fs_settings.buffer_size;
    const bool cache_may_promote_read_buffer = read_settings.enable_filesystem_cache
        && read_settings.filesystem_cache_settings.prefer_bigger_buffer_size;
    const UInt64 promoted_remote_read_buffer_size
        = std::max<UInt64>(remote_read_buffer_size, read_settings.remote_fs_settings.large_buffer_size);
    const UInt64 merge_read_buffer_size_on_cached_disk
        = cache_may_promote_read_buffer && settings[MergeTreeSetting::force_read_through_cache_for_merges]
        ? promoted_remote_read_buffer_size
        : remote_read_buffer_size;

    /// A remote reader that prefetches holds two file buffers, not one: with
    /// remote_filesystem_read_method = 'threadpool' and remote_filesystem_read_prefetch, the reader is an
    /// AsynchronousBoundedReadBuffer, and MergeTreeReaderWide prefetches on every read. Its nextImpl swaps the
    /// filled prefetch_buffer into the working memory, so the next prefetch allocates another buffer while
    /// the previous one is still being consumed. The merge may still turn the prefetch off
    /// (canPrefetchInMergeOrMutation, which depends on the columns of each reading stage), so this is an
    /// upper bound; the userspace page cache, which uses its own cells instead of the prefetch buffer, is not
    /// distinguished either. Local readers use pread for merges (MergeTreeSequentialSource) and never prefetch.
    const UInt64 remote_read_buffers_per_stream
        = read_settings.remote_fs_settings.method == RemoteFSReadMethod::threadpool && read_settings.remote_fs_settings.prefetch
        ? 2
        : 1;

    /// The size a single reader of this part costs: local parts read through the local buffer, remote parts
    /// through the remote one, promoted when the part's disk is cache-backed (see above), and doubled when
    /// the remote reader prefetches.
    auto part_read_buffer_size = [&](const auto & part)
    {
        if (!part->isStoredOnRemoteDisk())
            return local_read_buffer_size;
        if (!part->getDataPartStorage().getCacheName())
            return saturatingStreamsTimesBuffer(remote_read_buffers_per_stream, remote_read_buffer_size);
        return saturatingStreamsTimesBuffer(remote_read_buffers_per_stream, merge_read_buffer_size_on_cached_disk);
    };

    /// Per-stream write buffer size on multipart object storage (S3 / Azure). A stream's upload buffers
    /// follow the multipart buffer allocation policy of its writer (see BufferAllocationPolicy /
    /// WriteBufferFromS3 / WriteBufferFromAzureBlobStorage), and getMultipartUploadMemory derives both the
    /// first buffer and the ceiling from exactly the settings the writer uses: with the default exponential
    /// policy the first buffer is max(*_max_single_part_upload_size, *_min_upload_part_size) and later
    /// buffers grow up to *_max_upload_part_size, with *_strict_upload_part_size set every buffer is that
    /// size, and up to *_max_inflight_parts_for_one_file of them are held in memory at once while their
    /// uploads are in flight - unbounded when that setting is zero, in which case the ceiling is
    /// MultipartUploadMemory::UNLIMITED and only the data-volume bound below constrains the estimate.
    ///
    /// Prefer the actual destination disk's sizing (remote_write_buffer_memories from
    /// getDiskWriteBufferMemory) when the caller knows the disk: a background merge's
    /// object-storage writer takes its multipart sizes from the disk's own request settings and ignores the
    /// query/session settings (see S3ObjectStorage::writeObject), so a disk config that raises the multipart
    /// sizes is reflected here and cannot allocate more per stream than is reserved. A known disk with a
    /// zero ceiling has no multipart upload buffers at all - a remote disk such as HDFS writes through a
    /// normal buffer (see HDFSObjectStorage::writeObject) - so the local per-stream estimate applies there;
    /// treating every remote disk as an S3 / Azure multipart writer would reserve, per output stream,
    /// gigabytes a HDFS merge can never allocate, and a many-column table would saturate
    /// merges_mutations_memory_usage_soft_limit and starve merges for no real memory pressure. Only when
    /// the disk is not yet known (the admission guess before CurrentlyMergingPartsTagger picks it) fall
    /// back to the worst-case per-stream ceiling from the context settings over both back ends (a given
    /// disk is only one of them, so the max is a safe upper bound); pinning the first buffer to
    /// *_max_single_part_upload_size alone would underestimate it when *_min_upload_part_size is the larger
    /// of the two. This is only a ceiling: the output side is separately capped by the merge's data volume
    /// below, because an upload buffer never holds more than the data written into it. Not even the FIRST
    /// upload buffer is allocated up front. WriteBufferFromS3 / WriteBufferFromAzureBlobStorage are
    /// constructed with the buffer size their caller passes - S3ObjectStorage::writeObject hands them the
    /// stream's own buf_size (max_compress_block_size, or adaptive_write_buffer_initial_size for an adaptive
    /// stream) - keep that BufferWithOwnMemory allocation, and only grow it toward the allocation policy's
    /// first-part size once it actually fills, doubling as it goes
    /// (WriteBufferFromS3::reallocateFirstBuffer, reached from nextImpl on the available() == 0 path; the
    /// same shape on Azure). So the memory a stream pins regardless of volume is its own initial buffer,
    /// and everything above that is data that has already flowed through it - which is why a stream whose
    /// data volume this estimate cannot derive from the source parts is priced at the writer's initial
    /// buffers (see the unknowable-volume pricing below), not at any multipart size.
    UInt64 remote_write_buffer_size = 0;
    std::optional<MultipartUploadMemory> guessed_s3_write_buffer_memory;
    std::optional<MultipartUploadMemory> guessed_azure_write_buffer_memory;
    /// Whether the merge may keep delayed per-column writers alive in the vertical stage. Before the
    /// destination disk is known, any remote disk may turn out to support parallel writes, so the guess
    /// takes the over-pricing direction.
    bool output_supports_parallel_write = output_on_remote_disk;
    if (!remote_write_buffer_memories.empty())
    {
        output_supports_parallel_write = false;
        for (const auto & remote_write_buffer_memory : remote_write_buffer_memories)
        {
            remote_write_buffer_size = std::max(remote_write_buffer_size, remote_write_buffer_memory.memory.ceiling);
            output_supports_parallel_write |= remote_write_buffer_memory.supports_parallel_write;
        }
    }
    else if (output_on_remote_disk)
    {
        /// Model both back ends exactly as their writers do (getMultipartUploadMemory over the same
        /// allocation settings, so a strict_upload_part_size configuration and an unlimited
        /// *_max_inflight_parts_for_one_file are accounted for), and take the larger of the two: the disk
        /// this merge will write to is one of them, so the maximum is a safe upper bound. The ceiling is
        /// additionally never assumed smaller than the S3 default first part, because a disk config that
        /// this pre-selection guess cannot see may raise the sizes back to the defaults.
        const auto & query_settings = context->getSettingsRef();

        BufferAllocationPolicy::Settings s3_allocation;
        s3_allocation.strict_size = query_settings[Setting::s3_strict_upload_part_size];
        s3_allocation.min_size = query_settings[Setting::s3_min_upload_part_size];
        s3_allocation.max_size = query_settings[Setting::s3_max_upload_part_size];
        s3_allocation.max_single_size = query_settings[Setting::s3_max_single_part_upload_size];
        const auto s3_memory = getMultipartUploadMemory(
            s3_allocation,
            getEffectiveMaxInflightParts(
                query_settings[Setting::s3_max_inflight_parts_for_one_file],
                query_settings[Setting::s3_allow_parallel_part_upload]));
        guessed_s3_write_buffer_memory = s3_memory;

        BufferAllocationPolicy::Settings azure_allocation;
        azure_allocation.strict_size = query_settings[Setting::azure_strict_upload_part_size];
        azure_allocation.min_size = query_settings[Setting::azure_min_upload_part_size];
        azure_allocation.max_size = query_settings[Setting::azure_max_upload_part_size];
        azure_allocation.max_single_size = query_settings[Setting::azure_max_single_part_upload_size];
        const auto azure_memory = getMultipartUploadMemory(
            azure_allocation,
            getEffectiveMaxInflightParts(
                query_settings[Setting::azure_max_inflight_parts_for_one_file],
                query_settings[Setting::azure_allow_parallel_part_upload]));
        guessed_azure_write_buffer_memory = azure_memory;

        remote_write_buffer_size = std::max<UInt64>(
            {S3::DEFAULT_MAX_SINGLE_PART_UPLOAD_SIZE, s3_memory.ceiling, azure_memory.ceiling});
    }

    /// A merge that applies patch parts (lightweight updates, apply_patches_on_merge) opens a separate
    /// reader for every patch part alongside the base parts' readers (MergeTreeReadTask::createReaders
    /// builds new_readers.patches, one MergeTreeReader per entry of future_part.patch_parts), and the
    /// patched columns it writes are read from patches just as much as from the base parts. A patch part
    /// is a regular IMergeTreeDataPart - it only physically stores the columns it patches, so counting its
    /// own on-disk streams and bytes like a base part is exact, not an overestimate. Fold patch parts into
    /// the same source-parts accounting used below for input memory and output substream estimation, so
    /// patch-only JSON / Dynamic substreams and patch bytes are not silently dropped from the reservation.
    MergeTreeData::DataPartsVector source_and_patch_parts = future_part.parts;
    source_and_patch_parts.insert(source_and_patch_parts.end(), future_part.patch_parts.begin(), future_part.patch_parts.end());

    /// The merge reads and writes the current metadata's physical columns, not everything a source part
    /// stores: a column removed by a metadata-only ALTER DROP COLUMN still has its files on disk (and in
    /// columns.txt), but MergeTask never opens a reader for it. The lightweight-delete mask (_row_exists)
    /// is not a metadata column, yet it is read from every part that stores it, so it joins the read set.
    const auto & columns_description = metadata_snapshot->getColumns();
    NamesAndTypesList output_columns = columns_description.getAllPhysical();

    /// A storage column absent from every source part and without a default expression is expired:
    /// MergeTask marks it so (new_data_part->expired_columns) and erases it from the storage / merging
    /// columns, so the merge neither reads nor writes it - after a metadata-only ALTER ... ADD COLUMN with
    /// no default the next merge does not open a writer for that column at all. Price the output side
    /// without such columns, or a table that accumulated late-added semi-structured columns would reserve
    /// writer streams (and raise the adaptive-write-buffer threshold) for columns the merge never writes
    /// and saturate merges_mutations_memory_usage_soft_limit for no real memory pressure. Mirror
    /// MergeTask's expiry decision exactly, all three presence sources:
    ///  - the base parts' own columns;
    ///  - the patch parts' columns: a column added by ADD COLUMN and then filled by a lightweight UPDATE
    ///    is physically absent from every base part, yet its only live values sit in the patch parts -
    ///    MergeTask keeps it and writes it, so it must stay priced;
    ///  - the targets of a pending, not yet materialized RENAME COLUMN old TO new: the rename is applied
    ///    on-fly at read time, so the merged metadata carries `new` while the source parts still
    ///    physically store `old` - the merge keeps `new` alive (reading `old` through AlterConversions)
    ///    whenever a base or patch part holds `old` and `old` is not itself a live storage column (then
    ///    the physical data belongs to `new` only after the rename materializes and MergeTask falls back
    ///    to expiring `new`). The mapping is remembered (pending_rename_sources) and every later helper
    ///    that probes the source parts for a column probes them under the source part's own name for it
    ///    (see part_source_name below), so the read/write buffers of a rename target are not silently
    ///    dropped from the reservation while the real merge reads and rewrites the column.
    /// The full expired set (before the required-columns exemption below) also decides which projections
    /// the merge rebuilds, so it is computed once here and reused by the projection pricing below.
    /// Whether the merge has a due TTL (see the comment at merge_may_reduce_rows below).
    bool need_remove_expired_values = false;
    if (metadata_snapshot->hasAnyTTL())
    {
        IMergeTreeDataPart::TTLInfos merged_ttl_infos;
        for (const auto & part : future_part.parts)
        {
            merged_ttl_infos.update(part->ttl_infos);
            if (!part->checkAllTTLCalculated(metadata_snapshot))
                need_remove_expired_values = true;
        }
        if (merged_ttl_infos.part_min_ttl && merged_ttl_infos.part_min_ttl <= time_of_merge)
            need_remove_expired_values = true;
    }

    NameSet expired_columns;
    std::unordered_map<String, String> pending_rename_sources;
    /// Rename targets with dynamic structure that base parts store under the new name while a selected
    /// patch still stores them under the old one (see the patch loop below).
    NameSet patch_renamed_dynamic_targets;
    {
        NameSet columns_present_in_parts;
        for (const auto & part : future_part.parts)
            for (const auto & part_column : part->getColumns())
                columns_present_in_parts.insert(part_column.name);

        NameSet columns_present_in_patch_parts;
        for (const auto & part : future_part.patch_parts)
            for (const auto & part_column : part->getColumns())
                columns_present_in_patch_parts.insert(part_column.name);

        /// The missing-column markers (skip_empty_columns_on_insert with serialization_info_version =
        /// 'with_missing_columns'): a part that omitted an all-default column records a marker instead of
        /// storing it. MergeTask materializes - and writes - such a column unless every non-empty source part
        /// carries a marker of the same frozen type, even though no source part physically stores it, and
        /// exempts it from expiry. Mirror that decision, with the same rename / drop resolution of the marker
        /// names through each part's alter conversions.
        struct MissingColumnMergeState
        {
            String type_name;
            size_t parts_with_marker = 0;
            bool has_different_types = false;
        };
        std::map<String, MissingColumnMergeState> missing_column_states;
        size_t non_empty_parts = 0;
        NameSet missing_columns_to_materialize;

        const auto storage_column_names = output_columns.getNameSet();
        for (const auto & part : future_part.parts)
        {
            AlterConversionsPtr conversions;
            if (mutations_snapshot)
            {
                conversions = MergeTreeData::getAlterConversionsForPart(part, mutations_snapshot, context
#if CLICKHOUSE_CLOUD
                    , nullptr
#endif
                    );
                for (const auto & rename : conversions->getRenameMap())
                {
                    if ((columns_present_in_parts.contains(rename.rename_from)
                         || columns_present_in_patch_parts.contains(rename.rename_from))
                        && !storage_column_names.contains(rename.rename_from))
                        pending_rename_sources.emplace(rename.rename_to, rename.rename_from);
                }
            }

            if (part->rows_count == 0)
                continue;
            ++non_empty_parts;
            for (const auto & marker : part->getSerializationInfos().getMissingColumns())
            {
                String current_name = marker.name;
                if (conversions)
                {
                    if (conversions->columnHasNewName(marker.name))
                        current_name = conversions->getColumnNewName(marker.name);
                    const bool share_nested = settings[MergeTreeSetting::share_nested_offsets];
                    if (conversions->isColumnDropped(marker.name, share_nested) || conversions->isColumnDropped(current_name, share_nested))
                        continue;
                }

                auto [it, inserted] = missing_column_states.try_emplace(current_name);
                if (inserted)
                    it->second.type_name = marker.type_name;
                else if (it->second.type_name != marker.type_name)
                    it->second.has_different_types = true;
                ++it->second.parts_with_marker;
            }
        }
        for (const auto & [name, state] : missing_column_states)
            if (state.has_different_types || state.parts_with_marker != non_empty_parts)
                missing_columns_to_materialize.insert(name);

        /// A patch may still need a rename that every base part has already passed (MergeTask checks each
        /// selected patch's own conversions as well): a column added, filled by a lightweight UPDATE, and
        /// renamed while the patch application was disabled for the merges of the base parts keeps its only
        /// values in a patch under the old name. Such a target is kept alive. It is mapped to the patch's
        /// old name for the source-part probes only when no base part stores the new name: the probes use
        /// one name for all source parts. When base parts do store the new name, the probes see only their
        /// streams. That is enough for a static type, but a JSON / Dynamic patch carrier can hold dynamic
        /// substreams (a path set only by the UPDATE) that no base part has, and the merged writer opens
        /// their union. Such a target is priced at its type's write-time capacity, like a default-filled
        /// dynamic column (patch_renamed_dynamic_targets joins default_filled_dynamic_columns below).
        if (mutations_snapshot)
        {
            for (const auto & patch : future_part.patch_parts)
            {
                /// The same conversions MergeTreeData::getAlterConversionsForPart builds for a patch of a part.
                const AlterConversions patch_conversions(
                    mutations_snapshot->getOnFlyMutationCommandsForPart(patch), PatchPartsForReader{}, context);
                for (const auto & rename : patch_conversions.getRenameMap())
                {
                    if (!columns_present_in_patch_parts.contains(rename.rename_from) || storage_column_names.contains(rename.rename_from))
                        continue;
                    if (!columns_present_in_parts.contains(rename.rename_to))
                    {
                        pending_rename_sources.emplace(rename.rename_to, rename.rename_from);
                    }
                    else
                    {
                        const auto target = output_columns.tryGetByName(rename.rename_to);
                        if (target && target->type->hasDynamicStructure())
                            patch_renamed_dynamic_targets.insert(rename.rename_to);
                    }
                }
            }
        }

        /// A due `TTL ... GROUP BY ... SET` assignment can give such a column non-default values, so MergeTask
        /// keeps it (the TTL step applies due TTLs even when TTL merges are stopped).
        NameSet group_by_ttl_set_columns;
        if (need_remove_expired_values)
            for (const auto & group_by_ttl : metadata_snapshot->getGroupByTTLs())
                for (const auto & set_part : group_by_ttl.set_parts)
                    group_by_ttl_set_columns.insert(set_part.column_name);

        for (const auto & storage_column : output_columns)
            if (!columns_present_in_parts.contains(storage_column.name)
                && !columns_present_in_patch_parts.contains(storage_column.name)
                && !pending_rename_sources.contains(storage_column.name)
                && !missing_columns_to_materialize.contains(storage_column.name)
                && !group_by_ttl_set_columns.contains(storage_column.name)
                && !columns_description.getDefault(storage_column.name))
                expired_columns.insert(storage_column.name);
    }

    /// The source parts' columns, substreams and data files, indexed once for all the per-column probes below.
    PartsColumnsIndex parts_index;

    /// The source-part view of a column name: a pending rename target is stored in the source parts under
    /// its old name, so every probe of a source part for it - stream counts, recorded substreams, column
    /// sizes, missing-rows accounting - goes through this mapping. The merge predicates only select parts
    /// with equal pending-mutation versions into one merge, so one mapping fits every source part (a part
    /// that already materialized the rename has an empty rename map and would never be merged with one
    /// that has not). Renames do not change the column's type, so a translated probe hits the source
    /// column with exactly the output column's type, and every type-sensitive path behaves as if the
    /// column had never been renamed. With no pending renames both are the identity.
    const auto part_source_name = [&](const String & name) -> const String &
    {
        const auto it = pending_rename_sources.find(name);
        return it == pending_rename_sources.end() ? name : it->second;
    };
    const auto part_source_view = [&](const NamesAndTypesList & columns)
    {
        if (pending_rename_sources.empty())
            return columns;
        NamesAndTypesList result;
        for (const auto & column : columns)
            result.emplace_back(part_source_name(column.name), column.type);
        return result;
    };

    /// MergeTask keeps an expired column its merge semantics still require (merge_required_columns, see
    /// extractMergingAndGatheringColumns) - such a column IS written, filled with the type's default
    /// values - so keep a conservative over-approximation of that required set priced. The exact set
    /// depends on state known only at merge time (the DEDUPLICATE BY column list, whether the minmax index
    /// is recalculated), and over-keeping a column can only over-reserve a rare corner (a required column
    /// absent from every source part), never under-reserve.
    if (!expired_columns.empty() && !future_part.parts.empty())
    {
        const auto & merging_params = merge_merging_params;

        /// Summing / Aggregating / Coalescing merges require every column, and a deduplicating merge may
        /// compare any subset chosen by DEDUPLICATE BY (unknown here) - keep every column priced there.
        const bool every_column_required = deduplicate
            || merging_params.mode == MergeTreeData::MergingParams::Summing
            || merging_params.mode == MergeTreeData::MergingParams::Aggregating
            || merging_params.mode == MergeTreeData::MergingParams::Coalescing;

        if (!every_column_required)
        {
            NameSet required_columns;
            const auto physical_names = output_columns.getNameSet();
            for (const auto & name : metadata_snapshot->getColumnsRequiredForSortingKey())
                required_columns.insert(
                    physical_names.contains(name) ? name : String(Nested::getColumnFromSubcolumn(name, physical_names)));
            /// The sign, is_deleted and version columns can be subcolumns: the column that stores them is required.
            for (const auto * name : {&merging_params.sign_column, &merging_params.is_deleted_column, &merging_params.version_column})
                if (!name->empty())
                    required_columns.insert(
                        physical_names.contains(*name) ? *name : String(Nested::getColumnFromSubcolumn(*name, physical_names)));
            if (merging_params.mode == MergeTreeData::MergingParams::Graphite)
            {
                required_columns.insert(merging_params.graphite_params.path_column_name);
                required_columns.insert(merging_params.graphite_params.time_column_name);
                required_columns.insert(merging_params.graphite_params.value_column_name);
                required_columns.insert(merging_params.graphite_params.version_column_name);
            }
            /// MergeTask forces at least one merged column when the key is empty.
            if (required_columns.empty() && !output_columns.empty())
                required_columns.insert(output_columns.front().name);
            /// A row-reducing merge recalculates the minmax index from the partition columns.
            for (const auto & name : metadata_snapshot->getColumnsRequiredForPartitionKey())
                required_columns.insert(name);

            NameSet unwritten_expired_columns;
            for (const auto & name : expired_columns)
                if (!required_columns.contains(name))
                    unwritten_expired_columns.insert(name);
            if (!unwritten_expired_columns.empty())
                output_columns = output_columns.eraseNames(unwritten_expired_columns);
        }
    }

    /// On top of the metadata's physical columns, a base merge writes the persisted `_block_number` /
    /// `_block_offset` virtual columns when the corresponding table settings are enabled (MergeTask adds
    /// them via addMergingColumn / addGatheringColumn after the expired-columns filter, so they are never
    /// expired); a projection merge never writes them (enabledBlockNumberColumn is false under a parent
    /// part). A source part that predates the setting does not store them - the reader synthesizes their
    /// values from the part's own block number - so, like any column missing from some source part, they
    /// are picked up by the default-filled detection below and their writer streams are priced at the
    /// per-stream worst case.
    const bool is_projection_merge = !future_part.parts.empty() && future_part.parts.front()->isProjectionPart();
    if (!is_projection_merge)
    {
        const auto add_persisted_virtual_column = [&](const String & name, const DataTypePtr & type)
        {
            if (!output_columns.contains(name))
                output_columns.emplace_back(name, type);
        };
        if (settings[MergeTreeSetting::enable_block_number_column])
            add_persisted_virtual_column(BlockNumberColumn::name, BlockNumberColumn::type);
        if (settings[MergeTreeSetting::enable_block_offset_column])
            add_persisted_virtual_column(BlockOffsetColumn::name, BlockOffsetColumn::type);
    }

    NamesAndTypesList input_columns = output_columns;
    input_columns.emplace_back(RowExistsColumn::name, RowExistsColumn::type);

    /// The source-part views of the read and written column sets: identical to the sets themselves unless
    /// a pending rename maps an output column to a differently-named source column (see part_source_view).
    const NamesAndTypesList part_view_input_columns = part_source_view(input_columns);
    const NamesAndTypesList part_view_output_columns = part_source_view(output_columns);

    /// Per-stream write buffer size on a local disk: a writer stream keeps the compressor block and the
    /// file buffer, both sized by the stream's max_compress_block_size. That size is not one table-wide
    /// constant: MergeTreeDataPartWriterWide::addStreams resolves it per stream from the column-level
    /// max_compress_block_size setting when the column overrides it, falling back to the table setting and
    /// then to the global one, and clamps the result (see MergeTreeWriterSettings). Collapse the per-stream
    /// sizes to the LARGEST size any written column resolves to: one size can only over-reserve the streams
    /// of the other columns (the safe direction, and exact for the common table without overrides), while
    /// sizing everything from the table setting would under-reserve every stream of a column whose override
    /// is LARGER - the writer would allocate bigger eager buffers than were reserved, and the admission gate
    /// could admit more concurrent merges than the reservation is supposed to bound.
    /// The writer settings a projection is written with are its own: a projection definition may override
    /// MergeTree writer settings with WITH SETTINGS (max_compress_block_size among them, see
    /// ProjectionsDescription), and writeProjectionPartImpl builds the projection writer from
    /// getSettings(&projection.settings_changes). So this resolution is parameterized by the effective
    /// settings and the written columns, and the projection pricing below instantiates it again with the
    /// projection's own settings and columns instead of reusing the parent table's size.
    /// The smallest resolved size is returned as well: it bounds the number of compressed blocks a writer
    /// can produce from a given data volume.
    struct CompressBlockSizeRange
    {
        UInt64 min = 0;
        UInt64 max = 0;
    };
    const auto resolve_compress_block_size_range = [&](const MergeTreeSettings & writer_settings,
                                                       const NamesAndTypesList & written_columns,
                                                       const ColumnsDescription & written_columns_description)
    {
        UInt64 table_max_compress_block_size = writer_settings[MergeTreeSetting::max_compress_block_size];
        if (table_max_compress_block_size == 0)
            table_max_compress_block_size = context->getSettingsRef()[Setting::max_compress_block_size];
        table_max_compress_block_size = std::min<UInt64>(table_max_compress_block_size, MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
        /// Resolve the effective size of every written column first and only then take the maximum: a
        /// column with a nonzero override never uses the table size, so when every written column overrides
        /// it with a smaller value, the table size must not leak into the result.
        if (written_columns.empty())
            return CompressBlockSizeRange{table_max_compress_block_size, table_max_compress_block_size};
        CompressBlockSizeRange range{std::numeric_limits<UInt64>::max(), 0};
        for (const auto & column : written_columns)
        {
            UInt64 column_block_size = table_max_compress_block_size;
            const auto column_desc = written_columns_description.tryGetColumnDescription(
                GetColumnsOptions(GetColumnsOptions::AllPhysical), column.getNameInStorage());
            if (column_desc)
            {
                if (const auto * override_value = column_desc->settings.tryGet("max_compress_block_size"))
                {
                    const UInt64 column_override = override_value->safeGet<UInt64>();
                    if (column_override != 0)
                        column_block_size = std::min<UInt64>(column_override, MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
                }
            }
            range.min = std::min(range.min, column_block_size);
            /// A `Quantized` column applies its column-level block size only to its vector stream: its array
            /// offsets and quantized-code streams keep the table-level size (see `use_column_block_sizes` in
            /// MergeTreeDataPartWriterWide::addStreams), so such a column writes streams of both sizes.
            const auto * custom_serialization = column.type->getCustomSerialization();
            if (custom_serialization && typeid(*custom_serialization) == typeid(SerializationQuantizedVector))
            {
                range.min = std::min(range.min, table_max_compress_block_size);
                range.max = std::max(range.max, table_max_compress_block_size);
            }
            /// The writer rounds the size of a stream up to one value of its type (see
            /// largestFixedSizeSubstreamValue), after clamping it. Only the largest size follows the rounding:
            /// the other streams of the column keep the configured one.
            range.max = std::max({range.max, column_block_size, largestFixedSizeSubstreamValue(*column.type)});
        }
        return range;
    };

    /// Input side: one reader stream per column substream a base merge reader actually opens on every
    /// source part. Each reader stream keeps two live buffers: the compressed file buffer
    /// (MergeTreeReaderStream::init; two of them for a prefetching remote reader, see part_read_buffer_size)
    /// and the decompressed block that CompressedReadBufferFromFile::nextImpl
    /// resizes its working buffer to. A decompressed block is at most the max_compress_block_size the part
    /// was written with, priced here at the largest size the read columns resolve to under the current
    /// settings. The block size a part was actually written with is not recorded in the part metadata
    /// (only the compressed block headers inside the .bin files carry it, and reading them at selection time
    /// would cost IO per stream), so a part written under a larger, since lowered, setting can be
    /// under-priced here. This is a known limitation of the up-front estimate: the admission gate also
    /// consults the actual usage of background_memory_tracker, which accounts the real buffers once allocated.
    /// The reader buffers can never hold more than the data they read through: cap the per-part estimate
    /// by the size of the columns the merge reads (see partReadBytes) - not the whole part, which also counts dead
    /// dropped columns and the projection parts priced separately below. A patch part is accounted whole:
    /// it physically stores only the columns it patches plus the system columns needed to apply them, all
    /// of which its reader reads, and it has no projection parts.
    const UInt64 input_decompressed_block_size = resolve_compress_block_size_range(settings, input_columns, columns_description).max;
    /// The default codec of the result part, the one MergeTask compresses with: the compact writer keys its
    /// compressors by the resolved codecs. The selection resolves it once (resolveMergedPartCodec) and carries it
    /// on the future part, so the merge uses exactly the codec priced here.
    /// A nested merge of existing projection parts does not resolve its own codec: MergeTask inherits the
    /// codec of the parent part being merged, including whether it came from an explicit RECOMPRESS TTL
    /// (the projection's metadata carries no such TTL), so the recursion passes the parent's resolved one.
    const MergeTreeData::PartCompressionCodec part_codec = [&]
    {
        if (part_codec_override)
            return *part_codec_override;
        if (future_part.merged_part_codec)
            return *future_part.merged_part_codec;
        return resolveMergedPartCodec(future_part, metadata_snapshot, settings, time_of_merge);
    }();

    /// Besides the file buffer and the decompressed block, every reader stream can retain a copy of a
    /// compressed block that was not wholly available in its file buffer (see retainedCompressedBlockCapacity).
    /// The source parts' streams are priced with the codecs the current metadata resolves them to.
    const UInt64 input_block_buffers = saturatingAdd(
        input_decompressed_block_size,
        retainedCompressedBlockCapacity(
            input_decompressed_block_size, collectStreamCodecs(input_columns, *metadata_snapshot, part_codec, settings)));
    /// The data-volume bound of the allocations `streams` reader streams keep at once over `compressed` bytes of
    /// files holding `uncompressed` bytes of data. A file buffer is no larger than its file and a decompressed
    /// block no larger than the data of its stream, but the retained copy of a compressed block is a `PODArray`
    /// whose capacity is rounded up to a power of two (see retainedCompressedBlockCapacity): less than twice the
    /// framed block with its padding. So the copies take up to twice the compressed volume on top of the file
    /// buffers, plus the doubled padding of every stream. A prefetching remote reader keeps `file_buffers_per_stream`
    /// file buffers at once (see remote_read_buffers_per_stream): AsynchronousBoundedReadBuffer::nextImpl swaps the
    /// prefetched buffer in without freeing the previous one, so each of them can hold up to the compressed volume.
    const auto reader_volume_bound = [](size_t streams, UInt64 file_buffers_per_stream, UInt64 compressed, UInt64 uncompressed)
    {
        return saturatingAdd(
            saturatingAdd(saturatingStreamsTimesBuffer(2 + file_buffers_per_stream, compressed), uncompressed),
            saturatingStreamsTimesBuffer(streams, 2 * PADDING_FOR_SIMD));
    };
    /// The number of file buffers one reader stream of `part` keeps at once.
    const auto part_file_buffers_per_stream = [&](const auto & part) -> UInt64
    {
        return part->isStoredOnRemoteDisk() ? remote_read_buffers_per_stream : 1;
    };
    /// The reader buffers of the base parts when the merge reads `read_columns` (in the source-part view)
    /// from all of them at once. The vertical pricing below reuses it for the reader sets of its stages.
    const auto base_reader_memory = [&](const NamesAndTypesList & read_columns)
    {
        UInt64 memory = 0;
        for (const auto & part : future_part.parts)
        {
            /// Compact and in-memory parts read all columns through a single shared stream.
            const size_t streams = part->getType() == MergeTreeDataPartType::Wide
                ? countPartStreamsForColumns(*part, read_columns, settings, parts_index)
                : 1;
            const UInt64 read_buffer_size = saturatingAdd(part_read_buffer_size(part), input_block_buffers);
            const ColumnSize read_bytes = partReadBytes(*part, read_columns, parts_index);
            memory = saturatingAdd(memory, std::min<UInt64>(
                saturatingStreamsTimesBuffer(streams, read_buffer_size),
                reader_volume_bound(
                    streams, part_file_buffers_per_stream(part), read_bytes.data_compressed, read_bytes.data_uncompressed)));
        }
        return memory;
    };
    UInt64 sum_input_bytes_uncompressed = 0;
    for (const auto & part : future_part.parts)
        sum_input_bytes_uncompressed += partReadBytes(*part, part_view_input_columns, parts_index).data_uncompressed;
    UInt64 patch_input_memory = 0;
    for (const auto & part : future_part.patch_parts)
    {
        const size_t streams = part->getType() == MergeTreeDataPartType::Wide
            ? countPartStreams(*part, settings, parts_index)
            : 1;
        const UInt64 read_buffer_size = saturatingAdd(part_read_buffer_size(part), input_block_buffers);
        const UInt64 part_bytes = reader_volume_bound(
            streams, part_file_buffers_per_stream(part), part->getBytesOnDisk(), part->getBytesUncompressedOnDisk());
        patch_input_memory += std::min<UInt64>(saturatingStreamsTimesBuffer(streams, read_buffer_size), part_bytes);
        sum_input_bytes_uncompressed += part->getBytesUncompressedOnDisk();
    }
    UInt64 input_memory = saturatingAdd(base_reader_memory(part_view_input_columns), patch_input_memory);

    /// Output side: one writer stream per column substream of the result part. The result part is not
    /// written yet, so its dynamic substreams (JSON, Dynamic) are not known up front and the default
    /// serialization count would collapse such columns to a single stream. Estimate the result substreams
    /// as the union of the source parts' substreams (see countOutputStreams) - this both counts the actual
    /// dynamic substreams and covers the case where different source parts contribute disjoint dynamic
    /// paths that all appear in the merged part. Patch parts are included: a patched JSON / Dynamic column
    /// can carry a path that exists only in a patch, not in any base part.
    ///
    /// An output column absent from some base part is materialized for that part's rows during the merge:
    /// IMergeTreeReader::fillMissingColumns first fills the column with the type's default values, then
    /// evaluateMissingDefaults evaluates an explicit DEFAULT expression when the metadata has one. An
    /// explicit DEFAULT is NOT required for this to happen - any column still in output_columns here is
    /// written by the merge (a column absent from every base and patch part with no default was erased as
    /// expired above), so a column kept alive only because ANOTHER base part or a patch part stores it
    /// (ALTER ... ADD COLUMN with no DEFAULT followed by new inserts or a lightweight UPDATE) is
    /// default-filled for the older rows all the same. The synthesized values were never read from any
    /// source part, so nothing about them - neither their substreams nor their volume - can be derived
    /// from the sources:
    ///  - a dynamic-structure (JSON / Dynamic) such column can write real dynamic substreams that no source
    ///    part records, invisible to the recorded per-part substream union and to the legacy .bin recovery
    ///    alike - both countOutputStreams and the rebuilt-projection pricing must fall back to the output
    ///    type's write-time capacity for it instead of trusting the union as exact
    ///    (default_filled_dynamic_columns);
    ///  - a such column of ANY type breaks the input-volume cap on the writer's data-dependent buffers
    ///    below (default_filled_columns): its written bytes are not bounded by the bytes the merge reads.
    /// Only base parts decide missing-ness: a patch part physically stores just the columns it patches and
    /// its rows are applied as patches, never default-filled. A column missing from no base part keeps the
    /// exact pricing, so all of this is a no-op outside the schema-upgrade window.
    /// need_remove_expired_values / merge_may_reduce_rows exactly as the merge itself will compute them
    /// (MergeTask::ExecuteAndFinalizeHorizontalPart::prepare): a deduplicating or cleanup merge, a
    /// merge that removes expired TTL values, one that applies lightweight-delete masks or patch
    /// parts, or a non-Ordinary merging mode. All of these are knowable at selection time: deduplicate
    /// and cleanup come from the caller (an OPTIMIZE query or a replication log entry - background
    /// selection never sets them), the TTL state and delete masks from the source parts themselves.
    /// The TTL trigger compares the parts' part_min_ttl against the SAME time_of_merge the merge itself
    /// runs with (the selection time for a non-replicated merge, entry.create_time for a replicated one
    /// - see MergeMutateSelectedEntry::time_of_merge), not against the wall clock of this estimate: a
    /// merge that sits in the background queue while a TTL boundary passes must not execute as a
    /// row-reducing TTL merge that its reservation priced as an ordinary one. The one remaining
    /// deviation - the merge skips TTL removal while a ttl_merges_blocker is held - can only make the
    /// merge rebuild fewer projections than priced here, which is the safe direction for a reservation.
    /// need_remove_expired_values itself is computed before the expired columns above, which depend on it.

    const bool has_lightweight_delete = std::any_of(
        source_and_patch_parts.begin(), source_and_patch_parts.end(),
        [](const auto & part) { return part->hasLightweightDelete(); });

    const bool merge_may_reduce_rows = !future_part.parts.empty()
        && (deduplicate
            || cleanup
            || need_remove_expired_values
            || has_lightweight_delete
            || !future_part.patch_parts.empty()
            || merge_merging_params.mode != MergeTreeData::MergingParams::Ordinary);

    /// An over-approximation of `MergeTask::getRowsReduction` returning `OnlyDrops`: the conditions it checks
    /// that are knowable here. The rest (pending mutations, system columns of the source parts) can only turn
    /// the merge into one that rewrites rows, which is priced in any case.
    const bool merge_may_only_drop_rows = settings[MergeTreeSetting::merge_text_indexes_and_projections_on_delete_only_merges]
        && future_part.patch_parts.empty()
        && (merge_merging_params.mode == MergeTreeData::MergingParams::Ordinary
            || merge_merging_params.mode == MergeTreeData::MergingParams::Replacing
            || merge_merging_params.mode == MergeTreeData::MergingParams::Collapsing
            || merge_merging_params.mode == MergeTreeData::MergingParams::VersionedCollapsing);

    /// Missing-ness is probed under the source part's own name for the column (a pending rename target is
    /// stored - and read - under its old name, and is default-filled only for the rows of parts that lack
    /// that old name, exactly as the reader behaves). default_filled_columns keeps the OUTPUT names (it is
    /// matched against output_columns below), while default_filled_dynamic_columns keeps the source-view
    /// names: its only consumers are countOutputStreams / countRebuiltProjectionStreams, which probe the
    /// source parts through the translated column lists. With no pending renames the two spaces coincide.
    NameSet default_filled_columns;
    NameSet default_filled_dynamic_columns;
    for (const auto & column : output_columns)
    {
        const String & source_name = part_source_name(column.name);
        const bool missing_from_some_part = std::any_of(
            future_part.parts.begin(), future_part.parts.end(),
            [&](const auto & part) { return !parts_index.get(*part).tryGetColumn(source_name); });
        if (missing_from_some_part)
        {
            default_filled_columns.insert(column.name);
            if (column.type->hasDynamicStructure())
                default_filled_dynamic_columns.insert(source_name);
        }
    }
    for (const auto & name : patch_renamed_dynamic_targets)
        default_filled_dynamic_columns.insert(part_source_name(name));
    /// A due `TTL ... GROUP BY ... SET` assignment synthesizes the values of its target column from an
    /// arbitrary expression, so a dynamic-structure (JSON / Dynamic) target can get variants or paths - and
    /// physical substreams - that no source part stores, even though every source part stores the column
    /// with the merged type. The recorded source-substream union is then not an upper bound, so price such
    /// a column at its type's write-time capacity, like a default-filled dynamic column.
    if (need_remove_expired_values)
    {
        for (const auto & group_by_ttl : metadata_snapshot->getGroupByTTLs())
        {
            for (const auto & set_part : group_by_ttl.set_parts)
            {
                const auto target = output_columns.tryGetByName(set_part.column_name);
                if (target && target->type->hasDynamicStructure())
                    default_filled_dynamic_columns.insert(part_source_name(set_part.column_name));
            }
        }
    }

    /// A compact output part writes every column into one shared file, and its writer does not take the wide
    /// writer's per-stream adaptive decision; it is counted as a single stream here (for the marks and the
    /// vertical-merge checks), and its buffers are priced by compact_eager_buffers / compact_worst_case below.
    const auto output_stream_counts = future_part.part_format.part_type == MergeTreeDataPartType::Wide
        ? countOutputStreams(part_view_output_columns, source_and_patch_parts, settings, default_filled_dynamic_columns, parts_index)
        : WriterStreamCounts{.total = 1, .non_adaptive = 1, .proven_total = {}};
    const size_t output_streams = output_stream_counts.total;

    /// Fixed-size values synthesized for a missing column are output bytes just as much as values read
    /// from source parts. Include them while tightening the multipart ceiling, or a remote merge after
    /// ALTER ... ADD COLUMN can reach upload-buffer tiers that its admission reservation did not price.
    UInt64 default_filled_value_bytes = 0;
    UInt64 sum_rows = 0;
    for (const auto & part : future_part.parts)
        sum_rows += part->rows_count;
    for (const auto & column : output_columns)
    {
        if (default_filled_columns.contains(column.name) && column.type->haveMaximumSizeOfValue())
            default_filled_value_bytes
                += countRowsMissingColumn(future_part.parts, part_source_name(column.name)) * column.type->getMaximumSizeOfValueInMemory();
    }

    /// The same holds for the data a type conversion synthesizes for the rows of parts that store a column under
    /// an older type: a named `Tuple` that gained an element through a metadata-only `ALTER` writes the new
    /// element's defaults for every such row, while the part stores none of them (see countBytesGrownByTypeChange).
    for (const auto & column : output_columns)
        default_filled_value_bytes = saturatingAdd(
            default_filled_value_bytes, countBytesGrownByTypeChange(future_part.parts, part_source_name(column.name), *column.type));

    /// A column stored sparsely by a source part but densely by the merged part (for example, after
    /// `ratio_of_defaults_for_sparse_serialization` was raised) writes a full value for every default row,
    /// while the source part's uncompressed size only counts its offsets and non-default values. Price the
    /// densified rows like the synthesized defaults above, so the bound is shared by the multipart ceiling, the
    /// writer buffer growth and the compression scratch below (see countRowsDensifiedFromSparse). A densified row
    /// is the type default, so a variable-size type such as `String` is priced too (see densifiedDefaultValueSize).
    const double ratio_of_defaults_for_sparse = static_cast<double>(settings[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]);
    for (const auto & column : output_columns)
    {
        const UInt64 densified_rows
            = countRowsDensifiedFromSparse(future_part.parts, part_source_name(column.name), ratio_of_defaults_for_sparse);
        if (densified_rows == 0)
            continue;
        default_filled_value_bytes = saturatingAdd(
            default_filled_value_bytes, saturatingStreamsTimesBuffer(densified_rows, densifiedDefaultValueSize(*column.type)));
    }

    UInt64 multipart_written_bytes = sum_input_bytes_uncompressed;
    if (__builtin_add_overflow(multipart_written_bytes, default_filled_value_bytes, &multipart_written_bytes))
        multipart_written_bytes = std::numeric_limits<UInt64>::max();
    /// The uncompressed volume of the output blocks, including the synthesized values above. The writer computes
    /// the adaptive granularity from the output blocks, so the granule counts of the marks and the skip indexes
    /// follow this volume, not the source columns alone.
    const UInt64 output_uncompressed_bytes = multipart_written_bytes;

    /// Every writer stream is TWO buffer chains, not one: MergeTreeWriterStream eagerly creates the data
    /// chain (plain_file / compressor) AND the marks chain (marks_file / marks_compressor), and on object
    /// storage the marks file goes through its own writeFile call with its own multipart state
    /// (MergeTreeDataPartWriterCompact opens the same pair for its single data stream). The marks side is
    /// priced like the data side: eagerly allocated buffers per stream (below), a per-stream worst case
    /// through the multipart ceiling, and a data-volume bound - here the volume of marks the merge writes.
    /// One mark per granule per stream, and the number of granules the merged part writes follows the
    /// granularity settings the merge runs with (computeIndexGranularity: index_granularity rows, or fewer
    /// when index_granularity_bytes caps the granule's bytes), so the granule count is the larger of the two
    /// quotients over the merged volume. A compact part keeps every column's marks in one marks file, so its
    /// single stream carries one mark per column per granule - or, with write_marks_for_substreams_in_compact_parts
    /// (MergeTreeDataPartWriterCompact switches to per-substream marks when the mark type has substreams), one
    /// mark per substream per granule. The compact writer's marks follow ColumnsSubstreams, a per-column list
    /// in which a Nested offsets stream shared by sibling columns (share_nested_offsets) appears once per column,
    /// so the substreams are counted per column (countOutputStreams over each column alone, which never
    /// deduplicates a stream name across columns) and summed; that count can only over-count the compact
    /// writer's (the wide part's shared-data bucket count is not below the compact one by default), and is
    /// never below the column count. Marks are written uncompressed into the compressor (compress_marks)
    /// or straight into the file, so the uncompressed mark size bounds both.
    /// The granules follow `estimateOutputGranules`.
    const auto marks_bytes_for_stream = [&](UInt64 granules, size_t marks_per_granule)
    {
        return saturatingStreamsTimesBuffer(saturatingStreamsTimesBuffer(granules, MARK_BYTES_ON_DISK), marks_per_granule);
    };
    const bool output_is_compact = future_part.part_format.part_type != MergeTreeDataPartType::Wide;
    const UInt64 output_granules = estimateOutputGranules(sum_rows, output_uncompressed_bytes, settings);
    size_t output_marks_per_granule = 1;
    if (output_is_compact)
    {
        output_marks_per_granule = output_columns.size();
        if (settings[MergeTreeSetting::write_marks_for_substreams_in_compact_parts])
        {
            size_t output_compact_substreams = 0;
            for (const auto & column : part_view_output_columns)
                output_compact_substreams
                    += countOutputStreams({column}, source_and_patch_parts, settings, default_filled_dynamic_columns, parts_index).total;
            output_marks_per_granule = std::max(output_marks_per_granule, output_compact_substreams);
        }
    }
    const UInt64 output_marks_bytes_per_stream = marks_bytes_for_stream(output_granules, output_marks_per_granule);
    const UInt64 output_marks_bytes = saturatingStreamsTimesBuffer(output_marks_bytes_per_stream, output_streams);

    /// One output stream writes through a compressor block of max_compress_block_size and a file buffer the
    /// writer creates at that same size (the stream's own writeFile call), so its worst case is twice the
    /// block size plus the compressor's scratch buffer (see compression_scratch below).
    const CompressBlockSizeRange base_compress_block_sizes = resolve_compress_block_size_range(settings, output_columns, columns_description);
    const UInt64 base_max_compress_block_size = base_compress_block_sizes.max;
    const UInt64 base_min_compress_block_size = base_compress_block_sizes.min;

    /// The multipart writers receive the ENCODED stream, not the uncompressed values: every compressed block
    /// carries the codec header and a checksum, and a codec may expand incompressible data (CODEC(NONE)
    /// adds only the framing, LZ4 / ZSTD bounds add a fraction of the block on top). Replaying the multipart
    /// tiers from the uncompressed volume alone can miss a tier boundary the encoded file crosses, and the
    /// detached upload buffer of that tier is never priced. The expansion is bounded linearly in the block
    /// size between the overhead of a one-byte block and the overhead of a full block (the codec bounds are
    /// linear in the block size, or larger for small blocks only by a term that line already covers), and
    /// the CompressedWriteBuffer reserve is the larger of the codec's and the uncompressed codec's one.
    /// The number of blocks of a stream is bounded by one block per granule (the wide writer may cut a block
    /// at every granule boundary), one per full compressor buffer (at least the smallest block size any
    /// written column resolves to) and the final one.
    /// The codecs are the ones the streams are really written with: a column's own codec (an expanding one
    /// such as FPC can exceed the part codec's bound) is resolved like MergeTreeDataPartWriterOnDisk::getSubstreamCodec
    /// does, and the marks go through marks_compression_codec.
    const std::vector<CompressionCodecPtr> data_codecs = collectStreamCodecs(output_columns, *metadata_snapshot, part_codec, settings);
    const std::vector<CompressionCodecPtr> marks_codecs{
        CompressionCodecFactory::instance().get(settings[MergeTreeSetting::marks_compression_codec].value)};
    const auto encoded_written_bytes
        = [&](UInt64 written_bytes, UInt64 blocks, UInt64 compress_block_size, const std::vector<CompressionCodecPtr> & codecs) -> UInt64
    {
        const auto none_codec = CompressionCodecFactory::instance().get("NONE", {});
        const auto block_overhead = [&](UInt64 block_size) -> UInt64
        {
            const auto size = static_cast<UInt32>(std::min<UInt64>(block_size, std::numeric_limits<UInt32>::max() / 2));
            UInt32 reserve = none_codec->getCompressedReserveSize(size);
            for (const auto & codec : codecs)
                reserve = std::max(reserve, codec->getCompressedReserveSize(size));
            return reserve - size + sizeof(CityHash_v1_0_2::uint128);
        };
        const UInt64 fixed_overhead = block_overhead(1);
        const UInt64 full_block_overhead = std::max(fixed_overhead, block_overhead(compress_block_size));
        /// The part of the overhead that grows with the block size, applied to the whole volume.
        UInt64 proportional_overhead = 0;
        if (compress_block_size != 0)
        {
            const double overhead = std::ceil(
                static_cast<double>(written_bytes) * static_cast<double>(full_block_overhead - fixed_overhead)
                / static_cast<double>(compress_block_size));
            proportional_overhead = overhead >= static_cast<double>(std::numeric_limits<UInt64>::max())
                ? std::numeric_limits<UInt64>::max()
                : static_cast<UInt64>(overhead);
        }
        return saturatingAdd(
            saturatingAdd(written_bytes, proportional_overhead), saturatingStreamsTimesBuffer(blocks, fixed_overhead));
    };
    /// A compact part has one data file, but every column of a granule may be flushed through its own
    /// compressor (one per distinct codec), each of DBMS_DEFAULT_BUFFER_SIZE.
    {
        const UInt64 min_block_size = std::max<UInt64>(
            1, output_is_compact ? std::min<UInt64>(base_min_compress_block_size, DBMS_DEFAULT_BUFFER_SIZE) : base_min_compress_block_size);
        const size_t block_streams = output_is_compact ? std::max<size_t>(1, output_columns.size()) : output_streams;
        const UInt64 data_blocks = saturatingAdd(
            saturatingStreamsTimesBuffer(block_streams, saturatingAdd(output_granules, 1)), multipart_written_bytes / min_block_size);
        multipart_written_bytes = encoded_written_bytes(multipart_written_bytes, data_blocks, base_max_compress_block_size, data_codecs);
    }
    /// The marks file of a stream receives the marks through the marks compressor when compress_marks is on.
    const auto encoded_marks_bytes = [&](UInt64 marks_bytes, const MergeTreeSettings & writer_settings) -> UInt64
    {
        if (!writer_settings[MergeTreeSetting::compress_marks])
            return marks_bytes;
        const UInt64 marks_block_size = std::max<UInt64>(
            1, std::min<UInt64>(writer_settings[MergeTreeSetting::marks_compress_block_size], MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE));
        return encoded_written_bytes(marks_bytes, marks_bytes / marks_block_size + 1, marks_block_size, marks_codecs);
    };
    const UInt64 output_encoded_marks_bytes_per_stream = encoded_marks_bytes(output_marks_bytes_per_stream, settings);

    if (!remote_write_buffer_memories.empty())
    {
        remote_write_buffer_size = 0;
        for (const auto & remote_write_buffer_memory : remote_write_buffer_memories)
        {
            remote_write_buffer_size = std::max(
                remote_write_buffer_size,
                getMultipartUploadMemoryCeilingForWrittenBytes(remote_write_buffer_memory.memory, multipart_written_bytes));
        }
    }
    else if (guessed_s3_write_buffer_memory.has_value())
        remote_write_buffer_size = std::max<UInt64>(
            {S3::DEFAULT_MAX_SINGLE_PART_UPLOAD_SIZE,
             getMultipartUploadMemoryCeilingForWrittenBytes(*guessed_s3_write_buffer_memory, multipart_written_bytes),
             getMultipartUploadMemoryCeilingForWrittenBytes(*guessed_azure_write_buffer_memory, multipart_written_bytes)});

    /// The multipart ceiling of one marks file, from the marks bytes that file receives (the same
    /// written-bytes tiering as remote_write_buffer_size above, which prices the data files). Zero, like
    /// remote_write_buffer_size, when the output is not written through multipart upload buffers. Without
    /// adaptive write buffers the writer of a marks file starts from MARKS_FILE_BUFFER_SIZE, the buf_size the
    /// marks file is opened with, not from DBMS_DEFAULT_BUFFER_SIZE.
    /// A rebuilt projection replays its own marks volume (its granularity can differ from the table's).
    const auto marks_remote_write_buffer_size_for = [&](UInt64 marks_file_bytes) -> UInt64
    {
        UInt64 result = 0;
        if (!remote_write_buffer_memories.empty())
        {
            for (const auto & remote_write_buffer_memory : remote_write_buffer_memories)
                result = std::max(
                    result,
                    getMultipartUploadMemoryCeilingForWrittenBytes(
                        getMultipartUploadMemoryForBufferSize(remote_write_buffer_memory.memory, MergeTreeWriterStream::MARKS_FILE_BUFFER_SIZE),
                        marks_file_bytes));
        }
        else if (guessed_s3_write_buffer_memory.has_value())
            result = std::max<UInt64>(
                {S3::DEFAULT_MAX_SINGLE_PART_UPLOAD_SIZE,
                 getMultipartUploadMemoryCeilingForWrittenBytes(*guessed_s3_write_buffer_memory, marks_file_bytes),
                 getMultipartUploadMemoryCeilingForWrittenBytes(*guessed_azure_write_buffer_memory, marks_file_bytes)});
        return result;
    };

    /// A compressor holds a scratch buffer next to its block once it flushes a block that does not fit into
    /// what is left of its output buffer: CompressedWriteBuffer::nextImpl compresses directly into the output
    /// only when it has getCompressedReserveSize free bytes, which is always more than the block itself.
    /// A data file buffer has the size of the compressor block (or less on object storage), and the marks
    /// file buffer is much smaller than the marks block, so a full block always goes through the scratch
    /// buffer. It is a PODArray, so its capacity is rounded up to a power of two: a 1 MiB block keeps a
    /// 2 MiB scratch buffer alive until the stream is finalized. The reserve is the largest one of the codecs
    /// the streams are really written with (`data_codecs` or `marks_codecs`): a column's own codec can have a
    /// larger reserve than the part codec (`FPC` with a 2000000-byte block needs more than 2 MiB, so its scratch
    /// buffer is 4 MiB while an `LZ4` one is 2 MiB).
    const auto compression_scratch = [&](UInt64 compress_block_size, const std::vector<CompressionCodecPtr> & codecs) -> UInt64
    {
        const auto size = static_cast<UInt32>(compress_block_size);
        UInt32 reserve = 0;
        for (const auto & codec : codecs)
            reserve = std::max(reserve, codec->getCompressedReserveSize(size));
        return roundUpToPowerOfTwoOrZero(reserve);
    };

    /// Worst case: every stream allocates all of its buffers in full. A zero remote_write_buffer_size
    /// means the output is not written through multipart upload buffers (a local disk, a known remote disk
    /// without them, or a local pre-disk-selection guess), so the local per-stream size applies.
    /// However, only the compressor block and the file buffer are allocated eagerly (and they start at
    /// adaptive_write_buffer_initial_size when adaptive write buffers are active for this part). Object
    /// storage upload buffers - and the growth of adaptive buffers - only ever hold data that has already
    /// been written into them, so their total is bounded by the volume of data the merge writes. Bound it
    /// by the merged output volume, not by the compressed size of the source parts: a merge interleaves
    /// rows from several parts, and parts that each compressed very well on their own (for example even /
    /// odd primary keys with per-part constant values) can merge into a row order that compresses far
    /// worse, so the produced compressed output - which the multipart writers keep alive in their upload
    /// buffers - can be much larger than 2 * sum_input_bytes_compressed. The merged part never holds more
    /// uncompressed data than the merge reads from the source parts (a merge does not add rows, and
    /// dedup / cleanup / TTL only remove them; a dead dropped column is never written and the projection
    /// parts are priced separately, so their bytes rightly do not enter this bound), and its compressed
    /// size cannot exceed that uncompressed volume, so sum_input_bytes_uncompressed - accumulated over the
    /// columns actually read - is a sound upper bound on the produced compressed output for every column
    /// the merge reads (a default-filled column writes synthesized data the merge never read; it is
    /// priced separately below, see default_filled_term). Cap the
    /// data-dependent buffers at the compressed output in flight twice over (double buffering of uploads)
    /// plus one uncompressed working block per stream, all bounded by the uncompressed input volume.
    /// Without this cap a merge of tiny parts in a table with many columns on object storage would reserve
    /// gigabytes it can never touch, and concurrent merges would saturate the soft limit and starve each
    /// other for no reason.
    /// Which streams start at adaptive_write_buffer_initial_size is a PER-STREAM, PER-WRITER decision
    /// (MergeTreeDataPartWriterWide::addStreams): a stream is adaptive when the number of distinct streams
    /// the writer opens in the part reaches min_columns_to_activate_adaptive_write_buffer - the streams of
    /// THAT writer, so a vertical merge's gathering stage, which writes one column per writer, activates
    /// the count-based rule only for a column that alone has that many substreams - or when
    /// use_adaptive_write_buffer_for_dynamic_subcolumns is on and the substream is dynamic, regardless of
    /// the count. Price the two classes separately: charging a
    /// dynamic substream the full 2 * max_compress_block_size (as one shared per-stream size would) is the
    /// same over-reservation/starvation pattern the data-volume bounds unwind - a wide JSON / Dynamic merge
    /// has thousands of dynamic substreams whose eager buffers are 16 KiB, not megabytes - while charging a
    /// non-adaptive stream the adaptive initial size under-reserves its eagerly allocated full-size buffers.
    const UInt64 min_columns_for_adaptive = settings[MergeTreeSetting::min_columns_to_activate_adaptive_write_buffer];
    const bool adaptive_for_dynamic_subcolumns = settings[MergeTreeSetting::use_adaptive_write_buffer_for_dynamic_subcolumns];
    /// The buffers ONE stream allocates before any data flows through it: its compressor block, plus the
    /// file buffer its writer opens. On multipart object storage that file buffer does not start at the
    /// stream's own size: WriteBufferFromS3 / WriteBufferFromAzureBlobStorage cap their initial buffer at
    /// DBMS_DEFAULT_BUFFER_SIZE (their constructors hand min(buf_size, DBMS_DEFAULT_BUFFER_SIZE) to
    /// WriteBufferFromFileBase) and only grow it with the data written into it, so charging the full block
    /// size for it over-reserves every stream by (max_compress_block_size - 1 MiB) as soon as a background
    /// profile or a column-level override raises the block size above 1 MiB - on a wide object-storage
    /// merge enough to close the admission gate on merges that fit. A zero remote_write_buffer_size means
    /// the output is not written through such a writer at all (a local disk, a remote disk without multipart
    /// upload buffers such as HDFS or the Azure ADLS Gen2 endpoint, or the pre-disk-selection guess), and
    /// there the file buffer really is opened at the stream's full size.
    const auto eager_stream_buffers = [&](UInt64 compress_block_size)
    {
        const UInt64 file_buffer_size = remote_write_buffer_size != 0
            ? std::min<UInt64>(compress_block_size, DBMS_DEFAULT_BUFFER_SIZE)
            : compress_block_size;
        return compress_block_size + file_buffer_size;
    };
    /// The marks chain of ONE stream, allocated eagerly next to its data chain: the marks compressor
    /// block (marks_compress_block_size, created even when the marks are not compressed) and the marks
    /// file buffer, which MergeTreeWriterStream opens at a fixed small size regardless of the disk (a
    /// multipart writer caps its initial buffer at DBMS_DEFAULT_BUFFER_SIZE, which is larger). The marks
    /// compressor takes the same adaptive decision as the data compressor of its stream
    /// (query_write_settings.use_adaptive_write_buffer is passed to both), so an adaptive stream's marks
    /// block starts at adaptive_write_buffer_initial_size (capped by the marks block size) as well.
    /// On multipart object storage an adaptive stream's marks file does not start at the fixed small size
    /// either: S3ObjectStorage / AzureObjectStorage open the writer of an adaptive file at
    /// adaptive_write_buffer_initial_size instead of the caller's buf_size, and WriteBufferFromS3 /
    /// WriteBufferFromAzureBlobStorage cap that initial buffer at DBMS_DEFAULT_BUFFER_SIZE.
    const UInt64 marks_compress_block_size
        = std::min<UInt64>(settings[MergeTreeSetting::marks_compress_block_size], MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
    const auto marks_eager_buffers = [&](bool adaptive_stream)
    {
        const UInt64 adaptive_initial_buffer_size = std::min<UInt64>(
            settings[MergeTreeSetting::adaptive_write_buffer_initial_size], MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
        const UInt64 marks_block = adaptive_stream
            ? std::min<UInt64>(adaptive_initial_buffer_size, marks_compress_block_size)
            : marks_compress_block_size;
        const UInt64 marks_file_buffer = adaptive_stream && remote_write_buffer_size != 0
            ? std::min<UInt64>(adaptive_initial_buffer_size, DBMS_DEFAULT_BUFFER_SIZE)
            : MergeTreeWriterStream::MARKS_FILE_BUFFER_SIZE;
        return marks_block + marks_file_buffer;
    };
    /// Both chains of a non-adaptive stream, the footprint every stream priced outside the adaptive split
    /// (skip-index streams, delayed vertical streams) allocates eagerly.
    const auto eager_stream_buffers_with_marks = [&](UInt64 compress_block_size)
    {
        return eager_stream_buffers(compress_block_size) + marks_eager_buffers(/*adaptive_stream=*/ false);
    };
    /// The data chain of an adaptive stream starts at adaptive_write_buffer_initial_size, rounded up to one value
    /// of the stream's type (see largestFixedSizeSubstreamValue). The rounding is per substream: only a stream
    /// whose values are wider than the initial size starts larger, the other streams of the writer keep the
    /// configured size. So the eager price of an adaptive stream is the configured size, and every writer adds
    /// the excess of its own wide-valued streams (adaptive_wide_value_surcharge). Taking one size for all the
    /// streams - the largest value of any column or projection of the table - would charge a wide value of
    /// one column (or of a projection this merge does not even write) to every adaptive stream of the merge.
    /// The writer never starts a buffer above its own block size (`BufferWithOwnMemory::adaptiveBufferInitialSize`,
    /// the compressors of `MergeTreeWriterStream`), and a block size is clamped to `MAX_COMPRESS_BLOCK_SIZE`, so a
    /// larger setting (up to `INT64_MAX` is accepted) is priced at that bound instead of overflowing the products below.
    const UInt64 adaptive_initial_buffer_setting = std::min<UInt64>(
        settings[MergeTreeSetting::adaptive_write_buffer_initial_size], MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
    const UInt64 adaptive_eager_buffers_per_stream
        = eager_stream_buffers(adaptive_initial_buffer_setting) + marks_eager_buffers(/*adaptive_stream=*/ true);
    /// The extra eager buffers of the adaptive streams of a writer that writes `written_columns` whose values
    /// are wider than the adaptive initial size, on top of adaptive_eager_buffers_per_stream. A stream is charged
    /// here whether it ends up adaptive or not: a non-adaptive one is priced at the writer's largest block size,
    /// which already includes the rounding (see resolve_compress_block_size_range), so this can only over-price
    /// it, and only for a column with values wider than the initial size.
    const auto adaptive_wide_value_surcharge = [&](const NamesAndTypesList & written_columns) -> UInt64
    {
        const UInt64 configured_stream_buffers = eager_stream_buffers(adaptive_initial_buffer_setting);
        UInt64 result = 0;
        for (const auto & column : written_columns)
        {
            column.type->getDefaultSerialization()->enumerateStreams(
                [&](const ISerialization::SubstreamPath & substream_path)
                {
                    if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
                        return;
                    const auto & substream_type = substream_path.back().data.type;
                    if (!substream_type || !substream_type->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
                        return;
                    const UInt64 value_size = substream_type->getSizeOfValueInMemory();
                    if (value_size > adaptive_initial_buffer_setting)
                        result = saturatingAdd(result, eager_stream_buffers(value_size) - configured_stream_buffers);
                },
                column.type);
        }
        return result;
    };
    /// The count-based rule of MergeTreeDataPartWriterWide::addStreams compares the number of DISTINCT
    /// streams the writer opens in the part (streams_to_open_in_part) with
    /// min_columns_to_activate_adaptive_write_buffer - not the number of columns in its list: a single wide
    /// column with many substreams (a Map with many buckets, a deep Tuple / Nested) opens every one of them
    /// with the adaptive buffer once the threshold is reached, so keying the rule off the column count would
    /// price such a writer at full-size eager buffers per stream it never allocates - the
    /// over-reservation/starvation pattern this estimate unwinds. `counts.total` is that writer's deduplicated
    /// stream count, or an upper bound of it; the rule is applied only when it holds for the count the writer is
    /// proven to open (`proven_total`), otherwise the streams of a sparse / dense mix that the merged serialization
    /// does not write could switch the eager full-size buffers it does allocate to the adaptive price.
    /// The memory-ratio rule of the same function (writeBuffersWouldTakeSignificantMemory): every stream is
    /// adaptive when the writer's streams would preallocate two buffers of the stream's max_compress_block_size
    /// each, summing to at least max_memory_ratio_to_activate_adaptive_write_buffer of the server memory limit.
    /// The writer decides it per stream with the stream's own block size; it is assumed here only when it holds
    /// for the proven stream count and the smallest block size any written column of the writer resolves to
    /// (min_compress_block_size), which then makes it hold for every stream of the writer. Otherwise the streams
    /// stay priced as non-adaptive, the direction that can only over-reserve. Merges and mutations of replicated
    /// tables never use this rule (getWriteSettingsForMergeOrMutation turns it off so that replicas with
    /// different memory limits write byte-identical parts), so it is not assumed for them either.
    const bool ratio_rule_applies = future_part.parts.empty() || !future_part.parts.front()->storage.supportsReplication();
    const double max_memory_ratio_for_adaptive = ratio_rule_applies
        ? static_cast<double>(settings[MergeTreeSetting::max_memory_ratio_to_activate_adaptive_write_buffer])
        : 0.0;
    const Int64 server_memory_limit = total_memory_tracker.getHardLimit();
    const auto ratio_triggers_adaptive = [&](size_t streams, UInt64 min_compress_block_size)
    {
        if (max_memory_ratio_for_adaptive <= 0 || server_memory_limit <= 0)
            return false;
        const double preallocated = static_cast<double>(streams) * 2 * static_cast<double>(min_compress_block_size);
        return preallocated >= static_cast<double>(server_memory_limit) * max_memory_ratio_for_adaptive;
    };
    const auto non_adaptive_stream_count = [&](const WriterStreamCounts & counts, UInt64 min_compress_block_size) -> size_t
    {
        const size_t proven_streams = counts.proven_total.value_or(counts.total);
        if (min_columns_for_adaptive != 0 && proven_streams >= min_columns_for_adaptive)
            return 0;
        if (ratio_triggers_adaptive(proven_streams, min_compress_block_size))
            return 0;
        return adaptive_for_dynamic_subcolumns ? counts.non_adaptive : counts.total;
    };
    /// non_adaptive_compress_block_size is the writer's own max_compress_block_size: the parent table's for
    /// the base output, the projection's own for a rebuilt projection whose definition overrides it. The
    /// adaptive sizes are not per-writer - none of the settings behind them is allowed in a projection's
    /// WITH SETTINGS (see ALLOWED_PROJECTION_SETTINGS), so every writer resolves them from the table
    /// settings.
    const auto eager_write_buffers = [&](const WriterStreamCounts & counts,
                                         const NamesAndTypesList & written_columns,
                                         UInt64 non_adaptive_compress_block_size,
                                         UInt64 min_compress_block_size) -> UInt64
    {
        const size_t non_adaptive = non_adaptive_stream_count(counts, min_compress_block_size);
        const UInt64 non_adaptive_buffers
            = saturatingStreamsTimesBuffer(non_adaptive, eager_stream_buffers_with_marks(non_adaptive_compress_block_size));
        if (counts.total == non_adaptive)
            return non_adaptive_buffers;
        return saturatingAdd(
            saturatingAdd(non_adaptive_buffers, saturatingStreamsTimesBuffer(counts.total - non_adaptive, adaptive_eager_buffers_per_stream)),
            adaptive_wide_value_surcharge(written_columns));
    };

    /// The multipart ceiling alone is not a per-stream upper bound: the compressor block lives in
    /// addition to it. The stream's file buffer, however, is already inside the ceiling - the S3 / Azure
    /// writer's working buffer IS the multipart buffer currently being filled (WriteBufferFromS3 /
    /// WriteBufferFromAzureBlobStorage point their WriteBuffer at the multipart `memory`), and
    /// getMultipartUploadMemoryCeilingForWrittenBytes counts that live buffer inside the window. Adding
    /// the eager file-buffer term on top would double-count one remote buffer per stream - up to
    /// min(max_compress_block_size, DBMS_DEFAULT_BUFFER_SIZE), on a wide remote merge enough to close
    /// the admission gate on merges that fit.
    /// The add saturates: remote_write_buffer_size is MultipartUploadMemory::UNLIMITED (UInt64 max) for a
    /// disk that allows an unlimited number of in-flight upload parts, and wrapping it around to a tiny
    /// number here would turn the unbounded per-stream worst case into an under-reservation instead of
    /// letting the data-volume bound of the enclosing std::min govern the estimate.
    /// The marks chain adds its own worst case on top: on multipart storage the marks file's ceiling
    /// (sized by the marks it receives) plus the marks compressor block; on a local disk the marks block
    /// plus the marks file buffer.
    /// The multipart terms above are replayed from the write settings of the merge, but the wide writer
    /// decides where each stream's upload buffers start: MergeTreeDataPartWriterWide::addStreams overrides
    /// use_adaptive_write_buffer PER STREAM, so an adaptive stream starts both its data and its marks file
    /// from adaptive_write_buffer_initial_size, while a non-adaptive one starts its data file from its
    /// compressor block size (the buf_size MergeTreeWriterStream opens it with) and its marks file from
    /// MARKS_FILE_BUFFER_SIZE. Replay each stream from its real start when the destination disk is known;
    /// the pre-disk-selection guess keeps its worst case (`guessed_size`).
    /// The worst-case replay below is an upper bound that the data-volume bounds cap (see output_memory), so it
    /// takes one adaptive initial size for every stream: the largest value any writer of this merge can meet.
    const UInt64 adaptive_initial_size = [&]
    {
        UInt64 result = adaptive_initial_buffer_setting;
        for (const auto & column : output_columns)
            result = std::max(result, largestFixedSizeSubstreamValue(*column.type));
        for (const auto & projection : metadata_snapshot->getProjections())
            for (const auto & column : projection.metadata->getColumns().getAllPhysical())
                result = std::max(result, largestFixedSizeSubstreamValue(*column.type));
        return result;
    }();
    const auto stream_remote_write_buffer_size = [&](UInt64 buf_size, bool adaptive_stream, UInt64 written_bytes, UInt64 guessed_size) -> UInt64
    {
        if (remote_write_buffer_memories.empty())
            return guessed_size;
        UInt64 result = 0;
        for (const auto & remote_write_buffer_memory : remote_write_buffer_memories)
            result = std::max(
                result,
                getMultipartUploadMemoryCeilingForWrittenBytes(
                    getMultipartUploadMemoryForStream(remote_write_buffer_memory.memory, buf_size, adaptive_stream, adaptive_initial_size),
                    written_bytes));
        return result;
    };
    /// The marks compressor only writes when the marks are compressed; otherwise its block stays empty and
    /// it never needs a scratch buffer.
    const UInt64 marks_compression_scratch = settings[MergeTreeSetting::compress_marks] ? compression_scratch(marks_compress_block_size, marks_codecs) : 0;
    /// The scratch buffers the data-volume bounds must price: a scratch buffer is not an eager allocation,
    /// but it is not data held in an upload buffer either, so neither the eager term nor the in-flight
    /// allowance covers it. A stream allocates it on its first flush, sized for the block it flushes, so
    /// it is bounded both by the per-stream ceiling (compression_scratch of the full block) and by the
    /// data the stream writes: the reserve size of a block of y bytes is at most y plus the codec's
    /// overhead for a full block, and rounding up to a power of two less than doubles it. Summed over the
    /// streams, the second bound is twice the written volume plus twice the overhead per stream.
    const auto scratch_for_written_bytes = [&](size_t streams, UInt64 compress_block_size, UInt64 written_bytes,
                                               const std::vector<CompressionCodecPtr> & codecs) -> UInt64
    {
        UInt64 codec_reserve = compress_block_size;
        for (const auto & codec : codecs)
            codec_reserve = std::max<UInt64>(codec_reserve, codec->getCompressedReserveSize(static_cast<UInt32>(compress_block_size)));
        const UInt64 codec_overhead = codec_reserve - compress_block_size;
        return std::min(
            saturatingStreamsTimesBuffer(streams, compression_scratch(compress_block_size, codecs)),
            saturatingAdd(
                saturatingStreamsTimesBuffer(2, written_bytes),
                saturatingStreamsTimesBuffer(streams, 2 * codec_overhead)));
    };
    /// `marks_file_bytes` is the encoded marks volume of one marks file of the writer being priced.
    /// `with_marks_compressor` is false for a compact writer that does not compress its marks: unlike a wide
    /// stream, it does not create the marks compressor at all.
    const auto marks_worst_case_write_buffer_size = [&](bool adaptive_stream, UInt64 marks_file_bytes, bool with_marks_compressor) -> UInt64
    {
        const UInt64 marks_compressor_size = with_marks_compressor ? marks_compress_block_size + marks_compression_scratch : 0;
        if (remote_write_buffer_size == 0)
            return marks_compressor_size + MergeTreeWriterStream::MARKS_FILE_BUFFER_SIZE;
        return saturatingAdd(
            stream_remote_write_buffer_size(
                MergeTreeWriterStream::MARKS_FILE_BUFFER_SIZE, adaptive_stream, marks_file_bytes,
                marks_remote_write_buffer_size_for(marks_file_bytes)),
            marks_compressor_size);
    };
    const auto worst_case_write_buffer_size = [&](UInt64 max_compress_block_size, bool adaptive_stream, UInt64 marks_file_bytes)
    {
        const UInt64 data_worst_case = remote_write_buffer_size != 0
            ? saturatingAdd(
                stream_remote_write_buffer_size(max_compress_block_size, adaptive_stream, multipart_written_bytes, remote_write_buffer_size),
                max_compress_block_size + compression_scratch(max_compress_block_size, data_codecs))
            : 2 * max_compress_block_size + compression_scratch(max_compress_block_size, data_codecs);
        return saturatingAdd(data_worst_case, marks_worst_case_write_buffer_size(adaptive_stream, marks_file_bytes, /*with_marks_compressor=*/ true));
    };
    /// The worst case of a non-adaptive stream, also used where the adaptive split is not known.
    const UInt64 write_buffer_size
        = worst_case_write_buffer_size(base_max_compress_block_size, /*adaptive_stream=*/ false, output_encoded_marks_bytes_per_stream);
    const UInt64 adaptive_write_buffer_size
        = worst_case_write_buffer_size(base_max_compress_block_size, /*adaptive_stream=*/ true, output_encoded_marks_bytes_per_stream);
    /// The worst case of a wide writer's streams, split by the per-stream adaptive decision.
    const auto wide_worst_case
        = [&](const WriterStreamCounts & counts, UInt64 non_adaptive_size, UInt64 adaptive_size, UInt64 min_compress_block_size)
    {
        const size_t non_adaptive = non_adaptive_stream_count(counts, min_compress_block_size);
        return saturatingAdd(
            saturatingStreamsTimesBuffer(non_adaptive, non_adaptive_size),
            saturatingStreamsTimesBuffer(counts.total - non_adaptive, adaptive_size));
    };

    /// A compact part writer is not one stream of the wide writer's shape. Its single `data.bin` file
    /// buffer is opened at the writer's table-level `max_compress_block_size` - column-level overrides only
    /// affect the wide writer - while its compressors, one per distinct codec, are all created at the
    /// default `DBMS_DEFAULT_BUFFER_SIZE` (see countCompactWriterCompressors). Its marks chain is the same as
    /// a wide stream's.
    const auto resolve_compact_block_size = [&](const MergeTreeSettings & writer_settings)
    {
        UInt64 compact_block_size = writer_settings[MergeTreeSetting::max_compress_block_size];
        if (compact_block_size == 0)
            compact_block_size = context->getSettingsRef()[Setting::max_compress_block_size];
        return std::min<UInt64>(compact_block_size, MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
    };
    /// `MergeTreeDataPartWriterCompact` creates its marks compressor only when the marks are compressed, so
    /// `marks_compress_block_size` is not charged for a compact writer with `compress_marks` disabled.
    const auto compact_eager_buffers = [&](UInt64 compact_block_size, size_t compressors, bool marks_compressed)
    {
        const UInt64 file_buffer_size = remote_write_buffer_size != 0
            ? std::min<UInt64>(compact_block_size, DBMS_DEFAULT_BUFFER_SIZE)
            : compact_block_size;
        const UInt64 marks_buffers = marks_compressed
            ? marks_eager_buffers(/*adaptive_stream=*/ false)
            : MergeTreeWriterStream::MARKS_FILE_BUFFER_SIZE;
        return saturatingAdd(
            file_buffer_size + marks_buffers,
            saturatingStreamsTimesBuffer(compressors, DBMS_DEFAULT_BUFFER_SIZE));
    };
    const auto compact_worst_case = [&](UInt64 compact_block_size, size_t compressors, UInt64 marks_file_bytes, bool marks_compressed)
    {
        const UInt64 compressors_size
            = saturatingStreamsTimesBuffer(compressors, DBMS_DEFAULT_BUFFER_SIZE + compression_scratch(DBMS_DEFAULT_BUFFER_SIZE, data_codecs));
        /// The compact writer does not take the per-stream adaptive decision: its data file starts from
        /// compact_block_size, the buf_size it is opened with.
        const UInt64 data_worst_case = remote_write_buffer_size != 0
            ? saturatingAdd(
                stream_remote_write_buffer_size(compact_block_size, /*adaptive_stream=*/ false, multipart_written_bytes, remote_write_buffer_size),
                compressors_size)
            : saturatingAdd(compact_block_size, compressors_size);
        return saturatingAdd(data_worst_case, marks_worst_case_write_buffer_size(/*adaptive_stream=*/ false, marks_file_bytes, marks_compressed));
    };
    const UInt64 output_compact_block_size = resolve_compact_block_size(settings);
    const size_t output_compact_compressors = output_is_compact
        ? countCompactWriterCompressors(output_columns, *metadata_snapshot, part_codec, settings)
        : 0;

    const UInt64 output_worst_case = output_is_compact
        ? compact_worst_case(output_compact_block_size, output_compact_compressors, output_encoded_marks_bytes_per_stream, settings[MergeTreeSetting::compress_marks])
        : wide_worst_case(output_stream_counts, write_buffer_size, adaptive_write_buffer_size, base_min_compress_block_size);

    /// A stream whose data volume this estimate cannot derive from the source parts - a rebuilt projection,
    /// a variable-size DEFAULT-filled column, a delayed vertical stream - is priced at the buffers its
    /// writer allocates before any data flows through it, which is exactly eager_write_buffers above: the
    /// compressor block and the file buffer, at the stream's own write buffer size. That holds on multipart
    /// object storage too, because a stream's upload buffer STARTS at that same size and only grows with the
    /// data written into it (see remote_write_buffer_size above): the writer pins neither the full multipart
    /// ceiling (~100 GiB with default S3 settings, unbounded when in-flight parts are unlimited) nor even
    /// the allocation policy's first-part size (32 MiB on S3, 100 MiB on Azure by default). Charging either
    /// of them per stream is over-reservation, and over-reservation on unknowable-volume streams is a proven
    /// CI starvation regression: priced at the ceiling, a TTL merge of a 2-row table came to 200.09 GiB
    /// (two ceiling-priced streams) and was rejected by the admission gate for the whole 300 s window of
    /// 03365_column_ttl_should_rebuild_skp_idx_and_proj - concurrent merges always held some reservation, so
    /// it never ran and the column TTL never took effect. The growth of such a stream past its eager buffers
    /// is real data the reactive background_memory_tracker sees as it materializes, so under-pricing it here
    /// degrades to master's purely reactive behavior for that stream instead of blocking all progress.

    /// The input-volume bound holds only for data the merge actually READS. A column filled for the rows
    /// of parts that predate its ALTER ... ADD COLUMN (default_filled_columns above) is synthesized by
    /// IMergeTreeReader::fillMissingColumns / evaluateMissingDefaults - from the type's default values,
    /// or from an explicit DEFAULT expression when the metadata has one - not read: a default such as
    /// repeat(toString(k), 1000) writes orders of magnitude more bytes than the
    /// merge reads, so capping its upload buffers by the input volume would under-reserve the writer's
    /// real footprint on object storage. Price the synthesized volume instead: a fixed-size type writes
    /// exactly rows * value size, so 3x that volume (the same in-flight allowance as the base bound) is
    /// sound for it; a variable-size type's default expression is arbitrary, so its streams are priced at
    /// their eager write buffers with the growth left to the reactive tracker (see the unknowable-volume
    /// pricing above - the multipart alternatives are a proven starvation regression). A column present in only SOME
    /// parts is synthesized for the OTHER parts' rows alone, so only those rows are priced here
    /// (countRowsMissingColumn): the rows of the parts that do store the column are read, and their written
    /// bytes are already inside sum_input_bytes_uncompressed. The term also carries the default rows of
    /// sparse source columns that the merge writes densely (see countRowsDensifiedFromSparse). Outside the
    /// ADD COLUMN ... DEFAULT upgrade window and sparse-to-dense merges the extra term is zero.
    /// The eager write buffers of the default-filled streams themselves are NOT added here: the
    /// default-filled columns stay in output_columns, so every bound this term is added to already prices
    /// them exactly once - the horizontal base term through output_stream_counts, the vertical bound
    /// through its merging / gathering / delayed terms. Charging them again would double the eager side
    /// for the ADD COLUMN ... DEFAULT path - on a wide JSON / Dynamic default enough to saturate
    /// merges_mutations_memory_usage_soft_limit and reject background merges that fit, the same
    /// over-reservation/starvation pattern the rest of this estimate unwinds.
    const UInt64 default_filled_term = saturatingStreamsTimesBuffer(3, default_filled_value_bytes);

    /// The marks the merge writes are data the marks-side upload buffers hold just like the data side
    /// holds the column data, with the same in-flight allowance.
    const UInt64 output_marks_term = saturatingStreamsTimesBuffer(3, output_marks_bytes);

    const UInt64 output_eager_write_buffers = output_is_compact
        ? compact_eager_buffers(output_compact_block_size, output_compact_compressors, settings[MergeTreeSetting::compress_marks])
        : eager_write_buffers(output_stream_counts, part_view_output_columns, base_max_compress_block_size, base_min_compress_block_size);
    /// The data every stream writes is bounded by what the merge reads plus the synthesized fixed-size
    /// defaults; the marks are written by every stream's marks compressor (a single one for a compact part).
    const UInt64 output_written_bytes = saturatingAdd(sum_input_bytes_uncompressed, default_filled_value_bytes);
    const auto scratch_for_streams = [&](size_t data_compressors, UInt64 data_block_size, size_t marks_streams)
    {
        return saturatingAdd(
            scratch_for_written_bytes(data_compressors, data_block_size, output_written_bytes, data_codecs),
            settings[MergeTreeSetting::compress_marks]
                ? scratch_for_written_bytes(marks_streams, marks_compress_block_size, output_marks_bytes, marks_codecs)
                : 0);
    };
    const UInt64 output_scratch = output_is_compact
        ? scratch_for_streams(output_compact_compressors, DBMS_DEFAULT_BUFFER_SIZE, 1)
        : scratch_for_streams(output_stream_counts.total, base_max_compress_block_size, output_stream_counts.total);
    const UInt64 output_data_bound = saturatingAdd(
        saturatingAdd(
            saturatingAdd(saturatingAdd(output_eager_write_buffers, saturatingStreamsTimesBuffer(3, sum_input_bytes_uncompressed)), default_filled_term),
            output_scratch),
        output_marks_term);

    UInt64 output_memory = std::min(output_worst_case, output_data_bound);

    /// Both bounds above assume every output stream's buffers are alive at once, which is only true for a
    /// HORIZONTAL merge. A vertical merge writes the merging (key) columns in its horizontal stage and then
    /// gathers the remaining columns ONE AT A TIME (MergeTask::VerticalMergeStage); on parallel-write
    /// (object) storage up to max_merge_delayed_streams_for_parallel_write finished column streams are kept
    /// alive with delayed finalization, each holding no more than its unflushed remnant, and everything
    /// else is already finalized. Pricing all streams as concurrent is a proven starvation regression for
    /// big wide-table merges: a 19-part merge of test.hits_s3 was priced above the whole
    /// merges_mutations_memory_usage_soft_limit (3x its uncompressed volume > 14.41 GiB) while actually
    /// using ~139 MiB, and its reservation closed the admission gate for every other merge on the server
    /// for the minutes it ran (04492_schedule_merge_retry_on_busy_pool timed out waiting for a manual
    /// merge). Mirror MergeTask::ExecuteAndFinalizeHorizontalPart::chooseMergeAlgorithm conservatively:
    /// any case that is not certainly vertical (TTL, cleanup, deduplication, non-Wide output, compact
    /// sources when not allowed, unsupported merging mode, activation thresholds) keeps the horizontal
    /// pricing, which can only over-reserve. For a certainly-vertical merge, price the streams that are
    /// actually alive at once: the merging columns (fully concurrent in the horizontal stage), the single
    /// widest gathering column, and the delayed remnants.
    ///
    /// The mirror is deliberately stricter than chooseMergeAlgorithm, which no longer forces Horizontal for
    /// a cleanup merge, and whose canVerticalTTLDelete accepts a lightweight delete and every mode that
    /// supports a vertical merge: such merges may run vertically and are still priced horizontally here.
    ///
    /// A TTL merge is not horizontal by itself: chooseMergeAlgorithm forces Horizontal for
    /// need_remove_expired_values only when MergeTask::canVerticalTTLDelete is false, so an Ordinary
    /// rows-TTL (or rows-WHERE-TTL) merge under vertical_merge_optimize_ttl_delete still gathers its
    /// columns one at a time and must not be priced at the full horizontal footprint - that is the same
    /// starvation pattern as above, and a rows-TTL merge of a big wide table on object storage is exactly
    /// where it hurts. Mirror canVerticalTTLDelete conservatively: everything it rejects (a GROUP BY TTL,
    /// a column TTL, a rows TTL that reads an expired column - only `TTLTransform`, after the merge, fills
    /// the columns no source part stores) keeps the horizontal pricing, and so do a lightweight delete and
    /// a non-Ordinary mode, which it accepts, and a `TTLDrop` merge of a table with a rows TTL, which
    /// chooseMergeAlgorithm forces to Horizontal - again the over-reserving direction.
    const auto ttl_reads_expired_column = [&](const TTLDescription & ttl_description)
    {
        const auto is_expired = [&](const NameAndTypePair & column)
        {
            return Nested::tryGetColumnNameInStorage(column.name, expired_columns).has_value();
        };
        return std::ranges::any_of(ttl_description.expression_columns, is_expired)
            || std::ranges::any_of(ttl_description.where_expression_columns, is_expired);
    };
    const bool can_vertical_ttl_delete = !future_part.parts.empty()
        && merge_merging_params.mode == MergeTreeData::MergingParams::Ordinary
        && settings[MergeTreeSetting::vertical_merge_optimize_ttl_delete]
        && !metadata_snapshot->hasAnyGroupByTTL()
        && !metadata_snapshot->hasAnyColumnTTL()
        && !has_lightweight_delete
        && (metadata_snapshot->hasRowsTTL() || metadata_snapshot->hasAnyRowsWhereTTL())
        && !(metadata_snapshot->hasRowsTTL() && ttl_reads_expired_column(metadata_snapshot->getRowsTTL()))
        && std::ranges::none_of(metadata_snapshot->getRowsWhereTTLs(), ttl_reads_expired_column)
        && !(future_part.merge_type == MergeType::TTLDrop && metadata_snapshot->hasRowsTTL());

    /// With share_nested_offsets, chooseMergeAlgorithm forces Horizontal when a source part or a patch
    /// stores a `Nested` array member as another type (storesNestedMemberAsNonArray in MergeTask.cpp): the
    /// array sizes of a member converted on read are validated against its siblings in one block. Mirror it
    /// conservatively: the column is probed under both its output name and its source-part name, and a
    /// member the merge's alter conversions drop is not skipped - both can only keep the horizontal pricing.
    const bool stores_nested_member_as_non_array = settings[MergeTreeSetting::share_nested_offsets]
        && std::ranges::any_of(output_columns, [&](const NameAndTypePair & column)
        {
            if (!isArray(column.type) || Nested::splitName(column.name).second.empty())
                return false;
            return std::ranges::any_of(source_and_patch_parts, [&](const auto & part)
            {
                auto & part_index = parts_index.get(*part);
                for (const auto * name : {&column.name, &part_source_name(column.name)})
                {
                    const auto * part_column = part_index.tryGetColumn(*name);
                    if (part_column && !isArray(part_column->type))
                        return true;
                }
                return false;
            });
        });

    if (!future_part.parts.empty()
        && future_part.part_format.part_type == MergeTreeDataPartType::Wide
        && future_part.part_format.storage_type == MergeTreeDataPartStorageType::Full
        && settings[MergeTreeSetting::enable_vertical_merge_algorithm] != 0
        && !deduplicate
        && !cleanup
        && (!need_remove_expired_values || can_vertical_ttl_delete)
        && !stores_nested_member_as_non_array
        && future_part.parts.size() <= RowSourcePart::MAX_PARTS)
    {
        const auto & merging_params = merge_merging_params;
        const bool is_supported_mode = merging_params.mode == MergeTreeData::MergingParams::Ordinary
            || merging_params.mode == MergeTreeData::MergingParams::Collapsing
            || merging_params.mode == MergeTreeData::MergingParams::Replacing
            || merging_params.mode == MergeTreeData::MergingParams::VersionedCollapsing;

        bool sources_allow_vertical = settings[MergeTreeSetting::allow_vertical_merges_from_compact_to_wide_parts]
            || std::all_of(future_part.parts.begin(), future_part.parts.end(),
                [](const auto & part) { return part->getType() == MergeTreeDataPartType::Wide; });

        UInt64 sum_bytes_uncompressed = 0;
        for (const auto & part : future_part.parts)
            sum_bytes_uncompressed += part->getTotalColumnsSize().data_uncompressed;

        if (is_supported_mode && sources_allow_vertical
            && sum_rows >= settings[MergeTreeSetting::vertical_merge_algorithm_min_rows_to_activate]
            && sum_bytes_uncompressed >= settings[MergeTreeSetting::vertical_merge_algorithm_min_bytes_to_activate])
        {
            /// The merging (horizontal-stage) columns, mirroring extractMergingAndGatheringColumns as an
            /// over-approximation: every skip-index column and every projection's required columns join it
            /// (MergeTask adds only non-excluded indexes and the projections it actually rebuilds), and the
            /// min-max index columns join when the merge may reduce rows. Over-classifying a column as
            /// merging prices it fully concurrent - the over-reserving, safe direction - and shrinks the
            /// gathering set, which can only make the activation check below stricter than the merge's own.
            NameSet merging_names;
            const auto physical_names = output_columns.getNameSet();
            const auto insert_storage_name = [&](const String & name)
            {
                /// A required name may not resolve to a written column at all: a projection or a skip
                /// index can reference a column this merge does not write - a fully expired TTL column
                /// with no default was erased from output_columns above (its files are gone from every
                /// source part, see 04492_projection_ttl_default_divergence). A column the merge does not
                /// write cannot be classified as merging or gathering, so skip it instead of throwing.
                if (const auto storage_name = Nested::tryGetColumnNameInStorage(name, physical_names))
                    merging_names.insert(*storage_name);
            };
            for (const auto & name : metadata_snapshot->getColumnsRequiredForSortingKey())
                insert_storage_name(name);
            /// The sign, is_deleted and version columns can be subcolumns. MergeTask then reads the subcolumn in the
            /// horizontal stage and can still gather the column that stores it; pricing that whole column as merging
            /// can only over-reserve.
            for (const auto * name : {&merging_params.sign_column, &merging_params.is_deleted_column, &merging_params.version_column})
                if (!name->empty())
                    insert_storage_name(*name);
            for (const auto & index : metadata_snapshot->getSecondaryIndices())
                for (const auto & name : index.expression->getRequiredColumns())
                    insert_storage_name(name);
            for (const auto & projection : metadata_snapshot->getProjections())
                for (const auto & name : projection.getRequiredColumns())
                    insert_storage_name(name);
            if (merge_may_reduce_rows)
                for (const auto & name : metadata_snapshot->getColumnsRequiredForPartitionKey())
                    insert_storage_name(name);
            /// A vertical TTL-delete merge evaluates the TTL step in the horizontal stage, so
            /// extractMergingAndGatheringColumns pulls every column the rows, rows-WHERE, move and
            /// recompression TTL expressions read into the merging set (MergeTask.cpp, the
            /// canVerticalTTLDelete branch). Mirror it, or those columns would be priced as gathered one
            /// at a time while the merge keeps them all alive.
            if (need_remove_expired_values && can_vertical_ttl_delete)
            {
                const auto insert_ttl_expression_columns = [&](const TTLDescription & ttl_description)
                {
                    for (const auto & column : ttl_description.expression_columns)
                        insert_storage_name(column.name);
                    for (const auto & column : ttl_description.where_expression_columns)
                        insert_storage_name(column.name);
                };
                if (metadata_snapshot->hasRowsTTL())
                    insert_ttl_expression_columns(metadata_snapshot->getRowsTTL());
                for (const auto & rows_where_ttl : metadata_snapshot->getRowsWhereTTLs())
                    insert_ttl_expression_columns(rows_where_ttl);
                for (const auto & move_ttl : metadata_snapshot->getMoveTTLs())
                    insert_ttl_expression_columns(move_ttl);
                for (const auto & recompression_ttl : metadata_snapshot->getRecompressionTTLs())
                    insert_ttl_expression_columns(recompression_ttl);
            }
            if (merging_names.empty() && !output_columns.empty())
                merging_names.insert(output_columns.front().name);
            /// The persisted block columns can be merged in the horizontal stage (need_block_number_in_merge);
            /// classify them as merging - the over-reserving, safe direction for two single-stream columns.
            merging_names.insert(BlockNumberColumn::name);
            merging_names.insert(BlockOffsetColumn::name);

            NamesAndTypesList merging_columns;
            NamesAndTypesList gathering_columns;
            for (const auto & column : output_columns)
            {
                if (merging_names.contains(column.name))
                    merging_columns.push_back(column);
                else
                    gathering_columns.push_back(column);
            }

            if (gathering_columns.size() >= settings[MergeTreeSetting::vertical_merge_algorithm_min_columns_to_activate])
            {
                const NamesAndTypesList part_view_merging_columns = part_source_view(merging_columns);
                const auto merging_stream_counts
                    = countOutputStreams(part_view_merging_columns, source_and_patch_parts, settings, default_filled_dynamic_columns, parts_index);

                /// The eager buffers are priced per WRITER, mirroring how a vertical merge writes: the
                /// horizontal stage's writer opens only the merging columns' streams (so the count-based
                /// adaptive rule sees their stream count, not the whole part's), and each gathering column
                /// is written by its own single-column writer, whose stream count is that one column's -
                /// take the most expensive single gathering writer, since only one gathers at a time.
                std::vector<size_t> gathering_column_streams;
                gathering_column_streams.reserve(gathering_columns.size());
                size_t max_gathering_column_streams = 0;
                UInt64 max_gathering_column_eager_buffers = 0;
                UInt64 max_gathering_column_uncompressed = 0;
                for (const auto & column : gathering_columns)
                {
                    const NamesAndTypesList single_column{NameAndTypePair(part_source_name(column.name), column.type)};
                    const auto column_stream_counts
                        = countOutputStreams(single_column, source_and_patch_parts, settings, default_filled_dynamic_columns, parts_index);
                    gathering_column_streams.push_back(column_stream_counts.total);
                    max_gathering_column_streams = std::max(max_gathering_column_streams, column_stream_counts.total);
                    max_gathering_column_eager_buffers
                        = std::max(
                            max_gathering_column_eager_buffers,
                            eager_write_buffers(column_stream_counts, single_column, base_max_compress_block_size, base_min_compress_block_size));

                    UInt64 column_uncompressed = 0;
                    for (const auto & part : source_and_patch_parts)
                        column_uncompressed += partReadBytes(*part, single_column, parts_index).data_uncompressed;
                    max_gathering_column_uncompressed = std::max(max_gathering_column_uncompressed, column_uncompressed);
                }

                UInt64 merging_uncompressed = 0;
                for (const auto & part : source_and_patch_parts)
                    merging_uncompressed += partReadBytes(*part, part_view_merging_columns, parts_index).data_uncompressed;

                /// Exactly the condition MergeTask keeps delayed per-column writers under: it asks the
                /// destination part storage for supportParallelWrite(), NOT whether the disk has multipart
                /// upload buffers. The two differ on the Azure ADLS Gen2 endpoint, which advertises parallel
                /// write while its writer has no multipart buffers (getWriteBufferMemory returns nothing),
                /// so gating on remote_write_buffer_size would price zero delayed streams for a vertical
                /// merge that really keeps up to max_merge_delayed_streams_for_parallel_write of them alive.
                /// The limit counts column WRITERS, not streams: MergeTask::finalizeVerticalMergeForOneColumn
                /// keeps one MergedColumnOnlyOutputStream per gathered column in delayed_streams, and each of
                /// them keeps all the streams of its column (a Tuple of 16 elements keeps 16 compressors) until
                /// it is finished. Which columns are delayed at the same time depends on the gathering order,
                /// so take the columns with the most streams - the direction that can only over-price.
                UInt64 delayed_streams = 0;
                if (output_supports_parallel_write)
                {
                    const size_t delayed_writers = std::min<UInt64>(
                        gathering_column_streams.size(), settings[MergeTreeSetting::max_merge_delayed_streams_for_parallel_write]);
                    std::partial_sort(
                        gathering_column_streams.begin(),
                        gathering_column_streams.begin() + delayed_writers,
                        gathering_column_streams.end(),
                        std::greater<>());
                    for (size_t i = 0; i < delayed_writers; ++i)
                        delayed_streams += gathering_column_streams[i];
                }
                const UInt64 alive_streams = merging_stream_counts.total + max_gathering_column_streams + delayed_streams;

                const UInt64 vertical_worst_case = saturatingStreamsTimesBuffer(alive_streams, write_buffer_size);
                /// A delayed stream's adaptivity is not attributable (any of the gathering columns' streams
                /// can be the ones kept alive), so its eager buffers are priced at the full non-adaptive
                /// size - the direction that can only over-price, and bounded by the streams of
                /// max_merge_delayed_streams_for_parallel_write column writers.
                const UInt64 vertical_data_bound = saturatingAdd(
                    eager_write_buffers(merging_stream_counts, part_view_merging_columns, base_max_compress_block_size, base_min_compress_block_size)
                        + max_gathering_column_eager_buffers
                        + saturatingStreamsTimesBuffer(delayed_streams, eager_stream_buffers_with_marks(base_max_compress_block_size))
                        + 3 * (merging_uncompressed + max_gathering_column_uncompressed)
                        + default_filled_term,
                    /// The marks of the streams alive at once, with the same in-flight allowance, and the
                    /// scratch buffers of those streams (a delayed writer keeps its scratch buffers until it
                    /// is finished), bounded by the volume of the whole merge.
                    saturatingAdd(
                        saturatingStreamsTimesBuffer(3, saturatingStreamsTimesBuffer(output_marks_bytes_per_stream, alive_streams)),
                        scratch_for_streams(alive_streams, base_max_compress_block_size, alive_streams)));

                /// The horizontal bounds are not kept in this min: they take the adaptive-write-buffer decision for
                /// the whole part's stream count, while a vertical merge takes it per writer. A part that crosses
                /// min_columns_to_activate_adaptive_write_buffer as a whole can have a gathering column below it
                /// (a wide Tuple), whose writer opens all its streams with full-size buffers, so the horizontal
                /// price is not an upper bound for the vertical writers.
                output_memory = std::min(vertical_worst_case, vertical_data_bound);

                /// The same holds for the readers: a vertical merge reads the merging columns (and the
                /// lightweight-delete mask) in its horizontal stage, then reads one gathering column at a time
                /// from every source part. Price the merging reader set plus twice the most expensive gathering
                /// column (a remote prefetch can keep the readers of the next column alive), with the patch
                /// readers whole, as the horizontal pricing does. Both stages are summed, although the merging
                /// readers are released before the gathering stage: that can only over-price.
                NamesAndTypesList part_view_merging_read_columns = part_view_merging_columns;
                part_view_merging_read_columns.emplace_back(RowExistsColumn::name, RowExistsColumn::type);
                UInt64 max_gathering_column_reader_memory = 0;
                for (const auto & column : gathering_columns)
                {
                    const NamesAndTypesList single_column{NameAndTypePair(part_source_name(column.name), column.type)};
                    max_gathering_column_reader_memory = std::max(max_gathering_column_reader_memory, base_reader_memory(single_column));
                }
                const UInt64 vertical_input_memory = saturatingAdd(
                    saturatingAdd(base_reader_memory(part_view_merging_read_columns), patch_input_memory),
                    saturatingStreamsTimesBuffer(2, max_gathering_column_reader_memory));
                /// A column missing from some source part is filled from its default expression, and the reader
                /// of its stage also reads every column that expression depends on (`injectRequiredColumns` in
                /// `getReadTaskColumnsForMerge`), which the single-column reader sets above do not count. The
                /// horizontal reader set reads all physical columns, so keep it when such an expression refers to
                /// any identifier.
                const bool reads_default_dependencies = std::ranges::any_of(output_columns, [&](const NameAndTypePair & column)
                {
                    if (!default_filled_columns.contains(column.name))
                        return false;
                    const auto * column_desc = columns_description.tryGet(column.name);
                    if (!column_desc || !column_desc->default_desc.expression)
                        return false;
                    IdentifierNameSet dependencies;
                    column_desc->default_desc.expression->collectIdentifierNames(dependencies);
                    return !dependencies.empty();
                });
                if (!reads_default_dependencies)
                    input_memory = std::min(input_memory, vertical_input_memory);
            }
        }
    }

    /// The data-column streams above are not the only writers held by a merge. `MergedBlockOutputStream`
    /// also creates a `MergeTreeIndexWriterStream` for every non-text skip-index substream, and keeps it
    /// open for the entire merge, including the vertical gathering stage. Their upload buffers grow only
    /// with serialized index data and are covered reactively; reserve the compressor and file buffers they
    /// allocate eagerly - a MergeTreeWriterStream each, with the data and the marks chain - so a table with
    /// many skip indexes cannot bypass the admission gate altogether.
    /// An index stream is opened at the writer's table-level max_compress_block_size
    /// (MergeTreeDataPartWriterOnDisk::initSkipIndices): column-level overrides do not apply to it, so
    /// resolve it like the compact writer's data file, not as the maximum over the written columns.
    const UInt64 skip_index_block_size = resolve_compact_block_size(settings);
    const size_t skip_index_streams = countMaterializedSkipIndexStreams(metadata_snapshot, settings, context);
    output_memory = saturatingAdd(
        output_memory,
        saturatingStreamsTimesBuffer(skip_index_streams, eager_stream_buffers_with_marks(skip_index_block_size)));
    /// With packing enabled, the in-memory accumulators of those substreams come on top of their buffers.
    /// Patch parts rewrite the indexed values but store no skip indexes of their own, so including them
    /// disables the cap by the source parts' index bytes for a merge that applies patches.
    const SkipIndexWriteEstimate skip_index_writes = estimateSkipIndexWrites(
        metadata_snapshot, settings, context, source_and_patch_parts, output_uncompressed_bytes, output_granules, skip_index_block_size);
    output_memory = saturatingAdd(output_memory, skip_index_writes.packed_accumulators);

    /// The primary index is one more writer chain held for the whole merge: `MergedBlockOutputStream`
    /// rewrites the primary key, and `MergeTreeDataPartWriterOnDisk::initPrimaryIndex` opens the `primary`
    /// file at `DBMS_DEFAULT_BUFFER_SIZE` (a multipart writer caps its initial buffer at the same size), plus
    /// a compressor of `primary_key_compress_block_size` when `compress_primary_key` is enabled. Its data is
    /// one key per granule, so only the eagerly allocated buffers are reserved, as for the skip indexes.
    const auto primary_index_eager_buffers = [&](const StorageMetadataPtr & writer_metadata, const MergeTreeSettings & writer_settings) -> UInt64
    {
        if (!writer_metadata->hasPrimaryKey())
            return 0;
        UInt64 buffers = DBMS_DEFAULT_BUFFER_SIZE;
        if (writer_settings[MergeTreeSetting::compress_primary_key])
            buffers += std::min<UInt64>(writer_settings[MergeTreeSetting::primary_key_compress_block_size], MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
        return buffers;
    };
    output_memory = saturatingAdd(output_memory, primary_index_eager_buffers(metadata_snapshot, settings));

    /// The spill budget `max_bytes_to_buffer_for_packed_part` is not a hard bound of a `PackedFilesWriter`
    /// archive: the last chunk of every file still being written cannot be moved out of memory
    /// (`PackedFilesWriter::spillIfNeeded`), and each such chunk grows up to `PackedFilesWriter::MAX_CHUNK_SIZE`.
    /// Spilling also starts only past the budget, after one more chunk is allocated. So an archive with a budget
    /// holds at most the budget plus one maximal chunk per file open at once (a data and a marks file per stream,
    /// the same for each skip index stream, and the primary index), plus one more chunk.
    const auto packed_archive_files = [](size_t writer_streams, size_t skip_index_writer_streams) -> UInt64
    {
        return saturatingAdd(
            saturatingAdd(saturatingStreamsTimesBuffer(writer_streams, 2), saturatingStreamsTimesBuffer(skip_index_writer_streams, 2)), 2);
    };
    const auto packed_archive_cap = [&](UInt64 max_bytes_to_buffer, size_t writer_streams, size_t skip_index_writer_streams) -> UInt64
    {
        const UInt64 open_files = packed_archive_files(writer_streams, skip_index_writer_streams);
        return saturatingAdd(max_bytes_to_buffer, saturatingStreamsTimesBuffer(saturatingAdd(open_files, 1), PackedFilesWriter::MAX_CHUNK_SIZE));
    };
    /// `PackedFilesWriter::Data` keeps a file in chunks that double from `PackedFilesWriter::INITIAL_CHUNK_SIZE` up to
    /// `PackedFilesWriter::MAX_CHUNK_SIZE`, and the unused tail of the last chunk stays allocated until the archive is
    /// destroyed: a file just above 65280 bytes holds 130816. A file of N bytes holds less than
    /// 2 * N + INITIAL_CHUNK_SIZE: while the chunks double, the last one is at most the sum of the previous ones plus
    /// INITIAL_CHUNK_SIZE, and afterwards its unused tail is below MAX_CHUNK_SIZE, which the file already exceeds. The
    /// small metadata files of the part (`checksums.txt`, `columns.txt`, ...) take a first chunk each as well.
    constexpr UInt64 packed_archive_metadata_files = 16;
    const auto packed_archive_capacity = [&](UInt64 file_bytes, size_t writer_streams, size_t skip_index_writer_streams) -> UInt64
    {
        const UInt64 files = saturatingAdd(packed_archive_files(writer_streams, skip_index_writer_streams), packed_archive_metadata_files);
        return saturatingAdd(
            saturatingStreamsTimesBuffer(file_bytes, 2), saturatingStreamsTimesBuffer(files, PackedFilesWriter::INITIAL_CHUNK_SIZE));
    };

    /// A packed output part does not stream its files out: `DataPartStorageOnDiskPacked::writeFile` routes them
    /// into `PackedFilesWriter`, which keeps the encoded contents of every file until the part is finalized,
    /// moving the largest ones to temporary files only past `max_bytes_to_buffer_for_packed_part` (0 means no
    /// limit). That archive grows with the part, so the per-stream bounds above do not cover it: price the
    /// encoded data and marks the merge writes, and the serialized skip indexes, which the archive holds as well,
    /// at the capacity of their chunks (packed_archive_capacity), capped by what the spill budget really bounds
    /// (packed_archive_cap).
    if (future_part.part_format.storage_type == MergeTreeDataPartStorageType::Packed)
    {
        UInt64 packed_archive_bytes = packed_archive_capacity(
            saturatingAdd(
                saturatingAdd(multipart_written_bytes, saturatingStreamsTimesBuffer(output_encoded_marks_bytes_per_stream, output_streams)),
                skip_index_writes.serialized_bytes),
            output_streams,
            skip_index_streams);
        if (const UInt64 max_bytes_to_buffer = settings[MergeTreeSetting::max_bytes_to_buffer_for_packed_part]; max_bytes_to_buffer != 0)
            packed_archive_bytes = std::min(packed_archive_bytes, packed_archive_cap(max_bytes_to_buffer, output_streams, skip_index_streams));
        output_memory = saturatingAdd(output_memory, packed_archive_bytes);
    }

    /// Projections: the merge also reads and writes projection parts, and none of that IO flows through
    /// the base parts' readers and writers priced above. Mirror the decision made in
    /// MergeTask::ExecuteAndFinalizeHorizontalPart::prepareProjectionsToMergeAndRebuild:
    ///  - a non-Ordinary merge (Replacing, Summing, ...) under the throw / drop
    ///    deduplicate_merge_projection_mode does not process projections at all;
    ///  - a merge that may reduce rows REBUILDS every projection from the merged rows regardless of
    ///    whether the source parts already have it, unless the mode is IGNORE and the projection is not a
    ///    special (parent-offset / block-number / block-offset) one. This is exactly the
    ///    merge_may_reduce_rows branch of prepareProjectionsToMergeAndRebuild, so a patch part that adds a
    ///    new JSON path or expands a projection expression is priced as a rebuild, not as a merge of the
    ///    stale source projection parts;
    ///  - a projection that requires an expired column (absent from every source part with no default
    ///    expression) is likewise rebuilt regardless of whether the source parts have it;
    ///  - otherwise, when every source part has the projection, the projection parts are merged by a
    ///    nested MergeTask over exactly those parts with the projection's own metadata
    ///    (MergeProjectionsStage::prepareProjections builds the very same FutureMergedMutatedPart), so
    ///    price that nested merge with this same estimate, recursively - a projection has no projections
    ///    of its own, so the recursion is one level deep;
    ///  - when some or all source parts lack the projection, the merge rebuilds it from the merged rows
    ///    only for commit-order projections (which are never written on insert), when every source part
    ///    lacking a loaded projection part has it on disk but not loaded, and under
    ///    materialize_projections_on_merge, and drops it from the result otherwise.
    /// A rebuild does not read the existing projection parts: it recalculates the projection from rows
    /// already flowing through the merge, writes temporary projection parts (one temp-part writer at a
    /// time per projection, see writeTempProjectionPart) and then merges the temporary parts back
    /// (MergeProjectionPartsTask, which merges up to max_parts_to_merge_in_one_level of them at once), so
    /// price one set of writer streams plus a read-back that can hold that many reader-buffer sets. For a
    /// table without projections all of this adds exactly nothing.
    /// The projections are processed one at a time, so their IO is priced at the largest single footprint,
    /// not the sum: MergeProjectionsStage::executeStep runs one nested merge (of the existing projection
    /// parts, or of the temporary parts of a rebuilt projection) at a time and moves on only after it has
    /// finished, releasing the finished nested task (and the buffers its writer still holds, such as the
    /// compressors of a compact writer) before starting the next one, and the temporary parts of rebuilt
    /// projections are written one after another (writeTempProjectionPart), each writer finalized before
    /// the next one is created.
    UInt64 projection_memory = 0;
    const auto projection_mode = settings[MergeTreeSetting::deduplicate_merge_projection_mode];
    const bool merge_processes_projections = !future_part.parts.empty()
        && (merge_merging_params.mode == MergeTreeData::MergingParams::Ordinary
            || (projection_mode != DeduplicateMergeProjectionMode::THROW && projection_mode != DeduplicateMergeProjectionMode::DROP));
    if (merge_processes_projections)
    {
        /// Both projection paths resolve their own settings and part formats from the settings snapshot the
        /// merge runs with - the very snapshot this estimate is priced against, frozen at selection time -
        /// so hold it as a shared pointer for the calls below. Resolving them from the live table settings
        /// instead would reintroduce the selection-vs-execution drift the snapshot exists to remove: a
        /// concurrent ALTER ... MODIFY SETTING would change the projection writer's buffers or its
        /// wide-part decision after the admission gate already accepted the merge at the old price.
        const MergeTreeSettingsPtr base_settings = std::make_shared<const MergeTreeSettings>(settings);

        /// An expired column (absent from every source part with no default expression, the full
        /// expired_columns set computed above) makes the merge rebuild every projection that requires it,
        /// again before checking whether the source parts have the projection.
        for (const auto & projection : metadata_snapshot->getProjections())
        {
            /// A special (parent-offset / block-number / block-offset) projection is rebuilt by a
            /// row-reducing merge even under the IGNORE mode; a plain one is rebuilt only when the mode is
            /// not IGNORE. A projection requiring an expired column is likewise rebuilt before the source
            /// parts are checked for it - mirroring prepareProjectionsToMergeAndRebuild exactly.
            const bool is_special_projection
                = projection.with_parent_part_offset || projection.with_block_number || projection.with_block_offset;
            const auto & required_columns = projection.getRequiredColumns();
            const bool some_source_column_expired = std::any_of(
                required_columns.begin(), required_columns.end(),
                [&](const String & name) { return expired_columns.contains(name); });
            const bool rebuild_regardless_of_presence
                = (merge_may_reduce_rows && (projection_mode != DeduplicateMergeProjectionMode::IGNORE || is_special_projection))
                || (some_source_column_expired && projection_mode != DeduplicateMergeProjectionMode::IGNORE);

            /// A row-reducing merge that only drops rows (`MergeTask::RowsReduction::OnlyDrops`) merges the existing
            /// parts of a `_parent_part_offset` projection instead of rebuilding it, filtering out the rows of the
            /// dropped parent rows (`can_merge_with_drops` in prepareProjectionsToMergeAndRebuild). The existing
            /// projection parts keep their own format (a `Wide` one forces a `Wide` result), so that merge can need
            /// much more memory than a rebuild into small temporary parts. Whether the merge only drops rows
            /// depends on state known only at merge time (pending mutations, the source parts' system columns), so
            /// over-approximate it here and price both paths, taking the larger one.
            const bool may_merge_with_drops = merge_may_reduce_rows
                && merge_may_only_drop_rows
                && projection.with_parent_part_offset
                && !projection.with_block_number
                && !projection.with_block_offset
                && !projection.where_clause_ast
                && !some_source_column_expired
                && metadata_snapshot->hasSortingKey();

            /// An existing projection part may lack a column the current projection metadata expects (an
            /// ALIAS selected by the projection re-pointed by ALTER): the merge rebuilds the projection
            /// from the parent rows rather than bake stale defaults into the merged part - the same check
            /// as prepareProjectionsToMergeAndRebuild, where a parent TABLE column the parent part also
            /// lacks is a legitimate late-add and does not count.
            const auto projection_columns = projection.metadata->getColumns().getAllPhysical();
            bool projection_part_misses_column = false;

            MergeTreeData::DataPartsVector projection_parts;
            size_t parts_with_unloaded_projection = 0;
            for (const auto & part : future_part.parts)
            {
                auto it = part->getProjectionParts().find(projection.name);
                if (it != part->getProjectionParts().end() && !it->second->is_broken)
                {
                    for (const auto & column : projection_columns)
                    {
                        if (!it->second->tryGetColumn(column.name)
                            && (part->tryGetColumn(part_source_name(column.name))
                                || !columns_description.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column.name)))
                        {
                            projection_part_misses_column = true;
                            break;
                        }
                    }

                    projection_parts.push_back(it->second);
                }
                else if (part->hasUnloadedProjection(projection.name))
                    ++parts_with_unloaded_projection;
            }

            /// Decide, exactly as the merge will, whether this projection is merged from the existing
            /// projection parts, rebuilt from the merged rows, or dropped from the result.
            bool rebuild_projection = rebuild_regardless_of_presence;
            if (!rebuild_regardless_of_presence)
            {
                if (projection_part_misses_column && projection_mode != DeduplicateMergeProjectionMode::IGNORE)
                {
                    rebuild_projection = true;
                }
                else if (projection_parts.size() != future_part.parts.size())
                {
                    /// Both commit-order projections rebuild here, mirroring
                    /// prepareProjectionsToMergeAndRebuild: a `_block_offset` one joined `_block_number`
                    /// in d673d9e5a6e ("Introduce Invalidated System Columns"), because a merge
                    /// invalidates `_block_offset` and the projection has to be recalculated from the
                    /// merged rows rather than merged from stale per-part offsets. A projection that every
                    /// source part has either loaded or on disk but not loaded (a part fetched before the
                    /// ALTER ... ADD PROJECTION was applied locally) is rebuilt as well, whatever
                    /// materialize_projections_on_merge is.
                    const bool every_part_has_projection_on_disk = parts_with_unloaded_projection != 0
                        && projection_parts.size() + parts_with_unloaded_projection == future_part.parts.size();
                    if (projection.with_block_number || projection.with_block_offset || every_part_has_projection_on_disk
                        || settings[MergeTreeSetting::materialize_projections_on_merge])
                        rebuild_projection = true;
                    else
                        continue; /// Dropped from the merged part - no IO.
                }
            }

            /// A projection is written with its OWN effective MergeTree settings: a projection definition
            /// may override writer settings with WITH SETTINGS (max_compress_block_size, the wide-part
            /// thresholds, the sparse-serialization ratio - see ALLOWED_PROJECTION_SETTINGS), and every
            /// projection writer resolves them through getSettings(&projection.settings_changes), exactly
            /// as writeProjectionPartImpl does. Pricing both projection paths from the parent table's
            /// settings would under-reserve a projection that raises max_compress_block_size - its writer
            /// allocates bigger eager buffers per stream than the reservation accounts for, so the
            /// admission gate would admit more concurrent merges than the reservation bounds. Without a
            /// WITH SETTINGS clause the changes are empty and this resolves to the table settings.
            const auto projection_settings_holder = projection.settings_changes.empty()
                ? nullptr
                : future_part.parts.front()->storage.applySettingsChanges(base_settings, &projection.settings_changes);
            const MergeTreeSettings & projection_settings
                = projection_settings_holder ? *projection_settings_holder : settings;

            /// Mirrors prepareProjectionsToMergeAndRebuild under `can_merge_with_drops`: the existing parts are
            /// merged only when every source part has the projection and none of them misses a column.
            const bool also_price_merge_with_drops = rebuild_projection && may_merge_with_drops
                && !projection_part_misses_column && projection_parts.size() == future_part.parts.size();

            if (!rebuild_projection || also_price_merge_with_drops)
            {
                FutureMergedMutatedPart projection_future_part;
                projection_future_part.assign(std::move(projection_parts), /*patch_parts_=*/ {}, &projection, base_settings);
                /// A projection part is never subject to a pending on-fly rename (renaming a column used
                /// in a projection is forbidden, and the nested merge runs over the projection's own
                /// columns), so the recursion needs no mutations snapshot. The nested merge does not run with
                /// the table's merging params either: MergeProjectionsStage::prepareProjections merges an
                /// aggregate projection with Aggregating and any other one with Ordinary, whatever the table's
                /// mode is - and an aggregate projection merge is never vertical.
                MergeTreeData::MergingParams projection_merging_params;
                projection_merging_params.mode = projection.type == ProjectionDescription::Type::Aggregate
                    ? MergeTreeData::MergingParams::Aggregating
                    : MergeTreeData::MergingParams::Ordinary;
                /// A merge with drops filters the projection rows by their parent rows and is always horizontal:
                /// passing `deduplicate` makes the nested estimate price the horizontal algorithm.
                projection_memory = std::max(projection_memory, estimateNeededMemoryForMergeImpl(
                    projection_future_part,
                    projection.metadata,
                    context,
                    projection_settings,
                    /*mutations_snapshot=*/ nullptr,
                    time_of_merge,
                    output_on_remote_disk,
                    remote_write_buffer_memories,
                    deduplicate || also_price_merge_with_drops,
                    cleanup,
                    &projection_merging_params,
                    &part_codec));
            }
            if (rebuild_projection)
            {
                /// The temporary parts are written into the result part's own storage, so they share the
                /// destination disk's write buffer sizing and are read back from that same disk. The rebuilt
                /// projection is recalculated from the merged base rows, so a semi-structured (JSON / Dynamic)
                /// projection column materializes real dynamic substreams (writeTempProjectionPart writes one
                /// stream per substream); count them with countRebuiltProjectionStreams rather than the default
                /// serialization, which would collapse such a column to a single stream and undersize the
                /// reservation.
                const auto projection_column_list = projection.sample_block.getNamesAndTypesList();
                const auto projection_stream_counts = countRebuiltProjectionStreams(
                    part_source_view(projection_column_list), source_and_patch_parts, projection_settings, default_filled_dynamic_columns, parts_index);
                const WriterStreamCounts & projection_wide_stream_counts = projection_stream_counts.wide;

                /// The temp-part writer's per-stream buffers are sized by the projection's own
                /// max_compress_block_size and by the projection columns' own column-level overrides
                /// (the projection metadata carries them), not by the parent table's.
                const CompressBlockSizeRange projection_compress_block_sizes = resolve_compress_block_size_range(
                    projection_settings, projection_column_list, projection.metadata->getColumns());
                const UInt64 projection_max_compress_block_size = projection_compress_block_sizes.max;
                const UInt64 projection_min_compress_block_size = projection_compress_block_sizes.min;
                /// A temporary projection part is written as Wide only when it is big enough:
                /// writeTempProjectionPart passes the projected block's size to choosePartFormat, which picks
                /// Compact below min_bytes_for_wide_part (default 10 MiB) / min_rows_for_wide_part, and a merge
                /// output part's level always clears min_level_for_wide_part. A Compact temp part writes every
                /// column through ONE shared writer buffer, and MergeProjectionPartsTask reads it back through
                /// ONE shared reader buffer per part - not one per substream. Pricing a per-substream stream
                /// count for a Compact temp part would over-reserve by orders of magnitude on a semi-structured
                /// projection and serialize background merges, the very starvation this estimate avoids on the
                /// base path. Estimate the projected data volume from the projection's own columns in the source
                /// parts (whole part size for a compact part, whose per-column sizes are not tracked) and let
                /// choosePartFormat decide the format exactly as the merge will, honoring any per-projection
                /// wide-part settings. An expression that expands bytes per row can push a small input over the
                /// wide threshold; underestimating the projected size here can only misclassify a Wide temp part
                /// as Compact, which merely weakens throttling of concurrent merges (a single merge is always
                /// admitted), the safe direction. writeTempProjectionPart formats the temporary part after
                /// patches are applied to the merged rows, so include the patch parts (the same patched input
                /// set the stream count above uses): a patch that inflates a projected column can push the real
                /// temp part over min_bytes_for_wide_part, and counting the patch bytes here lets them
                /// participate in the Wide-vs-Compact decision. Patch parts update EXISTING rows and never add
                /// any, so the rebuilt rows are the base parts' rows alone, and a part that does not physically
                /// store any projection-required column contributes no projected bytes at all: a patch on an
                /// unrelated column, or an old part predating an ALTER ... ADD COLUMN ... DEFAULT the projection
                /// reads, must not flip a genuinely Compact rebuild to Wide with bytes the temp part never
                /// writes. A projection may require a SUBCOLUMN (SELECT json.a ORDER BY json.a): the merge
                /// normalizes such a name through getColumnNameInStorage and reads only that subcolumn's
                /// streams, but columns_sizes is keyed by the storage column, so getColumnSize returns nothing
                /// for it - price it the way the read path does (MergeTreeBlockReadUtils), through
                /// getSubcolumnSize, or the whole (possibly huge) parent column would stand in for a tiny
                /// subcolumn. The whole-part size stands in only for a part that DOES store a required column
                /// but tracks no per-column sizes at all (a Compact part, whose each_columns_size is left
                /// empty) - an over-approximation bounded by bytes that part really stores. Rows of parts that lack a
                /// required column get it synthesized from its default: a fixed-size type writes exactly
                /// (rows of those parts alone, see countRowsMissingColumn) * value size, so add that - the
                /// rows of the parts that do store it are already counted through their own projected column
                /// bytes above; a variable-size default's volume is unknowable, so its
                /// streams stay priced at their eager write buffers below with the growth left to the reactive
                /// tracker - the same accounting as the base path's default_filled_term.
                UInt64 projection_uncompressed_bytes = 0;
                UInt64 projection_rows = 0;
                for (const auto & part : future_part.parts)
                    projection_rows += part->rows_count;
                for (const auto & part : source_and_patch_parts)
                {
                    UInt64 part_projection_bytes = 0;
                    bool part_stores_required_column = false;
                    /// The stored columns go through partReadBytes, which also counts the offsets they share
                    /// with a dropped Nested sibling (see partReadBytes).
                    NamesAndTypesList part_required_columns;
                    for (const auto & required_column : required_columns)
                    {
                        const String & required_source_name = part_source_name(required_column);
                        const auto part_column = part->tryGetColumn(required_source_name);
                        if (!part_column)
                            continue;
                        part_stores_required_column = true;
                        if (part_column->isSubcolumn())
                            part_projection_bytes += part->getSubcolumnSize(required_source_name).data_uncompressed;
                        else
                            part_required_columns.emplace_back(part_column->getNameInStorage(), part_column->getTypeInStorage());
                    }
                    if (part->getType() == MergeTreeDataPartType::Wide && !part_required_columns.empty())
                        part_projection_bytes += partReadBytes(*part, part_required_columns, parts_index).data_uncompressed;
                    if (part_stores_required_column && part->getColumnSizes()->empty())
                        part_projection_bytes = part->getBytesUncompressedOnDisk();
                    projection_uncompressed_bytes += part_projection_bytes;
                }
                for (const auto & required_column : required_columns)
                {
                    const UInt64 missing_rows = countRowsMissingColumn(future_part.parts, part_source_name(required_column));
                    if (missing_rows == 0)
                        continue;
                    /// A rebuilt projection can require an input that is NOT a physical table column, and
                    /// the merge synthesizes it for the rows of every part that does not store it just the
                    /// same: a commit-order projection requires the persisted `_block_number` /
                    /// `_block_offset` virtuals, which parts written before those settings were enabled do
                    /// not store (they are in output_columns, appended above, not in the metadata's
                    /// columns), and a projection can require a SUBCOLUMN (SELECT json.a), which
                    /// AllPhysical alone does not resolve either. Leaving those out would keep
                    /// projection_uncompressed_bytes below the volume the rebuild really writes - one value
                    /// per merged row - and could misclassify the temporary parts as Compact, shrinking both
                    /// the writer and the read-back term for the path the merge actually executes.
                    auto column = columns_description.tryGetColumn(
                        GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns(), required_column);
                    if (!column)
                        column = output_columns.tryGetByName(required_column);
                    if (column && column->type->haveMaximumSizeOfValue())
                        projection_uncompressed_bytes += missing_rows * column->type->getMaximumSizeOfValueInMemory();
                }

                /// A required column that a source part stores under an older type is converted by the reader
                /// before the projection is calculated, and the conversion can synthesize data the part does not
                /// store, the same way as for the base part (see countBytesGrownByTypeChange).
                for (const auto & required_column : required_columns)
                {
                    auto column = columns_description.tryGetColumn(
                        GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns(), required_column);
                    if (!column)
                        column = output_columns.tryGetByName(required_column);
                    if (!column)
                        continue;
                    projection_uncompressed_bytes = saturatingAdd(
                        projection_uncompressed_bytes,
                        countBytesGrownByTypeChange(future_part.parts, part_source_name(required_column), *column->type));
                }

                /// A required column stored sparsely by a source part can be written densely by the rebuilt
                /// projection: `writeProjectionPartImpl` chooses the serialization kind with the projection's own
                /// `ratio_of_defaults_for_sparse_serialization`, which can differ from the table's. The sparse
                /// source volume counts only the offsets and the non-default values, so price the densified rows
                /// the same way as for the base part (see countRowsDensifiedFromSparse and densifiedDefaultValueSize).
                const double projection_ratio_of_defaults_for_sparse
                    = static_cast<double>(projection_settings[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]);
                for (const auto & required_column : required_columns)
                {
                    auto column = columns_description.tryGetColumn(
                        GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns(), required_column);
                    if (!column)
                        column = output_columns.tryGetByName(required_column);
                    if (!column)
                        continue;
                    const UInt64 densified_rows = countRowsDensifiedFromSparse(
                        future_part.parts, part_source_name(required_column), projection_ratio_of_defaults_for_sparse);
                    if (densified_rows == 0)
                        continue;
                    projection_uncompressed_bytes = saturatingAdd(
                        projection_uncompressed_bytes,
                        saturatingStreamsTimesBuffer(densified_rows, densifiedDefaultValueSize(*column->type)));
                }

                /// `parse` removes `_part_offset` from required_columns for projections that store it as
                /// `_parent_part_offset`, but `calculate` synthesizes one UInt64 for every rebuilt row.
                /// Account for that generated column even though it is not read from source parts.
                if (projection.with_parent_part_offset)
                    projection_uncompressed_bytes += projection_rows * sizeof(UInt64);

                /// One rebuild does NOT write one temporary part: MergeTask squashes the calculated
                /// projection blocks (min_insert_block_size_rows / min_insert_block_size_bytes, see
                /// ExecuteAndFinalizeHorizontalPart::calculateProjectionForBlock) and calls
                /// writeTempProjectionPart once per squashed chunk, so writeProjectionPartImpl runs
                /// choosePartFormat on THAT chunk's own bytes and rows. Deciding the format from the whole
                /// rebuilt volume would price a rebuild that flushes into many small chunks - a low
                /// min_insert_block_size_rows / min_insert_block_size_bytes - as a set of Wide temp parts
                /// while every one of them is really written Compact through a single shared stream, and on a
                /// semi-structured (JSON / Dynamic) projection that is the per-substream over-reservation
                /// that saturates merges_mutations_memory_usage_soft_limit and starves concurrent merges (it
                /// is multiplied by max_parts_to_merge_in_one_level in the read-back term below). Size one
                /// chunk instead: the projected volume scaled down to whichever squash threshold the flush
                /// hits first, both thresholds honoring 0 as "no limit". A chunk can overshoot its threshold
                /// by the last block added to the accumulator, so a genuinely Wide chunk can still be priced
                /// as Compact right at the boundary - the same safe direction the projected volume itself is
                /// approximated in (a single merge is always admitted; the growth is data the reactive
                /// background_memory_tracker sees).
                UInt64 projection_chunk_bytes = projection_uncompressed_bytes;
                UInt64 projection_chunk_rows = projection_rows;
                const auto scale_chunk_down = [&](UInt64 numerator, UInt64 denominator)
                {
                    projection_chunk_bytes = static_cast<UInt64>(
                        static_cast<double>(projection_chunk_bytes) * static_cast<double>(numerator) / static_cast<double>(denominator));
                    projection_chunk_rows = static_cast<UInt64>(
                        static_cast<double>(projection_chunk_rows) * static_cast<double>(numerator) / static_cast<double>(denominator));
                };
                const auto & query_settings = context->getSettingsRef();
                const UInt64 min_insert_block_size_rows = query_settings[Setting::min_insert_block_size_rows];
                const UInt64 min_insert_block_size_bytes = query_settings[Setting::min_insert_block_size_bytes];
                if (min_insert_block_size_rows != 0 && projection_chunk_rows > min_insert_block_size_rows)
                    scale_chunk_down(min_insert_block_size_rows, projection_chunk_rows);
                if (min_insert_block_size_bytes != 0 && projection_chunk_bytes > min_insert_block_size_bytes)
                    scale_chunk_down(min_insert_block_size_bytes, projection_chunk_bytes);

                const auto temp_projection_format = future_part.parts.front()->storage.choosePartFormat(
                    projection_chunk_bytes, projection_chunk_rows, future_part.part_info.level, &projection, base_settings);
                const bool temp_projection_is_compact = temp_projection_format.part_type == MergeTreeDataPartType::Compact;
                const size_t projection_streams = temp_projection_is_compact ? 1 : projection_wide_stream_counts.total;

                /// The read-back stage does NOT keep the temporary parts' format: MergeProjectionPartsTask
                /// batches up to max_parts_to_merge_in_one_level of them into a nested
                /// FutureMergedMutatedPart, whose assign re-runs choosePartFormat on the batch's summed
                /// uncompressed bytes and rows - and repeats per level until a single projection part
                /// remains. A rebuild that flushed many Compact chunks (the chunk-sized decision above)
                /// therefore still merges them into a Wide projection part once the total volume clears the
                /// wide-part thresholds, and that read-back writer allocates per-substream buffers the
                /// temp-part format says nothing about. Decide the final part's format from the whole
                /// rebuilt volume - the very sum the last assign sees. The source-derived volume proxy can
                /// misclassify in either direction like the temp-part decision above, and in the same safe
                /// ways: toward Wide only bounded by the data-proportional term below, toward Compact only
                /// weakening the throttling of concurrent merges.
                const auto read_back_projection_format = future_part.parts.front()->storage.choosePartFormat(
                    projection_uncompressed_bytes, projection_rows, 1, &projection, base_settings);
                const bool read_back_projection_is_compact
                    = read_back_projection_format.part_type == MergeTreeDataPartType::Compact;
                const size_t read_back_streams = read_back_projection_is_compact ? 1 : projection_wide_stream_counts.total;

                /// The temp-part writers (one at a time, during the horizontal stage) and the read-back
                /// merges (one nested merge at a time, in MergeProjectionsStage after every temporary part
                /// is flushed) never write concurrently, so the writer-side terms take the max over the two
                /// formats, not their sum.
                const size_t projection_writer_streams = std::max(projection_streams, read_back_streams);

                /// The rebuild writes the projected rows twice (the temporary parts, then the read-back merge
                /// into the final projection part), so its data-dependent buffers are bounded by twice the
                /// projected volume with the same 3x in-flight allowance as the base output, plus the
                /// eager per-stream write buffers every writer allocates regardless of volume. A projection
                /// expression is not size-monotone (repeat(...), JSON / array construction can expand the
                /// bytes per row, an aggregate projection can materialize states larger than the raw input),
                /// so the source-derived projected volume can undershoot for a data-expanding projection; that
                /// growth is real data the reactive background_memory_tracker sees as it materializes. The
                /// alternative - pricing every rebuilt-projection stream at the full multipart ceiling - is a
                /// proven CI starvation regression: a TTL merge of a 2-row table with one projection was
                /// priced at 200.09 GiB (two Wide temp-part streams at the ~100 GiB default S3 ceiling) and
                /// rejected by the admission gate for the whole 300 s window of
                /// 03365_column_ttl_should_rebuild_skp_idx_and_proj, because concurrent merges always held
                /// some reservation, so the column TTL never took effect.
                ///
                /// The read-back stage (MergeProjectionPartsTask) does not merge the temporary parts one at a
                /// time: it merges up to max_parts_to_merge_in_one_level of them in a single nested merge, so
                /// it can hold that many reader-buffer sets open at once. A rebuild that squashes into more
                /// than one temporary part therefore reads back through several readers simultaneously; size
                /// the read-back for that worst case rather than a single reader set.
                /// The temporary parts are read back from the destination disk, whose cache state is not
                /// resolvable here (only whether it is remote), so price a remote read-back at the
                /// cache-promoted buffer size - the same size the readers get on a cache-backed disk, and
                /// identical to the plain one under default settings. The read-back readers belong to the
                /// table, whose settings `settings` are here.
                const UInt64 projection_read_buffer_size = output_on_remote_disk
                    ? saturatingStreamsTimesBuffer(remote_read_buffers_per_stream, merge_read_buffer_size_on_cached_disk)
                    : local_read_buffer_size;
                /// A Compact projection part is written by the compact writer (see compact_eager_buffers above),
                /// with the projection's own table-level block size and the codecs of the projection columns.
                const UInt64 projection_compact_block_size = resolve_compact_block_size(projection_settings);
                const size_t projection_compact_compressors = countCompactWriterCompressors(
                    projection_column_list, *projection.metadata, part_codec, projection_settings);
                const UInt64 projection_granules
                    = estimateOutputGranules(projection_rows, projection_uncompressed_bytes, projection_settings);
                size_t projection_compact_marks_per_granule = projection.sample_block.columns();
                if (projection_settings[MergeTreeSetting::write_marks_for_substreams_in_compact_parts])
                    projection_compact_marks_per_granule
                        = std::max(projection_compact_marks_per_granule, projection_stream_counts.compact_marks_streams);
                /// The multipart worst case of a projection marks file is replayed from the projection's own marks
                /// volume, not the base part's: its granularity settings can differ.
                const auto projection_encoded_marks_bytes_per_stream = [&](bool is_compact)
                {
                    return encoded_marks_bytes(
                        marks_bytes_for_stream(projection_granules, is_compact ? projection_compact_marks_per_granule : 1),
                        projection_settings);
                };
                const auto projection_format_worst_case = [&](bool is_compact)
                {
                    const UInt64 marks_file_bytes = projection_encoded_marks_bytes_per_stream(is_compact);
                    return is_compact
                        ? compact_worst_case(projection_compact_block_size, projection_compact_compressors, marks_file_bytes, projection_settings[MergeTreeSetting::compress_marks])
                        : wide_worst_case(
                            projection_wide_stream_counts,
                            worst_case_write_buffer_size(projection_max_compress_block_size, /*adaptive_stream=*/ false, marks_file_bytes),
                            worst_case_write_buffer_size(projection_max_compress_block_size, /*adaptive_stream=*/ true, marks_file_bytes),
                            projection_min_compress_block_size);
                };
                const UInt64 projection_worst_case = std::max(
                    projection_format_worst_case(temp_projection_is_compact),
                    projection_format_worst_case(read_back_projection_is_compact));
                /// A Wide part - a temp part or the read-back result - is written by the same wide writer
                /// as the base output, so its eager per-stream buffers follow the same per-stream adaptive
                /// split (the count-based rule sees the writer's own stream count - the projection's
                /// streams); a Compact part is priced like the compact base output. The two writers never
                /// run concurrently (see projection_writer_streams above), so take the max of their eager
                /// footprints.
                const auto projection_format_eager_buffers = [&](bool is_compact)
                {
                    return is_compact
                        ? compact_eager_buffers(projection_compact_block_size, projection_compact_compressors, projection_settings[MergeTreeSetting::compress_marks])
                        : eager_write_buffers(projection_wide_stream_counts, projection_column_list, projection_max_compress_block_size, projection_min_compress_block_size);
                };
                const UInt64 projection_eager_write_buffers = std::max(
                    projection_format_eager_buffers(temp_projection_is_compact),
                    projection_format_eager_buffers(read_back_projection_is_compact));
                /// The marks of the rebuilt projection, written twice like its data (temporary parts, then
                /// the read-back merge), at the projection's own granularity settings; a compact part's
                /// single stream carries one mark per projection column per granule, or one per substream
                /// with write_marks_for_substreams_in_compact_parts. Those are counted by
                /// countRebuiltProjectionStreams per column, without deduplicating stream names across columns,
                /// matching the per-column ColumnsSubstreams the compact writer marks (see the base output above).
                const auto projection_marks_bytes = [&](bool is_compact, size_t streams)
                {
                    return saturatingStreamsTimesBuffer(
                        marks_bytes_for_stream(projection_granules, is_compact ? projection_compact_marks_per_granule : 1), streams);
                };
                const UInt64 projection_marks_term = saturatingStreamsTimesBuffer(
                    3 * 2,
                    std::max(
                        projection_marks_bytes(temp_projection_is_compact, projection_streams),
                        projection_marks_bytes(read_back_projection_is_compact, read_back_streams)));
                const UInt64 projection_data_bound = saturatingAdd(
                    projection_eager_write_buffers + 3 * 2 * projection_uncompressed_bytes, projection_marks_term);
                /// The read-back readers: past the first level the nested merge reads parts that are
                /// themselves read-back results, so price the reader sets at the widest format a read-back
                /// input can have (the final format when it is wider than the temporary parts') - capped by
                /// the volume bound of the readers (see reader_volume_bound), with the compressed volume
                /// taken as the rebuilt one: MergeTreeReaderStream can retain a compressed file buffer, its
                /// decompressed block and a copy of a compressed block, and each is bounded by the input
                /// volume. The readers of one nested merge see no more than the whole rebuilt volume.
                /// Each read-back reader stream also keeps its decompressed block, at most the projection's own
                /// max_compress_block_size the temporary parts were written with, and can retain a copy of a
                /// compressed block (see retainedCompressedBlockCapacity).
                const size_t read_back_reader_streams
                    = MergeProjectionPartsTask::max_parts_to_merge_in_one_level * projection_writer_streams;
                const UInt64 read_back_reader_worst_case = saturatingStreamsTimesBuffer(
                    read_back_reader_streams,
                    saturatingAdd(
                        saturatingAdd(projection_read_buffer_size, projection_max_compress_block_size),
                        retainedCompressedBlockCapacity(
                            projection_max_compress_block_size,
                            collectStreamCodecs(projection_column_list, *projection.metadata, part_codec, projection_settings))));
                /// `writeTempProjectionPart` materializes non-text skip indexes with the projection's
                /// metadata, but decides which ones (`materialize_skip_indexes_on_merge` and its exclude
                /// list) from the table settings snapshot, not the projection's overrides. Those writers live
                /// alongside the projection data writer, so account for their eagerly allocated compressor
                /// and file buffers as well. Like the parent's, they are opened at the writer's table-level
                /// block size - the projection's own max_compress_block_size - not at a column override.
                const UInt64 projection_skip_index_block_size = resolve_compact_block_size(projection_settings);
                const size_t projection_skip_index_streams
                    = countMaterializedSkipIndexStreams(projection.metadata, settings, context);
                /// `packed_skip_index_max_bytes` cannot be overridden in a projection's WITH SETTINGS, so the
                /// packing accumulators of those writers follow the table setting. The temporary projection
                /// parts do not exist yet, so no source part bounds their volume.
                const SkipIndexWriteEstimate projection_skip_index_writes = estimateSkipIndexWrites(
                    projection.metadata, settings, context, /*source_parts=*/ {}, projection_uncompressed_bytes, projection_granules,
                    projection_skip_index_block_size);
                const UInt64 projection_skip_index_eager_buffers = saturatingAdd(
                    saturatingStreamsTimesBuffer(
                        projection_skip_index_streams, eager_stream_buffers_with_marks(projection_skip_index_block_size)),
                    projection_skip_index_writes.packed_accumulators);
                /// A packed parent part gives every projection its own packed storage
                /// (DataPartStorageOnDiskPacked::getProjection), with its own PackedFilesWriter: the temporary
                /// projection parts and the read-back result are buffered in an archive of their own while
                /// the parent's archive (priced above without the projections) stays live. Price it like
                /// the parent's: the encoded data and marks of the rebuilt projection, at the wider of the
                /// two formats it is written in, and its serialized skip indexes, at the capacity of their
                /// chunks, capped by the projection's own spill budget.
                UInt64 projection_packed_archive_bytes = 0;
                if (future_part.part_format.storage_type == MergeTreeDataPartStorageType::Packed)
                {
                    const UInt64 projection_min_block_size = std::max<UInt64>(1, projection_min_compress_block_size);
                    const UInt64 projection_data_blocks = saturatingAdd(
                        saturatingStreamsTimesBuffer(
                            std::max<size_t>(1, projection_writer_streams), saturatingAdd(projection_granules, 1)),
                        projection_uncompressed_bytes / projection_min_block_size);
                    const UInt64 projection_encoded_bytes = encoded_written_bytes(
                        projection_uncompressed_bytes, projection_data_blocks, projection_max_compress_block_size, data_codecs);
                    const UInt64 projection_archive_marks_bytes = std::max(
                        saturatingStreamsTimesBuffer(
                            projection_encoded_marks_bytes_per_stream(temp_projection_is_compact), projection_streams),
                        saturatingStreamsTimesBuffer(
                            projection_encoded_marks_bytes_per_stream(read_back_projection_is_compact), read_back_streams));
                    projection_packed_archive_bytes = packed_archive_capacity(
                        saturatingAdd(
                            saturatingAdd(projection_encoded_bytes, projection_archive_marks_bytes),
                            projection_skip_index_writes.serialized_bytes),
                        projection_writer_streams,
                        projection_skip_index_streams);
                    if (const UInt64 max_bytes_to_buffer = projection_settings[MergeTreeSetting::max_bytes_to_buffer_for_packed_part];
                        max_bytes_to_buffer != 0)
                        projection_packed_archive_bytes = std::min(
                            projection_packed_archive_bytes,
                            packed_archive_cap(max_bytes_to_buffer, projection_writer_streams, projection_skip_index_streams));
                }
                projection_memory = std::max(
                    projection_memory,
                    saturatingAdd(
                        std::min(projection_worst_case, projection_data_bound),
                        saturatingAdd(
                            std::min(
                                read_back_reader_worst_case,
                                reader_volume_bound(
                                    read_back_reader_streams,
                                    output_on_remote_disk ? remote_read_buffers_per_stream : 1,
                                    projection_uncompressed_bytes,
                                    projection_uncompressed_bytes)),
                            saturatingAdd(
                                saturatingAdd(projection_skip_index_eager_buffers, projection_packed_archive_bytes),
                                primary_index_eager_buffers(projection.metadata, projection_settings)))));
            }
        }
    }

    return saturatingAdd(saturatingAdd(input_memory, output_memory), projection_memory);
}

MergeTreeData::PartCompressionCodec resolveMergedPartCodec(
    const FutureMergedMutatedPart & future_part,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & settings,
    time_t time_of_merge)
{
    if (future_part.parts.empty())
        return MergeTreeData::PartCompressionCodec{.codec = CompressionCodecFactory::instance().getDefaultCodec()};
    IMergeTreeDataPart::TTLInfos merged_ttl_infos;
    UInt64 total_size_compressed = 0;
    for (const auto & part : future_part.parts)
    {
        merged_ttl_infos.update(part->ttl_infos);
        total_size_compressed += part->getBytesOnDisk();
    }
    return future_part.parts.front()->storage.getCompressionCodecForPart(
        metadata_snapshot, total_size_compressed, merged_ttl_infos, time_of_merge, &settings);
}

UInt64 estimateNeededMemoryForMerge(
    const FutureMergedMutatedPart & future_part,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context,
    const MergeTreeSettings & settings,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    time_t time_of_merge,
    bool output_on_remote_disk,
    const std::vector<DiskWriteBufferMemory> & remote_write_buffer_memories,
    bool deduplicate,
    bool cleanup)
{
    /// A merge of patch parts does not run with the table's metadata: MergeTreeDataMergerMutator::mergePartsToTemporaryPart
    /// replaces it with the synthetic metadata of the source patch (its `_part`, `_part_offset`, `_data_version`
    /// columns and implicit indexes, and none of the table's projections or default-only columns) and drops the
    /// mutations snapshot, which was taken against the table's metadata. Estimate it with the same metadata.
    if (future_part.isResultPatch())
        return estimateNeededMemoryForMergeImpl(
            future_part,
            future_part.parts.front()->getMetadataSnapshot(),
            context,
            settings,
            /*mutations_snapshot=*/ nullptr,
            time_of_merge,
            output_on_remote_disk,
            remote_write_buffer_memories,
            deduplicate,
            cleanup);

    return estimateNeededMemoryForMergeImpl(
        future_part,
        metadata_snapshot,
        context,
        settings,
        mutations_snapshot,
        time_of_merge,
        output_on_remote_disk,
        remote_write_buffer_memories,
        deduplicate,
        cleanup);
}

DiskWriteBufferMemory getDiskWriteBufferMemory(const DiskPtr & disk, const WriteSettings & write_settings)
{
    /// Unwrap decorator disks (encrypted, read-only, ...) down to the disk they delegate to: they forward
    /// object-storage writes to the wrapped disk (see DiskEncrypted::getObjectStorage), so a wrapped
    /// S3 / Azure disk allocates the same multipart upload buffers as a bare one and its sizing must come
    /// from the same request settings. Only a real object-storage disk exposes settings-dependent write
    /// buffer sizes; for everything else - a plain local disk, or a remote disk such as HDFS whose writer
    /// has no multipart upload buffers - return zeroes, which the estimator takes as "use the local
    /// per-stream estimate" (dynamic_cast avoids the exception that IDisk::getObjectStorage throws for
    /// disks that do not support object storage).
    for (DiskPtr current = disk; current; current = current->getDelegateDiskIfExists())
    {
        if (auto * object_storage_disk = dynamic_cast<DiskObjectStorage *>(current.get()))
        {
            const auto object_storage = object_storage_disk->getObjectStorage();
            return DiskWriteBufferMemory{
                .memory = object_storage->getWriteBufferMemory(write_settings),
                .supports_parallel_write = disk->supportParallelWrite()};
        }
    }
    return DiskWriteBufferMemory{.memory = {}, .supports_parallel_write = disk->supportParallelWrite()};
}

UInt64 estimateAtLeastAvailableSpace(const PartsRange & range)
{
    size_t bytes_size = 0;

    for (const auto & part : range)
        bytes_size += part.size;

    return static_cast<UInt64>(static_cast<double>(bytes_size) * DISK_USAGE_COEFFICIENT_TO_SELECT);
}

UInt64 getMaxSourcePartsBytesForMerge(const MergeTreeData & data, bool respect_min_unreserved_space)
{
    size_t scheduled_tasks_count = CurrentMetrics::values[CurrentMetrics::BackgroundMergesAndMutationsPoolTask].load(std::memory_order_relaxed);

    auto max_tasks_count = data.getContext()->getMergeMutateExecutor()->getMaxTasksCount();
    return getMaxSourcePartsBytesForMerge(data, max_tasks_count, scheduled_tasks_count, respect_min_unreserved_space);
}

UInt64 getMaxSourcePartsBytesForMerge(
    const MergeTreeData & data, size_t max_count, size_t scheduled_tasks_count, bool respect_min_unreserved_space)
{
    const auto data_settings = data.getSettings();

    /// Keep some unreserved space out of merges' reach, so that they cannot starve inserts (see #80006).
    size_t max_unreserved_free_space = data.getStoragePolicy()->getMaxUnreservedFreeSpace();
    if (respect_min_unreserved_space)
    {
        size_t space_to_protect = (*data_settings)[MergeTreeSetting::min_unreserved_disk_space_for_merge];
        max_unreserved_free_space -= std::min(max_unreserved_free_space, space_to_protect);
    }

    return getMaxSourcePartsBytesForMerge(
        /*max_count=*/max_count,
        /*scheduled_tasks_count=*/scheduled_tasks_count,
        /*max_unreserved_free_space*/max_unreserved_free_space,
        /*size_lowering_threshold=*/(*data_settings)[MergeTreeSetting::number_of_free_entries_in_pool_to_lower_max_size_of_merge],
        /*size_limit_at_min_pool_space=*/(*data_settings)[MergeTreeSetting::max_bytes_to_merge_at_min_space_in_pool],
        /*size_limit_at_max_pool_space=*/(*data_settings)[MergeTreeSetting::max_bytes_to_merge_at_max_space_in_pool]);
}

UInt64 getMaxSourcePartsBytesForMerge(
    size_t max_count,
    size_t scheduled_tasks_count,
    size_t max_unreserved_free_space,
    size_t size_lowering_threshold,
    size_t size_limit_at_min_pool_space,
    size_t size_limit_at_max_pool_space)
{
    if (scheduled_tasks_count > max_count)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Invalid argument passed to getMaxSourcePartsSize: scheduled_tasks_count = {} > max_count = {}",
            scheduled_tasks_count, max_count);
    }

    if (size_limit_at_max_pool_space == 0)
        return 0;

    size_limit_at_min_pool_space = std::min(size_limit_at_min_pool_space, size_limit_at_max_pool_space);
    size_t free_entries = max_count - scheduled_tasks_count;

    /// Always allow maximum size if one or less pool entries is busy.
    /// One entry is probably the entry where this function is executed.
    /// This will protect from bad settings.
    UInt64 max_size = 0;
    if (scheduled_tasks_count <= 1 || free_entries >= size_lowering_threshold)
    {
        max_size = size_limit_at_max_pool_space;
    }
    else
    {
        /// interpolation only possible if 0 < min <= max.
        size_limit_at_min_pool_space = std::max<size_t>(1, size_limit_at_min_pool_space);

        max_size = static_cast<UInt64>(interpolateExponential(
            static_cast<double>(size_limit_at_min_pool_space),
            static_cast<double>(size_limit_at_max_pool_space),
            static_cast<double>(free_entries) / static_cast<double>(size_lowering_threshold)));
    }

    return std::min(max_size, static_cast<UInt64>(static_cast<double>(max_unreserved_free_space) / DISK_USAGE_COEFFICIENT_TO_SELECT));
}

size_t getMaxPartsToMergeAtOnceForMemory(const MergeTreeData & data)
{
    const size_t bytes_per_source_part_column = (*data.getSettings())[MergeTreeSetting::merge_memory_estimate_per_source_part_column];
    if (bytes_per_source_part_column == 0)
        return std::numeric_limits<size_t>::max();

    const Int64 memory_limit = total_memory_tracker.getHardLimit();
    if (memory_limit <= 0)
        return std::numeric_limits<size_t>::max();

    auto metadata_snapshot = data.getInMemoryMetadataPtr(data.getContext(), false);
    size_t num_columns = metadata_snapshot->getColumns().getAllPhysical().size();
    for (const auto & projection : metadata_snapshot->getProjections())
        num_columns = std::max(num_columns, projection.metadata->getColumns().getAllPhysical().size());

    return getMaxPartsToMergeAtOnceForMemory(memory_limit, num_columns, bytes_per_source_part_column);
}

size_t getMaxPartsToMergeAtOnceForMemory(Int64 memory_limit, size_t num_columns, size_t bytes_per_source_part_column)
{
    if (memory_limit <= 0 || bytes_per_source_part_column == 0)
        return std::numeric_limits<size_t>::max();

    num_columns = std::max<size_t>(1, num_columns);

    /// Merges are background work that runs next to the queries and inserts the server is there for.
    static constexpr size_t inverse_share_of_the_limit = 16;

    /// Divide by the factors one after another instead of by their product, which could overflow for an
    /// absurdly large estimate. A merge of fewer than two parts makes no progress, so never narrow below that.
    return std::max<size_t>(
        2, static_cast<size_t>(memory_limit) / inverse_share_of_the_limit / num_columns / bytes_per_source_part_column);
}

UInt64 getMaxSourcePartBytesForMutation(const MergeTreeData & data, String * out_log_comment)
{
    const auto data_settings = data.getSettings();
    Int64 occupied = CurrentMetrics::values[CurrentMetrics::BackgroundMergesAndMutationsPoolTask].load(std::memory_order_relaxed);

    Int64 max_number_of_mutations_for_replica = (*data_settings)[MergeTreeSetting::max_number_of_mutations_for_replica];
    if (max_number_of_mutations_for_replica > 0 && occupied >= max_number_of_mutations_for_replica)
    {
        if (out_log_comment)
            *out_log_comment = fmt::format("occupied ({}) >= max_number_of_mutations_for_replica ({})", occupied, max_number_of_mutations_for_replica);

        return 0;
    }

    /// A DataPart can be stored only at a single disk. Get the maximum reservable free space at all disks.
    UInt64 disk_space = data.getStoragePolicy()->getMaxUnreservedFreeSpace();
    Int64 max_tasks_count = data.getContext()->getMergeMutateExecutor()->getMaxTasksCount();

    /// Allow mutations only if there are enough threads, otherwise, leave free threads for merges.
    Int64 number_of_free_entries_in_pool_to_execute_mutation = (*data_settings)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_mutation];
    if (occupied <= 1 || max_tasks_count - occupied >= number_of_free_entries_in_pool_to_execute_mutation)
        return static_cast<UInt64>(static_cast<double>(disk_space) / DISK_USAGE_COEFFICIENT_TO_RESERVE);

    if (out_log_comment)
        *out_log_comment = fmt::format("max_tasks_count ({}) - occupied ({}) < number_of_free_entries_in_pool_to_execute_mutation ({})", max_tasks_count, occupied, number_of_free_entries_in_pool_to_execute_mutation);

    return 0;
}

UInt64 getMaxResultPartRowsCount(const MergeTreeData & data)
{
    auto metadata_snapshot = data.getInMemoryMetadataPtr(data.getContext(), false);
    /// TODO(unique-key): support UInt64 row numbers in the dense index.
    if (metadata_snapshot->hasUniqueKey())
        return std::numeric_limits<UInt32>::max();
    const auto & secondary_indices = metadata_snapshot->getSecondaryIndices();
    /// Text index and vector similarity indexes don't support UInt64 indexes of rows.
    bool has_index_with_limit_on_rows = secondary_indices.hasType("text") || secondary_indices.hasType("vector_similarity");
    return has_index_with_limit_on_rows ? std::numeric_limits<UInt32>::max() : std::numeric_limits<UInt64>::max();
}

UInt64 estimateResultPartRowsCount(const PartsRange & parts)
{
    size_t total_rows = 0;
    for (const auto & part : parts)
        total_rows += part.rows;
    return total_rows;
}

}

}
