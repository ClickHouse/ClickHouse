#pragma once

#include "config.h"

#if USE_AVRO

#include <Common/Logger.h>
#include <Core/Field.h>
#include <Core/Range.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <unordered_map>
#include <vector>

#include <boost/noncopyable.hpp>

namespace DB
{
struct FormatSettings;
}

namespace DB::Iceberg
{

class AvroForIcebergDeserializer;

enum class ManifestEntryStatus : uint8_t
{
    EXISTING = 0,
    ADDED = 1,
    DELETED = 2,
};

enum class FileContentType : uint8_t
{
    DATA = 0,
    POSITION_DELETE = 1,
    EQUALITY_DELETE = 2
};


enum class ManifestFileContentType
{
    DATA = 0,
    DELETE = 1
};

String FileContentTypeToString(FileContentType type);

struct ColumnInfo
{
    std::optional<Int64> rows_count;
    std::optional<Int64> bytes_size;
    std::optional<Int64> nulls_count;
    std::optional<Int64> nans_count;
};

/// Field id -> a value for one data file (its column statistics or bounds), in a vector sorted by field id. When the ids
/// are consecutive, as in a table without dropped columns, `find` is an index computation, otherwise a binary search.
template <typename T>
class FieldIdMap
{
public:
    using value_type = std::pair<Int32, T>;
    using const_iterator = typename VectorWithMemoryTracking<value_type>::const_iterator;

    FieldIdMap() = default;

    /// `values_` is sorted by field id, without repeated ids.
    explicit FieldIdMap(VectorWithMemoryTracking<value_type> values_)
        : values(std::move(values_))
        , consecutive(values.empty() || Int64{values.back().first} - values.front().first + 1 == static_cast<Int64>(values.size()))
    {
    }

    [[nodiscard]] const_iterator begin() const { return values.begin(); }
    [[nodiscard]] const_iterator end() const { return values.end(); }

    [[nodiscard]] const_iterator find(Int32 field_id) const
    {
        if (consecutive)
        {
            const Int64 position = values.empty() ? -1 : Int64{field_id} - values.front().first;
            return position >= 0 && position < static_cast<Int64>(values.size()) ? begin() + position : end();
        }
        auto it = std::ranges::lower_bound(values, field_id, std::less{}, &value_type::first);
        return it != end() && it->first == field_id ? it : end();
    }

private:
    VectorWithMemoryTracking<value_type> values;
    bool consecutive = true;
};

using ColumnInfos = FieldIdMap<ColumnInfo>;
/// Serialized lower and upper bound of a column.
using ColumnValueBounds = FieldIdMap<std::pair<Field, Field>>;

struct PartitionSpecsEntry
{
    Int32 source_id;
    String transform_name;
    String partition_name;
    Int32 tuple_index;
};
using PartitionSpecification = std::vector<PartitionSpecsEntry>;

struct PartitionFieldSummary
{
    bool contains_null = false;
    bool contains_nan = false;
    std::optional<String> lower_bound;
    std::optional<String> upper_bound;
};

using PartitionFieldSummaries = std::vector<PartitionFieldSummary>;

/// The bytes of a manifest file, parsed by the first `getDeserializer` call.
struct ManifestFileCacheableInfo
{
    struct State;

    static ManifestFileCacheableInfo fromBytes(String bytes, const IcebergPathFromMetadata & path, const FormatSettings & format_settings);

    /// Thread-safe. Concurrent callers wait for one parse; if it throws, the next caller parses again.
    [[nodiscard]] std::shared_ptr<AvroForIcebergDeserializer> getDeserializer() const;

    std::shared_ptr<State> state;
    size_t file_bytes_size = 0;
};

/// Description of Data file in manifest file
struct ParsedManifestFileEntry : boost::noncopyable
{
    FileContentType content_type;
    /// The original path as stored in the Iceberg metadata.
    /// Must be resolved through IcebergPathResolver before use in storage operations.
    IcebergPathFromMetadata file_path_key;
    Int64 row_number;

    ManifestEntryStatus status;
    std::optional<Int64> parsed_sequence_number;
    std::optional<Int64> parsed_file_sequence_number;
    std::optional<Int64> parsed_snapshot_id;
    std::optional<UInt64> parsed_first_row_id;

    DB::Row partition_key_value;
    ColumnInfos columns_infos;
    ColumnValueBounds value_bounds;

    String file_format;
    std::optional<IcebergPathFromMetadata> lower_reference_data_file_path; // For position delete files only.
    std::optional<IcebergPathFromMetadata> upper_reference_data_file_path; // For position delete files only.
    std::optional<IcebergPathFromMetadata> referenced_data_file_path; // Required for deletion vectors.
    std::optional<Int64> content_offset; // Required for deletion vectors.
    std::optional<Int64> content_size_in_bytes; // Required for deletion vectors.
    std::optional<std::vector<Int32>> equality_ids;

    /// Data file is sorted with this sort_order_id (can be read from metadata.json)
    std::optional<Int32> sort_order_id;

    /// File-level statistics from Iceberg manifest (required fields per spec)
    Int64 record_count;
    Int64 file_size_in_bytes;

    std::optional<std::vector<Int64>> split_offsets;

    [[nodiscard]] bool isDeletionVector() const;

    ParsedManifestFileEntry(
        FileContentType content_type_,
        IcebergPathFromMetadata file_path_key_,
        Int64 row_number_,
        ManifestEntryStatus status_,
        std::optional<Int64> written_sequence_number_,
        std::optional<Int64> written_file_sequence_number_,
        std::optional<Int64> written_snapshot_id_,
        std::optional<UInt64> written_first_row_id_,
        DB::Row partition_key_value_,
        ColumnInfos columns_infos_,
        ColumnValueBounds value_bounds_,
        String file_format_,
        std::optional<IcebergPathFromMetadata> lower_reference_data_file_path_,
        std::optional<IcebergPathFromMetadata> upper_reference_data_file_path_,
        std::optional<IcebergPathFromMetadata> referenced_data_file_path_,
        std::optional<Int64> content_offset_,
        std::optional<Int64> content_size_in_bytes_,
        std::optional<std::vector<Int32>> equality_ids_,
        std::optional<Int32> sort_order_id_,
        Int64 record_count_,
        Int64 file_size_in_bytes_,
        std::optional<std::vector<Int64>> split_offsets_ = std::nullopt)
        : content_type(content_type_)
        , file_path_key(std::move(file_path_key_))
        , row_number(row_number_)
        , status(status_)
        , parsed_sequence_number(written_sequence_number_)
        , parsed_file_sequence_number(written_file_sequence_number_)
        , parsed_snapshot_id(written_snapshot_id_)
        , parsed_first_row_id(written_first_row_id_)
        , partition_key_value(std::move(partition_key_value_))
        , columns_infos(std::move(columns_infos_))
        , value_bounds(std::move(value_bounds_))
        , file_format(std::move(file_format_))
        , lower_reference_data_file_path(std::move(lower_reference_data_file_path_))
        , upper_reference_data_file_path(std::move(upper_reference_data_file_path_))
        , referenced_data_file_path(std::move(referenced_data_file_path_))
        , content_offset(content_offset_)
        , content_size_in_bytes(content_size_in_bytes_)
        , equality_ids(std::move(equality_ids_))
        , sort_order_id(sort_order_id_)
        , record_count(record_count_)
        , file_size_in_bytes(file_size_in_bytes_)
        , split_offsets(std::move(split_offsets_))
    {
    }
};

struct ProcessedManifestFileEntry
{
    std::shared_ptr<const ParsedManifestFileEntry> parsed_entry;
    std::shared_ptr<const PartitionSpecification> common_partition_specification;

    // Always zero in case of format version 1
    Int64 sequence_number;
    Int32 resolved_schema_id;
    String manifest_file_path;
    std::optional<UInt64> first_row_id;

    /// `parsed_entry->partition_key_value` as it is stored in the manifest, brought to the ClickHouse
    /// types of the partition columns (see `normalizePartitionKeyValue`). A manifest may keep a decimal
    /// as raw `fixed` bytes, and manifests written by old ClickHouse versions keep a `DateTime64` as a
    /// plain `long`, so the raw tuple of two manifests of the same table can be incomparable. Everything
    /// that compares, groups or shows partition values has to use this one.
    DB::Row normalized_partition_key_value;

    /// The file is read with the legacy `schema` of the table metadata, as its manifest has no schema, and no name mapping
    /// tells that the fields have the names of that schema in the file (see `IcebergSchemaProcessor::LegacySchemaScope`).
    /// A file without field ids is matched by those names, while the statistics and the partition values of the entry
    /// are kept by field ids, so they may describe other columns than the ones that are read. The file is not skipped
    /// by them, nor taken for sorted.
    bool matched_by_unconfirmed_names = false;

    [[nodiscard]] String dumpDeletesMatchingInfo() const;
};

using ProcessedManifestFileEntryPtr = std::shared_ptr<const ProcessedManifestFileEntry>;

bool operator<(const PartitionSpecification & lhs, const PartitionSpecification & rhs);
bool operator<(const DB::Row & lhs, const DB::Row & rhs);

std::weak_ordering operator<=>(const ProcessedManifestFileEntryPtr & lhs, const ProcessedManifestFileEntryPtr & rhs);

/// Returns the delete files that apply to the data file by partition and sequence number; `deletes_objects` must be sorted.
std::span<const ProcessedManifestFileEntryPtr> defineDeletesSpan(
    ProcessedManifestFileEntryPtr data_object_,
    const std::vector<ProcessedManifestFileEntryPtr> & deletes_objects,
    bool is_equality_delete,
    LoggerPtr logger);

/// Position delete files whose `file_path` lower and upper bounds are the same resolvable data file path, by its
/// `IcebergPathResolver::storageIdentity`, and the other ones, each in the order of the input.
struct PositionDeletesByDataFile
{
    std::unordered_map<String, std::vector<ProcessedManifestFileEntryPtr>> single_data_file;
    std::vector<ProcessedManifestFileEntryPtr> other;
};

PositionDeletesByDataFile groupPositionDeletesByDataFile(
    const std::vector<ProcessedManifestFileEntryPtr> & position_deletes, const IcebergPathResolver & path_resolver);

}

#endif
