#pragma once

#include <Formats/ColumnNameMaps.h>
#include <exception>
#include <functional>
#include <mutex>
#include <optional>
#include <Interpreters/Context_fwd.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray_fwd.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ActionsDAG;
struct Settings;
struct SelectQueryInfo;
struct FormatSettings;
class KeyCondition;
struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;
struct FilterDAGInfo;
using FilterDAGInfoPtr = std::shared_ptr<FilterDAGInfo>;
class ITopKThresholdTracker;
using TopKThresholdTrackerPtr = std::shared_ptr<ITopKThresholdTracker>;
class RuntimeFilterPruningPredicate;
class AdaptivePrewhereStepOrder;

/// The settings of the file format readers that change which row groups a read prunes or which
/// physical column it binds a column to. They are folded into the query condition cache keys of files.
UInt64 fileFormatPruningSettingsSalt(const Settings & settings);
/// The same, from the format settings of a reader, e.g. the ones a table fixed at `CREATE`.
UInt64 fileFormatPruningSettingsSalt(const FormatSettings & format_settings);

/// TopN dynamic filtering (`ORDER BY x LIMIT n`, see `tryOptimizeTopK`): the format may drop rows
/// that cannot enter the query's top-K, and skip whole row groups / pages whose statistics prove
/// the same, by comparing the sort column against the running threshold of the top-K heap
/// (published by the sorting transforms into the shared tracker). The tracker carries the sort
/// direction, NULLS FIRST/LAST and collation. Supported by the Parquet and Vortex formats.
struct FormatTopKFilterInfo
{
    /// Name of the first ORDER BY column in the format's output block.
    String column_name;
    TopKThresholdTrackerPtr threshold_tracker;
    bool single_sort_column = false;
    /// Hash of the planning-time parameters of the TopK (sort column and its type, number of sort
    /// columns, `LIMIT`, direction, NULLS FIRST/LAST, collation). Which row groups the filter lets
    /// through depends on these, so a query condition cache entry written by a TopK read is keyed
    /// by it (see `StorageFileSource`).
    UInt64 plan_hash = 0;
    /// Remember, for each row group, the best value of the sort column among the rows the format
    /// returned (see `IInputFormat::getTopKBestValuesOfBuckets`), which tells a row group whose every
    /// row is beyond the final threshold - even if the rows were returned before the threshold got
    /// tight enough to drop them. Set by a reading step that writes such verdicts to the query
    /// condition cache.
    bool track_row_group_best_values = false;
    /// If false, the threshold only orders and skips whole row groups by their statistics: no row is compared with it.
    bool filter_rows = true;
    Names columns_deciding_threshold;
};

/// Throws INCORRECT_DATA if `type` at `path`, or any field nested in it, has no id in `field_ids` (a `ColumnMapper` storage encoding).
void validateIcebergFieldIds(const DataTypePtr & type, const String & path, const ColumnNameToFieldId & field_ids);

/// Iceberg `schema.name-mapping.default`: field ids by the names a field may have in a data file without field ids.
struct IcebergNameMapping
{
    struct Field
    {
        std::optional<Int64> field_id;
        /// Mapping of the struct fields, list `element`, map `key` and `value`.
        std::shared_ptr<const IcebergNameMapping> nested;
    };
    UnorderedMapWithMemoryTracking<String, Field> fields;
    /// Field ids (top level and in structs) to which some schema of the table gives a name that the mapping does not
    /// map to them. Filled at the root only.
    UnorderedSetWithMemoryTracking<Int64> unbound_field_ids;
    /// Of the JSON text, a part of the cache keys of the files read through the mapping.
    UInt64 hash = 0;
};
using IcebergNameMappingPtr = std::shared_ptr<const IcebergNameMapping>;

/// Some formats needs to custom mapping between columns in file and clickhouse columns.
class ColumnMapper
{
public:
    /// clickhouse_column_name -> field_id
    /// For tuples, the map contains both the tuple itself and all its elements, e.g. {t, t.x, t.y}.
    /// Note that parquet schema reader has to apply the mapping to all tuple fields recursively
    /// even if the whole tuple was requested, because the names of the fields may be different.
    void setStorageColumnEncoding(ColumnNameToFieldId && storage_encoding_);

    [[nodiscard]] const ColumnNameToFieldId & getStorageColumnEncoding() const { return storage_encoding; }
    [[nodiscard]] const FieldIdToColumnName & getFieldIdToClickHouseName() const { return field_id_to_clickhouse_name; }

    /// Iceberg `initial-default` of a field: the value of the field absent from a data file, of its type in the data lake schema.
    struct IcebergInitialDefault
    {
        Field value;
        DataTypePtr type;
        /// The defaults are keyed by the dot-joined names of the fields, and two fields of a schema can have the same one
        /// (a column `s.c` and the field `c` of a struct `s`): each has its own default, and the id tells whose it is.
        Int64 field_id = 0;
        /// The field is a column: a top-level field of the schema, not a field of a struct.
        bool is_column = false;
    };

    /// Which of the two fields a path is, if a column and a field of a struct have this dot-joined name. Every lookup states
    /// it: the caller knows which field it means. A name that only one field has is this field, whatever the kind.
    enum class IcebergPathKind : uint8_t
    {
        /// The column: a column name of a header, or the field that has a subcolumn path of it (a column name is resolved
        /// before a subcolumn).
        Column,
        /// The field of a struct: an element of a tuple that a reader fills, or a struct in a column that has a requested field.
        StructField,
    };

    using Paths = UnorderedSetWithMemoryTracking<String>;
    using FieldIds = UnorderedSetWithMemoryTracking<Int64>;
    using IcebergInitialDefaults = UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<IcebergInitialDefault>>;
    using StructPaths = UnorderedMapWithMemoryTracking<String, String>;

    /// Reserved Iceberg field ids (https://iceberg.apache.org/spec/#reserved-field-ids) are in no schema: a data file field
    /// with one is read under its own name.
    static bool isReservedIcebergFieldId(Int64 field_id);

    /// Paths whose Iceberg logical type is `string` (not `binary`); both read as DataTypeString,
    /// so a writer preserving that distinction (ORC/Avro string vs binary) consults this.
    /// hasIcebergStringInfo() lets a field-id-only mapper fall back to the default, not force binary.
    void setIcebergStringPaths(Paths && iceberg_string_paths_)
    {
        iceberg_string_paths = std::move(iceberg_string_paths_);
        has_iceberg_string_info = true;
    }
    [[nodiscard]] bool hasIcebergStringInfo() const { return has_iceberg_string_info; }
    [[nodiscard]] bool isIcebergStringPath(const String & path) const { return iceberg_string_paths.contains(path); }

    /// Paths whose Iceberg field is `optional` (required=false). A complex container
    /// (list/map/struct) is never wrapped in Nullable in the ClickHouse type, so its optionality
    /// is not recoverable from the type; a writer emitting Iceberg `required` (ORC iceberg.required)
    /// consults this. hasIcebergRequiredInfo() lets a field-id-only mapper fall back to the default.
    void setIcebergOptionalPaths(Paths && iceberg_optional_paths_)
    {
        iceberg_optional_paths = std::move(iceberg_optional_paths_);
        has_iceberg_required_info = true;
    }
    [[nodiscard]] bool hasIcebergRequiredInfo() const { return has_iceberg_required_info; }
    [[nodiscard]] bool isIcebergOptionalPath(const String & path) const { return iceberg_optional_paths.contains(path); }

    /// Paths whose lake type is a local (wall clock) timestamp, not an instant: Delta `timestamp_ntz`,
    /// Iceberg `timestamp`. ClickHouse has no wall-clock type, so both arrive as DateTime64.
    void setLocalTimestampPaths(Paths && local_timestamp_paths_)
    {
        local_timestamp_paths = std::move(local_timestamp_paths_);
    }
    [[nodiscard]] bool isLocalTimestampPath(const String & path) const { return local_timestamp_paths.contains(path); }

    /// Field ids whose Iceberg type is `time` (microseconds since midnight, exposed as `Int64`).
    void setIcebergTimeFieldIds(FieldIds && iceberg_time_field_ids_)
    {
        iceberg_time_field_ids = std::move(iceberg_time_field_ids_);
    }
    [[nodiscard]] bool isIcebergTimeFieldId(Int64 field_id) const { return iceberg_time_field_ids.contains(field_id); }
    [[nodiscard]] bool hasIcebergTimeFieldIds() const { return !iceberg_time_field_ids.empty(); }

    /// Iceberg `initial-default` of fields, keyed like the storage encoding, with the defaults of all the fields that have one
    /// dot-joined name. `iceberg_ambiguous_names_` has the names of the columns that are the dot-joined names of fields of
    /// structs as well, and `iceberg_fields_of_ambiguous_columns_` has the paths of the fields of these columns (of a struct,
    /// or the element of a list, or the key and the value of a map).
    void setIcebergInitialDefaults(
        IcebergInitialDefaults && iceberg_initial_defaults_, Paths && iceberg_ambiguous_names_, Paths && iceberg_fields_of_ambiguous_columns_)
    {
        iceberg_initial_defaults = std::move(iceberg_initial_defaults_);
        iceberg_ambiguous_names = std::move(iceberg_ambiguous_names_);
        iceberg_fields_of_ambiguous_columns = std::move(iceberg_fields_of_ambiguous_columns_);
    }
    /// The default of the field that `path` is, with its type and the id of its field, or nullptr. Of a column and a field
    /// of a struct with one name, neither gets the default of the other.
    [[nodiscard]] const IcebergInitialDefault * findIcebergInitialDefault(const String & path, IcebergPathKind kind) const;
    [[nodiscard]] const Field * getIcebergInitialDefault(const String & path, IcebergPathKind kind) const
    {
        const auto * initial_default = findIcebergInitialDefault(path, kind);
        return initial_default ? &initial_default->value : nullptr;
    }
    /// The `initial-default` of the field `field` as a value of `type`, the type that a reader reads the field with. It can have only
    /// some of the elements of a struct, at any depth (a read of some of its subcolumns): they are taken from the default by name.
    /// If `path` is a subcolumn of the field (`l.y` of a list of structs `l`), the subcolumn of the field's default.
    [[nodiscard]] std::optional<Field> getIcebergInitialDefault(
        const String & field, const String & path, const DataTypePtr & type, IcebergPathKind kind) const;
    /// The defaults of all the fields with the dot-joined name `path`, or nullptr if none has one.
    [[nodiscard]] const VectorWithMemoryTracking<IcebergInitialDefault> * getIcebergInitialDefaultsOfName(const String & path) const
    {
        auto it = iceberg_initial_defaults.find(path);
        return it == iceberg_initial_defaults.end() ? nullptr : &it->second;
    }
    /// Sets the default of the field `initial_default.field_id`, whose dot-joined name is `path`.
    void setIcebergInitialDefault(const String & path, IcebergInitialDefault && initial_default);
    /// Removes the default of the field `field_id`, whose dot-joined name is `path`: another field with this name keeps its own.
    void removeIcebergInitialDefault(const String & path, Int64 field_id);
    [[nodiscard]] bool hasIcebergInitialDefaults() const { return !iceberg_initial_defaults.empty(); }
    /// 0 if there are no defaults.
    [[nodiscard]] UInt64 getIcebergInitialDefaultsHash() const;

    /// The path of the struct that has the field `path` of the storage encoding, empty for a top-level field, or nullptr for a list
    /// element or a map key or value. A field name can have dots, so `t.s.j` can be the field `s.j` of `t` or the field `j` of `t.s`.
    void setIcebergStructPaths(StructPaths && iceberg_struct_paths_)
    {
        iceberg_struct_paths = std::move(iceberg_struct_paths_);
    }
    [[nodiscard]] const String * getIcebergStructPath(const String & path) const
    {
        auto it = iceberg_struct_paths.find(path);
        return it == iceberg_struct_paths.end() ? nullptr : &it->second;
    }
    /// Whether the schema has a column (a top-level field) with the name `name`. A reader names a field inside a column by a
    /// dot-joined path in which the lists are not named (`a.b` is the field `b` of a struct `a`, and of the structs of a list
    /// `a`), and a column can have this name too. A requested column with the name of a column is this column: a column name is
    /// resolved before a subcolumn.
    [[nodiscard]] bool isIcebergColumnName(const String & name) const;
    /// The path of the struct, list or map that has the field `path`, empty for a top-level field.
    [[nodiscard]] String getIcebergParentPath(const String & path) const;
    /// Which of the two fields has the field `path`, if a column and a field of a struct have the dot-joined name
    /// `getIcebergParentPath(path)`. The field `zip` of the struct `extra` of a column `address` is not in a column `address.extra`.
    [[nodiscard]] IcebergPathKind getIcebergParentKind(const String & path) const
    {
        return iceberg_fields_of_ambiguous_columns.contains(path) ? IcebergPathKind::Column : IcebergPathKind::StructField;
    }
    /// The field of the storage encoding that is the subcolumn path `path` or has it as a subcolumn (the longest such prefix,
    /// reached from `root`, the top level or a struct under a list or map, through structs only), empty if none.
    [[nodiscard]] String getIcebergFieldPath(const String & path, const String & root = {}) const;

    /// Built from an Iceberg schema: a writer stores values in the physical types the Iceberg spec gives them.
    void setIcebergSchema() { is_iceberg_schema = true; }
    [[nodiscard]] bool isIcebergSchema() const { return is_iceberg_schema; }

    void setIcebergNameMapping(IcebergNameMappingPtr iceberg_name_mapping_) { iceberg_name_mapping = std::move(iceberg_name_mapping_); }
    [[nodiscard]] const IcebergNameMappingPtr & getIcebergNameMapping() const { return iceberg_name_mapping; }

    /// clickhouse_column_name -> format_column_name (just join the maps above by field_id).
    [[nodiscard]] std::pair<ColumnNameMap, ColumnNameMap> makeMapping(const FieldIdToColumnName & format_encoding) const;

private:
    ColumnNameToFieldId storage_encoding;
    FieldIdToColumnName field_id_to_clickhouse_name;
    Paths iceberg_string_paths;
    bool has_iceberg_string_info = false;
    Paths iceberg_optional_paths;
    bool has_iceberg_required_info = false;
    Paths local_timestamp_paths;
    FieldIds iceberg_time_field_ids;
    bool is_iceberg_schema = false;
    IcebergInitialDefaults iceberg_initial_defaults;
    Paths iceberg_ambiguous_names;
    Paths iceberg_fields_of_ambiguous_columns;
    StructPaths iceberg_struct_paths;
    IcebergNameMappingPtr iceberg_name_mapping;
};

using ColumnMapperPtr = std::shared_ptr<ColumnMapper>;

struct FormatFilterInfo;
using FormatFilterInfoPtr = std::shared_ptr<FormatFilterInfo>;

/// Bernoulli sampling over the original positions in a file. A file can be split
/// among readers, and a filter can discard rows before the sample is applied.
struct FileSampling
{
    UInt64 threshold;
    bool by_row_group;

    static std::optional<FileSampling> fromQuery(const SelectQueryInfo & query_info, const ContextPtr & context);

    bool contains(UInt64 file_hash, UInt64 position) const
    {
        return intHash64(file_hash ^ position) < threshold;
    }

    bool mayReadRowGroup(UInt64 file_hash, size_t index) const
    {
        return threshold && (!by_row_group || contains(file_hash, index));
    }
};

/// Information telling which columns and rows to read when parsing a format.
/// Can be shared across multiple IInputFormat instances in one query to avoid doing the same
/// preprocessing multiple times. E.g. `SELECT ... FROM file('part{00..99}.parquet')`.
///
/// All nontrivial parts of this struct are lazily initialized by the IInputFormat implementation,
/// because most implementations don't use most of this struct.
struct FormatFilterInfo
{
    FormatFilterInfo(
        std::shared_ptr<const ActionsDAG> filter_actions_dag_,
        const ContextPtr & context_,
        ColumnMapperPtr column_mapper_,
        FilterDAGInfoPtr row_level_filter_,
        PrewhereInfoPtr prewhere_info_,
        std::optional<FileSampling> sampling_ = {});

    FormatFilterInfo();

    std::shared_ptr<const ActionsDAG> filter_actions_dag;
    ContextWeakPtr context; // required only if `filter_actions_dag` is set
    FilterDAGInfoPtr row_level_filter;
    PrewhereInfoPtr prewhere_info; // assigned only if the format supports prewhere

    /// Optionally created from filter_actions_dag, if the format needs it.
    std::shared_ptr<const KeyCondition> key_condition;
    /// Columns that are only needed for PREWHERE. In key_condition's "key" tuple, they come after
    /// all columns of the sample block.
    Block additional_columns;

    ColumnMapperPtr column_mapper;

    /// The CURRENT/query-side mapper of a data lake (e.g. Iceberg). It matters when `column_mapper`
    /// above was swapped for a per-file mapper (schema evolution), and it is set even when the
    /// current-schema mapper is not given to the reader as `column_mapper` (a table whose write
    /// format differs from the format of the file). Filters built from the query (like `filter_actions_dag`, or a `SpatialFilter`
    /// extracted from it) reference columns by their current/query-side name, not the name they had
    /// in the schema this particular file was written under, so resolving a filter's column name back
    /// to a `field_id` requires this mapper, not the per-file one.
    ColumnMapperPtr current_schema_column_mapper;

    /// The query condition cache key of `filter_actions_dag` (see `computeConditionHash`).
    std::optional<size_t> condition_hash;

    const std::optional<FileSampling> sampling;

    /// Lazy materialization: if set, read only the rows with these row numbers and skip everything
    /// else. Sorted, unique, absolute (pre-filtering) row indexes within the file. The format must
    /// return exactly these rows; with `FormatSettings::parquet::preserve_order` they are returned
    /// in this exact order. Supported by Parquet and Vortex.
    std::shared_ptr<const PaddedPODArray<UInt64>> rows_to_read;

    // True if someone will use ChunkInfoRowNumbers downstream
    bool need_row_numbers = false;

    /// TopN dynamic filtering; see the struct comment. Assigned by the reading step when the plan
    /// optimization applies (`SourceStepWithFilterBase::setTopKFilter`); formats that don't support
    /// it just ignore it - the filter only ever removes rows the sort + limit above would discard,
    /// so applying it partially or not at all is always correct.
    std::shared_ptr<const FormatTopKFilterInfo> top_k_filter;

    /// Once all its filters are built, the format may skip the row groups whose statistics cannot contain
    /// a key of them. Only the Parquet format uses it.
    std::shared_ptr<const RuntimeFilterPruningPredicate> join_runtime_filter_predicate;
    /// Whether checking it on pages may read a column index that the Parquet metadata cache cannot keep.
    bool join_runtime_filter_reads_uncached_column_index = false;

    /// Output columns are consumed only by `min` / `max`: the format may return any rows with the same per-column min and max.
    bool min_max_from_statistics = false;

    /// Whether the exact bounds that statistics record for a column of this type are its `min` and `max`: the types of numbers
    /// in their usual order. Not floats, as statistics skip `nan`, strings, whose bounds may be truncated, or `Bool`, whose
    /// statistics may hold numbers above 1.
    static bool canTakeMinMaxFromStatistics(const DataTypePtr & type);

    /// The caller calls `IInputFormat::cacheFilterColumnStatistics` after reading a file.
    bool keep_filter_column_statistics = false;
private:
    /// For lazily initializing the fields above.
    std::once_flag init_flag;
    std::exception_ptr init_exception;

    std::mutex join_runtime_filter_mutex;
    bool join_runtime_filter_key_condition_built TSA_GUARDED_BY(join_runtime_filter_mutex) = false;
    std::shared_ptr<const KeyCondition> join_runtime_filter_key_condition TSA_GUARDED_BY(join_runtime_filter_mutex);

    std::mutex prewhere_pass_condition_mutex;
    bool prewhere_pass_condition_built TSA_GUARDED_BY(prewhere_pass_condition_mutex) = false;
    std::shared_ptr<const KeyCondition> prewhere_pass_condition TSA_GUARDED_BY(prewhere_pass_condition_mutex);

    std::mutex prewhere_step_order_mutex;
    bool prewhere_step_order_built TSA_GUARDED_BY(prewhere_step_order_mutex) = false;
    std::shared_ptr<AdaptivePrewhereStepOrder> prewhere_step_order TSA_GUARDED_BY(prewhere_step_order_mutex);

public:
    using SetHashes = std::shared_ptr<const VectorWithMemoryTracking<UInt64>>;

    /// Hashes of an `IN` set column, computed by `compute` once per query. `hash_kind` must identify all their other inputs.
    SetHashes getOrComputeSetHashes(const ColumnPtr & set_column, const String & hash_kind, const std::function<SetHashes()> & compute);

private:
    struct SetHashesEntry
    {
        /// Keeps the column alive, so that its address is not reused by another column.
        ColumnPtr set_column;
        std::once_flag computed;
        SetHashes hashes;
    };

    std::mutex set_hashes_mutex;
    MapWithMemoryTracking<std::pair<const IColumn *, String>, std::shared_ptr<SetHashesEntry>> set_hashes;

public:
    /// True if the format may skip rows of the file.
    [[nodiscard]] bool hasFilter() const;

    /// Creates `key_condition` and `additional_columns` with std::call_once semantics.
    /// If a previous init attempt threw an exception, rethrows it instead of retrying.
    void initKeyConditionOnce(const Block & keys);

    /// The condition that every row passing `join_runtime_filter_predicate` satisfies, on `keys` followed by
    /// `additional_columns` (the columns of `key_condition`). nullopt while a filter is not built,
    /// nullptr if none gives an `IN` set or a range. Call after `initKeyConditionOnce`.
    std::optional<std::shared_ptr<const KeyCondition>> tryGetJoinRuntimeFilterKeyCondition(const Block & keys);

    /// The condition of PREWHERE, on `keys` followed by `additional_columns` (the columns of `key_condition`).
    /// It is built one time for all the formats that share this struct. A format does not have to run PREWHERE
    /// on the rows where the statistics show that this condition cannot be false. nullptr if PREWHERE does not
    /// filter rows, or if the condition cannot show that every row passes (see `KeyCondition::isRelaxed`).
    /// Call after `initKeyConditionOnce`.
    std::shared_ptr<const KeyCondition> getPrewherePassCondition(const Block & keys);

    /// The step order shared by the formats that share this struct, or that of the struct given to
    /// `sharePrewhereStepOrder`, see `AdaptivePrewhereStepOrder`. Null if the context has expired or `create`
    /// makes none, as when `parquet_adaptive_prewhere_step_order` is off. Only Parquet uses it.
    std::shared_ptr<AdaptivePrewhereStepOrder> getPrewhereStepOrder();

    /// Makes this struct, a copy of `other` with the same `prewhere_info`, return the step order of `other`.
    void sharePrewhereStepOrder(FormatFilterInfo & other);

    /// The query condition cache key of the rows `filter_actions_dag` and `prewhere_info` keep, if
    /// the condition is deterministic and covers `prewhere_info`.
    static std::optional<size_t> computeConditionHash(
        const ActionsDAG & filter_actions_dag,
        const PrewhereInfoPtr & prewhere_info,
        const ContextPtr & context);

    /// Returns `base` extended with columns required by PREWHERE / row-level filter.
    /// Hint: pass `base` with `std::move` to avoid copying
    static Block buildKeyConditionInputs(
        Block base,
        const PrewhereInfoPtr & prewhere_info,
        const FilterDAGInfoPtr & row_level_filter);
};

}
