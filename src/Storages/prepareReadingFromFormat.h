#pragma once
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Storages/StorageSnapshot.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{
    struct FormatSettings;
    struct QueryPlanStepSerialization;
    struct QueryPlanStepDeserialization;

    struct PrewhereInfo;
    using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;

    struct FilterDAGInfo;
    using FilterDAGInfoPtr = std::shared_ptr<FilterDAGInfo>;

    class ActionsDAG;
    class Pipe;
    struct FormatSettings;
    struct SelectQueryInfo;

    struct ReadFromFormatInfo
    {
        /// Header that will return Source from storage.
        /// Concatenation of requested_columns and requested_virtual_columns.
        Block source_header;
        /// Header that will be passed to IInputFormat to read data from file.
        /// Superset of requested_columns.
        /// It can contain more columns than were requested if format doesn't support
        /// reading subset of columns.
        Block format_header;
        /// Columns that are read by `IInputFormat` only to evaluate `PREWHERE`/row-level filters.
        /// They are not exposed in `source_header`.
        Block format_filter_input_header;
        /// Description of columns for format_header. Used for inserting defaults.
        ColumnsDescription columns_description;
        /// Columns to request from IInputFormat.
        /// Includes columns to read from file and columns produced by the prewhere expression
        /// (the prewhere columns are not necessarily at the end of the list).
        /// Doesn't include columns that are only used as prewhere input.
        NamesAndTypesList requested_columns;
        /// The list of requested virtual columns.
        NamesAndTypesList requested_virtual_columns;
        /// Columns of `source_header` that the format reads under other names (the physical names of a Delta
        /// Lake table with column mapping). `format_header` can have another column under such a name.
        NameSet columns_read_under_other_names;
        /// Hints for the serialization of columns.
        /// For example can be retrieved from the destination table in INSERT SELECT query.
        SerializationInfoByName serialization_hints{{}};
        /// `Map` columns of `format_header` whose every requested use is `keys` (resp. `values`) and that no default expression
        /// reads: the format may read only that side and fill the other with defaults. Not serialized: without them the whole map is read.
        NameSet map_columns_read_by_keys;
        NameSet map_columns_read_by_values;
        /// Hive partition columns read by a `DEFAULT` of `columns_description`, given to `AddingDefaultsTransform`. Not serialized.
        NamesAndTypesList hive_partition_columns_read_by_defaults;

        /// The serialization version of the enclosing step (`ctx.step_version`) since which `columns_added_after_format`
        /// is written. The step that serializes this structure (`ReadFromObjectStorage`) has to register this version in
        /// `QueryPlanStepRegistry` to send the set; at an older version it is dropped, and the peer reads it as empty.
        static constexpr UInt64 SERIALIZATION_VERSION_WITH_COLUMNS_ADDED_AFTER_FORMAT = 1;
        /// The serialization version of the enclosing step since which `format_filter_input_header` is written. At an older
        /// version a non-empty header is refused rather than dropped: the peer would read the file without the columns
        /// that the filters need. The step has to register this version in `QueryPlanStepRegistry` to send the header.
        static constexpr UInt64 SERIALIZATION_VERSION_WITH_FORMAT_FILTER_INPUT_HEADER = 2;

        void serialize(QueryPlanStepSerialization & ctx) const;
        static ReadFromFormatInfo deserialize(QueryPlanStepDeserialization & ctx);

        /// The list of hive partition columns. It shall be read from the path regardless if it is present in the file
        NamesAndTypesList hive_partition_columns_to_read_from_file_path;
        /// True if `format_header` has a hive partition column. Its values in the file are not the values
        /// of the column, so filters and the top-K threshold must not be pushed into the format.
        bool formatReadsHivePartitionColumns() const;
        /// True if the format returns every column of `header` itself (see `formatReturnsColumnUnchanged`).
        bool formatReturnsColumnsUnchanged(const Block & header) const;
        /// True if the format returns the column `name` of type `type` as read from the file, so the file's statistics describe it.
        bool formatReturnsColumnUnchanged(const String & name, const DataTypePtr & type) const;
        bool hasDefaultOfColumnOrParent(const String & name) const;
        bool defaultsDependOnTheirBlock(const ContextPtr & context) const;
        /// Other columns that are added to the chunk after the format, e.g. the partition columns and the columns of the
        /// change data feed of a data lake, which are added by the schema transform of each data file.
        /// A column of the data file with the same name can hold other values, so they must not be used by the format.
        NameSet columns_added_after_format;
        /// The filter without the conjuncts on hive partition, virtual columns and `columns_added_after_format`:
        /// they are added after the format, and a column of the data file with the same name holds other values. Also without
        /// the conjuncts on columns with a `DEFAULT` expression: `AddingDefaultsTransform` rewrites the values the format
        /// reports as missing (e.g. `NULL`s read into a non-`Nullable` column) after the format pruned by the filter.
        std::shared_ptr<const ActionsDAG> getFormatFilter(const std::shared_ptr<const ActionsDAG> & filter_actions_dag) const;
        /// Whether the format reads `column` as stored and its bounds cover every value: a default is computed after
        /// skipping, float bounds omit NaN, `String` bounds of a fixed-length array keep padding, other types may lack bounds.
        bool canSkipDataByStatisticsOf(const ColumnWithTypeAndName & column) const;
        /// A row-level filter (row policy) is not stored here and does not change the headers. The source
        /// applies it via `FormatFilterInfo` and keeps its input columns, because:
        /// - `DEFAULT` expressions are computed after the format applied the filter and can depend on these columns;
        /// - the output header of the reading step must not change when `optimizePrewhere` adds PREWHERE,
        ///   because the steps above were built for the initial header.
        PrewhereInfoPtr prewhere_info;
    };

    /// Inputs reachable by storage-level pushdown consumers. Pass to splitFilterDagForAllowedInputs to drop IN-subqueries which can't be used.
    Block buildAllowedFilterInputs(
        const StorageSnapshotPtr & storage_snapshot,
        const Block & source_header,
        const PrewhereInfoPtr & prewhere_info,
        const FilterDAGInfoPtr & row_level_filter);

    /// Whether reading `format_name` pushes the filter down to a `KeyCondition` that needs the
    /// IN-subquery sets to be materialised before the read starts. Every read step over a file-like
    /// storage must agree on this, otherwise the pushdown silently becomes a no-op on one
    /// entrypoint while working on another.
    bool formatNeedsEagerKeyConditionSets(const String & format_name);

    bool formatSkipsDataByStatistics(const String & format_name, const FormatSettings & format_settings);

    /// Whether the reader of `format_name` drops the rows beyond the threshold of `ORDER BY ... LIMIT` on a column of
    /// `sort_column_type` (`FormatFilterInfo::top_k_filter`). The sort stops filtering by its own threshold once the
    /// reader does. The Vortex scan does it for these types with the filter pushdown, see
    /// `VortexExpressionConverter::tryConvertTopKThreshold`.
    bool formatSupportsTopKDynamicFilter(const String & format_name, const DataTypePtr & sort_column_type, const FormatSettings & format_settings);

    /// Eagerly materialise IN-subquery sets that a format-level KeyCondition can consume.
    void prepareEagerKeyConditionSets(
        const std::shared_ptr<const ActionsDAG> & filter_actions_dag,
        const StorageSnapshotPtr & storage_snapshot,
        const Block & source_header,
        const PrewhereInfoPtr & prewhere_info,
        const FilterDAGInfoPtr & row_level_filter,
        const ContextPtr & context);

    struct PrepareReadingFromFormatHiveParams
    {
        /// Columns which exist inside data file.
        NamesAndTypesList file_columns;
        /// Columns which are read from path to data file.
        /// (Hive partition columns).
        UnorderedMapWithMemoryTracking<std::string, DataTypePtr> hive_partition_columns_to_read_from_file_path_map;
    };

    /// Get all needed information for reading from data in some input format.
    ///
    /// `supports_tuple_elements` controls whether the format can read some subcolumns directly.
    /// If true, we'll request tuple elements such as `t.x`, and fixed `JSON`/`Dynamic` subcolumns
    /// when the type declares them. Unsupported subcolumns still fall back to the storage column
    /// and are extracted by `ExtractColumnsTransform` later in the pipeline.
    /// Note: currently `supports_tuple_elements` just means `ParquetV3BlockInputFormat`.
    ReadFromFormatInfo prepareReadingFromFormat(
        const Strings & requested_columns,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context,
        bool supports_subset_of_columns,
        bool supports_tuple_elements = false,
        const PrepareReadingFromFormatHiveParams & hive_parameters = {});

    /// Returns columns_to_read from file.
    /// A declared `JSON` path is read directly only if `storage_columns` is passed, and not when its parent column has
    /// a default expression in `storage_columns`: the default is evaluated for the whole parent column when it is absent from the file.
    Names filterTupleColumnsToRead(NamesAndTypesList & requested_columns, const ColumnsDescription * storage_columns = nullptr);

    /// Returns columns that file-like storages can use in `PREWHERE` for this exact format.
    /// Top-level columns come from metadata. Format-readable subcolumns are added only for
    /// formats whose reader can consume the corresponding subpath directly.
    NameSet getSupportedPrewhereColumnsForFormat(
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & context,
        const String & format_name,
        const std::optional<FormatSettings> & format_settings,
        const NamesAndTypesList & exclude);

    ReadFromFormatInfo updateFormatPrewhereInfo(const ReadFromFormatInfo & info, const PrewhereInfoPtr & prewhere_info);

    /// Removes the PREWHERE inputs at `unneeded_output_positions` from the output. The format still reads them for PREWHERE.
    /// Only for a source that gives PREWHERE to the format of every file unchanged.
    /// Returns the removed positions, or nullopt if nothing is removed.
    std::optional<VectorWithMemoryTracking<size_t>> removeUnusedPrewhereInputsFromFormatInfo(
        ReadFromFormatInfo & info, const FilterDAGInfoPtr & row_level_filter, const VectorWithMemoryTracking<size_t> & unneeded_output_positions);

    bool canRemoveUnusedPrewhereInputsFromFormatInfo(const ReadFromFormatInfo & info, const FilterDAGInfoPtr & row_level_filter);

    /// Lazy materialization (see optimizeLazyMaterialization2): split `info` into the info for the
    /// main reading pass and the info for the lazy reading pass. The physical columns that the
    /// format reads and nothing needs before the LIMIT (i.e. that are not in `required_names`, not
    /// inputs of the PREWHERE, not virtual or hive partition columns, and not
    /// pinned by a `DEFAULT` expression dependency) are deferred to the lazy pass. On success,
    /// `info` is reduced to the remaining columns with a `__global_row_index` UInt64 column
    /// appended to its source header, and the returned info describes the deferred columns alone
    /// (no virtual columns, no filters). Returns std::nullopt (leaving `info` untouched) if there
    /// is nothing to defer.
    std::optional<ReadFromFormatInfo> splitLazilyReadColumnsFromFormatInfo(ReadFromFormatInfo & info, const NameSet & required_names);

    /// Returns the serialization hints from the insertion table (if it's set in the Context).
    SerializationInfoByName getSerializationHintsForFileLikeStorage(const StorageMetadataPtr & metadata_snapshot, const ContextPtr & context);

    /// Clamp the user-controlled max_streams_for_files_processing_in_cluster_functions setting to the
    /// same ceiling max_threads gets. The value flows into both num_streams and max_num_streams of the
    /// *Cluster read steps and drives pipes.reserve()/pipe.resize(); unbounded it can overflow the pipe
    /// vector (std::length_error) or exhaust memory.
    size_t clampClusterFunctionNumStreams(UInt64 num_streams);

    /// True if nothing reads the values of the columns of this read: a cached row count can then be returned as one chunk.
    bool readsOnlyRowCount(const SelectQueryInfo & query_info, const ReadFromFormatInfo & info);

    /// Spreads the output of a read whose streams take whole files over `resize_to` threads: fewer streams are resized;
    /// otherwise, unless `keep_streams` (a read that may be in order or only counts rows), a stream that has run out of files
    /// takes the chunks that the other streams of its group cannot pass on yet. With many streams, a group has at least
    /// `min_streams_per_group` streams, as in `Pipe::resize`.
    void resizeOutputAfterReading(Pipe & pipe, size_t resize_to, bool keep_streams, size_t min_streams_per_group);
}
