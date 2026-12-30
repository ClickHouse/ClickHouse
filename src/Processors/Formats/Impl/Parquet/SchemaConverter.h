#pragma once

#include <Processors/Formats/Impl/Parquet/Reader.h>
#include <Processors/Formats/Impl/Parquet/VariantUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <memory>

namespace DB
{

class ColumnMapper;

}

namespace DB::Parquet
{

/// Checks that the schema tree, as described by the `num_children` fields from the file, fits in
/// `FileMetaData::schema`. `Reader::readFileFooter` calls it, and the code that walks the schema
/// (`SchemaConverter`, `schemaHasLeaf`) relies on it for bounds.
void checkSchemaTree(const parq::FileMetaData & file_metadata);

/// Whether the schema has a primitive column with this path, the names of its elements joined with '.'.
bool schemaHasLeaf(const parq::FileMetaData & file_metadata, std::string_view path);

/// The index in `FileMetaData::schema` of the first element, a primitive column or a group, with this path.
std::optional<size_t> findSchemaElement(const parq::FileMetaData & file_metadata, std::string_view path);

/// Converting parquet schema to clickhouse schema + information for decoding.
/// Used both for schema inference and for reading.
struct SchemaConverter
{
    using PrimitiveColumnInfo = Reader::PrimitiveColumnInfo;
    using OutputColumnInfo = Reader::OutputColumnInfo;
    using ParsedObjectSourceInfo = Reader::ParsedObjectSourceInfo;
    using VariantSourceInfo = Reader::VariantSourceInfo;
    using LevelInfo = Reader::LevelInfo;

    /// Its column chunks are parsed only where needed, see getGeoTypeFromGeospatialStatistics.
    const FileFooter & file_footer;
    const parq::FileMetaData & file_metadata;
    const ReadOptions & options;
    const Block * sample_block;
    const ColumnMapper * column_mapper = nullptr;
    VectorWithMemoryTracking<String> external_columns;
    /// A path longer than this cannot be equal to the name of a requested column.
    size_t max_requested_name_size = 0;

    VectorWithMemoryTracking<PrimitiveColumnInfo> primitive_columns;
    VectorWithMemoryTracking<ParsedObjectSourceInfo> parsed_object_sources;
    VectorWithMemoryTracking<VariantSourceInfo> variant_sources;
    VectorWithMemoryTracking<OutputColumnInfo> output_columns;
    size_t variant_source_state_slots = 0;
    size_t variant_metadata_state_slots = 0;

    size_t schema_idx = 1;
    size_t primitive_column_idx = 0;
    VectorWithMemoryTracking<LevelInfo> levels;
    /// Actual recursion depth of processSubtree. Tracked unconditionally because the def-level
    /// counter only advances for OPTIONAL/REPEATED nodes, so REQUIRED-group nesting would bypass it.
    size_t recursion_depth = 0;
    /// >0 while recursing inside a physically-nullable Tuple group (OPTIONAL group requested as
    /// Nullable(Tuple(...)) and eligible for lossless reading). Leaves under it get
    /// PrimitiveColumnInfo::group_nullable set: their definition-level null map equals the group
    /// null map, so we keep it and later wrap the assembled ColumnTuple in ColumnNullable.
    size_t nullable_tuple_group_depth = 0;
    /// >0 while recursing a requested group whose null map may have to be read from one of its leaves.
    size_t group_null_map_leaves_depth = 0;
    /// Two requested columns have names that are equal case-insensitively, and there is no column_mapper.
    bool requested_case_variants = false;

    /// The key is the parquet column name, without ColumnMapper.
    UnorderedMapWithMemoryTracking<String, GeoColumnMetadata> geo_columns;
    UnorderedMapWithMemoryTracking<String, String> clickhouse_variant_type_hints;
    UnorderedSetWithMemoryTracking<String> clickhouse_variant_wrapper_paths;
    bool has_clickhouse_variant_wrapper_paths_metadata = false;
    /// Dot-joined paths of all elements of the file schema (lowercase if matching is case-insensitive).
    /// Filled only when reading, if some requested column has a dot in its name.
    UnorderedSetWithMemoryTracking<String> schema_element_paths;

    /// Indexed like `file_metadata.schema`: the field ids an Iceberg name mapping assigns; empty without a mapping.
    VectorWithMemoryTracking<std::optional<Int64>> name_mapped_field_ids;

    /// If precomputed_geo_columns has a value it is used directly (including the empty-map case)
    /// and the constructor skips parsing the "geo" key-value metadata. This ensures that a
    /// failed parse caught by the caller (which leaves an empty map) does not cause
    /// SchemaConverter to re-parse and rethrow. Pass std::nullopt to let SchemaConverter
    /// parse according to its own settings.
    SchemaConverter(const FileFooter &, const ReadOptions &, const Block *,
                    std::optional<UnorderedMapWithMemoryTracking<String, GeoColumnMetadata>> precomputed_geo_columns = std::nullopt);

    void prepareForReading();
    NamesAndTypesList inferSchema();

    /// Fills `name_mapped_field_ids`; called by `prepareForReading`, or before it by a caller that needs the field ids.
    void assignFieldIdsFromNameMapping();
    /// The field id of the element in the file, or the one the name mapping assigns to it.
    [[nodiscard]] std::optional<Int64> getFieldId(const parq::SchemaElement & element) const;

private:
    /// If we interpret the parquet schema tree in a straightforward way, ignoring List/Map type
    /// annotations, we get some extra layers of tuples:
    /// Instead of `foo Array(Int64)` we'd get `foo Tuple(list Array(Tuple(element Int64)))`.
    /// Instead of `bar Map(String, Int64)` we'd get `bar Tuple(key_value Array(Tuple(key String, value Int64)))`.
    /// To avoid adding these extra Tuple layers, we have this enum that tells a recursive call
    /// where it is located in the group of SchemaElement-s representing a List/Map.
    enum class SchemaContext
    {
        None,
        MapTuple,
        MapTupleAsPlainTuple,
        MapKey,
        ListTuple,
        ListElement,
    };

    struct VariantTraversalContext
    {
        bool inside_typed_value = false;
        /// The size of the name of the outermost `VARIANT` column above `typed_value`. The part of the name after it
        /// consists of object keys, which are matched case-sensitively.
        size_t typed_value_root_name_size = 0;
        bool suppress_name_component = false;
        bool skip_requested_lookup = false;
        size_t metadata_column_idx = UINT64_MAX;
        size_t metadata_schema_idx = UINT64_MAX;
        VectorWithMemoryTracking<LevelInfo> metadata_levels;
        std::shared_ptr<std::optional<size_t>> shared_metadata_primitive;
    };

    /// Parameters of a recursive call that traverses a subtree, corresponding to a parquet SchemaElement.
    struct TraversalNode
    {
        /// Assigned by the caller.
        SchemaContext schema_context = SchemaContext::None;

        /// These fields are assigned by the caller, then updated by the callee.
        /// E.g. name is initially the parent element's name, then the callee appends a path
        /// component to it.
        ///
        /// If there's ColumnMapper, `name` is the mapped name (clickhouse column name), while
        /// `parquet_name` is the name according to the parquet schema.
        /// If `parquet_name` is nullopt, the clickhouse and parquet names are equal.
        String name;
        std::optional<String> parquet_name;
        /// ColumnMapper's path of the node, if it differs from `name`: the mapper names a list element
        /// `l.element`, while `name` is `l`. The mapped names of the children are relative to it.
        std::optional<String> column_mapper_path;
        /// The paths of the `ClickHouse` `VARIANT` metadata in the footer (`clickhouse_variant_wrapper_paths` and
        /// `clickhouse_variant_type_hints`). Built only if the file has such metadata, see `track_schema_path` and
        /// `track_type_hint_path`: copying them to every child would cost O(children x name length).
        String schema_path;
        String type_hint_path;
        bool track_schema_path = false;
        bool track_type_hint_path = false;
        DataTypePtr type_hint;
        bool requested = false;
        /// Index of the key_value tuple element not read, for a requested map read by one side. Not inherited by recursive calls.
        std::optional<size_t> map_element_to_skip;
        /// Which of the requested columns matching the element it is read for. Not inherited by recursive calls.
        size_t match = 0;
        bool inside_skipped_map_element = false;
        std::optional<VariantTraversalContext> variant;
        /// The element or one of its ancestors is not in the data lake schema (see useColumnMapperIfNeeded).
        bool not_in_datalake_schema = false;
        /// The element is in the place of a map key, a map value or a list element that is absent from the file (see AbsentField),
        /// or inside it: it is a part of another field, so it is not a column of the table whatever name and field id it has.
        bool inside_absent_field = false;

        /// These are assigned by the callee.
        const parq::SchemaElement * element = nullptr;
        std::optional<size_t> output_idx; // index in output_columns
        size_t matches = 0; // how many requested columns match the element
        bool is_requested_column = false; // the element is a requested column itself, not a part of one

        /// Set if `name` and `parquet_name` are borrowed from the parent, which takes them back
        /// truncated to these sizes in `takeBackPath`.
        struct LentPath
        {
            size_t name_size = 0;
            std::optional<size_t> parquet_name_size;
        };
        std::optional<LentPath> lent_path;

        [[nodiscard]] const String & getParquetName() const
        {
            return parquet_name.has_value() ? *parquet_name : name;
        }

        [[nodiscard]] const String & getColumnMapperPath() const
        {
            return column_mapper_path.has_value() ? *column_mapper_path : name;
        }

        [[nodiscard]] String getNameForLogging() const
        {
            if (parquet_name.has_value() && *parquet_name != name)
                return fmt::format("{} (mapped to {})", *parquet_name, name);
            return name;
        }

        void appendNameComponent(const String & parquet_field_name, std::string_view mapped_field_name)
        {
            if (column_mapper_path.has_value())
            {
                if (!column_mapper_path->empty())
                    *column_mapper_path += ".";
                *column_mapper_path += mapped_field_name;
            }
            if (!name.empty())
                name += ".";
            name += mapped_field_name;
            appendTypeHintPathComponent(mapped_field_name);
            if (parquet_name.has_value() || mapped_field_name != parquet_field_name)
            {
                if (parquet_name.has_value())
                    *parquet_name += ".";
                else
                    parquet_name.emplace();
                *parquet_name += parquet_field_name;
            }
        }

        void appendSchemaPathComponent(const String & parquet_field_name)
        {
            if (track_schema_path)
                schema_path = appendVariantMetadataPath(schema_path, parquet_field_name);
        }

        void appendTypeHintPathComponent(std::string_view field_name)
        {
            if (track_type_hint_path)
                type_hint_path = appendVariantMetadataPath(type_hint_path, field_name);
        }

        TraversalNode prepareToRecurse(SchemaContext schema_context_, DataTypePtr type_hint_, bool lend_path)
        {
            std::optional<LentPath> lent;
            String lent_name;
            std::optional<String> lent_parquet_name;
            if (lend_path)
            {
                lent = LentPath{.name_size = name.size(), .parquet_name_size = parquet_name ? std::optional(parquet_name->size()) : std::nullopt};
                lent_name = std::exchange(name, String{});
                lent_parquet_name = std::exchange(parquet_name, std::nullopt);
            }
            TraversalNode res = *this;
            if (lend_path)
            {
                res.name = std::move(lent_name);
                res.parquet_name = std::move(lent_parquet_name);
            }
            res.lent_path = lent;
            res.schema_context = schema_context_;
            res.type_hint = std::move(type_hint_);
            res.map_element_to_skip.reset();
            res.match = 0;
            res.element = nullptr;
            res.output_idx.reset();
            res.matches = 0;
            res.is_requested_column = false;
            return res;
        }

        void takeBackPath(TraversalNode & child)
        {
            if (!child.lent_path)
                return;
            chassert(child.name.size() >= child.lent_path->name_size);
            name = std::move(child.name);
            name.resize(child.lent_path->name_size);
            if (child.lent_path->parquet_name_size)
            {
                chassert(child.parquet_name && child.parquet_name->size() >= *child.lent_path->parquet_name_size);
                parquet_name = std::move(child.parquet_name);
                parquet_name->resize(*child.lent_path->parquet_name_size);
            }
            else
                parquet_name.reset();
            child.lent_path.reset();
        }
    };

    /// Every leaf under an array or under a group counted by group_null_map_leaves_depth, in schema order, so the leaves of a
    /// subtree are a contiguous range.
    struct LeafInArray
    {
        size_t schema_idx = 0;
        size_t column_idx = 0;
        VectorWithMemoryTracking<LevelInfo> levels;
    };
    VectorWithMemoryTracking<LeafInArray> leaves_in_arrays;

    /// A tuple inside an array that is not requested as a whole. A requested subcolumn of an element
    /// it does not have (`arr.missing`) takes the array sizes from it.
    struct TupleInArray
    {
        String name;
        String column_mapper_path;
        size_t schema_idx = 0;
        size_t leaves_start = 0;
        size_t leaves_end = 0;
        VectorWithMemoryTracking<LevelInfo> levels;
    };
    VectorWithMemoryTracking<TupleInArray> tuples_in_arrays;

    /// A map key, a map value or a list element of the ColumnMapper that is absent from the file: the file has a field with
    /// another field id in its place. These are fields with their own ids, like the fields of a struct, so that field is not
    /// read by its position (https://iceberg.apache.org/spec/#column-projection).
    struct AbsentField
    {
        /// The path of the field in the ColumnMapper (`m.key`, `m.value`, `l.element`) and its field id.
        String field;
        Int64 field_id = 0;
        /// The field in its place and its field id in the file or in the name mapping.
        String name_in_file;
        std::optional<Int64> field_id_in_file;
        /// The column of the map or list, for exception messages.
        String column_name;
        bool required = false;

        /// A field absent from a file is NULL, so only an optional one can be absent.
        void throwIfRequired() const;
    };

    /// A list that is not requested as a whole and whose element is absent from the file. Nothing of the file is a part of
    /// its elements, so a requested column inside them (`list.x`, if they are structs) is not in the file either.
    struct AbsentListElement
    {
        /// Of the list.
        String name;
        AbsentField element;
        size_t leaves_start = 0;
        size_t leaves_end = 0;
        /// Down to the repeated field of the list.
        VectorWithMemoryTracking<LevelInfo> levels;
    };
    VectorWithMemoryTracking<AbsentListElement> absent_list_elements;

    void checkHasColumns();
    /// With `case_insensitive_column_matching`, only the first `case_insensitive_prefix_size` characters of `prefix`
    /// are matched case-insensitively. The rest are keys of a shredded `VARIANT` object, which are case-sensitive.
    [[nodiscard]] bool requestedNameHasPrefix(std::string_view name, std::string_view full_prefix, size_t case_insensitive_prefix_size) const;
    [[nodiscard]] bool hasRequestedDescendantColumn(const String & prefix, size_t case_insensitive_prefix_size = SIZE_MAX) const;
    [[nodiscard]] VectorWithMemoryTracking<std::pair<size_t, String>> collectRequestedSubcolumns(
        const String & prefix, size_t case_insensitive_prefix_size = SIZE_MAX) const;
    void initVariantMetadataPathTracking(TraversalNode & node) const;
    void checkSchemaReadDepth(size_t depth) const;
    [[nodiscard]] size_t schemaIdxAfterSubtree(size_t idx, size_t depth) const;
    size_t collectSchemaElementPaths(size_t idx, const String & prefix, size_t depth);
    size_t getOrAddVariantMetadataPrimitive(const TraversalNode & node, const String & name);
    size_t addParsedObjectSource(size_t primitive_idx, String storage_name, DataTypePtr parsed_object_type);
    size_t addVariantSource(
        size_t metadata_primitive_idx,
        size_t value_primitive_idx,
        size_t typed_value_output_idx,
        bool string_output_uses_json,
        bool typed_value_requires_parent_metadata_mapping,
        bool rows_deeper_than_metadata);
    static void addPrimitiveDependency(OutputColumnInfo & output, size_t primitive_idx);
    void addOutputDependencies(OutputColumnInfo & output, const OutputColumnInfo & dependency_output);
    size_t addVariantPrimitiveColumnAt(
        const parq::SchemaElement & element,
        size_t parquet_column_idx,
        size_t parquet_schema_idx,
        const VectorWithMemoryTracking<LevelInfo> & parent_levels,
        const String & name,
        bool output_nullable,
        bool preserve_unexpanded_nullable = false);

    /// Whether the children of `node` can borrow its path: nothing below it can be requested.
    [[nodiscard]] bool canLendPath(const TraversalNode & node) const;

    /// Adds the field id of `element` to the ids of its level; an element without one leaves the ids unknown, unless the
    /// name mapping is used: then the element is not in the table.
    void addFieldIdOfLevel(const parq::SchemaElement & element, std::optional<UnorderedSetWithMemoryTracking<Int64>> & level_field_ids) const;

    void processSubtree(TraversalNode & node, size_t depth);
    void processSubtreeImpl(TraversalNode & node, size_t depth);

    /// These functions are used by processSubtree for different kinds of SchemaElement.
    /// Return true if the schema element was recognized as the corresponding kind,
    /// even if no output column needs to be produced.
    bool processSubtreePrimitive(TraversalNode & node);
    bool processSubtreeVariant(TraversalNode & node, size_t depth);
    bool processSubtreeVariantTypedWrapper(TraversalNode & node, size_t depth);
    bool processSubtreeMap(TraversalNode & node, size_t depth);
    bool processSubtreeArrayOuter(TraversalNode & node, size_t depth);
    bool processSubtreeArrayInner(TraversalNode & node, size_t depth);
    void processSubtreeTuple(TraversalNode & node, size_t depth);
    bool processSubtreeDynamic(TraversalNode & node, size_t depth);

    void skipSchemaSubtree(size_t depth);
    size_t addVariantPrimitiveColumn(
        const parq::SchemaElement & element,
        const String & name,
        bool output_nullable,
        bool preserve_unexpanded_nullable = false);

    /// The sizes of an array are stored only in the leaves under it. Adds a primitive column with
    /// PrimitiveColumnInfo::levels_only_arrays = `arrays` and no output, for one of the leaves
    /// leaves_in_arrays[leaves_start, leaves_end). Returns its index in primitive_columns, or nullopt if no leaf is read.
    /// With group_nulls, the leaf's nulls are the group's, read as for its other leaves.
    std::optional<size_t> addLevelsOnlyPrimitive(
        size_t leaves_start, size_t leaves_end, UInt8 arrays, const String & name, bool group_nulls = false);

    /// If the requested column at `pos` is `arr.missing`, where `arr` is in tuples_in_arrays and has
    /// no element `missing`, outputs it as arrays of its `initial-default` (or of defaults, if missing columns are allowed)
    /// sized like `arr` and returns true.
    bool addMissingElementOfTupleInArray(size_t pos);

    /// If the requested column at `pos` is inside the elements of a list of absent_list_elements, outputs it as arrays sized
    /// like the list of the defaults that the elements of the column have in NULL elements of the list, and returns true.
    /// Throws if the element of the list is required.
    bool addMissingColumnOfAbsentListElement(size_t pos);

    /// Outputs the requested column at `pos` as arrays of `missing_default` (of defaults of `element_type`, if it is not set).
    /// The arrays are the ones of `array_levels`, and their sizes are read from one of leaves_in_arrays[leaves_start, leaves_end),
    /// which are under `name`. Returns false if none of them can be read.
    bool addMissingColumnInArrays(
        size_t pos, const VectorWithMemoryTracking<LevelInfo> & array_levels, size_t leaves_start, size_t leaves_end,
        const String & name, DataTypePtr element_type, std::optional<Field> missing_default);

    /// Reads a list whose element is absent from the file: `node` is the list, and the field in the place of the element is
    /// skipped. See processSubtreeArrayOuter for `has_inner_group`.
    void processSubtreeOfAbsentListElement(TraversalNode & node, const AbsentField & absent_element, bool has_inner_group, size_t depth);

    void processPrimitiveColumn(
        const parq::SchemaElement & element, DataTypePtr type_hint, bool time_as_stored_integer,
        PageDecoderInfo & out_decoder, DataTypePtr & out_decoded_type,
        DataTypePtr & out_inferred_type, std::optional<GeoColumnMetadata> geo_metadata, size_t column_idx) const;

    /// For a column with the `GEOMETRY` or `GEOGRAPHY` logical type: if `GeospatialStatistics` of
    /// all its column chunks list the same single 2D geometry type, returns that type. If any of
    /// them lists a geometry type with Z and/or M coordinates (which cannot be parsed), returns
    /// `std::nullopt`. Otherwise returns `GeoType::Mixed`.
    [[nodiscard]] std::optional<GeoType> getGeoTypeFromGeospatialStatistics(size_t column_idx) const;

    /// Returns element.name or a corresponding name from ColumnMapper.
    /// For nested tuple elements, returns just the element name like `x`, not the whole path like `t.x`.
    /// For top-level columns (when current_path is empty), returns the full mapped name to support
    /// column names with dots (e.g. `integer.col` in Iceberg).
    std::string_view useColumnMapperIfNeeded(
        const parq::SchemaElement & element, const String & current_path, bool & out_not_in_schema) const;
    /// `subnode` is the element of a list, at `schema_idx`.
    void setListElementColumnMapperPath(TraversalNode & subnode) const;

    /// Whether a requested name matches the name of `element` case-insensitively: not if the column mapper names the element by its
    /// field id, because names that differ only by case are different fields in the data lake schema.
    [[nodiscard]] bool matchesCaseInsensitively(const parq::SchemaElement & element) const;

    /// Whether the file proves the field at `path` of the ColumnMapper absent: all fields at its level of the file schema
    /// have field ids and none of them is its id.
    [[nodiscard]] bool isAbsentFromFile(const String & path) const;
    /// The `initial-default` of the column or subcolumn `path` of the field `field` of the ColumnMapper as a value of `type`,
    /// if the field is absent. `field` is a field of a struct (not a column that can have the same dot-joined name) if
    /// `is_struct_field`, else a column name or the field that has a subcolumn path.
    [[nodiscard]] std::optional<Field>
    getAbsentFieldDefault(const String & field, const String & path, const DataTypePtr & type, bool is_struct_field) const;
    /// Whether the map key, map value or list element (`name` is `key`, `value` or `element`) of the map or list `node` is
    /// absent from the file: `element` is the field in its place. It does not depend on what is requested.
    [[nodiscard]] std::optional<AbsentField> getAbsentField(
        const TraversalNode & node, std::string_view name, const parq::SchemaElement & element) const;

    /// The field ids of the top-level fields of the file, and of the fields of each of its structs by the path of the
    /// struct; nullopt if one of them has no field id.
    std::optional<UnorderedSetWithMemoryTracking<Int64>> top_level_field_ids;
    UnorderedMapWithMemoryTracking<String, std::optional<UnorderedSetWithMemoryTracking<Int64>>> struct_field_ids;
};

}
