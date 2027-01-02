#pragma once


#include <Formats/ColumnNameMaps.h>
#include <functional>
#include <memory>
#include <mutex>


#include <Core/NamesAndTypes.h>
#include <Core/Types.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/ActionsDAG.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <base/defines.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Common/SharedMutex.h>
#include <Common/VectorWithMemoryTracking.h>

#include <map>
#include <set>
#include <unordered_map>
#include <unordered_set>
namespace DB
{
struct IcebergMetadataFilesCacheCell;
}

namespace DB::Iceberg
{

/// Build a ColumnMapper carrying all Iceberg per-path metadata (field ids, string paths, optional
/// paths) from a schema `fields` array. Single wiring point shared by createColumnMapper and the
/// MultipleFileWriter INSERT path so no consumer can drift out of sync.
ColumnMapperPtr createColumnMapperFromFields(Poco::JSON::Array::Ptr fields);

ColumnMapperPtr createColumnMapper(Poco::JSON::Object::Ptr schema_object);

/// nullopt unless `key` holds an integer that fits Int32.
std::optional<Int32> tryGetInt32Value(const Poco::JSON::Object::Ptr & object, const std::string & key);

/// The `field-id` of each field of a partition spec. A spec without any gets 1000, 1001, ..., the ids Iceberg assigns to it.
std::vector<std::optional<Int32>> getPartitionSpecFieldIds(const Poco::JSON::Array::Ptr & spec_fields);

/// The table property `schema.name-mapping.default` of the metadata. nullptr when it is absent, and when it has a field id
/// under another parent than a schema of the metadata does: such a mapping was not made for these schemas, and is not used.
/// Throws ICEBERG_SPECIFICATION_VIOLATION if the property is not a name mapping.
IcebergNameMappingPtr getNameMapping(const Poco::JSON::Object::Ptr & metadata_object);

/// Iceberg has no `LowCardinality`. A `LowCardinality(T)` column is stored as a column of the type `T`, and the ids of the
/// fields (columns, struct fields, list elements, map keys and values) that ClickHouse reads as `LowCardinality` are kept in
/// the table property `clickhouse.low-cardinality-field-ids`. Other engines do not use the property and keep it.
using LowCardinalityFieldIds = std::set<Int32>;

/// The value of the property is a JSON object from a schema id to the ids of the `LowCardinality` fields, e.g.
/// `{"0":[2,5],"3":[2]}`. An entry is for its schema and for the schemas with greater ids up to the next entry.
/// So a schema keeps its types whatever is done to the table later, as a schema-id is immutable per the Iceberg spec:
/// ClickHouse writes an entry when it adds a schema with other `LowCardinality` fields than the entry before it gives,
/// and a schema added by another engine has the `LowCardinality` fields of the schemas before it.
struct LowCardinalityFieldIdsBySchemaId
{
    std::map<Int32, LowCardinalityFieldIds> entries;

    /// The `LowCardinality` fields of the schema. It may list fields that the schema does not have.
    [[nodiscard]] const LowCardinalityFieldIds & get(Int32 schema_id) const;
};

/// Throws ICEBERG_SPECIFICATION_VIOLATION if the property is not what is described above.
LowCardinalityFieldIdsBySchemaId getLowCardinalityFieldIds(const Poco::JSON::Object::Ptr & metadata_object);

/// Makes `field_ids` the `LowCardinality` fields of the schema `schema_id`, which is a schema that is being added
/// with the greatest id. Changes the property only if the entries before it give other fields.
void setLowCardinalityFieldIds(Poco::JSON::Object::Ptr metadata_object, Int32 schema_id, const LowCardinalityFieldIds & field_ids);

/// Partition specs of the table metadata, or nullptr if there are none. Format version 1 metadata written before
/// `partition-specs` existed has only `partition-spec`: the fields of the only spec, whose id is 0.
Poco::JSON::Array::Ptr tryGetPartitionSpecs(const Poco::JSON::Object::Ptr & metadata);

/// Whether one of the partition specs `specs` (nullptr: none) has the fields `fields`.
bool hasPartitionSpecWithFields(const Poco::JSON::Array::Ptr & specs, const Poco::JSON::Array::Ptr & fields);

/// The `initial-default` of the schema field `field` as a value of its ClickHouse type `type`, or nullopt if the field
/// has none. Throws ICEBERG_SPECIFICATION_VIOLATION if the default is malformed.
std::optional<Field> getIcebergInitialDefault(const Poco::JSON::Object::Ptr & field, const DataTypePtr & type);

/**
 * Iceberg supports the following data types (see https://iceberg.apache.org/spec/#schemas-and-data-types):
 * - Primitive types:
 *   - boolean
 *   - int
 *   - long
 *   - float
 *   - double
 *   - decimal(P, S)
 *   - date
 *   - time (time of day in microseconds since midnight)
 *   - timestamp (in microseconds since 1970-01-01)
 *   - timestamptz (timestamp with timezone, stores values in UTC timezone)
 *   - timestamp_ns (in nanoseconds since 1970-01-01, format version 3+)
 *   - timestamptz_ns (timestamp with timezone in nanoseconds, format version 3+)
 *   - string
 *   - uuid
 *   - fixed(L) (fixed-length byte array of length L)
 *   - binary
 * - Complex types:
 *   - struct(field1: Type1, field2: Type2, ...) (tuple of typed values)
 *   - list(nested_type)
 *   - map(Key, Value)
 *
 * Example of table schema in metadata:
 * {
 *     "type" : "struct",
 *     "schema-id" : 0,
 *     "fields" : [
 *     {
 *         "id" : 1,
 *         "name" : "id",
 *         "required" : false,
 *         "type" : "long"
 *     },
 *     {
 *         "id" : 2,
 *         "name" : "array",
 *         "required" : false,
 *         "type" : {
 *             "type" : "list",
 *             "element-id" : 5,
 *             "element" : "int",
 *             "element-required" : false
 *     },
 *     {
 *         "id" : 3,
 *         "name" : "data",
 *         "required" : false,
 *         "type" : "binary"
 *     }
 * }
 */
class IcebergSchemaProcessor
{
    static std::string default_link;
    static Names default_path;

    using Node = ActionsDAG::Node;

public:
    /// Where a schema copy being registered comes from. metadata.json is the authoritative source;
    /// the 'schema' key of a manifest file header is only a snapshot of the table schema at the time
    /// the manifest was written. A schema that came from a manifest is never authoritative: it is
    /// replaced by the metadata.json copy of the same schema-id whenever that one is registered, and
    /// it may be ignored if it conflicts with an already registered metadata.json copy.
    enum class SchemaSource
    {
        Metadata,
        ManifestFile,
    };

    explicit IcebergSchemaProcessor(bool allow_geo_parser_ = false, String timezone_for_timestamptz_ = "UTC")
        : allow_geo_parser(allow_geo_parser_)
        , timezone_for_timestamptz(std::move(timezone_for_timestamptz_))
    {
    }

    void addIcebergTableSchema(
        Poco::JSON::Object::Ptr schema_ptr,
        SchemaSource source = SchemaSource::Metadata,
        bool tolerate_conflicting_manifest_schemas = false);
    /// Registers a manifest file schema without `schema-id` and returns the id it is registered under: 0 if metadata.json binds 0
    /// to the same fields, else a negative id derived from the fields.
    Int32 addIcebergTableSchemaWithoutId(Poco::JSON::Object::Ptr schema_ptr);
    /// Whether the id was made by `addIcebergTableSchemaWithoutId` for a schema that is not a schema of metadata.json.
    /// Such an id exists only inside ClickHouse and must not be written to a file. The ids of the specification are not negative.
    static bool isSchemaIdWithoutExternalIdentity(Int32 id) { return id < 0; }
    /// The columns of the table with this schema. They have `LowCardinality` types for the fields that the table
    /// properties name, see `LowCardinalityFieldIdsBySchemaId`, and so do the results of `getSchemaTransformationDagByIds`.
    std::shared_ptr<NamesAndTypesList> getClickHouseTableSchemaById(Int32 id);
    std::shared_ptr<const ActionsDAG> getSchemaTransformationDagByIds(Int32 old_id, Int32 new_id);
    /// The name and the type of a field of the schema. The type is the type of its values, without `LowCardinality`:
    /// it is for the partition values and the statistics of data files, which are values.
    NameAndTypePair getFieldCharacteristics(Int32 schema_version, Int32 source_id) const;
    std::optional<NameAndTypePair> tryGetFieldCharacteristics(Int32 schema_version, Int32 source_id) const;

    /// Element path of a field from the root of its top-level column, one segment per nesting level.
    Names getFieldPath(Int32 schema_version, Int32 source_id) const;
    std::optional<Names> tryGetFieldPath(Int32 schema_id, Int32 field_id) const;
    /// The id of the field with this element path, if the schema has it.
    std::optional<Int32> tryGetFieldIdByPath(Int32 schema_id, const Names & path) const;

    /// Whether exactly one column or subcolumn of this schema's ClickHouse type flattens to `flat_name`.
    bool flatNameIdentifiesOneColumn(Int32 schema_id, const String & flat_name) const;
    NamesAndTypesList tryGetFieldsCharacteristics(Int32 schema_id, const std::vector<Int32> & source_ids) const;
    std::optional<Int32> tryGetColumnIDByName(Int32 schema_id, const std::string & name) const;
    Poco::JSON::Object::Ptr getIcebergTableSchemaById(Int32 id) const;
    bool hasClickHouseTableSchemaById(Int32 id) const;
    bool isSchemaRegisteredFromMetadata(Int32 id) const;

    static DataTypePtr getSimpleType(const String & type_name, bool allow_geo_parser = true, const String & timezone_for_timestamptz = "UTC");

    /// Reconstructs one schema field's ClickHouse type exactly as the read path does, so the
    /// write-side schema check can compare Iceberg-equivalent types instead of raw ones.
    static DataTypePtr getFieldTypeFromIcebergField(const Poco::JSON::Object::Ptr & field, bool allow_geo_parser);

    /// The first Iceberg spec violation in `schema`, or nullopt: a field, list element, map key or value without the members
    /// its type needs, or invalid geo type parameters. With `is_table_schema`, also a non-`struct` schema or an
    /// `identifier-field-ids` entry that is not a required primitive field outside lists, maps and optional structs.
    static std::optional<String> findSchemaViolation(const Poco::JSON::Object & schema, bool is_table_schema);

    /// Throws ICEBERG_SPECIFICATION_VIOLATION for the first invalid schema of a metadata.json: an entry of `schemas`,
    /// or the legacy `schema` when there is no `schemas`.
    static void checkTableSchemas(const Poco::JSON::Object & metadata);

    /// With `struct_paths`, also the paths of `ColumnMapper::getIcebergStructPath`.
    static ColumnNameToFieldId traverseSchema(Poco::JSON::Array::Ptr schema, ColumnMapper::StructPaths * struct_paths = nullptr);

    /// The largest field id in `schema`, nested ids included.
    static Int64 getMaxFieldId(Poco::JSON::Array::Ptr schema);

    /// Whether the Iceberg spec allows to promote the primitive type `old_type` to `new_type` (or they are the same).
    static bool allowPrimitiveTypeConversion(const String & old_type, const String & new_type);

    /// Paths whose Iceberg logical type is `string` (not `binary`); both read as DataTypeString.
    static ColumnMapper::Paths collectIcebergStringPaths(Poco::JSON::Array::Ptr schema);

    /// Paths whose Iceberg field is `optional` (required=false). A complex container is never
    /// Nullable in the ClickHouse type, so a writer emitting Iceberg `required` must consult this.
    static ColumnMapper::Paths collectIcebergOptionalPaths(Poco::JSON::Array::Ptr schema);

    /// Field ids (including nested ones) whose Iceberg type is `time`.
    static ColumnMapper::FieldIds collectIcebergTimeFieldIds(Poco::JSON::Array::Ptr schema);

    /// Field ids (including nested ones) whose Iceberg type is `type_name`.
    static ColumnMapper::FieldIds collectIcebergFieldIdsOfType(Poco::JSON::Array::Ptr schema, const String & type_name);

    /// Canonical Iceberg type names of the primitive fields (including nested ones), by field id.
    static std::unordered_map<Int64, String> collectIcebergPrimitiveTypesById(Poco::JSON::Array::Ptr schema);

    /// The effective `initial-default` of the fields (including nested ones) that have one, by the paths of `traverseSchema`.
    static ColumnMapper::IcebergInitialDefaults collectIcebergInitialDefaults(Poco::JSON::Array::Ptr schema);

    void registerSnapshotWithSchemaId(Int64 snapshot_id, Int32 schema_id);

    /// Calls `process` once per metadata.json cell; a concurrent call for the same cell waits and then skips it.
    void processMetadataJSONOnce(const std::shared_ptr<IcebergMetadataFilesCacheCell> & metadata_cell, const std::function<void()> & process);
    Int32 getSchemaIdForSnapshot(Int64 snapshot_id) const;
    std::optional<Int32> tryGetSchemaIdForSnapshot(Int64 snapshot_id) const;
    /// The field ids of the schema `schema_id` (top level and in structs) that the manifests may describe wrongly for a data
    /// file without field ids, which is read through `name_mapping`: the ones to which this schema, or a schema of the
    /// metadata of the mapping, gives a name that the mapping does not map to them. The statistics and the partition values
    /// of a manifest are kept by field ids, and the columns that such a file has for these ids are not known.
    UnorderedSetWithMemoryTracking<Int64> getFieldIdsUnboundByNameMapping(const IcebergNameMapping & name_mapping, Int32 schema_id) const;

    /// The data files of which snapshots were written with the legacy `schema` of a table without `schemas`.
    /// A writer that keeps only the legacy `schema` replaces it when the schema changes, so the metadata has no earlier
    /// version of it, and a manifest without `schema` and `schema-id` in its header does not tell the schema of its data
    /// files either. Columns of a data file can be matched by name, so the names of the fields must not have changed
    /// since the file was written. The metadata can tell that in two ways.
    /// It cannot tell a rename that was committed together with a snapshot from the snapshot alone. So the legacy `schema`
    /// is used only for Parquet and ORC files (see `ManifestFileIterator::processRow`), which are matched by field ids
    /// when they have them. A file without field ids is then read by the names of the table's schema, which is how the
    /// Iceberg reference reader reads such an ORC file when the table has no name mapping: a field that the file has under
    /// another name is read as a column that the file does not have (NULL, or the default value of a required field).
    /// The statistics and the partition values of the manifest are kept by field ids, so such a file is not skipped by
    /// them (see `ProcessedManifestFileEntry::matched_by_unconfirmed_names`).
    /// With a name mapping, a Parquet file without field ids is matched through the mapping, whatever the names of the
    /// schema are (see `SchemaConverter::assignFieldIdsFromNameMapping`). A file of another format is matched by the names
    /// of the schema, so it is read only if the mapping names every field as the schema does.
    /// Only a format version 1 table can have the legacy `schema` alone, and compaction and mutations, which rewrite data
    /// files, work on later versions, so they never read a data file with the schema that this scope gives.
    struct LegacySchemaScope
    {
        Int32 schema_id = 0;
        /// The table has `schema.name-mapping.default`. A data file without field ids is matched through the mapping, and
        /// a rename adds the new name to the mapping or leaves it with the old one, so the mapping tells the fields of the
        /// files of any snapshot.
        bool of_any_snapshot = false;
        /// Without a mapping: the snapshots that the metadata lists, if it records no change after the first of them other
        /// than snapshots. The schema is then the one their data files were written with.
        std::unordered_set<Int64> snapshot_ids;
        /// `schema.name-mapping.default` names fields differently from the schema, so data files without field ids have to
        /// be read through the mapping. Only Parquet files are; a data file of another format is refused.
        bool needs_name_mapping = false;

        [[nodiscard]] bool covers(Int64 snapshot_id) const { return of_any_snapshot || snapshot_ids.contains(snapshot_id); }

        /// A name mapping tells which field a column of a data file without field ids is, as the Iceberg reference reader
        /// takes it: the file is matched through the mapping, or by the names of the schema when the mapping names every
        /// field as the schema does, which is the same. Without a mapping only the record of the commits tells it, which
        /// cannot tell a rename that was committed together with a snapshot.
        [[nodiscard]] bool namesAreConfirmedByMapping() const { return of_any_snapshot; }
    };
    using LegacySchemaScopePtr = std::shared_ptr<const LegacySchemaScope>;

    /// The scope that a metadata.json gives to its legacy `schema`; nullptr if it has `schemas` or no `schema`.
    /// `name_mapping` is `getNameMapping` of the same metadata.json.
    /// A read takes it from the metadata.json it reads, so that every manifest of the read is read by the same rule.
    static LegacySchemaScopePtr
    makeLegacySchemaScope(const Poco::JSON::Object::Ptr & metadata_object, const IcebergNameMappingPtr & name_mapping);
    /// The scope of the metadata.json registered last, nullptr once a registered one has `schemas`:
    /// for the operations that work on the latest metadata.
    LegacySchemaScopePtr getLegacySchemaScope() const;

    /// Registers what metadata.json binds: the last column id, the schemas, the schema of every snapshot and the partition specs.
    void registerMetadata(const Poco::JSON::Object::Ptr & metadata_object);

    /// Takes the `LowCardinality` fields of the schemas of a metadata.json from its table properties, see
    /// `LowCardinalityFieldIdsBySchemaId`. To be called before a schema of this metadata.json is registered by
    /// `addIcebergTableSchema`; `registerMetadata` does it itself.
    void registerLowCardinalityFieldIds(const Poco::JSON::Object::Ptr & metadata_object);
    /// The `fields` of the partition spec with this id, nullptr if it is not registered.
    /// Throws if two metadata versions bind the id to different specs.
    Poco::JSON::Array::Ptr tryGetPartitionSpecFields(Int32 spec_id) const;

    ColumnMapperPtr getColumnMapperById(Int32 id) const;

private:
    std::unordered_map<Int32, Poco::JSON::Object::Ptr> iceberg_table_schemas_by_ids TSA_GUARDED_BY(mutex);
    std::unordered_map<Int32, std::shared_ptr<NamesAndTypesList>> clickhouse_table_schemas_by_ids TSA_GUARDED_BY(mutex);
    std::map<std::pair<Int32, Int32>, std::shared_ptr<ActionsDAG>> transform_dags_by_ids TSA_GUARDED_BY(mutex);
    mutable std::map<std::pair<Int32, Int32>, NameAndTypePair> clickhouse_types_by_source_ids TSA_GUARDED_BY(mutex);
    mutable std::map<std::pair<Int32, std::string>, Int32> clickhouse_ids_by_source_names TSA_GUARDED_BY(mutex);
    mutable std::map<std::pair<Int32, Int32>, Names> clickhouse_paths_by_source_ids TSA_GUARDED_BY(mutex);
    mutable std::map<std::pair<Int32, String>, size_t> flat_name_counts TSA_GUARDED_BY(mutex);
    std::optional<Int32> current_schema_id TSA_GUARDED_BY(mutex) = 0;
    std::unordered_map<Int64, Int32> schema_id_by_snapshot TSA_GUARDED_BY(mutex);
    LegacySchemaScopePtr legacy_schema_scope TSA_GUARDED_BY(mutex);
    bool has_metadata_with_schemas TSA_GUARDED_BY(mutex) = false;
    std::unordered_map<Int32, Poco::JSON::Array::Ptr> partition_spec_fields_by_ids TSA_GUARDED_BY(mutex);
    std::unordered_set<Int32> conflicting_partition_spec_ids TSA_GUARDED_BY(mutex);
    /// Schema-ids whose registered copy came from a manifest file header and has not been confirmed
    /// by an identical metadata.json copy yet. Such a copy is replaced when metadata.json binds the
    /// schema-id to a different schema, and two manifest headers disagreeing on such a schema-id is
    /// an error, because no authoritative copy is left to decide between them.
    std::unordered_set<Int32> manifest_sourced_schema_ids TSA_GUARDED_BY(mutex);
    /// The entries of the registered metadata.json files, and the `LowCardinality` fields that every registered
    /// schema was converted to the ClickHouse types with.
    LowCardinalityFieldIdsBySchemaId low_cardinality_field_ids_of_metadata TSA_GUARDED_BY(mutex);
    std::unordered_map<Int32, LowCardinalityFieldIds> low_cardinality_field_ids_of_schemas TSA_GUARDED_BY(mutex);
    VectorWithMemoryTracking<std::weak_ptr<IcebergMetadataFilesCacheCell>> processed_metadata_json_cells TSA_GUARDED_BY(mutex);
    std::mutex metadata_json_processing_mutex;

    [[nodiscard]] bool isMetadataJSONProcessed(const std::shared_ptr<IcebergMetadataFilesCacheCell> & metadata_cell) const;

    /// Forget the schema registered for `schema_id` together with everything derived from it: the
    /// per-field lookups and the cached schema transformation DAGs in either direction. They are
    /// keyed by schema-id and never rebuilt once populated, so a stale entry would keep answering.
    void dropCachedSchema(Int32 schema_id) TSA_REQUIRES(mutex);

    /// Whether the schema is registered and was converted with other `LowCardinality` fields than the properties give it now.
    [[nodiscard]] bool hasOtherLowCardinalityFieldIds(Int32 schema_id) const TSA_REQUIRES_SHARED(mutex);

    NamesAndTypesList getSchemaType(const Poco::JSON::Object::Ptr & schema);
    /// `low_cardinality_field_ids` are the `LowCardinality` fields of the schema that the type is in.
    DataTypePtr getComplexTypeFromObject(
        const Poco::JSON::Object::Ptr & type,
        const LowCardinalityFieldIds & low_cardinality_field_ids,
        String & current_full_name,
        Names & current_path,
        bool is_subfield_of_root);
    DataTypePtr getFieldType(
        const Poco::JSON::Object::Ptr & field,
        const String & type_key,
        bool required,
        const LowCardinalityFieldIds & low_cardinality_field_ids,
        String & current_full_name = default_link,
        Names & current_path = default_path,
        bool is_subfield_of_root = false);

    /// Returns `new_holder[key]` in which every nested primitive changed by a legal promotion is replaced by the
    /// type at the same place in `old_holder` (struct fields are matched by id). The arguments are not modified.
    Poco::Dynamic::Var getTypeWithOldPrimitives(
        const Poco::JSON::Object::Ptr & old_holder, const Poco::JSON::Object::Ptr & new_holder, const String & key);
    const Node * getDefaultNodeForField(const Poco::JSON::Object::Ptr & field);

    std::shared_ptr<ActionsDAG> getSchemaTransformationDag(
        const Poco::JSON::Object::Ptr & old_schema, const Poco::JSON::Object::Ptr & new_schema, Int32 old_id, Int32 new_id);

    mutable SharedMutex mutex;
    bool allow_geo_parser = true;
    String timezone_for_timestamptz = "UTC";
};

using IcebergSchemaProcessorPtr = std::shared_ptr<IcebergSchemaProcessor>;
}
