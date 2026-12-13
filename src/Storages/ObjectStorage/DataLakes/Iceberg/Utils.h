#pragma once

#include "config.h"

#if USE_AVRO

#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>

#include <Columns/IColumn.h>
#include <Core/SortDescription.h>
#include <Storages/KeyDescription.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/CompressedReadBufferWrapper.h>
#include <IO/CompressionMethod.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>

namespace avro
{
class GenericDatum;
}

namespace DB
{
struct StorageID;
struct FormatSettings;
}

namespace DataLake
{
class ICatalog;
}

namespace DB::Iceberg
{

/// The Iceberg timestamps are UTC instants: the reference implementation reads and writes ORC with `useUTCTimestamp`,
/// so the ORC time zones of the query do not apply.
void useUTCForORCTimestamps(FormatSettings & settings);

void writeMessageToFile(
    const String & data,
    const String & filename,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context,
    const std::string & write_if_none_match,
    const std::string & write_if_match = "",
    DB::CompressionMethod compression_method = DB::CompressionMethod::None);

/// Whether a conditional write failed because another writer created or changed the object first.
bool isConditionalWriteConflict(const DB::Exception & e);

/// Writes the metadata file with If-None-Match; false means the write was not confirmed or the path already exists.
bool writeMetadataFile(
    const IcebergPathResolver & resolver,
    const DB::GeneratedMetadataFileWithInfo & metadata_file_info,
    const std::string & metadata_file_content,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context);

/// Advances the hint, creating it when requested; exact mode confirms that it resolves to this metadata file.
bool tryWriteVersionHintFile(
    const IcebergPathResolver & resolver,
    const DB::GeneratedMetadataFileWithInfo & metadata_file_info,
    const IcebergPathFromMetadata & version_hint_path,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context,
    bool create,
    bool assert_version_exactly);

/// Existing callers keep the opportunistic hint update, including updates of an already-existing hint.
bool writeMetadataFileAndVersionHint(
    const IcebergPathResolver & resolver,
    const DB::GeneratedMetadataFileWithInfo & metadata_file_info,
    const std::string & metadata_file_content,
    const IcebergPathFromMetadata & version_hint_path,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context,
    bool try_write_version_hint);

/// Removes the metadata file written by `writeMetadataFileAndVersionHint` after the catalog definitively rejected
/// the commit pointing to it, so that the next attempt, which takes the version from the catalog, can reuse its name.
void removeRejectedMetadataFile(
    const IcebergPathResolver & resolver,
    const DB::GeneratedMetadataFileWithInfo & metadata_file_info,
    DB::ObjectStoragePtr object_storage);

/// Whether `metadata` has the snapshot `snapshot_id`.
bool hasSnapshot(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id);

/// The fail points of `commitMetadataFile`, so that every writer that uses it has its own. Null means none.
struct MetadataCommitFailPoints
{
    /// The write of the metadata file is not sent, but reported as not confirmed.
    const char * lose_request = nullptr;
    /// The write of the metadata file lands, but is reported as not confirmed.
    const char * lose_response = nullptr;
    /// Pauses before checking whether an unconfirmed commit landed.
    const char * pause_before_reconciliation = nullptr;
};

/// One attempt to commit `metadata`, which adds the snapshot `new_snapshot`, on top of the base it was built on.
/// Returns true if the commit succeeded, and false if a concurrent commit won, so that nothing references the files of
/// the attempt, and the caller may remove them and retry on top of the new base.
///
/// A failed write of the metadata file or a failed update of the catalog does not mean that it did not happen.
/// `commit_outcome_unknown` is set while the files of the attempt may be referenced, and the caller must not remove them
/// while it is set, including when this function throws. It throws when the outcome stays unknown.
///
/// `read_latest_metadata` reads the latest metadata through the catalog, to check whether an unconfirmed update landed.
/// `operation` names the writer in the messages, e.g. `insert` or `compaction`.
bool commitMetadataFile(
    const IcebergPathResolver & resolver,
    const DB::GeneratedMetadataFileWithInfo & metadata_file_info,
    const IcebergPathFromMetadata & version_hint_path,
    const Poco::JSON::Object::Ptr & metadata,
    const Poco::JSON::Object::Ptr & new_snapshot,
    const String & base_catalog_metadata_location,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const DB::StorageID & table_id,
    bool create_version_hint,
    const std::function<Poco::JSON::Object::Ptr()> & read_latest_metadata,
    const MetadataCommitFailPoints & fail_points,
    std::string_view operation,
    bool & commit_outcome_unknown,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context,
    LoggerPtr log);

struct TransformAndArgument
{
    String transform_name;
    std::optional<size_t> argument;
};

std::optional<TransformAndArgument> parseTransformAndArgument(const String & transform_name_src);

/// Maps a `PARTITION BY` alias of an Iceberg date transform (e.g. `toRelativeDayNum`) to its `iceberg*` function.
String normalizeIcebergTransformFunctionName(const String & function_name);

CompressionMethod getCompressionMethodFromMetadataFile(const String & path);

/// The metadata file of the table, checked with validateTableMetadata and IcebergSchemaProcessor::checkTableSchemas.
Poco::JSON::Object::Ptr getMetadataJSONObject(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log,
    CompressionMethod compression_method,
    const std::optional<String> & table_uuid,
    const TableStorageIdentity & table_identity);

/// The same, in the cell of the metadata cache that holds it, or in a new cell if the cache is not used.
IcebergMetadataFilesCacheCellPtr getMetadataJSONManagedObject(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log,
    CompressionMethod compression_method,
    const std::optional<String> & table_uuid,
    const TableStorageIdentity & table_identity);

String readMetadataJSONString(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    bool use_metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log,
    CompressionMethod compression_method);

Poco::JSON::Object::Ptr parseMetadataJSONString(const String & metadata_json_str, const String & metadata_file_path);

/// Throws ICEBERG_SPECIFICATION_VIOLATION if the metadata file lacks a field that the Iceberg spec requires for its format version,
/// or has a field of the wrong type.
void validateTableMetadata(const Poco::JSON::Object & metadata, const String & metadata_file_path);

Poco::JSON::Object::Ptr deepCopy(const Poco::JSON::Object::Ptr & object);

/// The `manifest-list` of a snapshot that a writer builds on; writing on top of a snapshot that lists its `manifests` itself is not supported.
String getManifestListPathForWrite(const Poco::JSON::Object::Ptr & snapshot);

std::pair<Poco::Dynamic::Var, bool> getIcebergType(DataTypePtr type, Int32 & iter);
bool isIcebergVariantType(const DataTypePtr & type);
void checkIcebergTypeSupportedByFormatVersion(const Poco::Dynamic::Var & type, Int64 format_version, const String & column_name);
Poco::Dynamic::Var getAvroType(DataTypePtr type, Int32 field_id);
/// Whether `getAvroType` supports the type, i.e. a manifest partition field of this type can be written.
bool canGetAvroType(const DataTypePtr & type);

/// Spec: https://iceberg.apache.org/spec/?h=metadata.json#table-metadata-fields
std::pair<Poco::JSON::Object::Ptr, String> createEmptyMetadataFile(
    String path_location,
    const ColumnsDescription & columns,
    ASTPtr partition_by,
    ASTPtr order_by,
    ContextPtr context,
    UInt64 format_version = 2);

/// Adds the metadata compression codec from the settings to the table properties.
/// A catalog that writes the first metadata file reads the codec from there.
/// Returns the compression method.
CompressionMethod setMetadataCompressionCodecProperty(Poco::JSON::Object::Ptr metadata_object, const ContextPtr & context);

/// The default partition spec, an object with `spec-id` and `fields`. Throws ICEBERG_SPECIFICATION_VIOLATION if it can't be resolved.
Poco::JSON::Object::Ptr getDefaultPartitionSpec(const Poco::JSON::Object::Ptr & metadata);

/// Format version 1 requires `schema` (the current schema) and `partition-spec` (the default spec's fields) next to `schemas` and `partition-specs`.
void setFormatVersion1SchemaAndPartitionSpec(Poco::JSON::Object::Ptr metadata);

/// Version in a metadata file name: `N` of `v<N>.metadata.json`, `v<N>-<uuid>.metadata.json` or `<N>-<uuid>.metadata.json`.
std::optional<Int32> tryGetMetadataFileVersion(const String & file_name);

/// Parses the version out of a metadata file name: `v<N>.metadata.json`, `v<N>-<uuid>.metadata.json` or `<N>-<uuid>.metadata.json`.
/// Any other name gets version -1, so the metadata file written after it gets version 0.
MetadataFileWithInfo getMetadataFileAndVersion(const std::string & path);

/// `ignore_metadata_pointer_overrides` distrusts the version a configured pointer names
/// (`iceberg_metadata_file_path`, `version-hint.text`) and resolves by listing; the scheme that name
/// is spelled in still counts, and a listing these callers cannot order unambiguously is refused.
MetadataFileWithInfo getLatestOrExplicitMetadataFileAndVersion(
    const ObjectStoragePtr & object_storage,
    const String & table_path,
    const DataLakeStorageSettings & data_lake_settings,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    Poco::Logger * log,
    const std::optional<String> & table_uuid,
    const TableStorageIdentity & table_identity,
    CompressionMethod known_compression_method,
    bool force_fetch_latest_metadata = true,
    bool ignore_metadata_pointer_overrides = false);

struct CatalogMetadataFilePath
{
    /// Exactly as the catalog returned it, for a commit to check that the catalog still points to it.
    String location;
    /// `location` relative to the table location, for reading the file.
    String path;
};

CatalogMetadataFilePath getCatalogMetadataFilePath(const std::shared_ptr<DataLake::ICatalog> & catalog, const String & table_identifier);

MetadataFileWithInfo getLatestMetadataFileAndVersionWithCatalog(
    const ObjectStoragePtr & object_storage,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const String & table_identifier,
    const String & table_path,
    const DataLakeStorageSettings & data_lake_settings,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    Poco::Logger * log,
    const std::optional<String> & table_uuid,
    const TableStorageIdentity & table_identity,
    CompressionMethod known_compression_method,
    bool ignore_metadata_pointer_overrides = true);

std::pair<Poco::JSON::Object::Ptr, Int32> parseTableSchemaV1Method(const Poco::JSON::Object::Ptr & metadata_object);
std::pair<Poco::JSON::Object::Ptr, Int32> parseTableSchemaV2Method(const Poco::JSON::Object::Ptr & metadata_object);
std::pair<Poco::JSON::Object::Ptr, Int32> parseCurrentTableSchema(const Poco::JSON::Object::Ptr & metadata_object);
std::string normalizeUuid(const std::string & uuid);

/// Whether `cached_location` (the Iceberg `location` field of a cached metadata JSON) refers to
/// this table, identified by its storage `table_namespace` (bucket/container, e.g. from
/// `IObjectStorageConfiguration::getNamespace`), `table_root` (the storage engine's configured key
/// path, e.g. from `getPathForRead().path`), and `table_backend_type` (e.g. from
/// `IObjectStorageConfiguration::getTypeName`, used to reject cross-backend collisions such as an
/// Azure `wasb://` location matching an S3 bucket of the same name; scheme equivalences come from
/// `DataLake::tryParseStorageTypeFromString`: `file` -> Local, `s3a`/`gs`/`oss` -> S3,
/// `wasb`/`abfss` -> Azure, and a scheme it does not recognize is rejected).
/// A schemeless `cached_location` -- as ClickHouse itself writes by default
/// (`write_full_path_in_iceberg_metadata = 0`), regardless of backend -- carries no authority to
/// validate, so it is only accepted when `table_namespace` is itself empty (nothing to validate
/// against); when `table_namespace` is non-empty it is treated as unverifiable and rejected, since
/// two different tables in different buckets/containers could otherwise produce the same
/// schemeless location for the same key path. Scheme-bearing URIs are handled, including the
/// authority-bearing form used by Spark/Azure
/// (`wasb://container@account.blob.core.windows.net/...`) or HDFS
/// (`hdfs://namenode:8020/...`, `hdfs://user@nameservice/...`). The key-path comparison is always
/// exact, not a suffix match, so a same-named key in a different bucket/container is correctly
/// rejected. When `table_namespace` is empty (namespace-less backends), any authority is accepted
/// since there is nothing to validate it against -- but the backend family must still match.
bool cachedLocationMatchesTableRoot(
    std::string_view cached_location, std::string_view table_namespace, std::string_view table_root, std::string_view table_backend_type);

/// Derives the namespace/authority to validate against in `cachedLocationMatchesTableRoot`.
/// Returns `configuration_namespace` (e.g. `IObjectStorageConfiguration::getNamespace`) as-is when
/// non-empty. Otherwise (namespace-less backends like HDFS, where `getNamespace` is always empty
/// even though the table identity still includes the namenode/nameservice) falls back to the
/// authority component of `configuration_raw_uri` (e.g. `getRawURI`), so two different HDFS
/// clusters sharing the same key path are not treated as the same table. Backends with no scheme
/// in their raw URI at all (e.g. Local) still yield an empty result, which is intentionally
/// permissive since there is no cluster identity to validate.
std::string deriveTableNamespaceForLocationCheck(std::string_view configuration_namespace, std::string_view configuration_raw_uri);

DataTypePtr getFunctionResultType(const String & iceberg_transform_name, DataTypePtr source_type);

enum class FileCategory : uint8_t
{
    DATA_FILE,
    POSITION_DELETE_FILE,
    EQUALITY_DELETE_FILE,
    MANIFEST_FILE,
    MANIFEST_LIST,
    METADATA_JSON,
    STATISTICS_FILE,
};

FileCategory inspectFileCategory(const String & relative_path);

/// The fields of the table's default sort order; null if it has none.
Poco::JSON::Array::Ptr getDefaultSortOrderFields(const Poco::JSON::Object::Ptr & metadata_object);

/// Whether ClickHouse orders every field of the default sort order as Iceberg does, by its source type in `schema` and its transform.
bool isDefaultSortOrderOrderedAsInIceberg(const Poco::JSON::Object::Ptr & metadata_object, const Poco::JSON::Object::Ptr & schema);

/// If `sort_description` is set, it receives the order over the key columns `sortBlockByKeyDescription` appends, NULLs placed per `null-order`.
KeyDescription getSortingKeyDescriptionFromMetadata(
    Poco::JSON::Object::Ptr metadata_object, const NamesAndTypesList & ch_schema, ContextPtr local_context, SortDescription * sort_description = nullptr);
/// Sorts the block by the key `sort_description`, appending computed key columns under names no block column has; `result_sort_description` is pointed at the sort columns.
void sortBlockByKeyDescription(Block & block, const KeyDescription & sort_description, SortDescription & result_sort_description, ContextPtr context);

void forEachAvroEntry(
    const String & filename,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    const String & logger_name,
    std::function<void(const avro::GenericDatum &)> callback);

/// Iceberg stores some partition values in a form that does not directly correspond to the ClickHouse
/// type of the partition column: a decimal is an Avro `fixed` holding the two's-complement big-endian
/// unscaled value, a `uuid` is a 16-byte big-endian `fixed`, and older ClickHouse versions wrote a
/// `DateTime64` partition value as a plain `long` and a `Bool` one as an `int`.
/// Bring such a value to the column type; any other value is returned unchanged.
/// The result of a decimal always uses `Decimal256` as its carrier, independently of the width of the
/// ClickHouse type, because `DB::Field` compares and orders on its variant tag first and Iceberg allows
/// widening `decimal(P, S)` to `decimal(P', S)` between schemas of the same table.
DB::Field normalizePartitionValue(const DB::Field & value, const DB::DataTypePtr & type);

/// `normalizePartitionValue`, followed by bringing a decimal back from the canonical carrier to the
/// carrier of `type`. For a consumer that hands the value over to code typed by the column, such as a
/// `KeyCondition` built on the partition key.
DB::Field convertPartitionValueToType(const DB::Field & value, const DB::DataTypePtr & type);

/// Apply `normalizePartitionValue` to every value of a manifest partition tuple whose transform keeps
/// the type of the source column, so that the rest of the code compares, groups and formats partition
/// values in one representation, independently of how a particular manifest encoded them.
DB::Row normalizePartitionKeyValue(
    const DB::Row & partition_key_value,
    const PartitionSpecification & partition_specification,
    const IcebergSchemaProcessor & schema_processor,
    Int32 schema_id);

using PartitionColumnValues = std::vector<std::pair<String, DB::Field>>;

PartitionColumnValues getIdentityPartitionColumnValues(
    const ProcessedManifestFileEntry & manifest_file_entry, const IcebergSchemaProcessor & schema_processor);
}

#endif
