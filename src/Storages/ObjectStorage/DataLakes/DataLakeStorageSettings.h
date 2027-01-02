#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/SettingsEnums.h>
#include <Core/SettingsFields.h>
#include <base/unit.h>

#include <limits>


namespace DB
{
class ASTSetQuery;
struct DataLakeStorageSettingsImpl;
struct MutableColumnsAndConstraints;
class StorageObjectStorage;
class SettingsChanges;

/// List of available types supported in DataLakeStorageSettingsSettings object
#define STORAGE_DATA_LAKE_STORAGE_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, ArrowCompression) \
    M(CLASS_NAME, ArrowUnsupportedTypes) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, CapnProtoEnumComparingMode) \
    M(CLASS_NAME, Char) \
    M(CLASS_NAME, ChartOutput) \
    M(CLASS_NAME, ChartType) \
    M(CLASS_NAME, DateTimeInputFormat) \
    M(CLASS_NAME, DateTimeOutputFormat) \
    M(CLASS_NAME, DateTimeOverflowBehavior) \
    M(CLASS_NAME, Double) \
    M(CLASS_NAME, EscapingRule) \
    M(CLASS_NAME, Float) \
    M(CLASS_NAME, GeoJSONUnsupportedGeometryHandling) \
    M(CLASS_NAME, IdentifierQuotingRule) \
    M(CLASS_NAME, IdentifierQuotingStyle) \
    M(CLASS_NAME, InputFormatColumnMatchingCaseSensitivity) \
    M(CLASS_NAME, Int64) \
    M(CLASS_NAME, IntervalOutputFormat) \
    M(CLASS_NAME, Map) \
    M(CLASS_NAME, MsgPackUUIDRepresentation) \
    M(CLASS_NAME, ORCCompression) \
    M(CLASS_NAME, ParquetCompression) \
    M(CLASS_NAME, ParquetVersion) \
    M(CLASS_NAME, SchemaInferenceMode) \
    M(CLASS_NAME, Seconds) \
    M(CLASS_NAME, SecretString) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, Timezone) \
    M(CLASS_NAME, UInt32) \
    M(CLASS_NAME, UInt64) \
    M(CLASS_NAME, NonZeroUInt64) \
    M(CLASS_NAME, UInt64Auto) \
    M(CLASS_NAME, URI) \
    M(CLASS_NAME, VortexCompression) \
    M(CLASS_NAME, DatabaseDataLakeCatalogType)

// clang-format off

/// A table of a `DataLakeCatalog` database has no definition of its own: the database builds it from the catalog and gives
/// it the settings of the database. The settings marked with `DATABASE_AND_TABLE_SETTING` can be set for such a database,
/// which applies them to all its tables, and changed with `ALTER DATABASE ... MODIFY SETTING`, except `disk`, which the
/// database checks only when it is created (see `DatabaseDataLake::applySettingsChanges`). A `DataLakeCatalog` database
/// rejects the other settings of this list, for example the ones that tell where the metadata file of a table is, which the
/// catalog tells instead, or that make sense only for one table. See `DatabaseDataLakeSettings::checkCanBeSetForDatabase`.
#define DATA_LAKE_STORAGE_RELATED_SETTINGS(DECLARE, ALIAS) \
    DECLARE(String, iceberg_metadata_file_path, "", R"(
Explicit path to desired Iceberg metadata file, should be relative to path in object storage. Make sense for table function use case only.
)", 0) \
    DECLARE(String, iceberg_metadata_table_uuid, "", R"(
Explicit table UUID to read metadata for. Ignored if iceberg_metadata_file_path is set.
)", 0) \
    DECLARE(Bool, iceberg_recent_metadata_file_by_last_updated_ms_field, false, R"(
If enabled, the engine would use the metadata file with the most recent last_updated_ms json field. Does not make sense to use with iceberg_metadata_file_path.
)", 0) \
    DECLARE(UInt32, iceberg_metadata_async_prefetch_period_ms, 0, R"(
The period in milliseconds to asynchronously prefetch the latest metadata snapshot from a remote iceberg catalog. Default is 0 - disabled.
)", 0) \
    DECLARE(Bool, iceberg_use_version_hint, false, R"(
Get latest metadata path from version-hint.text file.
)", 0) \
    DECLARE(Bool, delta_lake_read_through_object_storage, false, R"(
Read the log of a Delta Lake table through the object storage of ClickHouse instead of the object store client of `delta-kernel-rs`.
Only the reads of the table are affected: the writes still use the client of `delta-kernel-rs`.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(NonZeroUInt64, iceberg_format_version, 2, R"(
Metadata format version.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(Timezone, iceberg_timezone_for_timestamptz, "UTC", R"(
The time zone of the `DateTime64` type that Iceberg `timestamptz` and `timestamptz_ns` columns are mapped to. The stored values are instants and do not depend on this setting, it only changes how they are displayed and how `DateTime64` literals without an explicit time zone are interpreted in queries.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(Bool, paimon_incremental_read, false, R"(
Enable incremental read mode for Paimon tables. When enabled, the table will track the last committed snapshot
in Keeper and only read new data since that snapshot. This is similar to Kafka streaming consumption.
)", 0) \
    DECLARE(Bool, paimon_incremental_read_append_overwrite, false, R"(
Like Paimon's `streaming-read-append-overwrite` table option: the incremental read also delivers the data files that
`OVERWRITE` snapshots add, for example the rows of `INSERT OVERWRITE` and the new versions of rows changed by `UPDATE`.
For a copy-on-write `DELETE`, `UPDATE` or `MERGE INTO` they include the unchanged rows of every rewritten data file,
so rows that an earlier read delivered are delivered again. A data file that a later snapshot read by the same query
removes is not delivered, but `COMPACT` snapshots are not read: when one query reads an `APPEND` snapshot, a `COMPACT`
that merges the file it added and an `OVERWRITE` that rewrites the merged file, it returns the rows of both the
original and the rewritten file, so the unchanged rows appear twice and the changed ones in their old and new versions.
)", 0) \
    DECLARE(Int64, paimon_metadata_refresh_interval_sec, 30, R"(
Background metadata refresh interval for Paimon tables (seconds).
0 disables background refresh. When >0, a background task periodically calls
metadata update to pull latest snapshot/schema. Queries still trigger update
as usual. Use cautiously on many tables to avoid excessive object storage/Keeper I/O.
Default: 30
)", 0) \
    DECLARE(String, paimon_keeper_path, "", R"(
Keeper path for Paimon incremental read state. Must be unique per table.
If empty, incremental read is not allowed.
)", 0) \
    DECLARE(String, paimon_replica_name, "", R"(
Replica name for Paimon incremental read state. Must be set and unique per replica.
)", 0) \
    DECLARE(String, iceberg_compaction_keeper_path, "", R"(
No longer used. Background Iceberg compaction is serialized across replicas by a lock in object
storage, see `iceberg_compaction_lock_lease_seconds`, and no longer needs a Keeper path. Setting
this to a non-empty value is an error, so that a table is never silently left without the
cross-replica locking its definition asks for.
)", 0) \
    DECLARE(UInt64, iceberg_compaction_lock_lease_seconds, 60, R"(
Lease period, in seconds, of the lock that serializes background Iceberg compaction across
replicas, so that several replicas do not repeat the same merge. The lock is an exclusive lease
`coordination/<table_uuid>/leases/compaction/<server_uuid>-<table>` under the table root and requires no Keeper.
A replica writes its lease and then lists the leases of the other replicas, giving its own up if any
of them is live. The replica holding it rewrites its lease while it needs it; a lease that has not
been rewritten for a whole lease period is ignored by the other replicas.
Set to 0 to run compaction without the lock, relying solely on the optimistic commit CAS.
)", DATABASE_AND_TABLE_SETTING) \
    ALIAS(Bool, allow_iceberg_compaction, false, R"(
Per-table counterpart of the query-level setting of the same name: allows background compaction and `OPTIMIZE` for this Iceberg table.
Unlike the query-level setting, this one is stored in the table definition, so it survives a server restart.
When it is not set explicitly in the table definition, the query-level setting of the context that initializes the table metadata is used instead.
)", DATABASE_AND_TABLE_SETTING, allow_experimental_iceberg_compaction) \
    ALIAS(Bool, enable_cleanup_old_data_files_compaction, false, R"(
Per-table counterpart of the query-level setting of the same name: allows expiring the snapshots that a newer one replaced longer
than `iceberg_compaction_data_cleanup` ago, together with the files that only they reference, for a table with background compaction.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
The previous name `allow_experimental_cleanup_old_data_files_compaction` is kept as an alias, so the table definitions that use it still load.
)", DATABASE_AND_TABLE_SETTING, allow_experimental_cleanup_old_data_files_compaction) \
    DECLARE(Seconds, iceberg_compaction_delay_bias, 60 * 60 * 3, R"(
Per-table counterpart of the query-level setting of the same name: minimum delay between two background compaction operations.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(Seconds, iceberg_compaction_data_cleanup, 60 * 60 * 3, R"(
Per-table counterpart of the query-level setting of the same name: the time after which a snapshot that a newer one replaced is expired,
together with the files that only it references.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(Bool, iceberg_read_with_snapshot_lease, true, R"(
Lets a query reading this table lease the snapshot it reads, so that the cleanup of old data files on any replica does not remove
the files of that snapshot while the query still reads them. A lease is an object under `coordination/` in the table
directory, one per snapshot and replica, shared by all the queries of the replica reading that snapshot and renewed while they run.
Only takes effect when compaction or the cleanup of old data files is enabled for the table.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(NonZeroUInt64, iceberg_snapshot_lease_seconds, 300, R"(
Lease period, in seconds, of the lease a replica takes on an Iceberg snapshot its queries read. The replica renews the lease every
third of this period while the snapshot is read, and a lease that has not been renewed for a whole period is ignored by the
cleanup of old data files, so this bounds how long a replica that stopped reading or died keeps the snapshot. The cleanup also
runs once per this period.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_outdated_snapshot_lifetime_seconds, 15 * 60, R"(
Time, in seconds, after a snapshot was replaced by a newer one during which the cleanup of old data files does not expire it, similar
to `old_parts_lifetime` of `MergeTree`. The longer of this and `iceberg_compaction_data_cleanup` applies. A query reading the current
snapshot of the table, that is without `iceberg_snapshot_id`, `iceberg_timestamp_ms` or `iceberg_metadata_file_path`, writes its lease
only once it has run for two thirds of this time, so the queries shorter than that put no lease objects to the object storage. Time
travel queries write their lease before they start reading. Set to 0 to make every query write its lease before it starts reading.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_max_number_datafiles_to_compact, 1000, R"(
Per-table counterpart of the query-level setting of the same name: max number of input runs in one compaction merge.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_data_file_size_lower_threshold_compaction, 384_MiB, R"(
Per-table counterpart of the query-level setting of the same name: runs smaller than this are selected for compaction.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_compaction_max_bytes_in_data_file, 512_MiB, R"(
Target size in bytes of a data file produced by compaction. With or without a sort key, an ordinary data merge
replaces at least two runs with one. Splitting that run into files cannot trigger another merge on its own.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_compaction_max_bytes_to_merge, 150_GiB, R"(
Per-table counterpart of the query-level setting of the same name: max total size of the data files merged by one compaction merge.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_compaction_max_rows_to_merge, std::numeric_limits<UInt64>::max(), R"(
Per-table counterpart of the query-level setting of the same name: max total number of rows of the data files merged by one compaction merge.
Stored in the table definition, so it survives a server restart. Falls back to the query-level setting when not set explicitly.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(NonZeroUInt64, iceberg_compaction_max_parsing_threads, 2, R"(
Max number of threads that decode the input files of one background compaction merge of this Iceberg table. A merge is a background
task and many merges can run at the same time, so a merge gets a small budget, not the budget of a query.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(NonZeroUInt64, iceberg_compaction_max_download_threads, 4, R"(
Max number of threads that prefetch the input files of one background compaction merge of this Iceberg table, for all its input files
together. The default is the same as the default of `max_download_threads`.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(NonZeroUInt64, iceberg_compaction_parquet_memory_high_watermark, 512_MiB, R"(
Max memory of the Parquet readers of one background compaction merge of this Iceberg table, for all its input files together. A merge
is a background task and many merges can run at the same time, so a merge gets a small budget, not the budget of a query. If the
`SETTINGS` of the table have a lower `input_format_parquet_memory_high_watermark`, it is used. `input_format_parquet_memory_low_watermark`
is limited to this value too.

It is a soft limit: every reader of the merge can read at least one piece of its file, also above the limit. Thus the memory of a
merge with many input files can be much larger than this value.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(NonZeroUInt64, iceberg_compaction_parquet_row_group_size_bytes, 64_MiB, R"(
Max size of a row group before compression, as `output_format_parquet_row_group_size_bytes`, in the Parquet files written by a background
compaction merge of this Iceberg table. The writer of a merge keeps in memory the rows of the row group it collects and, with
`output_format_parquet_parallel_encoding`, of several row groups being encoded, so the memory of a merge grows with this value.

The size is chosen by priority:
- When the table or its `DataLakeCatalog` database sets this setting, a merge uses it, also above `output_format_parquet_row_group_size_bytes`.
- Else, when the server settings or the `SETTINGS` of the table set `output_format_parquet_row_group_size_bytes`, a merge uses it.
- Else, a merge uses 64 MiB, the default of this setting.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(Bool, iceberg_compaction_vertical_merge, true, R"(
Allows a background compaction merge of this Iceberg table to use the vertical algorithm: the sorting key, the `sign`, `version` and
`is_deleted` columns and the sources of the partition are merged first, and every other column is gathered separately in the order of
the merged rows. It applies to sorted tables with Parquet data files in the `Ordinary`, `Replacing` and `Collapsing` modes, when a merge
passes all `iceberg_compaction_vertical_merge_min_*_to_activate` thresholds.

A vertical merge writes the output file one Parquet row group at a time, and each row group one column at a time: a gathered column is
encoded into the output file as soon as it is gathered, so the merge keeps in memory one column of one row group instead of a block of every
input. The size of a row group is `iceberg_compaction_parquet_row_group_size_bytes`, estimated from the uncompressed sizes of the column
chunks in the Parquet footers of the input files, and at most `output_format_parquet_row_group_size` and
`iceberg_compaction_vertical_merge_range_rows` rows. `iceberg_compaction_vertical_merge_range_bytes` limits its size in memory.

The merged sorting key and the sources of the rows for the whole merge are written to temporary storage. If their estimated size exceeds the
remaining `max_temporary_data_on_disk_size` of the server or the unreserved space of the temporary volume, the merge is horizontal.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_compaction_vertical_merge_min_rows_to_activate, 131072, R"(
Minimal total number of rows of the input files of a compaction merge of this Iceberg table to use the vertical algorithm, see
`iceberg_compaction_vertical_merge`.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_compaction_vertical_merge_min_bytes_to_activate, 1_GiB, R"(
Minimal total size of the input files of a compaction merge of this Iceberg table to use the vertical algorithm, see
`iceberg_compaction_vertical_merge`. A smaller merge is horizontal and writes no temporary data.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_compaction_vertical_merge_min_columns_to_activate, 11, R"(
Minimal number of the gathered columns, which are not merged by the key, of a compaction merge of this Iceberg table to use the vertical
algorithm, see `iceberg_compaction_vertical_merge`.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(NonZeroUInt64, iceberg_compaction_vertical_merge_range_rows, 8388608, R"(
The maximal number of input rows in one output row group of a vertical compaction merge of this Iceberg table, including the rows that the
merge removes in the `Replacing` and `Collapsing` modes, see `iceberg_compaction_vertical_merge`. Every gathered column of a row group reads the
inputs again from the page of the first row of the row group, so smaller row groups read and decompress more. A row group keeps in memory
the numbers of the input rows it reads, 8 bytes per row, and the sources of its rows, 1 byte per row. The byte limits
`iceberg_compaction_parquet_row_group_size_bytes` and `iceberg_compaction_max_bytes_in_data_file` can lower the estimated
row group size to `merge_max_block_size` rows.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(UInt64, iceberg_compaction_vertical_merge_range_bytes, 256_MiB, R"(
The maximal estimated size in memory of one output row group of a vertical compaction merge of this Iceberg table: of its merged columns and
the largest of its gathered columns, see `iceberg_compaction_vertical_merge`. A dictionary-encoded column can take much more memory than its
size in the Parquet file, which `iceberg_compaction_parquet_row_group_size_bytes` limits. A lower value reduces the memory of a merge, but
makes the row groups of such tables smaller. It can lower the row group size to `merge_max_block_size` rows. 0 means no limit.

The estimate is the average over the input files, so a row group of larger values can exceed it. The size of strings is known only if the
input files have the Parquet size statistics, as the files written by ClickHouse do, otherwise their encoded size is used.
)", DATABASE_AND_TABLE_SETTING) \
    DECLARE(DatabaseDataLakeCatalogType, storage_catalog_type, DatabaseDataLakeCatalogType::NONE, "Catalog type", 0) \
    DECLARE(SecretString, storage_catalog_credential, "", "", 0)             \
    DECLARE(String, storage_auth_scope, "PRINCIPAL_ROLE:ALL", "Authorization scope for client credentials or token exchange", 0)             \
    DECLARE(String, storage_oauth_server_uri, "", "OAuth server uri", 0)             \
    DECLARE(Bool, storage_oauth_server_use_request_body, true, "Put parameters into request body or query params", 0)             \
    DECLARE(String, storage_warehouse, "", "Warehouse name inside the catalog", 0)             \
    DECLARE(SecretString, storage_auth_header, "", "Authorization header of format 'Authorization: <scheme> <auth_info>'", 0)           \
    DECLARE(String, storage_aws_access_key_id, "", "AWS access key id used to connect to the Glue catalog, and forwarded as a static S3 storage credential for non-Glue DataLakeCatalog table reads when vended_credentials = false", 0)           \
    DECLARE(SecretString, storage_aws_secret_access_key, "", "AWS secret access key used to connect to the Glue catalog, and forwarded as a static S3 storage credential for non-Glue DataLakeCatalog table reads when vended_credentials = false", 0)           \
    DECLARE(String, storage_region, "", "Region for Glue catalog", 0)           \
    DECLARE(String, storage_aws_role_arn, "", "Role arn for AWS connection for Glue catalog", 0) \
    DECLARE(String, storage_aws_role_session_name, "", "Role session name for AWS connection for Glue catalog", 0) \
    DECLARE(String, object_storage_endpoint, "", "Object storage endpoint", 0) \
    DECLARE(String, storage_catalog_url, "", "Catalog url", 0) \
    DECLARE(String, disk, "", "Disk name to use for underlying storage", DATABASE_AND_TABLE_SETTING) \

#define OBSOLETE_SETTINGS(M, ALIAS) \
    MAKE_OBSOLETE(M, Bool, allow_experimental_delta_kernel_rs, true) \
    MAKE_OBSOLETE(M, Bool, delta_lake_read_schema_same_as_table_schema, false) \
    MAKE_OBSOLETE(M, Bool, allow_dynamic_metadata_for_data_lakes, true) \
    MAKE_OBSOLETE(M, UInt64, iceberg_compaction_max_rows_in_data_file, std::numeric_limits<UInt64>::max()) \
    MAKE_OBSOLETE(M, UInt64, iceberg_data_file_size_upper_threshold_compaction, 512_MiB * 9 / 5) \
    MAKE_OBSOLETE(M, UInt64, iceberg_compaction_commit_batch_size, 100)
// clang-format on

STORAGE_DATA_LAKE_STORAGE_SETTINGS_SUPPORTED_TYPES(DataLakeStorageSettings, DECLARE_SETTING_TRAIT)

struct DataLakeStorageSettings
{
    DataLakeStorageSettings();
    DataLakeStorageSettings(const DataLakeStorageSettings & settings);
    DataLakeStorageSettings(DataLakeStorageSettings && settings) noexcept;
    ~DataLakeStorageSettings();

    STORAGE_DATA_LAKE_STORAGE_SETTINGS_SUPPORTED_TYPES(DataLakeStorageSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    void loadFromQuery(ASTSetQuery & settings_ast);

    void loadFromSettingsChanges(const SettingsChanges & changes);

    Field get(const std::string & name);

    [[nodiscard]] bool isChanged(std::string_view name) const;

    static bool hasBuiltin(std::string_view name);
    static bool isObsolete(std::string_view name);
    /// Returns the canonical name of a setting given under one of its aliases.
    static std::string_view resolveName(std::string_view name);

    /// Whether `name` is a deprecated setting that connected a table to a catalog. A table rejects these settings when
    /// it gets its catalog (see `checkNoDeprecatedCatalogSettings`), so a `DataLakeCatalog` database does not give them.
    static bool isDeprecatedCatalogSetting(std::string_view name);

    /// Throws if one of the deprecated settings that connected a table to a catalog is set.
    void checkNoDeprecatedCatalogSettings() const;

    void serialize(WriteBuffer & out) const;
    static DataLakeStorageSettings deserialize(ReadBuffer & in);

private:
    std::unique_ptr<DataLakeStorageSettingsImpl> impl;
};

using DataLakeStorageSettingsPtr = std::shared_ptr<DataLakeStorageSettings>;

/// Expanding this list requires <Core/FormatFactorySettings.h>, not included here to keep this widely used header light.
#define LIST_OF_DATA_LAKE_STORAGE_SETTINGS(M, ALIAS) \
    DATA_LAKE_STORAGE_RELATED_SETTINGS(M, ALIAS) \
    OBSOLETE_SETTINGS(M, ALIAS) \
    LIST_OF_ALL_FORMAT_SETTINGS(M, ALIAS)

}
