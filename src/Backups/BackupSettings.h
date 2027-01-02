#pragma once

#include "config.h"

#include <map>
#include <optional>
#include <Backups/BackupDataFileNameGeneratorType.h>
#include <Backups/BackupInfo.h>
#include <Backups/resolveDefaultedSettings.h>
#include <Common/SettingsChanges.h>


namespace DB
{
class ASTBackupQuery;

/// Settings specified in the "SETTINGS" clause of a BACKUP query.
struct BackupSettings
{
    /// ID of the backup operation, to identify it in the system.backups table. Auto-generated if not set.
    String id;

    /// Base backup, if it's set an incremental backup will be built. That means only differences made after the base backup will be put
    /// into a new backup.
    std::optional<BackupInfo> base_backup_info;

    /// Compression method and level for writing the backup (when applicable).
    String compression_method; /// "" means default method
    int compression_level = -1; /// -1 means default level

    /// Password used to encrypt the backup.
    String password;

    /// S3 storage class.
    String s3_storage_class;

    /// only disable this for an endpoint without conditional writes and a single writer per destination.
    bool s3_backup_lock_file_use_conditional_write = true;

    /// If this is set to true then only create queries will be written to backup,
    /// without the data of tables.
    bool structure_only = false;

    /// If true, a `BACKUP TABLE db.t` also stores the `CREATE DATABASE db` query.
    bool backup_create_database_for_tables = false;

    /// Whether the BACKUP command must return immediately without waiting until the backup has completed.
    bool async = false;

    /// Whether the BACKUP command should decrypt files stored on encrypted disks.
    bool decrypt_files_from_encrypted_disks = false;

    /// Whether the BACKUP will omit similar files (within one backup only).
    bool deduplicate_files = true;

    /// Whether to fsync the backup's files, the `.backup` manifest and the containing
    /// directories to local storage before the backup is reported as created, so that an
    /// acknowledged backup survives power loss. Applies to `File` destinations and to `Disk`
    /// destinations whose disk stores plain local files. On an object-storage disk the uploaded
    /// objects are already durable, and the local metadata files a `metadata_type = local` disk
    /// reaches them through are fsynced the same way.
    /// For `BACKUP ON CLUSTER` the guarantee only holds for a cluster whose hosts all know this
    /// setting: a value left at the default is not forwarded to the other hosts, so a host running
    /// a version that predates the setting writes its share on the pre-fsync path. Naming the
    /// setting in the query forwards it, which makes such a host refuse the backup instead.
    bool fsync_backup_files = true;

    /// Whether `fsync_backup_files` was named in the query's SETTINGS clause. A value equal to the
    /// default is indistinguishable from an unset one, so this is what tells the two apart.
    bool fsync_backup_files_specified = false;

    /// Whether native copy is allowed (optimization for cloud storages, that sometimes could have bugs)
    bool allow_s3_native_copy = true;

    /// Whether native copy is allowed (optimization for cloud storages, that sometimes could have bugs)
    bool allow_azure_native_copy = true;

    /// Whether base backup to S3 should inherit credentials from the BACKUP query.
    bool use_same_s3_credentials_for_base_backup = false;

    /// Whether base backup archive should be unlocked using the same password as the incremental archive
    bool use_same_password_for_base_backup = false;

    /// Whether a new Azure container should be created if it does not exist (requires permissions at storage account level)
    bool azure_attempt_to_create_container = true;

    /// Allow to use the filesystem cache in passive mode - benefit from the existing cache entries,
    /// but don't put more entries into the cache.
    bool read_from_filesystem_cache = true;

    /// 1-based shard index to store in the backup. 0 means all shards.
    /// Can only be used with BACKUP ON CLUSTER.
    size_t shard_num = 0;

    /// 1-based replica index to store in the backup. 0 means all replicas (see also allow_storing_multiple_replicas).
    /// Can only be used with BACKUP ON CLUSTER.
    size_t replica_num = 0;

    /// Check checksums of the data parts before writing them to a backup.
    bool check_parts = true;

    /// Check checksums of the projection data parts before writing them to a backup.
    bool check_projection_parts = true;

    /// Allow to create backup with broken projections.
    bool allow_backup_broken_projections = false;

    /// Whether dependents of access entities should be written along with the access entities.
    /// For example, if a role is granted to a user and we're making a backup of system.roles (but not system.users)
    /// this is whether the backup will contain information to grant the role to the corresponding user again.
    bool write_access_entities_dependents = true;

    /// Only use in SharedMergeTree. Lightweight backup will only copy the meta and object keys of the files from parts.
    /// This will avoid repeated data copy from original object storage to backup files. Instead of that, data will copy to destinated storage directly.
    bool experimental_lightweight_snapshot = false;

    /// Is it allowed to use blob paths to calculate checksums of backup entries?
    bool allow_checksums_from_remote_paths = true;

    /// Defines how backup data file names are generated.
    /// - `FirstFileName`: use the original file name from BackupFileInfo.
    /// - `Checksum`: derive the name from the file checksum.
    /// Example: for a 128-bit checksum = `abcd1234ef567890abcd1234ef567890`
    /// and `data_file_name_prefix_length = 3`, the resulting path will be: `abc/d1234ef567890abcd1234ef567890`.
    BackupDataFileNameGeneratorType data_file_name_generator = BackupDataFileNameGeneratorType::FirstFileName;

    /// Optional length of the checksum prefix used as a directory path segment
    /// when `data_file_name_generator` is `Checksum`.
    std::optional<size_t> data_file_name_prefix_length;

    /// Experimental: bundle small backup files into larger pack objects to cut the object count. Not supported with
    /// archives, ON CLUSTER, lightweight snapshots, BACKUP FROM SNAPSHOT or deduplicate_files=0.
    bool backup_use_packed_format = false;

    /// Size a pack object is filled up to, its index included; a lone file just below backup_pack_min_size
    /// can exceed it by one index header and entry.
    UInt64 backup_pack_size = 33554432; /// 32 MiB

    /// Files whose stored size is smaller than this get packed; files at or above it stay their own object.
    /// Must not exceed backup_pack_size.
    UInt64 backup_pack_min_size = 1048576; /// 1 MiB

    /// Should we back up data from refreshable materialized view targets?
    ///
    /// Data is skipped only for targets of refreshable views that fully
    /// replace the table on each refresh (without APPEND), as they contain
    /// transient data that can be recomputed. Targets with APPEND or regular
    /// materialized views are always backed up because they may store history.
    bool backup_data_from_refreshable_materialized_view_targets = false;

    /// Whether to export the SQL-created named collections (the `system.named_collections` table).
    /// Exporting them writes their values into the backup, so it requires the rights to read the
    /// values back: `SHOW NAMED COLLECTIONS`, `SHOW NAMED COLLECTIONS SECRETS` and
    /// `displaySecretsInShowAndSelect`.
    /// - unset (the default): a backup selecting the table through an `ALL` or `DATABASE system`
    ///   element exports the collections if the user holds those rights and skips them with a
    ///   warning otherwise; naming the table explicitly requires the rights.
    /// - true: the backup exports the collections and requires the rights, however the table is
    ///   selected.
    /// - false: the backup never exports the collections and does not require the rights.
    /// For `BACKUP ON CLUSTER` the initiating host takes the unset-default decision against its
    /// user's rights before dispatching the query, because the other hosts may execute it with full
    /// access; a refusal is dispatched as an `EXCEPT TABLES` clause of the wildcard elements, not
    /// as a resolved value of this setting (see `BackupsWorker`). The hosts verify through the
    /// backup coordination version that the initiating host takes this decision, and never export
    /// the collections for an initiator too old to take it (see `backupNamedCollections`).
    std::optional<bool> backup_named_collections;

#if CLICKHOUSE_CLOUD
    /// Maximum number of logical backup files processed between Keeper checkpoints. Each checkpoint is a
    /// barrier: the writer pool drains and waits for the slowest file of the batch before the batch is
    /// recorded, so a small value costs parallelism, not just Keeper round-trips. Backups of tens of
    /// millions of files are ordinary for this feature, which is why the default is not in the thousands.
    /// The replayed work after a failure stays bounded by `resumable_backup_batch_size_bytes` below.
    UInt64 resumable_backup_batch_size = 50000;

    /// Target number of unique new data bytes written between Keeper checkpoints. This is what bounds the
    /// data a retry has to copy again; the file count above bounds per-file overhead for small files.
    UInt64 resumable_backup_batch_size_bytes = 10ULL * 1024 * 1024 * 1024;
#endif

    /// Internal, should not be specified by user.
    /// Whether this backup is a part of a distributed backup created by BACKUP ON CLUSTER.
    bool internal = false;

    /// Internal, should not be specified by user.
    /// The current host's ID in the format 'escaped_host_name:port'.
    String host_id;

    /// Internal, should not be specified by user.
    /// Cluster's hosts' IDs in the format 'escaped_host_name:port' for all shards and replicas in a cluster specified in BACKUP ON CLUSTER.
    std::vector<Strings> cluster_host_ids;

    /// Internal, should not be specified by user.
    /// UUID of the backup. If it's not set it will be generated randomly.
    std::optional<UUID> backup_uuid;

    /// Core settings specified in the query.
    SettingsChanges core_settings;

    static BackupSettings fromBackupQuery(const ASTBackupQuery & query);
    void copySettingsToQuery(ASTBackupQuery & query) const;

    /// Returns the backup-specific settings as a string map for observability (see `system.backups`).
    [[nodiscard]] std::map<String, String> getSerializedSettings() const;

    /// Returns only the non-backup-specific settings from a `BACKUP` query.
    /// In contrast to `fromBackupQuery`, this helper does not touch the
    /// `base_backup_name` AST node, so it is safe to call before
    /// `ReplaceQueryParameterVisitor` has substituted query parameters.
    /// Used by `InterpreterSetQuery::applySettingsFromQuery` to apply core
    /// settings (e.g. `max_execution_time`) before `ProcessList::insert`.
    static CoreSettingsFromQuery extractCoreSettingsFromQuery(const ASTBackupQuery & query);

    struct Util
    {
        static std::vector<Strings> clusterHostIDsFromAST(const IAST & ast);
        static ASTPtr clusterHostIDsToAST(const std::vector<Strings> & cluster_host_ids);
        static std::pair<size_t, size_t> findShardNumAndReplicaNum(const std::vector<Strings> & cluster_host_ids, const String & host_id);
        static Strings filterHostIDs(const std::vector<Strings> & cluster_host_ids, size_t only_shard_num, size_t only_replica_num);
    };
};

}
