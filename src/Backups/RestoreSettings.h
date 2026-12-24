#pragma once

#include "config.h"

#include <Backups/BackupInfo.h>
#include <Backups/resolveDefaultedSettings.h>
#include <Common/SettingsChanges.h>
#include <map>
#include <optional>


namespace DB
{
class ASTBackupQuery;

/// How the RESTORE command will handle table/database existence.
enum class RestoreTableCreationMode : uint8_t
{
    /// RESTORE TABLE always tries to create a table and it throws an exception if the table already exists.
    kCreate,

    /// RESTORE TABLE never tries to create a table and it throws an exception if the table doesn't exist.
    kMustExist,

    /// RESTORE TABLE tries to create a table if it doesn't exist.
    kCreateIfNotExists,
};

using RestoreDatabaseCreationMode = RestoreTableCreationMode;

/// How the RESTORE command will handle if a user (or role or profile) which it's going to restore already exists.
enum class RestoreAccessCreationMode : uint8_t
{
    /// RESTORE will throw an exception if some user already exists.
    kCreate,

    /// RESTORE will skip existing users.
    kCreateIfNotExists,

    /// RESTORE will replace existing users with definitions from backup.
    kReplace,
};

using RestoreUDFCreationMode = RestoreAccessCreationMode;
using RestoreNamedCollectionCreationMode = RestoreAccessCreationMode;

using RestoreWorkloadsAndResourcesCreationMode = RestoreAccessCreationMode;
using RestoreHandlerCreationMode = RestoreAccessCreationMode;

/// Settings specified in the "SETTINGS" clause of a RESTORE query.
struct RestoreSettings
{
    /// ID of the restore operation, to identify it in the system.backups table. Auto-generated if not set.
    String id;

    /// Base backup, with this setting we can override the location of the base backup while restoring.
    /// Any incremental backup keeps inside the information about its base backup, so using this setting is optional.
    std::optional<BackupInfo> base_backup_info;

    /// Password used to decrypt the backup.
    String password;

    /// If this is set to true then only create queries will be read from backup,
    /// without the data of tables.
    /// Equivalent to setting restore_table_data=false, restore_access_entities=false,
    /// restore_functions=false. The individual settings can override structure_only.
    bool structure_only = false;

    /// Whether to restore table data. If not set, defaults to !structure_only
    /// (i.e. true unless structure_only is set). Can be set explicitly to true to restore
    /// data even when structure_only is set, or to false to skip data even when it is not.
    std::optional<bool> restore_table_data;

    /// Whether to restore access entities (users, roles, settings profiles,
    /// row policies, quotas). If not set, defaults to !structure_only
    /// (i.e. true unless structure_only is set). Can be set explicitly to true to restore
    /// access entities even when structure_only is set, or to false to skip them even when it is not.
    std::optional<bool> restore_access_entities;

    /// Whether to restore user-defined functions. If not set, defaults to !structure_only
    /// (i.e. true unless structure_only is set). Can be set explicitly to true to restore
    /// UDFs even when structure_only is set, or to false to skip them even when it is not.
    std::optional<bool> restore_functions;

    /// How RESTORE command should work if a table to restore already exists.
    RestoreTableCreationMode create_table = RestoreTableCreationMode::kCreateIfNotExists;

    /// How RESTORE command should work if a database to restore already exists.
    RestoreDatabaseCreationMode create_database = RestoreDatabaseCreationMode::kCreateIfNotExists;

    /// Normally RESTORE command throws an exception if a destination table exists but has a different definition
    /// (i.e. create query) comparing with its definition extracted from backup.
    /// Set `allow_different_table_def` to true to skip this check.
    bool allow_different_table_def = false;

    /// Normally RESTORE command throws an exception if a destination database exists but has a different definition
    /// (i.e. create query) comparing with its definition extracted from backup.
    /// Set `allow_different_database_def` to true to skip this check.
    bool allow_different_database_def = false;

    /// Whether the RESTORE command must return immediately without waiting until the restoring has completed.
    bool async = false;

    /// 1-based shard index to restore from the backup. 0 means all shards.
    /// Can only be used with RESTORE ON CLUSTER.
    size_t shard_num = 0;

    /// 1-based replica index to restore from the backup. 0 means all replicas.
    /// Can only be used with RESTORE ON CLUSTER.
    size_t replica_num = 0;

    /// 1-based index of a shard stored in the backup to get data from.
    /// By default it's 0: if the backup contains only one shard it means the index of that shard
    ///                    else it means the same as `shard`.
    size_t shard_num_in_backup = 0;

    /// 1-based index of a replica stored in the backup to get data from.
    /// By default it's 0: if the backup contains only one replica for the current shard it means the index of that replica
    ///                    else it means the same as `replica`.
    size_t replica_num_in_backup = 0;

    /// Allows RESTORE TABLE to insert data into non-empty tables.
    /// This will mix earlier data in the table with the data extracted from the backup.
    /// Setting "allow_non_empty_tables=true" thus can cause data duplication in the table, use with caution.
    bool allow_non_empty_tables = false;

    /// How the RESTORE command will handle if a user (or role or profile) which it's going to restore already exists.
    RestoreAccessCreationMode create_access = RestoreAccessCreationMode::kCreateIfNotExists;

    /// Ignore dependencies or dependents (with update_access_entities_dependents=true) of access entities in the case if they can't be resolved.
    /// For example: if a backup contains a profile assigned to a user: `CREATE PROFILE p1; CREATE USER u1 SETTINGS PROFILE p1`
    /// and now we're restoring only user `u1` and profile `p1` doesn't exists, then
    /// this flag is whether RESTORE should continue with restoring user `u1` without assigning profile `p1`.
    /// Another example: if a backup contains a role granted to a user: `CREATE USER u2; CREATE ROLE r2; GRANT r2 TO u2`
    /// and now we're restoring only user `u2` and role `r2` doesn't exist, then
    /// this flag is whether RESTORE should continue with restoring user `u2` without that grant.
    /// If this flag is false then RESTORE will throw an exception in that case.
    bool skip_unresolved_access_dependencies = false;

    /// If true, RESTORE will not fail when the backup contains users/roles with more permissions
    /// than the restoring user is allowed to grant. Instead, the restored grants will be limited
    /// to what the restoring user can grant (similar to GRANT CURRENT GRANTS).
    /// This is useful for cloud environments where the restoring user may not have all the permissions
    /// that were present in the original system.
    bool restore_access_entities_with_current_grants = false;

    /// Try to update dependents of restored access entities.
    /// For example: if a backup contains a profile assigned to a user: `CREATE PROFILE p1; CREATE USER u1 SETTINGS PROFILE p1`
    /// and now we're restoring only profile `p1` and user `u1` already exists, then
    /// this flag is whether restored profile `p1` should be assigned to user `u1` again.
    /// Another example, if a backup contains a role granted to a user: `CREATE USER u2; CREATE ROLE r2; GRANT r2 TO u2`
    /// and now we're restoring only role `r2` and user `u2` already exists, then
    /// this flag is whether restored role `r2` should be granted to user `u2` again.
    /// If this flag is false then RESTORE won't update existing access entities.
    bool update_access_entities_dependents = true;

    /// How the RESTORE command will handle if a user-defined function which it's going to restore already exists.
    RestoreUDFCreationMode create_function = RestoreUDFCreationMode::kCreateIfNotExists;

    /// Whether to restore SQL-created named collections. If not set, defaults to true - even under
    /// `structure_only`: a table whose engine references a named collection (e.g.
    /// `ENGINE = URL(collection)`) cannot be created without it.
    std::optional<bool> restore_named_collections;

    /// How the RESTORE command will handle if a named collection which it's going to restore already exists.
    RestoreNamedCollectionCreationMode create_named_collection = RestoreNamedCollectionCreationMode::kCreateIfNotExists;

    /// How the RESTORE command will handle if a workload or resource which it's going to restore already exists.
    /// WORKLOAD and RESOURCE entities are intertwined (a workload may reference a resource via SETTINGS ... FOR
    /// <resource> and workloads form a parent/child hierarchy), so they are always restored together and share a
    /// single creation mode.
    RestoreWorkloadsAndResourcesCreationMode create_workloads_and_resources = RestoreWorkloadsAndResourcesCreationMode::kCreateIfNotExists;

    /// How the `RESTORE` command will handle if an SQL-defined handler (`CREATE HANDLER`) which it's going to restore
    /// already exists. With `'replace'` the existing handler gets the definition from the backup, as `ALTER HANDLER`
    /// would set it.
    RestoreHandlerCreationMode create_handler = RestoreHandlerCreationMode::kCreateIfNotExists;

    /// Whether native copy is allowed (optimization for cloud storages, that sometimes could have bugs)
    bool allow_s3_native_copy = true;

    /// Whether native copy is allowed for AzureBlobStorage
    bool allow_azure_native_copy = true;

    /// Whether base backup from S3 should inherit credentials from the RESTORE query.
    bool use_same_s3_credentials_for_base_backup = false;

    /// Whether base backup archive should be unlocked using the same password as the incremental archive
    bool use_same_password_for_base_backup = false;

    /// If it's true RESTORE won't stop on broken parts while restoring, instead they will be restored as detached parts
    /// to the `detached` folder with names starting with `broken-from-backup'.
    bool restore_broken_parts_as_detached = false;

    /// The data is restored to a table which is not the table of the backup: e.g. to a table of another server, as
    /// `ALTER TABLE ... FETCH PARTITION ... FROM remote(...)` does. A `MergeTree` table then checks by the definition
    /// of the table in the backup that the data parts fit (the columns and the keys are the same), instead of relying
    /// on the definitions being the same, and accepts the data parts of a table with a more granular partition key.
    /// It is not a setting of the RESTORE query: it is set only in the code.
    bool adopt_data_of_another_table = false;

    /// With `adopt_data_of_another_table`: the time zone of the server that the table of the backup belongs to,
    /// or an empty string if it is not known. A partition key over a `DateTime` without a time zone has other values
    /// on a server with another time zone: `toYYYYMM(time)` puts the last hours of a month into the next month there.
    /// So a `MergeTree` table gives such data parts their partitions anew, as it does for a different partition key.
    String time_zone_of_another_table;

    /// Internal, should not be specified by user.
    bool internal = false;

    /// Internal, should not be specified by user.
    /// The current host's ID in the format 'escaped_host_name:port'.
    String host_id;

    /// Alternative storage policy that may be specified in the SETTINGS clause of RESTORE queries
    std::optional<String> storage_policy;

#if CLICKHOUSE_CLOUD
    /// Internal, should not be specified by user.
    /// The initiator's verdict on `BackupUtils::mayRestoreLocalDictionarySource`: on each host the
    /// restore runs in a context with no user. Locality is judged per host.
    bool allow_local_dictionary_source = false;
#endif

    /// Internal, should not be specified by user.
    /// Cluster's hosts' IDs in the format 'escaped_host_name:port' for all shards and replicas in a cluster specified in BACKUP ON CLUSTER.
    std::vector<Strings> cluster_host_ids;

    /// Internal, should not be specified by user.
    /// UUID of the restore. If it's not set it will be generated randomly.
    /// This is used to generate coordination path and for concurrency check
    std::optional<UUID> restore_uuid;

    /// Core settings specified in the query.
    SettingsChanges core_settings;

    /// Effective values: explicit setting takes priority, otherwise structure_only inverts the default.
    [[nodiscard]] bool shouldRestoreTableData() const { return restore_table_data.value_or(!structure_only); }
    [[nodiscard]] bool shouldRestoreAccessEntities() const { return restore_access_entities.value_or(!structure_only); }
    [[nodiscard]] bool shouldRestoreFunctions() const { return restore_functions.value_or(!structure_only); }

    /// Named collections are restored even under `structure_only`, see `restore_named_collections`.
    [[nodiscard]] bool shouldRestoreNamedCollections() const { return restore_named_collections.value_or(true); }

    static RestoreSettings fromRestoreQuery(const ASTBackupQuery & query);
    void copySettingsToQuery(ASTBackupQuery & query) const;

    /// Returns the restore-specific settings as a string map for observability (see `system.backups`).
    [[nodiscard]] std::map<String, String> getSerializedSettings() const;

    /// Returns only the non-restore-specific settings from a `RESTORE` query.
    /// In contrast to `fromRestoreQuery`, this helper does not touch the
    /// `base_backup_name` AST node, so it is safe to call before
    /// `ReplaceQueryParameterVisitor` has substituted query parameters.
    /// Used by `InterpreterSetQuery::applySettingsFromQuery` to apply core
    /// settings (e.g. `max_execution_time`) before `ProcessList::insert`.
    static CoreSettingsFromQuery extractCoreSettingsFromQuery(const ASTBackupQuery & query);
};

}
