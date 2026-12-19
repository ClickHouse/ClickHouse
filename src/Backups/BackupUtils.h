#pragma once

#include <Parsers/ASTBackupQuery.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <optional>


namespace DB
{
class IBackup;
class AccessRightsElements;
class ASTCreateQuery;
class DDLRenamingMap;
struct QualifiedTableName;

namespace BackupUtils
{

/// Initializes a DDLRenamingMap from a BACKUP or RESTORE query.
DDLRenamingMap makeRenamingMap(const ASTBackupQuery::Elements & elements);

/// Whether a specified name is the name of the `system.named_collections` table.
bool isSystemNamedCollectionsTable(const QualifiedTableName & table_name);

/// Whether a DATABASE or ALL element of the query selects the data of the `system.named_collections`
/// table. An element selecting the table but excluding its data (`EXCEPT DATA FROM TABLES`) keeps
/// only the table's definition in the backup, which exports no collection.
bool wildcardSelectionExportsSystemNamedCollections(const ASTBackupQuery::Elements & elements);

/// Whether a TABLE element of the query names the `system.named_collections` table without excluding
/// its data through `EXCEPT DATA FROM TABLE`.
bool explicitSelectionExportsSystemNamedCollections(const ASTBackupQuery::Elements & elements);

/// Excludes `system.named_collections` from every wildcard (DATABASE or ALL) element selecting its
/// data, through the element's `EXCEPT TABLES` clause. `BackupsWorker` rewrites a dispatched ON
/// CLUSTER query this way when the initiating user may not read the collection values: the hosts
/// then skip the export, and - unlike a forwarded, resolved `backup_named_collections = false` - the
/// rewritten query stays accepted by hosts predating that setting. An element already excluding the
/// table's data exports nothing and is left as written, keeping the table's definition in the backup.
void excludeSystemNamedCollectionsFromWildcardSelection(ASTBackupQuery::Elements & elements);

/// Returns access required to execute BACKUP query. `backup_named_collections` is the value of the
/// backup setting of the same name; it decides whether selecting the data of the
/// `system.named_collections` table requires the rights to read the collections' values (see
/// `BackupSettings`). A selection excluding the table's data requires none of those rights.
/// `backup_create_database_for_tables` is the setting of the same name; when set, a `TABLE` element
/// also stores its database's `CREATE DATABASE` query (which can carry engine credentials), so it
/// then requires `BACKUP` on the whole database, as `BACKUP DATABASE` does.
AccessRightsElements getRequiredAccessToBackup(
    const ASTBackupQuery::Elements & elements,
    std::optional<bool> backup_named_collections,
    bool backup_create_database_for_tables = false);

/// An older server accepted the `disk` of a BigLake catalog together with Google credentials, which `CREATE` refuses:
/// the data files would be read with the credentials of the disk, not of the catalog. Removes `disk` from such a
/// definition, so it is the one `CREATE` accepts and the credentials of the catalog read the data files.
/// Returns whether it was removed.
bool removeDiskOfBigLakeCatalogWithGoogleCredentials(ASTCreateQuery & create);

/// Checks the definition of a restored table - it must correspond to the definition from the backup.
/// `restoring_user_name` is the user who runs the `RESTORE`, if the comparison is done for one (empty otherwise).
bool compareRestoredTableDef(const IAST & restored_table_create_query, const IAST & create_query_from_backup, const ContextPtr & global_context, const String & restoring_user_name = {});
bool compareRestoredDatabaseDef(
    const IAST & restored_database_create_query,
    const IAST & create_query_from_backup,
    const IAST * create_query_from_backup_with_disk,
    const ContextPtr & global_context);

/// Returns true if this table should be skipped while making a backup because it's an inner table.
bool isInnerTable(const QualifiedTableName & table_name);
bool isInnerTable(const String & database_name, const String & table_name);

/// Suffix of the file storing a replicated table's metadata version in a backup.
constexpr std::string_view METADATA_VERSION_FILE_SUFFIX = ".metadata_version.txt";

/// Returns the path in backup to the file storing a replicated table's metadata version,
/// placed next to the table's metadata file ("<table>.sql" -> "<table>.metadata_version.txt").
String getMetadataVersionPathInBackup(const String & table_metadata_path_in_backup);

/// A table on a storage policy marked `backup_metadata_only` gets its data from the storage itself, e.g. a shared
/// read-only dataset: `BACKUP` stores only the definition of the table, and `RESTORE` recreates the table with its UUID
/// from the backup, because the data is on the storage under a path derived from the UUID, and doesn't restore data.

/// Whether `storage` keeps its data on a storage policy marked `backup_metadata_only`. Only for the plain `MergeTree` family:
/// for a replicated or shared `MergeTree` table, or a view with an inner table on such a policy, it warns and returns false.
bool isDataOnBackupMetadataOnlyStoragePolicy(const StoragePtr & storage, const ContextPtr & context);

/// The same for a table that may not exist on this host: a `Replicated` database gives only the definition of a table
/// not created on this replica yet, and then the definition decides.
bool isDataOnBackupMetadataOnlyStoragePolicy(const StoragePtr & storage, const ASTPtr & create_table_query, const ContextPtr & context);

/// Whether a table created by `create_query` is on a storage policy marked `backup_metadata_only`.
bool isCreatedOnBackupMetadataOnlyStoragePolicy(const ASTCreateQuery & create_query, const ContextPtr & context);

/// Opens the chain of base backups of `backup`, with the context it was opened with: so the rights on their locators are
/// checked for the user who opens it, before another context opens them without a user. Throws for a cycle.
void openBaseBackups(const IBackup & backup);

/// The state a backup keeps for each file (its backup entries and file info, the state of writing it) is allocated with `operator new`,
/// which the memory tracker counts but does not refuse at the memory limit, so the code adding this state checks the limit itself, once per
/// 1000 files: when `num_files`, the number of files with such state, is a multiple of 1000. A loop calling it before each file checks the
/// limit before the first one too.
void checkMemoryLimitPeriodically(size_t num_files);

/// The same for files added in a batch: checks the limit when the number of files reaches or passes a multiple of 1000 on its way from
/// `num_files_before` to `num_files_after`.
void checkMemoryLimitPeriodically(size_t num_files_before, size_t num_files_after);

}

}
