#pragma once

#include <base/types.h>


namespace DB
{
class BackupEntriesCollector;
class RestorerFromBackup;

/// Makes backup entries to copy the SQL-defined handlers (`CREATE HANDLER`) to a backup: a file `<name>.sql` with the
/// stored `CREATE HANDLER` statement for every handler. With the replicated (Keeper) storage, which the hosts of a
/// `BACKUP ... ON CLUSTER` query share, one host writes the same entries for all the hosts sharing it.
/// Called by `StorageSystemHandlers::backupData`.
void backupSQLDefinedHandlers(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup);

/// Tells the restore coordination that this host would restore the SQL-defined handlers from the directory
/// `data_path_in_backup` of the backup. It matters for the replicated (Keeper) storage: the host which restores the
/// handlers into it restores the directories of all the hosts sharing it (see `restoreSQLDefinedHandlers`).
/// Called by `RestorerFromBackup` on every host before the stage in which the handlers are restored.
void registerSQLDefinedHandlersDirForRestore(RestorerFromBackup & restorer, const String & data_path_in_backup);

/// Checks on the initiating host of a `RESTORE ... ON CLUSTER` query that its user may restore the SQL-defined handlers
/// which a host of the query finds in the directory `data_path_in_backup` of the backup. The hosts may run the query
/// with full access, so they cannot check the queries of the handlers against the initiating user as
/// `restoreSQLDefinedHandlers` does without `ON CLUSTER`. So, as for `CREATE HANDLER ... ON CLUSTER`, the user must have
/// full access, and for a handler with SQL SECURITY NONE, whose query uses named collections without a check, also
/// the `NAMED COLLECTION` privilege.
/// Called by `RestorerFromBackup` for every host of the query before the query is sent to the hosts.
void checkAccessToRestoreSQLDefinedHandlersOnCluster(const RestorerFromBackup & restorer, const String & data_path_in_backup);

/// Restores the SQL-defined handlers from a backup. Every statement is read and parsed, and then checked as
/// `CREATE HANDLER` checks it - against the user who restores it - before any handler is stored, and the handlers
/// are stored through `SQLDefinedHandlersFactory`, as `CREATE HANDLER` and `ALTER HANDLER` store them. What happens
/// to a handler which already exists is chosen by the `create_handler` setting of `RESTORE`.
/// With the replicated (Keeper) storage one of the hosts sharing it restores the handlers - from the directories
/// of all these hosts, which differ if the backup was taken from hosts with storages of their own - and the other
/// hosts pick them up from Keeper.
/// Called by `StorageSystemHandlers::restoreDataFromBackup`.
void restoreSQLDefinedHandlers(RestorerFromBackup & restorer, const String & data_path_in_backup);

}
