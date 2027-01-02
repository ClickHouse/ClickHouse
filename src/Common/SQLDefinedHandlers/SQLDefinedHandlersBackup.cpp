#include <Common/SQLDefinedHandlers/SQLDefinedHandlersBackup.h>

#include <Access/Common/AccessFlags.h>
#include <Access/DefinerDependencies.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestoreSettings.h>
#include <Backups/RestorerFromBackup.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlersFactory.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterCreateHandlerQuery.h>
#include <Parsers/ASTCreateHandlerQuery.h>
#include <Parsers/ParserCreateHandlerQuery.h>
#include <Parsers/parseQuery.h>
#include <base/sort.h>

#include <algorithm>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int HANDLER_ALREADY_EXISTS;
    extern const int KEEPER_EXCEPTION;
}

namespace
{

constexpr std::string_view sql_extension = ".sql";

using HandlerFiles = VectorWithMemoryTracking<std::pair<String /* data path */, String /* filename */>>;

/// Lists the files of the handlers in the directories `data_paths` of the backup.
HandlerFiles listHandlerFiles(const IBackup & backup, const Strings & data_paths)
{
    HandlerFiles entry_files;
    for (const auto & data_path : data_paths)
    {
        Strings filenames = backup.listFiles(data_path, /*recursive*/ false);
        ::sort(filenames.begin(), filenames.end());

        for (auto & filename : filenames)
        {
            if (!filename.ends_with(sql_extension))
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_TABLE,
                    "Cannot restore SQL-defined handlers: File name {} doesn't have the extension {}",
                    String{joinBackupPath(data_path, filename)},
                    sql_extension);
            entry_files.emplace_back(data_path, std::move(filename));
        }
    }
    return entry_files;
}

/// Reads and parses the `CREATE HANDLER` statements in `entry_files`.
/// With several directories the same handler legitimately appears in more than one of them (the backup of a
/// shared storage holds an identical directory for every host sharing it), so identical definitions collapse
/// into one. The same name with a different definition means that the directories hold handlers which could
/// not have coexisted in one storage; silently picking one of the definitions would restore a wrong handler,
/// so such a backup is refused.
VectorWithMemoryTracking<ASTPtr> readHandlerStatements(const RestorerFromBackup & restorer, const HandlerFiles & entry_files)
{
    const auto backup = restorer.getBackup();
    const auto context = restorer.getContext();

    VectorWithMemoryTracking<ASTPtr> create_queries;
    create_queries.reserve(entry_files.size());
    UnorderedMapWithMemoryTracking<String /* handler name */, std::pair<String /* statement */, String /* file */>> statements_by_name;
    for (const auto & [data_path, filename] : entry_files)
    {
        restorer.checkIsQueryCancelled();

        const String handler_name = unescapeForFileName(filename.substr(0, filename.size() - sql_extension.size()));
        const String filepath = joinBackupPath(data_path, filename);

        String statement;
        {
            auto in = backup->readFile(filepath);
            readStringUntilEOF(statement, *in);
        }

        ParserCreateHandlerQuery parser(statement.data() + statement.size());
        auto ast = parseQuery(
            parser,
            statement,
            "in file " + filepath + " from backup " + backup->getNameForLogging(),
            0,
            context->getSettingsRef()[Setting::max_parser_depth],
            context->getSettingsRef()[Setting::max_parser_backtracks]);

        /// The entries are written by `backupSQLDefinedHandlers`: a `CREATE HANDLER` statement in the file named
        /// after the handler. Anything else is not such a backup.
        const auto & create = ast->as<const ASTCreateHandlerQuery &>();
        if (create.is_alter || !create.cluster.empty() || create.handler_name != handler_name)
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_TABLE,
                "Cannot restore SQL-defined handlers: file {} in backup {} is not the CREATE HANDLER statement of the handler `{}`",
                filepath,
                backup->getNameForLogging(),
                handler_name);

        String formatted_statement = ast->formatWithSecretsOneLine();
        auto [it, inserted] = statements_by_name.try_emplace(handler_name, formatted_statement, filepath);
        if (!inserted)
        {
            if (it->second.first != formatted_statement)
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_TABLE,
                    "Cannot restore SQL-defined handlers: backup {} holds different definitions of the handler `{}` in the "
                    "files {} and {}. The backup was taken from hosts which did not share the storage of handlers, and it "
                    "is being restored into a storage shared by the hosts of this query. Restore the part of one host "
                    "without ON CLUSTER, choosing it with the settings shard_num_in_backup and replica_num_in_backup",
                    backup->getNameForLogging(),
                    handler_name,
                    it->second.second,
                    filepath);
            continue;
        }

        create_queries.push_back(std::move(ast));
    }
    return create_queries;
}

}


void backupSQLDefinedHandlers(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup)
{
    auto & factory = SQLDefinedHandlersFactory::instance();

    /// The statements are copied as they are stored: like the definition of a table in a backup, they keep the
    /// secrets of the query (e.g. the credentials in the arguments of a table function) in clear text.
    const auto handlers = factory.getAllLatest();

    VectorWithMemoryTracking<std::pair<String, BackupEntryPtr>> backup_entries;
    backup_entries.reserve(handlers->size());
    for (const auto & [handler_name, handler] : *handlers)
        backup_entries.emplace_back(
            escapeForFileName(handler_name) + String{sql_extension}, std::make_shared<BackupEntryFromMemory>(handler->create_statement));

    if (!factory.isReplicated())
    {
        for (const auto & [file_name, entry] : backup_entries)
            backup_entries_collector.addBackupEntry(joinBackupPath(data_path_in_backup, file_name), entry);
        return;
    }

    /// The Keeper storage is shared by all replicas: register the directory with the backup coordination - even
    /// when this host found no handlers, because another host may read the storage a moment later - and emit the
    /// entries from a post task, so only one host writes them, the same ones for every host.
    String replication_id = factory.getReplicationID();

    auto backup_coordination = backup_entries_collector.getBackupCoordination();
    backup_coordination->addReplicatedSQLDefinedHandlersDir(replication_id, data_path_in_backup);

    /// On the stage of running post tasks, all directories will already be added to the backup coordination object.
    /// They will only be returned for one of the hosts below, for the rest an empty list.
    /// See also `BackupCoordinationReplicatedDirectories` class.
    backup_entries_collector.addPostTask(
        [my_backup_entries = std::move(backup_entries),
         my_replication_id = std::move(replication_id),
         &backup_entries_collector,
         backup_coordination]
        {
            auto dirs = backup_coordination->getReplicatedSQLDefinedHandlersDirs(my_replication_id);

            for (const auto & dir : dirs)
            {
                for (const auto & [file_name, entry] : my_backup_entries)
                    backup_entries_collector.addBackupEntry(joinBackupPath(dir, file_name), entry);
            }
        });
}


void registerSQLDefinedHandlersDirForRestore(RestorerFromBackup & restorer, const String & data_path_in_backup)
{
    auto & factory = SQLDefinedHandlersFactory::instance();
    if (!factory.isReplicated())
        return;
    restorer.getRestoreCoordination()->addReplicatedSQLDefinedHandlersDir(factory.getReplicationID(), data_path_in_backup);
}


void checkAccessToRestoreSQLDefinedHandlersOnCluster(const RestorerFromBackup & restorer, const String & data_path_in_backup)
{
    const auto context = restorer.getContext();

    if (!InterpreterCreateHandlerQuery::hasFullAccess(context))
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "RESTORE ... ON CLUSTER of SQL-defined handlers requires a user with full access: the queries of the handlers "
            "cannot be checked against the privileges of the user `{}` on the other hosts. Run the restore on each host "
            "instead, or exclude the table `system.handlers` from the restore",
            context->getUserName());

    /// `CREATE HANDLER ... ON CLUSTER` refuses the DEFINER and SQL SECURITY clauses, but the statements of a backup
    /// have them, and what full access means depends on them. Which handlers the host will store is not known here
    /// (it depends on the handlers the host has), so every handler the host can read is checked.
    const auto entry_files = listHandlerFiles(*restorer.getBackup(), {data_path_in_backup});
    for (const auto & ast : readHandlerStatements(restorer, entry_files))
    {
        const auto & create = ast->as<const ASTCreateHandlerQuery &>();
        if (!InterpreterCreateHandlerQuery::hasFullAccessToStore(create, context))
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "RESTORE ... ON CLUSTER of the SQL-defined handler `{}` requires a user with full access, which for a handler "
                "with SQL SECURITY NONE includes the NAMED COLLECTION privilege: the query of the handler cannot be checked "
                "against the privileges of the user `{}` on the other hosts. Run the restore on each host instead, or "
                "exclude the table `system.handlers` from the restore",
                create.handler_name,
                context->getUserName());
    }
}


void restoreSQLDefinedHandlers(RestorerFromBackup & restorer, const String & data_path_in_backup)
{
    auto & factory = SQLDefinedHandlersFactory::instance();

    Strings data_paths;
    if (factory.isReplicated())
    {
        auto restore_coordination = restorer.getRestoreCoordination();
        const String replication_id = factory.getReplicationID();

        if (!restore_coordination->acquireReplicatedSQLDefinedHandlers(replication_id))
            return; /// Another replica is already restoring the handlers into the shared storage.

        /// The directories registered by every host sharing this storage (see
        /// `RestorerFromBackup::registerSQLDefinedHandlersForRestore`). They hold identical entries when the backup
        /// was taken from hosts sharing a storage the same way, but a backup taken from hosts with per-host
        /// storages (the `local` type) holds the handlers of each host in its own directory, and restoring just
        /// this host's directory would silently lose the handlers of the others.
        data_paths = restore_coordination->getReplicatedSQLDefinedHandlersDirs(replication_id);
        if (std::find(data_paths.begin(), data_paths.end(), data_path_in_backup) == data_paths.end())
            data_paths.push_back(data_path_in_backup);
        ::sort(data_paths.begin(), data_paths.end());
    }
    else
    {
        data_paths = {data_path_in_backup};
    }

    auto backup = restorer.getBackup();

    const auto entry_files = listHandlerFiles(*backup, data_paths);
    if (entry_files.empty())
        return; /// Nothing to restore.

    const auto & restore_settings = restorer.getRestoreSettings();

    /// An internal restore executes a query dispatched by the initiating host of a `RESTORE ON CLUSTER`, possibly
    /// with full access (the default `distributed_ddl_use_initial_user_and_roles = false`), so the checks below may
    /// pass for an initiating user who could not create these handlers. The initiating host must therefore require
    /// full access of the initiating user before the query is dispatched, as it does for `CREATE HANDLER ... ON
    /// CLUSTER` (see `checkAccessToRestoreSQLDefinedHandlersOnCluster`). An initiator predating the restore of
    /// handlers requires nothing for them, so the handlers must not be restored: fail close. Its coordination
    /// version shows whether the initiator ran the check.
    if (restore_settings.internal && !restorer.getRestoreCoordination()->doesInitiatorCheckSQLDefinedHandlersRestoreRights())
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "Cannot restore the SQL-defined handlers from backup {}: the initiating host of this ON CLUSTER query is "
            "too old to check what restoring them requires of the initiating user. Upgrade the initiating host or run "
            "the restore on an upgraded host",
            backup->getNameForLogging());

    auto context = restorer.getContext();

    /// Read and parse every statement before anything is checked or stored.
    auto create_queries = readHandlerStatements(restorer, entry_files);

    const auto mode = restore_settings.create_handler;

    /// Decide what to do with every handler, and check all of them against the user, before the first one is
    /// stored: a handler from the backup which the user may not store fails the restore before it has changed
    /// anything. The handlers are then stored one by one, so a failure which shows only then - a handler ambiguous
    /// with an existing one, a concurrent change of the handlers - leaves the ones already stored, as any failed
    /// `RESTORE` leaves what it has restored.
    struct HandlerToRestore
    {
        ASTPtr create_query;
        bool replace_existing = false;
    };
    VectorWithMemoryTracking<HandlerToRestore> handlers_to_restore;
    handlers_to_restore.reserve(create_queries.size());
    size_t num_existing_kept = 0;
    bool creates_handlers = false;
    bool replaces_handlers = false;

    const auto existing_handlers = factory.getAllLatest();
    for (auto & ast : create_queries)
    {
        const auto & create = ast->as<const ASTCreateHandlerQuery &>();

        const bool exists = existing_handlers->contains(create.handler_name);
        if (exists)
        {
            /// As `CREATE HANDLER IF NOT EXISTS` does, without checking a definition which is not going to be stored.
            if (mode == RestoreHandlerCreationMode::kCreateIfNotExists)
            {
                ++num_existing_kept;
                continue;
            }
            if (mode == RestoreHandlerCreationMode::kCreate)
                throw Exception(
                    ErrorCodes::HANDLER_ALREADY_EXISTS,
                    "Cannot restore the handler `{}` from backup {}: it already exists (SETTINGS create_handler = "
                    "'if-not-exists' keeps the existing handler, and 'replace' replaces it)",
                    create.handler_name,
                    backup->getNameForLogging());
        }

        if (exists)
            replaces_handlers = true;
        else
            creates_handlers = true;
        handlers_to_restore.push_back({std::move(ast), exists});
    }

    /// The statements come from the backup, and whoever restores the backup may also have written it. Storing them
    /// is therefore the same as executing them: they are checked against the user who restores them, exactly as
    /// the `CREATE HANDLER` (or, for a replaced handler, `ALTER HANDLER`) queries of this user would be, so a
    /// restore cannot store a handler - with another definer, with `SQL SECURITY NONE`, or with a query reading
    /// what the user may not read - which the user could not create.
    /// `RestorerFromBackup::checkAccessForObjectsFoundInBackup` has already required the grants, but it compares
    /// only the grants: this check also refuses what else refuses these queries, a `readonly` session and
    /// `allow_ddl = 0`.
    if (creates_handlers)
        context->checkAccess(AccessType::CREATE_HANDLER);
    if (replaces_handlers)
        context->checkAccess(AccessType::ALTER_HANDLER);

    /// A handler is stored before it is registered as a dependent of its definer, as in `CREATE HANDLER`.
    DefinerHolds definer_holds;
    definer_holds.keep();
    for (auto & handler_to_restore : handlers_to_restore)
        InterpreterCreateHandlerQuery::checkAccessAndPrepareToStore(
            handler_to_restore.create_query->as<ASTCreateHandlerQuery &>(), context, LoadingStrictnessLevel::RESTORE, definer_holds);

    for (auto & [ast, replace_existing] : handlers_to_restore)
    {
        /// A cancelled restore (`KILL QUERY`) must not store the remaining handlers.
        restorer.checkIsQueryCancelled();

        auto & create = ast->as<ASTCreateHandlerQuery &>();

        if (!replace_existing)
        {
            /// The handler did not exist when it was looked up above. If it has been created since then, the default
            /// mode keeps it, and the `'create'` and `'replace'` modes report it.
            create.if_not_exists = (mode == RestoreHandlerCreationMode::kCreateIfNotExists);
            factory.createFromSQL(create);
            continue;
        }

        /// Replace the definition in place, as `ALTER HANDLER` setting every clause would: the handler never
        /// disappears in between, and the definition is stored only if the handler was not changed since it was read.
        bool replaced = false;
        for (size_t attempt = 0; attempt < SQLDefinedHandlersFactory::max_replicated_write_attempts && !replaced; ++attempt)
            replaced = factory.updateFromSQL(create, factory.prepareAlter(create.handler_name), create);

        if (!replaced)
            throw Exception(
                ErrorCodes::KEEPER_EXCEPTION,
                "Could not replace the handler `{}`: the set of handlers kept changing concurrently",
                create.handler_name);
    }

    LOG_DEBUG(
        getLogger("restoreSQLDefinedHandlers"),
        "Restored {} SQL-defined handlers from backup {}, kept {} existing ones",
        handlers_to_restore.size(),
        backup->getNameForLogging(),
        num_existing_kept);
}

}
