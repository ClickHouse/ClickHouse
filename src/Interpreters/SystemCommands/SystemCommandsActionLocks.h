#pragma once

#include <Interpreters/SystemCommands/ISystemCommand.h>
#include <Common/ActionLock.h>

#include <map>


namespace DB
{

class IDatabase;
using DatabasePtr = std::shared_ptr<IDatabase>;
using Databases = std::map<String, DatabasePtr, std::less<>>;

/// Implements `SYSTEM [START|STOP] <action from ActionLocks>`: for the volume of the query, for the table of the query,
/// or, if the query has neither, for all tables that the user has access to.
void startStopAction(SystemCommandContext & context, StorageActionBlockType action_type, bool start);

/// Starts or stops the action for all tables of the database that the user has access to.
void startStopActionInDatabase(
    StorageActionBlockType action_type,
    bool start,
    const String & database_name,
    const DatabasePtr & database,
    const ContextPtr & local_context,
    LoggerPtr log);

/// The databases whose tables a server-wide command goes over, as `DatabaseCatalog` does when it flushes buffered tables.
/// Not the remote databases (`MySQL`, `PostgreSQL`, `Remote`): their tables have no background actions, and listing them
/// connects to the remote server, so an unreachable server would fail the command and its address would be reported
/// even to a user who cannot see the database. Nor an `Overlay` database: listing it lists its sources, which can be
/// remote databases, and its sources are visited on their own.
Databases getDatabasesOwningLocalTables();

}
