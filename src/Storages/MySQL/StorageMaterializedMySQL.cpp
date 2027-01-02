#include <Storages/MySQL/StorageMaterializedMySQL.h>

#if USE_MYSQL

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Storages/AlterCommands.h>
#include <Storages/MySQL/MySQLReplicationHandler.h>
#include <Storages/PartitionCommands.h>
#include <Storages/StorageInMemoryMetadata.h>


namespace DB
{

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int TABLE_IS_DROPPED;
    extern const int TABLE_IS_READ_ONLY;
}

namespace
{

/// The identifier has no UUID: the UUID belongs to the table with the data, and whatever finds a table by its UUID
/// (the cache of the tables of a query, for one) gets that table and not this one.
StorageID getIDWithoutUUID(const StoragePtr & nested)
{
    auto nested_id = nested->getStorageID();
    return StorageID(nested_id.database_name, nested_id.table_name);
}

}

StorageMaterializedMySQL::StorageMaterializedMySQL(StoragePtr nested_)
    : StorageProxy(getIDWithoutUUID(nested_))
    , nested(std::move(nested_))
{
    auto metadata_handle = nested->getInMemoryMetadataPtr(nullptr, false);
    nested_metadata = metadata_handle;
    setInMemoryMetadata(*nested_metadata);
}

void StorageMaterializedMySQL::throwReadOnly() const
{
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
        "The table {} is a replica of a table of MySQL: it cannot be changed, it changes when the table of MySQL does",
        getStorageID().getNameForLogs());
}

bool StorageMaterializedMySQL::needRewriteQueryWithFinal(const Names & column_names) const
{
    /// A query which asks for the versions of the rows wants to see all of them, and the deleted rows too.
    /// The flag of a deleted row does not count: the planner can read it by itself as the smallest column of the table.
    for (const auto & name : column_names)
        if (name == MySQLReplicationHandler::version_column_name)
            return false;
    return true;
}

void StorageMaterializedMySQL::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & /*storage_snapshot*/,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    auto lock = nested->lockForShare(context->getCurrentQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
    /// The structure of the table is the one which the query was analyzed with.
    auto nested_snapshot = nested->getStorageSnapshot(nested_metadata, context);

    /// `FINAL` is in the query already: see `needRewriteQueryWithFinal`.
    nested->read(query_plan, column_names, nested_snapshot, query_info, context, processed_stage, max_block_size, num_streams);

    if (!query_plan.isInitialized())
    {
        InterpreterSelectQuery::addEmptySourceToQueryPlan(query_plan, nested_snapshot->getSampleBlockForColumns(column_names), query_info);
        return;
    }

    query_plan.addTableLock(lock);
    query_plan.addStorageHolder(nested);
    query_plan.addStorageHolder(shared_from_this());
}

SinkToStoragePtr StorageMaterializedMySQL::write(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, bool)
{
    throwReadOnly();
}

StorageWriteSessionPtr StorageMaterializedMySQL::beginWrite(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, bool)
{
    throwReadOnly();
}

void StorageMaterializedMySQL::checkInsertIsAllowed(ContextPtr) const
{
    throwReadOnly();
}

void StorageMaterializedMySQL::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &)
{
    throwReadOnly();
}

std::expected<void, PreformattedMessage> StorageMaterializedMySQL::supportsLightweightUpdate() const
{
    return std::unexpected(PreformattedMessage::create("The table is a replica of a table of MySQL: it cannot be changed"));
}

void StorageMaterializedMySQL::checkMutationIsPossible(const MutationCommands &, const Settings &) const
{
    throwReadOnly();
}

void StorageMaterializedMySQL::mutate(const MutationCommands &, ContextPtr)
{
    throwReadOnly();
}

void StorageMaterializedMySQL::checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const
{
    /// The columns are what the table of MySQL has. The rest is about how the data is kept in ClickHouse.
    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case AlterCommand::ADD_INDEX:
            case AlterCommand::DROP_INDEX:
            case AlterCommand::ADD_PROJECTION:
            case AlterCommand::DROP_PROJECTION:
            case AlterCommand::ADD_STATISTICS:
            case AlterCommand::DROP_STATISTICS:
            case AlterCommand::MODIFY_STATISTICS:
            case AlterCommand::MODIFY_TTL:
            case AlterCommand::REMOVE_TTL:
            case AlterCommand::MODIFY_SETTING:
            case AlterCommand::RESET_SETTING:
            case AlterCommand::COMMENT_TABLE:
            case AlterCommand::COMMENT_COLUMN:
                break;
            default:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The table {} is a replica of a table of MySQL: its columns and its key cannot be changed in ClickHouse. "
                    "The indexes, the projections, the statistics, the TTL, the settings and the comments can",
                    getStorageID().getNameForLogs());
        }
    }

    /// The engine reads a table from MySQL again into another table and puts it in the place of this one, with what
    /// the queries have changed in this one; a table can be renamed too, as it is renamed in MySQL. This query holds
    /// the lock of the name under which it has found the table, and the engine takes the same lock for the exchange.
    /// If the table has another name now, the exchange was first: a change of this table would be lost with it.
    if (nested->getStorageID().table_name != getStorageID().table_name)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED,
            "The table {} was replaced by the table which the engine has read from MySQL, or was renamed, "
            "while the query was waiting for it: repeat the query", getStorageID().getNameForLogs());

    nested->checkAlterIsPossible(commands, context);
}

void StorageMaterializedMySQL::checkAlterPartitionIsPossible(
    const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot, const Settings & settings, ContextPtr context) const
{
    /// The data of the partitions is the data of the table of MySQL: only what does not change it is allowed.
    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case PartitionCommand::FREEZE_PARTITION:
            case PartitionCommand::FREEZE_ALL_PARTITIONS:
            case PartitionCommand::UNFREEZE_PARTITION:
            case PartitionCommand::UNFREEZE_ALL_PARTITIONS:
                break;
            case PartitionCommand::MOVE_PARTITION:
                /// To another disk or volume the data stays in the table; to another table it leaves the table.
                if (command.move_destination_type != PartitionCommand::MoveDestinationType::DISK
                    && command.move_destination_type != PartitionCommand::MoveDestinationType::VOLUME)
                    throwReadOnly();
                break;
            default:
                throwReadOnly();
        }
    }

    nested->checkAlterPartitionIsPossible(commands, metadata_snapshot, settings, context);
}

}

#endif
