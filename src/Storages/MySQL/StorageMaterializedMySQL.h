#pragma once

#include "config.h"

#if USE_MYSQL

#include <Storages/StorageProxy.h>


namespace DB
{

/** A table of a database with the `MaterializedMySQL` engine as the queries see it.
  *
  * The data of a table of MySQL is in a `ReplacingMergeTree` table, which has a row for every version of a row
  * of MySQL and for every deleted row, until they are merged away. This storage is a view of that table which shows
  * the rows as they are in MySQL: it reads the table with `FINAL`, which leaves the last version of every row
  * and no deleted rows.
  *
  * `FINAL` is not applied to a query which reads the `_version` column: this is the way to look at the history
  * of the changes.
  *
  * The table cannot be written to, and its columns cannot be changed: it is what the table of MySQL is.
  * The indexes, the projections, the TTL and the settings of the table in ClickHouse can be changed.
  *
  * The objects of this class are not registered anywhere: the database makes one for every lookup of a table
  * by a query out of the tables which it has. Such an object has no UUID, as the UUID is the one of the table with the data.
  */
class StorageMaterializedMySQL final : public StorageProxy
{
public:
    explicit StorageMaterializedMySQL(StoragePtr nested_);

    String getName() const override { return "MaterializedMySQL"; }

    StoragePtr getNested() const override { return nested; }
    StoragePtr tryGetNested() const override { return nested; }

    bool supportsFinal() const override { return true; }
    bool needRewriteQueryWithFinal(const Names & column_names) const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;
    StorageWriteSessionPtr beginWrite(
        const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;
    void checkInsertIsAllowed(ContextPtr context) const override;

    bool supportsTruncate() const override { return false; }
    void truncate(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, TableExclusiveLockHolder & lock) override;

    bool supportsDelete() const override { return false; }
    bool supportsLightweightDelete() const override { return false; }
    std::expected<void, PreformattedMessage> supportsLightweightUpdate() const override;
    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override;
    void mutate(const MutationCommands & commands, ContextPtr context) override;
    /// `StorageProxy` hands the mutations to the nested table, which would let `ALTER TABLE ... DELETE` and `UPDATE`
    /// change the replica bypassing `checkMutationIsPossible` and `mutate` above. The mutations stay with this table.
    StoragePtr getStorageForMutations(const ContextPtr & /*context*/) const override { return nullptr; }

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;
    void checkAlterPartitionIsPossible(
        const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot, const Settings & settings, ContextPtr context) const override;

    /// The table which this one shows is owned by the database.
    void startup() override {}
    void shutdown(bool) override {}
    void flushAndPrepareForShutdown() override {}
    void drop() override {}

private:
    [[noreturn]] void throwReadOnly() const;

    StoragePtr nested;
    /// The structure of the table as it was when this object was made for a query.
    StorageMetadataPtr nested_metadata;
};

}

#endif
