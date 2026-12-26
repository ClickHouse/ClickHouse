#pragma once

#include <Storages/IStorage.h>
#include <Storages/NullTableSubscribers.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/Pipe.h>


namespace DB
{

/** When writing, does nothing.
  * When reading, returns nothing.
  * A streaming query (`SELECT ... FROM null_table STREAM`) receives every block inserted into the table while it runs,
  * so the table is an ephemeral queue with many producers and many consumers.
  */
class StorageNull final : public IStorage
{
public:
    StorageNull(
        const StorageID & table_id_, ColumnsDescription columns_description_, ConstraintsDescription constraints_, const String & comment)
        : IStorage(table_id_)
    {
        StorageInMemoryMetadata storage_metadata;
        storage_metadata.setColumns(std::move(columns_description_));
        storage_metadata.setConstraints(std::move(constraints_));
        storage_metadata.setComment(comment);
        setInMemoryMetadata(storage_metadata);
    }

    std::string getName() const override { return "Null"; }

    Pipe read(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum /*processing_stage*/,
        size_t /*max_block_size*/,
        size_t /*num_streams*/) override;

    bool supportsStreaming() const override { return true; }

    /// A read always produces exactly one `NullSource`.
    size_t getMaxReadStreams(size_t /*num_streams*/, ContextPtr) override { return 1; }

    bool parallelizeOutputAfterReading(ContextPtr) const override { return false; }

    bool supportsParallelInsert() const override { return true; }

    bool supportsSubcolumns() const override { return true; }

    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool supportsQuantizedCodec() const override { return true; }

    bool supportsTruncate() const override { return false; }

    SinkToStoragePtr write(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr, bool) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;

    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    std::optional<UInt64> totalRows(ContextPtr) const override
    {
        return {0};
    }
    std::optional<UInt64> totalBytes(ContextPtr) const override
    {
        return {0};
    }

private:
    /// The streaming queries that receive the inserted blocks.
    const std::shared_ptr<NullTableSubscribers> subscribers = std::make_shared<NullTableSubscribers>();
};

}
