#pragma once

#include <Storages/IStorage.h>
#include <QueryPipeline/Pipe.h>


namespace DB
{

/* One block storage used for values table function
 * It's structure is similar to IStorageSystemOneBlock
 */
class StorageValues final : public IStorage
{
public:
    /// Why we may have virtual columns in the storage from a single block?
    /// Because it used as tmp storage for pushing blocks into views, and some
    /// views may contain virtual columns from original storage.
    StorageValues(
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        Block res_block_,
        VirtualColumnsDescription virtuals_ = {});

    StorageValues(
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        Pipe prepared_pipe_,
        VirtualColumnsDescription virtuals_ = {});

    std::string getName() const override { return "Values"; }

    Pipe read(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;


    /// FIXME probably it should return false, but StorageValues is used in ExecutingInnerQueryFromViewTransform (whatever it is)
    bool supportsTransactions() const override { return true; }

    bool supportsSubcolumns() const override { return true; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }

    bool parallelizeOutputAfterReading(ContextPtr) const override { return false; }

    /// Unknown for a prepared pipe: its rows are not materialized until it is read.
    std::optional<UInt64> totalRows(ContextPtr) const override;

    /// Returns the prepared pipe if it was not read.
    std::optional<Pipe> extractPreparedPipe();

    /// While it is not allowed, reading the prepared pipe throws.
    void setPreparedPipeReadAllowed(bool value) { prepared_pipe_read_allowed = value; }

    /// The block holds the rows of a chain of `UNION` of queries with no `FROM` (see `tryBuildValuesFromUnionOfConstants`).
    /// Every query of the chain would read one row of `system.one`, so a row of the block is counted
    /// in the progress of reading as one row of one byte, whatever its size is.
    void setIsUnionOfConstants() { is_union_of_constants = true; }

private:
    Block res_block;
    Pipe prepared_pipe;
    /// The prepared pipe can be read only once.
    bool has_prepared_pipe = false;
    bool prepared_pipe_was_read = false;
    bool prepared_pipe_read_allowed = true;
    bool is_union_of_constants = false;
};

}
