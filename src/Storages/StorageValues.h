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

    /// The physical columns its data does not hold: the data may be narrower than the description.
    NameSet getUnreadableColumns(const ContextPtr & query_context) const override;

    /// Returns the prepared pipe if it was not read.
    std::optional<Pipe> extractPreparedPipe();

    /// While it is not allowed, reading the prepared pipe throws.
    void setPreparedPipeReadAllowed(bool value) { prepared_pipe_read_allowed = value; }

    /// `SELECT` on the table this storage stands for was checked by whoever reads it, and only `columns` may be read.
    void setAccessChecked(NameSet columns)
    {
        access_checked = true;
        columns_allowed_to_select = std::move(columns);
    }
    [[nodiscard]] bool isAccessChecked() const { return access_checked; }
    [[nodiscard]] const NameSet & getColumnsAllowedToSelect() const { return columns_allowed_to_select; }

private:
    Block res_block;
    Pipe prepared_pipe;
    /// The prepared pipe can be read only once.
    bool has_prepared_pipe = false;
    bool prepared_pipe_was_read = false;
    bool prepared_pipe_read_allowed = true;
    NameSet unreadable_columns;
    bool access_checked = false;
    NameSet columns_allowed_to_select;
};

}
