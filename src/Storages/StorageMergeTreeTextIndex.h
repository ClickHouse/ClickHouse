#pragma once

#include <QueryPipeline/Pipe.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/StorageWithCommonVirtualColumns.h>

namespace DB
{

class MergeTreeIndexText;

/// Internal temporary storage for table function mergeTreeTextIndex(...)
class StorageMergeTreeTextIndex final : public StorageWithCommonVirtualColumns
{
public:
    static const ColumnWithTypeAndName part_name_column;

    /// `source_table_id_` is the name the query found `source_table_` by.
    StorageMergeTreeTextIndex(
        const StorageID & table_id_,
        const StoragePtr & source_table_,
        const StorageID & source_table_id_,
        StorageMetadataPtr source_metadata_,
        MergeTreeIndexPtr text_index_,
        const ColumnsDescription & columns);

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processing_stage,
        size_t max_block_size,
        size_t num_streams) override;

    String getName() const override { return "MergeTreeTextIndex"; }

    /// Besides `_table` and `_database`, the columns of the posting lists of the index: `row_id`, and `weight`
    /// and `positions` if the index stores them. Reading one returns a row per posting instead of a row per token.
    static VirtualColumnsDescription createVirtuals(const MergeTreeIndexText & text_index);

    /// Throws if the user may not read the tokens of `index` of `source_table`, found by the name `source_table_id`.
    /// `source_metadata` must be the metadata the index was built from, so the columns the check authorizes are the ones
    /// the index is computed over.
    static void checkAccess(
        const ContextPtr & context,
        const IStorage & source_table,
        const StorageID & source_table_id,
        const StorageInMemoryMetadata & source_metadata,
        const IMergeTreeIndex & index);

private:
    friend class ReadFromMergeTreeTextIndex;

    StoragePtr source_table;
    StorageID source_table_id;
    /// The source metadata `text_index` was built from.
    StorageMetadataPtr source_metadata;
    MergeTreeIndexPtr text_index;
};

}
