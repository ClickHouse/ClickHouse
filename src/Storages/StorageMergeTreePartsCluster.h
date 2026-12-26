#pragma once

#include <Storages/IStorageCluster.h>


namespace DB
{

/// The storage behind the `mergeTreePartsCluster` table function. It exists for testing the `mergeTreeParts`
/// table function as a building block of distributed queries: it is not a finished feature.
///
/// The initiator has a `MergeTree` table whose data is on a disk that every node of a cluster can reach
/// (an object storage). The nodes of the cluster need neither the table nor any other state: the initiator
/// analyzes the indexes of the table, divides the selected mark ranges between the nodes, and sends every
/// node the query with the table replaced by `mergeTreeParts(...)` over its share of the parts. The nodes
/// process the query up to the mergeable state, like the shards of a `Distributed` table do.
///
/// The division is static: it is made once, before the query is sent. A node that is slow keeps its
/// share, and a node that is unavailable fails the query.
class StorageMergeTreePartsCluster final : public IStorageCluster
{
public:
    StorageMergeTreePartsCluster(
        const String & cluster_name_,
        const StorageID & table_id_,
        StoragePtr source_table_,
        const ColumnsDescription & columns_);

    std::string getName() const override { return "MergeTreePartsCluster"; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    /// The nodes do not ask the initiator for tasks: every node gets its parts in the text of its query.
    RemoteQueryExecutor::Extension getTaskIteratorExtension(
        const ActionsDAG::Node * predicate,
        const ActionsDAG * filter_actions_dag,
        const ContextPtr & context,
        ClusterPtr cluster,
        StorageMetadataPtr storage_metadata_snapshot) const override;

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return false; }

private:
    StoragePtr source_table;
    LoggerPtr log;
};

}
