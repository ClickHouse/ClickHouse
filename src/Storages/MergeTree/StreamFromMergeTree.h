#pragma once

#include <Processors/QueryPlan/SourceStepWithFilter.h>

namespace DB
{

class MergeTreeData;

/// The read of a MergeTree table as a stream.
class StreamFromMergeTree final : public SourceStepWithFilter
{
public:
    StreamFromMergeTree(
        const MergeTreeData & data_,
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        UInt64 max_block_size_,
        size_t num_streams_);

    [[nodiscard]] String getName() const override;
    [[nodiscard]] QueryPlanStepPtr clone() const override;
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;
    void applyFilters(ActionDAGNodes added_filter_nodes) override;
    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override;

    [[nodiscard]] const MergeTreeData & getMergeTreeData() const { return data; }

private:
    const MergeTreeData & data;
    const UInt64 max_block_size;
    const size_t num_streams;
};

}
