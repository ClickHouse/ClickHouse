#pragma once

#include <Processors/QueryPlan/ISourceStep.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>
#include <QueryPipeline/StreamLocalLimits.h>

namespace DB
{
class ReadFromStreamLikeEngine : public ISourceStep, protected WithContext
{
public:
    ReadFromStreamLikeEngine(
        const Names & column_names_,
        const StorageSnapshotPtr & storage_snapshot_,
        std::shared_ptr<const StorageLimitsList> storage_limits_,
        ContextPtr context_);

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & /*settings*/) final;

protected:
    /// Makes the sources. They must read `columns_to_read`, not the requested columns.
    virtual Pipe makePipe() = 0;

    std::shared_ptr<const StorageLimitsList> storage_limits;

    /// The requested columns, including subcolumns.
    const NamesAndTypesList requested_columns;

    /// The requested columns, with a subcolumn replaced by the column it belongs to.
    /// `initializePipeline` takes the requested subcolumns from these columns.
    const Names columns_to_read;
};
}
