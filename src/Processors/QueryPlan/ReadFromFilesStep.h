#pragma once

#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/FileReadEstimate.h>

namespace DB
{

/// A file source that can estimate the selected files from metadata during planning.
class ReadFromFilesStep : public SourceStepWithFilter
{
public:
    using SourceStepWithFilter::SourceStepWithFilter;

    StorageMetadataPtr getStorageMetadata() const { return storage_snapshot->metadata; }

    /// The optimizers can ask for the same statistics several times. Reuse the metadata reads
    /// until the filter or requested columns change. An unbuilt set can become ready later.
    std::shared_ptr<const FileReadEstimate> getOrCreateReadEstimate() const
    {
        if (!read_estimate)
            if (auto estimate = estimateRead())
                read_estimate = std::make_shared<const FileReadEstimate>(std::move(*estimate));
        return read_estimate;
    }

    void applyFilters(ActionDAGNodes added_filter_nodes) override
    {
        SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));
        resetReadEstimate();
    }

protected:
    void resetReadEstimate() { read_estimate.reset(); }

private:
    virtual std::optional<FileReadEstimate> estimateRead() const = 0;
    mutable std::shared_ptr<const FileReadEstimate> read_estimate;
};

}
