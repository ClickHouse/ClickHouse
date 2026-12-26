#pragma once

#include <Processors/QueryPlan/ISourceStep.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/RangesInDataPart.h>

namespace DB
{

/// Source step created by the `optimizeTrivialCountFromTextIndex` pass.
/// Reads the dictionaries of the parts while the pipeline is built, because they give most of the counts, but only until each
/// stream has work. The rows of the other parts are divided into slices claimed by up to `num_streams` sources, so a large
/// part is counted in parallel, and the reads are cancellable between posting blocks and windows. Emits `count()` aggregate
/// states, which the `AggregatingStep` above merges into the final count.
class ReadFromTextIndexCount : public ISourceStep
{
public:
    /// The text search query recovered from the index read tasks at plan time.
    struct ResolvedQuery
    {
        MergeTreeIndexWithCondition index;
        std::shared_ptr<MergeTreeIndexConditionText> condition;
        TextSearchQueryPtr query;
    };

    ReadFromTextIndexCount(
        RangesInDataParts parts_,
        ResolvedQuery resolved_,
        MergeTreeReaderSettings reader_settings_,
        const String & count_column_name,
        size_t num_streams_);

    [[nodiscard]] String getName() const override { return "ReadFromTextIndexCount"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

private:
    RangesInDataParts parts;
    std::shared_ptr<const ResolvedQuery> resolved;
    MergeTreeReaderSettings reader_settings;
    size_t num_streams;
};

}
