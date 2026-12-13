#pragma once

#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/RangesInDataPart.h>

namespace DB
{

/// Source step created by the `optimizeTrivialCountFromTextIndex` pass.
/// Reads the text index at execution time and emits one `count()` aggregate state per slice of rows of a part,
/// which the `AggregatingStep` above merges into the final count. The slices are claimed one by one by `num_streams`
/// sources, so a large part is counted in parallel, and the reads are cancellable between posting blocks and windows.
/// The work of the index goes to `data_skipping_indices_stats` of `query_context`, if it is set.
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
        size_t num_streams_,
        ContextMutablePtr query_context_);

    [[nodiscard]] String getName() const override { return "ReadFromTextIndexCount"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

private:
    RangesInDataParts parts;
    std::shared_ptr<const ResolvedQuery> resolved;
    MergeTreeReaderSettings reader_settings;
    size_t num_streams;
    ContextMutablePtr query_context;
};

}
