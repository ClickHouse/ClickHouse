#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/RangesInDataPart.h>

namespace DB
{

/// Source step created by the `optimizeTrivialCountFromTextIndex` pass.
/// Reads the text index at execution time and emits one `count()` aggregate state per part,
/// which the `AggregatingStep` above merges into the final count. Parts are processed
/// in parallel by `num_streams` sources, and the reads are cancellable between parts.
class ReadFromTextIndexCount : public ISourceStep
{
public:
    /// A text search query of the index, or `and`, `or`, `not` of such predicates.
    struct Predicate
    {
        enum class Type : uint8_t
        {
            Query,
            And,
            Or,
            Not,
        };

        Type type = Type::Query;
        TextSearchQueryPtr query;
        VectorWithMemoryTracking<Predicate> children;
    };

    /// The text search predicate recovered from the index read tasks at plan time.
    struct ResolvedQuery
    {
        MergeTreeIndexWithCondition index;
        std::shared_ptr<MergeTreeIndexConditionText> condition;
        Predicate predicate;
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
