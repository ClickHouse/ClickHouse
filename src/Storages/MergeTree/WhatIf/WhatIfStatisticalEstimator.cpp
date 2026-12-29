#include <Storages/MergeTree/WhatIf/WhatIfStatisticalEstimator.h>

#include <Storages/MergeTree/WhatIf/WhatIfFilterAnalysis.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Interpreters/Context.h>

namespace DB
{

bool tryEstimateWithStatistics(
    WhatIfCandidateResult & result,
    const MergeTreeIndexPtr & index_helper,
    ReadFromMergeTree * read_step,
    const RangesInDataParts & parts,
    const ActionsDAG::Node * filter_node,
    ContextPtr context)
{
    auto metadata = read_step->getStorageMetadata();

    if (!metadata->hasStatistics())
        return false;

    if (parts.empty())
        return false;

    /// Only when filter touches just the index's columns, else other columns'
    /// selectivity leaks into the estimate
    NameSet index_columns_set;
    for (const auto & col : index_helper->getColumnsRequiredForIndexCalc())
        index_columns_set.insert(col);

    NameSet filter_input_columns;
    collectFilterInputColumns(filter_node, filter_input_columns);

    for (const auto & col : filter_input_columns)
        if (!index_columns_set.contains(col))
            return false;

    ConditionSelectivityEstimatorBuilder builder(context);
    NameSet columns_with_statistics;

    auto statistics_cache = context->getStatisticsCache();
    for (const auto & part : parts)
    {
        /// Every selected part counts towards the row count, like in `getConditionSelectivityEstimator`,
        /// even without statistics for the filter columns
        builder.incrementRowCount(part.data_part->rows_count);
        auto stats = part.data_part->loadStatistics(filter_input_columns, statistics_cache.get());
        for (const auto & [column_name, stat] : stats)
        {
            builder.addStatistics(column_name, stat);
            columns_with_statistics.insert(column_name);
        }
    }

    if (columns_with_statistics.empty())
        return false;

    auto estimator = builder.getEstimator();
    if (!estimator)
        return false;

    auto profile = estimator->estimateRelationProfile(metadata, filter_node);

    /// Statistics that are outdated or miss some of the selected rows say nothing about the rest.
    for (const auto & column_name : columns_with_statistics)
    {
        auto it = profile.column_stats.find(column_name);
        if (it == profile.column_stats.end() || it->second.range_provenance.has(PartialStatisticsCoverage))
            return false;
    }

    auto unfiltered = estimator->estimateRelationProfile(metadata);
    if (unfiltered.rows == 0)
        return false;

    result.row_selectivity = std::min(1.0, static_cast<double>(profile.rows) / static_cast<double>(unfiltered.rows));
    result.estimate_source = WhatIfCandidateResult::Statistical;
    return true;
}

}
