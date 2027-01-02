#include <Storages/MergeTree/WhatIf/WhatIfSampling.h>

#include <Common/HashTable/Hash.h>
#include <Common/SipHash.h>
#include <Interpreters/Context.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Planner/Utils.h>
#include <Processors/IProcessor.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/StreamLocalLimits.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS;
    extern const int TOO_MANY_BYTES;
}

size_t samplingStep(UInt64 rows_to_scan, size_t units, UInt64 budget, UInt64 rows_limit)
{
    if (rows_limit != 0)
        budget = budget == 0 ? rows_limit : std::min(budget, rows_limit);
    if (budget == 0 || rows_to_scan <= budget)
        return 1;
    const size_t step = (rows_to_scan + budget - 1) / budget;
    /// the largest step that still samples `min_sampled_units`
    return std::min<size_t>(step, std::max<size_t>(1, (units - 1) / (min_sampled_units - 1)));
}

std::vector<size_t> sampleUnits(size_t units, size_t step, const String & part_name)
{
    std::vector<size_t> sampled;
    const UInt64 seed = sipHash64(part_name);
    for (size_t first = 0; first < units; first += step)
        sampled.push_back(first + intHash64(seed ^ first) % std::min(step, units - first));
    return sampled;
}

WhatIfScanBudget::WhatIfScanBudget(const ReadFromMergeTree & read_step, ContextPtr statement_context_)
    : statement_context(std::move(statement_context_))
{
    const auto & query_limits = read_step.getQueryInfo().storage_limits;
    const StorageLimitsList scopes
        = query_limits ? *query_limits : StorageLimitsList{buildStorageLimits(*read_step.getContext(), SelectQueryOptions{})};
    for (const auto & scope : scopes)
    {
        if (scope.local_limits.mode == LimitsMode::LIMITS_TOTAL && scope.local_limits.size_limits.hasLimits())
            read_limits.push_back({scope.local_limits.size_limits, /*leaf=*/false});
        if (scope.leaf_limits.hasLimits())
            read_limits.push_back({scope.leaf_limits, /*leaf=*/true});
    }
}

WhatIfScanBudget::ReadLimits WhatIfScanBudget::tightestRowLimit() const
{
    ReadLimits result;
    for (const auto & limits : read_limits)
        if (limits.max_rows != 0 && (result.max_rows == 0 || limits.max_rows < result.max_rows))
            result = limits;
    return result;
}

UInt64 WhatIfScanBudget::rowsShare() const
{
    const UInt64 max_rows_to_read = tightestRowLimit().max_rows;
    if (max_rows_to_read == 0)
        return 0;
    return std::max<UInt64>(1, (max_rows_to_read - std::min(rows_before, max_rows_to_read)) / candidates);
}

String WhatIfScanBudget::overShareReason(UInt64 rows_planned, std::string_view units) const
{
    const auto row_limit = tightestRowLimit();
    String limit = fmt::format("{} = {}", row_limit.leaf ? "max_rows_to_read_leaf" : "max_rows_to_read", row_limit.max_rows);
    if (candidates == 1 && rows_before == 0)
        return fmt::format(
            "The estimate would read {} rows, over {} (a sample keeps at least ~{} {} and one per part)",
            rows_planned,
            limit,
            min_sampled_units,
            units);
    if (rows_before != 0)
        limit += fmt::format(" less the {} rows that the statement read before the estimates", rows_before);
    if (candidates > 1)
        limit += fmt::format(" is shared by {} candidates", candidates);
    return fmt::format(
        "The estimate would read {} rows, over its share of {} rows: {} (a sample keeps at least ~{} {} and one per part)",
        rows_planned,
        rowsShare(),
        limit,
        min_sampled_units,
        units);
}

bool WhatIfScanBudget::reachedLimit() const
{
    return std::ranges::any_of(read_limits, [&](const SizeLimits & limits)
    {
        return (limits.max_rows && rows_read >= limits.max_rows) || (limits.max_bytes && bytes_read >= limits.max_bytes);
    });
}

bool WhatIfScanBudget::pastLimit() const
{
    return std::ranges::any_of(read_limits, [&](const SizeLimits & limits)
    {
        return (limits.max_rows && rows_read > limits.max_rows) || (limits.max_bytes && bytes_read > limits.max_bytes);
    });
}

bool WhatIfScanBudget::checkScan(bool rows_left) const
{
    for (const auto & limits : read_limits)
    {
        const bool past_limit = (limits.max_rows && rows_read > limits.max_rows) || (limits.max_bytes && bytes_read > limits.max_bytes);
        const char * what = limits.leaf ? "rows or bytes to read on leaf node" : "rows or bytes to read";
        if (!limits.check(rows_read, bytes_read, what, ErrorCodes::TOO_MANY_ROWS, ErrorCodes::TOO_MANY_BYTES)
            && (past_limit || rows_left))
            return false;
    }
    return true;
}

void WhatIfScanBudget::admitScan(UInt64 marks, const ReadFromMergeTree & read_step)
{
    marks_read += marks;
    if (!query_id_holder)
        query_id_holder = ReadFromMergeTree::admitToConcurrentQueries(
            *statement_context, read_step.getMergeTreeData(), *read_step.getDataSettings(), marks_read);
}

QueryPipeline WhatIfScanBudget::makeScanPipeline(Pipe pipe, const ReadFromMergeTree & read_step) const
{
    if (auto query_limits = read_step.getQueryInfo().storage_limits)
    {
        auto speed_limits = std::make_shared<StorageLimitsList>(*query_limits);
        for (auto & entry : *speed_limits)
        {
            entry.local_limits.size_limits = {};
            entry.leaf_limits = {};
            entry.local_limits.speed_limits.max_execution_time = {};
        }
        for (const auto & processor : pipe.getProcessors())
            processor->setStorageLimits(speed_limits);
    }

    QueryPipeline pipeline(std::move(pipe));
    pipeline.setProcessListElement(statement_context->getProcessListElement());
    pipeline.setProgressCallback(statement_context->getProgressCallback());
    pipeline.setQuota(statement_context->getQuota(), statement_context->isQuotaAccountedByCaller());
    /// a `KEYED BY normalized_query_hash` quota counts the scans in the bucket of the query, not in the one of hash 0
    pipeline.setNormalizedQueryHash(statement_context->getNormalizedQueryHash());
    return pipeline;
}

double standardErrorOfSample(const std::vector<double> & values, const std::vector<double> & weights)
{
    auto weight = [&](size_t i) { return weights.empty() ? 1.0 : weights[i]; };
    double total_weight = 0;
    double weighted_sum = 0;
    for (size_t i = 0; i < values.size(); ++i)
    {
        total_weight += weight(i);
        weighted_sum += weight(i) * values[i];
    }
    const double mean = weighted_sum / total_weight;
    /// the differences of the weighted distances from the mean, so a heavy value next to a light one keeps all its variance
    double sum_of_squares = 0;
    for (size_t i = 1; i < values.size(); ++i)
    {
        const double difference = weight(i) * values[i] - weight(i - 1) * values[i - 1] - mean * (weight(i) - weight(i - 1));
        sum_of_squares += difference * difference;
    }
    const double count = static_cast<double>(values.size());
    return std::sqrt(sum_of_squares * count / (2.0 * total_weight * total_weight * (count - 1.0)));
}

}
