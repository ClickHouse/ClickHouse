#include <Storages/MergeTree/WhatIf/WhatIfSampling.h>

#include <Common/HashTable/Hash.h>
#include <Common/SipHash.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>

namespace DB
{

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

String WhatIfScanBudget::overShareReason(UInt64 rows_planned, UInt64 max_rows_to_read, std::string_view units) const
{
    if (candidates == 1 && rows_before == 0)
        return fmt::format(
            "The estimate would read {} rows, over max_rows_to_read = {} (a sample keeps at least ~{} {} and one per part)",
            rows_planned,
            max_rows_to_read,
            min_sampled_units,
            units);
    String limit = fmt::format("max_rows_to_read = {}", max_rows_to_read);
    if (rows_before != 0)
        limit += fmt::format(" less the {} rows that the statement read before the estimates", rows_before);
    if (candidates > 1)
        limit += fmt::format(" is shared by {} candidates", candidates);
    return fmt::format(
        "The estimate would read {} rows, over its share of {} rows: {} (a sample keeps at least ~{} {} and one per part)",
        rows_planned,
        rowsShare(max_rows_to_read),
        limit,
        min_sampled_units,
        units);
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
