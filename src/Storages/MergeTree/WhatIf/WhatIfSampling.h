#pragma once

#include <base/types.h>

#include <algorithm>
#include <string_view>
#include <vector>

namespace DB
{

/// the sampling of the `EXPLAIN WHATIF` scans, the same for the granules of a projection and the baseline marks of a skip index

/// fewer sampled units can't give an error estimate
constexpr size_t min_sampled_units = 30;

/// read one unit of every step: the rows over the budget, which `rows_limit` lowers, but at least `min_sampled_units` units
size_t samplingStep(UInt64 rows_to_scan, size_t units, UInt64 budget, UInt64 rows_limit);

/// one unit from every run of `step`, at a position hashed from the part name
/// so data that repeats with the step can't line up with the sample
std::vector<size_t> sampleUnits(size_t units, size_t step, const String & part_name);

/// the rows and bytes that all scans of one `EXPLAIN WHATIF` statement read, against the read limits of the query
struct WhatIfScanBudget
{
    UInt64 rows_read = 0;
    UInt64 bytes_read = 0;
    /// the candidates that scan, only they share the row limit
    size_t candidates = 1;
    /// the rows that the statement read before the estimates, which the candidates do not share
    UInt64 rows_before = 0;
    /// the estimates stop where they would scan, and count in `scans` the ones that get there
    bool count_only = false;
    size_t scans = 0;

    /// the rows that the scan of one candidate may plan, 0 means no limit
    [[nodiscard]] UInt64 rowsShare(UInt64 max_rows_to_read) const
    {
        if (max_rows_to_read == 0)
            return 0;
        return std::max<UInt64>(1, (max_rows_to_read - std::min(rows_before, max_rows_to_read)) / candidates);
    }

    /// why a scan of `rows_planned` rows is over the share; `units` names what a sample keeps
    [[nodiscard]] String overShareReason(UInt64 rows_planned, UInt64 max_rows_to_read, std::string_view units) const;

    /// a scan does not start at a limit, as its first block would go past it
    [[nodiscard]] bool reachedLimit(UInt64 max_rows_to_read, UInt64 max_bytes_to_read) const
    {
        return (max_rows_to_read && rows_read >= max_rows_to_read) || (max_bytes_to_read && bytes_read >= max_bytes_to_read);
    }
};

/// the standard error of the mean of a systematic sample of at least two values, from the differences of successive values
/// with `weights` (one for each value) the mean is weighted, and the differences are of weight x (value - mean)
double standardErrorOfSample(const std::vector<double> & values, const std::vector<double> & weights = {});

}
