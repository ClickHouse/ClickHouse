#pragma once

#include <Interpreters/Context_fwd.h>
#include <QueryPipeline/SizeLimits.h>
#include <base/types.h>

#include <algorithm>
#include <memory>
#include <string_view>
#include <vector>

namespace DB
{

class Pipe;
class QueryPipeline;
class ReadFromMergeTree;
struct QueryIdHolder;

/// the sampling of the `EXPLAIN WHATIF` scans, the same for the granules of a projection and the baseline marks of a skip index

/// fewer sampled units can't give an error estimate
constexpr size_t min_sampled_units = 30;

/// read one unit of every step: the rows over the budget, which `rows_limit` lowers, but at least `min_sampled_units` units
size_t samplingStep(UInt64 rows_to_scan, size_t units, UInt64 budget, UInt64 rows_limit);

/// one unit from every run of `step`, at a position hashed from the part name
/// so data that repeats with the step can't line up with the sample
std::vector<size_t> sampleUnits(size_t units, size_t step, const String & part_name);

/// what the scans of one `EXPLAIN WHATIF` statement read, against the read limits of the query, and their accounting:
/// the estimates of indexes and of projections take their limits, shares, admission and quota from here
struct WhatIfScanBudget
{
    struct ReadLimits : SizeLimits
    {
        /// `max_rows_to_read_leaf` and `max_bytes_to_read_leaf`, which only a read below a distributed query has
        bool leaf = false;
    };

    UInt64 rows_read = 0;
    UInt64 bytes_read = 0;
    /// the marks of the scans, which admit the statement to `max_concurrent_queries` of the table
    UInt64 marks_read = 0;
    /// the candidates that scan, only they share the row limit
    size_t candidates = 1;
    /// the rows that the statement read before the estimates, which the candidates do not share
    UInt64 rows_before = 0;
    /// the estimates stop where they would scan, and count in `scans` the ones that get there
    bool count_only = false;
    size_t scans = 0;
    /// the read limits of every scope around the read, which a real read checks against the reads of the whole query
    std::vector<ReadLimits> read_limits;
    /// the quota, progress and process list element of the scans are the statement's, as for the reads of a query
    ContextPtr statement_context;
    /// keeps the statement admitted to `max_concurrent_queries` of the table until it ends
    std::shared_ptr<QueryIdHolder> query_id_holder;

    /// the limits of the read in `read_step`, and the context that accounts the scans
    WhatIfScanBudget(const ReadFromMergeTree & read_step, ContextPtr statement_context_);

    /// the tightest row limit of the scopes, `max_rows` = 0 means no limit
    [[nodiscard]] ReadLimits tightestRowLimit() const;

    /// the rows that the scan of one candidate may plan, 0 means no limit
    [[nodiscard]] UInt64 rowsShare() const;

    /// why a scan of `rows_planned` rows is over the share; `units` names what a sample keeps
    [[nodiscard]] String overShareReason(UInt64 rows_planned, std::string_view units) const;

    /// a scan does not start at a limit, as its first block would go past it
    [[nodiscard]] bool reachedLimit() const;

    /// the rows or bytes read are over a limit of a scope
    [[nodiscard]] bool pastLimit() const;

    /// after a block of a scan with `rows_left`: false if a limit stops the scan before it is complete, so a partial scan
    /// is not passed off as done. A scan that ends exactly at a limit is complete. Past it throw mode raises
    [[nodiscard]] bool checkScan(bool rows_left) const;

    /// before a scan of `marks` marks: once the marks of the statement reach `min_marks_to_honor_max_concurrent_queries`,
    /// it takes its slot of `max_concurrent_queries` of the table, as a read does, one time
    void admitScan(UInt64 marks, const ReadFromMergeTree & read_step);

    /// the pipeline of a scan, with the speed limits of the scopes of the read; the budget checks the sizes
    [[nodiscard]] QueryPipeline makeScanPipeline(Pipe pipe, const ReadFromMergeTree & read_step) const;
};

/// the standard error of the mean of a systematic sample of at least two values, from the differences of successive values
/// with `weights` (one for each value) the mean is weighted, and the differences are of weight x (value - mean)
double standardErrorOfSample(const std::vector<double> & values, const std::vector<double> & weights = {});

}
