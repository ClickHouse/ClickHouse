#pragma once

#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

namespace DB
{

struct FingerprintLookupStats
{
    /// Decisions are string literals owned by the probe implementation.
    std::string_view decision;
    UInt64 prepared = 0;
    UInt64 active = 0;

    void add(const FingerprintLookupStats & bucket)
    {
        if (bucket.decision.empty())
            return;

        if (decision.empty())
            decision = bucket.decision;
        else if (decision != bucket.decision)
            decision = "mixed decisions across buckets";

        prepared += bucket.prepared;
        active += bucket.active;
    }

    void appendTo(MetricList & metrics) const
    {
        if (decision.empty())
            return;

        metrics.emplace_back(MetricKey::FingerprintLookup, String(decision));
        if (prepared)
        {
            metrics.emplace_back(MetricKey::FingerprintBuckets, prepared);
            metrics.emplace_back(MetricKey::ActiveFingerprintBuckets, active);
        }
    }
};

}
