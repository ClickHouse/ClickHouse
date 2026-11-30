#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

namespace DB
{

std::string_view toString(MetricGroupKey key)
{
    switch (key)
    {
        case MetricGroupKey::IO: return "I/O";
        case MetricGroupKey::Time: return "Time";
        case MetricGroupKey::Concurrency: return "Concurrency";
        case MetricGroupKey::Left: return "Left";
        case MetricGroupKey::Right: return "Right";
        case MetricGroupKey::HashTable: return "Hash table";
        case MetricGroupKey::Memory: return "Memory";
        case MetricGroupKey::Buffer: return "Buffer";
        case MetricGroupKey::Spill: return "Spill";
        case MetricGroupKey::Build: return "Build";
        case MetricGroupKey::Probe: return "Probe";
        case MetricGroupKey::Cost: return "Cost";
        case MetricGroupKey::Selectivity: return "Selectivity";
        case MetricGroupKey::Output: return "Output rows";
        case MetricGroupKey::InputLeft: return "Input (left)";
        case MetricGroupKey::InputRight: return "Input (right)";
        case MetricGroupKey::RuntimeFilter: return "Runtime filter";
    }
}

std::string_view toString(MetricKey key)
{
    switch (key)
    {
        case MetricKey::Unnamed: return "";

        case MetricKey::InputRows: return "input rows";
        case MetricKey::OutputRows: return "output rows";
        case MetricKey::InputBytes: return "input bytes";
        case MetricKey::OutputBytes: return "output bytes";

        case MetricKey::Time: return "time";
        case MetricKey::TimeShare: return "time share";

        case MetricKey::Concurrency: return "concurrency";

        case MetricKey::Rows: return "rows";
        case MetricKey::RowsEstimated: return "rows estimated";
        case MetricKey::Matched: return "matched";
        case MetricKey::MatchRate: return "match rate";
        case MetricKey::Fanout: return "fanout";

        case MetricKey::Estimated: return "estimated";
        case MetricKey::Actual: return "actual";
        case MetricKey::EstimatedNDV: return "estimated (NDV)";
        case MetricKey::ActualCartesian: return "actual (cartesian)";
        case MetricKey::QError: return "q-error";

        case MetricKey::UniqueKeys: return "unique keys";
        case MetricKey::FingerprintLookup: return "fingerprints";
        case MetricKey::FingerprintBuckets: return "indexed buckets";
        case MetricKey::ActiveFingerprintBuckets: return "active indexed buckets";
        case MetricKey::Memory: return "memory";
        case MetricKey::Bytes: return "bytes";
        case MetricKey::Buckets: return "buckets";
        case MetricKey::Rehashes: return "rehashes";

        case MetricKey::LeftSpilled: return "left spilled";
        case MetricKey::RightSpilled: return "right spilled";
        case MetricKey::Spilled: return "spilled";
        case MetricKey::Compressed: return "compressed";

        case MetricKey::Size: return "size";
        case MetricKey::Blocks: return "blocks";
        case MetricKey::Storage: return "storage";

        case MetricKey::SortTime: return "sort time";
        case MetricKey::SortTimeShare: return "sort share";

        case MetricKey::Min: return "min";
        case MetricKey::Median: return "median";
        case MetricKey::Max: return "max";
        case MetricKey::Sum: return "sum";

        case MetricKey::FilterType: return "type";
        case MetricKey::ReplacedFilterType: return "replaced";
        case MetricKey::Reason: return "reason";
        case MetricKey::SetBits: return "set bits";
        case MetricKey::RowsChecked: return "checked";
        case MetricKey::RowsPassed: return "passed";
        case MetricKey::PassRate: return "pass rate";
        case MetricKey::RowsSkipped: return "skipped";
        case MetricKey::RowsBeforeReady: return "before ready";
    }
}

std::string_view missingValueText(MetricKey key)
{
    switch (key)
    {
        case MetricKey::RowsEstimated:
        case MetricKey::Estimated:
        case MetricKey::EstimatedNDV:
            return "no stats";
        default:
            return "not collected";
    }
}

MetricFormat formatOf(MetricKey key)
{
    switch (key)
    {
        case MetricKey::Unnamed:
        case MetricKey::Compressed:
        case MetricKey::Storage:
        case MetricKey::FilterType:
        case MetricKey::FingerprintLookup:
        case MetricKey::ReplacedFilterType:
        case MetricKey::Reason:
            return MetricFormat::Raw;

        case MetricKey::EstimatedNDV:
        case MetricKey::ActualCartesian:
            return MetricFormat::Selectivity;

        case MetricKey::InputRows:
        case MetricKey::OutputRows:
        case MetricKey::Rows:
        case MetricKey::RowsEstimated:
        case MetricKey::Matched:
        case MetricKey::UniqueKeys:
        case MetricKey::Buckets:
        case MetricKey::FingerprintBuckets:
        case MetricKey::ActiveFingerprintBuckets:
        case MetricKey::Rehashes:
        case MetricKey::Blocks:
        case MetricKey::Estimated:
        case MetricKey::Actual:
        case MetricKey::RowsChecked:
        case MetricKey::RowsPassed:
        case MetricKey::RowsSkipped:
        case MetricKey::RowsBeforeReady:
            return MetricFormat::Quantity;

        case MetricKey::InputBytes:
        case MetricKey::OutputBytes:
        case MetricKey::Memory:
        case MetricKey::Bytes:
        case MetricKey::LeftSpilled:
        case MetricKey::RightSpilled:
        case MetricKey::Spilled:
        case MetricKey::Size:
            return MetricFormat::Bytes;

        case MetricKey::Time:
        case MetricKey::SortTime:
        case MetricKey::Min:
        case MetricKey::Median:
        case MetricKey::Max:
        case MetricKey::Sum:
            return MetricFormat::Time;

        case MetricKey::MatchRate:
        case MetricKey::TimeShare:
        case MetricKey::SortTimeShare:
        case MetricKey::SetBits:
        case MetricKey::PassRate:
            return MetricFormat::Percent;

        case MetricKey::Fanout:
        case MetricKey::QError:
            return MetricFormat::Ratio;

        case MetricKey::Concurrency:
            return MetricFormat::Fraction;
    }
}

}
