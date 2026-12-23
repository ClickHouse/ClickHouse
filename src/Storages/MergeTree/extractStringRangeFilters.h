#pragma once

#include <Common/StringRangeFilter.h>
#include <Common/StringSizePredicate.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>

namespace DB
{

class ActionsDAG;
class ITopKThresholdTracker;
using TopKThresholdTrackerPtr = std::shared_ptr<ITopKThresholdTracker>;

/// Identifies size inputs used exclusively by a single comparison with an unsigned literal.
/// An output of the original size, even under an alias, rules out substituting representatives.
StringSizePredicates extractStringSizePredicates(const ActionsDAG & actions);

/// Extracts ranges that cannot pass the predicate, whatever the other columns contain.
/// For `PREWHERE s >= 'b' AND s < 'c' AND x = 1`, the reader can skip `['ca', 'cz']` but must
/// read `['a', 'bb']` because the second range may include a matching row.
StringRangeFilters extractStringRangeFilters(const ActionsDAG & filter_dag, const String & filter_column_name, const ContextPtr & context);

/// The caller guarantees a `String` sort key with bytewise ordering.
StringRangeFilterPtr makeTopKStringRangeFilter(TopKThresholdTrackerPtr tracker);

/// Uses the exact build-side keys of joins that discard unmatched rows. Until all runtime filters
/// are ready, every range can still match. A filter that keeps only a Bloom filter cannot supply
/// exact keys and does not participate.
StringRangeFilterPtr makeJoinRuntimeStringRangeFilter(
    RuntimeFilterIndexAnalysisDescriptors descriptors, RuntimeFilterLookupPtr lookup, const ContextPtr & context);

}
