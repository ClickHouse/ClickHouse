#pragma once
#include <Interpreters/PreparedSets.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class FutureSet;
class QueryFoldedConstantsCache;
using FutureSetPtr = std::shared_ptr<FutureSet>;

struct SerializedSetsRegistry
{
    struct Hashing
    {
        UInt64 operator()(const FutureSet::Hash & key) const { return key.low64 ^ key.high64; }
    };

    std::unordered_map<FutureSet::Hash, FutureSetPtr, Hashing> sets;

    /// Set when this serialization is used to compute a plan-step cache key (not for transmission).
    /// MUST be kept in sync with `for_cache_key` on `IQueryPlanStep::Serialization`: this one drives
    /// `ActionsDAG::serialize` (skips large constant values), that one drives the step's own
    /// `serialize`. Set both or neither.
    bool for_cache_key = false;
    /// With `for_cache_key`: identify a constant the query folded from a non-deterministic expression by that
    /// expression (see the `folded_constants` of `ActionsDAG::updateHash`).
    const QueryFoldedConstantsCache * folded_constants = nullptr;
    /// With `for_cache_key`: the key matches the two plans of automatic parallel replicas, see `for_autopr_plan_matching`
    /// of `ActionsDAG::updateHash`.
    bool for_autopr_plan_matching = false;
};

struct DeserializedSetsRegistry
{
    struct Hashing
    {
        UInt64 operator()(const FutureSet::Hash & key) const { return key.low64 ^ key.high64; }
    };

    /// Owning: a pass may remove the node that holds a column before QueryPlan::makeSets fills it.
    UnorderedMapWithMemoryTracking<FutureSet::Hash, ListWithMemoryTracking<ColumnPtr>, Hashing> sets;
};

}
