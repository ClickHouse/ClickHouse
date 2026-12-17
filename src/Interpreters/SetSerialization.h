#pragma once
#include <Columns/ColumnSet.h>
#include <Interpreters/PreparedSets.h>
#include <Core/ProtocolDefines.h>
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
    /// Standalone DAG serialization uses this binary's format; a transmitted
    /// query plan overrides it with the negotiated peer version.
    UInt64 query_plan_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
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

    /// The registry co-owns the columns: the `ActionsDAG` node of a column can be removed before the set is made.
    UnorderedMapWithMemoryTracking<FutureSet::Hash, ListWithMemoryTracking<ColumnSet::MutablePtr>, Hashing> sets;
};

}
