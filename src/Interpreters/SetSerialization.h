#pragma once
#include <Interpreters/PreparedSets.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class FutureSet;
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
    /// With `for_cache_key`: identify a constant whose value is left out by the column holding it (see
    /// `large_constants_by_identity` of `ActionsDAG::updateHash`).
    bool large_constants_by_identity = false;
};

class ColumnSet;

struct DeserializedSetsRegistry
{
    struct Hashing
    {
        UInt64 operator()(const FutureSet::Hash & key) const { return key.low64 ^ key.high64; }
    };

    UnorderedMapWithMemoryTracking<FutureSet::Hash, ListWithMemoryTracking<ColumnSet *>, Hashing> sets;
};

}
