#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>

namespace DB
{

/// Functions of a calendar day that are computed from a key of an aggregate projection instead of the source column.
///
/// A projection keyed by the day of a `DateTime` expression `t`, that is by `toStartOfDay(t)`, `toDate(t)`, `toDate32(t)` or a
/// `CAST` of `t` to `Date` or `Date32`, has one group per day. A query can ask for the same day in another form, or for a
/// larger unit: `CAST(t AS Date)`, `toStartOfMonth(t)`, `toYear(t)`. Such a function has one value over a calendar day, so
/// its value on the key is its value on `t`, and the projection can serve the query.
///
/// This holds for every moment starting from the first midnight of the epoch in the time zone. The moments before it, which
/// are the first hours of 1970-01-01 UTC, belong to one more day, whose start cannot be represented, and the functions
/// saturate it in different ways. All these moments give the same values, so the functions are also compared on the zero
/// moment, and a function that disagrees with the key there is not computed from it. For example, in a time zone east of UTC
/// `toStartOfDay` of the zero moment is the start of 1970-01-02, and `toDate` cannot be computed from it.
///
/// The key is computed with the settings of the `INSERT`, and they are not known. So `t` has to be a column, the key has to
/// name the time zone, in an argument or in the type of the column, and the key has to be deterministic.
/// The caller also rejects keys with constants that the analysis folded from expressions.
///
/// A comparison of `t` with a constant is one more function of a day when the constant is a boundary between days:
/// `t >= '2024-03-01 00:00:00'` is `toDate(t) >= '2024-03-01'`. Such comparisons are what a query has in the filter for
/// a range of days, and what the setting `optimize_time_filter_with_preimage` turns `toYear(t) = 2024` into. The key
/// does not decrease when `t` grows, so the comparison is computed from the key if it changes its value exactly where
/// the key changes its value, which is checked on the two moments around the constant.
struct FunctionsOfDayFromKeys
{
    /// Holds the nodes that compute the functions from the keys.
    ActionsDAG dag;
    /// A function of the query -> the node of `dag` that has the same value.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> substitutions;
    /// An input of `dag` -> the key of the projection that it reads.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> inputs;
};

/// `matches` maps the nodes of `query_dag` to the nodes of the projection, and `keys` are the keys of the projection under the
/// names of the columns of its parts. The functions are built in `context`, which is the context of the query.
FunctionsOfDayFromKeys computeFunctionsOfDayFromKeys(
    const ActionsDAG & query_dag,
    const MatchedTrees::Matches & matches,
    const ActionsDAG::NodeRawConstPtrs & keys,
    const ContextPtr & context);

}
