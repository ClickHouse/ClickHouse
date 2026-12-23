#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/PlanDocument.h>

namespace DB
{

struct PlanDocumentRuntimeFilterPlaces
{
    /// For each runtime filter, by its id: the input of its join, 0 or 1, whose rows make the filter.
    MapWithMemoryTracking<String, size_t> build_input_of_filter;
    /// The nodes that get rows from a node that applies a filter, up to the join that makes the filter, with that join.
    SetWithMemoryTracking<size_t> nodes_above_apply_places;
    /// For a join between a node that applies a filter and the join that makes it: the pairs of columns of an
    /// equality of its `on` expression through which the key values of the filter pass from one column to the other.
    MapWithMemoryTracking<size_t, SetWithMemoryTracking<std::pair<String, String>>> equal_key_columns_of_join;
    /// The ids of the filters with `excludes`: they drop the rows that have a match in the join.
    SetWithMemoryTracking<String> filters_that_exclude;
};

/// A runtime filter drops rows of a node before they come to the join that makes the filter. A filter is ready at some
/// time while the plan runs, or never, so the result must be the same with it and without it: a dropped row must be
/// one that gives no row of the result. Checks this for each node that applies a filter:
///
///  - The rows of the node go to one input of the join that makes the filter, through nodes that each have one
///    consumer. The filter is made from the rows of the other input.
///  - Each node on the way passes the key column on, and with rows of its input dropped it returns the same rows
///    without the ones that it made from the dropped rows. A `limit`, a `sort` with a limit, an `aggregate` without
///    the key column among its keys and the side of an outer join that gets default values are not such nodes.
///    An inner join also passes the key values on in a column that its `on` expression compares with the key column
///    by an equality.
///  - The `on` expression of the join has an equality of the key column, as it comes to the join, and the key of the
///    filter, and the join returns nothing for a row of that input without a match.
///  - A filter with `excludes` drops the rows with a match. Its join is an anti join, the filter is applied below the
///    input whose rows the join returns, and that equality is the whole `on` expression.
///
/// Throws when a filter of the document is not in such a place.
PlanDocumentRuntimeFilterPlaces checkPlanDocumentRuntimeFilters(const PlanDocument & document, const ContextPtr & context);

}
