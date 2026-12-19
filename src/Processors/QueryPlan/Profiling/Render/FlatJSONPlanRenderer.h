#pragma once

#include <DataTypes/IDataType.h>
#include <Processors/QueryPlan/Profiling/Render/IPlanRenderer.h>
#include <base/types.h>

namespace DB
{

/** Writes the captured plan as the JSON document stored in `system.query_log.query_plan`, an
  * untyped `JSON` column, so that a query over the log can filter on and aggregate any statistic.
  *
  * The layout of the document is given by `getLayout` and, for the statistics, by
  * `PlanStatisticsLayout.h`: a step is an element of `Nodes`, `Joins` or `Aggregations`, and its
  * indexes, projections and runtime filters are elements of arrays of their own, keyed by its
  * `NodeId`. A value a step does not have, because it does not apply to the step or was not
  * collected, is left out, as is an empty array, so that every path of the document holds values of
  * one type. A value a reader can compute from others is not stored. Values are written raw --
  * nanoseconds, rows and bytes as numbers, never as `4.04 ms` or `142.86 thousand`.
  */
class FlatJSONPlanRenderer : public IPlanRenderer
{
public:
    /// Written into every plan as `Version`, so a reader can tell what it is looking at rather than
    /// guessing from which keys happen to be present. `system.query_log` holds whatever version was
    /// current when each row was written.
    ///
    /// Bump only when a reader written against the previous version would misread this one: a key
    /// renamed, removed, or given a different meaning. Adding a key is not such a change.
    static constexpr UInt64 VERSION = 1;

    void render(const CapturedPlan & captured, WriteBuffer & out) override;

    /// The layout of the document as a named `Tuple`, a field of which is `Nullable` when the
    /// document can lack it. A plan is checked against it as it is written, and a reader can parse a
    /// document into it.
    static DataTypePtr getLayout();
};

}
