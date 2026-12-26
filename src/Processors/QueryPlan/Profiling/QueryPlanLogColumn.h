#pragma once

#include <Core/Field.h>
#include <DataTypes/IDataType.h>

#include <optional>

namespace DB
{

struct CapturedPlan;

/** The `query_plan` column of `system.query_log`: the plan of a query with its per-step statistics,
  * as a typed `Tuple`, so that a query over the log can filter on and aggregate any statistic.
  *
  * The layout is given by `getType` and, for the statistics, by `PlanStatisticsLayout.h`: a step is a
  * row of `Nodes`, `Joins` or `Aggregations`, which refer to each other by `NodeId`. A value a step can
  * lack, because it does not apply to the step or was not collected, is `NULL`. A value a reader can
  * compute from others is not stored.
  *
  * The column of a `query_log` table is rotated into a new table on any change of its type, so a
  * change to the layout only adds fields, and never renames or removes one.
  */
class QueryPlanLogColumn
{
public:
    /// `Version` of a row that holds a plan. A row without one, such as a `QueryStart` row, has the
    /// default of 0.
    static constexpr UInt32 VERSION = 1;

    static DataTypePtr getType();

    /// The value of the column for a captured plan.
    static Field fromCapturedPlan(const CapturedPlan & captured);
};

}
