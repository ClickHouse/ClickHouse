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
  * row of `Nodes`, `Joins` or `Aggregations`, and its indexes, projections and runtime filters are rows
  * of arrays of their own, keyed by its `NodeId`. A value that does not apply to a step is the default
  * of its field (zero, an empty string, `false`), except for the estimates of the join-order optimizer,
  * which are `NaN` when there is no estimate. A value a reader can compute from others is not stored.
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

    /// The value of the column for a captured plan. Empty when the text of the plan -- its strings,
    /// such as the input columns of its joins -- is longer than `max_text_size` bytes. `0` means no limit.
    static std::optional<Field> fromCapturedPlan(const CapturedPlan & captured, size_t max_text_size);
};

}
