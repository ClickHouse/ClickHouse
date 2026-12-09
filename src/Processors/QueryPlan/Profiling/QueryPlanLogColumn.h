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
  * The layout is given by `getType` and, for the statistics, by `PlanStatisticsLayout.h`. A value
  * that does not apply to a step is the default of its field (zero, an empty string, `false`), except
  * for the estimates of the join-order optimizer, which are `NULL` when there is no estimate.
  *
  * The column of a `query_log` table is rotated into a new table on any change of its type, so a
  * change to the layout only adds fields, and never renames or removes one.
  */
class QueryPlanLogColumn
{
public:
    /// `Version` of a row that holds a plan, or an error in place of one. A row without either, such
    /// as a `QueryStart` row, has the default of 0.
    static constexpr UInt32 VERSION = 1;

    static DataTypePtr getType();

    /// The value of the column for a captured plan. Empty when the text of the plan -- its strings,
    /// such as the details of its steps -- is longer than `max_text_size` bytes. `0` means no limit.
    static std::optional<Field> fromCapturedPlan(const CapturedPlan & captured, size_t max_text_size);

    /// The value of the column for a plan that could not be logged: only `Version` and `Error` are set.
    static Field fromError(const String & message);
};

}
