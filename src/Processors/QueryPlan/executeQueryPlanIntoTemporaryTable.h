#pragma once

#include <memory>

namespace DB
{

class Context;
using ContextMutablePtr = std::shared_ptr<Context>;

class QueryPlan;
struct QueryPlanOptimizationSettings;
struct TemporaryTableHolder;
class NamesAndTypesList;

/// Runs `query_plan` and writes its result into a new temporary table with `columns`, within `max_rows_to_transfer` and
/// `max_bytes_to_transfer`. The table is sent to remote servers as the data of a `GLOBAL IN` or `GLOBAL JOIN`.
TemporaryTableHolder executeQueryPlanIntoTemporaryTable(
    QueryPlan & query_plan,
    const QueryPlanOptimizationSettings & optimization_settings,
    const NamesAndTypesList & columns,
    const ContextMutablePtr & mutable_context);

}
