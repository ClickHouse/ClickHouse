#pragma once

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/BigQuery/BigQuerySchema.h>

namespace DB
{

/// Translates the filter of a query into the row restriction of a read session of the BigQuery Storage Read API,
/// which is a condition in the BigQuery SQL dialect that the server applies before it returns the rows (and uses
/// to skip partitions and clustered blocks).
///
/// The filter stays in the query, so the restriction does not have to be the whole filter: it only must not
/// reject a row that the filter accepts. The parts of the filter that BigQuery would not evaluate exactly as
/// ClickHouse does are left out, which only lets more rows through.
///
/// Returns an empty string if nothing of the filter can be pushed down.
String buildBigQueryRowRestriction(const ActionsDAG & filter_actions_dag, const BigQueryFields & fields, const ContextPtr & context);

}
