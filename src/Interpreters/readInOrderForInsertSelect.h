#pragma once

#include <Core/Block_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <memory>

namespace DB
{

class QueryPlan;
struct QueryPlanOptimizationSettings;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/// For `INSERT ... SELECT` into a table of the `MergeTree` family: makes the optimized plan of the `SELECT` return its rows
/// as a single stream in the order of the sorting key of the table, if the plan can read its source in this order,
/// so that no sorting is needed (see `tryReadInOrderOfSortDescription`). The blocks that are formed from such a stream
/// are already sorted, and the parts written from them do not overlap by the sorting key, which makes both the insertion
/// and the following merges cheaper.
///
/// `insert_header` has the columns of the table that are inserted, in the order of the columns of the `SELECT`.
///
/// It is not done, and false is returned, if it could change the result or make the insertion worse:
/// - the table or a table behind its materialized views resolves rows by the order of insertion (see
///   `IStorage::isInsertOrderSensitive`), while the order of rows with equal sorting keys changes;
/// - the rows in the order of the sorting key do not come partition by partition, so every block would be split
///   into more parts than without the order;
/// - the sorting key cannot be calculated from the columns of the `SELECT` as they are: it depends on a column that
///   is not inserted (and gets a default value) or is inserted with a conversion of the type.
bool tryReadInOrderForInsertSelect(
    QueryPlan & select_plan,
    const QueryPlanOptimizationSettings & optimization_settings,
    const Block & insert_header,
    const StoragePtr & table,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context);

}
