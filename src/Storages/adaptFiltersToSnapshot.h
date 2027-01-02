#pragma once

#include <Interpreters/Context_fwd.h>

#include <memory>

namespace DB
{

struct SelectQueryInfo;
struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/// For a table that forwards its read to another table (`Buffer`, `Merge`, a materialized view). The row policy and the
/// `PREWHERE` of `query_info` are built for the types this table declares, but run on the types of `snapshot`, so their
/// inputs are cast where the two differ. The other columns they return keep the types of `snapshot`.
void adaptFiltersToSnapshot(SelectQueryInfo & query_info, const StorageSnapshotPtr & snapshot, const ContextPtr & context);

}
