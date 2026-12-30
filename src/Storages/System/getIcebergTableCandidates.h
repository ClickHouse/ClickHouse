#pragma once

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class Block;

/// Returns visible `(database, table)` pairs for the Iceberg system tables.
/// The caller checks the engine after filtering, when it opens each table.
Block getIcebergTableCandidates(const ActionsDAG::Node * predicate, const ContextPtr & context);

}
