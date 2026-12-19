#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Interpreters/Context_fwd.h>
#include <base/types.h>

namespace DB
{

/// Refuses a new projection query that reads a table without `SELECT`, or rows that a row policy hides from the user:
/// a projection is computed from all rows of the tables it reads.
void checkTablesReadByProjectionQuery(const QueryTreeNodePtr & node, const ContextPtr & context, const String & projection_name);

}
