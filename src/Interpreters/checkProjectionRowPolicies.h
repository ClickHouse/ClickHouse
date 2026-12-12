#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Interpreters/Context_fwd.h>
#include <base/types.h>

namespace DB
{

class ASTAlterQuery;
class ASTCreateQuery;

/// Refuses a new projection query that reads a table without `SELECT`, or rows that a row policy hides from the user:
/// a projection is computed from all rows of the tables it reads.
void checkTablesReadByProjectionQuery(const QueryTreeNodePtr & node, const ContextPtr & context, const String & projection_name);

/// For `ALTER ... ON CLUSTER` whose hosts run without the user: refuses, for a user with a filtering row policy, an added
/// projection and an `ALIAS` change that can make a projection read a table, which the hosts would analyze unchecked.
void rejectProjectionChangesWithoutInitiatorUser(const ASTAlterQuery & alter, const String & default_database, const ContextPtr & context);

/// The same for `CREATE ... ON CLUSTER` and `RESTORE ... ON CLUSTER`: refuses projections and `ALIAS` columns that can read a table.
void rejectTableReadingProjectionsWithoutInitiatorUser(const ASTCreateQuery & create, const ContextPtr & context);

}
