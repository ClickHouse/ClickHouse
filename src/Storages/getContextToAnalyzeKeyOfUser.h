#pragma once

#include <Interpreters/Context_fwd.h>


namespace DB
{

/// The context to analyze a key of a stored table (`PARTITION BY`, a sharding key) for a user.
///
/// The analysis runs the scalar subqueries of the key, replacing them with their results in the definition, and builds
/// its functions, some of which check the grants when they are built (`joinGet`, `dictGet`). So it is done with
/// the access rights of the user, and not with the global context the storage holds, which is allowed everything.
///
/// The expression that a `Distributed` table keeps is built with the global context, because it lives as long as the table.
/// The names in the key must mean the same objects in both: a table or a dictionary named without a database is
/// looked up in the default database of the server, and the temporary tables of the session are not seen. So this is
/// a copy of the global context with the identity of the user, and not the context of the query: with the latter,
/// the grant would be checked on one object while the table uses another one with the same name.
ContextPtr getContextToAnalyzeKeyOfUser(const ContextPtr & global_context, const ContextPtr & query_context);

}
