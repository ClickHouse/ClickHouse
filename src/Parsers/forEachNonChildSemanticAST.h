#pragma once

#include <Parsers/IAST_fwd.h>
#include <functional>

namespace DB
{

class IAST;

/// Visits each AST subtree that `node` keeps OUTSIDE `IAST::children` but that still carries query
/// semantics (and that the node class's `updateTreeHashImpl` folds into the tree hash) — e.g.
/// the role and user name lists of the access-entity queries, the `CREATE USER` / `ALTER USER`
/// target names, the `WITH t (a, b) AS (...)` column aliases, and the AST-valued values of
/// `ASTSetQuery` and of `CREATE` / `ALTER NAMED COLLECTION`. Generic walks over `children` — the
/// rewrite-rule matcher and its size/depth limits and placeholder screening, and the
/// query-parameter discovery and substitution — miss these members, so they must be told about
/// them explicitly, and all of them must stay behind the SAME list: a carrier the substitution
/// walk missed would let a placeholder reach the rule matcher unsubstituted and silently bypass
/// a `REJECT` rule pinning the literal value.
/// Some listed members (the `SHOW ... WHERE` / `LIMIT` expressions, the `BACKUP` settings and
/// partitions, the row and masking policy expressions, the `APPLY` parameters and lambda) are
/// children now: a member that is among `children` is skipped, as the generic walks reach it.
/// Only non-null members are visited; the callback is not recursed automatically (the caller
/// decides how to descend). Keep this in sync with the `updateTreeHashImpl` overrides of the
/// listed classes.
void forEachNonChildSemanticAST(const IAST & node, const std::function<void(const ASTPtr &)> & visit);

/// The mutable overload, for walks that replace nodes (query-parameter substitution). It does NOT
/// visit the AST-valued values of `ASTSetQuery` and of `CREATE` / `ALTER NAMED COLLECTION`: they are `ASTPtr`s inside immutable shared
/// `Field` payloads (`FieldFromASTImpl`), so replacement must go through rebuilding the `Field`
/// (`ReplaceQueryParameterVisitor::visitSettingsChanges`), not through mutating the AST in place.
void forEachMutableNonChildSemanticAST(IAST & node, const std::function<void(ASTPtr &)> & visit);

}
