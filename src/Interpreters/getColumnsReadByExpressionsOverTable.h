#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

/// Returns the columns of `table_id` that `expressions` read, as names to check `SELECT` on:
///  - `t.col` and `db.t.col` are checked as `col`, and as the subcolumn `col` of a column `t` or `db` when there is one;
///    a subcolumn is reported as its column. On a table named like its database, `x.x.col` counts as `x.col` and as `col`.
///    The names of the placeholder tables of stored expressions count like the name of the table: `dummy.col` is also `col`;
///  - a table on the right side of `IN` or in `dictGet` / `joinGet` is not a column, except that a mutation qualifies the
///    right side of `IN` with the database, and `db.x` is the column `x` of a table named `db`, also when `db` is the name
///    of a placeholder table, or the subcolumn `x` of a column `db`, when there is no such table. With `metadata`,
///    `x IN name` also counts as the column `name`: the name of a temporary table is not qualified;
///  - an alias of the expression with the name of a column counts as that column (`prefer_column_name_to_alias`);
///  - a name counts as every column above and below it, `n` and `n.a` for each other, whatever it means in `metadata`: the
///    columns may change before the expression is analyzed. A subcolumn counts as its column, or as itself when a grant names it;
///  - the names in `columns_to_skip`, and their subcolumns, are left out.
///
/// Note: `metadata` is null when this host does not have the table, or must not rely on its copy of it (`ON CLUSTER`:
/// the other hosts may have other columns). Then every name is checked as written and by the prefixes that a grant
/// or a revoke names, which refuses more than the table would, e.g. a `Nested` column granted per column. That a name is
/// the name of a `Nested` cannot be known then: the hosts check it, when they run the statement as the user.
Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip = {});

/// Whether the names in `expressions` do not tell which columns are read, so that `SELECT` on the whole table is needed:
///  - a lambda with a name, as in `arrayMap((x -> x) AS f, a)`: `f` replaces a function of that name, also in the other
///    expressions that are analyzed together with these, and a parameter of a lambda that is called with another lambda reads
///    the column of its name;
///  - a SQL function by name, as in `arrayMap(f, a)`, `f | g` and `APPLY(f)`: the analyzer inlines its body;
///  - a call of a function that is not built in and not configured on the server: a SQL function with this name can be created
///    or replaced before the expression is analyzed. `expressions` must have the SQL functions that exist now already inlined.
/// Subqueries do not count, their names are their own.
bool mayReadAnyColumn(const ASTs & expressions, const ContextPtr & context);

}
