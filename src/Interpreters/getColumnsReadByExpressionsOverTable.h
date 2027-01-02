#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <functional>

namespace DB
{

/// Returns the columns of `table_id` that `expressions` read, as names to check `SELECT` on:
///  - `t.col` and `db.t.col` are checked as `col`, and as the subcolumn `col` of a column `t` or `db` when there is one;
///    a subcolumn is reported as its column;
///  - a table on the right side of `IN` or in `dictGet` / `joinGet` is not a column, except that a mutation qualifies the
///    right side of `IN` with the database, and `db.x` is the column `x` of a table named `db`, or the subcolumn `x` of a
///    column `db`, when there is no such table;
///  - an alias of the expression with the name of a column counts as that column (`prefer_column_name_to_alias`);
///  - the names in `columns_to_skip`, and their subcolumns, are left out.
///
/// Note: `metadata` is null when this host does not have the table, or must not rely on its copy of it (`ON CLUSTER`:
/// the other hosts may have other columns). Then every name is checked as written and by the prefixes that a grant
/// or a revoke names, which refuses more than the table would, e.g. a `Nested` column granted per column.
Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip = {});

/// Whether `expressions` use a named lambda, or a name that can be a SQL function (existing ones must be inlined already).
/// The text does not show which columns these read, so `SELECT` on the whole table is needed.
bool mayReadAnyColumn(const ASTs & expressions, const ContextPtr & context, bool in_subqueries = false);

/// Whether stored `expressions` may also read columns that are added later. Any name in them that `is_column` does not know (a virtual
/// column, a flattened `Nested`, `dummy.x`) means a column of that name once there is one, and with `prefer_column_name_to_alias` so
/// does an alias. `*`, `COLUMNS(...)` and a name after `IN` can read it too.
bool mayReadColumnsAddedLater(const ASTs & expressions, const StorageID & table_id, const std::function<bool(const String &)> & is_column);

/// Whether `expressions` have a subquery or a table after `IN`. These can read any column, also through a view or `merge()`.
bool readThroughSubquery(const ASTs & expressions);

}
