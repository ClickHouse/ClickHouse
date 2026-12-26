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
///    a subcolumn is reported as its column;
///  - a table on the right side of `IN` or in `dictGet` / `joinGet` is not a column, except that a mutation qualifies the
///    right side of `IN` with the database, and `db.x` is the column `x` of a table named `db`, or the subcolumn `x` of a
///    column `db`, when there is no such table;
///  - an alias of the expression with the name of a column counts as that column (`prefer_column_name_to_alias`);
///  - `one.col` is also checked as `col` when `one` is in `other_table_names`, the names of the table besides its own;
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
    const NameSet & columns_to_skip = {},
    const Strings & other_table_names = {});

/// Whether `expressions` use a named lambda, or a name that can be a SQL function (existing ones must be inlined already).
/// The text does not show which columns these read, so `SELECT` on the whole table is needed.
bool mayReadAnyColumn(const ASTs & expressions, const ContextPtr & context);

/// Whether stored `expressions` may also read columns that are added later: through `*`, `COLUMNS(...)`, an alias with
/// `prefer_column_name_to_alias`, a name after `IN`, a name with the internal name of the table in front (`dummy.x`), or a name
/// that is no column in `metadata` or `columns_added_by_statement`, such as the name of a flattened `Nested`.
/// `nested_added_by_statement`: the `Nested` whose new columns are not in `metadata` yet.
/// Note: without `metadata`, a name that is no column is not found.
bool mayReadColumnsAddedLater(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const NameSet & columns_added_by_statement,
    const NameSet & nested_added_by_statement,
    const Strings & other_table_names,
    bool prefer_column_name_to_alias);

/// Whether `expressions` have a subquery or a table after `IN`. These can read any column, also through a view or `merge()`.
bool readThroughSubquery(const ASTs & expressions);

}
