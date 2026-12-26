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
///  - the names in `columns_to_skip`, and their subcolumns, are left out;
///  - `one.col` is also checked as `col` when `one` is in `other_table_names`, the names of the table besides its own.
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

/// Whether a stored definition with `expressions` also reads the columns that are added to the table later: through `*` or `COLUMNS(...)`
/// (`count(*)` reads none), through the name of a flattened `Nested`, or through an alias if the analysis has `prefer_column_name_to_alias`.
/// `nested_added_by_statement` are the names of the `Nested` that the statement adds columns to: `metadata` does not have these columns yet.
bool mayReadColumnsAddedLater(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const NameSet & nested_added_by_statement,
    const Strings & other_table_names,
    bool prefer_column_name_to_alias);

/// Whether `expressions` have a subquery, or a table on the right side of `IN`. It can read any column of the table that the
/// expressions are over, and the text does not always show it: the table can be behind a view or `merge()`.
bool readThroughSubquery(const ASTs & expressions);

}
