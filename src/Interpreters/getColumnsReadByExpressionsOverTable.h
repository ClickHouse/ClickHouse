#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

/// Returns the columns of `table_id` that `expressions` read, as names to check `SELECT` on:
///  - `t.col` and `db.t.col` are reduced to `col`, and a subcolumn is reported as its column;
///  - a table on the right side of `IN` or in `dictGet` / `joinGet` is not a column;
///  - an alias of the expression with the name of a column counts as that column (`prefer_column_name_to_alias`);
///  - the names in `columns_to_skip`, and their subcolumns, are left out.
///
/// Note: `metadata` is null when this host does not have the table, or must not rely on its copy of it: the other
/// hosts of `ON CLUSTER` may have other columns. Then every name is checked as written, and a dotted one by its
/// first part and by each longer prefix that a grant or a revoke names itself.
/// A `Nested` column granted per column, `SELECT(n.x)`, is refused without `metadata`, because its first part
/// `n` is not granted.
Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip = {});

}
