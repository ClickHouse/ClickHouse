#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

/// The columns of `table_id` that `expressions` read, as names to check `SELECT` on: `t.col` and `db.t.col`
/// are reduced to `col`, a table on the right side of `IN` or in `dictGet` / `joinGet` is not a column, and
/// a subcolumn is reported as its column. Names in `columns_to_skip`, and their subcolumns, are left out.
/// `metadata` is null when this host does not have the table: then every name is checked as written.
Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip = {});

}
