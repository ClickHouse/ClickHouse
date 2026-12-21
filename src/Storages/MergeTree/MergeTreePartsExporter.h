#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <base/types.h>

namespace DB
{

struct StorageInMemoryMetadata;
struct StorageID;

/// Support for `TTL <expr> EXPORT TO TABLE <destination>`.
///
/// The destination is an ordinary object storage table (S3, Azure, local, ...) whose path has exactly one `*` in the
/// file name part, for example `https://bucket.s3.amazonaws.com/cold/*.parquet`. The `*` is replaced by the name of the
/// exported part, so the object key of a part is deterministic and a retry overwrites the same object.
/// Because the path has a glob, the destination table is read-only for user `INSERT`s, which protects the exported files.

/// Checks that `destination_name` (`table` or `database.table`, an unqualified name is looked up in `source_database`)
/// can receive the parts of a table with `source_metadata`. Throws `BAD_TTL_EXPRESSION` or `NOT_IMPLEMENTED` otherwise.
/// Returns the destination table.
StoragePtr checkExportDestination(
    const ContextPtr & context,
    const String & destination_name,
    const String & source_database,
    const StorageInMemoryMetadata & source_metadata);

/// Writes all rows of the active part `part_name` of `source_id` into one object of `destination` and checks that the number
/// of the written rows is the number of rows of the part. Returns the number of rows.
/// On any failure the written object is removed (best effort) and the exception is rethrown, the source is not changed.
UInt64 exportPartToObjectStorage(
    const ContextPtr & context,
    const StorageID & source_id,
    const StorageInMemoryMetadata & source_metadata,
    const String & part_name,
    const StoragePtr & destination);

}
