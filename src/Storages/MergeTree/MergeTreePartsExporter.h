#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <base/types.h>

#include <optional>

namespace DB
{

struct StorageInMemoryMetadata;
struct StorageID;

/// Support for `TTL <expr> EXPORT TO TABLE <destination>`.
///
/// The destination is an ordinary object storage table (S3, Azure, local, ...) whose path has exactly one `*` in the
/// file name part, for example `https://bucket.s3.amazonaws.com/cold/*.parquet`. The `*` is replaced by the name of the
/// exported part and the hash of its files, `<part name>_<hash>`. The key of a part is deterministic, so a retry overwrites
/// the same object. Two different parts that have the same name (a table that was emptied and restarted, or two tables
/// that share a destination) have different hashes, so one never overwrites the other.
/// Because the path has a glob, the destination table is read-only for user `INSERT`s, which protects the exported files.

/// Checks that `destination_name` (`table` or `database.table`, an unqualified name is looked up in `source_database`)
/// can receive the parts of a table with `source_metadata`. Throws `BAD_TTL_EXPRESSION` or `NOT_IMPLEMENTED` otherwise.
/// Returns the destination table.
StoragePtr checkExportDestination(
    const ContextPtr & context,
    const String & destination_name,
    const String & source_database,
    const StorageInMemoryMetadata & source_metadata);

struct ExportedObject
{
    UInt64 rows = 0;
    String key;
};

/// Writes all rows of the active part `part_name` of `source_id` into one object of `destination` and checks that the number
/// of the written rows is the number of rows of the part. `part_hash` is the hash of the files of the part.
/// Mutations that are not applied to the part yet are applied while reading, so rows that were deleted are not exported.
/// `rows_in_part` is set when a read of the part must give all of its rows (no deleted rows, no waiting mutations). A
/// different count then means that rows are hidden from the export, for example by a row policy, and the export fails.
/// On any failure the written object is removed (best effort) and the exception is rethrown, the source is not changed.
ExportedObject exportPartToObjectStorage(
    const ContextPtr & context,
    const StorageID & source_id,
    const StorageInMemoryMetadata & source_metadata,
    const String & part_name,
    const String & part_hash,
    std::optional<UInt64> rows_in_part,
    const StoragePtr & destination);

/// Removes an object written by `exportPartToObjectStorage`, when the part is kept after all. Never throws.
void removeExportedObject(const StoragePtr & destination, const String & key);
}
