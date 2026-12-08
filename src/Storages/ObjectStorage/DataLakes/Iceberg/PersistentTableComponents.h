#pragma once
#include "config.h"

#if USE_AVRO

#include <IO/CompressionMethod.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>

namespace DB::Iceberg
{

/// Identity of the physical storage a table lives on. It serves two purposes:
///  - `data_source_description` (e.g. `IObjectStorageConfiguration::getDataSourceDescription`) is
///    mixed into every metadata cache key, so two different backends (different `S3` endpoints,
///    different `Azure` storage accounts) that happen to share a bucket/container name and table
///    path can never collide on the same cache entry, even under a stale `catalog_uuid_hint`;
///  - `table_namespace` and `backend_type` let a cache hit obtained under a caller-supplied,
///    not-yet-validated UUID be checked against the `location` recorded in the cached metadata,
///    see `cachedLocationMatchesTableRoot`.
struct TableStorageIdentity
{
    String data_source_description;
    /// From `deriveTableNamespaceForLocationCheck(getNamespace(), getRawURI())`.
    String table_namespace;
    /// From `IObjectStorageConfiguration::getTypeName()`.
    String backend_type;
    /// From `IObjectStorageConfiguration::getCanonicalTablePath()`, the table root as the backend
    /// names it. This is what the latest-version cache references a table by, see
    /// `IcebergMetadataFilesCache::getLatestVersionKey`: a writer's commit must invalidate the very
    /// entry a reader of the same table got, and on a filesystem two spellings of one directory are
    /// the same table. Never the raw `table_path`, which differs per spelling.
    String canonical_table_path;
};

// All fields in this struct should be either thread-safe or immutable, because it can be used by several queries.
// `format_version` is the value observed when the table was opened; the authoritative version
// for parsing a specific manifest list / manifest file is taken from that file's own Avro metadata,
// so an external upgrade (e.g. Spark v1 -> v2) between queries does not corrupt this cache.
struct PersistentTableComponents
{
    IcebergSchemaProcessorPtr schema_processor;
    IcebergMetadataFilesCachePtr metadata_cache;
    const Int32 format_version;
    const String table_location;
    const CompressionMethod metadata_compression_method;
    const String table_path;
    const std::optional<String> table_uuid;
    const IcebergPathResolver path_resolver;
    /// Canonical identity of the physical storage this table lives on, see `TableStorageIdentity`.
    const TableStorageIdentity table_identity;
    /// True when the resolver works against a table root deeper than `table_path`. Operations scoped
    /// to `table_path` then reach outside this table, so they must refuse to run.
    const bool table_root_was_derived;

    /// Invalidate the cached latest-metadata selection for this table, keyed by
    /// `table_identity.canonical_table_path` namespaced by `table_identity.data_source_description`
    /// via `IcebergMetadataFilesCache::getLatestVersionKey` -- the same key the reads are cached
    /// under, so a commit drops the entry every reader of this table shares.
    void invalidateMetadataCache() const
    {
        if (!metadata_cache)
            return;
        metadata_cache->remove(
            IcebergMetadataFilesCache::getLatestVersionKey(table_identity.data_source_description, table_identity.canonical_table_path));
    }
};

}

#endif
