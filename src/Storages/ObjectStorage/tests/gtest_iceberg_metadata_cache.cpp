#include "config.h"

#if USE_AVRO

#include <gtest/gtest.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

using namespace DB;

namespace
{

constexpr size_t MAX_CACHE_SIZE = 1024 * 1024; // 1 MB
constexpr size_t MAX_CACHE_COUNT = 100;
constexpr double SIZE_RATIO = 0.5;

IcebergMetadataFilesCache makeCache()
{
    return IcebergMetadataFilesCache("SLRU", MAX_CACHE_SIZE, MAX_CACHE_COUNT, SIZE_RATIO);
}

/// A cell holding a parsed metadata JSON that is told apart from others by its `id` field.
IcebergMetadataFilesCacheCellPtr makeCell(const String & id)
{
    Poco::JSON::Object::Ptr object = new Poco::JSON::Object;
    object->set("id", id);
    return std::make_shared<IcebergMetadataFilesCacheCell>(object, id.size());
}

String idOf(const Poco::JSON::Object::Ptr & object)
{
    return object->getValue<String>("id");
}

}

TEST(IcebergMetadataCache, GetKeyComposesUuidAndPath)
{
    /// The path is canonicalized, so it enters the key absolute rather than as it was spelled.
    auto key = IcebergMetadataFilesCache::getKey("backend1", "uuid-123", "path/to/metadata.json");
    auto canonical_path = IcebergMetadataFilesCache::canonicalizeCachePath("path/to/metadata.json");
    EXPECT_NE(canonical_path, "path/to/metadata.json");
    EXPECT_EQ(key, std::string{"backend1\0uuid-123\0", 18} + canonical_path);
}

TEST(IcebergMetadataCache, KeyIgnoresTheSpellingOfAPath)
{
    /// One directory spelled differently is one table: a writer invalidating its own spelling must
    /// not leave another table's entry over the same directory live.
    EXPECT_EQ(IcebergMetadataFilesCache::getLatestVersionKey("", "table/"), IcebergMetadataFilesCache::getLatestVersionKey("", "table/./"));
    EXPECT_EQ(IcebergMetadataFilesCache::getLatestVersionKey("", "table/"), IcebergMetadataFilesCache::getLatestVersionKey("", "table"));
    EXPECT_NE(IcebergMetadataFilesCache::getLatestVersionKey("", "table"), IcebergMetadataFilesCache::getLatestVersionKey("", "other"));

    /// An object key is not a filesystem path: two spellings of it are two different keys, which is
    /// what S3 itself does with them.
    EXPECT_NE(IcebergMetadataFilesCache::getLatestVersionKey("", "s3://bucket/table/"),
              IcebergMetadataFilesCache::getLatestVersionKey("", "s3://bucket/table/./"));
    EXPECT_NE(IcebergMetadataFilesCache::getLatestVersionKey("", "s3://bucket/table/"),
              IcebergMetadataFilesCache::getLatestVersionKey("", "s3://bucket/other/"));
}

TEST(IcebergMetadataCache, GetKeyDifferentUuidsSamePathProduceDifferentKeys)
{
    auto key1 = IcebergMetadataFilesCache::getKey("backend1", "uuid-aaa", "meta/v1.metadata.json");
    auto key2 = IcebergMetadataFilesCache::getKey("backend1", "uuid-bbb", "meta/v1.metadata.json");
    EXPECT_NE(key1, key2);
}

TEST(IcebergMetadataCache, GetKeySameUuidDifferentPathsProduceDifferentKeys)
{
    auto key1 = IcebergMetadataFilesCache::getKey("backend1", "uuid-123", "meta/v1.metadata.json");
    auto key2 = IcebergMetadataFilesCache::getKey("backend1", "uuid-123", "meta/v2.metadata.json");
    EXPECT_NE(key1, key2);
}

TEST(IcebergMetadataCache, GetKeyIsCollisionFree)
{
    // Different (uuid, path) pairs must never produce the same key.
    // Without a delimiter, ("a", "bc") and ("ab", "c") would collide.
    auto key1 = IcebergMetadataFilesCache::getKey("backend1", "a", "bc");
    auto key2 = IcebergMetadataFilesCache::getKey("backend1", "ab", "c");
    EXPECT_NE(key1, key2);
}

TEST(IcebergMetadataCache, GetKeyDifferentBackendsSameUuidSamePathProduceDifferentKeys)
{
    // Regression test for the cross-backend cache collision: two different physical backends
    // (e.g. different `S3` endpoints or `Azure` storage accounts) sharing the same bucket/container
    // name and table path must never collide on the same cache entry, even under a stale or
    // attacker-influenced `catalog_uuid_hint`.
    auto key1 = IcebergMetadataFilesCache::getKey("s3-endpoint-a/bucket", "uuid-123", "meta/v1.metadata.json");
    auto key2 = IcebergMetadataFilesCache::getKey("s3-endpoint-b/bucket", "uuid-123", "meta/v1.metadata.json");
    EXPECT_NE(key1, key2);
}

TEST(IcebergMetadataCache, MissCallsLoader)
{
    auto cache = makeCache();
    int load_count = 0;
    auto key = IcebergMetadataFilesCache::getKey("backend1", "uuid-1", "v1.metadata.json");

    auto result = cache.getOrSetTableMetadata(key, [&] { ++load_count; return makeCell("uuid-1"); });

    EXPECT_EQ(load_count, 1);
    EXPECT_EQ(idOf(result), "uuid-1");
}

TEST(IcebergMetadataCache, HitDoesNotCallLoader)
{
    auto cache = makeCache();
    int load_count = 0;
    auto key = IcebergMetadataFilesCache::getKey("backend1", "uuid-1", "v1.metadata.json");
    auto loader = [&] { ++load_count; return makeCell("uuid-1"); };

    cache.getOrSetTableMetadata(key, loader);
    auto result = cache.getOrSetTableMetadata(key, loader);

    EXPECT_EQ(load_count, 1); // loader called only on first miss
    EXPECT_EQ(idOf(result), "uuid-1");
}

TEST(IcebergMetadataCache, NewSnapshotNewPathIsCacheMiss)
{
    auto cache = makeCache();
    int load_count = 0;

    auto key_v1 = IcebergMetadataFilesCache::getKey("backend1", "uuid-1", "meta/v1.metadata.json");
    cache.getOrSetTableMetadata(key_v1, [&] { ++load_count; return makeCell("v1"); });

    // Table updated: v2 is a different path, so it must be a cache miss.
    auto key_v2 = IcebergMetadataFilesCache::getKey("backend1", "uuid-1", "meta/v2.metadata.json");
    auto result = cache.getOrSetTableMetadata(key_v2, [&] { ++load_count; return makeCell("v2"); });

    EXPECT_EQ(load_count, 2);
    EXPECT_EQ(idOf(result), "v2");
}

TEST(IcebergMetadataCache, SetTableMetadataEnablesLaterHit)
{
    auto cache = makeCache();
    auto key = IcebergMetadataFilesCache::getKey("backend1", "uuid-abc", "meta/v1.metadata.json");

    // `IcebergMetadata::initializePersistentTableComponents` reads the file without knowing the UUID,
    // then stores the cell under the UUID it parsed.
    EXPECT_EQ(cache.tryGetTableMetadataCell(key), nullptr);
    cache.setTableMetadata(key, makeCell("uuid-abc"));

    int load_count = 0;
    auto result = cache.getOrSetTableMetadata(key, [&] { ++load_count; return makeCell("should-not-be-loaded"); });

    EXPECT_EQ(load_count, 0);
    EXPECT_EQ(idOf(result), "uuid-abc");
    ASSERT_NE(cache.tryGetTableMetadataCell(key), nullptr);
}

TEST(IcebergMetadataCache, TablesWithSamePathButDifferentUuidsAreIndependent)
{
    auto cache = makeCache();
    int load_count = 0;
    const String path = "meta/v1.metadata.json";

    auto key_a = IcebergMetadataFilesCache::getKey("backend1", "uuid-aaa", path);
    auto key_b = IcebergMetadataFilesCache::getKey("backend1", "uuid-bbb", path);

    cache.getOrSetTableMetadata(key_a, [&] { ++load_count; return makeCell("a"); });
    auto result_b = cache.getOrSetTableMetadata(key_b, [&] { ++load_count; return makeCell("b"); });

    EXPECT_EQ(load_count, 2);
    EXPECT_EQ(idOf(result_b), "b");

    auto result_a = cache.getOrSetTableMetadata(key_a, [&] { ++load_count; return makeCell("wrong"); });
    EXPECT_EQ(load_count, 2); // no new load
    EXPECT_EQ(idOf(result_a), "a");
}

TEST(IcebergMetadataCache, LocationMatchesTableRootExact)
{
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/ns/table", "bucket", "ns/table", "s3"));
}

TEST(IcebergMetadataCache, LocationMatchesTableRootWithTrailingSlashOnTableRoot)
{
    // The storage engine's configured path carries a trailing slash; the Iceberg
    // `location` field never does. Regression test for a bug where every warm
    // cache hit was rejected because of this mismatch (see test_metadata_cache
    // integration test).
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/ns/table", "bucket", "ns/table/", "s3"));
}

TEST(IcebergMetadataCache, LocationMatchesTableRootWithTrailingSlashOnCachedLocation)
{
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/ns/table/", "bucket", "ns/table", "s3"));
}

TEST(IcebergMetadataCache, LocationMatchesTableRootWithTrailingSlashesOnBoth)
{
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/ns/table/", "bucket", "ns/table/", "s3"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchDifferentTableRoot)
{
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/ns/other_table", "bucket", "ns/table", "s3"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchDifferentBucketWithSameKey)
{
    // Regression test: a suffix-only match would wrongly accept a same-named key living in a
    // different bucket. A stale `catalog_uuid_hint` colliding with another table's UUID must not
    // be accepted just because the trailing path segments happen to coincide.
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("s3://backup-bucket/ns/table", "bucket", "ns/table", "s3"));
}

TEST(IcebergMetadataCache, LocationMatchesWhenNamespaceAndTableRootAreEmpty)
{
    // Nothing to validate against (e.g. HDFS/Local backends with no bucket concept and an
    // empty root), so the check is permissive rather than rejecting every hit.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/ns/table", "", "", "s3"));
}

TEST(IcebergMetadataCache, LocationMatchesAbsolutePathWithNoScheme)
{
    // ClickHouse writes `location` as an absolute path (no scheme) for namespace-less backends
    // (HDFS/Local). Regression test: the leading slash must be trimmed from `cached_location`
    // the same way it already is from `table_root`, or a valid warm hit is rejected.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("/warehouse/table", "", "warehouse/table", "local"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchAbsolutePathWithDifferentRoot)
{
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("/warehouse/other_table", "", "warehouse/table", "local"));
}

TEST(IcebergMetadataCache, LocationMatchesAuthorityBearingAzureUri)
{
    // Spark/Azure locations carry the container in an authority-bearing form
    // ("container@account.blob.core.windows.net"), not a bare namespace equal to
    // `StorageAzureConfiguration::getNamespace()`. The namespace must still be recognized as the
    // leading authority component.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot(
        "wasb://container@account.blob.core.windows.net/ns/table", "container", "ns/table", "azure"));
}

TEST(IcebergMetadataCache, LocationMatchesHdfsUriWithHostAuthority)
{
    // `StorageHDFSConfiguration::getNamespace()` is always empty, but external writers commonly
    // store locations as `hdfs://namenode:8020/...`. A namespace-less backend has nothing to
    // validate the authority against, so any authority must be accepted as long as the key path
    // matches, or the UUID-hint fast path never works for HDFS-backed tables.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("hdfs://namenode:8020/warehouse/table", "", "warehouse/table", "hdfs"));
}

TEST(IcebergMetadataCache, LocationMatchesHdfsUriWithNameserviceAuthority)
{
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("hdfs://user@nameservice/warehouse/table", "", "warehouse/table", "hdfs"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchAuthorityBearingUriWithDifferentContainer)
{
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot(
        "wasb://other-container@account.blob.core.windows.net/ns/table", "container", "ns/table", "azure"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchSchemelessLocalWhenCachedLocationHasAScheme)
{
    // Regression test: without a backend check, a Local table with an empty namespace would
    // accept any scheme-bearing location whose key path happens to match, because the empty
    // namespace was treated as "nothing to validate". A stale `catalog_uuid_hint` must not let an
    // S3 or HDFS table's cached metadata.json be reused by a Local table sharing the same path.
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/warehouse/table", "", "warehouse/table", "local"));
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("hdfs://nn/warehouse/table", "", "warehouse/table", "local"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchAzureWhenBucketNameCoincidesWithS3Backend)
{
    // Regression test: `authority.starts_with(table_namespace + "@")` alone would accept an Azure
    // `wasb://bucket@account.../...` location for an S3 table whose bucket is also named "bucket",
    // even though they are unrelated backends and unrelated tables.
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot(
        "wasb://bucket@account.blob.core.windows.net/ns/table", "bucket", "ns/table", "s3"));
}

TEST(IcebergMetadataCache, DeriveTableNamespacePrefersNonEmptyConfigurationNamespace)
{
    EXPECT_EQ(Iceberg::deriveTableNamespaceForLocationCheck("bucket", "s3://bucket/ns/table"), "bucket");
}

TEST(IcebergMetadataCache, DeriveTableNamespaceFallsBackToRawUriAuthorityForHdfs)
{
    // `StorageHDFSConfiguration::getNamespace()` is always empty, but the table identity still
    // includes the namenode/nameservice from `getRawURI()`. Without this fallback, a stale
    // `catalog_uuid_hint` could reuse another HDFS cluster's cached metadata.json whenever both
    // tables share the same key path.
    EXPECT_EQ(Iceberg::deriveTableNamespaceForLocationCheck("", "hdfs://namenode:8020/warehouse/table"), "namenode:8020");
    EXPECT_EQ(Iceberg::deriveTableNamespaceForLocationCheck("", "hdfs://user@nameservice/warehouse/table"), "user@nameservice");
}

TEST(IcebergMetadataCache, DeriveTableNamespaceIsEmptyForSchemelessRawUri)
{
    // Local has no cluster identity to validate, so the result stays permissively empty.
    EXPECT_EQ(Iceberg::deriveTableNamespaceForLocationCheck("", "/warehouse/table"), "");

    // A local path is not a URI, and must not be parsed as one: `Poco::URI` rejects a path holding
    // a space, and reads a `%` as a percent-escape. Such a table used to fail to open at all.
    EXPECT_EQ(Iceberg::deriveTableNamespaceForLocationCheck("", "/warehouse/with space/table"), "");
    EXPECT_EQ(Iceberg::deriveTableNamespaceForLocationCheck("", "/warehouse/100%real/table"), "");

    // The same holds for a scheme-bearing URI whose key holds such characters: the authority is
    // still read out of it instead of the parse failing.
    EXPECT_EQ(Iceberg::deriveTableNamespaceForLocationCheck("", "s3://bucket/with space/table"), "bucket");
}

TEST(IcebergMetadataCache, LocationMatchesSchemelessPathWithCharactersPocoRejects)
{
    /// A local `location` is a filesystem path, and `Poco::URI` rejects a space or a `%` that is
    /// not an escape in it. Such a table must still find its own cached metadata.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("warehouse/with space/table", "", "warehouse/with space/table", "local"));
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("warehouse/100%real/table", "", "warehouse/100%real/table", "local"));
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("warehouse/with space/other", "", "warehouse/with space/table", "local"));
}

TEST(IcebergMetadataCache, LocationMatchesFullPathURIWithCharactersPocoRejects)
{
    /// With `write_full_path_in_iceberg_metadata = 1` (or for a catalog) the `location` is a
    /// `file:///...` URI built from the path verbatim, so it can hold a space or a literal `%`
    /// even though a URI may not. Reading such a cached location must not throw.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot(
        "file:///warehouse/with space/table", "", "/warehouse/with space/table", "local"));
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot(
        "file:///warehouse/100%real/table", "", "/warehouse/100%real/table", "local"));
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot(
        "file:///warehouse/with space/other", "", "/warehouse/with space/table", "local"));
}

TEST(IcebergMetadataCache, LocationMatchesGcsBackendOnS3Storage)
{
    /// `StorageGCSConfiguration::getTypeName()` is `gcs`, and it stores on S3-compatible storage
    /// addressed by a `gs://` location, so the two must be read as the same backend.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("gs://bucket/ns/table", "bucket", "ns/table", "gcs"));
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("gs://other/ns/table", "bucket", "ns/table", "gcs"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchDifferentHdfsAuthorityWithSamePath)
{
    // Regression test for the cross-cluster collision: two different HDFS namenodes serving the
    // same `/warehouse/table` path must not be treated as the same table.
    const auto table_namespace = Iceberg::deriveTableNamespaceForLocationCheck("", "hdfs://nn1:8020/warehouse/table");
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("hdfs://nn2:8020/warehouse/table", table_namespace, "warehouse/table", "hdfs"));
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("hdfs://nn1:8020/warehouse/table", table_namespace, "warehouse/table", "hdfs"));
}

TEST(IcebergMetadataCache, LocationMatchesSchemelessDefaultWriteRegardlessOfNamespace)
{
    // With `write_full_path_in_iceberg_metadata = 0` (the default), ClickHouse writes a schemeless
    // `location` regardless of backend, so it carries no authority to check `table_namespace`
    // against. That is fine: the only caller of `cachedLocationMatchesTableRoot` probes the cache
    // with a key that already includes the physical backend identity
    // (`IObjectStorageConfiguration::getDataSourceDescription`, encoding the bucket/container), so
    // a cache hit can only come from a write made by a table on the exact same backend -- the
    // `table_namespace` argument no longer needs to be re-validated here.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("warehouse/table", "bucket", "warehouse/table", "s3"));
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("/warehouse/table", "container", "warehouse/table", "azure"));
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("/warehouse/table", "", "warehouse/table", "hdfs"));
}

TEST(IcebergMetadataCache, LocationMatchesFileGsOssSchemeEquivalents)
{
    // Mirrors DataLake::parseStorageTypeFromString's equivalences: `file` -> Local, `gs`/`oss` -> S3.
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("file:///warehouse/table", "", "warehouse/table", "local"));
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("gs://bucket/ns/table", "bucket", "ns/table", "s3"));
    EXPECT_TRUE(Iceberg::cachedLocationMatchesTableRoot("oss://bucket/ns/table", "bucket", "ns/table", "s3"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchUnknownScheme)
{
    // A scheme that names no known backend cannot be proven to belong to this table, so it is
    // rejected (costing a cache miss) rather than accepted on a bare path match.
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("gopher://bucket/ns/table", "bucket", "ns/table", "s3"));
}

TEST(IcebergMetadataCache, LocationDoesNotMatchWhenTableBackendIsUnknown)
{
    // Callers without table identity (e.g. the catalog-side helpers that pass an empty
    // `TableStorageIdentity`) must not accept a scheme-bearing cached location.
    EXPECT_FALSE(Iceberg::cachedLocationMatchesTableRoot("s3://bucket/ns/table", "bucket", "ns/table", ""));
}

#endif
