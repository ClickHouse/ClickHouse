#include <gtest/gtest.h>
#include <config.h>

#if USE_AWS_S3
#include <Storages/ObjectStorage/S3/Configuration.h>
#endif

#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <TableFunctions/ITableFunction.h>
#endif

/// The tests check the URIs that filtered grants are matched against, so that the grants are checked against the
/// destination that is actually accessed: for S3, `getURIForAccessCheck` puts the written key into the URI the user
/// typed; for Azure, the URI is the URL of the blob.

#if USE_AWS_S3

namespace
{

String uriForAccessCheck(const String & granted_uri, const String & write_path, const String & schema_hash = "")
{
    DB::StorageS3Configuration configuration;
    configuration.url = DB::S3::URI(granted_uri);
    if (!schema_hash.empty())
    {
        configuration.setPaths({configuration.getRawPath()});
        configuration.setSchemaHash(schema_hash);
    }
    return configuration.getURIForAccessCheck(write_path);
}

}

TEST(URIForAccessCheck, S3PathStyle)
{
    EXPECT_EQ(
        uriForAccessCheck("http://minio1:9001/root/data/{_partition_id}.tsv", "data/a.tsv"),
        "http://minio1:9001/root/data/a.tsv");
}

TEST(URIForAccessCheck, S3VirtualHostedStyle)
{
    EXPECT_EQ(
        uriForAccessCheck("https://bucket.s3.amazonaws.com/data/{_partition_id}.tsv", "data/a.tsv"),
        "https://bucket.s3.amazonaws.com/data/a.tsv");
}

/// The raw URI spells `{_partition_id}` percent-encoded, but the key that is written is decoded: the result is built
/// from the key, so a partition id with `..` cannot hide behind the encoded placeholder.
TEST(URIForAccessCheck, S3EncodedPlaceholder)
{
    EXPECT_EQ(
        uriForAccessCheck("http://minio1:9001/root/allowed/%7B_partition_id%7D.tsv", "allowed/../protected/x.tsv"),
        "http://minio1:9001/root/allowed/../protected/x.tsv");
}

/// A key renamed by `s3_create_new_file_on_insert` is checked as it is written.
TEST(URIForAccessCheck, S3RenamedKey)
{
    EXPECT_EQ(
        uriForAccessCheck("http://minio1:9001/root/team.v1/{_partition_id}.tsv", "team.1.v1/a.tsv"),
        "http://minio1:9001/root/team.1.v1/a.tsv");
}

/// Characters that are not allowed in a URI are encoded the same way as in the URI that the source access check uses.
TEST(URIForAccessCheck, S3KeyIsEncoded)
{
    EXPECT_EQ(
        uriForAccessCheck("http://minio1:9001/root/data/{_partition_id}.tsv", "data/a b?.tsv"),
        "http://minio1:9001/root/data/a%20b%3F.tsv");
}

/// `url_scheme_mappers` can map `s3://root/data/...` to `http://minio1:9001/root/prefix/data/...`: the key then has a prefix
/// that the URI as the user typed it does not have, and the check uses the typed form.
namespace
{

String mappedURIForAccessCheck(const String & mapped_uri, const String & granted_uri, const String & write_path)
{
    DB::StorageS3Configuration configuration;
    configuration.url = DB::S3::URI(mapped_uri);
    configuration.url.uri_str = granted_uri;
    return configuration.getURIForAccessCheck(write_path);
}

}

TEST(URIForAccessCheck, S3SchemeMapperWithKeyPrefix)
{
    EXPECT_EQ(
        mappedURIForAccessCheck(
            "http://minio1:9001/root/prefix/data/{_partition_id}.tsv", "s3://root/data/{_partition_id}.tsv", "prefix/data/a.tsv"),
        "s3://root/data/a.tsv");
}

/// A write path outside the prefix of the key cannot be placed in the typed URI, so only an unfiltered grant allows it.
TEST(URIForAccessCheck, S3SchemeMapperOutsideKeyPrefixIsEmpty)
{
    EXPECT_EQ(
        mappedURIForAccessCheck(
            "http://minio1:9001/root/prefix/data/{_partition_id}.tsv", "s3://root/data/{_partition_id}.tsv", "other/data/a.tsv"),
        "");
}

/// A `%` in the key is a literal character: `%61` must not be checked as `a`, which is a different object.
TEST(URIForAccessCheck, S3LiteralPercentEscape)
{
    EXPECT_EQ(
        uriForAccessCheck("http://minio1:9001/root/allowed/{_partition_id}.tsv", "allowed/%61.tsv"),
        "http://minio1:9001/root/allowed/%2561.tsv");
}

/// A `%` that does not start an escape is a valid key too.
TEST(URIForAccessCheck, S3LonePercent)
{
    EXPECT_EQ(
        uriForAccessCheck("http://minio1:9001/root/allowed/{_partition_id}.tsv", "allowed/100%.tsv"),
        "http://minio1:9001/root/allowed/100%25.tsv");
}

/// Encoded dot segments in the key are literal characters, so they stay encoded and are not resolved as `..`.
TEST(URIForAccessCheck, S3EncodedDotSegments)
{
    EXPECT_EQ(
        uriForAccessCheck("http://minio1:9001/root/allowed/{_partition_id}.tsv", "allowed/%2E%2E/x.tsv"),
        "http://minio1:9001/root/allowed/%252E%252E/x.tsv");
}

/// `{_schema_hash}` is expanded in the key but not in the raw URI, which must not prevent building the URI.
TEST(URIForAccessCheck, S3SchemaHash)
{
    const String schema_hash = "0123456789abcdef0123456789abcdef";
    EXPECT_EQ(
        uriForAccessCheck(
            "http://minio1:9001/root/allowed/{_schema_hash}/{_partition_id}.tsv",
            "allowed/" + schema_hash + "/a.tsv",
            schema_hash),
        "http://minio1:9001/root/allowed/" + schema_hash + "/a.tsv");
}

#endif

#if USE_AZURE_BLOB_STORAGE

/// For `azureBlobStorage` the URI is the URL of the container followed by the key.
TEST(URIForAccessCheck, AzureBlobPath)
{
    EXPECT_EQ(
        DB::ITableFunction::getAzureURIForAccessCheck("http://localhost:10000/devstoreaccount1/cont", "data/a.tsv"),
        "http://localhost:10000/devstoreaccount1/cont/data/a.tsv");
}

/// The blob path is not parsed as a URI, so escapes in it are kept as literal characters.
TEST(URIForAccessCheck, AzurePercentEscapes)
{
    EXPECT_EQ(
        DB::ITableFunction::getAzureURIForAccessCheck("http://localhost:10000/devstoreaccount1/cont", "data/%41/a.tsv"),
        "http://localhost:10000/devstoreaccount1/cont/data/%41/a.tsv");
}

/// A `\` can be resolved as a separator, so only the grant on the whole source passes.
TEST(URIForAccessCheck, AzureBackslash)
{
    EXPECT_EQ(DB::ITableFunction::getAzureURIForAccessCheck("http://localhost:10000/devstoreaccount1/cont/data/..\\..\\x", "a.tsv"), "");
    EXPECT_EQ(DB::ITableFunction::getAzureURIForAccessCheck("http://localhost:10000/devstoreaccount1/cont", "data/x\\..\\..\\a.tsv"), "");
}

/// The system containers, e.g. `$logs`, can be named by a filter.
TEST(URIForAccessCheck, AzureSystemContainer)
{
    EXPECT_EQ(
        DB::ITableFunction::getAzureURIForAccessCheck("http://localhost:10000/devstoreaccount1/$logs", "a.tsv"),
        "http://localhost:10000/devstoreaccount1/$logs/a.tsv");
}

/// A scheme-only account URL has no authority, so only the grant on the whole source passes.
TEST(URIForAccessCheck, AzureSchemeOnly)
{
    EXPECT_EQ(DB::ITableFunction::getAzureURIForAccessCheck("http:/", "a.csv"), "");
    EXPECT_EQ(DB::ITableFunction::getAzureURIForAccessCheck("https:/", "dir/a.csv"), "");
}

/// The scheme and the host are matched in lower case, the path as written.
TEST(URIForAccessCheck, AzureUpperCaseHost)
{
    EXPECT_EQ(
        DB::ITableFunction::getAzureURIForAccessCheck("HTTP://LOCALHOST:10000/devstoreaccount1/cont", "Data/A.tsv"),
        "http://localhost:10000/devstoreaccount1/cont/Data/A.tsv");
}

/// A leading `/` in the blob path is an empty segment of the URL, so only the grant on the whole source passes.
TEST(URIForAccessCheck, AzureLeadingSlash)
{
    EXPECT_EQ(DB::ITableFunction::getAzureURIForAccessCheck("http://localhost:10000/devstoreaccount1/cont", "/a.tsv"), "");
}

namespace
{

String azureContainerURL(const String & connection_string)
{
    DB::AzureBlobStorage::ConnectionParams params;
    params.endpoint.storage_account_url = connection_string;
    params.endpoint.container_name = "cont";
    params.auth_method = DB::AzureBlobStorage::ConnectionString{connection_string};
    return params.getContainerURLWithoutSAS();
}

const String credentials = "AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;";

}

/// The SAS of a connection string is not a part of the URL.
TEST(URIForAccessCheck, AzureConnectionStringSAS)
{
    EXPECT_EQ(
        azureContainerURL("BlobEndpoint=http://localhost:10000/devstoreaccount1;SharedAccessSignature=sv=2022-11-02&sp=r&sig=abc;"),
        "http://localhost:10000/devstoreaccount1/cont");
}

/// A port that is not followed by `/`.
TEST(URIForAccessCheck, AzureConnectionStringPort)
{
    EXPECT_EQ(azureContainerURL("BlobEndpoint=http://localhost:10000;" + credentials), "http://localhost:10000/cont");
}

/// Writes to a OneLake host go to the DFS endpoint, so the URL is empty when the DFS endpoint is not the one of the blob endpoint.
TEST(URIForAccessCheck, AzureOneLakeDfsEndpoint)
{
    const String blob = "BlobEndpoint=https://ws.blob.fabric.microsoft.com/;";
    EXPECT_EQ(azureContainerURL(blob + "DfsEndpoint=https://ws.dfs.fabric.microsoft.com;" + credentials), "https://ws.blob.fabric.microsoft.com/cont");
    EXPECT_EQ(
        azureContainerURL("BlobEndpoint=https://WS.blob.fabric.microsoft.com/;DfsEndpoint=https://ws.DFS.fabric.microsoft.com;" + credentials),
        "https://WS.blob.fabric.microsoft.com/cont");
    EXPECT_EQ(azureContainerURL(blob + "DfsEndpoint=https://other.dfs.fabric.microsoft.com/;" + credentials), "");
    EXPECT_EQ(azureContainerURL(blob + "DfsEndpoint=https://ws.dfs.fabric.microsoft.com/hr;" + credentials), "");
    /// Without `DfsEndpoint`, it is `https://<AccountName>.dfs.core.windows.net`.
    EXPECT_EQ(azureContainerURL(blob + credentials), "");
    /// Not a OneLake host: the DFS endpoint is not used.
    EXPECT_EQ(
        azureContainerURL("BlobEndpoint=https://a.blob.core.windows.net/;DfsEndpoint=https://b.dfs.core.windows.net/;" + credentials),
        "https://a.blob.core.windows.net/cont");
}

#endif
