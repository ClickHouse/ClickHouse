#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouseDefinition.h>

using namespace DB;

TEST(IcebergRESTCatalogS3Location, BucketAndKey)
{
    const auto location = IcebergRESTCatalogS3Location::parse("s3://bucket/a/b");
    EXPECT_EQ(location.bucket, "bucket");
    EXPECT_EQ(location.key, "a/b");
}

TEST(IcebergRESTCatalogS3Location, BucketOnly)
{
    const auto location = IcebergRESTCatalogS3Location::parse("s3://bucket");
    EXPECT_EQ(location.bucket, "bucket");
    EXPECT_EQ(location.key, "");
}

/// Iceberg clients use key as written, so vended credentials must name same bytes.
TEST(IcebergRESTCatalogS3Location, KeyIsNotDecoded)
{
    const auto location = IcebergRESTCatalogS3Location::parse("s3://bucket/a%2Fb");
    EXPECT_EQ(location.bucket, "bucket");
    EXPECT_EQ(location.key, "a%2Fb");
}

TEST(IcebergRESTCatalogS3Location, OtherSchemes)
{
    EXPECT_THROW(IcebergRESTCatalogS3Location::parse("http://bucket/a"), Exception);
    EXPECT_THROW(IcebergRESTCatalogS3Location::parse("bucket/a"), Exception);
}
