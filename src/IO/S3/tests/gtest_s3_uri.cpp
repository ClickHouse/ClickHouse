#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/RemoteHostFilter.h>
#include <IO/S3/URI.h>
#include "config.h"

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/Util/XMLConfiguration.h>


#if USE_AWS_S3

TEST(IOTestS3URI, PathStyleNoKey)
{
    using namespace DB;

    auto uri_with_no_key_and_no_slash = S3::URI("https://s3.region.amazonaws.com/bucket-name");

    ASSERT_EQ(uri_with_no_key_and_no_slash.bucket, "bucket-name");
    ASSERT_EQ(uri_with_no_key_and_no_slash.key, "");

    auto uri_with_no_key_and_with_slash = S3::URI("https://s3.region.amazonaws.com/bucket-name/");

    ASSERT_EQ(uri_with_no_key_and_with_slash.bucket, "bucket-name");
    ASSERT_EQ(uri_with_no_key_and_with_slash.key, "");

    ASSERT_ANY_THROW(S3::URI("https://s3.region.amazonaws.com/bucket-name//"));
}

TEST(IOTestS3URI, PathStyleWithKey)
{
    using namespace DB;

    auto uri_with_no_key_and_no_slash = S3::URI("https://s3.region.amazonaws.com/bucket-name/key");

    ASSERT_EQ(uri_with_no_key_and_no_slash.bucket, "bucket-name");
    ASSERT_EQ(uri_with_no_key_and_no_slash.key, "key");

    auto uri_with_no_key_and_with_slash = S3::URI("https://s3.region.amazonaws.com/bucket-name/key/key/key/key");

    ASSERT_EQ(uri_with_no_key_and_with_slash.bucket, "bucket-name");
    ASSERT_EQ(uri_with_no_key_and_with_slash.key, "key/key/key/key");
}

TEST(IOTestS3URI, AddRegionUpdatesAuthority)
{
    using namespace DB;

    auto uri = S3::URI("https://bucket.s3.amazonaws.com/key");
    uri.addRegionToURI("eu-west-1");

    ASSERT_EQ(uri.endpoint, "https://s3.eu-west-1.amazonaws.com");
    ASSERT_EQ(uri.uri.getAuthority(), "bucket.s3.eu-west-1.amazonaws.com");

    auto http_uri = S3::URI("http://bucket.s3.amazonaws.com/key");
    http_uri.addRegionToURI("eu-west-1");

    ASSERT_EQ(http_uri.endpoint, "http://s3.eu-west-1.amazonaws.com");
    ASSERT_EQ(http_uri.uri.getAuthority(), "bucket.s3.eu-west-1.amazonaws.com");
}

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int UNACCEPTABLE_URL;
}

TEST(IOTestS3URI, UserInfoIsRejected)
{
    using namespace DB;

    const auto rejected = [](const std::string & url, S3UriStyle style)
    {
        const S3::URI uri(url, /* allow_archive_path_syntax */ false, /* keep_presigned_query_parameters */ true, style);
        try
        {
            uri.checkNoUserInfo();
            FAIL() << "accepted " << url << " with the endpoint " << uri.endpoint;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS) << url;
            EXPECT_EQ(e.message(), "User information is not supported in an S3 URL") << url;
        }
    };

    /// The checks of the URI style come first, so each style gets only the URLs it accepts.
    for (const auto * url : {
             "http://usr:pw@minio1:9001/root/key",
             "http://usr@minio1:9001/root/key",
             "https://usr:pw@s3.us-east-1.amazonaws.com/bucket-name/key",
             "http://usr:pw@minio1:9001/root/data/file_??.csv",
             /// `Poco::URI` gives an empty user information for these.
             "http://usr:pw@@minio1:9001/root/key",
             "http://@minio1:9001/root/key"})
    {
        rejected(url, S3UriStyle::AUTO);
        rejected(url, S3UriStyle::PATH);
    }
    for (const auto * url : {
             "https://usr:pw@bucket-name.s3.us-east-1.amazonaws.com/key",
             "https://usr@bucket-name.s3.us-east-1.amazonaws.com/key",
             "https://usr:pw@@bucket-name.s3.us-east-1.amazonaws.com/key",
             "https://@bucket-name.s3.us-east-1.amazonaws.com/key"})
    {
        rejected(url, S3UriStyle::AUTO);
        rejected(url, S3UriStyle::VIRTUAL_HOSTED);
    }

    /// The constructor encodes a '?' that is not a query and parses the URL again. It examines this result too.
    rejected("http://usr?pw@minio1:9001/root/key", S3UriStyle::AUTO);
    /// The user information before the scheme mapping is rejected too.
    rejected("s3://usr:pw@bucket-name/key", S3UriStyle::AUTO);
    rejected("s3://usr@@bucket-name/key", S3UriStyle::AUTO);
}

/// The constructor ignores user information: a definition stored by an older version may have it.
TEST(IOTestS3URI, UserInfoIsIgnored)
{
    using namespace DB;

    /// `uri_str` loses the user information too: a new parse of it gives the same endpoint, bucket and key as `uri`.
    const auto ignored = [&](const std::string & url)
    {
        const S3::URI uri(url);
        EXPECT_TRUE(uri.user_info_ignored) << url;
        EXPECT_EQ(uri.uri.getUserInfo(), "") << url;
        EXPECT_FALSE(std::string_view(uri.uri_str).contains("pw")) << url;

        const S3::URI again{std::string_view(uri.uri_str)};
        EXPECT_EQ(again.endpoint, uri.endpoint) << url;
        EXPECT_EQ(again.bucket, uri.bucket) << url;
        EXPECT_EQ(again.key, uri.key) << url;
        EXPECT_EQ(again.version_id, uri.version_id) << url;
        return uri;
    };

    for (const auto * url : {
             "http://usr:pw@minio1:9001/root/key",
             "http://usr:pw@@minio1:9001/root/key",
             "http://@minio1:9001/root/key",
             "http://usr?pw@minio1:9001/root/key"})
    {
        const auto uri = ignored(url);
        EXPECT_EQ(uri.endpoint, "http://minio1:9001") << url;
        EXPECT_EQ(uri.bucket, "root") << url;
        EXPECT_EQ(uri.key, "key") << url;
    }

    const auto virtual_hosted = ignored("https://usr:pw@bucket-name.s3.us-east-1.amazonaws.com/key");
    EXPECT_EQ(virtual_hosted.endpoint, "https://s3.us-east-1.amazonaws.com");
    EXPECT_EQ(virtual_hosted.bucket, "bucket-name");
    EXPECT_EQ(virtual_hosted.key, "key");

    EXPECT_EQ(ignored("s3://usr:pw@bucket-name/key").bucket, "bucket-name");
    EXPECT_EQ(ignored("http://usr:pw@minio1:9001/root/file_?.csv").key, "file_?.csv");
    /// The '?' is encoded into the key here, so the query is a part of the key, also after a new parse.
    const auto encoded_query = ignored("http://usr?pw@minio1:9001/root/k.csv?versionId=7");
    EXPECT_EQ(encoded_query.key, "k.csv?versionId=7");
    EXPECT_EQ(encoded_query.version_id, "");

    const S3::URI clean("http://minio1:9001/root/key");
    EXPECT_FALSE(clean.user_info_ignored);
    EXPECT_NO_THROW(clean.checkNoUserInfo());
    EXPECT_EQ(std::string_view(clean.uri_str), "http://minio1:9001/root/key");
}

TEST(IOTestS3URI, RemoveUserInfo)
{
    using namespace DB;

    const auto removed = [](std::string url) { return S3::URI::removeUserInfo(url) ? url : "not changed: " + url; };

    EXPECT_EQ(removed("http://usr:pw@minio1:9001/root/"), "http://minio1:9001/root/");
    EXPECT_EQ(removed("http://@minio1:9001/root/"), "http://minio1:9001/root/");
    EXPECT_EQ(removed("http://usr:pw@@minio1:9001"), "http://minio1:9001");
    EXPECT_EQ(removed("s3://usr:pw@bucket-name/key?versionId=1"), "s3://bucket-name/key?versionId=1");
    /// An '@' after the authority is a part of the path or the query.
    EXPECT_EQ(removed("http://minio1:9001/root/a@b?c=@d"), "not changed: http://minio1:9001/root/a@b?c=@d");
    EXPECT_EQ(removed("minio1:9001/root/"), "not changed: minio1:9001/root/");
    EXPECT_EQ(removed(""), "not changed: ");
}

TEST(IOTestS3URI, MakeEndpoint)
{
    using namespace DB;

    EXPECT_EQ(S3::URI::makeEndpoint(Poco::URI("http://usr:pw@minio1:9001/root/key")), "http://minio1:9001");
    EXPECT_EQ(S3::URI::makeEndpoint(Poco::URI("https://s3.us-east-1.amazonaws.com:443/bucket-name")), "https://s3.us-east-1.amazonaws.com");
    EXPECT_EQ(S3::URI::makeEndpoint(Poco::URI("http://[::1]:9000/root/key?versionId=1")), "http://[::1]:9000");

    /// Endpoints of URLs without user information do not change.
    EXPECT_EQ(S3::URI("http://minio1:9001/root/key").endpoint, "http://minio1:9001");
    EXPECT_EQ(S3::URI("https://s3.us-east-1.amazonaws.com/bucket-name/key").endpoint, "https://s3.us-east-1.amazonaws.com");
}

/// `S3::URI::checkRemoteHostFilter` accepts a URL when its endpoint and bucket match an <s3_bucket>
/// entry, and otherwise falls back to the host check against <host> and <host_regexp>.
TEST(IOTestS3URI, CheckRemoteHostFilter)
{
    using namespace DB;

    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(R"CONFIG(<clickhouse>
    <remote_url_allow_hosts>
        <host>allowed.example.com</host>
        <s3_bucket>s3.example.com/my-bucket</s3_bucket>
        <s3_bucket>minio1:9001/root</s3_bucket>
    </remote_url_allow_hosts>
</clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);

    RemoteHostFilter filter;
    filter.setValuesFromConfig(*config);

    const auto allowed = [&](const std::string & url)
    {
        EXPECT_NO_THROW(S3::URI(url).checkRemoteHostFilter(filter)) << url;
    };
    const auto rejected = [&](const std::string & url)
    {
        try
        {
            S3::URI(url).checkRemoteHostFilter(filter);
            FAIL() << "allowed " << url;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::UNACCEPTABLE_URL) << url;
        }
    };

    /// One bucket entry covers the path-style and the virtual-hosted form of the same bucket,
    /// with or without the default port written out.
    allowed("https://s3.example.com/my-bucket/key");
    allowed("https://s3.example.com:443/my-bucket/key");
    allowed("https://my-bucket.s3.example.com/key");

    /// Another bucket on the same endpoint, a bucket whose name starts with the allowed name,
    /// and the allowed bucket name on another endpoint are rejected.
    rejected("https://s3.example.com/other-bucket/key");
    rejected("https://s3.example.com/my-bucket-2/key");
    rejected("https://other-bucket.s3.example.com/key");
    rejected("https://s3.example.org/my-bucket/key");

    /// An entry with a port matches that port only.
    allowed("http://minio1:9001/root/key");
    rejected("http://minio1:9002/root/key");
    rejected("http://minio1/root/key");

    /// A <host> entry keeps working for S3 URLs: every bucket on that host is allowed.
    allowed("https://allowed.example.com/any-bucket/key");
    allowed("http://allowed.example.com:8080/any-bucket/key");
}

#endif
