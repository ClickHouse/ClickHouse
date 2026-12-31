#pragma once

#include "config.h"

#if USE_AWS_S3

#include <optional>
#include <string>
#include <Poco/URI.h>
#include <Common/SecretString.h>

#include <Core/SettingsEnums.h>

namespace DB
{
class RemoteHostFilter;
}

namespace DB::S3
{

/**
 * Represents S3 URI.
 *
 * The following patterns are allowed:
 * s3://bucket/key
 * http(s)://endpoint/bucket/key
 * http(s)://bucket.<vpce_endpoint_id>.s3.<region>.vpce.amazonaws.com<:port_number>/bucket_name/key
 */
struct URI
{
    Poco::URI uri;
    // Custom endpoint if URI scheme, if not S3.
    std::string endpoint;
    std::string bucket;
    std::string key;
    std::string version_id;
    std::string storage_name;
    /// Path (or path pattern) in archive if uri is an archive.
    std::optional<std::string> archive_pattern;
    SecretString uri_str;

    bool is_virtual_hosted_style = false;

    /// The URL had user information. S3 URLs do not support it, so the constructor removed it from `uri`, `uri_str` and `endpoint`.
    bool user_info_ignored = false;

    URI() = default;
    /// Ignores user information in the URL (see `user_info_ignored`). Code that takes a URL from a new query must reject it with
    /// `checkNoUserInfo`. A definition stored by an older version may have it, and must still load.
    explicit URI(
        std::string_view uri_,
        bool allow_archive_path_syntax = false,
        bool keep_presigned_query_parameters = true,
        S3UriStyle uri_style = S3UriStyle::AUTO,
        bool validate_bucket_name = true);

    /// Throws `BAD_ARGUMENTS` if the URL had user information.
    void checkNoUserInfo() const;

    /// Removes the user information from the authority of `url`, also an empty one (`http://@host`), up to the last '@' as
    /// the constructor does. The rest of `url` is kept verbatim. Returns whether there was any.
    static bool removeUserInfo(std::string & url);

    void addRegionToURI(std::string_view region);

    /// Allowed by an <s3_bucket> entry for the endpoint and bucket, or by a <host>/<host_regexp> entry for the host.
    /// With throw_on_error, throws UNACCEPTABLE_URL instead of returning false.
    bool checkRemoteHostFilter(const RemoteHostFilter & filter, bool throw_on_error = true) const; /// NOLINT(modernize-use-nodiscard): often called only for its side effect

    /// Checks the S3 rules for a bucket name. A caller passing `validate_bucket_name = false` to the constructor
    /// checks the rules of its own service instead (e.g. native GCS allows dotted bucket names of up to 222 characters).
    static void validateBucket(const std::string & bucket, const Poco::URI & uri);
    /// Checks the Google Cloud Storage rules for the length of a bucket name: 3 to 63 characters, or up to 222 for a
    /// name with dots, each dot-separated component of which has at most 63 characters.
    static void validateGCSBucket(const std::string & bucket, const Poco::URI & uri);
    static void validateKey(const std::string & key, const Poco::URI & uri);

    /// The URL with its scheme replaced by the `url_scheme_mappers` of the server (or the built-in ones), the way
    /// the constructor resolves it, e.g. `gs://bucket/key` -> `https://storage.googleapis.com/bucket/key`.
    /// Everything after the authority is kept verbatim. A URL with a scheme that has no mapper is returned as is.
    static std::string applySchemeMapper(const std::string & url);

    /// `scheme://host[:port]` of the URI, without the user information.
    static std::string makeEndpoint(const Poco::URI & uri);

private:
    bool tryInitPathStyle();
    bool tryInitVirtualHostedStyle(bool is_using_aws_private_link_interface, bool use_strict_pattern);
};

/// The default S3 endpoint of a region, e.g. `https://s3.eu-west-1.amazonaws.com`. The FIPS variant of a region
/// (`fips-us-east-1` or `us-east-1-fips`) gives the FIPS endpoint, e.g. `https://s3-fips.us-east-1.amazonaws.com`.
std::string expandRegionToAmazonPath(const std::string & region_or_fips_variant);

}

#endif
