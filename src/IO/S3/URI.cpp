#include <IO/S3/URI.h>

#if USE_AWS_S3
#include <Interpreters/Context.h>
#include <Common/Macros.h>
#include <Common/Exception.h>
#include <Common/maskSensitiveQueryParameters.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>
#include <Common/re2.h>
#include <Common/RemoteHostFilter.h>
#include <IO/Archives/ArchiveUtils.h>
#include <IO/AWS/HTTP.h>
#include <IO/parseURI.h>

#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <Poco/Util/AbstractConfiguration.h>

#include <fmt/format.h>

namespace DB
{

struct URIConverter
{
    static void modifyURI(Poco::URI & uri, NameToNameMap mapper)
    {
        Macros macros({{"bucket", uri.getHost()}});
        uri = macros.expand(mapper[uri.getScheme()]).empty() ? uri : parseURI(macros.expand(mapper[uri.getScheme()]) + uri.getPathAndQuery());
    }
};

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace S3
{

namespace
{

/// The `url_scheme_mappers` of the server configuration, or the built-in ones. Empty without a global context.
NameToNameMap getSchemeMapper()
{
    NameToNameMap mapper;
    auto context = Context::getGlobalContextInstance();
    if (!context)
        return mapper;

    const auto & config = context->getConfigRefSlow();
    if (config.has("url_scheme_mappers"))
    {
        Strings config_keys;
        config.keys("url_scheme_mappers", config_keys);
        for (const std::string & config_key : config_keys)
            mapper[config_key] = config.getString("url_scheme_mappers." + config_key + ".to");
    }
    else
    {
        mapper["s3"] = "https://{bucket}.s3.amazonaws.com";
        mapper["gs"] = "https://storage.googleapis.com/{bucket}";
        mapper["gcs"] = "https://storage.googleapis.com/{bucket}";
        mapper["oss"] = "https://{bucket}.oss.aliyuncs.com";
    }
    return mapper;
}

/// `Poco::URI::toString` renders the userinfo (`user:password@`) and the query parameters of a presigned
/// URL verbatim. Exception messages reach `system.query_log` and the server log, which, unlike the query
/// text, are not masked, so a URI must not be put into them as is.
String maskedURIString(const Poco::URI & uri)
{
    String result = uri.toString();
    maskURIUserinfo(result);
    /// With `compatibility_s3_presigned_url_query_in_path` the constructor folds the query of a presigned URL
    /// into the path by percent-encoding its '?', which `toString` renders as `%3F`, so `maskURICredentials`
    /// would not see the parameters. Put the '?' back: `toString` encodes '%' itself as `%25`, so a `%3F` can only
    /// come from a '?'. Only then put the '%' back, so a percent-encoded parameter name reads as written. Only the
    /// path is encoded: `toString` appends a raw query as is, and a folded query leaves none.
    boost::replace_all(result, "%3F", "?");
    if (uri.getRawQuery().empty())
        boost::replace_all(result, "%25", "%");
    maskURICredentials(result);
    return result;
}

/// With `compatibility_s3_presigned_url_query_in_path` the query of a presigned URL ends up in the bucket or the key.
String maskedQuotedString(String value)
{
    maskURICredentials(value);
    return quoteString(value);
}

/// `Poco::URI` gives an empty user information for `http://@host` and `http://user@@host`, but the authority has '@'.
bool authorityHasAt(std::string_view url)
{
    const size_t begin = findURIAuthority(url);
    return begin != std::string_view::npos && url.substr(begin, url.find_first_of(URI_AUTHORITY_TERMINATORS, begin) - begin).contains('@');
}

}

URI::URI(
    std::string_view uri_, bool allow_archive_path_syntax, bool keep_presigned_query_parameters, S3UriStyle uri_style, bool validate_bucket_name)
{
    /// Case when AWS Private Link Interface is being used
    /// E.g. (bucket.vpce-07a1cd78f1bd55c5f-j3a3vg6w.s3.us-east-1.vpce.amazonaws.com/bucket-name/key)
    /// https://docs.aws.amazon.com/AmazonS3/latest/userguide/privatelink-interface-endpoints.html
    static const RE2 aws_private_link_style_pattern(R"(bucket\.vpce\-([a-z0-9\-.]+)\.vpce\.amazonaws\.com(:\d{1,5})?)");

    if (allow_archive_path_syntax)
        std::tie(uri_str, archive_pattern) = getURIAndArchivePattern(uri_);
    else
        uri_str = uri_;

    uri = parseURI(String(uri_str));
    /// Keep a copy of how Poco parsed the original string before any mapping
    Poco::URI original_uri{String(uri_str)};
    /// Examined again below, after the encoding of '?'.
    bool has_user_info = !original_uri.getUserInfo().empty() || authorityHasAt(uri_str);
    bool looks_like_presigned = false;
    for (const auto & [qk, qv] : getURIQueryParameters(original_uri))
    {
        if (qk == "versionId" || isPresignedURLParameterName(qk))
        {
            looks_like_presigned = true;
            break;
        }
    }

    /// In compatibility mode, we want to treat pre-signed URLs like plain ones,
    /// so we fold their query into the key (like make '?' behave as wildcard)
    /// Do it by unmarking presigned here, but if it actually looks like a presigned URL
    if (!keep_presigned_query_parameters && looks_like_presigned)
        looks_like_presigned = false;

    const NameToNameMap mapper = getSchemeMapper();
    if (!mapper.empty())
        URIConverter::modifyURI(uri, mapper);

    storage_name = "S3";

    if (uri.getHost().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Host is empty in S3 URI.");

    /// Extract object version ID from query string.
    bool has_version_id = false;
    for (const auto & [query_key, query_value] : getURIQueryParameters(uri))
    {
        if (query_key == "versionId")
        {
            version_id = query_value;
            has_version_id = true;
        }
    }
    if (!has_version_id && !looks_like_presigned && uri_.contains('?'))
    {
        String uri_with_question_mark_encode;
        Poco::URI::encode(uri_, "?", uri_with_question_mark_encode);
        uri = parseURI(uri_with_question_mark_encode);
        has_user_info = has_user_info || !uri.getUserInfo().empty() || authorityHasAt(uri_with_question_mark_encode);
        if (!mapper.empty())
            URIConverter::modifyURI(uri, mapper);
    }

    has_user_info = has_user_info || !uri.getUserInfo().empty();
    if (has_user_info)
    {
        uri.setUserInfo("");
        /// A new parse of `uri_str` must give the same endpoint, bucket and key as `uri`.
        uri_str = uri.toString();
        user_info_ignored = true;
    }

    /// Defer handling of non-versionId, non-presigned queries until after style detection.

    bool is_using_aws_private_link_interface = re2::RE2::FullMatch(uri.getAuthority(), aws_private_link_style_pattern);
    switch (uri_style)
    {
    case S3UriStyle::AUTO:
    {
        if (!tryInitVirtualHostedStyle(is_using_aws_private_link_interface, true) && !tryInitPathStyle())
        {
            /// Custom endpoint, e.g. a public domain of Cloudflare R2,
            /// which could be served by a custom server-side code.
            storage_name = "S3";
            bucket = "default";
            is_virtual_hosted_style = false;
            endpoint = makeEndpoint(uri);
            if (!uri.getPath().empty())
                key = uri.getPath().substr(1);
        }
        break;
    }
    case S3UriStyle::VIRTUAL_HOSTED:
    {
        if (!tryInitVirtualHostedStyle(is_using_aws_private_link_interface, false))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid S3 virtual-hosted-style uri: {}", !uri.empty() ? maskedURIString(uri) : "");
        break;
    }
    case S3UriStyle::PATH:
    {
        if (!tryInitPathStyle())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid S3 path-style uri: {}", !uri.empty() ? maskedURIString(uri) : "");
        break;
    }
    }

    if (validate_bucket_name)
        validateBucket(bucket, uri);
    validateKey(key, uri);
}

void URI::checkNoUserInfo() const
{
    /// Do not put the URL into the message, because it contained a secret.
    if (user_info_ignored)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "User information is not supported in an S3 URL");
}

bool URI::removeUserInfo(std::string & url)
{
    const size_t begin = findURIAuthority(url);
    if (begin == std::string::npos)
        return false;
    const size_t at = std::string_view(url).substr(begin, url.find_first_of(URI_AUTHORITY_TERMINATORS, begin) - begin).rfind('@');
    if (at == std::string_view::npos)
        return false;
    url.erase(begin, at + 1);
    return true;
}

std::string URI::applySchemeMapper(const std::string & url)
{
    const size_t scheme_end = url.find("://");
    if (scheme_end == std::string::npos)
        return url;

    const size_t path_begin = std::min(url.find_first_of("/?#", scheme_end + 3), url.size());
    const Poco::URI origin(url.substr(0, path_begin));

    NameToNameMap mapper = getSchemeMapper();
    const auto it = mapper.find(origin.getScheme());
    if (it == mapper.end())
        return url;

    Macros macros({{"bucket", origin.getHost()}});
    const String mapped_origin = macros.expand(it->second);
    if (mapped_origin.empty())
        return url;
    return mapped_origin + url.substr(path_begin);
}

std::string URI::makeEndpoint(const Poco::URI & uri)
{
    Poco::URI origin = uri;
    origin.setUserInfo("");
    return origin.getScheme() + "://" + origin.getAuthority();
}

bool URI::tryInitPathStyle()
{
    /// Case when bucket name and key represented in the path of S3 URL.
    /// E.g. (https://s3.region.amazonaws.com/bucket-name/key)
    /// https://docs.aws.amazon.com/AmazonS3/latest/dev/VirtualHosting.html#path-style-access
    static const RE2 path_style_pattern("^/([^/]*)(?:/?(.*))");

    if (!re2::RE2::PartialMatch(uri.getPath(), path_style_pattern, &bucket, &key))
        return false;

    is_virtual_hosted_style = false;
    endpoint = makeEndpoint(uri);
    return true;
}

bool URI::tryInitVirtualHostedStyle(bool is_using_aws_private_link_interface, bool use_strict_pattern)
{
    /// Case when bucket name represented in domain name of S3 URL.
    /// E.g. (https://bucket-name.s3.region.amazonaws.com/key)
    /// https://docs.aws.amazon.com/AmazonS3/latest/dev/VirtualHosting.html#virtual-hosted-style-access
    static const RE2 virtual_hosted_style_pattern_strict(R"((.+)\.(s3express[\-a-z0-9]+|s3|cos|obs|oss-data-acc|oss|eos)([.\-][a-z0-9\-.:]+))");
    static const RE2 virtual_hosted_style_pattern_light(R"(([\-a-z0-9]+)\.([\-a-z0-9]+)([.\-][a-z0-9\-.:]+))");

    if (is_using_aws_private_link_interface)
        return false;

    String name;
    String endpoint_authority_from_uri;

    if (!re2::RE2::FullMatch(uri.getAuthority(), use_strict_pattern ? virtual_hosted_style_pattern_strict : virtual_hosted_style_pattern_light, &bucket, &name, &endpoint_authority_from_uri))
        return false;

    is_virtual_hosted_style = true;
    if (name == "oss-data-acc")
    {
        bucket = bucket.substr(0, bucket.find('.'));
        endpoint = uri.getScheme() + "://" + uri.getHost().substr(bucket.length() + 1);
    }
    else
    {
        endpoint = uri.getScheme() + "://" + name + endpoint_authority_from_uri;
    }

    if (!uri.getPath().empty())
    {
        /// Remove leading '/' from path to extract key.
        key = uri.getPath().substr(1);
    }

    boost::to_upper(name);
    if (name == "COS")
        storage_name = "COSN";
    else
        storage_name = name;
    return true;
}

bool URI::checkRemoteHostFilter(const RemoteHostFilter & filter, bool throw_on_error) const
{
    Poco::URI endpoint_uri(endpoint);
    if (filter.isBucketAllowed(endpoint_uri.getHost(), endpoint_uri.getPort(), bucket))
        return true;

    return filter.checkURL(uri, throw_on_error);
}

void URI::addRegionToURI(std::string_view region)
{
    if (auto pos = endpoint.find(".amazonaws.com"); pos != std::string::npos)
    {
        endpoint.insert(pos, fmt::format(".{}", region));

        auto authority = uri.getAuthority();
        authority.insert(authority.find(".amazonaws.com"), fmt::format(".{}", region));
        uri.setAuthority(authority);
    }
}

void URI::validateBucket(const String & bucket, const Poco::URI & uri)
{
    /// S3 specification requires at least 3 and at most 63 characters in bucket name.
    /// https://docs.aws.amazon.com/awscloudtrail/latest/userguide/cloudtrail-s3-bucket-naming-requirements.html
    if (bucket.length() < 3 || bucket.length() > 63)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Bucket name length is out of bounds in virtual hosted style S3 URI: {}{}",
            maskedQuotedString(bucket),
            !uri.empty() ? " (" + maskedURIString(uri) + ")" : "");
}

void URI::validateGCSBucket(const String & bucket, const Poco::URI & uri)
{
    /// https://cloud.google.com/storage/docs/buckets#naming
    bool valid = bucket.length() >= 3 && bucket.length() <= 222 && (bucket.length() <= 63 || bucket.contains('.'));
    for (size_t begin = 0; valid && begin <= bucket.length();)
    {
        size_t end = bucket.find('.', begin);
        if (end == String::npos)
            end = bucket.length();
        valid = end - begin <= 63;
        begin = end + 1;
    }

    if (!valid)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Bucket name length is out of bounds in GCS URI: {}{}",
            maskedQuotedString(bucket),
            !uri.empty() ? " (" + maskedURIString(uri) + ")" : "");
}

void URI::validateKey(const String & key, const Poco::URI & uri)
{
    auto onError = [&]()
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid S3 key: {}{}",
            maskedQuotedString(key),
            !uri.empty() ? " (" + maskedURIString(uri) + ")" : "");
    };


    // this shouldn't happen ever because the regex should not catch this
    if (key.size() == 1 && key[0] == '/')
    {
       onError();
    }

    // the current regex impl allows something like "bucket-name/////".
    // bucket: bucket-name
    // key: ////
    // throw exception in case such thing is found
    for (size_t i = 1; i < key.size(); i++)
    {
        if (key[i - 1] == '/' && key[i] == '/')
        {
            onError();
        }
    }
}

std::string expandRegionToAmazonPath(const std::string & region_or_fips_variant)
{
    /// The FIPS variant of a region (`fips-us-east-1` or `us-east-1-fips`) selects the FIPS endpoint of that region.
    const auto [region, is_fips_region] = AWS::splitFIPSRegion(region_or_fips_variant);

    /// The pseudo-region of a client that has no region of its own: the global endpoint.
    /// It has no FIPS variant, so the FIPS endpoint of `us-east-1` is used instead.
    if (region == "aws-global")
        return is_fips_region ? "https://s3-fips.us-east-1.amazonaws.com" : "https://s3.amazonaws.com";

    return fmt::format("https://{}.{}.{}", is_fips_region ? "s3-fips" : "s3", region, AWS::getDNSSuffixOfRegion(region));
}

}

}

#endif
