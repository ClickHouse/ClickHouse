#include "config.h"

#if USE_AVRO && USE_SSL && USE_AWS_S3

#include <Databases/DataLake/AWSV4Signer.h>

#include <Common/Exception.h>
#include <IO/AWS/HTTP.h>
#include <IO/AWS/Signer.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/String.h>

#include <utility>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}
}

namespace DataLake
{
namespace
{

DB::AWS::HTTPMethod mapPocoMethodToAWS(const String & method)
{
    using Poco::Net::HTTPRequest;

    static const std::pair<String, DB::AWS::HTTPMethod> supported_methods[] = {
        {HTTPRequest::HTTP_GET, DB::AWS::HTTPMethod::Get},
        {HTTPRequest::HTTP_POST, DB::AWS::HTTPMethod::Post},
        {HTTPRequest::HTTP_PUT, DB::AWS::HTTPMethod::Put},
        {HTTPRequest::HTTP_DELETE, DB::AWS::HTTPMethod::Delete},
        {HTTPRequest::HTTP_HEAD, DB::AWS::HTTPMethod::Head},
        {HTTPRequest::HTTP_PATCH, DB::AWS::HTTPMethod::Patch},
    };

    for (const auto & [poco_method, aws_method] : supported_methods)
        if (method == poco_method)
            return aws_method;

    throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Unsupported HTTP method for AWS SigV4 signing: {}", method);
}

/// The path of the request as the service takes it for the signature: without empty segments.
/// The path stays percent-encoded as it is in the URL: the signature encodes it once more,
/// because the service does not decode the path before it verifies the signature.
String normalizePath(std::string_view path)
{
    String res;
    res.reserve(path.size() + 1);

    while (!path.empty())
    {
        size_t slash = path.find('/');
        std::string_view segment = path.substr(0, slash);
        if (!segment.empty())
        {
            res += '/';
            res += segment;
        }
        if (slash == std::string_view::npos)
            break;
        path.remove_prefix(slash + 1);
        /// A slash at the end of the path is a part of it.
        if (path.empty())
            res += '/';
    }

    if (res.empty())
        res = "/";
    return res;
}

/// The parameters of a query string as it is in the URL: `name=value` pairs separated by `&`, percent-encoded.
void parseQueryString(std::string_view query_string, std::map<String, std::optional<String>> & query)
{
    while (!query_string.empty())
    {
        size_t ampersand = query_string.find('&');
        std::string_view parameter = query_string.substr(0, ampersand);

        if (!parameter.empty())
        {
            size_t equals = parameter.find('=');
            String name = DB::AWS::decodeURIComponent(parameter.substr(0, equals));
            String value = equals == std::string_view::npos ? String{} : DB::AWS::decodeURIComponent(parameter.substr(equals + 1));
            query[std::move(name)] = std::move(value);
        }

        if (ampersand == std::string_view::npos)
            break;
        query_string.remove_prefix(ampersand + 1);
    }
}

}

void signRequestWithAWSV4(
    const String & method,
    const Poco::URI & uri,
    const DB::HTTPHeaderEntries & extra_headers,
    const String & payload,
    const DB::AWS::Credentials & credentials,
    const String & region,
    const String & service,
    DB::HTTPHeaderEntries & out_headers)
{
    /// This request is never sent: it only carries what the signature is calculated from.
    /// The request itself is sent by `ReadWriteBufferFromHTTP` with the same URI, headers and payload.
    DB::AWS::HTTPRequest request;
    request.method = mapPocoMethodToAWS(method);

    request.scheme = uri.getScheme();
    request.host = uri.getHost();
    if (request.host.contains(':') && !request.host.starts_with('['))
        request.host = "[" + request.host + "]";
    /// The `Host` header has the port only if it is not the default one of the scheme.
    const UInt16 default_port = request.scheme == "http" ? 80 : 443;
    request.port = uri.getPort() == default_port ? 0 : uri.getPort();

    /// The path and the query string are taken as they are in the URL, where they are percent-encoded already:
    /// the URI may be created with its own encoding disabled, to keep names like `foo%2Fbar` intact.
    const String url = uri.toString();
    std::string_view rest = url;
    if (size_t scheme_end = rest.find("://"); scheme_end != std::string_view::npos)
        rest.remove_prefix(scheme_end + 3);

    std::string_view query_string;
    if (size_t question_mark = rest.find('?'); question_mark != std::string_view::npos)
    {
        query_string = rest.substr(question_mark + 1);
        rest = rest.substr(0, question_mark);
    }

    size_t path_start = rest.find('/');
    request.path = normalizePath(path_start == std::string_view::npos ? std::string_view{} : rest.substr(path_start));
    parseQueryString(query_string, request.query);

    for (const auto & h : extra_headers)
    {
        if (Poco::icompare(h.name, "authorization") == 0)
            continue;
        request.setHeader(h.name, String(std::string_view(h.value)));
    }

    if (!payload.empty())
        request.setBody(payload);

    DB::AWS::SigningParameters params;
    params.region = region;
    params.service = service;
    /// The service gets the hash of the payload in the `x-amz-content-sha256` header, and the header is signed.
    params.sign_payload = true;
    params.add_content_sha256_header = true;

    DB::AWS::signRequest(request, credentials, params);

    /// A request is not signed if there are no credentials.
    if (request.getHeader("authorization").empty())
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "AWS credentials are missing or incomplete; cannot sign S3 Tables REST request");

    out_headers.clear();
    for (const auto & [key, value] : request.headers)
    {
        if (key == "host")
            continue;
        out_headers.emplace_back(key, value);
    }
}

}

#endif
