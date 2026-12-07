#include <IO/AWS/HTTP.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <IO/ReadBufferFromString.h>
#include <Common/Hex.h>

#include <Poco/String.h>
#include <Poco/URI.h>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DB::AWS
{

namespace
{

const String empty_string;

bool isUnreserved(char c)
{
    return isAlphaNumericASCII(c) || c == '-' || c == '.' || c == '_' || c == '~';
}

void appendEncoded(String & res, std::string_view value)
{
    for (char c : value)
    {
        if (isUnreserved(c))
        {
            res += c;
        }
        else
        {
            res += '%';
            res += hexDigitUppercase(static_cast<unsigned char>(c) >> 4);
            res += hexDigitUppercase(static_cast<unsigned char>(c) & 0xF);
        }
    }
}

}

std::string_view toString(HTTPMethod method)
{
    switch (method)
    {
        case HTTPMethod::Get: return "GET";
        case HTTPMethod::Post: return "POST";
        case HTTPMethod::Delete: return "DELETE";
        case HTTPMethod::Put: return "PUT";
        case HTTPMethod::Head: return "HEAD";
        case HTTPMethod::Patch: return "PATCH";
    }
    UNREACHABLE();
}

String encodeURIComponent(std::string_view value)
{
    String res;
    res.reserve(value.size());
    appendEncoded(res, value);
    return res;
}

String encodePath(std::string_view path)
{
    String res;
    res.reserve(path.size());
    while (true)
    {
        size_t slash = path.find('/');
        appendEncoded(res, path.substr(0, slash));
        if (slash == std::string_view::npos)
            break;
        res += '/';
        path.remove_prefix(slash + 1);
    }
    return res;
}

String decodeURIComponent(std::string_view value)
{
    String res;
    res.reserve(value.size());
    for (size_t i = 0; i < value.size(); ++i)
    {
        if (value[i] == '%' && i + 2 < value.size() && isHexDigit(value[i + 1]) && isHexDigit(value[i + 2]))
        {
            res += static_cast<char>(unhex2(value.data() + i + 1));
            i += 2;
        }
        else
        {
            res += value[i];
        }
    }
    return res;
}

String getHostOfURL(std::string_view url)
{
    if (size_t pos = url.find("://"); pos != std::string_view::npos)
        url.remove_prefix(pos + 3);

    /// The colons of an IPv6 address are inside the brackets, and the port is after them.
    if (url.starts_with('['))
    {
        if (size_t end = url.find(']'); end != std::string_view::npos)
            return String(url.substr(0, end + 1));
        return String(url.substr(0, url.find_first_of("/?")));
    }

    return String(url.substr(0, url.find_first_of("/:?")));
}

bool isValidDNSLabel(std::string_view label)
{
    if (label.empty() || label.size() > 63)
        return false;
    if (!isAlphaNumericASCII(label.front()) || !isAlphaNumericASCII(label.back()))
        return false;
    for (char c : label)
        if (!isAlphaNumericASCII(c) && c != '-')
            return false;
    return true;
}

std::pair<std::string_view, bool> splitFIPSRegion(std::string_view region)
{
    static constexpr std::string_view prefix = "fips-";
    static constexpr std::string_view suffix = "-fips";

    if (region.starts_with(prefix))
        return {region.substr(prefix.size()), true};
    if (region.ends_with(suffix))
        return {region.substr(0, region.size() - suffix.size()), true};
    return {region, false};
}

void HTTPRequest::setEndpoint(const String & endpoint)
{
    Poco::URI uri(endpoint);
    if (uri.getScheme() != "http" && uri.getScheme() != "https")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported scheme in the endpoint {}", endpoint);
    if (uri.getHost().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No host in the endpoint {}", endpoint);

    scheme = uri.getScheme();
    host = uri.getHost();
    if (host.contains(':') && !host.starts_with('['))
        host = "[" + host + "]";

    UInt16 default_port = scheme == "https" ? 443 : 80;
    port = uri.getPort() == default_port ? 0 : uri.getPort();

    path = encodePath(uri.getPath());
    while (path.ends_with('/'))
        path.pop_back();
    if (path.empty())
        path = "/";
}

void HTTPRequest::setHeader(std::string_view name, String value)
{
    headers[Poco::toLower(String(name))] = std::move(value);
}

bool HTTPRequest::hasHeader(std::string_view name) const
{
    return headers.contains(Poco::toLower(String(name)));
}

const String & HTTPRequest::getHeader(std::string_view name) const
{
    auto it = headers.find(Poco::toLower(String(name)));
    return it == headers.end() ? empty_string : it->second;
}

void HTTPRequest::removeHeader(std::string_view name)
{
    headers.erase(Poco::toLower(String(name)));
}

void HTTPRequest::setBody(String data)
{
    body_size = data.size();
    body = std::make_shared<ReadBufferFromOwnString>(std::move(data));
}

void HTTPRequest::setContentLength()
{
    if (body)
        headers["content-length"] = std::to_string(body_size);
    else if (method == HTTPMethod::Put || method == HTTPMethod::Post)
        headers["content-length"] = "0";
    else
        headers.erase("content-length");
}

String HTTPRequest::getAuthority() const
{
    if (port == 0)
        return host;
    return host + ":" + std::to_string(port);
}

String HTTPRequest::getQueryString() const
{
    String res;
    for (const auto & [name, value] : query)
    {
        res += res.empty() ? '?' : '&';
        appendEncoded(res, name);
        if (value)
        {
            res += '=';
            appendEncoded(res, *value);
        }
    }
    return res;
}

String HTTPRequest::getTarget() const
{
    return path + getQueryString();
}

String HTTPRequest::getURL() const
{
    return scheme + "://" + getAuthority() + getTarget();
}

}

#endif
