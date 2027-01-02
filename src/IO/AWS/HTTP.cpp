#include <IO/AWS/HTTP.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <IO/ReadBufferFromString.h>
#include <Common/Hex.h>

#include <Poco/String.h>
#include <Poco/URI.h>

#include <algorithm>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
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

String normalizeEncodedURIComponent(std::string_view value)
{
    String res;
    res.reserve(value.size());
    for (size_t i = 0; i < value.size(); ++i)
    {
        if (value[i] == '+')
        {
            res += '+';
        }
        else if (value[i] == '%' && i + 2 < value.size() && isHexDigit(value[i + 1]) && isHexDigit(value[i + 2]))
        {
            char c = static_cast<char>(unhex2(value.data() + i + 1));
            appendEncoded(res, std::string_view(&c, 1));
            i += 2;
        }
        else
        {
            appendEncoded(res, value.substr(i, 1));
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

bool isValidHost(std::string_view host)
{
    if (host.starts_with('['))
        return host.ends_with(']') && host.size() > 2
            && std::ranges::all_of(host.substr(1, host.size() - 2), [](char c) { return isHexDigit(c) || c == ':' || c == '.'; });

    /// A name with the dot of the root at its end is a valid name.
    if (host.ends_with('.'))
        host.remove_suffix(1);

    if (host.empty() || host.size() > 255)
        return false;
    while (true)
    {
        size_t dot = host.find('.');
        if (!isValidDNSLabel(host.substr(0, dot)))
            return false;
        if (dot == std::string_view::npos)
            return true;
        host.remove_prefix(dot + 1);
    }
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

std::string_view getDNSSuffixOfRegion(std::string_view region)
{
    struct Partition
    {
        std::string_view region_prefix;
        std::string_view dns_suffix;
    };

    /// The partitions of AWS other than the commercial one (which includes AWS GovCloud).
    static constexpr Partition partitions[] =
    {
        {"cn-", "amazonaws.com.cn"},
        {"eusc-", "amazonaws.eu"},
        {"us-iso-", "c2s.ic.gov"},
        {"us-isob-", "sc2s.sgov.gov"},
        {"us-isof-", "csp.hci.ic.gov"},
        {"eu-isoe-", "cloud.adc-e.uk"},
    };

    for (const auto & partition : partitions)
        if (region.starts_with(partition.region_prefix))
            return partition.dns_suffix;
    return "amazonaws.com";
}

String getRegionalEndpoint(std::string_view service, std::string_view region_or_fips_variant)
{
    const auto [region, is_fips_region] = splitFIPSRegion(region_or_fips_variant);

    /// The region becomes a label of the host of the endpoint.
    if (!isValidDNSLabel(region))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid name of an AWS region: '{}'", region_or_fips_variant);

    return fmt::format("https://{}{}.{}.{}", service, is_fips_region ? "-fips" : "", region, getDNSSuffixOfRegion(region));
}

void checkCustomEndpoint(std::string_view service_title, std::string_view endpoint, std::string_view region_or_fips_variant)
{
    if (splitFIPSRegion(region_or_fips_variant).second)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A custom endpoint of {} ({}) cannot be used with the FIPS endpoints, which are asked for by the FIPS region ({})",
            service_title, endpoint, region_or_fips_variant);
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

    /// The path and the query string of the endpoint are kept as they are: a service behind a proxy
    /// can be routed by them, such as `https://proxy/glue/?tenant=demo`. The AWS SDK kept them too.
    path = encodePath(uri.getPath());
    if (path.empty())
        path = "/";

    query.clear();
    for (std::string_view rest = uri.getRawQuery(); !rest.empty();)
    {
        size_t ampersand = rest.find('&');
        std::string_view parameter = rest.substr(0, ampersand);
        if (!parameter.empty())
        {
            query.addEncoded(parameter);
        }
        if (ampersand == std::string_view::npos)
            break;
        rest.remove_prefix(ampersand + 1);
    }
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

std::optional<String> & HTTPQuery::operator[](const String & name)
{
    auto [first, last] = parameters.equal_range(name);
    if (first == last)
        return parameters.emplace_hint(last, name, HTTPQueryParameter{})->second.value;
    parameters.erase(std::next(first), last);
    /// The value is going to be set by the caller: it is encoded in the usual way then.
    first->second.encoded_name.clear();
    first->second.encoded_value.reset();
    return first->second.value;
}

void HTTPQuery::add(String name, std::optional<String> value)
{
    /// The new value goes after the other values of the name.
    HTTPQueryParameter parameter;
    parameter.value = std::move(value);
    parameters.emplace(std::move(name), std::move(parameter));
}

void HTTPQuery::addEncoded(std::string_view parameter)
{
    HTTPQueryParameter res;
    size_t equals = parameter.find('=');
    std::string_view name = parameter.substr(0, equals);
    res.encoded_name = normalizeEncodedURIComponent(name);
    if (equals != std::string_view::npos)
    {
        std::string_view value = parameter.substr(equals + 1);
        res.value = decodeURIComponent(value);
        res.encoded_value = normalizeEncodedURIComponent(value);
    }

    /// A parameter with an empty name, such as `=x`, has nothing to keep: it is encoded in the usual way.
    if (res.encoded_name.empty())
        res.encoded_value.reset();

    parameters.emplace(decodeURIComponent(name), std::move(res));
}

const std::optional<String> & HTTPQuery::at(const String & name) const
{
    auto it = parameters.find(name);
    if (it == parameters.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No parameter {} in the query", name);
    return it->second.value;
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
    for (const auto & [name, parameter] : query)
    {
        res += res.empty() ? '?' : '&';
        if (parameter.isEncoded())
        {
            res += parameter.encoded_name;
            if (parameter.encoded_value)
            {
                res += '=';
                res += *parameter.encoded_value;
            }
        }
        else
        {
            appendEncoded(res, name);
            if (parameter.value)
            {
                res += '=';
                appendEncoded(res, *parameter.value);
            }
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
