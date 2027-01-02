#include <Server/HTTPResponseHeaderWriter.h>
#include <utility>
#include <Common/Exception.h>
#include <Poco/Net/HTTPMessage.h>
#include <Poco/String.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
}

HTTPResponseHeaders parseHTTPResponseHeadersSection(const Poco::Util::AbstractConfiguration & config, const String & key)
{
    HTTPResponseHeaders headers;
    if (!config.has(key))
        return headers;

    Poco::Util::AbstractConfiguration::Keys names;
    config.keys(key, names);
    for (const auto & name : names)
    {
        if (!headers.emplace(name, config.getString(key + "." + name)).second)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                "The header '{}' is set more than once in '{}', header names are case-insensitive", name, key);
    }
    return headers;
}

static HTTPResponseHeaders baseParseHTTPResponseHeaders(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    HTTPResponseHeaders http_response_headers_override
        = parseHTTPResponseHeadersSection(config, config_prefix + ".handler.http_response_headers");
    if (config.has(config_prefix + ".handler.content_type"))
        http_response_headers_override.insert_or_assign(
            Poco::Net::HTTPMessage::CONTENT_TYPE, config.getString(config_prefix + ".handler.content_type"));

    return http_response_headers_override;
}

HTTPResponseHeaderSetup parseHTTPResponseHeaders(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    HTTPResponseHeaders http_response_headers_override = baseParseHTTPResponseHeaders(config, config_prefix);

    if (http_response_headers_override.empty())
        return {};

    return std::move(http_response_headers_override);
}

HTTPResponseHeaders parseHTTPResponseHeaders(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, const std::string & default_content_type)
{
    HTTPResponseHeaders http_response_headers_override = baseParseHTTPResponseHeaders(config, config_prefix);

    if (!http_response_headers_override.contains(Poco::Net::HTTPMessage::CONTENT_TYPE))
        http_response_headers_override[Poco::Net::HTTPMessage::CONTENT_TYPE] = default_content_type;

    return http_response_headers_override;
}

HTTPResponseHeaders parseHTTPResponseHeaders(const std::string & default_content_type)
{
    return {{{Poco::Net::HTTPMessage::CONTENT_TYPE, default_content_type}}};
}

bool isHTTPFramingHeader(const String & name)
{
    return Poco::icompare(name, Poco::Net::HTTPMessage::CONTENT_LENGTH) == 0
        || Poco::icompare(name, Poco::Net::HTTPMessage::TRANSFER_ENCODING) == 0;
}

void setConfiguredHTTPResponseHeader(Poco::Net::HTTPResponse & response, const String & name, const String & value)
{
    if (!isHTTPFramingHeader(name))
        response.set(name, value);
}

void applyHTTPResponseHeaders(Poco::Net::HTTPResponse & response, const HTTPResponseHeaderSetup & setup)
{
    if (setup)
        for (const auto & [header_name, header_value] : *setup)
            setConfiguredHTTPResponseHeader(response, header_name, header_value);
}

void applyHTTPResponseHeaders(Poco::Net::HTTPResponse & response, const HTTPResponseHeaders & setup)
{
    for (const auto & [header_name, header_value] : setup)
        setConfiguredHTTPResponseHeader(response, header_name, header_value);
}

HTTPResponseHeaders parseHTTPResponseHeadersWithCommons(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const std::string & default_content_type,
    const HTTPResponseHeaders & common_headers)
{
    auto headers = parseHTTPResponseHeaders(config, config_prefix, default_content_type);
    headers.insert(common_headers.begin(), common_headers.end());
    return headers;
}

HTTPResponseHeaders parseHTTPResponseHeadersWithCommons(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const HTTPResponseHeaders & common_headers)
{
    auto headers = parseHTTPResponseHeaders(config, config_prefix).value_or(HTTPResponseHeaders{});
    headers.insert(common_headers.begin(), common_headers.end());
    return headers;
}

}
