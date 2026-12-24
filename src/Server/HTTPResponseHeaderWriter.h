#pragma once

#include <optional>
#include <string>
#include <unordered_map>
#include <base/types.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Util/AbstractConfiguration.h>

namespace DB
{

using HTTPResponseHeaderSetup = std::optional<std::unordered_map<String, String>>;

HTTPResponseHeaderSetup parseHTTPResponseHeaders(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix);

std::unordered_map<String, String> parseHTTPResponseHeaders(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, const std::string & default_content_type);

std::unordered_map<String, String> parseHTTPResponseHeaders(const std::string & default_content_type);

/// `Content-Length` or `Transfer-Encoding`, in any case, which the server sets itself.
bool isHTTPFramingHeader(const String & name);

/// Sets a configured header, except `Content-Length` and `Transfer-Encoding`: the server frames the body itself,
/// and a configured value would contradict the body it sends.
void setConfiguredHTTPResponseHeader(Poco::Net::HTTPResponse & response, const String & name, const String & value);

void applyHTTPResponseHeaders(Poco::Net::HTTPResponse & response, const HTTPResponseHeaderSetup & setup);

void applyHTTPResponseHeaders(Poco::Net::HTTPResponse & response, const std::unordered_map<String, String> & setup);

std::unordered_map<String, String> parseHTTPResponseHeadersWithCommons(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const std::unordered_map<String, String> & common_headers);

std::unordered_map<String, String> parseHTTPResponseHeadersWithCommons(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const std::string & default_content_type,
    const std::unordered_map<String, String> & common_headers);

}
