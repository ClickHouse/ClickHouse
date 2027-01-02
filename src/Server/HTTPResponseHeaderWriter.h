#pragma once

#include <map>
#include <optional>
#include <string>
#include <base/types.h>
#include <Common/HTTPFieldLess.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Util/AbstractConfiguration.h>

namespace DB
{

using HTTPResponseHeaders = std::map<String, String, HTTPFieldLess>;
using HTTPResponseHeaderSetup = std::optional<HTTPResponseHeaders>;

/// Reads the headers configured as the children of `key`; a header named twice in any letter case is an error.
HTTPResponseHeaders parseHTTPResponseHeadersSection(const Poco::Util::AbstractConfiguration & config, const String & key);

HTTPResponseHeaderSetup parseHTTPResponseHeaders(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix);

HTTPResponseHeaders parseHTTPResponseHeaders(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, const std::string & default_content_type);

HTTPResponseHeaders parseHTTPResponseHeaders(const std::string & default_content_type);

/// `Content-Length` or `Transfer-Encoding`, in any case, which the server sets itself.
bool isHTTPFramingHeader(const String & name);

/// Sets a configured header, except `Content-Length` and `Transfer-Encoding`: the server frames the body itself,
/// and a configured value would contradict the body it sends.
void setConfiguredHTTPResponseHeader(Poco::Net::HTTPResponse & response, const String & name, const String & value);

void applyHTTPResponseHeaders(Poco::Net::HTTPResponse & response, const HTTPResponseHeaderSetup & setup);

void applyHTTPResponseHeaders(Poco::Net::HTTPResponse & response, const HTTPResponseHeaders & setup);

HTTPResponseHeaders parseHTTPResponseHeadersWithCommons(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const HTTPResponseHeaders & common_headers);

HTTPResponseHeaders parseHTTPResponseHeadersWithCommons(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const std::string & default_content_type,
    const HTTPResponseHeaders & common_headers);

}
