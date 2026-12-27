#pragma once

#include <Poco/Net/MessageHeader.h>

namespace Poco::Net
{
class HTTPMessage;
class HTTPRequest;
}

namespace DB
{

class ReadBuffer;

void readHeaders(
    Poco::Net::MessageHeader & headers,
    ReadBuffer & in,
    size_t max_fields_number,
    size_t max_name_length,
    size_t max_value_length,
    size_t max_total_size = 0);

/// The limits of `readHTTPRequestHead`, from the `http_max_*` settings.
struct HTTPRequestHeadLimits
{
    size_t max_uri_size = 0;
    size_t max_fields_number = 0;
    size_t max_field_name_size = 0;
    size_t max_field_value_size = 0;
    size_t max_request_header_size = 0;
};

/// Reads the request line and the header fields of an HTTP request (RFC 7230) into `request`.
/// Malformed or oversized input is reported with `Poco::Net::MessageException` (or `Poco::Net::NoMessageException`
/// if `in` is empty), which the server answers with 400 Bad Request.
void readHTTPRequestHead(ReadBuffer & in, Poco::Net::HTTPRequest & request, const HTTPRequestHeadLimits & limits);

/// RFC 9112, section 6: throws `Poco::Net::MessageException` unless the body length of `request` has one meaning,
/// or a proxy in front of the server can split requests differently.
void checkBodyFraming(const Poco::Net::HTTPMessage & request);

}
