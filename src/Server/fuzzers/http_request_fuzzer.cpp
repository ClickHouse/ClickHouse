#include <Core/Settings.h>
#include <IO/HTTPChunkedReadBuffer.h>
#include <IO/LimitReadBuffer.h>
#include <IO/NullWriteBuffer.h>
#include <IO/copyData.h>
#include <Interpreters/ClientInfo.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/ReadHeaders.h>
#include <Server/fuzzers/PiecewiseReadBuffer.h>
#include <Common/Base64.h>
#include <Common/Exception.h>

#include <Poco/Exception.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/MessageHeader.h>
#include <Poco/String.h>


/** Feeds arbitrary bytes to the code that parses an HTTP request before the user is authenticated,
  * in the order the server runs it: the request line and the header fields (`readHTTPRequestHead`, with the RFC 2047
  * decoding of the values in `Poco::Net::MessageHeader::decodeWord`), the check of the fields that frame the body
  * (`checkBodyFraming`), the form of the URI query (`Poco::URI` and
  * `HTMLForm`), the client info taken from the headers (`X-Forwarded-For`), the credentials of the `Authorization`
  * header (`Poco::Net::HTTPBasicCredentials`), the parameters of `Content-Type`, and the framing of the body
  * (`HTTPChunkedReadBuffer` or `Content-Length`), which is read to the end.
  *
  * The first byte of the input is the size of the pieces the bytes arrive in (0 means all at once), as with a socket.
  */

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 http_max_uri_size;
    extern const SettingsUInt64 http_max_fields;
    extern const SettingsUInt64 http_max_field_name_size;
    extern const SettingsUInt64 http_max_field_value_size;
    extern const SettingsUInt64 http_max_request_header_size;
}
}

using namespace DB;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 1)
        return 0;

    /// The defaults of the server, so that the fuzzer sees the limits the server enforces.
    static const Settings settings;
    static const HTTPRequestHeadLimits limits{
        .max_uri_size = settings[Setting::http_max_uri_size],
        .max_fields_number = settings[Setting::http_max_fields],
        .max_field_name_size = settings[Setting::http_max_field_name_size],
        .max_field_value_size = settings[Setting::http_max_field_value_size],
        .max_request_header_size = settings[Setting::http_max_request_header_size],
    };

    /// The server allows chunks of up to 100 GiB. A smaller limit keeps the fuzzer from allocating
    /// a lot of memory when a chunk header declares a large size that the input does not have.
    static constexpr size_t max_chunk_size = 1 << 20;

    const size_t piece_size = data[0] == 0 ? size : data[0];
    auto in = std::make_unique<PiecewiseReadBuffer>(reinterpret_cast<const char *>(data + 1), size - 1, piece_size);

    try
    {
        Poco::Net::HTTPRequest request;
        readHTTPRequestHead(*in, request, limits);
        checkBodyFraming(request);

        /// `HTTPHandler::handleRequest`: the form of the URI query.
        HTMLForm params(settings, request);

        /// `authenticateUserByHTTP`: the client info and the credentials.
        ClientInfo client_info;
        client_info.setFromHTTPRequest(request);
        (void)client_info.getLastForwardedFor();

        if (request.hasCredentials())
        {
            std::string scheme;
            std::string auth_info;
            request.getCredentials(scheme, auth_info);
            if (Poco::icompare(scheme, "Basic") == 0)
            {
                Poco::Net::HTTPBasicCredentials credentials(auth_info);
                (void)credentials.getUsername();
            }
            else if (Poco::icompare(scheme, "Negotiate") == 0)
            {
                (void)base64Decode(auth_info);
            }
        }

        {
            std::string media_type;
            Poco::Net::NameValueCollection content_type_params;
            Poco::Net::MessageHeader::splitParameters(request.getContentType(), media_type, content_type_params);
        }

        /// The framing of the body, as set up by the constructor of `HTTPServerRequest`.
        std::unique_ptr<ReadBuffer> body;
        if (request.getChunkedTransferEncoding())
        {
            body = std::make_unique<HTTPChunkedReadBuffer>(std::move(in), max_chunk_size);
        }
        else if (request.hasContentLength())
        {
            const size_t content_length = request.getContentLength();
            body = std::make_unique<LimitReadBuffer>(
                std::move(in), LimitReadBuffer::Settings{.read_no_less = content_length, .read_no_more = content_length});
        }
        else if (
            request.getMethod() != Poco::Net::HTTPRequest::HTTP_GET && request.getMethod() != Poco::Net::HTTPRequest::HTTP_HEAD
            && request.getMethod() != Poco::Net::HTTPRequest::HTTP_DELETE)
        {
            body = std::move(in);
        }

        if (body)
        {
            NullWriteBuffer null;
            copyData(*body, null);
            null.finalize();
        }
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: a malformed request is rejected.
    {
    }
    catch (const Poco::Exception &) // NOLINT(bugprone-empty-catch) Ok: the server answers 400 to these, as `readHeaders` and `Poco::URI` report errors with them.
    {
    }

    return 0;
}
