#include <Server/HTTP/ReadHeaders.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <Common/StringUtils.h>

#include <Poco/Net/HTTPMessage.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/NetException.h>
#include <Poco/NumberParser.h>
#include <Poco/String.h>

#include <algorithm>

namespace DB
{

namespace
{

bool isControlOrDeleteASCII(char c)
{
    return isControlASCII(c) || c == 0x7F;
}

/// RFC 9110 OWS is SP or HTAB; `skipWhitespaceIfAny` and `Poco::trimRightInPlace` also take `\f` and `\v`.
void skipOptionalWhitespace(ReadBuffer & in)
{
    while (!in.eof() && (*in.position() == ' ' || *in.position() == '\t'))
        ++in.position();
}

void trimOptionalWhitespaceRight(std::string & value)
{
    value.erase(value.find_last_not_of(" \t") + 1);
}

void assertCRLF(ReadBuffer & in)
{
    if (!checkChar('\r', in) || !checkChar('\n', in))
        throw Poco::Net::MessageException("No CRLF found");
}

/// The words of the request line are separated by SP or HTAB (RFC 9112, section 3): a proxy may end the line at a CR or LF.
void skipRequestLineSeparator(char separator, ReadBuffer & in)
{
    if (separator != ' ' && separator != '\t')
        throw Poco::Net::MessageException("HTTP request line is invalid");
    skipOptionalWhitespace(in);
}

}

void readHeaders(
    Poco::Net::MessageHeader & headers,
    ReadBuffer & in,
    size_t max_fields_number,
    size_t max_name_length,
    size_t max_value_length,
    size_t max_total_size)
{
    char ch = 0;  // silence uninitialized warning from gcc-*
    std::string name;
    std::string value;

    name.reserve(32);
    value.reserve(64);

    size_t fields = 0;
    size_t total_size = 0;

    while (true)
    {
        if (fields > max_fields_number)
            throw Poco::Net::MessageException("Too many header fields");

        name.clear();
        value.clear();

        /// Field name
        while (in.peek(ch) && ch != ':' && !Poco::Ascii::isSpace(ch) && name.size() <= max_name_length)
        {
            name += ch;
            in.ignore();
        }

        if (in.eof())
            throw Poco::Net::MessageException("Field is invalid");

        if (name.empty())
        {
            if (ch == '\r')
                /// Start of the empty-line delimiter
                break;
            if (ch == ':')
                throw Poco::Net::MessageException("Field name is empty");
        }
        else
        {
            if (name.size() > max_name_length)
                throw Poco::Net::MessageException("Field name is too long");
            if (std::any_of(name.begin(), name.end(), isControlOrDeleteASCII))
                throw Poco::Net::MessageException("Field name contains a control character");
            if (ch != ':')
                throw Poco::Net::MessageException(fmt::format("Field name is invalid or no colon found: \"{}\"", name));
        }

        in.ignore();

        /// The fields that frame the body are stored as received, so that they are judged as a proxy in front of the server reads them.
        const bool is_framing_field = Poco::icompare(name, Poco::Net::HTTPMessage::CONTENT_LENGTH) == 0
            || Poco::icompare(name, Poco::Net::HTTPMessage::TRANSFER_ENCODING) == 0;

        if (is_framing_field)
            skipOptionalWhitespace(in);
        else
            skipWhitespaceIfAny(in, true);

        if (in.eof())
            throw Poco::Net::MessageException("Field is invalid");

        /// Field value - folded values not supported.
        while (in.peek(ch) && ch != '\r' && ch != '\n' && value.size() <= max_value_length)
        {
            value += ch;
            in.ignore();
        }

        if (in.eof())
            throw Poco::Net::MessageException("Field is invalid");

        if (value.size() > max_value_length)
            throw Poco::Net::MessageException("Field value is too long");

        total_size += name.size() + value.size();
        if (max_total_size && total_size > max_total_size)
            throw Poco::Net::MessageException("Total request header size is too large");

        assertCRLF(in);

        std::string decoded_value;
        if (is_framing_field)
        {
            trimOptionalWhitespaceRight(value);
            decoded_value = value;
        }
        else
        {
            Poco::trimRightInPlace(value);
            decoded_value = Poco::Net::MessageHeader::decodeWord(value);
        }
        /// RFC 2047 decoding can produce bytes that are forbidden in a field value (RFC 9110, section 5.5),
        /// e.g. `=0D=0A` would become a line break that splits the header when it is written out again.
        if (decoded_value.find_first_of(std::string_view("\r\n\0", 3)) != std::string::npos)
            throw Poco::Net::MessageException(fmt::format("Value of field \"{}\" contains CR, LF or NUL", name));
        headers.add(name, decoded_value);
        ++fields;
    }
}


void readHTTPRequestHead(ReadBuffer & in, Poco::Net::HTTPRequest & request, const HTTPRequestHeadLimits & limits)
{
    static constexpr size_t max_method_length = 32;
    static constexpr size_t max_version_length = 8;

    char ch = 0;
    std::string method;
    std::string uri;
    std::string version;

    method.reserve(16);
    uri.reserve(64);
    version.reserve(16);

    if (in.eof())
        throw Poco::Net::NoMessageException();

    /// RFC 9112, section 2.2: empty lines before the request line are ignored, but a bare CR or LF is not an empty line.
    while (checkChar('\r', in))
        if (!checkChar('\n', in))
            throw Poco::Net::MessageException("No CRLF found");

    skipOptionalWhitespace(in);

    if (in.eof())
        throw Poco::Net::MessageException("No HTTP request header");

    while (in.read(ch) && !Poco::Ascii::isSpace(ch) && method.size() <= max_method_length)
        method += ch;

    if (method.size() > max_method_length)
        throw Poco::Net::MessageException("HTTP request method invalid or too long");

    skipRequestLineSeparator(ch, in);

    while (in.read(ch) && !Poco::Ascii::isSpace(ch) && uri.size() <= limits.max_uri_size)
        uri += ch;

    if (uri.size() > limits.max_uri_size)
        throw Poco::Net::MessageException("HTTP request URI invalid or too long");

    skipRequestLineSeparator(ch, in);

    while (in.peek(ch) && !Poco::Ascii::isSpace(ch) && version.size() <= max_version_length)
    {
        version += ch;
        in.ignore();
    }

    if (version.size() > max_version_length)
        throw Poco::Net::MessageException(fmt::format("Invalid HTTP version string: {}", version));

    assertCRLF(in);

    readHeaders(
        request, in, limits.max_fields_number, limits.max_field_name_size, limits.max_field_value_size, limits.max_request_header_size);

    assertCRLF(in);

    /// `readHeaders` reads a line that starts with whitespace as a field with an empty name. Folding is valid in the headers
    /// of a multipart part, but not in a request (RFC 9112, section 5.2), where a proxy may read it as a field of its own.
    for (const auto & field : request)
        if (field.first.empty())
            throw Poco::Net::MessageException("Field line starts with whitespace");

    request.setMethod(method);
    request.setURI(uri);
    request.setVersion(version);
}

void checkBodyFraming(const Poco::Net::HTTPMessage & request)
{
    size_t content_length_fields = 0;
    size_t transfer_encoding_fields = 0;
    for (const auto & [name, value] : request)
    {
        if (Poco::icompare(name, Poco::Net::HTTPMessage::CONTENT_LENGTH) == 0)
        {
            ++content_length_fields;
            Poco::Int64 length = 0;
            if (value.empty() || !std::all_of(value.begin(), value.end(), isNumericASCII)
                || !Poco::NumberParser::tryParse64(value, length))
                throw Poco::Net::MessageException("Content-Length is not a decimal number");
        }
        else if (Poco::icompare(name, Poco::Net::HTTPMessage::TRANSFER_ENCODING) == 0)
        {
            ++transfer_encoding_fields;
            if (Poco::icompare(value, Poco::Net::HTTPMessage::CHUNKED_TRANSFER_ENCODING) != 0)
                throw Poco::Net::MessageException("Transfer-Encoding other than chunked is not supported");
        }
    }

    if (content_length_fields > 1)
        throw Poco::Net::MessageException("Request has more than one Content-Length header");
    if (transfer_encoding_fields > 1)
        throw Poco::Net::MessageException("Request has more than one Transfer-Encoding header");
    if (content_length_fields && transfer_encoding_fields)
        throw Poco::Net::MessageException("Request has both Content-Length and Transfer-Encoding headers");
    if (transfer_encoding_fields && request.getVersion() != Poco::Net::HTTPMessage::HTTP_1_1)
        throw Poco::Net::MessageException("Transfer-Encoding is only allowed in an HTTP/1.1 request");
}

}
