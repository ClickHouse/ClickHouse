#include <Server/HTTP/HTMLForm.h>

#include <Core/Settings.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <Server/HTTP/ReadHeaders.h>

#include <Poco/Net/NetException.h>
#include <Poco/UTF8String.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 http_max_fields;
    extern const SettingsUInt64 http_max_field_name_size;
    extern const SettingsUInt64 http_max_field_value_size;
    extern const SettingsUInt64 http_max_multipart_form_data_size;
    extern const SettingsUInt64 http_max_request_header_size;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int LIMIT_EXCEEDED;
}

namespace
{

class NullPartHandler : public HTMLForm::PartHandler
{
public:
    void handlePart(const Poco::Net::MessageHeader &, ReadBuffer &) override {}
};

/// What may follow the boundary on a delimiter line (RFC 2046): the "--" of the close delimiter
/// and then linear whitespace (transport padding). |suffix| is the part of the line after the
/// boundary, without the trailing CRLF. Returns whether the byte at |pos| may be there, given
/// that the preceding bytes may.
bool isValidDelimiterSuffixByte(std::string_view suffix, size_t pos)
{
    const bool close_delimiter = suffix[0] == '-';
    const char c = suffix[pos];
    if (c == '-')
        return pos == 0 || (pos == 1 && close_delimiter);
    if (c == ' ' || c == '\t')
        return !(pos == 1 && close_delimiter);
    return false;
}

/// Whether the whole |suffix| is what may follow the boundary on a delimiter line.
bool isValidDelimiterSuffix(std::string_view suffix)
{
    for (size_t pos = 0; pos < suffix.size(); ++pos)
        if (!isValidDelimiterSuffixByte(suffix, pos))
            return false;

    /// A lone '-' is only the beginning of the "--" of the close delimiter.
    return suffix != "-";
}

/// The boundary delimiter must not appear inside a part as the prefix of a line (RFC 2046), so a
/// line that starts with the boundary but is not a valid delimiter line is malformed input. It is
/// rejected: taking it for a delimiter would silently drop the rest of the line and truncate the
/// part, while taking it for content would make the parser disagree with the ones that take the
/// prefix for a delimiter.
void checkDelimiterSuffix(std::string_view suffix)
{
    if (suffix.ends_with("\r\n"))
        suffix.remove_suffix(2);

    if (!isValidDelimiterSuffix(suffix))
        throw Poco::Net::HTMLFormException(
            "Malformed boundary line in a multipart/form-data message: unexpected data after the boundary");
}

}

[[clang::no_destroy]] const std::string HTMLForm::ENCODING_URL = "application/x-www-form-urlencoded";
const std::string HTMLForm::ENCODING_MULTIPART = "multipart/form-data";
const int HTMLForm::UNKNOWN_CONTENT_LENGTH = -1;


HTMLForm::HTMLForm(const Settings & settings)
    : encoding(ENCODING_URL)
{
    applyBodyLimits(settings);
}


void HTMLForm::applyBodyLimits(const Settings & settings)
{
    /// The structural limit of the multipart parser as well: the boundary and header lines of the
    /// body are parsed after authentication, so they are subject to the user's settings too.
    max_request_header_size = settings[Setting::http_max_request_header_size];
    max_fields_number = settings[Setting::http_max_fields];
    max_field_name_size = settings[Setting::http_max_field_name_size];
    max_field_value_size = settings[Setting::http_max_field_value_size];
    max_multipart_form_data_size = settings[Setting::http_max_multipart_form_data_size];
}


size_t HTMLForm::checkFieldLimits(const Settings & settings) const
{
    const size_t max_fields = settings[Setting::http_max_fields];
    const size_t max_name_size = settings[Setting::http_max_field_name_size];
    const size_t max_value_size = settings[Setting::http_max_field_value_size];

    size_t fields = 0;
    for (const auto & [name, value] : *this)
    {
        /// The limits are checked exactly as in readQuery: a name or a value of the maximum size
        /// is accepted, while the (limit + 1)-th field is not.
        if (max_fields && fields >= max_fields)
            throw Poco::Net::HTMLFormException("Too many form fields");
        if (name.size() > max_name_size)
            throw Poco::Net::HTMLFormException("Field name too long");
        if (value.size() > max_value_size)
            throw Poco::Net::HTMLFormException("Field value too long");
        ++fields;
    }

    return fields;
}


HTMLForm::HTMLForm(const Settings & settings, const std::string & encoding_) : HTMLForm(settings)
{
    encoding = encoding_;
}


HTMLForm::HTMLForm(const Settings & settings, const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody, PartHandler & handler)
    : HTMLForm(settings)
{
    load(request, requestBody, handler);
}


HTMLForm::HTMLForm(const Settings & settings, const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody) : HTMLForm(settings)
{
    load(request, requestBody);
}


HTMLForm::HTMLForm(const Settings & settings, const Poco::Net::HTTPRequest & request) : HTMLForm(settings, Poco::URI(request.getURI()))
{
}

HTMLForm::HTMLForm(const Settings & settings, const Poco::URI & uri) : HTMLForm(settings)
{
    ReadBufferFromString istr(uri.getRawQuery());  // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    readQuery(istr);
}


void HTMLForm::load(const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody, PartHandler & handler)
{
    clear();
    /// The whole form, the query string included, is read here, so nothing is carried over from a previous read.
    fields_carried_over = 0;

    Poco::URI uri(request.getURI());
    std::string_view query = uri.getRawQuery();
    if (!query.empty())
    {
        ReadBufferFromString istr(query);
        readQuery(istr);
    }

    loadBody(request, requestBody, handler);
}


void HTMLForm::loadBody(const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody, PartHandler & handler)
{
    /// The body-carrying methods. SQL-defined HTTP handlers (CREATE HANDLER) accept form bodies over DELETE as
    /// well, matching the set of methods the HTTP layer treats as carrying a body (see `HTTPHandler`).
    if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_POST || request.getMethod() == Poco::Net::HTTPRequest::HTTP_PUT
        || request.getMethod() == Poco::Net::HTTPRequest::HTTP_DELETE)
    {
        std::string media_type;
        NameValueCollection params;
        Poco::Net::MessageHeader::splitParameters(request.getContentType(), media_type, params);
        encoding = media_type;
        if (encoding == ENCODING_MULTIPART)
        {
            /// The boundary comes from the client. Without it, every line starting with `--` would be taken for a boundary line.
            boundary = params.get("boundary", "");
            if (boundary.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `boundary` parameter of the `multipart/form-data` content type is missing or empty");
            readMultipart(requestBody, handler);
        }
        else
        {
            readQuery(requestBody);
        }
    }
}


void HTMLForm::load(const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody)
{
    NullPartHandler nah;
    load(request, requestBody, nah);
}


void HTMLForm::read(ReadBuffer & in)
{
    readQuery(in);
}


void HTMLForm::readQuery(ReadBuffer & in)
{
    /// An empty input carries no field at all - in particular, a body-less request must not
    /// consume a slot of the total field limit shared with the query string.
    if (in.eof())
        return;

    size_t fields = fields_carried_over;
    char ch = 0;
    bool is_first = true;

    while (true)
    {
        /// The carried-over count may already exceed the limit: the query string was validated against
        /// the session's settings, while the request may have lowered the limit since (see
        /// carryOverFieldCount). Fail closed instead of waiting for an equality that never comes.
        if (max_fields_number > 0 && fields >= max_fields_number)
            throw Poco::Net::HTMLFormException("Too many form fields");

        std::string name;
        std::string value;

        while (in.read(ch) && ch != '=' && ch != '&')
        {
            if (ch == '+')
                ch = ' ';
            if (name.size() < max_field_name_size)
                name += ch;
            else
                throw Poco::Net::HTMLFormException("Field name too long");
        }

        if (ch == '=')
        {
            while (in.read(ch) && ch != '&')
            {
                if (ch == '+')
                    ch = ' ';
                if (value.size() < max_field_value_size)
                    value += ch;
                else
                    throw Poco::Net::HTMLFormException("Field value too long");
            }
        }

        // Remove UTF-8 BOM from first name, if present
        if (is_first)
            Poco::UTF8::removeBOM(name);

        std::string decoded_name;
        std::string decoded_value;
        Poco::URI::decode(name, decoded_name);
        Poco::URI::decode(value, decoded_value);
        add(decoded_name, decoded_value);
        ++fields;

        is_first = false;

        if (in.eof())
            break;
    }
}


void HTMLForm::readMultipart(ReadBuffer & in_, PartHandler & handler)
{
    /// `load` rejects a request without a boundary.
    chassert(!boundary.empty());

    size_t fields = fields_carried_over;
    MultipartReadBuffer in(in_, boundary, max_multipart_form_data_size, max_request_header_size);

    if (!in.skipToNextBoundary())
        throw Poco::Net::HTMLFormException("No boundary line found");

    /// Read each part until next boundary (or last boundary)
    while (!in.eof())
    {
        /// `>=`: the carried-over count may already exceed a limit lowered by the request, see readQuery.
        if (max_fields_number && fields >= max_fields_number)
            throw Poco::Net::HTMLFormException("Too many form fields");

        Poco::Net::MessageHeader header;
        readHeaders(header, in, max_fields_number, max_field_name_size, max_field_value_size, max_request_header_size);
        skipToNextLineOrEOF(in);

        NameValueCollection params;
        if (header.has("Content-Disposition"))
        {
            std::string unused;
            Poco::Net::MessageHeader::splitParameters(header.get("Content-Disposition"), unused, params);
        }

        /// The header phase of this part is over; the content of the part (and the boundary line
        /// that terminates it, which is read while the content is still being consumed) is bounded
        /// by the content size limit rather than by the structural HTTP limit.
        in.setReadingContent(true);

        /// The form field name is checked for file parts as well: the name of an external table comes from here.
        if (params.get("name", "").size() > max_field_name_size)
            throw Poco::Net::HTMLFormException("Field name too long");

        if (params.has("filename"))
        {
            handler.handlePart(header, in);
            /// A handler is not obliged to read the whole part: `NullPartHandler` reads nothing, and an input format
            /// such as `One` stops before the end of its data. Skip the rest, so that the next part starts after a boundary.
            in.ignoreAll();
        }
        else
        {
            std::string name = params["name"];
            std::string value;
            char ch = 0;

            while (in.read(ch))
            {
                if (value.size() < max_field_value_size)
                    value += ch;
                else
                    throw Poco::Net::HTMLFormException("Field value too long");
            }

            add(name, value);
        }

        in.setReadingContent(false);

        ++fields;

        /// If we already encountered EOF for the buffer |in|, it's possible that the next symbol is a start of boundary line.
        /// In this case reading the boundary line will reset the EOF state, potentially breaking invariant of EOF idempotency -
        /// if there is such invariant in the first place.
        if (!in.skipToNextBoundary())
            break;
    }

    /// It's important to check, because we could get "fake" EOF and incomplete request if a client suddenly died in the middle.
    if (!in.isActualEOF())
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Unexpected EOF, "
                        "did not find the last boundary while parsing a multipart HTTP request");
}


HTMLForm::MultipartReadBuffer::MultipartReadBuffer(
    ReadBuffer & in_, const std::string & boundary_, size_t max_content_size, size_t max_syntax_line_size_)
    : ReadBuffer(nullptr, 0)
    , in(in_)
    , boundary("--" + boundary_)
    , boundary_line("\r\n--" + boundary_)
    /// A buffered content line carries the configured content limit plus the leading CRLF that
    /// terminates the previous content line of the same part (it belongs to the next line and
    /// turns out to be content when that line is not a boundary line). The boundary line that
    /// ends the part's content may outgrow this limit; readLine allows that only while the line
    /// keeps matching |boundary_line|, so an attacker-chosen long boundary does not weaken the
    /// limit for arbitrary content. 0 disables the limit.
    , max_content_line_size(max_content_size ? max_content_size + 2 : 0)
    , max_syntax_line_size(max_syntax_line_size_)
{
    /// For consistency with |nextImpl()|
    position() = in.position();
}

bool HTMLForm::MultipartReadBuffer::skipToNextBoundary()
{
    if (in.eof())
        return false;

    chassert(boundary_hit);
    chassert(!found_last_boundary);

    boundary_hit = false;
    previous_line_empty = false;

    while (!in.eof())
    {
        auto line = readLine(true);
        if (startsWith(line, boundary))
        {
            checkDelimiterSuffix(std::string_view(line).substr(boundary.size()));

            /// The state of the new part must be initialized before |next| reads ahead its first line:
            /// otherwise the flag would be consumed by the following line instead (e.g. the second header
            /// of the part, which starts with the CRLF of the first one and would be taken for content).
            found_last_boundary = startsWith(line, boundary + "--");
            first_line_of_part = !found_last_boundary;
            set(in.position(), 0);
            next();  /// We need to restrict our buffer to size of next available line.
            return !found_last_boundary;
        }
    }

    return false;
}

std::string HTMLForm::MultipartReadBuffer::readLine(bool append_crlf, bool content_if_starts_with_crlf)
{
    std::string line;
    char ch = 0;
    /// Whether the line is part content; decided once the first two bytes are read.
    bool content = reading_content;

    /// A line is buffered in memory in full, so its size must be bounded; over-limit input is
    /// rejected as soon as the line outgrows the limit instead of being accumulated until the next
    /// CRLF (which an attacker can omit). Part content is bounded by the content size limit
    /// (except for the boundary line that terminates the part, which is read while the content is
    /// still being consumed and may match the boundary beyond the limit), while boundary lines and
    /// part headers are bounded by the (typically larger) structural HTTP limit, so that a small
    /// content limit does not reject a valid request whose boundary or header line is longer than
    /// the limit.
    /// Whether the line was already checked against the structural limit while reading content.
    bool syntax_limit_checked = false;

    auto check_line_size = [this, &line, &syntax_limit_checked, &content]
    {
        if (content)
        {
            /// A line starting with the boundary line "\r\n--<boundary>" terminates the part: it is
            /// request syntax rather than content, so it is bounded by the structural limit even while
            /// it is within the content limit. Whether the line is a boundary line is decided by its
            /// prefix, which does not change as the line grows, so it's enough to check it once, when
            /// the line first outgrows the structural limit.
            if (max_syntax_line_size && !syntax_limit_checked && line.size() > max_syntax_line_size)
            {
                syntax_limit_checked = true;
                bool is_boundary_line = line.size() <= boundary_line.size()
                    ? boundary_line.starts_with(line)
                    : line.starts_with(boundary_line);
                if (is_boundary_line)
                    throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                                    "Too long boundary or header line in a multipart/form-data message. "
                                    "This limit can be tuned by the 'http_max_request_header_size' setting");
            }

            if (!max_content_line_size || line.size() <= max_content_line_size)
                return;

            /// The only line allowed to outgrow the content limit is the boundary line
            /// "\r\n--<boundary>" that terminates the part: it is read while the part's content
            /// is still being consumed and may be longer than a small content limit. Bytes past
            /// the limit are allowed only while the line keeps matching that prefix, so the slack
            /// past the limit is bounded by the actually matched prefix, and an attacker cannot
            /// weaken the limit for arbitrary content by choosing a long boundary.
            /// Past the boundary itself, only what RFC 2046 allows on a delimiter line may follow
            /// (see isValidDelimiterSuffixByte), so that the bytes past the limit are rejected
            /// right away instead of being accumulated up to the structural limit. The complete
            /// line is validated the same way by the boundary recognizers (see checkDelimiterSuffix).
            auto is_valid_delimiter_suffix_byte = [this, &line](size_t pos)
            {
                return isValidDelimiterSuffixByte(std::string_view(line).substr(boundary_line.size()), pos - boundary_line.size());
            };

            bool is_boundary_line_prefix = false;
            if (line.size() == max_content_line_size + 1)
            {
                /// The first byte past the limit: validate the whole line accumulated so far.
                if (line.size() <= boundary_line.size())
                {
                    is_boundary_line_prefix = boundary_line.starts_with(line);
                }
                else
                {
                    is_boundary_line_prefix = line.starts_with(boundary_line);
                    for (size_t pos = boundary_line.size(); is_boundary_line_prefix && pos < line.size(); ++pos)
                        is_boundary_line_prefix = is_valid_delimiter_suffix_byte(pos);
                }
            }
            else
            {
                /// Subsequent bytes: the preceding bytes were validated by the previous calls
                /// (this function is called after every appended byte), so it's enough to check
                /// the byte just appended.
                is_boundary_line_prefix = line.size() > boundary_line.size()
                    ? is_valid_delimiter_suffix_byte(line.size() - 1)
                    : line.back() == boundary_line[line.size() - 1];
            }

            /// A boundary line past the structural limit was already rejected above.
            if (!is_boundary_line_prefix)
                throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                                "Too long line in a multipart/form-data part: it exceeds the maximum size "
                                "of multipart/form-data content. This limit can be tuned by the "
                                "'http_max_multipart_form_data_size' setting");
        }
        else
        {
            if (max_syntax_line_size && line.size() > max_syntax_line_size)
                throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                                "Too long boundary or header line in a multipart/form-data message. "
                                "This limit can be tuned by the 'http_max_request_header_size' setting");
        }
    };

    /// If we don't append CRLF, it means that we may have to prepend CRLF from previous content line, which wasn't the boundary.
    if (in.read(ch))
        line += ch;
    if (in.read(ch))
        line += ch;
    if (append_crlf && line == "\r\n")
        return line;
    if (content_if_starts_with_crlf && line == "\r\n")
        content = true;

    while (!in.eof())
    {
        while (in.read(ch) && ch != '\r')
        {
            line += ch;
            check_line_size();
        }

        if (in.eof()) break;

        chassert(ch == '\r');

        if (in.peek(ch) && ch == '\n')
        {
            in.ignore();
            if (append_crlf) line += "\r\n";
            break;
        }

        line += ch;
        check_line_size();
    }

    return line;
}

bool HTMLForm::MultipartReadBuffer::nextImpl()
{
    if (boundary_hit)
        return false;

    chassert(position() >= in.position());

    in.position() = position();

    /// We expect to start from the first symbol after EOL, so we can put checkpoint
    /// and safely try to read til the next EOL and check for boundary.
    in.setCheckpoint();

    /// FIXME: there is an extra copy because we cannot traverse PeekableBuffer from checkpoint to position()
    ///        since it may store different data parts in different sub-buffers,
    ///        anyway calling makeContinuousMemoryFromCheckpointToPos() will also make an extra copy.
    /// According to RFC2046 the preceding CRLF is a part of boundary line.
    std::string line = readLine(false, first_line_of_part || previous_line_empty);
    first_line_of_part = false;
    previous_line_empty = line == "\r\n";
    boundary_hit = startsWith(line, boundary_line);
    if (boundary_hit)
        checkDelimiterSuffix(std::string_view(line).substr(boundary_line.size()));
    bool has_next = !boundary_hit && !line.empty();

    if (has_next)
        /// If we don't make sure that memory is contiguous then situation may happen, when part of the line is inside internal memory
        /// and other part is inside sub-buffer, thus we'll be unable to setup our working buffer properly.
        in.makeContinuousMemoryFromCheckpointToPos();

    in.rollbackToCheckpoint(true);

    /// Rolling back to checkpoint may change underlying buffers.
    /// Limit readable data to a single line.
    BufferBase::set(in.position(), line.size(), 0);

    return has_next;
}

}
