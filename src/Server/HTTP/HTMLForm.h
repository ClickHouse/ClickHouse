#pragma once

#include <IO/PeekableReadBuffer.h>
#include <IO/ReadHelpers.h>

#include <boost/noncopyable.hpp>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/NameValueCollection.h>
#include <Poco/Net/PartSource.h>
#include <Poco/URI.h>

namespace DB
{

struct Settings;

class HTMLForm : public Poco::Net::NameValueCollection, private boost::noncopyable
{
public:
    class PartHandler;

    enum Options
    {
        OPT_USE_CONTENT_LENGTH = 0x01,  /// don't use Chunked Transfer-Encoding for multipart requests.
    };

    /// Creates an empty HTMLForm and sets the
    /// encoding to "application/x-www-form-urlencoded".
    explicit HTMLForm(const Settings & settings);

    /// Creates an empty HTMLForm that uses the given encoding.
    /// Encoding must be either "application/x-www-form-urlencoded" (which is the default) or "multipart/form-data".
    explicit HTMLForm(const Settings & settings, const std::string & encoding);

    /// Creates a HTMLForm from the given HTTP request.
    /// Uploaded files are passed to the given PartHandler.
    HTMLForm(const Settings & settings, const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody, PartHandler & handler);

    /// Creates a HTMLForm from the given HTTP request.
    /// Uploaded files are silently discarded.
    HTMLForm(const Settings & settings, const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody);

    /// Creates a HTMLForm from the given HTTP request.
    /// The request must be a GET request and the form data must be in the query string (URL encoded).
    /// For POST requests, you must use one of the constructors taking an additional input stream for the request body.
    explicit HTMLForm(const Settings & settings, const Poco::Net::HTTPRequest & request);

    explicit HTMLForm(const Settings & settings, const Poco::URI & uri);

    template <typename T>
    T getParsed(const std::string & key, T default_value)
    {
        auto it = find(key);
        return (it != end()) ? DB::parse<T>(it->second) : default_value;
    }

    template <typename T>
    T getParsedLast(const std::string & key, T default_value)
    {
        auto it = findLast(key);
        return (it != end()) ? DB::parse<T>(it->second) : default_value;
    }

    /// Reads the form data from the given HTTP request.
    /// Uploaded files are passed to the given PartHandler.
    void load(const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody, PartHandler & handler);

    /// Reads the form data from the given HTTP request.
    /// Uploaded files are silently discarded.
    void load(const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody);

    /// Reads only the body of the given HTTP request, keeping the fields that are already in the form.
    /// Unlike `load`, the URL query string is not re-parsed: it was parsed before authentication (the name
    /// of the user is one of its parameters) and re-validated against the authenticated user's limits by
    /// `checkFieldLimits`, which exempts the parameters that select the session. Re-parsing it here would
    /// apply the user's limits to those exempt parameters as well, and only after the named session has
    /// already been acquired.
    /// Uploaded files are passed to the given PartHandler.
    void loadBody(const Poco::Net::HTTPRequest & request, ReadBuffer & requestBody, PartHandler & handler);

    /// Reads the URL-encoded form data from the given input stream.
    /// Note that read() does not clear the form before reading the new values.
    void read(ReadBuffer & in);

    /// Set the limits used while reading the form data: the limit on the size of the content of
    /// a multipart/form-data part (`http_max_multipart_form_data_size`), the limits on the
    /// number of form fields and on a field name/value size (`http_max_fields`,
    /// `http_max_field_name_size`, `http_max_field_value_size`) and the limit on the size of a
    /// boundary or header line of a multipart/form-data body (`http_max_request_header_size`).
    /// The multipart parser reads part content line by line to detect boundary lines, so content
    /// with no CRLF would otherwise be accumulated in memory in full, regardless of any limit
    /// imposed on the part size by the reader of the part (in particular, while such a reader
    /// only probes whether more data follows after its limit was reached). The multipart parser
    /// therefore bounds a buffered content line by the content size limit. Boundary and header
    /// lines, which are part of the request syntax rather than of the uploaded content, are
    /// bounded by the (larger) `http_max_request_header_size` instead, so that a small content
    /// limit does not reject a valid request whose boundary or `Content-Disposition` line is
    /// longer than the limit.
    /// The constructor initializes the limits from the settings it is given (typically the server
    /// defaults); this method reapplies all of them once the authenticated user's settings are
    /// known, since the request body is parsed after authentication. A zero limit disables the
    /// corresponding check.
    void applyBodyLimits(const Settings & settings);

    /// Re-validates the fields that are already in the form against `http_max_fields`,
    /// `http_max_field_name_size` and `http_max_field_value_size` of the given settings.
    /// The URL query string of an HTTP request has to be parsed before authentication, because the
    /// name of the user is one of its parameters, so it is bounded by the server default settings.
    /// This method re-validates the result once the authenticated user's settings are known, so
    /// that a user whose profile lowers these limits does not have the server act on parameters
    /// that exceed them. Names and values are checked after percent-decoding, i.e. as the server
    /// holds them. A zero `http_max_fields` disables the check of the number of fields.
    /// Returns the number of fields that were checked.
    [[nodiscard]] size_t checkFieldLimits(const Settings & settings) const;

    /// Sets the number of fields that have already been counted against `http_max_fields` outside of
    /// this form (the non-exempt parameters of the URL query string, see `checkFieldLimits`), so that
    /// the body parsers continue counting from it instead of restarting from zero. `http_max_fields`
    /// bounds the number of fields of the whole request, so it must not be possible to send the limit
    /// in the query string and the limit again in the body. `load`, which reads the whole form itself,
    /// resets it. The count may exceed the limit that is in effect when the body is parsed (the
    /// query string is validated against the session's settings, and the request itself may then
    /// select a profile or a setting that lowers the limit); the body parsers then reject any field.
    void carryOverFieldCount(size_t count) { fields_carried_over = count; }

    static const std::string ENCODING_URL; /// "application/x-www-form-urlencoded"
    static const std::string ENCODING_MULTIPART; /// "multipart/form-data"
    static const int UNKNOWN_CONTENT_LENGTH;

protected:
    void readQuery(ReadBuffer & in);
    void readMultipart(ReadBuffer & in, PartHandler & handler);

private:
    /// This buffer provides data line by line to check for boundary line in a convenient way.
    class MultipartReadBuffer;

    struct Part
    {
        std::string name;
        std::unique_ptr<Poco::Net::PartSource> source;
    };

    using PartVec = std::vector<Part>;

    /// See applyBodyLimits. These limits are initialized from the constructor's settings and
    /// reapplied from the authenticated user's settings before the request body is parsed.
    size_t max_request_header_size = 0;
    size_t max_fields_number = 0;
    /// See carryOverFieldCount.
    size_t fields_carried_over = 0;
    size_t max_field_name_size = 0;
    size_t max_field_value_size = 0;
    size_t max_multipart_form_data_size = 0;

    std::string encoding;
    std::string boundary;
    PartVec parts;
};

class HTMLForm::PartHandler
{
public:
    virtual ~PartHandler() = default;
    virtual void handlePart(const Poco::Net::MessageHeader &, ReadBuffer &) = 0;
};

class HTMLForm::MultipartReadBuffer : public ReadBuffer
{
public:
    MultipartReadBuffer(ReadBuffer & in, const std::string & boundary, size_t max_content_size, size_t max_syntax_line_size);

    /// Returns false if last boundary found.
    bool skipToNextBoundary();

    [[nodiscard]] bool isActualEOF() const { return found_last_boundary; }

    /// While a part's content is being consumed, a buffered line is bounded by the content size
    /// limit; while boundary lines and part headers are being scanned, by the structural HTTP
    /// limit. readMultipart toggles this around the consumption of each part's content.
    void setReadingContent(bool value) { reading_content = value; }

private:
    PeekableReadBuffer in;
    const std::string boundary;
    /// The boundary line as it appears while a part's content is being read: the boundary
    /// preceded by the CRLF that, per RFC 2046, belongs to the boundary line.
    const std::string boundary_line;
    /// Maximum size of a buffered content line, 0 means no limit (see HTMLForm::applyBodyLimits).
    /// The boundary line that terminates the part may outgrow this limit; readLine allows that
    /// only while the line keeps matching |boundary_line| followed by what RFC 2046 allows on a
    /// delimiter line (the "--" of the close delimiter and linear whitespace).
    const size_t max_content_line_size;
    /// Maximum size of a buffered boundary or header line, 0 means no limit.
    const size_t max_syntax_line_size;
    bool reading_content = false;
    /// The header parser peeks past the empty line that ends the headers of a part, so the first
    /// line of the content is buffered before readMultipart switches to |reading_content|. These
    /// track where the next line starts, so that such a line is still bounded as content: it is
    /// the line after the empty one, or, for a part without headers, the first line of the part
    /// when it starts with the CRLF of the empty line.
    bool first_line_of_part = false;
    bool previous_line_empty = false;
    bool boundary_hit = true;
    bool found_last_boundary = false;

    /// |content_if_starts_with_crlf|: bound the line as content if it starts with CRLF, even when
    /// not |reading_content|.
    std::string readLine(bool append_crlf, bool content_if_starts_with_crlf = false);

    bool nextImpl() override;
};

}
