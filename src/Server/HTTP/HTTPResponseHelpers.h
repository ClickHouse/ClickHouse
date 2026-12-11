#pragma once

#include <IO/CompressionMethod.h>
#include <Server/HTTP/HTTPResponse.h>
#include <Server/HTTP/HTTPServerRequest.h>
#include <Server/HTTP/WriteBufferFromHTTPServerResponse.h>
#include <base/defines.h>

#include <Poco/String.h>
#include <Poco/StringTokenizer.h>

#include <memory>


namespace DB
{

/// Holds an HTTP response buffer optionally wrapped with a compression
/// layer. Write to get(); finalize get(). The compression layer (if any)
/// will be flushed and the inner buffer finalized automatically.
struct ResponseOutput
{
    std::unique_ptr<WriteBufferFromHTTPServerResponse> response_holder;
    std::unique_ptr<WriteBuffer> compression_holder;

    explicit ResponseOutput(std::unique_ptr<WriteBufferFromHTTPServerResponse> && buf)
        : response_holder(std::move(buf))
    {
    }

    void setCompressedOut(std::unique_ptr<WriteBuffer> && buf)
    {
        chassert(response_holder);
        chassert(!compression_holder);
        compression_holder = std::move(buf);
    }

    [[nodiscard]] WriteBuffer * get() const
    {
        if (compression_holder)
            return compression_holder.get();
        return response_holder.get();
    }
};

/// Advertise that the response varies by the given request header field, merging with
/// any `Vary` value that may already be present (e.g. from configured response headers).
inline void addVaryField(HTTPResponse & response, const String & field)
{
    if (!response.has("Vary"))
    {
        response.set("Vary", field);
        return;
    }

    const String & existing = response.get("Vary");

    /// The value is a comma-separated list of field names. Compare whole tokens
    /// case-insensitively so that e.g. an already configured "X-Accept-Encoding-Debug"
    /// does not pass for "Accept-Encoding". A "*" member already means the response
    /// varies on everything, so there is nothing to add either.
    Poco::StringTokenizer tokens(existing, ",", Poco::StringTokenizer::TOK_TRIM | Poco::StringTokenizer::TOK_IGNORE_EMPTY);
    for (const auto & token : tokens)
    {
        if (token == "*" || Poco::icompare(token, field) == 0)
            return;
    }

    /// A present but empty (or all-whitespace) value is replaced rather than appended to.
    if (tokens.count() == 0)
    {
        response.set("Vary", field);
        return;
    }

    response.set("Vary", existing + ", " + field);
}

/// The level of the transport-level compression of an HTTP response: the one negotiated by the
/// `Accept-Encoding` request header and reported in `Content-Encoding` (see `enable_http_compression`).
///
/// `http_zlib_compression_level` is for the zlib-based methods only. Other methods have their own ranges
/// and meanings of levels (e.g. level 12 is valid for zlib with `libdeflate`, but not for `xz`),
/// so they use a fixed moderate level that is valid for all of them.
///
/// `output_format_compression_level` is deliberately not used here: it is the level of a query result
/// written as a compressed file (`INTO OUTFILE`, the `file` or `s3` table functions, the `compression`
/// setting of the HTTP interface), and not of the transport.
inline int getContentEncodingCompressionLevel(CompressionMethod method, Int64 http_zlib_compression_level)
{
    if (method == CompressionMethod::Gzip || method == CompressionMethod::Zlib)
        return static_cast<int>(http_zlib_compression_level);
    return 3;
}

/// Create a write buffer for an HTTP response, optionally wrapped with
/// compression negotiated from the request's Accept-Encoding header.
///
/// If skip_compression is true (e.g. the response is already compressed),
/// or if Content-Encoding is already set on the response, no compression
/// is applied regardless of the Accept-Encoding header.
inline ResponseOutput responseWriteBuffer(const HTTPServerRequest & request, HTTPServerResponse & response)
{
    ResponseOutput result(std::make_unique<WriteBufferFromHTTPServerResponse>(
        response, request.getMethod() == HTTPRequest::HTTP_HEAD));

    // In case response already has encoding set, then return response raw.
    if (response.has("Content-Encoding"))
        return result;

    /// The representation is content-negotiated on Accept-Encoding, so a shared cache in front of
    /// the server must key on that header to avoid serving one client's variant to another. Emit
    /// this even when we end up not compressing, because the uncompressed variant is still selected
    /// based on Accept-Encoding.
    addVaryField(response, "Accept-Encoding");

    String accept_encoding = request.get("Accept-Encoding", "");
    if (accept_encoding.empty())
        return result;

    CompressionMethod method = chooseHTTPCompressionMethod(accept_encoding);
    if (method == CompressionMethod::None)
        return result;

    response.set("Content-Encoding", toContentEncodingName(method));
    /// HTTP `Content-Encoding: snappy` is standardized to use the snappy framing format.
    /// `SnappyMode::Framed` is a no-op for all other compression methods.
    result.setCompressedOut(wrapWriteBufferWithCompressionMethod(
        result.response_holder.get(), method, 1, 0, SnappyMode::Framed));

    return result;
}

}
