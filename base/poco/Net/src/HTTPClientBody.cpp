//
// HTTPClientBody.cpp
//
// Library: Net
// Package: HTTPClient
// Module:  HTTPClientBody
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/HTTPClientBody.h"
#include "Poco/Net/NetException.h"
#include "Poco/NumberFormatter.h"
#include "Poco/NumberParser.h"
#include <algorithm>
#include <string>


namespace Poco {
namespace Net {


namespace
{
	/// The data hooks and the throttlers of a session are asked once for every piece that is sent.
	constexpr std::size_t MAX_SEND_SIZE = 1024 * 1024;

	/// The socket interface takes the length of a read as an `int`.
	constexpr std::size_t MAX_RECEIVE_SIZE = 1024 * 1024 * 1024;

	constexpr std::size_t MAX_CHUNK_LENGTH_LINE = 4096;
}


//
// HTTPRequestBodyWriter
//


HTTPRequestBodyWriter::HTTPRequestBodyWriter(HTTPClientSession& session, const HTTPClientSession::BodyInfo& body):
	_session(session),
	_encoding(body.encoding),
	_length(body.content_length)
{
}


void HTTPRequestBodyWriter::send(const char* buffer, std::size_t length)
{
	while (length > 0)
	{
		const std::size_t size = std::min(length, MAX_SEND_SIZE);
		_session.writeAllRaw(buffer, static_cast<std::streamsize>(size));
		buffer += size;
		length -= size;
	}
}


void HTTPRequestBodyWriter::write(const char* buffer, std::size_t length)
{
	if (length == 0)
		return;

	switch (_encoding)
	{
	case HTTPClientSession::BodyEncoding::NoBody:
		throw MessageException("Write to an HTTP request without a body");

	case HTTPClientSession::BodyEncoding::ContentLength:
		if (_count + length > _length)
			throw MessageException("Write past Content-Length");
		send(buffer, length);
		break;

	case HTTPClientSession::BodyEncoding::UntilEOF:
		send(buffer, length);
		break;

	case HTTPClientSession::BodyEncoding::Chunked:
		for (std::size_t offset = 0; offset < length;)
		{
			/// The chunk leaves with one write.
			const std::size_t size = std::min(length - offset, MAX_SEND_SIZE);
			_chunk.clear();
			NumberFormatter::appendHex(_chunk, static_cast<Poco::UInt64>(size));
			_chunk.append("\r\n", 2);
			_chunk.append(buffer + offset, size);
			_chunk.append("\r\n", 2);
			_session.writeAllRaw(_chunk.data(), static_cast<std::streamsize>(_chunk.size()));
			offset += size;
		}
		break;
	}

	_count += length;
}


void HTTPRequestBodyWriter::finish()
{
	switch (_encoding)
	{
	case HTTPClientSession::BodyEncoding::NoBody:
		break;

	case HTTPClientSession::BodyEncoding::ContentLength:
		_session.setRequestBodyComplete(_count == _length);
		break;

	case HTTPClientSession::BodyEncoding::Chunked:
		_session.writeAllRaw("0\r\n\r\n", 5);
		_session.setRequestBodyComplete(true);
		break;

	case HTTPClientSession::BodyEncoding::UntilEOF:
		/// The server waits for more of the body until the sending side is shut down, so the request
		/// stays incomplete, and the connection is not for another request.
		if (!_session.getKeepAlive())
			_session.socket().shutdownSend();
		break;
	}
}


//
// HTTPResponseBodyReader
//


HTTPResponseBodyReader::HTTPResponseBodyReader(HTTPClientSession& session, const HTTPClientSession::BodyInfo& body):
	_session(session),
	_encoding(body.encoding),
	_length(body.content_length)
{
	/// Nothing is left to read, so the response is complete without a read.
	if (_encoding == HTTPClientSession::BodyEncoding::NoBody
		|| (_encoding == HTTPClientSession::BodyEncoding::ContentLength && _length == 0))
		setComplete();
}


std::size_t HTTPResponseBodyReader::read(char* buffer, std::size_t length)
{
	if (length == 0)
		return 0;
	length = std::min(length, MAX_RECEIVE_SIZE);

	switch (_encoding)
	{
	case HTTPClientSession::BodyEncoding::NoBody:
		return 0;

	case HTTPClientSession::BodyEncoding::ContentLength:
	{
		if (_count >= _length)
			return 0;
		const int n = _session.readRaw(buffer, static_cast<std::streamsize>(std::min<Poco::UInt64>(length, _length - _count)));
		if (n <= 0)
			throw MessageException("Unexpected EOF");
		_count += n;
		if (_count == _length)
			setComplete();
		return static_cast<std::size_t>(n);
	}

	case HTTPClientSession::BodyEncoding::Chunked:
		return readChunked(buffer, length);

	case HTTPClientSession::BodyEncoding::UntilEOF:
	{
		const int n = _session.readRaw(buffer, static_cast<std::streamsize>(length));
		return n > 0 ? static_cast<std::size_t>(n) : 0;
	}
	}

	return 0;
}


std::size_t HTTPResponseBodyReader::readChunked(char* buffer, std::size_t length)
{
	if (_lastChunk)
		return 0;

	if (_chunk == 0)
	{
		_chunk = readChunkLength();
		if (_chunk == 0)
		{
			/// The last chunk. Trailers are not supported.
			skipCRLF();
			_lastChunk = true;
			setComplete();
			return 0;
		}
	}

	const int n = _session.readRaw(buffer, static_cast<std::streamsize>(std::min<Poco::UInt64>(length, _chunk)));
	if (n <= 0)
		throw MessageException("Unexpected EOF");
	_chunk -= n;
	if (_chunk == 0)
		skipCRLF();
	return static_cast<std::size_t>(n);
}


Poco::UInt64 HTTPResponseBodyReader::readChunkLength()
{
	static const int eof = std::char_traits<char>::eof();

	std::string line;
	while (line.size() < MAX_CHUNK_LENGTH_LINE)
	{
		const int c = _session.getCharRaw();
		if (c == eof)
			throw MessageException("Unexpected EOF");
		line += static_cast<char>(c);
		if (c == '\n')
			break;
	}

	const std::size_t n = line.size();
	if (n >= 2 && line[n - 2] == '\r' && line[n - 1] == '\n')
		line.resize(n - 2);
	else
		throw MessageException("Malformed chunked encoding");

	/// Chunk extensions are not interpreted.
	if (std::size_t pos = line.find(';'); pos != std::string::npos)
		line.resize(pos);

	unsigned chunkLength = 0;
	if (!NumberParser::tryParseHex(line, chunkLength))
		throw MessageException("Invalid chunk length");
	return chunkLength;
}


void HTTPResponseBodyReader::skipCRLF()
{
	static const int eof = std::char_traits<char>::eof();

	const int c1 = _session.getCharRaw();
	if (c1 == eof)
		throw MessageException("Unexpected EOF");
	const int c2 = _session.getCharRaw();
	if (c2 == eof)
		throw MessageException("Unexpected EOF");
	if (c1 != '\r' || c2 != '\n')
		throw MessageException("Malformed chunked encoding");
}


void HTTPResponseBodyReader::setComplete()
{
	_complete = true;
	_session.setResponseBodyComplete(true);
}


} } // namespace Poco::Net
