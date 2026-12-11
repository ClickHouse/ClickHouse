//
// HTTPClientSession.cpp
//
// Library: Net
// Package: HTTPClient
// Module:  HTTPClientSession
//
// Copyright (c) 2005-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/HTTPClientSession.h"
#include "Poco/Net/HTTPSessionInstantiator.h"
#include "Poco/Net/HTTPRequest.h"
#include "Poco/Net/HTTPResponse.h"
#include "Poco/Net/HTTPHeaderStream.h"
#include "Poco/Net/HTTPStream.h"
#include "Poco/Net/HTTPFixedLengthStream.h"
#include "Poco/Net/HTTPChunkedStream.h"
#include "Poco/Net/HTTPBasicCredentials.h"
#include "Poco/Net/NetException.h"
#include "Poco/NumberFormatter.h"
#include "Poco/CountingStream.h"
#include "Poco/RegularExpression.h"
#include "Poco/Stopwatch.h"
#include <Poco/Exception.h>
#include <sstream>


using Poco::NumberFormatter;
using Poco::IllegalStateException;


namespace Poco {
namespace Net {


HTTPClientSession::ProxyConfig HTTPClientSession::_globalProxyConfig;
const double HTTPClientSession::_defaultKeepAliveReliabilityLevel = 0.9;


HTTPClientSession::HTTPClientSession():
	_port(HTTPSession::HTTP_PORT),
	_proxyConfig(_globalProxyConfig),
	_keepAliveTimeout(DEFAULT_KEEP_ALIVE_TIMEOUT, 0),
	_reconnect(false),
	_mustReconnect(false),
	_expectResponseBody(false),
	_responseReceived(false)
{
	_proxySessionFactory.registerProtocol("http", new HTTPSessionInstantiator);
}


HTTPClientSession::HTTPClientSession(const StreamSocket& socket):
	HTTPSession(socket),
	_port(HTTPSession::HTTP_PORT),
	_proxyConfig(_globalProxyConfig),
	_keepAliveTimeout(DEFAULT_KEEP_ALIVE_TIMEOUT, 0),
	_reconnect(false),
	_mustReconnect(false),
	_expectResponseBody(false),
	_responseReceived(false)
{
	_proxySessionFactory.registerProtocol("http", new HTTPSessionInstantiator);
}


HTTPClientSession::HTTPClientSession(const SocketAddress& address):
	_host(address.host().toString()),
	_port(address.port()),
	_proxyConfig(_globalProxyConfig),
	_keepAliveTimeout(DEFAULT_KEEP_ALIVE_TIMEOUT, 0),
	_reconnect(false),
	_mustReconnect(false),
	_expectResponseBody(false),
	_responseReceived(false)
{
	_proxySessionFactory.registerProtocol("http", new HTTPSessionInstantiator);
}


HTTPClientSession::HTTPClientSession(const std::string& host, Poco::UInt16 port):
	_host(host),
	_port(port),
	_proxyConfig(_globalProxyConfig),
	_keepAliveTimeout(DEFAULT_KEEP_ALIVE_TIMEOUT, 0),
	_reconnect(false),
	_mustReconnect(false),
	_expectResponseBody(false),
	_responseReceived(false)
{
	_proxySessionFactory.registerProtocol("http", new HTTPSessionInstantiator);
}


HTTPClientSession::HTTPClientSession(const std::string& host, Poco::UInt16 port, const ProxyConfig& proxyConfig):
	_host(host),
	_port(port),
	_proxyConfig(proxyConfig),
	_keepAliveTimeout(DEFAULT_KEEP_ALIVE_TIMEOUT, 0),
	_reconnect(false),
	_mustReconnect(false),
	_expectResponseBody(false),
	_responseReceived(false)
{
	_proxySessionFactory.registerProtocol("http", new HTTPSessionInstantiator);
}


HTTPClientSession::~HTTPClientSession()
{
	_proxySessionFactory.unregisterProtocol("http");
}


void HTTPClientSession::setHost(const std::string& host)
{
	if (!connected())
		_host = host;
	else
		throw IllegalStateException("Cannot set the host for an already connected session");
}


void HTTPClientSession::setPort(Poco::UInt16 port)
{
	if (!connected())
		_port = port;
	else
		throw IllegalStateException("Cannot set the port number for an already connected session");
}


void HTTPClientSession::setProxy(const std::string& host, Poco::UInt16 port, const std::string& protocol, bool tunnel)
{
	if (protocol != "http" && protocol != "https")
		throw IllegalStateException("Protocol must be either http or https");

	if (!connected())
	{
		_proxyConfig.host = host;
		_proxyConfig.port = port;
		_proxyConfig.protocol = protocol;
		_proxyConfig.tunnel = tunnel;
	}
	else throw IllegalStateException("Cannot set the proxy host, port and protocol for an already connected session");
}


void HTTPClientSession::setProxyHost(const std::string& host)
{
	if (!connected())
		_proxyConfig.host = host;
	else
		throw IllegalStateException("Cannot set the proxy host for an already connected session");
}


void HTTPClientSession::setProxyPort(Poco::UInt16 port)
{
	if (!connected())
		_proxyConfig.port = port;
	else
		throw IllegalStateException("Cannot set the proxy port number for an already connected session");
}


void HTTPClientSession::setProxyProtocol(const std::string& protocol)
{
	if (protocol != "http" && protocol != "https")
		throw IllegalStateException("Protocol must be either http or https");

	if (!connected())
		_proxyConfig.protocol = protocol;
	else
		throw IllegalStateException("Cannot set the proxy port number for an already connected session");
}


void HTTPClientSession::setProxyTunnel(bool tunnel)
{
	if (!connected())
		_proxyConfig.tunnel = tunnel;
	else
		throw IllegalStateException("Cannot set the proxy tunnel for an already connected session");
}


void HTTPClientSession::setProxyCredentials(const std::string& username, const std::string& password)
{
	_proxyConfig.username = username;
	_proxyConfig.password.assign(password.begin(), password.end());
}


void HTTPClientSession::setProxyUsername(const std::string& username)
{
	_proxyConfig.username = username;
}


void HTTPClientSession::setProxyPassword(const std::string& password)
{
	_proxyConfig.password.assign(password.begin(), password.end());
}


void HTTPClientSession::setProxyConfig(const ProxyConfig& config)
{
	_proxyConfig = config;
}


void HTTPClientSession::setGlobalProxyConfig(const ProxyConfig& config)
{
	_globalProxyConfig = config;
}


void HTTPClientSession::setKeepAliveTimeout(const Poco::Timespan& timeout)
{
    if (connected())
    {
        throw Poco::IllegalStateException("cannot change keep alive timeout on initiated connection, "
                                          "That value is managed privately after connection is established.");
    }
    _keepAliveTimeout = timeout;
}


void HTTPClientSession::setKeepAliveMaxRequests(int max_requests)
{
    if (connected())
    {
        throw Poco::IllegalStateException("cannot change keep alive max requests on initiated connection, "
                                          "That value is managed privately after connection is established.");
    }
    _keepAliveMaxRequests = max_requests;
}


void HTTPClientSession::setKeepAliveRequest(int request)
{
    _keepAliveCurrentRequest = request;
}



void HTTPClientSession::setLastRequest(Poco::Timestamp time)
{
    if (connected())
    {
        throw Poco::IllegalStateException("cannot change last request on initiated connection, "
                                          "That value is managed privately after connection is established.");
    }
    _lastRequest = time;
}


namespace
{

/// Whether a message body handed out as an `std::iostream` by `sendRequest`/`receiveResponse` was
/// transferred to the end. A body that ends with the connection (HTTPStreamBuf) is never considered
/// complete: there is no way to tell the end of it from a truncated transfer, so the connection
/// must not be reused.
bool isBodyStreamComplete(std::ostream * stream)
{
	if (auto * fixed_length_stream = dynamic_cast<HTTPFixedLengthOutputStream *>(stream))
		return fixed_length_stream->isComplete();
	if (auto * chunked_stream = dynamic_cast<HTTPChunkedOutputStream *>(stream))
		return chunked_stream->isComplete();
	return false;
}

bool isBodyStreamComplete(std::istream * stream)
{
	if (auto * fixed_length_stream = dynamic_cast<HTTPFixedLengthInputStream *>(stream))
		return fixed_length_stream->isComplete();
	if (auto * chunked_stream = dynamic_cast<HTTPChunkedInputStream *>(stream))
		return chunked_stream->isComplete();
	return false;
}

}


std::ostream& HTTPClientSession::sendRequest(HTTPRequest& request, uint64_t * connect_time, uint64_t * first_byte_time)
{
	_pRequestStream = 0;
    _pResponseStream = 0;
	clearException();
	_responseReceived = false;
	_responseParser.reset(HTTPHeaderLimits{});
	/// A new exchange starts: nothing of it has been transferred yet. The flags are only
	/// consulted while there is no body stream to inspect (see isRequestBodyComplete), but they
	/// must not keep the value left by a previous exchange on this session.
	_requestBodyComplete = false;
	_responseBodyComplete = false;

    _keepAliveCurrentRequest += 1;

	bool keepAlive = getKeepAlive();
	if (((connected() && !keepAlive) || mustReconnect()) && !_host.empty())
	{
		close();
		_mustReconnect = false;
	}
    Stopwatch first_byte_watch;
	try
	{
		if (!connected())
			reconnect(connect_time);
        if (!request.has(HTTPMessage::CONNECTION))
            request.setKeepAlive(keepAlive);
        if (keepAlive && !request.getSuppressKeepAliveHeader() && !request.has(HTTPMessage::CONNECTION_KEEP_ALIVE)
            && _keepAliveTimeout.totalSeconds() > 0)
            request.setKeepAliveTimeout(_keepAliveTimeout.totalSeconds(), _keepAliveMaxRequests);
		if (!request.has(HTTPRequest::HOST) && !_host.empty())
            request.setHost(_host, _port, originScheme());
		if (!_proxyConfig.host.empty() && !bypassProxy())
		{
			request.setURI(proxyRequestPrefix() + request.getURI());
			proxyAuthenticate(request);
		}
		_reconnect = keepAlive;
		_expectResponseBody = request.getMethod() != HTTPRequest::HTTP_HEAD;
		const std::string& method = request.getMethod();
        first_byte_watch.restart();
		if (request.getChunkedTransferEncoding())
		{
			HTTPHeaderOutputStream hos(*this);
			request.write(hos);
			/// flush header to make sure that it is sent before the body
			/// if flash is delayed until d-tor of HTTPHeaderOutputStream, then possible exception is muted and lost
			hos.flush();
			_pRequestStream = new HTTPChunkedOutputStream(*this);
		}
		else if (request.hasContentLength())
		{
			Poco::CountingOutputStream cs;
			request.write(cs);
			_pRequestStream = new HTTPFixedLengthOutputStream(*this, request.getContentLength64() + cs.chars());
			request.write(*_pRequestStream);
		}
		else if ((method != HTTPRequest::HTTP_PUT && method != HTTPRequest::HTTP_POST && method != HTTPRequest::HTTP_PATCH) || request.has(HTTPRequest::UPGRADE))
		{
			Poco::CountingOutputStream cs;
			request.write(cs);
			_pRequestStream = new HTTPFixedLengthOutputStream(*this, cs.chars());
			request.write(*_pRequestStream);
		}
		else
		{
			_pRequestStream = new HTTPOutputStream(*this);
			request.write(*_pRequestStream);
		}
        if (first_byte_time)
            *first_byte_time = first_byte_watch.elapsed();
		_lastRequest.update();
		return *_pRequestStream;
	}
	catch (Exception&)
	{
        if (first_byte_time)
            *first_byte_time = first_byte_watch.elapsed();
		close();
		throw;
	}
}


HTTPClientSession::BodyInfo HTTPClientSession::sendRequestHeaders(HTTPRequest& request, uint64_t * connect_time, uint64_t * first_byte_time)
{
	/// Keep in sync with sendRequest() above: this is the same method without the iostream layer.

	/// Waiting for `100 Continue` is only possible through `peekResponse`, which needs the request
	/// body stream that this method does not create.
	if (request.getExpectContinue())
		throw Poco::NotImplementedException("Expect: 100-continue is not supported by HTTPClientSession::sendRequestHeaders");

	_pRequestStream = 0;
	_pResponseStream = 0;
	clearException();
	_responseReceived = false;
	_requestBodyComplete = false;
	_responseBodyComplete = false;
	_responseParser.reset(HTTPHeaderLimits{});

	_keepAliveCurrentRequest += 1;

	bool keepAlive = getKeepAlive();
	if (((connected() && !keepAlive) || mustReconnect()) && !_host.empty())
	{
		close();
		_mustReconnect = false;
	}
	Stopwatch first_byte_watch;
	try
	{
		if (!connected())
			reconnect(connect_time);
		if (!request.has(HTTPMessage::CONNECTION))
			request.setKeepAlive(keepAlive);
		if (keepAlive && !request.getSuppressKeepAliveHeader() && !request.has(HTTPMessage::CONNECTION_KEEP_ALIVE)
			&& _keepAliveTimeout.totalSeconds() > 0)
			request.setKeepAliveTimeout(_keepAliveTimeout.totalSeconds(), _keepAliveMaxRequests);
		if (!request.has(HTTPRequest::HOST) && !_host.empty())
            request.setHost(_host, _port, originScheme());
		if (!_proxyConfig.host.empty() && !bypassProxy())
		{
			request.setURI(proxyRequestPrefix() + request.getURI());
			proxyAuthenticate(request);
		}
		_reconnect = keepAlive;
		_expectResponseBody = request.getMethod() != HTTPRequest::HTTP_HEAD;
		const std::string& method = request.getMethod();

		BodyInfo body;
		if (request.getChunkedTransferEncoding())
		{
			body.encoding = BodyEncoding::Chunked;
		}
		else if (request.hasContentLength())
		{
			body.encoding = BodyEncoding::ContentLength;
			body.content_length = static_cast<Poco::UInt64>(request.getContentLength64());
		}
		else if ((method != HTTPRequest::HTTP_PUT && method != HTTPRequest::HTTP_POST && method != HTTPRequest::HTTP_PATCH) || request.has(HTTPRequest::UPGRADE))
		{
			body.encoding = BodyEncoding::NoBody;
		}
		else
		{
			body.encoding = BodyEncoding::UntilEOF;
		}

		first_byte_watch.restart();

		std::string header;
		request.write(header);
		writeAllRaw(header.data(), static_cast<std::streamsize>(header.size()));

		if (first_byte_time)
			*first_byte_time = first_byte_watch.elapsed();
		_lastRequest.update();
		_requestBodyComplete = body.encoding == BodyEncoding::NoBody;
		return body;
	}
	catch (Exception&)
	{
		if (first_byte_time)
			*first_byte_time = first_byte_watch.elapsed();
		close();
		throw;
	}
}


HTTPClientSession::BodyInfo HTTPClientSession::onResponseHeadersReceived(const HTTPResponse& response)
{
	/// Keep in sync with the second half of receiveResponse() above.

	/// Behind an interim `1xx` response, the final response to the request is still on the wire,
	/// and the next request on the connection would read it. The parsers skip interim responses,
	/// so this is only a guard: the connection is closed and `_responseBodyComplete` stays false.
	if (response.getStatus() < 200)
	{
		close();
		throw IllegalStateException("The HTTP response " + std::to_string(response.getStatus())
			+ (response.getStatus() < 100 ? " has an invalid status" : " is not final"));
	}

	_responseReceived = true;

	_mustReconnect = getKeepAlive() && !response.getKeepAlive();

	if (!_mustReconnect)
	{
		/// when server sends its keep alive timeout, client has to follow that value
		auto timeout = response.getKeepAliveTimeout();
		if (timeout > 0)
			_keepAliveTimeout = std::min(_keepAliveTimeout, Poco::Timespan(timeout, 0));
		auto max_requests = response.getKeepAliveMaxRequests();
		if (max_requests > 0)
			_keepAliveMaxRequests = std::min(_keepAliveMaxRequests, max_requests);
	}

	BodyInfo body;
	if (!_expectResponseBody || response.getStatus() == HTTPResponse::HTTP_NO_CONTENT
		|| response.getStatus() == HTTPResponse::HTTP_NOT_MODIFIED)
	{
		body.encoding = BodyEncoding::NoBody;
	}
	else if (response.getChunkedTransferEncoding())
	{
		body.encoding = BodyEncoding::Chunked;
	}
	else if (response.hasContentLength())
	{
		body.encoding = BodyEncoding::ContentLength;
		body.content_length = static_cast<Poco::UInt64>(response.getContentLength64());
	}
	else
	{
		body.encoding = BodyEncoding::UntilEOF;
	}

	_responseBodyComplete = body.encoding == BodyEncoding::NoBody;
	return body;
}


void HTTPClientSession::flushRequest()
{
	if (_pRequestStream)
	{
		/// Flush here and not in the stream's destructor, which swallows the exception.
		_pRequestStream->flush();

		if (auto * chunked_stream = dynamic_cast<HTTPChunkedOutputStream *>(_pRequestStream.get()))
			chunked_stream->rdbuf()->close(); /// Writes the terminating chunk.

		/// The stream is about to be destroyed, so take the completeness of the request body from
		/// it while it is still alive.
		_requestBodyComplete = isBodyStreamComplete(_pRequestStream.get());
	}
	_pRequestStream = 0;
	if (networkException()) networkException()->rethrow();
}


bool HTTPClientSession::isRequestBodyComplete()
{
	/// The iostream-based path (sendRequest) does not report the completion of the body, so it
	/// has to be taken from the stream itself as long as it is alive. flushRequest stores it into
	/// _requestBodyComplete before dropping the stream, and the iostream-free path
	/// (sendRequestHeaders) maintains the flag directly.
	if (_pRequestStream)
		return isBodyStreamComplete(_pRequestStream.get());
	return _requestBodyComplete;
}


bool HTTPClientSession::isResponseBodyComplete()
{
	/// Same as isRequestBodyComplete, for the response side. The response stream stays alive
	/// until the next request or until the session is destroyed, so there is nothing to snapshot.
	if (_pResponseStream)
		return isBodyStreamComplete(_pResponseStream.get());
	return _responseBodyComplete;
}


std::istream& HTTPClientSession::receiveResponse(HTTPResponse& response)
{
	flushRequest();
	if (!_responseReceived)
	{
		try
		{
			readFinalResponseHeader(response);
		}
		catch (Exception&)
		{
			close();
			if (networkException())
				networkException()->rethrow();
			else
				throw;
			throw;
		}
	}

	_mustReconnect = getKeepAlive() && !response.getKeepAlive();

    if (!_mustReconnect)
    {
        /// when server sends its keep alive timeout, client has to follow that value
        auto timeout = response.getKeepAliveTimeout();
        if (timeout > 0)
            _keepAliveTimeout = std::min(_keepAliveTimeout, Poco::Timespan(timeout, 0));
        auto max_requests = response.getKeepAliveMaxRequests();
        if (max_requests > 0)
            _keepAliveMaxRequests = std::min(_keepAliveMaxRequests, max_requests);
    }

	if (!_expectResponseBody || response.getStatus() < 200 || response.getStatus() == HTTPResponse::HTTP_NO_CONTENT || response.getStatus() == HTTPResponse::HTTP_NOT_MODIFIED)
		_pResponseStream = new HTTPFixedLengthInputStream(*this, 0);
	else if (response.getChunkedTransferEncoding())
		_pResponseStream = new HTTPChunkedInputStream(*this);
	else if (response.hasContentLength())
		_pResponseStream = new HTTPFixedLengthInputStream(*this, response.getContentLength64());
	else
		_pResponseStream = new HTTPInputStream(*this);

	return *_pResponseStream;
}


bool HTTPClientSession::peekResponse(HTTPResponse& response)
{
	poco_assert (!_responseReceived);

	if (!_pRequestStream)
		throw IllegalStateException("peekResponse requires a request sent with sendRequest");
	_pRequestStream->flush();

	if (networkException()) networkException()->rethrow();

	response.clear();
	HTTPHeaderInputStream his(*this);
	try
	{
		response.read(his);
	}
	catch (Exception&)
	{
		close();
		if (networkException())
			networkException()->rethrow();
		else
			throw;
		throw;
	}
	_responseReceived = response.getStatus() != HTTPResponse::HTTP_CONTINUE;
	return !_responseReceived;
}


bool HTTPClientSession::receiveEarlyResponse(HTTPResponse& response)
{
	poco_assert (!_responseReceived);

	/// Drops the unsent rest of the request, which rethrows the send error.
	try
	{
		flushRequest();
	}
	catch (...)
	{
	}
	clearException();

	try
	{
		readFinalResponseHeader(response);
	}
	catch (Exception&)
	{
		close();
		return false;
	}
	/// No protocol upgrade is requested, so the bytes after a `101` are not a response to use.
	if (response.getStatus() == HTTPResponse::HTTP_SWITCHING_PROTOCOLS)
	{
		close();
		return false;
	}
	_responseReceived = true;
	return true;
}


void HTTPClientSession::readFinalResponseHeader(HTTPResponse& response)
{
	for (int interim = 0;; ++interim)
	{
		response.clear();
		HTTPHeaderInputStream his(*this);
		response.read(his);
		if (!response.isInterim())
			return;
		if (interim == HTTPResponse::MAX_INTERIM_RESPONSES)
			throw MalformedMessageException("More than " + std::to_string(HTTPResponse::MAX_INTERIM_RESPONSES) + " interim HTTP responses");
	}
}


void HTTPClientSession::reset()
{
	/// No request is in flight anymore, so nothing is left half-sent or half-received.
	_requestBodyComplete = true;
	_responseBodyComplete = true;
	/// The unread bytes came from the socket that is closed here, and the next request goes over
	/// another one: a pooled session gets it with `assign`, which refuses a session with buffered data.
	consumeBuffered(buffered());
	close();
}


bool HTTPClientSession::secure() const
{
	return false;
}


int HTTPClientSession::write(const char* buffer, std::streamsize length)
{
	try
	{
		int rc = HTTPSession::write(buffer, length);
		_reconnect = false;
		return rc;
	}
	catch (Poco::Exception&)
	{
		if (_reconnect)
		{
			close();
			reconnect(nullptr);
			int rc = HTTPSession::write(buffer, length);
			clearException();
			_reconnect = false;
			return rc;
		}
		else throw;
	}
}


void HTTPClientSession::reconnect(uint64_t * connect_time)
{
    Stopwatch connect_watch;
    try
    {
        connect_watch.restart();
        _connect_address.clear();
        const auto address = (_proxyConfig.host.empty() || bypassProxy())
            ? SocketAddress(_resolved_host.empty() ? _host : _resolved_host, _port)
            : SocketAddress(_proxyConfig.host, _proxyConfig.port);
        _connect_address = address.toString();
        connect(address);
        if (connect_time)
            *connect_time = connect_watch.elapsed();
    }
    catch (Poco::TimeoutException&)
    {
        if (connect_time)
            *connect_time = getConnectionTimeout().totalMicroseconds();
        throw;
    }
    catch (...)
    {
        if (connect_time)
            *connect_time = connect_watch.elapsed();
        throw;
    }
}


std::string HTTPClientSession::originScheme() const
{
    /// An HTTP forward proxy can make an HTTPS request on behalf of a plain HTTP session.
    return secure() ? "https" : _proxyConfig.originalRequestProtocol;
}


std::string HTTPClientSession::proxyRequestPrefix() const
{
    URI origin;
    origin.setScheme(originScheme());
    origin.setHost(_host);
    origin.setPort(_port);
    return origin.toString();
}

bool HTTPClientSession::isKeepAliveExpired(double reliability) const
{
    Poco::Timestamp now;
    return Timespan(Timestamp::TimeDiff(reliability *_keepAliveTimeout.totalMicroseconds())) <= now - _lastRequest
            || _keepAliveCurrentRequest > _keepAliveMaxRequests;
}

bool HTTPClientSession::mustReconnect() const
{
	if (!_mustReconnect)
        return isKeepAliveExpired(_defaultKeepAliveReliabilityLevel);
    return true;
}


void HTTPClientSession::proxyAuthenticate(HTTPRequest& request)
{
	proxyAuthenticateImpl(request);
}


void HTTPClientSession::proxyAuthenticateImpl(HTTPRequest& request)
{
	if (!_proxyConfig.username.empty())
	{
		HTTPBasicCredentials creds(_proxyConfig.username, getProxyPassword());
		creds.proxyAuthenticate(request);
	}
}


StreamSocket HTTPClientSession::proxyConnect(const SocketAddress * resolvedProxyAddress)
{
	URI proxyUri;
	proxyUri.setScheme(getProxyProtocol());
	proxyUri.setHost(getProxyHost());
	proxyUri.setPort(getProxyPort());

	SharedPtr<HTTPClientSession> proxySession (_proxySessionFactory.createClientSession(proxyUri));

	_connect_address.clear();
	const SocketAddress proxyAddress = resolvedProxyAddress ? *resolvedProxyAddress : SocketAddress(getProxyHost(), getProxyPort());
	_connect_address = proxyAddress.toString();
	proxySession->setResolvedHost(proxyAddress.host().toString());

	proxySession->setTimeout(getTimeout());
	std::string targetAddress(_host);
	targetAddress.append(":");
	NumberFormatter::append(targetAddress, _port);
	HTTPRequest proxyRequest(HTTPRequest::HTTP_CONNECT, targetAddress, HTTPMessage::HTTP_1_1);
	HTTPResponse proxyResponse;
	proxyRequest.set("Proxy-Connection", "keep-alive");
	proxyRequest.set("Host", targetAddress);
	proxyAuthenticateImpl(proxyRequest);
	proxySession->setKeepAlive(true);
	proxySession->sendRequest(proxyRequest);
	proxySession->receiveResponse(proxyResponse);
	if (proxyResponse.getStatus() != HTTPResponse::HTTP_OK)
		throw HTTPException("Cannot establish proxy connection", proxyResponse.getReason());
	return proxySession->detachSocket();
}


void HTTPClientSession::proxyTunnel()
{
	StreamSocket ss = proxyConnect();
	attachSocket(ss);
}


bool HTTPClientSession::bypassProxy() const
{
	if (!_proxyConfig.nonProxyHosts.empty())
	{
		return RegularExpression::match(_host, _proxyConfig.nonProxyHosts, RegularExpression::RE_CASELESS | RegularExpression::RE_ANCHORED);
	}
	else return false;
}

void HTTPClientSession::assign(Poco::Net::HTTPClientSession & session)
{
    poco_assert (this != &session);

    if (session.buffered())
        throw Poco::LogicException("assign a session with not empty buffered data");

    if (buffered())
        throw Poco::LogicException("assign to a session with not empty buffered data");

    poco_assert(!connected());

    setResolvedHost(session.getResolvedHost());
    _connect_address = session._connect_address;
    setProxyConfig(session.getProxyConfig());

    setTimeout(session.getConnectionTimeout(), session.getSendTimeout(), session.getReceiveTimeout());
    setKeepAlive(session.getKeepAlive());

    setLastRequest(session.getLastRequest());
    setKeepAliveTimeout(session.getKeepAliveTimeout());

    _keepAliveMaxRequests = session._keepAliveMaxRequests;
    _keepAliveCurrentRequest = session._keepAliveCurrentRequest;

    attachSocket(session.detachSocket());

    session.reset();
}

} } // namespace Poco::Net
