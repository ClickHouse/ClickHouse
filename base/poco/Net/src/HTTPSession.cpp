//
// HTTPSession.cpp
//
// Library: Net
// Package: HTTP
// Module:  HTTPSession
//
// Copyright (c) 2005-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/HTTPSession.h"
#include "Poco/Net/NetException.h"
#include "Poco/Net/HTTPBasicStreamBuf.h"
#include <cstring>


using Poco::TimeoutException;


namespace Poco {
namespace Net {


HTTPSession::HTTPSession():
	_pBuffer(0),
	_pCurrent(0),
	_pEnd(0),
	_keepAlive(false),
	_connectionTimeout(HTTP_DEFAULT_CONNECTION_TIMEOUT),
	_receiveTimeout(HTTP_DEFAULT_TIMEOUT),
	_sendTimeout(HTTP_DEFAULT_TIMEOUT),
	_pException(0)
{
}


HTTPSession::HTTPSession(const StreamSocket& socket):
	_socket(socket),
	_pBuffer(0),
	_pCurrent(0),
	_pEnd(0),
	_keepAlive(false),
	_connectionTimeout(HTTP_DEFAULT_CONNECTION_TIMEOUT),
	_receiveTimeout(HTTP_DEFAULT_TIMEOUT),
	_sendTimeout(HTTP_DEFAULT_TIMEOUT),
	_pException(0)
{
}


HTTPSession::HTTPSession(const StreamSocket& socket, bool keepAlive):
	_socket(socket),
	_pBuffer(0),
	_pCurrent(0),
	_pEnd(0),
	_keepAlive(keepAlive),
	_connectionTimeout(HTTP_DEFAULT_CONNECTION_TIMEOUT),
	_receiveTimeout(HTTP_DEFAULT_TIMEOUT),
	_sendTimeout(HTTP_DEFAULT_TIMEOUT),
	_pException(0)
{
}


HTTPSession::~HTTPSession()
{
	try
	{
		close();
	}
	catch (...)
	{
	}
	delete _pException;
}


void HTTPSession::setKeepAlive(bool keepAlive)
{
	_keepAlive = keepAlive;
}


void HTTPSession::setTimeout(const Poco::Timespan& timeout)
{
	setTimeout(timeout, timeout, timeout);
}


void HTTPSession::setTimeout(const Poco::Timespan& connectionTimeout, const Poco::Timespan& sendTimeout, const Poco::Timespan& receiveTimeout)
{
     try
     {
         _connectionTimeout = connectionTimeout;

         if (_sendTimeout.totalMicroseconds() != sendTimeout.totalMicroseconds()) {
             _sendTimeout = sendTimeout;

             if (connected())
                 _socket.setSendTimeout(_sendTimeout);
         }

         if (_receiveTimeout.totalMicroseconds() != receiveTimeout.totalMicroseconds()) {
             _receiveTimeout = receiveTimeout;

             if (connected())
                 _socket.setReceiveTimeout(_receiveTimeout);
         }
     }
     catch (NetException &)
     {
#ifndef NDEBUG
         throw;
#else
         // mute exceptions in release
         // just in case when changing settings on socket is not allowed
         // however it should be OK for timeouts
#endif
     }
}


void HTTPSession::setReceiveThrottler(const ThrottlerPtr& throttler)
{
	_receiveThrottler = throttler;
	_socket.setReceiveThrottler(throttler);
}

void HTTPSession::setSendThrottler(const ThrottlerPtr& throttler)
{
	_sendThrottler = throttler;
	_socket.setSendThrottler(throttler);
}

int HTTPSession::get()
{
	if (_pCurrent == _pEnd)
		refill();

	if (_pCurrent < _pEnd)
		return *_pCurrent++;
	else
		return std::char_traits<char>::eof();
}


int HTTPSession::peek()
{
	if (_pCurrent == _pEnd)
		refill();

	if (_pCurrent < _pEnd)
		return *_pCurrent;
	else
		return std::char_traits<char>::eof();
}


int HTTPSession::read(char* buffer, std::streamsize length)
{
	if (_pCurrent < _pEnd)
	{
		int n = (int) (_pEnd - _pCurrent);
		if (n > length) n = (int) length;
		std::memcpy(buffer, _pCurrent, n);
		_pCurrent += n;
		return n;
	}
	else return receive(buffer, (int) length);
}


int HTTPSession::getCharRaw()
{
	return get();
}


int HTTPSession::readRaw(char* buffer, std::streamsize length)
{
	return read(buffer, length);
}


int HTTPSession::writeRaw(const char* buffer, std::streamsize length)
{
	return write(buffer, length);
}


void HTTPSession::writeAllRaw(const char* buffer, std::streamsize length)
{
	std::streamsize offset = 0;
	while (offset < length)
	{
		int written = write(buffer + offset, length - offset);
		if (written <= 0)
			throw MessageException("Failed to write to the socket");
		offset += written;
	}
}


int HTTPSession::write(const char* buffer, std::streamsize length)
{
	try
	{
		if (_sendDataHooks)
			_sendDataHooks->atStart((int) length);
		int result = _socket.sendBytes(buffer, (int) length);
		if (_sendDataHooks)
			_sendDataHooks->atFinish(result);
		return result;
	}
	catch (Poco::Exception& exc)
	{
		if (_sendDataHooks)
			_sendDataHooks->atFail();
		setException(exc);
		throw;
	}
}


int HTTPSession::sendNow(const char* buffer, std::streamsize length)
{
	try
	{
		return _socket.impl()->sendNow(buffer, (int) length);
	}
	catch (Poco::Exception& exc)
	{
		setException(exc);
		throw;
	}
}


HTTPSession::SendNowScope::SendNowScope(HTTPSession& session, int bytes):
	_session(session),
	_hooks(session._sendDataHooks)
{
	if (!_hooks)
		return;
	try
	{
		_hooks->atStart(bytes);
	}
	catch (...)
	{
		/// As `write` does: the hooks recover from a failed `atStart` in `atFail`.
		_hooks->atFail();
		throw;
	}
}


HTTPSession::SendNowScope::~SendNowScope()
{
	if (_hooks && !_finished)
		_hooks->atFail();
}


int HTTPSession::SendNowScope::sendNow(const char* buffer, std::streamsize length)
{
	const int result = _session.sendNow(buffer, length);
	if (result > 0)
		_sent += result;
	return result;
}


void HTTPSession::SendNowScope::finish()
{
	_finished = true;
	if (_hooks)
		_hooks->atFinish(_sent);
}


int HTTPSession::waitForSendOrReceive(Poco::Timespan& timeout, int mode)
{
	try
	{
		return _socket.impl()->waitForSendOrReceive(timeout, mode);
	}
	catch (Poco::Exception& exc)
	{
		setException(exc);
		throw;
	}
}


Poco::UInt64 HTTPSession::bytesSentNow() const
{
	return _socket.impl()->bytesSentNow();
}


void HTTPSession::throwHeldSendError()
{
	try
	{
		_socket.impl()->throwHeldSendError();
	}
	catch (Poco::Exception& exc)
	{
		setException(exc);
		throw;
	}
}


int HTTPSession::prepareBufferSpace()
{
	if (!_pBuffer)
	{
		_pBuffer = std::make_unique<char[]>(HTTP_DEFAULT_BUFFER_SIZE);
		_pCurrent = _pEnd = _pBuffer.get();
	}
	const int unread = static_cast<int>(_pEnd - _pCurrent);
	if (_pCurrent != _pBuffer.get())
	{
		std::memmove(_pBuffer.get(), _pCurrent, unread);
		_pCurrent = _pBuffer.get();
		_pEnd = _pCurrent + unread;
	}
	return HTTP_DEFAULT_BUFFER_SIZE - unread;
}


int HTTPSession::fillBuffer()
{
	const int space = prepareBufferSpace();
	if (space == 0)
		return 0;
	try
	{
		if (_receiveDataHooks)
			_receiveDataHooks->atStart(space);
		/// A negative result means that a non-blocking socket has nothing: `EAGAIN`, or
		/// `ERR_SSL_WANT_READ` and `ERR_SSL_WANT_WRITE` for a TLS socket.
		const int result = _socket.receiveBytes(_pEnd, space);
		if (result < 0)
		{
			if (_receiveDataHooks)
				_receiveDataHooks->atFail();
			return 0;
		}
		if (_receiveDataHooks)
			_receiveDataHooks->atFinish(result);
		if (result == 0)
			return -1;
		_pEnd += result;
		return result;
	}
	catch (Poco::Exception& exc)
	{
		if (_receiveDataHooks)
			_receiveDataHooks->atFail();
		setException(exc);
		throw;
	}
}


int HTTPSession::fillBufferNow()
{
	const int space = prepareBufferSpace();
	if (space == 0)
		return 0;
	try
	{
		const int result = _socket.impl()->receiveNow(_pEnd, space);
		if (result <= 0)
			return result;
		if (_receiveDataHooks)
			_receiveDataHooks->atUnrequested(result);
		_pEnd += result;
		return result;
	}
	catch (Poco::Exception& exc)
	{
		setException(exc);
		throw;
	}
}


int HTTPSession::receive(char* buffer, int length)
{
	try
	{
		if (_receiveDataHooks)
			_receiveDataHooks->atStart(length);
		int result = _socket.receiveBytes(buffer, length);
		if (_receiveDataHooks)
			_receiveDataHooks->atFinish(result);
		return result;
	}
	catch (Poco::Exception& exc)
	{
		if (_receiveDataHooks)
			_receiveDataHooks->atFail();
		setException(exc);
		throw;
	}
}


void HTTPSession::refill()
{
	if (!_pBuffer)
	{
		_pBuffer = std::make_unique<char[]>(HTTP_DEFAULT_BUFFER_SIZE);
	}
	_pCurrent = _pEnd = _pBuffer.get();
	int n = receive(_pBuffer.get(), HTTP_DEFAULT_BUFFER_SIZE);
	_pEnd += n;
}


bool HTTPSession::connected() const
{
	return _socket.impl()->initialized();
}


void HTTPSession::connect(const SocketAddress& address)
{
	_socket.connect(address, _connectionTimeout);
	_socket.setReceiveTimeout(_receiveTimeout);
	_socket.setSendTimeout(_sendTimeout);
	_socket.setReceiveThrottler(_receiveThrottler);
	_socket.setSendThrottler(_sendThrottler);
	_socket.setNoDelay(true);
	// There may be leftover data from a previous (failed) request in the buffer,
	// so we clear it.
	_pCurrent = _pEnd = _pBuffer.get();
}


void HTTPSession::abort()
{
	_socket.shutdown();
	close();
}


void HTTPSession::close()
{
	_socket.close();
}


void HTTPSession::setException(const Poco::Exception& exc)
{
	delete _pException;
	_pException = exc.clone();
}


void HTTPSession::clearException()
{
	delete _pException;
	_pException = 0;
}


StreamSocket HTTPSession::detachSocket()
{
	StreamSocket oldSocket(_socket);
	StreamSocket newSocket;
	_socket = newSocket;
	return oldSocket;
}


void HTTPSession::attachSocket(const StreamSocket& socket)
{
	_socket = socket;
	_socket.setReceiveThrottler(_receiveThrottler);
	_socket.setSendThrottler(_sendThrottler);
}


void HTTPSession::attachSessionData(const Poco::Any& data)
{
	_data = data;
}


void HTTPSession::drainBuffer(Poco::Buffer<char>& buffer)
{
	buffer.assign(_pCurrent, static_cast<std::size_t>(_pEnd - _pCurrent));
	_pCurrent = _pEnd;
}


} } // namespace Poco::Net
