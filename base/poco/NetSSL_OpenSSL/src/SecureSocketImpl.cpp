//
// SecureSocketImpl.cpp
//
// Library: NetSSL_OpenSSL
// Package: SSLSockets
// Module:  SecureSocketImpl
//
// Copyright (c) 2006-2010, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/SecureSocketImpl.h"
#include "Poco/Net/NonBlockingFilterBIO.h"
#include "Poco/Net/SSLException.h"
#include "Poco/Net/Context.h"
#include "Poco/Net/Utility.h"
#include "Poco/Net/SecureStreamSocket.h"
#include "Poco/Net/SecureStreamSocketImpl.h"
#include "Poco/Net/StreamSocketImpl.h"
#include "Poco/Net/StreamSocket.h"
#include "Poco/Net/NetException.h"
#include "Poco/Net/DNS.h"
#include "Poco/NumberFormatter.h"
#include "Poco/NumberParser.h"
#include "Poco/Format.h"
#include "Poco/String.h"
#include <algorithm>
#include <cctype>
#include <cerrno>
#include <string_view>
#include <openssl/x509v3.h>
#include <openssl/err.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>


namespace ProfileEvents
{
	extern const Event TLSHandshakes;
	extern const Event TLSHandshakeMicroseconds;
	extern const Event TLSHandshakeErrors;
	extern const Event TLSServerHandshakes;
	extern const Event TLSServerHandshakeMicroseconds;
	extern const Event TLSServerHandshakeErrors;
}


using Poco::IOException;
using Poco::TimeoutException;
using Poco::InvalidArgumentException;
using Poco::NumberFormatter;
using Poco::Timespan;


// workaround for C++-incompatible macro
#define POCO_BIO_set_nbio_accept(b,n) BIO_ctrl(b,BIO_C_SET_ACCEPT,1,(void*)((n)?"a":NULL))


namespace Poco {
namespace Net {

namespace
{
	/// The last label of an IPv4 address is a number in a form that `inet_aton` accepts, e.g. `1`, `0177` or `0x7f`.
	bool endsInNumber(std::string_view host)
	{
		if (host.ends_with('.'))
			host.remove_suffix(1);
		if (size_t dot = host.rfind('.'); dot != std::string_view::npos)
			host.remove_prefix(dot + 1);
		if (host.starts_with("0x") || host.starts_with("0X"))
			return std::all_of(host.begin() + 2, host.end(), [](unsigned char c) { return std::isxdigit(c); });
		return !host.empty() && std::all_of(host.begin(), host.end(), [](unsigned char c) { return std::isdigit(c); });
	}

	/// True if `name` is a DNS name under `parent`, e.g. `a.sticky.host` under `host`. An IP address has no names under it.
	bool isNameUnder(const std::string & name, const std::string & parent)
	{
		if (parent.empty() || parent.find_first_of("[]:") != std::string::npos || endsInNumber(parent)
			|| name.size() <= parent.size() + 1)
			return false;
		const size_t dot = name.size() - parent.size() - 1;
		return name[dot] == '.' && Poco::icompare(name, dot + 1, parent.size(), parent) == 0;
	}
}

struct RemainingTimeCounter
{
	explicit RemainingTimeCounter(Poco::Timespan& remainingTime_) : remainingTime(remainingTime_) {};
	~RemainingTimeCounter()
	{
		Poco::Timestamp end;
		Poco::Timespan waited = end - start;
		if (waited < remainingTime)
			remainingTime -= waited;
		else
			remainingTime = 0;
	}
private:
	Poco::Timespan& remainingTime;
	Poco::Timestamp start;
};

struct SSLOperationResult
{
	int rc = 0;
	int sslError = SSL_ERROR_NONE;
	int socketError = 0;
	unsigned long errorCode = 0;
};


template <typename Operation>
SSLOperationResult performSSLOperation(SSL * ssl, Operation && operation, bool zeroIsError = true)
{
	/// The error queue contract for TLS I/O and `SSL_get_error`:
	/// https://docs.openssl.org/3.5/man3/SSL_get_error/
	/// The queue is cleared with `ERR_clear_error`:
	/// https://docs.openssl.org/3.5/man3/ERR_clear_error/
	ERR_clear_error();

	SSLOperationResult result;
	/// `errno` is only meaningful if it was set by this operation. In particular, a custom `BIO`
	/// can report `SSL_ERROR_SYSCALL` without changing it, so do not inherit another syscall result.
	errno = 0;
	result.rc = operation();

	if (result.rc < 0 || (zeroIsError && result.rc == 0))
	{
		/// Save `errno` before calling another function. `SSL_get_error` must be the first
		/// OpenSSL call after the operation and must observe the queue created by that operation.
		result.socketError = errno;
		result.sslError = SSL_get_error(ssl, result.rc);
		result.errorCode = ERR_get_error();
	}

	/// `errorCode` above preserves the diagnostic used by `handleError`. Do not leave any
	/// additional entries in the thread-local queue for another connection on this thread.
	ERR_clear_error();
	return result;
}


/// Accounts one TLS handshake in profile events, separately for incoming (server) and
/// outgoing (client) connections.
///
/// The elapsed time is always charged, because a handshake on a non-blocking socket is
/// abandoned and retried until it completes, and the cost of all of its attempts belongs
/// to the one handshake. The handshake itself is counted once it stops being retriable,
/// by `succeeded` or by `failed`.
struct HandshakeProfileEventCounter
{
	explicit HandshakeProfileEventCounter(bool isServer_) : isServer(isServer_) {}

	~HandshakeProfileEventCounter()
	{
		ProfileEvents::increment(
			isServer ? ProfileEvents::TLSServerHandshakeMicroseconds : ProfileEvents::TLSHandshakeMicroseconds,
			watch.elapsedMicroseconds());
	}

	void succeeded() const
	{
		ProfileEvents::increment(isServer ? ProfileEvents::TLSServerHandshakes : ProfileEvents::TLSHandshakes);
	}

	void failed() const
	{
		ProfileEvents::increment(isServer ? ProfileEvents::TLSServerHandshakeErrors : ProfileEvents::TLSHandshakeErrors);
	}

private:
	const bool isServer;
	/// Qualified: `Poco::Stopwatch` is a different class and would win the unqualified lookup here.
	::Stopwatch watch;
};

SecureSocketImpl::SecureSocketImpl(Poco::AutoPtr<SocketImpl> pSocketImpl, Context::Ptr pContext):
	_pSSL(nullptr),
	_pSocket(pSocketImpl),
	_pContext(pContext),
	_needHandshake(false),
	_fatalError(false)
{
	poco_check_ptr (_pSocket);
	poco_check_ptr (_pContext);
}


SecureSocketImpl::~SecureSocketImpl()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	try
	{
		reset();
	}
	catch (...)
	{
		poco_unexpected();
	}
}


SocketImpl* SecureSocketImpl::acceptConnection(SocketAddress& clientAddr)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_assert (!_pSSL);

	StreamSocket ss = _pSocket->acceptConnection(clientAddr);
	Poco::AutoPtr<SecureStreamSocketImpl> pSecureStreamSocketImpl = new SecureStreamSocketImpl(static_cast<StreamSocketImpl*>(ss.impl()), _pContext);
	pSecureStreamSocketImpl->acceptSSL();
	pSecureStreamSocketImpl->duplicate();
	return pSecureStreamSocketImpl;
}


void SecureSocketImpl::setBioMethod(const BIO_METHOD * method)
{
	_bioMethod = method;
}


void SecureSocketImpl::markFatalError()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	_fatalError = true;
}


const BIO_METHOD * SecureSocketImpl::getBioMethod() const
{
	return _bioMethod ? _bioMethod : BIO_s_socket();
}


void SecureSocketImpl::acceptSSL()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_assert (!_pSSL);
	_fatalError = false;
	_pendingWrite = false;

	BIO* pBIO = BIO_new(getBioMethod());
	if (!pBIO) throw SSLException("Cannot create BIO object");
	BIO_set_fd(pBIO, static_cast<int>(_pSocket->sockfd()), BIO_NOCLOSE);

	if (_bioMethod)
		BIO_set_data(pBIO, _pSocket.get());

	_pSSL = SSL_new(_pContext->sslContext());
	if (!_pSSL)
	{
		BIO_free(pBIO);
		throw SSLException("Cannot create SSL object");
	}
	SSL_set_bio(_pSSL, pBIO, pBIO);
	SSL_set_accept_state(_pSSL);
	_needHandshake = true;
}


void SecureSocketImpl::connect(const SocketAddress& address, bool performHandshake)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (_pSSL) reset();

	poco_assert (!_pSSL);

	_pSocket->connect(address);
	connectSSL(performHandshake);
}


void SecureSocketImpl::connect(const SocketAddress& address, const Poco::Timespan& timeout, bool performHandshake)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (_pSSL) reset();

	poco_assert (!_pSSL);

	_pSocket->connect(address, timeout);
	//FIXME it updates timeouts of SecureStreamSocketImpl::underlying_socket it does not update timeouts of SecureStreamSocketImpl
	//However, timeouts of SecureStreamSocketImpl are not used in connectSSL() and previous settings are restored after
	Poco::Timespan receiveTimeout = _pSocket->getReceiveTimeout();
	Poco::Timespan sendTimeout = _pSocket->getSendTimeout();
	_pSocket->setReceiveTimeout(timeout);
	_pSocket->setSendTimeout(timeout);
	connectSSL(performHandshake);
	_pSocket->setReceiveTimeout(receiveTimeout);
	_pSocket->setSendTimeout(sendTimeout);
}


void SecureSocketImpl::connectNB(const SocketAddress& address)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (_pSSL) reset();

	poco_assert (!_pSSL);

	_pSocket->connectNB(address);
	connectSSL(false);
}


void SecureSocketImpl::connectSSL(bool performHandshake)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_assert (!_pSSL);
	poco_assert (_pSocket->initialized());
	_fatalError = false;
	_pendingWrite = false;

	BIO* pBIO = BIO_new(getBioMethod());
	if (!pBIO) throw SSLException("Cannot create SSL BIO object");
	BIO_set_fd(pBIO, static_cast<int>(_pSocket->sockfd()), BIO_NOCLOSE);

	if (_bioMethod)
		BIO_set_data(pBIO, _pSocket.get());

	_pSSL = SSL_new(_pContext->sslContext());
	if (!_pSSL)
	{
		BIO_free(pBIO);
		throw SSLException("Cannot create SSL object");
	}
	SSL_set_bio(_pSSL, pBIO, pBIO);

#if !defined(OPENSSL_NO_TLSEXT)
	const std::string & serverName = _serverNameIndication.empty() ? _peerHostName : _serverNameIndication;
	if (!serverName.empty())
	{
		SSL_set_tlsext_host_name(_pSSL, serverName.c_str());
	}
#endif

	if (_pSession)
	{
		SSL_set_session(_pSSL, _pSession->sslSession());
	}

	SSL_set_connect_state(_pSSL);
	_needHandshake = true;

	try
	{
		if (performHandshake && _pSocket->getBlocking())
		{
			if (completeHandshakeImpl(true) != 1)
				throw SSLConnectionUnexpectedlyClosedException();
		}
	}
	catch (...)
	{
		SSL_free(_pSSL);
		_pSSL = 0;
		_fatalError = false;
		throw;
	}
}


void SecureSocketImpl::bind(const SocketAddress& address, bool reuseAddress, bool reusePort)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_check_ptr (_pSocket);

	_pSocket->bind(address, reuseAddress, reusePort);
}


void SecureSocketImpl::listen(int backlog)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_check_ptr (_pSocket);

	_pSocket->listen(backlog);
}


void SecureSocketImpl::shutdown()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (_pSSL)
	{
		/// A `close_notify` behind queued bytes or a send error would wait for the send timeout.
		const bool brokenByNonBlockingSend = _nonBlockingFilter && (_nonBlockingFilter->hasQueued() || holdsSendError());
		if (_fatalError || brokenByNonBlockingSend)
		{
			/// For good: the close clears the held error, and a later shutdown, as in the destructor,
			/// would send `close_notify` through the old descriptor number.
			_fatalError = true;
			/// OpenSSL forbids `SSL_shutdown` after a fatal TLS or syscall error.
			/// https://docs.openssl.org/3.5/man3/SSL_shutdown/
			/// Close the underlying transport without attempting an orderly TLS shutdown.
			if (_pSocket->getBlocking())
				_pSocket->shutdown();
			return;
		}

        // Don't shut down the socket more than once.
        int shutdownState = SSL_get_shutdown(_pSSL);
        bool shutdownSent = (shutdownState & SSL_SENT_SHUTDOWN) == SSL_SENT_SHUTDOWN;
        if (!shutdownSent)
        {
			// A proper clean shutdown would require us to
			// retry the shutdown if we get a zero return
			// value, until SSL_shutdown() returns 1.
			// However, this will lead to problems with
			// most web browsers, so we just set the shutdown
			// flag by calling SSL_shutdown() once and be
			// done with it.
			/// A zero result is not an error for `SSL_shutdown` and must not be passed to
			/// `SSL_get_error`; it means that `close_notify` was sent but not received yet.
			SSLOperationResult result;
			Poco::Timespan remaining_time = getMaxTimeoutOrLimit();
			do
			{
				RemainingTimeCounter counter(remaining_time);
				result = performSSLOperation(_pSSL, [this]
				{
					return SSL_shutdown(_pSSL);
				}, false);
			}
			/// OpenSSL does not dispatch the `close_notify` alert while a record write from an
			/// earlier `SSL_write` is still pending, so retrying cannot make progress then.
			while (!_pendingWrite && result.rc < 0
				&& mustRetry(result.rc, result.sslError, result.socketError, remaining_time));
			if (result.rc < 0)
				handleError(result.rc, result.sslError, result.socketError, result.errorCode);
			if (_pSocket->getBlocking())
			{
				_pSocket->shutdown();
			}
		}
	}
}


void SecureSocketImpl::close()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	try
	{
		shutdown();
	}
	catch (...)
	{
	}
	_pSocket->close();
}


int SecureSocketImpl::sendBytes(const void* buffer, int length, int flags)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_assert (_pSocket->initialized());
	poco_check_ptr (_pSSL);

	_pSocket->throttleSend(length, _pSocket->getBlocking() && (flags & MSG_DONTWAIT) == 0);

	int rc;
	if (_needHandshake)
	{
		rc = completeHandshakeImpl(true);
		if (rc == 0)
			throw SSLConnectionUnexpectedlyClosedException();
		else if (rc != 1)
			return rc;
	}

	SSLOperationResult result;
	Poco::Timespan remaining_time = getMaxTimeoutOrLimit();
	do
	{
		RemainingTimeCounter counter(remaining_time);
		result = performSSLOperation(_pSSL, [this, buffer, length]
		{
			return SSL_write(_pSSL, buffer, length);
		});
		_pendingWrite = result.sslError == SSL_ERROR_WANT_WRITE;
	}
	while (mustRetry(result.rc, result.sslError, result.socketError, remaining_time));
	rc = result.rc;
	if (rc <= 0)
	{
		rc = handleError(rc, result.sslError, result.socketError, result.errorCode);
		if (rc == 0) throw SSLConnectionUnexpectedlyClosedException();
		if (rc < 0 && _pSocket->getBlocking())
			throw Poco::TimeoutException("SSL_write timed out");
	}

	_pSocket->useSendThrottlerBudget(rc);
	/// A pending write of `sendNow` is done, if there was one.
	if (rc > 0)
		_nowWriteLength = 0;

	return rc;
}


int SecureSocketImpl::receiveBytes(void* buffer, int length, int flags)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_assert (_pSocket->initialized());
	poco_check_ptr (_pSSL);

	/// Special case: just check that we can read from socket
	if ((flags & MSG_DONTWAIT) && (flags & MSG_PEEK))
		return _pSocket->receiveBytes(buffer, length, flags);

	_pSocket->throttleRecv(length, _pSocket->getBlocking() && (flags & MSG_DONTWAIT) == 0);

	int rc;
	if (_needHandshake)
	{
		rc = completeHandshakeImpl(true);
		if (rc != 1)
			return rc;
	}

	SSLOperationResult result;
	Poco::Timespan remaining_time = getMaxTimeoutOrLimit();

	/// While a non-blocking send has left queued bytes, the receive uses the non-blocking calls, and
	/// the wait sends the bytes outside OpenSSL: OpenSSL must not see their failed write, and a peer
	/// that has answered is read even if it does not read any more.
	if (_pSocket->getBlocking() && (flags & MSG_DONTWAIT) == 0)
	{
		while (_nonBlockingFilter && _nonBlockingFilter->hasQueued())
		{
			/// The budget of this receive is booked above.
			const int received = readNow(*_nonBlockingFilter, buffer, length);
			if (received > 0)
				_pSocket->useRecvThrottlerBudget(received);
			if (received != 0)
				return received > 0 ? received : 0;
			if (waitForSendOrReceive(remaining_time, SocketImpl::SELECT_READ) == 0)
				throw Poco::TimeoutException("SSL_read timed out");
		}
	}

	do
	{
		/// SSL record may consist of several TCP packets,
		/// so thread can be blocked on recv/send and epoll_wait several times
		/// until SSL_read will return rc > 0. Let's use our own time counter.
		RemainingTimeCounter counter(remaining_time);
		result = performSSLOperation(_pSSL, [this, buffer, length]
		{
			return SSL_read(_pSSL, buffer, length);
		});
	}
	while (mustRetry(result.rc, result.sslError, result.socketError, remaining_time));
	rc = result.rc;
	if (rc <= 0)
	{
		rc = handleError(rc, result.sslError, result.socketError, result.errorCode);
		if (rc < 0 && _pSocket->getBlocking())
			throw Poco::TimeoutException("SSL_read timed out");
		return rc;
	}

	_pSocket->useRecvThrottlerBudget(rc);

	return rc;
}


int SecureSocketImpl::available() const
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_check_ptr (_pSSL);

	return SSL_pending(_pSSL);
}


NonBlockingFilterBIO& SecureSocketImpl::nonBlockingFilter()
{
	if (!_pSSL || _needHandshake)
		throw Poco::IllegalStateException("The non-blocking calls of a TLS socket need a complete handshake");
	if (_fatalError)
		throw SSLException("The TLS connection is broken after a fatal error");
	if (!_nonBlockingFilter)
		_nonBlockingFilter = &NonBlockingFilterBIO::install(_pSSL, *_pSocket);
	return *_nonBlockingFilter;
}


bool SecureSocketImpl::holdsSendError() const
{
	return _pSocket->_heldSendError != 0;
}


int SecureSocketImpl::waitForSendOrReceive(Poco::Timespan& timeout, int mode)
{
	if ((mode & (SocketImpl::SELECT_READ | SocketImpl::SELECT_WRITE)) == 0)
		throw InvalidArgumentException("waitForSendOrReceive needs SELECT_READ, SELECT_WRITE or both");
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	NonBlockingFilterBIO& filter = nonBlockingFilter();

	const bool wantReceive = (mode & SocketImpl::SELECT_READ) != 0;
	const bool wantSend = (mode & SocketImpl::SELECT_WRITE) != 0;
	/// A write that wants to read needs data from the peer while the handshake runs. A read can end the
	/// handshake first: then the write can go on, and only its length is still kept for the repeat.
	const int sendWaitsFor = _nowWriteLength != 0 && SSL_in_init(_pSSL) ? SocketImpl::SELECT_READ : SocketImpl::SELECT_WRITE;

	while (true)
	{
		/// The queued bytes leave also while the caller waits only for data: the peer can wait for them.
		const bool queued = !filter.sendQueued();

		/// Not `SSL_has_pending`: it is true for a part of a record too, and the caller would spin.
		if (wantReceive && SSL_pending(_pSSL) > 0)
		{
			if (!wantSend)
				return SocketImpl::SELECT_READ;
			Poco::Timespan noWait(0);
			return SocketImpl::SELECT_READ | (_pSocket->waitForSendOrReceive(noWait, sendWaitsFor) ? SocketImpl::SELECT_WRITE : 0);
		}

		const int socketMode = (wantReceive ? SocketImpl::SELECT_READ : 0) | (wantSend ? sendWaitsFor : 0)
			| (queued ? SocketImpl::SELECT_WRITE : 0);
		const int socketReady = _pSocket->waitForSendOrReceive(timeout, socketMode);
		if (socketReady == 0)
			return 0;

		int ready = 0;
		if (wantReceive && (socketReady & SocketImpl::SELECT_READ))
			ready |= SocketImpl::SELECT_READ;
		if (wantSend && (socketReady & sendWaitsFor))
			ready |= SocketImpl::SELECT_WRITE;
		if (ready != 0)
			return ready;
		/// Only the queue can move: send it, and wait again for the rest of the timeout.
	}
}


int SecureSocketImpl::sendNow(const void* buffer, int length)
{
	if (length <= 0)
		throw InvalidArgumentException("sendNow needs a positive length");
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	NonBlockingFilterBIO& filter = nonBlockingFilter();
	if (holdsSendError())
		return -1;

	NonBlockingFilterBIO::NonBlockingScope scope(filter);
	if (!filter.sendQueued())
		return 0;
	if (holdsSendError())
		return -1;

	const int writeLength = _nowWriteLength != 0 ? _nowWriteLength : std::min(length, SSL3_RT_MAX_PLAIN_LENGTH);
	if (writeLength > length)
		throw Poco::IllegalStateException("sendNow must repeat a write that wants to read with at least the same length");

	/// Outside the OpenSSL call: the wait can suspend a fiber, which can resume on another thread.
	_pSocket->throttleSend(static_cast<size_t>(writeLength), true);

	SSLOperationResult result = performSSLOperation(_pSSL, [this, buffer, writeLength]
	{
		return SSL_write(_pSSL, buffer, writeLength);
	});
	try
	{
		filter.rethrowCaught();
	}
	catch (...)
	{
		_fatalError = true;
		throw;
	}

	if (result.rc > 0)
	{
		_nowWriteLength = 0;
		/// The filter dropped the bytes after a transport error.
		if (holdsSendError())
			return -1;
		_pSocket->useSendThrottlerBudget(result.rc);
		return result.rc;
	}
	if (result.sslError == SSL_ERROR_WANT_READ)
	{
		_nowWriteLength = writeLength;
		return 0;
	}
	const int rc = handleError(result.rc, result.sslError, result.socketError, result.errorCode);
	if (rc == 0)
		throw SSLConnectionUnexpectedlyClosedException();
	/// The filter never asks OpenSSL to repeat a write in the non-blocking mode.
	throw Poco::IllegalStateException("SSL_write of sendNow wants to write again");
}


int SecureSocketImpl::receiveNow(void* buffer, int length)
{
	if (length <= 0)
		throw InvalidArgumentException("receiveNow needs a positive length");
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	NonBlockingFilterBIO& filter = nonBlockingFilter();

	/// Outside the OpenSSL call, and counted in plaintext, as `receiveBytes` does.
	_pSocket->throttleRecv(static_cast<size_t>(length), false);
	const int rc = readNow(filter, buffer, length);
	if (rc > 0)
		_pSocket->useRecvThrottlerBudget(rc);
	return rc;
}


int SecureSocketImpl::readNow(NonBlockingFilterBIO& filter, void* buffer, int length)
{
	if (_nowReceiveEnded)
		return -1;

	NonBlockingFilterBIO::NonBlockingScope scope(filter);
	SSLOperationResult result = performSSLOperation(_pSSL, [this, buffer, length]
	{
		return SSL_read(_pSSL, buffer, length);
	});
	try
	{
		filter.rethrowCaught();
	}
	catch (...)
	{
		_fatalError = true;
		throw;
	}

	if (result.rc > 0)
		return result.rc;
	switch (result.sslError)
	{
	case SSL_ERROR_WANT_READ:
	case SSL_ERROR_WANT_WRITE:
		return 0;
	case SSL_ERROR_ZERO_RETURN:
		/// `close_notify`, or the end of the stream: the context sets `SSL_OP_IGNORE_UNEXPECTED_EOF`.
		_nowReceiveEnded = true;
		return -1;
	default:
		/// Throws, except for a server that ignores a peer that closed without `close_notify`.
		handleError(result.rc, result.sslError, result.socketError, result.errorCode);
		_nowReceiveEnded = true;
		return -1;
	}
}


Poco::UInt64 SecureSocketImpl::bytesSentNow() const
{
	return _pSocket->bytesSentNow();
}


void SecureSocketImpl::throwHeldSendError()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	_pSocket->throwHeldSendError();
}


int SecureSocketImpl::completeHandshake()
{
	return completeHandshakeImpl(false);
}


SecureSocketImpl::HandshakeDriver::HandshakeDriver(SecureSocketImpl & impl_)
	: impl(impl_), drives(impl_._pSocket->getBlocking() && impl_._pSocket->supportsNonBlocking())
{
	if (drives)
	{
		impl._pSocket->setBlocking(false);
		impl._drivingHandshake = true;
	}
}


SecureSocketImpl::HandshakeDriver::~HandshakeDriver()
{
	if (!drives)
		return;

	impl._drivingHandshake = false;
	try
	{
		impl._pSocket->setBlocking(true);
	}
	catch (...)
	{
		DB::tryLogCurrentException("SecureSocketImpl", "Cannot restore the blocking mode after the handshake");
	}
}


int SecureSocketImpl::completeHandshakeImpl(bool verifyPeer)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	poco_assert (_pSocket->initialized());
	poco_check_ptr (_pSSL);

	HandshakeProfileEventCounter handshakeCounter(SSL_is_server(_pSSL) != 0);

	int rc;
	/// Non-blocking, so that OpenSSL hands control back with WANT_READ/WANT_WRITE instead of
	/// reading in its own loop, where only SO_RCVTIMEO applies and only per read.
	HandshakeDriver handshake_driver(*this);

	try
	{
		SSLOperationResult result;
		Poco::Timespan remaining_time = getMaxTimeoutOrLimit();
		do
		{
			RemainingTimeCounter counter(remaining_time);
			result = performSSLOperation(_pSSL, [this]
			{
				return SSL_do_handshake(_pSSL);
			});
		}
		/// `mustRetry` itself throws `Poco::TimeoutException` when the budget runs out.
		while (mustRetry(result.rc, result.sslError, result.socketError, remaining_time));
		rc = result.rc;
		if (rc <= 0)
		{
			rc = handleError(rc, result.sslError, result.socketError, result.errorCode);
			if (rc < 0 && waitHere())
				throw Poco::TimeoutException("SSL handshake timed out");
			/// A negative `rc` on a non-blocking socket means the handshake wants more data and will be
			/// resumed by the next read or write, so it has neither succeeded nor failed yet. Zero means
			/// the peer closed the connection in the middle of the handshake.
			if (rc == 0)
				handshakeCounter.failed();
			return rc;
		}
		_needHandshake = false;
		/// The peer certificate is validated as a part of the handshake, so that an unacceptable
		/// certificate is accounted as a handshake error rather than as a successful handshake.
		if (verifyPeer)
			verifyPeerCertificate();
	}
	catch (const Poco::TimeoutException &)
	{
		/// `mustRetry` is shared with ordinary reads and writes, so it cannot say this itself.
		handshakeCounter.failed();
		throw Poco::TimeoutException("SSL handshake timed out");
	}
	catch (...)
	{
		handshakeCounter.failed();
		throw;
	}
	handshakeCounter.succeeded();
	return rc;
}


void SecureSocketImpl::verifyPeerCertificate()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	const std::string hostName = _peerHostName.empty() ? _pSocket->peerAddress().host().toString() : _peerHostName;
	if (_serverNameIndication.empty() || _serverNameIndication == hostName)
	{
		verifyPeerCertificate(hostName);
		return;
	}
	long certErr = verifyPeerCertificateImpl(_serverNameIndication);
	/// Whoever owns the host name owns the names under it, but not the other names a proxy at the host forwards to.
	/// Name match only: the loopback exemption must not apply to a tunnel endpoint.
	if (certErr != X509_V_OK && isNameUnder(_serverNameIndication, hostName) && matchPeerCertificate(hostName) == X509_V_OK)
		certErr = X509_V_OK;
	if (certErr != X509_V_OK)
		throw CertificateValidationException(
			"Unacceptable certificate from " + hostName + " (server name " + _serverNameIndication + ")",
			Utility::convertCertificateError(certErr));
}


void SecureSocketImpl::verifyPeerCertificate(const std::string& hostName)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	long certErr = verifyPeerCertificateImpl(hostName);
	if (certErr != X509_V_OK)
	{
		std::string msg = Utility::convertCertificateError(certErr);
		throw CertificateValidationException("Unacceptable certificate from " + hostName, msg);
	}
}


long SecureSocketImpl::verifyPeerCertificateImpl(const std::string& hostName)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	Context::VerificationMode mode = _pContext->verificationMode();
	if (mode == Context::VERIFY_NONE || !_pContext->extendedCertificateVerificationEnabled())
		return X509_V_OK;

	long result = matchPeerCertificate(hostName);
	/// `isLocalHost` resolves a host name, so the loopback exemption is checked only when the certificate does not name the host.
	if (result != X509_V_OK && mode != Context::VERIFY_STRICT && isLocalHost(hostName))
		result = X509_V_OK;
	return result;
}


long SecureSocketImpl::matchPeerCertificate(const std::string& hostName)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	// SSL_get1_peer_certificate returns a certificate whose reference count has
	// been incremented; the caller owns that reference and must X509_free it,
	// otherwise the peer certificate leaks on every verified handshake.
	X509* pCert = SSL_get1_peer_certificate(_pSSL);
	if (pCert)
	{
        long result = X509_V_ERR_APPLICATION_VERIFICATION;
        if (X509_check_host(pCert, hostName.c_str(), hostName.length(), 0, nullptr) == 1)
        {
            result = X509_V_OK;
        }
        else
        {
            IPAddress ip;
            if (IPAddress::tryParse(hostName, ip))
            {
                result = X509_check_ip_asc(pCert, hostName.c_str(), 0) == 1 ? X509_V_OK : X509_V_ERR_APPLICATION_VERIFICATION;
            }
        }
        X509_free(pCert);
        return result;
	}
	else return X509_V_OK;
}

/// This is static method, that's why no lock
bool SecureSocketImpl::isLocalHost(const std::string& hostName)
{
	try
	{
		SocketAddress addr(hostName, 0);
		return addr.host().isLoopback();
	}
	catch (Poco::Exception&)
	{
		return false;
	}
}


X509* SecureSocketImpl::peerCertificate() const
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (_pSSL)
		return SSL_get1_peer_certificate(_pSSL);
	else
		return 0;
}

Poco::Timespan SecureSocketImpl::getMaxTimeoutOrLimit()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	Poco::Timespan remaining_time = _pSocket->getReceiveTimeout();
	Poco::Timespan send_timeout = _pSocket->getSendTimeout();
	if (remaining_time < send_timeout)
		remaining_time = send_timeout;
	/// zero SO_SNDTIMEO/SO_RCVTIMEO works as no timeout, let's replicate this
	///
	/// NOTE: we cannot use INT64_MAX (std::numeric_limits<Poco::Timespan::TimeDiff>::max()),
	/// since it will be later passed to poll() which accept int timeout, and
	/// even though poll() accepts milliseconds and Timespan() accepts
	/// microseconds, let's use smaller maximum value just to avoid some possible
	/// issues, this should be enough anyway (it is ~24 days).
	if (remaining_time == 0)
		remaining_time = Poco::Timespan(std::numeric_limits<int>::max());
	return remaining_time;
}

bool SecureSocketImpl::mustRetry(int rc, int sslError, int socketError, Poco::Timespan& remaining_time)
{
	if (remaining_time == 0)
		return false;
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (rc <= 0)
	{
		switch (sslError)
		{
		case SSL_ERROR_WANT_READ:
			if (waitHere())
			{
				/// Charge the wait too, or a peer sending a byte before every timeout never
				/// depletes the budget.
				RemainingTimeCounter counter(remaining_time);
				if (_pSocket->pollImpl(remaining_time, Poco::Net::Socket::SELECT_READ))
					return true;
				else
					throw Poco::TimeoutException();
			}
			break;
		case SSL_ERROR_WANT_WRITE:
			if (waitHere())
			{
				RemainingTimeCounter counter(remaining_time);
				if (_pSocket->pollImpl(remaining_time, Poco::Net::Socket::SELECT_WRITE))
					return true;
				else
					throw Poco::TimeoutException();
			}
			break;
		/// NOTE: POCO_EINTR is the same as SSL_ERROR_WANT_READ (at least in
		/// OpenSSL), so this likely dead code, but let's leave it for
		/// compatibility with other implementations
		case SSL_ERROR_SYSCALL:
			return socketError == POCO_EAGAIN || socketError == POCO_EINTR;
		default:
			/// `errno` is only meaningful for `SSL_ERROR_SYSCALL`; other errors must not
			/// be retried because of a leftover `EINTR`, especially `SSL_ERROR_SSL`.
			return false;
		}
	}
	return false;
}


int SecureSocketImpl::handleError(int rc, int sslError, int error, unsigned long errorCode)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (rc > 0) return rc;

	switch (sslError)
	{
	case SSL_ERROR_ZERO_RETURN:
		return 0;
	case SSL_ERROR_WANT_READ:
		return SecureStreamSocket::ERR_SSL_WANT_READ;
	case SSL_ERROR_WANT_WRITE:
		return SecureStreamSocket::ERR_SSL_WANT_WRITE;
	case SSL_ERROR_WANT_CONNECT:
	case SSL_ERROR_WANT_ACCEPT:
	case SSL_ERROR_WANT_X509_LOOKUP:
		// these should not occur
		_fatalError = true;
		poco_bugcheck();
		return rc;
	case SSL_ERROR_SYSCALL:
		_fatalError = true;
		if (error != 0)
		{
			SocketImpl::error(error);
		}
		[[fallthrough]];
	case SSL_ERROR_SSL:
	default:
		{
			_fatalError = true;
			if (errorCode == 0)
			{
				if (rc == 0)
				{
					// Most web browsers do this, don't report an error
					if (_pContext->isForServerUse())
						return 0;
					else
						throw SSLConnectionUnexpectedlyClosedException();
				}
				else if (rc == -1)
				{
					throw SSLConnectionUnexpectedlyClosedException();
				}
				else
				{
					SecureStreamSocketImpl::error(Poco::format("The BIO reported an error: %d", rc));
				}
			}
			else
			{
				char buffer[256];
				ERR_error_string_n(errorCode, buffer, sizeof(buffer));
				std::string msg(buffer);
				throw SSLException(msg);
			}
		}
 		break;
	}
	return rc;
}


void SecureSocketImpl::setPeerHostName(const std::string& peerHostName)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	_peerHostName = peerHostName;
}


void SecureSocketImpl::setServerNameIndication(const std::string& serverName)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	_serverNameIndication = serverName;
}


std::string SecureSocketImpl::getServerNameIndication() const
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (!_pSSL)
		return {};

	const char * serverName = SSL_get_servername(_pSSL, TLSEXT_NAMETYPE_host_name);
	return serverName ? std::string(serverName) : std::string();
}


void SecureSocketImpl::reset()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	close();
	if (_pSSL)
	{
		SSL_free(_pSSL);
		_pSSL = nullptr;
	}
	/// The filter was freed with the BIO of `_pSSL`.
	_nonBlockingFilter = nullptr;
	_nowWriteLength = 0;
	_nowReceiveEnded = false;
	_fatalError = false;
}


void SecureSocketImpl::abort()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	_pSocket->shutdown();
}


Session::Ptr SecureSocketImpl::currentSession()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (_pSSL)
	{
		SSL_SESSION* pSession = SSL_get1_session(_pSSL);
		if (pSession)
		{
			if (_pSession && pSession == _pSession->sslSession())
			{
				SSL_SESSION_free(pSession);
				return _pSession;
			}
			else return new Session(pSession);
		}
	}
	return 0;
}


void SecureSocketImpl::useSession(Session::Ptr pSession)
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	_pSession = pSession;
}


bool SecureSocketImpl::sessionWasReused()
{
	std::lock_guard<std::recursive_mutex> lock(_mutex);
	if (_pSSL)
		return SSL_session_reused(_pSSL) != 0;
	else
		return false;
}

void SecureSocketImpl::setBlocking(bool flag)
{
    _pSocket->setBlocking(flag);
}

bool SecureSocketImpl::getBlocking() const
{
    return _pSocket->getBlocking();
}


} } // namespace Poco::Net
