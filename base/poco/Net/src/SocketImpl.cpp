//
// SocketImpl.cpp
//
// Library: Net
// Package: Sockets
// Module:  SocketImpl
//
// Copyright (c) 2005-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/SocketImpl.h"
#include "Poco/Net/NetException.h"
#include "Poco/Net/StreamSocketImpl.h"
#include "Poco/NumberFormatter.h"
#include "Poco/Timestamp.h"
#include "Poco/ErrorHandler.h"
#include <string.h> // FD_SET needs memset on some platforms, so we can't use <cstring>
#include <algorithm>
#include <limits>


#if   defined(POCO_OS_FAMILY_UNIX)
#ifndef POCO_HAVE_FD_POLL
#define POCO_HAVE_FD_POLL 1
#endif
#endif


#if defined(POCO_HAVE_FD_POLL)
#include <poll.h>
#include "Poco/Net/WaitUntilDeadline.h"
#endif


#if defined(sun) || defined(__sun) || defined(__sun__)
#include <unistd.h>
#include <stropts.h>
#endif




using Poco::IOException;
using Poco::TimeoutException;
using Poco::InvalidArgumentException;
using Poco::NumberFormatter;
using Poco::Timespan;


namespace Poco {
namespace Net {


namespace
{
	/// The peer address for an error message, or an empty string if it is unavailable
	/// (e.g. the socket is not connected). Never throws, so that it does not replace the original error.
	std::string peerAddressForErrorMessage(SocketImpl & socket)
	{
		try
		{
			return socket.peerAddress().toString();
		}
		catch (...)
		{
			return {};
		}
	}
}


SocketImpl::SocketImpl():
	_sockfd(POCO_INVALID_SOCKET),
	_blocking(true),
	_recvThrottlerBudget(0),
	_sndThrottlerBudget(0)
{
}


SocketImpl::SocketImpl(poco_socket_t sockfd):
	_sockfd(sockfd),
	_blocking(true),
	_recvThrottlerBudget(0),
	_sndThrottlerBudget(0)
{
}


SocketImpl::~SocketImpl()
{
	close();
}


SocketImpl* SocketImpl::acceptConnection(SocketAddress& clientAddr)
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	sockaddr_storage buffer;
	struct sockaddr* pSA = reinterpret_cast<struct sockaddr*>(&buffer);
	poco_socklen_t saLen = sizeof(buffer);
	poco_socket_t sd;
	// Accepted sockets must not be inherited by processes the server starts.
	do
	{
#ifdef SOCK_CLOEXEC
		sd = ::accept4(_sockfd, pSA, &saLen, SOCK_CLOEXEC);
#else
		sd = ::accept(_sockfd, pSA, &saLen);
#endif
	}
	while (sd == POCO_INVALID_SOCKET && lastError() == POCO_EINTR);
	if (sd != POCO_INVALID_SOCKET)
	{
#if defined(POCO_OS_FAMILY_WINDOWS)
		// A socket is a handle on Windows, and Winsock creates it inheritable.
		if (!::SetHandleInformation(reinterpret_cast<HANDLE>(sd), HANDLE_FLAG_INHERIT, 0))
		{
			int err = static_cast<int>(::GetLastError());
			poco_closesocket(sd);
			error(err); // will throw
		}
#elif !defined(SOCK_CLOEXEC)
		if (::fcntl(sd, F_SETFD, FD_CLOEXEC) == -1)
		{
			int err = lastError();
			poco_closesocket(sd);
			error(err); // will throw
		}
#endif
		clientAddr = SocketAddress(pSA, saLen);
		return new StreamSocketImpl(sd);
	}
	error(); // will throw
	return 0;
}


void SocketImpl::connect(const SocketAddress& address)
{
	if (_sockfd == POCO_INVALID_SOCKET)
	{
		init(address.af());
	}
	int rc;
	do
	{
		rc = ::connect(_sockfd, address.addr(), address.length());
	}
	while (rc != 0 && lastError() == POCO_EINTR);
	if (rc != 0)
	{
		int err = lastError();
		error(err, address.toString());
	}
}


void SocketImpl::connect(const SocketAddress& address, const Poco::Timespan& timeout)
{
	if (_sockfd == POCO_INVALID_SOCKET)
	{
		init(address.af());
	}
	setBlocking(false);
	try
	{
		int rc = ::connect(_sockfd, address.addr(), address.length());
		if (rc != 0)
		{
			int err = lastError();
			if (err != POCO_EINPROGRESS && err != POCO_EWOULDBLOCK)
				error(err, address.toString());
			if (!poll(timeout, SELECT_READ | SELECT_WRITE | SELECT_ERROR))
				throw Poco::TimeoutException("connect timed out", address.toString());
			err = socketError();
			if (err != 0) error(err, address.toString());
		}
	}
	catch (Poco::Exception&)
	{
		setBlocking(true);
		throw;
	}
	setBlocking(true);
}


void SocketImpl::connectNB(const SocketAddress& address)
{
	if (_sockfd == POCO_INVALID_SOCKET)
	{
		init(address.af());
	}
	setBlocking(false);
	int rc = ::connect(_sockfd, address.addr(), address.length());
	if (rc != 0)
	{
		int err = lastError();
		if (err != POCO_EINPROGRESS && err != POCO_EWOULDBLOCK)
			error(err, address.toString());
	}
}


void SocketImpl::bind(const SocketAddress& address, bool reuseAddress)
{
	bind(address, reuseAddress, reuseAddress);
}


void SocketImpl::bind(const SocketAddress& address, bool reuseAddress, bool reusePort)
{
	if (_sockfd == POCO_INVALID_SOCKET)
	{
		init(address.af());
	}
	if (reuseAddress)
		setReuseAddress(true);
    if (reusePort)
		setReusePort(true);
	int rc = ::bind(_sockfd, address.addr(), address.length());
	if (rc != 0) error(address.toString());
}


void SocketImpl::bind6(const SocketAddress& address, bool reuseAddress, bool ipV6Only)
{
    bind6(address, reuseAddress, true, ipV6Only);
}


void SocketImpl::bind6(const SocketAddress& address, bool reuseAddress, bool reusePort, bool ipV6Only)
{
#if defined(POCO_HAVE_IPv6)
	if (address.family() != SocketAddress::IPv6)
		throw Poco::InvalidArgumentException("SocketAddress must be an IPv6 address");

	if (_sockfd == POCO_INVALID_SOCKET)
	{
		init(address.af());
	}
#ifdef IPV6_V6ONLY
	setOption(IPPROTO_IPV6, IPV6_V6ONLY, ipV6Only ? 1 : 0);
#else
	if (ipV6Only) throw Poco::NotImplementedException("IPV6_V6ONLY not defined.");
#endif
	if (reuseAddress)
		setReuseAddress(true);
    if (reusePort)
		setReusePort(true);
	int rc = ::bind(_sockfd, address.addr(), address.length());
	if (rc != 0) error(address.toString());
#else
	throw Poco::NotImplementedException("No IPv6 support available");
#endif
}


void SocketImpl::listen(int backlog)
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = ::listen(_sockfd, backlog);
	if (rc != 0) error();
}


void SocketImpl::close()
{
	if (_sockfd != POCO_INVALID_SOCKET)
	{
		poco_closesocket(_sockfd);
		_sockfd = POCO_INVALID_SOCKET;
	}
	_heldSendError = 0;
}


void SocketImpl::shutdownReceive()
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = ::shutdown(_sockfd, 0);
	if (rc != 0) error();
}


void SocketImpl::shutdownSend()
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = ::shutdown(_sockfd, 1);
	if (rc != 0) error();
}


void SocketImpl::shutdown()
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = ::shutdown(_sockfd, 2);
	if (rc != 0) error();
}


bool SocketImpl::emulatedDontWaitWouldBlock([[maybe_unused]] int flags, [[maybe_unused]] int mode)
{
#if defined(POCO_MSG_DONTWAIT_IS_EMULATED)
	/// Winsock has no per-call nonblocking flag: whether a call blocks is a property of the
	/// socket, set with `ioctlsocket(FIONBIO)`. `MSG_DONTWAIT` is therefore stripped before every
	/// syscall (`stripEmulatedSocketFlags`), and without the check below that would silently turn
	/// a "do not wait" call into a blocking one. Instead ask, with a zero timeout, whether the
	/// socket is ready, and report the would-block case exactly as the platform would - the same
	/// shape as `connectionOpen` above and `DB::Socket::peek`.
	///
	/// Flipping the socket to nonblocking around the call would be exact rather than
	/// approximate, but it mutates state shared with every other user of the same socket,
	/// including one already parked in a blocking call on another thread. Readiness can in
	/// principle be lost between the poll and the syscall if a second thread drains the socket
	/// first, which no caller of `MSG_DONTWAIT` does - it exists to serve one reader or writer
	/// that does not want to wait.
	if ((flags & MSG_DONTWAIT) == 0)
		return false;

	/// A socket Winsock already considers nonblocking needs no emulation: the syscall returns
	/// `WSAEWOULDBLOCK` by itself.
	if (!_blocking)
		return false;

	Poco::Timespan noWait(0);
	if (pollImpl(noWait, mode))
		return false;

	WSASetLastError(WSAEWOULDBLOCK);
	return true;
#else
	return false;
#endif
}


/// Socket I/O functions (sendBytes, receiveBytes, sendTo, receiveFrom) use poll()
/// with manual timeout tracking before each syscall to handle EINTR correctly.
///
/// Problem: When a signal (e.g., from CPU profiler running every N seconds) interrupts
/// a blocking send/recv, the syscall returns EINTR. Simply retrying the syscall would
/// restart the kernel's SO_SNDTIMEO/SO_RCVTIMEO timer, making timeouts longer than N
/// ineffective — the operation could block indefinitely.
///
/// Solution: We track elapsed time ourselves and use poll() with the remaining timeout
/// before each syscall attempt. This ensures the total wait time respects the configured
/// timeout regardless of how many EINTR interruptions occur.
int SocketImpl::sendBytes(const void* buffer, int length, int flags)
{
#if defined(POCO_MSG_DONTWAIT_IS_EMULATED)
	/// The emulation in `emulatedDontWaitWouldBlock` is exact for receiving, where `recv` returns
	/// whatever is buffered, but not for a stream send: a writable socket may have room for only
	/// part of `length`, and Winsock's blocking `send` then waits until all of it is accepted. A
	/// send that must not wait needs a nonblocking socket, so refuse instead of blocking.
	if (_blocking && (flags & MSG_DONTWAIT) != 0)
		throw Poco::NotImplementedException("MSG_DONTWAIT for a send on a blocking stream socket on Windows, use a nonblocking socket");
#endif
    bool blocking = _blocking && (flags & MSG_DONTWAIT) == 0;

	throttleSend(length, blocking);

	Poco::Timespan remainingTime(_sndTimeout);
	bool needPoll = blocking;
	int rc;
	int err = 0;
	do
	{
		if (needPoll && remainingTime.totalMicroseconds() > 0)
		{
			if (!pollImpl(remainingTime, SELECT_WRITE))
				throw TimeoutException("send timed out", peerAddressForErrorMessage(*this));
		}

		if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();
		/// The call should complete quickly since poll indicated the socket is ready.
		/// Socket timeout (SO_SNDTIMEO) serves as a safeguard against unexpected blocking.
		Poco::Timestamp start;
		if (emulatedDontWaitWouldBlock(flags, SELECT_WRITE))
		{
			rc = -1;
			err = lastError();
		}
		else
		{
			rc = ::send(_sockfd, reinterpret_cast<const char*>(buffer), length, stripEmulatedSocketFlags(flags));
			if (rc < 0)
				err = lastError();
		}
		if (blocking && rc < 0 && err == POCO_EINTR)
		{
			remainingTime -= Poco::Timestamp() - start;
			if (remainingTime.totalMicroseconds() <= 0)
				throw TimeoutException("send timed out", peerAddressForErrorMessage(*this));
			needPoll = true;
		}
	}
	while (blocking && rc < 0 && err == POCO_EINTR);
	if (rc < 0)
	{
		if ((err == POCO_EAGAIN || err == POCO_EWOULDBLOCK) && !blocking)
			;
		else if (err == POCO_EAGAIN || err == POCO_ETIMEDOUT)
			throw TimeoutException("send timed out", peerAddressForErrorMessage(*this), err);
		else
			error(err, peerAddressForErrorMessage(*this));
	}

	useSendThrottlerBudget(rc);

	return rc;
}


int SocketImpl::receiveBytes(void* buffer, int length, int flags)
{
	bool blocking = _blocking && (flags & MSG_DONTWAIT) == 0;
	Poco::Timespan remainingTime(_recvTimeout);
	bool needPoll = blocking;

	throttleRecv(length, blocking);

	int rc;
	int err = 0;
	do
	{
		if (needPoll && remainingTime.totalMicroseconds() > 0)
		{
			if (!pollImpl(remainingTime, SELECT_READ))
				throw TimeoutException("receive timed out", peerAddressForErrorMessage(*this));
		}

		if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();
		/// The call should complete quickly since poll indicated the socket is ready.
		/// Socket timeout (SO_RCVTIMEO) serves as a safeguard against unexpected blocking.
		Poco::Timestamp start;
		if (emulatedDontWaitWouldBlock(flags, SELECT_READ))
		{
			rc = -1;
			err = lastError();
		}
		else
		{
			rc = ::recv(_sockfd, reinterpret_cast<char*>(buffer), length, stripEmulatedSocketFlags(flags));
			if (rc < 0)
				err = lastError();
		}
		if (blocking && rc < 0 && err == POCO_EINTR)
		{
			remainingTime -= Poco::Timestamp() - start;
			if (remainingTime.totalMicroseconds() <= 0)
				throw TimeoutException("receive timed out", peerAddressForErrorMessage(*this));
			needPoll = true;
		}
	}
	while (blocking && rc < 0 && err == POCO_EINTR);
	if (rc < 0)
	{
		if ((err == POCO_EAGAIN || err == POCO_EWOULDBLOCK) && !blocking)
			;
		else if (err == POCO_EAGAIN || err == POCO_ETIMEDOUT)
			throw TimeoutException("receive timed out", peerAddressForErrorMessage(*this), err);
		else
			error(err, peerAddressForErrorMessage(*this));
	}

	useRecvThrottlerBudget(rc);

	return rc;
}


int SocketImpl::sendTo(const void* buffer, int length, const SocketAddress& address, int flags)
{
	bool blocking = _blocking && (flags & MSG_DONTWAIT) == 0;

	throttleSend(length, blocking);

	Poco::Timespan remainingTime(_sndTimeout);
	bool needPoll = false;
	int rc;
	int err = 0;
	do
	{
		if (needPoll && remainingTime.totalMicroseconds() > 0)
		{
			if (!pollImpl(remainingTime, SELECT_WRITE))
				throw TimeoutException("sendTo timed out", address.toString());
		}

		if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();
		/// The call should complete quickly since poll indicated the socket is ready.
		/// Socket timeout (SO_SNDTIMEO) serves as a safeguard against unexpected blocking.
		Poco::Timestamp start;
		if (emulatedDontWaitWouldBlock(flags, SELECT_WRITE))
		{
			rc = -1;
			err = lastError();
		}
		else
		{
			rc = ::sendto(_sockfd, reinterpret_cast<const char*>(buffer), length, stripEmulatedSocketFlags(flags), address.addr(), address.length());
			if (rc < 0)
				err = lastError();
		}
		if (blocking && rc < 0 && err == POCO_EINTR)
		{
			remainingTime -= Poco::Timestamp() - start;
			if (remainingTime.totalMicroseconds() <= 0)
				throw TimeoutException("sendTo timed out", address.toString());
			needPoll = true;
		}
	}
	while (blocking && rc < 0 && err == POCO_EINTR);
	if (rc < 0)
	{
		if ((err == POCO_EAGAIN || err == POCO_EWOULDBLOCK) && !blocking)
			;
		else if (err == POCO_EAGAIN || err == POCO_ETIMEDOUT)
			throw TimeoutException("sendTo timed out", address.toString(), err);
		else
			error(err, address.toString());
	}

	useSendThrottlerBudget(rc);

	return rc;
}


int SocketImpl::receiveFrom(void* buffer, int length, SocketAddress& address, int flags)
{
	bool blocking = _blocking && (flags & MSG_DONTWAIT) == 0;
	Poco::Timespan remainingTime(_recvTimeout);
	bool needPoll = blocking;

	throttleRecv(length, blocking);

	sockaddr_storage abuffer;
	struct sockaddr* pSA = reinterpret_cast<struct sockaddr*>(&abuffer);
	poco_socklen_t saLen = sizeof(abuffer);
	int rc;
	int err = 0;
	do
	{
		if (needPoll && remainingTime.totalMicroseconds() > 0)
		{
			if (!pollImpl(remainingTime, SELECT_READ))
				throw TimeoutException("receiveFrom timed out", peerAddressForErrorMessage(*this));
		}

		if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();
		/// The call should complete quickly since poll indicated the socket is ready.
		/// Socket timeout (SO_RCVTIMEO) serves as a safeguard against unexpected blocking.
		Poco::Timestamp start;
		if (emulatedDontWaitWouldBlock(flags, SELECT_READ))
		{
			rc = -1;
			err = lastError();
		}
		else
		{
			rc = ::recvfrom(_sockfd, reinterpret_cast<char*>(buffer), length, stripEmulatedSocketFlags(flags), pSA, &saLen);
			if (rc < 0)
				err = lastError();
		}
		if (blocking && rc < 0 && err == POCO_EINTR)
		{
			remainingTime -= Poco::Timestamp() - start;
			if (remainingTime.totalMicroseconds() <= 0)
				throw TimeoutException("receiveFrom timed out", peerAddressForErrorMessage(*this));
			needPoll = true;
		}
	}
	while (blocking && rc < 0 && err == POCO_EINTR);
	if (rc >= 0)
	{
		address = SocketAddress(pSA, saLen);
	}
	else
	{
		if ((err == POCO_EAGAIN || err == POCO_EWOULDBLOCK) && !blocking)
			;
		else if (err == POCO_EAGAIN || err == POCO_ETIMEDOUT)
			throw TimeoutException("receiveFrom timed out", peerAddressForErrorMessage(*this), err);
		else
			error(err, peerAddressForErrorMessage(*this));
	}

	useRecvThrottlerBudget(rc);

	return rc;
}


void SocketImpl::sendUrgent(unsigned char data)
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = ::send(_sockfd, reinterpret_cast<const char*>(&data), sizeof(data), MSG_OOB);
	if (rc < 0)
	{
		int err = lastError();
		error(err, peerAddressForErrorMessage(*this));
	}
}


int SocketImpl::available()
{
	int result = 0;
	ioctl(FIONREAD, result);
	return result;
}


bool SocketImpl::secure() const
{
	return false;
}


bool SocketImpl::supportsExternalPolling() const
{
	return true;
}


bool SocketImpl::supportsNonBlocking() const
{
	return true;
}


bool SocketImpl::connectionOpen()
{
	if (_sockfd == POCO_INVALID_SOCKET)
		return false;

	char b = 0;

#if defined(POCO_MSG_DONTWAIT_IS_EMULATED)
	/// `MSG_DONTWAIT` does not reach Winsock, so a bare `MSG_PEEK` on a blocking socket would
	/// wait for data to arrive. Ask first whether anything is readable, with no timeout: if
	/// nothing is, the connection is open and simply idle, which is what `POCO_EAGAIN` stands
	/// for below.
	Poco::Timespan noWait(0);
	if (!pollImpl(noWait, SELECT_READ))
		return true;
#endif

	int rc = ::recv(_sockfd, &b, 1, stripEmulatedSocketFlags(MSG_DONTWAIT | MSG_PEEK));
	if (rc > 0)
		return true;
	if (rc == 0)
		return false;

	int err = lastError();
	return err == POCO_EAGAIN || err == POCO_EWOULDBLOCK;
}


bool SocketImpl::pollImpl(Poco::Timespan& remainingTime, int mode)
{
	poco_socket_t sockfd = _sockfd;
	if (sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

#if defined(POCO_HAVE_FD_POLL)

	pollfd pollBuf;

	memset(&pollBuf, 0, sizeof(pollfd));
	pollBuf.fd = _sockfd;
	if (mode & SELECT_READ) pollBuf.events |= POLLIN;
	if (mode & SELECT_WRITE) pollBuf.events |= POLLOUT;

	/// A wait that ends ready does not lower `remainingTime`: callers that count their waits charge it themselves.
	Poco::Timespan waitTime = remainingTime;
	int rc = waitUntilDeadline(waitTime, [&](int timeoutMs) { return ::poll(&pollBuf, 1, timeoutMs); });
	if (rc < 0) error();
	if (rc == 0) remainingTime = waitTime;
	return rc > 0;

#else

	fd_set fdRead;
	fd_set fdWrite;
	fd_set fdExcept;
	FD_ZERO(&fdRead);
	FD_ZERO(&fdWrite);
	FD_ZERO(&fdExcept);
	if (mode & SELECT_READ)
	{
		FD_SET(sockfd, &fdRead);
	}
	if (mode & SELECT_WRITE)
	{
		FD_SET(sockfd, &fdWrite);
	}
	if (mode & SELECT_ERROR)
	{
		FD_SET(sockfd, &fdExcept);
	}
	int errorCode = POCO_ENOERR;
	int rc;
	do
	{
		struct timeval tv;
		/// `totalSeconds()` returns a 32-bit int, which would overflow for large timeouts.
		const Poco::Timespan::TimeDiff total_usec = remainingTime.totalMicroseconds();
		tv.tv_sec  = (long) std::min(total_usec / 1000000, static_cast<Poco::Timespan::TimeDiff>(std::numeric_limits<long>::max()));
		tv.tv_usec = (long) (total_usec % 1000000);
		Poco::Timestamp start;
		rc = ::select(int(sockfd) + 1, &fdRead, &fdWrite, &fdExcept, &tv);
		if (rc < 0 && (errorCode = lastError()) == POCO_EINTR)
		{
			Poco::Timestamp end;
			Poco::Timespan waited = end - start;
			if (waited < remainingTime)
				remainingTime -= waited;
			else
				remainingTime = 0;
		}
	}
	while (rc < 0 && errorCode == POCO_EINTR);
	if (rc < 0) error(errorCode);
	return rc > 0;

#endif // POCO_HAVE_FD_POLL
}

bool SocketImpl::poll(const Poco::Timespan& timeout, int mode)
{
	Poco::Timespan remainingTime(timeout);
	return pollImpl(remainingTime, mode);
}


int SocketImpl::waitForSendOrReceive(Poco::Timespan& timeout, int mode)
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();
	if ((mode & (SELECT_READ | SELECT_WRITE)) == 0)
		throw InvalidArgumentException("waitForSendOrReceive needs SELECT_READ, SELECT_WRITE or both");

#if defined(POCO_HAVE_FD_POLL)
	pollfd pollBuf{};
	pollBuf.fd = _sockfd;
	if (mode & SELECT_READ) pollBuf.events |= POLLIN;
	if (mode & SELECT_WRITE) pollBuf.events |= POLLOUT;

	const int rc = waitUntilDeadline(timeout, [&](int timeoutMs) { return ::poll(&pollBuf, 1, timeoutMs); });
	if (rc < 0) error(lastError());
	if (rc == 0)
	{
		timeout = 0;
		return 0;
	}
	if (pollBuf.revents & POLLNVAL) throw InvalidSocketException();
	int ready = 0;
	if (pollBuf.revents & (POLLERR | POLLHUP)) ready = mode & (SELECT_READ | SELECT_WRITE);
	if (pollBuf.revents & POLLIN) ready |= SELECT_READ;
	if (pollBuf.revents & POLLOUT) ready |= SELECT_WRITE;
	return ready;
#else
	/// Windows: `select`, as `pollImpl` above. A socket with an error - a failed connection - is
	/// reported in the exception set, and is then ready for whatever was asked, like `POLLERR` above.
	while (true)
	{
		fd_set fdRead;
		fd_set fdWrite;
		fd_set fdExcept;
		FD_ZERO(&fdRead);
		FD_ZERO(&fdWrite);
		FD_ZERO(&fdExcept);
		if (mode & SELECT_READ) FD_SET(_sockfd, &fdRead);
		if (mode & SELECT_WRITE) FD_SET(_sockfd, &fdWrite);
		FD_SET(_sockfd, &fdExcept);

		/// A negative timeout waits indefinitely.
		struct timeval tv;
		struct timeval * tvPtr = nullptr;
		if (timeout.totalMicroseconds() >= 0)
		{
			tv.tv_sec = static_cast<long>(timeout.totalSeconds());
			tv.tv_usec = static_cast<long>(timeout.useconds());
			tvPtr = &tv;
		}

		Poco::Timestamp start;
		int rc = ::select(static_cast<int>(_sockfd) + 1, &fdRead, &fdWrite, &fdExcept, tvPtr);
		int err = rc < 0 ? lastError() : 0;
		if (timeout.totalMicroseconds() > 0)
		{
			Poco::Timespan waited = Poco::Timestamp() - start;
			timeout = waited < timeout ? timeout - waited : Poco::Timespan(0);
		}

		if (rc > 0)
		{
			int ready = 0;
			if (FD_ISSET(_sockfd, &fdExcept)) ready = mode & (SELECT_READ | SELECT_WRITE);
			if (FD_ISSET(_sockfd, &fdRead)) ready |= SELECT_READ;
			if (FD_ISSET(_sockfd, &fdWrite)) ready |= SELECT_WRITE;
			return ready;
		}
		if (rc == 0)
		{
			timeout = 0;
			return 0;
		}
		if (err != POCO_EINTR) error(err);
	}
#endif
}


int SocketImpl::sendNow(const void* buffer, int length)
{
	if (length <= 0) throw InvalidArgumentException("sendNow needs a positive length");
	if (_heldSendError != 0) return -1;
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	/// A non-blocking throttle only books the budget, and would never slow the send down.
	throttleSend(length, true);
	const int rc = sendNowUnthrottled(buffer, length);
	if (rc > 0)
		useSendThrottlerBudget(rc);
	return rc;
}


int SocketImpl::sendNowUnthrottled(const void* buffer, int length)
{
	if (length <= 0) throw InvalidArgumentException("sendNow needs a positive length");
	if (_heldSendError != 0) return -1;
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int flags = MSG_DONTWAIT;
#if defined(MSG_NOSIGNAL)
	flags |= MSG_NOSIGNAL;
#endif
	int rc = 0;
	int err = 0;
	do
	{
		if (emulatedDontWaitWouldBlock(flags, SELECT_WRITE))
		{
			rc = -1;
			err = lastError();
		}
		else
		{
			rc = ::send(_sockfd, reinterpret_cast<const char*>(buffer), length, stripEmulatedSocketFlags(flags));
			err = rc < 0 ? lastError() : 0;
		}
	}
	while (rc < 0 && err == POCO_EINTR);

	if (rc < 0)
	{
		if (err == POCO_EAGAIN || err == POCO_EWOULDBLOCK)
			return 0;
		_heldSendError = err;
		return -1;
	}
	_bytesSentNow += static_cast<Poco::UInt64>(rc);
	return rc;
}


Poco::UInt64 SocketImpl::bytesSentNow() const
{
	return _bytesSentNow;
}


int SocketImpl::receiveNow(void* buffer, int length)
{
	if (length <= 0) throw InvalidArgumentException("receiveNow needs a positive length");
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	throttleRecv(length, false);
	const int rc = receiveNowUnthrottled(buffer, length);
	if (rc > 0)
		useRecvThrottlerBudget(rc);
	return rc;
}


int SocketImpl::receiveNowUnthrottled(void* buffer, int length)
{
	if (length <= 0) throw InvalidArgumentException("receiveNow needs a positive length");
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = 0;
	int err = 0;
	do
	{
		if (emulatedDontWaitWouldBlock(MSG_DONTWAIT, SELECT_READ))
		{
			rc = -1;
			err = lastError();
		}
		else
		{
			rc = ::recv(_sockfd, reinterpret_cast<char*>(buffer), length, stripEmulatedSocketFlags(MSG_DONTWAIT));
			err = rc < 0 ? lastError() : 0;
		}
	}
	while (rc < 0 && err == POCO_EINTR);

	if (rc < 0)
	{
		if (err == POCO_EAGAIN || err == POCO_EWOULDBLOCK)
			return 0;
		if (err == POCO_ETIMEDOUT)
			throw TimeoutException(err);
		error(err);
	}
	if (rc == 0)
		return -1;
	return rc;
}


void SocketImpl::throwHeldSendError()
{
	if (_heldSendError == 0)
		throw IllegalStateException("No send error is held");
	if (_heldSendError == POCO_ETIMEDOUT)
		throw TimeoutException();
	error(_heldSendError);
	/// `error` returns only for the code 0, which is checked above.
	throw IllegalStateException("The held send error did not throw");
}

void SocketImpl::setSendBufferSize(int size)
{
	setOption(SOL_SOCKET, SO_SNDBUF, size);
}


int SocketImpl::getSendBufferSize()
{
	int result;
	getOption(SOL_SOCKET, SO_SNDBUF, result);
	return result;
}


void SocketImpl::setReceiveBufferSize(int size)
{
	setOption(SOL_SOCKET, SO_RCVBUF, size);
}


int SocketImpl::getReceiveBufferSize()
{
	int result;
	getOption(SOL_SOCKET, SO_RCVBUF, result);
	return result;
}


void SocketImpl::setSendTimeout(const Poco::Timespan& timeout)
{
	setOption(SOL_SOCKET, SO_SNDTIMEO, timeout);
	_sndTimeout = timeout;
}


Poco::Timespan SocketImpl::getSendTimeout()
{
	return _sndTimeout;
}


void SocketImpl::setReceiveTimeout(const Poco::Timespan& timeout)
{
	setOption(SOL_SOCKET, SO_RCVTIMEO, timeout);
	_recvTimeout = timeout;
}


Poco::Timespan SocketImpl::getReceiveTimeout()
{
	return _recvTimeout;
}


void SocketImpl::setSendThrottler(const Poco::Net::ThrottlerPtr & throttler)
{
	_sndThrottlerBudget = 0; // Reset budget when a new throttler is set
	_sndThrottler = throttler;
}

Poco::Net::ThrottlerPtr SocketImpl::getSendThrottler()
{
	return _sndThrottler;
}


void SocketImpl::setReceiveThrottler(const Poco::Net::ThrottlerPtr & throttler)
{
	_recvThrottlerBudget = 0; // Reset budget when a new throttler is set
	_recvThrottler = throttler;
}


Poco::Net::ThrottlerPtr SocketImpl::getReceiveThrottler()
{
	return _recvThrottler;
}


SocketAddress SocketImpl::address()
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	sockaddr_storage buffer;
	struct sockaddr* pSA = reinterpret_cast<struct sockaddr*>(&buffer);
	poco_socklen_t saLen = sizeof(buffer);
	int rc = ::getsockname(_sockfd, pSA, &saLen);
	if (rc == 0)
		return SocketAddress(pSA, saLen);
	else
		error();
	return SocketAddress();
}


SocketAddress SocketImpl::peerAddress()
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	sockaddr_storage buffer;
	struct sockaddr* pSA = reinterpret_cast<struct sockaddr*>(&buffer);
	poco_socklen_t saLen = sizeof(buffer);
	int rc = ::getpeername(_sockfd, pSA, &saLen);
	if (rc == 0)
		return SocketAddress(pSA, saLen);
	else
		error();
	return SocketAddress();
}


void SocketImpl::setOption(int level, int option, int value)
{
	setRawOption(level, option, &value, sizeof(value));
}


void SocketImpl::setOption(int level, int option, unsigned value)
{
	setRawOption(level, option, &value, sizeof(value));
}


void SocketImpl::setOption(int level, int option, unsigned char value)
{
	setRawOption(level, option, &value, sizeof(value));
}


void SocketImpl::setOption(int level, int option, const IPAddress& value)
{
	setRawOption(level, option, value.addr(), value.length());
}


void SocketImpl::setOption(int level, int option, const Poco::Timespan& value)
{
#if defined(_WIN32)
	DWORD timeout = static_cast<DWORD>(value.totalMilliseconds());
	setRawOption(level, option, &timeout, sizeof(timeout));
#else
	struct timeval tv;
	/// `totalSeconds()` returns a 32-bit int, which would overflow for large timeouts.
	const Poco::Timespan::TimeDiff total_usec = value.totalMicroseconds();
	tv.tv_sec  = (long) std::min(total_usec / 1000000, static_cast<Poco::Timespan::TimeDiff>(std::numeric_limits<long>::max()));
	tv.tv_usec = (long) (total_usec % 1000000);

	setRawOption(level, option, &tv, sizeof(tv));
#endif
}


void SocketImpl::setRawOption(int level, int option, const void* value, poco_socklen_t length)
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = ::setsockopt(_sockfd, level, option, reinterpret_cast<const char*>(value), length);
	if (rc == -1) error();
}


void SocketImpl::getOption(int level, int option, int& value)
{
	poco_socklen_t len = sizeof(value);
	getRawOption(level, option, &value, len);
}


void SocketImpl::getOption(int level, int option, unsigned& value)
{
	poco_socklen_t len = sizeof(value);
	getRawOption(level, option, &value, len);
}


void SocketImpl::getOption(int level, int option, unsigned char& value)
{
	poco_socklen_t len = sizeof(value);
	getRawOption(level, option, &value, len);
}


void SocketImpl::getOption(int level, int option, Poco::Timespan& value)
{
#if defined(_WIN32)
	DWORD timeout;
	poco_socklen_t len = sizeof(timeout);
	getRawOption(level, option, &timeout, len);
	value = Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(timeout) * 1000);
#else
	struct timeval tv;
	poco_socklen_t len = sizeof(tv);
	getRawOption(level, option, &tv, len);
	value.assign(tv.tv_sec, tv.tv_usec);
#endif
}


void SocketImpl::getOption(int level, int option, IPAddress& value)
{
	char buffer[IPAddress::MAX_ADDRESS_LENGTH];
	poco_socklen_t len = sizeof(buffer);
	getRawOption(level, option, buffer, len);
	value = IPAddress(buffer, len);
}


void SocketImpl::getRawOption(int level, int option, void* value, poco_socklen_t& length)
{
	if (_sockfd == POCO_INVALID_SOCKET) throw InvalidSocketException();

	int rc = ::getsockopt(_sockfd, level, option, reinterpret_cast<char*>(value), &length);
	if (rc == -1) error();
}


void SocketImpl::setLinger(bool on, int seconds)
{
	struct linger l;
	l.l_onoff  = on ? 1 : 0;
	l.l_linger = seconds;
	setRawOption(SOL_SOCKET, SO_LINGER, &l, sizeof(l));
}


void SocketImpl::getLinger(bool& on, int& seconds)
{
	struct linger l;
	poco_socklen_t len = sizeof(l);
	getRawOption(SOL_SOCKET, SO_LINGER, &l, len);
	on      = l.l_onoff != 0;
	seconds = l.l_linger;
}


void SocketImpl::setNoDelay(bool flag)
{
	int value = flag ? 1 : 0;
	setOption(IPPROTO_TCP, TCP_NODELAY, value);
}


bool SocketImpl::getNoDelay()
{
	int value(0);
	getOption(IPPROTO_TCP, TCP_NODELAY, value);
	return value != 0;
}


void SocketImpl::setKeepAlive(bool flag)
{
	int value = flag ? 1 : 0;
	setOption(SOL_SOCKET, SO_KEEPALIVE, value);
}


bool SocketImpl::getKeepAlive()
{
	int value(0);
	getOption(SOL_SOCKET, SO_KEEPALIVE, value);
	return value != 0;
}


void SocketImpl::setReuseAddress(bool flag)
{
	int value = flag ? 1 : 0;
	setOption(SOL_SOCKET, SO_REUSEADDR, value);
}


bool SocketImpl::getReuseAddress()
{
	int value(0);
	getOption(SOL_SOCKET, SO_REUSEADDR, value);
	return value != 0;
}


void SocketImpl::setReusePort(bool flag)
{
#ifdef SO_REUSEPORT
	try
	{
		int value = flag ? 1 : 0;
		setOption(SOL_SOCKET, SO_REUSEPORT, value);
	}
	catch (IOException&)
	{
		// ignore error, since not all implementations
		// support SO_REUSEPORT, even if the macro
		// is defined.
	}
#endif
}


bool SocketImpl::getReusePort()
{
#ifdef SO_REUSEPORT
	int value(0);
	getOption(SOL_SOCKET, SO_REUSEPORT, value);
	return value != 0;
#else
	return false;
#endif
}


void SocketImpl::setOOBInline(bool flag)
{
	int value = flag ? 1 : 0;
	setOption(SOL_SOCKET, SO_OOBINLINE, value);
}


bool SocketImpl::getOOBInline()
{
	int value(0);
	getOption(SOL_SOCKET, SO_OOBINLINE, value);
	return value != 0;
}


void SocketImpl::setBroadcast(bool flag)
{
	int value = flag ? 1 : 0;
	setOption(SOL_SOCKET, SO_BROADCAST, value);
}


bool SocketImpl::getBroadcast()
{
	int value(0);
	getOption(SOL_SOCKET, SO_BROADCAST, value);
	return value != 0;
}


void SocketImpl::setBlocking(bool flag)
{
#if !defined(POCO_OS_FAMILY_UNIX)
	int arg = flag ? 0 : 1;
	ioctl(FIONBIO, arg);
#else
	int arg = fcntl(F_GETFL);
	long flags = arg & ~O_NONBLOCK;
	if (!flag) flags |= O_NONBLOCK;
	(void) fcntl(F_SETFL, flags);
#endif
	_blocking = flag;
}


int SocketImpl::socketError()
{
	int result(0);
	getOption(SOL_SOCKET, SO_ERROR, result);
	return result;
}


void SocketImpl::init(int af)
{
	// Sockets must not be inherited by processes the server starts.
#ifdef SOCK_CLOEXEC
	initSocket(af, SOCK_STREAM|SOCK_CLOEXEC);
#else
	initSocket(af, SOCK_STREAM);
#if !defined(POCO_OS_FAMILY_WINDOWS)
	if (::fcntl(_sockfd, F_SETFD, FD_CLOEXEC) == -1)
	{
		int err = lastError();
		close();
		error(err); // will throw
	}
#endif
#endif
}


void SocketImpl::initSocket(int af, int type, int proto)
{
	poco_assert (_sockfd == POCO_INVALID_SOCKET);

	_sockfd = ::socket(af, type, proto);
	if (_sockfd == POCO_INVALID_SOCKET)
		error();

#if defined(__MACH__) && defined(__APPLE__) || defined(__FreeBSD__)
	// SIGPIPE sends a signal that if unhandled (which is the default)
	// will crash the process. This only happens on UNIX, and not Linux.
	//
	// In order to have POCO sockets behave the same across platforms, it is
	// best to just ignore SIGPIPE altogether.
	setOption(SOL_SOCKET, SO_NOSIGPIPE, 1);
#endif
}


void SocketImpl::ioctl(poco_ioctl_request_t request, int& arg)
{
#if defined(POCO_OS_FAMILY_WINDOWS)
	int rc = ioctlsocket(_sockfd, request, reinterpret_cast<u_long*>(&arg));
#else
	int rc = ::ioctl(_sockfd, request, &arg);
#endif
	if (rc != 0) error();
}


void SocketImpl::ioctl(poco_ioctl_request_t request, void* arg)
{
#if defined(POCO_OS_FAMILY_WINDOWS)
	int rc = ioctlsocket(_sockfd, request, reinterpret_cast<u_long*>(arg));
#else
	int rc = ::ioctl(_sockfd, request, arg);
#endif
	if (rc != 0) error();
}


#if defined(POCO_OS_FAMILY_UNIX)
int SocketImpl::fcntl(poco_fcntl_request_t request)
{
	int rc = ::fcntl(_sockfd, request);
	if (rc == -1) error();
	return rc;
}


int SocketImpl::fcntl(poco_fcntl_request_t request, long arg)
{
	int rc = ::fcntl(_sockfd, request, arg);
	if (rc == -1) error();
	return rc;
}
#endif


void SocketImpl::reset(poco_socket_t aSocket)
{
	_sockfd = aSocket;
	_heldSendError = 0;
}


void SocketImpl::error()
{
	int err = lastError();
	std::string empty;
	error(err, empty);
}


void SocketImpl::error(const std::string& arg)
{
	error(lastError(), arg);
}


void SocketImpl::error(int code)
{
	std::string arg;
	error(code, arg);
}


void SocketImpl::error(int code, const std::string& arg)
{
	switch (code)
	{
	case POCO_ENOERR: return;
	case POCO_ESYSNOTREADY:
		throw NetException("Net subsystem not ready", code);
	case POCO_ENOTINIT:
		throw NetException("Net subsystem not initialized", code);
	case POCO_EINTR:
		throw IOException("Interrupted", code);
	case POCO_EACCES:
		throw IOException("Permission denied", code);
	case POCO_EFAULT:
		throw IOException("Bad address", arg, code);
	case POCO_EINVAL:
		throw InvalidArgumentException("Invalid argument", arg, code);
	case POCO_EMFILE:
		throw IOException("Too many open files", code);
	case POCO_EWOULDBLOCK:
		throw IOException("Operation would block", code);
	case POCO_EINPROGRESS:
		throw IOException("Operation now in progress", code);
	case POCO_EALREADY:
		throw IOException("Operation already in progress", code);
	case POCO_ENOTSOCK:
		throw IOException("Socket operation attempted on non-socket", arg, code);
	case POCO_EDESTADDRREQ:
		throw NetException("Destination address required", arg, code);
	case POCO_EMSGSIZE:
		throw NetException("Message too long", code);
	case POCO_EPROTOTYPE:
		throw NetException("Wrong protocol type", arg, code);
	case POCO_ENOPROTOOPT:
		throw NetException("Protocol not available", arg, code);
	case POCO_EPROTONOSUPPORT:
		throw NetException("Protocol not supported", arg, code);
	case POCO_ESOCKTNOSUPPORT:
		throw NetException("Socket type not supported", arg, code);
	case POCO_ENOTSUP:
		throw NetException("Operation not supported", code);
	case POCO_EPFNOSUPPORT:
		throw NetException("Protocol family not supported", code);
	case POCO_EAFNOSUPPORT:
		throw NetException("Address family not supported", arg, code);
	case POCO_EADDRINUSE:
		throw NetException("Address already in use", arg, code);
	case POCO_EADDRNOTAVAIL:
		throw NetException("Cannot assign requested address", arg, code);
	case POCO_ENETDOWN:
		throw NetException("Network is down", arg, code);
	case POCO_ENETUNREACH:
		throw NetException("Network is unreachable", arg, code);
	case POCO_ENETRESET:
		throw NetException("Network dropped connection on reset", arg, code);
	case POCO_ECONNABORTED:
		throw ConnectionAbortedException(arg, code);
	case POCO_ECONNRESET:
		throw ConnectionResetException(arg, code);
	case POCO_ENOBUFS:
		throw IOException("No buffer space available", code);
	case POCO_EISCONN:
		throw NetException("Socket is already connected", code);
	case POCO_ENOTCONN:
		throw NetException("Socket is not connected", code);
	case POCO_ESHUTDOWN:
		throw NetException("Cannot send after socket shutdown", code);
	case POCO_ETIMEDOUT:
		throw TimeoutException(arg, code);
	case POCO_ECONNREFUSED:
		throw ConnectionRefusedException(arg, code);
	case POCO_EHOSTDOWN:
		throw NetException("Host is down", arg, code);
	case POCO_EHOSTUNREACH:
		throw NetException("No route to host", arg, code);
#if defined(POCO_OS_FAMILY_UNIX)
	case EPIPE:
		throw IOException("Broken pipe", code);
	case EBADF:
		throw IOException("Bad socket descriptor", arg, code);
	case ENOENT:
		throw IOException("Not found", arg, code);
#endif
	default:
		throw IOException(NumberFormatter::format(code), arg, code);
	}
}


void SocketImpl::throttleSend(size_t length, bool blocking)
{
	if (_sndThrottler && _sndThrottlerBudget < length)
	{
		size_t amount = length < THROTTLER_QUANTUM ? THROTTLER_QUANTUM : length;
		if (blocking)
			_sndThrottler->throttle(amount, THROTTLER_MAX_BLOCK_NS);
		else
			_sndThrottler->throttle(amount, 0);
		_sndThrottlerBudget += amount;
	}
}


void SocketImpl::throttleRecv(size_t length, bool blocking)
{
	if (_recvThrottler && _recvThrottlerBudget < length)
	{
		size_t amount = length < THROTTLER_QUANTUM ? THROTTLER_QUANTUM : length;
		if (blocking)
			_recvThrottler->throttle(amount, THROTTLER_MAX_BLOCK_NS);
		else
			_recvThrottler->throttle(amount, 0);
		_recvThrottlerBudget += amount;
	}
}


void SocketImpl::useSendThrottlerBudget(int rc)
{
	if (_sndThrottler && rc > 0)
	{
		poco_assert(rc <= _sndThrottlerBudget);
		_sndThrottlerBudget -= rc;
	}
}


void SocketImpl::useRecvThrottlerBudget(int rc)
{
	if (_recvThrottler && rc > 0)
	{
		poco_assert(rc <= _recvThrottlerBudget);
		_recvThrottlerBudget -= rc;
	}
}


} } // namespace Poco::Net
