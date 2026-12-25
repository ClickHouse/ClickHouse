//
// HTTPServerSession.cpp
//
// Library: Net
// Package: HTTPServer
// Module:  HTTPServerSession
//
// Copyright (c) 2005-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/HTTPServerSession.h"


namespace Poco {
namespace Net {


HTTPServerSession::HTTPServerSession(const StreamSocket & socket, HTTPServerParams::Ptr pParams)
    : HTTPSession(socket, pParams->getKeepAlive())
    , _firstRequest(true)
    , _keepAliveTimeout(pParams->getKeepAliveTimeout())
    , _maxKeepAliveRequests(pParams->getMaxKeepAliveRequests())
    , _shutdownPollInterval(pParams->getShutdownPollInterval())
{
	setTimeout(pParams->getTimeout());
}


HTTPServerSession::~HTTPServerSession()
{
}

void HTTPServerSession::setKeepAliveTimeout(Poco::Timespan keepAliveTimeout)
{
    _keepAliveTimeout = keepAliveTimeout;
}

void HTTPServerSession::setStopCallback(std::function<bool()> stopCallback)
{
    _stopCallback = std::move(stopCallback);
}

bool HTTPServerSession::waitForRequest(Poco::Timespan timeout)
{
    if (!_stopCallback || _shutdownPollInterval <= 0 || timeout <= 0)
        return socket().poll(timeout, Socket::SELECT_READ);

    while (!_stopCallback())
    {
        if (timeout <= _shutdownPollInterval)
            return socket().poll(timeout, Socket::SELECT_READ);
        if (socket().poll(_shutdownPollInterval, Socket::SELECT_READ))
            return true;
        timeout -= _shutdownPollInterval;
    }
    return false;
}


bool HTTPServerSession::hasMoreRequests()
{
	if (!socket().impl()->initialized()) return false;

	if (_firstRequest)
	{
		_firstRequest = false;
		--_maxKeepAliveRequests;
		return waitForRequest(getTimeout());
	}
	else if (canKeepAlive())
	{
        if (_maxKeepAliveRequests > 0)
            --_maxKeepAliveRequests;
        return buffered() > 0 || waitForRequest(_keepAliveTimeout);
    }
	else
		return false;
}


SocketAddress HTTPServerSession::clientAddress()
{
	return socket().peerAddress();
}


SocketAddress HTTPServerSession::serverAddress()
{
	return socket().address();
}


} } // namespace Poco::Net
