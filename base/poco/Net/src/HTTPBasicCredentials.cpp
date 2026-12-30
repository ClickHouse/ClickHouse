//
// HTTPBasicCredentials.cpp
//
// Library: Net
// Package: HTTP
// Module:  HTTPBasicCredentials
//
// Copyright (c) 2005-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/HTTPBasicCredentials.h"
#include "Poco/Net/HTTPRequest.h"
#include "Poco/Net/NetException.h"
#include "Poco/Base64.h"
#include "Poco/String.h"


using Poco::icompare;


namespace Poco {
namespace Net {


const std::string HTTPBasicCredentials::SCHEME = "Basic";


HTTPBasicCredentials::HTTPBasicCredentials()
{
}


HTTPBasicCredentials::HTTPBasicCredentials(std::string_view username, std::string_view password):
	_username(username),
	_password(password)
{
}


HTTPBasicCredentials::HTTPBasicCredentials(const HTTPRequest& request)
{
	std::string scheme;
	std::string authInfo;
	request.getCredentials(scheme, authInfo);
	if (icompare(scheme, SCHEME) == 0)
	{
		parseAuthInfo(authInfo);
	}
	else throw NotAuthenticatedException("Basic authentication expected");
}


HTTPBasicCredentials::HTTPBasicCredentials(const std::string& authInfo)
{
	parseAuthInfo(authInfo);
}


HTTPBasicCredentials::~HTTPBasicCredentials()
{
}


void HTTPBasicCredentials::clear()
{
	_username.clear();
	_password.clear();
}


void HTTPBasicCredentials::setUsername(std::string_view username)
{
	_username = username;
}


void HTTPBasicCredentials::setPassword(std::string_view password)
{
	_password = password;
}


void HTTPBasicCredentials::authenticate(HTTPRequest& request) const
{
	request.setCredentials(SCHEME, Poco::base64Encode(_username + ":" + _password));
}


void HTTPBasicCredentials::proxyAuthenticate(HTTPRequest& request) const
{
	request.setProxyCredentials(SCHEME, Poco::base64Encode(_username + ":" + _password));
}


void HTTPBasicCredentials::parseAuthInfo(const std::string& authInfo)
{
	const std::string decoded = Poco::base64Decode(authInfo, Poco::BASE64_NO_PADDING | Poco::BASE64_STRICT);

	// The user name ends at the first colon, the rest is the password.
	const std::string::size_type colon = decoded.find(':');
	if (colon == std::string::npos)
		throw Poco::DataFormatException("Missing user and password separator");
	_username.append(decoded, 0, colon);
	_password.append(decoded, colon + 1, std::string::npos);
}


} } // namespace Poco::Net
