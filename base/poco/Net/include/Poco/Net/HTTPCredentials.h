//
// HTTPCredentials.h
//
// Library: Net
// Package: HTTP
// Module:	HTTPCredentials
//
// Definition of the HTTPCredentials class.
//
// Copyright (c) 2011, Anton V. Yabchinskiy (arn at bestmx dot ru).
// Copyright (c) 2012, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Net_HTTPCredentials_INCLUDED
#define Net_HTTPCredentials_INCLUDED


#include "Poco/Net/Net.h"

#include <string>
#include <string_view>


namespace Poco
{


class URI;


namespace Net
{


    class HTTPRequest;


    class Net_API HTTPCredentials
    /// This is a utility class that holds the username and password
    /// of HTTP authentication and inspects the authentication
    /// headers of HTTPRequest objects.
    {
    public:
        HTTPCredentials();
        /// Creates an empty HTTPCredentials object.

        HTTPCredentials(const std::string & username, const std::string & password);
        /// Creates an HTTPCredentials object with the given username and password.

        ~HTTPCredentials();
        /// Destroys the HTTPCredentials.

        void fromUserInfo(std::string_view userInfo);
        /// Parses username:password string and sets username and password of
        /// the credentials object.
        /// Throws SyntaxException on invalid user information.

        void fromURI(const URI & uri);
        /// Extracts username and password from the given URI and sets username
        /// and password of the credentials object.
        /// Does nothing if URI has no user info part.

        void clear();
        /// Clears username, password and host.

        void setUsername(const std::string & username);
        /// Sets the username.

        const std::string & getUsername() const;
        /// Returns the username.

        void setPassword(const std::string & password);
        /// Sets the password.

        const std::string & getPassword() const;
        /// Returns the password.

        bool empty() const;
        /// Returns true if both username and password are empty, otherwise false.

        static bool isBasicCredentials(const std::string & header);
        /// Returns true if authentication header is for Basic authentication.

        static bool isDigestCredentials(const std::string & header);
        /// Returns true if authentication header is for Digest authentication.

        static bool hasBasicCredentials(const HTTPRequest & request);
        /// Returns true if an Authorization header with Basic credentials is present in the request.

        static bool hasDigestCredentials(const HTTPRequest & request);
        /// Returns true if an Authorization header with Digest credentials is present in the request.

        static bool hasNTLMCredentials(const HTTPRequest & request);
        /// Returns true if an Authorization header with NTLM credentials is present in the request.

        static bool hasProxyBasicCredentials(const HTTPRequest & request);
        /// Returns true if a Proxy-Authorization header with Basic credentials is present in the request.

        static bool hasProxyDigestCredentials(const HTTPRequest & request);
        /// Returns true if a Proxy-Authorization header with Digest credentials is present in the request.

        static void extractCredentials(std::string_view userInfo, std::string & username, std::string & password);
        /// Extracts username and password from user:password information string.

        static void extractCredentials(const Poco::URI & uri, std::string & username, std::string & password);
        /// Extracts username and password from the given URI (e.g.: "http://user:pass@sample.com/secret").

    private:
        HTTPCredentials(const HTTPCredentials &);
        HTTPCredentials & operator=(const HTTPCredentials &);

        std::string _username;
        std::string _password;
    };


    //
    // inlines
    //
    inline void HTTPCredentials::setUsername(const std::string & username)
    {
        _username = username;
    }


    inline const std::string & HTTPCredentials::getUsername() const
    {
        return _username;
    }


    inline void HTTPCredentials::setPassword(const std::string & password)
    {
        _password = password;
    }


    inline const std::string & HTTPCredentials::getPassword() const
    {
        return _password;
    }


    inline bool HTTPCredentials::empty() const
    {
        return _username.empty() && _password.empty();
    }


}
} // namespace Poco::Net


#endif // Net_HTTPCredentials_INCLUDED
