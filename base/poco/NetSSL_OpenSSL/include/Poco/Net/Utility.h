//
// Utility.h
//
// Library: NetSSL_OpenSSL
// Package: SSLCore
// Module:  Utility
//
// Definition of the Utility class.
//
// Copyright (c) 2006-2009, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef NetSSL_Utility_INCLUDED
#define NetSSL_Utility_INCLUDED


#include "Poco/Net/Context.h"
#include "Poco/Net/NetSSL.h"


namespace Poco
{
namespace Net
{


    class NetSSL_API Utility
    /// This class provides various helper functions for working
    /// with the OpenSSL library.
    {
    public:
        static Context::VerificationMode convertVerificationMode(const std::string & verMode);
        /// Non-case sensitive conversion of a string to a VerificationMode enum.
        /// If verMode is illegal an InvalidArgumentException is thrown.

        static std::string convertCertificateError(long errCode);
        /// Converts an SSL certificate handling error code into an error message.

        static std::string getLastError();
        /// Returns the last error from the error stack

        static void clearErrorStack();
        /// Clears the error stack

        static bool certificateMatchesHost(X509 * certificate, const std::string & host, unsigned int flags);
        /// Whether the certificate is issued for the host name, with the rules of `X509_check_host`
        /// and its `X509_CHECK_FLAG_*` flags. Only the names of the certificate are checked, not its chain.
        /// Throws SSLException if the check itself fails.

        static bool certificateMatchesIPAddress(X509 * certificate, const std::string & address);
        /// Whether the certificate is issued for the IP address in its textual form, with the rules of
        /// `X509_check_ip_asc`. Returns false if `address` is not an IP address.
        /// Throws SSLException if the check itself fails.
    };


}
} // namespace Poco::Net


#endif // NetSSL_Utility_INCLUDED
