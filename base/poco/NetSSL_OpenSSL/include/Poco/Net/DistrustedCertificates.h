//
// DistrustedCertificates.h
//
// Library: NetSSL_OpenSSL
// Package: SSLCore
// Module:  DistrustedCertificates
//
// Copyright (c) 2026, ClickHouse, Inc.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef NetSSL_DistrustedCertificates_INCLUDED
#define NetSSL_DistrustedCertificates_INCLUDED


#include <openssl/x509.h>
#include "Poco/Net/NetSSL.h"


namespace Poco
{
namespace Util
{
    class AbstractConfiguration;
}

namespace Net
{


    NetSSL_API int checkDistrustedCertificate(X509 * certificate);
    /// Checks the certificate against the list of distrusted public keys built into
    /// the binary and against the one loaded from the configuration, and returns `X509_V_OK`
    /// if it is on neither list, `X509_V_ERR_CERT_REVOKED` if it is, or another `X509_V_ERR_*`
    /// code if the check itself failed.
    ///
    /// The lists contain the keys of CA certificates that must not be trusted even if
    /// the trust store of the operating system still contains them, e.g. because their
    /// private keys are compromised. A key is identified by the SHA-256 of its DER-encoded
    /// `SubjectPublicKeyInfo`, so that every certificate of the same key is rejected,
    /// including cross-signed ones.

    NetSSL_API void loadDistrustedPublicKeys(const Poco::Util::AbstractConfiguration & config, bool only_if_not_loaded = false);
    /// Replaces the configured list of distrusted public keys with `openSSL.distrustedPublicKeys`:
    /// one `sha256` element per key, with the SHA-256 of its DER-encoded `SubjectPublicKeyInfo`
    /// in hexadecimal. An absent or empty element clears the list.
    ///
    /// Throws `SSLException` on any other content, and the current list is kept then.
    /// With `only_if_not_loaded`, does nothing if a list was already loaded.


}
} // namespace Poco::Net


#endif // NetSSL_DistrustedCertificates_INCLUDED
