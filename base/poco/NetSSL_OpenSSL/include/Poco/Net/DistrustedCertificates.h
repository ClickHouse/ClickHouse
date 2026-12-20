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


    NetSSL_API int checkDistrustedCertificate(const X509 * certificate) noexcept;
    /// Checks the certificate against the list of distrusted public keys built into
    /// the binary and the configured one (loaded from the configuration of the application on first use), and returns
    /// `X509_V_OK` if it is on neither list, `X509_V_ERR_CERT_REVOKED` if it is, or another `X509_V_ERR_*` code if the check itself failed.
    ///
    /// The lists contain the keys of CA certificates that must not be trusted even if
    /// the trust store of the operating system still contains them, e.g. because their
    /// private keys are compromised. A key is identified by the SHA-256 of its DER-encoded
    /// `SubjectPublicKeyInfo`, so that every certificate of the same key is rejected,
    /// including cross-signed ones.

    NetSSL_API void loadDistrustedPublicKeys(const Poco::Util::AbstractConfiguration & config, bool only_if_not_loaded = false);
    /// Replaces the configured list with `openSSL.distrustedPublicKeys`: one `sha256` element of 64 hexadecimal digits per key,
    /// absent or empty clears it. Throws `SSLException` on anything else, also on `from_zk` or `encrypted_by`, and keeps the current list.

    NetSSL_API void validateDistrustedPublicKeys(const Poco::Util::AbstractConfiguration & config);
    /// Throws what `loadDistrustedPublicKeys` would throw for `config`, and changes nothing.

    NetSSL_API void checkDistrustedPublicKeysNotFromZooKeeper(
        const Poco::Util::AbstractConfiguration & without_zookeeper, const Poco::Util::AbstractConfiguration & with_zookeeper);
    /// Throws `SSLException` if `openSSL.distrustedPublicKeys` of `with_zookeeper`, a configuration after its `from_zk`
    /// substitutions, differs from that of `without_zookeeper`, the same files before them.

    NetSSL_API void installDistrustedCertificateCheck();
    /// Makes OpenSSL apply `checkDistrustedCertificate` to every certificate it verifies. Call it before other threads exist.


}
} // namespace Poco::Net


#endif // NetSSL_DistrustedCertificates_INCLUDED
