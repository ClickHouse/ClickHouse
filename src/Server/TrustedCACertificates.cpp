#include <Server/TrustedCACertificates.h>

#include <Server/CertificateReloader.h>
#include <Core/Types.h>
#include <Common/Crypto/X509Certificate.h>
#include <Common/Exception.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>

#include <Poco/Net/EmbeddedCertificates.h>
#include <Poco/Net/SSLManager.h>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>

#include <openssl/bio.h>
#include <openssl/pem.h>

#include <filesystem>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int OPENSSL_ERROR;
}

namespace
{

/// The entries of a directory of CA certificates that OpenSSL looks up: the hash of the subject and a number.
bool isHashedCertificateName(const String & name)
{
    if (name.size() != 10 || name[8] != '.' || !isNumericASCII(name[9]))
        return false;
    for (size_t i = 0; i < 8; ++i)
        if (!isHexDigit(name[i]))
            return false;
    return true;
}

}

String trustedClientCACertificates(std::string_view endpoint_description)
{
    /// The certificates may have been reloaded since the context was created.
    const auto reloaded_paths = CertificateReloader::instance().getCAPaths(Poco::Net::SSLManager::CFG_CLIENT_PREFIX);
    const auto paths = reloaded_paths ? *reloaded_paths : Poco::Net::SSLManager::instance().defaultClientContext()->getCAPaths();

    /// The certificates are parsed and written again instead of copying the files: a client may stop at the first
    /// thing it cannot parse (gRPC does), and would silently ignore what follows it.
    std::unique_ptr<BIO, decltype(&BIO_free)> bundle(BIO_new(BIO_s_mem()), BIO_free);
    if (!bundle)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "BIO_new failed: {}", getOpenSSLErrors());
    size_t count = 0;
    const auto add = [&](const X509Certificate::List & certificates)
    {
        for (const auto & certificate : certificates)
        {
            if (!PEM_write_bio_X509(bundle.get(), static_cast<X509 *>(certificate)))
                throw Exception(ErrorCodes::OPENSSL_ERROR, "PEM_write_bio_X509 failed: {}", getOpenSSLErrors());
            ++count;
        }
    };
    const auto add_directories = [&](const String & directories)
    {
        /// A list of directories separated by colons, as in `SSL_CERT_DIR`.
        Strings names;
        boost::split(names, directories, boost::is_any_of(":"), boost::token_compress_on);
        for (const auto & name : names)
        {
            if (name.empty() || !std::filesystem::is_directory(name))
                continue;
            for (const auto & entry : std::filesystem::directory_iterator(name))
            {
                if (!entry.is_regular_file() || !isHashedCertificateName(entry.path().filename().string()))
                    continue;
                /// OpenSSL reads an entry when it looks for the issuer with that hash, so an entry that is not a
                /// certificate (a placeholder of zero bytes) breaks nothing there, and must not break anything here.
                try
                {
                    add(X509Certificate::fromFile(entry.path().string()));
                }
                catch (...)
                {
                    LOG_WARNING(
                        getLogger("TrustedCACertificates"),
                        "Cannot read the CA certificate {}: {}", entry.path().string(), getCurrentExceptionMessage(false));
                }
            }
        }
    };

    if (!paths.caLocation.empty())
    {
        if (std::filesystem::is_directory(paths.caLocation))
            add_directories(paths.caLocation);
        else
            add(X509Certificate::fromFile(paths.caLocation));
    }
    if (!paths.caDefaultFile.empty())
        add(X509Certificate::fromFile(paths.caDefaultFile));
    if (!paths.caDefaultDir.empty())
        add_directories(paths.caDefaultDir);
    if (paths.caEmbedded)
        add(X509Certificate::fromBuffer(String(Poco::Net::embeddedCACertificates())));

    /// Without certificates of its own, a client would use the ones it finds in the system, which is more than the
    /// server is configured to trust.
    if (!count)
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "The HTTPS clients of the server trust no CA certificates (`openSSL.client.caConfig` is not set and "
            "`openSSL.client.loadDefaultCAFile` is disabled), so {} cannot be verified",
            endpoint_description);

    char * data = nullptr;
    const auto size = BIO_get_mem_data(bundle.get(), &data);
    if (size <= 0 || !data)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "BIO_get_mem_data failed: {}", getOpenSSLErrors());
    return String(data, static_cast<size_t>(size));
}

}
