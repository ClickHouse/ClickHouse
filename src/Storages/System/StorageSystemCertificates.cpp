#include <base/pathToString.h>
#include <Storages/System/StorageSystemCertificates.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include "config.h"

#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/re2.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <base/scope_guard.h>

#if USE_SSL
    #include <Poco/Net/EmbeddedCertificates.h>
    #include <Poco/Net/SSLManager.h>
    #include <Poco/Net/SSLException.h>
    #include <Common/Crypto/X509Certificate.h>
    #include <Server/CertificateReloader.h>
#endif

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/constants.hpp>
#include <boost/algorithm/string/split.hpp>

#include <Poco/DateTimeFormatter.h>
#include <Poco/File.h>
#include <Poco/Path.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Interpreters/Context.h>

#include <filesystem>


namespace DB
{

ColumnsDescription StorageSystemCertificates::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"version",         make_intrusive<DataTypeNumber<Int32>>(), "Version of the certificate. Values are 0 for v1, 1 for v2, 2 for v3."},
        {"serial_number",   make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Serial Number of the certificate assigned by the issuer."},
        {"signature_algo",  make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Signature Algorithm - an algorithm used by the issuer to sign this certificate."},
        {"issuer",          make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Issuer - a unique identifier for the Certificate Authority issuing this certificate."},
        {"not_before",      make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "The beginning of the time window when this certificate is valid."},
        {"not_after",       make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "The end of the time window when this certificate is valid."},
        {"subject",         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Subject - identifies the owner of the public key."},
        {"pkey_algo",       make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Public Key Algorithm defines the algorithm the public key can be used with."},
        {"path",            make_intrusive<DataTypeString>(), "Path to the file or directory containing this certificate, or `(embedded)` for the certificates embedded into the binary."},
        {"default",         make_intrusive<DataTypeNumber<UInt8>>(), "Certificate is in the default certificate location."},
        {"protocol",        make_intrusive<DataTypeString>(), "Protocol name if certificate is from per-protocol TLS config, otherwise empty."}
    };
}

#if USE_SSL

static std::unordered_set<std::string> parse_dir(const std::string & dir)
{
    std::unordered_set<std::string> ret;
    /// The list separator of `SSL_CERT_DIR` and of the CA paths recorded by `Poco::Net::Context`:
    /// `:`, but `;` on Windows, where `:` follows the drive letter.
    boost::split(ret, dir, boost::is_any_of(std::string(1, Poco::Path::pathSeparator())), boost::token_compress_on);
    return ret;
}

static void populateTable(const X509Certificate & certificate, MutableColumns & res_columns, const std::string & path, bool def, const std::string & protocol)
{
    size_t col = 0;

    res_columns[col]->insert(certificate.version());
    ++col;
    res_columns[col]->insert(certificate.serialNumber());
    ++col;
    res_columns[col]->insert(certificate.signatureAlgorithm());
    ++col;
    res_columns[col]->insert(certificate.issuerName());
    ++col;
    res_columns[col]->insert(certificate.validFrom());
    ++col;
    res_columns[col]->insert(certificate.expiresOn());
    ++col;
    res_columns[col]->insert(certificate.subjectName());
    ++col;
    res_columns[col]->insert(certificate.publicKeyAlgorithm());
    ++col;

    res_columns[col]->insert(path);
    ++col;
    res_columns[col]->insert(def);
    ++col;
    res_columns[col]->insert(protocol);
    ++col;
}

static void enumCertificates(const std::string & dir, bool def, MutableColumns & res_columns, const std::string & protocol)
{
    static const RE2 cert_name("^[a-fA-F0-9]{8}\\.\\d$");
    chassert(cert_name.ok());

    const std::filesystem::path p(dir);

    for (auto const& dir_entry : std::filesystem::directory_iterator(p))
    {
        if (!dir_entry.is_regular_file() || !RE2::FullMatch(dir_entry.path().filename().string(), cert_name))
            continue;

        /// A hash-named entry that cannot be parsed - a stale symlink, a zero-byte placeholder -
        /// must not make the whole table unreadable: this table exists to show what the trust store
        /// contains, and a single unreadable file would otherwise hide all of it.
        const std::string path = pathToGenericString(dir_entry.path());
        std::optional<X509Certificate> cert;
        try
        {
            cert.emplace(path);
        }
        catch (...)
        {
            LOG_WARNING(
                getLogger("StorageSystemCertificates"),
                "Cannot read the certificate {}: {}",
                path,
                getCurrentExceptionMessage(false));
            continue;
        }

        populateTable(*cert, res_columns, path, def, protocol);
    }
}

#endif

void StorageSystemCertificates::fillData([[maybe_unused]] MutableColumns & res_columns, [[maybe_unused]] ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
#if USE_SSL
    auto process_ca_paths = [&](const Poco::Net::Context::CAPaths & ca_paths, const std::string & protocol_name)
    {
        if (!ca_paths.caLocation.empty())
        {
            Poco::File afile(ca_paths.caLocation);
            if (afile.exists())
            {
                if (afile.isDirectory())
                {
                    auto dir_set = parse_dir(ca_paths.caLocation);
                    for (const auto & entry : dir_set)
                        enumCertificates(entry, false, res_columns, protocol_name);
                }
                else
                {
                    auto certs = X509Certificate::fromFile(afile.path());
                    for (const auto & cert : certs)
                        populateTable(cert, res_columns, afile.path(), false, protocol_name);
                }
            }
        }

        if (!ca_paths.caDefaultDir.empty())
        {
            auto dir_set = parse_dir(ca_paths.caDefaultDir);
            for (const auto & entry : dir_set)
                enumCertificates(entry, true, res_columns, protocol_name);
        }

        if (!ca_paths.caDefaultFile.empty())
        {
            Poco::File afile(ca_paths.caDefaultFile);
            if (afile.exists())
            {
                auto certs = X509Certificate::fromFile(ca_paths.caDefaultFile);
                for (const auto & cert : certs)
                    populateTable(cert, res_columns, ca_paths.caDefaultFile, true, protocol_name);
            }
        }

        if (ca_paths.caEmbedded)
        {
            /// No CA certificates were found on the filesystem, and the ones embedded into the binary are used instead.
            auto certs = X509Certificate::fromBuffer(std::string(Poco::Net::embeddedCACertificates()));
            for (const auto & cert : certs)
                populateTable(cert, res_columns, "(embedded)", true, protocol_name);
        }
    };

    /// The CA certificates may have been reloaded since the context was created, `CertificateReloader` knows the current ones.
    auto current_ca_paths = [](const std::string & prefix, Poco::Net::Context::Ptr ssl_context)
    {
        if (auto reloaded_ca_paths = CertificateReloader::instance().getCAPaths(prefix))
            return *reloaded_ca_paths;
        return ssl_context->getCAPaths();
    };

    const auto & config = Context::getGlobalContextInstance()->getConfigRefSlow();

    try
    {
        process_ca_paths(current_ca_paths(Poco::Net::SSLManager::CFG_SERVER_PREFIX, Poco::Net::SSLManager::instance().defaultServerContext()), "");
    }
    catch (const Poco::Net::SSLException &)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    Poco::Util::AbstractConfiguration::Keys protocols;
    config.keys("protocols", protocols);
    for (const auto & protocol_name : protocols)
    {
        const std::string prefix = "protocols." + protocol_name + ".";
        const std::string ca_location = config.getString(prefix + Poco::Net::SSLManager::CFG_CA_LOCATION, "");
        if (ca_location.empty())
            continue;

        if (auto ctx = Poco::Net::SSLManager::instance().getCustomServerContext(prefix))
            process_ca_paths(current_ca_paths(prefix, ctx), protocol_name);
    }
#endif
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemCertificates) }
