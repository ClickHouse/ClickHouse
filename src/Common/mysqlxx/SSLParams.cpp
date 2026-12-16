#include <mysqlxx/SSLParams.h>

#include <Poco/Exception.h>


namespace mysqlxx
{

namespace
{
    /// A credential has exactly one source: the SQL surfaces validate that where the arguments are
    /// parsed, but the raw configuration of a dictionary source goes straight into `Pool` with no
    /// validation of its own, so the two forms together are rejected here - silently preferring one
    /// of them would leave an operator rotating the on-disk file while the pool stays pinned to the
    /// other credential.
    void check(const std::string & path, const std::string & pem, const char * path_key, const char * contents_key)
    {
        if (!path.empty() && !pem.empty())
            throw Poco::Exception(
                std::string("mysqlxx: `") + path_key + "` and `" + contents_key + "` cannot be specified at the same time");
    }
}

void SSLParams::validate() const
{
    check(ca_path, ca_pem, "ssl_ca", "ssl_ca_pem");
    check(cert_path, cert_pem, "ssl_cert", "ssl_cert_pem");
    check(key_path, key_pem, "ssl_key", "ssl_key_pem");
}

}
