#include <Common/Crypto/OpenSSLInitializer.h>
#include <base/clickhouseGetEnv.h>

#include "config.h"

#include <Common/Exception.h>
#include <Common/OpenSSLHelpers.h>

#if USE_SSL
#    include <openssl/crypto.h>
#    include <openssl/err.h>
#    include <openssl/evp.h>
#    include <openssl/provider.h>
#    include <openssl/ssl.h>
#    include <Poco/Net/DistrustedCertificates.h>
#endif


namespace DB
{

OpenSSLInitializer & OpenSSLInitializer::instance()
{
    static OpenSSLInitializer instance;
    return instance;
}

#if USE_SSL
std::atomic<bool> DB::OpenSSLInitializer::initialize_done{false};
std::atomic<bool> DB::OpenSSLInitializer::cleanup_done{false};
OSSL_PROVIDER * DB::OpenSSLInitializer::default_provider = nullptr;
OSSL_PROVIDER * DB::OpenSSLInitializer::legacy_provider = nullptr;
#endif

OpenSSLInitializer::OpenSSLInitializer()
{
    initialize();
}

void OpenSSLInitializer::initialize()
{
#if USE_SSL

#ifndef NDEBUG
    chassert(!initialize_done);
    chassert(!cleanup_done);
#endif

    if (!initialize_done)
    {
        initialize_done = true;

        // Disable OpenSSL atexit hook.
        // It may cause issues on shutdown, when some OpenSSL objects are still in use.
        auto openssl_flags = OPENSSL_INIT_NO_ATEXIT;

        /// Loading OpenSSL config only if it is set explicitly.
        ///
        /// 'legacy' provider may be disabled in system config,
        /// but we're compiling it statically in the binary, so it must be loadable in any case.
        const char * env_openssl_conf = clickhouseGetEnv("OPENSSL_CONF");
        if (env_openssl_conf)
        {
            openssl_flags |= OPENSSL_INIT_LOAD_CONFIG;
        }
        else
        {
            openssl_flags |= OPENSSL_INIT_NO_LOAD_CONFIG;
        }

        if (OPENSSL_init_ssl(openssl_flags, nullptr) == 0)
            throw std::runtime_error(fmt::format("Failed to load OpenSSL config. {}", getOpenSSLErrors()));

        Poco::Net::installDistrustedCertificateCheck();

        default_provider = OSSL_PROVIDER_load(nullptr, "default");
        if (!default_provider)
            throw std::runtime_error(fmt::format("Failed to load OpenSSL 'default' provider. {}", getOpenSSLErrors()));

        legacy_provider = OSSL_PROVIDER_load(nullptr, "legacy");
        if (!legacy_provider)
            throw std::runtime_error(fmt::format("Failed to load OpenSSL 'legacy' provider. {}", getOpenSSLErrors()));
    }
#endif
}

void OpenSSLInitializer::cleanup()
{
#if USE_SSL

#ifndef NDEBUG
    chassert(initialize_done);
    chassert(!cleanup_done);
#endif

    if (!cleanup_done)
    {
        cleanup_done = true;

        if (legacy_provider)
        {
            [[maybe_unused]] int ok = OSSL_PROVIDER_unload(legacy_provider);
            chassert(ok);
            legacy_provider = nullptr;
        }

        if (default_provider)
        {
            [[maybe_unused]] int ok = OSSL_PROVIDER_unload(default_provider);
            chassert(ok);
            default_provider = nullptr;
        }

        OPENSSL_cleanup();
    }
#endif
}

OpenSSLInitializer::~OpenSSLInitializer()
{
    cleanup();
}

bool OpenSSLInitializer::isFIPSEnabled() const
{
#if USE_SSL
    return EVP_default_properties_is_fips_enabled(nullptr);
#else
    return false;
#endif
}

bool OpenSSLInitializer::isMD5Available() const
{
#if USE_SSL
    static const bool available = []
    {
        EVP_MD * md5 = EVP_MD_fetch(nullptr, "MD5", nullptr);
        if (!md5)
        {
            ERR_clear_error();
            return false;
        }
        EVP_MD_free(md5);
        return true;
    }();
    return available;
#else
    return false;
#endif
}

}
