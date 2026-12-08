#pragma once

#include "config.h"

#include <boost/core/noncopyable.hpp>
#include <atomic>

#if USE_SSL
#    include <openssl/provider.h> // IWYU pragma: keep
#endif

namespace DB
{

struct OpenSSLInitializer : private boost::noncopyable
{
public:
    /// Defined out of line: a static local in a header-defined function gives every shared
    /// object its own copy.
    static OpenSSLInitializer & instance();

    static void initialize();
    static void cleanup();

    [[nodiscard]] bool isFIPSEnabled() const;

    /// Whether the `MD5` digest can be fetched with the current default properties. It cannot under FIPS.
    /// The result is cached on the first call.
    [[nodiscard]] bool isMD5Available() const;

private:
    OpenSSLInitializer();
    ~OpenSSLInitializer();

#if USE_SSL
    static std::atomic<bool> initialize_done;
    static std::atomic<bool> cleanup_done;

    static OSSL_PROVIDER * legacy_provider;
    static OSSL_PROVIDER * default_provider;
#endif
};

}
