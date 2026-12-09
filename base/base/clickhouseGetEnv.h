#pragma once

/** Returns the value of an environment variable, or nullptr if it is not set.
  *
  * The code of ClickHouse reads the environment only with this function, and never with `getenv`.
  *
  * The reason is that the `getenv` and `secure_getenv` of our libc (contrib/musl, the default on Linux)
  * answer that no variable is set, whatever the environment is. Third-party libraries read environment
  * variables that we do not know about, do not document and do not test, and that change the behavior
  * of the server and of the client behind our back: proxies, the locations of configuration files and of
  * plugins, debugging switches, the detected capabilities of the CPU. With our libc they cannot.
  *
  * The few places of third-party code that have to read the environment (for example, jemalloc for
  * `MALLOC_CONF`, and the SDKs of the clouds for the credentials) are named explicitly
  * with `clickhouse_allow_getenv` in the CMake files under `contrib`.
  *
  * With another libc (glibc, macOS, FreeBSD) this is `getenv`, and nothing is hidden from the libraries.
  *
  * Like `getenv`, it is safe to call from many threads as long as nothing changes the environment at the same time.
  * The header is self-contained on purpose: it is also used by `base/poco`, which does not depend on `base/base`.
  */

#if defined(USE_MUSL)

/// The function of our libc that does the lookup. It is not declared in the headers of libc.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
extern "C" char * __clickhouse_getenv(const char * name); // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
#pragma clang diagnostic pop

inline const char * clickhouseGetEnv(const char * name)
{
    return __clickhouse_getenv(name);
}

#else

#include <cstdlib>

inline const char * clickhouseGetEnv(const char * name)
{
    return std::getenv(name); // NOLINT(concurrency-mt-unsafe)
}

#endif
