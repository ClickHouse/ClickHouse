#include <gtest/gtest.h>

#include <cstdlib>

#include <base/clickhouseGetEnv.h>
#include <base/scope_guard.h>
#include <Common/tests/gtest_unset_environment_variable.h>


/// `clickhouseGetEnv` is the only way to read the environment.
/// With our libc (contrib/musl), `getenv` and `secure_getenv` answer that no variable is set:
/// this is what the third-party libraries get, see base/base/clickhouseGetEnv.h.
/// This file is the only one where the style check allows `getenv`.
TEST(EnvironmentVariables, AreReadWithClickHouseGetEnv)
{
    const char * name = "CLICKHOUSE_TEST_ENVIRONMENT_VARIABLE";

    ASSERT_EQ(nullptr, clickhouseGetEnv(name));

    ASSERT_EQ(0, setenv(name, "value", 1)); // NOLINT(concurrency-mt-unsafe)
    SCOPE_EXIT({ unsetEnvironmentVariable(name); });

    const char * value = clickhouseGetEnv(name);
    ASSERT_NE(nullptr, value);
    EXPECT_STREQ("value", value);

#if defined(USE_MUSL)
    EXPECT_EQ(nullptr, getenv(name)); // NOLINT(concurrency-mt-unsafe)
    EXPECT_EQ(nullptr, secure_getenv(name));
    EXPECT_EQ(nullptr, getenv("PATH")); // NOLINT(concurrency-mt-unsafe)
#else
    EXPECT_STREQ("value", getenv(name)); // NOLINT(concurrency-mt-unsafe)
#endif

    /// The environment itself is not hidden: a child process gets all of it.
    bool found = false;
    for (char ** entry = environ; *entry; ++entry)
        found |= 0 == strcmp(*entry, "CLICKHOUSE_TEST_ENVIRONMENT_VARIABLE=value");
    EXPECT_TRUE(found);

    unsetEnvironmentVariable(name);
    EXPECT_EQ(nullptr, clickhouseGetEnv(name));
}
