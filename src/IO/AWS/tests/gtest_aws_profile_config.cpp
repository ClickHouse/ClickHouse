#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/ProfileConfig.h>

#include <IO/AWS/HTTPClient.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <base/clickhouseGetEnv.h>
#include <base/scope_guard.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <optional>

#include <unistd.h>

using namespace DB;

namespace
{

/// Sets or unsets an environment variable, and puts back what was there. The tests run in one thread.
class ScopedEnvironmentVariable
{
public:
    ScopedEnvironmentVariable(const char * name_, std::optional<String> value) : name(name_)
    {
        if (const char * current = clickhouseGetEnv(name))
            previous = current;
        set(value);
    }

    ~ScopedEnvironmentVariable() { set(previous); }

private:
    void set(const std::optional<String> & value) const
    {
        if (value)
            ::setenv(name, value->c_str(), /* overwrite */ 1); /// NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

    const char * const name;
    std::optional<String> previous;
};

}

/// The format: https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html

TEST(AWSProfileConfig, CredentialsFile)
{
    auto config = AWS::ProfileConfig::parse(
        "# a comment\n"
        "[default]\n"
        "aws_access_key_id = AKIDDEFAULT\n"
        "aws_secret_access_key=secret/default+key\n"
        "; another comment\n"
        "\n"
        "[dev]\n"
        "aws_access_key_id\t=\tAKIDDEV\n"
        "aws_secret_access_key = devsecret   # a comment at the end of the line\n"
        "aws_session_token = token/with+base64==\n"
        "\n"
        "[profile prefixed]\n"
        "aws_access_key_id = AKIDPREFIXED\n",
        /* is_config_file */ false);

    ASSERT_EQ(config.profiles.size(), 2u);
    EXPECT_TRUE(config.sso_sessions.empty());

    const auto * default_profile = config.tryGetProfile("default");
    ASSERT_NE(default_profile, nullptr);
    EXPECT_EQ(default_profile->getValue("aws_access_key_id"), "AKIDDEFAULT");
    EXPECT_EQ(default_profile->getSecret("aws_secret_access_key"), "secret/default+key");
    EXPECT_EQ(default_profile->getSecret("aws_session_token"), "");
    /// The secrets are kept only in memory that is excluded from core dumps.
    EXPECT_EQ(default_profile->getValue("aws_secret_access_key"), "");
    EXPECT_EQ(default_profile->values.size(), 1u);
    EXPECT_EQ(default_profile->secrets.size(), 1u);

    auto default_credentials = default_profile->getCredentials();
    EXPECT_EQ(default_credentials.access_key_id, "AKIDDEFAULT");
    EXPECT_EQ(std::string_view(default_credentials.secret_access_key), "secret/default+key");
    EXPECT_TRUE(default_credentials.session_token.empty());
    EXPECT_FALSE(default_credentials.isEmpty());

    const auto * dev = config.tryGetProfile("dev");
    ASSERT_NE(dev, nullptr);
    auto dev_credentials = dev->getCredentials();
    EXPECT_EQ(dev_credentials.access_key_id, "AKIDDEV");
    EXPECT_EQ(std::string_view(dev_credentials.secret_access_key), "devsecret");
    /// Only the first equals sign separates the name from the value.
    EXPECT_EQ(std::string_view(dev_credentials.session_token), "token/with+base64==");

    /// In the credentials file a profile goes without the `profile` word.
    EXPECT_EQ(config.tryGetProfile("prefixed"), nullptr);
    EXPECT_EQ(config.tryGetProfile("profile prefixed"), nullptr);
    EXPECT_EQ(config.tryGetProfile("no-such-profile"), nullptr);
}

TEST(AWSProfileConfig, ConfigFile)
{
    auto config = AWS::ProfileConfig::parse(
        "[default]\n"
        "region = us-east-1\n"
        "output = json\n"
        "\n"
        "[profile dev]\n"
        "region=eu-west-1\n"
        "role_arn = arn:aws:iam::123456789012:role/dev\n"
        "source_profile = default\n"
        "s3 =\n"
        "    max_concurrent_requests = 20\n"
        "    addressing_style = path\n"
        "sso_session = my-sso\n"
        "sso_account_id = 123456789012\n"
        "\n"
        "[unprefixed]\n"
        "region = ap-south-1\n"
        "\n"
        "[sso-session my-sso]\n"
        "sso_region = us-west-2\n"
        "sso_start_url = https://my-sso-portal.awsapps.com/start\n"
        "\n"
        "[services my-services]\n"
        "s3 =\n"
        "  endpoint_url = http://localhost:9000\n"
        "\n"
        "[ profile  spaced ]\n"
        "  region = eu-north-1\n",
        /* is_config_file */ true);

    ASSERT_EQ(config.profiles.size(), 3u);

    const auto * default_profile = config.tryGetProfile("default");
    ASSERT_NE(default_profile, nullptr);
    EXPECT_EQ(default_profile->getValue("region"), "us-east-1");
    EXPECT_EQ(default_profile->getValue("output"), "json");

    const auto * dev = config.tryGetProfile("dev");
    ASSERT_NE(dev, nullptr);
    EXPECT_EQ(dev->getValue("region"), "eu-west-1");
    EXPECT_EQ(dev->getValue("role_arn"), "arn:aws:iam::123456789012:role/dev");
    EXPECT_EQ(dev->getValue("source_profile"), "default");
    /// The nested settings of a setting with an empty value are not settings of the profile,
    /// and the settings after them still are.
    EXPECT_TRUE(dev->values.contains("s3"));
    EXPECT_EQ(dev->getValue("s3"), "");
    EXPECT_FALSE(dev->values.contains("max_concurrent_requests"));
    EXPECT_FALSE(dev->values.contains("addressing_style"));
    EXPECT_EQ(dev->getValue("sso_session"), "my-sso");
    EXPECT_EQ(dev->getValue("sso_account_id"), "123456789012");
    EXPECT_EQ(dev->values.size(), 6u);

    /// In the configuration file only the default profile goes without the `profile` word.
    EXPECT_EQ(config.tryGetProfile("unprefixed"), nullptr);
    EXPECT_EQ(config.tryGetProfile("my-services"), nullptr);
    EXPECT_EQ(config.tryGetProfile("my-sso"), nullptr);

    /// The spaces around the name of a section, and an indented setting that follows a setting with a value.
    const auto * spaced = config.tryGetProfile("spaced");
    ASSERT_NE(spaced, nullptr);
    EXPECT_EQ(spaced->getValue("region"), "eu-north-1");

    ASSERT_EQ(config.sso_sessions.size(), 1u);
    const auto & sso_session = config.sso_sessions.at("my-sso");
    EXPECT_EQ(sso_session.getValue("sso_region"), "us-west-2");
    EXPECT_EQ(sso_session.getValue("sso_start_url"), "https://my-sso-portal.awsapps.com/start");

    /// The nested settings of a `services` section are kept, under the name of the service and a dot.
    ASSERT_EQ(config.services.size(), 1u);
    const auto & services = config.services.at("my-services");
    EXPECT_EQ(services.getValue("s3"), "");
    EXPECT_EQ(services.getValue("s3.endpoint_url"), "http://localhost:9000");
}

TEST(AWSProfileConfig, CommentsAndWhitespace)
{
    auto config = AWS::ProfileConfig::parse(
        "orphan = a setting before any section\n"
        "   # an indented comment\n"
        "[default] # a comment after a section\r\n"
        "  key_one  =  value one  \r\n"
        "key_two = a#b;c\r\n"
        "key_three = value # comment\r\n"
        "key_four = value ; comment\r\n"
        "key_five =\r\n"
        "key_six = last\r\n"
        "a line without the equals sign\r\n"
        "= a value without a name\r\n"
        "key_two = overwritten#still-a-value\n"
        "\n"
        "[second]\n"
        "x = 1\n"
        "[default]\n"
        "key_seven = the section continues",
        /* is_config_file */ false);

    ASSERT_EQ(config.profiles.size(), 2u);
    const auto * profile = config.tryGetProfile("default");
    ASSERT_NE(profile, nullptr);

    EXPECT_EQ(profile->getValue("key_one"), "value one");
    /// A comment at the end of a line begins after a whitespace; without one the character belongs to the value.
    EXPECT_EQ(profile->getValue("key_two"), "overwritten#still-a-value");
    EXPECT_EQ(profile->getValue("key_three"), "value");
    EXPECT_EQ(profile->getValue("key_four"), "value");
    EXPECT_TRUE(profile->values.contains("key_five"));
    EXPECT_EQ(profile->getValue("key_five"), "");
    EXPECT_EQ(profile->getValue("key_six"), "last");
    /// A section that appears again continues.
    EXPECT_EQ(profile->getValue("key_seven"), "the section continues");
    EXPECT_FALSE(profile->values.contains("orphan"));
    EXPECT_EQ(profile->values.size(), 7u);

    EXPECT_EQ(config.tryGetProfile("second")->getValue("x"), "1");
}

TEST(AWSProfileConfig, IndentedSettingsAfterEmptyValue)
{
    /// The settings of an indented profile have the same indentation as a setting with an empty value before them:
    /// they are not its nested settings.
    auto config = AWS::ProfileConfig::parse(
        "[default]\n"
        "  aws_session_token =\n"
        "  aws_access_key_id = TESTKEY\n"
        "  aws_secret_access_key = TESTSECRET\n"
        "  s3 =\n"
        "      addressing_style = path\n"
        "  region = us-east-1\n",
        /* is_config_file */ false);

    const auto * profile = config.tryGetProfile("default");
    ASSERT_NE(profile, nullptr);
    EXPECT_EQ(profile->getValue("aws_access_key_id"), "TESTKEY");
    EXPECT_EQ(profile->getSecret("aws_secret_access_key"), "TESTSECRET");
    EXPECT_EQ(profile->getValue("region"), "us-east-1");
    EXPECT_FALSE(profile->values.contains("addressing_style"));
}

TEST(AWSProfileConfig, Empty)
{
    for (bool is_config_file : {false, true})
    {
        EXPECT_TRUE(AWS::ProfileConfig::parse("", is_config_file).profiles.empty());
        EXPECT_TRUE(AWS::ProfileConfig::parse("\n\n# only a comment\n", is_config_file).profiles.empty());
        EXPECT_TRUE(AWS::ProfileConfig::parse("[unclosed\nkey = value\n", is_config_file).profiles.empty());
    }

    AWS::Profile profile;
    EXPECT_EQ(profile.getValue("region"), "");
    EXPECT_TRUE(profile.getCredentials().isEmpty());
}

TEST(AWSProfileConfig, Load)
{
    auto path = std::filesystem::temp_directory_path() / ("gtest_aws_profile_config_" + std::to_string(getpid()));
    SCOPE_EXIT({ std::filesystem::remove(path); });

    /// A file that does not exist is an empty one: the files of the AWS tools are optional.
    std::filesystem::remove(path);
    EXPECT_TRUE(AWS::ProfileConfig::load(path.string(), /* is_config_file */ false).profiles.empty());
    EXPECT_TRUE(AWS::ProfileConfig::load("", /* is_config_file */ true).profiles.empty());

    {
        WriteBufferFromFile out(path.string());
        writeString("[profile from-file]\nregion = eu-central-1\n", out);
        out.finalize();
    }

    auto config = AWS::ProfileConfig::load(path.string(), /* is_config_file */ true);
    const auto * profile = config.tryGetProfile("from-file");
    ASSERT_NE(profile, nullptr);
    EXPECT_EQ(profile->getValue("region"), "eu-central-1");

    /// The same file read as a credentials file has no such profile.
    EXPECT_TRUE(AWS::ProfileConfig::load(path.string(), /* is_config_file */ false).profiles.empty());
}

/// The endpoint of a service that is set outside of its client, in the order in which the AWS SDKs take it:
/// https://docs.aws.amazon.com/sdkref/latest/guide/feature-ss-endpoints.html
TEST(AWSProfileConfig, ConfiguredEndpoint)
{
    auto path = std::filesystem::temp_directory_path() / ("gtest_aws_configured_endpoint_" + std::to_string(getpid()));
    auto write_config = [&](const String & content)
    {
        WriteBufferFromFile out(path.string());
        writeString(content, out);
        out.finalize();
        AWS::reloadCachedProfileFiles();
    };

    ScopedEnvironmentVariable config_file("AWS_CONFIG_FILE", path.string());
    ScopedEnvironmentVariable credentials_file("AWS_SHARED_CREDENTIALS_FILE", path.string() + ".none");
    ScopedEnvironmentVariable default_profile("AWS_DEFAULT_PROFILE", std::nullopt);
    ScopedEnvironmentVariable profile("AWS_PROFILE", "dev");
    ScopedEnvironmentVariable no_ignore("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", std::nullopt);
    ScopedEnvironmentVariable no_global("AWS_ENDPOINT_URL", std::nullopt);
    ScopedEnvironmentVariable no_glue("AWS_ENDPOINT_URL_GLUE", std::nullopt);
    ScopedEnvironmentVariable no_runtime("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", std::nullopt);
    /// The files that are read here must not stay for the tests that follow.
    SCOPE_EXIT({
        std::filesystem::remove(path);
        AWS::reloadCachedProfileFiles();
    });

    /// Nothing is set.
    write_config("[profile dev]\nregion = eu-central-1\n");
    EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "");

    /// The endpoint of the profile is for all the services.
    write_config(
        "[profile dev]\nservices = local\nendpoint_url = http://profile.test:1\n"
        "[profile other]\nendpoint_url = http://other.test:1\n"
        "[services local]\nGlue =\n  endpoint_url = http://services.test:2\ns3 =\n  endpoint_url = http://s3.test:2\n"
        "bedrock runtime =\n  endpoint_url = http://runtime.test:2\n");
    EXPECT_EQ(AWS::getConfiguredEndpoint("sts"), "http://profile.test:1");

    /// The one of the service in the `services` section goes before it. The name of the service is compared
    /// without regard to the case, and a space or a hyphen in it is the same as an underscore.
    EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "http://services.test:2");
    EXPECT_EQ(AWS::getConfiguredEndpoint("s3"), "http://s3.test:2");
    EXPECT_EQ(AWS::getConfiguredEndpoint("bedrock-runtime"), "http://runtime.test:2");

    {
        /// The environment goes before the profile, and there the variable of the service goes first.
        ScopedEnvironmentVariable global("AWS_ENDPOINT_URL", "http://environment.test:3");
        EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "http://environment.test:3");
        EXPECT_EQ(AWS::getConfiguredEndpoint("sts"), "http://environment.test:3");

        ScopedEnvironmentVariable glue("AWS_ENDPOINT_URL_GLUE", "http://glue.test:4");
        ScopedEnvironmentVariable runtime("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", "http://runtime.test:4");
        EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "http://glue.test:4");
        EXPECT_EQ(AWS::getConfiguredEndpoint("bedrock-runtime"), "http://runtime.test:4");
        EXPECT_EQ(AWS::getConfiguredEndpoint("sts"), "http://environment.test:3");

        /// All of them can be turned off: in the environment.
        ScopedEnvironmentVariable ignore("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "TRUE");
        EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "");
        EXPECT_EQ(AWS::getConfiguredEndpoint("sts"), "");
    }

    {
        /// Or in the profile: then the environment is not looked at either.
        ScopedEnvironmentVariable glue("AWS_ENDPOINT_URL_GLUE", "http://glue.test:4");
        write_config("[profile dev]\nignore_configured_endpoint_urls = true\nendpoint_url = http://profile.test:1\n");
        EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "");

        write_config("[profile dev]\nignore_configured_endpoint_urls = false\nendpoint_url = http://profile.test:1\n");
        EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "http://glue.test:4");
    }

    /// Another profile is the one that is used.
    {
        ScopedEnvironmentVariable other("AWS_PROFILE", "other");
        write_config("[profile dev]\nendpoint_url = http://profile.test:1\n[profile other]\nendpoint_url = http://other.test:1\n");
        EXPECT_EQ(AWS::getConfiguredEndpoint("glue"), "http://other.test:1");
    }
}

/// The retry strategy of a client that is not given one is set outside of it, as for the AWS SDKs:
/// https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
TEST(AWSRetryStrategy, Configured)
{
    auto path = std::filesystem::temp_directory_path() / ("gtest_aws_configured_retries_" + std::to_string(getpid()));
    auto write_config = [&](const String & content)
    {
        WriteBufferFromFile out(path.string());
        writeString(content, out);
        out.finalize();
        AWS::reloadCachedProfileFiles();
    };

    ScopedEnvironmentVariable config_file("AWS_CONFIG_FILE", path.string());
    ScopedEnvironmentVariable credentials_file("AWS_SHARED_CREDENTIALS_FILE", path.string() + ".none");
    ScopedEnvironmentVariable default_profile("AWS_DEFAULT_PROFILE", std::nullopt);
    ScopedEnvironmentVariable profile("AWS_PROFILE", "dev");
    ScopedEnvironmentVariable no_mode("AWS_RETRY_MODE", std::nullopt);
    ScopedEnvironmentVariable no_attempts("AWS_MAX_ATTEMPTS", std::nullopt);
    /// The files that are read here must not stay for the tests that follow.
    SCOPE_EXIT({
        std::filesystem::remove(path);
        AWS::reloadCachedProfileFiles();
    });

    const auto is_standard = [](const AWS::RetryStrategyPtr & strategy)
    {
        return dynamic_cast<const AWS::StandardRetryStrategy *>(strategy.get()) != nullptr;
    };

    /// Nothing is set: the standard mode with three attempts.
    write_config("[profile dev]\nregion = eu-central-1\n");
    auto strategy = AWS::makeConfiguredRetryStrategy();
    EXPECT_TRUE(is_standard(strategy));
    EXPECT_EQ(strategy->getMaxAttempts(), 3);

    /// The profile.
    write_config("[profile dev]\nmax_attempts = 5\n[profile other]\nmax_attempts = 7\nretry_mode = legacy\n");
    strategy = AWS::makeConfiguredRetryStrategy();
    EXPECT_TRUE(is_standard(strategy));
    EXPECT_EQ(strategy->getMaxAttempts(), 5);

    {
        /// The environment goes before the profile.
        ScopedEnvironmentVariable attempts("AWS_MAX_ATTEMPTS", "2");
        strategy = AWS::makeConfiguredRetryStrategy();
        EXPECT_TRUE(is_standard(strategy));
        EXPECT_EQ(strategy->getMaxAttempts(), 2);

        /// Zero is for no retries: one attempt.
        ScopedEnvironmentVariable no_retries("AWS_MAX_ATTEMPTS", "0");
        EXPECT_EQ(AWS::makeConfiguredRetryStrategy()->getMaxAttempts(), 1);

        /// What is not a number of attempts is not looked at.
        ScopedEnvironmentVariable negative("AWS_MAX_ATTEMPTS", "-4");
        EXPECT_EQ(AWS::makeConfiguredRetryStrategy()->getMaxAttempts(), 3);
        ScopedEnvironmentVariable text("AWS_MAX_ATTEMPTS", "many");
        EXPECT_EQ(AWS::makeConfiguredRetryStrategy()->getMaxAttempts(), 3);
    }

    {
        /// The legacy mode is the strategy with ten retries, whatever the number of attempts is set to.
        ScopedEnvironmentVariable mode("AWS_RETRY_MODE", "Legacy");
        strategy = AWS::makeConfiguredRetryStrategy();
        EXPECT_FALSE(is_standard(strategy));
        EXPECT_EQ(strategy->getMaxAttempts(), 11);
    }

    {
        /// The adaptive mode is the standard one here, and so is a mode that is not known.
        ScopedEnvironmentVariable mode("AWS_RETRY_MODE", "adaptive");
        strategy = AWS::makeConfiguredRetryStrategy();
        EXPECT_TRUE(is_standard(strategy));
        EXPECT_EQ(strategy->getMaxAttempts(), 5);

        ScopedEnvironmentVariable unknown("AWS_RETRY_MODE", "eager");
        EXPECT_TRUE(is_standard(AWS::makeConfiguredRetryStrategy()));
    }

    {
        /// The mode of the profile.
        ScopedEnvironmentVariable other("AWS_PROFILE", "other");
        strategy = AWS::makeConfiguredRetryStrategy();
        EXPECT_FALSE(is_standard(strategy));

        /// The environment goes before it.
        ScopedEnvironmentVariable mode("AWS_RETRY_MODE", "standard");
        strategy = AWS::makeConfiguredRetryStrategy();
        EXPECT_TRUE(is_standard(strategy));
        EXPECT_EQ(strategy->getMaxAttempts(), 7);
    }
}

/// A function of AWS Lambda passes the trace of its invocation on to the services.
TEST(AWSHTTPClient, TraceHeader)
{
    const auto get_header = [](AWS::HTTPRequest request = {})
    {
        AWS::setTraceHeader(request);
        auto it = request.headers.find("x-amzn-trace-id");
        return it == request.headers.end() ? String("none") : it->second;
    };

    {
        /// Not in Lambda.
        ScopedEnvironmentVariable function("AWS_LAMBDA_FUNCTION_NAME", std::nullopt);
        ScopedEnvironmentVariable trace("_X_AMZN_TRACE_ID", "Root=1-5759e988-bd862e3fe1be46a994272793");
        EXPECT_EQ(get_header(), "none");
    }

    ScopedEnvironmentVariable function("AWS_LAMBDA_FUNCTION_NAME", "some-function");
    {
        /// No trace.
        ScopedEnvironmentVariable trace("_X_AMZN_TRACE_ID", std::nullopt);
        EXPECT_EQ(get_header(), "none");
    }

    ScopedEnvironmentVariable trace("_X_AMZN_TRACE_ID", "Root=1-5759e988-bd862e3fe1be46a994272793;Sampled=1");
    EXPECT_EQ(get_header(), "Root=1-5759e988-bd862e3fe1be46a994272793;Sampled=1");

    /// The header that a request has already is kept.
    AWS::HTTPRequest request;
    request.headers["x-amzn-trace-id"] = "Root=own";
    EXPECT_EQ(get_header(request), "Root=own");

    /// What is not a printable ASCII character is percent-encoded: a line break does not get into the headers.
    ScopedEnvironmentVariable with_line_break("_X_AMZN_TRACE_ID", "first\nsecond\xC3\xA9");
    EXPECT_EQ(get_header(), "first%0Asecond%C3%A9");
}

#endif
