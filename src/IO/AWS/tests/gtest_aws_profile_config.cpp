#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/ProfileConfig.h>

#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <filesystem>

#include <unistd.h>

using namespace DB;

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
    EXPECT_EQ(default_profile->getValue("aws_secret_access_key"), "secret/default+key");
    EXPECT_EQ(default_profile->getValue("aws_session_token"), "");
    EXPECT_EQ(default_profile->values.size(), 2u);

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

#endif
