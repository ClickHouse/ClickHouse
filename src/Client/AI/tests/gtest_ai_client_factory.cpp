#include <gtest/gtest.h>
#include "config.h"
#include <base/clickhouseGetEnv.h>

#if USE_CLIENT_AI

#include <Client/AI/AIClientFactory.h>

#include <limits>
#include <Client/AI/AIAgentTransport.h>
#include <Client/AI/AIConfiguration.h>
#include <Client/AI/AIProviderSetup.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_unset_environment_variable.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Poco/AutoPtr.h>
#include <Poco/Environment.h>

#include <cstdlib>
#include <optional>
#include <string>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace
{

/// Sets or unsets an environment variable for the duration of a scope, restoring the previous state.
class ScopedEnvironment
{
public:
    ScopedEnvironment(const std::string & name_, const std::optional<std::string> & value)
        : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name.c_str()))
            saved = old;
        apply(value);
    }

    ~ScopedEnvironment()
    {
        apply(saved);
    }

private:
    void apply(const std::optional<std::string> & value) const
    {
        if (value)
            setenv(name.c_str(), value->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name.c_str());
    }

    std::string name;
    std::optional<std::string> saved;
};

}

/// Test AIClientFactory with no configuration
TEST(AIClientFactory, NoConfiguration)
{
    /// The key of Amazon Bedrock needs a Region to be of use, so it has a test of its own.
    ScopedEnvironment no_bedrock_env("AWS_BEARER_TOKEN_BEDROCK", std::nullopt);

    AIConfiguration config;
    auto result = AIClientFactory::createClient(config);

    // If environment variables are set, it will create a client
    if (Poco::Environment::has("OPENAI_API_KEY") || Poco::Environment::has("ANTHROPIC_API_KEY")
        || Poco::Environment::has("ANTHROPIC_AUTH_TOKEN") || Poco::Environment::has("GOOGLE_API_KEY")
        || Poco::Environment::has("GEMINI_API_KEY"))
    {
        EXPECT_FALSE(result.no_configuration_found);
        EXPECT_TRUE(result.client.has_value());
        EXPECT_TRUE(result.inferred_from_env);
        EXPECT_FALSE(result.provider.empty());
    }
    else
    {
        // No environment variables - should return no_configuration_found
        EXPECT_TRUE(result.no_configuration_found);
        EXPECT_FALSE(result.client.has_value());
        EXPECT_TRUE(result.provider.empty());
    }
}

/// Test AIClientFactory with invalid configurations
TEST(AIClientFactory, InvalidProvider)
{
    AIConfiguration config;
    config.provider = "invalid_provider";
    config.api_key = "test_key";
    
    EXPECT_THROW({
        AIClientFactory::createClient(config);
    }, Exception);
    
    try
    {
        AIClientFactory::createClient(config);
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(ErrorCodes::BAD_ARGUMENTS, e.code());
        EXPECT_NE(e.message().find("Unknown AI provider"), std::string::npos);
    }
}

/// Test AIClientFactory with empty API key
TEST(AIClientFactory, EmptyAPIKey)
{
    AIConfiguration config;
    config.provider = "openai";
    config.api_key = "";

    // When API key is empty, it should check environment variable
    // The behavior depends on whether OpenAI SDK can create a client with env vars
    try
    {
        auto result = AIClientFactory::createClient(config);
        if (result.client.has_value())
        {
            // Environment variable was found and used
            EXPECT_TRUE(result.client->provider_name() == "openai");
            EXPECT_TRUE(result.inferred_from_env);
        }
        else
        {
            // This shouldn't happen for OpenAI provider - it should either succeed or throw
            FAIL() << "OpenAI provider should either create a client or throw an exception";
        }
    }
    catch (const std::runtime_error & e)
    {
        // No environment variable found - this is expected if OPENAI_API_KEY is not set
        EXPECT_NE(std::string(e.what()).find("environment variable not set"), std::string::npos);
    }
}

/// Test configuration validation
TEST(AIClientFactory, LoadConfigurationInvalidProvider)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration();
    
    config->setString("ai.provider", "invalid_provider");
    config->setString("ai.api_key", "test_key");
    
    EXPECT_THROW({
        AIClientFactory::loadConfiguration(*config);
    }, Exception);
    
    try
    {
        AIClientFactory::loadConfiguration(*config);
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(ErrorCodes::BAD_ARGUMENTS, e.code());
        EXPECT_NE(e.message().find("Invalid AI provider"), std::string::npos);
    }
}

/// Test configuration with malformed values
TEST(AIClientFactory, MalformedConfigurationValues)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration();
    
    // The factory doesn't validate temperature range, it just passes it through
    config->setString("ai.provider", "openai");
    config->setString("ai.api_key", "test_key");
    config->setDouble("ai.temperature", 2.5); // This is accepted without validation
    
    AIConfiguration ai_config = AIClientFactory::loadConfiguration(*config);
    ASSERT_TRUE(ai_config.temperature.has_value());
    EXPECT_EQ(2.5, *ai_config.temperature); // It's loaded as-is
    
    // Test negative max_tokens - Poco throws exception on negative integer for unsigned type
    config->setDouble("ai.temperature", 0.5);
    
    // Test negative max_tokens - When calling getUInt64() on a negative value,
    // Poco doesn't throw immediately on setInt(), but on getUInt64()
    config->setInt("ai.max_tokens", -100);
    
    EXPECT_THROW({
        ai_config = AIClientFactory::loadConfiguration(*config);
    }, Poco::SyntaxException);
    
    // Test with valid values
    config->setInt("ai.max_tokens", 1000);
    
    EXPECT_NO_THROW({
        ai_config = AIClientFactory::loadConfiguration(*config);
    });

    config->setUInt64("ai.max_tokens", static_cast<UInt64>(std::numeric_limits<int>::max()) + 1);
    EXPECT_THROW({
        ai_config = AIClientFactory::loadConfiguration(*config);
    }, Exception);
}

/// Temperature must be left unset unless explicitly configured, so that it is
/// not sent to models that reject the `temperature` parameter.
TEST(AIClientFactory, TemperatureUnsetByDefault)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration();
    config->setString("ai.provider", "openai");
    config->setString("ai.api_key", "test_key");

    AIConfiguration without_temperature = AIClientFactory::loadConfiguration(*config);
    EXPECT_FALSE(without_temperature.temperature.has_value());

    config->setDouble("ai.temperature", 0.0);
    AIConfiguration with_temperature = AIClientFactory::loadConfiguration(*config);
    ASSERT_TRUE(with_temperature.temperature.has_value());
    EXPECT_EQ(0.0, *with_temperature.temperature);
}

/// Test handling of special characters in API keys
TEST(AIClientFactory, SpecialCharactersInAPIKey)
{
    AIConfiguration config;
    config.provider = "openai";
    
    // Test API key with special characters
    config.api_key = "sk-test!@#$%^&*()_+-=[]{}|;:'\",.<>?/~`";
    
    // Should not throw - API keys can contain special characters
    EXPECT_NO_THROW({
        auto result = AIClientFactory::createClient(config);
        EXPECT_TRUE(result.client.has_value());
        EXPECT_TRUE(result.client->is_valid());
        EXPECT_FALSE(result.inferred_from_env);
    });
    
    // Test API key with unicode characters
    config.api_key = "sk-测试-κλειδί-ключ";
    
    EXPECT_NO_THROW({
        auto result = AIClientFactory::createClient(config);
        EXPECT_TRUE(result.client.has_value());
        EXPECT_TRUE(result.client->is_valid());
        EXPECT_FALSE(result.inferred_from_env);
    });
}

/// Test real client creation with API key from environment
TEST(AIClientFactory, CreateRealClient)
{
    // Skip if no API key in environment
    if (!Poco::Environment::has("OPENAI_API_KEY") && !Poco::Environment::has("ANTHROPIC_API_KEY"))
    {
        GTEST_SKIP() << "No AI API key in environment";
    }
    
    AIConfiguration config;
    
    if (Poco::Environment::has("OPENAI_API_KEY"))
    {
        config.provider = "openai";
        config.api_key = Poco::Environment::get("OPENAI_API_KEY");
    }
    else
    {
        config.provider = "anthropic";
        config.api_key = Poco::Environment::get("ANTHROPIC_API_KEY");
    }
    
    // Should not throw
    EXPECT_NO_THROW({
        auto result = AIClientFactory::createClient(config);
        EXPECT_TRUE(result.client.has_value());
        EXPECT_TRUE(result.client->is_valid());
        EXPECT_EQ(config.provider, result.client->provider_name());
        EXPECT_FALSE(result.inferred_from_env);
    });
}

/// Test unsupported provider when not compiled
TEST(AIClientFactory, UnsupportedProvider)
{
    AIConfiguration config;
    config.api_key = "test_key";
    
    // Test OpenAI when not compiled
#ifndef AI_SDK_HAS_OPENAI
    config.provider = "openai";
    
    EXPECT_THROW({
        AIClientFactory::createClient(config);
    }, Exception);
    
    try
    {
        AIClientFactory::createClient(config);
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(ErrorCodes::BAD_ARGUMENTS, e.code());
        EXPECT_NE(e.message().find("not compiled"), std::string::npos);
    }
#endif
    
    // Test Anthropic when not compiled
#ifndef AI_SDK_HAS_ANTHROPIC
    config.provider = "anthropic";
    
    EXPECT_THROW({
        AIClientFactory::createClient(config);
    }, Exception);
    
    try
    {
        AIClientFactory::createClient(config);
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(ErrorCodes::BAD_ARGUMENTS, e.code());
        EXPECT_NE(e.message().find("not compiled"), std::string::npos);
    }
#endif
}

TEST(AIClientFactory, EnvironmentFallbackSkipsUnsupportedProvider)
{
#if !defined(AI_SDK_HAS_OPENAI) && defined(AI_SDK_HAS_ANTHROPIC)
    ScopedEnvironment openai_key("OPENAI_API_KEY", "unused-openai-key");
    ScopedEnvironment anthropic_key("ANTHROPIC_API_KEY", "anthropic-key");

    auto result = AIClientFactory::createClient({});
    EXPECT_TRUE(result.client.has_value());
    EXPECT_EQ(result.provider, "anthropic");
    EXPECT_TRUE(result.inferred_from_env);
#elif defined(AI_SDK_HAS_OPENAI) && !defined(AI_SDK_HAS_ANTHROPIC)
    ScopedEnvironment openai_key("OPENAI_API_KEY", "openai-key");
    ScopedEnvironment anthropic_key("ANTHROPIC_API_KEY", "unused-anthropic-key");

    auto result = AIClientFactory::createClient({});
    EXPECT_TRUE(result.client.has_value());
    EXPECT_EQ(result.provider, "openai");
    EXPECT_TRUE(result.inferred_from_env);
#else
    GTEST_SKIP() << "The fallback requires a build with exactly one provider";
#endif
}

/// Test provider case sensitivity
TEST(AIClientFactory, ProviderCaseSensitivity)
{
    AIConfiguration config;
    config.api_key = "test_key";
    
    // Test uppercase
    config.provider = "OPENAI";
    EXPECT_THROW({
        AIClientFactory::createClient(config);
    }, Exception);
    
    // Test mixed case
    config.provider = "OpenAI";
    EXPECT_THROW({
        AIClientFactory::createClient(config);
    }, Exception);
    
    // Only lowercase should work
    config.provider = "openai";
    // This will still fail due to compile flags or actual API validation,
    // but it should not fail due to provider name
    try
    {
        AIClientFactory::createClient(config);
    }
    catch (const Exception & e)
    {
        // Should not contain "Unknown AI provider" if lowercase is correct
        if (e.message().contains("Unknown AI provider"))
        {
            FAIL() << "Lowercase provider name should be recognized";
        }
    }
}

/// An environment variable set to an empty string must be treated as unset: a stale
/// `export OPENAI_API_KEY=""` must not hijack the provider selection from a real
/// `ANTHROPIC_API_KEY`, and an empty key cannot authenticate anyway.
TEST(AIClientFactory, EmptyEnvironmentKeysAreIgnored)
{
    AIConfiguration config;

    {
        ScopedEnvironment openai_env("OPENAI_API_KEY", "");
        ScopedEnvironment anthropic_env("ANTHROPIC_API_KEY", "test-anthropic-key");
        ScopedEnvironment google_env("GOOGLE_API_KEY", "");
        ScopedEnvironment gemini_env("GEMINI_API_KEY", "");
        ScopedEnvironment bedrock_env("AWS_BEARER_TOKEN_BEDROCK", "");

        auto result = AIClientFactory::createClient(config);
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("anthropic", result.provider);
        EXPECT_TRUE(result.inferred_from_env);
        EXPECT_TRUE(result.unused_environment_keys.empty());
    }

    {
        ScopedEnvironment openai_env("OPENAI_API_KEY", "");
        ScopedEnvironment anthropic_env("ANTHROPIC_API_KEY", "");
        ScopedEnvironment anthropic_token_env("ANTHROPIC_AUTH_TOKEN", "");
        ScopedEnvironment google_env("GOOGLE_API_KEY", "");
        ScopedEnvironment gemini_env("GEMINI_API_KEY", "");
        ScopedEnvironment bedrock_env("AWS_BEARER_TOKEN_BEDROCK", "");

        auto result = AIClientFactory::createClient(config);
        EXPECT_FALSE(result.client.has_value());
        EXPECT_TRUE(result.no_configuration_found);
    }
}

/// `ANTHROPIC_AUTH_TOKEN` selects the `anthropic` provider when there is no API key, and the
/// result says which variable the credential came from and where the requests go.
TEST(AIClientFactory, AuthTokenAndBaseURLFromEnvironment)
{
    ScopedEnvironment openai_env("OPENAI_API_KEY", std::nullopt);
    ScopedEnvironment openai_url_env("OPENAI_BASE_URL", std::nullopt);
    ScopedEnvironment anthropic_env("ANTHROPIC_API_KEY", std::nullopt);
    ScopedEnvironment anthropic_token_env("ANTHROPIC_AUTH_TOKEN", "test-token");
    ScopedEnvironment anthropic_url_env("ANTHROPIC_BASE_URL", "https://gateway.example.com/");
    ScopedEnvironment google_env("GOOGLE_API_KEY", std::nullopt);
    ScopedEnvironment gemini_env("GEMINI_API_KEY", std::nullopt);
    ScopedEnvironment bedrock_env("AWS_BEARER_TOKEN_BEDROCK", std::nullopt);

    {
        auto result = AIClientFactory::createClient({});
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("anthropic", result.provider);
        EXPECT_TRUE(result.inferred_from_env);
        EXPECT_EQ("ANTHROPIC_AUTH_TOKEN", result.environment_variable);
        EXPECT_EQ("https://gateway.example.com", result.base_url);
    }

    /// A credential of the configuration is sent where the configuration says, not where the
    /// environment does.
    {
        AIConfiguration config;
        config.provider = "anthropic";
        config.api_key = "configured-key";

        auto result = AIClientFactory::createClient(config);
        ASSERT_TRUE(result.client.has_value());
        EXPECT_FALSE(result.inferred_from_env);
        EXPECT_TRUE(result.environment_variable.empty());
        EXPECT_TRUE(result.base_url.empty());
    }

    /// The API key of another provider takes precedence, and the token is reported as unused.
    {
        ScopedEnvironment openai_key("OPENAI_API_KEY", "test-openai-key");

        auto result = AIClientFactory::createClient({});
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("openai", result.provider);
        EXPECT_EQ("OPENAI_API_KEY", result.environment_variable);
        EXPECT_EQ(VectorWithMemoryTracking<std::string>{"ANTHROPIC_AUTH_TOKEN"}, result.unused_environment_keys);
        EXPECT_TRUE(result.base_url.empty());
    }
}

TEST(AIClientFactory, NormalizeBaseURL)
{
    EXPECT_EQ("", AIClientFactory::normalizeBaseURL(""));
    EXPECT_EQ("https://api.openai.com", AIClientFactory::normalizeBaseURL("https://api.openai.com"));
    EXPECT_EQ("https://api.openai.com", AIClientFactory::normalizeBaseURL("https://api.openai.com/v1"));
    EXPECT_EQ("https://api.openai.com", AIClientFactory::normalizeBaseURL("https://api.openai.com/v1/"));
    EXPECT_EQ("https://openrouter.ai/api", AIClientFactory::normalizeBaseURL("https://openrouter.ai/api/v1"));
    EXPECT_EQ("http://127.0.0.1:11434", AIClientFactory::normalizeBaseURL("http://127.0.0.1:11434//"));
    /// Only the version at the end is the one that the SDK adds itself.
    EXPECT_EQ("https://example.com/v1/proxy", AIClientFactory::normalizeBaseURL("https://example.com/v1/proxy"));
    EXPECT_EQ("https://example.com/api-v1", AIClientFactory::normalizeBaseURL("https://example.com/api-v1"));

    /// The Gemini API is under `/v1beta`.
    EXPECT_EQ("https://gemini.example.com", AIClientFactory::normalizeBaseURL("https://gemini.example.com/v1beta/", "/v1beta"));
    EXPECT_EQ("https://gemini.example.com", AIClientFactory::normalizeBaseURL("https://gemini.example.com/", "/v1beta"));
    EXPECT_EQ("https://gemini.example.com/v1", AIClientFactory::normalizeBaseURL("https://gemini.example.com/v1", "/v1beta"));
}

/// The settings that take a credential exclude each other, and the ones that make sense only
/// with a provider require it.
TEST(AIClientFactory, CredentialSettings)
{
    auto load = [](std::initializer_list<std::pair<std::string, std::string>> settings)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration();
        for (const auto & [name, value] : settings)
            config->setString("ai." + name, value);
        return AIClientFactory::loadConfiguration(*config);
    };

    auto with_command = load({{"provider", "openai"}, {"api_key_command", "print-key"}});
    EXPECT_EQ("print-key", with_command.api_key_command);
    EXPECT_TRUE(with_command.hasCredentialCommand());

    auto with_token = load({{"provider", "anthropic"}, {"auth_token", "token"}, {"base_url", "https://gateway.example.com"}});
    EXPECT_EQ("token", with_token.auth_token);
    EXPECT_EQ("https://gateway.example.com", with_token.base_url);
    EXPECT_FALSE(with_token.hasCredentialCommand());

    EXPECT_THROW(load({{"provider", "anthropic"}, {"api_key", "key"}, {"auth_token", "token"}}), Exception);
    EXPECT_THROW(load({{"provider", "anthropic"}, {"api_key", "key"}, {"api_key_command", "print-key"}}), Exception);
    EXPECT_THROW(load({{"provider", "anthropic"}, {"auth_token", "token"}, {"auth_token_command", "print-token"}}), Exception);
    EXPECT_THROW(load({{"provider", "openai"}, {"auth_token", "token"}}), Exception);
    EXPECT_THROW(load({{"provider", "openai"}, {"auth_token_command", "print-token"}}), Exception);
    EXPECT_THROW(load({{"provider", "google"}, {"auth_token", "token"}}), Exception);
    EXPECT_THROW(load({{"api_key_command", "print-key"}}), Exception);
    EXPECT_THROW(load({{"base_url", "https://gateway.example.com"}}), Exception);

    /// The `bedrock` provider uses the credentials of AWS, so it takes none here. It takes a
    /// Region, which no other provider has.
    auto bedrock = load({{"provider", "bedrock"}, {"aws_region", "eu-central-1"}, {"model", "eu.anthropic.claude-sonnet-5-5"}});
    EXPECT_EQ("bedrock", bedrock.provider);
    EXPECT_EQ("eu-central-1", bedrock.aws_region);
    EXPECT_EQ("eu.anthropic.claude-sonnet-5-5", bedrock.model);
    EXPECT_TRUE(load({{"provider", "bedrock"}}).aws_region.empty());

    EXPECT_THROW(load({{"provider", "bedrock"}, {"api_key", "key"}}), Exception);
    EXPECT_THROW(load({{"provider", "bedrock"}, {"api_key_command", "print-key"}}), Exception);
    EXPECT_THROW(load({{"provider", "bedrock"}, {"auth_token", "token"}}), Exception);
    EXPECT_THROW(load({{"provider", "bedrock"}, {"auth_token_command", "print-token"}}), Exception);
    EXPECT_THROW(load({{"provider", "bedrock"}, {"api", "responses"}}), Exception);
    EXPECT_THROW(load({{"provider", "bedrock"}, {"aws_region", "us-east-1.example.com"}}), Exception);
    EXPECT_THROW(load({{"provider", "bedrock"}, {"aws_region", "US-EAST-1"}}), Exception);
    EXPECT_THROW(load({{"provider", "openai"}, {"api_key", "key"}, {"aws_region", "us-east-1"}}), Exception);
    EXPECT_THROW(load({{"aws_region", "us-east-1"}}), Exception);
}

TEST(AIClientFactory, AWSRegion)
{
    EXPECT_TRUE(AIClientFactory::isValidAWSRegion("us-east-1"));
    EXPECT_TRUE(AIClientFactory::isValidAWSRegion("us-gov-west-1"));
    EXPECT_TRUE(AIClientFactory::isValidAWSRegion("ap-southeast-2"));

    /// The Region becomes a part of a host name: nothing that would make it another host.
    EXPECT_FALSE(AIClientFactory::isValidAWSRegion(""));
    EXPECT_FALSE(AIClientFactory::isValidAWSRegion("us-east-1.example.com"));
    EXPECT_FALSE(AIClientFactory::isValidAWSRegion("us-east-1/"));
    EXPECT_FALSE(AIClientFactory::isValidAWSRegion("us east 1"));
    EXPECT_FALSE(AIClientFactory::isValidAWSRegion("US-EAST-1"));
    EXPECT_FALSE(AIClientFactory::isValidAWSRegion("us-east-1\n"));

    {
        ScopedEnvironment region_env("AWS_REGION", std::nullopt);
        ScopedEnvironment default_region_env("AWS_DEFAULT_REGION", std::nullopt);
        EXPECT_EQ("", AIClientFactory::getAWSRegionFromEnvironment());
    }

    {
        ScopedEnvironment region_env("AWS_REGION", "");
        ScopedEnvironment default_region_env("AWS_DEFAULT_REGION", "eu-west-1");
        EXPECT_EQ("eu-west-1", AIClientFactory::getAWSRegionFromEnvironment());
    }

    {
        ScopedEnvironment region_env("AWS_REGION", "us-west-2");
        ScopedEnvironment default_region_env("AWS_DEFAULT_REGION", "eu-west-1");
        EXPECT_EQ("us-west-2", AIClientFactory::getAWSRegionFromEnvironment());
    }
}

TEST(AIClientFactory, CredentialCommand)
{
    EXPECT_EQ("the-key", AIClientFactory::runCredentialCommand("echo the-key"));
    EXPECT_EQ("the-key", AIClientFactory::runCredentialCommand("printf '  the-key \\n\\n'"));
    /// What goes to stderr is not a part of the credential.
    EXPECT_EQ("the-key", AIClientFactory::runCredentialCommand("echo a-note >&2; echo the-key"));

    EXPECT_THROW(AIClientFactory::runCredentialCommand("true"), Exception);
    EXPECT_THROW(AIClientFactory::runCredentialCommand("echo one; echo two"), Exception);
    EXPECT_THROW(AIClientFactory::runCredentialCommand("echo the-key; exit 3"), Exception);

    /// The diagnostics of a failed command are reported, and what it printed to stdout is not.
    /// The command is reported too, so it prints `the-secret` without having it in its text.
    try
    {
        AIClientFactory::runCredentialCommand("printf 'the-%s\\n' secret; echo the-vault-is-locked >&2; exit 3");
        FAIL() << "The command has failed";
    }
    catch (const Exception & e)
    {
        EXPECT_NE(e.message().find("exited with code 3"), std::string::npos);
        EXPECT_NE(e.message().find("the-vault-is-locked"), std::string::npos);
        EXPECT_EQ(e.message().find("the-secret"), std::string::npos);
    }

    /// Both streams are read at the same time: a command that writes more to stderr than a
    /// pipe holds before it prints the credential must not block.
    EXPECT_EQ("the-key", AIClientFactory::runCredentialCommand("head -c 200000 /dev/zero >&2; echo the-key"));

    /// More than a credential.
    EXPECT_THROW(AIClientFactory::runCredentialCommand("head -c 200000 /dev/zero | tr '\\0' 'a'"), Exception);
}

TEST(AIClientFactory, ApplyProvider)
{
    AIConfiguration config;
    config.model = "configured-model";
    config.max_steps = 7;

    AIConfiguration provider;
    provider.provider = "anthropic";
    provider.auth_token_command = "print-token";

    AIClientFactory::applyProvider(config, provider);
    EXPECT_EQ("anthropic", config.provider);
    EXPECT_EQ("print-token", config.auth_token_command);
    EXPECT_EQ("configured-model", config.model);
    EXPECT_EQ(7U, config.max_steps);

    provider.model = "chosen-model";
    AIClientFactory::applyProvider(config, provider);
    EXPECT_EQ("chosen-model", config.model);

    AIConfiguration bedrock;
    bedrock.provider = "bedrock";
    bedrock.aws_region = "eu-central-1";
    AIClientFactory::applyProvider(config, bedrock);
    EXPECT_EQ("bedrock", config.provider);
    EXPECT_EQ("eu-central-1", config.aws_region);
    EXPECT_TRUE(config.auth_token_command.empty());

    /// The Region is of the provider that had it.
    AIClientFactory::applyProvider(config, provider);
    EXPECT_TRUE(config.aws_region.empty());
}

TEST(AIClientTransport, ReplyThatWasCutOff)
{
    /// The SDK says it with the finish reason, whatever the response is.
    EXPECT_TRUE(AIClientTransport::replyWasCutOff(ai::kFinishReasonLength, ""));
    EXPECT_TRUE(AIClientTransport::replyWasCutOff(ai::kFinishReasonLength, R"({"status": "completed"})"));

    /// A reply with complete tool calls before the place where it was cut is reported by the SDK
    /// as one that ends in tool calls. The response of the provider says how it ended.
    EXPECT_TRUE(AIClientTransport::replyWasCutOff(
        ai::kFinishReasonToolCalls,
        R"({"status": "incomplete", "incomplete_details": {"reason": "max_output_tokens"}, "output": [{"type": "function_call"}]})"));
    EXPECT_TRUE(AIClientTransport::replyWasCutOff(
        ai::kFinishReasonToolCalls, R"({"candidates": [{"finishReason": "MAX_TOKENS", "content": {"parts": []}}]})"));
    EXPECT_TRUE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, R"({"candidates": [{"finishReason": "CONTINUATION"}]})"));

    /// A reply that ends in tool calls because the model meant it to.
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, ""));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, R"({"status": "completed", "output": []})"));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, R"({"candidates": [{"finishReason": "STOP"}]})"));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(
        ai::kFinishReasonToolCalls, R"({"choices": [{"finish_reason": "tool_calls"}], "object": "chat.completion"})"));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(
        ai::kFinishReasonToolCalls, R"({"stop_reason": "tool_use", "content": [{"type": "tool_use"}]})"));

    /// Another reason of an incomplete response is not the limit of the output.
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(
        ai::kFinishReasonToolCalls, R"({"status": "incomplete", "incomplete_details": {"reason": "content_filter"}})"));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, R"({"status": "incomplete"})"));

    /// A response that is not what it is expected to be says nothing.
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, "not JSON"));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, "[1, 2]"));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, R"({"status": 5, "candidates": [7]})"));
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonToolCalls, R"({"candidates": []})"));

    /// A reply that is complete.
    EXPECT_FALSE(AIClientTransport::replyWasCutOff(ai::kFinishReasonStop, R"({"status": "completed"})"));
}

TEST(AIClientTransport, AuthenticationErrors)
{
    EXPECT_TRUE(AIClientTransport::isAuthenticationError(
        R"(Failed after 1 attempts with non-retryable error: {"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}})"));
    EXPECT_TRUE(AIClientTransport::isAuthenticationError(
        R"(Failed after 1 attempts with non-retryable error: {"error":{"message":"Incorrect API key provided","type":"invalid_request_error","code":"invalid_api_key"}})"));
    EXPECT_TRUE(AIClientTransport::isAuthenticationError("Failed after 1 attempts with non-retryable error: Unauthorized"));
    EXPECT_TRUE(AIClientTransport::isAuthenticationError("Anthropic API error (401): OAuth token has expired"));
    /// The Gemini API answers a key that it does not know with the status code 400.
    EXPECT_TRUE(AIClientTransport::isAuthenticationError(
        "Google API error (400): API key not valid. Please pass a valid API key. [INVALID_ARGUMENT]"));
    EXPECT_TRUE(AIClientTransport::isAuthenticationError(
        "Google API error (401): Request had invalid authentication credentials. Expected OAuth 2 access token, login cookie or other"
        " valid authentication credential. [UNAUTHENTICATED]"));

    EXPECT_FALSE(AIClientTransport::isAuthenticationError(""));
    EXPECT_FALSE(AIClientTransport::isAuthenticationError("Network error: Failed to connect to API"));
    EXPECT_FALSE(AIClientTransport::isAuthenticationError(
        R"(Failed after 1 attempts with non-retryable error: {"type":"error","error":{"type":"invalid_request_error","message":"max_tokens: 4010 > 4000"}})"));
    EXPECT_FALSE(AIClientTransport::isAuthenticationError(
        "Google API error (400): Invalid value at 'generation_config.max_output_tokens' [INVALID_ARGUMENT]"));
}

/// The provider says that it does not serve the model to the credential: another model is to be
/// chosen. Any other error is not about the choice of the model.
TEST(AIClientTransport, ErrorWithoutStackTrace)
{
    EXPECT_EQ(
        "BedrockError: Code: 198. DB::NetException: Not found address of host: bedrock-runtime.nowhere-1.amazonaws.com. (DNS_ERROR)",
        AIClientTransport::withoutStackTrace(
            "BedrockError: Code: 198. DB::NetException: Not found address of host: bedrock-runtime.nowhere-1.amazonaws.com. (DNS_ERROR), "
            "Stack trace (when copying this message, always include the lines below):\n\n"
            "0. Poco::Exception::Exception(String&&, int) @ 0x000000000ec315bc\n"
            "1. DB::Exception::Exception(DB::Exception::MessageMasked&&, int, bool) @ 0x00000000053830c4\n"));

    EXPECT_EQ("ValidationException: The request is not valid", AIClientTransport::withoutStackTrace("ValidationException: The request is not valid"));
    EXPECT_EQ("", AIClientTransport::withoutStackTrace(""));
}

TEST(AIClientTransport, ModelUnavailableErrors)
{
    EXPECT_TRUE(AIClientTransport::isModelUnavailableError(
        R"(Failed after 1 attempts with non-retryable error: {"error":{"message":"Project `proj_1` does not have access to model `gpt-5.6`","type":"invalid_request_error","param":null,"code":"model_not_found"}})"));
    EXPECT_TRUE(AIClientTransport::isModelUnavailableError(
        R"(Failed after 1 attempts with non-retryable error: {"error":{"message":"The model `gpt-9` does not exist or you do not have access to it.","type":"invalid_request_error"}})"));
    EXPECT_TRUE(AIClientTransport::isModelUnavailableError(
        R"(Failed after 1 attempts with non-retryable error: {"type":"error","error":{"type":"not_found_error","message":"model: claude-3-opus-20240229"}})"));
    EXPECT_TRUE(AIClientTransport::isModelUnavailableError(R"({"error":{"message":"model \"llama9\" not found, try pulling it first"}})"));
    EXPECT_TRUE(AIClientTransport::isModelUnavailableError(
        "Google API error (404): models/gemini-9 is not found for API version v1beta, or is not supported for generateContent."
        " Call ListModels to see the list of available models and their supported methods. [NOT_FOUND]"));
    /// The SDK puts the name of the exception of Amazon Bedrock before its message.
    EXPECT_TRUE(AIClientTransport::isModelUnavailableError("ResourceNotFoundException: The specified resource ARN was not found."));

    EXPECT_FALSE(AIClientTransport::isModelUnavailableError(""));
    EXPECT_FALSE(AIClientTransport::isModelUnavailableError("ThrottlingException: Too many requests, please wait before trying again."));
    EXPECT_FALSE(AIClientTransport::isModelUnavailableError("AccessDeniedException: The request is denied."));
    EXPECT_FALSE(AIClientTransport::isModelUnavailableError("Network error: Failed to connect to API"));
    EXPECT_FALSE(AIClientTransport::isModelUnavailableError(
        R"(Failed after 1 attempts with non-retryable error: {"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}})"));
    EXPECT_FALSE(AIClientTransport::isModelUnavailableError(
        R"(Failed after 3 attempts: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}})"));
    /// The page is not found, and no model is named: a wrong base URL.
    EXPECT_FALSE(AIClientTransport::isModelUnavailableError("Failed after 1 attempts with non-retryable error: 404 page not found"));
}

/// The names of the models are printed and offered for a choice as they come from the provider.
TEST(AIClientTransport, PresentableModelNames)
{
    EXPECT_TRUE(AIClientTransport::isPresentableModelName("gpt-6-luna"));
    EXPECT_TRUE(AIClientTransport::isPresentableModelName("llama3.2:latest"));
    EXPECT_TRUE(AIClientTransport::isPresentableModelName("anthropic/claude-opus-5-5"));

    EXPECT_FALSE(AIClientTransport::isPresentableModelName(""));
    EXPECT_FALSE(AIClientTransport::isPresentableModelName("bad\x1b[2J"));
    /// A C1 control opens a control sequence without an `ESC`: U+009B is CSI. A byte that belongs
    /// to no character can be taken for one by a terminal that is not in UTF-8.
    EXPECT_FALSE(AIClientTransport::isPresentableModelName("bad\xc2\x9b" "31m"));
    EXPECT_FALSE(AIClientTransport::isPresentableModelName("bad\xc2\x85" "extra"));
    EXPECT_FALSE(AIClientTransport::isPresentableModelName("bad\x9b" "31m"));
    /// An overlong form of the same control, and a sequence that is cut short.
    EXPECT_FALSE(AIClientTransport::isPresentableModelName("bad\xe0\x82\x9b" "31m"));
    EXPECT_FALSE(AIClientTransport::isPresentableModelName("bad\xe2\x82"));
    /// The other characters outside of ASCII are a part of a name.
    EXPECT_TRUE(AIClientTransport::isPresentableModelName("mod\xc3\xa8le-1"));
    /// `? model <name>` takes one word.
    EXPECT_FALSE(AIClientTransport::isPresentableModelName("two words"));
    EXPECT_FALSE(AIClientTransport::isPresentableModelName(std::string(1000, 'a')));
}

/// OpenAI itself is asked through the Responses API, where its current models call tools, and a
/// custom base URL through Chat Completions, which is what a compatible service implements.
/// `ai.api` says otherwise.
TEST(AIClientFactory, OpenAIAPI)
{
    EXPECT_TRUE(AIClientFactory::isOpenAIItself(""));
    EXPECT_TRUE(AIClientFactory::isOpenAIItself(AIClientFactory::normalizeBaseURL("https://api.openai.com/v1/")));
    EXPECT_FALSE(AIClientFactory::isOpenAIItself("http://127.0.0.1:1234"));

    AIConfiguration config;
    EXPECT_TRUE(AIClientFactory::usesResponsesAPI(config, ""));
    EXPECT_TRUE(AIClientFactory::usesResponsesAPI(config, AIClientFactory::normalizeBaseURL("https://api.openai.com/v1")));
    EXPECT_FALSE(AIClientFactory::usesResponsesAPI(config, "http://127.0.0.1:11434"));
    EXPECT_FALSE(AIClientFactory::usesResponsesAPI(config, "https://openrouter.ai/api"));

    config.api = "responses";
    EXPECT_TRUE(AIClientFactory::usesResponsesAPI(config, "https://gateway.example.com"));
    config.api = "chat_completions";
    EXPECT_FALSE(AIClientFactory::usesResponsesAPI(config, ""));

    /// OpenAI itself is asked not to store a request, whatever the API. A service at another
    /// address is not told what it may not know, and no other provider has such a parameter.
    EXPECT_TRUE(AIClientFactory::asksNotToStore("openai", ""));
    EXPECT_TRUE(AIClientFactory::asksNotToStore("openai", AIClientFactory::normalizeBaseURL("https://api.openai.com/v1")));
    EXPECT_FALSE(AIClientFactory::asksNotToStore("openai", "http://127.0.0.1:11434"));
    EXPECT_FALSE(AIClientFactory::asksNotToStore("anthropic", ""));

    auto load = [](std::initializer_list<std::pair<std::string, std::string>> settings)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> configuration = new Poco::Util::XMLConfiguration();
        for (const auto & [name, value] : settings)
            configuration->setString("ai." + name, value);
        return AIClientFactory::loadConfiguration(*configuration);
    };

    EXPECT_EQ("responses", load({{"provider", "openai"}, {"api", "responses"}}).api);
    EXPECT_EQ("chat_completions", load({{"provider", "openai"}, {"api", "chat_completions"}}).api);
    EXPECT_TRUE(load({{"provider", "openai"}}).api.empty());
    EXPECT_THROW(load({{"provider", "openai"}, {"api", "completions"}}), Exception);
    /// The API of Anthropic is one, and without a provider the setting would apply to whichever
    /// the environment selects.
    EXPECT_THROW(load({{"provider", "anthropic"}, {"api", "responses"}}), Exception);
    EXPECT_THROW(load({{"api", "responses"}}), Exception);

    /// A provider that was chosen interactively comes with its API.
    AIConfiguration provider;
    provider.provider = "openai";
    provider.api = "responses";
    AIConfiguration applied;
    AIClientFactory::applyProvider(applied, provider);
    EXPECT_EQ("responses", applied.api);
}

/// The list of the models of OpenAI is in no order and has everything the account can use. The
/// newest generation comes first, and an alias before its dated snapshots.
TEST(AIProviderSetup, SortModelsByVersion)
{
    AIProviderSetup::ModelList models{
        "gpt-4o-2024-08-06",
        "text-embedding-3-large",
        "gpt-6-luna",
        "gpt-5.6",
        "whisper-1",
        "gpt-6.2-sol",
        "gpt-6-luna-2026-10-01",
        "o4-mini",
        "gpt-5.6-luna",
        "gpt-6.1-terra",
        "omni-moderation-latest",
        "gpt-6.2-astra",
        "gpt-5-2025-08-07",
    };

    AIProviderSetup::sortModelsByVersion(models);

    EXPECT_EQ(
        (AIProviderSetup::ModelList{
            "gpt-6.2-sol",
            "gpt-6.2-astra",
            "gpt-6.1-terra",
            "gpt-6-luna",
            "gpt-6-luna-2026-10-01",
            "gpt-5.6",
            "gpt-5.6-luna",
            "gpt-5-2025-08-07",
            "o4-mini",
            "gpt-4o-2024-08-06",
            "text-embedding-3-large",
            "whisper-1",
            "omni-moderation-latest",
        }),
        models);

    /// The version of the models of Anthropic is written with dashes, and the date of a snapshot
    /// is not a part of it.
    models = {"claude-haiku-4-5-20251001", "claude-opus-5-5", "claude-sonnet-4-6", "claude-fable-5-2", "claude-opus-5"};
    AIProviderSetup::sortModelsByVersion(models);
    EXPECT_EQ(
        (AIProviderSetup::ModelList{"claude-opus-5-5", "claude-fable-5-2", "claude-opus-5", "claude-sonnet-4-6", "claude-haiku-4-5-20251001"}),
        models);

    /// The models of the Gemini API. A size in the name of a model, such as `27b`, is not a part
    /// of its version.
    models = {"gemini-3.6-flash", "gemini-3.8-flash", "gemma-3-27b-it", "gemini-4-hydrogen", "gemma-3-1b-it", "gemini-4-carbon"};
    AIProviderSetup::sortModelsByVersion(models);
    EXPECT_EQ(
        (AIProviderSetup::ModelList{"gemini-4-carbon", "gemini-4-hydrogen", "gemini-3.8-flash", "gemini-3.6-flash", "gemma-3-1b-it", "gemma-3-27b-it"}),
        models);
}

TEST(AIProviderSetup, KeepModelsWithNamePart)
{
    const AIProviderSetup::ModelList all{"gpt-6-luna", "gpt-6.2-sol", "gpt-5.6-luna", "gpt-6-Luna-2026-10-01"};

    auto models = all;
    AIProviderSetup::keepModelsWithNamePart(models, "LUNA");
    EXPECT_EQ((AIProviderSetup::ModelList{"gpt-6-luna", "gpt-5.6-luna", "gpt-6-Luna-2026-10-01"}), models);

    models = all;
    AIProviderSetup::keepModelsWithNamePart(models, "6.2");
    EXPECT_EQ((AIProviderSetup::ModelList{"gpt-6.2-sol"}), models);

    models = all;
    AIProviderSetup::keepModelsWithNamePart(models, "opus");
    EXPECT_TRUE(models.empty());
}

TEST(AIProviderSetup, ModelList)
{
    auto models = AIProviderSetup::parseModelList(R"({"object":"list","data":[{"id":"llama3.2:latest","object":"model"},{"id":"qwen3"}]})");
    ASSERT_TRUE(models.has_value());
    EXPECT_EQ((AIProviderSetup::ModelList{"llama3.2:latest", "qwen3"}), *models);

    /// A server without models is still a model server.
    models = AIProviderSetup::parseModelList(R"({"object":"list","data":[]})");
    ASSERT_TRUE(models.has_value());
    EXPECT_TRUE(models->empty());

    /// The names are printed to the terminal, and they come from whatever listens on the port.
    models = AIProviderSetup::parseModelList(R"({"data":[{"id":"good"},{"id":"bad\u001b[2J"},{"id":""},{"name":"no id"}]})");
    ASSERT_TRUE(models.has_value());
    EXPECT_EQ((AIProviderSetup::ModelList{"good"}), *models);

    /// The C1 controls among them: U+009B opens a control sequence without an `ESC`.
    models = AIProviderSetup::parseModelList(R"({"data":[{"id":"bad\u009b31m"},{"id":"bad\u0085extra"},{"id":"good"}]})");
    ASSERT_TRUE(models.has_value());
    EXPECT_EQ((AIProviderSetup::ModelList{"good"}), *models);

    /// Something else listens on the port.
    EXPECT_FALSE(AIProviderSetup::parseModelList("<html>It works!</html>").has_value());
    EXPECT_FALSE(AIProviderSetup::parseModelList(R"(["a", "b"])").has_value());
    EXPECT_FALSE(AIProviderSetup::parseModelList(R"({"models":[]})").has_value());
    EXPECT_FALSE(AIProviderSetup::parseModelList("").has_value());
}

TEST(AIProviderSetup, OllamaURL)
{
    EXPECT_EQ("http://127.0.0.1:11434", AIProviderSetup::getOllamaURL(nullptr));
    EXPECT_EQ("http://127.0.0.1:11434", AIProviderSetup::getOllamaURL(""));
    EXPECT_EQ("http://127.0.0.1:8080", AIProviderSetup::getOllamaURL("127.0.0.1:8080"));
    EXPECT_EQ("http://gpu-box:11434", AIProviderSetup::getOllamaURL("gpu-box"));
    EXPECT_EQ("http://gpu-box:8080", AIProviderSetup::getOllamaURL("http://gpu-box:8080"));
    /// The server listens on the unspecified address to serve other machines as well.
    EXPECT_EQ("http://127.0.0.1:11434", AIProviderSetup::getOllamaURL("0.0.0.0"));
    EXPECT_EQ("http://127.0.0.1:8080", AIProviderSetup::getOllamaURL("0.0.0.0:8080"));
    /// The setup asks a server in plain HTTP only.
    EXPECT_EQ("", AIProviderSetup::getOllamaURL("https://ollama.example.com"));
}

/// Only a server on this machine is asked for its models before the user chooses it, and whether
/// it is on this machine is told from the address alone: a name is not looked up for it.
TEST(AIProviderSetup, OnThisMachine)
{
    EXPECT_TRUE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL(nullptr)));
    EXPECT_TRUE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("0.0.0.0:8080")));
    EXPECT_TRUE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("127.0.0.2")));
    EXPECT_TRUE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("localhost:8080")));
    EXPECT_TRUE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("LocalHost")));
    EXPECT_TRUE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("[::1]:8080")));
    EXPECT_TRUE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("[::]:8080")));

    EXPECT_FALSE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("gpu-box")));
    EXPECT_FALSE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("http://example.com:11434")));
    EXPECT_FALSE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("192.168.1.10:11434")));
    EXPECT_FALSE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("[2001:db8::1]:11434")));
    EXPECT_FALSE(AIProviderSetup::isOnThisMachine(AIProviderSetup::getOllamaURL("localhost.example.com")));
    EXPECT_FALSE(AIProviderSetup::isOnThisMachine("not an address"));
}

TEST(AIProviderSetup, QuoteForShell)
{
    EXPECT_EQ("'/usr/local/bin/ant'", AIProviderSetup::quoteForShell("/usr/local/bin/ant"));
    EXPECT_EQ("'/opt/my tools/ant'", AIProviderSetup::quoteForShell("/opt/my tools/ant"));
    EXPECT_EQ("'it'\\''s'", AIProviderSetup::quoteForShell("it's"));
    EXPECT_EQ("the key", AIClientFactory::runCredentialCommand("echo " + AIProviderSetup::quoteForShell("the key")));
    EXPECT_EQ("$HOME `id` it's", AIClientFactory::runCredentialCommand("echo " + AIProviderSetup::quoteForShell("$HOME `id` it's")));
}

/// When the keys of both providers are present, the one that is picked is a documented
/// priority choice, and the result reports the other one so the user can be told how to
/// switch if the automatic choice is not what they meant.
TEST(AIClientFactory, ReportsUnusedEnvironmentKey)
{
    AIConfiguration config;

    ScopedEnvironment openai_env("OPENAI_API_KEY", "test-openai-key");
    ScopedEnvironment anthropic_env("ANTHROPIC_API_KEY", "test-anthropic-key");
    ScopedEnvironment no_anthropic_token_env("ANTHROPIC_AUTH_TOKEN", std::nullopt);
    ScopedEnvironment no_google_env("GOOGLE_API_KEY", std::nullopt);
    ScopedEnvironment no_gemini_env("GEMINI_API_KEY", std::nullopt);
    ScopedEnvironment no_bedrock_env("AWS_BEARER_TOKEN_BEDROCK", std::nullopt);

    auto result = AIClientFactory::createClient(config);
    ASSERT_TRUE(result.client.has_value());
    EXPECT_EQ("openai", result.provider);
    EXPECT_TRUE(result.inferred_from_env);
    EXPECT_EQ(VectorWithMemoryTracking<std::string>{"ANTHROPIC_API_KEY"}, result.unused_environment_keys);

    /// For each of the other providers, the variable that would be used.
    {
        ScopedEnvironment anthropic_token_env("ANTHROPIC_AUTH_TOKEN", "test-anthropic-token");
        ScopedEnvironment gemini_key_env("GEMINI_API_KEY", "test-gemini-key");

        result = AIClientFactory::createClient(config);
        EXPECT_EQ("openai", result.provider);
        EXPECT_EQ((VectorWithMemoryTracking<std::string>{"ANTHROPIC_API_KEY", "GEMINI_API_KEY"}), result.unused_environment_keys);

        ScopedEnvironment google_key_env("GOOGLE_API_KEY", "test-google-key");
        result = AIClientFactory::createClient(config);
        EXPECT_EQ((VectorWithMemoryTracking<std::string>{"ANTHROPIC_API_KEY", "GOOGLE_API_KEY"}), result.unused_environment_keys);

        /// The key of Amazon Bedrock is the last one that is looked for.
        ScopedEnvironment bedrock_key_env("AWS_BEARER_TOKEN_BEDROCK", "test-bedrock-key");
        result = AIClientFactory::createClient(config);
        EXPECT_EQ("openai", result.provider);
        EXPECT_EQ(
            (VectorWithMemoryTracking<std::string>{"ANTHROPIC_API_KEY", "GOOGLE_API_KEY", "AWS_BEARER_TOKEN_BEDROCK"}),
            result.unused_environment_keys);
    }

    {
        ScopedEnvironment no_openai_env("OPENAI_API_KEY", std::nullopt);
        ScopedEnvironment gemini_key_env("GEMINI_API_KEY", "test-gemini-key");

        result = AIClientFactory::createClient(config);
        EXPECT_EQ("anthropic", result.provider);
        EXPECT_EQ(VectorWithMemoryTracking<std::string>{"GEMINI_API_KEY"}, result.unused_environment_keys);
    }
}

/// The `google` provider is the Gemini API. Its key is in `GOOGLE_API_KEY` or `GEMINI_API_KEY`,
/// and the first one takes precedence, as in the SDKs of Google.
TEST(AIClientFactory, GoogleProvider)
{
    ScopedEnvironment openai_env("OPENAI_API_KEY", std::nullopt);
    ScopedEnvironment anthropic_env("ANTHROPIC_API_KEY", std::nullopt);
    ScopedEnvironment anthropic_token_env("ANTHROPIC_AUTH_TOKEN", std::nullopt);
    ScopedEnvironment google_env("GOOGLE_API_KEY", std::nullopt);
    ScopedEnvironment gemini_env("GEMINI_API_KEY", std::nullopt);
    ScopedEnvironment bedrock_env("AWS_BEARER_TOKEN_BEDROCK", std::nullopt);

    /// A key of the configuration.
    {
        AIConfiguration config;
        config.provider = "google";
        config.api_key = "configured-key";
        config.base_url = "https://gemini-gateway.example.com/v1beta/";

        auto result = AIClientFactory::createClient(config);
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("google", result.provider);
        EXPECT_EQ("google", result.client->provider_name());
        EXPECT_FALSE(result.client->default_model().empty());
        EXPECT_FALSE(result.inferred_from_env);
        EXPECT_TRUE(result.environment_variable.empty());
        EXPECT_EQ("https://gemini-gateway.example.com", result.base_url);

        config.base_url.clear();
        result = AIClientFactory::createClient(config);
        ASSERT_TRUE(result.client.has_value());
        EXPECT_TRUE(result.base_url.empty());
    }

    /// The provider without a key, and no key in the environment.
    {
        AIConfiguration config;
        config.provider = "google";
        EXPECT_ANY_THROW(AIClientFactory::createClient(config));
    }

    /// Nothing is configured: the key of the environment selects the provider.
    {
        ScopedEnvironment gemini_key_env("GEMINI_API_KEY", "test-gemini-key");

        auto result = AIClientFactory::createClient({});
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("google", result.provider);
        EXPECT_TRUE(result.inferred_from_env);
        EXPECT_EQ("GEMINI_API_KEY", result.environment_variable);
        EXPECT_TRUE(result.unused_environment_keys.empty());
        EXPECT_TRUE(result.base_url.empty());

        /// An empty variable is not a key.
        {
            ScopedEnvironment empty_google_key_env("GOOGLE_API_KEY", "");
            EXPECT_EQ("GEMINI_API_KEY", AIClientFactory::createClient({}).environment_variable);
        }

        ScopedEnvironment google_key_env("GOOGLE_API_KEY", "test-google-key");
        EXPECT_EQ("GOOGLE_API_KEY", AIClientFactory::createClient({}).environment_variable);

        /// The key of Amazon Bedrock is looked for after the ones of Google.
        {
            ScopedEnvironment bedrock_key_env("AWS_BEARER_TOKEN_BEDROCK", "test-bedrock-key");
            result = AIClientFactory::createClient({});
            EXPECT_EQ("google", result.provider);
            EXPECT_EQ(VectorWithMemoryTracking<std::string>{"AWS_BEARER_TOKEN_BEDROCK"}, result.unused_environment_keys);
        }

        /// The provider is configured, and its key is not: it comes from the environment.
        AIConfiguration config;
        config.provider = "google";
        result = AIClientFactory::createClient(config);
        ASSERT_TRUE(result.client.has_value());
        EXPECT_TRUE(result.inferred_from_env);
        EXPECT_EQ("GOOGLE_API_KEY", result.environment_variable);

        /// The keys of OpenAI and of Anthropic are looked for first.
        ScopedEnvironment anthropic_key_env("ANTHROPIC_API_KEY", "test-anthropic-key");
        result = AIClientFactory::createClient({});
        EXPECT_EQ("anthropic", result.provider);
        EXPECT_EQ(VectorWithMemoryTracking<std::string>{"GOOGLE_API_KEY"}, result.unused_environment_keys);
    }

    /// The settings that are of another provider.
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration();
        config->setString("ai.provider", "google");
        config->setString("ai.api_key", "configured-key");
        EXPECT_EQ("google", AIClientFactory::loadConfiguration(*config).provider);

        config->setString("ai.api", "responses");
        EXPECT_THROW(AIClientFactory::loadConfiguration(*config), Exception);
    }
}

/// The `bedrock` provider is Amazon Bedrock. It has no credential of its own in the configuration:
/// the credentials of AWS are found on the machine, and what the client knows is the Region.
TEST(AIClientFactory, BedrockProvider)
{
    ScopedEnvironment openai_env("OPENAI_API_KEY", std::nullopt);
    ScopedEnvironment anthropic_env("ANTHROPIC_API_KEY", std::nullopt);
    ScopedEnvironment anthropic_token_env("ANTHROPIC_AUTH_TOKEN", std::nullopt);
    ScopedEnvironment google_env("GOOGLE_API_KEY", std::nullopt);
    ScopedEnvironment gemini_env("GEMINI_API_KEY", std::nullopt);
    ScopedEnvironment bedrock_env("AWS_BEARER_TOKEN_BEDROCK", std::nullopt);
    ScopedEnvironment region_env("AWS_REGION", std::nullopt);
    ScopedEnvironment default_region_env("AWS_DEFAULT_REGION", std::nullopt);
    ScopedEnvironment endpoint_env("AWS_ENDPOINT_URL", std::nullopt);
    ScopedEnvironment bedrock_endpoint_env("AWS_ENDPOINT_URL_BEDROCK", std::nullopt);
    /// As little of the machine that runs the test as possible: neither the instance metadata
    /// service nor, unless another test has made the AWS SDK read them already, the configuration
    /// files of AWS in the home directory. The clients are only created, and nothing is sent.
    ScopedEnvironment no_metadata_env("AWS_EC2_METADATA_DISABLED", "true");
    ScopedEnvironment config_file_env("AWS_CONFIG_FILE", "/nonexistent/aws/config");
    ScopedEnvironment credentials_file_env("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/aws/credentials");
    ScopedEnvironment profile_env("AWS_PROFILE", std::nullopt);
    ScopedEnvironment web_identity_env("AWS_WEB_IDENTITY_TOKEN_FILE", std::nullopt);
    ScopedEnvironment role_env("AWS_ROLE_ARN", std::nullopt);
    ScopedEnvironment container_env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", std::nullopt);
    ScopedEnvironment container_full_env("AWS_CONTAINER_CREDENTIALS_FULL_URI", std::nullopt);
    /// The provider is not set up without credentials to sign the requests with, so there are
    /// some, and they are the first that are looked at. What is said without any is checked by
    /// `06038_client_ai_bedrock_provider`, for the same reason as the Region below.
    ScopedEnvironment access_key_env("AWS_ACCESS_KEY_ID", "test-access-key");
    ScopedEnvironment secret_key_env("AWS_SECRET_ACCESS_KEY", "test-secret-key");
    ScopedEnvironment session_token_env("AWS_SESSION_TOKEN", std::nullopt);

    AIConfiguration config;
    config.provider = "bedrock";

    if (!AIClientFactory::hasBedrock())
    {
        /// A build without the AWS SDK says so, instead of calling the provider unknown.
        config.aws_region = "us-east-1";
        try
        {
            AIClientFactory::createClient(config);
            FAIL() << "The provider is not built in";
        }
        catch (const Exception & e)
        {
            EXPECT_NE(e.message().find("AWS SDK"), std::string::npos);
        }
        return;
    }

    /// The HTTP client that ClickHouse gives to the AWS SDK takes the filter of remote hosts from
    /// the global context.
    getContext();

    /// What happens without a Region is not checked here: the Region may also be of the shared
    /// configuration file of AWS, which the AWS SDK reads once in a process, so another test may
    /// have made it read the one of the machine. `06038_client_ai_bedrock_provider` checks it.
    {
        config.aws_region = "eu-central-1";
        auto result = AIClientFactory::createClient(config);
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("bedrock", result.provider);
        EXPECT_EQ("bedrock", result.client->provider_name());
        EXPECT_FALSE(result.client->default_model().empty());
        EXPECT_EQ("eu-central-1", result.aws_region);
        /// The provider was chosen, and the credential is whatever AWS has: nothing is inferred.
        EXPECT_FALSE(result.inferred_from_env);
        EXPECT_TRUE(result.environment_variable.empty());
        EXPECT_TRUE(result.base_url.empty());
    }

    /// A name that cannot be a Region does not become a part of a host name.
    {
        AIConfiguration wrong = config;
        wrong.aws_region = "eu-central-1.example.com";
        EXPECT_THROW(AIClientFactory::createClient(wrong), Exception);
    }

    /// The endpoint of the Bedrock runtime, of the configuration.
    {
        AIConfiguration with_endpoint = config;
        with_endpoint.base_url = "https://vpce-1.bedrock-runtime.eu-central-1.vpce.amazonaws.com/";
        auto result = AIClientFactory::createClient(with_endpoint);
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("https://vpce-1.bedrock-runtime.eu-central-1.vpce.amazonaws.com", result.base_url);
    }

    /// The endpoint that the environment has for the AWS SDK is where the requests go, so it is
    /// reported. The one of the configuration takes precedence.
    {
        ScopedEnvironment endpoint("AWS_ENDPOINT_URL", "http://127.0.0.1:1");
        auto result = AIClientFactory::createClient(config);
        EXPECT_EQ("http://127.0.0.1:1", result.base_url);

        ScopedEnvironment bedrock_endpoint("AWS_ENDPOINT_URL_BEDROCK", "http://127.0.0.1:2");
        result = AIClientFactory::createClient(config);
        EXPECT_EQ("http://127.0.0.1:2", result.base_url);

        AIConfiguration with_endpoint = config;
        with_endpoint.base_url = "http://127.0.0.1:3";
        result = AIClientFactory::createClient(with_endpoint);
        EXPECT_EQ("http://127.0.0.1:3", result.base_url);
    }

    /// The Region of the environment, when the configuration has none.
    {
        AIConfiguration without_region;
        without_region.provider = "bedrock";

        ScopedEnvironment default_region("AWS_DEFAULT_REGION", "us-west-2");
        EXPECT_EQ("us-west-2", AIClientFactory::createClient(without_region).aws_region);

        ScopedEnvironment region("AWS_REGION", "us-east-1");
        EXPECT_EQ("us-east-1", AIClientFactory::createClient(without_region).aws_region);
        EXPECT_EQ("eu-central-1", AIClientFactory::createClient(config).aws_region);
    }

    /// Nothing is configured. The credentials of AWS do not select the provider: they are there
    /// for every service of AWS.
    {
        ScopedEnvironment region("AWS_REGION", "us-east-1");

        auto result = AIClientFactory::createClient({});
        EXPECT_FALSE(result.client.has_value());
        EXPECT_TRUE(result.no_configuration_found);
    }

    /// The API key of Amazon Bedrock does, together with a Region. The requests are not signed
    /// then, and the credentials of AWS are not needed.
    {
        ScopedEnvironment no_access_key_env("AWS_ACCESS_KEY_ID", std::nullopt);
        ScopedEnvironment no_secret_key_env("AWS_SECRET_ACCESS_KEY", std::nullopt);
        ScopedEnvironment key_env("AWS_BEARER_TOKEN_BEDROCK", "test-bedrock-key");
        ScopedEnvironment region("AWS_REGION", "us-east-1");
        auto result = AIClientFactory::createClient({});
        ASSERT_TRUE(result.client.has_value());
        EXPECT_EQ("bedrock", result.provider);
        EXPECT_TRUE(result.inferred_from_env);
        EXPECT_EQ("AWS_BEARER_TOKEN_BEDROCK", result.environment_variable);
        EXPECT_EQ("us-east-1", result.aws_region);
        EXPECT_TRUE(result.unused_environment_keys.empty());

        /// The keys of the other providers are looked for first.
        ScopedEnvironment gemini_key_env("GEMINI_API_KEY", "test-gemini-key");
        result = AIClientFactory::createClient({});
        EXPECT_EQ("google", result.provider);
        EXPECT_EQ(VectorWithMemoryTracking<std::string>{"AWS_BEARER_TOKEN_BEDROCK"}, result.unused_environment_keys);
    }
}

/// Test configuration loading with missing required fields
TEST(AIClientFactory, MissingRequiredFields)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration();
    
    // Missing provider - should remain empty
    config->setString("ai.api_key", "test_key");
    
    AIConfiguration ai_config = AIClientFactory::loadConfiguration(*config);
    EXPECT_TRUE(ai_config.provider.empty()); // Should remain empty
    
    // Missing API key - should remain empty
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config2 = new Poco::Util::XMLConfiguration();
    config2->setString("ai.provider", "anthropic");
    
    ai_config = AIClientFactory::loadConfiguration(*config2);
    EXPECT_TRUE(ai_config.api_key.empty());
}

}

#endif // USE_CLIENT_AI
