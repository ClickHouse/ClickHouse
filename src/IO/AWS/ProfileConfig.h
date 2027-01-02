#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Common/MapWithMemoryTracking.h>
#include <Common/SecretString.h>
#include <IO/AWS/Credentials.h>

#include <map>


/// The shared configuration files of the AWS tools: `credentials` and `config` in the `.aws` directory of the home directory.
/// See https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html
namespace DB::AWS
{

/// A section of a file: the settings by their names.
struct Profile
{
    MapWithMemoryTracking<String, String, std::less<>> values;
    /// `aws_secret_access_key` and `aws_session_token` are kept apart from the other settings,
    /// in memory that is excluded from core dumps. They are not in `values`.
    MapWithMemoryTracking<String, SecretString, std::less<>> secrets;

    /// An empty string if there is no such setting. Always an empty string for a secret, see `getSecret`.
    [[nodiscard]] const String & getValue(std::string_view name) const;

    /// The value of `aws_secret_access_key` or `aws_session_token`; an empty string if there is no such setting.
    [[nodiscard]] std::string_view getSecret(std::string_view name) const;

    /// The credentials of the profile: `aws_access_key_id`, `aws_secret_access_key` and `aws_session_token`.
    [[nodiscard]] Credentials getCredentials() const;
};

struct ProfileConfig
{
    /// By the name of the profile.
    MapWithMemoryTracking<String, Profile, std::less<>> profiles;
    /// The `[sso-session name]` sections, which several profiles can refer to with `sso_session`.
    MapWithMemoryTracking<String, Profile, std::less<>> sso_sessions;
    /// The `[services name]` sections of the configuration file, which a profile refers to with `services`.
    /// A setting of a service there is nested, and its name goes after the name of the service and a dot:
    /// `endpoint_url` under `bedrock =` is `bedrock.endpoint_url`.
    MapWithMemoryTracking<String, Profile, std::less<>> services;

    /// nullptr if there is no such profile.
    [[nodiscard]] const Profile * tryGetProfile(std::string_view name) const;

    /// The `[sso-session name]` section that the profile refers to with `sso_session`, with the name of the section.
    /// nullptr if the profile does not refer to a section, or if there is no such section.
    [[nodiscard]] const std::pair<const String, Profile> * tryGetSSOSession(const Profile & profile) const;

    /// In the configuration file a profile is `[profile name]`, and only the default one is `[default]`.
    /// In the credentials file a profile is `[name]`.
    static ProfileConfig parse(std::string_view content, bool is_config_file);

    /// A file that does not exist, or that this process is not allowed to read, is the same as an empty file:
    /// the files are optional, and the home directory of the user of a server is often not readable by it.
    static ProfileConfig load(const String & path, bool is_config_file);
};

/// The value of an environment variable; an empty string if it is not set.
String getEnvironmentVariable(const char * name);

/// `AWS_SHARED_CREDENTIALS_FILE`, or the file `credentials` in `~/.aws`.
String getCredentialsFilePath();

/// `AWS_CONFIG_FILE`, or the file `config` in `~/.aws`.
String getConfigFilePath();

/// The directory of the credentials file. The AWS tools keep their other files next to it,
/// such as the tokens of IAM Identity Center in `sso/cache`. Empty if the credentials file has no directory.
String getProfileDirectory();

/// `AWS_DEFAULT_PROFILE`, or `AWS_PROFILE`, or `default`.
String getProfileName();

/// The configuration file and the credentials file are read when they are first needed and kept:
/// the settings of a profile are asked for whenever a client is created, and that must not read files.
/// Neither the content of a file nor its secrets are kept in memory that goes into a core dump.
struct ProfileFiles
{
    ProfileConfig config;
    ProfileConfig credentials;
};

std::shared_ptr<const ProfileFiles> getCachedProfileFiles();

/// Reads the files again. A process calls it if it has changed the environment variables that name the files,
/// or the files themselves, as the tests do.
void reloadCachedProfileFiles();

/// The profile of the configuration file as `getCachedProfileFiles` has it; an empty one if there is no such profile.
Profile getCachedConfigProfile(const String & name);

/// The profile from the configuration file, with the settings of the same profile of the credentials file on top of it.
/// Both are taken from `getCachedProfileFiles`.
Profile loadProfile(const String & name);

/// The endpoint of a service that is set outside of its client, where all the AWS SDKs look for it. In the order
/// of precedence: `AWS_ENDPOINT_URL_<SERVICE>`, `AWS_ENDPOINT_URL`, the `endpoint_url` of the service in the
/// `[services name]` section that the profile refers to, the `endpoint_url` of the profile.
/// `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` and `ignore_configured_endpoint_urls` of the profile turn all of them off.
/// `service` is the name that the SDKs have for the service there, such as `glue` or `bedrock`.
/// An empty string if no endpoint is set. An endpoint that the client itself is given goes before this one,
/// and this one goes before the endpoint of the region.
String getConfiguredEndpoint(std::string_view service);

}

#endif
