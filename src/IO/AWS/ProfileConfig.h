#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/Credentials.h>

#include <map>


/// The shared configuration files of the AWS tools: `~/.aws/credentials` and `~/.aws/config`.
/// See https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html
namespace DB::AWS
{

/// A section of a file: the settings by their names.
struct Profile
{
    std::map<String, String, std::less<>> values;

    /// An empty string if there is no such setting.
    const String & getValue(std::string_view name) const;

    /// The credentials of the profile: `aws_access_key_id`, `aws_secret_access_key` and `aws_session_token`.
    Credentials getCredentials() const;
};

struct ProfileConfig
{
    /// By the name of the profile.
    std::map<String, Profile, std::less<>> profiles;
    /// The `[sso-session name]` sections, which several profiles can refer to with `sso_session`.
    std::map<String, Profile, std::less<>> sso_sessions;

    /// nullptr if there is no such profile.
    const Profile * tryGetProfile(std::string_view name) const;

    /// In the configuration file a profile is `[profile name]`, and only the default one is `[default]`.
    /// In the credentials file a profile is `[name]`.
    static ProfileConfig parse(std::string_view content, bool is_config_file);

    /// A file that does not exist is the same as an empty file.
    static ProfileConfig load(const String & path, bool is_config_file);
};

/// The value of an environment variable; an empty string if it is not set.
String getEnvironmentVariable(const char * name);

/// `AWS_SHARED_CREDENTIALS_FILE`, or `~/.aws/credentials`.
String getCredentialsFilePath();

/// `AWS_CONFIG_FILE`, or `~/.aws/config`.
String getConfigFilePath();

/// The directory of the files above: `~/.aws`. Empty if the home directory is unknown.
String getProfileDirectory();

/// `AWS_PROFILE`, or `AWS_DEFAULT_PROFILE`, or `default`.
String getProfileName();

/// The profile from the configuration file, with the settings of the same profile of the credentials file on top of it.
Profile loadProfile(const String & name);

}

#endif
