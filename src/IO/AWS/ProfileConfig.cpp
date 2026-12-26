#include <IO/AWS/ProfileConfig.h>

#if USE_AWS_S3

#include <base/clickhouseGetEnv.h>
#include <Common/NoDumpAllocator.h>
#include <Common/StringUtils.h>
#include <IO/ReadBufferFromFile.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <filesystem>
#include <mutex>
#include <vector>

#include <pwd.h>
#include <unistd.h>


namespace DB::AWS
{

namespace
{

const String empty_string;

/// The settings that are secrets: they are kept in `Profile::secrets`.
bool isSecretSetting(std::string_view name)
{
    return name == "aws_secret_access_key" || name == "aws_session_token";
}

std::string_view trimView(std::string_view s)
{
    while (!s.empty() && isWhitespaceASCII(s.front()))
        s.remove_prefix(1);
    while (!s.empty() && isWhitespaceASCII(s.back()))
        s.remove_suffix(1);
    return s;
}

/// A comment at the end of a line begins with `#` or `;` after a whitespace.
std::string_view stripInlineComment(std::string_view s)
{
    for (size_t i = 1; i < s.size(); ++i)
        if ((s[i] == '#' || s[i] == ';') && isWhitespaceASCII(s[i - 1]))
            return s.substr(0, i);
    return s;
}

/// `HOME`, and if it is not set or is empty, the home directory of the user in the passwd database:
/// a server that is started without a login shell has no `HOME`.
/// The filesystem isolation of the server makes the same directory visible, see `programs/server/FilesystemIsolationPaths.cpp`.
String getHomeDirectory()
{
    String home = getEnvironmentVariable("HOME");

    if (home.empty())
    {
        passwd entry{};
        passwd * result = nullptr;
        std::array<char, 4096> buffer{};
        if (getpwuid_r(getuid(), &entry, buffer.data(), buffer.size(), &result) == 0 && result && result->pw_dir)
            home = result->pw_dir;
    }

    return String(trimView(home));
}

/// The directory where the files are unless the environment says otherwise: `~/.aws`.
String getDefaultDirectory()
{
    String home = getHomeDirectory();
    if (home.empty())
        return {};
    return (std::filesystem::path(home) / ".aws").string();
}

std::shared_ptr<const ProfileFiles> readProfileFiles()
{
    auto files = std::make_shared<ProfileFiles>();
    files->config = ProfileConfig::load(getConfigFilePath(), /* is_config_file */ true);
    files->credentials = ProfileConfig::load(getCredentialsFilePath(), /* is_config_file */ false);
    return files;
}

std::mutex cached_profile_files_mutex;
std::shared_ptr<const ProfileFiles> cached_profile_files;

}

const String & Profile::getValue(std::string_view name) const
{
    auto it = values.find(name);
    return it == values.end() ? empty_string : it->second;
}

std::string_view Profile::getSecret(std::string_view name) const
{
    auto it = secrets.find(name);
    return it == secrets.end() ? std::string_view{} : std::string_view(it->second);
}

Credentials Profile::getCredentials() const
{
    return Credentials(getValue("aws_access_key_id"), getSecret("aws_secret_access_key"), getSecret("aws_session_token"));
}

const Profile * ProfileConfig::tryGetProfile(std::string_view name) const
{
    auto it = profiles.find(name);
    return it == profiles.end() ? nullptr : &it->second;
}

const std::pair<const String, Profile> * ProfileConfig::tryGetSSOSession(const Profile & profile) const
{
    const String & name = profile.getValue("sso_session");
    if (name.empty())
        return nullptr;
    auto it = sso_sessions.find(name);
    return it == sso_sessions.end() ? nullptr : &*it;
}

ProfileConfig ProfileConfig::parse(std::string_view content, bool is_config_file)
{
    ProfileConfig res;

    /// The section that the settings go to; nullptr while inside of a section that is not needed.
    Profile * current = nullptr;
    /// A setting with an empty value can be followed by indented lines with its nested settings.
    /// They are not settings of a profile, and they are skipped there. In a `services` section they are
    /// what the section is for: they are kept under the name of that setting and a dot.
    /// A nested setting is indented more than its parent: a following line with the same indentation, such as
    /// the next setting of an indented profile, is a setting of its own.
    bool previous_value_is_empty = false;
    size_t parent_indentation = 0;
    bool current_is_services = false;
    String parent_name;

    while (!content.empty())
    {
        size_t end_of_line = content.find('\n');
        std::string_view raw_line = content.substr(0, end_of_line);
        content.remove_prefix(end_of_line == std::string_view::npos ? content.size() : end_of_line + 1);

        std::string_view line = trimView(raw_line);
        if (line.empty() || line.front() == '#' || line.front() == ';')
            continue;

        if (line.front() == '[')
        {
            previous_value_is_empty = false;
            current_is_services = false;
            current = nullptr;

            size_t closing = line.find(']');
            if (closing == std::string_view::npos)
                continue;

            std::string_view header = trimView(line.substr(1, closing - 1));
            std::string_view kind;
            std::string_view name = header;
            if (size_t space = header.find_first_of(" \t"); space != std::string_view::npos)
            {
                kind = header.substr(0, space);
                name = trimView(header.substr(space + 1));
            }

            if (kind.empty())
            {
                /// In the configuration file only the default profile goes without the `profile` word.
                if (!is_config_file || name == "default")
                    current = &res.profiles[String(name)];
            }
            else if (kind == "profile")
            {
                if (is_config_file)
                    current = &res.profiles[String(name)];
            }
            else if (kind == "sso-session")
            {
                current = &res.sso_sessions[String(name)];
            }
            else if (kind == "services")
            {
                if (is_config_file)
                {
                    current = &res.services[String(name)];
                    current_is_services = true;
                }
            }
            continue;
        }

        size_t indentation = 0;
        while (indentation < raw_line.size() && isWhitespaceASCII(raw_line[indentation]))
            ++indentation;
        if (previous_value_is_empty && indentation > parent_indentation)
        {
            size_t nested_equals = line.find('=');
            if (current && current_is_services && nested_equals != std::string_view::npos)
                current->values[parent_name + "." + String(trimView(line.substr(0, nested_equals)))]
                    = String(trimView(stripInlineComment(line.substr(nested_equals + 1))));
            continue;
        }

        size_t equals = line.find('=');
        if (equals == std::string_view::npos)
            continue;

        std::string_view name = trimView(line.substr(0, equals));
        std::string_view value = trimView(stripInlineComment(line.substr(equals + 1)));
        previous_value_is_empty = value.empty();
        if (previous_value_is_empty)
        {
            parent_name = String(name);
            parent_indentation = indentation;
        }

        if (current && !name.empty())
        {
            if (isSecretSetting(name))
                current->secrets[String(name)] = SecretString(value);
            else
                current->values[String(name)] = String(value);
        }
    }

    return res;
}

ProfileConfig ProfileConfig::load(const String & path, bool is_config_file)
{
    if (path.empty() || ::access(path.c_str(), R_OK) != 0)
        return {};

    /// The files have secrets, so neither the buffer of reading nor the content goes into a core dump.
    using NoDumpBytes = std::vector<char, NoDumpAllocator<char>>; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: a custom allocator, which the tracking containers do not take.
    NoDumpBytes buffer(64 * 1024);
    NoDumpBytes content;
    ReadBufferFromFile in(path, buffer.size(), /* flags */ -1, buffer.data());
    while (!in.eof())
    {
        content.insert(content.end(), in.position(), in.buffer().end());
        in.position() = in.buffer().end();
    }
    return parse(std::string_view(content.data(), content.size()), is_config_file);
}

String getEnvironmentVariable(const char * name)
{
    const char * value = clickhouseGetEnv(name);
    return value ? String(value) : String{};
}

String getCredentialsFilePath()
{
    if (String path = getEnvironmentVariable("AWS_SHARED_CREDENTIALS_FILE"); !path.empty())
        return path;
    String directory = getDefaultDirectory();
    return directory.empty() ? String{} : (std::filesystem::path(directory) / "credentials").string();
}

String getConfigFilePath()
{
    if (String path = getEnvironmentVariable("AWS_CONFIG_FILE"); !path.empty())
        return path;
    String directory = getDefaultDirectory();
    return directory.empty() ? String{} : (std::filesystem::path(directory) / "config").string();
}

String getProfileDirectory()
{
    String credentials_file = getCredentialsFilePath();
    size_t last_separator = credentials_file.rfind('/');
    if (last_separator == String::npos)
        return {};
    return credentials_file.substr(0, last_separator);
}

String getProfileName()
{
    /// The order of the AWS SDK for C++. The other AWS tools look at `AWS_PROFILE` first. The order matters
    /// only if both are set, and it is kept so that an upgrade of ClickHouse does not change the profile.
    if (String name = getEnvironmentVariable("AWS_DEFAULT_PROFILE"); !name.empty())
        return name;
    if (String name = getEnvironmentVariable("AWS_PROFILE"); !name.empty())
        return name;
    return "default";
}

std::shared_ptr<const ProfileFiles> getCachedProfileFiles()
{
    std::lock_guard lock(cached_profile_files_mutex);
    if (!cached_profile_files)
        cached_profile_files = readProfileFiles();
    return cached_profile_files;
}

void reloadCachedProfileFiles()
{
    auto files = readProfileFiles();
    std::lock_guard lock(cached_profile_files_mutex);
    cached_profile_files = std::move(files);
}

Profile getCachedConfigProfile(const String & name)
{
    auto files = getCachedProfileFiles();
    if (const auto * profile = files->config.tryGetProfile(name))
        return *profile;
    return {};
}

Profile loadProfile(const String & name)
{
    auto files = getCachedProfileFiles();

    Profile res;
    if (const auto * profile = files->config.tryGetProfile(name))
        res = *profile;

    if (const auto * profile = files->credentials.tryGetProfile(name))
    {
        for (const auto & [key, value] : profile->values)
            res.values[key] = value;
        for (const auto & [key, value] : profile->secrets)
            res.secrets[key] = value;
    }

    return res;
}

namespace
{

bool isTrueValue(std::string_view value)
{
    return value == "1" || std::ranges::equal(value, std::string_view("true"), {}, [](char c) { return toLowerASCII(c); });
}

/// The name of a service as it is in the name of an environment variable, such as `BEDROCK_RUNTIME` of `bedrock-runtime`.
/// The names of the services in a `[services name]` section are compared in this form as well.
String normalizeServiceName(std::string_view service)
{
    String res(service);
    for (char & c : res)
        c = (c == ' ' || c == '-') ? '_' : toUpperASCII(c);
    return res;
}

}

String getConfiguredEndpoint(std::string_view service)
{
    if (isTrueValue(getEnvironmentVariable("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS")))
        return {};

    const auto files = getCachedProfileFiles();
    const Profile * profile = files->config.tryGetProfile(getProfileName());
    if (profile && isTrueValue(profile->getValue("ignore_configured_endpoint_urls")))
        return {};

    /// The endpoint of the service goes before the one of all the services, and the environment goes before the profile.
    const String service_name = normalizeServiceName(service);
    if (String endpoint = getEnvironmentVariable(("AWS_ENDPOINT_URL_" + service_name).c_str()); !endpoint.empty())
        return endpoint;
    if (String endpoint = getEnvironmentVariable("AWS_ENDPOINT_URL"); !endpoint.empty())
        return endpoint;

    if (!profile)
        return {};

    if (const String & services_name = profile->getValue("services"); !services_name.empty())
    {
        if (auto it = files->config.services.find(services_name); it != files->config.services.end())
        {
            /// A setting of a service is kept as the name of the service, a dot, and the name of the setting.
            static constexpr std::string_view suffix = ".endpoint_url";
            for (const auto & [name, value] : it->second.values)
            {
                if (!value.empty() && name.ends_with(suffix)
                    && normalizeServiceName(std::string_view(name).substr(0, name.size() - suffix.size())) == service_name)
                    return value;
            }
        }
    }

    return profile->getValue("endpoint_url");
}

}

#endif
