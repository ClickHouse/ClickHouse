#include <IO/AWS/ProfileConfig.h>

#if USE_AWS_S3

#include <Common/StringUtils.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>

#include <cstdlib>
#include <filesystem>


namespace DB::AWS
{

namespace
{

const String empty_string;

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

String getHomeDirectory()
{
    return getEnvironmentVariable("HOME");
}

}

const String & Profile::getValue(std::string_view name) const
{
    auto it = values.find(name);
    return it == values.end() ? empty_string : it->second;
}

Credentials Profile::getCredentials() const
{
    return Credentials(getValue("aws_access_key_id"), getValue("aws_secret_access_key"), getValue("aws_session_token"));
}

const Profile * ProfileConfig::tryGetProfile(std::string_view name) const
{
    auto it = profiles.find(name);
    return it == profiles.end() ? nullptr : &it->second;
}

ProfileConfig ProfileConfig::parse(std::string_view content, bool is_config_file)
{
    ProfileConfig res;

    /// The section that the settings go to; nullptr while inside of a section that is not needed.
    Profile * current = nullptr;
    /// A setting with an empty value can be followed by indented lines with its nested settings. They are skipped.
    bool previous_value_is_empty = false;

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
            continue;
        }

        bool is_indented = isWhitespaceASCII(raw_line.front());
        if (is_indented && previous_value_is_empty)
            continue;

        size_t equals = line.find('=');
        if (equals == std::string_view::npos)
            continue;

        std::string_view name = trimView(line.substr(0, equals));
        std::string_view value = trimView(stripInlineComment(line.substr(equals + 1)));
        previous_value_is_empty = value.empty();

        if (current && !name.empty())
            current->values[String(name)] = String(value);
    }

    return res;
}

ProfileConfig ProfileConfig::load(const String & path, bool is_config_file)
{
    if (path.empty() || !std::filesystem::exists(path))
        return {};

    String content;
    ReadBufferFromFile in(path);
    readStringUntilEOF(content, in);
    return parse(content, is_config_file);
}

String getEnvironmentVariable(const char * name)
{
    const char * value = std::getenv(name); /// NOLINT(concurrency-mt-unsafe): the environment is not changed after the start.
    return value ? String(value) : String{};
}

String getProfileDirectory()
{
    String home = getHomeDirectory();
    if (home.empty())
        return {};
    return (std::filesystem::path(home) / ".aws").string();
}

String getCredentialsFilePath()
{
    if (String path = getEnvironmentVariable("AWS_SHARED_CREDENTIALS_FILE"); !path.empty())
        return path;
    String directory = getProfileDirectory();
    return directory.empty() ? String{} : (std::filesystem::path(directory) / "credentials").string();
}

String getConfigFilePath()
{
    if (String path = getEnvironmentVariable("AWS_CONFIG_FILE"); !path.empty())
        return path;
    String directory = getProfileDirectory();
    return directory.empty() ? String{} : (std::filesystem::path(directory) / "config").string();
}

String getProfileName()
{
    if (String name = getEnvironmentVariable("AWS_PROFILE"); !name.empty())
        return name;
    if (String name = getEnvironmentVariable("AWS_DEFAULT_PROFILE"); !name.empty())
        return name;
    return "default";
}

Profile loadProfile(const String & name)
{
    Profile res;
    auto config = ProfileConfig::load(getConfigFilePath(), /* is_config_file */ true);
    if (const auto * profile = config.tryGetProfile(name))
        res = *profile;

    auto credentials = ProfileConfig::load(getCredentialsFilePath(), /* is_config_file */ false);
    if (const auto * profile = credentials.tryGetProfile(name))
        for (const auto & [key, value] : profile->values)
            res.values[key] = value;

    return res;
}

}

#endif
