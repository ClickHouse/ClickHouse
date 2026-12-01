#include <cstring>
#include <string_view>
#include <Common/clearPasswordFromCommandLine.h>

#if defined(OS_WINDOWS)
#include <cstdlib>
#include <string>
#include <Poco/UnWindows.h>
#endif

using namespace std::literals;

#if defined(OS_WINDOWS)
namespace
{

/// Whether the occurrence of a value at `pos` is a whole argument or the value of `--option=value`:
/// a short credential must not blank unrelated parts of the command line that happen to contain it.
template <typename Char>
bool isWholeValue(const Char * begin, const Char * pos, size_t length)
{
    auto is_boundary = [](Char c) { return c == ' ' || c == '\t' || c == '"' || c == '=' || c == ':'; };
    const bool before = pos == begin || is_boundary(pos[-1]);
    const Char after = pos[length];
    return before && (after == 0 || is_boundary(after));
}

template <typename Char>
void overwrite(Char * text, const std::basic_string<Char> & value)
{
    if (!text || value.empty())
        return;
    const size_t text_length = std::char_traits<Char>::length(text);
    for (size_t pos = 0; pos + value.size() <= text_length; ++pos)
    {
        if (std::char_traits<Char>::compare(text + pos, value.data(), value.size()) == 0 && isWholeValue(text, text + pos, value.size()))
        {
            for (size_t i = 0; i < value.size(); ++i)
                text[pos + i] = Char('*');
            pos += value.size() - 1;
        }
    }
}

/// On Windows `argv` here is a UTF-8 copy made by `main` (see `getUtf8Argv`), while the process keeps
/// the command line it was started with: the UTF-16 one that other processes read from its process
/// parameters (`GetCommandLineW` points into it), its narrow copy, and the C runtime's `__argv` built
/// from that. Blank the credential in each of them as well.
void clearFromWindowsCommandLine(std::string_view utf8_value)
{
    if (utf8_value.empty())
        return;

    const int wide_size = MultiByteToWideChar(CP_UTF8, 0, utf8_value.data(), static_cast<int>(utf8_value.size()), nullptr, 0);
    if (wide_size <= 0)
        return;
    std::wstring wide(wide_size, L'\0');
    MultiByteToWideChar(CP_UTF8, 0, utf8_value.data(), static_cast<int>(utf8_value.size()), wide.data(), wide_size);
    overwrite(GetCommandLineW(), wide);

    const int narrow_size = WideCharToMultiByte(CP_ACP, 0, wide.data(), wide_size, nullptr, 0, nullptr, nullptr);
    if (narrow_size > 0)
    {
        std::string narrow(narrow_size, '\0');
        WideCharToMultiByte(CP_ACP, 0, wide.data(), wide_size, narrow.data(), narrow_size, nullptr, nullptr);
        overwrite(GetCommandLineA(), narrow);
        if (__argv)
            for (char ** arg = __argv; *arg; ++arg)
                overwrite(*arg, narrow);
        SecureZeroMemory(narrow.data(), narrow.size());
    }
    SecureZeroMemory(wide.data(), wide.size() * sizeof(wchar_t));
}

}
#endif

void clearPasswordFromCommandLine(int argc, char ** argv)
{
    /// Options of the programs calling this function whose values are credentials.
    static constexpr std::string_view secret_options[]
        = {"--password"sv, "--jwt"sv, "--ssh-key-passphrase"sv, "--one-time-password"sv, "--oauth-client-secret"sv, "--identity"sv};

    /// Backwards, so that an option is recognized before a preceding `--password` without a value zeroes it.
    for (int arg = argc - 1; arg >= 1; --arg)
    {
        const std::string_view argument = argv[arg];
        for (const auto option : secret_options)
        {
            if (argument == option)
            {
                /// clickhouse-client also accepts `--option = value`.
                const int value = (arg + 2 < argc && argv[arg + 1] == "="sv) ? arg + 2 : arg + 1;
                if (value < argc)
                {
#if defined(OS_WINDOWS)
                    clearFromWindowsCommandLine(argv[value]);
#endif
                    memset(argv[value], 0, strlen(argv[value]));
                }
                break;
            }
            if (argument.size() > option.size() && argument.starts_with(option)
                && (argument[option.size()] == '=' || argument[option.size()] == ':'))
            {
#if defined(OS_WINDOWS)
                clearFromWindowsCommandLine(argument.substr(option.size() + 1));
#endif
                memset(argv[arg] + option.size() + 1, 0, argument.size() - option.size() - 1);
                break;
            }
        }
    }
}
