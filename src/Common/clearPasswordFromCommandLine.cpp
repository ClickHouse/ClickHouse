#include <cstring>
#include <string_view>
#include <Common/clearPasswordFromCommandLine.h>

#if defined(OS_WINDOWS)
#include <algorithm>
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

/// Splits `text` the way `CommandLineToArgvW` does, and calls `on_argument(begin, end, decoded)` for every
/// argument after the program name, with the range it occupies in `text`. The raw spelling of an argument can
/// differ from its value: quotes, and backslashes before a quote, are consumed by the parsing.
template <typename Char, typename F>
void forEachRawArgument(Char * text, F && on_argument)
{
    if (!text)
        return;

    Char * pos = text;

    /// The program name is taken verbatim up to the closing quote or the first whitespace, without escapes.
    if (*pos == Char('"'))
    {
        ++pos;
        while (*pos && *pos != Char('"'))
            ++pos;
        if (*pos)
            ++pos;
    }
    else
    {
        while (*pos && *pos != Char(' ') && *pos != Char('\t'))
            ++pos;
    }

    std::basic_string<Char> decoded;
    while (true)
    {
        while (*pos == Char(' ') || *pos == Char('\t'))
            ++pos;
        if (!*pos)
            break;

        Char * begin = pos;
        decoded.clear();

        /// Quotes are counted as `CommandLineToArgvW` does: every quote of a run increments the counter,
        /// and the third one is a literal quote and resets it; a run that leaves it at two resets it too.
        /// So `"a""b"` is `a"b`, and `""""a b` is the single argument `"a b`. The argument is quoted while
        /// the counter is one.
        int quotes = 0;
        auto consume_quotes = [&]
        {
            while (*pos == Char('"'))
            {
                ++quotes;
                if (quotes == 3)
                {
                    decoded += Char('"');
                    quotes = 0;
                }
                ++pos;
            }
            if (quotes == 2)
                quotes = 0;
        };

        while (*pos && (quotes || (*pos != Char(' ') && *pos != Char('\t'))))
        {
            if (*pos == Char('\\'))
            {
                /// 2n backslashes before a quote are n backslashes and the quote is special;
                /// 2n+1 are n backslashes and a literal quote; elsewhere backslashes are literal.
                size_t backslashes = 0;
                while (*pos == Char('\\'))
                {
                    ++backslashes;
                    ++pos;
                }
                if (*pos == Char('"'))
                {
                    decoded.append(backslashes / 2, Char('\\'));
                    if (backslashes % 2)
                    {
                        decoded += Char('"');
                        ++pos;
                        /// The quotes that follow an escaped one are counted as usual.
                        consume_quotes();
                    }
                }
                else
                {
                    decoded.append(backslashes, Char('\\'));
                }
            }
            else if (*pos == Char('"'))
            {
                consume_quotes();
            }
            else
            {
                decoded += *pos;
                ++pos;
            }
        }
        on_argument(begin, pos, decoded);
    }
    SecureZeroMemory(decoded.data(), decoded.size() * sizeof(Char));
}

/// Blanks `value` in a command line the process was started with. It is found by the value of each argument
/// rather than by its spelling, which can be escaped: as a whole argument, or as the value of `--option=value`
/// (or `--option:value`), in which case everything in the argument after the separator is blanked.
template <typename Char>
void overwriteInCommandLine(Char * text, const std::basic_string<Char> & value)
{
    if (value.empty())
        return;

    forEachRawArgument(text, [&](Char * begin, Char * end, const std::basic_string<Char> & decoded)
    {
        if (decoded == value)
        {
            std::fill(begin, end, Char('*'));
            return;
        }

        if (decoded.size() > value.size() + 3 && decoded[0] == Char('-') && decoded[1] == Char('-')
            && decoded.ends_with(value))
        {
            const Char separator = decoded[decoded.size() - value.size() - 1];
            if (separator != Char('=') && separator != Char(':'))
                return;
            /// The option name has no characters that need escaping, so the first separator in the
            /// spelling is the one that ends it.
            for (Char * pos = begin; pos != end; ++pos)
            {
                if (*pos == Char('=') || *pos == Char(':'))
                {
                    std::fill(pos + 1, end, Char('*'));
                    return;
                }
            }
        }
    });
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
    overwriteInCommandLine(GetCommandLineW(), wide);

    const int narrow_size = WideCharToMultiByte(CP_ACP, 0, wide.data(), wide_size, nullptr, 0, nullptr, nullptr);
    if (narrow_size > 0)
    {
        std::string narrow(narrow_size, '\0');
        WideCharToMultiByte(CP_ACP, 0, wide.data(), wide_size, narrow.data(), narrow_size, nullptr, nullptr);
        overwriteInCommandLine(GetCommandLineA(), narrow);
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
