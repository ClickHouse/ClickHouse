#include <IO/PlatformFileIO.h>
#include <Client/AI/AIAgentDisplay.h>
#include <Client/ClientBaseHelpers.h>
#include <Client/ClientSlashCommands.h>
#include <Client/HistoryPicker.h>
#include <Client/ReplxxLineReader.h>
#include <Parsers/Lexer.h>
#include <base/errnoToString.h>
#include <base/pathToString.h>

#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/copyData.h>

#include <algorithm>
#include <cstdlib>
#include <stdexcept>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <chrono>
#include <cerrno>
#include <cstring>
#include <functional>
#include <limits>
#include <csignal>
#include <sys/types.h>
#if !defined(OS_WINDOWS)
#include <unistd.h>
#include <sys/file.h>
#include <sys/wait.h>
#include <termios.h>
#endif
#if defined(OS_DARWIN)
#    include <dlfcn.h>
#endif
#include <fcntl.h>
#include <fstream>
#include <filesystem>
#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/UTF8Helpers.h>
#include "config.h" // USE_CLIENT_AI

#if defined(OS_WINDOWS)
#include <Poco/UnWindows.h>
#include <io.h>
#endif

namespace
{

/// How many as-you-type hint rows to show at once (mirrors the Web UI completion window).
constexpr size_t HINTS_MAX_ROWS = 5;

/// The command of the AI-chat mode that chooses the AI provider (see `Options::suggest_ai_login`).
constexpr std::string_view AI_LOGIN_COMMAND = "login";

/// Extract identifier-like words from a query so they can be prioritized in completions/hints
/// (column names, aliases, etc. typed elsewhere in the same query). Uses the SQL lexer so that
/// string literals, numbers, and comments are not mistaken for identifiers.
std::vector<std::string> extractIdentifiers(const char * text)
{
    std::vector<std::string> result;
    if (text == nullptr || *text == '\0')
        return result;

    const char * end = text + strlen(text);
    DB::Lexer lexer(text, end);
    std::unordered_set<std::string> seen;

    for (DB::Token token = lexer.nextToken(); !token.isEnd(); token = lexer.nextToken())
    {
        if (token.isError())
            break;

        std::string word;
        if (token.type == DB::TokenType::BareWord)
            word.assign(token.begin, token.end);
        else if (token.type == DB::TokenType::QuotedIdentifier && token.size() >= 2)
            word.assign(token.begin + 1, token.end - 1); /// strip the surrounding quotes/backticks

        /// The suggestion dictionary only contains words of 2+ characters.
        if (word.size() >= 2 && seen.insert(word).second)
            result.push_back(std::move(word));
    }

    return result;
}

/// Whether `LINE_PREVIOUS` / `LINE_NEXT` moves the cursor to another line of the multiline text being
/// edited rather than recalling a history entry: the same condition as in `line_previous` and
/// `line_next` of replxx - a newline before the cursor for Up, at or after it for Down. The cursor
/// position of replxx is in code points; a newline is a single byte, which is never a part of a
/// multi-byte UTF-8 sequence, so only the leading bytes need counting.
bool lineMoveStaysInText(const replxx::Replxx::State & state, replxx::Replxx::ACTION action)
{
    if (action != replxx::Replxx::ACTION::LINE_PREVIOUS && action != replxx::Replxx::ACTION::LINE_NEXT)
        return false;

    const std::string_view text = state.text() ? state.text() : "";
    const int cursor = state.cursor_position();
    int code_point = 0;
    for (const char c : text)
    {
        if ((static_cast<unsigned char>(c) & 0xC0) == 0x80)
            continue;
        if (c == '\n' && (action == replxx::Replxx::ACTION::LINE_PREVIOUS ? code_point < cursor : code_point >= cursor))
            return true;
        ++code_point;
    }
    return false;
}

/// The cursor position for a text that gained (`delta > 0`) or lost (`delta < 0`) a prefix of
/// `|delta|` code points, so that it stays at the same place of the text after the prefix.
int shiftedCursor(int cursor, int delta)
{
    return std::max(cursor + delta, 0);
}

/// Trim ending whitespace inplace
void rightTrim(String & s)
{
    s.erase(std::find_if(s.rbegin(), s.rend(), [](unsigned char ch) { return !std::isspace(ch); }).base(), s.end());
}

std::string getEditor()
{
    const char * editor = std::getenv("EDITOR"); // NOLINT(concurrency-mt-unsafe)

    if (!editor || !*editor)
        editor = "vim";

    return editor;
}

/// See comments in ShellCommand::executeImpl()
int executeCommand(char * const argv[])
{
#if defined(OS_WINDOWS)
    /// Spawning a child is `vfork` plus `execvp` plus `waitpid` here, none of which Windows has -
    /// it has `CreateProcess`, which is a different shape. This is only reached by the feature
    /// that hands the buffer to another program: `EDITOR`.
    throw std::runtime_error(fmt::format("Running '{}' is not implemented on Windows", argv[0]));
#else
#if defined(OS_DARWIN)
    /// x86_64 macOS binds library symbols lazily (there is no `-z now` there), and binding `vfork` in the call itself
    /// can deadlock in a multithreaded program. So resolve it before the call. Elsewhere everything is bound at startup.
    static void * real_vfork = dlsym(RTLD_DEFAULT, "vfork");
    if (!real_vfork)
        throw std::runtime_error("Cannot find vfork symbol");
    pid_t pid = reinterpret_cast<pid_t (*)()>(real_vfork)();
#else
    pid_t pid = vfork(); // NOLINT(bugprone-unsafe-functions,cert-msc24-c,cert-msc33-c,clang-analyzer-security.insecureAPI.vfork)
#endif

    if (-1 == pid)
        throw std::runtime_error(fmt::format("Cannot vfork {}: {}", argv[0], errnoToString()));

    /// The child only calls async-signal-safe functions before `exec`.
    // NOLINTBEGIN(clang-analyzer-unix.Vfork)
    /// Child
    if (0 == pid)
    {
        sigset_t mask;
        sigemptyset(&mask);
        sigprocmask(0, nullptr, &mask); // NOLINT(concurrency-mt-unsafe) // ok in newly created process
        sigprocmask(SIG_UNBLOCK, &mask, nullptr); // NOLINT(concurrency-mt-unsafe) // ok in newly created process

        execvp(argv[0], argv);
        _exit(-1);
    }
    // NOLINTEND(clang-analyzer-unix.Vfork)

    int status = 0;
    do
    {
        int exited_pid = waitpid(pid, &status, 0);
        if (exited_pid != -1)
            break;

        if (errno == EINTR)
            continue;

        throw std::runtime_error(fmt::format("Cannot waitpid {}: {}", pid, errnoToString()));
    } while (true);

    if (WIFEXITED(status))
        return WEXITSTATUS(status);
    if (WIFSIGNALED(status))
        throw std::runtime_error(fmt::format("Child process was terminated by signal {}", WTERMSIG(status)));
    if (WIFSTOPPED(status))
        throw std::runtime_error(fmt::format("Child process was stopped by signal {}", WSTOPSIG(status)));

    throw std::runtime_error("Child process was not exited normally by unknown reason");
#endif
}

void writeRetry(int fd, const std::string & data)
{
    size_t bytes_written = 0;
    const char * begin = data.c_str();
    size_t offset = data.size();

    while (bytes_written != offset)
    {
        Int64 res = DB::platformWrite(fd, begin + bytes_written, offset - bytes_written);
        if ((-1 == res || 0 == res) && errno != EINTR)
            throw std::runtime_error(fmt::format("Cannot write to {}: {}", fd, errnoToString()));
        bytes_written += res;
    }
}
std::string readFile(const std::string & path)
{
    std::string out;
    DB::WriteBufferFromString out_buffer(out);
    DB::ReadBufferFromFile in_buffer(path);
    DB::copyData(in_buffer, out_buffer);
    return out;
}

/// Simple wrapper for temporary files.
class TemporaryFile
{
private:
    std::string path;
    int fd = -1;

public:
    explicit TemporaryFile(const char * pattern)
        : path(pattern)
    {
#if defined(OS_WINDOWS)
        /// The Windows CRT has neither `mkstemp` nor `mkstemps`; `_mktemp_s` only produces a name.
        /// Only the features that hand the buffer to another program need a temporary file, and
        /// those cannot start one on Windows anyway - see `executeCommand`.
        throw std::runtime_error("Creating a temporary file for an external editor is not implemented on Windows");
#else
        size_t dot_pos = path.rfind('.');
        if (dot_pos != std::string::npos)
            fd = ::mkstemps(path.data(), static_cast<int>(path.size() - dot_pos));
        else
            fd = ::mkstemp(path.data());
#endif

#if !defined(OS_WINDOWS)
        if (-1 == fd)
            throw std::runtime_error(fmt::format("Cannot create temporary file {}: {}", path, errnoToString()));
#endif
    }
    ~TemporaryFile()
    {
        try
        {
            close();
            unlink();
        }
        catch (const std::runtime_error & e)
        {
            /// musl defines `stderr` as a recursive macro `(stderr)`,
            /// which triggers `-Wdisabled-macro-expansion` when used as a function argument.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
            fmt::print(stderr, "{}", e.what());
#pragma clang diagnostic pop
        }
    }

    void close()
    {
        if (fd == -1)
            return;

        if (0 != ::close(fd))
            throw std::runtime_error(fmt::format("Cannot close temporary file {}: {}", path, errnoToString()));
        fd = -1;
    }

    void write(const std::string & data)
    {
        if (fd == -1)
            throw std::runtime_error(fmt::format("Cannot write to uninitialized file {}", path));

        writeRetry(fd, data);
    }

    void unlink()
    {
        if (0 != ::unlink(path.c_str()))
            throw std::runtime_error(fmt::format("Cannot remove temporary file {}: {}", path, errnoToString()));
    }

    std::string & getPath() { return path; }
};

/// Copied from replxx::src/util.cxx::now_ms_str() under the terms of 3-clause BSD license of Replxx.
/// Copyright (c) 2017-2018, Marcin Konarski (amok at codestation.org)
/// Copyright (c) 2010, Salvatore Sanfilippo (antirez at gmail dot com)
/// Copyright (c) 2010, Pieter Noordhuis (pcnoordhuis at gmail dot com)
std::string replxx_now_ms_str()
{
    std::chrono::milliseconds ms(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()));
    time_t t = ms.count() / 1000;
    tm broken{};
    if (!localtime_r(&t, &broken))
        return {};

    static int const BUFF_SIZE(32);
    char str[BUFF_SIZE];
    if (strftime(str, BUFF_SIZE, "%Y-%m-%d %H:%M:%S.", &broken) <= 0)
        return {};

    if (snprintf(str + sizeof("YYYY-mm-dd HH:MM:SS"), 5, "%03d", static_cast<int>(ms.count() % 1000)) <= 0)
        return {};

    return str;
}

/// Convert from readline to replxx format.
///
/// replxx requires each history line to prepended with time line:
///
///     ### YYYY-MM-DD HH:MM:SS.SSS
///     select 1
///
/// And w/o those service lines it will load all lines from history file as
/// one history line for suggestion. And if there are lots of lines in file it
/// will take lots of time (getline() + tons of reallocations).
///
/// NOTE: this code uses std::ifstream/std::ofstream like original replxx code.
///
/// The streams are opened by `std::filesystem::path` rather than by the string: the path is
/// UTF-8, and on Windows a narrow string given to a stream constructor is interpreted through
/// the active code page, so a profile directory outside it would silently lose its history.
void convertHistoryFile(const std::string & path, replxx::Replxx & rx)
{
    std::ifstream in(pathFromString(path));
    if (!in)
    {
        rx.print("Cannot open %s reading (for conversion): %s\n",
            path.c_str(), errnoToString().c_str());
        return;
    }

    std::string line;
    if (getline(in, line).bad())
    {
        rx.print("Cannot read from %s (for conversion): %s\n",
            path.c_str(), errnoToString().c_str());
        return;
    }

    /// This is the marker of the date, no need to convert.
    static char const REPLXX_TIMESTAMP_PATTERN[] = "### dddd-dd-dd dd:dd:dd.ddd";
    if (line.empty() || (line.starts_with("### ") && line.size() == strlen(REPLXX_TIMESTAMP_PATTERN)))
    {
        return;
    }

    std::vector<std::string> lines;
    in.seekg(0);
    while (getline(in, line).good())
    {
        lines.push_back(line);
    }
    in.close();

    size_t lines_size = lines.size();
    std::sort(lines.begin(), lines.end());
    lines.erase(std::unique(lines.begin(), lines.end()), lines.end());
    rx.print("The history file (%s) is in old format. %zu lines, %zu unique lines.\n",
        path.c_str(), lines_size, lines.size());

    std::ofstream out(pathFromString(path));
    if (!out)
    {
        rx.print("Cannot open %s for writing (for conversion): %s\n",
            path.c_str(), errnoToString().c_str());
        return;
    }

    const std::string & timestamp = replxx_now_ms_str();
    for (const auto & out_line : lines)
    {
        out << "### " << timestamp << "\n" << out_line << std::endl;
    }
    out.close();
}

/// The escape sequences (without the ESC) that replxx decodes to keys when it reads them from the terminal (see its
/// `escape.cxx`), except the bracketed paste markers.
const std::unordered_map<std::string, char32_t> & escapeSequenceKeys()
{
    using Key = replxx::Replxx::KEY;
    /// `modifiers`: the modifier parameters that replxx accepts in `[n;m~`.
    struct Code
    {
        std::string_view code;
        char32_t key;
        std::string_view modifiers = {};
    };
    static const auto keys = []
    {
        std::unordered_map<std::string, char32_t> res{{"[Z", Key::BASE_SHIFT | Key::TAB}};
        const Code modifiers[] = {{"2", Key::BASE_SHIFT}, {"3", Key::BASE_META}, {"5", Key::BASE_CONTROL}};
        const Code letters[] = {
            {"A", Key::UP}, {"B", Key::DOWN}, {"C", Key::RIGHT}, {"D", Key::LEFT}, {"H", Key::HOME},
            {"F", Key::END}, {"P", Key::F1}, {"Q", Key::F2}, {"R", Key::F3}, {"S", Key::F4}};
        for (const auto & letter : letters)
        {
            res[fmt::format("O{}", letter.code)] = letter.key;
            if (letter.code < "P")
                res[fmt::format("[{}", letter.code)] = letter.key;
            for (const auto & modifier : modifiers)
                res[fmt::format("[1;{}{}", modifier.code, letter.code)] = modifier.key | letter.key;
        }
        for (size_t i = 0; i < 4; ++i)
            res[fmt::format("O{}", static_cast<char>('a' + i))] = Key::BASE_CONTROL | letters[i].key;
        const Code numbers[] = {
            {"1", Key::HOME}, {"2", Key::INSERT}, {"3", Key::DELETE}, {"4", Key::END},
            {"5", Key::PAGE_UP, "5"}, {"6", Key::PAGE_DOWN, "5"}, {"7", Key::HOME}, {"8", Key::END},
            {"15", Key::F5, "25"}, {"17", Key::F6, "25"}, {"18", Key::F7, "25"}, {"19", Key::F8, "25"},
            {"20", Key::F9, "25"}, {"21", Key::F10, "25"}, {"23", Key::F11, "25"}, {"24", Key::F12, "25"}};
        for (const auto & number : numbers)
        {
            res[fmt::format("[{}~", number.code)] = number.key;
            for (const auto & modifier : modifiers)
                if (number.modifiers.contains(modifier.code))
                    res[fmt::format("[{};{}~", number.code, modifier.code)] = modifier.key | number.key;
        }
        return res;
    }();
    return keys;
}

/// Decodes the key at `pos` of the input typed into the terminal, like replxx decodes the keys that it reads (see its
/// `Terminal::read_char`), and moves `pos` past it. Returns 0 for input that replxx does not decode to a key.
char32_t decodeKey(std::string_view input, size_t & pos, bool vim)
{
    using Key = replxx::Replxx::KEY;
    char32_t meta = 0;
    if (input[pos] == '\x1B')
    {
        ++pos;
        /// In the vim mode replxx tells the ESC key from the start of a sequence by the delay after it, which the
        /// typed input does not keep. Take it for the key, unless a sequence follows.
        if (vim && (pos == input.size() || (input[pos] != '[' && input[pos] != 'O')))
            return Key::ESCAPE;
        /// An ESC before a key, or before an escape sequence, is the meta modifier.
        for (; pos < input.size() && input[pos] == '\x1B'; ++pos)
            meta = Key::BASE_META;
        if (pos == input.size())
            return 0;
        if (input[pos] == '[' || input[pos] == 'O')
        {
            /// A CSI sequence ends with its first byte that is not a parameter or an intermediate byte.
            size_t end = pos + 1;
            if (input[pos] == '[')
                while (end < input.size() && input[end] >= 0x20 && input[end] <= 0x3F)
                    ++end;
            const auto & keys = escapeSequenceKeys();
            const auto it = end < input.size() ? keys.find(std::string(input.substr(pos, end + 1 - pos))) : keys.end();
            pos = std::min(end + 1, input.size());
            if (it == keys.end())
                return 0;
            /// replxx does not add the meta modifier to Shift+Tab.
            return it->second == (Key::BASE_SHIFT | Key::TAB) ? it->second : meta | it->second;
        }
        meta = Key::BASE_META;
    }
    if (input[pos] == '\x7F')
    {
        ++pos;
        return meta | Key::BACKSPACE;
    }
    const size_t length = std::min(DB::UTF8::seqLength(static_cast<UInt8>(input[pos])), input.size() - pos);
    const auto code_point = DB::UTF8::convertUTF8ToCodePoint(input.data() + pos, length);
    pos += length;
    if (!code_point)
        return 0;
    /// replxx maps the control characters to Ctrl and a letter (or a digit).
    if (!meta && (*code_point < 0x20 || (*code_point >= 0x7F && *code_point <= 0x9F)))
        return Key::control(*code_point < 27 ? *code_point + 0x40 : *code_point + 0x18);
    return meta | *code_point;
}

/// The length of the trailing bytes of `input` that form an incomplete UTF-8 character whose
/// continuation bytes have not arrived - it must not be decoded until they do, or it would be
/// decoded into nothing and lost.
size_t incompleteTailLength(std::string_view input)
{
    if (input.empty())
        return 0;
    const UInt8 last = static_cast<UInt8>(input.back());
    if (last < 0x80)
        return 0; /// ASCII is a complete character.
    /// A UTF-8 character: hold it while its continuation bytes have not all arrived.
    size_t i = input.size();
    size_t continuations = 0;
    while (i > 0 && continuations < 3 && (static_cast<UInt8>(input[i - 1]) & 0xC0) == 0x80)
    {
        --i;
        ++continuations;
    }
    if (i == 0)
        return 0; /// Orphan continuation bytes: invalid input, not an incomplete sequence.
    const UInt8 lead = static_cast<UInt8>(input[i - 1]);
    const size_t length = lead >= 0xF0 ? 4 : (lead >= 0xE0 ? 3 : (lead >= 0xC2 ? 2 : 0));
    return length && continuations + 1 < length ? continuations + 1 : 0;
}

/// True when `input` starts with an escape sequence whose final byte has not arrived yet: an ESC
/// (possibly repeated as the meta modifier) followed by `[` and only CSI parameter bytes so far, or
/// by `O` with no final byte, or by nothing yet if `lone_escape_is_incomplete`. Such a sequence must
/// be held back like an incomplete UTF-8 character: if it were decoded now, the bytes arriving after
/// the query-to-prompt handoff would be inserted by the line reader as ordinary text into the
/// statement (see `addTypedInput`).
bool isIncompleteEscapeSequence(std::string_view input, bool lone_escape_is_incomplete)
{
    if (input.empty() || input[0] != '\x1B')
        return false;
    size_t pos = 1;
    while (pos < input.size() && input[pos] == '\x1B')
        ++pos;
    if (pos == input.size())
        return lone_escape_is_incomplete;
    if (input[pos] == '[')
    {
        ++pos;
        while (pos < input.size() && input[pos] >= 0x20 && input[pos] <= 0x3F)
            ++pos;
        return pos == input.size();
    }
    return input[pos] == 'O' && pos + 1 == input.size();
}

}

namespace DB
{

bool ReplxxLineReader::canRenderTo([[maybe_unused]] int out_fd)
{
#if defined(OS_WINDOWS)
    const auto handle = reinterpret_cast<HANDLE>(_get_osfhandle(out_fd));
    DWORD mode = 0;
    return handle != INVALID_HANDLE_VALUE && GetConsoleMode(handle, &mode);
#else
    return true;
#endif
}

ReplxxLineReader::ReplxxLineReader(ReplxxLineReader::Options && options)
    : LineReader
    (
        options.history_file_path,
        options.multiline,
        std::move(options.extenders),
        std::move(options.delimiters),
        options.input_stream,
        options.output_stream,
        options.in_fd
    )
    , rx(options.input_stream, options.output_stream, options.in_fd, options.out_fd, options.err_fd)
    , highlighter(std::move(options.highlighter))
    , suggest(options.suggest)
    , word_break_characters(options.word_break_characters.data())
    , enable_slash_commands(options.enable_slash_commands)
    , enable_ai_chat(options.enable_ai_chat)
    , enable_suggestion_hints(options.enable_suggestion_hints)
    , editor(getEditor())
    , ai_login_hint_pending(options.suggest_ai_login && options.enable_ai_chat && options.enable_hints && highlighter)
{
    using Replxx = replxx::Replxx;

    rx.set_max_history_size(static_cast<int>(options.history_max_entries));

    if (!history_file_path.empty())
    {
        /// Through `platformOpenFile`, so that on Windows the UTF-8 name is not decoded in the ANSI code page.
        history_file_fd = DB::platformOpenFile(history_file_path, O_RDWR | O_CREAT, 0666);
        if (history_file_fd < 0)
        {
            rx.print("Open of history file failed: %s\n", errnoToString().c_str());
        }
        else
        {
            convertHistoryFile(history_file_path, rx);

            if (DB::platformLockFileShared(history_file_fd, /*blocking*/ true))
            {
                rx.print("Shared lock of history file failed: %s\n", errnoToString().c_str());
            }
            else
            {
#if defined(OS_WINDOWS)
                /// replxx's `history_load(std::string)` opens the file by the narrow path, which
                /// the CRT interprets through the active code page; the path is UTF-8. Open the
                /// stream by `std::filesystem::path` - wide on Windows - and hand replxx the
                /// stream instead.
                std::ifstream history_in(pathFromString(history_file_path));
                if (history_in)
                    rx.history_load(history_in);
                else
                    rx.print("Loading history failed: %s\n", errnoToString().c_str());
#else
                if (!rx.history_load(history_file_path))
                {
                    rx.print("Loading history failed: %s\n", errnoToString().c_str());
                }
#endif

                if (DB::platformUnlockFile(history_file_fd))
                {
                    rx.print("Unlock of history file failed: %s\n", errnoToString().c_str());
                }
            }
        }
    }

    /// Signals are process-wide: an embedded client must not take over `SIGWINCH` of the server.
    /// Its terminal size is updated by the server, and replxx queries it on every refresh.
    if (!options.embedded_mode)
        rx.install_window_change_handler();

    /// `context` is the input up to the cursor, and `context_size` how much of its end the
    /// completion replaces - by default the last word, which the callback may extend (see the
    /// `/`-commands below).
    auto callback = [this] (const String & context, int & context_size)
    {
        /// The `/`-commands of the client are completed at the beginning of the input, in both the
        /// SQL and the AI-chat mode (they run as commands in both). This is the only completion that
        /// works in the AI-chat mode, and the only way to complete them when the as-you-type hints
        /// are disabled. The whole typed prefix is replaced, including the leading `/` - replxx
        /// counts it as a word break character and would otherwise complete only the part after it.
        if (enable_slash_commands)
        {
            if (auto slash_commands = matchClientSlashCommandPrefix(context); !slash_commands.commands.empty())
            {
                /// replxx passes the prefix through the cursor only. Do not fall back to the
                /// regular completion source for a command being edited in the middle: it has no
                /// visibility of the suffix, and completing it would insert another command name
                /// before that suffix. In particular, this must not ask `Suggest` for completions
                /// when suggestions are disabled.
                if (!isCursorAtEndOfInput())
                    return replxx::Replxx::completions_t{};

                context_size = static_cast<int>(slash_commands.prefix_length);
                return replxx::Replxx::completions_t(slash_commands.commands.begin(), slash_commands.commands.end());
            }
        }

        /// No SQL completions while composing an AI-chat question (the `?` mode or an inline `?`).
        if (ai_mode || isAIChatLine(rx.get_state().text()))
            return replxx::Replxx::completions_t{};

        /// When this completion corresponds to the hints currently displayed, reuse the exact
        /// snapshot taken when they were shown. replxx accepts a hint by indexing this completion
        /// list with the hint selection, and the background `Suggest::load` thread can insert a
        /// word that sorts before the displayed one between display and acceptance; reusing the
        /// snapshot guarantees the accepted word is the one that was shown. Any other completion
        /// (plain Tab where no hints are shown — empty word, mid-line) is recomputed.
        if (!hint_completions.empty()
            && context == hint_completions_context
            && context_size == hint_completions_context_size)
            return hint_completions;

        /// Prioritize identifiers already present in the whole query line (not just up to the
        /// cursor), so the same words rank first for both Tab completion and the inline hints.
        auto priority = extractIdentifiers(rx.get_state().text());
        return suggest.getCompletions(context, context_size, word_break_characters, priority);
    };

    rx.set_completion_callback(callback);

    rx.set_complete_on_empty(false);
    rx.set_word_break_characters(word_break_characters);
    rx.set_ignore_case(true);
    rx.set_indent_multiline(false);

    if (highlighter)
    {
        rx.set_highlighter_callback([this](const String & query, std::vector<Replxx::Color> & colors, int cursor_position)
        {
            /// In AI-chat mode the input is a natural-language question, not SQL - leave it
            /// uncolored instead of running it through the SQL highlighter.
            if (ai_mode)
                return;
            highlighter(query, colors, cursor_position, last_is_delimiter);
        });
    }

    /// As-you-type autocompletion: show the matching suggestions as inline "ghost" hints, with
    /// the same priority ordering as Tab completion. replxx renders a single hint inline after
    /// the cursor and a navigable list (Ctrl-Up/Ctrl-Down) for several; Tab accepts the selected
    /// one. Accepting a hint makes replxx index the *completion* list with the hint selection, so
    /// the completion callback must return the same words in the same order as the displayed hints
    /// — guaranteed here by computing the words once in the hint callback and reusing that exact
    /// snapshot in the completion callback (`hint_completions`). The `/`-commands need no snapshot:
    /// both callbacks derive them from the same static list, so the order is the same anyway.
    /// Hints need color, so they are only enabled together with highlighting (see ClientBase).
    if (options.enable_hints && highlighter)
    {
        auto hint_callback = [this] (const String & context, int & context_size, Replxx::Color &)
        {
            /// The callback runs only when the input text changes (replxx caches hints while it
            /// stays the same), so this is the right place to reset the navigation state and the
            /// completion snapshot.
            hint_selection = -1;
            hint_count = 0;
            hints_visible = false;
            hint_completions.clear();
            hint_completions_context.clear();
            hint_completions_context_size = 0;

            /// Decided before anything else: an input that is not the beginning of `login` ends
            /// the hint of the AI-chat mode, also when it is displayed without hints below.
            const bool show_ai_login_hint = updateAILoginHint();

            /// A line that was just displayed programmatically (recalled from history, found by a
            /// history search, pasted, brought back from the editor) must not pop hints by itself:
            /// with hints visible, the next Up/Down press would navigate the hints instead of the
            /// history. The display armed the one-shot and pinned the displayed text (the same
            /// display can regenerate the hints once more when replxx replays a throttled
            /// refresh); the first run for an edited text unpins and shows the hints again.
            if (suppress_hints_once || (!suppress_hints_for_text.empty() && suppress_hints_for_text == rx.get_state().text()))
            {
                suppress_hints_once = false;
                return replxx::Replxx::hints_t{};
            }
            suppress_hints_for_text.clear();

            /// Remember how many hints are shown and whether any of them adds something to what is
            /// already typed, so that the navigation and acceptance keys know that there is a
            /// "popup". A fully-typed word matches itself with an empty suffix; that must not count,
            /// otherwise Enter would accept the no-op instead of running the query.
            auto show = [this](replxx::Replxx::hints_t hints_to_show, int shown_context_size)
            {
                hint_count = static_cast<int>(hints_to_show.size());
                for (const auto & hint : hints_to_show)
                {
                    if (hint.size() > static_cast<size_t>(shown_context_size))
                    {
                        hints_visible = true;
                        break;
                    }
                }
                return hints_to_show;
            };

            /// The command that chooses the AI provider, on the line the AI-chat mode was first
            /// entered on. The hint replaces whatever of the command is typed already.
            if (show_ai_login_hint)
            {
                context_size = static_cast<int>(context.size());
                return show(replxx::Replxx::hints_t{String(AI_LOGIN_COMMAND)}, context_size);
            }

            /// The `/`-commands of the client are hinted at the beginning of the input, in both the
            /// SQL and the AI-chat mode (they run as commands in both), as soon as the `/` is typed.
            /// The hints replace the whole typed prefix including the `/`, so `context_size` is
            /// widened to it (see the completion callback).
            if (enable_slash_commands && isCursorAtEndOfInput())
            {
                if (auto slash_commands = matchClientSlashCommandPrefix(context); !slash_commands.commands.empty())
                {
                    context_size = static_cast<int>(slash_commands.prefix_length);
                    /// Deliberately not truncated to `HINTS_MAX_ROWS`: the list is static and small,
                    /// and a bare `/` promises to show all the commands.
                    return show(replxx::Replxx::hints_t(slash_commands.commands.begin(), slash_commands.commands.end()), context_size);
                }
            }

            /// No SQL hints while composing an AI-chat question (the `?` mode or an inline `?`):
            /// it is natural-language text, so identifier suggestions are only noise.
            if (ai_mode || isAIChatLine(rx.get_state().text()))
                return replxx::Replxx::hints_t{};

            if (!enable_suggestion_hints)
                return replxx::Replxx::hints_t{};

            /// Mirror `set_complete_on_empty(false)` *before* matching: an empty last word matches
            /// every suggestion, and this callback runs on every zero-delay repaint, so we must not
            /// fold and stable-sort the whole dictionary only to drop the result here.
            const auto last_word_pos = context.find_last_of(word_break_characters);
            const bool last_word_empty
                = (last_word_pos == std::string::npos) ? context.empty() : (last_word_pos + 1 == context.size());
            if (last_word_empty)
                return replxx::Replxx::hints_t{};

            const std::string text = rx.get_state().text();
            auto priority = extractIdentifiers(text.c_str());
            /// Compute the matches once and cache the full list, so accepting a hint reuses exactly
            /// these words (see the completion callback). `getCompletions` returns the matches in
            /// the same priority order as the hints, so the shown hints are simply its prefix.
            hint_completions = suggest.getCompletions(context, context_size, word_break_characters, priority);
            hint_completions_context = context;
            hint_completions_context_size = context_size;

            replxx::Replxx::hints_t hints;
            const size_t shown = std::min(hint_completions.size(), HINTS_MAX_ROWS);
            hints.reserve(shown);
            for (size_t i = 0; i < shown; ++i)
                hints.push_back(hint_completions[i].text());

            return show(std::move(hints), context_size);
        };
        rx.set_hint_callback(hint_callback);
        rx.set_hint_delay(0); /// Show hints immediately, without a delay.
        /// The suggestion hints are already truncated to `HINTS_MAX_ROWS` above; the row cap only
        /// needs to be wide enough for the untruncated `/`-command list.
        rx.set_max_hint_rows(static_cast<int>(std::max(HINTS_MAX_ROWS, clientSlashCommands().size())));

        /// replxx drops its internal hint selection on every action that regenerates the line — any
        /// cursor movement, edit, etc. (see `handle_hints` on `HINT_ACTION::REGENERATE`) — but it
        /// re-invokes the hint callback only when the input *text* changes. So a plain cursor
        /// movement (e.g. Left then Right back to the end) silently clears replxx's selection while
        /// leaving our mirror stale, making Right/Enter treat a no-longer-selected hint as chosen.
        /// The modify callback runs on every dispatched action, so reset the mirror here to track
        /// replxx; the hint-navigation keys re-set it *after* invoking, so a real navigation stays.
        rx.set_modify_callback([this] (std::string &, int &) { hint_selection = -1; });

        /// A pasted query is also a whole new line displayed at once, so it does not pop hints
        /// either (replxx's default binding for the paste marker just invokes the same action;
        /// the action reads the whole paste, so the buffer holds the pasted text afterwards).
        rx.bind_key(Replxx::KEY::PASTE_START, [this](char32_t code)
        {
            suppress_hints_once = true;
            auto result = rx.invoke(Replxx::ACTION::BRACKETED_PASTE, code);
            /// The paste action fills the buffer directly, without invalidating replxx's hint
            /// cache, which is keyed by the buffer text and lives across prompts. Pasting the
            /// exact text that carried a visible hint on an earlier prompt would therefore
            /// redisplay the cached hints without ever asking our hint callback, and the
            /// suppression below would have nothing to suppress. Re-setting the state is what
            /// invalidates that cache (see openEditor).
            rx.set_state(rx.get_state());
            suppressHintsForDisplayedLine();
            return result;
        });
    }

    /// By default C-p/C-n bound to COMPLETE_NEXT/COMPLETE_PREV,
    /// bind C-p/C-n to history-previous/history-next like readline.
    rx.bind_key(Replxx::KEY::control('N'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_NEXT, code); });
    rx.bind_key(Replxx::KEY::control('P'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_PREVIOUS, code); });
    /// The rest of replxx's default history recalls are routed through historyNavigate as well,
    /// so that a recalled AI question (stored with a `? ` prefix) switches into AI-chat mode and
    /// the displayed line does not pop the as-you-type hints. The uppercase M-P/M-N are re-bound
    /// to completion below, so only the lowercase pair keeps the common-prefix search.
    rx.bind_key(Replxx::KEY::meta(Replxx::KEY::UP), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_PREVIOUS, code); });
    rx.bind_key(Replxx::KEY::meta(Replxx::KEY::DOWN), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_NEXT, code); });
    rx.bind_key(Replxx::KEY::meta('p'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_COMMON_PREFIX_SEARCH, code); });
    rx.bind_key(Replxx::KEY::meta('n'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_COMMON_PREFIX_SEARCH, code); });
    rx.bind_key(Replxx::KEY::meta('<'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_FIRST, code); });
    rx.bind_key(Replxx::KEY::PAGE_UP, [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_FIRST, code); });
    rx.bind_key(Replxx::KEY::meta('>'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_LAST, code); });
    rx.bind_key(Replxx::KEY::PAGE_DOWN, [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_LAST, code); });
    rx.bind_key(Replxx::KEY::control('G'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_RESTORE_CURRENT, code); });
    rx.bind_key(Replxx::KEY::meta('g'), [this](char32_t code) { return historyNavigate(Replxx::ACTION::HISTORY_RESTORE, code); });

    /// Bind a shortcut that does not edit the text. With `--vim`, `replxx` dispatches only through
    /// the keymap of the current mode, so the shortcut is bound in the vim normal mode as well.
    auto bind_non_editing_key = [this, vim_mode = options.vim](char32_t key, Replxx::key_press_handler_t handler)
    {
        rx.bind_key(key, handler);
        if (!vim_mode)
            return;
        rx.bind_key(
            key,
            [this, handler](char32_t code)
            {
                resetVim();
                Replxx::ACTION_RESULT ret = handler(code);
                /// Stay in normal mode with the cursor on a character of the (possibly recalled) line.
                if (ret == Replxx::ACTION_RESULT::CONTINUE)
                {
                    rx.set_editing_mode(MODE_NORMAL);
                    withVimState([this](int & pos, std::u32string & text) { resetVim(&pos, &text); });
                }
                return ret;
            },
            MODE_NORMAL);
    };

    bind_non_editing_key(Replxx::KEY::control('R'), [this](char32_t code) { return historySearch(Replxx::ACTION::HISTORY_INCREMENTAL_SEARCH, code); });
    bind_non_editing_key(Replxx::KEY::control('S'), [this](char32_t code) { return historySearch(Replxx::ACTION::HISTORY_INCREMENTAL_SEARCH, code); });
    bind_non_editing_key(Replxx::KEY::meta('r'), [this](char32_t code) { return historySearch(Replxx::ACTION::HISTORY_SEEDED_INCREMENTAL_SEARCH, code); });

    /// We don't want the default, "suspend" behavior, it confuses people.
    /// In the embedded mode, it would stop the whole server process with `SIGSTOP`.
    if (options.ignore_shell_suspend || options.embedded_mode)
        rx.bind_key_internal(replxx::Replxx::KEY::control('Z'), "insert_character");

    auto commit_action = [this](char32_t code)
    {
        /// When the user has navigated to a hint, Enter accepts it (like Tab and Right) instead
        /// of running the query / inserting a newline. Only an explicitly selected hint is
        /// accepted (not a single ghost shown while typing), so Enter keeps running the query in
        /// the normal "type a command and press Enter" flow.
        if (hintPopupActive() && hint_selection >= 0)
            return rx.invoke(Replxx::ACTION::COMPLETE_LINE, code);
        /// AI chat is natural-language input, not SQL. In particular, it has no meaningful SQL
        /// delimiter, so multiline mode must not turn Enter into a literal newline. A paste in
        /// progress (see below) is still folded, so a pasted multi-line question is sent whole.
        if (ai_mode || isAIChatLine(rx.get_state().text()))
            return rx.invoke(hasInputData() ? Replxx::ACTION::NEW_LINE : Replxx::ACTION::COMMIT_LINE, code);
        /// If we allow multiline and there is already something in the input, start a newline.
        /// Also, when bytes are still queued in the TTY (paste in progress without bracketed
        /// paste support), fold the embedded newline into the same edit buffer instead of
        /// committing a partial query and switching to the continuation prompt. This way the
        /// whole paste lives in a single replxx edit buffer and arrow keys navigate across it.
        /// The paste case does not depend on the highlighter: the `NEW_LINE` action only inserts
        /// a newline into the edit buffer and does not use the lexer, so the paste stays under a
        /// single prompt even with `--highlight 0`. The explicit `--multiline` continuation still
        /// requires the highlighter, preserving the previous behavior.
        if (!last_is_delimiter && ((highlighter && multiline) || hasInputData()))
            return rx.invoke(Replxx::ACTION::NEW_LINE, code);
        last_is_delimiter = false;
        return rx.invoke(Replxx::ACTION::COMMIT_LINE, code);
    };
    /// bind C-j to ENTER action.
    rx.bind_key(Replxx::KEY::control('J'), commit_action);
    rx.bind_key(Replxx::KEY::ENTER, commit_action);
    /// A newline inside of the input that `addTypedInput` replays: it must stay in the edit buffer. `commit_action`
    /// tells a pasted newline from a typed one by the bytes that are still queued in the TTY, and replayed bytes
    /// have already been read from it.
    rx.bind_key(Replxx::KEY::meta('J'), [this](char32_t code) { return rx.invoke(Replxx::ACTION::NEW_LINE, code); });

    /// By default COMPLETE_NEXT/COMPLETE_PREV was bound to C-p/C-n, re-bind
    /// to M-P/M-N (that was used for HISTORY_COMMON_PREFIX_SEARCH before, but
    /// it also bound to M-p/M-n).
    rx.bind_key(Replxx::KEY::meta('N'), [this](char32_t code) { return rx.invoke(Replxx::ACTION::COMPLETE_NEXT, code); });
    rx.bind_key(Replxx::KEY::meta('P'), [this](char32_t code) { return rx.invoke(Replxx::ACTION::COMPLETE_PREVIOUS, code); });
    /// By default M-BACKSPACE is KILL_TO_WHITESPACE_ON_LEFT, while in readline it is backward-kill-word
    rx.bind_key(Replxx::KEY::meta(Replxx::KEY::BACKSPACE), [this](char32_t code) { return rx.invoke(Replxx::ACTION::KILL_TO_BEGINING_OF_WORD, code); });
    /// By default C-w is KILL_TO_BEGINING_OF_WORD, while in readline it is unix-word-rubout
    rx.bind_key(Replxx::KEY::control('W'), [this](char32_t code) { return rx.invoke(Replxx::ACTION::KILL_TO_WHITESPACE_ON_LEFT, code); });

    /// When the as-you-type hints are shown, let the arrow keys drive them like the Web UI
    /// completion popup: Down steps into / advances the hint list, Up moves back through it, and
    /// Tab/Right/Enter accept the chosen hint. Up only navigates the hints once one is selected;
    /// before that Up keeps recalling command history, so the hints never shadow it. Right and
    /// Enter act only on a chosen hint and never pop the old-style completion list (only Tab does
    /// that). Outside the popup these keys behave normally. Ctrl-Up/Ctrl-Down (replxx's defaults)
    /// are rebound to the same logic so the selection stays in sync. Note: Esc cannot be used to
    /// dismiss the hints, because the bundled replxx reads a lone Esc by blocking for the next
    /// byte (no escape-key timeout); the Up-to-history behavior above covers getting back to
    /// history instead.
    if (options.enable_hints && highlighter)
    {
        /// Down advances the selection (and steps into the list); these mirror replxx's internal
        /// wrap (past the last hint -> nothing selected -> first hint) so we know which hint, if
        /// any, is currently chosen.
        /// `rx.invoke` runs the modify callback, which resets `hint_selection`, so compute the new
        /// selection from the current one *before* invoking and re-apply it *after* — this keeps
        /// our mirror equal to replxx's internal selection (which the same action advances).
        auto hint_next = [this](char32_t code)
        {
            if (hintPopupActive())
            {
                const int next = (hint_selection + 1 >= hint_count) ? -1 : hint_selection + 1;
                auto result = rx.invoke(Replxx::ACTION::HINT_NEXT, code);
                hint_selection = next;
                return result;
            }
            return historyNavigate(Replxx::ACTION::LINE_NEXT, code);
        };
        /// Up navigates the hints only once a hint is selected; before that it keeps recalling
        /// command history, so the hints do not shadow it.
        auto hint_previous = [this](char32_t code)
        {
            if (hintPopupActive() && hint_selection >= 0)
            {
                const int next = hint_selection - 1; /// from the first hint this deselects; next Up recalls history
                auto result = rx.invoke(Replxx::ACTION::HINT_PREVIOUS, code);
                hint_selection = next;
                return result;
            }
            return historyNavigate(Replxx::ACTION::LINE_PREVIOUS, code);
        };
        rx.bind_key(Replxx::KEY::DOWN, hint_next);
        rx.bind_key(Replxx::KEY::UP, hint_previous);
        /// Ctrl-Up/Ctrl-Down explicitly drive the hints (Ctrl-Up also enters the list from the end).
        rx.bind_key(Replxx::KEY::control(Replxx::KEY::DOWN), hint_next);
        rx.bind_key(Replxx::KEY::control(Replxx::KEY::UP), [this](char32_t code)
        {
            if (hintPopupActive())
            {
                const int next = (hint_selection - 1 < -1) ? hint_count - 1 : hint_selection - 1;
                auto result = rx.invoke(Replxx::ACTION::HINT_PREVIOUS, code);
                hint_selection = next;
                return result;
            }
            return historyNavigate(Replxx::ACTION::LINE_PREVIOUS, code);
        });

        /// Right accepts the chosen hint (the single one shown, or the one selected by navigating);
        /// it never triggers the old-style completion list. Otherwise it just moves the cursor.
        rx.bind_key(Replxx::KEY::RIGHT, [this](char32_t code)
        {
            if (acceptAILoginHint())
                return Replxx::ACTION_RESULT::CONTINUE;
            if (hintChosen())
                return rx.invoke(Replxx::ACTION::COMPLETE_LINE, code);
            return rx.invoke(Replxx::ACTION::MOVE_CURSOR_RIGHT, code);
        });

        /// Tab accepts the `login` hint of the AI-chat mode as well. It is not left to the
        /// completion of replxx: on an empty line Tab does not complete (`set_complete_on_empty`),
        /// and the AI-chat mode has no completion source to ask.
        if (ai_login_hint_pending)
        {
            rx.bind_key(Replxx::KEY::TAB, [this](char32_t code)
            {
                if (acceptAILoginHint())
                    return Replxx::ACTION_RESULT::CONTINUE;
                return rx.invoke(Replxx::ACTION::COMPLETE_LINE, code);
            });
        }
    }
    else
    {
        /// Without the hint machinery, Up/Down keep their default history navigation, but still
        /// switch AI-chat mode to match the recalled entry.
        rx.bind_key(Replxx::KEY::UP, [this](char32_t code) { return historyNavigate(Replxx::ACTION::LINE_PREVIOUS, code); });
        rx.bind_key(Replxx::KEY::DOWN, [this](char32_t code) { return historyNavigate(Replxx::ACTION::LINE_NEXT, code); });
    }

    /// We don't want to allow opening EDITOR in the embedded mode.
    /// On Windows `openEditor` cannot start the editor (see `executeCommand`), so the shortcuts are not bound at all.
#if !defined(OS_WINDOWS)
    if (!options.embedded_mode)
    {
        rx.bind_key(Replxx::KEY::meta('E'), [this](char32_t) { openEditor(/*format_query=*/ false); return Replxx::ACTION_RESULT::CONTINUE; });
        rx.bind_key(Replxx::KEY::meta('F'), [this](char32_t) { openEditor(/*format_query=*/ true); return Replxx::ACTION_RESULT::CONTINUE; });
        keys_reading_terminal.insert({Replxx::KEY::meta('E'), Replxx::KEY::meta('F')});
    }
#endif

    /// readline insert-comment
    auto insert_comment_action = [this](char32_t code)
    {
        replxx::Replxx::State state(rx.get_state());
        const char * line = state.text();
        const char * line_end = line + strlen(line);

        std::string commented_line;
        if (std::find(line, line_end, '\n') != line_end)
        {
            /// If query has multiple lines, multiline comment is used over
            /// commenting each line separately for easier uncomment (though
            /// with invoking editor it is simpler to uncomment multiple lines)
            ///
            /// Note, that using multiline comment is OK even with nested
            /// comments, since nested comments are supported.
            commented_line = fmt::format("/* {} */", state.text());
        }
        else
        {
            // In a simplest case use simple comment.
            commented_line = fmt::format("-- {}", state.text());
        }
        rx.set_state(replxx::Replxx::State(commented_line.c_str(), static_cast<int>(commented_line.size())));

        return rx.invoke(Replxx::ACTION::COMMIT_LINE, code);
    };
    bind_non_editing_key(Replxx::KEY::meta('#'), insert_comment_action);

    /// A leading `?` on an empty line is a mode switch into AI chat rather than a character:
    /// the prompt becomes the magenta `:?` and the line stays empty. Any other `?` (mid-line,
    /// or already in AI mode) is inserted normally.
    ///
    /// Only a client built with the AI chat has the mode: the line of the mode reaches the caller
    /// without its `?`, and a client without the AI chat would run it as SQL - a question like
    /// `? DROP TABLE t` would drop the table. There the `?` stays a character, so the line fails
    /// to parse as SQL instead. The same holds for a caller that does not enable the AI chat (see
    /// `Options::enable_ai_chat`).
#if USE_CLIENT_AI
    rx.bind_key('?', [this](char32_t code)
    {
        if (enable_ai_chat && !ai_mode && !reading_continuation_line && rx.get_state().text()[0] == '\0')
        {
            ai_mode = true;
            if (ai_login_hint_pending)
            {
                ai_login_hint_pending = false;
                ai_login_hint_active = true;
                /// The line stays empty, and replxx asks for the hints of a line only when its
                /// text changes. Setting the state again makes it ask, so the repaint of the new
                /// prompt shows the hint.
                rx.set_state(rx.get_state());
            }
            rx.set_prompt(aiModePrompt());
            return Replxx::ACTION_RESULT::CONTINUE;
        }
        return rx.invoke(Replxx::ACTION::INSERT_CHARACTER, code);
    });
#endif

    /// Backspace on the empty `:?` line leaves AI chat mode and restores the SQL prompt; a
    /// backspace with text present deletes a character as usual.
    rx.bind_key(Replxx::KEY::BACKSPACE, [this](char32_t code)
    {
        if (ai_mode && !reading_continuation_line && rx.get_state().text()[0] == '\0')
        {
            ai_mode = false;
            if (ai_login_hint_active)
            {
                ai_login_hint_active = false;
                /// Ask for the hints of the empty line again (see the binding of `?`): the one
                /// of the AI-chat mode must not stay on the SQL prompt.
                rx.set_state(rx.get_state());
            }
            rx.set_prompt(sql_prompt);
            return Replxx::ACTION_RESULT::CONTINUE;
        }
        return rx.invoke(Replxx::ACTION::DELETE_CHARACTER_LEFT_OF_CURSOR, code);
    });

    char key_fuzzy = 'R';
    char key_regular = 'T';
    if (options.interactive_history_legacy_keymap)
        std::swap(key_fuzzy, key_regular);

#if !defined(OS_WINDOWS)
    /// The picker reads the terminal as a stream of bytes with escape sequences and expects it in raw mode.
    /// The Windows console is read as input records instead, so there Ctrl-R stays the incremental search of `replxx`.
    if (!options.embedded_mode)
    {
        auto interactive_history_search = [this, key_regular, in_fd = options.in_fd, out_fd = options.out_fd](char32_t code)
        {
            std::vector<std::string> words;
            {
                auto hs(rx.history_scan());
                while (hs.next())
                    words.push_back(hs.get().text());
            }

            std::string current_query(rx.get_state().text());
            const int cursor_position = rx.get_state().cursor_position();
            std::string new_query;
            /// Keep the input visible and open the picker below its end.
            rx.set_state(replxx::Replxx::State(current_query.c_str(), std::numeric_limits<int>::max()));
            suppress_hints_once = true;
            rx.invoke(Replxx::ACTION::CLEAR_SELF, code);
            rx.invoke(Replxx::ACTION::REPAINT, code);
            try
            {
                new_query = DB::pickFromHistory(in_fd, out_fd, current_query, words);
            }
            catch (const std::exception & e)
            {
                rx.print("\nHistory search failed: %s (consider using Ctrl-%c for a regular non-fuzzy reverse search)\n", e.what(), key_regular);
                /// Draw the prompt below the message.
                rx.invoke(Replxx::ACTION::REPAINT, code);
            }

            const bool selected_query = !new_query.empty();
            if (selected_query)
            {
                /// The picked query is a whole new line displayed at once - do not pop hints on it
                /// (see historyNavigate).
                suppress_hints_once = true;
                rx.set_state(replxx::Replxx::State(new_query.c_str(), static_cast<int>(new_query.size())));
                /// The picked entry may be an AI question stored with a `? ` prefix - switch the
                /// mode to match it (and strip the prefix), like the history navigation does.
                syncModeFromHistory();
            }
            else
            {
                /// Nothing picked: the cursor goes back to where it was.
                rx.set_state(replxx::Replxx::State(current_query.c_str(), cursor_position));
            }

            if (bracketed_paste_enabled)
                enableBracketedPaste();

            rx.invoke(Replxx::ACTION::CLEAR_SELF, code);
            auto result = rx.invoke(Replxx::ACTION::REPAINT, code);
            if (selected_query)
                suppressHintsForDisplayedLine();
            return result;
        };

        bind_non_editing_key(Replxx::KEY::control(key_fuzzy), interactive_history_search);
        keys_reading_terminal.insert(Replxx::KEY::control(key_fuzzy));
    }
#endif

    /// Rebind regular incremental search.
    ///
    /// NOTE: C-T by default this is a binding to swap adjustent chars
    /// (TRANSPOSE_CHARACTERS), but for SQL it sounds pretty useless.
    bind_non_editing_key(Replxx::KEY::control(key_regular), [this](char32_t)
    {
        /// Reverse search is detected by C-R.
        uint32_t reverse_search = Replxx::KEY::control('R');
        return historySearch(Replxx::ACTION::HISTORY_INCREMENTAL_SEARCH, reverse_search);
    });

    /// Change cursor style for overwrite mode to blinking (see console_codes(5))
    rx.bind_key(Replxx::KEY::INSERT, [this](char32_t)
    {
        overwrite_mode = !overwrite_mode;
        if (overwrite_mode)
            rx.print("%s", "\033[5 q");
        else
            rx.print("%s", "\033[0 q");
        return rx.invoke(Replxx::ACTION::TOGGLE_OVERWRITE_MODE, 0);
    });

    if (options.vim)
    {
        vim = true;
        rx.set_escdelay(10);
        /// We don't want to allow opening EDITOR in the embedded mode.
        setupVimKeybindings(/* allow_editor= */ !options.embedded_mode);
    }
}

bool ReplxxLineReader::isCursorAtEndOfInput()
{
    const replxx::Replxx::State state(rx.get_state());
    const char * text = state.text();
    /// replxx cursor positions are counted in code points; count them in the UTF-8 text.
    size_t code_points = 0;
    for (const char * p = text; *p != '\0'; ++p)
        if ((static_cast<unsigned char>(*p) & 0xC0) != 0x80)
            ++code_points;
    return state.cursor_position() >= static_cast<int>(code_points);
}

bool ReplxxLineReader::hintPopupActive()
{
    /// Treat Up/Down as hint navigation only where the hints are actually shown — at the end of
    /// the input. Hints are shown only at the end of the buffer (including the last line of a
    /// multi-line query), so elsewhere this returns false and Up/Down keep moving between lines
    /// and through history.
    return hints_visible && isCursorAtEndOfInput();
}

bool ReplxxLineReader::hintChosen()
{
    /// A hint is "chosen" when there is a single hint shown (the ghost) or the user has selected
    /// one by navigating. In both cases accepting it inserts text rather than popping the
    /// old-style completion list.
    return hintPopupActive() && (hint_selection >= 0 || hint_count == 1);
}

bool ReplxxLineReader::updateAILoginHint()
{
    if (!ai_login_hint_active)
        return false;

    /// A copy: the text of the state is a buffer of replxx that the next query of the state rewrites.
    const std::string text = rx.get_state().text();
    if (!ai_mode || reading_continuation_line || !AI_LOGIN_COMMAND.starts_with(text))
    {
        ai_login_hint_active = false;
        return false;
    }

    /// The whole command needs no hint, but deleting a character of it brings the hint back.
    return text.size() < AI_LOGIN_COMMAND.size() && isCursorAtEndOfInput();
}

bool ReplxxLineReader::acceptAILoginHint()
{
    if (!ai_login_hint_active || !hintPopupActive() || !updateAILoginHint())
        return false;

    rx.set_state(replxx::Replxx::State(AI_LOGIN_COMMAND.data(), static_cast<int>(AI_LOGIN_COMMAND.size())));
    return true;
}

ReplxxLineReader::~ReplxxLineReader()
{
    /// `Replxx::print` may fail with `std::runtime_error("write failed")` when e.g. the pty of the embedded
    /// SSH client is gone already. A destructor is implicitly `noexcept`, so letting anything escape from
    /// here would `std::terminate` the whole process.
    try
    {
        if (history_file_fd >= 0 && close(history_file_fd))
            rx.print("Close of history file failed: %s\n", errnoToString().c_str());

        /// Reset cursor blinking
        if (overwrite_mode)
            rx.print("%s", "\033[0 q");
    }
    catch (...)
    {
        /// The reporting path must not be able to escape either: the `const char *` overload of
        /// `tryLogCurrentException` builds a `String` for the logger name and calls `getLogger`
        /// before it reaches its own `try`, so under memory pressure it can throw as well.
        try
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        catch (...) // NOLINT(bugprone-empty-catch) Ok: reporting failed, nothing more to do
        {
        }
    }
}

std::string ReplxxLineReader::aiModePrompt() const
{
    /// Colors are enabled together with highlighting; without them, show a plain `:?`.
    const std::string question = highlighter ? "\033[1;35m:?\033[0m " : ":? ";

    /// Keep the display-name part of the SQL prompt in its normal color, and swap only its
    /// trailing `:) ` smiley for the magenta `:?`. `sql_prompt` is the SQL prompt captured in
    /// readOneLine (e.g. "myhost :) "); custom prompts without the smiley just get `:?` appended.
    static constexpr std::string_view smiley = ":) ";
    if (sql_prompt.ends_with(smiley))
        return sql_prompt.substr(0, sql_prompt.size() - smiley.size()) + question;
    return sql_prompt + question;
}

void ReplxxLineReader::restoreHistoryPrefix()
{
    /// Before a history move, put the current AI-mode line back into its stored `? `-prefixed
    /// form, so replxx saves the scratch of the current entry with the prefix and a later revisit
    /// still recognizes it as an AI entry (replxx saves the edit buffer as the entry's scratch on
    /// move). No-op in SQL mode or when the prefix is already present, and on a continuation line,
    /// where `syncModeFromHistory` does not take it off again.
    if (!ai_mode || reading_continuation_line)
        return;
    const replxx::Replxx::State state = rx.get_state();
    const std::string text = state.text();
    if (text.starts_with("? "))
        return;
    const std::string prefixed = "? " + text;
    rx.set_state(replxx::Replxx::State(prefixed.c_str(), shiftedCursor(state.cursor_position(), 2)));
}

void ReplxxLineReader::syncModeFromHistory()
{
    /// A client without the AI chat has no mode to recall the questions into, so it recalls them as
    /// they are stored, with the prefix: stripped of it, a question would be run as SQL (see the
    /// binding of `?`). The same holds for a caller that does not enable the AI chat.
#if USE_CLIENT_AI
    if (!enable_ai_chat)
        return;

    /// A continuation line belongs to an input whose mode its first line has decided (see
    /// `reading_continuation_line`), so a recalled entry is inserted as it is stored there.
    if (reading_continuation_line)
        return;

    const replxx::Replxx::State state = rx.get_state();
    const std::string text = state.text();
    /// AI questions are stored in history with a `? ` prefix (see addToHistory).
    const bool is_ai_entry = text.starts_with("? ");

    if (is_ai_entry)
    {
        if (!ai_mode)
        {
            ai_mode = true;
            rx.set_prompt(aiModePrompt());
        }
        /// Show the question itself (without the storage prefix) as the editable line.
        const std::string stripped = text.substr(2);
        rx.set_state(replxx::Replxx::State(stripped.c_str(), shiftedCursor(state.cursor_position(), -2)));
    }
    else if (ai_mode)
    {
        ai_mode = false;
        rx.set_prompt(sql_prompt);
    }
#endif
}

replxx::Replxx::ACTION_RESULT ReplxxLineReader::historyNavigate(replxx::Replxx::ACTION action, char32_t code)
{
    /// Up and Down inside a multiline text only move the cursor: no entry is recalled, so the stored
    /// `? ` prefix has nothing to do. Adding it around the move would also shift the first line by
    /// two columns, which replxx takes into account when it maps the column between the lines.
    if (lineMoveStaysInText(rx.get_state(), action))
        return rx.invoke(action, code);

    restoreHistoryPrefix();
    /// The recalled entry is displayed (and its hints regenerated) inside the action, so the
    /// suppression must be armed before it; the pin below keeps later regenerations of the
    /// recalled text hintless (the refresh inside the action may be throttled and replayed after
    /// this returns) and is cleared by the first edit.
    suppress_hints_once = true;
    auto result = rx.invoke(action, code);
    /// Read before the mode sync below, which sets the state and says nothing about the move.
    const bool recalled = rx.history_recalled();
    /// The stored `? ` prefix has to come back off whether or not the move recalled anything:
    /// `restoreHistoryPrefix` put it on the line that is on screen now, so a move that stayed
    /// put would leave it there for the user to see.
    syncModeFromHistory();
    /// Only a line the action actually replaced is a line displayed programmatically. A move
    /// that recalled nothing left the line the user was typing, and its hints belong to it.
    if (recalled)
        suppressHintsForDisplayedLine();
    else
        suppress_hints_once = false;
    return result;
}

replxx::Replxx::ACTION_RESULT ReplxxLineReader::historySearch(replxx::Replxx::ACTION action, char32_t code)
{
    /// A history search displays the entry it selects exactly like a history move does, and the
    /// entry can be an AI question stored with a `? ` prefix, so it gets the same treatment.
    return historyNavigate(action, code);
}

void ReplxxLineReader::suppressHintsForDisplayedLine()
{
    suppress_hints_once = false;
    suppress_hints_for_text = rx.get_state().text();
}

LineReader::InputStatus ReplxxLineReader::readOneLine(const String & prompt)
{
    input.clear();

    /// Every input starts in insert mode without a pending vim command, however the previous one ended.
    if (vim)
        resetVimForNewInput();

    /// Remember the SQL prompt so it can be restored when leaving AI-chat mode (the key handler
    /// that leaves the mode has no access to it otherwise). In AI mode the passed SQL prompt is
    /// replaced by the `:?` prompt, which is built from it. It is refreshed in AI mode as well:
    /// `/dialect` works from the `:?` prompt and changes the SQL prompt. In AI mode the prompt of
    /// the first line is taken rather than the one passed, because a continuation line of a
    /// question also gets the `:?` prompt.
    sql_prompt = ai_mode ? first_line_prompt : prompt;

    /// The `login` hint belongs to the line the AI-chat mode was entered on, which is read by now.
    ai_login_hint_active = false;

    const String display_prompt = ai_mode ? aiModePrompt() : prompt;
    /// The keys typed while the previous query ran can end with an incomplete UTF-8 character whose
    /// continuation bytes are still in the terminal: complete it before the line reader takes over,
    /// or the reader drops those bytes as orphans and submits a statement with a hole in it (see
    /// `addTypedInput`). Completing it shows the prompt first, so the line reader must not show it
    /// again for this line.
    const bool prompt_shown = !pending_typed_input.empty();
    completePendingTypedInput(display_prompt);

    const char* cinput = rx.input(prompt_shown ? String() : display_prompt);
    if (cinput == nullptr)
        return (errno != EAGAIN) ? ABORT : RESET_LINE;
    input = cinput;

    rightTrim(input);
    return INPUT_LINE;
}

void ReplxxLineReader::addToHistory(const String & line)
{
    /// In AI-chat mode, store the entry with a `? ` prefix so it is distinguishable in the
    /// history file and recalled back into AI mode by syncModeFromHistory.
    appendHistoryEntry(ai_mode ? ("? " + line) : line, /*is_sql=*/ !ai_mode);
}

void ReplxxLineReader::addQueryToHistory(const String & query)
{
    /// A query of the AI agent is SQL, so it is stored like a typed query - without the `? `
    /// prefix of the AI questions, even though the reader is in AI mode while the agent works.
    appendHistoryEntry(AIAgentDisplay::sanitizeForTerminal(query), /*is_sql=*/ true);
}

void ReplxxLineReader::appendHistoryEntry(const String & entry, bool is_sql)
{
    // locking history file to prevent from inconsistent concurrent changes
    //
    // replxx::Replxx::history_save() already has lockf(),
    // but replxx::Replxx::history_load() does not
    // and that is why flock() is added here.
    bool locked = false;
    if (history_file_fd >= 0 && DB::platformLockFileExclusive(history_file_fd, /*blocking*/ true))
        rx.print("Lock of history file failed: %s\n", errnoToString().c_str());
    else
        locked = true;

#if defined(OS_WINDOWS)
    /// replxx's `history_save(std::string)` opens the file by the narrow path, which the CRT
    /// interprets through the active code page; the path is UTF-8. Reproduce what that overload
    /// does - merge the file's current contents (another client may have appended; every entry
    /// of this session is already there from the previous save), then write everything back -
    /// with streams opened by `std::filesystem::path`, which is wide on Windows. We hold the
    /// exclusive lock across both halves.
    if (history_file_fd >= 0)
    {
        std::ifstream history_in(pathFromString(history_file_path));
        if (history_in)
            rx.history_load(history_in);
    }
#endif

    rx.history_add(entry);

    /// Remember identifiers from the committed query so they are prioritized in later
    /// completions/hints this session (the "previously used" tier). AI questions are natural
    /// language, not SQL, so they are not added.
    if (is_sql)
        suggest.addUsedWords(extractIdentifiers(entry.c_str()));

    // flush changes to the disk
#if defined(OS_WINDOWS)
    if (history_file_fd >= 0)
    {
        std::ofstream history_out(pathFromString(history_file_path));
        if (history_out)
        {
            rx.history_save(history_out);
            history_out.flush();
        }
        if (!history_out)
            rx.print("Saving history failed: %s\n", errnoToString().c_str());
    }
#else
    if (history_file_fd >= 0 && !rx.history_save(history_file_path))
        rx.print("Saving history failed: %s\n", errnoToString().c_str());
#endif

    if (history_file_fd >= 0 && locked && 0 != DB::platformUnlockFile(history_file_fd))
        rx.print("Unlock of history file failed: %s\n", errnoToString().c_str());
}

void ReplxxLineReader::openEditor(bool format_query)
{
    /// We need to clear till the end of screen *before*, to avoid extra new-line in case of multi-line queries
    rx.invoke(replxx::Replxx::ACTION::CLEAR_SELF, 0);

    try
    {
        String query = rx.get_state().text();

        if (format_query)
            query = formatQuery(std::move(query));

        TemporaryFile editor_file("clickhouse_client_editor_XXXXXX.sql");
        editor_file.write(query);
        editor_file.close();

        char * const argv[] = {editor.data(), editor_file.getPath().data(), nullptr};

        int editor_exit_code = executeCommand(argv);
        if (editor_exit_code == EXIT_SUCCESS)
        {
            const std::string & new_query = readFile(editor_file.getPath());
            /// The edited query is a whole new line displayed at once - do not pop hints on it
            /// (see historyNavigate).
            suppress_hints_once = true;
            rx.set_state(replxx::Replxx::State(new_query.c_str(), static_cast<int>(new_query.size())));
        }
        else
        {
            rx.print(fmt::format("Editor {} terminated unsuccessfully: {}\n", backQuoteIfNeed(editor), editor_exit_code).data());
        }
    }
    catch (const std::exception & e)
    {
        rx.print("\n");
        rx.print(e.what());
        rx.print("\n");
    }

    /// The repaint below displays the whole buffer at once on every return path - the edited
    /// query, or the original one brought back when the editor exited unsuccessfully or the
    /// round trip threw. All of them are programmatic displays, so none of them may pop hints
    /// (see historyNavigate); otherwise the hints left over from before the editor was opened
    /// would stay live and the next Down would navigate them instead of the history.
    /// replxx caches the hints by the buffer text, which is unchanged unless the edited query was
    /// accepted, so re-setting the state is what makes it ask the hint callback again (and get an
    /// empty list) instead of redisplaying the stale cached ones.
    rx.set_state(rx.get_state());
    suppress_hints_once = true;
    rx.invoke(replxx::Replxx::ACTION::CLEAR_SELF, 0);
    rx.invoke(replxx::Replxx::ACTION::REPAINT, 0);
    suppressHintsForDisplayedLine();

    if (bracketed_paste_enabled)
        enableBracketedPaste();
}

void ReplxxLineReader::enableBracketedPaste()
{
    bracketed_paste_enabled = true;
    rx.enable_bracketed_paste();
}

void ReplxxLineReader::disableBracketedPaste()
{
    bracketed_paste_enabled = false;
    rx.disable_bracketed_paste();
}

void ReplxxLineReader::addTypedInput(const String & bytes)
{
    using Key = replxx::Replxx::KEY;
    std::vector<char32_t> keys;
    /// Whether the keys edit the statement exactly as the typed input would in the line reader.
    bool exact = true;
    /// The captured input can end with an incomplete UTF-8 character whose continuation bytes are
    /// still in the terminal: continue it here, so the statement stays the one continuous input it is.
    String input = std::move(pending_typed_input);
    pending_typed_input.clear();
    input += bytes;
    for (size_t i = 0; i < input.size();)
    {
        const size_t tail = incompleteTailLength(std::string_view(input.data(), input.size()).substr(i));
        if (tail)
        {
            /// Hold the incomplete character back: `readOneLine` completes it from the terminal, so
            /// the continuation bytes arriving next complete it instead of it being decoded into
            /// nothing here.
            pending_typed_input = input.substr(input.size() - tail);
            input.resize(input.size() - tail);
            continue;
        }
        const char c = input[i];
        if ((c == '\n' || c == '\r')
            && (!pending_typed_input.empty()
                || std::any_of(input.begin() + i + 1, input.end(), [](char next) { return next != '\n' && next != '\r'; })))
        {
            /// More input follows the newline, so it is a line of a pasted (or typed ahead) multi-line statement, not
            /// the end of the input: keep it in the edit buffer, and commit at the last newline.
            keys.push_back(Key::meta('J'));
            /// A CRLF is one newline.
            if (c == '\r' && input[i + 1] == '\n')
                ++i;
            ++i;
            continue;
        }
        /// Hold an incomplete escape sequence at the end of the input back: its final byte is still
        /// in the terminal, and `completePendingTypedInput` completes it there after the handoff, so
        /// the final byte is replayed as part of the key instead of being typed into the statement.
        /// A lone ESC too, as the line reader would wait for the key it modifies, except in the vim
        /// mode, where it is the key that leaves the insert mode.
        if (isIncompleteEscapeSequence(std::string_view(input.data(), input.size()).substr(i), /* lone_escape_is_incomplete = */ !vim))
        {
            /// Keep any incomplete UTF-8 character already held back after this prefix: it follows the
            /// escape in the byte stream and must stay part of the same pending key.
            pending_typed_input = input.substr(i) + pending_typed_input;
            input.resize(i);
            break;
        }
        /// The vim mode tells an ESC key from a sequence by its timing, which is lost (see `decodeKey`).
        if (vim && c == '\x1B')
            exact = false;
        const char32_t key = decodeKey(input, i, vim);
        if (!key || keys_reading_terminal.contains(key))
            exact = false;
        else
            keys.push_back(key);
    }
    /// Without the exact edits, the statement may differ from the typed one: leave it to the user instead of running it.
    if (!exact)
        while (!keys.empty() && (keys.back() == Key::ENTER || keys.back() == Key::control('J')))
            keys.pop_back();
    for (const auto key : keys)
        rx.emulate_key_press(key);
}

void ReplxxLineReader::completePendingTypedInput(const String & display_prompt)
{
#if defined(OS_WINDOWS)
    /// The Windows console delivers decoded key events, so the captured input cannot end inside a
    /// UTF-8 character or an escape sequence: there is nothing to complete.
    (void)display_prompt;
    pending_typed_input.clear();
#else
    if (pending_typed_input.empty())
        return;
    /// Show the prompt before reading: the continuation bytes of the held character can only arrive
    /// once the user sees that the line is expected.
    rx.print("%s", display_prompt.c_str());
    termios saved{};
    const bool termios_saved = tcgetattr(in_fd, &saved) == 0;
    if (termios_saved)
    {
        termios raw = saved;
        /// Without `ISIG`, Ctrl+C is read as a key below and aborts the line like at the prompt, instead
        /// of reaching the interrupt handler, which exits the client when no query runs.
        raw.c_lflag &= ~(ECHO | ICANON | ISIG);
        raw.c_cc[VMIN] = 1;
        raw.c_cc[VTIME] = 0;
        (void)tcsetattr(in_fd, TCSANOW, &raw);
    }
    bool completed = false;
    bool interrupted = false;
    constexpr char ctrl_c = '\x03';
    if (pending_typed_input[0] == '\x1B')
    {
        /// An incomplete escape sequence: read the bytes that complete it. The first byte outside
        /// the CSI parameter range is its final byte; the sequence is then whole and is replayed
        /// as the key it decodes to, instead of that byte being typed into the statement.
        while (isIncompleteEscapeSequence(pending_typed_input, /* lone_escape_is_incomplete = */ true))
        {
            char ch = 0;
            /// NOLINT(clang-analyzer-unix.BlockInCriticalSection)
            const ssize_t n = read(in_fd, &ch, 1);
            if (n < 0 && errno == EINTR)
                continue;
            if (n <= 0)
                break; /// The terminal went away or the read failed: the line reader takes over.
            if (ch == ctrl_c)
            {
                interrupted = true;
                break;
            }
            pending_typed_input += ch;
        }
        completed = !interrupted && !isIncompleteEscapeSequence(pending_typed_input, /* lone_escape_is_incomplete = */ true);
    }
    else
    {
        /// An incomplete UTF-8 character: read the continuation bytes that complete it.
        while (!completed)
        {
            char ch = 0;
            /// NOLINT(clang-analyzer-unix.BlockInCriticalSection)
            const ssize_t n = read(in_fd, &ch, 1);
            if (n < 0 && errno == EINTR)
                continue;
            if (n <= 0)
                break; /// The terminal went away or the read failed: the line reader takes over.
            if (ch == ctrl_c)
            {
                interrupted = true;
                break;
            }
            const unsigned char u = static_cast<unsigned char>(ch);
            if (u >= 0x80 && u <= 0xBF)
            {
                /// A continuation byte: append it, and the character is complete once no tail is left.
                pending_typed_input += ch;
                completed = incompleteTailLength(pending_typed_input) == 0;
            }
            else
            {
                /// The stream did not continue the held character, so it cannot be completed; this byte
                /// is input of its own, hand it to the line reader as a key.
                rx.emulate_key_press(static_cast<char32_t>(u));
                break;
            }
        }
    }
    if (termios_saved)
        (void)tcsetattr(in_fd, TCSANOW, &saved);
    /// Ctrl+C drops the held input, and the line reader aborts the line typed so far.
    if (interrupted)
        rx.emulate_key_press(replxx::Replxx::KEY::control('C'));
    if (completed)
    {
        /// The character is whole again: replay the held input as the keys it decodes to.
        size_t i = 0;
        while (i < pending_typed_input.size())
        {
            const char32_t key = decodeKey(pending_typed_input, i, vim);
            /// Like in `addTypedInput`, keys the editor reads from the terminal itself are not replayed.
            if (key && !keys_reading_terminal.contains(key))
                rx.emulate_key_press(key);
        }
    }
    pending_typed_input.clear();
    /// The prompt stays on screen: `readOneLine` passes an empty prompt to the line reader, which
    /// draws the input right after it.
#endif
}

}
