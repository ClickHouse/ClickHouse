#include <Client/LineReader.h>
#include <Client/AI/AIAgentDisplay.h>
#include <Client/Autocomplete.h>
#include <Client/ClientBaseHelpers.h>
#include <Client/ClientSlashCommands.h>
#include <Client/HistoryPicker.h>
#include <Parsers/Lexer.h>
#include <base/clickhouseGetEnv.h>
#include <base/errnoToString.h>
#include <base/scope_guard.h>

#include <IO/PlatformFileIO.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>

#include <algorithm>
#include <cstdlib>
#include <stdexcept>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <cerrno>
#include <cstring>
#include <functional>
#include <limits>
#include <csignal>
#include <sys/types.h>
#if defined(OS_WINDOWS)
#include <io.h>
#include <Poco/UnWindows.h>
#else
#include <unistd.h>
#include <poll.h>
#include <sys/wait.h>
#endif
#if defined(OS_DARWIN)
#    include <dlfcn.h>
#endif
#include <fcntl.h>
#include <fmt/format.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/quoteString.h>
#include "config.h" // USE_CLIENT_AI

namespace
{

/// Trim ending whitespace inplace
void trimTrailingWhitespace(String & s)
{
    s.erase(std::find_if(s.rbegin(), s.rend(), [](char ch) { return !isWhitespaceASCII(ch); }).base(), s.end());
}

struct NoCaseCompare
{
    bool operator()(const std::string & str1, const std::string & str2)
    {
        return std::lexicographical_compare(begin(str1), end(str1), begin(str2), end(str2), [](const char c1, const char c2)
        {
            return static_cast<unsigned char>(toLowerASCII(c1)) < static_cast<unsigned char>(toLowerASCII(c2));
        });
    }
};

using Words = std::vector<std::string>;
template <class Compare>
void addNewWords(Words & to, const Words & from, Compare comp)
{
    size_t old_size = to.size();
    size_t new_size = old_size + from.size();

    to.reserve(new_size);
    to.insert(to.end(), from.begin(), from.end());
    auto middle = to.begin() + old_size;
    std::inplace_merge(to.begin(), middle, to.end(), comp);

    auto last_unique = std::unique(to.begin(), to.end());
    to.erase(last_unique, to.end());
}

/// How many as-you-type hint rows to show at once (mirrors the Web UI completion window).
constexpr size_t HINTS_MAX_ROWS = 5;

/// The command of the AI-chat mode that chooses the AI provider (see `Options::suggest_ai_login`).
constexpr std::string_view AI_LOGIN_COMMAND = "login";

/// Extract identifier-like words from a query so they can be prioritized in completions/hints
/// (column names, aliases, etc. typed elsewhere in the same query). Uses the SQL lexer so that
/// string literals, numbers, and comments are not mistaken for identifiers.
std::vector<std::string> extractIdentifiers(const std::string & text)
{
    std::vector<std::string> result;
    if (text.empty())
        return result;

    DB::Lexer lexer(text.data(), text.data() + text.size());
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

/// Whether `LinePrevious` / `LineNext` moves the cursor to another line of the multiline text being
/// edited rather than recalling a history entry: the same condition as in the line editor -
/// a newline before the cursor for Up, at or after it for Down.
bool lineMoveStaysInText(const DB::LineEditor::Text & text, int cursor, DB::LineEditor::Action action)
{
    const auto position = text.begin() + std::min(static_cast<size_t>(std::max(cursor, 0)), text.size());
    if (action == DB::LineEditor::Action::LinePrevious)
        return std::find(text.begin(), position, '\n') != position;
    if (action == DB::LineEditor::Action::LineNext)
        return std::find(position, text.end(), '\n') != text.end();
    return false;
}

/// The cursor position for a text that gained (`delta > 0`) or lost (`delta < 0`) a prefix of
/// `|delta|` code points, so that it stays at the same place of the text after the prefix.
int shiftedCursor(int cursor, int delta)
{
    return std::max(cursor + delta, 0);
}

std::string getEditor()
{
    const char * editor = clickhouseGetEnv("EDITOR");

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
    /// Job control: an editor suspends itself on Ctrl+Z with `kill(0, SIGTSTP)` (vim does), and that hits
    /// the whole process group, us included. Our own SIGTSTP handler only dumps stack traces and returns,
    /// so the client kept blocking in `waitpid` on a stopped child and the terminal hung. Use the default
    /// action while the child runs: both processes stop together, the shell gets the terminal back,
    /// and `fg` resumes both.
    struct sigaction default_tstp{};
    /// glibc and the Emscripten libc define `sa_handler` as a self-referential macro.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
    default_tstp.sa_handler = SIG_DFL;
#pragma clang diagnostic pop
    sigemptyset(&default_tstp.sa_mask);
    struct sigaction saved_tstp{};
    if (0 != sigaction(SIGTSTP, &default_tstp, &saved_tstp))
        throw std::runtime_error(fmt::format("Cannot reset SIGTSTP handler: {}", errnoToString()));
    SCOPE_EXIT({ sigaction(SIGTSTP, &saved_tstp, nullptr); });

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

/// Convert a history file of readline to the format of the line editor,
/// which has a line with the time before every history line:
///
///     ### YYYY-MM-DD HH:MM:SS.SSS
///     select 1
///
/// The file is opened by `platformOpenFile`: the path is UTF-8, and on Windows a narrow string
/// given to the C runtime is interpreted through the active code page, so a profile directory
/// outside it would silently lose its history.
void convertHistoryFile(const std::string & path, DB::LineEditor::Editor & line_editor)
{
    std::string content;
    {
        int fd = DB::platformOpenFile(path, O_RDONLY);
        if (fd < 0)
        {
            line_editor.print(fmt::format("Cannot open {} reading (for conversion): {}\n", path, errnoToString()));
            return;
        }
        SCOPE_EXIT({ [[maybe_unused]] int err = ::close(fd); });

        try
        {
            DB::ReadBufferFromFileDescriptor in(fd);
            DB::readStringUntilEOF(content, in);
        }
        catch (const DB::ErrnoException & e)
        {
            line_editor.print(fmt::format("Cannot read from {} (for conversion): {}\n", path, errnoToString(e.getErrno())));
            return;
        }
    }

    /// This is the marker of the date, no need to convert.
    static constexpr std::string_view timestamp_pattern = "### dddd-dd-dd dd:dd:dd.ddd";
    /// The file is read in binary mode, so a line written with the CRLF line ending still has the carriage return.
    std::string_view first_line = std::string_view(content).substr(0, content.find('\n'));
    if (first_line.ends_with('\r'))
        first_line.remove_suffix(1);
    if (first_line.empty() || (first_line.starts_with("### ") && first_line.size() == timestamp_pattern.size()))
        return;

    /// Only the lines that end with a line feed: the rest of the file after the last line feed is not a line of the history.
    std::vector<std::string> lines;
    for (size_t line_begin = 0;;)
    {
        const size_t line_end = content.find('\n', line_begin);
        if (line_end == std::string::npos)
            break;
        size_t line_size = line_end - line_begin;
        if (line_size && content[line_end - 1] == '\r')
            --line_size;
        lines.emplace_back(content, line_begin, line_size);
        line_begin = line_end + 1;
    }

    size_t lines_size = lines.size();
    std::sort(lines.begin(), lines.end());
    lines.erase(std::unique(lines.begin(), lines.end()), lines.end());
    line_editor.print(fmt::format("The history file ({}) is in old format. {} lines, {} unique lines.\n", path, lines_size, lines.size()));

    int fd = DB::platformOpenFile(path, O_WRONLY | O_CREAT | O_TRUNC, 0666);
    if (fd < 0)
    {
        line_editor.print(fmt::format("Cannot open {} for writing (for conversion): {}\n", path, errnoToString()));
        return;
    }
    SCOPE_EXIT({ [[maybe_unused]] int err = ::close(fd); });

    /// A failure to write (e.g. no space left on the device) is reported, and the client starts anyway,
    /// as on a failure to open or to read the file.
    const std::string timestamp = DB::LineEditor::History::currentTimestamp();
    try
    {
        DB::WriteBufferFromFileDescriptor out(fd);
        for (const auto & out_line : lines)
        {
            DB::writeString("### ", out);
            DB::writeString(timestamp, out);
            DB::writeChar('\n', out);
            DB::writeString(out_line, out);
            DB::writeChar('\n', out);
        }
        out.finalize();
    }
    catch (const DB::ErrnoException & e)
    {
        line_editor.print(fmt::format("Cannot write to {} (for conversion): {}\n", path, errnoToString(e.getErrno())));
    }
}

}

namespace DB
{
/// Check if multi-line query is inserted from the paste buffer.
/// Allows delaying the start of query execution until the entirety of query is inserted.
bool LineReader::hasInputData() const
{
#if defined(OS_WINDOWS)
    /// Windows has no `poll` for anything but a socket, and what is readable has to be asked of
    /// each kind of handle in its own way.
    auto * handle = reinterpret_cast<HANDLE>(_get_osfhandle(in_fd));
    if (handle == INVALID_HANDLE_VALUE)
        return false;

    switch (GetFileType(handle))
    {
        case FILE_TYPE_CHAR:
        {
            /// A console. Its input queue holds records rather than bytes, and most of them carry
            /// no character - key releases, focus changes, window resizes, mouse movement - so
            /// counting them would report input that a read cannot produce. Peek instead and look
            /// for an actual key press. The queue is short (Windows caps it at a few hundred
            /// records), so peeking all of it is cheap.
            DWORD pending = 0;
            if (!GetNumberOfConsoleInputEvents(handle, &pending) || pending == 0)
                return false;

            std::vector<INPUT_RECORD> records(pending);
            DWORD peeked = 0;
            if (!PeekConsoleInputW(handle, records.data(), pending, &peeked))
                return false;

            for (DWORD i = 0; i < peeked; ++i)
                if (records[i].EventType == KEY_EVENT && records[i].Event.KeyEvent.bKeyDown
                    && records[i].Event.KeyEvent.uChar.UnicodeChar != 0)
                    return true;

            return false;
        }
        case FILE_TYPE_PIPE:
        {
            DWORD available = 0;
            /// Fails once the writing end has closed, which is not "more input is waiting".
            return PeekNamedPipe(handle, nullptr, 0, nullptr, &available, nullptr) && available > 0;
        }
        default:
            /// A regular file: a read will not block, and there is more unless we are at the end.
            LARGE_INTEGER size{};
            LARGE_INTEGER position{};
            const LARGE_INTEGER zero{};
            if (!GetFileSizeEx(handle, &size) || !SetFilePointerEx(handle, zero, &position, FILE_CURRENT))
                return false;
            return position.QuadPart < size.QuadPart;
    }
#else
    pollfd pfd{.fd = in_fd, .events = POLLIN, .revents = 0};
    return poll(&pfd, 1, 0) == 1 && (pfd.revents & POLLIN);
#endif
}

LineReader::Suggest::Words LineReader::Suggest::getMatchingWords(
    const String & prefix, size_t prefix_length, const char * break_characters,
    const Words & priority_words, bool & last_word_empty)
{
    std::string_view last_word;

    auto last_word_pos = prefix.find_last_of(break_characters);
    if (std::string::npos == last_word_pos)
        last_word = prefix;
    else
        last_word = std::string_view{prefix}.substr(last_word_pos + 1, std::string::npos);

    last_word_empty = last_word.empty();

    /// The line editor measures the word being typed in code points, and here the words are compared and
    /// cut in bytes of UTF-8: with a word like `да`, two bytes are only its first letter.
    {
        const auto * prefix_data = reinterpret_cast<const UInt8 *>(prefix.data());
        const size_t code_points = UTF8::countCodePoints(prefix_data, prefix.size());
        prefix_length = prefix.size()
            - UTF8::computeBytesBeforeCodePoint(prefix_data, prefix.size(), code_points - std::min(prefix_length, code_points));
    }

    std::pair<Words::const_iterator, Words::const_iterator> range;

    Words to_search;
    Words recent;
    bool no_case = false;

    {
        std::lock_guard lock(mutex);
        /// Only perform case sensitive completion when the prefix string contains any uppercase characters
        if (std::none_of(prefix.begin(), prefix.end(), [](UInt32 x) { return iswupper(static_cast<wint_t>(x)); }))
        {
            to_search = words_no_case;
            no_case = true;
        }
        else
            to_search = words;

        recent.assign(recently_used.begin(), recently_used.end());
    }

    /// Words supplied by the callback (the predictive autocomplete model) come ranked by relevance,
    /// most relevant first. That order is remembered for the prioritization below, while a sorted
    /// copy is merged into the search dictionary — with the same ordering that the `equal_range`
    /// lookup below uses, otherwise the merged part of a case-insensitively sorted dictionary would
    /// be sorted case-sensitively and matches could be lost.
    Words predicted;
    if (custom_completions_callback)
    {
        predicted = custom_completions_callback(prefix, prefix_length);
        Words sorted_predicted = predicted;
        if (no_case)
        {
            std::sort(sorted_predicted.begin(), sorted_predicted.end(), NoCaseCompare{});
            addNewWords(to_search, sorted_predicted, NoCaseCompare{});
        }
        else
        {
            std::sort(sorted_predicted.begin(), sorted_predicted.end());
            addNewWords(to_search, sorted_predicted, std::less<std::string>{});
        }
    }

    if (no_case)
        range = std::equal_range(
            to_search.begin(), to_search.end(), last_word, [prefix_length](std::string_view s, std::string_view prefix_searched)
            {
                return strncasecmp(s.data(), prefix_searched.data(), prefix_length) < 0; /// NOLINT(bugprone-suspicious-stringview-data-usage)
            });
    else
        range = std::equal_range(
            to_search.begin(), to_search.end(), last_word, [prefix_length](std::string_view s, std::string_view prefix_searched)
            {
                return strncmp(s.data(), prefix_searched.data(), prefix_length) < 0; /// NOLINT(bugprone-suspicious-stringview-data-usage)
            });

    Words result(range.first, range.second);

    /// When matching case-insensitively, membership and deduplication are compared
    /// case-insensitively too (consistent with the prefix matching above).
    auto fold = [no_case](std::string_view s)
    {
        std::string folded(s);
        if (no_case)
            toLowerASCII(folded);
        return folded;
    };

    std::unordered_set<std::string> recent_set;
    for (const auto & w : recent)
        recent_set.insert(fold(w));
    std::unordered_set<std::string> priority_set;
    for (const auto & w : priority_words)
        priority_set.insert(fold(w));

    /// Identifiers already present in the current query (aliases, column names) and identifiers
    /// used earlier this session are eligible candidates even when they are not in the loaded
    /// suggestion dictionary — otherwise a query-only alias such as `SELECT veryUniqueAlias AS x,
    /// veryU` could never be hinted or completed, only re-ranked when it also exists in
    /// `system.completions`. Add those that match the typed prefix (with the same case rules as the
    /// dictionary lookup), skip the token currently being typed, and dedup against the dictionary
    /// matches and each other.
    if (!last_word_empty && (!recent_set.empty() || !priority_set.empty()))
    {
        auto prefix_matches = [&](const std::string & w)
        {
            if (w.size() < prefix_length || last_word.size() < prefix_length)
                return false;
            return no_case
                ? strncasecmp(w.data(), last_word.data(), prefix_length) == 0 /// NOLINT(bugprone-suspicious-stringview-data-usage)
                : strncmp(w.data(), last_word.data(), prefix_length) == 0; /// NOLINT(bugprone-suspicious-stringview-data-usage)
        };

        std::unordered_set<std::string> present;
        present.reserve(result.size());
        for (const auto & w : result)
            present.insert(fold(w));

        const std::string typed = fold(last_word);
        auto add_candidates = [&](const Words & extra)
        {
            for (const auto & w : extra)
            {
                if (!prefix_matches(w))
                    continue;
                std::string folded = fold(w);
                if (folded == typed)
                    continue; /// the word being typed completes to itself - nothing to offer
                if (present.insert(folded).second)
                    result.push_back(w);
            }
        };
        /// Query-local identifiers first, then session-recent ones (their tiers are applied below).
        add_candidates(priority_words);
        add_candidates(recent);
    }

    /// Prioritize the model's predictions and words that the user has used or already typed.
    if (!result.empty() && (!predicted.empty() || !recent_set.empty() || !priority_set.empty()))
    {
        /// Tier 0: predicted by the model for this exact context (ordered by the model's ranking,
        /// most likely first — this is what makes the predictions "higher-priority" than the static
        /// dictionary); tier 1: used earlier this session; tier 2: present in the current input;
        /// tier 3: rest. Compute the tier once per word, then a stable sort preserves the order
        /// within each tier (alphabetical for tiers 1-3).
        std::unordered_map<std::string, size_t> predicted_rank;
        for (size_t i = 0; i < predicted.size(); ++i)
            predicted_rank.emplace(fold(predicted[i]), i);

        struct Ranked
        {
            int tier;
            size_t rank;
            std::string word;
        };
        std::vector<Ranked> ranked;
        ranked.reserve(result.size());
        for (auto & w : result)
        {
            std::string folded = fold(w);
            int tier = 3;
            size_t rank = 0;
            if (auto it = predicted_rank.find(folded); it != predicted_rank.end())
            {
                tier = 0;
                rank = it->second;
            }
            else if (recent_set.contains(folded))
                tier = 1;
            else if (priority_set.contains(folded))
                tier = 2;
            ranked.emplace_back(Ranked{tier, rank, std::move(w)});
        }
        std::stable_sort(ranked.begin(), ranked.end(),
            [](const auto & a, const auto & b) { return std::tie(a.tier, a.rank) < std::tie(b.tier, b.rank); });

        result.clear();
        for (auto & p : ranked)
            result.push_back(std::move(p.word));
    }

    return result;
}

LineEditor::Completions LineReader::Suggest::getCompletions(
    const String & prefix, size_t prefix_length, const char * break_characters, const Words & priority_words)
{
    bool last_word_empty = false;
    Words matched = getMatchingWords(prefix, prefix_length, break_characters, priority_words, last_word_empty);
    return LineEditor::Completions(matched.begin(), matched.end());
}

void LineReader::Suggest::addUsedWords(const Words & used)
{
    if (used.empty())
        return;
    std::lock_guard lock(mutex);
    for (const auto & word : used)
        recently_used.insert(word);
}

void LineReader::Suggest::addWords(Words && new_words) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    Words new_words_no_case = new_words;
    if (!new_words.empty())
    {
        std::sort(new_words.begin(), new_words.end());
        std::sort(new_words_no_case.begin(), new_words_no_case.end(), NoCaseCompare{});
    }

    {
        std::lock_guard lock(mutex);
        addNewWords(words, new_words, std::less<std::string>{});
        addNewWords(words_no_case, new_words_no_case, NoCaseCompare{});

        chassert(std::is_sorted(words.begin(), words.end()));
        chassert(std::is_sorted(words_no_case.begin(), words_no_case.end(), NoCaseCompare{}));
    }
}

bool LineReader::isAIChatLine(std::string_view text)
{
    size_t i = 0;
    while (i < text.size() && (text[i] == ' ' || text[i] == '\t'))
        ++i;
    return i < text.size() && text[i] == '?';
}

String LineReader::readLine(const String & first_prompt, const String & second_prompt)
{
    /// The accumulated lines live in `pending_line`, so `readOneLine` can see them.
    String & line = pending_line;
    line.clear();
    bool need_next_line = false;
    /// AI-chat input (the `?` mode or an inline `? ...` line) is natural language rather than
    /// SQL. In particular, it has no SQL delimiter, so pressing Enter in `--multiline` mode must
    /// dispatch the question instead of opening the SQL continuation prompt. Decided by the first
    /// line of the input, so that the rest of a pasted question is not taken for SQL.
    bool is_ai_chat = false;
    first_line_prompt = first_prompt;

    SCOPE_EXIT({
        reading_continuation_line = false;
        previous_lines->clear();
    });
    while (true)
    {
        reading_continuation_line = !line.empty();
        *previous_lines = line.empty() ? String{} : line + '\n';
        const auto status = readOneLine(need_next_line ? second_prompt : first_prompt);
        if (!status)
            break;

        if (status == INPUT_LOST)
        {
            /// Nobody has finished this text. The lines that were entered before as its beginning are not a query
            /// to run: the part that is lost could have been a condition that narrows what the query changes.
            line.clear();
            break;
        }

        if (status == RESET_LINE)
        {
            line.clear();
            need_next_line = false;
            is_ai_chat = false;
            continue;
        }

        if (input.empty())
        {
            if (!line.empty() && (!multiline || is_ai_chat) && !hasInputData())
                break;
            continue;
        }

        const char * has_extender = nullptr;
        for (const auto * extender : extenders)
        {
            if (input.ends_with(extender))
            {
                has_extender = extender;
                break;
            }
        }

        const char * has_delimiter = nullptr;
        for (const auto * delimiter : delimiters)
        {
            if (input.ends_with(delimiter))
            {
                has_delimiter = delimiter;
                break;
            }
        }

        if (line.empty())
            is_ai_chat = inAIMode() || isAIChatLine(input);
        /// Bytes still queued in the TTY are a paste in progress (without bracketed paste support):
        /// it is folded into the same input in both modes, so a pasted multi-line question - a stack
        /// trace, a query - reaches the agent whole instead of being split after its first line.
        need_next_line = hasInputData() || (!is_ai_chat && (has_extender || (multiline && !has_delimiter)));

        /// The prompt of the AI agent is natural language sent verbatim: a trailing backslash in it
        /// is a part of the question, not a line extender.
        if (has_extender && !is_ai_chat)
        {
            input.resize(input.size() - strlen(has_extender));
            trimTrailingWhitespace(input);
            if (input.empty())
                continue;
        }

        line += (line.empty() ? "" : "\n") + input;

        if (!need_next_line)
            break;
    }

    if (!line.empty() && line != prev_line && !line.starts_with(" "))
    {
        addToHistory(line);
        prev_line = line;
    }

    return std::move(pending_line);
}

LineReader::LineReader(Options && options)
    : history_file_path(options.history_file_path)
    , multiline(options.multiline)
    , extenders(std::move(options.extenders))
    , delimiters(std::move(options.delimiters))
    , in_fd(options.in_fd)
    , line_editor(options.in_fd, options.out_fd, options.err_fd)
    , highlighter(std::move(options.highlighter))
    , query_needs_continuation(std::move(options.query_needs_continuation))
    , suggest(options.suggest)
    , autocomplete(options.autocomplete)
    , word_break_characters(options.word_break_characters.data())
    , enable_slash_commands(options.enable_slash_commands)
    , enable_ai_chat(options.enable_ai_chat)
    , enable_suggestion_hints(options.enable_suggestion_hints)
    , editor(getEditor())
    , ai_login_hint_pending(options.suggest_ai_login && options.enable_ai_chat && options.enable_hints && highlighter)
{
    line_editor.setMaxHistorySize(options.history_max_entries);

    if (!history_file_path.empty())
    {
        /// Through `platformOpenFile`, so that on Windows the UTF-8 name is not decoded in the ANSI code page.
        history_file_fd = DB::platformOpenFile(history_file_path, O_RDWR | O_CREAT, 0666);
        if (history_file_fd < 0)
        {
            line_editor.print(fmt::format("Open of history file failed: {}\n", errnoToString()));
        }
        else
        {
            convertHistoryFile(history_file_path, line_editor);

            if (DB::platformLockFileShared(history_file_fd, /*blocking*/ true))
            {
                line_editor.print(fmt::format("Shared lock of history file failed: {}\n", errnoToString()));
            }
            else
            {
                /// A client without the history is better than no client.
                try
                {
                    line_editor.historyLoad(history_file_path);
                }
                catch (...)
                {
                    line_editor.print(fmt::format("Loading history failed: {}\n", getCurrentExceptionMessage(/*with_stacktrace=*/ false)));
                }

                if (DB::platformUnlockFile(history_file_fd))
                    line_editor.print(fmt::format("Unlock of history file failed: {}\n", errnoToString()));
            }
        }
    }

    /// Signals are process-wide: an embedded client must not take over `SIGWINCH` of the server.
    /// Its terminal size is updated by the server, and the line editor queries it on every refresh.
    if (!options.embedded_mode)
        line_editor.installWindowChangeHandler();

    /// `context` is the input up to the cursor, and `context_size` how much of its end the
    /// completion replaces - by default the last word, which the callback may extend (see the
    /// `/`-commands below).
    auto callback = [this] (const String & context, int & context_size)
    {
        /// The `/`-commands of the client are completed at the beginning of the input, in both the
        /// SQL and the AI-chat mode (they run as commands in both). This is the only completion that
        /// works in the AI-chat mode, and the only way to complete them when the as-you-type hints
        /// are disabled. The whole typed prefix is replaced, including the leading `/` - the line editor
        /// counts it as a word break character and would otherwise complete only the part after it.
        if (enable_slash_commands)
        {
            if (auto slash_commands = matchClientSlashCommandPrefix(context); !slash_commands.commands.empty())
            {
                /// The line editor passes the prefix through the cursor only. Do not fall back to the
                /// regular completion source for a command being edited in the middle: it has no
                /// visibility of the suffix, and completing it would insert another command name
                /// before that suffix. In particular, this must not ask `Suggest` for completions
                /// when suggestions are disabled.
                if (!isCursorAtEndOfInput())
                    return LineEditor::Completions{};

                context_size = static_cast<int>(slash_commands.prefix_length);
                return LineEditor::Completions(slash_commands.commands.begin(), slash_commands.commands.end());
            }
        }

        /// No SQL completions while composing an AI-chat question (the `?` mode or an inline `?`).
        if (ai_mode || isAIChatLine(line_editor.getText()))
            return LineEditor::Completions{};

        /// When this completion corresponds to the hints currently displayed, reuse the exact
        /// snapshot taken when they were shown. The line editor accepts a hint by indexing this completion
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
        auto priority = extractIdentifiers(line_editor.getText());
        return suggest.getCompletions(context, context_size, word_break_characters, priority);
    };

    line_editor.setCompletionCallback(callback);

    /// When a predictive model is available, feed its next-token predictions into the completion
    /// dictionary. `Suggest::getMatchingWords` merges these words in, prefix-matches them against
    /// the word currently being typed, and ranks the matching ones above the static suggestions, so
    /// a prediction the user has started typing (e.g. `count` after `SELECT c`) is offered first,
    /// for both Tab completion and inline hints, reusing all of the existing hint/acceptance
    /// machinery.
    ///
    /// The model predicts the *next* token, so it must see the context *before* the word being
    /// typed: `prefix` is the text up to the cursor and `prefix_length` the length of that word in
    /// bytes, so the text without its last `prefix_length` bytes is the context to predict from,
    /// and these bytes are the beginning of the token to predict (e.g. prefix `SELECT co`,
    /// length 2 -> predict the tokens that begin with `co` after `SELECT `). The returned words are
    /// unique and ordered most likely first; `Suggest` relies on that order for its ranking.
    ///
    /// The model predicts the next token of the query, so it is given the lines of the query that
    /// were entered before this one as well (see `previous_lines`).
    ///
    /// The callback is kept by `suggest`, which outlives this reader, so it captures the model and
    /// not the reader.
    if (autocomplete)
    {
        suggest.setCompletionsCallback(
            [model = autocomplete, lines = previous_lines](const String & prefix, size_t prefix_length) -> Suggest::Words
            {
                const size_t context_length = prefix.size() - std::min(prefix_length, prefix.size());
                return model->predictNextTokens(*lines + prefix.substr(0, context_length), std::string_view(prefix).substr(context_length));
            });
    }

    line_editor.setCompleteOnEmpty(false);
    line_editor.setWordBreakCharacters(word_break_characters);
    line_editor.setIgnoreCase(true);

    if (highlighter)
    {
        line_editor.setHighlighterCallback([this](const String & query, std::vector<LineEditor::Color> & colors, int cursor_position)
        {
            /// In AI-chat mode the input is a natural-language question, not SQL - leave it
            /// uncolored instead of running it through the SQL highlighter.
            if (ai_mode)
                return;
            highlighter(query, colors, cursor_position, last_is_delimiter);
        });
    }

    /// As-you-type autocompletion: show the matching suggestions as inline "ghost" hints, with
    /// the same priority ordering as Tab completion. The line editor renders a single hint inline after
    /// the cursor and a navigable list (Ctrl-Up/Ctrl-Down) for several; Tab accepts the selected
    /// one. Accepting a hint makes the line editor index the *completion* list with the hint selection, so
    /// the completion callback must return the same words in the same order as the displayed hints
    /// — guaranteed here by computing the words once in the hint callback and reusing that exact
    /// snapshot in the completion callback (`hint_completions`). The `/`-commands need no snapshot:
    /// both callbacks derive them from the same static list, so the order is the same anyway.
    /// Hints need color, so they are only enabled together with highlighting (see ClientBase).
    if (options.enable_hints && highlighter)
    {
        auto hint_callback = [this] (const String & context, int & context_size, LineEditor::Color &)
        {
            /// The callback runs only when the input text changes (the line editor caches hints while it
            /// stays the same), so this is the right place to reset the navigation state and the
            /// completion snapshot.
            hint_selection = -1;
            hint_count = 0;
            hints_visible = false;
            hint_state_text = context;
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
            /// display can regenerate the hints once more when the line editor replays a throttled
            /// refresh); the first run for an edited text unpins and shows the hints again.
            if (suppress_hints_once || (!suppress_hints_for_text.empty() && suppress_hints_for_text == line_editor.getText()))
            {
                suppress_hints_once = false;
                return LineEditor::Hints{};
            }
            suppress_hints_for_text.clear();

            /// Remember how many hints are shown and whether any of them adds something to what is
            /// already typed, so that the navigation and acceptance keys know that there is a
            /// "popup". A fully-typed word matches itself with an empty suffix; that must not count,
            /// otherwise Enter would accept the no-op instead of running the query.
            auto show = [this](LineEditor::Hints hints_to_show, int shown_context_size)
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
                return show(LineEditor::Hints{String(AI_LOGIN_COMMAND)}, context_size);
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
                    return show(LineEditor::Hints(slash_commands.commands.begin(), slash_commands.commands.end()), context_size);
                }
            }

            /// No SQL hints while composing an AI-chat question (the `?` mode or an inline `?`):
            /// it is natural-language text, so identifier suggestions are only noise.
            if (ai_mode || isAIChatLine(line_editor.getText()))
                return LineEditor::Hints{};

            if (!enable_suggestion_hints)
                return LineEditor::Hints{};

            /// Mirror `setCompleteOnEmpty(false)` *before* matching: an empty last word matches
            /// every suggestion, and this callback runs on every zero-delay repaint, so we must not
            /// fold and stable-sort the whole dictionary only to drop the result here.
            const auto last_word_pos = context.find_last_of(word_break_characters);
            const bool last_word_empty
                = (last_word_pos == std::string::npos) ? context.empty() : (last_word_pos + 1 == context.size());
            if (last_word_empty)
            {
                /// Nothing is being typed (the cursor is right after a word break), so there is no
                /// prefix for `Suggest` to match. A predictive model, however, can still suggest the
                /// *next* token from the preceding context (e.g. `BY` right after `GROUP `). It
                /// gives a single prediction when it is confident in it, which is drawn inline,
                /// and a few probable ones otherwise, which are drawn as a list, like the hints for
                /// a word that is being typed. `context_size` becomes 0: there is nothing to
                /// overwrite, so accepting inserts the whole predicted token. The completion snapshot
                /// is filled exactly as below, so acceptance reuses it.
                /// Nothing is predicted in a line that is empty, also when it continues a query:
                /// the hints would be there at every prompt.
                if (autocomplete && !context.empty())
                {
                    auto predictions = autocomplete->predictNextTokens(*previous_lines + context);
                    if (!predictions.empty())
                    {
                        context_size = 0;
                        hint_completions = LineEditor::Completions(predictions.begin(), predictions.end());
                        hint_completions_context = context;
                        hint_completions_context_size = 0;

                        LineEditor::Hints next_tokens;
                        const size_t shown_next_tokens = std::min(hint_completions.size(), HINTS_MAX_ROWS);
                        next_tokens.reserve(shown_next_tokens);
                        for (size_t i = 0; i < shown_next_tokens; ++i)
                            next_tokens.push_back(hint_completions[i].text);
                        return show(std::move(next_tokens), context_size);
                    }
                }
                return LineEditor::Hints{};
            }

            const std::string text = line_editor.getText();
            auto priority = extractIdentifiers(text);
            /// Compute the matches once and cache the full list, so accepting a hint reuses exactly
            /// these words (see the completion callback). `getCompletions` returns the matches in
            /// the same priority order as the hints, so the shown hints are simply its prefix.
            hint_completions = suggest.getCompletions(context, context_size, word_break_characters, priority);
            hint_completions_context = context;
            hint_completions_context_size = context_size;

            LineEditor::Hints hints;
            const size_t shown = std::min(hint_completions.size(), HINTS_MAX_ROWS);
            hints.reserve(shown);
            for (size_t i = 0; i < shown; ++i)
                hints.push_back(hint_completions[i].text);

            return show(std::move(hints), context_size);
        };
        line_editor.setHintCallback(hint_callback);
        /// The suggestion hints are already truncated to `HINTS_MAX_ROWS` above; the row cap only
        /// needs to be wide enough for the untruncated `/`-command list.
        line_editor.setMaxHintRows(static_cast<int>(std::max(HINTS_MAX_ROWS, clientSlashCommands().size())));

        /// The line editor drops its internal hint selection on every action that regenerates the line — any
        /// cursor movement, edit, etc. (see `handle_hints` on `HINT_ACTION::REGENERATE`) — but it
        /// re-invokes the hint callback only when the input *text* changes. So a plain cursor
        /// movement (e.g. Left then Right back to the end) silently clears the line editor's selection while
        /// leaving our mirror stale, making Right/Enter treat a no-longer-selected hint as chosen.
        /// The modify callback runs on every dispatched action, so reset the mirror here to track
        /// the line editor; the hint-navigation keys re-set it *after* invoking, so a real navigation stays.
        line_editor.setModifyCallback([this] (std::string &, int &) { hint_selection = -1; });

        /// A pasted query is also a whole new line displayed at once, so it does not pop hints
        /// either (the line editor's default binding for the paste marker just invokes the same action;
        /// the action reads the whole paste, so the buffer holds the pasted text afterwards).
        line_editor.bindKey(LineEditor::Key::PASTE_START, [this](UInt32 code)
        {
            suppress_hints_once = true;
            auto result = line_editor.invoke(LineEditor::Action::BracketedPaste, code);
            /// The paste action fills the buffer directly, without invalidating the line editor's hint
            /// cache, which is keyed by the buffer text and lives across prompts. Pasting the
            /// exact text that carried a visible hint on an earlier prompt would therefore
            /// redisplay the cached hints without ever asking our hint callback, and the
            /// suppression below would have nothing to suppress. Re-setting the state is what
            /// invalidates that cache (see openEditor).
            line_editor.invalidateHints();
            suppressHintsForDisplayedLine();
            return result;
        });
    }

    /// By default C-p/C-n bound to COMPLETE_NEXT/COMPLETE_PREV,
    /// bind C-p/C-n to history-previous/history-next like readline.
    line_editor.bindKey(LineEditor::Key::control('N'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryNext, code); });
    line_editor.bindKey(LineEditor::Key::control('P'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryPrevious, code); });
    /// The rest of the line editor's default history recalls are routed through historyNavigate as well,
    /// so that a recalled AI question (stored with a `? ` prefix) switches into AI-chat mode and
    /// the displayed line does not pop the as-you-type hints. The uppercase M-P/M-N are re-bound
    /// to completion below, so only the lowercase pair keeps the common-prefix search.
    line_editor.bindKey(LineEditor::Key::meta(LineEditor::Key::UP), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryPrevious, code); });
    line_editor.bindKey(LineEditor::Key::meta(LineEditor::Key::DOWN), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryNext, code); });
    line_editor.bindKey(LineEditor::Key::meta('p'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryCommonPrefixSearch, code); });
    line_editor.bindKey(LineEditor::Key::meta('n'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryCommonPrefixSearch, code); });
    line_editor.bindKey(LineEditor::Key::meta('<'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryFirst, code); });
    line_editor.bindKey(LineEditor::Key::PAGE_UP, [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryFirst, code); });
    line_editor.bindKey(LineEditor::Key::meta('>'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryLast, code); });
    line_editor.bindKey(LineEditor::Key::PAGE_DOWN, [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryLast, code); });
    line_editor.bindKey(LineEditor::Key::control('G'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryRestoreCurrent, code); });
    line_editor.bindKey(LineEditor::Key::meta('g'), [this](UInt32 code) { return historyNavigate(LineEditor::Action::HistoryRestore, code); });

    /// Bind a shortcut that does not edit the text. With `--vim`, the line editor dispatches only through
    /// the keymap of the current mode, so the shortcut is bound in the vim normal mode as well.
    auto bind_non_editing_key = [this, vim_mode = options.vim](UInt32 key, LineEditor::KeyHandler handler)
    {
        line_editor.bindKey(key, handler);
        if (!vim_mode)
            return;
        line_editor.bindKey(
            key,
            [this, handler](UInt32 code)
            {
                resetVim();
                LineEditor::ActionResult ret = handler(code);
                /// Stay in normal mode with the cursor on a character of the (possibly recalled) line.
                if (ret == LineEditor::ActionResult::Continue)
                {
                    line_editor.setEditingMode(MODE_NORMAL);
                    withVimState([this](int & pos, LineEditor::Text & text) { resetVim(&pos, &text); });
                }
                return ret;
            },
            MODE_NORMAL);
    };

    bind_non_editing_key(LineEditor::Key::control('R'), [this](UInt32 code) { return historySearch(LineEditor::Action::HistoryIncrementalSearch, code); });
    bind_non_editing_key(LineEditor::Key::control('S'), [this](UInt32 code) { return historySearch(LineEditor::Action::HistoryIncrementalSearch, code); });
    bind_non_editing_key(LineEditor::Key::meta('r'), [this](UInt32 code) { return historySearch(LineEditor::Action::HistorySeededIncrementalSearch, code); });

    /// We don't want the default, "suspend" behavior, it confuses people.
    /// In the embedded mode, it would stop the whole server process with `SIGSTOP`.
    if (options.ignore_shell_suspend || options.embedded_mode)
        line_editor.bindKey(LineEditor::Key::control('Z'), [this](UInt32 code) { return line_editor.invoke(LineEditor::Action::InsertCharacter, code); });

    auto commit_action = [this](UInt32 code)
    {
        /// When the user has navigated to a hint, Enter accepts it (like Tab and Right) instead
        /// of running the query / inserting a newline. Only an explicitly selected hint is
        /// accepted (not a single ghost shown while typing), so Enter keeps running the query in
        /// the normal "type a command and press Enter" flow.
        if (hintPopupActive() && hint_selection >= 0)
            return line_editor.invoke(LineEditor::Action::CompleteLine, code);
        /// AI chat is natural-language input, not SQL. In particular, it has no meaningful SQL
        /// delimiter, so multiline mode must not turn Enter into a literal newline. A paste in
        /// progress (see below) is still folded, so a pasted multi-line question is sent whole.
        if (ai_mode || isAIChatLine(line_editor.getText()))
            return line_editor.invoke(hasInputData() ? LineEditor::Action::NewLine : LineEditor::Action::CommitLine, code);
        /// If we allow multiline and there is already something in the input, start a newline.
        /// Also, when bytes are still queued in the TTY (paste in progress without bracketed
        /// paste support), fold the embedded newline into the same edit buffer instead of
        /// committing a partial query and switching to the continuation prompt. This way the
        /// whole paste lives in a single edit buffer and arrow keys navigate across it.
        /// The paste case does not depend on the highlighter: the `NEW_LINE` action only inserts
        /// a newline into the edit buffer and does not use the lexer, so the paste stays under a
        /// single prompt even with `--highlight 0`. The explicit `--multiline` continuation still
        /// requires the highlighter, preserving the previous behavior.
        if (!last_is_delimiter && ((highlighter && multiline) || hasInputData()))
            return line_editor.invoke(LineEditor::Action::NewLine, code);

        /// In single-line mode, if the current input is an incomplete query (the
        /// parser reached the end of input still expecting more tokens), insert a
        /// newline and keep editing within the same prompt instead of committing
        /// an incomplete query. This mirrors pressing Alt+Enter: the whole query
        /// stays under one prompt, so arrow keys navigate across all of its lines.
        /// A trailing delimiter (e.g. `;`) still forces submission, which is how
        /// the user submits a query that is intentionally incomplete to see the
        /// syntax error.
        ///
        /// The delimiter is judged by the probe on the edit buffer itself rather
        /// than by `last_is_delimiter`: that flag is set by the highlighter, which
        /// runs only when the line is redrawn, so for quickly arriving input (a paste,
        /// or an `expect` script) it may describe an earlier prefix of the buffer.
        /// Nor is the delimiter matched on the raw text here: whether a trailing `;`
        /// terminates the statement depends on its dialect, e.g. in
        /// `SET dialect = 'logsql'; error and #keep ;` it is inside a LogsQL comment,
        /// and only the probe knows that dialect.
        if (!multiline && query_needs_continuation)
        {
            const std::string text = line_editor.getText();

            /// Do not preempt the explicit trailing line-extender (e.g. `\`):
            /// let `readLine` commit and strip it as before. `readLine` checks the
            /// extender on the right-trimmed line, so mirror that here.
            std::string_view trimmed = text;
            if (size_t last = trimmed.find_last_not_of(" \t\v\f\r\n"); last != std::string_view::npos)
                trimmed = trimmed.substr(0, last + 1);
            else
                trimmed = {};

            bool ends_with_extender = false;
            for (const char * extender : extenders)
            {
                if (trimmed.ends_with(extender))
                {
                    ends_with_extender = true;
                    break;
                }
            }

            /// After an explicit line-extender, the earlier lines of the query are held by
            /// `readLine` in `pending_line`, and this buffer only continues them. Probe the
            /// whole query, exactly as `readLine` is going to assemble it: the buffer alone
            /// would be judged without its beginning, and possibly as the wrong dialect, e.g.
            /// `print` after `SET dialect = 'kusto'; \` is an unfinished Kusto statement.
            /// An empty buffer is left alone: it ends the query, as before.
            if (!ends_with_extender && !trimmed.empty())
            {
                std::string query;
                if (!pending_line.empty())
                {
                    query = pending_line;
                    query += '\n';
                }
                query += text;
                if (query_needs_continuation(query))
                    return line_editor.invoke(LineEditor::Action::NewLine, code);
            }
        }

        last_is_delimiter = false;
        return line_editor.invoke(LineEditor::Action::CommitLine, code);
    };
    /// bind C-j to ENTER action.
    line_editor.bindKey(LineEditor::Key::control('J'), commit_action);
    line_editor.bindKey(LineEditor::Key::ENTER, commit_action);

    /// By default COMPLETE_NEXT/COMPLETE_PREV was bound to C-p/C-n, re-bind
    /// to M-P/M-N (that was used for HISTORY_COMMON_PREFIX_SEARCH before, but
    /// it also bound to M-p/M-n).
    line_editor.bindKey(LineEditor::Key::meta('N'), [this](UInt32 code) { return line_editor.invoke(LineEditor::Action::CompleteNext, code); });
    line_editor.bindKey(LineEditor::Key::meta('P'), [this](UInt32 code) { return line_editor.invoke(LineEditor::Action::CompletePrevious, code); });
    /// By default M-BACKSPACE is KILL_TO_WHITESPACE_ON_LEFT, while in readline it is backward-kill-word
    line_editor.bindKey(LineEditor::Key::meta(LineEditor::Key::BACKSPACE), [this](UInt32 code) { return line_editor.invoke(LineEditor::Action::KillToBeginningOfWord, code); });
    /// By default C-w is KILL_TO_BEGINING_OF_WORD, while in readline it is unix-word-rubout
    line_editor.bindKey(LineEditor::Key::control('W'), [this](UInt32 code) { return line_editor.invoke(LineEditor::Action::KillToWhitespaceOnLeft, code); });

    /// When the as-you-type hints are shown, let the arrow keys drive them like the Web UI
    /// completion popup: Down steps into / advances the hint list, Up moves back through it, and
    /// Tab/Right/Enter accept the chosen hint. Up only navigates the hints once one is selected;
    /// before that Up keeps recalling command history, so the hints never shadow it. Right and
    /// Enter act only on a chosen hint and never pop the old-style completion list (only Tab does
    /// that). Outside the popup these keys behave normally. Ctrl-Up/Ctrl-Down (the line editor's defaults)
    /// are rebound to the same logic so the selection stays in sync. Note: Esc cannot be used to
    /// dismiss the hints, because the line editor reads a lone Esc by blocking for the next
    /// byte (there is no escape-key timeout unless `setEscapeDelay` sets one); the Up-to-history
    /// behavior above covers getting back to history instead.
    if (options.enable_hints && highlighter)
    {
        /// Down advances the selection (and steps into the list); these mirror the line editor's internal
        /// wrap (past the last hint -> nothing selected -> first hint) so we know which hint, if
        /// any, is currently chosen.
        /// `line_editor.invoke` runs the modify callback, which resets `hint_selection`, so compute the new
        /// selection from the current one *before* invoking and re-apply it *after* — this keeps
        /// our mirror equal to the line editor's internal selection (which the same action advances).
        auto hint_next = [this](UInt32 code)
        {
            if (hintPopupActive())
            {
                const int next = (hint_selection + 1 >= hint_count) ? -1 : hint_selection + 1;
                auto result = line_editor.invoke(LineEditor::Action::HintNext, code);
                hint_selection = next;
                return result;
            }
            return historyNavigate(LineEditor::Action::LineNext, code);
        };
        /// Up navigates the hints only once a hint is selected; before that it keeps recalling
        /// command history, so the hints do not shadow it.
        auto hint_previous = [this](UInt32 code)
        {
            if (hintPopupActive() && hint_selection >= 0)
            {
                const int next = hint_selection - 1; /// from the first hint this deselects; next Up recalls history
                auto result = line_editor.invoke(LineEditor::Action::HintPrevious, code);
                hint_selection = next;
                return result;
            }
            return historyNavigate(LineEditor::Action::LinePrevious, code);
        };
        line_editor.bindKey(LineEditor::Key::DOWN, hint_next);
        line_editor.bindKey(LineEditor::Key::UP, hint_previous);
        /// Ctrl-Up/Ctrl-Down explicitly drive the hints (Ctrl-Up also enters the list from the end).
        line_editor.bindKey(LineEditor::Key::control(LineEditor::Key::DOWN), hint_next);
        line_editor.bindKey(LineEditor::Key::control(LineEditor::Key::UP), [this](UInt32 code)
        {
            if (hintPopupActive())
            {
                const int next = (hint_selection - 1 < -1) ? hint_count - 1 : hint_selection - 1;
                auto result = line_editor.invoke(LineEditor::Action::HintPrevious, code);
                hint_selection = next;
                return result;
            }
            return historyNavigate(LineEditor::Action::LinePrevious, code);
        });

        /// Right accepts the chosen hint (the single one shown, or the one selected by navigating);
        /// it never triggers the old-style completion list. Otherwise it just moves the cursor.
        line_editor.bindKey(LineEditor::Key::RIGHT, [this](UInt32 code)
        {
            if (acceptAILoginHint())
                return LineEditor::ActionResult::Continue;
            if (hintChosen())
                return line_editor.invoke(LineEditor::Action::CompleteLine, code);
            return line_editor.invoke(LineEditor::Action::MoveCursorRight, code);
        });

        /// Tab accepts the `login` hint of the AI-chat mode as well. It is not left to the
        /// completion of the line editor: on an empty line Tab does not complete (`setCompleteOnEmpty`),
        /// and the AI-chat mode has no completion source to ask.
        if (ai_login_hint_pending)
        {
            line_editor.bindKey(LineEditor::Key::TAB, [this](UInt32 code)
            {
                if (acceptAILoginHint())
                    return LineEditor::ActionResult::Continue;
                return line_editor.invoke(LineEditor::Action::CompleteLine, code);
            });
        }
    }
    else
    {
        /// Without the hint machinery, Up/Down keep their default history navigation, but still
        /// switch AI-chat mode to match the recalled entry.
        line_editor.bindKey(LineEditor::Key::UP, [this](UInt32 code) { return historyNavigate(LineEditor::Action::LinePrevious, code); });
        line_editor.bindKey(LineEditor::Key::DOWN, [this](UInt32 code) { return historyNavigate(LineEditor::Action::LineNext, code); });
    }

    /// We don't want to allow opening EDITOR in the embedded mode.
    /// On Windows `openEditor` cannot start the editor (see `executeCommand`), so the shortcuts are not bound at all.
#if !defined(OS_WINDOWS)
    if (!options.embedded_mode)
    {
        line_editor.bindKey(LineEditor::Key::meta('E'), [this](UInt32) { openEditor(/*format_query=*/ false); return LineEditor::ActionResult::Continue; });
        line_editor.bindKey(LineEditor::Key::meta('F'), [this](UInt32) { openEditor(/*format_query=*/ true); return LineEditor::ActionResult::Continue; });
    }
#endif

    /// readline insert-comment
    auto insert_comment_action = [this](UInt32 code)
    {
        const std::string line = line_editor.getText();

        std::string commented_line;
        if (line.contains('\n'))
        {
            /// If query has multiple lines, multiline comment is used over
            /// commenting each line separately for easier uncomment (though
            /// with invoking editor it is simpler to uncomment multiple lines)
            ///
            /// Note, that using multiline comment is OK even with nested
            /// comments, since nested comments are supported.
            commented_line = fmt::format("/* {} */", line);
        }
        else
        {
            // In a simplest case use simple comment.
            commented_line = fmt::format("-- {}", line);
        }
        line_editor.setText(commented_line, static_cast<int>(commented_line.size()));

        return line_editor.invoke(LineEditor::Action::CommitLine, code);
    };
    bind_non_editing_key(LineEditor::Key::meta('#'), insert_comment_action);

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
    line_editor.bindKey('?', [this](UInt32 code)
    {
        if (enable_ai_chat && !ai_mode && !reading_continuation_line && line_editor.getCodePoints().empty())
        {
            ai_mode = true;
            if (ai_login_hint_pending)
            {
                ai_login_hint_pending = false;
                ai_login_hint_active = true;
                /// The line stays empty, and the line editor asks for the hints of a line only when its
                /// text changes. Setting the state again makes it ask, so the repaint of the new
                /// prompt shows the hint.
                line_editor.invalidateHints();
            }
            line_editor.setPrompt(aiModePrompt());
            return LineEditor::ActionResult::Continue;
        }
        return line_editor.invoke(LineEditor::Action::InsertCharacter, code);
    });
#endif

    /// Backspace on the empty `:?` line leaves AI chat mode and restores the SQL prompt; a
    /// backspace with text present deletes a character as usual.
    line_editor.bindKey(LineEditor::Key::BACKSPACE, [this](UInt32 code)
    {
        if (ai_mode && !reading_continuation_line && line_editor.getCodePoints().empty())
        {
            ai_mode = false;
            if (ai_login_hint_active)
            {
                ai_login_hint_active = false;
                /// Ask for the hints of the empty line again (see the binding of `?`): the one
                /// of the AI-chat mode must not stay on the SQL prompt.
                line_editor.invalidateHints();
            }
            line_editor.setPrompt(sql_prompt);
            return LineEditor::ActionResult::Continue;
        }
        return line_editor.invoke(LineEditor::Action::DeleteCharacterLeftOfCursor, code);
    });

    char key_fuzzy = 'R';
    char key_regular = 'T';
    if (options.interactive_history_legacy_keymap)
        std::swap(key_fuzzy, key_regular);

#if !defined(OS_WINDOWS)
    /// The picker reads the terminal as a stream of bytes with escape sequences and expects it in raw mode.
    /// The Windows console is read as input records instead, so there Ctrl-R stays the incremental search of the line editor.
    if (!options.embedded_mode)
    {
        auto interactive_history_search = [this, key_regular, out_fd = options.out_fd](UInt32 code)
        {
            const std::vector<std::string> words = line_editor.getHistoryLines();

            std::string current_query(line_editor.getText());
            const int cursor_position = line_editor.getCursorPosition();
            std::string new_query;
            /// Keep the input visible and open the picker below its end.
            line_editor.setText(current_query, std::numeric_limits<int>::max());
            suppress_hints_once = true;
            line_editor.invoke(LineEditor::Action::ClearSelf, code);
            line_editor.invoke(LineEditor::Action::Repaint, code);
            try
            {
                new_query = DB::pickFromHistory(in_fd, out_fd, current_query, words);
            }
            catch (const std::exception & e)
            {
                line_editor.print(fmt::format("\nHistory search failed: {} (consider using Ctrl-{} for a regular non-fuzzy reverse search)\n", e.what(), key_regular));
                /// Draw the prompt below the message.
                line_editor.invoke(LineEditor::Action::Repaint, code);
            }

            const bool selected_query = !new_query.empty();
            if (selected_query)
            {
                /// The picked query is a whole new line displayed at once - do not pop hints on it
                /// (see historyNavigate).
                suppress_hints_once = true;
                line_editor.setText(new_query, static_cast<int>(new_query.size()));
                /// The picked entry may be an AI question stored with a `? ` prefix - switch the
                /// mode to match it (and strip the prefix), like the history navigation does.
                syncModeFromHistory();
            }
            else
            {
                /// Nothing picked: the cursor goes back to where it was.
                line_editor.setText(current_query, cursor_position);
            }

            if (bracketed_paste_enabled)
                enableBracketedPaste();

            line_editor.invoke(LineEditor::Action::ClearSelf, code);
            auto result = line_editor.invoke(LineEditor::Action::Repaint, code);
            if (selected_query)
                suppressHintsForDisplayedLine();
            return result;
        };

        bind_non_editing_key(LineEditor::Key::control(key_fuzzy), interactive_history_search);
    }
#endif

    /// Rebind regular incremental search.
    ///
    /// NOTE: C-T by default this is a binding to swap adjustent chars
    /// (TRANSPOSE_CHARACTERS), but for SQL it sounds pretty useless.
    bind_non_editing_key(LineEditor::Key::control(key_regular), [this](UInt32)
    {
        /// Reverse search is detected by C-R.
        uint32_t reverse_search = LineEditor::Key::control('R');
        return historySearch(LineEditor::Action::HistoryIncrementalSearch, reverse_search);
    });

    /// Change cursor style for overwrite mode to blinking (see console_codes(5))
    line_editor.bindKey(LineEditor::Key::INSERT, [this](UInt32)
    {
        overwrite_mode = !overwrite_mode;
        if (overwrite_mode)
            line_editor.print("\033[5 q");
        else
            line_editor.print("\033[0 q");
        return line_editor.invoke(LineEditor::Action::ToggleOverwriteMode, 0);
    });

    if (options.vim)
    {
        vim = true;
        line_editor.setEscapeDelay(10);
        /// We don't want to allow opening EDITOR in the embedded mode.
        setupVimKeybindings(/* allow_editor= */ !options.embedded_mode);
    }
}

bool LineReader::isCursorAtEndOfInput()
{
    return line_editor.getCursorPosition() >= static_cast<int>(line_editor.getCodePoints().size());
}

bool LineReader::hintPopupActive()
{
    /// Treat Up/Down as hint navigation only where the hints are actually shown — at the end of
    /// the input. Hints are shown only at the end of the buffer (including the last line of a
    /// multi-line query), so elsewhere this returns false and Up/Down keep moving between lines
    /// and through history.
    ///
    /// The hints must also be the hints of the text as it is now. They are computed when the line
    /// is drawn, which does not happen between the keys of one burst (a paste, a slow connection,
    /// a script): after `SELECT toTypeNam` with its single hint, the text `e(1), ` and Right that
    /// arrive together would otherwise make Right accept a hint that is not there, that is, ask
    /// for the completions of an empty word, which are all the words there are.
    return hints_visible && isCursorAtEndOfInput() && line_editor.getText() == hint_state_text;
}

bool LineReader::hintChosen()
{
    /// A hint is "chosen" when there is a single hint shown (the ghost) or the user has selected
    /// one by navigating. In both cases accepting it inserts text rather than popping the
    /// old-style completion list.
    return hintPopupActive() && (hint_selection >= 0 || hint_count == 1);
}

bool LineReader::updateAILoginHint()
{
    if (!ai_login_hint_active)
        return false;

    const std::string text = line_editor.getText();
    if (!ai_mode || reading_continuation_line || !AI_LOGIN_COMMAND.starts_with(text))
    {
        ai_login_hint_active = false;
        return false;
    }

    /// The whole command needs no hint, but deleting a character of it brings the hint back.
    return text.size() < AI_LOGIN_COMMAND.size() && isCursorAtEndOfInput();
}

bool LineReader::acceptAILoginHint()
{
    if (!ai_login_hint_active || !hintPopupActive() || !updateAILoginHint())
        return false;

    line_editor.setText(AI_LOGIN_COMMAND, static_cast<int>(AI_LOGIN_COMMAND.size()));
    return true;
}

LineReader::~LineReader()
{
    /// The message is formatted, which allocates memory and can throw. A destructor is implicitly `noexcept`,
    /// so letting anything escape from here would `std::terminate` the whole process.
    try
    {
        if (history_file_fd >= 0 && close(history_file_fd))
            line_editor.print(fmt::format("Close of history file failed: {}\n", errnoToString()));

        /// Reset cursor blinking
        if (overwrite_mode)
            line_editor.print("\033[0 q");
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

std::string LineReader::aiModePrompt() const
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

void LineReader::restoreHistoryPrefix()
{
    /// Before a history move, put the current AI-mode line back into its stored `? `-prefixed
    /// form, so the line editor saves the scratch of the current entry with the prefix and a later revisit
    /// still recognizes it as an AI entry (the line editor saves the edit buffer as the entry's scratch on
    /// move). No-op in SQL mode or when the prefix is already present, and on a continuation line,
    /// where `syncModeFromHistory` does not take it off again.
    if (!ai_mode || reading_continuation_line)
        return;
    const std::string text = line_editor.getText();
    if (text.starts_with("? "))
        return;
    line_editor.setText("? " + text, shiftedCursor(line_editor.getCursorPosition(), 2));
}

void LineReader::syncModeFromHistory()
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

    const std::string text = line_editor.getText();
    /// AI questions are stored in history with a `? ` prefix (see addToHistory).
    const bool is_ai_entry = text.starts_with("? ");

    if (is_ai_entry)
    {
        if (!ai_mode)
        {
            ai_mode = true;
            line_editor.setPrompt(aiModePrompt());
        }
        /// Show the question itself (without the storage prefix) as the editable line.
        line_editor.setText(text.substr(2), shiftedCursor(line_editor.getCursorPosition(), -2));
    }
    else if (ai_mode)
    {
        ai_mode = false;
        line_editor.setPrompt(sql_prompt);
    }
#endif
}

LineEditor::ActionResult LineReader::historyNavigate(LineEditor::Action action, UInt32 code)
{
    /// Up and Down inside a multiline text only move the cursor: no entry is recalled, so the stored
    /// `? ` prefix has nothing to do. Adding it around the move would also shift the first line by
    /// two columns, which the line editor takes into account when it maps the column between the lines.
    if (lineMoveStaysInText(line_editor.getCodePoints(), line_editor.getCursorPosition(), action))
        return line_editor.invoke(action, code);

    restoreHistoryPrefix();
    /// The recalled entry is displayed (and its hints regenerated) inside the action, so the
    /// suppression must be armed before it; the pin below keeps later regenerations of the
    /// recalled text hintless (the refresh inside the action may be throttled and replayed after
    /// this returns) and is cleared by the first edit.
    suppress_hints_once = true;
    auto result = line_editor.invoke(action, code);
    /// Read before the mode sync below, which sets the state and says nothing about the move.
    const bool recalled = line_editor.historyRecalled();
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

LineEditor::ActionResult LineReader::historySearch(LineEditor::Action action, UInt32 code)
{
    /// A history search displays the entry it selects exactly like a history move does, and the
    /// entry can be an AI question stored with a `? ` prefix, so it gets the same treatment.
    return historyNavigate(action, code);
}

void LineReader::suppressHintsForDisplayedLine()
{
    suppress_hints_once = false;
    suppress_hints_for_text = line_editor.getText();
}

LineReader::InputStatus LineReader::readOneLine(const String & prompt)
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

    switch (line_editor.readLine(ai_mode ? aiModePrompt() : prompt, input))
    {
        case LineEditor::InputResult::Line:
            break;
        case LineEditor::InputResult::Aborted:
            return RESET_LINE;
        case LineEditor::InputResult::EndOfInput:
            return ABORT;
        case LineEditor::InputResult::TerminalLost:
            return INPUT_LOST;
    }

    trimTrailingWhitespace(input);
    return INPUT_LINE;
}

void LineReader::addToHistory(const String & line)
{
    /// In AI-chat mode, store the entry with a `? ` prefix so it is distinguishable in the
    /// history file and recalled back into AI mode by syncModeFromHistory.
    appendHistoryEntry(ai_mode ? ("? " + line) : line, /*is_sql=*/ !ai_mode);
}

void LineReader::addQueryToHistory(const String & query)
{
    /// A query of the AI agent is SQL, so it is stored like a typed query - without the `? `
    /// prefix of the AI questions, even though the reader is in AI mode while the agent works.
    appendHistoryEntry(AIAgentDisplay::sanitizeForTerminal(query), /*is_sql=*/ true);
}

void LineReader::appendHistoryEntry(const String & entry, bool is_sql)
{
    /// Several clients can use the same history file: saving the history merges the entries of the file
    /// with the new ones and writes the file anew, and loading reads it, so both are done under a lock.
    /// Without the lock the file is neither read nor written: another client can be writing it at the same moment.
    bool locked = false;
    if (history_file_fd >= 0)
    {
        int res = 0;
        do
        {
            res = DB::platformLockFileExclusive(history_file_fd, /*blocking*/ true);
        } while (res == -1 && errno == EINTR);

        if (res == 0)
            locked = true;
        else
            line_editor.print(fmt::format("Lock of history file failed: {}. The history file is not updated.\n", errnoToString()));
    }

    line_editor.historyAdd(entry);

    /// Remember identifiers from the committed query so they are prioritized in later
    /// completions/hints this session (the "previously used" tier). AI questions are natural
    /// language, not SQL, so they are not added.
    if (is_sql)
        suggest.addUsedWords(extractIdentifiers(entry));

    /// Flush changes to the disk. A query that is not saved into the history is not a reason to stop.
    if (locked)
    {
        try
        {
            line_editor.historySave(history_file_path);
        }
        catch (...)
        {
            line_editor.print(fmt::format("Saving history failed: {}\n", getCurrentExceptionMessage(/*with_stacktrace=*/ false)));
        }
    }

    if (locked && 0 != DB::platformUnlockFile(history_file_fd))
        line_editor.print(fmt::format("Unlock of history file failed: {}\n", errnoToString()));
}

void LineReader::openEditor(bool format_query)
{
    /// We need to clear till the end of screen *before*, to avoid extra new-line in case of multi-line queries
    line_editor.invoke(LineEditor::Action::ClearSelf, 0);

    try
    {
        String query = line_editor.getText();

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
            line_editor.setText(new_query, static_cast<int>(new_query.size()));
        }
        else
        {
            line_editor.print(fmt::format("Editor {} terminated unsuccessfully: {}\n", backQuoteIfNeed(editor), editor_exit_code));
        }
    }
    catch (const std::exception & e)
    {
        line_editor.print("\n");
        line_editor.print(e.what());
        line_editor.print("\n");
    }

    /// The repaint below displays the whole buffer at once on every return path - the edited
    /// query, or the original one brought back when the editor exited unsuccessfully or the
    /// round trip threw. All of them are programmatic displays, so none of them may pop hints
    /// (see historyNavigate); otherwise the hints left over from before the editor was opened
    /// would stay live and the next Down would navigate them instead of the history.
    /// The line editor caches the hints by the buffer text, which is unchanged unless the edited query was
    /// accepted, so re-setting the state is what makes it ask the hint callback again (and get an
    /// empty list) instead of redisplaying the stale cached ones.
    line_editor.invalidateHints();
    suppress_hints_once = true;
    line_editor.invoke(LineEditor::Action::ClearSelf, 0);
    line_editor.invoke(LineEditor::Action::Repaint, 0);
    suppressHintsForDisplayedLine();

    if (bracketed_paste_enabled)
        enableBracketedPaste();
}

void LineReader::enableBracketedPaste()
{
    bracketed_paste_enabled = true;
    line_editor.enableBracketedPaste();
}

void LineReader::disableBracketedPaste()
{
    bracketed_paste_enabled = false;
    line_editor.disableBracketedPaste();
}

}
