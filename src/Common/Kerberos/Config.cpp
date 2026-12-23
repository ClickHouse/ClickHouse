#include <Common/Kerberos/Config.h>

#include <Common/Kerberos/Types.h>

#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/clickhouseGetEnv.h>
#include <base/errnoToString.h>

#include <algorithm>
#include <filesystem>
#include <limits>

#include <fcntl.h>
#include <pwd.h>
#include <sys/stat.h>
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace Kerberos
{

namespace
{

constexpr Int64 max_int32 = std::numeric_limits<Int32>::max();
constexpr Int64 min_int32 = std::numeric_limits<Int32>::min();

bool isSpace(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r';
}

bool isDigit(char c)
{
    return c >= '0' && c <= '9';
}

bool isAlphanumeric(char c)
{
    return isDigit(c) || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

char toLower(char c)
{
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c;
}

bool equalsIgnoreCase(std::string_view left, std::string_view right)
{
    if (left.size() != right.size())
        return false;
    for (size_t i = 0; i < left.size(); ++i)
    {
        if (toLower(left[i]) != toLower(right[i]))
            return false;
    }
    return true;
}

std::string_view skipBlanks(std::string_view text)
{
    while (!text.empty() && isSpace(text.front()))
        text.remove_prefix(1);
    return text;
}

std::string_view stripLineEnd(std::string_view text)
{
    while (!text.empty() && (text.back() == '\n' || text.back() == '\r'))
        text.remove_suffix(1);
    return text;
}

std::string_view stripTrailingBlanks(std::string_view text)
{
    while (!text.empty() && isSpace(text.back()))
        text.remove_suffix(1);
    return text;
}

/// Token of the grammar of `krb5_string_to_deltat`.
struct DurationToken
{
    enum class Kind
    {
        Number,     /// One or two digits.
        LongNumber, /// Three or more digits.
        Minus,
        Colon,
        Day,
        Hour,
        Minute,
        Second,
        Space,
        End,
    };

    Kind kind = Kind::End;
    Int64 value = 0;
};

/// The grammar of MIT (`x-deltat.y`) with its overflow checks, as a recursive descent parser without backtracking
/// beyond one token of lookahead after a number.
class DurationParser
{
public:
    explicit DurationParser(std::string_view text_) : text(text_) {}

    Int64 parse()
    {
        lex();
        Int64 result = parseDuration();
        if (tokens[position].kind != DurationToken::Kind::End)
            fail();
        return result;
    }

private:
    using Kind = DurationToken::Kind;

    static constexpr Int64 day = 24 * 3600;
    static constexpr Int64 hour = 3600;

    std::string_view text;
    VectorWithMemoryTracking<DurationToken> tokens;
    size_t position = 0;

    [[noreturn]] void fail() const
    {
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid duration '{}' in the Kerberos configuration", text);
    }

    void lex()
    {
        size_t i = 0;
        while (i < text.size())
        {
            const char c = text[i];
            DurationToken token;
            if (c == '-')
                token.kind = Kind::Minus;
            else if (c == ':')
                token.kind = Kind::Colon;
            else if (c == 'd')
                token.kind = Kind::Day;
            else if (c == 'h')
                token.kind = Kind::Hour;
            else if (c == 'm')
                token.kind = Kind::Minute;
            else if (c == 's')
                token.kind = Kind::Second;
            else if (isDigit(c))
            {
                size_t digits = 0;
                Int64 value = 0;
                while (i + digits < text.size() && isDigit(text[i + digits]))
                {
                    value = value * 10 + (text[i + digits] - '0');
                    if (value > max_int32)
                        fail();
                    ++digits;
                }
                token.kind = digits > 2 ? Kind::LongNumber : Kind::Number;
                token.value = value;
                tokens.push_back(token);
                i += digits;
                continue;
            }
            else if (c == ' ' || c == '\t' || c == '\n')
            {
                while (i < text.size() && isSpace(text[i]))
                    ++i;
                token.kind = Kind::Space;
                tokens.push_back(token);
                continue;
            }
            else
                fail();
            tokens.push_back(token);
            ++i;
        }
        tokens.push_back({Kind::End, 0});
    }

    bool accept(Kind kind)
    {
        if (tokens[position].kind != kind)
            return false;
        ++position;
        return true;
    }

    /// `[space] [-] number`
    std::optional<Int64> parseSpaceNumber()
    {
        size_t current = position;
        if (tokens[current].kind == Kind::Space)
            ++current;
        bool negative = false;
        if (tokens[current].kind == Kind::Minus)
        {
            negative = true;
            ++current;
        }
        if (tokens[current].kind != Kind::Number && tokens[current].kind != Kind::LongNumber)
            return std::nullopt;
        position = current + 1;
        return negative ? -tokens[current].value : tokens[current].value;
    }

    Int64 sum(Int64 left, Int64 right) const
    {
        Int64 result = left + right;
        if (result > max_int32 || result < min_int32)
            fail();
        return result;
    }

    void checkRange(Int64 value, Int64 unit) const
    {
        if (value > max_int32 / unit || value < min_int32 / unit)
            fail();
    }

    Int64 combine(Int64 days, Int64 hours, Int64 minutes, Int64 seconds) const
    {
        checkRange(days, day);
        checkRange(hours, hour);
        checkRange(minutes, 60);
        Int64 result = days * day;
        result = sum(result, hours * hour);
        result = sum(result, minutes * 60);
        return sum(result, seconds);
    }

    /// `[space] | [space] number 's'`
    Int64 parseOptionalSeconds()
    {
        size_t saved = position;
        if (auto number = parseSpaceNumber(); number && accept(Kind::Second))
            return *number;
        position = saved;
        accept(Kind::Space);
        return 0;
    }

    /// `seconds | number 'm' seconds`
    Int64 parseOptionalMinutes()
    {
        size_t saved = position;
        if (auto number = parseSpaceNumber(); number && accept(Kind::Minute))
        {
            checkRange(*number, 60);
            return sum(*number * 60, parseOptionalSeconds());
        }
        position = saved;
        return parseOptionalSeconds();
    }

    /// `minutes | number 'h' minutes`
    Int64 parseOptionalHours()
    {
        size_t saved = position;
        if (auto number = parseSpaceNumber(); number && accept(Kind::Hour))
        {
            checkRange(*number, hour);
            return sum(*number * hour, parseOptionalMinutes());
        }
        position = saved;
        return parseOptionalMinutes();
    }

    Int64 expectNumber()
    {
        if (tokens[position].kind != Kind::Number)
            fail();
        return tokens[position++].value;
    }

    Int64 parseDuration()
    {
        auto first = parseSpaceNumber();
        if (!first)
            fail();

        if (accept(Kind::Day))
            return combine(*first, 0, 0, parseOptionalHours());
        if (accept(Kind::Hour))
            return combine(0, *first, 0, parseOptionalMinutes());
        if (accept(Kind::Minute))
            return combine(0, 0, *first, parseOptionalSeconds());
        if (accept(Kind::Second))
            return combine(0, 0, 0, *first);
        if (accept(Kind::Minus))
        {
            /// days-hours:minutes:seconds
            Int64 hours = expectNumber();
            if (!accept(Kind::Colon))
                fail();
            Int64 minutes = expectNumber();
            if (!accept(Kind::Colon))
                fail();
            Int64 seconds = expectNumber();
            return combine(*first, hours, minutes, seconds);
        }
        if (accept(Kind::Colon))
        {
            /// hours:minutes[:seconds]
            Int64 minutes = expectNumber();
            Int64 seconds = 0;
            if (accept(Kind::Colon))
                seconds = expectNumber();
            return combine(0, *first, minutes, seconds);
        }
        return combine(0, 0, 0, *first);
    }
};

enum class ReadResult
{
    Ok,
    Missing,
    NoAccess,
    /// A directory, which is not read; only a directory of the list of files is loaded, as with `includedir`.
    Directory,
};

/// What was read so far, to cap the total work of a load.
struct LoadContext
{
    size_t files = 0;
    size_t bytes = 0;
    /// Entries of `includedir` directories, also those whose names are skipped.
    size_t directory_entries = 0;
};

ReadResult readFile(const String & path, LoadContext & context, String & content)
{
    if (++context.files > Config::max_total_files)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "Too many Kerberos configuration files (more than {}), while reading `{}`",
            Config::max_total_files,
            path);

    /// Non-blocking open, so that a FIFO cannot block us: only regular files and character devices are read.
    /// Character devices are for `KRB5_CONFIG=/dev/null`; a device that never ends stops at `max_file_size`.
    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0)
    {
        int error = errno;
        if (error == ENOENT)
            return ReadResult::Missing;
        if (error == EACCES || error == EPERM)
            return ReadResult::NoAccess;
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot open Kerberos configuration file `{}`: {}", path, errnoToString(error));
    }

    struct FileDescriptor
    {
        int fd;
        ~FileDescriptor() { [[maybe_unused]] int closed = ::close(fd); }
    } guard{fd};

    struct stat file_stat;
    if (::fstat(fd, &file_stat) != 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot stat Kerberos configuration file `{}`: {}", path, errnoToString(errno));
    if (S_ISDIR(file_stat.st_mode))
        return ReadResult::Directory;
    if (!S_ISREG(file_stat.st_mode) && !S_ISCHR(file_stat.st_mode))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos configuration `{}` is not a regular file", path);

    content.clear();
    char buffer[16384];
    while (true)
    {
        ssize_t bytes_read = ::read(fd, buffer, sizeof(buffer));
        if (bytes_read < 0)
        {
            if (errno == EINTR)
                continue;
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot read Kerberos configuration file `{}`: {}", path, errnoToString(errno));
        }
        if (bytes_read == 0)
            break;
        content.append(buffer, static_cast<size_t>(bytes_read));
        if (content.size() > Config::max_file_size)
            throw Exception(
                ErrorCodes::KERBEROS_ERROR, "Kerberos configuration file `{}` is larger than {} bytes", path, Config::max_file_size);
    }

    context.bytes += content.size();
    if (context.bytes > Config::max_total_size)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "Kerberos configuration files are larger than {} bytes in total, while reading `{}`",
            Config::max_total_size,
            path);
    return ReadResult::Ok;
}

/// Names that `includedir` reads: `*.conf`, or only letters, digits, `-` and `_`; no dotfiles.
bool isValidIncludeName(std::string_view name)
{
    if (name.starts_with('.'))
        return false;
    if (name.size() >= 5 && name.ends_with(".conf"))
        return true;
    return std::all_of(name.begin(), name.end(), [](char c) { return isAlphanumeric(c) || c == '-' || c == '_'; });
}

/// The parser of the MIT profile format (`prof_parse.c`). Several files can fill the same tree through `include`.
class Parser
{
public:
    Parser(ConfigNode & root_, LoadContext & context_) : root(root_), context(context_) {}

    void parseText(std::string_view text, const String & source, size_t depth)
    {
        State state;
        size_t line_number = 0;
        while (!text.empty())
        {
            ++line_number;
            size_t end = text.find('\n');
            std::string_view line = text.substr(0, end);
            text = (end == std::string_view::npos) ? std::string_view{} : text.substr(end + 1);

            if (line.size() > Config::max_line_length)
                fail(source, line_number, "the line is too long");
            if (line.find('\0') != std::string_view::npos)
                fail(source, line_number, "the line contains a zero byte");
            parseLine(line, state, source, line_number, depth);
        }

        /// MIT accepts these silently at the end of a file.
        if (state.mode == Mode::GetOpenBrace)
            fail(source, line_number, "`{` expected after a relation without a value");
        if (state.group_level > 1)
            fail(source, line_number, "a subsection is not closed with `}`");
    }

    /// A directory of the list of files, as MIT reads it: its files as `includedir` reads them, with the same limits.
    void parseDirectory(const String & directory) { includeDirectory(directory, directory, 0, 0); }

private:
    enum class Mode
    {
        InitComment,
        StdLine,
        GetOpenBrace,
    };

    struct State
    {
        Mode mode = Mode::InitComment;
        int group_level = 0;
        /// Level of a subsection that was marked final earlier, or 1 for a final section. 0 if nothing is discarded.
        int discard = 0;
        /// The sections from the top level section to the current one.
        VectorWithMemoryTracking<ConfigNode *> stack;
    };

    /// What `addSection` and `addRelation` look up among the children of a node, so that each is a hash lookup.
    struct ChildIndex
    {
        UnorderedMapWithMemoryTracking<String, ConfigNode *> sections;
        /// Names of relations that were marked final.
        UnorderedSetWithMemoryTracking<String> final_relations;
    };

    ConfigNode & root;
    LoadContext & context;
    UnorderedMapWithMemoryTracking<const ConfigNode *, ChildIndex> indexes;

    [[noreturn]] static void fail(const String & source, size_t line_number, std::string_view message)
    {
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid Kerberos configuration, {}:{}: {}", source, line_number, message);
    }

    /// Sections with the same name are merged.
    ConfigNode * addSection(ConfigNode & parent, std::string_view name)
    {
        ChildIndex & index = indexes[&parent];
        String key(name);
        if (auto it = index.sections.find(key); it != index.sections.end())
            return it->second;
        auto node = std::make_unique<ConfigNode>();
        node->name = name;
        ConfigNode * section = node.get();
        parent.children.push_back(std::move(node));
        /// If this throws, the whole load fails, so the index cannot be used out of date.
        index.sections.emplace(std::move(key), section);
        return section;
    }

    /// Drops the relation and returns false if a section or a relation with this name was marked final.
    bool addRelation(ConfigNode & parent, std::string_view name, std::string_view value, bool is_final)
    {
        ChildIndex & index = indexes[&parent];
        String key(name);
        if (index.final_relations.contains(key))
            return false;
        if (auto section = index.sections.find(key); section != index.sections.end() && section->second->is_final)
            return false;
        if (is_final)
            index.final_relations.insert(key);
        auto node = std::make_unique<ConfigNode>();
        node->name = name;
        node->value = value;
        node->is_relation = true;
        node->is_final = is_final;
        parent.children.push_back(std::move(node));
        return true;
    }

    static bool isDirective(std::string_view line, std::string_view directive)
    {
        return line.starts_with(directive) && (line.size() == directive.size() || isSpace(line[directive.size()]));
    }

    void includeFile(const String & path, const String & source, size_t line_number, size_t depth)
    {
        if (depth + 1 > Config::max_include_depth)
            fail(source, line_number, fmt::format("`include` is nested deeper than {} levels, at `{}`", Config::max_include_depth, path));

        String content;
        ReadResult result = readFile(path, context, content);
        if (result == ReadResult::Directory)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos configuration `{}` is not a regular file", path);
        if (result != ReadResult::Ok)
            fail(source, line_number, fmt::format("cannot read the included file `{}`", path));
        parseText(content, path, depth + 1);
    }

    /// As in MIT, a fragment that cannot be read or parsed is an error of the whole configuration.
    void includeDirectory(const String & directory, const String & source, size_t line_number, size_t depth)
    {
        std::error_code error;
        std::filesystem::directory_iterator iterator(directory, error);
        if (error)
            fail(source, line_number, fmt::format("cannot read the directory `{}`: {}", directory, error.message()));

        VectorWithMemoryTracking<String> names;
        for (; iterator != std::filesystem::directory_iterator(); iterator.increment(error))
        {
            if (error)
                break;
            if (++context.directory_entries > Config::max_directory_entries)
                fail(source, line_number, fmt::format("the `includedir` directories have more than {} entries", Config::max_directory_entries));
            String name = iterator->path().filename().string();
            if (!isValidIncludeName(name))
                continue;
            if (names.size() >= Config::max_total_files)
                fail(source, line_number, fmt::format("the directory `{}` has too many files", directory));
            names.push_back(std::move(name));
        }
        if (error)
            fail(source, line_number, fmt::format("cannot read the directory `{}`: {}", directory, error.message()));
        std::sort(names.begin(), names.end());

        for (const auto & name : names)
        {
            String path = directory + "/" + name;
            /// Subdirectories are skipped. Everything else is read, so that an unreadable fragment is an error.
            auto status = std::filesystem::status(path, error);
            if (error)
                fail(source, line_number, fmt::format("cannot stat the included file `{}`: {}", path, error.message()));
            if (std::filesystem::is_directory(status))
                continue;
            includeFile(path, source, line_number, depth);
        }
    }

    void parseLine(std::string_view line, State & state, const String & source, size_t line_number, size_t depth)
    {
        /// The directives are recognised at the beginning of the line in any state, also inside a section.
        if (isDirective(line, "include") || isDirective(line, "includedir"))
        {
            bool is_directory = isDirective(line, "includedir");
            std::string_view path = stripLineEnd(skipBlanks(line.substr(is_directory ? 10 : 7)));
            if (path.empty())
                fail(source, line_number, "the file name of an include is empty");
            if (is_directory)
                includeDirectory(String(path), source, line_number, depth);
            else
                includeFile(String(path), source, line_number, depth);
            return;
        }

        switch (state.mode)
        {
            case Mode::InitComment:
                if (isDirective(line, "module"))
                    fail(source, line_number, "`module` is not supported");
                /// Before the first section only lines that begin with `[` count.
                if (line.empty() || line[0] != '[')
                    return;
                state.mode = Mode::StdLine;
                parseStandardLine(line, state, source, line_number);
                return;
            case Mode::StdLine:
                parseStandardLine(line, state, source, line_number);
                return;
            case Mode::GetOpenBrace:
            {
                std::string_view rest = skipBlanks(line);
                if (rest.empty() || rest[0] != '{')
                    fail(source, line_number, "`{` expected after a relation without a value");
                state.mode = Mode::StdLine;
                return;
            }
        }
    }

    static String parseQuoted(std::string_view text)
    {
        String result;
        for (size_t i = 0; i < text.size() && text[i] != '"'; ++i)
        {
            char c = text[i];
            if (c == '\\' && i + 1 < text.size())
            {
                ++i;
                switch (text[i])
                {
                    case 'n': c = '\n'; break;
                    case 't': c = '\t'; break;
                    case 'b': c = '\b'; break;
                    default: c = text[i]; break;
                }
            }
            result += c;
        }
        return result;
    }

    void parseStandardLine(std::string_view line, State & state, const String & source, size_t line_number)
    {
        std::string_view current = skipBlanks(line);
        if (current.empty() || current[0] == ';' || current[0] == '#')
            return;
        current = stripLineEnd(current);
        if (current.empty())
            return;

        if (current[0] == '[')
        {
            if (state.group_level > 1)
                fail(source, line_number, "a section starts before the subsection is closed with `}`");
            current.remove_prefix(1);
            size_t closing = current.find(']');
            if (closing == std::string_view::npos)
                fail(source, line_number, "`]` expected at the end of a section name");

            ConfigNode * section = addSection(root, current.substr(0, closing));
            state.stack.clear();
            state.stack.push_back(section);
            state.group_level = 1;
            /// A section marked final earlier: discard the values until the next section.
            state.discard = section->is_final ? 1 : 0;

            std::string_view rest = current.substr(closing + 1);
            if (rest.starts_with('*'))
            {
                section->is_final = true;
                rest.remove_prefix(1);
            }
            if (!skipBlanks(rest).empty())
                fail(source, line_number, "unexpected text after the section name");
            return;
        }

        if (current[0] == '}')
        {
            if (state.group_level < 2)
                fail(source, line_number, "`}` without a matching `{`");
            if (current.size() > 1 && current[1] == '*')
                state.stack.back()->is_final = true;
            --state.group_level;
            if (state.group_level < state.discard)
                state.discard = 0;
            if (!state.discard)
                state.stack.pop_back();
            return;
        }

        size_t equals = current.find('=');
        if (equals == std::string_view::npos || equals == 0)
            fail(source, line_number, "a relation `name = value` expected");

        std::string_view tag = current.substr(0, equals);
        size_t tag_end = 0;
        while (tag_end < tag.size() && !isSpace(tag[tag_end]))
            ++tag_end;
        if (!skipBlanks(tag.substr(tag_end)).empty())
            fail(source, line_number, "the name of a relation must not contain blanks");
        tag = tag.substr(0, tag_end);

        std::string_view value_text = skipBlanks(current.substr(equals + 1));
        String value;
        bool is_subsection = false;
        if (value_text.starts_with('"'))
        {
            value = parseQuoted(value_text.substr(1));
        }
        else if (value_text.empty())
        {
            is_subsection = true;
            state.mode = Mode::GetOpenBrace;
        }
        else if (value_text[0] == '{' && skipBlanks(value_text.substr(1)).empty())
        {
            is_subsection = true;
        }
        else
        {
            value = String(stripTrailingBlanks(value_text));
        }

        size_t star = tag.find('*');
        bool is_final = star != std::string_view::npos;
        if (is_final)
            tag = tag.substr(0, star);

        if (is_subsection)
        {
            ++state.group_level;
            if (static_cast<size_t>(state.group_level) > Config::max_nesting)
                fail(source, line_number, fmt::format("subsections are nested deeper than {} levels", Config::max_nesting));
            if (!state.discard)
            {
                ConfigNode * subsection = addSection(*state.stack.back(), tag);
                state.stack.push_back(subsection);
                /// A subsection marked final earlier: discard the values until it ends.
                if (subsection->is_final)
                    state.discard = state.group_level;
                if (is_final)
                    subsection->is_final = true;
            }
            return;
        }

        if (!state.discard)
            addRelation(*state.stack.back(), tag, value, is_final);
    }
};

/// Lowercases, and removes one trailing dot, as `clean_hostname` of MIT does.
String cleanHostname(std::string_view host)
{
    String result(host);
    for (char & c : result)
        c = toLower(c);
    if (!result.empty() && result.back() == '.')
        result.pop_back();
    return result;
}

/// The test of MIT: an IPv4 address (digits and exactly three dots), or anything with a colon.
bool isNumericAddress(std::string_view name)
{
    if (name.find(':') != std::string_view::npos)
        return true;
    size_t dots = 0;
    for (char c : name)
    {
        if (c == '.')
            ++dots;
        else if (!isDigit(c))
            return false;
    }
    return dots == 3;
}

UInt16 parsePort(std::string_view text, std::string_view entry)
{
    if (text.empty() || text.size() > 5 || !std::all_of(text.begin(), text.end(), isDigit))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid port in the KDC address '{}'", entry);
    UInt32 port = 0;
    for (char c : text)
        port = port * 10 + static_cast<UInt32>(c - '0');
    if (port == 0 || port > 65535)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid port in the KDC address '{}'", entry);
    return static_cast<UInt16>(port);
}

/// `host`, `host:port`, `[ipv6]`, `[ipv6]:port`, with an optional `tcp/` prefix. Null for entries we cannot use.
std::optional<HostAndPort> parseKDCEntry(std::string_view realm, std::string_view entry)
{
    /// A socket path, a KDC proxy and UDP only entries need transports that we do not have.
    if (entry.starts_with('/') || entry.starts_with("https://") || entry.starts_with("udp/"))
        return std::nullopt;

    std::string_view spec = entry;
    if (spec.starts_with("tcp/"))
        spec.remove_prefix(4);

    HostAndPort result;
    std::string_view port_text;
    if (spec.starts_with('['))
    {
        size_t closing = spec.find(']');
        if (closing == std::string_view::npos || closing == 1)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid KDC address '{}' of realm {}: `]` expected", entry, realm);
        result.host = spec.substr(1, closing - 1);
        std::string_view rest = spec.substr(closing + 1);
        if (!rest.empty())
        {
            if (rest[0] != ':')
                throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid KDC address '{}' of realm {}", entry, realm);
            port_text = rest.substr(1);
            result.port = parsePort(port_text, entry);
        }
    }
    else
    {
        /// The host name ends at a blank or a colon. As in `k5_parse_host_string` of MIT, the text after a blank is ignored
        /// (for example `kdc = host # comment`), but a port must be the rest of the value.
        size_t end = spec.find_first_of(" \t:");
        std::string_view host = spec.substr(0, end);
        if (host.empty() || std::all_of(host.begin(), host.end(), isDigit))
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid KDC address '{}' of realm {}: a host name is expected", entry, realm);
        result.host = host;
        if (end != std::string_view::npos && spec[end] == ':')
        {
            std::string_view port = spec.substr(end + 1);
            if (port.contains(':'))
                throw Exception(
                    ErrorCodes::KERBEROS_ERROR, "Invalid KDC address '{}' of realm {}: enclose an IPv6 address in square brackets", entry, realm);
            result.port = parsePort(port, entry);
        }
    }

    if (result.host.find_first_of(" \t") != String::npos)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid KDC address '{}' of realm {}: the host name has blanks", entry, realm);
    return result;
}

/// The name of the effective user, as MIT `expand_username`. Throws if the user database has no entry.
String getEffectiveUserName()
{
    const uid_t euid = ::geteuid();
    long buffer_size = ::sysconf(_SC_GETPW_R_SIZE_MAX);
    if (buffer_size <= 0)
        buffer_size = 16384;
    String buffer(static_cast<size_t>(buffer_size), '\0');
    struct passwd entry{};
    struct passwd * found = nullptr;
    const int error = ::getpwuid_r(euid, &entry, buffer.data(), buffer.size(), &found);
    if (0 != error || !found)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "Cannot find the user name of uid {} for `%{{username}}` in the Kerberos configuration{}",
            euid,
            error ? ": " + errnoToString(error) : String());
    return found->pw_name;
}

String expandPathTokens(std::string_view text)
{
    String result;
    while (true)
    {
        size_t begin = text.find("%{");
        if (begin == std::string_view::npos)
        {
            result += text;
            return result;
        }
        result += text.substr(0, begin);
        size_t end = text.find('}', begin);
        if (end == std::string_view::npos)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Missing closing brace in the Kerberos configuration value '{}'", text);
        std::string_view token = text.substr(begin + 2, end - begin - 2);

        if (token == "uid" || token == "USERID")
            result += std::to_string(::getuid());
        else if (token == "euid")
            result += std::to_string(::geteuid());
        else if (token == "TEMP")
        {
            const char * temporary = clickhouseGetEnv("TMPDIR");
            result += temporary ? temporary : "/tmp";
        }
        else if (token == "username")
            result += getEffectiveUserName();
        else if (token == "null")
        {
        }
        else if (token == "LIBDIR" || token == "BINDIR" || token == "SBINDIR")
            /// The installation directories of MIT krb5, which ClickHouse does not have.
            throw Exception(
                ErrorCodes::KERBEROS_ERROR,
                "The token `%{{{}}}` (a directory of an MIT krb5 installation) is not supported in the Kerberos configuration value",
                token);
        else
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Unknown token `%{{{}}}` in the Kerberos configuration value", token);
        text.remove_prefix(end + 1);
    }
}

/// The enctypes of the list syntax of MIT (`krb5int_parse_enctype_list`), only the supported ones.
/// `DEFAULT` and `aes` are 18, 17, 20, 19 like in MIT. The families `des3`, `rc4` and `camellia` are known, but unsupported.
VectorWithMemoryTracking<Int32> parseEncryptionTypeList(std::string_view key, std::string_view text)
{
    VectorWithMemoryTracking<Int32> list;
    auto modify = [&list](Int32 type, bool add)
    {
        if (!isSupportedEncryptionType(type))
            return;
        auto it = std::find(list.begin(), list.end(), type);
        if (add && it == list.end())
            list.push_back(type);
        else if (!add && it != list.end())
            list.erase(it);
    };
    static constexpr Int32 default_types[] = {18, 17, 20, 19};

    constexpr std::string_view delimiters = " \t\r\n,";
    size_t position = 0;
    while (position < text.size())
    {
        size_t begin = text.find_first_not_of(delimiters, position);
        if (begin == std::string_view::npos)
            break;
        size_t end = text.find_first_of(delimiters, begin);
        if (end == std::string_view::npos)
            end = text.size();
        std::string_view token = text.substr(begin, end - begin);
        position = end;

        bool add = true;
        if (token.front() == '+' || token.front() == '-')
        {
            add = token.front() == '+';
            token.remove_prefix(1);
        }

        if (equalsIgnoreCase(token, "DEFAULT") || equalsIgnoreCase(token, "aes"))
        {
            for (Int32 type : default_types)
                modify(type, add);
        }
        else if (equalsIgnoreCase(token, "des3") || equalsIgnoreCase(token, "rc4") || equalsIgnoreCase(token, "camellia"))
        {
        }
        else
            modify(encryptionTypeFromName(token), add);
    }

    if (list.empty())
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos configuration `{} = {}` leaves no supported encryption type, "
            "supported are aes256-cts-hmac-sha1-96, aes128-cts-hmac-sha1-96, aes256-cts-hmac-sha384-192, aes128-cts-hmac-sha256-128",
            key,
            text);
    return list;
}

/// A value of a relation that asks for a restriction this implementation cannot honour.
struct UnsupportedRestriction
{
    /// Looked up in `[libdefaults] REALM`, then in `[libdefaults]`, as MIT `krb5int_libdefault_string` does.
    std::string_view relation;
    /// True for a value that asks for what we cannot do. May throw for an invalid value.
    bool (*is_unsupported)(std::string_view value);
    /// Follows "`relation = value` in `[section]`".
    std::string_view explanation;
};

/// The restricting relations of the initial ticket requests that cannot be honoured. The decisions for all other
/// relations are in the documentation of the Kerberos support: they are honoured, or only loosen, or are irrelevant.
constexpr UnsupportedRestriction initial_credential_restrictions[] = {
    {"noaddresses",
     [](std::string_view value) { return !parseBoolean(value); },
     "asks for initial tickets bound to the network addresses of this host, which this implementation does not support "
     "(tickets without addresses also work through NAT); remove the relation or set it to true"},
};

}

Int64 parseDuration(std::string_view text)
{
    return DurationParser(text).parse();
}

bool parseBoolean(std::string_view text)
{
    for (std::string_view yes : {"y", "yes", "true", "t", "1", "on"})
    {
        if (equalsIgnoreCase(text, yes))
            return true;
    }
    for (std::string_view no : {"n", "no", "false", "nil", "0", "off"})
    {
        if (equalsIgnoreCase(text, no))
            return false;
    }
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid boolean '{}' in the Kerberos configuration", text);
}

Config::Config(VectorWithMemoryTracking<std::unique_ptr<ConfigNode>> roots_, String sources_)
    : roots(std::move(roots_)), sources(std::move(sources_))
{
}

std::shared_ptr<const Config> Config::load()
{
    VectorWithMemoryTracking<String> paths;
    const char * environment = clickhouseGetEnv("KRB5_CONFIG");
    /// The list of the bundled MIT build (on macOS without `~/Library/Preferences/edu.mit.Kerberos`). A set variable
    /// replaces the list.
#if defined(OS_DARWIN)
    constexpr std::string_view default_list = "/Library/Preferences/edu.mit.Kerberos:/etc/krb5.conf:/usr/local/etc/krb5.conf";
#else
    constexpr std::string_view default_list = "/etc/krb5.conf:/usr/local/etc/krb5.conf";
#endif
    std::string_view list = environment ? environment : default_list;
    while (true)
    {
        size_t colon = list.find(':');
        paths.emplace_back(list.substr(0, colon));
        if (colon == std::string_view::npos)
            break;
        list.remove_prefix(colon + 1);
    }
    return loadFromFiles(paths);
}

std::shared_ptr<const Config> Config::loadFromFiles(const VectorWithMemoryTracking<String> & paths)
{
    LoadContext context;
    VectorWithMemoryTracking<std::unique_ptr<ConfigNode>> roots;
    String sources;
    String unreadable_path;

    for (const auto & path : paths)
    {
        String content;
        ReadResult result = readFile(path, context, content);
        if (result == ReadResult::Missing)
            continue;
        if (result == ReadResult::NoAccess)
        {
            unreadable_path = path;
            continue;
        }

        auto root = std::make_unique<ConfigNode>();
        root->name = "(root)";
        if (result == ReadResult::Directory)
            Parser(*root, context).parseDirectory(path);
        else
            Parser(*root, context).parseText(content, path, 0);
        roots.push_back(std::move(root));
        sources += sources.empty() ? path : ", " + path;
    }

    if (roots.empty() && !unreadable_path.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot read the Kerberos configuration file `{}`: permission denied", unreadable_path);
    return std::shared_ptr<const Config>(new Config(std::move(roots), std::move(sources)));
}

std::shared_ptr<const Config> Config::parse(std::string_view text)
{
    LoadContext context;
    VectorWithMemoryTracking<std::unique_ptr<ConfigNode>> roots;
    auto root = std::make_unique<ConfigNode>();
    root->name = "(root)";
    Parser(*root, context).parseText(text, "<text>", 0);
    roots.push_back(std::move(root));
    return std::shared_ptr<const Config>(new Config(std::move(roots), "<text>"));
}

VectorWithMemoryTracking<String> Config::getValues(Path path) const
{
    if (path.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A Kerberos configuration lookup needs a path");

    VectorWithMemoryTracking<String> result;
    for (const auto & root : roots)
    {
        const ConfigNode * section = root.get();
        bool final_seen = false;
        bool found = true;
        for (size_t i = 0; i + 1 < path.size() && found; ++i)
        {
            const ConfigNode * next = nullptr;
            for (const auto & child : section->children)
            {
                if (!child->is_relation && child->name == path[i])
                {
                    next = child.get();
                    break;
                }
            }
            if (!next)
            {
                found = false;
                break;
            }
            section = next;
            final_seen |= next->is_final;
        }

        if (found)
        {
            for (const auto & child : section->children)
            {
                if (child->is_relation && child->name == path.back())
                {
                    result.push_back(child->value);
                    final_seen |= child->is_final;
                }
            }
        }

        /// A final section or relation hides what the later files say.
        if (final_seen)
            break;
    }
    return result;
}

VectorWithMemoryTracking<String> Config::getValues(std::initializer_list<std::string_view> path) const
{
    return getValues(Path(path.begin(), path.size()));
}

std::optional<String> Config::getString(Path path) const
{
    auto values = getValues(path);
    if (values.empty())
        return std::nullopt;
    return values.front();
}

std::optional<String> Config::getString(std::initializer_list<std::string_view> path) const
{
    return getString(Path(path.begin(), path.size()));
}

bool Config::getBoolean(Path path, bool default_value) const
{
    auto value = getString(path);
    return value ? parseBoolean(*value) : default_value;
}

bool Config::getBoolean(std::initializer_list<std::string_view> path, bool default_value) const
{
    return getBoolean(Path(path.begin(), path.size()), default_value);
}

Int64 Config::getDuration(Path path, Int64 default_value) const
{
    auto value = getString(path);
    return value ? parseDuration(*value) : default_value;
}

Int64 Config::getDuration(std::initializer_list<std::string_view> path, Int64 default_value) const
{
    return getDuration(Path(path.begin(), path.size()), default_value);
}

String Config::getDefaultRealm() const
{
    auto realm = getString({"libdefaults", "default_realm"});
    if (!realm || realm->empty())
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The default Kerberos realm is not configured: set `default_realm` in the `[libdefaults]` section of krb5.conf "
            "(files read: {}; the environment variable `KRB5_CONFIG` selects the files, the default is /etc/krb5.conf)",
            sources.empty() ? String("none") : sources);
    return *realm;
}

VectorWithMemoryTracking<HostAndPort> Config::getKDCs(std::string_view realm) const
{
    VectorWithMemoryTracking<HostAndPort> result;
    for (const auto & entry : getValues({"realms", realm, "kdc"}))
    {
        if (auto server = parseKDCEntry(realm, entry))
            result.push_back(std::move(*server));
    }
    return result;
}

bool Config::shouldLookupKDCInDNS() const
{
    if (auto value = getString({"libdefaults", "dns_lookup_kdc"}))
        return parseBoolean(*value);
    return getBoolean({"libdefaults", "dns_fallback"}, true);
}

String Config::getRealmForHost(std::string_view host) const
{
    String clean = cleanHostname(host);
    if (isNumericAddress(clean))
        return {};

    /// Each step goes to the next dot: `a.b.c`, `.b.c`, `b.c`, `.c`, `c`.
    size_t position = 0;
    while (true)
    {
        if (auto realm = getString({"domain_realm", std::string_view(clean).substr(position)}))
            return *realm;
        if (position < clean.size() && clean[position] == '.')
        {
            ++position;
            continue;
        }
        position = clean.find('.', position);
        if (position == String::npos)
            return {};
    }
}

String Config::getFallbackRealmForHost(std::string_view host) const
{
    String clean = cleanHostname(host);
    size_t dot = clean.find('.');
    if (isNumericAddress(clean) || dot == String::npos)
        return getDefaultRealm();
    String realm = clean.substr(dot + 1);
    for (char & c : realm)
        c = (c >= 'a' && c <= 'z') ? static_cast<char>(c - 'a' + 'A') : c;
    return realm;
}

Int64 Config::getClockSkew() const
{
    Int64 value = getDuration({"libdefaults", "clockskew"}, 300);
    if (value < 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Negative `clockskew` in the Kerberos configuration");
    return value;
}

Int64 Config::getRequestTimeout() const
{
    /// MIT reads it only from `[libdefaults]`, not from a realm subsection.
    Int64 value = getDuration({"libdefaults", "request_timeout"}, 0);
    if (value < 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Negative `request_timeout` in the Kerberos configuration");
    return value;
}

std::optional<String> Config::getLibdefaultsString(std::string_view realm, std::string_view option) const
{
    if (!realm.empty())
    {
        if (auto value = getString({"libdefaults", realm, option}))
            return value;
    }
    return getString({"libdefaults", option});
}

Int64 Config::getTicketLifetime(std::string_view realm) const
{
    auto value = getLibdefaultsString(realm, "ticket_lifetime");
    Int64 seconds = value ? parseDuration(*value) : 24 * 3600;
    if (seconds <= 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Non-positive `ticket_lifetime` in the Kerberos configuration");
    return seconds;
}

Int64 Config::getRenewLifetime(std::string_view realm) const
{
    auto value = getLibdefaultsString(realm, "renew_lifetime");
    Int64 seconds = value ? parseDuration(*value) : 0;
    if (seconds < 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Negative `renew_lifetime` in the Kerberos configuration");
    return seconds;
}

VectorWithMemoryTracking<Int32> Config::getEncryptionTypes(std::string_view key) const
{
    constexpr std::string_view permitted = "permitted_enctypes";
    if (key != permitted)
    {
        if (auto value = getString({"libdefaults", key}))
            return parseEncryptionTypeList(key, *value);
    }
    auto value = getString({"libdefaults", permitted});
    return parseEncryptionTypeList(permitted, value ? std::string_view(*value) : std::string_view("DEFAULT"));
}

VectorWithMemoryTracking<Int32> Config::getPermittedEncryptionTypes() const
{
    return getEncryptionTypes("permitted_enctypes");
}

VectorWithMemoryTracking<Int32> Config::getDefaultTicketEncryptionTypes() const
{
    return getEncryptionTypes("default_tkt_enctypes");
}

VectorWithMemoryTracking<Int32> Config::getDefaultTGSEncryptionTypes() const
{
    return getEncryptionTypes("default_tgs_enctypes");
}

String Config::getExpandedName(std::string_view key) const
{
    auto value = getString({"libdefaults", key});
    if (!value)
        return {};
    return expandPathTokens(*value);
}

String Config::getDefaultCredentialCacheName() const
{
    return getExpandedName("default_ccache_name");
}

String Config::getDefaultKeytabName() const
{
    return getExpandedName("default_keytab_name");
}

std::optional<String> Config::getDefaultReplayCacheName() const
{
    auto value = getString({"libdefaults", "default_rcache_name"});
    if (!value)
        return {};
    return expandPathTokens(*value);
}

bool Config::getIgnoreAcceptorHostname() const
{
    return getBoolean({"libdefaults", "ignore_acceptor_hostname"}, false);
}

String Config::getEncryptedTimestampDisabledBy(std::string_view realm) const
{
    constexpr std::string_view relation = "disable_encrypted_timestamp";
    if (!realm.empty())
    {
        if (getBoolean({"realms", realm, relation}, false))
            return fmt::format("`{} = true` in `[realms] {}` (remove the relation or set it to false)", relation, realm);
        if (getBoolean({"libdefaults", realm, relation}, false))
            return fmt::format("`{} = true` in `[libdefaults] {}` (remove the relation or set it to false)", relation, realm);
    }
    /// MIT reads the relation only in `[realms]`; it asks for a restriction, so it is honoured here too.
    if (getBoolean({"libdefaults", relation}, false))
        return fmt::format("`{} = true` in `[libdefaults]` (remove the relation or set it to false)", relation);

    /// The module names of MIT are compared exactly, one per value.
    constexpr std::string_view module = "encrypted_timestamp";
    auto disabled = getValues({"plugins", "clpreauth", "disable"});
    if (std::find(disabled.begin(), disabled.end(), module) != disabled.end())
        return fmt::format("`disable = {}` in `[plugins] clpreauth` (remove that value)", module);
    auto enabled_only = getValues({"plugins", "clpreauth", "enable_only"});
    if (!enabled_only.empty() && std::find(enabled_only.begin(), enabled_only.end(), module) == enabled_only.end())
        return fmt::format("`enable_only` of `[plugins] clpreauth` without `{0}` (add `enable_only = {0}`)", module);
    /// `module = encrypted_timestamp:<library>` replaces the built-in module of MIT with a library of the site, whose
    /// policy is not known here.
    for (const auto & value : getValues({"plugins", "clpreauth", "module"}))
    {
        if (value.starts_with(module) && value.size() > module.size() && value[module.size()] == ':')
            return fmt::format("`module = {}` in `[plugins] clpreauth` (remove that value)", value);
    }
    return {};
}

void Config::checkInitialCredentialPolicy(std::string_view realm) const
{
    for (const auto & restriction : initial_credential_restrictions)
    {
        String section = "[libdefaults]";
        std::optional<String> value;
        if (!realm.empty())
        {
            value = getString({"libdefaults", realm, restriction.relation});
            if (value)
                section = fmt::format("[libdefaults] {}", realm);
        }
        if (!value)
            value = getString({"libdefaults", restriction.relation});
        if (value && restriction.is_unsupported(*value))
            throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos configuration `{} = {}` in `{}` {} (files read: {})",
                restriction.relation, *value, section, restriction.explanation, sources.empty() ? String("none") : sources);
    }
}

}

}
