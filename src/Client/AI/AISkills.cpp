#include <Client/AI/AISkills.h>

#include <Client/AI/AITextTruncation.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/XDGBaseDirectories.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <base/pathToString.h>

#include <AISkillResources.generated.h>

#include <algorithm>
#include <map>
#include <optional>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

constexpr std::string_view FRONTMATTER_DELIMITER = "---";

bool isBlank(char c)
{
    return c == ' ' || c == '\t';
}

std::string_view trimRight(std::string_view text)
{
    while (!text.empty() && (isBlank(text.back()) || text.back() == '\r'))
        text.remove_suffix(1);
    return text;
}

std::string_view trimBoth(std::string_view text)
{
    text = trimRight(text);
    while (!text.empty() && isBlank(text.front()))
        text.remove_prefix(1);
    return text;
}

/// Takes the next line off `text`, without its line feed.
std::string_view takeLine(std::string_view & text)
{
    const size_t end = text.find('\n');
    const std::string_view line = text.substr(0, end);
    text.remove_prefix(end == std::string_view::npos ? text.size() : end + 1);
    return line;
}

/// The frontmatter is YAML, and the client has no YAML parser of its own to read it with (the
/// library is optional in the build, and the two values it would be asked for are strings). So
/// this reads the part of YAML that such a block is written in: a mapping at the top level whose
/// values are scalars - plain, quoted, or a block (`|`, `>`) - possibly continued on the lines
/// that follow. The values of the keys that the client does not know (the other tools that
/// read such a file have keys of their own) are skipped whatever they are, nested mappings and
/// lists included, because everything that belongs to a key is indented.
class FrontmatterParser
{
public:
    explicit FrontmatterParser(const String & origin_) : origin(origin_) {}

    void addLine(std::string_view line)
    {
        line = trimRight(line);

        /// A quoted scalar goes on until its closing quote, whatever the lines in between look like.
        if (!quoted.empty())
        {
            continueQuotedValue(trimBoth(line));
            return;
        }

        if (!line.empty() && isBlank(line.front()))
        {
            continueValue(trimBoth(line));
            return;
        }

        if (line.empty())
        {
            /// An empty line is a line break of a block scalar, and nothing anywhere else.
            if (current && style == Style::Literal)
                *current += '\n';
            return;
        }

        if (line.front() == '#')
            return;

        const size_t colon = line.find(':');
        if (colon == std::string_view::npos || colon == 0 || (colon + 1 < line.size() && !isBlank(line[colon + 1])))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot load the skill of the AI agent from {}: the line `{}` of the frontmatter is not `key: value`", origin, line);

        startValue(String(trimBoth(line.substr(0, colon))), trimBoth(line.substr(colon + 1)));
    }

    /// The frontmatter is over: a value that is still open is not a value.
    void finish() const
    {
        if (!quoted.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot load the skill of the AI agent from {}: the quoted value of `{}` in the frontmatter is not closed", origin, current_key);
    }

    [[nodiscard]] std::optional<String> get(const String & key) const
    {
        const auto it = values.find(key);
        if (it == values.end())
            return {};
        return it->second;
    }

private:
    enum class Style : uint8_t
    {
        /// A plain or a quoted scalar: the lines that continue it are joined with a space.
        Flow,
        /// `>`: the same joining, written as a block.
        Folded,
        /// `|`: the lines are kept as they are.
        Literal,
    };

    void startValue(const String & key, std::string_view text)
    {
        if (values.contains(key))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot load the skill of the AI agent from {}: the frontmatter has `{}` twice", origin, key);

        current = &values[key];
        current_key = key;
        style = Style::Flow;

        if (text.empty())
            return;

        if (text.front() == '|' || text.front() == '>')
        {
            /// What follows the indicator is how the trailing line breaks are kept, which makes no
            /// difference here: the value is trimmed anyway.
            style = text.front() == '|' ? Style::Literal : Style::Folded;
            return;
        }

        if (text.front() == '"' || text.front() == '\'')
        {
            quoted = String(text);
            closeQuotedValueIfComplete();
            return;
        }

        *current = String(withoutComment(text));
    }

    void continueValue(std::string_view text)
    {
        if (!current)
            return;

        if (style == Style::Flow)
            text = withoutComment(text);
        if (text.empty())
            return;

        if (!current->empty() && current->back() != '\n')
            *current += style == Style::Literal ? '\n' : ' ';
        *current += text;
    }

    /// A line break inside a quoted scalar is a space, and an empty line is a line break. In double
    /// quotes a backslash at the end of a line takes the line break away.
    void continueQuotedValue(std::string_view text)
    {
        if (text.empty())
        {
            quoted += '\n';
            return;
        }

        if (quoted.front() == '"' && endsWithEscapingBackslash(quoted))
            quoted.pop_back();
        else if (quoted.back() != '\n')
            quoted += ' ';

        quoted += text;
        closeQuotedValueIfComplete();
    }

    /// Whether the text ends with a backslash that is not itself escaped.
    static bool endsWithEscapingBackslash(std::string_view text)
    {
        size_t backslashes = 0;
        while (backslashes < text.size() && text[text.size() - 1 - backslashes] == '\\')
            ++backslashes;
        return backslashes % 2 == 1;
    }

    /// Looks for the closing quote of the scalar collected so far. With it, the scalar is the
    /// value of the key, and nothing but a comment may follow it on the line.
    void closeQuotedValueIfComplete()
    {
        const char quote = quoted.front();
        size_t end = 1;
        for (; end < quoted.size(); ++end)
        {
            if (quote == '"' && quoted[end] == '\\')
                ++end;
            else if (quoted[end] == quote)
            {
                /// Two single quotes are one, inside single quotes.
                if (quote == '\'' && end + 1 < quoted.size() && quoted[end + 1] == '\'')
                    ++end;
                else
                    break;
            }
        }
        if (end >= quoted.size())
            return;

        const std::string_view rest = trimBoth(std::string_view(quoted).substr(end + 1));
        if (!withoutComment(rest).empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot load the skill of the AI agent from {}: there is text after the closing quote of `{}` in the frontmatter",
                origin, current_key);

        const std::string_view inner = std::string_view(quoted).substr(1, end - 1);
        *current = quote == '"' ? unescapeDoubleQuoted(inner) : unescapeSingleQuoted(inner);
        quoted.clear();
    }

    static String unescapeSingleQuoted(std::string_view text)
    {
        String result;
        for (size_t i = 0; i < text.size(); ++i)
        {
            result += text[i];
            if (text[i] == '\'')
                ++i;
        }
        return result;
    }

    [[nodiscard]] String unescapeDoubleQuoted(std::string_view text) const
    {
        String result;
        for (size_t i = 0; i < text.size(); ++i)
        {
            if (text[i] != '\\' || i + 1 == text.size())
            {
                result += text[i];
                continue;
            }

            ++i;
            const char escaped = text[i];
            switch (escaped)
            {
                case 'n': result += '\n'; break;
                case 't': result += '\t'; break;
                case 'r': result += '\r'; break;
                case ' ': result += ' '; break;
                case '"': result += '"'; break;
                case '/': result += '/'; break;
                case '\\': result += '\\'; break;
                case 'x': appendCodePoint(result, text, i, 2); break;
                case 'u': appendCodePoint(result, text, i, 4); break;
                case 'U': appendCodePoint(result, text, i, 8); break;
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot load the skill of the AI agent from {}: the escape sequence `\\{}` in the value of `{}` "
                        "in the frontmatter is not supported", origin, escaped, current_key);
            }
        }
        return result;
    }

    /// The character of `\xHH`, `\uHHHH` or `\UHHHHHHHH`: `pos` is at the letter, and is moved to the last digit.
    void appendCodePoint(String & result, std::string_view text, size_t & pos, size_t digits) const
    {
        UInt32 code_point = 0;
        bool valid = pos + digits < text.size();
        for (size_t i = 1; valid && i <= digits; ++i)
        {
            const char c = text[pos + i];
            if (!isHexDigit(c))
                valid = false;
            else
                code_point = code_point * 16 + unhex(c);
        }

        /// The zero character is not one of a text, and the surrogates are not characters at all.
        if (!valid || code_point == 0 || code_point > 0x10FFFF || UTF8::isSurrogateCodePoint(code_point))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot load the skill of the AI agent from {}: an escape sequence of a character in the value of `{}` "
                "in the frontmatter is not one of a character", origin, current_key);

        char buf[4];
        result.append(buf, UTF8::convertCodePointToUTF8(static_cast<int>(code_point), buf, sizeof(buf)));
        pos += digits;
    }

    /// In a plain scalar a `#` after a blank starts a comment.
    static std::string_view withoutComment(std::string_view text)
    {
        if (!text.empty() && text.front() == '#')
            return {};
        for (size_t i = 1; i < text.size(); ++i)
            if (text[i] == '#' && isBlank(text[i - 1]))
                return trimRight(text.substr(0, i));
        return text;
    }

    const String & origin;
    std::map<String, String> values;
    String * current = nullptr;
    String current_key;
    Style style = Style::Flow;

    /// The text of a quoted scalar that is not closed yet, with its opening quote. Empty otherwise.
    String quoted;
};

/// Lowercase letters, digits and hyphens between them, as the directory of a skill is named.
bool isValidSkillName(std::string_view name)
{
    if (name.empty() || name.size() > AISkills::max_name_bytes || name.front() == '-' || name.back() == '-')
        return false;
    for (size_t i = 0; i < name.size(); ++i)
    {
        const char c = name[i];
        const bool is_word_char = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
        if (!is_word_char && !(c == '-' && name[i - 1] != '-'))
            return false;
    }
    return true;
}

/// The description is one line of the list that the model chooses a skill from.
String toOneLine(std::string_view text)
{
    String result;
    bool pending_space = false;
    for (const char c : text)
    {
        if (c == ' ' || c == '\t' || c == '\n' || c == '\r')
        {
            pending_space = !result.empty();
            continue;
        }
        if (pending_space)
            result += ' ';
        pending_space = false;
        result += c;
    }
    return result;
}

std::string_view trimEmptyLines(std::string_view text)
{
    while (!text.empty() && (text.back() == '\n' || text.back() == '\r' || isBlank(text.back())))
        text.remove_suffix(1);

    /// Whole empty lines go from the beginning, and the indentation of the first line with text stays.
    while (true)
    {
        const size_t line_end = text.find('\n');
        if (line_end == std::string_view::npos || !trimRight(text.substr(0, line_end)).empty())
            break;
        text.remove_prefix(line_end + 1);
    }
    return text;
}

}

AISkill AISkills::parse(std::string_view text, const String & directory_name, const String & origin)
{
    static constexpr std::string_view UTF8_BOM = "\xEF\xBB\xBF";
    if (text.starts_with(UTF8_BOM))
        text.remove_prefix(UTF8_BOM.size());

    /// The text of a skill goes into the requests to the model, which are JSON.
    if (escapeInvalidUTF8(text) != text)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot load the skill of the AI agent from {}: the file is not valid UTF-8", origin);

    if (trimRight(takeLine(text)) != FRONTMATTER_DELIMITER)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot load the skill of the AI agent from {}: the file does not start with a frontmatter block, "
            "which is the lines with `name` and `description` between two lines of `---`", origin);

    FrontmatterParser frontmatter(origin);
    bool closed = false;
    while (!text.empty())
    {
        const std::string_view line = takeLine(text);
        if (trimRight(line) == FRONTMATTER_DELIMITER)
        {
            closed = true;
            break;
        }
        frontmatter.addLine(line);
    }
    if (!closed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot load the skill of the AI agent from {}: the frontmatter block is not closed with a line of `---`", origin);
    frontmatter.finish();

    AISkill skill;
    skill.origin = origin;

    skill.name = frontmatter.get("name").value_or(directory_name);
    if (!isValidSkillName(skill.name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot load the skill of the AI agent from {}: `{}` is not a name of a skill. "
            "A name has lowercase letters, digits and hyphens between them, and is at most {} bytes long",
            origin, skill.name, max_name_bytes);

    skill.description = toOneLine(frontmatter.get("description").value_or(""));
    if (skill.description.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot load the skill of the AI agent from {}: the frontmatter has no `description`, "
            "which says what the skill is for and when to use it: the model chooses the skill by it", origin);
    if (skill.description.size() > max_description_bytes)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot load the skill of the AI agent from {}: the `description` is {} bytes long, and the limit is {}. "
            "It is sent to the model with every question, so the details belong to the instructions",
            origin, skill.description.size(), max_description_bytes);

    skill.instructions = String(trimEmptyLines(text));
    if (skill.instructions.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot load the skill of the AI agent from {}: there are no instructions after the frontmatter", origin);
    if (skill.instructions.size() > max_instructions_bytes)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot load the skill of the AI agent from {}: the instructions are {} bytes long, and the limit is {}",
            origin, skill.instructions.size(), max_instructions_bytes);

    return skill;
}

AISkills AISkills::builtin()
{
    AISkills result;
    const String suffix = "/" + String(file_name);
    for (const auto & resource : AISkillResources::embedded_resources)
    {
        if (!resource.path.ends_with(suffix))
            continue;
        const String directory_name(resource.path.substr(0, resource.path.size() - suffix.size()));
        result.add(parse(resource.decompress(), directory_name, "built-in"));
    }
    return result;
}

fs::path AISkills::defaultUserDirectory()
{
    const auto directory = XDGBaseDirectories::getConfigurationHome();
    return directory.empty() ? fs::path() : directory / "skills";
}

void AISkills::addFromDirectory(const fs::path & directory)
{
    std::error_code ec;
    if (!fs::is_directory(directory, ec))
        return;

    /// In the order of the names, so that what is reported does not depend on the file system.
    std::vector<fs::path> files;
    for (const auto & entry : fs::directory_iterator(directory))
    {
        if (!entry.is_directory(ec) || pathToString(entry.path().filename()).starts_with('.'))
            continue;
        fs::path file = entry.path() / file_name;
        if (fs::is_regular_file(file, ec))
            files.push_back(std::move(file));
    }
    std::ranges::sort(files);

    std::map<String, String> origins;
    for (const auto & file : files)
    {
        const String origin = pathToString(file);

        /// The limit of the instructions and room for the frontmatter: a file that is larger is
        /// not a skill, and is not read to find that out.
        const auto size = fs::file_size(file);
        if (size > 2 * max_instructions_bytes)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot load the skill of the AI agent from {}: the file is {} bytes long, and the limit of the instructions is {}",
                origin, size, max_instructions_bytes);

        String text;
        {
            ReadBufferFromFile in(origin);
            readStringUntilEOF(text, in);
        }

        AISkill skill = parse(text, pathToString(file.parent_path().filename()), origin);

        const auto [it, inserted] = origins.emplace(skill.name, origin);
        if (!inserted)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot load the skills of the AI agent: {} and {} are both named `{}`", it->second, origin, skill.name);

        add(std::move(skill));
    }
}

void AISkills::add(AISkill skill)
{
    const auto it = std::ranges::lower_bound(skills, skill.name, {}, &AISkill::name);
    if (it != skills.end() && it->name == skill.name)
        *it = std::move(skill);
    else
        skills.insert(it, std::move(skill));
}

const AISkill * AISkills::find(std::string_view name) const
{
    const auto it = std::ranges::lower_bound(skills, name, {}, &AISkill::name);
    if (it == skills.end() || it->name != name)
        return nullptr;
    return &*it;
}

String AISkills::describe() const
{
    String result;
    for (const auto & skill : skills)
    {
        if (!result.empty())
            result += '\n';
        result += "- " + skill.name + ": " + skill.description;
    }
    return result;
}

}
