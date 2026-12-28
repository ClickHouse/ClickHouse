#include <Common/Config/YAMLReader.h>

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <array>
#include <optional>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_PARSE_YAML;
    extern const int TOO_DEEP_RECURSION;
}

namespace
{

bool isBlank(char c)
{
    return c == ' ' || c == '\t';
}

bool isFlowIndicator(char c)
{
    return c == ',' || c == '[' || c == ']' || c == '{' || c == '}';
}

/// The plain scalars that mean null when they have no tag.
bool isNullString(std::string_view value)
{
    return value.empty() || value == "~" || value == "null" || value == "Null" || value == "NULL";
}

/// A name from the text for an error message, shortened so that a huge name does not make a huge message.
std::string_view shortName(std::string_view name)
{
    return name.substr(0, std::min<size_t>(name.size(), 64));
}

/// The text of a key that the merge keys compare: the value of a scalar, empty for any other node.
std::string_view keyText(const YAMLNode & key)
{
    return key.isScalar() ? std::string_view(key.scalar) : std::string_view();
}

void appendUTF8(String & out, UInt32 code_point)
{
    if (code_point < 0x80)
    {
        out += static_cast<char>(code_point);
    }
    else if (code_point < 0x800)
    {
        out += static_cast<char>(0xC0 | (code_point >> 6));
        out += static_cast<char>(0x80 | (code_point & 0x3F));
    }
    else if (code_point < 0x10000)
    {
        out += static_cast<char>(0xE0 | (code_point >> 12));
        out += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        out += static_cast<char>(0x80 | (code_point & 0x3F));
    }
    else
    {
        out += static_cast<char>(0xF0 | (code_point >> 18));
        out += static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
        out += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        out += static_cast<char>(0x80 | (code_point & 0x3F));
    }
}

/// What the tag of a node means, as in the earlier versions that used `yaml-cpp`.
enum class TagKind : uint8_t
{
    /// No tag, or a tag that resolves to the empty string (`!<>`).
    None,
    /// A tag that resolves to `?`, the non-specific tag of plain scalars: the node is as a plain scalar without a tag,
    /// and a quoted `<<` with it is a merge key too.
    QuestionMark,
    /// `tag:yaml.org,2002:merge`.
    Merge,
    /// Any other tag. A node with it is never null.
    Other,
};

/// The latest definition of an anchor name.
struct Anchor
{
    /// Null while the node of the anchor is being parsed.
    YAMLNode * node = nullptr;
    size_t id = 0;
};

/// The anchor and the tag of a node.
struct Properties
{
    /// The entry of the anchor name, which is stable, so that copies of the properties do not copy the name.
    Anchor * anchor = nullptr;
    /// Which definition of the anchor this is: a later definition of the same name replaces it.
    size_t anchor_id = 0;
    bool has_anchor = false;
    bool has_tag = false;
    TagKind tag_kind = TagKind::None;

    [[nodiscard]] bool empty() const { return !has_anchor && !has_tag; }

    /// A plain scalar `null`, `~` or an empty node is null.
    [[nodiscard]] bool allowsNull() const { return tag_kind == TagKind::None || tag_kind == TagKind::QuestionMark; }

    /// A scalar `<<` is a merge key: plain with `allowsNull`, or of any style with these tags.
    [[nodiscard]] bool makesMergeKey(bool is_plain) const
    {
        return tag_kind == TagKind::Merge || tag_kind == TagKind::QuestionMark || (is_plain && tag_kind == TagKind::None);
    }
};

bool isWordChar(char c)
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-';
}

bool isHexDigit(char c)
{
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

/// A recursive descent parser over the text, which has only `\n` as line breaks and no NUL bytes.
/// Every function that parses a block node returns at the first character after the indentation
/// of the next line with content, or at the end of the text.
class Reader
{
public:
    Reader(std::string_view text_, size_t start, std::string_view error_prefix_, DequeWithMemoryTracking<YAMLNode> & nodes_)
        : text(text_), pos(start), line_start(start), error_prefix(error_prefix_), nodes(nodes_)
    {
    }

    const YAMLNode * parseStream();

private:
    std::string_view text;
    size_t pos = 0;
    size_t line_start = 0;
    std::string_view error_prefix;
    DequeWithMemoryTracking<YAMLNode> & nodes;

    /// An alias refers to the latest anchor with its name that precedes it in the text.
    /// The names come from the text, and ordered containers have no hash collisions that could make the lookups slow.
    MapWithMemoryTracking<StringWithMemoryTracking, Anchor, std::less<>> anchors;
    size_t anchor_count = 0;
    UInt64 nodes_from_aliases = 0;
    UInt64 bytes_from_aliases = 0;
    UInt64 pairs_from_merges = 0;
    UInt64 key_bytes_from_merges = 0;

    /// The scalars `<<` that are merge keys when they are keys: plain without a tag, or with the tag `!!merge`.
    /// An alias to such a scalar is a merge key too.
    UnorderedSetWithMemoryTracking<const YAMLNode *> merge_keys;

    bool has_yaml_directive = false;

    /// The handles of the `%TAG` directives and their prefixes.
    MapWithMemoryTracking<StringWithMemoryTracking, StringWithMemoryTracking, std::less<>> tag_handles;

    [[noreturn]] void failAt(size_t offset, std::string_view message, int code = ErrorCodes::CANNOT_PARSE_YAML) const
    {
        offset = std::min(offset, text.size());
        size_t line = 1 + std::count(text.begin(), text.begin() + offset, '\n');
        size_t previous_break = offset == 0 ? std::string_view::npos : text.rfind('\n', offset - 1);
        size_t column = 1 + offset - (previous_break == std::string_view::npos ? 0 : previous_break + 1);
        throw Exception(code, "{}, error at line {}, column {}: {}", error_prefix, line, column, message);
    }

    [[noreturn]] void fail(std::string_view message) const { failAt(pos, message); }

    [[nodiscard]] bool atEnd() const { return pos >= text.size(); }
    [[nodiscard]] char current() const { return text[pos]; }

    /// The character at an offset from the current position, or NUL after the end.
    [[nodiscard]] char peek(size_t offset) const { return pos + offset < text.size() ? text[pos + offset] : '\0'; }

    [[nodiscard]] bool isBlankOrBreakOrEndAt(size_t offset) const
    {
        char c = peek(offset);
        return c == ' ' || c == '\t' || c == '\n' || c == '\0';
    }

    /// The same at an absolute position in the text.
    [[nodiscard]] bool isBlankOrBreakOrEndAtPosition(size_t position) const
    {
        return position >= text.size() || isBlank(text[position]) || text[position] == '\n';
    }

    /// A `---` or `...` marker at the start of the line that begins at `line_begin`.
    [[nodiscard]] bool isDocumentMarkerAtPosition(size_t line_begin) const
    {
        if (text.size() - line_begin < 3 || !isBlankOrBreakOrEndAtPosition(line_begin + 3))
            return false;
        std::string_view marker = text.substr(line_begin, 3);
        return marker == "---" || marker == "...";
    }

    [[nodiscard]] Int64 column() const { return static_cast<Int64>(pos - line_start); }

    void moveTo(size_t new_pos, size_t new_line_start)
    {
        pos = new_pos;
        line_start = new_line_start;
    }

    /// Moves past a line break.
    void nextLine()
    {
        ++pos;
        line_start = pos;
    }

    void skipBlanks()
    {
        while (!atEnd() && isBlank(current()))
            ++pos;
    }

    [[nodiscard]] bool atComment() const { return !atEnd() && current() == '#' && (pos == line_start || isBlank(text[pos - 1])); }

    /// At the end of a line: a line break, a comment or the end of the text.
    [[nodiscard]] bool atLineEnd() const { return atEnd() || current() == '\n' || atComment(); }

    [[nodiscard]] bool atDocumentMarker() const { return column() == 0 && isDocumentMarkerAtPosition(pos); }

    [[nodiscard]] bool atDocumentStart() const { return atDocumentMarker() && current() == '-'; }
    [[nodiscard]] bool atDocumentEnd() const { return atDocumentMarker() && current() == '.'; }

    [[nodiscard]] bool atBlockSequenceEntry() const { return !atEnd() && current() == '-' && isBlankOrBreakOrEndAt(1); }

    [[nodiscard]] bool atExplicitKey(bool in_flow) const
    {
        return !atEnd() && current() == '?' && (isBlankOrBreakOrEndAt(1) || (in_flow && isFlowIndicator(peek(1))));
    }

    [[nodiscard]] bool atPropertyStart() const { return !atEnd() && (current() == '&' || current() == '!'); }

    void skipComment()
    {
        if (atComment())
            while (!atEnd() && current() != '\n')
                ++pos;
    }

    /// From the start of a line, skips empty lines and comment lines,
    /// and the indentation of the next line with content.
    void skipLinesFromLineStart()
    {
        while (!atEnd())
        {
            while (!atEnd() && current() == ' ')
                ++pos;
            size_t content = pos;
            while (content < text.size() && isBlank(text[content]))
                ++content;
            bool is_empty = content >= text.size() || text[content] == '\n'
                || (text[content] == '#' && (content == line_start || isBlank(text[content - 1])));
            if (!is_empty)
            {
                if (content != pos)
                    fail("tabs are not allowed in indentation");
                return;
            }
            pos = content;
            skipComment();
            if (atEnd())
                return;
            nextLine();
        }
    }

    /// Skips the rest of the current line, which can only have blanks and a comment, and the following empty lines.
    void skipToNextContentLine()
    {
        skipBlanks();
        if (!atLineEnd())
        {
            if (current() == ':')
                fail("a mapping value is not allowed here");
            fail("unexpected characters after a value");
        }
        skipComment();
        if (atEnd())
            return;
        nextLine();
        skipLinesFromLineStart();
    }

    /// `depth` is the depth of a collection, 1 for the root. Its items are one level deeper, and `yaml-cpp` refused a node
    /// at the depth `max_depth`.
    void checkDepth(size_t depth) const
    {
        if (depth + 1 >= YAMLDocument::max_depth)
            failAt(
                pos, fmt::format("the nesting depth is {} or more", YAMLDocument::max_depth), ErrorCodes::TOO_DEEP_RECURSION);
    }

    YAMLNode & newNode(YAMLNode::Type type)
    {
        if (nodes.size() >= YAMLDocument::max_nodes)
            fail(fmt::format("the document has more than {} nodes", YAMLDocument::max_nodes));
        YAMLNode & node = nodes.emplace_back();
        node.type = type;
        return node;
    }

    YAMLNode * makeEmpty(const Properties & properties)
    {
        /// A tagged empty node is an empty string, as in the earlier versions that used `yaml-cpp`.
        return &newNode(properties.allowsNull() ? YAMLNode::Type::Null : YAMLNode::Type::Scalar);
    }

    YAMLNode * makeScalar(String value)
    {
        YAMLNode & node = newNode(YAMLNode::Type::Scalar);
        node.scalar = std::move(value);
        node.expanded_bytes = node.scalar.size();
        return &node;
    }

    YAMLNode * makePlain(String value, const Properties & properties)
    {
        if (properties.allowsNull() && isNullString(value))
            return &newNode(YAMLNode::Type::Null);
        bool is_merge_key = value == "<<" && properties.makesMergeKey(true);
        YAMLNode * node = makeScalar(std::move(value));
        if (is_merge_key)
            merge_keys.insert(node);
        return node;
    }

    /// A quoted or a block scalar.
    YAMLNode * makeQuoted(String value, const Properties & properties)
    {
        bool is_merge_key = value == "<<" && properties.makesMergeKey(false);
        YAMLNode * node = makeScalar(std::move(value));
        if (is_merge_key)
            merge_keys.insert(node);
        return node;
    }

    bool isMergeKey(const YAMLNode * key) const { return merge_keys.contains(key); }

    YAMLNode * applyProperties(YAMLNode * node, const Properties & properties)
    {
        if (properties.has_anchor)
        {
            if (properties.anchor->id == properties.anchor_id)
                properties.anchor->node = node;
        }
        return node;
    }

    /// Computes the expanded size and depth of a collection after its children are parsed.
    void finishCollection(YAMLNode & node, size_t start) const
    {
        UInt64 size = 1;
        UInt64 bytes = 0;
        UInt64 depth = 0;
        for (const auto * item : node.items)
        {
            size += item->expanded_size;
            bytes += item->expanded_bytes;
            depth = std::max(depth, item->expanded_depth);
        }
        for (const auto & [key, value] : node.pairs)
        {
            size += key->expanded_size + value->expanded_size;
            bytes += key->expanded_bytes + value->expanded_bytes;
            depth = std::max({depth, key->expanded_depth, value->expanded_depth});
        }
        node.expanded_size = size;
        node.expanded_bytes = bytes;
        node.expanded_depth = depth + 1;
        /// The same limit as `checkDepth`: a scalar below `expanded_depth` collections is at the depth `expanded_depth + 1`.
        if (node.expanded_depth + 1 >= YAMLDocument::max_depth)
            failAt(
                start,
                fmt::format("the nesting depth with the aliases expanded is {} or more", YAMLDocument::max_depth),
                ErrorCodes::TOO_DEEP_RECURSION);
    }

    /// Adds a pair to a mapping. The value of a merge key is remembered to be merged at the end of the mapping.
    void addPair(
        YAMLNode & map,
        VectorWithMemoryTracking<const YAMLNode *> & merges,
        YAMLNode * key,
        YAMLNode * value,
        bool is_merge_key,
        size_t value_start)
    {
        if (!is_merge_key)
        {
            map.pairs.emplace_back(key, value);
            return;
        }

        if (value->isMap())
        {
            merges.push_back(value);
        }
        else if (value->isSequence())
        {
            for (const auto * item : value->items)
            {
                if (!item->isMap())
                    failAt(value_start, "the value of a merge key must be a mapping or a sequence of mappings");
                merges.push_back(item);
            }
        }
        else
        {
            failAt(value_start, "the value of a merge key must be a mapping or a sequence of mappings");
        }
    }

    /// Appends the pairs of the merged mappings whose keys the mapping does not have.
    /// The last merged mapping goes first, so its values win, as in the earlier versions.
    void finishMapping(YAMLNode & map, const VectorWithMemoryTracking<const YAMLNode *> & merges)
    {
        if (merges.empty())
            return;

        /// Nested merges copy the pairs again on every level, so the copies have the same budget as the aliases,
        /// and the bytes of the keys that are compared have the budget of the bytes of the aliases.
        for (const auto * merge : merges)
        {
            pairs_from_merges += merge->pairs.size();
            for (const auto & pair : merge->pairs)
                key_bytes_from_merges += keyText(*pair.first).size();
        }
        for (const auto & pair : map.pairs)
            key_bytes_from_merges += keyText(*pair.first).size();
        if (pairs_from_merges > YAMLDocument::max_nodes_from_aliases)
            fail(fmt::format("the merge keys copy more than {} pairs", YAMLDocument::max_nodes_from_aliases));
        if (key_bytes_from_merges > YAMLDocument::max_bytes_from_aliases)
            fail(fmt::format("the merge keys compare more than {} bytes of keys", YAMLDocument::max_bytes_from_aliases));

        SetWithMemoryTracking<std::string_view> keys;
        for (const auto & pair : map.pairs)
            keys.insert(keyText(*pair.first));

        for (auto it = merges.rbegin(); it != merges.rend(); ++it)
            for (const auto & pair : (*it)->pairs)
                if (keys.insert(keyText(*pair.first)).second)
                    map.pairs.push_back(pair);
    }

    static TagKind classifyResolvedTag(std::string_view prefix, std::string_view suffix)
    {
        static constexpr std::string_view merge_tag = "tag:yaml.org,2002:merge";
        auto equals = [&](std::string_view tag)
        { return prefix.size() + suffix.size() == tag.size() && tag.starts_with(prefix) && tag.ends_with(suffix); };
        if (prefix.empty() && suffix.empty())
            return TagKind::None;
        if (equals("?"))
            return TagKind::QuestionMark;
        if (equals(merge_tag))
            return TagKind::Merge;
        return TagKind::Other;
    }

    /// The meaning of a tag with the handle `handle` (`!`, `!!` or `!name!`) and the suffix, with the `%TAG` directives.
    /// The tag is not built, so that a long prefix used many times costs nothing.
    [[nodiscard]] TagKind classifyTag(std::string_view handle, std::string_view suffix) const
    {
        std::string_view prefix = handle;
        if (auto it = tag_handles.find(handle); it != tag_handles.end())
            prefix = it->second;
        else if (handle == "!!")
            prefix = "tag:yaml.org,2002:";
        return classifyResolvedTag(prefix, suffix);
    }

    /// The length of a character of a tag at the position, or 0. As in the earlier versions that used `yaml-cpp`:
    /// the word characters, `#;/?:@&=+$_.~*'()` and `%` with two hexadecimal digits, and also `,!` and `[]` in a verbatim tag.
    [[nodiscard]] size_t tagCharLength(size_t position, bool is_verbatim) const
    {
        if (position >= text.size())
            return 0;
        char c = text[position];
        if (isWordChar(c) || std::string_view("#;/?:@&=+$_.~*'()").contains(c))
            return 1;
        if (is_verbatim && std::string_view(",![]").contains(c))
            return 1;
        if (c == '%' && position + 2 < text.size() && isHexDigit(text[position + 1]) && isHexDigit(text[position + 2]))
            return 3;
        return 0;
    }

    /// `'` and `*` can be in a tag, but a tag glued to a single quoted scalar or to an alias would make the node empty,
    /// as it did in the earlier versions that used `yaml-cpp`, so such a tag is refused.
    void checkTagCharacters(size_t start) const
    {
        std::string_view tag = text.substr(start, pos - start);
        if (tag.find_first_of("'*") != std::string_view::npos)
            failAt(start, "a tag cannot have the characters `'` and `*`, separate the tag from the node with a space");
    }

    /// A tag at `!`. It ends at the first character that cannot be in a tag, and the node can follow without a space,
    /// as in the earlier versions that used `yaml-cpp` (`!!str"text"` is the string `text`).
    TagKind parseTag()
    {
        size_t start = pos;
        ++pos;
        if (!atEnd() && current() == '<')
        {
            /// A verbatim tag `!<...>`.
            ++pos;
            size_t name_start = pos;
            while (size_t length = tagCharLength(pos, true))
                pos += length;
            if (atEnd() || current() != '>')
                failAt(start, "a verbatim tag is not closed or has a character that cannot be in a tag");
            std::string_view name = text.substr(name_start, pos - name_start);
            ++pos;
            return classifyResolvedTag(name, {});
        }

        /// A handle has only word characters and ends with `!`: `!`, `!!` or `!name!`. Without it, the primary handle `!`.
        size_t name_start = pos;
        bool can_be_handle = true;
        while (!atEnd())
        {
            if (current() == '!')
            {
                if (!can_be_handle)
                    fail("a tag handle can have only word characters");
                break;
            }
            if (can_be_handle && isWordChar(current()))
            {
                ++pos;
                continue;
            }
            can_be_handle = false;
            size_t length = tagCharLength(pos, false);
            if (!length)
                break;
            pos += length;
        }
        std::string_view name = text.substr(name_start, pos - name_start);
        checkTagCharacters(start);

        if (can_be_handle && !atEnd() && current() == '!')
        {
            std::string_view handle = text.substr(start, pos + 1 - start);
            ++pos;
            size_t suffix_start = pos;
            while (size_t length = tagCharLength(pos, false))
                pos += length;
            if (pos == suffix_start)
                fail("a tag has a handle but no suffix");
            checkTagCharacters(start);
            return classifyTag(handle, text.substr(suffix_start, pos - suffix_start));
        }

        /// The non-specific tag `!`: not followed by any character of a tag.
        if (name.empty() && !can_be_handle)
            return TagKind::Other;
        static constexpr std::string_view primary_handle = "!";
        static constexpr std::string_view secondary_handle = "!!";
        /// `!` at the end of the text is `!!` with an empty suffix in `yaml-cpp`.
        if (name.empty())
            return classifyTag(secondary_handle, {});
        return classifyTag(primary_handle, name);
    }

    /// A directive, split into words as `yaml-cpp` did. `%YAML` and `%TAG` are checked, other directives are ignored.
    void parseDirective()
    {
        size_t line_end = text.find('\n', pos);
        std::string_view line = text.substr(pos, line_end == std::string_view::npos ? std::string_view::npos : line_end - pos);
        pos += line.size();
        size_t name_end = 1;
        while (name_end < line.size() && !isBlank(line[name_end]))
            ++name_end;
        std::string_view name = line.substr(1, name_end - 1);
        bool is_tag = name == "TAG";
        bool is_yaml = name == "YAML";
        if (!is_tag && !is_yaml)
            return;
        /// Only the first two words are kept: a third one is already an error, and the line can be as long as the file.
        std::array<std::string_view, 2> words;
        size_t num_words = 0;
        size_t i = name_end;
        while (i < line.size() && num_words <= words.size())
        {
            while (i < line.size() && isBlank(line[i]))
                ++i;
            if (i >= line.size() || line[i] == '#')
                break;
            size_t word_start = i;
            while (i < line.size() && !isBlank(line[i]))
                ++i;
            if (num_words < words.size())
                words[num_words] = line.substr(word_start, i - word_start);
            ++num_words;
        }
        if (is_yaml)
        {
            /// One directive, `major.minor` with a major version of 1 or less, and a minor version that fits in `int`
            /// (at most 9 digits here), as `yaml-cpp` required.
            if (num_words != 1)
                failAt(pos - line.size(), "a `%YAML` directive must have exactly one argument");
            if (has_yaml_directive)
                failAt(pos - line.size(), "the `%YAML` directive is repeated");
            has_yaml_directive = true;
            std::string_view version = words[0];
            size_t major_end = 0;
            while (major_end < version.size() && version[major_end] >= '0' && version[major_end] <= '9')
                ++major_end;
            size_t minor_start = major_end + 1;
            bool is_valid = major_end > 0 && minor_start < version.size() && version.size() - minor_start <= 9;
            for (size_t j = minor_start; is_valid && j < version.size(); ++j)
                is_valid = version[j] >= '0' && version[j] <= '9';
            if (!is_valid)
                failAt(pos - line.size(), fmt::format("bad YAML version `{}`", shortName(version)));
            std::string_view major = version.substr(0, major_end);
            major.remove_prefix(std::min(major.find_first_not_of('0'), major.size()));
            if (major.size() > 1 || (major.size() == 1 && major[0] > '1'))
                failAt(pos - line.size(), "the major YAML version is more than 1");
            return;
        }
        if (num_words != 2 || !words[0].starts_with('!') || !words[0].ends_with('!'))
            failAt(pos - line.size(), "a `%TAG` directive must have a handle and a prefix");
        if (!tag_handles.emplace(words[0], words[1]).second)
            failAt(pos - line.size(), fmt::format("the tag handle `{}` is declared more than once", shortName(words[0])));
    }

    void parseProperties(Properties & properties)
    {
        while (atPropertyStart())
        {
            size_t start = pos;
            if (current() == '!')
            {
                /// A tag that resolves to the empty string does not count, as in `yaml-cpp`.
                if (properties.tag_kind != TagKind::None)
                    failAt(start, "a node has more than one tag");
                properties.has_tag = true;
                properties.tag_kind = parseTag();
            }
            else
            {
                ++pos;
                std::string_view name = parseAnchorName(start);
                if (properties.has_anchor)
                    failAt(start, "a node has more than one anchor");
                properties.has_anchor = true;
                auto it = anchors.find(name);
                if (it == anchors.end())
                    it = anchors.emplace(StringWithMemoryTracking(name), Anchor{}).first;
                properties.anchor = &it->second;
                ++anchor_count;
                properties.anchor_id = anchor_count;
                /// The node of the anchor is not finished yet, so an alias to it inside the node is an error.
                it->second = Anchor{.node = nullptr, .id = properties.anchor_id};
            }
            skipBlanks();
        }
    }

    /// The name of an anchor or an alias after `&` or `*` at `start`: any characters but blanks and flow indicators.
    /// As in the earlier versions that used `yaml-cpp`, `[` and `{` cannot follow it.
    std::string_view parseAnchorName(size_t start)
    {
        size_t name_start = pos;
        while (!atEnd() && !isBlank(current()) && current() != '\n' && !isFlowIndicator(current()))
            ++pos;
        if (pos == name_start)
            failAt(start, text[start] == '&' ? "an anchor has no name" : "an alias has no name");
        if (!atEnd() && (current() == '[' || current() == '{'))
            fail("an anchor or an alias cannot be followed by `[` or `{`");
        return text.substr(name_start, pos - name_start);
    }

    YAMLNode * parseAlias(const Properties & properties)
    {
        size_t start = pos;
        if (!properties.empty())
            fail("an alias cannot have an anchor or a tag");
        ++pos;
        std::string_view name = parseAnchorName(start);

        auto it = anchors.find(name);
        if (it == anchors.end())
            failAt(start, fmt::format("the alias `*{}` refers to an unknown anchor", shortName(name)));
        YAMLNode * node = it->second.node;
        if (!node)
            failAt(
                start, fmt::format("the alias `*{}` refers to a node that contains it", shortName(name)), ErrorCodes::TOO_DEEP_RECURSION);

        nodes_from_aliases += node->expanded_size;
        bytes_from_aliases += node->expanded_bytes;
        if (nodes_from_aliases > YAMLDocument::max_nodes_from_aliases)
            failAt(start, fmt::format("the aliases expand to more than {} nodes", YAMLDocument::max_nodes_from_aliases));
        if (bytes_from_aliases > YAMLDocument::max_bytes_from_aliases)
            failAt(start, fmt::format("the aliases expand to more than {} bytes of scalars", YAMLDocument::max_bytes_from_aliases));
        return node;
    }

    [[nodiscard]] bool canStartPlain(bool in_flow) const
    {
        if (atEnd())
            return false;
        char c = current();
        if (isBlank(c) || c == '\n')
            return false;
        if (c == '-' || c == '?' || c == ':')
            return !isBlankOrBreakOrEndAt(1) && !(in_flow && isFlowIndicator(peek(1)));
        return !std::string_view(",[]{}#&*!|>'\"%@`").contains(c);
    }

    /// Finds the `:` after an implicit key that starts at the current position on the current line.
    [[nodiscard]] std::optional<size_t> findImplicitKeyColon() const
    {
        if (atEnd())
            return {};
        size_t p = pos;
        char first = current();

        auto colon_after = [&](size_t after) -> std::optional<size_t>
        {
            while (after < text.size() && isBlank(text[after]))
                ++after;
            if (after < text.size() && text[after] == ':' && isBlankOrBreakOrEndAtPosition(after + 1))
                return after;
            return {};
        };

        if (first == '"' || first == '\'')
        {
            ++p;
            while (true)
            {
                if (p >= text.size() || text[p] == '\n')
                    return {};
                if (first == '\'' && text[p] == '\'')
                {
                    if (p + 1 < text.size() && text[p + 1] == '\'')
                    {
                        p += 2;
                        continue;
                    }
                    break;
                }
                if (first == '"' && text[p] == '\\')
                {
                    if (p + 1 >= text.size() || text[p + 1] == '\n')
                        return {};
                    p += 2;
                    continue;
                }
                if (first == '"' && text[p] == '"')
                    break;
                ++p;
            }
            return colon_after(p + 1);
        }

        if (first == '*')
        {
            ++p;
            while (p < text.size() && !isBlank(text[p]) && text[p] != '\n' && !isFlowIndicator(text[p]))
                ++p;
            return colon_after(p);
        }

        if (!canStartPlain(false))
            return {};

        for (; p < text.size() && text[p] != '\n'; ++p)
        {
            if (text[p] == ':' && isBlankOrBreakOrEndAtPosition(p + 1))
                return p;
            if (text[p] == '#' && isBlank(text[p - 1]))
                return {};
        }
        return {};
    }

    UInt32 parseHex(size_t digits)
    {
        UInt32 value = 0;
        for (size_t i = 0; i < digits; ++i)
        {
            if (atEnd())
                fail("an escape sequence is not finished");
            char c = current();
            if (!isHexDigit(c))
                fail("an escape sequence has a character that is not a hexadecimal digit");
            UInt32 digit = 0;
            if (c >= '0' && c <= '9')
                digit = c - '0';
            else if (c >= 'a' && c <= 'f')
                digit = c - 'a' + 10;
            else
                digit = c - 'A' + 10;
            value = value * 16 + digit;
            ++pos;
        }
        return value;
    }

    /// An escape sequence of a double quoted scalar, at the character after `\`.
    void parseEscape(String & out, size_t start)
    {
        if (atEnd())
            failAt(start, "a double quoted scalar is not closed");
        char escape = current();
        ++pos;
        switch (escape)
        {
            case '0': out += '\0'; break;
            case 'a': out += '\a'; break;
            case 'b': out += '\b'; break;
            case 't': out += '\t'; break;
            case '\t': out += '\t'; break;
            case 'n': out += '\n'; break;
            case 'v': out += '\v'; break;
            case 'f': out += '\f'; break;
            case 'r': out += '\r'; break;
            case 'e': out += '\x1B'; break;
            case ' ': out += ' '; break;
            case '"': out += '"'; break;
            case '\'': out += '\''; break;
            case '/': out += '/'; break;
            case '\\': out += '\\'; break;
            /// The single byte 0x85, not U+0085 in UTF-8, as in the earlier versions that used `yaml-cpp`.
            case 'N': out += '\x85'; break;
            case '_': appendUTF8(out, 0xA0); break;
            case 'L': appendUTF8(out, 0x2028); break;
            case 'P': appendUTF8(out, 0x2029); break;
            case 'x':
            case 'u':
            case 'U':
            {
                UInt32 code_point = parseHex(escape == 'x' ? 2 : (escape == 'u' ? 4 : 8));
                if ((code_point >= 0xD800 && code_point <= 0xDFFF) || code_point > 0x10FFFF)
                    failAt(pos, fmt::format("an escape sequence is not a valid Unicode code point: {}", code_point));
                appendUTF8(out, code_point);
                break;
            }
            default:
                failAt(pos - 1, fmt::format("unknown escape character `{}`", escape));
        }
    }

    enum class Folding : uint8_t
    {
        /// A literal block scalar `|`: the line breaks are kept.
        Literal,
        /// A folded block scalar `>`.
        Folded,
        /// A quoted scalar: one line break is a space, more are newlines.
        Flow,
    };

    /// The content of a quoted or a block scalar, with the algorithm of `ScanScalar` of `yaml-cpp`, so that the values
    /// are the same as in the earlier versions, also where they differ from the YAML specification
    /// (the line breaks and the spaces at the end of a scalar, and the lines with only spaces).
    /// `quote` is the quote of a quoted scalar, which starts after the opening quote, and stops after the closing one.
    /// A block scalar (`quote` is 0) starts at the line break after its header, and stops after the indentation
    /// of the first line that is less indented than `indent` and not empty, or at the end of the text.
    /// `chomping` is `-` (strip), `+` (keep) or 0 (clip).
    String scanScalar(char quote, Folding folding, Int64 indent, bool detect_indent, char chomping, size_t start)
    {
        bool found_non_empty_line = false;
        bool past_opening_break = folding == Folding::Flow;
        bool empty_line = false;
        bool more_indented = false;
        size_t folded_line_breaks = 0;
        bool folded_line_breaks_started_more_indented = false;
        size_t last_escaped = String::npos;
        String out;

        /// The closing quote; for a block scalar, the end of the text.
        auto at_scalar_end = [&]
        {
            if (atEnd())
                return quote == 0;
            if (quote == 0 || current() != quote)
                return false;
            return quote == '"' || peek(1) != '\'';
        };

        while (!atEnd())
        {
            /// The content of a line.
            size_t last_non_blank = out.size();
            bool escaped_line_break = false;
            while (!at_scalar_end() && !atEnd() && current() != '\n')
            {
                if (quote && column() == 0 && atDocumentMarker())
                    failAt(start, "a document marker inside a quoted scalar");
                found_non_empty_line = true;
                past_opening_break = true;

                if (quote == '"' && current() == '\\' && peek(1) == '\n')
                {
                    /// An escaped line break joins the lines without a space and keeps the blanks before it.
                    ++pos;
                    last_non_blank = out.size();
                    last_escaped = out.size();
                    escaped_line_break = true;
                    break;
                }
                if (quote == '"' && current() == '\\')
                {
                    ++pos;
                    parseEscape(out, start);
                    last_non_blank = out.size();
                    last_escaped = out.size();
                    continue;
                }
                if (quote == '\'' && current() == '\'')
                {
                    /// `''` is a quote, the closing quote was checked above.
                    pos += 2;
                    out += '\'';
                    last_non_blank = out.size();
                    last_escaped = out.size();
                    continue;
                }

                char c = current();
                ++pos;
                out += c;
                if (!isBlank(c))
                    last_non_blank = out.size();
            }

            if (atEnd())
            {
                if (quote)
                    failAt(start, quote == '"' ? "a double quoted scalar is not closed" : "a single quoted scalar is not closed");
                break;
            }
            if (at_scalar_end())
            {
                ++pos;
                break;
            }

            if (folding == Folding::Flow)
                out.resize(last_non_blank);

            /// The line break and the indentation of the next line.
            nextLine();
            while (!atEnd() && current() == ' ' && (column() < indent || (detect_indent && !found_non_empty_line)))
                ++pos;
            if (detect_indent && !found_non_empty_line)
                indent = std::max(indent, column());
            while (!atEnd() && isBlank(current()))
            {
                if (!quote)
                {
                    if (current() == '\t' && column() < indent)
                        fail("tabs are not allowed in indentation");
                    break;
                }
                ++pos;
            }

            bool next_empty_line = !atEnd() && current() == '\n';
            bool next_more_indented = !atEnd() && isBlank(current());
            if (folding == Folding::Folded && folded_line_breaks == 0 && next_empty_line)
                folded_line_breaks_started_more_indented = more_indented;

            /// A block scalar starts with a line break, which is not content.
            if (past_opening_break)
            {
                switch (folding)
                {
                    case Folding::Literal:
                        out += '\n';
                        break;
                    case Folding::Folded:
                        if (!empty_line && !next_empty_line && !more_indented && !next_more_indented && column() >= indent)
                            out += ' ';
                        else if (next_empty_line)
                            ++folded_line_breaks;
                        else
                            out += '\n';

                        if (!next_empty_line && folded_line_breaks > 0)
                        {
                            out.append(folded_line_breaks - 1, '\n');
                            if (folded_line_breaks_started_more_indented || next_more_indented || !found_non_empty_line)
                                out += '\n';
                            folded_line_breaks = 0;
                        }
                        break;
                    case Folding::Flow:
                        if (next_empty_line)
                            out += '\n';
                        else if (!empty_line && !escaped_line_break)
                            out += ' ';
                        break;
                }
            }

            empty_line = next_empty_line;
            more_indented = next_more_indented;
            past_opening_break = true;

            if (!empty_line && column() < indent)
                break;
        }

        if (chomping != '+')
        {
            size_t last = out.find_last_not_of('\n');
            if (last_escaped != String::npos && (last == String::npos || last < last_escaped))
                last = last_escaped;
            if (last == String::npos)
                out.clear();
            else if (chomping == '-' && last < out.size())
                out.resize(last + 1);
            else if (chomping != '-' && last + 1 < out.size())
                out.resize(last + 2);
        }
        return out;
    }

    String parseQuoted()
    {
        size_t start = pos;
        char quote = current();
        ++pos;
        return scanScalar(quote, Folding::Flow, 0, false, 0, start);
    }

    /// Looks at the lines after the current line break for the continuation of a plain scalar.
    /// Returns the number of empty lines before it, or nothing if the scalar ends.
    /// `min_indent` is the smallest indentation of a continuation line, unless in a flow collection.
    std::optional<size_t> findPlainContinuation(
        Int64 min_indent, bool in_flow, size_t & next_pos, size_t & next_line_start) const
    {
        size_t p = pos;
        size_t empty_lines = 0;
        while (p < text.size() && text[p] == '\n')
        {
            size_t line_begin = p + 1;
            size_t spaces_end = line_begin;
            while (spaces_end < text.size() && text[spaces_end] == ' ')
                ++spaces_end;
            /// As in the earlier versions that used `yaml-cpp`, also on the empty lines after a plain scalar.
            if (!in_flow && static_cast<Int64>(spaces_end - line_begin) < min_indent && spaces_end < text.size()
                && text[spaces_end] == '\t')
                failAt(spaces_end, "tabs are not allowed in indentation");
            size_t content = spaces_end;
            while (content < text.size() && isBlank(text[content]))
                ++content;
            if (content >= text.size())
                return {};
            if (text[content] == '\n')
            {
                ++empty_lines;
                p = content;
                continue;
            }

            Int64 indent = static_cast<Int64>(spaces_end - line_begin);
            if (!in_flow && indent < min_indent)
                return {};
            if (text[content] == '#')
                return {};
            if (indent == 0 && isDocumentMarkerAtPosition(line_begin))
                return {};
            if (in_flow && isFlowIndicator(text[content]))
                return {};
            if (in_flow && text[content] == ':'
                && (isBlankOrBreakOrEndAtPosition(content + 1) || isFlowIndicator(text[content + 1])))
                return {};

            next_pos = content;
            next_line_start = line_begin;
            return empty_lines;
        }
        return {};
    }

    /// A plain scalar. In the block context, the continuation lines must be indented more than `parent_indent`.
    YAMLNode * parsePlain(Int64 parent_indent, bool in_flow, const Properties & properties)
    {
        String value;
        while (true)
        {
            size_t segment_start = pos;
            size_t segment_end = pos;
            while (!atEnd() && current() != '\n')
            {
                char c = current();
                if (in_flow && c == '?')
                    fail("`?` in a plain scalar in a flow collection is not supported, as in the earlier versions: quote the scalar");
                if (c == ':')
                {
                    char next = peek(1);
                    if (isBlankOrBreakOrEndAt(1) || (in_flow && isFlowIndicator(next)))
                    {
                        /// A key on a continuation line of a scalar,
                        /// or after a scalar on the same line in a flow collection.
                        if (!in_flow)
                            fail("a mapping value is not allowed here");
                        break;
                    }
                }
                if (in_flow && isFlowIndicator(c))
                    break;
                if (atComment())
                    break;
                ++pos;
                if (!isBlank(c))
                    segment_end = pos;
            }
            value.append(text.substr(segment_start, segment_end - segment_start));

            if (atEnd() || current() != '\n')
                break;

            size_t next_pos = 0;
            size_t next_line_start = 0;
            auto empty_lines = findPlainContinuation(parent_indent + 1, in_flow, next_pos, next_line_start);
            if (!empty_lines)
                break;
            if (*empty_lines == 0)
                value += ' ';
            else
                value.append(*empty_lines, '\n');
            moveTo(next_pos, next_line_start);
        }
        return makePlain(std::move(value), properties);
    }

    /// A literal (`|`) or folded (`>`) block scalar. Returns at the next line with content.
    YAMLNode * parseBlockScalar(Int64 parent_indent)
    {
        size_t start = pos;
        bool is_literal = current() == '|';
        ++pos;
        char chomping = 0;
        Int64 indentation_indicator = 0;
        for (size_t i = 0; i < 2 && !atEnd(); ++i)
        {
            char c = current();
            if ((c == '-' || c == '+') && !chomping)
                chomping = c;
            else if (c >= '1' && c <= '9' && !indentation_indicator)
                indentation_indicator = c - '0';
            else if (c == '0')
                fail("the indentation indicator of a block scalar cannot be 0");
            else
                break;
            ++pos;
        }
        skipBlanks();
        if (!atLineEnd())
            fail("unexpected characters after the header of a block scalar");
        skipComment();
        if (atEnd())
            return makeScalar({});

        /// The indentation of the content is relative to the enclosing collection, as in the earlier versions.
        Int64 indent = std::max<Int64>(parent_indent, 0) + (indentation_indicator ? indentation_indicator : 1);
        String out = scanScalar(0, is_literal ? Folding::Literal : Folding::Folded, indent, !indentation_indicator, chomping, start);

        /// The end of the scalar is after the indentation of a line with content, or at the end of the text.
        if (!atEnd())
        {
            pos = line_start;
            skipLinesFromLineStart();
        }
        return makeScalar(std::move(out));
    }

    /// A node of a flow collection, or null if it is empty. `is_json_key` says that `:` may follow it without a space.
    YAMLNode * parseFlowNode(size_t depth, bool & is_merge_key, bool & is_json_key)
    {
        is_merge_key = false;
        is_json_key = false;
        Properties properties;
        /// The anchor and the tag can be on different lines.
        while (atPropertyStart())
        {
            parseProperties(properties);
            skipFlowSeparation();
        }
        if (atEnd())
            fail("a flow collection is not closed");

        char c = current();
        YAMLNode * node = nullptr;
        if (c == '[' || c == '{')
        {
            node = parseFlowCollection(depth + 1);
            is_json_key = true;
        }
        else if (c == '"' || c == '\'')
        {
            node = makeQuoted(parseQuoted(), properties);
            is_json_key = true;
        }
        else if (c == '*')
        {
            node = parseAlias(properties);
            is_merge_key = isMergeKey(node);
            return node;
        }
        else if (isFlowIndicator(c) || (c == ':' && (isBlankOrBreakOrEndAt(1) || isFlowIndicator(peek(1)))))
        {
            if (properties.empty())
                return nullptr;
            node = makeEmpty(properties);
        }
        else if (canStartPlain(true))
        {
            node = parsePlain(0, true, properties);
        }
        else
        {
            fail(fmt::format("unexpected character `{}`", c));
        }
        is_merge_key = isMergeKey(node);
        return applyProperties(node, properties);
    }

    /// Skips blanks, line breaks and comments between the nodes of a flow collection.
    void skipFlowSeparation()
    {
        while (!atEnd())
        {
            char c = current();
            if (isBlank(c))
            {
                ++pos;
            }
            else if (c == '\n')
            {
                nextLine();
                if (atDocumentMarker())
                    fail("a document marker inside a flow collection");
            }
            else if (atComment())
            {
                skipComment();
            }
            else
            {
                break;
            }
        }
    }

    YAMLNode * parseFlowCollection(size_t depth)
    {
        checkDepth(depth);
        size_t start = pos;
        bool is_sequence = current() == '[';
        char close = is_sequence ? ']' : '}';
        ++pos;

        YAMLNode & collection = newNode(is_sequence ? YAMLNode::Type::Sequence : YAMLNode::Type::Map);
        VectorWithMemoryTracking<const YAMLNode *> merges;
        while (true)
        {
            skipFlowSeparation();
            if (atEnd())
                failAt(start, "a flow collection is not closed");
            if (current() == close)
            {
                ++pos;
                break;
            }
            if (atExplicitKey(true))
                fail("explicit mapping keys (`?`) are not supported");

            size_t entry_start = pos;
            bool is_merge_key = false;
            bool is_json_key = false;
            YAMLNode * first = parseFlowNode(depth, is_merge_key, is_json_key);
            skipFlowSeparation();

            YAMLNode * value = nullptr;
            bool has_value = false;
            if (!atEnd() && current() == ':' && (is_json_key || isBlankOrBreakOrEndAt(1) || isFlowIndicator(peek(1))))
            {
                if (first && (first->isSequence() || first->isMap()))
                    failAt(entry_start, "a collection cannot be a mapping key");
                if (first)
                    checkImplicitKey(entry_start, pos);
                ++pos;
                if (!is_json_key && !atEnd() && (current() == '[' || current() == '{'))
                    fail("a value in a flow mapping must be separated from `:` by a space");
                skipFlowSeparation();
                size_t value_start = pos;
                bool unused_merge = false;
                bool unused_json = false;
                /// A single pair in a flow sequence is a mapping, a level deeper.
                if (is_sequence)
                    checkDepth(depth + 1);
                value = parseFlowNode(is_sequence ? depth + 1 : depth, unused_merge, unused_json);
                if (!value)
                    value = makeEmpty({});
                has_value = true;
                if (!first)
                    failAt(entry_start, "empty mapping keys are not supported");

                if (is_sequence)
                {
                    /// A single pair in a flow sequence is a mapping.
                    YAMLNode & pair_map = newNode(YAMLNode::Type::Map);
                    VectorWithMemoryTracking<const YAMLNode *> pair_merges;
                    addPair(pair_map, pair_merges, first, value, is_merge_key, value_start);
                    finishMapping(pair_map, pair_merges);
                    finishCollection(pair_map, entry_start);
                    collection.items.push_back(&pair_map);
                }
                else
                {
                    addPair(collection, merges, first, value, is_merge_key, value_start);
                }
            }

            if (!has_value)
            {
                if (!first)
                    fail(fmt::format("unexpected character `{}`", atEnd() ? ' ' : current()));
                if (is_sequence)
                {
                    collection.items.push_back(first);
                }
                else
                {
                    if (first->isSequence() || first->isMap())
                        failAt(entry_start, "a collection cannot be a mapping key");
                    /// A key without a value is an implicit key too.
                    checkImplicitKey(entry_start, pos);
                    addPair(collection, merges, first, makeEmpty({}), is_merge_key, entry_start);
                }
            }

            skipFlowSeparation();
            if (atEnd())
                failAt(start, "a flow collection is not closed");
            if (current() == ',')
            {
                if (column() == 0)
                    fail("`,` at the start of a line in a flow collection is not supported, as in the earlier versions");
                ++pos;
                continue;
            }
            if (current() != close)
                fail(fmt::format("expected `,` or `{}`", close));
        }

        finishMapping(collection, merges);
        finishCollection(collection, start);
        return &collection;
    }

    /// A key of a block mapping, which is on one line and is followed by `:` at `colon`.
    YAMLNode * parseImplicitKey(const Properties & properties, size_t colon, bool & is_merge_key)
    {
        char c = current();
        YAMLNode * key = nullptr;
        if (c == '*')
        {
            key = parseAlias(properties);
            is_merge_key = isMergeKey(key);
            return key;
        }

        if (c == '"' || c == '\'')
        {
            key = makeQuoted(parseQuoted(), properties);
        }
        else
        {
            size_t end = colon;
            while (end > pos && isBlank(text[end - 1]))
                --end;
            String value(text.substr(pos, end - pos));
            pos = colon;
            key = makePlain(std::move(value), properties);
        }
        is_merge_key = isMergeKey(key);
        return applyProperties(key, properties);
    }

    /// An implicit key, from its anchor or tag to the `:`, is on one line and has at most `max_implicit_key_length`
    /// characters, as in the earlier versions that used `yaml-cpp`.
    void checkImplicitKey(size_t key_start, size_t colon) const
    {
        if (colon - key_start > YAMLDocument::max_implicit_key_length)
            failAt(key_start, fmt::format("an implicit mapping key is longer than {} characters", YAMLDocument::max_implicit_key_length));
        /// Only the key is searched, so that many keys on one line take linear time.
        if (text.substr(key_start, colon - key_start).contains('\n'))
            failAt(key_start, "an implicit mapping key must be on one line");
    }

    YAMLNode * parseBlockMapping(Int64 indent, size_t first_key_start, const Properties & first_key_properties, size_t depth)
    {
        checkDepth(depth);
        size_t start = pos;
        YAMLNode & map = newNode(YAMLNode::Type::Map);
        VectorWithMemoryTracking<const YAMLNode *> merges;
        bool is_first = true;
        while (true)
        {
            Properties key_properties;
            size_t key_start = is_first ? first_key_start : pos;
            if (is_first)
                key_properties = first_key_properties;
            else if (atPropertyStart())
                parseProperties(key_properties);
            is_first = false;

            if (atBlockSequenceEntry())
                fail("expected a mapping key, found a sequence entry");
            if (atExplicitKey(false))
                fail("explicit mapping keys (`?`) are not supported");
            if (!atEnd() && current() == ':' && isBlankOrBreakOrEndAt(1))
                fail("empty mapping keys are not supported");

            auto colon = findImplicitKeyColon();
            if (!colon)
            {
                if (!atEnd() && (current() == '[' || current() == '{'))
                    fail("a collection cannot be a mapping key");
                fail("expected a mapping key followed by `:`");
            }
            checkImplicitKey(key_start, *colon);

            bool is_merge_key = false;
            YAMLNode * key = parseImplicitKey(key_properties, *colon, is_merge_key);
            skipBlanks();
            if (atEnd() || current() != ':')
                fail("expected `:` after a mapping key");
            ++pos;

            skipBlanks();
            size_t value_start = pos;
            YAMLNode * value = parseBlockNode(indent, false, true, depth);
            addPair(map, merges, key, value, is_merge_key, value_start);

            if (atEnd() || atDocumentMarker() || column() < indent)
                break;
            if (column() > indent)
                fail("bad indentation of a mapping entry");
        }
        finishMapping(map, merges);
        finishCollection(map, start);
        return &map;
    }

    YAMLNode * parseBlockSequence(Int64 indent, size_t depth)
    {
        checkDepth(depth);
        size_t start = pos;
        YAMLNode & sequence = newNode(YAMLNode::Type::Sequence);
        while (true)
        {
            ++pos;
            sequence.items.push_back(parseBlockNode(indent, true, false, depth));

            if (atEnd() || atDocumentMarker() || column() < indent)
                break;
            if (column() > indent)
                fail("bad indentation of a sequence entry");
            if (!atBlockSequenceEntry())
                break;
        }
        finishCollection(sequence, start);
        return &sequence;
    }

    /// The properties on the lines before a node that is not a block collection, and the properties of the node,
    /// can have only one tag and one anchor, as in the earlier versions that used `yaml-cpp`.
    void checkInheritedProperties(const Properties & inherited, const Properties & own, bool is_alias) const
    {
        if (is_alias && !inherited.empty())
            fail("an alias cannot have an anchor or a tag");
        if (inherited.tag_kind != TagKind::None && own.has_tag)
            fail("a node has more than one tag");
        if (inherited.has_anchor && own.has_anchor)
            fail("a node has more than one anchor");
    }

    /// A block node after an indicator (`-`, `:`, `---`) or at the start of a line.
    /// `parent_indent` is the indentation of the enclosing block collection, -1 at the top level.
    /// `allow_compact`: a block collection can start at the current position.
    /// `allow_sequence_at_parent_indent`: the value of a mapping can be a sequence at the indentation of its key.
    /// `inherited` are the properties on the lines before the node: their tag applies to a scalar.
    YAMLNode * parseBlockNode(
        Int64 parent_indent,
        bool allow_compact,
        bool allow_sequence_at_parent_indent,
        size_t depth,
        const Properties * inherited = nullptr)
    {
        size_t separation_start = pos;
        skipBlanks();
        size_t node_start = pos;
        Int64 node_column = column();
        Properties properties;
        if (atPropertyStart())
            parseProperties(properties);

        /// The properties of this line and of the lines before it, which `yaml-cpp` gave to one node.
        Properties scalar_properties = properties;
        if (inherited && !properties.has_tag && inherited->has_tag)
        {
            scalar_properties.has_tag = true;
            scalar_properties.tag_kind = inherited->tag_kind;
        }
        if (inherited && !properties.has_anchor && inherited->has_anchor)
        {
            scalar_properties.has_anchor = true;
            scalar_properties.anchor = inherited->anchor;
            scalar_properties.anchor_id = inherited->anchor_id;
        }

        /// In `yaml-cpp`, an anchor or a tag where a key could start (at the start of a line or after `- `) sets
        /// the indentation that a plain or block scalar after it on the same line is relative to.
        /// A tab before the anchor or the tag disables this, as it disables keys there.
        Int64 scalar_parent_indent = parent_indent;
        if (allow_compact && !properties.empty() && node_column > parent_indent
            && !text.substr(separation_start, node_start - separation_start).contains('\t'))
            scalar_parent_indent = node_column;

        if (atLineEnd())
        {
            if (inherited)
                checkInheritedProperties(*inherited, properties, false);
            skipToNextContentLine();
            if (!atEnd() && !atDocumentMarker())
            {
                Int64 indent = column();
                bool is_sequence_at_parent_indent
                    = allow_sequence_at_parent_indent && indent == parent_indent && atBlockSequenceEntry();
                if (indent > parent_indent || is_sequence_at_parent_indent)
                {
                    /// The line with only an anchor or a tag is counted as a level of nesting,
                    /// so that many such lines cannot exhaust the stack.
                    size_t content_depth = properties.empty() ? depth : depth + 1;
                    checkDepth(content_depth);
                    YAMLNode * node = parseBlockNode(
                        parent_indent, true, allow_sequence_at_parent_indent, content_depth, &scalar_properties);
                    return applyProperties(node, properties);
                }
            }
            /// `yaml-cpp` made a document with only an anchor or a tag null.
            if (parent_indent < 0 && atEnd())
                return applyProperties(&newNode(YAMLNode::Type::Null), properties);
            return applyProperties(makeEmpty(scalar_properties), properties);
        }

        char c = current();
        if (c == '|' || c == '>')
        {
            if (inherited)
                checkInheritedProperties(*inherited, properties, false);
            YAMLNode * node = parseBlockScalar(scalar_parent_indent);
            if (node->scalar == "<<" && scalar_properties.makesMergeKey(false))
                merge_keys.insert(node);
            return applyProperties(node, properties);
        }

        /// A tab before a block collection on the same line would be its indentation.
        auto check_no_tab_before = [&]
        {
            if (text.substr(separation_start, node_start - separation_start).contains('\t'))
                fail("tabs are not allowed before a block collection on the same line");
        };

        if (atBlockSequenceEntry())
        {
            if (!allow_compact)
                fail("a block sequence cannot start on the same line as a mapping key");
            check_no_tab_before();
            if (!properties.empty())
                fail("a block sequence cannot start on the same line as its anchor or tag");
            return parseBlockSequence(column(), depth + 1);
        }

        if (atExplicitKey(false))
            fail("explicit mapping keys (`?`) are not supported");

        if (auto colon = findImplicitKeyColon())
        {
            if (!allow_compact)
                failAt(*colon, "a mapping value is not allowed here");
            check_no_tab_before();
            /// The anchor and the tag on the same line as the first key belong to the key.
            return parseBlockMapping(node_column, node_start, properties, depth + 1);
        }

        if (inherited)
            checkInheritedProperties(*inherited, properties, c == '*');
        YAMLNode * node = nullptr;
        if (c == '[' || c == '{')
            node = parseFlowCollection(depth + 1);
        else if (c == '"')
            node = makeQuoted(parseQuoted(), scalar_properties);
        else if (c == '\'')
            node = makeQuoted(parseQuoted(), scalar_properties);
        else if (c == '*')
            node = parseAlias(properties);
        else if (canStartPlain(false))
            node = parsePlain(scalar_parent_indent, false, scalar_properties);
        else
            fail(fmt::format("unexpected character `{}`", c));

        applyProperties(node, properties);
        skipToNextContentLine();
        return node;
    }
};

const YAMLNode * Reader::parseStream()
{
    skipLinesFromLineStart();

    bool has_directives = false;
    while (!atEnd() && column() == 0 && current() == '%')
    {
        has_directives = true;
        parseDirective();
        skipToNextContentLine();
    }

    const YAMLNode * root = nullptr;
    if (!atEnd() && atDocumentStart())
    {
        pos += 3;
        root = parseBlockNode(-1, false, false, 0);
    }
    else if (has_directives)
    {
        fail("expected `---` after the directives");
    }
    else if (!atEnd() && !atDocumentEnd())
    {
        root = parseBlockNode(-1, true, false, 0);
    }
    else
    {
        root = &newNode(YAMLNode::Type::Null);
    }

    /// Only empty documents can follow.
    bool has_next_document = false;
    while (!atEnd())
    {
        if (atDocumentMarker())
        {
            has_next_document = has_next_document || atDocumentStart();
            pos += 3;
            skipBlanks();
            if (!atLineEnd())
                fail("more than one document is not supported");
            skipToNextContentLine();
            continue;
        }
        if (has_next_document || (column() == 0 && current() == '%'))
            fail("more than one document is not supported");
        fail("unexpected content after the end of the document");
    }
    return root;
}

}

namespace
{

void checkText(std::string_view text, std::string_view error_prefix)
{
    if (text.size() > YAMLDocument::max_text_size)
        throw Exception(
            ErrorCodes::CANNOT_PARSE_YAML, "{}: the text is larger than {} bytes", error_prefix, YAMLDocument::max_text_size);

    /// The byte order marks of UTF-16 and UTF-32. A NUL byte, which the other encodings have, is refused below.
    if (text.starts_with("\xFE\xFF") || text.starts_with("\xFF\xFE"))
        throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "{}: only the UTF-8 encoding is supported", error_prefix);

    size_t nul = text.find('\0');
    if (nul != std::string_view::npos)
        throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "{}: the text has a NUL byte at offset {}", error_prefix, nul);

    /// `yaml-cpp` read the byte 0x04 as the end of the text in some places.
    size_t eot = text.find('\x04');
    if (eot != std::string_view::npos)
        throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "{}: the text has the byte 0x04 at offset {}", error_prefix, eot);

    /// `yaml-cpp` read the files in the text mode, which ends the text at the byte 0x1A on Windows.
    size_t sub = text.find('\x1A');
    if (sub != std::string_view::npos)
        throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "{}: the text has the byte 0x1A at offset {}", error_prefix, sub);
}

/// Every line break becomes `\n`, so that the parser does not deal with the others. The text only becomes shorter.
void normalizeLineBreaks(StringWithMemoryTracking & text, std::string_view error_prefix)
{
    size_t first_cr = text.find('\r');
    if (first_cr == String::npos)
        return;

    /// `yaml-cpp` read the lines around a `\r` alone differently when the text has also `\n`,
    /// so such text is refused instead of being read with another meaning.
    bool has_lone_cr = false;
    for (size_t i = first_cr; i != String::npos && !has_lone_cr; i = text.find('\r', i + 1))
        has_lone_cr = i + 1 >= text.size() || text[i + 1] != '\n';
    if (has_lone_cr && text.contains('\n'))
        throw Exception(
            ErrorCodes::CANNOT_PARSE_YAML, "{}: the text mixes line breaks `\\r` with `\\n`, use only one kind of line breaks", error_prefix);

    size_t out = first_cr;
    for (size_t i = first_cr; i < text.size(); ++i)
    {
        if (text[i] == '\r')
        {
            text[out] = '\n';
            if (i + 1 < text.size() && text[i + 1] == '\n')
                ++i;
        }
        else
        {
            text[out] = text[i];
        }
        ++out;
    }
    text.resize(out);
}

}

YAMLDocument::YAMLDocument(std::string_view text, std::string_view error_prefix)
{
    checkText(text, error_prefix);
    if (!text.contains('\r'))
    {
        parse(text, error_prefix);
        return;
    }
    StringWithMemoryTracking copy(text);
    normalizeLineBreaks(copy, error_prefix);
    parse(copy, error_prefix);
}

YAMLDocument::YAMLDocument(StringWithMemoryTracking && text, std::string_view error_prefix)
{
    StringWithMemoryTracking own_text = std::move(text);
    checkText(own_text, error_prefix);
    normalizeLineBreaks(own_text, error_prefix);
    parse(own_text, error_prefix);
}

void YAMLDocument::parse(std::string_view text, std::string_view error_prefix)
{
    size_t start = text.starts_with("\xEF\xBB\xBF") ? 3 : 0;
    Reader reader(text, start, error_prefix, nodes);
    root_node = reader.parseStream();
}

StringWithMemoryTracking readYAMLFile(const String & path)
{
    /// `O_NONBLOCK` makes the opening of a FIFO return at once, and the checks are done on the opened file,
    /// so the file cannot be replaced between the check and the read.
    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0)
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Unable to open YAML file {}", path);
    SCOPE_EXIT({ [[maybe_unused]] int err = ::close(fd); });

    struct stat file_stat{};
    if (::fstat(fd, &file_stat) != 0)
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Unable to read YAML file {}", path);
    if (!S_ISREG(file_stat.st_mode))
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "The YAML file {} is not a regular file", path);
    if (static_cast<UInt64>(file_stat.st_size) > YAMLDocument::max_text_size)
        throw Exception(
            ErrorCodes::CANNOT_PARSE_YAML, "The YAML file {} is larger than {} bytes", path, YAMLDocument::max_text_size);

    /// One more byte is asked for than the size: the file can grow, and the rest is refused instead of being ignored.
    StringWithMemoryTracking text;
    text.resize(static_cast<size_t>(file_stat.st_size) + 1);
    size_t bytes_read = 0;
    while (bytes_read < text.size())
    {
        ssize_t res = ::read(fd, text.data() + bytes_read, text.size() - bytes_read);
        if (res < 0 && errno == EINTR)
            continue;
        if (res < 0)
            throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Unable to read YAML file {}", path);
        if (res == 0)
            break;
        bytes_read += static_cast<size_t>(res);
    }
    if (bytes_read != static_cast<size_t>(file_stat.st_size))
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "The YAML file {} changed while it was read", path);
    text.resize(bytes_read);
    return text;
}

}
