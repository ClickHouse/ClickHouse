#include <Common/Exception.h>
#include <Common/HiddenSecret.h>
#include <Common/maskSensitiveQueryParameters.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/maskURIPassword.h>
#include <Common/StringUtils.h>
#include <Common/HashTable/HashMap.h>

#include <algorithm>
#include <array>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_STRING_SIZE;
}

/// Whether `authority` is `host [ ":" port ]` of RFC 3986, sections 3.2.2 and 3.2.3.
static constexpr bool isURIHostAndPort(std::string_view authority)
{
    auto is_reg_name_char = [](char c)
    {
        return isAlphaNumericASCII(c) || std::string_view("-._~!$&'()*+,;=").contains(c);
    };

    size_t host_end = 0;
    if (authority.starts_with('['))
    {
        host_end = authority.find(']');
        if (host_end == std::string_view::npos)
            return false;
        ++host_end;
    }
    else
    {
        for (; host_end < authority.length() && authority[host_end] != ':'; ++host_end)
        {
            if (authority[host_end] == '%')
            {
                if (host_end + 2 >= authority.length() || !isHexDigit(authority[host_end + 1]) || !isHexDigit(authority[host_end + 2]))
                    return false;
                host_end += 2;
            }
            else if (!is_reg_name_char(authority[host_end]))
            {
                return false;
            }
        }
    }

    std::string_view port = authority.substr(host_end);
    if (port.empty())
        return true;
    return port[0] == ':' && std::all_of(port.begin() + 1, port.end(), isNumericASCII);
}

/// The range `[begin, end)` of the password of the first URI in `text` that carries one, or `{npos, npos}`.
/// RFC 3986: the authority ends at the first '/', '?' or '#', and the password is its userinfo after the first ':'.
/// Input that breaks the grammar is masked more, never less:
/// - a raw '@' in the password: the userinfo runs to the last '@' of the authority (`u:pw@1@host` hides `pw@1`);
/// - an authority cut short by a raw '/', '?' or '#' in the password: it runs to the last '@' (`u:pa/ss@host`).
/// `authority_terminators` are where the consumer of the URI ends its userinfo. By default only '/', as the MongoDB
/// driver does, since the consumer of a text is not always known; pass `URI_AUTHORITY_TERMINATORS` for `Poco::URI`.
static constexpr std::pair<size_t, size_t> findURIPasswordRange(std::string_view text, std::string_view authority_terminators = "/")
{
    static constexpr std::string_view SEPARATOR = "://";

    for (size_t separator = text.find(SEPARATOR); separator != std::string_view::npos;
         separator = text.find(SEPARATOR, separator + SEPARATOR.length()))
    {
        size_t authority_begin = separator + SEPARATOR.length();
        size_t userinfo_bound = std::min(text.find_first_of(authority_terminators, authority_begin), text.length());
        std::string_view bounded = text.substr(authority_begin, userinfo_bound - authority_begin);

        if (size_t at_sign = bounded.rfind('@'); at_sign != std::string_view::npos)
        {
            if (size_t colon = bounded.find(':'); colon < at_sign)
                return {authority_begin + colon + 1, authority_begin + at_sign};
            continue;
        }

        size_t authority_end = std::min(text.find_first_of(URI_AUTHORITY_TERMINATORS, authority_begin), text.length());
        std::string_view authority = text.substr(authority_begin, authority_end - authority_begin);
        size_t colon = authority.find(':');

        if (colon == std::string_view::npos || isURIHostAndPort(authority))
            continue;

        if (size_t at_sign = text.rfind('@'); at_sign != std::string_view::npos && at_sign > authority_end)
            return {authority_begin + colon + 1, at_sign};
    }

    return {std::string_view::npos, std::string_view::npos};
}

bool maskAzureConnectionStringSecrets(String & str)
{
    static constexpr std::array<std::string_view, 2> secret_keys = {"AccountKey", "SharedAccessSignature"};
    auto is_secret_key = [](std::string_view key) { return std::ranges::find(secret_keys, key) != secret_keys.end(); };

    const bool has_url_delimiters = str.find_first_of("?#@") != String::npos;
    bool url_outside_values = false;
    String result;
    size_t copied = 0;
    bool masked = false;
    for (size_t part_begin = 0; part_begin <= str.length();)
    {
        const size_t part_end = std::min(str.find(';', part_begin), str.length());
        const std::string_view part = std::string_view(str).substr(part_begin, part_end - part_begin);
        const size_t equals = part.find('=');
        if (part.substr(0, equals).find_first_of(":/") != std::string_view::npos)
            url_outside_values = true;
        if (equals != std::string_view::npos
            && (is_secret_key(part.substr(0, equals)) || part.substr(equals + 1).find_first_of("?@") != std::string_view::npos))
        {
            const size_t value_begin = part_begin + equals + 1;
            result.append(str, copied, value_begin - copied);
            result.append(HIDDEN_SECRET);
            copied = part_end;
            masked = true;
        }
        part_begin = part_end + 1;
    }

    if (masked)
    {
        result.append(str, copied, String::npos);
        str = std::move(result);
    }

    if (str.find_first_of("?#@") != String::npos || (url_outside_values && has_url_delimiters))
    {
        str = HIDDEN_SECRET;
        return true;
    }
    return masked;
}

bool maskURIPassword(String & uri, std::string_view authority_terminators)
{
    auto [password_begin, password_end] = findURIPasswordRange(uri, authority_terminators);
    if (password_begin == String::npos)
        return false;

    uri.replace(password_begin, password_end - password_begin, HIDDEN_SECRET);
    return true;
}

bool maskMongoDBConnectionString(String & str)
{
    static constexpr std::array<std::string_view, 2> secret_options = {"tlscertificatekeyfilepassword", "sslclientcertificatekeypassword"};
    /// The properties the driver accepts besides `AWS_SESSION_TOKEN`; their names are case-insensitive too.
    static constexpr std::array<std::string_view, 6> public_properties
        = {"service_name", "canonicalize_host_name", "service_realm", "service_host", "environment", "token_resource"};

    auto equals = [](std::string_view name, std::string_view lowercase_name)
    {
        return std::ranges::equal(name, lowercase_name,
            [](char c, char expected) { return toLowerASCII(c) == expected; });
    };
    auto is_one_of = [&](std::string_view name, const auto & lowercase_names)
    {
        return std::any_of(
            lowercase_names.begin(), lowercase_names.end(), [&](std::string_view expected) { return equals(name, expected); });
    };

    std::vector<std::pair<size_t, size_t>> hidden;

    /// An option starts at the beginning of the string or right after a '?' or a '&'.
    for (size_t name_begin = 0; name_begin < str.length();)
    {
        size_t name_end = str.find_first_of("=?&", name_begin);
        if (name_end == String::npos)
            break;
        if (str[name_end] != '=')
        {
            name_begin = name_end + 1;
            continue;
        }

        size_t value_begin = name_end + 1;
        std::string_view name = std::string_view(str).substr(name_begin, name_end - name_begin);
        bool is_property_list = equals(name, "authmechanismproperties");
        bool is_secret = is_property_list || is_one_of(name, secret_options);
        /// Any other value also ends at a '?', so that one inside it, or inside the path, does not hide a later secret.
        size_t value_end = is_secret ? str.find('&', value_begin) : str.find_first_of("?&", value_begin);
        if (value_end == String::npos)
            value_end = str.length();

        /// A list of `name:value` separated by ',', which the driver splits after percent-decoding it.
        std::string_view value = std::string_view(str).substr(value_begin, value_end - value_begin);
        if (is_property_list && !value.contains('%'))
        {
            for (size_t entry_begin = 0; entry_begin < value.length();)
            {
                size_t entry_end = std::min(value.find(',', entry_begin), value.length());
                std::string_view entry = value.substr(entry_begin, entry_end - entry_begin);
                size_t colon = std::min(entry.find(':'), entry.length());
                if (!entry.empty() && !is_one_of(entry.substr(0, colon), public_properties))
                    hidden.emplace_back(value_begin + entry_begin + (colon < entry.length() ? colon + 1 : 0), value_begin + entry_end);
                entry_begin = entry_end + 1;
            }
        }
        else if (is_secret)
        {
            hidden.emplace_back(value_begin, value_end);
        }
        name_begin = value_end + 1;
    }

    /// The whole userinfo, like `maskURIUserinfo`, but with the password found as the driver reads it.
    if (auto [password_begin, password_end] = findURIPasswordRange(str); password_begin != String::npos)
    {
        hidden.emplace_back(str.rfind("://", password_begin) + std::string_view("://").size(), password_end);
    }
    else if (size_t authority_begin = findURIAuthority(str); authority_begin != String::npos)
    {
        size_t authority_end = std::min(str.find_first_of(URI_AUTHORITY_TERMINATORS, authority_begin), str.length());
        if (size_t at_sign = str.rfind('@', authority_end); at_sign != String::npos && at_sign > authority_begin && at_sign < authority_end)
            hidden.emplace_back(authority_begin, at_sign);
    }

    if (hidden.empty())
        return false;

    std::ranges::sort(hidden);

    String result;
    size_t copied = 0;
    for (size_t i = 0; i < hidden.size();)
    {
        auto [range_begin, range_end] = hidden[i];
        for (++i; i < hidden.size() && hidden[i].first <= range_end; ++i)
            range_end = std::max(range_end, hidden[i].second);

        result.append(str, copied, range_begin - copied);
        result.append(HIDDEN_SECRET);
        copied = range_end;
    }

    result.append(str, copied, String::npos);
    str = std::move(result);
    return true;
}

size_t findURIAuthority(std::string_view uri)
{
    static constexpr std::string_view SEPARATOR = "://";

    if (uri.empty() || !isAlphaASCII(uri[0]))
        return std::string_view::npos;

    size_t scheme_end = 1;
    while (scheme_end < uri.length()
           && (isAlphaNumericASCII(uri[scheme_end]) || uri[scheme_end] == '+' || uri[scheme_end] == '.' || uri[scheme_end] == '-'))
        ++scheme_end;

    if (uri.compare(scheme_end, SEPARATOR.length(), SEPARATOR) != 0)
        return std::string_view::npos;

    return scheme_end + SEPARATOR.length();
}

bool maskURIUserinfo(String & url)
{
    size_t authority_begin = findURIAuthority(url);
    if (authority_begin == String::npos)
        return false;

    /// `[^/?#]+@` - the userinfo, greedy, so it ends at the last '@' before the path.
    size_t authority_end = url.find_first_of("/?#", authority_begin);
    if (authority_end == String::npos)
        authority_end = url.length();

    size_t at_sign = url.rfind('@', authority_end == 0 ? 0 : authority_end - 1);
    if (at_sign == String::npos || at_sign < authority_begin || at_sign >= authority_end || at_sign == authority_begin)
        return false;

    url.replace(authority_begin, at_sign - authority_begin, HIDDEN_SECRET);
    return true;
}

bool maskPresignedURLParameters(String & url)
{
    auto is_secret_parameter = [](std::string_view raw_name)
    {
        const String name = decodeQueryComponent(raw_name);
        return name == "sig" || name == "connection_string" || isPresignedURLParameterName(name);
    };

    /// Built in one pass rather than replacing in place: a replacement of a different length shifts
    /// the rest of the string, which is quadratic in the number of masked parameters. A setting value
    /// reaches this from the logging path and its length is chosen by whoever set the setting.
    String result;
    size_t copied = 0;

    for (size_t position = url.find_first_of("?&"); position != String::npos; position = url.find_first_of("?&", position + 1))
    {
        size_t name_begin = position + 1;

        /// Bounded by the next separator instead of scanning on to the next '=', which is quadratic
        /// on a string of separators. None of the names above contains one, so a name that runs into
        /// a separator is not one of them anyway.
        size_t name_end = url.find_first_of("=?&", name_begin);
        if (name_end == String::npos)
            break;
        if (url[name_end] != '=')
        {
            /// Rescan from the separator itself, so it is not skipped.
            position = name_end - 1;
            continue;
        }

        if (!is_secret_parameter(std::string_view(url).substr(name_begin, name_end - name_begin)))
            continue;

        /// `[^&#]*` - the value.
        size_t value_begin = name_end + 1;
        size_t value_end = url.find_first_of("&#", value_begin);
        if (value_end == String::npos)
            value_end = url.length();

        result.append(url, copied, value_begin - copied);
        result.append(HIDDEN_SECRET);
        copied = value_end;

        /// Continue after the value, not inside it.
        position = value_end - 1;
    }

    if (copied == 0)
        return false;

    result.append(url, copied, String::npos);
    url = std::move(result);
    return true;
}

namespace
{

/// `maskURICredentials` of `url` alone, without the URLs inside it.
bool maskOneURICredentials(String & url)
{
    bool masked = maskURIUserinfo(url);
    if (url.starts_with("mongodb://") || url.starts_with("mongodb+srv://"))
        masked |= maskMongoDBConnectionString(url);
    masked |= maskPresignedURLParameters(url);
    if (String without_credentials = maskSensitiveQueryParametersInURI(url); without_credentials != url)
    {
        url = std::move(without_credentials);
        masked = true;
    }
    return masked;
}

bool isEndOfURLInText(char c)
{
    return static_cast<unsigned char>(c) <= ' ' || c == '\x7f' || c == '\'' || c == '"' || c == '`' || c == '<' || c == '>' || c == '\\';
}

bool isSchemeCharacter(char c)
{
    return isAlphaNumericASCII(c) || c == '+' || c == '.' || c == '-';
}

constexpr std::string_view URL_SEPARATOR = "://";

/// Where the scheme of the URL whose `://` is at `separator` begins, not before `limit`; `separator` if it has none.
size_t findSchemeBegin(std::string_view text, size_t separator, size_t limit)
{
    size_t begin = separator;
    while (begin > limit && isSchemeCharacter(text[begin - 1]))
        --begin;
    while (begin < separator && !isAlphaASCII(text[begin]))
        ++begin;
    return begin;
}

/// Every URL in `token` masked, or nothing when none changed. `token` starts with a URL and has no terminators.
/// Each URL runs to the end of the token, so a URL inside another one, like a failover option after `|` or a URL in a
/// parameter, is masked on its own too.
std::optional<String> maskURLsInToken(std::string_view token, size_t from = 0)
{
    /// Each URL rescans the rest of the token: past this many, the token is hidden rather than scanned again.
    static constexpr size_t MAX_URLS_IN_TOKEN = 16;

    size_t urls = 0;
    for (size_t separator = token.find(URL_SEPARATOR); separator != std::string_view::npos; separator = token.find(URL_SEPARATOR, separator + 1))
        ++urls;
    if (urls > MAX_URLS_IN_TOKEN)
        return String(token.substr(0, token.find(URL_SEPARATOR) + URL_SEPARATOR.size())) + String(HIDDEN_SECRET);

    std::optional<String> result;
    size_t limit = from;
    while (true)
    {
        const std::string_view current = result ? std::string_view(*result) : token;
        const size_t separator = current.find(URL_SEPARATOR, limit);
        if (separator == std::string_view::npos)
            break;

        const size_t begin = findSchemeBegin(current, separator, limit);
        limit = separator + URL_SEPARATOR.size();
        if (begin == separator)
            continue;

        String url(current.substr(begin));
        if (maskOneURICredentials(url))
        {
            if (!result)
                result.emplace(token);
            result->replace(begin, String::npos, url);
        }
    }
    return result;
}

}

bool maskURICredentials(String & url)
{
    bool masked = maskOneURICredentials(url);

    /// A URL inside this one, like in a parameter `?next=https://u:p@host/`, is masked on its own too. The outer URL,
    /// if it starts with a scheme, is already masked above.
    const size_t authority = findURIAuthority(url);
    if (auto nested = maskURLsInToken(url, authority == String::npos ? 0 : authority))
    {
        url = std::move(*nested);
        masked = true;
    }
    return masked;
}

namespace
{

using SecretRange = std::pair<size_t, size_t>;

/// Every URL in `text` masked with `maskURICredentials`, or nothing when none changed. The URLs it masks are added to
/// `regions`, if given.
std::optional<String> maskURLsInText(std::string_view text, std::vector<SecretRange> * regions = nullptr)
{
    String result;
    size_t copied = 0;
    size_t position = 0;
    for (size_t separator = text.find(URL_SEPARATOR); separator != std::string_view::npos; separator = text.find(URL_SEPARATOR, position))
    {
        size_t begin = findSchemeBegin(text, separator, position);
        position = separator + URL_SEPARATOR.size();
        if (begin == separator)
            continue;

        /// An apostrophe is valid in a URL, but also quotes one: it ends the URL only when the URL is quoted with it.
        /// The escapes `\'` and `\\` of a literal do not end it.
        const bool quoted = begin > 0 && text[begin - 1] == '\'';
        size_t end = position;
        while (end < text.size())
        {
            const char c = text[end];
            if (c == '\\' && end + 1 < text.size() && (text[end + 1] == '\'' || text[end + 1] == '\\'))
            {
                end += 2;
                continue;
            }
            if (c == '\'' ? quoted : isEndOfURLInText(c))
                break;
            ++end;
        }
        while (end > position && std::string_view("),;.:'").contains(text[end - 1]))
            --end;
        position = end;

        if (auto masked = maskURLsInToken(text.substr(begin, end - begin)))
        {
            if (regions)
                regions->emplace_back(begin, end);
            result.append(text, copied, begin - copied);
            result.append(*masked);
            copied = end;
        }
    }

    if (copied == 0)
        return std::nullopt;
    result.append(text, copied);
    return result;
}

/// The values of the secret keys of an Azure connection string in `text`, or nothing when there are none. The keys with
/// the values it masks are added to `regions`, if given.
std::optional<String> maskAzureSecretsInText(std::string_view text, std::vector<SecretRange> * regions = nullptr)
{
    static constexpr std::array<std::string_view, 2> secret_keys = {"AccountKey=", "SharedAccessSignature="};

    /// The next match of each key, searched again only once passed, so the text is scanned once per key.
    std::array<size_t, secret_keys.size()> next_match{};
    auto find_key = [&](size_t key, size_t from)
    {
        size_t found = text.find(secret_keys[key], from);
        while (found != std::string_view::npos && found > 0 && isAlphaNumericASCII(text[found - 1]))
            found = text.find(secret_keys[key], found + 1);
        return found;
    };
    for (size_t key = 0; key < secret_keys.size(); ++key)
        next_match[key] = find_key(key, 0);

    String result;
    size_t copied = 0;
    for (size_t position = 0; position < text.size();)
    {
        size_t key_begin = std::string_view::npos;
        size_t key_size = 0;
        for (size_t key = 0; key < secret_keys.size(); ++key)
        {
            if (next_match[key] != std::string_view::npos && next_match[key] < position)
                next_match[key] = find_key(key, position);
            if (next_match[key] < key_begin)
            {
                key_begin = next_match[key];
                key_size = secret_keys[key].size();
            }
        }
        if (key_begin == std::string_view::npos)
            break;

        size_t value_begin = key_begin + key_size;
        size_t value_end = value_begin;
        while (value_end < text.size() && text[value_end] != ';' && !isEndOfURLInText(text[value_end]))
            ++value_end;

        if (value_end > value_begin && text.substr(value_begin, value_end - value_begin) != HIDDEN_SECRET)
        {
            if (regions)
                regions->emplace_back(key_begin, value_end);
            result.append(text, copied, value_begin - copied);
            result.append(HIDDEN_SECRET);
            copied = value_end;
        }
        position = value_end;
    }

    if (copied == 0)
        return std::nullopt;
    result.append(text, copied);
    return result;
}

/// `text` with `ranges` replaced by `[HIDDEN]` and cut to `limit`, or nothing when there are no ranges.
template <typename Ranges>
std::optional<String> maskRanges(std::string_view text, Ranges & ranges, size_t limit)
{
    if (ranges.empty())
        return std::nullopt;

    std::ranges::sort(ranges);
    String result;
    size_t copied = 0;
    for (const auto & [begin, end] : ranges)
    {
        if (end <= copied)
            continue;
        if (begin >= copied)
        {
            result.append(text, copied, begin - copied);
            result.append(HIDDEN_SECRET);
        }
        copied = end;
    }
    if (copied < limit)
        result.append(text, copied, limit - copied);
    result.resize(std::min(result.size(), limit));
    return result;
}

/// The values of the query of the current thread (`ThreadStatus::getQuerySecrets`) in `text`, where they are not
/// part of a longer word.
void findQuerySecrets(std::string_view text, std::vector<SecretRange> & ranges)
{
    if (!CurrentThread::isInitialized())
        return;
    if (const auto & secrets = CurrentThread::get().getQuerySecrets())
        secrets->find(text, ranges);
}

/// The union of each group of overlapping ranges of `secrets` and `credentials` that has a range of `secrets`.
std::vector<SecretRange> secretsWithOverlappingCredentials(const std::vector<SecretRange> & secrets, const std::vector<SecretRange> & credentials)
{
    std::vector<std::pair<SecretRange, bool>> all;
    all.reserve(secrets.size() + credentials.size());
    for (const auto & range : secrets)
        all.emplace_back(range, true);
    for (const auto & range : credentials)
        all.emplace_back(range, false);
    std::ranges::sort(all);

    std::vector<SecretRange> result;
    SecretRange group{0, 0};
    bool group_has_secret = false;
    for (const auto & [range, is_secret] : all)
    {
        if (range.first >= group.second)
        {
            if (group_has_secret)
                result.push_back(group);
            group = range;
            group_has_secret = false;
        }
        group.second = std::max(group.second, range.second);
        group_has_secret |= is_secret;
    }
    if (group_has_secret)
        result.push_back(group);
    return result;
}

}

namespace
{

/// The values of `values` in `text`, not as part of a longer word. A value that starts or ends with a non-word character,
/// like `\t` escaped, cannot be a part of a longer word on that side.
void findOneByOne(const Strings & values, std::string_view text, std::vector<SecretRange> & ranges)
{
    for (std::string_view value : values)
    {
        if (value.empty())
            continue;
        for (size_t begin = text.find(value); begin != std::string_view::npos; begin = text.find(value, begin + 1))
        {
            const size_t end = begin + value.size();
            if ((begin == 0 || !isWordCharASCII(value.front()) || !isWordCharASCII(text[begin - 1]))
                && (end == text.size() || !isWordCharASCII(value.back()) || !isWordCharASCII(text[end])))
                ranges.emplace_back(begin, end);
        }
    }
}

}

/// A node is a prefix of some values: the root, 0, is the empty one. The first child of a node is usually created right
/// after it, as the next byte of the same value: it is the next node, and only the other children are in a hash table.
struct QuerySecrets::Automaton
{
    static constexpr UInt8 HAS_NEXT_CHILD = 1;
    static constexpr UInt8 HAS_OTHER_CHILDREN = 2;
    static constexpr UInt8 IS_VALUE = 4;

    std::array<UInt32, 256> root_children{};
    VectorWithMemoryTracking<UInt8> flags;
    /// The byte of the child that is the next node.
    VectorWithMemoryTracking<UInt8> next_child_byte;
    /// Under `node << 8 | byte`.
    HashMap<UInt64, UInt32> other_children;
    VectorWithMemoryTracking<UInt32> depth;
    /// The node of the longest proper suffix that is a node too.
    VectorWithMemoryTracking<UInt32> fail;
    /// The size of the longest value that is a proper suffix of the node and starts with or follows a byte that is not a
    /// word character, or 0.
    VectorWithMemoryTracking<UInt32> word_suffix_value_size;

    [[nodiscard]] UInt32 child(UInt32 node, UInt8 byte) const
    {
        if (node == 0)
            return root_children[byte];
        if ((flags[node] & HAS_NEXT_CHILD) && next_child_byte[node] == byte)
            return node + 1;
        if (flags[node] & HAS_OTHER_CHILDREN)
        {
            const auto * it = other_children.find(UInt64(node) << 8 | byte);
            return it ? it->getMapped() : 0;
        }
        return 0;
    }

    explicit Automaton(const Strings & sorted_values)
    {
        VectorWithMemoryTracking<UInt32> parent{0};
        VectorWithMemoryTracking<UInt8> last_byte{0};
        VectorWithMemoryTracking<UInt8> first_byte{0};
        flags.push_back(0);
        next_child_byte.push_back(0);
        depth.push_back(0);
        for (const auto & value : sorted_values)
        {
            UInt32 node = 0;
            for (const char c : value)
            {
                const auto byte = static_cast<UInt8>(c);
                if (const UInt32 existing = child(node, byte))
                {
                    node = existing;
                    continue;
                }
                const auto created = static_cast<UInt32>(parent.size());
                if (node == 0)
                {
                    root_children[byte] = created;
                }
                else if (node + 1 == created && !(flags[node] & HAS_NEXT_CHILD))
                {
                    flags[node] |= HAS_NEXT_CHILD;
                    next_child_byte[node] = byte;
                }
                else
                {
                    other_children[UInt64(node) << 8 | byte] = created;
                    flags[node] |= HAS_OTHER_CHILDREN;
                }
                parent.push_back(node);
                last_byte.push_back(byte);
                first_byte.push_back(node == 0 ? byte : first_byte[node]);
                flags.push_back(0);
                next_child_byte.push_back(0);
                depth.push_back(depth[node] + 1);
                node = created;
            }
            if (node != 0)
                flags[node] |= IS_VALUE;
        }

        /// The links of a node come from the links of shorter nodes.
        VectorWithMemoryTracking<UInt32> depth_begin(sorted_values.empty() ? 2 : std::ranges::max(sorted_values, {}, &String::size).size() + 2, 0);
        for (const UInt32 node_depth : depth)
            ++depth_begin[node_depth + 1];
        for (size_t i = 1; i < depth_begin.size(); ++i)
            depth_begin[i] += depth_begin[i - 1];
        VectorWithMemoryTracking<UInt32> by_depth(parent.size());
        for (UInt32 node = 0; node < parent.size(); ++node)
        {
            UInt32 & slot = depth_begin[depth[node]];
            by_depth[slot] = node;
            ++slot;
        }

        /// The byte of the node before its `fail` suffix.
        VectorWithMemoryTracking<UInt8> byte_before_fail(parent.size(), 0);
        fail.assign(parent.size(), 0);
        word_suffix_value_size.assign(parent.size(), 0);
        for (const UInt32 node : by_depth)
        {
            if (depth[node] <= 1)
                continue;
            const UInt32 node_parent = parent[node];
            UInt32 link_owner = node_parent;
            UInt32 link = fail[node_parent];
            while (link != 0 && !child(link, last_byte[node]))
            {
                link_owner = link;
                link = fail[link];
            }
            const UInt32 suffix = child(link, last_byte[node]);
            fail[node] = suffix;
            if (suffix == 0)
                continue;
            /// The suffix of the parent that `suffix` extends follows the byte that it follows in a node it is the `fail` of.
            const UInt8 before = link == 0 ? last_byte[node_parent] : byte_before_fail[link_owner];
            byte_before_fail[node] = before;
            word_suffix_value_size[node] = (flags[suffix] & IS_VALUE)
                    && (!isWordCharASCII(static_cast<char>(before)) || !isWordCharASCII(static_cast<char>(first_byte[suffix])))
                ? depth[suffix]
                : word_suffix_value_size[suffix];
        }
    }
};

QuerySecrets::QuerySecrets(Strings values_)
    : values(std::move(values_))
{
    std::ranges::sort(values);
    values.erase(std::unique(values.begin(), values.end()), values.end());
    size_t total_size = 0;
    for (const auto & value : values)
        total_size += value.size();
    /// Small values are looked for one by one, without the memory of the automaton.
    if (total_size <= MAX_TOTAL_SIZE_TO_FIND_ONE_BY_ONE)
        return;
    /// A node for every byte, and its number in `UInt32`.
    if (total_size >= std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "The values that the query hides are too large: {} bytes", total_size);
    automaton = std::make_unique<const Automaton>(values);
}

QuerySecrets::~QuerySecrets() = default;

void QuerySecrets::find(std::string_view text, std::vector<std::pair<size_t, size_t>> & ranges) const
{
    if (!automaton)
    {
        findOneByOne(values, text, ranges);
        return;
    }

    const Automaton & a = *automaton;
    UInt32 node = 0;
    for (size_t i = 0; i < text.size(); ++i)
    {
        const auto byte = static_cast<UInt8>(text[i]);
        UInt32 next = a.child(node, byte);
        while (!next && node != 0)
        {
            node = a.fail[node];
            next = a.child(node, byte);
        }
        node = next;

        /// The longest value that ends here and starts a word covers the shorter ones. They all end with `text[i]`.
        const size_t end = i + 1;
        if (node == 0 || (end < text.size() && isWordCharASCII(text[i]) && isWordCharASCII(text[end])))
            continue;
        const size_t node_size = a.depth[node];
        const size_t begin = end - node_size;
        if ((a.flags[node] & Automaton::IS_VALUE)
            && (begin == 0 || !isWordCharASCII(text[begin]) || !isWordCharASCII(text[begin - 1])))
            ranges.emplace_back(end - node_size, end);
        else if (const size_t size = a.word_suffix_value_size[node])
            ranges.emplace_back(end - size, end);
    }
}

std::optional<String> maskSecretValuesInText(std::string_view text, std::span<const std::string_view> secrets, size_t limit)
{
    VectorWithMemoryTracking<SecretRange> ranges;
    for (std::string_view secret : secrets)
    {
        if (secret.empty())
            continue;
        for (size_t position = text.find(secret); position < limit; position = text.find(secret, position + 1))
            ranges.emplace_back(position, position + secret.size());
    }
    return maskRanges(text, ranges, limit);
}

std::optional<String> maskCredentialsInText(std::string_view text)
{
    std::optional<String> result = maskURLsInText(text);
    if (auto without_azure_secrets = maskAzureSecretsInText(result ? std::string_view(*result) : text))
        result = std::move(without_azure_secrets);
    return result;
}

bool maskCredentialsInText(String & text)
{
    auto masked = maskCredentialsInText(std::string_view(text));
    if (!masked)
        return false;
    text = std::move(*masked);
    return true;
}

std::optional<String> maskSecretsInText(std::string_view text)
{
    /// Not `VectorWithMemoryTracking`: this runs while an exception is constructed, which must not throw another one.
    std::vector<SecretRange> secrets;
    findQuerySecrets(text, secrets);
    if (secrets.empty())
        return maskCredentialsInText(text);

    /// Both are found in the original text, because masking one changes the other: a credential in a value, or a value
    /// in the part of a credential that identifies it. A credential that overlaps a value is hidden together with it.
    std::vector<SecretRange> credentials;
    maskURLsInText(text, &credentials);
    maskAzureSecretsInText(text, &credentials);
    auto hidden = secretsWithOverlappingCredentials(secrets, credentials);
    std::optional<String> result = maskRanges(text, hidden, std::string_view::npos);
    if (auto without_credentials = maskCredentialsInText(std::string_view(*result)))
        result = std::move(without_credentials);
    return result;
}

Strings collectHiddenValues(std::string_view unmasked, std::string_view masked)
{
    /// How much of the masked text after a marker is looked for in the unmasked one, to find where the value ends.
    static constexpr size_t MAX_ANCHOR_SIZE = 64;

    Strings values;
    /// A shorter value is not looked for: it is unlikely a credential, like `900` in `X-Amz-Expires=900`, which a
    /// presigned URL hides with the rest, and would hide the same characters in unrelated text, like in `127.0.0.1`.
    static constexpr size_t MIN_VALUE_SIZE = 8;

    auto add = [&](std::string_view value)
    {
        if (value.size() < MIN_VALUE_SIZE || value == HIDDEN_SECRET)
            return;
        values.emplace_back(value);
        /// A value is formatted as an escaped literal: a message can show it unescaped.
        if (value.contains('\\'))
        {
            String unescaped;
            for (size_t i = 0; i < value.size(); ++i)
            {
                if (value[i] == '\\' && i + 1 < value.size())
                    ++i;
                unescaped += value[i];
            }
            values.push_back(std::move(unescaped));
        }
    };

    /// A marker can hide several literals, like `'[HIDDEN]'` for `'a', 'b'`: each one is added on its own too.
    /// `in_literal`: the value starts inside a literal, as when the opening quote of the marker was aligned.
    auto add_with_literals = [&](std::string_view value, bool in_literal)
    {
        add(value);
        size_t literal_begin = 0;
        bool has_quotes = false;
        char identifier_quote = 0;
        for (size_t k = 0; k < value.size(); ++k)
        {
            if (value[k] == '\\')
            {
                ++k;
                continue;
            }
            /// A quote inside a quoted identifier, like the one of `d'ata`, does not start a literal.
            if (identifier_quote)
            {
                if (value[k] == identifier_quote)
                    identifier_quote = 0;
                continue;
            }
            if (!in_literal && (value[k] == '`' || value[k] == '"'))
            {
                identifier_quote = value[k];
                continue;
            }
            if (value[k] != '\'')
                continue;
            has_quotes = true;
            if (in_literal)
                add(value.substr(literal_begin, k - literal_begin));
            else
                literal_begin = k + 1;
            in_literal = !in_literal;
        }
        if (has_quotes && in_literal)
            add(value.substr(literal_begin));
    };

    /// The masked text after a marker up to the next marker, without the opening quote of a quoted next marker.
    auto anchor_at = [&](size_t begin)
    {
        size_t end = std::min(masked.find(HIDDEN_SECRET, begin), masked.size());
        if (end < masked.size() && end > begin + 1 && masked[end - 1] == '\'')
            --end;
        return masked.substr(begin, std::min(end - begin, MAX_ANCHOR_SIZE));
    };

    /// Where a value that is not a string literal ends: before the anchor, outside quotes and brackets.
    auto find_expression_end = [&](size_t begin, std::string_view anchor) -> size_t
    {
        if (anchor.empty())
            return unmasked.size();
        size_t depth = 0;
        char quote = 0;
        for (size_t k = begin; k < unmasked.size(); ++k)
        {
            const char c = unmasked[k];
            if (quote)
            {
                if (c == '\\')
                    ++k;
                else if (c == quote)
                    quote = 0;
                continue;
            }
            if (depth == 0 && k > begin && unmasked.substr(k).starts_with(anchor))
                return k;
            if (c == '\'' || c == '"' || c == '`')
                quote = c;
            else if (c == '(' || c == '[' || c == '{')
                ++depth;
            else if (c == ')' || c == ']' || c == '}')
            {
                if (depth == 0)
                    return std::string_view::npos;
                --depth;
            }
        }
        return std::string_view::npos;
    };

    size_t i = 0;
    size_t j = 0;
    while (i < unmasked.size() && j < masked.size())
    {
        if (masked.substr(j).starts_with(HIDDEN_SECRET) && !unmasked.substr(i).starts_with(HIDDEN_SECRET))
        {
            j += HIDDEN_SECRET.size();
            const std::string_view anchor = anchor_at(j);
            /// A quoted marker can hide literals and an expression, like `'x', 'k', unhex('...')`: the anchor can follow an inner literal.
            const size_t marker_begin = j - HIDDEN_SECRET.size();
            size_t expression_end = std::string_view::npos;
            if (marker_begin > 0 && masked[marker_begin - 1] == '\'' && anchor.starts_with('\'') && i > 0
                && unmasked[i - 1] == '\'')
                expression_end = find_expression_end(i - 1, anchor_at(j + 1));
            /// With an expression, the value is a literal only if the anchor is right before its end: looking further
            /// would scan the rest of the query for every marker.
            const std::string_view searched = expression_end == std::string_view::npos
                ? unmasked
                : unmasked.substr(0, expression_end - 1 + anchor.size());
            size_t value_end = anchor.empty() ? unmasked.size() : searched.find(anchor, i);
            /// A quote escaped with an odd number of backslashes is inside the hidden literal, like the `')` of
            /// `'abc\')def'`, not after it.
            if (anchor.starts_with('\''))
            {
                auto is_escaped = [&](size_t position)
                {
                    size_t backslashes = 0;
                    while (position > i + backslashes && unmasked[position - backslashes - 1] == '\\')
                        ++backslashes;
                    return backslashes % 2 == 1;
                };
                while (value_end != std::string_view::npos && is_escaped(value_end))
                    value_end = searched.find(anchor, value_end + 1);
            }
            if (expression_end != std::string_view::npos
                && (value_end == std::string_view::npos || expression_end != value_end + 1))
            {
                add_with_literals(unmasked.substr(i - 1, expression_end - (i - 1)), /*in_literal=*/ false);
                j += 1;
                i = expression_end;
                continue;
            }
            if (value_end == std::string_view::npos)
                break;
            const std::string_view value = unmasked.substr(i, value_end - i);
            add_with_literals(value, /*in_literal=*/ true);
            /// The userinfo of a URL, hidden whole: a message can show the user name or the password on its own, like
            /// `<user>: Authentication failed` from a remote server, and the user name can be a token.
            if (anchor.starts_with('@'))
            {
                if (const size_t colon = value.find(':'); colon != std::string_view::npos)
                {
                    add(value.substr(0, colon));
                    add(value.substr(colon + 1));
                }
            }
            i = value_end;
        }
        else if (masked.substr(j).starts_with(HIDDEN_SECRET_LITERAL) && unmasked[i] != '\'')
        {
            /// The quoted marker hides a value that is not a string literal, like a column, an expression or a number.
            j += HIDDEN_SECRET_LITERAL.size();
            const std::string_view anchor = anchor_at(j);
            const size_t value_end = find_expression_end(i, anchor);
            if (value_end == std::string_view::npos)
                break;
            add_with_literals(unmasked.substr(i, value_end - i), /*in_literal=*/ false);
            i = value_end;
        }
        else if (unmasked[i] == masked[j])
        {
            ++i;
            ++j;
        }
        else
        {
            /// The texts differ by something else, like a `query_masking_rules` replacement: stop aligning them.
            break;
        }
    }
    return values;
}

bool maskSecretsInText(String & text)
{
    auto masked = maskSecretsInText(std::string_view(text));
    if (!masked)
        return false;
    text = std::move(*masked);
    return true;
}

}
