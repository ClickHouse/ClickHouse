#include <Common/maskSensitiveQueryParameters.h>

#include <Common/HiddenSecret.h>
#include <Common/maskURIPassword.h>
#include <Common/StringUtils.h>
#include <Common/Hex.h>
#include <Common/maskURIPassword.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/find_symbols.h>

#include <algorithm>
#include <array>
#include <string>
#include <string_view>


namespace DB
{

namespace
{

/// Substrings (lower case) that mark a query-parameter name as carrying a secret value.
constexpr std::array sensitive_name_substrings{
    std::string_view{"secret"},
    std::string_view{"password"},
    std::string_view{"passwd"},
    std::string_view{"token"},
    std::string_view{"credential"},
    std::string_view{"signature"},
    std::string_view{"key"},
};

/// Short names that are sensitive on their own but too prone to false positives as substrings
/// (e.g. "sig" would match "design"). Matched exactly. "sig" is the Azure SAS signature parameter.
constexpr std::array sensitive_exact_names{
    std::string_view{"sig"},
};

char asciiToLower(char c)
{
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c | 0x20) : c;
}

/// The name as a peer interprets it: percent-decoded and in lower case.
String normalizeParameterName(std::string_view raw_name)
{
    String name = decodeQueryComponent(raw_name);
    for (char & c : name)
        c = asciiToLower(c);
    return name;
}

bool isSensitiveParameterName(std::string_view raw_name)
{
    const String lower = normalizeParameterName(raw_name);

    for (auto needle : sensitive_exact_names)
    {
        if (lower == needle)
            return true;
    }

    for (auto needle : sensitive_name_substrings)
    {
        if (lower.contains(needle))
            return true;
    }
    return false;
}

}

String decodeQueryComponent(std::string_view name)
{
    String decoded;
    decoded.reserve(name.size());
    for (size_t i = 0; i < name.size(); ++i)
    {
        char c = name[i];
        if (c == '+')
        {
            decoded.push_back(' ');
        }
        else if (c == '%' && i + 2 < name.size() && isHexDigit(name[i + 1]) && isHexDigit(name[i + 2]))
        {
            decoded.push_back(static_cast<char>(unhex2(name.data() + i + 1)));
            i += 2;
        }
        else
        {
            decoded.push_back(c);
        }
    }
    return decoded;
}

String maskSensitiveQueryParametersInURI(const String & uri, const std::function<bool(const String &)> & is_hidden_parameter)
{
    const auto question = uri.find('?');
    if (question == String::npos)
        return uri;

    String result;
    result.reserve(uri.size());
    /// Copy the path together with the '?'.
    result.append(uri, 0, question + 1);

    const std::string_view query = std::string_view{uri}.substr(question + 1);

    size_t pos = 0;
    bool first = true;
    while (true)
    {
        const size_t amp = query.find('&', pos);
        const size_t end = (amp == std::string_view::npos) ? query.size() : amp;
        const std::string_view pair = query.substr(pos, end - pos);

        if (!first)
            result += '&';
        first = false;

        const size_t eq = pair.find('=');
        if (eq == std::string_view::npos)
        {
            /// A flag without a value: nothing to redact.
            result.append(pair.data(), pair.size());
        }
        else
        {
            const std::string_view name = pair.substr(0, eq);
            result.append(name.data(), name.size());
            result += '=';
            if (isSensitiveParameterName(name) || (is_hidden_parameter && is_hidden_parameter(decodeQueryComponent(name))))
                result.append(HIDDEN_SECRET);
            else
                result.append(pair.data() + eq + 1, pair.size() - eq - 1);
        }

        if (amp == std::string_view::npos)
            break;
        pos = amp + 1;
    }

    return result;
}

std::string maskCredentialsInURI(const std::string & uri)
{
    std::string result = maskSensitiveQueryParametersInURI(uri);
    maskURIPassword(result);
    return result;
}

std::string maskCredentialsInJSONStrings(std::string_view json)
{
    const FormatSettings settings;
    ReadBufferFromMemory in(json.data(), json.size());
    WriteBufferFromOwnString out;
    std::string value;
    while (!in.eof())
    {
        char * quote = find_first_symbols<'"'>(in.position(), in.buffer().end());
        out.write(in.position(), quote - in.position());
        in.position() = quote;
        if (in.eof())
            break;

        const char * token_begin = in.position();
        readJSONString(value, in, settings.json);
        std::string masked = maskCredentialsInURI(value);
        if (masked == value)
            out.write(token_begin, in.position() - token_begin);
        else
            writeJSONString(masked, out, settings);
    }
    return out.str();
}

/// The query parameters of an S3 or GCS presigned URL. The prefixes are header names, so any case: SigV2 sends
/// `x-amz-security-token`. `urlCredentials` reads the secret ones among them, so extend both together.
constexpr std::array<std::string_view, 4> presigned_url_names = {"AWSAccessKeyId", "Signature", "Expires", "GoogleAccessId"};
constexpr std::array<std::string_view, 2> presigned_url_prefixes = {"X-Amz-", "X-Goog-"};

bool isPresignedURLParameterName(std::string_view name)
{
    return std::ranges::find(presigned_url_names, name) != presigned_url_names.end()
        || std::ranges::any_of(
               presigned_url_prefixes,
               [&](std::string_view prefix) { return equalsCaseInsensitive(name.substr(0, prefix.length()), prefix); });
}

namespace
{

/// A shorter part of the userinfo is not looked for: it is unlikely a credential, like the user name `default`, and
/// would hide the same characters in unrelated text. The same limit as in `collectHiddenValues`.
constexpr size_t MIN_USERINFO_CREDENTIAL_SIZE = 8;

/// The userinfo of a URL, the user name and the password, each as sent and percent-decoded. The userinfo can itself be a
/// token, like in `https://<token>@host/`, and a peer can echo one part on its own, like `<user>: Authentication failed`.
void addUserinfoCredentials(std::string_view uri, Strings & credentials)
{
    const size_t authority_begin = findURIAuthority(uri);
    if (authority_begin == std::string_view::npos)
        return;

    /// The same userinfo that `maskURIUserinfo` hides: up to the last '@' before the path.
    const std::string_view authority = uri.substr(authority_begin, uri.find_first_of(URI_AUTHORITY_TERMINATORS, authority_begin) - authority_begin);
    const size_t at_sign = authority.rfind('@');
    if (at_sign == std::string_view::npos || at_sign == 0)
        return;
    const std::string_view userinfo = authority.substr(0, at_sign);

    auto add = [&](std::string_view part)
    {
        if (part.size() < MIN_USERINFO_CREDENTIAL_SIZE)
            return;
        credentials.emplace_back(part);

        /// Unlike in a query component, '+' is not a space in the userinfo.
        String decoded;
        decoded.reserve(part.size());
        for (size_t i = 0; i < part.size(); ++i)
        {
            if (part[i] == '%' && i + 2 < part.size() && isHexDigit(part[i + 1]) && isHexDigit(part[i + 2]))
            {
                decoded.push_back(static_cast<char>(unhex2(part.data() + i + 1)));
                i += 2;
            }
            else
                decoded.push_back(part[i]);
        }
        if (decoded != part && decoded.size() >= MIN_USERINFO_CREDENTIAL_SIZE)
            credentials.push_back(std::move(decoded));
    };

    add(userinfo);
    if (const size_t colon = userinfo.find(':'); colon != std::string_view::npos)
    {
        add(userinfo.substr(0, colon));
        add(userinfo.substr(colon + 1));
    }
}

}

Strings urlCredentials(std::string_view uri)
{
    /// `sig` is the signature of an Azure SAS.
    static constexpr std::array<std::string_view, 8> credential_names{
        "x-amz-signature", "x-amz-security-token", "x-amz-s3session-token", "signature", "awsaccesskeyid",
        "x-goog-signature", "googleaccessid", "sig"};

    Strings credentials;
    addUserinfoCredentials(uri, credentials);

    const size_t question = uri.find('?');
    if (question == std::string_view::npos)
        return credentials;

    std::string_view query = uri.substr(question + 1);
    query = query.substr(0, query.find('#'));

    auto add = [&](String credential)
    {
        if (!credential.empty())
            credentials.push_back(std::move(credential));
    };

    size_t pos = 0;
    while (pos <= query.size())
    {
        const size_t amp = std::min(query.find('&', pos), query.size());
        const std::string_view pair = query.substr(pos, amp - pos);
        pos = amp + 1;

        const size_t eq = pair.find('=');
        if (eq == std::string_view::npos)
            continue;
        const String name = normalizeParameterName(pair.substr(0, eq));
        const std::string_view value = pair.substr(eq + 1);

        /// Before the common names, which match these too: only the key id of the value is a secret.
        if (name == "x-amz-credential" || name == "x-goog-credential")
        {
            /// `<access key id>/<scope>`: the scope is not a secret, and the key id is echoed on its own.
            String decoded = decodeQueryComponent(value);
            String key_id = decoded.substr(0, decoded.find('/'));
            /// As sent, the key id ends at the first '/' or at its escape "%2F".
            size_t raw_end = value.find('/');
            for (size_t i = 0; i + 2 < value.size() && i < raw_end; ++i)
            {
                if (value[i] == '%' && value[i + 1] == '2' && (value[i + 2] == 'F' || value[i + 2] == 'f'))
                    raw_end = i;
            }
            if (const std::string_view raw_key_id = value.substr(0, raw_end); raw_key_id != key_id)
                add(String(raw_key_id));
            add(std::move(key_id));
        }
        else if (std::ranges::find(credential_names, name) != credential_names.end() || isSensitiveParameterName(pair.substr(0, eq)))
        {
            /// An echo can reproduce the value as sent or percent-decoded.
            String decoded = decodeQueryComponent(value);
            if (decoded != value)
                add(String(value));
            add(std::move(decoded));
        }
    }
    return credentials;
}

}
