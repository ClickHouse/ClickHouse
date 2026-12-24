#include <Common/Kerberos/Types.h>

#include <Common/Exception.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <limits>
#include <mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

struct EncryptionTypeName
{
    Int32 type;
    std::string_view name;
};

/// The first entry of a type is its canonical name, the others are the aliases MIT krb5 accepts.
constexpr std::array<EncryptionTypeName, 21> encryption_type_names
{{
    {1, "des-cbc-crc"},
    {2, "des-cbc-md4"},
    {3, "des-cbc-md5"},
    {16, "des3-cbc-sha1"},
    {16, "des3-hmac-sha1"},
    {16, "des3-cbc-sha1-kd"},
    {17, "aes128-cts-hmac-sha1-96"},
    {17, "aes128-cts"},
    {17, "aes128-sha1"},
    {18, "aes256-cts-hmac-sha1-96"},
    {18, "aes256-cts"},
    {18, "aes256-sha1"},
    {19, "aes128-cts-hmac-sha256-128"},
    {19, "aes128-sha2"},
    {20, "aes256-cts-hmac-sha384-192"},
    {20, "aes256-sha2"},
    {23, "arcfour-hmac"},
    {23, "rc4-hmac"},
    {23, "arcfour-hmac-md5"},
    {25, "camellia128-cts-cmac"},
    {26, "camellia256-cts-cmac"},
}};

bool equalsIgnoreCase(std::string_view left, std::string_view right)
{
    if (left.size() != right.size())
        return false;
    for (size_t i = 0; i < left.size(); ++i)
    {
        const auto lower = [](char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c; };
        if (lower(left[i]) != lower(right[i]))
            return false;
    }
    return true;
}

void appendQuoted(String & result, std::string_view text)
{
    for (const char c : text)
    {
        switch (c)
        {
            case '@': result += "\\@"; break;
            case '/': result += "\\/"; break;
            case '\\': result += "\\\\"; break;
            case '\t': result += "\\t"; break;
            case '\n': result += "\\n"; break;
            case '\b': result += "\\b"; break;
            case '\0': result += "\\0"; break;
            default: result += c;
        }
    }
}

std::mutex time_source_mutex;
std::function<Time()> time_source;

std::mutex unique_time_mutex;
Int64 last_unique_microseconds = std::numeric_limits<Int64>::min();

}

bool isSupportedEncryptionType(Int32 type)
{
    return type >= 17 && type <= 20;
}

String encryptionTypeName(Int32 type)
{
    for (const auto & entry : encryption_type_names)
    {
        if (entry.type == type)
            return String(entry.name);
    }
    return "etype " + std::to_string(type);
}

Int32 encryptionTypeFromName(std::string_view name)
{
    for (const auto & entry : encryption_type_names)
    {
        if (equalsIgnoreCase(entry.name, name))
            return entry.type;
    }
    return 0;
}

PrincipalName PrincipalName::parse(std::string_view text, std::string_view default_realm)
{
    PrincipalName result;
    result.components.emplace_back();
    String * current = &result.components.back();
    bool in_realm = false;

    for (size_t i = 0; i < text.size(); ++i)
    {
        char c = text[i];
        if (c == '/')
        {
            if (in_realm)
                throw Exception(ErrorCodes::KERBEROS_ERROR, "Malformed Kerberos principal name '{}': '/' in the realm", text);
            result.components.emplace_back();
            current = &result.components.back();
        }
        else if (c == '@')
        {
            if (in_realm)
                throw Exception(ErrorCodes::KERBEROS_ERROR, "Malformed Kerberos principal name '{}': more than one '@'", text);
            in_realm = true;
            current = &result.realm;
        }
        else
        {
            if (c == '\\')
            {
                ++i;
                if (i == text.size())
                    throw Exception(ErrorCodes::KERBEROS_ERROR, "Malformed Kerberos principal name '{}': it ends with a backslash", text);
                c = text[i];
                if (c == 'n')
                    c = '\n';
                else if (c == 't')
                    c = '\t';
                else if (c == 'b')
                    c = '\b';
                else if (c == '0')
                    c = '\0';
            }
            *current += c;
        }
    }

    if (!in_realm)
        result.realm = String(default_realm);
    if (result.components.size() > 1)
        result.type = NameType::SRV_INST;
    return result;
}

String PrincipalName::toStringWithoutRealm() const
{
    String result;
    for (size_t i = 0; i < components.size(); ++i)
    {
        if (i != 0)
            result += '/';
        appendQuoted(result, components[i]);
    }
    return result;
}

String PrincipalName::toString() const
{
    String result = toStringWithoutRealm();
    result += '@';
    appendQuoted(result, realm);
    return result;
}

bool PrincipalName::isTicketGrantingService() const
{
    return components.size() == 2 && components[0] == "krbtgt";
}

PrincipalName PrincipalName::ticketGrantingService(std::string_view target_realm, std::string_view issuing_realm)
{
    PrincipalName result;
    result.type = NameType::SRV_INST;
    result.components.emplace_back("krbtgt");
    result.components.emplace_back(target_realm);
    result.realm = String(issuing_realm);
    return result;
}

Time currentTime()
{
    {
        std::lock_guard lock(time_source_mutex);
        if (time_source)
            return time_source();
    }
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    const Int64 microseconds = std::chrono::duration_cast<std::chrono::microseconds>(now).count();
    return Time{microseconds / 1000000, static_cast<Int32>(microseconds % 1000000)};
}

VectorWithMemoryTracking<Int32> supportedEncryptionTypes()
{
    return {
        static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96),
        static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96),
        static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA384_192),
        static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA256_128),
    };
}

bool isPermittedEncryptionType(Int32 type, const VectorWithMemoryTracking<Int32> & permitted)
{
    return isSupportedEncryptionType(type) && std::find(permitted.begin(), permitted.end(), type) != permitted.end();
}

Time uniqueCurrentTime()
{
    const Time now = currentTime();
    Int64 microseconds = now.seconds * 1000000 + now.microseconds;
    std::lock_guard lock(unique_time_mutex);
    if (microseconds <= last_unique_microseconds && last_unique_microseconds - microseconds < 1000000)
        microseconds = last_unique_microseconds + 1;
    last_unique_microseconds = microseconds;
    return Time{microseconds / 1000000, static_cast<Int32>(microseconds % 1000000)};
}

void setTimeSourceForTests(std::function<Time()> source)
{
    {
        std::lock_guard lock(time_source_mutex);
        time_source = std::move(source);
    }
    std::lock_guard lock(unique_time_mutex);
    last_unique_microseconds = std::numeric_limits<Int64>::min();
}

}

}
