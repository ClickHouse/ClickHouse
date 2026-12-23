#include <Common/Kerberos/GSSReplayCache.h>

#include <Common/Exception.h>
#include <Common/Kerberos/Messages.h>
#include <Common/OpenSSLHelpers.h>

#include <algorithm>
#include <cstring>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

GSSReplayCache::GSSReplayCache(size_t max_entries_)
    : max_entries(max_entries_)
{
    if (max_entries == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Kerberos replay cache must allow at least one entry");
}

std::shared_ptr<GSSReplayCache> GSSReplayCache::getProcessWide()
{
    static const std::shared_ptr<GSSReplayCache> instance = std::make_shared<GSSReplayCache>();
    return instance;
}

void GSSReplayCache::record(std::string_view authenticator_ciphertext, Int64 authenticator_time, UInt32 clock_skew, Int64 now)
{
    unsigned char digest[32];
    encodeSHA256(authenticator_ciphertext.data(), authenticator_ciphertext.size(), digest);
    Key key;
    static_assert(sizeof(key.words) == sizeof(digest));
    std::memcpy(key.words.data(), digest, sizeof(digest));

    /// Times come from a decoded `KerberosTime` (years 0 to 9999), so the sum cannot overflow.
    const Int64 expires = authenticator_time + static_cast<Int64>(clock_skew);

    std::lock_guard lock(mutex);
    auto it = entries.find(key);
    if (it != entries.end())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "{}: the authenticator was already used", errorCodeText(ErrorCode::KRB_AP_ERR_REPEAT));

    if (entries.size() >= next_cleanup_size || entries.size() >= max_entries)
    {
        removeExpired(now);
        next_cleanup_size = std::max<size_t>(1024, entries.size() * 2);
    }
    if (entries.size() >= max_entries)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache is full ({} authenticators within the clock skew), the authenticator is refused",
            entries.size());
    entries.emplace(key, expires);
}

size_t GSSReplayCache::size() const
{
    std::lock_guard lock(mutex);
    return entries.size();
}

void GSSReplayCache::removeExpired(Int64 now)
{
    std::erase_if(entries, [now](const auto & entry) { return entry.second < now; });
}

}

}
