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
    if (entries.contains(key))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "{}: the authenticator was already used", errorCodeText(ErrorCode::KRB_AP_ERR_REPEAT));

    removeExpired(now);
    /// A copy of this authenticator recorded before may have been removed already, so it cannot be checked any more.
    if (expires < removed_before)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the authenticator time is {} seconds since the epoch, which is too old to check for a replay",
            errorCodeText(ErrorCode::KRB_AP_ERR_SKEW),
            authenticator_time);
    if (entries.size() >= max_entries)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache is full ({} authenticators within the clock skew), the authenticator is refused",
            entries.size());

    /// The heap is grown first, so that a failed allocation leaves both containers consistent.
    /// The growth is geometric (`reserve` allocates exactly what it is asked for) and bounded by `max_entries`.
    if (expiry_heap.size() == expiry_heap.capacity())
        expiry_heap.reserve(std::min(max_entries, std::max<size_t>(16, expiry_heap.capacity() * 2)));
    entries.insert(key);
    expiry_heap.push_back(Expiry{expires, key});
    std::push_heap(expiry_heap.begin(), expiry_heap.end(), [](const Expiry & left, const Expiry & right) { return left.expires > right.expires; });
}

size_t GSSReplayCache::size() const
{
    std::lock_guard lock(mutex);
    return entries.size();
}

void GSSReplayCache::removeExpired(Int64 now)
{
    auto later = [](const Expiry & left, const Expiry & right) { return left.expires > right.expires; };
    while (!expiry_heap.empty() && expiry_heap.front().expires < now)
    {
        std::pop_heap(expiry_heap.begin(), expiry_heap.end(), later);
        /// Only an evicted entry moves the bound, so a clock stepped back does not refuse fresh authenticators.
        removed_before = std::max(removed_before, expiry_heap.back().expires + 1);
        entries.erase(expiry_heap.back().key);
        expiry_heap.pop_back();
    }
}

}

}
