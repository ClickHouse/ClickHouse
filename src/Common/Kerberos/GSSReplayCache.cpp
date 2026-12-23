#include <Common/Kerberos/GSSReplayCache.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Messages.h>
#include <Common/OpenSSLHelpers.h>

#include <algorithm>
#include <cstring>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

bool isAtOrBefore(const Time & left, const Time & right)
{
    return left.seconds < right.seconds || (left.seconds == right.seconds && left.microseconds <= right.microseconds);
}

String formatTime(const Time & time)
{
    return fmt::format("{} and {} microseconds", ASN1::formatGeneralizedTime(time.seconds), time.microseconds);
}

}

GSSReplayCache::GSSReplayCache(Time start_time_, size_t max_entries_)
    : start_time(start_time_)
    , max_entries(max_entries_)
{
    if (0 == max_entries)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Kerberos replay cache must allow at least one entry");
}

std::shared_ptr<GSSReplayCache> GSSReplayCache::getProcessWide()
{
    /// The clock of the authenticator time check, read once, before this process accepts any authenticator.
    static const std::shared_ptr<GSSReplayCache> instance = std::make_shared<GSSReplayCache>(currentTime());
    return instance;
}

void GSSReplayCache::initializeProcessWide()
{
    getProcessWide();
}

void GSSReplayCache::record(std::string_view authenticator_ciphertext, Time authenticator_time, UInt32 clock_skew, Time now)
{
    /// Nothing is known about the authenticators of the previous process, which may have accepted one stamped up to the
    /// start time. An equal time is refused too: the start time is a wall clock reading taken after the previous
    /// process stopped, and an authenticator stamped in that same microsecond may have been used by it. Refusing it
    /// costs one microsecond of stamps. After a wall clock step back the start time stays as it was read, so an
    /// authenticator stamped before it is refused: fail closed.
    if (isAtOrBefore(authenticator_time, start_time))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The authenticator time {} predates the start of this server at {}: an authenticator used before a restart is "
            "refused, because it may be a replay. A client clock that is behind the server's causes this for at most that "
            "lag after a restart of the server",
            formatTime(authenticator_time),
            formatTime(start_time));

    /// Decoded `KerberosTime` values are years 0 to 9999, but the sum must not overflow for any caller.
    if (authenticator_time.seconds > std::numeric_limits<Int64>::max() - static_cast<Int64>(clock_skew))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The authenticator time {} is out of range", authenticator_time.seconds);
    const Int64 expires = authenticator_time.seconds + static_cast<Int64>(clock_skew);

    unsigned char digest[32];
    encodeSHA256(authenticator_ciphertext.data(), authenticator_ciphertext.size(), digest);
    Key key;
    static_assert(sizeof(key.words) == sizeof(digest));
    std::memcpy(key.words.data(), digest, sizeof(digest));

    std::lock_guard lock(mutex);
    if (entries.contains(key))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "{}: the authenticator was already used", errorCodeText(ErrorCode::KRB_AP_ERR_REPEAT));

    removeExpired(now.seconds);
    /// A copy of this authenticator recorded before may have been removed already, so it cannot be checked any more.
    /// This happens to a caller that checked the time with an earlier `now` and then waited, while other callers removed
    /// entries with a later one. The rule is on the authenticator time, not on the expiry, so that a larger clock skew
    /// after a reload does not let through a replay of an entry removed with the smaller one.
    if (latest_removed_time && isAtOrBefore(authenticator_time, *latest_removed_time))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the authenticator time {} is too old to check for a replay",
            errorCodeText(ErrorCode::KRB_AP_ERR_SKEW),
            formatTime(authenticator_time));
    if (entries.size() >= max_entries)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache is full ({} authenticators within the clock skew), the authenticator is refused",
            entries.size());

    /// The heap is grown first, so that a failed allocation leaves both containers consistent. The growth is geometric
    /// (`reserve` allocates exactly what it is asked for) and bounded by `max_entries`.
    if (expiry_heap.size() == expiry_heap.capacity())
        expiry_heap.reserve(std::min(max_entries, std::max<size_t>(16, expiry_heap.capacity() * 2)));
    entries.insert(key);
    expiry_heap.push_back(Expiry{expires, authenticator_time, key});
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
    /// The time check accepts an authenticator until `now - time > skew`, so an entry lives while `now <= expires`.
    while (!expiry_heap.empty() && expiry_heap.front().expires < now)
    {
        std::pop_heap(expiry_heap.begin(), expiry_heap.end(), later);
        const Expiry & removed = expiry_heap.back();
        if (!latest_removed_time || isAtOrBefore(*latest_removed_time, removed.authenticator_time))
            latest_removed_time = removed.authenticator_time;
        entries.erase(removed.key);
        expiry_heap.pop_back();
    }
}

}

}
