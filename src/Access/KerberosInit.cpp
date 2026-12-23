#include <Access/KerberosInit.h>

#if USE_SSL

#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Types.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <filesystem>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

}

using namespace DB;

namespace
{

/// Whether the cache holds a ticket-granting ticket of the principal with more than a fifth of its lifetime left.
/// Then there is nothing to renew yet: Hadoop's Java client renews at 80% of the lifetime too. Contacting the KDC
/// on every call instead costs a round trip each time an HDFS client is created.
bool hasFreshTicket(const Kerberos::Credential & ticket_granting_ticket, const Kerberos::Config & config, Int64 now)
{
    /// Only a ticket whose session key has a usable encryption type (`default_tgs_encryption_types` and
    /// `permitted_encryption_types`) counts, as MIT selects it, so that after a change of the encryption policy a new
    /// ticket is obtained from the keytab.
    if (!Kerberos::isPermittedEncryptionType(ticket_granting_ticket.session_key.type, Kerberos::getUsableSessionKeyTypes(config)))
        return false;

    /// A postdated ticket is invalid until the KDC validates it, so it is not usable yet.
    if (ticket_granting_ticket.ticket_flags & Kerberos::TicketFlag::INVALID)
        return false;

    const Int64 start = ticket_granting_ticket.start_time ? ticket_granting_ticket.start_time : ticket_granting_ticket.auth_time;
    const Int64 end = ticket_granting_ticket.end_time;
    const Int64 lifetime = end - start;
    const Int64 remaining = end - now;
    return start <= now && lifetime > 0 && remaining * 5 > lifetime;
}

/// A ticket whose session key is not permitted any more is not renewed: the renewal would keep its key type.
bool canBeRenewed(const Kerberos::Credential & ticket_granting_ticket, const Kerberos::Config & config, Int64 now)
{
    return (ticket_granting_ticket.ticket_flags & Kerberos::TicketFlag::RENEWABLE) && ticket_granting_ticket.end_time > now
        && ticket_granting_ticket.renew_till > now
        && Kerberos::isPermittedEncryptionType(ticket_granting_ticket.session_key.type, Kerberos::getUsableSessionKeyTypes(config));
}

/// Connections that use the cache without a configured principal would authenticate as `principal` after a
/// re-initialization, so a cache of another principal is replaced only if the caller owns it.
[[noreturn]] void throwCacheOfOtherPrincipal(const String & cache, const Kerberos::PrincipalName & owner, const Kerberos::PrincipalName & principal)
{
    throw Exception(ErrorCodes::KERBEROS_ERROR,
        "Principal in credential cache does not match desired name: the cache {} is initialized for {}, and the login of {} "
        "does not replace it, because other connections that use the cache would then authenticate as {}. Give {} its own "
        "cache (for HDFS, set `hadoop_security_kerberos_ticket_cache_path` in the section that sets `hadoop_kerberos_principal`)",
        cache, owner.toString(), principal.toString(), principal.toString(), principal.toString());
}

void kerberosInitImpl(
    const String & keytab_file, const String & principal_name, const String & cache_name, bool force, KerberosInitCacheOfOtherPrincipal other_principal)
{
    auto log = getLogger("KerberosInit");
    LOG_TRACE(log, "Trying to authenticate with Kerberos v5");

    if (!std::filesystem::exists(keytab_file))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Keytab file does not exist");

    const auto config = Kerberos::Config::getCurrent();

    /// The callers pass the name of the keytab login cache of the principal (`getKeytabLoginCacheName`), never a name
    /// from the configuration.
    const String cache = Kerberos::resolveCredentialCacheName(cache_name, "the credential cache of the keytab login", Kerberos::KeytabLoginCache::ALLOW);
    LOG_TRACE(log, "Using cache: {}", cache);

    const Kerberos::PrincipalName principal = Kerberos::parseConfiguredPrincipal(*config, principal_name);
    LOG_TRACE(log, "Using principal: {}", principal.toString());
    /// The name of a keytab login cache comes from the principal with its realm. If `default_realm` was reloaded since the
    /// caller named the cache, the tickets of this principal must not go into the cache of the other one.
    if (Kerberos::isKeytabLoginCacheName(cache_name) && cache_name != getKeytabLoginCacheName(principal.toString()))
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "The credential cache {} of the keytab login is not the one of {}: `default_realm` was changed since the cache was "
            "named, try again", cache_name, principal.toString());

    const Int64 now = Kerberos::currentTime().seconds;

    std::optional<Kerberos::CredentialCacheContents> contents = Kerberos::loadCredentialCache(cache);
    if (contents && !(contents->default_principal == principal))
    {
        /// Checked again under the lock of the update below; here only to fail before the KDC is asked.
        if (other_principal == KerberosInitCacheOfOtherPrincipal::Refuse)
            throwCacheOfOtherPrincipal(cache, contents->default_principal, principal);
        contents.reset();
    }

    const Kerberos::Credential * cached_ticket_granting_ticket = contents
        ? Kerberos::findUsableTicketGrantingTicket(*contents, {}, now, config->getClockSkew(), Kerberos::getUsableSessionKeyTypes(*config))
        : nullptr;
    if (!force && cached_ticket_granting_ticket && hasFreshTicket(*cached_ticket_granting_ticket, *config, now))
    {
        LOG_TRACE(log, "The cache already has a ticket-granting ticket that is not due for renewal");
        return;
    }

    const Kerberos::KDCClient kdc_client(config);
    std::optional<Kerberos::Credential> ticket_granting_ticket;

    if (cached_ticket_granting_ticket && canBeRenewed(*cached_ticket_granting_ticket, *config, now))
    {
        LOG_TRACE(log, "Trying to renew credentials");
        /// As `kinit` does: the KDC may refuse a renewal (for example after a policy change), a new ticket from the keytab is
        /// obtained then. Nothing is changed before the new ticket is there.
        try
        {
            ticket_granting_ticket = kdc_client.renewCredential(*cached_ticket_granting_ticket);
            LOG_TRACE(log, "Successful renewal");
        }
        catch (const Exception & e)
        {
            LOG_DEBUG(log, "Renew failed: {}", e.message());
        }
    }

    if (!ticket_granting_ticket)
    {
        LOG_TRACE(log, "Using keytab: {}", keytab_file);
        const Kerberos::Keytab keytab = Kerberos::Keytab::loadFromFile(keytab_file);
        LOG_TRACE(log, "Trying to get initial credentials");
        ticket_granting_ticket = kdc_client.getInitialCredential(keytab, principal);
        LOG_TRACE(log, "Got initial credentials");
    }

    /// The cache is read again under its lock, so that tickets stored by others since it was read above are kept.
    /// Storing a new TGT initializes the cache, as MIT `fcc_initialize`: `updateCredentialCache` writes a new file without
    /// the old service tickets.
    /// A cache of another principal is replaced, as `kinit` does, only if the caller owns it. A usable TGT issued later
    /// or in the same second, stored meanwhile by another process, wins; otherwise ours replaces every TGT of the
    /// principal, also a postdated one (`kinit -s`).
    Kerberos::updateCredentialCache(
        cache,
        [&](std::optional<Kerberos::CredentialCacheContents> & current)
        {
            if (current && !(current->default_principal == principal) && other_principal == KerberosInitCacheOfOtherPrincipal::Refuse)
                throwCacheOfOtherPrincipal(cache, current->default_principal, principal);
            if (!current || !(current->default_principal == principal))
            {
                current.emplace();
                current->default_principal = principal;
            }
            /// Only expired tickets of the principal go: the entries of others are not ours to change.
            std::erase_if(current->credentials, [&](const Kerberos::Credential & credential)
            {
                return !credential.is_user_to_user && credential.client == principal && credential.end_time <= now;
            });
            auto issued = [](const Kerberos::Credential & credential) { return credential.start_time ? credential.start_time : credential.auth_time; };
            /// Every usable home TGT is compared, not only the selected one: a later one may end sooner. One issued in the
            /// same second is kept too: a concurrent login stored it, maybe with service tickets obtained since, which a new
            /// initialization would drop.
            const Kerberos::PrincipalName home_service = Kerberos::PrincipalName::ticketGrantingService(principal.realm, principal.realm);
            const Int64 store_time = Kerberos::currentTime().seconds;
            const bool has_later = std::ranges::any_of(current->credentials, [&](const Kerberos::Credential & credential)
            {
                return !credential.is_user_to_user && credential.client == principal && credential.server == home_service
                    && issued(credential) >= issued(*ticket_granting_ticket)
                    && Kerberos::isCredentialUsable(credential, store_time, config->getClockSkew(), Kerberos::getUsableSessionKeyTypes(*config));
            });
            if (!has_later)
                current->addOrReplace(*ticket_granting_ticket);
            return true;
        });
    LOG_TRACE(log, "Stored credentials");

    LOG_TRACE(log, "Authenticated to Kerberos v5");
}

}

void kerberosInit(
    const String & keytab_file, const String & principal, const String & cache_name, bool force, KerberosInitCacheOfOtherPrincipal other_principal)
{
    /// No lock is held across the KDC exchange, so that a slow KDC delays only the logins that need it. Concurrent logins
    /// of one principal may both ask the KDC; `updateCredentialCache` keeps the ticket issued later and loses no update.
    kerberosInitImpl(keytab_file, principal, cache_name, force, other_principal);
}

String resolveKeytabLoginPrincipal(const String & principal)
{
    return Kerberos::parseConfiguredPrincipal(*Kerberos::Config::getCurrent(), principal).toString();
}

String getKeytabLoginCacheName(const String & principal_name)
{
    /// The full name, with the realm that `kerberosInit` gives it, so that one setting names one principal's cache also
    /// after a change of `default_realm`. It is written in hex: a cache name expands `%{...}` and may treat other
    /// characters specially, and two principals must never share a cache.
    const String principal = resolveKeytabLoginPrincipal(principal_name);
    String name(Kerberos::KEYTAB_LOGIN_CACHE_PREFIX);
    const size_t prefix_size = name.size();
    name.resize(prefix_size + principal.size() * 2);
    for (size_t i = 0; i < principal.size(); ++i)
        writeHexByteLowercase(static_cast<UInt8>(principal[i]), name.data() + prefix_size + i * 2);
    return name;
}

#endif // USE_SSL
