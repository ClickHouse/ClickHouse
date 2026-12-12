#include <Common/DNSPTRResolverProvider.h>

#if defined(OS_COSMOPOLITAN)

#include <Common/DNSPTRResolver.h>
#include <Common/Exception.h>

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int DNS_ERROR;
}

namespace
{

/// c-ares does not build with Cosmopolitan Libc: it has `AF_INET6` as a label of `switch`, and there it is not
/// a compile-time constant. So there the libc is asked for the name of an address. It gives one name at most.
struct LibcPTRResolver : DNSPTRResolver
{
    std::unordered_set<std::string> resolve(const std::string & ip) override
    {
        sockaddr_in address{};
        address.sin_family = static_cast<sa_family_t>(AF_INET);
        if (inet_pton(AF_INET, ip.c_str(), &address.sin_addr) != 1)
            throw Exception(ErrorCodes::DNS_ERROR, "Cannot parse the IPv4 address {} for a reverse DNS query", ip);
        return lookup(reinterpret_cast<const sockaddr *>(&address), sizeof(address), ip);
    }

    std::unordered_set<std::string> resolve_v6(const std::string & ip) override
    {
        sockaddr_in6 address{};
        address.sin6_family = static_cast<sa_family_t>(AF_INET6);
        if (inet_pton(AF_INET6, ip.c_str(), &address.sin6_addr) != 1)
            throw Exception(ErrorCodes::DNS_ERROR, "Cannot parse the IPv6 address {} for a reverse DNS query", ip);
        return lookup(reinterpret_cast<const sockaddr *>(&address), sizeof(address), ip);
    }

    static std::unordered_set<std::string> lookup(const sockaddr * address, socklen_t size, const std::string & ip)
    {
        char host[NI_MAXHOST];
        int res = getnameinfo(address, size, host, sizeof(host), nullptr, 0, NI_NAMEREQD);
        if (res == EAI_NONAME)
            return {};
        if (res != 0)
            throw Exception(ErrorCodes::DNS_ERROR, "Failed to complete reverse DNS query for IP {}: {}", ip, gai_strerror(res));
        return {host};
    }
};

}

std::shared_ptr<DNSPTRResolver> DNSPTRResolverProvider::get()
{
    static auto resolver = std::make_shared<LibcPTRResolver>();
    return resolver;
}

}

#else

#include <Common/CaresPTRResolver.h>

namespace DB
{
    std::shared_ptr<DNSPTRResolver> DNSPTRResolverProvider::get()
    {
        static auto resolver = std::make_shared<CaresPTRResolver>(
            CaresPTRResolver::provider_token {}
        );

        return resolver;
    }
}

#endif
