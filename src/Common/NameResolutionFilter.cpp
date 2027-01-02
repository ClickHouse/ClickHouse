#include <Common/NameResolutionFilter.h>

#include "config.h"

#include <Common/DNSResolver.h>
#include <Common/Exception.h>
#include <Common/FiberLocal.h>
#include <Common/LoggingHelpers.h>
#include <Common/ProfileEvents.h>
#include <Common/RemoteHostFilter.h>
#include <Common/SharedLockGuard.h>
#include <Common/SharedMutex.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <base/defines.h>
#include <base/getFQDNOrHostName.h>

#if USE_SILK
#    include <Common/Silk/FiberScheduler.h>
#endif

#include <Poco/Net/DNS.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <atomic>
#include <optional>
#include <charconv>
#include <mutex>
#include <unordered_map>
#include <unordered_set>

#if defined(OS_LINUX)
#    include <netdb.h>
#    include <dlfcn.h>
#endif


namespace ProfileEvents
{
    extern const Event DNSRequestNotAllowed;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNACCEPTABLE_URL;
}

namespace
{

struct State
{
    std::atomic_bool enabled = false;

    /// A separate instance from the one in `Context`: the state outlives the global context, because library
    /// threads may resolve names during shutdown.
    RemoteHostFilter allowed_hosts;

    SharedMutex internal_hosts_mutex;
    /// Exempt in the resolver of the server itself.
    std::unordered_set<std::string> internal_hosts TSA_GUARDED_BY(internal_hosts_mutex);
    /// Exempt everywhere, as `host:port`.
    std::unordered_set<std::string> internal_endpoints TSA_GUARDED_BY(internal_hosts_mutex);

    /// The depths of `InternalScope`s held by fibers whose `FiberLocal` is not swapped, by fiber id.
    std::mutex foreign_fiber_scopes_mutex;
    std::unordered_map<UInt64, size_t> foreign_fiber_scope_depths TSA_GUARDED_BY(foreign_fiber_scopes_mutex);
    /// The number of such scopes, to skip the lookup when there are none.
    std::atomic<size_t> foreign_fiber_scope_count = 0;
    /// The fibers of the same kind that are running the filter, see `inside_filter`.
    std::unordered_set<UInt64> foreign_fibers_inside_filter TSA_GUARDED_BY(foreign_fiber_scopes_mutex);

    std::mutex config_mutex;
    /// `remote_url_allow_hosts` as of the last `setValuesFromConfig` that enabled the filter, empty otherwise.
    std::string applied_rules TSA_GUARDED_BY(config_mutex);
};

State & state()
{
    /// Never destroyed, for the same reason.
    static State * const instance = new State;
    return *instance;
}

/// The depth of `InternalScope`s of the current thread or fiber. It is not a plain `thread_local`: a scope may
/// be held across a suspension of a fiber (credential providers refresh inside fibers), and the fiber may resume
/// on another thread, which would leave the first thread exempted forever. `FiberLocal` is swapped only for the
/// fibers of `Silk::spawn`; the scopes of other fibers are kept in `State::foreign_fiber_scope_depths`.
constinit FiberLocal<size_t, FiberLocalSlot::NAME_RESOLUTION_INTERNAL_SCOPE_DEPTH> internal_scope_depth;

/// Set while the filter itself runs: logging a rejection must not recurse into the filter if a log channel
/// resolves a name. The filter waits for mutexes, which may suspend a fiber, so the flag follows the fiber, as
/// `internal_scope_depth` does: for the fibers that `FiberLocal` does not follow, it is
/// `State::foreign_fibers_inside_filter`. Otherwise another fiber that runs on the thread meanwhile would skip
/// the filter, and the fiber resuming on another thread would leave the flag set on the first one.
constinit FiberLocal<bool, FiberLocalSlot::NAME_RESOLUTION_INSIDE_FILTER> inside_filter;

/// Marks the current thread or fiber as running the filter while it exists, unless it already is.
class InsideFilterGuard : private boost::noncopyable
{
public:
    InsideFilterGuard()
    {
#if USE_SILK
        if (const auto fiber_id = Silk::getCurrentForeignFiberId())
        {
            auto & s = state();
            std::lock_guard lock(s.foreign_fiber_scopes_mutex);
            if (s.foreign_fibers_inside_filter.insert(*fiber_id).second)
                foreign_fiber_id = *fiber_id;
            else
                already_inside = true;
            return;
        }
#endif
        if (inside_filter)
        {
            already_inside = true;
            return;
        }
        inside_filter = true;
    }

    ~InsideFilterGuard()
    {
        if (already_inside)
            return;
        if (foreign_fiber_id)
        {
            auto & s = state();
            std::lock_guard lock(s.foreign_fiber_scopes_mutex);
            s.foreign_fibers_inside_filter.erase(foreign_fiber_id);
            return;
        }
        inside_filter = false;
    }

    /// The filter was already running in this thread or fiber: this is a recursive call.
    [[nodiscard]] bool alreadyInside() const { return already_inside; }

private:
    bool already_inside = false;
    UInt64 foreign_fiber_id = 0;
};

/// `[::1]` is `::1`; host names are case-insensitive.
std::string normalizeHost(std::string_view host)
{
    if (host.size() >= 2 && host.front() == '[' && host.back() == ']')
        host = host.substr(1, host.size() - 2);

    std::string result(host);
    for (auto & c : result)
        c = toLowerIfAlphaASCII(c);
    return result;
}

std::string endpointKey(std::string_view normalized_host, std::string_view service)
{
    std::string key;
    key.reserve(normalized_host.size() + 1 + service.size());
    key += normalized_host;
    key += ':';
    key += service;
    return key;
}

/// The port written as a plain decimal number, in a `host:port` endpoint or in the `service` of `getaddrinfo`.
std::optional<UInt16> tryParsePort(std::string_view port_string)
{
    UInt16 port = 0;
    const auto [end, error] = std::from_chars(port_string.data(), port_string.data() + port_string.size(), port);
    if (error != std::errc() || end != port_string.data() + port_string.size())
        return {};
    return port;
}

/// Serializes the subtree of the configuration at `prefix`, to detect a change of the rules.
void serializeConfigSubtree(const Poco::Util::AbstractConfiguration & config, const std::string & prefix, std::string & out)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(prefix, keys);
    if (keys.empty())
    {
        out += prefix;
        out += '=';
        out += config.getString(prefix, "");
        out += '\n';
        return;
    }

    for (const auto & key : keys)
        serializeConfigSubtree(config, prefix + "." + key, out);
}

enum class Caller : uint8_t
{
    /// `DNSResolver` and the HTTP connection pool: the host comes from the code of the server.
    Server,
    /// `getaddrinfo` called by a library: the host may have been discovered by the library.
    Library,
};

/// With `port`, a connection to `host` on that port is checked, see `RemoteHostFilter::checkHostAndPortOrBucketEndpoint`.
bool isInsideInternalScope()
{
    if (internal_scope_depth)
        return true;
#if USE_SILK
    auto & s = state();
    if (s.foreign_fiber_scope_count.load(std::memory_order_relaxed) == 0)
        return false;
    const auto fiber_id = Silk::getCurrentForeignFiberId();
    if (!fiber_id)
        return false;
    std::lock_guard lock(s.foreign_fiber_scopes_mutex);
    return s.foreign_fiber_scope_depths.contains(*fiber_id);
#else
    return false;
#endif
}

bool isAllowedImpl(std::string_view host, std::string_view service, Caller caller, std::optional<UInt16> port = {})
{
    auto & s = state();
    if (!s.enabled.load(std::memory_order_relaxed))
        return true;

    InsideFilterGuard inside_filter_guard;
    if (inside_filter_guard.alreadyInside() || isInsideInternalScope())
        return true;

    /// The entries of `remote_url_allow_hosts` are compared as they are written, as in `RemoteHostFilter`,
    /// and also with the lower-cased host.
    const std::string original(host);
    const std::string normalized = normalizeHost(host);

    {
        SharedLockGuard lock(s.internal_hosts_mutex);
        if (caller == Caller::Server && s.internal_hosts.contains(normalized))
            return true;
        if (!service.empty() && s.internal_endpoints.contains(endpointKey(normalized, service)))
            return true;
        if (caller == Caller::Server && port && s.internal_endpoints.contains(endpointKey(normalized, std::to_string(*port))))
            return true;
    }

    /// A library asks for the port together with the host, as the `service` of `getaddrinfo`, so the port of
    /// an entry is applied to it as well: otherwise the library could connect to a peer that it has discovered
    /// on another port of an allowed host. A service name, such as `http`, leaves the port unknown.
    if (!port && !service.empty())
    {
        port = tryParsePort(service);

        /// The C library reads more than a plain number as a port: `strtoul` skips spaces and accepts a sign,
        /// and glibc keeps the low 16 bits of a larger number. Such a service is not a name either, and it is
        /// rejected, so that the port checked here is always the port that the library connects to.
        if (!port && !isAlphaASCII(service.front()))
            return false;
    }

    if (port)
        return s.allowed_hosts.checkHostAndPortOrBucketEndpoint(original, *port)
            || s.allowed_hosts.checkHostAndPortOrBucketEndpoint(normalized, *port);

    return s.allowed_hosts.checkHostName(original) || s.allowed_hosts.checkHostName(normalized);
}

}

void NameResolutionFilter::setValuesFromConfig(const Poco::Util::AbstractConfiguration & config)
{
    auto & s = state();
    std::lock_guard config_lock(s.config_mutex);

    s.allowed_hosts.setValuesFromConfig(config);
    const bool enable = config.has("remote_url_allow_hosts") && config.getBool("remote_url_allow_hosts.check_name_resolution", false);

    std::string rules;
    if (enable)
        serializeConfigSubtree(config, "remote_url_allow_hosts", rules);

    if (enable)
    {
        /// The server resolves its own name, e.g. for `getFQDNOrHostName`, which is computed once, here if not before.
        InternalScope internal_scope;
        addInternalHost(Poco::Net::DNS::hostName());
        addInternalHost(getFQDNOrHostName());
    }

    s.enabled = enable;

    /// The caches of `DNSResolver` keep the hosts resolved under the previous rules, and its periodic update
    /// refreshes them without a check (they include the hosts of the server's own connections). Drop them
    /// when the rules change, so that a host forbidden by the new rules is not resolved anymore.
    /// The hosts still in use are resolved again, and checked, on their next use.
    if (enable && rules != s.applied_rules)
        DNSResolver::instance().dropCache();
    s.applied_rules = std::move(rules);
}

bool NameResolutionFilter::isEnabled()
{
    return state().enabled.load(std::memory_order_relaxed);
}

void NameResolutionFilter::addInternalHost(std::string_view host)
{
    if (host.empty())
        return;

    auto normalized = normalizeHost(host);
    auto & s = state();

    {
        SharedLockGuard lock(s.internal_hosts_mutex);
        if (s.internal_hosts.contains(normalized))
            return;
    }

    std::lock_guard lock(s.internal_hosts_mutex);
    s.internal_hosts.insert(std::move(normalized));
}

void NameResolutionFilter::addInternalEndpoint(std::string_view host, UInt16 port)
{
    if (host.empty())
        return;

    addInternalHost(host);
    addInternalEndpointWithoutHost(host, port);
}

void NameResolutionFilter::addInternalEndpointWithoutHost(std::string_view host, UInt16 port)
{
    if (host.empty())
        return;

    auto key = endpointKey(normalizeHost(host), std::to_string(port));
    auto & s = state();

    {
        SharedLockGuard lock(s.internal_hosts_mutex);
        if (s.internal_endpoints.contains(key))
            return;
    }

    std::lock_guard lock(s.internal_hosts_mutex);
    s.internal_endpoints.insert(std::move(key));
}

void NameResolutionFilter::addInternalEndpoint(std::string_view host_and_port)
{
    /// An endpoint without a numeric port cannot be registered: it stays subject to `remote_url_allow_hosts`.
    const auto colon = host_and_port.rfind(':');
    if (colon == std::string_view::npos)
        return;

    if (const auto port = tryParsePort(host_and_port.substr(colon + 1)))
        addInternalEndpoint(host_and_port.substr(0, colon), *port);
}

bool NameResolutionFilter::isAllowed(std::string_view host, std::string_view service)
{
    if (isAllowedImpl(host, service, Caller::Library))
        return true;

    ProfileEvents::increment(ProfileEvents::DNSRequestNotAllowed);

    InsideFilterGuard inside_filter_guard;
    if (service.empty())
        LOG_WARNING(LogFrequencyLimiter(getLogger("NameResolutionFilter"), 10),
            "Resolution of the host name '{}' is not allowed, see <remote_url_allow_hosts>", host);
    else
        LOG_WARNING(LogFrequencyLimiter(getLogger("NameResolutionFilter"), 10),
            "Resolution of the host name '{}' for the port '{}' is not allowed, see <remote_url_allow_hosts>", host, service);

    return false;
}

void NameResolutionFilter::check(std::string_view host)
{
    if (isAllowedImpl(host, {}, Caller::Server))
        return;

    ProfileEvents::increment(ProfileEvents::DNSRequestNotAllowed);
    throw Exception(ErrorCodes::UNACCEPTABLE_URL,
        "Resolution of the host name '{}' is not allowed in configuration file, see <remote_url_allow_hosts>", host);
}

void NameResolutionFilter::check(std::string_view host, UInt16 port)
{
    if (isAllowedImpl(host, {}, Caller::Server, port))
        return;

    ProfileEvents::increment(ProfileEvents::DNSRequestNotAllowed);
    throw Exception(ErrorCodes::UNACCEPTABLE_URL,
        "Connection to '{}:{}' is not allowed in configuration file, see <remote_url_allow_hosts>", host, port);
}

NameResolutionFilter::InternalScope::InternalScope()
{
#if USE_SILK
    /// A fiber that `FiberLocal` does not follow may resume on another thread, and the destructor would then
    /// change the depth of that thread: keep its scopes by the id of the fiber.
    if (const auto fiber_id = Silk::getCurrentForeignFiberId())
    {
        auto & s = state();
        std::lock_guard lock(s.foreign_fiber_scopes_mutex);
        ++s.foreign_fiber_scope_depths[*fiber_id];
        s.foreign_fiber_scope_count.fetch_add(1, std::memory_order_relaxed);
        foreign_fiber_id = *fiber_id;
        return;
    }
#endif
    internal_scope_depth = internal_scope_depth + 1;
}

NameResolutionFilter::InternalScope::~InternalScope()
{
    if (foreign_fiber_id)
    {
        auto & s = state();
        std::lock_guard lock(s.foreign_fiber_scopes_mutex);
        auto it = s.foreign_fiber_scope_depths.find(foreign_fiber_id);
        chassert(it != s.foreign_fiber_scope_depths.end() && it->second > 0);
        if (it != s.foreign_fiber_scope_depths.end())
        {
            --it->second;
            if (it->second == 0)
                s.foreign_fiber_scope_depths.erase(it);
        }
        s.foreign_fiber_scope_count.fetch_sub(1, std::memory_order_relaxed);
        return;
    }
    chassert(internal_scope_depth > 0);
    internal_scope_depth = internal_scope_depth - 1;
}

}


#if defined(OS_LINUX)

/// Interposes `getaddrinfo` of the C library, which is the forward name resolution of every library linked into
/// the server: the definition in the executable takes precedence over the one in `libc.so`, and the original is
/// reached through `dlsym(RTLD_NEXT)`. A sanitizer runtime intercepts `getaddrinfo` in the same way; it is reached
/// through its interceptor, which keeps the interception in place, with glibc and with musl. With musl and no
/// sanitizer, the C library is linked statically and its `getaddrinfo` is compiled as `__musl_getaddrinfo`
/// (see `contrib/musl-cmake`).
///
/// The other forward resolution functions are not used: `gethostbyname` and the like are trapped in `base/harmful`.
/// `c-ares` sends DNS queries by itself, so gRPC is built with its native resolver, which uses `getaddrinfo`.

namespace
{

using GetAddrInfo = int (*)(const char *, const char *, const struct addrinfo *, struct addrinfo **);

}

/// The names are reserved identifiers, but they are the names that musl and the sanitizer runtime define.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
#if defined(ADDRESS_SANITIZER) || defined(THREAD_SANITIZER) || defined(MEMORY_SANITIZER)
extern "C" int __interceptor_getaddrinfo(const char * node, const char * service, const struct addrinfo * hints, struct addrinfo ** res); // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
#elif defined(USE_MUSL)
extern "C" int __musl_getaddrinfo(const char * node, const char * service, const struct addrinfo * hints, struct addrinfo ** res); // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
#endif
#pragma clang diagnostic pop

namespace
{

GetAddrInfo originalGetAddrInfo()
{
#if defined(ADDRESS_SANITIZER) || defined(THREAD_SANITIZER) || defined(MEMORY_SANITIZER)
    /// With musl too: the build renames the `getaddrinfo` of musl to `__real_getaddrinfo`, which is what the
    /// interceptor calls (see `contrib/compiler-rt-cmake`). Calling musl directly would skip the interceptor,
    /// and MSan would see the result as uninitialized.
    return &__interceptor_getaddrinfo;
#elif defined(USE_MUSL)
    return &__musl_getaddrinfo;
#else
    static const GetAddrInfo original = []
    {
        auto * function = reinterpret_cast<GetAddrInfo>(dlsym(RTLD_NEXT, "getaddrinfo"));
        if (!function)
            abort();
        return function;
    }();
    return original;
#endif
}

}

extern "C" int getaddrinfo(const char * node, const char * service, const struct addrinfo * hints, struct addrinfo ** res)
{
    if (node)
    {
        /// An exception must not leave through the frames of a C library; failing the resolution is the safe side.
        try
        {
            if (!DB::NameResolutionFilter::isAllowed(node, service ? std::string_view(service) : std::string_view()))
                return EAI_NONAME;
        }
        catch (...) // Ok: the exception is turned into a failed resolution, it cannot propagate through C frames.
        {
            return EAI_FAIL;
        }
    }

    return originalGetAddrInfo()(node, service, hints, res);
}

#endif
