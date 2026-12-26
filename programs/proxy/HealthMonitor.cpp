#include <HealthMonitor.h>

#if USE_SILK

#include <Router.h>
#include <SocketIO.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <base/scope_guard.h>

#include <Poco/Net/SocketAddress.h>
#include <Poco/String.h>
#include <Poco/URI.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>

#include <chrono>
#include <deque>
#include <map>
#include <set>
#include <unordered_set>
#include <vector>


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int SUPPORT_IS_DISABLED;
}
}

namespace DB::Proxy
{

namespace
{

/// Fiber entry point running a single check of a backend: a probe of one port or a resource poll.
/// The parameters live in the supervisor frame.
struct CheckTask
{
    HealthMonitor * monitor;
    Backend * backend;
    bool poll_resources;    /// Otherwise, probe `port` and record the result under `health_key`.
    UInt16 health_key;
    UInt16 port;
};

int runCheck(CheckTask * task) noexcept
{
    try
    {
        if (task->poll_resources)
            task->monitor->pollResources(*task->backend);
        else
            task->monitor->probePort(*task->backend, task->health_key, task->port);
    }
    catch (...)  // NOLINT(bugprone-empty-catch)
    {
        /// The checks record failures themselves; it is Ok to drop anything else, as an exception
        /// must not escape a fiber entry point.
    }
    return 0;
}

}

#if USE_SSL
HealthMonitor::HealthMonitor(const ProxyConfiguration & config_, Router & router_, Poco::Net::Context::Ptr client_tls_context_)
    : config(config_)
    , router(router_)
    , client_tls_context(client_tls_context_)
    , log(getLogger("ProxyHealth"))
{
}
#else
HealthMonitor::HealthMonitor(const ProxyConfiguration & config_, Router & router_)
    : config(config_)
    , router(router_)
    , log(getLogger("ProxyHealth"))
{
}
#endif

HealthMonitor::~HealthMonitor() = default;

void HealthMonitor::interruptibleSleep(UInt64 total_ms)
{
    /// Sleep in small steps so stop() is observed promptly at shutdown.
    static constexpr UInt64 step_ms = 200;
    for (UInt64 slept = 0; slept < total_ms && !stopped.load(std::memory_order_relaxed); slept += step_ms)
        silk::FiberScheduler::sleep(std::min(step_ms, total_ms - slept) * 1'000'000);
}

void HealthMonitor::join()
{
    if (supervisor_future)
        supervisor_future->wait();
}

std::vector<BackendPtr> HealthMonitor::collectBackends() const
{
    std::vector<BackendPtr> result;
    std::unordered_set<Backend *> seen;

    auto add = [&](const std::vector<BackendPtr> & backends)
    {
        for (const auto & backend : backends)
            if (seen.insert(backend.get()).second)
                result.push_back(backend);
    };

    for (const auto & [_, pool] : router.staticPools())
        add(pool->backends());
    for (const auto & pool : router.dynamicPoolsSnapshot())
        add(pool->backends());

    return result;
}

void HealthMonitor::probePort(Backend & backend, UInt16 health_key, UInt16 port)
{
    const auto started = std::chrono::steady_clock::now();
    try
    {
        const Poco::Net::SocketAddress address = resolveAddress(backend.config().host, port);
        FiberSocket socket;
        if (backend.config().secure)
        {
#if USE_SSL
            /// Every port of a secure backend is reached over TLS (see `connectToBackend`), so the probe has to
            /// complete the same handshake: a TCP connect alone would keep a backend with a broken certificate
            /// in rotation, while every client connection to it fails.
            chassert(client_tls_context);   /// Created at startup whenever any backend is secure.
            socket = FiberSocket::connectTLS(address, config.health_check.timeout_ms, client_tls_context, backend.config().host);
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot check a secure backend: built without SSL support");
#endif
        }
        else
        {
            socket = FiberSocket::connect(address, config.health_check.timeout_ms);
        }
        const double latency_ms = std::chrono::duration<double, std::milli>(
            std::chrono::steady_clock::now() - started).count();
        socket.close();
        backend.reportCheckSuccess(health_key, latency_ms);
    }
    catch (...)
    {
        backend.reportCheckFailure(health_key, config.health_check.failures_to_mark_down);
        LOG_DEBUG(log, "Backend {} health check of port {} failed: {}", backend.name(), port,
            getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
}

void HealthMonitor::pollResources(Backend & backend)
{
    /// A failed poll makes the resource usage unknown again: a sample that is not refreshed any more
    /// (for example, the monitoring credentials were revoked) would otherwise keep its score forever.
    bool polled = false;
    SCOPE_EXIT({
        if (!polled)
            backend.setResourceUsage(-1, -1);
    });

    /// The whole response, however slowly a backend sends it, is bounded by the size and by the timeout,
    /// so a misbehaving endpoint cannot hold the round of checks (and the shutdown, which waits for it).
    constexpr size_t max_response_bytes = 64 * 1024;

    const UInt16 port = backendPortFor(ListenerProtocol::HTTP, backend.config(), /*listener_port=*/ 0);
    try
    {
        const Poco::Net::SocketAddress address = resolveAddress(backend.config().host, port);
        FiberSocket socket;
        if (backend.config().secure)
        {
#if USE_SSL
            /// A secure backend serves HTTPS only; poll it over TLS like the frontends connect to it.
            chassert(client_tls_context);   /// Created at startup whenever any backend is secure.
            socket = FiberSocket::connectTLS(address, config.health_check.timeout_ms, client_tls_context, backend.config().host);
#else
            return;
#endif
        }
        else
        {
            socket = FiberSocket::connect(address, config.health_check.timeout_ms);
        }
        socket.setTimeouts(config.health_check.timeout_ms, config.health_check.timeout_ms);
        socket.armHandshakeDeadline(config.health_check.timeout_ms);
        SCOPE_EXIT({ socket.close(); });

        const String credentials = base64Encode(backend.config().monitor_user + ":" + backend.config().monitor_password);
        /// Encoded as a parameter value: the server reads `+` as a space and `&` as the next parameter.
        /// The same reserved characters as `Poco::URI::RESERVED_QUERY_PARAM`, which is not public.
        String query;
        Poco::URI::encode(config.health_check.resource_query, "?#/:;+@&=", query);

        const String request =
            "GET /?query=" + query + " HTTP/1.0\r\n"
            "Host: " + backend.config().host + "\r\n"
            "Authorization: Basic " + credentials + "\r\n"
            "Connection: close\r\n\r\n";
        socket.sendAll(request.data(), request.size());

        RecordingReader reader(socket);
        String status_line;
        if (!reader.readLine(status_line, 8192) || !status_line.contains(" 200 "))
        {
            LOG_DEBUG(log, "Resource poll of {} returned '{}'", backend.name(), status_line);
            return;
        }

        /// Skip headers.
        String header;
        while (true)
        {
            if (!reader.readLine(header, 8192) || reader.received().size() > max_response_bytes)
            {
                LOG_DEBUG(log, "Resource poll of {} returned an incomplete or too large response", backend.name());
                return;
            }
            if (header.empty())
                break;
        }

        String body;
        if (!reader.readLine(body, 8192))
            return;

        const size_t tab = body.find('\t');
        if (tab == String::npos)
            return;

        const double cpu = std::stod(Poco::trim(body.substr(0, tab)));
        const double memory = std::stod(Poco::trim(body.substr(tab + 1)));
        backend.setResourceUsage(cpu, memory);
        polled = true;
        LOG_TRACE(log, "Backend {} resource usage: {} cores, {} bytes", backend.name(), cpu, memory);
    }
    catch (...)
    {
        LOG_DEBUG(log, "Resource poll of {} failed: {}", backend.name(),
            getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
}

void HealthMonitor::superviseLoop()
{
    LOG_INFO(log, "Health monitoring started (interval {} ms)", config.health_check.interval_ms);

    while (!stopped.load(std::memory_order_relaxed))
    {
        /// A pass that fails (e.g. on an allocation failure) is retried on the next interval: the monitor
        /// must keep running, because only it brings back the backends that were passively marked down.
        try
        {
            runPass();
        }
        catch (...)
        {
            LOG_ERROR(log, "Health monitoring pass failed: {}", getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        }

        interruptibleSleep(config.health_check.interval_ms);
    }
}

void HealthMonitor::runPass()
{
    std::vector<BackendPtr> backends = collectBackends();

    /// Dynamic backends can be evicted, so forget the throttle entries of the backends that are gone:
    /// the map stays bounded, and a new backend allocated at a reused address starts afresh.
    {
        std::unordered_set<Backend *> current;
        for (const auto & backend : backends)
            current.insert(backend.get());
        std::erase_if(last_resource_poll, [&](const auto & entry) { return !current.contains(entry.first); });
    }

    /// Liveness is probed every `interval_ms`, but the more expensive resource poll is throttled to
    /// `resource_poll_interval_ms`. The decision is made here, in the single supervisor fiber, so that
    /// `last_resource_poll` is never touched concurrently by the per-backend check fibers.
    const auto now = std::chrono::steady_clock::now();
    const auto resource_poll_interval = std::chrono::milliseconds(config.health_check.resource_poll_interval_ms);

    /// The ports to probe: for every listener, the port its protocol reaches each of its backends on.
    /// A backend that no listener can route to has no such ports: nothing depends on its health.
    std::map<Backend *, std::set<UInt16>> ports_to_probe;
    for (const auto & listener : config.listeners)
        for (const auto & backend : router.reachableBackends(listener))
            ports_to_probe[backend.get()].insert(backendPortFor(listener.protocol, backend->config(), listener.port));

    std::vector<CheckTask> tasks;
    tasks.reserve(backends.size());
    for (auto & backend : backends)
    {
        if (const auto it = ports_to_probe.find(backend.get()); it != ports_to_probe.end())
            for (const UInt16 port : it->second)
                tasks.push_back(CheckTask{this, backend.get(), /*poll_resources=*/ false, /*health_key=*/ port, port});

        if (const UInt16 port = backend->config().health_check_port)
            tasks.push_back(CheckTask{this, backend.get(), /*poll_resources=*/ false, Backend::whole_backend, port});

        if (!backend->config().monitor_user.empty())
        {
            auto & last = last_resource_poll[backend.get()];
            if (last == std::chrono::steady_clock::time_point{} || now - last >= resource_poll_interval)
            {
                tasks.push_back(CheckTask{this, backend.get(), /*poll_resources=*/ true, 0, 0});
                last = now;
            }
        }
    }

    /// FiberFuture is neither copyable nor movable (it holds an atomic), so it cannot live in a
    /// vector that may reallocate; a deque constructs its elements in place and never moves them.
    std::deque<silk::FiberFuture> futures(tasks.size());

    for (size_t i = 0; i < tasks.size(); ++i)
    {
        if (silk::FiberScheduler::run(runCheck, CheckTask(tasks[i]), &futures[i]) != 0)
        {
            /// Out of fibers: check inline instead. A failed run never attaches the future,
            /// so deliver the result manually, or the unconditional wait below would suspend forever.
            futures[i].set(runCheck(&tasks[i]));
        }
    }
    for (auto & future : futures)
        future.wait();
}

void HealthMonitor::start()
{
    if (!config.health_check.enabled)
    {
        LOG_INFO(log, "Health monitoring is disabled; all backends are assumed to be always available");
        return;
    }

    struct SelfParam { HealthMonitor * self; };
    auto supervisor = +[](SelfParam * p) noexcept -> int
    {
        p->self->superviseLoop();
        return 0;
    };
    supervisor_future = std::make_unique<silk::FiberFuture>();
    if (silk::FiberScheduler::run(supervisor, SelfParam{this}, supervisor_future.get()) != 0)
    {
        /// Passive marking-down is enabled together with health checks, and only the monitor brings
        /// a backend back up: serving without it would drain the pools after a transient outage.
        supervisor_future = nullptr;
        throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Cannot start the health monitoring fiber");
    }
}

}

#endif
